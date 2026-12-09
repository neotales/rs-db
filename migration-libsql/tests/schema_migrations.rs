//! Blueprint DDL migration tests for [`neotales_migration_libsql::LibsqlBackend`].

use std::net::{IpAddr, SocketAddr};
use std::process::Command;
use std::time::Duration;

use neotales_dbapi::query::prelude::*;
use neotales_dbapi::query::{Select, SelectItem, TableRef};
use neotales_dbapi::schema::{CreateIndex, CreateView};
use neotales_dbapi::{Pool, QueryOptions, RowLimit};
use neotales_dbapi_libsql::{LibsqlConfig, LibsqlPoolProvider};
use neotales_migration::FlattenManifest;
use neotales_migration::schema::{SchemaDialect, SchemaMigration, SchemaMigrations};
use neotales_migration_libsql::LibsqlBackend;

const IMAGE: &str = "ghcr.io/tursodatabase/libsql-server@sha256:6dd3eb276d9d3604e4a48ac4a999a2e267814732d57d7e94c04ba71482333a67";

fn build_blog_suite() -> (SchemaMigrations, SchemaMigration) {
    let published_select = Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: col("title"),
            alias: None,
        })
        .from(TableRef::new("posts").expect("posts"))
        .where_expr(col("published").eq(true));

    let suite = SchemaMigrations::new()
        .migration(1, "create_authors_and_posts", |b| {
            b.create_table("authors", |t| {
                t.id();
                t.string("email").unique();
            })
            .create_table("posts", |t| {
                t.id();
                t.foreign_id("author_id").constrained().cascade_on_delete();
                t.string("title");
                t.boolean("published").default(false);
            })
        })
        .push(
            SchemaMigration::new(2, "add_posts_slug", |b| {
                b.alter_table("posts", |t| {
                    t.string("slug").nullable();
                })
                .create_index(CreateIndex::new("posts", ["slug"]))
            })
            .with_down_sql(
                "DROP INDEX IF EXISTS \"posts_slug_index\"; ALTER TABLE \"posts\" DROP COLUMN \"slug\";",
            ),
        )
        .migration(3, "create_published_view", |b| {
            b.create_view(CreateView::new("published_posts", published_select.clone()))
        });

    let baseline = SchemaMigration::new(10, "baseline_blog", |b| {
        b.create_table("authors", |t| {
            t.id();
            t.string("email").unique();
        })
        .create_table("posts", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("title");
            t.boolean("published").default(false);
            t.string("slug").nullable();
        })
        .create_index(CreateIndex::new("posts", ["slug"]))
        .create_view(CreateView::new("published_posts", published_select))
    })
    .into_baseline();

    (suite, baseline)
}

#[test]
fn libsql_blueprint_migrations_compile_deterministically() {
    let (suite, baseline) = build_blog_suite();
    let compiled = suite
        .compile(SchemaDialect::LibSql)
        .expect("compile libsql suite");
    assert_eq!(compiled.as_slice().len(), 3);
    assert!(compiled.as_slice()[0].up().contains("autoincrement"));
    let base = baseline
        .compile(SchemaDialect::LibSql)
        .expect("compile baseline");
    let manifest =
        FlattenManifest::new(compiled.as_slice().to_vec(), base).expect("flatten manifest");
    assert_eq!(manifest.baseline().version(), 10);
}

struct Container(String);

impl Drop for Container {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", &self.0]).output();
    }
}

fn start_sqld() -> Container {
    let out = Command::new("docker")
        .args([
            "run",
            "--pull",
            "never",
            "--detach",
            "--rm",
            "--network",
            "bridge",
            "--env",
            "SQLD_HTTP_LISTEN_ADDR=0.0.0.0:8080",
            IMAGE,
        ])
        .output()
        .expect("docker run");
    assert!(
        out.status.success(),
        "docker run failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Container(String::from_utf8(out.stdout).unwrap().trim().to_owned())
}

fn bridge_ip(container: &Container) -> IpAddr {
    let out = Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{with index .NetworkSettings.Networks \"bridge\"}}{{.IPAddress}}{{end}}",
            &container.0,
        ])
        .output()
        .expect("docker inspect");
    assert!(out.status.success());
    String::from_utf8(out.stdout)
        .unwrap()
        .trim()
        .parse()
        .expect("bridge ip")
}

async fn loopback_proxy(target: SocketAddr) -> u16 {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("loopback listener");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        loop {
            let Ok((mut inbound, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                if let Ok(mut outbound) = tokio::net::TcpStream::connect(target).await {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });
    port
}

async fn connect(port: u16) -> LibsqlPoolProvider {
    for _ in 0..30 {
        if let Ok(provider) = LibsqlPoolProvider::connect(
            LibsqlConfig::plaintext_loopback(format!("http://127.0.0.1:{port}"), "")
                .expect("loopback config")
                .max_connections(8)
                .acquire_timeout(Duration::from_secs(5)),
        )
        .await
        {
            return provider;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("disposable sqld did not accept connections");
}

async fn verify_applied_schema(pool: &LibsqlPoolProvider) {
    assert!(pool.schema().has_table("authors").await.expect("authors"));
    assert!(pool.schema().has_table("posts").await.expect("posts"));
    assert!(
        pool.schema()
            .has_columns("posts", ["id", "author_id", "title", "published", "slug"])
            .await
            .expect("columns")
    );
    assert!(
        pool.schema()
            .has_index("posts", "posts_slug_index")
            .await
            .expect("index")
    );
    assert!(
        pool.schema()
            .has_unique("authors", "authors_email_unique")
            .await
            .expect("unique")
    );
    assert!(
        pool.schema()
            .has_view("published_posts")
            .await
            .expect("view")
    );
    let fks = pool.schema().foreign_keys("posts").await.expect("fks");
    assert_eq!(fks.len(), 1);
    assert_eq!(fks[0].foreign_table, "authors");

    pool.insert_into("authors")
        .set("email", "ada@example.org")
        .execute()
        .await
        .expect("insert author");
    pool.insert_into("posts")
        .set("author_id", 1_i64)
        .set("title", "Hello LibSQL")
        .set("published", true)
        .set("slug", "hello-libsql")
        .execute()
        .await
        .expect("insert post");

    let rows = pool
        .fetch_all_async(
            "select title from published_posts order by id",
            QueryOptions::new().limit(RowLimit::DEFAULT),
        )
        .await
        .expect("select view");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].read_at::<String>(0).expect("title"), "Hello LibSQL");
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn live_libsql_blueprint_migrations_up_down_and_flatten() {
    let container = start_sqld();
    let port = loopback_proxy(SocketAddr::new(bridge_ip(&container), 8080)).await;
    let pool = connect(port).await;

    let backend = LibsqlBackend::new("schema_history").expect("backend");
    let (suite, baseline) = build_blog_suite();
    let migrations = suite
        .compile(SchemaDialect::LibSql)
        .expect("compile libsql");
    let managed = ["authors", "posts", "published_posts"];

    backend
        .up(&pool, "blog", &migrations, "fp-v1", &managed)
        .await
        .expect("up");
    verify_applied_schema(&pool).await;

    backend
        .down(&pool, "blog", &migrations, "fp-v1", 3, &managed)
        .await
        .expect("down");
    assert!(!pool.schema().has_view("published_posts").await.unwrap());
    assert!(!pool.schema().has_table("posts").await.unwrap());
    assert!(!pool.schema().has_table("authors").await.unwrap());

    backend
        .up(&pool, "blog", &migrations, "fp-v1", &managed)
        .await
        .expect("re-up before flatten");
    let base = baseline
        .compile(SchemaDialect::LibSql)
        .expect("compile base");
    let manifest = FlattenManifest::new(migrations.as_slice().to_vec(), base).expect("manifest");
    backend
        .flatten(&pool, "blog", &manifest, "fp-v1".into(), &managed)
        .await
        .expect("flatten");

    pool.close();
}

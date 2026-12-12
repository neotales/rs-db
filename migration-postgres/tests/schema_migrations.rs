//! Blueprint DDL migration tests for [`neotales_migration_postgres::PostgresBackend`].

use std::net::{IpAddr, SocketAddr};
use std::process::Command;
use std::time::Duration;

use neotales_dbapi::query::prelude::*;
use neotales_dbapi::query::{Select, SelectItem, TableRef};
use neotales_dbapi::{Pool, QueryOptions, RowLimit};
use neotales_dbapi_postgres::{Config, PoolOptions, PostgresPool, Profile};
use neotales_migration::schema::{SchemaMigration, SchemaMigrations};
use neotales_migration::{Dialect, FlattenManifest};
use neotales_migration_postgres::PostgresBackend;

const IMAGE: &str =
    "postgres:17-alpine@sha256:d3244e8ce3f165ee3c93d9c4a4b1d0fe48b3a89e2287b717fdcbbde92d405065";

fn build_blog_suite(schema: &str) -> (SchemaMigrations, SchemaMigration) {
    let authors = format!("{schema}.authors");
    let posts = format!("{schema}.posts");
    let published = format!("{schema}.published_posts");
    let posts_ref = TableRef::with_schema(schema, "posts").expect("posts ref");

    let published_select = Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: col("title"),
            alias: None,
        })
        .from(posts_ref)
        .where_expr(col("published").eq(true));

    let suite = SchemaMigrations::new()
        .migration(1, "create_authors_and_posts", |b| {
            b.create(authors.as_str(), |t| {
                t.id();
                t.string("email").unique();
            })
            .create(posts.as_str(), |t| {
                t.id();
                t.foreign_id("author_id")
                    .constrained_on(authors.as_str())
                    .cascade_on_delete();
                t.string("title");
                t.boolean("published").default(false);
            })
        })
        .migration(2, "add_posts_slug", |b| {
            b.table(posts.as_str(), |t| {
                t.string("slug").nullable();
                t.index(["slug"]);
            })
        })
        .migration(3, "create_published_view", |b| {
            b.create_view(published.as_str(), published_select.clone())
        });

    let baseline = SchemaMigration::new(10, "baseline_blog", |b| {
        b.create(authors.as_str(), |t| {
            t.id();
            t.string("email").unique();
        })
        .create(posts.as_str(), |t| {
            t.id();
            t.foreign_id("author_id")
                .constrained_on(authors.as_str())
                .cascade_on_delete();
            t.string("title");
            t.boolean("published").default(false);
            t.string("slug").nullable();
            t.index(["slug"]);
        })
        .create_view(published.as_str(), published_select)
    })
    .into_baseline();

    (suite, baseline)
}

#[test]
fn postgres_blueprint_migrations_compile_deterministically() {
    let (suite, baseline) = build_blog_suite("app");
    let compiled = suite
        .compile(Dialect::PostgreSql)
        .expect("compile postgres suite");
    assert_eq!(compiled.as_slice().len(), 3);
    assert!(compiled.as_slice()[0].up().contains("\"app\".\"posts\""));
    assert!(
        compiled.as_slice()[1]
            .down()
            .expect("auto down")
            .contains("drop column \"slug\"")
    );
    let base = baseline
        .compile(Dialect::PostgreSql)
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

fn start_postgres() -> Container {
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
            "POSTGRES_USER=migrator_test",
            "--env",
            "POSTGRES_HOST_AUTH_METHOD=trust",
            "--env",
            "POSTGRES_DB=migrator_test",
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

async fn connect(port: u16) -> PostgresPool {
    let profile = Profile::normal(Duration::from_secs(5), Duration::from_millis(100)).unwrap();
    let policy = PoolOptions::new(8, profile, Duration::from_secs(60)).unwrap();
    for _ in 0..60 {
        let mut config = Config::new();
        config
            .host("127.0.0.1")
            .port(port)
            .user("migrator_test")
            .dbname("migrator_test");
        if let Ok(pool) = PostgresPool::loopback_plaintext_for_tests(config, policy)
            && pool.acquire_async().await.is_ok()
        {
            return pool;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("disposable PostgreSQL did not become ready");
}

async fn verify_applied_schema(pool: &PostgresPool, schema: &str) {
    let authors = format!("{schema}.authors");
    let posts = format!("{schema}.posts");
    let view = format!("{schema}.published_posts");

    assert!(
        pool.schema()
            .has_table(authors.as_str())
            .await
            .expect("authors")
    );
    assert!(
        pool.schema()
            .has_table(posts.as_str())
            .await
            .expect("posts")
    );
    assert!(
        pool.schema()
            .has_columns(
                posts.as_str(),
                ["id", "author_id", "title", "published", "slug"]
            )
            .await
            .expect("columns")
    );
    assert!(
        pool.schema()
            .has_index(posts.as_str(), format!("{schema}_posts_slug_index"))
            .await
            .expect("index")
    );
    assert!(
        pool.schema()
            .has_unique(authors.as_str(), format!("{schema}_authors_email_unique"))
            .await
            .expect("unique")
    );
    assert!(pool.schema().has_view(view.as_str()).await.expect("view"));
    let fks = pool
        .schema()
        .foreign_keys(posts.as_str())
        .await
        .expect("fks");
    assert_eq!(fks.len(), 1);
    assert_eq!(fks[0].foreign_table, "authors");

    pool.insert_into(TableRef::with_schema(schema, "authors").expect("authors ref"))
        .set("email", "ada@example.org")
        .execute()
        .await
        .expect("insert author");
    pool.insert_into(TableRef::with_schema(schema, "posts").expect("posts ref"))
        .set("author_id", 1_i64)
        .set("title", "Hello Postgres")
        .set("published", true)
        .set("slug", "hello-pg")
        .execute()
        .await
        .expect("insert post");

    let rows = pool
        .fetch_all_async(
            &format!("select title from \"{schema}\".published_posts order by id"),
            QueryOptions::new().limit(RowLimit::DEFAULT),
        )
        .await
        .expect("select view");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].read_at::<String>(0).expect("title"),
        "Hello Postgres"
    );
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn live_postgres_blueprint_migrations_up_down_and_flatten() {
    let container = start_postgres();
    let port = loopback_proxy(SocketAddr::new(bridge_ip(&container), 5432)).await;
    let pool = connect(port).await;

    let schema = "blog_schema";
    pool.schema()
        .create_schema_if_not_exists(schema)
        .await
        .expect("create target schema");

    let backend = PostgresBackend::new(schema, "history", Duration::from_secs(5)).expect("backend");
    let (suite, baseline) = build_blog_suite(schema);
    let migrations = suite.compile(Dialect::PostgreSql).expect("compile");
    let managed = [
        (schema, "authors"),
        (schema, "posts"),
        (schema, "published_posts"),
    ];

    let state = backend
        .up(&pool, "blog", &migrations, "fp-v1", &managed)
        .await
        .expect("up");
    assert_eq!(state.applied_count(), 3);
    assert_eq!(state.head(), Some((3, migrations.as_slice()[2].checksum())));

    verify_applied_schema(&pool, schema).await;

    let rolled_back = backend
        .down(&pool, "blog", &migrations, "fp-v1", 3, &managed)
        .await
        .expect("down");
    assert_eq!(rolled_back.applied_count(), 0);
    assert!(
        !pool
            .schema()
            .has_view(format!("{schema}.published_posts"))
            .await
            .unwrap()
    );
    assert!(
        !pool
            .schema()
            .has_table(format!("{schema}.posts"))
            .await
            .unwrap()
    );
    assert!(
        !pool
            .schema()
            .has_table(format!("{schema}.authors"))
            .await
            .unwrap()
    );

    backend
        .up(&pool, "blog", &migrations, "fp-v1", &managed)
        .await
        .expect("re-up before flatten");
    let base = baseline.compile(Dialect::PostgreSql).expect("compile base");
    let base_checksum = base.checksum().to_owned();
    let manifest = FlattenManifest::new(migrations.as_slice().to_vec(), base).expect("manifest");
    let flat = backend
        .flatten(&pool, "blog", &manifest, "fp-v1", &managed)
        .await
        .expect("flatten");
    assert_eq!(flat.applied_count(), 1);
    assert_eq!(flat.head(), Some((10, base_checksum.as_str())));

    verify_wp1_qualified_defaults_under_runner(&pool).await;
    pool.wait_for_cleanup().await.expect("cleanup");
    pool.close();
}

async fn verify_wp1_qualified_defaults_under_runner(pool: &PostgresPool) {
    use neotales_dbapi::query::Ident;
    use neotales_dbapi::schema::prelude::*;
    use neotales_migration::SchemaCompileOptions;
    pool.schema().create_schema("wp1").await.unwrap();
    let options = SchemaCompileOptions::default().default_schema(
        neotales_dbapi::Dialect::Postgres,
        Ident::new("wp1").unwrap(),
    );
    let definitions = SchemaMigrations::new()
        .migration(1, "qualified", |builder| {
            builder
                .create("parents", |table| {
                    table.id();
                })
                .create("children", |table| {
                    table.id();
                    table.foreign_id("parent_id").constrained_on("parents");
                    table.string("label");
                    table
                        .unique("label")
                        .include(["parent_id"])
                        .where_expr(col("parent_id").gt(0));
                })
        })
        .migration(2, "standalone", |builder| {
            builder.op(CreateIndex::new("children", "parent_id")
                .name("parent_lookup")
                .unique()
                .include(["label"])
                .where_expr(col("parent_id").gt(0))
                .if_not_exists())
        });
    let migrations = definitions
        .compile_with_options(Dialect::PostgreSql, &options)
        .unwrap();
    let backend = PostgresBackend::new("wp1", "history", Duration::from_secs(5)).unwrap();
    let managed = [("wp1", "parents"), ("wp1", "children")];
    backend
        .up(pool, "wp1", &migrations, "fp", &managed)
        .await
        .unwrap();
    assert!(
        pool.schema()
            .has_index("wp1.children", "parent_lookup")
            .await
            .unwrap()
    );
    assert_eq!(
        pool.schema().foreign_keys("wp1.children").await.unwrap()[0].foreign_schema,
        "wp1"
    );
    backend
        .down(pool, "wp1", &migrations, "fp", 2, &managed)
        .await
        .unwrap();
    assert!(!pool.schema().has_table("wp1.children").await.unwrap());
    assert!(!pool.schema().has_table("wp1.parents").await.unwrap());
}

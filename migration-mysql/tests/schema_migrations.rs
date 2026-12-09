//! Blueprint DDL migration tests for [`neotales_migration_mysql::MySqlBackend`].

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::process::Command;
use std::time::Duration;

use neotales_dbapi::query::prelude::*;
use neotales_dbapi::query::{Select, SelectItem, TableRef};
use neotales_dbapi::schema::{CreateIndex, CreateView, DropIndex};
use neotales_dbapi::{Pool, QueryOptions, RowLimit};
use neotales_dbapi_mysql::{MySqlConfig, MySqlPoolProvider};
use neotales_migration::schema::{SchemaMigration, SchemaMigrations};
use neotales_migration::{Dialect, FlattenManifest};
use neotales_migration_mysql::{Error, MySqlBackend};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{WaitFor, wait::LogWaitStrategy},
    runners::AsyncRunner,
};

const IMAGE: &str = "mysql";
const TAG: &str = "8.4@sha256:a81d043930e51745522bd5c430961cf8286f0a23f0a9a2a6e0108f7ea71b0902";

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
        .where_expr(col("published").eq(1_i64));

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
            // MySQL 8.4 does not support DROP INDEX IF EXISTS.
            .with_down(|b| {
                b.drop_index(DropIndex::new("posts", "posts_slug_index"))
                    .alter_table("posts", |t| {
                        t.drop_column("slug");
                    })
            }),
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
fn mysql_blueprint_migrations_compile_deterministically() {
    let (suite, baseline) = build_blog_suite();
    let compiled = suite.compile(Dialect::MySql).expect("compile mysql suite");
    assert_eq!(compiled.as_slice().len(), 3);
    assert!(compiled.as_slice()[0].up().contains("`authors`"));
    assert!(
        compiled.as_slice()[1]
            .down()
            .expect("explicit mysql down")
            .contains("alter table `posts` drop index `posts_slug_index`")
    );
    let base = baseline.compile(Dialect::MySql).expect("compile baseline");
    let manifest =
        FlattenManifest::new(compiled.as_slice().to_vec(), base).expect("flatten manifest");
    assert_eq!(manifest.baseline().version(), 10);
}

fn disposable_password() -> String {
    use std::fmt::Write as _;
    let mut bytes = [0u8; 24];
    getrandom::fill(&mut bytes).expect("OS cryptographic random");
    let mut password = String::with_capacity(3 + bytes.len() * 2);
    password.push_str("Nt-");
    for byte in bytes {
        write!(&mut password, "{byte:02x}").expect("write");
    }
    password
}

async fn start_mysql(password: &str) -> ContainerAsync<GenericImage> {
    GenericImage::new(IMAGE, TAG)
        .with_wait_for(WaitFor::log(LogWaitStrategy::stdout_or_stderr(
            "port: 3306 ",
        )))
        .with_env_var("MYSQL_ROOT_PASSWORD", password)
        .with_env_var("MYSQL_ROOT_HOST", "%")
        .with_env_var("MYSQL_DATABASE", "neotales_test")
        .with_host_config_modifier(|host_config| {
            host_config.publish_all_ports = Some(false);
            host_config.port_bindings = Some(HashMap::new());
        })
        .with_startup_timeout(Duration::from_secs(180))
        .start()
        .await
        .expect("MySQL container")
}

fn assert_no_published_ports(container: &ContainerAsync<GenericImage>) {
    let inspect = Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{.HostConfig.PublishAllPorts}}|{{json .HostConfig.PortBindings}}",
            container.id(),
        ])
        .output()
        .expect("docker inspect");
    assert!(inspect.status.success());
    assert_eq!(String::from_utf8_lossy(&inspect.stdout).trim(), "false|{}");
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

async fn connect(port: u16, password: &str) -> MySqlPoolProvider {
    for _ in 0..30 {
        if let Ok(provider) = MySqlPoolProvider::connect(
            MySqlConfig::plaintext_loopback("127.0.0.1", port, "root", "neotales_test")
                .expect("loopback config")
                .password(password)
                .max_connections(8)
                .acquire_timeout(Duration::from_secs(5)),
        )
        .await
        {
            return provider;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    panic!("disposable MySQL did not accept connections");
}

async fn verify_applied_schema(pool: &MySqlPoolProvider) {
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
        .set("title", "Hello MySQL")
        .set("published", 1_i64)
        .set("slug", "hello-mysql")
        .execute()
        .await
        .expect("insert post");

    let rows = pool
        .fetch_all_async(
            "select title from `published_posts` order by id",
            QueryOptions::new().limit(RowLimit::DEFAULT),
        )
        .await
        .expect("select view");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].read_at::<String>(0).expect("title"), "Hello MySQL");
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn live_mysql_blueprint_migrations_up_and_down() {
    let password = disposable_password();
    let container = start_mysql(&password).await;
    assert_no_published_ports(&container);
    let ip: IpAddr = container.get_bridge_ip_address().await.expect("bridge ip");
    let port = loopback_proxy(SocketAddr::new(ip, 3306)).await;
    let pool = connect(port, &password).await;

    let backend = MySqlBackend::new("neotales_test", "schema_history", Duration::from_secs(5))
        .expect("backend");
    let (suite, baseline) = build_blog_suite();
    let migrations = suite.compile(Dialect::MySql).expect("compile");
    let managed = ["authors", "posts", "published_posts"];

    let state = backend
        .up(&pool, "blog", &migrations, "fp-v1", &managed)
        .await
        .expect("up");
    assert_eq!(state.applied_count(), 3);
    verify_applied_schema(&pool).await;

    let rolled_back = backend
        .down(&pool, "blog", &migrations, "fp-v1", 3, &managed)
        .await
        .expect("down");
    assert_eq!(rolled_back.applied_count(), 0);
    assert!(!pool.schema().has_view("published_posts").await.unwrap());
    assert!(!pool.schema().has_table("posts").await.unwrap());
    assert!(!pool.schema().has_table("authors").await.unwrap());

    let base = baseline.compile(Dialect::MySql).expect("compile base");
    let manifest = FlattenManifest::new(migrations.as_slice().to_vec(), base).expect("manifest");
    assert!(matches!(
        backend
            .flatten(&pool, "blog", &manifest, "fp-v1", &managed)
            .await,
        Err(Error::UnsupportedFlatten)
    ));

    pool.close().await;
}

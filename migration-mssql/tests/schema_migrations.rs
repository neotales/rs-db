//! Blueprint DDL migration tests for [`neotales_migration_mssql::SqlServerBackend`].

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::process::Command;
use std::time::Duration;

use neotales_dbapi::query::prelude::*;
use neotales_dbapi::query::{Select, SelectItem, TableRef};
use neotales_dbapi::schema::{CreateIndex, CreateView};
use neotales_dbapi::{Pool, QueryOptions, RowLimit};
use neotales_dbapi_mssql::{MssqlConfig, MssqlPoolProvider, MssqlTls};
use neotales_migration::Dialect;
use neotales_migration::schema::SchemaMigrations;
use neotales_migration_mssql::SqlServerBackend;
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{WaitFor, wait::LogWaitStrategy},
    runners::AsyncRunner,
};

const IMAGE: &str = "mcr.microsoft.com/mssql/server";
const TAG: &str =
    "2022-latest@sha256:4525e3efac9f3e241cb003bb2ff2a82818b502f37e12049d788b1a9fa7e13b7f";

fn build_blog_suite() -> SchemaMigrations {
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

    SchemaMigrations::new()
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
        // Separate ALTER ADD COLUMN and CREATE INDEX batches so T-SQL sees [slug] at compile time.
        .migration(2, "add_posts_slug", |b| {
            b.alter_table("posts", |t| {
                t.string("slug").length(120).nullable();
            })
        })
        .migration(3, "index_posts_slug", |b| {
            b.create_index(CreateIndex::new("posts", ["slug"]))
        })
        // CREATE VIEW must be the first/only statement in its T-SQL batch.
        .migration(4, "create_published_view", |b| {
            b.create_view(CreateView::new("published_posts", published_select))
        })
}

#[test]
fn mssql_blueprint_migrations_compile_deterministically() {
    let suite = build_blog_suite();
    let compiled = suite.compile(Dialect::Mssql).expect("compile mssql suite");
    assert_eq!(compiled.as_slice().len(), 4);
    assert!(compiled.as_slice()[0].up().contains("[authors]"));
    assert!(
        compiled.as_slice()[1]
            .down()
            .expect("auto down")
            .contains("drop column [slug]")
    );
    assert!(
        compiled.as_slice()[2]
            .down()
            .expect("auto down index")
            .contains("drop index if exists [posts_slug_index] on [posts]")
    );
}

fn disposable_password() -> String {
    use std::fmt::Write as _;
    let mut bytes = [0u8; 24];
    getrandom::fill(&mut bytes).expect("OS cryptographic random");
    let mut password = String::with_capacity(4 + bytes.len() * 2);
    password.push_str("Nt-");
    for byte in bytes {
        write!(&mut password, "{byte:02x}").expect("write");
    }
    password.push_str("!A");
    password
}

async fn start_mssql(password: &str) -> ContainerAsync<GenericImage> {
    GenericImage::new(IMAGE, TAG)
        .with_wait_for(WaitFor::log(LogWaitStrategy::stdout_or_stderr(
            "SQL Server is now ready for client connections",
        )))
        .with_env_var("ACCEPT_EULA", "Y")
        .with_env_var("MSSQL_SA_PASSWORD", password)
        .with_env_var("MSSQL_PID", "Developer")
        .with_host_config_modifier(|host_config| {
            host_config.publish_all_ports = Some(false);
            host_config.port_bindings = Some(HashMap::new());
        })
        .with_startup_timeout(Duration::from_secs(180))
        .start()
        .await
        .expect("SQL Server container")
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

async fn connect(port: u16, password: &str) -> MssqlPoolProvider {
    for _ in 0..60 {
        let cfg = MssqlConfig::new("127.0.0.1", port, "sa", password, "master")
            .tls(MssqlTls::Insecure)
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(5));
        if let Ok(provider) = MssqlPoolProvider::connect(cfg).await {
            return provider;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    panic!("disposable SQL Server did not accept connections");
}

async fn verify_applied_schema(pool: &MssqlPoolProvider) {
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
        .set("title", "Hello MSSQL")
        .set("published", 1_i64)
        .set("slug", "hello-mssql")
        .execute()
        .await
        .expect("insert post");

    let rows = pool
        .fetch_all_async(
            "select [title] from [published_posts] order by [id]",
            QueryOptions::new().limit(RowLimit::DEFAULT),
        )
        .await
        .expect("select view");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].read_at::<String>(0).expect("title"), "Hello MSSQL");
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn live_mssql_blueprint_migrations_up_and_down() {
    let password = disposable_password();
    let container = start_mssql(&password).await;
    assert_no_published_ports(&container);
    let ip: IpAddr = container.get_bridge_ip_address().await.expect("bridge ip");
    let port = loopback_proxy(SocketAddr::new(ip, 1433)).await;
    let pool = connect(port, &password).await;

    let backend =
        SqlServerBackend::new("dbo", "schema_history", Duration::from_secs(5)).expect("backend");
    let migrations = build_blog_suite().compile(Dialect::Mssql).expect("compile");
    let managed = [
        ("dbo", "authors"),
        ("dbo", "posts"),
        ("dbo", "published_posts"),
    ];

    let state = backend
        .up(&pool, "blog", &migrations, "fp-v1", &managed)
        .await
        .expect("up");
    assert_eq!(state.applied_count(), 4);
    verify_applied_schema(&pool).await;

    let rolled_back = backend
        .down(&pool, "blog", &migrations, "fp-v1", 4, &managed)
        .await
        .expect("down");
    assert_eq!(rolled_back.applied_count(), 0);
    assert!(!pool.schema().has_view("published_posts").await.unwrap());
    assert!(!pool.schema().has_table("posts").await.unwrap());
    assert!(!pool.schema().has_table("authors").await.unwrap());

    pool.close().await;
}

//! Live SQL Server 2022 integration coverage for [`neotales_dbapi::schema`].
//!
//! Requires Docker. Marked `#[ignore]` so `cargo test` stays fixture-free.

use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    process::Command,
    time::Duration,
};

use neotales_dbapi::query::prelude::*;
use neotales_dbapi::query::{Select, SelectItem, TableRef};
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{ErrorKind, Pool, QueryOptions, RowLimit};
use neotales_dbapi_mssql::{MssqlConfig, MssqlPoolProvider, MssqlTls};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{WaitFor, wait::LogWaitStrategy},
    runners::AsyncRunner,
};

const IMAGE: &str = "mcr.microsoft.com/mssql/server";
const TAG: &str =
    "2022-latest@sha256:4525e3efac9f3e241cb003bb2ff2a82818b502f37e12049d788b1a9fa7e13b7f";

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

async fn verify_create_and_introspect(pool: &MssqlPoolProvider) {
    pool.schema()
        .create_schema("app")
        .await
        .expect("create schema app");

    pool.schema()
        .create_if_not_exists("authors", |t| {
            t.id();
            t.uuid("external_id").unique();
            t.string("email");
            t.boolean("active").default(true);
            t.date_time_tz("created_at");
        })
        .await
        .expect("create authors");

    pool.schema()
        .create_if_not_exists("posts", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("title").length(120);
            t.boolean("published").default(false);
            t.index(["author_id"])
                .include(["title"])
                .where_expr(col("published").eq(true));
        })
        .await
        .expect("create posts");

    pool.schema()
        .create_if_not_exists("app.audit", |t| {
            t.id();
            t.string("event");
        })
        .await
        .expect("create app.audit");

    let tables = pool.schema().tables().await.expect("tables");
    assert!(tables.iter().any(|t| t.name == "authors"));
    assert!(tables.iter().any(|t| t.name == "posts"));
    assert!(
        pool.schema()
            .has_table("app.audit")
            .await
            .expect("has app.audit")
    );
    assert!(
        pool.schema()
            .has_columns("posts", ["id", "author_id", "title", "published"])
            .await
            .expect("has_columns")
    );
    assert!(
        pool.schema()
            .has_unique("authors", "authors_external_id_unique")
            .await
            .expect("has_unique")
    );
    assert!(
        pool.schema()
            .has_index("posts", "posts_author_id_index")
            .await
            .expect("has_index")
    );
    let fks = pool.schema().foreign_keys("posts").await.expect("fks");
    assert_eq!(fks.len(), 1);
    assert_eq!(fks[0].foreign_table, "authors");
}

async fn verify_alter_views_and_truncate(pool: &MssqlPoolProvider) {
    pool.schema()
        .alter("posts", |t| {
            t.string("summary").nullable();
            t.string("title").length(200).nullable().change();
        })
        .await
        .expect("alter posts");

    assert!(
        pool.schema()
            .has_column("posts", "summary")
            .await
            .expect("summary")
    );

    pool.schema()
        .alter("posts", |t| {
            t.drop_column("summary");
        })
        .await
        .expect("drop summary");
    assert!(
        !pool
            .schema()
            .has_column("posts", "summary")
            .await
            .expect("dropped")
    );

    let view_select = Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: col("title"),
            alias: None,
        })
        .from(TableRef::new("posts").expect("posts"));

    pool.schema()
        .create_view("post_titles", view_select)
        .await
        .expect("create view");
    assert!(
        pool.schema()
            .has_view("post_titles")
            .await
            .expect("has_view")
    );
    let views = pool.schema().views().await.expect("views");
    assert!(views.iter().any(|v| v.name == "post_titles"));

    pool.execute_async(
        "insert into authors (external_id, email, created_at) values ('00000000-0000-4000-8000-000000000010', 'ada@example.org', '2026-01-01T00:00:00+00:00')",
        QueryOptions::new(),
    )
    .await
    .expect("insert author");
    pool.execute_async(
        "insert into posts (author_id, title, published) values (1, 'Live MSSQL', 1)",
        QueryOptions::new(),
    )
    .await
    .expect("insert post");

    let row = pool
        .fetch_one_async(
            "select title from post_titles where id = 1",
            QueryOptions::new().limit(RowLimit::new(1, 1024).unwrap()),
        )
        .await
        .expect("select view");
    assert_eq!(row.read_at::<String>(0).expect("val"), "Live MSSQL");

    pool.schema()
        .drop_view_if_exists("post_titles")
        .await
        .expect("drop view");
    pool.schema()
        .truncate("posts")
        .await
        .expect("truncate posts");

    // dbapi-mssql forbids indirect `EXEC sp_rename` at the provider gate (`check_no_indirect`).
    let rename_err = pool
        .schema()
        .rename("posts", "articles")
        .await
        .expect_err("mssql sp_rename rejected by provider security gate");
    assert_eq!(rename_err.kind(), ErrorKind::Unsupported);
}

#[tokio::test]
#[ignore = "requires Docker (SQL Server 2022 container)"]
async fn mssql_schema_builder_live_contract() {
    let password = disposable_password();
    let container = start_mssql(&password).await;
    assert_no_published_ports(&container);
    let ip: IpAddr = container.get_bridge_ip_address().await.expect("bridge ip");
    let proxy_port = loopback_proxy(SocketAddr::new(ip, 1433)).await;
    let pool = connect(proxy_port, &password).await;

    verify_create_and_introspect(&pool).await;
    verify_alter_views_and_truncate(&pool).await;

    let plan = SchemaBuilder::new()
        .create_table("plan_items", |t| {
            t.id();
            t.string("label");
        })
        .create_index(CreateIndex::new("plan_items", ["label"]))
        .build();
    plan.execute_on_pool(&pool).await.expect("apply plan");
    assert!(
        pool.schema()
            .has_table("plan_items")
            .await
            .expect("plan_items")
    );
    assert!(
        pool.schema()
            .has_index("plan_items", "plan_items_label_index")
            .await
            .expect("plan_items_label_index")
    );
    let down = plan.to_down_plan().expect("down plan");
    down.execute_on_pool(&pool).await.expect("down plan exec");
    assert!(
        !pool
            .schema()
            .has_table("plan_items")
            .await
            .expect("plan_items gone")
    );

    pool.close().await;
}

//! Live MySQL 8.4 integration coverage for [`neotales_dbapi::schema`].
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
use neotales_dbapi::{Pool, QueryOptions, RowLimit};
use neotales_dbapi_mysql::{MySqlConfig, MySqlPoolProvider};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{WaitFor, wait::LogWaitStrategy},
    runners::AsyncRunner,
};

const IMAGE: &str = "mysql";
const TAG: &str = "8.4@sha256:a81d043930e51745522bd5c430961cf8286f0a23f0a9a2a6e0108f7ea71b0902";
const MYSQL_FINAL_READY: &str = "port: 3306 ";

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
            MYSQL_FINAL_READY,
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

async fn verify_create_and_introspect(pool: &MySqlPoolProvider) {
    pool.schema()
        .create_if_not_exists("authors", |t| {
            t.id();
            t.string("email").unique();
            t.enumeration("tier", ["free", "pro"]).default("free");
            t.set("flags", ["beta", "staff"]).nullable();
            t.engine("InnoDB");
            t.charset("utf8mb4");
            t.comment("authors table");
        })
        .await
        .expect("create authors");

    pool.schema()
        .create_if_not_exists("items", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("sku").comment("stock unit");
            t.string("internal_note").nullable().invisible();
            t.integer("qty").default(1);
            t.integer("doubled").stored_as(col("qty") * 2_i64);
            t.integer("tripled").virtual_as(col("qty") * 3_i64);
            t.index(["author_id", "sku"]);
        })
        .await
        .expect("create items");

    let tables = pool.schema().tables().await.expect("tables");
    assert!(tables.iter().any(|t| t.name == "authors"));
    assert!(tables.iter().any(|t| t.name == "items"));
    assert!(
        pool.schema()
            .has_columns(
                "items",
                ["id", "author_id", "sku", "qty", "doubled", "tripled"]
            )
            .await
            .expect("has_columns")
    );
    assert!(
        pool.schema()
            .has_unique("authors", "authors_email_unique")
            .await
            .expect("has_unique")
    );
    assert!(
        pool.schema()
            .has_index("items", "items_author_id_sku_index")
            .await
            .expect("has_index")
    );
    let fks = pool.schema().foreign_keys("items").await.expect("fks");
    assert_eq!(fks.len(), 1);
    assert_eq!(fks[0].foreign_table, "authors");
}

async fn verify_alter_views_and_truncate(pool: &MySqlPoolProvider) {
    pool.schema()
        .alter("items", |t| {
            t.string("tag").nullable().after("sku");
            t.string("sku").length(128).nullable().change();
            t.rename_column("tag", "label");
            t.rename_index("items_author_id_sku_index", "idx_items_author_sku");
        })
        .await
        .expect("alter items");

    assert!(
        pool.schema()
            .has_column("items", "label")
            .await
            .expect("label")
    );
    assert!(
        pool.schema()
            .has_index("items", "idx_items_author_sku")
            .await
            .expect("renamed idx")
    );

    pool.schema()
        .alter("items", |t| {
            t.drop_column("label");
        })
        .await
        .expect("drop label");
    assert!(
        !pool
            .schema()
            .has_column("items", "label")
            .await
            .expect("label dropped")
    );

    let view_select = Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: col("sku"),
            alias: None,
        })
        .from(TableRef::new("items").expect("items"));

    pool.schema()
        .create_view("item_skus", view_select)
        .await
        .expect("create view");
    assert!(pool.schema().has_view("item_skus").await.expect("has_view"));
    let views = pool.schema().views().await.expect("views");
    assert!(views.iter().any(|v| v.name == "item_skus"));

    pool.schema()
        .without_foreign_key_constraints(async |tx| {
            tx.execute_async(
                "insert into items (id, author_id, sku, qty) values (1, 10, 'SKU-1', 4)",
                QueryOptions::new(),
            )
            .await?;
            tx.execute_async(
                "insert into authors (id, email) values (10, 'ada@example.org')",
                QueryOptions::new(),
            )
            .await?;
            Ok(())
        })
        .await
        .expect("without_foreign_key_constraints");

    let row = pool
        .fetch_one_async(
            "select sku, doubled from items where id = 1",
            QueryOptions::new().limit(RowLimit::new(1, 1024).unwrap()),
        )
        .await
        .expect("select item");
    assert_eq!(row.read_at::<String>(0).expect("sku"), "SKU-1");

    pool.schema()
        .drop_view_if_exists("item_skus")
        .await
        .expect("drop view");
    pool.schema()
        .truncate("items")
        .await
        .expect("truncate items");
    pool.schema()
        .rename("items", "products")
        .await
        .expect("rename items");
    assert!(pool.schema().has_table("products").await.expect("products"));
}

#[tokio::test]
#[ignore = "requires Docker (MySQL 8.4 container)"]
async fn mysql_schema_builder_live_contract() {
    let password = disposable_password();
    let container = start_mysql(&password).await;
    assert_no_published_ports(&container);
    let ip: IpAddr = container.get_bridge_ip_address().await.expect("bridge ip");
    let proxy_port = loopback_proxy(SocketAddr::new(ip, 3306)).await;
    let pool = connect(proxy_port, &password).await;

    verify_create_and_introspect(&pool).await;
    verify_alter_views_and_truncate(&pool).await;
    verify_check_replacement(&pool).await;

    let plan = SchemaBuilder::new()
        .create_table("plan_items", |t| {
            t.id();
            t.string("label");
        })
        .rename_table("plan_items", "plan_entries")
        .build();
    plan.execute_on_pool(&pool).await.expect("apply plan");
    assert!(
        pool.schema()
            .has_table("plan_entries")
            .await
            .expect("plan_entries")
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

async fn verify_check_replacement(pool: &MySqlPoolProvider) {
    pool.schema()
        .create("check_items", |b| {
            b.integer("value");
            b.check("positive", col("value").gt(0));
        })
        .await
        .unwrap();
    pool.execute_async("insert into check_items values (5)", QueryOptions::new())
        .await
        .unwrap();
    pool.schema()
        .op(AlterTable::replace_check(
            "check_items",
            "positive",
            col("value").gt(1),
        ))
        .await
        .unwrap();
    assert!(
        pool.schema()
            .op(AlterTable::replace_check(
                "check_items",
                "positive",
                col("value").gt(9)
            ))
            .await
            .is_err()
    );
    // Failure must retain the replacement's >1 constraint, not lose it or restore >0.
    assert!(
        pool.execute_async("insert into check_items values (1)", QueryOptions::new())
            .await
            .is_err()
    );
    pool.execute_async("insert into check_items values (2)", QueryOptions::new())
        .await
        .unwrap();
    pool.schema().drop("check_items").await.unwrap();
}

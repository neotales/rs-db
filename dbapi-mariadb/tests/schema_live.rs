//! Live MariaDB 11.4 integration coverage for [`neotales_dbapi::schema`].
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
use neotales_dbapi_mariadb::{MariaDbConfig, MariaDbPoolProvider};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{WaitFor, wait::LogWaitStrategy},
    runners::AsyncRunner,
};

const IMAGE: &str = "mariadb";
const TAG: &str = "11.4@sha256:5e73baf8179b29f115101bb102763a47a017361f3e9792daccba6646c3ab1532";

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

async fn start_mariadb(password: &str) -> ContainerAsync<GenericImage> {
    GenericImage::new(IMAGE, TAG)
        .with_wait_for(WaitFor::log(
            LogWaitStrategy::stdout_or_stderr("ready for connections").with_times(2),
        ))
        .with_env_var("MARIADB_ROOT_PASSWORD", password)
        .with_env_var("MARIADB_ROOT_HOST", "%")
        .with_env_var("MARIADB_DATABASE", "neotales_test")
        .with_host_config_modifier(|host_config| {
            host_config.publish_all_ports = Some(false);
            host_config.port_bindings = Some(HashMap::new());
        })
        .with_startup_timeout(Duration::from_secs(180))
        .start()
        .await
        .expect("MariaDB container")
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

async fn connect(port: u16, password: &str) -> MariaDbPoolProvider {
    for _ in 0..30 {
        if let Ok(provider) = MariaDbPoolProvider::connect(
            MariaDbConfig::plaintext_loopback("127.0.0.1", port, "root", "neotales_test")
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
    panic!("disposable MariaDB did not accept connections");
}

async fn verify_create_and_introspect(pool: &MariaDbPoolProvider) {
    pool.schema()
        .create_if_not_exists("authors", |t| {
            t.id();
            t.uuid("external_id").unique();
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
        })
        .await
        .expect("create items");

    // MariaDB-specific IF NOT EXISTS on index creation
    pool.schema()
        .op(CreateIndex::new("items", ["sku", "qty"]).if_not_exists())
        .await
        .expect("create index if not exists");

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
            .has_index("items", "items_sku_qty_index")
            .await
            .expect("has_index")
    );
    let cols = pool
        .schema()
        .columns("authors")
        .await
        .expect("author columns");
    let ext_col = cols
        .iter()
        .find(|c| c.name == "external_id")
        .expect("uuid col");
    assert_eq!(ext_col.type_name, "uuid");
    let fks = pool.schema().foreign_keys("items").await.expect("fks");
    assert_eq!(fks.len(), 1);
    assert_eq!(fks[0].foreign_table, "authors");
}

async fn verify_alter_and_drop(pool: &MariaDbPoolProvider) {
    pool.schema()
        .alter("items", |t| {
            t.string("tag").nullable().after("sku");
            t.string("sku").length(128).nullable().change();
            t.rename_column("tag", "label");
            t.rename_index("items_sku_qty_index", "idx_items_sku_qty");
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
            .has_index("items", "idx_items_sku_qty")
            .await
            .expect("renamed idx")
    );

    // MariaDB supports DROP INDEX IF EXISTS
    pool.schema()
        .drop_index_if_exists("items", "idx_items_sku_qty")
        .await
        .expect("drop index if exists");
    assert!(
        !pool
            .schema()
            .has_index("items", "idx_items_sku_qty")
            .await
            .expect("index dropped")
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
}

async fn verify_views_and_truncate(pool: &MariaDbPoolProvider) {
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
                "insert into items (id, author_id, sku, qty) values (1, 10, 'MARIADB-1', 4)",
                QueryOptions::new(),
            )
            .await?;
            tx.execute_async(
                "insert into authors (id, external_id, email) values (10, '00000000-0000-4000-8000-000000000010', 'ada@example.org')",
                QueryOptions::new(),
            )
            .await?;
            Ok(())
        })
        .await
        .expect("without_foreign_key_constraints");

    let row = pool
        .fetch_one_async(
            "select sku from item_skus where id = 1",
            QueryOptions::new().limit(RowLimit::new(1, 1024).unwrap()),
        )
        .await
        .expect("select view");
    assert_eq!(row.read_at::<String>(0).expect("sku"), "MARIADB-1");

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
#[ignore = "requires Docker (MariaDB 11.4 container)"]
async fn mariadb_schema_builder_live_contract() {
    let password = disposable_password();
    let container = start_mariadb(&password).await;
    assert_no_published_ports(&container);
    let ip: IpAddr = container.get_bridge_ip_address().await.expect("bridge ip");
    let proxy_port = loopback_proxy(SocketAddr::new(ip, 3306)).await;
    let pool = connect(proxy_port, &password).await;

    verify_create_and_introspect(&pool).await;
    verify_alter_and_drop(&pool).await;
    verify_views_and_truncate(&pool).await;
    verify_check_replacement(&pool).await;

    let plan = SchemaBuilder::new()
        .create("plan_items", |t| {
            t.id();
            t.string("label");
        })
        .create_index("plan_items", ["label"])
        .rename("plan_items", "plan_entries")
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

    MariaDbPoolProvider::close(&pool).await;
}

async fn verify_check_replacement(pool: &MariaDbPoolProvider) {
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
    assert!(
        pool.execute_async("insert into check_items values (1)", QueryOptions::new())
            .await
            .is_err()
    );
    pool.execute_async("insert into check_items values (2)", QueryOptions::new())
        .await
        .unwrap();
    pool.schema()
        .create_view_if_not_exists(
            "check_view",
            ViewBody::trusted_sql("select value from check_items"),
        )
        .await
        .unwrap();
    pool.schema()
        .create_view_if_not_exists("check_view", ViewBody::trusted_sql("select 99"))
        .await
        .unwrap();
    pool.schema().drop_view("check_view").await.unwrap();
    pool.schema().drop("check_items").await.unwrap();
}

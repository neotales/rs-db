//! Live `ClickHouse` 24.8 integration coverage for [`neotales_dbapi::schema`].
//!
//! Requires Docker. Marked `#[ignore]` so `cargo test` stays fixture-free.
//!
//! Exercises:
//! - fail-closed `ErrorKind::Unsupported` on trait write/transaction DDL & index/FK introspection
//! - `ClickHouseSession::execute_no_count` executing rendered `CreateSchema`, `CreateTable`,
//!   `CreateView`, `DropView`, `DropTable`, and `DropSchema` SQL
//! - raw client execution of `AlterTable`, `TruncateTable`, and `RenameTable` SQL
//! - live `pool.schema()` introspection (`tables`, `has_table`, `columns`, `has_columns`, `views`,
//!   `has_view`).

use std::{
    net::{IpAddr, SocketAddr},
    process::Command,
    time::Duration,
};

use futures_util::StreamExt;
use klickhouse::{Client, ClientOptions, QueryEvent};
use neotales_dbapi::query::prelude::*;
use neotales_dbapi::query::{Select, SelectItem, TableRef};
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{Dialect, ErrorKind, Pool, QueryOptions};
use neotales_dbapi_clickhouse::{ClickHouseConfig, ClickHousePoolProvider};
use testcontainers::{ContainerAsync, GenericImage, ImageExt, core::WaitFor, runners::AsyncRunner};

const IMAGE: &str = "clickhouse/clickhouse-server";
const TAG: &str =
    "24.8-alpine@sha256:b002e56ed5c16e224c312527f6fcba7e77216fec5d7a88a7828f59efc614feb5";
const NATIVE_PORT: u16 = 9000;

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

async fn start_clickhouse(password: &str) -> ContainerAsync<GenericImage> {
    GenericImage::new(IMAGE, TAG)
        .with_wait_for(WaitFor::seconds(2))
        .with_env_var("CLICKHOUSE_PASSWORD", password)
        .with_env_var("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
        .with_host_config_modifier(|host_config| {
            host_config.publish_all_ports = Some(false);
            host_config.port_bindings = Some(std::collections::HashMap::new());
        })
        .start()
        .await
        .expect("ClickHouse container")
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

async fn connect(port: u16, password: &str) -> (ClickHousePoolProvider, Client) {
    let options = ClientOptions::default()
        .with_username("default".to_owned())
        .with_password(password.to_owned())
        .with_default_database("default".to_owned())
        .with_tcp_nodelay(true)
        .with_settings(klickhouse::IndexMap::default());
    for _ in 0..30 {
        let cfg = ClickHouseConfig::plaintext_loopback("127.0.0.1", port, "default", "default")
            .expect("loopback config")
            .password(password)
            .connect_timeout(Duration::from_secs(2))
            .request_timeout(Duration::from_secs(10));
        if let Ok(provider) = ClickHousePoolProvider::connect(cfg).await
            && let Ok(client) =
                Client::connect(SocketAddr::from(([127, 0, 0, 1], port)), options.clone()).await
        {
            return (provider, client);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    panic!("disposable ClickHouse did not accept connections");
}

async fn raw_exec(client: &Client, sql: &str) {
    let mut events = client
        .query_events(sql, None)
        .await
        .unwrap_or_else(|err| panic!("raw ClickHouse SQL failed `{sql}`: {err:?}"));
    while let Some(event) = events.next().await {
        match event.unwrap_or_else(|err| panic!("raw event failed `{sql}`: {err:?}")) {
            QueryEvent::Data(_) => {}
            QueryEvent::EndOfStream => return,
            _ => panic!("unsupported query event"),
        }
    }
    panic!("raw ClickHouse SQL ended without EndOfStream: `{sql}`");
}

async fn verify_fail_closed_contracts(pool: &ClickHousePoolProvider) {
    let create_err = pool
        .schema()
        .create("rejected", |t| {
            t.big_integer("id");
        })
        .await
        .expect_err("trait create must fail closed on ClickHouse");
    assert_eq!(create_err.kind(), ErrorKind::Unsupported);

    let idx_err = pool
        .schema()
        .indexes("events")
        .await
        .expect_err("indexes introspection unsupported on ClickHouse");
    assert_eq!(idx_err.kind(), ErrorKind::Unsupported);

    let fk_err = pool
        .schema()
        .foreign_keys("events")
        .await
        .expect_err("fk introspection unsupported on ClickHouse");
    assert_eq!(fk_err.kind(), ErrorKind::Unsupported);

    let no_fk_err = pool
        .schema()
        .without_foreign_key_constraints(async |_tx| Ok(()))
        .await
        .expect_err("without_foreign_key_constraints unsupported on ClickHouse");
    assert_eq!(no_fk_err.kind(), ErrorKind::Unsupported);
}

async fn verify_create_and_alter(pool: &ClickHousePoolProvider, client: &Client) {
    let up = SchemaBuilder::new()
        .create_schema_if_not_exists("analytics")
        .create("analytics.events", |t| {
            t.big_integer("id");
            t.uuid("trace_id");
            t.string("kind").length(64).comment("event kind");
            t.json("payload").nullable();
            t.decimal("amount", 10, 2);
            t.enumeration("severity", ["info", "warn", "error"]);
            t.date_time_tz("occurred_at").precision(3);
            t.clickhouse_engine("ReplacingMergeTree()");
            t.clickhouse_order_by(["kind", "id"]);
            t.clickhouse_partition_by("toYYYYMM(occurred_at)");
        })
        .build();

    let mut ch = pool.acquire_clickhouse().await.expect("acquire clickhouse");
    for stmt in up.to_sql(Dialect::ClickHouse).expect("up sql") {
        ch.execute_no_count(&stmt, QueryOptions::new())
            .await
            .unwrap_or_else(|err| panic!("execute_no_count `{stmt}`: {err:?}"));
    }

    assert!(
        pool.schema()
            .has_table("analytics.events")
            .await
            .expect("has analytics.events")
    );
    assert!(
        pool.schema()
            .has_columns(
                "analytics.events",
                [
                    "id",
                    "trace_id",
                    "kind",
                    "payload",
                    "amount",
                    "severity",
                    "occurred_at"
                ],
            )
            .await
            .expect("has_columns")
    );

    let alter = AlterTable::new("analytics.events", |t| {
        t.string("source").nullable().after("kind");
        t.text("payload").nullable().change();
        t.rename_column("source", "origin");
    });
    for stmt in alter.to_sql(Dialect::ClickHouse).expect("alter sql") {
        raw_exec(client, &stmt).await;
    }
    assert!(
        pool.schema()
            .has_column("analytics.events", "origin")
            .await
            .expect("origin col")
    );

    let drop_col = AlterTable::new("analytics.events", |t| {
        t.drop_column("origin");
    });
    for stmt in drop_col.to_sql(Dialect::ClickHouse).expect("drop col sql") {
        raw_exec(client, &stmt).await;
    }
    assert!(
        !pool
            .schema()
            .has_column("analytics.events", "origin")
            .await
            .expect("origin dropped")
    );
}

async fn verify_views_truncate_rename_and_drop(pool: &ClickHousePoolProvider, client: &Client) {
    let mut ch = pool.acquire_clickhouse().await.expect("acquire clickhouse");
    let view_select = Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: col("kind"),
            alias: None,
        })
        .from(TableRef::with_schema("analytics", "events").expect("analytics.events"));
    let create_view = CreateView::new("analytics.event_kinds", view_select);
    // Verified against 24.8: name-only table properties fail with server syntax error 62.
    assert_eq!(
        create_view
            .clone()
            .columns(["event_id", "event_kind"])
            .to_sql(Dialect::ClickHouse)
            .unwrap_err()
            .kind(),
        ErrorKind::Unsupported
    );
    for stmt in create_view.to_sql(Dialect::ClickHouse).expect("view sql") {
        ch.execute_no_count(&stmt, QueryOptions::new())
            .await
            .expect("create clickhouse view");
    }
    assert!(
        pool.schema()
            .has_view("analytics.event_kinds")
            .await
            .expect("has view")
    );

    ch.execute_no_count(
        "insert into analytics.events (id, trace_id, kind, amount, severity, occurred_at) \
         values (1, '00000000-0000-4000-8000-000000000001', 'boot', 12.50, 'info', '2026-01-01 00:00:00.000')",
        QueryOptions::new(),
    )
    .await
    .expect("insert event");

    let trunc = TruncateTable::new("analytics.events");
    for stmt in trunc.to_sql(Dialect::ClickHouse).expect("truncate sql") {
        raw_exec(client, &stmt).await;
    }

    let rename = RenameTable::new("analytics.events", "analytics.event_log");
    for stmt in rename.to_sql(Dialect::ClickHouse).expect("rename sql") {
        raw_exec(client, &stmt).await;
    }
    assert!(
        pool.schema()
            .has_table("analytics.event_log")
            .await
            .expect("renamed table exists")
    );

    // Rollback view + renamed table + database using Drop* statements via execute_no_count
    let cleanup = SchemaBuilder::new()
        .drop_view_if_exists("analytics.event_kinds")
        .drop_if_exists("analytics.event_log")
        .drop_schema_if_exists("analytics")
        .build();
    for stmt in cleanup.to_sql(Dialect::ClickHouse).expect("cleanup sql") {
        ch.execute_no_count(&stmt, QueryOptions::new())
            .await
            .expect("cleanup drop");
    }
    assert!(
        !pool
            .schema()
            .has_table("analytics.event_log")
            .await
            .expect("table gone")
    );
}

#[tokio::test]
#[ignore = "requires Docker (ClickHouse 24.8 container)"]
async fn clickhouse_schema_builder_live_contract() {
    let password = disposable_password();
    let container = start_clickhouse(&password).await;
    assert_no_published_ports(&container);
    let ip: IpAddr = container.get_bridge_ip_address().await.expect("bridge ip");
    let proxy_port = loopback_proxy(SocketAddr::new(ip, NATIVE_PORT)).await;
    let (pool, client) = connect(proxy_port, &password).await;

    verify_fail_closed_contracts(&pool).await;
    verify_create_and_alter(&pool, &client).await;
    verify_views_truncate_rename_and_drop(&pool, &client).await;

    // Default database round-trip using SchemaPlan + to_down_plan() via execute_no_count
    let plan = SchemaBuilder::new()
        .create_table("default_items", |t| {
            t.big_integer("id");
            t.string("label");
        })
        .build();
    let mut ch = pool.acquire_clickhouse().await.expect("acquire clickhouse");
    for stmt in plan.to_sql(Dialect::ClickHouse).expect("plan up") {
        ch.execute_no_count(&stmt, QueryOptions::new())
            .await
            .expect("plan up exec");
    }
    assert!(
        pool.schema()
            .tables()
            .await
            .expect("tables")
            .iter()
            .any(|t| t.name == "default_items")
    );
    let down = plan.to_down_plan().expect("down plan");
    for stmt in down.to_sql(Dialect::ClickHouse).expect("plan down") {
        ch.execute_no_count(&stmt, QueryOptions::new())
            .await
            .expect("plan down exec");
    }
    assert!(
        !pool
            .schema()
            .has_table("default_items")
            .await
            .expect("default_items dropped")
    );

    pool.close();
}

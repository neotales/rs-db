//! Blueprint DDL migration tests for [`neotales_migration_clickhouse::ClickHouseBackend`].

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::process::Command;
use std::time::Duration;

#[cfg(not(feature = "experimental-native-migrations"))]
use neotales_dbapi::ErrorKind;
use neotales_dbapi::Pool;
use neotales_dbapi::query::prelude::*;
use neotales_dbapi::query::{Select, SelectItem, TableRef};
use neotales_dbapi::schema::CreateView;
#[cfg(feature = "experimental-native-migrations")]
use neotales_dbapi::{QueryOptions, RowLimit};
use neotales_dbapi_clickhouse::{ClickHouseConfig, ClickHousePoolProvider};
use neotales_migration::FlattenManifest;
use neotales_migration::schema::{SchemaDialect, SchemaMigration, SchemaMigrations};
use neotales_migration_clickhouse::{ClickHouseBackend, Error};
use testcontainers::{ContainerAsync, GenericImage, ImageExt, core::WaitFor, runners::AsyncRunner};

const IMAGE: &str = "clickhouse/clickhouse-server";
const TAG: &str =
    "24.8-alpine@sha256:b002e56ed5c16e224c312527f6fcba7e77216fec5d7a88a7828f59efc614feb5";

fn build_events_suite() -> (SchemaMigrations, SchemaMigration) {
    let view_select = Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: col("kind"),
            alias: None,
        })
        .from(TableRef::new("events").expect("events"));

    // ClickHouseBackend executes one CREATE/DROP/INSERT statement per migration via execute_no_count.
    let suite = SchemaMigrations::new()
        .migration(1, "create_events", |b| {
            b.create_table("events", |t| {
                t.id();
                t.string("kind");
                t.string("payload").nullable();
            })
        })
        .migration(2, "create_event_tags", |b| {
            b.create_table("event_tags", |t| {
                t.id();
                t.string("tag");
            })
        })
        .migration(3, "create_event_kinds_view", |b| {
            b.create_view(CreateView::new("event_kinds", view_select.clone()))
        });

    let baseline = SchemaMigration::new(10, "baseline_events", |b| {
        b.create_table("events", |t| {
            t.id();
            t.string("kind");
            t.string("payload").nullable();
        })
        .create_table("event_tags", |t| {
            t.id();
            t.string("tag");
        })
        .create_view(CreateView::new("event_kinds", view_select))
    })
    .into_baseline();

    (suite, baseline)
}

#[test]
fn clickhouse_blueprint_migrations_compile_deterministically() {
    let (suite, baseline) = build_events_suite();
    let compiled = suite
        .compile(SchemaDialect::ClickHouse)
        .expect("compile clickhouse suite");
    assert_eq!(compiled.as_slice().len(), 3);
    assert!(compiled.as_slice()[0].up().contains("MergeTree"));
    assert!(
        compiled.as_slice()[1]
            .down()
            .expect("auto down")
            .contains("drop table if exists `event_tags`")
    );
    let base = baseline
        .compile(SchemaDialect::ClickHouse)
        .expect("compile baseline");
    let manifest =
        FlattenManifest::new(compiled.as_slice().to_vec(), base).expect("flatten manifest");
    assert_eq!(manifest.baseline().version(), 10);

    // Static ALTER compilation works for raw DDL, while ClickHouseBackend fails closed on non-CREATE/DROP statements.
    let alter_only = SchemaMigrations::new()
        .migration(1, "alter_events", |b| {
            b.alter_table("events", |t| {
                t.string("payload").nullable();
            })
        })
        .compile(SchemaDialect::ClickHouse)
        .expect("static alter compiles");
    assert!(
        alter_only.as_slice()[0]
            .up()
            .contains("alter table `events`")
    );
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

async fn start_clickhouse(password: &str) -> ContainerAsync<GenericImage> {
    GenericImage::new(IMAGE, TAG)
        .with_wait_for(WaitFor::seconds(2))
        .with_env_var("CLICKHOUSE_PASSWORD", password)
        .with_env_var("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
        .with_host_config_modifier(|host_config| {
            host_config.publish_all_ports = Some(false);
            host_config.port_bindings = Some(HashMap::new());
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
                inbound.set_nodelay(true).expect("nodelay");
                if let Ok(mut outbound) = tokio::net::TcpStream::connect(target).await {
                    outbound.set_nodelay(true).expect("nodelay");
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });
    port
}

async fn connect(port: u16, password: &str) -> ClickHousePoolProvider {
    for _ in 0..30 {
        let cfg = ClickHouseConfig::plaintext_loopback("127.0.0.1", port, "default", "default")
            .expect("loopback config")
            .password(password)
            .connect_timeout(Duration::from_secs(2))
            .request_timeout(Duration::from_secs(10));
        if let Ok(provider) = ClickHousePoolProvider::connect(cfg).await
            && provider.acquire_clickhouse().await.is_ok()
        {
            return provider;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    panic!("disposable ClickHouse did not accept connections");
}

#[tokio::test]
#[ignore = "requires Docker"]
#[cfg(not(feature = "experimental-native-migrations"))]
async fn clickhouse_backend_rejects_blueprint_migrations_without_feature() {
    let password = disposable_password();
    let container = start_clickhouse(&password).await;
    assert_no_published_ports(&container);
    let ip: IpAddr = container.get_bridge_ip_address().await.expect("bridge ip");
    let port = loopback_proxy(SocketAddr::new(ip, 9000)).await;
    let pool = connect(port, &password).await;

    let backend = ClickHouseBackend::new("default", "schema_history", Duration::from_secs(5))
        .expect("backend");
    let (suite, _) = build_events_suite();
    let migrations = suite
        .compile(SchemaDialect::ClickHouse)
        .expect("compile clickhouse");

    let err = backend
        .up(
            &pool,
            "analytics",
            &migrations,
            "fp-v1",
            &["events", "event_tags", "event_kinds"],
        )
        .await
        .expect_err("non-experimental build must fail closed");
    assert!(matches!(err, Error::Database(db_err) if db_err.kind() == ErrorKind::Unsupported));

    pool.close();
}

#[tokio::test]
#[ignore = "requires Docker"]
#[cfg(feature = "experimental-native-migrations")]
async fn live_clickhouse_blueprint_migrations_up_and_down() {
    let password = disposable_password();
    let container = start_clickhouse(&password).await;
    assert_no_published_ports(&container);
    let ip: IpAddr = container.get_bridge_ip_address().await.expect("bridge ip");
    let port = loopback_proxy(SocketAddr::new(ip, 9000)).await;
    let pool = connect(port, &password).await;

    let backend = ClickHouseBackend::new("default", "schema_history", Duration::from_secs(5))
        .expect("backend");
    let (suite, baseline) = build_events_suite();
    let migrations = suite
        .compile(SchemaDialect::ClickHouse)
        .expect("compile clickhouse");
    let managed = ["events", "event_tags", "event_kinds"];

    let state = backend
        .up(&pool, "analytics", &migrations, "fp-v1", &managed)
        .await
        .expect("up");
    assert_eq!(state.applied_count(), 3);

    assert!(pool.schema().has_table("events").await.expect("events"));
    assert!(pool.schema().has_table("event_tags").await.expect("tags"));
    assert!(
        pool.schema()
            .has_columns("events", ["id", "kind", "payload"])
            .await
            .expect("columns")
    );
    assert!(pool.schema().has_view("event_kinds").await.expect("view"));

    let mut ch = pool.acquire_clickhouse().await.expect("acquire clickhouse");
    ch.execute_no_count(
        "insert into events (id, kind, payload) values (1, 'boot', 'ok')",
        QueryOptions::new(),
    )
    .await
    .expect("insert event");
    let rows = pool
        .fetch_all_async(
            "select kind from event_kinds order by id",
            QueryOptions::new().limit(RowLimit::DEFAULT),
        )
        .await
        .expect("select view");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].read_at::<Vec<u8>>(0).expect("kind"), b"boot");

    let rolled_back = backend
        .down(&pool, "analytics", &migrations, "fp-v1", 3, &managed)
        .await
        .expect("down");
    assert_eq!(rolled_back.applied_count(), 0);
    assert!(!pool.schema().has_view("event_kinds").await.unwrap());
    assert!(!pool.schema().has_table("event_tags").await.unwrap());
    assert!(!pool.schema().has_table("events").await.unwrap());

    let base = baseline
        .compile(SchemaDialect::ClickHouse)
        .expect("compile base");
    let manifest = FlattenManifest::new(migrations.as_slice().to_vec(), base).expect("manifest");
    assert!(matches!(
        backend
            .flatten(&pool, "analytics", &manifest, "fp-v1", &managed)
            .await,
        Err(Error::UnsupportedFlatten)
    ));

    pool.close();
}

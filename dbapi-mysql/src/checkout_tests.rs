//! Checkout regressions using the underlying pooled MySQL wire transport.

use super::{MySqlConfig, MySqlPoolProvider, MySqlSession};
use neotales_dbapi::{Dialect, ErrorKind};
use neotales_dbapi_tls::TlsMode;
use neotales_mysql_wire::{DecodePolicy, WireConfig, WireConn};
use std::{
    fmt::Write as _,
    io,
    net::SocketAddr,
    time::{Duration, Instant},
};
use testcontainers::{
    GenericImage, ImageExt,
    core::{WaitFor, wait::LogWaitStrategy},
    runners::AsyncRunner,
};

const MAX_READINESS_ATTEMPTS: usize = 30;
// MySQL's temporary server and its X plugin both report generic readiness
// before the final server starts listening on the classic protocol port.
const MYSQL_FINAL_READY: &str = "port: 3306 ";

fn readiness_category(error_kind: ErrorKind) -> (&'static str, bool) {
    match error_kind {
        ErrorKind::Connection | ErrorKind::Timeout => ("transient_connection", true),
        _ => ("other", false),
    }
}

fn should_retry(attempt: usize, transient: bool) -> bool {
    transient && attempt < MAX_READINESS_ATTEMPTS
}

fn server_log_readiness(prefix: &str) -> LogWaitStrategy {
    if prefix == "MYSQL" {
        LogWaitStrategy::stdout_or_stderr(MYSQL_FINAL_READY)
    } else {
        LogWaitStrategy::stdout_or_stderr("ready for connections").with_times(2)
    }
}

async fn wait_for_readiness(wire_config: &WireConfig, started: Instant) {
    for attempt in 1..=MAX_READINESS_ATTEMPTS {
        let result = WireConn::connect(wire_config).await;
        let (category, transient) = match result {
            Ok(mut conn) => {
                conn.quit().await;
                eprintln!(
                    "fixture stage=readiness_complete attempt={attempt} elapsed_ms={}",
                    started.elapsed().as_millis()
                );
                return;
            }
            Err(error) => readiness_category(error.kind()),
        };
        eprintln!(
            "fixture stage=readiness_connect attempt={attempt} elapsed_ms={} category={category}",
            started.elapsed().as_millis()
        );
        assert!(
            should_retry(attempt, transient),
            "fixture stage=readiness_failed attempt={attempt} category={category}"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn connection_id(
    pool: &neotales_dbapi::pool::AsyncPool<super::MySqlManager>,
    set_cmd: Option<&str>,
) -> i64 {
    let (id, lease) = dirty_connection_lease(pool, set_cmd).await;
    drop(lease);
    id
}

async fn dirty_connection_lease(
    pool: &neotales_dbapi::pool::AsyncPool<super::MySqlManager>,
    set_cmd: Option<&str>,
) -> (i64, neotales_dbapi::pool::Lease<super::MySqlManager>) {
    let mut lease = pool.acquire().await.unwrap();
    let mut guard = lease.guard().unwrap();
    let rows = guard
        .conn_mut()
        .wire
        .fetch_text(
            "SELECT CONNECTION_ID()",
            neotales_dbapi::RowLimit::new(1, 1024).unwrap(),
        )
        .await
        .unwrap();
    let id = rows[0][0].get_ordinal::<i64>(0).unwrap();
    if let Some(cmd) = set_cmd {
        guard.conn_mut().wire.execute_text(cmd).await.unwrap();
    }
    guard.finish(true);
    (id, lease)
}

async fn rejects_and_discards_unsafe_charset(image: &str, tag: &str, prefix: &str) {
    let started = Instant::now();
    let mut random = [0u8; 24];
    getrandom::fill(&mut random).expect("OS random source");
    let mut password = String::from("Nt-");
    for byte in random {
        write!(password, "{byte:02x}").unwrap();
    }
    let container = GenericImage::new(image, tag)
        .with_wait_for(WaitFor::log(server_log_readiness(prefix)))
        .with_env_var(format!("{prefix}_ROOT_PASSWORD"), &password)
        .with_env_var(format!("{prefix}_ROOT_HOST"), "%")
        .with_env_var(format!("{prefix}_DATABASE"), "neotales_test")
        .with_host_config_modifier(|config| {
            config.publish_all_ports = Some(false);
            config.port_bindings = Some(std::collections::HashMap::new());
        })
        .with_startup_timeout(Duration::from_secs(180))
        .start()
        .await
        .expect("disposable database startup");
    eprintln!(
        "fixture stage=container_ready elapsed_ms={}",
        started.elapsed().as_millis()
    );
    let target = SocketAddr::new(container.get_bridge_ip_address().await.unwrap(), 3306);
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let proxy = tokio::spawn(async move {
        while let Ok((mut inbound, _)) = listener.accept().await {
            tokio::spawn(async move {
                if let Ok(mut outbound) = tokio::net::TcpStream::connect(target).await {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });
    let wire_cfg = WireConfig {
        host: "127.0.0.1".into(),
        port,
        user: "root".into(),
        password: Some(password.clone().into()),
        database: "neotales_test".into(),
        tls: TlsMode::PlaintextLoopbackOnly,
        connect_timeout: Duration::from_secs(5),
        decode_policy: DecodePolicy::StrictDbapi,
    };
    wait_for_readiness(&wire_cfg, started).await;
    let config = MySqlConfig::plaintext_loopback("127.0.0.1", port, "root", "neotales_test")
        .unwrap()
        .password(password)
        .max_connections(1);
    let provider = MySqlPoolProvider::connect(config).await.unwrap();

    for (variable, command) in [
        (
            "character_set_client",
            "SET SESSION character_set_client = gbk",
        ),
        (
            "character_set_connection",
            "SET SESSION character_set_connection = gbk",
        ),
        (
            "character_set_results",
            "SET SESSION character_set_results = gbk",
        ),
    ] {
        // Returning a mutated lease to the pool must reset session state via COM_RESET_CONNECTION.
        let reset_id = connection_id(&provider.pool, Some(command)).await;
        let clean = MySqlSession::acquire(&provider.pool, Dialect::MySql)
            .await
            .unwrap();
        drop(clean);
        let reused_id = connection_id(&provider.pool, None).await;
        assert_eq!(
            reset_id, reused_id,
            "{variable}: COM_RESET_CONNECTION should safely allow reuse"
        );

        // If a lease enters checkout already in an unsafe charset, checkout fails closed and discards it.
        let (old_id, dirty_lease) = dirty_connection_lease(&provider.pool, Some(command)).await;
        let error = MySqlSession::from_lease(dirty_lease, Dialect::MySql)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported, "{variable}");
        let new_id = connection_id(&provider.pool, None).await;
        assert_ne!(old_id, new_id, "{variable}: physical connection was reused");
    }
    provider.close().await;
    proxy.abort();
}

#[test]
fn readiness_retry_categories_are_explicit_and_bounded() {
    for kind in [ErrorKind::Connection, ErrorKind::Timeout] {
        let (_, transient) = readiness_category(kind);
        assert!(should_retry(1, transient));
        assert!(!should_retry(MAX_READINESS_ATTEMPTS, transient));
    }
    for kind in [
        ErrorKind::InvalidArgument,
        ErrorKind::Unsupported,
        ErrorKind::Decode,
    ] {
        let (_category, transient) = readiness_category(kind);
        assert!(!should_retry(1, transient));
    }
    let _ = io::ErrorKind::ConnectionRefused;
    assert!(should_retry(MAX_READINESS_ATTEMPTS - 1, true));
    assert!(!should_retry(MAX_READINESS_ATTEMPTS + 1, true));
}

#[test]
fn mysql_final_readiness_marker_excludes_temporary_and_x_plugin_ports() {
    assert!("ready for connections. port: 3306  MySQL".contains(MYSQL_FINAL_READY));
    assert!(!"ready for connections. port: 0  MySQL".contains(MYSQL_FINAL_READY));
    assert!(!"ready for connections. port: 33060 ".contains(MYSQL_FINAL_READY));
}

#[tokio::test]
#[ignore = "requires Docker; run tests/live.sh"]
async fn checkout_rejects_gbk_mysql() {
    rejects_and_discards_unsafe_charset(
        "mysql",
        "8.4@sha256:a81d043930e51745522bd5c430961cf8286f0a23f0a9a2a6e0108f7ea71b0902",
        "MYSQL",
    )
    .await;
}

#[tokio::test]
#[ignore = "requires Docker; run tests/live.sh"]
async fn checkout_rejects_gbk_mariadb() {
    rejects_and_discards_unsafe_charset(
        "mariadb",
        "11.4@sha256:5e73baf8179b29f115101bb102763a47a017361f3e9792daccba6646c3ab1532",
        "MARIADB",
    )
    .await;
}

//! Owned, digest-pinned local sqld fixtures. Never uses vendor credentials.
use std::{
    net::{IpAddr, SocketAddr},
    process::Command,
    time::Duration,
};

use neotales_dbapi_libsql::{LibsqlConfig, LibsqlPoolProvider};

const IMAGE: &str = "ghcr.io/tursodatabase/libsql-server@sha256:6dd3eb276d9d3604e4a48ac4a999a2e267814732d57d7e94c04ba71482333a67";
const OWNER: &str = "neotales.rs-db.sqld-test";

pub(crate) struct Container {
    id: String,
    network: String,
}

impl Drop for Container {
    fn drop(&mut self) {
        let mut removed = true;
        if !self.id.is_empty() {
            let inspected = Command::new("docker")
                .args([
                    "inspect",
                    "--format",
                    "{{index .Config.Labels \"neotales.rs-db.sqld-test\"}}",
                    &self.id,
                ])
                .output();
            if inspected.is_ok_and(|out| out.status.success() && out.stdout == b"owned\n") {
                removed = Command::new("docker")
                    .args(["rm", "-f", &self.id])
                    .output()
                    .is_ok_and(|out| out.status.success());
            } else {
                removed = false;
            }
        }
        removed &= Command::new("docker")
            .args(["network", "rm", &self.network])
            .output()
            .is_ok_and(|out| out.status.success());
        if !std::thread::panicking() {
            assert!(removed, "owned sqld fixture cleanup failed");
        }
    }
}

#[allow(dead_code)] // Only the model target runs this shared fixture lifecycle regression.
pub(crate) fn assert_cleanup_on_failure() {
    let container = start_sqld();
    let id = container.id.clone();
    let network = container.network.clone();
    let result = std::panic::catch_unwind(move || {
        let _owned = container;
        panic!("intentional fixture failure");
    });
    assert!(result.is_err());
    for (kind, resource) in [("container", id), ("network", network)] {
        let output = Command::new("docker")
            .args([kind, "inspect", &resource])
            .output()
            .unwrap();
        assert!(!output.status.success(), "fixture leaked after unwinding");
    }
}

#[allow(dead_code)] // The authenticated target uses the keyed constructor instead.
pub(crate) fn start_sqld() -> Container {
    start_authenticated_sqld(None)
}

/// The optional key is public Ed25519 verification material, not a signing key.
pub(crate) fn start_authenticated_sqld(public_key: Option<&str>) -> Container {
    let network = format!(
        "rs-db-sqld-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let output = Command::new("docker")
        .args([
            "network",
            "create",
            "--internal",
            "--label",
            &format!("{OWNER}=owned"),
            &network,
        ])
        .output()
        .expect("create internal fixture network");
    assert!(output.status.success(), "create internal fixture network");
    // Arm network cleanup before starting the container.
    let mut container = Container {
        id: String::new(),
        network,
    };
    let mut command = Command::new("docker");
    command.args([
        "run",
        "--pull",
        "never",
        "--detach",
        "--rm",
        "--label",
        &format!("{OWNER}=owned"),
        "--network",
        &container.network,
        "--env",
        "SQLD_HTTP_LISTEN_ADDR=0.0.0.0:8080",
    ]);
    if let Some(key) = public_key {
        command.args(["--env", &format!("SQLD_AUTH_JWT_KEY={key}")]);
    }
    let output = command.arg(IMAGE).output().expect("docker run");
    assert!(output.status.success(), "docker run failed");
    String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .clone_into(&mut container.id);
    assert!(!container.id.is_empty());
    assert_no_published_ports(&container);
    container
}

pub(crate) fn bridge_address(container: &Container) -> SocketAddr {
    let output = Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
            &container.id,
        ])
        .output()
        .expect("docker inspect");
    assert!(output.status.success(), "docker inspect failed");
    let ip: IpAddr = String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .expect("bridge address");
    SocketAddr::new(ip, 8080)
}

pub(crate) fn assert_no_published_ports(container: &Container) {
    let output = Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{.HostConfig.PublishAllPorts}}|{{json .HostConfig.PortBindings}}",
            &container.id,
        ])
        .output()
        .expect("docker inspect");
    assert!(output.status.success(), "docker inspect failed");
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        matches!(text.trim(), "false|null" | "false|{}"),
        "fixture published ports"
    );
}

pub(crate) async fn loopback_proxy(target: SocketAddr) -> u16 {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("loopback listener");
    let port = listener.local_addr().unwrap().port();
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

#[allow(dead_code)] // The TLS target connects through the production remote constructor.
pub(crate) async fn connect(port: u16) -> LibsqlPoolProvider {
    for _ in 0..30 {
        if let Ok(pool) = LibsqlPoolProvider::connect(
            LibsqlConfig::plaintext_loopback(format!("http://127.0.0.1:{port}"), "")
                .unwrap()
                .max_connections(8)
                .acquire_timeout(Duration::from_secs(5)),
        )
        .await
        {
            return pool;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("disposable sqld did not become ready");
}

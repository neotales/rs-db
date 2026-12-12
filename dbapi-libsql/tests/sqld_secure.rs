//! Client TLS identity + real sqld JWT enforcement, not native sqld TLS or hosted Turso.
use std::{
    io::Write,
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use neotales_dbapi::prelude::*;
use neotales_dbapi_libsql::{LibsqlConfig, LibsqlPoolProvider};
use ring::signature::{Ed25519KeyPair, KeyPair};
use rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer};
use tokio_rustls::TlsAcceptor;

#[path = "support/models.rs"]
mod models;
#[path = "support/sqld.rs"]
mod sqld;

const CHILD: &str = "SQLD_TLS_CHILD";

fn jwt(key: &Ed25519KeyPair, expires: u64) -> String {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(format!(r#"{{"exp":{expires},"a":"rw"}}"#));
    let message = format!("{header}.{claims}");
    let signature = URL_SAFE_NO_PAD.encode(key.sign(message.as_bytes()).as_ref());
    format!("{message}.{signature}")
}

fn certificates() -> (String, Vec<u8>, Vec<u8>) {
    let mut ca_params = rcgen::CertificateParams::new(vec![]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.not_before = time::OffsetDateTime::now_utc() - time::Duration::minutes(5);
    ca_params.not_after = time::OffsetDateTime::now_utc() + time::Duration::hours(1);
    ca_params.key_usages = vec![rcgen::KeyUsagePurpose::KeyCertSign];
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let mut leaf_params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
    leaf_params.not_before = ca_params.not_before;
    leaf_params.not_after = ca_params.not_after;
    leaf_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);
    let leaf = leaf_params.signed_by(&leaf_key, &issuer).unwrap();
    // rcgen's PEM feature is off; encode only the public CA certificate here.
    let pem = format!(
        "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
        base64::engine::general_purpose::STANDARD.encode(ca.der())
    );
    (pem, leaf.der().to_vec(), leaf_key.serialize_der())
}

async fn secure_connect(url: String, token: &str) -> Result<LibsqlPoolProvider, DbError> {
    LibsqlPoolProvider::connect(
        LibsqlConfig::remote(url, token).acquire_timeout(Duration::from_secs(3)),
    )
    .await
}

async fn child(case: &str) {
    // Test tokens arrive through stdin, never argv, diagnostics, or persistent files.
    let tokens: [String; 2] = serde_json::from_reader(std::io::stdin()).unwrap();
    let port = std::env::var("SQLD_TLS_PORT").unwrap();
    let host = if case == "wrong-name" {
        "127.0.0.1"
    } else {
        "localhost"
    };
    let url = format!("https://{host}:{port}");
    let result = secure_connect(url.clone(), &tokens[0]).await;
    if case != "trusted" {
        assert!(result.is_err(), "untrusted identity accepted");
        return;
    }
    let pool = result.expect("authorized TLS connection");
    let row = pool
        .fetch_one_async("SELECT 42 AS n", QueryOptions::new())
        .await
        .unwrap();
    assert_eq!(row.read::<i64>("n").unwrap(), 42);
    let person = models::schema_and_model(&pool).await;
    assert_eq!(
        pool.model::<models::Person>()
            .find_or_fail(person.id)
            .await
            .unwrap()
            .name,
        "Ada"
    );
    assert!(
        pool.schema()
            .has_columns("live_people", ["id", "name"])
            .await
            .unwrap()
    );
    pool.transaction(TxOptions::default(), async |tx| {
        tx.insert_into("live_posts")
            .set("person_id", person.id)
            .set("title", "secure")
            .execute()
            .await
    })
    .await
    .unwrap();
    let mut fresh = pool.acquire_async().await.unwrap();
    assert_eq!(fresh.model::<models::Post>().count().await.unwrap(), 1);
    drop(fresh);

    // Same ready instance, same trusted TLS endpoint: only the JWT changes.
    for token in ["", tokens[1].as_str()] {
        let rejected = secure_connect(url.clone(), token).await;
        assert!(rejected.is_err(), "sqld did not enforce JWT authentication");
        if !token.is_empty() {
            assert!(
                !format!("{:?}", rejected.err().unwrap()).contains(token),
                "authentication error exposed the fixture token"
            );
        }
    }
    assert!(
        secure_connect(format!("http://127.0.0.1:{port}"), &tokens[0])
            .await
            .is_err()
    );
    let plain = std::env::var("SQLD_PLAIN_PORT").unwrap();
    assert!(
        secure_connect(format!("https://127.0.0.1:{plain}"), &tokens[0])
            .await
            .is_err(),
        "HTTPS must not fall back to the plaintext sqld proxy"
    );
    // Auth/TLS rejection cannot poison or silently downgrade the authorized path.
    assert!(secure_connect(url, &tokens[0]).await.is_ok());
    pool.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker; run tests/live.sh"]
async fn sqld_authenticated_tls_contract() {
    if let Ok(case) = std::env::var(CHILD) {
        child(&case).await;
        return;
    }
    let rng = ring::rand::SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let key = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    // Pinned image --help documents raw URL-safe base64 Ed25519 public keys.
    let public = URL_SAFE_NO_PAD.encode(key.public_key().as_ref());
    let container = sqld::start_authenticated_sqld(Some(&public));
    let target = sqld::bridge_address(&container);
    for attempt in 0..60 {
        if tokio::net::TcpStream::connect(target).await.is_ok() {
            break;
        }
        assert!(attempt < 59, "JWT-protected sqld did not become ready");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (pem, certificate, private_key) = certificates();
    let (wrong_pem, _, _) = certificates();
    let directory = tempfile::tempdir().unwrap();
    let trusted = directory.path().join("ca.pem");
    let untrusted = directory.path().join("other-ca.pem");
    std::fs::write(&trusted, pem).unwrap();
    std::fs::write(&untrusted, wrong_pem).unwrap();
    #[allow(deprecated)] // This fixture must preserve the ring-only libSQL graph.
    let config =
        ServerConfig::builder_with_provider(rustls::crypto::ring::default_provider().into())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![certificate.into()],
                PrivatePkcs8KeyDer::from(private_key).into(),
            )
            .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let forwarded = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&forwarded);
    let server = tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            let count = Arc::clone(&count);
            tokio::spawn(async move {
                if let Ok(mut inbound) = acceptor.accept(socket).await {
                    count.fetch_add(1, Ordering::SeqCst);
                    let mut outbound = tokio::net::TcpStream::connect(target).await.unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });
    let plain = sqld::loopback_proxy(target).await;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let tokens = serde_json::to_vec(&[jwt(&key, now + 300), jwt(&key, now - 3600)]).unwrap();
    for (case, roots) in [
        ("trusted", &trusted),
        ("wrong-ca", &untrusted),
        ("wrong-name", &trusted),
    ] {
        let before = forwarded.load(Ordering::SeqCst);
        let mut process = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "sqld_authenticated_tls_contract", "--ignored"])
            .env(CHILD, case)
            .env("SSL_CERT_FILE", roots)
            .env_remove("SSL_CERT_DIR")
            .env("SQLD_TLS_PORT", port.to_string())
            .env("SQLD_PLAIN_PORT", plain.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        process.stdin.take().unwrap().write_all(&tokens).unwrap();
        let output = process.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "TLS child {case} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "child did not run"
        );
        let after = forwarded.load(Ordering::SeqCst);
        if case == "trusted" {
            assert!(after > before);
        } else {
            assert_eq!(after, before, "untrusted TLS reached the database");
        }
    }
    server.abort();
}

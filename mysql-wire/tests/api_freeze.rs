//! External construction of the non-exhaustive wire configuration.
use std::time::Duration;

use neotales_dbapi::ErrorKind;
use neotales_mysql_wire::{DecodePolicy, TlsMode, TrustRoots, WireConfig};

#[test]
fn configuration_can_be_built_without_a_record_literal() {
    let config = WireConfig::new(
        String::new(),
        3306,
        String::new(),
        String::new(),
        TlsMode::VerifyFull(TrustRoots::Webpki),
    )
    .with_host(String::new())
    .with_port(3307)
    .with_user(String::new())
    .with_database(String::new())
    .with_password(None)
    .with_tls(TlsMode::VerifyFull(TrustRoots::Webpki))
    .with_connect_timeout(Duration::from_secs(2))
    .with_decode_policy(DecodePolicy::StrictDbapi);
    let WireConfig { port, .. } = &config;
    assert_eq!(*port, 3307);
    // Construction does not perform I/O or bypass validation.
    assert_eq!(
        config.validate().unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
}

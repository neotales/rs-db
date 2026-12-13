# neotales-dbapi-tls

Verifies database TLS connections with `rustls` and computes RFC 5929 channel bindings.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi-tls.svg)](https://crates.io/crates/neotales-dbapi-tls) [![docs.rs](https://docs.rs/neotales-dbapi-tls/badge.svg)](https://docs.rs/neotales-dbapi-tls/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-dbapi-tls
```

## What you can do 🔒

**Use `WebPKI` trust roots.** The connector checks the certificate chain and server name.

```rust
use neotales_dbapi_tls::TlsConnector;

let connector = TlsConnector::webpki()?;
assert!(connector.client_config().enable_sni);
# Ok::<(), neotales_dbapi_tls::TlsError>(())
```

**Reject named hosts for loopback-only plaintext.** Only numeric loopback addresses pass this check.

```rust
use neotales_dbapi_tls::validate_loopback_host;

assert!(validate_loopback_host("127.0.0.1").is_ok());
assert!(validate_loopback_host("localhost").is_err());
assert!(validate_loopback_host("db.example.com").is_err());
```

`TlsConnector::insecure()` disables certificate verification. It is an explicit downgrade, not a fallback after a failed handshake.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

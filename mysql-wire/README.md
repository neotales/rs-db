# neotales-mysql-wire

Implements the MySQL classic v10 wire protocol over Tokio streams with `rustls` TLS.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-mysql-wire.svg)](https://crates.io/crates/neotales-mysql-wire) [![docs.rs](https://docs.rs/neotales-mysql-wire/badge.svg)](https://docs.rs/neotales-mysql-wire/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-mysql-wire
```

## What you can do 🔌

**Validate a verified-TLS configuration before connecting.**

```rust
use neotales_mysql_wire::{TlsMode, TrustRoots, WireConfig};

let config = WireConfig::new(
    "db.example.com".into(), 3306, "app".into(), "app".into(),
    TlsMode::VerifyFull(TrustRoots::Webpki),
);
assert!(config.validate().is_ok());
```

**Ping and close a connection.** This example needs a reachable MySQL server configured for the supplied account.

```rust,no_run
use neotales_mysql_wire::{WireConfig, WireConn};

async fn ping(config: &WireConfig) -> Result<(), neotales_dbapi::DbError> {
    let mut connection = WireConn::connect(config).await?;
    connection.ping().await?;
    connection.quit().await;
    Ok(())
}
```

Use the [MySQL provider](https://docs.rs/neotales-dbapi-mysql/) or
[MariaDB provider](https://docs.rs/neotales-dbapi-mariadb/) for pooling and bounded DBAPI rows.
The wire client also exposes text queries and prepared binary queries. Callers own connection reuse after cancellation.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

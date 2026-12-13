# neotales-klickhouse

Forks `klickhouse` 0.16.0 to supply the native ClickHouse transport for `neotales-dbapi-clickhouse`.

By [x0craft](https://github.com/x0craft). Upstream by Protryon and the klickhouse contributors.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-klickhouse.svg)](https://crates.io/crates/neotales-klickhouse) [![docs.rs](https://docs.rs/neotales-klickhouse/badge.svg)](https://docs.rs/neotales-klickhouse/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-klickhouse
```

The package is `neotales-klickhouse`; the Rust import is `klickhouse`.

## What you can do 🔌

**Query the native transport in a local fixture.** This example needs a ClickHouse server on numeric loopback with the default account.

```rust,no_run
use klickhouse::{Client, ClientOptions, UnitValue};

async fn query() -> klickhouse::Result<()> {
    let client = Client::connect("127.0.0.1:9000", ClientOptions::default()).await?;
    let answer: UnitValue<u64> = client.query_one("SELECT toUInt64(42)").await?;
    assert_eq!(answer.0, 42);
    Ok(())
}
```

For application traffic, use [neotales-dbapi-clickhouse](https://docs.rs/neotales-dbapi-clickhouse/).
It owns verified TLS, bounded rows, server-version checks, and sanitized errors.
The raw client does not enforce those provider policies.

The [fork delta](https://github.com/neotales/rs-db/blob/dev/klickhouse/NEOTALES-PROTOTYPE.md)
records explicit `EndOfStream`, insert ownership, and connection poisoning rules.
Upstream is not responsible for local changes.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/klickhouse/LICENSE-MIT) /
[Apache-2.0](https://github.com/neotales/rs-db/blob/dev/klickhouse/LICENSE-APACHE), retained from upstream.

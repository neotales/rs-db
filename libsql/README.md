# neotales-libsql

Provides a remote-only libSQL 0.10.0 fork for Hrana HTTP connections.

By [x0craft](https://github.com/x0craft). Upstream by the libSQL authors.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-libsql.svg)](https://crates.io/crates/neotales-libsql) [![docs.rs](https://docs.rs/neotales-libsql/badge.svg)](https://docs.rs/neotales-libsql/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-libsql
```

The package is `neotales-libsql`; the Rust import is `libsql`. Default features enable `remote` and `tls`.

## What you can do 🔌

**Query a remote Hrana endpoint.** Supply your endpoint and token from your application's secret store.

```rust,no_run
use libsql::Builder;

async fn query(url: String, token: String) -> Result<(), libsql::Error> {
    let database = Builder::new_remote(url, token).build().await?;
    let connection = database.connect()?;
    let mut rows = connection.query("SELECT 42 AS answer", ()).await?;
    let row = rows.next().await?.expect("SELECT returns one row");
    assert_eq!(row.get::<i64>(0)?, 42);
    Ok(())
}
```

**Keep bearer tokens on their origin.** This fork rejects cross-origin Hrana `base_url` changes and does not follow HTTP redirects.

Use [neotales-dbapi-libsql](https://docs.rs/neotales-dbapi-libsql/) for the supported provider API.
This fork cannot open local SQLite files, load extensions, or create embedded replicas.
The [provenance record](https://github.com/neotales/rs-db/blob/dev/libsql/PROVENANCE.md)
identifies the upstream release and local changes. Upstream is not responsible for those changes.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/libsql/LICENSE.md), retained from upstream.

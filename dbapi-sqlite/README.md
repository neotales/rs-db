# neotales-dbapi-sqlite

Implements `neotales-dbapi` pools and sessions with `rusqlite` worker threads.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi-sqlite.svg)](https://crates.io/crates/neotales-dbapi-sqlite) [![docs.rs](https://docs.rs/neotales-dbapi-sqlite/badge.svg)](https://docs.rs/neotales-dbapi-sqlite/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-dbapi neotales-dbapi-sqlite
cargo add tokio --features macros,rt
```

## What you can do 🔧

**Create a table and read typed rows.** This example owns its in-memory database and uses one connection to keep that database alive.

```rust
use neotales_dbapi::query::prelude::*;
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = SqlitePoolProvider::connect(
        SqliteConfig::new(":memory:").max_connections(1),
    ).await?;
    pool.schema().create("users", |t| { t.string("email"); }).await?;
    let changed = pool.insert_into("users")
        .row(row! { email: "ada@example.org" }).execute().await?;
    assert_eq!(changed, 1);
    let users: Vec<(String,)> = pool.from("users").select(["email"]).all_as().await?;
    assert_eq!(users, vec![("ada@example.org".to_owned(),)]);
    Ok(())
}
```

**Alter tables with transactional rebuilds.** Complex column changes preserve rows
and retained indexes. Rebuilds refuse tables with trigger programs.
The session restores and verifies prior foreign-key enforcement after cleanup.
Lost cleanup quarantines the session, including when cancellation interrupts the rebuild.
See the [schema guide](https://github.com/neotales/rs-db/blob/dev/docs/schema-builder.md) for supported changes and inspection.

SQLite is bundled by default. Disable `bundled` to link a system SQLite library.
Worker threads own connections; async cancellation does not prove that dispatched writes rolled back.
Blocking callers can use `connect_sync` and `acquire_sync_sqlite` instead.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

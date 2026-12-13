# neotales-migration-sqlite

Applies transactional SQLite migrations through `neotales-dbapi-sqlite`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-migration-sqlite.svg)](https://crates.io/crates/neotales-migration-sqlite) [![docs.rs](https://docs.rs/neotales-migration-sqlite/badge.svg)](https://docs.rs/neotales-migration-sqlite/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-migration neotales-migration-sqlite neotales-dbapi-sqlite
cargo add tokio --features macros,rt
```

## What you can do 🔧

**Apply a blueprint inside `BEGIN IMMEDIATE`.** This example creates an in-memory database and commits the table and ledger together.

```rust
use neotales_dbapi::PoolQueryExt as _;
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};
use neotales_migration::{SchemaDialect, schema::SchemaMigrations};
use neotales_migration_sqlite::SqliteBackend;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = SqlitePoolProvider::connect(
        SqliteConfig::new(":memory:").max_connections(1),
    ).await?;
    let migrations = SchemaMigrations::new().migration(1, "create_posts", |b| {
        b.create("posts", |t| { t.id(); t.string("title"); })
    }).compile(SchemaDialect::Sqlite)?;
    assert_eq!(migrations.as_slice().len(), 1);
    let backend = SqliteBackend::new("migration_log", 500)?;
    backend.up_with_pool(&pool, "blog", &migrations, "fp-v1", &["posts"]).await?;
    assert!(pool.schema().has_table("posts").await?);
    Ok(())
}
```

Static SQLite compilation cannot inspect indexes affected by column changes; supply explicit down SQL when automatic rollback is unavailable.
Declare every managed object so an unregistered module rejects existing tables instead of adopting them.
Ledger reads have a 65,536-row and 16 MiB encoded-byte ceiling.
See the [migration guide](https://github.com/neotales/rs-db/blob/dev/docs/schema-builder.md) for rollback and baseline flattening.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

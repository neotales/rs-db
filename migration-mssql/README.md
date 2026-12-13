# neotales-migration-mssql

Applies transactional SQL Server 2022 migrations through `neotales-dbapi-mssql`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-migration-mssql.svg)](https://crates.io/crates/neotales-migration-mssql) [![docs.rs](https://docs.rs/neotales-migration-mssql/badge.svg)](https://docs.rs/neotales-migration-mssql/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-migration neotales-migration-mssql neotales-dbapi-mssql
```

## What you can do 🔧

**Apply blueprints under a transaction-owned `sp_getapplock`.** Keep column additions, indexes, and views in separate migrations so each batch sees the updated schema.

```rust,no_run
use std::time::Duration;
use neotales_dbapi_mssql::MssqlPoolProvider;
use neotales_migration::{SchemaDialect, schema::SchemaMigrations};
use neotales_migration_mssql::SqlServerBackend;

async fn migrate(pool: &MssqlPoolProvider) -> Result<(), Box<dyn std::error::Error>> {
    let migrations = SchemaMigrations::new()
        .migration(1, "create_posts", |b| {
            b.create("posts", |t| { t.id(); t.string("title").length(120); })
        })
        .migration(2, "index_posts", |b| b.create_index("posts", ["title"]))
        .compile(SchemaDialect::Mssql)?;
    assert_eq!(migrations.as_slice().len(), 2);
    let backend = SqlServerBackend::new("dbo", "migration_history", Duration::from_secs(5))?;
    backend.up(pool, "blog", &migrations, "fp-v1", &[("dbo", "posts")]).await?;
    Ok(())
}
```

An `Ok` result confirms the batches and ledger committed in one `READ COMMITTED` transaction.
A commit error leaves the outcome unknown, not proof of rollback.
Use `inspect_for_definitions` for checksum-validated history, including baselines.
See the [migration guide](https://github.com/neotales/rs-db/blob/dev/docs/schema-builder.md) for `GO` batches and rollback.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

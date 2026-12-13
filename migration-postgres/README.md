# neotales-migration-postgres

Applies locked transactional PostgreSQL 17 migrations over `neotales-dbapi`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-migration-postgres.svg)](https://crates.io/crates/neotales-migration-postgres) [![docs.rs](https://docs.rs/neotales-migration-postgres/badge.svg)](https://docs.rs/neotales-migration-postgres/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-migration neotales-migration-postgres neotales-dbapi-postgres
```

## What you can do 🔧

**Apply blueprints under a schema-wide advisory lock.** The backend sets `search_path` to `pg_catalog`, so qualify tables and views with their schema.

```rust,no_run
use std::time::Duration;
use neotales_migration::{SchemaDialect, schema::SchemaMigrations};
use neotales_migration_postgres::PostgresBackend;

async fn migrate(pool: &dyn neotales_dbapi::Pool) -> Result<(), Box<dyn std::error::Error>> {
    let migrations = SchemaMigrations::new().migration(1, "create_orders", |b| {
        b.create("app.orders", |t| { t.id(); t.string("email").unique(); })
    }).compile(SchemaDialect::Postgres)?;
    assert_eq!(migrations.as_slice().len(), 1);
    let backend = PostgresBackend::new("app", "migration_history", Duration::from_secs(2))?;
    backend.up(pool, "orders", &migrations, "fp-v1", &[("app", "orders")]).await?;
    Ok(())
}
```

An `Ok` result confirms the scripts and ledger committed.
An unconfirmed commit returns `Error::CommitOutcomeUnknown`; do not automatically replay it.
Use `inspect_for_definitions` for checksum-validated history, including baselines.
See the [migration guide](https://github.com/neotales/rs-db/blob/dev/docs/schema-builder.md) for rollback and ledger-only flattening.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

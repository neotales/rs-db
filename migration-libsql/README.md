# neotales-migration-libsql

Applies transactional remote libSQL and Turso migrations through `neotales-dbapi-libsql`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-migration-libsql.svg)](https://crates.io/crates/neotales-migration-libsql) [![docs.rs](https://docs.rs/neotales-migration-libsql/badge.svg)](https://docs.rs/neotales-migration-libsql/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-migration neotales-migration-libsql neotales-dbapi-libsql
```

## What you can do 🔧

**Apply blueprints in remote `BEGIN IMMEDIATE` transactions.** Supply an existing pool connected to your Hrana endpoint.

```rust,no_run
use neotales_dbapi_libsql::LibsqlPoolProvider;
use neotales_migration::{SchemaDialect, schema::SchemaMigrations};
use neotales_migration_libsql::LibsqlBackend;

async fn migrate(pool: &LibsqlPoolProvider) -> Result<(), Box<dyn std::error::Error>> {
    let migrations = SchemaMigrations::new().migration(1, "create_posts", |b| {
        b.create("posts", |t| { t.id(); t.string("title"); })
    }).compile(SchemaDialect::LibSql)?;
    assert_eq!(migrations.as_slice().len(), 1);
    let backend = LibsqlBackend::new("migration_log")?;
    backend.up(pool, "blog", &migrations, "fp-v1", &["posts"]).await?;
    Ok(())
}
```

An `Ok` result confirms the scripts and ledger committed. Never automatically replay an uncertain commit.
Every supplied script in the requested direction is policy-checked before any wire request,
including definitions not selected by remote history or rollback count.
Declare every managed object so a new module rejects listed pre-existing tables.
Static compilation cannot inspect indexes affected by column changes; supply explicit down SQL when automatic rollback is unavailable.
Ledger reads have a 65,536-row and 16 MiB encoded-byte ceiling.
See the [migration guide](https://github.com/neotales/rs-db/blob/dev/docs/schema-builder.md) for rollback and baseline flattening.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

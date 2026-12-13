# neotales-migration-mariadb

Applies MariaDB 11.4 migrations with dirty markers for interrupted DDL.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-migration-mariadb.svg)](https://crates.io/crates/neotales-migration-mariadb) [![docs.rs](https://docs.rs/neotales-migration-mariadb/badge.svg)](https://docs.rs/neotales-migration-mariadb/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-migration neotales-migration-mariadb neotales-dbapi-mariadb
```

## What you can do 🔧

**Compile MariaDB UUID columns and apply under `GET_LOCK`.** MariaDB uses a distinct dialect from MySQL.

```rust,no_run
use std::time::Duration;
use neotales_dbapi_mariadb::MariaDbPoolProvider;
use neotales_migration::{SchemaDialect, schema::SchemaMigrations};
use neotales_migration_mariadb::MariaDbBackend;

async fn migrate(pool: &MariaDbPoolProvider) -> Result<(), Box<dyn std::error::Error>> {
    let migrations = SchemaMigrations::new().migration(1, "create_accounts", |b| {
        b.create("accounts", |t| { t.id(); t.uuid("external_id").unique(); })
    }).compile(SchemaDialect::MariaDb)?;
    assert!(migrations.as_slice()[0].up_sql().contains("uuid"));
    let backend = MariaDbBackend::new("app", "schema_history", Duration::from_secs(5))?;
    backend.up(pool, "accounts", &migrations, "fp-v1", &["accounts"]).await?;
    Ok(())
}
```

MariaDB commits most DDL implicitly. An interrupted migration leaves a dirty marker that blocks automated runs.
Inspect the actual schema before calling `reconcile`; a marker does not prove whether DDL ran.
Before dispatch, `up` checks projected history against a 65,536-row and 16 MiB encoded-byte ceiling.
See the [migration guide](https://github.com/neotales/rs-db/blob/dev/docs/schema-builder.md) for recovery and rollback.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

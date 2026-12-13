# neotales-migration-clickhouse

Applies experimental ClickHouse 24.8 migrations with dirty markers for interrupted DDL.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-migration-clickhouse.svg)](https://crates.io/crates/neotales-migration-clickhouse) [![docs.rs](https://docs.rs/neotales-migration-clickhouse/badge.svg)](https://docs.rs/neotales-migration-clickhouse/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-migration-clickhouse --features experimental-native-migrations
cargo add neotales-migration neotales-dbapi-clickhouse
```

## What you can do 🔧

**Apply single-statement `CREATE` and `DROP` migrations.** Supply a pool connected to ClickHouse 24.8.

```rust,no_run
use std::time::Duration;
use neotales_dbapi_clickhouse::ClickHousePoolProvider;
use neotales_migration::{SchemaDialect, schema::SchemaMigrations};
use neotales_migration_clickhouse::ClickHouseBackend;

async fn migrate(pool: &ClickHousePoolProvider) -> Result<(), Box<dyn std::error::Error>> {
    let migrations = SchemaMigrations::new().migration(1, "create_events", |b| {
        b.create("events", |t| {
            t.big_integer("id");
            t.string("kind");
            t.clickhouse_engine("MergeTree()");
            t.clickhouse_order_by(["id"]);
        })
    }).compile(SchemaDialect::ClickHouse)?;
    assert_eq!(migrations.as_slice().len(), 1);
    let backend = ClickHouseBackend::new("app", "schema_history", Duration::from_secs(5))?;
    backend.up(pool, "analytics", &migrations, "fp-v1", &["events"]).await?;
    Ok(())
}
```

Without `experimental-native-migrations`, operations fail with `Unsupported` before acquiring a session.
`ALTER` and multi-statement scripts are unsupported.
ClickHouse has no migration transactions. Inspect the schema before reconciling a dirty marker.
Projected FINAL history must fit one million rows and 16 MiB of encoded bytes, including deleted versions.
See the [migration guide](https://github.com/neotales/rs-db/blob/dev/docs/schema-builder.md) for recovery.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

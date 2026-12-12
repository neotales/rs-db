# neotales-migration-clickhouse

Experimental ClickHouse 24.8 migration backend for `neotales-migration` over `neotales-dbapi-clickhouse`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-migration neotales-migration-clickhouse --features experimental-native-migrations
```

Without the `experimental-native-migrations` feature, every operation validates locally and returns `Error::Database(ErrorKind::Unsupported)` before acquiring a session.

## What you can do 🔧

**Apply Rust blueprint `CREATE` and `DROP` migrations.** Compile `SchemaMigrations` with `SchemaDialect::ClickHouse` using one statement per migration; `execute_no_count` rejects `ALTER` and multi-statement scripts before dispatch.

```rust,no_run
use std::time::Duration;
use neotales_dbapi_clickhouse::ClickHousePoolProvider;
use neotales_migration::schema::{SchemaDialect, SchemaMigrations};
use neotales_migration_clickhouse::ClickHouseBackend;

async fn migrate_blueprints(pool: &ClickHousePoolProvider) -> Result<(), Box<dyn std::error::Error>> {
    let suite = SchemaMigrations::new()
        .migration(1, "create_events", |b| {
            b.create("events", |t| {
                t.id();
                t.string("kind");
            })
        })
        .migration(2, "create_event_tags", |b| {
            b.create("event_tags", |t| {
                t.id();
                t.string("tag");
            })
        });

    let migrations = suite.compile(SchemaDialect::ClickHouse)?;
    let backend = ClickHouseBackend::new("app", "schema_history", Duration::from_secs(5))?;
    backend
        .up(pool, "analytics", &migrations, "fp-v1", &["events", "event_tags"])
        .await?;
    Ok(())
}
```

**Roll back or reconcile dirty markers explicitly.** ClickHouse has no transactions, so an interrupted migration records a dirty marker that blocks automated runs until you inspect the schema and call `reconcile`.

`up` preflights the complete projected FINAL history against the one-million-row /
16 MiB encoded readback ceiling before any script or dirty marker. Deleted versions
still consume this budget; restoring a deleted version replaces its encoded row cost.

```rust,no_run
use neotales_dbapi_clickhouse::ClickHousePoolProvider;
use neotales_migration::Migrations;
use neotales_migration_clickhouse::{ClickHouseBackend, Error, ReconcileOutcome};

async fn rollback_or_recover(
    pool: &ClickHousePoolProvider,
    backend: &ClickHouseBackend,
    migrations: &Migrations,
) -> Result<(), Box<dyn std::error::Error>> {
    match backend.down(pool, "analytics", migrations, "fp-v1", 1, &["event_tags"]).await {
        Ok(_) => Ok(()),
        Err(Error::Dirty(_)) => {
            backend
                .reconcile(pool, "analytics", migrations, "fp-v1", ReconcileOutcome::NotApplied)
                .await?;
            Ok(())
        }
        Err(err) => Err(err.into()),
    }
}
```

**Run raw single-statement ClickHouse `CREATE` or `DROP` DDL directly.**

```rust,no_run
use neotales_dbapi_clickhouse::ClickHousePoolProvider;
use neotales_migration::{Migration, Migrations};
use neotales_migration_clickhouse::ClickHouseBackend;

async fn apply_raw(
    pool: &ClickHousePoolProvider,
    backend: &ClickHouseBackend,
) -> Result<(), Box<dyn std::error::Error>> {
    let migrations = Migrations::new(vec![Migration::new(
        1,
        "create_users",
        "CREATE TABLE users (id Int64) ENGINE=MergeTree ORDER BY id",
        Some("DROP TABLE users".to_owned()),
    )?])?;
    backend.up(pool, "app", &migrations, "fp-v1", &["users"]).await?;
    Ok(())
}
```

## Licence 📜

[MIT](LICENSE.md)

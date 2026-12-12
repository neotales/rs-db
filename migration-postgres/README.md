# neotales-migration-postgres

Locked transactional PostgreSQL 17 migrations over `neotales-dbapi`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-migration neotales-migration-postgres
```

## What you can do 🔧

**Apply Rust blueprint migrations under one schema-wide advisory lock.** The backend requires PostgreSQL 17 and sets `SET LOCAL search_path = pg_catalog`, so qualify every table and view with its schema name (`"app.orders"`).

```rust,no_run
use std::time::Duration;
use neotales_migration::Dialect;
use neotales_migration::schema::SchemaMigrations;
use neotales_migration_postgres::PostgresBackend;

async fn migrate_blueprints(
    pool: &dyn neotales_dbapi::Pool,
) -> Result<(), Box<dyn std::error::Error>> {
    let suite = SchemaMigrations::new()
        .migration(1, "create_orders", |b| {
            b.create("app.orders", |t| {
                t.id();
                t.string("email").unique();
                t.timestamps_tz();
            })
        })
        .migration(2, "add_order_reference", |b| {
            b.table("app.orders", |t| {
                t.string("reference").nullable();
                t.index(["reference"]);
            })
        });

    let migrations = suite.compile(Dialect::PostgreSql)?;
    let backend = PostgresBackend::new("app", "migration_history", Duration::from_secs(2))?;
    backend
        .up(pool, "orders", &migrations, "fp-v1", &[("app", "orders")])
        .await?;
    Ok(())
}
```

**Roll back steps or flatten legacy history to a baseline.** `flatten` updates only the ledger without executing the baseline SQL, and an unconfirmed `COMMIT` reports `Error::CommitOutcomeUnknown` instead of claiming rollback.

`inspect` takes the same transaction advisory lock as writers and returns raw history.
Use `inspect_for_definitions(pool, module, &migrations)` when passing the result to
`Migrations::validate_persisted`: it reconstructs a baseline only after checksum validation.

```rust,no_run
use neotales_migration::{Dialect, FlattenManifest, Migrations};
use neotales_migration::schema::SchemaMigration;
use neotales_migration_postgres::PostgresBackend;

async fn rollback_and_flatten(
    pool: &dyn neotales_dbapi::Pool,
    backend: &PostgresBackend,
    old: &Migrations,
) -> Result<(), Box<dyn std::error::Error>> {
    backend.down(pool, "orders", old, "fp-v1", 1, &[("app", "orders")]).await?;

    let baseline = SchemaMigration::new(10, "baseline_orders", |b| {
        b.create("app.orders", |t| {
            t.id();
            t.string("email").unique();
            t.timestamps_tz();
        })
    })
    .into_baseline()
    .compile(Dialect::PostgreSql)?;

    let manifest = FlattenManifest::new(old.as_slice().to_vec(), baseline)?;
    backend
        .flatten(pool, "orders", &manifest, "fp-v1", &[("app", "orders")])
        .await?;
    Ok(())
}
```

**Run raw PostgreSQL scripts when you need server-specific DDL.**

```rust,no_run
use neotales_migration::{Migration, Migrations};
use neotales_migration_postgres::PostgresBackend;

async fn apply_raw(
    pool: &dyn neotales_dbapi::Pool,
    backend: &PostgresBackend,
) -> Result<(), Box<dyn std::error::Error>> {
    let migrations = Migrations::new(vec![Migration::new(
        1,
        "create_orders",
        "CREATE TABLE app.orders (id BIGINT PRIMARY KEY)",
        Some("DROP TABLE app.orders".to_owned()),
    )?])?;
    backend.up(pool, "orders", &migrations, "fp-v1", &[("app", "orders")]).await?;
    Ok(())
}
```

## Licence 📜

[MIT](LICENSE.md)

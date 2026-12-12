# neotales-migration-mssql

Transactional SQL Server 2022 migration backend for `neotales-migration` over `neotales-dbapi-mssql`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-migration neotales-migration-mssql
```

## What you can do 🔧

`inspect` takes the same transaction-owned application lock as writers and returns raw
history. Use `inspect_for_definitions(provider, module, &migrations)` to reconstruct a
checksum-validated baseline suitable for `Migrations::validate_persisted`.

**Apply Rust blueprint migrations under a transaction-owned `sp_getapplock`.** Keep `ADD COLUMN`, `CREATE INDEX`, and `CREATE VIEW` in separate migrations so each T-SQL batch compiles against the updated column list.

```rust,no_run
use std::time::Duration;
use neotales_dbapi_mssql::MssqlPoolProvider;
use neotales_migration::Dialect;
use neotales_migration::schema::SchemaMigrations;
use neotales_migration_mssql::SqlServerBackend;

async fn migrate_blueprints(pool: &MssqlPoolProvider) -> Result<(), Box<dyn std::error::Error>> {
    let suite = SchemaMigrations::new()
        .migration(1, "create_posts", |b| {
            b.create("posts", |t| {
                t.id();
                t.string("title");
            })
        })
        .migration(2, "add_posts_slug", |b| {
            b.table("posts", |t| {
                t.string("slug").length(120).nullable();
            })
        })
        .migration(3, "index_posts_slug", |b| b.create_index("posts", ["slug"]));

    let migrations = suite.compile(Dialect::Mssql)?;
    let backend = SqlServerBackend::new("dbo", "migration_history", Duration::from_secs(5))?;
    backend
        .up(pool, "blog", &migrations, "fp-v1", &[("dbo", "posts")])
        .await?;
    Ok(())
}
```

**Roll back failed deployments atomically.** All T-SQL batches and ledger writes commit or roll back inside one `READ COMMITTED` transaction, though a commit error leaves outcome unknown rather than proving rollback.

```rust,no_run
use neotales_dbapi_mssql::MssqlPoolProvider;
use neotales_migration::Migrations;
use neotales_migration_mssql::SqlServerBackend;

async fn rollback(
    pool: &MssqlPoolProvider,
    backend: &SqlServerBackend,
    migrations: &Migrations,
) -> Result<(), Box<dyn std::error::Error>> {
    backend
        .down(pool, "blog", migrations, "fp-v1", 2, &[("dbo", "posts")])
        .await?;
    Ok(())
}
```

**Execute multi-batch T-SQL scripts separated by `GO`.**

```rust,no_run
use neotales_dbapi_mssql::MssqlPoolProvider;
use neotales_migration::{Migration, Migrations};
use neotales_migration_mssql::SqlServerBackend;

async fn apply_raw(
    pool: &MssqlPoolProvider,
    backend: &SqlServerBackend,
) -> Result<(), Box<dyn std::error::Error>> {
    let migrations = Migrations::new(vec![Migration::new(
        1,
        "orders",
        "CREATE TABLE dbo.orders (id BIGINT PRIMARY KEY);\nGO\nCREATE INDEX idx_orders_id ON dbo.orders (id);",
        Some("DROP TABLE dbo.orders".to_owned()),
    )?])?;
    backend.up(pool, "orders", &migrations, "fp-v1", &[("dbo", "orders")]).await?;
    Ok(())
}
```

## Licence 📜

[MIT](LICENSE.md)

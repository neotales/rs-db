# neotales-migration-mysql

MySQL 8.4 migration backend for `neotales-migration` with explicit dirty-marker recovery.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-migration neotales-migration-mysql
```

## What you can do 🔧

**Apply Rust blueprint migrations under a `GET_LOCK` session lock.** Place `t.index(...)` inside `b.table(...)` so automatic rollbacks emit `DROP INDEX` without `IF EXISTS` for MySQL 8.4 compatibility.

```rust,no_run
use std::time::Duration;
use neotales_dbapi_mysql::MySqlPoolProvider;
use neotales_migration::Dialect;
use neotales_migration::schema::SchemaMigrations;
use neotales_migration_mysql::MySqlBackend;

async fn migrate_blueprints(pool: &MySqlPoolProvider) -> Result<(), Box<dyn std::error::Error>> {
    let suite = SchemaMigrations::new()
        .migration(1, "create_posts", |b| {
            b.create("posts", |t| {
                t.id();
                t.string("title");
                t.timestamps();
            })
        })
        .migration(2, "add_posts_slug", |b| {
            b.table("posts", |t| {
                t.string("slug").nullable();
                t.index(["slug"]);
            })
        });

    let migrations = suite.compile(Dialect::MySql)?;
    let backend = MySqlBackend::new("app", "schema_history", Duration::from_secs(5))?;
    backend.up(pool, "blog", &migrations, "fp-v1", &["posts"]).await?;
    Ok(())
}
```

**Roll back or reconcile dirty markers explicitly.** MySQL commits most DDL implicitly, so an interrupted migration records a dirty marker that blocks `up` and `down` until you inspect state and call `reconcile`.

Before acquiring a session, `up` checks the complete projected history against the
65,536-row / 16 MiB encoded readback ceiling. Reconciliation can repair the narrow
baseline-insert/barrier-write interval only for a matching dirty up and sole matching
baseline row; confirmed application persists and validates the barrier before clearing.

```rust,no_run
use neotales_dbapi_mysql::MySqlPoolProvider;
use neotales_migration::Migrations;
use neotales_migration_mysql::{Error, MySqlBackend, ReconcileOutcome};

async fn rollback_or_recover(
    pool: &MySqlPoolProvider,
    backend: &MySqlBackend,
    migrations: &Migrations,
) -> Result<(), Box<dyn std::error::Error>> {
    match backend.down(pool, "blog", migrations, "fp-v1", 1, &["posts"]).await {
        Ok(_) => Ok(()),
        Err(Error::Dirty(_)) => {
            backend
                .reconcile(pool, "blog", migrations, "fp-v1", ReconcileOutcome::NotApplied)
                .await?;
            Ok(())
        }
        Err(err) => Err(err.into()),
    }
}
```

**Run raw MySQL scripts when you need custom table options or routines.**

```rust,no_run
use neotales_dbapi_mysql::MySqlPoolProvider;
use neotales_migration::{Migration, Migrations};
use neotales_migration_mysql::MySqlBackend;

async fn apply_raw(
    pool: &MySqlPoolProvider,
    backend: &MySqlBackend,
) -> Result<(), Box<dyn std::error::Error>> {
    let migrations = Migrations::new(vec![Migration::new(
        1,
        "create_users",
        "CREATE TABLE users (id BIGINT PRIMARY KEY)",
        Some("DROP TABLE users".to_owned()),
    )?])?;
    backend.up(pool, "users", &migrations, "fp-v1", &["users"]).await?;
    Ok(())
}
```

## Licence 📜

[MIT](LICENSE.md)

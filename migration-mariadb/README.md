# neotales-migration-mariadb

MariaDB 11.4 migration backend for `neotales-migration` with explicit dirty-marker recovery.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-migration neotales-migration-mariadb
```

## What you can do 🔧

**Apply Rust blueprint migrations for MariaDB 11.4 under a `GET_LOCK` session lock.** Compile `SchemaMigrations` with `SchemaDialect::MariaDb` to generate native `uuid` columns and MariaDB rollback syntax.

```rust,no_run
use std::time::Duration;
use neotales_dbapi_mariadb::MariaDbPoolProvider;
use neotales_migration::schema::{SchemaDialect, SchemaMigrations};
use neotales_migration_mariadb::MariaDbBackend;

async fn migrate_blueprints(
    pool: &MariaDbPoolProvider,
) -> Result<(), Box<dyn std::error::Error>> {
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

    let migrations = suite.compile(SchemaDialect::MariaDb)?;
    let backend = MariaDbBackend::new("app", "schema_history", Duration::from_secs(5))?;
    backend.up(pool, "blog", &migrations, "fp-v1", &["posts"]).await?;
    Ok(())
}
```

**Roll back or reconcile dirty markers explicitly.** MariaDB commits most DDL implicitly, so an interrupted migration records a dirty marker until you inspect the schema and call `reconcile`.

Before acquiring a session, `up` checks projected history against the 65,536-row /
16 MiB encoded readback ceiling. A matching dirty up with a sole checksum-pinned baseline
row can recover an interrupted barrier write: confirmed application persists and
revalidates the barrier before clearing the dirty marker.

```rust,no_run
use neotales_dbapi_mariadb::MariaDbPoolProvider;
use neotales_migration::Migrations;
use neotales_migration_mariadb::{Error, MariaDbBackend, ReconcileOutcome};

async fn rollback_or_recover(
    pool: &MariaDbPoolProvider,
    backend: &MariaDbBackend,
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

**Run raw MariaDB SQL when you need custom storage or index options.**

```rust,no_run
use neotales_dbapi_mariadb::MariaDbPoolProvider;
use neotales_migration::{Migration, Migrations};
use neotales_migration_mariadb::MariaDbBackend;

async fn apply_raw(
    pool: &MariaDbPoolProvider,
    backend: &MariaDbBackend,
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

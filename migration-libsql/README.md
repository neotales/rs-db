# neotales-migration-libsql

Transactional migration backend for remote libSQL and Turso over `neotales-dbapi-libsql`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-migration neotales-migration-libsql
```

## What you can do 🔧

Ledger reads are capped at 65,536 rows and 16 MiB of portable encoded row bytes, and
bounded by the supplied definitions with a single-extra-row drift probe. Metadata
reads have a 4 KiB ceiling; module identities and fingerprints are limited to 255 UTF-8
bytes. Unchanged `up` validates without rewriting history or metadata. A first empty
run still registers the module.

**Apply Rust blueprint migrations inside remote `BEGIN IMMEDIATE` transactions.** Compile `SchemaMigrations` with `SchemaDialect::LibSql` and supply `.with_down_sql(...)` when rolling back `DROP COLUMN` statically.

```rust,no_run
use std::time::Duration;
use neotales_dbapi_libsql::{LibsqlConfig, LibsqlPoolProvider};
use neotales_migration::schema::{SchemaDialect, SchemaMigration, SchemaMigrations};
use neotales_migration_libsql::LibsqlBackend;

async fn migrate_blueprints() -> Result<(), Box<dyn std::error::Error>> {
    let pool = LibsqlPoolProvider::connect(
        LibsqlConfig::remote("libsql://example.turso.io", "from-your-secret-store")
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(5)),
    )
    .await?;

    let suite = SchemaMigrations::new()
        .migration(1, "create_posts", |b| {
            b.create("posts", |t| {
                t.id();
                t.string("title");
            })
        })
        .push(
            SchemaMigration::new(2, "add_posts_slug", |b| {
                b.table("posts", |t| {
                    t.string("slug").nullable();
                    t.index(["slug"]);
                })
            })
            .with_down_sql(
                "DROP INDEX IF EXISTS \"posts_slug_index\"; ALTER TABLE \"posts\" DROP COLUMN \"slug\";",
            ),
        );

    let migrations = suite.compile(SchemaDialect::LibSql)?;
    let backend = LibsqlBackend::new("migration_log")?;
    backend.up(&pool, "blog", &migrations, "fp-v1", &["posts"]).await?;
    Ok(())
}
```

**Roll back, inspect, or flatten legacy history to a baseline.** Declare every managed object so an unregistered module rejects listed pre-existing tables instead of adopting them.

```rust,no_run
use neotales_dbapi_libsql::LibsqlPoolProvider;
use neotales_migration::{FlattenManifest, Migrations};
use neotales_migration::schema::{SchemaDialect, SchemaMigration};
use neotales_migration_libsql::LibsqlBackend;

async fn rollback_and_flatten(
    pool: &LibsqlPoolProvider,
    backend: &LibsqlBackend,
    old: &Migrations,
) -> Result<(), Box<dyn std::error::Error>> {
    backend.down(pool, "blog", old, "fp-v1", 1, &["posts"]).await?;

    let baseline = SchemaMigration::new(10, "baseline_blog", |b| {
        b.create("posts", |t| {
            t.id();
            t.string("title");
        })
    })
    .into_baseline()
    .compile(SchemaDialect::LibSql)?;

    let manifest = FlattenManifest::new(old.as_slice().to_vec(), baseline)?;
    backend.flatten(pool, "blog", &manifest, "fp-v1".into(), &["posts"]).await?;
    Ok(())
}
```

**Run raw SQLite-compatible migrations directly when needed.**

```rust,no_run
use neotales_dbapi_libsql::LibsqlPoolProvider;
use neotales_migration::{Migration, Migrations};
use neotales_migration_libsql::LibsqlBackend;

async fn apply_raw(
    pool: &LibsqlPoolProvider,
    backend: &LibsqlBackend,
) -> Result<(), Box<dyn std::error::Error>> {
    let migrations = Migrations::new(vec![Migration::new(
        1,
        "create_users",
        "CREATE TABLE users (id INTEGER PRIMARY KEY)",
        Some("DROP TABLE users".to_owned()),
    )?])?;
    backend.up(pool, "users", &migrations, "fp-v1", &["users"]).await?;
    Ok(())
}
```

## Licence 📜

[MIT](LICENSE.md)

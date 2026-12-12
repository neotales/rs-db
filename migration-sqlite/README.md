# neotales-migration-sqlite

Transactional SQLite migration backend for `neotales-migration` over `neotales-dbapi` SQLite pools.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-migration neotales-migration-sqlite neotales-dbapi-sqlite
```

## What you can do 🔧

Ledger reads are capped at 65,536 rows and 16 MiB of portable encoded row bytes.
Definition-aware operations also bound history by the supplied definitions, with a
single-extra-row drift probe. Metadata reads have a 4 KiB ceiling; module identities
and fingerprints are limited to 255 UTF-8 bytes. Repeating an unchanged `up` validates
the ledger without rewriting history or metadata; a first empty run still registers it.

**Apply Rust blueprint migrations inside `BEGIN IMMEDIATE`.** Supply `.with_down_sql(...)` when rolling back `DROP COLUMN` statically because static SQLite compilation cannot inspect live indexes.

```rust,no_run
use std::time::Duration;
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};
use neotales_migration::Dialect;
use neotales_migration::schema::{SchemaMigration, SchemaMigrations};
use neotales_migration_sqlite::SqliteBackend;

async fn migrate() -> Result<(), Box<dyn std::error::Error>> {
    let pool = SqlitePoolProvider::connect(
        SqliteConfig::new("app.sqlite")
            .busy_timeout(Duration::from_millis(500))
            .max_connections(4),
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

    let migrations = suite.compile(Dialect::Sqlite)?;
    let backend = SqliteBackend::new("migration_log", 500)?;
    backend
        .up_with_pool(&pool, "blog", &migrations, "fp-v1", &["posts"])
        .await?;
    Ok(())
}
```

**Roll back or flatten legacy history onto a baseline.** Declare every managed object so an unregistered module rejects existing tables instead of adopting them.

```rust,no_run
use neotales_dbapi_sqlite::SqlitePoolProvider;
use neotales_migration::{Dialect, FlattenManifest, Migrations};
use neotales_migration::schema::SchemaMigration;
use neotales_migration_sqlite::SqliteBackend;

async fn rollback_and_flatten(
    pool: &SqlitePoolProvider,
    backend: &SqliteBackend,
    old: &Migrations,
) -> Result<(), Box<dyn std::error::Error>> {
    backend.down_with_pool(pool, "blog", old, "fp-v1", 1, &["posts"]).await?;

    let baseline = SchemaMigration::new(10, "baseline_blog", |b| {
        b.create("posts", |t| {
            t.id();
            t.string("title");
        })
    })
    .into_baseline()
    .compile(Dialect::Sqlite)?;

    let manifest = FlattenManifest::new(old.as_slice().to_vec(), baseline)?;
    backend
        .flatten_with_pool(pool, "blog", &manifest, "fp-v1".into(), &["posts"])
        .await?;
    Ok(())
}
```

**Run raw SQL migrations when you need custom PRAGMAs or statements.**

```rust,no_run
use neotales_dbapi_sqlite::SqlitePoolProvider;
use neotales_migration::{Migration, Migrations};
use neotales_migration_sqlite::SqliteBackend;

async fn apply_raw(
    pool: &SqlitePoolProvider,
    backend: &SqliteBackend,
) -> Result<(), Box<dyn std::error::Error>> {
    let migrations = Migrations::new(vec![Migration::new(
        1,
        "create_audit",
        "CREATE TABLE audit (id INTEGER PRIMARY KEY, event TEXT NOT NULL)",
        Some("DROP TABLE audit".to_owned()),
    )?])?;
    backend.up_with_pool(pool, "audit", &migrations, "fp-v1", &["audit"]).await?;
    Ok(())
}
```

## Licence 📜

[MIT](LICENSE.md)

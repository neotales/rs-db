# neotales-migration

Driver-free Rust migration planner with Laravel-style blueprint DDL, SHA-256 checksum verification, rollback preflighting, and baseline flattening.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

Pair `neotales-migration` with a database backend such as `neotales-migration-postgres` or `neotales-migration-sqlite`:

```sh
cargo add neotales-migration neotales-migration-sqlite
```

## What you can do 🔧

**Write Rust blueprint migrations once and compile for any dialect.** `SchemaMigrations` turns `b.create(...)` and `b.table(...)` definitions into deterministic SQL with auto-generated rollbacks where supported.

```rust
use neotales_migration::Dialect;
use neotales_migration::schema::SchemaMigrations;

let suite = SchemaMigrations::new()
    .migration(1, "create_accounts", |b| {
        b.create("accounts", |t| {
            t.id();
            t.string("email").unique();
            t.timestamps();
        })
    })
    .migration(2, "add_account_handle", |b| {
        b.table("accounts", |t| {
            t.string("handle").nullable();
            t.index(["handle"]);
        })
    });

let compiled = suite.compile(Dialect::PostgreSql)?;
let state = compiled.validate_state(Vec::new(), "fp-v1".into(), None)?;
let up = compiled.plan_up(&state, "fp-v1")?;
assert_eq!(up.len(), 2);
# Ok::<(), neotales_migration::Error>(())
```

Run `cargo run -p neotales-migration --example schema_migrations` to preview compiled scripts across dialects.

**Plan verified raw SQL upgrades and rollbacks.** `Migrations` pins every definition with its normalized checksum and preflights the full `up` or `down` sequence before returning any SQL.

```rust
use neotales_migration::{Applied, Migration, Migrations};

let migrations = Migrations::new(vec![
    Migration::new(
        1,
        "create_users",
        "CREATE TABLE users (id BIGINT PRIMARY KEY)",
        Some("DROP TABLE users".to_owned()),
    )?,
    Migration::new(
        2,
        "add_users_email",
        "ALTER TABLE users ADD COLUMN email TEXT",
        Some("ALTER TABLE users DROP COLUMN email".to_owned()),
    )?,
])?;

let empty = migrations.validate_state(Vec::new(), "app-v1".into(), None)?;
let up_plan = migrations.plan_up(&empty, "app-v1")?;
assert_eq!(up_plan.len(), 2);

let applied: Vec<Applied> = migrations
    .as_slice()
    .iter()
    .map(|m| Applied {
        version: m.version(),
        checksum: m.checksum().to_owned(),
    })
    .collect();
let current = migrations.validate_state(applied, "app-v1".into(), None)?;
let down_plan = migrations.plan_down(&current, "app-v1", 1)?;
assert_eq!(down_plan[0].version, 2);
# Ok::<(), neotales_migration::Error>(())
```

**Collapse legacy history onto a single baseline.** Mark the replacement definition with `into_baseline` and build a `FlattenManifest`; backends replace the old ledger only when all listed migrations match cleanly.

```rust
use neotales_migration::{Dialect, FlattenManifest};
use neotales_migration::schema::{SchemaMigration, SchemaMigrations};

let old = SchemaMigrations::new()
    .migration(1, "create_users", |b| {
        b.create("users", |t| {
            t.id();
            t.string("email");
        })
    })
    .compile(Dialect::PostgreSql)?;

let baseline = SchemaMigration::new(10, "baseline_users", |b| {
    b.create("users", |t| {
        t.id();
        t.string("email");
    })
})
.into_baseline()
.compile(Dialect::PostgreSql)?;

let manifest = FlattenManifest::new(old.as_slice().to_vec(), baseline)?;
assert_eq!(manifest.baseline().version(), 10);
# Ok::<(), neotales_migration::Error>(())
```

**Inspect status and SQL without a writer.** `None` means an inspected, absent
ledger. Status validates history and the binding fingerprint before reporting.

```rust
use neotales_migration::{Migration, Migrations};
let suite = Migrations::new(vec![
    Migration::new(1, "users", "CREATE TABLE users (id INTEGER)", Some("DROP TABLE users".into()))?,
])?;
let status = suite.status(None, "app-v1")?;
assert_eq!(status.pending()[0].version(), 1);
let sql = status.dry_run_up()?;
assert_eq!(sql.len(), 1);
assert!(status.dry_run_down(0)?.is_empty());
# Ok::<(), neotales_migration::Error>(())
```

Dry runs reuse `plan_up` and `plan_down`; rollback still respects missing downs
and baseline barriers. Backends must revalidate under their lock before execution.
`TemplateDialect` names the four-way identifier-template dialect;
`SchemaDialect` is the eight-way DDL dialect.

**Adapt named async seed functions.** `seeder!` checks that the future is `Send`.
Supply a transaction executor when all seed effects must roll back together.

```rust,no_run
use neotales_dbapi::{DbError, Executor};
use neotales_migration::{seeder, Seeders};
async fn seed_roles(db: &mut dyn Executor) -> Result<(), DbError> {
    db.sql("INSERT INTO roles (name) VALUES (?1)").bind("reader").execute().await?;
    Ok(())
}
async fn seed(db: &mut dyn Executor) -> Result<(), DbError> {
    Seeders::new().push(seeder!(seed_roles)).run(db).await
}
```

## Schema defaults and existing ledgers

`SchemaMigration::compile_with_options` and `SchemaMigrations::compile_with_options`
accept `SchemaCompileOptions`. Qualifiers are opt-in: use
`default_schema(SchemaDialect::Postgres, Ident::new("public")?)` for the PostgreSQL
runner's `SET LOCAL search_path = pg_catalog`, or `dbo` for MSSQL. Explicit qualifiers
win. `mssql_restrict_as_no_action()` is a separate opt-in action mapping.

Generated MSSQL column-drop rollback SQL now removes default constraints first. **This
changes migration checksums.** Before upgrading, snapshot deployed up/down bytes and
retain affected definitions as `Migration::new` with those exact bytes. Apply new
defaults/options only to new versions. Never rewrite a ledger; raw legacy rollback
scripts still have to pass the provider's preflight gate.

`Seeder` and `Seeders` run only when explicitly invoked with a borrowed `Executor`.
They do not own connections or participate in planning, checksums, or startup.
Execution is serial and stops at the first unchanged error. Repeated calls repeat
the work; the caller supplies idempotency and a transaction for atomicity.

## Licence 📜

[MIT](LICENSE.md)

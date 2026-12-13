# neotales-migration

Compiles SQL migration definitions and validates checksummed history without a database driver.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-migration.svg)](https://crates.io/crates/neotales-migration) [![docs.rs](https://docs.rs/neotales-migration/badge.svg)](https://docs.rs/neotales-migration/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-migration neotales-migration-sqlite
```

## What you can do 🔧

**Compile a reversible table migration offline.**

```rust
use neotales_migration::{SchemaDialect, SchemaMigration};

let definition = SchemaMigration::new(1, "create_accounts", |b| {
    b.create("accounts", |t| {
        t.id();
        t.string("email").unique();
    })
});
let migration = definition.compile(SchemaDialect::Sqlite)?;
assert!(migration.up_sql().contains("accounts"));
assert!(migration.is_reversible());
# Ok::<(), neotales_migration::Error>(())
```

**Choose SQL using the exact migration driver.** `MigrationDriver` runs at compilation, not during database execution.

```rust
use neotales_migration::{MigrationDriver, SchemaDialect, SchemaMigration};
use neotales_migration::schema::DialectSql;

let definition = SchemaMigration::for_dialect(2, "create_tags", |driver: MigrationDriver, b| {
    let sql = driver.select(driver.switch()
        .sqlite_family("CREATE TABLE tags (id INTEGER PRIMARY KEY)")
        .postgres("CREATE TABLE tags (id BIGINT PRIMARY KEY)"))?;
    Ok(b.dialect_sql(DialectSql::new().default(sql)))
})
.with_down_for_dialect(|_, b| {
    Ok(b.dialect_sql(DialectSql::new().default("DROP TABLE tags")))
});
let migration = definition.compile(SchemaDialect::Postgres)?;
assert!(migration.up_sql().contains("BIGINT"));
assert!(migration.down_sql().unwrap().contains("DROP TABLE tags"));
# Ok::<(), neotales_migration::Error>(())
```

An unconfigured driver fails compilation. `DialectSql` accepts trusted SQL only.
Backends validate history again under their lock before execution; a dry run is a snapshot, not permission to execute stale plans.

See the [schema and migration guide](https://github.com/neotales/rs-db/blob/dev/docs/schema-builder.md)
for history checks, rollback limits, and baseline flattening.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

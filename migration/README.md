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

**Select SQL when only the SQL differs.** One selector keeps the operation graph shared.

```rust
use neotales_migration::{SchemaDialect, SchemaMigration};
use neotales_migration::schema::DialectSql;

let definition = SchemaMigration::new(2, "create_tags", |b| {
    b.dialect_sql(DialectSql::new()
        .sqlite_family("CREATE TABLE tags (id INTEGER PRIMARY KEY)")
        .postgres("CREATE TABLE tags (id BIGINT PRIMARY KEY)"))
})
.with_down(|b| b.drop_table("tags"));
let migration = definition.compile(SchemaDialect::Postgres)?;
assert!(migration.up_sql().contains("BIGINT"));
assert!(migration.down_sql().unwrap().contains("drop table"));
# Ok::<(), neotales_migration::Error>(())
```

**Choose different operation graphs with `MigrationDriver`.** This assumes that
`items(id)` already exists. PostgreSQL needs a function and a trigger; SQLite needs
only a trigger. Both directions select the same exact driver at compilation.

```rust
use neotales_migration::{MigrationDriver, SchemaDialect, SchemaMigration};
use neotales_migration::schema::{DialectBranch, DialectSql, DropFunction, DropTrigger};

let definition = SchemaMigration::for_dialect(3, "protect_items", |driver: MigrationDriver, b| {
    let sql = if driver.is_postgres() {
        DialectSql::new().postgres(DialectBranch::statements([
            "CREATE FUNCTION protect_items() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$",
            "CREATE TRIGGER protect_items BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION protect_items()",
        ]))
    } else {
        DialectSql::new().sqlite_family(
            "CREATE TRIGGER protect_items BEFORE INSERT ON items BEGIN SELECT NEW.id; END")
    };
    Ok(b.dialect_sql(sql))
})
.with_down_for_dialect(|driver: MigrationDriver, b| {
    Ok(if driver.is_postgres() {
        b.op(DropTrigger::new("protect_items").on("items"))
            .op(DropFunction::new("protect_items").no_args())
    } else {
        b.op(DropTrigger::new("protect_items"))
    })
});
let migration = definition.compile(SchemaDialect::Postgres)?;
assert!(migration.down_sql().unwrap().contains("drop function"));
assert!(definition.compile(SchemaDialect::Sqlite)?.is_reversible());
# Ok::<(), neotales_migration::Error>(())
```

`SchemaMigration::new` and `.with_down` consume one-shot `FnOnce` closures when the
definition is built. `for_dialect` and `with_down_for_dialect` retain repeatable
`Fn + Send + Sync + 'static` closures and call them on each compile. Keep their
inputs deterministic: no clocks, randomness, mutable external state, or I/O.
The one-shot `Migration::from_schema_for_dialect` helpers can borrow inputs.

Exact slots override family slots, then `.default(...)` provides an explicit fallback.
Use `DialectSql::new()` or `DialectSwitch::new()` to start empty; `.default(...)`
sets a fallback, rather than constructing an empty selector.
An unconfigured target returns `Unsupported` (`UnsupportedSchema` at migration compilation).
An explicit `noop_for(...)` previews as `Skipped`; a wholly skipped migration
direction is invalid because it has no SQL. An irreversible migration has
`down() == None`, not an empty or skipped down script. Native SQL has no inferred
inverse; supply typed down operations or call `.irreversible()`.

`DialectSql` accepts trusted SQL only.
Backends validate history again under their lock before execution; a dry run is a snapshot, not permission to execute stale plans.

See the [schema and migration guide](https://github.com/neotales/rs-db/blob/dev/docs/schema-builder.md)
for history checks, rollback limits, and baseline flattening.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

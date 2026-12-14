# neotales-dbapi

Provides driver-neutral database traits, SQL builders, and bounded row decoding.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi.svg)](https://crates.io/crates/neotales-dbapi) [![docs.rs](https://docs.rs/neotales-dbapi/badge.svg)](https://docs.rs/neotales-dbapi/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-dbapi --features model-macros
```

Add a [provider](https://github.com/neotales/rs-db/blob/dev/README.md#crates) to execute queries.
The default build has no procedural macros; `model-macros` enables `#[model]`.

## What you can do 🔧

**Compile portable views and checks without a connection.**

```rust
use neotales_dbapi::{DbError, Dialect};
use neotales_dbapi::query::{Select, prelude::col};
use neotales_dbapi::schema::prelude::*;

let plan = SchemaBuilder::new()
    .create("items", |t| {
        t.integer("quantity");
        t.add_check("positive_quantity", col("quantity").gt(0));
    })
    .create_view("positive_items",
        Select::new().from("items").select(["quantity"]).where_expr(col("quantity").gt(0)))
    .build();
let sql = plan.to_script(Dialect::Sqlite)?;
assert!(sql.contains("positive_quantity"));
assert!(sql.contains("positive_items"));
# Ok::<(), DbError>(())
```

**Preview multi-dialect DDL and select trusted SQL.** Exact branches override family branches, then `.default(value)` supplies an explicit fallback. Missing branches return `Unsupported`, not a silent skip.

```rust
use neotales_dbapi::{DbError, Dialect as SchemaDialect, DialectSwitch};
use neotales_dbapi::schema::prelude::*;

let size = DialectSwitch::new().sqlite_family(100).postgres(500)
    .select(SchemaDialect::Sqlite)?;
assert_eq!(size, 100);
let plan = SchemaBuilder::new()
    .dialect_sql(DialectSql::new()
        .sqlite_family("CREATE TABLE tags (id INTEGER PRIMARY KEY)")
        .postgres("CREATE TABLE tags (id BIGINT PRIMARY KEY)"))
    .build();
let preview = plan.preview(SchemaDialect::Postgres, &SchemaCompileOptions::default())?;
assert_eq!(preview.operations.len(), 1);
assert!(plan.to_script(SchemaDialect::Postgres)?.contains("BIGINT"));
# Ok::<(), DbError>(())
```

Use `DialectSwitch::new()` and `DialectSql::new()` for empty selectors; their consuming
`.default(...)` method sets the fallback slot. A preview classifies operations offline;
it does not guarantee server acceptance or provider permission.
`t.add_check(...)` and `t.replace_check(...)` return `()`, so use separate statements
inside table closures rather than chaining them.

`DialectSql` is not an untrusted-SQL sandbox. Bind user input in queries.
Schema support depends on the provider and operation; unsupported DDL fails closed.
Never automatically replay an uncertain commit.

See the [query guide](https://github.com/neotales/rs-db/blob/dev/docs/query-builder.md)
for typed models, executors, and transactions, and the
[schema guide](https://github.com/neotales/rs-db/blob/dev/docs/schema-builder.md) for DDL support.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

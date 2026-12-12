# neotales-dbapi

Driver-neutral Rust database traits with query and schema builders and bounded row reading.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-dbapi --features model-macros
cargo add neotales-dbapi-sqlite
cargo add tokio --features macros,rt-multi-thread
```

## What you can do 🔧

**Create and read typed models.** This complete SQLite example creates its own
fixture. Model reads intersect explicit caps with inherited executor limits.

```rust,no_run
use neotales_dbapi::prelude::*;
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

#[neotales_dbapi::model(table = "users")]
struct User {
    #[default]
    id: i64,
    name: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = SqlitePoolProvider::connect(
        SqliteConfig::new(":memory:").max_connections(1),
    ).await?;
    pool.schema().create("users", |t| {
        t.id();
        t.string("name");
    }).await?;
    let changed = pool.model::<User>().create().set(User::name, "Ada").execute().await?;
    assert_eq!(changed, 1);
    let users = pool.model::<User>()
        .row_limit(RowLimit::new(10, 4096)?).all().await?;
    assert_eq!(users[0].name, "Ada");
    Ok(())
}
```

`model` enables traits without procedural macros; `model-macros` also enables
`#[model]`. Model `count()` and `returning()` need a two-row cardinality probe
budget. Model `returning()` rejects MSSQL; lower-level builders support `OUTPUT`.

**Bind trusted SQL and preserve aggregate values.** Bind user input rather than
concatenating it. `scalar()` preserves provider types and SQL NULL, including an
empty `sum`; decode with `scalar_as()` only when the fixture guarantees the type.

```rust,no_run
use neotales_dbapi::prelude::*;

async fn total(pool: &dyn Pool, tenant: i64) -> Result<Value, DbError> {
    pool.from("orders").where_eq("tenant_id", tenant)
        .select_expr(sum(col("amount"))).scalar().await
}
```

**Keep domain and rollback errors.** `try_transaction` commits on `Ok` and
attempts rollback on callback failure. Inspect `TransactionError::Work::source`
and `rollback` separately. `is_outcome_unknown()` covers database lifecycle
errors only, not the domain source. Never replay an uncertain commit.

See the [query and transaction guide](../docs/query-builder.md) and
[schema guide](../docs/schema-builder.md) for builder options, offline previews,
provider boundaries, and compatibility notes.

## Licence 📜

[MIT](LICENSE.md)

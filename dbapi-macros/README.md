# neotales-dbapi-macros

Generates row decoders, typed table columns, SQL bindings, and model metadata for `neotales-dbapi`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi-macros.svg)](https://crates.io/crates/neotales-dbapi-macros) [![docs.rs](https://docs.rs/neotales-dbapi-macros/badge.svg)](https://docs.rs/neotales-dbapi-macros/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-dbapi-macros
cargo add neotales-dbapi --features model-macros
```

The `macros` feature enables derives and `sql!`; `model-macros` also enables `#[model]`.

## What you can do 🔧

**Derive a row decoder.** Named fields read columns by name. Decode failures return `DbError`.

```rust,standalone_crate
use neotales_dbapi::{FromRow as _, Row, Value};
use neotales_dbapi_macros::FromRow;

#[derive(Debug, FromRow)]
struct User {
    id: i64,
    name: String,
}

fn decode(row: &Row) -> Result<User, neotales_dbapi::DbError> {
    User::from_row(row)
}

let row = Row::new(vec![
    ("id".into(), Value::I64(7)),
    ("name".into(), Value::Text("Ada".into())),
])?;
let user = decode(&row)?;
assert_eq!(user.id, 7);
assert_eq!(user.name, "Ada");
# Ok::<(), neotales_dbapi::DbError>(())
```

**Reject incompatible column values at compile time.** `Table` generates typed columns; `sql!` binds interpolated values instead of concatenating user input.
See the [query guide](https://github.com/neotales/rs-db/blob/dev/docs/query-builder.md) for these macros and model queries.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

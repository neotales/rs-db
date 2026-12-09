# neotales-dbapi-d1

Experimental Cloudflare D1 adapter for `neotales-dbapi` `!Send` local futures.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-dbapi neotales-dbapi-d1
```

`D1Pool` compiles on `wasm32-unknown-unknown` only. Value, paging, and schema compilation work on any host target.

## What you can do 🔧

**Compile Cloudflare D1 blueprint schemas offline.** `D1Pool::acquire_async` fails closed with `Unsupported` because D1 lacks DBAPI session isolation, so compile `Dialect::D1` scripts and apply them through Wrangler or `execute_uncertain_async`.

```rust
use neotales_dbapi::schema::SchemaBuilder;
use neotales_dbapi::{DbError, Dialect};

fn d1_ddl() -> Result<String, DbError> {
    SchemaBuilder::new()
        .create_if_not_exists("events", |t| {
            t.id();
            t.string("kind");
            t.timestamps();
        })
        .build()
        .to_script(Dialect::D1)
}
```

**Dispatch uncertain writes and atomic batches inside a Worker.** Dropping a future or receiving `WriteOutcomeUnknown` leaves the write outcome unknown, and integers outside JavaScript's safe range are rejected before dispatch.

```rust,no_run
use neotales_dbapi::{DbError, DbType, Parameter, Value};
use neotales_dbapi_d1::{D1BatchStatement, D1Pool};
use worker::Env;

async fn record_events(env: &Env, body: &str) -> Result<Vec<u64>, DbError> {
    let pool = D1Pool::from_env(env, "DB")?;
    let params = [Parameter::new(DbType::Text, Value::Text(body.to_owned()))?];
    pool.execute_uncertain_async("INSERT INTO events (body) VALUES (?)", &params).await?;

    let batch = vec![
        D1BatchStatement::new("INSERT INTO events (body) VALUES (?)", vec![params[0].clone()])?,
        D1BatchStatement::new("INSERT INTO events (body) VALUES (?)", vec![params[0].clone()])?,
    ];
    pool.batch_uncertain_async(batch).await
}
```

**Verify the Worker build without a live binding.**

```sh
rustup target add wasm32-unknown-unknown
cargo check --target wasm32-unknown-unknown -p neotales-dbapi-d1
```

## Licence 📜

[MIT](LICENSE.md)

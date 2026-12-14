# neotales-dbapi-d1

Experimental Cloudflare D1 adapter for `neotales-dbapi` `!Send` local futures.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi-d1.svg)](https://crates.io/crates/neotales-dbapi-d1) [![docs.rs](https://docs.rs/neotales-dbapi-d1/badge.svg)](https://docs.rs/neotales-dbapi-d1/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-dbapi neotales-dbapi-d1
```

Add the Worker's direct dependency to `Cargo.toml`:

```toml
[target.'cfg(target_arch = "wasm32")'.dependencies]
worker = { version = "=0.9.0", features = ["d1"], default-features = false }
```

`D1Pool` compiles on `wasm32-unknown-unknown` only. Value, paging, and schema compilation work on any host target.

## What you can do 🔧

**Compile Cloudflare D1 blueprint schemas offline.** `D1Pool::acquire_async` returns
`Unsupported` because D1 lacks DBAPI session isolation. Trusted native scripts
render offline only. Apply schema scripts through Wrangler.
`execute_uncertain_async` dispatches one write, not a script.

```rust,no_run,standalone_crate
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

fn check_ddl() -> Result<(), DbError> {
    assert!(d1_ddl()?.contains("events"));
    Ok(())
}
```

**Dispatch uncertain writes and atomic batches inside a Worker.** The `worker` crate dependency is direct because the example imports its `Env` type. Dropping a future or receiving `WriteOutcomeUnknown` leaves the write outcome unknown, and integers outside JavaScript's safe range are rejected before dispatch.

```rust,no_run,standalone_crate
#[cfg(target_arch = "wasm32")]
mod worker_example {
use neotales_dbapi::{DbError, DbType, Parameter, Value};
use neotales_dbapi_d1::{D1BatchStatement, D1Pool};
use worker::Env;

async fn record_events(env: &Env, body: &str) -> Result<Vec<u64>, DbError> {
    let pool = D1Pool::from_env(env, "DB")?;
    let params = [Parameter::new(DbType::Text, Value::Text(body.to_owned()))?];
    pool.execute_uncertain_async("INSERT INTO events (kind) VALUES (?)", &params).await?;

    let batch = vec![
        D1BatchStatement::new("INSERT INTO events (kind) VALUES (?)", vec![params[0].clone()])?,
        D1BatchStatement::new("INSERT INTO events (kind) VALUES (?)", vec![params[0].clone()])?,
    ];
    pool.batch_uncertain_async(batch).await
}
}
```

**Verify the Worker build without a live binding.**

```sh
rustup target add wasm32-unknown-unknown
cargo check --target wasm32-unknown-unknown -p neotales-dbapi-d1
```

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

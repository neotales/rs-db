# neotales-dbapi-mysql

MySQL 8.4 provider for `neotales-dbapi` over pure-Rust `neotales-mysql-wire` and `rustls`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi-mysql.svg)](https://crates.io/crates/neotales-dbapi-mysql) [![docs.rs](https://docs.rs/neotales-dbapi-mysql/badge.svg)](https://docs.rs/neotales-dbapi-mysql/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-dbapi neotales-dbapi-mysql
```

## What you can do 🔧

**Connect with verified TLS and query with `?` parameters.** `TINYINT(1)` columns decode as `I64` because `Bool` binds as `0` or `1` on MySQL.

```rust,no_run
use std::time::Duration;
use neotales_dbapi::{DbError, DbType, Parameter, Pool, QueryOptions, RowLimit, Value};
use neotales_dbapi_mysql::{MySqlConfig, MySqlPoolProvider};

async fn fetch_names() -> Result<Vec<String>, DbError> {
    let provider = MySqlPoolProvider::connect(
        MySqlConfig::new("db.example.com", 3306, "app", "app")
            .password("from-your-secret-store")
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(3)),
    )
    .await?;

    let params = [Parameter::new(DbType::I64, Value::I64(7))?];
    let rows = provider
        .fetch_all_async(
            "SELECT name FROM users WHERE id = ?",
            QueryOptions::new().bind_all(&params).row_limit(RowLimit::new(10, 4096)?),
        )
        .await?;
    rows.into_iter().map(|r| r.read::<String>("name")).collect()
}
```

**Define tables, generated columns, and indexes in Rust.** `.schema()` executes MySQL 8.4 DDL and inspects tables, columns, indexes, and foreign keys.

```rust,no_run
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{DbError, PoolQueryExt as _};
use neotales_dbapi_mysql::MySqlPoolProvider;

async fn setup_schema(pool: &MySqlPoolProvider) -> Result<bool, DbError> {
    pool.schema()
        .create_if_not_exists("items", |t| {
            t.id();
            t.string("sku").unique();
            t.integer("qty").default(1);
            t.engine("InnoDB");
            t.charset("utf8mb4");
        })
        .await?;

    pool.schema()
        .table("items", |t| {
            t.string("label").nullable().after("sku");
        })
        .await?;

    pool.schema().has_columns("items", ["id", "sku", "label", "qty"]).await
}
```

If you acquire an advisory lock, release it before returning the session.
`acquire_mysql_session` exposes `discard()` for connections whose lock state is uncertain.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

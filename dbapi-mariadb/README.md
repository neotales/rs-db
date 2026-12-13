# neotales-dbapi-mariadb

MariaDB 11.4 provider for `neotales-dbapi` over `neotales-mysql-wire` and `rustls`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi-mariadb.svg)](https://crates.io/crates/neotales-dbapi-mariadb) [![docs.rs](https://docs.rs/neotales-dbapi-mariadb/badge.svg)](https://docs.rs/neotales-dbapi-mariadb/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-dbapi neotales-dbapi-mariadb
```

## What you can do 🔧

**Connect with verified TLS and query with `?` parameters.** This crate targets MariaDB 11.4 separately from `neotales-dbapi-mysql`.

```rust,no_run
use std::time::Duration;
use neotales_dbapi::{DbError, DbType, Parameter, Pool, QueryOptions, RowLimit, Value};
use neotales_dbapi_mariadb::{MariaDbConfig, MariaDbPoolProvider};

async fn fetch_names() -> Result<Vec<String>, DbError> {
    let provider = MariaDbPoolProvider::connect(
        MariaDbConfig::new("db.example.com", 3306, "app", "app")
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

**Define MariaDB 11.4 tables, UUID columns, and indexes in Rust.** `.schema()` uses native `uuid` columns and MariaDB `DROP INDEX IF EXISTS`.

```rust,no_run
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{DbError, PoolQueryExt as _};
use neotales_dbapi_mariadb::MariaDbPoolProvider;

async fn setup_schema(pool: &MariaDbPoolProvider) -> Result<bool, DbError> {
    pool.schema()
        .create_if_not_exists("accounts", |t| {
            t.id();
            t.uuid("external_id").unique();
            t.string("email").unique();
            t.engine("InnoDB");
        })
        .await?;

    pool.schema().drop_index_if_exists("accounts", "accounts_email_unique").await?;
    pool.schema().has_table("accounts").await
}
```

If you acquire an advisory lock, release it before returning the session.
`acquire_mariadb_session` exposes `discard()` for connections whose lock state is uncertain.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

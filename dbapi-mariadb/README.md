# neotales-dbapi-mariadb

MariaDB 11.4 provider for `neotales-dbapi` over `neotales-mysql-wire` and `rustls`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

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

**Discard concrete sessions that hold advisory locks.** `acquire_mariadb_session` exposes `discard()` so an unreleased `GET_LOCK` closes its connection cleanly.

```rust,no_run
use neotales_dbapi::{DbError, QueryOptions, Session};
use neotales_dbapi_mariadb::MariaDbPoolProvider;

async fn with_lock_guard(pool: &MariaDbPoolProvider) -> Result<(), DbError> {
    let mut session = pool.acquire_mariadb_session().await?;
    if session.execute_async("SELECT GET_LOCK('job', 1)", QueryOptions::new()).await.is_err() {
        session.discard();
    }
    Ok(())
}
```

## Licence 📜

[MIT](LICENSE.md)

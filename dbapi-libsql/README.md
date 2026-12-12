# neotales-dbapi-libsql

Remote libSQL and Turso provider for `neotales-dbapi` over the Hrana HTTP protocol.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-dbapi neotales-dbapi-libsql
```

## What you can do 🔧

**Connect over verified TLS and bind SQLite parameters.** `LibsqlConfig::remote` accepts `libsql://` and `https://` endpoints only and keeps driver types out of the public API.

```rust,no_run
use std::time::Duration;
use neotales_dbapi::{DbError, DbType, Parameter, Pool, QueryOptions, RowLimit, Value};
use neotales_dbapi_libsql::{LibsqlConfig, LibsqlPoolProvider};

async fn fetch_names() -> Result<Vec<String>, DbError> {
    let provider = LibsqlPoolProvider::connect(
        LibsqlConfig::remote("libsql://example.turso.io", "from-your-secret-store")
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(5)),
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

**Define tables and run transactional rebuilds on remote libSQL.** Complex column edits rebuild inside a transaction using `PRAGMA defer_foreign_keys = on` and post-rebuild `PRAGMA foreign_key_check`.

```rust,no_run
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{DbError, PoolQueryExt as _};
use neotales_dbapi_libsql::LibsqlPoolProvider;

async fn setup_schema(pool: &LibsqlPoolProvider) -> Result<bool, DbError> {
    pool.schema()
        .create_if_not_exists("posts", |t| {
            t.id();
            t.string("title");
            t.index(["title"]);
        })
        .await?;

    pool.schema()
        .table("posts", |t| {
            t.string("title").length(200).change();
            t.rename_index("posts_title_index", "idx_posts_title");
        })
        .await?;

    pool.schema().has_index("posts", "idx_posts_title").await
}
```

**Run interactive remote transactions.** Interrupted commits report an unknown outcome rather than falsely claiming rollback or retrying automatically.

```rust,no_run
use neotales_dbapi::{DbError, Pool, QueryOptions, TxOptions, with_transaction};
use neotales_dbapi_libsql::LibsqlPoolProvider;

async fn update_user(pool: &LibsqlPoolProvider) -> Result<u64, DbError> {
    let mut session = pool.acquire_async().await?;
    with_transaction(&mut *session, TxOptions::default(), |tx| {
        Box::pin(async move {
            tx.execute_async("UPDATE users SET active = 1 WHERE id = ?", QueryOptions::new().bind_i64(7))
                .await
        })
    })
    .await
}
```

## Licence 📜

[MIT](LICENSE.md)

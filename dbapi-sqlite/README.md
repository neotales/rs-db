# neotales-dbapi-sqlite

SQLite provider for `neotales-dbapi` built directly on `rusqlite`, with no SQLx in its graph.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-dbapi neotales-dbapi-sqlite
```

## What you can do 🔧

**Connect and run fluent queries over `rusqlite`.** Each worker thread owns one connection, and `bundled` compiles vendored SQLite by default.

```rust,no_run
use std::time::Duration;
use neotales_dbapi::DbError;
use neotales_dbapi::query::prelude::*;
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

async fn query_users() -> Result<Vec<(i64, String)>, DbError> {
    let provider = SqlitePoolProvider::connect(
        SqliteConfig::new("app.sqlite")
            .busy_timeout(Duration::from_secs(2))
            .max_connections(4),
    )
    .await?;

    provider
        .insert_into("users")
        .row(row! { email: "ada@example.org", active: true })
        .execute()
        .await?;

    provider
        .from("users")
        .select(["id", "email"])
        .where_eq("active", true)
        .all_as::<(i64, String)>()
        .await
}
```

**Define tables with automatic transactional rebuilds.** Complex SQLite edits such as `.change()` rebuild the table inside a transaction while preserving rows and indexes.

```rust,no_run
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{DbError, PoolQueryExt as _};
use neotales_dbapi_sqlite::SqlitePoolProvider;

async fn setup_schema(pool: &SqlitePoolProvider) -> Result<bool, DbError> {
    pool.schema()
        .create_if_not_exists("posts", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("title");
            t.timestamps();
        })
        .await?;

    pool.schema()
        .table("posts", |t| {
            t.string("title").length(200).change();
            t.rename_column("title", "headline");
        })
        .await?;

    pool.schema().has_column("posts", "headline").await
}
```

**Run async transactions or blocking `rusqlite` sessions.** Use `with_transaction` on async callers or `acquire_sync_sqlite` and `begin_immediate` on synchronous code.

```rust,no_run
use neotales_dbapi::sync::Session as _;
use neotales_dbapi::{DbError, Pool, QueryOptions, RowLimit, TxOptions, with_transaction};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

async fn async_tx(pool: &SqlitePoolProvider) -> Result<u64, DbError> {
    let mut session = pool.acquire_async().await?;
    with_transaction(&mut *session, TxOptions::default(), |tx| {
        Box::pin(async move {
            tx.execute_async("UPDATE users SET active = 0 WHERE id = ?", QueryOptions::new().bind_i64(1))
                .await
        })
    })
    .await
}

fn sync_read() -> Result<i64, DbError> {
    let pool = SqlitePoolProvider::connect_sync(SqliteConfig::new("app.sqlite"))?;
    let mut session = pool.acquire_sync_sqlite()?;
    let row = session.fetch_one("SELECT 1 AS answer", QueryOptions::new().row_limit(RowLimit::new(1, 64)?))?;
    row.read::<i64>("answer")
}
```

## Licence 📜

[MIT](LICENSE.md)

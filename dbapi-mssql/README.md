# neotales-dbapi-mssql

SQL Server 2022 provider for `neotales-dbapi`, built on pure-Rust `tiberius` with `rustls`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-dbapi neotales-dbapi-mssql
```

## What you can do 🔧

**Know which TLS provider your graph includes.** Isolated `neotales-libsql` uses
`ring`, including its dev dependencies. `neotales-dbapi-mssql` still pulls
`aws-lc-rs` through `tiberius` and its default `tokio-rustls` features. A Cargo
graph combining both providers contains `aws-lc-rs`. Removing that dependency
requires an upstream ring-capable Tiberius release.

**Connect with verified TLS and query bounded rows.** `MssqlConfig::new` verifies the certificate chain and hostname against system roots; use `MssqlTls::PinnedCertificate` for a self-signed certificate.

```rust,no_run
use neotales_dbapi::{DbError, Pool, QueryOptions, RowLimit};
use neotales_dbapi_mssql::{MssqlConfig, MssqlPoolProvider};

async fn fetch_names() -> Result<Vec<String>, DbError> {
    let provider = MssqlPoolProvider::connect(MssqlConfig::new(
        "sql.example.com",
        1433,
        "app",
        "from-your-secret-store",
        "app",
    ))
    .await?;

    let rows = provider
        .fetch_all_async(
            "SELECT name FROM users",
            QueryOptions::new().limit(RowLimit::new(10, 4096)?),
        )
        .await?;
    rows.into_iter().map(|r| r.read::<String>("name")).collect()
}
```

**Define T-SQL tables, filtered indexes, and schemas in Rust.** Note that `dbapi-mssql` blocks `sp_rename` on live sessions unless called through an explicit trusted batch.

```rust,no_run
use neotales_dbapi::query::prelude::col;
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{DbError, PoolQueryExt as _};
use neotales_dbapi_mssql::MssqlPoolProvider;

async fn setup_schema(pool: &MssqlPoolProvider) -> Result<bool, DbError> {
    pool.schema()
        .create_if_not_exists("posts", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("title").length(120);
            t.boolean("published").default(false);
            t.index(["author_id"]).include(["title"]).where_expr(col("published").eq(true));
        })
        .await?;

    pool.schema().has_index("posts", "posts_author_id_index").await
}
```

**Run transactions and trusted scripts explicitly.** `execute_async` permits only `INSERT ... VALUES` and restricted `UPDATE`; use `execute_trusted_script_async` for other batches.

```rust,no_run
use neotales_dbapi::{DbError, Pool, QueryOptions, TxOptions, with_transaction};
use neotales_dbapi_mssql::MssqlPoolProvider;

async fn apply_batch(pool: &MssqlPoolProvider) -> Result<(), DbError> {
    let mut session = pool.acquire_async().await?;
    with_transaction(&mut *session, TxOptions::default(), |tx| {
        Box::pin(async move {
            tx.execute_trusted_script_async("DELETE FROM archived_events", QueryOptions::new()).await
        })
    })
    .await
}
```

## Licence 📜

[MIT](LICENSE.md)

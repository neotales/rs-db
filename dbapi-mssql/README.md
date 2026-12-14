# neotales-dbapi-mssql

SQL Server 2022 provider for `neotales-dbapi`, built on pure-Rust `tiberius` with `rustls`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi-mssql.svg)](https://crates.io/crates/neotales-dbapi-mssql) [![docs.rs](https://docs.rs/neotales-dbapi-mssql/badge.svg)](https://docs.rs/neotales-dbapi-mssql/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-dbapi neotales-dbapi-mssql
```

## What you can do 🔧

**Connect with verified TLS and query bounded rows.** `MssqlConfig::new` verifies the certificate chain and hostname against system roots.
Use `MssqlTls::PinnedCertificate` for a self-signed certificate.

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
            QueryOptions::new().row_limit(RowLimit::new(10, 4096)?),
        )
        .await?;
    rows.into_iter().map(|r| r.read::<String>("name")).collect()
}
```

**Define T-SQL tables, filtered indexes, and schemas in Rust.** The referenced `authors(id)` table and key must exist before this setup runs. `sp_rename` is blocked on ordinary sessions and in trusted batches.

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

`execute_async` accepts restricted statement shapes. Use `execute_trusted_script_async` for other supported batches.
This provider includes `aws-lc-rs` through Tiberius's TLS dependencies.
See the [query guide](https://github.com/neotales/rs-db/blob/dev/docs/query-builder.md) for trusted scripts and transaction rules.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

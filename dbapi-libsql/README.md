# neotales-dbapi-libsql

Remote libSQL and Turso provider for `neotales-dbapi` over the Hrana HTTP protocol.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi-libsql.svg)](https://crates.io/crates/neotales-dbapi-libsql) [![docs.rs](https://docs.rs/neotales-dbapi-libsql/badge.svg)](https://docs.rs/neotales-dbapi-libsql/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-dbapi neotales-dbapi-libsql
```

## What you can do 🔧

**Connect over verified TLS and bind SQLite parameters.** `LibsqlConfig::remote` accepts `libsql://` and `https://` endpoints only and keeps driver types out of the public API. The query assumes an existing `users(id, name)` table.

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

**Define tables and run transactional rebuilds on remote libSQL.** Complex column
edits rebuild inside a transaction with `PRAGMA defer_foreign_keys = on` and a
post-rebuild `PRAGMA foreign_key_check`. The table guard does not guard the
separately emitted index. The later alter is one-shot, so do not rerun this setup unchanged.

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

Interrupted commits report an unknown outcome. Do not automatically retry them.
Trusted scripts independently reject executable `PRAGMA`, `ATTACH`, and `DETACH` tokens,
and `load_extension(...)` calls (including quoted function names), at preflight and dispatch.
Matching text inside literals, comments, or larger identifiers is allowed, as are non-call
`load_extension` identifiers and `CREATE TABLE`/`INSERT INTO` table targets. Other ambiguous
`load_extension(...)` contexts are conservatively refused: this is a lexical directive guard,
not a SQL authorization parser.
See the [transaction guide](https://github.com/neotales/rs-db/blob/dev/docs/query-builder.md) for interactive transactions.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

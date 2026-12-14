# neotales-dbapi-postgres

PostgreSQL 17 provider for `neotales-dbapi` with verified `rustls` TLS and no `SQLx` dependency.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi-postgres.svg)](https://crates.io/crates/neotales-dbapi-postgres) [![docs.rs](https://docs.rs/neotales-dbapi-postgres/badge.svg)](https://docs.rs/neotales-dbapi-postgres/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-dbapi neotales-dbapi-postgres
```

## What you can do 🔧

**Open a verified-TLS pool and query typed rows.** `VerifiedTls` validates the server certificate chain and hostname against DER trust roots, and `PoolOptions` bounds open connections and statement cancellation grace. The query assumes an existing `users(id, email, active)` table.

```rust,no_run
use std::time::Duration;
use neotales_dbapi::query::prelude::*;
use neotales_dbapi_postgres::{Config, PoolOptions, PostgresPool, Profile, VerifiedTls};

async fn fetch_users(root_der: &[u8]) -> Result<Vec<(i64, String)>, Box<dyn std::error::Error>> {
    let mut config = Config::new();
    config.host("db.example.com").user("app").dbname("app");
    let policy = PoolOptions::new(
        4,
        Profile::normal(Duration::from_secs(5), Duration::from_secs(1))?,
        Duration::from_secs(60),
    )?;
    let pool = PostgresPool::new(config, VerifiedTls::new(&[root_der])?, policy)?;

    pool.from("users")
        .select(["id", "email"])
        .where_eq("active", true)
        .limit(50)
        .all_as::<(i64, String)>()
        .await
        .map_err(Into::into)
}
```

**Define tables, pgvector extensions, and indexes in Rust.** `.schema()` executes
blueprints inside transactions, except for `CONCURRENTLY` indexes.
The table guard does not guard separately emitted indexes, so this setup is not
repeatable as a whole. Install pgvector on the server and grant the role permission
to create the extension first. An existing `posts` table must match the definition.

```rust,no_run
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{DbError, PoolQueryExt as _};
use neotales_dbapi_postgres::PostgresPool;

async fn setup_schema(pool: &PostgresPool) -> Result<bool, DbError> {
    pool.schema().ensure_vector_extension().await?;

    pool.schema()
        .create_if_not_exists("posts", |t| {
            t.id();
            t.string("title").length(160);
            t.vector("embedding", 1536);
            t.vector_index("embedding");
            t.timestamps_tz();
        })
        .await?;

    pool.schema().has_table("posts").await
}
```

`DropFunction` signatures should use canonical types such as `pg_catalog.int4`, not quoted
`integer`.

An unconfirmed `COMMIT` returns `CommitOutcomeUnknown`. Do not automatically retry it.
See the [transaction guide](https://github.com/neotales/rs-db/blob/dev/docs/query-builder.md) for transaction helpers.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

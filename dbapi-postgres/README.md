# neotales-dbapi-postgres

PostgreSQL 17 provider for `neotales-dbapi` with verified `rustls` TLS and no `SQLx` dependency.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-dbapi neotales-dbapi-postgres
```

## What you can do 🔧

**Open a verified-TLS pool and query typed rows.** `VerifiedTls` validates the server certificate chain and hostname against DER trust roots, and `PoolOptions` bounds open connections and statement cancellation grace.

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

**Define tables, pgvector extensions, and indexes in Rust.** `.schema()` executes blueprints directly inside transactions (or non-transactionally for `CONCURRENTLY` indexes).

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

**Run transactions with explicit uncertain-commit errors.** An unconfirmed `COMMIT` returns `CommitOutcomeUnknown` instead of claiming rollback or retrying automatically.

```rust,no_run
use neotales_dbapi::{DbError, Pool, QueryOptions, TxOptions, with_transaction};
use neotales_dbapi_postgres::PostgresPool;

async fn transfer(pool: &PostgresPool) -> Result<u64, DbError> {
    let mut session = pool.acquire_async().await?;
    with_transaction(&mut *session, TxOptions::default(), |tx| {
        Box::pin(async move {
            tx.execute_async(
                "UPDATE accounts SET balance = balance - 10 WHERE id = $1",
                QueryOptions::new().bind_i64(1),
            )
            .await
        })
    })
    .await
}
```

## Licence 📜

[MIT](LICENSE.md)

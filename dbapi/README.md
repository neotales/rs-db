# neotales-dbapi

Driver-neutral Rust database traits with fluent query and schema builders, bounded row reading, and async or blocking pools.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

`neotales-dbapi` defines the shared traits and builders. Pair it with a provider crate such as `neotales-dbapi-sqlite`:

```sh
cargo add neotales-dbapi neotales-dbapi-sqlite
cargo add tokio --features macros,rt-multi-thread
```

## What you can do 🔧

**Build and execute dialect-safe CRUD queries.** Call `.from(...)`, `.insert_into(...)`, `.update(...)`, or `.delete_from(...)` directly on any `Pool`, `Session`, or `Transaction`.

```rust,no_run
use neotales_dbapi::query::prelude::*;
use neotales_dbapi::{DbError, Pool};

async fn query_users(pool: &dyn Pool) -> Result<Vec<(i64, String)>, DbError> {
    pool.insert_into("users")
        .row(row! { email: "ada@example.org", active: true })
        .execute()
        .await?;

    pool.from("users")
        .select(["id", "email"])
        .where_eq("active", true)
        .order_asc("id")
        .limit(50)
        .all_as::<(i64, String)>()
        .await
}
```

**Define and introspect schemas across 8 dialects.** Call `.schema()` on `Send` or `!Send` (`local::Pool`) targets, or compile driver-free scripts with `SchemaBuilder`.

```rust,no_run
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{DbError, Dialect, Pool};

async fn migrate_and_inspect(pool: &dyn Pool) -> Result<String, DbError> {
    pool.schema()
        .create_if_not_exists("posts", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("title").length(160);
            t.timestamps_tz();
            t.index(["author_id", "created_at"]);
        })
        .await?;

    pool.schema()
        .table("posts", |t| {
            t.string("slug").nullable();
            t.index(["slug"]);
        })
        .await?;

    assert!(pool.schema().has_columns("posts", ["id", "title", "slug"]).await?);

    SchemaBuilder::new()
        .create("tags", |t| {
            t.id();
            t.string("name").unique();
        })
        .build()
        .to_script(Dialect::Postgres)
}
```

**Run atomic transactions.** `with_transaction` acquires a session, begins a transaction, commits on `Ok`, and rolls back on `Err`. Unconfirmed commits return `ErrorKind::CommitOutcomeUnknown` instead of claiming rollback.

```rust,no_run
use neotales_dbapi::query::prelude::*;
use neotales_dbapi::{DbError, Pool, QueryOptions, TxOptions, with_transaction};

async fn transfer(pool: &dyn Pool) -> Result<u64, DbError> {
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

**Stream bounded result sets by page.** `PageStream` chunks an already-fetched `Reader` into fixed-size pages under one `RowLimit`.

```rust,no_run
use futures_util::TryStreamExt;
use neotales_dbapi::paging::{Page, PageSize, PageStream};
use neotales_dbapi::{DbError, QueryOptions, RowLimit, Session};

async fn read_pages(session: &mut dyn Session) -> Result<Vec<Page>, DbError> {
    let reader = session
        .fetch_async(
            "SELECT name FROM users ORDER BY name",
            QueryOptions::new().limit(RowLimit::new(100, 65_536)?),
        )
        .await?;
    PageStream::new(reader, PageSize::try_from(25)?)
        .try_collect()
        .await
}
```

See the complete guides in [`../docs/query-builder.md`](../docs/query-builder.md) and [`../docs/schema-builder.md`](../docs/schema-builder.md), or run the SQLite examples:

```sh
cargo run -p neotales-dbapi-sqlite --example query_builder
cargo run -p neotales-dbapi-sqlite --example schema_builder
```

## Licence 📜

[MIT](LICENSE.md)

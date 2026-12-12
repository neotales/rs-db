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

**Read and create typed models.** `features = ["model"]` enables the
model traits and builders without procedural macros. `features = ["model-macros"]`
also enables `#[model]`.

```sh
cargo add neotales-dbapi --features model-macros
```

```rust,no_run
use neotales_dbapi::prelude::*;

#[neotales_dbapi::model(table = "users")]
struct User {
    #[default]
    id: i64,
    name: String,
}

async fn create_user(pool: &dyn Pool) -> Result<u64, ModelError> {
    pool.model::<User>().create()
        .set(User::name, "Ada")
        .execute()
        .await
}

async fn find_user(pool: &dyn Pool, id: i64) -> Result<User, TransactionError<ModelError>> {
    pool.try_transaction(TxOptions::default(), async |tx| {
        tx.model::<User>().find_or_fail(id).await
    }).await
}
```

Model `.returning()` rejects MSSQL, although the lower-level `Insert` and `Update`
builders support its `OUTPUT` clause.

Read with `pool.model::<User>().filter(User::name.eq("Ada")).all().await?`.
Model reads inherit the effective pool limit. `.exists()` and `.count()` retain
filters and soft-delete scopes without decoding models. Repository code can still
use `User::query(executor)`. `try_transaction` retains domain and rollback errors;
an uncertain commit must not be retried.

**Preview schema operations without a connection.** SQLite rebuilds report
`RequiresLiveInspection`; strict `to_sql` still rejects them.

```rust
use neotales_dbapi::{Dialect, schema::{SchemaBuilder, SchemaCompileOptions, SchemaOpPreview}};
let plan = SchemaBuilder::new().table("users", |t| {
    t.string("name").length(160).change();
}).build();
let preview = plan.preview(Dialect::Sqlite, &SchemaCompileOptions::default())?;
assert!(matches!(preview.operations[0].outcome, SchemaOpPreview::RequiresLiveInspection));
# Ok::<(), neotales_dbapi::DbError>(())
```

**Bind indexed SQL without macros.** SQL text must be trusted. Bind user values;
never concatenate them into the statement.

```rust,no_run
use neotales_dbapi::prelude::*;

async fn user(pool: &dyn Pool, id: i64) -> Result<(i64, String), DbError> {
    pool.sql("SELECT id, name FROM users WHERE id = ?1")
        .bind(id)
        .row_limit(RowLimit::new(10, 65_536)?)
        .one_as()
        .await
}
```

**Build and execute dialect-safe CRUD queries.** Call `.from(...)`, `.insert_into(...)`, `.update(...)`, or `.delete_from(...)` directly on any `Pool`, `Session`, or `Transaction`.

```rust,no_run
use neotales_dbapi::prelude::*;

async fn query_users(pool: &dyn Pool) -> Result<Vec<(i64, String)>, DbError> {
    pool.insert_into("users")
        .row(row! { email: "ada@example.org", active: true })
        .execute()
        .await?;

    pool.from("users")
        .select(["id", "email"])
        .where_any([col("active").eq(true), col("email").eq("ada@example.org")])
        .where_between("id", 1, 1000)
        .order_asc("id")
        .limit(50)
        .all_as::<(i64, String)>()
        .await
}
```

Aggregate with `.select_expr(sum(col("amount"))).scalar_as::<i64>().await?`;
`avg`, `min`, and `max` build aggregate expressions too.

**Compile schemas for 8 dialects.** Call `.schema()` on supported live targets,
or compile driver-free scripts with `SchemaBuilder`. D1 supports offline plans,
not live DBAPI schema execution or introspection.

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

**Run atomic transactions.** `pool.transaction` acquires one session, commits on
`Ok`, and rolls back on `Err`. Unconfirmed commits return
`ErrorKind::CommitOutcomeUnknown` instead of claiming rollback.

```rust,no_run
use neotales_dbapi::prelude::*;

async fn transfer(pool: &dyn Pool) -> Result<u64, DbError> {
    pool.transaction(TxOptions::default(), async |tx| {
        tx.sql("UPDATE accounts SET balance = balance - 10 WHERE id = ?1")
            .bind(1_i64)
            .execute()
            .await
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
            QueryOptions::new().row_limit(RowLimit::new(100, 65_536)?),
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

## Query and advisory-lock source changes

`ConflictAction::DoUpdate` now has named `assignments` and `predicate` fields.
Existing construction and exhaustive matching must add `predicate: None` or bind
that field. `BinOp` adds `IsDistinctFrom` and `IsNotDistinctFrom`; `Expr` adds
`Cast { expr, ty: CastType }`. Update exhaustive matches accordingly.

Guarded conflict updates use `.do_update_where(assignments, predicate)` or
`.do_update_excluded_where(columns, predicate)`. The guard applies to the matched
update, never to conflict selection. SQL Server uses a targeted, single bound-row
`MERGE WITH (HOLDLOCK)`; callers must supply a real non-null unique key. A false or
unknown guard performs no action. Other unique-key violations propagate without
fallback or retry. `HOLDLOCK` trades increased contention for key-range protection.
MySQL/MariaDB targeted conflicts remain unsupported.

`advisory::AdvisoryLock` owns one exclusive lease through work and cleanup.
PostgreSQL and SQL Server support transaction mode only; MySQL/MariaDB also support
session mode and require `DiscardableSession`. Callbacks must not manipulate the
managed lock. A failed/uncertain release or cancellation discards that physical
lease. `LockError::ReleaseAfterSuccess` means work already succeeded: **do not replay**.
Timeout limits lock wait, not pool acquisition, callback work or cleanup.

## Licence 📜

[MIT](LICENSE.md)

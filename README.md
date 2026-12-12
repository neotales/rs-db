# rs-db

Driver-neutral Rust database traits, fluent SQL query and Laravel-style schema builders, verified TLS providers, and migration backends without `SQLx`.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate names and first versions exist. -->

## Install 📦

```sh
cargo add neotales-dbapi neotales-dbapi-sqlite
cargo add tokio --features macros,rt-multi-thread
```

Swap `neotales-dbapi-sqlite` for `neotales-dbapi-postgres`, `neotales-dbapi-mysql`, `neotales-dbapi-mariadb`, `neotales-dbapi-mssql`, `neotales-dbapi-clickhouse`, `neotales-dbapi-libsql`, or `neotales-dbapi-d1`.

## What you can do 🔧

**Render typed SQL for all 8 dialects.** Execution depends on the provider and SQL shape. D1 is a wasm binding with explicit uncertain-write methods, not uniform DBAPI execution.

```rust,no_run
use neotales_dbapi::prelude::*;
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

async fn run() -> Result<(), DbError> {
    let pool = SqlitePoolProvider::connect(SqliteConfig::new("app.sqlite")).await?;

    pool.schema().create_if_not_exists("users", |t| {
        t.string("email");
        t.boolean("active");
    }).await?;

    let created = pool
        .insert_into("users")
        .row(row! { email: "ada@example.org", active: true })
        .execute()
        .await?;
    assert_eq!(created, 1);

    let active_emails: Vec<(String,)> = pool
        .from("users")
        .select(["email"])
        .where_eq("active", true)
        .limit(50)
        .all_as()
        .await?;
    assert_eq!(active_emails, vec![("ada@example.org".to_owned(),)]);
    Ok(())
}
```

**Define tables and run migrations in Rust.** `.schema()` executes blueprints live (including transactional SQLite table rebuilds), and `SchemaMigrations` compiles checksummed scripts for any migration backend.

```rust,no_run
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{DbError, Pool};
use neotales_migration::Dialect;
use neotales_migration::schema::SchemaMigrations;

async fn setup(pool: &dyn Pool) -> Result<(), Box<dyn std::error::Error>> {
    pool.schema()
        .create_if_not_exists("posts", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("title").length(160);
            t.timestamps_tz();
            t.index(["author_id", "created_at"]);
        })
        .await?;

    let suite = SchemaMigrations::new()
        .migration(1, "create_posts", |b| {
            b.create("posts", |t| {
                t.id();
                t.string("title");
            })
        })
        .migration(2, "add_posts_slug", |b| {
            b.table("posts", |t| {
                t.string("slug").nullable();
                t.index(["slug"]);
            })
        });
    let compiled = suite.compile(Dialect::PostgreSql)?;
    assert_eq!(compiled.as_slice().len(), 2);
    Ok(())
}
```

**Wrap any pool with retries and circuit breaking.** `PolicyPool` adds redaction-safe telemetry, and `ResilientPool` adds Azure SQL Serverless classification, bulkheads, and transaction replay.

See [`docs/query-builder.md`](docs/query-builder.md) and [`docs/schema-builder.md`](docs/schema-builder.md) for the full 8-dialect references, or run the live SQLite examples:

```sh
cargo run -p neotales-dbapi-sqlite --example query_builder
cargo run -p neotales-dbapi-sqlite --example schema_builder
cargo run -p neotales-migration --example schema_migrations
```

## Crates

| Group | Crates |
| --- | --- |
| Core | [`neotales-dbapi`](dbapi/README.md), [`neotales-dbapi-macros`](dbapi-macros/README.md), [`neotales-dbapi-resilience`](dbapi-resilience/README.md), [`neotales-dbapi-tls`](dbapi-tls/README.md) |
| Providers | [`neotales-dbapi-sqlite`](dbapi-sqlite/README.md), [`neotales-dbapi-postgres`](dbapi-postgres/README.md), [`neotales-dbapi-mysql`](dbapi-mysql/README.md), [`neotales-dbapi-mariadb`](dbapi-mariadb/README.md), [`neotales-dbapi-mssql`](dbapi-mssql/README.md), [`neotales-dbapi-clickhouse`](dbapi-clickhouse/README.md), [`neotales-dbapi-libsql`](dbapi-libsql/README.md), [`neotales-dbapi-d1`](dbapi-d1/README.md) |
| Migrations | [`neotales-migration`](migration/README.md), [`neotales-migration-sqlite`](migration-sqlite/README.md), [`neotales-migration-postgres`](migration-postgres/README.md), [`neotales-migration-mysql`](migration-mysql/README.md), [`neotales-migration-mariadb`](migration-mariadb/README.md), [`neotales-migration-mssql`](migration-mssql/README.md), [`neotales-migration-clickhouse`](migration-clickhouse/README.md), [`neotales-migration-libsql`](migration-libsql/README.md) |
| Transports | [`neotales-mysql-wire`](mysql-wire/README.md), [`neotales-tokio-postgres`](tokio-postgres/README.md), [`neotales-klickhouse`](klickhouse/README.md), [`neotales-libsql`](libsql/README.md) |

## Build and test

```sh
cargo fmt -p neotales-dbapi -p neotales-migration -- --check
cargo clippy -p neotales-dbapi --all-targets --no-deps -- -D warnings
cargo test -p neotales-dbapi --all-targets
eng/test-doctests.sh all
cargo doc -p neotales-dbapi --no-deps
```

Manual hosted evidence is separate from CI: [cloud vetting runbook](docs/live-cloud-testing.md).

## Licence 📜

[MIT](LICENSE.md). Retained fork licences: `neotales-klickhouse` and `neotales-tokio-postgres` are MIT OR Apache-2.0, and `neotales-libsql` is MIT.

# rs-db

Provides Rust database traits, SQL builders, verified-TLS providers, and migration backends without SQLx.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi.svg)](https://crates.io/crates/neotales-dbapi) [![docs.rs](https://docs.rs/neotales-dbapi/badge.svg)](https://docs.rs/neotales-dbapi/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

`neotales-dbapi` is the entry crate. Select a provider for database execution.

```sh
cargo add neotales-dbapi neotales-dbapi-sqlite
```

## What you can do 🔧

**Compile a schema before opening a connection.**

```rust
use neotales_dbapi::{DbError, Dialect};
use neotales_dbapi::schema::SchemaBuilder;

let plan = SchemaBuilder::new().create("users", |t| {
    t.id();
    t.string("email").unique();
}).build();
let sql = plan.to_script(Dialect::Sqlite)?;
assert!(sql.contains("users"));
assert!(sql.contains("email"));
# Ok::<(), DbError>(())
```

**Execute typed queries and migrations.** Start with the
[query guide](https://github.com/neotales/rs-db/blob/dev/docs/query-builder.md) or
[schema and migration guide](https://github.com/neotales/rs-db/blob/dev/docs/schema-builder.md).
For alpha consumers, read the
[0.1.0 graduation notes](https://github.com/neotales/rs-db/blob/dev/docs/migration-0.1.md)
before regenerating migrations or changing retry policies.
D1 supports explicit uncertain writes on wasm, not isolated DBAPI sessions.

### Crates

| Role | Packages |
| --- | --- |
| Core | [dbapi](https://docs.rs/neotales-dbapi/), [macros](https://docs.rs/neotales-dbapi-macros/), [resilience](https://docs.rs/neotales-dbapi-resilience/), [TLS](https://docs.rs/neotales-dbapi-tls/) |
| Providers | [SQLite](https://docs.rs/neotales-dbapi-sqlite/), [PostgreSQL](https://docs.rs/neotales-dbapi-postgres/), [MySQL](https://docs.rs/neotales-dbapi-mysql/), [MariaDB](https://docs.rs/neotales-dbapi-mariadb/), [SQL Server](https://docs.rs/neotales-dbapi-mssql/), [ClickHouse](https://docs.rs/neotales-dbapi-clickhouse/), [libSQL](https://docs.rs/neotales-dbapi-libsql/), [D1](https://docs.rs/neotales-dbapi-d1/) |
| Migrations | [planner](https://docs.rs/neotales-migration/), [SQLite](https://docs.rs/neotales-migration-sqlite/), [PostgreSQL](https://docs.rs/neotales-migration-postgres/), [MySQL](https://docs.rs/neotales-migration-mysql/), [MariaDB](https://docs.rs/neotales-migration-mariadb/), [SQL Server](https://docs.rs/neotales-migration-mssql/), [ClickHouse](https://docs.rs/neotales-migration-clickhouse/), [libSQL](https://docs.rs/neotales-migration-libsql/) |
| Transports | [MySQL wire](https://docs.rs/neotales-mysql-wire/), [tokio-postgres fork](https://docs.rs/neotales-tokio-postgres/), [klickhouse fork](https://docs.rs/neotales-klickhouse/), [libSQL fork](https://docs.rs/neotales-libsql/) |

### Build and test

The workspace pins Rust 1.100.0. Network providers use Tokio; SQLite bundles its C library by default.
Fixture-free checks need no database credentials.

```sh
cargo fmt --all -- --check
cargo test --workspace --exclude neotales-dbapi-d1 --exclude neotales-dbapi-postgres --all-targets --locked
cargo test -p neotales-dbapi-postgres --lib --locked
eng/test-doctests.sh all
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --locked
```

PostgreSQL integration tests, including `pool_reset_research`, require a disposable server.
See the [cloud vetting runbook](https://github.com/neotales/rs-db/blob/dev/docs/live-cloud-testing.md)
for separately enabled hosted checks.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md).
Forks retain their upstream licences in their package directories.

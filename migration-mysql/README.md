# neotales-migration-mysql

Applies MySQL 8.4 migrations with dirty markers for interrupted DDL.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-migration-mysql.svg)](https://crates.io/crates/neotales-migration-mysql) [![docs.rs](https://docs.rs/neotales-migration-mysql/badge.svg)](https://docs.rs/neotales-migration-mysql/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-migration neotales-migration-mysql neotales-dbapi-mysql
```

## What you can do 🔧

**Apply blueprints under a session-owned `GET_LOCK`.** Put added indexes in a table alteration to generate MySQL-compatible rollback SQL.

```rust,no_run
use std::time::Duration;
use neotales_dbapi_mysql::MySqlPoolProvider;
use neotales_migration::{SchemaDialect, schema::SchemaMigrations};
use neotales_migration_mysql::MySqlBackend;

async fn migrate(pool: &MySqlPoolProvider) -> Result<(), Box<dyn std::error::Error>> {
    let migrations = SchemaMigrations::new()
        .migration(1, "create_posts", |b| {
            b.create("posts", |t| { t.id(); t.string("title").length(120); })
        })
        .migration(2, "index_posts", |b| b.table("posts", |t| { t.index(["title"]); }))
        .compile(SchemaDialect::MySql)?;
    assert_eq!(migrations.as_slice().len(), 2);
    let backend = MySqlBackend::new("app", "schema_history", Duration::from_secs(5))?;
    backend.up(pool, "blog", &migrations, "fp-v1", &["posts"]).await?;
    Ok(())
}
```

MySQL commits most DDL implicitly. An interrupted migration leaves a dirty marker that blocks automated runs.
Inspect the actual schema before calling `reconcile`; a marker does not prove whether DDL ran.
Before dispatch, `up` checks projected history against a 65,536-row and 16 MiB encoded-byte ceiling.
See the [migration guide](https://github.com/neotales/rs-db/blob/dev/docs/schema-builder.md) for recovery and rollback.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

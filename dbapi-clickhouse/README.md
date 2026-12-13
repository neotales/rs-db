# neotales-dbapi-clickhouse

Native-protocol ClickHouse 24.8 LTS provider for `neotales-dbapi` over verified TLS.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi-clickhouse.svg)](https://crates.io/crates/neotales-dbapi-clickhouse) [![docs.rs](https://docs.rs/neotales-dbapi-clickhouse/badge.svg)](https://docs.rs/neotales-dbapi-clickhouse/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-dbapi neotales-dbapi-clickhouse
```

## What you can do 🔧

**Fetch bounded results with native `{pN:Type}` parameters.** ClickHouse 24.8 LTS is verified after connect, and other server versions fail closed with `Unsupported`.

```rust,no_run
use std::time::Duration;
use neotales_dbapi::{DbError, DbType, Parameter, Pool, QueryOptions, RowLimit, Value};
use neotales_dbapi_clickhouse::{ClickHouseConfig, ClickHousePoolProvider};

async fn query_users() -> Result<Vec<String>, DbError> {
    let provider = ClickHousePoolProvider::connect(
        ClickHouseConfig::new("clickhouse.example", 9440, "app", "app")
            .password("from-your-secret-store")
            .ca_file("/etc/ssl/private-ca.pem")
            .request_timeout(Duration::from_secs(10)),
    )
    .await?;

    let params = [Parameter::new(DbType::I64, Value::I64(7))?];
    let rows = provider
        .fetch_all_async(
            "SELECT name FROM users WHERE id = {p1:Int64}",
            QueryOptions::new().bind_all(&params).row_limit(RowLimit::new(10, 4096)?),
        )
        .await?;
    rows.into_iter().map(|r| r.read::<String>("name")).collect()
}
```

**Compile schemas and execute `CREATE`, `DROP`, and `INSERT` without inventing row counts.** Trait `execute_async`, transactions, and `ALTER` fail closed with `Unsupported`, while `ClickHouseSession::execute_no_count` executes single `CREATE`, `DROP`, or `INSERT` statements until `EndOfStream` and `pool.schema()` reads tables, columns, and views.

```rust,no_run
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{DbError, Dialect, PoolQueryExt as _, QueryOptions};
use neotales_dbapi_clickhouse::ClickHousePoolProvider;

async fn setup_and_inspect(pool: &ClickHousePoolProvider) -> Result<bool, DbError> {
    let plan = SchemaBuilder::new()
        .create("events", |t| {
            t.big_integer("id");
            t.string("kind").length(64);
            t.clickhouse_engine("MergeTree()");
            t.clickhouse_order_by(["kind", "id"]);
        })
        .build();

    let mut ch = pool.acquire_clickhouse().await?;
    for stmt in plan.to_sql(Dialect::ClickHouse)? {
        ch.execute_no_count(&stmt, QueryOptions::new()).await?;
    }
    pool.schema().has_table("events").await
}
```

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

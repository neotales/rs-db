# neotales-dbapi-resilience

Driver-aware retry policies, circuit breakers, bulkheads, rate limiters, and transaction retry helpers for `neotales-dbapi`.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

By [x0craft](https://github.com/x0craft).

<!-- badges: crates.io, docs.rs, CI. Add once the crate is published. -->

## Install 📦

```sh
cargo add neotales-dbapi-resilience neotales-dbapi
```

Disable the default `tokio` runtime feature to inject a custom async sleeper, timer, and random source:

```sh
cargo add neotales-dbapi-resilience --no-default-features
```

## What you can do 🔧

**Classify driver codes without leaking error text.** `neotales-dbapi` stores sanitized `driver()`, `driver_code()`, and `sqlstate()` values on `DbError`, so rules can distinguish Azure SQL serverless wakeups (`40613`), throttling (`40197`, `10928`), deadlocks (`1205`), and firewall/auth errors (`40615`, `18456`):

```rust
use neotales_dbapi::{DbError, ErrorKind};
use neotales_dbapi_resilience::{DriverRuleSet, ErrorClassifier, FailureDisposition, RetryContext};

let rules = DriverRuleSet::azure_sql();

let serverless_resume = DbError::new(ErrorKind::Unavailable)
    .with_driver("mssql")
    .with_numeric_code(40613);
assert_eq!(
    rules.classify(serverless_resume, RetryContext::Acquire),
    FailureDisposition::Retryable { trips_breaker: true }
);

let auth_rejected = DbError::new(ErrorKind::Authentication)
    .with_driver("mssql")
    .with_numeric_code(18456);
assert_eq!(
    rules.classify(auth_rejected, RetryContext::Acquire),
    FailureDisposition::Permanent { trips_breaker: false }
);
```

**Wrap any `Pool` with `ResilientPool` and Azure SQL Serverless presets.** `ResilientPool` implements `neotales_dbapi::Pool` so existing callers using `Arc<dyn Pool>` gain acquire retries, consecutive-failure circuit breaking (`CIRCUIT_OPEN`), bulkheads (`BULKHEAD_FULL`), and Tokio retry runtimes without changing query code:

```rust,no_run
use std::sync::Arc;
use neotales_dbapi::Pool;
use neotales_dbapi_resilience::{DbResiliencePolicy, ResilientPool, ResilientPoolExt};

# fn wrap(raw_pool: impl Pool + 'static) {
let resilient: ResilientPool = raw_pool.with_resilience(DbResiliencePolicy::azure_sql_serverless());
let pool: Arc<dyn Pool> = Arc::new(resilient);
# let _ = pool;
# }
```

**Extend rules for custom drivers or vendor codes.** Match by canonical driver string (`"mssql"`, `"postgres"`, `"mysql"`, `"mariadb"`, `"sqlite"`, `"libsql"`, `"clickhouse"`, `"d1"`, or any custom driver name), numeric error code, ASCII symbolic code, or five-character SQLSTATE:

```rust
use neotales_dbapi::{DbError, ErrorKind};
use neotales_dbapi_resilience::{DriverRuleSet, ErrorClassifier, FailureDisposition, RetryContext};

let rules = DriverRuleSet::default_all()
    .with_retryable_numeric_code("custom-db", 9001, true)
    .with_permanent_numeric_code("custom-db", 9002);

let transient = DbError::new(ErrorKind::Server)
    .with_driver("custom-db")
    .with_numeric_code(9001);
assert_eq!(
    rules.classify(transient, RetryContext::Read),
    FailureDisposition::Retryable { trips_breaker: true }
);
```

**Replay whole transactions on deadlocks and pre-commit faults.** Statement-level pool retries refuse `Transaction` calls, because partial work would vanish on rollback. `ResilientPoolExt::run_tx_resilient` begins, runs, commits, rolls back on error, and replays the full unit of work safely:

```rust,no_run
use neotales_dbapi::{Pool, QueryOptions, TxOptions};
use neotales_dbapi_resilience::{DbResiliencePolicy, ResilientPoolExt};

# async fn transfer(pool: &dyn Pool) -> Result<u64, neotales_dbapi::DbError> {
let policy = DbResiliencePolicy::azure_sql();
pool.run_tx_resilient(&policy, TxOptions::default(), |tx| {
    Box::pin(async move {
        tx.execute_async("UPDATE accounts SET balance = balance - 1 WHERE id = 1", QueryOptions::new()).await
    })
})
.await
# }
```

## Licence 📜

[MIT](../LICENSE.md). See [LICENSE.md](../LICENSE.md).

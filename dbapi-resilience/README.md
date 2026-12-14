# neotales-dbapi-resilience

Adds driver-aware retry classification, circuit breakers, and transaction retry helpers to DBAPI pools.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-dbapi-resilience.svg)](https://crates.io/crates/neotales-dbapi-resilience) [![docs.rs](https://docs.rs/neotales-dbapi-resilience/badge.svg)](https://docs.rs/neotales-dbapi-resilience/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-dbapi-resilience neotales-dbapi
```

## What you can do 🔁

**Bound retry attempts and delay.** This uses the `neotales-retry` 0.1.0 API re-exported by the resilience crate.

```rust
use std::time::Duration;
use neotales_dbapi_resilience::{DbResiliencePolicy, Delay, RetryPolicy};

let retry = RetryPolicy::new(
    3,
    Delay::decorrelated_jitter(Duration::from_millis(100), Duration::from_secs(2)),
)?;
let policy = DbResiliencePolicy::new(retry).total_timeout(Duration::from_secs(15));
let _pool_policy = policy.to_dbapi_pool_policy();
# Ok::<(), Box<dyn std::error::Error>>(())
```

**Classify codes without exposing server text.**

```rust
use neotales_dbapi::{DbError, ErrorKind};
use neotales_dbapi_resilience::{DriverRuleSet, ErrorClassifier, FailureDisposition, RetryContext};

let error = DbError::new(ErrorKind::Unavailable)
    .with_driver("mssql").with_numeric_code(40613);
assert_eq!(
    DriverRuleSet::azure_sql().classify(error, RetryContext::Acquire),
    FailureDisposition::retryable(true),
);
```

**Wrap an existing pool.** The serverless preset includes an acquire retry budget for SQL Server wakeups.
The wrapper acquires sessions and dispatches execute/fetch through them, bypassing those
method overrides on the wrapped pool. Place custom policy and telemetry at the acquired
session boundary when they must apply.

```rust,no_run
use neotales_dbapi::Pool;
use neotales_dbapi_resilience::{DbResiliencePolicy, ResilientPool, ResilientPoolExt};

fn wrap(pool: impl Pool + 'static) -> ResilientPool {
    pool.with_resilience(DbResiliencePolicy::azure_sql_serverless())
}
```

Presets do not replay unmarked fetches, including `RETURNING` writes. Opt in per call
with `ReplaySafety::ExplicitlyReplaySafe`, or set `retry_fetches_by_default(true)` only
if every fetch through that pool is safe to repeat. SQL shape does not prove replay safety.
Unmarked writes qualify only for enabled, proven pre-dispatch acquisition refusals.

Cancellation or timeout during a pending execute or fetch reports `WriteOutcomeUnknown`;
an interrupted pending commit reports `CommitOutcomeUnknown`. Neither grants replay,
even if a custom classifier requests it. `AttemptFailed::will_retry` records classifier
and replay-safety intent, not a guaranteed sleep or another dispatch; cancellation or
the remaining budget can prevent both.

Never replay an uncertain commit or unresolved rollback. `run_tx_resilient` retries whole
eligible transactions, not isolated statements inside a transaction. Its closure must be
safe to replay in full, including non-database side effects that rollback cannot undo.
Disable the default `tokio` feature only when supplying your own sleeper, timer, and random source.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/LICENSE.md)

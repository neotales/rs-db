# Migrating from 0.0.0-alpha.5 to 0.1.0

The 0.1 API freeze deliberately breaks exhaustive alpha-era matches and public
record literals. This document describes the target 0.1 contract; the freeze
preparation itself retains workspace versions at `0.0.0-alpha.5`.

## Match extensible types conservatively

Growth-point enums in dbapi, schema/query compilation, migration, resilience,
providers and wire transports now use `#[non_exhaustive]`. External matches need
a wildcard even when every currently known variant is listed:

```rust
use neotales_dbapi::Dialect;

fn supports(dialect: Dialect) -> bool {
    match dialect {
        Dialect::Sqlite => true,
        _ => false,
    }
}
```

Resilience event record variants, `FailureDisposition` record variants, and
`SchemaMigrationError::Compile` also protect their payloads. Destructure these
using `..` and retain a wildcard for future enum variants. Construct them using
`ResilienceEvent::{attempt_failed,breaker_rejected,bulkhead_rejected,rate_limited}`,
`FailureDisposition::{retryable,permanent}` or `SchemaMigrationError::compile`.

Unknown dialects, values and settings are **not** permission to execute, disable
security, or guess an encoding: return `Unsupported`/`InvalidArgument`. Unknown
error categories must never grant retries, including through driver-code or
custom-classifier fallbacks. Unknown recovery state must halt reconciliation;
never clear a dirty marker merely because its state is unfamiliar.

`SchemaDirection` remains the fixed `Up`/`Down` choice. `Applied` and
`PersistedHistory` remain explicit v1 ledger records; they are not extensible
configuration objects.

## Replace configuration and report literals

External literals, including `..Default::default()`, no longer construct frozen
records. Use defaults or required-argument constructors, followed by `with_*`
overrides. Setters preserve every other field and existing validation still runs
at the normal operation/configuration boundary.

```rust
use neotales_dbapi::{Capabilities, ExecuteOptions, IsolationLevel, PoolPolicy, TxOptions};

let capabilities = Capabilities::new().with_transactions(true);
let tx = TxOptions::new()
    .with_isolation(Some(IsolationLevel::Serializable))
    .with_read_only(Some(true));
let execute = ExecuteOptions::new().with_timeout_ms(Some(1_000));
let policy = PoolPolicy::new().with_telemetry_enabled(true);
```

Construction entry points:

| Record | Entry point |
| --- | --- |
| `Capabilities`, `TxOptions`, `ExecuteOptions`, `PoolPolicy`, `PoolDefaults` | `new()` or `default()` |
| `pool::PoolConfig` | `new(max_connections)` or `default()`; existing unprefixed setters also remain |
| `DbEvent` | `new(operation, duration, outcome)`; SQL capture defaults to absent |
| `SchemaPlanPreview` | `new(operations)` |
| `SchemaOperationPreview` | `new(op_index, dialect, outcome)` |
| `mysql_wire::WireConfig` | `new(host, port, user, database, tls)`; TLS policy is explicit, password absent, connect timeout 15 seconds, strict decoding |
| `klickhouse::ClientOptions` | `new()` or `default()` |
| `migration::Planned` | `new(version, sql)` |
| `migration::FlattenAssessment` | `new(decision, state)` |

Every public field has a corresponding `with_<field>` setter. For example,
replace a `ClientOptions` literal with
`ClientOptions::new().with_username("reader".into())`, or a `WireConfig` timeout
override with `.with_connect_timeout(duration)`. Field reads remain available;
non-exhaustive record patterns require `..`.

## Package and dependency compatibility

All 24 publishable crates use edition 2024, Rust 1.100, and consistent package
identity metadata. The remote-only libSQL fork now also uses edition 2024.
Upstream attribution and licence notices are unchanged. Detached conformance
and D1 worker harnesses share the Rust 1.100 floor.

`neotales-retry` and `neotales-resilience` use compatible caret `0.1.0`
requirements. For resilience retry schedules, construct validated upstream
policies with `RetryPolicy::new(max_attempts, delay)` and handle its validation
result. Do not mix alpha-era policy types with 0.1 types. Lockstep sibling
dependencies will change together at release; cross-repository dependencies
remain caret requirements rather than exact sibling pins.

## Ownership of automatic down operations

Automatic reversal only drops objects created by unguarded creates. Table, index,
schema, and view creates using `if_not_exists`, and views using `or_replace`, now
return no inferred inverse. These operations may have reused or replaced an existing
object; dropping it on rollback would destroy caller-owned state. Supply an explicit
down definition (including the original view body for replacements), or mark the
migration irreversible. Named CHECK replacement and typed trigger/function drops also
require explicit down definitions.

These intentional changes alter migration checksums when regenerating guarded
creates or MSSQL plans containing view creation (`GO` batch isolation). Keep
already-applied migration definitions immutable; use new versions for changes.

`CreateView::columns` is unsupported on ClickHouse: the pinned 24.8 fixture
requires typed column definitions, not the portable name-only alias list.
Use an explicit native branch when typed ClickHouse view properties are needed.

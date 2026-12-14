# Migrating from 0.0.0-alpha.5 to 0.1.0

## Accepted legacy `time` compatibility

The fork and conformance harness intentionally retain `with-time-0_2` for the
0.1 compatibility line. The pinned upstream
`tokio-postgres/conformance/tests/test/types/mod.rs` references this feature;
removing it while retaining that source would break the conformance feature
matrix. This is an explicit compatibility acceptance, not a preference for the
legacy integration.

Sunset: remove `with-time-0_2` from the driver and harness, and refresh locks
once the pinned upstream conformance suite no longer references the feature.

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

Guarded index alterations and anonymous added primary keys no longer get guessed
down operations: the compiler cannot prove that a pre-existing object belongs to
the migration. A single such alteration makes the whole inferred down plan `None`,
even alongside reversible operations. A named added primary key carries its exact
constraint identity in both directions; an anonymous one has no inferred inverse.
PostgreSQL table rename no longer renames a conventional-looking
index as a side effect. Request an index rename explicitly when intended.
These intentional corrections can change generated SQL
and checksums. Keep already-applied definitions immutable; use new versions for
changes.

### Preserve historical migration bytes

Do not regenerate an already-applied alpha migration with the corrected schema
compiler. Preserve its exact `up` bytes, exact `down` bytes, and whether `down`
was present at all. Construct the historical entry with `Migration::new`, then
append a new version. The compatibility test's literal SQL and checksums are
captured fixtures; do not regenerate them from the current compiler. For
example, the single-view fixture is exactly:

```rust
use neotales_migration::{Applied, Migration, Migrations, PersistedHistory};
use rusqlite::{Connection, params};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let historical = Migration::new(
        1,
        "single",
        "create view [head] as SELECT [id] FROM [source];",
        Some("drop view if exists [head];".to_owned()),
    )?;
    assert_eq!(
        historical.checksum(),
        "eb7d3cb1df990ae869750e69a61494a52b86c27ee5d223cea90eb4e5c3e43c42"
    );
    // Seed only the historical identity: this SQL belongs to MSSQL, not SQLite.
    let mut db = Connection::open_in_memory()?;
    db.execute_batch("CREATE TABLE history (version INTEGER PRIMARY KEY, checksum TEXT NOT NULL);")?;
    db.execute(
        "INSERT INTO history (version, checksum) VALUES (?1, ?2)",
        params![1_i64, historical.checksum()],
    )?;
    let read_history = |db: &Connection| -> rusqlite::Result<PersistedHistory> {
        let mut statement = db.prepare("SELECT version, checksum FROM history ORDER BY version")?;
        let applied = statement.query_map([], |row| {
            let version: i64 = row.get(0)?;
            Ok(Applied {
                version: u64::try_from(version)
                    .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, version))?,
                checksum: row.get(1)?,
            })
        })?.collect::<Result<Vec<_>, _>>()?;
        Ok(PersistedHistory { applied, binding_fingerprint: "app-v1".into(), barrier: None })
    };
    let ledger = read_history(&db)?;
    let next = Migration::new(
        2, "appended", "CREATE TABLE appended_v2 (id INTEGER);", None,
    )?;
    let suite = Migrations::new(vec![historical, next.clone()])?;
    let state = suite.validate_persisted(&ledger)?;
    let pending = suite.plan_up(&state, "app-v1")?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].version, 2);
    // Apply only the appended version and record its identity atomically.
    let tx = db.transaction()?;
    tx.execute_batch(&pending[0].sql)?;
    tx.execute(
        "INSERT INTO history (version, checksum) VALUES (?1, ?2)",
        params![2_i64, next.checksum()],
    )?;
    tx.commit()?;
    let ledger = read_history(&db)?;
    assert_eq!(ledger.applied.len(), 2);
    let state = suite.validate_persisted(&ledger)?;
    assert!(suite.plan_up(&state, "app-v1")?.is_empty());
    Ok(())
}
```

The deployed fixture source is [`migration/tests/alpha_compat.rs`](../migration/tests/alpha_compat.rs).
Run this example through `cargo test --manifest-path eng/readme-doctests/Cargo.toml --doc --locked`.
The harness supplies `rusqlite` 0.43 with `bundled` for the isolated ledger fixture.
The checksum distinguishes `Some(down)` from `None`. A regenerated definition is drift, not an
upgrade. Keep the old version and append a new `Migration::new(...)` entry.
Represent a migration that originally had no down script with `None` (not
`Some("")`) and preserve that choice permanently.

## Third-party provider requirements

Third-party Send and local `Session` and `Transaction` implementations must implement
`preflight_trusted_script` for the trusted SQL they support. The default returns
`Unsupported`, even if `execute_trusted_script_async` is implemented. Validation must
have no effects and enforce the same restrictions as execution, including refusal
of transaction-control SQL. Wrappers must forward preflight to the actual provider.
Schema planning
preflights trusted submissions (and generated MSSQL batches) before dispatch,
but a custom provider that accepts everything bypasses the provider safety
boundary. If a SQLite rebuild temporarily changes foreign-key state, the
implementation must restore and verify the previous mode on every exit,
including begin failure. Opt in through `supports_schema_session_invalidation()`
only when `invalidate_schema_session()` can permanently refuse reuse synchronously
and infallibly, including after cancellation. Otherwise the FK-off interval is
refused. Lost cleanup quarantines the lease; transaction implementations must also
clean up or discard interrupted work before reuse.

ClickHouse supports ordinary views, not `CreateView::materialized()`;
materialized-view creation is explicitly refused. `CreateView::columns(...)`
is also unsupported there. `DialectSql` can render explicit native SQL offline,
but does not enable generic ClickHouse script execution.

## Extensible public shapes

The 0.1 freeze marks expandable records and owned enums `#[non_exhaustive]`.
Among them are `ClickHouseTelemetry`, `RelationBudget`, `IndexColumn`, query
`OrderBy`, `JoinClause`, and `Cte`, plus tokio-postgres `TransactionStatus`,
`CommandTag`, and `BatchCompletion`, and
klickhouse `QueryEvent` / `NativeParameter`. External code should construct
records through their constructors/setters where available, use `..` in
patterns, and include wildcard match arms. `tokio-postgres` drops the
`with-eui48-0_4` feature; use `with-eui48-1` if that integration is needed.

## Replay and interruption outcomes

Resilience presets no longer implicitly replay unmarked fetches, including writes
with `RETURNING`. Use `ReplaySafety::ExplicitlyReplaySafe` per call, or opt in with
`retry_fetches_by_default(true)` only when every fetch through the pool is safe to
repeat. There is no SQL-shape inference. Unmarked writes qualify only for enabled,
proven pre-dispatch acquisition refusals.

Cancellation or timeout during pending execute or fetch dispatch reports
`WriteOutcomeUnknown`; interrupted pending commit reports `CommitOutcomeUnknown`.
Unknown effects never grant replay, even through a custom classifier.
`AttemptFailed::will_retry` reports classifier and replay-safety intent, not a
guaranteed sleep or retry. Cancellation or the remaining budget can prevent both.

## Select all eight exact targets

`SchemaDialect` is the shared eight-target schema dialect, not the migration
template `Dialect`. Exact slots override family slots; `.default(value)` is an
explicit fallback slot. Start empty with `new()`. An unknown target (`None`) never
selects the fallback, and an unconfigured known target returns `Unsupported`.

```rust
use neotales_migration::SchemaDialect;
use neotales_migration::schema::DialectSwitch;

let label = DialectSwitch::new()
    .sqlite("sqlite")
    .libsql("libsql")
    .d1("d1")
    .postgres("postgres")
    .mysql("mysql")
    .mariadb("mariadb")
    .mssql("mssql")
    .clickhouse("clickhouse")
    .select(SchemaDialect::Postgres)?;
assert_eq!(label, "postgres");
# Ok::<(), neotales_dbapi::DbError>(())
```

# Review remediation at 9a06142

All seven MUST-FIX findings, six SHOULD-FIX findings, and the requested security
re-audit changes are addressed. Versions are unchanged. No hosted request,
credential read, push, or publication was performed.

## Diagnosis and fixes

| Finding | Diagnosis and change | Regression evidence |
| --- | --- | --- |
| MUST 1 / SHOULD 2 | Explicit model limits replaced inherited policy. Intersect every dimension first; add unfiltered `ModelEntry::row_limit`, probe and uncertainty contracts. Low-level replacement semantics stay unchanged. | SQLite wider/tighter caps through pool, session, transaction and borrowed executor; core exact multidimensional intersection; transaction rustdoc example. |
| MUST 2 | SQLite `LIKE` treated underscore as a wildcard. Match the literal reserved prefix with `LOWER(SUBSTR(...))`. | Two leases on one worker do not share `sqliteCache`. |
| MUST 3 | Dropped cleanup guards decremented without recording interruption; a timed waiter owned admission. Completion guards fail closed and actual driver cleanup retains the permit. | Cross-runtime shutdown returns false; cancelled waiters and timed-out session joiners cannot release live-task capacity. |
| MUST 4 | Both the model adapter and blanket borrowed-executor adapter lost query overrides. Forward helpers through borrowed and pool adapters; dispatch rendered writes through `BuiltQuery: Query`. | Custom helper overrides, one validation render, dispatch count and hook order; first/find/exists override coverage. |
| MUST 5 | Direct Turso binary entry lacked manual context and durable one-use authority. Enforce context, approval, launcher journal/lock binding and an atomic persistent claims-table insert before fixture mutation. | Offline context refusals, exact journal ownership, real local SQLite duplicate-run and cleanup-replay refusal. |
| MUST 6 / SHOULD 1 | Lost D1 responses did not establish Worker termination. Unknown completion skips competing SQL cleanup; Worker removal and DB reconciliation have separate outcomes. Journals use private temporary files and atomic rename; redacted intent precedes mutation. | Production cleanup orchestration with injected effects proves unknown requests only remove the Worker, retain the primary cause and quarantine DB cleanup. Atomic replacement survives an interrupted temporary write. |
| MUST 7 | Headers were retained before charging bytes; string conversion only checked UTF-16 length. Bound conversion scratch and charge exact UTF-8 bytes before retention, including empty pages. | Unit bounds and real isolated D1 reads cover header-only overflow, exact multibyte boundaries and cumulative rows. |
| Security P2-1 | The MSSQL token guard omitted administrative statement starters. Reject the six reviewed words; permit enable/disable only at the leading ALTER TABLE action. | DDL and read-fetch refusal tests, valid trigger/constraint actions, retained referential actions. |
| Security low notes | Named binds lacked a leading boundary, and standalone tests required TMPDIR. Add boundary validation while preserving adjacent PostgreSQL operators, and add `os.tmpdir()` fallback. Also bind model assignment ownership to schema-qualified typed columns. | Bind parser tests, both TMPDIR modes, manual and derived schema ownership tests. |
| SHOULD 3 | Public preview/status contracts omitted live defaults, inspected absence and locked revalidation. Put them on the symbols with an executable inspection/status/dry-run example. | Core and migration rustdoc/doctests. |
| SHOULD 4 | READMEs duplicated reference material and assumed fixtures. Add a complete SQLite example, preserve aggregate values with `scalar()`, and move compatibility reference into guides. | Short READMEs link query/schema guides; crate examples and doctests pass. |
| SHOULD 5 | Live launchers proved only aggregate success, and hosted Worker offline contracts were absent from CI. Require exact named successes; exercise savepoint helpers and authenticated shared models; add a VaelJS network-none Worker lane. | Seven live provider tests, five live migration tests, four actual hosted Worker offline tests. |
| SHOULD 6 | Hosted D1 relied on ambient Node. Pin setup-node and Node 22.17.1 before preparation or credentials, matching CI. | Both-runtime workflow policy and action-pin checks. |

The model-limit and runtime-shutdown tests were observed failing before their
fixes. Verification also caught and corrected a doctest signature, the D1
offline launch directory, and an incorrect emulator counter assertion.
Pinned VaelJS lacks `process.getuid` and `Stats.uid`; shared Linux `id`/`stat`
helpers preserve ownership validation instead of removing it. The action-pin
checker now uses `node:fs`, which works on alpha.13 and alpha.15.

## Verification

All commands below exited zero after fixes. Cargo commands used
`CARGO_BUILD_JOBS=2` and the operator-provided project `TMPDIR`.
Detached builds used `CARGO_TARGET_DIR="$PWD/target"`.
The explicit unset-TMPDIR test verifies the requested standalone fallback.

| Exact command | Outcome |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --workspace --all-targets --no-deps -- -D warnings` | Passed |
| `cargo clippy -p neotales-dbapi --all-features --all-targets --no-deps -- -D warnings` | Passed |
| `cargo clippy -p neotales-dbapi-libsql --features cloud-vetting --all-targets --no-deps -- -D warnings` | Passed |
| `cargo test -p neotales-dbapi --all-features --all-targets` | 315 passed |
| `cargo test -p neotales-dbapi --all-features --doc` | 25 passed |
| `cargo test -p neotales-dbapi-sqlite` | 159 passed |
| `cargo test -p neotales-dbapi-mssql --lib` | 31 passed |
| `cargo test -p neotales-dbapi-d1` | 35 passed |
| `cargo test -p neotales-dbapi-libsql --all-targets` | 18 passed; seven local live tests ignored here and executed separately below |
| `cargo test -p neotales-dbapi-libsql --features cloud-vetting --test turso_cloud` | Eight offline tests passed; hosted smoke deliberately ignored |
| `cargo test -p neotales-libsql --all-targets` | 24 passed |
| `cargo test -p neotales-migration --all-targets` | 32 passed |
| `dbapi-libsql/tests/live.sh` | Seven exact named successes against live Docker sqld, including TLS/JWT and helper-driven savepoints |
| `migration-libsql/tests/live.sh` | Five exact named successes against live Docker sqld |
| `CARGO_TARGET_DIR="$PWD/target" D1_ISOLATION_MODE=docker dbapi-d1/emulator/run.sh` | Both real binding markers and both negative controls passed; network none |
| `CARGO_TARGET_DIR="$PWD/target" vjs eng/d1-hosted-offline.vts` | Four hosted Worker offline tests passed under the pinned Node image, network none; alpha.13 and alpha.15 |
| `vjs test eng/live-cloud.test.vts` | 18 passed on alpha.13 and alpha.15 |
| `env -u TMPDIR vjs test eng/live-cloud.test.vts` | 18 passed on alpha.13 and alpha.15 |
| `vjs test eng/package-preflight.test.vts` | 20 passed on alpha.13 and alpha.15 |
| `vjs .github/scripts/check-action-pins.vts` | Seven files, 30 third-party full-SHA pins, zero problems on alpha.13 and alpha.15 |
| `cargo check --target wasm32-unknown-unknown -p neotales-dbapi --no-default-features` | Passed |
| `cargo check --target wasm32-unknown-unknown -p neotales-dbapi --no-default-features --features model` | Passed |
| `cargo check --target wasm32-unknown-unknown -p neotales-dbapi --no-default-features --features model-macros` | Passed |
| `cargo check --target wasm32-unknown-unknown -p neotales-dbapi-d1` | Passed |
| `CARGO_TARGET_DIR="$PWD/target" cargo check --target wasm32-unknown-unknown --manifest-path dbapi-d1/hosted-vetting/Cargo.toml` | Passed |
| `RUSTDOCFLAGS="-D warnings" cargo doc -p neotales-dbapi --all-features --no-deps` | Passed |
| `RUSTDOCFLAGS="-D warnings" cargo doc -p neotales-migration --no-deps` | Passed |
| `eng/test-doctests.sh all` | 86 passed across 24 package suites |
| `cargo tree -p neotales-libsql --edges normal --prefix none` | No aws-lc dependency |
| `git diff --check` | Passed |

The alpha.13 release archive matched the workflow SHA-256; its temporary
directories were removed after execution. Hosted Actions Environment protection,
vendor billing and real cloud deployment remain unverified and must not be
inferred from these offline and local-server results.

## Changed files

```text
.github/scripts/check-action-pins.vts
.github/workflows/ci.yml
.github/workflows/live-cloud-vetting.yml
Cargo.lock
dbapi-d1/emulator/worker/src/lib.rs
dbapi-d1/hosted-vetting/src/lib.rs
dbapi-d1/src/codec.rs
dbapi-libsql/Cargo.toml
dbapi-libsql/src/lib.rs
dbapi-libsql/tests/live.sh
dbapi-libsql/tests/model_live.rs
dbapi-libsql/tests/sqld_secure.rs
dbapi-libsql/tests/turso_cloud.rs
dbapi-macros/src/table.rs
dbapi-mssql/src/lib.rs
dbapi-mssql/src/security_tests.rs
dbapi-sqlite/src/pool.rs
dbapi-sqlite/tests/model_sqlite.rs
dbapi-sqlite/tests/provider_reliability.rs
dbapi/README.md
dbapi/src/bind.rs
dbapi/src/lib.rs
dbapi/src/model/entry.rs
dbapi/src/model/query.rs
dbapi/src/model/write.rs
dbapi/src/query/render.rs
dbapi/src/query/typed.rs
dbapi/src/schema/mod.rs
dbapi/src/transaction_error.rs
dbapi/tests/model.rs
dbapi/tests/model_macros.rs
docs/live-cloud-testing.md
docs/query-builder.md
docs/review-remediation.md
docs/schema-builder.md
eng/d1-hosted-offline.vts
eng/lib/live-cloud-files.vts
eng/lib/live-cloud.vts
eng/live-cloud.test.vts
eng/live-cloud.vts
libsql/src/cleanup.rs
migration-libsql/tests/live.sh
migration/README.md
migration/src/lib.rs
```

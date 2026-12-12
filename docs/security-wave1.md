# Wave 1 security hardening

## Diagnosis and scope

The audit found validation gaps at SQL execution and literal-DDL boundaries, secret-bearing
debug/storage types, blocking certificate opens, and pre-allocation checks in the D1 JS codec.
These were local boundary defects, not reasons to loosen the existing SQL or TLS policies.
All package versions remain `0.0.0-alpha.5`; no unsafe code or new native dependency enters
the portable core or D1 provider.

| Item | Fix and regression coverage |
| --- | --- |
| 1 | MSSQL DDL denies DML/DCL/admin words; only complete `ON DELETE`/`ON UPDATE` actions bypass the keyword guard. Tests include all four audited statements and all four referential actions. |
| 2 | Both MSSQL fetch entry points require one statement; read fetches reject write/admin verbs, and `INSERT ... OUTPUT` uses the restricted insert grammar. Trusted batches validate every statement start. Tests cover trailing statements, implicit procedure calls, and valid migration batches. |
| 3 | MSSQL bare CR terminates portable line comments. Tests expose placeholders, semicolons, quotes, parentheses, and native markers after CR. |
| 4 | Literal-mode raw expressions use the normal fragment compiler. CHECK, DEFAULT, generated column, partial-index, and view tests reject malformed fragments and verify newline normalization of trailing comments. |
| 5 | MSSQL plaintext-loopback validation accepts numeric loopback addresses only, not `localhost`. Both helper and full configuration tests cover the policy. |
| 6 | PostgreSQL config passwords use `Zeroizing<Vec<u8>>`; Debug redacts connection identity. Fork unit tests are enabled. Every pool checkout verifies standard-conforming strings; a disposable PostgreSQL test accepts `on` and rejects `off`. |
| 7 | Model-generated Debug masks every hidden field, preserves other derives, and uses hygienic core paths. Tests cover multiple secrets, ordinary models, qualified derives, and a shadowed prelude. |
| 8 | PostgreSQL collations are validated at create and change sites; raw schema SQL rejects NUL; ClickHouse engine/partition fragments reject malformed syntax and comments. Quoted replicated-engine paths and replica macros remain accepted. |
| 9 | ClickHouse fetches allow only read starters and reject SETTINGS. Unit/live tests verify rejection before dispatch and continued session/table integrity. Production, fork, and TLS test fixtures now explicitly use ring. |
| 10 | Both CA readers open nonblocking on Unix before checking regular-file metadata. FIFO regressions require rejection without a writer. |
| 11 | libSQL config rejects control bytes before connection. Header construction is fallible; stored remote/auth/baton strings are zeroizing; internal connection, stream, cookie, and cursor Debug output redacts secrets. Tests exercise malformed headers and redaction. |
| 12 | D1 validates row width before capacity allocation, bounds BLOB capacity, and debits a shared remaining row-byte budget. Native boundary tests and real wasm/JS tests cover sparse arrays, huge lengths, and typed-array budgets. Numeric range errors retain their prior Unsupported classification. |
| 13 | MySQL SHA-1 schedules/state and MGF digests are wiped; RSA big-integer limbs wipe on drop, including intermediate products/remainders. Existing SHA-1 vectors, scramble tests, and RSA OAEP round trips remain regression coverage. |

## Compatibility and remaining boundaries

- SQL validators remain conservative policy guards, not complete SQL grammars or an untrusted-SQL
  sandbox. Trusted scripts remain trusted.
- `#[model]` must precede derives, as already documented. Rust consumes an earlier derive before
  calling the attribute macro. An additional regression exposed disclosure in that unsupported
  order; hidden-field models now reject independently implemented/earlier-derived Debug rather
  than silently retaining it. A compile-fail contract covers this; correctly ordered derives
  receive the redacted implementation.
- The owned libSQL fork's `HttpSend` authentication argument now carries
  `Arc<Zeroizing<String>>`; custom transport implementations must adapt. `HttpSender::new`
  returns a fallible result.
- Zeroization covers owned secret storage, not compiler-created copies or allocations owned by
  external HTTP/protocol libraries. Tiberius's external password copy remains outside this change.
- ClickHouse's normal dependency graph uses ring without aws-lc. Other workspace providers can
  still enable aws-lc through their own dependencies; no unrelated dependency tree was changed.
- Restoring the original CR-comment and literal-raw behavior made the new regressions fail;
  restoring the fixes made the full core suite pass. The misordered model Debug regression was
  also reproduced, then checked to fail compilation for the intended guard.

## Verification commands

All commands below use `CARGO_BUILD_JOBS=2` and repository-local Cargo targets.
Every required command below passed with exit status 0. Items **1–13: PASS**.
The explicit ClickHouse live lane passed all three tests, its schema lane passed its one
test, and the PostgreSQL live lane passed both tests. D1's real wasm/JS lane passed all three
representation tests, including the new oversized sparse-array checks.

```sh
export CARGO_BUILD_JOBS=2
cargo fmt --all -- --check
cargo clippy -p neotales-dbapi -p neotales-dbapi-macros -p neotales-dbapi-tls -p neotales-dbapi-mssql -p neotales-dbapi-postgres -p neotales-dbapi-clickhouse -p neotales-dbapi-libsql -p neotales-dbapi-d1 -p neotales-libsql -p neotales-tokio-postgres -p neotales-mysql-wire --all-targets --no-deps -- -D warnings
cargo clippy -p neotales-dbapi --all-features --all-targets --no-deps -- -D warnings
cargo test -p neotales-dbapi --all-features --all-targets
cargo test -p neotales-dbapi-macros
cargo test -p neotales-dbapi-tls
cargo test -p neotales-dbapi-mssql --lib
cargo test -p neotales-dbapi-postgres --lib
cargo test -p neotales-tokio-postgres --lib
cargo test -p neotales-dbapi-clickhouse --lib
cargo test -p neotales-dbapi-libsql --lib
cargo test -p neotales-libsql --lib
cargo test -p neotales-dbapi-d1
cargo test -p neotales-mysql-wire
cargo check --target wasm32-unknown-unknown -p neotales-dbapi --features model-macros -p neotales-dbapi-d1
vjs test eng/package-preflight.test.vts
eng/check-no-sqlx.sh
```

Additional regression lanes:

```sh
cargo test -p neotales-dbapi --all-features --doc
cargo test -p neotales-klickhouse --lib
cargo test -p neotales-dbapi-clickhouse --all-targets
cargo test -p neotales-dbapi-clickhouse --test live -- --ignored --test-threads=1
cargo test -p neotales-dbapi-clickhouse --test schema_live -- --ignored --test-threads=1
cargo test -p neotales-dbapi-postgres --test sql_page_source_live -- --ignored --test-threads=1
PATH="$PWD/target/wasm-tools-install/bin:$PATH" eng/test-dbapi-d1.sh
cargo clippy --target wasm32-unknown-unknown -p neotales-dbapi --features model-macros -p neotales-dbapi-d1 --all-targets --no-deps -- -D warnings
```

The wasm lane uses a repository-local installation of `wasm-bindgen-cli 0.2.130`, matching
the locked wasm-bindgen version. The Docker lanes use the existing digest-pinned disposable
fixtures. ClickHouse timeout/late-error tests no longer override SETTINGS: they exercise the
provider's fixed block size instead.
The supplemental wasm Clippy lane exposed three existing message-less `must_use`
attributes on boxed D1 futures. Explicit dispatch/outcome-safety messages retain those
annotations without the redundant-attribute warning.
All additional lanes passed, including all 146 klickhouse unit tests.

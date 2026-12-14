# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.1] - 2026-12-14

### Fixed

- Allow `ABORT` in SQLite-family (`Sqlite`, `LibSql`, `D1`) `trusted_sql::preflight`
  so `RAISE(ABORT, ...)` triggers and `ON CONFLICT ABORT` DDL clauses pass
  validation, while keeping `ABORT` rejected on non-SQLite dialects and
  keeping `COMMIT`, `ROLLBACK`, and `SAVEPOINT` blocked across all dialects.

## [0.1.0] - 2026-12-14

This release graduates all 24 workspace crates from `0.0.0-alpha.5` to the
0.1 compatibility line, with intentional breaking changes described below.

### Added

- Exact dialect selection with `DialectSwitch<T>`, `DialectSql`/`DialectBranch`,
  `MigrationDriver`, `SchemaMigration::for_dialect`/`with_down_for_dialect`,
  `Migration::from_schema_for_dialect`, shared `sql_server_batches`, and
  `preflight_trusted_script` across Send/local traits and providers.
- Portable named CHECK constraints (`add_check`, `replace_check`, `drop_check`),
  opaque `ViewBody` with `CreateView`/`DropView`, and typed
  `DropTrigger`/`DropFunction`/`PgArgType`.
- Explicit-executor models and attribute macros, guarded queries, owned advisory
  locks, scoped model entry, and validated migration previews.
- Live compiled driver-aware migration proofs for SQLite, libSQL (`sqld`),
  PostgreSQL, MySQL, MariaDB, and MSSQL; frozen alpha compatibility fixtures;
  and a Tier 2 hosted D1 and Turso Cloud vetting harness.
- Doctest coverage for all 24 crates through `eng/test-doctests.sh` and the
  detached `eng/readme-doctests` consumer.

### Changed

- Upgraded external `neotales-retry` and `neotales-resilience` requirements to
  caret `0.1.0`, including `Delay::decorrelated_jitter`.
- Sealed expandable public structs and enums across all 24 crates with
  `#[non_exhaustive]` and fluent constructors/builders. External record literals
  and exhaustive matches must migrate.
- Aligned all 24 manifests to edition 2024, MSRV 1.100,
  `authors = ["x0craft"]`, and valid crates.io metadata; the libSQL fork now
  also uses edition 2024.
- Upgraded CI/release scripts to VaelJS `v0.0.0-alpha.15`, with YAML 1.2 AST
  parsing, Actions context/schema validation, strict SemVer sparse-index
  provenance verification, and a unified 24-crate publish plan.
- Removed implicit fetch replay from `dbapi-resilience` presets.
- `Blueprint::add_check` and `Blueprint::replace_check` now return `()`.
- Boxed `Step::Trusted`, hoisted `ViewFragment` scanning, and borrowed the
  named-bind map (92% fewer allocations for 64 distinct named parameters).
  The direct `SqliteSession`/`SqliteTransaction`/`SqlitePoolProvider`
  `fetch_all_async` vector path saves 2,017 allocations and approximately
  300 KB at 1,000 rows.

### Security

- Hardened `trusted_sql` dialect lexers: SQLite/libSQL/D1 LF-only `--` comments,
  UTF-8 BOM trivia, `EXPLAIN [QUERY PLAN]` directives, and quoted
  `load_extension(...)`; PostgreSQL `ABORT`/`PREPARE`/`DEALLOCATE`, `$` and
  non-ASCII identifiers, and non-digit dollar tags; MySQL/MariaDB `#`, `-- `,
  `/*!` rejection, and `ServerDependent` escapes; ClickHouse `//` and nested
  block comments.
- Made unknown `#[non_exhaustive]` variants fail closed and redacted schema
  and migration payloads in `Debug`.
- Owned SQLite FK-off rebuild restoration and session quarantine, preserving
  `CommitOutcomeUnknown`; fenced whole-transaction rollback uncertainty in
  `dbapi-resilience`.
- Rejected MSSQL `RawSql` and PostgreSQL mixed online-index plans fail closed.
- Applied `#![forbid(unsafe_code)]` to `neotales-tokio-postgres` and
  `#![deny(unsafe_code)]` with audited item scopes to `neotales-libsql` and
  `neotales-klickhouse`.
- Removed deprecated `neotales-tokio-postgres/with-eui48-0_4`, eliminating
  `RUSTSEC-2022-0004` and `RUSTSEC-2025-0025` across all five lockfiles.

### Fixed

- Made `SchemaOp::reverse` ownership-safe: guarded creates/alters and anonymous
  primary-key drops no longer receive guessed inverses. PostgreSQL table rename
  no longer incidentally renames a conventional `_pkey` index.
- Preserved interrupted execute/fetch/commit outcomes in `dbapi-resilience`.
- Isolated MSSQL schema/view batches and supported covering/spatial indexes in
  `check_create_ddl`.
- Added zero-dispatch preflight before `BEGIN` in `migration-libsql`.
- Supported modern Turso AWS-region hostnames and D1 `workers.dev` readiness
  checks.

### Migration

- Follow the [0.1 migration guide](https://github.com/neotales/rs-db/blob/dev/docs/migration-0.1.md).
  Preserve historical alpha migration SQL bytes, down-script presence, and
  checksums with the documented `Migration::new` recipe; append new versions
  rather than regenerating applied definitions.
- Add conservative wildcard match arms for `#[non_exhaustive]` enums and use
  constructors/builders instead of external record literals.
- Explicitly opt in to fetch replay with `ReplaySafety::ExplicitlyReplaySafe`
  or `retry_fetches_by_default(true)` only where replay is safe.
- Update callers relying on the former return values of
  `Blueprint::add_check`/`replace_check`.
- Third-party Send/local `Session` and `Transaction` implementations must
  implement effect-free `preflight_trusted_script` and, where supporting
  FK-off rebuilds, the documented session-invalidation hooks.

[0.1.1]: https://github.com/neotales/rs-db/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/neotales/rs-db/compare/v0.0.0-alpha.5...v0.1.0

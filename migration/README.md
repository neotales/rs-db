# neotales-migration

Driver-free Rust migration planning with checksum verification, rollback preflighting, and baseline flattening.

By [x0craft](https://github.com/x0craft).

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

<!-- badges: crates.io, docs.rs, CI. Add once the crate name and first version exist. -->

## Install 📦

```sh
cargo add neotales-migration neotales-migration-sqlite
```

## What you can do 🔧

**Compile blueprint migrations without a connection.** The planner validates the
ordered definitions before returning SQL.

```rust
use neotales_migration::Dialect;
use neotales_migration::schema::SchemaMigrations;

let suite = SchemaMigrations::new()
    .migration(1, "create_accounts", |b| {
        b.create("accounts", |t| {
            t.id();
            t.string("email").unique();
        })
    });
let definitions = suite.compile(Dialect::PostgreSql)?;
// None means inspection succeeded and found no ledger.
let status = definitions.status(None, "app-v1")?;
assert_eq!(status.pending()[0].version(), 1);
assert_eq!(status.dry_run_up()?.len(), 1);
# Ok::<(), neotales_migration::Error>(())
```

**Validate history before upgrades or rollbacks.** `Migrations::status` checks
checksums and the binding fingerprint. Backends revalidate under their lock
before execution; a dry run is only a snapshot. `FlattenManifest` replaces an
exact legacy prefix with a checksum-pinned baseline.

**Run seeders explicitly.** `Seeders` borrows an `Executor`, runs serially, and
stops at the first error. Supply a transaction for atomicity and make repeated
calls idempotent yourself.

See the [schema and migration guide](../docs/schema-builder.md) for compilation
options, existing-ledger compatibility, and baseline examples, and the
[query guide](../docs/query-builder.md) for executors and transactions.

## Licence 📜

[MIT](LICENSE.md)

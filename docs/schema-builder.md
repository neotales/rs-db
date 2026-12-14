# Schema Builder & Rust Migrations Guide (`neotales_dbapi::schema`)

`neotales-dbapi` provides a dialect-aware, fail-closed DDL & schema builder modeled on Laravel's
Schema/Blueprint API, alongside live schema introspection, supported SQLite table rebuilds, and
driver-free `SchemaPlan` rendering across all 8 dialects:
`Postgres`, `MySql`, `MariaDb`, `Sqlite`, `LibSql`, `D1`, `Mssql`, and `ClickHouse`.

Seven migration backends execute migrations; there is no D1 migration backend.
D1 supports offline compilation and explicit uncertain writes, not live DBAPI
table rebuilds, foreign-key control or schema introspection.

Import everything with:

```rust
use neotales_dbapi::schema::prelude::*;
```

Run the live SQLite walkthrough or driver-free migration example:

```sh
cargo run -p neotales-dbapi-sqlite --example schema_builder
cargo run -p neotales-migration --example schema_migrations
```

---

## Part 1 — Direct Execution via `.schema()`

Call `.schema()` directly on any `Pool`, `Session`, or `Transaction`:

```rust,no_run
use neotales_dbapi::{DbError, Pool, PoolQueryExt};
use neotales_dbapi::schema::prelude::*;

async fn migrate(pool: &dyn Pool) -> Result<(), DbError> {
    pool.schema()
        .create_if_not_exists("authors", |t| {
            t.id();
            t.uuid("external_id").unique();
            t.string("email").unique();
            t.timestamps_tz();
        })
        .await?;

    pool.schema()
        .create("posts", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("title").length(160);
            t.text("body").nullable();
            t.integer("votes").default(0).check("posts_votes_nonneg", col("votes").ge(0));
            t.timestamps_tz();
            t.soft_deletes_tz();
            t.index(["author_id", "created_at"]);
        })
        .await
}
```

Other table-level and namespace helpers on `.schema()`:
- `create(table, define)` / `create_if_not_exists(table, define)`
- `alter(table, define)`
- `drop(table)` / `drop_if_exists(table)` / `drop_cascade(table)`
- `rename(from, to)`
- `truncate(table)` / `truncate_restart_identity(table)`
- `create_index(table, columns)` / `drop_index(table, index)` / `rename_index(table, from, to)`
- `create_view(view, select_ast)` / `drop_view(view)` / `drop_view_if_exists(view)`
- `create_schema(name)` / `create_schema_if_not_exists(name)` / `drop_schema(name)` / `drop_schema_if_exists(name)`
- `ensure_extension(name)` / `ensure_vector_extension()` (PostgreSQL)
- `without_foreign_key_constraints(async |tx| { ... })` — disables/defers FK enforcement inside a transaction and validates integrity on commit.

---

## Part 2 — Blueprint Columns, Indexes, Foreign Keys, and Options

### Common Column Constructors

| Blueprint method | Description |
| --- | --- |
| `id()` / `big_increments(col)` / `increments(col)` / `small_increments(col)` | Auto-increment primary key (`BIGINT`/`BIGSERIAL`/`INTEGER PRIMARY KEY AUTOINCREMENT`/`IDENTITY`) |
| `foreign_id(col)` / `foreign_uuid(col)` / `foreign_ulid(col)` | Typed foreign key column paired with `.constrained()` / `.constrained_on(table)` |
| `string(col)` / `char(col)` / `text(col)` / `tiny_text` / `medium_text` / `long_text` | Fixed and variable character/text types (`string` defaults to 255) |
| `integer` / `tiny_integer` / `small_integer` / `medium_integer` / `big_integer` / `unsigned_*` | Signed & unsigned integers |
| `float(col)` / `double(col)` / `decimal(col, total, places)` | Floating-point and exact decimals |
| `boolean(col)` / `enumeration(col, values)` / `set(col, values)` | Booleans and enum/set types (`CHECK` fallback on PG/SQLite/MSSQL) |
| `json(col)` / `jsonb(col)` / `binary(col)` / `uuid(col)` / `ulid(col)` | Structured, binary, UUID, and ULID columns |
| `ip_address(col)` / `mac_address(col)` / `geometry(col)` / `geography(col)` / `vector(col, dim)` | Networking, spatial, and vector (`pgvector` / MariaDB / ClickHouse) columns |
| `date` / `date_time` / `date_time_tz` / `time` / `time_tz` / `timestamp` / `timestamp_tz` / `year` | Temporal columns (`timestamps()`, `timestamps_tz()`, `soft_deletes()`, `soft_deletes_tz()`) |
| `morphs(name)` / `nullable_morphs` / `uuid_morphs` / `ulid_morphs` / `remember_token()` | Polymorphic relation & auth helpers |
| `custom_type(col, default_sql)` / `.dialect_type(dialect, sql)` | Raw SQL type with per-dialect overrides |

### Column Modifiers

- Nullability & Defaults: `.nullable()`, `.default(val)` (accepts `Value` or query `Expr`), `.use_current()`, `.use_current_on_update()`
- Generated columns: `.stored_as(expr)` / `.virtual_as(expr)` / `.generated_as(sql_identity_expr)`
- Alter & Positioning: `.change()`, `.using(expr)` (PostgreSQL `USING`), `.after(col)`, `.first()`, `.invisible()` (MySQL/MariaDB), `.starting_value(n)`
- Metadata & Inline Constraints: `.primary()`, `.unique()`, `.index()`, `.full_text()`, `.spatial_index()`, `.check(name, expr)`, `.comment(text)`, `.charset(cs)`, `.collation(col)`
- Foreign Keys: `.constrained()`, `.constrained_on("users")`, `.on_delete(...)`, `.on_update(...)`, `.cascade_on_delete()`, `.null_on_delete()`, `.restrict_on_delete()`, `.cascade_on_update()`, `.deferrable()`, `.initially_deferred()`

### Table Options

Inside `Blueprint` closures:
- MySQL / MariaDB: `t.engine("InnoDB")`, `t.charset("utf8mb4")`, `t.collation("utf8mb4_unicode_ci")`, `t.comment("...")`
- SQLite / libSQL / D1: `t.strict()`, `t.without_rowid()`
- ClickHouse: `t.clickhouse_engine("ReplacingMergeTree()")`, `t.clickhouse_order_by(["tenant_id", "id"])`, `t.clickhouse_partition_by("toYYYYMM(created_at)")`
- General: `t.temporary()`, `t.if_not_exists()`

---

## Part 3 — SQLite Automatic Table Rebuilds

Because SQLite / libSQL cannot execute `ALTER COLUMN`, `ADD PRIMARY KEY`, `DROP CONSTRAINT`,
or dropping a column covered by an index/foreign key/check in place, `pool.schema().alter(...)`
automatically plans and runs a transactional rebuild inside `sqlite.rs`:

1. Inspects `sqlite_master` and `pragma_table_xinfo` (preserving rows and skipping generated columns).
2. Refuses destructive rebuilds if another table references a dropped column with active cascades unless explicitly handled.
3. Rewrites the `CREATE TABLE` DDL into a temporary table, copies surviving rows, preserves `sqlite_sequence` autoincrement high-water marks, swaps tables, and recreates supported non-dropped dependent indexes.
4. Drops covering secondary/unique indexes cleanly when a column is dropped with `drop_column`.

*Note:* Static `alter.to_sql(Dialect::Sqlite)` fails closed with `ErrorKind::Unsupported` for alterations requiring live `sqlite_master` inspection; execute those via `.schema().alter(...)` or `SchemaPlan::execute_on_*`. Rebuilds refuse tables with trigger programs; they do not promise trigger preservation or replay. A live rebuild is not a static-migration substitute.

### Index prefixes, partial fallbacks and checks

`IndexColumn::new("email").prefix(191)` requests a MySQL/MariaDB index prefix.
Other dialects reject unsupported prefixes rather than silently dropping them.
The default `PartialIndexFallback::Error` rejects unsupported partial indexes.
Explicit `PartialIndexFallback::DropPredicateNonUnique` allows MySQL/MariaDB to
emit a full non-unique lookup index, preserving its name, ordering and prefixes.
It does not enforce the original partial uniqueness; enforce that in the write
transaction.

`schema::check` constructs dialect-aware checks with `byte_len`,
`nullable_byte_len`, `hex`, `zero_bytes` and `pattern`. Choose `check::Storage`
and `check::Length` explicitly. MSSQL text lengths count UTF-16 units.

`SchemaCompileOptions::default_schema(dialect, ident)` adds a default qualifier;
explicit qualifiers win. `mssql_restrict_as_no_action()` opts into MSSQL foreign
key RESTRICT mapping. Pass options to `SchemaPlan::to_sql_with_options` or
`to_script_with_options`, or compile migrations with the same options.
The live builder uses default options: do not preview qualified SQL then execute
an unqualified live plan.

### Selectors, native branches, and standalone DDL

Use the shared `SchemaDialect` name in migration-facing code (`pub use
neotales_dbapi::Dialect as SchemaDialect`). `DialectSwitch<T>` selects an owned
value by exact provider, then family, then an explicitly configured default.
`None` never chooses a default; an unconfigured target is unsupported, and
duplicate configuration is invalid. `DialectSql` is the schema-plan wrapper for
trusted native submissions, scripts, or MSSQL batches; it preflights the
selected sequence before dispatch, but cannot guarantee server-side atomicity.
`.default(...)` sets the explicit fallback slot on either selector; use `new()`
to construct an empty selector. Native SQL has no inferred down plan. A missing
branch is `Unsupported`, while `noop_for(target)` explicitly previews as `Skipped`.

```rust
use neotales_migration::SchemaDialect;
use neotales_dbapi::schema::prelude::*;

let target = SchemaDialect::Postgres;
let native = DialectSql::new()
    .sqlite_family("CREATE TABLE tags (id INTEGER PRIMARY KEY)")
    .postgres("CREATE TABLE tags (id BIGINT PRIMARY KEY)");
let plan = SchemaBuilder::new().dialect_sql(native).build();
let preview = plan.preview(target, &SchemaCompileOptions::default())?;
assert_eq!(preview.operations.len(), 1);
let sql = plan.to_sql(target)?;
assert!(sql[0].contains("BIGINT"));
# Ok::<(), neotales_dbapi::DbError>(())
```

For a complete eight-target `DialectSwitch` example, see the
[graduation notes](migration-0.1.md#select-all-eight-exact-targets).
`DialectBranch::statements([...])` preserves ordered submissions.
`DialectBranch::script(...)` is opaque native SQL, with `GO` framing on MSSQL;
`DialectBranch::batches([...])` is MSSQL-only. Bodies are never split at semicolons.

Standalone typed builders are available when the operation is not part of a
table blueprint:

```rust
use neotales_migration::SchemaDialect;
use neotales_dbapi::query::Select;
use neotales_dbapi::schema::prelude::*;

let pg = SchemaDialect::Postgres;
let query = Select::new().from("items").select(["quantity"]);
let create = CreateView::new("item_quantities", query).columns(["quantity"]);
assert!(!create.to_sql(pg)?.is_empty());
assert!(!DropView::new("item_quantities").if_exists().to_sql(pg)?.is_empty());
assert!(!DropTrigger::new("audit").on("orders").to_sql(pg)?.is_empty());
assert!(!DropFunction::new("app.audit")
    .signature([PgArgType::named("pg_catalog.int4")]).to_sql(pg)?.is_empty());

let checks = SchemaBuilder::new()
    .create("items", |t| {
        t.integer("quantity");
        t.add_check("positive", col("quantity").gt(0));
    })
    .table("items", |t| t.replace_check("positive", col("quantity").ge(0)))
    .build();
assert!(!checks.to_sql(pg)?.is_empty());
# Ok::<(), neotales_dbapi::DbError>(())
```

These examples render only; live view creation requires the referenced table,
and live drops require the named objects. PostgreSQL trigger drops require
`.on(table)`; other targets refuse that qualifier. PostgreSQL function drops require
an explicit signature, or `.no_args()` for zero arguments. Use canonical catalog
types such as `pg_catalog.int4`, not quoted SQL aliases such as `integer`.
`AlterTable::add_check` and
`AlterTable::replace_check` return standalone builders; the corresponding
`Blueprint::add_check` and `Blueprint::replace_check` mutate the blueprint and
return unit.

---

## Part 4 — Live Introspection

Every non-destructive schema query returns strongly-typed structs:

- `pool.schema().tables().await?` -> `Vec<TableInfo>`
- `pool.schema().has_table("posts").await?` -> `bool`
- `pool.schema().columns("posts").await?` -> `Vec<ColumnInfo>`
- `pool.schema().has_column("posts", "title").await?` / `has_columns("posts", ["id", "title"])` -> `bool`
- `pool.schema().indexes("posts").await?` -> `Vec<IndexInfo>`
- `pool.schema().has_index("posts", "posts_author_id_index").await?` / `has_unique("authors", ["email"])` -> `bool`
- `pool.schema().foreign_keys("posts").await?` -> `Vec<ForeignKeyInfo>`
- `pool.schema().views(None).await?` / `has_view("post_summaries").await?` -> `Vec<ViewInfo>` / `bool`
- `pool.schema().types().await?` -> `Vec<UserTypeInfo>` (PostgreSQL)

---

## Part 5 — Driver-Free `SchemaBuilder` & `neotales-migration` Integration

Build plans without a database connection via `SchemaBuilder` -> `SchemaPlan`:
- Laravel-style builder methods match live `pool.schema()` directly: `.create(table, |t| ...)`, `.table(table, |t| ...)`, `.drop_if_exists(table)`, `.create_index(table, cols)`, `.drop_index(table, index_or_cols)`, `.create_view(name, select)`, `.drop_view_if_exists(name)`, `.create_schema(name)`, `.ensure_vector_extension()`, and `.op(...)` for custom flags (such as `CreateIndex::new("users", ["email"]).online()`).
- Render individual SQL strings: `plan.to_sql(Dialect::Postgres)`
- Render semicolon-separated scripts: `plan.to_script(Dialect::Postgres)`
- Automatically synthesize reversible rollback plans: `plan.to_down_plan()` / `plan.to_migration_scripts(dialect)`

Or write portable Rust migrations directly in `neotales-migration`:

```rust
use neotales_migration::{SchemaDialect, SchemaMigration, SchemaMigrations};

fn compile_migrations() -> Result<(), neotales_migration::Error> {
    let suite = SchemaMigrations::new()
        .migration(1, "create_users", |b| {
            b.create("users", |t| {
                t.id();
                t.string("email").unique();
                t.timestamps();
            })
        })
        .push(
            SchemaMigration::new(2, "add_bio", |b| {
                b.table("users", |t| {
                    t.string("bio").nullable();
                    t.index(["bio"]);
                })
            })
            // Supply `.with_down(...)` or `.with_down_sql(...)` when SQLite `DROP COLUMN` is needed:
            .with_down_sql("DROP INDEX IF EXISTS \"users_bio_index\"; ALTER TABLE \"users\" DROP COLUMN \"bio\";"),
        );

    let pg_migrations = suite.compile(SchemaDialect::Postgres)?;
    assert_eq!(pg_migrations.as_slice().len(), 2);
    Ok(())
}

compile_migrations()?;
# Ok::<(), neotales_migration::Error>(())
```

---

## Part 6 — 8-Dialect Support Matrix & Provider Notes

| Feature | Postgres | MySQL | MariaDB | SQLite / LibSQL / D1 | MSSQL | ClickHouse |
| --- | --- | --- | --- | --- | --- | --- |
| `CreateTable` / `DropTable` / `DropTableIfExists` | Full | Full | Full | Full | Full (`object_id` guard for `IF NOT EXISTS`) | Full (`MergeTree` default) |
| `AlterTable` (add/drop/rename/modify column) | Full | Full | Full | In-place add/rename + live rebuild (not D1) | Add/drop/change column (live `sp_rename` blocked by provider gate) | Add/modify/drop/rename column |
| `RenameTable` / `RenameIndex` | Full | Full | Full | Full (`RenameIndex` live) | Compiles `sp_rename` statically; rejected live by `dbapi-mssql` `check_no_indirect` | `RenameTable` supported |
| `CreateIndex` (B-tree / Unique / Partial / Include) | Full + `CONCURRENTLY` | Index / Unique / FullText / Spatial | Index / Unique / FullText / Spatial / Vector | Index / Unique / Partial | Index / Unique / Include / Filtered / Spatial | `Unsupported` |
| `CreateView` / materialized | View + Materialized View | View (`OR REPLACE`) | View (`OR REPLACE`) | View (no `OR REPLACE`) | View (`CREATE OR ALTER`) | View; materialization unsupported |
| CHECK add/drop/replace | Supported | Supported | Supported | Live rebuild for supported table constraints; D1 live unsupported | Supported; replacement needs transaction | ALTER unsupported; create-time checks only |
| `DropView` | Materialized and cascade flags supported | Ordinary view | Ordinary view | Ordinary view | Ordinary view | Ordinary view |
| `DropTrigger` | Requires owning table | No `.on(...)` | No `.on(...)` | No `.on(...)`; D1 offline only | No `.on(...)` | Unsupported |
| `DropFunction` | Explicit input signature required | No signature/cascade | No signature/cascade | Unsupported | No signature/cascade | Global UDF only, no signature/cascade |
| Trusted native scripts | Provider preflight | Provider preflight | Provider preflight | SQLite/LibSQL: provider preflight; D1: offline render only | Preflight, isolated batches; no `sp_rename` | Generic script execution unsupported |
| `without_foreign_key_constraints` | Deferred constraints | `foreign_key_checks=0` | `foreign_key_checks=0` | Transactional `PRAGMA foreign_keys=OFF` (SQLite) or `PRAGMA defer_foreign_keys=ON` (LibSQL) + `PRAGMA foreign_key_check`; D1 unsupported | `Unsupported` | `Unsupported` |
| Introspection (`tables`, `columns`, `indexes`, `fks`, `views`) | Full + `types()` | Full | Full | SQLite/LibSQL: full; D1: unsupported | Full | `tables`, `columns`, `views` |

### Provider-Specific Behavior & Local (`!Send`) Support

- **`!Send` Local Traits (`neotales_dbapi::schema::local` / `Dialect::D1`)**:
  - `local::PoolQueryExt::schema()`, `local::SessionQueryExt::schema()`, `local::TransactionQueryExt::schema()`, and their trait-object counterparts (`dyn local::Pool`, `dyn local::Session`, `dyn local::Transaction`) return `LocalSchema`, exposing the same blueprint DSL, live SQLite table rebuilds, `without_foreign_key_constraints` (without `+ Send` bounds on the closure or return value), and schema introspection (`tables`, `columns`, `indexes`, `foreign_keys`, `views`, `types`) on single-threaded / `!Send` runtimes.
  - `SchemaPlan::execute_on_local_pool`, `SchemaPlan::execute_on_local_session`, and `SchemaPlan::execute_on_local_tx` execute static or migration plans on local targets.
  - **`neotales-dbapi-d1` (`D1Pool`)**: Sets `dialect() == Some(Dialect::D1)` so schema plans render Cloudflare D1 SQLite-compatible DDL. Live schema operations, including introspection and rebuilds, fail closed with `ErrorKind::Unsupported` because `D1Pool::acquire_async()` is disabled. Apply scripts through Wrangler; `execute_uncertain_async` is single-write, not a script runner. Trusted scripts render offline only.
- **`neotales-dbapi-clickhouse` (`Dialect::ClickHouse`)**:
  - Trait `Pool::schema().create(...)` / `Session::execute_async` DDL calls fail closed with `ErrorKind::Unsupported` (the DBAPI session contract requires row-count-safe execution), while `pool.schema()` read introspection (`tables`, `has_table`, `columns`, `has_column`, `views`, `has_view`) works through `Pool::fetch_all_async`. `ClickHouseSession::execute_no_count` can run supported rendered statements; materialized views are explicitly unsupported.
- **`neotales-dbapi-libsql` (`Dialect::LibSql`)**:
  - `libsql-server` (`sqld`) rejects `PRAGMA legacy_alter_table` as unsupported, so table rebuilds skip that toggle and run inside transactions with `PRAGMA defer_foreign_keys = on` and post-rebuild `PRAGMA foreign_key_check`.

### Migration options and existing ledgers

`SchemaMigration::compile_with_options` and `SchemaMigrations::compile_with_options`
accept `SchemaCompileOptions`. Qualifiers are opt-in. Use
`default_schema(SchemaDialect::Postgres, Ident::new("public")?)` for the PostgreSQL
runner's `SET LOCAL search_path = pg_catalog`, or `dbo` for MSSQL.
Explicit qualifiers win. `mssql_restrict_as_no_action()` is a separate opt-in mapping.

Generated MSSQL column-drop rollback SQL removes default constraints first.
This changes migration checksums. Retain deployed up/down bytes in
`Migration::new` definitions before upgrading. Apply changed options only to new
versions; never rewrite the ledger. Legacy raw rollback SQL still passes the
provider preflight gate.

`Seeder` and `Seeders` run only when explicitly invoked with an `Executor`.
They do not acquire connections or participate in planning, checksums, or startup.
Execution is serial and stops on the original error. Repeated calls repeat work:
the caller supplies idempotency and a transaction when atomicity is required.

# Query Builder Guide & Reference (`neotales_dbapi::query`)

`neotales-dbapi` includes a dialect-aware, fail-closed SQL query builder that compiles typed Rust
queries to native SQL and bind placeholders across all 8 supported dialects (`PostgreSQL`,
`SQLite`, `LibSQL`, `D1`, `MySQL`, `MariaDB`, `MSSQL`, and `ClickHouse`).

It provides **two composable styles** over the exact same AST:

1. **Direct Fluent Builders (Human-Friendly Default)** — start directly on a `pool`, `session`, or
   `tx` (`pool.from("users")`, `pool.insert_into("users")`, `pool.update("users")`,
   `pool.delete_from("users")`) and chain straight into `.await?`.
2. **Standalone AST Builders (Reusable / Dynamic Queries)** — construct `Select`, `Insert`,
   `Update`, or `Delete` values independently, inspect or render them for any `Dialect`, and execute
   them via `pool.query(&q)` / `session.query(&q)` / `tx.query(&q)`.

Both styles live under one import:

```rust
use neotales_dbapi::query::prelude::*;
```

Run the complete executable SQLite walkthrough with:

```sh
cargo run -p neotales-dbapi-sqlite --example query_builder
```

---

## Part 1 — Human Guide

### 1. Inserting Rows (Single Row & Auto-Generated IDs)

For single-row inserts, chain `.set(column, value)` just like an `UPDATE`. You never need to match
table schema column order.

**Auto-generated IDs:** simply **omit `id`** (do not pass `0` or `NULL`). Because `"id"` is absent
from the generated `INSERT INTO "users" ("name", "nick", "active") VALUES (...)`, PostgreSQL
`SERIAL`/`IDENTITY`, SQLite `INTEGER PRIMARY KEY`, and MySQL `AUTO_INCREMENT` all generate the new
ID automatically:

```rust
use neotales_dbapi::query::prelude::*;

let ada_id: i64 = pool
    .insert_into("users")
    .set("name", "Ada")
    .set("nick", "ada_l")
    .set("active", true)
    .returning("id")
    .scalar_as()
    .await?;
```

#### Optional columns: `.set(...)` vs `.set_opt(...)`

| Call | When `value` is `Some(v)` | When `value` is `None` |
| --- | --- | --- |
| `.set("nick", opt)` | Includes `"nick"` with bound value `v` | Includes `"nick"` with typed SQL `NULL` |
| `.set_opt("nick", opt)` | Includes `"nick"` with bound value `v` | **Omits `"nick"`** so the database `DEFAULT` runs |
| `.set_null("nick")` | — | Includes `"nick"` as literal SQL `NULL` |

### 2. Multi-Row Inserts & Upserts with `row!`

Use `row! { col: val, ... }` with `.row(...)` or `.rows([...])` whenever inserting multiple rows.

- Columns are named explicitly — **row key order does not matter**; subsequent rows automatically
  align to the first row's column order.
- Bare `null` emits SQL `NULL` cleanly across **all 8 dialects** (no `Option::<String>::None`
  turbofish required).
- For SQL column names that collide with Rust keywords (like `type` or `match`), quote the key:
  `"type": "admin"`.
- Any typo, missing column, or duplicate column fails closed with `InvalidArgument` before touching
  the database.

```rust
let upserted: Vec<(i64, Option<String>)> = pool
    .insert_into("users")
    .rows([
        row! { id: 1_i64, name: "Ada",   nick: "lovelace", active: true },
        row! { id: 2_i64, name: "Grace", nick: null,       active: true },
    ])
    .upsert(["id"], ["nick"])
    .returning(["id", "nick"])
    .all_as()
    .await?;
```

`.upsert(["id"], ["nick"])` is shorthand for
`.on_conflict(["id"]).do_update_excluded(["nick"])`.

- To ignore duplicates instead: `.on_conflict_do_nothing(["id"])` (Postgres/SQLite/LibSQL/D1) or
  `.insert_ignore()` (MySQL/MariaDB).
- For MySQL/MariaDB untargeted upserts: `.on_duplicate_key_update_excluded(["nick"])`.

### 3. Querying Rows (`SELECT`)

Chain `.select(...)`, `.where_*`, `.order_asc` / `.order_desc`, and `.limit(...)` directly on a
`pool`, `session`, or `tx`:

```rust
let users: Vec<(i64, String, Option<String>)> = pool
    .from("users")
    .select(["id", "name", "nick"])
    .where_eq("active", true)
    .where_ilike("name", "%a%")
    .where_eq_opt("role", maybe_role) // skipped cleanly if None
    .order_desc("id")
    .limit(20)
    .all_as()
    .await?;
```

Quick existence and count checks:

```rust
let exists: bool = pool
    .from("users")
    .where_eq("email", "ada@example.com")
    .exists()
    .await?;

let active_count: i64 = pool
    .from("users")
    .where_eq("active", true)
    .count()
    .await?;
```

#### Terminal execution methods

| Method | Return type | Behavior |
| --- | --- | --- |
| `.all()` | `Result<Vec<Row>, DbError>` | Fetch all bounded rows |
| `.all_as::<T>()` | `Result<Vec<T>, DbError>` | Fetch all bounded rows and decode via `FromRow` |
| `.first()` | `Result<Option<Row>, DbError>` | Fetch at most one row |
| `.first_as::<T>()` | `Result<Option<T>, DbError>` | Fetch at most one row and decode via `FromRow` |
| `.one()` | `Result<Row, DbError>` | Require exactly one row (`NoRows` / `TooManyRows` otherwise) |
| `.one_as::<T>()` | `Result<T, DbError>` | Require exactly one row and decode via `FromRow` |
| `.scalar()` | `Result<Value, DbError>` | Require one row, return column 0 |
| `.scalar_as::<V>()` | `Result<V, DbError>` | Require one row, decode column 0 via `FromValue` |
| `.exists()` | `Result<bool, DbError>` | `true` if at least one matching row exists |
| `.count()` | `Result<i64, DbError>` | `SELECT COUNT(*)` (`SelectBuilder` only) |
| `.execute()` | `Result<u64, DbError>` | Affected row count (`Insert` / `Update` / `Delete`) |

### 4. Partial `PATCH` Updates & Safe Deletes

Use `.set_opt(...)` to skip `None` fields automatically, `.set_null(...)` to explicitly clear a
column to `NULL`, and `.where_eq(...)` to target rows:

```rust
let updated: (i64, String, Option<String>) = pool
    .update("users")
    .set_opt("name", patch.name)
    .set_opt("nick", patch.nick)
    .where_eq("id", user_id)
    .returning(["id", "name", "nick"])
    .one_as()
    .await?;
```

Both `UPDATE` and `DELETE` **fail closed** with `MissingWhereClause` if you forget a `WHERE`
predicate. To intentionally update or delete every row in a table, opt in explicitly with
`.unfiltered()`:

```rust
pool.delete_from("users")
    .where_eq("id", user_id)
    .execute()
    .await?;

// Only when you truly intend to wipe the whole table:
pool.delete_from("temp_sessions")
    .unfiltered()
    .execute()
    .await?;
```

### 5. Joins, Aliases & Complex Expressions

Use `tbl!("users").as_("u")` and `u.col("id")` for table-qualified columns (plain `"..."` strings
are always validated as single SQL identifiers and never implicitly split on `.`):

```rust
let u = tbl!("users").as_("u");
let p = tbl!("profiles").as_("p");

let rows: Vec<(String, Option<String>)> = pool
    .from(u.clone())
    .select((u.col("name"), p.col("bio")))
    .left_join(p.clone(), p.col("user_id").eq(u.col("id")))
    .where_eq(u.col("active"), true)
    .filter(any((
        u.col("nick").is_not_null(),
        u.col("name").ilike("%ada%"),
    )))
    .order_asc(u.col("name"))
    .all_as()
    .await?;
```

### 6. Transactions

Prefer async closure transactions. One lease covers the entire callback, including
`tx.with_savepoint` for an inner rollback boundary:

```rust
use neotales_dbapi::prelude::*;

let profile_exists = pool.transaction(TxOptions::default(), async |tx| {
    let user_id: i64 = tx
        .insert_into("users")
        .set("name", "Ada")
        .set("active", true)
        .returning("id")
        .scalar_as()
        .await?;

    tx.with_savepoint("profile", async |step| {
        step.insert_into("profiles")
            .set("user_id", user_id)
            .set("bio", "Computing pioneer")
            .execute()
            .await
    }).await?;

    tx.from("profiles")
        .where_eq("user_id", user_id)
        .exists()
        .await
})
.await?;
```

Propagating a savepoint error also rolls back outer work. Continue only after
successful savepoint cleanup. The boxed `with_transaction(session, options,
|tx| Box::pin(async move { ... }))` form remains available for explicit
`DbFuture + Send` callback contracts.

### 7. Decoding Into Your Own Struct (`FromRow`)

Tuples up to 8 columns implement `FromRow` out of the box (e.g. `(i64, String, Option<String>)`).
For domain structs, implement `FromRow` once (by exact column name or ordinal):

```rust
use neotales_dbapi::{DbError, FromRow, Row};

struct User {
    id: i64,
    name: String,
    nick: Option<String>,
}

impl FromRow for User {
    fn from_row(row: &Row) -> Result<Self, DbError> {
        Ok(Self {
            id: row.read("id")?,
            name: row.read("name")?,
            nick: row.read("nick")?,
        })
    }
}

// Then decode directly in one chain:
let user: User = pool
    .from("users")
    .select(["id", "name", "nick"])
    .where_eq("id", 1_i64)
    .one_as()
    .await?;
```

### 8. Inspecting Rendered SQL & Limits

- **Preview rendered SQL** without executing: `let built = pool.from("users").select("id").render()?;`
  (`built.sql()`, `built.parameters()`).
- **SQL `LIMIT` vs DBAPI `RowLimit`:**
  - `.limit(20)` on `SelectBuilder` sets SQL `LIMIT 20`.
  - `.row_limit(RowLimit::new(20, 65_536)?)` overrides the DBAPI fetch byte/row cap on any direct
    fluent builder (`SelectBuilder`, `InsertBuilder`, `UpdateBuilder`, `DeleteBuilder`).
- **SQLite booleans:** binding `bool` (`true`/`false`) works on every dialect including SQLite
  (stored as `1`/`0`), while *reading back* a SQLite integer column decodes as `i64` (PostgreSQL
  `BOOL` columns decode as `bool`).

---

## Part 2 — AI Agent Reference

Dense, machine-scannable specification for code generation and review.

### Entry Points & Choosing a Tier

| Use Case | Recommended API | Import |
| --- | --- | --- |
| Everyday CRUD, handlers, transactions | Direct fluent builders: `target.from(t)`, `target.insert_into(t)`, `target.update(t)`, `target.delete_from(t)` | `use neotales_dbapi::query::prelude::*;` |
| Reusable / conditionally composed ASTs, multi-dialect rendering, subqueries, CTEs | Standalone AST: `Select::from_table(t)`, `Select::new()`, `Insert::into(t)`, `Update::table(t)`, `Delete::from(t)` + `target.query(&ast)` | `use neotales_dbapi::query::prelude::*;` |
| Static hot-path SQL or vendor-only syntax | `Select::override_dialect(...)` / `Select::override_raw(...)` (and `Insert`/`Update`/`Delete` equivalents) or `Session::fetch_async` with `QueryOptions` | `neotales_dbapi::*` |

`target` can be any concrete `Pool` (via `PoolQueryExt`), `&dyn Pool`, concrete `Session` (via
`SessionQueryExt`), `&mut dyn Session`, concrete `Transaction` (via `TransactionQueryExt`), or
`&mut dyn Transaction<'s>`.

### Method & Macro Matrix

- **Compile-time validated macros:** `ident!("col")`, `tbl!("users")`, `col!("id")`,
  `qcol!("u", "id")`, `func_name!("COALESCE")`, `row! { a: 1_i64, b: null, "type": "x" }`.
- **Runtime prelude constructors:** `tbl(t)`, `col(c)`, `qcol(t, c)`, `val(v)`, `null()`,
  `null_text()`, `null_i64()`, `null_f64()`, `null_bool()`, `null_bytes()`,
  `typed_null(DbType::...)`, `untyped_null()`, `func(name, args)`, `func_distinct(name, args)`,
  `star()`, `table_star(t)`, `count_all()`, `excluded(c)`, `all(preds)`, `any(preds)`,
  `raw(sql, params)`, `dialect_switch(default, overrides)`.
- **`WHERE` shortcuts (available on `Select`, `Update`, `Delete`, and their fluent builders):**
  - `where_eq(col, val)`, `where_ne(col, val)`, `where_lt(col, val)`, `where_le(col, val)`,
    `where_gt(col, val)`, `where_ge(col, val)`
  - `where_in(col, list)`, `where_not_in(col, list)` (`list`: `[T; N]`, `Vec<T>`, `&[T]`, tuples)
  - `where_like(col, pat)`, `where_ilike(col, pat)`
  - `where_null(col)`, `where_not_null(col)`
  - `where_eq_opt(col, Option<V>)` (no-op on `None`)
  - `where_expr(expr)` / `filter(expr)` / `filter_opt(Option<Expr>)` (for `OR`, arithmetic, subqueries)
- **`Select` / `SelectBuilder` extras:** `select(items)`, `select_all()`, `select_table_all(t)`,
  `distinct()`, `inner_join` / `left_join` / `right_join` / `full_join` / `cross_join`,
  `group_by`, `having`, `order_asc(col)`, `order_desc(col)`, `order_by(OrderBy)`, `limit(u64)`,
  `offset(u64)`, `page(limit, offset)`, `lock(LockMode)`, `with_cte` / `with_recursive_cte`,
  `union` / `union_all` / `intersect` / `except`.
- **`Insert` / `InsertBuilder` extras:**
  - Named single-row: `set(col, val)`, `set_opt(col, Option<V>)`, `set_null(col)`,
    `set_typed_null(col, db_type)`.
  - Named multi-row: `row(NamedRow)`, `rows(IntoIterator<Item = NamedRow>)` (keys aligned by name
    across rows; mismatch -> `InvalidArgumentReason::InsertArityMismatch`).
  - Positional (Tier 1 hot path): `columns(cols)`, `values(row)`, `values_many(rows)`.
  - Upsert: `upsert(target, update_cols)`, `on_conflict(target).do_nothing() | .do_update(...) | .do_update_excluded(...)`,
    `on_conflict_do_nothing(target)`, `on_conflict_do_update(target, pairs)`, `insert_ignore()`,
    `on_duplicate_key_update(pairs)`, `on_duplicate_key_update_excluded(cols)`.
  - Output: `returning(items)`, `returning_all()`.
- **`Update` / `UpdateBuilder` extras:** `set`, `set_opt`, `set_null`, `set_typed_null`, `set_all`,
  `unfiltered()`, `returning`, `returning_all`.
- **`Delete` / `DeleteBuilder` extras:** `unfiltered()`, `returning`, `returning_all`.
- **Execution config:**
  - On direct builders (`SelectBuilder`, `InsertBuilder`, `UpdateBuilder`, `DeleteBuilder`):
    `.timeout(Duration)`, `.no_timeout()`, `.row_limit(RowLimit)`, `.replay_safe()`,
    `.telemetry(QuerySetting)`, `.sql_capture(QuerySetting)`.
  - On `*QueryRunner` (`pool.query(&q)`) and `pool.sql(...)`: the same `.row_limit(RowLimit)`
    configures the DBAPI fetch budget. `.limit(RowLimit)` remains a warning-free compatibility
    alias on AST runners and `QueryOptions`; prefer `.row_limit` in new code.

### Indexed SQL and grouped predicates

```rust
use neotales_dbapi::prelude::*;

let user: (i64, String) = pool.sql("SELECT id, name FROM users WHERE id = ?1")
    .bind(id)
    .row_limit(RowLimit::new(10, 65_536)?)
    .one_as()
    .await?;

let total: i64 = pool.from("orders")
    .where_eq("tenant_id", tenant_id)
    .where_any([col("status").eq("paid"), col("status").eq("shipped")])
    .where_between("amount", 10, 100)
    .select_expr(sum(col("amount")))
    .scalar_as()
    .await?;
```

`.sql` accepts trusted statement text, never concatenated user input. `.bind`
appends values in 1-based indexed order. Conversion, arity and SQL validation
errors fail before dispatch; parameter compilation happens once per terminal.
The same configuration and terminals work on pools, sessions, transactions and
`&mut dyn Executor`. Pool calls preserve policy/retry wrappers without an extra lease.

Low-level `QueryOptions::named` / `bind_named` accept `@name` and `:name`.
Supply each name once; repeated SQL references reuse that value. Duplicate
supplied names and switches between positional, indexed and named modes are
sticky `InvalidArgument` errors before dispatch. Native mode remains the
explicit provider-specific escape.

`where_any` conjoins a nonempty OR group with earlier predicates, including tenant
constraints on updates and deletes. Empty groups fail closed. `where_between`
and `where_not_between` conjoin inclusive ranges. `sum`, `avg`, `min`, `max`,
`count_expr` and `count_distinct` build expressions, not separate query terminals.

`first` / `first_as` clamp simple SELECT SQL to `min(existing_limit, 1)`, preserving
LIMIT 0, ordering and offsets, including MSSQL TOP/OFFSET. Raw SQL, overrides,
locks, compound queries and RETURNING statements drain unchanged. `one` /
`one_as` never clamp to one: a second row must produce `TooManyRows`.
All reads retain bounded draining and late provider errors.

### MSSQL renderers and execution

`render_mssql_merge` supports a restricted single row of parameters, not arbitrary
multi-row upserts. `render_mssql_output_inserted` covers INSERT and UPDATE, not
DELETE. Model `.returning()` still rejects MSSQL. Rendering support does not
promise a provider accepts every SQL shape.

### Query and advisory-lock compatibility

`ConflictAction::DoUpdate` has named `assignments` and `predicate` fields;
old construction must add `predicate: None`. Exhaustive matches must account for
`BinOp::IsDistinctFrom`, `BinOp::IsNotDistinctFrom`, and `Expr::Cast`.

Guarded updates use `do_update_where` or `do_update_excluded_where`. Their
predicate restricts the matched update, not conflict selection. MSSQL uses a
targeted single-row `MERGE WITH (HOLDLOCK)`: supply a real non-null unique key.
A false or unknown predicate does nothing. Other unique violations propagate
without fallback or retry. `HOLDLOCK` increases key-range contention.
MySQL/MariaDB targeted conflicts remain unsupported.

`advisory::AdvisoryLock` owns one lease through work and cleanup. PostgreSQL and
MSSQL support transaction mode only; MySQL/MariaDB also support session mode with
`DiscardableSession`. Do not manipulate the managed lock in the callback.
Failed release or cancellation discards the physical lease.
`LockError::ReleaseAfterSuccess` means work succeeded; do not replay it.
The timeout covers lock wait, not acquisition, work, or cleanup.

### Dialect Compatibility & Fail-Closed Matrix

| Feature | Postgres | SQLite / LibSQL / D1 | MySQL / MariaDB | MSSQL | ClickHouse |
| --- | --- | --- | --- | --- | --- |
| Placeholders | `$1, $2` | `?` | `?` | `@P1, @P2` | `{p1:Type}` |
| Identifier quotes | `"id"` | `"id"` | `` `id` `` | `[id]` | `` `id` `` |
| `RETURNING` (`INSERT`/`DELETE`) | Yes | Yes | `Unsupported` (MySQL) / Yes (MariaDB) | INSERT via OUTPUT INSERTED; DELETE unsupported | `Unsupported` |
| `RETURNING` (`UPDATE`) | Yes | Yes | `Unsupported` | OUTPUT INSERTED | `Unsupported` |
| `upsert` / `ON CONFLICT` | Yes | Yes | `Unsupported` (use `on_duplicate_key_update*`) | Restricted single-row MERGE | `Unsupported` |
| `ILIKE` | Native `ILIKE` | `LOWER(..) LIKE LOWER(..)` | `LOWER(..) LIKE LOWER(..)` | `LOWER(..) LIKE LOWER(..)` | Native `ILIKE` |
| `OFFSET` without `LIMIT` | Yes | `LIMIT -1 OFFSET n` | `Unsupported` | Needs `ORDER BY` | Yes |
| `OFFSET` without `ORDER BY` | Yes | Yes | Needs `LIMIT` | `Unsupported` | Yes |
| `UPDATE` / `DELETE` | Yes | Yes | Yes | Yes | `Unsupported` |
| Bare `null` in `row!` / `set_null` | Literal `NULL` | Literal `NULL` | Literal `NULL` | Literal `NULL` | Literal `NULL` |
| `untyped_null()` param | Yes | Yes | Yes | Yes | `Unsupported` (use `null()` or `null_text()` / `typed_null(..)`) |

### Safety Invariants (Do Not Violate)

1. **No implicit dot-splitting on strings:** `"u.id"` in `where_eq("u.id", 1)` quotes `"u.id"` as a
   single column identifier, NOT `"u"."id"`. Always use `u.col("id")` or `qcol!("u", "id")` for
   qualified columns.
2. **All values are bound parameters:** Rust strings/scalars passed to `where_eq`, `set`, `row!`, or
   `val(...)` ALWAYS become `Expr::Param(Value)`, never raw SQL.
3. **No accidental full-table mutations:** `Update` and `Delete` fail closed with
   `InvalidArgumentReason::MissingWhereClause` unless a `WHERE` clause or `.unfiltered()` is set.
4. **No secret leakage in `Debug`:** `Expr`, `NamedRow`, `BuiltQuery`, `Select`/`Insert`/`Update`/`Delete`,
   and all direct fluent builders redact bound values and SQL text in `fmt::Debug`.
5. **Strict validation:** invalid identifiers, duplicate columns in `NamedRow`/`Insert::set`,
   mismatched keys across `row!` entries, empty projections, and excess expression depth (>128) or
   parameter counts all fail closed as `DbError`.

### P0–P2 Ergonomics, Macros, Savepoints & Rich Types

#### Boolean `&` / `|` Operators & Typed Decoding (P0)

`Expr` implements `std::ops::BitAnd` (`&`) and `std::ops::BitOr` (`|`) as flattened boolean
predicates (`.bit_and()` / `.bit_or()` remain available for bitwise SQL operators):

```rust
let users: Vec<UserRow> = pool
    .from("users")
    .select(["id", "name", "email"])
    .filter(col!("active").eq(true) & (col!("score").ge(10_i64) | col!("role").eq("admin")))
    .all_as()
    .await?;
```

Runners (`Pool`, `Session`, `Transaction`) support `.all_as::<T>()`, `.first_as::<T>()`,
`.one_as::<T>()`, and `Row::decode_all::<T>(&rows)`.

#### Closure Transactions, Savepoints & Safe `ConstraintKind` (P0)

```rust
let updated: i64 = pool
    .transaction(TxOptions::default(), async |tx| {
        tx.with_savepoint("attempt_step", async |tx| {
            // Rolled back to savepoint automatically if this closure returns Err
            tx.update("users").set("name", "Updated").where_eq("id", 1_i64).execute().await
        })
        .await?;
        Ok(1)
    })
    .await?;
```

Database constraint errors carry a sanitized `error.constraint_kind()` -> `Option<ConstraintKind>`
(`Unique`, `ForeignKey`, `NotNull`, `Check`) without exposing raw SQLSTATE text or payloads.

#### Proc Macros (`neotales-dbapi/macros`) (P1)

Enable `features = ["macros"]` on `neotales-dbapi` to derive row mapping, typed table column tokens,
and compile-time interpolated SQL:

```rust
use neotales_dbapi::query::prelude::*;

#[derive(Table, FromRow, Debug, PartialEq)]
#[db(table = "users")]
struct User {
    #[db(primary_key)]
    id: i64,
    name: String,
    #[db(default)]
    nick: Option<String>,
}

let q = Select::from_table(User::TABLE)
    .filter(User::id.gt(0_i64) & User::name.eq("Ada"))
    .order_asc(User::id);
let rows: Vec<User> = pool.query(&q).all_as().await?;

let roles = ["admin", "editor"];
let q2 = sql!("SELECT id, name, nick FROM users WHERE name = {target_name} AND role IN ({...roles})");
```

`sql!` interpolates expressions into `SqlQuery` at compile time and validates fragment syntax,
parenthesis balance, placeholders, and `InvalidArgumentReason::EmptyListParameter` on render.

#### Rich Typed SQL Values (P2)

Zero-dependency wrappers live in `neotales_dbapi::types` (also re-exported at crate root):
`DbUuid`, `DbDate`, `DbTimestamp`, `DbTimestampTz`, `DbDecimal`, `DbJson`.

Optional cargo features (`uuid`, `chrono`, `time`, `rust_decimal`, `serde_json`) implement
`IntoQueryValue`, `FromValue`, `StaticDbType`, and `IntoSqlParam` directly on those ecosystem
types. Notice that MySQL/MariaDB require opt-in `DecodePolicy::Extended` and MSSQL requires opt-in
`.extended_types(true)` to decode non-legacy extended wire column types instead of failing closed
under strict DBAPI mode.

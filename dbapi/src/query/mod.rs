//! Typed abstract SQL query builder and per-dialect renderer on top of [`neotales_dbapi`](crate).
//!
//! Instead of rewriting arbitrary hand-written SQL strings, statements are constructed as a typed
//! AST ([`Select`], [`Insert`], [`Update`], [`Delete`]) and compiled cleanly to the native syntax
//! and placeholder style of any [`Dialect`](crate::Dialect), failing closed with
//! [`ErrorKind::Unsupported`](crate::ErrorKind::Unsupported) when an un-overridden clause has no
//! equivalent in the target database.
//!
//! Import [`prelude`] for everyday queries. You can either chain directly on a [`Pool`](crate::Pool),
//! [`Session`](crate::Session), or [`Transaction`](crate::Transaction) via [`SelectBuilder`],
//! [`InsertBuilder`], [`UpdateBuilder`], and [`DeleteBuilder`]:
//!
//! ```no_run
//! use neotales_dbapi::{DbError, Pool};
//! use neotales_dbapi::query::prelude::*;
//!
//! async fn upsert_and_list(pool: &dyn Pool) -> Result<Vec<(i64, String, Option<String>)>, DbError> {
//!     pool.insert_into("users")
//!         .rows([
//!             row! { id: 1_i64, name: "Ada",   nick: "ada_l", active: true },
//!             row! { id: 2_i64, name: "Grace", nick: null,    active: true },
//!         ])
//!         .upsert(["id"], ["nick"])
//!         .execute()
//!         .await?;
//!
//!     pool.from("users")
//!         .select(["id", "name", "nick"])
//!         .where_eq("active", true)
//!         .order_desc("id")
//!         .limit(20)
//!         .all_as()
//!         .await
//! }
//! ```
//!
//! Or construct standalone AST values ([`Select`], [`Insert`], [`Update`], [`Delete`]) using
//! shorthand constructors ([`prelude::tbl()`], [`prelude::col()`], [`prelude::qcol()`],
//! [`prelude::val`], [`prelude::null`], [`prelude::func`], [`prelude::all`], [`prelude::any`]) and
//! compile-time validated macros ([`crate::ident!`], [`crate::col!`], [`crate::qcol!`],
//! [`crate::tbl!`], [`crate::func_name!`], [`crate::row!`]), executing them via `.query(&stmt)`.

pub mod ast;
pub mod dialect;
pub mod fluent;
pub mod render;
pub mod typed;

pub use ast::{
    BinOp, CastType, ColumnRef, ConflictAction, ConflictBuilder, Cte, Delete, Expr, FunctionName,
    Ident, Insert, IntoColumnExpr, IntoExpr, IntoExprList, IntoFunctionName, IntoIdent,
    IntoOrderBy, IntoQueryValue, IntoRow, IntoSelectItem, IntoSelectList, IntoTableRef, JoinClause,
    JoinKind, LockMode, NamedRow, NullsOrder, OnConflict, OrderBy, OrderDir, Select, SelectItem,
    SetOp, TableRef, ToRow, UnaryOp, Update,
};
pub use dialect::{
    ClickHouseDialect, D1Dialect, LibSqlDialect, MariaDbDialect, MssqlDialect, MySqlDialect,
    PostgresDialect, SqlDialect, SqliteDialect, dialect_for, savepoint_statements,
};
pub use fluent::{
    DeleteBuilder, InsertBuilder, InsertConflictBuilder, SelectBuilder, UpdateBuilder,
};
pub use render::{BuiltQuery, Query};
pub use typed::{ColumnValue, IntoSqlParam, SqlQuery, SqlSegment, TextColumn, TypedCol};

pub use prelude::{all, any, col, func, func_distinct, qcol};
/// Negates a predicate.
pub fn not(expr: impl IntoExpr) -> Expr {
    !expr.into_expr()
}
/// Binds a value expression (never interpolates SQL text).
pub fn param(value: impl IntoQueryValue) -> Expr {
    Expr::val(value)
}
/// Creates a bound literal value expression, not raw SQL.
pub fn lit(value: impl IntoQueryValue) -> Expr {
    Expr::val(value)
}
/// SQL SUM aggregate.
pub fn sum(expr: impl IntoExpr) -> Expr {
    func("SUM", vec![expr.into_expr()])
}
/// SQL AVG aggregate.
pub fn avg(expr: impl IntoExpr) -> Expr {
    func("AVG", vec![expr.into_expr()])
}
/// SQL MIN aggregate.
pub fn min(expr: impl IntoExpr) -> Expr {
    func("MIN", vec![expr.into_expr()])
}
/// SQL MAX aggregate.
pub fn max(expr: impl IntoExpr) -> Expr {
    func("MAX", vec![expr.into_expr()])
}
/// Counts non-null expression values.
pub fn count_expr(expr: impl IntoExpr) -> Expr {
    func("COUNT", vec![expr.into_expr()])
}
/// Counts distinct non-null expression values.
pub fn count_distinct(expr: impl IntoExpr) -> Expr {
    func_distinct("COUNT", vec![expr.into_expr()])
}

/// Compile-time validated [`Ident`] constructor from a `'static` string literal.
#[macro_export]
macro_rules! ident {
    ($name:expr) => {
        const { $crate::query::Ident::from_static($name) }
    };
}

/// Compile-time validated [`FunctionName`] constructor from a `'static` string literal.
#[macro_export]
macro_rules! func_name {
    ($name:expr) => {
        const { $crate::query::FunctionName::from_static($name) }
    };
}

/// Compile-time validated unqualified [`TableRef`] constructor from a `'static` literal.
#[macro_export]
macro_rules! tbl {
    ($table:expr) => {
        $crate::query::TableRef::from_ident(const { $crate::query::Ident::from_static($table) })
    };
}

/// Compile-time validated unqualified column [`Expr`] constructor from a `'static` literal.
#[macro_export]
macro_rules! col {
    ($column:expr) => {
        $crate::query::Expr::col($crate::query::ColumnRef::from_ident(
            const { $crate::query::Ident::from_static($column) },
        ))
    };
}

/// Compile-time validated table-qualified column [`Expr`] constructor from `'static` literals.
#[macro_export]
macro_rules! qcol {
    ($table:expr, $column:expr) => {
        $crate::query::Expr::col($crate::query::ColumnRef {
            table: Some(const { $crate::query::Ident::from_static($table) }),
            column: const { $crate::query::Ident::from_static($column) },
        })
    };
}

/// Builds a named-column [`NamedRow`] for [`Insert::row`] and [`Insert::rows`].
///
/// Field names map directly to SQL column names (validated at compile time), so you never depend
/// on table schema column order and can omit columns with database defaults (such as auto-generated
/// `id`). Bare `null` emits SQL `NULL` across all dialects (including strict typed backends such as
/// `ClickHouse`); string literals can be used as keys for SQL column names that collide with Rust
/// keywords (for example `"type": "admin"`).
///
/// ```
/// use neotales_dbapi::Dialect;
/// use neotales_dbapi::query::prelude::*;
///
/// let insert = Insert::into("users").rows([
///     row! { name: "Ada",   nick: "ada_l", active: true },
///     row! { name: "Grace", nick: null,    active: true },
/// ]);
/// let built = insert.render(Dialect::Postgres)?;
/// assert_eq!(
///     built.sql(),
///     r#"INSERT INTO "users" ("name", "nick", "active") VALUES ($1, $2, $3), ($4, NULL, $5)"#
/// );
/// # Ok::<(), neotales_dbapi::DbError>(())
/// ```
#[macro_export]
macro_rules! row {
    (@push $row:ident) => {};
    (@push $row:ident,) => {};
    (@push $row:ident, $col:ident : null $(, $($rest:tt)*)?) => {
        $row = $row.set(
            const { $crate::query::Ident::from_static(stringify!($col)) },
            $crate::query::Expr::Null,
        );
        $crate::row!(@push $row $(, $($rest)*)?);
    };
    (@push $row:ident, $col:literal : null $(, $($rest:tt)*)?) => {
        $row = $row.set(
            const { $crate::query::Ident::from_static($col) },
            $crate::query::Expr::Null,
        );
        $crate::row!(@push $row $(, $($rest)*)?);
    };
    (@push $row:ident, $col:ident : $val:expr $(, $($rest:tt)*)?) => {
        $row = $row.set(
            const { $crate::query::Ident::from_static(stringify!($col)) },
            $val,
        );
        $crate::row!(@push $row $(, $($rest)*)?);
    };
    (@push $row:ident, $col:literal : $val:expr $(, $($rest:tt)*)?) => {
        $row = $row.set(
            const { $crate::query::Ident::from_static($col) },
            $val,
        );
        $crate::row!(@push $row $(, $($rest)*)?);
    };
    () => {
        $crate::query::NamedRow::new()
    };
    ($($tt:tt)+) => {{
        let mut __neotales_row = $crate::query::NamedRow::new();
        $crate::row!(@push __neotales_row, $($tt)+);
        __neotales_row
    }};
}

/// Concise shorthand constructors and re-exports for ergonomic query building.
pub mod prelude {
    use crate::{DbType, Dialect, Value};

    pub use super::{
        BinOp, BuiltQuery, CastType, ColumnValue, ConflictAction, Delete, DeleteBuilder, Expr,
        FunctionName, Ident, Insert, InsertBuilder, InsertConflictBuilder, IntoColumnExpr,
        IntoQueryValue, IntoSqlParam, LockMode, NamedRow, OrderBy, Query, Select, SelectBuilder,
        SqlQuery, SqlSegment, TableRef, TextColumn, TypedCol, Update, UpdateBuilder, avg,
        count_distinct, count_expr, lit, max, min, not, param, sum,
    };
    #[cfg(feature = "macros")]
    pub use crate::{FromRow, Table, sql};
    pub use crate::{
        PoolQueryExt, SessionQueryExt, TransactionQueryExt, col, func_name, ident, qcol, row, tbl,
    };

    /// Creates an unqualified column [`Expr`] (recording invalid identifiers lazily for render).
    #[must_use]
    pub fn col(name: impl super::IntoIdent) -> Expr {
        match name.into_ident() {
            Ok(id) => Expr::col(super::ColumnRef::from_ident(id)),
            Err(err) => Expr::Invalid(err),
        }
    }

    /// Creates a table-qualified column [`Expr`] (`table.column`).
    #[must_use]
    pub fn qcol(table: impl super::IntoIdent, column: impl super::IntoIdent) -> Expr {
        match (table.into_ident(), column.into_ident()) {
            (Ok(table), Ok(column)) => Expr::col(super::ColumnRef {
                table: Some(table),
                column,
            }),
            (Err(err), _) | (_, Err(err)) => Expr::Invalid(err),
        }
    }

    /// Creates a [`TableRef`] from a table name or existing [`TableRef`].
    #[must_use]
    pub fn tbl(table: impl super::IntoTableRef) -> TableRef {
        table.into_table_ref()
    }

    /// Binds a parameter value expression.
    #[must_use]
    pub fn val(value: impl IntoQueryValue) -> Expr {
        Expr::val(value)
    }

    /// Literal SQL `NULL` expression (works across all dialects without consuming a parameter slot).
    #[must_use]
    pub const fn null() -> Expr {
        Expr::Null
    }

    /// Binds a typed `TEXT` `NULL` parameter expression.
    #[must_use]
    pub const fn null_text() -> Expr {
        Expr::typed_null(DbType::Text)
    }

    /// Binds a typed `I64` `NULL` parameter expression.
    #[must_use]
    pub const fn null_i64() -> Expr {
        Expr::typed_null(DbType::I64)
    }

    /// Binds a typed `F64` `NULL` parameter expression.
    #[must_use]
    pub const fn null_f64() -> Expr {
        Expr::typed_null(DbType::F64)
    }

    /// Binds a typed `BOOL` `NULL` parameter expression.
    #[must_use]
    pub const fn null_bool() -> Expr {
        Expr::typed_null(DbType::Bool)
    }

    /// Binds a typed `BYTES` `NULL` parameter expression.
    #[must_use]
    pub const fn null_bytes() -> Expr {
        Expr::typed_null(DbType::Bytes)
    }

    /// Binds a typed `UUID` `NULL` parameter expression.
    #[must_use]
    pub const fn null_uuid() -> Expr {
        Expr::typed_null(DbType::Uuid)
    }

    /// Binds a typed `DATE` `NULL` parameter expression.
    #[must_use]
    pub const fn null_date() -> Expr {
        Expr::typed_null(DbType::Date)
    }

    /// Binds a typed `TIMESTAMP` `NULL` parameter expression.
    #[must_use]
    pub const fn null_timestamp() -> Expr {
        Expr::typed_null(DbType::Timestamp)
    }

    /// Binds a typed `TIMESTAMPTZ` `NULL` parameter expression.
    #[must_use]
    pub const fn null_timestamp_tz() -> Expr {
        Expr::typed_null(DbType::TimestampTz)
    }

    /// Binds a typed `DECIMAL` `NULL` parameter expression.
    #[must_use]
    pub const fn null_decimal() -> Expr {
        Expr::typed_null(DbType::Decimal)
    }

    /// Binds a typed `JSON` `NULL` parameter expression.
    #[must_use]
    pub const fn null_json() -> Expr {
        Expr::typed_null(DbType::Json)
    }

    /// Binds a typed `NULL` parameter expression.
    #[must_use]
    pub const fn typed_null(db_type: DbType) -> Expr {
        Expr::typed_null(db_type)
    }

    /// Binds an untyped `NULL` parameter expression (rejected by strict typed backends such as `ClickHouse`).
    #[must_use]
    pub const fn untyped_null() -> Expr {
        Expr::untyped_null()
    }

    /// Calls a validated SQL function (`NAME(args...)`).
    #[must_use]
    pub fn func(name: impl super::IntoFunctionName, args: impl super::IntoExprList) -> Expr {
        match name.into_function_name() {
            Ok(name) => Expr::Func {
                name,
                args: args.into_expr_list(),
                distinct: false,
            },
            Err(err) => Expr::Invalid(err),
        }
    }

    /// Calls a validated SQL aggregate function with `DISTINCT` (`NAME(DISTINCT args...)`).
    #[must_use]
    pub fn func_distinct(
        name: impl super::IntoFunctionName,
        args: impl super::IntoExprList,
    ) -> Expr {
        match name.into_function_name() {
            Ok(name) => Expr::Func {
                name,
                args: args.into_expr_list(),
                distinct: true,
            },
            Err(err) => Expr::Invalid(err),
        }
    }

    /// Selects `*`.
    #[must_use]
    pub const fn star() -> super::SelectItem {
        super::SelectItem::Star
    }

    /// Selects `table.*`.
    #[must_use]
    pub fn table_star(table: impl super::IntoIdent) -> super::SelectItem {
        match table.into_ident() {
            Ok(id) => super::SelectItem::TableStar(id),
            Err(err) => super::SelectItem::Invalid(err),
        }
    }

    /// Shorthand for `COUNT(*)`.
    #[must_use]
    pub fn count_all() -> Expr {
        Expr::count_all()
    }

    /// References the rejected/incoming column in an upsert update clause
    /// (`excluded.col` on `PostgreSQL`/`SQLite`, `VALUES(col)` on `MySQL`/`MariaDB`).
    #[must_use]
    pub fn excluded(column: impl super::IntoIdent) -> Expr {
        match column.into_ident() {
            Ok(id) => Expr::Excluded(id),
            Err(err) => Expr::Invalid(err),
        }
    }

    /// Conjunction (`AND`) of zero or more predicate expressions.
    #[must_use]
    pub fn all(predicates: impl super::IntoExprList) -> Expr {
        Expr::And(predicates.into_expr_list())
    }

    /// Disjunction (`OR`) of zero or more predicate expressions.
    #[must_use]
    pub fn any(predicates: impl super::IntoExprList) -> Expr {
        Expr::Or(predicates.into_expr_list())
    }

    /// Escape-hatch SQL expression fragment using `?` placeholders.
    #[must_use]
    pub fn raw(sql: impl Into<String>, params: Vec<Value>) -> Expr {
        Expr::raw(sql, params)
    }

    /// Dialect-switched expression with an optional default and per-dialect replacements.
    #[must_use]
    pub fn dialect_switch<I, E>(default: Option<Expr>, overrides: I) -> Expr
    where
        I: IntoIterator<Item = (Dialect, E)>,
        E: super::IntoExpr,
    {
        Expr::by_dialect(
            default,
            overrides
                .into_iter()
                .map(|(d, e)| (d, e.into_expr()))
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::prelude::*;
    use super::*;
    use crate::{DbType, Dialect, ErrorKind, InvalidArgumentReason, Parameter, Value};

    fn sample_select() -> Select {
        let u = tbl!("users").as_("u");
        let p = tbl!("profiles").as_("p");
        Select::new()
            .select((
                col!("id"),
                func("COALESCE", (col!("nick"), val("anon"))),
                count_all().as_("total"),
            ))
            .from(u.clone())
            .left_join(p.clone(), p.col("user_id").eq(u.col("id")))
            .where_expr(u.col("active").eq(true))
            .where_expr(u.col("name").ilike("%alice%"))
            .order_by(u.col("id").desc())
            .limit(10)
            .offset(20)
    }

    #[test]
    fn golden_sql_across_all_eight_dialects() {
        let q = sample_select();

        let pg = q.render(Dialect::Postgres).unwrap();
        assert_eq!(
            pg.sql(),
            "SELECT \"id\", COALESCE(\"nick\", $1), COUNT(*) AS \"total\" \
             FROM \"users\" AS \"u\" \
             LEFT JOIN \"profiles\" AS \"p\" ON (\"p\".\"user_id\" = \"u\".\"id\") \
             WHERE ((\"u\".\"active\" = $2) AND (\"u\".\"name\" ILIKE $3)) \
             ORDER BY \"u\".\"id\" DESC LIMIT 10 OFFSET 20"
        );
        assert_eq!(pg.parameters().len(), 3);

        let sqlite = q.render(Dialect::Sqlite).unwrap();
        assert_eq!(
            sqlite.sql(),
            "SELECT \"id\", COALESCE(\"nick\", ?), COUNT(*) AS \"total\" \
             FROM \"users\" AS \"u\" \
             LEFT JOIN \"profiles\" AS \"p\" ON (\"p\".\"user_id\" = \"u\".\"id\") \
             WHERE ((\"u\".\"active\" = ?) AND (LOWER(\"u\".\"name\") LIKE LOWER(?))) \
             ORDER BY \"u\".\"id\" DESC LIMIT 10 OFFSET 20"
        );
        assert_eq!(sqlite.parameters().len(), 3);
        assert_eq!(sqlite.sql(), q.render(Dialect::LibSql).unwrap().sql());
        assert_eq!(sqlite.sql(), q.render(Dialect::D1).unwrap().sql());

        let mysql = q.render(Dialect::MySql).unwrap();
        assert_eq!(
            mysql.sql(),
            "SELECT `id`, COALESCE(`nick`, ?), COUNT(*) AS `total` \
             FROM `users` AS `u` \
             LEFT JOIN `profiles` AS `p` ON (`p`.`user_id` = `u`.`id`) \
             WHERE ((`u`.`active` = ?) AND (LOWER(`u`.`name`) LIKE LOWER(?))) \
             ORDER BY `u`.`id` DESC LIMIT 10 OFFSET 20"
        );
        assert_eq!(mysql.sql(), q.render(Dialect::MariaDb).unwrap().sql());

        let ts = q.render(Dialect::Mssql).unwrap();
        assert_eq!(
            ts.sql(),
            "SELECT [id], COALESCE([nick], @P1), COUNT(*) AS [total] \
             FROM [users] AS [u] \
             LEFT JOIN [profiles] AS [p] ON ([p].[user_id] = [u].[id]) \
             WHERE (([u].[active] = @P2) AND (LOWER([u].[name]) LIKE LOWER(@P3))) \
             ORDER BY [u].[id] DESC OFFSET 20 ROWS FETCH NEXT 10 ROWS ONLY"
        );

        let ch = q.render(Dialect::ClickHouse).unwrap();
        assert_eq!(
            ch.sql(),
            "SELECT `id`, COALESCE(`nick`, {p1:String}), COUNT(*) AS `total` \
             FROM `users` AS `u` \
             LEFT JOIN `profiles` AS `p` ON (`p`.`user_id` = `u`.`id`) \
             WHERE ((`u`.`active` = {p2:Bool}) AND (`u`.`name` ILIKE {p3:String})) \
             ORDER BY `u`.`id` DESC LIMIT 10 OFFSET 20"
        );
    }

    #[test]
    fn mssql_top_and_offset_without_order_by_fail_closed() {
        let top = Select::new().select("id").from("t").limit(5);
        assert_eq!(
            top.render(Dialect::Mssql).unwrap().sql(),
            "SELECT TOP (5) [id] FROM [t]"
        );

        let no_order_offset = top.offset(10);
        assert_eq!(
            no_order_offset.render(Dialect::Mssql).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }

    #[test]
    fn mysql_offset_without_limit_fails_closed() {
        let q = Select::new().select("id").from("t").offset(5);
        assert_eq!(
            q.render(Dialect::MySql).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            q.render(Dialect::MariaDb).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            q.page(10, 5).render(Dialect::MySql).unwrap().sql(),
            "SELECT `id` FROM `t` LIMIT 10 OFFSET 5"
        );
    }

    #[test]
    fn insert_upsert_and_returning_across_dialects() {
        let targeted = Insert::into("kv")
            .columns(["k", "v"])
            .values(("a", 1_i64))
            .on_conflict(["k"])
            .do_update([("v", excluded("v"))]);

        assert_eq!(
            targeted.render(Dialect::Postgres).unwrap().sql(),
            "INSERT INTO \"kv\" (\"k\", \"v\") VALUES ($1, $2) \
             ON CONFLICT (\"k\") DO UPDATE SET \"v\" = \"excluded\".\"v\""
        );
        assert_eq!(
            targeted.render(Dialect::Sqlite).unwrap().sql(),
            "INSERT INTO \"kv\" (\"k\", \"v\") VALUES (?, ?) \
             ON CONFLICT (\"k\") DO UPDATE SET \"v\" = \"excluded\".\"v\""
        );
        // Targeted ON CONFLICT must fail closed on MySQL/MariaDB instead of silently dropping conflict targets.
        assert_eq!(
            targeted.render(Dialect::MySql).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            targeted.render(Dialect::MariaDb).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert!(
            targeted
                .render(Dialect::Mssql)
                .unwrap()
                .sql()
                .starts_with("MERGE INTO [kv] WITH (HOLDLOCK)")
        );

        let untargeted = Insert::into("kv")
            .columns(["k", "v"])
            .values(("a", 1_i64))
            .on_duplicate_key_update_excluded(["v"]);
        assert_eq!(
            untargeted.render(Dialect::MySql).unwrap().sql(),
            "INSERT INTO `kv` (`k`, `v`) VALUES (?, ?) ON DUPLICATE KEY UPDATE `v` = VALUES(`v`)"
        );
        assert_eq!(
            untargeted.render(Dialect::MariaDb).unwrap().sql(),
            "INSERT INTO `kv` (`k`, `v`) VALUES (?, ?) ON DUPLICATE KEY UPDATE `v` = VALUES(`v`)"
        );
        assert_eq!(
            untargeted.render(Dialect::Postgres).unwrap_err().kind(),
            ErrorKind::Unsupported
        );

        let ignored = Insert::into("kv")
            .columns(["k", "v"])
            .values(("a", 1_i64))
            .insert_ignore();
        assert_eq!(
            ignored.render(Dialect::MySql).unwrap().sql(),
            "INSERT IGNORE INTO `kv` (`k`, `v`) VALUES (?, ?)"
        );

        let pg_returning = targeted.returning_all();
        assert!(pg_returning.render(Dialect::Postgres).is_ok());
        assert!(pg_returning.render(Dialect::Sqlite).is_ok());
        assert!(
            pg_returning
                .render(Dialect::Mssql)
                .unwrap()
                .sql()
                .ends_with("OUTPUT INSERTED.*;")
        );

        let maria_returning = untargeted.returning_all();
        assert!(maria_returning.render(Dialect::MariaDb).is_ok());
        assert_eq!(
            maria_returning.render(Dialect::MySql).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }

    #[test]
    fn unfiltered_update_and_delete_require_explicit_opt_in() {
        let upd = Update::table("t").set("a", 1_i64);
        let err = upd.render(Dialect::Postgres).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
        assert_eq!(
            err.reason(),
            Some(InvalidArgumentReason::MissingWhereClause)
        );
        assert_eq!(
            upd.clone()
                .unfiltered()
                .render(Dialect::Postgres)
                .unwrap()
                .sql(),
            "UPDATE \"t\" SET \"a\" = $1"
        );
        assert_eq!(
            upd.unfiltered()
                .render(Dialect::ClickHouse)
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );

        let del = Delete::from("t");
        assert_eq!(
            del.render(Dialect::Sqlite).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            del.where_expr(col!("id").eq(9_i64))
                .render(Dialect::Sqlite)
                .unwrap()
                .sql(),
            "DELETE FROM \"t\" WHERE (\"id\" = ?)"
        );
    }

    #[test]
    fn statement_and_expression_overrides_plus_identifier_escaping() {
        let q = Select::new()
            .select("evil\"`\\name]col")
            .from("t")
            .where_expr(Expr::by_dialect(
                Some(col!("x").in_list(Vec::<i64>::new())),
                vec![(
                    Dialect::Postgres,
                    Expr::raw("? = ANY(tags)", vec![Value::Text("rust".into())]),
                )],
            ))
            .override_raw(Dialect::ClickHouse, "SELECT 1", vec![]);

        let pg = q.render(Dialect::Postgres).unwrap();
        assert_eq!(
            pg.sql(),
            "SELECT \"evil\"\"`\\name]col\" FROM \"t\" WHERE ($1 = ANY(tags))"
        );
        assert_eq!(pg.parameters().len(), 1);

        assert_eq!(
            q.render(Dialect::Sqlite).unwrap().sql(),
            "SELECT \"evil\"\"`\\name]col\" FROM \"t\" WHERE (1 = 0)"
        );
        assert_eq!(
            q.render(Dialect::MySql).unwrap().sql(),
            "SELECT `evil\"``\\name]col` FROM `t` WHERE (1 = 0)"
        );
        assert_eq!(
            q.render(Dialect::Mssql).unwrap().sql(),
            "SELECT [evil\"`\\name]]col] FROM [t] WHERE (1 = 0)"
        );
        assert_eq!(q.render(Dialect::ClickHouse).unwrap().sql(), "SELECT 1");

        let ch_escape = Select::new()
            .select("a\\b`c")
            .from("t")
            .render(Dialect::ClickHouse)
            .unwrap();
        assert_eq!(ch_escape.sql(), "SELECT `a\\\\b\\`c` FROM `t`");
    }

    #[test]
    fn locks_nulls_order_and_typed_clickhouse_nulls() {
        let locked = Select::new()
            .select_all()
            .from("t")
            .lock(LockMode::ForShare);
        assert_eq!(
            locked.render(Dialect::Postgres).unwrap().sql(),
            "SELECT * FROM \"t\" FOR SHARE"
        );
        assert_eq!(
            locked.render(Dialect::MySql).unwrap().sql(),
            "SELECT * FROM `t` FOR SHARE"
        );
        assert_eq!(
            locked.render(Dialect::MariaDb).unwrap().sql(),
            "SELECT * FROM `t` LOCK IN SHARE MODE"
        );
        assert_eq!(
            locked.render(Dialect::Sqlite).unwrap_err().kind(),
            ErrorKind::Unsupported
        );

        let nulls = Select::new()
            .select_all()
            .from("t")
            .order_by(col!("a").asc().nulls_last());
        assert!(nulls.render(Dialect::Postgres).is_ok());
        assert!(nulls.render(Dialect::Sqlite).is_ok());
        assert_eq!(
            nulls.render(Dialect::MySql).unwrap_err().kind(),
            ErrorKind::Unsupported
        );

        let untyped_ch = Select::new()
            .select_expr(Expr::Param(Value::Null(DbType::Untyped)))
            .from("t");
        assert_eq!(
            untyped_ch.render(Dialect::ClickHouse).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );

        let typed_ch = Select::new()
            .select_expr(Option::<String>::None)
            .from("t")
            .render(Dialect::ClickHouse)
            .unwrap();
        assert_eq!(typed_ch.sql(), "SELECT {p1:Nullable(String)} FROM `t`");
    }

    #[test]
    fn identifiers_func_names_and_sticky_errors() {
        assert!(Ident::new("").is_err());
        assert!(Ident::new("bad\0id").is_err());
        assert!(Ident::new("bad\nid").is_err());
        assert!(Ident::new("a".repeat(129)).is_err());
        assert!(FunctionName::new("BAD()").is_err());
        assert!(FunctionName::new("1bad").is_err());
        assert!(Expr::func("BAD()", vec![]).is_err());
        assert!(Expr::func("pg_catalog.lower", vec![Expr::val("A")]).is_ok());

        let sticky = Select::new()
            .select("bad\nid")
            .from("t")
            .render(Dialect::Postgres)
            .unwrap_err();
        assert_eq!(sticky.kind(), ErrorKind::InvalidArgument);
        assert_eq!(
            sticky.reason(),
            Some(InvalidArgumentReason::InvalidIdentifier)
        );

        let arity_err = Insert::into("t")
            .columns(["a", "b"])
            .values((1_i64,))
            .render(Dialect::Postgres)
            .unwrap_err();
        assert_eq!(arity_err.kind(), ErrorKind::InvalidArgument);
        assert_eq!(
            arity_err.reason(),
            Some(InvalidArgumentReason::InsertArityMismatch)
        );
    }

    #[test]
    fn raw_fragment_rejects_semicolons_comments_and_mismatches() {
        for bad in [
            "1 = 1; DROP TABLE users",
            "1 = 1 -- trailing",
            "1 = 1 /* unclosed",
            "$1 = 1",
            "? = ?",
            "1) OR 1=1 OR (1",
            "(a + b",
            "a + b)",
        ] {
            let err = Select::new()
                .select("id")
                .from("t")
                .where_expr(raw(bad, vec![Value::I64(1)]))
                .render(Dialect::Postgres)
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidArgument, "sql `{bad}`");
        }
        // Zero-param balanced parentheses with ')' inside string literal/comment succeed.
        assert!(
            Select::new()
                .select("id")
                .from("t")
                .where_expr(raw("COALESCE(a, ')') = ?", vec![Value::I64(1)]))
                .render(Dialect::Postgres)
                .is_ok()
        );
        assert!(
            Select::new()
                .select("id")
                .from("t")
                .where_expr(raw(
                    "(a + ?) * 2 /* ) */ = ?",
                    vec![Value::I64(1), Value::I64(2)]
                ))
                .render(Dialect::Postgres)
                .is_ok()
        );
        // Unbalanced parentheses fail even when parameters are empty.
        for bad_zero in ["1) OR (1=1", "(1 = 1", "1 = 1)"] {
            let err = Select::new()
                .select("id")
                .from("t")
                .where_expr(raw(bad_zero, vec![]))
                .render(Dialect::Postgres)
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidArgument, "sql `{bad_zero}`");
        }
    }

    #[test]
    fn depth_limit_iterative_drop_and_redacted_debug() {
        let mut deep = val(1_i64);
        for _ in 0..140 {
            deep = deep.plus(1_i64);
        }
        let err = Select::new()
            .select_expr(deep)
            .from("t")
            .render(Dialect::Postgres)
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
        assert_eq!(err.reason(), Some(InvalidArgumentReason::ExpressionTooDeep));

        // 50,000 chained `where_expr` calls must render and drop without stack overflow.
        let mut wide = Select::new().select("id").from("t");
        for i in 0..50_000_i64 {
            wide = wide.where_expr(col!("n").gt(i));
        }
        let built = wide.render(Dialect::Postgres).unwrap();
        assert_eq!(built.parameters().len(), 50_000);
        let sqlite_too_many = wide.render(Dialect::Sqlite).unwrap_err();
        assert_eq!(sqlite_too_many.kind(), ErrorKind::InvalidArgument);
        assert_eq!(
            sqlite_too_many.reason(),
            Some(InvalidArgumentReason::TooManyParameters)
        );

        let expr = col!("secret_col").eq("super-secret-value");
        let built_secret = Select::new()
            .select("id")
            .from("users")
            .where_expr(expr.clone())
            .render(Dialect::Postgres)
            .unwrap();
        let param = Parameter::text("super-secret-value");
        assert!(!format!("{expr:?}").contains("super-secret-value"));
        assert!(!format!("{built_secret:?}").contains("super-secret-value"));
        assert!(!format!("{built_secret:?}").contains("SELECT"));
        assert!(!format!("{param:?}").contains("super-secret-value"));
    }

    #[test]
    fn macros_and_arithmetic_bitwise_subquery_helpers() {
        let q = Select::new()
            .select((
                qcol!("u", "id"),
                (col!("score") + 10_i64).as_(ident!("next_score")),
            ))
            .from(tbl!("users").as_("u"))
            .where_expr(col!("flags").bit_and(0b11_i64).ne(0_i64))
            .where_expr(col!("org_id").in_subquery(Select::new().select("id").from("orgs")));

        let pg = q.render(Dialect::Postgres).unwrap();
        assert_eq!(
            pg.sql(),
            "SELECT \"u\".\"id\", (\"score\" + $1) AS \"next_score\" \
             FROM \"users\" AS \"u\" \
             WHERE (((\"flags\" & $2) <> $3) AND (\"org_id\" IN (SELECT \"id\" FROM \"orgs\")))"
        );
        let ch = q.render(Dialect::ClickHouse).unwrap();
        assert!(ch.sql().contains("bitAnd(`flags`, {p2:Int64})"));
    }

    #[test]
    fn named_insert_set_row_macro_and_upsert() {
        // Single-row named insert omitting auto-generated `id`, with `set_opt` and `set_null`
        let single = Insert::into("users")
            .set("name", "Ada")
            .set_opt("nick", Some("ada_l"))
            .set_opt("bio", Option::<&str>::None)
            .set_null("deleted_at")
            .set("active", true)
            .returning("id");
        let pg = single.render(Dialect::Postgres).unwrap();
        assert_eq!(
            pg.sql(),
            "INSERT INTO \"users\" (\"name\", \"nick\", \"deleted_at\", \"active\") \
             VALUES ($1, $2, NULL, $3) RETURNING \"id\""
        );
        assert_eq!(pg.parameters().len(), 3);

        // Multi-row named insert with `row!`, bare `null`, keyword column literal, and out-of-order keys
        let bulk = Insert::into("users")
            .rows([
                row! { id: 1_i64, name: "Ada", nick: "ada_l", "type": "admin", },
                row! { "type": "member", nick: null, id: 2_i64, name: "Grace" },
            ])
            .upsert(["id"], ["nick", "type"])
            .returning(["id", "nick"]);
        let pg_bulk = bulk.render(Dialect::Postgres).unwrap();
        assert_eq!(
            pg_bulk.sql(),
            "INSERT INTO \"users\" (\"id\", \"name\", \"nick\", \"type\") \
             VALUES ($1, $2, $3, $4), ($5, $6, NULL, $7) \
             ON CONFLICT (\"id\") DO UPDATE SET \"nick\" = \"excluded\".\"nick\", \"type\" = \"excluded\".\"type\" \
             RETURNING \"id\", \"nick\""
        );
        assert_eq!(pg_bulk.parameters().len(), 7);
        assert_eq!(
            pg_bulk.parameters()[4].value(),
            &Value::I64(2),
            "out-of-order row keys must align to first row column order"
        );
        assert_eq!(
            pg_bulk.parameters()[5].value(),
            &Value::Text("Grace".into())
        );
        assert_eq!(
            pg_bulk.parameters()[6].value(),
            &Value::Text("member".into())
        );

        // Bare `null` works on ClickHouse too (renders literal NULL without untyped placeholder)
        let ch_ins =
            Insert::into("events").rows([row! { name: "boot", note: null, code: null_i64() }]);
        let ch_built = ch_ins.render(Dialect::ClickHouse).unwrap();
        assert_eq!(
            ch_built.sql(),
            "INSERT INTO `events` (`name`, `note`, `code`) VALUES ({p1:String}, NULL, {p2:Nullable(Int64)})"
        );

        // `upsert` fails closed on MySQL (no targeted ON CONFLICT)
        assert_eq!(
            bulk.render(Dialect::MySql).unwrap_err().kind(),
            ErrorKind::Unsupported
        );

        // Error cases: empty row!, duplicate column in row!, mismatched keys, mixing set + values
        let empty_err = Insert::into("users")
            .row(row! {})
            .render(Dialect::Postgres)
            .unwrap_err();
        assert_eq!(
            empty_err.reason(),
            Some(InvalidArgumentReason::InsertArityMismatch)
        );

        let dup_row_err = Insert::into("users")
            .row(row! { name: "Ada", name: "Grace" })
            .render(Dialect::Postgres)
            .unwrap_err();
        assert_eq!(dup_row_err.kind(), ErrorKind::InvalidArgument);

        let mismatch_err = Insert::into("users")
            .rows([
                row! { name: "Ada", nick: "ada_l" },
                row! { name: "Grace", typo: null },
            ])
            .render(Dialect::Postgres)
            .unwrap_err();
        assert_eq!(
            mismatch_err.reason(),
            Some(InvalidArgumentReason::InsertArityMismatch)
        );

        let dup_set_err = Insert::into("users")
            .set("name", "Ada")
            .set("name", "Grace")
            .render(Dialect::Postgres)
            .unwrap_err();
        assert_eq!(dup_set_err.kind(), ErrorKind::InvalidArgument);

        let mixed_err = Insert::into("users")
            .columns(["name"])
            .set("name", "Ada")
            .render(Dialect::Postgres)
            .unwrap_err();
        assert_eq!(
            mixed_err.reason(),
            Some(InvalidArgumentReason::InsertArityMismatch)
        );

        // Redacted Debug on NamedRow
        let secret_row = row! { token: "super-secret-token" };
        assert!(!format!("{secret_row:?}").contains("super-secret-token"));
    }

    #[test]
    fn where_order_and_update_shortcuts() {
        let ids: &[i64] = &[1, 2, 3];
        let u = tbl!("users").as_("u");
        let q = Select::from_table(u.clone())
            .select(["id", "name"])
            .where_eq(u.col("active"), true)
            .where_ne("role", "guest")
            .where_ge("age", 18_i64)
            .where_in("id", ids)
            .where_ilike("name", "%ada%")
            .where_null("deleted_at")
            .where_not_null("email")
            .where_eq_opt("org_id", Some(42_i64))
            .where_eq_opt("team_id", Option::<i64>::None)
            .order_desc(u.col("id"))
            .order_asc("name")
            .limit(10);

        let pg = q.render(Dialect::Postgres).unwrap();
        assert_eq!(
            pg.sql(),
            "SELECT \"id\", \"name\" FROM \"users\" AS \"u\" \
             WHERE ((\"u\".\"active\" = $1) AND (\"role\" <> $2) AND (\"age\" >= $3) \
             AND (\"id\" IN ($4, $5, $6)) AND (\"name\" ILIKE $7) AND (\"deleted_at\" IS NULL) \
             AND (\"email\" IS NOT NULL) AND (\"org_id\" = $8)) \
             ORDER BY \"u\".\"id\" DESC, \"name\" ASC LIMIT 10"
        );
        assert_eq!(pg.parameters().len(), 8);

        let upd = Update::table("users")
            .set_opt("name", Some("Ada Lovelace"))
            .set_opt("bio", Option::<&str>::None)
            .set_null("nick")
            .set_typed_null("avatar", DbType::Bytes)
            .where_eq("id", 1_i64);
        let pg_upd = upd.render(Dialect::Postgres).unwrap();
        assert_eq!(
            pg_upd.sql(),
            "UPDATE \"users\" SET \"name\" = $1, \"nick\" = NULL, \"avatar\" = $2 WHERE (\"id\" = $3)"
        );
        assert_eq!(pg_upd.parameters().len(), 3);

        let del = Delete::from("users")
            .where_not_in("id", [1_i64, 2_i64])
            .where_lt("score", 10_i64)
            .where_le("retries", 5_i64)
            .where_gt("age", 0_i64)
            .where_like("email", "%@example.com");
        let pg_del = del.render(Dialect::Postgres).unwrap();
        assert_eq!(
            pg_del.sql(),
            "DELETE FROM \"users\" WHERE ((\"id\" NOT IN ($1, $2)) AND (\"score\" < $3) \
             AND (\"retries\" <= $4) AND (\"age\" > $5) AND (\"email\" LIKE $6))"
        );

        // Prelude typed-null helpers produce typed Null values
        assert_eq!(null(), Expr::Null);
        assert_eq!(null_text(), Expr::typed_null(DbType::Text));
        assert_eq!(null_i64(), Expr::typed_null(DbType::I64));
        assert_eq!(null_f64(), Expr::typed_null(DbType::F64));
        assert_eq!(null_bool(), Expr::typed_null(DbType::Bool));
        assert_eq!(null_bytes(), Expr::typed_null(DbType::Bytes));
    }

    #[test]
    fn bitand_bitor_operators_and_savepoint_sql() {
        use super::prelude::*;
        let pred = col("a").eq(1_i64) & (col("b").eq(2_i64) | !col("c").is_null());
        let sql = Select::from_table("t")
            .select_all()
            .where_expr(pred)
            .render(Dialect::Postgres)
            .unwrap();
        assert_eq!(
            sql.sql(),
            "SELECT * FROM \"t\" WHERE ((\"a\" = $1) AND ((\"b\" = $2) OR (NOT (\"c\" IS NULL))))"
        );

        let sp = Ident::new("sp_1").unwrap();
        assert_eq!(
            savepoint_statements(Dialect::Postgres, &sp).unwrap(),
            (
                "SAVEPOINT \"sp_1\"".to_owned(),
                Some("RELEASE SAVEPOINT \"sp_1\"".to_owned()),
                "ROLLBACK TO SAVEPOINT \"sp_1\"".to_owned(),
            )
        );
        assert_eq!(
            savepoint_statements(Dialect::MySql, &sp).unwrap(),
            (
                "SAVEPOINT `sp_1`".to_owned(),
                Some("RELEASE SAVEPOINT `sp_1`".to_owned()),
                "ROLLBACK TO SAVEPOINT `sp_1`".to_owned(),
            )
        );
        assert_eq!(
            savepoint_statements(Dialect::Mssql, &sp).unwrap(),
            (
                "SAVE TRANSACTION [sp_1]".to_owned(),
                None,
                "ROLLBACK TRANSACTION [sp_1]".to_owned(),
            )
        );
        assert_eq!(
            savepoint_statements(Dialect::ClickHouse, &sp)
                .unwrap_err()
                .kind(),
            crate::ErrorKind::Unsupported
        );
        let uniq = crate::DbError::constraint(crate::ConstraintKind::Unique);
        assert_eq!(uniq.kind(), crate::ErrorKind::Constraint);
        assert_eq!(uniq.constraint_kind(), Some(crate::ConstraintKind::Unique));
        assert_eq!(uniq.to_string(), "database constraint failed (Unique)");

        // M25: SQLite family renders LIMIT -1 OFFSET n when offset is set without limit.
        for dialect in [Dialect::Sqlite, Dialect::LibSql, Dialect::D1] {
            let built = Select::from_table("t")
                .select("id")
                .offset(20)
                .render(dialect)
                .unwrap();
            assert_eq!(built.sql(), "SELECT \"id\" FROM \"t\" LIMIT -1 OFFSET 20");
        }
    }

    #[test]
    fn builder_security_and_stack_guards() {
        assert_eq!(Dialect::Mssql.max_parameters(), Some(2_098));

        // Savepoint per-dialect length caps.
        let sp32 = Ident::new("a".repeat(32)).unwrap();
        let sp33 = Ident::new("a".repeat(33)).unwrap();
        assert!(savepoint_statements(Dialect::Mssql, &sp32).is_ok());
        assert_eq!(
            savepoint_statements(Dialect::Mssql, &sp33)
                .unwrap_err()
                .reason(),
            Some(InvalidArgumentReason::InvalidIdentifier)
        );
        let sp63 = Ident::new("a".repeat(63)).unwrap();
        let sp64 = Ident::new("a".repeat(64)).unwrap();
        assert!(savepoint_statements(Dialect::Postgres, &sp63).is_ok());
        assert!(savepoint_statements(Dialect::Postgres, &sp64).is_err());
        assert!(savepoint_statements(Dialect::MySql, &sp64).is_ok());
        let sp65 = Ident::new("a".repeat(65)).unwrap();
        assert!(savepoint_statements(Dialect::MySql, &sp65).is_err());

        // Trivially-true WHERE predicates cannot bypass MissingWhereClause on UPDATE/DELETE.
        for pred in [
            Expr::val(true),
            Expr::val(1_i64).eq(1_i64),
            Expr::raw("1 = 1", Vec::new()),
            Expr::And(Vec::new()),
        ] {
            let err = Update::table("users")
                .set("active", false)
                .where_expr(pred.clone())
                .render(Dialect::Postgres)
                .unwrap_err();
            assert_eq!(
                err.reason(),
                Some(InvalidArgumentReason::MissingWhereClause)
            );
            let del_err = Delete::from("users")
                .where_expr(pred)
                .render(Dialect::Postgres)
                .unwrap_err();
            assert_eq!(
                del_err.reason(),
                Some(InvalidArgumentReason::MissingWhereClause)
            );
        }

        // Dialect override mismatch & post-override where_expr fail closed.
        let mysql_built = BuiltQuery::new(Dialect::MySql, "SELECT 1".to_owned(), Vec::new());
        let mismatch = Select::from_table("users")
            .select("id")
            .override_dialect(Dialect::Postgres, mysql_built)
            .render(Dialect::Postgres)
            .unwrap_err();
        assert_eq!(mismatch.kind(), crate::ErrorKind::InvalidArgument);

        let pg_built = BuiltQuery::new(Dialect::Postgres, "SELECT 1".to_owned(), Vec::new());
        let after_override = Select::from_table("users")
            .select("id")
            .override_dialect(Dialect::Postgres, pg_built)
            .where_eq("id", 1_i64)
            .render(Dialect::Postgres)
            .unwrap_err();
        assert_eq!(after_override.kind(), crate::ErrorKind::InvalidArgument);

        // Wide Insert::row (> 8 columns) aligns properly.
        let row1 = crate::query::NamedRow::new()
            .set("c1", 1_i64)
            .set("c2", 2_i64)
            .set("c3", 3_i64)
            .set("c4", 4_i64)
            .set("c5", 5_i64)
            .set("c6", 6_i64)
            .set("c7", 7_i64)
            .set("c8", 8_i64)
            .set("c9", 9_i64)
            .set("c10", 10_i64);
        let row2 = crate::query::NamedRow::new()
            .set("c10", 20_i64)
            .set("c9", 19_i64)
            .set("c8", 18_i64)
            .set("c7", 17_i64)
            .set("c6", 16_i64)
            .set("c5", 15_i64)
            .set("c4", 14_i64)
            .set("c3", 13_i64)
            .set("c2", 12_i64)
            .set("c1", 11_i64);
        let wide_ins = Insert::into("wide")
            .row(row1)
            .row(row2)
            .render(Dialect::Postgres)
            .unwrap();
        assert_eq!(wide_ins.parameters().len(), 20);

        // Deeply nested Select UNION chain drops iteratively without stack overflow.
        let mut deep = Select::from_table("t").select("id");
        for _ in 0..2_000 {
            let next = Select::from_table("t").select("id");
            deep = deep.union_all(next);
        }
        drop(deep);
    }

    #[test]
    fn empty_in_and_duplicate_columns_fail_closed() {
        // 1. Empty IN () still validates left-hand expression before collapsing to (1 = 0)/(1 = 1).
        let bad_in = Select::new()
            .select("id")
            .from("users")
            .where_expr(raw("a = ?", vec![]).in_list(Vec::<i64>::new()))
            .render(Dialect::Postgres)
            .unwrap_err();
        assert_eq!(
            bad_in.reason(),
            Some(InvalidArgumentReason::RawPlaceholderMismatch)
        );

        let mut deep_lhs = val(1_i64);
        for _ in 0..140 {
            deep_lhs = deep_lhs.plus(1_i64);
        }
        let deep_in = Select::new()
            .select("id")
            .from("users")
            .where_expr(deep_lhs.in_list(Vec::<i64>::new()))
            .render(Dialect::Postgres)
            .unwrap_err();
        assert_eq!(
            deep_in.reason(),
            Some(InvalidArgumentReason::ExpressionTooDeep)
        );

        let valid_empty_in = Select::new()
            .select("id")
            .from("users")
            .where_expr(col!("id").in_list(Vec::<i64>::new()))
            .where_expr(col!("id").not_in_list(Vec::<i64>::new()))
            .render(Dialect::Postgres)
            .unwrap();
        assert_eq!(
            valid_empty_in.sql(),
            "SELECT \"id\" FROM \"users\" WHERE ((1 = 0) AND (1 = 1))"
        );

        // 2. Duplicate columns and silent overwrites fail closed.
        assert_eq!(
            Insert::into("users")
                .columns(["id", "id"])
                .values((1_i64, 2_i64))
                .render(Dialect::Postgres)
                .unwrap_err()
                .kind(),
            crate::ErrorKind::InvalidArgument
        );
        assert_eq!(
            Insert::into("users")
                .set("name", "Ada")
                .columns(["email"])
                .render(Dialect::Postgres)
                .unwrap_err()
                .kind(),
            crate::ErrorKind::InvalidArgument
        );
        assert_eq!(
            Insert::into("users")
                .columns(["name"])
                .columns(["email"])
                .values(["ada@example.com"])
                .render(Dialect::Postgres)
                .unwrap_err()
                .kind(),
            crate::ErrorKind::InvalidArgument
        );
        assert_eq!(
            Update::table("users")
                .set("name", "Ada")
                .set("name", "Grace")
                .where_eq("id", 1_i64)
                .render(Dialect::Postgres)
                .unwrap_err()
                .kind(),
            crate::ErrorKind::InvalidArgument
        );
    }

    #[test]
    fn compound_union_and_exists_guards() {
        // 3. Compound SELECT (UNION) precedence & dialect safety guards.
        let rhs_cte = Select::new().select("id").from("a").union(
            Select::new()
                .with_cte("c", Select::new().select("id").from("b"))
                .select("id")
                .from("c"),
        );
        for d in [
            Dialect::Postgres,
            Dialect::MySql,
            Dialect::MariaDb,
            Dialect::Sqlite,
        ] {
            assert_eq!(
                rhs_cte.render(d).unwrap_err().kind(),
                crate::ErrorKind::Unsupported
            );
        }

        let rhs_limit = Select::new().select("id").from("a").union(
            Select::new()
                .select("id")
                .from("b")
                .order_desc("id")
                .limit(1),
        );
        for d in [Dialect::Sqlite, Dialect::LibSql, Dialect::D1] {
            assert_eq!(
                rhs_limit.render(d).unwrap_err().kind(),
                crate::ErrorKind::Unsupported
            );
        }
        let pg_union = rhs_limit.render(Dialect::Postgres).unwrap();
        assert_eq!(
            pg_union.sql(),
            "(SELECT \"id\" FROM \"a\") UNION (SELECT \"id\" FROM \"b\" ORDER BY \"id\" DESC LIMIT 1)"
        );

        let mssql_compound_unordered = Select::new()
            .select("id")
            .from("a")
            .union(Select::new().select("id").from("b"))
            .limit(5);
        assert_eq!(
            mssql_compound_unordered
                .render(Dialect::Mssql)
                .unwrap_err()
                .kind(),
            crate::ErrorKind::Unsupported
        );
        let mssql_compound_ordered = mssql_compound_unordered.order_asc("id");
        let built_mssql = mssql_compound_ordered.render(Dialect::Mssql).unwrap();
        assert_eq!(
            built_mssql.sql(),
            "(SELECT [id] FROM [a]) UNION (SELECT [id] FROM [b]) ORDER BY [id] ASC OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY"
        );

        // 4. Select::render_exists_with clamps LIMIT 1 and replaces simple projections with 1.
        let simple = Select::from_table("users")
            .select(["id", "name"])
            .where_eq("id", 7_i64)
            .limit(25);
        let exists_sql = simple
            .render_exists_with(super::dialect_for(Dialect::Postgres))
            .unwrap();
        assert_eq!(
            exists_sql.sql(),
            "SELECT 1 FROM \"users\" WHERE (\"id\" = $1) LIMIT 1"
        );
        assert_eq!(exists_sql.parameters().len(), 1);

        let zero_limit = Select::from_table("users")
            .select("id")
            .limit(0)
            .render_exists_with(super::dialect_for(Dialect::Postgres))
            .unwrap();
        assert_eq!(zero_limit.sql(), "SELECT 1 FROM \"users\" LIMIT 0");

        let agg = Select::from_table("users")
            .select_expr(Expr::count_all())
            .render_exists_with(super::dialect_for(Dialect::Postgres))
            .unwrap();
        assert_eq!(agg.sql(), "SELECT COUNT(*) FROM \"users\" LIMIT 1");

        let bad_proj = Select::from_table("users")
            .select("bad\0col")
            .render_exists_with(super::dialect_for(Dialect::Postgres))
            .unwrap_err();
        assert_eq!(
            bad_proj.reason(),
            Some(InvalidArgumentReason::InvalidIdentifier)
        );
    }

    #[test]
    fn mssql_insert_renders_output_inserted_when_no_conflict() {
        let star = Insert::into("users")
            .row(NamedRow::new().set("email", "ada@example.com"))
            .returning_all();
        let rendered_star = star.render(Dialect::Mssql).unwrap();
        assert_eq!(
            rendered_star.sql(),
            "INSERT INTO [users] ([email]) OUTPUT INSERTED.* VALUES (@P1)"
        );

        let cols = Insert::into("users")
            .row(NamedRow::new().set("email", "ada@example.com"))
            .returning([
                SelectItem::from(col("id")),
                col("email").alias("addr").unwrap(),
            ]);
        let rendered_cols = cols.render(Dialect::Mssql).unwrap();
        assert_eq!(
            rendered_cols.sql(),
            "INSERT INTO [users] ([email]) OUTPUT INSERTED.[id], INSERTED.[email] AS [addr] VALUES (@P1)"
        );

        let expr_err = Insert::into("users")
            .row(NamedRow::new().set("email", "ada@example.com"))
            .returning(Expr::count_all())
            .render(Dialect::Mssql)
            .unwrap_err();
        assert_eq!(expr_err.kind(), ErrorKind::Unsupported);
    }
}

//! Direct fluent query builders bound to a [`Pool`], [`Session`], or [`Transaction`].
//!
//! These builders compose a single ergonomic chain from table selection to `.await`:
//!
//! ```rust,no_run
//! use neotales_dbapi::{DbError, Pool};
//! use neotales_dbapi::query::prelude::*;
//!
//! async fn create_and_fetch(pool: &dyn Pool) -> Result<Vec<(i64, String)>, DbError> {
//!     let _id: i64 = pool
//!         .insert_into("users")
//!         .set("name", "Ada")
//!         .set("active", true)
//!         .returning("id")
//!         .scalar_as()
//!         .await?;
//!
//!     pool.from("users")
//!         .select(["id", "name"])
//!         .where_eq("active", true)
//!         .order_desc("id")
//!         .limit(20)
//!         .all_as()
//!         .await
//! }
//! ```

use std::{fmt, time::Duration};

use crate::{
    DbError, DbType, Dialect, ErrorKind, FromRow, FromValue, Parameter, Pool, QueryOptions,
    QueryRunnerConfig, QuerySetting, ReplaySafety, Row, RowLimit, Session, TimeoutSetting,
    Transaction, Value,
};

use super::{
    BuiltQuery, Delete, Expr, Insert, IntoColumnExpr, IntoExpr, IntoExprList, IntoIdent,
    IntoOrderBy, IntoRow, IntoSelectList, IntoTableRef, JoinKind, LockMode, NamedRow, Query,
    Select, SelectItem, Update,
};

pub(crate) enum QueryTarget<'a, 'session> {
    Pool(&'a dyn Pool),
    Session(&'a mut dyn Session),
    Tx(&'a mut (dyn Transaction<'session> + 'session)),
    Executor(&'a mut dyn crate::Executor),
}

impl QueryTarget<'_, '_> {
    pub(crate) fn dialect(&self) -> Option<Dialect> {
        match self {
            Self::Pool(pool) => pool.dialect(),
            Self::Session(session) => session.dialect(),
            Self::Tx(tx) => tx.dialect(),
            Self::Executor(db) => db.dialect(),
        }
    }

    #[allow(dead_code)]
    async fn execute(self, sql: &str, options: QueryOptions) -> Result<u64, DbError> {
        match self {
            Self::Pool(pool) => pool.execute_async(sql, options).await,
            Self::Session(session) => session.execute_async(sql, options).await,
            Self::Tx(tx) => tx.execute_async(sql, options).await,
            Self::Executor(db) => db.execute_async(sql, options).await,
        }
    }

    pub(crate) async fn all(self, sql: &str, options: QueryOptions) -> Result<Vec<Row>, DbError> {
        match self {
            Self::Pool(pool) => pool.fetch_all_async(sql, options).await,
            Self::Session(session) => session.fetch_all_async(sql, options).await,
            Self::Tx(tx) => tx.fetch_all_async(sql, options).await,
            Self::Executor(db) => db.fetch_all_async(sql, options).await,
        }
    }

    pub(crate) async fn fetch_all(
        self,
        sql: &str,
        options: QueryOptions,
    ) -> Result<Vec<Row>, DbError> {
        self.all(sql, options).await
    }

    pub(crate) async fn fetch_all_mut(
        &mut self,
        sql: &str,
        options: QueryOptions,
    ) -> Result<Vec<Row>, DbError> {
        match self {
            Self::Pool(pool) => pool.fetch_all_async(sql, options).await,
            Self::Session(session) => session.fetch_all_async(sql, options).await,
            Self::Tx(tx) => tx.fetch_all_async(sql, options).await,
            Self::Executor(db) => db.fetch_all_async(sql, options).await,
        }
    }

    async fn first(self, sql: &str, options: QueryOptions) -> Result<Option<Row>, DbError> {
        match self {
            Self::Pool(pool) => pool.fetch_first_async(sql, options).await,
            Self::Session(session) => session.fetch_first_async(sql, options).await,
            Self::Tx(tx) => tx.fetch_first_async(sql, options).await,
            Self::Executor(db) => db.fetch_first_async(sql, options).await,
        }
    }

    async fn one(self, sql: &str, options: QueryOptions) -> Result<Row, DbError> {
        match self {
            Self::Pool(pool) => pool.fetch_one_async(sql, options).await,
            Self::Session(session) => session.fetch_one_async(sql, options).await,
            Self::Tx(tx) => tx.fetch_one_async(sql, options).await,
            Self::Executor(db) => db.fetch_one_async(sql, options).await,
        }
    }

    async fn scalar(self, sql: &str, options: QueryOptions) -> Result<Value, DbError> {
        match self {
            Self::Pool(pool) => pool.fetch_scalar_async(sql, options).await,
            Self::Session(session) => session.fetch_scalar_async(sql, options).await,
            Self::Tx(tx) => tx.fetch_scalar_async(sql, options).await,
            Self::Executor(db) => db
                .fetch_one_async(sql, options)
                .await?
                .value_ref_at(0)
                .cloned(),
        }
    }
}

macro_rules! fluent_config_methods {
    () => {
        /// Overrides the timeout for this query execution.
        pub fn timeout(mut self, timeout: Duration) -> Self {
            self.config.timeout = TimeoutSetting::Set(timeout);
            self
        }

        /// Disables timeouts for this query execution.
        pub fn no_timeout(mut self) -> Self {
            self.config.timeout = TimeoutSetting::Disabled;
            self
        }

        /// Overrides the fetch row/byte/set/column limit (`RowLimit`) for this query execution.
        pub fn row_limit(mut self, limit: RowLimit) -> Self {
            self.config.limit = Some(limit);
            self
        }

        /// Marks this query explicitly safe to replay if the pool retry policy permits retries.
        pub fn replay_safe(mut self) -> Self {
            self.config.replay_safety = ReplaySafety::ExplicitlyReplaySafe;
            self
        }

        /// Controls telemetry emission for this query execution.
        pub fn telemetry(mut self, setting: QuerySetting) -> Self {
            self.config.telemetry = setting;
            self
        }

        /// Controls SQL capture for telemetry on this query execution.
        pub fn sql_capture(mut self, setting: QuerySetting) -> Self {
            self.config.sql_capture = setting;
            self
        }
    };
}

macro_rules! fluent_where_methods {
    () => {
        /// Conjoins a nonempty OR group without widening earlier constraints.
        pub fn where_any(mut self, predicates: impl IntoExprList) -> Self {
            self.query = self.query.where_any(predicates);
            self
        }

        /// Conjoins an inclusive range.
        pub fn where_between(
            mut self,
            column: impl IntoColumnExpr,
            low: impl IntoExpr,
            high: impl IntoExpr,
        ) -> Self {
            self.query = self.query.where_between(column, low, high);
            self
        }

        /// Conjoins an excluded inclusive range.
        pub fn where_not_between(
            mut self,
            column: impl IntoColumnExpr,
            low: impl IntoExpr,
            high: impl IntoExpr,
        ) -> Self {
            self.query = self.query.where_not_between(column, low, high);
            self
        }

        /// Adds a `WHERE` predicate (conjoining multiple calls with flat `AND`).
        pub fn where_expr(mut self, predicate: impl IntoExpr) -> Self {
            self.query = self.query.where_expr(predicate);
            self
        }

        /// Alias for [`Self::where_expr`].
        pub fn filter(mut self, predicate: impl IntoExpr) -> Self {
            self.query = self.query.filter(predicate);
            self
        }

        /// Conditionally adds a `WHERE` predicate when `Some(...)`.
        pub fn filter_opt(mut self, predicate: Option<Expr>) -> Self {
            self.query = self.query.filter_opt(predicate);
            self
        }

        /// Adds `column = value` to the `WHERE` clause (conjoined with `AND`).
        pub fn where_eq(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.query = self.query.where_eq(column, value);
            self
        }

        /// Adds `column <> value` to the `WHERE` clause (conjoined with `AND`).
        pub fn where_ne(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.query = self.query.where_ne(column, value);
            self
        }

        /// Adds `column < value` to the `WHERE` clause (conjoined with `AND`).
        pub fn where_lt(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.query = self.query.where_lt(column, value);
            self
        }

        /// Adds `column <= value` to the `WHERE` clause (conjoined with `AND`).
        pub fn where_le(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.query = self.query.where_le(column, value);
            self
        }

        /// Adds `column > value` to the `WHERE` clause (conjoined with `AND`).
        pub fn where_gt(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.query = self.query.where_gt(column, value);
            self
        }

        /// Adds `column >= value` to the `WHERE` clause (conjoined with `AND`).
        pub fn where_ge(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.query = self.query.where_ge(column, value);
            self
        }

        /// Adds `column IN (values...)` to the `WHERE` clause (conjoined with `AND`).
        pub fn where_in(mut self, column: impl IntoColumnExpr, values: impl IntoExprList) -> Self {
            self.query = self.query.where_in(column, values);
            self
        }

        /// Adds `column NOT IN (values...)` to the `WHERE` clause (conjoined with `AND`).
        pub fn where_not_in(
            mut self,
            column: impl IntoColumnExpr,
            values: impl IntoExprList,
        ) -> Self {
            self.query = self.query.where_not_in(column, values);
            self
        }

        /// Adds `column LIKE pattern` to the `WHERE` clause (conjoined with `AND`).
        pub fn where_like(mut self, column: impl IntoColumnExpr, pattern: impl IntoExpr) -> Self {
            self.query = self.query.where_like(column, pattern);
            self
        }

        /// Adds a case-insensitive `LIKE` predicate to the `WHERE` clause.
        pub fn where_ilike(mut self, column: impl IntoColumnExpr, pattern: impl IntoExpr) -> Self {
            self.query = self.query.where_ilike(column, pattern);
            self
        }

        /// Adds `column IS NULL` to the `WHERE` clause (conjoined with `AND`).
        pub fn where_null(mut self, column: impl IntoColumnExpr) -> Self {
            self.query = self.query.where_null(column);
            self
        }

        /// Adds `column IS NOT NULL` to the `WHERE` clause (conjoined with `AND`).
        pub fn where_not_null(mut self, column: impl IntoColumnExpr) -> Self {
            self.query = self.query.where_not_null(column);
            self
        }

        /// Conditionally adds `column = value` when `Some(value)`; leaves the query unchanged
        /// when `None`.
        pub fn where_eq_opt<V: IntoExpr>(
            mut self,
            column: impl IntoColumnExpr,
            value: Option<V>,
        ) -> Self {
            self.query = self.query.where_eq_opt(column, value);
            self
        }
    };
}

macro_rules! fluent_fetch_terminals {
    () => {
        /// Renders the query for the bound target's dialect without executing it.
        ///
        /// # Errors
        /// Returns [`ErrorKind::Unsupported`] if the target has no dialect or uses an unsupported
        /// clause, or [`ErrorKind::InvalidArgument`] if the query fails validation.
        pub fn render(&self) -> Result<BuiltQuery, DbError> {
            let dialect = self
                .target
                .dialect()
                .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            self.query.render(dialect)
        }

        /// Renders and fetches all bounded rows.
        ///
        /// # Errors
        /// Returns rendering, unsupported-dialect, overflow, or provider errors.
        pub async fn all(self) -> Result<Vec<Row>, DbError> {
            let (sql, options) = self.config.build(self.target.dialect(), &self.query)?;
            self.target.all(&sql, options).await
        }

        /// Renders, fetches all bounded rows, and decodes each row as `T`.
        ///
        /// # Errors
        /// Returns rendering, unsupported-dialect, overflow, decode, or provider errors.
        pub async fn all_as<T: FromRow>(self) -> Result<Vec<T>, DbError> {
            Row::decode_all(&self.all().await?)
        }

        /// Renders and fetches at most the first row.
        ///
        /// # Errors
        /// Returns rendering, unsupported-dialect, overflow, or provider errors.
        pub async fn first(self) -> Result<Option<Row>, DbError> {
            let (sql, options) = self
                .config
                .build_first(self.target.dialect(), &self.query)?;
            self.target.first(&sql, options).await
        }

        /// Renders, fetches at most the first row, and decodes it as `T`.
        ///
        /// # Errors
        /// Returns rendering, unsupported-dialect, overflow, decode, or provider errors.
        pub async fn first_as<T: FromRow>(self) -> Result<Option<T>, DbError> {
            match self.first().await? {
                Some(row) => row.decode::<T>().map(Some),
                None => Ok(None),
            }
        }

        /// Renders and fetches the single required row.
        ///
        /// # Errors
        /// Returns `NoRows`, `TooManyRows`, rendering, or provider errors.
        pub async fn one(self) -> Result<Row, DbError> {
            let (sql, options) = self.config.build(self.target.dialect(), &self.query)?;
            self.target.one(&sql, options).await
        }

        /// Renders, fetches the single required row, and decodes it as `T`.
        ///
        /// # Errors
        /// Returns `NoRows`, `TooManyRows`, decode, rendering, or provider errors.
        pub async fn one_as<T: FromRow>(self) -> Result<T, DbError> {
            self.one().await?.decode::<T>()
        }

        /// Renders and fetches the first column of the single required row.
        ///
        /// # Errors
        /// Returns `NoRows`, `TooManyRows`, `Missing`, rendering, or provider errors.
        pub async fn scalar(self) -> Result<Value, DbError> {
            let (sql, options) = self.config.build(self.target.dialect(), &self.query)?;
            self.target.scalar(&sql, options).await
        }

        /// Renders, fetches, and decodes the first column of the single required row as `V`.
        ///
        /// # Errors
        /// Returns `NoRows`, `TooManyRows`, `Missing`, decode, rendering, or provider errors.
        pub async fn scalar_as<V: FromValue>(self) -> Result<V, DbError> {
            let value = self.scalar().await?;
            V::from_value(&value)
        }
    };
}

macro_rules! fluent_execute_terminal {
    () => {
        /// Renders and executes the statement, returning affected rows.
        ///
        /// # Errors
        /// Returns rendering, unsupported-dialect, validation, or provider errors.
        pub async fn execute(self) -> Result<u64, DbError> {
            let (sql, options) = self.config.build(self.target.dialect(), &self.query)?;
            options.validate_execute()?;
            self.target.execute(&sql, options).await
        }
    };
}

/// A trusted indexed SQL statement. Values are bound separately in 1-based index order.
/// Debug output never includes SQL or parameter values.
#[derive(Clone)]
pub struct IndexedSql {
    statement: String,
    parameters: Vec<Parameter>,
    error: Option<DbError>,
}

impl fmt::Debug for IndexedSql {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexedSql")
            .field("parameter_count", &self.parameters.len())
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl Query for IndexedSql {
    fn render_with(&self, dialect: &dyn super::SqlDialect) -> Result<BuiltQuery, DbError> {
        if let Some(error) = self.error {
            return Err(error);
        }
        let (sql, parameters) = crate::bind::compile(
            &self.statement,
            &crate::bind::Params::Indexed(&self.parameters),
            dialect.dialect(),
        )?
        .into_parts();
        Ok(BuiltQuery::new(dialect.dialect(), sql, parameters))
    }
}

/// Borrowed AST used by the inherent executor runner.
pub struct BorrowedQuery<'q>(pub(crate) &'q dyn Query);

impl fmt::Debug for BorrowedQuery<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BorrowedQuery").finish_non_exhaustive()
    }
}

impl Query for BorrowedQuery<'_> {
    fn render_with(&self, dialect: &dyn super::SqlDialect) -> Result<BuiltQuery, DbError> {
        self.0.render_with(dialect)
    }
    fn render_first_with(&self, dialect: &dyn super::SqlDialect) -> Result<BuiltQuery, DbError> {
        self.0.render_first_with(dialect)
    }
}

/// Bound runner that preserves the target's policy boundary (never acquires a pool lease).
#[must_use = "a runner does nothing until a terminal method is awaited"]
pub struct BoundQueryRunner<'a, 'session, Q: Query> {
    target: QueryTarget<'a, 'session>,
    query: Q,
    config: QueryRunnerConfig,
}

impl<Q: Query> fmt::Debug for BoundQueryRunner<'_, '_, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundQueryRunner")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<'a, 'session, Q: Query> BoundQueryRunner<'a, 'session, Q> {
    pub(crate) fn new(target: QueryTarget<'a, 'session>, query: Q) -> Self {
        Self {
            target,
            query,
            config: QueryRunnerConfig::default(),
        }
    }
    crate::runner_config_methods!();
    fluent_fetch_terminals!();
    fluent_execute_terminal!();
}

impl<'a, 'session> BoundQueryRunner<'a, 'session, IndexedSql> {
    pub(crate) fn sql(target: QueryTarget<'a, 'session>, statement: impl Into<String>) -> Self {
        Self::new(
            target,
            IndexedSql {
                statement: statement.into(),
                parameters: Vec::new(),
                error: None,
            },
        )
    }

    /// Appends the next indexed parameter. Conversion failures stick until render/dispatch.
    pub fn bind(mut self, value: impl super::IntoSqlParam) -> Self {
        match value.into_sql_param() {
            Ok(parameter) => self.query.parameters.push(parameter),
            Err(error) => {
                self.query.error.get_or_insert(error);
            }
        }
        self
    }
}

/// Fluent `SELECT` builder bound to a [`Pool`], [`Session`], or [`Transaction`].
#[must_use = "a select builder does nothing unless a terminal method like .all(), .all_as(), .first(), .one(), .exists(), or .count() is awaited"]
pub struct SelectBuilder<'a, 'session> {
    target: QueryTarget<'a, 'session>,
    query: Select,
    config: QueryRunnerConfig,
}

impl fmt::Debug for SelectBuilder<'_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SelectBuilder")
            .field("query", &self.query)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<'a, 'session> SelectBuilder<'a, 'session> {
    pub(crate) fn new(target: QueryTarget<'a, 'session>, table: impl IntoTableRef) -> Self {
        Self {
            target,
            query: Select::from_table(table),
            config: QueryRunnerConfig::default(),
        }
    }

    /// Borrows the underlying [`Select`] AST.
    #[must_use]
    pub const fn as_query(&self) -> &Select {
        &self.query
    }

    /// Consumes this builder and returns the underlying [`Select`] AST.
    #[must_use]
    pub fn into_query(self) -> Select {
        self.query
    }

    /// Prepends a `WITH` Common Table Expression.
    pub fn with_cte(mut self, name: impl IntoIdent, query: Select) -> Self {
        self.query = self.query.with_cte(name, query);
        self
    }

    /// Prepends a `WITH RECURSIVE` Common Table Expression.
    pub fn with_recursive_cte(mut self, name: impl IntoIdent, query: Select) -> Self {
        self.query = self.query.with_recursive_cte(name, query);
        self
    }

    /// Enables `SELECT DISTINCT`.
    pub const fn distinct(mut self) -> Self {
        self.query.distinct = true;
        self
    }

    /// Appends one or more projections (`"id"`, `["id", "name"]`, `("id", "name")`, or [`SelectItem`]).
    pub fn select(mut self, items: impl IntoSelectList) -> Self {
        self.query = self.query.select(items);
        self
    }

    /// Appends a [`SelectItem`].
    pub fn select_item(mut self, item: SelectItem) -> Self {
        self.query = self.query.select_item(item);
        self
    }

    /// Appends an unaliased expression to the projection list.
    pub fn select_expr(mut self, expr: impl IntoExpr) -> Self {
        self.query = self.query.select_expr(expr);
        self
    }

    /// Appends `*` to the projection list.
    pub fn select_all(mut self) -> Self {
        self.query = self.query.select_all();
        self
    }

    /// Appends `table.*` to the projection list.
    pub fn select_table_all(mut self, table: impl IntoIdent) -> Self {
        self.query = self.query.select_table_all(table);
        self
    }

    /// Appends a `JOIN` clause.
    pub fn join(mut self, kind: JoinKind, table: impl IntoTableRef, on: Option<Expr>) -> Self {
        self.query = self.query.join(kind, table, on);
        self
    }

    /// Appends an `INNER JOIN`.
    pub fn inner_join(mut self, table: impl IntoTableRef, on: impl IntoExpr) -> Self {
        self.query = self.query.inner_join(table, on);
        self
    }

    /// Appends a `LEFT JOIN`.
    pub fn left_join(mut self, table: impl IntoTableRef, on: impl IntoExpr) -> Self {
        self.query = self.query.left_join(table, on);
        self
    }

    /// Appends a `RIGHT JOIN`.
    pub fn right_join(mut self, table: impl IntoTableRef, on: impl IntoExpr) -> Self {
        self.query = self.query.right_join(table, on);
        self
    }

    /// Appends a `FULL OUTER JOIN`.
    pub fn full_join(mut self, table: impl IntoTableRef, on: impl IntoExpr) -> Self {
        self.query = self.query.full_join(table, on);
        self
    }

    /// Appends a `CROSS JOIN`.
    pub fn cross_join(mut self, table: impl IntoTableRef) -> Self {
        self.query = self.query.cross_join(table);
        self
    }

    fluent_where_methods!();

    /// Appends a `GROUP BY` expression.
    pub fn group_by(mut self, expr: impl IntoExpr) -> Self {
        self.query = self.query.group_by(expr);
        self
    }

    /// Appends multiple `GROUP BY` expressions.
    pub fn group_by_all<I, E>(mut self, exprs: I) -> Self
    where
        I: IntoIterator<Item = E>,
        E: IntoExpr,
    {
        self.query = self.query.group_by_all(exprs);
        self
    }

    /// Adds a `HAVING` predicate (conjoining multiple calls with flat `AND`).
    pub fn having(mut self, predicate: impl IntoExpr) -> Self {
        self.query = self.query.having(predicate);
        self
    }

    /// Appends an `ORDER BY` item (expressions default to `ASC`).
    pub fn order_by(mut self, order: impl IntoOrderBy) -> Self {
        self.query = self.query.order_by(order);
        self
    }

    /// Appends multiple `ORDER BY` items.
    pub fn order_by_all<I, O>(mut self, orders: I) -> Self
    where
        I: IntoIterator<Item = O>,
        O: IntoOrderBy,
    {
        self.query = self.query.order_by_all(orders);
        self
    }

    /// Appends `ORDER BY column ASC`.
    pub fn order_asc(mut self, column: impl IntoColumnExpr) -> Self {
        self.query = self.query.order_asc(column);
        self
    }

    /// Appends `ORDER BY column DESC`.
    pub fn order_desc(mut self, column: impl IntoColumnExpr) -> Self {
        self.query = self.query.order_desc(column);
        self
    }

    /// Sets SQL `LIMIT`. To override the DBAPI fetch `RowLimit` byte/row cap, use [`Self::row_limit`].
    pub const fn limit(mut self, limit: u64) -> Self {
        self.query.limit = Some(limit);
        self
    }

    /// Sets SQL `OFFSET`.
    pub const fn offset(mut self, offset: u64) -> Self {
        self.query.offset = Some(offset);
        self
    }

    /// Sets both SQL `LIMIT` and `OFFSET` in one call.
    pub const fn page(mut self, limit: u64, offset: u64) -> Self {
        self.query.limit = Some(limit);
        self.query.offset = Some(offset);
        self
    }

    /// Sets row locking mode (`FOR UPDATE`, etc.).
    pub const fn lock(mut self, lock: LockMode) -> Self {
        self.query.lock = Some(lock);
        self
    }

    /// Combines with another `SELECT` via `UNION`.
    pub fn union(mut self, other: Select) -> Self {
        self.query = self.query.union(other);
        self
    }

    /// Combines with another `SELECT` via `UNION ALL`.
    pub fn union_all(mut self, other: Select) -> Self {
        self.query = self.query.union_all(other);
        self
    }

    /// Combines with another `SELECT` via `INTERSECT`.
    pub fn intersect(mut self, other: Select) -> Self {
        self.query = self.query.intersect(other);
        self
    }

    /// Combines with another `SELECT` via `EXCEPT`.
    pub fn except(mut self, other: Select) -> Self {
        self.query = self.query.except(other);
        self
    }

    /// Registers a full statement override keyed by `built.dialect()`.
    pub fn override_with(mut self, built: BuiltQuery) -> Self {
        self.query = self.query.override_with(built);
        self
    }

    /// Registers a full statement override for a specific dialect.
    pub fn override_dialect(mut self, dialect: Dialect, built: BuiltQuery) -> Self {
        self.query = self.query.override_dialect(dialect, built);
        self
    }

    /// Registers a raw pre-built SQL + parameter override for a specific dialect.
    pub fn override_raw(
        mut self,
        dialect: Dialect,
        sql: impl Into<String>,
        parameters: Vec<Parameter>,
    ) -> Self {
        self.query = self.query.override_raw(dialect, sql, parameters);
        self
    }

    fluent_config_methods!();
    fluent_fetch_terminals!();

    /// Returns `true` if at least one matching row exists.
    ///
    /// Replaces simple projections with `1` and clamps `LIMIT 1` (preserving explicit `LIMIT 0`
    /// and compound/ordering semantics).
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub async fn exists(self) -> Result<bool, DbError> {
        let (sql, options) = self
            .config
            .build_exists(self.target.dialect(), &self.query)?;
        Ok(self.target.first(&sql, options).await?.is_some())
    }

    /// Runs `SELECT COUNT(*)` for this filtered table and returns the count as `i64`.
    ///
    /// Fails closed with [`ErrorKind::InvalidArgument`] if an explicit projection, `DISTINCT`,
    /// `GROUP BY`, `HAVING`, CTEs, row locking, `ORDER BY`, `LIMIT`, `OFFSET`, or set operation
    /// was already configured (in those cases, build the exact query with `.select(count_all())`
    /// or a subquery).
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`], rendering, decode, or provider errors.
    pub async fn count(mut self) -> Result<i64, DbError> {
        if !self.query.overrides.is_empty() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if !self.query.items.is_empty()
            || self.query.distinct
            || !self.query.ctes.is_empty()
            || !self.query.group_by.is_empty()
            || self.query.having.is_some()
            || !self.query.order_by.is_empty()
            || !self.query.set_ops.is_empty()
            || self.query.limit.is_some()
            || self.query.offset.is_some()
            || self.query.lock.is_some()
        {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        self.query = self.query.select_expr(Expr::count_all());
        self.scalar_as::<i64>().await
    }
}

/// Fluent `INSERT` builder bound to a [`Pool`], [`Session`], or [`Transaction`].
#[must_use = "an insert builder does nothing unless .execute() or a .returning(...) fetch method is awaited"]
pub struct InsertBuilder<'a, 'session> {
    target: QueryTarget<'a, 'session>,
    query: Insert,
    config: QueryRunnerConfig,
}

impl fmt::Debug for InsertBuilder<'_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InsertBuilder")
            .field("query", &self.query)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

/// Fluent conflict-resolution builder returned by [`InsertBuilder::on_conflict`].
#[must_use = "an insert conflict builder does nothing unless .do_nothing(), .do_update(), or .do_update_excluded() is called"]
pub struct InsertConflictBuilder<'a, 'session> {
    target: QueryTarget<'a, 'session>,
    inner: super::ConflictBuilder,
    config: QueryRunnerConfig,
}

impl fmt::Debug for InsertConflictBuilder<'_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InsertConflictBuilder")
            .field("inner", &self.inner)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<'a, 'session> InsertConflictBuilder<'a, 'session> {
    /// Updates conflicting rows only when the action predicate is true.
    pub fn do_update_where<K: IntoIdent, V: IntoExpr>(
        self,
        assignments: impl IntoIterator<Item = (K, V)>,
        predicate: Expr,
    ) -> InsertBuilder<'a, 'session> {
        InsertBuilder {
            target: self.target,
            query: self.inner.do_update_where(assignments, predicate),
            config: self.config,
        }
    }

    /// Copies incoming columns only when the action predicate is true.
    pub fn do_update_excluded_where<C: IntoIdent>(
        self,
        columns: impl IntoIterator<Item = C>,
        predicate: Expr,
    ) -> InsertBuilder<'a, 'session> {
        InsertBuilder {
            target: self.target,
            query: self.inner.do_update_excluded_where(columns, predicate),
            config: self.config,
        }
    }

    /// Emits `ON CONFLICT (target) DO NOTHING`.
    pub fn do_nothing(self) -> InsertBuilder<'a, 'session> {
        InsertBuilder {
            target: self.target,
            query: self.inner.do_nothing(),
            config: self.config,
        }
    }

    /// Emits `ON CONFLICT (target) DO UPDATE SET ...`.
    pub fn do_update<I, K, V>(self, assignments: I) -> InsertBuilder<'a, 'session>
    where
        I: IntoIterator<Item = (K, V)>,
        K: IntoIdent,
        V: IntoExpr,
    {
        InsertBuilder {
            target: self.target,
            query: self.inner.do_update(assignments),
            config: self.config,
        }
    }

    /// Shorthand for `col = excluded.col` across all `columns`.
    pub fn do_update_excluded<I, C>(self, columns: I) -> InsertBuilder<'a, 'session>
    where
        I: IntoIterator<Item = C>,
        C: IntoIdent,
    {
        InsertBuilder {
            target: self.target,
            query: self.inner.do_update_excluded(columns),
            config: self.config,
        }
    }
}

impl<'a, 'session> InsertBuilder<'a, 'session> {
    pub(crate) fn new(target: QueryTarget<'a, 'session>, table: impl IntoTableRef) -> Self {
        Self {
            target,
            query: Insert::into(table),
            config: QueryRunnerConfig::default(),
        }
    }

    /// Borrows the underlying [`Insert`] AST.
    #[must_use]
    pub const fn as_query(&self) -> &Insert {
        &self.query
    }

    /// Consumes this builder and returns the underlying [`Insert`] AST.
    #[must_use]
    pub fn into_query(self) -> Insert {
        self.query
    }

    /// Sets one `(column, value)` pair on a single-row `INSERT`.
    pub fn set(mut self, column: impl IntoIdent, expr: impl IntoExpr) -> Self {
        self.query = self.query.set(column, expr);
        self
    }

    /// Conditionally sets `(column, value)` on a single-row `INSERT` when `Some(value)`,
    /// omitting the column when `None` so database defaults apply.
    pub fn set_opt<V: IntoExpr>(mut self, column: impl IntoIdent, value: Option<V>) -> Self {
        self.query = self.query.set_opt(column, value);
        self
    }

    /// Sets `column` to literal SQL `NULL` on a single-row `INSERT`.
    pub fn set_null(mut self, column: impl IntoIdent) -> Self {
        self.query = self.query.set_null(column);
        self
    }

    /// Sets `column` to a typed bound `NULL` parameter on a single-row `INSERT`.
    pub fn set_typed_null(mut self, column: impl IntoIdent, db_type: DbType) -> Self {
        self.query = self.query.set_typed_null(column, db_type);
        self
    }

    /// Appends one named-column row (typically built with [`crate::row!`]).
    pub fn row(mut self, row: NamedRow) -> Self {
        self.query = self.query.row(row);
        self
    }

    /// Appends multiple named-column rows (typically built with [`crate::row!`]).
    pub fn rows<I>(mut self, rows: I) -> Self
    where
        I: IntoIterator<Item = NamedRow>,
    {
        self.query = self.query.rows(rows);
        self
    }

    /// Sets the target column list (for positional [`Self::values`] or enforcing column order).
    pub fn columns<I, C>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = C>,
        C: IntoIdent,
    {
        self.query = self.query.columns(columns);
        self
    }

    /// Appends one positional row (arrays, `Vec`, or tuples up to 8 columns).
    pub fn values(mut self, row: impl IntoRow) -> Self {
        self.query = self.query.values(row);
        self
    }

    /// Appends multiple positional rows.
    pub fn values_many<I, R>(mut self, rows: I) -> Self
    where
        I: IntoIterator<Item = R>,
        R: IntoRow,
    {
        self.query = self.query.values_many(rows);
        self
    }

    /// Shorthand for `.on_conflict(conflict_target).do_update_excluded(update_columns)`.
    pub fn upsert<TI, TC, UI, UC>(mut self, conflict_target: TI, update_columns: UI) -> Self
    where
        TI: IntoIterator<Item = TC>,
        TC: IntoIdent,
        UI: IntoIterator<Item = UC>,
        UC: IntoIdent,
    {
        self.query = self.query.upsert(conflict_target, update_columns);
        self
    }

    /// Begins an `ON CONFLICT (target)` conflict-resolution clause.
    pub fn on_conflict<I, C>(self, target: I) -> InsertConflictBuilder<'a, 'session>
    where
        I: IntoIterator<Item = C>,
        C: IntoIdent,
    {
        InsertConflictBuilder {
            target: self.target,
            inner: self.query.on_conflict(target),
            config: self.config,
        }
    }

    /// Configures conflict ignore (`ON CONFLICT (...) DO NOTHING`).
    pub fn on_conflict_do_nothing<I, C>(mut self, target: I) -> Self
    where
        I: IntoIterator<Item = C>,
        C: IntoIdent,
    {
        self.query = self.query.on_conflict_do_nothing(target);
        self
    }

    /// Configures targeted conflict update (`ON CONFLICT (...) DO UPDATE SET ...`).
    pub fn on_conflict_do_update<TI, TC, AI, AK, AV>(mut self, target: TI, assignments: AI) -> Self
    where
        TI: IntoIterator<Item = TC>,
        TC: IntoIdent,
        AI: IntoIterator<Item = (AK, AV)>,
        AK: IntoIdent,
        AV: IntoExpr,
    {
        self.query = self.query.on_conflict_do_update(target, assignments);
        self
    }

    /// Explicitly configures `INSERT IGNORE` (`MySQL`/`MariaDB` only).
    pub fn insert_ignore(mut self) -> Self {
        self.query = self.query.insert_ignore();
        self
    }

    /// Explicitly configures untargeted `ON DUPLICATE KEY UPDATE ...` (`MySQL`/`MariaDB` only).
    pub fn on_duplicate_key_update<I, K, V>(mut self, assignments: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: IntoIdent,
        V: IntoExpr,
    {
        self.query = self.query.on_duplicate_key_update(assignments);
        self
    }

    /// Shorthand for `ON DUPLICATE KEY UPDATE col = VALUES(col)` (`MySQL`/`MariaDB` only).
    pub fn on_duplicate_key_update_excluded<I, C>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = C>,
        C: IntoIdent,
    {
        self.query = self.query.on_duplicate_key_update_excluded(columns);
        self
    }

    /// Adds a `RETURNING` projection list.
    pub fn returning(mut self, items: impl IntoSelectList) -> Self {
        self.query = self.query.returning(items);
        self
    }

    /// Adds `RETURNING *`.
    pub fn returning_all(mut self) -> Self {
        self.query = self.query.returning_all();
        self
    }

    /// Registers a full statement override keyed by `built.dialect()`.
    pub fn override_with(mut self, built: BuiltQuery) -> Self {
        self.query = self.query.override_with(built);
        self
    }

    /// Registers a full statement override for a specific dialect.
    pub fn override_dialect(mut self, dialect: Dialect, built: BuiltQuery) -> Self {
        self.query = self.query.override_dialect(dialect, built);
        self
    }

    /// Registers a raw pre-built SQL + parameter override for a specific dialect.
    pub fn override_raw(
        mut self,
        dialect: Dialect,
        sql: impl Into<String>,
        parameters: Vec<Parameter>,
    ) -> Self {
        self.query = self.query.override_raw(dialect, sql, parameters);
        self
    }

    fluent_config_methods!();
    fluent_execute_terminal!();
    fluent_fetch_terminals!();
}

/// Fluent `UPDATE` builder bound to a [`Pool`], [`Session`], or [`Transaction`].
#[must_use = "an update builder does nothing unless .execute() or a .returning(...) fetch method is awaited"]
pub struct UpdateBuilder<'a, 'session> {
    target: QueryTarget<'a, 'session>,
    query: Update,
    config: QueryRunnerConfig,
}

impl fmt::Debug for UpdateBuilder<'_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UpdateBuilder")
            .field("query", &self.query)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<'a, 'session> UpdateBuilder<'a, 'session> {
    pub(crate) fn new(target: QueryTarget<'a, 'session>, table: impl IntoTableRef) -> Self {
        Self {
            target,
            query: Update::table(table),
            config: QueryRunnerConfig::default(),
        }
    }

    /// Borrows the underlying [`Update`] AST.
    #[must_use]
    pub const fn as_query(&self) -> &Update {
        &self.query
    }

    /// Consumes this builder and returns the underlying [`Update`] AST.
    #[must_use]
    pub fn into_query(self) -> Update {
        self.query
    }

    /// Adds a `SET column = expr` assignment.
    pub fn set(mut self, column: impl IntoIdent, expr: impl IntoExpr) -> Self {
        self.query = self.query.set(column, expr);
        self
    }

    /// Conditionally adds `SET column = value` when `Some(value)`; leaves the column untouched
    /// when `None`.
    pub fn set_opt<V: IntoExpr>(mut self, column: impl IntoIdent, value: Option<V>) -> Self {
        self.query = self.query.set_opt(column, value);
        self
    }

    /// Sets `column = NULL` (literal SQL `NULL`).
    pub fn set_null(mut self, column: impl IntoIdent) -> Self {
        self.query = self.query.set_null(column);
        self
    }

    /// Sets `column` to a typed bound `NULL` parameter.
    pub fn set_typed_null(mut self, column: impl IntoIdent, db_type: DbType) -> Self {
        self.query = self.query.set_typed_null(column, db_type);
        self
    }

    /// Adds multiple `SET` assignments.
    pub fn set_all<I, K, V>(mut self, assignments: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: IntoIdent,
        V: IntoExpr,
    {
        self.query = self.query.set_all(assignments);
        self
    }

    fluent_where_methods!();

    /// Explicitly permits executing an `UPDATE` without a `WHERE` clause.
    pub const fn unfiltered(mut self) -> Self {
        self.query.allow_unfiltered = true;
        self
    }

    /// Adds a `RETURNING` projection list.
    pub fn returning(mut self, items: impl IntoSelectList) -> Self {
        self.query = self.query.returning(items);
        self
    }

    /// Adds `RETURNING *`.
    pub fn returning_all(mut self) -> Self {
        self.query = self.query.returning_all();
        self
    }

    /// Registers a full statement override keyed by `built.dialect()`.
    pub fn override_with(mut self, built: BuiltQuery) -> Self {
        self.query = self.query.override_with(built);
        self
    }

    /// Registers a full statement override for a specific dialect.
    pub fn override_dialect(mut self, dialect: Dialect, built: BuiltQuery) -> Self {
        self.query = self.query.override_dialect(dialect, built);
        self
    }

    /// Registers a raw pre-built SQL + parameter override for a specific dialect.
    pub fn override_raw(
        mut self,
        dialect: Dialect,
        sql: impl Into<String>,
        parameters: Vec<Parameter>,
    ) -> Self {
        self.query = self.query.override_raw(dialect, sql, parameters);
        self
    }

    fluent_config_methods!();
    fluent_execute_terminal!();
    fluent_fetch_terminals!();
}

/// Fluent `DELETE` builder bound to a [`Pool`], [`Session`], or [`Transaction`].
#[must_use = "a delete builder does nothing unless .execute() or a .returning(...) fetch method is awaited"]
pub struct DeleteBuilder<'a, 'session> {
    target: QueryTarget<'a, 'session>,
    query: Delete,
    config: QueryRunnerConfig,
}

impl fmt::Debug for DeleteBuilder<'_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeleteBuilder")
            .field("query", &self.query)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<'a, 'session> DeleteBuilder<'a, 'session> {
    pub(crate) fn new(target: QueryTarget<'a, 'session>, table: impl IntoTableRef) -> Self {
        Self {
            target,
            query: Delete::from(table),
            config: QueryRunnerConfig::default(),
        }
    }

    /// Borrows the underlying [`Delete`] AST.
    #[must_use]
    pub const fn as_query(&self) -> &Delete {
        &self.query
    }

    /// Consumes this builder and returns the underlying [`Delete`] AST.
    #[must_use]
    pub fn into_query(self) -> Delete {
        self.query
    }

    fluent_where_methods!();

    /// Explicitly permits executing a `DELETE` without a `WHERE` clause.
    pub const fn unfiltered(mut self) -> Self {
        self.query.allow_unfiltered = true;
        self
    }

    /// Adds a `RETURNING` projection list.
    pub fn returning(mut self, items: impl IntoSelectList) -> Self {
        self.query = self.query.returning(items);
        self
    }

    /// Adds `RETURNING *`.
    pub fn returning_all(mut self) -> Self {
        self.query = self.query.returning_all();
        self
    }

    /// Registers a full statement override keyed by `built.dialect()`.
    pub fn override_with(mut self, built: BuiltQuery) -> Self {
        self.query = self.query.override_with(built);
        self
    }

    /// Registers a full statement override for a specific dialect.
    pub fn override_dialect(mut self, dialect: Dialect, built: BuiltQuery) -> Self {
        self.query = self.query.override_dialect(dialect, built);
        self
    }

    /// Registers a raw pre-built SQL + parameter override for a specific dialect.
    pub fn override_raw(
        mut self,
        dialect: Dialect,
        sql: impl Into<String>,
        parameters: Vec<Parameter>,
    ) -> Self {
        self.query = self.query.override_raw(dialect, sql, parameters);
        self
    }

    fluent_config_methods!();
    fluent_execute_terminal!();
    fluent_fetch_terminals!();
}

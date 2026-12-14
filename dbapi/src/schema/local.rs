//! Local (`!Send`) Fluent DDL execution and schema introspection for [`crate::local`] pools, sessions, and transactions.

use std::fmt;
use std::future::IntoFuture;

use crate::local::{self, DbFuture};
use crate::query::TableRef;
use crate::{DbError, Dialect, ErrorKind, QueryOptions, Row, RowLimit, TxOptions, Value};

use super::SchemaPlan;
use super::blueprint::{
    AlterTable, Blueprint, CreateIndex, CreateSchema, CreateTable, CreateView, DropIndex,
    DropSchema, DropTable, DropView, EnsureExtension, IntoColumns, IntoIndexName, IntoSchemaTable,
    RenameIndex, RenameTable, SchemaOp, TruncateTable, validate_table_ref,
};
use super::compile::{Step, requires_non_transactional_postgres};
use super::inspect::{
    self, ColumnInfo, ForeignKeyInfo, IndexInfo, IndexQueryPlan, TableInfo, UserTypeInfo, ViewInfo,
};
use super::sqlite::{
    Definition, Rebuild, SqliteTask, collect_copied_columns, collect_covering_indexes,
    decode_opt_i64_row, decode_opt_text_row, filter_drop_targets, has_autoincrement_keyword,
    quote_sqlite_ident, quote_sqlite_text, rewrite_create_index_name, sqlite_qualified,
    sqlite_schema_name,
};

enum LocalSchemaTarget<'a, 'session> {
    Pool(&'a dyn local::Pool),
    Session(&'a mut dyn local::Session),
    Transaction(&'a mut (dyn local::Transaction<'session> + 'session)),
}

impl fmt::Debug for LocalSchemaTarget<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pool(_) => f.write_str("LocalSchemaTarget::Pool"),
            Self::Session(_) => f.write_str("LocalSchemaTarget::Session"),
            Self::Transaction(_) => f.write_str("LocalSchemaTarget::Transaction"),
        }
    }
}

impl LocalSchemaTarget<'_, '_> {
    fn dialect(&self) -> Option<Dialect> {
        match self {
            Self::Pool(pool) => pool.dialect(),
            Self::Session(session) => session.dialect(),
            Self::Transaction(tx) => tx.dialect(),
        }
    }

    fn fetch_all_mut<'b>(&'b mut self, sql: &'b str, opts: QueryOptions) -> DbFuture<'b, Vec<Row>> {
        match self {
            Self::Pool(pool) => pool.fetch_all_async(sql, opts),
            Self::Session(session) => session.fetch_all_async(sql, opts),
            Self::Transaction(tx) => tx.fetch_all_async(sql, opts),
        }
    }
}

/// Fluent `!Send` DDL and schema-introspection entry point bound to a local
/// [`local::Pool`], [`local::Session`], or [`local::Transaction`].
#[derive(Debug)]
pub struct LocalSchema<'a, 'session> {
    target: LocalSchemaTarget<'a, 'session>,
}

impl<'a> LocalSchema<'a, 'a> {
    #[must_use]
    pub(crate) fn from_pool(pool: &'a dyn local::Pool) -> Self {
        Self {
            target: LocalSchemaTarget::Pool(pool),
        }
    }

    #[must_use]
    pub(crate) fn from_session(session: &'a mut dyn local::Session) -> Self {
        Self {
            target: LocalSchemaTarget::Session(session),
        }
    }
}

impl<'a, 'session> LocalSchema<'a, 'session>
where
    'session: 'a,
{
    #[must_use]
    pub(crate) fn from_tx(tx: &'a mut (dyn local::Transaction<'session> + 'session)) -> Self {
        Self {
            target: LocalSchemaTarget::Transaction(tx),
        }
    }

    fn change(self, ops: Vec<SchemaOp>) -> LocalSchemaChange<'a, 'session> {
        LocalSchemaChange {
            target: self.target,
            ops,
        }
    }

    fn dialect(&self) -> Result<Dialect, DbError> {
        self.target
            .dialect()
            .ok_or_else(|| DbError::new(ErrorKind::Unsupported))
    }

    /// Creates a table with columns, indexes, foreign keys, and constraints defined by `define`.
    pub fn create(
        self,
        table: impl IntoSchemaTable,
        define: impl FnOnce(&mut Blueprint),
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateTable(Box::new(CreateTable::new(
            table, define,
        )))])
    }

    /// Creates a table with `IF NOT EXISTS` and columns/constraints defined by `define`.
    pub fn create_if_not_exists(
        self,
        table: impl IntoSchemaTable,
        define: impl FnOnce(&mut Blueprint),
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateTable(Box::new(
            CreateTable::new(table, define).if_not_exists(),
        ))])
    }

    /// Alters an existing table (Laravel-style alias for [`Self::alter`]).
    pub fn table(
        self,
        table: impl IntoSchemaTable,
        define: impl FnOnce(&mut Blueprint),
    ) -> LocalSchemaChange<'a, 'session> {
        self.alter(table, define)
    }

    /// Alters an existing table according to column, constraint, and index changes in `define`.
    ///
    /// On SQLite/LibSQL/D1, complex edits (`change`, `drop_foreign`, `drop_primary`, `drop_unique`,
    /// inline `foreign`, `auto_increment`) automatically execute a safe table rebuild in a transaction.
    pub fn alter(
        self,
        table: impl IntoSchemaTable,
        define: impl FnOnce(&mut Blueprint),
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::AlterTable(Box::new(AlterTable::new(
            table, define,
        )))])
    }

    /// Drops an existing table (`DROP TABLE <table>`).
    pub fn drop(self, table: impl IntoSchemaTable) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropTable(DropTable::new(table))])
    }

    /// Drops a table if it exists (`DROP TABLE IF EXISTS <table>`).
    pub fn drop_if_exists(self, table: impl IntoSchemaTable) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropTable(DropTable::new(table).if_exists())])
    }

    /// Drops a table if it exists with `CASCADE` where supported (PostgreSQL).
    pub fn drop_cascade(self, table: impl IntoSchemaTable) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropTable(
            DropTable::new(table).if_exists().cascade(),
        )])
    }

    /// Renames a table from `from` to `to`.
    pub fn rename(
        self,
        from: impl IntoSchemaTable,
        to: impl IntoSchemaTable,
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::RenameTable(RenameTable::new(from, to))])
    }

    /// Truncates all rows in `table`.
    pub fn truncate(self, table: impl IntoSchemaTable) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::TruncateTable(TruncateTable::new(table))])
    }

    /// Truncates all rows in `table` and resets auto-increment/identity sequences where supported.
    pub fn truncate_restart_identity(
        self,
        table: impl IntoSchemaTable,
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::TruncateTable(
            TruncateTable::new(table).restart_identity(),
        )])
    }

    /// Creates a standalone index on `table(columns...)`.
    pub fn create_index(
        self,
        table: impl IntoSchemaTable,
        columns: impl IntoColumns,
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateIndex(Box::new(CreateIndex::new(
            table, columns,
        )))])
    }

    /// Drops an index on `table` by index name or column list.
    pub fn drop_index(
        self,
        table: impl IntoSchemaTable,
        index: impl IntoIndexName,
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropIndex(DropIndex::new(table, index))])
    }

    /// Drops an index with `IF EXISTS` on `table` by index name or column list.
    pub fn drop_index_if_exists(
        self,
        table: impl IntoSchemaTable,
        index: impl IntoIndexName,
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropIndex(
            DropIndex::new(table, index).if_exists(),
        )])
    }

    /// Renames an index on `table` from `from` to `to`.
    pub fn rename_index(
        self,
        table: impl IntoSchemaTable,
        from: impl Into<String>,
        to: impl Into<String>,
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::RenameIndex(RenameIndex::new(
            table, from, to,
        ))])
    }

    /// Creates a view from a compiled [`crate::query::Select`] query.
    pub fn create_view(
        self,
        view: impl IntoSchemaTable,
        query: impl Into<super::ViewBody>,
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateView(Box::new(CreateView::new(
            view, query,
        )))])
    }

    /// Creates a view only when missing, where supported.
    pub fn create_view_if_not_exists(
        self,
        view: impl IntoSchemaTable,
        body: impl Into<super::ViewBody>,
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![CreateView::new(view, body).if_not_exists().into()])
    }

    /// Creates or replaces a view from a compiled [`crate::query::Select`] query where supported.
    pub fn create_or_replace_view(
        self,
        view: impl IntoSchemaTable,
        query: impl Into<super::ViewBody>,
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateView(Box::new(
            CreateView::new(view, query).or_replace(),
        ))])
    }

    /// Creates a materialized view from a compiled [`crate::query::Select`] query where supported.
    pub fn create_materialized_view(
        self,
        view: impl IntoSchemaTable,
        query: impl Into<super::ViewBody>,
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateView(Box::new(
            CreateView::new(view, query).materialized(),
        ))])
    }

    /// Drops a view (`DROP VIEW <view>`).
    pub fn drop_view(self, view: impl IntoSchemaTable) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropView(DropView::new(view))])
    }

    /// Drops a view if it exists (`DROP VIEW IF EXISTS <view>`).
    pub fn drop_view_if_exists(
        self,
        view: impl IntoSchemaTable,
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropView(DropView::new(view).if_exists())])
    }

    /// Creates a schema/namespace (PostgreSQL, MySQL, MariaDB, MSSQL, `ClickHouse`).
    pub fn create_schema(self, name: impl Into<String>) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateSchema(CreateSchema::new(name))])
    }

    /// Creates a schema/namespace with `IF NOT EXISTS`.
    pub fn create_schema_if_not_exists(
        self,
        name: impl Into<String>,
    ) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateSchema(
            CreateSchema::new(name).if_not_exists(),
        )])
    }

    /// Drops a schema/namespace.
    pub fn drop_schema(self, name: impl Into<String>) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropSchema(DropSchema::new(name))])
    }

    /// Drops a schema/namespace with `IF EXISTS`.
    pub fn drop_schema_if_exists(self, name: impl Into<String>) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropSchema(
            DropSchema::new(name).if_exists(),
        )])
    }

    /// Ensures a PostgreSQL extension exists (`CREATE EXTENSION IF NOT EXISTS`).
    pub fn ensure_extension(self, name: impl Into<String>) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::EnsureExtension(EnsureExtension::new(name))])
    }

    /// Ensures the PostgreSQL `vector` (`pgvector`) extension exists.
    pub fn ensure_vector_extension(self) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::EnsureExtension(EnsureExtension::vector())])
    }

    /// Executes a standalone [`SchemaOp`] or configured DDL builder (`CreateIndex`, `DropIndex`, `CreateView`, etc.).
    pub fn op(self, op: impl Into<SchemaOp>) -> LocalSchemaChange<'a, 'session> {
        self.change(vec![op.into()])
    }

    /// Executes explicitly trusted dialect-selected DDL.
    pub fn dialect_sql(self, sql: super::DialectSql) -> LocalSchemaChange<'a, 'session> {
        self.op(sql)
    }

    /// Executes all operations in an existing [`SchemaPlan`].
    pub fn apply(self, plan: &SchemaPlan) -> LocalSchemaChange<'a, 'session> {
        self.change(plan.ops.clone())
    }

    /// Runs `work` inside a local transaction with foreign key enforcement disabled or deferred
    /// where supported, restoring enforcement before returning and verifying pending references.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] when called on an already-open transaction,
    /// [`ErrorKind::Unsupported`] on dialects without session FK toggles (`Mssql`, `ClickHouse`),
    /// [`ErrorKind::Constraint`] if deferred references fail verification on commit, or any error
    /// returned by `work`.
    pub async fn without_foreign_key_constraints<T, F>(self, work: F) -> Result<T, DbError>
    where
        F: for<'tx, 's> AsyncFnOnce(
            &'tx mut (dyn local::Transaction<'s> + 's),
        ) -> Result<T, DbError>,
    {
        match self.target {
            LocalSchemaTarget::Pool(pool) => {
                let mut session = pool.acquire_async().await?;
                run_local_without_fk_on_session(&mut *session, work).await
            }
            LocalSchemaTarget::Session(session) => {
                run_local_without_fk_on_session(session, work).await
            }
            LocalSchemaTarget::Transaction(_) => Err(DbError::new(ErrorKind::InvalidArgument)),
        }
    }

    /// Lists non-system tables in the connected schema/database.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] if the target has no known dialect, or query errors.
    pub fn tables(mut self) -> DbFuture<'a, Vec<TableInfo>> {
        Box::pin(async move {
            let dialect = self.dialect()?;
            let (sql, opts) = inspect::list_tables_query(dialect);
            let rows = self.target.fetch_all_mut(sql, opts).await?;
            inspect::parse_tables_rows(&rows)
        })
    }

    /// Checks whether `table` exists.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] for invalid identifiers or [`ErrorKind::Unsupported`]
    /// for unknown dialects.
    pub fn has_table(mut self, table: impl IntoSchemaTable) -> DbFuture<'a, bool> {
        let table = table.into_schema_table();
        Box::pin(async move {
            let dialect = self.dialect()?;
            let (sql, opts) = inspect::table_exists_query(dialect, &table)?;
            let rows = self.target.fetch_all_mut(&sql, opts).await?;
            inspect::parse_table_exists_rows(&rows)
        })
    }

    /// Lists columns defined on `table` in declaration order.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] for invalid identifiers or [`ErrorKind::Unsupported`]
    /// for unknown dialects.
    pub fn columns(mut self, table: impl IntoSchemaTable) -> DbFuture<'a, Vec<ColumnInfo>> {
        let table = table.into_schema_table();
        Box::pin(async move {
            let dialect = self.dialect()?;
            let (sql, opts) = inspect::list_columns_query(dialect, &table)?;
            let rows = self.target.fetch_all_mut(&sql, opts).await?;
            inspect::parse_column_rows(dialect, &rows)
        })
    }

    /// Checks whether `table` contains a column named `column` (case-insensitive).
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] for invalid identifiers or [`ErrorKind::Unsupported`]
    /// for unknown dialects.
    pub fn has_column(
        self,
        table: impl IntoSchemaTable,
        column: impl Into<String>,
    ) -> DbFuture<'a, bool> {
        self.has_columns(table, column.into())
    }

    /// Checks whether `table` contains every column in `columns` (case-insensitive).
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] for invalid identifiers or [`ErrorKind::Unsupported`]
    /// for unknown dialects.
    pub fn has_columns(
        self,
        table: impl IntoSchemaTable,
        columns: impl IntoColumns,
    ) -> DbFuture<'a, bool> {
        let required = columns.into_columns();
        let fut = self.columns(table);
        Box::pin(async move {
            let existing = fut.await?;
            Ok(required.iter().all(|req| {
                existing
                    .iter()
                    .any(|col| col.name.eq_ignore_ascii_case(req))
            }))
        })
    }

    /// Lists indexes defined on `table`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] for invalid identifiers or [`ErrorKind::Unsupported`]
    /// on dialects without index introspection (`ClickHouse`).
    pub fn indexes(mut self, table: impl IntoSchemaTable) -> DbFuture<'a, Vec<IndexInfo>> {
        let table = table.into_schema_table();
        Box::pin(async move {
            let dialect = self.dialect()?;
            list_local_indexes(&mut self.target, dialect, &table).await
        })
    }

    /// Checks whether an index matching `index` (index name or column list) exists on `table`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] or query errors.
    pub fn has_index(
        self,
        table: impl IntoSchemaTable,
        index: impl IntoIndexName,
    ) -> DbFuture<'a, bool> {
        let needle = index.into_index_name();
        let fut = self.indexes(table);
        Box::pin(async move {
            let existing = fut.await?;
            Ok(existing.iter().any(|idx| idx.matches(&needle)))
        })
    }

    /// Checks whether a unique or primary index matching `index` exists on `table`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] or query errors.
    pub fn has_unique(
        self,
        table: impl IntoSchemaTable,
        index: impl IntoIndexName,
    ) -> DbFuture<'a, bool> {
        let needle = index.into_index_name();
        let fut = self.indexes(table);
        Box::pin(async move {
            let existing = fut.await?;
            Ok(existing
                .iter()
                .any(|idx| (idx.unique || idx.primary) && idx.matches(&needle)))
        })
    }

    /// Lists foreign key constraints defined on `table`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] on `ClickHouse` or query errors.
    pub fn foreign_keys(
        mut self,
        table: impl IntoSchemaTable,
    ) -> DbFuture<'a, Vec<ForeignKeyInfo>> {
        let table = table.into_schema_table();
        Box::pin(async move {
            let dialect = self.dialect()?;
            let (sql, opts) = inspect::list_foreign_keys_query(dialect, &table)?;
            let rows = self.target.fetch_all_mut(&sql, opts).await?;
            inspect::parse_fk_rows(&rows)
        })
    }

    /// Lists views in the connected schema/database.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] if the target has no known dialect, or query errors.
    pub fn views(mut self) -> DbFuture<'a, Vec<ViewInfo>> {
        Box::pin(async move {
            let dialect = self.dialect()?;
            let (sql, opts) = inspect::list_views_query(dialect, None);
            let rows = self.target.fetch_all_mut(&sql, opts).await?;
            inspect::parse_view_rows(&rows)
        })
    }

    /// Checks whether `view` exists.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] for invalid identifiers or [`ErrorKind::Unsupported`]
    /// for unknown dialects.
    pub fn has_view(mut self, view: impl IntoSchemaTable) -> DbFuture<'a, bool> {
        let view_ref = view.into_schema_table();
        Box::pin(async move {
            let dialect = self.dialect()?;
            validate_table_ref(&view_ref)?;
            let schema_name = view_ref.schema.as_ref().map(crate::query::Ident::as_str);
            let (sql, opts) = inspect::list_views_query(dialect, schema_name);
            let rows = self.target.fetch_all_mut(&sql, opts).await?;
            let list = inspect::parse_view_rows(&rows)?;
            Ok(list
                .iter()
                .any(|v| v.name.eq_ignore_ascii_case(view_ref.table.as_str())))
        })
    }

    /// Lists user-defined types in the active PostgreSQL search path (`ErrorKind::Unsupported` on other dialects).
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] on non-PostgreSQL dialects or query errors.
    pub fn types(mut self) -> DbFuture<'a, Vec<UserTypeInfo>> {
        Box::pin(async move {
            let dialect = self.dialect()?;
            let (sql, opts) = inspect::list_types_query(dialect)?;
            let rows = self.target.fetch_all_mut(sql, opts).await?;
            inspect::parse_type_rows(&rows)
        })
    }
}

/// Pending `!Send` DDL change builder returned by [`LocalSchema`] operations.
///
/// Inspect generated SQL with [`LocalSchemaChange::to_sql`] or execute directly via `.await` /
/// [`LocalSchemaChange::execute`].
#[must_use = "futures and schema changes do nothing unless awaited, called with `.execute()`, or rendered with `.to_sql()`"]
#[derive(Debug)]
pub struct LocalSchemaChange<'a, 'session> {
    target: LocalSchemaTarget<'a, 'session>,
    ops: Vec<SchemaOp>,
}

impl<'a, 'session> LocalSchemaChange<'a, 'session>
where
    'session: 'a,
{
    /// Renders the SQL statements that this change would run without executing them.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] if the target has no known dialect or requires live
    /// SQLite table inspection, or [`ErrorKind::InvalidArgument`] on invalid blueprint definitions.
    pub fn to_sql(&self) -> Result<Vec<String>, DbError> {
        let dialect = self
            .target
            .dialect()
            .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
        let mut all = Vec::new();
        for op in &self.ops {
            all.extend(op.to_sql(dialect)?);
        }
        Ok(all)
    }

    /// Executes this local schema change against the underlying pool, session, or transaction.
    ///
    /// # Errors
    /// Returns dialect compilation errors, validation errors, or database execution errors.
    pub async fn execute(self) -> Result<(), DbError> {
        self.await
    }
}

impl<'a, 'session> IntoFuture for LocalSchemaChange<'a, 'session>
where
    'session: 'a,
{
    type Output = Result<(), DbError>;
    type IntoFuture = DbFuture<'a, ()>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let dialect = self
                .target
                .dialect()
                .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            match self.target {
                LocalSchemaTarget::Pool(pool) => execute_local_ops_on_pool(pool, &self.ops).await,
                LocalSchemaTarget::Session(session) => {
                    execute_local_ops_on_session(session, dialect, &self.ops).await
                }
                LocalSchemaTarget::Transaction(tx) => {
                    execute_local_ops_on_tx(tx, dialect, &self.ops).await
                }
            }
        })
    }
}

async fn list_local_indexes(
    target: &mut LocalSchemaTarget<'_, '_>,
    dialect: Dialect,
    table_ref: &TableRef,
) -> Result<Vec<IndexInfo>, DbError> {
    match inspect::list_indexes_query(dialect, table_ref)? {
        IndexQueryPlan::Simple(sql, opts) => {
            let rows = target.fetch_all_mut(&sql, *opts).await?;
            inspect::parse_index_rows(&rows)
        }
        IndexQueryPlan::SqliteWithPkFallback(q) => {
            let rows = target.fetch_all_mut(&q.list_sql, q.list_opts).await?;
            let mut list = inspect::parse_index_rows(&rows)?;
            if !list.iter().any(|idx| idx.primary) {
                let pk_rows = target.fetch_all_mut(&q.pk_sql, q.pk_opts).await?;
                inspect::append_sqlite_pk_rows(&mut list, &pk_rows)?;
            }
            Ok(list)
        }
    }
}

pub(super) async fn execute_local_ops_on_session(
    session: &mut dyn local::Session,
    dialect: Dialect,
    ops: &[SchemaOp],
) -> Result<(), DbError> {
    let steps = super::compile::plan_ops(dialect, ops)?;
    execute_planned_local_ops_on_session(session, dialect, ops, steps).await
}

pub(super) async fn execute_local_ops_on_pool(
    pool: &dyn local::Pool,
    ops: &[SchemaOp],
) -> Result<(), DbError> {
    let dialect = pool
        .dialect()
        .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
    let steps = super::compile::plan_ops(dialect, ops)?;
    super::reject_mixed_postgres_online(dialect, ops, &steps)?;
    if steps.is_empty() {
        return Ok(());
    }
    if steps
        .iter()
        .any(|s| matches!(s, Step::Trusted(_) | Step::Batch(_)))
        && !pool.capabilities().trusted_scripts
    {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    let mut session = pool.acquire_async().await?;
    execute_planned_local_ops_on_session(&mut *session, dialect, ops, steps).await
}

async fn execute_planned_local_ops_on_session(
    session: &mut dyn local::Session,
    dialect: Dialect,
    ops: &[SchemaOp],
    steps: Vec<Step>,
) -> Result<(), DbError> {
    if session.dialect() != Some(dialect) {
        return Err(DbError::new(ErrorKind::InvalidArgument));
    }
    super::reject_mixed_postgres_online(dialect, ops, &steps)?;
    for step in &steps {
        match step {
            Step::Trusted(step) => session.preflight_trusted_script(&step.sql)?,
            Step::Batch(sql) => session.preflight_trusted_script(sql)?,
            _ => {}
        }
    }
    if steps.is_empty() {
        return Ok(());
    }

    match dialect {
        Dialect::Sqlite | Dialect::D1 => {
            execute_local_sqlite_ops_on_session(session, dialect, &steps, false).await
        }
        Dialect::LibSql => {
            execute_local_sqlite_ops_on_session(session, dialect, &steps, true).await
        }
        Dialect::Postgres => {
            if ops.iter().any(requires_non_transactional_postgres) {
                execute_local_steps_sequential(session, dialect, &steps).await
            } else {
                let mut tx = session.begin_async(TxOptions::default()).await?;
                let res = run_local_steps_in_tx(&mut *tx, dialect, &steps).await;
                finish_local_tx(tx, res).await
            }
        }
        Dialect::Mssql
            if steps.iter().any(|s| matches!(s, Step::Trusted(_)))
                || ops.iter().any(super::compile::replaces_check) =>
        {
            let mut tx = session.begin_async(TxOptions::default()).await?;
            let res = run_local_steps_in_tx(&mut *tx, dialect, &steps).await;
            finish_local_tx(tx, res).await
        }
        Dialect::Mssql | Dialect::MySql | Dialect::MariaDb | Dialect::ClickHouse => {
            execute_local_steps_sequential(session, dialect, &steps).await
        }
    }
}

async fn finish_local_tx<'s>(
    tx: Box<dyn local::Transaction<'s> + 's>,
    res: Result<(), DbError>,
) -> Result<(), DbError> {
    match res {
        Ok(()) => tx.commit_async().await,
        Err(err) => {
            let _ = tx.rollback_async().await;
            Err(err)
        }
    }
}

async fn execute_local_sqlite_ops_on_session(
    session: &mut dyn local::Session,
    dialect: Dialect,
    steps: &[Step],
    defer_in_tx: bool,
) -> Result<(), DbError> {
    let has_rebuild = steps.iter().any(|s| {
        matches!(
            s,
            Step::Sqlite(task) if matches!(&**task, SqliteTask::Rebuild(_))
        )
    });
    let prev_fk = if !defer_in_tx && has_rebuild {
        read_local_sqlite_fk_pragma(session).await?
    } else {
        false
    };
    let mut guard = LocalSqliteFkGuard::new(session, prev_fk)?;
    let result = async {
        if prev_fk {
            guard
                .session
                .execute_async("pragma foreign_keys = off", QueryOptions::new())
                .await?;
        }
        let mut tx = guard.session.begin_async(TxOptions::default()).await?;
        let result: Result<(), DbError> = async {
            if defer_in_tx && has_rebuild {
                tx.execute_async("pragma defer_foreign_keys = on", QueryOptions::new())
                    .await?;
            }
            run_local_steps_in_tx(&mut *tx, dialect, steps).await?;
            if (defer_in_tx && has_rebuild) || prev_fk {
                check_local_foreign_keys(&mut *tx).await?;
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => tx
                .commit_async()
                .await
                .map_err(|err| err.with_kind(ErrorKind::CommitOutcomeUnknown)),
            Err(err) => match tx.rollback_async().await {
                Ok(()) => Err(err),
                Err(rollback) => Err(super::rollback_failure(err, rollback)),
            },
        }
    }
    .await;
    guard.finish(result).await
}

async fn execute_local_steps_sequential(
    session: &mut dyn local::Session,
    _dialect: Dialect,
    steps: &[Step],
) -> Result<(), DbError> {
    for step in steps {
        match step {
            Step::Trusted(step) => {
                session
                    .execute_trusted_script_async(&step.sql, QueryOptions::new())
                    .await?;
            }
            Step::Batch(sql) => {
                session
                    .execute_trusted_script_async(sql, QueryOptions::new())
                    .await?;
            }
            Step::Sql(sql) => {
                session.execute_async(sql, QueryOptions::new()).await?;
            }
            Step::Raw(sql) => {
                session.execute_async(sql, QueryOptions::new()).await?;
            }
            Step::Sqlite(_) => return Err(DbError::new(ErrorKind::Unsupported)),
        }
    }
    Ok(())
}

pub(super) async fn execute_local_ops_on_tx<'s>(
    tx: &mut (dyn local::Transaction<'s> + 's),
    dialect: Dialect,
    ops: &[SchemaOp],
) -> Result<(), DbError> {
    if dialect == Dialect::Postgres && ops.iter().any(requires_non_transactional_postgres) {
        return Err(DbError::new(ErrorKind::InvalidArgument));
    }
    let steps = super::compile::plan_ops(dialect, ops)?;
    super::reject_mixed_postgres_online(dialect, ops, &steps)?;
    if steps.is_empty() {
        return Ok(());
    }
    for step in &steps {
        match step {
            Step::Trusted(step) => tx.preflight_trusted_script(&step.sql)?,
            Step::Batch(sql) => tx.preflight_trusted_script(sql)?,
            _ => {}
        }
    }
    if matches!(dialect, Dialect::Sqlite | Dialect::LibSql | Dialect::D1) {
        // Reload stale schema state after other connections modified sqlite_master.
        let _ = tx
            .fetch_first_async(
                "select count(*) from sqlite_master",
                QueryOptions::new().limit(RowLimit::ONE),
            )
            .await?;
    }
    run_preflighted_local_steps_in_tx(tx, dialect, &steps).await
}

async fn run_local_steps_in_tx<'s>(
    tx: &mut (dyn local::Transaction<'s> + 's),
    dialect: Dialect,
    steps: &[Step],
) -> Result<(), DbError> {
    for step in steps {
        match step {
            Step::Trusted(step) => tx.preflight_trusted_script(&step.sql)?,
            Step::Batch(sql) => tx.preflight_trusted_script(sql)?,
            _ => {}
        }
    }
    run_preflighted_local_steps_in_tx(tx, dialect, steps).await
}

async fn run_preflighted_local_steps_in_tx<'s>(
    tx: &mut (dyn local::Transaction<'s> + 's),
    _dialect: Dialect,
    steps: &[Step],
) -> Result<(), DbError> {
    for step in steps {
        match step {
            Step::Trusted(step) => {
                tx.execute_trusted_script_async(&step.sql, QueryOptions::new())
                    .await?;
            }
            Step::Batch(sql) => {
                tx.execute_trusted_script_async(sql, QueryOptions::new())
                    .await?;
            }
            Step::Sql(sql) => {
                tx.execute_async(sql, QueryOptions::new()).await?;
            }
            Step::Raw(sql) => {
                tx.execute_async(sql, QueryOptions::new()).await?;
            }
            Step::Sqlite(task) => run_local_sqlite_task(tx, task).await?,
        }
    }
    Ok(())
}

async fn read_local_sqlite_fk_pragma(session: &mut dyn local::Session) -> Result<bool, DbError> {
    let Some(row) = session
        .fetch_first_async(
            "pragma foreign_keys",
            QueryOptions::new().limit(RowLimit::ONE),
        )
        .await?
    else {
        return Err(DbError::new(ErrorKind::Unsupported));
    };
    match row.value_at(0)? {
        Value::I64(0) => Ok(false),
        Value::I64(1) => Ok(true),
        Value::Bool(b) => Ok(b),
        _ => Err(DbError::new(ErrorKind::Unsupported)),
    }
}

struct LocalSqliteFkGuard<'a> {
    session: &'a mut dyn local::Session,
    armed: bool,
}

impl<'a> LocalSqliteFkGuard<'a> {
    fn new(session: &'a mut dyn local::Session, armed: bool) -> Result<Self, DbError> {
        if armed && !session.supports_schema_session_invalidation() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        Ok(Self { session, armed })
    }

    async fn finish<T>(&mut self, result: Result<T, DbError>) -> Result<T, DbError> {
        if !self.armed {
            return result;
        }
        let restore = self
            .session
            .execute_async("pragma foreign_keys = on", QueryOptions::new())
            .await;
        let verified = read_local_sqlite_fk_pragma(self.session).await;
        let cleanup = restore.and_then(|_| match verified {
            Ok(true) => Ok(()),
            Ok(false) => Err(DbError::new(ErrorKind::WriteOutcomeUnknown)),
            Err(err) => Err(err),
        });
        if let Err(err) = cleanup {
            return match result {
                Err(original) => Err(original),
                Ok(_) => Err(err.with_kind(ErrorKind::WriteOutcomeUnknown)),
            };
        }
        if !matches!(
            result.as_ref().err().map(|e| e.kind()),
            Some(ErrorKind::WriteOutcomeUnknown | ErrorKind::CommitOutcomeUnknown)
        ) {
            self.armed = false;
        }
        result
    }
}

impl Drop for LocalSqliteFkGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.session.invalidate_schema_session();
        }
    }
}

async fn check_local_foreign_keys<'s>(
    runner: &mut (dyn local::Transaction<'s> + 's),
) -> Result<(), DbError> {
    let violations = runner
        .fetch_all_async(
            "pragma foreign_key_check",
            QueryOptions::new().limit(RowLimit::ONE),
        )
        .await?;
    if !violations.is_empty() {
        return Err(DbError::new(ErrorKind::Constraint));
    }
    Ok(())
}

async fn run_local_without_fk_on_session<T, F>(
    session: &mut dyn local::Session,
    work: F,
) -> Result<T, DbError>
where
    F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn local::Transaction<'s> + 's)) -> Result<T, DbError>,
{
    let dialect = session
        .dialect()
        .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
    match dialect {
        Dialect::Sqlite | Dialect::D1 => run_local_sqlite_without_fk(session, work).await,
        Dialect::LibSql | Dialect::Postgres => {
            let defer_sql = if dialect == Dialect::LibSql {
                "pragma defer_foreign_keys = on"
            } else {
                "set constraints all deferred"
            };
            let mut tx = session.begin_async(TxOptions::default()).await?;
            let res: Result<T, DbError> = async {
                tx.execute_async(defer_sql, QueryOptions::new()).await?;
                let value = work(&mut *tx).await?;
                if dialect == Dialect::LibSql {
                    check_local_foreign_keys(&mut *tx).await?;
                }
                Ok(value)
            }
            .await;
            finish_local_tx_value(tx, res).await
        }
        Dialect::MySql | Dialect::MariaDb => run_local_mysql_without_fk(session, work).await,
        Dialect::Mssql | Dialect::ClickHouse => Err(DbError::new(ErrorKind::Unsupported)),
    }
}

async fn run_local_sqlite_without_fk<T, F>(
    session: &mut dyn local::Session,
    work: F,
) -> Result<T, DbError>
where
    F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn local::Transaction<'s> + 's)) -> Result<T, DbError>,
{
    let prev_fk = read_local_sqlite_fk_pragma(session).await?;
    let mut guard = LocalSqliteFkGuard::new(session, prev_fk)?;
    let result = async {
        if prev_fk {
            guard
                .session
                .execute_async("pragma foreign_keys = off", QueryOptions::new())
                .await?;
        }
        let mut tx = guard.session.begin_async(TxOptions::default()).await?;
        let result: Result<T, DbError> = async {
            let value = work(&mut *tx).await?;
            if prev_fk {
                check_local_foreign_keys(&mut *tx).await?;
            }
            Ok(value)
        }
        .await;
        match result {
            Ok(value) => tx
                .commit_async()
                .await
                .map(|()| value)
                .map_err(|err| err.with_kind(ErrorKind::CommitOutcomeUnknown)),
            Err(err) => match tx.rollback_async().await {
                Ok(()) => Err(err),
                Err(rollback) => Err(super::rollback_failure(err, rollback)),
            },
        }
    }
    .await;
    guard.finish(result).await
}

async fn run_local_mysql_without_fk<T, F>(
    session: &mut dyn local::Session,
    work: F,
) -> Result<T, DbError>
where
    F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn local::Transaction<'s> + 's)) -> Result<T, DbError>,
{
    session
        .execute_async("set foreign_key_checks = 0", QueryOptions::new())
        .await?;
    let mut tx = session.begin_async(TxOptions::default()).await?;
    let res = work(&mut *tx).await;
    let out = finish_local_tx_value(tx, res).await;
    let _ = session
        .execute_async("set foreign_key_checks = 1", QueryOptions::new())
        .await;
    out
}

async fn finish_local_tx_value<'s, T>(
    tx: Box<dyn local::Transaction<'s> + 's>,
    res: Result<T, DbError>,
) -> Result<T, DbError> {
    match res {
        Ok(value) => tx.commit_async().await.map(|()| value),
        Err(err) => {
            let _ = tx.rollback_async().await;
            Err(err)
        }
    }
}

async fn run_local_sqlite_task<'s>(
    runner: &mut (dyn local::Transaction<'s> + 's),
    task: &SqliteTask,
) -> Result<(), DbError> {
    match task {
        SqliteTask::Rebuild(rebuild) => run_local_rebuild(runner, rebuild).await,
        SqliteTask::RenameIndex { table, from, to } => {
            rename_local_index(runner, table, from, to).await
        }
        SqliteTask::DropColumns {
            table,
            columns,
            if_exists,
        } => drop_local_columns(runner, table, columns, *if_exists).await,
        SqliteTask::TruncateSequence(table) => truncate_local_sequence(runner, table).await,
    }
}

async fn local_scalar_opt_text<'s>(
    runner: &mut (dyn local::Transaction<'s> + 's),
    sql: &str,
    options: QueryOptions,
) -> Result<Option<String>, DbError> {
    let row = runner
        .fetch_first_async(sql, options.limit(RowLimit::DEFAULT))
        .await?;
    decode_opt_text_row(row)
}

async fn local_scalar_opt_i64<'s>(
    runner: &mut (dyn local::Transaction<'s> + 's),
    sql: &str,
    options: QueryOptions,
) -> Result<Option<i64>, DbError> {
    let row = runner
        .fetch_first_async(sql, options.limit(RowLimit::DEFAULT))
        .await?;
    decode_opt_i64_row(row)
}

async fn run_local_rebuild<'s>(
    runner: &mut (dyn local::Transaction<'s> + 's),
    rebuild: &Rebuild,
) -> Result<(), DbError> {
    let schema = sqlite_schema_name(&rebuild.table);
    let table = rebuild.table.table.as_str();
    let master = sqlite_qualified(schema, "sqlite_master");
    let (create_sql, dependents, copied) =
        load_local_rebuild_metadata(runner, rebuild, &master, schema, table).await?;
    super::sqlite::validate_dependents(&dependents)?;

    let definition =
        Definition::parse(&create_sql).ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
    let temporary = format!("__temp__{table}");
    let temp_qualified = sqlite_qualified(schema, &temporary);
    let table_qualified = sqlite_qualified(schema, table);
    let rebuilt_create = definition.rebuilt(rebuild, &temp_qualified)?;
    let autoincrement = has_autoincrement_keyword(&create_sql, &rebuilt_create);

    runner
        .execute_async(&rebuilt_create, QueryOptions::new())
        .await?;
    if !copied.is_empty() {
        let col_list = copied.join(", ");
        let copy_sql = format!(
            "insert into {temp_qualified} ({col_list}) select {col_list} from {table_qualified}"
        );
        runner.execute_async(&copy_sql, QueryOptions::new()).await?;
    }
    if autoincrement {
        copy_local_sequence(runner, &master, schema, table, &temporary).await?;
    }
    runner
        .execute_async(
            &format!("drop table {table_qualified}"),
            QueryOptions::new(),
        )
        .await?;
    rename_local_unchecked(runner, &temp_qualified, table).await?;
    for dep in dependents {
        runner.execute_async(&dep, QueryOptions::new()).await?;
    }
    Ok(())
}

async fn load_local_rebuild_metadata<'s>(
    runner: &mut (dyn local::Transaction<'s> + 's),
    rebuild: &Rebuild,
    master: &str,
    schema: &str,
    table: &str,
) -> Result<(String, Vec<String>, Vec<String>), DbError> {
    let master_sql =
        format!("select sql from {master} where type = 'table' and name = ? collate nocase");
    let Some(create_sql) = local_scalar_opt_text(
        runner,
        &master_sql,
        QueryOptions::new().bind_text(table.to_owned()),
    )
    .await?
    else {
        return Err(DbError::new(ErrorKind::Server));
    };

    let dep_sql = format!(
        "select sql from {master} where type in ('index', 'trigger') and tbl_name = ? collate nocase \
         and sql is not null order by type, name"
    );
    let dep_rows = runner
        .fetch_all_async(
            &dep_sql,
            QueryOptions::new()
                .bind_text(table.to_owned())
                .limit(RowLimit::DEFAULT),
        )
        .await?;
    let mut dependents = Vec::with_capacity(dep_rows.len());
    for row in dep_rows {
        dependents.push(row.get::<String>("sql")?);
    }

    let info_rows = runner
        .fetch_all_async(
            "select name, hidden from pragma_table_xinfo(?, ?)",
            QueryOptions::new()
                .bind_text(table.to_owned())
                .bind_text(schema.to_owned())
                .limit(RowLimit::DEFAULT),
        )
        .await?;
    let copied = collect_copied_columns(info_rows, &rebuild.generated)?;
    refuse_local_active_cascades(runner, master, schema, table).await?;
    Ok((create_sql, dependents, copied))
}

async fn refuse_local_active_cascades<'s>(
    runner: &mut (dyn local::Transaction<'s> + 's),
    master: &str,
    schema: &str,
    table: &str,
) -> Result<(), DbError> {
    let enforced = local_scalar_opt_i64(runner, "pragma foreign_keys", QueryOptions::new()).await?;
    if enforced != Some(1) {
        return Ok(());
    }
    let ref_sql = format!(
        "select distinct m.name from {master} m, pragma_foreign_key_list(m.name, ?) f \
         where m.type = 'table' and m.name <> ? collate nocase and f.\"table\" = ? collate nocase \
         order by m.name"
    );
    let rows = runner
        .fetch_all_async(
            &ref_sql,
            QueryOptions::new()
                .bind_text(schema.to_owned())
                .bind_text(table.to_owned())
                .bind_text(table.to_owned())
                .limit(RowLimit::DEFAULT),
        )
        .await?;
    for row in rows {
        let other: String = row.get("name")?;
        let exists_sql = format!(
            "select exists (select 1 from {})",
            sqlite_qualified(schema, &other)
        );
        if local_scalar_opt_i64(runner, &exists_sql, QueryOptions::new()).await? == Some(1) {
            return Err(DbError::new(ErrorKind::Constraint));
        }
    }
    Ok(())
}

async fn copy_local_sequence<'s>(
    runner: &mut (dyn local::Transaction<'s> + 's),
    master: &str,
    schema: &str,
    table: &str,
    temporary: &str,
) -> Result<(), DbError> {
    let sequences = sqlite_qualified(schema, "sqlite_sequence");
    let seq_exists = local_scalar_opt_i64(
        runner,
        &format!("select count(*) from {master} where type = 'table' and name = 'sqlite_sequence'"),
        QueryOptions::new(),
    )
    .await?;
    if seq_exists.unwrap_or(0) > 0 {
        let del_seq = format!(
            "delete from {sequences} where name = {}",
            quote_sqlite_text(temporary)
        );
        runner.execute_async(&del_seq, QueryOptions::new()).await?;
        let ins_seq = format!(
            "insert into {sequences} (name, seq) select {}, seq from {sequences} where name = {} collate nocase",
            quote_sqlite_text(temporary),
            quote_sqlite_text(table)
        );
        runner.execute_async(&ins_seq, QueryOptions::new()).await?;
    }
    Ok(())
}

async fn rename_local_unchecked<'s>(
    runner: &mut (dyn local::Transaction<'s> + 's),
    from_qualified: &str,
    to_unquoted: &str,
) -> Result<(), DbError> {
    let toggle_legacy = runner.dialect() != Some(Dialect::LibSql);
    let legacy = if toggle_legacy {
        local_scalar_opt_i64(runner, "pragma legacy_alter_table", QueryOptions::new()).await?
    } else {
        Some(1)
    };
    if toggle_legacy && legacy != Some(1) {
        runner
            .execute_async("pragma legacy_alter_table = on", QueryOptions::new())
            .await?;
    }
    let rename_sql = format!(
        "alter table {from_qualified} rename to {}",
        quote_sqlite_ident(to_unquoted)
    );
    let renamed = runner.execute_async(&rename_sql, QueryOptions::new()).await;
    if toggle_legacy && legacy != Some(1) {
        let _ = runner
            .execute_async("pragma legacy_alter_table = off", QueryOptions::new())
            .await;
    }
    renamed.map(|_| ())
}

async fn drop_local_columns<'s>(
    runner: &mut (dyn local::Transaction<'s> + 's),
    table_ref: &TableRef,
    columns: &[String],
    if_exists: bool,
) -> Result<(), DbError> {
    let schema = sqlite_schema_name(table_ref);
    let table = table_ref.table.as_str();
    let existing_rows = runner
        .fetch_all_async(
            "select name from pragma_table_xinfo(?, ?)",
            QueryOptions::new()
                .bind_text(table.to_owned())
                .bind_text(schema.to_owned())
                .limit(RowLimit::DEFAULT),
        )
        .await?;
    let targets = filter_drop_targets(existing_rows, columns, if_exists)?;
    if targets.is_empty() {
        return Ok(());
    }

    let index_rows = runner
        .fetch_all_async(
            "select l.name as index_name, i.name as column_name \
             from pragma_index_list(?, ?) l, pragma_index_info(l.name, ?) i \
             where l.origin = 'c'",
            QueryOptions::new()
                .bind_text(table.to_owned())
                .bind_text(schema.to_owned())
                .bind_text(schema.to_owned())
                .limit(RowLimit::DEFAULT),
        )
        .await?;
    for index in collect_covering_indexes(index_rows, &targets)? {
        let drop_idx = format!("drop index {}", sqlite_qualified(schema, &index));
        runner.execute_async(&drop_idx, QueryOptions::new()).await?;
    }

    let table_qual = sqlite_qualified(schema, table);
    for col in targets {
        let drop_col = format!(
            "alter table {table_qual} drop column {}",
            quote_sqlite_ident(&col)
        );
        runner.execute_async(&drop_col, QueryOptions::new()).await?;
    }
    Ok(())
}

async fn rename_local_index<'s>(
    runner: &mut (dyn local::Transaction<'s> + 's),
    table_ref: &TableRef,
    from: &str,
    to: &str,
) -> Result<(), DbError> {
    let schema = sqlite_schema_name(table_ref);
    let master = sqlite_qualified(schema, "sqlite_master");
    let query_sql =
        format!("select sql from {master} where type = 'index' and name = ? collate nocase");
    let Some(create_sql) = local_scalar_opt_text(
        runner,
        &query_sql,
        QueryOptions::new().bind_text(from.to_owned()),
    )
    .await?
    else {
        return Err(DbError::new(ErrorKind::Server));
    };

    let renamed_sql = rewrite_create_index_name(&create_sql, to)
        .ok_or_else(|| DbError::new(ErrorKind::Server))?;
    let drop_sql = format!("drop index {}", sqlite_qualified(schema, from));
    runner.execute_async(&drop_sql, QueryOptions::new()).await?;
    runner
        .execute_async(&renamed_sql, QueryOptions::new())
        .await?;
    Ok(())
}

async fn truncate_local_sequence<'s>(
    runner: &mut (dyn local::Transaction<'s> + 's),
    table_ref: &TableRef,
) -> Result<(), DbError> {
    let schema = sqlite_schema_name(table_ref);
    let master = sqlite_qualified(schema, "sqlite_master");
    let has_seq = local_scalar_opt_i64(
        runner,
        &format!("select count(*) from {master} where type = 'table' and name = 'sqlite_sequence'"),
        QueryOptions::new(),
    )
    .await?;
    if has_seq.unwrap_or(0) > 0 {
        let sequences = sqlite_qualified(schema, "sqlite_sequence");
        let del = format!(
            "delete from {sequences} where name = {} collate nocase",
            quote_sqlite_text(table_ref.table.as_str())
        );
        runner.execute_async(&del, QueryOptions::new()).await?;
    }
    Ok(())
}

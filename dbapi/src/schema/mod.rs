//! Laravel-style Rust schema/DDL builder, SQLite table rebuilds, and multi-dialect introspection.
//!
//! Construct portable schemas using either:
//! 1. **Direct execution** via `.schema()` on any [`Pool`], [`Session`], or [`Transaction`]:
//!    ```no_run
//!    use neotales_dbapi::{DbError, Pool};
//!    use neotales_dbapi::schema::prelude::*;
//!
//!    async fn migrate(pool: &dyn Pool) -> Result<(), DbError> {
//!        pool.schema()
//!            .create("posts", |table| {
//!                table.id();
//!                table.foreign_id("user_id").constrained().cascade_on_delete();
//!                table.string("title");
//!                table.text("body").nullable();
//!                table.integer("votes").default(0);
//!                table.timestamps();
//!                table.check("posts_votes_nonneg", col("votes").ge(0));
//!            })
//!            .await
//!    }
//!    ```
//! 2. **Driver-free DDL planning** via [`SchemaBuilder`] / [`SchemaPlan`] to generate SQL scripts
//!    (including automatic reversible `down` scripts) for [`Dialect`] targets or `neotales-migration`.

use std::fmt;
use std::future::IntoFuture;

use crate::query::fluent::QueryTarget;
use crate::{
    DbError, DbFuture, Dialect, ErrorKind, Pool, QueryOptions, RowLimit, Session, Transaction,
    TxOptions, Value,
};

pub mod blueprint;
pub mod check;
mod compile;
mod dialect_sql;
pub use dialect_sql::{DialectBranch, DialectSql, TrustedScriptPreview};
pub mod inspect;
pub mod local;
mod mssql;
mod sqlite;

mod drops;
pub use blueprint::{
    AlterTable, Blueprint, ColumnDefinition, CreateIndex, CreateSchema, CreateTable, CreateView,
    Deferral, DropColumns, DropIndex, DropSchema, DropTable, DropView, EnsureExtension,
    ForeignColumns, ForeignKeyDefinition, IndexColumn, IndexDefinition, IndexDirection, IndexKind,
    IndexRef, IntoColumns, IntoIndexName, IntoSchemaTable, Lock, PartialIndexFallback,
    ReferentialAction, RenameIndex, RenameTable, SchemaOp, Timestamps, TruncateTable, ViewBody,
    create_view, drop_view,
};
pub use drops::{DropFunction, DropTrigger, PgArgType, drop_function, drop_trigger};
pub use inspect::{
    ColumnInfo, ForeignKeyInfo, IndexInfo, TableInfo, TypeKind, UserTypeInfo, ViewInfo,
};
pub use local::{LocalSchema, LocalSchemaChange};
#[doc(hidden)]
pub use mssql::{CREATE_SCHEMA_GUARD_PREFIX, DROP_DEFAULT_PREFIX, guarded_create_schema};

/// Opt-in rendering defaults. Explicit qualifiers always take precedence.
#[derive(Clone, Debug, Default)]
pub struct SchemaCompileOptions {
    schemas: Vec<(Dialect, crate::query::Ident)>,
    mssql_restrict: bool,
}

impl SchemaCompileOptions {
    /// Sets the default qualifier for a dialect; the last setting wins.
    ///
    /// Explicit qualifiers win, then this default, then no qualifier. Resolution happens
    /// separately for each DDL object and foreign-key target, in both migration directions.
    /// Raw SQL, embedded SELECTs, schema objects and temporary tables are not prefixed.
    /// Use `public` for PostgreSQL runners with `search_path = pg_catalog`, or `dbo`
    /// for MSSQL; neither is an implicit default.
    #[must_use]
    pub fn default_schema(mut self, dialect: Dialect, schema: crate::query::Ident) -> Self {
        self.schemas.retain(|(key, _)| *key != dialect);
        self.schemas.push((dialect, schema));
        self
    }

    /// Maps MSSQL foreign-key RESTRICT actions to NO ACTION, on delete and update.
    #[must_use]
    pub const fn mssql_restrict_as_no_action(mut self) -> Self {
        self.mssql_restrict = true;
        self
    }
}

use compile::{Step, requires_non_transactional_postgres};
use sqlite::SqliteTask;

/// Ergonomic imports for schema blueprints, DDL operations, and expressions (`col`, `Expr`).
pub mod prelude {
    pub use super::{
        AlterTable, Blueprint, ColumnDefinition, CreateIndex, CreateSchema, CreateTable,
        CreateView, DialectBranch, DialectSql, DropColumns, DropFunction, DropIndex, DropSchema,
        DropTable, DropTrigger, DropView, EnsureExtension, ForeignKeyDefinition, IndexColumn,
        IndexDefinition, IndexDirection, IndexKind, Lock, PartialIndexFallback, PgArgType,
        ReferentialAction, RenameIndex, RenameTable, Schema, SchemaBuilder, SchemaCompileOptions,
        SchemaOp, SchemaOpPreview, SchemaOperationPreview, SchemaPlan, SchemaPlanPreview,
        TruncateTable, TrustedScriptPreview, ViewBody, check, create_view, drop_function,
        drop_trigger, drop_view,
    };
    pub use crate::query::{Expr, TableRef, prelude::col};
    pub use crate::{DialectSwitch, PoolQueryExt, SessionQueryExt, TransactionQueryExt};
}

/// Ordered collection of schema operations that renders deterministically per [`Dialect`] and can
/// automatically synthesize reversible `down` plans.
///
/// PostgreSQL online indexes execute outside a transaction and an online-only plan
/// is not atomic. Split online indexes from all other operations into separate
/// plans; mixed plans are rejected before checkout or dispatch. MSSQL raw SQL
/// cannot be compiled or executed through this API: use explicit [`DialectSql`] for batches.
#[derive(Clone, Default)]
pub struct SchemaPlan {
    ops: Vec<SchemaOp>,
}

impl fmt::Debug for SchemaPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SchemaPlan")
            .field("op_count", &self.ops.len())
            .finish_non_exhaustive()
    }
}

/// Ordered offline preview. Execution still requires revalidation on the target.
#[derive(Debug)]
#[non_exhaustive]
pub struct SchemaPlanPreview {
    /// One result for each original operation, in order.
    pub operations: Vec<SchemaOperationPreview>,
}

impl SchemaPlanPreview {
    /// Creates a value with the required fields and safe defaults.
    #[must_use]
    pub fn new(operations: Vec<SchemaOperationPreview>) -> Self {
        Self { operations }
    }
    /// Sets `operations`; all other fields retain their current values.
    #[must_use]
    pub fn with_operations(mut self, operations: Vec<SchemaOperationPreview>) -> Self {
        self.operations = operations;
        self
    }
}

/// Original operation location and its dialect-specific compilation outcome.
#[derive(Debug)]
#[non_exhaustive]
pub struct SchemaOperationPreview {
    /// Zero-based operation index.
    pub op_index: usize,
    /// Explicit compilation dialect.
    pub dialect: Dialect,
    /// Static SQL or the reason static compilation cannot complete.
    pub outcome: SchemaOpPreview,
}

impl SchemaOperationPreview {
    /// Creates a value with the required fields and safe defaults.
    #[must_use]
    pub fn new(op_index: usize, dialect: Dialect, outcome: SchemaOpPreview) -> Self {
        Self {
            op_index,
            dialect,
            outcome,
        }
    }
    /// Sets `op_index`; all other fields retain their current values.
    #[must_use]
    pub fn with_op_index(mut self, op_index: usize) -> Self {
        self.op_index = op_index;
        self
    }
    /// Sets `dialect`; all other fields retain their current values.
    #[must_use]
    pub fn with_dialect(mut self, dialect: Dialect) -> Self {
        self.dialect = dialect;
        self
    }
    /// Sets `outcome`; all other fields retain their current values.
    #[must_use]
    pub fn with_outcome(mut self, outcome: SchemaOpPreview) -> Self {
        self.outcome = outcome;
        self
    }
}

/// Offline compilation classification; a live SQLite rebuild is not unsupported DDL.
#[non_exhaustive]
pub enum SchemaOpPreview {
    /// An explicitly selected no-op.
    Skipped,
    /// Exact trusted native submissions.
    TrustedScript(TrustedScriptPreview),
    /// Exact statements, including configured qualification.
    Static(Vec<String>),
    /// Execution needs live schema inspection (for example a SQLite table rebuild).
    RequiresLiveInspection,
    /// Valid operation not supported on this dialect.
    Unsupported,
    /// Invalid operation with a safe database error.
    Invalid(DbError),
}
impl std::fmt::Debug for SchemaOpPreview {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Skipped => f.write_str("Skipped"),
            Self::TrustedScript(preview) => preview.fmt(f),
            Self::Static(sql) => f
                .debug_struct("Static")
                .field("statements", &sql.len())
                .field("sql", &"[redacted sql]")
                .finish(),
            Self::RequiresLiveInspection => f.write_str("RequiresLiveInspection"),
            Self::Unsupported => f.write_str("Unsupported"),
            Self::Invalid(err) => f.debug_tuple("Invalid").field(err).finish(),
        }
    }
}

impl SchemaPlan {
    /// Creates an empty plan.
    #[must_use]
    pub const fn new() -> Self {
        Self { ops: Vec::new() }
    }
    /// Appends a standalone operation.
    #[must_use]
    pub fn with(mut self, op: impl Into<SchemaOp>) -> Self {
        self.ops.push(op.into());
        self
    }
    /// Creates a fluent schema builder.
    #[must_use]
    pub fn builder() -> SchemaBuilder {
        SchemaBuilder::new()
    }
    /// Classifies every operation without a connection; static APIs remain strict.
    ///
    /// Live application uses default compile options, not the options passed here.
    /// A preview with nondefault qualifiers can therefore differ from executed,
    /// unqualified SQL. Use matching defaults when comparing a preview to live application.
    ///
    /// # Errors
    /// Reserved for whole-plan validation failures. Per-operation failures appear in the preview.
    pub fn preview(
        &self,
        dialect: Dialect,
        options: &SchemaCompileOptions,
    ) -> Result<SchemaPlanPreview, DbError> {
        let operations = self
            .ops
            .iter()
            .enumerate()
            .map(|(op_index, op)| {
                let outcome = match compile::plan_with_options(dialect, op, options) {
                    Ok(steps) if steps.is_empty() => SchemaOpPreview::Skipped,
                    Ok(steps) if steps.iter().any(|s| matches!(s, Step::Trusted(_))) => {
                        SchemaOpPreview::TrustedScript(TrustedScriptPreview(
                            steps
                                .into_iter()
                                .filter_map(|s| match s {
                                    Step::Trusted(step) => Some(step.sql),
                                    Step::Sql(sql) => Some(sql),
                                    Step::Raw(sql) | Step::Batch(sql) => Some(*sql),
                                    Step::Sqlite(_) => None,
                                })
                                .collect(),
                        ))
                    }
                    Ok(steps)
                        if steps
                            .iter()
                            .any(|step| matches!(step, compile::Step::Sqlite(_))) =>
                    {
                        SchemaOpPreview::RequiresLiveInspection
                    }
                    Ok(steps) => SchemaOpPreview::Static(
                        steps
                            .into_iter()
                            .filter_map(|step| match step {
                                compile::Step::Sql(sql) => Some(sql),
                                compile::Step::Raw(sql) | compile::Step::Batch(sql) => Some(*sql),
                                compile::Step::Trusted(step) => Some(step.sql),
                                compile::Step::Sqlite(_) => None,
                            })
                            .collect(),
                    ),
                    Err(err) if err.kind() == ErrorKind::Unsupported => {
                        SchemaOpPreview::Unsupported
                    }
                    Err(err) => SchemaOpPreview::Invalid(err),
                };
                SchemaOperationPreview {
                    op_index,
                    dialect,
                    outcome,
                }
            })
            .collect();
        Ok(SchemaPlanPreview { operations })
    }
    /// Wraps a sequence of [`SchemaOp`]s into a [`SchemaPlan`].
    #[must_use]
    pub const fn from_ops(ops: Vec<SchemaOp>) -> Self {
        Self { ops }
    }

    /// Returns the ordered DDL operations in this plan.
    #[must_use]
    pub fn ops(&self) -> &[SchemaOp] {
        &self.ops
    }

    /// Returns `true` when the plan contains no operations.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    /// Returns the number of operations in this plan.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.ops.len()
    }

    /// Compiles every operation in order into ordered SQL submissions for `dialect`.
    ///
    /// A submission is not necessarily a single statement: explicitly trusted native units and
    /// isolated SQL Server batches retain their internal statement boundaries.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] or [`ErrorKind::Unsupported`] if any operation is
    /// invalid, unsupported on `dialect`, or requires live SQLite schema inspection.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        self.to_sql_with_options(dialect, &SchemaCompileOptions::default())
    }

    /// Renders with opt-in defaults, leaving raw SQL and embedded SELECTs unchanged.
    ///
    /// # Errors
    /// Returns validation or unsupported-operation errors.
    pub fn to_sql_with_options(
        &self,
        dialect: Dialect,
        options: &SchemaCompileOptions,
    ) -> Result<Vec<String>, DbError> {
        let mut all = Vec::new();
        for op in &self.ops {
            all.extend(compile::render_sql_only_with_options(dialect, op, options)?);
        }
        Ok(all)
    }

    /// Compiles this plan into a semicolon-separated SQL migration script for `dialect`.
    ///
    /// # Errors
    /// Returns any rendering error produced by [`Self::to_sql`].
    pub fn to_script(&self, dialect: Dialect) -> Result<String, DbError> {
        self.to_script_with_options(dialect, &SchemaCompileOptions::default())
    }

    /// Renders a script with opt-in compilation defaults.
    ///
    /// # Errors
    /// Returns errors from [`Self::to_sql_with_options`].
    pub fn to_script_with_options(
        &self,
        dialect: Dialect,
        options: &SchemaCompileOptions,
    ) -> Result<String, DbError> {
        self.compile_script_indexed(dialect, options)
            .map_err(|(_, err)| err)
    }

    /// Compiles and frames a script once, retaining the source operation for any failure.
    ///
    /// # Errors
    /// Returns the zero-based operation index and its compilation or framing error.
    pub fn compile_script_indexed(
        &self,
        dialect: Dialect,
        options: &SchemaCompileOptions,
    ) -> Result<String, (usize, DbError)> {
        let framed = self.ops.iter().any(|op| {
            matches!(op, SchemaOp::DialectSql(_))
                || (dialect == Dialect::Mssql && compile::may_emit_mssql_batch(op))
        });
        if !framed {
            let mut statements = Vec::new();
            for (index, op) in self.ops.iter().enumerate() {
                statements.extend(
                    compile::render_sql_only_with_options(dialect, op, options)
                        .map_err(|err| (index, err))?,
                );
            }
            return Ok(join_sql_script(&statements));
        }
        let mut steps = Vec::new();
        for (index, op) in self.ops.iter().enumerate() {
            let compiled =
                compile::plan_with_options(dialect, op, options).map_err(|err| (index, err))?;
            steps.extend(compiled.into_iter().map(|step| (index, step)));
        }
        let isolated = dialect == Dialect::Mssql
            && steps.iter().any(|(_, s)| match s {
                Step::Batch(_) => true,
                Step::Trusted(step) => step.batch_isolated,
                _ => false,
            });
        if isolated {
            for (index, step) in &steps {
                let sql = match step {
                    Step::Sql(sql) => Some(sql.as_str()),
                    Step::Raw(sql) | Step::Batch(sql) => Some(sql.as_str()),
                    _ => None,
                };
                if let Some(sql) = sql {
                    let batches = crate::sql_server_batches::split_batches(sql)
                        .map_err(|_| (*index, DbError::new(ErrorKind::InvalidArgument)))?;
                    // Adding trusted neighbors must not promote RawSql into a GO script.
                    if batches.len() != 1 || batches[0] != sql {
                        return Err((*index, DbError::new(ErrorKind::InvalidArgument)));
                    }
                }
            }
        }
        let statements = steps
            .into_iter()
            .map(|(index, step)| match step {
                Step::Sql(sql) => Ok((index, sql, false)),
                Step::Raw(sql) | Step::Batch(sql) => Ok((index, *sql, false)),
                Step::Trusted(step) => Ok((index, step.sql, true)),
                Step::Sqlite(_) => Err((index, DbError::new(ErrorKind::Unsupported))),
            })
            .collect::<Result<Vec<_>, _>>()?;
        if isolated {
            return Ok(statements
                .into_iter()
                .map(|(_, sql, _)| sql)
                .collect::<Vec<_>>()
                .join("\nGO\n"));
        }
        // A newline before the terminator prevents a trailing line comment swallowing it.
        Ok(statements
            .into_iter()
            .map(|(index, sql, trusted)| {
                if trusted {
                    // DialectBranch already validated this exact unit during compilation.
                    Ok(format!("{sql}\n;"))
                } else {
                    crate::trusted_sql::terminate(&sql, dialect).map_err(|err| (index, err))
                }
            })
            .collect::<Result<Vec<_>, _>>()?
            .join("\n"))
    }

    /// Automatically synthesizes a rollback [`SchemaPlan`] by reversing every operation in reverse
    /// order, returning `None` if any operation is destructive or non-invertible, including
    /// temporary creates whose drop could otherwise target a permanent namesake.
    #[must_use]
    pub fn to_down_plan(&self) -> Option<Self> {
        let mut reversed = Vec::with_capacity(self.ops.len());
        for op in self.ops.iter().rev() {
            reversed.push(op.reverse()?);
        }
        Some(Self { ops: reversed })
    }

    /// Compiles `(up_script, down_script)` strings for `dialect` (suitable for `neotales_migration::Migration::new`).
    ///
    /// # Errors
    /// Returns any rendering error produced when compiling the `up` or reversible `down` script.
    pub fn to_migration_scripts(
        &self,
        dialect: Dialect,
    ) -> Result<(String, Option<String>), DbError> {
        self.to_migration_scripts_with_options(dialect, &SchemaCompileOptions::default())
    }

    /// Renders up and automatic down using the same opt-in defaults.
    ///
    /// # Errors
    /// Returns validation or unsupported-operation errors in either direction.
    pub fn to_migration_scripts_with_options(
        &self,
        dialect: Dialect,
        options: &SchemaCompileOptions,
    ) -> Result<(String, Option<String>), DbError> {
        let up = self.to_script_with_options(dialect, options)?;
        let down = match self.to_down_plan() {
            Some(down_plan) => Some(down_plan.to_script_with_options(dialect, options)?),
            None => None,
        };
        Ok((up, down))
    }

    /// Executes every operation in this plan against `pool`.
    ///
    /// # Errors
    /// Returns dialect, validation, or provider execution errors.
    pub async fn execute_on_pool(&self, pool: &dyn Pool) -> Result<(), DbError> {
        execute_ops_on_pool(pool, &self.ops).await
    }

    /// Executes every operation in this plan against `session`.
    ///
    /// # Errors
    /// Returns dialect, validation, or provider execution errors.
    pub async fn execute_on_session(&self, session: &mut dyn Session) -> Result<(), DbError> {
        let dialect = session
            .dialect()
            .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
        execute_ops_on_session(session, dialect, &self.ops).await
    }

    /// Executes every operation in this plan inside `tx`.
    ///
    /// # Errors
    /// Returns dialect, validation, or provider execution errors.
    pub async fn execute_on_tx<'s>(
        &self,
        tx: &mut (dyn Transaction<'s> + 's),
    ) -> Result<(), DbError> {
        let dialect = tx
            .dialect()
            .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
        execute_ops_on_tx(tx, dialect, &self.ops).await
    }

    /// Acquires a session from a local (`!Send`) `pool` and executes every operation in this plan.
    ///
    /// # Errors
    /// Returns dialect, validation, or provider execution errors.
    pub async fn execute_on_local_pool(
        &self,
        pool: &dyn crate::local::Pool,
    ) -> Result<(), DbError> {
        local::execute_local_ops_on_pool(pool, &self.ops).await
    }

    /// Executes every operation in this plan against a local (`!Send`) `session`.
    ///
    /// # Errors
    /// Returns dialect, validation, or provider execution errors.
    pub async fn execute_on_local_session(
        &self,
        session: &mut dyn crate::local::Session,
    ) -> Result<(), DbError> {
        let dialect = session
            .dialect()
            .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
        local::execute_local_ops_on_session(session, dialect, &self.ops).await
    }

    /// Executes every operation in this plan inside a local (`!Send`) transaction `tx`.
    ///
    /// # Errors
    /// Returns dialect, validation, or provider execution errors.
    pub async fn execute_on_local_tx<'s>(
        &self,
        tx: &mut (dyn crate::local::Transaction<'s> + 's),
    ) -> Result<(), DbError> {
        let dialect = tx
            .dialect()
            .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
        local::execute_local_ops_on_tx(tx, dialect, &self.ops).await
    }
}

/// Fluent, driver-free DDL builder producing a [`SchemaPlan`].
#[derive(Clone, Default)]
pub struct SchemaBuilder {
    ops: Vec<SchemaOp>,
}

impl fmt::Debug for SchemaBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SchemaBuilder")
            .field("op_count", &self.ops.len())
            .finish_non_exhaustive()
    }
}

impl SchemaBuilder {
    /// Creates an empty [`SchemaBuilder`].
    #[must_use]
    pub const fn new() -> Self {
        Self { ops: Vec::new() }
    }

    /// Laravel-style alias for [`Self::create_table`].
    #[must_use]
    pub fn create(self, table: impl IntoSchemaTable, define: impl FnOnce(&mut Blueprint)) -> Self {
        self.create_table(table, define)
    }

    /// Appends a `CREATE TABLE` operation.
    #[must_use]
    pub fn create_table(
        self,
        table: impl IntoSchemaTable,
        define: impl FnOnce(&mut Blueprint),
    ) -> Self {
        self.op(CreateTable::new(table, define))
    }

    /// Laravel-style alias for [`Self::create_table_if_not_exists`].
    #[must_use]
    pub fn create_if_not_exists(
        self,
        table: impl IntoSchemaTable,
        define: impl FnOnce(&mut Blueprint),
    ) -> Self {
        self.create_table_if_not_exists(table, define)
    }

    /// Appends a `CREATE TABLE IF NOT EXISTS` operation.
    #[must_use]
    pub fn create_table_if_not_exists(
        self,
        table: impl IntoSchemaTable,
        define: impl FnOnce(&mut Blueprint),
    ) -> Self {
        self.op(CreateTable::new(table, define).if_not_exists())
    }

    /// Laravel-style alias for [`Self::alter_table`].
    #[must_use]
    pub fn table(self, table: impl IntoSchemaTable, define: impl FnOnce(&mut Blueprint)) -> Self {
        self.alter_table(table, define)
    }

    /// Appends an `ALTER TABLE` operation.
    #[must_use]
    pub fn alter_table(
        self,
        table: impl IntoSchemaTable,
        define: impl FnOnce(&mut Blueprint),
    ) -> Self {
        self.op(AlterTable::new(table, define))
    }

    /// Laravel-style alias for [`Self::drop_table`].
    #[must_use]
    pub fn drop(self, table: impl IntoSchemaTable) -> Self {
        self.drop_table(table)
    }

    /// Appends a `DROP TABLE` operation.
    #[must_use]
    pub fn drop_table(self, table: impl IntoSchemaTable) -> Self {
        self.op(DropTable::new(table))
    }

    /// Laravel-style alias for [`Self::drop_table_if_exists`].
    #[must_use]
    pub fn drop_if_exists(self, table: impl IntoSchemaTable) -> Self {
        self.drop_table_if_exists(table)
    }

    /// Appends a `DROP TABLE IF EXISTS` operation.
    #[must_use]
    pub fn drop_table_if_exists(self, table: impl IntoSchemaTable) -> Self {
        self.op(DropTable::new(table).if_exists())
    }

    /// Appends a `DROP TABLE IF EXISTS ... CASCADE` operation where supported (PostgreSQL).
    #[must_use]
    pub fn drop_cascade(self, table: impl IntoSchemaTable) -> Self {
        self.op(DropTable::new(table).if_exists().cascade())
    }

    /// Laravel-style alias for [`Self::rename_table`].
    #[must_use]
    pub fn rename(self, from: impl IntoSchemaTable, to: impl IntoSchemaTable) -> Self {
        self.rename_table(from, to)
    }

    /// Appends a table rename operation.
    #[must_use]
    pub fn rename_table(self, from: impl IntoSchemaTable, to: impl IntoSchemaTable) -> Self {
        self.op(RenameTable::new(from, to))
    }

    /// Laravel-style alias for [`Self::truncate_table`].
    #[must_use]
    pub fn truncate(self, table: impl IntoSchemaTable) -> Self {
        self.truncate_table(table)
    }

    /// Appends a `TRUNCATE TABLE` operation.
    #[must_use]
    pub fn truncate_table(self, table: impl IntoSchemaTable) -> Self {
        self.op(TruncateTable::new(table))
    }

    /// Appends a `TRUNCATE TABLE` operation that resets auto-increment/identity sequences where supported.
    #[must_use]
    pub fn truncate_restart_identity(self, table: impl IntoSchemaTable) -> Self {
        self.op(TruncateTable::new(table).restart_identity())
    }

    /// Appends a standalone index creation on `table(columns...)`.
    #[must_use]
    pub fn create_index(self, table: impl IntoSchemaTable, columns: impl IntoColumns) -> Self {
        self.op(CreateIndex::new(table, columns))
    }

    /// Appends a standalone index drop on `table` by index name or column list.
    #[must_use]
    pub fn drop_index(self, table: impl IntoSchemaTable, index: impl IntoIndexName) -> Self {
        self.op(DropIndex::new(table, index))
    }

    /// Appends a standalone `DROP INDEX IF EXISTS` on `table` by index name or column list.
    #[must_use]
    pub fn drop_index_if_exists(
        self,
        table: impl IntoSchemaTable,
        index: impl IntoIndexName,
    ) -> Self {
        self.op(DropIndex::new(table, index).if_exists())
    }

    /// Appends an index rename on `table` from `from` to `to`.
    #[must_use]
    pub fn rename_index(
        self,
        table: impl IntoSchemaTable,
        from: impl Into<String>,
        to: impl Into<String>,
    ) -> Self {
        self.op(RenameIndex::new(table, from, to))
    }

    /// Appends a view backed by a typed [`crate::query::Select`] query.
    #[must_use]
    pub fn create_view(self, view: impl IntoSchemaTable, query: impl Into<ViewBody>) -> Self {
        self.op(CreateView::new(view, query))
    }

    /// Appends a conditional view create without taking ownership of a pre-existing view.
    #[must_use]
    pub fn create_view_if_not_exists(
        self,
        view: impl IntoSchemaTable,
        body: impl Into<ViewBody>,
    ) -> Self {
        self.op(CreateView::new(view, body).if_not_exists())
    }

    /// Appends a `CREATE OR REPLACE VIEW` operation where supported.
    #[must_use]
    pub fn create_or_replace_view(
        self,
        view: impl IntoSchemaTable,
        query: impl Into<ViewBody>,
    ) -> Self {
        self.op(CreateView::new(view, query).or_replace())
    }

    /// Appends a `CREATE MATERIALIZED VIEW` operation where supported (PostgreSQL, `ClickHouse`).
    #[must_use]
    pub fn create_materialized_view(
        self,
        view: impl IntoSchemaTable,
        query: impl Into<ViewBody>,
    ) -> Self {
        self.op(CreateView::new(view, query).materialized())
    }

    /// Appends a `DROP VIEW` operation.
    #[must_use]
    pub fn drop_view(self, view: impl IntoSchemaTable) -> Self {
        self.op(DropView::new(view))
    }

    /// Appends a `DROP VIEW IF EXISTS` operation.
    #[must_use]
    pub fn drop_view_if_exists(self, view: impl IntoSchemaTable) -> Self {
        self.op(DropView::new(view).if_exists())
    }

    /// Appends a schema/namespace creation operation.
    #[must_use]
    pub fn create_schema(self, name: impl Into<String>) -> Self {
        self.op(CreateSchema::new(name))
    }

    /// Appends a `CREATE SCHEMA/DATABASE IF NOT EXISTS` operation.
    #[must_use]
    pub fn create_schema_if_not_exists(self, name: impl Into<String>) -> Self {
        self.op(CreateSchema::new(name).if_not_exists())
    }

    /// Appends a schema/namespace drop operation.
    #[must_use]
    pub fn drop_schema(self, name: impl Into<String>) -> Self {
        self.op(DropSchema::new(name))
    }

    /// Appends a `DROP SCHEMA/DATABASE IF EXISTS` operation.
    #[must_use]
    pub fn drop_schema_if_exists(self, name: impl Into<String>) -> Self {
        self.op(DropSchema::new(name).if_exists())
    }

    /// Appends a PostgreSQL `CREATE EXTENSION IF NOT EXISTS` operation.
    #[must_use]
    pub fn ensure_extension(self, name: impl Into<String>) -> Self {
        self.op(EnsureExtension::new(name))
    }

    /// Appends a PostgreSQL `CREATE EXTENSION IF NOT EXISTS vector` (`pgvector`) operation.
    #[must_use]
    pub fn ensure_vector_extension(self) -> Self {
        self.op(EnsureExtension::vector())
    }

    /// Appends a raw DDL statement string.
    ///
    /// MSSQL compilation rejects raw statements, including offline previews and
    /// migrations. Use [`DialectSql`] to opt into trusted batch execution.
    #[must_use]
    pub fn raw(mut self, sql: impl Into<String>) -> Self {
        self.ops.push(SchemaOp::RawSql(sql.into()));
        self
    }

    /// Appends a standalone [`SchemaOp`] or configured DDL builder (`CreateIndex`, `DropIndex`, `CreateView`, etc.).
    #[must_use]
    pub fn op(mut self, op: impl Into<SchemaOp>) -> Self {
        self.ops.push(op.into());
        self
    }

    /// Appends explicitly trusted dialect-selected DDL.
    #[must_use]
    pub fn dialect_sql(self, sql: DialectSql) -> Self {
        self.op(sql)
    }

    /// Finalizes this builder into an immutable [`SchemaPlan`].
    #[must_use]
    pub fn build(self) -> SchemaPlan {
        SchemaPlan { ops: self.ops }
    }
}

/// Fluent Laravel-style schema handle bound to a [`Pool`], [`Session`], or [`Transaction`].
pub struct Schema<'a, 'session> {
    pub(crate) target: QueryTarget<'a, 'session>,
}

impl fmt::Debug for Schema<'_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Schema")
            .field("dialect", &self.target.dialect())
            .finish_non_exhaustive()
    }
}

impl<'a, 'session> Schema<'a, 'session>
where
    'session: 'a,
{
    pub(crate) const fn new(target: QueryTarget<'a, 'session>) -> Self {
        Self { target }
    }

    fn change(self, ops: Vec<SchemaOp>) -> SchemaChange<'a, 'session> {
        SchemaChange {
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
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateTable(Box::new(CreateTable::new(
            table, define,
        )))])
    }

    /// Creates a table with `IF NOT EXISTS` where supported.
    pub fn create_if_not_exists(
        self,
        table: impl IntoSchemaTable,
        define: impl FnOnce(&mut Blueprint),
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateTable(Box::new(
            CreateTable::new(table, define).if_not_exists(),
        ))])
    }

    /// Alters an existing table (Laravel-style alias for [`Self::alter`]).
    pub fn table(
        self,
        table: impl IntoSchemaTable,
        define: impl FnOnce(&mut Blueprint),
    ) -> SchemaChange<'a, 'session> {
        self.alter(table, define)
    }

    /// Alters an existing table (adding/changing/renaming/dropping columns, indexes, keys, and checks).
    ///
    /// On SQLite/libSQL/D1, operations that SQLite cannot perform in place automatically rebuild the
    /// table within a transaction while preserving existing rows, auto-increment sequence state,
    /// indexes, and triggers.
    pub fn alter(
        self,
        table: impl IntoSchemaTable,
        define: impl FnOnce(&mut Blueprint),
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::AlterTable(Box::new(AlterTable::new(
            table, define,
        )))])
    }

    /// Drops a table (fails if absent).
    pub fn drop(self, table: impl IntoSchemaTable) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropTable(DropTable::new(table))])
    }

    /// Drops a table if it exists.
    pub fn drop_if_exists(self, table: impl IntoSchemaTable) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropTable(DropTable::new(table).if_exists())])
    }

    /// Drops a table if it exists with `CASCADE` where supported (PostgreSQL).
    pub fn drop_cascade(self, table: impl IntoSchemaTable) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropTable(
            DropTable::new(table).if_exists().cascade(),
        )])
    }

    /// Renames a table from `from` to `to`.
    pub fn rename(
        self,
        from: impl IntoSchemaTable,
        to: impl IntoSchemaTable,
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::RenameTable(RenameTable::new(from, to))])
    }

    /// Truncates all rows in `table` (uses `DELETE FROM` on SQLite-family dialects).
    pub fn truncate(self, table: impl IntoSchemaTable) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::TruncateTable(TruncateTable::new(table))])
    }

    /// Truncates all rows in `table` and resets auto-increment/identity sequences where supported.
    pub fn truncate_restart_identity(
        self,
        table: impl IntoSchemaTable,
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::TruncateTable(
            TruncateTable::new(table).restart_identity(),
        )])
    }

    /// Creates a secondary index on `table(columns)`.
    pub fn create_index(
        self,
        table: impl IntoSchemaTable,
        columns: impl IntoColumns,
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateIndex(Box::new(CreateIndex::new(
            table, columns,
        )))])
    }

    /// Drops an index by name or column list on `table`.
    pub fn drop_index(
        self,
        table: impl IntoSchemaTable,
        index: impl IntoIndexName,
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropIndex(DropIndex::new(table, index))])
    }

    /// Drops an index with `IF EXISTS` by name or column list on `table`.
    pub fn drop_index_if_exists(
        self,
        table: impl IntoSchemaTable,
        index: impl IntoIndexName,
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropIndex(
            DropIndex::new(table, index).if_exists(),
        )])
    }

    /// Renames an index on `table`.
    pub fn rename_index(
        self,
        table: impl IntoSchemaTable,
        from: impl Into<String>,
        to: impl Into<String>,
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::RenameIndex(RenameIndex::new(
            table, from, to,
        ))])
    }

    /// Creates a view backed by a typed [`crate::query::Select`] AST.
    pub fn create_view(
        self,
        view: impl IntoSchemaTable,
        query: impl Into<ViewBody>,
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateView(Box::new(CreateView::new(
            view, query,
        )))])
    }

    /// Creates a view only when missing, where supported.
    pub fn create_view_if_not_exists(
        self,
        view: impl IntoSchemaTable,
        body: impl Into<ViewBody>,
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![CreateView::new(view, body).if_not_exists().into()])
    }

    /// Creates or replaces a view backed by a typed [`crate::query::Select`] AST where supported.
    pub fn create_or_replace_view(
        self,
        view: impl IntoSchemaTable,
        query: impl Into<ViewBody>,
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateView(Box::new(
            CreateView::new(view, query).or_replace(),
        ))])
    }

    /// Creates a materialized view backed by a typed [`crate::query::Select`] AST where supported.
    pub fn create_materialized_view(
        self,
        view: impl IntoSchemaTable,
        query: impl Into<ViewBody>,
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateView(Box::new(
            CreateView::new(view, query).materialized(),
        ))])
    }

    /// Drops a view (fails if absent).
    pub fn drop_view(self, view: impl IntoSchemaTable) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropView(DropView::new(view))])
    }

    /// Drops a view if it exists.
    pub fn drop_view_if_exists(self, view: impl IntoSchemaTable) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropView(DropView::new(view).if_exists())])
    }

    /// Creates a schema/namespace (PostgreSQL, MySQL, MariaDB, MSSQL, `ClickHouse`).
    pub fn create_schema(self, name: impl Into<String>) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateSchema(CreateSchema::new(name))])
    }

    /// Creates a schema/namespace with `IF NOT EXISTS`.
    pub fn create_schema_if_not_exists(
        self,
        name: impl Into<String>,
    ) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::CreateSchema(
            CreateSchema::new(name).if_not_exists(),
        )])
    }

    /// Drops a schema/namespace.
    pub fn drop_schema(self, name: impl Into<String>) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropSchema(DropSchema::new(name))])
    }

    /// Drops a schema/namespace with `IF EXISTS`.
    pub fn drop_schema_if_exists(self, name: impl Into<String>) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::DropSchema(
            DropSchema::new(name).if_exists(),
        )])
    }

    /// Ensures a PostgreSQL extension exists (`CREATE EXTENSION IF NOT EXISTS`).
    pub fn ensure_extension(self, name: impl Into<String>) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::EnsureExtension(EnsureExtension::new(name))])
    }

    /// Ensures the PostgreSQL `vector` (`pgvector`) extension exists.
    pub fn ensure_vector_extension(self) -> SchemaChange<'a, 'session> {
        self.change(vec![SchemaOp::EnsureExtension(EnsureExtension::vector())])
    }

    /// Executes a standalone [`SchemaOp`] or configured DDL builder (`CreateIndex`, `DropIndex`, `CreateView`, etc.).
    pub fn op(self, op: impl Into<SchemaOp>) -> SchemaChange<'a, 'session> {
        self.change(vec![op.into()])
    }

    /// Executes explicitly trusted dialect-selected DDL.
    pub fn dialect_sql(self, sql: DialectSql) -> SchemaChange<'a, 'session> {
        self.op(sql)
    }

    /// Executes all operations in an existing [`SchemaPlan`].
    pub fn apply(self, plan: &SchemaPlan) -> SchemaChange<'a, 'session> {
        self.change(plan.ops.clone())
    }

    /// Runs `work` inside a transaction with foreign key enforcement disabled or deferred where
    /// supported, restoring enforcement before returning and checking deferred/pending references.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if called on an already-open transaction,
    /// [`ErrorKind::Unsupported`] on dialects without session FK toggles (`Mssql`, `ClickHouse`),
    /// [`ErrorKind::Constraint`] if deferred references fail verification on commit, or any error
    /// returned by `work`.
    pub async fn without_foreign_key_constraints<T, F>(self, work: F) -> Result<T, DbError>
    where
        F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, DbError>,
    {
        match self.target {
            QueryTarget::Pool(pool) => {
                let mut session = pool.acquire_async().await?;
                run_without_fk_on_session(&mut *session, work).await
            }
            QueryTarget::Session(session) => run_without_fk_on_session(session, work).await,
            QueryTarget::Tx(_) => Err(DbError::new(ErrorKind::InvalidArgument)),
            QueryTarget::Executor(_) => Err(DbError::new(ErrorKind::Unsupported)),
        }
    }

    /// Lists non-system tables visible to the connection/schema.
    ///
    /// # Errors
    /// Returns dialect or query errors.
    pub fn tables(self) -> DbFuture<'a, Vec<TableInfo>> {
        Box::pin(async move {
            let dialect = self.dialect()?;
            inspect::list_tables(self.target, dialect).await
        })
    }

    /// Checks whether `table` exists.
    ///
    /// # Errors
    /// Returns identifier validation, dialect, or query errors.
    pub fn has_table(self, table: impl IntoSchemaTable) -> DbFuture<'a, bool> {
        let table = table.into_schema_table();
        Box::pin(async move {
            let dialect = self.dialect()?;
            inspect::table_exists(self.target, dialect, table).await
        })
    }

    /// Lists all columns of `table` in definition order.
    ///
    /// # Errors
    /// Returns identifier validation, dialect, or query errors.
    pub fn columns(self, table: impl IntoSchemaTable) -> DbFuture<'a, Vec<ColumnInfo>> {
        let table = table.into_schema_table();
        Box::pin(async move {
            let dialect = self.dialect()?;
            inspect::list_columns(self.target, dialect, table).await
        })
    }

    /// Checks whether `table` has column `column` (case-insensitive).
    ///
    /// # Errors
    /// Returns identifier validation, dialect, or query errors.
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
    /// Returns identifier validation, dialect, or query errors.
    pub fn has_columns(
        self,
        table: impl IntoSchemaTable,
        columns: impl IntoColumns,
    ) -> DbFuture<'a, bool> {
        let table = table.into_schema_table();
        let columns = columns.into_columns();
        Box::pin(async move {
            let dialect = self.dialect()?;
            inspect::has_columns_match(self.target, dialect, table, columns).await
        })
    }

    /// Lists indexes and primary key for `table`.
    ///
    /// # Errors
    /// Returns identifier validation, dialect, or query errors.
    pub fn indexes(self, table: impl IntoSchemaTable) -> DbFuture<'a, Vec<IndexInfo>> {
        let table = table.into_schema_table();
        Box::pin(async move {
            let dialect = self.dialect()?;
            inspect::list_indexes(self.target, dialect, table).await
        })
    }

    /// Checks whether `table` has an index matching `index` (by name or column list).
    ///
    /// # Errors
    /// Returns identifier validation, dialect, or query errors.
    pub fn has_index(
        self,
        table: impl IntoSchemaTable,
        index: impl IntoIndexName,
    ) -> DbFuture<'a, bool> {
        let table = table.into_schema_table();
        let index = index.into_index_name();
        Box::pin(async move {
            let dialect = self.dialect()?;
            inspect::has_index_match(self.target, dialect, table, index, false).await
        })
    }

    /// Checks whether `table` has a unique index or primary key matching `index`.
    ///
    /// # Errors
    /// Returns identifier validation, dialect, or query errors.
    pub fn has_unique(
        self,
        table: impl IntoSchemaTable,
        index: impl IntoIndexName,
    ) -> DbFuture<'a, bool> {
        let table = table.into_schema_table();
        let index = index.into_index_name();
        Box::pin(async move {
            let dialect = self.dialect()?;
            inspect::has_index_match(self.target, dialect, table, index, true).await
        })
    }

    /// Lists foreign keys defined on `table`.
    ///
    /// # Errors
    /// Returns identifier validation, dialect, or query errors.
    pub fn foreign_keys(self, table: impl IntoSchemaTable) -> DbFuture<'a, Vec<ForeignKeyInfo>> {
        let table = table.into_schema_table();
        Box::pin(async move {
            let dialect = self.dialect()?;
            inspect::list_foreign_keys(self.target, dialect, table).await
        })
    }

    /// Lists views visible in the active schema/database.
    ///
    /// # Errors
    /// Returns dialect or query errors.
    pub fn views(self) -> DbFuture<'a, Vec<ViewInfo>> {
        Box::pin(async move {
            let dialect = self.dialect()?;
            inspect::list_views(self.target, dialect, None).await
        })
    }

    /// Checks whether `view` exists.
    ///
    /// # Errors
    /// Returns identifier validation, dialect, or query errors.
    pub fn has_view(self, view: impl IntoSchemaTable) -> DbFuture<'a, bool> {
        let view = view.into_schema_table();
        Box::pin(async move {
            let dialect = self.dialect()?;
            inspect::view_exists(self.target, dialect, view).await
        })
    }

    /// Lists user-defined types in the active PostgreSQL search path (`ErrorKind::Unsupported` on other dialects).
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] on non-PostgreSQL dialects or query errors.
    pub fn types(self) -> DbFuture<'a, Vec<UserTypeInfo>> {
        Box::pin(async move {
            let dialect = self.dialect()?;
            inspect::list_types(self.target, dialect).await
        })
    }
}

/// Deferred schema change returned by [`Schema`] methods.
///
/// Executes on `.await` (via [`IntoFuture`]) or inspects SQL beforehand via [`Self::to_sql`].
#[must_use = "a SchemaChange runs only when awaited or executed"]
pub struct SchemaChange<'a, 'session> {
    target: QueryTarget<'a, 'session>,
    ops: Vec<SchemaOp>,
}

impl fmt::Debug for SchemaChange<'_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SchemaChange")
            .field("dialect", &self.target.dialect())
            .field("op_count", &self.ops.len())
            .finish_non_exhaustive()
    }
}

impl<'a, 'session> SchemaChange<'a, 'session>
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

    /// Executes this schema change explicitly.
    ///
    /// # Errors
    /// Returns planning, dialect, validation, or provider execution errors.
    pub async fn execute(self) -> Result<(), DbError> {
        self.await
    }
}

impl<'a, 'session> IntoFuture for SchemaChange<'a, 'session>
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
                QueryTarget::Pool(pool) => execute_ops_on_pool(pool, &self.ops).await,
                QueryTarget::Session(session) => {
                    execute_ops_on_session(session, dialect, &self.ops).await
                }
                QueryTarget::Tx(tx) => execute_ops_on_tx(tx, dialect, &self.ops).await,
                QueryTarget::Executor(_) => Err(DbError::new(ErrorKind::Unsupported)),
            }
        })
    }
}

fn join_sql_script(statements: &[String]) -> String {
    let mut out = String::new();
    for (idx, stmt) in statements.iter().enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        let trimmed = stmt.trim_end();
        out.push_str(trimmed);
        if !trimmed.ends_with(';') {
            out.push(';');
        }
    }
    out
}

// A cleanup failure cannot downgrade an already uncertain operation. The guard
// remains armed whenever cleanup fails, independently of the returned error.
fn rollback_failure(err: DbError, rollback: DbError) -> DbError {
    if matches!(
        err.kind(),
        ErrorKind::CommitOutcomeUnknown | ErrorKind::WriteOutcomeUnknown
    ) {
        err
    } else {
        rollback.with_kind(ErrorKind::WriteOutcomeUnknown)
    }
}

// Concurrent indexes cannot run in a transaction. Do not silently take native
// submissions out of their normal transaction; callers must split the plans.
fn reject_mixed_postgres_online(
    dialect: Dialect,
    ops: &[SchemaOp],
    _steps: &[Step],
) -> Result<(), DbError> {
    if dialect == Dialect::Postgres && ops.iter().any(requires_non_transactional_postgres) {
        for op in ops {
            if !compile::postgres_online_only(op) && !compile::plan(dialect, op)?.is_empty() {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            }
        }
    }
    Ok(())
}

async fn execute_ops_on_session(
    session: &mut dyn Session,
    dialect: Dialect,
    ops: &[SchemaOp],
) -> Result<(), DbError> {
    let steps = compile::plan_ops(dialect, ops)?;
    execute_planned_ops_on_session(session, dialect, ops, steps).await
}

async fn execute_ops_on_pool(pool: &dyn Pool, ops: &[SchemaOp]) -> Result<(), DbError> {
    let dialect = pool
        .dialect()
        .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
    let steps = compile::plan_ops(dialect, ops)?;
    reject_mixed_postgres_online(dialect, ops, &steps)?;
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
    execute_planned_ops_on_session(&mut *session, dialect, ops, steps).await
}

async fn execute_planned_ops_on_session(
    session: &mut dyn Session,
    dialect: Dialect,
    ops: &[SchemaOp],
    steps: Vec<Step>,
) -> Result<(), DbError> {
    if session.dialect() != Some(dialect) {
        return Err(DbError::new(ErrorKind::InvalidArgument));
    }
    reject_mixed_postgres_online(dialect, ops, &steps)?;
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
            execute_sqlite_ops_on_session(session, dialect, &steps, false).await
        }
        Dialect::LibSql => execute_sqlite_ops_on_session(session, dialect, &steps, true).await,
        Dialect::Postgres => {
            if ops.iter().any(requires_non_transactional_postgres) {
                execute_steps_on_session_sequential(session, dialect, &steps).await
            } else {
                let mut tx = session.begin_async(TxOptions::default()).await?;
                let res = run_steps_in_tx(&mut *tx, dialect, &steps).await;
                match res {
                    Ok(()) => tx.commit_async().await,
                    Err(err) => {
                        let _ = tx.rollback_async().await;
                        Err(err)
                    }
                }
            }
        }
        Dialect::Mssql
            if steps.iter().any(|s| matches!(s, Step::Trusted(_)))
                || ops.iter().any(compile::replaces_check) =>
        {
            let mut tx = session.begin_async(TxOptions::default()).await?;
            match run_steps_in_tx(&mut *tx, dialect, &steps).await {
                Ok(()) => tx.commit_async().await,
                Err(err) => {
                    let _ = tx.rollback_async().await;
                    Err(err)
                }
            }
        }
        Dialect::Mssql | Dialect::MySql | Dialect::MariaDb | Dialect::ClickHouse => {
            execute_steps_on_session_sequential(session, dialect, &steps).await
        }
    }
}

async fn execute_sqlite_ops_on_session(
    session: &mut dyn Session,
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
        read_sqlite_fk_pragma(session).await?
    } else {
        false
    };
    let mut guard = SqliteFkGuard::new(session, prev_fk)?;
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
            run_steps_in_tx(&mut *tx, dialect, steps).await?;
            if (defer_in_tx && has_rebuild) || prev_fk {
                sqlite::check_foreign_keys(&mut *tx).await?;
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
                Err(rollback) => Err(rollback_failure(err, rollback)),
            },
        }
    }
    .await;
    guard.finish(result).await
}

async fn execute_steps_on_session_sequential(
    session: &mut dyn Session,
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

async fn execute_ops_on_tx<'s>(
    tx: &mut (dyn Transaction<'s> + 's),
    dialect: Dialect,
    ops: &[SchemaOp],
) -> Result<(), DbError> {
    if dialect == Dialect::Postgres && ops.iter().any(requires_non_transactional_postgres) {
        return Err(DbError::new(ErrorKind::InvalidArgument));
    }
    let steps = compile::plan_ops(dialect, ops)?;
    reject_mixed_postgres_online(dialect, ops, &steps)?;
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
    if dialect == Dialect::Sqlite || dialect == Dialect::LibSql || dialect == Dialect::D1 {
        // Reload stale schema state after other connections modified sqlite_master.
        let _ = tx
            .fetch_first_async(
                "select count(*) from sqlite_master",
                QueryOptions::new().limit(RowLimit::ONE),
            )
            .await?;
    }
    run_preflighted_steps_in_tx(tx, dialect, &steps).await
}

async fn run_steps_in_tx<'s>(
    tx: &mut (dyn Transaction<'s> + 's),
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
    run_preflighted_steps_in_tx(tx, dialect, steps).await
}

async fn run_preflighted_steps_in_tx<'s>(
    tx: &mut (dyn Transaction<'s> + 's),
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
            Step::Sqlite(task) => {
                sqlite::run_task(tx, task).await?;
            }
        }
    }
    Ok(())
}

async fn read_sqlite_fk_pragma(session: &mut dyn Session) -> Result<bool, DbError> {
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

// Owns the interval before OFF is dispatched through verified restoration. Drop cannot
// perform async cleanup, so cancellation permanently quarantines the held session.
struct SqliteFkGuard<'a> {
    session: &'a mut dyn Session,
    armed: bool,
}

impl<'a> SqliteFkGuard<'a> {
    fn new(session: &'a mut dyn Session, armed: bool) -> Result<Self, DbError> {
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
        let verified = read_sqlite_fk_pragma(self.session).await;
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

impl Drop for SqliteFkGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.session.invalidate_schema_session();
        }
    }
}

async fn run_without_fk_on_session<T, F>(session: &mut dyn Session, work: F) -> Result<T, DbError>
where
    F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, DbError>,
{
    let dialect = session
        .dialect()
        .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
    match dialect {
        Dialect::Sqlite | Dialect::D1 => {
            let prev_fk = read_sqlite_fk_pragma(session).await?;
            let mut guard = SqliteFkGuard::new(session, prev_fk)?;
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
                        sqlite::check_foreign_keys(&mut *tx).await?;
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
                        Err(rollback) => Err(rollback_failure(err, rollback)),
                    },
                }
            }
            .await;
            guard.finish(result).await
        }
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
                    sqlite::check_foreign_keys(&mut *tx).await?;
                }
                Ok(value)
            }
            .await;
            match res {
                Ok(value) => tx.commit_async().await.map(|()| value),
                Err(err) => {
                    let _ = tx.rollback_async().await;
                    Err(err)
                }
            }
        }
        Dialect::MySql | Dialect::MariaDb => {
            session
                .execute_async("set foreign_key_checks = 0", QueryOptions::new())
                .await?;
            let mut tx = session.begin_async(TxOptions::default()).await?;
            let res = work(&mut *tx).await;
            match res {
                Ok(value) => {
                    let commit_res = tx.commit_async().await;
                    let _ = session
                        .execute_async("set foreign_key_checks = 1", QueryOptions::new())
                        .await;
                    commit_res.map(|()| value)
                }
                Err(err) => {
                    let _ = tx.rollback_async().await;
                    let _ = session
                        .execute_async("set foreign_key_checks = 1", QueryOptions::new())
                        .await;
                    Err(err)
                }
            }
        }
        Dialect::Mssql | Dialect::ClickHouse => Err(DbError::new(ErrorKind::Unsupported)),
    }
}

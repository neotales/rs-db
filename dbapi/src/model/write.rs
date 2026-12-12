use super::{Model, ModelError, ModelQuery, invalid, managed, table, unsupported};
use crate::query::{ColumnValue, Expr, Insert, NamedRow, Query, TypedCol};
use crate::{DbError, Executor, RowLimit, Value};
use std::{fmt, marker::PhantomData};

/// Checked ordered mass-assignment input. The first validation error is sticky.
#[must_use]
pub struct Fill<M: Model> {
    values: Vec<(&'static str, Value)>,
    error: Option<ModelError>,
    marker: PhantomData<M>,
}
impl<M: Model> fmt::Debug for Fill<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fill")
            .field("fields", &self.values.len())
            .field("error", &self.error)
            .finish()
    }
}
impl<M: Model> Default for Fill<M> {
    fn default() -> Self {
        Self::new()
    }
}
impl<M: Model> Fill<M> {
    /// Creates empty checked input.
    pub const fn new() -> Self {
        Self {
            values: Vec::new(),
            error: None,
            marker: PhantomData,
        }
    }
    /// Mass assigns a fillable non-key, non-managed column. Errors surface on execution.
    pub fn set<T, V: ColumnValue<T>>(mut self, column: TypedCol<T>, value: V) -> Self {
        self.assign(column, value, Assignment::Mass);
        self
    }
    /// Borrows the submitted wire value; omission differs from bound NULL.
    #[must_use]
    pub fn get(&self, column: &str) -> Option<&Value> {
        self.values
            .iter()
            .find(|(name, _)| *name == column)
            .map(|(_, value)| value)
    }
    fn assign<T, V: ColumnValue<T>>(&mut self, column: TypedCol<T>, value: V, mode: Assignment) {
        if self.error.is_some() {
            return;
        }
        let result = self.checked_assign(column, value, mode);
        if let Err(error) = result {
            self.error = Some(error);
        }
    }
    fn checked_assign<T, V: ColumnValue<T>>(
        &mut self,
        column: TypedCol<T>,
        value: V,
        mode: Assignment,
    ) -> Result<(), ModelError> {
        if column.table_name() != M::TABLE {
            return Err(invalid());
        }
        let name = column.column_name();
        let field = M::FIELDS
            .iter()
            .find(|field| field.column == name)
            .ok_or_else(invalid)?;
        if managed::<M>(name)
            || (name == M::PRIMARY_KEY && !matches!(mode, Assignment::Insert))
            || (matches!(mode, Assignment::Mass) && !field.fillable)
        {
            return Err(ModelError::Guarded {
                column: field.column,
            });
        }
        if self.get(name).is_some() {
            return Err(invalid());
        }
        let Expr::Param(ref value) = value.into_column_value_expr() else {
            return Err(invalid());
        };
        value.validate()?;
        (field.validate)(value)?;
        self.values.push((field.column, value.clone()));
        Ok(())
    }
    fn merge(&mut self, input: Self) {
        if self.error.is_some() {
            return;
        }
        if let Some(error) = input.error {
            self.error = Some(error);
            return;
        }
        for (name, value) in input.values {
            if self.get(name).is_some() {
                self.error = Some(invalid());
                return;
            }
            self.values.push((name, value));
        }
    }
    fn validate(&mut self, insert: bool) -> Result<(), ModelError> {
        if let Some(error) = self.error.take() {
            return Err(error);
        }
        if insert {
            for field in M::FIELDS {
                if field.required && self.get(field.column).is_none() {
                    return Err(ModelError::MissingField {
                        column: field.column,
                    });
                }
            }
        } else if self.values.is_empty() {
            return Err(invalid());
        }
        Ok(())
    }
    fn assignments(&self) -> Vec<(&'static str, Expr)> {
        self.values
            .iter()
            .map(|(name, value)| (*name, Expr::Param(value.clone())))
            .collect()
    }
}
#[derive(Clone, Copy)]
enum Assignment {
    Mass,
    Insert,
    Update,
}
pub(super) fn timestamp() -> Expr {
    Expr::raw("CURRENT_TIMESTAMP", vec![])
}

/// A single-statement insert. No hidden connection or insert-then-select fallback.
#[must_use]
pub struct Create<'a, M: Model> {
    executor: super::entry::ModelTarget<'a>,
    values: Fill<M>,
    quiet: bool,
}
impl<M: Model> fmt::Debug for Create<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Create")
            .field("values", &self.values)
            .finish_non_exhaustive()
    }
}
impl<'a, M: Model> Create<'a, M> {
    pub(super) fn new(executor: &'a mut dyn Executor) -> Self {
        Self::from_target(super::entry::ModelTarget::Executor(executor))
    }
    pub(super) fn from_target(executor: super::entry::ModelTarget<'a>) -> Self {
        Self {
            executor,
            values: Fill::new(),
            quiet: false,
        }
    }
    /// Explicit trusted assignment, including guarded fields and insert keys, never timestamps.
    pub fn set<T, V: ColumnValue<T>>(mut self, column: TypedCol<T>, value: V) -> Self {
        self.values.assign(column, value, Assignment::Insert);
        self
    }
    /// Merges checked mass-assignment input, rejecting duplicates.
    pub fn fill(mut self, input: Fill<M>) -> Self {
        self.values.merge(input);
        self
    }
    /// Suppresses only this insert's hooks.
    pub const fn quietly(mut self) -> Self {
        self.quiet = true;
        self
    }
    fn prepare(&mut self) -> Result<Insert, ModelError> {
        self.values.validate(true)?;
        if self.values.values.is_empty() && M::CREATED_AT.is_none() && M::UPDATED_AT.is_none() {
            return Ok(Insert::into(table::<M>()?).default_values());
        }
        let mut row = NamedRow::new();
        for (column, expr) in self.values.assignments() {
            row = row.set(column, expr);
        }
        for name in [M::CREATED_AT, M::UPDATED_AT].into_iter().flatten() {
            row = row.set(name, timestamp());
        }
        Ok(Insert::into(table::<M>()?).row(row))
    }
    /// Executes once and returns the provider's count (zero does not imply missing).
    ///
    /// # Errors
    /// Validation/render/before-hook failure prevents dispatch. `AfterHook` means SQL succeeded,
    /// not necessarily committed; no automatic retries or rollback.
    pub async fn execute(mut self) -> Result<u64, ModelError> {
        let query = self.prepare()?;
        let built = query.render(self.executor.dialect().ok_or_else(unsupported)?)?;
        if !self.quiet {
            M::creating(&self.values)?;
        }
        let (sql, options) = built.into_sql_and_options();
        let count = self.executor.execute_async(&sql, options).await?;
        if count > 0 && !self.quiet {
            M::created(&self.values).map_err(ModelError::AfterHook)?;
        }
        Ok(count)
    }
    /// Inserts and returns one decoded record using native RETURNING.
    ///
    /// MSSQL is unsupported here, even though lower-level insert/update builders support OUTPUT.
    ///
    /// # Errors
    /// Unsupported dialects fail before dispatch. A decode failure can follow a successful write;
    /// no retry or fallback SELECT is performed.
    pub async fn returning(mut self) -> Result<M, ModelError> {
        let query = self.prepare()?.returning_all();
        let dialect = self.executor.dialect().ok_or_else(unsupported)?;
        if !dialect.supports_returning() {
            return Err(unsupported());
        }
        let built = query.render(dialect)?;
        let limit = self.executor.fetch_defaults().intersect(RowLimit::ONE);
        if limit.rows() < 2 {
            return Err(invalid());
        }
        if !self.quiet {
            M::creating(&self.values)?;
        }
        let (sql, options) = built.into_sql_and_options();
        let row = self
            .executor
            .fetch_one_async(&sql, options.limit(limit))
            .await?;
        if !self.quiet {
            M::created(&self.values).map_err(ModelError::AfterHook)?;
        }
        Ok(M::from_row(&row)?)
    }
}

/// A checked keyed update retaining the originating query's filters and scope.
#[must_use]
pub struct Update<'a, M: Model> {
    query: ModelQuery<'a, M>,
    key: M::Key,
    values: Fill<M>,
}
impl<M: Model> fmt::Debug for Update<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Update")
            .field("values", &self.values)
            .finish_non_exhaustive()
    }
}
impl<'a, M: Model> Update<'a, M> {
    pub(super) fn new(query: ModelQuery<'a, M>, key: M::Key) -> Self {
        Self {
            query,
            key,
            values: Fill::new(),
        }
    }
    /// Trusted assignment of guarded fields, never keys or managed stamps.
    pub fn set<T, V: ColumnValue<T>>(mut self, column: TypedCol<T>, value: V) -> Self {
        self.values.assign(column, value, Assignment::Update);
        self
    }
    /// Merges mass assignment, preserving the first error.
    pub fn fill(mut self, input: Fill<M>) -> Self {
        self.values.merge(input);
        self
    }
    /// Suppresses this update's hooks only.
    pub fn quietly(mut self) -> Self {
        self.query.quiet = true;
        self
    }
    /// Executes one keyed update; zero is returned unchanged.
    ///
    /// # Errors
    /// Rejects empty patches, ordering, invalid assignments and render failures before hooks/SQL.
    /// After-hook errors do not imply rollback.
    pub async fn execute(mut self) -> Result<u64, ModelError> {
        self.values.validate(false)?;
        self.query.check_write()?;
        let mut assignments = self.values.assignments();
        if let Some(name) = M::UPDATED_AT {
            assignments.push((name, timestamp()));
        }
        let query = crate::query::Update::table(table::<M>()?)
            .set_all(assignments)
            .where_expr(self.query.predicate(Some(&self.key))?);
        let built = query.render(self.query.executor.dialect().ok_or_else(unsupported)?)?;
        if !self.query.quiet {
            M::updating(&self.key, &self.values)?;
        }
        let (sql, options) = built.into_sql_and_options();
        let count = self.query.executor.execute_async(&sql, options).await?;
        if count > 0 && !self.query.quiet {
            M::updated(&self.key, &self.values).map_err(ModelError::AfterHook)?;
        }
        Ok(count)
    }
}

/// Synchronous operation-local hooks. Defaults do nothing; no global state is required.
pub trait ModelHooks: Sized {
    /// Runs after validation/render, before insert dispatch.
    ///
    /// # Errors
    /// An error prevents SQL.
    fn creating(_values: &Fill<Self>) -> Result<(), DbError>
    where
        Self: Model,
    {
        Ok(())
    }
    /// Runs after a positive insert count or a returned row, before caller commit.
    ///
    /// # Errors
    /// An error becomes `AfterHook`.
    fn created(_values: &Fill<Self>) -> Result<(), DbError>
    where
        Self: Model,
    {
        Ok(())
    }
    /// Runs before update or restore dispatch.
    ///
    /// # Errors
    /// An error prevents SQL.
    fn updating(_key: &<Self as Model>::Key, _values: &Fill<Self>) -> Result<(), DbError>
    where
        Self: Model,
    {
        Ok(())
    }
    /// Runs after a positive update/restore count.
    ///
    /// # Errors
    /// An error becomes `AfterHook`.
    fn updated(_key: &<Self as Model>::Key, _values: &Fill<Self>) -> Result<(), DbError>
    where
        Self: Model,
    {
        Ok(())
    }
    /// Runs before soft or physical deletion.
    ///
    /// # Errors
    /// An error prevents SQL.
    fn deleting(_key: &<Self as Model>::Key) -> Result<(), DbError>
    where
        Self: Model,
    {
        Ok(())
    }
    /// Runs after a positive deletion count.
    ///
    /// # Errors
    /// An error becomes `AfterHook`.
    fn deleted(_key: &<Self as Model>::Key) -> Result<(), DbError>
    where
        Self: Model,
    {
        Ok(())
    }
}

/// A factory with caller-owned deterministic state.
pub trait ModelFactory<M: Model> {
    /// Produces checked mass-assignment input without I/O.
    ///
    /// # Errors
    /// Returns factory-specific validation failures.
    fn make(&mut self) -> Result<Fill<M>, ModelError>;
}

use super::{
    Fill, Model, ModelError, Scope, SoftDeleteScope, Update, column, invalid, table, unsupported,
};
use crate::query::{Delete, Expr, IntoOrderBy, IntoQueryValue, OrderBy, Query, Select};
use crate::{Executor, RowLimit};
use std::{fmt, marker::PhantomData};

/// An owned predicate/options builder borrowing exactly one executor.
#[must_use]
pub struct ModelQuery<'a, M: Model> {
    pub(super) executor: &'a mut dyn Executor,
    predicates: Vec<Expr>,
    orders: Vec<OrderBy>,
    limit: RowLimit,
    pub(super) visibility: SoftDeleteScope,
    pub(super) quiet: bool,
    marker: PhantomData<M>,
}
impl<M: Model> fmt::Debug for ModelQuery<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ModelQuery")
            .field("visibility", &self.visibility)
            .finish_non_exhaustive()
    }
}
impl<'a, M: Model> ModelQuery<'a, M> {
    pub(super) fn new(executor: &'a mut dyn Executor) -> Self {
        Self {
            executor,
            predicates: Vec::new(),
            orders: Vec::new(),
            limit: RowLimit::DEFAULT,
            visibility: SoftDeleteScope::ActiveOnly,
            quiet: false,
            marker: PhantomData,
        }
    }
    /// ANDs a grouped user predicate with mandatory constraints.
    pub fn filter(mut self, predicate: Expr) -> Self {
        self.predicates.push(predicate);
        self
    }
    /// Adds a reusable predicate.
    #[allow(clippy::needless_pass_by_value)] // Consuming builder API accepts ephemeral scopes.
    pub fn scope(self, scope: impl Scope<M>) -> Self {
        self.filter(scope.predicate())
    }
    /// Includes soft-deleted rows.
    pub fn with_trashed(mut self) -> Self {
        self.visibility = SoftDeleteScope::WithTrashed;
        self
    }
    /// Selects deleted rows; unsupported for models without soft deletion.
    pub fn only_trashed(mut self) -> Self {
        self.visibility = SoftDeleteScope::OnlyTrashed;
        self
    }
    /// Appends a read ordering. Keyed writes reject ordering.
    pub fn order_by(mut self, order: impl IntoOrderBy) -> Self {
        self.orders.push(order.into_order_by());
        self
    }
    /// Bounds each fetch without truncating overflow.
    pub const fn row_limit(mut self, limit: RowLimit) -> Self {
        self.limit = limit;
        self
    }
    /// Suppresses this operation's hooks, not validation or managed timestamps.
    pub const fn quietly(mut self) -> Self {
        self.quiet = true;
        self
    }
    pub(super) fn predicate(&self, key: Option<&M::Key>) -> Result<Expr, ModelError> {
        let mut predicates = self.predicates.clone();
        if let Some(key) = key {
            predicates
                .push(column(M::PRIMARY_KEY)?.eq(Expr::Param(key.clone().into_query_value())));
        }
        match (M::DELETED_AT, self.visibility) {
            (Some(name), SoftDeleteScope::ActiveOnly) => predicates.push(column(name)?.is_null()),
            (Some(name), SoftDeleteScope::OnlyTrashed) => {
                predicates.push(column(name)?.is_not_null());
            }
            (None, SoftDeleteScope::OnlyTrashed) => return Err(unsupported()),
            _ => {}
        }
        Ok(Expr::And(predicates))
    }
    pub(super) fn check_write(&self) -> Result<(), ModelError> {
        if self.orders.is_empty() {
            Ok(())
        } else {
            Err(invalid())
        }
    }
    fn select(&self, key: Option<&M::Key>, first: bool) -> Result<Select, ModelError> {
        let query = Select::new()
            .from(table::<M>()?)
            .select_all()
            .where_expr(self.predicate(key)?)
            .order_by_all(self.orders.clone());
        Ok(if first { query.limit(1) } else { query })
    }
    /// Fetches and batch-decodes matching rows.
    ///
    /// # Errors
    /// Returns render, provider, bound or decoding failures.
    pub async fn all(self) -> Result<Vec<M>, ModelError> {
        let query = self.select(None, false)?;
        Ok(M::from_rows(
            &self
                .executor
                .fetch_all_query_async(&query, self.limit)
                .await?,
        )?)
    }
    /// Fetches at most one row using SQL LIMIT 1.
    ///
    /// # Errors
    /// Propagates errors; only absence becomes `None`.
    pub async fn first(self) -> Result<Option<M>, ModelError> {
        self.fetch_first(None).await
    }
    /// Fetches at most one matching key.
    ///
    /// # Errors
    /// Propagates errors; only absence becomes `None`.
    pub async fn find(self, key: M::Key) -> Result<Option<M>, ModelError> {
        self.fetch_first(Some(key)).await
    }
    async fn fetch_first(self, key: Option<M::Key>) -> Result<Option<M>, ModelError> {
        let query = self.select(key.as_ref(), true)?;
        self.executor
            .fetch_first_query_async(&query, self.limit)
            .await?
            .as_ref()
            .map(M::from_row)
            .transpose()
            .map_err(Into::into)
    }
    /// Requires a matching key.
    ///
    /// # Errors
    /// Returns `NotFound` only for absence.
    pub async fn find_or_fail(self, key: M::Key) -> Result<M, ModelError> {
        self.find(key)
            .await?
            .ok_or(ModelError::NotFound { table: M::TABLE })
    }
    /// Starts a keyed update retaining all filters.
    pub fn update(self, key: M::Key) -> Update<'a, M> {
        Update::new(self, key)
    }
    /// Soft-deletes an active row, or physically deletes a model without soft deletes.
    ///
    /// # Errors
    /// Rejects ordering and `OnlyTrashed` soft deletes; hooks and SQL may fail.
    pub async fn delete(mut self, key: M::Key) -> Result<u64, ModelError> {
        if let Some(deleted) = M::DELETED_AT {
            if self.visibility == SoftDeleteScope::OnlyTrashed {
                return Err(invalid());
            }
            self.visibility = SoftDeleteScope::ActiveOnly;
            self.stamp_write(key, deleted, super::write::timestamp(), true)
                .await
        } else {
            self.force_delete(key).await
        }
    }
    /// Clears a deleted row's stamp using update hooks.
    ///
    /// # Errors
    /// Unsupported without soft deletes; rejects ordering.
    pub async fn restore(mut self, key: M::Key) -> Result<u64, ModelError> {
        let deleted = M::DELETED_AT.ok_or_else(unsupported)?;
        self.visibility = SoftDeleteScope::OnlyTrashed;
        self.stamp_write(key, deleted, Expr::Null, false).await
    }
    async fn stamp_write(
        self,
        key: M::Key,
        name: &'static str,
        value: Expr,
        deleting: bool,
    ) -> Result<u64, ModelError> {
        self.check_write()?;
        let mut values = vec![(name, value)];
        if let Some(updated) = M::UPDATED_AT {
            values.push((updated, super::write::timestamp()));
        }
        let query = crate::query::Update::table(table::<M>()?)
            .set_all(values)
            .where_expr(self.predicate(Some(&key))?);
        self.dispatch_delete_or_restore(key, &query, deleting).await
    }
    /// Physically deletes under the selected scope.
    ///
    /// # Errors
    /// Rejects ordering. An after-hook failure does not undo successful SQL.
    pub async fn force_delete(self, key: M::Key) -> Result<u64, ModelError> {
        self.check_write()?;
        let query = Delete::from(table::<M>()?).where_expr(self.predicate(Some(&key))?);
        self.dispatch_delete_or_restore(key, &query, true).await
    }
    async fn dispatch_delete_or_restore(
        self,
        key: M::Key,
        query: &dyn Query,
        deleting: bool,
    ) -> Result<u64, ModelError> {
        let dialect = self.executor.dialect().ok_or_else(unsupported)?;
        let built = query.render(dialect)?;
        let fill = Fill::new();
        if !self.quiet {
            if deleting {
                M::deleting(&key)?;
            } else {
                M::updating(&key, &fill)?;
            }
        }
        let (sql, options) = built.into_sql_and_options();
        let count = self.executor.execute_async(&sql, options).await?;
        if count > 0 && !self.quiet {
            (if deleting {
                M::deleted(&key)
            } else {
                M::updated(&key, &fill)
            })
            .map_err(ModelError::AfterHook)?;
        }
        Ok(count)
    }
}

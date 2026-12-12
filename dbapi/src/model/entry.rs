//! Borrowed model targets; pool calls preserve wrapper policies.
use super::{Create, Model, ModelError, ModelQuery, Scope, Update};
use crate::query::{Expr, IntoOrderBy};
use crate::{DbFuture, Dialect, Executor, Pool, QueryOptions, Row, RowLimit, Session, Transaction};

pub(super) enum ModelTarget<'a> {
    Pool(&'a dyn Pool),
    Session(&'a mut dyn Session),
    // Erases the transaction's independent session lifetime, not its borrowed authority.
    Transaction(Box<dyn Executor + 'a>),
    Executor(&'a mut dyn Executor),
}
macro_rules! dispatch {
    ($self:expr, $db:ident => $body:expr) => {
        match $self {
            ModelTarget::Pool($db) => $body,
            ModelTarget::Session($db) => $body,
            ModelTarget::Transaction($db) => $body,
            ModelTarget::Executor($db) => $body,
        }
    };
}
impl Executor for ModelTarget<'_> {
    fn execute_query_async<'a>(
        &'a mut self,
        query: &'a dyn crate::query::Query,
    ) -> DbFuture<'a, u64> {
        dispatch!(self, db => db.execute_query_async(query))
    }
    fn fetch_all_query_async<'a>(
        &'a mut self,
        query: &'a dyn crate::query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Vec<Row>> {
        dispatch!(self, db => db.fetch_all_query_async(query, limit))
    }
    fn fetch_first_query_async<'a>(
        &'a mut self,
        query: &'a dyn crate::query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Option<Row>> {
        dispatch!(self, db => db.fetch_first_query_async(query, limit))
    }
    fn fetch_one_query_async<'a>(
        &'a mut self,
        query: &'a dyn crate::query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Row> {
        dispatch!(self, db => db.fetch_one_query_async(query, limit))
    }
    fn dialect(&self) -> Option<Dialect> {
        dispatch!(self, db => db.dialect())
    }
    fn fetch_defaults(&self) -> RowLimit {
        match self {
            Self::Pool(db) => db.defaults().limit,
            Self::Session(db) => db.defaults().limit,
            Self::Transaction(db) => db.fetch_defaults(),
            Self::Executor(db) => db.fetch_defaults(),
        }
    }
    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        dispatch!(self, db => db.execute_async(sql, options))
    }
    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        dispatch!(self, db => db.fetch_all_async(sql, options))
    }
    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        dispatch!(self, db => db.fetch_first_async(sql, options))
    }
    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        dispatch!(self, db => db.fetch_one_async(sql, options))
    }
}
/// An unfiltered entry. Filtered queries cannot create records.
///
/// Owns borrowed target references, never a borrow of a temporary adapter. Transaction
/// entries box one borrowed adapter to erase the independent session lifetime; no lease
/// or connection is acquired. Pool calls stay on the pool, including its policies.
///
/// A filtered query cannot silently discard predicates to create:
/// ```compile_fail
/// use neotales_dbapi::{Pool, model::Model, query::Expr};
/// fn filtered_insert<M: Model>(pool: &dyn Pool, predicate: Expr) {
///     let _ = pool.model::<M>().filter(predicate).create();
/// }
/// ```
#[must_use]
pub struct ModelEntry<'a, M: Model> {
    query: ModelQuery<'a, M>,
}
impl<M: Model> std::fmt::Debug for ModelEntry<'_, M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModelEntry").finish_non_exhaustive()
    }
}
#[allow(clippy::missing_errors_doc)]
impl<'a, M: Model> ModelEntry<'a, M> {
    pub(crate) fn pool(db: &'a dyn Pool) -> Self {
        Self::new(ModelTarget::Pool(db))
    }
    pub(crate) fn session(db: &'a mut dyn Session) -> Self {
        Self::new(ModelTarget::Session(db))
    }
    pub(crate) fn transaction<'s: 'a, T: Transaction<'s> + ?Sized>(db: &'a mut T) -> Self {
        Self::new(ModelTarget::Transaction(Box::new(TransactionTarget(
            db,
            std::marker::PhantomData,
        ))))
    }
    pub(crate) fn executor(db: &'a mut dyn Executor) -> Self {
        Self::new(ModelTarget::Executor(db))
    }
    fn new(target: ModelTarget<'a>) -> Self {
        Self {
            query: ModelQuery::from_target(target),
        }
    }
    /// Starts an insert.
    pub fn create(self) -> Create<'a, M> {
        Create::from_target(self.query.executor)
    }
    /// Adds a mandatory AND predicate.
    pub fn filter(self, predicate: Expr) -> ModelQuery<'a, M> {
        self.query.filter(predicate)
    }
    /// Adds a scope.
    pub fn scope(self, scope: impl Scope<M>) -> ModelQuery<'a, M> {
        self.query.scope(scope)
    }
    /// Adds ordering.
    pub fn order_by(self, order: impl IntoOrderBy) -> ModelQuery<'a, M> {
        self.query.order_by(order)
    }
    /// Starts an unfiltered read with a cap intersected with every inherited limit dimension.
    pub fn row_limit(self, limit: RowLimit) -> ModelQuery<'a, M> {
        self.query.row_limit(limit)
    }
    /// Includes deleted rows.
    pub fn with_trashed(self) -> ModelQuery<'a, M> {
        self.query.with_trashed()
    }
    /// Selects deleted rows.
    pub fn only_trashed(self) -> ModelQuery<'a, M> {
        self.query.only_trashed()
    }
    /// Fetches bounded rows.
    pub async fn all(self) -> Result<Vec<M>, ModelError> {
        self.query.all().await
    }
    /// Fetches an optional first row.
    pub async fn first(self) -> Result<Option<M>, ModelError> {
        self.query.first().await
    }
    /// Requires a first row.
    pub async fn first_or_fail(self) -> Result<M, ModelError> {
        self.query.first_or_fail().await
    }
    /// Fetches by key.
    pub async fn find(self, key: M::Key) -> Result<Option<M>, ModelError> {
        self.query.find(key).await
    }
    /// Requires a key.
    pub async fn find_or_fail(self, key: M::Key) -> Result<M, ModelError> {
        self.query.find_or_fail(key).await
    }
    /// Tests existence without decoding a model.
    pub async fn exists(self) -> Result<bool, ModelError> {
        self.query.exists().await
    }
    /// Counts without decoding models.
    /// Requires room for a two-row cardinality probe, even when SQL returns one row.
    pub async fn count(self) -> Result<u64, ModelError> {
        self.query.count().await
    }
    /// Starts a keyed update.
    pub fn update(self, key: M::Key) -> Update<'a, M> {
        self.query.update(key)
    }
    /// Deletes by key.
    pub async fn delete(self, key: M::Key) -> Result<u64, ModelError> {
        self.query.delete(key).await
    }
    /// Restores by key.
    pub async fn restore(self, key: M::Key) -> Result<u64, ModelError> {
        self.query.restore(key).await
    }
    /// Physically deletes by key.
    pub async fn force_delete(self, key: M::Key) -> Result<u64, ModelError> {
        self.query.force_delete(key).await
    }
}

struct TransactionTarget<'a, 's, T: ?Sized>(&'a mut T, std::marker::PhantomData<&'s ()>);
impl<'s, T: Transaction<'s> + ?Sized> Executor for TransactionTarget<'_, 's, T> {
    fn dialect(&self) -> Option<Dialect> {
        self.0.dialect()
    }
    fn fetch_defaults(&self) -> RowLimit {
        self.0.defaults().limit
    }
    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        self.0.execute_async(sql, options)
    }
    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        self.0.fetch_all_async(sql, options)
    }
    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        self.0.fetch_first_async(sql, options)
    }
    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        self.0.fetch_one_async(sql, options)
    }
}

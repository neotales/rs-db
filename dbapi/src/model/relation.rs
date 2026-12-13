//! Batch loaders use bounded per-chunk fetches, not queries per record.
use super::{Model, ModelError, column, invalid, table, table_named, unsupported};
use crate::query::{Expr, IntoQueryValue, Select};
use crate::{DbError, ErrorKind, Executor, Row};
use std::{
    collections::{HashMap, HashSet},
    fmt,
    marker::PhantomData,
};

/// Cumulative item bounds across every query in a relation load.
///
/// Defaults to 10,000 in each dimension. These are item, not byte/heap bounds;
/// The executor's effective per-query fetch defaults also apply. Zero permits only empty results.
///
/// ```compile_fail
/// use neotales_dbapi::model::RelationBudget;
/// let _ = RelationBudget { max_edges: 1, max_related: 1, max_output_items: 1 };
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct RelationBudget {
    /// Maximum child associations or unique pivot edges retained.
    pub max_edges: usize,
    /// Maximum related records retained.
    pub max_related: usize,
    /// Maximum records in the returned map/groups, including cloned shared children.
    pub max_output_items: usize,
}
impl RelationBudget {
    /// Creates a budget with all default limits.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the maximum number of retained edges.
    #[must_use]
    pub const fn with_max_edges(mut self, limit: usize) -> Self {
        self.max_edges = limit;
        self
    }
    /// Sets the maximum number of retained related records.
    #[must_use]
    pub const fn with_max_related(mut self, limit: usize) -> Self {
        self.max_related = limit;
        self
    }
    /// Sets the maximum number of output items.
    #[must_use]
    pub const fn with_max_output_items(mut self, limit: usize) -> Self {
        self.max_output_items = limit;
        self
    }
}
impl Default for RelationBudget {
    fn default() -> Self {
        Self {
            max_edges: 10_000,
            max_related: 10_000,
            max_output_items: 10_000,
        }
    }
}
fn room(current: usize, max: usize) -> Result<(), ModelError> {
    if current >= max {
        Err(DbError::new(ErrorKind::TooManyRows).into())
    } else {
        Ok(())
    }
}

/// A cloning foreign-key extractor; null keys are ignored.
pub struct BelongsTo<C: Model, P: Model> {
    /// Extracts a parent wire key.
    pub foreign_key: fn(&C) -> Option<P::Key>,
}
impl<C: Model, P: Model> fmt::Debug for BelongsTo<C, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BelongsTo")
    }
}
/// A child SQL foreign-key column, with at most one active child per parent.
pub struct HasOne<P: Model, C: Model> {
    foreign_key: &'static str,
    marker: PhantomData<fn() -> (P, C)>,
}
/// A child SQL foreign-key column, with multiple active children per parent.
pub struct HasMany<P: Model, C: Model> {
    foreign_key: &'static str,
    marker: PhantomData<fn() -> (P, C)>,
}
macro_rules! child_relation {
    ($name:ident) => {
        impl<P: Model, C: Model> $name<P, C> {
            /// Declares a child SQL foreign-key column; validated before querying.
            #[must_use]
            pub const fn new(foreign_key: &'static str) -> Self {
                Self {
                    foreign_key,
                    marker: PhantomData,
                }
            }
        }
        impl<P: Model, C: Model> fmt::Debug for $name<P, C> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(stringify!($name))
            }
        }
    };
}
child_relation!(HasOne);
child_relation!(HasMany);
/// A pivot table in the parent's schema; edges are deduplicated.
pub struct BelongsToMany<P: Model, R: Model> {
    table: &'static str,
    parent_fk: &'static str,
    related_fk: &'static str,
    marker: PhantomData<fn() -> (P, R)>,
}
impl<P: Model, R: Model> fmt::Debug for BelongsToMany<P, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BelongsToMany")
    }
}
impl<P: Model, R: Model> BelongsToMany<P, R> {
    /// Declares the pivot's SQL table and key columns.
    #[must_use]
    pub const fn new(
        table: &'static str,
        parent_fk: &'static str,
        related_fk: &'static str,
    ) -> Self {
        Self {
            table,
            parent_fk,
            related_fk,
            marker: PhantomData,
        }
    }
}
fn dedup<K: Clone + Eq + std::hash::Hash>(keys: impl IntoIterator<Item = K>) -> Vec<K> {
    let mut seen = HashSet::new();
    keys.into_iter()
        .filter(|key| seen.insert(key.clone()))
        .collect()
}
fn chunk_size(exec: &dyn Executor) -> Result<usize, ModelError> {
    let max = exec
        .dialect()
        .ok_or_else(unsupported)?
        .max_parameters()
        .unwrap_or(500)
        .min(500);
    if max == 0 {
        return Err(unsupported());
    }
    usize::try_from(max).map_err(|_| invalid())
}
fn check_field<M: Model>(name: &str) -> Result<(), ModelError> {
    column(name)?;
    if M::FIELDS.iter().any(|field| field.column == name) {
        Ok(())
    } else {
        Err(invalid())
    }
}
async fn fetch<M: Model, K: IntoQueryValue + Clone>(
    exec: &mut dyn Executor,
    name: &str,
    keys: &[K],
) -> Result<Vec<Row>, ModelError> {
    check_field::<M>(name)?;
    let mut query = Select::new().from(table::<M>()?).select_all().where_expr(
        column(name)?.try_in_list_bounded(
            keys.iter()
                .cloned()
                .map(|key| Expr::Param(key.into_query_value())),
            500,
        )?,
    );
    if let Some(deleted) = M::DELETED_AT {
        query = query.where_expr(column(deleted)?.is_null());
    }
    Ok(exec
        .fetch_all_query_async(&query, exec.fetch_defaults())
        .await?)
}
/// Loads unique non-null parents in batches of at most 500 dialect-bound parameters.
///
/// # Errors
/// Propagates metadata, provider, row-bound and decoding failures. Empty input dispatches no SQL.
pub async fn load_belongs_to<C: Model, P: Model>(
    exec: &mut dyn Executor,
    children: &[C],
    relation: BelongsTo<C, P>,
) -> Result<HashMap<P::Key, P>, ModelError> {
    load_belongs_to_with_budget(exec, children, relation, RelationBudget::default()).await
}
/// Loads parents with cumulative bounds; budget overflow returns `Db(TooManyRows)`, never partial results.
///
/// # Errors
/// Propagates metadata, provider, decoding and cumulative budget failures.
pub async fn load_belongs_to_with_budget<C: Model, P: Model>(
    exec: &mut dyn Executor,
    children: &[C],
    relation: BelongsTo<C, P>,
    budget: RelationBudget,
) -> Result<HashMap<P::Key, P>, ModelError> {
    check_field::<P>(P::PRIMARY_KEY)?;
    let keys = dedup(children.iter().filter_map(relation.foreign_key));
    let mut out = HashMap::new();
    if keys.is_empty() {
        return Ok(out);
    }
    for chunk in keys.chunks(chunk_size(exec)?) {
        for row in &fetch::<P, _>(exec, P::PRIMARY_KEY, chunk).await? {
            let key = row.read::<P::Key>(P::PRIMARY_KEY)?;
            if !out.contains_key(&key) {
                room(out.len(), budget.max_related)?;
                room(out.len(), budget.max_output_items)?;
                room(out.len(), budget.max_edges)?;
            }
            out.insert(key, P::from_row(row)?);
        }
    }
    Ok(out)
}
/// Loads active child groups with one query per unique-parent key chunk.
///
/// # Errors
/// Propagates metadata, provider, row-bound and decoding failures without truncation.
pub async fn load_has_many<P: Model, C: Model>(
    exec: &mut dyn Executor,
    parents: &[P],
    relation: HasMany<P, C>,
) -> Result<HashMap<P::Key, Vec<C>>, ModelError> {
    load_has_many_with_budget(exec, parents, relation, RelationBudget::default()).await
}
/// Loads child groups with cumulative bounds; overflow returns `Db(TooManyRows)` without partial groups.
///
/// # Errors
/// Propagates metadata, provider, decoding and cumulative budget failures.
pub async fn load_has_many_with_budget<P: Model, C: Model>(
    exec: &mut dyn Executor,
    parents: &[P],
    relation: HasMany<P, C>,
    budget: RelationBudget,
) -> Result<HashMap<P::Key, Vec<C>>, ModelError> {
    check_field::<C>(relation.foreign_key)?;
    let keys = dedup(parents.iter().map(|parent| parent.key().clone()));
    let mut out: HashMap<P::Key, Vec<C>> = HashMap::new();
    if keys.is_empty() {
        return Ok(out);
    }
    let mut count = 0;
    for chunk in keys.chunks(chunk_size(exec)?) {
        let rows = fetch::<C, _>(exec, relation.foreign_key, chunk).await?;
        for row in &rows {
            room(count, budget.max_edges)?;
            room(count, budget.max_related)?;
            room(count, budget.max_output_items)?;
            let key = row.read::<P::Key>(relation.foreign_key)?;
            let child = C::from_row(row)?;
            out.entry(key).or_default().push(child);
            count += 1;
        }
    }
    Ok(out)
}
/// Loads at most one active child per unique parent.
///
/// # Errors
/// Multiple matches return `Db(TooManyRows)`; no arbitrary child is selected.
pub async fn load_has_one<P: Model, C: Model>(
    exec: &mut dyn Executor,
    parents: &[P],
    relation: HasOne<P, C>,
) -> Result<HashMap<P::Key, C>, ModelError> {
    load_has_one_with_budget(exec, parents, relation, RelationBudget::default()).await
}
/// Loads directly into a single map; the first duplicate or budget overflow aborts further queries.
///
/// # Errors
/// Propagates metadata, provider and decoding failures; duplicates/budget overflow return `Db(TooManyRows)`.
pub async fn load_has_one_with_budget<P: Model, C: Model>(
    exec: &mut dyn Executor,
    parents: &[P],
    relation: HasOne<P, C>,
    budget: RelationBudget,
) -> Result<HashMap<P::Key, C>, ModelError> {
    check_field::<C>(relation.foreign_key)?;
    let keys = dedup(parents.iter().map(|parent| parent.key().clone()));
    let mut out = HashMap::new();
    if keys.is_empty() {
        return Ok(out);
    }
    for chunk in keys.chunks(chunk_size(exec)?) {
        let rows = fetch::<C, _>(exec, relation.foreign_key, chunk).await?;
        for row in &rows {
            let key = row.read::<P::Key>(relation.foreign_key)?;
            if out.contains_key(&key) {
                return Err(DbError::new(ErrorKind::TooManyRows).into());
            }
            room(out.len(), budget.max_edges)?;
            room(out.len(), budget.max_related)?;
            room(out.len(), budget.max_output_items)?;
            out.insert(key, C::from_row(row)?);
        }
    }
    Ok(out)
}
/// Loads deduplicated pivot edges, then active related rows in bounded batches.
///
/// Results and edge order are unspecified. Uses [`RelationBudget::default`] cumulative item
/// bounds; use [`load_belongs_to_many_with_budget`] to override them. Page parents to further
/// bound memory; use a transaction
/// when a consistent snapshot across the pivot and related fetches is needed.
///
/// # Errors
/// Metadata, provider, bound or decoding failures abort the entire load.
pub async fn load_belongs_to_many<P: Model, R: Model + Clone>(
    exec: &mut dyn Executor,
    parents: &[P],
    relation: BelongsToMany<P, R>,
) -> Result<HashMap<P::Key, Vec<R>>, ModelError> {
    load_belongs_to_many_with_budget(exec, parents, relation, RelationBudget::default()).await
}
/// Loads unique pivot edges and bounds cumulative edges, related records and output clones.
/// Overflow returns `Db(TooManyRows)` before retaining/expanding an excess item, never partial groups.
///
/// # Errors
/// Propagates metadata, provider, decoding and cumulative budget failures.
pub async fn load_belongs_to_many_with_budget<P: Model, R: Model + Clone>(
    exec: &mut dyn Executor,
    parents: &[P],
    relation: BelongsToMany<P, R>,
    budget: RelationBudget,
) -> Result<HashMap<P::Key, Vec<R>>, ModelError> {
    let pivot = table_named(P::SCHEMA, relation.table)?;
    column(relation.parent_fk)?;
    column(relation.related_fk)?;
    if relation.parent_fk == relation.related_fk {
        return Err(invalid());
    }
    check_field::<R>(R::PRIMARY_KEY)?;
    let keys = dedup(parents.iter().map(|parent| parent.key().clone()));
    let mut out: HashMap<P::Key, Vec<R>> = HashMap::new();
    if keys.is_empty() {
        return Ok(out);
    }
    let size = chunk_size(exec)?;
    let mut edges = HashSet::new();
    let mut related = HashSet::new();
    for chunk in keys.chunks(size) {
        let query = Select::new()
            .from(pivot.clone())
            .select([relation.parent_fk, relation.related_fk])
            .where_expr(
                column(relation.parent_fk)?.try_in_list_bounded(
                    chunk
                        .iter()
                        .cloned()
                        .map(|key| Expr::Param(key.into_query_value())),
                    size,
                )?,
            );
        for row in exec
            .fetch_all_query_async(&query, exec.fetch_defaults())
            .await?
        {
            let edge = (
                row.read::<P::Key>(relation.parent_fk)?,
                row.read::<R::Key>(relation.related_fk)?,
            );
            if !edges.contains(&edge) {
                room(edges.len(), budget.max_edges)?;
                if !related.contains(&edge.1) {
                    room(related.len(), budget.max_related)?;
                    related.insert(edge.1.clone());
                }
                edges.insert(edge);
            }
        }
    }
    let related = related.into_iter().collect::<Vec<_>>();
    let mut records = HashMap::new();
    for chunk in related.chunks(size) {
        for row in &fetch::<R, _>(exec, R::PRIMARY_KEY, chunk).await? {
            let record = R::from_row(row)?;
            if !records.contains_key(record.key()) {
                room(records.len(), budget.max_related)?;
            }
            records.insert(record.key().clone(), record);
        }
    }
    let mut output_items = 0;
    for (parent, related) in edges {
        if let Some(record) = records.get(&related) {
            room(output_items, budget.max_output_items)?;
            out.entry(parent).or_default().push(record.clone());
            output_items += 1;
        }
    }
    Ok(out)
}

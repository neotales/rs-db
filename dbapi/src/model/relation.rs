//! Batch loaders use bounded per-chunk fetches, not queries per record.
use super::{Model, ModelError, column, invalid, table, table_named, unsupported};
use crate::query::{Expr, IntoQueryValue, Select};
use crate::{DbError, ErrorKind, Executor, Row, RowLimit};
use std::{
    collections::{HashMap, HashSet},
    fmt,
    marker::PhantomData,
};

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
        column(name)?.in_list(
            keys.iter()
                .cloned()
                .map(|key| Expr::Param(key.into_query_value()))
                .collect::<Vec<_>>(),
        ),
    );
    if let Some(deleted) = M::DELETED_AT {
        query = query.where_expr(column(deleted)?.is_null());
    }
    Ok(exec
        .fetch_all_query_async(&query, RowLimit::DEFAULT)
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
    check_field::<P>(P::PRIMARY_KEY)?;
    let keys = dedup(children.iter().filter_map(relation.foreign_key));
    let mut out = HashMap::new();
    if keys.is_empty() {
        return Ok(out);
    }
    for chunk in keys.chunks(chunk_size(exec)?) {
        for parent in P::from_rows(&fetch::<P, _>(exec, P::PRIMARY_KEY, chunk).await?)? {
            out.insert(parent.key().clone(), parent);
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
    check_field::<C>(relation.foreign_key)?;
    let keys = dedup(parents.iter().map(|parent| parent.key().clone()));
    let mut out: HashMap<P::Key, Vec<C>> = HashMap::new();
    if keys.is_empty() {
        return Ok(out);
    }
    for chunk in keys.chunks(chunk_size(exec)?) {
        let rows = fetch::<C, _>(exec, relation.foreign_key, chunk).await?;
        let groups = rows
            .iter()
            .map(|row| row.read::<P::Key>(relation.foreign_key))
            .collect::<Result<Vec<_>, _>>()?;
        for (key, child) in groups.into_iter().zip(C::from_rows(&rows)?) {
            out.entry(key).or_default().push(child);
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
    let groups = load_has_many(exec, parents, HasMany::new(relation.foreign_key)).await?;
    groups
        .into_iter()
        .map(|(key, mut children)| {
            if children.len() != 1 {
                return Err(DbError::new(ErrorKind::TooManyRows).into());
            }
            Ok((key, children.remove(0)))
        })
        .collect()
}
/// Loads deduplicated pivot edges, then active related rows in bounded batches.
///
/// Results and edge order are unspecified. Page parents to bound memory; use a transaction
/// when a consistent snapshot across the pivot and related fetches is needed.
///
/// # Errors
/// Metadata, provider, bound or decoding failures abort the entire load.
pub async fn load_belongs_to_many<P: Model, R: Model + Clone>(
    exec: &mut dyn Executor,
    parents: &[P],
    relation: BelongsToMany<P, R>,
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
    let mut edges = Vec::new();
    for chunk in keys.chunks(size) {
        let query = Select::new()
            .from(pivot.clone())
            .select([relation.parent_fk, relation.related_fk])
            .where_expr(
                column(relation.parent_fk)?.in_list(
                    chunk
                        .iter()
                        .cloned()
                        .map(|key| Expr::Param(key.into_query_value()))
                        .collect::<Vec<_>>(),
                ),
            );
        for row in exec
            .fetch_all_query_async(&query, RowLimit::DEFAULT)
            .await?
        {
            edges.push((
                row.read::<P::Key>(relation.parent_fk)?,
                row.read::<R::Key>(relation.related_fk)?,
            ));
        }
    }
    let edges = dedup(edges);
    let related = dedup(edges.iter().map(|(_, key)| key.clone()));
    let mut records = HashMap::new();
    for chunk in related.chunks(size) {
        for record in R::from_rows(&fetch::<R, _>(exec, R::PRIMARY_KEY, chunk).await?)? {
            records.insert(record.key().clone(), record);
        }
    }
    for (parent, related) in edges {
        if let Some(record) = records.get(&related) {
            out.entry(parent).or_default().push(record.clone());
        }
    }
    Ok(out)
}

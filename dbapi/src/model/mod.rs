//! Explicit-executor models, checked writes and bounded batch relations.
//!
//! Hooks run inside the caller's transaction, not after commit. Errors after dispatch do not
//! imply rollback; callers own transactions, retry policy and database UTC configuration.
//!
//! With `model-macros`, one attribute generates row conversion, typed columns and metadata:
//! ```no_run
//! # #[cfg(feature = "model-macros")]
//! # async fn example(pool: &dyn neotales_dbapi::Pool) -> Result<u64, neotales_dbapi::model::ModelError> {
//! use neotales_dbapi::model::{Fill, Model};
//! #[neotales_dbapi::model(table = "people")]
//! struct Person {
//!     #[default]
//!     id: i64,
//!     #[fillable]
//!     name: String,
//! }
//! let mut executor = pool;
//! let input = Fill::new().set(Person::name, "Ada");
//! Person::create(&mut executor).fill(input).execute().await
//! # }
//! ```
//!
//! Put `#[model]` before `#[derive(Debug)]` so it can generate redacted formatting for
//! `#[hidden]` fields. An independently implemented (or earlier derived) `Debug` on a model
//! with hidden fields is rejected rather than risking disclosure:
//! ```compile_fail
//! #[derive(Debug)]
//! #[neotales_dbapi::model]
//! struct MisorderedDebug {
//!     id: i64,
//!     #[hidden]
//!     password_hash: String,
//! }
//! ```
//! Models without hidden fields keep their ordinary derived `Debug`.
//!
//! Model attributes cannot be mixed with the legacy derive/helper namespace:
//! ```compile_fail
//! #[neotales_dbapi::model]
//! #[derive(neotales_dbapi::FromRow)]
//! struct Duplicate { id: i64 }
//! ```
//! ```compile_fail
//! #[neotales_dbapi::model]
//! struct Mixed { #[db(default)] id: i64 }
//! ```
//! Keys must be non-optional, and assignment types are checked at compile time:
//! ```compile_fail
//! #[neotales_dbapi::model]
//! struct OptionalKey { id: Option<i64> }
//! ```
//! ```compile_fail
//! use neotales_dbapi::model::Fill;
//! #[neotales_dbapi::model]
//! struct Person { #[default] id: i64, #[fillable] name: String }
//! let _ = Fill::<Person>::new().set(Person::name, 42_i64);
//! ```

mod entry;
mod query;
mod relation;
mod write;

pub use entry::ModelEntry;
pub use query::ModelQuery;
pub use relation::*;
pub use write::{Create, Fill, ModelFactory, ModelHooks, Update};

use crate::query::{Expr, Ident, IntoQueryValue, TableRef};
use crate::{DbError, ErrorKind, Executor, FromRow, FromValue, ToRow, Value};
use std::{fmt, hash::Hash};

/// Visibility of rows carrying a soft-delete timestamp.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SoftDeleteScope {
    /// Only rows without a deletion stamp.
    #[default]
    ActiveOnly,
    /// Active and deleted rows.
    WithTrashed,
    /// Only rows with a deletion stamp.
    OnlyTrashed,
}

/// Model failure. Formatting never includes submitted values or model metadata.
#[non_exhaustive]
pub enum ModelError {
    /// Database or validation failure.
    Db(DbError),
    /// No row matched.
    NotFound {
        /// Model table metadata (not included in formatted diagnostics).
        table: &'static str,
    },
    /// Assignment was not permitted.
    Guarded {
        /// Denied SQL column.
        column: &'static str,
    },
    /// A required insert value was omitted.
    MissingField {
        /// Missing SQL column.
        column: &'static str,
    },
    /// SQL succeeded but its after hook failed; commit is not implied.
    AfterHook(DbError),
}

impl fmt::Display for ModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Db(_) => "model database operation failed",
            Self::NotFound { .. } => "model not found",
            Self::Guarded { .. } => "model column is guarded",
            Self::MissingField { .. } => "required model field is missing",
            Self::AfterHook(_) => "model after hook failed after successful SQL",
        })
    }
}
impl fmt::Debug for ModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for ModelError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Db(error) | Self::AfterHook(error) => Some(error),
            _ => None,
        }
    }
}
impl From<DbError> for ModelError {
    fn from(error: DbError) -> Self {
        Self::Db(error)
    }
}

/// Normalized SQL field metadata.
#[derive(Clone, Copy, Debug)]
pub struct Field {
    /// SQL column name.
    pub column: &'static str,
    /// Permits mass assignment, except for keys and managed columns.
    pub fillable: bool,
    /// Excludes the field from visible attributes, not from storage.
    pub hidden: bool,
    /// Requires an explicit value on insert.
    pub required: bool,
    /// Checks the wire value and any reverse cast.
    pub validate: fn(&Value) -> Result<(), DbError>,
}

/// A detached record; all I/O requires an explicit executor.
pub trait Model: FromRow + ToRow + ModelHooks + Sized + Send + Sync + 'static {
    /// Primary key wire type.
    type Key: FromValue + IntoQueryValue + Clone + Eq + Hash + Send + Sync + 'static;
    /// SQL table name.
    const TABLE: &'static str;
    /// Separate SQL schema identifier.
    const SCHEMA: Option<&'static str> = None;
    /// SQL key column.
    const PRIMARY_KEY: &'static str = "id";
    /// Database-managed creation timestamp.
    const CREATED_AT: Option<&'static str> = None;
    /// Database-managed modification timestamp.
    const UPDATED_AT: Option<&'static str> = None;
    /// Optional soft-delete timestamp column.
    const DELETED_AT: Option<&'static str> = None;
    /// SQL fields in declaration order.
    const FIELDS: &'static [Field];
    /// Borrows this record's primary key.
    fn key(&self) -> &Self::Key;
    /// Starts an active-only query with bounded default fetching.
    fn query(executor: &mut dyn Executor) -> ModelQuery<'_, Self> {
        ModelQuery::new(executor)
    }
    /// Starts a checked insert.
    fn create(executor: &mut dyn Executor) -> Create<'_, Self> {
        Create::new(executor)
    }
    /// SQL names and wire values in declaration order, excluding hidden/skipped fields.
    fn visible_attributes(&self) -> Vec<(&'static str, Value)> {
        self.to_named_row()
            .entries
            .into_iter()
            .filter_map(|(column, expr)| {
                let field = Self::FIELDS
                    .iter()
                    .find(|field| field.column == column.as_str())?;
                match expr {
                    Expr::Param(ref value) if !field.hidden => Some((field.column, value.clone())),
                    _ => None,
                }
            })
            .collect()
    }
}

/// A reusable predicate, without authority to replace mandatory model constraints.
pub trait Scope<M: Model> {
    /// Returns a predicate conjoined with key and soft-delete constraints.
    fn predicate(&self) -> Expr;
}

fn invalid() -> ModelError {
    DbError::new(ErrorKind::InvalidArgument).into()
}
fn unsupported() -> ModelError {
    DbError::new(ErrorKind::Unsupported).into()
}
fn table<M: Model>() -> Result<TableRef, ModelError> {
    table_named(M::SCHEMA, M::TABLE)
}
fn table_named(schema: Option<&str>, name: &str) -> Result<TableRef, ModelError> {
    let name = Ident::new(name)?;
    Ok(match schema {
        Some(schema) => TableRef::with_schema_ident(Ident::new(schema)?, name),
        None => TableRef::from_ident(name),
    })
}
fn column(name: &str) -> Result<Expr, ModelError> {
    Ok(Expr::Column(crate::query::ColumnRef::from_ident(
        Ident::new(name)?,
    )))
}
fn managed<M: Model>(column: &str) -> bool {
    [M::CREATED_AT, M::UPDATED_AT, M::DELETED_AT].contains(&Some(column))
}

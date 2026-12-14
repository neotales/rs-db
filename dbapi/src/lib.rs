#![doc = include_str!("../README.md")]
//! Driver-neutral async SQL execution, detached bounded row access, and dialect-aware query building.
//!
//! A provider owns connection acquisition, type conversion, transaction behavior, and cleanup. All
//! operations use boxed `Send` futures so the traits are object safe. This contract cannot directly
//! wrap browser APIs whose futures are `!Send` (for example, D1 Workers bindings). The [`local`]
//! module mirrors these traits without a `Send` future bound for that case; it is a local-thread
//! API, not a thread-transfer grant. The [`query`] module provides a typed SQL AST and dialect
//! renderer with optional raw-SQL overrides.
//!
//! The `model` feature adds explicit-executor model traits and write builders without macros.
//! `model-macros` also enables `#[model]`. Model `.returning()` rejects MSSQL, even though
//! the lower-level insert/update builders support its `OUTPUT` clause.
//!
//! The [`sync`] module provides runtime-neutral synchronous counterparts that reuse the same rows,
//! limits, options, and errors. The optional `blocking` feature adds `blocking::BlockingPool`,
//! which drives an asynchronous pool on dedicated worker threads for callers that cannot await.
//! The `blocking` feature is not supported on wasm32. Async or local traits may be used with
//! providers that support them, but D1's local DBAPI operations currently fail closed.
//!
//! # Example
//!
//! ```no_run
//! use neotales_dbapi::{DbType, Parameter, Pool, QueryOptions, RowLimit};
//!
//! # async fn run(pool: &dyn Pool) -> Result<(), neotales_dbapi::DbError> {
//! let mut session = pool.acquire_async().await?;
//! let params = [Parameter::new(DbType::I64, neotales_dbapi::Value::I64(7))?];
//! // SQLite uses `?`; PostgreSQL uses `$1`. The provider does not rewrite SQL.
//! let mut reader = session.fetch_async("SELECT name FROM users WHERE id = ?",
//!     QueryOptions::new().bind_all(&params).row_limit(RowLimit::new(10, 4096)?)).await?;
//! while let Some(row) = reader.next_row_async().await? {
//!     if let Some(name) = row.read::<Option<String>>("name")? {
//!         println!("{name}");
//!     }
//! }
//! reader.finish_async().await?;
//! # Ok(())
//! # }
//! ```
//!
//! A reader owns one statement's result sets until it is finished or dropped. `next_row_async` yields
//! rows from the current set. `has_next_set_async` advances, discarding any unread rows in the current
//! set, and reports whether another set exists. `finish_async` drains and discards the full batch so a
//! later statement error is not hidden. A provider with unread results still attached must discard
//! the connection when a reader is dropped; a provider that materializes the bounded batch before
//! returning may already have made the connection reusable.
//!
//! The [`paging`] module adds page and row views over one existing reader. It dispatches no SQL and
//! does not change the reader's parameters, telemetry, or bounded `RowLimit`; the page view exposes
//! result-set boundaries, including empty sets. Its [`paging::multi`] submodule adds explicit
//! multi-request paging where a caller-implemented source owns each request, continuation, and
//! keyset/offset logic. [`local::paging`] mirrors both for `!Send` local futures, and
//! [`sync::paging`] provides native blocking iterators over the synchronous reader.
//!
//! Native positional placeholder syntax is preserved (SQL is never rewritten):
//!
//! ```
//! use neotales_dbapi::{DbType, Parameter, Value};
//! let sqlite_sql = "SELECT name FROM users WHERE id = ?";
//! let sqlite_parameters = [Parameter::new(DbType::I64, Value::I64(7))?];
//! let postgres_sql = "SELECT name FROM users WHERE id = $1 AND active = $2";
//! let postgres_parameters = [
//!     Parameter::new(DbType::I64, Value::I64(7))?,
//!     Parameter::new(DbType::Bool, Value::Bool(true))?,
//! ];
//! # let _ = (sqlite_sql, sqlite_parameters, postgres_sql, postgres_parameters);
//! # Ok::<(), neotales_dbapi::DbError>(())
//! ```

#[cfg(all(feature = "blocking", target_arch = "wasm32"))]
compile_error!(
    "neotales-dbapi's blocking feature is unsupported on wasm32; disable it and consult your provider's supported APIs"
);

#[cfg(all(feature = "pool", target_arch = "wasm32"))]
compile_error!(
    "neotales-dbapi's pool feature is unsupported on wasm32; disable it and consult your provider's supported APIs"
);

pub mod advisory;
pub mod bind;
#[cfg(all(feature = "blocking", not(target_arch = "wasm32")))]
pub mod blocking;
pub mod collect;
pub mod local;
#[cfg(feature = "model")]
pub mod model;
#[cfg(feature = "model-macros")]
pub use neotales_dbapi_macros::model;
pub mod paging;
#[cfg(all(feature = "pool", not(target_arch = "wasm32")))]
pub mod pool;
pub mod query;
pub mod schema;
pub mod sync;
mod transaction_error;
pub mod types;
pub mod wire;
pub use transaction_error::TransactionError;

/// Everyday async query, schema, row and model imports without local/sync collisions.
pub mod prelude {
    pub use crate::TransactionError;
    #[cfg(feature = "model")]
    pub use crate::model::{Fill, Model, ModelError};
    pub use crate::query::{
        Query, Select, all, any, avg, col, func, func_distinct, lit, max, min, not, param, qcol,
        sum,
    };
    pub use crate::schema::{SchemaBuilder, SchemaPlan};
    pub use crate::{
        DbError, Dialect, ErrorKind, FromRow, Pool, PoolQueryExt, QueryOptions, Row, RowLimit,
        Session, SessionQueryExt, ToRow, Transaction, TransactionQueryExt, TxOptions, row,
    };
    #[cfg(feature = "macros")]
    pub use crate::{Table, sql};
    #[cfg(feature = "model-macros")]
    pub use neotales_dbapi_macros::model;
}

pub use query::ToRow;
pub use types::{DbDate, DbDecimal, DbJson, DbTimestamp, DbTimestampTz, DbUuid};

#[cfg(feature = "macros")]
pub use neotales_dbapi_macros::{FromRow, Table, ToRow, sql};

pub use neotales_resilience::{Cancellation, Delay};
use neotales_resilience::{
    RetryOutcome, RetryPolicy as ResilienceRetryPolicy, execute_idempotent_retry,
};
use std::{
    borrow::Cow,
    collections::{BTreeMap, VecDeque},
    error::Error,
    fmt,
    future::{Future, poll_fn},
    num::NonZeroUsize,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

/// A `Send` boxed future returning a sanitized database result.
pub type DbFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, DbError>> + Send + 'a>>;

/// SQL logical type used to define typed null parameters and expected row values.
///
/// External exhaustive matches deliberately fail; include a conservative wildcard.
///
/// ```compile_fail,E0004
/// use neotales_dbapi::DbType;
/// fn known(value: DbType) {
///     match value {
///         DbType::Bool | DbType::I64 | DbType::F64 | DbType::Text | DbType::Bytes
///         | DbType::Uuid | DbType::Date | DbType::Timestamp | DbType::TimestampTz
///         | DbType::Decimal | DbType::Json | DbType::Untyped => {}
///     }
/// }
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum DbType {
    /// Boolean.
    Bool,
    /// Signed 64-bit integer.
    I64,
    /// 64-bit floating-point number.
    F64,
    /// Text string.
    Text,
    /// Opaque byte buffer.
    Bytes,
    /// 128-bit UUID.
    Uuid,
    /// Gregorian calendar date (days since Unix epoch `1970-01-01`).
    Date,
    /// Timezone-naive timestamp (microseconds since `1970-01-01T00:00:00`).
    Timestamp,
    /// Timezone-aware UTC timestamp (microseconds since `1970-01-01T00:00:00Z`).
    TimestampTz,
    /// Exact base-10 decimal string.
    Decimal,
    /// RFC 8259 JSON payload string.
    Json,
    /// Untyped SQL null whose target column type is inferred by the database engine.
    Untyped,
}

/// A supported, owned parameter or cell value.
#[derive(Clone, PartialEq)]
#[non_exhaustive]
pub enum Value {
    /// Null with an explicit (or `Untyped`) SQL type.
    Null(DbType),
    /// Boolean.
    Bool(bool),
    /// Signed 64-bit integer.
    I64(i64),
    /// Finite 64-bit float.
    F64(f64),
    /// UTF-8 text.
    Text(String),
    /// Opaque bytes.
    Bytes(Vec<u8>),
    /// 128-bit UUID bytes (network byte order).
    Uuid([u8; 16]),
    /// Calendar date expressed as whole days since Unix epoch (`1970-01-01`).
    Date(i32),
    /// Timezone-naive timestamp expressed as microseconds since `1970-01-01T00:00:00`.
    Timestamp(i64),
    /// Timezone-aware UTC timestamp expressed as microseconds since `1970-01-01T00:00:00Z`.
    TimestampTz(i64),
    /// Validated base-10 decimal literal string.
    Decimal(String),
    /// Validated RFC 8259 JSON payload string.
    Json(String),
}
impl fmt::Debug for Value {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null(db_type) => formatter.debug_tuple("Null").field(db_type).finish(),
            Self::Bool(_) => formatter.write_str("Bool([redacted])"),
            Self::I64(_) => formatter.write_str("I64([redacted])"),
            Self::F64(_) => formatter.write_str("F64([redacted])"),
            Self::Text(v) => write!(formatter, "Text([redacted; len={}])", v.len()),
            Self::Bytes(v) => write!(formatter, "Bytes([redacted; len={}])", v.len()),
            Self::Uuid(_) => formatter.write_str("Uuid([redacted])"),
            Self::Date(_) => formatter.write_str("Date([redacted])"),
            Self::Timestamp(_) => formatter.write_str("Timestamp([redacted])"),
            Self::TimestampTz(_) => formatter.write_str("TimestampTz([redacted])"),
            Self::Decimal(v) => write!(formatter, "Decimal([redacted; len={}])", v.len()),
            Self::Json(v) => write!(formatter, "Json([redacted; len={}])", v.len()),
        }
    }
}
impl Value {
    /// Rejects non-finite floats, invalid decimals/JSON strings, or out-of-range dates/timestamps;
    /// providers must preserve all other variants exactly.
    ///
    /// # Errors
    /// Returns `InvalidArgument` for NaN/infinity, invalid decimal/JSON syntax, or out-of-range dates.
    pub fn validate(&self) -> Result<(), DbError> {
        match self {
            Self::F64(value) if !value.is_finite() => {
                Err(DbError::invalid(InvalidArgumentReason::NonFiniteFloat))
            }
            Self::Date(days) if !wire::is_valid_unix_days(*days) => {
                Err(DbError::new(ErrorKind::InvalidArgument))
            }
            Self::Timestamp(micros) | Self::TimestampTz(micros)
                if !wire::is_valid_unix_micros(*micros) =>
            {
                Err(DbError::new(ErrorKind::InvalidArgument))
            }
            Self::Decimal(s) if !wire::validate_decimal_str(s) => {
                Err(DbError::new(ErrorKind::InvalidArgument))
            }
            Self::Json(s) if !wire::validate_json_str(s) => {
                Err(DbError::new(ErrorKind::InvalidArgument))
            }
            _ => Ok(()),
        }
    }
    /// Returns the logical [`DbType`] associated with this value.
    #[must_use]
    pub const fn db_type(&self) -> DbType {
        match self {
            Self::Null(db_type) => *db_type,
            Self::Bool(_) => DbType::Bool,
            Self::I64(_) => DbType::I64,
            Self::F64(_) => DbType::F64,
            Self::Text(_) => DbType::Text,
            Self::Bytes(_) => DbType::Bytes,
            Self::Uuid(_) => DbType::Uuid,
            Self::Date(_) => DbType::Date,
            Self::Timestamp(_) => DbType::Timestamp,
            Self::TimestampTz(_) => DbType::TimestampTz,
            Self::Decimal(_) => DbType::Decimal,
            Self::Json(_) => DbType::Json,
        }
    }
}

/// A positional or named parameter whose value must match its declared type exactly.
#[derive(Clone, PartialEq)]
pub struct Parameter {
    db_type: DbType,
    value: Value,
}

impl fmt::Debug for Parameter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Parameter")
            .field("db_type", &self.db_type)
            .field("is_null", &matches!(self.value, Value::Null(_)))
            .finish_non_exhaustive()
    }
}

/// Static mapping from a concrete Rust value type to its SQL [`DbType`].
pub trait StaticDbType {
    /// Logical [`DbType`] for this Rust type.
    const DB_TYPE: DbType;
}

impl StaticDbType for bool {
    const DB_TYPE: DbType = DbType::Bool;
}
impl StaticDbType for i8 {
    const DB_TYPE: DbType = DbType::I64;
}
impl StaticDbType for i16 {
    const DB_TYPE: DbType = DbType::I64;
}
impl StaticDbType for i32 {
    const DB_TYPE: DbType = DbType::I64;
}
impl StaticDbType for i64 {
    const DB_TYPE: DbType = DbType::I64;
}
impl StaticDbType for u8 {
    const DB_TYPE: DbType = DbType::I64;
}
impl StaticDbType for u16 {
    const DB_TYPE: DbType = DbType::I64;
}
impl StaticDbType for u32 {
    const DB_TYPE: DbType = DbType::I64;
}
impl StaticDbType for f32 {
    const DB_TYPE: DbType = DbType::F64;
}
impl StaticDbType for f64 {
    const DB_TYPE: DbType = DbType::F64;
}
impl StaticDbType for str {
    const DB_TYPE: DbType = DbType::Text;
}
impl StaticDbType for &str {
    const DB_TYPE: DbType = DbType::Text;
}
impl StaticDbType for String {
    const DB_TYPE: DbType = DbType::Text;
}
impl StaticDbType for &String {
    const DB_TYPE: DbType = DbType::Text;
}
impl StaticDbType for Cow<'_, str> {
    const DB_TYPE: DbType = DbType::Text;
}
impl StaticDbType for Arc<str> {
    const DB_TYPE: DbType = DbType::Text;
}
impl StaticDbType for Vec<u8> {
    const DB_TYPE: DbType = DbType::Bytes;
}
impl StaticDbType for &[u8] {
    const DB_TYPE: DbType = DbType::Bytes;
}

impl Parameter {
    /// Creates and validates one parameter without coercion.
    ///
    /// # Errors
    /// Returns `InvalidArgument` for a type mismatch or non-finite float.
    pub fn new(db_type: DbType, value: Value) -> Result<Self, DbError> {
        let matches = matches!((&value, db_type), (Value::Null(t), expected) if *t == expected)
            || matches!(
                (&value, db_type),
                (Value::Bool(_), DbType::Bool)
                    | (Value::I64(_), DbType::I64)
                    | (Value::F64(_), DbType::F64)
                    | (Value::Text(_), DbType::Text)
                    | (Value::Bytes(_), DbType::Bytes)
                    | (Value::Uuid(_), DbType::Uuid)
                    | (Value::Date(_), DbType::Date)
                    | (Value::Timestamp(_), DbType::Timestamp)
                    | (Value::TimestampTz(_), DbType::TimestampTz)
                    | (Value::Decimal(_), DbType::Decimal)
                    | (Value::Json(_), DbType::Json)
            );
        if !matches {
            return Err(DbError::invalid(
                InvalidArgumentReason::ParameterTypeMismatch,
            ));
        }
        value.validate()?;
        Ok(Self { db_type, value })
    }

    /// Creates a boolean parameter.
    #[must_use]
    pub const fn bool(value: bool) -> Self {
        Self {
            db_type: DbType::Bool,
            value: Value::Bool(value),
        }
    }

    /// Creates a signed 64-bit integer parameter.
    #[must_use]
    pub const fn i64(value: i64) -> Self {
        Self {
            db_type: DbType::I64,
            value: Value::I64(value),
        }
    }

    /// Creates a validated finite 64-bit floating-point parameter.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if `value` is NaN or infinite.
    pub fn f64(value: f64) -> Result<Self, DbError> {
        Self::new(DbType::F64, Value::F64(value))
    }

    /// Creates a UTF-8 text parameter.
    #[must_use]
    pub fn text(value: impl Into<String>) -> Self {
        Self {
            db_type: DbType::Text,
            value: Value::Text(value.into()),
        }
    }

    /// Creates an opaque byte-slice parameter.
    #[must_use]
    pub fn bytes(value: impl Into<Vec<u8>>) -> Self {
        Self {
            db_type: DbType::Bytes,
            value: Value::Bytes(value.into()),
        }
    }

    /// Creates a 128-bit UUID parameter.
    #[must_use]
    pub const fn uuid(bytes: [u8; 16]) -> Self {
        Self {
            db_type: DbType::Uuid,
            value: Value::Uuid(bytes),
        }
    }

    /// Creates a validated SQL `DATE` parameter from whole days since `1970-01-01`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if outside years `1..=9999`.
    pub fn date(unix_days: i32) -> Result<Self, DbError> {
        Self::new(DbType::Date, Value::Date(unix_days))
    }

    /// Creates a validated naive SQL `TIMESTAMP` parameter from Unix microseconds.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if outside years `1..=9999`.
    pub fn timestamp(micros: i64) -> Result<Self, DbError> {
        Self::new(DbType::Timestamp, Value::Timestamp(micros))
    }

    /// Creates a validated UTC `TIMESTAMPTZ` parameter from Unix microseconds.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if outside years `1..=9999`.
    pub fn timestamp_tz(micros: i64) -> Result<Self, DbError> {
        Self::new(DbType::TimestampTz, Value::TimestampTz(micros))
    }

    /// Creates a validated base-10 decimal parameter.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if not a finite decimal string.
    pub fn decimal(value: impl Into<String>) -> Result<Self, DbError> {
        Self::new(DbType::Decimal, Value::Decimal(value.into()))
    }

    /// Creates a validated RFC 8259 JSON payload parameter.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if not valid JSON.
    pub fn json(value: impl Into<String>) -> Result<Self, DbError> {
        Self::new(DbType::Json, Value::Json(value.into()))
    }

    /// Creates a typed SQL null parameter.
    #[must_use]
    pub const fn null(db_type: DbType) -> Self {
        Self {
            db_type,
            value: Value::Null(db_type),
        }
    }

    /// Creates an untyped SQL null parameter whose type is inferred by the database engine.
    #[must_use]
    pub const fn null_untyped() -> Self {
        Self::null(DbType::Untyped)
    }

    /// Returns the declared SQL type.
    #[must_use]
    pub const fn db_type(&self) -> DbType {
        self.db_type
    }
    /// Returns the validated owned value.
    #[must_use]
    pub fn value(&self) -> &Value {
        &self.value
    }
}

impl From<bool> for Parameter {
    fn from(value: bool) -> Self {
        Self::bool(value)
    }
}
impl From<i8> for Parameter {
    fn from(value: i8) -> Self {
        Self::i64(i64::from(value))
    }
}
impl From<i16> for Parameter {
    fn from(value: i16) -> Self {
        Self::i64(i64::from(value))
    }
}
impl From<i32> for Parameter {
    fn from(value: i32) -> Self {
        Self::i64(i64::from(value))
    }
}
impl From<i64> for Parameter {
    fn from(value: i64) -> Self {
        Self::i64(value)
    }
}
impl From<u8> for Parameter {
    fn from(value: u8) -> Self {
        Self::i64(i64::from(value))
    }
}
impl From<u16> for Parameter {
    fn from(value: u16) -> Self {
        Self::i64(i64::from(value))
    }
}
impl From<u32> for Parameter {
    fn from(value: u32) -> Self {
        Self::i64(i64::from(value))
    }
}
impl From<&str> for Parameter {
    fn from(value: &str) -> Self {
        Self::text(value)
    }
}
impl From<String> for Parameter {
    fn from(value: String) -> Self {
        Self::text(value)
    }
}
impl From<Vec<u8>> for Parameter {
    fn from(value: Vec<u8>) -> Self {
        Self::bytes(value)
    }
}
impl From<&[u8]> for Parameter {
    fn from(value: &[u8]) -> Self {
        Self::bytes(value.to_vec())
    }
}
impl TryFrom<f64> for Parameter {
    type Error = DbError;
    fn try_from(value: f64) -> Result<Self, Self::Error> {
        Self::f64(value)
    }
}
impl TryFrom<f32> for Parameter {
    type Error = DbError;
    fn try_from(value: f32) -> Result<Self, Self::Error> {
        Self::f64(f64::from(value))
    }
}
impl<T: Into<Self> + StaticDbType> From<Option<T>> for Parameter {
    fn from(value: Option<T>) -> Self {
        match value {
            Some(inner) => inner.into(),
            None => Self::null(T::DB_TYPE),
        }
    }
}

/// Database SQL dialect supported by `neotales-dbapi` providers, parameter binding, and query building.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub enum Dialect {
    /// SQLite.
    Sqlite,
    /// PostgreSQL.
    Postgres,
    /// MySQL.
    MySql,
    /// MariaDB.
    MariaDb,
    /// Microsoft SQL Server.
    Mssql,
    /// `ClickHouse`.
    ClickHouse,
    /// libSQL / Turso.
    LibSql,
    /// Cloudflare D1.
    D1,
}

mod dialect_switch;
pub use dialect_switch::DialectSwitch;
pub mod sql_server_batches;
pub mod trusted_sql;

impl Dialect {
    /// Returns the canonical lowercase dialect identifier.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sqlite => "sqlite",
            Self::Postgres => "postgres",
            Self::MySql => "mysql",
            Self::MariaDb => "mariadb",
            Self::Mssql => "mssql",
            Self::ClickHouse => "clickhouse",
            Self::LibSql => "libsql",
            Self::D1 => "d1",
        }
    }

    /// Returns whether the native wire protocol supports referencing one bound parameter index multiple times.
    #[must_use]
    pub const fn supports_param_reuse(self) -> bool {
        matches!(
            self,
            Self::Sqlite
                | Self::Postgres
                | Self::Mssql
                | Self::ClickHouse
                | Self::LibSql
                | Self::D1
        )
    }

    /// Returns whether the dialect supports `RETURNING` clauses on writes.
    ///
    /// Model `Create::returning` uses this capability and rejects MSSQL. The lower-level
    /// insert/update builders separately support MSSQL `OUTPUT`.
    #[must_use]
    pub const fn supports_returning(self) -> bool {
        matches!(
            self,
            Self::Sqlite | Self::Postgres | Self::MariaDb | Self::LibSql | Self::D1
        )
    }

    /// Returns whether the dialect supports SQL savepoints inside transactions.
    #[must_use]
    pub const fn supports_savepoints(self) -> bool {
        matches!(
            self,
            Self::Sqlite
                | Self::Postgres
                | Self::MySql
                | Self::MariaDb
                | Self::Mssql
                | Self::LibSql
        )
    }

    /// Returns the dialect's maximum parameter count per statement, if bounded by protocol/engine limits.
    #[must_use]
    pub const fn max_parameters(self) -> Option<u32> {
        match self {
            Self::Sqlite | Self::LibSql => Some(32_766),
            Self::Postgres | Self::MySql | Self::MariaDb => Some(65_535),
            Self::Mssql => Some(2_098),
            Self::D1 => Some(100),
            Self::ClickHouse => None,
        }
    }

    /// Returns the dialect's standard identifier quote character.
    #[must_use]
    pub const fn quote_ident_char(self) -> char {
        match self {
            Self::MySql | Self::MariaDb | Self::ClickHouse => '`',
            Self::Sqlite | Self::Postgres | Self::Mssql | Self::LibSql | Self::D1 => '"',
        }
    }
}

impl fmt::Display for Dialect {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Reported provider capabilities; true means the operation is supported as described.
///
/// Use [`Self::new`] and fluent overrides, not external record literals:
///
/// ```compile_fail,E0639
/// use neotales_dbapi::Capabilities;
/// let _ = Capabilities { transactions: true, ..Capabilities::default() };
/// ```
#[allow(clippy::struct_excessive_bools)] // Independent capability flags must be directly reportable.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct Capabilities {
    /// Interactive transactions on one acquired connection.
    pub transactions: bool,
    /// Requested portable isolation levels can be applied.
    pub isolation_level: bool,
    /// Read-only transactions can be requested.
    pub read_only_transactions: bool,
    /// Trusted script execution is supported.
    pub trusted_scripts: bool,
}

impl Capabilities {
    /// Creates a value with the documented defaults.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets `transactions`; all other fields retain their current values.
    #[must_use]
    pub fn with_transactions(mut self, transactions: bool) -> Self {
        self.transactions = transactions;
        self
    }
    /// Sets `isolation_level`; all other fields retain their current values.
    #[must_use]
    pub fn with_isolation_level(mut self, isolation_level: bool) -> Self {
        self.isolation_level = isolation_level;
        self
    }
    /// Sets `read_only_transactions`; all other fields retain their current values.
    #[must_use]
    pub fn with_read_only_transactions(mut self, read_only_transactions: bool) -> Self {
        self.read_only_transactions = read_only_transactions;
        self
    }
    /// Sets `trusted_scripts`; all other fields retain their current values.
    #[must_use]
    pub fn with_trusted_scripts(mut self, trusted_scripts: bool) -> Self {
        self.trusted_scripts = trusted_scripts;
        self
    }
}

/// Portable transaction isolation level.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum IsolationLevel {
    /// Serializable isolation.
    Serializable,
    /// Repeatable-read isolation.
    RepeatableRead,
    /// Read-committed isolation.
    ReadCommitted,
    /// Read-uncommitted isolation.
    ReadUncommitted,
}
/// Portable transaction options; omitted values retain provider-defined defaults.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct TxOptions {
    /// Requested isolation; unsupported requests fail before beginning.
    pub isolation: Option<IsolationLevel>,
    /// Requested read-only/access mode; unsupported requests fail before beginning.
    pub read_only: Option<bool>,
}

impl TxOptions {
    /// Creates a value with the documented defaults.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets `isolation`; all other fields retain their current values.
    #[must_use]
    pub fn with_isolation(mut self, isolation: Option<IsolationLevel>) -> Self {
        self.isolation = isolation;
        self
    }
    /// Sets `read_only`; all other fields retain their current values.
    #[must_use]
    pub fn with_read_only(mut self, read_only: Option<bool>) -> Self {
        self.read_only = read_only;
        self
    }
}

/// Statement execution options.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct ExecuteOptions {
    /// Provider-defined timeout in milliseconds; `None` means no requested timeout.
    pub timeout_ms: Option<u64>,
}

impl ExecuteOptions {
    /// Creates a value with the documented defaults.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets `timeout_ms`; all other fields retain their current values.
    #[must_use]
    pub fn with_timeout_ms(mut self, timeout_ms: Option<u64>) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }
}

/// Per-query inherit/off/on setting for telemetry or SQL capture.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum QuerySetting {
    /// Use the configured pool default.
    #[default]
    Inherit,
    /// Disable this query's setting, overriding an enabled pool default.
    Off,
    /// Enable this query's setting, overriding a disabled pool default.
    On,
}

/// Whether a standalone pool operation may use the configured retry policy.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum ReplaySafety {
    /// Do not retry. SQL shape is never used to infer safety.
    #[default]
    Never,
    /// The caller asserts that repeating this standalone operation is safe.
    ExplicitlyReplaySafe,
}

/// Pool retry configuration backed by `neotales-resilience`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetryPolicy {
    /// Execute once. This is the default.
    #[default]
    Disabled,
    /// Retry explicitly replay-safe standalone statements, up to the configured attempt cap.
    Enabled {
        /// Existing resilience retry policy, including bounded attempts and delay shape.
        policy: ResilienceRetryPolicy,
        /// Whether sanitized `Timeout` errors are retry candidates.
        retry_timeouts: bool,
    },
}
impl RetryPolicy {
    /// Builds an enabled retry policy using the resilience crate's bounded retry configuration.
    ///
    /// `retry_timeouts` is off unless explicitly requested. Busy and Connection failures are
    /// candidates by default, but retries still require [`ReplaySafety::ExplicitlyReplaySafe`].
    ///
    /// # Errors
    /// Returns [`InvalidRetryPolicy`] when `max_attempts` is zero or a delay's maximum is
    /// below its base (the underlying `RetryPolicyError` validation).
    pub fn new(
        max_attempts: u32,
        delay: Delay,
        retry_timeouts: bool,
    ) -> Result<Self, InvalidRetryPolicy> {
        let policy =
            ResilienceRetryPolicy::new(max_attempts, delay).map_err(|_| InvalidRetryPolicy)?;
        Ok(Self::Enabled {
            policy,
            retry_timeouts,
        })
    }
}

/// Retry configuration has zero attempts or a delay maximum below its base.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidRetryPolicy;
impl fmt::Display for InvalidRetryPolicy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("retry policy requires at least one attempt and delay maximum >= base")
    }
}
impl Error for InvalidRetryPolicy {}

/// Per-operation retry configuration override.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetrySetting {
    /// Use the containing pool's default.
    #[default]
    Inherit,
    /// Disable retries for this operation.
    Off,
    /// Replace the containing pool's retry policy for this operation.
    Use(RetryPolicy),
}

/// Caller-provided timer, backoff sleeper, cancellation flag, and random source for retries.
///
/// No runtime or task is created by this crate. The timer must measure the complete execution
/// budget (acquisition, attempts, and backoff), and must wake the executor when it expires.
/// Pool defaults share this value across calls; use [`QueryOptions::retry_runtime`] for a
/// cancellation token scoped to an individual operation.
pub struct RetryRuntime {
    cancellation: Arc<Cancellation>,
    timer: Arc<dyn Fn() -> RetryWait + Send + Sync>,
    sleep: Arc<dyn Fn(Duration) -> RetryWait + Send + Sync>,
    random: Arc<dyn Fn() -> u64 + Send + Sync>,
    // Only operation-local copies carry this. Weak ownership prevents retained provider options
    // from extending the operation's lifetime or imposing its gate on later independent calls.
    dispatch: Option<Weak<RetryDispatch>>,
}
impl Clone for RetryRuntime {
    fn clone(&self) -> Self {
        Self {
            cancellation: Arc::clone(&self.cancellation),
            timer: Arc::clone(&self.timer),
            sleep: Arc::clone(&self.sleep),
            random: Arc::clone(&self.random),
            dispatch: self.dispatch.clone(),
        }
    }
}

/// A boxed sendable caller-owned timer or sleeper future.
pub type RetryWait = Pin<Box<dyn Future<Output = ()> + Send>>;

impl RetryRuntime {
    /// Creates retry runtime callbacks. For an enabled, explicitly replay-safe operation the timer
    /// factory is called exactly once, before acquisition, even if the operation succeeds immediately.
    /// The sleeper is called for each backoff. Use a pending timer when no total deadline is desired.
    pub fn new(
        cancellation: Arc<Cancellation>,
        timer: impl Fn() -> RetryWait + Send + Sync + 'static,
        sleep: impl Fn(Duration) -> RetryWait + Send + Sync + 'static,
        random: impl Fn() -> u64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            cancellation,
            timer: Arc::new(timer),
            sleep: Arc::new(sleep),
            random: Arc::new(random),
            dispatch: None,
        }
    }
}

impl fmt::Debug for RetryRuntime {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RetryRuntime")
            .field("cancelled", &self.cancellation.is_cancelled())
            .finish_non_exhaustive()
    }
}

/// Sanitized operation outcome used by the optional observer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TelemetryOutcome {
    /// The operation succeeded. Row contents and affected-row counts are not included.
    Success,
    /// The operation failed with a stable database error category.
    Error(ErrorKind),
}

/// Fixed-cardinality operation name; SQL is never used as a metric label.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Operation {
    /// One execute statement.
    Execute,
    /// One bounded fetch statement.
    Fetch,
}

/// Safe telemetry event: no parameters, rows, results, driver text, or connection information.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct DbEvent {
    /// Fixed operation name suitable for a bounded metric label.
    pub operation: Operation,
    /// Elapsed wall time for the statement operation.
    pub duration: Duration,
    /// Sanitized result category.
    pub outcome: TelemetryOutcome,
    /// Optional SQL text when capture was explicitly enabled and the hook retained it.
    pub sql: Option<String>,
}

impl DbEvent {
    /// Creates a value with the required fields and safe defaults.
    #[must_use]
    pub fn new(operation: Operation, duration: Duration, outcome: TelemetryOutcome) -> Self {
        Self {
            operation,
            duration,
            outcome,
            sql: None,
        }
    }
    /// Sets `operation`; all other fields retain their current values.
    #[must_use]
    pub fn with_operation(mut self, operation: Operation) -> Self {
        self.operation = operation;
        self
    }
    /// Sets `duration`; all other fields retain their current values.
    #[must_use]
    pub fn with_duration(mut self, duration: Duration) -> Self {
        self.duration = duration;
        self
    }
    /// Sets `outcome`; all other fields retain their current values.
    #[must_use]
    pub fn with_outcome(mut self, outcome: TelemetryOutcome) -> Self {
        self.outcome = outcome;
        self
    }
    /// Sets `sql`; all other fields retain their current values.
    #[must_use]
    pub fn with_sql(mut self, sql: Option<String>) -> Self {
        self.sql = sql;
        self
    }
}

/// Optional SQL-only hook. Returning `None` suppresses SQL text; returning a string replaces it.
///
/// Panics are contained. A panic payload is intentionally forgotten to prevent a panicking
/// destructor from unwinding after the database operation; each hook panic may leak its payload.
pub type SqlCaptureHook = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;
/// Optional per-pool observer.
///
/// Panics are contained and do not affect database results. Because a panic payload's destructor
/// can itself panic, payloads from callback panics are intentionally forgotten; each such panic
/// may leak its payload.
pub type DbObserver = Arc<dyn Fn(&DbEvent) + Send + Sync>;

/// Pool-level defaults for telemetry, SQL capture, and retry support.
#[derive(Clone)]
#[non_exhaustive]
pub struct PoolPolicy {
    /// Whether telemetry is enabled by default. No observer means no event is emitted.
    pub telemetry_enabled: bool,
    /// Whether exact SQL capture is enabled by default. SQL literals/comments may contain secrets.
    pub sql_capture_enabled: bool,
    /// SQL-only pool hook, called only when SQL capture is enabled.
    pub sql_hook: Option<SqlCaptureHook>,
    /// Optional observer. Its panic is isolated from the database operation.
    pub observer: Option<DbObserver>,
    /// Retry default for standalone pool `execute_async`/`fetch_async` calls; default is Disabled.
    pub retry: RetryPolicy,
    /// Caller-owned scheduling and cancellation dependencies required when retries are enabled.
    pub retry_runtime: Option<RetryRuntime>,
    /// Default statement timeout for operations that inherit. `None` inherits the wrapped
    /// provider's default; use per-query `no_timeout()` to request disabling it.
    pub default_timeout: Option<Duration>,
    /// Default bounded fetch limit for operations that inherit.
    pub default_limit: RowLimit,
}

impl PoolPolicy {
    /// Creates a value with the documented defaults.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets `telemetry_enabled`; all other fields retain their current values.
    #[must_use]
    pub fn with_telemetry_enabled(mut self, telemetry_enabled: bool) -> Self {
        self.telemetry_enabled = telemetry_enabled;
        self
    }
    /// Sets `sql_capture_enabled`; all other fields retain their current values.
    #[must_use]
    pub fn with_sql_capture_enabled(mut self, sql_capture_enabled: bool) -> Self {
        self.sql_capture_enabled = sql_capture_enabled;
        self
    }
    /// Sets `sql_hook`; all other fields retain their current values.
    #[must_use]
    pub fn with_sql_hook(mut self, sql_hook: Option<SqlCaptureHook>) -> Self {
        self.sql_hook = sql_hook;
        self
    }
    /// Sets `observer`; all other fields retain their current values.
    #[must_use]
    pub fn with_observer(mut self, observer: Option<DbObserver>) -> Self {
        self.observer = observer;
        self
    }
    /// Sets `retry`; all other fields retain their current values.
    #[must_use]
    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }
    /// Sets `retry_runtime`; all other fields retain their current values.
    #[must_use]
    pub fn with_retry_runtime(mut self, retry_runtime: Option<RetryRuntime>) -> Self {
        self.retry_runtime = retry_runtime;
        self
    }
    /// Sets `default_timeout`; all other fields retain their current values.
    #[must_use]
    pub fn with_default_timeout(mut self, default_timeout: Option<Duration>) -> Self {
        self.default_timeout = default_timeout;
        self
    }
    /// Sets `default_limit`; all other fields retain their current values.
    #[must_use]
    pub fn with_default_limit(mut self, default_limit: RowLimit) -> Self {
        self.default_limit = default_limit;
        self
    }
}

impl Default for PoolPolicy {
    fn default() -> Self {
        let defaults = PoolDefaults::default();
        Self {
            telemetry_enabled: defaults.telemetry_enabled,
            sql_capture_enabled: defaults.sql_capture_enabled,
            sql_hook: None,
            observer: None,
            retry: defaults.retry,
            retry_runtime: None,
            default_timeout: defaults.timeout,
            default_limit: defaults.limit,
        }
    }
}
fn policy_defaults(policy: &PoolPolicy) -> PoolDefaults {
    PoolDefaults {
        timeout: policy.default_timeout,
        limit: policy.default_limit,
        telemetry_enabled: policy.telemetry_enabled,
        sql_capture_enabled: policy.sql_capture_enabled,
        retry: policy.retry,
    }
}
impl fmt::Debug for PoolPolicy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PoolPolicy")
            .field("telemetry_enabled", &self.telemetry_enabled)
            .field("sql_capture_enabled", &self.sql_capture_enabled)
            .field("has_sql_hook", &self.sql_hook.is_some())
            .field("has_observer", &self.observer.is_some())
            .field("retry", &self.retry)
            .field("has_retry_runtime", &self.retry_runtime.is_some())
            .field("default_timeout", &self.default_timeout)
            .field("default_limit", &self.default_limit)
            .finish()
    }
}

/// Placeholder binding mode for SQL statements.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum ParameterMode {
    /// Pass native dialect SQL and positional parameters through without rewriting.
    #[default]
    Native,
    /// Compile portable anonymous `?` placeholders in source order.
    Positional,
    /// Compile portable 1-based indexed placeholders (`$1`, `?1`, `@1`, `@p1`, `@P1`).
    Indexed,
    /// Compile portable named `@name` / `:name` placeholders from [`QueryOptions::named_parameters`].
    Named,
}

/// Owned parameters and policy overrides for one pool, session, transaction, or script operation.
#[derive(Clone, Default)]
pub struct QueryOptions {
    // Sticky caller validation: later setters must not erase an earlier error.
    validation_error: Option<DbError>,
    /// Ordered operation-local parameters. Never inherited from pool defaults.
    pub parameters: Vec<Parameter>,
    /// Named operation-local parameters used when `parameter_mode == ParameterMode::Named`.
    pub named_parameters: BTreeMap<String, Parameter>,
    /// Placeholder binding mode for this statement.
    pub parameter_mode: ParameterMode,
    /// Tri-state timeout override.
    pub timeout: TimeoutSetting,
    /// Tri-state bounded fetch-limit override.
    pub limit: LimitSetting,
    /// Resolved provider timeout, not a separate caller override.
    execute: ExecuteOptions,
    /// Whether telemetry is inherited, disabled, or enabled for this operation.
    pub telemetry: QuerySetting,
    /// Whether SQL capture is inherited, disabled, or enabled for this operation.
    pub sql_capture: QuerySetting,
    /// Per-query SQL hook, replacing the pool hook when present.
    pub sql_hook: Option<SqlCaptureHook>,
    /// Retry policy override for a standalone `PolicyPool` `execute_async`/`fetch_async` operation.
    pub retry: RetrySetting,
    /// Explicit caller assertion required before any retry can occur.
    pub replay_safety: ReplaySafety,
    /// Per-operation retry runtime, replacing the pool default when present.
    pub retry_runtime: Option<RetryRuntime>,
    // An enclosing policy handles telemetry and retry; callers cannot bypass validation.
    policy_applied: bool,
}
impl fmt::Debug for QueryOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QueryOptions")
            .field("parameter_count", &self.parameters.len())
            .field("named_parameter_count", &self.named_parameters.len())
            .field("parameter_mode", &self.parameter_mode)
            .field("timeout", &self.timeout)
            .field("limit", &self.limit)
            .field("execute", &self.execute)
            .field("telemetry", &self.telemetry)
            .field("sql_capture", &self.sql_capture)
            .field("has_sql_hook", &self.sql_hook.is_some())
            .field("retry", &self.retry)
            .field("replay_safety", &self.replay_safety)
            .field("has_retry_runtime", &self.retry_runtime.is_some())
            .finish_non_exhaustive()
    }
}
impl QueryOptions {
    /// Provider-facing execution settings after resolution.
    #[must_use]
    pub fn provider_execute_options(&self) -> ExecuteOptions {
        self.execute
    }
    /// Creates options that inherit every global default, carry no parameters, and remain
    /// non-replay-safe.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends one already validated parameter in positional order.
    #[must_use]
    pub fn bind(mut self, parameter: Parameter) -> Self {
        self.parameters.push(parameter);
        self
    }

    /// Appends parameters in slice order.
    #[must_use]
    pub fn bind_all(mut self, parameters: &[Parameter]) -> Self {
        self.parameters.extend_from_slice(parameters);
        self
    }

    /// Appends owned parameters from a `Vec` without cloning.
    #[must_use]
    pub fn bind_vec(mut self, mut parameters: Vec<Parameter>) -> Self {
        if self.parameters.is_empty() {
            self.parameters = parameters;
        } else {
            self.parameters.append(&mut parameters);
        }
        self
    }

    /// Appends parameters from an iterator in positional order.
    #[must_use]
    pub fn bind_iter(mut self, parameters: impl IntoIterator<Item = Parameter>) -> Self {
        self.parameters.extend(parameters);
        self
    }

    /// Appends a boolean parameter in positional order.
    #[must_use]
    pub fn bind_bool(mut self, value: bool) -> Self {
        self.parameters.push(Parameter {
            db_type: DbType::Bool,
            value: Value::Bool(value),
        });
        self
    }

    /// Appends a signed 64-bit integer parameter in positional order.
    #[must_use]
    pub fn bind_i64(mut self, value: i64) -> Self {
        self.parameters.push(Parameter {
            db_type: DbType::I64,
            value: Value::I64(value),
        });
        self
    }

    /// Appends finite float parameter with exact declared type.
    ///
    /// # Errors
    /// Returns `InvalidArgument` for a non-finite float.
    pub fn bind_f64(mut self, value: f64) -> Result<Self, DbError> {
        self.parameters
            .push(Parameter::new(DbType::F64, Value::F64(value))?);
        Ok(self)
    }

    /// Appends a UTF-8 text parameter in positional order.
    #[must_use]
    pub fn bind_text(mut self, value: impl Into<String>) -> Self {
        self.parameters.push(Parameter {
            db_type: DbType::Text,
            value: Value::Text(value.into()),
        });
        self
    }

    /// Appends an opaque bytes parameter in positional order.
    #[must_use]
    pub fn bind_bytes(mut self, value: impl Into<Vec<u8>>) -> Self {
        self.parameters.push(Parameter {
            db_type: DbType::Bytes,
            value: Value::Bytes(value.into()),
        });
        self
    }

    /// Appends a typed SQL null.
    #[must_use]
    pub fn bind_null(mut self, db_type: DbType) -> Self {
        self.parameters.push(Parameter {
            db_type,
            value: Value::Null(db_type),
        });
        self
    }

    /// Appends an untyped SQL null.
    #[must_use]
    pub fn bind_untyped_null(mut self) -> Self {
        self.parameters.push(Parameter::null_untyped());
        self
    }

    /// Sets portable anonymous `?` parameter mode and appends `parameters`.
    #[must_use]
    pub fn positional(mut self, parameters: impl IntoIterator<Item = Parameter>) -> Self {
        self.set_parameter_mode(ParameterMode::Positional);
        self.parameters.extend(parameters);
        self
    }

    /// Sets portable 1-based indexed parameter mode and appends `parameters`.
    #[must_use]
    pub fn indexed(mut self, parameters: impl IntoIterator<Item = Parameter>) -> Self {
        self.set_parameter_mode(ParameterMode::Indexed);
        self.parameters.extend(parameters);
        self
    }

    /// Sets portable `@name` / `:name` mode and inserts parameters, rejecting duplicate names.
    #[must_use]
    pub fn named<I, K>(mut self, parameters: I) -> Self
    where
        I: IntoIterator<Item = (K, Parameter)>,
        K: Into<String>,
    {
        self.set_parameter_mode(ParameterMode::Named);
        for (name, parameter) in parameters {
            self = self.bind_named(name, parameter);
        }
        self
    }

    /// Sets portable named parameter mode and inserts one parameter, rejecting duplicate names.
    #[must_use]
    pub fn bind_named(mut self, name: impl Into<String>, parameter: Parameter) -> Self {
        self.set_parameter_mode(ParameterMode::Named);
        if self
            .named_parameters
            .insert(name.into(), parameter)
            .is_some()
        {
            self.validation_error = Some(DbError::new(ErrorKind::InvalidArgument));
        }
        self
    }

    fn set_parameter_mode(&mut self, mode: ParameterMode) {
        if self.parameter_mode != ParameterMode::Native && self.parameter_mode != mode {
            self.validation_error = Some(DbError::new(ErrorKind::InvalidArgument));
        }
        self.parameter_mode = mode;
    }

    fn validate_parameters(&self) -> Result<(), DbError> {
        self.validation_error.map_or(Ok(()), Err)
    }

    /// Resolves SQL placeholders and parameters for `dialect`.
    ///
    /// When `parameter_mode == ParameterMode::Native`, SQL and `parameters` are borrowed directly
    /// with zero rewriting (rejecting non-empty `named_parameters`).
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] for invalid SQL, mixed/missing/unused parameters, or
    /// unsupported dialect placeholder forms.
    pub fn resolve_for_dialect<'a>(
        &'a self,
        sql: &'a str,
        dialect: Dialect,
    ) -> Result<(Cow<'a, str>, Cow<'a, [Parameter]>), DbError> {
        self.validate_parameters()?;
        match self.parameter_mode {
            ParameterMode::Native => {
                if !self.named_parameters.is_empty() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                Ok((Cow::Borrowed(sql), Cow::Borrowed(&self.parameters)))
            }
            ParameterMode::Positional => {
                if !self.named_parameters.is_empty() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                let compiled =
                    bind::compile(sql, &bind::Params::Positional(&self.parameters), dialect)?;
                let (sql, parameters) = compiled.into_parts();
                Ok((Cow::Owned(sql), Cow::Owned(parameters)))
            }
            ParameterMode::Indexed => {
                if !self.named_parameters.is_empty() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                let compiled =
                    bind::compile(sql, &bind::Params::Indexed(&self.parameters), dialect)?;
                let (sql, parameters) = compiled.into_parts();
                Ok((Cow::Owned(sql), Cow::Owned(parameters)))
            }
            ParameterMode::Named => {
                if !self.parameters.is_empty() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                let compiled =
                    bind::compile(sql, &bind::Params::Named(&self.named_parameters), dialect)?;
                let (sql, parameters) = compiled.into_parts();
                Ok((Cow::Owned(sql), Cow::Owned(parameters)))
            }
        }
    }

    /// Replaces the pool timeout for this operation.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = TimeoutSetting::Set(timeout);
        self
    }

    /// Explicitly requests no timeout for this operation.
    #[must_use]
    pub fn no_timeout(mut self) -> Self {
        self.timeout = TimeoutSetting::Disabled;
        self
    }

    /// Replaces the pool fetch limit for this operation.
    #[must_use]
    pub fn row_limit(mut self, limit: RowLimit) -> Self {
        self.limit = LimitSetting::Set(limit);
        self
    }

    /// Compatibility alias for [`Self::row_limit`].
    #[must_use]
    pub fn limit(self, limit: RowLimit) -> Self {
        self.row_limit(limit)
    }

    /// Sets telemetry inheritance/off/on.
    #[must_use]
    pub fn telemetry(mut self, setting: QuerySetting) -> Self {
        self.telemetry = setting;
        self
    }

    /// Sets SQL-capture inheritance/off/on.
    #[must_use]
    pub fn sql_capture(mut self, setting: QuerySetting) -> Self {
        self.sql_capture = setting;
        self
    }

    /// Sets retry inheritance/off/explicit policy.
    #[must_use]
    pub fn retry(mut self, setting: RetrySetting) -> Self {
        self.retry = setting;
        self
    }

    /// Replaces the per-operation SQL capture hook.
    #[must_use]
    pub fn sql_hook(mut self, hook: SqlCaptureHook) -> Self {
        self.sql_hook = Some(hook);
        self
    }

    /// Replaces the retry runtime for this operation.
    #[must_use]
    pub fn retry_runtime(mut self, runtime: RetryRuntime) -> Self {
        self.retry_runtime = Some(runtime);
        self
    }

    /// Marks the operation explicitly replay-safe. Defaults remain `Never`.
    #[must_use]
    pub fn replay_safe(mut self) -> Self {
        self.replay_safety = ReplaySafety::ExplicitlyReplaySafe;
        self
    }

    /// Resolves the timeout against pool defaults.
    #[must_use]
    pub fn resolved_timeout(&self, defaults: PoolDefaults) -> Option<Duration> {
        match self.timeout {
            TimeoutSetting::Inherit => defaults.timeout,
            TimeoutSetting::Disabled => None,
            TimeoutSetting::Set(timeout) => Some(timeout),
        }
    }

    /// Resolves the fetch limit against pool defaults.
    #[must_use]
    pub fn resolved_limit(&self, defaults: PoolDefaults) -> RowLimit {
        match self.limit {
            LimitSetting::Inherit => defaults.limit,
            LimitSetting::Set(limit) => limit,
        }
    }

    /// Resolve provider-facing timeout and reject policy options no wrapper handles.
    ///
    /// # Errors
    /// Returns `Unsupported` for policy facilities unavailable on a bare provider, or
    /// `InvalidArgument` if the timeout cannot be represented in milliseconds.
    pub fn prepare_provider(&mut self, defaults: PoolDefaults) -> Result<RowLimit, DbError> {
        self.validate_parameters()?;
        if !self.policy_applied {
            reject_unhandled_pool_options(self)?;
        }
        let limit = self.resolved_limit(defaults);
        self.limit = LimitSetting::Set(limit);
        resolve_provider_timeout(self, defaults.timeout)?;
        Ok(limit)
    }

    /// Reject a fetch-only limit before dispatching a non-fetch statement.
    ///
    /// Inherited pool limits do not apply to execute operations.
    ///
    /// # Errors
    /// Returns `InvalidArgument` when a per-operation fetch limit was supplied.
    pub fn validate_execute(&self) -> Result<(), DbError> {
        self.validate_parameters()?;
        if matches!(self.limit, LimitSetting::Set(_)) {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        Ok(())
    }

    /// Validate and resolve options for a provider's execute operation.
    ///
    /// # Errors
    /// Returns an error for an explicit fetch limit or unsupported provider settings.
    pub fn prepare_execute_provider(&mut self, defaults: PoolDefaults) -> Result<(), DbError> {
        self.validate_execute()?;
        self.prepare_provider(defaults)?;
        Ok(())
    }

    /// Reject settings that cannot apply to an unparameterized trusted script.
    ///
    /// # Errors
    /// Returns `InvalidArgument` if parameters or a fetch limit were supplied.
    pub fn validate_script(&self) -> Result<(), DbError> {
        self.validate_parameters()?;
        if !self.parameters.is_empty()
            || !self.named_parameters.is_empty()
            || self.parameter_mode != ParameterMode::Native
            || !matches!(self.limit, LimitSetting::Inherit)
        {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        Ok(())
    }

    /// Resolve a trusted script's provider settings after rejecting inapplicable options.
    ///
    /// # Errors
    /// Returns an error for inapplicable or unsupported settings.
    pub fn prepare_script_provider(&mut self, defaults: PoolDefaults) -> Result<(), DbError> {
        self.validate_script()?;
        self.prepare_provider(defaults)?;
        Ok(())
    }
}

// The low-level provider boundary currently accepts millisecond timeouts. Round up so
// a positive sub-millisecond timeout never accidentally becomes an immediate timeout.
fn resolve_provider_timeout(
    options: &mut QueryOptions,
    default: Option<Duration>,
) -> Result<(), DbError> {
    options.validate_parameters()?;
    let timeout = match options.timeout {
        TimeoutSetting::Inherit => default,
        TimeoutSetting::Disabled => None,
        TimeoutSetting::Set(timeout) => Some(timeout),
    };
    options.timeout = timeout.map_or(TimeoutSetting::Disabled, TimeoutSetting::Set);
    options.execute.timeout_ms = timeout
        .map(|value| {
            u64::try_from(
                value
                    .as_millis()
                    .saturating_add(u128::from(value.subsec_nanos() % 1_000_000 != 0)),
            )
            .map_err(|_| DbError::new(ErrorKind::InvalidArgument))
        })
        .transpose()?;
    Ok(())
}

// A bare pool has no observer or retry runtime. Reject requests requiring those
// facilities rather than silently dropping them at the provider boundary.
/// Rejects pool policy options that an unwrapped provider cannot honor.
///
/// This hidden helper is shared with provider crates implementing specialized pool operations.
///
/// # Errors
/// Returns `Unsupported` when telemetry, SQL capture, a hook, or retry policy is requested.
#[doc(hidden)]
pub fn reject_unhandled_pool_options(options: &QueryOptions) -> Result<(), DbError> {
    options.validate_parameters()?;
    if options.telemetry == QuerySetting::On
        || options.sql_capture == QuerySetting::On
        || options.sql_hook.is_some()
        || matches!(
            options.retry,
            RetrySetting::Use(RetryPolicy::Enabled { .. })
        )
        || options.retry_runtime.is_some()
    {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    Ok(())
}

fn reject_session_retry(options: &QueryOptions) -> Result<(), DbError> {
    if !options.policy_applied
        && (matches!(
            options.retry,
            RetrySetting::Use(RetryPolicy::Enabled { .. })
        ) || options.retry_runtime.is_some())
    {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    Ok(())
}

/// Hard maximums for detached fetch results.
///
/// `rows` and `bytes` are aggregate across every result set. `max_sets` also counts empty
/// sets, so a provider cannot return an unbounded number of empty boundaries.
/// Sets hard row, byte, set, and column bounds for fetched batches.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RowLimit {
    rows: usize,
    bytes: usize,
    max_sets: usize,
    max_columns: usize,
}
impl RowLimit {
    /// Intersects every bound without widening either budget.
    #[must_use]
    pub const fn intersect(self, other: Self) -> Self {
        Self {
            rows: if self.rows < other.rows {
                self.rows
            } else {
                other.rows
            },
            bytes: if self.bytes < other.bytes {
                self.bytes
            } else {
                other.bytes
            },
            max_sets: if self.max_sets < other.max_sets {
                self.max_sets
            } else {
                other.max_sets
            },
            max_columns: if self.max_columns < other.max_columns {
                self.max_columns
            } else {
                other.max_columns
            },
        }
    }
    /// Default row limit: 1,000 rows, 1 MiB, 1 result set, 16,384 columns per row.
    pub const DEFAULT: Self = Self {
        rows: 1_000,
        bytes: 1_048_576,
        max_sets: 1,
        max_columns: 16_384,
    };

    /// Cardinality probe: allows 2 rows to detect duplicates, 1 MiB, 1 set, 16,384 columns per row.
    pub const ONE: Self = Self {
        rows: 2,
        bytes: 1_048_576,
        max_sets: 1,
        max_columns: 16_384,
    };

    /// Infallible const constructor from non-zero bounds.
    #[must_use]
    pub const fn from_non_zero(
        rows: NonZeroUsize,
        bytes: NonZeroUsize,
        max_sets: NonZeroUsize,
    ) -> Self {
        Self {
            rows: rows.get(),
            bytes: bytes.get(),
            max_sets: max_sets.get(),
            max_columns: Self::DEFAULT.max_columns,
        }
    }

    /// Creates a single-result-set limit with `rows` max rows and default byte/column bounds.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if `rows` is zero.
    pub fn limit_rows(rows: usize) -> Result<Self, DbError> {
        Self::DEFAULT.with_rows(rows)
    }

    /// Creates a single-result-set limit with non-zero hard row and byte bounds.
    ///
    /// Use [`RowLimit::with_max_sets`] when the statement may return multiple sets.
    ///
    /// # Errors
    /// Returns `InvalidArgument` if either bound is zero.
    pub fn new(rows: usize, bytes: usize) -> Result<Self, DbError> {
        Self::with_max_sets(rows, bytes, 1)
    }
    /// Creates a limit with non-zero row, byte, and aggregate result-set bounds.
    ///
    /// The set bound counts empty sets. Providers must fail, never truncate, when any bound is
    /// exceeded.
    ///
    /// # Errors
    /// Returns `InvalidArgument` with a static reason if any bound is zero.
    pub fn with_max_sets(rows: usize, bytes: usize, max_sets: usize) -> Result<Self, DbError> {
        if rows == 0 {
            return Err(DbError::invalid(InvalidArgumentReason::ZeroFetchRowLimit));
        }
        if bytes == 0 {
            return Err(DbError::invalid(InvalidArgumentReason::ZeroByteLimit));
        }
        if max_sets == 0 {
            return Err(DbError::invalid(InvalidArgumentReason::ZeroSetLimit));
        }
        Ok(Self {
            rows,
            bytes,
            max_sets,
            max_columns: Self::DEFAULT.max_columns,
        })
    }

    /// Replaces the maximum row bound, preserving byte, set, and column bounds.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if `rows` is zero.
    pub fn with_rows(mut self, rows: usize) -> Result<Self, DbError> {
        if rows == 0 {
            return Err(DbError::invalid(InvalidArgumentReason::ZeroFetchRowLimit));
        }
        self.rows = rows;
        Ok(self)
    }

    /// Replaces the maximum aggregate byte bound.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if `bytes` is zero.
    pub fn with_bytes(mut self, bytes: usize) -> Result<Self, DbError> {
        if bytes == 0 {
            return Err(DbError::invalid(InvalidArgumentReason::ZeroByteLimit));
        }
        self.bytes = bytes;
        Ok(self)
    }

    /// Replaces the maximum number of columns permitted per row.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if `max_columns` is zero.
    pub fn with_max_columns(mut self, max_columns: usize) -> Result<Self, DbError> {
        if max_columns == 0 {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        self.max_columns = max_columns;
        Ok(self)
    }

    /// Returns the maximum number of rows across all sets.
    #[must_use]
    pub const fn rows(self) -> usize {
        self.rows
    }
    /// Returns the aggregate byte ceiling across all sets.
    #[must_use]
    pub const fn bytes(self) -> usize {
        self.bytes
    }
    /// Returns the maximum number of result sets, including empty sets.
    #[must_use]
    pub const fn max_sets(self) -> usize {
        self.max_sets
    }
    /// Returns the maximum number of columns permitted per row.
    #[must_use]
    pub const fn max_columns(self) -> usize {
        self.max_columns
    }
}

impl Default for RowLimit {
    /// A bounded default: 1,000 rows, 1 MiB, one result set, 16,384 columns per row.
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Tri-state timeout override. `Inherit` uses the pool default; `Disabled` explicitly requests
/// no timeout; `Set` replaces the pool default for this operation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TimeoutSetting {
    /// Use the pool default.
    #[default]
    Inherit,
    /// Explicitly request no timeout. Use only when the caller owns a separate cancellation path.
    Disabled,
    /// Replace the pool default with this timeout.
    Set(Duration),
}

/// Bounded fetch limit override. There is deliberately no unbounded variant.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LimitSetting {
    /// Use the pool default.
    #[default]
    Inherit,
    /// Replace the pool default for this operation.
    Set(RowLimit),
}

/// Defaults supplied by a pool for operations that inherit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct PoolDefaults {
    /// Default statement timeout. `None` means the pool chose no timeout.
    pub timeout: Option<Duration>,
    /// Default bounded fetch limit.
    pub limit: RowLimit,
    /// Whether telemetry is enabled by default.
    pub telemetry_enabled: bool,
    /// Whether exact SQL capture is enabled by default.
    pub sql_capture_enabled: bool,
    /// Default retry policy.
    pub retry: RetryPolicy,
}

impl PoolDefaults {
    /// Creates a value with the documented defaults.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets `timeout`; all other fields retain their current values.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }
    /// Sets `limit`; all other fields retain their current values.
    #[must_use]
    pub fn with_limit(mut self, limit: RowLimit) -> Self {
        self.limit = limit;
        self
    }
    /// Sets `telemetry_enabled`; all other fields retain their current values.
    #[must_use]
    pub fn with_telemetry_enabled(mut self, telemetry_enabled: bool) -> Self {
        self.telemetry_enabled = telemetry_enabled;
        self
    }
    /// Sets `sql_capture_enabled`; all other fields retain their current values.
    #[must_use]
    pub fn with_sql_capture_enabled(mut self, sql_capture_enabled: bool) -> Self {
        self.sql_capture_enabled = sql_capture_enabled;
        self
    }
    /// Sets `retry`; all other fields retain their current values.
    #[must_use]
    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }
}

impl Default for PoolDefaults {
    fn default() -> Self {
        Self {
            // A portable statement deadline cannot be promised by every provider. A provider
            // may choose an enforceable deadline; unsupported explicit deadlines must fail.
            timeout: None,
            limit: RowLimit::default(),
            telemetry_enabled: false,
            sql_capture_enabled: false,
            retry: RetryPolicy::Disabled,
        }
    }
}

/// Stable, sanitized error category. No driver message or query data is retained.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// Invalid argument, including a zero bound or invalid parameter value.
    InvalidArgument,
    /// Constraint violation.
    Constraint,
    /// Database is busy/locked.
    Busy,
    /// Deadline elapsed.
    Timeout,
    /// Operation was cancelled by provider.
    Cancelled,
    /// Requested capability is unavailable.
    Unsupported,
    /// Service, database, replica, or resource pool is temporarily unavailable, resuming,
    /// failing over, or throttled prior to committing work.
    Unavailable,
    /// Authentication, authorization, or server firewall rejection.
    Authentication,
    /// Definitive non-transient server execution error (such as a raised server exception) not
    /// classified as an invalid argument or constraint violation.
    Server,
    /// A blocking adapter was called from the worker thread that would have to service it.
    ///
    /// The adapter refuses to wait on itself; a caller on its own worker thread must not block.
    /// This category is never reported by a native asynchronous or synchronous provider.
    Reentrant,
    /// Parameter or result conversion/shape error.
    Decode,
    /// Connection or transport failure.
    Connection,
    /// A dispatched standalone write did not produce an authoritative result.
    WriteOutcomeUnknown,
    /// Commit was dispatched but its result is unknown.
    CommitOutcomeUnknown,
    /// Requested column or ordinal is absent.
    Missing,
    /// A cardinality-one convenience found no row.
    NoRows,
    /// A cardinality-one convenience found more than one row in the first result set.
    TooManyRows,
    /// Name identifies more than one column.
    Ambiguous,
    /// A SQL null was requested as a non-null value.
    Null,
    /// Exact numeric conversion exceeds the destination range.
    Overflow,
    /// Supplied value has an incompatible type.
    WrongType,
}

/// Sanitized five-character SQLSTATE code (for example, `"40001"` or `"57P01"`).
#[derive(Clone, Copy, Eq, PartialEq, Hash)]
pub struct SqlState([u8; 5]);

impl SqlState {
    /// Parses a five-byte ASCII alphanumeric SQLSTATE code.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 5]) -> Option<Self> {
        let mut i = 0;
        while i < 5 {
            if !bytes[i].is_ascii_alphanumeric() {
                return None;
            }
            i += 1;
        }
        Some(Self(bytes))
    }

    /// Parses a five-character ASCII alphanumeric SQLSTATE string.
    #[must_use]
    pub const fn from_ascii(value: &str) -> Option<Self> {
        let bytes = value.as_bytes();
        if bytes.len() != 5 {
            return None;
        }
        Self::from_bytes([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4]])
    }

    /// Returns the five-character SQLSTATE string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.0).unwrap_or("")
    }

    /// Returns the two-character SQLSTATE class prefix (for example, `"08"` or `"23"`).
    #[must_use]
    pub fn class(&self) -> &str {
        std::str::from_utf8(&self.0[..2]).unwrap_or("")
    }

    /// Returns the raw five-byte ASCII representation.
    #[must_use]
    pub const fn bytes(self) -> [u8; 5] {
        self.0
    }
}

impl fmt::Display for SqlState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for SqlState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SqlState({:?})", self.as_str())
    }
}

impl core::str::FromStr for SqlState {
    type Err = DbError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_ascii(s).ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))
    }
}

/// Sanitized short ASCII symbolic driver error code (up to 24 characters).
#[derive(Clone, Copy, Eq, PartialEq, Hash)]
pub struct DriverTextCode {
    bytes: [u8; 24],
    len: u8,
}

impl DriverTextCode {
    /// Parses a non-empty ASCII symbolic code (`A-Z`, `a-z`, `0-9`, `_`, `-`, `.`) up to 24 bytes.
    #[must_use]
    pub const fn from_ascii(value: &str) -> Option<Self> {
        let src = value.as_bytes();
        if src.is_empty() || src.len() > 24 {
            return None;
        }
        let mut bytes = [0u8; 24];
        let mut i = 0;
        while i < src.len() {
            let b = src[i];
            if !(b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')) {
                return None;
            }
            bytes[i] = b;
            i += 1;
        }
        #[allow(clippy::cast_possible_truncation)]
        let len = src.len() as u8;
        Some(Self { bytes, len })
    }

    /// Returns the sanitized symbolic code string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..usize::from(self.len)]).unwrap_or("")
    }
}

impl fmt::Display for DriverTextCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for DriverTextCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DriverTextCode({:?})", self.as_str())
    }
}

/// Sanitized driver-specific error code (numeric or short ASCII identifier) with no free-form text.
#[derive(Clone, Copy, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum DriverCode {
    /// Numeric database error code (for example, `40613` on Azure SQL or `1205` deadlock).
    Numeric(i64),
    /// Short sanitized ASCII symbolic code (for example, `"WAL_CONFLICT"` or `"SQLITE_BUSY"`).
    Text(DriverTextCode),
}

impl DriverCode {
    /// Constructs a numeric driver error code.
    #[must_use]
    pub const fn numeric(code: i64) -> Self {
        Self::Numeric(code)
    }

    /// Parses a sanitized symbolic ASCII driver code (`<= 24` bytes of `[A-Za-z0-9_.-]`).
    #[must_use]
    pub const fn from_ascii(code: &str) -> Option<Self> {
        match DriverTextCode::from_ascii(code) {
            Some(text) => Some(Self::Text(text)),
            None => None,
        }
    }

    /// Returns the numeric code if this is [`DriverCode::Numeric`].
    #[must_use]
    pub const fn as_i64(self) -> Option<i64> {
        match self {
            Self::Numeric(code) => Some(code),
            Self::Text(_) => None,
        }
    }

    /// Returns the symbolic ASCII code if this is [`DriverCode::Text`].
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Numeric(_) => None,
            Self::Text(text) => Some(text.as_str()),
        }
    }

    /// Reports whether this code is [`DriverCode::Numeric`] equal to `expected`.
    #[must_use]
    pub const fn matches_i64(self, expected: i64) -> bool {
        matches!(self, Self::Numeric(code) if code == expected)
    }

    /// Reports whether this code is [`DriverCode::Text`] equal to `expected`.
    ///
    /// Numeric codes return `false`; match those with [`Self::as_i64`] or [`Self::matches_i64`].
    #[must_use]
    pub fn matches_str(&self, expected: &str) -> bool {
        match self {
            Self::Numeric(_) => false,
            Self::Text(text) => text.as_str() == expected,
        }
    }
}

impl fmt::Display for DriverCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Numeric(code) => write!(f, "{code}"),
            Self::Text(text) => f.write_str(text.as_str()),
        }
    }
}

impl fmt::Debug for DriverCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Numeric(code) => write!(f, "DriverCode::Numeric({code})"),
            Self::Text(text) => write!(f, "DriverCode::Text({:?})", text.as_str()),
        }
    }
}

/// Sanitized database error with a stable category, optional safe driver metadata, and no message payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DbError {
    kind: ErrorKind,
    reason: Option<InvalidArgumentReason>,
    constraint: Option<ConstraintKind>,
    driver: Option<&'static str>,
    code: Option<DriverCode>,
    sqlstate: Option<SqlState>,
}
/// Static, safe explanation for [`ErrorKind::Constraint`] failures without driver text.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ConstraintKind {
    /// Uniqueness or primary-key violation (`UNIQUE` / `PRIMARY KEY`).
    Unique,
    /// Referential integrity violation (`FOREIGN KEY`).
    ForeignKey,
    /// Non-nullability violation (`NOT NULL`).
    NotNull,
    /// Check constraint violation (`CHECK`).
    Check,
}
/// Static, safe explanation for invalid caller-supplied arguments.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum InvalidArgumentReason {
    /// Parameter's value variant did not match its declared type.
    ParameterTypeMismatch,
    /// Floating-point value was NaN or infinite.
    NonFiniteFloat,
    /// Fetch row limit was zero.
    ZeroFetchRowLimit,
    /// Fetch byte limit was zero.
    ZeroByteLimit,
    /// Fetch result-set limit was zero.
    ZeroSetLimit,
    /// Query identifier was empty, too long, or contained control/NUL bytes.
    InvalidIdentifier,
    /// SQL function name violated ASCII segment rules.
    InvalidFunctionName,
    /// `INSERT` column count and `VALUES` row arity disagreed.
    InsertArityMismatch,
    /// `UPDATE` or `DELETE` lacked both a `WHERE` clause and explicit `.unfiltered()`.
    MissingWhereClause,
    /// Bound parameter count exceeded the target dialect's limit.
    TooManyParameters,
    /// Raw SQL fragment `?` placeholder count disagreed with supplied parameters.
    RawPlaceholderMismatch,
    /// Query AST recursion exceeded the safe render depth budget.
    ExpressionTooDeep,
    /// `SELECT` or `RETURNING` projection list was empty.
    EmptyProjection,
    /// Interpolated SQL list parameter (`{...list}`) was empty.
    EmptyListParameter,
    /// Timeout could not be represented as a monotonic-clock deadline.
    DeadlineOutOfRange,
}
impl DbError {
    /// Creates an error containing only its stable category.
    #[must_use]
    pub const fn new(kind: ErrorKind) -> Self {
        Self {
            kind,
            reason: None,
            constraint: None,
            driver: None,
            code: None,
            sqlstate: None,
        }
    }
    /// Creates an invalid-argument error with a static, non-sensitive reason.
    #[must_use]
    pub const fn invalid(reason: InvalidArgumentReason) -> Self {
        Self {
            kind: ErrorKind::InvalidArgument,
            reason: Some(reason),
            constraint: None,
            driver: None,
            code: None,
            sqlstate: None,
        }
    }
    /// Creates a [`ErrorKind::Constraint`] error classified with a safe static [`ConstraintKind`].
    #[must_use]
    pub const fn constraint(constraint: ConstraintKind) -> Self {
        Self {
            kind: ErrorKind::Constraint,
            reason: None,
            constraint: Some(constraint),
            driver: None,
            code: None,
            sqlstate: None,
        }
    }
    /// Replaces the error category while preserving driver identifier, numeric/symbolic code, and SQLSTATE.
    ///
    /// Clears `reason` when changing away from [`ErrorKind::InvalidArgument`] and clears
    /// `constraint_kind` when changing away from [`ErrorKind::Constraint`].
    #[must_use]
    pub const fn with_kind(mut self, kind: ErrorKind) -> Self {
        self.kind = kind;
        if !matches!(kind, ErrorKind::InvalidArgument) {
            self.reason = None;
        }
        if !matches!(kind, ErrorKind::Constraint) {
            self.constraint = None;
        }
        self
    }
    /// Attaches a canonical lowercase driver identifier string (for example, `"mssql"` or `"postgres"`).
    #[must_use]
    pub const fn with_driver(mut self, driver: &'static str) -> Self {
        self.driver = if driver.is_empty() {
            None
        } else {
            Some(driver)
        };
        self
    }
    /// Attaches a driver identifier matching [`Dialect::as_str`].
    #[must_use]
    pub const fn with_dialect(self, dialect: Dialect) -> Self {
        self.with_driver(dialect.as_str())
    }
    /// Attaches a sanitized driver code.
    #[must_use]
    pub const fn with_code(mut self, code: DriverCode) -> Self {
        self.code = Some(code);
        self
    }
    /// Attaches a numeric driver code.
    #[must_use]
    pub const fn with_numeric_code(self, code: i64) -> Self {
        self.with_code(DriverCode::numeric(code))
    }
    /// Attaches a sanitized five-character SQLSTATE code.
    #[must_use]
    pub const fn with_sqlstate(mut self, sqlstate: SqlState) -> Self {
        self.sqlstate = Some(sqlstate);
        self
    }
    /// Returns the safe static invalid-argument reason, if present.
    #[must_use]
    pub const fn reason(self) -> Option<InvalidArgumentReason> {
        self.reason
    }
    /// Returns the safe static constraint classification, if present.
    #[must_use]
    pub const fn constraint_kind(self) -> Option<ConstraintKind> {
        self.constraint
    }
    /// Returns the stable error category.
    #[must_use]
    pub const fn kind(self) -> ErrorKind {
        self.kind
    }
    /// Returns the driver kind string if recorded (for example, `"mssql"`, `"postgres"`, `"sqlite"`).
    #[must_use]
    pub const fn driver(self) -> Option<&'static str> {
        self.driver
    }
    /// Returns the sanitized driver error code if recorded.
    #[must_use]
    pub const fn driver_code(self) -> Option<DriverCode> {
        self.code
    }
    /// Returns the numeric driver code if recorded as [`DriverCode::Numeric`].
    #[must_use]
    pub const fn numeric_code(self) -> Option<i64> {
        match self.code {
            Some(code) => code.as_i64(),
            None => None,
        }
    }
    /// Returns the five-character SQLSTATE code if recorded.
    #[must_use]
    pub const fn sqlstate(self) -> Option<SqlState> {
        self.sqlstate
    }
    /// Reports whether the error leaves write or commit outcome indeterminate.
    #[must_use]
    pub const fn is_outcome_unknown(self) -> bool {
        matches!(
            self.kind,
            ErrorKind::WriteOutcomeUnknown | ErrorKind::CommitOutcomeUnknown
        )
    }
    /// Reports whether the generic error category suggests a transient or contention failure.
    #[must_use]
    pub const fn is_transient_hint(self) -> bool {
        matches!(
            self.kind,
            ErrorKind::Busy | ErrorKind::Unavailable | ErrorKind::Connection
        )
    }
}
impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.reason, self.constraint) {
            (Some(reason), _) => write!(f, "invalid database argument ({reason:?}")?,
            (_, Some(constraint)) => {
                write!(f, "database constraint failed ({constraint:?}")?;
            }
            (None, None) => write!(f, "database operation failed ({:?}", self.kind)?,
        }
        if let Some(driver) = self.driver {
            write!(f, ", driver={driver}")?;
        }
        if let Some(code) = self.code {
            write!(f, ", code={code}")?;
        }
        if let Some(sqlstate) = self.sqlstate {
            write!(f, ", sqlstate={sqlstate}")?;
        }
        f.write_str(")")
    }
}
impl Error for DbError {}

/// A detached row of owned values in ordinal order with provider-supplied names.
#[derive(Clone, PartialEq)]
pub struct Row {
    names: Arc<[Arc<str>]>,
    values: Vec<Value>,
}
impl fmt::Debug for Row {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Row")
            .field("column_count", &self.values.len())
            .finish_non_exhaustive()
    }
}

/// Column selector for [`Row::at`] (`&str` name lookup or `usize` ordinal lookup).
pub trait ColumnIndex {
    /// Reads a typed cell from `row`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Missing`], [`ErrorKind::Ambiguous`], [`ErrorKind::Null`],
    /// [`ErrorKind::WrongType`], or [`ErrorKind::Overflow`].
    fn read_cell<T: FromValue>(&self, row: &Row) -> Result<T, DbError>;
}

impl ColumnIndex for usize {
    fn read_cell<T: FromValue>(&self, row: &Row) -> Result<T, DbError> {
        row.read_at(*self)
    }
}

impl ColumnIndex for &str {
    fn read_cell<T: FromValue>(&self, row: &Row) -> Result<T, DbError> {
        row.read(self)
    }
}

impl ColumnIndex for str {
    fn read_cell<T: FromValue>(&self, row: &Row) -> Result<T, DbError> {
        row.read(self)
    }
}

/// Typed row-level decoder implemented for tuples `(T0,)`..`(T0, ..., T7)` and custom models.
pub trait FromRow: Sized {
    /// Decodes a full row into `Self`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Decode`], [`ErrorKind::Missing`], [`ErrorKind::Null`],
    /// [`ErrorKind::WrongType`], or [`ErrorKind::Overflow`].
    fn from_row(row: &Row) -> Result<Self, DbError>;

    /// Decodes a batch of rows into `Vec<Self>`.
    ///
    /// Derived named-struct implementations cache column ordinals across rows sharing a schema.
    ///
    /// # Errors
    /// Returns the first [`FromRow`] decode error encountered.
    fn from_rows(rows: &[Row]) -> Result<Vec<Self>, DbError> {
        rows.iter().map(Self::from_row).collect()
    }
}

macro_rules! impl_from_row_tuple {
    ($(($idx:tt, $ty:ident)),+ $(,)?) => {
        impl<$($ty: FromValue),+> FromRow for ($($ty,)+) {
            fn from_row(row: &Row) -> Result<Self, DbError> {
                Ok(($(row.read_at::<$ty>($idx)?,)+))
            }
        }
    };
}

impl_from_row_tuple!((0, T0));
impl_from_row_tuple!((0, T0), (1, T1));
impl_from_row_tuple!((0, T0), (1, T1), (2, T2));
impl_from_row_tuple!((0, T0), (1, T1), (2, T2), (3, T3));
impl_from_row_tuple!((0, T0), (1, T1), (2, T2), (3, T3), (4, T4));
impl_from_row_tuple!((0, T0), (1, T1), (2, T2), (3, T3), (4, T4), (5, T5));
impl_from_row_tuple!(
    (0, T0),
    (1, T1),
    (2, T2),
    (3, T3),
    (4, T4),
    (5, T5),
    (6, T6)
);
impl_from_row_tuple!(
    (0, T0),
    (1, T1),
    (2, T2),
    (3, T3),
    (4, T4),
    (5, T5),
    (6, T6),
    (7, T7)
);

impl Row {
    /// Creates a row from owned name/value pairs; duplicate names remain representable but name lookup is ambiguous.
    ///
    /// # Errors
    /// Returns `InvalidArgument` with a static reason if a cell contains a non-finite float.
    pub fn new(columns: Vec<(String, Value)>) -> Result<Self, DbError> {
        let mut names = Vec::with_capacity(columns.len());
        let mut values = Vec::with_capacity(columns.len());
        for (name, value) in columns {
            value.validate()?;
            names.push(Arc::<str>::from(name));
            values.push(value);
        }
        Ok(Self {
            names: Arc::from(names),
            values,
        })
    }

    /// Creates a row sharing column names across rows in a result set without reallocating strings.
    ///
    /// # Errors
    /// Returns `InvalidArgument` if `names.len() != values.len()` or any value is a non-finite float.
    pub fn from_shared(names: Arc<[Arc<str>]>, values: Vec<Value>) -> Result<Self, DbError> {
        if names.len() != values.len() {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        for value in &values {
            value.validate()?;
        }
        Ok(Self { names, values })
    }

    /// Returns the number of columns.
    #[must_use]
    pub fn len(&self) -> usize {
        self.values.len()
    }
    /// Returns whether the row has no columns.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
    /// Returns all `(name, value)` cells in ordinal order.
    pub fn columns(&self) -> impl ExactSizeIterator<Item = (&str, &Value)> {
        self.names
            .iter()
            .zip(&self.values)
            .map(|(name, value)| (name.as_ref(), value))
    }
    /// Returns the shared column name slice in ordinal order.
    #[must_use]
    pub fn column_names(&self) -> &[Arc<str>] {
        &self.names
    }
    /// Returns the owned values slice in ordinal order.
    #[must_use]
    pub fn values(&self) -> &[Value] {
        &self.values
    }
    /// Returns the column name at zero-based `ordinal`, or `None` if out of bounds.
    #[must_use]
    pub fn column_name(&self, ordinal: usize) -> Option<&str> {
        self.names.get(ordinal).map(AsRef::as_ref)
    }

    /// Reads a typed cell by column name or zero-based ordinal.
    ///
    /// # Errors
    /// Returns `Missing`, `Ambiguous`, `Null`, `WrongType`, or `Overflow`.
    pub fn at<T: FromValue>(&self, index: &(impl ColumnIndex + ?Sized)) -> Result<T, DbError> {
        index.read_cell(self)
    }

    /// Decodes the entire row via [`FromRow`] (for example `(i64, String)` tuples).
    ///
    /// # Errors
    /// Returns [`ErrorKind::Missing`], [`ErrorKind::Null`], [`ErrorKind::WrongType`], or
    /// [`ErrorKind::Overflow`].
    pub fn decode<T: FromRow>(&self) -> Result<T, DbError> {
        T::from_row(self)
    }

    /// Decodes every row in `rows` into `Vec<T>` via [`FromRow::from_rows`].
    ///
    /// # Errors
    /// Returns the first [`FromRow`] decode error encountered.
    pub fn decode_all<T: FromRow>(rows: &[Self]) -> Result<Vec<T>, DbError> {
        T::from_rows(rows)
    }

    /// Compatibility alias for [`Self::read_at`].
    ///
    /// # Errors
    /// Returns `Missing`, `Null`, `WrongType`, or `Overflow` as appropriate.
    pub fn get_ordinal<T: FromValue>(&self, ordinal: usize) -> Result<T, DbError> {
        self.read_at(ordinal)
    }
    /// Compatibility alias for [`Self::read`].
    ///
    /// # Errors
    /// Returns `Missing`, `Ambiguous`, `Null`, `WrongType`, or `Overflow` as appropriate.
    pub fn get<T: FromValue>(&self, name: &str) -> Result<T, DbError> {
        self.read(name)
    }
    /// Reads a cell by exact name; missing and duplicate names are decode errors.
    ///
    /// # Errors
    /// Returns `Missing`, `Ambiguous`, `Null`, `WrongType`, or `Overflow` as appropriate.
    pub fn read<T: FromValue>(&self, name: &str) -> Result<T, DbError> {
        T::from_value(self.value_ref(name)?)
    }
    /// Reads a cell by zero-based ordinal with exact typing and no implicit coercions.
    ///
    /// # Errors
    /// Returns `Missing`, `Null`, `WrongType`, or `Overflow` as appropriate.
    pub fn read_at<T: FromValue>(&self, ordinal: usize) -> Result<T, DbError> {
        T::from_value(self.value_ref_at(ordinal)?)
    }
    /// Returns a cloned cell by zero-based ordinal, without typed conversion.
    ///
    /// # Errors
    /// Returns `Missing` when the ordinal is absent.
    pub fn value_at(&self, ordinal: usize) -> Result<Value, DbError> {
        self.values
            .get(ordinal)
            .cloned()
            .ok_or_else(|| DbError::new(ErrorKind::Missing))
    }
    /// Returns a borrowed cell by zero-based ordinal, without cloning.
    ///
    /// # Errors
    /// Returns `Missing` when the ordinal is absent.
    pub fn value_ref_at(&self, ordinal: usize) -> Result<&Value, DbError> {
        self.values
            .get(ordinal)
            .ok_or_else(|| DbError::new(ErrorKind::Missing))
    }
    /// Returns an opaque identifier for this row's column-name schema allocation.
    ///
    /// Rows produced from the same result set via [`Row::from_shared`] share the same `schema_id`
    /// while live in memory, enabling schema-cached column ordinal resolution across a slice.
    #[must_use]
    pub fn schema_id(&self) -> usize {
        Arc::as_ptr(&self.names).cast::<()>().addr()
    }
    /// Resolves a unique zero-based column ordinal by exact name, rejecting missing or duplicates.
    ///
    /// # Errors
    /// Returns `Missing` or `Ambiguous`.
    pub fn resolve_ordinal(&self, name: &str) -> Result<usize, DbError> {
        let mut found = self
            .names
            .iter()
            .enumerate()
            .filter(|(_, column)| column.as_ref() == name);
        let (ordinal, _) = found
            .next()
            .ok_or_else(|| DbError::new(ErrorKind::Missing))?;
        if found.next().is_some() {
            return Err(DbError::new(ErrorKind::Ambiguous));
        }
        Ok(ordinal)
    }
    /// Returns a borrowed cell by exact name, rejecting missing or duplicate names.
    ///
    /// # Errors
    /// Returns `Missing` or `Ambiguous`.
    pub fn value_ref(&self, name: &str) -> Result<&Value, DbError> {
        let ordinal = self.resolve_ordinal(name)?;
        self.value_ref_at(ordinal)
    }
    /// Returns the row's portable byte cost: column-name UTF-8 bytes plus value payload bytes.
    ///
    /// Payload accounting is `Null = 0`, `Bool = 1`, `I64`/`F64 = 8`, and text/bytes length.
    /// Providers and buffering use the same rule so a limit means the same thing at every layer.
    ///
    /// # Errors
    /// Returns `Overflow` if the aggregate cannot be represented in `usize`.
    pub fn encoded_bytes(&self) -> Result<usize, DbError> {
        self.names
            .iter()
            .zip(&self.values)
            .try_fold(0usize, |total, (name, value)| {
                let payload = match value {
                    Value::Null(_) => 0,
                    Value::Bool(_) => 1,
                    Value::Date(_) => 4,
                    Value::I64(_) | Value::F64(_) | Value::Timestamp(_) | Value::TimestampTz(_) => {
                        8
                    }
                    Value::Uuid(_) => 16,
                    Value::Text(value) | Value::Decimal(value) | Value::Json(value) => value.len(),
                    Value::Bytes(value) => value.len(),
                };
                total
                    .checked_add(name.len())
                    .and_then(|total| total.checked_add(payload))
                    .ok_or_else(|| DbError::new(ErrorKind::Overflow))
            })
    }

    /// Estimates actual inline and heap bytes owned by this row (saturating at `usize::MAX`).
    #[must_use]
    pub fn estimated_heap_bytes(&self) -> usize {
        let inline = size_of::<Self>()
            .saturating_add(self.values.capacity().saturating_mul(size_of::<Value>()));
        let dynamic: usize = self
            .names
            .iter()
            .zip(&self.values)
            .map(|(name, value)| {
                let buf = match value {
                    Value::Text(s) | Value::Decimal(s) | Value::Json(s) => s.capacity(),
                    Value::Bytes(b) => b.capacity(),
                    Value::Null(_)
                    | Value::Bool(_)
                    | Value::I64(_)
                    | Value::F64(_)
                    | Value::Uuid(_)
                    | Value::Date(_)
                    | Value::Timestamp(_)
                    | Value::TimestampTz(_) => 0,
                };
                size_of::<Arc<str>>()
                    .saturating_add(name.len())
                    .saturating_add(buf)
            })
            .fold(0usize, usize::saturating_add);
        inline.saturating_add(dynamic)
    }

    /// Reads a non-null value by exact name.
    ///
    /// # Errors
    /// Returns `Missing`, `Ambiguous`, `Null`, `WrongType`, or `Overflow`.
    pub fn require<T: FromValue>(&self, name: &str) -> Result<T, DbError> {
        let value = self.value_ref(name)?;
        if let Value::Null(actual_type) = value {
            return Err(DbError::new(
                if *actual_type == T::DB_TYPE || *actual_type == DbType::Untyped {
                    ErrorKind::Null
                } else {
                    ErrorKind::WrongType
                },
            ));
        }
        T::from_value(value)
    }
    /// Reads a non-null value by ordinal.
    ///
    /// # Errors
    /// Returns `Missing`, `Null`, `WrongType`, or `Overflow`.
    pub fn require_ordinal<T: FromValue>(&self, ordinal: usize) -> Result<T, DbError> {
        let value = self
            .values
            .get(ordinal)
            .ok_or_else(|| DbError::new(ErrorKind::Missing))?;
        if let Value::Null(actual_type) = value {
            return Err(DbError::new(
                if *actual_type == T::DB_TYPE || *actual_type == DbType::Untyped {
                    ErrorKind::Null
                } else {
                    ErrorKind::WrongType
                },
            ));
        }
        T::from_value(value)
    }
}
/// Exact typed conversion from a row value; `Option<T>` represents a matching typed or untyped SQL null.
pub trait FromValue: Sized {
    /// SQL type accepted by this decoder.
    const DB_TYPE: DbType;
    /// Converts without lossy coercion.
    ///
    /// # Errors
    /// For non-nullable targets, returns `Null` for a matching typed or untyped SQL null,
    /// `WrongType` for incompatible types/null types, or `Overflow`.
    fn from_value(value: &Value) -> Result<Self, DbError>;
}
macro_rules! exact_from {
    ($ty:ty, $variant:ident, $db:ident) => {
        impl FromValue for $ty {
            const DB_TYPE: DbType = DbType::$db;
            fn from_value(value: &Value) -> Result<Self, DbError> {
                match value {
                    Value::Null(DbType::$db | DbType::Untyped) => {
                        Err(DbError::new(ErrorKind::Null))
                    }
                    Value::Null(_) => Err(DbError::new(ErrorKind::WrongType)),
                    Value::$variant(value) => Ok(value.clone()),
                    _ => Err(DbError::new(ErrorKind::WrongType)),
                }
            }
        }
    };
}
impl<T: FromValue> FromValue for Option<T> {
    const DB_TYPE: DbType = T::DB_TYPE;
    fn from_value(value: &Value) -> Result<Self, DbError> {
        match value {
            Value::Null(db_type) if *db_type == T::DB_TYPE || *db_type == DbType::Untyped => {
                Ok(None)
            }
            Value::Null(_) => Err(DbError::new(ErrorKind::WrongType)),
            non_null => T::from_value(non_null).map(Some),
        }
    }
}
exact_from!(bool, Bool, Bool);
exact_from!(i64, I64, I64);
exact_from!(f64, F64, F64);
exact_from!(String, Text, Text);
exact_from!(Vec<u8>, Bytes, Bytes);

macro_rules! exact_int_from {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl FromValue for $ty {
                const DB_TYPE: DbType = DbType::I64;
                fn from_value(value: &Value) -> Result<Self, DbError> {
                    match value {
                        Value::Null(DbType::I64 | DbType::Untyped) => Err(DbError::new(ErrorKind::Null)),
                        Value::I64(value) => {
                            Self::try_from(*value).map_err(|_| DbError::new(ErrorKind::Overflow))
                        }
                        _ => Err(DbError::new(ErrorKind::WrongType)),
                    }
                }
            }
        )+
    };
}
exact_int_from!(i8, i16, i32, u8, u16, u32);

impl FromValue for f32 {
    const DB_TYPE: DbType = DbType::F64;
    fn from_value(value: &Value) -> Result<Self, DbError> {
        match value {
            Value::Null(DbType::F64 | DbType::Untyped) => Err(DbError::new(ErrorKind::Null)),
            Value::F64(value) => {
                #[allow(clippy::cast_possible_truncation)]
                let narrow = *value as Self;
                if (f64::from(narrow) - *value).abs() == 0.0
                    && f64::from(narrow).is_sign_negative() == value.is_sign_negative()
                {
                    Ok(narrow)
                } else {
                    Err(DbError::new(ErrorKind::Overflow))
                }
            }
            _ => Err(DbError::new(ErrorKind::WrongType)),
        }
    }
}

impl FromValue for Box<str> {
    const DB_TYPE: DbType = DbType::Text;
    fn from_value(value: &Value) -> Result<Self, DbError> {
        String::from_value(value).map(String::into_boxed_str)
    }
}

impl FromValue for Arc<str> {
    const DB_TYPE: DbType = DbType::Text;
    fn from_value(value: &Value) -> Result<Self, DbError> {
        match value {
            Value::Null(DbType::Text | DbType::Untyped) => Err(DbError::new(ErrorKind::Null)),
            Value::Text(value) => Ok(Self::from(value.as_str())),
            _ => Err(DbError::new(ErrorKind::WrongType)),
        }
    }
}

/// A statement's bounded result sets, consumed row by row.
///
/// A reader is not proof of a read: statements such as `INSERT ... RETURNING` can write.
/// `next_row_async` yields rows from the current result set and returns `None` at the end of that set.
/// `has_next_set_async` advances: it discards unread rows in the current set and reports whether another
/// set exists. `finish_async` drains and discards every remaining row and set, surfacing any later
/// statement error. A provider with unread results attached must discard its connection if an
/// unfinished reader is dropped. A provider that materializes the bounded batch before returning
/// may already have made the connection reusable and has nothing outstanding to discard.
///
/// `RowLimit` is a bound for the whole batch. A provider that supports multiple result sets counts
/// rows, bytes, and sets across the batch, including empty sets; a single-set provider may report
/// no next set instead of inventing a boundary it cannot observe. Buffering wrappers enforce the
/// same bounds while preserving boundaries.
pub trait Reader: Send {
    /// Returns the next row in the current result set, or `None` at the set's end.
    ///
    /// # Errors
    /// Returns a sanitized provider error. After an error the reader is finished; further calls
    /// return `None` or the same error. A provider with unread results attached must discard its
    /// connection when the reader is dropped.
    fn next_row_async(&mut self) -> DbFuture<'_, Option<Row>>;

    /// Advances to the next result set, discarding any unread rows in the current one.
    ///
    /// Returns `true` when a next set is current, or `false` at the end of the batch. A single-set
    /// provider returns `false`; it must not fabricate result boundaries.
    ///
    /// # Errors
    /// Returns a sanitized provider error while draining or advancing.
    fn has_next_set_async(&mut self) -> DbFuture<'_, bool>;

    /// Drains and discards every remaining row and result set.
    ///
    /// The reader is finished afterwards. A provider with unread results must give dropping the
    /// reader the same cleanup effect on the connection, but dropping cannot report a later
    /// statement error.
    ///
    /// # Errors
    /// Returns the first sanitized error encountered while draining.
    fn finish_async(&mut self) -> DbFuture<'_, ()>;

    /// Drains every result set and returns the owned rows, flattening set boundaries.
    ///
    /// This is a convenience for callers that want the whole bounded batch. It does not add a
    /// limit of its own; providers apply the `RowLimit` supplied to `fetch_async`. Use
    /// [`Reader::read_sets_async`] when boundaries matter.
    ///
    /// # Errors
    /// Returns the first sanitized error encountered while reading or draining.
    fn read_all_async(&mut self) -> DbFuture<'_, Vec<Row>> {
        Box::pin(async move {
            Ok(self
                .read_sets_async()
                .await?
                .into_iter()
                .flatten()
                .collect())
        })
    }

    /// Drains every result set and returns the rows grouped by set, including empty sets.
    ///
    /// This is a convenience for callers that want the whole bounded batch without losing
    /// boundaries. It does not add a limit of its own; providers apply the `RowLimit` supplied to
    /// `fetch_async`.
    ///
    /// # Errors
    /// Returns the first sanitized error encountered while reading or draining.
    fn read_sets_async(&mut self) -> DbFuture<'_, Vec<Vec<Row>>> {
        Box::pin(async move {
            let mut sets = Vec::new();
            loop {
                let mut set = Vec::new();
                while let Some(row) = self.next_row_async().await? {
                    set.push(row);
                }
                sets.push(set);
                if !self.has_next_set_async().await? {
                    break;
                }
            }
            self.finish_async().await?;
            Ok(sets)
        })
    }
}

/// A reader over an already-materialized batch, preserving result-set boundaries.
///
/// Providers and wrappers that materialize the bounded batch before returning use this. It has no
/// unread wire results, so `finish_async` and `has_next_set_async` only discard the in-memory rows. Empty sets
/// remain representable and countable.
#[derive(Debug)]
pub struct BufferedReader {
    sets: VecDeque<VecDeque<Row>>,
    done: bool,
}
impl BufferedReader {
    /// Wraps owned rows as one result set.
    #[must_use]
    pub fn new(rows: Vec<Row>) -> Self {
        Self::from_sets(vec![rows])
    }
    /// Wraps owned rows grouped by result set, including empty sets.
    #[must_use]
    pub fn from_sets(sets: Vec<Vec<Row>>) -> Self {
        Self {
            sets: sets.into_iter().map(VecDeque::from).collect(),
            done: false,
        }
    }
}
impl Reader for BufferedReader {
    fn next_row_async(&mut self) -> DbFuture<'_, Option<Row>> {
        let row = if self.done {
            None
        } else {
            self.sets
                .front_mut()
                .and_then(std::collections::VecDeque::pop_front)
        };
        Box::pin(async move { Ok(row) })
    }

    fn has_next_set_async(&mut self) -> DbFuture<'_, bool> {
        if self.done {
            return Box::pin(async { Ok(false) });
        }
        self.sets.pop_front();
        let more = !self.sets.is_empty();
        if !more {
            self.done = true;
        }
        Box::pin(async move { Ok(more) })
    }

    fn finish_async(&mut self) -> DbFuture<'_, ()> {
        self.sets.clear();
        self.done = true;
        Box::pin(async { Ok(()) })
    }
}

fn row_cardinality_error(more_than_one: bool) -> DbError {
    DbError::new(if more_than_one {
        ErrorKind::TooManyRows
    } else {
        ErrorKind::NoRows
    })
}

/// A pool able to acquire exclusive sessions and report truthful capabilities.
pub trait Pool: Send + Sync {
    /// Returns capabilities for this provider/configuration.
    fn capabilities(&self) -> Capabilities;
    /// Returns the provider's SQL dialect, if known.
    fn dialect(&self) -> Option<Dialect> {
        None
    }
    /// Returns the canonical lowercase driver kind string (defaulting to [`Dialect::as_str`]).
    fn driver_name(&self) -> Option<&'static str> {
        self.dialect().map(Dialect::as_str)
    }
    /// Closes the pool and rejects new acquisitions. Idempotent.
    fn close(&self) {}
    /// Waits for outstanding background connection cleanup/reset tasks to settle.
    fn wait_for_cleanup_async(&self) -> DbFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    /// Returns defaults used for options inherited by this pool.
    fn defaults(&self) -> PoolDefaults {
        PoolDefaults::default()
    }
    /// Acquires one exclusive session; the caller must drop it to release it.
    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>>;
    /// Executes one statement through a newly acquired session with per-query policy overrides.
    /// Overrides must reject an explicit fetch limit before dispatch.
    ///
    /// # Errors
    /// Returns a sanitized provider error.
    fn execute_async<'a>(&'a self, sql: &'a str, mut options: QueryOptions) -> DbFuture<'a, u64> {
        Box::pin(async move {
            options.validate_execute()?;
            reject_unhandled_pool_options(&options)?;
            resolve_provider_timeout(&mut options, self.defaults().timeout)?;
            let mut session = self.acquire_async().await?;
            session.execute_async(sql, options).await
        })
    }
    /// Fetches one bounded batch through a newly acquired session with per-query overrides.
    ///
    /// The default implementation drains the batch and returns a reader over owned rows.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_async<'a>(
        &'a self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        Box::pin(async move {
            reject_unhandled_pool_options(&options)?;
            let limit = options.resolved_limit(self.defaults());
            options.limit = LimitSetting::Set(limit);
            resolve_provider_timeout(&mut options, self.defaults().timeout)?;
            let mut session = self.acquire_async().await?;
            let mut reader = session.fetch_async(sql, options).await?;
            let sets = collect_sets(reader.as_mut(), limit).await?;
            Ok(Box::new(BufferedReader::from_sets(sets)) as Box<dyn Reader + 'a>)
        })
    }
    /// Fetches and drains the whole bounded batch using default options.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_all_async<'a>(
        &'a self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        Box::pin(async move {
            let limit = options.resolved_limit(self.defaults());
            let mut reader = self.fetch_async(sql, options).await?;
            let sets = collect_sets(reader.as_mut(), limit).await?;
            Ok(sets.into_iter().flatten().collect())
        })
    }
    /// Fetches at most the first row of the first result set, then drains the full batch.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_first_async<'a>(
        &'a self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Box::pin(async move {
            let mut reader = self.fetch_async(sql, options).await?;
            let first = reader.next_row_async().await?;
            reader.finish_async().await?;
            Ok(first)
        })
    }
    /// Fetches a statement whose first result set must contain exactly one row.
    ///
    /// Remaining rows and later result sets are drained before returning. A later error wins over
    /// the cardinality result.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, or a sanitized provider error found while reading.
    fn fetch_one_async<'a>(&'a self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        Box::pin(async move {
            let mut reader = self.fetch_async(sql, options).await?;
            let first = reader.next_row_async().await?;
            let more = reader.next_row_async().await?.is_some();
            reader.finish_async().await?;
            match first {
                None => Err(row_cardinality_error(false)),
                Some(_) if more => Err(row_cardinality_error(true)),
                Some(row) => Ok(row),
            }
        })
    }
    /// Fetches exactly one row and returns its first column.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing` when the row has no columns, or a sanitized
    /// provider error found while reading.
    fn fetch_scalar_async<'a>(
        &'a self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Value> {
        Box::pin(async move {
            let row = self.fetch_one_async(sql, options).await?;
            row.value_at(0)
        })
    }
    /// Fetches exactly one row and converts its first column to `T`.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, `TypeMismatch`/`Decode`, or a sanitized
    /// provider error found while reading.
    fn fetch_scalar_as_async<'a, T: FromValue + Send + 'a>(
        &'a self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, T>
    where
        Self: Sized,
    {
        Box::pin(async move {
            let value = self.fetch_scalar_async(sql, options).await?;
            T::from_value(&value)
        })
    }
    /// Renders `query` for [`Self::dialect`] and executes it through this pool.
    ///
    /// # Errors
    /// Returns `Unsupported` if the pool does not report a [`Dialect`] or the dialect cannot
    /// represent the query, or a sanitized provider error.
    fn execute_query_async<'a>(&'a self, query: &'a dyn query::Query) -> DbFuture<'a, u64> {
        Box::pin(async move {
            let dialect = self
                .dialect()
                .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            let (sql, options) = query.render(dialect)?.into_sql_and_options();
            self.execute_async(&sql, options).await
        })
    }
    /// Renders `query` for [`Self::dialect`] and fetches all bounded rows through this pool.
    ///
    /// # Errors
    /// Returns `Unsupported` if the pool does not report a [`Dialect`] or the dialect cannot
    /// represent the query, or a sanitized provider error.
    fn fetch_all_query_async<'a>(
        &'a self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Vec<Row>> {
        Box::pin(async move {
            let dialect = self
                .dialect()
                .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            let (sql, options) = query.render(dialect)?.into_sql_and_options();
            self.fetch_all_async(&sql, options.limit(limit)).await
        })
    }
    /// Renders `query` for [`Self::dialect`] and fetches at most the first row.
    ///
    /// # Errors
    /// Returns `Unsupported` if the pool does not report a [`Dialect`] or the dialect cannot
    /// represent the query, or a sanitized provider error.
    fn fetch_first_query_async<'a>(
        &'a self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Option<Row>> {
        Box::pin(async move {
            let dialect = self
                .dialect()
                .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            let (sql, options) = query.render(dialect)?.into_sql_and_options();
            self.fetch_first_async(&sql, options.limit(limit)).await
        })
    }
    /// Renders `query` for [`Self::dialect`] and fetches a single required row.
    ///
    /// # Errors
    /// Returns `Unsupported`, `NoRows`, `TooManyRows`, or a sanitized provider error.
    fn fetch_one_query_async<'a>(
        &'a self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Row> {
        Box::pin(async move {
            let dialect = self
                .dialect()
                .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            let (sql, options) = query.render(dialect)?.into_sql_and_options();
            self.fetch_one_async(&sql, options.limit(limit)).await
        })
    }
}
/// A session whose physical lease can be synchronously removed from reuse.
pub trait DiscardableSession: Session {
    /// Discards the physical connection, including any uncertain session-owned lock.
    /// Must be synchronous, infallible and safe during unwinding.
    fn discard(&mut self);
}

/// An exclusively leased asynchronous database session.
pub trait Session: Send {
    /// Whether synchronous schema-session invalidation is supported.
    fn supports_schema_session_invalidation(&self) -> bool {
        false
    }

    /// Permanently refuse further use of this lease, including after cancellation.
    /// Providers opting in must implement this synchronously and without failure.
    fn invalidate_schema_session(&mut self) {}

    /// Returns synchronous lease disposal support, if provided.
    fn as_discardable(&mut self) -> Option<&mut dyn DiscardableSession> {
        None
    }

    /// Begins a transaction owning an exclusive SQL Server application lock.
    /// Unsupported by default. Cancellation must roll back or discard the lease.
    fn begin_app_locked_async<'a>(
        &'a mut self,
        _resource: &'a str,
        _timeout: Duration,
        _options: TxOptions,
    ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
    }

    /// Returns the provider's SQL dialect, if known.
    fn dialect(&self) -> Option<Dialect> {
        None
    }
    /// Returns the canonical lowercase driver kind string (defaulting to [`Dialect::as_str`]).
    fn driver_name(&self) -> Option<&'static str> {
        self.dialect().map(Dialect::as_str)
    }
    /// Defaults inherited by operations on this session.
    fn defaults(&self) -> PoolDefaults {
        PoolDefaults::default()
    }
    /// Executes one positional-parameter statement; parameters follow placeholder order, with no SQL rewriting.
    /// Providers must reject an explicit fetch limit before dispatch, e.g. via
    /// [`QueryOptions::prepare_execute_provider`]. An inherited limit is permitted.
    /// Providers reject placeholder/parameter count mismatches. SQLite uses `?`; PostgreSQL uses `$1`, `$2`.
    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64>;
    /// Fetches one bounded batch as a reader.
    ///
    /// The reader may borrow this session until it is finished or dropped; a provider that
    /// materializes the batch may release the session earlier. The limit applies to the whole
    /// batch; providers that support multiple result sets count rows and bytes across sets.
    /// Parameters are positional and ordered; providers reject count mismatches and do not rewrite
    /// SQL. Fetching does not imply read-only SQL: `INSERT ... RETURNING` can write. Providers must
    /// report uncertain write results as `WriteOutcomeUnknown`, not retryable transport errors.
    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>>;
    /// Fetches and drains the whole bounded batch.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        let limit = options.resolved_limit(self.defaults());
        Box::pin(async move {
            let mut reader = self.fetch_async(sql, options).await?;
            let sets = collect_sets(reader.as_mut(), limit).await?;
            Ok(sets.into_iter().flatten().collect())
        })
    }
    /// Fetches at most the first row of the first result set, then drains the full batch.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Box::pin(async move {
            let mut reader = self.fetch_async(sql, options).await?;
            let first = reader.next_row_async().await?;
            reader.finish_async().await?;
            Ok(first)
        })
    }
    /// Fetches a statement whose first result set must contain exactly one row.
    ///
    /// Remaining rows and later result sets are drained before returning. A later error wins over
    /// the cardinality result.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, or a sanitized provider error found while reading.
    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        Box::pin(async move {
            let mut reader = self.fetch_async(sql, options).await?;
            let first = reader.next_row_async().await?;
            let more = reader.next_row_async().await?.is_some();
            reader.finish_async().await?;
            match first {
                None => Err(row_cardinality_error(false)),
                Some(_) if more => Err(row_cardinality_error(true)),
                Some(row) => Ok(row),
            }
        })
    }
    /// Fetches exactly one row and returns its first column.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing` when the row has no columns, or a sanitized
    /// provider error found while reading.
    fn fetch_scalar_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Value> {
        Box::pin(async move {
            let row = self.fetch_one_async(sql, options).await?;
            row.value_at(0)
        })
    }
    /// Fetches exactly one row and converts its first column to `T`.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, `TypeMismatch`/`Decode`, or a sanitized
    /// provider error found while reading.
    fn fetch_scalar_as_async<'a, T: FromValue + Send + 'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, T>
    where
        Self: Sized,
    {
        Box::pin(async move {
            let value = self.fetch_scalar_async(sql, options).await?;
            T::from_value(&value)
        })
    }
    /// Validates trusted native SQL before any effects. Unsupported by default.
    ///
    /// # Errors
    /// Returns `Unsupported` unless implemented, or the provider's sanitized validation error.
    fn preflight_trusted_script(&self, _sql: &str) -> Result<(), DbError> {
        Err(DbError::new(ErrorKind::Unsupported))
    }
    /// Executes a multi-statement unparameterized script. Input must be trusted; scripts must not manage transactions.
    /// An interrupted operation requires provider cleanup before session reuse.
    fn execute_trusted_script_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, ()>;
    /// Begins an interactive transaction on this same session; unsupported requested options fail before dispatch.
    /// If dropped after begin dispatch, the provider must roll back or discard the connection before reuse.
    fn begin_async<'a>(
        &'a mut self,
        options: TxOptions,
    ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>>;
}
/// A transaction that exclusively borrows its session until consumed or dropped.
///
/// Dropping without commit or rollback, or interrupting a begin/commit/rollback future, must not leave
/// a connection reusable while a transaction may remain open. The provider must complete rollback
/// or discard that connection before allowing reuse. Dropping a Rust value alone is not proof of
/// rollback. A dispatched commit with unconfirmed success is an unknown outcome, not a rollback.
pub trait Transaction<'session>: Send {
    /// Returns the provider's SQL dialect, if known.
    fn dialect(&self) -> Option<Dialect> {
        None
    }
    /// Returns the canonical lowercase driver kind string (defaulting to [`Dialect::as_str`]).
    fn driver_name(&self) -> Option<&'static str> {
        self.dialect().map(Dialect::as_str)
    }
    /// Defaults inherited by operations on this transaction.
    fn defaults(&self) -> PoolDefaults {
        PoolDefaults::default()
    }
    /// Executes one statement with positional parameters in slice order, without SQL rewriting.
    /// Providers must reject an explicit fetch limit before dispatch, e.g. via
    /// [`QueryOptions::prepare_execute_provider`]. An inherited limit is permitted.
    /// Providers reject placeholder/parameter count mismatches.
    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64>;
    /// Fetches one bounded batch as a reader.
    ///
    /// The reader may borrow this transaction until it is finished or dropped; a provider that
    /// materializes the batch may release it earlier. The limit applies to the whole batch;
    /// providers that support multiple result sets count rows and bytes across sets. Parameters are
    /// positional and ordered.
    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>>;
    /// Fetches and drains the whole bounded batch.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        let limit = options.resolved_limit(self.defaults());
        Box::pin(async move {
            let mut reader = self.fetch_async(sql, options).await?;
            let sets = collect_sets(reader.as_mut(), limit).await?;
            Ok(sets.into_iter().flatten().collect())
        })
    }
    /// Fetches at most the first row of the first result set, then drains the full batch.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Box::pin(async move {
            let mut reader = self.fetch_async(sql, options).await?;
            let first = reader.next_row_async().await?;
            reader.finish_async().await?;
            Ok(first)
        })
    }
    /// Fetches a statement whose first result set must contain exactly one row.
    ///
    /// Remaining rows and later result sets are drained before returning. A later error wins over
    /// the cardinality result.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, or a sanitized provider error found while reading.
    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        Box::pin(async move {
            let mut reader = self.fetch_async(sql, options).await?;
            let first = reader.next_row_async().await?;
            let more = reader.next_row_async().await?.is_some();
            reader.finish_async().await?;
            match first {
                None => Err(row_cardinality_error(false)),
                Some(_) if more => Err(row_cardinality_error(true)),
                Some(row) => Ok(row),
            }
        })
    }
    /// Fetches exactly one row and returns its first column.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing` when the row has no columns, or a sanitized
    /// provider error found while reading.
    fn fetch_scalar_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Value> {
        Box::pin(async move {
            let row = self.fetch_one_async(sql, options).await?;
            row.value_at(0)
        })
    }
    /// Fetches exactly one row and converts its first column to `T`.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, `TypeMismatch`/`Decode`, or a sanitized
    /// provider error found while reading.
    fn fetch_scalar_as_async<'a, T: FromValue + Send + 'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, T>
    where
        Self: Sized,
    {
        Box::pin(async move {
            let value = self.fetch_scalar_async(sql, options).await?;
            T::from_value(&value)
        })
    }
    /// Validates trusted native SQL before any effects. Unsupported by default.
    ///
    /// # Errors
    /// Returns `Unsupported` unless implemented, or the provider's sanitized validation error.
    fn preflight_trusted_script(&self, _sql: &str) -> Result<(), DbError> {
        Err(DbError::new(ErrorKind::Unsupported))
    }
    /// Executes a trusted multi-statement script that must not manage transactions. Interrupted work
    /// requires provider cleanup before transaction reuse.
    fn execute_trusted_script_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, ()>;
    /// Creates a named SQL savepoint inside this transaction (fails closed with `Unsupported` when
    /// savepoints are unavailable).
    fn savepoint_async<'a>(&'a mut self, _name: &'a str) -> DbFuture<'a, ()> {
        Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
    }
    /// Releases a previously created SQL savepoint inside this transaction.
    fn release_savepoint_async<'a>(&'a mut self, _name: &'a str) -> DbFuture<'a, ()> {
        Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
    }
    /// Rolls back changes since the named SQL savepoint inside this transaction.
    fn rollback_to_savepoint_async<'a>(&'a mut self, _name: &'a str) -> DbFuture<'a, ()> {
        Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
    }
    /// Marks this transaction unusable so subsequent operations and commits fail closed and
    /// discard the underlying physical connection instead of committing abandoned savepoint work.
    /// Implementations advertising savepoints must override this method and reject subsequent commit.
    fn poison(&mut self) {}
    /// Commits and consumes this transaction. Before reuse, the provider must establish transaction
    /// closure and cleanup or discard the connection, including if this future is interrupted. If
    /// commit was dispatched but success is unknown, return `CommitOutcomeUnknown`; this does not
    /// imply rollback.
    fn commit_async(self: Box<Self>) -> DbFuture<'session, ()>;
    /// Rolls back and consumes this transaction. The provider must finish rollback or discard the
    /// connection before reuse, including if this future is interrupted; it must never return a
    /// possibly active connection.
    fn rollback_async(self: Box<Self>) -> DbFuture<'session, ()>;
}
/// Optional provider extension for SQLite-style immediate transaction starts without leaking driver types.
pub trait ImmediateTransaction: Session {
    /// Begins an immediate transaction on the same session or returns `Unsupported` before beginning.
    fn begin_immediate_async<'a>(&'a mut self) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>>;
}

/// SQLite-specific pool capabilities shared by SQLite consumers without exposing a driver.
///
/// Implementations must apply `busy_timeout` to each acquired connection before returning the
/// immediate-transaction-capable session.
pub trait SqlitePool: Pool {
    /// Returns the configured SQLite busy timeout.
    fn busy_timeout(&self) -> Duration;

    /// Acquires a session capable of starting `BEGIN IMMEDIATE`.
    fn acquire_sqlite_async(&self) -> DbFuture<'_, Box<dyn ImmediateTransaction>>;
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct QueryRunnerConfig {
    pub(crate) timeout: TimeoutSetting,
    pub(crate) limit: Option<RowLimit>,
    pub(crate) replay_safety: ReplaySafety,
    pub(crate) telemetry: QuerySetting,
    pub(crate) sql_capture: QuerySetting,
}

impl Default for QueryRunnerConfig {
    fn default() -> Self {
        Self {
            timeout: TimeoutSetting::Inherit,
            limit: None,
            replay_safety: ReplaySafety::Never,
            telemetry: QuerySetting::Inherit,
            sql_capture: QuerySetting::Inherit,
        }
    }
}

impl QueryRunnerConfig {
    pub(crate) fn build_first(
        self,
        dialect: Option<Dialect>,
        query: &dyn query::Query,
    ) -> Result<(String, QueryOptions), DbError> {
        self.build_parts(dialect, |d| query.render_first_with(query::dialect_for(d)))
    }

    fn build_parts(
        self,
        dialect: Option<Dialect>,
        render: impl FnOnce(Dialect) -> Result<query::BuiltQuery, DbError>,
    ) -> Result<(String, QueryOptions), DbError> {
        let dialect = dialect.ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
        let (sql, mut options) = render(dialect)?.into_sql_and_options();
        options.timeout = self.timeout;
        options.replay_safety = self.replay_safety;
        options.telemetry = self.telemetry;
        options.sql_capture = self.sql_capture;
        if let Some(limit) = self.limit {
            options.limit = LimitSetting::Set(limit);
        }
        Ok((sql, options))
    }

    pub(crate) fn build(
        self,
        dialect: Option<Dialect>,
        query: &dyn query::Query,
    ) -> Result<(String, QueryOptions), DbError> {
        self.build_parts(dialect, |d| query.render(d))
    }

    pub(crate) fn build_exists(
        self,
        dialect: Option<Dialect>,
        query: &dyn query::Query,
    ) -> Result<(String, QueryOptions), DbError> {
        self.build_parts(dialect, |d| query.render_exists_with(query::dialect_for(d)))
    }
}

macro_rules! runner_config_methods {
    () => {
        /// Overrides the timeout for this query execution.
        #[must_use]
        pub fn timeout(mut self, timeout: Duration) -> Self {
            self.config.timeout = TimeoutSetting::Set(timeout);
            self
        }

        /// Disables timeouts for this query execution.
        #[must_use]
        pub fn no_timeout(mut self) -> Self {
            self.config.timeout = TimeoutSetting::Disabled;
            self
        }

        /// Overrides the fetch row/byte/set/column limit for this query execution.
        #[must_use]
        pub fn row_limit(mut self, limit: RowLimit) -> Self {
            self.config.limit = Some(limit);
            self
        }

        /// Compatibility alias for [`Self::row_limit`].
        #[must_use]
        pub fn limit(self, limit: RowLimit) -> Self {
            self.row_limit(limit)
        }

        /// Marks this query explicitly safe to replay if the pool retry policy permits retries.
        #[must_use]
        pub fn replay_safe(mut self) -> Self {
            self.config.replay_safety = ReplaySafety::ExplicitlyReplaySafe;
            self
        }

        /// Controls telemetry emission for this query execution.
        #[must_use]
        pub fn telemetry(mut self, setting: QuerySetting) -> Self {
            self.config.telemetry = setting;
            self
        }

        /// Controls SQL capture for telemetry on this query execution.
        #[must_use]
        pub fn sql_capture(mut self, setting: QuerySetting) -> Self {
            self.config.sql_capture = setting;
            self
        }
    };
}
pub(crate) use runner_config_methods;

/// Fluent runner for executing a [`query::Query`] through a [`Pool`] (preserving retries,
/// telemetry, timeouts, and inherited defaults).
#[must_use = "a query runner does nothing unless .execute(), .all(), .first(), .one(), .scalar(), or .scalar_as() is awaited"]
pub struct PoolQueryRunner<'a, 'q> {
    pool: &'a dyn Pool,
    query: &'q dyn query::Query,
    config: QueryRunnerConfig,
}

impl fmt::Debug for PoolQueryRunner<'_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PoolQueryRunner")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<'a, 'q> PoolQueryRunner<'a, 'q> {
    fn new(pool: &'a dyn Pool, query: &'q dyn query::Query) -> Self {
        Self {
            pool,
            query,
            config: QueryRunnerConfig::default(),
        }
    }

    runner_config_methods!();

    /// Renders and executes the statement, returning affected rows.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, validation, or provider errors.
    pub async fn execute(self) -> Result<u64, DbError> {
        let (sql, options) = self.config.build(self.pool.dialect(), self.query)?;
        self.pool.execute_async(&sql, options).await
    }

    /// Renders and fetches all bounded rows (inheriting [`Pool::defaults`] when `.row_limit(...)` is unset).
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub async fn all(self) -> Result<Vec<Row>, DbError> {
        let (sql, options) = self.config.build(self.pool.dialect(), self.query)?;
        self.pool.fetch_all_async(&sql, options).await
    }

    /// Renders and fetches at most the first row (inheriting [`Pool::defaults`] when `.row_limit(...)` is unset).
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub async fn first(self) -> Result<Option<Row>, DbError> {
        let (sql, options) = self.config.build_first(self.pool.dialect(), self.query)?;
        self.pool.fetch_first_async(&sql, options).await
    }

    /// Renders and fetches the single required row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, rendering, or provider errors.
    pub async fn one(self) -> Result<Row, DbError> {
        let (sql, options) = self.config.build(self.pool.dialect(), self.query)?;
        self.pool.fetch_one_async(&sql, options).await
    }

    /// Renders and fetches the first column of the single required row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, rendering, or provider errors.
    pub async fn scalar(self) -> Result<Value, DbError> {
        let (sql, options) = self.config.build(self.pool.dialect(), self.query)?;
        self.pool.fetch_scalar_async(&sql, options).await
    }

    /// Renders, fetches, and decodes the first column of the single required row as `V`.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, `TypeMismatch`/`Decode`, rendering, or provider errors.
    pub async fn scalar_as<V: FromValue>(self) -> Result<V, DbError> {
        let value = self.scalar().await?;
        V::from_value(&value)
    }

    /// Renders, fetches all bounded rows, and decodes each row as `T`.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, decode, or provider errors.
    pub async fn all_as<T: FromRow>(self) -> Result<Vec<T>, DbError> {
        Row::decode_all(&self.all().await?)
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

    /// Renders, fetches the single required row, and decodes it as `T`.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, decode, rendering, or provider errors.
    pub async fn one_as<T: FromRow>(self) -> Result<T, DbError> {
        self.one().await?.decode::<T>()
    }

    /// Returns `true` if the query yields at least one row.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub async fn exists(self) -> Result<bool, DbError> {
        let (sql, options) = self.config.build_exists(self.pool.dialect(), self.query)?;
        Ok(self.pool.fetch_first_async(&sql, options).await?.is_some())
    }
}

/// Extension trait adding fluent query runners and builders to concrete [`Pool`] implementations.
pub trait PoolQueryExt: Pool + Sized {
    /// Runs fallible domain work on one lease, preserving rollback failures separately.
    fn try_transaction<F, T, E>(
        &self,
        options: TxOptions,
        work: F,
    ) -> impl Future<Output = Result<T, TransactionError<E>>>
    where
        F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, E>,
    {
        async move {
            let mut session = self
                .acquire_async()
                .await
                .map_err(TransactionError::Acquire)?;
            transaction_error::run(session.as_mut(), options, work).await
        }
    }
    /// Starts unfiltered model operations without acquiring a session.
    #[cfg(feature = "model")]
    fn model<M: model::Model>(&self) -> model::ModelEntry<'_, M> {
        model::ModelEntry::pool(self)
    }
    /// Starts trusted indexed SQL (`?1`, `?2`, ...). Never concatenate user input into SQL.
    fn sql(
        &self,
        statement: impl Into<String>,
    ) -> query::fluent::BoundQueryRunner<'_, '_, query::fluent::IndexedSql> {
        query::fluent::BoundQueryRunner::sql(query::fluent::QueryTarget::Pool(self), statement)
    }

    /// Starts a fluent query execution runner against this pool for any [`query::Query`].
    fn query<'a, 'q>(&'a self, query: &'q dyn query::Query) -> PoolQueryRunner<'a, 'q> {
        PoolQueryRunner::new(self, query)
    }

    /// Starts a direct fluent `SELECT ... FROM table` builder against this pool.
    fn from(&self, table: impl query::IntoTableRef) -> query::SelectBuilder<'_, 'static> {
        query::SelectBuilder::new(query::fluent::QueryTarget::Pool(self), table)
    }

    /// Starts a direct fluent `INSERT INTO table` builder against this pool.
    fn insert_into(&self, table: impl query::IntoTableRef) -> query::InsertBuilder<'_, 'static> {
        query::InsertBuilder::new(query::fluent::QueryTarget::Pool(self), table)
    }

    /// Starts a direct fluent `UPDATE table` builder against this pool.
    fn update(&self, table: impl query::IntoTableRef) -> query::UpdateBuilder<'_, 'static> {
        query::UpdateBuilder::new(query::fluent::QueryTarget::Pool(self), table)
    }

    /// Starts a direct fluent `DELETE FROM table` builder against this pool.
    fn delete_from(&self, table: impl query::IntoTableRef) -> query::DeleteBuilder<'_, 'static> {
        query::DeleteBuilder::new(query::fluent::QueryTarget::Pool(self), table)
    }

    /// Returns a [`schema::Schema`] handle for creating, altering, dropping, and inspecting tables.
    fn schema(&self) -> schema::Schema<'_, 'static> {
        schema::Schema::new(query::fluent::QueryTarget::Pool(self))
    }

    /// Acquires a session and runs an async closure inside a transaction, committing on `Ok` and
    /// rolling back on `Err`.
    fn transaction<F, T>(
        &self,
        options: TxOptions,
        work: F,
    ) -> impl Future<Output = Result<T, DbError>>
    where
        F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, DbError>,
    {
        async move {
            let mut session = self.acquire_async().await?;
            run_transaction(session.as_mut(), options, work).await
        }
    }
}

impl<P: Pool> PoolQueryExt for P {}

impl dyn Pool + '_ {
    /// Runs domain work on one lease without losing either work or rollback errors.
    ///
    /// # Errors
    /// Distinguishes acquisition, begin, work/rollback and commit failures.
    pub async fn try_transaction<F, T, E>(
        &self,
        options: TxOptions,
        work: F,
    ) -> Result<T, TransactionError<E>>
    where
        F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, E>,
    {
        let mut session = self
            .acquire_async()
            .await
            .map_err(TransactionError::Acquire)?;
        transaction_error::run(session.as_mut(), options, work).await
    }
    /// Starts unfiltered model operations.
    #[cfg(feature = "model")]
    pub fn model<M: model::Model>(&self) -> model::ModelEntry<'_, M> {
        model::ModelEntry::pool(self)
    }
    /// Starts trusted indexed SQL; bind user values separately.
    pub fn sql(
        &self,
        statement: impl Into<String>,
    ) -> query::fluent::BoundQueryRunner<'_, '_, query::fluent::IndexedSql> {
        query::fluent::BoundQueryRunner::sql(query::fluent::QueryTarget::Pool(self), statement)
    }

    /// Starts a fluent query execution runner against this trait-object pool.
    pub fn query<'a, 'q>(&'a self, query: &'q dyn query::Query) -> PoolQueryRunner<'a, 'q> {
        PoolQueryRunner::new(self, query)
    }

    /// Starts a direct fluent `SELECT ... FROM table` builder against this trait-object pool.
    pub fn from(&self, table: impl query::IntoTableRef) -> query::SelectBuilder<'_, 'static> {
        query::SelectBuilder::new(query::fluent::QueryTarget::Pool(self), table)
    }

    /// Starts a direct fluent `INSERT INTO table` builder against this trait-object pool.
    pub fn insert_into(
        &self,
        table: impl query::IntoTableRef,
    ) -> query::InsertBuilder<'_, 'static> {
        query::InsertBuilder::new(query::fluent::QueryTarget::Pool(self), table)
    }

    /// Starts a direct fluent `UPDATE table` builder against this trait-object pool.
    pub fn update(&self, table: impl query::IntoTableRef) -> query::UpdateBuilder<'_, 'static> {
        query::UpdateBuilder::new(query::fluent::QueryTarget::Pool(self), table)
    }

    /// Starts a direct fluent `DELETE FROM table` builder against this trait-object pool.
    pub fn delete_from(
        &self,
        table: impl query::IntoTableRef,
    ) -> query::DeleteBuilder<'_, 'static> {
        query::DeleteBuilder::new(query::fluent::QueryTarget::Pool(self), table)
    }

    /// Returns a [`schema::Schema`] handle for creating, altering, dropping, and inspecting tables.
    pub fn schema(&self) -> schema::Schema<'_, 'static> {
        schema::Schema::new(query::fluent::QueryTarget::Pool(self))
    }

    /// Acquires a session and runs an async closure inside a transaction, committing on `Ok` and
    /// rolling back on `Err`.
    ///
    /// # Errors
    /// Returns any error from session acquisition, beginning, running `work`, or committing.
    pub async fn transaction<F, T>(&self, options: TxOptions, work: F) -> Result<T, DbError>
    where
        F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, DbError>,
    {
        let mut session = self.acquire_async().await?;
        run_transaction(session.as_mut(), options, work).await
    }
}

/// Fluent runner for executing a [`query::Query`] on an acquired [`Session`].
#[must_use = "a query runner does nothing unless .execute(), .all(), .first(), .one(), .scalar(), or .scalar_as() is awaited"]
pub struct SessionQueryRunner<'a, 'q> {
    session: &'a mut dyn Session,
    query: &'q dyn query::Query,
    config: QueryRunnerConfig,
}

impl fmt::Debug for SessionQueryRunner<'_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SessionQueryRunner")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<'a, 'q> SessionQueryRunner<'a, 'q> {
    fn new(session: &'a mut dyn Session, query: &'q dyn query::Query) -> Self {
        Self {
            session,
            query,
            config: QueryRunnerConfig::default(),
        }
    }

    runner_config_methods!();

    /// Renders and executes the statement, returning affected rows.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, validation, or provider errors.
    pub async fn execute(self) -> Result<u64, DbError> {
        let (sql, options) = self.config.build(self.session.dialect(), self.query)?;
        self.session.execute_async(&sql, options).await
    }

    /// Renders and fetches all bounded rows.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub async fn all(self) -> Result<Vec<Row>, DbError> {
        let (sql, options) = self.config.build(self.session.dialect(), self.query)?;
        self.session.fetch_all_async(&sql, options).await
    }

    /// Renders and fetches at most the first row.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub async fn first(self) -> Result<Option<Row>, DbError> {
        let (sql, options) = self
            .config
            .build_first(self.session.dialect(), self.query)?;
        self.session.fetch_first_async(&sql, options).await
    }

    /// Renders and fetches the single required row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, rendering, or provider errors.
    pub async fn one(self) -> Result<Row, DbError> {
        let (sql, options) = self.config.build(self.session.dialect(), self.query)?;
        self.session.fetch_one_async(&sql, options).await
    }

    /// Renders and fetches the first column of the single required row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, rendering, or provider errors.
    pub async fn scalar(self) -> Result<Value, DbError> {
        let (sql, options) = self.config.build(self.session.dialect(), self.query)?;
        self.session.fetch_scalar_async(&sql, options).await
    }

    /// Renders, fetches, and decodes the first column of the single required row as `V`.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, `TypeMismatch`/`Decode`, rendering, or provider errors.
    pub async fn scalar_as<V: FromValue>(self) -> Result<V, DbError> {
        let value = self.scalar().await?;
        V::from_value(&value)
    }

    /// Renders, fetches all bounded rows, and decodes each row as `T`.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, decode, or provider errors.
    pub async fn all_as<T: FromRow>(self) -> Result<Vec<T>, DbError> {
        Row::decode_all(&self.all().await?)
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

    /// Renders, fetches the single required row, and decodes it as `T`.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, decode, rendering, or provider errors.
    pub async fn one_as<T: FromRow>(self) -> Result<T, DbError> {
        self.one().await?.decode::<T>()
    }

    /// Returns `true` if the query yields at least one row.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub async fn exists(self) -> Result<bool, DbError> {
        let (sql, options) = self
            .config
            .build_exists(self.session.dialect(), self.query)?;
        Ok(self
            .session
            .fetch_first_async(&sql, options)
            .await?
            .is_some())
    }
}

/// Extension trait adding fluent query runners and builders to concrete [`Session`] implementations.
pub trait SessionQueryExt: Session + Sized {
    /// Runs domain work in a transaction on this lease, preserving cleanup failures.
    fn try_transaction<F, T, E>(
        &mut self,
        options: TxOptions,
        work: F,
    ) -> impl Future<Output = Result<T, TransactionError<E>>>
    where
        F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, E>,
    {
        transaction_error::run(self, options, work)
    }
    /// Starts model operations on this same lease.
    #[cfg(feature = "model")]
    fn model<M: model::Model>(&mut self) -> model::ModelEntry<'_, M> {
        model::ModelEntry::session(self)
    }
    /// Starts trusted indexed SQL; bind user values separately.
    fn sql(
        &mut self,
        statement: impl Into<String>,
    ) -> query::fluent::BoundQueryRunner<'_, '_, query::fluent::IndexedSql> {
        query::fluent::BoundQueryRunner::sql(query::fluent::QueryTarget::Session(self), statement)
    }

    /// Starts a fluent query execution runner against this session for any [`query::Query`].
    fn query<'a, 'q>(&'a mut self, query: &'q dyn query::Query) -> SessionQueryRunner<'a, 'q> {
        SessionQueryRunner::new(self, query)
    }

    /// Starts a direct fluent `SELECT ... FROM table` builder against this session.
    fn from(&mut self, table: impl query::IntoTableRef) -> query::SelectBuilder<'_, 'static> {
        query::SelectBuilder::new(query::fluent::QueryTarget::Session(self), table)
    }

    /// Starts a direct fluent `INSERT INTO table` builder against this session.
    fn insert_into(
        &mut self,
        table: impl query::IntoTableRef,
    ) -> query::InsertBuilder<'_, 'static> {
        query::InsertBuilder::new(query::fluent::QueryTarget::Session(self), table)
    }

    /// Starts a direct fluent `UPDATE table` builder against this session.
    fn update(&mut self, table: impl query::IntoTableRef) -> query::UpdateBuilder<'_, 'static> {
        query::UpdateBuilder::new(query::fluent::QueryTarget::Session(self), table)
    }

    /// Starts a direct fluent `DELETE FROM table` builder against this session.
    fn delete_from(
        &mut self,
        table: impl query::IntoTableRef,
    ) -> query::DeleteBuilder<'_, 'static> {
        query::DeleteBuilder::new(query::fluent::QueryTarget::Session(self), table)
    }

    /// Returns a [`schema::Schema`] handle for creating, altering, dropping, and inspecting tables.
    fn schema(&mut self) -> schema::Schema<'_, 'static> {
        schema::Schema::new(query::fluent::QueryTarget::Session(self))
    }

    /// Runs an async closure inside a transaction on this session, committing on `Ok` and rolling
    /// back on `Err`.
    fn transaction<F, T>(
        &mut self,
        options: TxOptions,
        work: F,
    ) -> impl Future<Output = Result<T, DbError>>
    where
        F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, DbError>,
    {
        async move { run_transaction(self, options, work).await }
    }
}

impl<S: Session> SessionQueryExt for S {}

impl dyn Session + '_ {
    /// Runs domain work on this lease, retaining original and rollback errors.
    ///
    /// # Errors
    /// Distinguishes begin, work/rollback and commit failures.
    pub async fn try_transaction<F, T, E>(
        &mut self,
        options: TxOptions,
        work: F,
    ) -> Result<T, TransactionError<E>>
    where
        F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, E>,
    {
        transaction_error::run(self, options, work).await
    }
    /// Starts model operations on this same lease.
    #[cfg(feature = "model")]
    pub fn model<M: model::Model>(&mut self) -> model::ModelEntry<'_, M> {
        model::ModelEntry::session(self)
    }
    /// Starts trusted indexed SQL; bind user values separately.
    pub fn sql(
        &mut self,
        statement: impl Into<String>,
    ) -> query::fluent::BoundQueryRunner<'_, '_, query::fluent::IndexedSql> {
        query::fluent::BoundQueryRunner::sql(query::fluent::QueryTarget::Session(self), statement)
    }

    /// Starts a fluent query execution runner against this trait-object session.
    pub fn query<'a, 'q>(&'a mut self, query: &'q dyn query::Query) -> SessionQueryRunner<'a, 'q> {
        SessionQueryRunner::new(self, query)
    }

    /// Starts a direct fluent `SELECT ... FROM table` builder against this trait-object session.
    pub fn from(&mut self, table: impl query::IntoTableRef) -> query::SelectBuilder<'_, 'static> {
        query::SelectBuilder::new(query::fluent::QueryTarget::Session(self), table)
    }

    /// Starts a direct fluent `INSERT INTO table` builder against this trait-object session.
    pub fn insert_into(
        &mut self,
        table: impl query::IntoTableRef,
    ) -> query::InsertBuilder<'_, 'static> {
        query::InsertBuilder::new(query::fluent::QueryTarget::Session(self), table)
    }

    /// Starts a direct fluent `UPDATE table` builder against this trait-object session.
    pub fn update(&mut self, table: impl query::IntoTableRef) -> query::UpdateBuilder<'_, 'static> {
        query::UpdateBuilder::new(query::fluent::QueryTarget::Session(self), table)
    }

    /// Starts a direct fluent `DELETE FROM table` builder against this trait-object session.
    pub fn delete_from(
        &mut self,
        table: impl query::IntoTableRef,
    ) -> query::DeleteBuilder<'_, 'static> {
        query::DeleteBuilder::new(query::fluent::QueryTarget::Session(self), table)
    }

    /// Returns a [`schema::Schema`] handle for creating, altering, dropping, and inspecting tables.
    pub fn schema(&mut self) -> schema::Schema<'_, 'static> {
        schema::Schema::new(query::fluent::QueryTarget::Session(self))
    }

    /// Runs an async closure inside a transaction on this trait-object session, committing on `Ok`
    /// and rolling back on `Err`.
    ///
    /// # Errors
    /// Returns any error from beginning, running `work`, or committing.
    pub async fn transaction<F, T>(&mut self, options: TxOptions, work: F) -> Result<T, DbError>
    where
        F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, DbError>,
    {
        run_transaction(self, options, work).await
    }
}

/// Fluent runner for executing a [`query::Query`] inside an active [`Transaction`].
#[must_use = "a query runner does nothing unless .execute(), .all(), .first(), .one(), .scalar(), or .scalar_as() is awaited"]
pub struct TxQueryRunner<'a, 'q, 'session> {
    tx: &'a mut (dyn Transaction<'session> + 'session),
    query: &'q dyn query::Query,
    config: QueryRunnerConfig,
}

impl fmt::Debug for TxQueryRunner<'_, '_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TxQueryRunner")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<'a, 'q, 'session> TxQueryRunner<'a, 'q, 'session> {
    fn new(
        tx: &'a mut (dyn Transaction<'session> + 'session),
        query: &'q dyn query::Query,
    ) -> Self {
        Self {
            tx,
            query,
            config: QueryRunnerConfig::default(),
        }
    }

    runner_config_methods!();

    /// Renders and executes the statement, returning affected rows.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, validation, or provider errors.
    pub async fn execute(self) -> Result<u64, DbError> {
        let (sql, options) = self.config.build(self.tx.dialect(), self.query)?;
        self.tx.execute_async(&sql, options).await
    }

    /// Renders and fetches all bounded rows.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub async fn all(self) -> Result<Vec<Row>, DbError> {
        let (sql, options) = self.config.build(self.tx.dialect(), self.query)?;
        self.tx.fetch_all_async(&sql, options).await
    }

    /// Renders and fetches at most the first row.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub async fn first(self) -> Result<Option<Row>, DbError> {
        let (sql, options) = self.config.build_first(self.tx.dialect(), self.query)?;
        self.tx.fetch_first_async(&sql, options).await
    }

    /// Renders and fetches the single required row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, rendering, or provider errors.
    pub async fn one(self) -> Result<Row, DbError> {
        let (sql, options) = self.config.build(self.tx.dialect(), self.query)?;
        self.tx.fetch_one_async(&sql, options).await
    }

    /// Renders and fetches the first column of the single required row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, rendering, or provider errors.
    pub async fn scalar(self) -> Result<Value, DbError> {
        let (sql, options) = self.config.build(self.tx.dialect(), self.query)?;
        self.tx.fetch_scalar_async(&sql, options).await
    }

    /// Renders, fetches, and decodes the first column of the single required row as `V`.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, `TypeMismatch`/`Decode`, rendering, or provider errors.
    pub async fn scalar_as<V: FromValue>(self) -> Result<V, DbError> {
        let value = self.scalar().await?;
        V::from_value(&value)
    }

    /// Renders, fetches all bounded rows, and decodes each row as `T`.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, decode, or provider errors.
    pub async fn all_as<T: FromRow>(self) -> Result<Vec<T>, DbError> {
        Row::decode_all(&self.all().await?)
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

    /// Renders, fetches the single required row, and decodes it as `T`.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, decode, rendering, or provider errors.
    pub async fn one_as<T: FromRow>(self) -> Result<T, DbError> {
        self.one().await?.decode::<T>()
    }

    /// Returns `true` if the query yields at least one row.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub async fn exists(self) -> Result<bool, DbError> {
        let (sql, options) = self.config.build_exists(self.tx.dialect(), self.query)?;
        Ok(self.tx.fetch_first_async(&sql, options).await?.is_some())
    }
}

/// Extension trait adding fluent query runners and builders to concrete [`Transaction`]
/// implementations.
pub trait TransactionQueryExt<'session>: Transaction<'session> + Sized + 'session {
    /// Runs savepoint work, preserving callback and cleanup errors separately.
    fn try_savepoint<F, T>(
        &mut self,
        name: &str,
        work: F,
    ) -> impl Future<Output = Result<T, SavepointError>>
    where
        F: for<'tx> AsyncFnOnce(
            &'tx mut (dyn Transaction<'session> + 'session),
        ) -> Result<T, DbError>,
    {
        async move { run_try_savepoint(self, name, work).await }
    }
    /// Starts model operations in this transaction.
    #[cfg(feature = "model")]
    fn model<'a, M: model::Model>(&'a mut self) -> model::ModelEntry<'a, M>
    where
        'session: 'a,
    {
        model::ModelEntry::<'a, M>::transaction::<'session, Self>(self)
    }
    /// Starts trusted indexed SQL; bind user values separately.
    fn sql(
        &mut self,
        statement: impl Into<String>,
    ) -> query::fluent::BoundQueryRunner<'_, 'session, query::fluent::IndexedSql> {
        query::fluent::BoundQueryRunner::sql(query::fluent::QueryTarget::Tx(self), statement)
    }

    /// Starts a fluent query execution runner against this transaction for any [`query::Query`].
    fn query<'a, 'q>(&'a mut self, query: &'q dyn query::Query) -> TxQueryRunner<'a, 'q, 'session> {
        TxQueryRunner::new(self, query)
    }

    /// Starts a direct fluent `SELECT ... FROM table` builder against this transaction.
    fn from(&mut self, table: impl query::IntoTableRef) -> query::SelectBuilder<'_, 'session> {
        query::SelectBuilder::new(query::fluent::QueryTarget::Tx(self), table)
    }

    /// Starts a direct fluent `INSERT INTO table` builder against this transaction.
    fn insert_into(
        &mut self,
        table: impl query::IntoTableRef,
    ) -> query::InsertBuilder<'_, 'session> {
        query::InsertBuilder::new(query::fluent::QueryTarget::Tx(self), table)
    }

    /// Starts a direct fluent `UPDATE table` builder against this transaction.
    fn update(&mut self, table: impl query::IntoTableRef) -> query::UpdateBuilder<'_, 'session> {
        query::UpdateBuilder::new(query::fluent::QueryTarget::Tx(self), table)
    }

    /// Starts a direct fluent `DELETE FROM table` builder against this transaction.
    fn delete_from(
        &mut self,
        table: impl query::IntoTableRef,
    ) -> query::DeleteBuilder<'_, 'session> {
        query::DeleteBuilder::new(query::fluent::QueryTarget::Tx(self), table)
    }

    /// Returns a [`schema::Schema`] handle for creating, altering, dropping, and inspecting tables.
    fn schema(&mut self) -> schema::Schema<'_, 'session> {
        schema::Schema::new(query::fluent::QueryTarget::Tx(self))
    }

    /// Runs `work` inside a named savepoint, releasing on `Ok` or rolling back to `name` on `Err`.
    ///
    /// If `work` is dropped mid-flight (for example due to cancellation or panic) or savepoint
    /// creation or cleanup fails, the outer transaction is poisoned so subsequent operations fail closed.
    /// Callback errors are preserved; use `try_savepoint` to inspect secondary cleanup failures.
    fn with_savepoint<F, T>(
        &mut self,
        name: &str,
        work: F,
    ) -> impl Future<Output = Result<T, DbError>>
    where
        F: for<'tx> AsyncFnOnce(
            &'tx mut (dyn Transaction<'session> + 'session),
        ) -> Result<T, DbError>,
    {
        async move { run_savepoint(self, name, work).await }
    }
}

impl<'session, T: Transaction<'session> + 'session> TransactionQueryExt<'session> for T {}

impl<'session> dyn Transaction<'session> + 'session {
    /// Runs savepoint work, preserving callback and cleanup errors separately.
    ///
    /// # Errors
    /// Reports creation, work/cleanup, or release failures and poisons uncertain leases.
    pub async fn try_savepoint<F, T>(&mut self, name: &str, work: F) -> Result<T, SavepointError>
    where
        F: for<'tx> AsyncFnOnce(
            &'tx mut (dyn Transaction<'session> + 'session),
        ) -> Result<T, DbError>,
    {
        run_try_savepoint(self, name, work).await
    }
    /// Starts model operations in this transaction.
    #[cfg(feature = "model")]
    pub fn model<M: model::Model>(&mut self) -> model::ModelEntry<'_, M> {
        model::ModelEntry::transaction::<'session, Self>(self)
    }
    /// Starts trusted indexed SQL; bind user values separately.
    pub fn sql(
        &mut self,
        statement: impl Into<String>,
    ) -> query::fluent::BoundQueryRunner<'_, 'session, query::fluent::IndexedSql> {
        query::fluent::BoundQueryRunner::sql(query::fluent::QueryTarget::Tx(self), statement)
    }

    /// Starts a fluent query execution runner against this trait-object transaction.
    pub fn query<'a, 'q>(
        &'a mut self,
        query: &'q dyn query::Query,
    ) -> TxQueryRunner<'a, 'q, 'session> {
        TxQueryRunner::new(self, query)
    }

    /// Starts a direct fluent `SELECT ... FROM table` builder against this trait-object transaction.
    pub fn from(&mut self, table: impl query::IntoTableRef) -> query::SelectBuilder<'_, 'session> {
        query::SelectBuilder::new(query::fluent::QueryTarget::Tx(self), table)
    }

    /// Starts a direct fluent `INSERT INTO table` builder against this trait-object transaction.
    pub fn insert_into(
        &mut self,
        table: impl query::IntoTableRef,
    ) -> query::InsertBuilder<'_, 'session> {
        query::InsertBuilder::new(query::fluent::QueryTarget::Tx(self), table)
    }

    /// Starts a direct fluent `UPDATE table` builder against this trait-object transaction.
    pub fn update(
        &mut self,
        table: impl query::IntoTableRef,
    ) -> query::UpdateBuilder<'_, 'session> {
        query::UpdateBuilder::new(query::fluent::QueryTarget::Tx(self), table)
    }

    /// Starts a direct fluent `DELETE FROM table` builder against this trait-object transaction.
    pub fn delete_from(
        &mut self,
        table: impl query::IntoTableRef,
    ) -> query::DeleteBuilder<'_, 'session> {
        query::DeleteBuilder::new(query::fluent::QueryTarget::Tx(self), table)
    }

    /// Returns a [`schema::Schema`] handle for creating, altering, dropping, and inspecting tables.
    pub fn schema(&mut self) -> schema::Schema<'_, 'session> {
        schema::Schema::new(query::fluent::QueryTarget::Tx(self))
    }

    /// Runs `work` inside a named savepoint, releasing on `Ok` or rolling back to `name` on `Err`.
    ///
    /// If `work` is dropped mid-flight (for example due to cancellation or panic) or savepoint
    /// creation or cleanup fails, the outer transaction is poisoned so subsequent operations fail closed.
    /// Callback errors are preserved; use `try_savepoint` to inspect cleanup failures.
    ///
    /// # Errors
    /// Returns creation or release failures, or the original callback failure even if cleanup failed.
    pub async fn with_savepoint<F, T>(&mut self, name: &str, work: F) -> Result<T, DbError>
    where
        F: for<'tx> AsyncFnOnce(
            &'tx mut (dyn Transaction<'session> + 'session),
        ) -> Result<T, DbError>,
    {
        run_savepoint(self, name, work).await
    }
}

struct SavepointGuard<'a, 'session> {
    tx: &'a mut (dyn Transaction<'session> + 'session),
    armed: bool,
}

impl Drop for SavepointGuard<'_, '_> {
    fn drop(&mut self) {
        if self.armed {
            self.tx.poison();
        }
    }
}

async fn run_savepoint<'session, F, T>(
    tx: &mut (dyn Transaction<'session> + 'session),
    name: &str,
    work: F,
) -> Result<T, DbError>
where
    F: for<'tx> AsyncFnOnce(&'tx mut (dyn Transaction<'session> + 'session)) -> Result<T, DbError>,
{
    run_try_savepoint(tx, name, work)
        .await
        .map_err(|err| match err {
            SavepointError::Create(err) | SavepointError::Release(err) => err,
            SavepointError::Work { source, .. } => source,
        })
}

/// Savepoint failure stages. Formatting includes safe database causes only.
#[derive(Debug)]
#[non_exhaustive]
pub enum SavepointError {
    /// Creation failed; the lease is poisoned conservatively.
    Create(DbError),
    /// Work failed, optionally followed by a cleanup failure.
    Work {
        /// Original callback cause.
        source: DbError,
        /// Rollback or release failure. A failed rollback prevents release.
        cleanup: Option<Box<DbError>>,
    },
    /// Work succeeded but release failed; commit is forbidden.
    Release(DbError),
}
impl fmt::Display for SavepointError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "savepoint failed: {self:?}")
    }
}
impl std::error::Error for SavepointError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Create(err) | Self::Release(err) | Self::Work { source: err, .. } => err,
        })
    }
}
async fn run_try_savepoint<'session, F, T>(
    tx: &mut (dyn Transaction<'session> + 'session),
    name: &str,
    work: F,
) -> Result<T, SavepointError>
where
    F: for<'tx> AsyncFnOnce(&'tx mut (dyn Transaction<'session> + 'session)) -> Result<T, DbError>,
{
    let mut guard = SavepointGuard { tx, armed: true };
    guard
        .tx
        .savepoint_async(name)
        .await
        .map_err(SavepointError::Create)?;
    let outcome = work(guard.tx).await;
    match outcome {
        Ok(value) => {
            guard
                .tx
                .release_savepoint_async(name)
                .await
                .map_err(SavepointError::Release)?;
            guard.armed = false;
            Ok(value)
        }
        Err(err) => {
            if let Err(cleanup) = guard.tx.rollback_to_savepoint_async(name).await {
                return Err(SavepointError::Work {
                    source: err,
                    cleanup: Some(Box::new(cleanup)),
                });
            }
            if let Err(cleanup) = guard.tx.release_savepoint_async(name).await {
                return Err(SavepointError::Work {
                    source: err,
                    cleanup: Some(Box::new(cleanup)),
                });
            }
            guard.armed = false;
            Err(SavepointError::Work {
                source: err,
                cleanup: None,
            })
        }
    }
}

/// Executes an Edition 2024 `AsyncFnOnce` closure inside an interactive transaction on
/// `session`, committing on `Ok` and attempting a best-effort rollback on `Err`.
///
/// If rollback fails after `work` returned `Err(err)`, the original `err` is preserved and
/// returned.
///
/// # Errors
/// Returns any error from beginning the transaction, running `work`, or committing on success.
pub async fn run_transaction<F, T>(
    session: &mut dyn Session,
    options: TxOptions,
    work: F,
) -> Result<T, DbError>
where
    F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, DbError>,
{
    let mut tx = session.begin_async(options).await?;
    let outcome = work(&mut *tx).await;
    match outcome {
        Ok(value) => {
            tx.commit_async().await?;
            Ok(value)
        }
        Err(err) => {
            let _ = tx.rollback_async().await;
            Err(err)
        }
    }
}

/// Object-safe asynchronous execution handle shared across pools, sessions, and active transactions.
///
/// This lets generic repositories and query builders operate inside a [`Transaction`] or against a
/// standalone [`Pool`] without duplicating query logic.
pub trait Executor: Send {
    /// Effective inherited detached-fetch budget. Adapters must forward their target's defaults.
    fn fetch_defaults(&self) -> RowLimit {
        RowLimit::DEFAULT
    }
    /// Returns the provider's SQL dialect, if known.
    fn dialect(&self) -> Option<Dialect>;

    /// Executes one parameterized statement, returning the affected row count.
    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64>;

    /// Fetches all bounded rows across result sets for one statement.
    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>>;

    /// Fetches at most the first row of the first result set, draining the full batch.
    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>>;

    /// Fetches a statement whose first result set must contain exactly one row.
    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row>;

    /// Renders `query` for [`Self::dialect`] and executes it.
    fn execute_query_async<'a>(&'a mut self, query: &'a dyn query::Query) -> DbFuture<'a, u64> {
        Box::pin(async move {
            let dialect = self
                .dialect()
                .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            let (sql, options) = query.render(dialect)?.into_sql_and_options();
            self.execute_async(&sql, options).await
        })
    }

    /// Renders `query` for [`Self::dialect`] and fetches all bounded rows.
    fn fetch_all_query_async<'a>(
        &'a mut self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Vec<Row>> {
        Box::pin(async move {
            let dialect = self
                .dialect()
                .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            let (sql, options) = query.render(dialect)?.into_sql_and_options();
            self.fetch_all_async(&sql, options.limit(limit)).await
        })
    }

    /// Renders `query` for [`Self::dialect`] and fetches at most the first row.
    fn fetch_first_query_async<'a>(
        &'a mut self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Option<Row>> {
        Box::pin(async move {
            let dialect = self
                .dialect()
                .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            let (sql, options) = query.render(dialect)?.into_sql_and_options();
            self.fetch_first_async(&sql, options.limit(limit)).await
        })
    }

    /// Renders `query` for [`Self::dialect`] and fetches a single required row.
    fn fetch_one_query_async<'a>(
        &'a mut self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Row> {
        Box::pin(async move {
            let dialect = self
                .dialect()
                .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            let (sql, options) = query.render(dialect)?.into_sql_and_options();
            self.fetch_one_async(&sql, options.limit(limit)).await
        })
    }
}

impl dyn Executor + '_ {
    /// Starts model operations on this executor.
    #[cfg(feature = "model")]
    pub fn model<M: model::Model>(&mut self) -> model::ModelEntry<'_, M> {
        model::ModelEntry::executor(self)
    }
    /// Executes a borrowed AST using the existing four executor operations.
    pub fn query<'a, 'q>(
        &'a mut self,
        query: &'q dyn query::Query,
    ) -> query::fluent::BoundQueryRunner<'a, 'a, query::fluent::BorrowedQuery<'q>> {
        query::fluent::BoundQueryRunner::new(
            query::fluent::QueryTarget::Executor(self),
            query::fluent::BorrowedQuery(query),
        )
    }

    /// Starts trusted indexed SQL (`?1`, `?2`, ...); never concatenate user input.
    pub fn sql(
        &mut self,
        statement: impl Into<String>,
    ) -> query::fluent::BoundQueryRunner<'_, '_, query::fluent::IndexedSql> {
        query::fluent::BoundQueryRunner::sql(query::fluent::QueryTarget::Executor(self), statement)
    }
}

impl<P: Pool + ?Sized> Executor for &P {
    fn execute_query_async<'a>(&'a mut self, query: &'a dyn query::Query) -> DbFuture<'a, u64> {
        Pool::execute_query_async(*self, query)
    }
    fn fetch_all_query_async<'a>(
        &'a mut self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Vec<Row>> {
        Pool::fetch_all_query_async(*self, query, limit)
    }
    fn fetch_first_query_async<'a>(
        &'a mut self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Option<Row>> {
        Pool::fetch_first_query_async(*self, query, limit)
    }
    fn fetch_one_query_async<'a>(
        &'a mut self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Row> {
        Pool::fetch_one_query_async(*self, query, limit)
    }
    fn fetch_defaults(&self) -> RowLimit {
        Pool::defaults(*self).limit
    }
    fn dialect(&self) -> Option<Dialect> {
        Pool::dialect(*self)
    }

    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        Pool::execute_async(*self, sql, options)
    }

    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        Pool::fetch_all_async(*self, sql, options)
    }

    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Pool::fetch_first_async(*self, sql, options)
    }

    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        Pool::fetch_one_async(*self, sql, options)
    }
}

impl<E: Executor + ?Sized> Executor for &mut E {
    fn execute_query_async<'a>(&'a mut self, query: &'a dyn query::Query) -> DbFuture<'a, u64> {
        (**self).execute_query_async(query)
    }
    fn fetch_all_query_async<'a>(
        &'a mut self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Vec<Row>> {
        (**self).fetch_all_query_async(query, limit)
    }
    fn fetch_first_query_async<'a>(
        &'a mut self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Option<Row>> {
        (**self).fetch_first_query_async(query, limit)
    }
    fn fetch_one_query_async<'a>(
        &'a mut self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Row> {
        (**self).fetch_one_query_async(query, limit)
    }
    fn dialect(&self) -> Option<Dialect> {
        (**self).dialect()
    }
    fn fetch_defaults(&self) -> RowLimit {
        (**self).fetch_defaults()
    }
    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        (**self).execute_async(sql, options)
    }
    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        (**self).fetch_all_async(sql, options)
    }
    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        (**self).fetch_first_async(sql, options)
    }
    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        (**self).fetch_one_async(sql, options)
    }
}

impl<P: Pool + ?Sized> Executor for Arc<P> {
    fn execute_query_async<'a>(&'a mut self, query: &'a dyn query::Query) -> DbFuture<'a, u64> {
        Pool::execute_query_async(&**self, query)
    }
    fn fetch_all_query_async<'a>(
        &'a mut self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Vec<Row>> {
        Pool::fetch_all_query_async(&**self, query, limit)
    }
    fn fetch_first_query_async<'a>(
        &'a mut self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Option<Row>> {
        Pool::fetch_first_query_async(&**self, query, limit)
    }
    fn fetch_one_query_async<'a>(
        &'a mut self,
        query: &'a dyn query::Query,
        limit: RowLimit,
    ) -> DbFuture<'a, Row> {
        Pool::fetch_one_query_async(&**self, query, limit)
    }
    fn fetch_defaults(&self) -> RowLimit {
        Pool::defaults(&**self).limit
    }
    fn dialect(&self) -> Option<Dialect> {
        Pool::dialect(&**self)
    }

    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        Pool::execute_async(&**self, sql, options)
    }

    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        Pool::fetch_all_async(&**self, sql, options)
    }

    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Pool::fetch_first_async(&**self, sql, options)
    }

    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        Pool::fetch_one_async(&**self, sql, options)
    }
}

impl Executor for dyn Session + '_ {
    fn fetch_defaults(&self) -> RowLimit {
        Session::defaults(self).limit
    }
    fn dialect(&self) -> Option<Dialect> {
        Session::dialect(self)
    }

    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        Session::execute_async(self, sql, options)
    }

    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        Session::fetch_all_async(self, sql, options)
    }

    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Session::fetch_first_async(self, sql, options)
    }

    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        Session::fetch_one_async(self, sql, options)
    }
}

impl Executor for Box<dyn Session> {
    fn fetch_defaults(&self) -> RowLimit {
        Session::defaults(self.as_ref()).limit
    }
    fn dialect(&self) -> Option<Dialect> {
        Session::dialect(self.as_ref())
    }

    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        Session::execute_async(self.as_mut(), sql, options)
    }

    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        Session::fetch_all_async(self.as_mut(), sql, options)
    }

    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Session::fetch_first_async(self.as_mut(), sql, options)
    }

    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        Session::fetch_one_async(self.as_mut(), sql, options)
    }
}

impl Executor for dyn Transaction<'_> + '_ {
    fn fetch_defaults(&self) -> RowLimit {
        Transaction::defaults(self).limit
    }
    fn dialect(&self) -> Option<Dialect> {
        Transaction::dialect(self)
    }

    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        Transaction::execute_async(self, sql, options)
    }

    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        Transaction::fetch_all_async(self, sql, options)
    }

    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Transaction::fetch_first_async(self, sql, options)
    }

    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        Transaction::fetch_one_async(self, sql, options)
    }
}

impl Executor for Box<dyn Transaction<'_> + '_> {
    fn fetch_defaults(&self) -> RowLimit {
        Transaction::defaults(self.as_ref()).limit
    }
    fn dialect(&self) -> Option<Dialect> {
        Transaction::dialect(self.as_ref())
    }

    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        Transaction::execute_async(self.as_mut(), sql, options)
    }

    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        Transaction::fetch_all_async(self.as_mut(), sql, options)
    }

    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Transaction::fetch_first_async(self.as_mut(), sql, options)
    }

    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        Transaction::fetch_one_async(self.as_mut(), sql, options)
    }
}

/// Executes an asynchronous closure inside an interactive transaction on `session`, committing on
/// `Ok` and attempting a best-effort rollback on `Err`.
///
/// If rollback fails after `work` returned `Err(err)`, the original `err` is preserved and
/// returned.
///
/// # Errors
/// Returns any error from beginning the transaction, running `work`, or committing on success.
pub async fn with_transaction<'a, F, T>(
    session: &'a mut dyn Session,
    options: TxOptions,
    work: F,
) -> Result<T, DbError>
where
    F: for<'tx> FnOnce(&'tx mut (dyn Transaction<'a> + 'a)) -> DbFuture<'tx, T>,
{
    let mut tx = session.begin_async(options).await?;
    let outcome = work(&mut *tx).await;
    match outcome {
        Ok(value) => {
            tx.commit_async().await?;
            Ok(value)
        }
        Err(err) => {
            let _ = tx.rollback_async().await;
            Err(err)
        }
    }
}

/// Policy and telemetry decorator for pool, session, transaction, and script operations.
///
/// Pool methods `execute_async`/`fetch_async` acquire a fresh session for each configured retry attempt.
/// Session, transaction, and trusted-script methods do not retry.
/// The total-budget timer is constructed once before acquisition and checked again before each
/// statement dispatch, including after every synchronous hook in nested policy session wrappers.
/// A pre-dispatch rejection remains `Cancelled`/`Timeout` and emits no statement events.
/// Already-dispatched success wins simultaneous cancellation/deadline.
/// Other interruptions during dispatch are `WriteOutcomeUnknown`, even for fetches; authoritative
/// provider unknown-outcome errors are never replaced by cancellation/deadline or retried.
/// Dropping an in-flight observed operation emits one `WriteOutcomeUnknown` event because dispatch
/// completion cannot be established.
/// Statement events cover execution only; acquisition and transaction begin/commit/rollback
/// boundaries are not separately observed.
pub struct PolicyPool {
    inner: Arc<dyn Pool>,
    policy: Arc<PoolPolicy>,
}
impl fmt::Debug for PolicyPool {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PolicyPool")
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}
impl PolicyPool {
    /// Wraps a provider and applies the supplied defaults to operations made through this wrapper.
    pub fn new<P: Pool + 'static>(pool: P, policy: PoolPolicy) -> Self {
        Self::from_shared(Arc::new(pool), policy)
    }

    /// Wraps a shared provider trait object with per-pool policy.
    #[must_use]
    pub fn from_shared(pool: Arc<dyn Pool>, mut policy: PoolPolicy) -> Self {
        if policy.default_timeout.is_none() {
            policy.default_timeout = pool.defaults().timeout;
        }
        Self {
            inner: pool,
            policy: Arc::new(policy),
        }
    }
}

impl Pool for PolicyPool {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn dialect(&self) -> Option<Dialect> {
        self.inner.dialect()
    }

    fn driver_name(&self) -> Option<&'static str> {
        self.inner.driver_name()
    }

    fn close(&self) {
        self.inner.close();
    }

    fn wait_for_cleanup_async(&self) -> DbFuture<'_, ()> {
        self.inner.wait_for_cleanup_async()
    }

    fn defaults(&self) -> PoolDefaults {
        policy_defaults(&self.policy)
    }

    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        let inner = Arc::clone(&self.inner);
        let policy = Arc::clone(&self.policy);
        Box::pin(async move {
            let session = inner.acquire_async().await?;
            let dialect = session.dialect().or_else(|| inner.dialect());
            Ok(Box::new(PolicySession {
                session,
                policy,
                dialect,
            }) as Box<dyn Session>)
        })
    }

    fn execute_async<'a>(&'a self, sql: &'a str, mut options: QueryOptions) -> DbFuture<'a, u64> {
        let pool = Arc::clone(&self.inner);
        let policy = Arc::clone(&self.policy);
        Box::pin(async move {
            options.validate_execute()?;
            resolve_provider_timeout(&mut options, policy.default_timeout)?;
            let retry = resolve_retry(options.retry, policy.retry);
            if options.replay_safety == ReplaySafety::ExplicitlyReplaySafe
                && let RetryPolicy::Enabled {
                    policy: retry_policy,
                    retry_timeouts,
                } = retry
            {
                let Some(mut runtime) = options
                    .retry_runtime
                    .clone()
                    .or_else(|| policy.retry_runtime.clone())
                else {
                    return Err(DbError::new(ErrorKind::Unsupported));
                };
                let dispatch = RetryDispatch::for_operation(&mut runtime);
                let cancellation = Arc::clone(&dispatch.cancellation);
                let deadline = dispatch.deadline.clone();
                let attempt_state = Arc::clone(&dispatch.state);
                let mut options = options;
                options.retry_runtime = Some(runtime.clone());
                let retry_if = |error: &DbError| {
                    retry_allowed(*error, retry_timeouts, &cancellation, &deadline)
                };
                let outcome = execute_idempotent_retry(
                    retry_policy,
                    &cancellation,
                    deadline.clone(),
                    || {
                        let pool = Arc::clone(&pool);
                        let policy = Arc::clone(&policy);
                        let cancellation = Arc::clone(&cancellation);
                        let deadline = deadline.clone();
                        let attempt_state = Arc::clone(&attempt_state);
                        let options = options.clone();
                        async move {
                            attempt_state.reset();
                            deadline.check(&cancellation).await?;
                            let mut session = pool.acquire_async().await?;
                            let result = execute_observed(
                                session.as_mut(),
                                sql,
                                options,
                                Arc::clone(&policy),
                            )
                            .await;
                            drop(session);
                            result
                        }
                    },
                    retry_if,
                    || (runtime.random)(),
                    |delay| (runtime.sleep)(delay),
                )
                .await;
                drop(dispatch);
                return retry_result_with_interrupt(outcome, &attempt_state);
            }

            let mut session = pool.acquire_async().await?;
            let result = execute_observed(session.as_mut(), sql, options, policy).await;
            drop(session);
            result
        })
    }

    fn fetch_async<'a>(
        &'a self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        let pool = Arc::clone(&self.inner);
        let policy = Arc::clone(&self.policy);
        Box::pin(async move {
            let limit = match options.limit {
                LimitSetting::Inherit => policy.default_limit,
                LimitSetting::Set(limit) => limit,
            };
            options.limit = LimitSetting::Set(limit);
            resolve_provider_timeout(&mut options, policy.default_timeout)?;
            let retry = resolve_retry(options.retry, policy.retry);
            if options.replay_safety == ReplaySafety::ExplicitlyReplaySafe
                && let RetryPolicy::Enabled {
                    policy: retry_policy,
                    retry_timeouts,
                } = retry
            {
                let Some(mut runtime) = options
                    .retry_runtime
                    .clone()
                    .or_else(|| policy.retry_runtime.clone())
                else {
                    return Err(DbError::new(ErrorKind::Unsupported));
                };
                let dispatch = RetryDispatch::for_operation(&mut runtime);
                let cancellation = Arc::clone(&dispatch.cancellation);
                let deadline = dispatch.deadline.clone();
                let attempt_state = Arc::clone(&dispatch.state);
                let mut options = options;
                options.retry_runtime = Some(runtime.clone());
                let retry_if = |error: &DbError| {
                    retry_allowed(*error, retry_timeouts, &cancellation, &deadline)
                };
                let outcome = execute_idempotent_retry(
                    retry_policy,
                    &cancellation,
                    deadline.clone(),
                    || {
                        let pool = Arc::clone(&pool);
                        let policy = Arc::clone(&policy);
                        let cancellation = Arc::clone(&cancellation);
                        let deadline = deadline.clone();
                        let attempt_state = Arc::clone(&attempt_state);
                        let options = options.clone();
                        async move {
                            attempt_state.reset();
                            deadline.check(&cancellation).await?;
                            let mut session = pool.acquire_async().await?;
                            let result = fetch_observed(
                                session.as_mut(),
                                sql,
                                limit,
                                options,
                                Arc::clone(&policy),
                            )
                            .await;
                            drop(session);
                            result
                        }
                    },
                    retry_if,
                    || (runtime.random)(),
                    |delay| (runtime.sleep)(delay),
                )
                .await;
                drop(dispatch);
                return retry_result_with_interrupt(outcome, &attempt_state)
                    .map(|reader| Box::new(reader) as Box<dyn Reader + 'a>);
            }

            let mut session = pool.acquire_async().await?;
            let result = fetch_observed(session.as_mut(), sql, limit, options, policy).await;
            drop(session);
            result.map(|reader| Box::new(reader) as Box<dyn Reader + 'a>)
        })
    }
}

fn resolve_retry(setting: RetrySetting, default: RetryPolicy) -> RetryPolicy {
    match setting {
        RetrySetting::Inherit => default,
        RetrySetting::Off => RetryPolicy::Disabled,
        RetrySetting::Use(policy) => policy,
    }
}

fn retry_allowed(
    error: DbError,
    retry_timeouts: bool,
    cancellation: &Cancellation,
    deadline: &RetryDeadline,
) -> bool {
    !cancellation.is_cancelled()
        && !deadline.is_expired()
        && (matches!(
            error.kind(),
            ErrorKind::Busy | ErrorKind::Unavailable | ErrorKind::Connection
        ) || (retry_timeouts && error.kind() == ErrorKind::Timeout))
}

fn retry_result<T>(outcome: RetryOutcome<T, DbError>) -> Result<T, DbError> {
    match outcome {
        RetryOutcome::Success { value, .. } => Ok(value),
        RetryOutcome::Failure { error, .. } => Err(error),
        RetryOutcome::Cancelled { .. } => Err(DbError::new(ErrorKind::Cancelled)),
        RetryOutcome::TimedOut { .. } => Err(DbError::new(ErrorKind::Timeout)),
        // A future outcome is not proof that dispatch was effect-free, including RETURNING.
        _ => Err(DbError::new(ErrorKind::WriteOutcomeUnknown)),
    }
}

fn mutex_lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Default)]
struct RetryAttemptState {
    dispatch_in_flight: AtomicBool,
    last_error: Mutex<Option<ErrorKind>>,
    dispatch_rejection: Mutex<Option<DbError>>,
}

impl RetryAttemptState {
    fn reset(&self) {
        self.dispatch_in_flight.store(false, Ordering::Release);
        *mutex_lock(&self.last_error) = None;
        *mutex_lock(&self.dispatch_rejection) = None;
    }
}

// One pinned total-budget timer, shared by the resilience race and the SQL dispatch gate.
// Latch completion so neither consumer ever polls a completed timer again.
#[derive(Clone)]
struct RetryDeadline(Arc<Mutex<Option<RetryWait>>>);

impl RetryDeadline {
    fn new(timer: RetryWait) -> Self {
        Self(Arc::new(Mutex::new(Some(timer))))
    }

    fn is_expired(&self) -> bool {
        mutex_lock(&self.0).is_none()
    }

    async fn check(&self, cancellation: &Cancellation) -> Result<(), DbError> {
        if cancellation.is_cancelled() {
            return Err(DbError::new(ErrorKind::Cancelled));
        }
        let mut deadline = self.clone();
        let expired = poll_fn(|cx| Poll::Ready(Pin::new(&mut deadline).poll(cx).is_ready())).await;
        // Polling the caller's timer can itself make cancellation ready.
        if cancellation.is_cancelled() {
            Err(DbError::new(ErrorKind::Cancelled))
        } else if expired {
            Err(DbError::new(ErrorKind::Timeout))
        } else {
            Ok(())
        }
    }
}

impl Future for RetryDeadline {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut timer = mutex_lock(&self.0);
        if let Some(wait) = timer.as_mut() {
            if wait.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            *timer = None;
        }
        Poll::Ready(())
    }
}

struct RetryDispatch {
    deadline: RetryDeadline,
    cancellation: Arc<Cancellation>,
    state: Arc<RetryAttemptState>,
}

impl RetryDispatch {
    fn for_operation(runtime: &mut RetryRuntime) -> Arc<Self> {
        let dispatch = Arc::new(Self {
            // Construct the only timer before the first acquisition, not lazily inside a layer.
            deadline: RetryDeadline::new((runtime.timer)()),
            cancellation: Arc::clone(&runtime.cancellation),
            state: Arc::new(RetryAttemptState::default()),
        });
        runtime.dispatch = Some(Arc::downgrade(&dispatch));
        dispatch
    }

    async fn start(&self) -> Result<(), DbError> {
        // Acquisition may become ready in the engine's success probe. Check the actual timer,
        // not an expired flag that depends on the engine having polled its timer first.
        // A deeper policy layer is still preparing SQL, so no provider has been invoked yet.
        self.state
            .dispatch_in_flight
            .store(false, Ordering::Release);
        if let Err(error) = self.deadline.check(&self.cancellation).await {
            *mutex_lock(&self.state.dispatch_rejection) = Some(error);
            return Err(error);
        }
        self.state.dispatch_in_flight.store(true, Ordering::Release);
        Ok(())
    }

    fn rejection(&self) -> Option<DbError> {
        *mutex_lock(&self.state.dispatch_rejection)
    }

    fn finish(&self, result: Result<(), DbError>) {
        self.state
            .dispatch_in_flight
            .store(false, Ordering::Release);
        if let Err(error) = result {
            *mutex_lock(&self.state.last_error) = Some(error.kind());
        }
    }
}

fn retry_result_with_interrupt<T>(
    outcome: RetryOutcome<T, DbError>,
    state: &RetryAttemptState,
) -> Result<T, DbError> {
    match outcome {
        RetryOutcome::Cancelled { .. } => Err(interruption_error(state, ErrorKind::Cancelled)),
        RetryOutcome::TimedOut { .. } => Err(interruption_error(state, ErrorKind::Timeout)),
        other => retry_result(other),
    }
}

fn interruption_error(state: &RetryAttemptState, interruption: ErrorKind) -> DbError {
    // Fetch is not proof of a read: INSERT ... RETURNING can have changed the database.
    if state.dispatch_in_flight.load(Ordering::Acquire) {
        return DbError::new(ErrorKind::WriteOutcomeUnknown);
    }
    let last_error = *mutex_lock(&state.last_error);
    match last_error {
        Some(kind @ (ErrorKind::WriteOutcomeUnknown | ErrorKind::CommitOutcomeUnknown)) => {
            DbError::new(kind)
        }
        _ => DbError::new(interruption),
    }
}

/// Policy decorator that retains a pool's SQLite immediate-transaction capability.
///
/// It shares the observer, capture, timeout, and pool-operation retry implementation of
/// [`PolicyPool`]. Acquired SQLite sessions use the same observer helpers but intentionally do not
/// retry, matching ordinary policy sessions and transactions.
pub struct SqlitePolicyPool {
    inner: Arc<dyn SqlitePool>,
    policy_pool: PolicyPool,
}

impl fmt::Debug for SqlitePolicyPool {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SqlitePolicyPool")
            .field("policy", &self.policy_pool.policy)
            .finish_non_exhaustive()
    }
}

impl SqlitePolicyPool {
    /// Wraps a SQLite provider and preserves its immediate-transaction extension.
    pub fn new<P: SqlitePool + 'static>(pool: P, policy: PoolPolicy) -> Self {
        Self::from_shared(Arc::new(pool), policy)
    }

    /// Wraps a shared SQLite provider while retaining one underlying pool for both APIs.
    #[must_use]
    pub fn from_shared(inner: Arc<dyn SqlitePool>, policy: PoolPolicy) -> Self {
        let pool: Arc<dyn Pool> = inner.clone();
        Self {
            inner,
            policy_pool: PolicyPool::from_shared(pool, policy),
        }
    }
}

impl Pool for SqlitePolicyPool {
    fn capabilities(&self) -> Capabilities {
        self.policy_pool.capabilities()
    }

    fn dialect(&self) -> Option<Dialect> {
        self.policy_pool.dialect()
    }

    fn close(&self) {
        self.policy_pool.close();
    }

    fn wait_for_cleanup_async(&self) -> DbFuture<'_, ()> {
        self.policy_pool.wait_for_cleanup_async()
    }

    fn defaults(&self) -> PoolDefaults {
        self.policy_pool.defaults()
    }

    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        self.policy_pool.acquire_async()
    }

    fn execute_async<'a>(&'a self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        self.policy_pool.execute_async(sql, options)
    }

    fn fetch_async<'a>(
        &'a self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        self.policy_pool.fetch_async(sql, options)
    }
}

impl SqlitePool for SqlitePolicyPool {
    fn busy_timeout(&self) -> Duration {
        self.inner.busy_timeout()
    }

    fn acquire_sqlite_async(&self) -> DbFuture<'_, Box<dyn ImmediateTransaction>> {
        let inner = Arc::clone(&self.inner);
        let policy = Arc::clone(&self.policy_pool.policy);
        Box::pin(async move {
            let session = inner.acquire_sqlite_async().await?;
            let dialect = session.dialect().or_else(|| inner.dialect());
            Ok(Box::new(PolicySqliteSession {
                session,
                policy,
                dialect,
            }) as Box<dyn ImmediateTransaction>)
        })
    }
}

struct PolicySession {
    session: Box<dyn Session>,
    policy: Arc<PoolPolicy>,
    dialect: Option<Dialect>,
}
impl Session for PolicySession {
    fn supports_schema_session_invalidation(&self) -> bool {
        self.session.supports_schema_session_invalidation()
    }
    fn invalidate_schema_session(&mut self) {
        self.session.invalidate_schema_session();
    }
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
        self.session.preflight_trusted_script(sql)
    }
    fn as_discardable(&mut self) -> Option<&mut dyn DiscardableSession> {
        if self.session.as_discardable().is_some() {
            Some(self)
        } else {
            None
        }
    }

    fn begin_app_locked_async<'a>(
        &'a mut self,
        resource: &'a str,
        timeout: Duration,
        options: TxOptions,
    ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        let policy = Arc::clone(&self.policy);
        let fallback_dialect = self.dialect;
        Box::pin(async move {
            let transaction = self
                .session
                .begin_app_locked_async(resource, timeout, options)
                .await?;
            let dialect = transaction.dialect().or(fallback_dialect);
            Ok(Box::new(PolicyTransaction {
                transaction,
                policy,
                dialect,
            }) as Box<dyn Transaction<'a> + 'a>)
        })
    }

    fn dialect(&self) -> Option<Dialect> {
        self.dialect
    }

    fn defaults(&self) -> PoolDefaults {
        policy_defaults(&self.policy)
    }

    fn execute_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, u64> {
        Box::pin(async move {
            options.validate_execute()?;
            reject_session_retry(&options)?;
            resolve_provider_timeout(&mut options, self.policy.default_timeout)?;
            execute_observed(
                self.session.as_mut(),
                sql,
                options,
                Arc::clone(&self.policy),
            )
            .await
        })
    }

    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        Box::pin(async move {
            reject_session_retry(&options)?;
            let limit = options.resolved_limit(policy_defaults(&self.policy));
            options.limit = LimitSetting::Set(limit);
            resolve_provider_timeout(&mut options, self.policy.default_timeout)?;
            let reader = fetch_observed(
                self.session.as_mut(),
                sql,
                limit,
                options,
                Arc::clone(&self.policy),
            )
            .await?;
            Ok(Box::new(reader) as Box<dyn Reader + 'a>)
        })
    }

    fn execute_trusted_script_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, ()> {
        Box::pin(async move {
            options.validate_script()?;
            reject_session_retry(&options)?;
            resolve_provider_timeout(&mut options, self.policy.default_timeout)?;
            script_observed(
                self.session.as_mut(),
                sql,
                options,
                Arc::clone(&self.policy),
            )
            .await
        })
    }

    fn begin_async<'a>(
        &'a mut self,
        options: TxOptions,
    ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        let session = &mut self.session;
        let policy = Arc::clone(&self.policy);
        let fallback_dialect = self.dialect;
        Box::pin(async move {
            let transaction = session.begin_async(options).await?;
            let dialect = transaction.dialect().or(fallback_dialect);
            Ok(Box::new(PolicyTransaction {
                transaction,
                policy,
                dialect,
            }) as Box<dyn Transaction<'a> + 'a>)
        })
    }
}

impl DiscardableSession for PolicySession {
    fn discard(&mut self) {
        if let Some(session) = self.session.as_discardable() {
            session.discard();
        }
    }
}

struct PolicySqliteSession {
    session: Box<dyn ImmediateTransaction>,
    policy: Arc<PoolPolicy>,
    dialect: Option<Dialect>,
}

impl Session for PolicySqliteSession {
    fn supports_schema_session_invalidation(&self) -> bool {
        self.session.supports_schema_session_invalidation()
    }
    fn invalidate_schema_session(&mut self) {
        self.session.invalidate_schema_session();
    }
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
        self.session.preflight_trusted_script(sql)
    }
    fn dialect(&self) -> Option<Dialect> {
        self.dialect
    }

    fn defaults(&self) -> PoolDefaults {
        policy_defaults(&self.policy)
    }

    fn execute_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, u64> {
        Box::pin(async move {
            options.validate_execute()?;
            reject_session_retry(&options)?;
            resolve_provider_timeout(&mut options, self.policy.default_timeout)?;
            execute_observed(
                self.session.as_mut(),
                sql,
                options,
                Arc::clone(&self.policy),
            )
            .await
        })
    }

    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        Box::pin(async move {
            reject_session_retry(&options)?;
            let limit = options.resolved_limit(policy_defaults(&self.policy));
            options.limit = LimitSetting::Set(limit);
            resolve_provider_timeout(&mut options, self.policy.default_timeout)?;
            let reader = fetch_observed(
                self.session.as_mut(),
                sql,
                limit,
                options,
                Arc::clone(&self.policy),
            )
            .await?;
            Ok(Box::new(reader) as Box<dyn Reader + 'a>)
        })
    }

    fn execute_trusted_script_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, ()> {
        Box::pin(async move {
            options.validate_script()?;
            reject_session_retry(&options)?;
            resolve_provider_timeout(&mut options, self.policy.default_timeout)?;
            script_observed(
                self.session.as_mut(),
                sql,
                options,
                Arc::clone(&self.policy),
            )
            .await
        })
    }

    fn begin_async<'a>(
        &'a mut self,
        options: TxOptions,
    ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        let session = &mut self.session;
        let policy = Arc::clone(&self.policy);
        let fallback_dialect = self.dialect;
        Box::pin(async move {
            let transaction = session.begin_async(options).await?;
            let dialect = transaction.dialect().or(fallback_dialect);
            Ok(Box::new(PolicyTransaction {
                transaction,
                policy,
                dialect,
            }) as Box<dyn Transaction<'a> + 'a>)
        })
    }
}

impl ImmediateTransaction for PolicySqliteSession {
    fn begin_immediate_async<'a>(&'a mut self) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        let session = &mut self.session;
        let policy = Arc::clone(&self.policy);
        let fallback_dialect = self.dialect;
        Box::pin(async move {
            let transaction = session.begin_immediate_async().await?;
            let dialect = transaction.dialect().or(fallback_dialect);
            Ok(Box::new(PolicyTransaction {
                transaction,
                policy,
                dialect,
            }) as Box<dyn Transaction<'a> + 'a>)
        })
    }
}

struct PolicyTransaction<'session> {
    transaction: Box<dyn Transaction<'session> + 'session>,
    policy: Arc<PoolPolicy>,
    dialect: Option<Dialect>,
}
impl<'session> Transaction<'session> for PolicyTransaction<'session> {
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
        self.transaction.preflight_trusted_script(sql)
    }
    fn dialect(&self) -> Option<Dialect> {
        self.dialect
    }

    fn defaults(&self) -> PoolDefaults {
        policy_defaults(&self.policy)
    }

    fn execute_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, u64> {
        Box::pin(async move {
            options.validate_execute()?;
            reject_session_retry(&options)?;
            resolve_provider_timeout(&mut options, self.policy.default_timeout)?;
            execute_observed(
                self.transaction.as_mut(),
                sql,
                options,
                Arc::clone(&self.policy),
            )
            .await
        })
    }

    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        Box::pin(async move {
            reject_session_retry(&options)?;
            let limit = options.resolved_limit(policy_defaults(&self.policy));
            options.limit = LimitSetting::Set(limit);
            resolve_provider_timeout(&mut options, self.policy.default_timeout)?;
            let reader = fetch_observed(
                self.transaction.as_mut(),
                sql,
                limit,
                options,
                Arc::clone(&self.policy),
            )
            .await?;
            Ok(Box::new(reader) as Box<dyn Reader + 'a>)
        })
    }

    fn execute_trusted_script_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, ()> {
        Box::pin(async move {
            options.validate_script()?;
            reject_session_retry(&options)?;
            resolve_provider_timeout(&mut options, self.policy.default_timeout)?;
            script_observed(
                self.transaction.as_mut(),
                sql,
                options,
                Arc::clone(&self.policy),
            )
            .await
        })
    }

    fn commit_async(self: Box<Self>) -> DbFuture<'session, ()> {
        let transaction = self.transaction;
        transaction.commit_async()
    }

    fn savepoint_async<'a>(&'a mut self, name: &'a str) -> DbFuture<'a, ()> {
        self.transaction.savepoint_async(name)
    }

    fn release_savepoint_async<'a>(&'a mut self, name: &'a str) -> DbFuture<'a, ()> {
        self.transaction.release_savepoint_async(name)
    }

    fn rollback_to_savepoint_async<'a>(&'a mut self, name: &'a str) -> DbFuture<'a, ()> {
        self.transaction.rollback_to_savepoint_async(name)
    }

    fn poison(&mut self) {
        self.transaction.poison();
    }

    fn rollback_async(self: Box<Self>) -> DbFuture<'session, ()> {
        let transaction = self.transaction;
        transaction.rollback_async()
    }
}

fn resolve_setting(setting: QuerySetting, pool_default: bool) -> bool {
    match setting {
        QuerySetting::Inherit => pool_default,
        QuerySetting::Off => false,
        QuerySetting::On => true,
    }
}

fn captured_sql(sql: &str, policy: &PoolPolicy, options: &QueryOptions) -> Option<String> {
    if !resolve_setting(options.sql_capture, policy.sql_capture_enabled)
        || !resolve_setting(options.telemetry, policy.telemetry_enabled)
    {
        return None;
    }
    policy.observer.as_ref()?;
    let hook = options.sql_hook.as_ref().or(policy.sql_hook.as_ref());
    match hook {
        Some(hook) => {
            contain_callback_panic(catch_unwind(AssertUnwindSafe(|| hook(sql)))).flatten()
        }
        None => Some(sql.to_owned()),
    }
}

fn contain_callback_panic<T>(result: Result<T, Box<dyn std::any::Any + Send>>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(payload) => {
            // Try dropping the panic payload inside a nested catch_unwind so benign hooks do not
            // leak memory on repeated panics, while still preventing a double-panic unwind.
            if let Err(nested) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
                std::mem::forget(nested);
            }
            None
        }
    }
}

fn emit(
    operation: Operation,
    started: Instant,
    result: Result<(), DbError>,
    sql: Option<String>,
    policy: &PoolPolicy,
    telemetry_setting: QuerySetting,
) {
    if !resolve_setting(telemetry_setting, policy.telemetry_enabled) {
        return;
    }
    let Some(observer) = &policy.observer else {
        return;
    };
    let outcome = match result {
        Ok(()) => TelemetryOutcome::Success,
        Err(error) => TelemetryOutcome::Error(error.kind()),
    };
    let event = DbEvent {
        operation,
        duration: started.elapsed(),
        outcome,
        sql,
    };
    let _ = contain_callback_panic(catch_unwind(AssertUnwindSafe(|| observer(&event))));
}

struct ObservationGuard {
    operation: Operation,
    started: Instant,
    captured: Option<String>,
    policy: Arc<PoolPolicy>,
    telemetry: QuerySetting,
    active: bool,
}

impl ObservationGuard {
    fn new(
        operation: Operation,
        started: Instant,
        captured: Option<String>,
        policy: Arc<PoolPolicy>,
        telemetry: QuerySetting,
    ) -> Self {
        Self {
            operation,
            started,
            captured,
            policy,
            telemetry,
            active: true,
        }
    }

    fn finish(&mut self, result: Result<(), DbError>) {
        if self.active {
            self.active = false;
            emit(
                self.operation,
                self.started,
                result,
                self.captured.take(),
                &self.policy,
                self.telemetry,
            );
        }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for ObservationGuard {
    fn drop(&mut self) {
        if self.active {
            self.finish(Err(DbError::new(ErrorKind::WriteOutcomeUnknown)));
        }
    }
}

trait StatementExecutor: Send {
    fn execute_statement<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, u64>;
    fn fetch_statement<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>>;
    fn execute_script<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, ()>;
}
impl StatementExecutor for dyn Session + '_ {
    fn execute_statement<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, u64> {
        self.execute_async(sql, options)
    }
    fn fetch_statement<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        self.fetch_async(sql, options)
    }
    fn execute_script<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, ()> {
        self.execute_trusted_script_async(sql, options)
    }
}
impl StatementExecutor for dyn ImmediateTransaction + '_ {
    fn execute_statement<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, u64> {
        self.execute_async(sql, options)
    }
    fn fetch_statement<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        self.fetch_async(sql, options)
    }
    fn execute_script<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, ()> {
        self.execute_trusted_script_async(sql, options)
    }
}
impl StatementExecutor for dyn Transaction<'_> + '_ {
    fn execute_statement<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, u64> {
        self.execute_async(sql, options)
    }
    fn fetch_statement<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        self.fetch_async(sql, options)
    }
    fn execute_script<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, ()> {
        self.execute_trusted_script_async(sql, options)
    }
}

fn script_observed<'a, S: StatementExecutor + ?Sized>(
    session: &'a mut S,
    sql: &'a str,
    mut query_options: QueryOptions,
    policy: Arc<PoolPolicy>,
) -> DbFuture<'a, ()> {
    Box::pin(async move {
        let captured = captured_sql(sql, &policy, &query_options);
        let started = Instant::now();
        let mut observation = ObservationGuard::new(
            Operation::Execute,
            started,
            captured,
            Arc::clone(&policy),
            query_options.telemetry,
        );
        query_options.policy_applied = true;
        let result = session.execute_script(sql, query_options).await;
        let observer_result = match &result {
            Ok(()) => Ok(()),
            Err(error) => Err(DbError::new(error.kind())),
        };
        observation.finish(observer_result);
        result
    })
}

fn operation_dispatch(options: &QueryOptions) -> Option<Arc<RetryDispatch>> {
    options.retry_runtime.as_ref()?.dispatch.as_ref()?.upgrade()
}

fn execute_observed<'a, S: StatementExecutor + ?Sized>(
    session: &'a mut S,
    sql: &'a str,
    mut options: QueryOptions,
    policy: Arc<PoolPolicy>,
) -> DbFuture<'a, u64> {
    Box::pin(async move {
        let dispatch = operation_dispatch(&options);
        let captured = captured_sql(sql, &policy, &options);
        if let Some(dispatch) = &dispatch {
            dispatch.start().await?;
        }
        let started = Instant::now();
        let mut observation = ObservationGuard::new(
            Operation::Execute,
            started,
            captured,
            Arc::clone(&policy),
            options.telemetry,
        );
        options.policy_applied = true;
        let result = session.execute_statement(sql, options).await;
        // An inner hook can stop this operation before reaching the provider. Preserve that
        // rejection through every outer wrapper: it is neither a write nor a statement event.
        if let Some(error) = dispatch.as_ref().and_then(|dispatch| dispatch.rejection()) {
            observation.disarm();
            return Err(error);
        }
        let result = result.map_err(normalize_write_outcome);
        if let Some(dispatch) = &dispatch {
            dispatch.finish(result.as_ref().map(|_| ()).map_err(|error| *error));
        }
        observation.finish(result.as_ref().map(|_| ()).map_err(|error| *error));
        result
    })
}

fn normalize_write_outcome(error: DbError) -> DbError {
    match error.kind() {
        ErrorKind::Connection | ErrorKind::Timeout | ErrorKind::Cancelled => {
            error.with_kind(ErrorKind::WriteOutcomeUnknown)
        }
        _ => error,
    }
}

async fn collect_sets(reader: &mut dyn Reader, limit: RowLimit) -> Result<Vec<Vec<Row>>, DbError> {
    let mut sets = Vec::new();
    let mut rows = 0usize;
    let mut bytes = 0usize;
    loop {
        let mut set = Vec::new();
        while let Some(row) = reader.next_row_async().await? {
            if rows == limit.rows() || row.len() > limit.max_columns() {
                return Err(DbError::new(ErrorKind::Overflow));
            }
            let size = row.encoded_bytes()?;
            bytes = bytes
                .checked_add(size)
                .ok_or_else(|| DbError::new(ErrorKind::Overflow))?;
            if bytes > limit.bytes() {
                return Err(DbError::new(ErrorKind::Overflow));
            }
            rows = rows
                .checked_add(1)
                .ok_or_else(|| DbError::new(ErrorKind::Overflow))?;
            set.push(row);
        }
        sets.push(set);
        if !reader.has_next_set_async().await? {
            break;
        }
        if sets.len() == limit.max_sets() {
            return Err(DbError::new(ErrorKind::Overflow));
        }
    }
    reader.finish_async().await?;
    Ok(sets)
}

fn fetch_observed<'a, S: StatementExecutor + ?Sized>(
    session: &'a mut S,
    sql: &'a str,
    limit: RowLimit,
    mut options: QueryOptions,
    policy: Arc<PoolPolicy>,
) -> DbFuture<'a, BufferedReader> {
    Box::pin(async move {
        let dispatch = operation_dispatch(&options);
        let captured = captured_sql(sql, &policy, &options);
        if let Some(dispatch) = &dispatch {
            dispatch.start().await?;
        }
        let started = Instant::now();
        let mut observation = ObservationGuard::new(
            Operation::Fetch,
            started,
            captured,
            Arc::clone(&policy),
            options.telemetry,
        );
        let result = async {
            options.policy_applied = true;
            let mut reader = session.fetch_statement(sql, options).await?;
            collect_sets(reader.as_mut(), limit).await
        }
        .await;
        if let Some(error) = dispatch.as_ref().and_then(|dispatch| dispatch.rejection()) {
            observation.disarm();
            return Err(error);
        }
        if let Some(dispatch) = &dispatch {
            dispatch.finish(result.as_ref().map(|_| ()).map_err(|error| *error));
        }
        observation.finish(result.as_ref().map(|_| ()).map_err(|error| *error));
        result.map(BufferedReader::from_sets)
    })
}

#[cfg(test)]
mod error_metadata_tests {
    use super::{
        Cancellation, ConstraintKind, DbError, Dialect, DriverCode, ErrorKind,
        InvalidArgumentReason, RetryDeadline, RetryWait, SqlState, normalize_write_outcome,
        retry_allowed,
    };

    #[test]
    fn sqlstate_validation_and_accessors() {
        let state = SqlState::from_ascii("57P01").expect("valid sqlstate");
        assert_eq!(state.as_str(), "57P01");
        assert_eq!(state.class(), "57");
        assert_eq!(state.bytes(), *b"57P01");
        assert_eq!(state.to_string(), "57P01");
        assert_eq!(
            "40001".parse::<SqlState>().ok(),
            SqlState::from_ascii("40001")
        );

        for invalid in ["", "4000", "400010", "40 01", "40-01", "40P0!"] {
            assert_eq!(SqlState::from_ascii(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn driver_code_validation_rejects_freeform_text() {
        let numeric = DriverCode::numeric(40613);
        assert_eq!(numeric.as_i64(), Some(40613));
        assert_eq!(numeric.as_str(), None);
        assert!(numeric.matches_i64(40613));
        assert!(!numeric.matches_str("40613"));
        assert_eq!(numeric.to_string(), "40613");

        let symbolic = DriverCode::from_ascii("SQLITE_BUSY").expect("valid code");
        assert_eq!(symbolic.as_i64(), None);
        assert_eq!(symbolic.as_str(), Some("SQLITE_BUSY"));
        assert!(symbolic.matches_str("SQLITE_BUSY"));
        assert_eq!(symbolic.to_string(), "SQLITE_BUSY");

        assert!(DriverCode::from_ascii("tx.aborted-1_2").is_some());
        for invalid in [
            "",
            "contains space",
            "user=secret:detail",
            "way_too_long_driver_code_25",
        ] {
            assert_eq!(DriverCode::from_ascii(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn db_error_metadata_preserves_through_kind_transitions() {
        let sqlstate = SqlState::from_ascii("40001").expect("sqlstate");
        let base = DbError::new(ErrorKind::Connection)
            .with_dialect(Dialect::Postgres)
            .with_numeric_code(1205)
            .with_sqlstate(sqlstate);
        assert_eq!(base.driver(), Some("postgres"));
        assert_eq!(base.numeric_code(), Some(1205));
        assert_eq!(base.sqlstate(), Some(sqlstate));
        assert!(!base.is_outcome_unknown());
        assert!(base.is_transient_hint());
        assert_eq!(
            base.to_string(),
            "database operation failed (Connection, driver=postgres, code=1205, sqlstate=40001)"
        );

        let unknown = normalize_write_outcome(base);
        assert_eq!(unknown.kind(), ErrorKind::WriteOutcomeUnknown);
        assert!(unknown.is_outcome_unknown());
        assert!(!unknown.is_transient_hint());
        assert_eq!(unknown.driver(), Some("postgres"));
        assert_eq!(unknown.numeric_code(), Some(1205));
        assert_eq!(unknown.sqlstate(), Some(sqlstate));

        let constraint = DbError::constraint(ConstraintKind::Unique)
            .with_driver("mssql")
            .with_numeric_code(2627);
        assert_eq!(constraint.constraint_kind(), Some(ConstraintKind::Unique));
        let converted = constraint.with_kind(ErrorKind::Server);
        assert_eq!(converted.constraint_kind(), None);
        assert_eq!(converted.driver(), Some("mssql"));
        assert_eq!(converted.numeric_code(), Some(2627));

        let invalid = DbError::invalid(InvalidArgumentReason::InvalidIdentifier);
        assert_eq!(
            invalid.reason(),
            Some(InvalidArgumentReason::InvalidIdentifier)
        );
        assert_eq!(invalid.with_kind(ErrorKind::Server).reason(), None);
    }

    #[test]
    fn retry_allowed_accepts_unavailable_and_rejects_auth_or_server() {
        let cancellation = Cancellation::new();
        let pending: RetryWait = Box::pin(std::future::pending());
        let deadline = RetryDeadline::new(pending);

        assert!(retry_allowed(
            DbError::new(ErrorKind::Unavailable),
            false,
            &cancellation,
            &deadline,
        ));
        assert!(retry_allowed(
            DbError::new(ErrorKind::Busy),
            false,
            &cancellation,
            &deadline,
        ));
        assert!(retry_allowed(
            DbError::new(ErrorKind::Connection),
            false,
            &cancellation,
            &deadline,
        ));
        assert!(!retry_allowed(
            DbError::new(ErrorKind::Timeout),
            false,
            &cancellation,
            &deadline,
        ));
        assert!(retry_allowed(
            DbError::new(ErrorKind::Timeout),
            true,
            &cancellation,
            &deadline,
        ));
        assert!(!retry_allowed(
            DbError::new(ErrorKind::Authentication),
            true,
            &cancellation,
            &deadline,
        ));
        assert!(!retry_allowed(
            DbError::new(ErrorKind::Server),
            true,
            &cancellation,
            &deadline,
        ));
        assert!(!retry_allowed(
            DbError::new(ErrorKind::WriteOutcomeUnknown),
            true,
            &cancellation,
            &deadline,
        ));
    }
}

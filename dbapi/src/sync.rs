//! Native synchronous counterparts to the asynchronous traits.
//!
//! These traits reuse [`Row`], [`RowLimit`], [`DbError`], and every option type from the
//! asynchronous contract. They contain no runtime, executor, or worker thread. A provider that is
//! natively blocking can implement them directly; a provider whose driver is asynchronous should
//! be used through `crate::blocking::BlockingPool` (feature `blocking`) or another adapter that
//! owns an executor. The [`paging`] submodule adds blocking page/row iterators and the synchronous
//! multi-request source pager over these reader contracts.
//!
//! Synchronous methods deliberately keep their unsuffixed names (`execute`, `fetch`, `next_row`,
//! and so on). Asynchronous methods use the `_async` suffix where both traits need to coexist on
//! one provider type; that naming rule does not change this module's public names. `capabilities`
//! is synchronous in both pool traits, so qualify it as [`Pool::capabilities`] or
//! [`crate::Pool::capabilities`] when both traits are in scope.
//!
//! The lifecycle rules are the same as the asynchronous reader:
//!
//! - [`Reader::next_row`] yields rows from the current result set.
//! - [`Reader::has_next_set`] advances, discarding unread rows in the current set.
//! - [`Reader::finish`] drains the whole batch and surfaces a later statement error.
//! - Dropping an unfinished reader must discard the connection when unread provider results are
//!   still attached. A reader over an already-materialized batch has nothing to discard.
//!
//! A native synchronous provider may stream from the driver. An adapter over asynchronous traits
//! must not drive a future by blocking inside an async-runtime thread; see
//! `crate::blocking` for that rule and the dedicated-worker implementation.

use std::collections::VecDeque;
use std::fmt;
use std::time::Duration;

pub mod paging;

use super::{
    Capabilities, DbError, Dialect, ErrorKind, FromRow, FromValue, QueryOptions, QuerySetting,
    ReplaySafety, Row, RowLimit, TimeoutSetting, TxOptions, Value, query,
};

/// A statement's bounded result sets, consumed synchronously row by row.
///
/// A reader is not proof of a read: statements such as `INSERT ... RETURNING` can write. See the
/// module documentation for the lifecycle rules shared with the asynchronous reader.
pub trait Reader: Send {
    /// Returns the next row in the current result set, or `None` at the set's end.
    ///
    /// # Errors
    /// Returns a sanitized provider error. After an error the reader is finished; further calls
    /// return `None` or the same error.
    fn next_row(&mut self) -> Result<Option<Row>, DbError>;

    /// Advances to the next result set, discarding any unread rows in the current one.
    ///
    /// Returns `true` when a next set is current, or `false` at the end of the batch. A single-set
    /// provider returns `false`; it must not fabricate result boundaries.
    ///
    /// # Errors
    /// Returns a sanitized provider error while draining or advancing.
    fn has_next_set(&mut self) -> Result<bool, DbError>;

    /// Drains and discards every remaining row and result set.
    ///
    /// The reader is finished afterwards. A provider with unread results must give dropping the
    /// reader the same cleanup effect on the connection, but dropping cannot report a later
    /// statement error.
    ///
    /// # Errors
    /// Returns the first sanitized error encountered while draining.
    fn finish(&mut self) -> Result<(), DbError>;

    /// Drains every result set and returns the owned rows, flattening set boundaries.
    ///
    /// This is a convenience for callers that want the whole bounded batch. It does not add a
    /// limit of its own; providers apply the [`RowLimit`] supplied to `fetch`. Use
    /// [`Reader::read_sets`] when boundaries matter.
    ///
    /// # Errors
    /// Returns the first sanitized error encountered while reading or draining.
    fn read_all(&mut self) -> Result<Vec<Row>, DbError> {
        Ok(self.read_sets()?.into_iter().flatten().collect())
    }

    /// Drains every result set and returns the rows grouped by set, including empty sets.
    ///
    /// This is a convenience for callers that want the whole bounded batch without losing
    /// boundaries. It does not add a limit of its own; providers apply the [`RowLimit`] supplied to
    /// `fetch`.
    ///
    /// # Errors
    /// Returns the first sanitized error encountered while reading or draining.
    fn read_sets(&mut self) -> Result<Vec<Vec<Row>>, DbError> {
        let mut sets = Vec::new();
        loop {
            let mut set = Vec::new();
            while let Some(row) = self.next_row()? {
                set.push(row);
            }
            sets.push(set);
            if !self.has_next_set()? {
                break;
            }
        }
        self.finish()?;
        Ok(sets)
    }
}

/// A synchronous reader over an already-materialized batch, preserving result-set boundaries.
///
/// Providers and wrappers that materialize the bounded batch before returning use this. It has no
/// unread wire results, so `finish` and `has_next_set` only discard the in-memory rows. Empty sets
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
    fn next_row(&mut self) -> Result<Option<Row>, DbError> {
        if self.done {
            return Ok(None);
        }
        Ok(self.sets.front_mut().and_then(VecDeque::pop_front))
    }

    fn has_next_set(&mut self) -> Result<bool, DbError> {
        if self.done {
            return Ok(false);
        }
        self.sets.pop_front();
        let more = !self.sets.is_empty();
        if !more {
            self.done = true;
        }
        Ok(more)
    }

    fn finish(&mut self) -> Result<(), DbError> {
        self.sets.clear();
        self.done = true;
        Ok(())
    }
}

/// A pool able to acquire exclusive synchronous sessions and report truthful capabilities.
pub trait Pool: Send + Sync {
    /// Returns capabilities for this provider/configuration.
    fn capabilities(&self) -> Capabilities;
    /// Returns the provider's SQL dialect, if known.
    fn dialect(&self) -> Option<Dialect> {
        None
    }
    /// Closes the pool and rejects new acquisitions. Idempotent.
    fn close(&self) {}
    /// Returns defaults used for inherited query settings.
    fn defaults(&self) -> super::PoolDefaults {
        super::PoolDefaults::default()
    }

    /// Acquires one exclusive session; the caller must drop it to release it.
    ///
    /// # Errors
    /// Returns a sanitized provider error.
    fn acquire(&self) -> Result<Box<dyn Session>, DbError>;

    /// Executes one statement through a newly acquired session with per-query policy overrides.
    /// Overrides must reject an explicit fetch limit before dispatch.
    ///
    /// # Errors
    /// Returns a sanitized provider error.
    fn execute(&self, sql: &str, mut options: QueryOptions) -> Result<u64, DbError> {
        options.validate_execute()?;
        super::reject_unhandled_pool_options(&options)?;
        super::resolve_provider_timeout(&mut options, self.defaults().timeout)?;
        let mut session = self.acquire()?;
        session.execute(sql, options)
    }

    /// Fetches one bounded batch through a newly acquired session using default options.
    ///
    /// The default implementation drains the batch and returns a reader over owned rows, because
    /// the acquired session cannot outlive this call. A provider may override it with a reader
    /// that owns its connection.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch(&self, sql: &str, mut options: QueryOptions) -> Result<Box<dyn Reader + '_>, DbError> {
        super::reject_unhandled_pool_options(&options)?;
        let limit = options.resolved_limit(self.defaults());
        options.limit = super::LimitSetting::Set(limit);
        super::resolve_provider_timeout(&mut options, self.defaults().timeout)?;
        let mut session = self.acquire()?;
        let mut reader = session.fetch(sql, options)?;
        let sets = collect_sets(reader.as_mut(), limit)?;
        Ok(Box::new(BufferedReader::from_sets(sets)))
    }

    /// Fetches and drains the whole bounded batch using default options.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_all(&self, sql: &str, options: QueryOptions) -> Result<Vec<Row>, DbError> {
        let limit = options.resolved_limit(self.defaults());
        let mut reader = self.fetch(sql, options)?;
        let sets = collect_sets(reader.as_mut(), limit)?;
        Ok(sets.into_iter().flatten().collect())
    }

    /// Fetches at most the first row of the first result set, then drains the full batch.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_first(&self, sql: &str, options: QueryOptions) -> Result<Option<Row>, DbError> {
        let mut reader = self.fetch(sql, options)?;
        let first = reader.next_row()?;
        reader.finish()?;
        Ok(first)
    }

    /// Fetches a statement whose first result set must contain exactly one row.
    ///
    /// Remaining rows and later result sets are drained before returning. A later error wins over
    /// the cardinality result.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, or a sanitized provider error found while reading.
    fn fetch_one(&self, sql: &str, options: QueryOptions) -> Result<Row, DbError> {
        let mut reader = self.fetch(sql, options)?;
        let first = reader.next_row()?;
        let more = reader.next_row()?.is_some();
        reader.finish()?;
        match first {
            None => Err(row_cardinality_error(false)),
            Some(_) if more => Err(row_cardinality_error(true)),
            Some(row) => Ok(row),
        }
    }

    /// Fetches exactly one row and returns its first column.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing` when the row has no columns, or a sanitized
    /// provider error found while reading.
    fn fetch_scalar(&self, sql: &str, options: QueryOptions) -> Result<Value, DbError> {
        let row = self.fetch_one(sql, options)?;
        row.value_at(0)
    }

    /// Fetches exactly one row and converts its first column to `T`.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, `TypeMismatch`/`Decode`, or a sanitized
    /// provider error found while reading.
    fn fetch_scalar_as<T: FromValue>(&self, sql: &str, options: QueryOptions) -> Result<T, DbError>
    where
        Self: Sized,
    {
        let value = self.fetch_scalar(sql, options)?;
        T::from_value(&value)
    }
}

/// An exclusively borrowed synchronous database session.
pub trait Session: Send {
    /// Returns the provider's SQL dialect, if known.
    fn dialect(&self) -> Option<Dialect> {
        None
    }

    /// Defaults inherited by this session.
    fn defaults(&self) -> super::PoolDefaults {
        super::PoolDefaults::default()
    }
    /// Executes one positional-parameter statement; parameters follow placeholder order, with no
    /// SQL rewriting. Providers reject placeholder/parameter count mismatches and explicit fetch
    /// limits before dispatch. Inherited fetch limits are permitted.
    ///
    /// # Errors
    /// Returns a sanitized provider error.
    fn execute(&mut self, sql: &str, options: QueryOptions) -> Result<u64, DbError>;

    /// Fetches one bounded batch as a reader.
    ///
    /// The reader may borrow this session until it is finished or dropped; a provider that
    /// materializes the batch may release the session earlier. The limit applies to the whole
    /// batch; providers that support multiple result sets count rows and bytes across sets.
    ///
    /// # Errors
    /// Returns a sanitized provider error.
    fn fetch(&mut self, sql: &str, options: QueryOptions) -> Result<Box<dyn Reader + '_>, DbError>;

    /// Fetches and drains the whole bounded batch.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_all(&mut self, sql: &str, options: QueryOptions) -> Result<Vec<Row>, DbError> {
        let limit = options.resolved_limit(self.defaults());
        let mut reader = self.fetch(sql, options)?;
        let sets = collect_sets(reader.as_mut(), limit)?;
        Ok(sets.into_iter().flatten().collect())
    }

    /// Fetches at most the first row of the first result set, then drains the full batch.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_first(&mut self, sql: &str, options: QueryOptions) -> Result<Option<Row>, DbError> {
        let mut reader = self.fetch(sql, options)?;
        let first = reader.next_row()?;
        reader.finish()?;
        Ok(first)
    }

    /// Fetches a statement whose first result set must contain exactly one row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, or a sanitized provider error found while reading.
    fn fetch_one(&mut self, sql: &str, options: QueryOptions) -> Result<Row, DbError> {
        let mut reader = self.fetch(sql, options)?;
        let first = reader.next_row()?;
        let more = reader.next_row()?.is_some();
        reader.finish()?;
        match first {
            None => Err(row_cardinality_error(false)),
            Some(_) if more => Err(row_cardinality_error(true)),
            Some(row) => Ok(row),
        }
    }

    /// Fetches exactly one row and returns its first column.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing` when the row has no columns, or a sanitized
    /// provider error found while reading.
    fn fetch_scalar(&mut self, sql: &str, options: QueryOptions) -> Result<Value, DbError> {
        let row = self.fetch_one(sql, options)?;
        row.value_at(0)
    }

    /// Fetches exactly one row and converts its first column to `T`.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, `TypeMismatch`/`Decode`, or a sanitized
    /// provider error found while reading.
    fn fetch_scalar_as<T: FromValue>(
        &mut self,
        sql: &str,
        options: QueryOptions,
    ) -> Result<T, DbError>
    where
        Self: Sized,
    {
        let value = self.fetch_scalar(sql, options)?;
        T::from_value(&value)
    }

    /// Executes a multi-statement unparameterized script. Input must be trusted; scripts must not
    /// manage transactions. An interrupted operation requires provider cleanup before session use.
    ///
    /// # Errors
    /// Returns a sanitized provider error.
    fn execute_trusted_script(&mut self, sql: &str, options: QueryOptions) -> Result<(), DbError>;

    /// Begins an interactive transaction on this same session.
    ///
    /// Unsupported requested options fail before dispatch. If the transaction handle is dropped
    /// without commit or rollback, the provider must complete rollback or discard the connection
    /// before reuse.
    ///
    /// # Errors
    /// Returns a sanitized provider error.
    fn begin(&mut self, options: TxOptions) -> Result<Box<dyn Transaction<'_> + '_>, DbError>;
}

/// A synchronous transaction that exclusively borrows its session until consumed or dropped.
///
/// Dropping without commit or rollback must not leave a connection reusable while a transaction
/// may remain open. The provider must complete rollback or discard that connection before allowing
/// reuse. A dispatched commit with unconfirmed success is [`ErrorKind::CommitOutcomeUnknown`], not
/// a rollback.
pub trait Transaction<'session>: Send {
    /// Returns the provider's SQL dialect, if known.
    fn dialect(&self) -> Option<Dialect> {
        None
    }

    /// Defaults inherited by this transaction.
    fn defaults(&self) -> super::PoolDefaults {
        super::PoolDefaults::default()
    }
    /// Executes one statement with positional parameters in slice order, without SQL rewriting.
    /// Providers reject an explicit fetch limit before dispatch; inherited limits are permitted.
    ///
    /// # Errors
    /// Returns a sanitized provider error.
    fn execute(&mut self, sql: &str, options: QueryOptions) -> Result<u64, DbError>;

    /// Fetches one bounded batch as a reader.
    ///
    /// # Errors
    /// Returns a sanitized provider error.
    fn fetch(&mut self, sql: &str, options: QueryOptions) -> Result<Box<dyn Reader + '_>, DbError>;

    /// Fetches and drains the whole bounded batch.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_all(&mut self, sql: &str, options: QueryOptions) -> Result<Vec<Row>, DbError> {
        let limit = options.resolved_limit(self.defaults());
        let mut reader = self.fetch(sql, options)?;
        let sets = collect_sets(reader.as_mut(), limit)?;
        Ok(sets.into_iter().flatten().collect())
    }

    /// Fetches at most the first row of the first result set, then drains the full batch.
    ///
    /// # Errors
    /// Returns a sanitized provider error, including one found after the first row.
    fn fetch_first(&mut self, sql: &str, options: QueryOptions) -> Result<Option<Row>, DbError> {
        let mut reader = self.fetch(sql, options)?;
        let first = reader.next_row()?;
        reader.finish()?;
        Ok(first)
    }

    /// Fetches a statement whose first result set must contain exactly one row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, or a sanitized provider error found while reading.
    fn fetch_one(&mut self, sql: &str, options: QueryOptions) -> Result<Row, DbError> {
        let mut reader = self.fetch(sql, options)?;
        let first = reader.next_row()?;
        let more = reader.next_row()?.is_some();
        reader.finish()?;
        match first {
            None => Err(row_cardinality_error(false)),
            Some(_) if more => Err(row_cardinality_error(true)),
            Some(row) => Ok(row),
        }
    }

    /// Fetches exactly one row and returns its first column.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing` when the row has no columns, or a sanitized
    /// provider error found while reading.
    fn fetch_scalar(&mut self, sql: &str, options: QueryOptions) -> Result<Value, DbError> {
        let row = self.fetch_one(sql, options)?;
        row.value_at(0)
    }

    /// Fetches exactly one row and converts its first column to `T`.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, `TypeMismatch`/`Decode`, or a sanitized
    /// provider error found while reading.
    fn fetch_scalar_as<T: FromValue>(
        &mut self,
        sql: &str,
        options: QueryOptions,
    ) -> Result<T, DbError>
    where
        Self: Sized,
    {
        let value = self.fetch_scalar(sql, options)?;
        T::from_value(&value)
    }

    /// Executes a trusted multi-statement script that must not manage transactions.
    ///
    /// # Errors
    /// Returns a sanitized provider error.
    fn execute_trusted_script(&mut self, sql: &str, options: QueryOptions) -> Result<(), DbError>;

    /// Creates a named SQL savepoint inside this transaction (fails closed with `Unsupported` when
    /// savepoints are unavailable).
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] or a sanitized provider error.
    fn savepoint(&mut self, _name: &str) -> Result<(), DbError> {
        Err(DbError::new(ErrorKind::Unsupported))
    }

    /// Releases a previously created SQL savepoint inside this transaction.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] or a sanitized provider error.
    fn release_savepoint(&mut self, _name: &str) -> Result<(), DbError> {
        Err(DbError::new(ErrorKind::Unsupported))
    }

    /// Rolls back changes since the named SQL savepoint inside this transaction.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] or a sanitized provider error.
    fn rollback_to_savepoint(&mut self, _name: &str) -> Result<(), DbError> {
        Err(DbError::new(ErrorKind::Unsupported))
    }

    /// Marks this transaction unusable so subsequent operations and commits fail closed and
    /// discard the underlying physical connection instead of committing abandoned savepoint work.
    fn poison(&mut self) {}

    /// Commits and consumes this transaction.
    ///
    /// The provider must establish transaction closure and cleanup or discard the connection
    /// before reuse. If commit was dispatched but success is unknown, return
    /// [`ErrorKind::CommitOutcomeUnknown`]; this does not imply rollback.
    ///
    /// # Errors
    /// Returns a sanitized provider error.
    fn commit(self: Box<Self>) -> Result<(), DbError>;

    /// Rolls back and consumes this transaction.
    ///
    /// The provider must finish rollback or discard the connection before reuse; it must never
    /// leave a possibly active connection reusable.
    ///
    /// # Errors
    /// Returns a sanitized provider error.
    fn rollback(self: Box<Self>) -> Result<(), DbError>;
}

fn row_cardinality_error(more_than_one: bool) -> DbError {
    DbError::new(if more_than_one {
        ErrorKind::TooManyRows
    } else {
        ErrorKind::NoRows
    })
}

fn collect_sets(reader: &mut dyn Reader, limit: RowLimit) -> Result<Vec<Vec<Row>>, DbError> {
    let mut sets = Vec::new();
    let mut rows = 0usize;
    let mut bytes = 0usize;
    loop {
        let mut set = Vec::new();
        while let Some(row) = reader.next_row()? {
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
        if !reader.has_next_set()? {
            break;
        }
        if sets.len() == limit.max_sets() {
            return Err(DbError::new(ErrorKind::Overflow));
        }
    }
    reader.finish()?;
    Ok(sets)
}

macro_rules! sync_runner_decode_methods {
    ($target:ident) => {
        /// Renders, fetches, and decodes the first column of the single required row as `V`.
        ///
        /// # Errors
        /// Returns `NoRows`, `TooManyRows`, `Missing`, `TypeMismatch`/`Decode`, rendering, or provider errors.
        pub fn scalar_as<V: FromValue>(self) -> Result<V, DbError> {
            let value = self.scalar()?;
            V::from_value(&value)
        }

        /// Renders, fetches all bounded rows, and decodes each row as `T`.
        ///
        /// # Errors
        /// Returns rendering, unsupported-dialect, overflow, decode, or provider errors.
        pub fn all_as<T: FromRow>(self) -> Result<Vec<T>, DbError> {
            Row::decode_all(&self.all()?)
        }

        /// Renders, fetches at most the first row, and decodes it as `T`.
        ///
        /// # Errors
        /// Returns rendering, unsupported-dialect, overflow, decode, or provider errors.
        pub fn first_as<T: FromRow>(self) -> Result<Option<T>, DbError> {
            match self.first()? {
                Some(row) => row.decode::<T>().map(Some),
                None => Ok(None),
            }
        }

        /// Renders, fetches the single required row, and decodes it as `T`.
        ///
        /// # Errors
        /// Returns `NoRows`, `TooManyRows`, decode, rendering, or provider errors.
        pub fn one_as<T: FromRow>(self) -> Result<T, DbError> {
            self.one()?.decode::<T>()
        }

        /// Returns `true` if the query yields at least one row.
        ///
        /// # Errors
        /// Returns rendering, unsupported-dialect, overflow, or provider errors.
        pub fn exists(self) -> Result<bool, DbError> {
            let (sql, options) = self
                .config
                .build_exists(self.$target.dialect(), self.query)?;
            Ok(self.$target.fetch_first(&sql, options)?.is_some())
        }
    };
}

/// Fluent runner for executing a [`query::Query`] through a synchronous [`Pool`].
#[must_use = "a query runner does nothing unless .execute(), .all(), .first(), .one(), .scalar(), or .scalar_as() is called"]
pub struct PoolQueryRunner<'a, 'q> {
    pool: &'a dyn Pool,
    query: &'q dyn query::Query,
    config: super::QueryRunnerConfig,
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
            config: super::QueryRunnerConfig::default(),
        }
    }

    super::runner_config_methods!();

    /// Renders and executes the statement, returning affected rows.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, validation, or provider errors.
    pub fn execute(self) -> Result<u64, DbError> {
        let (sql, options) = self.config.build(self.pool.dialect(), self.query)?;
        self.pool.execute(&sql, options)
    }

    /// Renders and fetches all bounded rows.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub fn all(self) -> Result<Vec<Row>, DbError> {
        let (sql, options) = self.config.build(self.pool.dialect(), self.query)?;
        self.pool.fetch_all(&sql, options)
    }

    /// Renders and fetches at most the first row.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub fn first(self) -> Result<Option<Row>, DbError> {
        let (sql, options) = self.config.build_first(self.pool.dialect(), self.query)?;
        self.pool.fetch_first(&sql, options)
    }

    /// Renders and fetches the single required row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, rendering, or provider errors.
    pub fn one(self) -> Result<Row, DbError> {
        let (sql, options) = self.config.build(self.pool.dialect(), self.query)?;
        self.pool.fetch_one(&sql, options)
    }

    /// Renders and fetches the first column of the single required row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, rendering, or provider errors.
    pub fn scalar(self) -> Result<Value, DbError> {
        let (sql, options) = self.config.build(self.pool.dialect(), self.query)?;
        self.pool.fetch_scalar(&sql, options)
    }

    sync_runner_decode_methods!(pool);
}

/// Extension trait adding fluent `.query(&q)` runners and `.transaction(...)` to concrete synchronous [`Pool`] types.
pub trait PoolQueryExt: Pool + Sized {
    /// Starts a fluent query execution runner against this pool for any [`query::Query`].
    fn query<'a, 'q>(&'a self, query: &'q dyn query::Query) -> PoolQueryRunner<'a, 'q> {
        PoolQueryRunner::new(self, query)
    }

    /// Acquires a session and runs `work` inside a synchronous transaction, committing on `Ok` and
    /// rolling back on `Err`.
    ///
    /// # Errors
    /// Returns any error from session acquisition, beginning, running `work`, or committing.
    fn transaction<F, T>(&self, options: TxOptions, work: F) -> Result<T, DbError>
    where
        F: for<'tx, 's> FnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, DbError>,
    {
        let mut session = self.acquire()?;
        run_transaction(session.as_mut(), options, work)
    }
}

impl<P: Pool> PoolQueryExt for P {}

impl dyn Pool + '_ {
    /// Starts a fluent query execution runner against this trait-object synchronous pool.
    pub fn query<'a, 'q>(&'a self, query: &'q dyn query::Query) -> PoolQueryRunner<'a, 'q> {
        PoolQueryRunner::new(self, query)
    }

    /// Acquires a session and runs `work` inside a synchronous transaction, committing on `Ok` and
    /// rolling back on `Err`.
    ///
    /// # Errors
    /// Returns any error from session acquisition, beginning, running `work`, or committing.
    pub fn transaction<F, T>(&self, options: TxOptions, work: F) -> Result<T, DbError>
    where
        F: for<'tx, 's> FnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, DbError>,
    {
        let mut session = self.acquire()?;
        run_transaction(session.as_mut(), options, work)
    }
}

/// Fluent runner for executing a [`query::Query`] on a synchronous [`Session`].
#[must_use = "a query runner does nothing unless .execute(), .all(), .first(), .one(), .scalar(), or .scalar_as() is called"]
pub struct SessionQueryRunner<'a, 'q> {
    session: &'a mut dyn Session,
    query: &'q dyn query::Query,
    config: super::QueryRunnerConfig,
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
            config: super::QueryRunnerConfig::default(),
        }
    }

    super::runner_config_methods!();

    /// Renders and executes the statement, returning affected rows.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, validation, or provider errors.
    pub fn execute(self) -> Result<u64, DbError> {
        let (sql, options) = self.config.build(self.session.dialect(), self.query)?;
        self.session.execute(&sql, options)
    }

    /// Renders and fetches all bounded rows.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub fn all(self) -> Result<Vec<Row>, DbError> {
        let (sql, options) = self.config.build(self.session.dialect(), self.query)?;
        self.session.fetch_all(&sql, options)
    }

    /// Renders and fetches at most the first row.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub fn first(self) -> Result<Option<Row>, DbError> {
        let (sql, options) = self
            .config
            .build_first(self.session.dialect(), self.query)?;
        self.session.fetch_first(&sql, options)
    }

    /// Renders and fetches the single required row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, rendering, or provider errors.
    pub fn one(self) -> Result<Row, DbError> {
        let (sql, options) = self.config.build(self.session.dialect(), self.query)?;
        self.session.fetch_one(&sql, options)
    }

    /// Renders and fetches the first column of the single required row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, rendering, or provider errors.
    pub fn scalar(self) -> Result<Value, DbError> {
        let (sql, options) = self.config.build(self.session.dialect(), self.query)?;
        self.session.fetch_scalar(&sql, options)
    }

    sync_runner_decode_methods!(session);
}

/// Extension trait adding fluent `.query(&q)` runners and `.transaction(...)` to concrete synchronous [`Session`] types.
pub trait SessionQueryExt: Session + Sized {
    /// Starts a fluent query execution runner against this session for any [`query::Query`].
    fn query<'a, 'q>(&'a mut self, query: &'q dyn query::Query) -> SessionQueryRunner<'a, 'q> {
        SessionQueryRunner::new(self, query)
    }

    /// Runs `work` inside a synchronous transaction on this session, committing on `Ok` and rolling
    /// back on `Err`.
    ///
    /// # Errors
    /// Returns any error from beginning, running `work`, or committing.
    fn transaction<F, T>(&mut self, options: TxOptions, work: F) -> Result<T, DbError>
    where
        F: for<'tx, 's> FnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, DbError>,
    {
        run_transaction(self, options, work)
    }
}

impl<S: Session> SessionQueryExt for S {}

impl dyn Session + '_ {
    /// Starts a fluent query execution runner against this trait-object synchronous session.
    pub fn query<'a, 'q>(&'a mut self, query: &'q dyn query::Query) -> SessionQueryRunner<'a, 'q> {
        SessionQueryRunner::new(self, query)
    }

    /// Runs `work` inside a synchronous transaction on this trait-object session, committing on `Ok`
    /// and rolling back on `Err`.
    ///
    /// # Errors
    /// Returns any error from beginning, running `work`, or committing.
    pub fn transaction<F, T>(&mut self, options: TxOptions, work: F) -> Result<T, DbError>
    where
        F: for<'tx, 's> FnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, DbError>,
    {
        run_transaction(self, options, work)
    }
}

/// Fluent runner for executing a [`query::Query`] inside a synchronous [`Transaction`].
#[must_use = "a query runner does nothing unless .execute(), .all(), .first(), .one(), .scalar(), or .scalar_as() is called"]
pub struct TxQueryRunner<'a, 'q, 'session> {
    tx: &'a mut (dyn Transaction<'session> + 'session),
    query: &'q dyn query::Query,
    config: super::QueryRunnerConfig,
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
            config: super::QueryRunnerConfig::default(),
        }
    }

    super::runner_config_methods!();

    /// Renders and executes the statement, returning affected rows.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, validation, or provider errors.
    pub fn execute(self) -> Result<u64, DbError> {
        let (sql, options) = self.config.build(self.tx.dialect(), self.query)?;
        self.tx.execute(&sql, options)
    }

    /// Renders and fetches all bounded rows.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub fn all(self) -> Result<Vec<Row>, DbError> {
        let (sql, options) = self.config.build(self.tx.dialect(), self.query)?;
        self.tx.fetch_all(&sql, options)
    }

    /// Renders and fetches at most the first row.
    ///
    /// # Errors
    /// Returns rendering, unsupported-dialect, overflow, or provider errors.
    pub fn first(self) -> Result<Option<Row>, DbError> {
        let (sql, options) = self.config.build_first(self.tx.dialect(), self.query)?;
        self.tx.fetch_first(&sql, options)
    }

    /// Renders and fetches the single required row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, rendering, or provider errors.
    pub fn one(self) -> Result<Row, DbError> {
        let (sql, options) = self.config.build(self.tx.dialect(), self.query)?;
        self.tx.fetch_one(&sql, options)
    }

    /// Renders and fetches the first column of the single required row.
    ///
    /// # Errors
    /// Returns `NoRows`, `TooManyRows`, `Missing`, rendering, or provider errors.
    pub fn scalar(self) -> Result<Value, DbError> {
        let (sql, options) = self.config.build(self.tx.dialect(), self.query)?;
        self.tx.fetch_scalar(&sql, options)
    }

    sync_runner_decode_methods!(tx);
}

/// Extension trait adding fluent `.query(&q)` runners and `.with_savepoint(...)` to concrete synchronous [`Transaction`] types.
pub trait TransactionQueryExt<'session>: Transaction<'session> + Sized + 'session {
    /// Starts a fluent query execution runner against this transaction for any [`query::Query`].
    fn query<'a, 'q>(&'a mut self, query: &'q dyn query::Query) -> TxQueryRunner<'a, 'q, 'session> {
        TxQueryRunner::new(self, query)
    }

    /// Runs `work` inside a named savepoint, releasing on `Ok` or rolling back to `name` on `Err`.
    ///
    /// If `work` panics or savepoint rollback fails, the outer transaction is poisoned so subsequent
    /// operations fail closed.
    ///
    /// # Errors
    /// Returns any error from savepoint creation, `work`, rollback, or release.
    fn with_savepoint<F, T>(&mut self, name: &str, work: F) -> Result<T, DbError>
    where
        F: for<'tx> FnOnce(&'tx mut (dyn Transaction<'session> + 'session)) -> Result<T, DbError>,
    {
        run_savepoint(self, name, work)
    }
}

impl<'session, T: Transaction<'session> + 'session> TransactionQueryExt<'session> for T {}

impl<'session> dyn Transaction<'session> + 'session {
    /// Starts a fluent query execution runner against this trait-object synchronous transaction.
    pub fn query<'a, 'q>(
        &'a mut self,
        query: &'q dyn query::Query,
    ) -> TxQueryRunner<'a, 'q, 'session> {
        TxQueryRunner::new(self, query)
    }

    /// Runs `work` inside a named savepoint, releasing on `Ok` or rolling back to `name` on `Err`.
    ///
    /// If `work` panics or savepoint rollback fails, the outer transaction is poisoned so subsequent
    /// operations fail closed.
    ///
    /// # Errors
    /// Returns any error from savepoint creation, `work`, rollback, or release.
    pub fn with_savepoint<F, T>(&mut self, name: &str, work: F) -> Result<T, DbError>
    where
        F: for<'tx> FnOnce(&'tx mut (dyn Transaction<'session> + 'session)) -> Result<T, DbError>,
    {
        run_savepoint(self, name, work)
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

fn run_savepoint<'session, F, T>(
    tx: &mut (dyn Transaction<'session> + 'session),
    name: &str,
    work: F,
) -> Result<T, DbError>
where
    F: for<'tx> FnOnce(&'tx mut (dyn Transaction<'session> + 'session)) -> Result<T, DbError>,
{
    tx.savepoint(name)?;
    let mut guard = SavepointGuard { tx, armed: true };
    let outcome = work(guard.tx);
    match outcome {
        Ok(value) => {
            guard.tx.release_savepoint(name)?;
            guard.armed = false;
            Ok(value)
        }
        Err(err) => {
            guard.tx.rollback_to_savepoint(name)?;
            if let Err(release_err) = guard.tx.release_savepoint(name)
                && release_err.kind() != ErrorKind::Unsupported
            {
                return Err(release_err);
            }
            guard.armed = false;
            Err(err)
        }
    }
}

/// Executes `work` inside a synchronous interactive transaction on `session`, committing on `Ok`
/// and attempting a best-effort rollback on `Err`.
///
/// # Errors
/// Returns any error from beginning the transaction, running `work`, or committing on success.
pub fn run_transaction<F, T>(
    session: &mut dyn Session,
    options: TxOptions,
    work: F,
) -> Result<T, DbError>
where
    F: for<'tx, 's> FnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, DbError>,
{
    let mut tx = session.begin(options)?;
    let outcome = work(&mut *tx);
    match outcome {
        Ok(value) => {
            tx.commit()?;
            Ok(value)
        }
        Err(err) => {
            let _ = tx.rollback();
            Err(err)
        }
    }
}

#![doc = include_str!("../README.md")]

use neotales_dbapi::{
    BufferedReader, Capabilities, ConstraintKind, DbError, DbFuture, DbType, Dialect, ErrorKind,
    ExecuteOptions, ImmediateTransaction, Parameter, Pool, PoolDefaults, QueryOptions, Reader, Row,
    RowLimit, Session, Transaction, TxOptions, Value,
    collect::BoundedRowCollector,
    query::{Ident, savepoint_statements},
};
use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::dispatcher::{Dispatch, with_default};
use url::{Host, Url};
use zeroize::Zeroizing;

use libsql::{
    Builder, Connection, Transaction as LibsqlTransactionHandle, Value as LibsqlValue,
    params_from_iter,
};

/// Validated remote libSQL configuration.
///
/// The token is zeroized when the configuration is dropped and is never included in `Debug`.
/// The vendor client keeps its own copy for the lifetime of the provider; this crate cannot
/// zeroize that copy. Endpoints, tokens, and SQL are not retained in error values.
pub struct LibsqlConfig {
    endpoint: String,
    token: Zeroizing<String>,
    plaintext: bool,
    max_connections: u32,
    acquire_timeout: Duration,
}

impl LibsqlConfig {
    /// Creates a configuration for a secure `libsql://` or `https://` endpoint.
    ///
    /// Construction defers URL validation until [`LibsqlPoolProvider::connect`]. Use
    /// [`Self::plaintext_loopback`] for a disposable local `sqld` listener.
    #[must_use]
    pub fn remote(endpoint: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            token: Zeroizing::new(token.into()),
            plaintext: false,
            max_connections: 8,
            acquire_timeout: Duration::from_secs(5),
        }
    }

    /// Creates a cleartext configuration for a numeric loopback host only.
    ///
    /// The endpoint must use `http://` and a numeric loopback IP address. A host name such as
    /// `localhost` is rejected because name resolution can leave the loopback interface. This is
    /// for a disposable local server and is never selected automatically.
    ///
    /// # Errors
    /// Returns `InvalidArgument` unless the URL is cleartext, numeric loopback, and otherwise valid.
    pub fn plaintext_loopback(
        endpoint: impl Into<String>,
        token: impl Into<String>,
    ) -> Result<Self, DbError> {
        let config = Self {
            endpoint: endpoint.into(),
            token: Zeroizing::new(token.into()),
            plaintext: true,
            max_connections: 8,
            acquire_timeout: Duration::from_secs(5),
        };
        config.validate()?;
        Ok(config)
    }

    /// Sets the maximum number of concurrently acquired sessions. The default is eight.
    #[must_use]
    pub fn max_connections(mut self, count: u32) -> Self {
        self.max_connections = count;
        self
    }

    /// Bounds waiting for a session permit and for the initial connectivity check. The default is
    /// five seconds.
    #[must_use]
    pub fn acquire_timeout(mut self, timeout: Duration) -> Self {
        self.acquire_timeout = timeout;
        self
    }

    fn validate(&self) -> Result<(), DbError> {
        let millis = self.acquire_timeout.as_millis();
        if self.endpoint.is_empty()
            || self.endpoint.len() > 2048
            || self.endpoint.as_bytes().contains(&0)
            || self.token.bytes().any(|byte| byte < 0x20 || byte == 0x7f)
            || self.token.len() > 8192
            || self.max_connections == 0
            || self.max_connections > 1024
            || millis == 0
            || millis > i32::MAX as u128
        {
            return Err(invalid());
        }
        let url = Url::parse(&self.endpoint).map_err(|_| invalid())?;
        if url.username() != ""
            || url.password().is_some()
            || url.fragment().is_some()
            || url.query().is_some()
            || url.port() == Some(0)
            || !matches!(url.path(), "" | "/")
        {
            return Err(invalid());
        }
        let Some(host) = url.host() else {
            return Err(invalid());
        };
        if self.plaintext {
            if url.scheme() != "http" || !is_loopback(&host) {
                return Err(invalid());
            }
        } else if !matches!(url.scheme(), "libsql" | "https") {
            return Err(invalid());
        }
        Ok(())
    }

    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn token(&self) -> &str {
        self.token.as_str()
    }
}

impl fmt::Debug for LibsqlConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LibsqlConfig")
            .field("endpoint", &"[redacted]")
            .field("token", &"[redacted]")
            .field("plaintext", &self.plaintext)
            .field("max_connections", &self.max_connections)
            .field("acquire_timeout", &self.acquire_timeout)
            .finish_non_exhaustive()
    }
}

fn is_loopback(host: &Host<&str>) -> bool {
    match host {
        Host::Ipv4(address) => address.is_loopback(),
        Host::Ipv6(address) => address.is_loopback(),
        Host::Domain(_) => false,
    }
}

fn libsql_error(kind: ErrorKind) -> DbError {
    DbError::new(kind).with_driver("libsql")
}

fn invalid() -> DbError {
    libsql_error(ErrorKind::InvalidArgument)
}

fn connection_error() -> DbError {
    libsql_error(ErrorKind::Connection)
}

fn map_code(code: i32) -> DbError {
    let base = if code & 0xff == 19 {
        match code {
            2067 | 1555 | 2579 => DbError::constraint(ConstraintKind::Unique),
            787 => DbError::constraint(ConstraintKind::ForeignKey),
            1299 => DbError::constraint(ConstraintKind::NotNull),
            275 => DbError::constraint(ConstraintKind::Check),
            _ => DbError::new(ErrorKind::Constraint),
        }
    } else {
        match code & 0xff {
            1 | 21 | 25 => DbError::new(ErrorKind::InvalidArgument),
            3 | 8 => DbError::new(ErrorKind::Unsupported),
            5 | 6 => DbError::new(ErrorKind::Busy),
            9 => DbError::new(ErrorKind::Cancelled),
            18 => DbError::new(ErrorKind::Overflow),
            20 => DbError::new(ErrorKind::Decode),
            _ => DbError::new(ErrorKind::Connection),
        }
    };
    base.with_driver("libsql")
        .with_numeric_code(i64::from(code))
}

#[allow(clippy::needless_pass_by_value)]
fn map_error(error: libsql::Error) -> DbError {
    use libsql::Error;
    if let Some(code) = error.hrana_code() {
        let numeric = match code {
            "SQLITE_CONSTRAINT_UNIQUE" => Some(2067),
            "SQLITE_CONSTRAINT_PRIMARYKEY" => Some(1555),
            "SQLITE_CONSTRAINT_FOREIGNKEY" => Some(787),
            "SQLITE_CONSTRAINT_NOTNULL" => Some(1299),
            "SQLITE_CONSTRAINT_CHECK" => Some(275),
            code if code == "SQLITE_CONSTRAINT" || code.starts_with("SQLITE_CONSTRAINT_") => {
                Some(19)
            }
            code if code == "SQLITE_BUSY" || code.starts_with("SQLITE_BUSY_") => Some(5),
            code if code == "SQLITE_LOCKED" || code.starts_with("SQLITE_LOCKED_") => Some(6),
            "SQLITE_ERROR" | "SQL_PARSE_ERROR" | "SQLITE_MISUSE" | "ARGS_INVALID" => Some(1),
            "SQLITE_TOOBIG" => Some(18),
            "SQLITE_MISMATCH" => Some(20),
            "SQLITE_RANGE" => Some(25),
            _ => None,
        };
        if let Some(numeric) = numeric {
            return map_code(numeric);
        }
        return libsql_error(ErrorKind::Server);
    }
    match error {
        Error::SqliteFailure(code, _) | Error::RemoteSqliteFailure(code, _, _) => map_code(code),
        Error::Misuse(_)
        | Error::Sqlite3SyntaxError(_, _, _)
        | Error::Sqlite3ParserError(_)
        | Error::TransactionalBatchError(_)
        | Error::ToSqlConversionFailure(_) => libsql_error(ErrorKind::InvalidArgument),
        Error::Sqlite3UnsupportedStatement | Error::ReservedBytesNotSupported => {
            libsql_error(ErrorKind::Unsupported)
        }
        Error::NullValue
        | Error::QueryReturnedNoRows
        | Error::ExecuteReturnedRows
        | Error::InvalidColumnName(_)
        | Error::ColumnNotFound(_)
        | Error::InvalidColumnIndex
        | Error::InvalidColumnType
        | Error::InvalidBlobSize(_) => libsql_error(ErrorKind::Decode),
        Error::WalConflict => {
            let mut err = libsql_error(ErrorKind::Busy);
            if let Some(code) = neotales_dbapi::DriverCode::from_ascii("WAL_CONFLICT") {
                err = err.with_code(code);
            }
            err
        }
        _ => connection_error(),
    }
}

fn map_write_error(error: libsql::Error) -> DbError {
    let mapped = map_error(error);
    match mapped.kind() {
        ErrorKind::Connection | ErrorKind::Timeout | ErrorKind::Cancelled => {
            mapped.with_kind(ErrorKind::WriteOutcomeUnknown)
        }
        _ => mapped,
    }
}

fn budget(options: ExecuteOptions) -> Result<Option<Duration>, DbError> {
    match options.timeout_ms {
        None => Ok(None),
        Some(0) => Err(invalid()),
        Some(millis) => Ok(Some(Duration::from_millis(millis))),
    }
}

/// Polls one libSQL future under a no-op tracing dispatcher.
///
/// The vendor crate emits SQL text with `tracing::trace!` from its public execute/prepare methods.
/// A library cannot change the application's global subscriber, but it can make the vendor's calls
/// use a dispatcher that drops every event. The allocation is one box per database operation, not
/// per row.
struct Silent<F> {
    inner: Pin<Box<F>>,
}

impl<F: Future> Silent<F> {
    fn new(future: F) -> Self {
        Self {
            inner: Box::pin(future),
        }
    }
}

impl<F: Future> Future for Silent<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        with_default(no_trace(), || this.inner.as_mut().poll(context))
    }
}

fn no_trace() -> &'static Dispatch {
    static NO_TRACE: OnceLock<Dispatch> = OnceLock::new();
    NO_TRACE.get_or_init(Dispatch::none)
}

fn silent<F: Future>(future: F) -> Silent<F> {
    Silent::new(future)
}

/// Remote libSQL/Turso pool implementing the driver-neutral [`neotales_dbapi`] traits.
#[derive(Clone)]
pub struct LibsqlPoolProvider {
    database: Arc<libsql::Database>,
    permits: Arc<Semaphore>,
    acquire_timeout: Duration,
    cleanup: Arc<libsql::RemoteCleanup>,
    remote_cleanups: Arc<std::sync::Mutex<Vec<std::sync::Weak<libsql::RemoteCleanup>>>>,
}

impl fmt::Debug for LibsqlPoolProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LibsqlPoolProvider")
            .field("acquire_timeout", &self.acquire_timeout)
            .finish_non_exhaustive()
    }
}

impl LibsqlPoolProvider {
    /// Builds the remote client and verifies connectivity with one sanitized `SELECT 1`.
    ///
    /// The probe establishes that TLS, the endpoint, and authentication accept a request. It does
    /// not create or migrate any schema.
    ///
    /// # Errors
    /// Returns `InvalidArgument` for invalid configuration, `Timeout` when the connectivity budget
    /// elapses, or a sanitized `Connection` error. No driver text is retained.
    pub async fn connect(config: LibsqlConfig) -> Result<Self, DbError> {
        config.validate()?;
        let endpoint = config.endpoint().to_owned();
        let token = config.token().to_owned();
        let database = match silent(Builder::new_remote(endpoint, token).build()).await {
            Ok(database) => Arc::new(database),
            Err(error) => return Err(map_error(error)),
        };
        let probe = async {
            let connection = database.connect().map_err(map_error)?;
            silent(connection.query("SELECT 1", ()))
                .await
                .map_err(map_error)?;
            let cleanup = connection.remote_cleanup();
            drop(connection);
            if let Some(cleanup) = cleanup
                && !cleanup.wait().await
            {
                return Err(connection_error());
            }
            Ok::<(), DbError>(())
        };
        match tokio::time::timeout(config.acquire_timeout, probe).await {
            Ok(result) => result?,
            Err(_) => return Err(DbError::new(ErrorKind::Timeout)),
        }
        Ok(Self {
            database,
            permits: Arc::new(Semaphore::new(config.max_connections as usize)),
            acquire_timeout: config.acquire_timeout,
            cleanup: libsql::RemoteCleanup::new(
                config.max_connections as usize,
                Duration::from_secs(12),
            ),
            remote_cleanups: Arc::default(),
        })
    }

    /// Acquires one exclusive session. Drop the session to release its permit.
    ///
    /// libSQL remote sessions are independent HTTP clients, not reused sockets. The configured
    /// maximum is a concurrency bound; dropping a session does not preserve server-side state.
    ///
    /// # Errors
    /// Returns `Timeout` when no permit becomes available within the configured budget, or a
    /// sanitized `Connection` error.
    pub async fn acquire_libsql_session(&self) -> Result<LibsqlSession, DbError> {
        let permit = match tokio::time::timeout(
            self.acquire_timeout,
            Arc::clone(&self.permits).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) => return Err(connection_error()),
            Err(_) => return Err(DbError::new(ErrorKind::Timeout)),
        };
        let connection = self.database.connect().map_err(map_error)?;
        if self.permits.is_closed() {
            return Err(connection_error());
        }
        let remote_cleanup = connection.remote_cleanup();
        if let Some(cleanup) = &remote_cleanup {
            let mut owners = self
                .remote_cleanups
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            owners.retain(|owner| owner.strong_count() != 0);
            owners.push(Arc::downgrade(cleanup));
        }
        Ok(LibsqlSession {
            remote_cleanup,
            cleanup: Arc::clone(&self.cleanup),
            connection: Some(connection),
            permit: Some(permit),
            interrupted: Arc::new(AtomicBool::new(false)),
            poisoned: false,
        })
    }

    /// Acquires one exclusive session as an [`ImmediateTransaction`] trait object.
    ///
    /// # Errors
    /// Returns `Timeout` when no permit becomes available within the configured budget, or a
    /// sanitized `Connection` error.
    pub async fn acquire_libsql(&self) -> Result<Box<dyn ImmediateTransaction>, DbError> {
        Ok(Box::new(self.acquire_libsql_session().await?))
    }
}

impl Pool for LibsqlPoolProvider {
    fn close(&self) {
        self.permits.close();
    }

    fn wait_for_cleanup_async(&self) -> DbFuture<'_, ()> {
        Box::pin(async move {
            // A poisoned session can still be held by its caller while its driver
            // cleanup runs. Observe those owners as well as dropped-session joiners.
            let owners: Vec<_> = self
                .remote_cleanups
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .filter_map(std::sync::Weak::upgrade)
                .collect();
            let mut clean = true;
            for owner in owners {
                clean &= owner.wait().await;
            }
            if self.cleanup.wait().await && clean {
                Ok(())
            } else {
                Err(DbError::new(ErrorKind::Timeout))
            }
        })
    }

    fn dialect(&self) -> Option<Dialect> {
        Some(Dialect::LibSql)
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
            .with_transactions(true)
            .with_isolation_level(false)
            .with_read_only_transactions(false)
            .with_trusted_scripts(true)
    }

    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        Box::pin(
            async move { Ok(Box::new(self.acquire_libsql_session().await?) as Box<dyn Session>) },
        )
    }
}

/// One exclusive remote libSQL session.
///
/// Dropping a session releases its concurrency permit. A session that was interrupted or whose
/// remote statement failed is poisoned and refuses further calls; acquire a new session instead.
pub struct LibsqlSession {
    connection: Option<Connection>,
    permit: Option<OwnedSemaphorePermit>,
    remote_cleanup: Option<Arc<libsql::RemoteCleanup>>,
    cleanup: Arc<libsql::RemoteCleanup>,
    interrupted: Arc<AtomicBool>,
    poisoned: bool,
}

impl Drop for LibsqlSession {
    fn drop(&mut self) {
        // Dropping the driver initiates rollback/close synchronously. Keep admission
        // capacity until its tracked tasks have completed or been cancelled.
        self.connection.take();
        if let (Some(remote), Some(permit)) = (self.remote_cleanup.take(), self.permit.take()) {
            remote.retain_until_complete(permit);
            let cleanup = Arc::clone(&self.cleanup);
            self.cleanup.spawn(async move {
                if !remote.wait().await {
                    cleanup.record_failure();
                }
            });
        }
    }
}

impl fmt::Debug for LibsqlSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LibsqlSession")
            .field("poisoned", &self.poisoned)
            .finish_non_exhaustive()
    }
}

impl LibsqlSession {
    fn ensure_live(&mut self) -> Result<(), DbError> {
        if self.poisoned || self.interrupted.load(Ordering::Acquire) {
            self.discard();
            return Err(connection_error());
        }
        Ok(())
    }

    fn live(&mut self) -> Result<Connection, DbError> {
        self.ensure_live()?;
        self.connection.clone().ok_or_else(|| {
            self.discard();
            connection_error()
        })
    }

    fn discard(&mut self) {
        self.poisoned = true;
        self.interrupted.store(true, Ordering::Release);
        self.connection = None;
    }

    // libSQL's remote query path is a Hrana cursor: rows are pulled lazily rather
    // than returned through the buffering batch API. The row and byte checks happen
    // before the next row is retained, but one row (or one HTTP chunk) is already
    // materialized before its size is known, and the server may buffer its own
    // result. This is a hard bound on the detached result, not a hard transport or
    // process-memory cap on either side.
    async fn fetch_inner(
        connection: &Connection,
        sql: &str,
        parameters: &[Parameter],
        limit: RowLimit,
    ) -> Result<Vec<Row>, DbError> {
        let params = to_params(parameters)?;
        let mut rows = connection
            .query(sql, params_from_iter(params))
            .await
            .map_err(map_write_error)?;
        let mut collector = BoundedRowCollector::new(limit);
        let mut shared_names: Option<Arc<[Arc<str>]>> = None;
        loop {
            let Some(row) = rows.next().await.map_err(map_write_error)? else {
                break;
            };
            let col_count = usize::try_from(row.column_count())
                .map_err(|_| DbError::new(ErrorKind::Overflow))?;
            if col_count > limit.max_columns() {
                return Err(DbError::new(ErrorKind::Overflow));
            }
            // HranaRows owns exactly one OwnedCursorStep. Its immutable Arc schema is
            // shared by all rows; a new StepBegin within that step is a driver error.
            if shared_names
                .as_ref()
                .is_some_and(|names| names.len() != col_count)
            {
                return Err(DbError::new(ErrorKind::Decode));
            }
            let names = if let Some(cached) = &shared_names {
                Arc::clone(cached)
            } else {
                let built: Arc<[Arc<str>]> = (0..row.column_count())
                    .map(|index| Arc::<str>::from(row.column_name(index).unwrap_or_default()))
                    .collect();
                shared_names = Some(Arc::clone(&built));
                built
            };
            let mut values = Vec::with_capacity(col_count);
            for index in 0..row.column_count() {
                values.push(decode(
                    row.get_value(index)
                        .map_err(|_| DbError::new(ErrorKind::Decode))?,
                )?);
            }
            collector.push_row(Row::from_shared(names, values)?)?;
        }
        Ok(collector.into_rows())
    }
}

// Keep libSQL's provider-specific directive policy token-aware and independent at dispatch.
fn validate_trusted_script(sql: &str) -> Result<(), DbError> {
    neotales_dbapi::trusted_sql::preflight(sql, Dialect::LibSql)?;
    neotales_dbapi::trusted_sql::reject_sqlite_directives(sql)
}

impl Session for LibsqlSession {
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
        validate_trusted_script(sql)
    }
    fn dialect(&self) -> Option<Dialect> {
        Some(Dialect::LibSql)
    }

    fn execute_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, u64> {
        Box::pin(async move {
            options.prepare_execute_provider(PoolDefaults::default())?;
            let budget = budget(options.provider_execute_options())?;
            let (resolved_sql, parameters) = options.resolve_for_dialect(sql, Dialect::LibSql)?;
            validate_statement(&resolved_sql, &parameters)?;
            let connection = self.live()?;
            let flight = Flight::new(&self.interrupted);
            match execute_inner(&connection, &resolved_sql, &parameters, budget).await {
                Ok(rows) => {
                    flight.disarm();
                    Ok(rows)
                }
                Err(error) => {
                    self.discard();
                    Err(error)
                }
            }
        })
    }

    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        Box::pin(async move {
            let limit = options.prepare_provider(PoolDefaults::default())?;
            let budget = budget(options.provider_execute_options())?;
            let (resolved_sql, parameters) = options.resolve_for_dialect(sql, Dialect::LibSql)?;
            validate_statement(&resolved_sql, &parameters)?;
            let connection = self.live()?;
            let flight = Flight::new(&self.interrupted);
            match fetch_with_budget(&connection, &resolved_sql, &parameters, limit, budget).await {
                Ok(rows) => {
                    flight.disarm();
                    Ok(Box::new(BufferedReader::new(rows)) as Box<dyn Reader + 'a>)
                }
                Err(error) => {
                    self.discard();
                    Err(error)
                }
            }
        })
    }

    fn execute_trusted_script_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, ()> {
        Box::pin(async move {
            options.prepare_script_provider(PoolDefaults::default())?;
            let budget = budget(options.provider_execute_options())?;
            self.preflight_trusted_script(sql)?;
            let connection = self.live()?;
            let flight = Flight::new(&self.interrupted);
            match script_with_budget(&connection, sql, budget).await {
                Ok(()) => {
                    flight.disarm();
                    Ok(())
                }
                Err(error) => {
                    self.discard();
                    Err(error)
                }
            }
        })
    }

    fn begin_async<'a>(
        &'a mut self,
        options: TxOptions,
    ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        Box::pin(async move {
            check_tx_options(options)?;
            let connection = self.live()?;
            let flight = Flight::new(&self.interrupted);
            let tx = match silent(
                connection.transaction_with_behavior(libsql::TransactionBehavior::Deferred),
            )
            .await
            {
                Ok(tx) => tx,
                Err(error) => {
                    self.discard();
                    return Err(map_error(error));
                }
            };
            flight.disarm();
            Ok(Box::new(LibsqlTransaction {
                session: self,
                tx: Some(tx),
                done: false,
            }) as Box<dyn Transaction<'a>>)
        })
    }
}

impl ImmediateTransaction for LibsqlSession {
    fn begin_immediate_async<'a>(&'a mut self) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        Box::pin(async move {
            let connection = self.live()?;
            let flight = Flight::new(&self.interrupted);
            let tx = match silent(
                connection.transaction_with_behavior(libsql::TransactionBehavior::Immediate),
            )
            .await
            {
                Ok(tx) => tx,
                Err(error) => {
                    self.discard();
                    return Err(map_error(error));
                }
            };
            flight.disarm();
            Ok(Box::new(LibsqlTransaction {
                session: self,
                tx: Some(tx),
                done: false,
            }) as Box<dyn Transaction<'a>>)
        })
    }
}

struct LibsqlTransaction<'session> {
    session: &'session mut LibsqlSession,
    tx: Option<LibsqlTransactionHandle>,
    done: bool,
}

impl LibsqlTransaction<'_> {
    fn live(&self) -> Result<&LibsqlTransactionHandle, DbError> {
        if self.done {
            return Err(connection_error());
        }
        self.tx.as_ref().ok_or_else(connection_error)
    }
}

impl<'session> Transaction<'session> for LibsqlTransaction<'session> {
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
        validate_trusted_script(sql)
    }
    fn dialect(&self) -> Option<Dialect> {
        Some(Dialect::LibSql)
    }

    fn execute_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, u64> {
        Box::pin(async move {
            options.prepare_execute_provider(PoolDefaults::default())?;
            let budget = budget(options.provider_execute_options())?;
            let (resolved_sql, parameters) = options.resolve_for_dialect(sql, Dialect::LibSql)?;
            validate_statement(&resolved_sql, &parameters)?;
            self.session.ensure_live()?;
            let flight = Flight::new(&self.session.interrupted);
            let result = {
                let tx = self.live()?;
                execute_inner(tx, &resolved_sql, &parameters, budget).await
            };
            match result {
                Ok(rows) => {
                    flight.disarm();
                    Ok(rows)
                }
                Err(error) => {
                    self.session.discard();
                    Err(error)
                }
            }
        })
    }

    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        Box::pin(async move {
            let limit = options.prepare_provider(PoolDefaults::default())?;
            let budget = budget(options.provider_execute_options())?;
            let (resolved_sql, parameters) = options.resolve_for_dialect(sql, Dialect::LibSql)?;
            validate_statement(&resolved_sql, &parameters)?;
            self.session.ensure_live()?;
            let flight = Flight::new(&self.session.interrupted);
            let result = {
                let tx = self.live()?;
                fetch_with_budget(tx, &resolved_sql, &parameters, limit, budget).await
            };
            match result {
                Ok(rows) => {
                    flight.disarm();
                    Ok(Box::new(BufferedReader::new(rows)) as Box<dyn Reader + 'a>)
                }
                Err(error) => {
                    self.session.discard();
                    Err(error)
                }
            }
        })
    }

    fn execute_trusted_script_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, ()> {
        Box::pin(async move {
            options.prepare_script_provider(PoolDefaults::default())?;
            let budget = budget(options.provider_execute_options())?;
            self.preflight_trusted_script(sql)?;
            self.session.ensure_live()?;
            let flight = Flight::new(&self.session.interrupted);
            let result = {
                let tx = self.live()?;
                script_with_budget(tx, sql, budget).await
            };
            match result {
                Ok(()) => {
                    flight.disarm();
                    Ok(())
                }
                Err(error) => {
                    self.session.discard();
                    Err(error)
                }
            }
        })
    }

    fn commit_async(self: Box<Self>) -> DbFuture<'session, ()> {
        Box::pin(async move {
            let mut this = *self;
            if let Err(error) = this.session.ensure_live() {
                this.done = true;
                this.session.discard();
                return Err(error);
            }
            let Some(tx) = this.tx.take() else {
                this.done = true;
                this.session.discard();
                return Err(connection_error());
            };
            let result = silent(tx.commit()).await;
            this.done = true;
            if let Ok(()) = result {
                Ok(())
            } else {
                this.session.discard();
                Err(DbError::new(ErrorKind::CommitOutcomeUnknown))
            }
        })
    }

    fn rollback_async(self: Box<Self>) -> DbFuture<'session, ()> {
        Box::pin(async move {
            let mut this = *self;
            if let Err(error) = this.session.ensure_live() {
                this.done = true;
                this.session.discard();
                return Err(error);
            }
            let Some(tx) = this.tx.take() else {
                this.done = true;
                this.session.discard();
                return Err(connection_error());
            };
            let result = silent(tx.rollback()).await;
            this.done = true;
            if let Ok(()) = result {
                Ok(())
            } else {
                this.session.discard();
                Err(connection_error())
            }
        })
    }

    fn savepoint_async<'tx>(&'tx mut self, name: &'tx str) -> DbFuture<'tx, ()> {
        Box::pin(async move {
            let ident = Ident::new(name)?;
            let (sql, _, _) = savepoint_statements(Dialect::LibSql, &ident)?;
            self.run_savepoint_sql(&sql).await
        })
    }

    fn release_savepoint_async<'tx>(&'tx mut self, name: &'tx str) -> DbFuture<'tx, ()> {
        Box::pin(async move {
            let ident = Ident::new(name)?;
            let (_, release_sql, _) = savepoint_statements(Dialect::LibSql, &ident)?;
            let sql = release_sql.ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            self.run_savepoint_sql(&sql).await
        })
    }

    fn rollback_to_savepoint_async<'tx>(&'tx mut self, name: &'tx str) -> DbFuture<'tx, ()> {
        Box::pin(async move {
            let ident = Ident::new(name)?;
            let (_, _, rollback_sql) = savepoint_statements(Dialect::LibSql, &ident)?;
            self.run_savepoint_sql(&rollback_sql).await
        })
    }

    fn poison(&mut self) {
        self.done = true;
        self.tx.take();
        self.session.discard();
    }
}

impl LibsqlTransaction<'_> {
    async fn run_savepoint_sql(&mut self, sql: &str) -> Result<(), DbError> {
        self.session.ensure_live()?;
        let flight = Flight::new(&self.session.interrupted);
        let result = {
            let tx = self.live()?;
            execute_inner(tx, sql, &[], None).await
        };
        match result {
            Ok(_) => {
                flight.disarm();
                Ok(())
            }
            Err(error) => {
                self.session.discard();
                Err(error)
            }
        }
    }
}

impl Drop for LibsqlTransaction<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.done = true;
            self.tx.take();
            self.session.discard();
        }
    }
}

async fn execute_inner(
    connection: &Connection,
    sql: &str,
    parameters: &[Parameter],
    budget: Option<Duration>,
) -> Result<u64, DbError> {
    let params = to_params(parameters)?;
    let future = silent(connection.execute(sql, params_from_iter(params)));
    match budget {
        None => future.await.map_err(map_write_error),
        Some(duration) => match tokio::time::timeout(duration, future).await {
            Ok(result) => result.map_err(map_write_error),
            Err(_) => Err(DbError::new(ErrorKind::WriteOutcomeUnknown)),
        },
    }
}

async fn fetch_with_budget(
    connection: &Connection,
    sql: &str,
    parameters: &[Parameter],
    limit: RowLimit,
    budget: Option<Duration>,
) -> Result<Vec<Row>, DbError> {
    let future = silent(LibsqlSession::fetch_inner(
        connection, sql, parameters, limit,
    ));
    match budget {
        None => future.await,
        Some(duration) => match tokio::time::timeout(duration, future).await {
            Ok(result) => result,
            Err(_) => Err(DbError::new(ErrorKind::WriteOutcomeUnknown)),
        },
    }
}

// The batch path materializes rows in the vendor client before it returns. This
// function is therefore only for trusted scripts; `fetch` uses the cursor path.
async fn script_with_budget(
    connection: &Connection,
    sql: &str,
    budget: Option<Duration>,
) -> Result<(), DbError> {
    let future = silent(connection.execute_batch(sql));
    match budget {
        None => future.await.map(|_| ()).map_err(map_write_error),
        Some(duration) => match tokio::time::timeout(duration, future).await {
            Ok(result) => result.map(|_| ()).map_err(map_write_error),
            Err(_) => Err(DbError::new(ErrorKind::WriteOutcomeUnknown)),
        },
    }
}

fn to_params(parameters: &[Parameter]) -> Result<Vec<LibsqlValue>, DbError> {
    use neotales_dbapi::wire;
    parameters
        .iter()
        .map(|parameter| match parameter.value() {
            Value::Null(_) => Ok(LibsqlValue::Null),
            Value::Bool(value) => Ok(LibsqlValue::Integer(i64::from(*value))),
            Value::I64(value) => Ok(LibsqlValue::Integer(*value)),
            Value::F64(value) => Ok(LibsqlValue::Real(*value)),
            Value::Text(value) | Value::Decimal(value) | Value::Json(value) => {
                Ok(LibsqlValue::Text(value.clone()))
            }
            Value::Bytes(value) => Ok(LibsqlValue::Blob(value.clone())),
            Value::Uuid(bytes) => Ok(LibsqlValue::Text(wire::format_uuid_bytes(bytes))),
            Value::Date(days) => wire::format_unix_date(*days)
                .map(LibsqlValue::Text)
                .ok_or_else(invalid),
            Value::Timestamp(micros) => wire::format_unix_timestamp(*micros)
                .map(LibsqlValue::Text)
                .ok_or_else(invalid),
            Value::TimestampTz(micros) => wire::format_unix_timestamptz(*micros)
                .map(LibsqlValue::Text)
                .ok_or_else(invalid),
            _ => Err(DbError::new(ErrorKind::Unsupported)),
        })
        .collect()
}

fn decode(value: LibsqlValue) -> Result<Value, DbError> {
    match value {
        LibsqlValue::Null => Ok(Value::Null(DbType::Text)),
        LibsqlValue::Integer(value) => Ok(Value::I64(value)),
        LibsqlValue::Real(value) if value.is_finite() => Ok(Value::F64(value)),
        LibsqlValue::Real(_) => Err(DbError::new(ErrorKind::Decode)),
        LibsqlValue::Text(value) => Ok(Value::Text(value)),
        LibsqlValue::Blob(value) => Ok(Value::Bytes(value)),
    }
}

fn check_tx_options(options: TxOptions) -> Result<(), DbError> {
    if options.isolation.is_some() || options.read_only == Some(true) {
        Err(DbError::new(ErrorKind::Unsupported))
    } else {
        Ok(())
    }
}

fn validate_statement(sql: &str, parameters: &[Parameter]) -> Result<(), DbError> {
    check_sql(sql)?;
    check_one_statement(sql)?;
    check_not_transaction_control(sql)?;
    check_arity(sql, parameters)
}

fn check_sql(sql: &str) -> Result<(), DbError> {
    if sql.as_bytes().contains(&0) {
        Err(invalid())
    } else {
        Ok(())
    }
}

fn check_one_statement(sql: &str) -> Result<(), DbError> {
    #[derive(Clone, Copy)]
    enum State {
        Normal,
        Single,
        Double,
        Backtick,
        Bracket,
        LineComment,
        BlockComment,
    }

    let bytes = sql.as_bytes();
    let mut state = State::Normal;
    let mut index = 0;
    let mut has_code = false;
    let mut terminated = false;
    while index < bytes.len() {
        let byte = bytes[index];
        match state {
            State::Normal => match byte {
                b' ' | b'\t' | b'\r' | b'\n' | b'\x0c' => {}
                b'-' if bytes.get(index + 1) == Some(&b'-') => {
                    state = State::LineComment;
                    index += 1;
                }
                b'/' if bytes.get(index + 1) == Some(&b'*') => {
                    state = State::BlockComment;
                    index += 1;
                }
                b';' => {
                    if !terminated {
                        if !has_code {
                            return Err(invalid());
                        }
                        terminated = true;
                    }
                }
                b'\'' | b'"' | b'`' | b'[' => {
                    if terminated {
                        return Err(invalid());
                    }
                    has_code = true;
                    state = match byte {
                        b'\'' => State::Single,
                        b'"' => State::Double,
                        b'`' => State::Backtick,
                        _ => State::Bracket,
                    };
                }
                _ => {
                    if terminated {
                        return Err(invalid());
                    }
                    has_code = true;
                }
            },
            State::Single if byte == b'\'' => {
                if bytes.get(index + 1) == Some(&b'\'') {
                    index += 1;
                } else {
                    state = State::Normal;
                }
            }
            State::Double if byte == b'"' => {
                if bytes.get(index + 1) == Some(&b'"') {
                    index += 1;
                } else {
                    state = State::Normal;
                }
            }
            State::Backtick if byte == b'`' => {
                if bytes.get(index + 1) == Some(&b'`') {
                    index += 1;
                } else {
                    state = State::Normal;
                }
            }
            State::Bracket if byte == b']' => state = State::Normal,
            State::LineComment if byte == b'\n' => state = State::Normal,
            State::BlockComment if byte == b'*' && bytes.get(index + 1) == Some(&b'/') => {
                state = State::Normal;
                index += 1;
            }
            _ => {}
        }
        index += 1;
    }
    if !matches!(state, State::Normal | State::LineComment) || !has_code {
        return Err(invalid());
    }
    Ok(())
}

fn leading_command(sql: &str) -> Result<&[u8], DbError> {
    let bytes = sql.as_bytes();
    let mut index = 0;
    loop {
        while bytes
            .get(index)
            .is_some_and(|byte| matches!(byte, b' ' | b'\t' | b'\r' | b'\n' | b'\x0c'))
        {
            index += 1;
        }
        if bytes.get(index..index + 2) == Some(b"--") {
            index += 2;
            while bytes.get(index).is_some_and(|byte| *byte != b'\n') {
                index += 1;
            }
            continue;
        }
        if bytes.get(index..index + 2) == Some(b"/*") {
            index += 2;
            while index + 1 < bytes.len() && bytes.get(index..index + 2) != Some(b"*/") {
                index += 1;
            }
            if index + 1 >= bytes.len() {
                return Err(invalid());
            }
            index += 2;
            continue;
        }
        break;
    }

    if !bytes.get(index).is_some_and(u8::is_ascii_alphabetic) {
        return Err(invalid());
    }
    let start = index;
    while bytes
        .get(index)
        .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
    {
        index += 1;
    }
    Ok(&bytes[start..index])
}

fn check_not_transaction_control(sql: &str) -> Result<(), DbError> {
    let token = leading_command(sql)?;
    if token.eq_ignore_ascii_case(b"BEGIN")
        || token.eq_ignore_ascii_case(b"COMMIT")
        || token.eq_ignore_ascii_case(b"END")
        || token.eq_ignore_ascii_case(b"ROLLBACK")
        || token.eq_ignore_ascii_case(b"SAVEPOINT")
        || token.eq_ignore_ascii_case(b"RELEASE")
    {
        Err(invalid())
    } else {
        Ok(())
    }
}

fn check_arity(sql: &str, parameters: &[Parameter]) -> Result<(), DbError> {
    #[derive(Clone, Copy)]
    enum State {
        Normal,
        Single,
        Double,
        Backtick,
        Bracket,
        LineComment,
        BlockComment,
    }
    let bytes = sql.as_bytes();
    let mut state = State::Normal;
    let mut index = 0;
    let mut maximum = 0usize;
    let mut indexed = false;
    let mut anonymous = false;
    while index < bytes.len() {
        let byte = bytes[index];
        match state {
            State::Normal => match byte {
                b'\'' => state = State::Single,
                b'"' => state = State::Double,
                b'`' => state = State::Backtick,
                b'[' => state = State::Bracket,
                b'-' if bytes.get(index + 1) == Some(&b'-') => {
                    state = State::LineComment;
                    index += 1;
                }
                b'/' if bytes.get(index + 1) == Some(&b'*') => {
                    state = State::BlockComment;
                    index += 1;
                }
                b'?' => {
                    index += 1;
                    let start = index;
                    while bytes.get(index).is_some_and(u8::is_ascii_digit) {
                        index += 1;
                    }
                    let number = if index > start {
                        indexed = true;
                        std::str::from_utf8(&bytes[start..index])
                            .ok()
                            .and_then(|digits| digits.parse::<usize>().ok())
                            .ok_or_else(invalid)?
                    } else {
                        anonymous = true;
                        maximum.checked_add(1).ok_or_else(invalid)?
                    };
                    if number == 0 {
                        return Err(invalid());
                    }
                    maximum = maximum.max(number);
                    continue;
                }
                b':' | b'@' | b'$' => return Err(DbError::new(ErrorKind::Unsupported)),
                _ => {}
            },
            State::Single if byte == b'\'' => {
                if bytes.get(index + 1) == Some(&b'\'') {
                    index += 1;
                } else {
                    state = State::Normal;
                }
            }
            State::Double if byte == b'"' => {
                if bytes.get(index + 1) == Some(&b'"') {
                    index += 1;
                } else {
                    state = State::Normal;
                }
            }
            State::Backtick if byte == b'`' => state = State::Normal,
            State::Bracket if byte == b']' => state = State::Normal,
            State::LineComment if byte == b'\n' => state = State::Normal,
            State::BlockComment if byte == b'*' && bytes.get(index + 1) == Some(&b'/') => {
                state = State::Normal;
                index += 1;
            }
            _ => {}
        }
        index += 1;
    }
    if indexed && anonymous {
        return Err(invalid());
    }
    if maximum == parameters.len() {
        Ok(())
    } else {
        Err(invalid())
    }
}

struct Flight {
    interrupted: Arc<AtomicBool>,
    armed: bool,
}

impl Flight {
    fn new(interrupted: &Arc<AtomicBool>) -> Self {
        interrupted.store(false, Ordering::Release);
        Self {
            interrupted: Arc::clone(interrupted),
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        if self.armed {
            self.interrupted.store(true, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn remote_step_error_fixtures_preserve_definitive_codes_including_batches() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (code, expected) in [
            (
                "SQLITE_CONSTRAINT_UNIQUE",
                neotales_dbapi::ErrorKind::Constraint,
            ),
            ("SQLITE_BUSY_RECOVERY", neotales_dbapi::ErrorKind::Busy),
            ("SQLITE_ERROR", neotales_dbapi::ErrorKind::InvalidArgument),
        ] {
            for batch in [false, true] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let endpoint = format!("http://{}", listener.local_addr().unwrap());
                let peer = tokio::spawn(async move {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut request = Vec::new();
                    loop {
                        let mut buffer = [0; 4096];
                        let count = socket.read(&mut buffer).await.unwrap();
                        assert!(count > 0);
                        request.extend_from_slice(&buffer[..count]);
                        if let Some(end) = request.windows(4).position(|b| b == b"\r\n\r\n") {
                            let headers = std::str::from_utf8(&request[..end]).unwrap();
                            let length = headers
                                .lines()
                                .find_map(|line| {
                                    let (key, value) = line.split_once(':')?;
                                    key.eq_ignore_ascii_case("content-length")
                                        .then(|| value.trim().parse::<usize>().unwrap())
                                })
                                .unwrap();
                            if request.len() >= end + 4 + length {
                                break;
                            }
                        }
                    }
                    let body = serde_json::json!({"baton":null,"base_url":null,"results":[
                        {"type":"ok","response":{"type":"batch","result":{"step_results":[null],"step_errors":[{"code":code,"message":"private detail"}]}}},
                        {"type":"ok","response":{"type":"get_autocommit","is_autocommit":true}},
                        {"type":"ok","response":{"type":"close"}}
                    ]}).to_string();
                    socket.write_all(format!("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
                });
                let database = libsql::Builder::new_remote(endpoint, String::new())
                    .build()
                    .await
                    .unwrap();
                let connection = database.connect().unwrap();
                let error = if batch {
                    match connection.execute_batch("INSERT INTO t VALUES (1)").await {
                        Ok(_) => panic!("fixture should reject"),
                        Err(error) => error,
                    }
                } else {
                    connection
                        .execute("INSERT INTO t VALUES (1)", ())
                        .await
                        .unwrap_err()
                };
                assert_eq!(error.hrana_code(), Some(code));
                let mapped = super::map_write_error(error);
                assert_eq!(mapped.kind(), expected);
                assert!(!format!("{mapped:?}").contains("private detail"));
                peer.await.unwrap();
            }
        }
    }
    async fn lazy_pool() -> super::LibsqlPoolProvider {
        super::LibsqlPoolProvider {
            database: std::sync::Arc::new(
                libsql::Builder::new_remote("http://127.0.0.1:1".into(), String::new())
                    .build()
                    .await
                    .unwrap(),
            ),
            permits: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
            acquire_timeout: std::time::Duration::from_secs(1),
            cleanup: libsql::RemoteCleanup::new(1, std::time::Duration::from_secs(12)),
            remote_cleanups: std::sync::Arc::default(),
        }
    }

    #[tokio::test]
    async fn close_rejects_queued_waiter_and_clone() {
        use neotales_dbapi::Pool;
        let pool = lazy_pool().await;
        let _held = pool.permits.acquire().await.unwrap();
        let clone = pool.clone();
        let waiter = tokio::spawn(async move { clone.acquire_libsql_session().await });
        tokio::task::yield_now().await;
        pool.close();
        pool.close();
        assert_eq!(
            waiter.await.unwrap().unwrap_err().kind(),
            neotales_dbapi::ErrorKind::Connection
        );
        assert_eq!(
            pool.clone()
                .acquire_libsql_session()
                .await
                .unwrap_err()
                .kind(),
            neotales_dbapi::ErrorKind::Connection
        );
    }

    #[tokio::test]
    async fn session_capacity_is_held_through_driver_cleanup() {
        use neotales_dbapi::Pool;
        let pool = lazy_pool().await;
        let session = pool.acquire_libsql_session().await.unwrap();
        let remote = session.remote_cleanup.as_ref().unwrap();
        let (send, receive) = tokio::sync::oneshot::channel();
        remote.spawn(async move {
            let _ = receive.await;
        });
        drop(session);
        assert_eq!(pool.permits.available_permits(), 0);
        send.send(()).unwrap();
        pool.wait_for_cleanup_async().await.unwrap();
        assert_eq!(pool.permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn timed_out_joiner_cannot_release_live_driver_capacity() {
        let mut pool = lazy_pool().await;
        pool.cleanup = libsql::RemoteCleanup::new(1, std::time::Duration::from_millis(1));
        let session = pool.acquire_libsql_session().await.unwrap();
        let remote = session.remote_cleanup.as_ref().unwrap().clone();
        let (send, receive) = tokio::sync::oneshot::channel();
        remote.spawn(async move {
            let _ = receive.await;
        });
        drop(session);
        assert!(!pool.cleanup.wait().await);
        assert_eq!(pool.permits.available_permits(), 0);
        send.send(()).unwrap();
        assert!(remote.wait().await);
        assert_eq!(pool.permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn pool_wait_observes_cleanup_even_while_session_is_still_owned() {
        use neotales_dbapi::Pool;
        let pool = lazy_pool().await;
        let session = pool.acquire_libsql_session().await.unwrap();
        let (send, receive) = tokio::sync::oneshot::channel();
        session.remote_cleanup.as_ref().unwrap().spawn(async move {
            let _ = receive.await;
        });
        let clone = pool.clone();
        let waiter = tokio::spawn(async move { clone.wait_for_cleanup_async().await });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        assert_eq!(pool.permits.available_permits(), 0);
        send.send(()).unwrap();
        waiter.await.unwrap().unwrap();
        drop(session);
        pool.wait_for_cleanup_async().await.unwrap();
    }
    // Public trusted-script policy: executable directive tokens are refused.
    #[test]
    fn trusted_scripts_reject_sqlite_policy_keywords() {
        for sql in [
            "SELECT 'pragma; attach; detach; load_extension'",
            "SELECT pragma_value, attach_count, detach_name, load_extension_status FROM t",
            "SELECT 1 AS load_extension",
            "SELECT load_extension FROM t",
            "SELECT 1 AS cafépragma, my$pragma FROM t",
            "-- PRAGMA foreign_keys=OFF\nSELECT 1",
            "/* ATTACH x */ SELECT 1",
        ] {
            assert!(super::validate_trusted_script(sql).is_ok(), "{sql}");
        }
        for sql in [
            "PRAGMA foreign_keys=OFF",
            "ATTACH 'other' AS other",
            "DETACH other",
            "SELECT load_extension('missing')",
            "SELECT load_extension /* comment */ ('missing')",
            "SELECT \"load_extension\" ('missing')",
        ] {
            assert!(super::validate_trusted_script(sql).is_err(), "{sql}");
        }
    }

    #[tokio::test]
    async fn trusted_script_dispatch_rechecks_policy_without_contacting_server() {
        use neotales_dbapi::{QueryOptions, Session};
        let pool = lazy_pool().await;
        let mut session = pool.acquire_libsql_session().await.unwrap();
        for sql in [
            "\u{FEFF}PRAGMA foreign_keys = OFF",
            "SELECT 1; \u{FEFF}PRAGMA synchronous = OFF",
            "EXPLAIN \u{FEFF}PRAGMA foreign_keys = OFF",
            "EXPLAIN \u{FEFF}QUERY \u{FEFF}PLAN \u{FEFF}PRAGMA writable_schema = ON",
            "\u{FEFF}COMMIT",
            "\u{FEFF}ATTACH 'x' AS y",
            "\u{FEFF}DETACH y",
            "\u{FEFF}load_extension('x')",
            "SELECT \"load_extension\"\u{FEFF}('x')",
            "EXPLAIN PRAGMA foreign_keys = OFF",
            "EXPLAIN /*c*/ QUERY PLAN PRAGMA writable_schema = ON",
            "SELECT 1; EXPLAIN PRAGMA synchronous = OFF",
            "EXPLAIN ATTACH 'x' AS y",
            "EXPLAIN QUERY PLAN DETACH y",
            "SELECT \"load_extension\"('x')",
            "SELECT [load_extension]('x')",
            "SELECT `load_extension`('x')",
            "PRAGMA foreign_keys=OFF",
            "ATTACH 'other' AS other",
            "DETACH other",
            "SELECT load_extension('missing')",
            "SELECT load_extension /* comment */ ('missing')",
            "SELECT \"load_extension\"('missing')",
            "SELECT `load_extension`('missing')",
            "SELECT [load_extension]('missing')",
            "SELECT 1; -- '\r\nCOMMIT",
        ] {
            assert_eq!(
                session.preflight_trusted_script(sql).unwrap_err().kind(),
                ErrorKind::InvalidArgument,
                "{sql}"
            );
            assert_eq!(
                session
                    .execute_trusted_script_async(sql, QueryOptions::new())
                    .await
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidArgument,
                "{sql}"
            );
        }
        for sql in [
            "SELECT load_extension\u{FEFF}('x')",
            "SELECT 1 AS commit\u{FEFF}suffix",
            "SELECT 1 AS pragma\u{FEFF}col",
            "SELECT 1 AS attach\u{FEFF}id",
            "SELECT '\u{FEFF}PRAGMA' AS ok",
            "SELECT 1 AS ok -- \u{FEFF}PRAGMA",
            "SELECT 1 AS \"\u{FEFF}PRAGMA\"",
            "EXPLAIN SELECT 1 AS pragma",
            "EXPLAIN QUERY PLAN SELECT 1 AS attach",
            "CREATE TABLE \"load_extension\" (id INTEGER)",
            "INSERT INTO main.\"load_extension\" (id) VALUES (1)",
            "SELECT \"load_extension\" FROM t",
            "SELECT 'pragma; attach; detach; load_extension'",
            "SELECT pragma_value, attach_count, detach_name, load_extension_status FROM t",
            "-- PRAGMA foreign_keys=OFF\nSELECT 1",
            "/* ATTACH x */ SELECT 1",
        ] {
            assert!(session.preflight_trusted_script(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn token_controls_are_invalid_arguments() {
        for token in ["a\r\nInjected: value", "a\n", "\t", "a\u{7f}", "a\0"] {
            assert_eq!(
                super::LibsqlConfig::remote("https://example.invalid", token)
                    .validate()
                    .unwrap_err()
                    .kind(),
                neotales_dbapi::ErrorKind::InvalidArgument
            );
        }
    }
    use super::{
        LibsqlConfig, budget, check_arity, check_one_statement, check_tx_options, map_error,
        map_write_error, silent,
    };
    use neotales_dbapi::{
        ConstraintKind, DbType, ErrorKind, ExecuteOptions, IsolationLevel, Parameter, TxOptions,
        Value,
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tracing_subscriber::{Layer, layer::SubscriberExt};

    struct CountLayer(Arc<AtomicUsize>);

    impl<S: tracing::Subscriber> Layer<S> for CountLayer {
        fn on_event(
            &self,
            _event: &tracing::Event<'_>,
            _context: tracing_subscriber::layer::Context<'_, S>,
        ) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn parameter() -> Parameter {
        Parameter::new(DbType::I64, Value::I64(1)).unwrap()
    }

    #[test]
    fn config_rejects_insecure_and_ambiguous_endpoints() {
        for endpoint in [
            "http://db.example.com",
            "ws://127.0.0.1:8080",
            "wss://db.example.com",
            "https://user:password@db.example.com",
            "https://db.example.com/path",
            "https://db.example.com?token=secret",
            "https://db.example.com#fragment",
            "https://db.example.com:0",
            "not a url",
        ] {
            assert!(
                LibsqlConfig::remote(endpoint, "token").validate().is_err(),
                "{endpoint}"
            );
        }
        assert!(
            LibsqlConfig::remote("libsql://db.example.com", "token")
                .validate()
                .is_ok()
        );
        assert!(
            LibsqlConfig::remote("https://db.example.com", "token")
                .validate()
                .is_ok()
        );
        // Hosted Turso's regional names have no special depth restrictions.
        assert!(
            LibsqlConfig::remote("libsql://demo-org.aws-us-east-1.turso.io", "token")
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn plaintext_requires_a_numeric_loopback_host() {
        assert!(
            LibsqlConfig::plaintext_loopback("http://127.0.0.1:8080", "")
                .unwrap()
                .validate()
                .is_ok()
        );
        assert!(
            LibsqlConfig::plaintext_loopback("http://[::1]:8080", "")
                .unwrap()
                .validate()
                .is_ok()
        );
        for endpoint in [
            "http://localhost:8080",
            "http://192.0.2.1:8080",
            "https://127.0.0.1:8080",
            "libsql://127.0.0.1:8080",
        ] {
            assert!(
                LibsqlConfig::plaintext_loopback(endpoint, "").is_err(),
                "{endpoint}"
            );
        }
    }

    #[test]
    fn config_debug_redacts_the_endpoint_and_token() {
        let config = LibsqlConfig::remote("https://secret.example.com", "very-secret-token");
        let rendered = format!("{config:?}");
        assert!(!rendered.contains("secret.example.com"));
        assert!(!rendered.contains("very-secret-token"));
        assert!(rendered.contains("[redacted]"));
    }

    #[test]
    fn scanner_accepts_one_statement_with_quoted_semicolons() {
        for sql in [
            "SELECT 1",
            "SELECT ';'",
            "SELECT \"a;b\"",
            "SELECT `a;b`",
            "SELECT [a;b]",
            "SELECT 1; -- trailing comment",
            "/* leading ; */ SELECT 1;;;",
        ] {
            assert!(check_one_statement(sql).is_ok(), "{sql}");
        }
        for sql in [
            "",
            ";",
            "SELECT 1; SELECT 2",
            "SELECT 'unterminated",
            "SELECT 1 /* unterminated",
        ] {
            assert!(check_one_statement(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn arity_counts_only_unquoted_placeholders() {
        let sql = "SELECT ?, '?', \"?\", `?col`, ? -- ?\n, /* ? */ ?";
        let parameters = [parameter(), parameter(), parameter()];
        assert!(check_arity(sql, &parameters).is_ok());
        assert!(check_arity(sql, &parameters[..2]).is_err());

        let indexed = "SELECT ?2, ?1";
        assert!(check_arity(indexed, &parameters[..2]).is_ok());
        assert!(check_arity(indexed, &parameters[..1]).is_err());
        assert!(check_arity("SELECT ?, ?1", &parameters[..2]).is_err());
        assert!(check_arity("SELECT ?0", &[]).is_err());
        assert_eq!(
            check_arity("SELECT :name", &[]).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }

    #[test]
    fn transaction_options_are_rejected_before_dispatch() {
        assert!(check_tx_options(TxOptions::default()).is_ok());
        assert!(
            check_tx_options(
                TxOptions::default()
                    .with_isolation(Some(IsolationLevel::Serializable))
                    .with_read_only(None)
            )
            .is_err()
        );
        assert!(
            check_tx_options(
                TxOptions::default()
                    .with_isolation(None)
                    .with_read_only(Some(true))
            )
            .is_err()
        );
        assert!(
            check_tx_options(
                TxOptions::default()
                    .with_isolation(None)
                    .with_read_only(Some(false))
            )
            .is_ok()
        );
    }

    #[test]
    fn zero_timeout_is_rejected() {
        assert!(budget(ExecuteOptions::default().with_timeout_ms(Some(0))).is_err());
        assert!(
            budget(ExecuteOptions::default().with_timeout_ms(Some(1)))
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn errors_discard_driver_text() {
        let error = map_error(libsql::Error::SqliteFailure(
            2067,
            "secret constraint name".to_owned(),
        ));
        assert_eq!(error.kind(), ErrorKind::Constraint);
        assert_eq!(error.constraint_kind(), Some(ConstraintKind::Unique));
        assert!(!format!("{error:?}").contains("secret"));

        assert_eq!(
            super::map_code(787).constraint_kind(),
            Some(ConstraintKind::ForeignKey)
        );
        assert_eq!(
            super::map_code(1299).constraint_kind(),
            Some(ConstraintKind::NotNull)
        );
        assert_eq!(
            super::map_code(275).constraint_kind(),
            Some(ConstraintKind::Check)
        );

        let error = map_write_error(libsql::Error::ConnectionFailed(
            "token secret and endpoint".to_owned(),
        ));
        assert_eq!(error.kind(), ErrorKind::WriteOutcomeUnknown);
        assert!(!format!("{error:?}").contains("secret"));
    }

    #[test]
    fn silent_future_suppresses_vendor_events() {
        let count = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry()
            .with(tracing_subscriber::filter::LevelFilter::TRACE)
            .with(CountLayer(Arc::clone(&count)));
        tracing::subscriber::with_default(subscriber, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            runtime.block_on(async {
                silent(async {
                    tracing::trace!("SELECT secret FROM table");
                })
                .await;
            });
        });
        assert_eq!(count.load(Ordering::Relaxed), 0);
    }
}

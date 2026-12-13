#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

use neotales_dbapi::{
    BufferedReader, Capabilities, DbError, DbFuture, Dialect, ErrorKind, ExecuteOptions,
    IsolationLevel, Parameter, Pool, PoolDefaults, QueryOptions, Reader, Row, RowLimit, Session,
    Transaction, TxOptions,
    pool::{AsyncPool, ConnectionManager, Lease, ManagedConnection, PoolConfig},
    query::{Ident, savepoint_statements},
};
use neotales_dbapi_tls::{TlsMode, TrustRoots, validate_loopback_host};
pub use neotales_mysql_wire::DecodePolicy;
use neotales_mysql_wire::{WireConfig, WireConn};
use std::{
    fmt,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use zeroize::Zeroizing;

/// TLS policy for a [`MySqlConfig`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum MySqlTls {
    /// Encrypt the connection, verify the server certificate against trusted roots (or the
    /// configured CA file), and verify the server host name.
    VerifyIdentity,
    /// Encrypt the connection without verifying the server certificate or host name.
    ///
    /// This accepts an attacker who can intercept the connection, exposing both session traffic
    /// and any TLS-permitted password authentication exchange. It is an explicit downgrade and is
    /// never selected automatically.
    Insecure,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TransportKind {
    Tls,
    PlaintextLoopback,
    PlaintextExplicit,
}

/// Validated `MySQL` pool configuration.
///
/// The password is zeroized when the configuration is dropped and is never included in `Debug`.
/// SQL, host names, database names, and credentials are not retained in error values.
pub struct MySqlConfig {
    host: String,
    port: u16,
    user: String,
    password: Option<Zeroizing<String>>,
    database: String,
    tls: MySqlTls,
    ca_file: Option<PathBuf>,
    transport: TransportKind,
    max_connections: u32,
    acquire_timeout: Duration,
    decode_policy: DecodePolicy,
}

impl MySqlConfig {
    /// Creates a TLS-required configuration that verifies the server identity.
    ///
    /// Built-in `WebPKI` roots are used until [`Self::ca_file`] selects a private bundle.
    /// The host, user, and database must be non-empty UTF-8 without NUL bytes; the port must be
    /// nonzero. A password is optional and must be supplied separately.
    #[must_use]
    pub fn new(
        host: impl Into<String>,
        port: u16,
        user: impl Into<String>,
        database: impl Into<String>,
    ) -> Self {
        Self {
            host: host.into(),
            port,
            user: user.into(),
            password: None,
            database: database.into(),
            tls: MySqlTls::VerifyIdentity,
            ca_file: None,
            transport: TransportKind::Tls,
            max_connections: 5,
            acquire_timeout: Duration::from_secs(5),
            decode_policy: DecodePolicy::StrictDbapi,
        }
    }

    /// Creates a no-TLS configuration for a numeric loopback host only.
    ///
    /// This is intended for a disposable local server. A host name such as `localhost` is rejected
    /// because name resolution can leave the loopback interface. No other constructor disables TLS
    /// without an explicit call to [`Self::plaintext`].
    ///
    /// # Errors
    /// Returns `InvalidArgument` unless the host is a numeric loopback address, or another field is
    /// invalid.
    pub fn plaintext_loopback(
        host: impl Into<String>,
        port: u16,
        user: impl Into<String>,
        database: impl Into<String>,
    ) -> Result<Self, DbError> {
        let mut config = Self::new(host, port, user, database);
        validate_loopback_host(&config.host)?;
        config.transport = TransportKind::PlaintextLoopback;
        config.validate()?;
        Ok(config)
    }

    /// Sets the password. Prefer a value loaded from the caller's secret store.
    #[must_use]
    pub fn password(mut self, password: impl Into<String>) -> Self {
        self.password = Some(Zeroizing::new(password.into()));
        self
    }

    /// Selects the TLS policy and clears any plaintext selection.
    #[must_use]
    pub fn tls(mut self, tls: MySqlTls) -> Self {
        self.tls = tls;
        self.transport = TransportKind::Tls;
        self
    }

    /// Explicitly disables TLS for a trusted private network connection.
    #[must_use]
    pub fn plaintext(mut self) -> Self {
        self.transport = TransportKind::PlaintextExplicit;
        self
    }

    /// Uses the given PEM CA bundle for [`MySqlTls::VerifyIdentity`].
    #[must_use]
    pub fn ca_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.ca_file = Some(path.into());
        self
    }

    /// Sets the maximum number of pooled physical connections. The default is five.
    #[must_use]
    pub fn max_connections(mut self, count: u32) -> Self {
        self.max_connections = count;
        self
    }

    /// Bounds waiting for a pooled connection, including opening a replacement. The default is
    /// five seconds.
    #[must_use]
    pub fn acquire_timeout(mut self, timeout: Duration) -> Self {
        self.acquire_timeout = timeout;
        self
    }

    /// Selects the row decoding policy for wire responses.
    #[must_use]
    pub fn decode_policy(mut self, policy: DecodePolicy) -> Self {
        self.decode_policy = policy;
        self
    }

    fn validate(&self) -> Result<(), DbError> {
        let millis = self.acquire_timeout.as_millis();
        if !valid_text(&self.host, 255)
            || self.port == 0
            || !valid_text(&self.user, 255)
            || self.database.is_empty()
            || self.database.len() > 64
            || self.database.as_bytes().contains(&0)
            || self
                .password
                .as_ref()
                .is_some_and(|value| value.as_bytes().contains(&0))
            || self.max_connections == 0
            || millis == 0
            || millis > i32::MAX as u128
            || self
                .ca_file
                .as_ref()
                .is_some_and(|path| path.as_os_str().is_empty())
            || self.tls == MySqlTls::Insecure && self.ca_file.is_some()
        {
            return Err(invalid());
        }
        if self.transport == TransportKind::PlaintextLoopback {
            validate_loopback_host(&self.host)?;
        }
        Ok(())
    }

    fn into_wire_and_pool_config(self) -> Result<(WireConfig, PoolConfig), DbError> {
        self.validate()?;
        let tls = match self.transport {
            TransportKind::PlaintextLoopback => TlsMode::PlaintextLoopbackOnly,
            TransportKind::PlaintextExplicit => TlsMode::Plaintext,
            TransportKind::Tls => match self.tls {
                MySqlTls::VerifyIdentity => {
                    let roots = match self.ca_file {
                        Some(path) => TrustRoots::PemFile(path),
                        None => TrustRoots::Webpki,
                    };
                    TlsMode::VerifyFull(roots)
                }
                MySqlTls::Insecure => TlsMode::InsecureEncrypted,
            },
        };
        let pool_config =
            PoolConfig::new(usize::try_from(self.max_connections).map_err(|_| invalid())?)
                .connect_timeout(self.acquire_timeout)
                .test_before_acquire(true);
        pool_config.validate()?;
        let wire_config = WireConfig::new(self.host, self.port, self.user, self.database, tls)
            .with_password(self.password)
            .with_connect_timeout(self.acquire_timeout)
            .with_decode_policy(self.decode_policy);
        wire_config.validate()?;
        Ok((wire_config, pool_config))
    }
}

impl fmt::Debug for MySqlConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MySqlConfig")
            .field("host", &"[redacted]")
            .field("port", &"[redacted]")
            .field("user", &"[redacted]")
            .field("password", &self.password.as_ref().map(|_| "[redacted]"))
            .field("database", &"[redacted]")
            .field("tls", &self.tls)
            .field("transport", &self.transport)
            .field("max_connections", &self.max_connections)
            .field("acquire_timeout", &self.acquire_timeout)
            .field("decode_policy", &self.decode_policy)
            .finish_non_exhaustive()
    }
}

fn valid_text(value: &str, maximum: usize) -> bool {
    !value.is_empty() && value.len() <= maximum && !value.as_bytes().contains(&0)
}

struct MySqlManagedConn {
    wire: WireConn,
    decode_policy: DecodePolicy,
}

impl ManagedConnection for MySqlManagedConn {
    fn is_alive(&self) -> bool {
        self.wire.is_healthy()
    }

    fn ping(&mut self) -> DbFuture<'_, ()> {
        Box::pin(async move { self.wire.ping().await })
    }

    fn reset(&mut self) -> DbFuture<'_, ()> {
        Box::pin(async move {
            if !self.wire.is_healthy() {
                return Err(DbError::new(ErrorKind::Connection));
            }
            self.wire.reset_connection().await
        })
    }
}

#[derive(Clone)]
struct MySqlManager {
    wire_config: WireConfig,
    tls_connector: Option<neotales_mysql_wire::TlsConnector>,
}

impl ConnectionManager for MySqlManager {
    type Conn = MySqlManagedConn;

    fn connect(&self) -> DbFuture<'_, Self::Conn> {
        Box::pin(async move {
            let wire =
                WireConn::connect_with_connector(&self.wire_config, self.tls_connector.as_ref())
                    .await?;
            Ok(MySqlManagedConn {
                wire,
                decode_policy: self.wire_config.decode_policy,
            })
        })
    }
}

/// `MySQL` pool implementing the driver-neutral [`neotales_dbapi`] traits.
#[derive(Clone)]
pub struct MySqlPoolProvider {
    pool: AsyncPool<MySqlManager>,
    dialect: Dialect,
}

impl fmt::Debug for MySqlPoolProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MySqlPoolProvider")
            .field("dialect", &self.dialect)
            .finish_non_exhaustive()
    }
}

impl MySqlPoolProvider {
    /// Opens the pool and establishes at least one physical connection for `MySQL`.
    ///
    /// # Errors
    /// Returns `InvalidArgument` for invalid configuration, `Timeout` when the acquisition budget
    /// elapses, or a sanitized `Connection` error. No driver text is retained.
    pub async fn connect(config: MySqlConfig) -> Result<Self, DbError> {
        Self::connect_with_dialect(config, Dialect::MySql).await
    }

    /// Opens the pool and establishes at least one physical connection for the given dialect
    /// (`Dialect::MySql` or `Dialect::MariaDb`).
    ///
    /// # Errors
    /// Returns `InvalidArgument` for invalid configuration, `Timeout` when the acquisition budget
    /// elapses, or a sanitized `Connection` error.
    pub async fn connect_with_dialect(
        config: MySqlConfig,
        dialect: Dialect,
    ) -> Result<Self, DbError> {
        let (wire_config, pool_config) = config.into_wire_and_pool_config()?;
        let tls_cfg = wire_config.clone();
        let tls_connector = tokio::task::spawn_blocking(move || tls_cfg.build_tls_connector())
            .await
            .map_err(|_| DbError::new(ErrorKind::Connection))??;
        let pool = AsyncPool::new(
            MySqlManager {
                wire_config,
                tls_connector,
            },
            pool_config,
        )?;
        // Eagerly establish one physical connection so bad credentials or TLS fail at connect().
        let lease = match pool.acquire().await {
            Ok(lease) => lease,
            Err(error) => {
                pool.close();
                let _ = pool.wait_for_cleanup().await;
                return Err(error);
            }
        };
        drop(lease);
        Ok(Self { pool, dialect })
    }

    /// Acquires one exclusive concrete session.
    ///
    /// Callers that hold a session-level lock and cannot guarantee an explicit release must call
    /// [`MySqlSession::discard`] before dropping the session. That marks the physical connection
    /// for discard instead of returning it to the pool with the lock still held.
    ///
    /// # Errors
    /// Returns `Timeout` when the acquisition budget elapses, a sanitized `Connection` error,
    /// or `Unsupported` when the session's character sets or SQL mode are unsafe to scan.
    pub async fn acquire_mysql_session(&self) -> Result<MySqlSession, DbError> {
        MySqlSession::acquire(&self.pool, self.dialect).await
    }

    /// Acquires one exclusive session. Drop the session to return or discard its connection.
    ///
    /// # Errors
    /// Returns `Timeout` when the acquisition budget elapses, a sanitized `Connection` error,
    /// or `Unsupported` when the session's character sets or SQL mode are unsafe to scan.
    pub async fn acquire_mysql(&self) -> Result<Box<dyn Session>, DbError> {
        Ok(Box::new(self.acquire_mysql_session().await?))
    }

    /// Closes the pool and waits for background connection resets/cleanups to finish.
    pub async fn close(&self) {
        self.pool.close();
        let _ = self.pool.wait_for_cleanup().await;
    }
}

impl Pool for MySqlPoolProvider {
    fn dialect(&self) -> Option<Dialect> {
        Some(self.dialect)
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
            .with_transactions(true)
            .with_isolation_level(true)
            .with_read_only_transactions(true)
            .with_trusted_scripts(true)
    }

    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        Box::pin(
            async move { Ok(Box::new(self.acquire_mysql_session().await?) as Box<dyn Session>) },
        )
    }

    fn close(&self) {
        self.pool.close();
    }

    fn wait_for_cleanup_async(&self) -> DbFuture<'_, ()> {
        Box::pin(async move { self.pool.wait_for_cleanup().await })
    }
}

/// Concrete `MySQL` session acquired by [`MySqlPoolProvider::acquire_mysql_session`].
///
/// Dropping a normally completed session returns its connection to the pool. A caller that owns a
/// session-level `GET_LOCK` and is cancelled cannot run an explicit release, so it must call
/// [`Self::discard`] before dropping. The discard marks the physical connection for close.
pub struct MySqlSession {
    connection: Lease<MySqlManager>,
    interrupted: Arc<AtomicBool>,
    in_transaction: bool,
    dialect: Dialect,
    decode_policy: DecodePolicy,
}

impl fmt::Debug for MySqlSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MySqlSession")
            .field("dialect", &self.dialect)
            .finish_non_exhaustive()
    }
}

impl MySqlSession {
    async fn acquire(pool: &AsyncPool<MySqlManager>, dialect: Dialect) -> Result<Self, DbError> {
        let deadline = tokio::time::Instant::now()
            .checked_add(pool.config().connect_timeout)
            .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))?;
        tokio::time::timeout_at(deadline, async {
            let connection = pool.acquire().await?;
            Self::from_lease(connection, dialect).await
        })
        .await
        .map_err(|_| DbError::new(ErrorKind::Timeout))?
    }

    async fn from_lease(
        mut connection: Lease<MySqlManager>,
        dialect: Dialect,
    ) -> Result<Self, DbError> {
        let decode_policy = connection
            .conn()
            .map_or(DecodePolicy::StrictDbapi, |conn| conn.decode_policy);
        let verify_limit = RowLimit::new(4, 16 * 1024)?;
        {
            let mut guard = connection.guard()?;

            // Standalone statements and the migration dirty marker depend on autocommit.
            // Establish it explicitly, then read it back. A pooled or inherited session must
            // not silently keep autocommit=0 and defer every write to an unmanaged transaction.
            guard
                .conn_mut()
                .wire
                .execute_text("SET SESSION autocommit = 1")
                .await?;
            let sets = guard
                .conn_mut()
                .wire
                .fetch_text("SELECT @@SESSION.autocommit", verify_limit)
                .await?;
            if first_scalar_i64(&sets)? != 1 {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            // We send UTF-8 SQL. Never scan a session whose server-side parser
            // could interpret those bytes using a multibyte encoding such as GBK.
            let sets = guard
                .conn_mut()
                .wire
                .fetch_text(
                    "SELECT @@SESSION.character_set_client = 'utf8mb4' AND \
                     @@SESSION.character_set_connection = 'utf8mb4' AND \
                     @@SESSION.character_set_results = 'utf8mb4'",
                    verify_limit,
                )
                .await?;
            if first_scalar_i64(&sets)? != 1 {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            // The scanner assumes backslash escapes and double-quoted strings. Sessions that
            // inherit NO_BACKSLASH_ESCAPES or ANSI_QUOTES would make quote boundaries ambiguous,
            // so fail closed rather than guess.
            let sets = guard
                .conn_mut()
                .wire
                .fetch_text("SELECT @@SESSION.sql_mode", verify_limit)
                .await?;
            let mode = first_scalar_string(&sets)?;
            if [b"NO_BACKSLASH_ESCAPES".as_slice(), b"ANSI_QUOTES"]
                .iter()
                .any(|unsafe_mode| contains_ascii_case_insensitive(mode.as_bytes(), unsafe_mode))
            {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            guard.finish(true);
        }
        Ok(Self {
            connection,
            interrupted: Arc::new(AtomicBool::new(false)),
            in_transaction: false,
            dialect,
            decode_policy,
        })
    }

    /// Marks this session's physical connection for discard when the session is dropped.
    ///
    /// Use this when the caller owns a session-level lock and cannot guarantee that an explicit
    /// release will run, for example across a cancellable future. The connection is closed instead
    /// of being returned to the pool, so `MySQL` releases its session locks on disconnect.
    pub fn discard(&mut self) {
        self.invalidate();
    }

    fn ensure_live(&mut self) -> Result<(), DbError> {
        let alive = self
            .connection
            .conn()
            .is_some_and(|conn| conn.wire.is_healthy());
        if self.interrupted.load(Ordering::Acquire) || !alive {
            self.connection.discard();
            Err(DbError::new(ErrorKind::Connection))
        } else {
            Ok(())
        }
    }

    fn invalidate(&mut self) {
        self.interrupted.store(true, Ordering::Release);
        self.connection.discard();
    }

    async fn execute_inner(
        &mut self,
        sql: &str,
        parameters: &[Parameter],
        budget: Option<Duration>,
    ) -> Result<u64, DbError> {
        let mut guard = self.connection.guard()?;
        let future = guard.conn_mut().wire.execute_binary(sql, parameters);
        let result = match budget {
            None => future.await,
            Some(duration) => match tokio::time::timeout(duration, future).await {
                Ok(result) => result,
                Err(_) => return Err(DbError::new(ErrorKind::WriteOutcomeUnknown)),
            },
        };
        if result.is_ok() {
            guard.finish(true);
        }
        result
    }

    async fn fetch_inner(
        &mut self,
        sql: &str,
        parameters: &[Parameter],
        limit: RowLimit,
    ) -> Result<Vec<Row>, DbError> {
        let mut guard = self.connection.guard()?;
        let result = guard
            .conn_mut()
            .wire
            .fetch_binary(sql, parameters, limit)
            .await;
        match result {
            Ok(sets) => {
                guard.finish(true);
                Ok(sets.into_iter().next().unwrap_or_default())
            }
            Err(error) => Err(error),
        }
    }

    async fn execute_script_inner(
        &mut self,
        sql: &str,
        budget: Option<Duration>,
    ) -> Result<(), DbError> {
        let mut guard = self.connection.guard()?;
        let future = guard.conn_mut().wire.execute_text(sql);
        let result = match budget {
            None => future.await,
            Some(duration) => match tokio::time::timeout(duration, future).await {
                Ok(result) => result,
                Err(_) => return Err(DbError::new(ErrorKind::WriteOutcomeUnknown)),
            },
        };
        match result {
            Ok(_) => {
                guard.finish(true);
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    async fn begin_inner(&mut self, options: TxOptions) -> Result<(), DbError> {
        let mut guard = self.connection.guard()?;
        if let Some(isolation) = options.isolation {
            let level = match isolation {
                IsolationLevel::Serializable => "SERIALIZABLE",
                IsolationLevel::RepeatableRead => "REPEATABLE READ",
                IsolationLevel::ReadCommitted => "READ COMMITTED",
                IsolationLevel::ReadUncommitted => "READ UNCOMMITTED",
                _ => return Err(DbError::new(ErrorKind::Unsupported)),
            };
            let sql = format!("SET TRANSACTION ISOLATION LEVEL {level}");
            guard.conn_mut().wire.execute_text(&sql).await?;
        }
        let access = match options.read_only {
            Some(true) => " READ ONLY",
            Some(false) => " READ WRITE",
            None => "",
        };
        let sql = format!("START TRANSACTION{access}");
        guard.conn_mut().wire.execute_text(&sql).await?;
        guard.finish(true);
        self.in_transaction = true;
        Ok(())
    }
}

fn first_scalar_i64(sets: &[Vec<Row>]) -> Result<i64, DbError> {
    let row = sets
        .first()
        .and_then(|rows| rows.first())
        .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
    row.get_ordinal::<i64>(0)
}

fn first_scalar_string(sets: &[Vec<Row>]) -> Result<String, DbError> {
    let row = sets
        .first()
        .and_then(|rows| rows.first())
        .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
    row.get_ordinal::<String>(0)
}

impl Drop for MySqlSession {
    fn drop(&mut self) {
        if self.in_transaction || self.interrupted.load(Ordering::Acquire) {
            self.connection.discard();
        }
    }
}

impl neotales_dbapi::DiscardableSession for MySqlSession {
    fn discard(&mut self) {
        Self::discard(self);
    }
}

impl Session for MySqlSession {
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
        let scan = scan_sql(sql)?;
        check_no_transaction_control(sql, &scan)?;
        check_no_session_state_change(sql, &scan, self.decode_policy)?;
        check_no_indirect_execution(sql, &scan)?;
        check_no_executable_comment(&scan)
    }
    fn as_discardable(&mut self) -> Option<&mut dyn neotales_dbapi::DiscardableSession> {
        Some(self)
    }

    fn dialect(&self) -> Option<Dialect> {
        Some(self.dialect)
    }

    fn execute_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, u64> {
        Box::pin(async move {
            options.prepare_execute_provider(PoolDefaults::default())?;
            let budget = budget(options.provider_execute_options())?;
            let (resolved_sql, parameters) = options.resolve_for_dialect(sql, self.dialect)?;
            let scan = scan_sql(&resolved_sql)?;
            check_one_statement(&scan)?;
            check_arity(&scan, &parameters)?;
            check_no_transaction_control(&resolved_sql, &scan)?;
            check_no_session_state_change(&resolved_sql, &scan, self.decode_policy)?;
            check_no_indirect_execution(&resolved_sql, &scan)?;
            check_no_executable_comment(&scan)?;
            self.ensure_live()?;
            let flight = Flight::new(&self.interrupted);
            match self.execute_inner(&resolved_sql, &parameters, budget).await {
                Ok(rows) => {
                    flight.disarm();
                    Ok(rows)
                }
                Err(error) => {
                    self.invalidate();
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
            let (resolved_sql, parameters) = options.resolve_for_dialect(sql, self.dialect)?;
            let scan = scan_sql(&resolved_sql)?;
            check_one_statement(&scan)?;
            check_arity(&scan, &parameters)?;
            check_no_transaction_control(&resolved_sql, &scan)?;
            check_no_session_state_change(&resolved_sql, &scan, self.decode_policy)?;
            check_no_indirect_execution(&resolved_sql, &scan)?;
            check_no_executable_comment(&scan)?;
            self.ensure_live()?;
            let flight = Flight::new(&self.interrupted);
            let result = match budget {
                None => self.fetch_inner(&resolved_sql, &parameters, limit).await,
                Some(duration) => {
                    match tokio::time::timeout(
                        duration,
                        self.fetch_inner(&resolved_sql, &parameters, limit),
                    )
                    .await
                    {
                        Ok(result) => result,
                        Err(_) => Err(DbError::new(ErrorKind::WriteOutcomeUnknown)),
                    }
                }
            };
            match result {
                Ok(rows) => {
                    flight.disarm();
                    Ok(Box::new(BufferedReader::new(rows)) as Box<dyn Reader + 'a>)
                }
                Err(error) => {
                    self.invalidate();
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
            self.ensure_live()?;
            let flight = Flight::new(&self.interrupted);
            match self.execute_script_inner(sql, budget).await {
                Ok(()) => {
                    flight.disarm();
                    Ok(())
                }
                Err(error) => {
                    self.invalidate();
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
            self.ensure_live()?;
            let flight = Flight::new(&self.interrupted);
            if let Err(error) = self.begin_inner(options).await {
                self.invalidate();
                return Err(error);
            }
            flight.disarm();
            Ok(Box::new(MySqlTransaction {
                session: self,
                done: false,
            }) as Box<dyn Transaction<'a>>)
        })
    }
}

struct MySqlTransaction<'session> {
    session: &'session mut MySqlSession,
    done: bool,
}

impl<'session> Transaction<'session> for MySqlTransaction<'session> {
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
        let scan = scan_sql(sql)?;
        check_no_transaction_control(sql, &scan)?;
        check_no_implicit_commit(sql, &scan)?;
        check_no_session_state_change(sql, &scan, self.session.decode_policy)?;
        check_no_indirect_execution(sql, &scan)?;
        check_no_executable_comment(&scan)
    }
    fn dialect(&self) -> Option<Dialect> {
        Some(self.session.dialect)
    }

    fn execute_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, u64> {
        Box::pin(async move {
            options.prepare_execute_provider(PoolDefaults::default())?;
            let budget = budget(options.provider_execute_options())?;
            let (resolved_sql, parameters) =
                options.resolve_for_dialect(sql, self.session.dialect)?;
            let scan = scan_sql(&resolved_sql)?;
            check_one_statement(&scan)?;
            check_arity(&scan, &parameters)?;
            check_no_transaction_control(&resolved_sql, &scan)?;
            check_no_implicit_commit(&resolved_sql, &scan)?;
            check_no_session_state_change(&resolved_sql, &scan, self.session.decode_policy)?;
            check_no_indirect_execution(&resolved_sql, &scan)?;
            check_no_executable_comment(&scan)?;
            self.session.ensure_live()?;
            let flight = Flight::new(&self.session.interrupted);
            let result = self
                .session
                .execute_inner(&resolved_sql, &parameters, budget)
                .await;
            match result {
                Ok(rows) => {
                    flight.disarm();
                    Ok(rows)
                }
                Err(error) => {
                    self.session.invalidate();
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
            let (resolved_sql, parameters) =
                options.resolve_for_dialect(sql, self.session.dialect)?;
            let scan = scan_sql(&resolved_sql)?;
            check_one_statement(&scan)?;
            check_arity(&scan, &parameters)?;
            check_no_transaction_control(&resolved_sql, &scan)?;
            check_no_implicit_commit(&resolved_sql, &scan)?;
            check_no_session_state_change(&resolved_sql, &scan, self.session.decode_policy)?;
            check_no_indirect_execution(&resolved_sql, &scan)?;
            check_no_executable_comment(&scan)?;
            self.session.ensure_live()?;
            let flight = Flight::new(&self.session.interrupted);
            let result = match budget {
                None => {
                    self.session
                        .fetch_inner(&resolved_sql, &parameters, limit)
                        .await
                }
                Some(duration) => {
                    match tokio::time::timeout(
                        duration,
                        self.session.fetch_inner(&resolved_sql, &parameters, limit),
                    )
                    .await
                    {
                        Ok(result) => result,
                        Err(_) => Err(DbError::new(ErrorKind::WriteOutcomeUnknown)),
                    }
                }
            };
            match result {
                Ok(rows) => {
                    flight.disarm();
                    Ok(Box::new(BufferedReader::new(rows)) as Box<dyn Reader + 'a>)
                }
                Err(error) => {
                    self.session.invalidate();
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
            let result = self.session.execute_script_inner(sql, budget).await;
            match result {
                Ok(()) => {
                    flight.disarm();
                    Ok(())
                }
                Err(error) => {
                    self.session.invalidate();
                    Err(error)
                }
            }
        })
    }

    fn commit_async(self: Box<Self>) -> DbFuture<'session, ()> {
        Box::pin(async move {
            let mut this = *self;
            if let Err(error) = this.session.ensure_live() {
                this.session.in_transaction = false;
                this.done = true;
                return Err(error);
            }
            let flight = Flight::new(&this.session.interrupted);
            let result = match this.session.connection.guard() {
                Ok(mut guard) => {
                    let res = guard.conn_mut().wire.execute_text("COMMIT").await;
                    if res.is_ok() {
                        guard.finish(true);
                    }
                    res
                }
                Err(error) => Err(error),
            };
            this.session.in_transaction = false;
            this.done = true;
            if result.is_ok() {
                flight.disarm();
                Ok(())
            } else {
                this.session.invalidate();
                Err(DbError::new(ErrorKind::CommitOutcomeUnknown))
            }
        })
    }

    fn rollback_async(self: Box<Self>) -> DbFuture<'session, ()> {
        Box::pin(async move {
            let mut this = *self;
            if let Err(error) = this.session.ensure_live() {
                this.session.in_transaction = false;
                this.done = true;
                return Err(error);
            }
            let flight = Flight::new(&this.session.interrupted);
            let result = match this.session.connection.guard() {
                Ok(mut guard) => {
                    let res = guard.conn_mut().wire.execute_text("ROLLBACK").await;
                    if res.is_ok() {
                        guard.finish(true);
                    }
                    res
                }
                Err(error) => Err(error),
            };
            this.session.in_transaction = false;
            this.done = true;
            if result.is_ok() {
                flight.disarm();
                Ok(())
            } else {
                this.session.invalidate();
                Err(DbError::new(ErrorKind::Connection))
            }
        })
    }

    fn savepoint_async<'tx>(&'tx mut self, name: &'tx str) -> DbFuture<'tx, ()> {
        Box::pin(async move {
            let ident = Ident::new(name)?;
            let (sql, _, _) = savepoint_statements(self.session.dialect, &ident)?;
            self.run_savepoint_sql(&sql).await
        })
    }

    fn release_savepoint_async<'tx>(&'tx mut self, name: &'tx str) -> DbFuture<'tx, ()> {
        Box::pin(async move {
            let ident = Ident::new(name)?;
            let (_, release_sql, _) = savepoint_statements(self.session.dialect, &ident)?;
            let sql = release_sql.ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            self.run_savepoint_sql(&sql).await
        })
    }

    fn rollback_to_savepoint_async<'tx>(&'tx mut self, name: &'tx str) -> DbFuture<'tx, ()> {
        Box::pin(async move {
            let ident = Ident::new(name)?;
            let (_, _, rollback_sql) = savepoint_statements(self.session.dialect, &ident)?;
            self.run_savepoint_sql(&rollback_sql).await
        })
    }

    fn poison(&mut self) {
        self.session.invalidate();
    }
}

impl MySqlTransaction<'_> {
    async fn run_savepoint_sql(&mut self, sql: &str) -> Result<(), DbError> {
        self.session.ensure_live()?;
        let flight = Flight::new(&self.session.interrupted);
        let result = match self.session.connection.guard() {
            Ok(mut guard) => {
                let res = guard.conn_mut().wire.execute_text(sql).await;
                if res.is_ok() {
                    guard.finish(true);
                }
                res
            }
            Err(error) => Err(error),
        };
        match result {
            Ok(_) => {
                flight.disarm();
                Ok(())
            }
            Err(error) => {
                self.session.invalidate();
                Err(error)
            }
        }
    }
}

impl Drop for MySqlTransaction<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.session.invalidate();
            self.session.in_transaction = false;
            self.done = true;
        }
    }
}

/// Marks an operation as in flight. If its future is dropped before completion, the session is
/// poisoned and its physical connection is discarded instead of being returned to the pool.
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

fn budget(options: ExecuteOptions) -> Result<Option<Duration>, DbError> {
    match options.timeout_ms {
        None => Ok(None),
        Some(0) => Err(invalid()),
        Some(millis) => Ok(Some(Duration::from_millis(millis))),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ScanState {
    Normal,
    Single,
    Double,
    Backtick,
    LineComment,
    BlockComment,
}

#[derive(Debug)]
struct Scan {
    /// Byte offset of the first code byte of each non-empty statement.
    statements: Vec<usize>,
    placeholders: usize,
    executable_comment: bool,
}

/// Conservatively scans statement boundaries, placeholders, and executable comments.
/// Both `MySQL` `/*! ... */` and `MariaDB` `/*M! ... */` forms are recorded, including a
/// lowercase `/*m!` form rejected conservatively.
#[allow(clippy::too_many_lines)] // A single state machine keeps boundary handling auditable.
fn scan_sql(sql: &str) -> Result<Scan, DbError> {
    if sql.as_bytes().contains(&0) {
        return Err(invalid());
    }
    let bytes = sql.as_bytes();
    let mut state = ScanState::Normal;
    let mut statements = Vec::new();
    let mut placeholders = 0usize;
    let mut executable_comment = false;
    let mut start: Option<usize> = None;
    let mut index = 0usize;
    while index < bytes.len() {
        let byte = bytes[index];
        match state {
            ScanState::Normal => {
                if matches!(byte, b' ' | b'\t' | b'\r' | b'\n' | 0x0b | 0x0c) {
                    index += 1;
                    continue;
                }
                match byte {
                    b'#' => {
                        state = ScanState::LineComment;
                        index += 1;
                    }
                    b'-' if bytes.get(index + 1) == Some(&b'-')
                        && bytes
                            .get(index + 2)
                            .is_some_and(|next| next.is_ascii_whitespace() || *next < 0x20) =>
                    {
                        state = ScanState::LineComment;
                        index += 2;
                    }
                    b'/' if bytes.get(index + 1) == Some(&b'*') => {
                        let marker = bytes.get(index + 2).copied();
                        executable_comment |= marker == Some(b'!')
                            || matches!(marker, Some(b'M' | b'm'))
                                && bytes.get(index + 3) == Some(&b'!');
                        state = ScanState::BlockComment;
                        index += 2;
                    }
                    b';' => {
                        if let Some(statement) = start.take() {
                            statements.push(statement);
                        } else if statements.is_empty() {
                            return Err(invalid());
                        }
                        index += 1;
                    }
                    b'\'' => {
                        start.get_or_insert(index);
                        state = ScanState::Single;
                        index += 1;
                    }
                    b'"' => {
                        start.get_or_insert(index);
                        state = ScanState::Double;
                        index += 1;
                    }
                    b'`' => {
                        start.get_or_insert(index);
                        state = ScanState::Backtick;
                        index += 1;
                    }
                    b'?' => {
                        start.get_or_insert(index);
                        placeholders = placeholders.checked_add(1).ok_or_else(invalid)?;
                        index += 1;
                    }
                    _ => {
                        start.get_or_insert(index);
                        index += 1;
                    }
                }
            }
            ScanState::Single => {
                if byte == b'\\' {
                    index += 2;
                } else if byte == b'\'' {
                    if bytes.get(index + 1) == Some(&b'\'') {
                        index += 2;
                    } else {
                        state = ScanState::Normal;
                        index += 1;
                    }
                } else {
                    index += 1;
                }
            }
            ScanState::Double => {
                if byte == b'\\' {
                    index += 2;
                } else if byte == b'"' {
                    if bytes.get(index + 1) == Some(&b'"') {
                        index += 2;
                    } else {
                        state = ScanState::Normal;
                        index += 1;
                    }
                } else {
                    index += 1;
                }
            }
            ScanState::Backtick => {
                if byte == b'`' {
                    if bytes.get(index + 1) == Some(&b'`') {
                        index += 2;
                    } else {
                        state = ScanState::Normal;
                        index += 1;
                    }
                } else {
                    index += 1;
                }
            }
            ScanState::LineComment => {
                if byte == b'\n' {
                    state = ScanState::Normal;
                }
                index += 1;
            }
            ScanState::BlockComment => {
                if byte == b'*' && bytes.get(index + 1) == Some(&b'/') {
                    state = ScanState::Normal;
                    index += 2;
                } else {
                    index += 1;
                }
            }
        }
    }
    if !matches!(state, ScanState::Normal | ScanState::LineComment) {
        return Err(invalid());
    }
    if let Some(statement) = start {
        statements.push(statement);
    }
    if statements.is_empty() {
        return Err(invalid());
    }
    Ok(Scan {
        statements,
        placeholders,
        executable_comment,
    })
}

fn check_one_statement(scan: &Scan) -> Result<(), DbError> {
    if scan.statements.len() == 1 {
        Ok(())
    } else {
        Err(invalid())
    }
}

fn check_arity(scan: &Scan, parameters: &[Parameter]) -> Result<(), DbError> {
    if scan.placeholders == parameters.len() {
        Ok(())
    } else {
        Err(invalid())
    }
}

fn leading_token(sql: &str, start: usize) -> Option<&[u8]> {
    let bytes = sql.as_bytes();
    if !bytes.get(start)?.is_ascii_alphabetic() {
        return None;
    }
    let mut end = start;
    while bytes
        .get(end)
        .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_' || *byte == b'$')
    {
        end += 1;
    }
    Some(&bytes[start..end])
}

fn token_is(token: &[u8], candidates: &[&[u8]]) -> bool {
    candidates
        .iter()
        .any(|candidate| token.eq_ignore_ascii_case(candidate))
}

const TRANSACTION_CONTROL: &[&[u8]] = &[
    b"BEGIN",
    b"COMMIT",
    b"ROLLBACK",
    b"SAVEPOINT",
    b"RELEASE",
    b"START",
    b"XA",
];

const UNSAFE_INDIRECT: &[&[u8]] = &[b"CALL", b"EXECUTE", b"PREPARE"];

const IMPLICIT_COMMIT: &[&[u8]] = &[
    b"ALTER",
    b"ANALYZE",
    b"BEGIN",
    b"CACHE",
    b"CHANGE",
    b"COMMIT",
    b"CREATE",
    b"DROP",
    b"FLUSH",
    b"GRANT",
    b"IMPORT",
    b"INSTALL",
    b"LOAD",
    b"LOCK",
    b"OPTIMIZE",
    b"PURGE",
    b"RELEASE",
    b"RENAME",
    b"REPAIR",
    b"RESET",
    b"REVOKE",
    b"ROLLBACK",
    b"SAVEPOINT",
    b"SET",
    b"START",
    b"STOP",
    b"TRUNCATE",
    b"UNINSTALL",
    b"UNLOCK",
    b"XA",
];

fn check_no_transaction_control(sql: &str, scan: &Scan) -> Result<(), DbError> {
    for start in &scan.statements {
        if leading_token(sql, *start).is_some_and(|token| token_is(token, TRANSACTION_CONTROL)) {
            return Err(invalid());
        }
    }
    Ok(())
}

fn check_no_implicit_commit(sql: &str, scan: &Scan) -> Result<(), DbError> {
    if scan.executable_comment {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    for start in &scan.statements {
        if leading_token(sql, *start).is_some_and(|token| token_is(token, IMPLICIT_COMMIT)) {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
    }
    Ok(())
}

fn check_no_session_state_change(
    sql: &str,
    scan: &Scan,
    decode_policy: DecodePolicy,
) -> Result<(), DbError> {
    if scan.statements.iter().any(|start| {
        leading_token(sql, *start).is_some_and(|token| token.eq_ignore_ascii_case(b"USE"))
    }) {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    let sets_a_variable = scan.statements.iter().any(|start| {
        leading_token(sql, *start).is_some_and(|token| token.eq_ignore_ascii_case(b"SET"))
    });
    let blocks_timezone = decode_policy == DecodePolicy::Extended
        && contains_ascii_case_insensitive(sql.as_bytes(), b"time_zone");
    if sets_a_variable
        && (blocks_timezone
            || [
                b"autocommit".as_slice(),
                b"sql_mode",
                b"transaction",
                b"names",
                b"character",
                b"charset",
                b"collation",
            ]
            .iter()
            .any(|needle| contains_ascii_case_insensitive(sql.as_bytes(), needle)))
    {
        Err(DbError::new(ErrorKind::Unsupported))
    } else {
        Ok(())
    }
}

fn check_no_indirect_execution(sql: &str, scan: &Scan) -> Result<(), DbError> {
    for start in &scan.statements {
        if leading_token(sql, *start).is_some_and(|token| token_is(token, UNSAFE_INDIRECT)) {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
    }
    Ok(())
}

fn check_no_executable_comment(scan: &Scan) -> Result<(), DbError> {
    if scan.executable_comment {
        Err(DbError::new(ErrorKind::Unsupported))
    } else {
        Ok(())
    }
}

fn contains_ascii_case_insensitive(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty()
        && haystack
            .windows(needle.len())
            .any(|window| window.eq_ignore_ascii_case(needle))
}

fn invalid() -> DbError {
    DbError::new(ErrorKind::InvalidArgument)
}

#[cfg(test)]
mod checkout_tests;

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn setup_verification_uses_checkout_deadline() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        async fn packet(socket: &mut tokio::net::TcpStream, seq: u8, body: &[u8]) {
            let length = u32::try_from(body.len()).unwrap().to_le_bytes();
            socket
                .write_all(&[length[0], length[1], length[2], seq])
                .await
                .unwrap();
            socket.write_all(body).await.unwrap();
        }
        async fn read(socket: &mut tokio::net::TcpStream) -> Vec<u8> {
            let mut header = [0; 4];
            socket.read_exact(&mut header).await.unwrap();
            let length = usize::from(header[0])
                | (usize::from(header[1]) << 8)
                | (usize::from(header[2]) << 16);
            let mut body = vec![0; length];
            socket.read_exact(&mut body).await.unwrap();
            body
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (setup_sent, setup_seen) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            // Protocol 4.1, secure connection, plugin auth, length-encoded auth, deprecated EOF.
            let caps: u32 =
                1 | (1 << 9) | (1 << 13) | (1 << 15) | (1 << 19) | (1 << 21) | (1 << 24);
            let mut greeting = vec![10];
            greeting.extend_from_slice(b"8.4.0\0");
            greeting.extend_from_slice(&1u32.to_le_bytes());
            greeting.extend_from_slice(b"01234567\0");
            greeting.extend_from_slice(&caps.to_le_bytes()[..2]);
            greeting.push(45);
            greeting.extend_from_slice(&2u16.to_le_bytes());
            greeting.extend_from_slice(&caps.to_le_bytes()[2..]);
            greeting.push(21);
            greeting.extend_from_slice(&[0; 10]);
            greeting.extend_from_slice(b"890123456789\0mysql_native_password\0");
            packet(&mut socket, 0, &greeting).await;
            read(&mut socket).await;
            packet(&mut socket, 2, &[0, 0, 0, 2, 0, 0, 0]).await;
            let setup = read(&mut socket).await;
            assert_eq!(&setup[1..], b"SET SESSION autocommit = 1");
            setup_sent.send(()).unwrap();
            // No setup reply: the client must close this incomplete checkout itself.
            let mut byte = [0];
            assert_eq!(socket.read(&mut byte).await.unwrap(), 0);
        });
        let config = MySqlConfig::plaintext_loopback("127.0.0.1", port, "app", "appdb")
            .unwrap()
            .acquire_timeout(std::time::Duration::from_millis(100));
        let (wire_config, pool_config) = config.into_wire_and_pool_config().unwrap();
        let pool = neotales_dbapi::pool::AsyncPool::new(
            super::MySqlManager {
                wire_config,
                tls_connector: None,
            },
            pool_config,
        )
        .unwrap();
        let result = super::MySqlSession::acquire(&pool, neotales_dbapi::Dialect::MySql).await;
        setup_seen.await.unwrap();
        assert_eq!(result.unwrap_err().kind(), ErrorKind::Timeout);
        pool.wait_for_cleanup().await.unwrap();
        assert_eq!(pool.unused_slots(), pool.config().max_connections);
        peer.await.unwrap();
    }
    use super::{
        DecodePolicy, MySqlConfig, MySqlTls, check_arity, check_no_executable_comment,
        check_no_implicit_commit, check_no_indirect_execution, check_no_session_state_change,
        check_no_transaction_control, check_one_statement, scan_sql,
    };
    use neotales_dbapi::{DbType, ErrorKind, Parameter, Value};

    fn parameter() -> Parameter {
        Parameter::new(DbType::I64, Value::I64(1)).unwrap()
    }

    #[test]
    fn scanner_counts_only_unquoted_placeholders() {
        let sql = "SELECT ?, '?', \"?\", `?col`, ? -- ?\n, /* ? */ ?";
        assert_eq!(scan_sql(sql).unwrap().placeholders, 3);
        let parameters = [parameter(), parameter(), parameter()];
        assert!(check_arity(&scan_sql(sql).unwrap(), &parameters).is_ok());
    }

    #[test]
    fn scanner_handles_backslash_and_doubled_quotes() {
        assert_eq!(
            scan_sql("SELECT 'it\\'s ?', 'a''b ?'")
                .unwrap()
                .placeholders,
            0
        );
        assert_eq!(scan_sql("SELECT 'a''?b'").unwrap().placeholders, 0);
        assert_eq!(scan_sql("SELECT 'a?b'").unwrap().placeholders, 0);
    }

    #[test]
    fn scanner_rejects_unterminated_forms() {
        for sql in [
            "SELECT 'unterminated",
            "SELECT \"unterminated",
            "SELECT `unterminated",
            "SELECT 1 /* unterminated",
        ] {
            assert_eq!(
                scan_sql(sql).unwrap_err().kind(),
                ErrorKind::InvalidArgument,
                "{sql}"
            );
        }
    }

    #[test]
    fn scanner_rejects_empty_and_leading_semicolons() {
        for sql in ["", "   ", "-- only a comment", "; SELECT 1"] {
            assert_eq!(
                scan_sql(sql).unwrap_err().kind(),
                ErrorKind::InvalidArgument,
                "{sql}"
            );
        }
    }

    #[test]
    fn one_statement_rejects_batches() {
        let scan = scan_sql("SELECT 1; SELECT 2").unwrap();
        assert_eq!(
            check_one_statement(&scan).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert!(check_one_statement(&scan_sql("SELECT 1; -- trailing").unwrap()).is_ok());
        assert!(check_one_statement(&scan_sql("SELECT ';'").unwrap()).is_ok());
    }

    #[test]
    fn arity_mismatch_is_rejected() {
        let scan = scan_sql("SELECT ?, ?").unwrap();
        assert_eq!(
            check_arity(&scan, &[parameter()]).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }

    #[test]
    fn transaction_control_is_rejected_on_any_statement() {
        for sql in [
            "COMMIT",
            " start transaction read only",
            "/* lead */ ROLLBACK",
            "BEGIN",
            "XA START 'x'",
            "SELECT 1; COMMIT",
        ] {
            let scan = scan_sql(sql).unwrap();
            assert_eq!(
                check_no_transaction_control(sql, &scan).unwrap_err().kind(),
                ErrorKind::InvalidArgument,
                "{sql}"
            );
        }
        let scan = scan_sql("SELECT 'COMMIT', \"BEGIN\"").unwrap();
        assert!(check_no_transaction_control("SELECT 'COMMIT', \"BEGIN\"", &scan).is_ok());
    }

    #[test]
    fn implicit_commit_commands_are_rejected_inside_transactions() {
        for sql in [
            "CREATE TABLE t (id BIGINT)",
            " ALTER TABLE t ADD COLUMN x BIGINT",
            "DROP TABLE t",
            "SET autocommit = 1",
            "SELECT 1; TRUNCATE TABLE t",
        ] {
            let scan = scan_sql(sql).unwrap();
            assert_eq!(
                check_no_implicit_commit(sql, &scan).unwrap_err().kind(),
                ErrorKind::Unsupported,
                "{sql}"
            );
        }
        let scan = scan_sql("INSERT INTO t VALUES (1); SELECT 1").unwrap();
        assert!(check_no_implicit_commit("INSERT INTO t VALUES (1); SELECT 1", &scan).is_ok());
        let scan = scan_sql("SELECT 1; /*!40101 SET autocommit=0 */").unwrap();
        assert_eq!(
            check_no_implicit_commit("SELECT 1; /*!40101 SET autocommit=0 */", &scan)
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
    }

    #[test]
    fn session_state_changes_are_rejected_conservatively() {
        for sql in [
            "SET autocommit = 0",
            "SET SESSION autocommit=0",
            "SET @@session.autocommit = 0",
            "SELECT 1; SET autocommit = 1",
            "SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES'",
            "SET SESSION sql_mode = 'ANSI_QUOTES'",
            "SET @@SESSION.sql_mode = CONCAT(@@sql_mode, ',NO_BACKSLASH_ESCAPES')",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET SESSION transaction_isolation = 'READ-COMMITTED'",
        ] {
            let scan = scan_sql(sql).unwrap();
            assert_eq!(
                check_no_session_state_change(sql, &scan, DecodePolicy::StrictDbapi)
                    .unwrap_err()
                    .kind(),
                ErrorKind::Unsupported,
                "{sql}"
            );
        }
        let scan = scan_sql("SELECT 'autocommit' AS word").unwrap();
        assert!(
            check_no_session_state_change(
                "SELECT 'autocommit' AS word",
                &scan,
                DecodePolicy::StrictDbapi,
            )
            .is_ok()
        );
        let scan = scan_sql("SET SESSION time_zone = '+00:00'").unwrap();
        assert!(
            check_no_session_state_change(
                "SET SESSION time_zone = '+00:00'",
                &scan,
                DecodePolicy::StrictDbapi,
            )
            .is_ok()
        );
        assert_eq!(
            check_no_session_state_change(
                "SET SESSION time_zone = '+02:00'",
                &scan,
                DecodePolicy::Extended,
            )
            .unwrap_err()
            .kind(),
            ErrorKind::Unsupported
        );
    }

    #[test]
    fn changing_database_is_rejected_in_scripts() {
        for sql in ["USE other_db", "SELECT 1; /* comment */ uSe `other_db`"] {
            let scan = scan_sql(sql).unwrap();
            assert_eq!(
                check_no_session_state_change(sql, &scan, DecodePolicy::StrictDbapi)
                    .unwrap_err()
                    .kind(),
                ErrorKind::Unsupported
            );
        }
    }

    #[test]
    fn changing_connection_charset_is_rejected() {
        for sql in [
            "SET NAMES gbk",
            "SET /* comment */ NaMeS gbk",
            "SET CHARACTER SET gbk",
            "SET CHARSET gbk",
            "SET @@session.character_set_client = gbk",
            "SET SESSION character_set_connection = gbk",
            "SET SESSION collation_connection = gbk_chinese_ci",
            "SELECT 1; SET NAMES gbk",
        ] {
            let scan = scan_sql(sql).unwrap();
            assert_eq!(
                check_no_session_state_change(sql, &scan, DecodePolicy::StrictDbapi)
                    .unwrap_err()
                    .kind(),
                ErrorKind::Unsupported,
                "{sql}"
            );
        }
    }

    #[test]
    fn ansi_quotes_payload_is_one_statement_only_without_ansi_quotes() {
        let payload = "SELECT 1 AS \"a\\\"; COMMIT; SELECT 1 -- \"";
        let scan = scan_sql(payload).unwrap();
        assert_eq!(scan.statements.len(), 1);
        assert!(check_no_transaction_control(payload, &scan).is_ok());
    }

    #[test]
    fn indirect_execution_and_executable_comments_are_rejected() {
        for sql in [
            "CALL do_something()",
            "EXECUTE prepared_statement",
            "PREPARE statement FROM 'SELECT 1'",
            "SELECT 1; EXECUTE statement",
        ] {
            let scan = scan_sql(sql).unwrap();
            assert_eq!(
                check_no_indirect_execution(sql, &scan).unwrap_err().kind(),
                ErrorKind::Unsupported,
                "{sql}"
            );
        }
        let scan = scan_sql("SELECT 'CALL' AS word").unwrap();
        assert!(check_no_indirect_execution("SELECT 'CALL' AS word", &scan).is_ok());
        for sql in [
            "SELECT 1 /*!50000 , 2 */",
            "SELECT 1 /*M! , 2 */",
            "SELECT 1 /*M!100000 , 2 */",
            "SELECT 1 /*m! , 2 */",
        ] {
            let scan = scan_sql(sql).unwrap();
            assert_eq!(
                check_no_executable_comment(&scan).unwrap_err().kind(),
                ErrorKind::Unsupported,
                "{sql}"
            );
        }
        let scan = scan_sql("SELECT 1 /* ordinary comment */ AS value").unwrap();
        assert!(check_no_executable_comment(&scan).is_ok());
        let scan = scan_sql("SELECT 1 /* M! not executable */ AS value").unwrap();
        assert!(check_no_executable_comment(&scan).is_ok());
    }

    #[test]
    fn plaintext_requires_numeric_loopback() {
        assert!(MySqlConfig::plaintext_loopback("127.0.0.1", 3306, "root", "test").is_ok());
        assert!(MySqlConfig::plaintext_loopback("::1", 3306, "root", "test").is_ok());
        for host in ["localhost", "db.example.com", "0.0.0.0", "192.0.2.1"] {
            assert_eq!(
                MySqlConfig::plaintext_loopback(host, 3306, "root", "test")
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidArgument,
                "{host}"
            );
        }
    }

    #[test]
    fn configuration_validation_rejects_invalid_values() {
        let config = MySqlConfig::new("", 3306, "root", "test");
        assert_eq!(
            config.validate().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        let config = MySqlConfig::new("db.example.com", 0, "root", "test");
        assert_eq!(
            config.validate().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        let config = MySqlConfig::new("db.example.com", 3306, "root", "test").max_connections(0);
        assert_eq!(
            config.validate().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        let config = MySqlConfig::new("db.example.com", 3306, "root", "test")
            .acquire_timeout(std::time::Duration::ZERO);
        assert_eq!(
            config.validate().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        let config = MySqlConfig::new("db.example.com", 3306, "root", "test")
            .tls(MySqlTls::Insecure)
            .ca_file("/tmp/ca.pem");
        assert_eq!(
            config.validate().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }

    #[test]
    fn debug_redacts_connection_identity() {
        let config =
            MySqlConfig::new("db.example.com", 3306, "app", "app").password("secret-value");
        let debug = format!("{config:?}");
        for value in ["db.example.com", "app", "secret-value", "3306"] {
            assert!(!debug.contains(value), "{debug} contains {value}");
        }
    }
}

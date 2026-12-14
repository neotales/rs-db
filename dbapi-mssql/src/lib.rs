#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

use futures_util::TryStreamExt;
use neotales_dbapi::{
    BufferedReader, Capabilities, ConstraintKind, DbError, DbFuture, DbType, Dialect, ErrorKind,
    ExecuteOptions, IsolationLevel, Parameter, Pool, PoolDefaults, QueryOptions, Reader, Row,
    RowLimit, Session, Transaction, TxOptions, Value,
    collect::BoundedRowCollector,
    pool::{AsyncPool, ConnectionManager, Lease, ManagedConnection, PoolConfig},
    query::{Ident, savepoint_statements},
};
use std::{
    fmt::{self, Write as _},
    io::Read as _,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

const MAX_CA_FILE_BYTES: u64 = 4 * 1024 * 1024;
use tiberius::{AuthMethod, Client, ColumnData, Config, EncryptionLevel, Query, QueryItem};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use tracing::{Dispatch, instrument::WithSubscriber};
use zeroize::Zeroizing;

/// Days between `0001-01-01` and Unix epoch (`1970-01-01`).
const YEAR_1_TO_UNIX_DAYS: i64 = 719_162;
/// Days between `1900-01-01` and Unix epoch (`1970-01-01`).
const YEAR_1900_TO_UNIX_DAYS: i64 = 25_567;

type MssqlTcpClient = Client<Compat<TcpStream>>;

fn silence_dispatch() -> Dispatch {
    Dispatch::none()
}

fn build_tiberius_query<'q>(
    sql: &'q str,
    parameters: &'q [Parameter],
) -> Result<Query<'q>, DbError> {
    let mut query = Query::new(sql);
    for parameter in parameters {
        match parameter.value() {
            Value::Null(DbType::Bool) => query.bind(ColumnData::Bit(None)),
            Value::Null(DbType::I64) => query.bind(ColumnData::I64(None)),
            Value::Null(DbType::F64) => query.bind(ColumnData::F64(None)),
            Value::Null(DbType::Text | DbType::Decimal | DbType::Json | DbType::Untyped) => {
                query.bind(ColumnData::String(None));
            }
            Value::Null(DbType::Bytes) => query.bind(ColumnData::Binary(None)),
            Value::Null(DbType::Uuid) => query.bind(ColumnData::Guid(None)),
            Value::Null(DbType::Date) => query.bind(ColumnData::Date(None)),
            Value::Null(DbType::Timestamp) => query.bind(ColumnData::DateTime2(None)),
            Value::Null(DbType::TimestampTz) => query.bind(ColumnData::DateTimeOffset(None)),
            Value::Bool(value) => query.bind(*value),
            Value::I64(value) => query.bind(*value),
            Value::F64(value) => {
                if !value.is_finite() {
                    return Err(invalid());
                }
                query.bind(*value);
            }
            Value::Text(value) | Value::Decimal(value) | Value::Json(value) => {
                query.bind(value.as_str());
            }
            Value::Bytes(value) => query.bind(value.as_slice()),
            Value::Uuid(bytes) => query.bind(tiberius::Uuid::from_bytes(*bytes)),
            Value::Date(days) => {
                let tds_days =
                    u32::try_from(i64::from(*days) + YEAR_1_TO_UNIX_DAYS).map_err(|_| invalid())?;
                query.bind(ColumnData::Date(Some(tiberius::time::Date::new(tds_days))));
            }
            Value::Timestamp(micros) => {
                query.bind(ColumnData::DateTime2(Some(unix_micros_to_datetime2(
                    *micros,
                )?)));
            }
            Value::TimestampTz(micros) => {
                query.bind(ColumnData::DateTimeOffset(Some(
                    tiberius::time::DateTimeOffset::new(unix_micros_to_datetime2(*micros)?, 0),
                )));
            }
            _ => return Err(DbError::new(ErrorKind::Unsupported)),
        }
    }
    Ok(query)
}

fn unix_micros_to_datetime2(micros: i64) -> Result<tiberius::time::DateTime2, DbError> {
    const MICROS_PER_DAY: i64 = 86_400_000_000;
    let unix_days = micros.div_euclid(MICROS_PER_DAY);
    let rem_micros = micros.rem_euclid(MICROS_PER_DAY);
    let tds_days = u32::try_from(unix_days + YEAR_1_TO_UNIX_DAYS).map_err(|_| invalid())?;
    let time = tiberius::time::Time::new(u64::try_from(rem_micros).map_err(|_| invalid())?, 6);
    Ok(tiberius::time::DateTime2::new(
        tiberius::time::Date::new(tds_days),
        time,
    ))
}

/// TLS policy for [`MssqlConfig`].
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum MssqlTls {
    /// Require encryption and verify the server certificate chain and host name against `WebPKI`
    /// roots.
    VerifyIdentity,
    /// Require encryption and pin the server certificate or trust CA bundle by DER/PEM file path.
    ///
    /// Note: passes the file to Tiberius as a CA certificate trust bundle (`trust_cert_ca_bundle`)
    /// rather than raw SPKI leaf pinning; hostname/SAN verification still applies against that
    /// trust root. Suitable for private servers or custom internal CAs.
    PinnedCertificate(PathBuf),
    /// Require encryption but do not verify the server certificate or host name.
    ///
    /// This accepts an attacker who can intercept the connection and is an explicit downgrade.
    Insecure,
    /// Connect without TLS transport encryption only when the configured host is loopback
    /// (`127.0.0.0/8` or `::1`), never a DNS hostname such as `localhost`.
    ///
    /// Sets `EncryptionLevel::NotSupported` in Tiberius. Validation rejects non-loopback hosts.
    PlaintextLoopbackOnly,
    /// Connect without TLS transport encryption for any host.
    ///
    /// Sets `EncryptionLevel::NotSupported` in Tiberius. Intended only for controlled local or
    /// private environments.
    Plaintext,
}

/// Validated SQL Server pool configuration.
///
/// The password is zeroized on drop and never rendered by `Debug`.
pub struct MssqlConfig {
    host: String,
    port: u16,
    user: String,
    password: Zeroizing<String>,
    database: String,
    tls: MssqlTls,
    max_connections: u32,
    acquire_timeout: Duration,
    extended_types: bool,
}

impl MssqlConfig {
    /// Creates a configuration that requires verified TLS.
    ///
    /// The host, user, and database must be non-empty UTF-8 without NUL bytes; password must not
    /// contain NUL bytes; the port must be nonzero.
    #[must_use]
    pub fn new(
        host: impl Into<String>,
        port: u16,
        user: impl Into<String>,
        password: impl Into<String>,
        database: impl Into<String>,
    ) -> Self {
        Self {
            host: host.into(),
            port,
            user: user.into(),
            password: Zeroizing::new(password.into()),
            database: database.into(),
            tls: MssqlTls::VerifyIdentity,
            max_connections: 5,
            acquire_timeout: Duration::from_secs(5),
            extended_types: false,
        }
    }

    /// Selects the TLS policy.
    #[must_use]
    pub fn tls(mut self, tls: MssqlTls) -> Self {
        self.tls = tls;
        self
    }

    /// Sets the maximum number of pooled connections. The default is five.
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

    /// Enables decoding of extended SQL Server types (`DECIMAL`, `UNIQUEIDENTIFIER`, temporal
    /// columns) as UTF-8 text instead of returning [`ErrorKind::Decode`]. Disabled by default for
    /// strict `neotales-dbapi` parity.
    #[must_use]
    pub fn extended_types(mut self, enabled: bool) -> Self {
        self.extended_types = enabled;
        self
    }

    fn validate(&self) -> Result<(), DbError> {
        let millis = self.acquire_timeout.as_millis();
        if !valid_text(&self.host, 255)
            || self.port == 0
            || !valid_text(&self.user, 255)
            || self.password.as_bytes().contains(&0)
            || !valid_text(&self.database, 128)
            || self.max_connections == 0
            || millis == 0
            || millis > i32::MAX as u128
            || match &self.tls {
                MssqlTls::PinnedCertificate(path) => path.as_os_str().is_empty(),
                MssqlTls::PlaintextLoopbackOnly => !is_loopback_host(&self.host),
                MssqlTls::VerifyIdentity | MssqlTls::Insecure | MssqlTls::Plaintext => false,
            }
        {
            return Err(invalid());
        }
        Ok(())
    }

    async fn tiberius_config(&self) -> Result<Config, DbError> {
        let mut cfg = Config::new();
        let host = self
            .host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(&self.host);
        cfg.host(host);
        cfg.port(self.port);
        cfg.database(&self.database);
        cfg.authentication(AuthMethod::sql_server(&self.user, self.password.as_str()));
        cfg.application_name("neotales-dbapi-mssql");
        cfg.handshake_timeout(Some(self.acquire_timeout));
        match &self.tls {
            MssqlTls::VerifyIdentity => {
                cfg.encryption(EncryptionLevel::Required);
                cfg.trust_webpki_roots();
            }
            MssqlTls::PinnedCertificate(path) => {
                cfg.encryption(EncryptionLevel::Required);
                let path = path.clone();
                let bytes = tokio::task::spawn_blocking(move || read_ca_bundle_bounded(&path))
                    .await
                    .map_err(|_| invalid())??;
                cfg.trust_cert_ca_bundle(bytes);
            }
            MssqlTls::Insecure => {
                cfg.encryption(EncryptionLevel::Required);
                cfg.trust_cert();
            }
            MssqlTls::PlaintextLoopbackOnly | MssqlTls::Plaintext => {
                cfg.encryption(EncryptionLevel::NotSupported);
            }
        }
        Ok(cfg)
    }
}

#[cfg(test)]
mod security_tests;

fn is_loopback_host(host: &str) -> bool {
    let stripped = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    stripped
        .parse::<std::net::IpAddr>()
        .is_ok_and(|addr| addr.is_loopback())
}

impl fmt::Debug for MssqlConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MssqlConfig")
            .field("host", &"[redacted]")
            .field("port", &"[redacted]")
            .field("user", &"[redacted]")
            .field("password", &"[redacted]")
            .field("database", &"[redacted]")
            .field("tls", &self.tls)
            .field("max_connections", &self.max_connections)
            .field("acquire_timeout", &self.acquire_timeout)
            .field("extended_types", &self.extended_types)
            .finish_non_exhaustive()
    }
}

fn valid_text(value: &str, maximum: usize) -> bool {
    !value.is_empty() && value.len() <= maximum && !value.as_bytes().contains(&0)
}

fn read_ca_bundle_bounded(path: &Path) -> Result<Vec<u8>, DbError> {
    #[cfg(unix)]
    let file = {
        use rustix::fs::{Mode, OFlags, open};
        std::fs::File::from(
            open(
                path,
                OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|_| invalid())?,
        )
    };
    #[cfg(not(unix))]
    let file = std::fs::File::open(path).map_err(|_| invalid())?;
    let metadata = file.metadata().map_err(|_| invalid())?;
    if !metadata.is_file() || metadata.len() > MAX_CA_FILE_BYTES {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    file.take(MAX_CA_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| invalid())?;
    if bytes.is_empty() || bytes.len() as u64 > MAX_CA_FILE_BYTES {
        return Err(invalid());
    }
    Ok(bytes)
}

struct MssqlManagedConn {
    client: MssqlTcpClient,
    alive: bool,
    extended_types: bool,
}

impl MssqlManagedConn {
    async fn run_simple(&mut self, sql: &str) -> Result<(), DbError> {
        let res = async {
            let mut stream = self.client.simple_query(sql).await.map_err(map_error)?;
            while stream.try_next().await.map_err(map_error)?.is_some() {}
            Ok(())
        }
        .with_subscriber(silence_dispatch())
        .await;
        if res.is_err() {
            self.alive = false;
        }
        res
    }

    async fn query_one_i64_pair(&mut self, sql: &str) -> Result<(i64, i64), DbError> {
        let res = async {
            let mut stream = self.client.simple_query(sql).await.map_err(map_error)?;
            let mut found = None;
            while let Some(item) = stream.try_next().await.map_err(map_error)? {
                if let QueryItem::Row(row) = item
                    && found.is_none()
                {
                    let mut iter = row.into_iter();
                    let first = iter
                        .next()
                        .ok_or_else(|| DbError::new(ErrorKind::Missing))?;
                    let second = iter
                        .next()
                        .ok_or_else(|| DbError::new(ErrorKind::Missing))?;
                    let a = decode_scalar_i64(&first)?;
                    let b = decode_scalar_i64(&second)?;
                    found = Some((a, b));
                }
            }
            found.ok_or_else(|| DbError::new(ErrorKind::Missing))
        }
        .with_subscriber(silence_dispatch())
        .await;
        if res.is_err() {
            self.alive = false;
        }
        res
    }

    // execute_async and migration ledger checks require real TDS affected-row counts.
    // NOCOUNT can be inherited from server login defaults or retained by a pooled session.
    async fn restore_row_counts(&mut self) -> Result<(), DbError> {
        self.run_simple("SET NOCOUNT OFF").await?;
        if self
            .query_one_i64("SELECT CAST(@@OPTIONS & 512 AS BIGINT)")
            .await?
            != 0
        {
            self.alive = false;
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        Ok(())
    }

    async fn query_one_i64(&mut self, sql: &str) -> Result<i64, DbError> {
        let res = async {
            let mut stream = self.client.simple_query(sql).await.map_err(map_error)?;
            let mut found = None;
            while let Some(item) = stream.try_next().await.map_err(map_error)? {
                if let QueryItem::Row(row) = item
                    && found.is_none()
                {
                    let first = row
                        .into_iter()
                        .next()
                        .ok_or_else(|| DbError::new(ErrorKind::Missing))?;
                    found = Some(decode_scalar_i64(&first)?);
                }
            }
            found.ok_or_else(|| DbError::new(ErrorKind::Missing))
        }
        .with_subscriber(silence_dispatch())
        .await;
        if res.is_err() {
            self.alive = false;
        }
        res
    }
}

impl ManagedConnection for MssqlManagedConn {
    fn is_alive(&self) -> bool {
        self.alive
    }

    fn ping(&mut self) -> DbFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.query_one_i64("SELECT CAST(1 AS BIGINT)").await?;
            Ok(())
        })
    }

    fn reset(&mut self) -> DbFuture<'_, ()> {
        Box::pin(async move {
            if !self.alive {
                return Err(DbError::new(ErrorKind::Connection));
            }
            self.run_simple("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")
                .await?;
            self.restore_row_counts().await
        })
    }
}

#[derive(Clone)]
struct MssqlManager {
    host: String,
    port: u16,
    tiberius_config: Arc<Config>,
    connect_timeout: Duration,
    extended_types: bool,
}

impl ConnectionManager for MssqlManager {
    type Conn = MssqlManagedConn;

    fn connect(&self) -> DbFuture<'_, Self::Conn> {
        Box::pin(async move {
            #[allow(deprecated)]
            let _ = rustls::crypto::ring::default_provider().install_default();
            let host = self
                .host
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(&self.host);
            let port = self.port;
            let deadline = tokio::time::Instant::now()
                .checked_add(self.connect_timeout)
                .ok_or_else(invalid)?;
            let cfg = Config::clone(&self.tiberius_config);
            let client = Box::pin(
                async {
                    let tcp = tokio::time::timeout_at(deadline, TcpStream::connect((host, port)))
                        .await
                        .map_err(|_| DbError::new(ErrorKind::Timeout))?
                        .map_err(|err| {
                            if err.kind() == std::io::ErrorKind::TimedOut {
                                DbError::new(ErrorKind::Timeout)
                            } else {
                                DbError::new(ErrorKind::Connection)
                            }
                        })?;
                    let _ = tcp.set_nodelay(true);
                    Box::pin(tokio::time::timeout_at(
                        deadline,
                        Client::connect(cfg, tcp.compat_write()),
                    ))
                    .await
                    .map_err(|_| DbError::new(ErrorKind::Timeout))?
                    .map_err(map_error)
                }
                .with_subscriber(silence_dispatch()),
            )
            .await?;
            Ok(MssqlManagedConn {
                client,
                alive: true,
                extended_types: self.extended_types,
            })
        })
    }
}

/// SQL Server pool implementing the driver-neutral [`neotales_dbapi`] traits.
#[derive(Clone)]
pub struct MssqlPoolProvider {
    pool: AsyncPool<MssqlManager>,
}

impl fmt::Debug for MssqlPoolProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MssqlPoolProvider")
    }
}

impl MssqlPoolProvider {
    /// Opens the pool and establishes at least one physical connection.
    ///
    /// # Errors
    /// Returns `InvalidArgument` for invalid configuration, `Timeout` when the acquisition budget
    /// elapses, or a sanitized `Connection` error.
    pub async fn connect(config: MssqlConfig) -> Result<Self, DbError> {
        config.validate()?;
        let tiberius_config = Arc::new(config.tiberius_config().await?);
        let max = usize::try_from(config.max_connections).map_err(|_| invalid())?;
        let pool_config = PoolConfig::new(max)
            .connect_timeout(config.acquire_timeout)
            .test_before_acquire(true);
        pool_config.validate()?;
        let manager = MssqlManager {
            host: config.host,
            port: config.port,
            tiberius_config,
            connect_timeout: config.acquire_timeout,
            extended_types: config.extended_types,
        };
        let pool = AsyncPool::new(manager, pool_config)?;
        // Establish and verify at least one physical connection eagerly.
        let session = match MssqlSession::acquire(&pool).await {
            Ok(session) => session,
            Err(error) => {
                pool.close();
                let _ = pool.wait_for_cleanup().await;
                return Err(error);
            }
        };
        drop(session);
        Ok(Self { pool })
    }

    /// Acquires one exclusive session. Drop the session to return or discard its connection.
    ///
    /// # Errors
    /// Returns `Timeout` when the acquisition budget elapses, or a sanitized `Connection` error.
    pub async fn acquire_mssql(&self) -> Result<Box<dyn Session>, DbError> {
        Ok(Box::new(MssqlSession::acquire(&self.pool).await?) as Box<dyn Session>)
    }

    /// Acquires one exclusive session as its concrete type.
    ///
    /// This exists for operations that need a provider-specific transaction boundary,
    /// such as [`MssqlSession::begin_app_locked_async`]. Prefer [`Pool::acquire_async`]
    /// for ordinary driver-neutral work. Drop the session to return or discard its
    /// connection.
    ///
    /// # Errors
    /// Returns `Timeout` when the acquisition budget elapses, or a sanitized `Connection` error.
    pub async fn acquire_mssql_session(&self) -> Result<MssqlSession, DbError> {
        MssqlSession::acquire(&self.pool).await
    }

    /// Closes the pool and waits for checked-out sessions and cleanup tasks to finish.
    pub async fn close(&self) {
        self.pool.close();
        let _ = self.pool.wait_for_cleanup().await;
    }
}

impl Pool for MssqlPoolProvider {
    fn dialect(&self) -> Option<Dialect> {
        Some(Dialect::Mssql)
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
            .with_transactions(true)
            .with_isolation_level(true)
            .with_read_only_transactions(false)
            .with_trusted_scripts(true)
    }

    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        Box::pin(async move {
            Ok(Box::new(MssqlSession::acquire(&self.pool).await?) as Box<dyn Session>)
        })
    }

    fn close(&self) {
        self.pool.close();
    }

    fn wait_for_cleanup_async(&self) -> DbFuture<'_, ()> {
        Box::pin(async move { self.pool.wait_for_cleanup().await })
    }
}

/// An exclusive SQL Server session.
///
/// Obtained from [`MssqlPoolProvider::acquire_mssql_session`] when a caller needs the
/// provider-specific [`Self::begin_app_locked_async`] boundary. Drop it to return or
/// discard the physical connection. Caller SQL is still subject to the same restricted
/// statement paths as the driver-neutral [`Session`] trait.
pub struct MssqlSession {
    connection: Lease<MssqlManager>,
    interrupted: Arc<AtomicBool>,
    in_transaction: bool,
}

impl fmt::Debug for MssqlSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MssqlSession")
    }
}

impl MssqlSession {
    async fn acquire(pool: &AsyncPool<MssqlManager>) -> Result<Self, DbError> {
        let deadline = tokio::time::Instant::now()
            .checked_add(pool.config().connect_timeout)
            .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))?;
        tokio::time::timeout_at(deadline, Self::establish(pool))
            .await
            .map_err(|_| DbError::new(ErrorKind::Timeout))?
    }

    async fn establish(pool: &AsyncPool<MssqlManager>) -> Result<Self, DbError> {
        let mut connection = pool.acquire().await?;
        {
            let mut guard = connection.guard()?;
            let conn = guard.conn_mut();
            // Standalone writes and transaction boundaries assume SQL Server's default autocommit
            // mode. Establish it and read the session option bit back.
            conn.run_simple("SET IMPLICIT_TRANSACTIONS OFF").await?;
            let options = conn
                .query_one_i64("SELECT CAST(@@OPTIONS AS BIGINT)")
                .await?;
            if options & 2 != 0 {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            conn.restore_row_counts().await?;
            // A pooled session keeps its last isolation level. Reset to SQL Server's default and
            // read it back so a caller cannot inherit another transaction's isolation.
            conn.run_simple("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                .await?;
            let isolation = conn
                .query_one_i64(
                    "SELECT CAST(transaction_isolation_level AS BIGINT) \
                     FROM sys.dm_exec_sessions WHERE session_id = @@SPID",
                )
                .await?;
            if isolation != 2 {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            guard.finish(true);
        }
        Ok(Self {
            connection,
            interrupted: Arc::new(AtomicBool::new(false)),
            in_transaction: false,
        })
    }

    fn ensure_live(&mut self) -> Result<(), DbError> {
        let alive = self.connection.conn().is_some_and(|conn| conn.alive);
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

    async fn reset_isolation(&mut self) -> Result<(), DbError> {
        let mut guard = self.connection.guard()?;
        let res = guard
            .conn_mut()
            .run_simple("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .await;
        if res.is_ok() {
            guard.finish(true);
        }
        res
    }

    // A successful TDS completion alone does not prove BEGIN/COMMIT ran: for example,
    // SET NOEXEC can suppress execution. An absent response or unexpected state is fatal.
    async fn verify_transaction_state(&mut self, expected: i64) -> Result<(), DbError> {
        let mut guard = self.connection.guard()?;
        let res = guard
            .conn_mut()
            .query_one_i64_pair("SELECT CAST(@@TRANCOUNT AS BIGINT), CAST(XACT_STATE() AS BIGINT)")
            .await;
        let (count, state) = res?;
        if count == expected && state == expected {
            guard.finish(true);
            Ok(())
        } else {
            Err(DbError::new(ErrorKind::Connection))
        }
    }

    async fn execute_inner(
        &mut self,
        sql: &str,
        parameters: &[Parameter],
        budget: Option<Duration>,
    ) -> Result<u64, DbError> {
        let query = build_tiberius_query(sql, parameters)?;
        let mut guard = self.connection.guard()?;
        let conn = guard.conn_mut();
        let future = query
            .execute(&mut conn.client)
            .with_subscriber(silence_dispatch());
        let result = match budget {
            None => future.await.map_err(map_write_error),
            Some(duration) => match tokio::time::timeout(duration, future).await {
                Ok(result) => result.map_err(map_write_error),
                Err(_) => return Err(DbError::new(ErrorKind::WriteOutcomeUnknown)),
            },
        };
        match result {
            Ok(done) => {
                guard.finish(true);
                Ok(done.total())
            }
            Err(err) => {
                conn.alive = false;
                Err(err)
            }
        }
    }

    async fn fetch_inner(
        &mut self,
        sql: &str,
        parameters: &[Parameter],
        limit: RowLimit,
    ) -> Result<Vec<Vec<Row>>, DbError> {
        let query = build_tiberius_query(sql, parameters)?;
        let mut guard = self.connection.guard()?;
        let conn = guard.conn_mut();
        let extended = conn.extended_types;
        let res: Result<Vec<Vec<Row>>, DbError> = async {
            let mut stream = query
                .query(&mut conn.client)
                .await
                .map_err(map_write_error)?;
            let mut collector = BoundedRowCollector::new(limit);
            let mut current_result_idx: Option<usize> = None;
            let mut shared_names: Option<Arc<[Arc<str>]>> = None;
            let mut deferred_error: Option<DbError> = None;

            while let Some(item) = stream.try_next().await.map_err(map_write_error)? {
                match item {
                    QueryItem::Metadata(meta) => {
                        if deferred_error.is_some() {
                            continue;
                        }
                        if current_result_idx != Some(meta.result_index()) {
                            current_result_idx = Some(meta.result_index());
                            shared_names = None;
                            if let Err(err) = collector.begin_set() {
                                if err.kind() == ErrorKind::Overflow {
                                    return Err(err);
                                }
                                deferred_error = Some(err);
                            }
                        }
                    }
                    QueryItem::Row(tds_row) => {
                        if deferred_error.is_some() {
                            continue;
                        }
                        let decoded = decode_tiberius_row(
                            tds_row,
                            limit.max_columns(),
                            &mut shared_names,
                            extended,
                        );
                        match decoded {
                            Ok(row) => {
                                if let Err(err) = collector.push_row(row) {
                                    if err.kind() == ErrorKind::Overflow {
                                        return Err(err);
                                    }
                                    deferred_error = Some(err);
                                }
                            }
                            Err(err) => {
                                if err.kind() == ErrorKind::Overflow {
                                    return Err(err);
                                }
                                deferred_error = Some(err);
                            }
                        }
                    }
                }
            }
            drop(stream);
            if let Some(err) = deferred_error {
                return Err(err);
            }
            Ok(collector.into_sets())
        }
        .with_subscriber(silence_dispatch())
        .await;

        match res {
            Ok(sets) => {
                guard.finish(true);
                Ok(sets)
            }
            Err(err) => {
                conn.alive = false;
                Err(err)
            }
        }
    }

    async fn execute_script_inner(
        &mut self,
        sql: &str,
        budget: Option<Duration>,
    ) -> Result<(), DbError> {
        let mut guard = self.connection.guard()?;
        let conn = guard.conn_mut();
        let future = async {
            let mut stream = conn.client.simple_query(sql).await?;
            while stream.try_next().await?.is_some() {}
            Ok::<(), tiberius::error::Error>(())
        }
        .with_subscriber(silence_dispatch());
        let res = match budget {
            None => future.await.map_err(map_write_error),
            Some(duration) => match tokio::time::timeout(duration, future).await {
                Ok(result) => result.map_err(map_write_error),
                Err(_) => return Err(DbError::new(ErrorKind::WriteOutcomeUnknown)),
            },
        };
        match res {
            Ok(()) => {
                guard.finish(true);
                Ok(())
            }
            Err(err) => {
                conn.alive = false;
                Err(err)
            }
        }
    }

    async fn begin_inner(&mut self, options: TxOptions) -> Result<(), DbError> {
        if options.read_only == Some(true) {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        self.verify_transaction_state(0).await?;
        let level = match options.isolation {
            Some(IsolationLevel::Serializable) => "SERIALIZABLE",
            Some(IsolationLevel::RepeatableRead) => "REPEATABLE READ",
            Some(IsolationLevel::ReadCommitted) | None => "READ COMMITTED",
            Some(IsolationLevel::ReadUncommitted) => "READ UNCOMMITTED",
            Some(_) => return Err(DbError::new(ErrorKind::Unsupported)),
        };
        let iso_sql = format!("SET TRANSACTION ISOLATION LEVEL {level}");
        {
            let mut guard = self.connection.guard()?;
            let conn = guard.conn_mut();
            conn.run_simple(&iso_sql).await?;
            conn.run_simple("BEGIN TRANSACTION").await?;
            guard.finish(true);
        }
        self.verify_transaction_state(1).await?;
        self.in_transaction = true;
        Ok(())
    }

    /// Begins a transaction and acquires an exclusive application lock owned by that
    /// transaction, both on this session.
    ///
    /// The lock resource is database-scoped and acquired for the `public` principal with
    /// `@LockOwner = 'Transaction'`. It is released by the server when the transaction
    /// commits, rolls back, or its connection is closed; it is never session-owned and
    /// therefore cannot outlive transaction closure or leak through the pool.
    ///
    /// # Errors
    /// Returns `InvalidArgument` for an invalid resource or timeout, `Unsupported` for a
    /// read-only request, `Timeout` when the lock is not granted, or a sanitized provider
    /// error.
    pub fn begin_app_locked_async<'a>(
        &'a mut self,
        resource: &'a str,
        timeout: Duration,
        options: TxOptions,
    ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        Box::pin(async move {
            let millis = timeout.as_millis();
            if !valid_app_lock_resource(resource)
                || millis == 0
                || millis > i32::MAX as u128
                || !timeout.subsec_nanos().is_multiple_of(1_000_000)
            {
                return Err(invalid());
            }
            if options.read_only == Some(true) {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            let millis = i32::try_from(millis).map_err(|_error| invalid())?;
            self.ensure_live()?;
            let mut guard = LockedBeginGuard {
                session: self,
                armed: true,
            };
            guard.session.begin_inner(options).await?;
            if let Err(error) = guard.session.acquire_app_lock(resource, millis).await {
                guard.session.abort_transaction().await;
                guard.disarm();
                return Err(error);
            }
            guard.disarm();
            drop(guard);
            Ok(Box::new(MssqlTransaction {
                session: self,
                done: false,
            }) as Box<dyn Transaction<'a> + 'a>)
        })
    }

    async fn acquire_app_lock(&mut self, resource: &str, timeout_ms: i32) -> Result<(), DbError> {
        let mut guard = self.connection.guard()?;
        let conn = guard.conn_mut();
        let status = async {
            let mut query = Query::new(
                "DECLARE @rc INT; \
                 EXEC @rc = sys.sp_getapplock \
                     @Resource = @P1, \
                     @LockMode = N'Exclusive', \
                     @LockOwner = N'Transaction', \
                     @LockTimeout = @P2, \
                     @DbPrincipal = N'public'; \
                 SELECT CAST(@rc AS INT);",
            );
            query.bind(resource);
            query.bind(timeout_ms);
            let mut stream = query.query(&mut conn.client).await.map_err(map_error)?;
            let mut code = None;
            while let Some(item) = stream.try_next().await.map_err(map_error)? {
                if let QueryItem::Row(row) = item
                    && code.is_none()
                {
                    let val = row
                        .into_iter()
                        .next()
                        .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
                    let n = decode_scalar_i64(&val)?;
                    code = Some(i32::try_from(n).map_err(|_| DbError::new(ErrorKind::Decode))?);
                }
            }
            code.ok_or_else(|| DbError::new(ErrorKind::Decode))
        }
        .with_subscriber(silence_dispatch())
        .await?;
        guard.finish(true);
        app_lock_status(status)
    }

    async fn abort_transaction(&mut self) {
        let rolled_back = match self.connection.guard() {
            Ok(mut guard) => {
                let res = guard.conn_mut().run_simple("ROLLBACK TRANSACTION").await;
                if res.is_ok() {
                    guard.finish(true);
                }
                res.is_ok()
            }
            Err(_) => false,
        };
        self.in_transaction = false;
        if !rolled_back
            || self.verify_transaction_state(0).await.is_err()
            || self.reset_isolation().await.is_err()
        {
            self.invalidate();
        }
    }
}

struct LockedBeginGuard<'a> {
    session: &'a mut MssqlSession,
    armed: bool,
}

impl LockedBeginGuard<'_> {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for LockedBeginGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.session.invalidate();
        }
    }
}

// SQL Server app-lock return status. Negatives are procedure results, not TDS
// errors, so they must be decoded here rather than collapsed into a timeout.
fn app_lock_status(status: i32) -> Result<(), DbError> {
    match status {
        0 | 1 => Ok(()),
        -1 => Err(DbError::new(ErrorKind::Timeout)),
        -2 => Err(DbError::new(ErrorKind::Cancelled)),
        -3 => Err(DbError::new(ErrorKind::Busy)),
        -999 => Err(DbError::new(ErrorKind::InvalidArgument)),
        _ => Err(DbError::new(ErrorKind::Unsupported)),
    }
}

fn valid_app_lock_resource(resource: &str) -> bool {
    !resource.is_empty()
        && resource.encode_utf16().count() <= 255
        && !resource.as_bytes().contains(&0)
}

impl Drop for MssqlSession {
    fn drop(&mut self) {
        if self.in_transaction || self.interrupted.load(Ordering::Acquire) {
            self.connection.discard();
        }
    }
}

impl Session for MssqlSession {
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
        preflight_trusted_script(sql)
    }
    fn begin_app_locked_async<'a>(
        &'a mut self,
        resource: &'a str,
        timeout: Duration,
        options: TxOptions,
    ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        Self::begin_app_locked_async(self, resource, timeout, options)
    }

    fn dialect(&self) -> Option<Dialect> {
        Some(Dialect::Mssql)
    }

    fn execute_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, u64> {
        Box::pin(async move {
            options.prepare_execute_provider(PoolDefaults::default())?;
            let budget = budget(options.provider_execute_options())?;
            let (resolved_sql, parameters) = options.resolve_for_dialect(sql, Dialect::Mssql)?;
            let scan = scan_sql(&resolved_sql)?;
            check_arity(&resolved_sql, &parameters)?;
            check_no_transaction_control(&scan)?;
            check_no_indirect(&scan)?;
            check_batch_start(&resolved_sql, &scan)?;
            check_single_write(&resolved_sql)?;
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
            let (resolved_sql, parameters) = options.resolve_for_dialect(sql, Dialect::Mssql)?;
            let scan = scan_sql(&resolved_sql)?;
            check_arity(&resolved_sql, &parameters)?;
            check_no_transaction_control(&scan)?;
            check_no_indirect(&scan)?;
            if scan.statements.len() != 1 {
                return Err(invalid());
            }
            check_fetch_statement(&resolved_sql, &scan)?;
            check_batch_start(&resolved_sql, &scan)?;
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
                    Ok(Box::new(BufferedReader::from_sets(rows)) as Box<dyn Reader + 'a>)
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
            preflight_trusted_script(sql)?;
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
            if options.read_only == Some(true) {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            self.ensure_live()?;
            let flight = Flight::new(&self.interrupted);
            if let Err(error) = self.begin_inner(options).await {
                self.invalidate();
                return Err(error);
            }
            flight.disarm();
            Ok(Box::new(MssqlTransaction {
                session: self,
                done: false,
            }) as Box<dyn Transaction<'a>>)
        })
    }
}

struct MssqlTransaction<'session> {
    session: &'session mut MssqlSession,
    done: bool,
}

impl<'session> Transaction<'session> for MssqlTransaction<'session> {
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
        preflight_trusted_script(sql)
    }
    fn dialect(&self) -> Option<Dialect> {
        Some(Dialect::Mssql)
    }

    fn execute_async<'a>(
        &'a mut self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, u64> {
        Box::pin(async move {
            options.prepare_execute_provider(PoolDefaults::default())?;
            let budget = budget(options.provider_execute_options())?;
            let (resolved_sql, parameters) = options.resolve_for_dialect(sql, Dialect::Mssql)?;
            let scan = scan_sql(&resolved_sql)?;
            check_arity(&resolved_sql, &parameters)?;
            check_no_transaction_control(&scan)?;
            check_no_indirect(&scan)?;
            check_batch_start(&resolved_sql, &scan)?;
            check_single_write(&resolved_sql)?;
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
            let (resolved_sql, parameters) = options.resolve_for_dialect(sql, Dialect::Mssql)?;
            let scan = scan_sql(&resolved_sql)?;
            check_arity(&resolved_sql, &parameters)?;
            check_no_transaction_control(&scan)?;
            check_no_indirect(&scan)?;
            if scan.statements.len() != 1 {
                return Err(invalid());
            }
            check_fetch_statement(&resolved_sql, &scan)?;
            check_batch_start(&resolved_sql, &scan)?;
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
                    Ok(Box::new(BufferedReader::from_sets(rows)) as Box<dyn Reader + 'a>)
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
            preflight_trusted_script(sql)?;
            self.session.ensure_live()?;
            let flight = Flight::new(&self.session.interrupted);
            match self.session.execute_script_inner(sql, budget).await {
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
            if let Err(error) = this.session.verify_transaction_state(1).await {
                this.session.invalidate();
                this.session.in_transaction = false;
                this.done = true;
                return Err(error);
            }
            let result = match this.session.connection.guard() {
                Ok(mut guard) => {
                    let res = guard.conn_mut().run_simple("COMMIT TRANSACTION").await;
                    if res.is_ok() {
                        guard.finish(true);
                    }
                    res
                }
                Err(err) => Err(err),
            };
            this.session.in_transaction = false;
            this.done = true;
            if result.is_err() || this.session.verify_transaction_state(0).await.is_err() {
                this.session.invalidate();
                return Err(DbError::new(ErrorKind::CommitOutcomeUnknown));
            }
            let reset = this.session.reset_isolation().await;
            finish_confirmed_commit(reset, || this.session.invalidate());
            flight.disarm();
            Ok(())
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
                    let res = guard.conn_mut().run_simple("ROLLBACK TRANSACTION").await;
                    if res.is_ok() {
                        guard.finish(true);
                    }
                    res
                }
                Err(err) => Err(err),
            };
            this.session.in_transaction = false;
            this.done = true;
            if result.is_err() || this.session.verify_transaction_state(0).await.is_err() {
                this.session.invalidate();
                return Err(DbError::new(ErrorKind::Connection));
            }
            if this.session.reset_isolation().await.is_err() {
                this.session.invalidate();
                return Err(DbError::new(ErrorKind::Connection));
            }
            flight.disarm();
            Ok(())
        })
    }

    fn savepoint_async<'tx>(&'tx mut self, name: &'tx str) -> DbFuture<'tx, ()> {
        Box::pin(async move {
            let ident = Ident::new(name)?;
            let (sql, _, _) = savepoint_statements(Dialect::Mssql, &ident)?;
            self.run_savepoint_sql(&sql).await
        })
    }

    fn release_savepoint_async<'tx>(&'tx mut self, name: &'tx str) -> DbFuture<'tx, ()> {
        Box::pin(async move {
            let ident = Ident::new(name)?;
            let _ = savepoint_statements(Dialect::Mssql, &ident)?;
            self.session.ensure_live()
        })
    }

    fn rollback_to_savepoint_async<'tx>(&'tx mut self, name: &'tx str) -> DbFuture<'tx, ()> {
        Box::pin(async move {
            let ident = Ident::new(name)?;
            let (_, _, rollback_sql) = savepoint_statements(Dialect::Mssql, &ident)?;
            self.run_savepoint_sql(&rollback_sql).await
        })
    }

    fn poison(&mut self) {
        self.session.invalidate();
    }
}

impl MssqlTransaction<'_> {
    async fn run_savepoint_sql(&mut self, sql: &str) -> Result<(), DbError> {
        self.session.ensure_live()?;
        let flight = Flight::new(&self.session.interrupted);
        let result = match self.session.connection.guard() {
            Ok(mut guard) => {
                let res = guard.conn_mut().run_simple(sql).await;
                if res.is_ok() {
                    guard.finish(true);
                }
                res
            }
            Err(err) => Err(err),
        };
        match result {
            Ok(()) => {
                flight.disarm();
                Ok(())
            }
            Err(err) => {
                self.session.invalidate();
                Err(err)
            }
        }
    }
}

// COMMIT was acknowledged: a subsequent cleanup failure cannot make it uncommitted or unknown.
fn finish_confirmed_commit(reset: Result<(), DbError>, invalidate: impl FnOnce()) {
    if reset.is_err() {
        invalidate();
    }
}

impl Drop for MssqlTransaction<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.session.invalidate();
            self.session.in_transaction = false;
            self.done = true;
        }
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
    Bracket,
    LineComment,
    Block(usize),
}

#[derive(Debug)]
struct Statement {
    start: usize,
    end: usize,
    first_token: usize,
    last_token: usize,
}

#[derive(Debug)]
struct Scan {
    statements: Vec<Statement>,
    tokens: Vec<String>,
}

/// Conservatively scans T-SQL statement boundaries.
#[allow(clippy::too_many_lines)]
fn scan_sql(sql: &str) -> Result<Scan, DbError> {
    if sql.as_bytes().contains(&0) {
        return Err(invalid());
    }
    let bytes = sql.as_bytes();
    let mut state = ScanState::Normal;
    let mut statements = Vec::new();
    let mut tokens = Vec::new();
    let mut start: Option<usize> = None;
    let mut start_token = 0usize;
    let mut index = 0usize;
    while index < bytes.len() {
        let byte = bytes[index];
        match state {
            ScanState::Normal => {
                if matches!(byte, b' ' | b'\t' | b'\r' | b'\n' | 0x0b | 0x0c) {
                    index += 1;
                    continue;
                }
                if byte.is_ascii_alphabetic() {
                    if start.is_none() {
                        start = Some(index);
                        start_token = tokens.len();
                    }
                    let begin = index;
                    while bytes
                        .get(index)
                        .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
                    {
                        index += 1;
                    }
                    tokens.push(sql[begin..index].to_owned());
                    continue;
                }
                match byte {
                    b'-' if bytes.get(index + 1) == Some(&b'-') => {
                        state = ScanState::LineComment;
                        index += 2;
                    }
                    b'/' if bytes.get(index + 1) == Some(&b'*') => {
                        state = ScanState::Block(1);
                        index += 2;
                    }
                    b';' => {
                        if let Some(begin) = start.take() {
                            statements.push(Statement {
                                start: begin,
                                end: index,
                                first_token: start_token,
                                last_token: tokens.len(),
                            });
                        }
                        index += 1;
                    }
                    b'\'' => {
                        if start.is_none() {
                            start = Some(index);
                            start_token = tokens.len();
                        }
                        state = ScanState::Single;
                        index += 1;
                    }
                    b'"' => {
                        if start.is_none() {
                            start = Some(index);
                            start_token = tokens.len();
                        }
                        state = ScanState::Double;
                        index += 1;
                    }
                    b'[' => {
                        if start.is_none() {
                            start = Some(index);
                            start_token = tokens.len();
                        }
                        state = ScanState::Bracket;
                        index += 1;
                    }
                    _ => {
                        if start.is_none() {
                            start = Some(index);
                            start_token = tokens.len();
                        }
                        index += 1;
                    }
                }
            }
            ScanState::Single => {
                if byte == b'\'' {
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
                if byte == b'"' {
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
            ScanState::Bracket => {
                if byte == b']' {
                    if bytes.get(index + 1) == Some(&b']') {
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
                if byte == b'\n' || byte == b'\r' {
                    state = ScanState::Normal;
                }
                index += 1;
            }
            ScanState::Block(depth) => {
                if byte == b'/' && bytes.get(index + 1) == Some(&b'*') {
                    state = ScanState::Block(depth + 1);
                    index += 2;
                } else if byte == b'*' && bytes.get(index + 1) == Some(&b'/') {
                    state = if depth == 1 {
                        ScanState::Normal
                    } else {
                        ScanState::Block(depth - 1)
                    };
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
    if let Some(begin) = start {
        statements.push(Statement {
            start: begin,
            end: bytes.len(),
            first_token: start_token,
            last_token: tokens.len(),
        });
    }
    Ok(Scan { statements, tokens })
}

fn check_batch_start(sql: &str, scan: &Scan) -> Result<(), DbError> {
    if scan.statements.is_empty() {
        return Err(invalid());
    }
    for statement in &scan.statements {
        check_statement_start(sql, statement.start)?;
    }
    Ok(())
}

fn check_statement_start(sql: &str, start: usize) -> Result<(), DbError> {
    let rest = &sql[start..];
    let end = rest
        .bytes()
        .position(|b| !b.is_ascii_alphanumeric() && b != b'_')
        .unwrap_or(rest.len());
    let keyword = &rest[..end];
    if rest.as_bytes().get(end) == Some(&b'.') {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    if [
        "select",
        "with",
        "insert",
        "update",
        "delete",
        "merge",
        "create",
        "alter",
        "drop",
        "truncate",
        "declare",
        "set",
        "if",
        "begin",
        "waitfor",
        "throw",
        "raiserror",
    ]
    .iter()
    .any(|allowed| token_is(keyword, allowed))
    {
        Ok(())
    } else {
        Err(DbError::new(ErrorKind::Unsupported))
    }
}

fn check_single_insert(sql: &str) -> Result<(), DbError> {
    // The model layer emits this single fixed database-clock expression. Keep the
    // exception local to INSERT values; do not broaden the general value grammar.
    fn insert_value(parser: &mut RestrictedParser<'_>) -> Result<(), DbError> {
        if parser.take(RestrictedToken::Open) {
            if !parser.take(RestrictedToken::Word("CURRENT_TIMESTAMP")) {
                return Err(unsupported());
            }
            parser.expect(RestrictedToken::Close)
        } else {
            parser.value()
        }
    }
    let tokens = restricted_tokens(sql)?;
    let mut parser = RestrictedParser::new(&tokens);
    if !parser.take_word("insert") || !parser.take_word("into") {
        return Err(unsupported());
    }
    parser.object()?;
    if parser.take(RestrictedToken::Open) {
        parser.identifier()?;
        while parser.take(RestrictedToken::Comma) {
            parser.identifier()?;
        }
        parser.expect(RestrictedToken::Close)?;
    }
    let _ = parser.output_inserted()?;
    if parser.take_word("default") {
        if !parser.take_word("values") {
            return Err(unsupported());
        }
    } else {
        if !parser.take_word("values") {
            return Err(unsupported());
        }
        loop {
            parser.expect(RestrictedToken::Open)?;
            insert_value(&mut parser)?;
            while parser.take(RestrictedToken::Comma) {
                insert_value(&mut parser)?;
            }
            parser.expect(RestrictedToken::Close)?;
            if !parser.take(RestrictedToken::Comma) {
                break;
            }
        }
    }
    parser.finish_statement()
}

fn unsupported() -> DbError {
    DbError::new(ErrorKind::Unsupported)
}

const MAX_PREDICATE_DEPTH: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RestrictedToken<'a> {
    Word(&'a str),
    Integer,
    Text,
    QuotedIdentifier(&'a str, IdentifierDelimiter),
    Dot,
    Comma,
    Open,
    Close,
    Semicolon,
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    Ampersand,
    Pipe,
    Caret,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum IdentifierDelimiter {
    Bracket,
    DoubleQuote,
}

#[allow(clippy::too_many_lines)]
fn restricted_tokens(sql: &str) -> Result<Vec<RestrictedToken<'_>>, DbError> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut index = 0usize;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte.is_ascii_whitespace() {
            index += 1;
            continue;
        }
        match byte {
            b'-' if bytes.get(index + 1) == Some(&b'-') => {
                index += 2;
                while bytes
                    .get(index)
                    .is_some_and(|byte| !matches!(*byte, b'\n' | b'\r'))
                {
                    index += 1;
                }
            }
            b'/' if bytes.get(index + 1) == Some(&b'*') => {
                index = skip_comment(bytes, index)?;
            }
            b'\'' => {
                index = skip_delimited(bytes, index, b'\'')?;
                tokens.push(RestrictedToken::Text);
            }
            b'[' | b'"' => {
                let close = if byte == b'[' { b']' } else { b'"' };
                let start = index + 1;
                index = skip_delimited(bytes, index, close)?;
                let delimiter = if byte == b'[' {
                    IdentifierDelimiter::Bracket
                } else {
                    IdentifierDelimiter::DoubleQuote
                };
                tokens.push(RestrictedToken::QuotedIdentifier(
                    &sql[start..index - 1],
                    delimiter,
                ));
            }
            b'0'..=b'9' => {
                while bytes.get(index).is_some_and(u8::is_ascii_digit) {
                    index += 1;
                }
                tokens.push(RestrictedToken::Integer);
            }
            b'.' => {
                tokens.push(RestrictedToken::Dot);
                index += 1;
            }
            b',' => {
                tokens.push(RestrictedToken::Comma);
                index += 1;
            }
            b'(' => {
                tokens.push(RestrictedToken::Open);
                index += 1;
            }
            b')' => {
                tokens.push(RestrictedToken::Close);
                index += 1;
            }
            b';' => {
                tokens.push(RestrictedToken::Semicolon);
                index += 1;
            }
            b'=' => {
                tokens.push(RestrictedToken::Equal);
                index += 1;
            }
            b'<' => {
                let (token, width) = match bytes.get(index + 1) {
                    Some(b'>') => (RestrictedToken::NotEqual, 2),
                    Some(b'=') => (RestrictedToken::LessEqual, 2),
                    _ => (RestrictedToken::Less, 1),
                };
                tokens.push(token);
                index += width;
            }
            b'>' => {
                let (token, width) = match bytes.get(index + 1) {
                    Some(b'=') => (RestrictedToken::GreaterEqual, 2),
                    _ => (RestrictedToken::Greater, 1),
                };
                tokens.push(token);
                index += width;
            }
            b'!' if bytes.get(index + 1) == Some(&b'=') => {
                tokens.push(RestrictedToken::NotEqual);
                index += 2;
            }
            b'+' => {
                tokens.push(RestrictedToken::Plus);
                index += 1;
            }
            b'-' => {
                tokens.push(RestrictedToken::Minus);
                index += 1;
            }
            b'*' => {
                tokens.push(RestrictedToken::Star);
                index += 1;
            }
            b'/' => {
                tokens.push(RestrictedToken::Slash);
                index += 1;
            }
            b'%' => {
                tokens.push(RestrictedToken::Percent);
                index += 1;
            }
            b'&' => {
                tokens.push(RestrictedToken::Ampersand);
                index += 1;
            }
            b'|' => {
                tokens.push(RestrictedToken::Pipe);
                index += 1;
            }
            b'^' => {
                tokens.push(RestrictedToken::Caret);
                index += 1;
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = index;
                while bytes
                    .get(index)
                    .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
                {
                    index += 1;
                }
                tokens.push(RestrictedToken::Word(&sql[start..index]));
            }
            b'@' => {
                let start = index;
                index += 1;
                while bytes
                    .get(index)
                    .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
                {
                    index += 1;
                }
                tokens.push(RestrictedToken::Word(&sql[start..index]));
            }
            _ => return Err(unsupported()),
        }
    }
    Ok(tokens)
}

fn skip_comment(bytes: &[u8], mut index: usize) -> Result<usize, DbError> {
    let mut depth = 1usize;
    index += 2;
    while index < bytes.len() {
        if bytes[index] == b'/' && bytes.get(index + 1) == Some(&b'*') {
            depth += 1;
            index += 2;
        } else if bytes[index] == b'*' && bytes.get(index + 1) == Some(&b'/') {
            depth -= 1;
            index += 2;
            if depth == 0 {
                return Ok(index);
            }
        } else {
            index += 1;
        }
    }
    Err(invalid())
}

fn skip_delimited(bytes: &[u8], mut index: usize, close: u8) -> Result<usize, DbError> {
    index += 1;
    while index < bytes.len() {
        if bytes[index] == close {
            index += 1;
            if bytes.get(index) == Some(&close) {
                index += 1;
            } else {
                return Ok(index);
            }
        } else {
            index += 1;
        }
    }
    Err(invalid())
}

fn is_parameter(word: &str) -> bool {
    word.len() > 2
        && word[..2].eq_ignore_ascii_case("@P")
        && word[2..].bytes().all(|byte| byte.is_ascii_digit())
}

fn is_identifier_word(word: &str) -> bool {
    word.as_bytes()
        .first()
        .is_some_and(|byte| byte.is_ascii_alphabetic() || *byte == b'_')
}

struct RestrictedParser<'a> {
    tokens: &'a [RestrictedToken<'a>],
    position: usize,
    depth: usize,
    merge_columns: Option<Vec<String>>,
}

impl<'a> RestrictedParser<'a> {
    fn new(tokens: &'a [RestrictedToken<'a>]) -> Self {
        Self {
            tokens,
            position: 0,
            depth: 0,
            merge_columns: None,
        }
    }

    fn peek(&self) -> Option<RestrictedToken<'a>> {
        self.tokens.get(self.position).copied()
    }

    fn advance(&mut self) {
        self.position += 1;
    }

    fn take(&mut self, expected: RestrictedToken<'a>) -> bool {
        if self.peek() == Some(expected) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn take_word(&mut self, expected: &str) -> bool {
        match self.peek() {
            Some(RestrictedToken::Word(word)) if word.eq_ignore_ascii_case(expected) => {
                self.advance();
                true
            }
            _ => false,
        }
    }

    fn expect(&mut self, expected: RestrictedToken<'a>) -> Result<(), DbError> {
        if self.take(expected) {
            Ok(())
        } else {
            Err(unsupported())
        }
    }

    fn identifier(&mut self) -> Result<(), DbError> {
        match self.peek() {
            Some(RestrictedToken::Word(word)) if is_identifier_word(word) => {
                self.advance();
                Ok(())
            }
            Some(RestrictedToken::QuotedIdentifier(..)) => {
                self.advance();
                Ok(())
            }
            _ => Err(unsupported()),
        }
    }

    fn object(&mut self) -> Result<(), DbError> {
        self.identifier()?;
        if self.take(RestrictedToken::Dot) {
            self.identifier()?;
        }
        Ok(())
    }

    fn column(&mut self) -> Result<(), DbError> {
        self.identifier()?;
        if self.take(RestrictedToken::Dot) {
            self.identifier()?;
        }
        Ok(())
    }

    fn value(&mut self) -> Result<(), DbError> {
        match self.peek() {
            Some(RestrictedToken::Plus | RestrictedToken::Minus) => {
                self.advance();
                if self.take(RestrictedToken::Integer) {
                    Ok(())
                } else {
                    Err(unsupported())
                }
            }
            Some(
                RestrictedToken::Integer
                | RestrictedToken::Text
                | RestrictedToken::QuotedIdentifier(..),
            ) => {
                self.advance();
                Ok(())
            }
            Some(RestrictedToken::Word(word)) => {
                if word.eq_ignore_ascii_case("null")
                    || word.eq_ignore_ascii_case("true")
                    || word.eq_ignore_ascii_case("false")
                    || word.eq_ignore_ascii_case("default")
                {
                    self.advance();
                    Ok(())
                } else if word.eq_ignore_ascii_case("n")
                    && self.tokens.get(self.position + 1) == Some(&RestrictedToken::Text)
                {
                    self.position += 2;
                    Ok(())
                } else if is_parameter(word) || is_identifier_word(word) {
                    self.advance();
                    Ok(())
                } else {
                    Err(unsupported())
                }
            }
            _ => Err(unsupported()),
        }
    }

    fn operand(&mut self) -> Result<(), DbError> {
        if self.merge_columns.is_some() {
            match self.peek() {
                Some(RestrictedToken::Word(word)) if is_parameter(word) => {
                    self.advance();
                    return Ok(());
                }
                Some(RestrictedToken::Word(word)) if word.eq_ignore_ascii_case("null") => {
                    self.advance();
                    return Ok(());
                }
                _ => {
                    let qualifier = self.identifier_name()?;
                    self.expect(RestrictedToken::Dot)?;
                    let column = self.identifier_name()?;
                    if !qualifier.eq_ignore_ascii_case("t") && !qualifier.eq_ignore_ascii_case("s")
                    {
                        return Err(unsupported());
                    }
                    if qualifier.eq_ignore_ascii_case("s")
                        && !self
                            .merge_columns
                            .as_ref()
                            .is_some_and(|columns| columns.contains(&column))
                    {
                        return Err(unsupported());
                    }
                    return Ok(());
                }
            }
        }
        if let Some(RestrictedToken::Word(word)) = self.peek()
            && word.eq_ignore_ascii_case("lower")
            && self.tokens.get(self.position + 1) == Some(&RestrictedToken::Open)
        {
            self.position += 2;
            self.value()?;
            self.expect(RestrictedToken::Close)?;
            return Ok(());
        }
        match self.peek() {
            Some(
                RestrictedToken::Plus
                | RestrictedToken::Minus
                | RestrictedToken::Integer
                | RestrictedToken::Text,
            ) => self.value(),
            Some(RestrictedToken::Word(word))
                if word.eq_ignore_ascii_case("null")
                    || word.eq_ignore_ascii_case("true")
                    || word.eq_ignore_ascii_case("false")
                    || (word.eq_ignore_ascii_case("n")
                        && self.tokens.get(self.position + 1) == Some(&RestrictedToken::Text))
                    || is_parameter(word) =>
            {
                self.value()
            }
            _ => self.column(),
        }
    }

    fn predicate(&mut self) -> Result<(), DbError> {
        self.or_expression()
    }

    fn or_expression(&mut self) -> Result<(), DbError> {
        self.and_expression()?;
        while self.take_word("or") {
            self.and_expression()?;
        }
        Ok(())
    }

    fn and_expression(&mut self) -> Result<(), DbError> {
        self.primary()?;
        while self.take_word("and") {
            self.primary()?;
        }
        Ok(())
    }

    fn primary(&mut self) -> Result<(), DbError> {
        if self.take_word("not") {
            self.depth += 1;
            if self.depth > MAX_PREDICATE_DEPTH {
                return Err(unsupported());
            }
            self.primary()?;
            self.depth -= 1;
            return Ok(());
        }
        let start = self.position;
        let depth = self.depth;
        if self.condition().is_ok() {
            return Ok(());
        }
        self.position = start;
        self.depth = depth;
        if self.take(RestrictedToken::Open) {
            self.depth += 1;
            if self.depth > MAX_PREDICATE_DEPTH {
                return Err(unsupported());
            }
            self.or_expression()?;
            self.expect(RestrictedToken::Close)?;
            self.depth -= 1;
            Ok(())
        } else {
            self.condition()
        }
    }

    fn condition(&mut self) -> Result<(), DbError> {
        self.scalar()?;
        if self.take_word("is") {
            let _ = self.take_word("not");
            if self.take_word("distinct") {
                self.expect_word("from")?;
                return self.scalar();
            }
            return if self.take_word("null") {
                Ok(())
            } else {
                Err(unsupported())
            };
        }
        let negated = self.take_word("not");
        if self.merge_columns.is_some()
            && (negated
                || matches!(self.peek(), Some(RestrictedToken::Word(word))
                if ["in", "between", "like"].iter().any(|name| word.eq_ignore_ascii_case(name))))
        {
            return Err(unsupported());
        }
        if self.take_word("in") {
            self.expect(RestrictedToken::Open)?;
            self.value()?;
            while self.take(RestrictedToken::Comma) {
                self.value()?;
            }
            return self.expect(RestrictedToken::Close);
        }
        if self.take_word("between") {
            self.value()?;
            if !self.take_word("and") {
                return Err(unsupported());
            }
            return self.value();
        }
        if self.take_word("like") {
            self.operand()?;
            if self.take_word("escape") {
                self.value()?;
            }
            return Ok(());
        }
        if negated {
            return Err(unsupported());
        }
        match self.peek() {
            Some(
                RestrictedToken::Equal
                | RestrictedToken::NotEqual
                | RestrictedToken::Less
                | RestrictedToken::LessEqual
                | RestrictedToken::Greater
                | RestrictedToken::GreaterEqual,
            ) => {
                self.advance();
                self.scalar()
            }
            _ => Err(unsupported()),
        }
    }

    fn finish_statement(&mut self) -> Result<(), DbError> {
        let _ = self.take(RestrictedToken::Semicolon);
        if self.position == self.tokens.len() {
            Ok(())
        } else {
            Err(unsupported())
        }
    }

    fn expect_word(&mut self, word: &str) -> Result<(), DbError> {
        if self.take_word(word) {
            Ok(())
        } else {
            Err(unsupported())
        }
    }

    fn identifier_name(&mut self) -> Result<String, DbError> {
        let name = match self.peek() {
            Some(RestrictedToken::Word(word)) if is_identifier_word(word) => word.to_owned(),
            Some(RestrictedToken::QuotedIdentifier(name, IdentifierDelimiter::Bracket)) => {
                name.replace("]]", "]")
            }
            Some(RestrictedToken::QuotedIdentifier(name, IdentifierDelimiter::DoubleQuote)) => {
                name.replace("\"\"", "\"")
            }
            _ => return Err(unsupported()),
        };
        self.advance();
        Ok(name)
    }

    fn named(&mut self, name: &str) -> Result<(), DbError> {
        if self.identifier_name()?.eq_ignore_ascii_case(name) {
            Ok(())
        } else {
            Err(unsupported())
        }
    }

    fn name_list(&mut self) -> Result<Vec<String>, DbError> {
        self.expect(RestrictedToken::Open)?;
        let mut names = Vec::new();
        loop {
            let name = self.identifier_name()?;
            if names.contains(&name) {
                return Err(unsupported());
            }
            names.push(name);
            if !self.take(RestrictedToken::Comma) {
                break;
            }
        }
        self.expect(RestrictedToken::Close)?;
        Ok(names)
    }

    fn output_inserted(&mut self) -> Result<bool, DbError> {
        if !self.take_word("output") {
            return Ok(false);
        }
        loop {
            self.named("inserted")?;
            self.expect(RestrictedToken::Dot)?;
            if !self.take(RestrictedToken::Star) {
                self.identifier()?;
                if self.take_word("as") {
                    self.identifier()?;
                }
            }
            if !self.take(RestrictedToken::Comma) {
                break;
            }
        }
        Ok(true)
    }

    fn update_value(&mut self) -> Result<(), DbError> {
        self.scalar()
    }

    fn scalar_atom(&mut self) -> Result<(), DbError> {
        let grouped = self.take(RestrictedToken::Open);
        if grouped {
            self.depth += 1;
            if self.depth > MAX_PREDICATE_DEPTH {
                return Err(unsupported());
            }
            self.scalar()?;
            self.expect(RestrictedToken::Close)?;
            self.depth -= 1;
        } else {
            self.operand()?;
        }
        Ok(())
    }

    fn scalar(&mut self) -> Result<(), DbError> {
        self.scalar_atom()?;
        if self.take(RestrictedToken::Plus) || self.take(RestrictedToken::Minus) {
            self.scalar_atom()?;
        }
        Ok(())
    }
}

fn check_single_update(sql: &str) -> Result<(), DbError> {
    parse_update(sql).map(|_| ())
}

fn parse_update(sql: &str) -> Result<bool, DbError> {
    let tokens = restricted_tokens(sql)?;
    let mut parser = RestrictedParser::new(&tokens);
    if !parser.take_word("update") {
        return Err(unsupported());
    }
    parser.object()?;
    if !parser.take_word("set") {
        return Err(unsupported());
    }
    loop {
        parser.identifier()?;
        parser.expect(RestrictedToken::Equal)?;
        parser.update_value()?;
        if !parser.take(RestrictedToken::Comma) {
            break;
        }
    }
    let output = parser.output_inserted()?;
    if parser.take_word("where") {
        parser.predicate()?;
    }
    parser.finish_statement()?;
    Ok(output)
}

// This parser is deliberately narrower than T-SQL. Never admit SET-bearing fetches
// merely because the token stream contains OUTPUT.
fn check_fetch_statement(sql: &str, scan: &Scan) -> Result<(), DbError> {
    if scan.statements.len() != 1 {
        return Err(invalid());
    }
    let statement = scan.statements.first().ok_or_else(invalid)?;
    let word = sql[statement.start..]
        .split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
        .next()
        .ok_or_else(invalid)?;
    match word {
        word if word.eq_ignore_ascii_case("update") => {
            if parse_update(sql)? {
                Ok(())
            } else {
                Err(unsupported())
            }
        }
        word if word.eq_ignore_ascii_case("merge") => {
            if parse_merge(sql)? {
                Ok(())
            } else {
                Err(unsupported())
            }
        }
        _ => check_read_fetch(sql, scan),
    }
}

fn check_read_fetch(sql: &str, scan: &Scan) -> Result<(), DbError> {
    check_no_caller_set(scan)?;
    let tokens = restricted_tokens(sql)?;
    let Some(RestrictedToken::Word(first)) = tokens.first() else {
        return Err(unsupported());
    };
    if first.eq_ignore_ascii_case("insert") {
        return parse_insert_fetch(sql);
    }
    if !["select", "with", "values"]
        .iter()
        .any(|allowed| first.eq_ignore_ascii_case(allowed))
    {
        return Err(unsupported());
    }
    for token in &tokens {
        if let RestrictedToken::Word(word) = token
            && (is_forbidden_ddl_word(word) && !word.eq_ignore_ascii_case("select")
                || ["create", "drop", "alter", "truncate"]
                    .iter()
                    .any(|denied| word.eq_ignore_ascii_case(denied)))
        {
            return Err(unsupported());
        }
    }
    Ok(())
}

fn parse_insert_fetch(sql: &str) -> Result<(), DbError> {
    check_single_insert(sql)?;
    let tokens = restricted_tokens(sql)?;
    if tokens
        .iter()
        .any(|token| matches!(token, RestrictedToken::Word(w) if w.eq_ignore_ascii_case("output")))
    {
        Ok(())
    } else {
        Err(unsupported())
    }
}

#[allow(clippy::too_many_lines)]
fn parse_merge(sql: &str) -> Result<bool, DbError> {
    let tokens = restricted_tokens(sql)?;
    let mut parser = RestrictedParser::new(&tokens);
    parser.expect_word("merge")?;
    parser.expect_word("into")?;
    parser.object()?;
    parser.expect_word("with")?;
    parser.expect(RestrictedToken::Open)?;
    parser.expect_word("holdlock")?;
    parser.expect(RestrictedToken::Close)?;
    parser.expect_word("as")?;
    parser.named("t")?;
    parser.expect_word("using")?;
    parser.expect(RestrictedToken::Open)?;
    parser.expect_word("values")?;
    parser.expect(RestrictedToken::Open)?;
    let mut arity = 0usize;
    loop {
        match parser.peek() {
            Some(RestrictedToken::Word(word)) if is_parameter(word) => parser.advance(),
            _ => return Err(unsupported()),
        }
        arity += 1;
        if !parser.take(RestrictedToken::Comma) {
            break;
        }
    }
    parser.expect(RestrictedToken::Close)?;
    parser.expect(RestrictedToken::Close)?;
    parser.expect_word("as")?;
    parser.named("s")?;
    let columns = parser.name_list()?;
    if arity != columns.len() {
        return Err(unsupported());
    }
    parser.expect_word("on")?;
    let mut targets = Vec::new();
    loop {
        parser.named("t")?;
        parser.expect(RestrictedToken::Dot)?;
        let target = parser.identifier_name()?;
        if !columns.contains(&target) || targets.contains(&target) {
            return Err(unsupported());
        }
        parser.expect(RestrictedToken::Equal)?;
        parser.named("s")?;
        parser.expect(RestrictedToken::Dot)?;
        if parser.identifier_name()? != target {
            return Err(unsupported());
        }
        targets.push(target);
        if !parser.take_word("and") {
            break;
        }
    }
    parser.expect_word("when")?;
    if parser.take_word("matched") {
        parser.merge_columns = Some(columns.clone());
        if parser.take_word("and") {
            parser.predicate()?;
        }
        parser.expect_word("then")?;
        parser.expect_word("update")?;
        parser.expect_word("set")?;
        let mut assignments = Vec::new();
        loop {
            let column = parser.identifier_name()?;
            if assignments.contains(&column) {
                return Err(unsupported());
            }
            assignments.push(column);
            parser.expect(RestrictedToken::Equal)?;
            parser.update_value()?;
            if !parser.take(RestrictedToken::Comma) {
                break;
            }
        }
        parser.merge_columns = None;
        parser.expect_word("when")?;
    }
    parser.expect_word("not")?;
    parser.expect_word("matched")?;
    parser.expect_word("by")?;
    parser.expect_word("target")?;
    parser.expect_word("then")?;
    parser.expect_word("insert")?;
    if parser.name_list()? != columns {
        return Err(unsupported());
    }
    parser.expect_word("values")?;
    parser.expect(RestrictedToken::Open)?;
    for (index, column) in columns.iter().enumerate() {
        if index > 0 {
            parser.expect(RestrictedToken::Comma)?;
        }
        parser.named("s")?;
        parser.expect(RestrictedToken::Dot)?;
        if parser.identifier_name()? != *column {
            return Err(unsupported());
        }
    }
    parser.expect(RestrictedToken::Close)?;
    let output = parser.output_inserted()?;
    // MERGE requires its terminator, unlike the other restricted statements.
    parser.expect(RestrictedToken::Semicolon)?;
    if parser.position != tokens.len() {
        return Err(unsupported());
    }
    Ok(output)
}

fn check_single_delete(sql: &str) -> Result<(), DbError> {
    let tokens = restricted_tokens(sql)?;
    let mut parser = RestrictedParser::new(&tokens);
    if !parser.take_word("delete") {
        return Err(unsupported());
    }
    let _ = parser.take_word("from");
    parser.object()?;
    if parser.take_word("where") {
        parser.predicate()?;
    }
    parser.finish_statement()
}

fn is_forbidden_ddl_word(word: &str) -> bool {
    let lower = word.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "exec"
            | "disable"
            | "enable"
            | "setuser"
            | "open"
            | "close"
            | "signature"
            | "execute"
            | "waitfor"
            | "openrowset"
            | "opendatasource"
            | "shutdown"
            | "reconfigure"
            | "go"
            | "select"
            | "insert"
            | "into"
            | "merge"
            | "declare"
            | "begin"
            | "commit"
            | "rollback"
            | "delete"
            | "update"
            | "set"
            | "grant"
            | "revoke"
            | "deny"
            | "bulk"
            | "dbcc"
            | "backup"
            | "restore"
            | "kill"
            | "print"
            | "use"
            | "raiserror"
            | "throw"
            | "return"
            | "while"
            | "checkpoint"
            | "readtext"
            | "writetext"
            | "updatetext"
            | "receive"
            | "send"
            | "revert"
            | "goto"
            | "deallocate"
    ) || lower.starts_with("xp_")
        || lower.starts_with("sp_")
}

fn check_ddl_tokens_safe(tokens: &[RestrictedToken<'_>]) -> Result<(), DbError> {
    let mut depth = 0usize;
    for (idx, token) in tokens.iter().enumerate() {
        match token {
            RestrictedToken::Semicolon => {
                if idx + 1 != tokens.len() {
                    return Err(unsupported());
                }
            }
            RestrictedToken::Open => {
                depth += 1;
                if depth > MAX_PREDICATE_DEPTH {
                    return Err(unsupported());
                }
            }
            RestrictedToken::Close => {
                depth = depth.checked_sub(1).ok_or_else(unsupported)?;
            }
            RestrictedToken::Word(w)
                if w.eq_ignore_ascii_case("delete") || w.eq_ignore_ascii_case("update") =>
            {
                if !matches!(tokens.get(idx.wrapping_sub(1)), Some(RestrictedToken::Word(on)) if on.eq_ignore_ascii_case("on"))
                {
                    return Err(unsupported());
                }
                let valid = match tokens.get(idx + 1) {
                    Some(RestrictedToken::Word(action))
                        if action.eq_ignore_ascii_case("cascade") =>
                    {
                        true
                    }
                    Some(RestrictedToken::Word(action)) if action.eq_ignore_ascii_case("no") => {
                        matches!(tokens.get(idx + 2), Some(RestrictedToken::Word(w)) if w.eq_ignore_ascii_case("action"))
                    }
                    Some(RestrictedToken::Word(action)) if action.eq_ignore_ascii_case("set") => {
                        matches!(tokens.get(idx + 2), Some(RestrictedToken::Word(w)) if w.eq_ignore_ascii_case("null") || w.eq_ignore_ascii_case("default"))
                    }
                    _ => false,
                };
                if !valid {
                    return Err(unsupported());
                }
            }
            RestrictedToken::Word(w)
                if w.eq_ignore_ascii_case("set")
                    && idx >= 2
                    && matches!(tokens[idx - 1], RestrictedToken::Word(action) if action.eq_ignore_ascii_case("delete") || action.eq_ignore_ascii_case("update"))
                    && matches!(tokens[idx - 2], RestrictedToken::Word(on) if on.eq_ignore_ascii_case("on")) =>
                {}
            RestrictedToken::Word(w) if is_forbidden_ddl_word(w) => {
                return Err(unsupported());
            }
            _ => {}
        }
    }
    if depth == 0 {
        Ok(())
    } else {
        Err(unsupported())
    }
}

fn scan_ddl_balanced_body(parser: &mut RestrictedParser<'_>) -> Result<(), DbError> {
    parser.expect(RestrictedToken::Open)?;
    let mut depth = 1usize;
    while depth > 0 {
        match parser.peek() {
            Some(RestrictedToken::Open) => {
                depth += 1;
                parser.advance();
            }
            Some(RestrictedToken::Close) => {
                depth -= 1;
                parser.advance();
            }
            Some(RestrictedToken::Word(w))
                if w.eq_ignore_ascii_case("create")
                    || w.eq_ignore_ascii_case("drop")
                    || w.eq_ignore_ascii_case("truncate")
                    || w.eq_ignore_ascii_case("alter") =>
            {
                return Err(unsupported());
            }
            Some(_) => parser.advance(),
            None => return Err(unsupported()),
        }
    }
    Ok(())
}

fn check_create_ddl(parser: &mut RestrictedParser<'_>) -> Result<(), DbError> {
    if parser.take_word("schema") {
        parser.identifier()?;
        if parser.take_word("authorization") {
            parser.identifier()?;
        }
        return parser.finish_statement();
    }
    if parser.take_word("table") {
        parser.object()?;
        scan_ddl_balanced_body(parser)?;
        if parser.take_word("on") {
            parser.identifier()?;
        }
        return parser.finish_statement();
    }
    let spatial = parser.take_word("spatial");
    let index_keyword = if spatial {
        parser.take_word("index")
    } else {
        let _ = parser.take_word("unique");
        parser.take_word("index")
    };
    if !index_keyword {
        return Err(unsupported());
    }
    parser.identifier()?;
    if !parser.take_word("on") {
        return Err(unsupported());
    }
    parser.object()?;
    parser.expect(RestrictedToken::Open)?;
    if spatial {
        // Only the compiler's single spatial column, with no ordinary-index tails.
        parser.identifier()?;
        parser.expect(RestrictedToken::Close)?;
        return parser.finish_statement();
    }
    loop {
        parser.identifier()?;
        let _ = parser.take_word("asc") || parser.take_word("desc");
        if !parser.take(RestrictedToken::Comma) {
            break;
        }
    }
    parser.expect(RestrictedToken::Close)?;
    if parser.take_word("include") {
        parser.expect(RestrictedToken::Open)?;
        loop {
            parser.identifier()?;
            if !parser.take(RestrictedToken::Comma) {
                break;
            }
        }
        parser.expect(RestrictedToken::Close)?;
    }
    if parser.take_word("where") {
        parser.predicate()?;
    }
    if parser.take_word("on") {
        parser.identifier()?;
    }
    parser.finish_statement()
}

fn check_drop_ddl(parser: &mut RestrictedParser<'_>) -> Result<(), DbError> {
    let is_index = parser.take_word("index");
    if !is_index
        && !parser.take_word("table")
        && !parser.take_word("schema")
        && !parser.take_word("view")
    {
        return Err(unsupported());
    }
    if parser.take_word("if") && !parser.take_word("exists") {
        return Err(unsupported());
    }
    if is_index {
        parser.identifier()?;
        if !parser.take_word("on") {
            return Err(unsupported());
        }
        parser.object()?;
    } else {
        parser.object()?;
    }
    parser.finish_statement()
}

fn check_alter_ddl(parser: &mut RestrictedParser<'_>) -> Result<(), DbError> {
    if !parser.take_word("table") {
        return Err(unsupported());
    }
    parser.object()?;
    let valid_action = parser.take_word("add")
        || parser.take_word("alter")
        || parser.take_word("drop")
        || parser.take_word("check")
        || parser.take_word("nocheck")
        || parser.take_word("enable")
        || parser.take_word("disable");
    if !valid_action {
        return Err(unsupported());
    }
    check_ddl_tokens_safe(&parser.tokens[parser.position..])?;
    while let Some(tok) = parser.peek() {
        if tok == RestrictedToken::Semicolon {
            break;
        }
        if let RestrictedToken::Word(w) = tok {
            if w.eq_ignore_ascii_case("create")
                || w.eq_ignore_ascii_case("truncate")
                || w.eq_ignore_ascii_case("alter")
            {
                return Err(unsupported());
            }
            if w.eq_ignore_ascii_case("drop") {
                parser.advance();
                if !(parser.take_word("column") || parser.take_word("constraint")) {
                    return Err(unsupported());
                }
                continue;
            }
        }
        parser.advance();
    }
    parser.finish_statement()
}

fn check_single_ddl(sql: &str) -> Result<(), DbError> {
    let tokens = restricted_tokens(sql)?;
    // ENABLE/DISABLE are allowed only as the leading ALTER TABLE action.
    // Parse the object first rather than granting an exception by token spelling.
    let mut action = RestrictedParser::new(&tokens);
    let mut action_index = None;
    if action.take_word("alter") && action.take_word("table") {
        action.object()?;
        if action.take_word("enable") || action.take_word("disable") {
            action_index = Some(action.position - 1);
            if !(action.take_word("trigger") || action.take_word("constraint")) {
                return Err(unsupported());
            }
        }
    }
    if let Some(index) = action_index {
        let mut checked = tokens.clone();
        checked.remove(index);
        check_ddl_tokens_safe(&checked)?;
    } else {
        check_ddl_tokens_safe(&tokens)?;
    }
    let mut parser = RestrictedParser::new(&tokens);
    if parser.take_word("truncate") {
        if !parser.take_word("table") {
            return Err(unsupported());
        }
        parser.object()?;
        return parser.finish_statement();
    }
    if parser.take_word("drop") {
        return check_drop_ddl(&mut parser);
    }
    if parser.take_word("create") {
        return check_create_ddl(&mut parser);
    }
    if parser.take_word("alter") {
        return check_alter_ddl(&mut parser);
    }
    Err(unsupported())
}

fn check_single_write(sql: &str) -> Result<(), DbError> {
    check_single_insert(sql)
        .or_else(|_| check_single_update(sql))
        .or_else(|_| parse_merge(sql).map(|_| ()))
        .or_else(|_| check_single_delete(sql))
        .or_else(|_| check_single_ddl(sql))
}

/// Statically validates one trusted script batch without executing it.
///
/// # Errors
/// Returns the same sanitized `InvalidArgument` or `Unsupported` category that
/// execution would return for this batch, without any SQL text.
pub fn preflight_trusted_script(sql: &str) -> Result<(), DbError> {
    let scan = scan_sql(sql)?;
    let mut validated = String::with_capacity(sql.len());
    let mut copied = 0;
    for statement in &scan.statements {
        let statement_sql = sql[statement.start..statement.end].trim_end();
        if is_drop_default_statement(statement_sql) || is_guarded_create_schema(statement_sql) {
            validated.push_str(&sql[copied..statement.start]);
            validated.push_str("SELECT 1");
            copied = statement.end;
        }
    }
    validated.push_str(&sql[copied..]);
    let sql = validated.as_str();
    let scan = scan_sql(sql)?;
    check_arity(sql, &[])?;
    check_no_transaction_control(&scan)?;
    check_no_indirect(&scan)?;
    check_set_usage(sql, &scan)?;
    let module_start = if scan.tokens.first().is_some_and(|t| token_is(t, "create")) {
        if scan.tokens.get(1).is_some_and(|t| token_is(t, "or"))
            && scan.tokens.get(2).is_some_and(|t| token_is(t, "alter"))
        {
            3
        } else {
            1
        }
    } else {
        usize::MAX
    };
    if scan.tokens.get(module_start).is_some_and(|t| {
        ["procedure", "proc", "function", "trigger"]
            .iter()
            .any(|kind| token_is(t, kind))
    }) {
        // Only module bodies get BEGIN/END handling; ordinary batches retain the strict gate.
        neotales_dbapi::trusted_sql::preflight(sql, Dialect::Mssql)?;
        for statement in &scan.statements {
            let first = &scan.tokens[statement.first_token];
            if !token_is(first, "end") {
                check_statement_start(sql, statement.start)?;
            }
        }
        return Ok(());
    }
    check_batch_start(sql, &scan)
}

// Re-rendering from the validated comparison name proves both identifiers
// match and rejects extra clauses, nested execution, and noncanonical escaping.
fn is_guarded_create_schema(statement: &str) -> bool {
    let Some(arguments) =
        statement.strip_prefix(neotales_dbapi::schema::CREATE_SCHEMA_GUARD_PREFIX)
    else {
        return false;
    };
    let Some((name, _)) = parse_unicode_literal(arguments) else {
        return false;
    };
    neotales_dbapi::query::Ident::new(name.clone()).is_ok()
        && statement == neotales_dbapi::schema::guarded_create_schema(&name)
}

// A critical parser: only the shared fixed template may bypass the general EXEC rejection.
fn is_drop_default_statement(statement: &str) -> bool {
    let Some(arguments) = statement.strip_prefix(neotales_dbapi::schema::DROP_DEFAULT_PREFIX)
    else {
        return false;
    };
    let Some((object, rest)) = parse_unicode_literal(arguments) else {
        return false;
    };
    let Some(rest) = rest.strip_prefix(", ") else {
        return false;
    };
    let Some((column, rest)) = parse_unicode_literal(rest) else {
        return false;
    };
    rest.is_empty()
        && neotales_dbapi::query::Ident::new(column).is_ok()
        && valid_drop_default_object(&object)
}

fn parse_unicode_literal(input: &str) -> Option<(String, &str)> {
    let input = input.strip_prefix("N'")?;
    let mut decoded = String::new();
    let mut position = 0;
    while position < input.len() {
        let tail = &input[position..];
        if tail.starts_with("''") {
            decoded.push('\'');
            position += 2;
        } else if let Some(rest) = tail.strip_prefix('\'') {
            return Some((decoded, rest));
        } else {
            let character = tail.chars().next()?;
            decoded.push(character);
            position += character.len_utf8();
        }
    }
    None
}

fn valid_drop_default_object(mut object: &str) -> bool {
    for part in 0..2 {
        let Some(mut tail) = object.strip_prefix('[') else {
            return false;
        };
        let mut name = String::new();
        loop {
            if let Some(rest) = tail.strip_prefix("]]") {
                name.push(']');
                tail = rest;
            } else if let Some(rest) = tail.strip_prefix(']') {
                if neotales_dbapi::query::Ident::new(name).is_err() {
                    return false;
                }
                if rest.is_empty() {
                    return true;
                }
                let Some(rest) = rest.strip_prefix('.') else {
                    return false;
                };
                object = rest;
                break;
            } else if let Some(character) = tail.chars().next() {
                name.push(character);
                tail = &tail[character.len_utf8()..];
            } else {
                return false;
            }
        }
        if part == 1 {
            return false;
        }
    }
    false
}

#[allow(clippy::too_many_lines)]
fn validate_native_parameters(sql: &str, count: usize) -> Result<(), DbError> {
    let bytes = sql.as_bytes();
    let mut used = vec![false; count];
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' | b'"' | b'[' => {
                let close = if bytes[i] == b'[' { b']' } else { bytes[i] };
                i += 1;
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == close {
                        i += 1;
                        if bytes.get(i) == Some(&close) {
                            i += 1;
                        } else {
                            closed = true;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                if !closed {
                    return Err(invalid());
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && !matches!(bytes[i], b'\n' | b'\r') {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                let mut depth = 1usize;
                while i < bytes.len() && depth > 0 {
                    if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        depth = depth.checked_add(1).ok_or_else(invalid)?;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                if depth != 0 {
                    return Err(invalid());
                }
            }
            b'?' => return Err(invalid()),
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while bytes
                    .get(i)
                    .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
                {
                    i += 1;
                }
                if sql[start..i].eq_ignore_ascii_case("DECLARE") {
                    return Err(invalid());
                }
            }
            b'@' if i > 0
                && (bytes[i - 1].is_ascii_alphanumeric()
                    || bytes[i - 1] >= 128
                    || matches!(bytes[i - 1], b'_' | b'#' | b'$' | b'@')) =>
            {
                return Err(invalid());
            }
            b'@' if bytes.get(i + 1) == Some(&b'@') => {
                i += 2;
                let start = i;
                while bytes
                    .get(i)
                    .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
                {
                    i += 1;
                }
                if i == start
                    || bytes
                        .get(i)
                        .is_some_and(|b| *b >= 128 || matches!(*b, b'@' | b'#' | b'$'))
                {
                    return Err(invalid());
                }
            }
            b'@' => {
                i += 1;
                if bytes.get(i) != Some(&b'P') {
                    return Err(invalid());
                }
                i += 1;
                let start = i;
                while bytes.get(i).is_some_and(u8::is_ascii_digit) {
                    i += 1;
                }
                if start == i
                    || bytes[start] == b'0'
                    || bytes.get(i).is_some_and(|b| {
                        b.is_ascii_alphanumeric()
                            || *b == b'_'
                            || *b >= 128
                            || matches!(*b, b'@' | b'#' | b'$')
                    })
                {
                    return Err(invalid());
                }
                let number: usize = sql[start..i].parse().map_err(|_| invalid())?;
                let slot = used.get_mut(number - 1).ok_or_else(invalid)?;
                *slot = true;
                let mut next = i;
                while bytes.get(next).is_some_and(u8::is_ascii_whitespace) {
                    next += 1;
                }
                if bytes.get(next).is_some_and(|b| {
                    matches!(
                        *b,
                        b'=' | b'+' | b'-' | b'*' | b'/' | b'%' | b'&' | b'|' | b'^'
                    )
                }) {
                    return Err(invalid());
                }
            }
            _ => i += 1,
        }
    }
    if used.iter().any(|used| !used) {
        return Err(invalid());
    }
    Ok(())
}

fn check_arity(sql: &str, parameters: &[Parameter]) -> Result<(), DbError> {
    validate_native_parameters(sql, parameters.len())
}

fn token_is(token: &str, expected: &str) -> bool {
    token.eq_ignore_ascii_case(expected)
}

fn check_no_transaction_control(scan: &Scan) -> Result<(), DbError> {
    for (index, token) in scan.tokens.iter().enumerate() {
        if ["commit", "rollback", "save", "use", "go"]
            .iter()
            .any(|keyword| token_is(token, keyword))
        {
            return Err(invalid());
        }
        if token_is(token, "begin")
            && scan.tokens.get(index + 1).is_some_and(|next| {
                ["tran", "transaction", "distributed"]
                    .iter()
                    .any(|keyword| token_is(next, keyword))
            })
        {
            return Err(invalid());
        }
    }
    Ok(())
}

fn check_no_indirect(scan: &Scan) -> Result<(), DbError> {
    for token in &scan.tokens {
        if ["exec", "execute", "prepare", "deallocate"]
            .iter()
            .any(|keyword| token_is(token, keyword))
            || token.len() >= 3
                && (token[..3].eq_ignore_ascii_case("sp_")
                    || token[..3].eq_ignore_ascii_case("xp_"))
        {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
    }
    Ok(())
}

fn check_set_usage(sql: &str, scan: &Scan) -> Result<(), DbError> {
    if !scan.tokens.iter().any(|token| token_is(token, "set")) {
        return Ok(());
    }
    for statement in &scan.statements {
        check_statement_start(sql, statement.start)?;
        let statement_has_set = scan.tokens[statement.first_token..statement.last_token]
            .iter()
            .any(|token| token_is(token, "set"));
        if !statement_has_set {
            continue;
        }
        let body = &sql[statement.start..statement.end];
        let keyword_end = body
            .bytes()
            .position(|byte| !byte.is_ascii_alphanumeric() && byte != b'_')
            .unwrap_or(body.len());
        if !token_is(&body[..keyword_end], "update") {
            return Err(unsupported());
        }
        check_single_update(body)?;
    }
    Ok(())
}

fn check_no_caller_set(scan: &Scan) -> Result<(), DbError> {
    if scan.tokens.iter().any(|token| token_is(token, "set")) {
        Err(unsupported())
    } else {
        Ok(())
    }
}

fn decode_scalar_i64(data: &ColumnData<'_>) -> Result<i64, DbError> {
    match data {
        ColumnData::U8(Some(v)) => Ok(i64::from(*v)),
        ColumnData::I16(Some(v)) => Ok(i64::from(*v)),
        ColumnData::I32(Some(v)) => Ok(i64::from(*v)),
        ColumnData::I64(Some(v)) => Ok(*v),
        _ => Err(DbError::new(ErrorKind::Decode)),
    }
}

fn decode_tiberius_row(
    tds_row: tiberius::Row,
    max_columns: usize,
    shared_names: &mut Option<Arc<[Arc<str>]>>,
    extended_types: bool,
) -> Result<Row, DbError> {
    let cols = tds_row.columns();
    if cols.len() > max_columns {
        return Err(DbError::new(ErrorKind::Overflow));
    }
    // ResultMetadata resets this cache at every result-set boundary.
    if shared_names
        .as_ref()
        .is_some_and(|names| names.len() != cols.len())
    {
        return Err(DbError::new(ErrorKind::Decode));
    }
    if shared_names.is_none() {
        *shared_names = Some(
            cols.iter()
                .map(|col| Arc::<str>::from(col.name()))
                .collect(),
        );
    }
    let names = Arc::clone(shared_names.as_ref().expect("shared_names initialized"));
    let mut values = Vec::with_capacity(cols.len());
    for data in tds_row {
        values.push(decode_column_data(data, extended_types)?);
    }
    Row::from_shared(names, values)
}

#[allow(clippy::too_many_lines)]
fn decode_column_data(data: ColumnData<'static>, extended_types: bool) -> Result<Value, DbError> {
    match data {
        ColumnData::Bit(Some(b)) => Ok(Value::Bool(b)),
        ColumnData::Bit(None) => Ok(Value::Null(DbType::Bool)),
        ColumnData::U8(Some(v)) => Ok(Value::I64(i64::from(v))),
        ColumnData::I16(Some(v)) => Ok(Value::I64(i64::from(v))),
        ColumnData::I32(Some(v)) => Ok(Value::I64(i64::from(v))),
        ColumnData::I64(Some(v)) => Ok(Value::I64(v)),
        ColumnData::U8(None)
        | ColumnData::I16(None)
        | ColumnData::I32(None)
        | ColumnData::I64(None) => Ok(Value::Null(DbType::I64)),
        ColumnData::F32(Some(v)) => {
            let f = f64::from(v);
            if !f.is_finite() {
                return Err(DbError::new(ErrorKind::Decode));
            }
            Ok(Value::F64(f))
        }
        ColumnData::F64(Some(v)) => {
            if !v.is_finite() {
                return Err(DbError::new(ErrorKind::Decode));
            }
            Ok(Value::F64(v))
        }
        ColumnData::F32(None) | ColumnData::F64(None) => Ok(Value::Null(DbType::F64)),
        ColumnData::String(Some(s)) => Ok(Value::Text(s.into_owned())),
        ColumnData::String(None) | ColumnData::Xml(None) => Ok(Value::Null(DbType::Text)),
        ColumnData::Xml(Some(x)) => Ok(Value::Text(x.into_owned().into_string())),
        ColumnData::Binary(Some(b)) => Ok(Value::Bytes(b.into_owned())),
        ColumnData::Binary(None) => Ok(Value::Null(DbType::Bytes)),
        ColumnData::Guid(Some(u)) if extended_types => Ok(Value::Uuid(*u.as_bytes())),
        ColumnData::Numeric(Some(n)) if extended_types => {
            let s = n.to_string();
            if neotales_dbapi::wire::validate_decimal_str(&s) {
                Ok(Value::Decimal(s))
            } else {
                Ok(Value::Text(s))
            }
        }
        ColumnData::Date(Some(d)) if extended_types => {
            let unix_days = i32::try_from(i64::from(d.days()) - YEAR_1_TO_UNIX_DAYS)
                .map_err(|_| DbError::new(ErrorKind::Decode))?;
            if neotales_dbapi::wire::format_unix_date(unix_days).is_none() {
                return Err(DbError::new(ErrorKind::Decode));
            }
            Ok(Value::Date(unix_days))
        }
        ColumnData::Time(Some(t)) if extended_types => {
            Ok(Value::Text(format_tds_time(t.increments(), t.scale())))
        }
        ColumnData::DateTime(Some(dt)) if extended_types => {
            let unix_days = i64::from(dt.days()) - YEAR_1900_TO_UNIX_DAYS;
            let day_micros = unix_days
                .checked_mul(86_400_000_000)
                .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
            let frac_micros = i64::try_from(u64::from(dt.seconds_fragments()) * 1_000_000 / 300)
                .map_err(|_| DbError::new(ErrorKind::Decode))?;
            Ok(Value::Timestamp(
                day_micros
                    .checked_add(frac_micros)
                    .ok_or_else(|| DbError::new(ErrorKind::Decode))?,
            ))
        }
        ColumnData::SmallDateTime(Some(dt)) if extended_types => {
            let unix_days = i64::from(dt.days()) - YEAR_1900_TO_UNIX_DAYS;
            let day_micros = unix_days
                .checked_mul(86_400_000_000)
                .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
            let min_micros = i64::from(dt.seconds_fragments()) * 60_000_000;
            Ok(Value::Timestamp(
                day_micros
                    .checked_add(min_micros)
                    .ok_or_else(|| DbError::new(ErrorKind::Decode))?,
            ))
        }
        ColumnData::DateTime2(Some(dt)) if extended_types => {
            Ok(Value::Timestamp(tds_datetime2_micros(dt)?))
        }
        ColumnData::DateTimeOffset(Some(dto)) if extended_types => {
            if !(-840..=840).contains(&dto.offset()) {
                return Err(DbError::new(ErrorKind::Decode));
            }
            // TDS already encodes the `DateTime2` component of `DATETIMEOFFSET` in UTC.
            Ok(Value::TimestampTz(tds_datetime2_micros(dto.datetime2())?))
        }
        ColumnData::Guid(None) if extended_types => Ok(Value::Null(DbType::Uuid)),
        ColumnData::Numeric(None) if extended_types => Ok(Value::Null(DbType::Decimal)),
        ColumnData::Date(None) if extended_types => Ok(Value::Null(DbType::Date)),
        ColumnData::DateTime(None)
        | ColumnData::SmallDateTime(None)
        | ColumnData::DateTime2(None)
            if extended_types =>
        {
            Ok(Value::Null(DbType::Timestamp))
        }
        ColumnData::DateTimeOffset(None) if extended_types => Ok(Value::Null(DbType::TimestampTz)),
        ColumnData::Time(None) if extended_types => Ok(Value::Null(DbType::Text)),
        _ => Err(DbError::new(ErrorKind::Decode)),
    }
}

fn tds_datetime2_micros(dt: tiberius::time::DateTime2) -> Result<i64, DbError> {
    let unix_days = i64::from(dt.date().days()) - YEAR_1_TO_UNIX_DAYS;
    let day_micros = unix_days
        .checked_mul(86_400_000_000)
        .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
    let t = dt.time();
    let pow = 9u32.saturating_sub(u32::from(t.scale()));
    let total_nanos = t.increments().saturating_mul(10u64.saturating_pow(pow));
    let time_micros =
        i64::try_from(total_nanos / 1_000).map_err(|_| DbError::new(ErrorKind::Decode))?;
    day_micros
        .checked_add(time_micros)
        .ok_or_else(|| DbError::new(ErrorKind::Decode))
}

#[cfg(test)]
fn format_tds_date(unix_days: i64) -> Result<String, DbError> {
    let (year, month, day) = neotales_dbapi::wire::civil_from_unix_days(unix_days)
        .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
    Ok(neotales_dbapi::wire::format_iso_date(year, month, day))
}

fn format_tds_time(increments: u64, scale: u8) -> String {
    let pow = 9u32.saturating_sub(u32::from(scale));
    let total_nanos = increments.saturating_mul(10u64.saturating_pow(pow));
    format_nanos_hms(total_nanos)
}

fn format_nanos_hms(total_nanos: u64) -> String {
    let total_secs = total_nanos / 1_000_000_000;
    let nanos = total_nanos % 1_000_000_000;
    let hour = total_secs / 3_600;
    let minute = (total_secs % 3_600) / 60;
    let second = total_secs % 60;
    let mut out = format!("{hour:02}:{minute:02}:{second:02}");
    if nanos != 0 {
        let _ = write!(out, ".{nanos:09}");
        while out.ends_with('0') {
            out.pop();
        }
    }
    out
}

fn invalid() -> DbError {
    DbError::new(ErrorKind::InvalidArgument)
}

fn mssql_error(kind: ErrorKind) -> DbError {
    DbError::new(kind).with_driver("mssql")
}

#[allow(clippy::match_same_arms)]
fn classify_mssql_code(code: u32) -> DbError {
    let base = match code {
        2601 | 2627 => DbError::constraint(ConstraintKind::Unique),
        515 => DbError::constraint(ConstraintKind::NotNull),
        547 => DbError::new(ErrorKind::Constraint),
        8115 => DbError::new(ErrorKind::Overflow),
        // Lock deadlock, lock timeout, snapshot update conflict, transaction isolation errors.
        1205 | 1222 | 3960 | 3961 | 3971 => DbError::new(ErrorKind::Busy),
        // Azure SQL & SQL Server transient, failover, throttling, and serverless wakeup codes.
        921 | 926 | 942 | 945 | 6005 | 10928 | 10929 | 10936 | 17142 | 40197 | 40501 | 40540
        | 40549 | 40550 | 40551 | 40552 | 40553 | 40613 | 41301 | 41302 | 41305 | 41325 | 42108
        | 42109 | 49918 | 49919 | 49920 => DbError::new(ErrorKind::Unavailable),
        // Server-reported transport and session drops.
        20 | 64 | 233 | 10053 | 10054 | 10060 | 40143 | 40627 => {
            DbError::new(ErrorKind::Connection)
        }
        8645 => DbError::new(ErrorKind::Timeout),
        // Authentication, authorization, missing login/database, and Azure SQL firewall rules.
        229 | 262 | 297 | 916 | 4060 | 15151 | 18452 | 18456 | 18470 | 18487 | 18488 | 40532
        | 40615 => DbError::new(ErrorKind::Authentication),
        102 | 105 | 156 | 207 | 208 | 245 | 2812 | 4104 | 8114 | 8152 => {
            DbError::new(ErrorKind::InvalidArgument)
        }
        // User-raised errors (`THROW`/`RAISERROR` >= 50000) and non-transient server errors.
        _ => DbError::new(ErrorKind::Server),
    };
    base.with_driver("mssql").with_numeric_code(i64::from(code))
}

#[cfg(test)]
mod reliability_tests {
    use super::*;

    #[test]
    fn server_codes_do_not_confuse_termination_recursion_and_overflow() {
        for code in [547, 2601, 2627, 515] {
            assert_eq!(classify_mssql_code(code).kind(), ErrorKind::Constraint);
        }
        for code in [530, 3621] {
            assert_eq!(classify_mssql_code(code).kind(), ErrorKind::Server);
        }
        assert_eq!(classify_mssql_code(8115).kind(), ErrorKind::Overflow);
    }
}

fn map_error(error: tiberius::error::Error) -> DbError {
    match error {
        tiberius::error::Error::Server(token_err) => classify_mssql_code(token_err.code()),
        tiberius::error::Error::Io {
            kind: std::io::ErrorKind::TimedOut,
            ..
        } => mssql_error(ErrorKind::Timeout),
        tiberius::error::Error::Conversion(_)
        | tiberius::error::Error::Utf8
        | tiberius::error::Error::Utf16
        | tiberius::error::Error::ParseInt(_)
        | tiberius::error::Error::Encoding(_) => mssql_error(ErrorKind::Decode),
        tiberius::error::Error::BulkInput(_) => mssql_error(ErrorKind::InvalidArgument),
        _ => mssql_error(ErrorKind::Connection),
    }
}

fn map_write_error(error: tiberius::error::Error) -> DbError {
    let mapped = map_error(error);
    match mapped.kind() {
        ErrorKind::Connection | ErrorKind::Timeout | ErrorKind::Cancelled => {
            mapped.with_kind(ErrorKind::WriteOutcomeUnknown)
        }
        _ => mapped,
    }
}

#[cfg(test)]
mod tests {
    // Critical bounds check through the renderer and the actual restricted provider parser.
    #[test]
    fn merge_exact_depth_16_and_17_match_provider() {
        use neotales_dbapi::query::{BinOp, prelude::*};
        use neotales_dbapi::{DbError, Dialect, InvalidArgumentReason};

        let render = |predicate| {
            Insert::into("items")
                .set("id", 1_i64)
                .on_conflict(["id"])
                .do_update_where([("id", excluded("id"))], predicate)
                .returning("id")
                .render(Dialect::Mssql)
        };
        let not_seven = |mut expr: Expr| {
            for _ in 0..7 {
                expr = !expr;
            }
            expr
        };
        let mut bases = vec![
            (col("id") + 1_i64).eq(2_i64),
            (col("id") - 1_i64).ne(2_i64),
            (col("id") + 1_i64).lt(2_i64),
            (col("id") + 1_i64).le(2_i64),
            (col("id") + 1_i64).gt(2_i64),
            (col("id") + 1_i64).ge(2_i64),
            (col("id") + 1_i64).is_distinct_from(2_i64),
            (col("id") + 1_i64).is_not_distinct_from(2_i64),
            (col("id") + 1_i64).is_null(),
            (col("id") - 1_i64).is_not_null(),
            Expr::And(vec![col("id").eq(1_i64), col("id").eq(2_i64)]),
            Expr::Or(vec![col("id").eq(1_i64), col("id").eq(2_i64)]),
        ];
        for op in [BinOp::And, BinOp::Or] {
            bases.push(Expr::Binary {
                left: Box::new(col("id").eq(1_i64)),
                op,
                right: Box::new(col("id").eq(2_i64)),
            });
        }
        for base in bases {
            let exact = not_seven(base);
            // Singleton And/Or emits no parentheses and must not consume depth.
            for exact in [exact.clone(), Expr::And(vec![Expr::Or(vec![exact])])] {
                let query = render(exact.clone()).unwrap();
                assert!(super::parse_merge(query.sql()).unwrap(), "{}", query.sql());
                assert!(
                    super::check_fetch_statement(
                        query.sql(),
                        &super::scan_sql(query.sql()).unwrap()
                    )
                    .is_ok()
                );
                assert!(super::check_single_write(query.sql()).is_ok());
                assert!(super::check_arity(query.sql(), query.parameters()).is_ok());

                // A real n-ary group adds one, taking the exact same predicate to 17.
                assert_eq!(
                    render(Expr::And(vec![exact, col("id").eq(1_i64)])).unwrap_err(),
                    DbError::invalid(InvalidArgumentReason::ExpressionTooDeep),
                );
                let deeper = query
                    .sql()
                    .replace("WHEN MATCHED AND ", "WHEN MATCHED AND (")
                    .replace(" THEN UPDATE", " AND [t].[id] = @P1) THEN UPDATE");
                assert!(super::parse_merge(&deeper).is_err(), "{deeper}");
            }
        }
        // IN/BETWEEN/LIKE and non-additive arithmetic are outside the restricted MERGE
        // grammar; do not admit them merely because their parentheses fit the bound.
        for predicate in [
            col("id").in_list([1_i64]),
            col("id").between(1_i64, 2_i64),
            col("id").like("x"),
            (col("id") * 2_i64).eq(1_i64),
        ] {
            assert_eq!(
                render(predicate).unwrap_err().kind(),
                neotales_dbapi::ErrorKind::Unsupported
            );
        }
    }

    // Critical renderer/provider parser boundary, including exact nesting and identifier decoding.
    #[test]
    fn merge_not_depth_matches_renderer_boundary() {
        use neotales_dbapi::query::prelude::*;
        use neotales_dbapi::{Dialect, ErrorKind};
        for depth in 0..=8 {
            let mut predicate = col("id").eq(1_i64);
            for _ in 0..depth {
                predicate = !predicate;
            }
            let result = Insert::into("items")
                .set("id", 1_i64)
                .on_conflict(["id"])
                .do_update_where([("id", excluded("id"))], predicate)
                .returning("id")
                .render(Dialect::Mssql);
            if depth == 8 {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidArgument);
            } else {
                let query = result.unwrap();
                assert!(super::parse_merge(query.sql()).unwrap(), "{}", query.sql());
                assert!(
                    super::check_fetch_statement(
                        query.sql(),
                        &super::scan_sql(query.sql()).unwrap()
                    )
                    .is_ok()
                );
                assert!(super::check_single_write(query.sql()).is_ok());
            }
        }
        // One beyond the renderer's maximum: eight NOT groups plus the equality group.
        let predicate = format!("{}([t].[id] = @P2){}", "(NOT ".repeat(8), ")".repeat(8));
        let sql = format!(
            "MERGE INTO [items] WITH (HOLDLOCK) AS [t] USING (VALUES (@P1)) AS [s] ([id]) ON [t].[id] = [s].[id] WHEN MATCHED AND {predicate} THEN UPDATE SET [id] = [s].[id] WHEN NOT MATCHED BY TARGET THEN INSERT ([id]) VALUES ([s].[id]);"
        );
        assert!(super::parse_merge(&sql).is_err());
    }

    // Critical renderer/provider parser boundary for the default-only model insert shape.
    #[test]
    fn rendered_default_values_insert_passes_provider_validation() {
        use neotales_dbapi::query::Query;
        let query = neotales_dbapi::query::Insert::into("defaults_only")
            .default_values()
            .render(neotales_dbapi::Dialect::Mssql)
            .unwrap();
        assert!(super::check_single_insert(query.sql()).is_ok());
        assert!(super::check_single_write(query.sql()).is_ok());
        assert!(super::check_arity(query.sql(), query.parameters()).is_ok());
    }

    // Critical parser: names are exact, but delimiters decode only their own escapes.
    #[test]
    fn merge_data_identifiers_preserve_case_and_delimiter_escapes() {
        use neotales_dbapi::Dialect;
        use neotales_dbapi::query::prelude::*;
        for columns in [["label", "LABEL"], ["a\"\"", "a\""], ["a]]", "a]"]] {
            let built = Insert::into("items")
                .columns(columns)
                .values((1_i64, 2_i64))
                .on_conflict([columns[0]])
                .do_update_excluded([columns[1]])
                .render(Dialect::Mssql)
                .unwrap();
            assert!(
                super::check_single_write(built.sql()).is_ok(),
                "{}",
                built.sql()
            );
        }
        let merge = |a: &str, b: &str| {
            format!(
                "MERGE INTO [items] WITH (HOLDLOCK) AS [T] USING (VALUES (@P1, @P2)) AS [S] ({a}, {b}) ON [t].{a} = [s].{a} WHEN NOT MATCHED BY TARGET THEN INSERT ({a}, {b}) VALUES ([s].{a}, [s].{b});"
            )
        };
        for (a, b) in [
            ("[label]", "[LABEL]"),
            ("[a\"\"]", "[a\"]"),
            ("\"a]]\"", "\"a]\""),
        ] {
            assert!(super::check_single_write(&merge(a, b)).is_ok());
        }
        assert!(super::check_single_write(&merge("[label]", "[label]")).is_err());
        let exact = merge("[label]", "[LABEL]");
        assert!(
            super::check_single_write(
                &exact.replace("[t].[label] = [s].[label]", "[t].[label] = [s].[LABEL]")
            )
            .is_err()
        );
        let tokens = super::restricted_tokens("[a\"\"] \"b]]\" [a]]b] \"a\"\"b\"").unwrap();
        let mut parser = super::RestrictedParser::new(&tokens);
        for expected in ["a\"\"", "b]]", "a]b", "a\"b"] {
            assert_eq!(parser.identifier_name().unwrap(), expected);
        }
    }

    // Critical restricted parser boundary: exercise the shared execute/fetch preflight,
    // not permissive keyword detection. No live server is needed to prove rejection.
    #[test]
    fn update_output_and_targeted_merge_parse_completely() {
        use neotales_dbapi::Dialect;
        use neotales_dbapi::query::prelude::*;
        for sql in [
            "UPDATE [dbo].[items] SET [seq] = ([seq] + @P1) OUTPUT INSERTED.[seq] AS [next], INSERTED.* WHERE ([id] = @P2)",
            "UPDATE dbo.items SET value = @P1 OUTPUT inserted.id WHERE (value IS NOT DISTINCT FROM @P2)",
        ] {
            assert!(super::check_single_write(sql).is_ok(), "{sql}");
            assert!(
                super::check_fetch_statement(sql, &super::scan_sql(sql).unwrap()).is_ok(),
                "{sql}"
            );
        }
        for predicate in [
            col("revoked_at").is_null(),
            qcol("items", "value")
                .is_not_distinct_from(val("old"))
                .and(col("id").gt(0_i64).or(col("id").is_null())),
            (col("seq") + 1_i64).gt(val(2_i64)),
        ] {
            let built = Insert::into(tbl("items"))
                .columns(["id", "value"])
                .values((1_i64, "new"))
                .on_conflict(["id"])
                .do_update_where([("value", excluded("value"))], predicate)
                .returning("id")
                .render(Dialect::Mssql)
                .unwrap();
            assert!(super::parse_merge(built.sql()).unwrap(), "{}", built.sql());
            assert!(
                super::check_fetch_statement(built.sql(), &super::scan_sql(built.sql()).unwrap())
                    .is_ok()
            );
            let no_output = built.sql().replace(" OUTPUT INSERTED.[id]", "");
            assert!(!super::parse_merge(&no_output).unwrap());
            assert!(super::check_single_write(&no_output).is_ok());
            assert!(
                super::check_fetch_statement(&no_output, &super::scan_sql(&no_output).unwrap())
                    .is_err()
            );
            assert!(super::check_arity(built.sql(), built.parameters()).is_ok());
        }
        let nothing = Insert::into("items")
            .set("id", 1_i64)
            .on_conflict(["id"])
            .do_nothing()
            .render(Dialect::Mssql)
            .unwrap();
        assert!(!super::parse_merge(nothing.sql()).unwrap());
    }

    #[test]
    fn output_and_merge_reject_other_shapes_and_session_control() {
        for sql in [
            "UPDATE t SET a = @P1 OUTPUT inserted.a INTO other WHERE id = @P2",
            "UPDATE t SET a = @P1 OUTPUT deleted.a",
            "UPDATE t SET a = @P1 OUTPUT inserted.a + @P2",
            "UPDATE t SET a = @P1 OUTPUT inserted.a; SELECT 1",
            "UPDATE t SET a = @P1 OUTPUT inserted.a SET NOEXEC ON",
            "UPDATE t SET a = @P1 OUTPUT inserted.a FROM other",
            "UPDATE t SET a = @P1 OUTPUT inserted.a EXEC proc",
        ] {
            assert!(
                super::check_fetch_statement(sql, &super::scan_sql(sql).unwrap()).is_err(),
                "{sql}"
            );
            assert!(super::check_single_write(sql).is_err(), "{sql}");
        }
        let valid = "MERGE INTO [items] WITH (HOLDLOCK) AS [t] USING (VALUES (@P1, @P2)) AS [s] ([id], [value]) ON [t].[id] = [s].[id] WHEN MATCHED AND ([t].[value] IS NOT DISTINCT FROM @P3) THEN UPDATE SET [value] = [s].[value] WHEN NOT MATCHED BY TARGET THEN INSERT ([id], [value]) VALUES ([s].[id], [s].[value]) OUTPUT INSERTED.[id];";
        assert!(super::parse_merge(valid).unwrap());
        for (from, to) in [
            ("WITH (HOLDLOCK)", ""),
            ("HOLDLOCK", "NOLOCK"),
            ("AS [t]", "AS [u]"),
            ("(@P1, @P2)", "(@P1, @P2), (@P3, @P4)"),
            ("(@P1, @P2)", "(NULL, @P2)"),
            ("([id], [value]) ON", "([id], [id]) ON"),
            ("[t].[id] = [s].[id]", "[t].[id] = [s].[value]"),
            ("[t].[id] = [s].[id]", "[t].[other] = [s].[other]"),
            ("[t].[id] = [s].[id]", "[t].[id] = [s].[id] OR 1 = 1"),
            ("[s].[value] WHEN", "[s].[missing] WHEN"),
            ("[s].[value] WHEN", "dbo.fn(@P1) WHEN"),
            ("[t].[value] IS", "[other].[value] IS"),
            ("[value] = [s].[value]", "[value] = (SELECT 1)"),
            ("[value] = [s].[value]", "@local = @P1"),
            ("THEN INSERT ([id], [value])", "THEN INSERT ([value], [id])"),
            (
                "VALUES ([s].[id], [s].[value])",
                "VALUES ([s].[value], [s].[id])",
            ),
            ("OUTPUT INSERTED.[id]", "OUTPUT INSERTED.[id] INTO [sink]"),
            ("OUTPUT INSERTED.[id]", "OUTPUT DELETED.[id]"),
            (";", "; SET NOEXEC ON"),
            (";", ""),
        ] {
            let sql = valid.replace(from, to);
            assert!(super::parse_merge(&sql).is_err(), "{sql}");
            assert!(super::check_single_write(&sql).is_err(), "{sql}");
            assert!(
                super::check_fetch_statement(&sql, &super::scan_sql(&sql).unwrap()).is_err(),
                "{sql}"
            );
        }
        // Portable local-variable compilation never authorizes procedure execution.
        assert!(super::validate_native_parameters("EXEC proc @Resource = @P1", 1).is_err());
    }

    use super::{
        MssqlConfig, MssqlTls, YEAR_1_TO_UNIX_DAYS, YEAR_1900_TO_UNIX_DAYS, app_lock_status,
        build_tiberius_query, check_no_caller_set, check_no_indirect, check_no_transaction_control,
        classify_mssql_code, decode_column_data, format_tds_date, scan_sql,
        valid_app_lock_resource,
    };
    use neotales_dbapi::{ConstraintKind, DbType, ErrorKind, Parameter, Value};
    use tiberius::ColumnData;

    fn parameter() -> Parameter {
        Parameter::new(DbType::I64, Value::I64(1)).unwrap()
    }

    #[test]
    fn native_marker_validation() {
        let parameters = [parameter(), parameter()];
        assert!(super::check_arity("SELECT @P1, @P1, @P2, '@P3' /* @P4 */", &parameters).is_ok());
        for sql in ["SELECT @P1", "SELECT @P2", "SELECT @foo", "SELECT ?"] {
            assert!(super::check_arity(sql, &parameters).is_err(), "{sql}");
        }
    }

    #[test]
    fn untyped_null_parameter_binds_cleanly() {
        let params = [Parameter::null_untyped()];
        assert!(build_tiberius_query("SELECT @P1", &params).is_ok());
    }

    #[test]
    fn strict_vs_extended_decimal_decoding_matches_contract() {
        let num = tiberius::numeric::Numeric::new_with_scale(125, 2);
        assert_eq!(
            decode_column_data(ColumnData::Numeric(Some(num)), false)
                .unwrap_err()
                .kind(),
            ErrorKind::Decode
        );
        assert_eq!(
            decode_column_data(ColumnData::Numeric(Some(num)), true).unwrap(),
            Value::Decimal("1.25".to_owned())
        );
    }

    #[test]
    fn tiberius_error_codes_and_tds_dates_classify_cleanly() {
        assert_eq!(classify_mssql_code(2627).kind(), ErrorKind::Constraint);
        assert_eq!(
            classify_mssql_code(2627).constraint_kind(),
            Some(ConstraintKind::Unique)
        );
        assert_eq!(
            classify_mssql_code(515).constraint_kind(),
            Some(ConstraintKind::NotNull)
        );
        assert_eq!(classify_mssql_code(1205).kind(), ErrorKind::Busy);
        assert_eq!(classify_mssql_code(1205).driver(), Some("mssql"));
        assert_eq!(classify_mssql_code(1205).numeric_code(), Some(1205));
        assert_eq!(classify_mssql_code(102).kind(), ErrorKind::InvalidArgument);
        assert_eq!(classify_mssql_code(18456).kind(), ErrorKind::Authentication);
        assert_eq!(classify_mssql_code(40615).kind(), ErrorKind::Authentication);
        assert_eq!(classify_mssql_code(40613).kind(), ErrorKind::Unavailable);
        assert_eq!(classify_mssql_code(40613).numeric_code(), Some(40613));
        assert_eq!(classify_mssql_code(40197).kind(), ErrorKind::Unavailable);
        assert_eq!(classify_mssql_code(10928).kind(), ErrorKind::Unavailable);
        assert_eq!(classify_mssql_code(50001).kind(), ErrorKind::Server);
        assert_eq!(classify_mssql_code(40143).kind(), ErrorKind::Connection);
        // Unknown pre-execution Azure availability errors keep Unavailable under write mapping.
        let write_unavail = classify_mssql_code(40613);
        assert_eq!(write_unavail.kind(), ErrorKind::Unavailable);
        assert_eq!(
            write_unavail
                .with_kind(ErrorKind::WriteOutcomeUnknown)
                .numeric_code(),
            Some(40613)
        );
        assert_eq!(format_tds_date(0).unwrap(), "1970-01-01");
        assert_eq!(format_tds_date(-YEAR_1_TO_UNIX_DAYS).unwrap(), "0001-01-01");
        assert_eq!(
            format_tds_date(-YEAR_1900_TO_UNIX_DAYS).unwrap(),
            "1900-01-01"
        );
        let guid = tiberius::Uuid::from_bytes([7u8; 16]);
        assert_eq!(
            decode_column_data(ColumnData::Guid(Some(guid)), true).unwrap(),
            Value::Uuid([7u8; 16])
        );
        let dt2 = super::unix_micros_to_datetime2(1_709_210_096_125_000).unwrap();
        assert_eq!(
            decode_column_data(ColumnData::DateTime2(Some(dt2)), true).unwrap(),
            Value::Timestamp(1_709_210_096_125_000)
        );
        assert_eq!(
            decode_column_data(
                ColumnData::DateTimeOffset(Some(tiberius::time::DateTimeOffset::new(dt2, 120))),
                true
            )
            .unwrap(),
            Value::TimestampTz(1_709_210_096_125_000)
        );
        assert_eq!(
            decode_column_data(
                ColumnData::DateTimeOffset(Some(tiberius::time::DateTimeOffset::new(dt2, -300))),
                true
            )
            .unwrap(),
            Value::TimestampTz(1_709_210_096_125_000)
        );
        assert_eq!(
            decode_column_data(
                ColumnData::DateTimeOffset(Some(tiberius::time::DateTimeOffset::new(dt2, 900))),
                true
            )
            .unwrap_err()
            .kind(),
            ErrorKind::Decode
        );
    }

    #[test]
    fn app_lock_resources_are_bounded_and_nul_free() {
        for resource in ["", "x\0y"] {
            assert!(!valid_app_lock_resource(resource));
        }
        assert!(valid_app_lock_resource(
            "neotales-migration-mssql/lock/v1/test"
        ));
        assert!(valid_app_lock_resource(&"a".repeat(255)));
        assert!(!valid_app_lock_resource(&"a".repeat(256)));
    }

    #[test]
    fn app_lock_return_codes_are_decoded_without_collapsing_negatives() {
        for granted in [0, 1] {
            assert!(app_lock_status(granted).is_ok());
        }
        for (status, expected) in [
            (-1, ErrorKind::Timeout),
            (-2, ErrorKind::Cancelled),
            (-3, ErrorKind::Busy),
            (-999, ErrorKind::InvalidArgument),
            (-4, ErrorKind::Unsupported),
            (2, ErrorKind::Unsupported),
        ] {
            assert_eq!(app_lock_status(status).unwrap_err().kind(), expected);
        }
    }

    #[test]
    fn guarded_schema_exception_accepts_only_canonical_matching_identifiers() {
        for name in ["tenant", "quo'te", "brack]et", "semi;colon"] {
            let sql = neotales_dbapi::schema::guarded_create_schema(name);
            assert!(super::preflight_trusted_script(&sql).is_ok(), "{name:?}");
        }
        let good = neotales_dbapi::schema::guarded_create_schema("tenant");
        for sql in [
            good.replace("[tenant]", "[other]"),
            good.replace("[tenant]", "[tenant]]"),
            format!("{good}; EXEC dbo.proc"),
            format!("{good} EXEC dbo.proc"),
            good.replace("[tenant]", "[tenant]; EXEC dbo.proc--"),
            "EXEC(N'SELECT 1')".to_owned(),
            "EXEC sys.sp_executesql N'SELECT 1'".to_owned(),
        ] {
            assert!(super::preflight_trusted_script(&sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn preflight_trusted_script_rejects_without_dispatch() {
        assert!(super::preflight_trusted_script("SELECT 1").is_ok());
        assert!(super::preflight_trusted_script("CREATE TABLE dbo.x (id int)").is_ok());
        assert!(super::preflight_trusted_script("UPDATE dbo.x SET id = 1").is_ok());
        assert!(
            super::preflight_trusted_script(
                "UPDATE dbo.x SET id = 1 /* comment */ WHERE id = 2 -- trailing"
            )
            .is_ok()
        );
        for sql in [
            "EXEC sys.sp_getapplock 'x'",
            "SET NOEXEC ON",
            "UPDATE dbo.x SET id = 1 SET NOEXEC ON",
            "UPDATE dbo.x SET id = 1; SET PARSEONLY ON",
            "SET ANSI_DEFAULTS ON\nUPDATE dbo.x SET id = 1",
            "SELECT 1\nSET IMPLICIT_TRANSACTIONS ON",
            "UPDATE dbo.x SET id = 1; dbo.proc",
            "UPDATE dbo.x SET id = (SELECT 1)",
            "UPDATE dbo.x SET id = 1 FROM dbo.y",
        ] {
            assert_eq!(
                super::preflight_trusted_script(sql).unwrap_err().kind(),
                ErrorKind::Unsupported,
                "{sql}"
            );
        }
        assert_eq!(
            super::preflight_trusted_script("COMMIT TRANSACTION")
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            super::preflight_trusted_script("SELECT 1\nGO\nSELECT 2")
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
    }

    #[test]
    fn trusted_modules_keep_native_begin_end_without_relaxing_ordinary_batches() {
        for module in [
            "CREATE PROCEDURE dbo.p AS BEGIN SELECT 1; SELECT 'GO'; END;",
            "CREATE OR ALTER PROCEDURE dbo.p AS BEGIN SELECT 2; END;",
            "CREATE TRIGGER dbo.tr ON dbo.t AFTER INSERT AS BEGIN INSERT INTO dbo.audit(id) SELECT id FROM inserted; END;",
        ] {
            super::preflight_trusted_script(module).unwrap();
        }
        for rejected in [
            "SELECT 1; END;",
            "CREATE PROCEDURE dbo.p AS BEGIN SET NOCOUNT ON; SELECT 1; END;",
            "CREATE PROCEDURE dbo.p AS BEGIN EXEC dbo.other; END;",
            "CREATE PROCEDURE dbo.p AS BEGIN COMMIT TRANSACTION; END;",
            "CREATE PROCEDURE dbo.p AS BEGIN SELECT 1;",
        ] {
            assert!(super::preflight_trusted_script(rejected).is_err());
        }
    }

    #[test]
    fn trusted_modules_and_generated_views_keep_separate_server_batches() {
        use neotales_dbapi::query::{Select, SelectItem, TableRef, prelude::col};
        use neotales_dbapi::schema::prelude::*;
        let query = Select::new()
            .select_item(SelectItem::Expr {
                expr: col("id"),
                alias: None,
            })
            .from(TableRef::new("source").unwrap());
        let plan = SchemaBuilder::new()
            .create("source", |t| {
                t.integer("id");
            })
            .create_view("head", query)
            .dialect_sql(
                DialectSql::new().mssql("CREATE PROCEDURE dbo.p AS BEGIN SELECT 'GO'; END;"),
            )
            .create("tail", |t| {
                t.integer("id");
            })
            .build();
        let script = plan.to_script(neotales_dbapi::Dialect::Mssql).unwrap();
        let batches = neotales_dbapi::sql_server_batches::split_batches(&script).unwrap();
        assert_eq!(batches.len(), 4);
        for batch in batches {
            super::preflight_trusted_script(batch).unwrap();
        }
        assert_eq!(script.matches("\nGO\n").count(), 3);
        assert!(!script.contains("GO;"));
    }

    #[test]
    fn confirmed_commit_reset_failure_discards_connection() {
        let invalidated = std::cell::Cell::new(false);
        super::finish_confirmed_commit(
            Err(neotales_dbapi::DbError::new(ErrorKind::Connection)),
            || invalidated.set(true),
        );
        assert!(invalidated.get());
    }

    #[test]
    fn execute_accepts_only_restricted_single_insert() {
        assert!(super::check_single_insert("INSERT INTO dbo.t (a,b) VALUES (@P1, 2);").is_ok());
        assert!(
            super::check_single_insert(
                "INSERT INTO [dbo].[t] ([a], [b], [c]) VALUES (@P1, NULL, 'hi'), (@P2, NULL, 'yo')"
            )
            .is_ok()
        );
        assert!(super::check_single_insert("INSERT INTO [t] DEFAULT VALUES").is_ok());
        for sql in [
            "SELECT 1\nSELECT 2",
            "INSERT INTO dbo.t VALUES (1) INSERT INTO dbo.t VALUES (2)",
            "INSERT INTO dbo.t VALUES (1); SELECT 2",
            "INSERT INTO dbo.t VALUES ((1))",
            "INSERT INTO dbo.t VALUES (1) -- comment\rDROP TABLE dbo.t",
        ] {
            assert_eq!(
                super::check_single_insert(sql).unwrap_err().kind(),
                ErrorKind::Unsupported,
                "{sql}"
            );
        }
    }

    // Private parser branching: only the model's fixed timestamp expression is admitted.
    #[test]
    fn single_insert_accepts_model_database_timestamps_only() {
        let query = neotales_dbapi::query::Insert::into("events").row(
            neotales_dbapi::query::NamedRow::new()
                .set(
                    "created_at",
                    neotales_dbapi::query::Expr::raw("CURRENT_TIMESTAMP", vec![]),
                )
                .set(
                    "updated_at",
                    neotales_dbapi::query::Expr::raw("CURRENT_TIMESTAMP", vec![]),
                ),
        );
        let built =
            neotales_dbapi::query::Query::render(&query, neotales_dbapi::Dialect::Mssql).unwrap();
        let (sql, _) = built.into_sql_and_options();
        assert!(super::check_single_insert(&sql).is_ok());
        for value in [
            "(CURRENT_TIMESTAMP())",
            "((CURRENT_TIMESTAMP))",
            "(GETDATE())",
            "(CURRENT_TIMESTAMP + 1)",
        ] {
            assert!(
                super::check_single_insert(&format!("INSERT INTO events VALUES ({value})"))
                    .is_err()
            );
        }
    }

    #[test]
    fn execute_accepts_complete_restricted_update() {
        for sql in [
            "UPDATE dbo.t SET a = 1",
            "UPDATE dbo.t SET a = @P1, b = 'text' WHERE id = @P2;",
            "UPDATE [dbo].[t] SET [a] = N'it''s', [b] = NULL WHERE [id] = -2",
            "/* lead */ UPDATE t SET a = b WHERE (x = 1 OR y <> 2) AND z IS NOT NULL -- trail",
            "update T set A=+1 where ID>=10",
            "UPDATE [dbo].[t] SET [cnt] = ([cnt] + @P1) WHERE [id] = @P2",
            "UPDATE dbo.t SET cnt = cnt - 1 WHERE id = @P1",
        ] {
            assert!(super::check_single_update(sql).is_ok(), "{sql}");
        }
        for sql in [
            "SET a = 1",
            "UPDATE dbo.t SET @x = 1",
            "UPDATE dbo.t SET a = (SELECT 1)",
            "UPDATE dbo.t SET a = @P1 + @P2 + @P3",
            "UPDATE dbo.t SET a = fn(1)",
            "UPDATE dbo.t SET a = 1 FROM dbo.u WHERE u.id = t.id",
            "UPDATE dbo.t SET a = 1; SELECT 2",
            "UPDATE dbo.t SET a = 1; UPDATE dbo.t SET a = 2",
            "UPDATE dbo.t SET a = 1 SET NOEXEC ON",
            "UPDATE dbo.t SET a = 1 WHERE id = 1 SET PARSEONLY ON",
            "UPDATE dbo.t SET a = 1 /* open",
        ] {
            assert!(super::check_single_update(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn set_usage_requires_validated_statement_boundaries() {
        assert!(super::check_single_write("UPDATE dbo.t SET a = @P1").is_ok());
        assert!(super::check_single_write("INSERT INTO dbo.t VALUES (1)").is_ok());
        for sql in [
            "SET NOEXEC ON",
            "UPDATE dbo.t SET a = 1; SET NOEXEC ON",
            "UPDATE dbo.t SET a = 1; dbo.proc",
            "CREATE TABLE dbo.t (a int)\nUPDATE dbo.t SET a = 1",
            "IF 1 = 1 UPDATE dbo.t SET a = 1",
            "UPDATE dbo.t SET a = 1 GO",
        ] {
            let scan = scan_sql(sql).unwrap();
            assert!(
                super::check_set_usage(sql, &scan).is_err(),
                "must reject {sql}"
            );
        }
        assert!(
            super::check_set_usage(
                "CREATE TABLE dbo.t (a int); UPDATE dbo.t SET a = 1 WHERE a = 0;",
                &scan_sql("CREATE TABLE dbo.t (a int); UPDATE dbo.t SET a = 1 WHERE a = 0;")
                    .unwrap()
            )
            .is_ok()
        );
    }

    #[test]
    fn cr_terminates_line_comments_in_every_code_path() {
        let sql = "SELECT 1 -- comment\rSET NOEXEC ON";
        let scan = scan_sql(sql).unwrap();
        assert!(
            scan.tokens
                .iter()
                .any(|token| token.eq_ignore_ascii_case("set")),
            "CR must end the line comment so SET is a code token"
        );
        assert!(check_no_caller_set(&scan).is_err());
        assert!(super::check_set_usage(sql, &scan).is_err());
        assert!(
            super::check_single_update("UPDATE dbo.t SET a = 1 -- comment\rSET NOEXEC ON").is_err()
        );
        assert!(
            super::check_single_update("UPDATE dbo.t SET a = 1 -- comment\rDROP TABLE dbo.t")
                .is_err()
        );
        assert!(super::check_single_update("UPDATE dbo.t SET a = 1 -- c\rWHERE id = 2").is_ok());
        assert!(super::check_single_update("UPDATE dbo.t SET a = 1 -- c\r\nWHERE id = 2").is_ok());
        assert!(
            super::check_single_update("UPDATE dbo.t SET a = 1 -- comment\nSET NOEXEC ON").is_err()
        );
    }

    #[test]
    fn scanner_handles_tsql_quotes_and_nested_comments() {
        assert!(scan_sql("SELECT 'a''?b'").is_ok());
        assert!(scan_sql("SELECT \"a\"\"?b\"").is_ok());
        assert!(scan_sql("SELECT [a]]?b]").is_ok());
        for sql in ["SELECT 'x", "SELECT [x", "/* x"] {
            assert_eq!(
                scan_sql(sql).unwrap_err().kind(),
                ErrorKind::InvalidArgument,
                "{sql}"
            );
        }
    }

    #[test]
    fn one_statement_and_transaction_control_are_checked() {
        for sql in [
            "COMMIT",
            "ROLLBACK TRANSACTION",
            "SAVE TRANSACTION p",
            "BEGIN TRANSACTION",
            "BEGIN TRAN",
            "USE master",
        ] {
            let scan = scan_sql(sql).unwrap();
            assert_eq!(
                check_no_transaction_control(&scan).unwrap_err().kind(),
                ErrorKind::InvalidArgument,
                "{sql}"
            );
        }
        let scan = scan_sql("BEGIN TRY SELECT 1 END TRY BEGIN CATCH SELECT 2 END CATCH").unwrap();
        assert!(check_no_transaction_control(&scan).is_ok());
    }

    #[test]
    fn indirect_and_implicit_transactions_are_rejected() {
        let noexec = scan_sql("SET NOEXEC ON").unwrap();
        assert!(check_no_caller_set(&noexec).is_err());
        for sql in ["EXEC('SELECT 1')", "sp_who", "EXECUTE dbo.p"] {
            let scan = scan_sql(sql).unwrap();
            assert_eq!(
                check_no_indirect(&scan).unwrap_err().kind(),
                ErrorKind::Unsupported,
                "{sql}"
            );
        }
        for sql in [
            "SET IMPLICIT_TRANSACTIONS ON",
            "SET XACT_ABORT ON",
            "SET ANSI_DEFAULTS ON",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        ] {
            let scan = scan_sql(sql).unwrap();
            assert_eq!(
                check_no_caller_set(&scan).unwrap_err().kind(),
                ErrorKind::Unsupported,
                "{sql}"
            );
        }
        let scan = scan_sql("SET NOCOUNT ON").unwrap();
        assert_eq!(
            check_no_caller_set(&scan).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }

    #[test]
    fn go_and_control_words_inside_literals_are_ignored() {
        let scan = scan_sql("SELECT 'GO', [GO], \"GO\" -- GO\n/* GO */").unwrap();
        assert!(check_no_transaction_control(&scan).is_ok());
        let scan = scan_sql("SELECT 1\nGO\nSELECT 2").unwrap();
        assert_eq!(
            check_no_transaction_control(&scan).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        let scan = scan_sql("SELECT 1\nBEGIN TRANSACTION").unwrap();
        assert_eq!(
            check_no_transaction_control(&scan).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        let scan = scan_sql("SET /* comment */ IMPLICIT_TRANSACTIONS ON").unwrap();
        assert_eq!(
            check_no_caller_set(&scan).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }

    #[test]
    fn configuration_redacts_and_validates() {
        let config = MssqlConfig::new("db.example", 1433, "sa", "secret-value", "app")
            .tls(MssqlTls::Insecure);
        let debug = format!("{config:?}");
        for value in ["db.example", "sa", "secret-value", "app", "1433"] {
            assert!(!debug.contains(value), "{debug} contains {value}");
        }
        assert!(config.validate().is_ok());
        assert!(
            MssqlConfig::new("", 1433, "sa", "secret", "app")
                .validate()
                .is_err()
        );
        assert!(
            MssqlConfig::new("db.example", 0, "sa", "secret", "app")
                .validate()
                .is_err()
        );
        assert!(
            MssqlConfig::new("db.example", 1433, "sa", "", "app")
                .validate()
                .is_ok()
        );
        assert!(
            MssqlConfig::new("db.example", 1433, "sa", "bad\0pw", "app")
                .validate()
                .is_err()
        );
        for host in ["127.0.0.1", "::1", "[::1]"] {
            assert!(
                MssqlConfig::new(host, 1433, "sa", "", "app")
                    .tls(MssqlTls::PlaintextLoopbackOnly)
                    .validate()
                    .is_ok(),
                "{host} must be allowed for PlaintextLoopbackOnly"
            );
        }
        assert!(
            MssqlConfig::new("localhost", 1433, "sa", "", "app")
                .tls(MssqlTls::PlaintextLoopbackOnly)
                .validate()
                .is_err()
        );
        assert!(
            MssqlConfig::new("db.example", 1433, "sa", "", "app")
                .tls(MssqlTls::PlaintextLoopbackOnly)
                .validate()
                .is_err()
        );
        assert!(
            MssqlConfig::new("db.example", 1433, "sa", "", "app")
                .tls(MssqlTls::Plaintext)
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn write_gate_accepts_query_builder_and_single_ddl_and_rejects_multistatement() {
        use neotales_dbapi::query::{Delete, Insert, Query, Update};
        use neotales_dbapi::{Dialect, col, row};

        let ins = Insert::into("users")
            .rows([
                row! { name: "Ada", bio: null },
                row! { name: "Grace", bio: "mathematician" },
            ])
            .render(Dialect::Mssql)
            .unwrap();
        assert!(
            super::check_single_write(ins.sql()).is_ok(),
            "{}",
            ins.sql()
        );

        let upd = Update::table("users")
            .set_null("bio")
            .where_expr(col!("id").in_list([1_i64, 2_i64]))
            .where_expr(col!("age").between(18_i64, 65_i64))
            .where_expr(col!("name").ilike("%ada%"))
            .where_expr(!col!("flags").in_list(Vec::<i64>::new()))
            .render(Dialect::Mssql)
            .unwrap();
        assert!(
            super::check_single_write(upd.sql()).is_ok(),
            "{}",
            upd.sql()
        );

        let del = Delete::from("users")
            .where_expr(col!("id").eq(5_i64).and(col!("active").ne(false)))
            .render(Dialect::Mssql)
            .unwrap();
        assert!(
            super::check_single_write(del.sql()).is_ok(),
            "{}",
            del.sql()
        );

        for ddl in [
            "CREATE TABLE [dbo].[users] ([id] BIGINT PRIMARY KEY, [name] NVARCHAR(255) NOT NULL)",
            "CREATE UNIQUE INDEX [idx_users_email] ON [dbo].[users] ([email])",
            "CREATE INDEX [idx_users_email] ON [dbo].[users] ([email]) INCLUDE ([name])",
            "CREATE SCHEMA [app]",
            "ALTER TABLE [dbo].[users] ADD [bio] NVARCHAR(MAX) NULL",
            "ALTER TABLE [dbo].[users] DROP COLUMN [bio]",
            "DROP INDEX IF EXISTS [idx_users_email] ON [dbo].[users]",
            "DROP TABLE IF EXISTS [dbo].[users];",
            "TRUNCATE TABLE [dbo].[users]",
        ] {
            assert!(super::check_single_write(ddl).is_ok(), "{ddl}");
        }

        for rejected in [
            "CREATE INDEX [i] ON [t] ([a]) INCLUDE ([b]); EXEC other",
            "CREATE INDEX [i] ON [t] ([a]) INCLUDE ([b],)",
            "CREATE INDEX [i] ON [t] ([a]) INCLUDE ([b]) INCLUDE ([c])",
            "CREATE INDEX [i] ON [t] ([a]) INCLUDE ()",
            "CREATE INDEX [i] ON [t] ([a]) INCLUDE ([b] DESC)",
            "CREATE INDEX [i] ON [t] ([a]) INCLUDE ([b]) DROP TABLE [t]",
            "CREATE INDEX [i] ON [t] ([a]) INCLUDE ([b]) WHERE [a] = 1; DELETE FROM [t]",
            "CREATE SPATIAL INDEX [i] ON [t] ([g]) INCLUDE ([b])",
            "CREATE SPATIAL INDEX [i] ON [t] ([g]) WHERE 1=1",
            "CREATE SPATIAL INDEX [i] ON [t] ([g], [h])",
            "CREATE SPATIAL INDEX [i] ON [t] ([g] DESC)",
            "CREATE SPATIAL INDEX [i] ON [t] ()",
            "CREATE SPATIAL INDEX [i] ON [t] ([g]); EXEC other",
            "CREATE SPATIAL INDEX [i] ON [t] ([g]) ON [other]",
            "CREATE UNIQUE SPATIAL INDEX [i] ON [t] ([g])",
        ] {
            assert!(super::check_single_write(rejected).is_err(), "{rejected}");
        }

        for rejected in [
            "CREATE TABLE [a] ([id] INT); DROP TABLE [b]",
            "CREATE TABLE [a] ([id] INT) DROP TABLE [b]",
            "ALTER TABLE [a] ADD [x] INT DROP TABLE [b]",
            "DELETE FROM [users]; DROP TABLE [users]",
            "DELETE FROM [users] WHERE id = 1 EXEC xp_cmdshell 'dir'",
            "DROP TABLE [users]; SELECT 1",
            "EXEC sp_executesql N'SELECT 1'",
        ] {
            assert!(super::check_single_write(rejected).is_err(), "{rejected}");
        }
    }

    // Critical private DDL grammar must accept the schema compiler's complete index family.
    #[test]
    fn generated_mssql_index_ddl_is_accepted_with_exact_supported_tails() {
        use neotales_dbapi::Dialect;
        use neotales_dbapi::query::prelude::col;
        use neotales_dbapi::schema::SchemaBuilder;

        let plan = SchemaBuilder::new()
            .create("places", |table| {
                table.id();
                table.string("email");
                table.string("name");
                table.index(["email"]);
                table.unique(["email"]);
                table.index(["email"]).where_expr(col("email").ne(""));
                table.unique(["email"]).where_expr(col("email").ne(""));
                table.index(["email"]).include(["name"]);
                table.unique(["email"]).include(["name"]);
                table
                    .index(["email"])
                    .include(["name"])
                    .where_expr(col("email").ne(""));
                table
                    .unique(["email"])
                    .include(["name"])
                    .where_expr(col("email").ne(""));
                table.spatial_index("location");
            })
            .build();
        let sql = plan.to_script(Dialect::Mssql).unwrap();
        for statement in sql
            .split(';')
            .filter(|statement| !statement.trim().is_empty())
        {
            assert!(
                super::check_single_write(statement).is_ok(),
                "generated statement rejected: {statement}"
            );
        }
    }
}
#[cfg(test)]
mod wp1_tests {
    // Critical parser boundary: generated DDL is accepted, never arbitrary EXEC.
    #[test]
    fn fixed_default_teardown_preflight_is_exact_and_parameter_bounded() {
        use neotales_dbapi::Dialect;
        use neotales_dbapi::query::Ident;
        use neotales_dbapi::schema::prelude::*;
        let options = SchemaCompileOptions::default()
            .default_schema(Dialect::Mssql, Ident::new("d'bo").unwrap());
        let plan = SchemaBuilder::new()
            .table("t]x", |table| {
                table.string("one").default("value");
                table.integer("two").default(2);
            })
            .build();
        let (_, down) = plan
            .to_migration_scripts_with_options(Dialect::Mssql, &options)
            .unwrap();
        let down = down.unwrap();
        for batch in neotales_dbapi::sql_server_batches::split_batches(&down).unwrap() {
            super::preflight_trusted_script(batch).unwrap();
        }
        assert_eq!(
            down.matches(neotales_dbapi::schema::DROP_DEFAULT_PREFIX)
                .count(),
            2
        );
        let prefix = neotales_dbapi::schema::DROP_DEFAULT_PREFIX;
        for arguments in [
            "N'[dbo].[t]', N'c'",
            "N'[t]', N'c'",
            "N'[d]]bo].[té]', N'c''é'",
        ] {
            let sql = format!("{prefix}{arguments}; SELECT 1;");
            super::preflight_trusted_script(&sql).unwrap();
        }
        for arguments in [
            "N'dbo.t', N'c'",
            "N'[a].[b].[c]', N'c'",
            "N'[]', N'c'",
            "N'[t]', N''",
            "'[t]', N'c'",
            "N'[t]', 'c'",
            "N'[t]', N'c', N'extra'",
            "N'[t]', N'c' EXEC other",
            "N'[t]--', N'c'",
            "N'[t]', N'c\n'",
        ] {
            assert!(super::preflight_trusted_script(&format!("{prefix}{arguments}")).is_err());
        }
        let altered = down.replace("DECLARE @ddl", "DECLARE @evil");
        assert!(
            neotales_dbapi::sql_server_batches::split_batches(&altered)
                .unwrap()
                .iter()
                .any(|batch| super::preflight_trusted_script(batch).is_err())
        );
        assert!(
            super::preflight_trusted_script(&format!("{prefix}N'[t]', N'c'; EXEC other")).is_err()
        );
        assert!(super::preflight_trusted_script("EXEC sys.sp_executesql N'SELECT 1'").is_err());
        assert!(super::preflight_trusted_script(&format!("{prefix}N'[t]', N'c'; COMMIT")).is_err());

        let index = SchemaBuilder::new()
            .op(CreateIndex::new("t", "c").name("i'x").if_not_exists())
            .build();
        super::preflight_trusted_script(
            &index
                .to_script_with_options(Dialect::Mssql, &options)
                .unwrap(),
        )
        .unwrap();
    }
}

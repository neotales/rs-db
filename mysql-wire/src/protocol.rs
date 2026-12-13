//! MySQL v10 connection handshake, TLS upgrade, query execution, and result draining.

use std::{
    fmt, io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use bytes::{BufMut, BytesMut};
use neotales_dbapi::{DbError, ErrorKind, Parameter, Row, RowLimit, collect::BoundedRowCollector};
use neotales_dbapi_tls::{TlsConnector, TlsMode, VerifiedTlsStream, validate_loopback_host};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    time::timeout,
};
use zeroize::Zeroizing;

use crate::{
    auth::{auth_response_for_plugin, encrypt_caching_sha2_rsa},
    codec::{
        ColumnDef, DecodePolicy, build_query_packet, build_stmt_close_packet,
        build_stmt_execute_packet, decode_binary_row, decode_text_row,
    },
    packet::{
        Cursor, MAX_HANDSHAKE_PACKET_BYTES, MAX_TOTAL_PACKET_BYTES, SERVER_MORE_RESULTS_EXISTS,
        SERVER_STATUS_IN_TRANS, is_resultset_end, parse_eof_packet, parse_err_packet,
        parse_ok_packet, read_packet_bounded, read_packet_into, write_packet,
    },
};

const COM_RESET_CONNECTION: u8 = 0x1F;
const MAX_RESULT_COLUMNS: usize = 4096;

fn dispatched_error(error: DbError, incomplete: bool) -> DbError {
    if error.numeric_code().is_none()
        && (incomplete || matches!(error.kind(), ErrorKind::Connection | ErrorKind::Timeout))
    {
        error.with_kind(ErrorKind::WriteOutcomeUnknown)
    } else {
        error
    }
}

const CLIENT_LONG_PASSWORD: u32 = 1 << 0;
const CLIENT_CONNECT_WITH_DB: u32 = 1 << 3;
const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SSL: u32 = 1 << 11;
const CLIENT_TRANSACTIONS: u32 = 1 << 13;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_MULTI_STATEMENTS: u32 = 1 << 16;
const CLIENT_MULTI_RESULTS: u32 = 1 << 17;
const CLIENT_PS_MULTI_RESULTS: u32 = 1 << 18;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
const CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA: u32 = 1 << 21;
const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;

const CHARSET_UTF8MB4_GENERAL_CI: u8 = 45;
const MAX_WIRE_PACKET_LIMIT: u32 = 0x0100_0000;

/// Configuration for opening a [`WireConn`].
#[derive(Clone)]
#[non_exhaustive]
pub struct WireConfig {
    /// Server hostname or IP literal.
    pub host: String,
    /// Server TCP port.
    pub port: u16,
    /// Authentication user name.
    pub user: String,
    /// Optional password (zeroized on drop).
    pub password: Option<Zeroizing<String>>,
    /// Default schema / database selected at handshake time.
    pub database: String,
    /// Transport security mode.
    pub tls: TlsMode,
    /// TCP + handshake timeout.
    pub connect_timeout: Duration,
    /// Row type decoding policy.
    pub decode_policy: DecodePolicy,
}

impl WireConfig {
    /// Creates a value with the required fields and safe defaults.
    #[must_use]
    pub fn new(host: String, port: u16, user: String, database: String, tls: TlsMode) -> Self {
        Self {
            host,
            port,
            user,
            password: None,
            database,
            tls,
            connect_timeout: Duration::from_secs(15),
            decode_policy: DecodePolicy::default(),
        }
    }
    /// Sets `host`; all other fields retain their current values.
    #[must_use]
    pub fn with_host(mut self, host: String) -> Self {
        self.host = host;
        self
    }
    /// Sets `port`; all other fields retain their current values.
    #[must_use]
    pub fn with_port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }
    /// Sets `user`; all other fields retain their current values.
    #[must_use]
    pub fn with_user(mut self, user: String) -> Self {
        self.user = user;
        self
    }
    /// Sets `password`; all other fields retain their current values.
    #[must_use]
    pub fn with_password(mut self, password: Option<Zeroizing<String>>) -> Self {
        self.password = password;
        self
    }
    /// Sets `database`; all other fields retain their current values.
    #[must_use]
    pub fn with_database(mut self, database: String) -> Self {
        self.database = database;
        self
    }
    /// Sets `tls`; all other fields retain their current values.
    #[must_use]
    pub fn with_tls(mut self, tls: TlsMode) -> Self {
        self.tls = tls;
        self
    }
    /// Sets `connect_timeout`; all other fields retain their current values.
    #[must_use]
    pub fn with_connect_timeout(mut self, connect_timeout: Duration) -> Self {
        self.connect_timeout = connect_timeout;
        self
    }
    /// Sets `decode_policy`; all other fields retain their current values.
    #[must_use]
    pub fn with_decode_policy(mut self, decode_policy: DecodePolicy) -> Self {
        self.decode_policy = decode_policy;
        self
    }
}

impl fmt::Debug for WireConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WireConfig")
            .field("host", &"[redacted]")
            .field("port", &"[redacted]")
            .field("user", &"[redacted]")
            .field("password", &self.password.as_ref().map(|_| "[redacted]"))
            .field("database", &"[redacted]")
            .field("tls", &self.tls)
            .field("connect_timeout", &self.connect_timeout)
            .field("decode_policy", &self.decode_policy)
            .finish_non_exhaustive()
    }
}

impl WireConfig {
    /// Validates configuration invariants before performing any network I/O.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] for empty/NUL strings, port 0, zero timeout, or
    /// non-loopback hosts under [`TlsMode::PlaintextLoopbackOnly`].
    pub fn validate(&self) -> Result<(), DbError> {
        if self.host.is_empty()
            || self.host.len() > 255
            || self.host.as_bytes().contains(&0)
            || self.port == 0
            || self.user.is_empty()
            || self.user.len() > 255
            || self.user.as_bytes().contains(&0)
            || self.database.is_empty()
            || self.database.len() > 64
            || self.database.as_bytes().contains(&0)
            || self
                .password
                .as_ref()
                .is_some_and(|pw| pw.as_bytes().contains(&0))
            || self.connect_timeout.is_zero()
        {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        match &self.tls {
            TlsMode::PlaintextLoopbackOnly => validate_loopback_host(&self.host)?,
            TlsMode::VerifyFull(_) | TlsMode::InsecureEncrypted | TlsMode::Plaintext => {}
            // Reject unfamiliar security policy even when a cached connector is supplied.
            _ => return Err(DbError::new(ErrorKind::Unsupported)),
        }
        Ok(())
    }

    /// Builds the optional TLS connector once so callers/pools can cache it across connections.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] or [`ErrorKind::Connection`] on invalid TLS roots.
    pub fn build_tls_connector(&self) -> Result<Option<TlsConnector>, DbError> {
        match &self.tls {
            TlsMode::VerifyFull(roots) => TlsConnector::new(roots).map(Some).map_err(DbError::from),
            TlsMode::InsecureEncrypted => TlsConnector::insecure().map(Some).map_err(DbError::from),
            TlsMode::PlaintextLoopbackOnly | TlsMode::Plaintext => Ok(None),
            _ => Err(DbError::new(ErrorKind::Unsupported)),
        }
    }
}

enum WireStream {
    Plain(TcpStream),
    Tls(Box<VerifiedTlsStream<TcpStream>>),
}

impl WireStream {
    const fn is_tls(&self) -> bool {
        matches!(self, Self::Tls(_))
    }
}

impl AsyncRead for WireStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for WireStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

#[derive(Debug)]
struct HandshakeV10 {
    capabilities: u32,
    seed: Vec<u8>,
    plugin: String,
}

impl HandshakeV10 {
    fn parse(payload: &[u8]) -> Result<Self, DbError> {
        if payload.first() == Some(&0xFF) {
            return Err(parse_err_packet(payload)?.into_db_error());
        }
        let mut cur = Cursor::new(payload);
        let protocol = cur.read_u8()?;
        if protocol != 10 {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        let _server_version = cur.read_nul_bytes()?;
        let _conn_id = cur.read_u32_le()?;
        let part1 = cur.read_bytes(8)?;
        let _filler = cur.read_u8()?;
        let cap_low = u32::from(cur.read_u16_le()?);
        let _charset = cur.read_u8()?;
        let _status = cur.read_u16_le()?;
        let cap_high = u32::from(cur.read_u16_le()?);
        let capabilities = cap_low | (cap_high << 16);
        if (capabilities & CLIENT_PROTOCOL_41) == 0 {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        let auth_len = cur.read_u8()?;
        cur.skip(10)?; // reserved
        let mut seed = part1.to_vec();
        if (capabilities & CLIENT_SECURE_CONNECTION) != 0 {
            let part2_len = usize::from(auth_len.saturating_sub(8)).max(13);
            let actual_len = part2_len.min(cur.remaining());
            let part2 = cur.read_bytes(actual_len)?;
            // Strip trailing NUL padding byte when present.
            let trimmed = part2.strip_suffix(&[0]).unwrap_or(part2);
            seed.extend_from_slice(trimmed);
        }
        let plugin = if (capabilities & CLIENT_PLUGIN_AUTH) != 0 && !cur.is_empty() {
            cur.read_nul_string()
                .unwrap_or_else(|_| "mysql_native_password".to_owned())
        } else {
            "mysql_native_password".to_owned()
        };
        Ok(Self {
            capabilities,
            seed,
            plugin,
        })
    }
}

/// Active MySQL/MariaDB v10 protocol session over TCP or TLS.
pub struct WireConn {
    stream: WireStream,
    deprecate_eof: bool,
    server_status: u16,
    broken: bool,
    decode_policy: DecodePolicy,
}

impl fmt::Debug for WireConn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WireConn")
            .field("tls", &self.stream.is_tls())
            .field("broken", &self.broken)
            .field("in_transaction", &self.in_transaction())
            .finish_non_exhaustive()
    }
}

impl WireConn {
    /// Connects to the server, performs TLS negotiation (if configured), and authenticates.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] for invalid configuration, [`ErrorKind::Timeout`]
    /// when `connect_timeout` elapses, [`ErrorKind::Unsupported`] for incompatible server auth
    /// requirements, or [`ErrorKind::Connection`] on transport/handshake failure.
    pub async fn connect(config: &WireConfig) -> Result<Self, DbError> {
        Self::connect_with_connector(config, None).await
    }

    /// Connects to the server using an optional pre-built [`TlsConnector`], performs TLS
    /// negotiation (if configured), and authenticates.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] for invalid configuration, [`ErrorKind::Timeout`]
    /// when `connect_timeout` elapses, [`ErrorKind::Unsupported`] for incompatible server auth
    /// requirements, or [`ErrorKind::Connection`] on transport/handshake failure.
    pub async fn connect_with_connector(
        config: &WireConfig,
        connector: Option<&TlsConnector>,
    ) -> Result<Self, DbError> {
        config.validate()?;
        let deadline = config.connect_timeout;
        timeout(deadline, Self::connect_inner(config, connector))
            .await
            .map_err(|_| DbError::new(ErrorKind::Timeout))?
    }

    async fn connect_inner(
        config: &WireConfig,
        cached_connector: Option<&TlsConnector>,
    ) -> Result<Self, DbError> {
        let tcp = TcpStream::connect((config.host.as_str(), config.port))
            .await
            .map_err(|err| {
                if err.kind() == io::ErrorKind::TimedOut {
                    DbError::new(ErrorKind::Timeout)
                } else {
                    DbError::new(ErrorKind::Connection)
                }
            })?;
        let _ = tcp.set_nodelay(true);
        let mut stream = WireStream::Plain(tcp);
        let mut seq = 0u8;

        let greeting =
            read_packet_bounded(&mut stream, &mut seq, MAX_HANDSHAKE_PACKET_BYTES).await?;
        let handshake = HandshakeV10::parse(&greeting)?;

        let mut client_caps = CLIENT_LONG_PASSWORD
            | CLIENT_PROTOCOL_41
            | CLIENT_SECURE_CONNECTION
            | CLIENT_PLUGIN_AUTH
            | CLIENT_CONNECT_WITH_DB
            | CLIENT_MULTI_STATEMENTS
            | CLIENT_MULTI_RESULTS
            | CLIENT_PS_MULTI_RESULTS
            | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | CLIENT_TRANSACTIONS;
        let deprecate_eof = (handshake.capabilities & CLIENT_DEPRECATE_EOF) != 0;
        if deprecate_eof {
            client_caps |= CLIENT_DEPRECATE_EOF;
        }

        let connector = match cached_connector {
            Some(cached) => Some(cached.clone()),
            None => config.build_tls_connector()?,
        };

        if let Some(connector) = connector {
            stream = Self::upgrade_tls(
                stream,
                connector,
                &handshake,
                &mut client_caps,
                &mut seq,
                &config.host,
            )
            .await?;
        }

        let initial_auth = auth_response_for_plugin(
            &handshake.plugin,
            config.password.as_deref().map(String::as_str),
            &handshake.seed,
            stream.is_tls(),
        )?;

        let mut resp = BytesMut::with_capacity(128);
        resp.put_u32_le(client_caps);
        resp.put_u32_le(MAX_WIRE_PACKET_LIMIT);
        resp.put_u8(CHARSET_UTF8MB4_GENERAL_CI);
        resp.put_bytes(0, 23);
        resp.put_slice(config.user.as_bytes());
        resp.put_u8(0);
        if (handshake.capabilities & CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA) != 0 {
            crate::packet::write_lenenc_bytes(&mut resp, &initial_auth);
        } else {
            let len = u8::try_from(initial_auth.len())
                .map_err(|_| DbError::new(ErrorKind::Unsupported))?;
            resp.put_u8(len);
            resp.put_slice(&initial_auth);
        }
        resp.put_slice(config.database.as_bytes());
        resp.put_u8(0);
        resp.put_slice(handshake.plugin.as_bytes());
        resp.put_u8(0);

        write_packet(&mut stream, &resp, &mut seq).await?;

        let allow_plaintext_rsa = matches!(config.tls, TlsMode::PlaintextLoopbackOnly);
        let status = Self::complete_auth(
            &mut stream,
            &mut seq,
            config.password.as_deref().map(String::as_str),
            &handshake.seed,
            allow_plaintext_rsa,
            deprecate_eof,
        )
        .await?;

        let mut conn = Self {
            stream,
            deprecate_eof,
            server_status: status,
            broken: false,
            decode_policy: config.decode_policy,
        };
        conn.init_session().await?;
        Ok(conn)
    }

    async fn upgrade_tls(
        mut stream: WireStream,
        connector: TlsConnector,
        handshake: &HandshakeV10,
        client_caps: &mut u32,
        seq: &mut u8,
        host: &str,
    ) -> Result<WireStream, DbError> {
        if (handshake.capabilities & CLIENT_SSL) == 0 {
            return Err(DbError::new(ErrorKind::Connection));
        }
        *client_caps |= CLIENT_SSL;
        let mut ssl_req = BytesMut::with_capacity(32);
        ssl_req.put_u32_le(*client_caps);
        ssl_req.put_u32_le(MAX_WIRE_PACKET_LIMIT);
        ssl_req.put_u8(CHARSET_UTF8MB4_GENERAL_CI);
        ssl_req.put_bytes(0, 23);
        write_packet(&mut stream, &ssl_req, seq).await?;

        let WireStream::Plain(plain_tcp) = stream else {
            return Err(DbError::new(ErrorKind::Connection));
        };
        let tls_stream = connector
            .connect(plain_tcp, host)
            .await
            .map_err(DbError::from)?;
        Ok(WireStream::Tls(Box::new(tls_stream)))
    }

    async fn init_session(&mut self) -> Result<(), DbError> {
        if self.decode_policy == DecodePolicy::Extended
            && let Err(err) = self.execute_text("SET SESSION time_zone = '+00:00'").await
        {
            self.broken = true;
            return Err(err);
        }
        Ok(())
    }

    async fn complete_auth(
        stream: &mut WireStream,
        seq: &mut u8,
        password: Option<&str>,
        initial_seed: &[u8],
        allow_plaintext_rsa: bool,
        _deprecate_eof: bool,
    ) -> Result<u16, DbError> {
        let mut current_seed = Zeroizing::new(initial_seed.to_vec());
        loop {
            let pkt = read_packet_bounded(stream, seq, MAX_HANDSHAKE_PACKET_BYTES).await?;
            match pkt.first() {
                Some(&0x00) => {
                    let ok = parse_ok_packet(&pkt)?;
                    return Ok(ok.status_flags);
                }
                Some(&0xFF) => {
                    return Err(parse_err_packet(&pkt)?.into_db_error());
                }
                Some(&0xFE) => {
                    // AuthSwitchRequest
                    if pkt.len() < 2 {
                        return Err(DbError::new(ErrorKind::Unsupported));
                    }
                    let mut cur = Cursor::new(&pkt[1..]);
                    let plugin = cur.read_nul_string()?;
                    let seed = cur.as_slice().strip_suffix(&[0]).unwrap_or(cur.as_slice());
                    *current_seed = seed.to_vec();
                    let auth = auth_response_for_plugin(&plugin, password, seed, stream.is_tls())?;
                    write_packet(stream, &auth, seq).await?;
                }
                Some(&0x01) => {
                    let code = pkt.get(1).copied();
                    match code {
                        Some(0x03) => {
                            // caching_sha2_password fast auth succeeded; server sends OK packet next.
                        }
                        Some(0x04) => {
                            if stream.is_tls() {
                                let pw = password.unwrap_or("");
                                let mut clear = Zeroizing::new(Vec::with_capacity(pw.len() + 1));
                                clear.extend_from_slice(pw.as_bytes());
                                clear.push(0);
                                write_packet(stream, &clear, seq).await?;
                            } else if allow_plaintext_rsa {
                                // Request server's RSA public key for caching_sha2_password over
                                // loopback plaintext (`RequestPublicKey = 0x02`); never send cleartext.
                                write_packet(stream, &[0x02], seq).await?;
                                let pk_pkt =
                                    read_packet_bounded(stream, seq, MAX_HANDSHAKE_PACKET_BYTES)
                                        .await?;
                                match pk_pkt.first() {
                                    Some(&0x01) => {
                                        let cipher = Zeroizing::new(encrypt_caching_sha2_rsa(
                                            &pk_pkt[1..],
                                            password.unwrap_or(""),
                                            &current_seed,
                                        )?);
                                        write_packet(stream, &cipher, seq).await?;
                                    }
                                    Some(&0xFF) => {
                                        return Err(parse_err_packet(&pk_pkt)?.into_db_error());
                                    }
                                    _ => return Err(DbError::new(ErrorKind::Unsupported)),
                                }
                            } else {
                                return Err(DbError::new(ErrorKind::Unsupported));
                            }
                        }
                        _ => return Err(DbError::new(ErrorKind::Connection)),
                    }
                }
                _ => return Err(DbError::new(ErrorKind::Connection)),
            }
        }
    }

    /// Returns `true` unless the connection hit a protocol desync or transport failure.
    #[must_use]
    pub const fn is_healthy(&self) -> bool {
        !self.broken
    }

    /// Returns `true` if the server last reported an active transaction.
    #[must_use]
    pub const fn in_transaction(&self) -> bool {
        (self.server_status & SERVER_STATUS_IN_TRANS) != 0
    }

    /// Marks the connection unhealthy so the pool drops it instead of reusing it.
    pub const fn mark_broken(&mut self) {
        self.broken = true;
    }

    /// Overrides the row [`DecodePolicy`] used by future queries on this connection.
    pub const fn set_decode_policy(&mut self, policy: DecodePolicy) {
        self.decode_policy = policy;
    }

    /// Sends `COM_PING` and waits for the server `OK` packet.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Connection`] or [`ErrorKind::Timeout`] if the connection failed.
    pub async fn ping(&mut self) -> Result<(), DbError> {
        let mut seq = 0u8;
        if let Err(err) = write_packet(&mut self.stream, &[0x0E], &mut seq).await {
            self.broken = true;
            return Err(err);
        }
        let pkt = match read_packet_bounded(&mut self.stream, &mut seq, MAX_HANDSHAKE_PACKET_BYTES)
            .await
        {
            Ok(p) => p,
            Err(err) => {
                self.broken = true;
                return Err(err);
            }
        };
        if pkt.first() == Some(&0x00) {
            let ok = parse_ok_packet(&pkt)?;
            self.server_status = ok.status_flags;
            Ok(())
        } else if pkt.first() == Some(&0xFF) {
            Err(parse_err_packet(&pkt)?.into_db_error())
        } else {
            self.broken = true;
            Err(DbError::new(ErrorKind::Connection))
        }
    }

    /// Sends `COM_RESET_CONNECTION` to clear session-scoped state (transactions, variables,
    /// temporary tables) and re-applies connection-level settings before pool reuse.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Connection`], [`ErrorKind::Timeout`], or a server error, and marks
    /// the connection broken on failure so the pool discards it.
    pub async fn reset_connection(&mut self) -> Result<(), DbError> {
        let mut seq = 0u8;
        if let Err(err) = write_packet(&mut self.stream, &[COM_RESET_CONNECTION], &mut seq).await {
            self.broken = true;
            return Err(err);
        }
        let pkt = match read_packet_bounded(&mut self.stream, &mut seq, MAX_HANDSHAKE_PACKET_BYTES)
            .await
        {
            Ok(p) => p,
            Err(err) => {
                self.broken = true;
                return Err(err);
            }
        };
        match pkt.first() {
            Some(&0x00) => {
                let ok = parse_ok_packet(&pkt)?;
                self.server_status = ok.status_flags;
            }
            Some(&0xFF) => {
                self.broken = true;
                return Err(parse_err_packet(&pkt)?.into_db_error());
            }
            _ => {
                self.broken = true;
                return Err(DbError::new(ErrorKind::Connection));
            }
        }
        self.init_session().await
    }

    /// Sends a best-effort `COM_QUIT` without waiting for a response.
    pub async fn quit(&mut self) {
        self.broken = true;
        let mut seq = 0u8;
        let _ = write_packet(&mut self.stream, &[0x01], &mut seq).await;
    }

    /// Runs `sql` using the text protocol (`COM_QUERY`), draining all result sets and summing
    /// affected rows.
    ///
    /// # Errors
    /// Returns a sanitized [`DbError`]. Marks the connection broken on I/O or framing errors.
    pub async fn execute_text(&mut self, sql: &str) -> Result<u64, DbError> {
        let result = self.execute_text_dispatched(sql).await;
        result.map_err(|error| dispatched_error(error, self.broken))
    }

    async fn execute_text_dispatched(&mut self, sql: &str) -> Result<u64, DbError> {
        let payload = build_query_packet(sql);
        let mut seq = 0u8;
        if let Err(err) = write_packet(&mut self.stream, &payload, &mut seq).await {
            self.broken = true;
            return Err(err);
        }
        let mut total_affected = 0u64;
        loop {
            let pkt = match read_packet_bounded(&mut self.stream, &mut seq, MAX_TOTAL_PACKET_BYTES)
                .await
            {
                Ok(p) => p,
                Err(err) => {
                    self.broken = true;
                    return Err(err);
                }
            };
            match pkt.first() {
                Some(&0x00) => {
                    let ok = parse_ok_packet(&pkt).inspect_err(|_| self.broken = true)?;
                    self.server_status = ok.status_flags;
                    total_affected = total_affected.saturating_add(ok.affected_rows);
                    if (ok.status_flags & SERVER_MORE_RESULTS_EXISTS) == 0 {
                        return Ok(total_affected);
                    }
                }
                Some(&0xFF) => {
                    return Err(parse_err_packet(&pkt)
                        .inspect_err(|_| self.broken = true)?
                        .into_write_error());
                }
                Some(_) => {
                    let col_count = self.parse_col_count(&pkt)?;
                    let _cols = self
                        .read_column_defs(col_count, MAX_RESULT_COLUMNS, &mut seq, false)
                        .await?;
                    let status = self.drain_rows(&mut seq).await?;
                    self.server_status = status;
                    if (status & SERVER_MORE_RESULTS_EXISTS) == 0 {
                        return Ok(total_affected);
                    }
                }
                None => {
                    self.broken = true;
                    return Err(DbError::new(ErrorKind::Connection));
                }
            }
        }
    }

    /// Runs `sql` using the text protocol (`COM_QUERY`) and returns bounded result sets.
    ///
    /// # Errors
    /// A fail-fast memory-limit abort after dispatch returns
    /// [`ErrorKind::WriteOutcomeUnknown`] and marks the connection unusable, because terminal
    /// status was not received. A bounded scalar conversion overflow drained to terminal status
    /// returns [`ErrorKind::Overflow`] and leaves the connection clean. Other failures return a
    /// sanitized [`DbError`].
    pub async fn fetch_text(
        &mut self,
        sql: &str,
        limit: RowLimit,
    ) -> Result<Vec<Vec<Row>>, DbError> {
        let result = self.fetch_text_dispatched(sql, limit).await;
        result.map_err(|error| dispatched_error(error, self.broken))
    }

    async fn fetch_text_dispatched(
        &mut self,
        sql: &str,
        limit: RowLimit,
    ) -> Result<Vec<Vec<Row>>, DbError> {
        let payload = build_query_packet(sql);
        let mut seq = 0u8;
        if let Err(err) = write_packet(&mut self.stream, &payload, &mut seq).await {
            self.broken = true;
            return Err(err);
        }
        let mut collector = BoundedRowCollector::new(limit);
        let max_row_bytes = limit
            .bytes()
            .saturating_add(64 * 1024)
            .min(MAX_TOTAL_PACKET_BYTES);
        self.collect_result_sets(
            &mut seq,
            false,
            &mut collector,
            max_row_bytes,
            limit.max_columns(),
        )
        .await?;
        Ok(collector.into_sets())
    }

    /// Prepares `sql`, binds `params`, executes via `COM_STMT_EXECUTE`, and closes the statement.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] on arity mismatch, or a sanitized [`DbError`].
    pub async fn execute_binary(
        &mut self,
        sql: &str,
        params: &[Parameter],
    ) -> Result<u64, DbError> {
        let (stmt_id, num_params) = self.stmt_prepare(sql).await?;
        if usize::from(num_params) != params.len() {
            let _ = self.stmt_close(stmt_id).await;
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        let res = self.stmt_execute_update(stmt_id, params).await;
        let _ = self.stmt_close(stmt_id).await;
        res
    }

    /// Prepares `sql`, binds `params`, fetches bounded result sets via `COM_STMT_EXECUTE`, and
    /// closes the statement.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] on arity mismatch. A fail-fast memory-limit abort
    /// after dispatch returns [`ErrorKind::WriteOutcomeUnknown`] and marks the connection unusable,
    /// because terminal status was not received. A bounded scalar conversion overflow drained to
    /// terminal status returns [`ErrorKind::Overflow`] and leaves the connection clean. Other
    /// failures return a sanitized [`DbError`].
    pub async fn fetch_binary(
        &mut self,
        sql: &str,
        params: &[Parameter],
        limit: RowLimit,
    ) -> Result<Vec<Vec<Row>>, DbError> {
        let (stmt_id, num_params) = self.stmt_prepare(sql).await?;
        if usize::from(num_params) != params.len() {
            let _ = self.stmt_close(stmt_id).await;
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        let res = self.stmt_fetch_sets(stmt_id, params, limit).await;
        let _ = self.stmt_close(stmt_id).await;
        res
    }

    async fn stmt_prepare(&mut self, sql: &str) -> Result<(u32, u16), DbError> {
        let mut req = Vec::with_capacity(1 + sql.len());
        req.push(0x16); // COM_STMT_PREPARE
        req.extend_from_slice(sql.as_bytes());
        let mut seq = 0u8;
        if let Err(err) = write_packet(&mut self.stream, &req, &mut seq).await {
            self.broken = true;
            return Err(err);
        }
        let pkt = match read_packet_bounded(&mut self.stream, &mut seq, MAX_HANDSHAKE_PACKET_BYTES)
            .await
        {
            Ok(p) => p,
            Err(err) => {
                self.broken = true;
                return Err(err);
            }
        };
        if pkt.first() == Some(&0xFF) {
            return Err(parse_err_packet(&pkt)
                .inspect_err(|_| self.broken = true)?
                .into_write_error());
        }
        let (stmt_id, num_columns, num_params) =
            Self::parse_prepare_ok(&pkt).inspect_err(|_| {
                self.broken = true;
            })?;

        if num_params > 0 {
            self.skip_prepare_defs(usize::from(num_params), &mut seq)
                .await?;
        }
        if num_columns > 0 {
            self.skip_prepare_defs(usize::from(num_columns), &mut seq)
                .await?;
        }
        Ok((stmt_id, num_params))
    }

    async fn skip_prepare_defs(&mut self, count: usize, seq: &mut u8) -> Result<(), DbError> {
        for _ in 0..count {
            if let Err(err) =
                read_packet_bounded(&mut self.stream, seq, MAX_HANDSHAKE_PACKET_BYTES).await
            {
                self.broken = true;
                return Err(err);
            }
        }
        if !self.deprecate_eof {
            match read_packet_bounded(&mut self.stream, seq, MAX_HANDSHAKE_PACKET_BYTES).await {
                Ok(pkt) if pkt.first() == Some(&0xFE) => {}
                _ => {
                    self.broken = true;
                    return Err(DbError::new(ErrorKind::Connection));
                }
            }
        }
        Ok(())
    }

    async fn stmt_close(&mut self, stmt_id: u32) -> Result<(), DbError> {
        if self.broken {
            return Ok(());
        }
        let pkt = build_stmt_close_packet(stmt_id);
        let mut seq = 0u8;
        if let Err(err) = write_packet(&mut self.stream, &pkt, &mut seq).await {
            self.broken = true;
            return Err(err);
        }
        Ok(())
    }

    async fn stmt_execute_update(
        &mut self,
        stmt_id: u32,
        params: &[Parameter],
    ) -> Result<u64, DbError> {
        let req = build_stmt_execute_packet(stmt_id, params)?;
        let result = self.stmt_execute_update_dispatched(&req).await;
        result.map_err(|error| dispatched_error(error, self.broken))
    }

    async fn stmt_execute_update_dispatched(&mut self, req: &[u8]) -> Result<u64, DbError> {
        let mut seq = 0u8;
        if let Err(err) = write_packet(&mut self.stream, req, &mut seq).await {
            self.broken = true;
            return Err(err);
        }
        let mut total_affected = 0u64;
        loop {
            let pkt = match read_packet_bounded(&mut self.stream, &mut seq, MAX_TOTAL_PACKET_BYTES)
                .await
            {
                Ok(p) => p,
                Err(err) => {
                    self.broken = true;
                    return Err(err);
                }
            };
            match pkt.first() {
                Some(&0x00) => {
                    let ok = parse_ok_packet(&pkt).inspect_err(|_| self.broken = true)?;
                    self.server_status = ok.status_flags;
                    total_affected = total_affected.saturating_add(ok.affected_rows);
                    if (ok.status_flags & SERVER_MORE_RESULTS_EXISTS) == 0 {
                        return Ok(total_affected);
                    }
                }
                Some(&0xFF) => {
                    return Err(parse_err_packet(&pkt)
                        .inspect_err(|_| self.broken = true)?
                        .into_write_error());
                }
                Some(_) => {
                    let col_count = self.parse_col_count(&pkt)?;
                    let _cols = self
                        .read_column_defs(col_count, MAX_RESULT_COLUMNS, &mut seq, false)
                        .await?;
                    let status = self.drain_rows(&mut seq).await?;
                    self.server_status = status;
                    if (status & SERVER_MORE_RESULTS_EXISTS) == 0 {
                        return Ok(total_affected);
                    }
                }
                None => {
                    self.broken = true;
                    return Err(DbError::new(ErrorKind::Connection));
                }
            }
        }
    }

    async fn stmt_fetch_sets(
        &mut self,
        stmt_id: u32,
        params: &[Parameter],
        limit: RowLimit,
    ) -> Result<Vec<Vec<Row>>, DbError> {
        let req = build_stmt_execute_packet(stmt_id, params)?;
        let result = self.stmt_fetch_dispatched(&req, limit).await;
        result.map_err(|error| dispatched_error(error, self.broken))
    }

    async fn stmt_fetch_dispatched(
        &mut self,
        req: &[u8],
        limit: RowLimit,
    ) -> Result<Vec<Vec<Row>>, DbError> {
        let mut seq = 0u8;
        if let Err(err) = write_packet(&mut self.stream, req, &mut seq).await {
            self.broken = true;
            return Err(err);
        }
        let mut collector = BoundedRowCollector::new(limit);
        let max_row_bytes = limit
            .bytes()
            .saturating_add(64 * 1024)
            .min(MAX_TOTAL_PACKET_BYTES);
        self.collect_result_sets(
            &mut seq,
            true,
            &mut collector,
            max_row_bytes,
            limit.max_columns(),
        )
        .await?;
        Ok(collector.into_sets())
    }

    fn parse_prepare_ok(pkt: &[u8]) -> Result<(u32, u16, u16), DbError> {
        let mut cur = Cursor::new(pkt);
        let status = cur.read_u8()?;
        if status != 0x00 {
            return Err(DbError::new(ErrorKind::Connection));
        }
        let stmt_id = cur.read_u32_le()?;
        let num_columns = cur.read_u16_le()?;
        let num_params = cur.read_u16_le()?;
        let _reserved = cur.read_u8()?;
        if cur.remaining() >= 2 {
            let _warnings = cur.read_u16_le()?;
        }
        Ok((stmt_id, num_columns, num_params))
    }

    fn parse_col_count(&mut self, pkt: &[u8]) -> Result<usize, DbError> {
        let mut cur = Cursor::new(pkt);
        let raw = cur.read_lenenc_int().inspect_err(|_| self.broken = true)?;
        usize::try_from(raw).map_err(|_| {
            self.broken = true;
            DbError::new(ErrorKind::Overflow)
        })
    }

    #[allow(clippy::too_many_lines)]
    async fn collect_result_sets(
        &mut self,
        seq: &mut u8,
        binary: bool,
        collector: &mut BoundedRowCollector,
        max_row_packet_bytes: usize,
        max_columns: usize,
    ) -> Result<(), DbError> {
        let mut deferred_error: Option<DbError> = None;
        loop {
            let pkt = match read_packet_bounded(&mut self.stream, seq, MAX_HANDSHAKE_PACKET_BYTES)
                .await
            {
                Ok(p) => p,
                Err(err) => {
                    self.broken = true;
                    return Err(err);
                }
            };
            match pkt.first() {
                Some(&0x00) => {
                    let ok = parse_ok_packet(&pkt).inspect_err(|_| self.broken = true)?;
                    self.server_status = ok.status_flags;
                    if (ok.status_flags & SERVER_MORE_RESULTS_EXISTS) == 0 {
                        return match deferred_error {
                            Some(err) => Err(err),
                            None => Ok(()),
                        };
                    }
                }
                Some(&0xFF) => {
                    return Err(parse_err_packet(&pkt)
                        .inspect_err(|_| self.broken = true)?
                        .into_write_error());
                }
                Some(_) => {
                    let col_count = self.parse_col_count(&pkt)?;
                    if deferred_error.is_none()
                        && let Err(err) = collector.begin_set()
                    {
                        if err.kind() == ErrorKind::Overflow {
                            self.broken = true;
                            return Err(err);
                        }
                        deferred_error = Some(err);
                    }
                    let cols = self
                        .read_column_defs(col_count, max_columns, seq, true)
                        .await?;
                    let shared_names: Arc<[Arc<str>]> =
                        cols.iter().map(|col| Arc::clone(&col.name)).collect();
                    let mut row_pkt = Vec::new();
                    let status = loop {
                        match read_packet_into(
                            &mut self.stream,
                            seq,
                            max_row_packet_bytes,
                            &mut row_pkt,
                        )
                        .await
                        {
                            Ok(()) => (),
                            Err(err) => {
                                self.broken = true;
                                return Err(err);
                            }
                        }
                        if row_pkt.first() == Some(&0xFF) {
                            return Err(parse_err_packet(&row_pkt)
                                .inspect_err(|_| self.broken = true)?
                                .into_write_error());
                        }
                        if is_resultset_end(&row_pkt) {
                            break self
                                .extract_end_status(&row_pkt)
                                .inspect_err(|_| self.broken = true)?;
                        }
                        if deferred_error.is_none() {
                            let decoded = if binary {
                                decode_binary_row(
                                    &row_pkt,
                                    &cols,
                                    &shared_names,
                                    self.decode_policy,
                                )
                            } else {
                                decode_text_row(&row_pkt, &cols, &shared_names, self.decode_policy)
                            };
                            match decoded {
                                Ok(row) => {
                                    if let Err(err) = collector.push_row(row) {
                                        if err.kind() == ErrorKind::Overflow {
                                            self.broken = true;
                                            return Err(err);
                                        }
                                        deferred_error = Some(err);
                                    }
                                }
                                Err(err) => {
                                    // The packet is already bounded and allocated. A value
                                    // conversion failure (including unsigned integer overflow)
                                    // can be deferred until terminal status proves completion.
                                    // Collector and packet overflows still close immediately.
                                    deferred_error = Some(err);
                                }
                            }
                        }
                    };
                    self.server_status = status;
                    if (status & SERVER_MORE_RESULTS_EXISTS) == 0 {
                        return match deferred_error {
                            Some(err) => Err(err),
                            None => Ok(()),
                        };
                    }
                }
                None => {
                    self.broken = true;
                    return Err(DbError::new(ErrorKind::Connection));
                }
            }
        }
    }

    async fn read_column_defs(
        &mut self,
        col_count: usize,
        max_columns: usize,
        seq: &mut u8,
        keep_names: bool,
    ) -> Result<Vec<ColumnDef>, DbError> {
        if col_count > max_columns.min(MAX_RESULT_COLUMNS) {
            self.broken = true;
            return Err(DbError::new(ErrorKind::Overflow));
        }
        let mut cols = Vec::with_capacity(col_count.min(64));
        let mut metadata_bytes = 0usize;
        for _ in 0..col_count {
            let pkt = match read_packet_bounded(
                &mut self.stream,
                seq,
                MAX_HANDSHAKE_PACKET_BYTES.min(1024 * 1024 - metadata_bytes),
            )
            .await
            {
                Ok(p) => p,
                Err(err) => {
                    self.broken = true;
                    return Err(err);
                }
            };
            metadata_bytes = metadata_bytes
                .checked_add(pkt.len())
                .filter(|&bytes| bytes <= 1024 * 1024)
                .ok_or_else(|| {
                    self.broken = true;
                    DbError::new(ErrorKind::Overflow)
                })?;
            if keep_names {
                cols.push(ColumnDef::parse(&pkt).inspect_err(|_| self.broken = true)?);
            }
        }
        if !self.deprecate_eof {
            match read_packet_bounded(&mut self.stream, seq, MAX_HANDSHAKE_PACKET_BYTES).await {
                Ok(pkt) if pkt.first() == Some(&0xFE) => {}
                _ => {
                    self.broken = true;
                    return Err(DbError::new(ErrorKind::Connection));
                }
            }
        }
        Ok(cols)
    }

    async fn drain_rows(&mut self, seq: &mut u8) -> Result<u16, DbError> {
        let mut pkt = Vec::new();
        loop {
            match read_packet_into(&mut self.stream, seq, MAX_TOTAL_PACKET_BYTES, &mut pkt).await {
                Ok(()) => (),
                Err(err) => {
                    self.broken = true;
                    return Err(err);
                }
            }
            if pkt.first() == Some(&0xFF) {
                return Err(parse_err_packet(&pkt)
                    .inspect_err(|_| self.broken = true)?
                    .into_write_error());
            }
            if is_resultset_end(&pkt) {
                return self
                    .extract_end_status(&pkt)
                    .inspect_err(|_| self.broken = true);
            }
        }
    }

    fn extract_end_status(&self, pkt: &[u8]) -> Result<u16, DbError> {
        if self.deprecate_eof {
            Ok(parse_ok_packet(pkt)?.status_flags)
        } else {
            Ok(parse_eof_packet(pkt)?.status_flags)
        }
    }
}

#[cfg(test)]
mod tests {
    async fn connected_pair() -> (WireConn, tokio::net::TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        (
            WireConn {
                stream: WireStream::Plain(client),
                deprecate_eof: true,
                server_status: 2,
                broken: false,
                decode_policy: DecodePolicy::StrictDbapi,
            },
            server,
        )
    }

    #[tokio::test]
    async fn lost_execute_ack_is_unknown_but_prepare_failure_is_not() {
        let (mut connection, mut server) = connected_pair().await;
        let peer = tokio::spawn(async move {
            let packet = read_packet(&mut server, &mut 0).await.unwrap();
            assert_eq!(packet[0], 0x17);
        });
        assert_eq!(
            connection
                .stmt_execute_update(1, &[])
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::WriteOutcomeUnknown
        );
        peer.await.unwrap();
        let (mut connection, mut server) = connected_pair().await;
        let peer = tokio::spawn(async move {
            assert_eq!(read_packet(&mut server, &mut 0).await.unwrap()[0], 0x16);
        });
        assert_eq!(
            connection
                .execute_binary("INSERT INTO t VALUES (1)", &[])
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Connection
        );
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn text_and_fetch_lost_ack_are_unknown() {
        for fetch in [false, true] {
            let (mut connection, mut server) = connected_pair().await;
            let peer = tokio::spawn(async move {
                assert_eq!(read_packet(&mut server, &mut 0).await.unwrap()[0], 3);
            });
            let error = if fetch {
                connection
                    .fetch_text(
                        "INSERT INTO t VALUES (1) RETURNING id",
                        RowLimit::new(1, 100).unwrap(),
                    )
                    .await
                    .unwrap_err()
            } else {
                connection
                    .execute_text("INSERT INTO t VALUES (1)")
                    .await
                    .unwrap_err()
            };
            assert_eq!(error.kind(), ErrorKind::WriteOutcomeUnknown);
            peer.await.unwrap();
        }
    }

    // Critical codec/outcome boundary: value conversion is not a memory limit,
    // but it must not hide a missing acknowledgement, including a later set.
    #[tokio::test]
    async fn scalar_overflow_requires_terminal_status_in_text_and_binary_fetches() {
        for binary in [false, true] {
            for complete in [false, true] {
                let (mut connection, mut server) = connected_pair().await;
                let peer = tokio::spawn(async move {
                    let mut seq = 0;
                    let command = read_packet(&mut server, &mut seq).await.unwrap();
                    assert_eq!(command[0], if binary { 0x17 } else { 3 });
                    let mut column = build_col_def("value", MYSQL_TYPE_LONGLONG, 63);
                    let flags_offset = column.len() - 5;
                    column[flags_offset] = 0x20; // UNSIGNED_FLAG
                    write_packet(&mut server, &[1], &mut seq).await.unwrap();
                    write_packet(&mut server, &column, &mut seq).await.unwrap();
                    let row = if binary {
                        let mut row = vec![0, 0]; // binary row tag and NULL bitmap
                        row.extend_from_slice(&u64::MAX.to_le_bytes());
                        row
                    } else {
                        let mut row = BytesMut::new();
                        write_lenenc_bytes(&mut row, b"18446744073709551615");
                        row.to_vec()
                    };
                    write_packet(&mut server, &row, &mut seq).await.unwrap();
                    write_packet(
                        &mut server,
                        &eof_ok_bytes(2 | SERVER_MORE_RESULTS_EXISTS),
                        &mut seq,
                    )
                    .await
                    .unwrap();
                    if complete {
                        write_packet(&mut server, &ok_packet_bytes(0, 2), &mut seq)
                            .await
                            .unwrap();
                    }
                });
                let limit = RowLimit::new(2, 1024).unwrap();
                let error = if binary {
                    connection.stmt_fetch_sets(1, &[], limit).await.unwrap_err()
                } else {
                    connection.fetch_text("SELECT 1", limit).await.unwrap_err()
                };
                assert_eq!(
                    error.kind(),
                    if complete {
                        ErrorKind::Overflow
                    } else {
                        ErrorKind::WriteOutcomeUnknown
                    }
                );
                assert_eq!(connection.is_healthy(), complete);
                peer.await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn cumulative_column_metadata_is_bounded_before_body_allocation() {
        let (mut connection, mut server) = connected_pair().await;
        let peer = tokio::spawn(async move {
            let mut seq = 0;
            let mut packet = build_col_def("id", MYSQL_TYPE_LONGLONG, 63);
            packet.resize(MAX_HANDSHAKE_PACKET_BYTES, 0);
            for _ in 0..16 {
                write_packet(&mut server, &packet, &mut seq).await.unwrap();
            }
            // Only the next header is necessary to prove rejection; never send a body.
            server.write_all(&[1, 0, 0, seq]).await.unwrap();
        });
        assert_eq!(
            connection
                .read_column_defs(17, 17, &mut 0, true)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Overflow
        );
        peer.await.unwrap();
    }
    use super::*;
    use crate::auth::{scramble_caching_sha2, scramble_native_password};
    use crate::codec::{MYSQL_TYPE_LONGLONG, MYSQL_TYPE_VAR_STRING};
    use crate::packet::{read_packet, write_lenenc_bytes};
    use neotales_dbapi::{DbType, Value};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    fn build_handshake_v10(plugin: &str, seed: &[u8; 20]) -> Vec<u8> {
        let mut buf = BytesMut::new();
        buf.put_u8(10); // protocol
        buf.put_slice(b"8.4.0\0");
        buf.put_u32_le(42); // conn_id
        buf.put_slice(&seed[..8]);
        buf.put_u8(0); // filler
        let caps = CLIENT_LONG_PASSWORD
            | CLIENT_PROTOCOL_41
            | CLIENT_SECURE_CONNECTION
            | CLIENT_PLUGIN_AUTH
            | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | CLIENT_DEPRECATE_EOF
            | CLIENT_TRANSACTIONS;
        #[allow(clippy::cast_possible_truncation)]
        buf.put_u16_le((caps & 0xFFFF) as u16);
        buf.put_u8(CHARSET_UTF8MB4_GENERAL_CI);
        buf.put_u16_le(0x0002); // status_flags
        #[allow(clippy::cast_possible_truncation)]
        buf.put_u16_le((caps >> 16) as u16);
        buf.put_u8(21); // auth_plugin_data_len
        buf.put_bytes(0, 10);
        buf.put_slice(&seed[8..]);
        buf.put_u8(0);
        buf.put_slice(plugin.as_bytes());
        buf.put_u8(0);
        buf.to_vec()
    }

    fn build_col_def(name: &str, column_type: u8, charset: u16) -> Vec<u8> {
        let mut buf = BytesMut::new();
        write_lenenc_bytes(&mut buf, b"def");
        write_lenenc_bytes(&mut buf, b"db");
        write_lenenc_bytes(&mut buf, b"tbl");
        write_lenenc_bytes(&mut buf, b"tbl");
        write_lenenc_bytes(&mut buf, name.as_bytes());
        write_lenenc_bytes(&mut buf, name.as_bytes());
        crate::packet::write_lenenc_int(&mut buf, 12);
        buf.put_u16_le(charset);
        buf.put_u32_le(255);
        buf.put_u8(column_type);
        buf.put_u16_le(0);
        buf.put_u8(0);
        buf.put_u16_le(0);
        buf.to_vec()
    }

    fn ok_packet_bytes(affected: u64, status: u16) -> Vec<u8> {
        let mut buf = BytesMut::new();
        buf.put_u8(0x00);
        crate::packet::write_lenenc_int(&mut buf, affected);
        crate::packet::write_lenenc_int(&mut buf, 0);
        buf.put_u16_le(status);
        buf.put_u16_le(0);
        buf.to_vec()
    }

    fn eof_ok_bytes(status: u16) -> Vec<u8> {
        let mut buf = BytesMut::new();
        buf.put_u8(0xFE);
        crate::packet::write_lenenc_int(&mut buf, 0);
        crate::packet::write_lenenc_int(&mut buf, 0);
        buf.put_u16_le(status);
        buf.put_u16_le(0);
        buf.to_vec()
    }

    #[tokio::test]
    async fn mock_server_end_to_end_auth_switch_and_binary_fetch() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seed1 = *b"12345678901234567890";
        let seed2 = *b"abcdefghij1234567890";

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut seq = 0u8;
            let greeting = build_handshake_v10("caching_sha2_password", &seed1);
            write_packet(&mut sock, &greeting, &mut seq).await.unwrap();

            // Client HandshakeResponse41
            let resp = read_packet(&mut sock, &mut seq).await.unwrap();
            let expected1 = scramble_caching_sha2("secret", &seed1);
            assert!(resp.windows(expected1.len()).any(|w| w == &expected1[..]));

            // Send AuthSwitchRequest to mysql_native_password
            let mut sw = BytesMut::new();
            sw.put_u8(0xFE);
            sw.put_slice(b"mysql_native_password\0");
            sw.put_slice(&seed2);
            sw.put_u8(0);
            write_packet(&mut sock, &sw, &mut seq).await.unwrap();

            let auth_resp = read_packet(&mut sock, &mut seq).await.unwrap();
            let expected2 = scramble_native_password("secret", &seed2);
            assert_eq!(auth_resp, &expected2[..]);

            write_packet(&mut sock, &ok_packet_bytes(0, 0x0002), &mut seq)
                .await
                .unwrap();

            // 1) COM_PING
            let ping_pkt = read_packet(&mut sock, &mut seq).await;
            drop(ping_pkt);
        });

        let cfg = WireConfig {
            host: "127.0.0.1".into(),
            port,
            user: "app".into(),
            password: Some(Zeroizing::new("secret".into())),
            database: "appdb".into(),
            tls: TlsMode::PlaintextLoopbackOnly,
            connect_timeout: Duration::from_secs(2),
            decode_policy: DecodePolicy::StrictDbapi,
        };
        let conn = WireConn::connect(&cfg).await.unwrap();
        assert!(conn.is_healthy());
        drop(conn);
        server.await.unwrap();
    }

    async fn serve_binary_session(mut sock: tokio::net::TcpStream) {
        let seed = *b"01234567890123456789";
        let mut seq = 0u8;
        write_packet(
            &mut sock,
            &build_handshake_v10("mysql_native_password", &seed),
            &mut seq,
        )
        .await
        .unwrap();
        let _ = read_packet(&mut sock, &mut seq).await.unwrap();
        write_packet(&mut sock, &ok_packet_bytes(0, 0x0002), &mut seq)
            .await
            .unwrap();

        seq = 0;
        assert_eq!(read_packet(&mut sock, &mut seq).await.unwrap(), &[0x0E]);
        write_packet(&mut sock, &ok_packet_bytes(0, 0x0002), &mut seq)
            .await
            .unwrap();

        seq = 0;
        assert_eq!(read_packet(&mut sock, &mut seq).await.unwrap()[0], 0x03);
        write_packet(&mut sock, &ok_packet_bytes(3, 0x0002), &mut seq)
            .await
            .unwrap();

        seq = 0;
        assert_eq!(read_packet(&mut sock, &mut seq).await.unwrap()[0], 0x16);
        let mut prep_ok = BytesMut::new();
        prep_ok.put_u8(0x00);
        prep_ok.put_u32_le(99);
        prep_ok.put_u16_le(2);
        prep_ok.put_u16_le(1);
        prep_ok.put_u8(0);
        prep_ok.put_u16_le(0);
        write_packet(&mut sock, &prep_ok, &mut seq).await.unwrap();
        for col in [
            build_col_def("?", MYSQL_TYPE_LONGLONG, 63),
            build_col_def("id", MYSQL_TYPE_LONGLONG, 63),
            build_col_def("name", MYSQL_TYPE_VAR_STRING, 45),
        ] {
            write_packet(&mut sock, &col, &mut seq).await.unwrap();
        }

        seq = 0;
        assert_eq!(read_packet(&mut sock, &mut seq).await.unwrap()[0], 0x17);
        for pkt in [
            vec![2],
            build_col_def("id", MYSQL_TYPE_LONGLONG, 63),
            build_col_def("name", MYSQL_TYPE_VAR_STRING, 45),
        ] {
            write_packet(&mut sock, &pkt, &mut seq).await.unwrap();
        }
        let mut row = BytesMut::new();
        row.put_u8(0x00);
        row.put_u8(0x00);
        row.put_i64_le(77);
        write_lenenc_bytes(&mut row, b"vael");
        write_packet(&mut sock, &row, &mut seq).await.unwrap();
        write_packet(&mut sock, &eof_ok_bytes(0x0002), &mut seq)
            .await
            .unwrap();

        seq = 0;
        assert_eq!(
            read_packet(&mut sock, &mut seq).await.unwrap(),
            build_stmt_close_packet(99)
        );
    }

    #[tokio::test]
    async fn mock_server_binary_prepare_execute_and_text_execute() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            serve_binary_session(sock).await;
        });

        let cfg = WireConfig {
            host: "127.0.0.1".into(),
            port,
            user: "app".into(),
            password: None,
            database: "appdb".into(),
            tls: TlsMode::PlaintextLoopbackOnly,
            connect_timeout: Duration::from_secs(2),
            decode_policy: DecodePolicy::StrictDbapi,
        };
        let mut conn = WireConn::connect(&cfg).await.unwrap();
        conn.ping().await.unwrap();
        assert_eq!(conn.execute_text("DELETE FROM t").await.unwrap(), 3);
        let sets = conn
            .fetch_binary(
                "SELECT id, name FROM t WHERE id = ?",
                &[Parameter::new(DbType::I64, Value::I64(77)).unwrap()],
                RowLimit::new(10, 4096).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sets.len(), 1);
        assert_eq!(sets[0][0].get::<i64>("id").unwrap(), 77);
        assert_eq!(sets[0][0].get::<String>("name").unwrap(), "vael");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn caching_sha2_full_auth_fails_closed_on_plaintext() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seed = *b"01234567890123456789";
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut seq = 0u8;
            write_packet(
                &mut sock,
                &build_handshake_v10("caching_sha2_password", &seed),
                &mut seq,
            )
            .await
            .unwrap();
            let _ = read_packet(&mut sock, &mut seq).await.unwrap();
            write_packet(&mut sock, &[0x01, 0x04], &mut seq)
                .await
                .unwrap();
        });

        let cfg = WireConfig {
            host: "127.0.0.1".into(),
            port,
            user: "app".into(),
            password: Some(Zeroizing::new("secret".into())),
            database: "appdb".into(),
            tls: TlsMode::Plaintext,
            connect_timeout: Duration::from_secs(2),
            decode_policy: DecodePolicy::StrictDbapi,
        };
        let err = WireConn::connect(&cfg).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn caching_sha2_full_auth_requests_rsa_key_on_loopback_and_fails_closed_on_bad_key() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seed = *b"01234567890123456789";
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut seq = 0u8;
            write_packet(
                &mut sock,
                &build_handshake_v10("caching_sha2_password", &seed),
                &mut seq,
            )
            .await
            .unwrap();
            let _ = read_packet(&mut sock, &mut seq).await.unwrap();
            write_packet(&mut sock, &[0x01, 0x04], &mut seq)
                .await
                .unwrap();
            let req = read_packet(&mut sock, &mut seq).await.unwrap();
            assert_eq!(req, vec![0x02]);
            write_packet(&mut sock, b"\x01not-a-pem", &mut seq)
                .await
                .unwrap();
        });

        let cfg = WireConfig {
            host: "127.0.0.1".into(),
            port,
            user: "app".into(),
            password: Some(Zeroizing::new("secret".into())),
            database: "appdb".into(),
            tls: TlsMode::PlaintextLoopbackOnly,
            connect_timeout: Duration::from_secs(2),
            decode_policy: DecodePolicy::StrictDbapi,
        };
        let err = WireConn::connect(&cfg).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn excessive_column_count_is_rejected_before_allocation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seed = *b"01234567890123456789";
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut seq = 0u8;
            write_packet(
                &mut sock,
                &build_handshake_v10("mysql_native_password", &seed),
                &mut seq,
            )
            .await
            .unwrap();
            let _ = read_packet(&mut sock, &mut seq).await.unwrap();
            write_packet(&mut sock, &ok_packet_bytes(0, 0x0002), &mut seq)
                .await
                .unwrap();

            seq = 0;
            let _ = read_packet(&mut sock, &mut seq).await.unwrap();
            let mut col_count_pkt = BytesMut::new();
            crate::packet::write_lenenc_int(&mut col_count_pkt, u64::MAX / 2);
            write_packet(&mut sock, &col_count_pkt, &mut seq)
                .await
                .unwrap();
        });

        let cfg = WireConfig {
            host: "127.0.0.1".into(),
            port,
            user: "app".into(),
            password: None,
            database: "appdb".into(),
            tls: TlsMode::PlaintextLoopbackOnly,
            connect_timeout: Duration::from_secs(2),
            decode_policy: DecodePolicy::StrictDbapi,
        };
        let mut conn = WireConn::connect(&cfg).await.unwrap();
        let err = conn
            .fetch_text("SELECT 1", RowLimit::new(4, 1024).unwrap())
            .await
            .unwrap_err();
        // The command was already dispatched and no terminal status was read.
        assert_eq!(err.kind(), ErrorKind::WriteOutcomeUnknown);
        assert!(!conn.is_healthy());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn oversized_handshake_greeting_fails_with_overflow() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            // Length = MAX_HANDSHAKE_PACKET_BYTES + 1 with seq 0; client must reject before reading body.
            let over = u32::try_from(MAX_HANDSHAKE_PACKET_BYTES + 1)
                .unwrap()
                .to_le_bytes();
            let header = [over[0], over[1], over[2], 0];
            let _ = sock.write_all(&header).await;
            let _ = sock.shutdown().await;
        });

        let cfg = WireConfig {
            host: "127.0.0.1".into(),
            port,
            user: "app".into(),
            password: None,
            database: "appdb".into(),
            tls: TlsMode::PlaintextLoopbackOnly,
            connect_timeout: Duration::from_secs(2),
            decode_policy: DecodePolicy::StrictDbapi,
        };
        let err = WireConn::connect(&cfg).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Overflow);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn extended_policy_pins_utc_timezone_on_connect_and_reset() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seed = *b"01234567890123456789";
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut seq = 0u8;
            write_packet(
                &mut sock,
                &build_handshake_v10("mysql_native_password", &seed),
                &mut seq,
            )
            .await
            .unwrap();
            let _ = read_packet(&mut sock, &mut seq).await.unwrap();
            write_packet(&mut sock, &ok_packet_bytes(0, 0x0002), &mut seq)
                .await
                .unwrap();

            // Connect-time SET SESSION time_zone = '+00:00'
            seq = 0;
            let tz1 = read_packet(&mut sock, &mut seq).await.unwrap();
            assert_eq!(tz1[0], 0x03);
            assert_eq!(&tz1[1..], b"SET SESSION time_zone = '+00:00'");
            write_packet(&mut sock, &ok_packet_bytes(0, 0x0002), &mut seq)
                .await
                .unwrap();

            // COM_RESET_CONNECTION
            seq = 0;
            let reset_pkt = read_packet(&mut sock, &mut seq).await.unwrap();
            assert_eq!(reset_pkt, vec![COM_RESET_CONNECTION]);
            write_packet(&mut sock, &ok_packet_bytes(0, 0x0002), &mut seq)
                .await
                .unwrap();

            // Post-reset SET SESSION time_zone = '+00:00'
            seq = 0;
            let tz2 = read_packet(&mut sock, &mut seq).await.unwrap();
            assert_eq!(tz2[0], 0x03);
            assert_eq!(&tz2[1..], b"SET SESSION time_zone = '+00:00'");
            write_packet(&mut sock, &ok_packet_bytes(0, 0x0002), &mut seq)
                .await
                .unwrap();
        });

        let cfg = WireConfig {
            host: "127.0.0.1".into(),
            port,
            user: "app".into(),
            password: None,
            database: "appdb".into(),
            tls: TlsMode::PlaintextLoopbackOnly,
            connect_timeout: Duration::from_secs(2),
            decode_policy: DecodePolicy::Extended,
        };
        let mut conn = WireConn::connect(&cfg).await.unwrap();
        conn.reset_connection().await.unwrap();
        assert!(conn.is_healthy());
        server.await.unwrap();
    }
}

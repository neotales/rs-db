//! Verified `rustls` TLS adapter connecting `neotales-dbapi-tls` to `neotales-tokio-postgres`.

use std::{
    fmt,
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
};

use neotales_dbapi_tls::{TlsConnector, TlsError, TlsErrorKind, VerifiedTlsStream};
use neotales_tokio_postgres::{
    self as postgres, Socket,
    tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Verified TLS configuration for PostgreSQL connections.
#[derive(Clone, Debug)]
pub struct VerifiedTls {
    connector: TlsConnector,
    require_channel_binding: bool,
}

impl VerifiedTls {
    /// Builds a connector using only the supplied DER-encoded trust anchors.
    ///
    /// # Errors
    /// Returns [`TlsError`] with [`TlsErrorKind::InvalidRoots`] if roots are empty or invalid.
    pub fn new(roots: &[&[u8]]) -> Result<Self, TlsError> {
        Ok(Self {
            connector: TlsConnector::from_der(roots)?,
            require_channel_binding: false,
        })
    }

    /// Builds a connector using Mozilla's `webpki-roots`.
    ///
    /// # Errors
    /// Returns [`TlsError`] if connector initialization fails.
    pub fn webpki() -> Result<Self, TlsError> {
        Ok(Self {
            connector: TlsConnector::webpki()?,
            require_channel_binding: false,
        })
    }

    /// Wraps an existing shared [`TlsConnector`].
    #[must_use]
    pub fn from_connector(connector: TlsConnector) -> Self {
        Self {
            connector,
            require_channel_binding: false,
        }
    }
}

/// Verified TLS stream implementing `neotales_tokio_postgres::tls::TlsStream`.
pub struct PgTlsStream<S>(VerifiedTlsStream<S>);

impl<S> fmt::Debug for PgTlsStream<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PgTlsStream(..)")
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for PgTlsStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for PgTlsStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> TlsStream for PgTlsStream<S> {
    fn channel_binding(&self) -> ChannelBinding {
        match self.0.channel_binding_tls_server_end_point() {
            Some(bytes) => ChannelBinding::tls_server_end_point(bytes.to_vec()),
            None => ChannelBinding::none(),
        }
    }
}

/// Per-host `TlsConnect` implementation using `neotales-dbapi-tls`.
#[derive(Debug)]
pub struct HostTls {
    connector: TlsConnector,
    domain: String,
    require_channel_binding: bool,
}

impl<S> MakeTlsConnect<S> for VerifiedTls
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = PgTlsStream<S>;
    type TlsConnect = HostTls;
    type Error = TlsError;

    fn make_tls_connect(&mut self, domain: &str) -> Result<Self::TlsConnect, TlsError> {
        if domain.is_empty() {
            return Err(TlsError::new(TlsErrorKind::TlsRejected));
        }
        Ok(HostTls {
            connector: self.connector.clone(),
            domain: domain.to_owned(),
            require_channel_binding: self.require_channel_binding,
        })
    }
}

impl<S> TlsConnect<S> for HostTls
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = PgTlsStream<S>;
    type Error = TlsError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Stream, TlsError>> + Send>>;

    fn connect(self, stream: S) -> Self::Future {
        Box::pin(async move {
            let verified = self.connector.connect(stream, &self.domain).await?;
            if self.require_channel_binding
                && verified.channel_binding_tls_server_end_point().is_none()
            {
                return Err(TlsError::new(TlsErrorKind::Unsupported));
            }
            Ok(PgTlsStream(verified))
        })
    }
}

/// Cancellation capability created only from a required-TLS connection.
pub struct VerifiedCancel {
    token: postgres::CancelToken,
    tls: VerifiedTls,
}

impl fmt::Debug for VerifiedCancel {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("VerifiedCancel(..)")
    }
}

impl VerifiedCancel {
    /// Sends a cancellation request over a new verified TLS connection.
    ///
    /// # Errors
    /// Returns a sanitized category if the cancellation connection or request fails.
    pub async fn cancel(&self) -> Result<(), TlsError> {
        self.token
            .cancel_query(self.tls.clone())
            .await
            .map_err(|err| driver_error(&err))
    }
}

/// Opens a PostgreSQL connection with TLS required, regardless of the supplied config's mode.
///
/// # Errors
/// Returns a sanitized category for an unsupported option or failed connection.
pub async fn connect(
    config: &postgres::Config,
    mut tls: VerifiedTls,
) -> Result<
    (
        postgres::Client,
        postgres::Connection<Socket, PgTlsStream<Socket>>,
        VerifiedCancel,
    ),
    TlsError,
> {
    if config.get_ssl_negotiation() != postgres::config::SslNegotiation::Postgres {
        return Err(TlsError::new(TlsErrorKind::Unsupported));
    }
    tls.require_channel_binding =
        config.get_channel_binding() == postgres::config::ChannelBinding::Require;
    let mut config = config.clone();
    config.ssl_mode(postgres::config::SslMode::Require);
    let (client, connection) = config
        .connect(tls.clone())
        .await
        .map_err(|err| driver_error(&err))?;
    let cancel = VerifiedCancel {
        token: client.cancel_token(),
        tls,
    };
    Ok((client, connection, cancel))
}

fn driver_error(err: &postgres::Error) -> TlsError {
    use std::error::Error as _;
    if let Some(safe) = err
        .source()
        .and_then(|source| source.downcast_ref::<TlsError>())
    {
        return *safe;
    }
    if err.is_tls_error() {
        TlsError::new(TlsErrorKind::TlsRejected)
    } else if err.is_io_error() {
        TlsError::new(TlsErrorKind::Io)
    } else {
        TlsError::new(TlsErrorKind::Connection)
    }
}

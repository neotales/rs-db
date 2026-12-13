#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

use std::{
    fmt,
    fs::File,
    io::{self, Read as _},
    net::IpAddr,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

const MAX_PEM_FILE_BYTES: u64 = 4 * 1024 * 1024;

use neotales_dbapi::{DbError, ErrorKind};
use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, ServerName, UnixTime},
};
use rustls_pki_types::pem::PemObject;
use sha2::{Digest, Sha256, Sha384, Sha512};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Trust anchor source for verified TLS connections.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TrustRoots {
    /// Mozilla's curated `WebPKI` root certificates (`webpki-roots`).
    Webpki,
    /// Explicit DER-encoded X.509 trust anchor certificates.
    ExplicitDer(Vec<Vec<u8>>),
    /// Path to a PEM-encoded CA certificate bundle.
    PemFile(PathBuf),
}

/// Transport security mode shared by network providers.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TlsMode {
    /// Require TLS >= 1.2 with strict chain and hostname/IP verification.
    VerifyFull(TrustRoots),
    /// Require TLS encryption without verifying the server certificate chain or hostname.
    ///
    /// This is an explicit downgrade and is never selected automatically.
    InsecureEncrypted,
    /// Allow plaintext TCP only for numeric loopback IP addresses (for local tests).
    PlaintextLoopbackOnly,
    /// Explicit opt-in plaintext TCP without TLS (e.g. trusted private network).
    Plaintext,
}

/// Sanitized TLS failure categories; no certificate or host details are retained.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TlsErrorKind {
    /// Unsupported configuration or uncomputable channel binding.
    Unsupported,
    /// Trust anchors are empty, unreadable, or malformed.
    InvalidRoots,
    /// TLS handshake, hostname verification, or certificate chain verification failed.
    TlsRejected,
    /// Underlying transport I/O failure.
    Io,
    /// General connection failure.
    Connection,
}

/// Sanitized TLS error with no underlying payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TlsError(TlsErrorKind);

impl TlsError {
    /// Creates an error from a sanitized category.
    #[must_use]
    pub const fn new(kind: TlsErrorKind) -> Self {
        Self(kind)
    }

    /// Returns the sanitized error category.
    #[must_use]
    pub const fn kind(self) -> TlsErrorKind {
        self.0
    }
}

impl fmt::Display for TlsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "TLS operation failed ({:?})", self.0)
    }
}

impl std::error::Error for TlsError {}

impl From<TlsError> for DbError {
    fn from(error: TlsError) -> Self {
        Self::new(match error.kind() {
            TlsErrorKind::Unsupported => ErrorKind::Unsupported,
            TlsErrorKind::InvalidRoots => ErrorKind::InvalidArgument,
            TlsErrorKind::TlsRejected | TlsErrorKind::Io | TlsErrorKind::Connection => {
                ErrorKind::Connection
            }
        })
    }
}

/// Validated `rustls` client connector with an immutable root store.
#[derive(Clone)]
pub struct TlsConnector {
    config: Arc<ClientConfig>,
}

impl fmt::Debug for TlsConnector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("TlsConnector(..)")
    }
}

impl TlsConnector {
    /// Builds a connector from `roots`.
    ///
    /// # Errors
    /// Returns [`TlsErrorKind::InvalidRoots`] if roots are empty, unreadable, or invalid.
    pub fn new(roots: &TrustRoots) -> Result<Self, TlsError> {
        let store = load_root_store(roots)?;
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|_| TlsError(TlsErrorKind::Connection))?
            .with_root_certificates(store)
            .with_no_client_auth();
        Ok(Self {
            config: Arc::new(config),
        })
    }

    /// Builds a connector using Mozilla's `webpki-roots`.
    ///
    /// # Errors
    /// Returns [`TlsError`] if provider initialization fails.
    pub fn webpki() -> Result<Self, TlsError> {
        Self::new(&TrustRoots::Webpki)
    }

    /// Builds a connector from explicit DER-encoded root certificates.
    ///
    /// # Errors
    /// Returns [`TlsErrorKind::InvalidRoots`] if `roots` is empty or any certificate fails to parse.
    pub fn from_der(roots: &[&[u8]]) -> Result<Self, TlsError> {
        let owned = roots.iter().map(|cert| (*cert).to_vec()).collect();
        Self::new(&TrustRoots::ExplicitDer(owned))
    }

    /// Builds a connector from a PEM CA bundle file.
    ///
    /// # Errors
    /// Returns [`TlsErrorKind::InvalidRoots`] if the file cannot be read or contains no valid roots.
    pub fn from_pem_file(path: impl AsRef<Path>) -> Result<Self, TlsError> {
        Self::new(&TrustRoots::PemFile(path.as_ref().to_path_buf()))
    }

    /// Builds an encrypted TLS connector that skips certificate chain and hostname verification.
    ///
    /// This accepts an attacker who can intercept the connection and is strictly an explicit
    /// downgrade for legacy provider modes.
    ///
    /// # Errors
    /// Returns [`TlsErrorKind::Connection`] if TLS protocol initialization fails.
    pub fn insecure() -> Result<Self, TlsError> {
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = Arc::new(InsecureCertVerifier {
            provider: Arc::clone(&provider),
        });
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|_| TlsError(TlsErrorKind::Connection))?
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_no_client_auth();
        Ok(Self {
            config: Arc::new(config),
        })
    }

    /// Returns the underlying `rustls::ClientConfig` for callers integrating directly with
    /// `tokio-rustls` or third-party adapters.
    #[must_use]
    pub fn client_config(&self) -> &Arc<ClientConfig> {
        &self.config
    }

    /// Upgrades `stream` to verified TLS for `server_name` (DNS hostname or IP literal).
    ///
    /// # Errors
    /// Returns [`TlsErrorKind::TlsRejected`] if `server_name` is invalid or the handshake fails.
    pub async fn connect<S>(
        &self,
        stream: S,
        server_name: &str,
    ) -> Result<VerifiedTlsStream<S>, TlsError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        if server_name.is_empty() {
            return Err(TlsError(TlsErrorKind::TlsRejected));
        }
        let server_name = ServerName::try_from(server_name.to_owned())
            .map_err(|_| TlsError(TlsErrorKind::TlsRejected))?;
        let connector = tokio_rustls::TlsConnector::from(Arc::clone(&self.config));
        let stream = connector
            .connect(server_name, stream)
            .await
            .map_err(|err| {
                if err.kind() == io::ErrorKind::InvalidData || err.get_ref().is_some() {
                    TlsError(TlsErrorKind::TlsRejected)
                } else {
                    TlsError(TlsErrorKind::Io)
                }
            })?;
        let channel_binding = stream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|certs| certs.first())
            .and_then(|leaf| certificate_channel_binding(leaf.as_ref()));
        Ok(VerifiedTlsStream {
            stream,
            channel_binding,
        })
    }
}

/// Verified TLS stream that retains the peer leaf's RFC 5929 channel binding when computable.
pub struct VerifiedTlsStream<S> {
    stream: tokio_rustls::client::TlsStream<S>,
    channel_binding: Option<Vec<u8>>,
}

impl<S> fmt::Debug for VerifiedTlsStream<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("VerifiedTlsStream(..)")
    }
}

impl<S> VerifiedTlsStream<S> {
    /// Returns the verified peer leaf's RFC 5929 `tls-server-end-point` channel binding, if
    /// its signature algorithm carries a fixed digest (`None` for Ed25519 or RSA-PSS).
    #[must_use]
    pub fn channel_binding_tls_server_end_point(&self) -> Option<&[u8]> {
        self.channel_binding.as_deref()
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for VerifiedTlsStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for VerifiedTlsStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[derive(Debug)]
struct InsecureCertVerifier {
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for InsecureCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Validates that `host` is a numeric loopback IP address (`127.0.0.1`, `::1`, etc.).
///
/// Rejects hostnames such as `"localhost"` because DNS resolution can leave the loopback interface.
///
/// # Errors
/// Returns [`ErrorKind::InvalidArgument`] if `host` is not a numeric loopback IP address.
pub fn validate_loopback_host(host: &str) -> Result<(), DbError> {
    let trimmed = host
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(host);
    if trimmed.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()) {
        Ok(())
    } else {
        Err(DbError::new(ErrorKind::InvalidArgument))
    }
}

fn load_root_store(roots: &TrustRoots) -> Result<RootCertStore, TlsError> {
    let mut store = RootCertStore::empty();
    match roots {
        TrustRoots::Webpki => {
            store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
        TrustRoots::ExplicitDer(ders) => {
            if ders.is_empty() {
                return Err(TlsError(TlsErrorKind::InvalidRoots));
            }
            for der in ders {
                let cert = CertificateDer::from(der.as_slice());
                store
                    .add(cert)
                    .map_err(|_| TlsError(TlsErrorKind::InvalidRoots))?;
            }
        }
        TrustRoots::PemFile(path) => {
            let pem = read_pem_file_bounded(path)?;
            let mut added = 0usize;
            for item in CertificateDer::pem_slice_iter(&pem) {
                let cert = item.map_err(|_| TlsError(TlsErrorKind::InvalidRoots))?;
                store
                    .add(cert)
                    .map_err(|_| TlsError(TlsErrorKind::InvalidRoots))?;
                added += 1;
            }
            if added == 0 {
                return Err(TlsError(TlsErrorKind::InvalidRoots));
            }
        }
    }
    if store.is_empty() {
        return Err(TlsError(TlsErrorKind::InvalidRoots));
    }
    Ok(store)
}

fn read_pem_file_bounded(path: &Path) -> Result<Vec<u8>, TlsError> {
    #[cfg(unix)]
    let file = {
        use rustix::fs::{Mode, OFlags, open};
        File::from(
            open(
                path,
                OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|_| TlsError(TlsErrorKind::InvalidRoots))?,
        )
    };
    #[cfg(not(unix))]
    let file = File::open(path).map_err(|_| TlsError(TlsErrorKind::InvalidRoots))?;
    let metadata = file
        .metadata()
        .map_err(|_| TlsError(TlsErrorKind::InvalidRoots))?;
    if !metadata.is_file() || metadata.len() > MAX_PEM_FILE_BYTES {
        return Err(TlsError(TlsErrorKind::InvalidRoots));
    }
    let mut pem = Vec::new();
    file.take(MAX_PEM_FILE_BYTES + 1)
        .read_to_end(&mut pem)
        .map_err(|_| TlsError(TlsErrorKind::InvalidRoots))?;
    if pem.len() as u64 > MAX_PEM_FILE_BYTES {
        return Err(TlsError(TlsErrorKind::InvalidRoots));
    }
    Ok(pem)
}

/// Computes RFC 5929 `tls-server-end-point` channel binding bytes for a DER-encoded X.509 certificate.
#[must_use]
pub fn certificate_channel_binding(cert_der: &[u8]) -> Option<Vec<u8>> {
    let sig_oid = parse_cert_signature_oid(cert_der)?;
    match sig_oid {
        // MD5 / SHA-1 -> SHA-256 per RFC 5929 Section 4.1
        OID_MD5_WITH_RSA | OID_SHA1_WITH_RSA | OID_ECDSA_WITH_SHA1 => {
            Some(Sha256::digest(cert_der).to_vec())
        }
        // SHA-256
        OID_SHA256_WITH_RSA | OID_ECDSA_WITH_SHA256 => Some(Sha256::digest(cert_der).to_vec()),
        // SHA-384
        OID_SHA384_WITH_RSA | OID_ECDSA_WITH_SHA384 => Some(Sha384::digest(cert_der).to_vec()),
        // SHA-512
        OID_SHA512_WITH_RSA | OID_ECDSA_WITH_SHA512 => Some(Sha512::digest(cert_der).to_vec()),
        // Ed25519 / RSA-PSS / unknown algorithms carry no fixed digest.
        _ => None,
    }
}

// DER-encoded OID value bytes (without tag 0x06 and length byte):
const OID_MD5_WITH_RSA: &[u8] = &[0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x01, 0x04];
const OID_SHA1_WITH_RSA: &[u8] = &[0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x01, 0x05];
const OID_SHA256_WITH_RSA: &[u8] = &[0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x01, 0x0B];
const OID_SHA384_WITH_RSA: &[u8] = &[0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x01, 0x0C];
const OID_SHA512_WITH_RSA: &[u8] = &[0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x01, 0x0D];
const OID_ECDSA_WITH_SHA1: &[u8] = &[0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x04, 0x01];
const OID_ECDSA_WITH_SHA256: &[u8] = &[0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x04, 0x03, 0x02];
const OID_ECDSA_WITH_SHA384: &[u8] = &[0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x04, 0x03, 0x03];
const OID_ECDSA_WITH_SHA512: &[u8] = &[0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x04, 0x03, 0x04];

fn parse_cert_signature_oid(der: &[u8]) -> Option<&[u8]> {
    let (cert_body, rest) = read_der_tlv(der, 0x30)?;
    if !rest.is_empty() {
        return None;
    }
    // Skip tbsCertificate SEQUENCE
    let (_, after_tbs) = read_der_tlv(cert_body, 0x30)?;
    // Read signatureAlgorithm SEQUENCE
    let (sig_alg_seq, _) = read_der_tlv(after_tbs, 0x30)?;
    // Read algorithm OID (tag 0x06)
    let (oid_bytes, _) = read_der_tlv(sig_alg_seq, 0x06)?;
    Some(oid_bytes)
}

fn read_der_tlv(input: &[u8], expected_tag: u8) -> Option<(&[u8], &[u8])> {
    let (&tag, rest) = input.split_first()?;
    if tag != expected_tag {
        return None;
    }
    let (&len_byte, after_len) = rest.split_first()?;
    let (len, body_start) = if len_byte & 0x80 == 0 {
        (usize::from(len_byte), after_len)
    } else {
        let num_bytes = usize::from(len_byte & 0x7F);
        if num_bytes == 0 || num_bytes > std::mem::size_of::<usize>() || after_len.len() < num_bytes
        {
            return None;
        }
        let (len_slice, remainder) = after_len.split_at(num_bytes);
        if len_slice[0] == 0 {
            return None;
        }
        let mut len = 0usize;
        for &b in len_slice {
            len = (len << 8) | usize::from(b);
        }
        if len < 128 {
            return None;
        }
        (len, remainder)
    };
    if body_start.len() < len {
        return None;
    }
    Some(body_start.split_at(len))
}

#[cfg(test)]
mod tests {
    // CA open must not block before the regular-file metadata guard.
    #[cfg(unix)]
    #[test]
    fn ca_fifo_is_rejected_without_waiting_for_a_writer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ca.pem");
        rustix::fs::mknodat(
            rustix::fs::CWD,
            &path,
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::RUSR,
            0,
        )
        .unwrap();
        let start = std::time::Instant::now();
        assert!(super::read_pem_file_bounded(&path).is_err());
        assert!(start.elapsed() < std::time::Duration::from_secs(1));
    }
    use super::*;

    #[test]
    fn validates_loopback_hosts_strictly() {
        assert!(validate_loopback_host("127.0.0.1").is_ok());
        assert!(validate_loopback_host("::1").is_ok());
        assert!(validate_loopback_host("[::1]").is_ok());
        assert!(validate_loopback_host("localhost").is_err());
        assert!(validate_loopback_host("10.0.0.1").is_err());
    }

    #[test]
    fn webpki_and_explicit_der_connectors_validate_roots() {
        assert!(TlsConnector::webpki().is_ok());
        assert_eq!(
            TlsConnector::from_der(&[]).unwrap_err().kind(),
            TlsErrorKind::InvalidRoots
        );
        assert_eq!(
            TlsConnector::from_der(&[b"not-a-cert"]).unwrap_err().kind(),
            TlsErrorKind::InvalidRoots
        );

        let cert = rcgen::generate_simple_self_signed(["db.example.com".to_owned()]).unwrap();
        let der = cert.cert.der().as_ref();
        assert!(TlsConnector::from_der(&[der]).is_ok());
    }

    #[test]
    fn pem_roots_require_every_certificate_to_be_valid() {
        let directory = tempfile::tempdir().unwrap();
        let make_pem = || {
            let key = rcgen::KeyPair::generate().unwrap();
            let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            params.self_signed(&key).unwrap().pem()
        };
        let first = make_pem();
        let second = make_pem();
        let path = directory.path().join("roots.pem");
        std::fs::write(&path, format!("{first}{second}")).unwrap();
        assert!(TlsConnector::from_pem_file(&path).is_ok());

        std::fs::write(
            &path,
            format!("{first}-----BEGIN CERTIFICATE-----\n!bad!\n-----END CERTIFICATE-----\n"),
        )
        .unwrap();
        assert_eq!(
            TlsConnector::from_pem_file(&path).unwrap_err().kind(),
            TlsErrorKind::InvalidRoots
        );
        for invalid in [
            Vec::new(),
            b"not a certificate".to_vec(),
            b"-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----\n".to_vec(),
        ] {
            std::fs::write(&path, invalid).unwrap();
            assert_eq!(
                TlsConnector::from_pem_file(&path).unwrap_err().kind(),
                TlsErrorKind::InvalidRoots
            );
        }
        let file = std::fs::File::create(&path).unwrap();
        file.set_len(MAX_PEM_FILE_BYTES + 1).unwrap();
        assert_eq!(
            TlsConnector::from_pem_file(&path).unwrap_err().kind(),
            TlsErrorKind::InvalidRoots
        );
    }

    #[test]
    fn channel_binding_handles_ecdsa_sha256_and_ed25519() {
        let p256_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let p256_cert = rcgen::CertificateParams::new(["localhost".to_owned()])
            .unwrap()
            .self_signed(&p256_key)
            .unwrap();
        let p256_der = p256_cert.der().as_ref();
        let expected_256 = Sha256::digest(p256_der).to_vec();
        assert_eq!(certificate_channel_binding(p256_der), Some(expected_256));

        let p384_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
        let p384_cert = rcgen::CertificateParams::new(["localhost".to_owned()])
            .unwrap()
            .self_signed(&p384_key)
            .unwrap();
        let p384_der = p384_cert.der().as_ref();
        let expected_384 = Sha384::digest(p384_der).to_vec();
        assert_eq!(certificate_channel_binding(p384_der), Some(expected_384));

        let ed_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let ed_cert = rcgen::CertificateParams::new(["localhost".to_owned()])
            .unwrap()
            .self_signed(&ed_key)
            .unwrap();
        assert_eq!(certificate_channel_binding(ed_cert.der().as_ref()), None);
    }
}

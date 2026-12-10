//! Async TLS transport using `rustls` over `AsyncTransport`.
//!
//! This module implements PostgreSQL's SSL negotiation protocol and provides
//! `TlsTransport` — a wrapper that encrypts an underlying `AsyncTransport`.

#[cfg(feature = "tls")]
use std::collections::HashMap;
#[cfg(feature = "tls")]
use std::io::{Read, Write};
#[cfg(feature = "tls")]
use std::sync::{Arc, Mutex, OnceLock};

#[cfg(feature = "tls")]
use rustls::pki_types::pem::PemObject;
#[cfg(feature = "tls")]
use sha2::{Digest, Sha224, Sha256, Sha384, Sha512};

use super::{AsyncTransport, BufferedTransport, TransportError};

#[cfg(feature = "tls")]
const TLS_READ_BUF_SIZE: usize = 8192;

#[cfg(feature = "tls")]
const TLS_MAX_IDLE_OUTGOING_CAP: usize = 256 * 1024;

#[cfg(feature = "tls")]
const TLS_CONFIG_CACHE_MAX_ENTRIES: usize = 64;

// ----------------------------------------------------------------------------
// TLS Configuration
// ----------------------------------------------------------------------------

/// TLS configuration for PostgreSQL connections.
#[derive(Clone)]
#[non_exhaustive]
pub struct TlsConfig {
    /// SSL mode — controls whether and how TLS is negotiated.
    pub mode: SslMode,

    /// Server name for SNI and certificate validation.
    /// Defaults to the connection hostname.
    pub server_name: String,

    /// Custom CA certificate (PEM or DER format).
    /// If None, uses the embedded Mozilla CA roots.
    pub ca_cert: Option<Vec<u8>>,

    /// Client certificate for mTLS.
    pub client_cert: Option<Vec<u8>>,

    /// Client private key for mTLS.
    pub client_key: Option<Vec<u8>>,

    /// Accept invalid/self-signed certificates.
    /// **WARNING**: Only for development! Never use in production.
    ///
    /// When enabled, certificate-chain and hostname verification are both
    /// disabled regardless of `sslmode`.
    pub accept_invalid_certs: bool,

    /// Custom `rustls::crypto::CryptoProvider`.
    /// If None, uses the compiled-in default provider (`aws-lc-rs` with
    /// `tls-aws-lc-rs`, or `rustls-pure` with `tls-pure`), falling back to
    /// the process-wide `rustls` default provider.
    #[cfg(feature = "tls")]
    pub crypto_provider: Option<Arc<rustls::crypto::CryptoProvider>>,
}

impl std::fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("TlsConfig");
        s.field("mode", &self.mode)
            .field("server_name", &self.server_name)
            .field(
                "ca_cert",
                &self
                    .ca_cert
                    .as_ref()
                    .map(|b| format!("<{} bytes>", b.len())),
            )
            .field(
                "client_cert",
                &self
                    .client_cert
                    .as_ref()
                    .map(|b| format!("<{} bytes>", b.len())),
            )
            .field(
                "client_key",
                &self.client_key.as_ref().map(|_| "<redacted>"),
            )
            .field("accept_invalid_certs", &self.accept_invalid_certs);
        #[cfg(feature = "tls")]
        s.field(
            "crypto_provider",
            &self.crypto_provider.as_ref().map(|_| "<custom>"),
        );
        s.finish()
    }
}

impl TlsConfig {
    /// Create a new `TlsConfig` with the given SSL mode and server name.
    ///
    /// All other fields are set to their defaults.
    pub fn new(mode: SslMode, server_name: impl Into<String>) -> Self {
        Self {
            mode,
            server_name: server_name.into(),
            ..Default::default()
        }
    }

    /// Set the SSL mode.
    pub fn mode(mut self, mode: SslMode) -> Self {
        self.mode = mode;
        self
    }

    /// Set the server name for SNI.
    pub fn server_name(mut self, name: impl Into<String>) -> Self {
        self.server_name = name.into();
        self
    }

    /// Set a custom CA certificate.
    pub fn ca_cert(mut self, cert: Vec<u8>) -> Self {
        self.ca_cert = Some(cert);
        self
    }

    /// Set the client certificate for mTLS.
    pub fn client_cert(mut self, cert: Vec<u8>) -> Self {
        self.client_cert = Some(cert);
        self
    }

    /// Set the client private key for mTLS.
    pub fn client_key(mut self, key: Vec<u8>) -> Self {
        self.client_key = Some(key);
        self
    }

    /// Accept invalid/self-signed certificates.
    /// **WARNING**: Only for development! Never use in production.
    pub fn accept_invalid_certs(mut self, accept: bool) -> Self {
        self.accept_invalid_certs = accept;
        self
    }

    /// Set a custom `rustls::crypto::CryptoProvider`.
    #[cfg(feature = "tls")]
    pub fn crypto_provider(mut self, provider: Arc<rustls::crypto::CryptoProvider>) -> Self {
        self.crypto_provider = Some(provider);
        self
    }
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            mode: SslMode::VerifyFull,
            server_name: String::new(),
            ca_cert: None,
            client_cert: None,
            client_key: None,
            accept_invalid_certs: false,
            #[cfg(feature = "tls")]
            crypto_provider: None,
        }
    }
}

/// SSL mode — mirrors PostgreSQL's `sslmode` connection parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum SslMode {
    /// Never use TLS. Connection is plaintext.
    Disable,

    /// Try TLS first; fall back to plaintext if the server doesn't support it.
    Prefer,

    /// Require TLS, but do not verify the server certificate.
    ///
    /// This is provided for PostgreSQL compatibility, but is not recommended
    /// for production use.
    Require,

    /// Require TLS and verify the certificate chain against the configured
    /// trust anchors, but do not verify the hostname.
    VerifyCa,

    /// Require TLS, verify CA and hostname. **Recommended for production.**
    VerifyFull,
}

impl SslMode {
    /// Parse from a PostgreSQL connection string `sslmode` value.
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Result<Self, TransportError> {
        match s.to_lowercase().as_str() {
            "disable" => Ok(SslMode::Disable),
            "prefer" => Ok(SslMode::Prefer),
            "require" => Ok(SslMode::Require),
            "verify-ca" => Ok(SslMode::VerifyCa),
            "verify-full" => Ok(SslMode::VerifyFull),
            _ => Err(TransportError::InvalidConfig(format!(
                "invalid sslmode: {}",
                s
            ))),
        }
    }
}

impl std::fmt::Display for SslMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SslMode::Disable => write!(f, "disable"),
            SslMode::Prefer => write!(f, "prefer"),
            SslMode::Require => write!(f, "require"),
            SslMode::VerifyCa => write!(f, "verify-ca"),
            SslMode::VerifyFull => write!(f, "verify-full"),
        }
    }
}

// ----------------------------------------------------------------------------
// rustls ClientConfig builder & cache
// ----------------------------------------------------------------------------

#[cfg(feature = "tls")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum TlsVerificationPolicy {
    InsecureNoVerify,
    VerifyCaOnly,
    VerifyFull,
}

#[cfg(feature = "tls")]
fn verification_policy(config: &TlsConfig) -> TlsVerificationPolicy {
    if config.accept_invalid_certs || matches!(config.mode, SslMode::Prefer | SslMode::Require) {
        TlsVerificationPolicy::InsecureNoVerify
    } else if matches!(config.mode, SslMode::VerifyCa) {
        TlsVerificationPolicy::VerifyCaOnly
    } else {
        TlsVerificationPolicy::VerifyFull
    }
}

#[cfg(feature = "tls")]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TlsConfigCacheKey {
    policy: TlsVerificationPolicy,
    ca_cert: Option<Vec<u8>>,
    client_cert: Option<Vec<u8>>,
    client_key: Option<Vec<u8>>,
}

#[cfg(feature = "tls")]
fn tls_config_cache() -> &'static Mutex<HashMap<TlsConfigCacheKey, Arc<rustls::ClientConfig>>> {
    static CACHE: OnceLock<Mutex<HashMap<TlsConfigCacheKey, Arc<rustls::ClientConfig>>>> =
        OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

#[cfg(feature = "tls")]
fn get_or_build_rustls_config(
    config: &TlsConfig,
) -> Result<Arc<rustls::ClientConfig>, TransportError> {
    // Only cache configs using the default crypto provider (avoids retaining
    // or aliasing arbitrary caller-provided CryptoProvider Arcs).
    if config.crypto_provider.is_some() {
        return build_rustls_config(config);
    }

    let key = TlsConfigCacheKey {
        policy: verification_policy(config),
        ca_cert: config.ca_cert.clone(),
        client_cert: config.client_cert.clone(),
        client_key: config.client_key.clone(),
    };

    if let Ok(cache) = tls_config_cache().lock() {
        if let Some(existing) = cache.get(&key) {
            return Ok(Arc::clone(existing));
        }
    }

    let built = build_rustls_config(config)?;

    if let Ok(mut cache) = tls_config_cache().lock() {
        if cache.len() >= TLS_CONFIG_CACHE_MAX_ENTRIES {
            cache.clear();
        }
        cache.insert(key, Arc::clone(&built));
    }

    Ok(built)
}

#[cfg(feature = "tls")]
fn build_rustls_config(config: &TlsConfig) -> Result<Arc<rustls::ClientConfig>, TransportError> {
    use rustls::client::ClientConfig as RustlsClientConfig;

    // Validate mTLS configuration: require both cert and key or neither.
    if config.client_cert.is_some() != config.client_key.is_some() {
        return Err(TransportError::InvalidConfig(
            "mTLS requires both client_cert and client_key to be configured".into(),
        ));
    }

    // 1. Select CryptoProvider
    let crypto_provider = match config.crypto_provider.clone() {
        Some(provider) => provider,
        None => default_crypto_provider()?,
    };

    // 2. Build ClientConfig with protocol versions supported by the provider
    let config_builder = build_protocol_versions(
        RustlsClientConfig::builder_with_provider(crypto_provider.clone()),
        &crypto_provider,
    )?;

    let client_config = match verification_policy(config) {
        TlsVerificationPolicy::InsecureNoVerify => config_builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerifier::new(&crypto_provider)))
            .with_no_client_auth(),
        TlsVerificationPolicy::VerifyCaOnly => {
            let root_store = build_root_store(config)?;
            let verifier = CertificateVerifier::new(
                Arc::new(root_store),
                crypto_provider.signature_verification_algorithms,
                false,
            );
            config_builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(verifier))
                .with_no_client_auth()
        }
        TlsVerificationPolicy::VerifyFull => {
            let root_store = build_root_store(config)?;
            config_builder
                .with_root_certificates(root_store)
                .with_no_client_auth()
        }
    };

    // 3. Configure mTLS (client certificate) if provided
    let mut client_config = client_config;
    if let (Some(cert_bytes), Some(key_bytes)) = (&config.client_cert, &config.client_key) {
        let certs = parse_certs(cert_bytes)?;
        let key = parse_private_key(key_bytes)?;
        let certified_key = rustls::sign::CertifiedKey::from_der(certs, key, &crypto_provider)
            .map_err(|e| TransportError::TlsHandshake(format!("invalid client cert/key: {}", e)))?;
        client_config.client_auth_cert_resolver =
            Arc::new(rustls::sign::SingleCertAndKey::from(certified_key));
    }

    // 4. ALPN: PostgreSQL does not use ALPN
    client_config.alpn_protocols.clear();

    Ok(Arc::new(client_config))
}

#[cfg(feature = "tls")]
fn build_protocol_versions(
    builder: rustls::ConfigBuilder<rustls::ClientConfig, rustls::WantsVersions>,
    provider: &rustls::crypto::CryptoProvider,
) -> Result<rustls::ConfigBuilder<rustls::ClientConfig, rustls::WantsVerifier>, TransportError> {
    #[cfg(feature = "tls-aws-lc-rs")]
    {
        let supports_tls12 = provider
            .cipher_suites
            .iter()
            .any(|cs| cs.version() == &rustls::version::TLS12);
        if supports_tls12 {
            return builder
                .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
                .map_err(|e| {
                    TransportError::TlsHandshake(format!("unsupported protocol versions: {}", e))
                });
        }
    }

    #[cfg(not(feature = "tls-aws-lc-rs"))]
    let _ = provider;

    builder
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| TransportError::TlsHandshake(format!("unsupported protocol versions: {}", e)))
}

#[cfg(feature = "tls")]
fn default_crypto_provider() -> Result<Arc<rustls::crypto::CryptoProvider>, TransportError> {
    #[cfg(feature = "tls-aws-lc-rs")]
    {
        static PROVIDER: OnceLock<Arc<rustls::crypto::CryptoProvider>> = OnceLock::new();
        Ok(Arc::clone(PROVIDER.get_or_init(|| {
            Arc::new(rustls::crypto::aws_lc_rs::default_provider())
        })))
    }

    #[cfg(all(not(feature = "tls-aws-lc-rs"), feature = "tls-pure"))]
    {
        static PROVIDER: OnceLock<Arc<rustls::crypto::CryptoProvider>> = OnceLock::new();
        Ok(Arc::clone(
            PROVIDER.get_or_init(|| Arc::new(rustls_pure::provider())),
        ))
    }

    #[cfg(all(not(feature = "tls-aws-lc-rs"), not(feature = "tls-pure")))]
    {
        rustls::crypto::CryptoProvider::get_default()
            .cloned()
            .ok_or_else(|| {
                TransportError::InvalidConfig(
                    "no TLS crypto provider configured: enable the 'tls-aws-lc-rs' or \
                     'tls-pure' feature, install a process-wide rustls default provider, \
                     or set TlsConfig::crypto_provider"
                        .into(),
                )
            })
    }
}

#[cfg(feature = "tls")]
fn build_root_store(config: &TlsConfig) -> Result<rustls::RootCertStore, TransportError> {
    let mut root_store = rustls::RootCertStore::empty();

    if let Some(ref ca_bytes) = config.ca_cert {
        let certs = parse_certs(ca_bytes)?;
        for cert in certs {
            root_store.add(cert).map_err(|e| {
                TransportError::TlsHandshake(format!("failed to add CA certificate: {}", e))
            })?;
        }
    } else {
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }

    Ok(root_store)
}

#[cfg(feature = "tls")]
fn parse_certs(
    bytes: &[u8],
) -> Result<Vec<rustls::pki_types::CertificateDer<'static>>, TransportError> {
    // Try PEM first
    let pem_result: Result<Vec<_>, _> =
        rustls::pki_types::CertificateDer::pem_slice_iter(bytes).collect();
    if let Ok(certs) = pem_result {
        if !certs.is_empty() {
            return Ok(certs);
        }
    }

    // Try DER format
    Ok(vec![rustls::pki_types::CertificateDer::from(
        bytes.to_vec(),
    )])
}

#[cfg(feature = "tls")]
fn parse_private_key(
    bytes: &[u8],
) -> Result<rustls::pki_types::PrivateKeyDer<'static>, TransportError> {
    // Try PEM first
    if let Ok(key) = rustls::pki_types::PrivateKeyDer::from_pem_slice(bytes) {
        return Ok(key);
    }

    // Try DER format (PKCS#8)
    Ok(rustls::pki_types::PrivateKeyDer::Pkcs8(
        rustls::pki_types::PrivatePkcs8KeyDer::from(bytes.to_vec()),
    ))
}

#[cfg(feature = "tls")]
fn compute_tls_server_end_point(
    cert: &rustls::pki_types::CertificateDer<'_>,
) -> Result<Option<Vec<u8>>, TransportError> {
    let (_, parsed) = x509_parser::parse_x509_certificate(cert.as_ref()).map_err(|e| {
        TransportError::TlsHandshake(format!("failed to parse peer certificate: {e}"))
    })?;

    let signature_oid = parsed.signature_algorithm.algorithm.to_id_string();
    let der = cert.as_ref();

    let digest = match signature_oid.as_str() {
        // md5WithRSAEncryption, sha1WithRSAEncryption, ecdsa-with-SHA1 -> SHA-256 (RFC 5929 §4.1)
        "1.2.840.113549.1.1.4" | "1.2.840.113549.1.1.5" | "1.2.840.10045.4.1" => {
            Sha256::digest(der).to_vec()
        }
        // sha224WithRSAEncryption, ecdsa-with-SHA224
        "1.2.840.113549.1.1.14" | "1.2.840.10045.4.3.1" => Sha224::digest(der).to_vec(),
        // sha256WithRSAEncryption, ecdsa-with-SHA256
        "1.2.840.113549.1.1.11" | "1.2.840.10045.4.3.2" => Sha256::digest(der).to_vec(),
        // sha384WithRSAEncryption, ecdsa-with-SHA384
        "1.2.840.113549.1.1.12" | "1.2.840.10045.4.3.3" => Sha384::digest(der).to_vec(),
        // sha512WithRSAEncryption, ecdsa-with-SHA512
        "1.2.840.113549.1.1.13" | "1.2.840.10045.4.3.4" => Sha512::digest(der).to_vec(),
        // Ed25519 (1.3.101.112) and Ed448 (1.3.101.113): PostgreSQL / OpenSSL
        // fall back to SHA-256 when the signature algorithm has no intrinsic digest.
        "1.3.101.112" | "1.3.101.113" => Sha256::digest(der).to_vec(),
        // RSASSA-PSS (1.2.840.113549.1.1.10): inspect hashAlgorithm parameter if present,
        // defaulting to SHA-256 (RFC 4055 default SHA-1 maps to SHA-256 per RFC 5929).
        "1.2.840.113549.1.1.10" => {
            let pss_hash = parsed
                .signature_algorithm
                .parameters
                .as_ref()
                .and_then(|p| {
                    x509_parser::signature_algorithm::RsaSsaPssParams::try_from(p)
                        .ok()
                        .map(|pss| pss.hash_algorithm_oid().to_id_string())
                });
            match pss_hash.as_deref() {
                Some("2.16.840.1.101.3.4.2.4") => Sha224::digest(der).to_vec(),
                Some("2.16.840.1.101.3.4.2.2") => Sha384::digest(der).to_vec(),
                Some("2.16.840.1.101.3.4.2.3") => Sha512::digest(der).to_vec(),
                // SHA-256, SHA-1, or omitted default -> SHA-256
                _ => Sha256::digest(der).to_vec(),
            }
        }
        _ => return Ok(None),
    };

    Ok(Some(digest))
}

// ----------------------------------------------------------------------------
// Certificate verifiers
// ----------------------------------------------------------------------------

#[cfg(feature = "tls")]
#[derive(Debug)]
struct CertificateVerifier {
    roots: Arc<rustls::RootCertStore>,
    supported_algs: rustls::crypto::WebPkiSupportedAlgorithms,
    verify_hostname: bool,
}

#[cfg(feature = "tls")]
impl CertificateVerifier {
    fn new(
        roots: Arc<rustls::RootCertStore>,
        supported_algs: rustls::crypto::WebPkiSupportedAlgorithms,
        verify_hostname: bool,
    ) -> Self {
        Self {
            roots,
            supported_algs,
            verify_hostname,
        }
    }
}

#[cfg(feature = "tls")]
impl rustls::client::danger::ServerCertVerifier for CertificateVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &rustls::pki_types::CertificateDer<'_>,
        intermediates: &[rustls::pki_types::CertificateDer<'_>],
        server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        let cert = rustls::server::ParsedCertificate::try_from(end_entity)?;
        rustls::client::verify_server_cert_signed_by_trust_anchor(
            &cert,
            &self.roots,
            intermediates,
            now,
            self.supported_algs.all,
        )?;
        if self.verify_hostname {
            rustls::client::verify_server_name(&cert, server_name)?;
        }
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.supported_algs)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.supported_algs)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.supported_algs.supported_schemes()
    }
}

#[cfg(feature = "tls")]
#[derive(Debug)]
struct NoVerifier {
    supported_schemes: Vec<rustls::SignatureScheme>,
}

#[cfg(feature = "tls")]
impl NoVerifier {
    fn new(provider: &rustls::crypto::CryptoProvider) -> Self {
        Self {
            supported_schemes: provider
                .signature_verification_algorithms
                .supported_schemes(),
        }
    }
}

#[cfg(feature = "tls")]
impl rustls::client::danger::ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.supported_schemes.clone()
    }
}

// ----------------------------------------------------------------------------
// Async TLS transport
// ----------------------------------------------------------------------------

#[cfg(feature = "tls")]
fn map_tls_runtime_io_error(err: std::io::Error) -> TransportError {
    TransportError::from_io_error(err)
}

#[cfg(feature = "tls")]
fn map_tls_runtime_error(err: rustls::Error) -> TransportError {
    TransportError::Io(format!("TLS protocol error: {}", err))
}

#[cfg(feature = "tls")]
pub struct TlsTransport<T: AsyncTransport> {
    tls_conn: rustls::ClientConnection,
    inner: T,
    tls_server_end_point: Option<Vec<u8>>,
    // Reusable ciphertext read buffer — avoids 8 KiB stack arrays across `.await`
    // and preserves any tail ciphertext across multiple `read_tls()` calls.
    cipher_buf: Vec<u8>,
    cipher_pos: usize,
    cipher_len: usize,
    // Reusable outgoing ciphertext buffer for `write_tls()`.
    outgoing_buf: Vec<u8>,
}

#[cfg(feature = "tls")]
impl<T: AsyncTransport> TlsTransport<T> {
    /// Perform an async TLS handshake over the given transport.
    pub async fn handshake(
        inner: T,
        config: Arc<rustls::ClientConfig>,
        server_name: &str,
    ) -> Result<Self, TransportError> {
        let server_name = rustls::pki_types::ServerName::try_from(server_name.to_string())
            .map_err(|e| {
                TransportError::TlsHandshake(format!(
                    "invalid server name '{}': {}",
                    server_name, e
                ))
            })?;

        let mut tls_conn = rustls::ClientConnection::new(config, server_name).map_err(|e| {
            TransportError::TlsHandshake(format!("TLS connection creation failed: {}", e))
        })?;

        let mut inner = inner;
        let mut cipher_buf = vec![0u8; TLS_READ_BUF_SIZE];
        let mut cipher_pos = 0usize;
        let mut cipher_len = 0usize;
        let mut outgoing_buf = Vec::with_capacity(TLS_READ_BUF_SIZE);

        let mut iterations = 0;
        const MAX_HANDSHAKE_ITERATIONS: u32 = 256;

        loop {
            iterations += 1;
            if iterations > MAX_HANDSHAKE_ITERATIONS {
                return Err(TransportError::TlsHandshake(
                    "TLS handshake did not complete within iteration limit".into(),
                ));
            }

            // 1. Drain ALL pending outgoing TLS handshake records.
            let mut wrote_any = false;
            while tls_conn.wants_write() {
                outgoing_buf.clear();
                let n = tls_conn
                    .write_tls(&mut outgoing_buf)
                    .map_err(|e| TransportError::TlsHandshake(format!("write_tls: {}", e)))?;
                if n == 0 {
                    break;
                }
                inner.write_all(&outgoing_buf).await?;
                wrote_any = true;
            }
            if wrote_any {
                inner.flush().await?;
            }

            // 2. Check if handshake is complete (only after flushing all outgoing flights!).
            if !tls_conn.is_handshaking() {
                break;
            }

            // 3. Refill ciphertext buffer if all previously read bytes were consumed.
            if cipher_pos >= cipher_len {
                let n = inner.read(&mut cipher_buf).await?;
                if n == 0 {
                    return Err(TransportError::UnexpectedEof);
                }
                cipher_pos = 0;
                cipher_len = n;
            }

            // 4. Feed ciphertext to rustls in a loop (`read_tls` consumes at most ~4 KiB per call).
            while cipher_pos < cipher_len && tls_conn.is_handshaking() {
                let mut slice = &cipher_buf[cipher_pos..cipher_len];
                let bytes_read = tls_conn
                    .read_tls(&mut slice)
                    .map_err(|e| TransportError::TlsHandshake(format!("read_tls: {}", e)))?;

                if bytes_read == 0 {
                    // Flush any generated alerts/responses before erroring.
                    while tls_conn.wants_write() {
                        outgoing_buf.clear();
                        let n = tls_conn.write_tls(&mut outgoing_buf).unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        let _ = inner.write_all(&outgoing_buf).await;
                    }
                    return Err(TransportError::TlsHandshake(
                        "TLS handshake stalled: no data consumed".into(),
                    ));
                }

                cipher_pos += bytes_read;

                tls_conn.process_new_packets().map_err(|e| {
                    TransportError::TlsHandshake(format!("process_new_packets: {}", e))
                })?;
            }
        }

        if tls_conn.is_handshaking() {
            return Err(TransportError::TlsHandshake(
                "TLS handshake incomplete after loop exit".into(),
            ));
        }

        let tls_server_end_point = tls_conn
            .peer_certificates()
            .and_then(|certs| certs.first())
            .map(compute_tls_server_end_point)
            .transpose()?
            .flatten();

        Ok(TlsTransport {
            tls_conn,
            inner,
            tls_server_end_point,
            cipher_buf,
            cipher_pos,
            cipher_len,
            outgoing_buf,
        })
    }

    /// Get the negotiated TLS protocol version (e.g., TLS 1.3).
    pub fn protocol_version(&self) -> Option<rustls::ProtocolVersion> {
        self.tls_conn.protocol_version()
    }

    /// Get the negotiated cipher suite.
    pub fn negotiated_cipher_suite(&self) -> Option<rustls::SupportedCipherSuite> {
        self.tls_conn.negotiated_cipher_suite()
    }

    /// Get the server's peer certificate (if any).
    pub fn peer_certificate(&self) -> Option<rustls::pki_types::CertificateDer<'static>> {
        self.tls_conn
            .peer_certificates()
            .and_then(|certs| certs.first())
            .cloned()
    }

    /// Drain ALL queued TLS ciphertext records from rustls to the underlying transport.
    async fn flush_tls_outgoing(&mut self) -> Result<(), TransportError> {
        while self.tls_conn.wants_write() {
            self.outgoing_buf.clear();
            let n = self
                .tls_conn
                .write_tls(&mut self.outgoing_buf)
                .map_err(map_tls_runtime_io_error)?;
            if n == 0 {
                break;
            }
            self.inner.write_all(&self.outgoing_buf).await?;
        }
        if self.outgoing_buf.capacity() > TLS_MAX_IDLE_OUTGOING_CAP {
            self.outgoing_buf.clear();
            self.outgoing_buf.shrink_to(TLS_READ_BUF_SIZE);
        }
        Ok(())
    }
}

#[cfg(feature = "tls")]
impl<T: AsyncTransport> AsyncTransport for TlsTransport<T> {
    fn is_secure(&self) -> bool {
        true
    }

    fn tls_server_end_point(&self) -> Option<Vec<u8>> {
        self.tls_server_end_point.clone()
    }

    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, TransportError> {
        if buf.is_empty() {
            return Ok(0);
        }

        loop {
            match self.tls_conn.reader().read(buf) {
                Ok(n) => return Ok(n),
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(ref e) if e.kind() == std::io::ErrorKind::ConnectionAborted => {
                    return Ok(0);
                }
                Err(e) => {
                    return Err(map_tls_runtime_io_error(e));
                }
            }

            // If we have no unconsumed ciphertext from the previous socket read,
            // read more ciphertext from the underlying transport.
            if self.cipher_pos >= self.cipher_len {
                if self.cipher_buf.len() < TLS_READ_BUF_SIZE {
                    self.cipher_buf.resize(TLS_READ_BUF_SIZE, 0);
                }
                let n = self.inner.read(&mut self.cipher_buf).await?;
                if n == 0 {
                    return Err(TransportError::UnexpectedEof);
                }
                self.cipher_pos = 0;
                self.cipher_len = n;
            }

            // Feed ciphertext to rustls in a loop because `read_tls` consumes at
            // most ~4 KiB per call. Stop feeding early as soon as decrypted
            // plaintext is ready to read, keeping any leftover ciphertext in
            // `self.cipher_buf[self.cipher_pos..self.cipher_len]`.
            while self.cipher_pos < self.cipher_len {
                let mut slice = &self.cipher_buf[self.cipher_pos..self.cipher_len];
                let consumed = self
                    .tls_conn
                    .read_tls(&mut slice)
                    .map_err(map_tls_runtime_io_error)?;
                self.cipher_pos += consumed;

                let io_state = self
                    .tls_conn
                    .process_new_packets()
                    .map_err(map_tls_runtime_error)?;

                // Transmit any TLS 1.3 KeyUpdate responses or alerts generated
                // while processing incoming records.
                if self.tls_conn.wants_write() {
                    self.flush_tls_outgoing().await?;
                    self.inner.flush().await?;
                }

                if io_state.plaintext_bytes_to_read() > 0 || io_state.peer_has_closed() {
                    break;
                }

                if consumed == 0 {
                    return Err(TransportError::Io(
                        "TLS read stalled: deframer made no progress".into(),
                    ));
                }
            }
        }
    }

    async fn write(&mut self, buf: &[u8]) -> Result<usize, TransportError> {
        if buf.is_empty() {
            return Ok(0);
        }

        loop {
            let n = self
                .tls_conn
                .writer()
                .write(buf)
                .map_err(map_tls_runtime_io_error)?;
            if n == 0 {
                // rustls outgoing buffer (~64 KiB) is full; drain it and retry.
                self.flush_tls_outgoing().await?;
                continue;
            }
            self.flush_tls_outgoing().await?;
            return Ok(n);
        }
    }

    async fn write_all(&mut self, buf: &[u8]) -> Result<(), TransportError> {
        let mut written = 0;
        while written < buf.len() {
            let n = self
                .tls_conn
                .writer()
                .write(&buf[written..])
                .map_err(map_tls_runtime_io_error)?;
            if n == 0 {
                // rustls outgoing buffer (~64 KiB) is full; drain to socket before
                // encrypting more plaintext so we never spin forever.
                self.flush_tls_outgoing().await?;
                continue;
            }
            written += n;
        }
        // Flush large writes immediately; small writes batch inside rustls until `flush()`.
        if buf.len() >= 16 * 1024 {
            self.flush_tls_outgoing().await?;
        }
        Ok(())
    }

    async fn read_exact(&mut self, buf: &mut [u8]) -> Result<(), TransportError> {
        let mut filled = 0;
        while filled < buf.len() {
            let n = self.read(&mut buf[filled..]).await?;
            if n == 0 {
                return Err(TransportError::UnexpectedEof);
            }
            filled += n;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), TransportError> {
        self.tls_conn
            .writer()
            .flush()
            .map_err(map_tls_runtime_io_error)?;
        self.flush_tls_outgoing().await?;
        self.inner.flush().await
    }

    async fn shutdown(&mut self) -> Result<(), TransportError> {
        self.tls_conn.send_close_notify();
        self.flush_tls_outgoing().await?;
        self.inner.shutdown().await
    }
}

// ----------------------------------------------------------------------------
// PostgreSQL SSL negotiation
// ----------------------------------------------------------------------------

/// Result of PostgreSQL SSL negotiation.
pub enum PgTransport<T: AsyncTransport> {
    /// Plaintext connection (no TLS).
    Plain(BufferedTransport<T>),
    /// TLS-encrypted connection (`rustls` handles record buffering directly).
    #[cfg(feature = "tls")]
    Tls(Box<TlsTransport<T>>),
}

impl<T: AsyncTransport> AsyncTransport for PgTransport<T> {
    fn is_secure(&self) -> bool {
        #[cfg(feature = "tls")]
        {
            self.is_tls()
        }
        #[cfg(not(feature = "tls"))]
        {
            false
        }
    }

    fn tls_server_end_point(&self) -> Option<Vec<u8>> {
        match self {
            Self::Plain(t) => t.tls_server_end_point(),
            #[cfg(feature = "tls")]
            Self::Tls(t) => t.tls_server_end_point(),
        }
    }

    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, TransportError> {
        match self {
            Self::Plain(t) => t.read(buf).await,
            #[cfg(feature = "tls")]
            Self::Tls(t) => t.read(buf).await,
        }
    }

    async fn write(&mut self, buf: &[u8]) -> Result<usize, TransportError> {
        match self {
            Self::Plain(t) => t.write(buf).await,
            #[cfg(feature = "tls")]
            Self::Tls(t) => t.write(buf).await,
        }
    }

    async fn write_all(&mut self, buf: &[u8]) -> Result<(), TransportError> {
        match self {
            Self::Plain(t) => t.write_all(buf).await,
            #[cfg(feature = "tls")]
            Self::Tls(t) => t.write_all(buf).await,
        }
    }

    async fn read_exact(&mut self, buf: &mut [u8]) -> Result<(), TransportError> {
        match self {
            Self::Plain(t) => t.read_exact(buf).await,
            #[cfg(feature = "tls")]
            Self::Tls(t) => t.read_exact(buf).await,
        }
    }

    async fn flush(&mut self) -> Result<(), TransportError> {
        match self {
            Self::Plain(t) => t.flush().await,
            #[cfg(feature = "tls")]
            Self::Tls(t) => t.flush().await,
        }
    }

    async fn shutdown(&mut self) -> Result<(), TransportError> {
        match self {
            Self::Plain(t) => t.shutdown().await,
            #[cfg(feature = "tls")]
            Self::Tls(t) => t.shutdown().await,
        }
    }
}

impl<T: AsyncTransport> PgTransport<T> {
    /// Returns true if this transport is using TLS.
    #[cfg(feature = "tls")]
    pub fn is_tls(&self) -> bool {
        matches!(self, Self::Tls(_))
    }

    /// Returns true if this transport is using TLS.
    #[cfg(not(feature = "tls"))]
    pub fn is_tls(&self) -> bool {
        false
    }

    /// Get TLS info if the connection is encrypted.
    #[cfg(feature = "tls")]
    pub fn tls_info(&self) -> Option<TlsInfo> {
        match self {
            Self::Tls(t) => Some(TlsInfo {
                protocol_version: t.protocol_version().map(|v| format!("{:?}", v)),
                cipher_suite: t.negotiated_cipher_suite().map(|v| format!("{:?}", v)),
                peer_certificate: t.peer_certificate().map(|c| c.to_vec()),
            }),
            Self::Plain(_) => None,
        }
    }

    /// Get TLS info if the connection is encrypted.
    #[cfg(not(feature = "tls"))]
    pub fn tls_info(&self) -> Option<TlsInfo> {
        None
    }
}

/// Information about the TLS connection (if any).
#[derive(Debug)]
#[non_exhaustive]
pub struct TlsInfo {
    pub protocol_version: Option<String>,
    pub cipher_suite: Option<String>,
    pub peer_certificate: Option<Vec<u8>>,
}

/// Verify that `SystemTime::now()` works on this platform.
#[cfg(any(feature = "tls", test))]
fn check_time_available() -> Result<(), TransportError> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| {
            TransportError::TlsHandshake(format!(
                "SystemTime::now() is not available on this platform. \
                 TLS certificate validation requires the current time. \
                 Error: {}",
                e
            ))
        })?;
    Ok(())
}

/// Negotiate TLS with a PostgreSQL server.
///
/// This implements the PostgreSQL SSL negotiation protocol:
/// 1. If `SslMode::Disable`, return plaintext immediately without sending SSLRequest
/// 2. Send SSLRequest message
/// 3. Read server response (single byte: 'S' or 'N')
/// 4. If 'S', perform TLS handshake
/// 5. If 'N', handle based on SslMode
#[cfg(feature = "tls")]
pub async fn negotiate_tls<T: AsyncTransport>(
    tcp: T,
    config: &TlsConfig,
) -> Result<PgTransport<T>, TransportError> {
    if config.mode == SslMode::Disable {
        return Ok(PgTransport::Plain(BufferedTransport::new(tcp)));
    }

    const MAX_SSL_NEGOTIATION_ERROR_LEN: usize = 8 * 1024;
    // Early check: TLS needs current time for certificate validation
    check_time_available()?;

    let mut tcp = tcp;

    // Send SSLRequest message: length=8, code=80877103
    let ssl_request: [u8; 8] = [
        0x00, 0x00, 0x00, 0x08, // length = 8
        0x04, 0xD2, 0x16, 0x2F, // code = 80877103
    ];
    tcp.write_all(&ssl_request).await?;
    tcp.flush().await?;

    // Read server response (single byte)
    let mut response = [0u8; 1];
    tcp.read_exact(&mut response).await?;

    match response[0] {
        b'S' => {
            let tls_config = get_or_build_rustls_config(config)?;
            let tls = TlsTransport::handshake(tcp, tls_config, &config.server_name).await?;
            Ok(PgTransport::Tls(Box::new(tls)))
        }
        b'N' => match config.mode {
            SslMode::Disable => Ok(PgTransport::Plain(BufferedTransport::new(tcp))),
            SslMode::Prefer => {
                #[cfg(feature = "tracing")]
                tracing::warn!(
                    server_name = %config.server_name,
                    "Server does not support TLS; falling back to plaintext"
                );
                Ok(PgTransport::Plain(BufferedTransport::new(tcp)))
            }
            SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull => {
                Err(TransportError::TlsNotSupported)
            }
        },
        b'E' => {
            let mut len_buf = [0u8; 4];
            tcp.read_exact(&mut len_buf).await?;
            let len = i32::from_be_bytes(len_buf);
            if len < 4 {
                return Err(TransportError::TlsHandshake(
                    "server sent malformed error response during SSL negotiation".into(),
                ));
            }
            let len = len as usize;
            if len > MAX_SSL_NEGOTIATION_ERROR_LEN {
                return Err(TransportError::TlsHandshake(format!(
                    "server sent oversized SSL negotiation error response: {} bytes",
                    len
                )));
            }
            let mut error_buf = vec![0u8; len - 4];
            tcp.read_exact(&mut error_buf).await?;
            Err(TransportError::TlsHandshake(format!(
                "server rejected SSL request: {:?}",
                String::from_utf8_lossy(&error_buf)
            )))
        }
        other => Err(TransportError::TlsHandshake(format!(
            "unexpected response byte during SSL negotiation: 0x{:02x} ('{}')",
            other,
            char::from_u32(other as u32).unwrap_or('?')
        ))),
    }
}

/// Non-TLS negotiation (when tls feature is disabled).
#[cfg(not(feature = "tls"))]
pub async fn negotiate_tls<T: AsyncTransport>(
    tcp: T,
    config: &TlsConfig,
) -> Result<PgTransport<T>, TransportError> {
    match config.mode {
        SslMode::Disable => Ok(PgTransport::Plain(BufferedTransport::new(tcp))),
        _ => Err(TransportError::TlsHandshake(
            "TLS support is not compiled in. Enable the 'tls' feature flag.".into(),
        )),
    }
}

// ----------------------------------------------------------------------------
// Tests
// ----------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    #[allow(unused_imports)]
    use crate::transport::MockTransport;

    #[test]
    fn test_ssl_mode_from_str() {
        assert_eq!(SslMode::from_str("disable").unwrap(), SslMode::Disable);
        assert_eq!(SslMode::from_str("prefer").unwrap(), SslMode::Prefer);
        assert_eq!(SslMode::from_str("require").unwrap(), SslMode::Require);
        assert_eq!(SslMode::from_str("verify-ca").unwrap(), SslMode::VerifyCa);
        assert_eq!(
            SslMode::from_str("verify-full").unwrap(),
            SslMode::VerifyFull
        );
        assert!(matches!(
            SslMode::from_str("invalid"),
            Err(TransportError::InvalidConfig(_))
        ));
    }

    #[test]
    fn test_ssl_mode_display() {
        assert_eq!(SslMode::Disable.to_string(), "disable");
        assert_eq!(SslMode::Prefer.to_string(), "prefer");
        assert_eq!(SslMode::Require.to_string(), "require");
        assert_eq!(SslMode::VerifyCa.to_string(), "verify-ca");
        assert_eq!(SslMode::VerifyFull.to_string(), "verify-full");
    }

    #[test]
    fn test_tls_config_debug_redacts_client_key() {
        let cfg = TlsConfig::new(SslMode::VerifyFull, "db.example.com")
            .client_key(b"SUPER-SECRET-PRIVATE-KEY".to_vec());
        let dbg = format!("{:?}", cfg);
        assert!(!dbg.contains("SUPER-SECRET"));
        assert!(dbg.contains("<redacted>"));
    }

    #[cfg(feature = "tls")]
    #[test]
    fn test_verification_policy_matrix() {
        let base = TlsConfig::new(SslMode::VerifyFull, "localhost");

        assert_eq!(
            verification_policy(&TlsConfig::new(SslMode::Prefer, "localhost")),
            TlsVerificationPolicy::InsecureNoVerify
        );
        assert_eq!(
            verification_policy(&TlsConfig::new(SslMode::Require, "localhost")),
            TlsVerificationPolicy::InsecureNoVerify
        );
        assert_eq!(
            verification_policy(&TlsConfig::new(SslMode::VerifyCa, "localhost")),
            TlsVerificationPolicy::VerifyCaOnly
        );
        assert_eq!(
            verification_policy(&TlsConfig::new(SslMode::VerifyFull, "localhost")),
            TlsVerificationPolicy::VerifyFull
        );
        assert_eq!(
            verification_policy(&base.accept_invalid_certs(true)),
            TlsVerificationPolicy::InsecureNoVerify
        );
    }

    #[cfg(feature = "tls")]
    #[test]
    fn test_half_configured_mtls_returns_invalid_config() {
        let cert_only = TlsConfig::default().client_cert(vec![1, 2, 3]);
        assert!(matches!(
            build_rustls_config(&cert_only),
            Err(TransportError::InvalidConfig(_))
        ));

        let key_only = TlsConfig::default().client_key(vec![1, 2, 3]);
        assert!(matches!(
            build_rustls_config(&key_only),
            Err(TransportError::InvalidConfig(_))
        ));
    }

    #[cfg(any(feature = "tls-aws-lc-rs", feature = "tls-pure"))]
    #[test]
    fn test_default_provider_prefers_post_quantum_kx() {
        let provider = default_crypto_provider().expect("default provider should be available");
        assert_eq!(
            provider.kx_groups.first().map(|group| group.name()),
            Some(rustls::NamedGroup::X25519MLKEM768)
        );
        assert!(build_rustls_config(&TlsConfig::default()).is_ok());
    }

    #[cfg(any(feature = "tls-aws-lc-rs", feature = "tls-pure"))]
    #[test]
    fn test_rustls_config_is_cached() {
        let cfg = TlsConfig::new(SslMode::VerifyFull, "db.example.com");
        let a = get_or_build_rustls_config(&cfg).unwrap();
        let b = get_or_build_rustls_config(&cfg).unwrap();
        assert!(Arc::ptr_eq(&a, &b));
    }

    #[cfg(feature = "tls-pure")]
    #[test]
    fn test_tls_pure_provider_builds_tls13_config() {
        let provider = Arc::new(rustls_pure::provider());
        assert_eq!(
            provider.kx_groups.first().map(|group| group.name()),
            Some(rustls::NamedGroup::X25519MLKEM768)
        );
        let config = TlsConfig::default().crypto_provider(provider);
        assert!(build_rustls_config(&config).is_ok());
    }

    #[cfg(all(
        feature = "tls",
        not(feature = "tls-aws-lc-rs"),
        not(feature = "tls-pure")
    ))]
    #[test]
    fn test_missing_crypto_provider_returns_invalid_config() {
        let err = default_crypto_provider().unwrap_err();
        assert!(matches!(err, TransportError::InvalidConfig(_)));
    }

    #[test]
    fn test_check_time_available() {
        assert!(check_time_available().is_ok());
    }

    #[test]
    #[cfg(feature = "tls")]
    fn test_parse_certs_der() {
        let der = vec![0x30, 0x03, 0x01, 0x01, 0xFF];
        let certs = parse_certs(&der).unwrap();
        assert_eq!(certs.len(), 1);
    }

    #[test]
    #[cfg(feature = "tls")]
    fn test_parse_private_key_der() {
        let der = vec![0x30, 0x03, 0x01, 0x01, 0xFF];
        let key = parse_private_key(&der).unwrap();
        assert!(matches!(key, rustls::pki_types::PrivateKeyDer::Pkcs8(_)));
    }

    #[tokio::test]
    #[cfg(feature = "tls")]
    async fn test_negotiate_tls_server_supports_ssl() {
        let mock = MockTransport::new(vec![b'S']);
        let config = TlsConfig {
            mode: SslMode::Require,
            server_name: "localhost".into(),
            accept_invalid_certs: true,
            ..Default::default()
        };

        let result = negotiate_tls(mock, &config).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_negotiate_tls_server_rejects_ssl() {
        let mock = MockTransport::new(vec![b'N']);
        let config = TlsConfig {
            mode: SslMode::Disable,
            server_name: "localhost".into(),
            ..Default::default()
        };

        let result = negotiate_tls(mock, &config).await;
        assert!(result.is_ok());
        assert!(!result.unwrap().is_tls());
    }

    #[tokio::test]
    #[cfg(feature = "tls")]
    async fn test_negotiate_tls_disable_never_sends_ssl_request() {
        // Even if the peer would answer 'S', Disable must not negotiate TLS.
        let mock = MockTransport::new(vec![b'S']);
        let config = TlsConfig::new(SslMode::Disable, "localhost");

        let pg = negotiate_tls(mock, &config).await.unwrap();
        assert!(!pg.is_tls());
        if let PgTransport::Plain(buf) = pg {
            assert!(buf.inner().written().is_empty());
        } else {
            panic!("expected Plain transport");
        }
    }

    #[tokio::test]
    #[cfg(feature = "tls")]
    async fn test_negotiate_tls_server_rejects_ssl_require_mode() {
        let mock = MockTransport::new(vec![b'N']);
        let config = TlsConfig {
            mode: SslMode::Require,
            server_name: "localhost".into(),
            ..Default::default()
        };

        let result = negotiate_tls(mock, &config).await;
        assert!(matches!(result, Err(TransportError::TlsNotSupported)));
    }

    #[tokio::test]
    #[cfg(feature = "tls")]
    async fn test_negotiate_tls_server_sends_error() {
        let mut response = vec![b'E'];
        response.extend_from_slice(&i32::to_be_bytes(8));
        response.extend_from_slice(b"M\0test");

        let mock = MockTransport::new(response);
        let config = TlsConfig {
            mode: SslMode::Require,
            server_name: "localhost".into(),
            ..Default::default()
        };

        let result = negotiate_tls(mock, &config).await;
        assert!(matches!(result, Err(TransportError::TlsHandshake(_))));
    }

    #[tokio::test]
    #[cfg(feature = "tls")]
    async fn test_negotiate_tls_unexpected_byte() {
        let mock = MockTransport::new(vec![b'X']);
        let config = TlsConfig {
            mode: SslMode::Require,
            server_name: "localhost".into(),
            ..Default::default()
        };

        let result = negotiate_tls(mock, &config).await;
        assert!(matches!(result, Err(TransportError::TlsHandshake(_))));
    }

    #[test]
    fn test_pg_transport_is_tls_without_feature() {
        let mock = MockTransport::new(vec![]);
        let buf = BufferedTransport::new(mock);
        let pg = PgTransport::Plain(buf);
        assert!(!pg.is_tls());
        assert!(pg.tls_info().is_none());
    }
}

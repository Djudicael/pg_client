//! PostgreSQL out-of-band query cancellation.
//!
//! PostgreSQL allows cancelling a running query from a **separate connection**.
//! During connection setup, the server sends `BackendKeyData` containing a
//! process ID and secret key. To cancel a query, a new TCP connection is
//! opened and a `CancelRequest` message is sent with these credentials.
//!
//! # Example
//! ```ignore
//! let cancel_token = conn.cancel_token();
//!
//! // In another task/thread:
//! cancel_token.cancel().await?;
//! ```

use std::fmt;
#[cfg(feature = "tls")]
use std::sync::Arc;
use std::time::Duration;

use crate::protocol::FrontendMessage;

use crate::auth::Codec;
use crate::config::{zeroize_bytes, Config};
use crate::error::{Error, PgError, Result};
use crate::transport::{AsyncTransport, SslMode};

#[cfg(feature = "tracing")]
use crate::tracing_ext::TARGET_CANCEL;

// ---------------------------------------------------------------------------
// CancelToken
// ---------------------------------------------------------------------------

/// A token that can be used to cancel a running query on a connection.
///
/// The token contains the host, port, process ID, secret key, and TLS
/// configuration needed to send an out-of-band cancellation request. It can be
/// cloned and sent to another task or thread.
///
/// Sensitive fields (`secret_key`, `client_key`) are redacted from `Debug` output.
#[derive(Clone)]
#[non_exhaustive]
pub struct CancelToken {
    /// Hostname or IP address of the PostgreSQL server.
    pub(crate) host: String,
    /// Port number of the PostgreSQL server.
    pub(crate) port: u16,
    /// Backend process ID from `BackendKeyData`.
    pub(crate) process_id: i32,
    /// Secret key from `BackendKeyData`.
    pub(crate) secret_key: i32,
    /// SSL mode for the cancellation connection.
    pub(crate) ssl_mode: SslMode,
    /// Whether to accept invalid TLS certificates.
    pub(crate) accept_invalid_certs: bool,
    /// Optional custom root CA certificate(s) in PEM or DER format.
    pub(crate) ca_cert: Option<Vec<u8>>,
    /// Optional client certificate chain in PEM or DER format (for mTLS).
    pub(crate) client_cert: Option<Vec<u8>>,
    /// Optional client private key in PEM or DER format (for mTLS).
    pub(crate) client_key: Option<Vec<u8>>,
    /// Optional custom rustls crypto provider.
    #[cfg(feature = "tls")]
    pub(crate) crypto_provider: Option<Arc<rustls::crypto::CryptoProvider>>,
}

impl fmt::Debug for CancelToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("CancelToken");
        s.field("host", &self.host)
            .field("port", &self.port)
            .field("process_id", &self.process_id)
            .field("secret_key", &"[REDACTED]")
            .field("ssl_mode", &self.ssl_mode)
            .field("accept_invalid_certs", &self.accept_invalid_certs)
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
                &self.client_key.as_ref().map(|_| "[REDACTED]"),
            );
        #[cfg(feature = "tls")]
        s.field(
            "crypto_provider",
            &self.crypto_provider.as_ref().map(|_| "<custom>"),
        );
        s.finish()
    }
}

impl Drop for CancelToken {
    fn drop(&mut self) {
        if let Some(ref mut key) = self.client_key {
            zeroize_bytes(key.as_mut_slice());
        }
    }
}

impl CancelToken {
    #[cfg(feature = "tls")]
    fn build_tls_config(&self) -> crate::transport::TlsConfig {
        let mut tls_config = crate::transport::TlsConfig::new(self.ssl_mode, &self.host)
            .accept_invalid_certs(self.accept_invalid_certs);
        if let Some(ref ca) = self.ca_cert {
            tls_config = tls_config.ca_cert(ca.clone());
        }
        if let Some(ref cert) = self.client_cert {
            tls_config = tls_config.client_cert(cert.clone());
        }
        if let Some(ref key) = self.client_key {
            tls_config = tls_config.client_key(key.clone());
        }
        if let Some(ref provider) = self.crypto_provider {
            tls_config = tls_config.crypto_provider(Arc::clone(provider));
        }
        tls_config
    }

    /// Send a cancellation request to the server.
    ///
    /// This opens a **new** TCP connection to the server, sends a
    /// `CancelRequest` message, and closes the connection. The server
    /// will then attempt to cancel the running query on the original
    /// connection.
    #[must_use = "cancel errors should be checked"]
    pub async fn cancel(&self) -> Result<()> {
        self.cancel_with_timeout(None).await
    }

    /// Send a cancellation request with an optional connection timeout.
    #[must_use = "cancel errors should be checked"]
    pub async fn cancel_with_timeout(&self, timeout: Option<Duration>) -> Result<()> {
        #[cfg(feature = "tracing")]
        tracing::debug!(target: TARGET_CANCEL, process_id = self.process_id, "Sending cancel request");

        // Build a temporary config for the cancellation connection
        let mut config = Config::new()
            .host(&self.host)
            .port(self.port)
            .user("cancel"); // User doesn't matter for CancelRequest

        config = config.ssl_mode(self.ssl_mode);
        if self.accept_invalid_certs {
            config = config.accept_invalid_certs(true);
        }

        // Open a new TCP connection (raw transport, no TLS yet)
        let raw_transport = build_cancel_transport(&config, timeout).await?;

        // Apply TLS if the server requires it.
        // Cancellation connections must follow the same CA/mTLS/hostname
        // verification semantics as ordinary connections.
        #[cfg(feature = "tls")]
        let mut transport = if self.ssl_mode != SslMode::Disable {
            let tls_config = self.build_tls_config();
            crate::transport::negotiate_tls(raw_transport, &tls_config)
                .await
                .map_err(PgError::Transport)?
        } else {
            crate::transport::PgTransport::Plain(crate::transport::BufferedTransport::new(
                raw_transport,
            ))
        };
        #[cfg(not(feature = "tls"))]
        let mut transport = crate::transport::PgTransport::Plain(
            crate::transport::BufferedTransport::new(raw_transport),
        );

        let mut codec = Codec::new();

        // Send CancelRequest message
        codec
            .send(
                &mut transport,
                &FrontendMessage::CancelRequest {
                    process_id: self.process_id,
                    secret_key: self.secret_key,
                },
            )
            .await
            .map_err(Error::from)?;

        // Close the connection — the server processes the cancel and
        // closes its end. We don't need to read any response.
        let _ = transport.shutdown().await;

        #[cfg(feature = "tracing")]
        tracing::info!(target: TARGET_CANCEL, process_id = self.process_id, "Cancel request sent");

        Ok(())
    }

    /// Returns the process ID of the backend this token can cancel.
    pub fn process_id(&self) -> i32 {
        self.process_id
    }

    /// Returns the secret key of the backend this token can cancel.
    pub fn secret_key(&self) -> i32 {
        self.secret_key
    }
}

// ---------------------------------------------------------------------------
// Platform-specific transport construction for cancellation
// ---------------------------------------------------------------------------

#[cfg(target_os = "wasi")]
async fn build_cancel_transport(
    config: &Config,
    timeout: Option<Duration>,
) -> Result<crate::transport::ClientTransport> {
    use crate::transport::{connect_with_timeout, ClientTransport};

    let tcp = connect_with_timeout(config.get_host(), config.get_port(), timeout)
        .await
        .map_err(PgError::Transport)?;

    Ok(ClientTransport::Wasi(tcp))
}

#[cfg(all(not(target_os = "wasi"), feature = "tokio-transport"))]
async fn build_cancel_transport(
    config: &Config,
    timeout: Option<Duration>,
) -> Result<crate::transport::ClientTransport> {
    use crate::transport::{connect_with_timeout, ClientTransport};

    let tcp = connect_with_timeout(config.get_host(), config.get_port(), timeout)
        .await
        .map_err(PgError::Transport)?;

    Ok(ClientTransport::Tokio(tcp))
}

#[cfg(all(
    not(target_os = "wasi"),
    not(feature = "tokio-transport"),
    feature = "test-native"
))]
async fn build_cancel_transport(
    config: &Config,
    timeout: Option<Duration>,
) -> Result<crate::transport::ClientTransport> {
    use crate::transport::{ClientTransport, NativeTcpTransport};

    let tcp =
        NativeTcpTransport::connect_with_timeout(config.get_host(), config.get_port(), timeout)
            .map_err(PgError::Transport)?;

    Ok(ClientTransport::Native(tcp))
}

#[cfg(all(
    not(target_os = "wasi"),
    not(feature = "tokio-transport"),
    not(feature = "test-native")
))]
async fn build_cancel_transport(
    _config: &Config,
    _timeout: Option<Duration>,
) -> Result<crate::transport::ClientTransport> {
    Err(PgError::Unsupported(
        "no transport available for cancellation. Enable the 'tokio-transport' feature (recommended) or 'test-native' feature, or compile for wasm32-wasip2 or wasm32-wasip3".into(),
    ))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn make_token() -> CancelToken {
        CancelToken {
            host: "localhost".to_string(),
            port: 5432,
            process_id: 12345,
            secret_key: 67890,
            ssl_mode: SslMode::Disable,
            accept_invalid_certs: false,
            ca_cert: None,
            client_cert: None,
            client_key: None,
            #[cfg(feature = "tls")]
            crypto_provider: None,
        }
    }

    #[test]
    fn test_cancel_token_clone() {
        let token = make_token();

        let cloned = token.clone();
        assert_eq!(cloned.host, "localhost");
        assert_eq!(cloned.port, 5432);
        assert_eq!(cloned.process_id, 12345);
        assert_eq!(cloned.secret_key, 67890);
    }

    #[test]
    fn test_cancel_token_debug_redacts_secrets() {
        let mut token = make_token();
        token.client_key = Some(b"SECRET_CLIENT_KEY".to_vec());

        let debug = format!("{token:?}");
        assert!(!debug.contains("67890"));
        assert!(!debug.contains("SECRET_CLIENT_KEY"));
        assert!(debug.contains("[REDACTED]"));
    }

    #[test]
    fn test_cancel_token_accessors() {
        let mut token = make_token();
        token.process_id = 42;
        token.secret_key = 99;

        assert_eq!(token.process_id(), 42);
        assert_eq!(token.secret_key(), 99);
    }

    #[cfg(feature = "tls")]
    #[test]
    fn test_cancel_token_tls_config_preserves_ca_and_mtls() {
        let mut token = make_token();
        token.ssl_mode = SslMode::VerifyFull;
        token.accept_invalid_certs = true;
        token.ca_cert = Some(b"CA_PEM".to_vec());
        token.client_cert = Some(b"CERT_PEM".to_vec());
        token.client_key = Some(b"KEY_PEM".to_vec());

        let tls_config = token.build_tls_config();
        assert_eq!(tls_config.mode, SslMode::VerifyFull);
        assert_eq!(tls_config.server_name, "localhost");
        assert!(tls_config.accept_invalid_certs);
        assert_eq!(tls_config.ca_cert.as_deref(), Some(b"CA_PEM".as_slice()));
        assert_eq!(
            tls_config.client_cert.as_deref(),
            Some(b"CERT_PEM".as_slice())
        );
        assert_eq!(
            tls_config.client_key.as_deref(),
            Some(b"KEY_PEM".as_slice())
        );
    }
}

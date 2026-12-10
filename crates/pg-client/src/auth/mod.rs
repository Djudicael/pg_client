//! PostgreSQL authentication (async).
//!
//! This module implements the client side of PostgreSQL authentication:
//! Trust, Cleartext Password, MD5 (behind `md5-auth`), and SCRAM-SHA-256 (behind `scram`).
//!
//! All network I/O is async; all cryptography is sync pure-Rust.

mod cleartext;
#[cfg(feature = "md5-auth")]
mod md5;
#[cfg(feature = "scram")]
mod scram;

use std::collections::HashMap;
use std::fmt;

use crate::protocol::{
    BackendMessage, FrontendMessage, MessageBuffer, MessageEncoder, ProtocolError,
};
use bytes::BytesMut;
use fallible_iterator::FallibleIterator;

use crate::config::{zeroize_bytes, Config};
use crate::error::PgServerError;
use crate::transport::{AsyncTransport, TransportError};

#[cfg(feature = "tracing")]
use crate::tracing_ext::TARGET_AUTH;

/// Maximum retained capacity of `Codec::write_buf` after sending a large message.
const MAX_IDLE_WRITE_BUF_CAPACITY: usize = 256 * 1024;

/// Maximum number of `ParameterStatus` entries stored during startup.
const MAX_STARTUP_PARAMS: usize = 1024;

/// Maximum total backend messages accepted between `AuthenticationOk` and `ReadyForQuery`.
const MAX_STARTUP_MESSAGES: usize = 2048;

// ---------------------------------------------------------------------------
// AuthError
// ---------------------------------------------------------------------------

/// Errors that can occur during authentication.
#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    /// No password was provided but one is required.
    #[error("password required")]
    PasswordRequired,

    /// The server offered SASL mechanisms we don't support.
    #[error("unsupported SASL mechanism(s): {0:?}")]
    UnsupportedSaslMechanisms(Vec<String>),

    /// SCRAM protocol error.
    #[error("SCRAM error: {0}")]
    Scram(String),

    /// The server requested an authentication method that is not allowed on
    /// the current transport security level.
    #[error("refusing {method} authentication over an unencrypted transport; enable TLS or explicitly opt in to insecure auth")]
    InsecureAuthentication { method: &'static str },

    /// The server requested an authentication method disallowed by `require_auth`.
    #[error(
        "server requested {method} authentication, which is rejected by require_auth={required}"
    )]
    AuthMethodRejected {
        method: &'static str,
        required: String,
    },

    /// `channel_binding=require` could not be satisfied.
    #[error("channel_binding=require could not be satisfied")]
    ChannelBindingRequired,

    /// The requested authentication method was disabled at compile time.
    #[error("{method} authentication is disabled; enable the '{feature}' feature")]
    AuthMethodDisabled {
        method: &'static str,
        feature: &'static str,
    },

    /// The server returned a structured error response during authentication.
    #[error("server error: {0}")]
    ServerError(Box<PgServerError>),

    /// An unexpected message was received during authentication.
    #[error("unexpected message during authentication")]
    UnexpectedMessage,

    /// Protocol codec error.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),

    /// Transport I/O error.
    #[error(transparent)]
    Transport(#[from] TransportError),

    /// std::io error.
    #[error(transparent)]
    Io(#[from] std::io::Error),

    /// UTF-8 conversion error.
    #[error(transparent)]
    Utf8(#[from] std::str::Utf8Error),
}

// ---------------------------------------------------------------------------
// ServerParams
// ---------------------------------------------------------------------------

/// Parameters sent by the server after a successful authentication.
#[derive(Clone, Default)]
pub struct ServerParams {
    /// Backend process ID (from `BackendKeyData`).
    pub process_id: i32,
    /// Secret key (from `BackendKeyData`).
    pub secret_key: i32,
    /// Server version string.
    pub server_version: String,
    /// Server encoding.
    pub server_encoding: String,
    /// Client encoding reported by the server.
    pub client_encoding: String,
    /// All other parameter-status key/value pairs.
    pub params: HashMap<String, String>,
}

impl fmt::Debug for ServerParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerParams")
            .field("process_id", &self.process_id)
            .field("secret_key", &"[REDACTED]")
            .field("server_version", &self.server_version)
            .field("server_encoding", &self.server_encoding)
            .field("client_encoding", &self.client_encoding)
            .field("params", &self.params)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Codec — thin wrapper that bridges AsyncTransport ↔ pg-protocol
// ---------------------------------------------------------------------------

/// Drop guard that truncates `BytesMut` back to `prev_len` if an async read is
/// cancelled or errors before updating the length.
struct TruncateOnDrop<'a> {
    buf: &'a mut BytesMut,
    prev_len: usize,
    armed: bool,
}

impl<'a> TruncateOnDrop<'a> {
    fn new(buf: &'a mut BytesMut, prev_len: usize) -> Self {
        Self {
            buf,
            prev_len,
            armed: true,
        }
    }

    fn commit(mut self, final_len: usize) {
        self.buf.truncate(final_len);
        self.armed = false;
    }
}

impl Drop for TruncateOnDrop<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.buf.truncate(self.prev_len);
        }
    }
}

/// A small helper that reads raw bytes from an [`AsyncTransport`], parses
/// backend messages, and encodes / writes frontend messages.
pub struct Codec {
    read_buf: MessageBuffer,
    write_buf: BytesMut,
}

impl Codec {
    /// Create a new codec with default buffers.
    pub fn new() -> Self {
        Self {
            read_buf: MessageBuffer::new(),
            write_buf: BytesMut::with_capacity(4096),
        }
    }

    /// Create a new codec with a custom maximum buffered message size.
    pub fn with_max_buffered_bytes(max_buffered_bytes: usize) -> Self {
        Self {
            read_buf: MessageBuffer::with_max_buffered_bytes(max_buffered_bytes),
            write_buf: BytesMut::with_capacity(4096),
        }
    }

    /// Configure the maximum buffered message size in bytes.
    pub fn set_max_buffered_bytes(&mut self, max_buffered_bytes: usize) {
        self.read_buf.set_max_buffered_bytes(max_buffered_bytes);
    }

    /// Returns the maximum buffered message size in bytes.
    pub fn max_buffered_bytes(&self) -> usize {
        self.read_buf.max_buffered_bytes()
    }

    /// Read the next complete backend message from `transport`.
    ///
    /// Reads directly into the internal `BytesMut` buffer without an intermediate
    /// stack array, avoiding extra copies and shrinking async future size.
    pub async fn read_message<T: AsyncTransport>(
        &mut self,
        transport: &mut T,
    ) -> Result<BackendMessage, AuthError> {
        loop {
            if let Some(msg) = self.read_buf.next_message()? {
                #[cfg(feature = "tracing")]
                tracing::trace!(
                    target: crate::tracing_ext::TARGET_PROTOCOL,
                    direction = "recv",
                    message_type = backend_message_type_name(&msg),
                    "Received backend message"
                );
                return Ok(msg);
            }

            let chunk = self.read_buf.next_read_chunk_size()?;
            let buf = self.read_buf.bytes_mut();
            let prev_len = buf.len();
            buf.resize(prev_len + chunk, 0);
            let guard = TruncateOnDrop::new(buf, prev_len);

            let n = transport.read(&mut guard.buf[prev_len..]).await?;
            guard.commit(prev_len + n);

            if n == 0 {
                return Err(AuthError::Transport(TransportError::UnexpectedEof));
            }
        }
    }

    /// Encode `msg` and write it to `transport`, then flush immediately.
    ///
    /// Use this for standalone messages that need to be sent right away
    /// (e.g. during authentication, simple query, etc.).
    pub async fn send<T: AsyncTransport>(
        &mut self,
        transport: &mut T,
        msg: &FrontendMessage,
    ) -> Result<(), AuthError> {
        #[cfg(feature = "tracing")]
        tracing::trace!(
            target: crate::tracing_ext::TARGET_PROTOCOL,
            direction = "send",
            message_type = frontend_message_type_name(msg),
            "Sending frontend message"
        );
        self.write_buf.clear();
        MessageEncoder::encode(msg, &mut self.write_buf)?;
        let res = transport.write_all(&self.write_buf).await;
        self.maybe_shrink_write_buf();
        res?;
        transport.flush().await?;
        Ok(())
    }

    /// Encode `msg` and write it to `transport` **without flushing**.
    ///
    /// This is used for the extended query protocol where Parse, Bind,
    /// Execute, and Sync must be sent as a single batch. Call
    /// `transport.flush()` once after all messages have been written.
    pub async fn encode_and_write<T: AsyncTransport>(
        &mut self,
        transport: &mut T,
        msg: &FrontendMessage,
    ) -> Result<(), AuthError> {
        self.write_buf.clear();
        MessageEncoder::encode(msg, &mut self.write_buf)?;
        let res = transport.write_all(&self.write_buf).await;
        self.maybe_shrink_write_buf();
        res?;
        Ok(())
    }

    /// Write a `CopyData` message directly from a borrowed slice without allocating
    /// a `Vec<u8>` copy of the payload. Does not flush `transport`.
    pub async fn write_copy_data<T: AsyncTransport>(
        &mut self,
        transport: &mut T,
        data: &[u8],
    ) -> Result<(), AuthError> {
        let payload_len = i32::try_from(data.len().saturating_add(4))
            .map_err(|_| AuthError::Protocol(ProtocolError::InvalidLength))?;
        let mut header = [0u8; 5];
        header[0] = b'd';
        header[1..5].copy_from_slice(&payload_len.to_be_bytes());
        transport.write_all(&header).await?;
        if !data.is_empty() {
            transport.write_all(data).await?;
        }
        Ok(())
    }

    /// Encode `msg` into the internal write buffer without writing to transport.
    pub fn encode_to_buffer(&mut self, msg: &FrontendMessage) -> Result<(), AuthError> {
        self.write_buf.clear();
        MessageEncoder::encode(msg, &mut self.write_buf)?;
        Ok(())
    }

    /// Returns a reference to the internal write buffer.
    pub fn write_buffer(&self) -> &[u8] {
        &self.write_buf
    }

    /// Zeroize and clear the internal write buffer (used after sending passwords).
    pub(crate) fn clear_and_zeroize_write_buf(&mut self) {
        zeroize_bytes(self.write_buf.as_mut());
        self.write_buf.clear();
        self.maybe_shrink_write_buf();
    }

    fn maybe_shrink_write_buf(&mut self) {
        if self.write_buf.capacity() > MAX_IDLE_WRITE_BUF_CAPACITY {
            self.write_buf = BytesMut::with_capacity(4096);
        }
    }
}

impl Default for Codec {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// authenticate — main dispatcher
// ---------------------------------------------------------------------------

/// Perform the PostgreSQL authentication handshake.
///
/// After the startup message has been sent, call this function. It will
/// handle all authentication methods (Trust, Cleartext, MD5, SCRAM-SHA-256)
/// while enforcing `require_auth`, `channel_binding`, and transport security
/// policies, and then read the post-auth startup parameters (`BackendKeyData`,
/// `ParameterStatus`, …) until `ReadyForQuery`.
pub async fn authenticate<T: AsyncTransport>(
    transport: &mut T,
    codec: &mut Codec,
    config: &Config,
) -> Result<ServerParams, AuthError> {
    let require_auth = config.get_require_auth();
    let mut auth_exchange_completed = false;

    loop {
        let msg = codec.read_message(transport).await?;
        match msg {
            BackendMessage::AuthenticationOk => {
                if !auth_exchange_completed {
                    // Server granted trust/no-auth access without any challenge.
                    if !require_auth.allows_trust() {
                        return Err(AuthError::AuthMethodRejected {
                            method: "trust (no authentication)",
                            required: require_auth.to_string(),
                        });
                    }
                    if config.get_channel_binding() == crate::config::ChannelBinding::Require {
                        return Err(AuthError::ChannelBindingRequired);
                    }
                }
                #[cfg(feature = "tracing")]
                tracing::info!(target: TARGET_AUTH, "Authentication successful");
                break;
            }
            BackendMessage::AuthenticationCleartextPassword => {
                if auth_exchange_completed {
                    return Err(AuthError::UnexpectedMessage);
                }
                if !require_auth.allows_cleartext() {
                    return Err(AuthError::AuthMethodRejected {
                        method: "cleartext password",
                        required: require_auth.to_string(),
                    });
                }
                if config.get_channel_binding() == crate::config::ChannelBinding::Require {
                    return Err(AuthError::ChannelBindingRequired);
                }
                #[cfg(feature = "tracing")]
                tracing::debug!(target: TARGET_AUTH, method = "cleartext", "Server requested cleartext password authentication");
                if !transport.is_secure() && !config.get_allow_insecure_auth() {
                    return Err(AuthError::InsecureAuthentication {
                        method: "cleartext password",
                    });
                }
                cleartext::auth(transport, codec, config).await?;
                auth_exchange_completed = true;
            }
            BackendMessage::AuthenticationMd5Password(_body) => {
                if auth_exchange_completed {
                    return Err(AuthError::UnexpectedMessage);
                }
                if !require_auth.allows_md5() {
                    return Err(AuthError::AuthMethodRejected {
                        method: "MD5",
                        required: require_auth.to_string(),
                    });
                }
                if config.get_channel_binding() == crate::config::ChannelBinding::Require {
                    return Err(AuthError::ChannelBindingRequired);
                }
                #[cfg(not(feature = "md5-auth"))]
                {
                    return Err(AuthError::AuthMethodDisabled {
                        method: "MD5",
                        feature: "md5-auth",
                    });
                }
                #[cfg(feature = "md5-auth")]
                {
                    #[cfg(feature = "tracing")]
                    tracing::debug!(target: TARGET_AUTH, method = "md5", "Server requested MD5 password authentication");
                    if !transport.is_secure() && !config.get_allow_insecure_auth() {
                        return Err(AuthError::InsecureAuthentication { method: "MD5" });
                    }
                    md5::auth(transport, codec, config, _body.salt()).await?;
                    auth_exchange_completed = true;
                }
            }
            BackendMessage::AuthenticationSasl(_body) => {
                if auth_exchange_completed {
                    return Err(AuthError::UnexpectedMessage);
                }
                if !require_auth.allows_scram() {
                    return Err(AuthError::AuthMethodRejected {
                        method: "SASL/SCRAM-SHA-256",
                        required: require_auth.to_string(),
                    });
                }
                #[cfg(not(feature = "scram"))]
                {
                    return Err(AuthError::AuthMethodDisabled {
                        method: "SCRAM-SHA-256",
                        feature: "scram",
                    });
                }
                #[cfg(feature = "scram")]
                {
                    let mechanisms: Vec<String> =
                        _body.mechanisms().map(|m| Ok(m.to_string())).collect()?;
                    #[cfg(feature = "tracing")]
                    tracing::debug!(target: TARGET_AUTH, method = "scram-sha-256", "Server requested SASL authentication");
                    scram::auth(transport, codec, config, &mechanisms).await?;
                    auth_exchange_completed = true;
                }
            }
            BackendMessage::ErrorResponse(body) => {
                #[cfg(feature = "tracing")]
                tracing::error!(target: TARGET_AUTH, "Authentication failed: server returned error");
                let err = parse_server_error(&body)?;
                return Err(AuthError::ServerError(Box::new(err)));
            }
            _ => {
                #[cfg(feature = "tracing")]
                tracing::error!(target: TARGET_AUTH, "Unexpected message during authentication");
                return Err(AuthError::UnexpectedMessage);
            }
        }
    }

    read_startup_params(transport, codec).await
}

// ---------------------------------------------------------------------------
// read_startup_params
// ---------------------------------------------------------------------------

async fn read_startup_params<T: AsyncTransport>(
    transport: &mut T,
    codec: &mut Codec,
) -> Result<ServerParams, AuthError> {
    let mut params = ServerParams::default();
    let mut message_count = 0usize;

    loop {
        message_count += 1;
        if message_count > MAX_STARTUP_MESSAGES {
            return Err(AuthError::Protocol(ProtocolError::ProtocolViolation(
                "too many messages received during connection startup".into(),
            )));
        }

        let msg = codec.read_message(transport).await?;
        match msg {
            BackendMessage::BackendKeyData(body) => {
                params.process_id = body.process_id();
                params.secret_key = body.secret_key();
            }
            BackendMessage::ParameterStatus(body) => {
                let name = body.name()?;
                let value = body.value()?;
                match name {
                    "server_version" => params.server_version = value.to_string(),
                    "server_encoding" => params.server_encoding = value.to_string(),
                    "client_encoding" => params.client_encoding = value.to_string(),
                    _ => {}
                }
                if params.params.len() < MAX_STARTUP_PARAMS || params.params.contains_key(name) {
                    params.params.insert(name.to_string(), value.to_string());
                }
            }
            BackendMessage::ReadyForQuery(_) => break,
            BackendMessage::ErrorResponse(body) => {
                let err = parse_server_error(&body)?;
                return Err(AuthError::ServerError(Box::new(err)));
            }
            BackendMessage::NoticeResponse(_) | BackendMessage::NotificationResponse(_) => {
                // Asynchronous messages may legally arrive during startup.
            }
            _ => {
                return Err(AuthError::UnexpectedMessage);
            }
        }
    }

    Ok(params)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Parse a full structured [`PgServerError`] (preserving SQLSTATE, severity,
/// detail, hint, etc.) from an `ErrorResponse` body.
pub(crate) fn parse_server_error(
    body: &crate::protocol::backend::ErrorResponseBody,
) -> Result<PgServerError, AuthError> {
    let mut parsed_fields = Vec::new();
    let mut fields = body.fields();
    loop {
        match fields.next() {
            Ok(Some(field)) => {
                let value = String::from_utf8_lossy(field.value_bytes()).into_owned();
                parsed_fields.push((field.type_(), value));
            }
            Ok(None) => break,
            Err(e) => return Err(AuthError::Io(e)),
        }
    }
    Ok(PgServerError::from_fields(parsed_fields))
}

// ---------------------------------------------------------------------------
// Message type name helpers (for TRACE-level protocol logging)
// ---------------------------------------------------------------------------

/// Return a human-readable name for a frontend message type.
/// Used only for TRACE-level protocol tracing.
#[cfg(feature = "tracing")]
fn frontend_message_type_name(msg: &FrontendMessage) -> &'static str {
    match msg {
        FrontendMessage::Startup { .. } => "Startup",
        FrontendMessage::SslRequest => "SSLRequest",
        FrontendMessage::CancelRequest { .. } => "CancelRequest",
        FrontendMessage::Query { .. } => "Query",
        FrontendMessage::Parse { .. } => "Parse",
        FrontendMessage::Bind { .. } => "Bind",
        FrontendMessage::Describe { .. } => "Describe",
        FrontendMessage::Execute { .. } => "Execute",
        FrontendMessage::Sync => "Sync",
        FrontendMessage::Flush => "Flush",
        FrontendMessage::Close { .. } => "Close",
        FrontendMessage::Terminate => "Terminate",
        FrontendMessage::PasswordMessage { .. } => "PasswordMessage",
        FrontendMessage::SaslInitialResponse { .. } => "SASLInitialResponse",
        FrontendMessage::SaslResponse { .. } => "SASLResponse",
        FrontendMessage::CopyData { .. } => "CopyData",
        FrontendMessage::CopyDone => "CopyDone",
        FrontendMessage::CopyFail { .. } => "CopyFail",
    }
}

/// Return a human-readable name for a backend message type.
/// Used only for TRACE-level protocol tracing.
#[cfg(feature = "tracing")]
fn backend_message_type_name(msg: &BackendMessage) -> &'static str {
    match msg {
        BackendMessage::AuthenticationOk => "AuthenticationOk",
        BackendMessage::AuthenticationCleartextPassword => "AuthenticationCleartextPassword",
        BackendMessage::AuthenticationMd5Password(_) => "AuthenticationMD5Password",
        BackendMessage::AuthenticationSasl(_) => "AuthenticationSASL",
        BackendMessage::AuthenticationSaslContinue(_) => "AuthenticationSASLContinue",
        BackendMessage::AuthenticationSaslFinal(_) => "AuthenticationSASLFinal",
        BackendMessage::BackendKeyData(_) => "BackendKeyData",
        BackendMessage::ParameterStatus(_) => "ParameterStatus",
        BackendMessage::ReadyForQuery(_) => "ReadyForQuery",
        BackendMessage::RowDescription(_) => "RowDescription",
        BackendMessage::DataRow(_) => "DataRow",
        BackendMessage::CommandComplete(_) => "CommandComplete",
        BackendMessage::EmptyQueryResponse => "EmptyQueryResponse",
        BackendMessage::ParseComplete => "ParseComplete",
        BackendMessage::BindComplete => "BindComplete",
        BackendMessage::CloseComplete => "CloseComplete",
        BackendMessage::NoData => "NoData",
        BackendMessage::ParameterDescription(_) => "ParameterDescription",
        BackendMessage::PortalSuspended => "PortalSuspended",
        BackendMessage::CopyInResponse(_) => "CopyInResponse",
        BackendMessage::CopyOutResponse(_) => "CopyOutResponse",
        BackendMessage::CopyData(_) => "CopyData",
        BackendMessage::CopyDone => "CopyDone",
        BackendMessage::ErrorResponse(_) => "ErrorResponse",
        BackendMessage::NoticeResponse(_) => "NoticeResponse",
        BackendMessage::NotificationResponse(_) => "NotificationResponse",
        _ => "Unknown",
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ChannelBinding, RequireAuth};
    use crate::transport::MockTransport;

    #[tokio::test]
    async fn test_authenticate_trust() {
        // Build the server response bytes manually
        let mut response = Vec::new();
        // AuthenticationOk
        response.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
        // ParameterStatus server_version
        let mut ps = vec![b'S', 0, 0, 0, 24];
        ps.extend_from_slice(b"server_version\0");
        ps.extend_from_slice(b"16.0\0");
        response.extend_from_slice(&ps);
        // ReadyForQuery
        response.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);

        let mut mock = MockTransport::new(response);
        let mut codec = Codec::new();
        let config = Config::new().user("postgres").database("test");

        let params = authenticate(&mut mock, &mut codec, &config).await.unwrap();
        assert_eq!(params.server_version, "16.0");
    }

    #[tokio::test]
    async fn test_authenticate_trust_rejected_by_require_auth() {
        let mut response = Vec::new();
        response.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
        response.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);

        let mut mock = MockTransport::new(response);
        let mut codec = Codec::new();
        let config = Config::new()
            .user("postgres")
            .require_auth(RequireAuth::ScramSha256);

        let err = authenticate(&mut mock, &mut codec, &config)
            .await
            .unwrap_err();
        assert!(matches!(err, AuthError::AuthMethodRejected { .. }));
    }

    #[tokio::test]
    async fn test_authenticate_trust_rejected_by_channel_binding_require() {
        let mut response = Vec::new();
        response.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
        response.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);

        let mut mock = MockTransport::new(response);
        let mut codec = Codec::new();
        let config = Config::new()
            .user("postgres")
            .channel_binding(ChannelBinding::Require);

        let err = authenticate(&mut mock, &mut codec, &config)
            .await
            .unwrap_err();
        assert!(matches!(err, AuthError::ChannelBindingRequired));
    }

    #[tokio::test]
    async fn test_authenticate_cleartext() {
        let mut response = Vec::new();
        // AuthenticationCleartextPassword
        response.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 3]);
        // AuthenticationOk
        response.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
        // ReadyForQuery
        response.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);

        let mut mock = MockTransport::new(response);
        let mut codec = Codec::new();
        let config = Config::new()
            .user("postgres")
            .password("secret")
            .allow_insecure_auth(true);

        let _params = authenticate(&mut mock, &mut codec, &config).await.unwrap();
        // Verify a PasswordMessage was sent
        let written = mock.written();
        assert_eq!(written[0], b'p');
    }

    #[tokio::test]
    async fn test_authenticate_rejects_second_challenge_downgrade() {
        let mut response = Vec::new();
        // Two cleartext challenges in a row (downgrade / replay loop)
        response.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 3]);
        response.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 3]);

        let mut mock = MockTransport::new(response).with_secure(true);
        let mut codec = Codec::new();
        let config = Config::new().user("postgres").password("secret");

        let err = authenticate(&mut mock, &mut codec, &config)
            .await
            .unwrap_err();
        assert!(matches!(err, AuthError::UnexpectedMessage));
    }

    #[cfg(feature = "md5-auth")]
    #[tokio::test]
    async fn test_authenticate_md5() {
        let mut response = Vec::new();
        // AuthenticationMD5Password with salt [1,2,3,4]
        response.extend_from_slice(&[b'R', 0, 0, 0, 12, 0, 0, 0, 5, 1, 2, 3, 4]);
        // AuthenticationOk
        response.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
        // ReadyForQuery
        response.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);

        let mut mock = MockTransport::new(response);
        let mut codec = Codec::new();
        let config = Config::new()
            .user("postgres")
            .password("secret")
            .allow_insecure_auth(true);

        let _params = authenticate(&mut mock, &mut codec, &config).await.unwrap();
        let written = mock.written();
        assert_eq!(written[0], b'p');
        // Should contain "md5" prefix
        let password_msg = &written[5..]; // skip type + length
        assert!(password_msg.starts_with(b"md5"));
    }

    #[cfg(not(feature = "md5-auth"))]
    #[tokio::test]
    async fn test_authenticate_md5_disabled_without_feature() {
        let mut response = Vec::new();
        response.extend_from_slice(&[b'R', 0, 0, 0, 12, 0, 0, 0, 5, 1, 2, 3, 4]);

        let mut mock = MockTransport::new(response).with_secure(true);
        let mut codec = Codec::new();
        let config = Config::new().user("postgres").password("secret");

        let result = authenticate(&mut mock, &mut codec, &config).await;
        assert!(matches!(
            result,
            Err(AuthError::AuthMethodDisabled {
                method: "MD5",
                feature: "md5-auth"
            })
        ));
    }

    #[tokio::test]
    async fn test_authenticate_cleartext_rejected_without_tls() {
        let mut response = Vec::new();
        response.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 3]);

        let mut mock = MockTransport::new(response);
        let mut codec = Codec::new();
        let config = Config::new().user("postgres").password("secret");

        let result = authenticate(&mut mock, &mut codec, &config).await;
        assert!(matches!(
            result,
            Err(AuthError::InsecureAuthentication {
                method: "cleartext password"
            })
        ));
    }

    #[cfg(feature = "md5-auth")]
    #[tokio::test]
    async fn test_authenticate_md5_rejected_without_tls() {
        let mut response = Vec::new();
        response.extend_from_slice(&[b'R', 0, 0, 0, 12, 0, 0, 0, 5, 1, 2, 3, 4]);

        let mut mock = MockTransport::new(response);
        let mut codec = Codec::new();
        let config = Config::new().user("postgres").password("secret");

        let result = authenticate(&mut mock, &mut codec, &config).await;
        assert!(matches!(
            result,
            Err(AuthError::InsecureAuthentication { method: "MD5" })
        ));
    }

    #[tokio::test]
    async fn test_authenticate_server_error_preserves_sqlstate() {
        let mut response = Vec::new();
        // ErrorResponse with SQLSTATE 57P03 (cannot_connect_now)
        let mut body = Vec::new();
        body.push(b'S');
        body.extend_from_slice(b"FATAL\0");
        body.push(b'V');
        body.extend_from_slice(b"FATAL\0");
        body.push(b'C');
        body.extend_from_slice(b"57P03\0");
        body.push(b'M');
        body.extend_from_slice(b"the database system is starting up\0");
        body.push(0);
        let mut err = vec![b'E'];
        err.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        err.extend_from_slice(&body);
        response.extend_from_slice(&err);

        let mut mock = MockTransport::new(response);
        let mut codec = Codec::new();
        let config = Config::new().user("postgres");

        let result = authenticate(&mut mock, &mut codec, &config).await;
        match result {
            Err(AuthError::ServerError(server_err)) => {
                assert_eq!(server_err.code, "57P03");
                assert!(server_err.is_cannot_connect_now());
                let pg_err: crate::error::PgError = AuthError::ServerError(server_err).into();
                assert!(pg_err.is_connect_retryable());
            }
            other => panic!("expected ServerError, got {other:?}"),
        }
    }

    #[test]
    fn test_server_params_debug_redacts_secret_key() {
        let params = ServerParams {
            process_id: 1234,
            secret_key: 987654321,
            ..Default::default()
        };
        let debug = format!("{params:?}");
        assert!(!debug.contains("987654321"));
        assert!(debug.contains("[REDACTED]"));
    }
}

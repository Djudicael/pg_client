//! Connection configuration for PostgreSQL.
//!
//! This module defines the `Config` struct which holds parameters for connecting
//! to a PostgreSQL server, including connection string parsing.

use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{compiler_fence, Ordering};
#[cfg(feature = "tls")]
use std::sync::Arc;
use std::time::Duration;

use crate::protocol::buffer::DEFAULT_MAX_BUFFERED_BYTES;
use crate::transport::SslMode;

/// Default maximum number of buffered asynchronous notifications per connection.
pub const DEFAULT_MAX_NOTIFICATION_QUEUE: usize = 1024;

/// Best-effort volatile zeroization of sensitive byte slices without extra crates.
pub(crate) fn zeroize_bytes(bytes: &mut [u8]) {
    for b in bytes.iter_mut() {
        // SAFETY: `b` is a valid, aligned, mutable reference to a `u8`.
        unsafe {
            std::ptr::write_volatile(b, 0);
        }
    }
    compiler_fence(Ordering::SeqCst);
}

/// Target session attributes for connection validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum TargetSessionAttrs {
    /// Any session is acceptable (default).
    #[default]
    Any,
    /// The session must be read-write (reject hot standbys).
    ReadWrite,
    /// The session must be read-only (prefer standbys).
    ReadOnly,
}

impl TargetSessionAttrs {
    /// Parse from a string.
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Result<Self, ConfigError> {
        match s.to_lowercase().as_str() {
            "any" => Ok(TargetSessionAttrs::Any),
            "read-write" => Ok(TargetSessionAttrs::ReadWrite),
            "read-only" => Ok(TargetSessionAttrs::ReadOnly),
            _ => Err(ConfigError::InvalidValue(format!(
                "invalid target_session_attrs: {s}"
            ))),
        }
    }
}

impl FromStr for TargetSessionAttrs {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        TargetSessionAttrs::from_str(s)
    }
}

/// SCRAM channel binding policy (mirrors libpq's `channel_binding` parameter).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum ChannelBinding {
    /// Do not use channel binding even if the server offers `SCRAM-SHA-256-PLUS`.
    Disable,
    /// Use `SCRAM-SHA-256-PLUS` when TLS channel binding data is available and
    /// the server advertises it; otherwise fall back to `SCRAM-SHA-256` (default).
    #[default]
    Prefer,
    /// Require `SCRAM-SHA-256-PLUS` with TLS channel binding (`tls-server-end-point`).
    /// Prevents downgrade attacks where a MITM strips `-PLUS` from SASL mechanisms.
    Require,
}

impl ChannelBinding {
    /// Parse from a string (`"disable"`, `"prefer"`, `"require"`).
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Result<Self, ConfigError> {
        match s.to_lowercase().as_str() {
            "disable" => Ok(ChannelBinding::Disable),
            "prefer" => Ok(ChannelBinding::Prefer),
            "require" => Ok(ChannelBinding::Require),
            _ => Err(ConfigError::InvalidValue(format!(
                "invalid channel_binding: {s} (expected 'disable', 'prefer', or 'require')"
            ))),
        }
    }
}

impl FromStr for ChannelBinding {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        ChannelBinding::from_str(s)
    }
}

impl fmt::Display for ChannelBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ChannelBinding::Disable => write!(f, "disable"),
            ChannelBinding::Prefer => write!(f, "prefer"),
            ChannelBinding::Require => write!(f, "require"),
        }
    }
}

/// Allowed authentication method policy (mirrors libpq's `require_auth` parameter).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum RequireAuth {
    /// Accept any authentication method supported by the client and permitted
    /// by the transport security policy (default).
    #[default]
    Any,
    /// Require password-based authentication (`cleartext`, `md5`, or `scram-sha-256`);
    /// reject unauthenticated `AuthenticationOk` (trust).
    Password,
    /// Require MD5 password authentication (`md5-auth` feature required).
    Md5,
    /// Require SCRAM-SHA-256 (or SCRAM-SHA-256-PLUS) authentication.
    ScramSha256,
    /// Require unauthenticated `AuthenticationOk` (trust); reject credential challenges.
    None,
}

impl RequireAuth {
    /// Parse from a string (`"any"`, `"password"`, `"md5"`, `"scram-sha-256"`, `"none"`).
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Result<Self, ConfigError> {
        match s.to_lowercase().as_str() {
            "any" => Ok(RequireAuth::Any),
            "password" => Ok(RequireAuth::Password),
            "md5" => Ok(RequireAuth::Md5),
            "scram-sha-256" => Ok(RequireAuth::ScramSha256),
            "none" => Ok(RequireAuth::None),
            _ => Err(ConfigError::InvalidValue(format!(
                "invalid require_auth: {s} (expected 'any', 'password', 'md5', 'scram-sha-256', or 'none')"
            ))),
        }
    }

    pub(crate) fn allows_trust(self) -> bool {
        matches!(self, RequireAuth::Any | RequireAuth::None)
    }

    pub(crate) fn allows_cleartext(self) -> bool {
        matches!(self, RequireAuth::Any | RequireAuth::Password)
    }

    pub(crate) fn allows_md5(self) -> bool {
        matches!(
            self,
            RequireAuth::Any | RequireAuth::Password | RequireAuth::Md5
        )
    }

    pub(crate) fn allows_scram(self) -> bool {
        matches!(
            self,
            RequireAuth::Any | RequireAuth::Password | RequireAuth::ScramSha256
        )
    }
}

impl FromStr for RequireAuth {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        RequireAuth::from_str(s)
    }
}

impl fmt::Display for RequireAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RequireAuth::Any => write!(f, "any"),
            RequireAuth::Password => write!(f, "password"),
            RequireAuth::Md5 => write!(f, "md5"),
            RequireAuth::ScramSha256 => write!(f, "scram-sha-256"),
            RequireAuth::None => write!(f, "none"),
        }
    }
}

/// Errors that can occur when building or parsing a configuration.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// An invalid value was provided.
    #[error("invalid value: {0}")]
    InvalidValue(String),
    /// A required field is missing.
    #[error("missing required field: {0}")]
    MissingField(String),
    /// The connection string could not be parsed.
    #[error("parse error: {0}")]
    ParseError(String),
    /// An invalid timeout value was provided.
    #[error("invalid timeout value for {field}: {value}")]
    InvalidTimeout { field: String, value: String },
}

/// Configuration for a PostgreSQL connection.
///
/// Use `Config::new()` to create a default configuration and then set fields
/// using the builder methods, or parse from a connection string with
/// `Config::from_uri` or `Config::from_key_value`.
///
/// Sensitive fields (`password`, `client_key`) are redacted from `Debug` output
/// and zeroized on drop.
#[derive(Clone)]
#[non_exhaustive]
pub struct Config {
    /// The hostname or IP address of the PostgreSQL server.
    pub(crate) host: String,
    /// The port number of the PostgreSQL server.
    pub(crate) port: u16,
    /// The username to authenticate with.
    pub(crate) user: String,
    /// The password to authenticate with.
    pub(crate) password: Option<String>,
    /// The database name to connect to.
    pub(crate) database: Option<String>,
    /// Application name reported to PostgreSQL.
    pub(crate) application_name: Option<String>,
    /// SSL/TLS mode.
    pub(crate) ssl_mode: SslMode,
    /// Optional custom root CA certificate(s) in PEM or DER format.
    pub(crate) ca_cert: Option<Vec<u8>>,
    /// Optional client certificate chain in PEM or DER format (for mTLS).
    pub(crate) client_cert: Option<Vec<u8>>,
    /// Optional client private key in PEM or DER format (for mTLS).
    pub(crate) client_key: Option<Vec<u8>>,
    /// Optional custom rustls crypto provider.
    #[cfg(feature = "tls")]
    pub(crate) crypto_provider: Option<Arc<rustls::crypto::CryptoProvider>>,
    /// SCRAM channel binding policy.
    pub(crate) channel_binding: ChannelBinding,
    /// Required authentication method policy.
    pub(crate) require_auth: RequireAuth,
    /// Extra startup parameters.
    pub(crate) options: Vec<(String, String)>,
    /// Connection timeout.
    pub(crate) connect_timeout: Option<Duration>,
    /// Statement timeout (sent as `statement_timeout` startup param).
    pub(crate) statement_timeout: Option<Duration>,
    /// Target session attributes.
    pub(crate) target_session_attrs: TargetSessionAttrs,
    /// Accept invalid/self-signed TLS certificates.
    /// **WARNING**: Only for development/testing. Never use in production.
    pub(crate) accept_invalid_certs: bool,
    /// Allow legacy password authentication over plaintext transports.
    /// **WARNING**: This weakens security and should only be used for
    /// development or controlled environments.
    pub(crate) allow_insecure_auth: bool,
    /// TCP keepalive settings.
    pub(crate) keepalive: Option<Duration>,
    /// Maximum allowed single backend wire message size in bytes.
    pub(crate) max_message_size: usize,
    /// Maximum number of queued asynchronous notifications.
    pub(crate) max_notification_queue: usize,
    /// Reconnection policy.
    pub(crate) reconnect: crate::reconnect::config::ReconnectConfig,
    /// Stale connection detection.
    pub(crate) stale: crate::reconnect::config::StaleConfig,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("Config");
        s.field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("database", &self.database)
            .field("application_name", &self.application_name)
            .field("ssl_mode", &self.ssl_mode)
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
            )
            .field("channel_binding", &self.channel_binding)
            .field("require_auth", &self.require_auth)
            .field("options", &self.options)
            .field("connect_timeout", &self.connect_timeout)
            .field("statement_timeout", &self.statement_timeout)
            .field("target_session_attrs", &self.target_session_attrs)
            .field("accept_invalid_certs", &self.accept_invalid_certs)
            .field("allow_insecure_auth", &self.allow_insecure_auth)
            .field("keepalive", &self.keepalive)
            .field("max_message_size", &self.max_message_size)
            .field("max_notification_queue", &self.max_notification_queue)
            .field("reconnect", &self.reconnect)
            .field("stale", &self.stale);
        #[cfg(feature = "tls")]
        s.field(
            "crypto_provider",
            &self.crypto_provider.as_ref().map(|_| "<custom>"),
        );
        s.finish()
    }
}

impl Drop for Config {
    fn drop(&mut self) {
        if let Some(ref mut pw) = self.password {
            // SAFETY: We immediately drop `pw` after zeroing its underlying bytes.
            unsafe {
                zeroize_bytes(pw.as_bytes_mut());
            }
        }
        if let Some(ref mut key) = self.client_key {
            zeroize_bytes(key.as_mut_slice());
        }
    }
}

impl Config {
    /// Creates a new configuration with default values.
    ///
    /// Defaults:
    /// - host: `"localhost"`
    /// - port: `5432`
    /// - user: `"postgres"`
    /// - password: `None`
    /// - database: `None`
    /// - ssl_mode: `VerifyFull` (if tls feature enabled) / `Disable` (otherwise)
    /// - channel_binding: `Prefer`
    /// - require_auth: `Any`
    /// - connect_timeout: `None`
    /// - target_session_attrs: `Any`
    /// - max_message_size: `8 MiB` (`DEFAULT_MAX_BUFFERED_BYTES`)
    pub fn new() -> Self {
        Self {
            host: "localhost".to_string(),
            port: 5432,
            user: "postgres".to_string(),
            password: None,
            database: None,
            application_name: None,
            #[cfg(feature = "tls")]
            ssl_mode: SslMode::VerifyFull,
            #[cfg(not(feature = "tls"))]
            ssl_mode: SslMode::Disable,
            ca_cert: None,
            client_cert: None,
            client_key: None,
            #[cfg(feature = "tls")]
            crypto_provider: None,
            channel_binding: ChannelBinding::Prefer,
            require_auth: RequireAuth::Any,
            options: Vec::new(),
            connect_timeout: None,
            statement_timeout: None,
            target_session_attrs: TargetSessionAttrs::Any,
            accept_invalid_certs: false,
            allow_insecure_auth: false,
            keepalive: None,
            max_message_size: DEFAULT_MAX_BUFFERED_BYTES,
            max_notification_queue: DEFAULT_MAX_NOTIFICATION_QUEUE,
            reconnect: crate::reconnect::config::ReconnectConfig::default(),
            stale: crate::reconnect::config::StaleConfig::default(),
        }
    }

    // -----------------------------------------------------------------------
    // Builder methods
    // -----------------------------------------------------------------------

    /// Sets the hostname or IP address.
    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.host = host.into();
        self
    }

    /// Sets the port number.
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Sets the username.
    pub fn user(mut self, user: impl Into<String>) -> Self {
        self.user = user.into();
        self
    }

    /// Sets the password.
    pub fn password(mut self, password: impl Into<String>) -> Self {
        self.password = Some(password.into());
        self
    }

    /// Sets the database name.
    pub fn database(mut self, database: impl Into<String>) -> Self {
        self.database = Some(database.into());
        self
    }

    /// Sets the application name.
    pub fn application_name(mut self, name: impl Into<String>) -> Self {
        self.application_name = Some(name.into());
        self
    }

    /// Sets the SSL mode.
    pub fn ssl_mode(mut self, mode: SslMode) -> Self {
        self.ssl_mode = mode;
        self
    }

    /// Sets a custom root CA certificate bundle (PEM or DER bytes) for TLS verification.
    pub fn ca_cert(mut self, pem_or_der: impl Into<Vec<u8>>) -> Self {
        self.ca_cert = Some(pem_or_der.into());
        self
    }

    /// Sets a client certificate chain (PEM or DER bytes) for mutual TLS (mTLS).
    pub fn client_cert(mut self, pem_or_der: impl Into<Vec<u8>>) -> Self {
        self.client_cert = Some(pem_or_der.into());
        self
    }

    /// Sets a client private key (PEM or DER bytes) for mutual TLS (mTLS).
    pub fn client_key(mut self, pem_or_der: impl Into<Vec<u8>>) -> Self {
        self.client_key = Some(pem_or_der.into());
        self
    }

    /// Sets a custom `rustls::crypto::CryptoProvider` for TLS connections.
    ///
    /// When unset, the crate's active TLS feature provider (`tls-aws-lc-rs` or
    /// `tls-pure`) or the process-wide `CryptoProvider::get_default()` is used.
    #[cfg(feature = "tls")]
    pub fn crypto_provider(mut self, provider: Arc<rustls::crypto::CryptoProvider>) -> Self {
        self.crypto_provider = Some(provider);
        self
    }

    /// Sets the SCRAM channel binding policy (`disable`, `prefer`, or `require`).
    pub fn channel_binding(mut self, mode: ChannelBinding) -> Self {
        self.channel_binding = mode;
        self
    }

    /// Sets the required authentication method policy.
    pub fn require_auth(mut self, policy: RequireAuth) -> Self {
        self.require_auth = policy;
        self
    }

    /// Sets the connection timeout.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// Sets the statement timeout (sent as a startup parameter).
    pub fn statement_timeout(mut self, timeout: Duration) -> Self {
        self.statement_timeout = Some(timeout);
        self
    }

    /// Sets the target session attributes.
    pub fn target_session_attrs(mut self, attrs: TargetSessionAttrs) -> Self {
        self.target_session_attrs = attrs;
        self
    }

    /// Adds an extra startup option (PostgreSQL GUC parameter).
    pub fn option(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.options.push((key.into(), value.into()));
        self
    }

    /// Sets whether to use TLS (legacy alias for `ssl_mode`).
    pub fn use_tls(mut self, use_tls: bool) -> Self {
        if use_tls {
            #[cfg(feature = "tls")]
            if matches!(self.ssl_mode, SslMode::Disable) {
                self.ssl_mode = SslMode::VerifyFull;
            }
            #[cfg(not(feature = "tls"))]
            {
                self.ssl_mode = SslMode::Disable;
            }
        } else {
            self.ssl_mode = SslMode::Disable;
        }
        self
    }

    /// Accept invalid/self-signed TLS certificates.
    /// **WARNING**: Only for development/testing. Never use in production.
    pub fn accept_invalid_certs(mut self, accept: bool) -> Self {
        self.accept_invalid_certs = accept;
        self
    }

    /// Allow legacy password authentication over plaintext transports.
    ///
    /// This enables cleartext-password and MD5 authentication without TLS.
    /// **WARNING**: Only use this in development or tightly controlled
    /// environments.
    pub fn allow_insecure_auth(mut self, allow: bool) -> Self {
        self.allow_insecure_auth = allow;
        self
    }

    /// Sets the TCP keepalive interval.
    pub fn keepalive(mut self, keepalive: Duration) -> Self {
        self.keepalive = Some(keepalive);
        self
    }

    /// Sets the maximum size in bytes of a single buffered PostgreSQL wire message.
    ///
    /// Defaults to 8 MiB. Increase this when reading large `bytea`, `text`, or
    /// `jsonb` columns (PostgreSQL supports field values up to 1 GiB).
    /// Values below 4 KiB are clamped to 4 KiB so protocol headers remain parseable.
    pub fn max_message_size(mut self, bytes: usize) -> Self {
        self.max_message_size = bytes.max(4096);
        self
    }

    /// Sets the maximum number of unread `LISTEN`/`NOTIFY` notifications buffered
    /// per connection before the oldest notification is dropped.
    ///
    /// Defaults to 1024. Values of 0 are clamped to 1.
    pub fn max_notification_queue(mut self, limit: usize) -> Self {
        self.max_notification_queue = limit.max(1);
        self
    }

    /// Sets the reconnection policy.
    pub fn reconnect(mut self, config: crate::reconnect::config::ReconnectConfig) -> Self {
        self.reconnect = config;
        self
    }

    /// Enable automatic reconnection with default settings.
    pub fn enable_reconnect(self) -> Self {
        self.reconnect(crate::reconnect::config::ReconnectConfig::enabled())
    }

    /// Set the maximum number of reconnection attempts.
    pub fn max_reconnect_attempts(mut self, n: u32) -> Self {
        self.reconnect.max_attempts = n;
        self
    }

    /// Set the stale connection detection threshold.
    pub fn stale_threshold(mut self, threshold: std::time::Duration) -> Self {
        self.stale.stale_threshold = threshold;
        self
    }

    /// Sets the stale connection detection configuration.
    pub fn stale(mut self, config: crate::reconnect::config::StaleConfig) -> Self {
        self.stale = config;
        self
    }

    // -----------------------------------------------------------------------
    // Getters
    // -----------------------------------------------------------------------

    pub fn get_host(&self) -> &str {
        &self.host
    }
    pub fn get_port(&self) -> u16 {
        self.port
    }
    pub fn get_user(&self) -> &str {
        &self.user
    }
    pub fn get_password(&self) -> Option<&str> {
        self.password.as_deref()
    }
    pub fn get_database(&self) -> Option<&str> {
        self.database.as_deref()
    }
    pub fn get_application_name(&self) -> Option<&str> {
        self.application_name.as_deref()
    }
    pub fn get_ssl_mode(&self) -> SslMode {
        self.ssl_mode
    }
    pub fn get_ca_cert(&self) -> Option<&[u8]> {
        self.ca_cert.as_deref()
    }
    pub fn get_client_cert(&self) -> Option<&[u8]> {
        self.client_cert.as_deref()
    }
    pub fn get_client_key(&self) -> Option<&[u8]> {
        self.client_key.as_deref()
    }
    #[cfg(feature = "tls")]
    pub fn get_crypto_provider(&self) -> Option<&Arc<rustls::crypto::CryptoProvider>> {
        self.crypto_provider.as_ref()
    }
    pub fn get_channel_binding(&self) -> ChannelBinding {
        self.channel_binding
    }
    pub fn get_require_auth(&self) -> RequireAuth {
        self.require_auth
    }
    pub fn get_connect_timeout(&self) -> Option<Duration> {
        self.connect_timeout
    }
    pub fn get_statement_timeout(&self) -> Option<Duration> {
        self.statement_timeout
    }
    pub fn get_target_session_attrs(&self) -> TargetSessionAttrs {
        self.target_session_attrs
    }
    pub fn get_use_tls(&self) -> bool {
        !matches!(self.ssl_mode, SslMode::Disable)
    }
    pub fn get_accept_invalid_certs(&self) -> bool {
        self.accept_invalid_certs
    }
    pub fn get_allow_insecure_auth(&self) -> bool {
        self.allow_insecure_auth
    }
    pub fn get_keepalive(&self) -> Option<Duration> {
        self.keepalive
    }
    pub fn get_max_message_size(&self) -> usize {
        self.max_message_size
    }
    pub fn get_max_notification_queue(&self) -> usize {
        self.max_notification_queue
    }
    pub fn get_reconnect(&self) -> &crate::reconnect::config::ReconnectConfig {
        &self.reconnect
    }
    pub fn get_stale(&self) -> &crate::reconnect::config::StaleConfig {
        &self.stale
    }

    /// Returns the startup parameters to send in the StartupMessage.
    pub fn startup_params(&self) -> Vec<(String, String)> {
        let mut params = vec![
            ("user".to_string(), self.user.clone()),
            (
                "database".to_string(),
                self.database.clone().unwrap_or_else(|| self.user.clone()),
            ),
            ("client_encoding".to_string(), "UTF8".to_string()),
        ];
        if let Some(ref app_name) = self.application_name {
            params.push(("application_name".to_string(), app_name.clone()));
        }
        if let Some(timeout) = self.statement_timeout {
            // PostgreSQL treats `0ms` as "disable statement timeout".
            // Never round a positive sub-millisecond duration down to 0ms.
            let ms = if timeout.is_zero() {
                0
            } else {
                timeout.as_millis().max(1)
            };
            params.push(("statement_timeout".to_string(), format!("{ms}ms")));
        }
        for (k, v) in &self.options {
            params.push((k.clone(), v.clone()));
        }
        params
    }

    // -----------------------------------------------------------------------
    // Parsing
    // -----------------------------------------------------------------------

    /// Parse a PostgreSQL connection URI.
    ///
    /// Supported format:
    /// ```text
    /// postgresql://[user[:password]@][host][:port][/dbname][?param1=value1&...]
    /// ```
    #[must_use = "config parsing errors should be checked"]
    pub fn from_uri(uri: &str) -> Result<Self, ConfigError> {
        let url = url::Url::parse(uri)
            .map_err(|e| ConfigError::ParseError(format!("invalid URI: {e}")))?;

        if url.scheme() != "postgresql" && url.scheme() != "postgres" {
            return Err(ConfigError::ParseError(format!(
                "expected scheme 'postgresql' or 'postgres', got '{}'",
                url.scheme()
            )));
        }

        let mut config = Config::new();

        // Host (strip IPv6 literal brackets so `[::1]` becomes `::1` for DNS/TLS/sockets)
        if let Some(raw_host) = url.host_str() {
            let host = raw_host
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(raw_host);
            if !host.is_empty() {
                config.host = percent_decode(host)?;
            }
        }

        // Port
        config.port = url.port().unwrap_or(5432);

        // User / Password (percent-decoded per RFC 3986 / libpq URI rules)
        if let Some(raw_password) = url.password() {
            config.password = Some(percent_decode(raw_password)?);
        }
        if !url.username().is_empty() {
            config.user = percent_decode(url.username())?;
        }

        // Database (path without leading slash, percent-decoded)
        let path = url.path();
        if path.len() > 1 {
            config.database = Some(percent_decode(&path[1..])?);
        }

        // Query parameters (url::Url::query_pairs already percent-decodes keys and values)
        for (key, value) in url.query_pairs() {
            apply_connection_param(&mut config, key.as_ref(), value.as_ref())?;
        }

        Ok(config)
    }

    /// Parse a key-value connection string.
    ///
    /// Format:
    /// ```text
    /// host=localhost port=5432 dbname=mydb user=myuser password=secret sslmode=require
    /// ```
    ///
    /// Values containing spaces may be wrapped in single quotes:
    /// ```text
    /// host='my host' user=postgres
    /// ```
    #[must_use = "config parsing errors should be checked"]
    pub fn from_key_value(s: &str) -> Result<Self, ConfigError> {
        let mut config = Config::new();

        // Simple tokenizer that respects single-quoted values.
        let tokens = tokenize_key_value(s)?;

        for token in tokens {
            let mut parts = token.splitn(2, '=');
            let key = parts
                .next()
                .ok_or_else(|| ConfigError::ParseError("empty key".into()))?;
            let value = parts
                .next()
                .ok_or_else(|| ConfigError::ParseError(format!("missing value for {key}")))?;
            // Unquote if wrapped in single quotes
            let value = value
                .strip_prefix('\'')
                .and_then(|s| s.strip_suffix('\''))
                .unwrap_or(value);

            apply_connection_param(&mut config, key, value)?;
        }

        Ok(config)
    }

    /// Build a configuration from standard PostgreSQL environment variables.
    ///
    /// Variables: `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`,
    /// `PGSSLMODE`, `PGSSLROOTCERT`, `PGSSLCERT`, `PGSSLKEY`,
    /// `PGSSLROOTCERT_PEM`, `PGSSLCERT_PEM`, `PGSSLKEY_PEM`,
    /// `PGCHANNELBINDING`, `PGREQUIREAUTH`, `PGTARGETSESSIONATTRS`,
    /// `PGCONNECT_TIMEOUT`, `PGAPPNAME`.
    ///
    /// On sandboxed WASI targets without filesystem preopens, use the inline
    /// `PGSSLROOTCERT_PEM`, `PGSSLCERT_PEM`, and `PGSSLKEY_PEM` variables (or
    /// [`Config::ca_cert`], [`Config::client_cert`], and [`Config::client_key`]).
    #[must_use = "config parsing errors should be checked"]
    pub fn from_env() -> Result<Self, ConfigError> {
        let mut config = Config::new();

        if let Ok(v) = std::env::var("PGHOST") {
            config.host = v;
        }
        if let Ok(v) = std::env::var("PGPORT") {
            config.port = v
                .parse()
                .map_err(|e| ConfigError::InvalidValue(format!("PGPORT: {e}")))?;
        }
        if let Ok(v) = std::env::var("PGDATABASE") {
            config.database = Some(v);
        }
        if let Ok(v) = std::env::var("PGUSER") {
            config.user = v;
        }
        if let Ok(v) = std::env::var("PGPASSWORD") {
            config.password = Some(v);
        }
        if let Ok(v) = std::env::var("PGSSLMODE") {
            config.ssl_mode = SslMode::from_str(&v)
                .map_err(|e| ConfigError::InvalidValue(format!("PGSSLMODE: {e}")))?;
        }
        if let Ok(v) = std::env::var("PGSSLROOTCERT") {
            if !v.is_empty() && !v.eq_ignore_ascii_case("system") {
                config.ca_cert = Some(load_cert_file("PGSSLROOTCERT", &v)?);
            }
        }
        if let Ok(v) = std::env::var("PGSSLCERT") {
            if !v.is_empty() {
                config.client_cert = Some(load_cert_file("PGSSLCERT", &v)?);
            }
        }
        if let Ok(v) = std::env::var("PGSSLKEY") {
            if !v.is_empty() {
                config.client_key = Some(load_cert_file("PGSSLKEY", &v)?);
            }
        }
        if let Ok(v) = std::env::var("PGSSLROOTCERT_PEM") {
            if !v.is_empty() {
                config.ca_cert = Some(v.into_bytes());
            }
        }
        if let Ok(v) = std::env::var("PGSSLCERT_PEM") {
            if !v.is_empty() {
                config.client_cert = Some(v.into_bytes());
            }
        }
        if let Ok(v) = std::env::var("PGSSLKEY_PEM") {
            if !v.is_empty() {
                config.client_key = Some(v.into_bytes());
            }
        }
        if let Ok(v) = std::env::var("PGCHANNELBINDING") {
            config.channel_binding = ChannelBinding::from_str(&v)
                .map_err(|e| ConfigError::InvalidValue(format!("PGCHANNELBINDING: {e}")))?;
        }
        if let Ok(v) = std::env::var("PGREQUIREAUTH") {
            config.require_auth = RequireAuth::from_str(&v)
                .map_err(|e| ConfigError::InvalidValue(format!("PGREQUIREAUTH: {e}")))?;
        }
        if let Ok(v) = std::env::var("PGTARGETSESSIONATTRS") {
            config.target_session_attrs = TargetSessionAttrs::from_str(&v)
                .map_err(|e| ConfigError::InvalidValue(format!("PGTARGETSESSIONATTRS: {e}")))?;
        }
        if let Ok(v) = std::env::var("PGCONNECT_TIMEOUT") {
            if let Ok(secs) = v.parse::<u64>() {
                config.connect_timeout = Some(Duration::from_secs(secs));
            } else {
                return Err(ConfigError::InvalidTimeout {
                    field: "PGCONNECT_TIMEOUT".into(),
                    value: v,
                });
            }
        }
        if let Ok(v) = std::env::var("PGAPPNAME") {
            config.application_name = Some(v);
        }

        crate::reconnect::env::apply_reconnect_env(&mut config.reconnect, &mut config.stale)?;

        Ok(config)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Apply a single connection parameter from either a URI query pair or a key-value token.
fn apply_connection_param(config: &mut Config, key: &str, value: &str) -> Result<(), ConfigError> {
    match key {
        "host" => {
            let host = value
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(value);
            config.host = host.to_string();
        }
        "port" => {
            config.port = value
                .parse()
                .map_err(|e| ConfigError::InvalidValue(format!("invalid port: {e}")))?;
        }
        "user" => config.user = value.to_string(),
        "password" => config.password = Some(value.to_string()),
        "dbname" | "database" => config.database = Some(value.to_string()),
        "application_name" => config.application_name = Some(value.to_string()),
        "sslmode" => {
            config.ssl_mode =
                SslMode::from_str(value).map_err(|e| ConfigError::InvalidValue(e.to_string()))?;
        }
        "sslrootcert" => {
            if value.eq_ignore_ascii_case("system") || value.is_empty() {
                config.ca_cert = None;
            } else {
                config.ca_cert = Some(load_cert_file("sslrootcert", value)?);
            }
        }
        "sslcert" => {
            if value.is_empty() {
                config.client_cert = None;
            } else {
                config.client_cert = Some(load_cert_file("sslcert", value)?);
            }
        }
        "sslkey" => {
            if value.is_empty() {
                config.client_key = None;
            } else {
                config.client_key = Some(load_cert_file("sslkey", value)?);
            }
        }
        "channel_binding" => {
            config.channel_binding = ChannelBinding::from_str(value)?;
        }
        "require_auth" => {
            config.require_auth = RequireAuth::from_str(value)?;
        }
        "connect_timeout" => {
            if let Ok(secs) = value.parse::<u64>() {
                config.connect_timeout = Some(Duration::from_secs(secs));
            } else {
                return Err(ConfigError::InvalidTimeout {
                    field: "connect_timeout".into(),
                    value: value.to_string(),
                });
            }
        }
        "statement_timeout" => {
            if let Ok(ms) = value.parse::<u64>() {
                config.statement_timeout = Some(Duration::from_millis(ms));
            } else {
                return Err(ConfigError::InvalidTimeout {
                    field: "statement_timeout".into(),
                    value: value.to_string(),
                });
            }
        }
        "target_session_attrs" => {
            config.target_session_attrs = TargetSessionAttrs::from_str(value)?;
        }
        "keepalives" => match value.to_lowercase().as_str() {
            "0" | "false" | "off" | "no" => {
                config.keepalive = None;
            }
            "1" | "true" | "on" | "yes" => {
                if config.keepalive.is_none() {
                    config.keepalive = Some(Duration::from_secs(60));
                }
            }
            _ => {
                return Err(ConfigError::InvalidValue(format!(
                    "invalid keepalives value: {value} (expected 0/1 or true/false)"
                )));
            }
        },
        "keepalives_idle" => {
            let secs = value
                .parse::<u64>()
                .map_err(|_| ConfigError::InvalidTimeout {
                    field: "keepalives_idle".into(),
                    value: value.to_string(),
                })?;
            config.keepalive = if secs == 0 {
                None
            } else {
                Some(Duration::from_secs(secs))
            };
        }
        "max_message_size" => {
            let bytes = value.parse::<usize>().map_err(|e| {
                ConfigError::InvalidValue(format!("invalid max_message_size '{value}': {e}"))
            })?;
            config.max_message_size = bytes.max(4096);
        }
        "options" => {
            config
                .options
                .push(("options".to_string(), value.to_string()));
        }
        "reconnect"
        | "reconnect_max_attempts"
        | "reconnect_initial_delay_ms"
        | "reconnect_max_delay_ms"
        | "stale_threshold_secs" => {
            crate::reconnect::env::parse_reconnect_params(
                &mut config.reconnect,
                &mut config.stale,
                key,
                value,
            )
            .map_err(ConfigError::InvalidValue)?;
        }
        _ => {
            return Err(ConfigError::InvalidValue(format!(
                "unknown or unsupported connection parameter: '{key}' (use 'options' or Config::option() for PostgreSQL server parameters)"
            )));
        }
    }
    Ok(())
}

/// Load a PEM/DER certificate or private key file from disk on non-WASI targets.
#[cfg(not(target_os = "wasi"))]
fn load_cert_file(param: &str, path: &str) -> Result<Vec<u8>, ConfigError> {
    std::fs::read(path)
        .map_err(|e| ConfigError::InvalidValue(format!("failed to read {param} '{path}': {e}")))
}

#[cfg(target_os = "wasi")]
fn load_cert_file(param: &str, path: &str) -> Result<Vec<u8>, ConfigError> {
    Err(ConfigError::InvalidValue(format!(
        "loading {param} from filesystem path '{path}' is not supported on WASI; pass certificate bytes via Config::ca_cert/client_cert/client_key or PGSSLROOTCERT_PEM/PGSSLCERT_PEM/PGSSLKEY_PEM"
    )))
}

/// Percent-decode an RFC 3986 URI component (`%XX` -> byte).
fn percent_decode(input: &str) -> Result<String, ConfigError> {
    if !input.as_bytes().contains(&b'%') {
        return Ok(input.to_string());
    }

    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(ConfigError::ParseError(format!(
                    "truncated percent-encoding in URI component: '{input}'"
                )));
            }
            let hi = hex_nibble(bytes[i + 1]).ok_or_else(|| {
                ConfigError::ParseError(format!("invalid hex digit in percent-encoding: '{input}'"))
            })?;
            let lo = hex_nibble(bytes[i + 2]).ok_or_else(|| {
                ConfigError::ParseError(format!("invalid hex digit in percent-encoding: '{input}'"))
            })?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }

    String::from_utf8(out).map_err(|e| {
        ConfigError::ParseError(format!(
            "percent-decoded URI component is not valid UTF-8: {e}"
        ))
    })
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Tokenize a key-value string, respecting single-quoted values.
fn tokenize_key_value(s: &str) -> Result<Vec<String>, ConfigError> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_quote = false;
    let chars = s.chars();

    for ch in chars {
        if ch == '\'' {
            in_quote = !in_quote;
            current.push(ch);
        } else if ch.is_whitespace() && !in_quote {
            if !current.is_empty() {
                tokens.push(current.clone());
                current.clear();
            }
        } else {
            current.push(ch);
        }
    }

    if in_quote {
        return Err(ConfigError::ParseError(
            "unclosed single quote in connection string".into(),
        ));
    }

    if !current.is_empty() {
        tokens.push(current);
    }

    Ok(tokens)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_builder() {
        let config = Config::new()
            .host("my-host")
            .port(15432)
            .user("my-user")
            .password("secret")
            .database("my-db")
            .ssl_mode(SslMode::Require)
            .connect_timeout(Duration::from_secs(10))
            .application_name("test-app")
            .channel_binding(ChannelBinding::Require)
            .require_auth(RequireAuth::ScramSha256)
            .max_message_size(32 * 1024 * 1024);

        assert_eq!(config.get_host(), "my-host");
        assert_eq!(config.get_port(), 15432);
        assert_eq!(config.get_user(), "my-user");
        assert_eq!(config.get_password(), Some("secret"));
        assert_eq!(config.get_database(), Some("my-db"));
        assert_eq!(config.get_ssl_mode(), SslMode::Require);
        assert_eq!(config.get_connect_timeout(), Some(Duration::from_secs(10)));
        assert_eq!(config.get_application_name(), Some("test-app"));
        assert_eq!(config.get_channel_binding(), ChannelBinding::Require);
        assert_eq!(config.get_require_auth(), RequireAuth::ScramSha256);
        assert_eq!(config.get_max_message_size(), 32 * 1024 * 1024);
    }

    #[test]
    fn test_config_debug_redacts_secrets() {
        let config = Config::new()
            .user("alice")
            .password("super_secret_pw_123")
            .client_key(b"PRIVATE KEY MATERIAL".to_vec());

        let debug = format!("{config:?}");
        assert!(!debug.contains("super_secret_pw_123"));
        assert!(!debug.contains("PRIVATE KEY MATERIAL"));
        assert!(debug.contains("[REDACTED]"));
    }

    #[test]
    fn test_config_startup_params() {
        let config = Config::new()
            .user("postgres")
            .database("test")
            .application_name("my-app");

        let params = config.startup_params();
        assert!(params.iter().any(|(k, v)| k == "user" && v == "postgres"));
        assert!(params.iter().any(|(k, v)| k == "database" && v == "test"));
        assert!(params
            .iter()
            .any(|(k, v)| k == "client_encoding" && v == "UTF8"));
        assert!(params
            .iter()
            .any(|(k, v)| k == "application_name" && v == "my-app"));
    }

    #[test]
    fn test_statement_timeout_sub_millisecond_clamps_to_1ms() {
        let config = Config::new().statement_timeout(Duration::from_micros(500));
        let params = config.startup_params();
        assert!(params
            .iter()
            .any(|(k, v)| k == "statement_timeout" && v == "1ms"));

        let zero_config = Config::new().statement_timeout(Duration::ZERO);
        let zero_params = zero_config.startup_params();
        assert!(zero_params
            .iter()
            .any(|(k, v)| k == "statement_timeout" && v == "0ms"));
    }

    #[test]
    fn test_parse_uri_basic() {
        let config =
            Config::from_uri("postgresql://user:pass@host:1234/db?sslmode=require").unwrap();
        assert_eq!(config.get_host(), "host");
        assert_eq!(config.get_port(), 1234);
        assert_eq!(config.get_user(), "user");
        assert_eq!(config.get_password(), Some("pass"));
        assert_eq!(config.get_database(), Some("db"));
        assert_eq!(config.get_ssl_mode(), SslMode::Require);
    }

    #[test]
    fn test_parse_uri_percent_decoding_and_ipv6() {
        let config = Config::from_uri(
            "postgres://user%20name:p%40ss%3Aw0rd@[::1]:5433/my%2Fdb?channel_binding=require&require_auth=scram-sha-256&keepalives=1&keepalives_idle=30",
        )
        .unwrap();
        assert_eq!(config.get_user(), "user name");
        assert_eq!(config.get_password(), Some("p@ss:w0rd"));
        assert_eq!(config.get_host(), "::1");
        assert_eq!(config.get_port(), 5433);
        assert_eq!(config.get_database(), Some("my/db"));
        assert_eq!(config.get_channel_binding(), ChannelBinding::Require);
        assert_eq!(config.get_require_auth(), RequireAuth::ScramSha256);
        assert_eq!(config.get_keepalive(), Some(Duration::from_secs(30)));
    }

    #[test]
    fn test_parse_uri_unknown_param_rejected() {
        let err = Config::from_uri("postgresql://user@host/db?bogus_param=123").unwrap_err();
        assert!(matches!(err, ConfigError::InvalidValue(_)));
        assert!(err.to_string().contains("bogus_param"));
    }

    #[test]
    fn test_parse_uri_password_and_options_query_params() {
        let config = Config::from_uri(
            "postgresql://user@host/db?password=from_query&options=-c%20timezone%3DUTC",
        )
        .unwrap();
        assert_eq!(config.get_password(), Some("from_query"));
        assert!(config
            .startup_params()
            .iter()
            .any(|(k, v)| k == "options" && v == "-c timezone=UTC"));
    }

    #[test]
    fn test_parse_uri_defaults() {
        let config = Config::from_uri("postgresql://localhost").unwrap();
        assert_eq!(config.get_host(), "localhost");
        assert_eq!(config.get_port(), 5432);
        assert_eq!(config.get_user(), "postgres"); // default
    }

    #[test]
    fn test_default_ssl_mode_is_verify_full_when_tls_enabled() {
        let config = Config::new();
        #[cfg(feature = "tls")]
        assert_eq!(config.get_ssl_mode(), SslMode::VerifyFull);
        #[cfg(not(feature = "tls"))]
        assert_eq!(config.get_ssl_mode(), SslMode::Disable);
    }

    #[test]
    fn test_use_tls_false_forces_sslmode_disable() {
        let config = Config::new().ssl_mode(SslMode::Require).use_tls(false);
        assert_eq!(config.get_ssl_mode(), SslMode::Disable);
        assert!(!config.get_use_tls());
    }

    #[test]
    fn test_ssl_mode_disable_reports_use_tls_false() {
        let config = Config::new().ssl_mode(SslMode::Disable);
        assert!(!config.get_use_tls());
    }

    #[test]
    fn test_parse_key_value() {
        let config = Config::from_key_value(
            "host=myhost port=5433 user=u password=p dbname=d sslmode=disable",
        )
        .unwrap();
        assert_eq!(config.get_host(), "myhost");
        assert_eq!(config.get_port(), 5433);
        assert_eq!(config.get_user(), "u");
        assert_eq!(config.get_password(), Some("p"));
        assert_eq!(config.get_database(), Some("d"));
        assert_eq!(config.get_ssl_mode(), SslMode::Disable);
    }

    #[test]
    fn test_parse_key_value_quoted() {
        let config = Config::from_key_value("host='my host' user=u").unwrap();
        assert_eq!(config.get_host(), "my host");
    }

    #[test]
    fn test_target_session_attrs_roundtrip() {
        assert_eq!(
            TargetSessionAttrs::from_str("read-write").unwrap(),
            TargetSessionAttrs::ReadWrite
        );
        assert_eq!(
            TargetSessionAttrs::from_str("read-only").unwrap(),
            TargetSessionAttrs::ReadOnly
        );
        assert!(TargetSessionAttrs::from_str("bogus").is_err());
    }

    #[test]
    fn test_channel_binding_and_require_auth_roundtrip() {
        assert_eq!(
            ChannelBinding::from_str("disable").unwrap(),
            ChannelBinding::Disable
        );
        assert_eq!(
            ChannelBinding::from_str("prefer").unwrap(),
            ChannelBinding::Prefer
        );
        assert_eq!(
            ChannelBinding::from_str("require").unwrap(),
            ChannelBinding::Require
        );
        assert!(ChannelBinding::from_str("invalid").is_err());

        assert_eq!(RequireAuth::from_str("any").unwrap(), RequireAuth::Any);
        assert_eq!(
            RequireAuth::from_str("password").unwrap(),
            RequireAuth::Password
        );
        assert_eq!(RequireAuth::from_str("md5").unwrap(), RequireAuth::Md5);
        assert_eq!(
            RequireAuth::from_str("scram-sha-256").unwrap(),
            RequireAuth::ScramSha256
        );
        assert_eq!(RequireAuth::from_str("none").unwrap(), RequireAuth::None);
        assert!(RequireAuth::from_str("kerberos").is_err());
    }

    #[test]
    fn test_reconnect_config() {
        let config = Config::new()
            .enable_reconnect()
            .max_reconnect_attempts(5)
            .stale_threshold(std::time::Duration::from_secs(60));

        assert!(config.get_reconnect().enabled);
        assert_eq!(config.get_reconnect().max_attempts, 5);
        assert_eq!(
            config.get_stale().stale_threshold,
            std::time::Duration::from_secs(60)
        );
    }

    #[test]
    fn test_reconnect_from_uri() {
        let config = Config::from_uri(
            "postgresql://user@host/db?reconnect=true&reconnect_max_attempts=5&stale_threshold_secs=60",
        )
        .unwrap();
        assert!(config.get_reconnect().enabled);
        assert_eq!(config.get_reconnect().max_attempts, 5);
        assert_eq!(
            config.get_stale().stale_threshold,
            std::time::Duration::from_secs(60)
        );
    }

    #[test]
    fn test_invalid_connect_timeout_in_uri_is_rejected() {
        let err = Config::from_uri("postgresql://user@host/db?connect_timeout=abc").unwrap_err();
        assert!(matches!(err, ConfigError::InvalidTimeout { .. }));
    }

    #[test]
    fn test_invalid_connect_timeout_in_key_value_is_rejected() {
        let err = Config::from_key_value("host=localhost connect_timeout=abc").unwrap_err();
        assert!(matches!(err, ConfigError::InvalidTimeout { .. }));
    }

    #[test]
    fn test_invalid_reconnect_param_in_uri_is_rejected() {
        let err = Config::from_uri("postgresql://user@host/db?reconnect=maybe").unwrap_err();
        assert!(matches!(err, ConfigError::InvalidValue(_)));
        assert!(err.to_string().contains("invalid value for 'reconnect'"));
    }

    #[test]
    fn test_invalid_reconnect_param_in_key_value_is_rejected() {
        let err = Config::from_key_value("host=localhost reconnect_max_attempts=nope").unwrap_err();
        assert!(matches!(err, ConfigError::InvalidValue(_)));
        assert!(err
            .to_string()
            .contains("invalid value for 'reconnect_max_attempts'"));
    }

    #[test]
    fn test_invalid_reconnect_env_param_is_rejected() {
        let _guard = crate::reconnect::env::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        std::env::set_var("PGRECONNECT_ATTEMPTS", "nope");

        let err = Config::from_env().unwrap_err();
        std::env::remove_var("PGRECONNECT_ATTEMPTS");

        assert!(matches!(err, ConfigError::InvalidValue(_)));
        assert!(err
            .to_string()
            .contains("PGRECONNECT_ATTEMPTS: expected integer"));
    }

    #[test]
    fn test_inline_pem_env_vars_in_from_env() {
        let _guard = crate::reconnect::env::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        std::env::set_var(
            "PGSSLROOTCERT_PEM",
            "-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----",
        );
        std::env::set_var(
            "PGSSLCERT_PEM",
            "-----BEGIN CERTIFICATE-----\nCLIENT\n-----END CERTIFICATE-----",
        );
        std::env::set_var(
            "PGSSLKEY_PEM",
            "-----BEGIN PRIVATE KEY-----\nSECRET\n-----END PRIVATE KEY-----",
        );

        let config = Config::from_env().unwrap();

        std::env::remove_var("PGSSLROOTCERT_PEM");
        std::env::remove_var("PGSSLCERT_PEM");
        std::env::remove_var("PGSSLKEY_PEM");

        assert!(config
            .get_ca_cert()
            .unwrap()
            .starts_with(b"-----BEGIN CERTIFICATE-----"));
        assert!(config
            .get_client_cert()
            .unwrap()
            .starts_with(b"-----BEGIN CERTIFICATE-----"));
        assert!(config
            .get_client_key()
            .unwrap()
            .starts_with(b"-----BEGIN PRIVATE KEY-----"));

        // Ensure client_key stays redacted in Debug output.
        let debug = format!("{config:?}");
        assert!(!debug.contains("SECRET"));
        assert!(debug.contains("[REDACTED]"));
    }
}

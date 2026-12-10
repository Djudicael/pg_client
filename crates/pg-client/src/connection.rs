//! PostgreSQL connection management.
//!
//! This module defines the `Connection` struct which represents a connection to a PostgreSQL server.
//! It handles the connection lifecycle, authentication, protocol state, and graceful close.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::protocol::{BackendMessage, FrontendMessage, TransactionStatus};

use crate::auth::{self, ServerParams};
use crate::config::{Config, TargetSessionAttrs};
use crate::ensure_random_available;
use crate::error::{Error, PgError, Result};
use crate::notification::Notification;
use crate::query::{Notice, NoticeHandler, StatementCache};
use crate::transport::{
    AsyncTransport, BufferedTransport, ClientTransport, PgTransport, SslMode, TlsConfig,
};

#[cfg(feature = "tracing")]
use crate::tracing_ext::{TARGET_CONNECTION, TARGET_NOTIFICATION, TARGET_RECONNECT};

/// Default per-connection prepared statement LRU cache capacity.
const DEFAULT_STATEMENT_CACHE_CAPACITY: usize = 64;

/// Process-global monotonic connection ID generator so prepared statements can
/// be bound to the exact connection that prepared them.
static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) fn next_connection_id() -> u64 {
    NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed)
}

// ---------------------------------------------------------------------------
// Connection state machine
// ---------------------------------------------------------------------------

/// Internal state of a PostgreSQL connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConnectionState {
    /// Initial state before any network activity.
    Disconnected,
    /// TCP/TLS handshake in progress.
    Connecting,
    /// Startup message sent, waiting for Authentication* or ReadyForQuery.
    StartingUp,
    /// Authentication challenge/response exchange in progress.
    Authenticating,
    /// ReadyForQuery received; connection is idle and can accept commands.
    Idle,
    /// A simple query is in flight.
    ActiveSimpleQuery,
    /// An extended query is in flight.
    ActiveExtendedQuery,
    /// A COPY IN operation is in progress.
    CopyIn,
    /// A COPY OUT operation is in progress.
    CopyOut,
    /// A row stream is active and borrowing the connection.
    Streaming,
    /// Connection is being closed gracefully.
    Closing,
    /// Connection is closed or unusable due to error.
    Closed,
}

impl ConnectionState {
    /// Returns `true` if the connection is in a state where queries may be sent.
    pub fn is_idle(self) -> bool {
        matches!(self, ConnectionState::Idle)
    }

    /// Returns `true` if the connection is fully closed.
    pub fn is_closed(self) -> bool {
        matches!(self, ConnectionState::Closed)
    }
}

// ---------------------------------------------------------------------------
// Connection
// ---------------------------------------------------------------------------

/// A connection to a PostgreSQL server.
///
/// The connection is established when `Connection::connect` is called and is closed when the
/// connection is dropped. The connection can be used to execute queries and manage transactions.
pub struct Connection {
    pub(crate) connection_id: u64,
    pub(crate) transport: PgTransport<ClientTransport>,
    pub(crate) codec: auth::Codec,
    pub(crate) server_params: ServerParams,
    pub(crate) state: ConnectionState,
    pub(crate) config: Config,
    pub(crate) transaction_status: TransactionStatus,
    pub(crate) notification_queue: VecDeque<Notification>,
    pub(crate) notice_handler: Option<NoticeHandler>,
    /// Whether the connection needs recovery (e.g., a RowStream was dropped
    /// before being fully consumed).
    pub(crate) needs_recovery: bool,
    /// Whether an uncommitted `Transaction` or cursor-owned transaction was
    /// dropped and must be rolled back before the next operation.
    pub(crate) needs_rollback: bool,
    /// Named portals abandoned inside a user transaction that must be closed
    /// before the next operation.
    pub(crate) pending_close_portals: Vec<String>,
    /// Per-connection LRU prepared statement cache.
    pub(crate) statement_cache: StatementCache,
    /// Health and reconnection state.
    pub(crate) health: crate::reconnect::session::ConnectionHealth,
    /// Session state tracking for reconnection.
    pub(crate) session_state: crate::reconnect::session::SessionState,
}

impl Connection {
    // =======================================================================
    // Connection establishment
    // =======================================================================

    /// Establishes a new connection to the PostgreSQL server using the given configuration.
    ///
    /// This method performs the following steps:
    /// 1. Resolves the host and port to a TCP address.
    /// 2. Establishes a TCP connection (with optional TLS).
    /// 3. Performs the PostgreSQL startup handshake.
    /// 4. Authenticates with the server.
    /// 5. Collects server parameters until `ReadyForQuery`.
    /// 6. Enforces `target_session_attrs` if configured.
    #[must_use = "connection errors should be checked"]
    pub async fn connect(config: &Config) -> Result<Self> {
        #[cfg(feature = "tracing")]
        {
            use tracing::Instrument;
            let span = tracing::info_span!(
                target: TARGET_CONNECTION,
                "connect",
                host = %config.get_host(),
                port = config.get_port(),
                database = ?config.get_database(),
                user = %config.get_user(),
            );
            Self::connect_inner(config).instrument(span).await
        }
        #[cfg(not(feature = "tracing"))]
        {
            Self::connect_inner(config).await
        }
    }

    async fn connect_inner(config: &Config) -> Result<Self> {
        ensure_random_available()?;

        let mut transport = build_pg_transport(config).await?;
        let mut codec = auth::Codec::with_max_buffered_bytes(config.get_max_message_size());

        // Send StartupMessage
        #[cfg(feature = "tracing")]
        tracing::debug!(target: TARGET_CONNECTION, "Sending startup message");
        let startup = crate::protocol::FrontendMessage::Startup {
            params: config.startup_params(),
        };
        codec
            .send(&mut transport, &startup)
            .await
            .map_err(Error::from)?;

        // Authenticate
        let server_params = auth::authenticate(&mut transport, &mut codec, config)
            .await
            .map_err(Error::from)?;

        #[cfg(feature = "tracing")]
        tracing::info!(
            target: TARGET_CONNECTION,
            server_version = %server_params.server_version,
            process_id = server_params.process_id,
            "Connection established successfully"
        );

        let mut conn = Self {
            connection_id: next_connection_id(),
            transport,
            codec,
            server_params,
            state: ConnectionState::Idle,
            config: config.clone(),
            transaction_status: TransactionStatus::Idle,
            notification_queue: VecDeque::new(),
            notice_handler: None,
            needs_recovery: false,
            needs_rollback: false,
            pending_close_portals: Vec::new(),
            statement_cache: StatementCache::new(DEFAULT_STATEMENT_CACHE_CAPACITY),
            health: crate::reconnect::session::ConnectionHealth::new(),
            session_state: crate::reconnect::session::SessionState::new(),
        };

        // Enforce target_session_attrs if requested.
        let target_attrs = config.get_target_session_attrs();
        if target_attrs != TargetSessionAttrs::Any {
            let is_read_only = match conn.query_one("SHOW transaction_read_only").await {
                Ok(Some(row)) => row
                    .get::<String>(0)
                    .map(|v| v.eq_ignore_ascii_case("on"))
                    .unwrap_or(false),
                Ok(None) => false,
                Err(e) => {
                    conn.abort().await;
                    return Err(e);
                }
            };

            match (target_attrs, is_read_only) {
                (TargetSessionAttrs::ReadWrite, true) => {
                    let _ = conn.close().await;
                    return Err(PgError::Config(
                        "server session is read-only, but target_session_attrs=read-write was requested".into(),
                    ));
                }
                (TargetSessionAttrs::ReadOnly, false) => {
                    let _ = conn.close().await;
                    return Err(PgError::Config(
                        "server session is read-write, but target_session_attrs=read-only was requested".into(),
                    ));
                }
                _ => {}
            }
        }

        Ok(conn)
    }

    /// Connect with automatic retry using the given retry policy.
    ///
    /// Only retries transient transport/server-startup failures; permanent
    /// errors (wrong password, TLS verification failure, invalid config) fail
    /// immediately without retrying.
    #[must_use = "connection errors should be checked"]
    pub async fn connect_with_retry(
        config: &Config,
        retry_policy: &crate::reconnect::RetryPolicy,
    ) -> Result<Self> {
        retry_policy
            .retry_if(|| Self::connect(config), |e| e.is_connect_retryable())
            .await
    }

    /// Convenience: connect from a connection string (URI or key-value format).
    #[must_use = "connection errors should be checked"]
    pub async fn connect_str(s: &str) -> Result<Self> {
        let config = match Config::from_uri(s) {
            Ok(c) => c,
            Err(uri_err) => match Config::from_key_value(s) {
                Ok(c) => c,
                Err(kv_err) => {
                    return Err(PgError::Config(format!(
                        "could not parse connection string as URI ({uri_err}) or key=value format ({kv_err})"
                    )));
                }
            },
        };
        Self::connect(&config).await
    }

    // =======================================================================
    // Wire I/O helpers (automatically mark connection broken on fatal I/O)
    // =======================================================================

    pub(crate) async fn read_msg(&mut self) -> Result<BackendMessage> {
        match self.codec.read_message(&mut self.transport).await {
            Ok(msg) => Ok(msg),
            Err(e) => {
                let err: PgError = e.into();
                self.mark_broken_if_needed(&err);
                Err(err)
            }
        }
    }

    pub(crate) async fn send_msg(&mut self, msg: &FrontendMessage) -> Result<()> {
        match self.codec.send(&mut self.transport, msg).await {
            Ok(()) => Ok(()),
            Err(e) => {
                let err: PgError = e.into();
                self.mark_broken_if_needed(&err);
                Err(err)
            }
        }
    }

    pub(crate) async fn write_msg(&mut self, msg: &FrontendMessage) -> Result<()> {
        match self.codec.encode_and_write(&mut self.transport, msg).await {
            Ok(()) => Ok(()),
            Err(e) => {
                let err: PgError = e.into();
                self.mark_broken_if_needed(&err);
                Err(err)
            }
        }
    }

    pub(crate) async fn flush_transport(&mut self) -> Result<()> {
        match self.transport.flush().await {
            Ok(()) => Ok(()),
            Err(e) => {
                let err = PgError::Transport(e);
                self.mark_broken_if_needed(&err);
                Err(err)
            }
        }
    }

    pub(crate) fn mark_broken_if_needed(&mut self, err: &PgError) {
        if err.is_connection_broken() {
            self.health.mark_broken();
            self.state = ConnectionState::Closed;
        }
    }

    pub(crate) fn on_ready_for_query(&mut self, status: TransactionStatus) {
        self.transaction_status = status;
        self.session_state
            .set_in_transaction(status != TransactionStatus::Idle);
        self.state = ConnectionState::Idle;
        self.health.mark_alive();
    }

    pub(crate) fn push_notification(&mut self, notification: Notification) {
        let limit = self.config.get_max_notification_queue();
        if self.notification_queue.len() >= limit {
            self.notification_queue.pop_front();
            #[cfg(feature = "tracing")]
            tracing::warn!(
                target: TARGET_NOTIFICATION,
                limit = limit,
                "Notification queue full; dropping oldest notification"
            );
        }
        self.notification_queue.push_back(notification);
    }

    /// Ensure the connection is ready for a new command:
    /// 1. Rejects closed connections.
    /// 2. Drains unread stream messages if `needs_recovery` is set.
    /// 3. Closes any named portals abandoned inside a user transaction.
    /// 4. Rolls back any dropped uncommitted transaction / cursor-owned transaction.
    pub(crate) async fn ensure_ready(&mut self) -> Result<()> {
        if self.is_closed() {
            return Err(PgError::ConnectionClosed);
        }
        if self.needs_recovery {
            self.recover().await?;
        }
        if !self.pending_close_portals.is_empty() {
            let portals = std::mem::take(&mut self.pending_close_portals);
            for portal in portals {
                self.close_portal_by_name(&portal).await?;
            }
        }
        if self.needs_rollback {
            self.needs_rollback = false;
            if self.transaction_status != TransactionStatus::Idle {
                self.rollback_internal().await?;
            }
        }
        Ok(())
    }

    /// Close a named portal on the server without triggering `ensure_ready`.
    pub(crate) async fn close_portal_by_name(&mut self, portal_name: &str) -> Result<()> {
        self.transition(ConnectionState::ActiveExtendedQuery)?;
        self.write_msg(&FrontendMessage::Close {
            variant: b'P',
            name: portal_name.to_string(),
        })
        .await?;
        self.write_msg(&FrontendMessage::Sync).await?;
        self.flush_transport().await?;

        loop {
            let msg = self.read_msg().await?;
            if self.handle_async_message(&msg) {
                continue;
            }
            match msg {
                BackendMessage::CloseComplete => {}
                BackendMessage::ReadyForQuery(body) => {
                    let status = TransactionStatus::from_u8(body.status())
                        .unwrap_or(TransactionStatus::Idle);
                    self.on_ready_for_query(status);
                    break;
                }
                BackendMessage::ErrorResponse(body) => {
                    let server_err =
                        crate::error::PgServerError::from_error_body(&body).map_err(PgError::Io)?;
                    self.read_until_ready().await?;
                    let err = PgError::Server(Box::new(server_err));
                    self.mark_broken_if_needed(&err);
                    return Err(err);
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Send a `ROLLBACK` simple query without triggering `ensure_ready`.
    pub(crate) async fn rollback_internal(&mut self) -> Result<()> {
        self.transition(ConnectionState::ActiveSimpleQuery)?;
        self.send_msg(&FrontendMessage::Query {
            sql: "ROLLBACK".to_string(),
        })
        .await?;
        self.read_until_ready().await
    }

    // =======================================================================
    // Accessors
    // =======================================================================

    /// Returns a reference to the configuration used for this connection.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Returns the maximum buffered backend message size in bytes.
    pub fn max_message_size(&self) -> usize {
        self.codec.max_buffered_bytes()
    }

    /// Updates the maximum buffered backend message size in bytes at runtime.
    pub fn set_max_message_size(&mut self, bytes: usize) {
        let clamped = bytes.max(4096);
        self.config.max_message_size = clamped;
        self.codec.set_max_buffered_bytes(clamped);
    }

    pub(crate) fn build_listen_sql(channel: &str) -> String {
        format!("LISTEN {}", crate::transaction::quote_identifier(channel))
    }

    pub(crate) fn build_unlisten_sql(channel: &str) -> String {
        format!("UNLISTEN {}", crate::transaction::quote_identifier(channel))
    }

    /// Set a runtime parameter on the server using parameterized `set_config($1, $2, false)`.
    ///
    /// Preserves all characters verbatim (including backslashes and quotes) and
    /// tracks the change in [`SessionState`] for automatic re-application on reconnection.
    #[must_use = "set_param errors should be checked"]
    pub async fn set_param(&mut self, key: &str, value: &str) -> Result<()> {
        self.execute_params("SELECT set_config($1, $2, false)", &[&key, &value])
            .await?;
        self.session_state.track_set_guc(key, value);
        Ok(())
    }

    /// Register opaque initialization SQL to replay after a reconnect.
    ///
    /// This is intended for idempotent baseline session setup such as pool-level
    /// `after_connect` hooks. The SQL is replayed before tracked session state
    /// (for example, `set_param()` changes) is rebuilt, so later runtime
    /// overrides still win.
    pub fn set_reconnect_init_sql(&mut self, sql: impl Into<String>) {
        self.session_state.set_reconnect_init_sql(sql);
    }

    /// Clear any previously registered reconnect initialization SQL.
    pub fn clear_reconnect_init_sql(&mut self) {
        self.session_state.clear_reconnect_init_sql();
    }

    /// Return the registered reconnect initialization SQL, if any.
    pub fn reconnect_init_sql(&self) -> Option<&str> {
        self.session_state.reconnect_init_sql()
    }

    /// Returns the current connection state.
    pub fn state(&self) -> ConnectionState {
        self.state
    }

    /// Returns whether the connection is closed or unusable.
    pub fn is_closed(&self) -> bool {
        self.state.is_closed()
    }

    /// Returns whether the connection is idle and ready to accept commands.
    pub fn is_idle(&self) -> bool {
        self.state.is_idle()
    }

    /// Returns the server parameters collected during connection startup.
    pub fn server_params(&self) -> &ServerParams {
        &self.server_params
    }

    /// Returns the server version string (e.g. "16.0").
    pub fn server_version(&self) -> &str {
        &self.server_params.server_version
    }

    /// Returns the backend process ID.
    pub fn process_id(&self) -> i32 {
        self.server_params.process_id
    }

    /// Returns the secret key (used for cancel requests).
    pub fn secret_key(&self) -> i32 {
        self.server_params.secret_key
    }

    /// Returns the current transaction status.
    pub fn transaction_status(&self) -> TransactionStatus {
        self.transaction_status
    }

    /// Takes any queued notifications, leaving the queue empty.
    pub fn drain_notifications(&mut self) -> Vec<Notification> {
        self.notification_queue.drain(..).collect()
    }

    /// Get a cancellation token for this connection.
    ///
    /// Propagates host, port, process ID, secret key, and TLS configuration
    /// (including custom CA and mTLS credentials).
    pub fn cancel_token(&self) -> crate::cancel::CancelToken {
        crate::cancel::CancelToken {
            host: self.config.host.clone(),
            port: self.config.port,
            process_id: self.server_params.process_id,
            secret_key: self.server_params.secret_key,
            ssl_mode: self.config.ssl_mode,
            accept_invalid_certs: self.config.accept_invalid_certs,
            ca_cert: self.config.ca_cert.clone(),
            client_cert: self.config.client_cert.clone(),
            client_key: self.config.client_key.clone(),
            #[cfg(feature = "tls")]
            crypto_provider: self.config.crypto_provider.clone(),
        }
    }

    /// Set a handler that will be called for every server notice.
    ///
    /// The previous handler (if any) is replaced.
    pub fn set_notice_handler(&mut self, handler: NoticeHandler) {
        self.notice_handler = Some(handler);
    }

    /// Remove the current notice handler.
    pub fn clear_notice_handler(&mut self) {
        self.notice_handler = None;
    }

    /// Returns true if the connection is using TLS.
    pub fn is_tls(&self) -> bool {
        #[cfg(feature = "tls")]
        {
            matches!(self.transport, crate::transport::PgTransport::Tls(_))
        }
        #[cfg(not(feature = "tls"))]
        {
            false
        }
    }

    /// Get TLS info if the connection is encrypted.
    ///
    /// Returns `None` if the connection is not using TLS.
    #[cfg(feature = "tls")]
    pub fn tls_info(&self) -> Option<crate::transport::TlsInfo> {
        self.transport.tls_info()
    }

    /// Check if the connection is still alive by sending a simple query.
    #[must_use = "ping errors should be checked"]
    pub async fn ping(&mut self) -> Result<()> {
        self.execute("SELECT 1").await?;
        self.health.mark_alive();
        Ok(())
    }

    /// Check connection state without sending a query.
    /// Examines the transport health and protocol state.
    pub fn is_healthy(&self) -> bool {
        !self.is_closed()
            && self.health.is_alive()
            && self.state == ConnectionState::Idle
            && !self.needs_recovery
            && !self.needs_rollback
            && self.transaction_status != TransactionStatus::Failed
    }

    /// Returns `true` if the connection is clean and safe to return to a pool
    /// synchronously (idle protocol state, no open or failed transaction, no
    /// pending recovery/rollback/portal cleanup, and healthy transport).
    #[cfg_attr(not(feature = "pool"), allow(dead_code))]
    pub(crate) fn is_clean_for_pool(&self) -> bool {
        self.is_healthy()
            && self.transaction_status == TransactionStatus::Idle
            && self.pending_close_portals.is_empty()
    }

    /// Reset the connection state (drain recovery, roll back open/failed
    /// transaction, discard temp objects/session state, clear caches).
    #[must_use = "reset errors should be checked"]
    pub async fn reset(&mut self) -> Result<()> {
        if self.is_closed() {
            return Err(PgError::ConnectionClosed);
        }
        if self.needs_recovery {
            self.recover().await?;
        }
        self.pending_close_portals.clear();
        self.needs_rollback = false;

        if self.transaction_status == TransactionStatus::Failed
            || self.transaction_status == TransactionStatus::InTransaction
        {
            self.rollback_internal().await?;
        }
        self.execute("DISCARD ALL").await?;
        self.session_state.clear();
        let _ = self.statement_cache.clear();
        self.notification_queue.clear();
        Ok(())
    }

    /// Whether the connection needs recovery (e.g., a `RowStream` was dropped
    /// before being fully consumed).
    pub fn needs_recovery(&self) -> bool {
        self.needs_recovery
    }

    /// Whether an uncommitted transaction or cursor-owned transaction was
    /// dropped and awaits rollback.
    pub fn needs_rollback(&self) -> bool {
        self.needs_rollback
    }

    /// Recover the connection after an incomplete stream consumption.
    ///
    /// Reads messages until `ReadyForQuery` is received, discarding
    /// everything. This is needed when a `RowStream` is dropped before
    /// being fully consumed.
    #[must_use = "recovery errors should be checked"]
    pub async fn recover(&mut self) -> Result<()> {
        if self.needs_recovery {
            self.read_until_ready().await?;
            self.needs_recovery = false;
        }
        Ok(())
    }

    // =======================================================================
    // Reconnection & Resilience
    // =======================================================================

    /// Check if the connection is believed to be alive.
    ///
    /// This is a fast check based on internal state. It does not send a query.
    /// For a definitive check, use `ping()`.
    pub fn is_alive(&self) -> bool {
        self.health.is_alive() && !self.is_closed()
    }

    /// Check if the connection might be broken based on time since last use.
    pub fn is_stale(&self, threshold: std::time::Duration) -> bool {
        match self.health.last_confirmed_alive() {
            Some(last) => last.elapsed() > threshold,
            None => true, // never confirmed alive
        }
    }

    /// Get the number of times this connection has been reconnected.
    pub fn reconnect_count(&self) -> u32 {
        self.health.reconnect_count()
    }

    /// Get a reference to the session state.
    pub fn session_state(&self) -> &crate::reconnect::session::SessionState {
        &self.session_state
    }

    /// Attempt to reconnect this connection.
    ///
    /// Closes the current connection and establishes a new one using the
    /// original configuration. If `rebuild_session` is enabled, registered
    /// reconnect initialization SQL is replayed first and tracked session state
    /// (`LISTEN` channels, `set_param` GUCs) is rebuilt afterwards.
    #[must_use = "reconnection errors should be checked"]
    pub async fn reconnect(&mut self) -> crate::error::Result<()> {
        let saved_state = self.session_state.clone();

        #[cfg(feature = "tracing")]
        tracing::info!(
            target: TARGET_RECONNECT,
            reconnect_count = self.health.reconnect_count(),
            has_session_state = saved_state.has_state(),
            has_reconnect_init_sql = saved_state.reconnect_init_sql().is_some(),
            "Attempting to reconnect"
        );

        // 1. Mark closed/broken and shut down old transport.
        #[cfg(feature = "tracing")]
        tracing::debug!(target: TARGET_RECONNECT, "Shutting down old transport before reconnect");
        self.health.mark_broken();
        self.state = ConnectionState::Closed;
        if let Err(e) = self.transport.shutdown().await {
            #[cfg(feature = "tracing")]
            tracing::debug!(target: TARGET_RECONNECT, error = %e, "Old transport shutdown error (expected during reconnect)");
            let _ = &e;
        }

        // 2. Establish and initialize a replacement connection before swapping
        //    so any failure leaves `self` cleanly Closed.
        let mut new_conn = Self::connect(&self.config).await?;
        if let Some(init_sql) = saved_state.reconnect_init_sql() {
            new_conn.session_state.set_reconnect_init_sql(init_sql);
        }
        new_conn.rebuild_reconnect_init_sql(&saved_state).await?;
        if self.config.get_reconnect().rebuild_session {
            new_conn.rebuild_session(&saved_state).await?;
        }

        // 3. Swap internals into self (Connection implements Drop).
        self.connection_id = new_conn.connection_id;
        std::mem::swap(&mut self.transport, &mut new_conn.transport);
        std::mem::swap(&mut self.codec, &mut new_conn.codec);
        std::mem::swap(&mut self.server_params, &mut new_conn.server_params);
        std::mem::swap(&mut self.session_state, &mut new_conn.session_state);
        self.transaction_status = new_conn.transaction_status;
        self.notification_queue.clear();
        self.pending_close_portals.clear();
        let _ = self.statement_cache.clear();
        self.state = new_conn.state;
        self.health.reset_after_reconnect();
        self.needs_recovery = false;
        self.needs_rollback = false;

        #[cfg(feature = "tracing")]
        tracing::info!(
            target: TARGET_RECONNECT,
            reconnect_count = self.health.reconnect_count(),
            "Reconnection successful"
        );

        Ok(())
    }

    async fn rebuild_reconnect_init_sql(
        &mut self,
        state: &crate::reconnect::session::SessionState,
    ) -> crate::error::Result<()> {
        if let Some(sql) = state.reconnect_init_sql() {
            #[cfg(feature = "tracing")]
            tracing::debug!(target: TARGET_RECONNECT, "Replaying reconnect initialization SQL");
            self.execute(sql).await?;
        }

        Ok(())
    }

    /// Rebuild session state after reconnection (re-LISTEN and re-SET GUCs).
    async fn rebuild_session(
        &mut self,
        state: &crate::reconnect::session::SessionState,
    ) -> crate::error::Result<()> {
        #[cfg(feature = "tracing")]
        if !state.prepared_statements().is_empty() {
            tracing::debug!(
                target: TARGET_RECONNECT,
                count = state.prepared_statements().len(),
                "Prepared statements will be re-prepared lazily on next use"
            );
        }

        // Re-LISTEN on channels
        for channel in state.listen_channels() {
            let sql = Self::build_listen_sql(channel);
            match self.execute(&sql).await {
                Ok(_) => {
                    #[cfg(feature = "tracing")]
                    tracing::debug!(target: TARGET_RECONNECT, channel = %channel, "Re-LISTENed on channel after reconnect");
                    self.session_state.track_listen(channel);
                }
                Err(e) => {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(target: TARGET_RECONNECT, channel = %channel, error = %e, "Failed to re-LISTEN on channel after reconnect");
                    let _ = &e;
                }
            }
        }

        // Re-SET custom GUC parameters
        for (key, value) in state.custom_gucs() {
            match self
                .execute_params(
                    "SELECT set_config($1, $2, false)",
                    &[&key.as_str(), &value.as_str()],
                )
                .await
            {
                Ok(_) => {
                    #[cfg(feature = "tracing")]
                    tracing::debug!(target: TARGET_RECONNECT, key = %key, "Re-SET GUC parameter after reconnect");
                    self.session_state.track_set_guc(key, value);
                }
                Err(e) => {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(target: TARGET_RECONNECT, key = %key, error = %e, "Failed to re-SET GUC parameter after reconnect");
                    let _ = &e;
                }
            }
        }

        Ok(())
    }

    /// Execute an operation with automatic reconnection and retry.
    #[must_use = "retry errors should be checked"]
    pub async fn with_retry<T, F, Fut>(&mut self, f: F) -> crate::error::Result<T>
    where
        F: Fn(&mut Connection) -> Fut,
        Fut: std::future::Future<Output = crate::error::Result<T>>,
    {
        let config = self.config.get_reconnect().clone();
        let max_attempts = config.max_attempts.max(1);
        let mut attempt = 0u32;

        loop {
            attempt += 1;

            match f(self).await {
                Ok(result) => {
                    self.health.mark_alive();
                    self.session_state
                        .set_in_transaction(self.transaction_status != TransactionStatus::Idle);
                    return Ok(result);
                }
                Err(err) => {
                    let class = crate::reconnect::classify::classify_error(&err);

                    match class {
                        crate::reconnect::classify::ErrorClass::Permanent => {
                            return Err(err);
                        }
                        crate::reconnect::classify::ErrorClass::Transient => {
                            if attempt >= max_attempts {
                                #[cfg(feature = "tracing")]
                                tracing::warn!(
                                    target: TARGET_RECONNECT,
                                    attempt = attempt,
                                    max_attempts = max_attempts,
                                    "Transient error: max retry attempts reached"
                                );
                                return Err(err);
                            }

                            // If the failed query left an aborted transaction, roll back before retrying.
                            if self.transaction_status == TransactionStatus::Failed {
                                if let Err(rb_err) = self.rollback_internal().await {
                                    self.mark_broken_if_needed(&rb_err);
                                    return Err(err);
                                }
                            }

                            let delay = config.delay_for_attempt_jittered(attempt);
                            #[cfg(feature = "tracing")]
                            tracing::debug!(
                                target: TARGET_RECONNECT,
                                attempt = attempt,
                                delay_ms = delay.as_millis(),
                                "Transient error: retrying after backoff"
                            );
                            reconnect_sleep(delay).await;
                            continue;
                        }
                        crate::reconnect::classify::ErrorClass::Broken => {
                            self.health.mark_broken();
                            self.state = ConnectionState::Closed;

                            if !config.enabled {
                                return Err(err);
                            }

                            // Check actual transaction status (not just cached session_state).
                            let in_transaction = self.transaction_status != TransactionStatus::Idle
                                || self.session_state.in_transaction();
                            if !config.allow_mid_transaction && in_transaction {
                                #[cfg(feature = "tracing")]
                                tracing::error!(
                                    target: TARGET_RECONNECT,
                                    "Connection broken mid-transaction. \
                                     Reconnection is disabled for mid-transaction failures \
                                     (set allow_mid_transaction=true to override)."
                                );
                                return Err(err);
                            }

                            // Retry reconnecting while attempts remain.
                            let mut reconnected = false;
                            while attempt < max_attempts {
                                if let Some(ref callback) = config.on_before_reconnect {
                                    callback(attempt, &err);
                                }

                                let delay = config.delay_for_attempt_jittered(attempt);
                                #[cfg(feature = "tracing")]
                                tracing::debug!(
                                    target: TARGET_RECONNECT,
                                    attempt = attempt,
                                    delay_ms = delay.as_millis(),
                                    "Connection broken: reconnecting after backoff"
                                );
                                reconnect_sleep(delay).await;

                                match self.reconnect().await {
                                    Ok(()) => {
                                        reconnected = true;
                                        break;
                                    }
                                    Err(reconnect_err) => {
                                        #[cfg(feature = "tracing")]
                                        tracing::error!(
                                            target: TARGET_RECONNECT,
                                            attempt = attempt,
                                            error = %reconnect_err,
                                            "Reconnection attempt failed"
                                        );
                                        if !reconnect_err.is_connect_retryable() {
                                            return Err(err);
                                        }
                                        attempt += 1;
                                    }
                                }
                            }

                            if reconnected {
                                continue;
                            }

                            #[cfg(feature = "tracing")]
                            tracing::warn!(
                                target: TARGET_RECONNECT,
                                attempt = attempt,
                                max_attempts = max_attempts,
                                "Connection broken: max reconnection attempts reached"
                            );
                            return Err(err);
                        }
                    }
                }
            }
        }
    }

    /// Ensure the connection is alive before use.
    #[must_use = "health check errors should be checked"]
    pub async fn ensure_alive(&mut self) -> crate::error::Result<()> {
        if !self.is_alive() {
            #[cfg(feature = "tracing")]
            tracing::warn!(target: TARGET_RECONNECT, "Connection is known to be broken");
            let in_tx = self.transaction_status != TransactionStatus::Idle
                || self.session_state.in_transaction();
            if self.config.get_reconnect().enabled
                && (self.config.get_reconnect().allow_mid_transaction || !in_tx)
            {
                self.reconnect().await?;
                return Ok(());
            } else {
                return Err(crate::error::PgError::ConnectionClosed);
            }
        }

        if self.is_stale(self.config.get_stale().stale_threshold)
            && self.config.get_stale().ping_on_stale
        {
            match self.ping().await {
                Ok(()) => {
                    self.health.mark_alive();
                }
                Err(e) => {
                    #[cfg(feature = "tracing")]
                    tracing::debug!(target: TARGET_RECONNECT, error = %e, "Stale connection ping failed");
                    self.mark_broken_if_needed(&e);

                    let in_tx = self.transaction_status != TransactionStatus::Idle
                        || self.session_state.in_transaction();
                    if self.config.get_reconnect().enabled
                        && (self.config.get_reconnect().allow_mid_transaction || !in_tx)
                    {
                        self.reconnect().await?;
                    } else {
                        return Err(e);
                    }
                }
            }
        }

        Ok(())
    }

    pub(crate) fn handle_notice(&self, notice: &Notice) {
        if let Some(ref handler) = self.notice_handler {
            handler(notice);
        } else {
            #[cfg(feature = "tracing")]
            tracing::warn!(
                severity = %notice.severity(),
                code = %notice.code(),
                message = %notice.message(),
                "server notice"
            );
        }
    }

    // =======================================================================
    // Lifecycle
    // =======================================================================

    /// Gracefully closes the connection.
    #[must_use = "close errors should be checked"]
    pub async fn close(&mut self) -> Result<()> {
        if self.state.is_closed() {
            self.health.mark_broken();
            return Ok(());
        }

        #[cfg(feature = "tracing")]
        tracing::info!(target: TARGET_CONNECTION, "Closing connection");

        self.state = ConnectionState::Closing;

        // Best-effort: send Terminate, ignore errors.
        let _ = self
            .codec
            .send(&mut self.transport, &FrontendMessage::Terminate)
            .await;

        let _ = self.transport.shutdown().await;

        self.state = ConnectionState::Closed;
        self.health.mark_broken();

        #[cfg(feature = "tracing")]
        tracing::debug!(target: TARGET_CONNECTION, "Connection closed");

        Ok(())
    }

    /// Force-close the connection without sending a Terminate message.
    pub async fn abort(&mut self) {
        self.state = ConnectionState::Closed;
        self.health.mark_broken();
        let _ = self.transport.shutdown().await;
    }

    /// Internal: read messages until `ReadyForQuery`, discarding everything else.
    pub(crate) async fn read_until_ready(&mut self) -> Result<()> {
        loop {
            let msg = self.read_msg().await?;
            match msg {
                BackendMessage::ReadyForQuery(body) => {
                    let status = TransactionStatus::from_u8(body.status())
                        .unwrap_or(TransactionStatus::Idle);
                    self.on_ready_for_query(status);
                    return Ok(());
                }
                BackendMessage::ParameterStatus(body) => {
                    if let (Ok(name), Ok(value)) = (body.name(), body.value()) {
                        self.server_params
                            .params
                            .insert(name.to_string(), value.to_string());
                    }
                }
                BackendMessage::NotificationResponse(body) => {
                    let channel = body.channel().unwrap_or("").to_string();
                    let payload = body.message().unwrap_or("").to_string();
                    let process_id = body.process_id();
                    #[cfg(feature = "tracing")]
                    tracing::debug!(
                        target: TARGET_NOTIFICATION,
                        channel = %channel,
                        process_id = process_id,
                        payload_len = payload.len(),
                        "Received notification"
                    );
                    self.push_notification(Notification {
                        process_id,
                        channel,
                        payload,
                    });
                }
                BackendMessage::NoticeResponse(body) => {
                    if let Ok(notice) = Notice::from_fields(&body) {
                        self.handle_notice(&notice);
                    }
                }
                _ => {} // discard other messages
            }
        }
    }

    /// Internal: handle asynchronous messages that can arrive at any time.
    pub(crate) fn handle_async_message(&mut self, msg: &BackendMessage) -> bool {
        match msg {
            BackendMessage::NotificationResponse(body) => {
                let channel = body.channel().unwrap_or("").to_string();
                let payload = body.message().unwrap_or("").to_string();
                let process_id = body.process_id();
                #[cfg(feature = "tracing")]
                tracing::debug!(
                    target: TARGET_NOTIFICATION,
                    channel = %channel,
                    process_id = process_id,
                    payload_len = payload.len(),
                    "Received notification"
                );
                #[cfg(feature = "tracing")]
                tracing::trace!(
                    target: TARGET_NOTIFICATION,
                    channel = %channel,
                    payload = %payload,
                    "Received notification (with payload)"
                );
                self.push_notification(Notification {
                    process_id,
                    channel,
                    payload,
                });
                true
            }
            BackendMessage::NoticeResponse(body) => {
                if let Ok(notice) = Notice::from_fields(body) {
                    self.handle_notice(&notice);
                }
                true
            }
            BackendMessage::ParameterStatus(body) => {
                if let (Ok(name), Ok(value)) = (body.name(), body.value()) {
                    self.server_params
                        .params
                        .insert(name.to_string(), value.to_string());
                }
                true
            }
            _ => false,
        }
    }

    /// Internal: transition to a new state, returning an error if the current
    /// state does not permit the transition.
    pub(crate) fn transition(&mut self, new_state: ConnectionState) -> Result<()> {
        match (self.state, new_state) {
            (_, ConnectionState::Closed) => {}
            (ConnectionState::Idle, ConnectionState::ActiveSimpleQuery)
            | (ConnectionState::Idle, ConnectionState::ActiveExtendedQuery)
            | (ConnectionState::Idle, ConnectionState::CopyIn)
            | (ConnectionState::Idle, ConnectionState::CopyOut)
            | (ConnectionState::Idle, ConnectionState::Streaming) => {}
            (ConnectionState::ActiveSimpleQuery, ConnectionState::Idle)
            | (ConnectionState::ActiveExtendedQuery, ConnectionState::Idle)
            | (ConnectionState::CopyIn, ConnectionState::Idle)
            | (ConnectionState::CopyOut, ConnectionState::Idle)
            | (ConnectionState::Streaming, ConnectionState::Idle) => {}
            (ConnectionState::Idle, ConnectionState::Closing) => {}
            (old, new) => {
                return Err(PgError::InvalidState(format!(
                    "invalid state transition from {old:?} to {new:?}"
                )));
            }
        }
        self.state = new_state;
        Ok(())
    }

    // =======================================================================
    // Synchronous COPY recovery helpers (for Drop implementations)
    // =======================================================================

    /// Best-effort synchronous cancellation of a COPY IN operation.
    pub(crate) fn cancel_copy_in_sync(&mut self, reason: &str) {
        let copy_fail = FrontendMessage::CopyFail {
            message: reason.to_string(),
        };
        if self.codec.encode_to_buffer(&copy_fail).is_err() {
            self.state = ConnectionState::Closed;
            self.health.mark_broken();
            return;
        }
        let data = self.codec.write_buffer().to_vec();

        if self.try_sync_write_and_flush(&data) && self.try_sync_drain_until_ready() {
            self.state = ConnectionState::Idle;
        } else {
            self.state = ConnectionState::Closed;
            self.health.mark_broken();
        }
    }

    /// Best-effort synchronous drain of a COPY OUT operation.
    pub(crate) fn drain_copy_out_sync(&mut self) {
        if self.try_sync_drain_until_ready() {
            self.state = ConnectionState::Idle;
        } else {
            self.state = ConnectionState::Closed;
            self.health.mark_broken();
        }
    }

    #[cfg(all(not(target_os = "wasi"), feature = "test-native"))]
    fn try_sync_write_and_flush(&mut self, data: &[u8]) -> bool {
        use std::io::Write;

        match &mut self.transport {
            PgTransport::Plain(ref mut buffered) => {
                let inner = buffered.inner_mut();
                match inner {
                    ClientTransport::Native(ref mut tcp) => {
                        if tcp.stream.write_all(data).is_err() {
                            false
                        } else {
                            tcp.stream.flush().is_ok()
                        }
                    }
                    _ => false,
                }
            }
            #[cfg(feature = "tls")]
            PgTransport::Tls(_) => false,
        }
    }

    #[cfg(target_os = "wasi")]
    fn try_sync_write_and_flush(&mut self, _data: &[u8]) -> bool {
        false
    }

    #[cfg(all(not(target_os = "wasi"), not(feature = "test-native")))]
    fn try_sync_write_and_flush(&mut self, _data: &[u8]) -> bool {
        false
    }

    /// Attempt to synchronously read and parse framed messages until `ReadyForQuery`.
    #[cfg(all(not(target_os = "wasi"), feature = "test-native"))]
    fn try_sync_drain_until_ready(&mut self) -> bool {
        use std::io::Read;

        match &mut self.transport {
            PgTransport::Plain(ref mut buffered) => {
                let inner = buffered.inner_mut();
                match inner {
                    ClientTransport::Native(ref mut tcp) => {
                        let mut msg_buf = crate::protocol::MessageBuffer::with_max_buffered_bytes(
                            self.config.get_max_message_size(),
                        );
                        let mut tmp = [0u8; 4096];
                        let mut total_read = 0usize;

                        loop {
                            match msg_buf.next_message() {
                                Ok(Some(BackendMessage::ReadyForQuery(body))) => {
                                    let status = TransactionStatus::from_u8(body.status())
                                        .unwrap_or(TransactionStatus::Idle);
                                    self.on_ready_for_query(status);
                                    return true;
                                }
                                Ok(Some(_)) => continue,
                                Ok(None) => {}
                                Err(_) => return false,
                            }

                            if total_read > 10 * 1024 * 1024 {
                                return false;
                            }

                            match tcp.stream.read(&mut tmp) {
                                Ok(0) => return false,
                                Ok(n) => {
                                    total_read += n;
                                    if msg_buf.try_extend(&tmp[..n]).is_err() {
                                        return false;
                                    }
                                }
                                Err(_) => return false,
                            }
                        }
                    }
                    _ => false,
                }
            }
            #[cfg(feature = "tls")]
            PgTransport::Tls(_) => false,
        }
    }

    #[cfg(target_os = "wasi")]
    fn try_sync_drain_until_ready(&mut self) -> bool {
        false
    }

    #[cfg(all(not(target_os = "wasi"), not(feature = "test-native")))]
    fn try_sync_drain_until_ready(&mut self) -> bool {
        false
    }

    /// Test helper: construct a `Connection` backed by a `MockTransport`.
    #[cfg(test)]
    pub(crate) fn from_mock_data(read_data: Vec<u8>) -> Self {
        let transport = PgTransport::Plain(BufferedTransport::new(ClientTransport::Mock(
            crate::transport::MockTransport::new(read_data),
        )));
        Self {
            connection_id: next_connection_id(),
            transport,
            codec: auth::Codec::new(),
            server_params: ServerParams::default(),
            state: ConnectionState::Idle,
            config: Config::new(),
            transaction_status: TransactionStatus::Idle,
            notification_queue: VecDeque::new(),
            notice_handler: None,
            needs_recovery: false,
            needs_rollback: false,
            pending_close_portals: Vec::new(),
            statement_cache: StatementCache::new(DEFAULT_STATEMENT_CACHE_CAPACITY),
            health: crate::reconnect::session::ConnectionHealth::new(),
            session_state: crate::reconnect::session::SessionState::new(),
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        #[cfg(feature = "tracing")]
        tracing::debug!(target: TARGET_CONNECTION, state = ?self.state, "Connection dropped; transport Drop will close socket");
        self.state = ConnectionState::Closed;
        self.health.mark_broken();
    }
}

// ---------------------------------------------------------------------------
// Platform-specific transport construction
// ---------------------------------------------------------------------------

#[cfg(target_os = "wasi")]
async fn build_pg_transport(config: &Config) -> Result<PgTransport<ClientTransport>> {
    let tcp = crate::transport::connect_with_options(
        config.get_host(),
        config.get_port(),
        config.get_connect_timeout(),
        config.get_keepalive(),
    )
    .await
    .map_err(PgError::Transport)?;
    apply_tls(ClientTransport::Wasi(tcp), config).await
}

#[cfg(all(not(target_os = "wasi"), feature = "tokio-transport"))]
async fn build_pg_transport(config: &Config) -> Result<PgTransport<ClientTransport>> {
    let tcp = crate::transport::connect_with_timeout(
        config.get_host(),
        config.get_port(),
        config.get_connect_timeout(),
    )
    .await
    .map_err(PgError::Transport)?;
    apply_tls(ClientTransport::Tokio(tcp), config).await
}

#[cfg(all(
    not(target_os = "wasi"),
    not(feature = "tokio-transport"),
    feature = "test-native"
))]
async fn build_pg_transport(config: &Config) -> Result<PgTransport<ClientTransport>> {
    let tcp = crate::transport::NativeTcpTransport::connect_with_timeout(
        config.get_host(),
        config.get_port(),
        config.get_connect_timeout(),
    )
    .map_err(PgError::Transport)?;
    apply_tls(ClientTransport::Native(tcp), config).await
}

#[cfg(all(
    not(target_os = "wasi"),
    not(feature = "tokio-transport"),
    not(feature = "test-native")
))]
async fn build_pg_transport(_config: &Config) -> Result<PgTransport<ClientTransport>> {
    Err(PgError::Unsupported(
        "no transport available for this target. Enable the 'tokio-transport' feature (recommended) or 'test-native' feature, or compile for wasm32-wasip2 or wasm32-wasip3".into(),
    ))
}

#[allow(dead_code)]
async fn apply_tls(tcp: ClientTransport, config: &Config) -> Result<PgTransport<ClientTransport>> {
    if matches!(config.get_ssl_mode(), SslMode::Disable) {
        Ok(PgTransport::Plain(BufferedTransport::new(tcp)))
    } else {
        let mut tls_config = TlsConfig::new(config.get_ssl_mode(), config.get_host())
            .accept_invalid_certs(config.get_accept_invalid_certs());
        if let Some(ca) = config.get_ca_cert() {
            tls_config = tls_config.ca_cert(ca.to_vec());
        }
        if let Some(cert) = config.get_client_cert() {
            tls_config = tls_config.client_cert(cert.to_vec());
        }
        if let Some(key) = config.get_client_key() {
            tls_config = tls_config.client_key(key.to_vec());
        }
        #[cfg(feature = "tls")]
        if let Some(provider) = config.get_crypto_provider() {
            tls_config = tls_config.crypto_provider(std::sync::Arc::clone(provider));
        }
        crate::transport::negotiate_tls(tcp, &tls_config)
            .await
            .map_err(PgError::Transport)
    }
}

/// Platform-aware async sleep for reconnection backoff.
/// Uses the target's native monotonic clock on WASI.
#[cfg(target_os = "wasi")]
async fn reconnect_sleep(duration: std::time::Duration) {
    wasip3::clocks::monotonic_clock::wait_for(crate::transport::duration_to_wasi(duration)).await;
}

#[cfg(not(target_os = "wasi"))]
async fn reconnect_sleep(duration: std::time::Duration) {
    #[cfg(feature = "tokio-transport")]
    tokio::time::sleep(duration).await;

    #[cfg(not(feature = "tokio-transport"))]
    {
        std::thread::sleep(duration);
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Compile-time assertion that `Connection` and `Connection::connect()` are `Send`.
    #[test]
    fn connection_and_connect_future_are_send() {
        fn assert_send<T: Send>() {}
        fn assert_future_send<F: std::future::Future + Send>(_: F) {}
        assert_send::<Connection>();
        let cfg = Config::new();
        // Verify Connection::connect() future is Send (would fail if tracing span.enter() were held across .await).
        let _check = || assert_future_send(Connection::connect(&cfg));
    }

    #[test]
    fn test_connection_state_transitions() {
        let mut conn = Connection::from_mock_data(vec![]);

        assert!(conn.is_idle());
        assert!(!conn.is_closed());

        conn.transition(ConnectionState::ActiveSimpleQuery).unwrap();
        assert_eq!(conn.state(), ConnectionState::ActiveSimpleQuery);

        conn.transition(ConnectionState::Idle).unwrap();
        assert!(conn.is_idle());

        conn.transition(ConnectionState::Closing).unwrap();
        assert_eq!(conn.state(), ConnectionState::Closing);

        conn.transition(ConnectionState::Closed).unwrap();
        assert!(conn.is_closed());
    }

    #[test]
    fn test_invalid_state_transition() {
        let mut conn = Connection::from_mock_data(vec![]);
        conn.state = ConnectionState::ActiveSimpleQuery;

        assert!(conn.transition(ConnectionState::Streaming).is_err());
    }

    #[test]
    fn test_is_healthy_idle() {
        let conn = Connection::from_mock_data(vec![]);
        assert!(conn.is_healthy());
    }

    #[test]
    fn test_is_healthy_closed() {
        let mut conn = Connection::from_mock_data(vec![]);
        conn.state = ConnectionState::Closed;
        assert!(!conn.is_healthy());
    }

    #[test]
    fn test_is_healthy_failed_transaction() {
        let mut conn = Connection::from_mock_data(vec![]);
        conn.transaction_status = TransactionStatus::Failed;
        assert!(!conn.is_healthy());
    }

    #[test]
    fn test_is_healthy_in_transaction() {
        let mut conn = Connection::from_mock_data(vec![]);
        conn.transaction_status = TransactionStatus::InTransaction;
        // InTransaction is still healthy (just busy), though NOT clean for pool return
        assert!(conn.is_healthy());
        assert!(!conn.is_clean_for_pool());
    }

    #[test]
    fn test_is_healthy_false_when_needs_recovery_or_rollback() {
        let mut conn = Connection::from_mock_data(vec![]);
        conn.needs_recovery = true;
        assert!(!conn.is_healthy());
        conn.needs_recovery = false;
        conn.needs_rollback = true;
        assert!(!conn.is_healthy());
    }

    fn build_command_complete_msg(tag: &str) -> Vec<u8> {
        let mut buf = vec![b'C'];
        let mut body = Vec::new();
        body.extend_from_slice(tag.as_bytes());
        body.push(0);
        let len = (body.len() + 4) as i32;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&body);
        buf
    }

    fn build_ready_for_query(status: u8) -> Vec<u8> {
        vec![b'Z', 0, 0, 0, 5, status]
    }

    #[test]
    fn test_build_listen_and_unlisten_sql_quote_identifier() {
        assert_eq!(
            Connection::build_listen_sql("chan\"nel"),
            "LISTEN \"chan\"\"nel\""
        );
        assert_eq!(
            Connection::build_unlisten_sql("chan\"nel"),
            "UNLISTEN \"chan\"\"nel\""
        );
    }

    #[tokio::test]
    async fn test_set_param_uses_parameterized_set_config_preserving_backslashes() {
        // Extended query response for `SELECT set_config($1, $2, false)`
        let mut data = Vec::new();
        data.extend_from_slice(&[b'1', 0, 0, 0, 4]); // ParseComplete
        data.extend_from_slice(&[b'2', 0, 0, 0, 4]); // BindComplete
        data.extend_from_slice(&build_command_complete_msg("SELECT 1"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = Connection::from_mock_data(data);
        assert!(conn.session_state.custom_gucs().get("my.path").is_none());
        conn.set_param("my.path", r"a\b'c").await.unwrap();
        assert_eq!(
            conn.session_state.custom_gucs().get("my.path"),
            Some(&r"a\b'c".to_string())
        );

        // Verify the Bind message carried the literal `a\b'c` without doubling `\`
        #[allow(irrefutable_let_patterns)]
        if let PgTransport::Plain(ref buffered) = conn.transport {
            #[allow(irrefutable_let_patterns)]
            if let ClientTransport::Mock(ref mock) = buffered.inner() {
                let written = mock.written();
                assert!(
                    written
                        .windows(b"set_config($1, $2, false)".len())
                        .any(|w| w == b"set_config($1, $2, false)"),
                    "set_param must use parameterized set_config($1, $2, false)"
                );
                assert!(
                    written.windows(b"a\\b'c".len()).any(|w| w == b"a\\b'c"),
                    "backslash value must be transmitted verbatim"
                );
                assert!(
                    !written.windows(b"a\\\\b".len()).any(|w| w == b"a\\\\b"),
                    "backslash must not be doubled"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_reset_clears_session_state_but_preserves_reconnect_init_sql() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_command_complete_msg("ROLLBACK"));
        data.extend_from_slice(&build_ready_for_query(b'I'));
        data.extend_from_slice(&build_command_complete_msg("DISCARD ALL"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = Connection::from_mock_data(data);
        conn.transaction_status = TransactionStatus::Failed;
        conn.session_state.track_prepare("stmt1", "SELECT 1");
        conn.session_state.track_listen("events");
        conn.session_state.track_temp_table("tmp_data");
        conn.session_state.track_set_guc("timezone", "UTC");
        conn.session_state.set_in_transaction(true);
        conn.set_reconnect_init_sql("SET timezone = 'UTC'");

        conn.reset().await.unwrap();

        assert_eq!(conn.transaction_status(), TransactionStatus::Idle);
        assert!(!conn.session_state().has_state());
        assert!(conn.session_state().listen_channels().is_empty());
        assert!(conn.session_state().prepared_statements().is_empty());
        assert!(conn.session_state().temporary_tables().is_empty());
        assert!(conn.session_state().custom_gucs().is_empty());
        assert!(conn.session_state().is_reconnect_safe());
        assert_eq!(conn.reconnect_init_sql(), Some("SET timezone = 'UTC'"));
    }

    #[test]
    fn test_reconnect_init_sql_accessors() {
        let mut conn = Connection::from_mock_data(vec![]);
        assert_eq!(conn.reconnect_init_sql(), None);

        conn.set_reconnect_init_sql("SET timezone = 'UTC'");
        assert_eq!(conn.reconnect_init_sql(), Some("SET timezone = 'UTC'"));
        assert_eq!(
            conn.session_state.reconnect_init_sql(),
            Some("SET timezone = 'UTC'")
        );

        conn.clear_reconnect_init_sql();
        assert_eq!(conn.reconnect_init_sql(), None);
        assert_eq!(conn.session_state.reconnect_init_sql(), None);
    }

    #[test]
    fn test_notification_queue_is_bounded() {
        let mut conn = Connection::from_mock_data(vec![]);
        conn.config = Config::new().max_notification_queue(2);
        conn.push_notification(Notification {
            process_id: 1,
            channel: "c".into(),
            payload: "1".into(),
        });
        conn.push_notification(Notification {
            process_id: 2,
            channel: "c".into(),
            payload: "2".into(),
        });
        conn.push_notification(Notification {
            process_id: 3,
            channel: "c".into(),
            payload: "3".into(),
        });
        let drained = conn.drain_notifications();
        assert_eq!(drained.len(), 2);
        assert_eq!(drained[0].payload, "2");
        assert_eq!(drained[1].payload, "3");
    }
}

//! # wasi-pg-client
//!
//! A production-grade PostgreSQL client library using native WASI 0.3
//! interfaces on Rust's stable `wasm32-wasip2` and `wasm32-wasip3` targets,
//! with post-quantum TLS via `rustls`.
//!
//! ## Quick Start
//!
//! ```rust,no_run
//! use wasi_pg_client::{Connection, Config};
//!
//! async fn run() -> Result<(), Box<dyn std::error::Error>> {
//!     let config = Config::from_uri("postgresql://user:pass@localhost/mydb")?;
//!     let mut conn = Connection::connect(&config).await?;
//!
//!     let result = conn.query("SELECT id, name FROM users").await?;
//!     for row in result.iter() {
//!         let id: i32 = row.get(0)?;
//!         let name: String = row.get(1)?;
//!         println!("{}: {}", id, name);
//!     }
//!
//!     conn.close().await?;
//!     Ok(())
//! }
//! ```
//!
//! ## Key Features
//!
//! - **Full PostgreSQL wire protocol v3** — simple and extended query protocols
//! - **Parameterized queries** — SQL injection prevention with `$1`, `$2` syntax
//! - **Prepared statements** — with LRU caching via `prepare_cached()` and `StatementCache`
//! - **Streaming results** — O(1) memory for large queries via `RowStream`
//! - **Parameterized streaming** — `query_params_stream()` for streaming with parameters
//! - **Transactions** — RAII guards with automatic rollback on drop
//! - **Savepoints** — nested transaction scopes
//! - **COPY protocol** — bulk import/export with CSV and binary support
//! - **LISTEN/NOTIFY** — asynchronous pub/sub with timeout support
//! - **Post-quantum TLS** — via `rustls` (`aws-lc-rs` default with `X25519MLKEM768`, or opt-in pure-Rust `tls-pure`), including custom CAs and mTLS
//! - **SCRAM-SHA-256** (with channel binding policy) and opt-in **MD5** authentication, plus `require_auth` hardening
//! - **Connection pooling** — via `wasi_pg_client::pool` module with `Mutex`-based thread safety
//! - **Automatic reconnection** — with exponential backoff, jitter, and session state rebuild
//! - **Retry policies** — for transient errors (serialization failures, deadlocks)
//! - **Query cancellation** — out-of-band via `CancelToken` (with TLS/custom CA/mTLS support)
//! - **Runtime parameter setting** — `set_param()` with automatic re-application on reconnect
//! - **Structured logging** — via `tracing`
//! - **Compiles to `wasm32-wasip3`, `wasm32-wasip2`**, and native targets
//! - **Native WASI 0.3 transport** on WASI targets, including async sockets and clocks
//!
//! ## Feature Flags
//!
//! | Feature | Default | Description |
//! |---------|---------|-------------|
//! | `tls` | ✅ | Core TLS support via `rustls` (requires a crypto provider) |
//! | `tls-aws-lc-rs` | ✅ | Default `aws-lc-rs` provider with `X25519MLKEM768` + TLS 1.2/1.3 |
//! | `tls-pure` | ❌ | Pure-Rust `rustls-pure` provider (`X25519MLKEM768`, zero C toolchain, TLS 1.3 + ECDSA/Ed25519 only, unaudited) |
//! | `scram` | ✅ | SCRAM-SHA-256 authentication |
//! | `md5-auth` | ❌ | MD5 authentication (legacy) |
//! | `pool` | ❌ | Connection pooling |
//! | `tracing` | ✅ | Structured logging via tracing |
//! | `uuid` | ❌ | UUID type support via uuid crate |
//! | `serde-json` | ❌ | JSON type support via serde_json |
//! | `jiff` | ❌ | `jiff` integration for date/time (`Timestamp`, `civil::DateTime`, `Date`, `Time`) |
//! | `test-native` | ❌ | Native transport for testing |
//! | `tokio-transport` | ❌ | Tokio async TCP transport for native builds |
//!
//! ## WASI Requirements
//!
//! Both `wasm32-wasip3` (stable since Rust 1.100.0) and `wasm32-wasip2` are
//! supported. P3 command applications must export their async entry point with
//! `wasip3::cli::command::export!`. With Wasmtime 48.0.1 or a compatible
//! runtime:
//!
//! ```bash
//! # wasm32-wasip3 component
//! wasmtime run \
//!   -S inherit-network=y -S allow-ip-name-lookup=y -S tcp=y \
//!   -S inherit-env=y component.wasm
//!
//! # wasm32-wasip2 component (P2 std + P3 transport imports)
//! wasmtime run -W component-model-async=y -S p3=y \
//!   -S inherit-network=y -S allow-ip-name-lookup=y -S tcp=y \
//!   -S inherit-env=y component.wasm
//! ```
//!
//! `getrandom` 0.4 detects WASI Preview 2 and Preview 3 automatically and
//! provides the cryptographic randomness required for SCRAM authentication
//! and TLS.
//!
//! ## Tracing
//!
//! When the `tracing` feature is enabled, the library emits structured events
//! at the following levels:
//!
//! | Level | What gets logged |
//! |-------|-----------------|
//! | ERROR | Fatal errors: auth failed, TLS handshake failed, reconnection failed |
//! | WARN  | Recoverable problems: connection broken, transaction rolled back, dirty connection discarded |
//! | INFO  | Normal operations: connection established/closed, query completed |
//! | DEBUG | Detailed info: TCP connect, auth method, pool acquire/release, connection state |
//! | TRACE | Wire-level detail: every protocol message, full SQL |
//!
//! ⚠️ TRACE may expose sensitive data. Use only in development, never in production.

// Internal modules.
mod auth;
mod cancel;
mod config;
mod connection;
pub mod copy;
pub mod error;
mod notification;
pub mod protocol;
mod query;
mod transaction;
pub mod types;

// Transport scaffolding — directory module for TCP, TLS, and test transports.
pub mod transport;

// Reconnection and retry support.
pub mod reconnect;

// Internal tracing helpers (target constants, redaction).
#[cfg(feature = "tracing")]
mod tracing_ext;

// ── Public API re-exports ──

// Core types
pub use cancel::CancelToken;
pub use config::{ChannelBinding, Config, ConfigError, RequireAuth, TargetSessionAttrs};
pub use connection::{Connection, ConnectionState};
pub use copy::{BinaryCopyWriter, CopyFormat, CopyIn, CopyOut};
pub use notification::Notification;
pub use query::result::{CommandTag, ExecuteResult, QueryResult};
pub use query::row::{FieldDescription, Row};
pub use query::stream::RowStream;
pub use query::{
    Cursor, CursorStream, Pipeline, PipelineResult, PreparedStatement, StatementCache,
};
pub use query::{Notice, NoticeHandler};
pub use transaction::{IsolationLevel, Savepoint, Transaction, TransactionOptions};

// Error types
pub use error::sqlstate;
pub use error::{retry, Error, PgError, PgServerError, PoolErrorVariant, Result};

// Type system
#[cfg(feature = "serde-json")]
pub use types::JsonB;
pub use types::{FromSql, Oid, ToSql, Type};

// Transport (for custom transports / testing)
pub use transport::{AsyncTransport, TransportError};

// TLS (behind feature flag)
#[cfg(feature = "tls")]
pub use transport::tls::{SslMode, TlsConfig, TlsInfo};

// Reconnection
pub use reconnect::{classify_error, ErrorClass, ReconnectConfig, RetryPolicy, StaleConfig};
pub use reconnect::{ConnectionHealth, SessionState};

// Connection pooling (behind the `pool` feature flag).
#[cfg(feature = "pool")]
pub mod pool;

// Protocol types (for advanced use)
pub use protocol::types::{FormatCode, TransactionStatus};
pub use protocol::BackendMessage;
pub use protocol::FrontendMessage;

/// Builder type alias for [`Config`].
///
/// The `Config` type already uses the builder pattern via its `new()` method
/// and chainable setters. This alias is provided for discoverability.
pub type ConfigBuilder = Config;

// Prelude for convenient imports.
pub mod prelude {
    //! Common imports for working with wasi-pg-client.
    //!
    //! ```rust,no_run
    //! use wasi_pg_client::prelude::*;
    //! ```

    pub use super::error::PgServerError;
    pub use super::{Config, Connection, Error, PgError, Result};
    pub use crate::types::{FromSql, ToSql, Type};
}

/// Runtime sanity check that `getrandom` is properly configured for the target.
///
/// Called early during [`Connection::connect`] so that a broken entropy source
/// surfaces as a clear [`PgError::Other`] rather than a panic or cryptic crypto error.
pub fn ensure_random_available() -> Result<()> {
    let mut buf = [0u8; 1];
    getrandom::fill(&mut buf).map_err(|e| {
        PgError::Other(format!(
            "cryptographic randomness unavailable via getrandom: {e}"
        ))
    })
}

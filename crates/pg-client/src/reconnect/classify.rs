//! Error classification for retry/reconnection decisions.
//!
//! This module defines [`ErrorClass`] and [`classify_error`] which categorize
//! PostgreSQL errors into three classes:
//! - **Broken**: The connection is definitely dead. Must reconnect.
//! - **Transient**: The error might resolve on retry. Connection may still be alive.
//! - **Permanent**: The error will not resolve on retry. Connection is still alive.

use crate::error::PgError;
use crate::transport::TransportError;

/// Classification of a PostgreSQL error for retry/reconnection decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorClass {
    /// The connection is definitely broken. Must reconnect.
    /// Examples: ConnectionClosed, ConnectionReset, UnexpectedEof.
    Broken,

    /// The error is transient and may resolve on retry.
    /// The connection is still alive.
    /// Examples: SerializationFailure, DeadlockDetected, Timeout.
    Transient,

    /// The error is permanent and will not resolve on retry.
    /// The connection is still alive.
    /// Examples: SyntaxError, PermissionDenied, UniqueViolation.
    Permanent,
}

/// Detect if an error indicates the connection is broken, transient, or permanent.
pub fn classify_error(err: &PgError) -> ErrorClass {
    match err {
        // Connection is definitely broken
        PgError::ConnectionClosed => ErrorClass::Broken,
        PgError::Transport(TransportError::ConnectionReset) => ErrorClass::Broken,
        PgError::Transport(TransportError::UnexpectedEof) => ErrorClass::Broken,
        PgError::Transport(TransportError::ConnectionRefused) => ErrorClass::Broken,
        PgError::Protocol(_) => ErrorClass::Broken,

        // Transient errors — connection may still be alive, or server is temporarily busy
        PgError::Server(ref e)
            if e.is_serialization_failure()
                || e.is_deadlock_detected()
                || e.is_cannot_connect_now()
                || e.is_too_many_connections() =>
        {
            ErrorClass::Transient
        }
        // Connection exceptions and server shutdowns indicate broken connection
        PgError::Server(ref e)
            if e.is_connection_exception()
                || e.is_admin_shutdown()
                || e.is_crash_shutdown()
                || e.is_database_dropped()
                || e.is_idle_session_timeout()
                || e.is_idle_in_transaction_timeout() =>
        {
            ErrorClass::Broken
        }
        PgError::Transport(TransportError::Timeout)
        | PgError::Transport(TransportError::DnsResolutionFailed { .. }) => ErrorClass::Transient,
        PgError::Timeout => ErrorClass::Transient,

        // I/O errors that indicate broken connections
        PgError::Io(ref e) => match e.kind() {
            std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::BrokenPipe
            | std::io::ErrorKind::UnexpectedEof => ErrorClass::Broken,
            std::io::ErrorKind::TimedOut => ErrorClass::Transient,
            _ => ErrorClass::Permanent,
        },

        // Permanent errors — connection is alive, operation is invalid
        PgError::Server(_) => ErrorClass::Permanent,
        PgError::TypeConversion(_) => ErrorClass::Permanent,
        PgError::Config(_) => ErrorClass::Permanent,
        PgError::Auth(_) => ErrorClass::Permanent,

        // Default: treat unknown errors as permanent
        _ => ErrorClass::Permanent,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::PgServerError;
    use crate::error::PoolErrorVariant;
    use crate::protocol::ProtocolError;

    fn make_server_error(code: &str, message: &str) -> PgError {
        PgError::Server(Box::new(PgServerError::from_fields(vec![
            (b'S', "ERROR".to_string()),
            (b'C', code.to_string()),
            (b'M', message.to_string()),
        ])))
    }

    #[test]
    fn test_classify_broken() {
        assert_eq!(
            classify_error(&PgError::ConnectionClosed),
            ErrorClass::Broken
        );
        assert_eq!(
            classify_error(&PgError::Transport(TransportError::ConnectionReset)),
            ErrorClass::Broken
        );
        assert_eq!(
            classify_error(&PgError::Transport(TransportError::UnexpectedEof)),
            ErrorClass::Broken
        );
        assert_eq!(
            classify_error(&PgError::Transport(TransportError::ConnectionRefused)),
            ErrorClass::Broken
        );
        assert_eq!(
            classify_error(&PgError::Protocol(ProtocolError::UnexpectedEof)),
            ErrorClass::Broken
        );

        let err = make_server_error("08006", "connection failure");
        assert_eq!(classify_error(&err), ErrorClass::Broken);

        let err = make_server_error("57P01", "admin shutdown");
        assert_eq!(classify_error(&err), ErrorClass::Broken);

        let err = make_server_error("57P05", "idle session timeout");
        assert_eq!(classify_error(&err), ErrorClass::Broken);

        let err = make_server_error("25P03", "idle in transaction timeout");
        assert_eq!(classify_error(&err), ErrorClass::Broken);
    }

    #[test]
    fn test_classify_transient() {
        let err = make_server_error("40001", "could not serialize access");
        assert_eq!(classify_error(&err), ErrorClass::Transient);

        let err = make_server_error("40P01", "deadlock detected");
        assert_eq!(classify_error(&err), ErrorClass::Transient);

        let err = make_server_error("57P03", "cannot connect now");
        assert_eq!(classify_error(&err), ErrorClass::Transient);

        let err = make_server_error("53300", "too many connections");
        assert_eq!(classify_error(&err), ErrorClass::Transient);

        assert_eq!(
            classify_error(&PgError::Transport(TransportError::Timeout)),
            ErrorClass::Transient
        );
        assert_eq!(
            classify_error(&PgError::Transport(TransportError::DnsResolutionFailed {
                host: "db.local".into()
            })),
            ErrorClass::Transient
        );

        assert_eq!(classify_error(&PgError::Timeout), ErrorClass::Transient);
    }

    #[test]
    fn test_classify_permanent() {
        let err = make_server_error("23505", "duplicate key");
        assert_eq!(classify_error(&err), ErrorClass::Permanent);

        let err = make_server_error("42601", "syntax error");
        assert_eq!(classify_error(&err), ErrorClass::Permanent);

        assert_eq!(
            classify_error(&PgError::Config("bad config".into())),
            ErrorClass::Permanent
        );

        assert_eq!(
            classify_error(&PgError::Auth("bad password".into())),
            ErrorClass::Permanent
        );

        assert_eq!(
            classify_error(&PgError::TypeConversion(crate::types::Error::Conversion(
                "conversion failed".into(),
            ))),
            ErrorClass::Permanent
        );
    }

    #[test]
    fn test_classify_io_errors() {
        let broken = PgError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "reset",
        ));
        assert_eq!(classify_error(&broken), ErrorClass::Broken);

        let broken = PgError::Io(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "pipe"));
        assert_eq!(classify_error(&broken), ErrorClass::Broken);

        let transient = PgError::Io(std::io::Error::new(std::io::ErrorKind::TimedOut, "timeout"));
        assert_eq!(classify_error(&transient), ErrorClass::Transient);

        let permanent = PgError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "bad input",
        ));
        assert_eq!(classify_error(&permanent), ErrorClass::Permanent);
    }

    #[test]
    fn test_classify_unknown_errors() {
        assert_eq!(
            classify_error(&PgError::Pool(PoolErrorVariant::Exhausted)),
            ErrorClass::Permanent
        );

        assert_eq!(
            classify_error(&PgError::InvalidState("wrong state".into())),
            ErrorClass::Permanent
        );
    }
}

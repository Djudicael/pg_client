//! Reconnection and stale connection configuration.
//!
//! This module defines [`ReconnectConfig`] and [`StaleConfig`] which control
//! automatic reconnection behavior and proactive stale connection detection.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// Callback invoked before a reconnection attempt.
///
/// Can be used for logging, metrics, or custom logic.
/// The callback receives the attempt number and the error that triggered
/// the reconnection.
pub type ReconnectCallback = Arc<dyn Fn(u32, &crate::error::PgError) + Send + Sync>;

/// Reconnection policy configuration.
///
/// By default, automatic reconnection is **disabled**. Users must explicitly
/// enable it via `Config::enable_reconnect()` or connection string `reconnect=true`.
#[derive(Clone)]
#[non_exhaustive]
pub struct ReconnectConfig {
    /// Whether automatic reconnection is enabled.
    /// Default: false (opt-in).
    pub enabled: bool,

    /// Maximum number of reconnection attempts before giving up.
    /// Default: 3.
    pub max_attempts: u32,

    /// Delay between reconnection attempts.
    /// Uses exponential backoff: initial_delay * 2^(attempt-1) (capped at max_delay).
    /// Default: 100ms initial, 10s max.
    pub initial_delay: Duration,
    /// Maximum delay between reconnection attempts (cap for exponential backoff).
    pub max_delay: Duration,

    /// Whether to rebuild session state after reconnection.
    /// Default: true.
    pub rebuild_session: bool,

    /// Whether reconnection is allowed mid-transaction.
    /// Default: false.
    pub allow_mid_transaction: bool,

    /// Callback invoked before a reconnection attempt.
    /// Preserved across clones via `Arc`.
    pub on_before_reconnect: Option<ReconnectCallback>,
}

impl fmt::Debug for ReconnectConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReconnectConfig")
            .field("enabled", &self.enabled)
            .field("max_attempts", &self.max_attempts)
            .field("initial_delay", &self.initial_delay)
            .field("max_delay", &self.max_delay)
            .field("rebuild_session", &self.rebuild_session)
            .field("allow_mid_transaction", &self.allow_mid_transaction)
            .field(
                "on_before_reconnect",
                &self.on_before_reconnect.as_ref().map(|_| "Some(callback)"),
            )
            .finish()
    }
}

impl Default for ReconnectConfig {
    fn default() -> Self {
        ReconnectConfig {
            enabled: false,
            max_attempts: 3,
            initial_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(10),
            rebuild_session: true,
            allow_mid_transaction: false,
            on_before_reconnect: None,
        }
    }
}

impl ReconnectConfig {
    /// Create a new reconnect config with reconnection enabled.
    pub fn enabled() -> Self {
        ReconnectConfig {
            enabled: true,
            ..ReconnectConfig::default()
        }
    }

    /// Set the maximum number of reconnection attempts.
    pub fn max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = n;
        self
    }

    /// Set the initial delay for exponential backoff.
    pub fn initial_delay(mut self, delay: Duration) -> Self {
        self.initial_delay = delay;
        self
    }

    /// Set the maximum delay for exponential backoff.
    pub fn max_delay(mut self, delay: Duration) -> Self {
        self.max_delay = delay;
        self
    }

    /// Set whether to rebuild session state after reconnection.
    pub fn rebuild_session(mut self, rebuild: bool) -> Self {
        self.rebuild_session = rebuild;
        self
    }

    /// Set whether to allow mid-transaction reconnection.
    pub fn allow_mid_transaction(mut self, allow: bool) -> Self {
        self.allow_mid_transaction = allow;
        self
    }

    /// Register a callback invoked before each reconnection attempt.
    pub fn on_before_reconnect<F>(mut self, callback: F) -> Self
    where
        F: Fn(u32, &crate::error::PgError) + Send + Sync + 'static,
    {
        self.on_before_reconnect = Some(Arc::new(callback));
        self
    }

    /// Calculate the base exponential backoff delay for the given attempt number (1-based).
    ///
    /// Uses `initial_delay * 2^(attempt-1)` with saturating arithmetic, capped at `max_delay`.
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let multiplier = 2u32.saturating_pow(attempt.saturating_sub(1));
        self.initial_delay
            .saturating_mul(multiplier)
            .min(self.max_delay)
    }

    /// Calculate the backoff delay with ±25% random jitter to prevent reconnect stampedes.
    pub fn delay_for_attempt_jittered(&self, attempt: u32) -> Duration {
        apply_jitter(self.delay_for_attempt(attempt), self.max_delay)
    }
}

/// Apply ±25% random jitter to `base`, clamped to `max_delay`.
pub(crate) fn apply_jitter(base: Duration, max_delay: Duration) -> Duration {
    if base.is_zero() {
        return Duration::ZERO;
    }
    let mut bytes = [0u8; 4];
    if getrandom::fill(&mut bytes).is_err() {
        return base.min(max_delay);
    }
    let rand_u32 = u32::from_le_bytes(bytes);
    // Map rand_u32 uniformly into [0.75, 1.25] using integer arithmetic (750..=1250 / 1000).
    let factor_permille = 750u64 + (u64::from(rand_u32) % 501);
    let nanos = base.as_nanos().saturating_mul(u128::from(factor_permille)) / 1000;
    let clamped = nanos.min(u128::from(u64::MAX)) as u64;
    Duration::from_nanos(clamped).min(max_delay)
}

/// Configuration for proactive stale connection detection.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StaleConfig {
    /// Time threshold after which a connection is considered "stale"
    /// and should be pinged before use.
    /// Default: 30 seconds.
    pub stale_threshold: Duration,

    /// Whether to automatically ping stale connections before use.
    /// Default: true.
    pub ping_on_stale: bool,
}

impl Default for StaleConfig {
    fn default() -> Self {
        StaleConfig {
            stale_threshold: Duration::from_secs(30),
            ping_on_stale: true,
        }
    }
}

impl StaleConfig {
    /// Set the stale threshold duration.
    pub fn stale_threshold(mut self, threshold: Duration) -> Self {
        self.stale_threshold = threshold;
        self
    }

    /// Set whether to ping stale connections before use.
    pub fn ping_on_stale(mut self, ping: bool) -> Self {
        self.ping_on_stale = ping;
        self
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[test]
    fn test_reconnect_config_default() {
        let config = ReconnectConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.max_attempts, 3);
        assert_eq!(config.initial_delay, Duration::from_millis(100));
        assert_eq!(config.max_delay, Duration::from_secs(10));
        assert!(config.rebuild_session);
        assert!(!config.allow_mid_transaction);
        assert!(config.on_before_reconnect.is_none());
    }

    #[test]
    fn test_reconnect_config_enabled() {
        let config = ReconnectConfig::enabled();
        assert!(config.enabled);
    }

    #[test]
    fn test_reconnect_config_clone_preserves_callback() {
        let hits = Arc::new(AtomicU32::new(0));
        let hits_clone = Arc::clone(&hits);
        let config = ReconnectConfig::enabled().on_before_reconnect(move |attempt, _| {
            hits_clone.fetch_add(attempt, Ordering::SeqCst);
        });
        let cloned = config.clone();
        assert!(cloned.on_before_reconnect.is_some());
        (cloned.on_before_reconnect.as_ref().unwrap())(2, &crate::error::PgError::ConnectionClosed);
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn test_reconnect_config_builder() {
        let config = ReconnectConfig::enabled()
            .max_attempts(5)
            .initial_delay(Duration::from_millis(200))
            .max_delay(Duration::from_secs(30))
            .rebuild_session(false)
            .allow_mid_transaction(true);

        assert!(config.enabled);
        assert_eq!(config.max_attempts, 5);
        assert_eq!(config.initial_delay, Duration::from_millis(200));
        assert_eq!(config.max_delay, Duration::from_secs(30));
        assert!(!config.rebuild_session);
        assert!(config.allow_mid_transaction);
    }

    #[test]
    fn test_reconnect_delay_for_attempt() {
        let config = ReconnectConfig::default();

        assert_eq!(config.delay_for_attempt(1), Duration::from_millis(100));
        assert_eq!(config.delay_for_attempt(2), Duration::from_millis(200));
        assert_eq!(config.delay_for_attempt(3), Duration::from_millis(400));
        assert_eq!(config.delay_for_attempt(7), Duration::from_millis(6400));
        assert_eq!(config.delay_for_attempt(8), Duration::from_secs(10));
        // High attempt numbers must not overflow.
        assert_eq!(config.delay_for_attempt(100), Duration::from_secs(10));
    }

    #[test]
    fn test_stale_config_default() {
        let config = StaleConfig::default();
        assert_eq!(config.stale_threshold, Duration::from_secs(30));
        assert!(config.ping_on_stale);
    }

    #[test]
    fn test_stale_config_builder() {
        let config = StaleConfig::default()
            .stale_threshold(Duration::from_secs(60))
            .ping_on_stale(false);

        assert_eq!(config.stale_threshold, Duration::from_secs(60));
        assert!(!config.ping_on_stale);
    }
}

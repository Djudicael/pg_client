//! Standalone retry policy for operations that don't need a Connection.
//!
//! This module defines [`RetryPolicy`] which can be used to retry any async
//! operation with exponential backoff and jitter.

use std::future::Future;
use std::time::Duration;

use super::config::apply_jitter;

/// A standalone retry policy that can be used without a Connection.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RetryPolicy {
    /// Maximum number of retry attempts.
    pub max_attempts: u32,
    /// Initial delay between attempts.
    pub initial_delay: Duration,
    /// Maximum delay between attempts (cap for exponential backoff).
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            max_attempts: 3,
            initial_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(10),
        }
    }
}

impl RetryPolicy {
    /// Create a retry policy that does not retry (single attempt).
    pub fn no_retry() -> Self {
        RetryPolicy {
            max_attempts: 1,
            initial_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
        }
    }

    /// Create a retry policy with the specified number of attempts and fixed delay.
    pub fn fixed_delay(max_attempts: u32, delay: Duration) -> Self {
        RetryPolicy {
            max_attempts,
            initial_delay: delay,
            max_delay: delay,
        }
    }

    /// Create a retry policy with exponential backoff.
    pub fn exponential_backoff(
        max_attempts: u32,
        initial_delay: Duration,
        max_delay: Duration,
    ) -> Self {
        RetryPolicy {
            max_attempts,
            initial_delay,
            max_delay,
        }
    }

    /// Execute an async operation with this retry policy, retrying on all errors.
    ///
    /// Prefer [`RetryPolicy::retry_if`] when permanent errors (such as invalid
    /// credentials or configuration errors) should fail fast without retrying.
    #[must_use = "retry errors should be checked"]
    pub async fn retry<F, Fut, T, E>(&self, f: F) -> Result<T, E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: std::fmt::Display,
    {
        self.retry_if(f, |_| true).await
    }

    /// Execute an async operation with this retry policy, retrying only when
    /// `should_retry(&err)` returns `true`.
    #[must_use = "retry errors should be checked"]
    pub async fn retry_if<F, Fut, P, T, E>(&self, mut f: F, mut should_retry: P) -> Result<T, E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        P: FnMut(&E) -> bool,
        E: std::fmt::Display,
    {
        let mut attempt = 0;

        loop {
            attempt += 1;
            match f().await {
                Ok(result) => return Ok(result),
                Err(err) => {
                    if attempt >= self.max_attempts || !should_retry(&err) {
                        return Err(err);
                    }

                    let delay = self.delay_for_attempt_jittered(attempt);
                    #[cfg(feature = "tracing")]
                    tracing::debug!(
                        attempt = attempt,
                        delay_ms = delay.as_millis(),
                        error = %err,
                        "Retrying after error"
                    );
                    sleep(delay).await;
                }
            }
        }
    }

    /// Calculate the base delay for a given attempt number (1-based).
    ///
    /// Uses exponential backoff: `initial_delay * 2^(attempt-1)` with saturating
    /// arithmetic, capped at `max_delay`.
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let multiplier = 2u32.saturating_pow(attempt.saturating_sub(1));
        self.initial_delay
            .saturating_mul(multiplier)
            .min(self.max_delay)
    }

    /// Calculate the backoff delay with ±25% random jitter.
    pub fn delay_for_attempt_jittered(&self, attempt: u32) -> Duration {
        apply_jitter(self.delay_for_attempt(attempt), self.max_delay)
    }
}

/// Platform-aware async sleep.
///
/// Uses the target's native monotonic clock on WASI and Tokio on native.
#[cfg(target_os = "wasi")]
async fn sleep(duration: Duration) {
    wasip3::clocks::monotonic_clock::wait_for(crate::transport::duration_to_wasi(duration)).await;
}

#[cfg(not(target_os = "wasi"))]
async fn sleep(duration: Duration) {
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

    #[test]
    fn test_retry_policy_default() {
        let policy = RetryPolicy::default();
        assert_eq!(policy.max_attempts, 3);
        assert_eq!(policy.initial_delay, Duration::from_millis(100));
        assert_eq!(policy.max_delay, Duration::from_secs(10));
    }

    #[test]
    fn test_retry_policy_no_retry() {
        let policy = RetryPolicy::no_retry();
        assert_eq!(policy.max_attempts, 1);
        assert_eq!(policy.initial_delay, Duration::ZERO);
        assert_eq!(policy.max_delay, Duration::ZERO);
    }

    #[test]
    fn test_retry_policy_fixed_delay() {
        let policy = RetryPolicy::fixed_delay(5, Duration::from_millis(500));
        assert_eq!(policy.max_attempts, 5);
        assert_eq!(policy.initial_delay, Duration::from_millis(500));
        assert_eq!(policy.max_delay, Duration::from_millis(500));
    }

    #[test]
    fn test_retry_policy_exponential_backoff() {
        let policy =
            RetryPolicy::exponential_backoff(5, Duration::from_millis(100), Duration::from_secs(5));
        assert_eq!(policy.max_attempts, 5);
        assert_eq!(policy.initial_delay, Duration::from_millis(100));
        assert_eq!(policy.max_delay, Duration::from_secs(5));
    }

    #[test]
    fn test_delay_for_attempt() {
        let policy = RetryPolicy::exponential_backoff(
            10,
            Duration::from_millis(100),
            Duration::from_secs(5),
        );

        assert_eq!(policy.delay_for_attempt(1), Duration::from_millis(100));
        assert_eq!(policy.delay_for_attempt(2), Duration::from_millis(200));
        assert_eq!(policy.delay_for_attempt(3), Duration::from_millis(400));
        assert_eq!(policy.delay_for_attempt(4), Duration::from_millis(800));
        assert_eq!(policy.delay_for_attempt(5), Duration::from_millis(1600));
        assert_eq!(policy.delay_for_attempt(6), Duration::from_millis(3200));
        assert_eq!(policy.delay_for_attempt(7), Duration::from_secs(5));
        // High attempt numbers must not panic on Duration * u32 overflow.
        assert_eq!(policy.delay_for_attempt(50), Duration::from_secs(5));
    }

    #[test]
    fn test_delay_for_attempt_zero_delay() {
        let policy = RetryPolicy::no_retry();
        assert_eq!(policy.delay_for_attempt(1), Duration::ZERO);
    }

    #[tokio::test]
    async fn test_retry_succeeds_first_try() {
        let policy = RetryPolicy::fixed_delay(3, Duration::from_millis(1));
        let mut call_count = 0;
        let result = policy
            .retry(|| {
                call_count += 1;
                async { Ok::<i32, &str>(42) }
            })
            .await;
        assert_eq!(result, Ok(42));
        assert_eq!(call_count, 1);
    }

    #[tokio::test]
    async fn test_retry_succeeds_after_failures() {
        let policy = RetryPolicy::fixed_delay(3, Duration::from_millis(1));
        let mut call_count = 0;
        let result = policy
            .retry(|| {
                call_count += 1;
                async move {
                    if call_count < 3 {
                        Err("temporary")
                    } else {
                        Ok(42)
                    }
                }
            })
            .await;
        assert_eq!(result, Ok(42));
        assert_eq!(call_count, 3);
    }

    #[tokio::test]
    async fn test_retry_exhausted() {
        let policy = RetryPolicy::fixed_delay(2, Duration::from_millis(1));
        let mut call_count = 0;
        let result: Result<i32, &str> = policy
            .retry(|| {
                call_count += 1;
                async { Err("always fails") }
            })
            .await;
        assert_eq!(result, Err("always fails"));
        assert_eq!(call_count, 2);
    }

    #[tokio::test]
    async fn test_retry_if_stops_on_permanent_error() {
        let policy = RetryPolicy::fixed_delay(5, Duration::from_millis(1));
        let mut call_count = 0;
        let result: Result<i32, &str> = policy
            .retry_if(
                || {
                    call_count += 1;
                    async { Err("auth failed") }
                },
                |e| *e == "transient",
            )
            .await;
        assert_eq!(result, Err("auth failed"));
        assert_eq!(call_count, 1);
    }
}

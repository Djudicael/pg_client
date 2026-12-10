//! Connection pooling for wasi-pg-client.
//!
//! This module implements the `Pool` struct — an async connection pool that
//! uses interior mutability (`Mutex` on native, `RefCell` on WASI) so that
//! `acquire()` takes `&self` (not `&mut self`). This allows multiple guards
//! to coexist and the pool to be used while guards are alive.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_channel::{bounded, Receiver, Sender};

use super::config::PoolConfig;
use super::guard::{AcquiredConnection, PoolGuard};
use super::status::PoolStatus;
use super::sync::Mutex;
use crate::error::PoolErrorVariant;
use crate::{Connection, PgError, TransactionStatus};

#[cfg(feature = "tracing")]
use super::TARGET_POOL;

/// Platform-aware async sleep.
#[cfg(target_os = "wasi")]
async fn sleep(duration: Duration) {
    wasip3::clocks::monotonic_clock::wait_for(crate::transport::duration_to_wasi(duration)).await;
}

#[cfg(not(target_os = "wasi"))]
#[allow(dead_code)]
async fn sleep(duration: Duration) {
    #[cfg(feature = "tokio-transport")]
    tokio::time::sleep(duration).await;

    #[cfg(not(feature = "tokio-transport"))]
    {
        std::thread::sleep(duration);
    }
}

/// Metadata tracked for each pooled connection.
pub(crate) struct PooledConnection {
    pub(crate) connection: Connection,
    /// When this connection was created.
    pub(crate) created_at: Instant,
    /// When this connection was last used (returned to pool or created).
    pub(crate) last_used_at: Instant,
    /// How many times this connection has been acquired.
    pub(crate) acquire_count: u64,
    /// Set when returned via synchronous `Drop` so the next `acquire()` runs
    /// `reset_connection()` before handing it out.
    pub(crate) needs_reset: bool,
}

/// Inner pool state, wrapped in Mutex for interior mutability.
pub(crate) struct PoolInner {
    /// Idle connections ready to be acquired.
    pub(crate) idle: VecDeque<PooledConnection>,
    /// Number of currently active (checked out, resetting, or health-checking) connections.
    pub(crate) active_count: usize,
    /// Number of connections currently being created asynchronously.
    pub(crate) pending_count: usize,
    /// Total number of connections ever created by this pool.
    pub(crate) total_created: u64,
    /// Whether the pool is closed (no new acquisitions allowed).
    pub(crate) closed: bool,
    /// FIFO queue of waiters awaiting capacity or pool close.
    pub(crate) waiters: VecDeque<Sender<()>>,
}

impl PoolInner {
    /// Total number of connections managed by this pool (idle + active + pending).
    fn total(&self) -> usize {
        self.idle.len() + self.active_count + self.pending_count
    }

    /// Pop the next live waiter from the queue, skipping cancelled receivers.
    pub(crate) fn pop_waiter(&mut self) -> Option<Sender<()>> {
        while let Some(tx) = self.waiters.pop_front() {
            if !tx.is_closed() {
                return Some(tx);
            }
        }
        None
    }

    /// Drain all waiters (used on pool close/drop).
    pub(crate) fn drain_waiters(&mut self) -> Vec<Sender<()>> {
        self.waiters.drain(..).collect()
    }
}

/// RAII guard for a `pending_count` reservation. Ensures `pending_count` is
/// always decremented and a waiter is woken even if the creating future is
/// cancelled or dropped mid-flight.
struct PendingGuard<'a> {
    pool: &'a Pool,
    armed: bool,
}

impl<'a> PendingGuard<'a> {
    fn new(pool: &'a Pool) -> Self {
        Self { pool, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl<'a> Drop for PendingGuard<'a> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let waiter = {
            let mut inner = self.pool.inner.lock();
            inner.pending_count = inner.pending_count.saturating_sub(1);
            inner.pop_waiter()
        };
        if let Some(tx) = waiter {
            let _ = tx.try_send(());
        }
    }
}

/// RAII guard for an `active_count` slot held while health-checking or
/// resetting a connection outside the mutex.
struct ActiveSlotGuard<'a> {
    pool: &'a Pool,
    armed: bool,
}

impl<'a> ActiveSlotGuard<'a> {
    fn new(pool: &'a Pool) -> Self {
        Self { pool, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl<'a> Drop for ActiveSlotGuard<'a> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let waiter = {
            let mut inner = self.pool.inner.lock();
            inner.active_count = inner.active_count.saturating_sub(1);
            inner.pop_waiter()
        };
        if let Some(tx) = waiter {
            let _ = tx.try_send(());
        }
    }
}

/// An async connection pool for PostgreSQL connections.
///
/// The pool uses interior mutability (`Mutex` on native, `RefCell` on WASI)
/// so that `acquire()` takes `&self` (not `&mut self`). This allows multiple
/// guards to coexist and the pool to be used while guards are alive.
#[non_exhaustive]
pub struct Pool {
    pub(crate) config: Arc<PoolConfig>,
    pub(crate) inner: Mutex<PoolInner>,
}

impl Drop for Pool {
    fn drop(&mut self) {
        let (idle, waiters) = {
            let mut inner = self.inner.lock();
            inner.closed = true;
            let idle = std::mem::take(&mut inner.idle);
            let waiters = inner.drain_waiters();
            (idle, waiters)
        };
        for tx in waiters {
            let _ = tx.try_send(());
        }
        drop(idle);
    }
}

impl Pool {
    /// Create a new connection pool.
    ///
    /// Pre-creates `min_idle` connections if configured.
    #[must_use = "pool creation errors should be checked"]
    pub async fn new(config: PoolConfig) -> Result<Self, PgError> {
        config.validate()?;
        let config = Arc::new(config);

        let mut inner = PoolInner {
            idle: VecDeque::new(),
            active_count: 0,
            pending_count: 0,
            total_created: 0,
            closed: false,
            waiters: VecDeque::new(),
        };

        // Pre-warm: create min_idle connections
        for _ in 0..config.min_idle {
            match Self::create_connection(&config).await {
                Ok(conn) => {
                    let now = Instant::now();
                    inner.idle.push_back(PooledConnection {
                        connection: conn,
                        created_at: now,
                        last_used_at: now,
                        acquire_count: 0,
                        needs_reset: false,
                    });
                    inner.total_created += 1;
                }
                Err(e) => {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(
                        target: TARGET_POOL,
                        error = %e,
                        "Failed to pre-warm pool connection (min_idle may not be met)"
                    );
                    let _ = e;
                }
            }
        }

        #[cfg(feature = "tracing")]
        tracing::info!(
            target: TARGET_POOL,
            min_idle = config.min_idle,
            max_size = config.max_size,
            "Connection pool created"
        );

        Ok(Pool {
            config,
            inner: Mutex::new(inner),
        })
    }

    #[cfg(test)]
    pub(crate) fn from_mock_connections(config: PoolConfig, conns: Vec<Connection>) -> Self {
        let now = Instant::now();
        let total_created = conns.len() as u64;
        let idle = conns
            .into_iter()
            .map(|connection| PooledConnection {
                connection,
                created_at: now,
                last_used_at: now,
                acquire_count: 0,
                needs_reset: false,
            })
            .collect();
        Pool {
            config: Arc::new(config),
            inner: Mutex::new(PoolInner {
                idle,
                active_count: 0,
                pending_count: 0,
                total_created,
                closed: false,
                waiters: VecDeque::new(),
            }),
        }
    }

    async fn wait_on_receiver(rx: Receiver<()>, timeout: Duration) {
        #[cfg(all(not(target_arch = "wasm32"), any(feature = "tokio-transport", test)))]
        {
            let _ = tokio::time::timeout(timeout, rx.recv()).await;
        }

        #[cfg(target_os = "wasi")]
        {
            use futures_concurrency::future::Race;
            let recv_fut = async {
                let _ = rx.recv().await;
            };
            let sleep_fut = sleep(timeout);
            (recv_fut, sleep_fut).race().await;
        }

        #[cfg(not(any(
            target_os = "wasi",
            all(not(target_arch = "wasm32"), any(feature = "tokio-transport", test))
        )))]
        {
            // No async timer runtime available on this target/feature combination;
            // await the async channel so pool release/close still wakes us promptly
            // without blocking the executor thread.
            let _ = timeout;
            let _ = rx.recv().await;
        }
    }

    /// Create a new connection using the pool's configuration.
    async fn create_connection(config: &PoolConfig) -> Result<Connection, PgError> {
        let mut conn = if config.connection.get_reconnect().enabled {
            let retry_policy = crate::reconnect::RetryPolicy::exponential_backoff(
                config.connection.get_reconnect().max_attempts,
                config.connection.get_reconnect().initial_delay,
                config.connection.get_reconnect().max_delay,
            );
            Connection::connect_with_retry(&config.connection, &retry_policy).await?
        } else {
            Connection::connect(&config.connection).await?
        };

        if let Some(ref sql) = config.after_connect {
            conn.execute(sql).await?;
            conn.set_reconnect_init_sql(sql.clone());
        }

        Ok(conn)
    }

    /// Create a new connection with retry policy.
    async fn create_connection_with_retry(
        config: &PoolConfig,
        retry_policy: &crate::reconnect::RetryPolicy,
    ) -> Result<Connection, PgError> {
        let mut conn = Connection::connect_with_retry(&config.connection, retry_policy).await?;

        if let Some(ref sql) = config.after_connect {
            conn.execute(sql).await?;
            conn.set_reconnect_init_sql(sql.clone());
        }

        Ok(conn)
    }

    /// Acquire a connection from the pool.
    #[must_use = "pool acquisition errors should be checked"]
    pub async fn acquire(&self) -> Result<PoolGuard<'_>, PgError> {
        #[cfg(feature = "tracing")]
        tracing::debug!(target: TARGET_POOL, "Attempting to acquire connection from pool");
        self.acquire_inner(false, false, self.config.acquire_timeout)
            .await
    }

    /// Acquire a connection, always health-checking idle connections and
    /// retrying connection creation on transient failures.
    #[must_use = "pool acquisition errors should be checked"]
    pub async fn acquire_resilient(&self) -> Result<PoolGuard<'_>, PgError> {
        #[cfg(feature = "tracing")]
        tracing::debug!(target: TARGET_POOL, "Attempting resilient acquire from pool");
        self.acquire_inner(true, true, self.config.acquire_timeout)
            .await
    }

    async fn acquire_inner(
        &self,
        always_health_check: bool,
        retry_create: bool,
        timeout: Option<Duration>,
    ) -> Result<PoolGuard<'_>, PgError> {
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));

        loop {
            let decision = {
                let mut inner = self.inner.lock();

                if inner.closed {
                    return Err(PgError::Pool(PoolErrorVariant::Closed));
                }

                // Pop atomically under the same lock to eliminate TOCTOU races.
                if let Some(mut pooled) = inner.idle.pop_front() {
                    if Self::is_expired(&pooled, &self.config) {
                        AcquireAction::DiscardExpired(pooled)
                    } else if always_health_check
                        || self.config.test_on_acquire
                        || pooled.needs_reset
                    {
                        // Count this connection as active while we reset/ping it
                        // so total() never undercounts or exceeds max_size.
                        inner.active_count += 1;
                        AcquireAction::CheckAndPrepare(pooled)
                    } else {
                        pooled.acquire_count += 1;
                        inner.active_count += 1;
                        #[cfg(feature = "tracing")]
                        tracing::debug!(
                            target: TARGET_POOL,
                            active = inner.active_count,
                            idle = inner.idle.len(),
                            "Acquired existing connection from pool"
                        );
                        AcquireAction::Ready(pooled)
                    }
                } else if inner.total() < self.config.max_size {
                    inner.pending_count += 1;
                    AcquireAction::CreateNew
                } else {
                    // Pool exhausted: register waiter under the lock before
                    // dropping it so we cannot miss a wakeup.
                    if timeout.is_none() {
                        return Err(PgError::Pool(PoolErrorVariant::Exhausted));
                    }
                    let (tx, rx) = bounded(1);
                    inner.waiters.push_back(tx);
                    AcquireAction::Wait(rx)
                }
            };

            match decision {
                AcquireAction::Ready(pooled) => {
                    return Ok(PoolGuard::new(self, pooled));
                }
                AcquireAction::DiscardExpired(mut pooled) => {
                    #[cfg(feature = "tracing")]
                    tracing::debug!(
                        target: TARGET_POOL,
                        age_secs = pooled.created_at.elapsed().as_secs(),
                        idle_secs = pooled.last_used_at.elapsed().as_secs(),
                        "Discarding expired connection from pool"
                    );
                    let _ = pooled.connection.close().await;
                    continue;
                }
                AcquireAction::CheckAndPrepare(mut pooled) => {
                    // RAII guard ensures active_count is decremented (and a waiter
                    // woken) if reset/ping fails or this future is cancelled.
                    let mut slot_guard = ActiveSlotGuard::new(self);

                    if pooled.needs_reset {
                        if let Err(e) =
                            Self::reset_connection(&mut pooled.connection, &self.config).await
                        {
                            #[cfg(feature = "tracing")]
                            tracing::debug!(
                                target: TARGET_POOL,
                                error = %e,
                                "Discarding connection: reset failed on acquire"
                            );
                            let _ = &e;
                            let _ = pooled.connection.close().await;
                            drop(slot_guard);
                            continue;
                        }
                        pooled.needs_reset = false;
                    }

                    if always_health_check || self.config.test_on_acquire {
                        if let Err(e) = pooled.connection.ping().await {
                            #[cfg(feature = "tracing")]
                            tracing::debug!(
                                target: TARGET_POOL,
                                error = %e,
                                "Discarding connection: health check failed"
                            );
                            let _ = &e;
                            let _ = pooled.connection.close().await;
                            drop(slot_guard);
                            continue;
                        }
                    }

                    // Re-check pool closed under lock before handing out.
                    let is_closed = self.inner.lock().closed;
                    if is_closed {
                        let _ = pooled.connection.close().await;
                        drop(slot_guard);
                        return Err(PgError::Pool(PoolErrorVariant::Closed));
                    }

                    pooled.acquire_count += 1;
                    slot_guard.disarm();
                    return Ok(PoolGuard::new(self, pooled));
                }
                AcquireAction::CreateNew => {
                    // RAII guard ensures pending_count is decremented (and a waiter
                    // woken) even if this future is cancelled mid-connect.
                    let mut pending_guard = PendingGuard::new(self);

                    let conn_res = if retry_create {
                        let retry_policy = crate::reconnect::RetryPolicy::exponential_backoff(
                            3,
                            Duration::from_millis(100),
                            Duration::from_secs(5),
                        );
                        Self::create_connection_with_retry(&self.config, &retry_policy).await
                    } else {
                        Self::create_connection(&self.config).await
                    };

                    match conn_res {
                        Ok(mut conn) => {
                            let closed_waiter = {
                                let mut inner = self.inner.lock();
                                pending_guard.disarm();
                                inner.pending_count = inner.pending_count.saturating_sub(1);
                                if inner.closed {
                                    Some(inner.pop_waiter())
                                } else {
                                    inner.active_count += 1;
                                    inner.total_created += 1;
                                    #[cfg(feature = "tracing")]
                                    tracing::debug!(
                                        target: TARGET_POOL,
                                        active = inner.active_count,
                                        idle = inner.idle.len(),
                                        total_created = inner.total_created,
                                        "Created new connection for pool"
                                    );
                                    None
                                }
                            };
                            if let Some(waiter) = closed_waiter {
                                if let Some(tx) = waiter {
                                    let _ = tx.try_send(());
                                }
                                let _ = conn.close().await;
                                return Err(PgError::Pool(PoolErrorVariant::Closed));
                            }
                            return Ok(PoolGuard::new_fresh(self, conn));
                        }
                        Err(e) => {
                            // PendingGuard::drop decrements pending_count & wakes a waiter.
                            drop(pending_guard);
                            if retry_create {
                                return Err(e);
                            }
                            return Err(PgError::Pool(PoolErrorVariant::CreateFailed(
                                e.to_string(),
                            )));
                        }
                    }
                }
                AcquireAction::Wait(rx) => {
                    if let Some(dl) = deadline {
                        let now = Instant::now();
                        if now >= dl {
                            return Err(PgError::Pool(PoolErrorVariant::Exhausted));
                        }
                        Self::wait_on_receiver(rx, dl.saturating_duration_since(now)).await;
                    } else {
                        // Overflowed Instant::now() + Duration::MAX: wait effectively forever.
                        let _ = rx.recv().await;
                    }
                }
            }
        }
    }

    /// Check if a pooled connection has expired.
    fn is_expired(pooled: &PooledConnection, config: &PoolConfig) -> bool {
        if let Some(max_life) = config.max_lifetime {
            if pooled.created_at.elapsed() > max_life {
                return true;
            }
        }
        if let Some(idle_to) = config.idle_timeout {
            if pooled.last_used_at.elapsed() > idle_to {
                return true;
            }
        }
        false
    }

    /// Internal: release a connection back to the pool, preserving its metadata.
    ///
    /// Keeps `active_count` held via `ActiveSlotGuard` during async reset so
    /// the pool can never exceed `max_size` while connections are resetting.
    pub(crate) async fn release_with_metadata(&self, mut acquired: AcquiredConnection) {
        let mut slot_guard = ActiveSlotGuard::new(self);

        if self.inner.lock().closed {
            let _ = acquired.connection.close().await;
            drop(slot_guard);
            return;
        }

        // Discard connections that are broken/closed or in a non-idle protocol
        // state (e.g. CopyIn/CopyOut) that cannot be safely reset.
        if acquired.connection.is_closed()
            || !acquired.connection.is_alive()
            || (!acquired.connection.is_idle() && !acquired.connection.needs_recovery())
        {
            #[cfg(feature = "tracing")]
            tracing::debug!(
                target: TARGET_POOL,
                state = ?acquired.connection.state(),
                "Discarding connection on release: broken or non-idle"
            );
            let _ = acquired.connection.close().await;
            drop(slot_guard);
            self.maintain_min_idle().await;
            return;
        }

        // Check max_lifetime before doing reset work
        if let Some(max_life) = self.config.max_lifetime {
            if acquired.created_at.elapsed() > max_life {
                #[cfg(feature = "tracing")]
                tracing::debug!(
                    target: TARGET_POOL,
                    age_secs = acquired.created_at.elapsed().as_secs(),
                    "Discarding connection on return: exceeded max_lifetime"
                );
                let _ = acquired.connection.close().await;
                drop(slot_guard);
                self.maintain_min_idle().await;
                return;
            }
        }

        // Reset connection state (async — no lock held, active_count still reserved)
        if let Err(e) = Self::reset_connection(&mut acquired.connection, &self.config).await {
            #[cfg(feature = "tracing")]
            tracing::debug!(
                target: TARGET_POOL,
                error = %e,
                "Discarding connection: reset failed on release"
            );
            let _ = &e;
            let _ = acquired.connection.close().await;
            drop(slot_guard);
            self.maintain_min_idle().await;
            return;
        }

        // Re-check closed under lock and atomically move from active -> idle.
        let (to_close, waiter) = {
            let mut inner = self.inner.lock();
            slot_guard.disarm();
            inner.active_count = inner.active_count.saturating_sub(1);

            if inner.closed {
                (Some(acquired.connection), inner.pop_waiter())
            } else {
                let now = Instant::now();
                inner.idle.push_back(PooledConnection {
                    connection: acquired.connection,
                    created_at: acquired.created_at,
                    last_used_at: now,
                    acquire_count: acquired.acquire_count,
                    needs_reset: false,
                });
                #[cfg(feature = "tracing")]
                tracing::debug!(
                    target: TARGET_POOL,
                    active = inner.active_count,
                    idle = inner.idle.len(),
                    "Returned connection to pool (with metadata)"
                );
                (None, inner.pop_waiter())
            }
        };

        if let Some(tx) = waiter {
            let _ = tx.try_send(());
        }
        if let Some(mut conn) = to_close {
            let _ = conn.close().await;
        }
    }

    /// Ensure `min_idle` connections are maintained by creating new ones if needed.
    async fn maintain_min_idle(&self) {
        {
            let mut inner = self.inner.lock();
            if inner.closed
                || inner.idle.len() + inner.pending_count >= self.config.min_idle
                || inner.total() >= self.config.max_size
            {
                return;
            }
            inner.pending_count += 1;
        }

        let mut pending_guard = PendingGuard::new(self);

        match Self::create_connection(&self.config).await {
            Ok(new_conn) => {
                let (to_close, waiter) = {
                    let mut inner = self.inner.lock();
                    pending_guard.disarm();
                    inner.pending_count = inner.pending_count.saturating_sub(1);
                    if inner.closed
                        || inner.idle.len() >= self.config.min_idle
                        || inner.total() >= self.config.max_size
                    {
                        (Some(new_conn), inner.pop_waiter())
                    } else {
                        let now = Instant::now();
                        inner.idle.push_back(PooledConnection {
                            connection: new_conn,
                            created_at: now,
                            last_used_at: now,
                            acquire_count: 0,
                            needs_reset: false,
                        });
                        inner.total_created += 1;
                        (None, inner.pop_waiter())
                    }
                };
                if let Some(tx) = waiter {
                    let _ = tx.try_send(());
                }
                if let Some(mut conn) = to_close {
                    let _ = conn.close().await;
                }
            }
            Err(e) => {
                drop(pending_guard);
                #[cfg(feature = "tracing")]
                tracing::warn!(
                    target: TARGET_POOL,
                    error = %e,
                    "Failed to create replacement connection for pool"
                );
                let _ = e;
            }
        }
    }

    /// Reset a connection to a clean state before returning it to the pool.
    async fn reset_connection(conn: &mut Connection, config: &PoolConfig) -> Result<(), PgError> {
        if conn.needs_recovery() {
            conn.recover().await?;
        }

        // Roll back any open or aborted transaction first.
        if conn.transaction_status() != TransactionStatus::Idle || conn.needs_rollback() {
            conn.needs_rollback = false;
            conn.pending_close_portals.clear();
            if conn.transaction_status() != TransactionStatus::Idle {
                conn.rollback_internal().await?;
            }
        } else if !conn.pending_close_portals.is_empty() {
            let portals = std::mem::take(&mut conn.pending_close_portals);
            for portal in portals {
                conn.close_portal_by_name(&portal).await?;
            }
        }

        // Run custom before_return hook, or DISCARD ALL when reset_on_return is enabled.
        if let Some(ref sql) = config.before_return {
            conn.execute(sql).await?;
        } else if config.reset_on_return {
            conn.execute("DISCARD ALL").await?;
            let _ = conn.statement_cache.clear();
            if let Some(ref init_sql) = config.after_connect {
                conn.execute(init_sql).await?;
            }
        }

        // Clear per-checkout local state.
        conn.notification_queue.clear();
        conn.clear_notice_handler();
        conn.session_state.clear();
        if let Some(ref init_sql) = config.after_connect {
            conn.session_state.set_reconnect_init_sql(init_sql.clone());
        }

        if !conn.is_clean_for_pool() {
            return Err(PgError::InvalidState(
                "connection remained dirty after pool reset".into(),
            ));
        }

        Ok(())
    }

    /// Close the pool: discard all idle connections, prevent new acquisitions,
    /// and wake all waiting `acquire()` callers immediately.
    pub async fn close(&self) {
        #[cfg(feature = "tracing")]
        tracing::info!(target: TARGET_POOL, "Closing connection pool");

        let (to_close, waiters): (Vec<_>, Vec<_>) = {
            let mut inner = self.inner.lock();
            inner.closed = true;
            let to_close = inner.idle.drain(..).collect();
            let waiters = inner.drain_waiters();
            (to_close, waiters)
        };

        for tx in waiters {
            let _ = tx.try_send(());
        }

        for mut pooled in to_close {
            let _ = pooled.connection.close().await;
        }

        #[cfg(feature = "tracing")]
        tracing::info!(
            target: TARGET_POOL,
            active = self.inner.lock().active_count,
            "Pool closed. Active connections will be discarded on return."
        );
    }

    /// Check if the pool is closed.
    pub fn is_closed(&self) -> bool {
        self.inner.lock().closed
    }

    /// Get pool status/metrics.
    pub fn status(&self) -> PoolStatus {
        let inner = self.inner.lock();
        PoolStatus {
            idle: inner.idle.len(),
            active: inner.active_count,
            pending: inner.pending_count,
            total_created: inner.total_created,
            max_size: self.config.max_size,
            closed: inner.closed,
        }
    }

    /// Perform lazy maintenance: discard expired idle connections.
    pub async fn maintain(&self) {
        #[cfg(feature = "tracing")]
        tracing::debug!(target: TARGET_POOL, "Running pool maintenance");

        let (to_discard, waiter) = {
            let mut inner = self.inner.lock();
            let max_lifetime = self.config.max_lifetime;
            let idle_timeout = self.config.idle_timeout;

            let all: Vec<_> = inner.idle.drain(..).collect();
            let (keep, discard): (Vec<_>, Vec<_>) = all.into_iter().partition(|pooled| {
                let over_lifetime =
                    max_lifetime.is_some_and(|max| pooled.created_at.elapsed() > max);

                let over_idle =
                    idle_timeout.is_some_and(|idle| pooled.last_used_at.elapsed() > idle);

                !over_lifetime && !over_idle
            });

            inner.idle = keep.into_iter().collect();
            let waiter = if !discard.is_empty() {
                inner.pop_waiter()
            } else {
                None
            };
            (discard, waiter)
        };

        if let Some(tx) = waiter {
            let _ = tx.try_send(());
        }

        for mut pooled in to_discard {
            let _ = pooled.connection.close().await;
            #[cfg(feature = "tracing")]
            tracing::debug!(
                target: TARGET_POOL,
                "Discarded expired idle connection during maintenance"
            );
        }
    }
}

/// Internal action determined atomically under the pool mutex.
enum AcquireAction {
    Ready(PooledConnection),
    DiscardExpired(PooledConnection),
    CheckAndPrepare(PooledConnection),
    CreateNew,
    Wait(Receiver<()>),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_cmd(tag: &str) -> Vec<u8> {
        let mut buf = vec![b'C'];
        let mut body = Vec::new();
        body.extend_from_slice(tag.as_bytes());
        body.push(0);
        buf.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        buf.extend_from_slice(&body);
        buf
    }

    fn build_ready(status: u8) -> Vec<u8> {
        vec![b'Z', 0, 0, 0, 5, status]
    }

    #[tokio::test]
    async fn test_dropped_guard_with_open_transaction_is_discarded_not_leaked() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_cmd("BEGIN"));
        data.extend_from_slice(&build_ready(b'T'));
        let conn = Connection::from_mock_data(data);

        let cfg = PoolConfig::default()
            .max_size(1)
            .test_on_acquire(false)
            .reset_on_return(false);
        let pool = Pool::from_mock_connections(cfg, vec![conn]);

        {
            let mut guard = pool.acquire().await.unwrap();
            guard.execute("BEGIN").await.unwrap();
            assert_eq!(guard.transaction_status(), TransactionStatus::InTransaction);
            // Drop without release()!
        }

        let status = pool.status();
        assert_eq!(status.active, 0);
        assert_eq!(
            status.idle, 0,
            "dirty connection with open transaction must be discarded, not returned to idle"
        );
    }

    #[tokio::test]
    async fn test_dropped_guard_with_clean_connection_returns_and_resets_on_next_acquire() {
        let mut data = Vec::new();
        // Second acquire will run reset_connection -> DISCARD ALL
        data.extend_from_slice(&build_cmd("DISCARD ALL"));
        data.extend_from_slice(&build_ready(b'I'));
        let conn = Connection::from_mock_data(data);

        let cfg = PoolConfig::default()
            .max_size(1)
            .test_on_acquire(false)
            .reset_on_return(true);
        let pool = Pool::from_mock_connections(cfg, vec![conn]);

        {
            let _guard = pool.acquire().await.unwrap();
            // Drop cleanly without release()
        }

        assert_eq!(pool.status().idle, 1);
        assert_eq!(pool.status().active, 0);

        // Next acquire triggers reset_connection (DISCARD ALL) because needs_reset == true
        let guard2 = pool.acquire().await.unwrap();
        assert_eq!(guard2.transaction_status(), TransactionStatus::Idle);
        let _ = guard2.detach();
    }

    #[tokio::test]
    async fn test_pool_close_wakes_all_waiters() {
        let conn = Connection::from_mock_data(Vec::new());
        let cfg = PoolConfig::default()
            .max_size(1)
            .test_on_acquire(false)
            .reset_on_return(false)
            .acquire_timeout(Some(Duration::from_secs(30)));
        let pool = Arc::new(Pool::from_mock_connections(cfg, vec![conn]));

        // Hold the only slot
        let guard = pool.acquire().await.unwrap();

        let p1 = Arc::clone(&pool);
        let p2 = Arc::clone(&pool);
        let t1 = tokio::spawn(async move { p1.acquire().await.is_err() });
        let t2 = tokio::spawn(async move { p2.acquire().await.is_err() });

        // Give tasks a moment to register in waiters queue
        tokio::time::sleep(Duration::from_millis(20)).await;

        pool.close().await;

        let r1 = tokio::time::timeout(Duration::from_secs(2), t1)
            .await
            .expect("waiter 1 should wake promptly on close")
            .unwrap();
        let r2 = tokio::time::timeout(Duration::from_secs(2), t2)
            .await
            .expect("waiter 2 should wake promptly on close")
            .unwrap();
        assert!(r1 && r2);
        drop(guard);
    }

    #[tokio::test]
    async fn test_pending_guard_releases_capacity_on_drop() {
        let cfg = PoolConfig::default().max_size(1).test_on_acquire(false);
        let pool = Pool::from_mock_connections(cfg, Vec::new());

        {
            pool.inner.lock().pending_count += 1;
            let _guard = PendingGuard::new(&pool);
            assert_eq!(pool.status().pending, 1);
            assert_eq!(pool.status().available(), 0);
        }

        assert_eq!(pool.status().pending, 0);
        assert_eq!(pool.status().available(), 1);
    }

    #[tokio::test]
    async fn test_acquire_timeout_duration_max_does_not_panic() {
        let conn = Connection::from_mock_data(Vec::new());
        let cfg = PoolConfig::default()
            .max_size(1)
            .test_on_acquire(false)
            .reset_on_return(false)
            .acquire_timeout(Some(Duration::MAX));
        let pool = Arc::new(Pool::from_mock_connections(cfg, vec![conn]));
        let guard = pool.acquire().await.unwrap();

        let p = Arc::clone(&pool);
        let waiter = tokio::spawn(async move { p.acquire().await.is_err() });
        tokio::time::sleep(Duration::from_millis(20)).await;
        pool.close().await;

        assert!(tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("waiter should wake on close")
            .unwrap());
        drop(guard);
    }
}

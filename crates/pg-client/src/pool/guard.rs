//! Pool guard (RAII with `&Pool`).
//!
//! This module defines `PoolGuard` — an RAII guard that holds a connection
//! acquired from the pool. The guard holds a `&Pool` reference (not `&mut Pool`),
//! so the pool can be used while the guard is alive.

use std::ops::{Deref, DerefMut};
use std::time::Instant;

use crate::Connection;

use super::core::PooledConnection;
use super::Pool;

#[cfg(feature = "tracing")]
use super::TARGET_POOL;

/// Internal wrapper that preserves pool metadata across acquire/release cycles.
pub(crate) struct AcquiredConnection {
    pub(crate) connection: Connection,
    /// When this connection was originally created.
    pub(crate) created_at: Instant,
    /// Total number of times this connection has been acquired.
    pub(crate) acquire_count: u64,
}

/// A guard that holds a connection acquired from the pool.
///
/// The guard holds a `&Pool` reference (not `&mut Pool`), so the pool
/// can be used while the guard is alive.
///
/// # Cleanup
///
/// **Prefer calling `guard.release().await`** so the pool can asynchronously
/// reset the connection (`ROLLBACK`, `DISCARD ALL` / `before_return` hook)
/// and reuse it cleanly.
///
/// If a `PoolGuard` is dropped without calling `release().await`:
/// - If the connection is in a dirty state (open or aborted transaction,
///   incomplete stream/COPY needing recovery, abandoned transaction/portal, or
///   broken transport), it is **discarded immediately** so dirty state and open
///   transactions never leak to the next pool user.
/// - If the connection is cleanly idle, it is returned to the idle queue marked
///   for reset on the next `acquire()`.
#[non_exhaustive]
pub struct PoolGuard<'a> {
    pool: &'a Pool,
    acquired: Option<AcquiredConnection>,
}

impl<'a> PoolGuard<'a> {
    /// Create a new `PoolGuard` from a pooled connection.
    pub(crate) fn new(pool: &'a Pool, pooled: PooledConnection) -> Self {
        PoolGuard {
            pool,
            acquired: Some(AcquiredConnection {
                connection: pooled.connection,
                created_at: pooled.created_at,
                acquire_count: pooled.acquire_count,
            }),
        }
    }

    /// Create a new `PoolGuard` from a freshly created connection.
    pub(crate) fn new_fresh(pool: &'a Pool, connection: Connection) -> Self {
        PoolGuard {
            pool,
            acquired: Some(AcquiredConnection {
                connection,
                created_at: Instant::now(),
                acquire_count: 1,
            }),
        }
    }

    /// Access the underlying connection.
    ///
    /// Panics if the guard has already been released.
    pub fn conn(&mut self) -> &mut Connection {
        &mut self
            .acquired
            .as_mut()
            .expect("PoolGuard already released")
            .connection
    }

    /// Explicitly release the connection back to the pool.
    ///
    /// This is the **preferred** way to return a connection. It performs
    /// async cleanup (ROLLBACK if in transaction, `DISCARD ALL` / `before_return`
    /// hook) before returning the connection to the idle queue.
    ///
    /// After calling this, the guard is consumed and cannot be used again.
    pub async fn release(mut self) {
        if let Some(acquired) = self.acquired.take() {
            #[cfg(feature = "tracing")]
            tracing::debug!(target: TARGET_POOL, "Releasing connection back to pool");
            self.pool.release_with_metadata(acquired).await;
        }
    }

    /// Detach the connection from the pool.
    ///
    /// The connection is not returned to the pool. The caller takes
    /// ownership and is responsible for closing it.
    ///
    /// Useful when a connection has special state (e.g., a prepared
    /// LISTEN) that should not be reused by other pool users.
    pub fn detach(mut self) -> Connection {
        let acquired = self.acquired.take().expect("PoolGuard already released");
        let waiter = {
            let mut inner = self.pool.inner.lock();
            inner.active_count = inner.active_count.saturating_sub(1);
            inner.pop_waiter()
        };
        if let Some(tx) = waiter {
            let _ = tx.try_send(());
        }
        #[cfg(feature = "tracing")]
        tracing::debug!(target: TARGET_POOL, "Detaching connection from pool");
        acquired.connection
    }

    /// Check if this guard still holds a connection.
    pub fn is_active(&self) -> bool {
        self.acquired.is_some()
    }
}

impl<'a> Deref for PoolGuard<'a> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        &self
            .acquired
            .as_ref()
            .expect("PoolGuard already released")
            .connection
    }
}

impl<'a> DerefMut for PoolGuard<'a> {
    fn deref_mut(&mut self) -> &mut Connection {
        &mut self
            .acquired
            .as_mut()
            .expect("PoolGuard already released")
            .connection
    }
}

impl<'a> Drop for PoolGuard<'a> {
    fn drop(&mut self) {
        if let Some(acquired) = self.acquired.take() {
            let mut inner = self.pool.inner.lock();
            inner.active_count = inner.active_count.saturating_sub(1);

            // Discard if the pool is closed OR the connection is not cleanly
            // idle (e.g., open/aborted transaction, needs_recovery,
            // needs_rollback, abandoned portals, or broken transport).
            if inner.closed || !acquired.connection.is_clean_for_pool() {
                #[cfg(feature = "tracing")]
                if !inner.closed && !std::thread::panicking() {
                    tracing::warn!(
                        target: TARGET_POOL,
                        state = ?acquired.connection.state(),
                        tx_status = ?acquired.connection.transaction_status(),
                        needs_recovery = acquired.connection.needs_recovery(),
                        needs_rollback = acquired.connection.needs_rollback(),
                        "PoolGuard dropped with dirty connection; discarding connection. \
                         Prefer guard.release().await for proper cleanup."
                    );
                }
                let waiter = inner.pop_waiter();
                drop(inner);
                if let Some(tx) = waiter {
                    let _ = tx.try_send(());
                }
                drop(acquired);
                return;
            }

            // Connection is cleanly idle; return to pool marked `needs_reset`
            // so the next acquire runs reset_connection before handing it out.
            let now = Instant::now();
            inner.idle.push_back(PooledConnection {
                connection: acquired.connection,
                created_at: acquired.created_at,
                last_used_at: now,
                acquire_count: acquired.acquire_count,
                needs_reset: true,
            });
            let waiter = inner.pop_waiter();
            drop(inner);

            #[cfg(feature = "tracing")]
            if !std::thread::panicking() {
                tracing::warn!(
                    target: TARGET_POOL,
                    "PoolGuard dropped without calling release().await. \
                     Connection returned to pool and marked for reset on next acquire. \
                     Prefer guard.release().await for proper cleanup."
                );
            }

            if let Some(tx) = waiter {
                let _ = tx.try_send(());
            }
        }
    }
}

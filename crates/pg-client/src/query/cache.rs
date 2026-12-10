//! Prepared statement cache with LRU eviction.
//!
//! Automatically caches prepared statements to avoid redundant `Parse`
//! round-trips when the same SQL is executed multiple times.

use std::collections::HashMap;

use crate::query::prepared::PreparedStatement;

#[derive(Debug, Clone)]
struct CacheEntry {
    stmt: PreparedStatement,
    last_used: u64,
}

// ---------------------------------------------------------------------------
// StatementCache
// ---------------------------------------------------------------------------

/// A least-recently-used (LRU) cache for prepared statements.
///
/// The cache is keyed by SQL text. Lookups are O(1) with zero heap
/// allocations. When the cache is at capacity, inserting a new statement
/// evicts the least-recently-used entry and returns it so the caller can
/// close it on the server.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StatementCache {
    cache: HashMap<String, CacheEntry>,
    capacity: usize,
    tick: u64,
}

impl StatementCache {
    /// Create a new cache with the given capacity.
    ///
    /// A capacity of `0` disables caching.
    pub fn new(capacity: usize) -> Self {
        Self {
            cache: HashMap::with_capacity(capacity),
            capacity,
            tick: 0,
        }
    }

    /// Returns the maximum number of statements the cache will hold.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Returns the number of statements currently cached.
    pub fn len(&self) -> usize {
        self.cache.len()
    }

    /// Returns true if the cache contains no statements.
    pub fn is_empty(&self) -> bool {
        self.cache.is_empty()
    }

    fn next_tick(&mut self) -> u64 {
        self.tick = self.tick.wrapping_add(1);
        self.tick
    }

    /// Look up a prepared statement by SQL text.
    ///
    /// Returns `Some` if the statement is cached and updates its LRU recency
    /// in O(1) time with no allocations.
    pub fn get(&mut self, sql: &str) -> Option<&PreparedStatement> {
        let tick = self.next_tick();
        if let Some(entry) = self.cache.get_mut(sql) {
            entry.last_used = tick;
            Some(&entry.stmt)
        } else {
            None
        }
    }

    /// Insert a prepared statement into the cache.
    ///
    /// If `capacity == 0`, the statement is not stored and is returned
    /// immediately. If a statement for the same SQL already exists, it is
    /// replaced and returned. Otherwise, if the cache is at capacity, the
    /// least-recently-used statement is removed and returned (the caller is
    /// responsible for closing it on the server if needed).
    pub fn insert(&mut self, stmt: PreparedStatement) -> Option<PreparedStatement> {
        if self.capacity == 0 {
            return Some(stmt);
        }

        let sql = stmt.sql().to_string();
        let tick = self.next_tick();

        if let Some(existing) = self.cache.get_mut(&sql) {
            let old = std::mem::replace(&mut existing.stmt, stmt);
            existing.last_used = tick;
            return Some(old);
        }

        let evicted = if self.cache.len() >= self.capacity {
            let lru_key = self
                .cache
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(k, _)| k.clone());
            lru_key.and_then(|k| self.cache.remove(&k).map(|e| e.stmt))
        } else {
            None
        };

        self.cache.insert(
            sql,
            CacheEntry {
                stmt,
                last_used: tick,
            },
        );
        evicted
    }

    /// Remove a statement from the cache by SQL text.
    ///
    /// Returns the removed statement, if any.
    pub fn remove(&mut self, sql: &str) -> Option<PreparedStatement> {
        self.cache.remove(sql).map(|e| e.stmt)
    }

    /// Resize the cache capacity, evicting least-recently-used entries if the
    /// new capacity is smaller than the current length.
    pub fn set_capacity(&mut self, capacity: usize) -> Vec<PreparedStatement> {
        self.capacity = capacity;
        let mut evicted = Vec::new();
        while self.cache.len() > self.capacity {
            let Some(lru_key) = self
                .cache
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(entry) = self.cache.remove(&lru_key) {
                evicted.push(entry.stmt);
            }
        }
        evicted
    }

    /// Clear all entries from the cache.
    ///
    /// Returns the evicted statements. The caller is responsible for closing
    /// them on the server if needed.
    pub fn clear(&mut self) -> Vec<PreparedStatement> {
        self.cache.drain().map(|(_, e)| e.stmt).collect()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn dummy_stmt(sql: &str, name: &str) -> PreparedStatement {
        PreparedStatement {
            name: name.into(),
            sql: sql.into(),
            param_types: vec![],
            columns: Arc::new(vec![]),
            connection_id: 1,
        }
    }

    #[test]
    fn test_cache_insert_and_get() {
        let mut cache = StatementCache::new(2);
        let stmt = dummy_stmt("SELECT 1", "s1");
        assert!(cache.insert(stmt).is_none());

        assert_eq!(cache.len(), 1);
        assert!(cache.get("SELECT 1").is_some());
        assert!(cache.get("SELECT 2").is_none());
    }

    #[test]
    fn test_cache_zero_capacity() {
        let mut cache = StatementCache::new(0);
        let evicted = cache.insert(dummy_stmt("SELECT 1", "s1"));
        assert!(evicted.is_some());
        assert!(cache.is_empty());
    }

    #[test]
    fn test_cache_replace_returns_old() {
        let mut cache = StatementCache::new(2);
        assert!(cache.insert(dummy_stmt("SELECT 1", "s1")).is_none());
        let old = cache.insert(dummy_stmt("SELECT 1", "s2"));
        assert_eq!(old.unwrap().name(), "s1");
        assert_eq!(cache.get("SELECT 1").unwrap().name(), "s2");
    }

    #[test]
    fn test_cache_lru_eviction() {
        let mut cache = StatementCache::new(2);
        cache.insert(dummy_stmt("SELECT 1", "s1"));
        cache.insert(dummy_stmt("SELECT 2", "s2"));

        // Access SELECT 1 to make it MRU
        let _ = cache.get("SELECT 1");

        // Insert SELECT 3 — should evict SELECT 2 (LRU)
        let evicted = cache.insert(dummy_stmt("SELECT 3", "s3"));
        assert!(evicted.is_some());
        assert_eq!(evicted.unwrap().sql(), "SELECT 2");

        assert!(cache.get("SELECT 1").is_some());
        assert!(cache.get("SELECT 2").is_none());
        assert!(cache.get("SELECT 3").is_some());
    }

    #[test]
    fn test_cache_remove() {
        let mut cache = StatementCache::new(2);
        cache.insert(dummy_stmt("SELECT 1", "s1"));

        let removed = cache.remove("SELECT 1");
        assert!(removed.is_some());
        assert_eq!(removed.unwrap().sql(), "SELECT 1");
        assert!(cache.is_empty());
    }

    #[test]
    fn test_cache_clear() {
        let mut cache = StatementCache::new(2);
        cache.insert(dummy_stmt("SELECT 1", "s1"));
        cache.insert(dummy_stmt("SELECT 2", "s2"));

        let cleared = cache.clear();
        assert_eq!(cleared.len(), 2);
        assert!(cache.is_empty());
    }
}

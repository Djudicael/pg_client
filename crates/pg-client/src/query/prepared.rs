//! Prepared statement management.
//!
//! This module provides [`PreparedStatement`] and the [`Connection`] methods
//! for creating, caching, and closing prepared statements via the Extended
//! Query Protocol.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use fallible_iterator::FallibleIterator;

use crate::connection::{Connection, ConnectionState};
use crate::error::{PgError, PgServerError, Result};
use crate::protocol::{BackendMessage, FrontendMessage, TransactionStatus};
use crate::query::read_row_description;
use crate::query::row::FieldDescription;

/// Process-global monotonic statement ID counter so two connections never
/// accidentally collide on the same server-side prepared statement name.
static NEXT_STATEMENT_ID: AtomicU64 = AtomicU64::new(1);

// ---------------------------------------------------------------------------
// PreparedStatement
// ---------------------------------------------------------------------------

/// A server-side prepared statement.
///
/// Created via [`Connection::prepare`] or [`Connection::prepare_cached`], a
/// prepared statement is bound to the connection that created it and can be
/// executed repeatedly with different parameters via
/// [`Connection::query_prepared`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct PreparedStatement {
    pub(crate) name: String,
    pub(crate) sql: String,
    pub(crate) param_types: Vec<crate::types::Type>,
    pub(crate) columns: Arc<Vec<FieldDescription>>,
    pub(crate) connection_id: u64,
}

impl PreparedStatement {
    /// The server-side name of this prepared statement.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The SQL text used to create this statement.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// The parameter types inferred by the server.
    pub fn param_types(&self) -> &[crate::types::Type] {
        &self.param_types
    }

    /// The result column descriptions (empty for non-SELECT statements).
    pub fn columns(&self) -> &[FieldDescription] {
        &self.columns
    }
}

// ---------------------------------------------------------------------------
// Connection methods
// ---------------------------------------------------------------------------

impl Connection {
    /// Generate a process-unique prepared statement name.
    fn next_statement_name(&mut self) -> String {
        let id = NEXT_STATEMENT_ID.fetch_add(1, Ordering::Relaxed);
        format!("__pg_stmt_{id}")
    }

    /// Verify that a prepared statement belongs to this connection.
    pub(crate) fn validate_prepared_statement(&self, stmt: &PreparedStatement) -> Result<()> {
        if stmt.connection_id != self.connection_id {
            return Err(PgError::InvalidState(format!(
                "prepared statement '{}' belongs to a different connection (or a prior connection before reconnect)",
                stmt.name
            )));
        }
        Ok(())
    }

    /// Prepare a statement for repeated execution.
    ///
    /// The server parses the SQL, infers parameter types, and returns result
    /// column metadata. The returned [`PreparedStatement`] can be passed to
    /// [`Connection::query_prepared`] to execute with parameters.
    ///
    /// # Example
    /// ```ignore
    /// let stmt = conn.prepare("SELECT * FROM users WHERE id = $1").await?;
    /// let rows = conn.query_prepared(&stmt, &[&42i32]).await?;
    /// ```
    #[must_use = "prepare errors should be checked"]
    pub async fn prepare(&mut self, sql: &str) -> Result<PreparedStatement> {
        self.ensure_ready().await?;
        self.transition(ConnectionState::ActiveExtendedQuery)?;

        let name = self.next_statement_name();

        // Parse
        self.write_msg(&FrontendMessage::Parse {
            name: name.clone(),
            sql: sql.to_string(),
            param_types: vec![], // let server infer
        })
        .await?;

        // Describe (to get param types and result columns)
        self.write_msg(&FrontendMessage::Describe {
            variant: b'S',
            name: name.clone(),
        })
        .await?;

        // Sync
        self.write_msg(&FrontendMessage::Sync).await?;

        // Flush the batch
        self.flush_transport().await?;

        // Read responses
        let mut param_types = Vec::new();
        let mut columns = Vec::new();

        loop {
            let msg = self.read_msg().await?;
            if self.handle_async_message(&msg) {
                continue;
            }
            match msg {
                BackendMessage::ParseComplete => {}
                BackendMessage::ParameterDescription(body) => {
                    let mut iter = body.parameters();
                    while let Some(oid) = iter.next()? {
                        if let Some(ty) = crate::types::type_from_oid(oid) {
                            param_types.push(ty);
                        } else {
                            param_types.push(crate::types::Type::UNKNOWN);
                        }
                    }
                }
                BackendMessage::RowDescription(body) => {
                    columns = read_row_description(body)?;
                }
                BackendMessage::NoData => {
                    // Statement doesn't return rows (INSERT, UPDATE, etc.)
                }
                BackendMessage::ReadyForQuery(body) => {
                    let status = TransactionStatus::from_u8(body.status())
                        .unwrap_or(TransactionStatus::Idle);
                    self.on_ready_for_query(status);
                    break;
                }
                BackendMessage::ErrorResponse(body) => {
                    let server_err = PgServerError::from_error_body(&body).map_err(PgError::Io)?;
                    self.read_until_ready().await?;
                    let err = PgError::Server(Box::new(server_err));
                    self.mark_broken_if_needed(&err);
                    return Err(err);
                }
                _ => {}
            }
        }

        Ok(PreparedStatement {
            name,
            sql: sql.to_string(),
            param_types,
            columns: Arc::new(columns),
            connection_id: self.connection_id,
        })
    }

    /// Prepare a statement using the connection's built-in LRU
    /// [`StatementCache`](crate::query::StatementCache).
    ///
    /// If `sql` is already cached on this connection, returns the cached
    /// [`PreparedStatement`] without a server round-trip. Otherwise prepares
    /// the statement, caches it, and closes any evicted statement on the server.
    #[must_use = "prepare errors should be checked"]
    pub async fn prepare_cached(&mut self, sql: &str) -> Result<PreparedStatement> {
        if let Some(stmt) = self.statement_cache.get(sql).cloned() {
            if stmt.connection_id == self.connection_id {
                return Ok(stmt);
            }
            let _ = self.statement_cache.remove(sql);
        }

        let stmt = self.prepare(sql).await?;
        if self.statement_cache.capacity() > 0 {
            if let Some(evicted) = self.statement_cache.insert(stmt.clone()) {
                if evicted.connection_id == self.connection_id {
                    let _ = self.close_statement(&evicted).await;
                }
            }
        }
        Ok(stmt)
    }

    /// Returns the maximum capacity of the per-connection prepared statement cache.
    pub fn statement_cache_capacity(&self) -> usize {
        self.statement_cache.capacity()
    }

    /// Updates the capacity of the per-connection prepared statement cache.
    ///
    /// Set to `0` to disable caching. Any evicted statements are closed on the server.
    #[must_use = "cache resize errors should be checked"]
    pub async fn set_statement_cache_capacity(&mut self, capacity: usize) -> Result<()> {
        let evicted = self.statement_cache.set_capacity(capacity);
        for stmt in evicted {
            if stmt.connection_id == self.connection_id {
                self.close_statement(&stmt).await?;
            }
        }
        Ok(())
    }

    /// Clears the per-connection prepared statement cache and closes all cached
    /// statements on the server.
    #[must_use = "cache clear errors should be checked"]
    pub async fn clear_statement_cache(&mut self) -> Result<()> {
        let evicted = self.statement_cache.clear();
        for stmt in evicted {
            if stmt.connection_id == self.connection_id {
                self.close_statement(&stmt).await?;
            }
        }
        Ok(())
    }

    /// Deallocate a prepared statement on the server.
    #[must_use = "close errors should be checked"]
    pub async fn close_statement(&mut self, stmt: &PreparedStatement) -> Result<()> {
        self.validate_prepared_statement(stmt)?;
        self.ensure_ready().await?;
        self.transition(ConnectionState::ActiveExtendedQuery)?;

        self.write_msg(&FrontendMessage::Close {
            variant: b'S',
            name: stmt.name.clone(),
        })
        .await?;

        self.write_msg(&FrontendMessage::Sync).await?;

        // Flush the batch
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
                    let server_err = PgServerError::from_error_body(&body).map_err(PgError::Io)?;
                    self.read_until_ready().await?;
                    let err = PgError::Server(Box::new(server_err));
                    self.mark_broken_if_needed(&err);
                    return Err(err);
                }
                _ => {}
            }
        }

        // Also remove from cache if this exact statement was cached.
        if let Some(cached) = self.statement_cache.get(&stmt.sql) {
            if cached.name == stmt.name {
                let _ = self.statement_cache.remove(&stmt.sql);
            }
        }

        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn make_connection(read_data: Vec<u8>) -> Connection {
        Connection::from_mock_data(read_data)
    }

    fn build_parse_complete() -> Vec<u8> {
        vec![b'1', 0, 0, 0, 4]
    }

    fn build_parameter_description(oids: &[u32]) -> Vec<u8> {
        let mut buf = vec![b't'];
        let mut body = Vec::new();
        body.extend_from_slice(&(oids.len() as i16).to_be_bytes());
        for oid in oids {
            body.extend_from_slice(&oid.to_be_bytes());
        }
        let len = (body.len() + 4) as i32;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&body);
        buf
    }

    fn build_no_data() -> Vec<u8> {
        vec![b'n', 0, 0, 0, 4]
    }

    fn build_ready_for_query(status: u8) -> Vec<u8> {
        vec![b'Z', 0, 0, 0, 5, status]
    }

    #[tokio::test]
    async fn test_prepare_select() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_parse_complete());
        // ParameterDescription: 2 params (INT4=23, TEXT=25)
        data.extend_from_slice(&build_parameter_description(&[23, 25]));
        // RowDescription: id INT4, name TEXT
        data.extend_from_slice(&super::super::tests::build_row_description_msg(&[
            ("id", crate::types::INT4_OID),
            ("name", crate::types::TEXT_OID),
        ]));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let stmt = conn
            .prepare("SELECT * FROM users WHERE id = $1 AND name = $2")
            .await
            .unwrap();

        assert!(stmt.name().starts_with("__pg_stmt_"));
        assert_eq!(
            stmt.sql(),
            "SELECT * FROM users WHERE id = $1 AND name = $2"
        );
        assert_eq!(stmt.param_types().len(), 2);
        assert_eq!(stmt.param_types()[0], crate::types::Type::INT4);
        assert_eq!(stmt.param_types()[1], crate::types::Type::TEXT);
        assert_eq!(stmt.columns().len(), 2);
        assert_eq!(stmt.columns()[0].name(), "id");
        assert_eq!(stmt.columns()[1].name(), "name");
    }

    #[tokio::test]
    async fn test_prepare_insert() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_parse_complete());
        // ParameterDescription: 1 param (INT4=23)
        data.extend_from_slice(&build_parameter_description(&[23]));
        data.extend_from_slice(&build_no_data());
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let stmt = conn
            .prepare("INSERT INTO users (id) VALUES ($1)")
            .await
            .unwrap();

        assert_eq!(stmt.param_types().len(), 1);
        assert!(stmt.columns().is_empty());
    }

    #[tokio::test]
    async fn test_prepare_cached_reuses_without_roundtrip() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_parse_complete());
        data.extend_from_slice(&build_parameter_description(&[23]));
        data.extend_from_slice(&build_no_data());
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let stmt1 = conn.prepare_cached("SELECT $1").await.unwrap();
        // Second call has no mock data left; must hit the cache.
        let stmt2 = conn.prepare_cached("SELECT $1").await.unwrap();
        assert_eq!(stmt1.name(), stmt2.name());
    }

    #[tokio::test]
    async fn test_prepared_statement_rejected_on_different_connection() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_parse_complete());
        data.extend_from_slice(&build_parameter_description(&[23]));
        data.extend_from_slice(&build_no_data());
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn_a = make_connection(data);
        let stmt = conn_a.prepare("SELECT $1").await.unwrap();

        let mut conn_b = make_connection(Vec::new());
        let err = conn_b.query_prepared(&stmt, &[&1i32]).await.unwrap_err();
        assert!(matches!(err, PgError::InvalidState(_)));
        let close_err = conn_b.close_statement(&stmt).await.unwrap_err();
        assert!(matches!(close_err, PgError::InvalidState(_)));
    }

    #[tokio::test]
    async fn test_close_statement() {
        let mut data = Vec::new();
        data.extend_from_slice(&[b'3', 0, 0, 0, 4]); // CloseComplete
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let stmt = PreparedStatement {
            name: "__pg_stmt_1".into(),
            sql: "SELECT 1".into(),
            param_types: vec![],
            columns: Arc::new(vec![]),
            connection_id: conn.connection_id,
        };
        conn.close_statement(&stmt).await.unwrap();
        assert!(conn.is_idle());
    }
}

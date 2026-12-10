//! Parameterized query execution via the Extended Query Protocol.
//!
//! This module provides [`Connection::query_params`] and
//! [`Connection::query_prepared`] for executing queries with parameters,
//! using either text or binary encoding.
//!
//! # Wire protocol flow
//!
//! The extended query protocol sends Parse -> Bind -> Execute -> Sync as a
//! **batch** (no flush between individual messages), then flushes once before
//! reading responses. This is critical: if each message is flushed
//! individually, Nagle's algorithm on the TCP layer may delay small writes,
//! causing the server to wait for more data while the client waits for a
//! response — a protocol-level deadlock.

use std::sync::Arc;

use fallible_iterator::FallibleIterator;

use crate::connection::{Connection, ConnectionState};
use crate::error::{PgError, PgServerError, Result};
use crate::protocol::{BackendMessage, FrontendMessage, TransactionStatus};
use crate::query::prepared::PreparedStatement;
use crate::query::read_row_description;
use crate::query::result::{CommandTag, ExecuteResult, QueryResult};
use crate::query::row::{FieldDescription, Row};
use crate::types::{Format, ToSql};

// ---------------------------------------------------------------------------
// Parameter encoding helpers
// ---------------------------------------------------------------------------

/// Encode parameters as **text** (format 0).
///
/// Used for one-shot `query_params` where we don't yet know the server's
/// inferred parameter types. Each parameter is serialised as its text
/// representation; `None` maps to a NULL (represented as `None` in the
/// returned vector, which the Bind message encodes as length -1).
pub(crate) fn encode_params_text(params: &[&dyn ToSql]) -> Result<Vec<Option<Vec<u8>>>> {
    let mut values = Vec::with_capacity(params.len());
    for p in params {
        let mut buf = Vec::new();
        // Text encoding lets PostgreSQL infer the parameter type.
        let is_null = p.to_sql(&crate::types::Type::UNKNOWN, &mut buf, Format::Text)?;
        match is_null {
            crate::types::IsNull::Yes => values.push(None),
            crate::types::IsNull::No => values.push(Some(buf)),
        }
    }
    Ok(values)
}

/// Encode parameters as **binary** (format 1), validating each parameter's
/// compatibility with the server-inferred PostgreSQL type via
/// [`ToSql::to_sql_checked`].
///
/// Used for `query_prepared` where the [`PreparedStatement`] already stores
/// the parameter types. NULL values are represented as `None` in the
/// returned vector.
pub(crate) fn encode_params_binary(
    params: &[&dyn ToSql],
    param_types: &[crate::types::Type],
) -> Result<Vec<Option<Vec<u8>>>> {
    if params.len() != param_types.len() {
        return Err(PgError::Config(format!(
            "parameter count mismatch: expected {}, got {}",
            param_types.len(),
            params.len()
        )));
    }

    let mut values = Vec::with_capacity(params.len());
    for (p, ty) in params.iter().zip(param_types.iter()) {
        let mut buf = Vec::new();
        let is_null = p.to_sql_checked(ty, &mut buf, Format::Binary)?;
        match is_null {
            crate::types::IsNull::Yes => values.push(None),
            crate::types::IsNull::No => values.push(Some(buf)),
        }
    }
    Ok(values)
}

// ---------------------------------------------------------------------------
// Connection methods
// ---------------------------------------------------------------------------

impl Connection {
    /// Execute a parameterized query (one-shot extended query).
    ///
    /// Uses the unnamed prepared statement and unnamed portal. Parameters are
    /// sent in **text** format (the server infers types from the SQL). Result
    /// columns are requested in **binary** format where supported.
    ///
    /// # Example
    /// ```ignore
    /// let result = conn
    ///     .query_params("SELECT * FROM users WHERE id = $1", &[&42i32])
    ///     .await?;
    /// ```
    #[must_use = "query results should be checked for errors"]
    pub async fn query_params(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<QueryResult> {
        self.run_params_query(sql, params, true).await
    }

    /// Execute a parameterized statement that does not return rows.
    ///
    /// Any returned rows are discarded without buffering.
    #[must_use = "execute results should be checked for errors"]
    pub async fn execute_params(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<ExecuteResult> {
        let result = self.run_params_query(sql, params, false).await?;
        Ok(ExecuteResult::new(result.command_tag().clone()))
    }

    async fn run_params_query(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
        collect_rows: bool,
    ) -> Result<QueryResult> {
        self.ensure_ready().await?;
        let param_values = encode_params_text(params)?;
        self.transition(ConnectionState::ActiveExtendedQuery)?;

        // Batch: Parse + Bind + Describe + Execute + Sync (no flush between)
        self.write_msg(&FrontendMessage::Parse {
            name: String::new(),
            sql: sql.to_string(),
            param_types: vec![],
        })
        .await?;

        self.write_msg(&FrontendMessage::Bind {
            portal: String::new(),
            statement: String::new(),
            param_formats: vec![crate::protocol::FormatCode::Text],
            params: param_values,
            result_formats: vec![crate::protocol::FormatCode::Binary],
        })
        .await?;

        self.write_msg(&FrontendMessage::Describe {
            variant: b'P',
            name: String::new(),
        })
        .await?;

        self.write_msg(&FrontendMessage::Execute {
            portal: String::new(),
            max_rows: 0,
        })
        .await?;

        self.write_msg(&FrontendMessage::Sync).await?;
        self.flush_transport().await?;

        self.read_extended_query_result(collect_rows).await
    }

    /// Execute a parameterized query and return a streaming result.
    ///
    /// Unlike [`query_params`](Self::query_params), this does **not** buffer
    /// all rows. Rows are fetched one at a time as the consumer calls
    /// [`RowStream::next`](crate::RowStream::next).
    ///
    /// Uses the extended query protocol (Parse, Bind, Describe, Execute, and
    /// Sync). The ParseComplete, BindComplete, and RowDescription/NoData
    /// preamble is consumed eagerly so that parameter-binding errors are
    /// surfaced during this call rather than lazily during stream iteration.
    #[must_use = "stream errors should be checked"]
    pub async fn query_params_stream(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<crate::query::stream::RowStream<'_>> {
        use crate::query::stream::RowStream;

        #[cfg(feature = "tracing")]
        tracing::debug!(
            target: crate::tracing_ext::TARGET_QUERY,
            sql_len = sql.len(),
            param_count = params.len(),
            protocol = "extended",
            "Executing parameterized query"
        );
        #[cfg(feature = "tracing")]
        tracing::trace!(target: crate::tracing_ext::TARGET_QUERY, sql = %sql, "Full SQL text");

        self.ensure_ready().await?;
        let param_values = encode_params_text(params)?;
        self.transition(ConnectionState::Streaming)?;

        // Batch: Parse + Bind + Describe + Execute + Sync (no flush between)
        self.write_msg(&FrontendMessage::Parse {
            name: String::new(),
            sql: sql.to_string(),
            param_types: vec![],
        })
        .await?;

        self.write_msg(&FrontendMessage::Bind {
            portal: String::new(),
            statement: String::new(),
            param_formats: vec![crate::protocol::FormatCode::Text],
            params: param_values,
            result_formats: vec![crate::protocol::FormatCode::Binary],
        })
        .await?;

        self.write_msg(&FrontendMessage::Describe {
            variant: b'P',
            name: String::new(),
        })
        .await?;

        self.write_msg(&FrontendMessage::Execute {
            portal: String::new(),
            max_rows: 0,
        })
        .await?;

        self.write_msg(&FrontendMessage::Sync).await?;
        self.flush_transport().await?;

        // Read the preamble: ParseComplete, BindComplete, RowDescription/NoData.
        // Errors during Parse/Bind are surfaced eagerly here rather than lazily
        // in the stream.
        let mut columns: Option<Arc<Vec<FieldDescription>>> = None;
        loop {
            let msg = self.read_msg().await?;
            if self.handle_async_message(&msg) {
                continue;
            }
            match msg {
                BackendMessage::ParseComplete => {}
                BackendMessage::BindComplete => {}
                BackendMessage::RowDescription(body) => {
                    columns = Some(Arc::new(read_row_description(body)?));
                    break;
                }
                BackendMessage::NoData => {
                    break;
                }
                BackendMessage::CommandComplete(body) => {
                    let tag = CommandTag::new(body.tag().unwrap_or("").into());
                    return Ok(RowStream::new_extended_finishing(self, columns, tag));
                }
                BackendMessage::EmptyQueryResponse => {
                    return Ok(RowStream::new_extended_finishing(
                        self,
                        columns,
                        CommandTag::default(),
                    ));
                }
                BackendMessage::ReadyForQuery(body) => {
                    let status = TransactionStatus::from_u8(body.status())
                        .unwrap_or(TransactionStatus::Idle);
                    self.on_ready_for_query(status);
                    return Ok(RowStream::new_extended_done(
                        self,
                        columns,
                        CommandTag::default(),
                    ));
                }
                BackendMessage::ErrorResponse(body) => {
                    let server_err = PgServerError::from_error_body(&body).map_err(PgError::Io)?;
                    self.read_until_ready().await?;
                    let err = PgError::Server(Box::new(server_err));
                    self.mark_broken_if_needed(&err);
                    return Err(err);
                }
                BackendMessage::CopyInResponse(_) => {
                    self.health.mark_broken();
                    self.state = ConnectionState::Closed;
                    return Err(PgError::Protocol(crate::protocol::ProtocolError::ProtocolViolation("unexpected CopyInResponse during query_params_stream; use Connection::copy_in instead".into())));
                }
                _ => {}
            }
        }

        Ok(RowStream::new_extended_receiving(self, columns))
    }

    /// Execute a previously prepared statement with parameters.
    ///
    /// Parameters are validated against the statement's inferred types and
    /// encoded in **binary** format. Results are requested in **binary** format.
    #[must_use = "query results should be checked for errors"]
    pub async fn query_prepared(
        &mut self,
        stmt: &PreparedStatement,
        params: &[&dyn ToSql],
    ) -> Result<QueryResult> {
        self.run_prepared_query(stmt, params, true).await
    }

    /// Execute a previously prepared statement that does not return rows.
    ///
    /// Any returned rows are discarded without buffering.
    #[must_use = "execute results should be checked for errors"]
    pub async fn execute_prepared(
        &mut self,
        stmt: &PreparedStatement,
        params: &[&dyn ToSql],
    ) -> Result<ExecuteResult> {
        let result = self.run_prepared_query(stmt, params, false).await?;
        Ok(ExecuteResult::new(result.command_tag().clone()))
    }

    async fn run_prepared_query(
        &mut self,
        stmt: &PreparedStatement,
        params: &[&dyn ToSql],
        collect_rows: bool,
    ) -> Result<QueryResult> {
        self.validate_prepared_statement(stmt)?;
        self.ensure_ready().await?;
        let param_values = encode_params_binary(params, &stmt.param_types)?;
        self.transition(ConnectionState::ActiveExtendedQuery)?;

        // Batch: Bind + Describe + Execute + Sync
        self.write_msg(&FrontendMessage::Bind {
            portal: String::new(),
            statement: stmt.name.clone(),
            param_formats: vec![crate::protocol::FormatCode::Binary],
            params: param_values,
            result_formats: vec![crate::protocol::FormatCode::Binary],
        })
        .await?;

        self.write_msg(&FrontendMessage::Describe {
            variant: b'P',
            name: String::new(),
        })
        .await?;

        self.write_msg(&FrontendMessage::Execute {
            portal: String::new(),
            max_rows: 0,
        })
        .await?;

        self.write_msg(&FrontendMessage::Sync).await?;
        self.flush_transport().await?;

        self.read_extended_query_result(collect_rows).await
    }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

impl Connection {
    /// Read an extended-query result set from the wire.
    ///
    /// Transitions back to `Idle` only upon receiving `ReadyForQuery` (via
    /// `on_ready_for_query`), so transport/protocol errors leave broken
    /// connections marked `Closed`.
    async fn read_extended_query_result(&mut self, collect_rows: bool) -> Result<QueryResult> {
        let mut columns: Option<Arc<Vec<FieldDescription>>> = None;
        let mut rows: Vec<Row> = Vec::new();
        let mut tag = None;

        loop {
            let msg = self.read_msg().await?;
            if self.handle_async_message(&msg) {
                continue;
            }
            match msg {
                BackendMessage::ParseComplete => {}
                BackendMessage::BindComplete => {}
                BackendMessage::NoData => {}

                BackendMessage::RowDescription(body) => {
                    columns = Some(Arc::new(read_row_description(body)?));
                }
                BackendMessage::DataRow(body) => {
                    if collect_rows {
                        if columns.is_none() {
                            // Server omitted RowDescription; synthesize column metadata.
                            let mut col_count = 0usize;
                            let mut iter = body.ranges();
                            while iter.next()?.is_some() {
                                col_count += 1;
                            }
                            let synthetic: Vec<FieldDescription> = (0..col_count)
                                .map(|i| {
                                    FieldDescription::new(
                                        format!("col{i}"),
                                        0,
                                        0,
                                        0, // UNKNOWN OID
                                        -1,
                                        -1,
                                        1, // binary format
                                    )
                                })
                                .collect();
                            columns = Some(Arc::new(synthetic));
                        }
                        rows.push(Row::from_data_row(
                            columns.clone().unwrap_or_default(),
                            body,
                        )?);
                    }
                }
                BackendMessage::CommandComplete(body) => {
                    tag = Some(CommandTag::new(body.tag().unwrap_or("").into()));
                }
                BackendMessage::EmptyQueryResponse => {
                    tag = Some(CommandTag::new("".into()));
                }
                BackendMessage::ErrorResponse(body) => {
                    let server_err = PgServerError::from_error_body(&body).map_err(PgError::Io)?;
                    self.read_until_ready().await?;
                    let err = PgError::Server(Box::new(server_err));
                    self.mark_broken_if_needed(&err);
                    return Err(err);
                }
                BackendMessage::CopyInResponse(_) => {
                    self.health.mark_broken();
                    self.state = ConnectionState::Closed;
                    return Err(PgError::Protocol(crate::protocol::ProtocolError::ProtocolViolation("unexpected CopyInResponse during extended query; use Connection::copy_in instead".into())));
                }
                BackendMessage::ReadyForQuery(body) => {
                    let status = TransactionStatus::from_u8(body.status())
                        .unwrap_or(TransactionStatus::Idle);
                    self.on_ready_for_query(status);
                    break;
                }
                _ => {}
            }
        }

        Ok(QueryResult::new(
            rows,
            tag.unwrap_or_default(),
            columns.unwrap_or_default(),
        ))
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

    fn build_bind_complete() -> Vec<u8> {
        vec![b'2', 0, 0, 0, 4]
    }

    fn build_row_description_msg(fields: &[(&str, u32)]) -> Vec<u8> {
        let mut buf = vec![b'T'];
        let mut body = Vec::new();
        body.extend_from_slice(&(fields.len() as i16).to_be_bytes());
        for (name, type_oid) in fields {
            body.extend_from_slice(name.as_bytes());
            body.push(0);
            body.extend_from_slice(&0u32.to_be_bytes()); // table_oid
            body.extend_from_slice(&0i16.to_be_bytes()); // column_id
            body.extend_from_slice(&type_oid.to_be_bytes()); // type_oid
            body.extend_from_slice(&(-1i16).to_be_bytes()); // type_size
            body.extend_from_slice(&(-1i32).to_be_bytes()); // type_modifier
            body.extend_from_slice(&0i16.to_be_bytes()); // format
        }
        let len = (body.len() + 4) as i32;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&body);
        buf
    }

    fn build_data_row_msg(values: &[Option<&str>]) -> Vec<u8> {
        let mut buf = vec![b'D'];
        let mut body = Vec::new();
        body.extend_from_slice(&(values.len() as i16).to_be_bytes());
        for val in values {
            match val {
                Some(v) => {
                    let bytes = v.as_bytes();
                    body.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    body.extend_from_slice(bytes);
                }
                None => {
                    body.extend_from_slice(&(-1i32).to_be_bytes());
                }
            }
        }
        let len = (body.len() + 4) as i32;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&body);
        buf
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

    fn build_error_response_msg(code: &str, message: &str) -> Vec<u8> {
        let mut buf = vec![b'E'];
        let mut body = Vec::new();
        body.push(b'S');
        body.extend_from_slice(b"ERROR");
        body.push(0);
        body.push(b'C');
        body.extend_from_slice(code.as_bytes());
        body.push(0);
        body.push(b'M');
        body.extend_from_slice(message.as_bytes());
        body.push(0);
        body.push(0);
        let len = (body.len() + 4) as i32;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&body);
        buf
    }

    #[tokio::test]
    async fn test_query_params_select() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_parse_complete());
        data.extend_from_slice(&build_bind_complete());
        data.extend_from_slice(&build_row_description_msg(&[(
            "val",
            crate::types::INT4_OID,
        )]));
        data.extend_from_slice(&build_data_row_msg(&[Some("42")]));
        data.extend_from_slice(&build_command_complete_msg("SELECT 1"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let result = conn.query_params("SELECT $1", &[&42i32]).await.unwrap();
        assert_eq!(result.len(), 1);
        let v: i32 = result.rows()[0].get(0).unwrap();
        assert_eq!(v, 42);
    }

    #[tokio::test]
    async fn test_query_params_insert() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_parse_complete());
        data.extend_from_slice(&build_bind_complete());
        data.extend_from_slice(&build_command_complete_msg("INSERT 0 1"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let result = conn
            .execute_params("INSERT INTO t (id) VALUES ($1)", &[&1i32])
            .await
            .unwrap();
        assert_eq!(result.rows_affected(), Some(1));
    }

    #[tokio::test]
    async fn test_query_params_insert_two_params() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_parse_complete());
        data.extend_from_slice(&build_bind_complete());
        data.extend_from_slice(&build_command_complete_msg("INSERT 0 1"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let result = conn
            .execute_params(
                "INSERT INTO t (id, name) VALUES ($1, $2)",
                &[&200i32, &"param_insert"],
            )
            .await
            .unwrap();
        assert_eq!(result.rows_affected(), Some(1));
    }

    #[tokio::test]
    async fn test_query_prepared_select() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_bind_complete());
        data.extend_from_slice(&build_row_description_msg(&[(
            "val",
            crate::types::INT4_OID,
        )]));
        data.extend_from_slice(&build_data_row_msg(&[Some("99")]));
        data.extend_from_slice(&build_command_complete_msg("SELECT 1"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let stmt = PreparedStatement {
            name: "__pg_stmt_1".into(),
            sql: "SELECT $1".into(),
            param_types: vec![crate::types::Type::INT4],
            columns: Arc::new(vec![]),
            connection_id: conn.connection_id,
        };
        let result = conn.query_prepared(&stmt, &[&99i32]).await.unwrap();
        assert_eq!(result.len(), 1);
        let v: i32 = result.rows()[0].get(0).unwrap();
        assert_eq!(v, 99);
    }

    #[tokio::test]
    async fn test_query_prepared_rejects_mismatched_param_type_without_wedging_state() {
        let mut conn = make_connection(Vec::new());
        let stmt = PreparedStatement {
            name: "__pg_stmt_1".into(),
            sql: "SELECT $1::int4".into(),
            param_types: vec![crate::types::Type::INT4],
            columns: Arc::new(vec![]),
            connection_id: conn.connection_id,
        };

        // Passing &str where INT4 is expected must fail BEFORE writing anything
        let err = conn.query_prepared(&stmt, &[&"1234"]).await.unwrap_err();
        assert!(matches!(err, PgError::TypeConversion(_)));
        // Connection must remain cleanly Idle
        assert!(conn.is_idle());
    }

    #[tokio::test]
    async fn test_query_params_transport_error_marks_broken_not_idle() {
        // Empty mock data triggers UnexpectedEof while reading responses.
        let mut conn = make_connection(Vec::new());
        let err = conn.query_params("SELECT $1", &[&1i32]).await.unwrap_err();
        assert!(err.is_connection_broken());
        assert!(conn.is_closed());
        assert!(!conn.is_healthy());
    }

    #[tokio::test]
    async fn test_query_params_error() {
        let mut data = Vec::new();
        let mut body = Vec::new();
        body.extend_from_slice(b"SERROR\0");
        body.extend_from_slice(b"C42601\0");
        body.extend_from_slice(b"Msyntax error\0");
        body.push(0);
        let len = (body.len() + 4) as u32;
        data.push(b'E');
        data.extend_from_slice(&len.to_be_bytes());
        data.extend_from_slice(&body);
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let result = conn.query_params("BAD $1", &[&1i32]).await;
        assert!(matches!(result, Err(PgError::Server(_))));
        assert!(conn.is_idle());
    }

    #[tokio::test]
    async fn test_query_params_stream() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_parse_complete());
        data.extend_from_slice(&build_bind_complete());
        data.extend_from_slice(&build_row_description_msg(&[
            ("id", crate::types::INT4_OID),
            ("name", crate::types::TEXT_OID),
        ]));
        data.extend_from_slice(&build_data_row_msg(&[Some("1"), Some("Alice")]));
        data.extend_from_slice(&build_data_row_msg(&[Some("2"), Some("Bob")]));
        data.extend_from_slice(&build_command_complete_msg("SELECT 2"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut stream = conn
            .query_params_stream("SELECT * FROM users WHERE id > $1", &[&0i32])
            .await
            .unwrap();

        let row1 = stream.next().await.unwrap().unwrap();
        assert_eq!(row1.get::<i32>(0).unwrap(), 1);
        assert_eq!(row1.get::<String>(1).unwrap(), "Alice");

        let row2 = stream.next().await.unwrap().unwrap();
        assert_eq!(row2.get::<i32>(0).unwrap(), 2);
        assert_eq!(row2.get::<String>(1).unwrap(), "Bob");

        assert!(stream.next().await.unwrap().is_none());
        assert!(stream.is_done());
    }

    #[tokio::test]
    async fn test_query_params_stream_error() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_parse_complete());
        data.extend_from_slice(&build_bind_complete());
        data.extend_from_slice(&build_error_response_msg("23505", "duplicate key value"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let result = conn
            .query_params_stream("INSERT INTO t VALUES ($1)", &[&1i32])
            .await;
        assert!(result.is_err());
        match result {
            Err(PgError::Server(e)) => {
                assert_eq!(e.code(), "23505");
            }
            _ => panic!("expected server error"),
        }
    }

    #[tokio::test]
    async fn test_query_params_stream_no_data() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_parse_complete());
        data.extend_from_slice(&build_bind_complete());
        let nodata = vec![b'n', 0, 0, 0, 4];
        data.extend_from_slice(&nodata);
        data.extend_from_slice(&build_command_complete_msg("INSERT 0 1"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut stream = conn
            .query_params_stream("INSERT INTO t VALUES ($1)", &[&1i32])
            .await
            .unwrap();

        assert!(stream.next().await.unwrap().is_none());
        assert!(stream.is_done());
    }

    #[tokio::test]
    async fn test_query_params_stream_immediate_command_complete_does_not_hang() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_parse_complete());
        data.extend_from_slice(&build_bind_complete());
        data.extend_from_slice(&build_command_complete_msg("INSERT 0 1"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut stream = conn
            .query_params_stream("INSERT INTO t VALUES ($1)", &[&1i32])
            .await
            .unwrap();

        assert!(stream.next().await.unwrap().is_none());
        assert!(stream.is_done());
        assert_eq!(stream.command_tag().unwrap().as_str(), "INSERT 0 1");
        drop(stream);
        assert!(conn.is_idle());
    }
}

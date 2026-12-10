//! Pipelined extended query execution.
//!
//! A [`Pipeline`] batches multiple parameterized queries into a single
//! round-trip, reducing latency when multiple independent queries need to
//! execute.
//!
//! # Example
//! ```ignore
//! let results = conn.pipeline()
//!     .query("SELECT $1", &[&1i32])?
//!     .query("SELECT $1", &[&2i32])?
//!     .finish()
//!     .await?;
//! ```

use std::sync::Arc;

use crate::connection::{Connection, ConnectionState};
use crate::error::{PgError, PgServerError, Result};
use crate::protocol::{BackendMessage, FrontendMessage, TransactionStatus};
use crate::query::params::encode_params_text;
use crate::query::read_row_description;
use crate::query::result::{CommandTag, QueryResult};
use crate::query::row::{FieldDescription, Row};

// ---------------------------------------------------------------------------
// Pipeline types
// ---------------------------------------------------------------------------

/// A single operation in a pipeline.
#[derive(Debug)]
pub(crate) enum PipelineOp {
    /// A query that returns rows.
    Query {
        sql: String,
        params: Vec<Option<Vec<u8>>>,
    },
    /// A statement that does not return rows.
    Execute {
        sql: String,
        params: Vec<Option<Vec<u8>>>,
    },
}

/// The result of a single pipeline operation.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum PipelineResult {
    /// A query returned rows.
    Query(QueryResult),
    /// A statement completed without returning rows.
    Execute(CommandTag),
}

// ---------------------------------------------------------------------------
// Pipeline builder
// ---------------------------------------------------------------------------

/// A builder for pipelined extended-query operations.
///
/// Created via [`Connection::pipeline`]. All operations are buffered locally
/// until [`Pipeline::finish`] is called, at which point they are sent to the
/// server in a single batch followed by one `Sync`.
#[non_exhaustive]
pub struct Pipeline<'a> {
    conn: &'a mut Connection,
    ops: Vec<PipelineOp>,
}

impl<'a> Pipeline<'a> {
    pub(crate) fn new(conn: &'a mut Connection) -> Self {
        Self {
            conn,
            ops: Vec::new(),
        }
    }

    /// Add a query operation that returns rows.
    pub fn query(mut self, sql: &str, params: &[&dyn crate::types::ToSql]) -> Result<Self> {
        let values = encode_params_text(params)?;
        self.ops.push(PipelineOp::Query {
            sql: sql.to_string(),
            params: values,
        });
        Ok(self)
    }

    /// Add an execute operation that does not return rows.
    pub fn execute(mut self, sql: &str, params: &[&dyn crate::types::ToSql]) -> Result<Self> {
        let values = encode_params_text(params)?;
        self.ops.push(PipelineOp::Execute {
            sql: sql.to_string(),
            params: values,
        });
        Ok(self)
    }

    /// Send all buffered operations and collect results.
    ///
    /// Operations are sent as a single pipeline:
    /// ```text
    /// Parse | Bind | Describe | Execute | ... | Parse | Bind | Describe | Execute | Sync
    /// ```
    #[must_use = "pipeline errors should be checked"]
    pub async fn finish(self) -> Result<Vec<PipelineResult>> {
        let conn = self.conn;
        if self.ops.is_empty() {
            return Ok(Vec::new());
        }

        conn.ensure_ready().await?;
        conn.transition(ConnectionState::ActiveExtendedQuery)?;

        // Record op kinds before consuming self.ops by value (avoiding cloning sql & params).
        let op_is_query: Vec<bool> = self
            .ops
            .iter()
            .map(|op| matches!(op, PipelineOp::Query { .. }))
            .collect();

        // Send all operations as a batch
        for op in self.ops {
            let (sql, params) = match op {
                PipelineOp::Query { sql, params } | PipelineOp::Execute { sql, params } => {
                    (sql, params)
                }
            };

            conn.write_msg(&FrontendMessage::Parse {
                name: String::new(),
                sql,
                param_types: vec![],
            })
            .await?;

            conn.write_msg(&FrontendMessage::Bind {
                portal: String::new(),
                statement: String::new(),
                param_formats: vec![crate::protocol::FormatCode::Text],
                params,
                result_formats: vec![crate::protocol::FormatCode::Binary],
            })
            .await?;

            conn.write_msg(&FrontendMessage::Describe {
                variant: b'P',
                name: String::new(),
            })
            .await?;

            conn.write_msg(&FrontendMessage::Execute {
                portal: String::new(),
                max_rows: 0,
            })
            .await?;
        }

        // Single Sync at the end
        conn.write_msg(&FrontendMessage::Sync).await?;
        conn.flush_transport().await?;

        // Read results
        let mut results = Vec::with_capacity(op_is_query.len());
        let mut current_op = 0usize;
        let mut current_columns: Option<Arc<Vec<FieldDescription>>> = None;
        let mut current_rows: Vec<Row> = Vec::new();

        loop {
            let msg = conn.read_msg().await?;
            if conn.handle_async_message(&msg) {
                continue;
            }
            match msg {
                BackendMessage::ParseComplete => {}
                BackendMessage::BindComplete => {}
                BackendMessage::NoData => {
                    current_columns = None;
                    current_rows.clear();
                }
                BackendMessage::RowDescription(body) => {
                    current_columns = Some(Arc::new(read_row_description(body)?));
                    current_rows.clear();
                }
                BackendMessage::DataRow(body) => {
                    if op_is_query.get(current_op).copied().unwrap_or(false) {
                        current_rows.push(Row::from_data_row(
                            current_columns.clone().unwrap_or_default(),
                            body,
                        )?);
                    }
                }
                BackendMessage::CommandComplete(body) => {
                    let tag = CommandTag::new(body.tag().unwrap_or("").into());
                    match op_is_query.get(current_op) {
                        Some(true) => {
                            results.push(PipelineResult::Query(QueryResult::new(
                                std::mem::take(&mut current_rows),
                                tag,
                                current_columns.take().unwrap_or_default(),
                            )));
                        }
                        Some(false) => {
                            current_rows.clear();
                            current_columns = None;
                            results.push(PipelineResult::Execute(tag));
                        }
                        None => {
                            current_rows.clear();
                            current_columns = None;
                        }
                    }
                    current_op += 1;
                }
                BackendMessage::EmptyQueryResponse => {
                    current_rows.clear();
                    current_columns = None;
                    match op_is_query.get(current_op) {
                        Some(true) => {
                            results.push(PipelineResult::Query(QueryResult::new(
                                Vec::new(),
                                CommandTag::new("".into()),
                                Arc::new(Vec::new()),
                            )));
                        }
                        Some(false) => {
                            results.push(PipelineResult::Execute(CommandTag::new("".into())));
                        }
                        None => {}
                    }
                    current_op += 1;
                }
                BackendMessage::ErrorResponse(body) => {
                    let server_err = PgServerError::from_error_body(&body).map_err(PgError::Io)?;
                    conn.read_until_ready().await?;
                    let err = PgError::Server(Box::new(server_err));
                    conn.mark_broken_if_needed(&err);
                    return Err(err);
                }
                BackendMessage::CopyInResponse(_) => {
                    conn.health.mark_broken();
                    conn.state = ConnectionState::Closed;
                    return Err(PgError::Protocol(
                        crate::protocol::ProtocolError::ProtocolViolation(
                            "unexpected CopyInResponse during pipeline execution".into(),
                        ),
                    ));
                }
                BackendMessage::ReadyForQuery(body) => {
                    let status = TransactionStatus::from_u8(body.status())
                        .unwrap_or(TransactionStatus::Idle);
                    conn.on_ready_for_query(status);
                    break;
                }
                _ => {}
            }
        }

        Ok(results)
    }
}

// ---------------------------------------------------------------------------
// Connection method
// ---------------------------------------------------------------------------

impl Connection {
    /// Start building a pipeline of extended-query operations.
    ///
    /// See [`Pipeline`] for details.
    pub fn pipeline(&mut self) -> Pipeline<'_> {
        Pipeline::new(self)
    }
}

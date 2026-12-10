//! Cursor support for fetching large result sets in batches.
//!
//! A [`Cursor`] executes a portal with a limited `max_rows` count and
//! provides `fetch_next()` to retrieve subsequent batches until the result
//! set is exhausted.
//!
//! A [`CursorStream`] wraps a cursor and yields rows one at a time,
//! automatically fetching the next batch when the current batch is exhausted.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::connection::{Connection, ConnectionState};
use crate::error::{PgError, PgServerError, Result};
use crate::protocol::{BackendMessage, FrontendMessage, TransactionStatus};
use crate::query::params::encode_params_text;
use crate::query::read_row_description;
use crate::query::result::CommandTag;
use crate::query::row::{FieldDescription, Row};

/// Process-global monotonic portal ID counter.
static NEXT_PORTAL_ID: AtomicU64 = AtomicU64::new(1);

fn next_portal_name() -> String {
    let id = NEXT_PORTAL_ID.fetch_add(1, Ordering::Relaxed);
    format!("__pg_portal_{id}")
}

// ---------------------------------------------------------------------------
// Cursor
// ---------------------------------------------------------------------------

/// A cursor for fetching a large result set in batches.
///
/// Created via [`Connection::query_cursor`]. Each call to [`Cursor::fetch_next`]
/// returns the next batch of rows. Explicit [`Cursor::close`] is recommended so
/// the portal is closed (and any cursor-owned transaction committed) immediately;
/// if dropped without calling `close()`, any auto-started transaction is marked
/// for automatic rollback (or the portal is queued for closing on the next
/// operation).
#[non_exhaustive]
pub struct Cursor<'a> {
    conn: &'a mut Connection,
    portal_name: String,
    columns: Arc<Vec<FieldDescription>>,
    fetch_size: i32,
    done: bool,
    closed: bool,
    /// Whether this cursor started the transaction and should commit on close.
    owns_transaction: bool,
}

impl<'a> Cursor<'a> {
    /// Fetch the next batch of rows.
    ///
    /// Returns an empty vector when all rows have been consumed.
    #[must_use = "cursor errors should be checked"]
    pub async fn fetch_next(&mut self) -> Result<Vec<Row>> {
        if self.done || self.closed {
            return Ok(Vec::new());
        }

        self.conn.transition(ConnectionState::ActiveExtendedQuery)?;

        self.conn
            .write_msg(&FrontendMessage::Execute {
                portal: self.portal_name.clone(),
                max_rows: self.fetch_size,
            })
            .await?;

        self.conn.write_msg(&FrontendMessage::Sync).await?;
        self.conn.flush_transport().await?;

        let mut rows = Vec::new();

        loop {
            let msg = self.conn.read_msg().await?;
            if self.conn.handle_async_message(&msg) {
                continue;
            }
            match msg {
                BackendMessage::RowDescription(body) => {
                    self.columns = Arc::new(read_row_description(body)?);
                }
                BackendMessage::DataRow(body) => {
                    rows.push(Row::from_data_row(self.columns.clone(), body)?);
                }
                BackendMessage::CommandComplete(_) | BackendMessage::EmptyQueryResponse => {
                    self.done = true;
                }
                BackendMessage::PortalSuspended => {
                    // More rows available; portal remains open
                }
                BackendMessage::ReadyForQuery(body) => {
                    let status = TransactionStatus::from_u8(body.status())
                        .unwrap_or(TransactionStatus::Idle);
                    self.conn.on_ready_for_query(status);
                    break;
                }
                BackendMessage::ErrorResponse(body) => {
                    let server_err = PgServerError::from_error_body(&body).map_err(PgError::Io)?;
                    self.conn.read_until_ready().await?;
                    let err = PgError::Server(Box::new(server_err));
                    self.conn.mark_broken_if_needed(&err);
                    return Err(err);
                }
                BackendMessage::CopyInResponse(_) => {
                    self.conn.health.mark_broken();
                    self.conn.state = ConnectionState::Closed;
                    return Err(PgError::Protocol(
                        crate::protocol::ProtocolError::ProtocolViolation(
                            "unexpected CopyInResponse during cursor fetch".into(),
                        ),
                    ));
                }
                _ => {}
            }
        }

        Ok(rows)
    }

    /// Close the cursor, releasing the portal on the server.
    ///
    /// If the cursor automatically started a transaction (because no
    /// transaction was active when the cursor was created), the transaction
    /// is committed (or rolled back if the transaction aborted).
    #[must_use = "cursor close errors should be checked"]
    pub async fn close(mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }

        if !self.portal_name.is_empty() && self.conn.transaction_status != TransactionStatus::Failed
        {
            let portal = std::mem::take(&mut self.portal_name);
            self.conn.close_portal_by_name(&portal).await?;
        } else {
            self.portal_name.clear();
        }

        if self.owns_transaction {
            if self.conn.transaction_status == TransactionStatus::Failed {
                self.conn.rollback_internal().await?;
            } else if self.conn.transaction_status != TransactionStatus::Idle {
                self.conn.execute("COMMIT").await?;
            }
        }

        self.done = true;
        self.closed = true;
        Ok(())
    }

    /// Returns true if all rows have been fetched.
    pub fn is_done(&self) -> bool {
        self.done
    }
}

impl<'a> Drop for Cursor<'a> {
    fn drop(&mut self) {
        if self.closed || self.conn.is_closed() {
            return;
        }
        if self.conn.state() != ConnectionState::Idle {
            self.conn.needs_recovery = true;
        }
        if self.owns_transaction {
            self.conn.needs_rollback = true;
        } else if !self.portal_name.is_empty() {
            self.conn
                .pending_close_portals
                .push(std::mem::take(&mut self.portal_name));
        }
    }
}

// ---------------------------------------------------------------------------
// CursorStream
// ---------------------------------------------------------------------------

/// Internal state of the cursor stream.
#[derive(Debug)]
enum CursorStreamState {
    /// Rows are available in the buffer or more can be fetched.
    Active,
    /// All rows have been consumed and the cursor is closed.
    Done { command_tag: CommandTag },
    /// An error occurred.
    Error,
}

/// A streaming cursor that yields rows one at a time from a portal.
///
/// Unlike [`Cursor`] which returns batches of rows, `CursorStream` provides
/// a row-by-row iterator interface. When the current batch is exhausted,
/// it automatically fetches the next batch from the server.
///
/// When all rows have been yielded (`next()` returns `Ok(None)`), the portal is
/// closed automatically and any cursor-owned transaction is committed.
///
/// If the stream is dropped early (for example, by breaking out of a
/// `while let Some(row) = stream.next().await?` loop), the connection remains
/// usable without hanging: any cursor-owned transaction is rolled back (or the
/// portal is closed inside a user transaction) automatically before the next
/// operation on the connection.
#[non_exhaustive]
pub struct CursorStream<'a> {
    conn: &'a mut Connection,
    portal_name: String,
    columns: Arc<Vec<FieldDescription>>,
    fetch_size: i32,
    state: CursorStreamState,
    /// Rows buffered from the current batch, waiting to be yielded.
    buffered_rows: Vec<Row>,
    /// Whether this cursor started the transaction and should commit on close.
    owns_transaction: bool,
    /// Whether the portal (and owned transaction, if any) has been closed.
    closed: bool,
}

impl<'a> CursorStream<'a> {
    /// Create a new `CursorStream` from an already-set-up portal.
    pub(crate) fn new(
        conn: &'a mut Connection,
        portal_name: String,
        columns: Arc<Vec<FieldDescription>>,
        fetch_size: i32,
        owns_transaction: bool,
    ) -> Self {
        CursorStream {
            conn,
            portal_name,
            columns,
            fetch_size,
            state: CursorStreamState::Active,
            buffered_rows: Vec::new(),
            owns_transaction,
            closed: false,
        }
    }

    /// Fetch the next row from the stream.
    ///
    /// Returns `Ok(Some(row))` when a row is available, `Ok(None)` when the
    /// stream is exhausted (closing the portal and committing any cursor-owned
    /// transaction), and `Err(...)` on a server or protocol error.
    /// After returning `None` or `Err`, subsequent calls return `None`.
    #[must_use = "cursor stream errors should be checked"]
    pub async fn next(&mut self) -> Result<Option<Row>> {
        loop {
            match self.state {
                CursorStreamState::Done { .. } | CursorStreamState::Error => {
                    if let Some(row) = self.buffered_rows.pop() {
                        return Ok(Some(row));
                    }
                    if !self.closed {
                        self.close_portal().await?;
                    }
                    return Ok(None);
                }

                CursorStreamState::Active => {
                    if let Some(row) = self.buffered_rows.pop() {
                        return Ok(Some(row));
                    }

                    // Buffer is empty — fetch the next batch from the server
                    self.conn.transition(ConnectionState::ActiveExtendedQuery)?;

                    self.conn
                        .write_msg(&FrontendMessage::Execute {
                            portal: self.portal_name.clone(),
                            max_rows: self.fetch_size,
                        })
                        .await?;

                    self.conn.write_msg(&FrontendMessage::Sync).await?;
                    self.conn.flush_transport().await?;

                    let mut command_tag: Option<CommandTag> = None;
                    let mut rows: Vec<Row> = Vec::new();

                    loop {
                        let msg = match self.conn.read_msg().await {
                            Ok(m) => m,
                            Err(e) => {
                                self.state = CursorStreamState::Error;
                                return Err(e);
                            }
                        };
                        if self.conn.handle_async_message(&msg) {
                            continue;
                        }
                        match msg {
                            BackendMessage::RowDescription(body) => {
                                self.columns = Arc::new(read_row_description(body)?);
                            }
                            BackendMessage::DataRow(body) => {
                                rows.push(Row::from_data_row(self.columns.clone(), body)?);
                            }
                            BackendMessage::CommandComplete(body) => {
                                command_tag =
                                    Some(CommandTag::new(body.tag().unwrap_or("").into()));
                            }
                            BackendMessage::EmptyQueryResponse => {
                                command_tag = Some(CommandTag::default());
                            }
                            BackendMessage::PortalSuspended => {
                                // More rows available; portal remains open
                            }
                            BackendMessage::ReadyForQuery(body) => {
                                let status = TransactionStatus::from_u8(body.status())
                                    .unwrap_or(TransactionStatus::Idle);
                                self.conn.on_ready_for_query(status);
                                break;
                            }
                            BackendMessage::ErrorResponse(body) => {
                                let server_err =
                                    PgServerError::from_error_body(&body).map_err(PgError::Io)?;
                                self.conn.read_until_ready().await?;
                                self.state = CursorStreamState::Error;
                                let err = PgError::Server(Box::new(server_err));
                                self.conn.mark_broken_if_needed(&err);
                                return Err(err);
                            }
                            BackendMessage::CopyInResponse(_) => {
                                self.state = CursorStreamState::Error;
                                self.conn.health.mark_broken();
                                self.conn.state = ConnectionState::Closed;
                                return Err(PgError::Protocol(
                                    crate::protocol::ProtocolError::ProtocolViolation(
                                        "unexpected CopyInResponse during cursor stream fetch"
                                            .into(),
                                    ),
                                ));
                            }
                            _ => {}
                        }
                    }

                    if let Some(tag) = command_tag {
                        self.state = CursorStreamState::Done { command_tag: tag };
                    }

                    if rows.is_empty() && !self.is_done() {
                        continue;
                    }

                    rows.reverse();
                    self.buffered_rows = rows;

                    if let Some(row) = self.buffered_rows.pop() {
                        return Ok(Some(row));
                    }

                    // Stream is done and yielded all rows; close portal & commit owned tx.
                    if !self.closed {
                        self.close_portal().await?;
                    }
                    return Ok(None);
                }
            }
        }
    }

    /// Get the column metadata for the current result set.
    pub fn columns(&self) -> &[FieldDescription] {
        &self.columns
    }

    /// Returns true if the stream has been fully consumed or encountered an error.
    pub fn is_done(&self) -> bool {
        matches!(
            self.state,
            CursorStreamState::Done { .. } | CursorStreamState::Error
        )
    }

    /// Get the command tag after the stream ends.
    pub fn command_tag(&self) -> Option<&CommandTag> {
        match &self.state {
            CursorStreamState::Done { command_tag } => Some(command_tag),
            _ => None,
        }
    }

    /// Consume the remaining rows in the stream, discarding them, and close
    /// the cursor portal.
    #[must_use = "consume errors should be checked"]
    pub async fn consume(mut self) -> Result<CommandTag> {
        while self.next().await?.is_some() {}
        if !self.closed {
            self.close_portal().await?;
        }
        match &self.state {
            CursorStreamState::Done { command_tag } => Ok(command_tag.clone()),
            _ => Ok(CommandTag::default()),
        }
    }

    /// Close the portal on the server and commit (or roll back on error) the
    /// transaction if we own it.
    async fn close_portal(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }

        let in_error = matches!(self.state, CursorStreamState::Error);

        if !self.portal_name.is_empty() && self.conn.transaction_status != TransactionStatus::Failed
        {
            let portal = std::mem::take(&mut self.portal_name);
            self.conn.close_portal_by_name(&portal).await?;
        } else {
            self.portal_name.clear();
        }

        if self.owns_transaction {
            if in_error || self.conn.transaction_status == TransactionStatus::Failed {
                if self.conn.transaction_status != TransactionStatus::Idle {
                    self.conn.rollback_internal().await?;
                }
            } else if self.conn.transaction_status != TransactionStatus::Idle {
                self.conn.execute("COMMIT").await?;
            }
        }

        self.closed = true;
        if matches!(self.state, CursorStreamState::Active) {
            self.state = CursorStreamState::Done {
                command_tag: CommandTag::default(),
            };
        }
        Ok(())
    }
}

impl<'a> Drop for CursorStream<'a> {
    fn drop(&mut self) {
        if self.closed || self.conn.is_closed() {
            return;
        }
        // Only mark needs_recovery if a wire exchange was interrupted mid-flight.
        // Between fetches the connection is Idle with ReadyForQuery already consumed.
        if self.conn.state() != ConnectionState::Idle {
            self.conn.needs_recovery = true;
        }
        if self.owns_transaction {
            self.conn.needs_rollback = true;
        } else if !self.portal_name.is_empty() {
            self.conn
                .pending_close_portals
                .push(std::mem::take(&mut self.portal_name));
        }
    }
}

// ---------------------------------------------------------------------------
// Connection methods
// ---------------------------------------------------------------------------

impl Connection {
    async fn open_cursor_portal(
        &mut self,
        sql: &str,
        params: &[&dyn crate::types::ToSql],
        fetch_size: i32,
    ) -> Result<(String, Arc<Vec<FieldDescription>>, bool)> {
        if fetch_size <= 0 {
            return Err(PgError::Config(format!(
                "cursor fetch_size must be positive, got {fetch_size}"
            )));
        }

        self.ensure_ready().await?;
        let param_values = encode_params_text(params)?;

        // Named portals only survive within a transaction. Start one if
        // we're not already in a transaction.
        let need_transaction = self.transaction_status == TransactionStatus::Idle;
        if need_transaction {
            self.execute("BEGIN").await?;
        }

        let portal_name = next_portal_name();

        let setup_res: Result<Arc<Vec<FieldDescription>>> = async {
            self.transition(ConnectionState::ActiveExtendedQuery)?;

            self.write_msg(&FrontendMessage::Parse {
                name: String::new(),
                sql: sql.to_string(),
                param_types: vec![],
            })
            .await?;

            self.write_msg(&FrontendMessage::Bind {
                portal: portal_name.clone(),
                statement: String::new(),
                param_formats: vec![crate::protocol::FormatCode::Text],
                params: param_values,
                result_formats: vec![crate::protocol::FormatCode::Binary],
            })
            .await?;

            self.write_msg(&FrontendMessage::Describe {
                variant: b'P',
                name: portal_name.clone(),
            })
            .await?;

            self.write_msg(&FrontendMessage::Sync).await?;
            self.flush_transport().await?;

            let mut columns: Option<Arc<Vec<FieldDescription>>> = None;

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
                    BackendMessage::ReadyForQuery(body) => {
                        let status = TransactionStatus::from_u8(body.status())
                            .unwrap_or(TransactionStatus::Idle);
                        self.on_ready_for_query(status);
                        break;
                    }
                    BackendMessage::ErrorResponse(body) => {
                        let server_err =
                            PgServerError::from_error_body(&body).map_err(PgError::Io)?;
                        self.read_until_ready().await?;
                        let err = PgError::Server(Box::new(server_err));
                        self.mark_broken_if_needed(&err);
                        return Err(err);
                    }
                    BackendMessage::CopyInResponse(_) => {
                        self.health.mark_broken();
                        self.state = ConnectionState::Closed;
                        return Err(PgError::Protocol(
                            crate::protocol::ProtocolError::ProtocolViolation(
                                "unexpected CopyInResponse while opening cursor".into(),
                            ),
                        ));
                    }
                    _ => {}
                }
            }

            Ok(columns.unwrap_or_default())
        }
        .await;

        match setup_res {
            Ok(columns) => Ok((portal_name, columns, need_transaction)),
            Err(err) => {
                // Clean up the auto-started transaction so it never leaks.
                if need_transaction && !self.is_closed() {
                    if self.state == ConnectionState::Idle
                        && self.transaction_status != TransactionStatus::Idle
                    {
                        let _ = self.rollback_internal().await;
                    } else if self.transaction_status != TransactionStatus::Idle {
                        self.needs_rollback = true;
                    }
                }
                Err(err)
            }
        }
    }

    /// Open a cursor for a parameterized query.
    ///
    /// The query is parsed and bound to a named portal. The first batch of
    /// rows is fetched via [`Cursor::fetch_next`].
    ///
    /// **Important:** Named portals only survive within a transaction
    /// block. If no transaction is active, this method automatically
    /// begins one so the portal remains valid across `fetch_next` calls.
    /// The transaction is committed when [`Cursor::close`] is called, or rolled
    /// back automatically if the cursor is dropped early.
    #[must_use = "cursor errors should be checked"]
    pub async fn query_cursor(
        &mut self,
        sql: &str,
        params: &[&dyn crate::types::ToSql],
        fetch_size: i32,
    ) -> Result<Cursor<'_>> {
        let (portal_name, columns, need_transaction) =
            self.open_cursor_portal(sql, params, fetch_size).await?;

        Ok(Cursor {
            conn: self,
            portal_name,
            columns,
            fetch_size,
            done: false,
            closed: false,
            owns_transaction: need_transaction,
        })
    }

    /// Open a streaming cursor for a parameterized query.
    ///
    /// Like [`Connection::query_cursor`], but returns a [`CursorStream`] that
    /// yields rows one at a time instead of in batches. When the current batch
    /// is exhausted, the next batch is automatically fetched from the server.
    ///
    /// **Important:** Named portals only survive within a transaction
    /// block. If no transaction is active, this method automatically
    /// begins one so the portal remains valid. The transaction is committed
    /// when the stream finishes (`next()` returns `Ok(None)`) or `consume()`
    /// completes, and rolled back automatically if dropped early.
    #[must_use = "cursor stream errors should be checked"]
    pub async fn query_cursor_stream(
        &mut self,
        sql: &str,
        params: &[&dyn crate::types::ToSql],
        fetch_size: i32,
    ) -> Result<CursorStream<'_>> {
        let (portal_name, columns, need_transaction) =
            self.open_cursor_portal(sql, params, fetch_size).await?;

        Ok(CursorStream::new(
            self,
            portal_name,
            columns,
            fetch_size,
            need_transaction,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_command_complete(tag: &str) -> Vec<u8> {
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

    fn build_row_desc(name: &str, oid: u32) -> Vec<u8> {
        let mut buf = vec![b'T'];
        let mut body = Vec::new();
        body.extend_from_slice(&1i16.to_be_bytes());
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(&0u32.to_be_bytes());
        body.extend_from_slice(&0i16.to_be_bytes());
        body.extend_from_slice(&oid.to_be_bytes());
        body.extend_from_slice(&(-1i16).to_be_bytes());
        body.extend_from_slice(&(-1i32).to_be_bytes());
        body.extend_from_slice(&0i16.to_be_bytes());
        buf.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        buf.extend_from_slice(&body);
        buf
    }

    fn build_data_row(val: &str) -> Vec<u8> {
        let mut buf = vec![b'D'];
        let mut body = Vec::new();
        body.extend_from_slice(&1i16.to_be_bytes());
        body.extend_from_slice(&(val.len() as i32).to_be_bytes());
        body.extend_from_slice(val.as_bytes());
        buf.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        buf.extend_from_slice(&body);
        buf
    }

    fn build_error(code: &str, msg: &str) -> Vec<u8> {
        let mut buf = vec![b'E'];
        let mut body = Vec::new();
        body.push(b'S');
        body.extend_from_slice(b"ERROR\0");
        body.push(b'C');
        body.extend_from_slice(code.as_bytes());
        body.push(0);
        body.push(b'M');
        body.extend_from_slice(msg.as_bytes());
        body.push(0);
        body.push(0);
        buf.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        buf.extend_from_slice(&body);
        buf
    }

    #[tokio::test]
    async fn test_cursor_stream_drop_between_fetches_does_not_set_needs_recovery_and_rolls_back() {
        let mut data = Vec::new();
        // 1. BEGIN
        data.extend_from_slice(&build_command_complete("BEGIN"));
        data.extend_from_slice(&build_ready(b'T'));
        // 2. Parse/Bind/Describe/Sync
        data.extend_from_slice(&[b'1', 0, 0, 0, 4]); // ParseComplete
        data.extend_from_slice(&[b'2', 0, 0, 0, 4]); // BindComplete
        data.extend_from_slice(&build_row_desc("v", crate::types::INT4_OID));
        data.extend_from_slice(&build_ready(b'T'));
        // 3. First fetch (PortalSuspended)
        data.extend_from_slice(&build_data_row("1"));
        data.extend_from_slice(&[b's', 0, 0, 0, 4]); // PortalSuspended
        data.extend_from_slice(&build_ready(b'T'));
        // 4. Subsequent ROLLBACK + next query after dropping CursorStream early
        data.extend_from_slice(&build_command_complete("ROLLBACK"));
        data.extend_from_slice(&build_ready(b'I'));
        data.extend_from_slice(&build_row_desc("v", crate::types::INT4_OID));
        data.extend_from_slice(&build_data_row("42"));
        data.extend_from_slice(&build_command_complete("SELECT 1"));
        data.extend_from_slice(&build_ready(b'I'));

        let mut conn = Connection::from_mock_data(data);
        {
            let mut stream = conn
                .query_cursor_stream("SELECT v FROM t", &[], 1)
                .await
                .unwrap();
            let row = stream.next().await.unwrap().unwrap();
            assert_eq!(row.get::<i32>(0).unwrap(), 1);
            // Break out early and drop stream
        }

        // Between fetches conn was Idle: must NOT set needs_recovery (which would hang)!
        assert!(!conn.needs_recovery());
        // Owned transaction was not committed: must schedule rollback!
        assert!(conn.needs_rollback());
        assert!(!conn.is_clean_for_pool());

        // Next query automatically rolls back the leaked transaction and succeeds cleanly.
        let res = conn.query("SELECT 42").await.unwrap();
        assert_eq!(res.rows()[0].get::<i32>(0).unwrap(), 42);
        assert_eq!(conn.transaction_status(), TransactionStatus::Idle);
        assert!(!conn.needs_rollback());
    }

    #[tokio::test]
    async fn test_cursor_stream_next_to_eof_commits_owned_transaction() {
        let mut data = Vec::new();
        // 1. BEGIN
        data.extend_from_slice(&build_command_complete("BEGIN"));
        data.extend_from_slice(&build_ready(b'T'));
        // 2. Parse/Bind/Describe/Sync
        data.extend_from_slice(&[b'1', 0, 0, 0, 4]);
        data.extend_from_slice(&[b'2', 0, 0, 0, 4]);
        data.extend_from_slice(&build_row_desc("v", crate::types::INT4_OID));
        data.extend_from_slice(&build_ready(b'T'));
        // 3. Single fetch returns 1 row + CommandComplete
        data.extend_from_slice(&build_data_row("7"));
        data.extend_from_slice(&build_command_complete("SELECT 1"));
        data.extend_from_slice(&build_ready(b'T'));
        // 4. Auto Close 'P' + Sync
        data.extend_from_slice(&[b'3', 0, 0, 0, 4]); // CloseComplete
        data.extend_from_slice(&build_ready(b'T'));
        // 5. Auto COMMIT
        data.extend_from_slice(&build_command_complete("COMMIT"));
        data.extend_from_slice(&build_ready(b'I'));

        let mut conn = Connection::from_mock_data(data);
        let mut values = Vec::new();
        {
            let mut stream = conn
                .query_cursor_stream("SELECT v FROM t", &[], 10)
                .await
                .unwrap();
            while let Some(row) = stream.next().await.unwrap() {
                values.push(row.get::<i32>(0).unwrap());
            }
        }
        assert_eq!(values, vec![7]);
        assert_eq!(conn.transaction_status(), TransactionStatus::Idle);
        assert!(!conn.needs_rollback());
        assert!(!conn.needs_recovery());
        assert!(conn.is_clean_for_pool());
    }

    #[tokio::test]
    async fn test_cursor_open_error_rolls_back_auto_begin() {
        let mut data = Vec::new();
        // 1. BEGIN succeeds
        data.extend_from_slice(&build_command_complete("BEGIN"));
        data.extend_from_slice(&build_ready(b'T'));
        // 2. Parse fails with syntax error
        data.extend_from_slice(&build_error("42601", "syntax error"));
        data.extend_from_slice(&build_ready(b'E'));
        // 3. Automatic ROLLBACK
        data.extend_from_slice(&build_command_complete("ROLLBACK"));
        data.extend_from_slice(&build_ready(b'I'));

        let mut conn = Connection::from_mock_data(data);
        let res = conn.query_cursor("BAD SQL", &[], 10).await;
        assert!(res.is_err());
        drop(res);
        assert_eq!(conn.transaction_status(), TransactionStatus::Idle);
        assert!(conn.is_clean_for_pool());
    }

    #[tokio::test]
    async fn test_cursor_drop_schedules_rollback() {
        let mut data = Vec::new();
        // 1. BEGIN
        data.extend_from_slice(&build_command_complete("BEGIN"));
        data.extend_from_slice(&build_ready(b'T'));
        // 2. Parse/Bind/Describe/Sync
        data.extend_from_slice(&[b'1', 0, 0, 0, 4]);
        data.extend_from_slice(&[b'2', 0, 0, 0, 4]);
        data.extend_from_slice(&build_row_desc("v", crate::types::INT4_OID));
        data.extend_from_slice(&build_ready(b'T'));

        let mut conn = Connection::from_mock_data(data);
        {
            let _cursor = conn.query_cursor("SELECT 1", &[], 10).await.unwrap();
        }
        assert!(conn.needs_rollback());
        assert!(!conn.needs_recovery());
    }

    #[tokio::test]
    async fn test_cursor_rejects_non_positive_fetch_size() {
        let mut conn = Connection::from_mock_data(Vec::new());
        let err = conn.query_cursor("SELECT 1", &[], 0).await.err().unwrap();
        assert!(matches!(err, PgError::Config(_)));
        assert_eq!(conn.transaction_status(), TransactionStatus::Idle);
    }
}

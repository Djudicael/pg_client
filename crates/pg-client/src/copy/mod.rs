//! PostgreSQL COPY protocol — bulk data import / export.
//!
//! This module provides [`CopyIn`] (client -> server) and [`CopyOut`]
//! (server -> client) for high-performance bulk data transfer.
//!
//! # Example — COPY IN (text)
//! ```ignore
//! let mut copy = conn.copy_in("COPY my_table FROM STDIN").await?;
//! copy.write_row(&["1", "alice"]).await?;
//! copy.write_row(&["2", "bob"]).await?;
//! let rows = copy.finish().await?;
//! ```
//!
//! # Example — COPY OUT (text)
//! ```ignore
//! let mut copy = conn.copy_out("COPY my_table TO STDOUT").await?;
//! while let Some(chunk) = copy.read_next().await? {
//!     process(&chunk);
//! }
//! ```

use std::borrow::Cow;

use fallible_iterator::FallibleIterator;

use crate::connection::{Connection, ConnectionState};
use crate::error::{PgError, PgServerError, Result};
use crate::protocol::{BackendMessage, FrontendMessage, TransactionStatus};

#[cfg(feature = "tracing")]
use crate::tracing_ext::TARGET_COPY;

mod binary;

pub use binary::BinaryCopyWriter;

/// Flush threshold for buffered `CopyIn::write` calls (64 KiB).
const COPY_IN_FLUSH_THRESHOLD: usize = 64 * 1024;

// ---------------------------------------------------------------------------
// SQL escaping & COPY text / CSV helpers
// ---------------------------------------------------------------------------

/// Escape a single-quoted SQL string literal value (`'` -> `''`).
fn escape_sql_literal(s: &str) -> String {
    s.replace('\'', "''")
}

/// Escape a single character inside a single-quoted SQL literal.
fn escape_sql_char(c: char) -> String {
    if c == '\'' {
        "''".to_string()
    } else {
        c.to_string()
    }
}

/// Append a field escaped according to PostgreSQL COPY text format rules.
fn push_copy_text_escaped(out: &mut String, val: &str) {
    for ch in val.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\x0b' => out.push_str("\\v"),
            other => out.push(other),
        }
    }
}

/// Unescape a single PostgreSQL COPY text format field.
///
/// Returns `None` for `\N` (SQL NULL) and `Some(unescaped)` otherwise.
fn unescape_copy_text_field(raw: &str) -> Option<Cow<'_, str>> {
    if raw == "\\N" {
        return None;
    }
    if !raw.contains('\\') {
        return Some(Cow::Borrowed(raw));
    }

    let mut out = String::with_capacity(raw.len());
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'\\' {
            // Safe to copy UTF-8 slices between backslashes
            let start = i;
            while i < bytes.len() && bytes[i] != b'\\' {
                i += 1;
            }
            out.push_str(&raw[start..i]);
            continue;
        }

        i += 1;
        if i >= bytes.len() {
            out.push('\\');
            break;
        }

        match bytes[i] {
            b'b' => {
                out.push('\x08');
                i += 1;
            }
            b'f' => {
                out.push('\x0c');
                i += 1;
            }
            b'n' => {
                out.push('\n');
                i += 1;
            }
            b'r' => {
                out.push('\r');
                i += 1;
            }
            b't' => {
                out.push('\t');
                i += 1;
            }
            b'v' => {
                out.push('\x0b');
                i += 1;
            }
            b'\\' => {
                out.push('\\');
                i += 1;
            }
            b'0'..=b'7' => {
                // Up to 3 octal digits
                let mut val = 0u32;
                let mut digits = 0;
                while i < bytes.len() && digits < 3 && matches!(bytes[i], b'0'..=b'7') {
                    val = (val << 3) | u32::from(bytes[i] - b'0');
                    i += 1;
                    digits += 1;
                }
                if let Some(ch) = char::from_u32(val & 0xff) {
                    out.push(ch);
                }
            }
            b'x' => {
                i += 1;
                let mut val = 0u32;
                let mut digits = 0;
                while i < bytes.len() && digits < 2 {
                    if let Some(d) = (bytes[i] as char).to_digit(16) {
                        val = (val << 4) | d;
                        i += 1;
                        digits += 1;
                    } else {
                        break;
                    }
                }
                if digits > 0 {
                    if let Some(ch) = char::from_u32(val) {
                        out.push(ch);
                    }
                } else {
                    out.push('x');
                }
            }
            _ => {
                // Decode full UTF-8 char after backslash
                let ch = raw[i..].chars().next().unwrap();
                out.push(ch);
                i += ch.len_utf8();
            }
        }
    }

    Some(Cow::Owned(out))
}

/// Parse a single CSV line into fields (used by unit tests and single-line helpers).
#[cfg(test)]
fn parse_csv_line(line: &str, delimiter: char, quote: char) -> Vec<String> {
    let mut parser = CsvStreamParser::new(delimiter, quote);
    let mut rows = Vec::new();
    parser
        .feed(line, |r| {
            rows.push(r.to_vec());
            Ok(())
        })
        .unwrap();
    parser
        .finish(|r| {
            rows.push(r.to_vec());
            Ok(())
        })
        .unwrap();
    rows.into_iter().next().unwrap_or_default()
}

/// Streaming RFC-4180 / PostgreSQL CSV record parser that properly handles
/// quoted newlines, escaped doubled quotes, CRLF/LF line endings, trailing
/// empty fields, and chunk splits across arbitrary UTF-8 boundaries.
struct CsvStreamParser {
    delimiter: char,
    quote: char,
    in_quotes: bool,
    /// Saw a quote while inside quotes; waiting to see if the next char is
    /// another quote (escaped quote) or ends the quoted field.
    pending_quote: bool,
    /// Saw `\r` outside quotes; waiting to see if `\n` follows.
    pending_cr: bool,
    current_field: String,
    current_row: Vec<String>,
    row_has_data: bool,
}

impl CsvStreamParser {
    fn new(delimiter: char, quote: char) -> Self {
        Self {
            delimiter,
            quote,
            in_quotes: false,
            pending_quote: false,
            pending_cr: false,
            current_field: String::new(),
            current_row: Vec::new(),
            row_has_data: false,
        }
    }

    fn emit_row<F>(&mut self, f: &mut F) -> Result<()>
    where
        F: FnMut(&[String]) -> Result<()>,
    {
        self.current_row
            .push(std::mem::take(&mut self.current_field));
        let row = std::mem::take(&mut self.current_row);
        self.row_has_data = false;
        f(&row)
    }

    fn feed<F>(&mut self, text: &str, mut f: F) -> Result<()>
    where
        F: FnMut(&[String]) -> Result<()>,
    {
        for ch in text.chars() {
            if self.pending_cr {
                self.pending_cr = false;
                if ch == '\n' {
                    // Complete CRLF line terminator
                    if self.row_has_data {
                        self.emit_row(&mut f)?;
                    }
                    continue;
                }
                // Bare `\r` acted as a line terminator; emit prior row and
                // continue processing `ch`.
                if self.row_has_data {
                    self.emit_row(&mut f)?;
                }
            }

            if self.pending_quote {
                self.pending_quote = false;
                if ch == self.quote {
                    // Escaped doubled quote inside quoted field
                    self.current_field.push(self.quote);
                    continue;
                }
                // Previous quote ended the quoted field; fall through to
                // unquoted handling for `ch`.
                self.in_quotes = false;
            }

            if self.in_quotes {
                if ch == self.quote {
                    self.pending_quote = true;
                } else {
                    self.current_field.push(ch);
                }
                continue;
            }

            // Unquoted state
            if ch == self.delimiter {
                self.row_has_data = true;
                self.current_row
                    .push(std::mem::take(&mut self.current_field));
            } else if ch == self.quote && self.current_field.is_empty() {
                self.row_has_data = true;
                self.in_quotes = true;
            } else if ch == '\n' {
                if self.row_has_data {
                    self.emit_row(&mut f)?;
                }
            } else if ch == '\r' {
                self.pending_cr = true;
            } else {
                self.row_has_data = true;
                self.current_field.push(ch);
            }
        }
        Ok(())
    }

    fn finish<F>(&mut self, mut f: F) -> Result<()>
    where
        F: FnMut(&[String]) -> Result<()>,
    {
        if self.pending_quote {
            self.pending_quote = false;
            self.in_quotes = false;
        }
        if self.in_quotes {
            return Err(PgError::Protocol(
                crate::protocol::ProtocolError::ProtocolViolation(
                    "unterminated quoted field in COPY OUT CSV stream".into(),
                ),
            ));
        }
        if self.pending_cr {
            self.pending_cr = false;
        }
        if self.row_has_data {
            self.emit_row(&mut f)?;
        }
        Ok(())
    }
}

/// Decode as much valid UTF-8 as possible from the front of `buf`, returning
/// an error on truly invalid UTF-8 while retaining any incomplete trailing
/// multi-byte sequence (1-3 bytes) for the next chunk.
fn drain_valid_utf8_prefix(buf: &mut Vec<u8>) -> Result<String> {
    if buf.is_empty() {
        return Ok(String::new());
    }
    match std::str::from_utf8(buf) {
        Ok(s) => {
            let out = s.to_string();
            buf.clear();
            Ok(out)
        }
        Err(err) => {
            if err.error_len().is_some() {
                return Err(PgError::Protocol(
                    crate::protocol::ProtocolError::ProtocolViolation(format!(
                        "invalid UTF-8 in COPY OUT stream: {err}"
                    )),
                ));
            }
            let valid_up_to = err.valid_up_to();
            let out = std::str::from_utf8(&buf[..valid_up_to])
                .expect("valid_up_to is guaranteed valid UTF-8")
                .to_string();
            buf.drain(..valid_up_to);
            Ok(out)
        }
    }
}

// ---------------------------------------------------------------------------
// CopyFormat
// ---------------------------------------------------------------------------

/// Supported COPY formats.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum CopyFormat {
    /// Text format (tab-separated, newline-terminated rows).
    #[default]
    Text,
    /// CSV format with options.
    Csv {
        /// Field delimiter (default `,`).
        delimiter: char,
        /// String representing NULL (default empty string).
        null: String,
        /// Whether to include a header row.
        header: bool,
        /// Quote character (default `"`).
        quote: char,
        /// Escape character (default `"`).
        escape: char,
    },
    /// Binary format.
    Binary,
}

impl CopyFormat {
    /// Returns the SQL `WITH (...)` clause fragment for this format.
    ///
    /// Single quotes in `delimiter`, `null`, `quote`, and `escape` are escaped
    /// as `''` to prevent SQL injection.
    pub fn to_sql_options(&self) -> String {
        match self {
            CopyFormat::Text => String::new(),
            CopyFormat::Csv {
                delimiter,
                null,
                header,
                quote,
                escape,
            } => {
                format!(
                    "WITH (FORMAT csv, DELIMITER '{}', NULL '{}', HEADER {}, QUOTE '{}', ESCAPE '{}')",
                    escape_sql_char(*delimiter),
                    escape_sql_literal(null),
                    header,
                    escape_sql_char(*quote),
                    escape_sql_char(*escape),
                )
            }
            CopyFormat::Binary => "WITH (FORMAT binary)".to_string(),
        }
    }
}

// ---------------------------------------------------------------------------
// CopyIn
// ---------------------------------------------------------------------------

/// A writer for a COPY IN operation.
///
/// Created via [`Connection::copy_in`]. Data is buffered in the transport
/// write buffer and flushed automatically when the buffer threshold is reached
/// or when [`finish`](Self::finish) / [`cancel`](Self::cancel) is called.
#[non_exhaustive]
pub struct CopyIn<'a> {
    conn: &'a mut Connection,
    format: u8,
    column_formats: Vec<u16>,
    buffered_bytes: usize,
    done: bool,
}

impl<'a> CopyIn<'a> {
    /// The overall format code for this COPY operation.
    ///
    /// `0` = text, `1` = binary.
    pub fn format(&self) -> u8 {
        self.format
    }

    /// Per-column format codes.
    pub fn column_formats(&self) -> &[u16] {
        &self.column_formats
    }

    /// Send a raw chunk of COPY data.
    ///
    /// Writes directly to the transport buffer without cloning `data` or
    /// flushing on every call; automatically flushes once buffered data reaches
    /// 64 KiB.
    #[must_use = "copy write errors should be checked"]
    pub async fn write(&mut self, data: &[u8]) -> Result<()> {
        if self.done {
            return Err(PgError::InvalidState(
                "COPY IN operation has already finished or been cancelled".into(),
            ));
        }
        #[cfg(feature = "tracing")]
        tracing::trace!(target: TARGET_COPY, chunk_len = data.len(), "COPY IN: writing data chunk");

        if let Err(e) = self
            .conn
            .codec
            .write_copy_data(&mut self.conn.transport, data)
            .await
        {
            let err: PgError = e.into();
            self.conn.mark_broken_if_needed(&err);
            self.done = true;
            return Err(err);
        }

        self.buffered_bytes = self.buffered_bytes.saturating_add(data.len() + 5);
        if self.buffered_bytes >= COPY_IN_FLUSH_THRESHOLD {
            self.buffered_bytes = 0;
            if let Err(err) = self.conn.flush_transport().await {
                self.done = true;
                return Err(err);
            }
        }
        Ok(())
    }

    /// Flush any buffered COPY IN chunks to the server.
    #[must_use = "copy flush errors should be checked"]
    pub async fn flush(&mut self) -> Result<()> {
        self.buffered_bytes = 0;
        self.conn.flush_transport().await
    }

    /// Send a single text-format row.
    ///
    /// Special characters (`\`, `\t`, `\n`, `\r`, `\x08`, `\x0c`, `\x0b`) are
    /// escaped according to PostgreSQL COPY text format rules, columns are
    /// separated with `\t`, and the row is terminated with `\n`.
    ///
    /// To include SQL `NULL` values (`\N`), use
    /// [`write_row_with_null`](Self::write_row_with_null).
    #[must_use = "copy write errors should be checked"]
    pub async fn write_row(&mut self, columns: &[&str]) -> Result<()> {
        let mut line = String::new();
        for (i, col) in columns.iter().enumerate() {
            if i > 0 {
                line.push('\t');
            }
            push_copy_text_escaped(&mut line, col);
        }
        line.push('\n');
        self.write(line.as_bytes()).await
    }

    /// Send a single text-format row with NULL support.
    ///
    /// `None` values are written as `\N` (PostgreSQL's default COPY text NULL
    /// marker); `Some(val)` values are escaped per PostgreSQL text COPY rules.
    #[must_use = "copy write errors should be checked"]
    pub async fn write_row_with_null(&mut self, columns: &[Option<&str>]) -> Result<()> {
        let mut line = String::new();
        for (i, col) in columns.iter().enumerate() {
            if i > 0 {
                line.push('\t');
            }
            match col {
                Some(val) => push_copy_text_escaped(&mut line, val),
                None => line.push_str("\\N"),
            }
        }
        line.push('\n');
        self.write(line.as_bytes()).await
    }

    /// Send a single CSV-format row.
    ///
    /// Uses PostgreSQL CSV format rules: fields containing the delimiter,
    /// quote character, newline, or matching the default empty NULL string
    /// (`""`) are wrapped in quotes so they are never misinterpreted as SQL
    /// NULL; quotes inside quoted fields are doubled.
    ///
    /// **Note:** This method cannot represent NULL values. Use
    /// [`write_csv_row_with_null`](Self::write_csv_row_with_null) if you need
    /// NULL support.
    #[must_use = "copy write errors should be checked"]
    pub async fn write_csv_row(
        &mut self,
        columns: &[&str],
        delimiter: char,
        quote: char,
    ) -> Result<()> {
        let mut line = String::new();
        for (i, col) in columns.iter().enumerate() {
            if i > 0 {
                line.push(delimiter);
            }
            // Quote empty strings so PostgreSQL CSV mode doesn't interpret them as NULL
            let needs_quote = col.is_empty()
                || col.contains(delimiter)
                || col.contains(quote)
                || col.contains('\n')
                || col.contains('\r');
            if needs_quote {
                line.push(quote);
                for ch in col.chars() {
                    if ch == quote {
                        line.push(quote);
                    }
                    line.push(ch);
                }
                line.push(quote);
            } else {
                line.push_str(col);
            }
        }
        line.push('\n');
        self.write(line.as_bytes()).await
    }

    /// Send a single CSV-format row with NULL support.
    ///
    /// Like [`write_csv_row`](Self::write_csv_row), but each column is an
    /// `Option<&str>`. `None` values are written unquoted as `null_string`
    /// (typically `""` for the default PostgreSQL CSV NULL representation).
    /// Non-NULL values equal to `null_string` are quoted so PostgreSQL does not
    /// interpret them as NULL.
    #[must_use = "copy write errors should be checked"]
    pub async fn write_csv_row_with_null(
        &mut self,
        columns: &[Option<&str>],
        delimiter: char,
        quote: char,
        null_string: &str,
    ) -> Result<()> {
        let mut line = String::new();
        for (i, col) in columns.iter().enumerate() {
            if i > 0 {
                line.push(delimiter);
            }
            match col {
                Some(val) => {
                    let needs_quote = *val == null_string
                        || val.contains(delimiter)
                        || val.contains(quote)
                        || val.contains('\n')
                        || val.contains('\r');
                    if needs_quote {
                        line.push(quote);
                        for ch in val.chars() {
                            if ch == quote {
                                line.push(quote);
                            }
                            line.push(ch);
                        }
                        line.push(quote);
                    } else {
                        line.push_str(val);
                    }
                }
                None => {
                    line.push_str(null_string);
                }
            }
        }
        line.push('\n');
        self.write(line.as_bytes()).await
    }

    /// Finish the COPY operation successfully.
    ///
    /// Flushes all buffered chunks, sends `CopyDone`, and waits for
    /// `CommandComplete` + `ReadyForQuery`. Returns the number of rows copied.
    #[must_use = "copy finish errors should be checked"]
    pub async fn finish(mut self) -> Result<u64> {
        self.done = true;
        self.buffered_bytes = 0;

        self.conn.send_msg(&FrontendMessage::CopyDone).await?;

        let mut rows = 0u64;
        loop {
            let msg = self.conn.read_msg().await?;
            if self.conn.handle_async_message(&msg) {
                continue;
            }
            match msg {
                BackendMessage::CommandComplete(body) => {
                    let tag = body.tag().unwrap_or("");
                    rows = crate::query::result::CommandTag::new(tag.to_string())
                        .rows_affected()
                        .unwrap_or(0);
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
                _ => {}
            }
        }

        #[cfg(feature = "tracing")]
        tracing::info!(target: TARGET_COPY, rows = rows, "COPY IN: finished");
        Ok(rows)
    }

    /// Cancel the COPY operation.
    ///
    /// Sends `CopyFail` with the given reason and waits for the server
    /// to return to ready state.
    #[must_use = "copy cancel errors should be checked"]
    pub async fn cancel(mut self, reason: &str) -> Result<()> {
        self.done = true;
        self.buffered_bytes = 0;

        self.conn
            .send_msg(&FrontendMessage::CopyFail {
                message: reason.to_string(),
            })
            .await?;

        self.conn.read_until_ready().await?;
        Ok(())
    }
}

impl<'a> Drop for CopyIn<'a> {
    fn drop(&mut self) {
        if self.done || self.conn.is_closed() {
            return;
        }
        #[cfg(feature = "tracing")]
        if !std::thread::panicking() {
            tracing::warn!(
                target: TARGET_COPY,
                "CopyIn dropped without finish; attempting synchronous CopyFail cleanup"
            );
        }
        self.conn
            .cancel_copy_in_sync("CopyIn dropped without finish");
    }
}

// ---------------------------------------------------------------------------
// CopyOut
// ---------------------------------------------------------------------------

/// A reader for a COPY OUT operation.
///
/// Created via [`Connection::copy_out`]. Data is received from the server
/// in chunks.
#[non_exhaustive]
pub struct CopyOut<'a> {
    conn: &'a mut Connection,
    format: u8,
    column_formats: Vec<u16>,
    done: bool,
}

impl<'a> CopyOut<'a> {
    /// The overall format code for this COPY operation.
    ///
    /// `0` = text, `1` = binary.
    pub fn format(&self) -> u8 {
        self.format
    }

    /// Per-column format codes.
    pub fn column_formats(&self) -> &[u16] {
        &self.column_formats
    }

    /// Read the next chunk of COPY data.
    ///
    /// Returns `None` when the server has finished sending data. Calling
    /// `read_next()` again after completion immediately returns `Ok(None)`.
    #[must_use = "copy read errors should be checked"]
    pub async fn read_next(&mut self) -> Result<Option<Vec<u8>>> {
        if self.done {
            return Ok(None);
        }
        loop {
            let msg = match self.conn.read_msg().await {
                Ok(m) => m,
                Err(e) => {
                    self.done = true;
                    return Err(e);
                }
            };
            if self.conn.handle_async_message(&msg) {
                continue;
            }
            match msg {
                BackendMessage::CopyData(body) => {
                    return Ok(Some(body.data().to_vec()));
                }
                BackendMessage::CopyDone => {
                    // Continue to read CommandComplete + ReadyForQuery
                }
                BackendMessage::CommandComplete(_) => {
                    // Wait for ReadyForQuery
                }
                BackendMessage::ReadyForQuery(body) => {
                    let status = TransactionStatus::from_u8(body.status())
                        .unwrap_or(TransactionStatus::Idle);
                    self.conn.on_ready_for_query(status);
                    self.done = true;
                    return Ok(None);
                }
                BackendMessage::ErrorResponse(body) => {
                    let server_err = PgServerError::from_error_body(&body).map_err(PgError::Io)?;
                    self.conn.read_until_ready().await?;
                    self.done = true;
                    let err = PgError::Server(Box::new(server_err));
                    self.conn.mark_broken_if_needed(&err);
                    return Err(err);
                }
                _ => {}
            }
        }
    }

    /// Read all remaining COPY data into a single buffer.
    #[must_use = "copy read errors should be checked"]
    pub async fn read_all(&mut self) -> Result<Vec<u8>> {
        let mut result = Vec::new();
        while let Some(chunk) = self.read_next().await? {
            result.extend_from_slice(&chunk);
        }
        Ok(result)
    }

    /// Process each chunk with a callback (streaming).
    #[must_use = "copy read errors should be checked"]
    pub async fn for_each<F>(&mut self, mut f: F) -> Result<()>
    where
        F: FnMut(&[u8]) -> Result<()>,
    {
        while let Some(chunk) = self.read_next().await? {
            f(&chunk)?;
        }
        Ok(())
    }

    /// Process each text-format row with a callback, distinguishing SQL NULL
    /// (`None`) from non-NULL strings (`Some(&str)`) and decoding PostgreSQL
    /// text COPY escape sequences (`\t`, `\n`, `\r`, `\b`, `\f`, `\v`, `\\`,
    /// octal, and hex escapes).
    ///
    /// Handles multi-byte UTF-8 characters split across `CopyData` chunks
    /// without lossy replacement.
    #[must_use = "copy read errors should be checked"]
    pub async fn for_each_row_with_null<F>(&mut self, mut f: F) -> Result<()>
    where
        F: FnMut(&[Option<&str>]) -> Result<()>,
    {
        let mut buf: Vec<u8> = Vec::new();
        let mut start = 0usize;

        while let Some(chunk) = self.read_next().await? {
            if start > 0 && start >= buf.len() / 2 {
                buf.drain(..start);
                start = 0;
            }
            buf.extend_from_slice(&chunk);

            while let Some(rel_nl) = buf[start..].iter().position(|&b| b == b'\n') {
                let mut line_end = start + rel_nl;
                let next_start = line_end + 1;
                if line_end > start && buf[line_end - 1] == b'\r' {
                    line_end -= 1;
                }
                let line = std::str::from_utf8(&buf[start..line_end]).map_err(|e| {
                    PgError::Protocol(crate::protocol::ProtocolError::ProtocolViolation(format!(
                        "invalid UTF-8 in COPY OUT row: {e}"
                    )))
                })?;
                let decoded: Vec<Option<Cow<'_, str>>> =
                    line.split('\t').map(unescape_copy_text_field).collect();
                let refs: Vec<Option<&str>> = decoded.iter().map(|v| v.as_deref()).collect();
                f(&refs)?;
                start = next_start;
            }
        }

        if start < buf.len() {
            let mut end = buf.len();
            if end > start && buf[end - 1] == b'\r' {
                end -= 1;
            }
            if end > start {
                let line = std::str::from_utf8(&buf[start..end]).map_err(|e| {
                    PgError::Protocol(crate::protocol::ProtocolError::ProtocolViolation(format!(
                        "invalid UTF-8 in COPY OUT row: {e}"
                    )))
                })?;
                let decoded: Vec<Option<Cow<'_, str>>> =
                    line.split('\t').map(unescape_copy_text_field).collect();
                let refs: Vec<Option<&str>> = decoded.iter().map(|v| v.as_deref()).collect();
                f(&refs)?;
            }
        }

        Ok(())
    }

    /// Process each text-format row with a callback.
    ///
    /// Decodes PostgreSQL text COPY escape sequences and handles multi-byte
    /// UTF-8 sequences split across chunks cleanly. SQL NULL fields (`\N`) are
    /// passed as `"\\N"`; use
    /// [`for_each_row_with_null`](Self::for_each_row_with_null) to distinguish
    /// SQL NULL from a literal `"\N"` string.
    #[must_use = "copy read errors should be checked"]
    pub async fn for_each_row<F>(&mut self, mut f: F) -> Result<()>
    where
        F: FnMut(&[&str]) -> Result<()>,
    {
        self.for_each_row_with_null(|fields| {
            let strs: Vec<&str> = fields.iter().map(|opt| opt.unwrap_or("\\N")).collect();
            f(&strs)
        })
        .await
    }

    /// Process each CSV-format row with a callback.
    ///
    /// Streams chunks through a stateful CSV parser that handles quoted
    /// newlines, escaped doubled quotes, CRLF/LF line endings, trailing empty
    /// fields, and multi-byte UTF-8 sequences split across chunks.
    #[must_use = "copy read errors should be checked"]
    pub async fn for_each_csv_row<F>(
        &mut self,
        delimiter: char,
        quote: char,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(&[String]) -> Result<()>,
    {
        let mut utf8_buf: Vec<u8> = Vec::new();
        let mut parser = CsvStreamParser::new(delimiter, quote);

        while let Some(chunk) = self.read_next().await? {
            utf8_buf.extend_from_slice(&chunk);
            let text = drain_valid_utf8_prefix(&mut utf8_buf)?;
            if !text.is_empty() {
                parser.feed(&text, &mut f)?;
            }
        }

        if !utf8_buf.is_empty() {
            return Err(PgError::Protocol(
                crate::protocol::ProtocolError::ProtocolViolation(
                    "truncated UTF-8 sequence at end of COPY OUT CSV stream".into(),
                ),
            ));
        }

        parser.finish(&mut f)?;
        Ok(())
    }
}

impl<'a> Drop for CopyOut<'a> {
    fn drop(&mut self) {
        if self.done || self.conn.is_closed() {
            return;
        }
        #[cfg(feature = "tracing")]
        if !std::thread::panicking() {
            tracing::warn!(
                target: TARGET_COPY,
                "CopyOut dropped without finish; attempting synchronous drain"
            );
        }
        self.conn.drain_copy_out_sync();
    }
}

// ---------------------------------------------------------------------------
// Connection extensions
// ---------------------------------------------------------------------------

impl Connection {
    /// Start a COPY IN operation.
    ///
    /// The `sql` should be a `COPY ... FROM STDIN` statement.
    #[must_use = "copy errors should be checked"]
    pub async fn copy_in(&mut self, sql: &str) -> Result<CopyIn<'_>> {
        #[cfg(feature = "tracing")]
        tracing::info!(
            target: TARGET_COPY,
            direction = "in",
            sql_len = sql.len(),
            "Starting COPY IN operation"
        );
        #[cfg(feature = "tracing")]
        tracing::trace!(target: TARGET_COPY, sql = %sql, "Full COPY IN SQL");

        self.ensure_ready().await?;
        self.transition(ConnectionState::CopyIn)?;

        self.send_msg(&FrontendMessage::Query { sql: sql.into() })
            .await?;

        loop {
            let msg = self.read_msg().await?;
            if self.handle_async_message(&msg) {
                continue;
            }
            match msg {
                BackendMessage::CopyInResponse(body) => {
                    let format = body.format();
                    let mut column_formats = Vec::new();
                    let mut iter = body.column_formats();
                    while let Some(fmt) = iter.next()? {
                        column_formats.push(fmt);
                    }
                    break Ok(CopyIn {
                        conn: self,
                        format,
                        column_formats,
                        buffered_bytes: 0,
                        done: false,
                    });
                }
                BackendMessage::ErrorResponse(body) => {
                    let server_err = PgServerError::from_error_body(&body).map_err(PgError::Io)?;
                    self.read_until_ready().await?;
                    let err = PgError::Server(Box::new(server_err));
                    self.mark_broken_if_needed(&err);
                    break Err(err);
                }
                BackendMessage::ReadyForQuery(body) => {
                    let status = TransactionStatus::from_u8(body.status())
                        .unwrap_or(TransactionStatus::Idle);
                    self.on_ready_for_query(status);
                    break Err(PgError::Protocol(
                        crate::protocol::ProtocolError::ProtocolViolation(
                            "expected CopyInResponse after COPY query, got ReadyForQuery".into(),
                        ),
                    ));
                }
                _ => {
                    self.read_until_ready().await?;
                    break Err(PgError::Protocol(
                        crate::protocol::ProtocolError::ProtocolViolation(
                            "expected CopyInResponse after COPY query".into(),
                        ),
                    ));
                }
            }
        }
    }

    /// Start a COPY OUT operation.
    ///
    /// The `sql` should be a `COPY ... TO STDOUT` statement.
    #[must_use = "copy errors should be checked"]
    pub async fn copy_out(&mut self, sql: &str) -> Result<CopyOut<'_>> {
        #[cfg(feature = "tracing")]
        tracing::info!(
            target: TARGET_COPY,
            direction = "out",
            sql_len = sql.len(),
            "Starting COPY OUT operation"
        );
        #[cfg(feature = "tracing")]
        tracing::trace!(target: TARGET_COPY, sql = %sql, "Full COPY OUT SQL");

        self.ensure_ready().await?;
        self.transition(ConnectionState::CopyOut)?;

        self.send_msg(&FrontendMessage::Query { sql: sql.into() })
            .await?;

        loop {
            let msg = self.read_msg().await?;
            if self.handle_async_message(&msg) {
                continue;
            }
            match msg {
                BackendMessage::CopyOutResponse(body) => {
                    let format = body.format();
                    let mut column_formats = Vec::new();
                    let mut iter = body.column_formats();
                    while let Some(fmt) = iter.next()? {
                        column_formats.push(fmt);
                    }
                    break Ok(CopyOut {
                        conn: self,
                        format,
                        column_formats,
                        done: false,
                    });
                }
                BackendMessage::CopyInResponse(_) => {
                    // Server is expecting CopyData/CopyFail; abort cleanly via CopyFail.
                    let _ = self
                        .send_msg(&FrontendMessage::CopyFail {
                            message: "copy_out called with COPY FROM STDIN statement".into(),
                        })
                        .await;
                    let _ = self.read_until_ready().await;
                    break Err(PgError::Protocol(
                        crate::protocol::ProtocolError::ProtocolViolation(
                            "expected CopyOutResponse after COPY query, got CopyInResponse".into(),
                        ),
                    ));
                }
                BackendMessage::ErrorResponse(body) => {
                    let server_err = PgServerError::from_error_body(&body).map_err(PgError::Io)?;
                    self.read_until_ready().await?;
                    let err = PgError::Server(Box::new(server_err));
                    self.mark_broken_if_needed(&err);
                    break Err(err);
                }
                BackendMessage::ReadyForQuery(body) => {
                    let status = TransactionStatus::from_u8(body.status())
                        .unwrap_or(TransactionStatus::Idle);
                    self.on_ready_for_query(status);
                    break Err(PgError::Protocol(
                        crate::protocol::ProtocolError::ProtocolViolation(
                            "expected CopyOutResponse after COPY query, got ReadyForQuery".into(),
                        ),
                    ));
                }
                _ => {
                    self.read_until_ready().await?;
                    break Err(PgError::Protocol(
                        crate::protocol::ProtocolError::ProtocolViolation(
                            "expected CopyOutResponse after COPY query".into(),
                        ),
                    ));
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use crate::transport::{ClientTransport, PgTransport};

    fn make_connection(read_data: Vec<u8>) -> Connection {
        Connection::from_mock_data(read_data)
    }

    fn build_copy_in_response(format: u8, col_formats: &[u16]) -> Vec<u8> {
        let mut buf = vec![b'G'];
        let mut body = Vec::new();
        body.push(format);
        body.extend_from_slice(&(col_formats.len() as i16).to_be_bytes());
        for fmt in col_formats {
            body.extend_from_slice(&fmt.to_be_bytes());
        }
        let len = (body.len() + 4) as i32;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&body);
        buf
    }

    fn build_copy_out_response(format: u8, col_formats: &[u16]) -> Vec<u8> {
        let mut buf = vec![b'H'];
        let mut body = Vec::new();
        body.push(format);
        body.extend_from_slice(&(col_formats.len() as i16).to_be_bytes());
        for fmt in col_formats {
            body.extend_from_slice(&fmt.to_be_bytes());
        }
        let len = (body.len() + 4) as i32;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&body);
        buf
    }

    fn build_copy_data(data: &[u8]) -> Vec<u8> {
        let mut buf = vec![b'd'];
        let len = (data.len() + 4) as i32;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(data);
        buf
    }

    fn build_copy_done() -> Vec<u8> {
        vec![b'c', 0, 0, 0, 4]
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

    fn build_error_response(msg: &str) -> Vec<u8> {
        let mut buf = vec![b'E'];
        let mut body = Vec::new();
        body.push(b'S');
        body.extend_from_slice(b"ERROR\0");
        body.push(b'M');
        body.extend_from_slice(msg.as_bytes());
        body.push(0);
        body.push(0);
        let len = (body.len() + 4) as i32;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&body);
        buf
    }

    // -----------------------------------------------------------------------
    // CopyFormat
    // -----------------------------------------------------------------------

    #[test]
    fn test_copy_format_text() {
        assert_eq!(CopyFormat::Text.to_sql_options(), "");
    }

    #[test]
    fn test_copy_format_csv() {
        let fmt = CopyFormat::Csv {
            delimiter: ',',
            null: "\\N".to_string(),
            header: true,
            quote: '"',
            escape: '"',
        };
        let sql = fmt.to_sql_options();
        assert!(sql.contains("FORMAT csv"));
        assert!(sql.contains("HEADER true"));
    }

    #[test]
    fn test_copy_format_csv_escapes_single_quotes() {
        let fmt = CopyFormat::Csv {
            delimiter: '\'',
            null: "N'A; DROP TABLE users;--".to_string(),
            header: false,
            quote: '\'',
            escape: '\'',
        };
        let sql = fmt.to_sql_options();
        assert!(sql.contains("DELIMITER ''''"));
        assert!(sql.contains("NULL 'N''A; DROP TABLE users;--'"));
        assert!(sql.contains("QUOTE ''''"));
        assert!(sql.contains("ESCAPE ''''"));
    }

    #[test]
    fn test_copy_format_binary() {
        assert_eq!(CopyFormat::Binary.to_sql_options(), "WITH (FORMAT binary)");
    }

    // -----------------------------------------------------------------------
    // CopyIn (mock transport)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_copy_in_success() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_copy_in_response(0, &[0, 0]));
        data.extend_from_slice(&build_command_complete_msg("COPY 2"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut copy = conn.copy_in("COPY users FROM STDIN").await.unwrap();
        assert_eq!(copy.format(), 0);
        assert_eq!(copy.column_formats(), &[0, 0]);

        copy.write_row(&["1", "alice"]).await.unwrap();
        copy.write_row(&["2", "bob"]).await.unwrap();

        let rows = copy.finish().await.unwrap();
        assert_eq!(rows, 2);
        assert_eq!(conn.state, ConnectionState::Idle);
    }

    #[tokio::test]
    async fn test_copy_in_write_row_escapes_special_chars() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_copy_in_response(0, &[]));
        data.extend_from_slice(&build_command_complete_msg("COPY 1"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut copy = conn.copy_in("COPY t FROM STDIN").await.unwrap();
        copy.write_row(&["a\tb\nc\\d\re"]).await.unwrap();
        copy.finish().await.unwrap();

        #[allow(irrefutable_let_patterns)]
        if let PgTransport::Plain(buf) = &conn.transport {
            #[allow(unreachable_patterns)]
            let m = match buf.inner() {
                ClientTransport::Mock(m) => m,
                _ => panic!("expected mock transport"),
            };
            let written = m.written();
            assert!(written
                .windows(b"a\\tb\\nc\\\\d\\re\n".len())
                .any(|w| w == b"a\\tb\\nc\\\\d\\re\n"));
        }
    }

    #[tokio::test]
    async fn test_copy_in_cancel() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_copy_in_response(0, &[]));
        data.extend_from_slice(&build_command_complete_msg("ROLLBACK"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let copy = conn.copy_in("COPY users FROM STDIN").await.unwrap();
        copy.cancel("user requested").await.unwrap();
        assert_eq!(conn.state, ConnectionState::Idle);

        #[allow(irrefutable_let_patterns)]
        if let PgTransport::Plain(buf) = &conn.transport {
            let mock = buf.inner();
            #[allow(unreachable_patterns)]
            let m = match mock {
                ClientTransport::Mock(m) => m,
                _ => panic!("expected mock transport in unit test"),
            };
            assert!(m.written().windows(1).any(|w| w[0] == b'f'));
        }
    }

    #[tokio::test]
    async fn test_copy_in_error_response() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_error_response("syntax error"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let result = conn.copy_in("COPY users FROM STDIN").await;
        assert!(matches!(result, Err(Error::Server(_))));
        drop(result);
        assert_eq!(conn.state, ConnectionState::Idle);
    }

    // -----------------------------------------------------------------------
    // CopyOut (mock transport)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_copy_out_success() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_copy_out_response(0, &[0, 0]));
        data.extend_from_slice(&build_copy_data(b"1\talice\n"));
        data.extend_from_slice(&build_copy_data(b"2\tbob\n"));
        data.extend_from_slice(&build_copy_done());
        data.extend_from_slice(&build_command_complete_msg("COPY 2"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut copy = conn.copy_out("COPY users TO STDOUT").await.unwrap();
        assert_eq!(copy.format(), 0);
        assert_eq!(copy.column_formats(), &[0, 0]);

        let chunk1 = copy.read_next().await.unwrap().unwrap();
        assert_eq!(chunk1, b"1\talice\n");

        let chunk2 = copy.read_next().await.unwrap().unwrap();
        assert_eq!(chunk2, b"2\tbob\n");

        let done = copy.read_next().await.unwrap();
        assert!(done.is_none());
        // Second call after done must immediately return Ok(None) without hanging
        assert!(copy.read_next().await.unwrap().is_none());
        drop(copy);
        assert_eq!(conn.state, ConnectionState::Idle);
    }

    #[tokio::test]
    async fn test_copy_out_read_all() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_copy_out_response(0, &[]));
        data.extend_from_slice(&build_copy_data(b"hello"));
        data.extend_from_slice(&build_copy_data(b" world"));
        data.extend_from_slice(&build_copy_done());
        data.extend_from_slice(&build_command_complete_msg("COPY 2"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut copy = conn.copy_out("COPY users TO STDOUT").await.unwrap();
        let all = copy.read_all().await.unwrap();
        assert_eq!(all, b"hello world");
    }

    #[tokio::test]
    async fn test_copy_out_for_each() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_copy_out_response(0, &[]));
        data.extend_from_slice(&build_copy_data(b"a"));
        data.extend_from_slice(&build_copy_data(b"b"));
        data.extend_from_slice(&build_copy_done());
        data.extend_from_slice(&build_command_complete_msg("COPY 2"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut copy = conn.copy_out("COPY users TO STDOUT").await.unwrap();
        let mut acc = Vec::new();
        copy.for_each(|chunk| {
            acc.extend_from_slice(chunk);
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(acc, b"ab");
    }

    #[tokio::test]
    async fn test_copy_out_error_response() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_error_response("relation does not exist"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let result = conn.copy_out("COPY missing TO STDOUT").await;
        assert!(matches!(result, Err(Error::Server(_))));
        drop(result);
        assert_eq!(conn.state, ConnectionState::Idle);
    }

    // -----------------------------------------------------------------------
    // CSV parsing
    // -----------------------------------------------------------------------

    #[test]
    fn test_parse_csv_line_simple() {
        let fields = super::parse_csv_line("1,alice,hello", ',', '"');
        assert_eq!(fields, vec!["1", "alice", "hello"]);
    }

    #[test]
    fn test_parse_csv_line_quoted() {
        let fields = super::parse_csv_line("1,\"alice\",\"hello world\"", ',', '"');
        assert_eq!(fields, vec!["1", "alice", "hello world"]);
    }

    #[test]
    fn test_parse_csv_line_escaped_quote() {
        let fields = super::parse_csv_line("1,\"says \"\"hi\"\"\",ok", ',', '"');
        assert_eq!(fields, vec!["1", "says \"hi\"", "ok"]);
    }

    #[test]
    fn test_parse_csv_line_empty_fields() {
        let fields = super::parse_csv_line("1,,3", ',', '"');
        assert_eq!(fields, vec!["1", "", "3"]);
    }

    #[test]
    fn test_parse_csv_line_single_field() {
        let fields = super::parse_csv_line("hello", ',', '"');
        assert_eq!(fields, vec!["hello"]);
    }

    #[test]
    fn test_parse_csv_line_delimiter_in_quotes() {
        let fields = super::parse_csv_line("1,\"a, b, c\",3", ',', '"');
        assert_eq!(fields, vec!["1", "a, b, c", "3"]);
    }

    #[test]
    fn test_parse_csv_line_tab_delimiter() {
        let fields = super::parse_csv_line("1\talice\thello", '\t', '"');
        assert_eq!(fields, vec!["1", "alice", "hello"]);
    }

    // -----------------------------------------------------------------------
    // write_csv_row_with_null (mock transport)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_write_csv_row_with_null() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_copy_in_response(0, &[]));
        data.extend_from_slice(&build_command_complete_msg("COPY 4"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut copy = conn.copy_in("COPY t FROM STDIN").await.unwrap();

        // Row with all values
        copy.write_csv_row_with_null(&[Some("1"), Some("alice"), Some("hello")], ',', '"', "")
            .await
            .unwrap();

        // Row with NULL
        copy.write_csv_row_with_null(&[Some("2"), Some("bob"), None], ',', '"', "")
            .await
            .unwrap();

        // Row with custom NULL string
        copy.write_csv_row_with_null(&[Some("3"), None, Some("world")], ',', '"', "\\N")
            .await
            .unwrap();

        // Row with non-NULL empty string (must be quoted as "" when null_string == "")
        copy.write_csv_row_with_null(&[Some("4"), Some(""), None], ',', '"', "")
            .await
            .unwrap();

        let rows = copy.finish().await.unwrap();
        assert_eq!(rows, 4);

        #[allow(irrefutable_let_patterns)]
        if let PgTransport::Plain(buf) = &conn.transport {
            let mock = buf.inner();
            #[allow(unreachable_patterns)]
            let m = match mock {
                ClientTransport::Mock(m) => m,
                _ => panic!("expected mock transport in unit test"),
            };
            let written = m.written();
            let mut copy_data_parts: Vec<Vec<u8>> = Vec::new();
            let mut i = 0;
            while i < written.len() {
                if written[i] == b'd' {
                    let len = i32::from_be_bytes([
                        written[i + 1],
                        written[i + 2],
                        written[i + 3],
                        written[i + 4],
                    ]);
                    let data_len = len as usize - 4;
                    copy_data_parts.push(written[i + 5..i + 5 + data_len].to_vec());
                    i += 5 + data_len;
                } else {
                    i += 1;
                }
            }

            assert_eq!(&copy_data_parts[0], b"1,alice,hello\n");
            assert_eq!(&copy_data_parts[1], b"2,bob,\n");
            assert_eq!(&copy_data_parts[2], b"3,\\N,world\n");
            assert_eq!(&copy_data_parts[3], b"4,\"\",\n");
        }
    }

    // -----------------------------------------------------------------------
    // CopyOut for_each_row & for_each_csv_row (mock transport)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_copy_out_for_each_row() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_copy_out_response(0, &[]));
        data.extend_from_slice(&build_copy_data(b"1\talice\n2\tbob\n3\tcharlie\n"));
        data.extend_from_slice(&build_copy_done());
        data.extend_from_slice(&build_command_complete_msg("COPY 3"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut copy = conn.copy_out("COPY users TO STDOUT").await.unwrap();

        let mut rows: Vec<Vec<String>> = Vec::new();
        copy.for_each_row(|fields| {
            rows.push(fields.iter().map(|f| f.to_string()).collect());
            Ok(())
        })
        .await
        .unwrap();

        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0], vec!["1", "alice"]);
        assert_eq!(rows[1], vec!["2", "bob"]);
        assert_eq!(rows[2], vec!["3", "charlie"]);
    }

    #[tokio::test]
    async fn test_copy_out_for_each_row_with_null_and_escapes_and_split_utf8() {
        // Split a 4-byte UTF-8 emoji across two CopyData chunks + test escapes & \N
        let mut data = Vec::new();
        data.extend_from_slice(&build_copy_out_response(0, &[]));
        let full = "1\tline1\\nline2\\t\\\\end\t\\N\t🚀\n".as_bytes();
        let split = full.len() - 3; // cuts right inside the 4-byte UTF-8 emoji
        data.extend_from_slice(&build_copy_data(&full[..split]));
        data.extend_from_slice(&build_copy_data(&full[split..]));
        data.extend_from_slice(&build_copy_done());
        data.extend_from_slice(&build_command_complete_msg("COPY 1"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut copy = conn.copy_out("COPY t TO STDOUT").await.unwrap();

        let mut rows: Vec<Vec<Option<String>>> = Vec::new();
        copy.for_each_row_with_null(|fields| {
            rows.push(fields.iter().map(|f| f.map(str::to_string)).collect());
            Ok(())
        })
        .await
        .unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0],
            vec![
                Some("1".to_string()),
                Some("line1\nline2\t\\end".to_string()),
                None,
                Some("🚀".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn test_copy_out_for_each_csv_row() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_copy_out_response(0, &[]));
        data.extend_from_slice(&build_copy_data(b"1,alice\n2,\"bob\"\n3,charlie\n"));
        data.extend_from_slice(&build_copy_done());
        data.extend_from_slice(&build_command_complete_msg("COPY 3"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut copy = conn.copy_out("COPY users TO STDOUT").await.unwrap();

        let mut rows: Vec<Vec<String>> = Vec::new();
        copy.for_each_csv_row(',', '"', |fields| {
            rows.push(fields.to_vec());
            Ok(())
        })
        .await
        .unwrap();

        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0], vec!["1", "alice"]);
        assert_eq!(rows[1], vec!["2", "bob"]);
        assert_eq!(rows[2], vec!["3", "charlie"]);
    }

    #[tokio::test]
    async fn test_copy_out_for_each_csv_row_quoted_newlines_and_split_chunks() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_copy_out_response(0, &[]));
        data.extend_from_slice(&build_copy_data(b"1,\"hello\nwor"));
        data.extend_from_slice(&build_copy_data(b"ld \"\"quoted\"\"\"\n2,\"\"\n3,\n"));
        data.extend_from_slice(&build_copy_done());
        data.extend_from_slice(&build_command_complete_msg("COPY 3"));
        data.extend_from_slice(&build_ready_for_query(b'I'));

        let mut conn = make_connection(data);
        let mut copy = conn
            .copy_out("COPY t TO STDOUT WITH (FORMAT csv)")
            .await
            .unwrap();

        let mut rows: Vec<Vec<String>> = Vec::new();
        copy.for_each_csv_row(',', '"', |fields| {
            rows.push(fields.to_vec());
            Ok(())
        })
        .await
        .unwrap();

        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0], vec!["1", "hello\nworld \"quoted\""]);
        assert_eq!(rows[1], vec!["2", ""]);
        assert_eq!(rows[2], vec!["3", ""]);
    }
}

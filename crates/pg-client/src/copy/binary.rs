//! PostgreSQL binary COPY format encoder.
//!
//! The binary COPY format has a specific structure:
//!
//! ```text
//! Header: "PGCOPY\n\xff\r\n\0" (11 bytes)
//!         + flags (4 bytes, usually 0)
//!         + header extension length (4 bytes, usually 0)
//! Tuples: field_count (i16) + [field_length (i32) + field_data (bytes)]*
//! Trailer: field_count = -1 (i16)
//! ```
//!
//! # Example
//! ```ignore
//! use wasi_pg_client::copy::BinaryCopyWriter;
//!
//! let mut writer = BinaryCopyWriter::new(2);
//! let header = writer.header().to_vec();
//! let row = writer.write_row(&[
//!     Some(b"42"),
//!     Some(b"hello"),
//! ]).to_vec();
//! let trailer = writer.trailer().to_vec();
//! ```

use crate::error::{PgError, Result};

/// Writer for PostgreSQL binary COPY format.
///
/// This struct helps encode the binary COPY protocol header, individual rows,
/// and the terminating trailer. Each call to [`write_row`](Self::write_row)
/// appends to an internal buffer and returns a slice of the newly added bytes.
///
/// For streaming large datasets without unbounded memory growth, call
/// [`clear_buffer`](Self::clear_buffer) after sending each row or batch to
/// [`CopyIn::write`](crate::CopyIn::write).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BinaryCopyWriter {
    buf: Vec<u8>,
    column_count: i16,
    header_written: bool,
}

impl BinaryCopyWriter {
    /// Create a new binary COPY writer for the given number of columns.
    ///
    /// # Panics
    /// Panics if `column_count < 0`. Use [`try_new`](Self::try_new) for a
    /// fallible constructor.
    pub fn new(column_count: i16) -> Self {
        assert!(column_count >= 0, "column_count must be non-negative");
        Self {
            buf: Vec::new(),
            column_count,
            header_written: false,
        }
    }

    /// Create a new binary COPY writer, validating that `column_count >= 0`.
    pub fn try_new(column_count: i16) -> Result<Self> {
        if column_count < 0 {
            return Err(PgError::Config(format!(
                "binary COPY column_count must be non-negative, got {column_count}"
            )));
        }
        Ok(Self {
            buf: Vec::new(),
            column_count,
            header_written: false,
        })
    }

    /// Returns the number of columns this writer expects.
    pub fn column_count(&self) -> i16 {
        self.column_count
    }

    /// Generate and return the binary COPY file header.
    ///
    /// This should be called once at the start of the COPY stream and the
    /// returned bytes sent to the server before any row data.
    ///
    /// The header consists of:
    /// - 11-byte magic signature: `PGCOPY\n\xff\r\n\0`
    /// - 4-byte flags (0)
    /// - 4-byte header extension length (0)
    pub fn header(&mut self) -> &[u8] {
        if self.header_written {
            return &[];
        }
        self.buf.clear();
        // 11-byte magic signature
        self.buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
        // Flags (0)
        self.buf.extend_from_slice(&0i32.to_be_bytes());
        // Header extension length (0)
        self.buf.extend_from_slice(&0i32.to_be_bytes());
        self.header_written = true;
        &self.buf
    }

    /// Encode a single row and return the newly written bytes.
    ///
    /// `values` must have exactly `column_count` elements.
    /// `None` represents a NULL field.
    ///
    /// # Errors
    /// Returns [`PgError::Config`] if `values.len() != column_count` or if any
    /// field length exceeds `i32::MAX`.
    pub fn try_write_row(&mut self, values: &[Option<&[u8]>]) -> Result<&[u8]> {
        let expected = usize::try_from(self.column_count).map_err(|_| {
            PgError::Config(format!(
                "invalid negative column_count: {}",
                self.column_count
            ))
        })?;
        if values.len() != expected {
            return Err(PgError::Config(format!(
                "value count ({}) must match column count ({expected})",
                values.len()
            )));
        }
        for val in values.iter().flatten() {
            if i32::try_from(val.len()).is_err() {
                return Err(PgError::Config(format!(
                    "binary COPY field length {} exceeds i32::MAX",
                    val.len()
                )));
            }
        }

        let start = self.buf.len();
        self.buf.extend_from_slice(&self.column_count.to_be_bytes());
        for val in values {
            match val {
                Some(data) => {
                    let len = data.len() as i32;
                    self.buf.extend_from_slice(&len.to_be_bytes());
                    self.buf.extend_from_slice(data);
                }
                None => {
                    self.buf.extend_from_slice(&(-1i32).to_be_bytes());
                }
            }
        }
        Ok(&self.buf[start..])
    }

    /// Encode a single row and return the bytes.
    ///
    /// `values` must have exactly `column_count` elements.
    /// `None` represents a NULL field.
    ///
    /// # Panics
    /// Panics if `values.len() != column_count` or if a field exceeds
    /// `i32::MAX` bytes. Use [`try_write_row`](Self::try_write_row) for a
    /// non-panicking version.
    pub fn write_row(&mut self, values: &[Option<&[u8]>]) -> &[u8] {
        let expected = usize::try_from(self.column_count).expect("column_count must be >= 0");
        assert_eq!(
            values.len(),
            expected,
            "value count must match column count"
        );
        self.try_write_row(values)
            .expect("binary COPY field length exceeds i32::MAX")
    }

    /// Generate the binary COPY trailer (field_count = -1).
    ///
    /// This should be sent after all row data to signal the end of the
    /// COPY stream.
    pub fn trailer(&mut self) -> &[u8] {
        let start = self.buf.len();
        self.buf.extend_from_slice(&(-1i16).to_be_bytes());
        &self.buf[start..]
    }

    /// Consume the writer and return the complete buffer.
    pub fn into_inner(self) -> Vec<u8> {
        self.buf
    }

    /// Return a reference to the accumulated buffer.
    pub fn buffer(&self) -> &[u8] {
        &self.buf
    }

    /// Clear accumulated bytes without resetting the header state.
    ///
    /// Call this periodically when streaming rows to [`CopyIn::write`](crate::CopyIn::write)
    /// to keep memory usage bounded while reusing the existing allocation.
    pub fn clear_buffer(&mut self) {
        self.buf.clear();
    }

    /// Clear the internal buffer and reset the header flag, keeping the allocation.
    pub fn clear(&mut self) {
        self.buf.clear();
        self.header_written = false;
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_binary_header() {
        let mut writer = BinaryCopyWriter::new(2);
        let header = writer.header();
        assert_eq!(header.len(), 11 + 4 + 4); // 11 magic + 4 flags + 4 ext len = 19
        assert_eq!(&header[..11], b"PGCOPY\n\xff\r\n\0");
        assert_eq!(&header[11..15], &[0, 0, 0, 0]); // flags = 0
        assert_eq!(&header[15..19], &[0, 0, 0, 0]); // ext len = 0
    }

    #[test]
    fn test_binary_row() {
        let mut writer = BinaryCopyWriter::new(2);
        let _header = writer.header();
        let row = writer.write_row(&[Some(b"42"), Some(b"hello")]);

        // field_count (i16) = 2
        assert_eq!(&row[..2], &[0, 2]);
        // field 1 length (i32) = 2, data = "42"
        assert_eq!(&row[2..6], &[0, 0, 0, 2]);
        assert_eq!(&row[6..8], b"42");
        // field 2 length (i32) = 5, data = "hello"
        assert_eq!(&row[8..12], &[0, 0, 0, 5]);
        assert_eq!(&row[12..17], b"hello");
    }

    #[test]
    fn test_binary_null() {
        let mut writer = BinaryCopyWriter::new(1);
        let _header = writer.header();
        let row = writer.write_row(&[None]);

        // field_count = 1
        assert_eq!(&row[..2], &[0, 1]);
        // field length = -1 (NULL)
        assert_eq!(&row[2..6], &[0xff, 0xff, 0xff, 0xff]);
    }

    #[test]
    fn test_binary_trailer() {
        let mut writer = BinaryCopyWriter::new(1);
        let trailer = writer.trailer();
        assert_eq!(trailer.len(), 2);
        assert_eq!(i16::from_be_bytes([trailer[0], trailer[1]]), -1);
    }

    #[test]
    fn test_binary_roundtrip_structure() {
        let mut writer = BinaryCopyWriter::new(3);
        let header = writer.header().to_vec();
        let row1 = writer
            .write_row(&[Some(b"1"), Some(b"alice"), None])
            .to_vec();
        let row2 = writer
            .write_row(&[Some(b"2"), Some(b"bob"), Some(b"extra")])
            .to_vec();
        let trailer = writer.trailer().to_vec();

        let mut all = Vec::new();
        all.extend_from_slice(&header);
        all.extend_from_slice(&row1);
        all.extend_from_slice(&row2);
        all.extend_from_slice(&trailer);

        // Verify header
        assert_eq!(&all[..11], b"PGCOPY\n\xff\r\n\0");

        // Verify row 1 starts at offset 19 (after 19-byte header)
        let row1_offset = 19;
        assert_eq!(
            i16::from_be_bytes([all[row1_offset], all[row1_offset + 1]]),
            3
        );

        // Verify trailer is last 2 bytes
        let last_two = &all[all.len() - 2..];
        assert_eq!(i16::from_be_bytes([last_two[0], last_two[1]]), -1);
    }

    #[test]
    fn test_try_new_and_try_write_row_validation() {
        assert!(BinaryCopyWriter::try_new(-1).is_err());
        let mut writer = BinaryCopyWriter::try_new(2).unwrap();
        assert!(writer.try_write_row(&[Some(b"a")]).is_err());
        let row = writer.try_write_row(&[Some(b"a"), None]).unwrap();
        assert_eq!(&row[..2], &[0, 2]);
        writer.clear_buffer();
        assert!(writer.buffer().is_empty());
    }

    #[test]
    #[should_panic(expected = "value count must match column count")]
    fn test_wrong_column_count_panics() {
        let mut writer = BinaryCopyWriter::new(2);
        writer.write_row(&[Some(b"only_one")]);
    }
}

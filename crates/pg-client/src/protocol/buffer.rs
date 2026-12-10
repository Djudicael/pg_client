use bytes::BytesMut;
use postgres_protocol::message::backend::Message;

use super::error::ProtocolError;

pub const DEFAULT_MAX_BUFFERED_BYTES: usize = 8 * 1024 * 1024;

/// Maximum retained capacity of an idle `MessageBuffer` after a large message.
const MAX_IDLE_BUFFER_CAPACITY: usize = 256 * 1024;

#[derive(Debug, Clone)]
pub struct MessageBuffer {
    inner: BytesMut,
    max_buffered_bytes: usize,
}

impl Default for MessageBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl MessageBuffer {
    pub fn new() -> Self {
        Self {
            inner: BytesMut::new(),
            max_buffered_bytes: DEFAULT_MAX_BUFFERED_BYTES,
        }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            inner: BytesMut::with_capacity(cap),
            max_buffered_bytes: DEFAULT_MAX_BUFFERED_BYTES,
        }
    }

    pub fn from_bytesmut(inner: BytesMut) -> Self {
        Self {
            inner,
            max_buffered_bytes: DEFAULT_MAX_BUFFERED_BYTES,
        }
    }

    pub fn with_max_buffered_bytes(max_buffered_bytes: usize) -> Self {
        Self {
            inner: BytesMut::new(),
            max_buffered_bytes,
        }
    }

    pub fn set_max_buffered_bytes(&mut self, max_buffered_bytes: usize) {
        self.max_buffered_bytes = max_buffered_bytes;
    }

    pub fn max_buffered_bytes(&self) -> usize {
        self.max_buffered_bytes
    }

    pub fn extend(&mut self, data: &[u8]) {
        self.inner.extend_from_slice(data);
    }

    pub fn try_extend(&mut self, data: &[u8]) -> Result<(), ProtocolError> {
        let actual = self.inner.len().saturating_add(data.len());
        if actual > self.max_buffered_bytes {
            return Err(ProtocolError::BufferLimitExceeded {
                limit: self.max_buffered_bytes,
                actual,
            });
        }
        self.inner.extend_from_slice(data);
        Ok(())
    }

    /// Inspect the next complete PostgreSQL backend message without allowing
    /// `postgres-protocol` to reserve unbounded memory from a malicious length header.
    pub fn next_message(&mut self) -> Result<Option<Message>, ProtocolError> {
        if self.inner.len() > self.max_buffered_bytes {
            return Err(ProtocolError::BufferLimitExceeded {
                limit: self.max_buffered_bytes,
                actual: self.inner.len(),
            });
        }

        // PostgreSQL backend messages start with a 1-byte type tag followed by
        // a 4-byte big-endian i32 length (inclusive of the 4 length bytes).
        if self.inner.len() < 5 {
            return Ok(None);
        }

        let declared_len =
            i32::from_be_bytes([self.inner[1], self.inner[2], self.inner[3], self.inner[4]]);
        if declared_len < 4 {
            return Err(ProtocolError::InvalidLength);
        }

        let total_len = (declared_len as usize).saturating_add(1);
        if total_len > self.max_buffered_bytes {
            return Err(ProtocolError::BufferLimitExceeded {
                limit: self.max_buffered_bytes,
                actual: total_len,
            });
        }

        if self.inner.len() < total_len {
            return Ok(None);
        }

        let msg = Message::parse(&mut self.inner).map_err(ProtocolError::from)?;
        if self.inner.is_empty() && self.inner.capacity() > MAX_IDLE_BUFFER_CAPACITY {
            self.inner = BytesMut::with_capacity(8192);
        }
        Ok(msg)
    }

    /// Returns how many additional bytes should be read to complete the pending
    /// message (or a default chunk size if the header isn't complete yet),
    /// bounded by `max_buffered_bytes`.
    pub(crate) fn next_read_chunk_size(&self) -> Result<usize, ProtocolError> {
        let remaining = self.max_buffered_bytes.saturating_sub(self.inner.len());
        if remaining == 0 {
            return Err(ProtocolError::BufferLimitExceeded {
                limit: self.max_buffered_bytes,
                actual: self.inner.len().saturating_add(1),
            });
        }

        // If we already have the 5-byte header, read enough to make fast progress
        // on large messages while respecting `remaining`.
        if self.inner.len() >= 5 {
            let declared_len =
                i32::from_be_bytes([self.inner[1], self.inner[2], self.inner[3], self.inner[4]]);
            if declared_len >= 4 {
                let total_len = (declared_len as usize).saturating_add(1);
                if total_len > self.max_buffered_bytes {
                    return Err(ProtocolError::BufferLimitExceeded {
                        limit: self.max_buffered_bytes,
                        actual: total_len,
                    });
                }
                let needed = total_len.saturating_sub(self.inner.len());
                if needed > 0 {
                    return Ok(needed.clamp(8192, 65536).min(remaining));
                }
            }
        }

        Ok(8192usize.min(remaining))
    }

    pub(crate) fn bytes_mut(&mut self) -> &mut BytesMut {
        &mut self.inner
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn clear(&mut self) {
        self.inner.clear();
        if self.inner.capacity() > MAX_IDLE_BUFFER_CAPACITY {
            self.inner = BytesMut::with_capacity(8192);
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.inner
    }
}

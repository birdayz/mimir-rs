//! Low-level byte access trait used by the decoding buffer.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/encoding/reader.go.

use std::any::Any;

use crate::indexheader::encoding::error::Result;

/// Provides the low-level byte access operations used by Decbuf.
#[allow(clippy::len_without_is_empty)]
pub trait BufReader: Send {
    /// Moves the cursor to the beginning of the data segment owned by the reader.
    fn reset(&mut self) -> Result<()>;

    /// Moves the cursor to off, relative to the configured base offset.
    ///
    /// Resetting to the end of the segment is valid; resetting beyond it returns
    /// EncodingError::InvalidSize.
    fn reset_at(&mut self, off: usize) -> Result<()>;

    /// Advances the cursor by l bytes.
    ///
    /// Skipping beyond the end returns EncodingError::InvalidSize without
    /// advancing the cursor or consuming the remaining bytes.
    fn skip(&mut self, l: usize) -> Result<()>;

    /// Returns at most n bytes without consuming them.
    ///
    /// Peeking past the end returns the available bytes and a nil error.
    fn peek(&mut self, n: usize) -> Result<&[u8]>;

    /// Returns and consumes exactly n bytes.
    fn read(&mut self, n: usize) -> Result<Vec<u8>>;

    /// Reads exactly dst.len() bytes into dst, consuming them.
    fn read_into(&mut self, dst: &mut [u8]) -> Result<()>;

    /// Length of the underlying buffer in bytes.
    fn size(&self) -> usize;

    /// Remaining bytes in the data segment owned by the reader.
    fn len(&self) -> usize;

    /// Cursor offset relative to the configured base offset.
    fn offset(&self) -> usize;

    /// Bytes that can be read from already-buffered memory.
    fn buffered(&self) -> usize;

    /// Returns currently buffered unread bytes without performing I/O.
    fn buffered_slice(&self) -> &[u8] {
        &[]
    }

    /// Advances the cursor by `n` bytes already present in `buffered_slice()`.
    fn consume_buffered(&mut self, _n: usize) {}

    fn close(&mut self) -> Result<()>;

    fn as_any(&self) -> &dyn Any;
}

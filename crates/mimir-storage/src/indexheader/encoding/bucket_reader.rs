//! Readers over a byte range of an object in a bucket.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/encoding/bucket_reader.go.

use std::sync::Arc;

use crate::indexheader::encoding::bucket_bridge::{block_on_bucket, BucketRead, IntoBucketRead};
use crate::indexheader::encoding::buffer::{FillBuffer, ReadSource};
use crate::indexheader::encoding::error::{EncodingError, Result};
use crate::indexheader::encoding::reader::BufReader;

/// Size of the buffer used for bucket reads.
pub const READ_BUFFER_SIZE: usize = 1 << 20;

/// Low-level range reader over a single object segment.
///
/// The Go implementation additionally implements io.Seeker; this Rust port
/// exposes seek with the same validation for factory compatibility.
pub struct BucketReader {
    bkt: Arc<dyn BucketRead>,
    name: String,
    base: usize,
    length: usize,
    off: usize,
}

impl BucketReader {
    pub fn new(
        bkt: impl IntoBucketRead,
        name: impl Into<String>,
        base: usize,
        length: usize,
    ) -> Self {
        Self {
            bkt: bkt.into_bucket_read(),
            name: name.into(),
            base,
            length,
            off: 0,
        }
    }

    pub fn with_bucket_read(
        bkt: Arc<dyn BucketRead>,
        name: impl Into<String>,
        base: usize,
        length: usize,
    ) -> Self {
        Self {
            bkt,
            name: name.into(),
            base,
            length,
            off: 0,
        }
    }

    /// Equivalent to io.Seeker with whence == io.SeekStart.
    pub fn seek(&mut self, offset: i64, whence: i32) -> Result<i64> {
        if whence != 0 {
            return Err(EncodingError::message(format!(
                "invalid Seek whence: {whence}"
            )));
        }
        if offset < 0 {
            return Err(EncodingError::message(format!(
                "seek to negative offset {offset}"
            )));
        }
        self.off = offset as usize;
        Ok(offset)
    }

    fn read_available(&mut self, dst: &mut [u8]) -> Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        if self.off >= self.length {
            return Err(EncodingError::Eof);
        }
        let to_read = dst.len().min(self.length - self.off);
        let bkt = Arc::clone(&self.bkt);
        let name = self.name.clone();
        let offset = self
            .base
            .checked_add(self.off)
            .ok_or(EncodingError::InvalidSize)? as u64;
        let length = to_read as u64;
        let bytes = block_on_bucket(async move { bkt.get_range(&name, offset, length).await })?;
        let n = bytes.len().min(to_read);
        dst[..n].copy_from_slice(&bytes[..n]);
        self.off += n;
        Ok(n)
    }
}

impl BufReader for BucketReader {
    fn reset(&mut self) -> Result<()> {
        self.reset_at(0)
    }

    fn reset_at(&mut self, off: usize) -> Result<()> {
        if off > self.length {
            return Err(EncodingError::InvalidSize);
        }
        self.off = off;
        Ok(())
    }

    fn skip(&mut self, l: usize) -> Result<()> {
        if l > self.len() {
            return Err(EncodingError::InvalidSize);
        }
        self.off += l;
        Ok(())
    }

    fn peek(&mut self, _n: usize) -> Result<&[u8]> {
        Err(EncodingError::message(
            "BucketReader does not provide borrowed peek; use BucketBufReader",
        ))
    }

    fn read(&mut self, n: usize) -> Result<Vec<u8>> {
        let avail = self.len();
        if n > avail {
            if avail > 0 {
                let mut sink = vec![0u8; avail];
                let _ = self.read_available(&mut sink)?;
            }
            return Err(EncodingError::Eof);
        }
        let mut b = vec![0; n];
        self.read_into(&mut b)?;
        Ok(b)
    }

    fn read_into(&mut self, dst: &mut [u8]) -> Result<()> {
        if dst.is_empty() {
            return Ok(());
        }
        if self.off >= self.length {
            return Err(EncodingError::Eof);
        }
        let to_read = dst.len().min(self.length - self.off);
        let mut chunk = vec![0; to_read];
        let n = self.read_available(&mut chunk)?;
        dst[..n].copy_from_slice(&chunk[..n]);
        if n != dst.len() {
            return Err(EncodingError::Eof);
        }
        Ok(())
    }

    fn size(&self) -> usize {
        READ_BUFFER_SIZE
    }

    fn len(&self) -> usize {
        self.length.saturating_sub(self.off)
    }

    fn offset(&self) -> usize {
        self.off
    }

    fn buffered(&self) -> usize {
        0
    }

    fn close(&mut self) -> Result<()> {
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

struct BucketRangeSource {
    bkt: Arc<dyn BucketRead>,
    name: String,
    base: usize,
    length: usize,
    off: usize,
}

impl BucketRangeSource {
    fn get_range(&mut self, dst: &mut [u8]) -> Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        if self.off >= self.length {
            return Err(EncodingError::Eof);
        }
        let to_read = dst.len().min(self.length - self.off);
        let bkt = Arc::clone(&self.bkt);
        let name = self.name.clone();
        let offset = self
            .base
            .checked_add(self.off)
            .ok_or(EncodingError::InvalidSize)? as u64;
        let length = to_read as u64;
        let bkt_for_read = Arc::clone(&bkt);
        let name_for_read = name.clone();
        let bytes = match block_on_bucket(async move {
            bkt_for_read.get_range(&name_for_read, offset, length).await
        }) {
            Ok(bytes) => bytes,
            Err(err) => {
                let bkt_for_attrs = Arc::clone(&bkt);
                let name_for_attrs = name.clone();
                let beyond_end =
                    block_on_bucket(async move { bkt_for_attrs.attributes(&name_for_attrs).await })
                        .map(|attrs| offset >= attrs.size)
                        .unwrap_or(false);
                if beyond_end {
                    return Ok(0);
                }
                return Err(err);
            }
        };
        let n = bytes.len().min(to_read);
        dst[..n].copy_from_slice(&bytes[..n]);
        self.off += n;
        Ok(n)
    }
}

impl ReadSource for BucketRangeSource {
    fn read_at_most(&mut self, dst: &mut [u8]) -> Result<usize> {
        self.get_range(dst)
    }
}

/// Buffered bucket reader implementing the full BufReader contract.
pub struct BucketBufReader {
    bkt: Arc<dyn BucketRead>,
    name: String,
    base: usize,
    length: usize,
    off: usize,
    buf: FillBuffer<BucketRangeSource>,
    closed: bool,
}

impl BucketBufReader {
    pub fn new(
        bkt: impl IntoBucketRead,
        name: impl Into<String>,
        base: usize,
        length: usize,
    ) -> Self {
        let bkt = bkt.into_bucket_read();
        let name = name.into();
        Self::with_buffer_size(bkt, name, base, length, READ_BUFFER_SIZE)
    }

    pub fn with_bucket_read(
        bkt: Arc<dyn BucketRead>,
        name: impl Into<String>,
        base: usize,
        length: usize,
    ) -> Self {
        Self::with_buffer_size(bkt, name.into(), base, length, READ_BUFFER_SIZE)
    }

    pub fn with_buffer_size(
        bkt: impl IntoBucketRead,
        name: impl Into<String>,
        base: usize,
        length: usize,
        buffer_size: usize,
    ) -> Self {
        let bkt = bkt.into_bucket_read();
        let name = name.into();
        let source = BucketRangeSource {
            bkt: Arc::clone(&bkt),
            name: name.clone(),
            base,
            length,
            off: 0,
        };
        Self {
            bkt,
            name,
            base,
            length,
            off: 0,
            buf: FillBuffer::new(source, buffer_size),
            closed: false,
        }
    }

    fn reset_source_at(&mut self, off: usize) -> Result<()> {
        self.buf = FillBuffer::new(
            BucketRangeSource {
                bkt: Arc::clone(&self.bkt),
                name: self.name.clone(),
                base: self.base,
                length: self.length,
                off,
            },
            self.buf.capacity(),
        );
        Ok(())
    }
}

impl BufReader for BucketBufReader {
    fn reset(&mut self) -> Result<()> {
        self.reset_at(0)
    }

    fn reset_at(&mut self, off: usize) -> Result<()> {
        if off > self.length {
            return Err(EncodingError::InvalidSize);
        }
        if off > self.off && off - self.off < self.buffered() {
            return self.skip(off - self.off);
        }
        self.reset_source_at(off)?;
        self.off = off;
        Ok(())
    }

    fn skip(&mut self, l: usize) -> Result<()> {
        if l > self.len() {
            return Err(EncodingError::InvalidSize);
        }
        match self.buf.skip(l) {
            Ok(()) => {
                self.off += l;
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    fn peek(&mut self, n: usize) -> Result<&[u8]> {
        self.buf.peek(n)
    }

    fn read(&mut self, n: usize) -> Result<Vec<u8>> {
        let avail = self.len();
        if n > avail {
            if avail > 0 {
                self.buf.skip(avail)?;
                self.off += avail;
            }
            return Err(EncodingError::InvalidSize);
        }
        let mut b = vec![0; n];
        self.read_into(&mut b)?;
        Ok(b)
    }

    fn read_into(&mut self, dst: &mut [u8]) -> Result<()> {
        let (consumed, result) = self.buf.read_into_partial(dst);
        self.off += consumed;
        match result {
            Ok(()) => Ok(()),
            Err(e) if e.is_io_eof() || e.is_eof() => Err(EncodingError::context(
                format!(
                    "{}: reading {} bytes: {}",
                    EncodingError::InvalidSize,
                    dst.len(),
                    e
                ),
                EncodingError::InvalidSize,
            )),
            Err(e) => Err(e),
        }
    }

    fn size(&self) -> usize {
        self.buf.capacity()
    }

    fn len(&self) -> usize {
        self.length.saturating_sub(self.off)
    }

    fn offset(&self) -> usize {
        self.off
    }

    fn buffered(&self) -> usize {
        self.buf.buffered()
    }

    #[inline]
    fn buffered_slice(&self) -> &[u8] {
        let avail = self.buf.buffered().min(self.len());
        &self.buf.buffered_slice()[..avail]
    }

    #[inline]
    fn consume_buffered(&mut self, n: usize) {
        let n = n.min(self.buf.buffered().min(self.len()));
        self.buf.consume(n);
        self.off += n;
    }

    fn close(&mut self) -> Result<()> {
        self.closed = true;
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Drop for BucketBufReader {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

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

const DISCARD_CHUNK_SIZE: usize = 64 * 1024;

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
                let mut remaining = avail;
                let mut sink = vec![0u8; remaining.min(DISCARD_CHUNK_SIZE)];
                while remaining > 0 {
                    let want = remaining.min(sink.len());
                    let read = self.read_available(&mut sink[..want])?;
                    if read == 0 {
                        break;
                    }
                    remaining -= read;
                }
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
                let (consumed, result) = self.buf.skip_partial(avail);
                self.off += consumed;
                if let Err(e) = result {
                    if !e.is_io_eof() && !e.is_eof() {
                        return Err(e);
                    }
                }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::{BucketError, ObjectAttributes};
    use async_trait::async_trait;
    use bytes::Bytes;
    use parking_lot::Mutex;

    struct RecordingBucket {
        data: Vec<u8>,
        error_beyond_eof: bool,
        requests: Mutex<Vec<(u64, u64)>>,
    }

    impl RecordingBucket {
        fn new(data: Vec<u8>, error_beyond_eof: bool) -> Arc<Self> {
            Arc::new(Self {
                data,
                error_beyond_eof,
                requests: Mutex::new(Vec::new()),
            })
        }

        fn requests(&self) -> Vec<(u64, u64)> {
            self.requests.lock().clone()
        }
    }

    #[async_trait]
    impl BucketRead for RecordingBucket {
        async fn get_range(
            &self,
            _name: &str,
            offset: u64,
            length: u64,
        ) -> std::result::Result<Bytes, BucketError> {
            self.requests.lock().push((offset, length));
            assert!(
                length <= DISCARD_CHUNK_SIZE as u64,
                "bucket_reader requested oversized range: {length} > {DISCARD_CHUNK_SIZE}"
            );
            let start = offset as usize;
            if start >= self.data.len() {
                if self.error_beyond_eof {
                    return Err(BucketError::Io(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "range start beyond object size",
                    )));
                }
                return Ok(Bytes::new());
            }
            let end = start.saturating_add(length as usize).min(self.data.len());
            Ok(Bytes::copy_from_slice(&self.data[start..end]))
        }

        async fn attributes(
            &self,
            _name: &str,
        ) -> std::result::Result<ObjectAttributes, BucketError> {
            Ok(ObjectAttributes {
                size: self.data.len() as u64,
                last_modified_unix_secs: 0,
                last_modified_subsec_nanos: 0,
                version: None,
            })
        }

        async fn get(&self, _name: &str) -> std::result::Result<Bytes, BucketError> {
            Ok(Bytes::copy_from_slice(&self.data))
        }

        fn with_expected_not_found(&self) -> Arc<dyn BucketRead> {
            Arc::new(Self {
                data: self.data.clone(),
                error_beyond_eof: self.error_beyond_eof,
                requests: Mutex::new(Vec::new()),
            })
        }
    }

    #[test]
    fn bucket_reader_oversized_read_on_huge_logical_range_stays_bounded() {
        let huge_logical_len = 1usize << 40;
        for error_beyond_eof in [false, true] {
            let bkt = RecordingBucket::new(b"tiny_payload".to_vec(), error_beyond_eof);
            let bkt_dyn: Arc<dyn BucketRead> = bkt.clone();
            let mut reader = BucketReader::with_bucket_read(bkt_dyn, "obj", 0, huge_logical_len);

            let err = reader.read(huge_logical_len + 1).unwrap_err();
            assert!(err.is_eof(), "expected EOF error, got {err:?}");
            assert_eq!(reader.offset(), 12);

            let reqs = bkt.requests();
            assert_eq!(reqs.len(), 2, "should stop immediately at physical EOF: {reqs:?}");
            assert_eq!(reqs[0], (0, DISCARD_CHUNK_SIZE as u64));
            assert_eq!(reqs[1], (12, DISCARD_CHUNK_SIZE as u64));
        }

        // Multi-chunk logical range over matching physical object drains in <= 64 KiB steps.
        let multi_len = 150 * 1024;
        let bkt = RecordingBucket::new(vec![0xAB; multi_len], false);
        let bkt_dyn: Arc<dyn BucketRead> = bkt.clone();
        let mut reader = BucketReader::with_bucket_read(bkt_dyn, "multi", 0, multi_len);
        let err = reader.read(multi_len + 1).unwrap_err();
        assert!(err.is_eof());
        assert_eq!(reader.offset(), multi_len);
        let reqs = bkt.requests();
        assert_eq!(
            reqs,
            vec![
                (0, 65536),
                (65536, 65536),
                (131072, (multi_len - 131072) as u64),
            ]
        );

        // At logical EOF (avail == 0), no bucket reads occur.
        let err = reader.read(1).unwrap_err();
        assert!(err.is_eof());
        assert_eq!(bkt.requests().len(), 3);
    }
}

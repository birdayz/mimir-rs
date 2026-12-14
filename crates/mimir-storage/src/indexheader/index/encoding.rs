//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/encoding/encoding.go,
//! factory.go and reader.go.
//!
//! The index-header readers use the shared `indexheader::encoding` decoder.
//! This module re-exports it and provides an in-memory `DecbufFactory` used by
//! the upstream index tests.

use std::sync::Arc;

pub use crate::indexheader::encoding::{
    Crc32Table, Decbuf, DecbufFactory, EncodingError, Result, CRC32_SIZE, NUM_LEN_BYTES,
};

use crate::indexheader::encoding::BufReader;

/// Decodes an index-header held in memory.
///
/// Offsets are absolute offsets into `bytes`, matching the file and bucket
/// factories.
#[derive(Clone, Debug)]
pub struct InMemoryDecbufFactory {
    bytes: Arc<[u8]>,
    remote: bool,
}

impl InMemoryDecbufFactory {
    pub fn new(bytes: impl Into<Arc<[u8]>>) -> Self {
        Self {
            bytes: bytes.into(),
            remote: false,
        }
    }

    pub fn with_remote(bytes: impl Into<Arc<[u8]>>, remote: bool) -> Self {
        Self {
            bytes: bytes.into(),
            remote,
        }
    }

    pub fn is_remote(&self) -> bool {
        self.remote
    }

    fn slice_reader(&self, base: usize, length: usize) -> Result<Decbuf> {
        let end = base.checked_add(length).ok_or(EncodingError::InvalidSize)?;
        if end > self.bytes.len() {
            return Err(EncodingError::InvalidSize);
        }
        Ok(Decbuf::from_reader(Box::new(SliceBufReader {
            data: Arc::clone(&self.bytes),
            base,
            pos: 0,
            length,
            _end: end,
        })))
    }

    fn at(&self, offset: usize, table: Option<&Crc32Table>) -> Decbuf {
        match self.at_checked(offset, table) {
            Ok(d) => d,
            Err(e) => Decbuf::from_error(e),
        }
    }

    fn at_checked(&self, offset: usize, table: Option<&Crc32Table>) -> Result<Decbuf> {
        let length_bytes = self
            .bytes
            .get(offset..offset.saturating_add(NUM_LEN_BYTES))
            .ok_or(EncodingError::InvalidSize)?;
        let content_length = u32::from_be_bytes([
            length_bytes[0],
            length_bytes[1],
            length_bytes[2],
            length_bytes[3],
        ]) as usize;
        let length = NUM_LEN_BYTES
            .checked_add(content_length)
            .and_then(|v| v.checked_add(CRC32_SIZE))
            .ok_or(EncodingError::InvalidSize)?;
        let mut d = self.slice_reader(offset, length)?;
        d.reset_at(NUM_LEN_BYTES);
        if let Some(err) = d.err() {
            return Err(clone_error(err));
        }
        if let Some(table) = table {
            d.check_crc32(table);
            if let Some(err) = d.err() {
                return Err(clone_error(err));
            }
            d.reset_at(NUM_LEN_BYTES);
        }
        Ok(d)
    }
}

impl DecbufFactory for InMemoryDecbufFactory {
    fn is_remote(&self) -> bool {
        self.remote
    }

    fn new_decbuf_at_checked(&self, offset: usize, table: Option<&Crc32Table>) -> Decbuf {
        self.at(offset, table)
    }

    fn new_raw_decbuf(&self) -> Decbuf {
        match self.slice_reader(0, self.bytes.len()) {
            Ok(d) => d,
            Err(e) => Decbuf::from_error(e),
        }
    }

    fn new_decbuf_in_section(
        &self,
        table_offset: usize,
        section_start_offset: usize,
        section_end_offset: usize,
    ) -> Decbuf {
        let result = (|| -> Result<Decbuf> {
            let length_bytes = self
                .bytes
                .get(table_offset..table_offset.saturating_add(NUM_LEN_BYTES))
                .ok_or(EncodingError::InvalidSize)?;
            let content_length = u32::from_be_bytes([
                length_bytes[0],
                length_bytes[1],
                length_bytes[2],
                length_bytes[3],
            ]) as usize;
            let table_relative_end = NUM_LEN_BYTES
                .checked_add(content_length)
                .ok_or(EncodingError::InvalidSize)?;
            let section_end_offset = section_end_offset.min(table_relative_end);
            let section_length = section_end_offset
                .checked_sub(section_start_offset)
                .filter(|v| *v > 0)
                .ok_or_else(|| EncodingError::message("section length must be greater than 0"))?;
            let base = table_offset
                .checked_add(section_start_offset)
                .ok_or(EncodingError::InvalidSize)?;
            self.slice_reader(base, section_length)
        })();
        match result {
            Ok(d) => d,
            Err(e) => Decbuf::from_error(e),
        }
    }

    fn close(&self) -> Result<()> {
        Ok(())
    }
}

fn clone_error(err: &EncodingError) -> EncodingError {
    match err {
        EncodingError::InvalidSize => EncodingError::InvalidSize,
        EncodingError::InvalidChecksum => EncodingError::InvalidChecksum,
        EncodingError::Eof => EncodingError::Eof,
        EncodingError::PoolStopped => EncodingError::PoolStopped,
        EncodingError::BufferFull => EncodingError::BufferFull,
        EncodingError::MissingReader => EncodingError::MissingReader,
        EncodingError::Unsupported(s) => EncodingError::Unsupported(s.clone()),
        EncodingError::Message(s) => EncodingError::Message(s.clone()),
        EncodingError::Io(e) => EncodingError::Io(std::io::Error::new(e.kind(), e.to_string())),
        EncodingError::Bucket(e) => EncodingError::Bucket(crate::bucket::BucketError::Io(
            std::io::Error::other(e.to_string()),
        )),
        EncodingError::Context { context, source } => EncodingError::Context {
            context: context.clone(),
            source: Box::new(clone_error(source)),
        },
    }
}

struct SliceBufReader {
    data: Arc<[u8]>,
    base: usize,
    pos: usize,
    length: usize,
    _end: usize,
}

impl BufReader for SliceBufReader {
    fn reset(&mut self) -> Result<()> {
        self.pos = 0;
        Ok(())
    }

    fn reset_at(&mut self, off: usize) -> Result<()> {
        if off > self.length {
            return Err(EncodingError::InvalidSize);
        }
        self.pos = off;
        Ok(())
    }

    fn skip(&mut self, l: usize) -> Result<()> {
        if l > self.len() {
            return Err(EncodingError::InvalidSize);
        }
        self.pos += l;
        Ok(())
    }

    fn peek(&mut self, n: usize) -> Result<&[u8]> {
        let end = self.pos.saturating_add(n).min(self.length);
        Ok(&self.data[self.base + self.pos..self.base + end])
    }

    fn read(&mut self, n: usize) -> Result<Vec<u8>> {
        if n > self.len() {
            self.pos = self.length;
            return Err(EncodingError::InvalidSize);
        }
        let start = self.base + self.pos;
        self.pos += n;
        Ok(self.data[start..start + n].to_vec())
    }

    fn read_into(&mut self, dst: &mut [u8]) -> Result<()> {
        if dst.len() > self.len() {
            self.pos = self.length;
            return Err(EncodingError::InvalidSize);
        }
        let start = self.base + self.pos;
        dst.copy_from_slice(&self.data[start..start + dst.len()]);
        self.pos += dst.len();
        Ok(())
    }

    fn size(&self) -> usize {
        self.length
    }

    fn len(&self) -> usize {
        self.length - self.pos
    }

    fn offset(&self) -> usize {
        self.pos
    }

    fn buffered(&self) -> usize {
        self.len()
    }

    #[inline]
    fn buffered_slice(&self) -> &[u8] {
        &self.data[self.base + self.pos..self.base + self.length]
    }

    #[inline]
    fn consume_buffered(&mut self, n: usize) {
        let n = n.min(self.len());
        self.pos += n;
    }

    fn close(&mut self) -> Result<()> {
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

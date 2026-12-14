//! Buffered reader over a byte range of a local file.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/encoding/file_reader.go.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;

use crate::indexheader::encoding::buffer::{FillBuffer, ReadSource};
use crate::indexheader::encoding::error::{EncodingError, Result};
use crate::indexheader::encoding::reader::BufReader;

/// Size of the buffer used for reading index-header files.
pub const READER_BUFFER_SIZE: usize = 4096;

/// Receives file handles returned by a FileReader.
pub trait FilePoolCloser: Send + Sync {
    fn put(&self, file: File) -> Result<()>;
}

/// A no-op closer for callers that own the file lifecycle themselves.
#[derive(Debug, Default, Clone, Copy)]
pub struct SingleFilePoolNoopCloser;

impl FilePoolCloser for SingleFilePoolNoopCloser {
    fn put(&self, _file: File) -> Result<()> {
        Ok(())
    }
}

struct OwnedFile {
    file: Option<File>,
}

impl ReadSource for OwnedFile {
    fn read_at_most(&mut self, dst: &mut [u8]) -> Result<usize> {
        match self.file.as_mut() {
            Some(file) => Ok(file.read(dst)?),
            None => Err(EncodingError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "file reader is closed",
            ))),
        }
    }
}

pub struct FileReader {
    closer: Arc<dyn FilePoolCloser>,
    buf: FillBuffer<OwnedFile>,
    base: usize,
    length: usize,
    off: usize,
    closed: bool,
}

impl FileReader {
    /// Creates a FileReader for the segment of file beginning at base and
    /// extending length bytes.
    pub fn new(
        file: File,
        base: usize,
        length: usize,
        closer: Arc<dyn FilePoolCloser>,
    ) -> Result<Self> {
        let mut reader = Self {
            closer,
            buf: FillBuffer::new(OwnedFile { file: Some(file) }, READER_BUFFER_SIZE),
            base,
            length,
            off: 0,
            closed: false,
        };
        reader.reset()?;
        Ok(reader)
    }

    /// Opens path and creates a FileReader over base..base+length.
    pub fn open(path: impl AsRef<Path>, base: usize, length: usize) -> Result<Self> {
        let file = File::open(path)?;
        Self::new(file, base, length, Arc::new(SingleFilePoolNoopCloser))
    }

    pub fn file(&self) -> Option<&File> {
        self.buf.source().file.as_ref()
    }

    pub fn into_file(mut self) -> Option<File> {
        self.closed = true;
        self.buf.source_mut().file.take()
    }
}

impl BufReader for FileReader {
    fn reset(&mut self) -> Result<()> {
        self.reset_at(0)
    }

    fn reset_at(&mut self, off: usize) -> Result<()> {
        if off > self.length {
            return Err(EncodingError::InvalidSize);
        }
        let absolute = self
            .base
            .checked_add(off)
            .ok_or(EncodingError::InvalidSize)?;
        let file = self
            .buf
            .source_mut()
            .file
            .as_mut()
            .ok_or_else(|| EncodingError::message("file reader is closed"))?;
        file.seek(SeekFrom::Start(absolute as u64))?;
        self.buf.clear();
        self.off = off;
        Ok(())
    }

    fn skip(&mut self, l: usize) -> Result<()> {
        if l > self.len() {
            return Err(EncodingError::InvalidSize);
        }
        self.buf.skip(l)?;
        self.off += l;
        Ok(())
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
        let avail = self.len();
        if dst.len() > avail {
            if avail > 0 {
                let (consumed, result) = self.buf.read_into_partial(&mut dst[..avail]);
                self.off += consumed;
                if let Err(e) = result {
                    if !e.is_io_eof() && !e.is_eof() {
                        return Err(e);
                    }
                }
            }
            return Err(EncodingError::InvalidSize);
        }
        let (consumed, result) = self.buf.read_into_partial(dst);
        self.off += consumed;
        match result {
            Ok(()) => Ok(()),
            Err(e) if e.is_io_eof() => Err(EncodingError::context(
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
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        match self.buf.source_mut().file.take() {
            Some(file) => self.closer.put(file),
            None => Ok(()),
        }
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Drop for FileReader {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

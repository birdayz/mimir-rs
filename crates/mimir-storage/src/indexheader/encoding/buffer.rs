//! Internal buffering for BufReader implementations.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/encoding/file_reader.go
//! and github.com/grafana/mimir/pkg/storage/indexheader/encoding/bucket_reader.go.

use std::io::Read;

use crate::indexheader::encoding::error::{EncodingError, Result};

pub(crate) trait ReadSource: Send {
    fn read_at_most(&mut self, dst: &mut [u8]) -> Result<usize>;
}

impl<T: Read + Send> ReadSource for T {
    fn read_at_most(&mut self, dst: &mut [u8]) -> Result<usize> {
        Ok(self.read(dst)?)
    }
}

/// A fixed-capacity buffered reader with explicit Go bufio-compatible operations.
pub(crate) struct FillBuffer<S> {
    source: S,
    buf: Vec<u8>,
    start: usize,
    end: usize,
    eof: bool,
}

impl<S: ReadSource> FillBuffer<S> {
    pub(crate) fn new(source: S, capacity: usize) -> Self {
        Self {
            source,
            buf: vec![0; capacity],
            start: 0,
            end: 0,
            eof: false,
        }
    }

    pub(crate) fn source(&self) -> &S {
        &self.source
    }

    pub(crate) fn source_mut(&mut self) -> &mut S {
        &mut self.source
    }

    pub(crate) fn capacity(&self) -> usize {
        self.buf.len()
    }

    pub(crate) fn buffered(&self) -> usize {
        self.end - self.start
    }

    #[inline]
    pub(crate) fn buffered_slice(&self) -> &[u8] {
        &self.buf[self.start..self.end]
    }

    pub(crate) fn clear(&mut self) {
        self.start = 0;
        self.end = 0;
        self.eof = false;
    }

    fn compact(&mut self) {
        if self.start == self.end {
            self.start = 0;
            self.end = 0;
        } else if self.start > 0 {
            self.buf.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.start = 0;
        }
    }

    fn fill_more(&mut self) -> Result<bool> {
        if self.eof {
            return Ok(false);
        }
        self.compact();
        if self.end == self.buf.len() {
            return Ok(self.start < self.end);
        }
        let n = match self.source.read_at_most(&mut self.buf[self.end..]) {
            Ok(n) => n,
            Err(e) if e.is_eof() => {
                self.eof = true;
                return Ok(false);
            }
            Err(e) => return Err(e),
        };
        if n == 0 {
            self.eof = true;
            return Ok(false);
        }
        self.end += n;
        Ok(true)
    }

    fn ensure(&mut self, n: usize) -> Result<()> {
        while self.buffered() < n && !self.eof {
            self.fill_more()?;
        }
        Ok(())
    }

    pub(crate) fn peek(&mut self, n: usize) -> Result<&[u8]> {
        if n > self.buf.len() {
            return Err(EncodingError::BufferFull);
        }
        self.ensure(n)?;
        let end = self.start + n.min(self.buffered());
        Ok(&self.buf[self.start..end])
    }

    pub(crate) fn consume(&mut self, n: usize) -> usize {
        let n = n.min(self.buffered());
        self.start += n;
        if self.start == self.end {
            self.start = 0;
            self.end = 0;
        }
        n
    }

    pub(crate) fn skip(&mut self, n: usize) -> Result<()> {
        self.skip_partial(n).1
    }

    pub(crate) fn skip_partial(&mut self, mut n: usize) -> (usize, Result<()>) {
        let requested = n;
        while n > 0 {
            if self.buffered() == 0 {
                match self.fill_more() {
                    Ok(true) => {}
                    Ok(false) => {
                        return (
                            requested - n,
                            Err(EncodingError::Io(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                "EOF while skipping",
                            ))),
                        );
                    }
                    Err(e) => return (requested - n, Err(e)),
                }
            }
            let consumed = self.consume(n);
            n -= consumed;
        }
        (requested, Ok(()))
    }

    pub(crate) fn read_into_partial(&mut self, mut dst: &mut [u8]) -> (usize, Result<()>) {
        let requested = dst.len();
        while !dst.is_empty() {
            if self.buffered() == 0 {
                match self.fill_more() {
                    Ok(true) => {}
                    Ok(false) => {
                        return (
                            requested - dst.len(),
                            Err(EncodingError::Io(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                "failed to fill whole buffer",
                            ))),
                        );
                    }
                    Err(e) => return (requested - dst.len(), Err(e)),
                }
            }
            let n = dst.len().min(self.buffered());
            dst[..n].copy_from_slice(&self.buf[self.start..self.start + n]);
            self.consume(n);
            dst = &mut dst[n..];
        }
        (requested, Ok(()))
    }
}

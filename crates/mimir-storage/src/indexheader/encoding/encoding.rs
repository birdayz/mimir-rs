//! Safe, bounds-checked big-endian decoding over a BufReader.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/encoding/encoding.go.

use crate::indexheader::encoding::error::{EncodingError, Result};
use crate::indexheader::encoding::reader::BufReader;

const MAX_VARINT_LEN: usize = 10;

/// Reflected CRC32 table matching Go's hash/crc32.MakeTable.
#[derive(Clone, Debug)]
pub struct Crc32Table {
    table: [u32; 256],
}

impl Crc32Table {
    /// Builds a table for a reflected polynomial such as Go's
    /// crc32.IEEE, crc32.Castagnoli, or crc32.Koopman constants.
    pub fn new(polynomial: u32) -> Self {
        let mut table = [0u32; 256];
        for (i, entry) in table.iter_mut().enumerate() {
            let mut crc = i as u32;
            for _ in 0..8 {
                crc = if crc & 1 == 1 {
                    (crc >> 1) ^ polynomial
                } else {
                    crc >> 1
                };
            }
            *entry = crc;
        }
        Self { table }
    }

    pub fn castagnoli() -> Self {
        Self::new(0x82f6_3b78)
    }

    pub fn ieee() -> Self {
        Self::new(0xedb8_8320)
    }

    pub fn checksum(&self, data: &[u8]) -> u32 {
        let mut crc = !0u32;
        crc = self.update(crc, data);
        !crc
    }

    fn update(&self, mut crc: u32, data: &[u8]) -> u32 {
        for &b in data {
            crc = self.table[((crc ^ u32::from(b)) & 0xff) as usize] ^ (crc >> 8);
        }
        crc
    }
}

/// Safe decoder over a BufReader.
///
/// Consumers may extract multiple values without checking each error, but must
/// inspect Decbuf::err before using the extracted data.
pub struct Decbuf {
    reader: Option<Box<dyn BufReader>>,
    err: Option<EncodingError>,
    scratch: Vec<u8>,
}

impl Decbuf {
    pub(crate) fn from_reader(reader: Box<dyn BufReader>) -> Self {
        Self {
            reader: Some(reader),
            err: None,
            scratch: Vec::new(),
        }
    }

    pub(crate) fn from_error(err: EncodingError) -> Self {
        Self {
            reader: None,
            err: Some(err),
            scratch: Vec::new(),
        }
    }

    pub fn err(&self) -> Option<&EncodingError> {
        self.err.as_ref()
    }

    pub fn into_err(self) -> Option<EncodingError> {
        self.err
    }

    pub fn reader(&self) -> Option<&dyn BufReader> {
        self.reader.as_deref()
    }

    pub fn reader_mut(&mut self) -> Option<&mut (dyn BufReader + 'static)> {
        match self.reader.as_mut() {
            Some(r) => Some(r.as_mut()),
            None => None,
        }
    }

    fn set_err(&mut self, err: EncodingError) {
        if self.err.is_none() {
            self.err = Some(err);
        }
    }

    fn reader_mut_checked(&mut self) -> Option<&mut (dyn BufReader + 'static)> {
        if self.err.is_some() {
            return None;
        }
        match self.reader.as_mut() {
            Some(r) => Some(r.as_mut()),
            None => {
                self.err = Some(EncodingError::MissingReader);
                None
            }
        }
    }

    pub fn uvarint(&mut self) -> usize {
        self.uvarint64() as usize
    }

    pub fn be32int(&mut self) -> usize {
        self.be32() as usize
    }

    pub fn be32(&mut self) -> u32 {
        let Some(r) = self.reader_mut_checked() else {
            return 0;
        };
        let b = match r.peek(4) {
            Ok(b) => b,
            Err(e) => {
                self.set_err(e);
                return 0;
            }
        };
        if b.len() != 4 {
            self.set_err(EncodingError::InvalidSize);
            return 0;
        }
        let v = u32::from_be_bytes([b[0], b[1], b[2], b[3]]);
        if let Err(e) = r.skip(4) {
            self.set_err(e);
            return 0;
        }
        v
    }

    pub fn be64(&mut self) -> u64 {
        let Some(r) = self.reader_mut_checked() else {
            return 0;
        };
        let b = match r.peek(8) {
            Ok(b) => b,
            Err(e) => {
                self.set_err(e);
                return 0;
            }
        };
        if b.len() != 8 {
            self.set_err(EncodingError::InvalidSize);
            return 0;
        }
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(b);
        let v = u64::from_be_bytes(bytes);
        if let Err(e) = r.skip(8) {
            self.set_err(e);
            return 0;
        }
        v
    }

    pub fn byte(&mut self) -> u8 {
        let Some(r) = self.reader_mut_checked() else {
            return 0;
        };
        let b = match r.peek(1) {
            Ok(b) => b,
            Err(e) => {
                self.set_err(e);
                return 0;
            }
        };
        if b.len() != 1 {
            self.set_err(EncodingError::InvalidSize);
            return 0;
        }
        let v = b[0];
        if let Err(e) = r.skip(1) {
            self.set_err(e);
            return 0;
        }
        v
    }

    pub fn uvarint64(&mut self) -> u64 {
        let Some(r) = self.reader_mut_checked() else {
            return 0;
        };
        let b = match r.peek(MAX_VARINT_LEN) {
            Ok(b) => b,
            Err(e) => {
                self.set_err(e);
                return 0;
            }
        };
        let (x, n) = decode_uvarint(b);
        if n < 1 {
            self.set_err(EncodingError::InvalidSize);
            return 0;
        }
        if let Err(e) = r.skip(n as usize) {
            self.set_err(e);
            return 0;
        }
        x
    }

    /// Reads varint-prefixed bytes into an owned string.
    pub fn uvarint_str(&mut self) -> String {
        let mut out = String::new();
        self.append_uvarint_str(&mut out);
        out
    }

    /// Appends a varint-prefixed UTF-8 string directly into `out`, avoiding intermediate `Vec<u8>`
    /// allocations and virtual dispatch when the bytes are already buffered.
    #[inline]
    pub fn append_uvarint_str(&mut self, out: &mut String) {
        if let Some(r) = self.reader_mut_checked() {
            let buf = r.buffered_slice();
            if !buf.is_empty() {
                let b0 = buf[0];
                let (l, n) = if b0 < 0x80 {
                    (b0 as usize, 1usize)
                } else {
                    let (x, n) = decode_uvarint(buf);
                    if n > 0 && x <= usize::MAX as u64 {
                        (x as usize, n as usize)
                    } else {
                        (0, 0)
                    }
                };
                if n > 0 {
                    if let Some(end) = n.checked_add(l) {
                        if end <= buf.len() {
                            append_utf8_lossy(&buf[n..end], out);
                            r.consume_buffered(end);
                            return;
                        }
                    }
                }
            }
        }
        self.append_uvarint_str_slow(out);
    }

    fn append_uvarint_str_slow(&mut self, out: &mut String) {
        let l = self.uvarint64();
        if self.err.is_some() {
            return;
        }
        let Some(r) = self.reader_mut_checked() else {
            return;
        };
        if l > r.size() as u64 {
            match r.read(l as usize) {
                Ok(b) => append_utf8_lossy(&b, out),
                Err(e) => self.set_err(e),
            }
        } else {
            let b = match r.peek(l as usize) {
                Ok(b) => b,
                Err(e) => {
                    self.set_err(e);
                    return;
                }
            };
            if b.len() != l as usize {
                self.set_err(EncodingError::InvalidSize);
                return;
            }
            append_utf8_lossy(b, out);
            if let Err(e) = r.skip(l as usize) {
                self.set_err(e);
            }
        }
    }

    /// Skips `skip_count` varint-prefixed byte entries and appends the following string to `out`,
    /// scanning directly over the reader's buffered slice to avoid per-entry virtual dispatch.
    pub fn skip_and_append_uvarint_str(&mut self, mut skip_count: u32, out: &mut String) {
        while self.err.is_none() {
            let Some(r) = self.reader_mut_checked() else {
                return;
            };
            let buf = r.buffered_slice();
            let mut pos = 0usize;
            while skip_count > 0 && pos < buf.len() {
                let b0 = buf[pos];
                let (l, n) = if b0 < 0x80 {
                    (b0 as usize, 1usize)
                } else {
                    let (x, n) = decode_uvarint(&buf[pos..]);
                    if n > 0 && x <= usize::MAX as u64 {
                        (x as usize, n as usize)
                    } else {
                        break;
                    }
                };
                let Some(next) = pos.checked_add(n).and_then(|v| v.checked_add(l)) else {
                    break;
                };
                if next > buf.len() {
                    break;
                }
                pos = next;
                skip_count -= 1;
            }
            if skip_count == 0 && pos < buf.len() {
                let b0 = buf[pos];
                let (l, n) = if b0 < 0x80 {
                    (b0 as usize, 1usize)
                } else {
                    let (x, n) = decode_uvarint(&buf[pos..]);
                    if n > 0 && x <= usize::MAX as u64 {
                        (x as usize, n as usize)
                    } else {
                        (0, 0)
                    }
                };
                if n > 0 {
                    if let Some(end) = pos.checked_add(n).and_then(|v| v.checked_add(l)) {
                        if end <= buf.len() {
                            append_utf8_lossy(&buf[pos + n..end], out);
                            r.consume_buffered(end);
                            return;
                        }
                    }
                }
            }
            if pos > 0 {
                r.consume_buffered(pos);
            }
            if skip_count > 0 {
                self.skip_uvarint_bytes();
                skip_count -= 1;
            } else {
                self.append_uvarint_str_slow(out);
                return;
            }
        }
    }

    /// Reads varint-prefixed bytes into an owned byte vector.
    pub fn uvarint_bytes(&mut self) -> Option<Vec<u8>> {
        let l = self.uvarint64();
        if self.err.is_some() {
            return None;
        }
        let r = self.reader_mut_checked()?;
        if l > r.size() as u64 {
            match r.read(l as usize) {
                Ok(b) => Some(b),
                Err(e) => {
                    self.set_err(e);
                    None
                }
            }
        } else {
            let b = match r.peek(l as usize) {
                Ok(b) => b,
                Err(e) => {
                    self.set_err(e);
                    return None;
                }
            };
            if b.len() != l as usize {
                self.set_err(EncodingError::InvalidSize);
                return None;
            }
            let out = b.to_vec();
            if let Err(e) = r.skip(l as usize) {
                self.set_err(e);
                return None;
            }
            Some(out)
        }
    }

    /// Reads varint-prefixed bytes into the Decbuf's reusable scratch buffer.
    ///
    /// The returned slice is only valid until the next read operation.
    pub fn unsafe_uvarint_bytes(&mut self) -> Option<&[u8]> {
        let l = self.uvarint64();
        if self.err.is_some() {
            return None;
        }
        let mut scratch = std::mem::take(&mut self.scratch);
        scratch.clear();
        let result = {
            let Some(r) = self.reader_mut_checked() else {
                self.scratch = scratch;
                return None;
            };
            if l > r.size() as u64 {
                match r.read(l as usize) {
                    Ok(b) => {
                        scratch = b;
                        true
                    }
                    Err(e) => {
                        self.set_err(e);
                        false
                    }
                }
            } else {
                let b = match r.peek(l as usize) {
                    Ok(b) => b,
                    Err(e) => {
                        self.set_err(e);
                        return None;
                    }
                };
                if b.len() != l as usize {
                    self.set_err(EncodingError::InvalidSize);
                    false
                } else {
                    scratch.extend_from_slice(b);
                    if let Err(e) = r.skip(l as usize) {
                        self.set_err(e);
                        false
                    } else {
                        true
                    }
                }
            }
        };
        self.scratch = scratch;
        if result {
            Some(&self.scratch)
        } else {
            None
        }
    }

    /// Advances the underlying reader by l bytes.
    pub fn skip(&mut self, l: usize) {
        if self.err.is_some() {
            return;
        }
        let Some(r) = self.reader_mut_checked() else {
            return;
        };
        if let Err(e) = r.skip(l) {
            self.set_err(e);
        }
    }

    pub fn skip_uvarint_bytes(&mut self) {
        let l = self.uvarint64();
        if self.err.is_none() {
            self.skip(l as usize);
        }
    }

    /// Resets the reader to absolute segment offset off.
    pub fn reset_at(&mut self, off: usize) {
        if self.err.is_some() {
            return;
        }
        let Some(r) = self.reader_mut_checked() else {
            return;
        };
        if let Some(dist) = off.checked_sub(r.offset()) {
            if dist < r.buffered() {
                if let Err(e) = r.skip(dist) {
                    self.set_err(e);
                }
                return;
            }
        }
        if let Err(e) = r.reset_at(off) {
            self.set_err(e);
        }
    }

    /// Verifies that the final four bytes contain the CRC32 of all preceding
    /// bytes, consuming the contents of this Decbuf.
    pub fn check_crc32(&mut self, table: &Crc32Table) {
        let Some(r) = self.reader_mut_checked() else {
            return;
        };
        if r.len() <= 4 {
            self.set_err(EncodingError::InvalidSize);
            return;
        }

        let mut bytes_to_read = r.len() - 4;
        let mut raw = vec![0u8; 1024 * 1024];
        let mut crc = !0u32;
        while bytes_to_read > 0 {
            let chunk = bytes_to_read.min(raw.len());
            let buf = &mut raw[..chunk];
            if let Err(e) = r.read_into(buf) {
                self.set_err(EncodingError::context(
                    "read contents for CRC32 calculation",
                    e,
                ));
                return;
            }
            crc = table.update(crc, buf);
            bytes_to_read -= chunk;
        }
        let actual = !crc;
        let expected = self.be32();
        if self.err.is_some() {
            return;
        }
        if actual != expected {
            self.set_err(EncodingError::InvalidChecksum);
        }
    }

    pub fn len(&self) -> usize {
        self.reader.as_ref().map(|r| r.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn offset(&self) -> usize {
        self.reader.as_ref().map(|r| r.offset()).unwrap_or(0)
    }

    pub fn close(&mut self) -> Result<()> {
        match self.reader.as_mut() {
            Some(r) => r.close(),
            None => Ok(()),
        }
    }
}

impl std::fmt::Debug for Decbuf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Decbuf")
            .field("offset", &self.offset())
            .field("len", &self.len())
            .field("err", &self.err)
            .finish()
    }
}

#[inline]
fn append_utf8_lossy(bytes: &[u8], out: &mut String) {
    match std::str::from_utf8(bytes) {
        Ok(s) => out.push_str(s),
        Err(_) => out.push_str(&String::from_utf8_lossy(bytes)),
    }
}

/// Matches github.com/dennwc/varint.Uvarint.
pub fn decode_uvarint(buf: &[u8]) -> (u64, isize) {
    let sz = buf.len();
    if sz == 0 {
        return (0, 0);
    }
    let mut x = 0u64;
    let mut s = 0u32;
    for (i, &b) in buf.iter().enumerate().take(MAX_VARINT_LEN + 1) {
        if i == MAX_VARINT_LEN {
            return (0, 0);
        }
        if b < 0x80 {
            if i == 9 && b > 1 {
                return (0, -(i as isize) - 1);
            }
            return (x | (u64::from(b) << s), i as isize + 1);
        }
        x |= u64::from(b & 0x7f) << s;
        s += 7;
        if i == 9 {
            if sz == 10 {
                return (0, 0);
            }
            for (j, &next) in buf[10..].iter().enumerate() {
                if next < 0x80 {
                    return (0, -(11 + j as isize));
                }
            }
            return (0, 0);
        }
    }
    (0, 0)
}

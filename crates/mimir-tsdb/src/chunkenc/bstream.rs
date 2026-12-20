//! Bit-level stream writer and reader matching Prometheus `bstream.go` bit-for-bit.
//!
//! Ported from github.com/prometheus/prometheus/tsdb/chunkenc/bstream.go.

use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::ptr::NonNull;

use super::ChunkError;

#[inline]
const fn next_bitstream_capacity(cur_cap: usize) -> usize {
    if cur_cap < 32 {
        32
    } else if cur_cap < 64 {
        64
    } else if cur_cap < 96 {
        96
    } else if cur_cap < 128 {
        128
    } else if cur_cap < 160 {
        160
    } else if cur_cap < 192 {
        192
    } else if cur_cap < 256 {
        256
    } else {
        // 1.5x growth above 256 bytes, rounded up to 32-byte alignment, capped at `u32::MAX`.
        let next = cur_cap.saturating_add(cur_cap >> 1);
        let aligned = next.saturating_add(31) & !31;
        if aligned > u32::MAX as usize {
            u32::MAX as usize
        } else {
            aligned
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum BitCount {
    C0 = 0,
    C1 = 1,
    C2 = 2,
    C3 = 3,
    C4 = 4,
    C5 = 5,
    C6 = 6,
    C7 = 7,
    C8 = 8,
}

impl BitCount {
    #[inline(always)]
    const fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::C0,
            1 => Self::C1,
            2 => Self::C2,
            3 => Self::C3,
            4 => Self::C4,
            5 => Self::C5,
            6 => Self::C6,
            7 => Self::C7,
            _ => Self::C8,
        }
    }

    #[inline(always)]
    const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Bit-level writer matching `chunkenc.bstream` in Prometheus TSDB.
#[derive(Debug)]
pub struct BitStream {
    ptr: NonNull<u8>,
    len: u32,
    cap: u32,
    /// Number of unused right-most bits remaining in the last byte of `stream` (`0..=8`).
    count: BitCount,
    _marker: PhantomData<Vec<u8>>,
}

// SAFETY: `BitStream` uniquely owns its heap buffer just like `Vec<u8>`.
unsafe impl Send for BitStream {}
// SAFETY: `BitStream` uniquely owns its heap buffer just like `Vec<u8>`.
unsafe impl Sync for BitStream {}

struct VecGuard<'a> {
    bs: &'a mut BitStream,
    vec: ManuallyDrop<Vec<u8>>,
}

impl Drop for VecGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: `Vec::as_mut_ptr` is always non-null (dangling when capacity == 0).
        self.bs.ptr = unsafe { NonNull::new_unchecked(self.vec.as_mut_ptr()) };
        let Ok(len) = u32::try_from(self.vec.len()) else {
            std::process::abort();
        };
        let Ok(cap) = u32::try_from(self.vec.capacity()) else {
            std::process::abort();
        };
        self.bs.len = len;
        self.bs.cap = cap;
    }
}

impl Drop for BitStream {
    #[inline]
    fn drop(&mut self) {
        if self.cap > 0 {
            // SAFETY: `ptr`, `len`, `cap` were created from a `Vec<u8>` allocation.
            unsafe {
                drop(Vec::from_raw_parts(
                    self.ptr.as_ptr(),
                    self.len as usize,
                    self.cap as usize,
                ));
            }
        }
    }
}

impl Clone for BitStream {
    #[inline]
    fn clone(&self) -> Self {
        if self.len == 0 {
            Self {
                ptr: NonNull::dangling(),
                len: 0,
                cap: 0,
                count: self.count,
                _marker: PhantomData,
            }
        } else {
            Self::from_bytes(self.bytes().to_vec(), self.count.as_u8())
        }
    }
}

impl PartialEq for BitStream {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.count == other.count && self.bytes() == other.bytes()
    }
}

impl Eq for BitStream {}

impl BitStream {
    #[inline]
    pub const fn new() -> Self {
        Self {
            ptr: NonNull::dangling(),
            len: 0,
            cap: 0,
            count: BitCount::C0,
            _marker: PhantomData,
        }
    }

    #[inline]
    pub fn with_header(header_len: usize, capacity: usize) -> Self {
        let mut stream = Vec::with_capacity(capacity.max(header_len));
        stream.resize(header_len, 0);
        Self::from_bytes(stream, 0)
    }

    #[inline]
    pub fn reset(&mut self, stream: Vec<u8>) {
        *self = Self::from_bytes(stream, 0);
    }

    #[inline]
    pub fn count(&self) -> u8 {
        self.count.as_u8()
    }

    #[inline]
    pub fn from_bytes(mut stream: Vec<u8>, count: u8) -> Self {
        if stream.capacity() > u32::MAX as usize && stream.len() <= u32::MAX as usize {
            stream.shrink_to_fit();
        }
        assert!(
            stream.len() <= u32::MAX as usize && stream.capacity() <= u32::MAX as usize,
            "BitStream length/capacity ({}/{}) exceeds u32::MAX",
            stream.len(),
            stream.capacity()
        );
        let mut v = ManuallyDrop::new(stream);
        let len = v.len() as u32;
        let cap = v.capacity() as u32;
        // SAFETY: `Vec::as_mut_ptr` is always non-null (dangling when capacity == 0).
        let ptr = unsafe { NonNull::new_unchecked(v.as_mut_ptr()) };
        Self {
            ptr,
            len,
            cap,
            count: BitCount::from_u8(count),
            _marker: PhantomData,
        }
    }

    /// Truncates the stream to `new_len` bytes and sets the trailing free bit count (`0..=7`),
    /// masking off any garbage bits in the unused low bits of the final byte.
    #[inline]
    pub(crate) fn truncate_and_set_count(&mut self, new_len: usize, free_bits: u8) {
        debug_assert!(
            free_bits < 8,
            "BitStream::truncate_and_set_count called with free_bits={free_bits}"
        );
        let clamped_len = new_len.min(self.len as usize);
        self.len = clamped_len as u32;
        let free = free_bits.min(7);
        if free > 0 {
            if let Some(last) = self.bytes_mut().last_mut() {
                *last &= !((1u8 << free) - 1);
            }
        }
        self.count = BitCount::from_u8(free);
    }

    #[inline]
    fn with_vec<R>(&mut self, f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
        let vec = if self.cap == 0 {
            ManuallyDrop::new(Vec::new())
        } else {
            // SAFETY: `ptr`, `len`, `cap` belong to a valid `Vec<u8>` allocation.
            ManuallyDrop::new(unsafe {
                Vec::from_raw_parts(self.ptr.as_ptr(), self.len as usize, self.cap as usize)
            })
        };
        let mut guard = VecGuard { bs: self, vec };
        f(&mut guard.vec)
    }

    #[inline(always)]
    fn push_byte(&mut self, byte: u8) {
        if self.len < self.cap {
            // SAFETY: `self.len < self.cap` guarantees the write is within allocated capacity.
            unsafe {
                *self.ptr.as_ptr().add(self.len as usize) = byte;
            }
            self.len += 1;
        } else {
            self.grow_and_push(byte);
        }
    }

    #[cold]
    #[inline(never)]
    fn grow_and_push(&mut self, byte: u8) {
        assert!(self.len < u32::MAX, "BitStream length exceeds u32::MAX");
        let target_cap = next_bitstream_capacity(self.cap as usize);
        let additional = target_cap.saturating_sub(self.len as usize).max(1);
        self.with_vec(|v| {
            v.reserve_exact(additional);
            assert!(
                v.capacity() <= u32::MAX as usize,
                "BitStream capacity {} exceeds u32::MAX",
                v.capacity()
            );
            v.push(byte);
        });
    }

    #[inline]
    pub fn bytes(&self) -> &[u8] {
        // SAFETY: `ptr` is valid for `len` initialized bytes (or dangling with `len == 0`).
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len as usize) }
    }

    #[inline]
    pub fn bytes_mut(&mut self) -> &mut [u8] {
        // SAFETY: `ptr` is uniquely owned and valid for `len` initialized bytes.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len as usize) }
    }

    #[inline]
    pub fn into_bytes(self) -> Vec<u8> {
        let me = ManuallyDrop::new(self);
        if me.cap == 0 {
            Vec::new()
        } else {
            // SAFETY: `ptr`, `len`, `cap` belong to a valid `Vec<u8>` allocation.
            unsafe { Vec::from_raw_parts(me.ptr.as_ptr(), me.len as usize, me.cap as usize) }
        }
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.cap as usize
    }

    #[inline]
    pub fn compact(&mut self, threshold: usize) {
        if (self.cap as usize) > (self.len as usize) + threshold {
            self.with_vec(|v| v.shrink_to_fit());
        }
    }

    /// Appends a single bit to the stream.
    #[inline]
    pub fn write_bit(&mut self, bit: bool) {
        if self.count == BitCount::C0 {
            self.push_byte(0);
            self.count = BitCount::C8;
        }
        let c = self.count.as_u8();
        if bit {
            let mask = 1u8 << (c - 1);
            if let Some(last) = self.bytes_mut().last_mut() {
                *last |= mask;
            }
        }
        self.count = BitCount::from_u8(c - 1);
    }

    /// Appends a full byte to the stream (aligned or unaligned).
    #[inline]
    pub fn write_byte(&mut self, byt: u8) {
        let c = self.count.as_u8();
        if c == 0 {
            self.push_byte(byt);
            return;
        }
        if c >= 8 {
            debug_assert!(false, "BitStream::write_byte called with invalid count={c}");
            self.count = BitCount::C0;
            self.push_byte(byt);
            return;
        }
        let shift = 8 - c;
        if let Some(last) = self.bytes_mut().last_mut() {
            *last |= byt >> shift;
        }
        self.push_byte(byt << c);
    }

    /// Appends the `nbits` right-most bits of `u` in MSB-first order (`0 <= nbits <= 64`).
    #[inline]
    pub fn write_bits(&mut self, u: u64, nbits: usize) {
        if nbits == 0 {
            return;
        }
        debug_assert!(nbits <= 64);
        let mut u = u << (64 - nbits);
        let mut rem = nbits;

        let c = self.count.as_u8();
        if c > 0 {
            let free = c as usize;
            let hi = (u >> (64 - free)) as u8;
            if let Some(last) = self.bytes_mut().last_mut() {
                *last |= hi;
            }
            if rem < free {
                self.count = BitCount::from_u8((free - rem) as u8);
                return;
            }
            u <<= free;
            rem -= free;
            self.count = BitCount::C0;
        }

        while rem >= 8 {
            self.push_byte((u >> 56) as u8);
            u <<= 8;
            rem -= 8;
        }

        if rem > 0 {
            self.push_byte((u >> 56) as u8);
            self.count = BitCount::from_u8((8 - rem) as u8);
        }
    }

    /// Writes a Go-compatible ZigZag-encoded signed 64-bit varint byte-by-byte.
    #[inline]
    pub fn write_varint(&mut self, x: i64) {
        let mut ux = (x as u64) << 1;
        if x < 0 {
            ux = !ux;
        }
        self.write_uvarint(ux);
    }

    /// Writes a Go-compatible unsigned LEB128 64-bit varint byte-by-byte.
    #[inline]
    pub fn write_uvarint(&mut self, mut x: u64) {
        while x >= 0x80 {
            self.write_byte((x as u8) | 0x80);
            x >>= 7;
        }
        self.write_byte(x as u8);
    }
}

impl Default for BitStream {
    fn default() -> Self {
        Self::new()
    }
}

#[inline]
const fn bitmask(nbits: u8) -> u64 {
    if nbits >= 64 {
        u64::MAX
    } else {
        (1u64 << nbits) - 1
    }
}

/// Saved state of a strict [BitReader], resumable over the same stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BitReaderState {
    pub stream_offset: usize,
    pub buffer: u64,
    pub valid: u8,
}

/// Bit-level reader matching `chunkenc.bstreamReader` in Prometheus TSDB.
#[derive(Clone, Debug)]
pub struct BitReader<'a> {
    stream: &'a [u8],
    stream_offset: usize,
    buffer: u64,
    pub(crate) valid: u8,
    /// Enables Prometheus XOR's short-tail read semantics. Other chunk codecs
    /// keep strict end-of-stream errors.
    short_reads: bool,
}

impl<'a> BitReader<'a> {
    #[inline]
    pub fn new(stream: &'a [u8]) -> Self {
        Self {
            stream,
            stream_offset: 0,
            buffer: 0,
            valid: 0,
            short_reads: false,
        }
    }

    /// Enables the exact short-tail behavior of Prometheus' XOR bstreamReader.
    #[inline]
    pub fn with_short_tail_reads(mut self) -> Self {
        self.short_reads = true;
        self
    }

    /// Snapshot of the strict-mode reader, resumable over the same stream.
    #[inline]
    pub fn state(&self) -> BitReaderState {
        debug_assert!(self.is_strict(), "BitReaderState is for strict readers");
        BitReaderState {
            stream_offset: self.stream_offset,
            buffer: self.buffer,
            valid: self.valid,
        }
    }

    /// Resumes a strict (non short-tail) reader. st must come from state() on the same stream.
    #[inline]
    pub fn resume(stream: &'a [u8], st: BitReaderState) -> Self {
        debug_assert!(st.stream_offset <= stream.len());
        Self {
            stream,
            stream_offset: st.stream_offset,
            buffer: st.buffer,
            valid: st.valid,
            short_reads: false,
        }
    }

    #[inline]
    pub(crate) fn is_strict(&self) -> bool {
        !self.short_reads
    }

    #[cfg(test)]
    fn state_for_test(&self) -> (usize, u64, u8) {
        (self.stream_offset, self.buffer, self.valid)
    }

    #[inline]
    pub fn valid_bits(&self) -> u8 {
        self.valid
    }

    /// Returns (consumed_bytes, free_bits) where consumed_bytes is the exact byte prefix
    /// of stream containing all bits read so far and free_bits is in 0..=7.
    #[inline]
    pub fn consumed_bytes_and_free_bits(&self) -> (usize, u8) {
        let unread_bytes = (self.valid as usize) / 8;
        let free_bits = self.valid % 8;
        (self.stream_offset.saturating_sub(unread_bytes), free_bits)
    }

    #[inline]
    pub fn remaining_bits(&self) -> usize {
        self.stream
            .len()
            .saturating_sub(self.stream_offset)
            .saturating_mul(8)
            .saturating_add(self.valid as usize)
    }

    #[inline]
    pub fn read_bit_fast(&mut self) -> Result<bool, ChunkError> {
        if self.valid == 0 {
            return Err(ChunkError::UnexpectedEof);
        }
        self.valid -= 1;
        Ok(if self.short_reads {
            self.valid < 64 && (self.buffer & (1u64 << self.valid)) != 0
        } else {
            (self.buffer & (1u64 << self.valid)) != 0
        })
    }

    #[inline]
    pub fn read_bits_fast(&mut self, nbits: u8) -> Result<u64, ChunkError> {
        if nbits == 0 {
            return Ok(0);
        }
        if nbits > self.valid {
            return Err(ChunkError::UnexpectedEof);
        }
        self.valid -= nbits;
        Ok(if self.short_reads {
            if self.valid >= 64 {
                0
            } else {
                (self.buffer >> self.valid) & bitmask(nbits)
            }
        } else {
            (self.buffer >> self.valid) & bitmask(nbits)
        })
    }

    #[inline]
    pub fn read_bit(&mut self) -> Result<bool, ChunkError> {
        if self.valid == 0 && !self.load_next_buffer(1) {
            return Err(ChunkError::UnexpectedEof);
        }
        if self.short_reads {
            self.valid = self.valid.wrapping_sub(1);
            return Ok(self.valid < 64 && (self.buffer & (1u64 << self.valid)) != 0);
        }
        self.valid -= 1;
        let mask = 1u64 << self.valid;
        Ok((self.buffer & mask) != 0)
    }

    #[inline]
    pub fn peek_bit(&self) -> Option<bool> {
        if self.valid >= 1 {
            let shift = self.valid - 1;
            Some(if self.short_reads && shift >= 64 {
                false
            } else {
                ((self.buffer >> shift) & 1) != 0
            })
        } else {
            None
        }
    }

    #[inline]
    pub fn consume_bit_unchecked(&mut self) {
        self.valid = if self.short_reads {
            self.valid.wrapping_sub(1)
        } else {
            self.valid - 1
        };
    }

    #[inline]
    pub fn peek_bits_fast(&self, nbits: u8) -> Option<u64> {
        if self.valid >= nbits {
            let shift = self.valid - nbits;
            Some(if self.short_reads && shift >= 64 {
                0
            } else {
                (self.buffer >> shift) & bitmask(nbits)
            })
        } else {
            None
        }
    }

    #[inline]
    pub fn consume_bits_unchecked(&mut self, nbits: u8) {
        self.valid = if self.short_reads {
            self.valid.wrapping_sub(nbits)
        } else {
            self.valid - nbits
        };
    }

    /// Reads nbits bits (0 <= nbits <= 64) MSB-first into the lower bits of a u64.
    /// In short-tail mode this is an exact port of Prometheus
    /// bstreamReader.readBits, including short loads and uint8 underflow.
    #[inline]
    pub fn read_bits(&mut self, nbits: u8) -> Result<u64, ChunkError> {
        if nbits == 0 {
            return Ok(0);
        }
        debug_assert!(nbits <= 64);
        if !self.short_reads {
            if nbits <= self.valid {
                self.valid -= nbits;
                return Ok((self.buffer >> self.valid) & bitmask(nbits));
            }
            return self.read_bits_strict_split(nbits);
        }
        self.read_bits_short_tail(nbits)
    }

    #[cold]
    #[inline(never)]
    fn read_bits_strict_split(&mut self, nbits: u8) -> Result<u64, ChunkError> {
        if self.valid == 0 && !self.load_next_buffer(nbits) {
            return Err(ChunkError::UnexpectedEof);
        }
        if nbits <= self.valid {
            self.valid -= nbits;
            return Ok((self.buffer >> self.valid) & bitmask(nbits));
        }
        let mask1 = bitmask(self.valid);
        let rem = nbits - self.valid;
        let mut v = (self.buffer & mask1) << rem;
        self.valid = 0;
        if !self.load_next_buffer(rem) || self.valid < rem {
            return Err(ChunkError::UnexpectedEof);
        }
        v |= (self.buffer >> (self.valid - rem)) & bitmask(rem);
        self.valid -= rem;
        Ok(v)
    }

    #[inline(never)]
    fn read_bits_short_tail(&mut self, nbits: u8) -> Result<u64, ChunkError> {
        if self.valid == 0 && !self.load_next_buffer(nbits) {
            return Err(ChunkError::UnexpectedEof);
        }
        if nbits <= self.valid {
            self.valid -= nbits;
            return Ok(if self.valid >= 64 {
                0
            } else {
                (self.buffer >> self.valid) & bitmask(nbits)
            });
        }

        let remaining = nbits - self.valid;
        let high = if remaining >= 64 {
            0
        } else {
            (self.buffer & bitmask(self.valid)) << remaining
        };
        let mut v = high;
        self.valid = 0;
        if !self.load_next_buffer(remaining) {
            return Err(ChunkError::UnexpectedEof);
        }
        let shift = self.valid.wrapping_sub(remaining);
        if shift < 64 {
            v |= (self.buffer >> shift) & bitmask(remaining);
        }
        self.valid = shift;
        Ok(v)
    }

    /// Reads one varbit item as its decode-table entry plus raw value bits
    /// without changing the state the bit-serial reader would leave behind.
    ///
    /// Short-tail readers, truncated items at EOF, and items spanning more than
    /// one additional load return `None` with the reader unchanged; the caller
    /// then uses the slow path.
    #[inline(always)]
    pub(crate) fn read_varbit_ones_bits_fast(
        &mut self,
    ) -> Option<(&'static super::varbit::VarbitEntry, u64)> {
        if self.short_reads {
            return None;
        }
        self.read_varbit_ones_bits_fast_strict()
    }

    #[inline(always)]
    pub(crate) fn read_varbit_ones_bits_fast_strict(
        &mut self,
    ) -> Option<(&'static super::varbit::VarbitEntry, u64)> {
        debug_assert!(self.is_strict());
        let v = self.valid;
        if v != 0 {
            if self.buffer & (1u64 << (v - 1)) == 0 {
                self.valid = v - 1;
                return Some((&super::varbit::VARBIT_TABLE[0], 0));
            }
            let aligned = self.buffer << (64 - v);
            let ones = (!aligned).leading_zeros().min(8) as usize;
            let entry = &super::varbit::VARBIT_TABLE[ones];
            if entry.need <= v {
                let new_v = v - entry.need;
                self.valid = new_v;
                let bits = (self.buffer >> new_v) & entry.mask;
                return Some((entry, bits));
            }
        }
        self.read_varbit_ones_bits_boundary()
    }

    #[inline(never)]
    fn read_varbit_ones_bits_boundary(
        &mut self,
    ) -> Option<(&'static super::varbit::VarbitEntry, u64)> {
        let off = self.stream_offset;
        if let Some(bytes) = self.stream.get(off..off + 8) {
            let w = u64::from_be_bytes(<[u8; 8]>::try_from(bytes).ok()?);
            let v = u32::from(self.valid);
            let hi = self.buffer & bitmask(self.valid);
            let combined = (u128::from(hi) << 64) | u128::from(w);
            let total = v + 64;
            let top = (combined >> (total - 8)) as u8;
            let ones = top.leading_ones() as usize;
            let entry = &super::varbit::VARBIT_TABLE[ones];
            let need = u32::from(entry.need);
            debug_assert!(need > v);
            if need > total {
                return None;
            }
            let rem = total - need;
            let bits = ((combined >> rem) as u64) & entry.mask;
            self.buffer = w;
            self.stream_offset = off + 8;
            self.valid = rem as u8;
            return Some((entry, bits));
        }
        self.read_varbit_ones_bits_tail()
    }

    #[cold]
    #[inline(never)]
    fn read_varbit_ones_bits_tail(&mut self) -> Option<(&'static super::varbit::VarbitEntry, u64)> {
        let off = self.stream_offset;
        let len = self.stream.len();
        if off >= len {
            return None;
        }
        let rem_bytes = len - off;
        let mut w = 0u64;
        for &b in &self.stream[off..len] {
            w = (w << 8) | u64::from(b);
        }
        let loaded_bits = (rem_bytes * 8) as u32;
        let v = u32::from(self.valid);
        let hi = self.buffer & bitmask(self.valid);
        let combined = (u128::from(hi) << loaded_bits) | u128::from(w);
        let total = v + loaded_bits;
        if total == 0 {
            return None;
        }
        let top = if total >= 8 {
            (combined >> (total - 8)) as u8
        } else {
            (combined << (8 - total)) as u8
        };
        let ones = top.leading_ones() as usize;
        let entry = &super::varbit::VARBIT_TABLE[ones];
        let need = u32::from(entry.need);
        debug_assert!(need > v);
        if need > total {
            return None;
        }
        let rem = total - need;
        let bits = ((combined >> rem) as u64) & entry.mask;
        self.buffer = w;
        self.stream_offset = off + rem_bytes;
        self.valid = rem as u8;
        Some((entry, bits))
    }

    #[cold]
    #[inline(never)]
    fn decode_varbit_int_boundary_or_slow(
        &mut self,
        buf: &mut u64,
        v: &mut u8,
        off: &mut usize,
    ) -> Result<i64, ChunkError> {
        self.buffer = *buf;
        self.valid = *v;
        self.stream_offset = *off;
        let dod = if let Some((entry, bits)) = self.read_varbit_ones_bits_boundary() {
            super::varbit::varbit_sign_entry(entry, bits)
        } else {
            super::varbit::read_varbit_int_slow(self)?
        };
        *buf = self.buffer;
        *v = self.valid;
        *off = self.stream_offset;
        Ok(dod)
    }

    /// Decodes `buckets.len()` varbit delta-of-deltas into `buckets` and `deltas`
    /// while keeping reader state in local registers.
    #[inline]
    pub fn decode_varbit_int_deltas_strict(
        &mut self,
        buckets: &mut [i64],
        deltas: &mut [i64],
    ) -> Result<(), ChunkError> {
        debug_assert!(self.is_strict());
        assert_eq!(buckets.len(), deltas.len());
        let mut buf = self.buffer;
        let mut v = self.valid;
        let mut off = self.stream_offset;
        let stream = self.stream;

        for (bucket, delta) in buckets.iter_mut().zip(deltas.iter_mut()) {
            if v >= 5 {
                let top2 = (buf >> (v - 2)) & 0b11;
                if top2 < 2 {
                    v -= 1;
                    *bucket = bucket.wrapping_add(*delta);
                    continue;
                }
                if top2 == 2 {
                    v -= 5;
                    let raw = ((buf >> v) & 0x7) as i64;
                    let dod = ((raw + 3) & 7) - 3;
                    let d = delta.wrapping_add(dod);
                    *delta = d;
                    *bucket = bucket.wrapping_add(d);
                    continue;
                }
            } else if v != 0 && (buf & (1u64 << (v - 1))) == 0 {
                v -= 1;
                *bucket = bucket.wrapping_add(*delta);
                continue;
            }
            let dod = if v != 0 {
                let aligned = buf << (64 - v);
                let ones = (!aligned).leading_zeros().min(8) as usize;
                let entry = &super::varbit::VARBIT_TABLE[ones];
                if entry.need <= v {
                    v -= entry.need;
                    let bits = (buf >> v) & entry.mask;
                    super::varbit::varbit_sign_entry(entry, bits)
                } else if let Some(bytes) = (ones < 8).then(|| stream.get(off..off + 8)).flatten() {
                    let w = u64::from_be_bytes(<[u8; 8]>::try_from(bytes).unwrap());
                    let hi64 = (buf << (64 - v)) | (w >> v);
                    let true_ones = (!hi64).leading_zeros().min(8) as usize;
                    if true_ones < 8 {
                        let true_entry = &super::varbit::VARBIT_TABLE[true_ones];
                        let bits = (hi64 >> (64 - true_entry.need)) & true_entry.mask;
                        buf = w;
                        off += 8;
                        v = (64 + v) - true_entry.need;
                        super::varbit::varbit_sign_entry(true_entry, bits)
                    } else {
                        self.decode_varbit_int_boundary_or_slow(&mut buf, &mut v, &mut off)?
                    }
                } else {
                    self.decode_varbit_int_boundary_or_slow(&mut buf, &mut v, &mut off)?
                }
            } else if let Some(bytes) = stream.get(off..off + 8) {
                let w = u64::from_be_bytes(<[u8; 8]>::try_from(bytes).unwrap());
                if (w >> 63) == 0 {
                    buf = w;
                    off += 8;
                    v = 63;
                    *bucket = bucket.wrapping_add(*delta);
                    continue;
                }
                let ones = (!w).leading_zeros().min(8) as usize;
                let entry = &super::varbit::VARBIT_TABLE[ones];
                if entry.need <= 64 {
                    buf = w;
                    off += 8;
                    v = 64 - entry.need;
                    let bits = (w >> v) & entry.mask;
                    super::varbit::varbit_sign_entry(entry, bits)
                } else {
                    self.decode_varbit_int_boundary_or_slow(&mut buf, &mut v, &mut off)?
                }
            } else {
                self.decode_varbit_int_boundary_or_slow(&mut buf, &mut v, &mut off)?
            };

            let d = delta.wrapping_add(dod);
            *delta = d;
            *bucket = bucket.wrapping_add(d);
        }

        self.buffer = buf;
        self.valid = v;
        self.stream_offset = off;
        Ok(())
    }

    #[inline]
    pub fn read_byte(&mut self) -> Result<u8, ChunkError> {
        self.read_bits(8).map(|v| v as u8)
    }

    /// Reads a Go-compatible unsigned LEB128 64-bit varint.
    #[inline]
    pub fn read_uvarint(&mut self) -> Result<u64, ChunkError> {
        let mut x = 0u64;
        let mut s = 0u32;
        for _ in 0..10 {
            let byt = self.read_byte()?;
            if byt < 0x80 {
                if s >= 64 || (s == 63 && byt > 1) {
                    return Err(ChunkError::UnexpectedEof);
                }
                return Ok(x | (u64::from(byt) << s));
            }
            x |= u64::from(byt & 0x7f) << s;
            s += 7;
        }
        Err(ChunkError::UnexpectedEof)
    }

    /// Reads a Go-compatible ZigZag-encoded signed varint.
    #[inline]
    pub fn read_varint(&mut self) -> Result<i64, ChunkError> {
        let ux = self.read_uvarint()?;
        let x = (ux >> 1) as i64;
        if (ux & 1) != 0 {
            Ok(!x)
        } else {
            Ok(x)
        }
    }

    #[inline]
    fn load_next_buffer(&mut self, nbits: u8) -> bool {
        if self.stream_offset >= self.stream.len() {
            return false;
        }
        let limit = self.stream_offset + 8;
        if (!self.short_reads && limit <= self.stream.len()) || limit < self.stream.len() {
            let Some(bytes) = self.stream.get(self.stream_offset..limit) else {
                return false;
            };
            let Ok(bytes) = <[u8; 8]>::try_from(bytes) else {
                return false;
            };
            self.buffer = u64::from_be_bytes(bytes);
            self.stream_offset = limit;
            self.valid = 64;
            return true;
        }
        self.load_tail(nbits)
    }

    #[cold]
    #[inline(never)]
    fn load_tail(&mut self, nbits: u8) -> bool {
        if self.short_reads {
            let mut nbytes = usize::from(nbits / 8) + 1;
            if self.stream_offset + nbytes > self.stream.len() {
                nbytes = self.stream.len() - self.stream_offset;
            }
            let mut buffer = 0u64;
            let mut skip = 0usize;
            if self.stream_offset + nbytes == self.stream.len() {
                if let Some(&last) = self.stream.last() {
                    buffer |= u64::from(last);
                }
                skip = 1;
            }
            for i in 0..nbytes.saturating_sub(skip) {
                buffer |= u64::from(self.stream[self.stream_offset + i]) << (8 * (nbytes - i - 1));
            }
            self.buffer = buffer;
            self.stream_offset += nbytes;
            self.valid = (nbytes * 8) as u8;
            return true;
        }

        let avail = self.stream.len() - self.stream_offset;
        let mut buffer = 0u64;
        for &b in &self.stream[self.stream_offset..self.stream.len()] {
            buffer = (buffer << 8) | u64::from(b);
        }
        self.buffer = buffer;
        self.stream_offset += avail;
        self.valid = (avail * 8) as u8;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bit_write_read_roundtrip() {
        let mut bs = BitStream::new();
        bs.write_bit(true);
        bs.write_bit(false);
        bs.write_bits(0b10110, 5);
        bs.write_byte(0xAB);
        bs.write_bits(0xDEAD_BEEF_CAFE_BABE, 64);
        bs.write_varint(-123456789);
        bs.write_uvarint(9876543210);

        let mut br = BitReader::new(bs.bytes());
        assert!(br.read_bit().unwrap());
        assert!(!br.read_bit().unwrap());
        assert_eq!(br.read_bits(5).unwrap(), 0b10110);
        assert_eq!(br.read_byte().unwrap(), 0xAB);
        assert_eq!(br.read_bits(64).unwrap(), 0xDEAD_BEEF_CAFE_BABE);
        assert_eq!(br.read_varint().unwrap(), -123456789);
        assert_eq!(br.read_uvarint().unwrap(), 9876543210);
    }

    #[test]
    fn bitstream_size_and_compact_growth_steps() {
        assert_eq!(std::mem::size_of::<BitStream>(), 24);
        let mut bs = BitStream::with_header(2, 32);
        let mut caps = vec![bs.capacity()];
        for i in 0..400usize {
            bs.write_byte((i & 0xff) as u8);
            let c = bs.capacity();
            if *caps.last().unwrap() != c {
                caps.push(c);
            }
        }
        // Verify compact steps avoid jumping straight from 128 -> 256 -> 512.
        assert!(caps.contains(&32), "caps={caps:?}");
        assert!(caps.contains(&64), "caps={caps:?}");
        assert!(caps.contains(&96), "caps={caps:?}");
        assert!(caps.contains(&128), "caps={caps:?}");
        assert!(caps.contains(&160), "caps={caps:?}");
        assert!(caps.contains(&192), "caps={caps:?}");
        assert!(caps.contains(&256), "caps={caps:?}");
        assert!(caps.contains(&384), "caps={caps:?}");
        assert!(!caps.contains(&512), "caps={caps:?}");
    }

    #[test]
    fn next_bitstream_capacity_clamps_to_u32_max() {
        assert_eq!(next_bitstream_capacity(2_863_311_510), u32::MAX as usize);
        assert_eq!(
            next_bitstream_capacity(u32::MAX as usize),
            u32::MAX as usize
        );
        assert!(next_bitstream_capacity(2_000_000_000) <= u32::MAX as usize);
    }

    #[test]
    fn resume_continues_random_read_sequences_at_every_tail_length() {
        let mut seed = 0x4d59_5df4_d0f3_3173u64;
        let mut rand = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let iters = if cfg!(miri) { 2 } else { 64 };
        for len in 0..40usize {
            let stream: Vec<u8> = (0..len).map(|_| rand() as u8).collect();
            for _ in 0..iters {
                let mut reference = BitReader::new(&stream);
                let mut resumed = BitReader::new(&stream);
                for step in 0..64 {
                    if step % 7 == 0 {
                        let st = resumed.state();
                        assert!(resumed.is_strict());
                        resumed = BitReader::resume(&stream, st);
                    }
                    let nbits = (rand() % 65) as u8;
                    let want = reference.read_bits(nbits);
                    let got = resumed.read_bits(nbits);
                    assert_eq!(
                        got.as_ref().map_err(ToString::to_string),
                        want.as_ref().map_err(ToString::to_string),
                        "len={len} step={step} nbits={nbits}"
                    );
                }
            }
        }
    }

    #[test]
    fn resume_preserves_remaining_bits_at_every_tail_length() {
        for len in 0..48usize {
            let stream: Vec<u8> = (0..len).map(|i| (i as u8).wrapping_mul(37)).collect();
            for consumed in 0..=len.saturating_mul(8) {
                let mut direct = BitReader::new(&stream);
                let mut prefix = consumed;
                while prefix >= 7 {
                    direct.read_bits(7).unwrap();
                    prefix -= 7;
                }
                if prefix > 0 {
                    direct.read_bits(prefix as u8).unwrap();
                }
                let state = direct.state();
                let resumed = BitReader::resume(&stream, state);
                assert_eq!(
                    resumed.remaining_bits(),
                    direct.remaining_bits(),
                    "len={len} consumed={consumed}"
                );
            }
        }
    }

    #[test]
    fn read_bits_partial_tail_buffer_returns_eof_without_underflow() {
        // 3 bytes total: read 16 bits leaving 8 valid bits, then request 64 bits with only
        // 1 byte (8 bits) remaining in stream -> must return UnexpectedEof without underflow.
        let mut br = BitReader::new(&[0xaa, 0xbb, 0xcc]);
        assert_eq!(br.read_bits(16).unwrap(), 0xaabb);
        // Only 8 bits remain in the stream while valid == 0 or valid > 0:
        let mut br2 = BitReader::new(&[0xaa, 0xbb, 0xcc]);
        assert_eq!(br2.read_bits(8).unwrap(), 0xaa);
        assert!(matches!(br2.read_bits(64), Err(ChunkError::UnexpectedEof)));
    }
}

#[cfg(test)]
#[path = "bstream/tests_w8.rs"]
mod tests_w8;

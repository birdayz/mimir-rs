//! W8 frozen reference for the read_bits/load_next_buffer refactor.

use super::*;

#[derive(Clone, Debug)]
struct RefBitReader<'a> {
    stream: &'a [u8],
    stream_offset: usize,
    buffer: u64,
    valid: u8,
    short_reads: bool,
}

impl<'a> RefBitReader<'a> {
    fn remaining_bits(&self) -> usize {
        self.stream
            .len()
            .saturating_sub(self.stream_offset)
            .saturating_mul(8)
            .saturating_add(self.valid as usize)
    }

    fn consumed_bytes_and_free_bits(&self) -> (usize, u8) {
        let unread_bytes = (self.valid as usize) / 8;
        let free_bits = self.valid % 8;
        (self.stream_offset.saturating_sub(unread_bytes), free_bits)
    }

    fn new(stream: &'a [u8], short_reads: bool) -> Self {
        Self {
            stream,
            stream_offset: 0,
            buffer: 0,
            valid: 0,
            short_reads,
        }
    }

    fn state(&self) -> (usize, u64, u8) {
        (self.stream_offset, self.buffer, self.valid)
    }

    fn read_bits(&mut self, nbits: u8) -> Result<u64, ChunkError> {
        if nbits == 0 {
            return Ok(0);
        }
        debug_assert!(nbits <= 64);
        if !self.short_reads {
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
            return Ok(v);
        }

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

    fn load_next_buffer(&mut self, nbits: u8) -> bool {
        if self.stream_offset >= self.stream.len() {
            return false;
        }
        if self.short_reads {
            if self.stream_offset + 8 < self.stream.len() {
                let mut arr = [0u8; 8];
                arr.copy_from_slice(&self.stream[self.stream_offset..self.stream_offset + 8]);
                self.buffer = u64::from_be_bytes(arr);
                self.stream_offset += 8;
                self.valid = 64;
                return true;
            }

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

        if self.stream_offset + 8 < self.stream.len() {
            let mut arr = [0u8; 8];
            arr.copy_from_slice(&self.stream[self.stream_offset..self.stream_offset + 8]);
            self.buffer = u64::from_be_bytes(arr);
            self.stream_offset += 8;
            self.valid = 64;
            return true;
        }

        let avail = self.stream.len() - self.stream_offset;
        let nbytes = ((nbits as usize / 8) + 1).min(avail);
        let mut buffer = 0u64;
        for i in 0..nbytes {
            buffer |= u64::from(self.stream[self.stream_offset + i]) << (8 * (nbytes - i - 1));
        }
        self.buffer = buffer;
        self.stream_offset += nbytes;
        self.valid = (nbytes * 8) as u8;
        true
    }
}

#[test]
fn read_bits_split_refactor_identical() {
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut rand = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let iters = if cfg!(miri) { 4 } else { 250 };
    for short_reads in [false, true] {
        for len in 0..40usize {
            let stream: Vec<u8> = (0..len).map(|_| rand() as u8).collect();
            for _ in 0..iters {
                let mut got = BitReader::new(&stream);
                let mut want = RefBitReader::new(&stream, short_reads);
                if short_reads {
                    got = got.with_short_tail_reads();
                }
                for step in 0..32usize {
                    let nbits = (rand() % 65) as u8;
                    let g = got.read_bits(nbits);
                    let w = want.read_bits(nbits);
                    assert_eq!(
                        g.as_ref().map_err(ToString::to_string),
                        w.as_ref().map_err(ToString::to_string),
                        "short={short_reads} len={len} step={step} nbits={nbits}"
                    );
                    if short_reads || g.is_ok() {
                        assert_eq!(
                            got.remaining_bits(),
                            want.remaining_bits(),
                            "short={short_reads} len={len} step={step} nbits={nbits} rem"
                        );
                        assert_eq!(
                            got.consumed_bytes_and_free_bits(),
                            want.consumed_bytes_and_free_bits(),
                            "short={short_reads} len={len} step={step} nbits={nbits} consumed"
                        );
                    }
                    if short_reads {
                        assert_eq!(
                            got.state_for_test(),
                            want.state(),
                            "short={short_reads} len={len} step={step} nbits={nbits}"
                        );
                    } else if g.is_err() {
                        break;
                    }
                }
            }
        }
    }
}

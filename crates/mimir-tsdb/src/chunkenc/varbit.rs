//! Variable-bit integer encoding used by XOR and Histogram chunks.
//!
//! Ported from github.com/prometheus/prometheus/tsdb/chunkenc/varbit.go.

use super::bstream::{BitReader, BitStream};
use super::ChunkError;

/// Returns whether `x` fits into `nbits` using Prometheus's asymmetric signed range:
/// `[-((1 << (nbits - 1)) - 1), 1 << (nbits - 1)]`.
#[inline]
pub(crate) fn bit_range(x: i64, nbits: u8) -> bool {
    debug_assert!((2..=63).contains(&nbits));
    let half = 1i64 << (nbits - 1);
    -(half - 1) <= x && x <= half
}

#[inline]
fn bit_range_uint(x: u64, nbits: u32) -> bool {
    x.leading_zeros() >= 64 - nbits
}

/// Writes a signed `i64` using Prometheus varbit encoding.
pub fn put_varbit_int(b: &mut BitStream, val: i64) {
    let uval = val as u64;
    if val == 0 {
        b.write_bit(false);
    } else if bit_range(val, 3) {
        b.write_bits(0b10, 2);
        b.write_bits(uval, 3);
    } else if bit_range(val, 6) {
        b.write_bits(0b110, 3);
        b.write_bits(uval, 6);
    } else if bit_range(val, 9) {
        b.write_bits(0b1110, 4);
        b.write_bits(uval, 9);
    } else if bit_range(val, 12) {
        b.write_bits(0b11110, 5);
        b.write_bits(uval, 12);
    } else if bit_range(val, 18) {
        b.write_bits(0b111110, 6);
        b.write_bits(uval, 18);
    } else if bit_range(val, 25) {
        b.write_bits(0b1111110, 7);
        b.write_bits(uval, 25);
    } else if bit_range(val, 56) {
        b.write_bits(0b11111110, 8);
        b.write_bits(uval, 56);
    } else {
        b.write_bits(0b11111111, 8);
        b.write_bits(uval, 64);
    }
}

/// Writes a signed `i64` using Prometheus varbit encoding, fusing the prefix and value bits.
#[inline]
pub fn put_varbit_int_fast(b: &mut BitStream, val: i64) {
    let uval = val as u64;
    if val == 0 {
        b.write_bit(false);
    } else if bit_range(val, 3) {
        b.write_bits((0b10 << 3) | (uval & 0x7), 5);
    } else if bit_range(val, 6) {
        b.write_bits((0b110 << 6) | (uval & 0x3F), 9);
    } else if bit_range(val, 9) {
        b.write_bits((0b1110 << 9) | (uval & 0x1FF), 13);
    } else if bit_range(val, 12) {
        b.write_bits((0b11110 << 12) | (uval & 0xFFF), 17);
    } else if bit_range(val, 18) {
        b.write_bits((0b111110 << 18) | (uval & 0x3_FFFF), 24);
    } else if bit_range(val, 25) {
        b.write_bits((0b1111110 << 25) | (uval & 0x1FF_FFFF), 32);
    } else if bit_range(val, 56) {
        b.write_bits((0b11111110 << 56) | (uval & 0x00FF_FFFF_FFFF_FFFF), 64);
    } else {
        b.write_bits(0b11111111, 8);
        b.write_bits(uval, 64);
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct VarbitEntry {
    pub mask: u64,
    pub half: u64,
    pub modulus: u64,
    pub need: u8,
}

pub(crate) const VARBIT_TABLE: [VarbitEntry; 9] = [
    VarbitEntry {
        mask: 0,
        half: u64::MAX,
        modulus: 0,
        need: 1,
    },
    VarbitEntry {
        mask: (1u64 << 3) - 1,
        half: 1u64 << 2,
        modulus: 1u64 << 3,
        need: 5,
    },
    VarbitEntry {
        mask: (1u64 << 6) - 1,
        half: 1u64 << 5,
        modulus: 1u64 << 6,
        need: 9,
    },
    VarbitEntry {
        mask: (1u64 << 9) - 1,
        half: 1u64 << 8,
        modulus: 1u64 << 9,
        need: 13,
    },
    VarbitEntry {
        mask: (1u64 << 12) - 1,
        half: 1u64 << 11,
        modulus: 1u64 << 12,
        need: 17,
    },
    VarbitEntry {
        mask: (1u64 << 18) - 1,
        half: 1u64 << 17,
        modulus: 1u64 << 18,
        need: 24,
    },
    VarbitEntry {
        mask: (1u64 << 25) - 1,
        half: 1u64 << 24,
        modulus: 1u64 << 25,
        need: 32,
    },
    VarbitEntry {
        mask: (1u64 << 56) - 1,
        half: 1u64 << 55,
        modulus: 1u64 << 56,
        need: 64,
    },
    VarbitEntry {
        mask: u64::MAX,
        half: u64::MAX,
        modulus: 0,
        need: 72,
    },
];

#[inline(always)]
pub(crate) fn varbit_sign_entry(entry: &VarbitEntry, bits: u64) -> i64 {
    let neg_mask = ((entry.half < bits) as u64).wrapping_neg();
    bits.wrapping_sub(entry.modulus & neg_mask) as i64
}

/// Reads a signed `i64` encoded with [`put_varbit_int`].
#[inline]
pub fn read_varbit_int(b: &mut BitReader<'_>) -> Result<i64, ChunkError> {
    if let Some((entry, bits)) = b.read_varbit_ones_bits_fast() {
        return Ok(varbit_sign_entry(entry, bits));
    }
    read_varbit_int_slow(b)
}

/// Strict-mode variant of [`read_varbit_int`] (omits the `short_reads` branch).
#[inline]
pub fn read_varbit_int_strict(b: &mut BitReader<'_>) -> Result<i64, ChunkError> {
    debug_assert!(b.is_strict());
    if let Some((entry, bits)) = b.read_varbit_ones_bits_fast_strict() {
        return Ok(varbit_sign_entry(entry, bits));
    }
    read_varbit_int_slow(b)
}

/// Reference implementation: the original bit-serial decoder.
#[cold]
#[inline(never)]
pub(crate) fn read_varbit_int_slow(b: &mut BitReader<'_>) -> Result<i64, ChunkError> {
    let mut d: u8 = 0;
    for _ in 0..8 {
        d <<= 1;
        let bit = b.read_bit()?;
        if !bit {
            break;
        }
        d |= 1;
    }

    let sz: u8 = match d {
        0b0 => return Ok(0),
        0b10 => 3,
        0b110 => 6,
        0b1110 => 9,
        0b11110 => 12,
        0b111110 => 18,
        0b1111110 => 25,
        0b11111110 => 56,
        0b11111111 => {
            let bits = b.read_bits(64)?;
            return Ok(bits as i64);
        }
        other => return Err(ChunkError::InvalidVarbitPattern(other)),
    };

    let mut bits = b.read_bits(sz)?;
    if bits > (1u64 << (sz - 1)) {
        bits = bits.wrapping_sub(1u64 << sz);
    }
    Ok(bits as i64)
}

/// Writes an unsigned `u64` using Prometheus varbit encoding.
pub fn put_varbit_uint(b: &mut BitStream, val: u64) {
    if val == 0 {
        b.write_bit(false);
    } else if bit_range_uint(val, 3) {
        b.write_bits(0b10, 2);
        b.write_bits(val, 3);
    } else if bit_range_uint(val, 6) {
        b.write_bits(0b110, 3);
        b.write_bits(val, 6);
    } else if bit_range_uint(val, 9) {
        b.write_bits(0b1110, 4);
        b.write_bits(val, 9);
    } else if bit_range_uint(val, 12) {
        b.write_bits(0b11110, 5);
        b.write_bits(val, 12);
    } else if bit_range_uint(val, 18) {
        b.write_bits(0b111110, 6);
        b.write_bits(val, 18);
    } else if bit_range_uint(val, 25) {
        b.write_bits(0b1111110, 7);
        b.write_bits(val, 25);
    } else if bit_range_uint(val, 56) {
        b.write_bits(0b11111110, 8);
        b.write_bits(val, 56);
    } else {
        b.write_bits(0b11111111, 8);
        b.write_bits(val, 64);
    }
}

/// Reads an unsigned `u64` encoded with [`put_varbit_uint`].
#[inline]
pub fn read_varbit_uint(b: &mut BitReader<'_>) -> Result<u64, ChunkError> {
    if let Some((_, bits)) = b.read_varbit_ones_bits_fast() {
        return Ok(bits);
    }
    read_varbit_uint_slow(b)
}

/// Reference implementation: the original bit-serial decoder.
#[cold]
#[inline(never)]
pub(crate) fn read_varbit_uint_slow(b: &mut BitReader<'_>) -> Result<u64, ChunkError> {
    let mut d: u8 = 0;
    for _ in 0..8 {
        d <<= 1;
        let bit = b.read_bit()?;
        if !bit {
            break;
        }
        d |= 1;
    }

    let sz: u8 = match d {
        0b0 => return Ok(0),
        0b10 => 3,
        0b110 => 6,
        0b1110 => 9,
        0b11110 => 12,
        0b111110 => 18,
        0b1111110 => 25,
        0b11111110 => 56,
        0b11111111 => return b.read_bits(64),
        other => return Err(ChunkError::InvalidVarbitPattern(other)),
    };

    b.read_bits(sz)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunkenc::bstream::BitReaderState;

    #[derive(Clone)]
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
    }

    fn assert_int_bare(fast_in: &BitReader<'_>) {
        let mut fast = fast_in.clone();
        let mut slow = fast_in.clone();
        let got = read_varbit_int(&mut fast);
        let want = read_varbit_int_slow(&mut slow);
        assert_eq!(
            got.as_ref().map_err(ToString::to_string),
            want.as_ref().map_err(ToString::to_string)
        );
        assert_eq!(fast.state(), slow.state());
    }

    fn assert_uint_bare(fast_in: &BitReader<'_>) {
        let mut fast = fast_in.clone();
        let mut slow = fast_in.clone();
        let got = read_varbit_uint(&mut fast);
        let want = read_varbit_uint_slow(&mut slow);
        assert_eq!(
            got.as_ref().map_err(ToString::to_string),
            want.as_ref().map_err(ToString::to_string)
        );
        assert_eq!(fast.state(), slow.state());
    }

    fn assert_int_same(fast_in: &BitReader<'_>, context: &str) {
        let mut fast = fast_in.clone();
        let mut slow = fast_in.clone();
        let got = read_varbit_int(&mut fast);
        let want = read_varbit_int_slow(&mut slow);
        assert_eq!(
            got.as_ref().map_err(ToString::to_string),
            want.as_ref().map_err(ToString::to_string),
            "{context} value"
        );
        assert_eq!(fast.state(), slow.state(), "{context} state");
    }

    fn assert_uint_same(fast_in: &BitReader<'_>, context: &str) {
        let mut fast = fast_in.clone();
        let mut slow = fast_in.clone();
        let got = read_varbit_uint(&mut fast);
        let want = read_varbit_uint_slow(&mut slow);
        assert_eq!(
            got.as_ref().map_err(ToString::to_string),
            want.as_ref().map_err(ToString::to_string),
            "{context} value"
        );
        assert_eq!(fast.state(), slow.state(), "{context} state");
    }

    fn put_random_bits(bs: &mut BitStream, rng: &mut Rng, mut nbits: usize) {
        while nbits > 0 {
            let n = ((rng.next() as usize % 24) + 1).min(nbits).min(64);
            bs.write_bits(rng.next(), n);
            nbits -= n;
        }
    }

    fn drain_bits(br: &mut BitReader<'_>, rng: &mut Rng, mut nbits: usize) {
        while nbits > 0 {
            let n = ((rng.next() as usize % 65).min(nbits)) as u8;
            let take = if n == 0 { 1 } else { n };
            br.read_bits(take).unwrap();
            nbits -= take as usize;
        }
    }

    #[test]
    fn varbit_roundtrip_boundaries() {
        let signed_cases = [
            0,
            1,
            -1,
            4,
            -3,
            -4,
            32,
            -31,
            -32,
            256,
            -255,
            2048,
            -2047,
            131072,
            -131071,
            16777216,
            -16777215,
            36028797018963968,
            -36028797018963967,
            i64::MAX,
            i64::MIN,
        ];
        let mut rng = Rng(0x51f1_5eed_d15c_a11d);
        for align in 0..64usize {
            for &v in &signed_cases {
                let mut bs = BitStream::new();
                put_random_bits(&mut bs, &mut rng, align);
                put_varbit_int(&mut bs, v);
                let mut br = BitReader::new(bs.bytes());
                if align > 0 {
                    br.read_bits(align as u8).unwrap();
                }
                assert_eq!(read_varbit_int(&mut br).unwrap(), v, "align={align} v={v}");
            }
        }

        let unsigned_cases = [
            0,
            7,
            8,
            63,
            511,
            4095,
            262143,
            33554431,
            72057594037927935,
            u64::MAX,
        ];
        for align in 0..64usize {
            for &v in &unsigned_cases {
                let mut bs = BitStream::new();
                put_random_bits(&mut bs, &mut rng, align);
                put_varbit_uint(&mut bs, v);
                let mut br = BitReader::new(bs.bytes());
                if align > 0 {
                    br.read_bits(align as u8).unwrap();
                }
                assert_eq!(read_varbit_uint(&mut br).unwrap(), v, "align={align} v={v}");
            }
        }
    }

    #[test]
    fn varbit_fast_bucket_edges_every_alignment() {
        let mut rng = Rng(0x1234_5678_9abc_def0);
        for sz in [3u8, 6, 9, 12, 18, 25, 56] {
            let half = 1i128 << (sz - 1);
            let signed = [0i128, 1, -1, half, half + 1, -(half - 1), -half];
            for &value in &signed {
                let value = value as i64;
                for pad in 0..=127usize {
                    let mut bs = BitStream::new();
                    put_random_bits(&mut bs, &mut rng, pad);
                    put_varbit_int(&mut bs, value);
                    let tail = (rng.next() % 81) as usize;
                    put_random_bits(&mut bs, &mut rng, tail);
                    let mut br = BitReader::new(bs.bytes());
                    drain_bits(&mut br, &mut rng, pad);
                    assert_int_same(&br, &format!("sz={sz} pad={pad} value={value}"));
                }
            }

            let unsigned = [0u128, 1, (1u128 << sz) - 1, 1u128 << sz];
            for &value in &unsigned {
                let value = value as u64;
                for pad in 0..=127usize {
                    let mut bs = BitStream::new();
                    put_random_bits(&mut bs, &mut rng, pad);
                    put_varbit_uint(&mut bs, value);
                    let tail = (rng.next() % 81) as usize;
                    put_random_bits(&mut bs, &mut rng, tail);
                    let mut br = BitReader::new(bs.bytes());
                    drain_bits(&mut br, &mut rng, pad);
                    assert_uint_same(&br, &format!("sz={sz} pad={pad} value={value}"));
                }
            }
        }

        for &value in &[i64::MIN, i64::MAX, -1] {
            for pad in 0..=127usize {
                let mut bs = BitStream::new();
                put_random_bits(&mut bs, &mut rng, pad);
                put_varbit_int(&mut bs, value);
                let tail = (rng.next() % 81) as usize;
                put_random_bits(&mut bs, &mut rng, tail);
                let mut br = BitReader::new(bs.bytes());
                drain_bits(&mut br, &mut rng, pad);
                assert_int_same(&br, &format!("extreme pad={pad} value={value}"));
            }
        }
        for pad in 0..=127usize {
            let mut bs = BitStream::new();
            put_random_bits(&mut bs, &mut rng, pad);
            put_varbit_uint(&mut bs, u64::MAX);
            let tail = (rng.next() % 81) as usize;
            put_random_bits(&mut bs, &mut rng, tail);
            let mut br = BitReader::new(bs.bytes());
            drain_bits(&mut br, &mut rng, pad);
            assert_uint_same(&br, &format!("u64::MAX pad={pad}"));
        }
    }

    fn window_stream(pattern: u16, align: usize, len: usize, fill: &[u8; 17]) -> Vec<u8> {
        let mut bytes = *fill;
        for bit in 0..16usize {
            let set = (pattern >> (15 - bit)) & 1 != 0;
            let pos = align + bit;
            if pos / 8 >= len {
                break;
            }
            let mask = 1u8 << (7 - pos % 8);
            if set {
                bytes[pos / 8] |= mask;
            } else {
                bytes[pos / 8] &= !mask;
            }
        }
        bytes[..len].to_vec()
    }

    #[test]
    fn varbit_fast_exhaustive_16bit_windows() {
        let mut rng = Rng(0xd1b5_4a32_d192_ed03);
        let mut fill = [0u8; 17];
        // Debug builds stride the pattern space; every alignment (hence every
        // entry `valid` in 0..=64) is still exercised.
        let pattern_step = if cfg!(debug_assertions) { 64 } else { 1 };
        for pattern in (0..=u16::MAX).step_by(pattern_step) {
            for align in 0..64usize {
                for byte in &mut fill {
                    *byte = rng.next() as u8;
                }
                for len in 0..=17usize {
                    let stream = window_stream(pattern, align, len, &fill);
                    let mut br = BitReader::new(&stream);
                    let mut left = align;
                    let mut ok = true;
                    while left > 0 {
                        let n = left.min(64);
                        if br.read_bits(n as u8).is_err() {
                            ok = false;
                            break;
                        }
                        left -= n;
                    }
                    if !ok {
                        continue;
                    }
                    assert_int_bare(&br);
                    assert_uint_bare(&br);
                }
            }
        }
    }

    #[test]
    fn varbit_fast_truncation_every_bit() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let mut bs = BitStream::new();
        let mut values = Vec::with_capacity(2000);
        for i in 0..2000usize {
            let value = match i % 23 {
                0 => 0,
                1 => 1,
                2 => -1,
                3 => 4,
                4 => -4,
                5 => 32,
                6 => -32,
                7 => 1i64 << 25,
                8 => -(1i64 << 25),
                9 => 1i64 << 55,
                10 => -(1i64 << 55),
                11 => i64::MAX,
                12 => i64::MIN,
                _ => rng.next() as i64,
            };
            values.push(value);
            put_varbit_int(&mut bs, value);
        }
        let full = bs.bytes().to_vec();

        for len in 0..=full.len() {
            let stream = &full[..len];
            let mut fast = BitReader::new(stream);
            let mut slow = BitReader::new(stream);
            for step in 0..=values.len() {
                let got = read_varbit_int(&mut fast);
                let want = read_varbit_int_slow(&mut slow);
                assert_eq!(
                    got.as_ref().map_err(ToString::to_string),
                    want.as_ref().map_err(ToString::to_string),
                    "len={len} step={step}"
                );
                assert_eq!(fast.state(), slow.state(), "len={len} step={step}");
                if got.is_err() {
                    // Non-sticky callers must see identical behavior after an error.
                    let got_after = read_varbit_int(&mut fast);
                    let want_after = read_varbit_int_slow(&mut slow);
                    assert_eq!(
                        got_after.as_ref().map_err(ToString::to_string),
                        want_after.as_ref().map_err(ToString::to_string),
                        "len={len} step={step} after error"
                    );
                    assert_eq!(
                        fast.state(),
                        slow.state(),
                        "len={len} step={step} after error"
                    );
                    break;
                }
                if step == values.len() {
                    assert!(got.is_ok());
                }
            }
        }
    }

    #[test]
    fn varbit_fast_interleaved_with_read_bits_and_resume() {
        let mut rng = Rng(0x0ddc_0ffe_e11e_1234);
        for program in 0..10_000usize {
            let len = (rng.next() as usize) % 65;
            let stream: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
            let mut fast = BitReader::new(&stream);
            let mut slow = BitReader::new(&stream);
            let mut saved: Option<BitReaderState> = None;
            for step in 0..64usize {
                match rng.next() % 10 {
                    0 => {
                        let got = fast.read_bit();
                        let want = slow.read_bit();
                        assert_eq!(
                            got.as_ref().map_err(ToString::to_string),
                            want.as_ref().map_err(ToString::to_string),
                            "program={program} step={step} read_bit"
                        );
                    }
                    1..=4 => {
                        let n = (rng.next() % 65) as u8;
                        let got = fast.read_bits(n);
                        let want = slow.read_bits(n);
                        assert_eq!(
                            got.as_ref().map_err(ToString::to_string),
                            want.as_ref().map_err(ToString::to_string),
                            "program={program} step={step} read_bits({n})"
                        );
                    }
                    5..=7 => {
                        let got = read_varbit_int(&mut fast);
                        let want = read_varbit_int_slow(&mut slow);
                        assert_eq!(
                            got.as_ref().map_err(ToString::to_string),
                            want.as_ref().map_err(ToString::to_string),
                            "program={program} step={step} int"
                        );
                    }
                    8 => {
                        let got = read_varbit_uint(&mut fast);
                        let want = read_varbit_uint_slow(&mut slow);
                        assert_eq!(
                            got.as_ref().map_err(ToString::to_string),
                            want.as_ref().map_err(ToString::to_string),
                            "program={program} step={step} uint"
                        );
                    }
                    _ => match saved.take() {
                        Some(st) => {
                            fast = BitReader::resume(&stream, st);
                            slow = BitReader::resume(&stream, st);
                        }
                        None => {
                            let st = fast.state();
                            assert_eq!(st, slow.state(), "program={program} step={step} save");
                            saved = Some(st);
                        }
                    },
                }
                assert_eq!(
                    fast.state(),
                    slow.state(),
                    "program={program} step={step} state"
                );
            }
        }
    }

    #[test]
    fn varbit_fast_disabled_in_short_tail_mode() {
        let mut rng = Rng(0x5a17_c0de_f00d_beef);
        for len in 0..40usize {
            let stream: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
            let mut fast = BitReader::new(&stream).with_short_tail_reads();
            let mut slow = fast.clone();
            assert!(fast.read_varbit_ones_bits_fast().is_none());
            for _ in 0..16 {
                let got = read_varbit_int(&mut fast);
                let want = read_varbit_int_slow(&mut slow);
                assert_eq!(
                    got.as_ref().map_err(ToString::to_string),
                    want.as_ref().map_err(ToString::to_string)
                );
                assert_eq!(format!("{fast:?}"), format!("{slow:?}"));
            }
            let mut fast = BitReader::new(&stream).with_short_tail_reads();
            let mut slow = fast.clone();
            assert!(fast.read_varbit_ones_bits_fast().is_none());
            for _ in 0..16 {
                let got = read_varbit_uint(&mut fast);
                let want = read_varbit_uint_slow(&mut slow);
                assert_eq!(
                    got.as_ref().map_err(ToString::to_string),
                    want.as_ref().map_err(ToString::to_string)
                );
                assert_eq!(format!("{fast:?}"), format!("{slow:?}"));
            }
        }
    }

    #[test]
    fn varbit_fast_boundary_matches_serial_at_every_bit_offset_and_tail() {
        let mut rng = Rng(0x0ddc_0ffe_e11e_1234);
        let buckets = [
            0u64,
            1,
            2,
            3,
            7,
            8,
            31,
            32,
            63,
            64,
            511,
            512,
            4095,
            4096,
            262_143,
            262_144,
            33_554_431,
            33_554_432,
            72_057_594_037_927_935,
            72_057_594_037_927_936,
            u64::MAX,
        ];
        for &value in &buckets {
            for pad in 0..73usize {
                for tail in 0..=17usize {
                    let mut bs = BitStream::new();
                    put_random_bits(&mut bs, &mut rng, pad);
                    put_varbit_uint(&mut bs, value);
                    put_random_bits(&mut bs, &mut rng, tail);
                    let mut br = BitReader::new(bs.bytes());
                    drain_bits(&mut br, &mut rng, pad);
                    let mut slow = br.clone();
                    let got = read_varbit_uint(&mut br);
                    let want = read_varbit_uint_slow(&mut slow);
                    assert_eq!(
                        got.as_ref().map_err(ToString::to_string),
                        want.as_ref().map_err(ToString::to_string),
                        "value={value} pad={pad} tail={tail}"
                    );
                    assert_eq!(
                        br.state(),
                        slow.state(),
                        "value={value} pad={pad} tail={tail}"
                    );
                }
            }
        }
    }

    #[test]
    fn decode_varbit_int_deltas_strict_matches_slow_across_offsets_tails_and_truncations() {
        let mut rng = Rng(0xa5a5_5a5a_f00d_1337);
        let sample_vals = [
            0i64,
            0,
            0,
            1,
            -1,
            4,
            -3,
            32,
            -31,
            256,
            -255,
            2048,
            -2047,
            131_072,
            -131_071,
            16_777_216,
            -16_777_215,
            (1i64 << 55),
            -(1i64 << 55),
            i64::MAX,
            i64::MIN,
        ];
        let pads: Vec<usize> = if cfg!(miri) {
            vec![0, 1, 7, 8, 57, 63, 64]
        } else {
            (0..=64).collect()
        };
        let tails: Vec<usize> = if cfg!(miri) {
            vec![0, 1, 7, 8, 9, 16]
        } else {
            (0..=16).collect()
        };

        for &pad in &pads {
            for &tail_bytes in &tails {
                let mut bs = BitStream::new();
                put_random_bits(&mut bs, &mut rng, pad);
                for &v in &sample_vals {
                    put_varbit_int(&mut bs, v);
                }
                for _ in 0..tail_bytes {
                    bs.write_byte(rng.next() as u8);
                }
                let bytes = bs.into_bytes();

                let mut fast = BitReader::new(&bytes);
                let mut slow = BitReader::new(&bytes);
                if pad > 0 {
                    fast.read_bits(pad as u8).unwrap();
                    slow.read_bits(pad as u8).unwrap();
                }

                let mut f_buckets: Vec<i64> =
                    (0..sample_vals.len()).map(|i| i as i64 * 11).collect();
                let mut f_deltas: Vec<i64> = (0..sample_vals.len()).map(|i| i as i64 - 5).collect();
                let mut s_buckets = f_buckets.clone();
                let mut s_deltas = f_deltas.clone();

                fast.decode_varbit_int_deltas_strict(&mut f_buckets, &mut f_deltas)
                    .unwrap();
                for i in 0..sample_vals.len() {
                    let dod = read_varbit_int_slow(&mut slow).unwrap();
                    s_deltas[i] = s_deltas[i].wrapping_add(dod);
                    s_buckets[i] = s_buckets[i].wrapping_add(s_deltas[i]);
                }
                assert_eq!(f_buckets, s_buckets, "pad={pad} tail={tail_bytes}");
                assert_eq!(f_deltas, s_deltas, "pad={pad} tail={tail_bytes}");
                assert_eq!(fast.state(), slow.state(), "pad={pad} tail={tail_bytes}");

                let mut strict = BitReader::new(&bytes);
                let mut slow2 = BitReader::new(&bytes);
                if pad > 0 {
                    strict.read_bits(pad as u8).unwrap();
                    slow2.read_bits(pad as u8).unwrap();
                }
                for _ in 0..sample_vals.len() {
                    assert_eq!(
                        read_varbit_int_strict(&mut strict).unwrap(),
                        read_varbit_int_slow(&mut slow2).unwrap()
                    );
                    assert_eq!(strict.state(), slow2.state());
                }
            }
        }

        let mut bs = BitStream::new();
        for &v in &sample_vals {
            put_varbit_int(&mut bs, v);
        }
        let full = bs.into_bytes();
        let step = if cfg!(miri) { 5 } else { 1 };
        for len in (0..=full.len()).step_by(step) {
            let mut fast = BitReader::new(&full[..len]);
            let mut slow = BitReader::new(&full[..len]);
            let mut fb = vec![0i64; sample_vals.len()];
            let mut fd = vec![0i64; sample_vals.len()];
            let mut sb = vec![0i64; sample_vals.len()];
            let mut sd = vec![0i64; sample_vals.len()];
            let f_res = fast.decode_varbit_int_deltas_strict(&mut fb, &mut fd);
            let mut s_res = Ok(());
            for i in 0..sample_vals.len() {
                match read_varbit_int_slow(&mut slow) {
                    Ok(dod) => {
                        sd[i] = sd[i].wrapping_add(dod);
                        sb[i] = sb[i].wrapping_add(sd[i]);
                    }
                    Err(e) => {
                        s_res = Err(e);
                        break;
                    }
                }
            }
            assert_eq!(
                f_res.as_ref().map_err(ToString::to_string),
                s_res.as_ref().map_err(ToString::to_string),
                "trunc len={len}"
            );
            assert_eq!(fast.state(), slow.state(), "trunc len={len}");
        }
    }
}

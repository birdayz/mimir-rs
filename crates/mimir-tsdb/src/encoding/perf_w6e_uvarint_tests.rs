//! Perf Wave 6E tests for the 1-/2-byte inline fast path of `Decbuf::uvarint64` and
//! `decode_uvarint`.
//!
//! Ported from github.com/prometheus/prometheus/tsdb/encoding/encoding.go (`Decbuf.Uvarint64`)
//! and Go `encoding/binary/varint.go` (`Uvarint`, varint_test.go overflow cases).
//!
//! The reference helper follows `binary.Uvarint`'s positive/negative return convention.
//! Rust intentionally keeps its existing `InvalidVarint` vs `InvalidSize` split; upstream
//! `Decbuf.Uvarint64` uses `dennwc/varint` and maps overflow to `ErrInvalidSize` as well.

use super::*;

/// Reference `binary.Uvarint`: `(value, n)` with `n == 0` for a short buffer and `n < 0`
/// on overflow.
fn reference_uvarint(buf: &[u8]) -> (u64, i64) {
    let mut x = 0u64;
    let mut s = 0u32;
    for (i, &b) in buf.iter().enumerate() {
        if i == 10 {
            return (0, -(i as i64 + 1));
        }
        if b < 0x80 {
            if i == 9 && b > 1 {
                return (0, -(i as i64 + 1));
            }
            return (x | (u64::from(b) << s), i as i64 + 1);
        }
        x |= u64::from(b & 0x7f) << s;
        s += 7;
    }
    (0, 0)
}

fn check(buf: &[u8]) {
    let (want, n) = reference_uvarint(buf);
    let mut d = Decbuf::new(buf);
    let got = d.uvarint64();
    let decoded = decode_uvarint(buf);
    match n {
        0 => {
            assert_eq!(got, Err(EncodingError::InvalidSize), "{buf:02x?}");
            assert_eq!(d.remaining(), buf, "{buf:02x?}");
            assert_eq!(decoded, None);
        }
        n if n < 0 => {
            assert_eq!(got, Err(EncodingError::InvalidVarint), "{buf:02x?}");
            assert_eq!(d.remaining(), buf, "{buf:02x?}");
            assert_eq!(decoded, None);
        }
        n => {
            assert_eq!(got, Ok(want), "{buf:02x?}");
            assert_eq!(d.remaining(), &buf[n as usize..], "{buf:02x?}");
            assert_eq!(decoded, Some((want, n as usize)));
        }
    }
}

fn encode(v: u64) -> Vec<u8> {
    let mut out = [0u8; 10];
    let n = put_uvarint(&mut out, v);
    out[..n].to_vec()
}

#[test]
fn boundary_values_round_trip_with_exact_lengths() {
    let cases: &[(u64, usize)] = &[
        (0, 1),
        (1, 1),
        (127, 1),
        (128, 2),
        (300, 2),
        (16_383, 2),
        (16_384, 3),
        (2_097_151, 3),
        (2_097_152, 4),
        (u64::from(u32::MAX), 5),
        (1 << 63, 10),
        (u64::MAX, 10),
    ];
    for &(v, len) in cases {
        let mut buf = encode(v);
        assert_eq!(buf.len(), len, "{v}");
        check(&buf);
        buf.extend_from_slice(&[0xAB, 0x01]);
        check(&buf);
        let mut d = Decbuf::new(&buf);
        assert_eq!(d.uvarint64(), Ok(v));
        assert_eq!(d.remaining(), &[0xAB, 0x01]);
        assert_eq!(decode_uvarint(&buf), Some((v, len)));
    }
}

#[test]
fn non_minimal_encodings_are_accepted_like_go() {
    check(&[0x80, 0x00]);
    check(&[0xff, 0x00]);
    check(&[0x80, 0x80, 0x00]);
    check(&[0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00]);
    let mut d = Decbuf::new(&[0x80, 0x00]);
    assert_eq!(d.uvarint64(), Ok(0));
}

#[test]
fn overflow_and_truncation_errors_match_go() {
    let mut tenth_two = vec![0xffu8; 9];
    tenth_two.push(0x02);
    check(&tenth_two);
    assert_eq!(
        Decbuf::new(&tenth_two).uvarint64(),
        Err(EncodingError::InvalidVarint)
    );
    let mut tenth_one = vec![0xffu8; 9];
    tenth_one.push(0x01);
    assert_eq!(Decbuf::new(&tenth_one).uvarint64(), Ok(u64::MAX));

    let mut eleven = vec![0x80u8; 10];
    eleven.push(0x00);
    check(&eleven);
    assert_eq!(
        Decbuf::new(&eleven).uvarint64(),
        Err(EncodingError::InvalidVarint)
    );
    assert_eq!(decode_uvarint(&eleven), None);

    let ten_continuations = vec![0x80u8; 10];
    check(&ten_continuations);
    assert_eq!(
        Decbuf::new(&ten_continuations).uvarint64(),
        Err(EncodingError::InvalidSize)
    );

    for truncated in [
        &[][..],
        &[0x80],
        &[0xff],
        &[0x80, 0x80],
        &[0xff, 0xff, 0xff],
    ] {
        check(truncated);
        assert_eq!(
            Decbuf::new(truncated).uvarint64(),
            Err(EncodingError::InvalidSize)
        );
        assert_eq!(decode_uvarint(truncated), None);
    }
}

#[test]
fn exhaustive_one_and_two_byte_inputs_match_go() {
    check(&[]);
    for b0 in 0..=255u8 {
        check(&[b0]);
        for b1 in 0..=255u8 {
            check(&[b0, b1]);
            check(&[b0, b1, 0x7f]);
        }
    }
}

#[test]
fn three_byte_and_wrapped_decoders_match_go() {
    for v in (0..(1u64 << 21)).step_by(97) {
        check(&encode(v));
    }
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    for _ in 0..20_000 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let len = (state % 12) as usize;
        let bytes: Vec<u8> = (0..len)
            .map(|i| (state >> (i * 5)) as u8 | if i + 1 < len { 0x80 } else { 0 })
            .collect();
        check(&bytes);
        let v = state >> (state % 64);
        let buf = encode(v);
        let mut d = Decbuf::new(&buf);
        assert_eq!(d.uvarint64(), Ok(v));
        assert!(d.is_empty());
        let mut d = Decbuf::new(&buf);
        assert_eq!(d.uvarint32(), Ok(v as u32));
        let mut d = Decbuf::new(&buf);
        assert_eq!(d.uvarint(), Ok(v as usize));
    }
}

#[test]
fn signed_and_length_prefixed_readers_use_the_fast_path() {
    for v in [
        0i64,
        -1,
        1,
        -64,
        63,
        -65,
        64,
        -8192,
        8191,
        i64::MIN,
        i64::MAX,
    ] {
        let mut e = Encbuf::new();
        e.put_varint64(v);
        let mut d = Decbuf::new(e.as_slice());
        assert_eq!(d.varint64(), Ok(v));
        assert!(d.is_empty());
    }
    let mut e = Encbuf::new();
    e.put_uvarint_str(&"x".repeat(200));
    e.put_uvarint_str("job");
    let mut d = Decbuf::new(e.as_slice());
    assert_eq!(d.uvarint_str(), Ok("x".repeat(200).as_str()));
    assert_eq!(d.uvarint_str(), Ok("job"));
    assert_eq!(
        Decbuf::new(&[0x05, b'a']).uvarint_bytes(),
        Err(EncodingError::InvalidSize)
    );
}

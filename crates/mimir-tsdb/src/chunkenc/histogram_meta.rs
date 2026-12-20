//! Shared layout serialization and span/bucket expansion helpers for histogram chunks.
//!
//! Ported from github.com/prometheus/prometheus/tsdb/chunkenc/histogram_meta.go.

use super::bstream::{BitReader, BitStream};
use super::histogram_model::{
    is_custom_buckets_schema, CounterResetHeader, CounterResetHint, HistogramSpan,
};
use super::varbit::{put_varbit_int, put_varbit_uint, read_varbit_int, read_varbit_uint};
use super::ChunkError;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct Insert {
    pub pos: usize,
    pub num: usize,
    pub bucket_idx: i64,
}

#[inline]
#[doc(hidden)]
pub fn count_spans(spans: &[HistogramSpan]) -> usize {
    spans.iter().map(|s| s.length as usize).sum()
}

#[inline]
pub(crate) fn checked_count_spans(spans: &[HistogramSpan]) -> Option<usize> {
    spans
        .iter()
        .try_fold(0usize, |acc, s| acc.checked_add(s.length as usize))
}

#[doc(hidden)]
pub fn write_histogram_chunk_layout(
    b: &mut BitStream,
    schema: i32,
    zero_threshold: f64,
    positive_spans: &[HistogramSpan],
    negative_spans: &[HistogramSpan],
    custom_values: &[f64],
) {
    put_zero_threshold(b, zero_threshold);
    put_varbit_int(b, i64::from(schema));
    put_histogram_chunk_layout_spans(b, positive_spans);
    put_histogram_chunk_layout_spans(b, negative_spans);
    if is_custom_buckets_schema(schema) {
        put_histogram_chunk_layout_custom_bounds(b, custom_values);
    }
}

#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct HistogramChunkLayout {
    pub schema: i32,
    pub zero_threshold: f64,
    pub positive_spans: Vec<HistogramSpan>,
    pub negative_spans: Vec<HistogramSpan>,
    pub custom_values: Vec<f64>,
}

#[doc(hidden)]
pub fn read_histogram_chunk_layout_into(
    b: &mut BitReader<'_>,
    positive_spans: &mut Vec<HistogramSpan>,
    negative_spans: &mut Vec<HistogramSpan>,
    custom_values: &mut Vec<f64>,
) -> Result<(i32, f64), ChunkError> {
    let zero_threshold = read_zero_threshold(b)?;
    let schema = read_varbit_int(b)? as i32;
    read_histogram_chunk_layout_spans_into(b, positive_spans)?;
    read_histogram_chunk_layout_spans_into(b, negative_spans)?;
    if is_custom_buckets_schema(schema) {
        read_histogram_chunk_layout_custom_bounds_into(b, custom_values)?;
    } else {
        custom_values.clear();
    }
    Ok((schema, zero_threshold))
}

#[doc(hidden)]
pub fn read_histogram_chunk_layout(
    b: &mut BitReader<'_>,
) -> Result<HistogramChunkLayout, ChunkError> {
    let mut positive_spans = Vec::new();
    let mut negative_spans = Vec::new();
    let mut custom_values = Vec::new();
    let (schema, zero_threshold) = read_histogram_chunk_layout_into(
        b,
        &mut positive_spans,
        &mut negative_spans,
        &mut custom_values,
    )?;
    Ok(HistogramChunkLayout {
        schema,
        zero_threshold,
        positive_spans,
        negative_spans,
        custom_values,
    })
}

fn put_histogram_chunk_layout_spans(b: &mut BitStream, spans: &[HistogramSpan]) {
    put_varbit_uint(b, spans.len() as u64);
    for s in spans {
        put_varbit_uint(b, u64::from(s.length));
        put_varbit_int(b, i64::from(s.offset));
    }
}

fn read_histogram_chunk_layout_spans_into(
    b: &mut BitReader<'_>,
    spans: &mut Vec<HistogramSpan>,
) -> Result<(), ChunkError> {
    spans.clear();
    let num_u64 = read_varbit_uint(b)?;
    if num_u64 > (b.remaining_bits() / 2) as u64 {
        return Err(ChunkError::UnexpectedEof);
    }
    let num = usize::try_from(num_u64).map_err(|_| ChunkError::InvalidChunk)?;
    spans.reserve(num.min(4096));
    for _ in 0..num {
        let length = read_varbit_uint(b)? as u32;
        let offset = read_varbit_int(b)? as i32;
        spans.push(HistogramSpan { offset, length });
    }
    Ok(())
}

fn put_histogram_chunk_layout_custom_bounds(b: &mut BitStream, custom_values: &[f64]) {
    put_varbit_uint(b, custom_values.len() as u64);
    for &bound in custom_values {
        put_custom_bound(b, bound);
    }
}

fn read_histogram_chunk_layout_custom_bounds_into(
    b: &mut BitReader<'_>,
    custom_values: &mut Vec<f64>,
) -> Result<(), ChunkError> {
    custom_values.clear();
    let num_u64 = read_varbit_uint(b)?;
    if num_u64 > (b.remaining_bits() / 2) as u64 {
        return Err(ChunkError::UnexpectedEof);
    }
    let num = usize::try_from(num_u64).map_err(|_| ChunkError::InvalidChunk)?;
    custom_values.reserve(num.min(4096));
    for _ in 0..num {
        custom_values.push(read_custom_bound(b)?);
    }
    Ok(())
}

/// Encodes `zero_threshold` matching Go `putZeroThreshold` (`math.Frexp` exact power-of-2 check).
pub(crate) fn put_zero_threshold(b: &mut BitStream, threshold: f64) {
    if threshold == 0.0 {
        b.write_byte(0);
        return;
    }
    let bits = threshold.to_bits();
    let sign = bits >> 63;
    let biased_exp = ((bits >> 52) & 0x7ff) as i32;
    let mantissa = bits & ((1u64 << 52) - 1);
    // In IEEE-754, positive normal power-of-2 has sign=0, mantissa=0, 1 <= biased_exp <= 2046,
    // and Go math.Frexp gives frac == 0.5, exp == biased_exp - 1022.
    // Range -242 <= exp <= 11 corresponds to 780 <= biased_exp <= 1033.
    if sign != 0 || mantissa != 0 || !(780..=1033).contains(&biased_exp) {
        b.write_byte(255);
        b.write_bits(bits, 64);
        return;
    }
    let exp = biased_exp - 1022;
    b.write_byte((exp + 243) as u8);
}

pub(crate) fn read_zero_threshold(br: &mut BitReader<'_>) -> Result<f64, ChunkError> {
    let b = br.read_byte()?;
    match b {
        0 => Ok(0.0),
        255 => {
            let v = br.read_bits(64)?;
            Ok(f64::from_bits(v))
        }
        other => {
            // math.Ldexp(0.5, int(b) - 243) => biased_exp = (b - 243) + 1022 = b + 779
            let biased_exp = u64::from(other) + 779;
            Ok(f64::from_bits(biased_exp << 52))
        }
    }
}

#[inline]
fn is_whole_when_multiplied(input: f64) -> bool {
    let i = (input * 1000.0).round() as u64;
    let out = (i as f64) / 1000.0;
    input == out
}

pub(crate) fn put_custom_bound(b: &mut BitStream, f: f64) {
    let tf = f * 1000.0;
    if !(0.0..=33_554_430.0).contains(&tf) || !is_whole_when_multiplied(f) {
        b.write_bit(false);
        b.write_bits(f.to_bits(), 64);
        return;
    }
    put_varbit_uint(b, (tf.round() as u64) + 1);
}

pub(crate) fn read_custom_bound(br: &mut BitReader<'_>) -> Result<f64, ChunkError> {
    let v = read_varbit_uint(br)?;
    if v == 0 {
        let bits = br.read_bits(64)?;
        Ok(f64::from_bits(bits))
    } else {
        Ok(((v - 1) as f64) / 1000.0)
    }
}

#[doc(hidden)]
pub struct BucketIterator<'a> {
    spans: &'a [HistogramSpan],
    span: usize,
    bucket: isize,
    idx: i64,
}

impl<'a> BucketIterator<'a> {
    pub fn new(spans: &'a [HistogramSpan]) -> Self {
        let mut idx = -1i64;
        if let Some(first) = spans.first() {
            idx = idx.wrapping_add(i64::from(first.offset));
        }
        Self {
            spans,
            span: 0,
            bucket: -1,
            idx,
        }
    }

    pub fn next_idx(&mut self) -> Option<i64> {
        if self.span >= self.spans.len() {
            return None;
        }
        if self.bucket < (self.spans[self.span].length as isize) - 1 {
            self.bucket += 1;
            self.idx = self.idx.wrapping_add(1);
            return Some(self.idx);
        }
        while self.span + 1 < self.spans.len() {
            self.span += 1;
            self.idx = self
                .idx
                .wrapping_add(i64::from(self.spans[self.span].offset.wrapping_add(1)));
            self.bucket = 0;
            if self.spans[self.span].length == 0 {
                self.idx = self.idx.wrapping_sub(1);
                continue;
            }
            return Some(self.idx);
        }
        None
    }
}

#[doc(hidden)]
pub fn expand_spans_both_ways(
    a: &[HistogramSpan],
    b: &[HistogramSpan],
) -> (Vec<Insert>, Vec<Insert>, Vec<HistogramSpan>) {
    let mut ai = BucketIterator::new(a);
    let mut bi = BucketIterator::new(b);

    let mut f_inserts = Vec::new();
    let mut b_inserts = Vec::new();
    let mut merged_spans: Vec<HistogramSpan> = Vec::new();
    let mut last_bucket = 0i64;

    let mut add_bucket = |bucket: i64| {
        let mut offset = bucket.wrapping_sub(last_bucket).wrapping_sub(1);
        if offset == 0 && !merged_spans.is_empty() {
            let last = merged_spans.last_mut().unwrap();
            last.length = last.length.wrapping_add(1);
        } else {
            if merged_spans.is_empty() {
                offset = offset.wrapping_add(1);
            }
            merged_spans.push(HistogramSpan {
                offset: offset as i32,
                length: 1,
            });
        }
        last_bucket = bucket;
    };

    let mut f_inter = Insert::default();
    let mut b_inter = Insert::default();

    let mut av = ai.next_idx();
    let mut bv = bi.next_idx();

    loop {
        match (av, bv) {
            (Some(a_val), Some(b_val)) => {
                if a_val == b_val {
                    if f_inter.num > 0 {
                        f_inserts.push(f_inter);
                        f_inter.num = 0;
                    }
                    if b_inter.num > 0 {
                        b_inserts.push(b_inter);
                        b_inter.num = 0;
                    }
                    add_bucket(a_val);
                    av = ai.next_idx();
                    bv = bi.next_idx();
                    f_inter.pos += 1;
                    b_inter.pos += 1;
                } else if a_val < b_val {
                    b_inter.num += 1;
                    if f_inter.num > 0 {
                        f_inserts.push(f_inter);
                        f_inter.num = 0;
                    }
                    add_bucket(a_val);
                    f_inter.pos += 1;
                    av = ai.next_idx();
                } else {
                    f_inter.num += 1;
                    if b_inter.num > 0 {
                        b_inserts.push(b_inter);
                        b_inter.num = 0;
                    }
                    add_bucket(b_val);
                    b_inter.pos += 1;
                    bv = bi.next_idx();
                }
            }
            (Some(a_val), None) => {
                b_inter.num += 1;
                add_bucket(a_val);
                av = ai.next_idx();
            }
            (None, Some(b_val)) => {
                f_inter.num += 1;
                add_bucket(b_val);
                bv = bi.next_idx();
            }
            (None, None) => {
                if f_inter.num > 0 {
                    f_inserts.push(f_inter);
                }
                if b_inter.num > 0 {
                    b_inserts.push(b_inter);
                }
                break;
            }
        }
    }

    (f_inserts, b_inserts, merged_spans)
}

#[doc(hidden)]
pub trait BucketNum: Copy + Default {
    fn wrapping_add(self, rhs: Self) -> Self;
    fn wrapping_neg(self) -> Self;
}

impl BucketNum for i64 {
    #[inline]
    fn wrapping_add(self, rhs: Self) -> Self {
        i64::wrapping_add(self, rhs)
    }

    #[inline]
    fn wrapping_neg(self) -> Self {
        i64::wrapping_neg(self)
    }
}

impl BucketNum for f64 {
    #[inline]
    fn wrapping_add(self, rhs: Self) -> Self {
        self + rhs
    }

    #[inline]
    fn wrapping_neg(self) -> Self {
        -self
    }
}

#[doc(hidden)]
pub fn insert_buckets<BV: BucketNum>(
    in_vals: &[BV],
    out_len: usize,
    inserts: &[Insert],
    deltas: bool,
) -> Vec<BV> {
    let mut out = vec![BV::default(); out_len];
    let mut oi = 0usize;
    let mut v = BV::default();
    let mut ii = 0usize;

    for (i, &d) in in_vals.iter().enumerate() {
        if ii >= inserts.len() || i != inserts[ii].pos {
            out[oi] = d;
            oi += 1;
            v = v.wrapping_add(d);
            continue;
        }
        let mut first_insert = true;
        while ii < inserts.len() && i == inserts[ii].pos {
            if deltas && first_insert {
                out[oi] = v.wrapping_neg();
                first_insert = false;
            } else {
                out[oi] = BV::default();
            }
            oi += 1;
            for _ in 1..inserts[ii].num {
                out[oi] = BV::default();
                oi += 1;
            }
            ii += 1;
        }
        if deltas {
            out[oi] = d.wrapping_add(v);
        } else {
            out[oi] = d;
        }
        oi += 1;
        v = v.wrapping_add(d);
    }

    while ii < inserts.len() {
        assert!(
            inserts[ii].pos >= in_vals.len(),
            "leftover inserts must be after current buckets"
        );
        if deltas {
            out[oi] = v.wrapping_neg();
        } else {
            out[oi] = BV::default();
        }
        oi += 1;
        for _ in 1..inserts[ii].num {
            out[oi] = BV::default();
            oi += 1;
        }
        ii += 1;
        v = BV::default();
    }

    out
}

#[inline]
pub(crate) fn counter_reset_hint_from_header(
    crh: CounterResetHeader,
    num_read: u16,
) -> CounterResetHint {
    if crh == CounterResetHeader::GaugeType {
        CounterResetHint::GaugeType
    } else if num_read > 1 {
        CounterResetHint::NotCounterReset
    } else {
        CounterResetHint::UnknownCounterReset
    }
}

#[doc(hidden)]
pub fn adjust_for_inserts(spans: &[HistogramSpan], inserts: &[Insert]) -> Vec<HistogramSpan> {
    if inserts.is_empty() {
        return spans.to_vec();
    }
    let mut it = BucketIterator::new(spans);
    let mut merged_spans: Vec<HistogramSpan> = Vec::new();

    let mut last_bucket = 0i64;
    let mut i = 0usize;
    let mut insert_idx = inserts[0].bucket_idx;
    let mut insert_num = inserts[0].num;

    let mut add_bucket = |b: i64| {
        let mut offset = b.wrapping_sub(last_bucket).wrapping_sub(1);
        if offset == 0 && !merged_spans.is_empty() {
            let last = merged_spans.last_mut().unwrap();
            last.length = last.length.wrapping_add(1);
        } else {
            if merged_spans.is_empty() {
                offset = offset.wrapping_add(1);
            }
            merged_spans.push(HistogramSpan {
                offset: offset as i32,
                length: 1,
            });
        }
        last_bucket = b;
    };

    let mut bucket = it.next_idx();
    while let Some(b_val) = bucket {
        if i < inserts.len() && insert_idx < b_val {
            add_bucket(insert_idx);
            insert_num -= 1;
            if insert_num == 0 {
                i += 1;
                if i < inserts.len() {
                    insert_idx = inserts[i].bucket_idx;
                    insert_num = inserts[i].num;
                }
            } else {
                insert_idx = insert_idx.wrapping_add(1);
            }
        } else {
            add_bucket(b_val);
            bucket = it.next_idx();
        }
    }
    while i < inserts.len() {
        add_bucket(insert_idx);
        insert_num -= 1;
        if insert_num == 0 {
            i += 1;
            if i < inserts.len() {
                insert_idx = inserts[i].bucket_idx;
                insert_num = inserts[i].num;
            }
        } else {
            insert_idx = insert_idx.wrapping_add(1);
        }
    }
    merged_spans
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_length_spans_decode_above_quarter_bit_budget_c2() {
        // 60 zero-length spans encode at 2 bits/span (120 bits), which would fail
        // an overly tight remaining_bits() / 4 precheck.
        let spans = vec![
            HistogramSpan {
                offset: 0,
                length: 0
            };
            60
        ];
        let mut bs = BitStream::new();
        write_histogram_chunk_layout(&mut bs, 0, 0.0, &[], &spans, &[]);
        put_varbit_int(&mut bs, 0); // t
        put_varbit_uint(&mut bs, 0); // cnt
        put_varbit_uint(&mut bs, 0); // z_cnt
        bs.write_bits(0.0f64.to_bits(), 64); // sum

        let mut br = BitReader::new(bs.bytes());
        let layout = read_histogram_chunk_layout(&mut br).unwrap();
        assert_eq!(layout.negative_spans.len(), 60);
        assert!(layout
            .negative_spans
            .iter()
            .all(|s| s.offset == 0 && s.length == 0));
    }

    #[test]
    fn wrapping_arithmetic_in_insert_buckets_and_span_helpers_c5() {
        let inserts = [Insert {
            pos: 0,
            num: 1,
            bucket_idx: -1,
        }];
        // Should wrap without panicking on i64::MIN negation or i64::MAX + i64::MIN.
        let out_min = insert_buckets(&[i64::MIN], 2, &inserts, true);
        assert_eq!(out_min, vec![0, i64::MIN]);

        let out_add = insert_buckets(
            &[i64::MAX, 10],
            3,
            &[Insert {
                pos: 1,
                num: 1,
                bucket_idx: 2,
            }],
            true,
        );
        assert_eq!(
            out_add,
            vec![
                i64::MAX,
                i64::MAX.wrapping_neg(),
                10i64.wrapping_add(i64::MAX)
            ]
        );

        let a = [HistogramSpan {
            offset: i32::MAX,
            length: 1,
        }];
        let b = [HistogramSpan {
            offset: i32::MIN + 1,
            length: 1,
        }];
        let (_pf, _pb, merged) = expand_spans_both_ways(&a, &b);
        assert_eq!(merged.len(), 2);

        let adj = adjust_for_inserts(
            &[HistogramSpan {
                offset: i32::MAX,
                length: 1,
            }],
            &[Insert {
                pos: 0,
                num: 1,
                bucket_idx: i64::MAX,
            }],
        );
        assert!(!adj.is_empty());
    }
}

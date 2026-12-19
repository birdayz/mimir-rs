//! W8A histogram pool, batch_into, and persistent BitReader coverage.
//!
//! Upstream Go references:
//! - github.com/grafana/mimir/pkg/querier/batch/{chunk,stream,merge}.go
//! - github.com/prometheus/prometheus/model/histogram/{histogram,float_histogram}.go CopyTo
//! - github.com/prometheus/prometheus/tsdb/chunkenc/{histogram,float_histogram}.go

use super::*;
use super::{Batch, StreamingFloatHistogramIterator, StreamingHistogramIterator};
use crate::chunk::histogram_pool::{
    copy_float_histogram_into, copy_histogram_into, HistogramPool, HISTOGRAM_POOL_MAX,
};
use mimir_tsdb::chunkenc::{
    CounterResetHeader, CounterResetHint, EncodedChunk, FloatHistogram, FloatHistogramChunk,
    FloatHistogramStChunk, Histogram, HistogramChunk, HistogramSpan, HistogramStChunk,
};

const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;

fn make_int_hist(i: i64) -> Histogram {
    Histogram {
        counter_reset_hint: CounterResetHint::NotCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 2 + i as u64,
        count: 8 + 3 * i as u64,
        sum: 1.25 + i as f64,
        positive_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 2,
            },
            HistogramSpan {
                offset: 3,
                length: 1,
            },
        ],
        negative_spans: vec![HistogramSpan {
            offset: -2,
            length: 2,
        }],
        positive_buckets: vec![1 + i, 2, -1],
        negative_buckets: vec![3 + i, 1],
        custom_values: Vec::new(),
    }
}

fn make_float_hist(i: i64) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: CounterResetHint::NotCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 2.5 + i as f64,
        count: 10.0 + 3.0 * i as f64,
        sum: 1.25 + i as f64,
        positive_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 2,
            },
            HistogramSpan {
                offset: 3,
                length: 1,
            },
        ],
        negative_spans: vec![HistogramSpan {
            offset: -2,
            length: 2,
        }],
        positive_buckets: vec![1.5 + i as f64, 2.25, -1.0],
        negative_buckets: vec![3.5 + i as f64, 1.25],
        custom_values: Vec::new(),
    }
}

fn batch_view(b: &Batch) -> (ValueType, Vec<i64>, Vec<HFields>, Vec<FFields>) {
    (
        b.value_type,
        b.timestamps[..b.length].to_vec(),
        b.histogram_values.iter().map(h_fields).collect(),
        b.float_histogram_values.iter().map(f_fields).collect(),
    )
}

fn int_chunk(schema: i32, stale: bool) -> std::sync::Arc<EncodedChunk> {
    let mut chunk = HistogramChunk::new();
    {
        let mut app = chunk.appender().expect("hist appender");
        for i in 0..12 {
            let h = if stale && i == 11 {
                Histogram {
                    schema,
                    sum: f64::from_bits(STALE_NAN_BITS),
                    ..Default::default()
                }
            } else {
                let mut h = make_int_hist(i);
                h.schema = schema;
                if h.uses_custom_buckets() {
                    h.zero_threshold = 0.0;
                    h.zero_count = 0;
                    h.negative_spans.clear();
                    h.negative_buckets.clear();
                    h.positive_spans = vec![HistogramSpan {
                        offset: 0,
                        length: 3,
                    }];
                    h.positive_buckets = vec![1 + i, 2, -1];
                    h.custom_values = vec![0.1, 0.5];
                }
                h
            };
            app.append_histogram(None, 0, 1_000 + i * 1_000, &h, false)
                .expect("append histogram");
        }
        app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
    }
    std::sync::Arc::new(EncodedChunk::Histogram(chunk))
}

fn float_chunk(schema: i32, stale: bool) -> std::sync::Arc<EncodedChunk> {
    let mut chunk = FloatHistogramChunk::new();
    {
        let mut app = chunk.appender().expect("float hist appender");
        for i in 0..12 {
            let h = if stale && i == 11 {
                FloatHistogram {
                    schema,
                    sum: f64::from_bits(STALE_NAN_BITS),
                    ..Default::default()
                }
            } else {
                let mut h = make_float_hist(i);
                h.schema = schema;
                if h.uses_custom_buckets() {
                    h.zero_threshold = 0.0;
                    h.zero_count = 0.0;
                    h.negative_spans.clear();
                    h.negative_buckets.clear();
                    h.positive_spans = vec![HistogramSpan {
                        offset: 0,
                        length: 3,
                    }];
                    h.positive_buckets = vec![1.5 + i as f64, 2.25, -1.0];
                    h.custom_values = vec![0.1, 0.5];
                }
                h
            };
            app.append_float_histogram(None, 0, 1_000 + i * 1_000, &h, false)
                .expect("append float histogram");
        }
        app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
    }
    std::sync::Arc::new(EncodedChunk::FloatHistogram(chunk))
}

fn int_st_chunk(stale: bool) -> std::sync::Arc<EncodedChunk> {
    let mut chunk = HistogramStChunk::new();
    {
        let mut app = chunk.appender().expect("hist st appender");
        for i in 0..12 {
            let h = if stale && i == 11 {
                Histogram {
                    sum: f64::from_bits(STALE_NAN_BITS),
                    ..Default::default()
                }
            } else {
                make_int_hist(i)
            };
            app.append_histogram(None, 500 + i * 100, 1_000 + i * 1_000, &h, false)
                .expect("append histogram st");
        }
        app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
    }
    std::sync::Arc::new(EncodedChunk::HistogramSt(chunk))
}

fn float_st_chunk(stale: bool) -> std::sync::Arc<EncodedChunk> {
    let mut chunk = FloatHistogramStChunk::new();
    {
        let mut app = chunk.appender().expect("float hist st appender");
        for i in 0..12 {
            let h = if stale && i == 11 {
                FloatHistogram {
                    sum: f64::from_bits(STALE_NAN_BITS),
                    ..Default::default()
                }
            } else {
                make_float_hist(i)
            };
            app.append_float_histogram(None, 500 + i * 100, 1_000 + i * 1_000, &h, false)
                .expect("append float histogram st");
        }
        app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
    }
    std::sync::Arc::new(EncodedChunk::FloatHistogramSt(chunk))
}

#[derive(Debug, PartialEq, Eq)]
struct HFields {
    hint: CounterResetHint,
    schema: i32,
    zero_threshold: u64,
    zero_count: u64,
    count: u64,
    sum: u64,
    ps: Vec<(i32, u32)>,
    ns: Vec<(i32, u32)>,
    pb: Vec<i64>,
    nb: Vec<i64>,
    cv: Vec<u64>,
}

fn h_fields(h: &Histogram) -> HFields {
    HFields {
        hint: h.counter_reset_hint,
        schema: h.schema,
        zero_threshold: h.zero_threshold.to_bits(),
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum.to_bits(),
        ps: h
            .positive_spans
            .iter()
            .map(|s| (s.offset, s.length))
            .collect(),
        ns: h
            .negative_spans
            .iter()
            .map(|s| (s.offset, s.length))
            .collect(),
        pb: h.positive_buckets.clone(),
        nb: h.negative_buckets.clone(),
        cv: h.custom_values.iter().map(|v| v.to_bits()).collect(),
    }
}

#[derive(Debug, PartialEq, Eq)]
struct FFields {
    hint: CounterResetHint,
    schema: i32,
    zero_threshold: u64,
    zero_count: u64,
    count: u64,
    sum: u64,
    ps: Vec<(i32, u32)>,
    ns: Vec<(i32, u32)>,
    pb: Vec<u64>,
    nb: Vec<u64>,
    cv: Vec<u64>,
}

fn f_fields(h: &FloatHistogram) -> FFields {
    FFields {
        hint: h.counter_reset_hint,
        schema: h.schema,
        zero_threshold: h.zero_threshold.to_bits(),
        zero_count: h.zero_count.to_bits(),
        count: h.count.to_bits(),
        sum: h.sum.to_bits(),
        ps: h
            .positive_spans
            .iter()
            .map(|s| (s.offset, s.length))
            .collect(),
        ns: h
            .negative_spans
            .iter()
            .map(|s| (s.offset, s.length))
            .collect(),
        pb: h.positive_buckets.iter().map(|v| v.to_bits()).collect(),
        nb: h.negative_buckets.iter().map(|v| v.to_bits()).collect(),
        cv: h.custom_values.iter().map(|v| v.to_bits()).collect(),
    }
}

#[test]
fn pool_copy_to_covers_every_field_and_bounds_capacity() {
    let src = make_int_hist(7);
    let mut dst = Histogram::default();
    copy_histogram_into(&src, &mut dst);
    assert_eq!(h_fields(&dst), h_fields(&src));

    let fsrc = make_float_hist(7);
    let mut fdst = FloatHistogram::default();
    copy_float_histogram_into(&fsrc, &mut fdst);
    assert_eq!(f_fields(&fdst), f_fields(&fsrc));

    let mut pool = HistogramPool::default();
    for i in 0..(HISTOGRAM_POOL_MAX + 10) {
        pool.put_h(Histogram {
            count: i as u64,
            ..Default::default()
        });
        pool.put_fh(FloatHistogram {
            count: i as f64,
            ..Default::default()
        });
    }
    assert_eq!(pool.h_len(), HISTOGRAM_POOL_MAX);
    assert_eq!(pool.fh_len(), HISTOGRAM_POOL_MAX);
    assert_eq!(pool.get_h().count, 47);
    assert_eq!(pool.get_fh().count, 47.0);

    let mut b = Batch::default();
    b.histogram_values.push(make_int_hist(1));
    b.float_histogram_values.push(make_float_hist(2));
    let hcap = b.histogram_values.capacity();
    let fhcap = b.float_histogram_values.capacity();
    pool.recycle_lanes(&mut b);
    assert!(b.histogram_values.is_empty());
    assert!(b.float_histogram_values.is_empty());
    assert_eq!(b.histogram_values.capacity(), hcap);
    assert_eq!(b.float_histogram_values.capacity(), fhcap);
    assert_eq!(pool.h_len(), HISTOGRAM_POOL_MAX);
    assert_eq!(pool.fh_len(), HISTOGRAM_POOL_MAX);
}

#[test]
fn batch_into_matches_batch_for_all_histogram_encodings() {
    for chunk in [int_chunk(0, false), int_st_chunk(false)] {
        for size in [0usize, 1, 2, 3, 5, 12, 13] {
            let mut want_it = new_streaming_iterator(std::sync::Arc::clone(&chunk), None);
            let mut got_it = new_streaming_iterator(std::sync::Arc::clone(&chunk), None);
            let vt = want_it.scan();
            assert_eq!(got_it.scan(), vt);
            let want = want_it.batch(size, vt);
            let mut got = Batch::default();
            let mut pool = HistogramPool::default();
            got_it.batch_into(size, vt, &mut got, &mut pool);
            assert_eq!(
                batch_view(&got),
                batch_view(&want),
                "chunk={chunk:?} size={size}"
            );
            assert_eq!(got_it.err(), want_it.err(), "chunk={chunk:?} size={size}");
        }
    }

    for chunk in [float_chunk(0, false), float_st_chunk(false)] {
        for size in [0usize, 1, 2, 3, 5, 12, 13] {
            let mut want_it = new_streaming_iterator(std::sync::Arc::clone(&chunk), None);
            let mut got_it = new_streaming_iterator(std::sync::Arc::clone(&chunk), None);
            let vt = want_it.scan();
            assert_eq!(got_it.scan(), vt);
            let want = want_it.batch(size, vt);
            let mut got = Batch::default();
            let mut pool = HistogramPool::default();
            got_it.batch_into(size, vt, &mut got, &mut pool);
            assert_eq!(
                batch_view(&got),
                batch_view(&want),
                "chunk={chunk:?} size={size}"
            );
            assert_eq!(got_it.err(), want_it.err(), "chunk={chunk:?} size={size}");
        }
    }
}

#[test]
fn at_into_matches_owned_accessors_and_clears_stale_fields() {
    let mut it = StreamingHistogramIterator::new(int_chunk(0, false));
    assert_eq!(it.scan(), ValueType::Histogram);
    let (want_t, want) = it.at_histogram();
    let mut got = Histogram::default();
    assert_eq!(it.at_histogram_into(&mut got), want_t);
    assert_eq!(h_fields(&got), h_fields(&want));
    let (want_t, want_f) = it.at_float_histogram();
    let mut got_f = FloatHistogram {
        positive_buckets: vec![9.0; 8],
        ..Default::default()
    };
    assert_eq!(it.at_float_histogram_into(&mut got_f), want_t);
    assert_eq!(f_fields(&got_f), f_fields(&want_f));
    assert!(got_f.positive_buckets.capacity() >= 8);

    let mut stale = StreamingHistogramIterator::new(int_chunk(0, true));
    for _ in 0..11 {
        assert_eq!(stale.scan(), ValueType::Histogram);
    }
    let mut stale_dst = FloatHistogram {
        schema: 7,
        count: 9.0,
        positive_spans: vec![HistogramSpan {
            offset: 1,
            length: 1,
        }],
        positive_buckets: vec![9.0],
        custom_values: vec![9.0],
        ..Default::default()
    };
    assert_eq!(stale.scan(), ValueType::Histogram);
    let t = stale.at_float_histogram_into(&mut stale_dst);
    assert_eq!(t, 12_000);
    assert_eq!(stale_dst.sum.to_bits(), STALE_NAN_BITS);
    assert_eq!(stale_dst.schema, 0);
    assert_eq!(stale_dst.count, 0.0);
    assert!(stale_dst.positive_spans.is_empty());
    assert!(stale_dst.positive_buckets.is_empty());
    assert!(stale_dst.custom_values.is_empty());
}

#[test]
fn at_into_matches_owned_for_schema_reduction_nhcb_and_stale_float_histogram() {
    for schema in [0, -53, 9, 40] {
        let mut int_it = StreamingHistogramIterator::new(int_chunk(schema, false));
        let mut float_it = StreamingFloatHistogramIterator::new(float_chunk(schema, false));
        for i in 0..12 {
            assert_eq!(int_it.scan(), ValueType::Histogram);
            assert_eq!(float_it.scan(), ValueType::FloatHistogram);
            let (want_t, want) = int_it.at_histogram();
            let mut dst = Histogram::default();
            assert_eq!(int_it.at_histogram_into(&mut dst), want_t);
            assert_eq!(h_fields(&dst), h_fields(&want), "schema={schema} i={i}");
            let (want_t, want) = int_it.at_float_histogram();
            let mut fdst = FloatHistogram::default();
            assert_eq!(int_it.at_float_histogram_into(&mut fdst), want_t);
            assert_eq!(f_fields(&fdst), f_fields(&want), "schema={schema} i={i}");
            let (want_t, want) = float_it.at_float_histogram();
            let mut fdst = FloatHistogram::default();
            assert_eq!(float_it.at_float_histogram_into(&mut fdst), want_t);
            assert_eq!(f_fields(&fdst), f_fields(&want), "schema={schema} i={i}");
        }
    }

    let mut stale = StreamingFloatHistogramIterator::new(float_chunk(0, true));
    for _ in 0..12 {
        assert_eq!(stale.scan(), ValueType::FloatHistogram);
    }
    let mut dst = FloatHistogram {
        schema: 9,
        zero_count: 7.0,
        count: 99.0,
        positive_spans: vec![HistogramSpan {
            offset: 1,
            length: 1,
        }],
        positive_buckets: vec![9.0],
        custom_values: vec![1.0, 2.0],
        ..Default::default()
    };
    assert_eq!(stale.at_float_histogram_into(&mut dst), 12_000);
    assert_eq!(dst.sum.to_bits(), STALE_NAN_BITS);
    assert_eq!(dst.schema, 0);
    assert_eq!(dst.zero_count, 0.0);
    assert_eq!(dst.count, 0.0);
    assert!(dst.positive_spans.is_empty());
    assert!(dst.positive_buckets.is_empty());
    assert!(dst.custom_values.is_empty());

    let mut int_stale = StreamingHistogramIterator::new(int_chunk(0, true));
    for _ in 0..12 {
        assert_eq!(int_stale.scan(), ValueType::Histogram);
    }
    let mut dst = FloatHistogram {
        schema: 9,
        count: 99.0,
        positive_buckets: vec![9.0],
        ..Default::default()
    };
    assert_eq!(int_stale.at_float_histogram_into(&mut dst), 12_000);
    assert_eq!(dst.sum.to_bits(), STALE_NAN_BITS);
    assert_eq!(dst.schema, 0);
    assert_eq!(dst.count, 0.0);
    assert!(dst.positive_spans.is_empty());
    assert!(dst.positive_buckets.is_empty());
}

fn reconstruct(kind: &str, bytes: Vec<u8>) -> std::sync::Arc<EncodedChunk> {
    match kind {
        "histogram" => {
            std::sync::Arc::new(EncodedChunk::Histogram(HistogramChunk::from_bytes(bytes)))
        }
        "floathistogram" => std::sync::Arc::new(EncodedChunk::FloatHistogram(
            FloatHistogramChunk::from_bytes(bytes),
        )),
        "histogramst" => std::sync::Arc::new(EncodedChunk::HistogramSt(
            HistogramStChunk::from_bytes(bytes),
        )),
        "floathistogramst" => std::sync::Arc::new(EncodedChunk::FloatHistogramSt(
            FloatHistogramStChunk::from_bytes(bytes),
        )),
        _ => unreachable!(),
    }
}

#[derive(Debug, PartialEq, Eq)]
struct HistTrace {
    vt: ValueType,
    ts: Vec<i64>,
    hs: Vec<HFields>,
    fhs: Vec<FFields>,
    err: Option<ChunkError>,
}

fn scan_trace(chunk: &std::sync::Arc<EncodedChunk>) -> HistTrace {
    let mut it = new_streaming_iterator(std::sync::Arc::clone(chunk), None);
    let mut trace = HistTrace {
        vt: ValueType::None,
        ts: Vec::new(),
        hs: Vec::new(),
        fhs: Vec::new(),
        err: None,
    };
    loop {
        trace.vt = it.scan();
        if trace.vt == ValueType::None {
            break;
        }
        trace.ts.push(it.timestamp());
        match trace.vt {
            ValueType::Histogram => trace.hs.push(h_fields(&it.at_histogram().1)),
            ValueType::FloatHistogram => trace.fhs.push(f_fields(&it.at_float_histogram().1)),
            ValueType::Float | ValueType::None => {}
        }
    }
    trace.err = it.err();
    trace
}

fn seek_trace(chunk: &std::sync::Arc<EncodedChunk>, target: i64) -> HistTrace {
    let mut it = new_streaming_iterator(std::sync::Arc::clone(chunk), None);
    let mut trace = HistTrace {
        vt: it.find_at_or_after(target),
        ts: Vec::new(),
        hs: Vec::new(),
        fhs: Vec::new(),
        err: None,
    };
    if trace.vt != ValueType::None {
        trace.ts.push(it.timestamp());
        match trace.vt {
            ValueType::Histogram => trace.hs.push(h_fields(&it.at_histogram().1)),
            ValueType::FloatHistogram => trace.fhs.push(f_fields(&it.at_float_histogram().1)),
            ValueType::Float | ValueType::None => {}
        }
    }
    while trace.vt != ValueType::None {
        trace.vt = it.scan();
        if trace.vt == ValueType::None {
            break;
        }
        trace.ts.push(it.timestamp());
        match trace.vt {
            ValueType::Histogram => trace.hs.push(h_fields(&it.at_histogram().1)),
            ValueType::FloatHistogram => trace.fhs.push(f_fields(&it.at_float_histogram().1)),
            ValueType::Float | ValueType::None => {}
        }
    }
    trace.err = it.err();
    trace
}

fn batch_into_trace(chunk: &std::sync::Arc<EncodedChunk>, size: usize) -> HistTrace {
    let mut it = new_streaming_iterator(std::sync::Arc::clone(chunk), None);
    let vt = match chunk.as_ref() {
        EncodedChunk::Histogram(_) | EncodedChunk::HistogramSt(_) => ValueType::Histogram,
        EncodedChunk::FloatHistogram(_) | EncodedChunk::FloatHistogramSt(_) => {
            ValueType::FloatHistogram
        }
        _ => panic!("unexpected chunk"),
    };
    let mut out = Batch::default();
    let mut pool = HistogramPool::default();
    let primed = it.scan();
    if primed == ValueType::None {
        return HistTrace {
            vt,
            ts: Vec::new(),
            hs: Vec::new(),
            fhs: Vec::new(),
            err: it.err(),
        };
    }
    it.batch_into(size, vt, &mut out, &mut pool);
    let mut trace = HistTrace {
        vt,
        ts: out.timestamps[..out.length].to_vec(),
        hs: out.histogram_values.iter().map(h_fields).collect(),
        fhs: out.float_histogram_values.iter().map(f_fields).collect(),
        err: None,
    };
    loop {
        let vt = it.scan();
        if vt == ValueType::None {
            break;
        }
        trace.ts.push(it.timestamp());
        match vt {
            ValueType::Histogram => trace.hs.push(h_fields(&it.at_histogram().1)),
            ValueType::FloatHistogram => trace.fhs.push(f_fields(&it.at_float_histogram().1)),
            ValueType::Float | ValueType::None => {}
        }
    }
    trace.err = it.err();
    trace
}

#[test]
fn truncation_every_byte_matches_batch_and_find_paths() {
    for (kind, full) in [
        ("histogram", int_chunk(0, false)),
        ("floathistogram", float_chunk(0, false)),
        ("histogramst", int_st_chunk(false)),
        ("floathistogramst", float_st_chunk(false)),
    ] {
        let raw = full.as_bytes().to_vec();
        for cut in 0..=raw.len() {
            let chunk = reconstruct(kind, raw[..cut].to_vec());
            let scan = scan_trace(&chunk);
            let seek = seek_trace(&chunk, 1_000);
            assert_eq!(scan, seek, "{kind} cut={cut}");

            let want = {
                let mut it = new_streaming_iterator(std::sync::Arc::clone(&chunk), None);
                let mut ts = Vec::new();
                let mut hs = Vec::new();
                let mut fhs = Vec::new();
                let mut vt = it.scan();
                while vt != ValueType::None {
                    ts.push(it.timestamp());
                    match vt {
                        ValueType::Histogram => hs.push(h_fields(&it.at_histogram().1)),
                        ValueType::FloatHistogram => fhs.push(f_fields(&it.at_float_histogram().1)),
                        ValueType::Float | ValueType::None => {}
                    }
                    vt = it.scan();
                }
                (ts, hs, fhs, it.err())
            };
            let got = batch_into_trace(&chunk, 12);
            assert_eq!(got.ts, want.0, "{kind} cut={cut}");
            assert_eq!(got.hs, want.1, "{kind} cut={cut}");
            assert_eq!(got.fhs, want.2, "{kind} cut={cut}");
            assert_eq!(got.err, want.3, "{kind} cut={cut}");
        }
    }
}

#[test]
fn batch_into_reuses_lanes_and_pool_never_exceeds_cap() {
    let mut pool = HistogramPool::default();
    let mut out = Batch::default();
    let mut it = StreamingHistogramIterator::new(int_chunk(0, false));
    assert_eq!(it.scan(), ValueType::Histogram);
    it.batch_into(12, ValueType::Histogram, &mut out, &mut pool);
    let lane_ptr = out.histogram_values.as_ptr();
    let bucket_ptrs: Vec<*const i64> = out
        .histogram_values
        .iter()
        .map(|h| h.positive_buckets.as_ptr())
        .collect();
    assert!(pool.h_len() <= HISTOGRAM_POOL_MAX);

    for _ in 0..1_000 {
        it = StreamingHistogramIterator::new(int_chunk(0, false));
        assert_eq!(it.scan(), ValueType::Histogram);
        it.batch_into(12, ValueType::Histogram, &mut out, &mut pool);
        assert_eq!(out.histogram_values.as_ptr(), lane_ptr);
        assert_eq!(out.histogram_values.len(), 12);
        for (h, want) in out.histogram_values.iter().zip(&bucket_ptrs) {
            assert_eq!(h.positive_buckets.as_ptr(), *want);
        }
        assert!(pool.h_len() <= HISTOGRAM_POOL_MAX);
        assert!(pool.fh_len() <= HISTOGRAM_POOL_MAX);
    }
}

#[test]
fn batch_into_reuses_lanes_with_a_real_rewind() {
    let chunk = int_chunk(0, false);
    let mut pool = HistogramPool::default();
    let mut out = Batch::default();
    let mut it = StreamingHistogramIterator::new(std::sync::Arc::clone(&chunk));
    assert_eq!(it.scan(), ValueType::Histogram);
    it.batch_into(12, ValueType::Histogram, &mut out, &mut pool);
    let lane_ptr = out.histogram_values.as_ptr();
    let bucket_ptrs: Vec<*const i64> = out
        .histogram_values
        .iter()
        .map(|h| h.positive_buckets.as_ptr())
        .collect();

    for _ in 0..1_000 {
        it.find_at_or_after(1_000);
        it.batch_into(12, ValueType::Histogram, &mut out, &mut pool);
        assert_eq!(out.histogram_values.as_ptr(), lane_ptr);
        assert_eq!(out.histogram_values.len(), 12);
        for (h, want) in out.histogram_values.iter().zip(&bucket_ptrs) {
            assert_eq!(h.positive_buckets.as_ptr(), *want);
        }
    }
}

#[test]
fn batch_into_float_reuses_lanes_and_clears_int_lane() {
    let mut it = StreamingFloatHistogramIterator::new(float_chunk(0, false));
    let mut pool = HistogramPool::default();
    let mut out = Batch::default();
    assert_eq!(it.scan(), ValueType::FloatHistogram);
    it.batch_into(12, ValueType::FloatHistogram, &mut out, &mut pool);
    let lane_ptr = out.float_histogram_values.as_ptr();
    let bucket_ptrs: Vec<*const f64> = out
        .float_histogram_values
        .iter()
        .map(|h| h.positive_buckets.as_ptr())
        .collect();
    for _ in 0..100 {
        it = StreamingFloatHistogramIterator::new(float_chunk(0, false));
        assert_eq!(it.scan(), ValueType::FloatHistogram);
        it.batch_into(12, ValueType::FloatHistogram, &mut out, &mut pool);
        assert_eq!(out.float_histogram_values.as_ptr(), lane_ptr);
        assert_eq!(out.float_histogram_values.len(), 12);
        assert!(out.histogram_values.is_empty());
        for (h, want) in out.float_histogram_values.iter().zip(&bucket_ptrs) {
            assert_eq!(h.positive_buckets.as_ptr(), *want);
        }
    }

    // Switching the same batch to integer histograms must recycle the float lanes first.
    let mut int_it = StreamingHistogramIterator::new(int_chunk(0, false));
    assert_eq!(int_it.scan(), ValueType::Histogram);
    int_it.batch_into(12, ValueType::Histogram, &mut out, &mut pool);
    assert!(out.float_histogram_values.is_empty());
    assert!(!out.histogram_values.is_empty());
    assert!(pool.fh_len() <= HISTOGRAM_POOL_MAX);
}

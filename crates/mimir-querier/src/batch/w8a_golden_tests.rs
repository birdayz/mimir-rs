//! W8A golden differential test against the frozen pre-W8A batch implementation.
//!
//! Upstream Go reference: pkg/querier/batch. This intentionally compares Rust to
//! Rust because upstream Go v3.2.5 corrupts pooled histograms on illegal
//! backwards seeks; the oracle suite covers legal monotonic operation.

use mimir_storage::chunk::{new_for_encoding, Encoding, ValueType};
use mimir_storage::series::{Labels, SeriesIterator};
use mimir_tsdb::chunkenc::{stale_nan, CounterResetHint, FloatHistogram, Histogram, HistogramSpan};

use super::legacy_batch::legacy_batch;
use super::{new_chunk_merge_iterator_owned, ChunkSlice};

const BASE: i64 = 1_700_000_000_000;

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.next() % (hi - lo + 1) as u64) as i64
    }
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    Int,
    Float,
    IntSt,
    FloatSt,
}

impl Kind {
    fn encoding(self) -> Encoding {
        match self {
            Self::Int => Encoding::PrometheusHistogramChunk,
            Self::Float => Encoding::PrometheusFloatHistogramChunk,
            Self::IntSt => Encoding::PrometheusHistogramSTChunk,
            Self::FloatSt => Encoding::PrometheusFloatHistogramSTChunk,
        }
    }
    fn is_float(self) -> bool {
        matches!(self, Self::Float | Self::FloatSt)
    }
}

#[derive(Clone, Debug)]
struct Layout {
    kind: Kind,
    schema: i32,
    hint: CounterResetHint,
    start: i64,
    step: i64,
    count: usize,
    seed: u64,
    stale_last: bool,
    custom: bool,
}

fn spans() -> Vec<HistogramSpan> {
    vec![
        HistogramSpan {
            offset: 0,
            length: 2,
        },
        HistogramSpan {
            offset: 2,
            length: 2,
        },
    ]
}

fn int_histogram(layout: &Layout, i: usize, rng: &mut Rng) -> Histogram {
    if layout.stale_last && i + 1 == layout.count {
        return Histogram {
            schema: layout.schema,
            sum: stale_nan(),
            ..Default::default()
        };
    }
    let base = 1 + rng.below(20) as i64;
    let counts = [base, base + 1 + rng.below(3) as i64, base + 4, base + 7];
    let mut deltas = Vec::with_capacity(4);
    let mut prev = 0;
    for count in counts {
        deltas.push(count - prev);
        prev = count;
    }
    let hint = if i == 0 {
        layout.hint
    } else if layout.hint == CounterResetHint::GaugeType {
        CounterResetHint::GaugeType
    } else {
        CounterResetHint::NotCounterReset
    };
    let custom = layout.custom;
    let zero_count = if custom { 0 } else { 2 + i as u64 };
    Histogram {
        counter_reset_hint: hint,
        schema: layout.schema,
        zero_threshold: if custom { 0.0 } else { 0.001 },
        zero_count,
        count: (counts[3] as u64) + zero_count,
        sum: 100.0 + layout.seed as f64 + i as f64 * 1.25,
        positive_spans: if custom {
            vec![HistogramSpan {
                offset: 0,
                length: 4,
            }]
        } else {
            spans()
        },
        negative_spans: if custom {
            Vec::new()
        } else {
            vec![HistogramSpan {
                offset: -1,
                length: 1,
            }]
        },
        positive_buckets: deltas,
        negative_buckets: if custom { vec![] } else { vec![base] },
        custom_values: if custom {
            vec![0.1, 0.5, 1.0]
        } else {
            Vec::new()
        },
    }
}

fn float_histogram(layout: &Layout, i: usize, rng: &mut Rng) -> FloatHistogram {
    if layout.stale_last && i + 1 == layout.count {
        return FloatHistogram {
            schema: layout.schema,
            sum: stale_nan(),
            ..Default::default()
        };
    }
    let base = 1.0 + rng.below(20) as f64;
    let custom = layout.custom;
    let hint = if i == 0 {
        layout.hint
    } else if layout.hint == CounterResetHint::GaugeType {
        CounterResetHint::GaugeType
    } else {
        CounterResetHint::NotCounterReset
    };
    let positive_buckets = vec![base, base + 1.5, base + 3.25, base + 7.5];
    let negative_buckets = if custom { vec![] } else { vec![base + 0.5] };
    let zero_count = if custom { 0.0 } else { 2.5 + i as f64 };
    let count = zero_count + {
        let mut count_positive = 0.0;
        for &bucket in &positive_buckets {
            count_positive += bucket;
        }
        let mut count_negative = 0.0;
        for &bucket in &negative_buckets {
            count_negative += bucket;
        }
        count_positive + count_negative
    };
    FloatHistogram {
        counter_reset_hint: hint,
        schema: layout.schema,
        zero_threshold: if custom { 0.0 } else { 0.01 },
        zero_count,
        count,
        sum: 200.0 + layout.seed as f64 + i as f64 * 1.5,
        positive_spans: if custom {
            vec![HistogramSpan {
                offset: 0,
                length: 4,
            }]
        } else {
            spans()
        },
        negative_spans: if custom {
            Vec::new()
        } else {
            vec![HistogramSpan {
                offset: -1,
                length: 1,
            }]
        },
        positive_buckets,
        negative_buckets,
        custom_values: if custom {
            vec![0.1, 0.5, 1.0]
        } else {
            Vec::new()
        },
    }
}

fn build_one(layout: &Layout, t0: i64) -> Option<ChunkSlice> {
    let mut data = new_for_encoding(layout.kind.encoding()).expect("encoding");
    let mut rng = Rng(layout.seed ^ 0x9e37_79b9_7f4a_7c15);
    let mut first = None;
    let mut last = t0;
    let mut effective_layout = layout.clone();
    for i in 0..layout.count {
        let t = t0 + i as i64 * layout.step;
        let h = int_histogram(&effective_layout, i, &mut rng);
        let fh = float_histogram(&effective_layout, i, &mut rng);
        let next = if layout.kind.is_float() {
            data.add_float_histogram(t, &fh)
        } else {
            data.add_histogram(t, &h)
        };
        let Ok(next) = next else {
            // Gauge/reset transitions and layout changes require a new Go chunk.
            // Stop this synthetic chunk before the transition.
            break;
        };
        if next.is_some() {
            break;
        }
        if i == 0 {
            effective_layout.hint = if layout.hint == CounterResetHint::GaugeType {
                CounterResetHint::GaugeType
            } else {
                CounterResetHint::NotCounterReset
            };
        }
        first.get_or_insert(t);
        last = t;
    }
    first.map(|from| ChunkSlice::new(from, last, data))
}

fn build_chunks(layouts: &[Layout]) -> Option<Vec<ChunkSlice>> {
    layouts
        .iter()
        .map(|layout| build_one(layout, layout.start))
        .collect()
}

#[derive(Debug, PartialEq)]
struct HistSnap {
    hint: i32,
    schema: i32,
    zero_threshold: u64,
    zero_count: u64,
    count: u64,
    sum: u64,
    positive_spans: Vec<(i32, u32)>,
    negative_spans: Vec<(i32, u32)>,
    positive_buckets: Vec<u64>,
    negative_buckets: Vec<u64>,
    custom_values: Vec<u64>,
}

fn tsdb_hist_snap(h: &FloatHistogram) -> HistSnap {
    HistSnap {
        hint: h.counter_reset_hint as u32 as i32,
        schema: h.schema,
        zero_threshold: h.zero_threshold.to_bits(),
        zero_count: h.zero_count.to_bits(),
        count: h.count.to_bits(),
        sum: h.sum.to_bits(),
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| (s.offset, s.length))
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| (s.offset, s.length))
            .collect(),
        positive_buckets: h.positive_buckets.iter().map(|v| v.to_bits()).collect(),
        negative_buckets: h.negative_buckets.iter().map(|v| v.to_bits()).collect(),
        custom_values: h.custom_values.iter().map(|v| v.to_bits()).collect(),
    }
}

#[derive(Debug, PartialEq)]
enum ValueSnap {
    None,
    Float(i64, u64),
    Histogram(i64, i64, HistSnap),
    FloatHistogram(i64, i64, HistSnap),
}

type BatchSnap = (usize, ValueType, Vec<(i64, u64)>, Vec<i64>);

#[derive(Debug, PartialEq)]
struct StepSnap {
    vt: ValueType,
    t: i64,
    st: i64,
    value: ValueSnap,
    batch: Option<BatchSnap>,
    err: Option<String>,
}

fn snap(it: &mut dyn SeriesIterator, with_batch: bool, vt: ValueType) -> StepSnap {
    let value = match vt {
        ValueType::None => ValueSnap::None,
        ValueType::Float => {
            let (t, v) = it.at();
            ValueSnap::Float(t, v.to_bits())
        }
        ValueType::Histogram => {
            let t = it.at_t();
            let st = it.at_st();
            let mut h = FloatHistogram::default();
            let into_t = it.at_tsdb_float_histogram_into(&mut h);
            assert_eq!(into_t, t);
            ValueSnap::Histogram(t, st, tsdb_hist_snap(&h))
        }
        ValueType::FloatHistogram => {
            let t = it.at_t();
            let st = it.at_st();
            let mut h = FloatHistogram::default();
            let into_t = it.at_tsdb_float_histogram_into(&mut h);
            assert_eq!(into_t, t);
            ValueSnap::FloatHistogram(t, st, tsdb_hist_snap(&h))
        }
    };
    StepSnap {
        vt,
        t: it.at_t(),
        st: it.at_st(),
        value,
        batch: with_batch.then(|| {
            let mut dst = [(0_i64, 0.0_f64); 17];
            let mut st = [0_i64; 17];
            let (n, batch_vt) = it.next_float_batch_with_st(&mut dst, &mut st, i64::MAX);
            (
                n,
                batch_vt,
                dst[..n].iter().map(|&(t, v)| (t, v.to_bits())).collect(),
                st[..n].to_vec(),
            )
        }),
        err: it.err().map(|err| err.to_string()),
    }
}

fn compare_streams(layouts: &[Layout], seed: u64) {
    let Some(chunks) = build_chunks(layouts) else {
        return;
    };
    let mut w8a = new_chunk_merge_iterator_owned(Labels::default(), chunks.clone());
    let mut legacy = legacy_batch(Labels::default(), chunks);
    let mut rng = Rng(seed ^ 0xd1b5_4a32_d192_ed03);
    let min_t = layouts.iter().map(|l| l.start).min().unwrap();
    let max_t = layouts
        .iter()
        .map(|l| l.start + l.count as i64 * l.step)
        .max()
        .unwrap();

    for op_idx in 0..48 {
        let (w8a_vt, legacy_vt, batch_call) = match rng.below(100) {
            0..=44 => (w8a.next(), legacy.next(), false),
            45..=72 => {
                let target = rng.range(min_t - 2_000, max_t + 2_000);
                (w8a.seek(target), legacy.seek(target), false)
            }
            73..=84 => {
                let target = rng.range(min_t, max_t);
                (w8a.seek(target), legacy.seek(target), false)
            }
            _ => {
                let mut w8a_dst = [(0_i64, 0.0_f64); 23];
                let mut legacy_dst = [(0_i64, 0.0_f64); 23];
                let cap = 1 + rng.below(23);
                let (wn, wvt) = w8a.next_float_batch(&mut w8a_dst[..cap], i64::MAX);
                let (ln, lvt) = legacy.next_float_batch(&mut legacy_dst[..cap], i64::MAX);
                assert_eq!(wn, ln, "seed={seed} op={op_idx} batch len");
                assert_eq!(wvt, lvt, "seed={seed} op={op_idx} batch vt");
                for i in 0..wn {
                    assert_eq!(
                        (w8a_dst[i].0, w8a_dst[i].1.to_bits()),
                        (legacy_dst[i].0, legacy_dst[i].1.to_bits()),
                        "seed={seed} op={op_idx} batch sample {i}"
                    );
                }
                let w8a_snap = snap(w8a.as_mut(), true, wvt);
                let legacy_snap = snap(legacy.as_mut(), true, lvt);
                assert_eq!(w8a_snap, legacy_snap, "seed={seed} op={op_idx} batch state");
                continue;
            }
        };
        assert_eq!(w8a_vt, legacy_vt, "seed={seed} op={op_idx} vt");
        let w8a_snap = snap(w8a.as_mut(), batch_call, w8a_vt);
        let legacy_snap = snap(legacy.as_mut(), batch_call, legacy_vt);
        assert_eq!(w8a_snap, legacy_snap, "seed={seed} op={op_idx} state");
    }
}

fn make_layout(rng: &mut Rng, idx: usize) -> Layout {
    let schema = match rng.below(12) {
        0..=2 => 0,
        3 => 3,
        4..=5 => 8,
        6 => 9,
        7 => 40,
        _ => -53,
    };
    let custom = schema == -53;
    let kind = match rng.below(4) {
        0 => Kind::Int,
        1 => Kind::Float,
        2 => Kind::IntSt,
        _ => Kind::FloatSt,
    };
    let hint = match rng.below(8) {
        0 => CounterResetHint::CounterReset,
        1 => CounterResetHint::GaugeType,
        2..=4 => CounterResetHint::UnknownCounterReset,
        _ => CounterResetHint::NotCounterReset,
    };
    Layout {
        kind,
        schema,
        hint,
        start: BASE + idx as i64 * 1_000,
        step: [1_000, 5_000, 15_000][rng.below(3)],
        count: 1 + rng.below(20),
        seed: rng.next(),
        stale_last: !custom && rng.below(4) == 0,
        custom,
    }
}

#[test]
fn w8a_matches_frozen_legacy_for_2000_seeded_layouts() {
    let mut rng = Rng(0x57a8_4e21_9b3c_6d17);
    let mut completed = 0usize;
    for layout_idx in 0..2_000 {
        let count = 1 + rng.below(4);
        let shape = rng.below(5);
        let mut layouts = Vec::with_capacity(count);
        for chunk_idx in 0..count {
            let mut layout = make_layout(&mut rng, layout_idx * 7 + chunk_idx);
            match shape {
                // Non-overlapping chunks.
                0 => {
                    layout.start = BASE + chunk_idx as i64 * 200_000;
                }
                // Partially overlapping chunks.
                1 => {
                    layout.start = BASE + chunk_idx as i64 * 7_000;
                }
                // Fully overlapping RF=3-style duplicate streams.
                2 => {
                    layout.start = BASE;
                    layout.count = 12;
                    layout.step = 5_000;
                    layout.seed = 42;
                }
                // Equal timestamps, different values/hints/encodings.
                3 => {
                    layout.start = BASE + (chunk_idx as i64 % 2) * 1_000;
                    layout.count = 8 + chunk_idx * 2;
                }
                // Single or mixed-layout merge.
                _ => {}
            }
            layouts.push(layout);
        }
        if build_chunks(&layouts).is_some() {
            compare_streams(&layouts, rng.next());
            completed += 1;
        }
    }
    assert!(
        completed >= 1_500,
        "too many invalid generated layouts: {completed}"
    );
}

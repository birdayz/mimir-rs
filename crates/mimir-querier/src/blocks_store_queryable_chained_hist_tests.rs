//! W8C direct TSDB float-histogram handoff for `ChainedSampleIterator`.
//!
//! Upstream reference: vendor/github.com/prometheus/prometheus/storage/merge.go
//! (`chainSampleIterator.AtFloatHistogram`, `Seek`, `Next`).

use mimir_proto::compat::{CounterResetHint as PromHint, PromFloatHistogram, PromHistogram};
use mimir_proto::cortexpb;
use mimir_storage::chunk::{
    EncodedChunk, Encoding, FloatHistogram as ChunkFloatHistogram, Histogram as ChunkHistogram,
};
use mimir_storage::series::{ConcreteSeries, SamplePair, SeriesIterator, StorageError, ValueType};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};

use super::{BufferedSample, BufferedSeriesIterator, ChainedSampleIterator};

fn int_hist(t: i64, st: i64, hint: PromHint) -> BufferedSample {
    BufferedSample::Histogram {
        t,
        st,
        histogram: PromHistogram {
            counter_reset_hint: hint as i32,
            schema: 2,
            zero_threshold: 0.001,
            zero_count: 3,
            count: 42,
            sum: 123.5,
            positive_spans: vec![mimir_proto::compat::PromSpan {
                offset: 1,
                length: 3,
            }],
            positive_buckets: vec![2, 1, 1],
            negative_spans: vec![mimir_proto::compat::PromSpan {
                offset: -2,
                length: 2,
            }],
            negative_buckets: vec![4, 2],
            custom_values: Vec::new(),
        },
    }
}

fn nhcb(t: i64, st: i64, hint: PromHint) -> BufferedSample {
    BufferedSample::Histogram {
        t,
        st,
        histogram: PromHistogram {
            counter_reset_hint: hint as i32,
            schema: -53,
            count: 10,
            sum: 7.0,
            positive_spans: vec![mimir_proto::compat::PromSpan {
                offset: 0,
                length: 3,
            }],
            positive_buckets: vec![1, 2, 3],
            custom_values: vec![0.1, 0.5, 1.0],
            ..Default::default()
        },
    }
}

fn float(t: i64, st: i64, value: f64) -> BufferedSample {
    BufferedSample::Float { t, st, value }
}

fn boxed(samples: Vec<BufferedSample>) -> Box<dyn SeriesIterator> {
    Box::new(BufferedSeriesIterator {
        samples,
        pos: 0,
        current: None,
        err: None,
    })
}

fn child(samples: Vec<BufferedSample>) -> Box<dyn SeriesIterator> {
    boxed(samples)
}

fn concrete(samples: Vec<SamplePair>, histograms: Vec<cortexpb::Histogram>) -> ConcreteSeries {
    ConcreteSeries::new(mimir_tsdb::labels::Labels::empty(), samples, histograms)
}

fn concrete_child(series: ConcreteSeries) -> Box<dyn SeriesIterator> {
    Box::new(mimir_storage::series::ConcreteSeriesIterator::new(series))
}

fn chunk_child(encoding: Encoding, histograms: &[(i64, i64, i64)]) -> Box<dyn SeriesIterator> {
    let mut data: Box<dyn EncodedChunk> =
        mimir_storage::chunk::new_for_encoding(encoding).expect("chunk");
    for &(t, _st, base) in histograms {
        match encoding {
            Encoding::PrometheusHistogramChunk | Encoding::PrometheusHistogramSTChunk => {
                let h = ChunkHistogram {
                    counter_reset_hint: CounterResetHint::NotCounterReset,
                    schema: 0,
                    zero_threshold: 0.001,
                    zero_count: 1,
                    count: base as u64 + 4,
                    sum: base as f64 + 0.5,
                    positive_spans: vec![HistogramSpan {
                        offset: 0,
                        length: 3,
                    }],
                    positive_buckets: vec![base, 1, 1],
                    negative_spans: vec![HistogramSpan {
                        offset: 0,
                        length: 1,
                    }],
                    negative_buckets: vec![base],
                    custom_values: Vec::new(),
                };
                assert!(data.add_histogram(t, &h).expect("append int").is_none());
            }
            Encoding::PrometheusFloatHistogramChunk | Encoding::PrometheusFloatHistogramSTChunk => {
                let h = ChunkFloatHistogram {
                    counter_reset_hint: CounterResetHint::NotCounterReset,
                    schema: 0,
                    zero_threshold: 0.001,
                    zero_count: 1.0,
                    count: base as f64 + 4.0,
                    sum: base as f64 + 0.5,
                    positive_spans: vec![HistogramSpan {
                        offset: 0,
                        length: 3,
                    }],
                    positive_buckets: vec![base as f64, base as f64 + 1.0, base as f64 + 2.0],
                    negative_spans: Vec::new(),
                    negative_buckets: Vec::new(),
                    custom_values: Vec::new(),
                };
                assert!(data
                    .add_float_histogram(t, &h)
                    .expect("append float")
                    .is_none());
            }
            other => panic!("unsupported test encoding {other:?}"),
        }
    }
    let chunk = crate::batch::ChunkSlice::new(
        histograms.first().map_or(0, |h| h.0),
        histograms.last().map_or(0, |h| h.0),
        std::sync::Arc::from(data),
    );
    crate::batch::new_chunk_merge_iterator_owned(mimir_tsdb::labels::Labels::empty(), vec![chunk])
}

fn legacy_tsdb_float_histogram(it: &dyn SeriesIterator) -> (i64, FloatHistogram) {
    let (t, h) = it.at_float_histogram();
    (
        t,
        FloatHistogram {
            counter_reset_hint: match h.counter_reset_hint {
                1 => CounterResetHint::CounterReset,
                2 => CounterResetHint::NotCounterReset,
                3 => CounterResetHint::GaugeType,
                _ => CounterResetHint::UnknownCounterReset,
            },
            schema: h.schema,
            zero_threshold: h.zero_threshold,
            zero_count: h.zero_count,
            count: h.count,
            sum: h.sum,
            positive_spans: h
                .positive_spans
                .iter()
                .map(|s| HistogramSpan {
                    offset: s.offset,
                    length: s.length,
                })
                .collect(),
            negative_spans: h
                .negative_spans
                .iter()
                .map(|s| HistogramSpan {
                    offset: s.offset,
                    length: s.length,
                })
                .collect(),
            positive_buckets: h.positive_buckets,
            negative_buckets: h.negative_buckets,
            custom_values: h.custom_values,
        },
    )
}

fn assert_hist_bits_eq(got: &FloatHistogram, want: &FloatHistogram) {
    assert_eq!(got.counter_reset_hint, want.counter_reset_hint);
    assert_eq!(got.schema, want.schema);
    assert_eq!(got.zero_threshold.to_bits(), want.zero_threshold.to_bits());
    assert_eq!(got.zero_count.to_bits(), want.zero_count.to_bits());
    assert_eq!(got.count.to_bits(), want.count.to_bits());
    assert_eq!(got.sum.to_bits(), want.sum.to_bits());
    assert_eq!(got.positive_spans, want.positive_spans);
    assert_eq!(got.negative_spans, want.negative_spans);
    assert_eq!(
        got.positive_buckets
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>(),
        want.positive_buckets
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        got.negative_buckets
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>(),
        want.negative_buckets
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        got.custom_values
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>(),
        want.custom_values
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>()
    );
}

fn assert_float_samples_bits_eq(got: &[(i64, f64)], want: &[(i64, f64)]) {
    assert_eq!(got.len(), want.len());
    for (got, want) in got.iter().zip(want) {
        assert_eq!(got.0, want.0);
        assert_eq!(got.1.to_bits(), want.1.to_bits());
    }
}

fn assert_into_eq_legacy(it: &dyn SeriesIterator, reuse: &mut FloatHistogram) {
    let (want_t, want) = legacy_tsdb_float_histogram(it);
    let got_t = it.at_tsdb_float_histogram_into(reuse);
    assert_eq!(got_t, want_t);
    assert_hist_bits_eq(reuse, &want);
}

fn hints(it: &mut dyn SeriesIterator) -> Vec<CounterResetHint> {
    let mut out = Vec::new();
    loop {
        let vt = it.next();
        if vt == ValueType::None {
            break;
        }
        if vt != ValueType::Float {
            let (t, h) = it.at_tsdb_float_histogram();
            assert_eq!(t, it.at_t());
            out.push(h.counter_reset_hint);
        }
    }
    out
}

#[test]
fn direct_into_matches_legacy_for_concrete_and_chunk_children() {
    let concrete_series = concrete(
        Vec::new(),
        vec![
            mimir_proto::compat::from_float_histogram_to_histogram_proto(
                10,
                &PromFloatHistogram {
                    counter_reset_hint: 2,
                    schema: 0,
                    count: 3.0,
                    sum: 4.0,
                    positive_spans: vec![mimir_proto::compat::PromSpan {
                        offset: 0,
                        length: 2,
                    }],
                    positive_buckets: vec![1.0, 2.0],
                    ..Default::default()
                },
            ),
            mimir_proto::compat::from_histogram_to_histogram_proto(
                20,
                &PromHistogram {
                    counter_reset_hint: 1,
                    schema: 0,
                    count: 5,
                    sum: 6.0,
                    positive_spans: vec![mimir_proto::compat::PromSpan {
                        offset: 0,
                        length: 2,
                    }],
                    positive_buckets: vec![2, 3],
                    ..Default::default()
                },
            ),
        ],
    );
    let chunk = chunk_child(
        Encoding::PrometheusHistogramChunk,
        &[(30, 0, 4), (40, 0, 5)],
    );
    let mut it = ChainedSampleIterator::new(vec![concrete_child(concrete_series), chunk]);
    let mut reuse = FloatHistogram::default();
    let mut seen = 0;
    loop {
        let vt = it.next();
        if vt == ValueType::None {
            break;
        }
        if vt != ValueType::Float {
            assert_into_eq_legacy(&it, &mut reuse);
            seen += 1;
        }
    }
    assert_eq!(seen, 4);
}

#[test]
fn hint_downgrade_and_reuse_match_go_chain_rules() {
    use PromHint::*;
    let mut it = ChainedSampleIterator::new(vec![
        child(vec![int_hist(10, 0, NotCounterReset)]),
        child(vec![int_hist(20, 0, CounterReset)]),
        child(vec![
            int_hist(30, 0, NotCounterReset),
            int_hist(40, 0, GaugeType),
        ]),
    ]);
    assert_eq!(
        hints(&mut it),
        vec![
            CounterResetHint::UnknownCounterReset,
            CounterResetHint::UnknownCounterReset,
            CounterResetHint::UnknownCounterReset,
            CounterResetHint::GaugeType,
        ]
    );

    // Consecutive samples from one child keep their hint. Gauge is never downgraded.
    let mut it = ChainedSampleIterator::new(vec![child(vec![
        int_hist(10, 0, NotCounterReset),
        int_hist(20, 0, NotCounterReset),
        int_hist(30, 0, GaugeType),
    ])]);
    assert_eq!(
        hints(&mut it),
        vec![
            CounterResetHint::UnknownCounterReset,
            CounterResetHint::NotCounterReset,
            CounterResetHint::GaugeType,
        ]
    );
}

#[test]
fn reused_dst_clears_nhcb_and_exponential_layout_between_sources() {
    let mut it = ChainedSampleIterator::new(vec![
        child(vec![int_hist(10, 0, PromHint::NotCounterReset)]),
        child(vec![nhcb(20, 0, PromHint::NotCounterReset)]),
        child(vec![int_hist(30, 0, PromHint::NotCounterReset)]),
    ]);
    let mut dst = FloatHistogram {
        custom_values: vec![9.0],
        negative_buckets: vec![9.0],
        ..Default::default()
    };
    for expected_custom in [false, true, false] {
        assert_ne!(it.next(), ValueType::None);
        it.at_tsdb_float_histogram_into(&mut dst);
        assert_eq!(dst.schema == -53, expected_custom);
        assert_eq!(dst.custom_values.is_empty(), !expected_custom);
        if expected_custom {
            assert!(dst.negative_buckets.is_empty());
            assert_eq!(dst.zero_threshold, 0.0);
            assert_eq!(dst.zero_count, 0.0);
        } else {
            assert_eq!(dst.positive_buckets, vec![2.0, 3.0, 4.0]);
        }
    }
}

#[test]
fn stale_nan_sum_and_default_curr_are_preserved() {
    let stale = BufferedSample::Histogram {
        t: 10,
        st: 0,
        histogram: PromHistogram {
            sum: f64::from_bits(0x7ff0000000000002),
            ..Default::default()
        },
    };
    let mut it = ChainedSampleIterator::new(vec![child(vec![stale])]);
    assert_ne!(it.next(), ValueType::None);
    let mut dst = FloatHistogram::default();
    let t = it.at_tsdb_float_histogram_into(&mut dst);
    assert_eq!(t, 10);
    assert_eq!(dst.sum.to_bits(), 0x7ff0000000000002);
    let mut dst = FloatHistogram {
        count: 99.0,
        ..Default::default()
    };
    let empty = ChainedSampleIterator::new(vec![]);
    let t = empty.at_tsdb_float_histogram_into(&mut dst);
    assert_eq!(t, 0);
    assert_eq!(
        dst.counter_reset_hint,
        CounterResetHint::UnknownCounterReset
    );
    assert_eq!(dst.count, 0.0);
    assert!(dst.positive_buckets.is_empty());
}

#[test]
fn large_bucket_counts_use_go_float_accumulation() {
    let cases: &[&[i64]] = &[
        &[1i64 << 53, 1, 1],
        &[i64::MAX / 2, i64::MAX / 2, 3],
        &[1i64 << 53, -(1i64 << 53) + 1, 1],
    ];
    for deltas in cases {
        let h = PromHistogram {
            positive_spans: vec![mimir_proto::compat::PromSpan {
                offset: 0,
                length: deltas.len() as u32,
            }],
            positive_buckets: deltas.to_vec(),
            ..Default::default()
        };
        let mut direct = ChainedSampleIterator::new(vec![child(vec![BufferedSample::Histogram {
            t: 1,
            st: 0,
            histogram: h.clone(),
        }])]);
        assert_ne!(direct.next(), ValueType::None);
        let got = direct.at_tsdb_float_histogram().1.positive_buckets;
        let mut want = Vec::new();
        let mut cur = 0.0f64;
        for &d in *deltas {
            cur += d as f64;
            want.push(cur);
        }
        assert_eq!(
            got.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            want.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            "deltas {deltas:?}"
        );
    }
}

#[test]
fn seek_scratch_is_reused_and_semantics_stay_go_compatible() {
    let sources = || {
        vec![
            child(vec![int_hist(10, 0, PromHint::NotCounterReset)]),
            child(vec![int_hist(20, 0, PromHint::CounterReset)]),
            child(vec![int_hist(30, 0, PromHint::NotCounterReset)]),
        ]
    };
    let mut it = ChainedSampleIterator::new(sources());
    assert_eq!(it.seek(20), ValueType::Histogram);
    let first = it.seek_scratch.as_ptr();
    for step in 0..1_000 {
        let target = 20 + (step % 2);
        assert_eq!(it.seek(target), ValueType::Histogram);
        assert_eq!(it.seek_scratch.as_ptr(), first);
        assert_eq!(it.seek_scratch.len(), 3);
    }

    // Advancing seek drops consecutiveness; a no-op seek keeps it.
    let mut it = ChainedSampleIterator::new(vec![child(vec![
        int_hist(10, 0, PromHint::NotCounterReset),
        int_hist(20, 0, PromHint::NotCounterReset),
    ])]);
    assert_eq!(it.seek(10), ValueType::Histogram);
    assert_eq!(
        it.at_tsdb_float_histogram().1.counter_reset_hint,
        CounterResetHint::UnknownCounterReset
    );
    assert_eq!(it.seek(20), ValueType::Histogram);
    assert_eq!(
        it.at_tsdb_float_histogram().1.counter_reset_hint,
        CounterResetHint::UnknownCounterReset
    );
    assert_eq!(it.seek(20), ValueType::Histogram);
    assert_eq!(
        it.at_tsdb_float_histogram().1.counter_reset_hint,
        CounterResetHint::UnknownCounterReset
    );

    let mut it = ChainedSampleIterator::new(vec![child(vec![
        int_hist(10, 0, PromHint::NotCounterReset),
        int_hist(20, 0, PromHint::NotCounterReset),
    ])]);
    assert_eq!(it.next(), ValueType::Histogram);
    assert_eq!(it.next(), ValueType::Histogram);
    assert_eq!(it.seek(20), ValueType::Histogram);
    assert_eq!(
        it.at_tsdb_float_histogram().1.counter_reset_hint,
        CounterResetHint::NotCounterReset
    );
}

#[test]
fn error_child_aborts_identically_and_direct_into_writes_default() {
    struct Fail;
    impl SeriesIterator for Fail {
        fn next(&mut self) -> ValueType {
            ValueType::None
        }
        fn seek(&mut self, _: i64) -> ValueType {
            ValueType::None
        }
        fn at(&self) -> (i64, f64) {
            (0, 0.0)
        }
        fn at_histogram(&self) -> (i64, PromHistogram) {
            (0, PromHistogram::default())
        }
        fn at_float_histogram(&self) -> (i64, PromFloatHistogram) {
            (0, PromFloatHistogram::default())
        }
        fn at_t(&self) -> i64 {
            0
        }
        fn err(&self) -> Option<StorageError> {
            Some(StorageError::msg("boom"))
        }
    }

    let mut it = ChainedSampleIterator::new(vec![
        child(vec![int_hist(10, 0, PromHint::NotCounterReset)]),
        Box::new(Fail),
    ]);
    assert_eq!(it.seek(10), ValueType::None);
    let mut dst = FloatHistogram {
        count: 7.0,
        ..Default::default()
    };
    assert_eq!(it.at_tsdb_float_histogram_into(&mut dst), 0);
    assert_eq!(
        dst.counter_reset_hint,
        CounterResetHint::UnknownCounterReset
    );
    assert_eq!(dst.count, 0.0);
    assert_eq!(it.next(), ValueType::None);
}

#[test]
fn float_prefetch_histogram_tail_reads_after_float_batch() {
    let source = || {
        child(vec![
            float(1, 0, 1.0),
            float(2, 0, 2.0),
            float(3, 0, 3.0),
            int_hist(4, 0, PromHint::CounterReset),
            float(5, 0, 5.0),
            float(6, 0, 6.0),
        ])
    };
    let mut it = ChainedSampleIterator::new(vec![source(), source()]);
    let mut dst = [(0i64, 0.0); 8];
    let (n, vt) = it.next_float_batch(&mut dst, i64::MAX);
    assert_eq!(n, 3);
    assert_eq!(vt, ValueType::Histogram);
    let mut fh = FloatHistogram::default();
    assert_eq!(it.at_tsdb_float_histogram_into(&mut fh), 4);
    assert_eq!(fh.counter_reset_hint, CounterResetHint::UnknownCounterReset);
    assert_eq!(fh.positive_buckets, vec![2.0, 3.0, 4.0]);
    assert_eq!(it.next(), ValueType::Float);
    assert_eq!(it.at(), (5, 5.0));
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn random_hist(rng: &mut Rng, t: i64) -> BufferedSample {
    let hint = [
        PromHint::UnknownCounterReset,
        PromHint::CounterReset,
        PromHint::NotCounterReset,
        PromHint::GaugeType,
    ][rng.below(4) as usize];
    let neg = rng.below(3) as usize;
    let pos = rng.below(4) as usize;
    let layout = rng.below(10);
    let mut h = PromHistogram {
        counter_reset_hint: hint as i32,
        schema: rng.below(13) as i32 - 4,
        zero_threshold: [0.0, 0.001, 0.01][rng.below(3) as usize],
        zero_count: rng.below(5),
        count: rng.below(100),
        sum: f64::from_bits(rng.next()),
        ..Default::default()
    };
    if layout == 0 {
        h.schema = -53;
        h.custom_values = vec![0.1, 0.5, 1.0];
        h.positive_spans = vec![mimir_proto::compat::PromSpan {
            offset: 0,
            length: pos as u32,
        }];
        h.positive_buckets = (0..pos).map(|_| rng.below(100) as i64).collect();
        h.negative_spans.clear();
        h.negative_buckets.clear();
    } else {
        h.positive_spans = vec![mimir_proto::compat::PromSpan {
            offset: rng.below(3) as i32 - 1,
            length: pos as u32,
        }];
        h.positive_buckets = (0..pos).map(|_| rng.below(100) as i64).collect();
        h.negative_spans = vec![mimir_proto::compat::PromSpan {
            offset: rng.below(3) as i32 - 1,
            length: neg as u32,
        }];
        h.negative_buckets = (0..neg).map(|_| rng.below(100) as i64).collect();
    }
    if layout.is_multiple_of(3) {
        h.sum = f64::from_bits(0x7ff0000000000002);
    }
    BufferedSample::Histogram {
        t,
        st: t / 2,
        histogram: h,
    }
}

fn random_float_hist(rng: &mut Rng, t: i64) -> BufferedSample {
    let int = random_hist(rng, t);
    match int {
        BufferedSample::Histogram { t, st, histogram } => {
            let mut fh = PromFloatHistogram {
                counter_reset_hint: histogram.counter_reset_hint,
                schema: histogram.schema,
                zero_threshold: histogram.zero_threshold,
                zero_count: histogram.zero_count as f64,
                count: histogram.count as f64,
                sum: histogram.sum,
                positive_spans: histogram.positive_spans,
                positive_buckets: mimir_proto::compat::deltas_to_counts(
                    &histogram.positive_buckets,
                ),
                negative_spans: histogram.negative_spans,
                negative_buckets: mimir_proto::compat::deltas_to_counts(
                    &histogram.negative_buckets,
                ),
                custom_values: histogram.custom_values,
            };
            if fh.schema == -53 {
                fh.negative_spans.clear();
                fh.negative_buckets.clear();
                fh.zero_threshold = 0.0;
                fh.zero_count = 0.0;
            }
            BufferedSample::FloatHistogram {
                t,
                st,
                histogram: fh,
            }
        }
        _ => unreachable!(),
    }
}

fn random_sources(rng: &mut Rng) -> Vec<Vec<BufferedSample>> {
    let count = 1 + rng.below(4) as usize;
    let base = (rng.below(5) as i64) * 10;
    (0..count)
        .map(|source_idx| {
            let n = 8 + rng.below(20) as usize;
            let mut t = base + source_idx as i64 * 3 - 6;
            let mut samples = Vec::with_capacity(n);
            for i in 0..n {
                t += 1 + rng.below(7) as i64;
                let sample = match rng.below(8) {
                    0..=2 => random_hist(rng, t),
                    3..=4 => random_float_hist(rng, t),
                    _ => float(t, t / 3, f64::from_bits(rng.next())),
                };
                samples.push(sample);
                if i > 2 && rng.below(8) == 0 {
                    t += 1 + rng.below(3) as i64;
                }
            }
            samples
        })
        .collect()
}

#[test]
fn seeded_random_direct_path_matches_legacy_bit_for_bit() {
    let mut rng = Rng(0xd1b5_4a32_d192_ed03);
    for round in 0..2_000 {
        let sources = random_sources(&mut rng);
        let mut direct =
            ChainedSampleIterator::new(sources.iter().cloned().map(child).collect::<Vec<_>>());
        // Rebuild the same sequence through the legacy proto path.
        let mut legacy =
            ChainedSampleIterator::new(sources.iter().cloned().map(child).collect::<Vec<_>>());
        let mut direct_dst = FloatHistogram::default();
        let mut op_rng = Rng(0x9e37_79b9 ^ round as u64);
        // Drive both iterators with the same ops, but only compare after each histogram sample.
        for _ in 0..80 {
            match op_rng.below(7) {
                0..=2 => {
                    let a = direct.next();
                    let b = legacy.next();
                    assert_eq!(a, b);
                    if a != ValueType::Float && a != ValueType::None {
                        let at = direct.at_tsdb_float_histogram_into(&mut direct_dst);
                        let (bt, bh) = legacy_tsdb_float_histogram(&legacy);
                        assert_eq!(at, bt, "round {round}");
                        assert_hist_bits_eq(&direct_dst, &bh);
                    }
                }
                3 => {
                    let target = op_rng.below(170) as i64 - 30;
                    let a = direct.seek(target);
                    let b = legacy.seek(target);
                    assert_eq!(a, b);
                    if a != ValueType::Float && a != ValueType::None {
                        let at = direct.at_tsdb_float_histogram_into(&mut direct_dst);
                        let (bt, bh) = legacy_tsdb_float_histogram(&legacy);
                        assert_eq!(at, bt, "round {round}");
                        assert_hist_bits_eq(&direct_dst, &bh);
                    }
                }
                4 => {
                    let mut dst = [(0i64, 0.0); 13];
                    let mut dst2 = [(0i64, 0.0); 13];
                    let (an, av) = direct.next_float_batch(&mut dst, i64::MAX);
                    let (bn, bv) = legacy.next_float_batch(&mut dst2, i64::MAX);
                    assert_eq!((an, av), (bn, bv));
                    assert_float_samples_bits_eq(&dst[..an], &dst2[..bn]);
                    if av != ValueType::Float && av != ValueType::None {
                        let at = direct.at_tsdb_float_histogram_into(&mut direct_dst);
                        let (bt, bh) = legacy_tsdb_float_histogram(&legacy);
                        assert_eq!(at, bt, "round {round}");
                        assert_hist_bits_eq(&direct_dst, &bh);
                    }
                }
                5 => {
                    let a = direct.seek(i64::MAX);
                    let b = legacy.seek(i64::MAX);
                    assert_eq!(a, b);
                    if a != ValueType::Float && a != ValueType::None {
                        let at = direct.at_tsdb_float_histogram_into(&mut direct_dst);
                        let (bt, bh) = legacy_tsdb_float_histogram(&legacy);
                        assert_eq!(at, bt, "round {round}");
                        assert_hist_bits_eq(&direct_dst, &bh);
                    }
                }
                _ => {
                    let mut dst = [(0i64, 0.0); 5];
                    let mut st = [0i64; 5];
                    let mut dst2 = [(0i64, 0.0); 5];
                    let mut st2 = [0i64; 5];
                    let (an, av) = direct.next_float_batch_with_st(&mut dst, &mut st, i64::MAX);
                    let (bn, bv) = legacy.next_float_batch_with_st(&mut dst2, &mut st2, i64::MAX);
                    assert_eq!((an, av), (bn, bv));
                    assert_float_samples_bits_eq(&dst[..an], &dst2[..bn]);
                    assert_eq!(st[..an], st2[..bn]);
                    if av != ValueType::Float && av != ValueType::None {
                        let at = direct.at_tsdb_float_histogram_into(&mut direct_dst);
                        let (bt, bh) = legacy_tsdb_float_histogram(&legacy);
                        assert_eq!(at, bt, "round {round}");
                        assert_hist_bits_eq(&direct_dst, &bh);
                    }
                }
            }
        }
    }
}

#[test]
fn dst_capacity_is_reused_across_1000_samples() {
    let samples = (0..1_000)
        .map(|i| int_hist(i * 10, 0, PromHint::NotCounterReset))
        .collect();
    let mut it = ChainedSampleIterator::new(vec![child(samples)]);
    let mut dst = FloatHistogram::default();
    assert_ne!(it.next(), ValueType::None);
    it.at_tsdb_float_histogram_into(&mut dst);
    let ptr = dst.positive_buckets.as_ptr();
    for _ in 1..1_000 {
        assert_ne!(it.next(), ValueType::None);
        it.at_tsdb_float_histogram_into(&mut dst);
        assert_eq!(dst.positive_buckets.as_ptr(), ptr);
        assert_eq!(dst.positive_buckets, vec![2.0, 3.0, 4.0]);
    }
}

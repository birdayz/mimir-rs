//! Additional regression coverage for the 64-sample buffered `ChainedSampleIterator` path
//! (upstream Go reference: vendor/github.com/prometheus/prometheus/storage/merge.go
//! `chainSampleIterator`, `samplesIteratorHeap`).
//!
//! The scalar `next()`/`at()`/`seek()` implementation of the same iterator remains the oracle.
//! These cases pin composite-child tie-breaking, histogram tails, deferred errors and the
//! 64-sample refill boundary (upstream Go reference: vendor/github.com/prometheus/prometheus/
//! storage/merge.go `chainSampleIterator`).

use mimir_proto::compat::{CounterResetHint, PromFloatHistogram, PromHistogram};
use mimir_proto::cortexpb;
use mimir_storage::series::{ConcreteSeries, Labels, SamplePair, SeriesIterator, ValueType};

use super::{BufferedSample, BufferedSeriesIterator, ChainedSampleIterator};

fn float_samples(points: &[(i64, i64, f64)]) -> Vec<BufferedSample> {
    points
        .iter()
        .map(|&(t, st, value)| BufferedSample::Float { t, st, value })
        .collect()
}

fn int_hist(t: i64, st: i64, count: u64, hint: CounterResetHint) -> BufferedSample {
    BufferedSample::Histogram {
        t,
        st,
        histogram: PromHistogram {
            counter_reset_hint: hint as i32,
            count,
            sum: count as f64 + 0.5,
            ..Default::default()
        },
    }
}

fn float_hist(t: i64, st: i64, count: f64, hint: CounterResetHint) -> BufferedSample {
    BufferedSample::FloatHistogram {
        t,
        st,
        histogram: PromFloatHistogram {
            counter_reset_hint: hint as i32,
            count,
            sum: count + 0.25,
            ..Default::default()
        },
    }
}

/// Forces the scalar `next()`/`at()` path for every operation, so it can serve as the
/// literal upstream-Go-shaped oracle for the buffered implementation.
struct ScalarView<I>(I);

impl<I: SeriesIterator> SeriesIterator for ScalarView<I> {
    fn next(&mut self) -> mimir_storage::series::ValueType {
        self.0.next()
    }
    fn seek(&mut self, timestamp: i64) -> mimir_storage::series::ValueType {
        self.0.seek(timestamp)
    }
    fn at(&self) -> (i64, f64) {
        self.0.at()
    }
    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, mimir_storage::series::ValueType) {
        let mut n = 0;
        while n < dst.len() {
            let vt = self.0.next();
            if vt != mimir_storage::series::ValueType::Float {
                return (n, vt);
            }
            dst[n] = self.0.at();
            n += 1;
            if dst[n - 1].0 >= stop_after_t {
                break;
            }
        }
        (n, mimir_storage::series::ValueType::Float)
    }
    fn at_histogram(&self) -> (i64, PromHistogram) {
        self.0.at_histogram()
    }
    fn at_float_histogram(&self) -> (i64, PromFloatHistogram) {
        self.0.at_float_histogram()
    }
    fn at_t(&self) -> i64 {
        self.0.at_t()
    }
    fn at_st(&self) -> i64 {
        self.0.at_st()
    }
    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.0.err()
    }
}

impl Observed {
    fn float_tuple(&self) -> (i64, i64, u64) {
        match *self {
            Observed::Float { t, st, bits } => (t, st, bits),
            _ => panic!("not a float: {self:?}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Observed {
    None,
    Float {
        t: i64,
        st: i64,
        bits: u64,
    },
    Histogram {
        t: i64,
        st: i64,
        hint: i32,
        count: u64,
        sum_bits: u64,
    },
    FloatHistogram {
        t: i64,
        st: i64,
        hint: i32,
        count_bits: u64,
        sum_bits: u64,
    },
}

fn observe(it: &dyn SeriesIterator, vt: mimir_storage::series::ValueType) -> Observed {
    match vt {
        mimir_storage::series::ValueType::None => Observed::None,
        mimir_storage::series::ValueType::Float => {
            let (t, v) = it.at();
            assert_eq!(t, it.at_t());
            Observed::Float {
                t,
                st: it.at_st(),
                bits: v.to_bits(),
            }
        }
        mimir_storage::series::ValueType::Histogram => {
            let (t, h) = it.at_histogram();
            assert_eq!(t, it.at_t());
            Observed::Histogram {
                t,
                st: it.at_st(),
                hint: h.counter_reset_hint,
                count: h.count,
                sum_bits: h.sum.to_bits(),
            }
        }
        mimir_storage::series::ValueType::FloatHistogram => {
            let (t, h) = it.at_float_histogram();
            assert_eq!(t, it.at_t());
            Observed::FloatHistogram {
                t,
                st: it.at_st(),
                hint: h.counter_reset_hint,
                count_bits: h.count.to_bits(),
                sum_bits: h.sum.to_bits(),
            }
        }
    }
}

fn boxed(sources: &[Vec<BufferedSample>]) -> Vec<Box<dyn SeriesIterator>> {
    sources
        .iter()
        .map(|samples| {
            Box::new(BufferedSeriesIterator {
                samples: samples.clone(),
                pos: 0,
                current: None,
                err: None,
            }) as Box<dyn SeriesIterator>
        })
        .collect()
}

/// Literal scalar replay: always uses `next()`, never `next_float_batch`.
struct StickyFailAfter {
    inner: BufferedSeriesIterator,
    remaining: usize,
    last_valid_t: i64,
    fail_on_seek: bool,
}

impl SeriesIterator for StickyFailAfter {
    fn supports_float_prefetch(&self) -> bool {
        true
    }

    fn next(&mut self) -> ValueType {
        if self.remaining == 0 {
            self.inner.err = Some("boom".to_string());
            self.inner.current = None;
            return ValueType::None;
        }
        self.remaining -= 1;
        self.inner.next()
    }

    fn seek(&mut self, timestamp: i64) -> ValueType {
        if self.fail_on_seek && timestamp > self.last_valid_t {
            self.inner.err = Some("boom".to_string());
            self.inner.current = None;
            return ValueType::None;
        }
        self.inner.seek(timestamp)
    }

    fn at(&self) -> (i64, f64) {
        self.inner.at()
    }
    fn at_histogram(&self) -> (i64, PromHistogram) {
        self.inner.at_histogram()
    }
    fn at_float_histogram(&self) -> (i64, PromFloatHistogram) {
        self.inner.at_float_histogram()
    }
    fn at_t(&self) -> i64 {
        self.inner.at_t()
    }
    fn at_st(&self) -> i64 {
        self.inner.at_st()
    }
    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.inner.err()
    }
}

fn histogram_source(samples: Vec<BufferedSample>) -> Box<dyn SeriesIterator> {
    Box::new(BufferedSeriesIterator {
        samples,
        pos: 0,
        current: None,
        err: None,
    })
}

fn int_histogram_proto(
    t: i64,
    count: u64,
    hint: cortexpb::histogram::ResetHint,
) -> cortexpb::Histogram {
    cortexpb::Histogram {
        count: Some(cortexpb::histogram::Count::CountInt(count)),
        sum: count as f64 + 0.5,
        schema: 1,
        positive_spans: vec![cortexpb::BucketSpan {
            offset: 0,
            length: 1,
        }],
        positive_deltas: vec![1],
        reset_hint: hint as i32,
        timestamp: t,
        ..Default::default()
    }
}

#[test]
fn concrete_histogram_head_survives_scalar_merge_reinsert_and_seek() {
    use cortexpb::histogram::ResetHint;

    // Source 1 starts with a histogram, so the scalar merge must not call its float accessor
    // while initializing the heap, popping it, or rebuilding the heap after seek().
    let source1 = ConcreteSeries::new(
        Labels::empty(),
        vec![SamplePair::new(3, 30.0), SamplePair::new(6, 50.0)],
        vec![
            int_histogram_proto(1, 10, ResetHint::No),
            int_histogram_proto(5, 40, ResetHint::No),
        ],
    );
    let make = || {
        vec![
            histogram_source(float_samples(&[(2, 2, 2.0), (4, 4, 4.0)])),
            Box::new(mimir_storage::series::ConcreteSeriesIterator::new(
                source1.clone(),
            )),
        ]
    };

    let mut chain = ChainedSampleIterator::new(make());
    let mut observed = Vec::new();
    for _ in 0..6 {
        let vt = chain.next();
        if vt == ValueType::None {
            break;
        }
        observed.push(observe(&chain, vt));
    }
    assert!(matches!(observed[0], Observed::Histogram { t: 1, .. }));
    assert!(observed
        .iter()
        .any(|sample| matches!(sample, Observed::Histogram { t: 5, .. })));

    // Seek onto the histogram head and through the source-1 histogram tail.
    let mut chain = ChainedSampleIterator::new(make());
    let vt = chain.seek(1);
    assert_eq!(vt, ValueType::Histogram);
    assert_eq!(chain.at_histogram().0, 1);
    let vt = chain.seek(3);
    assert_eq!(vt, ValueType::Float);
    assert_eq!(chain.at(), (3, 30.0));
    let vt = chain.seek(4);
    assert_eq!(vt, ValueType::Float);
    assert_eq!(chain.at(), (4, 4.0));
    assert_eq!(chain.seek(6), ValueType::Float);
    assert_eq!(chain.at(), (6, 50.0));
    assert_eq!(chain.seek(7), ValueType::None);
    assert!(chain.err().is_none());

    // Keep source 1 at the histogram head, then force a batch-to-scalar handoff too.
    let mut chain = ChainedSampleIterator::new(make());
    let mut dst = [(0, 0.0); 1];
    let (n, vt) = chain.next_float_batch(&mut dst, i64::MAX);
    assert_eq!((n, vt), (0, ValueType::Histogram));
    assert_eq!(chain.at_histogram().0, 1);
}

#[test]
fn seek_retains_float_head_and_pending_histogram_for_both_histogram_encodings() {
    use cortexpb::histogram::ResetHint;
    use CounterResetHint::*;

    let cases = [
        (
            "integer",
            int_hist(11, 110, 7, CounterReset),
            int_histogram_proto(20, 9, ResetHint::Yes),
        ),
        (
            "float",
            float_hist(11, 111, 8.0, NotCounterReset),
            cortexpb::Histogram {
                count: Some(cortexpb::histogram::Count::CountFloat(10.0)),
                ..int_histogram_proto(20, 10, ResetHint::No)
            },
        ),
    ];

    for (name, b_hist, concrete_hist) in cases {
        let sources = vec![
            float_samples(&[(1, 1, 1.0), (2, 2, 2.0)]),
            vec![
                BufferedSample::Float {
                    t: 10,
                    st: 100,
                    value: 10.0,
                },
                b_hist.clone(),
            ],
        ];
        let mut chain = ChainedSampleIterator::new(boxed(&sources));
        let mut dst = [(0, 0.0)];
        let (n, vt) = chain.next_float_batch(&mut dst, i64::MAX);
        assert_eq!((n, vt), (1, ValueType::Float), "{name} initial batch");
        assert_eq!(dst[0], (1, 1.0));
        assert_eq!(chain.seek(2), ValueType::Float, "{name} seek type");
        assert_eq!(chain.at(), (2, 2.0), "{name} seek winner");

        let mut tail = Vec::new();
        let mut eof = false;
        for _ in 0..4 {
            let mut st_buf = [0i64; 1];
            let (n, vt) = chain.next_float_batch_with_st(&mut dst, &mut st_buf, i64::MAX);
            for i in 0..n {
                let (t, v) = dst[i];
                tail.push(Observed::Float {
                    t,
                    st: st_buf[i],
                    bits: v.to_bits(),
                });
            }
            if vt == ValueType::None {
                eof = true;
                break;
            }
            if vt != ValueType::Float {
                tail.push(observe(&chain, vt));
            }
            assert!(n > 0 || vt != ValueType::Float, "{name} no progress");
        }
        assert!(eof, "{name} missing EOF");
        let expected_tail = match &b_hist {
            BufferedSample::Histogram { t, st, histogram } => vec![
                Observed::Float {
                    t: 10,
                    st: 100,
                    bits: 10.0f64.to_bits(),
                },
                Observed::Histogram {
                    t: *t,
                    st: *st,
                    hint: histogram.counter_reset_hint,
                    count: histogram.count,
                    sum_bits: histogram.sum.to_bits(),
                },
            ],
            BufferedSample::FloatHistogram { t, st, histogram } => vec![
                Observed::Float {
                    t: 10,
                    st: 100,
                    bits: 10.0f64.to_bits(),
                },
                Observed::FloatHistogram {
                    t: *t,
                    st: *st,
                    hint: histogram.counter_reset_hint,
                    count_bits: histogram.count.to_bits(),
                    sum_bits: histogram.sum.to_bits(),
                },
            ],
            _ => unreachable!(),
        };
        assert_eq!(tail, expected_tail, "{name} pending histogram tail");

        // A concrete source exercises the scalar accessors on the same sequence.
        let mut chain = ChainedSampleIterator::new(vec![
            histogram_source(float_samples(&[(1, 1, 1.0), (2, 2, 2.0)])),
            Box::new(mimir_storage::series::ConcreteSeriesIterator::new(
                ConcreteSeries::new(
                    Labels::empty(),
                    vec![SamplePair::new(10, 10.0)],
                    vec![concrete_hist],
                ),
            )),
        ]);
        let (n, vt) = chain.next_float_batch(&mut dst, i64::MAX);
        assert_eq!((n, vt), (1, ValueType::Float), "{name} concrete batch");
        assert_eq!(chain.seek(2), ValueType::Float, "{name} concrete seek");
        assert_eq!(chain.at(), (2, 2.0));
        assert_eq!(chain.next(), ValueType::Float, "{name} concrete float tail");
        assert_eq!(chain.at(), (10, 10.0));
        let vt = chain.next();
        match &b_hist {
            BufferedSample::Histogram { .. } => assert_eq!(vt, ValueType::Histogram),
            BufferedSample::FloatHistogram { .. } => {
                assert_eq!(vt, ValueType::FloatHistogram)
            }
            _ => unreachable!(),
        }
        assert_eq!(chain.at_t(), 20, "{name} concrete histogram tail");
    }
}

#[test]
fn nested_chain_tie_break_matches_scalar_through_next_float_batch_and_seek() {
    // Inner replicas tie at t=2 with different values. Go's heap leaves the waiting replica
    // as the winner (21), while a sequential outer scan must not invent a different winner.
    let inner = || {
        Box::new(ChainedSampleIterator::new(vec![
            histogram_source(float_samples(&[(1, 1, 1.0), (2, 2, 20.0)])),
            histogram_source(float_samples(&[(2, 12, 21.0)])),
        ])) as Box<dyn SeriesIterator>
    };
    let outer_sources = || {
        vec![
            inner(),
            histogram_source(float_samples(&[(3, 3, 30.0), (4, 4, 40.0)])),
        ]
    };

    let mut scalar = ScalarView(ChainedSampleIterator::new(outer_sources()));
    let mut scalar_got = Vec::new();
    let mut eof = false;
    for _ in 0..8 {
        let vt = scalar.next();
        if vt == ValueType::None {
            eof = true;
            break;
        }
        scalar_got.push(observe(&scalar, vt));
    }
    assert!(eof);
    assert_eq!(
        scalar_got,
        vec![
            Observed::Float {
                t: 1,
                st: 1,
                bits: 1.0f64.to_bits()
            },
            Observed::Float {
                t: 2,
                st: 12,
                bits: 21.0f64.to_bits()
            },
            Observed::Float {
                t: 3,
                st: 3,
                bits: 30.0f64.to_bits()
            },
            Observed::Float {
                t: 4,
                st: 4,
                bits: 40.0f64.to_bits()
            },
        ]
    );

    let mut buffered = ChainedSampleIterator::new(outer_sources());
    let mut dst = [(0, 0.0); 1];
    let mut st = [0; 1];
    let mut got = Vec::new();
    for _ in 0..5 {
        let (n, vt) = buffered.next_float_batch_with_st(&mut dst, &mut st, i64::MAX);
        for i in 0..n {
            got.push(Observed::Float {
                t: dst[i].0,
                st: st[i],
                bits: dst[i].1.to_bits(),
            });
        }
        if vt == ValueType::None {
            break;
        }
        assert!(n > 0 || vt != ValueType::Float);
    }
    assert_eq!(got, scalar_got);

    let mut buffered = ChainedSampleIterator::new(outer_sources());
    let mut scalar = ScalarView(ChainedSampleIterator::new(outer_sources()));
    let mut dst = [(0, 0.0); 1];
    let (n, vt) = buffered.next_float_batch(&mut dst, i64::MAX);
    assert_eq!((n, vt), (1, ValueType::Float));
    assert_eq!(dst[0], (1, 1.0));
    let mut scalar_dst = [(0, 0.0); 1];
    let (n, vt) = scalar.next_float_batch(&mut scalar_dst, i64::MAX);
    assert_eq!((n, vt), (1, ValueType::Float));
    assert_eq!(scalar_dst[0], (1, 1.0));
    let (bvt, svt) = (buffered.seek(2), scalar.seek(2));
    assert_eq!(bvt, svt);
    assert_eq!(bvt, ValueType::Float);
    assert_eq!(observe(&buffered, bvt), observe(&scalar, svt));
    assert_eq!(
        observe(&buffered, bvt).float_tuple(),
        (2, 2, 20.0f64.to_bits())
    );
    assert_eq!(buffered.next(), scalar.next());
    assert_eq!(
        observe(&buffered, ValueType::Float),
        observe(&scalar, ValueType::Float)
    );
}

#[test]
fn deferred_error_seek_within_past_and_stop_resume_are_exact() {
    let make = || {
        let failing = Box::new(StickyFailAfter {
            inner: BufferedSeriesIterator {
                samples: float_samples(&[(1, 1, 1.0), (2, 2, 2.0), (3, 3, 3.0)]),
                pos: 0,
                current: None,
                err: None,
            },
            remaining: 3,
            last_valid_t: 3,
            fail_on_seek: true,
        }) as Box<dyn SeriesIterator>;
        let healthy = histogram_source(float_samples(&[(10, 10, 10.0)]));
        ChainedSampleIterator::new(vec![failing, healthy])
    };

    // Seek within the valid prefix before the error is logically reachable.
    let mut chain = make();
    let mut dst = [(0, 0.0); 1];
    let (n, vt) = chain.next_float_batch(&mut dst, i64::MAX);
    assert_eq!((n, vt), (1, ValueType::Float));
    assert_eq!(dst[0], (1, 1.0));
    assert_eq!(chain.seek(2), ValueType::Float);
    assert_eq!(chain.at(), (2, 2.0));
    assert!(chain.err().is_none());

    // Seek past the prefetched valid prefix: the sticky error becomes visible, not a fake EOF.
    assert_eq!(chain.seek(9), ValueType::None);
    assert_eq!(chain.err().map(|e| e.to_string()).as_deref(), Some("boom"));
    assert_eq!(chain.seek(10), ValueType::None);

    // Stop on the final valid float, then resume. The error must appear exactly once.
    let mut chain = make();
    let (n, vt) = chain.next_float_batch(&mut dst, 3);
    assert_eq!((n, vt), (1, ValueType::Float));
    assert_eq!(dst[0], (1, 1.0));
    let mut stopped = dst[0];
    for _ in 0..4 {
        let (n, vt) = chain.next_float_batch(&mut dst, 3);
        if n > 0 {
            stopped = dst[n - 1];
        }
        if vt != ValueType::Float {
            break;
        }
        assert!(n > 0);
        if stopped.0 >= 3 {
            break;
        }
    }
    assert_eq!(stopped, (3, 3.0));
    assert!(chain.err().is_none());
    let (n, vt) = chain.next_float_batch(&mut dst, i64::MAX);
    assert_eq!((n, vt), (0, ValueType::None));
    assert_eq!(chain.err().map(|e| e.to_string()).as_deref(), Some("boom"));
    assert_eq!(chain.next(), ValueType::None);
    assert_eq!(chain.err().map(|e| e.to_string()).as_deref(), Some("boom"));
}

#[test]
fn refill_200_samples_checks_full_tuples_and_seek_across_64_sample_boundary() {
    let mk = |offset: i64| -> Vec<BufferedSample> {
        (0..200)
            .map(|i| BufferedSample::Float {
                t: i * 10 + offset,
                st: 1_000 + i,
                value: (i as f64) * 1.25 + offset as f64,
            })
            .collect()
    };
    let sources = vec![mk(0), mk(1), mk(2)];
    let mut expected: Vec<(i64, i64, u64)> = Vec::new();
    for offset in 0..3 {
        for i in 0..200i64 {
            expected.push((
                i * 10 + offset,
                1_000 + i,
                (i as f64 * 1.25 + offset as f64).to_bits(),
            ));
        }
    }
    expected.sort_by_key(|sample| sample.0);
    assert_eq!(expected.len(), 600);
    assert_eq!(expected[63], (210, 1_021, (21.0f64 * 1.25).to_bits()));

    let mut chain = ChainedSampleIterator::new(boxed(&sources));
    let mut dst = [(0, 0.0); 200];
    let mut st = [0; 200];
    let mut got: Vec<(i64, i64, u64)> = Vec::new();
    let mut eof = false;
    for _ in 0..=expected.len() + 2 {
        let before = got.len();
        let (n, vt) = chain.next_float_batch_with_st(&mut dst, &mut st, i64::MAX);
        got.extend((0..n).map(|i| (dst[i].0, st[i], dst[i].1.to_bits())));
        assert!(got.len() > before || vt != ValueType::Float);
        if vt == ValueType::None {
            eof = true;
            break;
        }
    }
    assert!(eof, "200-sample refill drain never reached EOF");
    assert_eq!(got, expected);

    // Walk the exact 64-sample read-ahead boundary with a scalar handoff and a forward seek.
    let mut chain = ChainedSampleIterator::new(boxed(&sources));
    let mut dst = [(0, 0.0); 64];
    let mut st = [0; 64];
    let (n, vt) = chain.next_float_batch_with_st(&mut dst, &mut st, i64::MAX);
    assert_eq!((n, vt), (64, ValueType::Float));
    assert_eq!((dst[63].0, st[63]), (210, 1_021));
    assert_eq!(chain.at(), (210, 21.0 * 1.25));
    assert_eq!(chain.at_st(), 1_021);
    assert_eq!(chain.next(), ValueType::Float);
    assert_eq!(chain.at(), (211, 21.0 * 1.25 + 1.0));
    assert_eq!(chain.at_st(), 1_021);
    assert_eq!(chain.seek(700), ValueType::Float);
    assert_eq!(chain.at(), (700, 70.0 * 1.25));
    assert_eq!(chain.at_st(), 1_070);
    let (n, vt) = chain.next_float_batch_with_st(&mut dst, &mut st, i64::MAX);
    assert_eq!(vt, ValueType::Float);
    assert!(n > 0);
    assert_eq!((dst[0].0, st[0]), (701, 1_070));
    assert_eq!(dst[0].1.to_bits(), (70.0f64 * 1.25 + 1.0).to_bits());
}

#[test]
fn single_source_batch_zeroes_xor2_st_and_handles_empty_destination() {
    use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
    use mimir_storage::chunk::Encoding;

    let build = |samples: &[(i64, i64, f64)]| {
        let mut chunk = mimir_tsdb::chunkenc::Xor2Chunk::new();
        {
            let mut app = chunk.appender().unwrap();
            for &(st, t, v) in samples {
                app.append(st, t, v).unwrap();
            }
        }
        let data =
            new_from_encoding_id_and_bytes(Encoding::PrometheusXor2Chunk as u8, chunk.as_bytes())
                .unwrap();
        super::super::batch::new_chunk_merge_iterator_owned(
            Labels::empty(),
            vec![super::super::batch::ChunkSlice::new(
                samples.first().unwrap().1,
                samples.last().unwrap().1,
                data,
            )],
        )
    };
    let mut chain = ChainedSampleIterator::new(vec![build(&[
        (100, 1_000, 1.0),
        (200, 2_000, 2.0),
        (300, 3_000, 3.0),
    ])]);
    let mut dst = [(0, 0.0); 3];
    let mut st = [0; 3];
    assert_eq!(
        chain.next_float_batch_with_st(&mut dst, &mut st, i64::MAX),
        (3, ValueType::Float)
    );
    assert_eq!(dst, [(1_000, 1.0), (2_000, 2.0), (3_000, 3.0)]);
    assert_eq!(st, [0, 0, 0]);
    assert_eq!(
        chain.next_float_batch_with_st(&mut dst, &mut st, i64::MAX),
        (0, ValueType::None)
    );

    let mut chain = ChainedSampleIterator::new(vec![build(&[(100, 1_000, 1.0)])]);
    let mut empty = [];
    let mut empty_st = [];
    let before = (chain.at_t(), chain.at_st());
    assert_eq!(
        chain.next_float_batch_with_st(&mut empty, &mut empty_st, i64::MAX),
        (0, ValueType::Float)
    );
    assert_eq!((chain.at_t(), chain.at_st()), before);
    assert_eq!(
        chain.next_float_batch(&mut empty, i64::MAX),
        (0, ValueType::Float)
    );
    assert_eq!((chain.at_t(), chain.at_st()), before);
}

fn collect_float_batch(
    it: &mut dyn SeriesIterator,
    dst: &mut [(i64, f64)],
    st: &mut [i64],
) -> (Vec<Observed>, ValueType) {
    let (n, vt) = it.next_float_batch_with_st(dst, st, i64::MAX);
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        out.push(Observed::Float {
            t: dst[i].0,
            st: st[i],
            bits: dst[i].1.to_bits(),
        });
    }
    (out, vt)
}

#[test]
fn nan_stale_nan_and_negative_timestamps_match_scalar_merge_bit_for_bit() {
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);
    assert_eq!(stale.to_bits(), 0x7ff0_0000_0000_0002);
    let cases: Vec<Vec<Vec<BufferedSample>>> = vec![
        vec![
            float_samples(&[
                (-5_000, 50, f64::NAN),
                (-1_000, 51, stale),
                (0, 52, 1.5),
                (1_000, 53, 2.5),
            ]),
            float_samples(&[
                (-5_000, 60, -0.0),
                (-1_000, 61, f64::NAN),
                (0, 62, stale),
                (1_000, 63, -2.5),
            ]),
        ],
        vec![
            float_samples(&[
                (-5_000, 70, stale),
                (-1_000, 71, -1.25),
                (1_000, 72, f64::NAN),
            ]),
            float_samples(&[(-5_000, 80, 3.5), (0, 81, f64::NAN), (1_000, 82, stale)]),
            float_samples(&[(-1_000, 90, f64::NAN), (0, 91, -4.5), (1_000, 92, stale)]),
        ],
    ];

    for (case_idx, sources) in cases.iter().enumerate() {
        let mut scalar = ScalarView(ChainedSampleIterator::new(boxed(sources)));
        let mut buffered = ChainedSampleIterator::new(boxed(sources));
        let mut scalar_got = Vec::new();
        let mut buffered_got = Vec::new();
        let mut dst = [(0_i64, 0.0_f64); 3];
        let mut st = [0_i64; 3];
        let mut scalar_eof = false;
        let mut buffered_eof = false;
        for _ in 0..16 {
            let (mut got, vt) = collect_float_batch(&mut scalar, &mut dst, &mut st);
            scalar_got.append(&mut got);
            if vt == ValueType::None {
                scalar_eof = true;
                break;
            }
        }
        for _ in 0..16 {
            let (mut got, vt) = collect_float_batch(&mut buffered, &mut dst, &mut st);
            buffered_got.append(&mut got);
            if vt == ValueType::None {
                buffered_eof = true;
                break;
            }
        }
        assert!(scalar_eof, "case {case_idx} scalar drain did not reach EOF");
        assert!(
            buffered_eof,
            "case {case_idx} buffered drain did not reach EOF"
        );
        assert!(scalar.err().is_none());
        assert!(buffered.err().is_none());
        assert_eq!(buffered_got, scalar_got, "case {case_idx} sequential drain");
        assert!(
            buffered_got
                .iter()
                .any(|sample| matches!(sample, Observed::Float { bits, .. } if *bits == f64::NAN.to_bits())),
            "case {case_idx} missing f64::NAN payload"
        );
        assert!(
            buffered_got
                .iter()
                .any(|sample| matches!(sample, Observed::Float { bits, .. } if *bits == 0x7ff0_0000_0000_0002)),
            "case {case_idx} missing stale NaN payload"
        );
        assert!(buffered_got
            .iter()
            .any(|sample| matches!(sample, Observed::Float { t, .. } if *t < 0)));

        for &target in &[-6_000, -5_000, -4_999, -1_000, -999, 0, 1, 1_000, 1_001] {
            let mut scalar = ScalarView(ChainedSampleIterator::new(boxed(sources)));
            let mut buffered = ChainedSampleIterator::new(boxed(sources));
            let svt = scalar.seek(target);
            let bvt = buffered.seek(target);
            assert_eq!(bvt, svt, "case {case_idx} seek({target}) type");
            assert_eq!(
                observe(&buffered, bvt),
                observe(&scalar, svt),
                "case {case_idx} fresh seek({target})"
            );
        }

        // Seek after buffered reads, while the 64-sample prefetch is live. Advance both
        // iterators to the same logical position first: the scalar step produces one sample,
        // so the buffered batch must be capped to one as well.
        let mut scalar = ScalarView(ChainedSampleIterator::new(boxed(sources)));
        let mut buffered = ChainedSampleIterator::new(boxed(sources));
        let mut buffered_dst = [(0_i64, 0.0_f64); 1];
        assert_eq!(scalar.next(), ValueType::Float);
        let (n, _) = buffered.next_float_batch(&mut buffered_dst, i64::MAX);
        assert_eq!(n, 1);
        assert_eq!(buffered.at_t(), scalar.at_t());
        for &target in &[-1_000, 0, 1_000] {
            let svt = scalar.seek(target);
            let bvt = buffered.seek(target);
            assert_eq!(bvt, svt, "case {case_idx} live seek({target}) type");
            assert_eq!(
                observe(&buffered, bvt),
                observe(&scalar, svt),
                "case {case_idx} live seek({target})"
            );
            assert_eq!(scalar.next(), buffered.next());
        }
    }
}

#[test]
fn short_st_buffers_are_bounded_and_leave_cursor_unchanged() {
    let sources = vec![float_samples(&[(1, 11, 1.0), (2, 22, 2.0)])];
    let mut chain = ChainedSampleIterator::new(boxed(&sources));
    let mut dst = [(0, 0.0); 4];
    let mut short = [777; 1];
    let (n, vt) = chain.next_float_batch_with_st(&mut dst, &mut short, i64::MAX);
    assert_eq!(n, 1);
    assert_eq!(dst[0], (1, 1.0));
    assert_eq!(short[0], 11);
    assert_eq!(dst[1..], [(0, 0.0), (0, 0.0), (0, 0.0)]);
    assert_eq!(chain.at_t(), 1);
    assert_eq!(vt, ValueType::Float);

    let mut empty: [i64; 0] = [];
    let before = chain.at();
    let (n, vt) = chain.next_float_batch_with_st(&mut dst, &mut empty, i64::MAX);
    assert_eq!((n, vt), (0, ValueType::Float));
    assert_eq!(chain.at(), before);

    let mut long = [777; 5];
    let (n, vt) = chain.next_float_batch_with_st(&mut dst, &mut long, i64::MAX);
    assert_eq!(n, 1);
    assert_eq!(vt, ValueType::None);
    assert_eq!((dst[0], long[0]), ((2, 2.0), 22));
    assert_eq!(long[1..], [777, 777, 777, 777]);
}

#[test]
fn nested_chain_randomized_fuzz_matches_scalar_view_across_batches_seeks_hists_and_errors() {
    use CounterResetHint::*;

    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            (self.next() >> 16) % n
        }
    }

    fn gen_leaf(rng: &mut Lcg, with_err: bool) -> Box<dyn SeriesIterator> {
        let len = rng.below(18) as usize;
        let mut t = rng.below(6) as i64;
        let mut samples = Vec::with_capacity(len);
        for i in 0..len {
            t += rng.below(4) as i64; // allows duplicate timestamps for dedup/tie-break testing
            let st = t - rng.below(5) as i64;
            let sample = match rng.below(10) {
                0 => int_hist(t, st, (i as u64) + 1, NotCounterReset),
                1 => float_hist(t, st, (i as f64) + 1.5, CounterReset),
                _ => BufferedSample::Float {
                    t,
                    st,
                    value: (i as f64) + rng.below(5) as f64,
                },
            };
            samples.push(sample);
        }
        if with_err {
            let valid_n = if samples.is_empty() {
                0
            } else {
                rng.below(samples.len() as u64) as usize
            };
            let last_t = valid_n
                .checked_sub(1)
                .map_or(i64::MIN, |idx| match &samples[idx] {
                    BufferedSample::Float { t, .. }
                    | BufferedSample::Histogram { t, .. }
                    | BufferedSample::FloatHistogram { t, .. } => *t,
                });
            return Box::new(StickyFailAfter {
                inner: BufferedSeriesIterator {
                    samples,
                    pos: 0,
                    current: None,
                    err: None,
                },
                remaining: valid_n,
                last_valid_t: last_t,
                fail_on_seek: true,
            });
        }
        histogram_source(samples)
    }

    let mut rng = Lcg(0x5eed_c0de_2026_0902);
    let rounds = if cfg!(miri) { 12 } else { 400 };

    for round in 0..rounds {
        let seed = rng.next();
        let make_outer = |s: u64| {
            let mut r = Lcg(s);
            let inner_cnt = 1 + r.below(3) as usize;
            let mut outer_its: Vec<Box<dyn SeriesIterator>> = Vec::with_capacity(inner_cnt + 1);
            for _ in 0..inner_cnt {
                let leaf_cnt = 1 + r.below(3) as usize;
                let leaves: Vec<Box<dyn SeriesIterator>> = (0..leaf_cnt)
                    .map(|l_idx| gen_leaf(&mut r, round % 7 == 0 && l_idx == 0))
                    .collect();
                outer_its.push(Box::new(ChainedSampleIterator::new(leaves)));
            }
            if r.below(2) == 0 {
                outer_its.push(gen_leaf(&mut r, false));
            }
            ChainedSampleIterator::new(outer_its)
        };

        let mut fast = make_outer(seed);
        let mut scalar = ScalarView(make_outer(seed));

        for step in 0..32 {
            let op = rng.below(5);
            match op {
                0 => {
                    let target = rng.below(45) as i64 - 2;
                    let fvt = fast.seek(target);
                    let svt = scalar.seek(target);
                    assert_eq!(fvt, svt, "round {round} step {step} seek({target}) vt");
                    if fvt != ValueType::None {
                        assert_eq!(
                            observe(&fast, fvt),
                            observe(&scalar, svt),
                            "round {round} step {step} seek({target}) obs"
                        );
                    }
                }
                1 | 2 => {
                    let len = 1 + rng.below(10) as usize;
                    let stop = rng.below(50) as i64 - 2;
                    let with_st = op == 1;
                    let mut f_buf = vec![(0, 0.0); len];
                    let mut s_buf = vec![(0, 0.0); len];
                    let mut f_st = vec![0i64; len];
                    let mut s_st = vec![0i64; len];
                    let (fn_, fvt) = if with_st {
                        fast.next_float_batch_with_st(&mut f_buf, &mut f_st, stop)
                    } else {
                        fast.next_float_batch(&mut f_buf, stop)
                    };
                    let (sn, svt) = if with_st {
                        scalar.next_float_batch_with_st(&mut s_buf, &mut s_st, stop)
                    } else {
                        scalar.next_float_batch(&mut s_buf, stop)
                    };
                    assert_eq!(
                        (fn_, fvt),
                        (sn, svt),
                        "round {round} step {step} batch shape (with_st={with_st})"
                    );
                    for i in 0..fn_ {
                        assert_eq!(
                            (f_buf[i].0, f_buf[i].1.to_bits()),
                            (s_buf[i].0, s_buf[i].1.to_bits()),
                            "round {round} step {step} batch[{i}]"
                        );
                        if with_st {
                            assert_eq!(f_st[i], s_st[i], "round {round} step {step} batch_st[{i}]");
                        }
                    }
                    if fvt != ValueType::None {
                        assert_eq!(
                            observe(&fast, fvt),
                            observe(&scalar, svt),
                            "round {round} step {step} batch tail"
                        );
                    }
                }
                _ => {
                    let fvt = fast.next();
                    let svt = scalar.next();
                    assert_eq!(fvt, svt, "round {round} step {step} next vt");
                    if fvt != ValueType::None {
                        assert_eq!(
                            observe(&fast, fvt),
                            observe(&scalar, svt),
                            "round {round} step {step} next obs"
                        );
                    }
                }
            }
            assert_eq!(
                fast.err().map(|e| e.to_string()),
                scalar.err().map(|e| e.to_string()),
                "round {round} step {step} err"
            );
        }
    }
}

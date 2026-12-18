//! Rust-only parity coverage for the 64-sample buffered `ChainedSampleIterator` path
//! (upstream Go reference: vendor/github.com/prometheus/prometheus/storage/merge.go
//! `chainSampleIterator`, `samplesIteratorHeap`).
//!
//! The scalar `next()`/`at()`/`seek()` implementation of the same iterator is the oracle:
//! every test compares buffered batches against literal scalar iteration, including timestamp
//! ties, mixed float/histogram streams, start timestamps, deferred errors, stop/resume and
//! interleaved cursor movement.

use std::sync::{Arc, Mutex};

use mimir_proto::compat::{CounterResetHint, PromFloatHistogram, PromHistogram};
use mimir_storage::series::SeriesIterator;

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
    fn err(&self) -> Option<String> {
        self.0.err()
    }
}

fn scalar_view(sources: &[Vec<BufferedSample>]) -> ScalarView<ChainedSampleIterator> {
    ScalarView(ChainedSampleIterator::new(boxed(sources)))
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

fn sample_budget(sources: &[Vec<BufferedSample>]) -> usize {
    sources.iter().map(Vec::len).sum::<usize>() + 1
}

/// Literal scalar replay: always uses `next()`, never `next_float_batch`.
fn scalar_trace(sources: &[Vec<BufferedSample>]) -> Vec<Observed> {
    let mut it = ChainedSampleIterator::new(boxed(sources));
    let mut out = Vec::new();
    let mut terminated = false;
    for _ in 0..sample_budget(sources) {
        let vt = it.next();
        if vt == mimir_storage::series::ValueType::None {
            terminated = true;
            break;
        }
        out.push(observe(&it, vt));
    }
    assert!(terminated, "scalar drain did not reach EOF");
    out
}

fn buffered_trace(sources: &[Vec<BufferedSample>], cap: usize) -> Vec<Observed> {
    let mut it = ChainedSampleIterator::new(boxed(sources));
    let mut out = Vec::new();
    let mut dst = vec![(0i64, 0.0f64); cap];
    let mut st_dst = vec![0i64; cap];
    let mut terminated = false;
    for _ in 0..sample_budget(sources) {
        let before = out.len();
        let (n, vt) = it.next_float_batch_with_st(&mut dst, &mut st_dst, i64::MAX);
        for i in 0..n {
            out.push(Observed::Float {
                t: dst[i].0,
                st: st_dst[i],
                bits: dst[i].1.to_bits(),
            });
        }
        assert!(
            out.len() > before || vt != mimir_storage::series::ValueType::Float,
            "non-terminal batch made no progress"
        );
        if vt == mimir_storage::series::ValueType::None {
            terminated = true;
            break;
        }
        if vt != mimir_storage::series::ValueType::Float {
            out.push(observe(&it, vt));
        }
    }
    assert!(terminated, "buffered drain did not reach EOF");
    assert!(it.err().is_none());
    out
}

fn observed_floats(samples: &[(i64, i64, f64)]) -> Vec<Observed> {
    samples
        .iter()
        .map(|&(t, st, value)| Observed::Float {
            t,
            st,
            bits: value.to_bits(),
        })
        .collect()
}

#[test]
fn equal_timestamp_ties_match_scalar_for_two_and_three_sources() {
    let cases: Vec<Vec<Vec<BufferedSample>>> = vec![
        vec![
            float_samples(&[(1, 0, 10.0), (2, 0, 20.0), (3, 0, 30.0), (4, 0, 40.0)]),
            float_samples(&[(1, 0, 11.0), (2, 0, 21.0), (3, 0, 31.0), (5, 0, 51.0)]),
        ],
        vec![
            float_samples(&[(1, 0, 100.0), (2, 0, 200.0), (3, 0, 300.0)]),
            float_samples(&[(1, 0, 101.0), (2, 0, 201.0), (4, 0, 401.0)]),
            float_samples(&[(1, 0, 102.0), (3, 0, 302.0), (4, 0, 402.0)]),
        ],
        vec![
            float_samples(&[(1, 11, 1.0), (2, 12, 2.0), (3, 13, 3.0)]),
            float_samples(&[(1, 21, 4.0), (2, 22, 5.0), (3, 23, 6.0)]),
            float_samples(&[(1, 31, 7.0), (2, 32, 8.0), (3, 33, 9.0)]),
        ],
    ];
    // Winner tuples pinned from Go Prometheus chainSampleIterator tie-breaking, independent of
    // the scalar oracle above.
    let pinned_winners: [&[(i64, i64, f64)]; 3] = [
        &[
            (1, 0, 11.0),
            (2, 0, 21.0),
            (3, 0, 31.0),
            (4, 0, 40.0),
            (5, 0, 51.0),
        ],
        &[(1, 0, 101.0), (2, 0, 200.0), (3, 0, 300.0), (4, 0, 401.0)],
        &[(1, 21, 4.0), (2, 12, 2.0), (3, 33, 9.0)],
    ];
    for (case_idx, sources) in cases.iter().enumerate() {
        let want = scalar_trace(sources);
        for cap in [1usize, 2, 3, 8, 64, 128] {
            let got = buffered_trace(sources, cap);
            assert_eq!(got, want, "case {case_idx} cap {cap}");
            assert_eq!(
                got,
                observed_floats(pinned_winners[case_idx]),
                "case {case_idx} cap {cap} Go winner"
            );
        }
    }
}

#[test]
fn mixed_float_and_histograms_match_scalar_with_counter_reset_downgrade() {
    use CounterResetHint::*;
    let sources = vec![
        vec![
            BufferedSample::Float {
                t: 1,
                st: 10,
                value: 1.0,
            },
            int_hist(2, 20, 5, CounterReset),
            float_hist(3, 30, 6.0, NotCounterReset),
            BufferedSample::Float {
                t: 4,
                st: 40,
                value: 4.0,
            },
            float_hist(5, 50, 7.0, GaugeType),
            BufferedSample::Float {
                t: 6,
                st: 60,
                value: 6.0,
            },
        ],
        vec![
            BufferedSample::Float {
                t: 1,
                st: 11,
                value: 11.0,
            },
            int_hist(2, 21, 15, NotCounterReset),
            BufferedSample::Float {
                t: 3,
                st: 31,
                value: 13.0,
            },
            float_hist(4, 41, 16.0, CounterReset),
            BufferedSample::Float {
                t: 5,
                st: 51,
                value: 15.0,
            },
            BufferedSample::Float {
                t: 7,
                st: 71,
                value: 17.0,
            },
        ],
        vec![
            int_hist(1, 12, 1, GaugeType),
            float_hist(2, 22, 2.0, UnknownCounterReset),
            BufferedSample::Float {
                t: 3,
                st: 32,
                value: 23.0,
            },
            BufferedSample::Float {
                t: 5,
                st: 52,
                value: 25.0,
            },
            float_hist(6, 62, 8.0, CounterReset),
        ],
    ];
    let want = scalar_trace(&sources);
    for cap in [1usize, 2, 5, 64, 256] {
        assert_eq!(buffered_trace(&sources, cap), want, "cap {cap}");
    }
}

struct FailAfter {
    inner: BufferedSeriesIterator,
    remaining: usize,
}

impl SeriesIterator for FailAfter {
    fn next(&mut self) -> mimir_storage::series::ValueType {
        if self.remaining == 0 {
            self.inner.err = Some("boom".to_string());
            self.inner.current = None;
            return mimir_storage::series::ValueType::None;
        }
        self.remaining -= 1;
        self.inner.next()
    }
    fn seek(&mut self, timestamp: i64) -> mimir_storage::series::ValueType {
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
    fn err(&self) -> Option<String> {
        self.inner.err()
    }
}

#[test]
fn deferred_source_errors_surface_only_when_logical_cursor_reaches_them() {
    let failing = || -> Box<dyn SeriesIterator> {
        Box::new(FailAfter {
            inner: BufferedSeriesIterator {
                samples: float_samples(&[(1, 1, 1.0), (2, 2, 2.0), (3, 3, 3.0)]),
                pos: 0,
                current: None,
                err: None,
            },
            remaining: 3,
        })
    };
    let healthy = || {
        boxed(&[float_samples(&[
            (10, 10, 10.0),
            (11, 11, 11.0),
            (12, 12, 12.0),
        ])])
        .pop()
        .unwrap()
    };

    let mut it = ChainedSampleIterator::new(vec![failing(), healthy()]);
    let mut got = Vec::new();
    let mut dst = [(0i64, 0.0f64); 2];
    let mut terminal = None;
    for _ in 0..8 {
        let before = got.len();
        let (n, vt) = it.next_float_batch(&mut dst, i64::MAX);
        got.extend_from_slice(&dst[..n]);
        assert!(
            got.len() > before || vt != mimir_storage::series::ValueType::Float,
            "non-terminal batch made no progress"
        );
        if vt == mimir_storage::series::ValueType::None {
            terminal = Some(vt);
            break;
        }
        assert!(
            it.err().is_none(),
            "error leaked before logical EOF: {:?}",
            it.err()
        );
    }
    assert_eq!(terminal, Some(mimir_storage::series::ValueType::None));
    assert_eq!(got, vec![(1, 1.0), (2, 2.0), (3, 3.0)]);
    assert_eq!(it.err().as_deref(), Some("boom"));
}

#[test]
fn interleaved_batch_seek_next_and_cursor_reads_match_scalar() {
    let sources = vec![
        float_samples(&[
            (1, 1, 1.0),
            (2, 2, 2.0),
            (3, 3, 3.0),
            (8, 8, 8.0),
            (9, 9, 9.0),
        ]),
        float_samples(&[(2, 12, 20.0), (3, 13, 30.0), (4, 14, 40.0), (9, 19, 90.0)]),
        float_samples(&[
            (1, 21, 100.0),
            (4, 24, 400.0),
            (7, 27, 700.0),
            (10, 30, 1000.0),
        ]),
    ];
    for cap in [1usize, 2, 4, 64] {
        for seek_target in [i64::MIN, 0, 1, 2, 4, 8, 9, 10, 11, 50] {
            let mut buffered = ChainedSampleIterator::new(boxed(&sources));
            let mut scalar = scalar_view(&sources);

            // Prime both paths, then exercise seek from a live buffered cursor.
            let mut bdst = vec![(0i64, 0.0f64); cap];
            let mut sdst = vec![(0i64, 0.0f64); cap];
            let (bn, bvt) = buffered.next_float_batch(&mut bdst, i64::MAX);
            let (sn, svt) = scalar.next_float_batch(&mut sdst, i64::MAX);
            assert_eq!((bn, bvt), (sn, svt));
            assert_eq!(bdst[..bn], sdst[..sn]);

            let (bvt, svt) = (buffered.seek(seek_target), scalar.seek(seek_target));
            assert_eq!(bvt, svt, "cap {cap} seek {seek_target} type");
            if svt != mimir_storage::series::ValueType::None {
                assert_eq!(
                    observe(&buffered, bvt),
                    observe(&scalar, svt),
                    "cap {cap} seek {seek_target} cursor"
                );
            }

            // Scalar next(), then batched continuation, then another seek past the buffer.
            let (bnext, snext) = (buffered.next(), scalar.next());
            assert_eq!(bnext, snext, "cap {cap} seek {seek_target} next");
            if snext != mimir_storage::series::ValueType::None {
                assert_eq!(
                    observe(&buffered, bnext),
                    observe(&scalar, snext),
                    "cap {cap} seek {seek_target} next cursor"
                );
            }
            let (bn, bvt) = buffered.next_float_batch(&mut bdst, i64::MAX);
            let (sn, svt) = scalar.next_float_batch(&mut sdst, i64::MAX);
            assert_eq!(
                (bn, bvt),
                (sn, svt),
                "cap {cap} seek {seek_target} tail shape"
            );
            assert_eq!(bdst[..bn], sdst[..sn], "cap {cap} seek {seek_target} tail");
            let (bvt, svt) = (buffered.seek(20), scalar.seek(20));
            assert_eq!((bvt, buffered.err()), (svt, scalar.err()));
        }
    }
}

#[test]
fn finite_stop_then_resume_matches_scalar_at_every_boundary() {
    let sources = vec![
        float_samples(&[
            (1, 1, 1.0),
            (2, 2, 2.0),
            (3, 3, 3.0),
            (4, 4, 4.0),
            (10, 10, 10.0),
        ]),
        float_samples(&[(2, 12, 20.0), (3, 13, 30.0), (5, 15, 50.0), (11, 21, 110.0)]),
        float_samples(&[(4, 24, 400.0), (6, 26, 600.0), (10, 30, 1000.0)]),
    ];
    for cap in [1usize, 2, 3, 64] {
        for stop in [i64::MIN, 2, 4, 6, 10, i64::MAX] {
            let mut buffered = ChainedSampleIterator::new(boxed(&sources));
            let mut scalar = scalar_view(&sources);
            let mut bdst = vec![(0i64, 0.0f64); cap];
            let mut sdst = vec![(0i64, 0.0f64); cap];

            let (bn, bvt) = buffered.next_float_batch(&mut bdst, stop);
            let (sn, svt) = scalar.next_float_batch(&mut sdst, stop);
            assert_eq!((bn, bvt), (sn, svt), "cap {cap} stop {stop} shape");
            assert_eq!(bdst[..bn], sdst[..sn], "cap {cap} stop {stop} prefix");

            let mut btail = Vec::new();
            let mut stail = Vec::new();
            let mut terminated = false;
            for _ in 0..16 {
                let before = btail.len();
                let (bn, bvt) = buffered.next_float_batch(&mut bdst, i64::MAX);
                let (sn, svt) = scalar.next_float_batch(&mut sdst, i64::MAX);
                assert_eq!((bn, bvt), (sn, svt), "cap {cap} stop {stop} tail shape");
                btail.extend_from_slice(&bdst[..bn]);
                stail.extend_from_slice(&sdst[..sn]);
                assert!(
                    btail.len() > before || svt != mimir_storage::series::ValueType::Float,
                    "non-terminal tail batch made no progress"
                );
                if svt == mimir_storage::series::ValueType::None {
                    terminated = true;
                    break;
                }
            }
            assert!(terminated, "cap {cap} stop {stop} tail never reached EOF");
            assert_eq!(btail, stail, "cap {cap} stop {stop} tail");
            assert_eq!(buffered.err(), scalar.err());
        }
    }
}

#[test]
fn buffered_float_start_timestamps_are_preserved_for_xor2_sources() {
    use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
    use mimir_storage::chunk::Encoding;

    let build = |samples: &[(i64, i64, f64)]| -> Box<dyn SeriesIterator> {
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
            mimir_storage::series::Labels::empty(),
            vec![super::super::batch::ChunkSlice::new(
                samples.first().unwrap().1,
                samples.last().unwrap().1,
                data,
            )],
        )
    };

    let a = build(&[(100, 1000, 1.0), (200, 2000, 2.0), (300, 3000, 3.0)]);
    let b = build(&[(400, 1000, 4.0), (500, 2000, 5.0), (600, 4000, 6.0)]);
    let mut scalar = ScalarView(ChainedSampleIterator::new(vec![a, b]));
    let mut scalar_sts = Vec::new();
    let mut scalar_terminated = false;
    for _ in 0..8 {
        if scalar.next() != mimir_storage::series::ValueType::Float {
            scalar_terminated = true;
            break;
        }
        scalar_sts.push((scalar.at_t(), scalar.at_st()));
    }
    assert!(scalar_terminated, "scalar Xor2 drain never reached EOF");
    assert_eq!(
        scalar_sts,
        vec![(1000, 400), (2000, 500), (3000, 300), (4000, 600)]
    );

    let a = build(&[(100, 1000, 1.0), (200, 2000, 2.0), (300, 3000, 3.0)]);
    let b = build(&[(400, 1000, 4.0), (500, 2000, 5.0), (600, 4000, 6.0)]);
    let mut buffered = ChainedSampleIterator::new(vec![a, b]);
    let mut dst = [(0i64, 0.0f64); 3];
    let mut st_dst = [0i64; 3];
    let mut got = Vec::new();
    let mut terminated = false;
    for _ in 0..8 {
        let before = got.len();
        let (n, vt) = buffered.next_float_batch_with_st(&mut dst, &mut st_dst, i64::MAX);
        for i in 0..n {
            got.push((dst[i].0, st_dst[i]));
        }
        assert!(
            got.len() > before || vt != mimir_storage::series::ValueType::Float,
            "non-terminal Xor2 batch made no progress"
        );
        if vt == mimir_storage::series::ValueType::Float && n > 0 {
            assert_eq!(buffered.at_st(), st_dst[n - 1]);
        }
        if vt == mimir_storage::series::ValueType::None {
            terminated = true;
            break;
        }
    }
    assert!(terminated, "buffered Xor2 drain never reached EOF");
    assert_eq!(got, scalar_sts);
    assert!(buffered.err().is_none());
}

#[derive(Default)]
struct CountingStats {
    scalar_next: usize,
    batch: usize,
}

struct CountingIterator {
    inner: BufferedSeriesIterator,
    stats: Arc<Mutex<CountingStats>>,
}

impl SeriesIterator for CountingIterator {
    fn supports_float_prefetch(&self) -> bool {
        true
    }

    fn next(&mut self) -> mimir_storage::series::ValueType {
        self.stats.lock().unwrap().scalar_next += 1;
        self.inner.next()
    }
    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, mimir_storage::series::ValueType) {
        self.stats.lock().unwrap().batch += 1;
        self.inner.next_float_batch(dst, stop_after_t)
    }
    fn next_float_batch_with_st(
        &mut self,
        dst: &mut [(i64, f64)],
        st_dst: &mut [i64],
        stop_after_t: i64,
    ) -> (usize, mimir_storage::series::ValueType) {
        self.stats.lock().unwrap().batch += 1;
        self.inner
            .next_float_batch_with_st(dst, st_dst, stop_after_t)
    }
    fn seek(&mut self, timestamp: i64) -> mimir_storage::series::ValueType {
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
    fn err(&self) -> Option<String> {
        self.inner.err()
    }
}

#[test]
fn pure_float_multi_source_chain_uses_one_batch_per_64_samples_and_no_scalar_next() {
    let mk = |offset: i64| {
        let samples: Vec<BufferedSample> = (0..200)
            .map(|i| BufferedSample::Float {
                t: i * 10 + offset,
                st: 0,
                value: (i * 10 + offset) as f64,
            })
            .collect();
        (samples, Arc::new(Mutex::new(CountingStats::default())))
    };
    let (s0, st0) = mk(0);
    let (s1, st1) = mk(1);
    let (s2, st2) = mk(2);
    let stats = [Arc::clone(&st0), Arc::clone(&st1), Arc::clone(&st2)];
    let iterators = [s0, s1, s2]
        .into_iter()
        .zip(stats.iter())
        .map(|(samples, stats)| {
            Box::new(CountingIterator {
                inner: BufferedSeriesIterator {
                    samples,
                    pos: 0,
                    current: None,
                    err: None,
                },
                stats: Arc::clone(stats),
            }) as Box<dyn SeriesIterator>
        })
        .collect();
    let mut it = ChainedSampleIterator::new(iterators);
    let mut dst = [(0i64, 0.0f64); 1000];
    let mut total = 0;
    let mut terminated = false;
    for _ in 0..64 {
        let before = total;
        let (n, vt) = it.next_float_batch(&mut dst, i64::MAX);
        total += n;
        assert!(
            total > before || vt != mimir_storage::series::ValueType::Float,
            "non-terminal batch made no progress"
        );
        if vt == mimir_storage::series::ValueType::None {
            terminated = true;
            break;
        }
    }
    assert!(terminated, "600-sample drain never reached EOF");
    assert_eq!(total, 600);
    for (idx, stats) in stats.iter().enumerate() {
        let stats = stats.lock().unwrap();
        assert_eq!(stats.scalar_next, 0, "source {idx} used scalar next()");
        assert!(
            stats.batch <= 4,
            "source {idx} used {} batch calls for 200 samples",
            stats.batch
        );
    }
}

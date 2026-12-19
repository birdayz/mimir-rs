//! Rust-only regression coverage for `ChainedSampleIterator::next_float_batch`
//! overlap guard, bulk-tail dispatch, empty-destination cursor preservation,
//! and bounded stop/resume parity (upstream Go reference:
//! vendor/github.com/prometheus/prometheus/storage/merge.go).

use std::sync::{Arc, Mutex};

use mimir_storage::series::{SeriesIterator, ValueType};

use super::{BufferedSample, BufferedSeriesIterator, ChainedSampleIterator};

#[derive(Default)]
struct SpyStats {
    scalar_next_calls: usize,
    batch_calls: Vec<(usize, i64, usize)>,
    st_batch_calls: usize,
}

struct SpyBufferedIterator {
    inner: BufferedSeriesIterator,
    stats: Arc<Mutex<SpyStats>>,
}

impl SpyBufferedIterator {
    fn new(samples: Vec<BufferedSample>, stats: Arc<Mutex<SpyStats>>) -> Self {
        Self {
            inner: BufferedSeriesIterator {
                samples,
                pos: 0,
                current: None,
                err: None,
            },
            stats,
        }
    }
}

impl SeriesIterator for SpyBufferedIterator {
    fn supports_float_prefetch(&self) -> bool {
        self.inner.supports_float_prefetch()
    }

    fn next(&mut self) -> ValueType {
        self.stats.lock().unwrap().scalar_next_calls += 1;
        self.inner.next()
    }

    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        let mut n = 0;
        while n < dst.len() {
            let vt = self.inner.next();
            if vt != ValueType::Float {
                self.stats
                    .lock()
                    .unwrap()
                    .batch_calls
                    .push((dst.len(), stop_after_t, n));
                return (n, vt);
            }
            let sample = self.inner.at();
            dst[n] = sample;
            n += 1;
            if sample.0 >= stop_after_t {
                self.stats
                    .lock()
                    .unwrap()
                    .batch_calls
                    .push((dst.len(), stop_after_t, n));
                return (n, ValueType::Float);
            }
        }
        self.stats
            .lock()
            .unwrap()
            .batch_calls
            .push((dst.len(), stop_after_t, n));
        (n, ValueType::Float)
    }

    fn next_float_batch_with_st(
        &mut self,
        dst: &mut [(i64, f64)],
        st_dst: &mut [i64],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        self.stats.lock().unwrap().st_batch_calls += 1;
        let mut n = 0;
        while n < dst.len() {
            let vt = self.inner.next();
            if vt != ValueType::Float {
                self.stats
                    .lock()
                    .unwrap()
                    .batch_calls
                    .push((dst.len(), stop_after_t, n));
                return (n, vt);
            }
            dst[n] = self.inner.at();
            st_dst[n] = self.inner.at_st();
            n += 1;
            if dst[n - 1].0 >= stop_after_t {
                break;
            }
        }
        self.stats
            .lock()
            .unwrap()
            .batch_calls
            .push((dst.len(), stop_after_t, n));
        (n, ValueType::Float)
    }

    fn seek(&mut self, timestamp: i64) -> ValueType {
        self.inner.seek(timestamp)
    }

    fn at(&self) -> (i64, f64) {
        self.inner.at()
    }

    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        self.inner.at_histogram()
    }

    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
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

fn float_samples(points: &[(i64, f64)]) -> Vec<BufferedSample> {
    points
        .iter()
        .map(|&(t, value)| BufferedSample::Float { t, st: 0, value })
        .collect()
}

#[test]
fn chained_prefetch_drains_every_source_with_multi_sample_batches_and_zero_scalar_next() {
    // Sources 0, 1, 2 overlap identically on t=1..=6, then source 0 continues alone on t=10..=25.
    let s0_pts: Vec<(i64, f64)> = (1..=6).chain(10..=25).map(|t| (t, t as f64)).collect();
    let s1_pts: Vec<(i64, f64)> = (1..=6).map(|t| (t, t as f64 + 100.0)).collect();
    let s2_pts: Vec<(i64, f64)> = (1..=6).map(|t| (t, t as f64 + 200.0)).collect();

    let st0 = Arc::new(Mutex::new(SpyStats::default()));
    let st1 = Arc::new(Mutex::new(SpyStats::default()));
    let st2 = Arc::new(Mutex::new(SpyStats::default()));

    let mut it = ChainedSampleIterator::new(vec![
        Box::new(SpyBufferedIterator::new(
            float_samples(&s0_pts),
            Arc::clone(&st0),
        )),
        Box::new(SpyBufferedIterator::new(
            float_samples(&s1_pts),
            Arc::clone(&st1),
        )),
        Box::new(SpyBufferedIterator::new(
            float_samples(&s2_pts),
            Arc::clone(&st2),
        )),
    ]);

    let mut got = Vec::new();
    let mut dst = [(0_i64, 0.0_f64); 8];
    let budget = s0_pts.len() + s1_pts.len() + s2_pts.len() + 1;
    let mut eof = false;
    for _ in 0..=budget {
        let (n, vt) = it.next_float_batch(&mut dst, i64::MAX);
        got.extend_from_slice(&dst[..n]);
        if vt == ValueType::None {
            eof = true;
            break;
        }
        assert_eq!(vt, ValueType::Float);
        assert!(n > 0);
    }
    assert!(eof);
    assert!(it.err().is_none());
    assert_eq!(got.len(), s0_pts.len());

    // Every source is drained by multi-sample batch reads; no source needs scalar next() at all.
    for (idx, stats) in [&st0, &st1, &st2].into_iter().enumerate() {
        let stats = stats.lock().unwrap();
        assert_eq!(
            stats.scalar_next_calls, 0,
            "source {idx} fell back to scalar next()"
        );
        assert!(
            !stats.batch_calls.is_empty(),
            "source {idx} was never read through next_float_batch"
        );
        assert!(
            stats.batch_calls.len() <= 3,
            "source {idx} used more than ceil(len/64)+2 batch calls: {:?}",
            stats.batch_calls
        );
        assert!(
            stats
                .batch_calls
                .iter()
                .any(|&(_, _, produced)| produced >= 4),
            "source {idx} must be drained via multi-sample bulk reads: {:?}",
            stats.batch_calls
        );
        assert!(
            stats.st_batch_calls > 0,
            "source {idx} must be read through the ST-preserving batch API"
        );
    }

    // Single-source chain must also use multi-sample bulk reads directly.
    let st_single = Arc::new(Mutex::new(SpyStats::default()));
    let mut single = ChainedSampleIterator::new(vec![Box::new(SpyBufferedIterator::new(
        float_samples(&s0_pts),
        Arc::clone(&st_single),
    ))]);
    let mut single_got = Vec::new();
    for _ in 0..=s0_pts.len() + 1 {
        let (n, vt) = single.next_float_batch(&mut dst, i64::MAX);
        single_got.extend_from_slice(&dst[..n]);
        if vt == ValueType::None {
            break;
        }
    }
    assert_eq!(single_got, s0_pts);
    assert!(
        st_single
            .lock()
            .unwrap()
            .batch_calls
            .iter()
            .any(|&(_, _, produced)| produced >= 8),
        "single-source chain must bulk-read via next_float_batch"
    );
    let st_single = st_single.lock().unwrap();
    assert_eq!(
        st_single.scalar_next_calls, 0,
        "single-source chain must not use scalar next()"
    );
    assert!(
        st_single.st_batch_calls > 0,
        "single-source chain must use the ST-preserving batch API"
    );
}

#[test]
fn chained_overlap_stop_resume_and_empty_slice_match_scalar() {
    let sources = [
        float_samples(&[
            (1, 1.0),
            (2, 2.0),
            (3, 3.0),
            (4, 4.0),
            (5, 5.0),
            (10, 10.0),
            (11, 11.0),
        ]),
        float_samples(&[
            (2, 20.0),
            (3, 30.0),
            (4, 40.0),
            (6, 60.0),
            (7, 70.0),
            (12, 120.0),
        ]),
        float_samples(&[(3, 300.0), (4, 400.0), (5, 500.0), (8, 800.0), (13, 1300.0)]),
    ];
    let make_chain = || {
        ChainedSampleIterator::new(
            sources
                .iter()
                .map(|s| {
                    Box::new(BufferedSeriesIterator {
                        samples: s.clone(),
                        pos: 0,
                        current: None,
                        err: None,
                    }) as Box<dyn SeriesIterator>
                })
                .collect(),
        )
    };
    let budget = sources.iter().map(Vec::len).sum::<usize>() + 2;

    // Empty slice before positioning and on a positioned cursor must be a pure no-op.
    let mut empty_check = make_chain();
    let mut control = make_chain();
    assert_eq!(
        empty_check.next_float_batch(&mut [], i64::MAX),
        (0, ValueType::Float)
    );
    assert_eq!(empty_check.next(), control.next());
    assert_eq!(empty_check.at(), control.at());
    assert_eq!(
        empty_check.next_float_batch(&mut [], i64::MIN),
        (0, ValueType::Float)
    );
    assert_eq!(empty_check.at(), control.at());
    assert_eq!(empty_check.next(), control.next());
    assert_eq!(empty_check.at(), control.at());

    // Stop at mid-stream timestamps, assert Float (not None!) + exact cursor, then resume to EOF.
    for stop_after_t in [i64::MIN, 4, 6, 10, 50, i64::MAX] {
        let mut scalar = make_chain();
        let mut want_prefix = Vec::new();
        let mut want_stopped = false;
        for _ in 0..=budget {
            let vt = scalar.next();
            if vt == ValueType::None {
                break;
            }
            assert_eq!(vt, ValueType::Float);
            let s = scalar.at();
            want_prefix.push(s);
            if s.0 >= stop_after_t {
                want_stopped = true;
                break;
            }
        }
        let mut want_tail = Vec::new();
        if want_stopped {
            for _ in 0..=budget {
                let vt = scalar.next();
                if vt == ValueType::None {
                    break;
                }
                assert_eq!(vt, ValueType::Float);
                want_tail.push(scalar.at());
            }
        }

        for len in 1..=8 {
            let mut batched = make_chain();
            let mut got_prefix = Vec::new();
            let mut reached_stop = false;
            let mut reached_eof = false;
            for _ in 0..=budget {
                let mut buf = vec![(0, 0.0); len];
                let (n, vt) = batched.next_float_batch(&mut buf, stop_after_t);
                got_prefix.extend_from_slice(&buf[..n]);
                if vt == ValueType::None {
                    reached_eof = true;
                    break;
                }
                assert_eq!(vt, ValueType::Float);
                assert!(n > 0);
                if buf[n - 1].0 >= stop_after_t {
                    reached_stop = true;
                    assert_eq!(batched.at(), buf[n - 1]);
                    assert_eq!(batched.at_t(), buf[n - 1].0);
                    break;
                }
            }
            assert_eq!(reached_stop, want_stopped, "stop={stop_after_t} len={len}");
            assert_eq!(reached_eof, !want_stopped, "stop={stop_after_t} len={len}");
            assert_eq!(got_prefix, want_prefix, "stop={stop_after_t} len={len}");

            if want_stopped {
                let mut got_tail = Vec::new();
                let mut tail_eof = false;
                for _ in 0..=budget {
                    let mut buf = vec![(0, 0.0); len];
                    let (n, vt) = batched.next_float_batch(&mut buf, i64::MAX);
                    got_tail.extend_from_slice(&buf[..n]);
                    if vt == ValueType::None {
                        tail_eof = true;
                        break;
                    }
                    assert_eq!(vt, ValueType::Float);
                    assert!(n > 0);
                }
                assert!(
                    tail_eof,
                    "tail never reached EOF stop={stop_after_t} len={len}"
                );
                assert_eq!(
                    got_tail, want_tail,
                    "tail mismatch stop={stop_after_t} len={len}"
                );
            }
            assert!(batched.err().is_none());
        }
    }
}

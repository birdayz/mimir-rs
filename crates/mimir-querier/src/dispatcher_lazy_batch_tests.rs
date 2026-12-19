//! Rust-only regression coverage for `dispatcher::LazyStorageSeriesIterator`
//! batch forwarding and empty-slice cursor preservation (upstream Go reference:
//! pkg/querier/querier.go, pkg/streamingpromql/operators/selectors/iterator.go).

use super::*;
use crate::batch::{BatchIterator, ChunkSlice};
use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
use mimir_storage::chunk::{new_for_encoding, Encoding, SamplePair, ValueType as StorageValueType};
use mimir_storage::series::SeriesIterator;
use mimir_streamingpromql::operators::selectors::{
    StorageSeriesIterator, ValueType as SelectorValueType,
};
use std::sync::{Arc, Mutex};

fn map_type(vt: StorageValueType) -> SelectorValueType {
    match vt {
        StorageValueType::None => SelectorValueType::None,
        StorageValueType::Float => SelectorValueType::Float,
        StorageValueType::Histogram | StorageValueType::FloatHistogram => {
            SelectorValueType::FloatHistogram
        }
    }
}

fn default_batch_with_st(
    it: &mut dyn SeriesIterator,
    dst: &mut [(i64, f64)],
    st_dst: &mut [i64],
    stop_after_t: i64,
) -> (usize, StorageValueType) {
    let cap = dst.len().min(st_dst.len());
    if cap == 0 {
        return (0, StorageValueType::Float);
    }
    let mut n = 0;
    while n < cap {
        let vt = it.next();
        if vt != StorageValueType::Float {
            return (n, vt);
        }
        let (t, v) = it.at();
        let raw_st = it.at_st();
        dst[n] = (t, v);
        st_dst[n] = if raw_st == 0 { t } else { raw_st };
        n += 1;
        if t >= stop_after_t {
            return (n, StorageValueType::Float);
        }
    }
    (n, StorageValueType::Float)
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum LazyEvent {
    Float {
        t: i64,
        st: i64,
        bits: u64,
    },
    Histogram {
        t: i64,
        st: i64,
        value_type: SelectorValueType,
        payload: String,
    },
}

fn normalized_st(it: &dyn SeriesIterator) -> i64 {
    let st = it.at_st();
    if st == 0 {
        it.at_t()
    } else {
        st
    }
}

fn error_leaf(err: Option<String>) -> Option<String> {
    err.map(|err| err.rsplit('').next().unwrap_or(err.as_str()).to_string())
}

fn collect_scalar_events(
    it: &mut dyn SeriesIterator,
    cap: usize,
    stop: i64,
    budget: usize,
) -> (Vec<LazyEvent>, Option<String>) {
    let mut events = Vec::new();
    let mut dst = vec![(0, 0.0); cap];
    let mut st = vec![0; cap];
    for _ in 0..budget {
        let before = events.len();
        let (n, vt) = default_batch_with_st(it, &mut dst, &mut st, stop);
        for i in 0..n {
            events.push(LazyEvent::Float {
                t: dst[i].0,
                st: st[i],
                bits: dst[i].1.to_bits(),
            });
        }
        match vt {
            StorageValueType::None => return (events, it.err().map(|e| e.to_string())),
            StorageValueType::Float => {
                assert!(n > 0, "non-terminal scalar batch made no progress");
            }
            StorageValueType::Histogram | StorageValueType::FloatHistogram => {
                let t = it.at_t();
                events.push(LazyEvent::Histogram {
                    t,
                    st: normalized_st(it),
                    value_type: map_type(vt),
                    payload: format!("{:?}", Some(it.at_tsdb_float_histogram().1)),
                });
            }
        }
        assert!(events.len() > before, "scalar drain made no progress");
    }
    panic!("scalar drain never reached EOF");
}

fn collect_lazy_events(
    lazy: &mut LazyStorageSeriesIterator,
    cap: usize,
    stop: i64,
    budget: usize,
) -> (Vec<LazyEvent>, Option<String>) {
    let mut events = Vec::new();
    let mut dst = vec![(0, 0.0); cap];
    let mut st = vec![0; cap];
    for _ in 0..budget {
        let before = events.len();
        let (n, vt) = lazy.next_float_batch_with_st(&mut dst, &mut st, stop);
        for i in 0..n {
            events.push(LazyEvent::Float {
                t: dst[i].0,
                st: st[i],
                bits: dst[i].1.to_bits(),
            });
        }
        match vt {
            SelectorValueType::None => {
                return (events, lazy.err().map(|err| err.to_string()));
            }
            SelectorValueType::Float => {
                assert!(n > 0, "non-terminal lazy batch made no progress");
            }
            SelectorValueType::FloatHistogram => {
                let t = lazy.at_t();
                let (histogram_t, histogram) = lazy.at_float_histogram();
                assert_eq!(histogram_t, t);
                events.push(LazyEvent::Histogram {
                    t,
                    st: lazy.at_st(),
                    value_type: vt,
                    payload: format!("{:?}", histogram),
                });
            }
        }
        assert!(events.len() > before, "lazy drain made no progress");
    }
    panic!("lazy drain never reached EOF");
}

fn float_chunk(from: i64, count: usize) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
    for i in 0..count {
        data.add(SamplePair {
            timestamp: from + i as i64 * 1_000,
            value: (from + i as i64) as f64,
        })
        .unwrap();
    }
    ChunkSlice::new(from, from + (count as i64 - 1) * 1_000, data)
}

fn histogram_chunk(from: i64, count: usize) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusHistogramChunk).unwrap();
    for i in 0..count {
        let histogram = mimir_tsdb::chunkenc::Histogram {
            count: i as u64,
            sum: i as f64,
            zero_threshold: 0.001,
            positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![1],
            ..Default::default()
        };
        data.add_histogram(from + i as i64 * 1_000, &histogram)
            .unwrap();
    }
    ChunkSlice::new(from, from + (count as i64 - 1) * 1_000, data)
}

fn float_histogram_st_chunk(samples: &[(i64, i64, u64)]) -> ChunkSlice {
    let mut chunk = mimir_tsdb::chunkenc::FloatHistogramStChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        for &(st, t, count) in samples {
            let histogram = mimir_tsdb::chunkenc::FloatHistogram {
                count: count as f64,
                sum: count as f64,
                zero_threshold: 0.001,
                positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
                    offset: 0,
                    length: 1,
                }],
                positive_buckets: vec![1.0],
                ..Default::default()
            };
            app.append_float_histogram(None, st, t, &histogram, true)
                .unwrap();
        }
    }
    let data = new_from_encoding_id_and_bytes(
        Encoding::PrometheusFloatHistogramSTChunk as u8,
        chunk.as_bytes(),
    )
    .unwrap();
    ChunkSlice::new(samples.first().unwrap().1, samples.last().unwrap().1, data)
}

fn truncated_chunk(count: usize, cut: usize) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
    for i in 0..count {
        data.add(SamplePair {
            timestamp: i as i64 * 1_000,
            value: i as f64,
        })
        .unwrap();
    }
    let bytes = data.marshal().unwrap();
    let truncated = new_from_encoding_id_and_bytes(
        Encoding::PrometheusXorChunk as u8,
        &bytes[..bytes.len() - cut],
    )
    .unwrap();
    ChunkSlice::new(0, (count as i64 - 1) * 1_000, truncated)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CursorSnapshot {
    value_type: SelectorValueType,
    at_t: i64,
    at_st: i64,
    at: (i64, u64),
    histogram: Option<(i64, String)>,
}

fn snapshot(lazy: &mut LazyStorageSeriesIterator) -> CursorSnapshot {
    let value_type = lazy.current_type();
    let at_t = lazy.at_t();
    let at_st = lazy.at_st();
    let at = lazy.at();
    let histogram = match lazy.at_float_histogram() {
        (t, Some(histogram)) => Some((t, format!("{histogram:?}"))),
        (_, None) => None,
    };
    CursorSnapshot {
        value_type,
        at_t,
        at_st,
        at: (at.0, at.1.to_bits()),
        histogram,
    }
}

fn assert_lazy_matches_scalar(
    reference: &BatchIterator,
    lazy: &mut LazyStorageSeriesIterator,
    expected_type: StorageValueType,
) {
    let expected_type = map_type(expected_type);
    assert_eq!(lazy.current_type(), expected_type);

    let expected_at_t = if expected_type == SelectorValueType::None {
        i64::MIN
    } else {
        reference.at_t()
    };
    assert_eq!(lazy.at_t(), expected_at_t);

    // BatchIterator mirrors Go's unimplemented iteratorAdapter.AtST (always 0);
    // LazyStorageSeriesIterator normalizes a zero ST to the sample timestamp.
    let expected_at_st = if expected_type == SelectorValueType::None {
        i64::MIN
    } else {
        reference.at_t()
    };
    assert_eq!(lazy.at_st(), expected_at_st);

    let (expected_t, expected_value) = match expected_type {
        SelectorValueType::Float => reference.at(),
        SelectorValueType::FloatHistogram => (reference.at_t(), 0.0),
        SelectorValueType::None => (i64::MIN, 0.0),
    };
    let (actual_t, actual_value) = lazy.at();
    assert_eq!(
        (actual_t, actual_value.to_bits()),
        (expected_t, expected_value.to_bits())
    );

    let (actual_hist_t, actual_histogram) = lazy.at_float_histogram();
    match expected_type {
        SelectorValueType::FloatHistogram => {
            let (expected_hist_t, expected_histogram) = reference.at_tsdb_float_histogram();
            assert_eq!(actual_hist_t, expected_hist_t);
            assert_eq!(
                format!("{:?}", actual_histogram.as_deref()),
                format!("{:?}", Some(&expected_histogram))
            );
        }
        _ => {
            assert_eq!(actual_hist_t, expected_at_t);
            assert!(actual_histogram.is_none());
        }
    }
}

#[derive(Default)]
struct SpyState {
    scalar_next_calls: usize,
    batch_calls: Vec<(usize, i64)>,
}

struct SpySeriesIterator {
    state: Arc<Mutex<SpyState>>,
}

impl SeriesIterator for SpySeriesIterator {
    fn next(&mut self) -> StorageValueType {
        self.state.lock().unwrap().scalar_next_calls += 1;
        panic!("scalar next must not be used by lazy batch forwarding");
    }

    fn seek(&mut self, _timestamp: i64) -> StorageValueType {
        panic!("unexpected seek");
    }

    fn at(&self) -> (i64, f64) {
        (0, 0.0)
    }

    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, StorageValueType) {
        self.state
            .lock()
            .unwrap()
            .batch_calls
            .push((dst.len(), stop_after_t));
        (0, StorageValueType::Float)
    }

    fn at_histogram(&self) -> (i64, mimir_storage::series::Histogram) {
        (0, Default::default())
    }

    fn at_float_histogram(&self) -> (i64, mimir_storage::series::FloatHistogram) {
        (0, Default::default())
    }

    fn at_t(&self) -> i64 {
        0
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        None
    }
}

#[test]
fn lazy_batch_forwards_one_inner_call_without_scalar_next() {
    let state = Arc::new(Mutex::new(SpyState::default()));
    let mut lazy = LazyStorageSeriesIterator {
        inner: Box::new(SpySeriesIterator {
            state: Arc::clone(&state),
        }),
        current_type: SelectorValueType::None,
    };
    let mut dst = vec![(0, 0.0); 7];
    let (n, vt) = lazy.next_float_batch(&mut dst, 12_345);
    assert_eq!((n, vt), (0, SelectorValueType::Float));
    assert_eq!(lazy.current_type(), SelectorValueType::Float);

    let state = state.lock().unwrap();
    assert_eq!(state.scalar_next_calls, 0);
    assert_eq!(state.batch_calls, vec![(7, 12_345)]);
}

#[test]
fn empty_lazy_batch_keeps_cursor_before_histogram_and_after_eof() {
    let mut lazy = LazyStorageSeriesIterator {
        inner: Box::new(BatchIterator::from_chunks(
            Labels::default(),
            vec![histogram_chunk(0, 3)],
        )),
        current_type: SelectorValueType::None,
    };

    let before_first = snapshot(&mut lazy);
    assert_eq!(before_first.value_type, SelectorValueType::None);
    let (n, vt) = lazy.next_float_batch(&mut [], i64::MAX);
    assert_eq!((n, vt), (0, SelectorValueType::Float));
    assert_eq!(snapshot(&mut lazy), before_first);

    assert_eq!(lazy.next(), SelectorValueType::FloatHistogram);
    let on_histogram = snapshot(&mut lazy);
    assert!(on_histogram.histogram.is_some());
    let (n, vt) = lazy.next_float_batch(&mut [], 1_234);
    assert_eq!((n, vt), (0, SelectorValueType::Float));
    assert_eq!(snapshot(&mut lazy), on_histogram);

    assert_eq!(lazy.next(), SelectorValueType::FloatHistogram);
    assert_eq!(lazy.next(), SelectorValueType::FloatHistogram);
    assert_eq!(lazy.next(), SelectorValueType::None);
    let at_eof = snapshot(&mut lazy);
    assert_eq!(at_eof.value_type, SelectorValueType::None);
    let (n, vt) = lazy.next_float_batch(&mut [], i64::MIN);
    assert_eq!((n, vt), (0, SelectorValueType::Float));
    assert_eq!(snapshot(&mut lazy), at_eof);
}

#[test]
fn lazy_batch_matches_default_next_at_and_keeps_cursor_and_errors() {
    let layouts = vec![
        vec![float_chunk(0, 40), float_chunk(0, 40)],
        vec![
            float_chunk(0, 40),
            histogram_chunk(20_000, 20),
            float_chunk(40_000, 40),
        ],
        vec![truncated_chunk(40, 3), float_chunk(500, 40)],
    ];
    for chunks in layouts {
        let sample_budget = chunks.iter().map(|chunk| chunk.data.len()).sum::<usize>() + 2;
        for cap in [1usize, 3, 12, 64, 256] {
            for stop in [i64::MIN, 25_000, i64::MAX] {
                let mut reference = BatchIterator::from_chunks(Labels::default(), chunks.clone());
                let mut lazy = LazyStorageSeriesIterator {
                    inner: Box::new(BatchIterator::from_chunks(
                        Labels::default(),
                        chunks.clone(),
                    )),
                    current_type: SelectorValueType::None,
                };
                let (want, want_err) =
                    collect_scalar_events(&mut reference, cap, stop, sample_budget);
                let (got, got_err) = collect_lazy_events(&mut lazy, cap, stop, sample_budget);
                assert_eq!(got, want, "cap={cap} stop={stop}");
                assert_eq!(
                    error_leaf(got_err),
                    error_leaf(want_err),
                    "cap={cap} stop={stop}"
                );
            }
        }
    }
}

#[test]
fn lazy_batch_exposes_scalar_float_and_native_histogram_cursors_after_every_return() {
    let chunks = vec![
        float_chunk(0, 3),
        float_histogram_st_chunk(&[(5_000, 10_000, 1), (6_000, 11_000, 2), (7_000, 12_000, 3)]),
        float_chunk(20_000, 2),
    ];
    let sample_budget = chunks.iter().map(|chunk| chunk.data.len()).sum::<usize>() + 2;
    for cap in [1usize, 2, 3, 12] {
        for stop in [i64::MAX, 10_500] {
            let mut reference = BatchIterator::from_chunks(Labels::default(), chunks.clone());
            let mut lazy = LazyStorageSeriesIterator {
                inner: Box::new(BatchIterator::from_chunks(
                    Labels::default(),
                    chunks.clone(),
                )),
                current_type: SelectorValueType::None,
            };
            let mut want_dst = vec![(0i64, 0f64); cap];
            let mut got_dst = vec![(0i64, 0f64); cap];
            let mut saw_float_histogram = false;
            let mut saw_nonzero_st = false;
            let mut terminal = false;
            for _ in 0..=sample_budget {
                let (want_n, want_vt) = reference.next_float_batch(&mut want_dst, stop);
                let (got_n, got_vt) = lazy.next_float_batch(&mut got_dst, stop);
                assert_eq!(got_vt, map_type(want_vt), "cap={cap} stop={stop}");
                assert_eq!(got_n, want_n, "cap={cap} stop={stop}");
                for idx in 0..want_n {
                    assert_eq!(
                        (got_dst[idx].0, got_dst[idx].1.to_bits()),
                        (want_dst[idx].0, want_dst[idx].1.to_bits()),
                        "cap={cap} stop={stop}"
                    );
                }
                assert_lazy_matches_scalar(&reference, &mut lazy, want_vt);
                if want_vt == StorageValueType::FloatHistogram {
                    saw_float_histogram = true;
                    let st = reference.at_st();
                    let t = reference.at_t();
                    assert_eq!(st, 0, "BatchIterator.AtST must match Go (always 0)");
                    assert_ne!(t, 0);
                    saw_nonzero_st |= t != 0;
                }
                if want_vt != StorageValueType::Float {
                    if want_vt == StorageValueType::None {
                        terminal = true;
                        break;
                    }
                    continue;
                }
                assert!(want_n > 0, "non-terminal batch must make progress");
            }
            assert!(terminal, "cap={cap} stop={stop} never reached EOF");
            assert!(
                saw_float_histogram,
                "cap={cap} stop={stop} skipped float histograms"
            );
            assert!(saw_nonzero_st, "cap={cap} stop={stop} skipped nonzero ST");
        }
    }
}

fn xor2_st_chunk(samples: &[(i64, i64, f64)]) -> ChunkSlice {
    use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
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
    ChunkSlice::new(samples.first().unwrap().1, samples.last().unwrap().1, data)
}

#[test]
fn lazy_batch_normalizes_zero_start_timestamps_from_real_xor2_chunk() {
    let mut lazy = LazyStorageSeriesIterator {
        inner: Box::new(BatchIterator::from_chunks(
            Labels::default(),
            vec![xor2_st_chunk(&[
                (0, 100, 1.0),
                (170, 200, 2.0),
                (0, 300, 3.0),
            ])],
        )),
        current_type: SelectorValueType::None,
    };
    let mut dst = [(0, 0.0); 3];
    let mut st = [0; 3];
    assert_eq!(
        lazy.next_float_batch_with_st(&mut dst, &mut st, i64::MAX),
        (3, SelectorValueType::Float)
    );
    assert_eq!(dst, [(100, 1.0), (200, 2.0), (300, 3.0)]);
    assert_eq!(
        st,
        [100, 200, 300],
        "every BatchIterator ST is zero and uses T"
    );
}

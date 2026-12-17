//! Rust-only batch-forwarding and empty-slice cursor regressions for
//! `LazyStorageSeriesIterator` (upstream target wiring: cmd/mimir/main.go,
//! pkg/querier/querier.go).

use std::sync::{Arc, Mutex};

use mimir_querier::batch::{BatchIterator, ChunkSlice};
use mimir_storage::chunk::{new_for_encoding, Encoding};
use mimir_storage::series::{Labels, SeriesIterator};
use mimir_streamingpromql::operators::selectors::StorageSeriesIterator;
use mimir_streamingpromql::operators::selectors::ValueType as SelectorValueType;

use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
struct CursorSnapshot {
    value_type: SelectorValueType,
    at_t: i64,
    at_st: i64,
    at: (i64, u64),
}

fn snapshot(it: &mut LazyStorageSeriesIterator) -> CursorSnapshot {
    let at = it.at();
    CursorSnapshot {
        value_type: it.current_type(),
        at_t: it.at_t(),
        at_st: it.at_st(),
        at: (at.0, at.1.to_bits()),
    }
}

struct SpySeriesIterator {
    state: Arc<Mutex<Vec<(usize, i64)>>>,
}

impl SeriesIterator for SpySeriesIterator {
    fn next(&mut self) -> ValueType {
        panic!("scalar next must not be used by lazy batch forwarding");
    }

    fn seek(&mut self, _timestamp: i64) -> ValueType {
        panic!("unexpected seek");
    }

    fn at(&self) -> (i64, f64) {
        (0, 0.0)
    }

    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        self.state.lock().unwrap().push((dst.len(), stop_after_t));
        if let Some(slot) = dst.first_mut() {
            *slot = (42, 3.25);
            return (1, ValueType::Float);
        }
        (0, ValueType::Float)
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

    fn err(&self) -> Option<String> {
        None
    }
}

#[test]
fn lazy_storage_series_iterator_empty_batch_does_not_change_cursor_and_forwards_once() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut lazy = LazyStorageSeriesIterator {
        inner: Box::new(SpySeriesIterator {
            state: Arc::clone(&calls),
        }),
        current_type: SelectorValueType::None,
    };
    let before = snapshot(&mut lazy);
    assert_eq!(before.value_type, SelectorValueType::None);

    let (n, vt) = lazy.next_float_batch(&mut [], 123);
    assert_eq!((n, vt), (0, SelectorValueType::Float));
    assert_eq!(snapshot(&mut lazy), before);
    assert!(calls.lock().unwrap().is_empty());

    let mut dst = vec![(0, 0.0); 5];
    let (n, vt) = lazy.next_float_batch(&mut dst, 456);
    assert_eq!((n, vt), (1, SelectorValueType::Float));
    assert_eq!((dst[0].0, dst[0].1.to_bits()), (42, 3.25_f64.to_bits()));
    assert_eq!(lazy.current_type(), SelectorValueType::Float);
    assert_eq!(*calls.lock().unwrap(), vec![(5, 456)]);

    let on_float = snapshot(&mut lazy);
    let (n, vt) = lazy.next_float_batch(&mut [], i64::MAX);
    assert_eq!((n, vt), (0, SelectorValueType::Float));
    assert_eq!(snapshot(&mut lazy), on_float);
    assert_eq!(*calls.lock().unwrap(), vec![(5, 456)]);
}

#[test]
fn lazy_storage_series_iterator_empty_batch_keeps_histogram_cursor() {
    let mut histogram = new_for_encoding(Encoding::PrometheusHistogramChunk).unwrap();
    histogram
        .add_histogram(
            10,
            &mimir_tsdb::chunkenc::Histogram {
                count: 1,
                sum: 1.0,
                ..Default::default()
            },
        )
        .unwrap();
    let mut lazy = LazyStorageSeriesIterator {
        inner: Box::new(BatchIterator::from_chunks(
            Labels::default(),
            vec![ChunkSlice::new(10, 10, histogram)],
        )),
        current_type: SelectorValueType::None,
    };
    assert_eq!(lazy.next(), SelectorValueType::FloatHistogram);
    let before = snapshot(&mut lazy);
    let (n, vt) = lazy.next_float_batch(&mut [], 0);
    assert_eq!((n, vt), (0, SelectorValueType::Float));
    assert_eq!(snapshot(&mut lazy), before);
}

//! A cancelled query stops decoding a dense series instead of reading it to the end.

mod engine_unit_support;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use mimir_promql::engine::storage::{ChunkIterator, SampleValueKind, Series};
use mimir_promql::engine::{
    Engine, EngineError, EngineOpts, Queryable, StaticSeries, StorageSample,
};
use mimir_promql::labels::Labels;

type CancelSlot = Arc<OnceLock<Arc<AtomicBool>>>;

const CANCEL_AFTER: usize = 3_000;
const DENSE_SAMPLES: usize = 5_000_000;

struct DenseSeries {
    labels: Labels,
    decoded: Arc<AtomicUsize>,
    cancel: CancelSlot,
}

struct DenseIterator {
    decoded: Arc<AtomicUsize>,
    cancel: CancelSlot,
    current: i64,
}

impl Series for DenseSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        Box::new(DenseIterator {
            decoded: Arc::clone(&self.decoded),
            cancel: Arc::clone(&self.cancel),
            current: 0,
        })
    }
}

impl ChunkIterator for DenseIterator {
    fn next(&mut self) -> SampleValueKind {
        let decoded = self.decoded.fetch_add(1, Ordering::SeqCst) + 1;
        if decoded == CANCEL_AFTER {
            if let Some(cancel) = self.cancel.get() {
                cancel.store(true, Ordering::Release);
            }
        }
        if decoded > DENSE_SAMPLES {
            return SampleValueKind::None;
        }
        self.current = decoded as i64;
        SampleValueKind::Float
    }

    fn seek(&mut self, _t: i64) -> SampleValueKind {
        SampleValueKind::None
    }

    fn at(&self) -> StorageSample {
        StorageSample {
            t: self.current,
            f: 1.0,
            ..StorageSample::default()
        }
    }

    fn err(&self) -> Option<String> {
        None
    }
}

fn fixture() -> (Arc<dyn Queryable>, Arc<AtomicUsize>, CancelSlot) {
    let decoded = Arc::new(AtomicUsize::new(0));
    let cancel = Arc::new(OnceLock::new());
    let series = DenseSeries {
        labels: Labels::from_strings(&["__name__", "dense"]),
        decoded: Arc::clone(&decoded),
        cancel: Arc::clone(&cancel),
    };
    (Arc::new(StaticSeries::new(vec![Box::new(series)])), decoded, cancel)
}

#[test]
fn cancelling_a_query_stops_dense_series_decode() {
    let engine = Engine::new(EngineOpts {
        max_samples: 100,
        timeout: Duration::from_secs(60),
        ..EngineOpts::default()
    });
    let (queryable, decoded, cancel) = fixture();
    let query = engine
        .new_instant_query(queryable, None, "dense", DENSE_SAMPLES as i64)
        .expect("query");
    cancel.set(query.cancel_token()).expect("token set once");

    let result = query.exec();
    assert_eq!(Some(EngineError::QueryCanceled), result.error());
    let decoded = decoded.load(Ordering::SeqCst);
    assert!(
        decoded < CANCEL_AFTER + 4 * 1024,
        "decode ran on after cancellation: {decoded} samples"
    );
}

#[test]
fn an_expired_deadline_stops_dense_series_decode() {
    let engine = Engine::new(EngineOpts {
        max_samples: 100,
        timeout: Duration::from_millis(1),
        ..EngineOpts::default()
    });
    let (queryable, decoded, _cancel) = fixture();
    let query = engine
        .new_instant_query(queryable, None, "dense", DENSE_SAMPLES as i64)
        .expect("query");
    std::thread::sleep(Duration::from_millis(5));
    let result = query.exec();
    assert!(matches!(
        result.error(),
        Some(EngineError::QueryTimeout | EngineError::QueryCanceled)
    ));
    assert!(decoded.load(Ordering::SeqCst) < DENSE_SAMPLES);
}

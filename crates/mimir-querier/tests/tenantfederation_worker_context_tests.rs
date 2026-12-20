//! Regression tests: federation worker threads inherit the query's task-local context, the
//! caller's Tokio runtime and propagate error classifications back to the calling thread.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use mimir_proto::client::streaming::{
    memory_consumption_tracker_from_context, with_memory_tracker,
    with_new_series_labels_deduplicator, MemoryConsumptionSource, MemoryConsumptionTracker,
    SeriesDeduplicatorMetrics,
};
use mimir_querier::error_translate_queryable::{ErrorTranslateQueryable, PromqlApiError};
use mimir_querier::memory_tracking_queryable::MemoryTrackingQueryable;
use mimir_querier::tenantfederation::merge_queryable::FederatedMergeQueryable;
use mimir_storage::lazyquery::{Context, LabelHints, Querier, Queryable, SelectHints};
use mimir_storage::series::{
    new_concrete_series, Annotations, Labels, SamplePair, Series, SeriesSet,
};
use mimir_tsdb::matcher::LabelMatcher as TsdbMatcher;

#[derive(Default)]
struct Counters {
    tracker_ok: AtomicUsize,
    runtime_ok: AtomicUsize,
    spawned_done: AtomicUsize,
}

struct ProbeQueryable {
    counters: Arc<Counters>,
}

impl Queryable for ProbeQueryable {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Ok(Box::new(ProbeQuerier {
            counters: Arc::clone(&self.counters),
        }))
    }
}

struct ProbeQuerier {
    counters: Arc<Counters>,
}

struct ChannelSet {
    rx: Mutex<mpsc::Receiver<Arc<dyn Series>>>,
    current: Option<Arc<dyn Series>>,
    finished: bool,
    err: Option<String>,
}

impl SeriesSet for ChannelSet {
    fn next(&mut self) -> bool {
        if self.finished {
            return false;
        }
        self.finished = true;
        let received = self
            .rx
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10));
        match received {
            Ok(series) => {
                self.current = Some(series);
                true
            }
            Err(err) => {
                self.err = Some(format!("spawned task never fed the series set: {err}"));
                false
            }
        }
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.current.clone()
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.err.clone().map(Into::into)
    }

    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

impl Querier for ProbeQuerier {
    fn select(
        &self,
        ctx: &Context,
        _sort_series: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[TsdbMatcher],
    ) -> Box<dyn SeriesSet> {
        let tenant = ctx.tenant_id.clone().unwrap_or_default();
        let labels = Labels::from_pairs([("__name__", "up"), ("src", tenant.as_str())]);
        let tracker = memory_consumption_tracker_from_context()
            .expect("worker thread must carry the per-query memory tracker");
        self.counters.tracker_ok.fetch_add(1, Ordering::SeqCst);
        tracker
            .increase_memory_consumption_by_source(
                labels.byte_size(),
                MemoryConsumptionSource::Labels,
            )
            .expect("charge shared tracker");
        assert!(
            tokio::runtime::Handle::try_current().is_ok(),
            "worker thread must be inside the caller's Tokio runtime"
        );
        self.counters.runtime_ok.fetch_add(1, Ordering::SeqCst);

        let series: Arc<dyn Series> = Arc::new(new_concrete_series(
            labels,
            vec![SamplePair::new(1000, 1.0)],
            Vec::new(),
        ));
        let (tx, rx) = mpsc::channel();
        let counters = Arc::clone(&self.counters);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            counters.spawned_done.fetch_add(1, Ordering::SeqCst);
            let _ = tx.send(series);
        });
        Box::new(ChannelSet {
            rx: Mutex::new(rx),
            current: None,
            finished: false,
            err: None,
        })
    }

    fn label_values(
        &self,
        ctx: &Context,
        _name: &str,
        _hints: Option<&LabelHints>,
        _matchers: &[TsdbMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        if ctx.tenant_id.as_deref() == Some("t3") {
            return Err(mimir_storage::series::StorageError::new(
                mimir_config::limits::new_limit_error(
                    "the query hit the max chunks limit (err-mimir-max-chunks-per-query)",
                ),
            ));
        }
        Ok((vec!["v".to_string()], Annotations::new()))
    }

    fn label_names(
        &self,
        _ctx: &Context,
        _hints: Option<&LabelHints>,
        _matchers: &[TsdbMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((Vec::new(), Annotations::new()))
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

fn ctx_with_tenant(tenant: &str) -> Context {
    Context {
        tenant_id: Some(tenant.to_string()),
        ..Context::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn federation_workers_inherit_query_context_and_runtime() {
    let counters = Arc::new(Counters::default());
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let upstream = Arc::new(MemoryTrackingQueryable::new(
        Arc::new(ProbeQueryable {
            counters: Arc::clone(&counters),
        }),
        None,
    ));
    let federated =
        FederatedMergeQueryable::new(upstream, "__tenant_id__", 0).with_max_concurrency(16);
    let queryable = ErrorTranslateQueryable::new(Arc::new(federated));

    let (series_count, error) = with_memory_tracker(
        Arc::clone(&tracker),
        with_new_series_labels_deduplicator(SeriesDeduplicatorMetrics::new(None), async {
            let querier = queryable.querier(0, 10_000).unwrap();
            let mut set = querier.select(&ctx_with_tenant("t1|t2|t3|t4"), true, None, &[]);
            let mut count = 0;
            while set.next() {
                count += 1;
            }
            (count, set.err())
        }),
    )
    .await;

    assert_eq!(error, None);
    assert_eq!(series_count, 4);
    assert_eq!(counters.tracker_ok.load(Ordering::SeqCst), 4);
    assert_eq!(counters.runtime_ok.load(Ordering::SeqCst), 4);
    assert_eq!(counters.spawned_done.load(Ordering::SeqCst), 4);
    assert!(tracker.peak_estimated_memory_consumption_bytes() > 0);
}

#[test]
fn federation_workers_propagate_error_classification_to_caller() {
    let counters = Arc::new(Counters::default());
    let upstream = Arc::new(ErrorTranslateQueryable::new(Arc::new(ProbeQueryable {
        counters,
    })));
    let federated =
        FederatedMergeQueryable::new(upstream, "__tenant_id__", 0).with_max_concurrency(16);
    let querier = federated.querier(0, 10_000).unwrap();

    let err = querier
        .label_values(&ctx_with_tenant("t1|t2|t3|t4"), "job", None, &[])
        .unwrap_err();
    let classified = PromqlApiError::from_typed(&err);
    assert_eq!(classified.status_code(), 422);
}

#[tokio::test(flavor = "current_thread")]
async fn federation_fan_out_off_the_runtime_thread_lets_spawned_producers_run() {
    let counters = Arc::new(Counters::default());
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let upstream = Arc::new(MemoryTrackingQueryable::new(
        Arc::new(ProbeQueryable {
            counters: Arc::clone(&counters),
        }),
        None,
    ));
    let federated =
        FederatedMergeQueryable::new(upstream, "__tenant_id__", 0).with_max_concurrency(16);
    let queryable = Arc::new(ErrorTranslateQueryable::new(Arc::new(federated)));

    let selecting = with_memory_tracker(
        Arc::clone(&tracker),
        with_new_series_labels_deduplicator(
            SeriesDeduplicatorMetrics::new(None),
            mimir_querier::query_context::run_blocking(move || {
                let querier = queryable.querier(0, 10_000).unwrap();
                let mut set = querier.select(&ctx_with_tenant("t1|t2|t3|t4"), true, None, &[]);
                let mut count = 0;
                while set.next() {
                    count += 1;
                }
                (count, set.err())
            }),
        ),
    );
    let (series_count, error) = tokio::time::timeout(Duration::from_secs(30), selecting)
        .await
        .expect("producers spawned on the current-thread runtime must keep running");

    assert_eq!(error, None);
    assert_eq!(series_count, 4);
    assert_eq!(counters.spawned_done.load(Ordering::SeqCst), 4);
}

struct CountingQueryable {
    series_per_tenant: usize,
    pulled: Arc<AtomicUsize>,
}

struct CountingQuerier {
    series_per_tenant: usize,
    pulled: Arc<AtomicUsize>,
}

struct CountingSet {
    remaining: std::ops::Range<usize>,
    pulled: Arc<AtomicUsize>,
    current: Option<Arc<dyn Series>>,
}

impl SeriesSet for CountingSet {
    fn next(&mut self) -> bool {
        let Some(index) = self.remaining.next() else {
            self.current = None;
            return false;
        };
        self.pulled.fetch_add(1, Ordering::SeqCst);
        let labels =
            Labels::from_pairs([("__name__", "up"), ("i", format!("{index:03}").as_str())]);
        self.current = Some(Arc::new(new_concrete_series(
            labels,
            vec![SamplePair::new(1000, 1.0)],
            Vec::new(),
        )));
        true
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.current.clone()
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        None
    }

    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

impl Queryable for CountingQueryable {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Ok(Box::new(CountingQuerier {
            series_per_tenant: self.series_per_tenant,
            pulled: Arc::clone(&self.pulled),
        }))
    }
}

impl Querier for CountingQuerier {
    fn select(
        &self,
        _ctx: &Context,
        _sort_series: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[TsdbMatcher],
    ) -> Box<dyn SeriesSet> {
        Box::new(CountingSet {
            remaining: 0..self.series_per_tenant,
            pulled: Arc::clone(&self.pulled),
            current: None,
        })
    }

    fn label_values(
        &self,
        _ctx: &Context,
        _name: &str,
        _hints: Option<&LabelHints>,
        _matchers: &[TsdbMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((Vec::new(), Annotations::new()))
    }

    fn label_names(
        &self,
        _ctx: &Context,
        _hints: Option<&LabelHints>,
        _matchers: &[TsdbMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((Vec::new(), Annotations::new()))
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

#[test]
fn federation_merges_tenant_series_lazily_instead_of_draining_every_tenant() {
    let pulled = Arc::new(AtomicUsize::new(0));
    let upstream = Arc::new(CountingQueryable {
        series_per_tenant: 50,
        pulled: Arc::clone(&pulled),
    });
    let federated =
        FederatedMergeQueryable::new(upstream, "__tenant_id__", 0).with_max_concurrency(4);
    let querier = federated.querier(0, 10_000).unwrap();

    let mut set = querier.select(&ctx_with_tenant("t1|t2|t3|t4"), true, None, &[]);
    assert!(set.next());
    let pulled_for_first_series = pulled.load(Ordering::SeqCst);
    assert!(
        pulled_for_first_series <= 4 + 1,
        "federation retained {pulled_for_first_series} series before the first one was consumed"
    );

    let mut labels = vec![set.at().unwrap().labels()];
    while set.next() {
        labels.push(set.at().unwrap().labels());
    }
    assert_eq!(set.err(), None);
    assert_eq!(labels.len(), 200);
    assert!(labels.windows(2).all(|pair| pair[0] <= pair[1]));
    assert_eq!(pulled.load(Ordering::SeqCst), 200);
}

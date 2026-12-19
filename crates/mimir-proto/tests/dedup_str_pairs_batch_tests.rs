//! Parity tests for SeriesLabelsDeduplicator::deduplicate_str_pairs_batch.
//!
//! The batch entry point is compared against the two existing per-series
//! entry points over identical inputs, checking labels, fingerprints, metrics,
//! memory accounting, and collision handling.

use std::sync::Arc;

use mimir_proto::client::streaming::{
    LimitError, MemoryConsumptionTracker, SeriesDeduplicatorMetrics, SeriesLabelsDeduplicator,
};
use mimir_proto::compat::{from_label_pairs_to_labels, LabelAdapter, PromLabels, SharedPromLabels};
use mimir_proto::cortexpb;

type StrPairs = Vec<(&'static str, &'static str)>;
type Batch = Vec<StrPairs>;

#[derive(Debug, PartialEq)]
struct RunResult {
    labels: Vec<PromLabels>,
    fingerprints: Vec<u64>,
    error: Option<String>,
    metrics_processed: u64,
    metrics_deduplicated: u64,
    memory_bytes: u64,
    series_count: usize,
    unique_series_len: usize,
    has_conflicts: bool,
    collision_bucket_len: usize,
}

fn make_dedup(custom_hash: bool) -> (SeriesLabelsDeduplicator, SeriesDeduplicatorMetrics) {
    let metrics = SeriesDeduplicatorMetrics::new(None);
    let dedup = if custom_hash {
        SeriesLabelsDeduplicator::with_hash_func(metrics.clone(), Box::new(|_| 42))
    } else {
        SeriesLabelsDeduplicator::new(metrics.clone())
    };
    (dedup, metrics)
}

fn make_tracker(limit: Option<u64>) -> MemoryConsumptionTracker {
    match limit {
        Some(limit) => MemoryConsumptionTracker::new_with_details(limit, None, "test", None),
        None => MemoryConsumptionTracker::unlimited(),
    }
}

fn finish(
    dedup: &SeriesLabelsDeduplicator,
    metrics: &SeriesDeduplicatorMetrics,
    tracker: &MemoryConsumptionTracker,
    out: Vec<(SharedPromLabels, u64)>,
    result: Result<(), LimitError>,
    custom_hash: bool,
) -> RunResult {
    let (labels, fingerprints): (Vec<_>, Vec<_>) = out.into_iter().unzip();
    RunResult {
        labels: labels
            .into_iter()
            .map(|shared| shared.to_prom_labels())
            .collect(),
        fingerprints,
        error: result.err().map(|err| err.0),
        metrics_processed: metrics.series_labels_total.get() as u64,
        metrics_deduplicated: metrics.series_labels_deduplicated.get() as u64,
        memory_bytes: tracker.current_estimated_memory_consumption_bytes(),
        series_count: dedup.series_count(),
        unique_series_len: dedup.unique_series_len(),
        has_conflicts: dedup.has_conflicts(),
        collision_bucket_len: if custom_hash {
            dedup.conflict_bucket_len(42)
        } else {
            0
        },
    }
}

fn run_str_pairs_batch(batches: &Batch, limit: Option<u64>, custom_hash: bool) -> RunResult {
    let (dedup, metrics) = make_dedup(custom_hash);
    let tracker = make_tracker(limit);
    let refs: Vec<&[(&str, &str)]> = batches.iter().map(Vec::as_slice).collect();
    let mut out = Vec::new();
    let result = dedup.deduplicate_str_pairs_batch(&refs, &tracker, &mut out);
    finish(&dedup, &metrics, &tracker, out, result, custom_hash)
}

fn run_adapters(batches: &Batch, limit: Option<u64>, custom_hash: bool) -> RunResult {
    let (dedup, metrics) = make_dedup(custom_hash);
    let tracker = make_tracker(limit);
    let mut out = Vec::new();
    let mut result = Ok(());
    for batch in batches {
        let adapters: Vec<LabelAdapter> = batch
            .iter()
            .map(|&(name, value)| LabelAdapter::new(name, value))
            .collect();
        match dedup.deduplicate_adapters_shared(&adapters, &tracker) {
            Ok(value) => out.push(value),
            Err(err) => {
                result = Err(err);
                break;
            }
        }
    }
    finish(&dedup, &metrics, &tracker, out, result, custom_hash)
}

fn run_label_pairs(batches: &Batch, limit: Option<u64>, custom_hash: bool) -> RunResult {
    let (dedup, metrics) = make_dedup(custom_hash);
    let tracker = make_tracker(limit);
    let mut out = Vec::new();
    let mut result = Ok(());
    for batch in batches {
        let pairs: Vec<cortexpb::LabelPair> = batch
            .iter()
            .map(|&(name, value)| cortexpb::LabelPair::from_strs(name, value))
            .collect();
        match dedup.deduplicate_label_pairs_shared(&pairs, &tracker) {
            Ok(value) => out.push(value),
            Err(err) => {
                result = Err(err);
                break;
            }
        }
    }
    finish(&dedup, &metrics, &tracker, out, result, custom_hash)
}

fn assert_all_paths_match(batches: &Batch, limit: Option<u64>, custom_hash: bool, case: &str) {
    let batch = run_str_pairs_batch(batches, limit, custom_hash);
    let adapters = run_adapters(batches, limit, custom_hash);
    let label_pairs = run_label_pairs(batches, limit, custom_hash);
    assert_eq!(batch, adapters, "{case}: batch vs adapters");
    assert_eq!(batch, label_pairs, "{case}: batch vs label pairs");
}

fn pair_size(pairs: &StrPairs) -> u64 {
    let encoded: Vec<cortexpb::LabelPair> = pairs
        .iter()
        .map(|&(name, value)| cortexpb::LabelPair::from_strs(name, value))
        .collect();
    from_label_pairs_to_labels(&encoded).byte_size() as u64
}

#[test]
fn sorted_batches_match_existing_paths_for_labels_fingerprints_and_metrics() {
    let batches: Batch = vec![
        vec![
            ("__name__", "http_requests_total"),
            ("instance", "10.0.0.1:8080"),
            ("job", "api"),
        ],
        vec![("__name__", "up"), ("job", "api"), ("zone", "us-east-1")],
        // Repeat the first and second series: these must be deduplicated.
        vec![
            ("__name__", "http_requests_total"),
            ("instance", "10.0.0.1:8080"),
            ("job", "api"),
        ],
        vec![("__name__", "up"), ("job", "api"), ("zone", "us-east-1")],
    ];
    assert_all_paths_match(&batches, None, false, "sorted");

    let batch = run_str_pairs_batch(&batches, None, false);
    assert_eq!(batch.error, None);
    assert_eq!(batch.metrics_processed, 4);
    assert_eq!(batch.metrics_deduplicated, 2);
    assert_eq!(batch.series_count, 2);
    assert_eq!(batch.unique_series_len, 2);
    assert!(!batch.has_conflicts);
    for labels in &batch.labels {
        assert!(!labels.labels.is_empty());
    }
}

#[test]
fn unsorted_batches_are_canonicalized_identically_on_all_paths() {
    let batches: Batch = vec![
        vec![("job", "api"), ("instance", "a"), ("__name__", "up")],
        vec![("zone", "z"), ("job", "api"), ("__name__", "up")],
        vec![("__name__", "up"), ("instance", "a"), ("job", "api")],
        vec![("instance", "a"), ("__name__", "up"), ("job", "api")],
    ];
    assert_all_paths_match(&batches, None, false, "unsorted");

    let batch = run_str_pairs_batch(&batches, None, false);
    assert_eq!(batch.series_count, 2);
    assert_eq!(batch.metrics_processed, 4);
    assert_eq!(batch.metrics_deduplicated, 2);
    assert!(batch
        .labels
        .iter()
        .all(|labels| labels.labels.windows(2).all(|w| w[0].name <= w[1].name)));

    assert_eq!(batch.labels[0], batch.labels[2]);
    assert_eq!(batch.fingerprints[0], batch.fingerprints[2]);
    assert_ne!(batch.fingerprints[1], batch.fingerprints[3]);
}

#[test]
fn duplicate_label_names_are_preserved_and_match_existing_paths() {
    let batches: Batch = vec![
        vec![
            ("__name__", "duplicate_names"),
            ("job", "first"),
            ("job", "second"),
            ("job", "first"),
        ],
        vec![
            ("job", "first"),
            ("job", "second"),
            ("job", "first"),
            ("__name__", "duplicate_names"),
        ],
        // Same multiset of names with a different value ordering.
        vec![
            ("__name__", "duplicate_names"),
            ("job", "second"),
            ("job", "first"),
            ("job", "first"),
        ],
    ];
    assert_all_paths_match(&batches, None, false, "duplicate labels");

    let batch = run_str_pairs_batch(&batches, None, false);
    assert_eq!(batch.series_count, 2);
    assert_eq!(batch.labels[0].labels.len(), 4);
    assert_eq!(batch.labels[0].labels[1].name, "job");
    assert_eq!(batch.labels[0].labels[2].name, "job");
    assert_eq!(batch.metrics_deduplicated, 1);
    assert_ne!(batch.fingerprints[0], batch.fingerprints[2]);
}

#[test]
fn empty_batches_and_empty_label_sets_match_existing_paths() {
    let batches: Batch = vec![vec![], vec![], vec![("job", "api")], vec![]];
    assert_all_paths_match(&batches, None, false, "empty");

    let batch = run_str_pairs_batch(&batches, None, false);
    assert_eq!(batch.error, None);
    assert_eq!(batch.labels[0], PromLabels::default());
    assert_eq!(batch.labels[0], batch.labels[1]);
    assert_eq!(batch.labels[1], batch.labels[3]);
    assert_eq!(batch.fingerprints[0], batch.fingerprints[1]);
    assert_eq!(batch.fingerprints[1], batch.fingerprints[3]);
    assert_eq!(batch.metrics_processed, 4);
    assert_eq!(batch.metrics_deduplicated, 2);
    assert_eq!(batch.series_count, 2);

    // A single empty batch must also match and return one result.
    let only_empty: Batch = vec![vec![]];
    assert_all_paths_match(&only_empty, None, false, "single empty");
}

#[test]
fn custom_hash_collisions_match_and_return_canonical_fingerprints() {
    let batches: Batch = vec![
        vec![("__name__", "metric_one"), ("job", "api")],
        vec![("__name__", "metric_two"), ("job", "api")],
        vec![("__name__", "metric_one"), ("job", "api")],
        vec![("__name__", "metric_two"), ("job", "api")],
    ];
    assert_all_paths_match(&batches, None, true, "custom hash collision");

    let batch = run_str_pairs_batch(&batches, None, true);
    assert_eq!(batch.error, None);
    assert_eq!(batch.series_count, 2);
    assert_eq!(batch.unique_series_len, 1);
    assert!(batch.has_conflicts);
    assert_eq!(batch.collision_bucket_len, 1);
    assert_eq!(batch.metrics_processed, 4);
    assert_eq!(batch.metrics_deduplicated, 2);
    // The custom key is 42 for both, but returned fingerprints are the real
    // canonical label hashes.
    assert_ne!(batch.fingerprints[0], 42);
    assert_ne!(batch.fingerprints[1], 42);
    assert_ne!(batch.fingerprints[0], batch.fingerprints[1]);
    assert_eq!(batch.fingerprints[0], batch.labels[0].hash());
    assert_eq!(batch.fingerprints[1], batch.labels[1].hash());
    assert_eq!(batch.fingerprints[2], batch.fingerprints[0]);
    assert_eq!(batch.fingerprints[3], batch.fingerprints[1]);
}

#[test]
fn memory_tracker_first_insert_error_matches_existing_paths() {
    let batch: Batch = vec![vec![
        ("__name__", "memory_pressure"),
        ("job", "api"),
        ("instance", "10.0.0.1:8080"),
    ]];
    let size = pair_size(&batch[0]);
    assert!(size > 1);
    let limit = Some(size - 1);

    assert_all_paths_match(&batch, limit, false, "first-insert memory error");
    let got = run_str_pairs_batch(&batch, limit, false);
    assert!(got.error.is_some());
    assert!(got.error.as_deref().unwrap().contains("memory"));
    assert!(got.labels.is_empty());
    assert!(got.fingerprints.is_empty());
    assert_eq!(got.memory_bytes, 0);
    assert_eq!(got.metrics_processed, 1);
    assert_eq!(got.metrics_deduplicated, 0);
    assert_eq!(got.series_count, 0);
}

#[test]
fn memory_tracker_mid_batch_error_matches_existing_paths_and_preserves_order() {
    let batches: Batch = vec![
        vec![("__name__", "small"), ("job", "api")],
        vec![
            ("__name__", "much_larger_series_that_cannot_fit"),
            ("instance", "a-much-longer-instance-name:8080"),
            ("job", "api"),
            ("zone", "us-east-1"),
        ],
        vec![("__name__", "never_reached"), ("job", "api")],
    ];
    let first_size = pair_size(&batches[0]);
    let limit = Some(first_size);

    assert_all_paths_match(&batches, limit, false, "mid-batch memory error");
    let got = run_str_pairs_batch(&batches, limit, false);
    assert!(got.error.is_some());
    assert_eq!(got.labels.len(), 1);
    assert_eq!(got.fingerprints.len(), 1);
    assert_eq!(got.memory_bytes, first_size);
    assert_eq!(got.metrics_processed, 2);
    assert_eq!(got.metrics_deduplicated, 0);
    assert_eq!(got.series_count, 1);

    // Retrying after the error must not turn the failed second insert into an
    // uncharged hit.
    let retry = run_str_pairs_batch(&batches, Some(first_size), false);
    assert_eq!(retry, got);
}

#[test]
fn custom_hash_collision_memory_error_does_not_publish_conflict_entry() {
    let batches: Batch = vec![
        vec![("__name__", "first_collision"), ("job", "api")],
        vec![("__name__", "second_collision"), ("job", "api")],
    ];
    let total = pair_size(&batches[0]) + pair_size(&batches[1]);
    let limit = Some(total - 1);

    assert_all_paths_match(&batches, limit, true, "collision memory error");
    let got = run_str_pairs_batch(&batches, limit, true);
    assert!(got.error.is_some());
    assert_eq!(got.labels.len(), 1);
    assert_eq!(got.series_count, 1);
    assert_eq!(got.unique_series_len, 1);
    assert_eq!(got.collision_bucket_len, 0);
    assert_eq!(got.metrics_processed, 2);
    assert_eq!(got.metrics_deduplicated, 0);
    assert_eq!(got.memory_bytes, pair_size(&batches[0]));
}

#[test]
fn same_instance_cross_api_calls_share_arcs_and_metrics() {
    let metrics = SeriesDeduplicatorMetrics::new(None);
    let dedup = SeriesLabelsDeduplicator::new(metrics.clone());
    let tracker = MemoryConsumptionTracker::unlimited();

    let sorted = [("__name__", "shared"), ("job", "api")];
    let unsorted = [("job", "api"), ("__name__", "shared")];
    let adapters: Vec<LabelAdapter> = sorted
        .iter()
        .map(|&(name, value)| LabelAdapter::new(name, value))
        .collect();
    let pairs: Vec<cortexpb::LabelPair> = sorted
        .iter()
        .map(|&(name, value)| cortexpb::LabelPair::from_strs(name, value))
        .collect();

    let mut first = Vec::new();
    dedup
        .deduplicate_str_pairs_batch(&[sorted.as_slice()], &tracker, &mut first)
        .unwrap();
    let (from_str, str_hash) = first.pop().unwrap();
    assert_eq!(str_hash, from_str.hash());

    let (from_adapters, adapters_hash) = dedup
        .deduplicate_adapters_shared(&adapters, &tracker)
        .unwrap();
    let (from_pairs, pairs_hash) = dedup
        .deduplicate_label_pairs_shared(&pairs, &tracker)
        .unwrap();
    let mut unsorted_out = Vec::new();
    dedup
        .deduplicate_str_pairs_batch(&[unsorted.as_slice()], &tracker, &mut unsorted_out)
        .unwrap();
    let (from_unsorted, unsorted_hash) = unsorted_out.pop().unwrap();

    assert!(SharedPromLabels::ptr_eq(&from_str, &from_adapters));
    assert!(SharedPromLabels::ptr_eq(&from_str, &from_pairs));
    assert!(SharedPromLabels::ptr_eq(&from_str, &from_unsorted));
    assert_eq!(str_hash, adapters_hash);
    assert_eq!(str_hash, pairs_hash);
    assert_eq!(str_hash, unsorted_hash);
    assert_eq!(dedup.series_count(), 1);
    assert_eq!(metrics.series_labels_total.get() as u64, 4);
    assert_eq!(metrics.series_labels_deduplicated.get() as u64, 3);
}

#[test]
fn batch_output_is_appended_in_input_order_and_deterministic() {
    let batches: Batch = vec![
        vec![("__name__", "one"), ("job", "api")],
        vec![("__name__", "two"), ("job", "api")],
        vec![("__name__", "one"), ("job", "api")],
    ];
    let first = run_str_pairs_batch(&batches, None, false);
    let second = run_str_pairs_batch(&batches, None, false);
    assert_eq!(first, second);

    let metrics = SeriesDeduplicatorMetrics::new(None);
    let dedup = SeriesLabelsDeduplicator::new(metrics);
    let tracker = MemoryConsumptionTracker::unlimited();
    let refs: Vec<&[(&str, &str)]> = batches.iter().map(Vec::as_slice).collect();
    let mut out = vec![(SharedPromLabels::empty(), 12345)];
    dedup
        .deduplicate_str_pairs_batch(&refs, &tracker, &mut out)
        .unwrap();
    assert_eq!(out.len(), 4);
    assert_eq!(out[0].1, 12345);
    for (i, (labels, fingerprint)) in first
        .labels
        .iter()
        .zip(first.fingerprints.iter().copied())
        .enumerate()
    {
        assert_eq!(&out[i + 1].0.to_prom_labels(), labels);
        assert_eq!(out[i + 1].1, fingerprint);
    }
    assert!(SharedPromLabels::ptr_eq(&out[1].0, &out[3].0));
    assert_eq!(out[1].1, out[3].1);
}

struct ReentrantLimitError {
    message: String,
    series_count: usize,
}

thread_local! {
    static REENTRANT_HASH_DEDUP: std::cell::RefCell<Option<Arc<SeriesLabelsDeduplicator>>> =
        const { std::cell::RefCell::new(None) };
    static REENTRANT_ERROR_DEDUP: std::cell::RefCell<Option<Arc<SeriesLabelsDeduplicator>>> =
        const { std::cell::RefCell::new(None) };
}

impl From<LimitError> for ReentrantLimitError {
    fn from(err: LimitError) -> Self {
        let series_count = REENTRANT_ERROR_DEDUP.with(|dedup| {
            dedup
                .borrow()
                .as_ref()
                .expect("re-entrant error conversion deduplicator")
                .series_count()
        });
        Self {
            message: err.0,
            series_count,
        }
    }
}

fn run_with_deadlock_timeout(name: &str, f: impl FnOnce() + Send + 'static) {
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        f();
        let _ = done_tx.send(());
    });
    done_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap_or_else(|_| panic!("{name} deadlocked"));
}

#[test]
fn callbacks_and_custom_hashers_may_reenter_series_count_without_deadlock() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    run_with_deadlock_timeout("custom hasher", || {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_in_hash = Arc::clone(&calls);
        let dedup = Arc::new(SeriesLabelsDeduplicator::with_hash_func(
            SeriesDeduplicatorMetrics::new(None),
            Box::new(move |_| {
                REENTRANT_HASH_DEDUP.with(|slot| {
                    assert_eq!(
                        slot.borrow()
                            .as_ref()
                            .expect("re-entrant hash deduplicator")
                            .series_count(),
                        0
                    );
                });
                calls_in_hash.fetch_add(1, Ordering::SeqCst);
                42
            }),
        ));
        REENTRANT_HASH_DEDUP.with(|slot| {
            *slot.borrow_mut() = Some(Arc::clone(&dedup));
        });

        let mut out = Vec::new();
        dedup
            .deduplicate_str_pairs_batch(
                &[&[("__name__", "one"), ("job", "api")]],
                &MemoryConsumptionTracker::unlimited(),
                &mut out,
            )
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    });

    run_with_deadlock_timeout("custom error conversion", || {
        let dedup = Arc::new(SeriesLabelsDeduplicator::new(
            SeriesDeduplicatorMetrics::new(None),
        ));
        REENTRANT_ERROR_DEDUP.with(|slot| {
            *slot.borrow_mut() = Some(Arc::clone(&dedup));
        });
        let pairs: Vec<(&str, &str)> = vec![("__name__", "first")];
        let limit = pair_size(&pairs) - 1;
        let tracker = MemoryConsumptionTracker::new(limit, None);
        let batches: Vec<&[(&str, &str)]> = vec![&pairs];
        let mut out = Vec::new();
        let err: ReentrantLimitError = dedup
            .deduplicate_str_pairs_batch_with(&batches, &tracker, &mut out, |_, _| {
                Ok::<(), ReentrantLimitError>(())
            })
            .unwrap_err();
        assert_eq!(err.series_count, 0);
        assert!(err.message.contains("memory"));
    });

    run_with_deadlock_timeout("after_each", || {
        let dedup = Arc::new(SeriesLabelsDeduplicator::new(
            SeriesDeduplicatorMetrics::new(None),
        ));
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_in_callback = Arc::clone(&calls);
        let dedup_in_callback = Arc::clone(&dedup);
        let mut out = Vec::new();
        dedup
            .deduplicate_str_pairs_batch_with(
                &[&[("__name__", "one"), ("job", "api")]],
                &MemoryConsumptionTracker::unlimited(),
                &mut out,
                move |_, _| {
                    assert_eq!(dedup_in_callback.series_count(), 1);
                    calls_in_callback.fetch_add(1, Ordering::SeqCst);
                    Ok::<(), LimitError>(())
                },
            )
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    });
}

#[derive(Clone, Debug, PartialEq)]
struct LegacyOutcome {
    labels: PromLabels,
    fingerprint: u64,
    stored_id: usize,
}

struct LegacyDedup {
    custom_hash: bool,
    unique: std::collections::HashMap<u64, (usize, PromLabels)>,
    conflicts: std::collections::HashMap<u64, Vec<(usize, PromLabels)>>,
    next_id: usize,
    processed: u64,
    deduplicated: u64,
    charged_bytes: u64,
    limit: Option<u64>,
}

impl LegacyDedup {
    fn new(custom_hash: bool, limit: Option<u64>) -> Self {
        Self {
            custom_hash,
            unique: Default::default(),
            conflicts: Default::default(),
            next_id: 0,
            processed: 0,
            deduplicated: 0,
            charged_bytes: 0,
            limit,
        }
    }

    fn run(&mut self, pairs: &[(&str, &str)]) -> Result<LegacyOutcome, String> {
        self.processed += 1;
        let mut labels: Vec<_> = pairs
            .iter()
            .map(|&(name, value)| mimir_proto::compat::PromLabel {
                name: name.to_string(),
                value: value.to_string(),
            })
            .collect();
        labels.sort_by(|a, b| a.name.cmp(&b.name));
        let labels = PromLabels { labels };
        let fingerprint = if self.custom_hash { 42 } else { labels.hash() };

        let found = if let Some((uid, existing)) = self.unique.get(&fingerprint) {
            if existing == &labels {
                Some((*uid, existing))
            } else {
                self.conflicts
                    .get(&fingerprint)
                    .and_then(|bucket| bucket.iter().find(|(_, l)| l == &labels))
                    .map(|(id, l)| (*id, l))
            }
        } else {
            None
        };
        if let Some((id, existing)) = found {
            self.deduplicated += 1;
            let canonical = if self.custom_hash {
                existing.hash()
            } else {
                fingerprint
            };
            return Ok(LegacyOutcome {
                labels: existing.clone(),
                fingerprint: canonical,
                stored_id: id,
            });
        }

        let cost = labels.byte_size() as u64;
        if let Some(limit) = self.limit {
            if self.charged_bytes.saturating_add(cost) > limit {
                return Err(format!(
                    "the query exceeded the maximum allowed estimated amount of memory consumed by a single query (limit: {limit} bytes) (err-mimir-max-estimated-memory-consumption-per-query). Consider reducing the time range and/or number of series selected by the query. One way to reduce the number of selected series is to add more label matchers to the query. Otherwise, to adjust the related per-tenant limit, configure -querier.max-estimated-memory-consumption-per-query, or contact your service administrator."
                ));
            }
        }
        self.charged_bytes += cost;
        let id = self.next_id;
        self.next_id += 1;
        if let std::collections::hash_map::Entry::Vacant(entry) = self.unique.entry(fingerprint) {
            entry.insert((id, labels.clone()));
        } else {
            self.conflicts
                .entry(fingerprint)
                .or_default()
                .push((id, labels.clone()));
        }
        let canonical = if self.custom_hash {
            labels.hash()
        } else {
            fingerprint
        };
        Ok(LegacyOutcome {
            labels,
            fingerprint: canonical,
            stored_id: id,
        })
    }
}

fn make_pool(seed: u64) -> Vec<Vec<(String, String)>> {
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    let mut rng = StdRng::seed_from_u64(seed);
    let mut pool = Vec::new();
    for i in 0..50 {
        let n = rng.gen_range(0..=8);
        let mut set = Vec::new();
        for j in 0..n {
            set.push((
                format!("name_{}_{}", j, rng.gen_range(0..4)),
                if rng.gen_ratio(1, 5) {
                    String::new()
                } else {
                    format!("value_{i}_{j}_{}", rng.gen_range(0..7))
                },
            ));
        }
        pool.push(set);
    }
    pool
}

#[test]
fn dedup_matches_legacy_oracle_randomized() {
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    let mut rng = StdRng::seed_from_u64(0x7f_1e6ac7);

    for scenario in 0..500 {
        let pool = make_pool(scenario as u64);
        let series_count = rng.gen_range(1..=200);
        let mut batches: Vec<Vec<(&str, &str)>> = Vec::with_capacity(series_count);
        for _ in 0..series_count {
            let mut set = pool[rng.gen_range(0..pool.len())].clone();
            if rng.gen_ratio(1, 3) {
                set.reverse();
            }
            if rng.gen_ratio(1, 10) {
                set.push(("dup".to_string(), format!("{}", rng.gen_range(0..3))));
            }
            let leaked: Vec<(&'static str, &'static str)> = set
                .iter()
                .map(|(n, v)| {
                    let n: &'static str = Box::leak(n.clone().into_boxed_str());
                    let v: &'static str = Box::leak(v.clone().into_boxed_str());
                    (n, v)
                })
                .collect();
            batches.push(leaked);
        }

        let custom_hash = rng.gen_ratio(1, 4);
        let limit = if rng.gen_ratio(1, 4) {
            Some(rng.gen_range(0..3000))
        } else {
            None
        };
        let mut legacy = LegacyDedup::new(custom_hash, limit);
        let mut legacy_results = Vec::new();
        let mut legacy_err = None;
        let mut legacy_err_idx = usize::MAX;
        for (i, batch) in batches.iter().enumerate() {
            match legacy.run(batch) {
                Ok(out) => legacy_results.push(out),
                Err(err) => {
                    legacy_err = Some(err);
                    legacy_err_idx = i;
                    break;
                }
            }
        }

        let (dedup, metrics) = make_dedup(custom_hash);
        let tracker = make_tracker(limit);
        let refs: Vec<&[(&str, &str)]> = batches.iter().map(Vec::as_slice).collect();
        let mut out = Vec::new();
        let result = dedup.deduplicate_str_pairs_batch(&refs, &tracker, &mut out);
        let rust_err = result.as_ref().err().map(|err| err.0.clone());
        let rust_err_idx = if rust_err.is_some() {
            out.len()
        } else {
            usize::MAX
        };

        assert_eq!(rust_err, legacy_err, "{scenario}");
        assert_eq!(rust_err_idx, legacy_err_idx, "{scenario}");
        assert_eq!(out.len(), legacy_results.len(), "{scenario}");
        for (i, (rust, expected)) in out.iter().zip(legacy_results.iter()).enumerate() {
            assert_eq!(&rust.0.to_prom_labels(), &expected.labels, "{scenario}/{i}");
            assert_eq!(rust.1, expected.fingerprint, "{scenario}/{i}");
            for (j, other) in out.iter().enumerate() {
                assert_eq!(
                    SharedPromLabels::ptr_eq(&rust.0, &other.0),
                    expected.stored_id == legacy_results[j].stored_id,
                    "{scenario}/{i}/{j}"
                );
            }
        }
        assert_eq!(
            metrics.series_labels_total.get() as u64,
            legacy.processed,
            "{scenario}"
        );
        assert_eq!(
            metrics.series_labels_deduplicated.get() as u64,
            legacy.deduplicated,
            "{scenario}"
        );
        assert_eq!(
            tracker.current_estimated_memory_consumption_bytes(),
            legacy.charged_bytes,
            "{scenario}"
        );
        assert_eq!(
            dedup.series_count(),
            legacy.unique.len() + legacy.conflicts.values().map(Vec::len).sum::<usize>(),
            "{scenario}"
        );
        assert_eq!(dedup.unique_series_len(), legacy.unique.len(), "{scenario}");
        assert_eq!(
            dedup.has_conflicts(),
            !legacy.conflicts.is_empty(),
            "{scenario}"
        );
        assert_eq!(
            dedup.conflict_bucket_len(42),
            if custom_hash {
                legacy.conflicts.get(&42).map_or(0, Vec::len)
            } else {
                0
            },
            "{scenario}"
        );

        if scenario < 80 {
            let adapter_dedup = make_dedup(custom_hash).0;
            let adapter_tracker = make_tracker(limit);
            let pair_dedup = make_dedup(custom_hash).0;
            let pair_tracker = make_tracker(limit);
            let mut adapter_err = None;
            let mut pair_err = None;
            let mut adapter_out = Vec::new();
            let mut pair_out = Vec::new();
            for (i, set) in batches.iter().enumerate() {
                let adapters: Vec<LabelAdapter> =
                    set.iter().map(|&(n, v)| LabelAdapter::new(n, v)).collect();
                if adapter_err.is_none() {
                    match adapter_dedup.deduplicate_adapters_shared(&adapters, &adapter_tracker) {
                        Ok(value) => adapter_out.push(value),
                        Err(err) => adapter_err = Some((i, err.0)),
                    }
                }
                let pairs: Vec<cortexpb::LabelPair> = set
                    .iter()
                    .map(|&(n, v)| cortexpb::LabelPair::from_strs(n, v))
                    .collect();
                if pair_err.is_none() {
                    match pair_dedup.deduplicate_label_pairs_shared(&pairs, &pair_tracker) {
                        Ok(value) => pair_out.push(value),
                        Err(err) => pair_err = Some((i, err.0)),
                    }
                }
            }
            assert_eq!(
                adapter_err.as_ref().map(|(i, _)| *i),
                legacy_err.as_ref().map(|_| legacy_err_idx),
                "{scenario}"
            );
            assert_eq!(
                pair_err.as_ref().map(|(i, _)| *i),
                legacy_err.as_ref().map(|_| legacy_err_idx),
                "{scenario}"
            );
            assert_eq!(adapter_out.len(), legacy_results.len(), "{scenario}");
            assert_eq!(pair_out.len(), legacy_results.len(), "{scenario}");
            for (i, expected) in legacy_results.iter().enumerate() {
                assert_eq!(
                    &adapter_out[i].0.to_prom_labels(),
                    &expected.labels,
                    "{scenario}/{i}"
                );
                assert_eq!(adapter_out[i].1, expected.fingerprint, "{scenario}/{i}");
                assert_eq!(
                    &pair_out[i].0.to_prom_labels(),
                    &expected.labels,
                    "{scenario}/{i}"
                );
                assert_eq!(pair_out[i].1, expected.fingerprint, "{scenario}/{i}");
            }
        }
    }
}

#[test]
fn dedup_oversize_series_charged_and_deduped() {
    let huge = "z".repeat((1 << 24) + 1);
    let shorter = "z".repeat(1 << 24);
    let dedup = SeriesLabelsDeduplicator::new(SeriesDeduplicatorMetrics::new(None));
    let tracker = MemoryConsumptionTracker::unlimited();
    let huge_pairs = [("k", huge.as_str())];
    let shorter_pairs = [("k", shorter.as_str())];
    let (first, first_fp) = dedup
        .deduplicate_str_pairs_shared(&huge_pairs, &tracker)
        .unwrap();
    let charged = tracker.current_estimated_memory_consumption_bytes();
    assert_eq!(charged, first.byte_size() as u64);
    let (second, _) = dedup
        .deduplicate_str_pairs_shared(&huge_pairs, &tracker)
        .unwrap();
    assert!(SharedPromLabels::ptr_eq(&first, &second));
    assert_eq!(
        tracker.current_estimated_memory_consumption_bytes(),
        charged
    );
    assert_eq!(
        first.try_valid_stringlabels().unwrap_err(),
        "string too long to encode as label"
    );
    let (distinct, distinct_fp) = dedup
        .deduplicate_str_pairs_shared(&shorter_pairs, &tracker)
        .unwrap();
    assert!(!SharedPromLabels::ptr_eq(&first, &distinct));
    assert_ne!(first_fp, distinct_fp);
    assert_eq!(dedup.series_count(), 2);
}

//! Ported distributor middleware tests.
//!
//! Upstream:
//! - pkg/distributor/distributor_compartments_test.go
//! - pkg/distributor/distributor_max_series_limit_test.go
//! - pkg/distributor/distributor_merge_middleware_test.go
//! - pkg/distributor/distributor_validation_middleware_test.go

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mimir_common::compartments::{tenant_id_with_read_compartment, TopicRouter};
use mimir_config::{LimitsConfig, ModelDuration, Overrides};
use mimir_distributor::compartments::UserSeries;
use mimir_distributor::distributor_middleware::*;
use mimir_distributor::errors::{
    ActiveSeriesLimitedError, Error as _, IngesterPushError, PushError, ValidationError,
};
use mimir_distributor::push::PushFunc;
use mimir_proto::compat::{non_stable_hash, LabelAdapter};
use mimir_proto::cortexpb::{
    self, histogram, ErrorCause, Exemplar, Histogram, LabelPair, MetricMetadata, Sample,
    TimeSeries, WriteRequest,
};
use mimir_proto::timeseries::{PreallocTimeseries, PreallocWriteRequest};
use prometheus::{CounterVec, Opts, Registry};

fn lp(name: &str, value: &str) -> LabelPair {
    LabelPair::from_strs(name, value)
}
fn sample(timestamp_ms: i64, value: f64) -> Sample {
    Sample {
        value,
        timestamp_ms,
    }
}

fn exemplar(labels: &[(&str, &str)], timestamp_ms: i64, value: f64) -> Exemplar {
    Exemplar {
        labels: labels.iter().map(|(n, v)| lp(n, v)).collect(),
        value,
        timestamp_ms,
    }
}

fn histogram_at(timestamp: i64, buckets: usize) -> Histogram {
    Histogram {
        count: Some(histogram::Count::CountInt(12)),
        zero_count: Some(histogram::ZeroCount::ZeroCountInt(0)),
        schema: 0,
        positive_spans: vec![cortexpb::BucketSpan {
            offset: 1,
            length: buckets as u32,
        }],
        positive_deltas: vec![1; buckets],
        timestamp,
        ..Default::default()
    }
}

fn ts(
    labels: &[(&str, &str)],
    samples: &[(i64, f64)],
    histograms: Vec<Histogram>,
    exemplars: Vec<Exemplar>,
) -> TimeSeries {
    TimeSeries {
        labels: labels.iter().map(|(n, v)| lp(n, v)).collect(),
        samples: samples.iter().map(|&(t, v)| sample(t, v)).collect(),
        histograms,
        exemplars,
        ..Default::default()
    }
}

fn ts_ct(labels: &[(&str, &str)], samples: &[(i64, f64)], ct: i64) -> TimeSeries {
    TimeSeries {
        created_timestamp: ct,
        ..ts(labels, samples, vec![], vec![])
    }
}

fn metric_name(ts: &TimeSeries) -> &str {
    ts.labels
        .iter()
        .find(|l| l.name.as_ref() == b"__name__")
        .and_then(|l| l.value_str().ok())
        .unwrap_or("")
}

fn sample_ts(ts: &TimeSeries) -> Vec<i64> {
    ts.samples.iter().map(|s| s.timestamp_ms).collect()
}

fn adapters(labels: &[LabelPair]) -> Vec<LabelAdapter> {
    labels.iter().map(Into::into).collect()
}

fn run_push(push: PushFunc, req: WriteRequest) -> (Result<(), PushError>, WriteRequest) {
    let mut request = mimir_distributor::request::Request::new_parsed(req.clone(), 0);
    let result = push(&mut request);
    let forwarded = request.request_mut().cloned().unwrap_or(req);
    (result, forwarded)
}

fn counter(registry: &Registry, name: &str, labels: &[&str]) -> CounterVec {
    let counter = CounterVec::new(Opts::new(name, "test"), labels).expect("counter");
    registry
        .register(Box::new(counter.clone()))
        .expect("register");
    counter
}

fn router() -> TopicRouter {
    TopicRouter::new(3, "comp-<read-compartment-id>")
}

#[derive(Default)]
struct RecordingSink {
    writes: Mutex<Vec<(usize, String, WriteRequest)>>,
    fail_compartment: Option<usize>,
    soft: bool,
}

impl CompartmentWriteSink for RecordingSink {
    fn write(&self, compartment: usize, topic: &str, req: &WriteRequest) -> Result<(), PushError> {
        self.writes
            .lock()
            .expect("writes")
            .push((compartment, topic.to_string(), req.clone()));
        if self.fail_compartment == Some(compartment) {
            return Err(partition_push_error(
                "produce failed",
                if self.soft {
                    ErrorCause::BadData
                } else {
                    ErrorCause::Unknown
                },
            ));
        }
        Ok(())
    }
}

struct BlockingSink {
    fail_compartment: usize,
    slow_started: Arc<AtomicBool>,
}

impl CancellableCompartmentWriteSink for BlockingSink {
    fn write_cancellable(
        &self,
        compartment: usize,
        _topic: &str,
        _req: &WriteRequest,
        cancelled: Arc<AtomicBool>,
    ) -> Result<(), PushError> {
        if compartment == self.fail_compartment {
            return Err(partition_push_error(
                "authorization failed",
                ErrorCause::Unknown,
            ));
        }
        self.slow_started.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !cancelled.load(Ordering::SeqCst) && Instant::now() < deadline {
            std::thread::yield_now();
        }
        if cancelled.load(Ordering::SeqCst) {
            Err(partition_push_error("cancelled", ErrorCause::Unknown))
        } else {
            Ok(())
        }
    }
}

// Upstream: pkg/distributor/distributor_compartments_test.go::TestDistributor_Push_ShouldSupportCompartments
#[test]
fn test_support_compartments() {
    let router = router();
    let req = WriteRequest {
        timeseries: ["metric_a", "metric_b", "metric_c", "metric_d"]
            .iter()
            .enumerate()
            .map(|(i, name)| {
                ts(
                    &[("__name__", name)],
                    &[(i as i64, i as f64)],
                    vec![],
                    vec![],
                )
            })
            .collect(),
        metadata: ["metric_a", "metric_b"]
            .iter()
            .map(|name| MetricMetadata {
                metric_family_name: (*name).to_string(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let writes = compartment_write_requests(&router, "user", &req);
    assert_eq!(writes.iter().map(|w| w.timeseries.len()).sum::<usize>(), 4);
    assert_eq!(writes.iter().map(|w| w.metadata.len()).sum::<usize>(), 2);
    let mut all_metrics = Vec::new();
    for write in &writes {
        assert_eq!(
            write.topic,
            router.topic_for_compartment(write.compartment_id)
        );
        all_metrics.extend(
            write
                .timeseries
                .iter()
                .map(|ts| metric_name(ts).to_string()),
        );
        for metadata in &write.metadata {
            assert_eq!(
                router.compartment_for_metric("user", &metadata.metric_family_name),
                write.compartment_id
            );
        }
    }
    all_metrics.sort();
    assert_eq!(
        all_metrics,
        ["metric_a", "metric_b", "metric_c", "metric_d"]
    );
    assert!(writes.iter().all(|w| w.topic.starts_with("comp-")));
}

// Upstream: pkg/distributor/distributor_compartments_test.go::TestDistributor_Push_Compartments_ShouldNotWriteToEmptyCompartments
#[test]
fn test_no_empty_compartment_writes() {
    let router = router();
    let req = WriteRequest {
        timeseries: vec![ts(&[("__name__", "metric_a")], &[(1, 1.0)], vec![], vec![])],
        ..Default::default()
    };
    let writes = compartment_write_requests(&router, "user", &req);
    assert_eq!(writes.len(), 1);
    assert_eq!(
        writes[0].compartment_id,
        router.compartment_for_metric("user", "metric_a")
    );
}

// Upstream: pkg/distributor/distributor_compartments_test.go::TestDistributor_Push_Compartments_SoftErrorInOneCompartmentDoesNotCancelOthers
#[test]
fn test_soft_error_does_not_cancel_other_compartments() {
    let router = router();
    let fail = router.compartment_for_metric("user", "metric_a");
    let ok = router.compartment_for_metric("user", "metric_c");
    assert_ne!(fail, ok);
    let req = WriteRequest {
        timeseries: vec![
            ts(&[("__name__", "metric_a")], &[(1, 1.0)], vec![], vec![]),
            ts(&[("__name__", "metric_c")], &[(2, 2.0)], vec![], vec![]),
        ],
        ..Default::default()
    };
    let writes = compartment_write_requests(&router, "user", &req);
    let sink = RecordingSink {
        fail_compartment: Some(fail),
        soft: true,
        ..Default::default()
    };
    let cleanups = AtomicUsize::new(0);
    let err = write_compartments(
        &writes,
        &sink,
        Some(&|| {
            cleanups.fetch_add(1, Ordering::SeqCst);
        }),
    )
    .expect_err("soft error");
    assert!(err.to_string().contains("produce failed"));
    assert_eq!(cleanups.load(Ordering::SeqCst), 1);
    let writes = sink.writes.lock().expect("writes");
    assert!(writes.iter().any(|w| w.0 == ok));
    assert!(writes.iter().any(|w| w.0 == fail));
}

// Upstream: pkg/distributor/distributor_compartments_test.go::TestDistributor_Push_Compartments_HardErrorCancelsOtherCompartments
#[test]
fn test_hard_error_cancels_other_compartments() {
    let router = router();
    let fail = router.compartment_for_metric("user", "metric_a");
    let slow = router.compartment_for_metric("user", "metric_c");
    assert_ne!(fail, slow);
    let writes = vec![
        CompartmentWrite {
            compartment_id: fail,
            topic: router.topic_for_compartment(fail).to_string(),
            timeseries: vec![ts(&[("__name__", "metric_a")], &[(1, 1.0)], vec![], vec![])],
            metadata: vec![],
        },
        CompartmentWrite {
            compartment_id: slow,
            topic: router.topic_for_compartment(slow).to_string(),
            timeseries: vec![ts(&[("__name__", "metric_c")], &[(2, 2.0)], vec![], vec![])],
            metadata: vec![],
        },
    ];
    let sink = BlockingSink {
        fail_compartment: fail,
        slow_started: Arc::new(AtomicBool::new(false)),
    };
    let start = Instant::now();
    let err = write_compartments_cancellable(&writes, &sink, None).expect_err("hard error");
    assert!(err.to_string().contains("authorization failed"));
    assert!(start.elapsed() < Duration::from_secs(5));
}

// ---------------------------------------------------------------------------
// Max series limits
// ---------------------------------------------------------------------------

struct MockTracker {
    can_async: HashMap<String, bool>,
    rejected: HashMap<String, Vec<u64>>,
    rejected_multi: Vec<Vec<u64>>,
    err: Option<String>,
    async_err: Option<String>,
    calls: Mutex<UsageTrackerCalls>,
}

impl MockTracker {
    fn new() -> Self {
        Self {
            can_async: HashMap::new(),
            rejected: HashMap::new(),
            rejected_multi: vec![],
            err: None,
            async_err: None,
            calls: Mutex::new(Default::default()),
        }
    }
}

impl UsageTracker for MockTracker {
    fn can_track_async(&self, user_id: &str) -> bool {
        self.calls
            .lock()
            .expect("calls")
            .can_track_async
            .push(user_id.to_string());
        self.can_async.get(user_id).copied().unwrap_or(false)
    }
    fn track_series(&self, user_id: &str, series: &[u64]) -> Result<Vec<u64>, String> {
        self.calls
            .lock()
            .expect("calls")
            .track_series
            .push((user_id.to_string(), series.to_vec()));
        match &self.err {
            Some(err) => Err(err.clone()),
            None => Ok(self.rejected.get(user_id).cloned().unwrap_or_default()),
        }
    }
    fn track_series_multi(&self, users: &[UserSeries]) -> Result<Vec<Vec<u64>>, String> {
        self.calls
            .lock()
            .expect("calls")
            .track_series_multi
            .push(users.to_vec());
        match &self.err {
            Some(err) => Err(err.clone()),
            None => Ok(self.rejected_multi.clone()),
        }
    }
    fn track_series_async(&self, user_id: &str, series: &[u64]) -> Result<(), String> {
        self.calls
            .lock()
            .expect("calls")
            .track_series_async
            .push((user_id.to_string(), series.to_vec()));
        match &self.async_err {
            Some(err) => Err(err.clone()),
            None => Ok(()),
        }
    }
}

fn max_limits(code: i64) -> Arc<dyn MaxSeriesLimits> {
    struct Limits(i64);
    impl MaxSeriesLimits for Limits {
        fn active_series_limit_response_code(&self, _: &str) -> i64 {
            self.0
        }
    }
    Arc::new(Limits(code))
}

fn max_series_request() -> WriteRequest {
    WriteRequest {
        timeseries: (1..=5)
            .map(|i| {
                let name = format!("series_{i}");
                let mut series = ts(&[("__name__", &name)], &[(i, i as f64)], vec![], vec![]);
                if i == 1 {
                    series.exemplars = vec![exemplar(&[("trace_id", "xxx")], 1, 1.0)];
                }
                series
            })
            .collect(),
        ..Default::default()
    }
}

fn request_hashes(req: &WriteRequest) -> Vec<u64> {
    req.timeseries
        .iter()
        .map(|ts| stable_hash_for_labels(&adapters(&ts.labels)))
        .collect()
}

struct MaxCase {
    name: &'static str,
    org_id: &'static str,
    tracked_user: &'static str,
    metric_user: &'static str,
    rejected: Vec<u64>,
    err: Option<&'static str>,
    accepted: Vec<&'static str>,
    exhausted: bool,
    failed: bool,
    can_async: bool,
    response_code: i64,
}

// Upstream: pkg/distributor/distributor_max_series_limit_test.go::TestDistributor_Push_ShouldEnforceMaxSeriesLimits
#[test]
fn test_should_enforce_max_series_limits() {
    let req = max_series_request();
    let hashes = request_hashes(&req);
    let all = vec!["series_1", "series_2", "series_3", "series_4", "series_5"];
    let cases = vec![
        MaxCase {
            name: "none rejected",
            org_id: "user-1",
            tracked_user: "user-1",
            metric_user: "user-1",
            rejected: vec![],
            err: None,
            accepted: all.clone(),
            exhausted: false,
            failed: false,
            can_async: false,
            response_code: 429,
        },
        MaxCase {
            name: "some rejected",
            org_id: "user-1",
            tracked_user: "user-1",
            metric_user: "user-1",
            rejected: vec![hashes[3], hashes[1]],
            err: None,
            accepted: vec!["series_1", "series_3", "series_5"],
            exhausted: true,
            failed: false,
            can_async: false,
            response_code: 429,
        },
        MaxCase {
            name: "all rejected",
            org_id: "user-1",
            tracked_user: "user-1",
            metric_user: "user-1",
            rejected: hashes.clone(),
            err: None,
            accepted: vec![],
            exhausted: true,
            failed: false,
            can_async: false,
            response_code: 429,
        },
        MaxCase {
            name: "some rejected 400",
            org_id: "user-1",
            tracked_user: "user-1",
            metric_user: "user-1",
            rejected: vec![hashes[3], hashes[1]],
            err: None,
            accepted: vec!["series_1", "series_3", "series_5"],
            exhausted: true,
            failed: false,
            can_async: false,
            response_code: 400,
        },
        MaxCase {
            name: "all rejected 400",
            org_id: "user-1",
            tracked_user: "user-1",
            metric_user: "user-1",
            rejected: hashes.clone(),
            err: None,
            accepted: vec![],
            exhausted: true,
            failed: false,
            can_async: false,
            response_code: 400,
        },
        MaxCase {
            name: "track error",
            org_id: "user-1",
            tracked_user: "user-1",
            metric_user: "user-1",
            rejected: vec![],
            err: Some("usage-tracker service is unavailable"),
            accepted: vec![],
            exhausted: false,
            failed: true,
            can_async: false,
            response_code: 429,
        },
        MaxCase {
            name: "async tracked",
            org_id: "user-1",
            tracked_user: "user-1",
            metric_user: "user-1",
            rejected: vec![],
            err: None,
            accepted: all.clone(),
            exhausted: false,
            failed: false,
            can_async: true,
            response_code: 429,
        },
        MaxCase {
            name: "async metadata",
            org_id: "user-1:source=test-run",
            tracked_user: "user-1:source=test-run",
            metric_user: "user-1",
            rejected: vec![],
            err: None,
            accepted: all.clone(),
            exhausted: false,
            failed: false,
            can_async: true,
            response_code: 429,
        },
        MaxCase {
            name: "async error",
            org_id: "user-1",
            tracked_user: "user-1",
            metric_user: "user-1",
            rejected: vec![],
            err: Some("usage-tracker service is unavailable"),
            accepted: all,
            exhausted: false,
            failed: false,
            can_async: true,
            response_code: 429,
        },
    ];
    for case in cases {
        let mut tracker = MockTracker::new();
        tracker
            .can_async
            .insert(case.tracked_user.into(), case.can_async);
        tracker
            .rejected
            .insert(case.tracked_user.into(), case.rejected.clone());
        tracker.err = case.err.map(str::to_string);
        if case.can_async {
            tracker.async_err = case.err.map(str::to_string);
        }
        let tracker = Arc::new(tracker);
        let registry = Registry::new();
        let discarded = counter(
            &registry,
            "cortex_discarded_samples_total",
            &["user", "group"],
        );
        let async_calls = counter(
            &registry,
            "cortex_distributor_async_usage_tracker_calls_total",
            &["user"],
        );
        let mut middleware =
            MaxSeriesMiddleware::new(max_limits(case.response_code), tracker.clone(), case.org_id);
        middleware.discarded_samples_per_user_series_limit = Some(discarded.clone());
        middleware.async_usage_tracker_calls = Some(async_calls.clone());
        let (result, forwarded) = run_push(middleware.wrap(Arc::new(|_| Ok(()))), req.clone());
        if case.failed {
            assert!(result
                .expect_err(case.name)
                .to_string()
                .contains("failed to enforce max series limit"));
            continue;
        }
        if case.exhausted {
            let err = result.expect_err(case.name);
            let active = err
                .downcast_ref::<ActiveSeriesLimitedError>()
                .expect("active series");
            assert_eq!(
                active.http_status_code, case.response_code as u16,
                "{}",
                case.name
            );
        } else {
            assert!(result.is_ok(), "{}: {:?}", case.name, result.err());
        }
        let accepted: Vec<String> = forwarded
            .timeseries
            .iter()
            .map(|ts| metric_name(ts).into())
            .collect();
        assert_eq!(accepted, case.accepted, "{}", case.name);
        let calls = tracker.calls.lock().expect("calls");
        if case.can_async {
            assert_eq!(
                calls.track_series_async,
                vec![(case.tracked_user.into(), hashes.clone())]
            );
            assert!(calls.track_series.is_empty());
        } else {
            assert_eq!(
                calls.track_series,
                vec![(case.tracked_user.into(), hashes.clone())]
            );
            assert!(calls.track_series_async.is_empty());
        }
        let expected_discarded = if case.exhausted {
            case.rejected.len() as f64
        } else {
            0.0
        };
        assert_eq!(
            discarded.with_label_values(&[case.metric_user, ""]).get(),
            expected_discarded
        );
        assert_eq!(
            async_calls.with_label_values(&[case.metric_user]).get(),
            if case.can_async { 1.0 } else { 0.0 }
        );
    }
}

struct CompartmentCase {
    name: &'static str,
    async_a: bool,
    async_c: bool,
    rejected_a: Vec<u64>,
    rejected_c: Vec<u64>,
    error: Option<&'static str>,
    accepted_a: usize,
    accepted_c: usize,
    expect_async: bool,
}

// Upstream: pkg/distributor/distributor_max_series_limit_test.go::TestDistributor_Push_Compartments_ShouldEnforceMaxSeriesLimitsPerCompartment
#[test]
fn test_compartments_enforce_max_series_per_compartment() {
    let user = "user";
    let router = router();
    let (metric_a, metric_c) = ("metric_a", "metric_c");
    let compartment_a = router.compartment_for_metric(user, metric_a);
    let compartment_c = router.compartment_for_metric(user, metric_c);
    assert_ne!(compartment_a, compartment_c);
    let req = WriteRequest {
        timeseries: vec![
            ts(
                &[("__name__", metric_a), ("instance", "1")],
                &[(1, 1.0)],
                vec![],
                vec![],
            ),
            ts(
                &[("__name__", metric_c), ("instance", "1")],
                &[(2, 2.0)],
                vec![],
                vec![],
            ),
            ts(
                &[("__name__", metric_a), ("instance", "2")],
                &[(3, 3.0)],
                vec![],
                vec![],
            ),
            ts(
                &[("__name__", metric_c), ("instance", "2")],
                &[(4, 4.0)],
                vec![],
                vec![],
            ),
            ts(
                &[("__name__", metric_c), ("instance", "3")],
                &[(5, 5.0)],
                vec![],
                vec![],
            ),
        ],
        ..Default::default()
    };
    let hashes = request_hashes(&req);
    let (hash_a, hash_c) = (
        vec![hashes[0], hashes[2]],
        vec![hashes[1], hashes[3], hashes[4]],
    );
    let user_a = tenant_id_with_read_compartment(user, compartment_a);
    let user_c = tenant_id_with_read_compartment(user, compartment_c);
    let cases = vec![
        CompartmentCase {
            name: "one compartment",
            async_a: false,
            async_c: false,
            rejected_a: vec![],
            rejected_c: vec![hashes[4]],
            error: Some("1 series were rejected"),
            accepted_a: 2,
            accepted_c: 2,
            expect_async: false,
        },
        CompartmentCase {
            name: "many compartments",
            async_a: false,
            async_c: false,
            rejected_a: vec![hashes[0]],
            rejected_c: vec![hashes[1], hashes[3]],
            error: Some("3 series were rejected"),
            accepted_a: 1,
            accepted_c: 1,
            expect_async: false,
        },
        CompartmentCase {
            name: "async all",
            async_a: true,
            async_c: true,
            rejected_a: vec![],
            rejected_c: vec![],
            error: None,
            accepted_a: 2,
            accepted_c: 3,
            expect_async: true,
        },
        CompartmentCase {
            name: "sync when one close",
            async_a: true,
            async_c: false,
            rejected_a: vec![],
            rejected_c: vec![hashes[4]],
            error: Some("1 series were rejected"),
            accepted_a: 2,
            accepted_c: 2,
            expect_async: false,
        },
    ];
    for case in cases {
        let mut tracker = MockTracker::new();
        tracker.can_async.insert(user_a.clone(), case.async_a);
        tracker.can_async.insert(user_c.clone(), case.async_c);
        tracker.rejected_multi = if compartment_a < compartment_c {
            vec![case.rejected_a.clone(), case.rejected_c.clone()]
        } else {
            vec![case.rejected_c.clone(), case.rejected_a.clone()]
        };
        let tracker = Arc::new(tracker);
        let mut middleware = MaxSeriesMiddleware::new(max_limits(429), tracker.clone(), user);
        middleware.compartment_router = Some(router.clone());
        let (result, forwarded) = run_push(middleware.wrap(Arc::new(|_| Ok(()))), req.clone());
        if let Some(message) = case.error {
            let err = result.expect_err(case.name);
            assert!(err
                .to_string()
                .contains("exceeded the active series limit in one or more read compartments"));
            assert!(err.to_string().contains(message), "{}: {err}", case.name);
        } else {
            assert!(result.is_ok(), "{}: {:?}", case.name, result.err());
        }
        assert_eq!(
            forwarded
                .timeseries
                .iter()
                .filter(|ts| metric_name(ts) == metric_a)
                .count(),
            case.accepted_a
        );
        assert_eq!(
            forwarded
                .timeseries
                .iter()
                .filter(|ts| metric_name(ts) == metric_c)
                .count(),
            case.accepted_c
        );
        let calls = tracker.calls.lock().expect("calls");
        if case.expect_async {
            assert_eq!(calls.track_series_async.len(), 2);
            assert!(calls.track_series_multi.is_empty());
            let expected = if compartment_a < compartment_c {
                vec![
                    (user_a.clone(), hash_a.clone()),
                    (user_c.clone(), hash_c.clone()),
                ]
            } else {
                vec![
                    (user_c.clone(), hash_c.clone()),
                    (user_a.clone(), hash_a.clone()),
                ]
            };
            assert_eq!(calls.track_series_async, expected);
        } else {
            assert_eq!(calls.track_series_multi.len(), 1);
            assert!(calls.track_series_async.is_empty());
            let expected = if compartment_a < compartment_c {
                vec![
                    UserSeries {
                        user_id: user_a.clone(),
                        series: hash_a.clone(),
                    },
                    UserSeries {
                        user_id: user_c.clone(),
                        series: hash_c.clone(),
                    },
                ]
            } else {
                vec![
                    UserSeries {
                        user_id: user_c.clone(),
                        series: hash_c.clone(),
                    },
                    UserSeries {
                        user_id: user_a.clone(),
                        series: hash_a.clone(),
                    },
                ]
            };
            assert_eq!(calls.track_series_multi[0], expected);
        }
    }
}

// Upstream: pkg/distributor/distributor_max_series_limit_test.go::TestDistributor_ObserveAsyncUsageTrackerRejection
#[test]
fn test_observe_async_usage_tracker_rejection() {
    for (user, expected) in [
        ("user-1", "user-1"),
        ("user-1:source=test-run", "user-1"),
        ("user-1/rc/2", "user-1"),
        ("user-1/rc/2:source=test-run", "user-1"),
    ] {
        let registry = Registry::new();
        let counter = counter(
            &registry,
            "cortex_distributor_async_usage_tracker_calls_with_rejected_series_total",
            &["user"],
        );
        observe_async_usage_tracker_rejection(&counter, user);
        assert_eq!(counter.with_label_values(&[expected]).get(), 1.0, "{user}");
    }
}

// Upstream: pkg/distributor/distributor_max_series_limit_test.go::TestPrePushMaxSeriesLimitMiddleware_CombinesRejectedSamplesFromPreFilterAndIngester
#[test]
fn test_max_series_combines_pre_filter_and_ingester_rejections() {
    let req = WriteRequest {
        timeseries: (1..=3)
            .map(|i| {
                let name = format!("series_{i}");
                ts(&[("__name__", &name)], &[(i, i as f64)], vec![], vec![])
            })
            .collect(),
        ..Default::default()
    };
    let first_hash = stable_hash_for_labels(&adapters(&req.timeseries[0].labels));
    let mut tracker = MockTracker::new();
    tracker.can_async.insert("user-1".into(), false);
    tracker.rejected.insert("user-1".into(), vec![first_hash]);
    let middleware = MaxSeriesMiddleware::new(max_limits(429), Arc::new(tracker), "user-1");
    let next: PushFunc = Arc::new(|_| {
        Err(Box::new(IngesterPushError::new(
            "per-user series limit reached",
            ErrorCause::TenantLimit,
            true,
            2,
        )))
    });
    let (result, _) = run_push(middleware.wrap(next), req);
    let err = result.expect_err("combined");
    let ingester = err
        .downcast_ref::<IngesterPushError>()
        .expect("ingester error");
    assert_eq!(ingester.rejected_samples, 3);
    assert!(ingester.is_soft());
}

// ---------------------------------------------------------------------------
// Merge middleware
// ---------------------------------------------------------------------------

fn merge_limits(enabled: bool) -> Arc<dyn MergeLimits> {
    struct Limits(bool);
    impl MergeLimits for Limits {
        fn merge_duplicate_timeseries(&self, _: &str) -> bool {
            self.0
        }
    }
    Arc::new(Limits(enabled))
}

fn run_merge(enabled: bool, req: WriteRequest) -> WriteRequest {
    let wrapper = pre_push_merge_middleware(merge_limits(enabled), "user");
    let (_, forwarded) = run_push(wrapper(Arc::new(|_| Ok(()))), req);
    forwarded
}

fn by_metric(req: &WriteRequest, name: &str) -> Vec<TimeSeries> {
    req.timeseries
        .iter()
        .filter(|ts| metric_name(ts) == name)
        .cloned()
        .collect()
}

fn colliding_label_sets(n: usize) -> Vec<Vec<LabelPair>> {
    let tokens: Vec<Vec<u8>> = (0..2 * (n + 1))
        .map(|i| format!("t{i}").into_bytes())
        .collect();
    let mut sets = Vec::new();
    for split in 0..n {
        let mut labels = Vec::new();
        for i in 0..split {
            labels.push(LabelPair {
                name: tokens[2 * i].clone().into(),
                value: tokens[2 * i + 1].clone().into(),
            });
        }
        let mut value = Vec::new();
        for (i, token) in tokens[2 * split + 1..].iter().enumerate() {
            if i > 0 {
                value.push(0xff);
            }
            value.extend_from_slice(token);
        }
        labels.push(LabelPair {
            name: tokens[2 * split].clone().into(),
            value: value.into(),
        });
        sets.push(labels);
    }
    sets
}

fn merge_seen_entry_count(req: &WriteRequest) -> usize {
    req.timeseries
        .iter()
        .map(|ts| (non_stable_hash(&adapters(&ts.labels)), ts.created_timestamp))
        .collect::<HashSet<_>>()
        .len()
}

// Upstream: pkg/distributor/distributor_merge_middleware_test.go::TestDistributor_prePushMergeMiddleware
#[test]
fn test_pre_push_merge_middleware() {
    let labels = [("__name__", "series_1")];
    let got = run_merge(
        true,
        WriteRequest {
            timeseries: vec![
                ts(&labels, &[(10, 1.0)], vec![], vec![]),
                ts(&labels, &[(20, 2.0)], vec![], vec![]),
            ],
            ..Default::default()
        },
    );
    assert_eq!(got.timeseries.len(), 1);
    assert_eq!(sample_ts(&got.timeseries[0]), [10, 20]);

    let got = run_merge(
        true,
        WriteRequest {
            timeseries: vec![
                ts(
                    &labels,
                    &[(10, 1.0)],
                    vec![histogram_at(11, 1)],
                    vec![exemplar(&[("trace_id", "a")], 1, 1.0)],
                ),
                ts(
                    &labels,
                    &[(20, 2.0)],
                    vec![histogram_at(21, 1)],
                    vec![exemplar(&[("trace_id", "b")], 1, 1.0)],
                ),
            ],
            ..Default::default()
        },
    );
    assert_eq!(got.timeseries.len(), 1);
    assert_eq!(got.timeseries[0].samples.len(), 2);
    assert_eq!(got.timeseries[0].histograms.len(), 2);
    assert_eq!(got.timeseries[0].exemplars.len(), 2);
    let trace_ids: HashSet<String> = got.timeseries[0]
        .exemplars
        .iter()
        .flat_map(|e| e.labels.iter())
        .filter(|l| l.name.as_ref() == b"trace_id")
        .map(|l| String::from_utf8_lossy(&l.value).into_owned())
        .collect();
    assert_eq!(trace_ids, HashSet::from(["a".into(), "b".into()]));

    let got = run_merge(
        true,
        WriteRequest {
            timeseries: vec![
                ts(&labels, &[(10, 1.0)], vec![], vec![]),
                ts(&labels, &[], vec![histogram_at(21, 1)], vec![]),
            ],
            ..Default::default()
        },
    );
    assert_eq!(got.timeseries.len(), 1);
    assert_eq!(sample_ts(&got.timeseries[0]), [10]);
    assert_eq!(got.timeseries[0].histograms.len(), 1);

    let got = run_merge(
        true,
        WriteRequest {
            timeseries: vec![
                ts_ct(&labels, &[(100, 1.0)], 42),
                ts_ct(&labels, &[(200, 2.0)], 42),
            ],
            ..Default::default()
        },
    );
    assert_eq!(got.timeseries.len(), 1);
    assert_eq!(got.timeseries[0].created_timestamp, 42);
    assert_eq!(sample_ts(&got.timeseries[0]), [100, 200]);

    let got = run_merge(
        true,
        WriteRequest {
            timeseries: vec![
                ts_ct(&labels, &[(100, 1.0)], 10),
                ts_ct(&labels, &[(200, 2.0)], 20),
                ts_ct(&labels, &[(300, 3.0)], 10),
            ],
            ..Default::default()
        },
    );
    assert_eq!(got.timeseries.len(), 2);
    assert_eq!(
        sample_ts(
            got.timeseries
                .iter()
                .find(|ts| ts.created_timestamp == 10)
                .expect("ct10")
        ),
        [100, 300]
    );
    assert_eq!(
        sample_ts(
            got.timeseries
                .iter()
                .find(|ts| ts.created_timestamp == 20)
                .expect("ct20")
        ),
        [200]
    );

    let got = run_merge(
        true,
        WriteRequest {
            timeseries: vec![
                ts(&[("__name__", "series_a")], &[(1, 1.0)], vec![], vec![]),
                ts(&[("__name__", "series_b")], &[(2, 2.0)], vec![], vec![]),
                ts(&[("__name__", "series_a")], &[(3, 3.0)], vec![], vec![]),
                ts(&[("__name__", "series_a")], &[(4, 4.0)], vec![], vec![]),
            ],
            ..Default::default()
        },
    );
    assert_eq!(got.timeseries.len(), 2);
    assert_eq!(sample_ts(&by_metric(&got, "series_a")[0]), [1, 3, 4]);
    assert_eq!(sample_ts(&by_metric(&got, "series_b")[0]), [2]);

    let got = run_merge(
        true,
        WriteRequest {
            timeseries: vec![
                ts(&[("__name__", "series_1")], &[(1, 1.0)], vec![], vec![]),
                ts(&[("__name__", "series_2")], &[(2, 2.0)], vec![], vec![]),
                ts(
                    &[("__name__", "series_1"), ("zone", "a")],
                    &[(3, 3.0)],
                    vec![],
                    vec![],
                ),
            ],
            ..Default::default()
        },
    );
    assert_eq!(got.timeseries.len(), 3);

    let c1 = vec![
        LabelAdapter::new("__name__", "metric"),
        LabelAdapter::new("lbl1", "value"),
        LabelAdapter::new("lbl2", "l6CQ5y"),
    ];
    let c2 = vec![
        LabelAdapter::new("__name__", "metric"),
        LabelAdapter::new("lbl1", "value"),
        LabelAdapter::new("lbl2", "v7uDlF"),
    ];
    assert_eq!(non_stable_hash(&c1), non_stable_hash(&c2));
    let mk = |labels: &[LabelAdapter], timestamp: i64| TimeSeries {
        labels: labels.iter().map(Into::into).collect(),
        samples: vec![sample(timestamp, 1.0)],
        ..Default::default()
    };
    let got = run_merge(
        true,
        WriteRequest {
            timeseries: vec![mk(&c1, 10), mk(&c2, 20), mk(&c2, 30), mk(&c1, 40)],
            ..Default::default()
        },
    );
    assert_eq!(got.timeseries.len(), 2);
    for series in &got.timeseries {
        let labels: Vec<LabelAdapter> = series.labels.iter().map(Into::into).collect();
        if labels == c1 {
            assert_eq!(sample_ts(series), [10, 40]);
        } else if labels == c2 {
            assert_eq!(sample_ts(series), [20, 30]);
        } else {
            panic!("unexpected labels");
        }
    }

    let got = run_merge(
        true,
        WriteRequest {
            timeseries: vec![ts(&labels, &[(10, 1.0)], vec![], vec![])],
            ..Default::default()
        },
    );
    assert_eq!(sample_ts(&got.timeseries[0]), [10]);
    assert!(run_merge(true, WriteRequest::default())
        .timeseries
        .is_empty());
}

// Upstream: pkg/distributor/distributor_merge_middleware_test.go::TestDistributor_prePushMergeMiddleware_Disabled
#[test]
fn test_pre_push_merge_middleware_disabled() {
    let labels = [("__name__", "series_1")];
    let got = run_merge(
        false,
        WriteRequest {
            timeseries: vec![
                ts(&labels, &[(10, 1.0)], vec![], vec![]),
                ts(&labels, &[(20, 2.0)], vec![], vec![]),
            ],
            ..Default::default()
        },
    );
    assert_eq!(got.timeseries.len(), 2);
    assert_eq!(sample_ts(&got.timeseries[0]), [10]);
    assert_eq!(sample_ts(&got.timeseries[1]), [20]);
}

// Upstream: pkg/distributor/distributor_merge_middleware_test.go::TestDistributor_prePushMergeMiddleware_InterleavedDuplicates
#[test]
fn test_pre_push_merge_middleware_interleaved_duplicates() {
    let mut timeseries = Vec::new();
    for s in 0..64i64 {
        let name = format!("series_{s}");
        let labels = [("__name__", name.as_str())];
        timeseries.push(ts(&labels, &[(s, 1.0)], vec![], vec![]));
        timeseries.push(ts(&labels, &[(1000 + s, 2.0)], vec![], vec![]));
    }
    let got = run_merge(
        true,
        WriteRequest {
            timeseries,
            ..Default::default()
        },
    );
    assert_eq!(got.timeseries.len(), 64);
    for (s, kept) in got.timeseries.iter().enumerate() {
        assert_eq!(metric_name(kept), format!("series_{s}"));
        assert_eq!(sample_ts(kept), [s as i64, 1000 + s as i64]);
    }
}

// Upstream: pkg/distributor/distributor_merge_middleware_test.go::TestDistributor_prePushMergeMiddleware_BoundsCollisionScan
#[test]
fn test_pre_push_merge_middleware_bounds_collision_scan() {
    let num_sets = PRE_PUSH_MERGE_MAX_COLLISION_CANDIDATES + 2;
    let sets = colliding_label_sets(num_sets);
    let expected_hash = non_stable_hash_label_pairs(&sets[0]);
    for set in &sets {
        assert_eq!(non_stable_hash_label_pairs(set), expected_hash);
    }
    let mk = |labels: &[LabelPair], timestamp: i64| TimeSeries {
        labels: labels.to_vec(),
        samples: vec![sample(timestamp, 1.0)],
        ..Default::default()
    };
    let mut req = WriteRequest::default();
    for (i, labels) in sets.iter().enumerate() {
        req.timeseries.push(mk(labels, i as i64));
    }
    let dup_of = [
        0,
        PRE_PUSH_MERGE_MAX_COLLISION_CANDIDATES - 1,
        PRE_PUSH_MERGE_MAX_COLLISION_CANDIDATES,
        num_sets - 1,
    ];
    for i in dup_of {
        req.timeseries.push(mk(&sets[i], (1000 + i) as i64));
    }
    let got = run_merge(true, req);
    let mut objects = vec![Vec::new(); num_sets];
    for kept in &got.timeseries {
        let idx = sets
            .iter()
            .position(|set| set == &kept.labels)
            .expect("known set");
        objects[idx].push(sample_ts(kept));
    }
    for (i, objects) in objects.iter().enumerate() {
        if !dup_of.contains(&i) {
            assert_eq!(objects, &vec![vec![i as i64]], "set {i}");
        } else if i < PRE_PUSH_MERGE_MAX_COLLISION_CANDIDATES {
            assert_eq!(objects, &vec![vec![i as i64, (1000 + i) as i64]], "set {i}");
        } else {
            assert_eq!(
                objects,
                &vec![vec![i as i64], vec![(1000 + i) as i64]],
                "set {i}"
            );
        }
    }
    assert_eq!(got.timeseries.len(), num_sets + 2);
}

// Upstream: pkg/distributor/distributor_merge_middleware_test.go::TestDistributor_prePushMergeMiddleware_DoesNotPoolOversizedSeenMaps
#[test]
fn test_pre_push_merge_middleware_does_not_pool_oversized_seen_maps() {
    for (num_series, want_pooled) in [
        (PRE_PUSH_MERGE_MAX_POOLED_SEEN_ENTRIES, true),
        (PRE_PUSH_MERGE_MAX_POOLED_SEEN_ENTRIES + 1, false),
    ] {
        let req = WriteRequest {
            timeseries: (0..num_series)
                .map(|i| {
                    let name = format!("series_{i}");
                    ts(&[("__name__", &name)], &[(i as i64, 1.0)], vec![], vec![])
                })
                .collect(),
            ..Default::default()
        };
        let entries = merge_seen_entry_count(&req);
        assert_eq!(entries, num_series);
        assert_eq!(
            entries <= PRE_PUSH_MERGE_MAX_POOLED_SEEN_ENTRIES,
            want_pooled
        );
        assert_eq!(run_merge(true, req).timeseries.len(), num_series);
    }
}

// Upstream: pkg/distributor/distributor_merge_middleware_test.go::TestDistributor_prePushMergeMiddleware_InvalidatesMarshalCache
#[test]
fn test_pre_push_merge_middleware_invalidates_marshal_cache() {
    use prost::Message as _;
    let labels = [("__name__", "series_1")];
    let first = ts(&labels, &[(10, 1.0)], vec![], vec![]);
    let second = ts(
        &labels,
        &[(20, 2.0)],
        vec![histogram_at(21, 1)],
        vec![exemplar(&[("trace_id", "b")], 1, 1.0)],
    );
    let mut prealloc = Vec::new();
    for series in [first, second] {
        let mut pts = PreallocTimeseries::default();
        pts.unmarshal(&series.encode_to_vec()).expect("prime cache");
        prealloc.push(pts);
    }
    merge_prealloc_timeseries_public(&mut prealloc);
    assert_eq!(prealloc.len(), 1);
    let decoded = TimeSeries::decode(prealloc[0].marshal().as_slice()).expect("decode");
    assert_eq!(decoded.samples.len(), 2);
    assert_eq!(decoded.histograms.len(), 1);
    assert_eq!(decoded.exemplars.len(), 1);

    let mut req = PreallocWriteRequest::default();
    req.write_request.timeseries = vec![ts(&labels, &[(10, 1.0)], vec![], vec![])];
    merge_prealloc_write_request(&mut req);
    assert_eq!(req.write_request.timeseries.len(), 1);
}

// Upstream: pkg/distributor/distributor_merge_middleware_test.go::TestDistributor_prePushMergeMiddleware_CountsCrossObjectDuplicates
#[test]
fn test_pre_push_merge_middleware_counts_cross_object_duplicates() {
    let (created_ts, duplicate_ts) = (50, 100);
    let labels = [("__name__", "series_1")];
    let req = WriteRequest {
        timeseries: vec![
            ts_ct(&labels, &[(duplicate_ts, 1.0)], created_ts),
            ts_ct(&labels, &[(duplicate_ts, 2.0)], created_ts),
        ],
        ..Default::default()
    };
    let merged = run_merge(true, req.clone());
    assert_eq!(merged.timeseries.len(), 1);
    assert_eq!(merged.timeseries[0].samples.len(), 2);
    assert_eq!(run_merge(false, req).timeseries.len(), 2);

    let registry = Registry::new();
    let limits = LimitsConfig {
        creation_grace_period: ModelDuration::from_mins(10),
        ingestion_rate: f64::MAX,
        ingestion_burst_size: i64::MAX,
        ..Default::default()
    };
    let overrides = Arc::new(Overrides::with_static_map(limits, HashMap::new()));
    let mut middleware = ValidationMiddleware::new(overrides, "user")
        .with_registry(&registry)
        .expect("metrics");
    middleware.now_ms = now_ms();
    let (result, forwarded) = run_push(middleware.wrap(Arc::new(|_| Ok(()))), merged);
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(forwarded.timeseries[0].samples.len(), 1);
    let duplicate = metric_value(
        &registry,
        "cortex_discarded_samples_total",
        "reason",
        "sample_duplicate_timestamp",
    );
    assert_eq!(duplicate, 1.0);
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .expect("time")
        .as_millis() as i64
}

fn metric_value(registry: &Registry, family: &str, label: &str, value: &str) -> f64 {
    registry
        .gather()
        .into_iter()
        .find(|f| f.get_name() == family)
        .into_iter()
        .flat_map(|f| f.get_metric().to_vec())
        .find(|m| {
            m.get_label()
                .iter()
                .any(|l| l.get_name() == label && l.get_value() == value)
        })
        .map(|m| m.get_counter().get_value())
        .unwrap_or(0.0)
}

// ---------------------------------------------------------------------------
// Validation middleware
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct TestSeries {
    labels: Vec<(&'static str, &'static str)>,
    samples: Vec<(i64, f64)>,
    histograms: Vec<Histogram>,
    exemplars: Vec<Exemplar>,
}

impl TestSeries {
    fn new(samples: &[(i64, f64)]) -> Self {
        Self {
            labels: vec![("__name__", "series")],
            samples: samples.to_vec(),
            histograms: vec![],
            exemplars: vec![],
        }
    }
    fn with_labels(mut self, labels: &[(&'static str, &'static str)]) -> Self {
        self.labels = labels.to_vec();
        self
    }
    fn with_histograms(mut self, histograms: Vec<Histogram>) -> Self {
        self.histograms = histograms;
        self
    }
    fn with_exemplars(mut self, exemplars: Vec<Exemplar>) -> Self {
        self.exemplars = exemplars;
        self
    }
    fn into_ts(self) -> TimeSeries {
        ts(&self.labels, &self.samples, self.histograms, self.exemplars)
    }
}

struct ValidationCase {
    name: &'static str,
    user: &'static str,
    input: Vec<TestSeries>,
    metadata: Vec<MetricMetadata>,
    want: Vec<TestSeries>,
    want_metadata: Vec<MetricMetadata>,
    want_err: Option<&'static str>,
    want_soft: bool,
    want_rejected: BTreeMap<&'static str, i64>,
}

impl ValidationCase {
    fn new(name: &'static str, input: Vec<TestSeries>, want: Vec<TestSeries>) -> Self {
        Self {
            name,
            user: "user",
            input,
            metadata: vec![],
            want,
            want_metadata: vec![],
            want_err: None,
            want_soft: false,
            want_rejected: BTreeMap::new(),
        }
    }
}

// Upstream: pkg/distributor/distributor_validation_middleware_test.go::TestDistributor_prePushValidationMiddleware
#[test]
fn test_pre_push_validation_middleware() {
    let now = now_ms();
    let (current, other) = (now, now - 60_000);
    let (too_old, too_new) = (now - 2 * 60 * 60 * 1000, now + 20 * 60 * 1000);
    let beyond_ooo = now - 60 * 60 * 1000;
    let valid_hist = || histogram_at(current, 2);
    let mut invalid_schema = valid_hist();
    invalid_schema.schema = 100;
    let valid_metadata = || MetricMetadata {
        metric_family_name: "series".into(),
        help: "help".into(),
        unit: "unit".into(),
        ..Default::default()
    };
    let invalid_metadata = || MetricMetadata {
        metric_family_name: "series".into(),
        help: "help".into(),
        unit: "u".repeat(4096),
        ..Default::default()
    };
    let rejected = |reason, count| BTreeMap::from([(reason, count)]);
    let base = ValidationCase::new;
    let cases = vec![
        base(
            "all samples valid",
            vec![TestSeries::new(&[(other, 1.0), (current, 2.0)])],
            vec![TestSeries::new(&[(other, 1.0), (current, 2.0)])],
        ),
        ValidationCase {
            name: "all samples invalid",
            input: vec![TestSeries::new(&[(too_old, 1.0), (too_new, 2.0)])],
            want: vec![],
            want_err: Some("timestamp is too far in the past"),
            want_rejected: BTreeMap::from([("too_far_in_future", 1), ("too_far_in_past", 1)]),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "valid and invalid samples",
            input: vec![TestSeries::new(&[
                (too_old, 1.0),
                (other, 2.0),
                (too_new, 3.0),
                (current, 4.0),
            ])],
            want: vec![TestSeries::new(&[(other, 2.0), (current, 4.0)])],
            want_err: Some("timestamp is too far in the past"),
            want_soft: true,
            want_rejected: BTreeMap::from([("too_far_in_future", 1), ("too_far_in_past", 1)]),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "valid and invalid histograms",
            input: vec![
                TestSeries::new(&[]).with_histograms(vec![histogram_at(too_old, 2), valid_hist()])
            ],
            want: vec![TestSeries::new(&[]).with_histograms(vec![valid_hist()])],
            want_err: Some("timestamp is too far in the past"),
            want_soft: true,
            want_rejected: rejected("too_far_in_past", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "invalid sample in one series",
            input: vec![
                TestSeries::new(&[(too_old, 1.0)]),
                TestSeries::new(&[(current, 2.0)]),
            ],
            want: vec![TestSeries::new(&[(current, 2.0)])],
            want_err: Some("timestamp is too far in the past"),
            want_soft: true,
            want_rejected: rejected("too_far_in_past", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "sample too far in past",
            input: vec![TestSeries::new(&[(too_old, 1.0), (current, 2.0)])],
            want: vec![TestSeries::new(&[(current, 2.0)])],
            want_err: Some("timestamp is too far in the past"),
            want_soft: true,
            want_rejected: rejected("too_far_in_past", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "sample too far in future",
            input: vec![TestSeries::new(&[(current, 1.0), (too_new, 2.0)])],
            want: vec![TestSeries::new(&[(current, 1.0)])],
            want_err: Some("timestamp is too far in the future"),
            want_soft: true,
            want_rejected: rejected("too_far_in_future", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "outside out-of-order window",
            user: "user-ooo-window",
            input: vec![TestSeries::new(&[(beyond_ooo, 1.0), (current, 2.0)])],
            want: vec![TestSeries::new(&[(current, 2.0)])],
            want_err: Some("older than the out-of-order time window"),
            want_soft: true,
            want_rejected: rejected("sample_timestamp_too_old", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "duplicate samples",
            input: vec![TestSeries::new(&[(current, 1.0), (current, 1.0)])],
            want: vec![TestSeries::new(&[(current, 1.0)])],
            want_rejected: rejected("sample_duplicate_timestamp", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "duplicate histograms",
            input: vec![TestSeries::new(&[]).with_histograms(vec![valid_hist(), valid_hist()])],
            want: vec![TestSeries::new(&[]).with_histograms(vec![valid_hist()])],
            want_rejected: rejected("sample_duplicate_timestamp", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "duplicate and invalid samples",
            input: vec![TestSeries::new(&[
                (too_old, 1.0),
                (current, 2.0),
                (current, 2.0),
            ])],
            want: vec![TestSeries::new(&[(current, 2.0)])],
            want_err: Some("timestamp is too far in the past"),
            want_soft: true,
            want_rejected: BTreeMap::from([
                ("sample_duplicate_timestamp", 1),
                ("too_far_in_past", 1),
            ]),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "invalid float and valid histogram",
            input: vec![TestSeries::new(&[(too_old, 1.0)]).with_histograms(vec![valid_hist()])],
            want: vec![TestSeries::new(&[]).with_histograms(vec![valid_hist()])],
            want_err: Some("timestamp is too far in the past"),
            want_soft: true,
            want_rejected: rejected("too_far_in_past", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "valid float and invalid histogram",
            input: vec![
                TestSeries::new(&[(current, 1.0)]).with_histograms(vec![histogram_at(too_new, 2)])
            ],
            want: vec![TestSeries::new(&[(current, 1.0)])],
            want_err: Some("timestamp is too far in the future"),
            want_soft: true,
            want_rejected: rejected("too_far_in_future", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "invalid histogram schema",
            input: vec![TestSeries::new(&[(current, 1.0)]).with_histograms(vec![invalid_schema])],
            want: vec![TestSeries::new(&[(current, 1.0)])],
            want_err: Some("invalid schema: 100"),
            want_soft: true,
            want_rejected: rejected("invalid_native_histogram_schema", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "too many histogram buckets",
            user: "user-max-buckets",
            input: vec![TestSeries::new(&[(current, 1.0)]).with_histograms(vec![valid_hist()])],
            want: vec![TestSeries::new(&[(current, 1.0)])],
            want_err: Some("too many buckets"),
            want_soft: true,
            want_rejected: rejected("max_native_histogram_buckets", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "invalid labels keep valid series",
            input: vec![
                TestSeries::new(&[(other, 1.0)]).with_labels(&[("foo", "bar")]),
                TestSeries::new(&[(current, 3.0)]),
            ],
            want: vec![TestSeries::new(&[(current, 3.0)])],
            want_err: Some("no metric name"),
            want_soft: true,
            want_rejected: rejected("missing_metric_name", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "invalid labels count all samples",
            input: vec![
                TestSeries::new(&[(other - 2, 1.0), (other - 1, 2.0), (other, 3.0)])
                    .with_labels(&[("foo", "bar")]),
                TestSeries::new(&[(current, 4.0)]),
            ],
            want: vec![TestSeries::new(&[(current, 4.0)])],
            want_err: Some("no metric name"),
            want_soft: true,
            want_rejected: rejected("missing_metric_name", 3),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "invalid labels count samples and histograms",
            input: vec![
                TestSeries::new(&[(other - 1, 1.0), (other, 2.0)])
                    .with_labels(&[("foo", "bar")])
                    .with_histograms(vec![histogram_at(current - 1, 2), valid_hist()]),
                TestSeries::new(&[(current, 3.0)]),
            ],
            want: vec![TestSeries::new(&[(current, 3.0)])],
            want_err: Some("no metric name"),
            want_soft: true,
            want_rejected: rejected("missing_metric_name", 4),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "all invalid labels",
            input: vec![TestSeries::new(&[(other, 1.0)]).with_labels(&[("foo", "bar")])],
            want: vec![],
            want_err: Some("no metric name"),
            want_rejected: rejected("missing_metric_name", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "exemplars kept when samples dropped",
            user: "user-exemplars",
            input: vec![TestSeries::new(&[(too_old, 1.0), (current, 2.0)])
                .with_exemplars(vec![exemplar(&[("trace_id", "abc")], current, 1.0)])],
            want: vec![
                TestSeries::new(&[(current, 2.0)]).with_exemplars(vec![exemplar(
                    &[("trace_id", "abc")],
                    current,
                    1.0,
                )]),
            ],
            want_err: Some("timestamp is too far in the past"),
            want_soft: true,
            want_rejected: rejected("too_far_in_past", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "series error precedes metadata error",
            input: vec![TestSeries::new(&[(too_old, 1.0), (current, 1.0)])],
            metadata: vec![invalid_metadata()],
            want: vec![TestSeries::new(&[(current, 1.0)])],
            want_metadata: vec![],
            want_err: Some("timestamp is too far in the past"),
            want_soft: true,
            want_rejected: rejected("too_far_in_past", 1),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "valid metadata",
            input: vec![TestSeries::new(&[(current, 1.0)])],
            metadata: vec![valid_metadata()],
            want: vec![TestSeries::new(&[(current, 1.0)])],
            want_metadata: vec![valid_metadata()],
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "metadata error",
            input: vec![TestSeries::new(&[(current, 1.0)])],
            metadata: vec![invalid_metadata()],
            want: vec![TestSeries::new(&[(current, 1.0)])],
            want_metadata: vec![],
            want_err: Some("unit name length exceeds the limit"),
            ..base("", vec![], vec![])
        },
        ValidationCase {
            name: "metadata error only",
            input: vec![],
            metadata: vec![invalid_metadata()],
            want: vec![],
            want_metadata: vec![],
            want_err: Some("unit name length exceeds the limit"),
            ..base("", vec![], vec![])
        },
    ];

    for case in cases {
        let mut limits = LimitsConfig {
            past_grace_period: ModelDuration::from_hours(1),
            creation_grace_period: ModelDuration::from_mins(10),
            native_histograms_ingestion_enabled: true,
            ingestion_rate: f64::MAX,
            ingestion_burst_size: i64::MAX,
            ..LimitsConfig::default()
        };
        let mut tenants = HashMap::new();
        let mut ooo = limits.clone();
        ooo.past_grace_period = ModelDuration::ZERO;
        ooo.out_of_order_time_window = ModelDuration::from_mins(30);
        ooo.enforce_out_of_order_window_on_distributor = true;
        tenants.insert("user-ooo-window".to_string(), ooo);
        let mut max_buckets = limits.clone();
        max_buckets.max_native_histogram_buckets = 1;
        max_buckets.reduce_native_histogram_over_max_buckets = false;
        tenants.insert("user-max-buckets".to_string(), max_buckets);
        let mut exemplars = limits.clone();
        exemplars.max_global_exemplars_per_user = 100;
        tenants.insert("user-exemplars".to_string(), exemplars);
        limits.max_global_exemplars_per_user = 100;
        let registry = Registry::new();
        let overrides = Arc::new(Overrides::with_static_map(limits, tenants));
        let mut middleware = ValidationMiddleware::new(overrides, case.user)
            .with_registry(&registry)
            .expect("metrics");
        middleware.now_ms = now;
        let req = WriteRequest {
            timeseries: case
                .input
                .iter()
                .cloned()
                .map(TestSeries::into_ts)
                .collect(),
            metadata: case.metadata.clone(),
            ..Default::default()
        };
        let (result, forwarded) = run_push(middleware.wrap(Arc::new(|_| Ok(()))), req);
        match case.want_err {
            None => assert!(result.is_ok(), "{}: {:?}", case.name, result.err()),
            Some(expected) => {
                let err = result.expect_err(case.name);
                assert!(err.to_string().contains(expected), "{}: {err}", case.name);
                let validation = err
                    .downcast_ref::<ValidationError>()
                    .expect("validation error");
                assert_eq!(validation.soft, case.want_soft, "{}", case.name);
                if case.want_soft {
                    let expected_rejected: i64 = case
                        .want_rejected
                        .iter()
                        .filter(|(reason, _)| **reason != "sample_duplicate_timestamp")
                        .map(|(_, count)| *count)
                        .sum();
                    assert_eq!(
                        validation.rejected_samples, expected_rejected,
                        "{}",
                        case.name
                    );
                }
            }
        }
        let expected_ts: Vec<TimeSeries> = case.want.into_iter().map(TestSeries::into_ts).collect();
        assert_eq!(
            forwarded.timeseries.len(),
            expected_ts.len(),
            "{}",
            case.name
        );
        for (actual, expected) in forwarded.timeseries.iter().zip(&expected_ts) {
            assert_eq!(actual.samples, expected.samples, "{}", case.name);
            assert_eq!(actual.histograms, expected.histograms, "{}", case.name);
            assert_eq!(actual.exemplars, expected.exemplars, "{}", case.name);
        }
        assert_eq!(forwarded.metadata, case.want_metadata, "{}", case.name);
        for (reason, expected_count) in case.want_rejected {
            assert_eq!(
                metric_value(
                    &registry,
                    "cortex_discarded_samples_total",
                    "reason",
                    reason
                ),
                expected_count as f64,
                "{} reason {reason}",
                case.name
            );
        }
    }
}

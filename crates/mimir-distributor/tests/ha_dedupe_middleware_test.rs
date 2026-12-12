// Upstream: pkg/distributor/distributor_test.go::TestHaDedupeMiddleware
// Upstream: pkg/distributor/distributor_test.go::TestHaDedupeMiddleware_DedupedSamplesMetric

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use mimir_common::errors::{Code, ErrorCause, ErrorWithStatus};
use mimir_config::{LimitsConfig, Overrides};
use mimir_distributor::distributor::Distributor;
use mimir_distributor::distributor_test_support::{prepare, PrepConfig};
use mimir_distributor::errors::{HaDedupeError, MessageError};
use mimir_distributor::errors::{ReplicasDidNotMatchError, TooManyClustersError};
use mimir_distributor::ha_dedupe::{request_group, HaDedupe};
use mimir_distributor::ha_tracker::{HaTracker, HaTrackerError};
use mimir_proto::cortexpb::{LabelPair, Sample, TimeSeries, WriteRequest};
use prometheus::Registry;

const USER: &str = "user";
const REPLICA1: &str = "replicaA";
const REPLICA2: &str = "replicaB";
const CLUSTER1: &str = "clusterA";
const CLUSTER2: &str = "clusterB";

struct TestTracker {
    enabled: bool,
    max_clusters: i64,
    max_label_value_length: i64,
    clusters: Mutex<HashMap<String, HashMap<String, String>>>,
}

impl TestTracker {
    fn new(enabled: bool) -> Self {
        Self {
            enabled,
            max_clusters: 1,
            max_label_value_length: 15,
            clusters: Mutex::new(HashMap::new()),
        }
    }
}

#[async_trait::async_trait]
impl HaTracker for TestTracker {
    async fn check_replica(
        &self,
        user: &str,
        cluster: &str,
        replica: &str,
        _now_ms: i64,
        _sample_time_ms: i64,
    ) -> Result<(), HaTrackerError> {
        if !self.enabled {
            return Ok(());
        }
        let mut users = self.clusters.lock().unwrap_or_else(|e| e.into_inner());
        let clusters = users.entry(user.to_string()).or_default();
        if let Some(elected) = clusters.get(cluster) {
            if elected == replica {
                return Ok(());
            }
            return Err(HaTrackerError::ReplicasDidNotMatch(
                ReplicasDidNotMatchError::new(replica, elected),
            ));
        }
        if self.max_clusters > 0 && clusters.len() >= self.max_clusters as usize {
            return Err(HaTrackerError::TooManyClusters(TooManyClustersError::new(
                self.max_clusters,
            )));
        }
        clusters.insert(cluster.to_string(), replica.to_string());
        Ok(())
    }

    fn max_label_value_length(&self, _user: &str) -> i64 {
        self.max_label_value_length
    }
}

struct TestDeduper {
    dedupe: HaDedupe,
    distributor: Distributor,
    now_ms: i64,
}

fn deduper(per_sample: bool, accept: bool, tracker_enabled: bool) -> TestDeduper {
    let limits = LimitsConfig {
        accept_ha_samples: accept,
        ha_tracker_per_sample_dedupe: per_sample,
        ha_max_clusters: 1,
        max_label_value_length: 15,
        ..LimitsConfig::default()
    };
    let dedupe = HaDedupe::new(
        std::sync::Arc::new(Overrides::new(limits)),
        std::sync::Arc::new(TestTracker::new(tracker_enabled)),
        None,
        None,
    );
    let distributor = prepare(PrepConfig::default())
        .into_iter()
        .next()
        .map(|p| p.distributor)
        .unwrap_or_else(|| panic!("one prepared distributor"));
    TestDeduper {
        dedupe,
        distributor,
        now_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0),
    }
}

fn labels(pairs: &[(&str, &str)]) -> Vec<LabelPair> {
    pairs
        .iter()
        .map(|(n, v)| LabelPair::from_strs(n, v))
        .collect()
}

fn generated_request(count: usize, replica: Option<&str>, cluster: Option<&str>) -> WriteRequest {
    let mut req = WriteRequest::default();
    for i in 0..count {
        let mut pairs = vec![("__name__", "foo"), ("bar", "baz")];
        if let Some(replica) = replica {
            pairs.push(("__replica__", replica));
        }
        if let Some(cluster) = cluster {
            pairs.push(("cluster", cluster));
        }
        let sample_label = i.to_string();
        pairs.push(("sample", &sample_label));
        req.timeseries.push(TimeSeries {
            labels: labels(&pairs),
            samples: vec![Sample {
                value: 100.0 + i as f64,
                timestamp_ms: 100 + i as i64,
            }],
            ..Default::default()
        });
    }
    req
}

fn non_ha_request(count: usize) -> WriteRequest {
    generated_request(count, None, None)
}

fn merge_requests(reqs: Vec<WriteRequest>) -> WriteRequest {
    let mut out = WriteRequest::default();
    for (i, mut req) in reqs.into_iter().enumerate() {
        out.timeseries.append(&mut req.timeseries);
        if i == 0 {
            out.metadata = req.metadata;
            out.source = req.source;
        }
    }
    out
}

type Next<'a> = dyn FnMut(&mut WriteRequest) -> Result<(), HaDedupeError> + Send + 'a;

fn run_dedupe(
    d: &TestDeduper,
    user: Option<&str>,
    req: &mut WriteRequest,
    next: &mut Next<'_>,
) -> Result<(), Option<ErrorWithStatus>> {
    let Some(user) = user else {
        return Err(Some(
            d.distributor
                .handle_push_error(&MessageError("no org id".to_string())),
        ));
    };
    if req.timeseries.is_empty() || !d.dedupe.accept_ha_samples(user) {
        return next(req).map_err(|err| Some(d.distributor.handle_push_error(&err)));
    }
    let group = request_group(req, "group");
    let result = if d.dedupe.per_sample_dedupe(user) {
        futures::executor::block_on(
            d.dedupe
                .dedupe_per_sample(user, req, d.now_ms, &group, next),
        )
    } else {
        futures::executor::block_on(
            d.dedupe
                .dedupe_per_request(user, req, d.now_ms, &group, next),
        )
    };
    result.map_err(|err| Some(d.distributor.handle_push_error(&err)))
}

#[derive(Clone, Copy)]
struct ExpectedError {
    code: Code,
    cause: Option<ErrorCause>,
    kind: &'static str,
}

const DEDUPED: ExpectedError = ExpectedError {
    code: Code::AlreadyExists,
    cause: Some(ErrorCause::ReplicasDidNotMatch),
    kind: "replicas did not match",
};
const TOO_MANY: ExpectedError = ExpectedError {
    code: Code::FailedPrecondition,
    cause: Some(ErrorCause::TooManyClusters),
    kind: "maximum number of high-availability (HA) clusters",
};
const NO_ORG: ExpectedError = ExpectedError {
    code: Code::Internal,
    cause: None,
    kind: "no org id",
};

struct Case {
    name: &'static str,
    user: Option<&'static str>,
    tracker_enabled: bool,
    accept: bool,
    reqs: Vec<WriteRequest>,
    expected_reqs: Vec<WriteRequest>,
    expected_next_calls: usize,
    expected_errors: Vec<Option<ExpectedError>>,
}

fn base_cases() -> Vec<Case> {
    vec![
        Case {
            name: "no changes on empty request",
            user: Some(USER),
            tracker_enabled: true,
            accept: true,
            reqs: vec![WriteRequest::default()],
            expected_reqs: vec![WriteRequest::default()],
            expected_next_calls: 1,
            expected_errors: vec![None],
        },
        Case {
            name: "no changes if accept HA samples is false",
            user: Some(USER),
            tracker_enabled: true,
            accept: false,
            reqs: vec![generated_request(5, Some(REPLICA1), Some(CLUSTER1))],
            expected_reqs: vec![generated_request(5, Some(REPLICA1), Some(CLUSTER1))],
            expected_next_calls: 1,
            expected_errors: vec![None],
        },
        Case {
            name: "remove replica label with HA tracker disabled",
            user: Some(USER),
            tracker_enabled: false,
            accept: true,
            reqs: vec![generated_request(5, Some(REPLICA1), Some(CLUSTER1))],
            expected_reqs: vec![generated_request(5, None, Some(CLUSTER1))],
            expected_next_calls: 1,
            expected_errors: vec![None],
        },
        Case {
            name: "do nothing without user in context, don't even call next",
            user: None,
            tracker_enabled: true,
            accept: true,
            reqs: vec![generated_request(5, Some(REPLICA1), Some(CLUSTER1))],
            expected_reqs: Vec::new(),
            expected_next_calls: 0,
            expected_errors: vec![Some(NO_ORG)],
        },
        Case {
            name: "perform HA deduplication",
            user: Some(USER),
            tracker_enabled: true,
            accept: true,
            reqs: vec![
                generated_request(5, Some(REPLICA1), Some(CLUSTER1)),
                generated_request(5, Some(REPLICA2), Some(CLUSTER1)),
            ],
            expected_reqs: vec![generated_request(5, None, Some(CLUSTER1))],
            expected_next_calls: 1,
            expected_errors: vec![None, Some(DEDUPED)],
        },
        Case {
            name: "exceed max ha clusters limit",
            user: Some(USER),
            tracker_enabled: true,
            accept: true,
            reqs: vec![
                generated_request(5, Some(REPLICA1), Some(CLUSTER1)),
                generated_request(5, Some(REPLICA2), Some(CLUSTER1)),
                generated_request(5, Some(REPLICA1), Some(CLUSTER2)),
                generated_request(5, Some(REPLICA2), Some(CLUSTER2)),
            ],
            expected_reqs: vec![generated_request(5, None, Some(CLUSTER1))],
            expected_next_calls: 1,
            expected_errors: vec![None, Some(DEDUPED), Some(TOO_MANY), Some(TOO_MANY)],
        },
    ]
}

fn per_sample_cases() -> Vec<Case> {
    vec![
        Case {
            name: "mixed accepted and deduped replicas in single request",
            user: Some(USER),
            tracker_enabled: true,
            accept: true,
            reqs: vec![
                generated_request(1, Some(REPLICA1), Some(CLUSTER1)),
                merge_requests(vec![
                    generated_request(3, Some(REPLICA1), Some(CLUSTER1)),
                    generated_request(3, Some(REPLICA2), Some(CLUSTER1)),
                ]),
            ],
            expected_reqs: vec![
                generated_request(1, None, Some(CLUSTER1)),
                generated_request(3, None, Some(CLUSTER1)),
            ],
            expected_next_calls: 2,
            expected_errors: vec![None, Some(DEDUPED)],
        },
        Case {
            name: "non-HA series accepted alongside HA series",
            user: Some(USER),
            tracker_enabled: true,
            accept: true,
            reqs: vec![
                generated_request(1, Some(REPLICA1), Some(CLUSTER1)),
                merge_requests(vec![
                    generated_request(2, Some(REPLICA1), Some(CLUSTER1)),
                    non_ha_request(2),
                    generated_request(2, Some(REPLICA2), Some(CLUSTER1)),
                ]),
            ],
            expected_reqs: vec![
                generated_request(1, None, Some(CLUSTER1)),
                merge_requests(vec![
                    generated_request(2, None, Some(CLUSTER1)),
                    non_ha_request(2),
                ]),
            ],
            expected_next_calls: 2,
            expected_errors: vec![None, Some(DEDUPED)],
        },
        Case {
            name: "mixed too-many-clusters and accepted replicas returns rejection error",
            user: Some(USER),
            tracker_enabled: true,
            accept: true,
            reqs: vec![
                generated_request(2, Some(REPLICA1), Some(CLUSTER1)),
                merge_requests(vec![
                    generated_request(2, Some(REPLICA1), Some(CLUSTER1)),
                    generated_request(2, Some(REPLICA1), Some(CLUSTER2)),
                ]),
            ],
            expected_reqs: vec![
                generated_request(2, None, Some(CLUSTER1)),
                generated_request(2, None, Some(CLUSTER1)),
            ],
            expected_next_calls: 2,
            expected_errors: vec![None, Some(TOO_MANY)],
        },
    ]
}

fn assert_error(actual: &Option<ErrorWithStatus>, expected: ExpectedError, case: &str) {
    let err = actual
        .as_ref()
        .unwrap_or_else(|| panic!("{case}: expected error"));
    assert_eq!(err.grpc_code, expected.code, "{case}");
    assert!(
        err.message.contains(expected.kind),
        "{case}: {}",
        err.message
    );
    match expected.cause {
        Some(cause) => {
            let details = err
                .details
                .as_ref()
                .unwrap_or_else(|| panic!("{case}: missing details"));
            assert_eq!(details.cause, cause, "{case}");
        }
        None => assert!(err.details.is_none(), "{case}"),
    }
}

fn run_cases(cases: Vec<Case>, per_sample: bool) {
    for case in cases {
        let d = deduper(per_sample, case.accept, case.tracker_enabled);
        let mut got_reqs = Vec::new();
        let mut next_calls = 0usize;
        let mut got_errors = Vec::new();
        for mut req in case.reqs {
            let result = {
                let mut next = |req: &mut WriteRequest| -> Result<(), HaDedupeError> {
                    next_calls += 1;
                    got_reqs.push(req.clone());
                    Ok(())
                };
                run_dedupe(&d, case.user, &mut req, &mut next)
            };
            got_errors.push(result.err().flatten());
        }
        assert_eq!(got_reqs, case.expected_reqs, "{}", case.name);
        assert_eq!(next_calls, case.expected_next_calls, "{}", case.name);
        assert_eq!(
            got_errors.len(),
            case.expected_errors.len(),
            "{}",
            case.name
        );
        for (actual, expected) in got_errors.iter().zip(&case.expected_errors) {
            match expected {
                None => assert!(actual.is_none(), "{}: {:?}", case.name, actual),
                Some(expected) => assert_error(actual, *expected, case.name),
            }
        }
    }
}

#[test]
fn test_ha_dedupe_middleware() {
    run_cases(base_cases(), false);
    run_cases(base_cases(), true);
    run_cases(per_sample_cases(), true);
}

fn metric_value(registry: &Registry, user: &str, cluster: &str) -> f64 {
    for family in registry.gather() {
        if family.get_name() != "cortex_distributor_deduped_samples_total" {
            continue;
        }
        for metric in family.get_metric() {
            let labels: HashMap<&str, &str> = metric
                .get_label()
                .iter()
                .map(|l| (l.get_name(), l.get_value()))
                .collect();
            if labels.get("user") == Some(&user) && labels.get("cluster") == Some(&cluster) {
                return metric.get_counter().get_value();
            }
        }
    }
    0.0
}

#[test]
fn test_ha_dedupe_middleware_deduped_samples_metric() {
    for per_sample in [false, true] {
        let registry = Registry::new();
        let limits = LimitsConfig {
            accept_ha_samples: true,
            ha_tracker_per_sample_dedupe: per_sample,
            ha_max_clusters: 1,
            ..LimitsConfig::default()
        };
        let dedupe = HaDedupe::new(
            std::sync::Arc::new(Overrides::new(limits)),
            std::sync::Arc::new(TestTracker::new(true)),
            None,
            Some(&registry),
        );
        let distributor = prepare(PrepConfig::default())
            .into_iter()
            .next()
            .map(|p| p.distributor)
            .unwrap_or_else(|| panic!("one prepared distributor"));
        let d = TestDeduper {
            dedupe,
            distributor,
            now_ms: 1,
        };
        let mut next_calls = 0usize;
        let mut first = generated_request(5, Some(REPLICA1), Some(CLUSTER1));
        let mut next = |_: &mut WriteRequest| -> Result<(), HaDedupeError> {
            next_calls += 1;
            Ok(())
        };
        assert!(run_dedupe(&d, Some(USER), &mut first, &mut next).is_ok());

        let mut second = generated_request(5, Some(REPLICA2), Some(CLUSTER1));
        let expected_deduped = second
            .timeseries
            .iter()
            .map(|ts| ts.samples.len() + ts.histograms.len())
            .sum::<usize>() as f64;
        let result = run_dedupe(&d, Some(USER), &mut second, &mut next);
        assert!(result.is_err());
        assert!(expected_deduped > 0.0);
        assert_eq!(next_calls, 1);
        assert_eq!(
            metric_value(&registry, USER, CLUSTER1),
            expected_deduped,
            "per_sample={per_sample}"
        );
    }
}

// Upstream: pkg/distributor/distributor_test.go::TestRelabelMiddleware
// Upstream: pkg/distributor/distributor_test.go::TestSortAndFilterMiddleware

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mimir_config::{LimitsConfig, MetricRelabelConfig, Overrides};
use mimir_distributor::distributor::META_LABEL_TENANT_ID;
use mimir_distributor::distributor_middleware::{
    pre_push_relabel_middleware, pre_push_sort_and_filter_middleware,
};
use mimir_distributor::errors::PushError;
use mimir_distributor::push::PushFunc;
use mimir_distributor::request::Request;
use mimir_proto::cortexpb::{LabelPair, Sample, TimeSeries, WriteRequest};

const USER: &str = "user";

fn labels(pairs: &[(&str, &str)]) -> Vec<LabelPair> {
    pairs
        .iter()
        .map(|(n, v)| LabelPair::from_strs(n, v))
        .collect()
}

fn generated_request(count: usize, pairs: &[(&str, &str)]) -> WriteRequest {
    let mut req = WriteRequest::default();
    for i in 0..count {
        let owned: Vec<(String, String)> = pairs
            .iter()
            .map(|(n, v)| ((*n).to_string(), format!("{v}{i}")))
            .collect();
        req.timeseries.push(TimeSeries {
            labels: owned
                .iter()
                .map(|(n, v)| LabelPair::from_strs(n, v))
                .collect(),
            samples: vec![Sample {
                value: 100.0 + i as f64,
                timestamp_ms: 100 + i as i64,
            }],
            ..Default::default()
        });
    }
    req
}

fn single_series_request(labels_in: &[(&str, &str)]) -> WriteRequest {
    WriteRequest {
        timeseries: vec![TimeSeries {
            labels: labels(labels_in),
            samples: vec![Sample {
                value: 1.23,
                timestamp_ms: 123,
            }],
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn capture_next(captured: Arc<std::sync::Mutex<Vec<WriteRequest>>>) -> PushFunc {
    Arc::new(move |req| {
        let body = req
            .request_mut()
            .cloned()
            .unwrap_or_else(|| panic!("parsed request"));
        captured.lock().expect("captured").push(body);
        req.clean_up();
        req.add_cleanup(|| panic!("cleanup called twice"));
        Ok(())
    })
}

fn run(
    push: PushFunc,
    req: WriteRequest,
    cleanup_count: Arc<AtomicUsize>,
) -> Result<(), PushError> {
    let mut request = Request::new_parsed(req, 0);
    let count = Arc::clone(&cleanup_count);
    request.add_cleanup(move || {
        count.fetch_add(1, Ordering::SeqCst);
    });
    let result = push(&mut request);
    std::mem::forget(request);
    result
}

#[test]
fn test_relabel_middleware() {
    let relabel_prefix = MetricRelabelConfig {
        source_labels: vec!["label1".to_string()],
        target_label: Some("target".to_string()),
        replacement: Some("prefix_$1".to_string()),
        ..MetricRelabelConfig::default()
    };
    let relabel_tenant = MetricRelabelConfig {
        source_labels: vec![META_LABEL_TENANT_ID.to_string()],
        target_label: Some("tenant_id".to_string()),
        replacement: Some("$1".to_string()),
        ..MetricRelabelConfig::default()
    };
    type RelabelCase = (
        &'static str,
        Option<&'static str>,
        Vec<MetricRelabelConfig>,
        Vec<&'static str>,
        Vec<WriteRequest>,
        Vec<WriteRequest>,
        Vec<bool>,
    );
    let cases: Vec<RelabelCase> = vec![
        (
            "do nothing",
            Some(USER),
            vec![],
            vec![],
            vec![generated_request(
                5,
                &[("__name__", "metric1"), ("label", "value_")],
            )],
            vec![generated_request(
                5,
                &[("__name__", "metric1"), ("label", "value_")],
            )],
            vec![false],
        ),
        (
            "no user in context",
            None,
            vec![],
            vec![],
            vec![generated_request(
                5,
                &[("__name__", "metric1"), ("label", "value_")],
            )],
            vec![],
            vec![true],
        ),
        (
            "apply a relabel rule",
            Some(USER),
            vec![],
            vec!["label1", "label3"],
            vec![generated_request(
                5,
                &[
                    ("__name__", "metric1"),
                    ("label1", "value1"),
                    ("label2", "value2"),
                    ("label3", "value3"),
                ],
            )],
            vec![generated_request(
                5,
                &[("__name__", "metric1"), ("label2", "value2")],
            )],
            vec![false],
        ),
        (
            "drop two out of three labels",
            Some(USER),
            vec![relabel_prefix],
            vec![],
            vec![generated_request(
                5,
                &[("__name__", "metric1"), ("label1", "value1")],
            )],
            vec![generated_request(
                5,
                &[
                    ("__name__", "metric1"),
                    ("label1", "value1"),
                    ("target", "prefix_value1"),
                ],
            )],
            vec![false],
        ),
        (
            "drop entire series if they have no labels",
            Some(USER),
            vec![],
            vec!["__name__", "label2", "label3"],
            vec![
                generated_request(5, &[("__name__", "metric1"), ("label1", "value1")]),
                generated_request(5, &[("__name__", "metric2"), ("label2", "value2")]),
                generated_request(5, &[("__name__", "metric3"), ("label3", "value3")]),
                generated_request(5, &[("__name__", "metric4"), ("label4", "value4")]),
            ],
            vec![
                generated_request(5, &[("label1", "value1")]),
                WriteRequest::default(),
                WriteRequest::default(),
                generated_request(5, &[("label4", "value4")]),
            ],
            vec![false, false, false, false],
        ),
        (
            "__meta_tenant_id available and cleaned up afterwards",
            Some(USER),
            vec![relabel_tenant],
            vec![],
            vec![single_series_request(&[
                ("__name__", "metric1"),
                ("label1", "value1"),
            ])],
            vec![single_series_request(&[
                ("__name__", "metric1"),
                ("label1", "value1"),
                ("tenant_id", "user"),
            ])],
            vec![false],
        ),
    ];

    for (name, user, relabel_configs, drop_labels, reqs, expected, expect_errs) in cases {
        let limits = LimitsConfig {
            metric_relabel_configs: relabel_configs,
            drop_labels: drop_labels.into_iter().map(str::to_string).collect(),
            ..LimitsConfig::default()
        };
        let overrides = Arc::new(Overrides::new(limits));
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let push = pre_push_relabel_middleware(overrides, user.map(str::to_string))(capture_next(
            Arc::clone(&captured),
        ));
        let mut got_errs = Vec::new();
        for req in reqs {
            let cleanup_count = Arc::new(AtomicUsize::new(0));
            let result = run(Arc::clone(&push), req, Arc::clone(&cleanup_count));
            got_errs.push(result.is_err());
            assert_eq!(cleanup_count.load(Ordering::SeqCst), 1, "{name}");
        }
        assert_eq!(*captured.lock().expect("captured"), expected, "{name}");
        assert_eq!(got_errs, expect_errs, "{name}");
    }
}

#[test]
fn test_sort_and_filter_middleware() {
    let cases = vec![
        (
            "unsorted labels",
            generated_request(
                5,
                &[
                    ("__name__", "metric1"),
                    ("labelb", "valueb"),
                    ("labela", "valuea"),
                ],
            ),
            generated_request(
                5,
                &[
                    ("__name__", "metric1"),
                    ("labela", "valuea"),
                    ("labelb", "valueb"),
                ],
            ),
        ),
        (
            "empty labels",
            {
                let mut req = generated_request(5, &[("__name__", "metric1")]);
                for ts in &mut req.timeseries {
                    ts.labels.push(LabelPair::from_strs("empty", ""));
                }
                req
            },
            generated_request(5, &[("__name__", "metric1")]),
        ),
    ];

    for (name, req, expected) in cases {
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let push = pre_push_sort_and_filter_middleware()(capture_next(Arc::clone(&captured)));
        let cleanup_count = Arc::new(AtomicUsize::new(0));
        run(Arc::clone(&push), req, Arc::clone(&cleanup_count)).expect("push succeeds");
        assert_eq!(cleanup_count.load(Ordering::SeqCst), 1, "{name}");
        assert_eq!(
            *captured.lock().expect("captured"),
            vec![expected],
            "{name}"
        );
    }
}

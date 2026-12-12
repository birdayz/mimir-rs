mod support;

use mimir_proto::cortexpb::{
    self, BucketSpan, Exemplar, Histogram, LabelPair, MetricMetadata, Sample, TimeSeries,
};
use support::nop_logger;

use mimir_continuoustest::ingest_storage_record::{
    drop_exact_duplicates, drop_meaningless_metadata, exemplar_equal, histogram_equal,
    IngestStorageRecordTest,
};

fn md(
    family: &str,
    help: &str,
    t: cortexpb::metric_metadata::MetricType,
    unit: &str,
) -> MetricMetadata {
    MetricMetadata {
        r#type: t as i32,
        metric_family_name: family.to_string(),
        help: help.to_string(),
        unit: unit.to_string(),
    }
}

// Upstream: pkg/continuoustest/ingest_storage_record_test.go::TestDropExactDuplicates
#[test]
fn test_drop_exact_duplicates() {
    use cortexpb::metric_metadata::MetricType::*;
    let cases = vec![
        ("empty input", vec![], vec![]),
        ("nil input", vec![], vec![]),
        (
            "single item",
            vec![md("test_metric", "Test help text", Counter, "seconds")],
            vec![md("test_metric", "Test help text", Counter, "seconds")],
        ),
        (
            "no duplicates",
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric2", "Help 2", Gauge, "bytes"),
            ],
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric2", "Help 2", Gauge, "bytes"),
            ],
        ),
        (
            "exact duplicates",
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric2", "Help 2", Gauge, "bytes"),
            ],
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric2", "Help 2", Gauge, "bytes"),
            ],
        ),
        (
            "partial duplicates - different help",
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric1", "Help 1 different", Counter, "seconds"),
            ],
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric1", "Help 1 different", Counter, "seconds"),
            ],
        ),
        (
            "partial duplicates - different type",
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric1", "Help 1", Gauge, "seconds"),
            ],
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric1", "Help 1", Gauge, "seconds"),
            ],
        ),
        (
            "partial duplicates - different unit",
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric1", "Help 1", Counter, "bytes"),
            ],
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric1", "Help 1", Counter, "bytes"),
            ],
        ),
        (
            "multiple exact duplicates",
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric2", "Help 2", Gauge, "bytes"),
            ],
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric2", "Help 2", Gauge, "bytes"),
            ],
        ),
        (
            "complex case with mixed duplicates",
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric2", "Help 2", Gauge, "bytes"),
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric3", "Help 3", Histogram, "count"),
                md("metric2", "Help 2", Gauge, "bytes"),
            ],
            vec![
                md("metric1", "Help 1", Counter, "seconds"),
                md("metric2", "Help 2", Gauge, "bytes"),
                md("metric3", "Help 3", Histogram, "count"),
            ],
        ),
    ];
    for (name, input, expected) in cases {
        let result = drop_exact_duplicates(&input);
        assert_eq!(expected, result, "{name}");
        let mut seen = std::collections::HashSet::new();
        for item in &result {
            let key = format!(
                "{}|{}|{}|{}",
                item.metric_family_name, item.help, item.r#type, item.unit
            );
            assert!(seen.insert(key), "{name}: duplicate found");
        }
    }
}

// Upstream: pkg/continuoustest/ingest_storage_record_test.go::TestDropExactDuplicatesPreservesOrder
#[test]
fn test_drop_exact_duplicates_preserves_order() {
    use cortexpb::metric_metadata::MetricType::*;
    let input = vec![
        md("metric1", "Help 1", Counter, "seconds"),
        md("metric2", "Help 2", Gauge, "bytes"),
        md("metric1", "Help 1", Counter, "seconds"),
        md("metric3", "Help 3", Histogram, "count"),
    ];
    let result = drop_exact_duplicates(&input);
    assert_eq!(3, result.len());
    assert_eq!("metric1", result[0].metric_family_name);
    assert_eq!("metric2", result[1].metric_family_name);
    assert_eq!("metric3", result[2].metric_family_name);
}

// Upstream: pkg/continuoustest/ingest_storage_record_test.go::TestDropMeaninglessMetadata
#[test]
fn test_drop_meaningless_metadata() {
    use cortexpb::metric_metadata::MetricType::*;
    let input = vec![
        md("metric1", "Help 1", Counter, "seconds"),
        md("metric2", "Help 2", Gauge, "bytes"),
    ];
    assert_eq!(2, drop_meaningless_metadata(&input).len());

    let input = vec![
        md("metric1", "Help 1", Counter, "seconds"),
        md("metric3", "", Unknown, ""),
        md("metric2", "Help 2", Gauge, "bytes"),
    ];
    let result = drop_meaningless_metadata(&input);
    assert_eq!(2, result.len());
    assert_eq!("metric1", result[0].metric_family_name);
    assert_eq!("metric2", result[1].metric_family_name);

    let input = vec![
        md("metric1", "", Unknown, ""),
        md("metric2", "", Unknown, ""),
    ];
    assert!(drop_meaningless_metadata(&input).is_empty());
}

// Upstream: pkg/continuoustest/ingest_storage_record_test.go::TestExemplarEqual
#[test]
fn test_exemplar_equal() {
    let labels = |name: &str, value: &str| vec![LabelPair::from_strs(name, value)];
    let base = |ls: Vec<LabelPair>, value: f64| Exemplar {
        labels: ls,
        value,
        timestamp_ms: 1234567890,
    };
    let a = base(labels("trace_id", "abc123"), 42.5);
    let b = base(labels("trace_id", "abc123"), 42.5);
    assert!(exemplar_equal(Some(&a), Some(&b)));

    let b = base(labels("trace_id", "xyz789"), 42.5);
    assert!(!exemplar_equal(Some(&a), Some(&b)));

    let a = base(labels("trace_id", "abc123"), f64::NAN);
    let b = base(labels("trace_id", "abc123"), f64::NAN);
    assert!(exemplar_equal(Some(&a), Some(&b)));
}

fn hist(
    count: u64,
    sum: f64,
    zero_threshold: f64,
    negative_counts: Vec<f64>,
    positive_counts: Vec<f64>,
    custom_values: Vec<f64>,
) -> Histogram {
    Histogram {
        count: Some(cortexpb::histogram::Count::CountInt(count)),
        sum,
        schema: 0,
        zero_threshold,
        zero_count: Some(cortexpb::histogram::ZeroCount::ZeroCountInt(5)),
        negative_spans: vec![BucketSpan {
            offset: 0,
            length: 2,
        }],
        negative_deltas: vec![1, 2],
        negative_counts,
        positive_spans: vec![BucketSpan {
            offset: 0,
            length: 3,
        }],
        positive_deltas: vec![3, 4, 5],
        positive_counts,
        reset_hint: cortexpb::histogram::ResetHint::Unknown as i32,
        timestamp: 1234567890,
        custom_values,
    }
}

// Upstream: pkg/continuoustest/ingest_storage_record_test.go::TestHistogramEqual
#[test]
fn test_histogram_equal() {
    let h = hist(100, 42.5, 0.001, Vec::new(), Vec::new(), vec![1.1, 2.2]);
    assert!(histogram_equal(Some(&h), Some(&h.clone())));

    let mut other = h.clone();
    other.count = Some(cortexpb::histogram::Count::CountInt(200));
    assert!(!histogram_equal(Some(&h), Some(&other)));

    let mut a = h.clone();
    a.sum = f64::NAN;
    let mut b = h.clone();
    b.sum = f64::NAN;
    assert!(histogram_equal(Some(&a), Some(&b)));
    b.sum = 42.5;
    assert!(!histogram_equal(Some(&a), Some(&b)));

    let mut a = h.clone();
    a.zero_threshold = f64::NAN;
    let mut b = h.clone();
    b.zero_threshold = f64::NAN;
    assert!(histogram_equal(Some(&a), Some(&b)));
    b.zero_threshold = 0.001;
    assert!(!histogram_equal(Some(&a), Some(&b)));

    let mut a = h.clone();
    a.negative_counts = vec![1.0, f64::NAN];
    let mut b = h.clone();
    b.negative_counts = vec![1.0, f64::NAN];
    assert!(histogram_equal(Some(&a), Some(&b)));
    b.negative_counts = vec![1.0, 2.0];
    assert!(!histogram_equal(Some(&a), Some(&b)));

    let mut a = h.clone();
    a.positive_counts = vec![f64::NAN, 2.0];
    let mut b = h.clone();
    b.positive_counts = vec![f64::NAN, 2.0];
    assert!(histogram_equal(Some(&a), Some(&b)));
    b.positive_counts = vec![1.0, 2.0];
    assert!(!histogram_equal(Some(&a), Some(&b)));

    let mut a = h.clone();
    a.custom_values = vec![1.1, f64::NAN, 3.3];
    let mut b = h.clone();
    b.custom_values = vec![1.1, f64::NAN, 3.3];
    assert!(histogram_equal(Some(&a), Some(&b)));
    b.custom_values = vec![1.1, 2.2, 3.3];
    assert!(!histogram_equal(Some(&a), Some(&b)));
}

#[test]
fn test_ingest_storage_record_roundtrip_v2() {
    let cfg = mimir_continuoustest::config::IngestStorageRecordTestConfig {
        kafka: mimir_config::KafkaConfig {
            producer_max_record_size_bytes: 1_000_000,
            ..Default::default()
        },
        ..Default::default()
    };
    let test = IngestStorageRecordTest::new(cfg, nop_logger(), None);
    let req = cortexpb::WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                LabelPair::from_strs("__name__", "test_metric"),
                LabelPair::from_strs("job", "test"),
            ],
            samples: vec![Sample {
                value: 1.5,
                timestamp_ms: 1234,
            }],
            exemplars: vec![Exemplar {
                labels: vec![LabelPair::from_strs("trace_id", "abc")],
                value: 2.5,
                timestamp_ms: 1234,
            }],
            histograms: Vec::new(),
            created_timestamp: 0,
        }],
        metadata: vec![md(
            "test_metric",
            "help",
            cortexpb::metric_metadata::MetricType::Gauge,
            "u",
        )],
        ..Default::default()
    };
    let serializer =
        mimir_storage::ingest::RecordSerializer::new(mimir_storage::ingest::RecordVersion::V1);
    let (records, _) = serializer
        .to_records("topic", 3, "tenant", &req, 1_000_000)
        .unwrap();
    assert_eq!(1, records.len());
    let rec = mimir_storage::ingest::FetchedRecord {
        offset: 0,
        timestamp_ms: 0,
        key: records[0].key.clone(),
        value: records[0].value.clone(),
        headers: records[0].headers.clone(),
    };
    let report = test.test_rec(&rec, "topic", 3, Default::default());
    assert!(report.err.is_none(), "{:?}", report.err);
}

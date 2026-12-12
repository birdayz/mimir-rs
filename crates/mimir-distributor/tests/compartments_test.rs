//! Ported from github.com/grafana/mimir/pkg/distributor/compartments_test.go.

use mimir_common::compartments::TopicRouter;
use mimir_common::tenant::Metadata;
use mimir_distributor::compartments::{
    get_compartment_tokens_for_write_request, group_series_hashes_by_read_compartment,
    CompartmentTokens,
};
use mimir_proto::cortexpb::{LabelPair, MetricMetadata, Sample, TimeSeries, WriteRequest};

fn make_ts(metric: &str) -> TimeSeries {
    TimeSeries {
        labels: vec![
            LabelPair::from_strs("__name__", metric),
            LabelPair::from_strs("job", "test"),
        ],
        samples: vec![Sample {
            value: 1.0,
            timestamp_ms: 1000,
        }],
        ..Default::default()
    }
}

// Upstream: pkg/distributor/compartments_test.go::TestCompartmentTokens_WriteRequestIndexes
#[test]
fn test_compartment_tokens_write_request_indexes() {
    let ct = CompartmentTokens {
        indexes: vec![2, 5, 8, 11],
        tokens: vec![100, 200, 300, 400],
        ..Default::default()
    };
    assert_eq!(ct.write_request_indexes(&[0, 2]), vec![2, 8]);
    assert_eq!(ct.write_request_indexes(&[3]), vec![11]);
    assert_eq!(ct.write_request_indexes(&[0, 1, 2, 3]), vec![2, 5, 8, 11]);
    assert!(ct.write_request_indexes(&[]).is_empty());
}

// Upstream: pkg/distributor/compartments_test.go::TestGetCompartmentTokensForWriteRequest
#[test]
fn test_get_compartment_tokens_for_write_request() {
    let user_id = "user-1";
    let router = TopicRouter::new(3, "comp-<read-compartment-id>");
    let req = WriteRequest {
        timeseries: vec![
            make_ts("metric_a"),
            make_ts("metric_b"),
            make_ts("metric_c"),
        ],
        metadata: vec![
            MetricMetadata {
                metric_family_name: "metric_a".to_string(),
                ..Default::default()
            },
            MetricMetadata {
                metric_family_name: "metric_b".to_string(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let (compartments, initial_metadata_index) =
        get_compartment_tokens_for_write_request(&router, user_id, &req);
    assert_eq!(initial_metadata_index, 3);
    let mut seen = Vec::new();
    for ct in &compartments {
        assert!(!ct.indexes.is_empty());
        assert_eq!(ct.topic, router.topic_for_compartment(ct.compartment_id));
        assert_eq!(ct.tokens.len(), ct.indexes.len());
        for index in &ct.indexes {
            assert!(!seen.contains(index));
            seen.push(*index);
        }
    }
    assert_eq!(seen.len(), 5);
    for ct in &compartments {
        assert_eq!(
            ct.indexes.contains(&0),
            ct.indexes.contains(&3),
            "metric_a series and metadata must share a compartment"
        );
        assert_eq!(
            ct.indexes.contains(&1),
            ct.indexes.contains(&4),
            "metric_b series and metadata must share a compartment"
        );
    }

    let no_name = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![LabelPair::from_strs("foo", "bar")],
            samples: vec![Sample::default()],
            ..Default::default()
        }],
        ..Default::default()
    };
    let (compartments, _) = get_compartment_tokens_for_write_request(&router, user_id, &no_name);
    assert_eq!(
        compartments
            .iter()
            .map(|ct| ct.indexes.len())
            .sum::<usize>(),
        1
    );
}

// Upstream: pkg/distributor/compartments_test.go::TestGroupSeriesHashesByReadCompartment
#[test]
fn test_group_series_hashes_by_read_compartment() {
    let user_id = "user-1";
    let router = TopicRouter::new(5, "comp-<read-compartment-id>");
    let metadata = Metadata::parse(":source=test").expect("metadata");
    let metric_names = [
        "metric_a", "metric_b", "metric_a", "metric_c", "metric_d", "metric_b",
    ];
    let mut timeseries = Vec::new();
    let mut hashes = Vec::new();
    let mut expected: std::collections::BTreeMap<usize, Vec<u64>> =
        std::collections::BTreeMap::new();
    for (index, metric) in metric_names.iter().enumerate() {
        timeseries.push(make_ts(metric));
        let hash = 100 + index as u64;
        hashes.push(hash);
        let compartment = router.compartment_for_metric(user_id, metric);
        expected.entry(compartment).or_default().push(hash);
    }
    let expected: Vec<_> = expected
        .into_iter()
        .map(
            |(compartment, series)| mimir_distributor::compartments::UserSeries {
                user_id: format!("user-1/rc/{compartment}:source=test"),
                series,
            },
        )
        .collect();
    assert!(expected.len() > 1 && expected.len() < 5);

    assert_eq!(
        group_series_hashes_by_read_compartment(&router, user_id, &metadata, &timeseries, &hashes),
        expected
    );
    assert_eq!(
        group_series_hashes_by_read_compartment(&router, user_id, &metadata, &timeseries, &hashes),
        expected
    );
}

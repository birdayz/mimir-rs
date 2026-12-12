//! Ported upstream tests for `pkg/scheduler/schedulerpb`.

use std::collections::HashMap;

use mimir_proto::schedulerpb::{
    map_to_metadata_slice, metadata_slice_to_map, MetadataItem, MetadataMapTracingCarrier,
    ERR_SCHEDULER_IS_NOT_RUNNING,
};

// Upstream: pkg/scheduler/schedulerpb/custom.go::ErrSchedulerIsNotRunning (custom helper coverage)
#[test]
fn upstream_schedulerpb_custom_err_scheduler_is_not_running() {
    assert_eq!(ERR_SCHEDULER_IS_NOT_RUNNING, "scheduler is not running");
}

// Upstream: pkg/scheduler/schedulerpb/custom.go::MetadataSliceToMap (custom helper coverage)
#[test]
fn upstream_schedulerpb_custom_metadata_slice_to_map() {
    let items = vec![
        MetadataItem {
            key: "tenant".to_string(),
            value: vec!["a".to_string(), "b".to_string()],
        },
        MetadataItem {
            key: "empty".to_string(),
            value: vec![],
        },
    ];
    let map = metadata_slice_to_map(&items);
    assert_eq!(
        map.get("tenant"),
        Some(&vec!["a".to_string(), "b".to_string()])
    );
    assert_eq!(map.get("empty"), Some(&Vec::<String>::new()));
}

// Upstream: pkg/scheduler/schedulerpb/custom.go::MapToMetadataSlice (custom helper coverage)
#[test]
fn upstream_schedulerpb_custom_map_to_metadata_slice() {
    let mut map = HashMap::new();
    map.insert("one".to_string(), vec!["1".to_string()]);
    map.insert("two".to_string(), vec!["2".to_string(), "3".to_string()]);
    let mut items = map_to_metadata_slice(&map);
    items.sort_by(|a, b| a.key.cmp(&b.key));
    assert_eq!(
        items,
        vec![
            MetadataItem {
                key: "one".to_string(),
                value: vec!["1".to_string()]
            },
            MetadataItem {
                key: "two".to_string(),
                value: vec!["2".to_string(), "3".to_string()]
            }
        ]
    );

    // Round trip.
    let round_trip = metadata_slice_to_map(&items);
    assert_eq!(round_trip, map);
}

// Upstream: pkg/scheduler/schedulerpb/custom.go::MetadataMapTracingCarrier (custom helper coverage)
#[test]
fn upstream_schedulerpb_custom_metadata_map_tracing_carrier() {
    let mut carrier = MetadataMapTracingCarrier::default();
    assert_eq!(carrier.get("missing"), "");

    carrier.set("traceparent", "00-abc-def-01");
    assert_eq!(carrier.get("traceparent"), "00-abc-def-01");
    assert_eq!(carrier.keys(), vec!["traceparent".to_string()]);

    carrier.set("traceparent", "updated");
    assert_eq!(carrier.get("traceparent"), "updated");
    assert_eq!(carrier.keys().len(), 1);

    let mut with_values = MetadataMapTracingCarrier::default();
    with_values.0.insert(
        "multi".to_string(),
        vec!["first".to_string(), "second".to_string()],
    );
    assert_eq!(with_values.get("multi"), "first");
}

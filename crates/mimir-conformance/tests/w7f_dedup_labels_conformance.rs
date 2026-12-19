//! W7F Go differential conformance for SeriesLabelsDeduplicator and SharedPromLabels.

use mimir_conformance::oracle::{invoke_oracle, W7fLabelsRequest, W7fLabelsResponse};
use mimir_proto::client::streaming::{
    MemoryConsumptionTracker, SeriesDeduplicatorMetrics, SeriesLabelsDeduplicator,
};
use mimir_proto::compat::LabelAdapter;

#[test]
fn w7f_dedup_labels_match_go() {
    let long_a = "a".repeat(254);
    let long_b = "b".repeat(255);
    let long_c = "c".repeat(256);
    let long_x = "x".repeat(4096);
    let mut sets: Vec<Vec<(&str, &str)>> = vec![
        vec![],
        vec![("__name__", "up")],
        vec![("job", "api"), ("__name__", "up")],
        vec![("__name__", "up"), ("job", "api")],
        vec![("a", ""), ("b", "value")],
        vec![("b", "value"), ("a", "")],
        vec![("héllo", "wörld"), ("🦀", "crab")],
        vec![("dup", "1"), ("dup", "2"), ("dup", "3")],
        vec![("k254", long_a.as_str())],
        vec![("k255", long_b.as_str())],
        vec![("k256", long_c.as_str())],
        vec![("long", long_x.as_str())],
    ];
    while sets.len() < 150 {
        let i = sets.len();
        sets.push(vec![
            (
                "__name__",
                Box::leak(format!("metric_{i}").into_boxed_str()),
            ),
            (
                "instance",
                Box::leak(format!("host-{i}:8080").into_boxed_str()),
            ),
            ("job", if i.is_multiple_of(2) { "api" } else { "worker" }),
            (
                "zone",
                if i.is_multiple_of(3) {
                    "us-east-1"
                } else {
                    "eu-west-1"
                },
            ),
        ]);
    }

    let req = W7fLabelsRequest {
        sets: sets
            .iter()
            .map(|set| {
                set.iter()
                    .map(|(name, value)| mimir_proto::compat::LabelAdapter::new(*name, *value))
                    .map(|l| mimir_conformance::oracle::LabelJson {
                        name: l.name,
                        value: l.value,
                    })
                    .collect()
            })
            .collect(),
    };
    let go: W7fLabelsResponse = invoke_oracle("w7f-labels-new", &req).expect("w7f-labels-new");
    assert_eq!(go.hash.len(), sets.len());

    let tracker = MemoryConsumptionTracker::unlimited();
    let mut shared: Vec<mimir_proto::compat::SharedPromLabels> = Vec::with_capacity(sets.len());
    for (i, set) in sets.iter().enumerate() {
        let dedup = SeriesLabelsDeduplicator::new(SeriesDeduplicatorMetrics::new(None));
        let before = tracker.current_estimated_memory_consumption_bytes();
        let (labels, fingerprint) = dedup
            .deduplicate_str_pairs_shared(set, &tracker)
            .expect("deduplicate");
        let charged = tracker.current_estimated_memory_consumption_bytes() - before;
        assert_eq!(fingerprint, go.hash[i], "fingerprint {i}");
        assert_eq!(labels.hash(), go.hash[i], "shared hash {i}");
        assert_eq!(labels.byte_size(), go.byte_size[i], "byte size {i}");
        assert_eq!(charged as usize, go.byte_size[i], "charged {i}");
        assert_eq!(
            labels.try_stringlabels_bytes().expect("valid").as_ref(),
            go.bytes[i].as_slice(),
            "bytes {i}"
        );
        shared.push(labels);
    }

    for (i, a) in shared.iter().enumerate() {
        for (j, b) in shared.iter().enumerate() {
            assert_eq!(
                a.compare(b).signum(),
                go.compare[i][j].signum(),
                "compare {i} {j}"
            );
        }
    }
}

#[test]
fn w7f_dedup_adapters_match_go() {
    let sets = [
        vec![("__name__", "up"), ("job", "api")],
        vec![("job", "api"), ("__name__", "up")],
        vec![("empty", ""), ("x", "y")],
    ];
    let adapters: Vec<Vec<LabelAdapter>> = sets
        .iter()
        .map(|set| set.iter().map(|(n, v)| LabelAdapter::new(*n, *v)).collect())
        .collect();
    let req = W7fLabelsRequest {
        sets: adapters
            .iter()
            .map(|set| {
                set.iter()
                    .map(|l| mimir_conformance::oracle::LabelJson {
                        name: l.name.clone(),
                        value: l.value.clone(),
                    })
                    .collect()
            })
            .collect(),
    };
    let go: W7fLabelsResponse = invoke_oracle("w7f-labels-new", &req).expect("w7f-labels-new");
    let tracker = MemoryConsumptionTracker::unlimited();
    let mut counts: std::collections::HashMap<u64, usize> = std::collections::HashMap::new();
    for (i, set) in adapters.iter().enumerate() {
        let dedup = SeriesLabelsDeduplicator::new(SeriesDeduplicatorMetrics::new(None));
        let (labels, fingerprint) = dedup
            .deduplicate_adapters_shared(set, &tracker)
            .expect("deduplicate");
        assert_eq!(fingerprint, go.hash[i]);
        assert_eq!(labels.hash(), go.hash[i]);
        *counts.entry(fingerprint).or_default() += 1;
    }
    assert!(counts.values().any(|&count| count > 1));

    let tracker = MemoryConsumptionTracker::unlimited();
    let dedup = SeriesLabelsDeduplicator::new(SeriesDeduplicatorMetrics::new(None));
    let (labels, _) = dedup
        .deduplicate_adapters_shared(&adapters[0], &tracker)
        .expect("adapter dedup");
    assert_eq!(labels.hash(), go.hash[0]);
}

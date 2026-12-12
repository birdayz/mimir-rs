//! Ported from github.com/grafana/mimir/pkg/blockbuilder/scheduler/observation_ordering_test.go

use std::collections::HashMap;

use mimir_blockbuilder::scheduler::{
    order_observations_for_import, Observation, ERR_OBSERVATION_OFFSET_CYCLE,
};
use mimir_blockbuilder::schedulerpb::{JobKey, JobSpec, OffsetRange};

fn obs(id: &str, ranges: &[(i32, i64, i64)]) -> Observation {
    Observation {
        key: JobKey {
            id: id.into(),
            epoch: 0,
        },
        spec: JobSpec {
            topic: "t".into(),
            partition: 0,
            offset_ranges: ranges
                .iter()
                .map(|(c, s, e)| {
                    (
                        *c,
                        OffsetRange {
                            start_offset: *s,
                            end_offset: *e,
                        },
                    )
                })
                .collect(),
            ..Default::default()
        },
        worker_id: "w0".into(),
        complete: false,
    }
}

fn legacy(id: &str, start: i64, end: i64) -> Observation {
    Observation {
        key: JobKey {
            id: id.into(),
            epoch: 0,
        },
        spec: JobSpec {
            topic: "t".into(),
            partition: 0,
            start_offset: start,
            end_offset: end,
            offset_ranges: HashMap::new(),
        },
        worker_id: "w0".into(),
        complete: false,
    }
}

fn ids(observations: &[Observation], indices: &[usize]) -> Vec<String> {
    indices
        .iter()
        .map(|&i| observations[i].key.id.clone())
        .collect()
}

fn check(observations: Vec<Observation>, num_clusters: usize, want: &[&str]) {
    let ordered = order_observations_for_import(&observations, num_clusters).unwrap();
    let got = ids(&observations, &ordered);
    let want: Vec<String> = want.iter().map(|s| s.to_string()).collect();
    assert_eq!(got, want);
}

// Upstream: pkg/blockbuilder/scheduler/observation_ordering_test.go::TestOrderObservationsForImport
#[test]
fn test_order_observations_for_import() {
    check(
        vec![
            obs("c", &[(0, 20, 30)]),
            obs("a", &[(0, 0, 10)]),
            obs("b", &[(0, 10, 20)]),
        ],
        1,
        &["a", "b", "c"],
    );
    check(
        vec![
            obs("J2", &[(1, 50, 120)]),
            obs("J1", &[(0, 1000, 1100), (1, 0, 50)]),
        ],
        2,
        &["J1", "J2"],
    );
    check(
        vec![obs("b", &[(1, 0, 5)]), obs("a", &[(0, 0, 10)])],
        2,
        &["a", "b"],
    );
    check(
        vec![
            obs("X", &[(0, 10, 20), (1, 20, 30)]),
            obs("Y", &[(0, 10, 20), (1, 10, 20)]),
        ],
        2,
        &["Y", "X"],
    );
    check(
        vec![
            obs("X", &[(0, 10, 20), (1, 20, 30)]),
            obs("Y", &[(0, 10, 20)]),
            obs("Z", &[(1, 10, 20)]),
        ],
        2,
        &["Y", "Z", "X"],
    );

    let cycle = vec![
        obs("J1", &[(0, 0, 10), (1, 20, 30)]),
        obs("J2", &[(0, 20, 30), (1, 0, 10)]),
    ];
    assert_eq!(
        order_observations_for_import(&cycle, 2).unwrap_err(),
        ERR_OBSERVATION_OFFSET_CYCLE
    );

    check(
        vec![
            obs("J4", &[(0, 20, 30)]),
            obs("J1", &[(0, 0, 10), (1, 0, 10)]),
            obs("J5", &[(0, 30, 40), (1, 30, 40)]),
            obs("J2", &[(1, 10, 20)]),
            obs("J3", &[(0, 10, 20), (1, 20, 30)]),
        ],
        2,
        &["J1", "J2", "J3", "J4", "J5"],
    );
    check(
        vec![
            obs("C", &[(2, 10, 20)]),
            obs("AB", &[(0, 10, 20), (1, 0, 10)]),
            obs("A", &[(0, 0, 10)]),
            obs("BC", &[(1, 10, 20), (2, 0, 10)]),
        ],
        3,
        &["A", "AB", "BC", "C"],
    );
    check(
        vec![
            obs("BC", &[(1, 10, 20), (2, 0, 10)]),
            obs("E", &[(4, 10, 20)]),
            obs("A", &[(0, 0, 10)]),
            obs("D", &[(3, 0, 10), (4, 0, 10)]),
            obs("C", &[(2, 10, 20)]),
            obs("AB", &[(0, 10, 20), (1, 0, 10)]),
        ],
        5,
        &["A", "AB", "BC", "D", "E", "C"],
    );

    let dup = vec![
        obs("dupA", &[(0, 0, 10), (1, 0, 10)]),
        obs("dupB", &[(0, 0, 10), (1, 0, 10)]),
    ];
    assert_eq!(order_observations_for_import(&dup, 2).unwrap().len(), 2);

    check(
        vec![legacy("c", 20, 30), legacy("a", 0, 10), legacy("b", 10, 20)],
        1,
        &["a", "b", "c"],
    );
    check(
        vec![
            obs("c", &[(0, 20, 30)]),
            obs("a", &[(0, 0, 10)]),
            obs("b", &[(0, 10, 20)]),
        ],
        2,
        &["a", "b", "c"],
    );

    let empty: Vec<Observation> = Vec::new();
    assert!(order_observations_for_import(&empty, 2).unwrap().is_empty());
}

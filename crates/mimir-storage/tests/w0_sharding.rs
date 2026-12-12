//! Upstream tests for pkg/storage/sharding.

use mimir_storage::sharding::{
    format_shard_id_label_value, parse_shard_id_label_value, remove_shard_from_matchers,
    shard_from_matchers, ShardSelector, SHARD_LABEL,
};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

fn matcher(match_type: MatchType, name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(match_type, name, value).unwrap()
}

// Upstream: pkg/storage/sharding/label_test.go::TestParseShard
#[test]
fn test_parse_shard() {
    struct Case {
        name: &'static str,
        input: &'static str,
        index: u64,
        count: u64,
        err: bool,
    }

    let cases = [
        Case {
            name: "should return error on invalid format",
            input: "lsdjf",
            index: 0,
            count: 0,
            err: true,
        },
        Case {
            name: "should return error on invalid index (not an integer)",
            input: "a_of_3",
            index: 0,
            count: 0,
            err: true,
        },
        Case {
            name: "should return error on invalid index (not positive)",
            input: "-1_of_3",
            index: 0,
            count: 0,
            err: true,
        },
        Case {
            name: "should return error on invalid count (not positive)",
            input: "-1_of_-3",
            index: 0,
            count: 0,
            err: true,
        },
        Case {
            name: "should return error on invalid index (too large)",
            input: "4_of_3",
            index: 0,
            count: 0,
            err: true,
        },
        Case {
            name: "should return error on invalid index (too small)",
            input: "0_of_3",
            index: 0,
            count: 0,
            err: true,
        },
        Case {
            name: "should return error on invalid separator",
            input: "1_out_3",
            index: 0,
            count: 0,
            err: true,
        },
        Case {
            name: "should succeed on valid first shard ID",
            input: "1_of_2",
            index: 0,
            count: 2,
            err: false,
        },
        Case {
            name: "should succeed on valid last shard selector",
            input: "2_of_2",
            index: 1,
            count: 2,
            err: false,
        },
    ];

    for case in cases {
        let result = parse_shard_id_label_value(case.input);
        if case.err {
            assert!(result.is_err(), "{}", case.name);
        } else {
            assert_eq!(result.unwrap(), (case.index, case.count), "{}", case.name);
        }
    }
}

// Upstream: pkg/storage/sharding/label_test.go::TestRemoveShardFromMatchers
#[test]
fn test_remove_shard_from_matchers() {
    struct Case {
        name: &'static str,
        input: Vec<LabelMatcher>,
        expected_shard: Option<ShardSelector>,
        expected_matchers: Vec<LabelMatcher>,
        expected_error: bool,
    }

    let metric_name = matcher(MatchType::Equal, "__name__", "test");
    let foo = matcher(MatchType::RegexMatch, "foo", "bar.*");
    let cases = vec![
        Case {
            name: "should return no shard on empty label matchers",
            input: Vec::new(),
            expected_shard: None,
            expected_matchers: Vec::new(),
            expected_error: false,
        },
        Case {
            name: "should return no shard on no shard label matcher",
            input: vec![metric_name.clone(), foo.clone()],
            expected_shard: None,
            expected_matchers: vec![metric_name.clone(), foo.clone()],
            expected_error: false,
        },
        Case {
            name: "should return matching shard and filter out its matcher",
            input: vec![
                metric_name.clone(),
                matcher(
                    MatchType::Equal,
                    SHARD_LABEL,
                    &ShardSelector::new(1, 8).label_value(),
                ),
                foo.clone(),
            ],
            expected_shard: Some(ShardSelector::new(1, 8)),
            expected_matchers: vec![metric_name, foo],
            expected_error: false,
        },
    ];

    for case in cases {
        let (shard, actual_matchers) = remove_shard_from_matchers(&case.input).unwrap();
        assert_eq!(shard, case.expected_shard, "{}", case.name);
        let actual: Vec<String> = actual_matchers.iter().map(ToString::to_string).collect();
        let expected: Vec<String> = case
            .expected_matchers
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(actual, expected, "{}", case.name);
        assert!(!case.expected_error, "{}", case.name);
    }
}

// Upstream: pkg/storage/sharding/label_test.go::TestShardFromMatchers
#[test]
fn test_shard_from_matchers() {
    struct Case {
        input: Vec<LabelMatcher>,
        shard: Option<ShardSelector>,
        idx: usize,
        err: bool,
    }

    let cases = vec![
        Case {
            input: vec![
                matcher(MatchType::Equal, "", ""),
                matcher(
                    MatchType::Equal,
                    SHARD_LABEL,
                    &ShardSelector::new(10, 16).label_value(),
                ),
                matcher(MatchType::Equal, "", ""),
            ],
            shard: Some(ShardSelector::new(10, 16)),
            idx: 1,
            err: false,
        },
        Case {
            input: vec![matcher(MatchType::Equal, SHARD_LABEL, "invalid-fmt")],
            shard: None,
            idx: 0,
            err: true,
        },
        Case {
            input: Vec::new(),
            shard: None,
            idx: 0,
            err: false,
        },
    ];

    for (i, case) in cases.into_iter().enumerate() {
        let result = shard_from_matchers(&case.input);
        if case.err {
            assert!(result.is_err(), "case {i}");
        } else {
            let result = result.unwrap();
            assert_eq!(
                result.as_ref().map(|(shard, _)| *shard),
                case.shard,
                "case {i}"
            );
            if let Some((_, actual_idx)) = result {
                assert_eq!(actual_idx, case.idx, "case {i}");
            } else {
                assert_eq!(case.idx, 0, "case {i}");
            }
        }
    }
}

// Upstream: pkg/storage/sharding/label_test.go::TestFormatAndParseShardId
#[test]
fn test_format_and_parse_shard_id() {
    // Go rand.New(rand.NewSource(0)) is not available in Rust, so exercise the
    // full boundary/range invariants plus 1000 deterministic pseudo-random cases.
    let mut state = 0u64;
    for i in 0..1000u64 {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let count = 1 + (state % 10000);
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let id = state % count;
        assert!(id < count);
        let encoded = format_shard_id_label_value(id, count);
        assert_eq!(
            parse_shard_id_label_value(&encoded).unwrap(),
            (id, count),
            "i={i}"
        );
    }

    assert_eq!(format_shard_id_label_value(0, 1), "1_of_1");
    assert_eq!(format_shard_id_label_value(9, 10), "10_of_10");
}

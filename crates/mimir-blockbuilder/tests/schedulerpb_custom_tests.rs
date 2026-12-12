//! Ported from github.com/grafana/mimir/pkg/blockbuilder/schedulerpb/custom_test.go

use std::collections::HashMap;

use mimir_blockbuilder::schedulerpb::{JobSpec, OffsetRange};

// Upstream: pkg/blockbuilder/schedulerpb/custom_test.go::TestJobSpec_Ranges
#[test]
fn test_job_spec_ranges() {
    let explicit = JobSpec {
        offset_ranges: HashMap::from([
            (
                0,
                OffsetRange {
                    start_offset: 5,
                    end_offset: 9,
                },
            ),
            (
                1,
                OffsetRange {
                    start_offset: 10,
                    end_offset: 15,
                },
            ),
        ]),
        ..Default::default()
    };
    let ranges = explicit.ranges();
    assert_eq!(ranges.len(), 2);
    assert_eq!(
        ranges[&0],
        OffsetRange {
            start_offset: 5,
            end_offset: 9
        }
    );
    assert_eq!(
        ranges[&1],
        OffsetRange {
            start_offset: 10,
            end_offset: 15
        }
    );

    let legacy = JobSpec {
        start_offset: 42,
        end_offset: 100,
        ..Default::default()
    };
    let ranges = legacy.ranges();
    assert_eq!(ranges.len(), 1);
    assert_eq!(
        ranges[&0],
        OffsetRange {
            start_offset: 42,
            end_offset: 100
        }
    );
}

// Upstream: pkg/blockbuilder/schedulerpb/custom_test.go::TestJobSpec_RangesString
#[test]
fn test_job_spec_ranges_string() {
    let legacy = JobSpec {
        start_offset: 42,
        end_offset: 100,
        ..Default::default()
    };
    assert_eq!(legacy.ranges_string(), "[42,100)");

    let compartment = JobSpec {
        offset_ranges: HashMap::from([
            (
                1,
                OffsetRange {
                    start_offset: 500,
                    end_offset: 700,
                },
            ),
            (
                0,
                OffsetRange {
                    start_offset: 100,
                    end_offset: 200,
                },
            ),
        ]),
        ..Default::default()
    };
    assert_eq!(compartment.ranges_string(), "0:[100,200) 1:[500,700)");
}

// Upstream: pkg/blockbuilder/schedulerpb/custom_test.go::TestJobSpec_Validate
#[test]
fn test_job_spec_validate() {
    const NUM: usize = 4;
    let ok = JobSpec {
        start_offset: 1,
        end_offset: 5,
        ..Default::default()
    };
    assert!(ok.validate(false, NUM).is_ok());

    let bad = JobSpec {
        start_offset: 1,
        end_offset: 5,
        offset_ranges: HashMap::from([(
            0,
            OffsetRange {
                start_offset: 1,
                end_offset: 5,
            },
        )]),
        ..Default::default()
    };
    assert!(bad
        .validate(false, NUM)
        .unwrap_err()
        .contains("offset_ranges should not be set"));

    let ok = JobSpec {
        offset_ranges: HashMap::from([
            (
                0,
                OffsetRange {
                    start_offset: 1,
                    end_offset: 5,
                },
            ),
            (
                3,
                OffsetRange {
                    start_offset: 2,
                    end_offset: 8,
                },
            ),
        ]),
        ..Default::default()
    };
    assert!(ok.validate(true, NUM).is_ok());

    let bad = JobSpec {
        start_offset: 1,
        end_offset: 5,
        offset_ranges: HashMap::from([(
            0,
            OffsetRange {
                start_offset: 1,
                end_offset: 5,
            },
        )]),
        ..Default::default()
    };
    assert!(bad
        .validate(true, NUM)
        .unwrap_err()
        .contains("start/end_offsets should not be set"));

    let bad = JobSpec {
        offset_ranges: HashMap::from([(
            4,
            OffsetRange {
                start_offset: 1,
                end_offset: 5,
            },
        )]),
        ..Default::default()
    };
    assert!(bad
        .validate(true, NUM)
        .unwrap_err()
        .contains("invalid compartment id"));

    let bad = JobSpec {
        offset_ranges: HashMap::from([(
            -1,
            OffsetRange {
                start_offset: 1,
                end_offset: 5,
            },
        )]),
        ..Default::default()
    };
    assert!(bad
        .validate(true, NUM)
        .unwrap_err()
        .contains("invalid compartment id"));

    let bad = JobSpec {
        offset_ranges: HashMap::new(),
        ..Default::default()
    };
    assert!(bad
        .validate(true, NUM)
        .unwrap_err()
        .contains("offset_ranges should not be empty when compartments is enabled"));
}

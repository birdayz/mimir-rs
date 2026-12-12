//! Upstream-ported sparse index-header tests.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/index/sparse_postings_test.go.

use mimir_storage::indexheader::index::sparse_pb::{
    PostingOffset, PostingOffsetTable, PostingValueOffsets,
};
use mimir_storage::indexheader::index::{
    sparse_postings_offsets_table_from_proto, SparseTableOffsetsForLabel,
};

fn create_postings_offsets_proto(n: usize) -> Vec<PostingOffset> {
    (0..n)
        .map(|i| PostingOffset {
            value: i.to_string(),
            table_off: i as i64,
        })
        .collect()
}

// Upstream: pkg/storage/indexheader/index/sparse_postings_test.go::TestSparsePostingsOffsetsTableFromProto
#[test]
fn test_sparse_postings_offsets_table_from_proto() {
    struct TestCase {
        name: &'static str,
        existing_offsets_len: usize,
        posting_offsets_in_mem_sampling_rate: usize,
        proto_sampling_rate: i64,
        expected_len: usize,
        expect_err: bool,
    }

    let test_cases = [
        TestCase {
            name: "downsample_noop_proto_has_equal_sampling_rate",
            existing_offsets_len: 100,
            posting_offsets_in_mem_sampling_rate: 32,
            proto_sampling_rate: 32,
            expected_len: 100,
            expect_err: false,
        },
        TestCase {
            name: "downsample_noop_preserve",
            existing_offsets_len: 1,
            posting_offsets_in_mem_sampling_rate: 32,
            proto_sampling_rate: 16,
            expected_len: 1,
            expect_err: false,
        },
        TestCase {
            name: "downsample_noop_retain_first_and_last_posting",
            existing_offsets_len: 2,
            posting_offsets_in_mem_sampling_rate: 32,
            proto_sampling_rate: 16,
            expected_len: 2,
            expect_err: false,
        },
        TestCase {
            name: "downsample_noop_retain_first_and_last_posting_larger_sampling_rates_ratio",
            existing_offsets_len: 2,
            posting_offsets_in_mem_sampling_rate: 32,
            proto_sampling_rate: 8,
            expected_len: 2,
            expect_err: false,
        },
        TestCase {
            name: "downsample_short_offsets",
            existing_offsets_len: 2,
            posting_offsets_in_mem_sampling_rate: 32,
            proto_sampling_rate: 16,
            expected_len: 2,
            expect_err: false,
        },
        TestCase {
            name: "downsample_noop_short_offsets",
            existing_offsets_len: 1,
            posting_offsets_in_mem_sampling_rate: 32,
            proto_sampling_rate: 16,
            expected_len: 1,
            expect_err: false,
        },
        TestCase {
            name: "downsample_proto_has_divisible_sampling_rate",
            existing_offsets_len: 100,
            posting_offsets_in_mem_sampling_rate: 32,
            proto_sampling_rate: 16,
            expected_len: 50,
            expect_err: false,
        },
        TestCase {
            name: "cannot_downsample_proto_has_no_sampling_rate",
            existing_offsets_len: 100,
            posting_offsets_in_mem_sampling_rate: 32,
            proto_sampling_rate: 0,
            expected_len: 0,
            expect_err: true,
        },
        TestCase {
            name: "cannot_upsample_proto_has_less_frequent_sampling_rate",
            existing_offsets_len: 100,
            posting_offsets_in_mem_sampling_rate: 32,
            proto_sampling_rate: 64,
            expected_len: 0,
            expect_err: true,
        },
        TestCase {
            name: "cannot_downsample_proto_has_non_divisible_sampling_rate",
            existing_offsets_len: 100,
            posting_offsets_in_mem_sampling_rate: 32,
            proto_sampling_rate: 10,
            expected_len: 0,
            expect_err: true,
        },
        TestCase {
            name: "downsample_sampling_rates_ratio_does_not_divide_offsets",
            existing_offsets_len: 33,
            posting_offsets_in_mem_sampling_rate: 32,
            proto_sampling_rate: 16,
            expected_len: 17,
            expect_err: false,
        },
        TestCase {
            name: "downsample_sampling_rates_ratio_exceeds_offset_len",
            existing_offsets_len: 10,
            posting_offsets_in_mem_sampling_rate: 1024,
            proto_sampling_rate: 8,
            expected_len: 2,
            expect_err: false,
        },
        TestCase {
            name: "downsample_sampling_rates_ratio_equals_offset_len",
            existing_offsets_len: 100,
            posting_offsets_in_mem_sampling_rate: 100,
            proto_sampling_rate: 1,
            expected_len: 2,
            expect_err: false,
        },
    ];

    for test_case in test_cases {
        let mut postings = std::collections::BTreeMap::new();
        postings.insert(
            "__name__".to_string(),
            PostingValueOffsets {
                offsets: create_postings_offsets_proto(test_case.existing_offsets_len),
                last_val_offset: 12345,
            },
        );
        let proto_tbl = PostingOffsetTable {
            postings,
            posting_offset_in_memory_sampling: test_case.proto_sampling_rate,
        };

        let sparse_table = sparse_postings_offsets_table_from_proto(
            &proto_tbl,
            test_case.posting_offsets_in_mem_sampling_rate,
        );

        if test_case.expect_err {
            assert!(sparse_table.is_err(), "{}", test_case.name);
            continue;
        }

        let sparse_table = sparse_table.unwrap_or_else(|err| panic!("{}: {err}", test_case.name));
        let offsets = &sparse_table["__name__"];
        assert_eq!(
            test_case.expected_len,
            offsets.num_offsets(),
            "{}",
            test_case.name
        );
        assert_eq!(12345, offsets.last_val_offset(), "{}", test_case.name);
        assert_eq!(
            (test_case.existing_offsets_len - 1).to_string(),
            offsets.value(offsets.num_offsets() - 1),
            "{}",
            test_case.name
        );
    }
}

// Upstream: pkg/storage/indexheader/index/sparse_postings_test.go::TestSparsePostingsOffsetsForLabelValuePrefix
#[test]
fn test_sparse_postings_offsets_for_label_value_prefix() {
    struct TestCase {
        name: &'static str,
        existing_offsets: &'static [(&'static str, usize)],
        prefix: &'static str,
        expected_found: bool,
        expected_start: usize,
        expected_end: usize,
    }

    let test_cases = [
        TestCase {
            name: "prefix not found",
            existing_offsets: &[("010", 0), ("019", 1), ("030", 2), ("031", 3)],
            prefix: "a",
            expected_found: false,
            expected_start: 0,
            expected_end: 0,
        },
        TestCase {
            name: "prefix matches only one sampled offset",
            existing_offsets: &[("010", 0), ("019", 1), ("030", 2), ("031", 3)],
            prefix: "02",
            expected_found: true,
            expected_start: 1,
            expected_end: 2,
        },
        TestCase {
            name: "prefix matches all SparseTableOffsets",
            existing_offsets: &[("010", 0), ("019", 1), ("030", 2), ("031", 3)],
            prefix: "0",
            expected_found: true,
            expected_start: 0,
            expected_end: 4,
        },
        TestCase {
            name: "prefix matches only last offset",
            existing_offsets: &[("010", 0), ("019", 1), ("030", 2), ("031", 3)],
            prefix: "031",
            expected_found: true,
            expected_start: 3,
            expected_end: 4,
        },
        TestCase {
            name: "prefix matches multiple SparseTableOffsets",
            existing_offsets: &[("010", 0), ("019", 1), ("020", 2), ("030", 3), ("031", 4)],
            prefix: "02",
            expected_found: true,
            expected_start: 1,
            expected_end: 3,
        },
        TestCase {
            name: "prefix matches only first offset",
            existing_offsets: &[("010", 0), ("019", 1), ("020", 2), ("030", 3), ("031", 4)],
            prefix: "015",
            expected_found: true,
            expected_start: 0,
            expected_end: 1,
        },
    ];

    for test_case in test_cases {
        let mut offsets = SparseTableOffsetsForLabel::default();
        for &(value, offset) in test_case.existing_offsets {
            offsets
                .append_offset(value.to_string(), offset as i64)
                .unwrap();
        }

        let (start, end, found) = offsets.label_value_prefix_offsets(test_case.prefix);
        assert_eq!(test_case.expected_found, found, "{}", test_case.name);
        assert_eq!(test_case.expected_start, start, "{}", test_case.name);
        assert_eq!(test_case.expected_end, end, "{}", test_case.name);
    }
}

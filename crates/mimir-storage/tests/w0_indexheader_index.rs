//! 1:1 upstream test ports for pkg/storage/indexheader/index.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use mimir_storage::bucket::BucketClient;
use mimir_storage::indexheader::encoding::{
    BucketDecbufFactory, DecbufFactory, FilePoolDecbufFactory, FilePoolMetrics,
};
use mimir_storage::indexheader::index::sparse_pb::{
    PostingOffset, PostingOffsetTable, PostingValueOffsets,
};
use mimir_storage::indexheader::index::{
    new_postings_offsets_table_reader, new_symbols_table_reader,
    sparse_postings_offsets_table_from_proto, sparse_values_from_postings_offsets_table,
    sparse_values_from_symbols_table, PostingListOffset, Range, SparseSymbols,
    SparseTableOffsetsForLabel, SymbolsReader, TableOffsetForLabelValue, INDEX_FORMAT_V2,
};
use tempfile::TempDir;

type FactoryList = (TempDir, Vec<(&'static str, Arc<dyn DecbufFactory>)>);

const TEST_SYMBOLS: usize = 100;
const POSTINGS_LIST_END: u64 = 600;
const SPARSE_SAMPLE_FACTOR: usize = 2;

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime")
        .block_on(future)
}

fn put_uvarint(buf: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        buf.push((value as u8) | 0x80);
        value >>= 7;
    }
    buf.push(value as u8);
}

fn put_uvarint_str(buf: &mut Vec<u8>, value: &str) {
    put_uvarint(buf, value.len() as u64);
    buf.extend_from_slice(value.as_bytes());
}

fn symbols_table_bytes() -> (Vec<u8>, usize, Vec<String>) {
    let mut buf = Vec::new();
    // Add prefix to the buffer to simulate symbols as part of larger buffer.
    put_uvarint_str(&mut buf, "something");
    let symbols_start = buf.len();
    let mut content = Vec::new();
    content.extend_from_slice(&(TEST_SYMBOLS as u32).to_be_bytes());
    let mut symbols = Vec::with_capacity(TEST_SYMBOLS);
    for i in 0..TEST_SYMBOLS {
        // i represents index in unicode characters table.
        let sym = char::from_u32(i as u32)
            .expect("valid test rune")
            .to_string();
        put_uvarint_str(&mut content, &sym);
        symbols.push(sym);
    }
    assert_eq!(204, content.len(), "upstream fixture length");
    buf.extend_from_slice(&(content.len() as u32).to_be_bytes());
    buf.extend_from_slice(&content);
    let checksum = crc32c::crc32c(&buf[symbols_start + 4..]);
    buf.extend_from_slice(&checksum.to_be_bytes());
    (buf, symbols_start, symbols)
}

fn symbols_factories(bytes: Vec<u8>) -> FactoryList {
    let dir = tempfile::tempdir().expect("temp dir");
    let file_path = dir.path().join("index");
    std::fs::write(&file_path, &bytes).expect("write index");
    let disk = Arc::new(FilePoolDecbufFactory::new(
        &file_path,
        0,
        Arc::new(FilePoolMetrics::default()),
    ));

    let bucket = BucketClient::new_in_memory("test");
    block_on(bucket.upload("index", Bytes::copy_from_slice(&bytes))).expect("upload index");
    let bucket = Arc::new(BucketDecbufFactory::new(bucket, "index"));

    (dir, vec![("disk", disk), ("bucket", bucket)])
}

fn sparse_symbols(factory: &dyn DecbufFactory, symbols_start: usize) -> SparseSymbols {
    let sparse =
        sparse_values_from_symbols_table(factory, symbols_start, true).expect("sparse symbols");
    // We store only 4 sampled symbols offsets.
    assert_eq!(4, sparse.num_offsets());
    sparse
}

// Upstream: pkg/storage/indexheader/index/symbols_test.go::TestSymbolsV2
#[test]
fn test_symbols_v2() {
    let (bytes, symbols_start, symbols) = symbols_table_bytes();
    let (_dir, factories) = symbols_factories(bytes);

    for (factory_name, factory) in factories {
        let sparse = sparse_symbols(factory.as_ref(), symbols_start);
        let table =
            new_symbols_table_reader(INDEX_FORMAT_V2, Arc::clone(&factory), symbols_start, sparse)
                .expect("symbols table reader");

        // Lookup/DecbufFactory=<factory_name>
        for i in (0..TEST_SYMBOLS).rev() {
            assert_eq!(
                symbols[i],
                table.lookup(i as u32).expect("lookup"),
                "{factory_name}"
            );
        }
        let err = table
            .lookup(TEST_SYMBOLS as u32)
            .expect_err("missing symbol");
        assert!(err.is_symbol_not_found(), "{factory_name}: {err:?}");

        // ReverseLookup/DecbufFactory=<factory_name>
        for i in (0..TEST_SYMBOLS).rev() {
            assert_eq!(
                i as u32,
                table.reverse_lookup(&symbols[i]).expect("reverse lookup"),
                "{factory_name}"
            );
        }
        let err = table
            .reverse_lookup(&char::from_u32(TEST_SYMBOLS as u32).unwrap().to_string())
            .expect_err("missing symbol");
        assert!(err.is_symbol_not_found(), "{factory_name}: {err:?}");

        // ForEachSymbol/DecbufFactory=<factory_name>
        let mut requested = Vec::with_capacity(TEST_SYMBOLS);
        let mut expected = HashMap::new();
        for i in (0..TEST_SYMBOLS).rev() {
            requested.push(symbols[i].clone());
            expected.insert(i as u32, symbols[i].clone());
        }
        let mut actual = HashMap::new();
        table
            .for_each_symbol(&requested, |sym, offset| {
                actual.insert(offset, sym.to_string());
                Ok(())
            })
            .expect("for each symbol");
        assert_eq!(expected, actual, "{factory_name}");

        // ReadIterateAllSymbols/DecbufFactory=<factory_name>
        let mut reader = table.reader();
        for (i, expected) in symbols.iter().enumerate() {
            assert_eq!(
                *expected,
                reader.read(i as u32).expect("read"),
                "{factory_name}"
            );
        }
        reader.close().expect("close");

        // ReadTwoDistantSymbols/DecbufFactory=<factory_name>
        let mut reader = table.reader();
        assert_eq!("\u{7}", reader.read(7).expect("read 7"));
        assert_eq!("a", reader.read(97).expect("read 97"));
        reader.close().expect("close");

        // ReadTwoSymbolsReverseOrder/DecbufFactory=<factory_name>
        let mut reader = table.reader();
        reader.read(20).expect("read 20");
        let err = reader.read(10).expect_err("reverse read");
        assert!(err.is_reverse_symbols_reader(), "{factory_name}: {err:?}");
        reader.close().expect("close");
    }
}

#[derive(Clone)]
struct PostingEntry {
    name: String,
    value: String,
    offset: u64,
}

fn postings_entries() -> Vec<PostingEntry> {
    vec![
        // index.AllPostingsKey
        ("", "", 0),
        ("__name__", "bar", 100),
        ("__name__", "baz", 200),
        ("__name__", "foo", 300),
        ("__name__", "zip", 400),
        ("job", "foo", 500),
    ]
    .into_iter()
    .map(|(name, value, offset)| PostingEntry {
        name: name.to_string(),
        value: value.to_string(),
        offset,
    })
    .collect()
}

fn setup_postings_offsets_table_encbuf() -> (Vec<u8>, usize) {
    let entries = postings_entries();
    let mut postings_list = Vec::new();
    postings_list.extend_from_slice(&(entries.len() as u32).to_be_bytes());
    for entry in &entries {
        put_uvarint(&mut postings_list, 2);
        put_uvarint_str(&mut postings_list, &entry.name);
        put_uvarint_str(&mut postings_list, &entry.value);
        put_uvarint(&mut postings_list, entry.offset);
    }

    let mut e = Vec::new();
    // Simulate table being part of a larger file; we don't want to read these bytes.
    put_uvarint_str(&mut e, "filler");
    let table_start = e.len();
    e.extend_from_slice(&(postings_list.len() as u32).to_be_bytes());
    e.extend_from_slice(&postings_list);
    let checksum = crc32c::crc32c(&postings_list);
    e.extend_from_slice(&checksum.to_be_bytes());
    (e, table_start)
}

fn postings_factories(bytes: Vec<u8>) -> FactoryList {
    let dir = tempfile::tempdir().expect("temp dir");
    let file_path = dir.path().join("index");
    std::fs::write(&file_path, &bytes).expect("write index");
    let disk = Arc::new(FilePoolDecbufFactory::new(
        &file_path,
        0,
        Arc::new(FilePoolMetrics::default()),
    ));

    let bucket = BucketClient::new_in_memory("test");
    block_on(bucket.upload("index", Bytes::copy_from_slice(&bytes))).expect("upload index");
    let bucket = Arc::new(BucketDecbufFactory::new(bucket, "index"));

    (dir, vec![("disk", disk), ("bucket", bucket)])
}

fn sparse_postings(
    factory: &dyn DecbufFactory,
    table_start: usize,
) -> HashMap<String, SparseTableOffsetsForLabel> {
    sparse_values_from_postings_offsets_table(
        factory,
        table_start,
        POSTINGS_LIST_END,
        SPARSE_SAMPLE_FACTOR,
        true,
    )
    .expect("sparse postings offsets")
}

// Upstream: pkg/storage/indexheader/index/postings_test.go::TestPostingsOffsetsTableV2_PostingsOffset
#[test]
fn test_postings_offsets_table_v2_postings_offset() {
    let (enc_buf, table_start) = setup_postings_offsets_table_encbuf();
    let (_dir, factories) = postings_factories(enc_buf);

    let tests = [
        // Sparse offset entry exactly.
        ("job", "foo", true, Range::new(500 + 4, 600 - 4)),
        // Value between sparse offset entries.
        ("__name__", "baz", true, Range::new(200 + 4, 300 - 4)),
        // Nonexistent values.
        ("__name__", "aaa", false, Range::default()),
        ("__name__", "zzz", false, Range::default()),
        ("__name__", "bzz", false, Range::default()),
        // Nonexistent label.
        ("pod", "foo", false, Range::default()),
    ];

    for (factory_name, factory) in factories {
        let sparse = sparse_postings(factory.as_ref(), table_start);
        let table = new_postings_offsets_table_reader(
            INDEX_FORMAT_V2,
            factory,
            table_start,
            sparse,
            SPARSE_SAMPLE_FACTOR,
        )
        .expect("postings offsets table");

        for (label_name, label_value, found, expected) in tests {
            let (range, actual_found) = table
                .postings_offset(label_name, label_value)
                .expect("postings offset");
            assert_eq!(
                found, actual_found,
                "{factory_name}/{label_name}={label_value}"
            );
            if found {
                assert_eq!(expected, range, "{factory_name}/{label_name}={label_value}");
            }
        }
    }
}

// Upstream: pkg/storage/indexheader/index/postings_test.go::TestPostingsOffsetsTableV2_LabelValuesOffsets
#[test]
fn test_postings_offsets_table_v2_label_values_offsets() {
    let (enc_buf, table_start) = setup_postings_offsets_table_encbuf();
    let (_dir, factories) = postings_factories(enc_buf);

    let all_name_values = vec![
        PostingListOffset {
            label_value: "bar".to_string(),
            off: Range::new(100 + 4, 200 - 4),
        },
        PostingListOffset {
            label_value: "baz".to_string(),
            off: Range::new(204, 296),
        },
        PostingListOffset {
            label_value: "foo".to_string(),
            off: Range::new(304, 396),
        },
        PostingListOffset {
            label_value: "zip".to_string(),
            off: Range::new(404, 496),
        },
    ];

    struct TestCase {
        name: &'static str,
        label_name: &'static str,
        prefix: &'static str,
        filter: Option<fn(&str) -> bool>,
        expected: Vec<PostingListOffset>,
    }

    let tests = vec![
        TestCase {
            name: "fetch all values without prefix or filter",
            label_name: "__name__",
            prefix: "",
            filter: None,
            expected: all_name_values.clone(),
        },
        TestCase {
            name: "fetch all values with prefix",
            label_name: "__name__",
            prefix: "b",
            filter: None,
            expected: all_name_values[..2].to_vec(),
        },
        TestCase {
            name: "prefix matches last value for name",
            label_name: "__name__",
            prefix: "z",
            filter: None,
            expected: all_name_values[3..].to_vec(),
        },
        TestCase {
            name: "prefix matches no value for name",
            label_name: "__name__",
            prefix: "q",
            filter: None,
            expected: Vec::new(),
        },
        TestCase {
            name: "filter matches single value",
            label_name: "__name__",
            prefix: "",
            filter: Some(|value| regex::Regex::new("..o").unwrap().is_match(value)),
            expected: all_name_values[2..3].to_vec(),
        },
        TestCase {
            name: "filter matches no value",
            label_name: "__name__",
            prefix: "",
            filter: Some(|value| regex::Regex::new(".*q.*").unwrap().is_match(value)),
            expected: Vec::new(),
        },
        TestCase {
            name: "nonexistent label",
            label_name: "pod",
            prefix: "",
            filter: None,
            expected: Vec::new(),
        },
    ];

    for (factory_name, factory) in factories {
        let sparse = sparse_postings(factory.as_ref(), table_start);
        let table = new_postings_offsets_table_reader(
            INDEX_FORMAT_V2,
            factory,
            table_start,
            sparse,
            SPARSE_SAMPLE_FACTOR,
        )
        .expect("postings offsets table");

        for test in &tests {
            let result = table
                .label_values_offsets(
                    test.label_name,
                    test.prefix,
                    test.filter.as_ref().map(|f| f as &dyn Fn(&str) -> bool),
                )
                .expect("label values offsets");
            assert_eq!(test.expected, result, "{factory_name}/{}", test.name);
        }
    }
}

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
        let proto = PostingOffsetTable {
            postings,
            posting_offset_in_memory_sampling: test_case.proto_sampling_rate,
        };

        let sparse = sparse_postings_offsets_table_from_proto(
            &proto,
            test_case.posting_offsets_in_mem_sampling_rate,
        );

        if test_case.expect_err {
            assert!(sparse.is_err(), "{}", test_case.name);
            continue;
        }

        let sparse = sparse.expect("sparse table");
        let offsets = &sparse["__name__"];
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
        existing_offsets: &'static [&'static str],
        prefix: &'static str,
        expected_found: bool,
        expected_start: usize,
        expected_end: usize,
    }

    let test_cases = [
        TestCase {
            name: "prefix not found",
            existing_offsets: &["010", "019", "030", "031"],
            prefix: "a",
            expected_found: false,
            expected_start: 0,
            expected_end: 0,
        },
        TestCase {
            name: "prefix matches only one sampled offset",
            existing_offsets: &["010", "019", "030", "031"],
            prefix: "02",
            expected_found: true,
            expected_start: 1,
            expected_end: 2,
        },
        TestCase {
            name: "prefix matches all SparseTableOffsets",
            existing_offsets: &["010", "019", "030", "031"],
            prefix: "0",
            expected_found: true,
            expected_start: 0,
            expected_end: 4,
        },
        TestCase {
            name: "prefix matches only last offset",
            existing_offsets: &["010", "019", "030", "031"],
            prefix: "031",
            expected_found: true,
            expected_start: 3,
            expected_end: 4,
        },
        TestCase {
            name: "prefix matches multiple SparseTableOffsets",
            existing_offsets: &["010", "019", "020", "030", "031"],
            prefix: "02",
            expected_found: true,
            expected_start: 1,
            expected_end: 3,
        },
        TestCase {
            name: "prefix matches only first offset",
            existing_offsets: &["010", "019", "020", "030", "031"],
            prefix: "015",
            expected_found: true,
            expected_start: 0,
            expected_end: 1,
        },
    ];

    for test_case in test_cases {
        let mut offsets = SparseTableOffsetsForLabel::default();
        for (index, value) in test_case.existing_offsets.iter().enumerate() {
            offsets.sparse_table_offsets.push(TableOffsetForLabelValue {
                value: (*value).to_string(),
                offset: index,
            });
        }
        let (start, end, found) = offsets.label_value_prefix_offsets(test_case.prefix);
        assert_eq!(test_case.expected_start, start, "{}", test_case.name);
        assert_eq!(test_case.expected_end, end, "{}", test_case.name);
        assert_eq!(test_case.expected_found, found, "{}", test_case.name);
    }
}

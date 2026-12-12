//! Upstream tests for shared index-header reader behavior and configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/header_test.go.

#[path = "w0_indexheader_support/mod.rs"]
mod w0_indexheader_support;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use mimir_storage::bucket::BucketClient;
use mimir_storage::indexheader::index::sparse_postings_offsets_table_to_proto;
use mimir_storage::indexheader::lazy_binary_reader::LazyBinaryReaderMetrics;
use mimir_storage::indexheader::{
    binary_writer::write_binary, Config, LabelFilter, LazyBinaryReader, LazyLoadingGate, Range,
    Reader, StreamBinaryReader, StreamBinaryReaderMetrics, BINARY_FORMAT_V1, BINARY_FORMAT_V2,
    INDEX_FILENAME,
};
use mimir_tsdb::index::IndexToc;
use mimir_tsdb::labels::Labels;
use w0_indexheader_support::{bucket_with_index, create_block, local_block_dir, TestBlock};

#[derive(Clone, Copy)]
enum Implementation {
    StreamV1,
    StreamV2,
    LazyV1,
}

impl Implementation {
    fn name(self) -> &'static str {
        match self {
            Self::StreamV1 => "stream-v1",
            Self::StreamV2 => "stream-v2",
            Self::LazyV1 => "lazy-v1",
        }
    }
}

async fn make_reader(
    implementation: Implementation,
    block: &TestBlock,
    bucket: &BucketClient,
    dir: &Path,
) -> Arc<dyn Reader> {
    let config = match implementation {
        Implementation::StreamV2 => Config {
            version: BINARY_FORMAT_V2,
            ..Config::default()
        },
        _ => Config {
            version: BINARY_FORMAT_V1,
            ..Config::default()
        },
    };
    match implementation {
        Implementation::StreamV1 | Implementation::StreamV2 => Arc::new(
            StreamBinaryReader::new(
                block.id,
                Arc::new(bucket.clone()),
                dir,
                config,
                32,
                Arc::new(StreamBinaryReaderMetrics::new(None)),
            )
            .await
            .unwrap(),
        ),
        Implementation::LazyV1 => {
            let id = block.id;
            let factory_bucket = bucket.clone();
            let factory_dir = dir.to_path_buf();
            let factory = move || {
                let bucket = factory_bucket.clone();
                let dir = factory_dir.clone();
                async move {
                    let reader = StreamBinaryReader::new(
                        id,
                        Arc::new(bucket),
                        dir,
                        Config {
                            version: BINARY_FORMAT_V1,
                            ..Config::default()
                        },
                        32,
                        Arc::new(StreamBinaryReaderMetrics::new(None)),
                    )
                    .await?;
                    Ok(Arc::new(reader) as Arc<dyn Reader>)
                }
            };
            LazyBinaryReader::new(
                config,
                Arc::new(factory),
                Some(Arc::new(bucket.clone())),
                Some(dir.to_path_buf()),
                block.id,
                Arc::new(LazyBinaryReaderMetrics::new(None)),
                None,
                LazyLoadingGate::noop(),
            )
            .await
            .unwrap()
        }
    }
}

fn uvarint(data: &[u8], pos: &mut usize) -> u64 {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = data[*pos];
        *pos += 1;
        if byte < 0x80 {
            return value | (u64::from(byte) << shift);
        }
        value |= u64::from(byte & 0x7f) << shift;
        shift += 7;
    }
}

fn uvarint_bytes<'a>(data: &'a [u8], pos: &mut usize) -> &'a [u8] {
    let len = uvarint(data, pos) as usize;
    let out = &data[*pos..*pos + len];
    *pos += len;
    out
}

fn read_symbols(index: &[u8], toc: &IndexToc) -> Vec<String> {
    let mut pos = toc.symbols as usize + 4;
    let count = u32::from_be_bytes(index[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    let mut symbols = Vec::with_capacity(count);
    for _ in 0..count {
        symbols.push(String::from_utf8(uvarint_bytes(index, &mut pos).to_vec()).unwrap());
    }
    symbols
}

fn read_postings_offset_table(index: &[u8], toc: &IndexToc) -> Vec<(String, String, i64)> {
    let mut pos = toc.postings_table as usize + 4;
    let count = u32::from_be_bytes(index[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        assert_eq!(2, uvarint(index, &mut pos));
        let name = String::from_utf8(uvarint_bytes(index, &mut pos).to_vec()).unwrap();
        let value = String::from_utf8(uvarint_bytes(index, &mut pos).to_vec()).unwrap();
        let offset = uvarint(index, &mut pos) as i64;
        entries.push((name, value, offset));
    }
    entries
}

fn expected_label_values(index: &[u8], toc: &IndexToc) -> BTreeMap<String, Vec<String>> {
    let mut out = BTreeMap::<String, Vec<String>>::new();
    for (name, value, _) in read_postings_offset_table(index, toc) {
        if name.is_empty() {
            continue;
        }
        let values = out.entry(name).or_default();
        if values.last() != Some(&value) {
            values.push(value);
        }
    }
    out
}

fn expected_ranges(index: &[u8], toc: &IndexToc) -> BTreeMap<(String, String), Range> {
    let mut out = BTreeMap::new();
    for (name, value, offset) in read_postings_offset_table(index, toc) {
        let pos = offset as usize;
        let len = u32::from_be_bytes(index[pos..pos + 4].try_into().unwrap()) as i64;
        out.insert((name, value), Range::new(offset + 4, offset + 4 + len));
    }
    out
}

async fn compare_index_to_header(block: &TestBlock, reader: &dyn Reader) {
    assert_eq!(2, reader.index_version().await.unwrap());
    let symbols = read_symbols(&block.index_bytes, &block.index_toc);
    for (i, expected) in symbols.iter().enumerate() {
        assert_eq!(*expected, reader.lookup_symbol(i as u32).await.unwrap());
    }
    assert!(reader.lookup_symbol(symbols.len() as u32).await.is_err());

    let expected_names_values = expected_label_values(&block.index_bytes, &block.index_toc);
    let expected_names: Vec<String> = expected_names_values.keys().cloned().collect();
    assert_eq!(expected_names, reader.label_names().await.unwrap());

    let mut ranges = expected_ranges(&block.index_bytes, &block.index_toc);
    for (name, expected_values) in expected_names_values {
        let offsets = reader.label_values_offsets(&name, "", None).await.unwrap();
        let values: Vec<String> = offsets
            .iter()
            .map(|offset| offset.label_value.clone())
            .collect();
        assert_eq!(expected_values, values);
        for value_offset in offsets {
            let expected = ranges
                .remove(&(name.clone(), value_offset.label_value.clone()))
                .unwrap();
            let actual = reader
                .postings_offset(&name, &value_offset.label_value)
                .await
                .unwrap();
            assert_eq!(expected, actual);
            assert_eq!(
                expected,
                Range::new(value_offset.off.start, value_offset.off.end)
            );
        }
    }

    let all = reader.postings_offset("", "").await.unwrap();
    assert_eq!(
        ranges
            .remove(&("".to_string(), "".to_string()))
            .unwrap_or_default(),
        all
    );
    assert!(ranges.is_empty());
}

#[test]
// Upstream: pkg/storage/indexheader/header_test.go::TestConfig_Validate
fn test_config_validate() {
    let defaults = Config::default();
    assert_eq!(1, defaults.max_idle_file_handles);
    assert!(defaults.lazy_loading_enabled);
    assert_eq!(4, defaults.lazy_loading_concurrency);
    assert_eq!(BINARY_FORMAT_V1, defaults.version);

    let mut config = Config {
        lazy_loading_concurrency: -1,
        ..Config::default()
    };
    assert!(config.validate().is_err());

    config = Config {
        version: BINARY_FORMAT_V1,
        ..Config::default()
    };
    assert!(config.validate().is_ok());
    config.version = BINARY_FORMAT_V2;
    assert!(config.validate().is_ok());
    config.version = 3;
    assert!(config.validate().is_err());
    config.version = 0;
    assert!(config.validate().is_err());
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/header_test.go::TestReadersComparedToIndexHeader
async fn test_readers_compared_to_index_header() {
    let dir = tempfile::tempdir().unwrap();
    let mut series = Vec::new();
    for value in [
        "1", "2", "3", "4", "5", "6", "7", "8", "9", "11", "12", "13",
    ] {
        series.push(Labels::from_pairs([("a", value)]));
    }
    series.push(Labels::from_pairs([("a", "1"), ("longer-string", "1")]));
    series.push(Labels::from_pairs([("a", "1"), ("longer-string", "2")]));
    let block = create_block(dir.path(), &series);
    let bucket = bucket_with_index(&block).await;

    for version in [BINARY_FORMAT_V2, BINARY_FORMAT_V1] {
        write_binary(&bucket, block.id, local_block_dir(&block), version)
            .await
            .unwrap();
        for implementation in [
            Implementation::StreamV1,
            Implementation::StreamV2,
            Implementation::LazyV1,
        ] {
            let reader = make_reader(implementation, &block, &bucket, dir.path()).await;
            compare_index_to_header(&block, reader.as_ref()).await;
            reader.close().await.unwrap();
            let _ = implementation.name();
        }
    }
}

type LabelValueCase = (String, usize, Option<&'static str>);

#[tokio::test]
// Upstream: pkg/storage/indexheader/header_test.go::TestReadersLabelValuesOffsets
async fn test_readers_label_values_offsets() {
    const LABEL_COUNT: usize = 32;
    const SERIES_COUNT: usize = 512;

    let dir = tempfile::tempdir().unwrap();
    let mut values = [0usize; LABEL_COUNT];
    let mut series = Vec::with_capacity(SERIES_COUNT);
    for _ in 0..SERIES_COUNT {
        let mut pairs = Vec::with_capacity(LABEL_COUNT);
        for (idx, value) in values.iter().enumerate() {
            pairs.push((format!("test_label_{idx}"), format!("value_{value:03}")));
        }
        let pair_refs: Vec<(&str, &str)> = pairs
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();
        series.push(Labels::from_pairs(pair_refs));
        for (idx, value) in values.iter_mut().enumerate() {
            *value += 1;
            if idx >= 2 {
                *value %= idx;
            }
        }
    }
    let block = create_block(dir.path(), &series);
    let bucket = bucket_with_index(&block).await;
    write_binary(&bucket, block.id, local_block_dir(&block), BINARY_FORMAT_V1)
        .await
        .unwrap();

    let mut cases: Vec<(String, Vec<LabelValueCase>)> = Vec::new();
    cases.push((
        "test_label_0".to_string(),
        vec![
            ("".into(), 512, None),
            ("value_".into(), 512, None),
            ("value_0".into(), 100, None),
            ("value_1".into(), 100, None),
            ("value_2".into(), 100, None),
            ("value_3".into(), 100, None),
            ("value_4".into(), 100, None),
            ("value_5".into(), 12, None),
            ("value_00".into(), 10, None),
            ("value_10".into(), 10, None),
            ("value_20".into(), 10, None),
            ("value_30".into(), 10, None),
            ("value_40".into(), 10, None),
            ("value_50".into(), 10, None),
            ("value_000".into(), 1, None),
            ("value_400".into(), 1, None),
            ("value_511".into(), 1, None),
            ("value_512".into(), 0, None),
            ("value_600".into(), 0, None),
            ("value_aaa".into(), 0, None),
            ("value_0000".into(), 0, None),
            ("value_5110".into(), 0, None),
            ("value_".into(), 256, Some("even")),
            ("".into(), 256, Some("even")),
        ],
    ));
    for label_idx in 2..LABEL_COUNT {
        cases.push((
            format!("test_label_{label_idx}"),
            vec![
                ("".into(), label_idx, None),
                ("value_".into(), label_idx, None),
                ("value_000".into(), 1, None),
                ("value_001".into(), 1, None),
                (format!("value_{:03}", label_idx - 1), 1, None),
                (format!("value_{label_idx:03}"), 0, None),
            ],
        ));
    }

    for implementation in [
        Implementation::StreamV1,
        Implementation::StreamV2,
        Implementation::LazyV1,
    ] {
        let reader = make_reader(implementation, &block, &bucket, dir.path()).await;
        for (label, label_cases) in &cases {
            for (prefix, expected, filter_kind) in label_cases {
                let filter: Option<Arc<dyn LabelFilter>> = filter_kind.map(|kind| {
                    assert_eq!("even", kind);
                    Arc::new(|value: &str| {
                        value
                            .as_bytes()
                            .last()
                            .is_some_and(|b| b"02468".contains(b))
                    }) as Arc<dyn LabelFilter>
                });
                let values = reader
                    .label_values_offsets(label, prefix, filter)
                    .await
                    .unwrap();
                assert_eq!(
                    *expected,
                    values.len(),
                    "{}/{label}/{prefix}",
                    implementation.name()
                );
            }
        }
        reader.close().await.unwrap();
    }
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/header_test.go::Test_DownsampleSparseIndexHeader
async fn test_downsample_sparse_index_header() {
    let cases = [
        (
            "downsample_1_to_32",
            1usize,
            32usize,
            Some([("__name__", 4), ("", 1), ("__blockgen_target__", 4)]),
        ),
        (
            "downsample_4_to_16",
            4,
            16,
            Some([("__name__", 7), ("", 1), ("__blockgen_target__", 7)]),
        ),
        (
            "downsample_8_to_24",
            8,
            24,
            Some([("__name__", 5), ("", 1), ("__blockgen_target__", 5)]),
        ),
        (
            "downsample_17_to_51",
            17,
            51,
            Some([("__name__", 3), ("", 1), ("__blockgen_target__", 3)]),
        ),
        ("noop_on_same_sampling_rate", 32, 32, None),
        ("rebuild_proto_sampling_rate_not_divisible", 8, 20, None),
        ("rebuild_cannot_upsample_from_proto_48_to_32", 48, 32, None),
        ("rebuild_cannot_upsample_from_proto_64_to_32", 64, 32, None),
        (
            "downsample_to_low_frequency",
            4,
            16384,
            Some([("__name__", 2), ("", 1), ("__blockgen_target__", 2)]),
        ),
    ];

    let source_index = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../.ref/mimir/pkg/storage/indexheader/testdata/index_format_v2/index");
    let block_id: ulid::Ulid = "01DRBP4RNVZ94135ZA6B10EMRR".parse().unwrap();

    for (name, proto_rate, in_mem_rate, expected_counts) in cases {
        let dir = tempfile::tempdir().unwrap();
        let bucket_dir = dir.path().join("bkt");
        let bucket_block_dir = bucket_dir.join(block_id.to_string());
        fs::create_dir_all(&bucket_block_dir).unwrap();
        fs::copy(&source_index, bucket_block_dir.join(INDEX_FILENAME)).unwrap();
        let bucket = BucketClient::new_filesystem(&bucket_dir).unwrap();

        let br1 = StreamBinaryReader::new(
            block_id,
            Arc::new(bucket.clone()),
            dir.path(),
            Config {
                version: BINARY_FORMAT_V1,
                ..Config::default()
            },
            proto_rate,
            Arc::new(StreamBinaryReaderMetrics::new(None)),
        )
        .await
        .unwrap();
        assert_eq!(proto_rate, br1.postings_offsets_in_mem_sampling());
        let original_names = br1.label_names_sync().unwrap();
        let original =
            sparse_postings_offsets_table_to_proto(&br1.sparse_postings_offsets(), proto_rate);
        br1.close().await.unwrap();

        let br2 = StreamBinaryReader::new(
            block_id,
            Arc::new(bucket),
            dir.path(),
            Config {
                version: BINARY_FORMAT_V1,
                ..Config::default()
            },
            in_mem_rate,
            Arc::new(StreamBinaryReaderMetrics::new(None)),
        )
        .await
        .unwrap();
        assert_eq!(in_mem_rate, br2.postings_offsets_in_mem_sampling());
        let downsampled_names = br2.label_names_sync().unwrap();
        assert_eq!(original_names, downsampled_names);
        let downsampled =
            sparse_postings_offsets_table_to_proto(&br2.sparse_postings_offsets(), in_mem_rate);
        for (label_name, original_value) in &original.postings {
            let downsampled_value = &downsampled.postings[label_name];
            if in_mem_rate > proto_rate && in_mem_rate % proto_rate == 0 {
                let expected = expected_counts.unwrap();
                let expected_len = expected
                    .iter()
                    .find(|(name, _)| *name == label_name)
                    .map(|(_, count)| *count)
                    .unwrap_or_else(|| original_value.offsets.len());
                assert_eq!(
                    expected_len,
                    downsampled_value.offsets.len(),
                    "{name}/{label_name}"
                );
                for offset in &downsampled_value.offsets {
                    assert!(
                        original_value.offsets.contains(offset),
                        "{name}/{label_name}"
                    );
                }
                assert_eq!(
                    downsampled_value.offsets.first(),
                    original_value.offsets.first(),
                    "{name}/{label_name}"
                );
                assert_eq!(
                    downsampled_value.offsets.last(),
                    original_value.offsets.last(),
                    "{name}/{label_name}"
                );
            }
            assert_ne!(0, downsampled_value.last_val_offset, "{name}/{label_name}");
        }
        br2.close().await.unwrap();
    }
}

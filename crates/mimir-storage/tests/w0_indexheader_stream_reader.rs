//! Integration tests for the streaming index-header reader.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/stream_binary_reader_test.go.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use mimir_storage::bucket::{BucketClient, BucketError, ObjectAttributes};
use mimir_storage::indexheader::encoding::BucketRead;
use mimir_storage::indexheader::index::CHECK_CONTEXT_EVERY_N_ITERATIONS;
use mimir_storage::indexheader::stream_binary_reader::{
    self, StreamBinaryReader, StreamBinaryReaderMetrics,
};
use mimir_storage::indexheader::{
    index_header_path, Config, IndexHeaderError, BINARY_FORMAT_V1, BINARY_FORMAT_V2, HEADER_LEN,
    INDEX_FILENAME, SPARSE_INDEX_HEADER_FILENAME,
};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::index::{IndexToc, IndexWriter};
use mimir_tsdb::labels::Labels;
use parking_lot::Mutex;
use tempfile::TempDir;

#[derive(Clone)]
struct TestBlock {
    id: ulid::Ulid,
    bucket_dir: PathBuf,
    index_bytes: Arc<Vec<u8>>,
    index_toc: IndexToc,
}

fn v1_config() -> Config {
    Config {
        version: BINARY_FORMAT_V1,
        ..Config::default()
    }
}

fn v2_config() -> Config {
    Config {
        version: BINARY_FORMAT_V2,
        ..Config::default()
    }
}

fn generate_symbols(prefix: &str, count: usize) -> Vec<String> {
    (0..count).map(|i| format!("{prefix}-{i}")).collect()
}

fn generate_labels(names: &[String], values: &[String]) -> Vec<Labels> {
    let mut out = Vec::with_capacity(names.len() * values.len());
    for name in names {
        for value in values {
            out.push(Labels::from_pairs([(name.as_str(), value.as_str())]));
        }
    }
    out
}

fn chunk_meta() -> ChunkMeta {
    ChunkMeta {
        ref_id: 0,
        min_time: 0,
        max_time: 1000,
        chunk: None,
    }
}

fn create_block(dir: &Path, series: &[Labels]) -> TestBlock {
    let bucket_dir = dir.join("bkt");
    fs::create_dir_all(&bucket_dir).unwrap();
    let id = ulid::Ulid::new();
    let index_dir = bucket_dir.join(id.to_string());
    fs::create_dir_all(&index_dir).unwrap();

    let mut writer = IndexWriter::new(index_dir.join(INDEX_FILENAME)).unwrap();
    let mut symbols = BTreeSet::new();
    for labels in series {
        for (name, value) in labels.iter() {
            symbols.insert(name.to_string());
            symbols.insert(value.to_string());
        }
    }
    for symbol in symbols {
        writer.add_symbol(&symbol).unwrap();
    }
    let mut sorted = series.to_vec();
    sorted.sort();
    for (i, labels) in sorted.iter().enumerate() {
        writer
            .add_series(i as u64, labels, &[chunk_meta()])
            .unwrap();
    }
    writer.close().unwrap();

    let index_bytes = fs::read(index_dir.join(INDEX_FILENAME)).unwrap();
    let index_toc = IndexToc::parse(&index_bytes).unwrap();
    TestBlock {
        id,
        bucket_dir,
        index_bytes: Arc::new(index_bytes),
        index_toc,
    }
}

fn bucket(block: &TestBlock) -> BucketClient {
    BucketClient::new_filesystem(&block.bucket_dir).unwrap()
}

fn block_dir(block: &TestBlock, root: &Path) -> PathBuf {
    root.join(block.id.to_string())
}

async fn new_reader(
    block: &TestBlock,
    bucket: &BucketClient,
    dir: &Path,
    cfg: Config,
    sample_factor: usize,
) -> StreamBinaryReader {
    StreamBinaryReader::new(
        block.id,
        Arc::new(bucket.clone()),
        dir,
        cfg,
        sample_factor,
        Arc::new(StreamBinaryReaderMetrics::new(None)),
    )
    .await
    .unwrap()
}

fn read_index_header_from_disk(dir: &Path, block: &TestBlock, version: i32) -> Vec<u8> {
    let raw = fs::read(index_header_path(block_dir(block, dir), version)).unwrap();
    assert!(raw.len() > HEADER_LEN);
    raw
}

fn uvarint(data: &[u8], pos: &mut usize) -> u64 {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let b = data[*pos];
        *pos += 1;
        if b < 0x80 {
            return value | (u64::from(b) << shift);
        }
        value |= u64::from(b & 0x7f) << shift;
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
        assert_eq!(uvarint(index, &mut pos), 2);
        let name = String::from_utf8(uvarint_bytes(index, &mut pos).to_vec()).unwrap();
        let value = String::from_utf8(uvarint_bytes(index, &mut pos).to_vec()).unwrap();
        let off = uvarint(index, &mut pos) as i64;
        entries.push((name, value, off));
    }
    entries
}

fn postings_ranges(index: &[u8], toc: &IndexToc) -> BTreeMap<(String, String), (i64, i64)> {
    let mut ranges = BTreeMap::new();
    for (name, value, off) in read_postings_offset_table(index, toc) {
        let pos = off as usize;
        let len = u32::from_be_bytes(index[pos..pos + 4].try_into().unwrap()) as usize;
        ranges.insert((name, value), (off + 4, off + 4 + len as i64));
    }
    ranges
}

fn label_names_and_values(index: &[u8], toc: &IndexToc) -> BTreeMap<String, Vec<String>> {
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

async fn compare_index_to_header(block: &TestBlock, reader: &StreamBinaryReader) {
    let index = &block.index_bytes;
    let symbols = read_symbols(index, &block.index_toc);
    assert_eq!(index[4] as i32, reader.index_version().await.unwrap());
    for (i, expected) in symbols.iter().enumerate() {
        assert_eq!(*expected, reader.lookup_symbol(i as u32).await.unwrap());
    }
    assert!(reader.lookup_symbol(symbols.len() as u32).await.is_err());

    let expected_names_values = label_names_and_values(index, &block.index_toc);
    let expected_names: Vec<String> = expected_names_values.keys().cloned().collect();
    assert_eq!(expected_names, reader.label_names().await.unwrap());

    let mut ranges = postings_ranges(index, &block.index_toc);
    for (name, expected_values) in expected_names_values {
        let offsets = reader.label_values_offsets(&name, "", None).await.unwrap();
        let values: Vec<_> = offsets.iter().map(|o| o.label_value.clone()).collect();
        assert_eq!(expected_values, values);
        for value_offset in offsets {
            let actual = reader
                .postings_offset(&name, &value_offset.label_value)
                .await
                .unwrap();
            let expected = ranges
                .remove(&(name.clone(), value_offset.label_value.clone()))
                .unwrap();
            assert_eq!((expected.0, expected.1), (actual.start, actual.end));
            assert_eq!(
                (expected.0, expected.1),
                (value_offset.off.start, value_offset.off.end)
            );
        }
    }
    let all = reader.postings_offset("", "").await.unwrap();
    let expected = ranges.remove(&("".to_string(), "".to_string())).unwrap();
    assert_eq!((expected.0, expected.1), (all.start, all.end));
    assert!(ranges.is_empty());
}

async fn compare_index_to_header_postings(block: &TestBlock, reader: &StreamBinaryReader) {
    let mut pos = block.index_toc.postings_table as usize + 4;
    let count = u32::from_be_bytes(block.index_bytes[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    let mut expected_bounds: HashMap<String, (i64, i64)> = HashMap::new();
    for _ in 0..count {
        let entry_offset = (pos - block.index_toc.postings_table as usize) as i64;
        assert_eq!(uvarint(&block.index_bytes, &mut pos), 2);
        let name = String::from_utf8(uvarint_bytes(&block.index_bytes, &mut pos).to_vec()).unwrap();
        let _value =
            String::from_utf8(uvarint_bytes(&block.index_bytes, &mut pos).to_vec()).unwrap();
        let _ = uvarint(&block.index_bytes, &mut pos);
        expected_bounds
            .entry(name)
            .and_modify(|bounds| bounds.1 = entry_offset)
            .or_insert((entry_offset, entry_offset));
    }

    let toc = block.index_toc;
    let factory = mimir_storage::indexheader::index::InMemoryDecbufFactory::new(
        block.index_bytes.as_ref().clone(),
    );
    let sparse = mimir_storage::indexheader::index::sparse_values_from_postings_offsets_table(
        &factory,
        toc.postings_table as usize,
        toc.label_indices_table,
        reader.sparse_sample_factor(),
        true,
    )
    .unwrap();
    let proto = mimir_storage::indexheader::index::sparse_postings_offsets_table_to_proto(
        &sparse,
        reader.sparse_sample_factor(),
    );
    for name in reader.label_names().await.unwrap() {
        let offsets = &proto.postings.get(&name).unwrap().offsets;
        assert_eq!(offsets.first().unwrap().table_off, expected_bounds[&name].0);
        assert_eq!(offsets.last().unwrap().table_off, expected_bounds[&name].1);
    }
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/stream_binary_reader_test.go::TestStreamBinaryReader_ShouldBuildSparseHeadersFromFileSimple
async fn test_stream_binary_reader_should_build_sparse_headers_from_file_simple() {
    let dir = TempDir::new().unwrap();
    let block = create_block(
        dir.path(),
        &[
            Labels::from_pairs([("a", "1")]),
            Labels::from_pairs([("a", "2")]),
            Labels::from_pairs([("a", "3")]),
        ],
    );
    let bucket = bucket(&block);
    let reader = new_reader(&block, &bucket, dir.path(), v1_config(), 3).await;
    reader.close().await.unwrap();

    stream_binary_reader::download_and_load_sparse_header(
        Arc::new(bucket.clone()),
        block.id,
        dir.path(),
        3,
    )
    .await
    .unwrap();

    let reader = new_reader(&block, &bucket, dir.path(), v1_config(), 3).await;
    reader.close().await.unwrap();
}

// Upstream: pkg/storage/indexheader/stream_binary_reader_test.go::TestStreamBinaryReader_CheckSparseHeadersCorrectnessExtensive
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_stream_binary_reader_check_sparse_headers_correctness_extensive() {
    for name_count in [3usize, 20, 50] {
        for value_count in [3usize, 10, 100, 500] {
            let dir = TempDir::new().unwrap();
            let block = create_block(
                dir.path(),
                &generate_labels(
                    &generate_symbols("name", name_count),
                    &generate_symbols("value", value_count),
                ),
            );
            let bucket = bucket(&block);

            let r1 = new_reader(&block, &bucket, dir.path(), v1_config(), 3).await;
            r1.close().await.unwrap();
            let r2 = new_reader(&block, &bucket, dir.path(), v1_config(), 3).await;
            assert!(!r2.postings_offsets_are_remote());
            compare_index_to_header(&block, &r2).await;
            compare_index_to_header_postings(&block, &r2).await;

            let bucket_dir = dir.path().join("bucket-reader");
            let r3 = new_reader(&block, &bucket, &bucket_dir, v2_config(), 3).await;
            assert!(r3.postings_offsets_are_remote());
            compare_index_to_header(&block, &r3).await;
            compare_index_to_header_postings(&block, &r3).await;

            let v1_header = read_index_header_from_disk(dir.path(), &block, BINARY_FORMAT_V1);
            let v2_header = read_index_header_from_disk(&bucket_dir, &block, BINARY_FORMAT_V2);
            assert_eq!(BINARY_FORMAT_V1 as u8, v1_header[4]);
            assert_eq!(BINARY_FORMAT_V2 as u8, v2_header[4]);
            assert!(v2_header.len() < v1_header.len());
            r2.close().await.unwrap();
            r3.close().await.unwrap();
        }
    }
}

// Upstream: pkg/storage/indexheader/stream_binary_reader_test.go::TestStreamBinaryReader_LabelValuesOffsetsHonorsContextCancel
#[tokio::test]
async fn test_stream_binary_reader_label_values_offsets_honors_context_cancel() {
    let dir = TempDir::new().unwrap();
    let series_count = CHECK_CONTEXT_EVERY_N_ITERATIONS * 10;
    let labels: Vec<_> = (0..series_count)
        .map(|i| Labels::from_pairs([("a", i.to_string().as_str())]))
        .collect();
    let block = create_block(dir.path(), &labels);
    let bucket = bucket(&block);
    let reader = new_reader(&block, &bucket, dir.path(), v1_config(), 3).await;

    let fail_after = (series_count / 2 / CHECK_CONTEXT_EVERY_N_ITERATIONS) as u64;
    let calls = AtomicU64::new(0);
    let err = reader
        .label_values_offsets_with_context(
            &|| calls.fetch_add(1, Ordering::SeqCst) >= fail_after,
            "a",
            "",
            Some(&|_| true),
        )
        .unwrap_err();
    assert_eq!(IndexHeaderError::Canceled, err);
}

#[derive(Clone)]
struct TrackedBucket {
    inner: BucketClient,
    get_called: Arc<AtomicU64>,
    downloaded_path: Arc<Mutex<Option<String>>>,
}

#[async_trait]
impl BucketRead for TrackedBucket {
    async fn get_range(&self, name: &str, offset: u64, length: u64) -> Result<Bytes, BucketError> {
        self.inner.get_range(name, offset, length).await
    }

    async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketError> {
        self.inner.attributes(name).await
    }

    async fn get(&self, name: &str) -> Result<Bytes, BucketError> {
        self.get_called.fetch_add(1, Ordering::SeqCst);
        *self.downloaded_path.lock() = Some(name.to_string());
        self.inner.download(name).await
    }

    fn with_expected_not_found(&self) -> Arc<dyn BucketRead> {
        Arc::new(Self {
            inner: self.inner.with_expected_not_found(),
            get_called: Arc::clone(&self.get_called),
            downloaded_path: Arc::clone(&self.downloaded_path),
        })
    }
}

fn gather_counter(registry: &prometheus::Registry, name: &str, operation: &str) -> f64 {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == name)
        .and_then(|family| {
            family.get_metric().iter().find(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == "operation" && label.get_value() == operation)
            })
        })
        .map(|metric| metric.get_counter().get_value())
        .unwrap_or(0.0)
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/stream_binary_reader_test.go::TestStreamBinaryReader_UsesSparseHeaderFromObjectStore
async fn test_stream_binary_reader_uses_sparse_header_from_object_store() {
    let dir = TempDir::new().unwrap();
    let block = create_block(
        dir.path(),
        &[
            Labels::from_pairs([("a", "1")]),
            Labels::from_pairs([("a", "2")]),
            Labels::from_pairs([("b", "3")]),
        ],
    );
    let bucket = bucket(&block);
    let reader = new_reader(&block, &bucket, dir.path(), v1_config(), 32).await;
    reader.close().await.unwrap();

    let sparse_path = block_dir(&block, dir.path()).join(SPARSE_INDEX_HEADER_FILENAME);
    let original = fs::read(&sparse_path).unwrap();
    fs::remove_dir_all(block_dir(&block, dir.path())).unwrap();
    bucket
        .upload(
            &format!("{}/{}", block.id, SPARSE_INDEX_HEADER_FILENAME),
            original.clone(),
        )
        .await
        .unwrap();

    let tracked = TrackedBucket {
        inner: bucket,
        get_called: Arc::new(AtomicU64::new(0)),
        downloaded_path: Arc::new(Mutex::new(None)),
    };
    let reader = StreamBinaryReader::new(
        block.id,
        Arc::new(tracked.clone()),
        dir.path(),
        v1_config(),
        32,
        Arc::new(StreamBinaryReaderMetrics::new(None)),
    )
    .await
    .unwrap();

    assert_eq!(1, tracked.get_called.load(Ordering::SeqCst));
    assert_eq!(
        Some(format!("{}/{}", block.id, SPARSE_INDEX_HEADER_FILENAME)),
        tracked.downloaded_path.lock().clone()
    );
    assert_eq!(original, fs::read(sparse_path).unwrap());
    assert_eq!(
        vec!["a".to_string(), "b".to_string()],
        reader.label_names().await.unwrap()
    );
    reader.close().await.unwrap();
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/stream_binary_reader_test.go::TestStreamBinaryReader_FailedSparseHeaderGetOpsAreNotTracked
async fn test_stream_binary_reader_failed_sparse_header_get_ops_are_not_tracked() {
    let registry = prometheus::Registry::new();
    let dir = TempDir::new().unwrap();
    let block = create_block(
        dir.path(),
        &[
            Labels::from_pairs([("a", "1")]),
            Labels::from_pairs([("a", "2")]),
            Labels::from_pairs([("b", "3")]),
        ],
    );
    let bucket = bucket(&block).with_metrics(&registry, "").unwrap();
    let reader = StreamBinaryReader::new(
        block.id,
        Arc::new(bucket),
        dir.path(),
        v1_config(),
        32,
        Arc::new(StreamBinaryReaderMetrics::new(None)),
    )
    .await
    .unwrap();
    reader.close().await.unwrap();

    assert_eq!(
        0.0,
        gather_counter(
            &registry,
            "thanos_objstore_bucket_operation_failures_total",
            "get"
        )
    );
    assert_eq!(
        0.0,
        gather_counter(
            &registry,
            "thanos_objstore_bucket_operation_failures_total",
            "attributes"
        )
    );
    assert_eq!(
        0.0,
        gather_counter(
            &registry,
            "thanos_objstore_bucket_operation_failures_total",
            "get_range"
        )
    );
    assert_eq!(
        1.0,
        gather_counter(&registry, "thanos_objstore_bucket_operations_total", "get")
    );
    assert_eq!(
        1.0,
        gather_counter(
            &registry,
            "thanos_objstore_bucket_operations_total",
            "attributes"
        )
    );
    assert_eq!(
        4.0,
        gather_counter(
            &registry,
            "thanos_objstore_bucket_operations_total",
            "get_range"
        )
    );
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/stream_binary_reader_test.go::TestStreamBinaryReader_IndexHeaderVersionOnDisk
async fn test_stream_binary_reader_index_header_version_on_disk() {
    let dir = TempDir::new().unwrap();
    let block = create_block(
        dir.path(),
        &generate_labels(&generate_symbols("name", 5), &generate_symbols("value", 50)),
    );
    let bucket = bucket(&block);

    for (name, extant, config, expected_version, expected_remote) in [
        (
            "write-v2 disabled, nothing on disk",
            None,
            v1_config(),
            1,
            false,
        ),
        (
            "write-v2 enabled, nothing on disk",
            None,
            v2_config(),
            2,
            true,
        ),
        (
            "write-v2 disabled, v1 on disk",
            Some(1),
            v1_config(),
            1,
            false,
        ),
        (
            "write-v2 enabled, v1 on disk",
            Some(1),
            v2_config(),
            2,
            true,
        ),
        (
            "write-v2 disabled, v2 on disk",
            Some(2),
            v1_config(),
            1,
            false,
        ),
        (
            "write-v2 enabled, v2 on disk",
            Some(2),
            v2_config(),
            2,
            true,
        ),
    ] {
        let reader_dir = dir.path().join(name);
        if let Some(version) = extant {
            mimir_storage::indexheader::binary_writer::write_binary(
                &bucket,
                block.id,
                &reader_dir,
                version,
            )
            .await
            .unwrap();
        }
        let reader = new_reader(&block, &bucket, &reader_dir, config, 3).await;
        assert_eq!(expected_version, reader.index_header_version(), "{name}");
        assert_eq!(
            expected_version as u8,
            read_index_header_from_disk(&reader_dir, &block, expected_version)[4]
        );
        assert_eq!(
            expected_remote,
            reader.postings_offsets_are_remote(),
            "{name}"
        );
        compare_index_to_header(&block, &reader).await;
        compare_index_to_header_postings(&block, &reader).await;
        reader.close().await.unwrap();
    }
}

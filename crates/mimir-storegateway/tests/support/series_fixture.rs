//! Shared fixture: one in-memory block of synthetic series for store-gateway tests.
//! Mirrors the block layout read by pkg/storegateway/bucket.go.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use mimir_storage::shipper::{BlockMeta, ThanosMeta};
use mimir_storegateway::bucket::{BucketBlock, BucketStore, ObjectBucketReader};
use mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader;
use ulid::Ulid;

pub fn uvarint(mut value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
    out
}

pub fn chunk_bytes(data: &[u8]) -> Vec<u8> {
    let mut out = uvarint(data.len() as u64);
    out.push(1);
    out.extend_from_slice(data);
    let mut full = vec![1u8];
    full.extend_from_slice(data);
    out.extend_from_slice(&crc32c::crc32c(&full).to_be_bytes());
    out
}

/// One block with `series` series (`__name__="metric", i="<n>"`), each with one XOR chunk
/// of `chunk_size` bytes.
pub fn store_with_series(series: usize, chunk_size: usize) -> BucketStore {
    let id = Ulid::from_parts(7, 7);
    let mut segment = Vec::new();
    let mut offsets = Vec::new();
    for i in 0..series {
        offsets.push(segment.len() as u64);
        segment.extend_from_slice(&chunk_bytes(&vec![(i % 251) as u8; chunk_size]));
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("index");
    let mut writer = mimir_tsdb::index::IndexWriter::new(&path).unwrap();
    let mut labels = Vec::new();
    for i in 0..series {
        let mut b = mimir_tsdb::labels::ScratchBuilder::new(2);
        b.add("__name__", "metric");
        b.add("i", &format!("{i:04}"));
        labels.push(b.labels());
    }
    labels.sort();
    let mut symbols: Vec<String> = labels
        .iter()
        .flat_map(|l| l.iter().flat_map(|(n, v)| [n.to_string(), v.to_string()]))
        .collect();
    symbols.sort();
    symbols.dedup();
    for s in &symbols {
        writer.add_symbol(s).unwrap();
    }
    for (i, l) in labels.iter().enumerate() {
        writer
            .add_series(
                i as u64 + 1,
                l,
                &[mimir_tsdb::chunks_block::ChunkMeta {
                    ref_id: offsets[i],
                    min_time: 0,
                    max_time: 1000,
                    chunk: None,
                }],
            )
            .unwrap();
    }
    writer.close().unwrap();
    let index = std::fs::read(path).unwrap();

    let mut objects = HashMap::new();
    objects.insert(format!("{id}/index"), index.clone());
    objects.insert(format!("{id}/chunks/000001"), segment);
    let meta = BlockMeta {
        ulid: id,
        min_time: 0,
        max_time: 1000,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            labels: BTreeMap::new(),
            source: mimir_storage::shipper::SourceType::Test,
            segment_files: vec!["000001".to_string()],
            ..Default::default()
        },
    };
    let bucket = Arc::new(ObjectBucketReader::new(objects));
    let block = BucketBlock::new(
        "user-1".to_string(),
        meta,
        bucket.clone(),
        "unused".to_string(),
        mimir_storegateway::bucket::new_noop_index_cache(),
        Arc::new(IndexBytesHeaderReader::new(index).unwrap()),
        mimir_storegateway::partitioner::new_gap_based_partitioners(1, 1, 1, None),
    );
    let store = BucketStore::new(
        "user-1",
        bucket,
        "/tmp/unused",
        Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(None)),
        Default::default(),
    );
    store.block_set.add(Arc::new(block)).unwrap();
    store
}

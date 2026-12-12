#![allow(dead_code)]

//! Shared fixtures for W0 index-header integration tests.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use mimir_storage::bucket::BucketClient;
use mimir_storage::indexheader::{index_header_path, Config, BINARY_FORMAT_V1, INDEX_FILENAME};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::index::{IndexToc, IndexWriter};
use mimir_tsdb::labels::Labels;

pub struct TestBlock {
    pub id: ulid::Ulid,
    pub root: PathBuf,
    pub bucket_dir: PathBuf,
    pub index_bytes: Arc<Vec<u8>>,
    pub index_toc: IndexToc,
}

pub fn v1_config() -> Config {
    Config {
        version: BINARY_FORMAT_V1,
        ..Config::default()
    }
}

pub fn v2_config() -> Config {
    Config {
        version: 2,
        ..Config::default()
    }
}

fn chunk_meta() -> ChunkMeta {
    ChunkMeta {
        ref_id: 0,
        min_time: 0,
        max_time: 1000,
        chunk: None,
    }
}

pub fn create_block(root: &Path, series: &[Labels]) -> TestBlock {
    std::fs::create_dir_all(root).unwrap();
    let bucket_dir = root.join("bkt");
    let id = ulid::Ulid::new();
    let index_dir = bucket_dir.join(id.to_string());
    std::fs::create_dir_all(&index_dir).unwrap();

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

    let index_bytes = std::fs::read(index_dir.join(INDEX_FILENAME)).unwrap();
    let index_toc = IndexToc::parse(&index_bytes).unwrap();
    TestBlock {
        id,
        root: root.to_path_buf(),
        bucket_dir,
        index_bytes: Arc::new(index_bytes),
        index_toc,
    }
}

pub fn bucket(block: &TestBlock) -> BucketClient {
    BucketClient::new_filesystem(&block.bucket_dir).unwrap()
}

pub async fn bucket_with_index(block: &TestBlock) -> BucketClient {
    let bucket = bucket(block);
    bucket
        .upload(
            &format!("{}/{INDEX_FILENAME}", block.id),
            Bytes::from(block.index_bytes.as_ref().clone()),
        )
        .await
        .unwrap();
    bucket
}

pub fn local_block_dir(block: &TestBlock) -> PathBuf {
    block.root.join(block.id.to_string())
}

pub fn header_path(block: &TestBlock, version: i32) -> PathBuf {
    index_header_path(local_block_dir(block), version)
}

#[path = "../src/indexheader/snapshotter.rs"]
mod snapshotter;

use std::collections::HashSet;
use std::fs;
use std::sync::Arc;
use std::time::Duration;

use mimir_common::logging::{LogLevel, Logger};
use mimir_common::services::{start_and_await_running, stop_and_await_terminated, ServiceContext};
use parking_lot::Mutex;
use snapshotter::{
    restore_loaded_blocks, BlocksLoader, Snapshotter, SnapshotterConfig,
    LAZY_LOADED_HEADERS_LIST_FILE_NAME,
};
use ulid::Ulid;

#[derive(Default)]
struct NopLogger;

impl Logger for NopLogger {
    fn log(&self, _level: LogLevel, _kvs: &[(&str, &str)]) {}
}

fn nop_logger() -> Arc<dyn Logger> {
    Arc::new(NopLogger)
}

#[derive(Clone)]
struct TestBlocksLoader {
    blocks: Arc<Mutex<Vec<Ulid>>>,
}

impl TestBlocksLoader {
    fn new(blocks: Vec<Ulid>) -> Self {
        Self {
            blocks: Arc::new(Mutex::new(blocks)),
        }
    }

    fn set(&self, blocks: Vec<Ulid>) {
        *self.blocks.lock() = blocks;
    }
}

impl BlocksLoader for TestBlocksLoader {
    fn loaded_blocks(&self) -> Vec<Ulid> {
        self.blocks.lock().clone()
    }
}

fn test_ulid(suffix: &str) -> Ulid {
    assert_eq!(suffix.len(), 2);
    Ulid::from_string(&format!("01ARZ3NDEKTSV4RRFFQ69G5F{suffix}")).unwrap()
}

#[test]
// Upstream: pkg/storage/indexheader/snapshotter_test.go::TestSnapshotter_PersistAndRestoreLoadedBlocks
fn test_snapshotter_persist_and_restore_loaded_blocks() {
    let temp_dir = tempfile::tempdir().unwrap();
    let block_id = test_ulid("AV");
    let config = SnapshotterConfig {
        persist_interval: Duration::from_secs(60),
        path: temp_dir.path().to_path_buf(),
        user_id: "anonymous".to_string(),
    };

    assert!(restore_loaded_blocks(&config.path).unwrap().is_empty());

    let snapshotter = Snapshotter::new(
        nop_logger(),
        config.clone(),
        TestBlocksLoader::new(vec![block_id]),
    );
    assert_eq!(snapshotter.config().path, config.path);
    snapshotter.persist_loaded_blocks().unwrap();

    let snapshot_path = config.path.join(LAZY_LOADED_HEADERS_LIST_FILE_NAME);
    let expected = format!(
        "{{\"index_header_last_used_time\":{{\"{block_id}\":1}},\"user_id\":\"anonymous\"}}"
    );
    assert_eq!(
        fs::read(&snapshot_path).unwrap(),
        expected.as_bytes(),
        "snapshot JSON must match Go encoding/json byte-for-byte"
    );

    let restored = restore_loaded_blocks(&config.path).unwrap();
    assert_eq!(restored, HashSet::from([block_id]));

    // Go-compatible escaping and key order for non-trivial tenant IDs.
    let special_dir = tempfile::tempdir().unwrap();
    let first_id = test_ulid("A0");
    let second_id = test_ulid("A1");
    let special_config = SnapshotterConfig {
        persist_interval: Duration::from_secs(60),
        path: special_dir.path().to_path_buf(),
        user_id: "tenant<&>\u{2028}".to_string(),
    };
    let snapshotter = Snapshotter::new(
        nop_logger(),
        special_config.clone(),
        TestBlocksLoader::new(vec![second_id, first_id]),
    );
    snapshotter.persist_loaded_blocks().unwrap();
    let expected = format!(
        "{{\"index_header_last_used_time\":{{\"{first_id}\":1,\"{second_id}\":1}},\"user_id\":\"tenant\\u003c\\u0026\\u003e\\u2028\"}}"
    );
    assert_eq!(
        fs::read(special_config.path.join(LAZY_LOADED_HEADERS_LIST_FILE_NAME)).unwrap(),
        expected.as_bytes()
    );

    fs::write(&snapshot_path, b"{not valid json").unwrap();
    let err = restore_loaded_blocks(&config.path).unwrap_err();
    assert!(
        err.to_string()
            .starts_with("reading list of index headers from snapshot: "),
        "unexpected error: {err}"
    );
    assert!(
        !snapshot_path.exists(),
        "malformed snapshot must be removed"
    );
}

#[test]
// Upstream: pkg/storage/indexheader/snapshotter_test.go::TestSnapshotter_ChecksumOptimization
fn test_snapshotter_checksum_optimization() {
    let temp_dir = tempfile::tempdir().unwrap();
    let first_id = test_ulid("AV");
    let second_id = test_ulid("AW");
    let loader = TestBlocksLoader::new(vec![first_id]);
    let config = SnapshotterConfig {
        persist_interval: Duration::from_secs(60),
        path: temp_dir.path().to_path_buf(),
        user_id: "user-1".to_string(),
    };
    let snapshotter = Snapshotter::new(nop_logger(), config.clone(), loader.clone());
    snapshotter.set_blocks_loader(loader.clone());

    snapshotter.persist_loaded_blocks().unwrap();
    let snapshot_path = config.path.join(LAZY_LOADED_HEADERS_LIST_FILE_NAME);
    let first_modified = fs::metadata(&snapshot_path).unwrap().modified().unwrap();

    std::thread::sleep(Duration::from_millis(10));
    snapshotter.persist_loaded_blocks().unwrap();
    let second_modified = fs::metadata(&snapshot_path).unwrap().modified().unwrap();
    assert_eq!(
        first_modified, second_modified,
        "unchanged data must not rewrite the snapshot"
    );

    loader.set(vec![first_id, second_id]);
    snapshotter.persist_loaded_blocks().unwrap();
    let third_modified = fs::metadata(&snapshot_path).unwrap().modified().unwrap();
    assert_ne!(
        first_modified, third_modified,
        "changed data must rewrite the snapshot"
    );

    let restored = restore_loaded_blocks(&config.path).unwrap();
    assert_eq!(restored, HashSet::from([first_id, second_id]));
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/snapshotter_test.go::TestSnapshotter_StartStop
async fn test_snapshotter_start_stop() {
    let temp_dir = tempfile::tempdir().unwrap();
    let block_id = test_ulid("AV");
    let config = SnapshotterConfig {
        persist_interval: Duration::from_millis(100),
        path: temp_dir.path().to_path_buf(),
        user_id: "user-1".to_string(),
    };
    let snapshotter = Snapshotter::new(
        nop_logger(),
        config.clone(),
        TestBlocksLoader::new(vec![block_id]),
    );
    let service = snapshotter.service_handle();

    start_and_await_running(ServiceContext::background(), service.as_ref())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    stop_and_await_terminated(ServiceContext::background(), service.as_ref())
        .await
        .unwrap();

    let restored = restore_loaded_blocks(&config.path).unwrap();
    assert_eq!(restored, HashSet::from([block_id]));
}

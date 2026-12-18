//! Regression tests for block-upload validation directory cleanup (W47-B).
//!
//! Go compactor.go:632-633 removes leftover validation dirs at startup and
//! block_upload.go:527-567 guards the per-validation temp dir with a deferred
//! removeTemporaryBlockDirectory. The validation future is canceled when the
//! heartbeat fails, so cleanup must be an RAII guard, not an explicit statement.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use futures::stream::BoxStream;
use mimir_common::services::{start_and_await_running, ServiceContext};
use mimir_compactor::block_upload::{
    BlockUploadSettings, BlockUploadState, StaticBlockUploadConfigProvider, UPLOADING_META_FILENAME,
};
use mimir_compactor::compactor::{MultitenantCompactor, MultitenantCompactorDeps};
use mimir_compactor::config::Config;
use mimir_storage::shipper::{BlockMeta, ThanosMeta, META_FILENAME};
use mimir_storage::BucketClient;
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOpts,
    PutOptions, PutPayload, PutResult,
};
use parking_lot::Mutex;
use prometheus::Registry;
use tokio::sync::Notify;
use ulid::Ulid;

/// In-memory object store whose GETs can be gated, to hold a validation download
/// open while the heartbeat fails.
struct GatedStore {
    inner: Arc<object_store::memory::InMemory>,
    gate: Arc<Mutex<Gate>>,
}

#[derive(Default)]
struct Gate {
    block_suffix: Option<String>,
    entered: Option<Arc<Notify>>,
    release: Option<Arc<Notify>>,
    fail_uploads: bool,
}

impl GatedStore {
    fn new() -> (Arc<Self>, Arc<Mutex<Gate>>) {
        let gate = Arc::new(Mutex::new(Gate::default()));
        (
            Arc::new(Self {
                inner: Arc::new(object_store::memory::InMemory::new()),
                gate: Arc::clone(&gate),
            }),
            gate,
        )
    }
}

impl fmt::Display for GatedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GatedStore")
    }
}

impl fmt::Debug for GatedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GatedStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for GatedStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if self.gate.lock().fail_uploads && location.as_ref().ends_with("validation.json") {
            return Err(object_store::Error::Generic {
                store: "GatedStore",
                source: "injected heartbeat upload failure".into(),
            });
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: PutMultipartOpts,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let (entered, release) = {
            let gate = self.gate.lock();
            if !options.head
                && gate
                    .block_suffix
                    .as_ref()
                    .is_some_and(|suffix| location.as_ref().ends_with(suffix))
            {
                (gate.entered.clone(), gate.release.clone())
            } else {
                (None, None)
            }
        };
        if let (Some(entered), Some(release)) = (entered, release) {
            entered.notify_one();
            release.notified().await;
        }
        self.inner.get_opts(location, options).await
    }

    async fn head(&self, location: &ObjPath) -> object_store::Result<ObjectMeta> {
        self.inner.head(location).await
    }

    async fn delete(&self, location: &ObjPath) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'_, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

fn block_meta(block_id: Ulid) -> BlockMeta {
    BlockMeta {
        ulid: block_id,
        min_time: 0,
        max_time: 7_200_000,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            labels: BTreeMap::from([("__compactor_shard_id__".to_string(), "1_of_3".to_string())]),
            downsample: Default::default(),
            source: Default::default(),
            segment_files: Vec::new(),
            files: vec![mimir_storage::shipper::BlockFile {
                rel_path: META_FILENAME.to_string(),
                size_bytes: 0,
            }],
        },
    }
}

async fn upload_meta(bucket: &BucketClient, block_id: Ulid) {
    bucket
        .upload(
            &format!("{block_id}/{UPLOADING_META_FILENAME}"),
            serde_json::to_vec(&block_meta(block_id)).unwrap(),
        )
        .await
        .unwrap();
}

fn validation_dirs(data_dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(data_dir)
        .map(|entries| {
            entries
                .flatten()
                .filter(|entry| entry.file_type().is_ok_and(|t| t.is_dir()))
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .filter(|name| {
                    name.starts_with(mimir_compactor::block_upload::VALIDATION_DIR_PREFIX)
                })
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

// Go compactor.go:632-633 calls cleanupLeftoverValidationDirectories at the end of
// starting, so an upload-* dir from a crashed previous run is gone once the
// compactor is running.
#[tokio::test]
async fn startup_removes_leftover_validation_directories() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let leftover = data_dir.join("upload-leftover-123");
    std::fs::create_dir_all(leftover.join("chunks")).unwrap();
    std::fs::write(leftover.join("chunks/000001"), b"stale").unwrap();
    // A non-validation directory must survive.
    let keep = data_dir.join("keep-me");
    std::fs::create_dir_all(&keep).unwrap();

    let mut cfg = Config {
        data_dir: data_dir.to_string_lossy().into_owned(),
        ..Config::default()
    };
    // Scheduler mode with ring-based cleanup disabled exercises the early-return
    // path in starting(), which still must sweep leftover validation dirs.
    cfg.scheduler_client.enabled = true;
    cfg.scheduler_client.enable_ring_based_cleanup = false;
    cfg.scheduler_client.scheduler_endpoint = "127.0.0.1:1".into();
    let deps = MultitenantCompactorDeps::new(
        BucketClient::new_in_memory("test"),
        Arc::new(mimir_compactor::compactor::StaticMultitenantConfigProvider::default()),
    );
    let compactor = MultitenantCompactor::new(cfg, Arc::new(Registry::new()), deps).unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        start_and_await_running(ServiceContext::background(), compactor.service().as_ref()),
    )
    .await
    .expect("compactor start timed out")
    .expect("compactor failed to start");

    assert!(!leftover.exists(), "leftover upload-* dir must be removed");
    assert!(keep.exists(), "unrelated data dir must be preserved");
    assert_eq!(validation_dirs(&data_dir), Vec::<String>::new());
    mimir_common::services::stop_and_await_terminated(
        ServiceContext::background(),
        compactor.service().as_ref(),
    )
    .await
    .unwrap();
}

// A heartbeat failure cancels the validation future while download_dir is blocked.
// The upload-* dir must still be removed (Go defer removeTemporaryBlockDirectory).
#[tokio::test]
async fn heartbeat_failure_during_download_removes_validation_dir() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let (store, gate) = GatedStore::new();
    let bucket = BucketClient::from_object_store(store, "test", "INMEMORY");
    let block_id = Ulid::from_parts(7, 1);
    let user_bucket = bucket.for_user("tenant");
    user_bucket
        .upload(
            &format!("{block_id}/{META_FILENAME}"),
            serde_json::to_vec(&block_meta(block_id)).unwrap(),
        )
        .await
        .unwrap();
    user_bucket
        .upload(&format!("{block_id}/index"), vec![0u8; 4])
        .await
        .unwrap();
    upload_meta(&bucket, block_id).await;

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    {
        let mut gate = gate.lock();
        gate.block_suffix = Some("/index".to_string());
        gate.entered = Some(Arc::clone(&entered));
        gate.release = Some(Arc::clone(&release));
    }
    let mut cfg = StaticBlockUploadConfigProvider::default();
    cfg.block_upload_enabled.insert("tenant".to_string(), true);
    cfg.validation_enabled.insert("tenant".to_string(), true);
    let state = Arc::new(BlockUploadState::new(
        bucket.clone(),
        Arc::new(cfg),
        BlockUploadSettings {
            data_dir: data_dir.to_string_lossy().into_owned(),
            max_validation_concurrency: 1,
            ..Default::default()
        },
    ));

    let state_clone = Arc::clone(&state);
    let user_bucket_clone = user_bucket.clone();
    let validation = async move {
        state_clone
            .validate_block(
                &user_bucket_clone,
                "tenant",
                block_id,
                &block_meta(block_id),
            )
            .await
    };
    let state_clone = Arc::clone(&state);
    let user_bucket_clone = user_bucket.clone();
    let driver = tokio::spawn(async move {
        state_clone
            .validate_with_heartbeat(
                &user_bucket_clone,
                "tenant",
                block_id,
                &block_meta(block_id),
                Duration::from_millis(500),
                validation,
            )
            .await;
    });

    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("validation must reach the blocked index download");
    let dirs = validation_dirs(&data_dir);
    assert_eq!(dirs.len(), 1, "validation temp dir must exist mid-download");
    assert!(dirs[0].starts_with(mimir_compactor::block_upload::VALIDATION_DIR_PREFIX));

    // Fail the heartbeat: the validation future is dropped by validate_with_heartbeat's
    // select!, so only the RAII guard can remove the in-progress upload-* dir.
    gate.lock().fail_uploads = true;
    tokio::time::timeout(Duration::from_secs(5), driver)
        .await
        .expect("heartbeat failure must finish validation")
        .unwrap();
    release.notify_waiters();

    assert_eq!(
        validation_dirs(&data_dir),
        Vec::<String>::new(),
        "canceled validation must not leave its upload-* dir behind"
    );
}

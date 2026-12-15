//! Wave-2 compactor conformance and hardening regression tests (F3/F5, F26, F27, F28).

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use mimir_common::services::{Service, ServiceContext};
use mimir_compactor::block_upload::{
    block_upload_routes, BlockUploadSettings, StaticBlockUploadConfigProvider,
    UPLOADING_META_FILENAME,
};
use mimir_compactor::bucket_compactor::{
    block_meta_from_tsdb_dir, download_block, upload_block_dir, BucketCompactor,
    BucketCompactorMetrics, CompactorError, NoCompactionMarkFilter, SplitAndMergePlannerAdapter,
    TsdbCompactor,
};
use mimir_compactor::compactor::{
    MultitenantCompactor, MultitenantCompactorDeps, StaticMultitenantConfigProvider,
};
use mimir_compactor::config::{Config, DurationList};
use mimir_compactor::job::Job;
use mimir_config::GoDuration;
use mimir_storage::shipper::{BlockMeta, ThanosMeta, META_FILENAME};
use mimir_storage::tsdb_blocks::block::fetcher::MetadataFilter;
use mimir_storage::BucketClient;
use mimir_tsdb::block::BlockMetaCompaction as TsdbCompaction;
use mimir_tsdb::chunkenc::{EncodedChunk, Encoding, XorChunk};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::compact::{write_block_from_series, CompactionSeries};
use mimir_tsdb::labels::Labels;
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOpts,
    PutOptions, PutPayload, PutResult,
};
use parking_lot::Mutex;
use prometheus::{Counter, Registry};
use tokio::sync::Notify;
use tower::ServiceExt as _;
use ulid::Ulid;

fn xor_chunk(samples: &[(i64, f64)]) -> EncodedChunk {
    let mut chunk = XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        for &(t, v) in samples {
            app.append(0, t, v).unwrap();
        }
    }
    EncodedChunk::Xor(chunk)
}

fn series(name: &str, mint: i64, maxt: i64) -> CompactionSeries {
    let samples = [(mint, 1.0), ((mint + maxt) / 2, 2.0), (maxt - 1, 3.0)];
    CompactionSeries {
        labels: Labels::from_pairs([("__name__", name), ("job", "test")]),
        chunks: vec![ChunkMeta {
            ref_id: 0,
            min_time: mint,
            max_time: maxt - 1,
            chunk: Some(xor_chunk(&samples)),
        }],
        tombstones: Vec::new(),
    }
}

fn write_level1_block(dir: &Path, mint: i64, maxt: i64) -> Ulid {
    write_block_from_series(
        dir,
        mint,
        maxt,
        vec![
            series("metric_a", mint, maxt),
            series("metric_b", mint, maxt),
        ],
        TsdbCompaction {
            level: 1,
            ..Default::default()
        },
        false,
        0,
    )
    .unwrap()
    .unwrap()
    .ulid
}

fn meta(id: Ulid, min: i64, max: i64) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time: min,
        max_time: max,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta::default(),
    }
}

fn fs_instrumented_bucket(dir: &Path, reg: &Registry) -> BucketClient {
    let mut cfg = mimir_config::BucketConfig::default();
    cfg.backend_cfg.backend = "filesystem".to_string();
    cfg.backend_cfg.filesystem.dir = dir.to_string_lossy().into_owned();
    BucketClient::from_config(&cfg)
        .unwrap()
        .with_metrics(reg, "test-compactor")
        .unwrap()
}

fn fs_bucket(dir: &Path) -> BucketClient {
    let mut cfg = mimir_config::BucketConfig::default();
    cfg.backend_cfg.backend = "filesystem".to_string();
    cfg.backend_cfg.filesystem.dir = dir.to_string_lossy().into_owned();
    BucketClient::from_config(&cfg).unwrap()
}

fn bucket_op_count(reg: &Registry, operation: &str) -> f64 {
    reg.gather()
        .into_iter()
        .find(|mf| mf.get_name() == "thanos_objstore_bucket_operations_total")
        .and_then(|mf| {
            mf.get_metric().iter().find_map(|m| {
                m.get_label()
                    .iter()
                    .any(|lp| lp.get_name() == "operation" && lp.get_value() == operation)
                    .then(|| m.get_counter().get_value())
            })
        })
        .unwrap_or(0.0)
}

fn gauge_value(reg: &Registry, name: &str) -> Option<f64> {
    reg.gather()
        .into_iter()
        .find(|mf| mf.get_name() == name)
        .and_then(|mf| mf.get_metric().first().map(|m| m.get_gauge().get_value()))
}

#[derive(Default)]
struct ControlledState {
    gets: Vec<String>,
    lists: Vec<String>,
    mtimes: HashMap<String, DateTime<Utc>>,
    block_get_suffix: Option<String>,
    blocked_entered: Option<Arc<Notify>>,
    blocked_release: Option<Arc<Notify>>,
}

struct ControlledStore {
    inner: Arc<object_store::memory::InMemory>,
    state: Arc<Mutex<ControlledState>>,
}

impl ControlledStore {
    fn new() -> (Arc<Self>, Arc<Mutex<ControlledState>>) {
        let state = Arc::new(Mutex::new(ControlledState::default()));
        (
            Arc::new(Self {
                inner: Arc::new(object_store::memory::InMemory::new()),
                state: Arc::clone(&state),
            }),
            state,
        )
    }
}

impl fmt::Display for ControlledStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ControlledStore")
    }
}

impl fmt::Debug for ControlledStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ControlledStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for ControlledStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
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
        let path = location.as_ref().to_string();
        let (entered, release) = {
            let mut st = self.state.lock();
            if !options.head {
                st.gets.push(path.clone());
            }
            if !options.head
                && st
                    .block_get_suffix
                    .as_ref()
                    .is_some_and(|suffix| path.ends_with(suffix))
            {
                (st.blocked_entered.clone(), st.blocked_release.clone())
            } else {
                (None, None)
            }
        };
        if let (Some(entered), Some(release)) = (entered, release) {
            entered.notify_waiters();
            release.notified().await;
        }
        let mut res = self.inner.get_opts(location, options).await?;
        if let Some(ts) = self.state.lock().mtimes.get(&path).copied() {
            res.meta.last_modified = ts;
        }
        Ok(res)
    }

    async fn head(&self, location: &ObjPath) -> object_store::Result<ObjectMeta> {
        let mut meta = self.inner.head(location).await?;
        if let Some(ts) = self.state.lock().mtimes.get(location.as_ref()).copied() {
            meta.last_modified = ts;
        }
        Ok(meta)
    }

    async fn delete(&self, location: &ObjPath) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'_, object_store::Result<ObjectMeta>> {
        self.state
            .lock()
            .lists
            .push(prefix.map(|p| p.as_ref().to_string()).unwrap_or_default());
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<ListResult> {
        self.state
            .lock()
            .lists
            .push(prefix.map(|p| p.as_ref().to_string()).unwrap_or_default());
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

#[tokio::test]
async fn compactor_ring_lifecycler_and_live_block_upload_validations_gauge() {
    let dir = tempfile::tempdir().unwrap();
    let prepare = dir.path().join("prepare");
    std::fs::create_dir_all(&prepare).unwrap();

    let (store, state) = ControlledStore::new();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    {
        let mut st = state.lock();
        st.block_get_suffix = Some("/index".to_string());
        st.blocked_entered = Some(Arc::clone(&entered));
        st.blocked_release = Some(Arc::clone(&release));
    }
    let bucket = BucketClient::from_object_store(store, "test-upload", "INMEMORY");

    let mut cfg = Config {
        data_dir: dir.path().join("data").to_string_lossy().into_owned(),
        compaction_interval: GoDuration::from_secs(3600),
        first_level_compaction_wait_period: GoDuration::from_millis(0),
        ..Default::default()
    };
    cfg.sharding_ring.common.instance_id = "compactor-test-1".to_string();
    cfg.sharding_ring.common.instance_addr = "127.0.0.1".to_string();
    cfg.sharding_ring.common.instance_port = 9095;
    cfg.sharding_ring.wait_stability_min_duration = GoDuration::from_millis(10);
    cfg.sharding_ring.wait_stability_max_duration = GoDuration::from_millis(100);
    cfg.sharding_ring.common.heartbeat_period = GoDuration::from_millis(50);

    let reg = Arc::new(Registry::new());
    let deps = MultitenantCompactorDeps::new(
        bucket.clone(),
        Arc::new(StaticMultitenantConfigProvider::default()),
    );

    let compactor = MultitenantCompactor::new(cfg, Arc::clone(&reg), deps).unwrap();
    let svc = compactor.service();
    svc.start_async(ServiceContext::background()).await.unwrap();
    svc.await_running_ctx(ServiceContext::background())
        .await
        .unwrap();

    let names: std::collections::HashSet<String> = reg
        .gather()
        .into_iter()
        .map(|mf| mf.get_name().to_string())
        .collect();
    for expected in [
        "cortex_ring_members",
        "cortex_ring_tokens_total",
        "cortex_ring_oldest_member_timestamp",
        "cortex_lifecycler_read_only",
        "cortex_ring_member_heartbeats_total",
        "cortex_ring_member_tokens_owned",
        "cortex_ring_member_tokens_to_own",
        "cortex_block_upload_validations_in_progress",
    ] {
        assert!(
            names.contains(expected),
            "compactor registry missing {expected}; got: {names:?}"
        );
    }
    for forbidden in [
        "ring_members",
        "ring_tokens_total",
        "ring_oldest_member_timestamp",
    ] {
        assert!(
            !names.contains(forbidden),
            "compactor registry must not export unprefixed {forbidden}"
        );
    }
    assert_eq!(
        gauge_value(&reg, "cortex_block_upload_validations_in_progress"),
        Some(0.0)
    );

    // Wire BlockUploadState to the compactor's live validation atomic and trigger a real validation.
    let mut upload_cfg = StaticBlockUploadConfigProvider::default();
    upload_cfg
        .block_upload_enabled
        .insert("tenant-1".to_string(), true);
    upload_cfg
        .validation_enabled
        .insert("tenant-1".to_string(), true);
    let upload_state = Arc::new(compactor.build_block_upload_state(
        Arc::new(upload_cfg),
        BlockUploadSettings {
            data_dir: dir.path().join("upload-data").to_string_lossy().into_owned(),
            max_validation_concurrency: 1,
            ..Default::default()
        },
    ));
    std::fs::create_dir_all(dir.path().join("upload-data")).unwrap();

    let block_id = write_level1_block(&prepare, 0, 7_200_000);
    let bdir = prepare.join(block_id.to_string());
    let bmeta = block_meta_from_tsdb_dir(&bdir).unwrap();
    let user_bucket = bucket.for_user("tenant-1");
    user_bucket
        .upload(
            &format!("{block_id}/{UPLOADING_META_FILENAME}"),
            serde_json::to_vec(&bmeta).unwrap(),
        )
        .await
        .unwrap();
    user_bucket
        .upload(
            &format!("{block_id}/index"),
            std::fs::read(bdir.join("index")).unwrap(),
        )
        .await
        .unwrap();

    let router = block_upload_routes().with_state(Arc::clone(&upload_state));
    let entered_wait = entered.notified();
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/upload/block/{block_id}/finish"))
                .header("X-Scope-OrgID", "tenant-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    tokio::time::timeout(Duration::from_secs(5), entered_wait)
        .await
        .expect("validation task should reach blocked index download");

    assert_eq!(upload_state.active_validations(), 1);
    assert_eq!(
        gauge_value(&reg, "cortex_block_upload_validations_in_progress"),
        Some(1.0),
        "exported gauge must read 1 while validation is in progress"
    );

    // Concurrency limit (1) hit must reject with 429 and NOT leak the gauge above 1.
    let block_id_2 = write_level1_block(&prepare, 7_200_000, 14_400_000);
    let bmeta_2 = block_meta_from_tsdb_dir(&prepare.join(block_id_2.to_string())).unwrap();
    user_bucket
        .upload(
            &format!("{block_id_2}/{UPLOADING_META_FILENAME}"),
            serde_json::to_vec(&bmeta_2).unwrap(),
        )
        .await
        .unwrap();
    let resp_429 = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/upload/block/{block_id_2}/finish"))
                .header("X-Scope-OrgID", "tenant-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_429.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        gauge_value(&reg, "cortex_block_upload_validations_in_progress"),
        Some(1.0)
    );

    release.notify_waiters();
    let deadline = Instant::now() + Duration::from_secs(5);
    while upload_state.active_validations() != 0 {
        assert!(Instant::now() < deadline, "validation did not finish");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        gauge_value(&reg, "cortex_block_upload_validations_in_progress"),
        Some(0.0),
        "exported gauge must return to 0 after validation finishes"
    );

    let _ = mimir_common::services::stop_and_await_terminated(
        ServiceContext::background(),
        svc.as_ref(),
    )
    .await;
}

#[tokio::test]
async fn no_compaction_mark_filter_is_nonrecursive_and_skips_per_block_exists() {
    let dir = tempfile::tempdir().unwrap();
    let reg = Registry::new();
    let bucket = fs_instrumented_bucket(dir.path(), &reg);

    let global_marked = Ulid::from_string("01DTVP434PA9VFXSW2JK000010").unwrap();
    let legacy_only = Ulid::from_string("01DTVP434PA9VFXSW2JK000011").unwrap();
    let unmarked = Ulid::from_string("01DTVP434PA9VFXSW2JK000012").unwrap();
    let nested_marked = Ulid::from_string("01DTVP434PA9VFXSW2JK000013").unwrap();

    bucket
        .upload(
            &format!("markers/{global_marked}-no-compact-mark.json"),
            b"{}".to_vec(),
        )
        .await
        .unwrap();
    bucket
        .upload(
            &format!("{legacy_only}/no-compact-mark.json"),
            b"{}".to_vec(),
        )
        .await
        .unwrap();
    bucket
        .upload(
            &format!("markers/nested/{nested_marked}-no-compact-mark.json"),
            b"{}".to_vec(),
        )
        .await
        .unwrap();

    let exists_before = bucket_op_count(&reg, "exists");
    let iter_before = bucket_op_count(&reg, "iter");

    let synced =
        prometheus::GaugeVec::new(prometheus::Opts::new("synced", "synced"), &["state"]).unwrap();
    let mut metas = HashMap::from([
        (global_marked, meta(global_marked, 100, 200)),
        (legacy_only, meta(legacy_only, 200, 300)),
        (unmarked, meta(unmarked, 300, 400)),
        (nested_marked, meta(nested_marked, 400, 500)),
    ]);

    let filter = NoCompactionMarkFilter::new(bucket.clone());
    filter.filter(&mut metas, &synced).await.unwrap();

    assert!(!metas.contains_key(&global_marked));
    assert!(
        metas.contains_key(&legacy_only),
        "legacy per-block no-compact-mark.json without global marker must not be filtered"
    );
    assert!(metas.contains_key(&unmarked));
    assert!(
        metas.contains_key(&nested_marked),
        "nested marker under markers/nested/ must not be treated as an immediate marker"
    );
    assert_eq!(
        bucket_op_count(&reg, "exists") - exists_before,
        0.0,
        "NoCompactionMarkFilter must not perform per-block HEAD/exists calls"
    );
    assert_eq!(
        bucket_op_count(&reg, "iter") - iter_before,
        1.0,
        "NoCompactionMarkFilter must issue exactly one nonrecursive iter_dir call on markers/"
    );
}

#[tokio::test]
async fn download_block_fetches_meta_once_first_and_handles_meta_only_and_missing_meta() {
    let dir = tempfile::tempdir().unwrap();
    let prepare = dir.path().join("prepare");
    std::fs::create_dir_all(&prepare).unwrap();

    let (store, state) = ControlledStore::new();
    let bucket = BucketClient::from_object_store(store, "dl-test", "INMEMORY");

    let id_full = write_level1_block(&prepare, 0, 1000);
    let bdir = prepare.join(id_full.to_string());
    let bmeta = block_meta_from_tsdb_dir(&bdir).unwrap();
    upload_block_dir(&bucket, &bdir, &bmeta, &ServiceContext::background())
        .await
        .unwrap();

    // 1. Complete block: meta.json is the very first GET and is fetched exactly once.
    state.lock().gets.clear();
    state.lock().lists.clear();
    let full_dest = dir.path().join("dl_full");
    download_block(&bucket, id_full, &full_dest).await.unwrap();
    {
        let st = state.lock();
        let meta_key = format!("{id_full}/{META_FILENAME}");
        assert_eq!(
            st.gets.first().map(String::as_str),
            Some(meta_key.as_str()),
            "meta.json must be the first object fetched; got {:?}",
            st.gets
        );
        assert_eq!(
            st.gets.iter().filter(|k| *k == &meta_key).count(),
            1,
            "meta.json must be fetched only once (ignored during download_dir); got {:?}",
            st.gets
        );
        let expected_lists = vec![id_full.to_string(), format!("{id_full}/chunks")];
        assert_eq!(
            st.lists, expected_lists,
            "full-block download must list only root and chunks once each (no redundant pre-check list)"
        );
    }
    assert!(full_dest.join(META_FILENAME).exists());
    assert!(full_dest.join("chunks").is_dir());

    // 2. Meta-only prefix (empty block without chunks/ objects): succeeds and creates empty chunks/.
    let id_meta_only = Ulid::from_string("01DTVP434PA9VFXSW2JK000021").unwrap();
    bucket
        .upload(
            &format!("{id_meta_only}/{META_FILENAME}"),
            serde_json::to_vec(&meta(id_meta_only, 0, 1000)).unwrap(),
        )
        .await
        .unwrap();
    let meta_only_dest = dir.path().join("dl_meta_only");
    download_block(&bucket, id_meta_only, &meta_only_dest)
        .await
        .unwrap();
    assert!(meta_only_dest.join(META_FILENAME).exists());
    assert!(
        meta_only_dest.join("chunks").is_dir(),
        "meta-only block download must ensure local empty chunks/ directory exists"
    );

    // 3. Index-only prefix (missing meta.json): returns BlockFileNotFound BEFORE any list traversal.
    let id_index_only = Ulid::from_string("01DTVP434PA9VFXSW2JK000022").unwrap();
    bucket
        .upload(&format!("{id_index_only}/index"), b"index-bytes".to_vec())
        .await
        .unwrap();
    state.lock().lists.clear();
    let index_only_dest = dir.path().join("dl_index_only");
    let err = download_block(&bucket, id_index_only, &index_only_dest)
        .await
        .expect_err("missing meta.json must fail with BlockFileNotFound");
    assert!(
        matches!(err, CompactorError::BlockFileNotFound { id, .. } if id == id_index_only),
        "expected BlockFileNotFound for {id_index_only}, got {err:?}"
    );
    assert!(
        state.lock().lists.is_empty(),
        "missing meta.json must fail before directory listing; got lists: {:?}",
        state.lock().lists
    );
}

#[tokio::test]
async fn bucket_compactor_delay_and_gc_histograms_match_upstream_buckets_and_observations() {
    let dir = tempfile::tempdir().unwrap();
    let prepare = dir.path().join("prepare");
    std::fs::create_dir_all(&prepare).unwrap();

    let (store, state) = ControlledStore::new();
    let bucket = BucketClient::from_object_store(store, "delay-test", "INMEMORY");

    let id1 = write_level1_block(&prepare, 0, 1000);
    let id2 = write_level1_block(&prepare, 1000, 2000);
    for id in [id1, id2] {
        let bdir = prepare.join(id.to_string());
        let bmeta = block_meta_from_tsdb_dir(&bdir).unwrap();
        upload_block_dir(&bucket, &bdir, &bmeta, &ServiceContext::background())
            .await
            .unwrap();
    }

    // Controlled distinct upload timestamps:
    // id1 uploaded 120s ago -> delay ~120s (le=60 has 0, le=300 has 1)
    // id2 uploaded 2000s ago -> delay ~2000s (le=1800 has 1, le=3600 has 2)
    let now = Utc::now();
    {
        let mut st = state.lock();
        st.mtimes
            .insert(format!("{id1}/{META_FILENAME}"), now - chrono::Duration::seconds(120));
        st.mtimes
            .insert(format!("{id2}/{META_FILENAME}"), now - chrono::Duration::seconds(2000));
    }

    let comp_reg = Registry::new();
    let metrics = BucketCompactorMetrics::new(
        Counter::new("cortex_compactor_blocks_marked_for_deletion_total", "marked").unwrap(),
        Some(&comp_reg),
    );
    let compactor = BucketCompactor::new(
        dir.path().join("compact"),
        bucket.clone(),
        Arc::new(TsdbCompactor::new(vec![2000], Encoding::Xor, None)),
        Arc::new(SplitAndMergePlannerAdapter::new(vec![2000])),
        1,
        true,
        0,
        1,
        0,
        metrics,
        1,
        1,
    )
    .unwrap();

    let m1 = block_meta_from_tsdb_dir(&prepare.join(id1.to_string())).unwrap();
    let m2 = block_meta_from_tsdb_dir(&prepare.join(id2.to_string())).unwrap();
    let mut job = Job::new("tenant-a", "g", BTreeMap::new(), 0, false, 0, "");
    job.append_meta(m1).unwrap();
    job.append_meta(m2).unwrap();
    let (compacted, new_ids) = compactor.run_compaction_job(&job).await.unwrap();
    assert!(compacted);
    assert_eq!(new_ids.len(), 1);

    let delay_mf = comp_reg
        .gather()
        .into_iter()
        .find(|mf| mf.get_name() == "cortex_compactor_block_compaction_delay_seconds")
        .expect("cortex_compactor_block_compaction_delay_seconds must be observed");
    let level1 = delay_mf
        .get_metric()
        .iter()
        .find(|m| {
            m.get_label()
                .iter()
                .any(|lp| lp.get_name() == "level" && lp.get_value() == "1")
        })
        .expect("expected level=1 observation");
    let hist = level1.get_histogram();
    assert_eq!(hist.get_sample_count(), 2);
    let expected_delay_bounds = vec![
        60.0, 300.0, 600.0, 1800.0, 3600.0, 7200.0, 10800.0, 14400.0, 18000.0, 36000.0, 72000.0,
    ];
    let delay_bounds: Vec<f64> = hist
        .get_bucket()
        .iter()
        .map(|b| b.get_upper_bound())
        .filter(|b| b.is_finite())
        .collect();
    assert_eq!(delay_bounds, expected_delay_bounds);
    let bucket_count = |le: f64| -> u64 {
        hist.get_bucket()
            .iter()
            .find(|b| (b.get_upper_bound() - le).abs() < f64::EPSILON)
            .expect("bucket exists")
            .get_cumulative_count()
    };
    assert_eq!(bucket_count(60.0), 0, "neither block has delay <= 60s");
    assert_eq!(bucket_count(300.0), 1, "120s-old block must land in <=300s");
    assert_eq!(bucket_count(1800.0), 1, "2000s-old block must exceed 1800s");
    assert_eq!(bucket_count(3600.0), 2, "both blocks must land in <=3600s");

    // Verify GC duration histogram exports all 16 exact finite upstream buckets.
    let bkt_dir = dir.path().join("gc-bucket");
    std::fs::create_dir_all(&bkt_dir).unwrap();
    let root_bucket = fs_bucket(&bkt_dir);
    let tenant_bucket = root_bucket.for_user("tenant-gc");
    let gc_id = write_level1_block(&prepare, 0, 1000);
    let gc_bdir = prepare.join(gc_id.to_string());
    let gc_meta = block_meta_from_tsdb_dir(&gc_bdir).unwrap();
    upload_block_dir(&tenant_bucket, &gc_bdir, &gc_meta, &ServiceContext::background())
        .await
        .unwrap();

    let cfg = Config {
        data_dir: dir.path().join("gc-data").to_string_lossy().into_owned(),
        first_level_compaction_wait_period: GoDuration::from_millis(0),
        block_ranges: DurationList(vec![GoDuration::from_secs(7200)]),
        ..Default::default()
    };
    let gc_reg = Arc::new(Registry::new());
    let deps = MultitenantCompactorDeps::new(
        fs_bucket(&bkt_dir),
        Arc::new(StaticMultitenantConfigProvider::default()),
    );
    let mc = MultitenantCompactor::new(cfg, Arc::clone(&gc_reg), deps).unwrap();
    mc.compact_user("tenant-gc").await.unwrap();

    let families = gc_reg.gather();
    let gc_total = families
        .iter()
        .find(|mf| mf.get_name() == "cortex_compactor_garbage_collection_total")
        .expect("cortex_compactor_garbage_collection_total missing");
    assert!(gc_total.get_metric()[0].get_counter().get_value() >= 1.0);

    let gc_dur = families
        .iter()
        .find(|mf| mf.get_name() == "cortex_compactor_garbage_collection_duration_seconds")
        .expect("cortex_compactor_garbage_collection_duration_seconds missing");
    let gc_hist = gc_dur.get_metric()[0].get_histogram();
    assert!(gc_hist.get_sample_count() >= 1);
    let expected_gc_bounds = vec![
        0.01, 0.1, 0.3, 0.6, 1.0, 3.0, 6.0, 9.0, 20.0, 30.0, 60.0, 90.0, 120.0, 240.0, 360.0,
        720.0,
    ];
    let gc_bounds: Vec<f64> = gc_hist
        .get_bucket()
        .iter()
        .map(|b| b.get_upper_bound())
        .filter(|b| b.is_finite())
        .collect();
    assert_eq!(gc_bounds, expected_gc_bounds);
}

//! Regression tests for compactor conformance fixes (hunt-sg-compactor, hunt-live-twin-attacker).

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

use mimir_common::services::{Service, ServiceContext};
use mimir_compactor::blocks_cleaner::{
    deletion_delay_elapsed, BlocksCleaner, BlocksCleanerConfig, OwnedUsers,
    StaticCleanerConfigProvider,
};
use mimir_compactor::bucket_compactor::{
    delete_all, BlocksCompactor, BucketCompactor, BucketCompactorMetrics, CompactorError, Grouper,
    MetaSyncer, Planner, ShardAwareDeduplicateFilter, SplitAndMergePlannerAdapter, TsdbCompactor,
};
use mimir_compactor::compactor::{
    to_basic_lifecycler_config, CompactorOps, MultitenantCompactor, MultitenantCompactorDeps,
    StaticMultitenantConfigProvider, TenantSseConfigProvider,
};
use mimir_compactor::config::{Config, DurationList, RingConfig};
use mimir_compactor::http::{
    compactor_http_routes, format_rfc3339_nano_in, CompactorHttpState, CompactorRingStatus,
};
use mimir_compactor::job::Job;
use mimir_compactor::job_wait_period_filter::{
    block_wait_period_elapsed_ns, BlockAttributesProvider,
};
use mimir_compactor::split_merge_compactor::split_and_merge_compactor_factory;
use mimir_compactor::split_merge_grouper::StaticConfigProvider;
use mimir_config::GoDuration;
use mimir_storage::shipper::{BlockMeta, BlockMetaCompaction, ThanosMeta};
use mimir_storage::tsdb_blocks::block::fetcher::{MetaFetcher, MetadataFilter};
use mimir_storage::tsdb_blocks::bucketindex::read_index;
use mimir_storage::{BucketClient, BucketError, ObjectAttributes};
use mimir_tsdb::block::BlockMetaCompaction as TsdbCompaction;
use mimir_tsdb::chunkenc::{EncodedChunk, Encoding, XorChunk};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::compact::{write_block_from_series, CompactionSeries};
use mimir_tsdb::labels::Labels;
use prometheus::{Counter, Registry};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tower::ServiceExt;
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

fn test_metrics() -> BucketCompactorMetrics {
    BucketCompactorMetrics::new(Counter::new("marked", "marked").unwrap(), None)
}

fn test_syncer(bucket: BucketClient, dir: &Path) -> MetaSyncer {
    let dedup = Arc::new(ShardAwareDeduplicateFilter::new());
    let filters: Vec<Arc<dyn MetadataFilter>> = vec![dedup.clone()];
    let fetcher = MetaFetcher::new(
        bucket.clone(),
        4,
        dir.join("meta-syncer"),
        None,
        filters,
        Default::default(),
    )
    .unwrap();
    MetaSyncer::new(
        bucket,
        fetcher,
        dedup,
        Counter::new("marked", "marked").unwrap(),
    )
}

fn meta(id: Ulid, min_time: i64, max_time: i64) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats: Default::default(),
        compaction: BlockMetaCompaction {
            level: 1,
            sources: vec![id],
            ..Default::default()
        },
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta::default(),
    }
}

// P0-1: Go RingConfig.ToBasicLifecyclerConfig.
#[test]
fn lifecycler_config_resolves_address_and_port_like_go() {
    let mut cfg = RingConfig::default();
    cfg.common.instance_addr = "1.2.3.4".into();
    cfg.listen_port = 9095;
    assert_eq!(
        to_basic_lifecycler_config(&cfg).unwrap().addr,
        "1.2.3.4:9095"
    );

    cfg.common.instance_port = 1234;
    assert_eq!(
        to_basic_lifecycler_config(&cfg).unwrap().addr,
        "1.2.3.4:1234"
    );

    cfg.common.instance_addr = "::1".into();
    assert_eq!(to_basic_lifecycler_config(&cfg).unwrap().addr, "[::1]:1234");

    cfg.common.instance_addr = String::new();
    cfg.common.instance_interface_names = vec!["no-such-interface0".into()];
    assert!(to_basic_lifecycler_config(&cfg).is_err());
}

#[tokio::test]
async fn compactor_start_fails_when_instance_addr_cannot_be_resolved() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config {
        data_dir: dir.path().join("data").to_string_lossy().into_owned(),
        ..Config::default()
    };
    cfg.sharding_ring.common.instance_addr = String::new();
    cfg.sharding_ring.common.instance_interface_names = vec!["no-such-interface0".into()];
    let deps = MultitenantCompactorDeps::new(
        BucketClient::new_in_memory("test"),
        Arc::new(StaticMultitenantConfigProvider::default()),
    );
    let c = MultitenantCompactor::new(cfg, Arc::new(Registry::new()), deps).unwrap();
    let svc = c.service();
    let _ = svc.start_async(ServiceContext::background()).await;
    let err = svc
        .await_running_ctx(ServiceContext::background())
        .await
        .unwrap_err();
    let msg = format!("{err:?} {:?}", svc.failure_case());
    assert!(
        msg.contains("failed to build compactors' lifecycler config"),
        "{msg}"
    );
}

// B1 + B3: global deletion marks after a merge, picked up by the bucket index; no thanos.version.
#[tokio::test]
async fn merge_writes_global_deletion_marks_and_omits_thanos_version() {
    let dir = tempfile::tempdir().unwrap();
    let root = BucketClient::new_filesystem(dir.path().join("bucket")).unwrap();
    let user_bucket = root.for_user("user-1");
    let prepare = tempfile::tempdir().unwrap();
    let mut sources = Vec::new();
    for (mint, maxt) in [(0, 1000), (1000, 2000)] {
        let id = write_level1_block(prepare.path(), mint, maxt);
        mimir_storage::shipper::upload_block(
            &user_bucket,
            &prepare.path().join(id.to_string()),
            None,
        )
        .await
        .unwrap();
        sources.push(id);
    }

    let cfg = Config {
        block_ranges: DurationList(vec![
            GoDuration::from_millis(1000),
            GoDuration::from_millis(3000),
        ]),
        ..Config::default()
    };
    let grouper = mimir_compactor::split_merge_compactor::split_and_merge_grouper_adapter(
        "user-1",
        &cfg,
        StaticConfigProvider::default(),
    );
    let compactor = BucketCompactor::new(
        dir.path().join("compact"),
        user_bucket.clone(),
        Arc::new(TsdbCompactor::new(vec![1000, 3000], Encoding::Xor, None)),
        Arc::new(SplitAndMergePlannerAdapter::new(vec![1000, 3000])),
        1,
        true,
        0,
        4,
        0,
        test_metrics(),
        0,
        1,
    )
    .unwrap()
    .with_grouper(grouper);
    let syncer = test_syncer(user_bucket.clone(), dir.path());
    compactor.compact(&syncer, Duration::ZERO).await.unwrap();

    for id in &sources {
        assert!(user_bucket
            .exists(&format!("{id}/deletion-mark.json"))
            .await
            .unwrap());
        assert!(
            user_bucket
                .exists(&format!("markers/{id}-deletion-mark.json"))
                .await
                .unwrap(),
            "global deletion mark missing for {id}"
        );
    }

    let mut merged = None;
    for name in user_bucket.iter_dir("").await.unwrap() {
        if let Ok(id) = Ulid::from_string(name.trim_end_matches('/')) {
            if !sources.contains(&id) {
                merged = Some(id);
            }
        }
    }
    let merged = merged.expect("merged block uploaded");
    let raw: serde_json::Value = serde_json::from_slice(
        &user_bucket
            .download(&format!("{merged}/meta.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(raw["thanos"].get("version").is_none(), "{raw}");

    let mut cleaner = BlocksCleaner::new(
        BlocksCleanerConfig {
            deletion_delay: Duration::from_secs(12 * 3600),
            ..BlocksCleanerConfig::default()
        },
        root.clone(),
        Arc::new(|_| Ok(true)),
        Arc::new(StaticCleanerConfigProvider::default()),
        None,
    );
    cleaner.run_cleanup().await.unwrap();
    let idx = read_index(&root, "user-1").await.unwrap();
    let mut marked: Vec<Ulid> = idx.block_deletion_marks.iter().map(|m| m.id).collect();
    marked.sort();
    let mut expected = sources.clone();
    expected.sort();
    assert_eq!(marked, expected);
}

// Go block.Delete through BucketWithGlobalMarkers deletes the global markers too.
#[tokio::test]
async fn delete_block_removes_global_markers() {
    let bucket = BucketClient::new_in_memory("test");
    let id = Ulid::new();
    mimir_compactor::global_markers::mark_for_deletion(&bucket, id, "x", None)
        .await
        .unwrap();
    mimir_compactor::global_markers::mark_for_no_compact(
        &bucket,
        id,
        mimir_storage::shipper::NoCompactReason::Manual,
        "x",
        &[],
    )
    .await
    .unwrap();
    bucket
        .upload(&format!("{id}/meta.json"), "{}")
        .await
        .unwrap();
    bucket.upload(&format!("{id}/index"), "i").await.unwrap();
    assert!(bucket
        .exists(&format!("markers/{id}-no-compact-mark.json"))
        .await
        .unwrap());
    mimir_compactor::global_markers::delete_block(&bucket, id)
        .await
        .unwrap();
    assert!(bucket.list_all("").await.unwrap().is_empty());
}

struct StaticJobsGrouper(Vec<Job>);

#[async_trait::async_trait]
impl Grouper for StaticJobsGrouper {
    async fn groups(
        &self,
        _: &BTreeMap<Ulid, BlockMeta>,
    ) -> mimir_compactor::bucket_compactor::Result<Vec<Job>> {
        Ok(self.0.clone())
    }
}

struct FailingGrouper;

#[async_trait::async_trait]
impl Grouper for FailingGrouper {
    async fn groups(
        &self,
        _: &BTreeMap<Ulid, BlockMeta>,
    ) -> mimir_compactor::bucket_compactor::Result<Vec<Job>> {
        Err(CompactorError::other("grouping failed"))
    }
}

#[derive(Default)]
struct SlowPlanner {
    sleep: Duration,
    running: AtomicUsize,
    max_running: AtomicUsize,
    calls: Mutex<Vec<Ulid>>,
}

#[async_trait::async_trait]
impl Planner for SlowPlanner {
    async fn plan(
        &self,
        metas: &[BlockMeta],
    ) -> mimir_compactor::bucket_compactor::Result<Vec<BlockMeta>> {
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_running.fetch_max(now, Ordering::SeqCst);
        self.calls.lock().unwrap().push(metas[0].ulid);
        tokio::time::sleep(self.sleep).await;
        self.running.fetch_sub(1, Ordering::SeqCst);
        Ok(Vec::new())
    }
}

fn jobs(n: usize) -> Vec<Job> {
    (0..n)
        .map(|i| {
            let mut job = Job::new(
                "user-1",
                format!("job-{i}"),
                BTreeMap::new(),
                0,
                false,
                0,
                "",
            );
            job.append_meta(meta(Ulid::from_parts(i as u64 + 1, 0), 0, 1000))
                .unwrap();
            job
        })
        .collect()
}

fn planner_compactor(
    dir: &Path,
    concurrency: usize,
    planner: Arc<SlowPlanner>,
    grouper: Arc<dyn Grouper>,
) -> BucketCompactor {
    BucketCompactor::new(
        dir.join("compact"),
        BucketClient::new_in_memory("test"),
        Arc::new(TsdbCompactor::new(vec![1000], Encoding::Xor, None)),
        planner,
        concurrency,
        true,
        0,
        1,
        0,
        test_metrics(),
        0,
        1,
    )
    .unwrap()
    .with_grouper(grouper)
}

// P1-9: compaction_concurrency workers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compaction_runs_jobs_with_configured_concurrency() {
    let dir = tempfile::tempdir().unwrap();
    let planner = Arc::new(SlowPlanner {
        sleep: Duration::from_millis(150),
        ..Default::default()
    });
    let c = planner_compactor(
        dir.path(),
        3,
        planner.clone(),
        Arc::new(StaticJobsGrouper(jobs(6))),
    );
    let syncer = test_syncer(c.bucket.clone(), dir.path());
    let start = Instant::now();
    c.compact(&syncer, Duration::ZERO).await.unwrap();
    assert_eq!(planner.calls.lock().unwrap().len(), 6);
    assert_eq!(planner.max_running.load(Ordering::SeqCst), 3);
    assert!(start.elapsed() < Duration::from_millis(6 * 150));
}

// P1-9: ownership is re-checked right before running each job.
#[tokio::test]
async fn compaction_rechecks_job_ownership_before_running() {
    let dir = tempfile::tempdir().unwrap();
    let planner = Arc::new(SlowPlanner::default());
    let checks: Arc<Mutex<HashMap<String, usize>>> = Arc::default();
    let checks_c = checks.clone();
    let c = planner_compactor(
        dir.path(),
        1,
        planner.clone(),
        Arc::new(StaticJobsGrouper(jobs(2))),
    )
    .with_own_job(move |job| {
        let mut checks = checks_c.lock().unwrap();
        let n = checks.entry(job.key().to_string()).or_default();
        *n += 1;
        // Owned during planning, lost by job-1 before it runs.
        Ok(!(job.key() == "job-1" && *n > 1))
    });
    let syncer = test_syncer(c.bucket.clone(), dir.path());
    c.compact(&syncer, Duration::ZERO).await.unwrap();
    assert_eq!(*planner.calls.lock().unwrap(), vec![Ulid::from_parts(1, 0)]);
    assert_eq!(checks.lock().unwrap()["job-1"], 2);
}

// P1-8: no new job starts once max_compaction_time has elapsed.
#[tokio::test]
async fn compaction_stops_starting_jobs_after_max_compaction_time() {
    let dir = tempfile::tempdir().unwrap();
    let planner = Arc::new(SlowPlanner {
        sleep: Duration::from_millis(300),
        ..Default::default()
    });
    let c = planner_compactor(
        dir.path(),
        1,
        planner.clone(),
        Arc::new(StaticJobsGrouper(jobs(5))),
    );
    let syncer = test_syncer(c.bucket.clone(), dir.path());
    c.compact(&syncer, Duration::from_millis(50)).await.unwrap();
    assert_eq!(planner.calls.lock().unwrap().len(), 1);

    let planner = Arc::new(SlowPlanner::default());
    let c = planner_compactor(
        dir.path(),
        1,
        planner.clone(),
        Arc::new(StaticJobsGrouper(jobs(5))),
    );
    c.compact(&syncer, Duration::ZERO).await.unwrap();
    assert_eq!(planner.calls.lock().unwrap().len(), 5);
}

// An already expired tenant deadline must not admit a job just because a worker is idle.
#[tokio::test]
async fn expired_compaction_deadline_admits_no_job_to_an_idle_worker() {
    let dir = tempfile::tempdir().unwrap();
    let planner = Arc::new(SlowPlanner::default());
    let c = planner_compactor(
        dir.path(),
        1,
        planner.clone(),
        Arc::new(StaticJobsGrouper(jobs(5))),
    );
    let syncer = test_syncer(c.bucket.clone(), dir.path());
    let expired = tokio::time::Instant::now() - Duration::from_secs(1);
    let (rerun, deadline) = c
        .compact_once_with_deadline_and_cancel(
            &syncer,
            Duration::from_secs(3600),
            Some(expired),
            &mimir_common::services::ServiceContext::background(),
        )
        .await
        .unwrap();
    assert!(!rerun);
    assert_eq!(deadline, Some(expired));
    assert!(planner.calls.lock().unwrap().is_empty());
}

// P2-9: max time delta histogram, DeleteAll with ignore dirs, compact dir kept on error.
#[tokio::test]
async fn compact_once_observes_max_time_delta_and_cleans_compact_dir() {
    let dir = tempfile::tempdir().unwrap();
    let planner = Arc::new(SlowPlanner::default());
    let c = planner_compactor(dir.path(), 1, planner, Arc::new(StaticJobsGrouper(jobs(3))));
    let stale = dir.path().join("compact/stale-job/01ABC");
    std::fs::create_dir_all(&stale).unwrap();
    let syncer = test_syncer(c.bucket.clone(), dir.path());
    c.compact_once(&syncer).await.unwrap();
    assert_eq!(c.metrics.blocks_max_time_delta.get_sample_count(), 3);
    assert!(!dir.path().join("compact/stale-job").exists());

    let failing = planner_compactor(
        dir.path(),
        1,
        Arc::new(SlowPlanner::default()),
        Arc::new(FailingGrouper),
    );
    std::fs::create_dir_all(dir.path().join("compact/keep")).unwrap();
    assert!(failing.compact(&syncer, Duration::ZERO).await.is_err());
    assert!(dir.path().join("compact/keep").exists());
}

#[test]
fn delete_all_keeps_ignored_nested_dirs() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::create_dir_all(d.join("job-a/01A")).unwrap();
    std::fs::create_dir_all(d.join("job-a/other")).unwrap();
    std::fs::create_dir_all(d.join("job-b/01B")).unwrap();
    std::fs::create_dir_all(d.join("job-c")).unwrap();
    std::fs::write(d.join("file"), "x").unwrap();
    std::fs::write(d.join("job-a/01A/chunk"), "x").unwrap();
    delete_all(d, &["job-a/01A".to_string(), "job-c".to_string()]).unwrap();
    assert!(d.join("job-a/01A/chunk").exists());
    assert!(!d.join("job-a/other").exists());
    assert!(!d.join("job-b").exists());
    assert!(d.join("job-c").exists());
    assert!(!d.join("file").exists());
    delete_all(&d.join("missing"), &[]).unwrap();
}

#[test]
fn out_of_space_is_detected_through_wrapping() {
    let enospc = CompactorError::Io(std::io::Error::from_raw_os_error(28));
    assert!(enospc.is_out_of_space());
    let wrapped = CompactorError::Group {
        key: "k".into(),
        source: Box::new(enospc),
    };
    assert!(wrapped.is_out_of_space());
    assert!(wrapped.to_string().starts_with("group k: "));
    assert!(!CompactorError::other("boom").is_out_of_space());
}

struct OpsFn {
    calls: Arc<AtomicUsize>,
    err: fn() -> CompactorError,
}

#[async_trait::async_trait]
impl CompactorOps for OpsFn {
    async fn compact_user(&self, _: &str) -> Result<(), CompactorError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err((self.err)())
    }
}

async fn compactor_with_ops(
    cfg: Config,
    err: fn() -> CompactorError,
) -> (Arc<MultitenantCompactor>, Arc<AtomicUsize>) {
    let bucket = BucketClient::new_in_memory("test");
    bucket
        .upload("user-1/01AAAAAAAAAAAAAAAAAAAAAAAA/meta.json", "{}")
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut deps =
        MultitenantCompactorDeps::new(bucket, Arc::new(StaticMultitenantConfigProvider::default()));
    deps.compactors = Some(Arc::new(OpsFn {
        calls: calls.clone(),
        err,
    }));
    (
        MultitenantCompactor::new(cfg, Arc::new(Registry::new()), deps).unwrap(),
        calls,
    )
}

// P2-5: dskit backoff with MaxRetries=compaction_retries.
#[tokio::test]
async fn compact_user_retries_with_dskit_backoff() {
    let cfg = Config {
        compaction_retries: 3,
        retry_min_backoff: GoDuration::from_millis(40),
        retry_max_backoff: GoDuration::from_millis(80),
        ..Config::default()
    };
    let (c, calls) = compactor_with_ops(cfg, || CompactorError::other("injected")).await;
    let start = Instant::now();
    c.compact_users().await;
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    // dskit NextDelay: both waits are drawn from [min, 2*min) capped at max, so >= 2*min.
    assert!(
        start.elapsed() >= Duration::from_millis(80),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(c.metrics.runs_failed.get(), 1.0);
}

// P2-9: cortex_compactor_disk_out_of_space_errors_total (a gauge in Go) on ENOSPC.
#[tokio::test]
async fn compaction_out_of_space_increments_metric() {
    let cfg = Config {
        compaction_retries: 1,
        ..Config::default()
    };
    let (c, _) = compactor_with_ops(cfg, || {
        CompactorError::Io(std::io::Error::from_raw_os_error(28))
    })
    .await;
    c.compact_users().await;
    assert_eq!(c.metrics.disk_out_of_space_errors.get(), 1.0);
    let family = c
        .registry
        .gather()
        .into_iter()
        .find(|f| f.get_name() == "cortex_compactor_disk_out_of_space_errors_total")
        .unwrap();
    assert_eq!(
        family.get_field_type(),
        prometheus::proto::MetricType::GAUGE
    );
}

// P1-10: TSDB compactor metrics on the main registry, built once.
#[tokio::test]
async fn tsdb_compactor_metrics_are_registered_on_main_registry() {
    let registry = Arc::new(Registry::new());
    let deps = MultitenantCompactorDeps::new(
        BucketClient::new_in_memory("test"),
        Arc::new(StaticMultitenantConfigProvider::default()),
    );
    let _c = MultitenantCompactor::new(Config::default(), registry.clone(), deps).unwrap();
    let names: Vec<String> = registry
        .gather()
        .iter()
        .map(|f| f.get_name().to_string())
        .collect();
    for name in [
        "prometheus_tsdb_compactions_total",
        "prometheus_tsdb_compaction_duration_seconds",
        "prometheus_tsdb_compaction_chunk_size_bytes",
        "prometheus_tsdb_compaction_chunk_samples",
        "prometheus_tsdb_compaction_chunk_range_seconds",
        "prometheus_tsdb_compaction_populating_block",
        "prometheus_tsdb_vertical_compactions_total",
    ] {
        assert!(names.iter().any(|n| n == name), "missing {name}: {names:?}");
    }
}

#[tokio::test]
async fn tsdb_compactor_counts_compaction_runs() {
    let reg = Registry::new();
    let cfg = Config {
        block_ranges: DurationList(vec![
            GoDuration::from_millis(1000),
            GoDuration::from_millis(3000),
        ]),
        max_closing_blocks_concurrency: 3,
        symbols_flushers_concurrency: 2,
        ..Config::default()
    };
    let (provider, _) =
        split_and_merge_compactor_factory(&cfg, &StaticConfigProvider::default(), Some(&reg))
            .unwrap();
    let compactor = provider.for_user("user-1", None);
    let opts = compactor.concurrency_options();
    assert_eq!(
        (opts.max_closing_blocks, opts.symbols_flushers_count),
        (3, 2)
    );
    let dir = tempfile::tempdir().unwrap();
    let a = write_level1_block(dir.path(), 0, 1000);
    let b = write_level1_block(dir.path(), 1000, 2000);
    let out = tempfile::tempdir().unwrap();
    compactor
        .compact(
            out.path(),
            &[
                dir.path().join(a.to_string()),
                dir.path().join(b.to_string()),
            ],
            &[],
        )
        .await
        .unwrap();
    let ran = reg
        .gather()
        .into_iter()
        .find(|f| f.get_name() == "prometheus_tsdb_compactions_total")
        .unwrap();
    assert_eq!(ran.get_metric()[0].get_counter().get_value(), 1.0);
}

struct MethodEcho;

#[async_trait::async_trait]
impl CompactorRingStatus for MethodEcho {
    fn render(&self) -> String {
        String::new()
    }

    async fn serve(&self, req: axum::extract::Request) -> axum::response::Response {
        use axum::response::IntoResponse;
        req.method().to_string().into_response()
    }
}

// P1-11: /compactor/ring accepts GET and POST and hands the real request to the ring handler.
#[tokio::test]
async fn ring_route_serves_get_and_post_with_request() {
    let mut state = CompactorHttpState::new(
        BucketClient::new_in_memory("test"),
        Arc::new(StaticConfigProvider::default()),
        vec![Duration::from_secs(7200)],
        false,
    );
    state.ring = Some(Arc::new(MethodEcho));
    let app = compactor_http_routes().with_state(Arc::new(state));
    for method in ["GET", "POST"] {
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method(method)
                    .uri("/compactor/ring")
                    .body(axum::body::Body::from("forget=x"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body, method.as_bytes());
    }
}

#[tokio::test]
async fn compactor_ring_handler_reports_not_running_and_serves_ring() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config {
        data_dir: dir.path().join("data").to_string_lossy().into_owned(),
        ..Config::default()
    };
    cfg.sharding_ring.common.instance_id = "compactor-1".into();
    cfg.sharding_ring.common.instance_addr = "1.2.3.4".into();
    cfg.sharding_ring.listen_port = 9095;
    let deps = MultitenantCompactorDeps::new(
        BucketClient::new_in_memory("test"),
        Arc::new(StaticMultitenantConfigProvider::default()),
    );
    let c = MultitenantCompactor::new(cfg, Arc::new(Registry::new()), deps).unwrap();
    let get = |accept: &str| {
        axum::http::Request::builder()
            .method("GET")
            .uri("/compactor/ring")
            .header("Accept", accept)
            .body(axum::body::Body::empty())
            .unwrap()
    };
    let resp = c.ring_handler(get("text/html")).await;
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("<p>Compactor is not running yet.</p>"));

    let svc = c.service();
    svc.start_async(ServiceContext::background()).await.unwrap();
    svc.await_running_ctx(ServiceContext::background())
        .await
        .unwrap();
    assert_eq!(c.ring_lifecycler_addr().as_deref(), Some("1.2.3.4:9095"));

    let resp = c.ring_handler(get("application/json")).await;
    assert_eq!(resp.status(), 200);
    let ct = resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(ct.contains("application/json"), "{ct}");
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("compactor-1"));

    let post = axum::http::Request::builder()
        .method("POST")
        .uri("/compactor/ring")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(axum::body::Body::from("forget=compactor-2"))
        .unwrap();
    assert_eq!(c.ring_handler(post).await.status(), 302);

    let _ = mimir_common::services::stop_and_await_terminated(
        ServiceContext::background(),
        svc.as_ref(),
    )
    .await;
}

// P2-10 / B4: Go time.Time JSON (RFC3339Nano).
#[test]
fn tenants_now_uses_rfc3339_nano() {
    use chrono::TimeZone;
    let t = chrono::Utc
        .timestamp_opt(1_797_099_215, 698_286_196)
        .unwrap();
    assert_eq!(format_rfc3339_nano_in(&t), "2026-12-12T18:13:35.698286196Z");
    let t = chrono::Utc
        .timestamp_opt(1_797_099_215, 500_000_000)
        .unwrap();
    assert_eq!(format_rfc3339_nano_in(&t), "2026-12-12T18:13:35.5Z");
    let t = chrono::Utc.timestamp_opt(1_797_099_215, 0).unwrap();
    assert_eq!(format_rfc3339_nano_in(&t), "2026-12-12T18:13:35Z");
    let t = chrono::FixedOffset::east_opt(3600)
        .unwrap()
        .timestamp_opt(1_797_099_215, 10)
        .unwrap();
    assert_eq!(
        format_rfc3339_nano_in(&t),
        "2026-12-12T19:13:35.00000001+01:00"
    );
}

// P2-11: Go's strict, nanosecond comparisons.
#[test]
fn deletion_delay_is_strictly_greater_at_nanosecond_precision() {
    let delay = Duration::from_secs(3600);
    let marked = 1_000_000;
    let at = |extra: Duration| UNIX_EPOCH + Duration::from_secs(marked as u64) + extra;
    assert!(!deletion_delay_elapsed(at(delay), marked, delay));
    assert!(deletion_delay_elapsed(
        at(delay + Duration::from_millis(1)),
        marked,
        delay
    ));
    assert!(!deletion_delay_elapsed(
        at(delay - Duration::from_millis(500)),
        marked,
        delay
    ));
}

struct Attrs(i64);

#[async_trait::async_trait]
impl BlockAttributesProvider for Attrs {
    async fn attributes(&self, _: &str) -> Result<ObjectAttributes, BucketError> {
        Ok(ObjectAttributes {
            size: 1,
            last_modified_unix_secs: self.0,
            last_modified_subsec_nanos: 0,
            version: None,
        })
    }
}

#[tokio::test]
async fn wait_period_compares_at_nanosecond_precision() {
    let s = 1_000_000_000i64;
    // now = 100.7s, wait = 10s -> threshold = 90.7s.
    let now_ns = 100 * s + 700_000_000;
    let mut m = meta(Ulid::new(), 0, 90_500);
    let wait = 10 * s;
    // Go: max time 90.5s is not after 90.7s, last modified 90s is not after 90.7s.
    assert!(
        block_wait_period_elapsed_ns(&m, wait, 0, now_ns, true, &Attrs(90))
            .await
            .unwrap()
    );
    m.max_time = 90_701;
    assert!(
        !block_wait_period_elapsed_ns(&m, wait, 0, now_ns, true, &Attrs(90))
            .await
            .unwrap()
    );
    m.max_time = 0;
    assert!(
        !block_wait_period_elapsed_ns(&m, wait, 0, now_ns, true, &Attrs(91))
            .await
            .unwrap()
    );
}

// P2-6: retention deletion-mark details use Go's %v duration.
#[tokio::test]
async fn retention_mark_details_use_go_duration_format() {
    let bucket = BucketClient::new_in_memory("test");
    let id = Ulid::new();
    let cleaner = BlocksCleaner::new(
        BlocksCleanerConfig::default(),
        bucket.clone(),
        Arc::new(|_| Ok(true)),
        Arc::new(StaticCleanerConfigProvider::default()),
        None,
    );
    let mut idx = mimir_storage::tsdb_blocks::bucketindex::Index::default();
    idx.blocks
        .push(mimir_storage::tsdb_blocks::bucketindex::Block {
            id,
            min_time: 0,
            max_time: 1000,
            ..Default::default()
        });
    let user_bucket = bucket.for_user("user-1");
    cleaner
        .apply_user_retention_period(
            &idx,
            Duration::from_secs(7 * 24 * 3600),
            &user_bucket,
            "user-1",
        )
        .await;
    let mark: serde_json::Value = serde_json::from_slice(
        &user_bucket
            .download(&format!("{id}/deletion-mark.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(mark["details"], "block exceeding retention of 168h0m0s");
    assert!(user_bucket
        .exists(&format!("markers/{id}-deletion-mark.json"))
        .await
        .unwrap());
}

// P2-7: cleanUsers returns every tenant failure as a dskit multierror.
#[tokio::test]
async fn clean_users_returns_multierror() {
    let bucket = BucketClient::new_in_memory("test");
    for user in ["user-1", "user-2"] {
        bucket
            .upload(&format!("{user}/{}/meta.json", Ulid::new()), "{}")
            .await
            .unwrap();
        mimir_storage::write_tenant_deletion_mark(
            &bucket,
            user,
            &mimir_storage::TenantDeletionMark::now(),
        )
        .await
        .unwrap();
    }
    let mut cleaner = BlocksCleaner::new(
        BlocksCleanerConfig::default(),
        bucket,
        Arc::new(|_| Ok(true)),
        Arc::new(StaticCleanerConfigProvider::default()),
        None,
    );
    cleaner.delete_failure = Arc::new(|_| true);
    let users = OwnedUsers {
        all: vec!["user-1".into(), "user-2".into()],
        deleted: ["user-1".to_string(), "user-2".to_string()]
            .into_iter()
            .collect(),
    };
    let err = cleaner.clean_users(&users).await.unwrap_err();
    assert!(
        err.starts_with("2 errors: failed to delete user user-"),
        "{err}"
    );
}

// #04: bucket-index and marker uploads carry the tenant's SSE-KMS settings.
#[derive(Default)]
struct FakeS3State {
    objects: BTreeMap<String, Vec<u8>>,
    puts: Vec<(String, HashMap<String, String>)>,
}

fn pct_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(v) =
                u8::from_str_radix(std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("zz"), 16)
            {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(if b[i] == b'+' { b' ' } else { b[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn decode_aws_chunked(body: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < body.len() {
        let Some(rel) = body[i..].windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        let line_end = rel + i;
        let header = std::str::from_utf8(&body[i..line_end]).unwrap_or("0");
        let size = usize::from_str_radix(header.split(';').next().unwrap_or("0"), 16).unwrap_or(0);
        let start = line_end + 2;
        out.extend_from_slice(&body[start..(start + size).min(body.len())]);
        i = start + size + 2;
        if size == 0 {
            break;
        }
    }
    out
}

fn s3_response(
    state: &mut FakeS3State,
    method: &str,
    target: &str,
    headers: &HashMap<String, String>,
    body: Vec<u8>,
) -> Vec<u8> {
    let resp = |status: u16, extra: &str, body: &[u8]| {
        let mut r = format!(
            "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n{extra}\r\n",
            body.len()
        )
        .into_bytes();
        r.extend_from_slice(body);
        r
    };
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let q: HashMap<String, String> = query
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            (k.to_string(), pct_decode(v))
        })
        .collect();
    let mut segs = path.trim_start_matches('/').splitn(2, '/');
    let _bucket = segs.next();
    let key = pct_decode(segs.next().unwrap_or(""));
    let lm = "Last-Modified: Mon, 02 Jan 2006 15:04:05 GMT\r\n";
    let not_found = b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message><Key>k</Key></Error>";
    match method {
        "GET" if q.contains_key("location") => resp(200, "", b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<LocationConstraint xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">test</LocationConstraint>"),
        "GET" if key.is_empty() => {
            let prefix = q.get("prefix").cloned().unwrap_or_default();
            let delimiter = q.get("delimiter").cloned().unwrap_or_default();
            let mut contents = String::new();
            let mut prefixes = std::collections::BTreeSet::new();
            for k in state.objects.keys().filter(|k| k.starts_with(&prefix)) {
                let rest = &k[prefix.len()..];
                if !delimiter.is_empty() {
                    if let Some(i) = rest.find(&delimiter) {
                        prefixes.insert(format!("{prefix}{}", &rest[..i + 1]));
                        continue;
                    }
                }
                contents.push_str(&format!("<Contents><Key>{k}</Key><LastModified>2006-01-02T15:04:05.000Z</LastModified><Size>1</Size></Contents>"));
            }
            let cps: String = prefixes.iter().map(|p| format!("<CommonPrefixes><Prefix>{p}</Prefix></CommonPrefixes>")).collect();
            resp(200, "", format!("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>b</Name><Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>{contents}{cps}</ListBucketResult>").as_bytes())
        }
        "PUT" => {
            let body = if headers.get("x-amz-content-sha256").is_some_and(|v| v.starts_with("STREAMING-")) {
                decode_aws_chunked(&body)
            } else {
                body
            };
            state.puts.push((key.clone(), headers.clone()));
            state.objects.insert(key, body);
            resp(200, "ETag: \"x\"\r\n", b"")
        }
        "DELETE" => {
            state.objects.remove(&key);
            resp(204, "", b"")
        }
        "HEAD" => match state.objects.get(&key) {
            Some(o) => format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n{lm}ETag: \"x\"\r\n\r\n", o.len()).into_bytes(),
            None => b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_vec(),
        },
        "GET" => match state.objects.get(&key) {
            Some(o) => resp(200, lm, &o.clone()),
            None => resp(404, "", not_found),
        },
        _ => resp(400, "", b""),
    }
}

async fn fake_s3(state: Arc<Mutex<FakeS3State>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let state = state.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 8192];
                loop {
                    let hdr_end = loop {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos;
                        }
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..hdr_end]).into_owned();
                    let mut lines = head.split("\r\n");
                    let first = lines.next().unwrap_or("").to_string();
                    let headers: HashMap<String, String> = lines
                        .filter_map(|l| l.split_once(':'))
                        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
                        .collect();
                    buf.drain(..hdr_end + 4);
                    let len: usize = headers
                        .get("content-length")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    while buf.len() < len {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    let body: Vec<u8> = buf.drain(..len).collect();
                    let mut parts = first.split(' ');
                    let method = parts.next().unwrap_or("").to_string();
                    let target = parts.next().unwrap_or("").to_string();
                    let out =
                        s3_response(&mut state.lock().unwrap(), &method, &target, &headers, body);
                    if sock.write_all(&out).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

fn s3_bucket(addr: &str) -> BucketClient {
    let cfg = mimir_config::S3Config {
        endpoint: addr.to_string(),
        region: "test".into(),
        bucket_name: "test-bucket".into(),
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        insecure: true,
        ..Default::default()
    };
    BucketClient::from_s3(mimir_storage::bucket::s3::S3Bucket::new(&cfg, "test").unwrap())
}

fn sse_provider() -> Arc<StaticMultitenantConfigProvider> {
    let mut p = StaticMultitenantConfigProvider::default();
    p.s3_sse.insert(
        "user-1".into(),
        ("SSE-KMS".into(), "ABC".into(), String::new()),
    );
    Arc::new(p)
}

fn assert_kms(headers: &HashMap<String, String>) {
    assert_eq!(
        headers
            .get("x-amz-server-side-encryption")
            .map(String::as_str),
        Some("aws:kms")
    );
    assert_eq!(
        headers
            .get("x-amz-server-side-encryption-aws-kms-key-id")
            .map(String::as_str),
        Some("ABC")
    );
}

#[tokio::test]
async fn cleaner_bucket_index_upload_carries_tenant_sse_kms() {
    let state = Arc::new(Mutex::new(FakeS3State::default()));
    let addr = fake_s3(state.clone()).await;
    let root = s3_bucket(&addr);
    let id = Ulid::new();
    let block_meta = meta(id, 0, 1000);
    state.lock().unwrap().objects.insert(
        format!("user-1/{id}/meta.json"),
        serde_json::to_vec(&block_meta).unwrap(),
    );
    state
        .lock()
        .unwrap()
        .objects
        .insert(format!("user-1/{id}/index"), b"i".to_vec());

    let mut cleaner = BlocksCleaner::new(
        BlocksCleanerConfig::default(),
        root,
        Arc::new(|_| Ok(true)),
        Arc::new(StaticCleanerConfigProvider::default()),
        None,
    )
    .with_tenant_config_provider(Arc::new(TenantSseConfigProvider(sse_provider())));
    cleaner.run_cleanup().await.unwrap();

    let st = state.lock().unwrap();
    let (_, headers) = st
        .puts
        .iter()
        .find(|(k, _)| k == "user-1/bucket-index.json.gz")
        .expect("bucket index uploaded");
    assert_kms(headers);
}

#[tokio::test]
async fn compactor_user_bucket_carries_tenant_sse_kms() {
    let state = Arc::new(Mutex::new(FakeS3State::default()));
    let addr = fake_s3(state.clone()).await;
    let deps = MultitenantCompactorDeps::new(s3_bucket(&addr), sse_provider());
    let c = MultitenantCompactor::new(Config::default(), Arc::new(Registry::new()), deps).unwrap();
    let id = Ulid::new();
    mimir_compactor::global_markers::mark_for_deletion(&c.user_bucket("user-1"), id, "x", None)
        .await
        .unwrap();
    let st = state.lock().unwrap();
    let keys: Vec<&str> = st.puts.iter().map(|(k, _)| k.as_str()).collect();
    assert!(
        keys.contains(&format!("user-1/{id}/deletion-mark.json").as_str()),
        "{keys:?}"
    );
    assert!(
        keys.contains(&format!("user-1/markers/{id}-deletion-mark.json").as_str()),
        "{keys:?}"
    );
    for (_, headers) in &st.puts {
        assert_kms(headers);
    }
}

#[tokio::test]
// Go WriteTenantDeletionMark(ctx, bkt, userID, cfgProvider, mark) uploads with the tenant SSE.
async fn tenant_deletion_mark_carries_tenant_sse_kms() {
    let state = Arc::new(Mutex::new(FakeS3State::default()));
    let addr = fake_s3(state.clone()).await;
    let deletion = mimir_compactor::tenant_deletion_api::TenantDeletionState::new(s3_bucket(&addr))
        .with_tenant_config_provider(Arc::new(TenantSseConfigProvider(sse_provider())));
    deletion
        .write_tenant_deletion_mark("user-1", &mimir_storage::TenantDeletionMark::now())
        .await
        .unwrap();
    let st = state.lock().unwrap();
    let (_, headers) = st
        .puts
        .iter()
        .find(|(k, _)| k == "user-1/markers/tenant-deletion-mark.json")
        .expect("tenant deletion mark uploaded");
    assert_kms(headers);
}

#[tokio::test]
// Go block upload: userBkt := bucket.NewUserBucketClient(tenantID, c.bucketClient, c.cfgProvider).
async fn block_upload_user_bucket_carries_tenant_sse_kms() {
    let state = Arc::new(Mutex::new(FakeS3State::default()));
    let addr = fake_s3(state.clone()).await;
    let upload = mimir_compactor::block_upload::BlockUploadState::new(
        s3_bucket(&addr),
        Arc::new(mimir_compactor::block_upload::StaticBlockUploadConfigProvider::default()),
        mimir_compactor::block_upload::BlockUploadSettings {
            block_ranges: vec![Duration::from_secs(2 * 3600)],
            data_dir: String::new(),
            max_validation_concurrency: 1,
        },
    )
    .with_tenant_config_provider(Arc::new(TenantSseConfigProvider(sse_provider())));
    upload
        .user_bucket("user-1")
        .upload("01ARZ3NDEKTSV4RRFFQ69G5FAV/uploading-meta.json", b"{}".to_vec())
        .await
        .unwrap();
    let st = state.lock().unwrap();
    let (key, headers) = st.puts.last().expect("object uploaded");
    assert_eq!(key, "user-1/01ARZ3NDEKTSV4RRFFQ69G5FAV/uploading-meta.json");
    assert_kms(headers);
}

// =========================================================================
// PR #97 Wiretap Wave 2 Compactor Regression Tests (Items 8-12)
// =========================================================================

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

#[tokio::test]
async fn compactor_ring_lifecycler_and_block_upload_metrics_use_cortex_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let bucket_dir = dir.path().join("bucket");
    std::fs::create_dir_all(&bucket_dir).unwrap();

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
        fs_bucket(&bucket_dir),
        Arc::new(StaticMultitenantConfigProvider::default()),
    );

    let compactor = MultitenantCompactor::new(cfg, Arc::clone(&reg), deps).unwrap();
    let svc = compactor.service();
    svc.start_async(ServiceContext::background()).await.unwrap();
    svc.await_running_ctx(ServiceContext::background()).await.unwrap();

    let names: std::collections::HashSet<String> =
        reg.gather().into_iter().map(|mf| mf.get_name().to_string()).collect();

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

    let _ = mimir_common::services::stop_and_await_terminated(
        ServiceContext::background(),
        svc.as_ref(),
    )
    .await;
}

#[tokio::test]
async fn no_compaction_mark_filter_uses_only_global_markers_without_per_block_exists() {
    let dir = tempfile::tempdir().unwrap();
    let reg = Registry::new();
    let bucket = fs_instrumented_bucket(dir.path(), &reg);

    let global_marked = Ulid::from_string("01DTVP434PA9VFXSW2JK000010").unwrap();
    let legacy_only = Ulid::from_string("01DTVP434PA9VFXSW2JK000011").unwrap();
    let unmarked = Ulid::from_string("01DTVP434PA9VFXSW2JK000012").unwrap();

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

    let exists_before = bucket_op_count(&reg, "exists");
    let iter_before = bucket_op_count(&reg, "iter");

    let synced =
        prometheus::GaugeVec::new(prometheus::Opts::new("synced", "synced"), &["state"]).unwrap();
    let mut metas = HashMap::from([
        (global_marked, meta(global_marked, 100, 200)),
        (legacy_only, meta(legacy_only, 200, 300)),
        (unmarked, meta(unmarked, 300, 400)),
    ]);

    let filter = mimir_compactor::bucket_compactor::NoCompactionMarkFilter::new(bucket.clone());
    filter.filter(&mut metas, &synced).await.unwrap();

    assert!(!metas.contains_key(&global_marked));
    assert!(
        metas.contains_key(&legacy_only),
        "legacy per-block no-compact-mark.json without global marker must not be filtered"
    );
    assert!(metas.contains_key(&unmarked));
    assert_eq!(
        bucket_op_count(&reg, "exists") - exists_before,
        0.0,
        "NoCompactionMarkFilter must not perform per-block HEAD/exists calls"
    );
    assert_eq!(
        bucket_op_count(&reg, "iter") - iter_before,
        1.0,
        "NoCompactionMarkFilter must issue exactly one iter_dir call on markers/"
    );
}

#[tokio::test]
async fn bucket_compactor_observes_block_compaction_delay_and_download_skips_redundant_list() {
    let dir = tempfile::tempdir().unwrap();
    let bkt_dir = dir.path().join("bucket");
    let prepare = dir.path().join("prepare");
    std::fs::create_dir_all(&bkt_dir).unwrap();
    std::fs::create_dir_all(&prepare).unwrap();

    let bkt_reg = Registry::new();
    let bucket = fs_instrumented_bucket(&bkt_dir, &bkt_reg);

    let id1 = write_level1_block(&prepare, 0, 1000);
    let id2 = write_level1_block(&prepare, 1000, 2000);
    for id in [id1, id2] {
        let bdir = prepare.join(id.to_string());
        let bmeta = mimir_compactor::bucket_compactor::block_meta_from_tsdb_dir(&bdir).unwrap();
        mimir_compactor::bucket_compactor::upload_block_dir(
            &bucket,
            &bdir,
            &bmeta,
            &ServiceContext::background(),
        )
        .await
        .unwrap();
    }

    // Verify download_block does NOT perform a redundant pre-check list_all (only root + chunks/ = 2 iters).
    let iter_before = bucket_op_count(&bkt_reg, "iter");
    let dl_dest = dir.path().join("dl_check");
    mimir_compactor::bucket_compactor::download_block(&bucket, id1, &dl_dest)
        .await
        .unwrap();
    assert_eq!(
        bucket_op_count(&bkt_reg, "iter") - iter_before,
        2.0,
        "download_block must not issue a redundant list_all before download_dir"
    );
    assert!(dl_dest.join("meta.json").exists());
    assert!(dl_dest.join("chunks").exists());

    // Run real BucketCompactor job and assert cortex_compactor_block_compaction_delay_seconds is observed.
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

    let m1 = mimir_compactor::bucket_compactor::block_meta_from_tsdb_dir(
        &prepare.join(id1.to_string()),
    )
    .unwrap();
    let m2 = mimir_compactor::bucket_compactor::block_meta_from_tsdb_dir(
        &prepare.join(id2.to_string()),
    )
    .unwrap();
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
    assert_eq!(level1.get_histogram().get_sample_count(), 2);
    let upper_bounds: Vec<f64> = level1
        .get_histogram()
        .get_bucket()
        .iter()
        .map(|b| b.get_upper_bound())
        .collect();
    assert_eq!(upper_bounds.first().copied(), Some(60.0));
}

#[tokio::test]
async fn compactor_gathers_real_garbage_collection_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let bkt_dir = dir.path().join("bucket");
    let prepare = dir.path().join("prepare");
    std::fs::create_dir_all(&bkt_dir).unwrap();
    std::fs::create_dir_all(&prepare).unwrap();

    let root_bucket = fs_bucket(&bkt_dir);
    let tenant_bucket = root_bucket.for_user("tenant-gc");

    let id = write_level1_block(&prepare, 0, 1000);
    let bdir = prepare.join(id.to_string());
    let bmeta = mimir_compactor::bucket_compactor::block_meta_from_tsdb_dir(&bdir).unwrap();
    mimir_compactor::bucket_compactor::upload_block_dir(
        &tenant_bucket,
        &bdir,
        &bmeta,
        &ServiceContext::background(),
    )
    .await
    .unwrap();

    let cfg = Config {
        data_dir: dir.path().join("data").to_string_lossy().into_owned(),
        first_level_compaction_wait_period: GoDuration::from_millis(0),
        block_ranges: DurationList(vec![GoDuration::from_secs(7200)]),
        ..Default::default()
    };

    let reg = Arc::new(Registry::new());
    let deps = MultitenantCompactorDeps::new(
        fs_bucket(&bkt_dir),
        Arc::new(StaticMultitenantConfigProvider::default()),
    );
    let compactor = MultitenantCompactor::new(cfg, Arc::clone(&reg), deps).unwrap();
    compactor.compact_user("tenant-gc").await.unwrap();

    let families = reg.gather();
    let gc_total = families
        .iter()
        .find(|mf| mf.get_name() == "cortex_compactor_garbage_collection_total")
        .expect("cortex_compactor_garbage_collection_total missing");
    assert!(
        gc_total.get_metric()[0].get_counter().get_value() >= 1.0,
        "expected cortex_compactor_garbage_collection_total >= 1"
    );
    let gc_dur = families
        .iter()
        .find(|mf| mf.get_name() == "cortex_compactor_garbage_collection_duration_seconds")
        .expect("cortex_compactor_garbage_collection_duration_seconds missing");
    let hist = gc_dur.get_metric()[0].get_histogram();
    assert!(
        hist.get_sample_count() >= 1,
        "expected GC duration histogram sample_count >= 1"
    );
    assert!(
        hist.get_bucket().len() >= 16,
        "expected finite GC duration buckets (0.01..720), got {}",
        hist.get_bucket().len()
    );
}

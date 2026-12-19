//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket_index_metadata.go

use std::collections::HashMap;
use std::sync::Arc;

use mimir_storage::tsdb_blocks::bucketindex::BlockDeletionMarks;
use mimir_storage::tsdb_blocks::bucketindex::{
    read_index_with_bucket, Block, BlockDeletionMark, BucketIndexError, Index,
};
use mimir_storage::{BlockMeta, DeletionMark};
use prometheus::{GaugeVec, Registry};
use ulid::Ulid;

use crate::metadata_fetcher_filters::MetadataFilter;

pub const CORRUPTED_BUCKET_INDEX: &str = "corrupted-bucket-index";
pub const LOADED: &str = "loaded";
pub const NO_BUCKET_INDEX: &str = "no-bucket-index";

/// Go `ResetTx`: a fetch fills this scratch vector and `publish_synced` swaps it in at the end,
/// so a scrape never observes zeros or partial counts mid-sync.
fn new_staged_synced() -> GaugeVec {
    let staged = crate::must(
        GaugeVec::new(
            prometheus::Opts::new("blocks_meta_synced", "staged"),
            &["state"],
        ),
        "staged synced gauge vec",
    );
    init_synced_states(&staged);
    staged
}

/// Go `block.NewFetcherMetrics(reg, {{corruptedBucketIndex}, {noBucketIndex}, {minTimeExcludedMeta}})`:
/// every state is exported with 0 even when no block is in it.
fn init_synced_states(synced: &GaugeVec) {
    use mimir_storage::tsdb_blocks::block::fetcher as f;
    for state in [
        f::CORRUPTED_META,
        f::NO_META,
        f::LOADED_META,
        f::FAILED_META,
        f::LABEL_EXCLUDED_META,
        f::TIME_EXCLUDED_META,
        f::DUPLICATE_META,
        f::MARKED_FOR_DELETION_META,
        f::MARKED_FOR_NO_COMPACTION_META,
        f::LOOKBACK_EXCLUDED_META,
        CORRUPTED_BUCKET_INDEX,
        NO_BUCKET_INDEX,
        crate::metadata_fetcher_filters::MIN_TIME_EXCLUDED_META,
    ] {
        synced.with_label_values(&[state]).set(0.0);
    }
}
pub const MARKED_FOR_DELETION: &str = "marked-for-deletion";

#[derive(Clone, Debug, Default)]
pub struct BucketIndexMetadata {
    pub blocks: Vec<Block>,
    pub block_deletion_marks: BlockDeletionMarks,
    pub updated_at: i64,
}

impl BucketIndexMetadata {
    pub fn new(blocks: Vec<Block>, marks: BlockDeletionMarks, updated_at: i64) -> Self {
        Self {
            blocks,
            block_deletion_marks: marks,
            updated_at,
        }
    }

    pub fn block_ids(&self) -> Vec<Ulid> {
        self.blocks.iter().map(|b| b.id).collect()
    }
}

#[derive(Clone)]
pub struct BucketIndexLoader {
    user_id: String,
    bucket: Arc<dyn mimir_storage::tsdb_blocks::bucketindex::BucketIndexStore>,
    index: Arc<parking_lot::Mutex<Option<Index>>>,
}

impl BucketIndexLoader {
    pub fn new(
        user_id: impl Into<String>,
        bucket: impl mimir_storage::tsdb_blocks::bucketindex::IntoBucketIndexStore,
    ) -> Self {
        Self {
            user_id: user_id.into(),
            bucket: bucket.into_bucket_index_store(),
            index: Arc::new(parking_lot::Mutex::new(None)),
        }
    }

    pub fn index(&self) -> Option<Index> {
        self.index.lock().clone()
    }

    /// Go `bucketIndexMetadataReader.Metadata`: read from the latest fetched index.
    pub fn bucket_index_updated_at(&self) -> i64 {
        self.index.lock().as_ref().map_or(
            0,
            mimir_storage::tsdb_blocks::bucketindex::Index::get_updated_at,
        )
    }

    pub async fn fetch_index(&self) -> Result<Index, BucketIndexError> {
        let idx = read_index_with_bucket(Arc::clone(&self.bucket), &self.user_id).await?;
        *self.index.lock() = Some(idx.clone());
        Ok(idx)
    }
}

#[derive(Clone)]
pub struct BucketIndexBlockMetadataFetcher {
    user_id: String,
    loader: Arc<BucketIndexLoader>,
    metrics: Arc<BucketIndexBlockMetadataFetcherMetrics>,
    filters: Vec<Arc<dyn MetadataFilter>>,
}

pub struct BucketIndexBlockMetadataFetcherMetrics {
    syncs: prometheus::IntCounter,
    sync_failures: prometheus::IntCounter,
    sync_duration: prometheus::Histogram,
    synced: GaugeVec,
    block_discovery_latency: mimir_common::native_histogram::SingleHistogram,
}

impl BucketIndexBlockMetadataFetcherMetrics {
    pub fn new(registry: Option<&Registry>) -> Self {
        Self::new_with_bucket_store_metrics(registry, None)
    }

    pub fn new_with_bucket_store_metrics(
        registry: Option<&Registry>,
        bucket_store_metrics: Option<&crate::bucket_store_metrics::BucketStoreMetrics>,
    ) -> Self {
        let syncs = prometheus::IntCounter::new(
            "blocks_meta_syncs_total",
            "Total blocks metadata synchronization attempts",
        )
        .unwrap_or_else(|_| {
            crate::must(
                prometheus::IntCounter::new("blocks_meta_syncs_fallback", "fallback"),
                "syncs fallback",
            )
        });
        let sync_failures = prometheus::IntCounter::new(
            "blocks_meta_sync_failures_total",
            "Total blocks metadata synchronization failures",
        )
        .unwrap_or_else(|_| {
            crate::must(
                prometheus::IntCounter::new("blocks_meta_sync_failures_fallback", "fallback"),
                "sync failures fallback",
            )
        });
        let sync_duration = prometheus::Histogram::with_opts(
            prometheus::HistogramOpts::new(
                "blocks_meta_sync_duration_seconds",
                "Duration of the blocks metadata synchronization in seconds",
            )
            .buckets(vec![
                0.01, 1.0, 10.0, 100.0, 300.0, 600.0, 1200.0, 2400.0, 3600.0, 7200.0, 14400.0,
                21600.0,
            ]),
        )
        .unwrap_or_else(|_| {
            crate::must(
                prometheus::Histogram::with_opts(prometheus::HistogramOpts::new(
                    "blocks_meta_sync_duration_fallback",
                    "fallback",
                )),
                "sync duration fallback",
            )
        });
        let synced = GaugeVec::new(
            prometheus::Opts::new(
                "blocks_meta_synced",
                "Number of block metadata synced (over all tenants).",
            ),
            &["state"],
        )
        .unwrap_or_else(|_| {
            crate::must(
                GaugeVec::new(
                    prometheus::Opts::new("blocks_meta_synced_fallback", "fallback"),
                    &["state"],
                ),
                "synced fallback",
            )
        });
        init_synced_states(&synced);
        if let Some(registry) = registry {
            let _ = registry.register(Box::new(syncs.clone()));
            let _ = registry.register(Box::new(sync_failures.clone()));
            let _ = registry.register(Box::new(sync_duration.clone()));
            let _ = registry.register(Box::new(synced.clone()));
        }
        Self {
            syncs,
            sync_failures,
            sync_duration,
            synced,
            block_discovery_latency: bucket_store_metrics
                .map(|m| m.block_discovery_latency.clone())
                .unwrap_or_else(|| {
                    crate::must(
                        mimir_common::native_histogram::SingleHistogram::new(
                            mimir_common::native_histogram::HistogramOpts::new(
                                "block_discovery_latency_fallback",
                                "fallback",
                            ),
                        ),
                        "block discovery latency fallback",
                    )
                }),
        }
    }

    pub fn syncs(&self) -> u64 {
        self.syncs.get()
    }

    pub fn sync_failures(&self) -> u64 {
        self.sync_failures.get()
    }

    /// Go `Submit`: publishes every staged state, so states the sync did not touch drop to 0.
    fn publish_synced(&self, staged: &GaugeVec) {
        use prometheus::core::Collector;
        for family in staged.collect() {
            for metric in family.get_metric() {
                let Some(label) = metric.get_label().first() else {
                    continue;
                };
                self.synced
                    .with_label_values(&[label.get_value()])
                    .set(metric.get_gauge().get_value());
            }
        }
    }

    pub fn synced_value(&self, state: &str) -> f64 {
        self.synced.with_label_values(&[state]).get()
    }
}

impl BucketIndexBlockMetadataFetcher {
    pub fn new(
        user_id: impl Into<String>,
        loader: Arc<BucketIndexLoader>,
        metrics: Arc<BucketIndexBlockMetadataFetcherMetrics>,
        filters: Vec<Arc<dyn MetadataFilter>>,
    ) -> Self {
        Self {
            user_id: user_id.into(),
            loader,
            metrics,
            filters,
        }
    }

    pub async fn fetch(&self) -> Result<(HashMap<Ulid, BlockMeta>, Vec<BlockMeta>), String> {
        let start = std::time::Instant::now();
        self.metrics.syncs.inc();
        let staged = new_staged_synced();
        let mut metas = HashMap::new();
        let mut partials = Vec::new();
        // Go reads the previous index before FetchIndex replaces it, so newly
        // discovered blocks can be identified by diffing old against new.
        let old_idx = self.loader.index();
        let idx = match self.loader.fetch_index().await {
            Ok(idx) => idx,
            Err(BucketIndexError::IndexNotFound) => {
                staged.with_label_values(&[NO_BUCKET_INDEX]).set(1.0);
                self.metrics.publish_synced(&staged);
                self.metrics
                    .sync_duration
                    .observe(start.elapsed().as_secs_f64());
                return Ok((metas, partials));
            }
            Err(BucketIndexError::IndexCorrupted(_)) => {
                staged.with_label_values(&[CORRUPTED_BUCKET_INDEX]).set(1.0);
                self.metrics.publish_synced(&staged);
                self.metrics
                    .sync_duration
                    .observe(start.elapsed().as_secs_f64());
                return Ok((metas, partials));
            }
            Err(err) => {
                staged
                    .with_label_values(&[mimir_storage::tsdb_blocks::block::fetcher::FAILED_META])
                    .set(1.0);
                self.metrics.publish_synced(&staged);
                self.metrics.sync_failures.inc();
                self.metrics
                    .sync_duration
                    .observe(start.elapsed().as_secs_f64());
                return Err(format!("read bucket index: {err}"));
            }
        };

        let known_blocks: std::collections::HashSet<Ulid> = old_idx
            .as_ref()
            .filter(|old| old.updated_at != idx.updated_at)
            .map(|old| old.blocks.iter().map(|b| b.id).collect())
            .unwrap_or_default();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64();
        let marks = idx.block_deletion_marks.clone();
        let mut deletion_marks: HashMap<Ulid, DeletionMark> = marks
            .iter()
            .map(|m: &BlockDeletionMark| (m.id, m.thanos_deletion_mark()))
            .collect();

        for block in &idx.blocks {
            if !known_blocks.is_empty() && !known_blocks.contains(&block.id) {
                let created = block
                    .id
                    .datetime()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs_f64();
                self.metrics.block_discovery_latency.observe(now - created);
            }
            metas.insert(block.id, block.thanos_meta());
        }
        for filter in &self.filters {
            if let Err(err) = filter
                .filter_with_bucket_index(&mut metas, &idx, &staged)
                .await
            {
                self.metrics.sync_failures.inc();
                self.metrics
                    .sync_duration
                    .observe(start.elapsed().as_secs_f64());
                return Err(err.to_string());
            }
        }
        staged.with_label_values(&[LOADED]).set(metas.len() as f64);
        self.metrics.publish_synced(&staged);
        deletion_marks.retain(|id, _| metas.contains_key(id));
        let _ = (&self.user_id, partials.drain(..), deletion_marks);
        self.metrics
            .sync_duration
            .observe(start.elapsed().as_secs_f64());
        Ok((metas, Vec::new()))
    }
}

#[cfg(test)]
mod perf_w3_synced_states_tests {
    use super::*;

    const GO_STATES: [&str; 13] = [
        "corrupted-bucket-index",
        "corrupted-meta-json",
        "duplicate",
        "failed",
        "label-excluded",
        "loaded",
        "lookback-excluded",
        "marked-for-deletion",
        "marked-for-no-compact",
        "min-time-excluded",
        "no-bucket-index",
        "no-meta-json",
        "time-excluded",
    ];

    fn exported_states(registry: &Registry) -> Vec<(String, f64)> {
        let mut states: Vec<(String, f64)> = registry
            .gather()
            .iter()
            .filter(|family| family.get_name() == "blocks_meta_synced")
            .flat_map(|family| family.get_metric().iter())
            .map(|metric| {
                (
                    metric.get_label()[0].get_value().to_string(),
                    metric.get_gauge().get_value(),
                )
            })
            .collect();
        states.sort_by(|a, b| a.0.cmp(&b.0));
        states
    }

    #[test]
    fn synced_exports_all_thirteen_states_before_and_after_a_sync() {
        let registry = Registry::new();
        let metrics = Arc::new(BucketIndexBlockMetadataFetcherMetrics::new(Some(&registry)));
        let names: Vec<String> = exported_states(&registry)
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        assert_eq!(names, GO_STATES);

        let loader = Arc::new(BucketIndexLoader::new(
            "tenant",
            mimir_storage::BucketClient::new_in_memory("test"),
        ));
        let fetcher = BucketIndexBlockMetadataFetcher::new("tenant", loader, metrics, Vec::new());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(fetcher.fetch()).unwrap();

        let after = exported_states(&registry);
        assert_eq!(
            after.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
            GO_STATES
        );
        for (state, value) in after {
            let expected = if state == "no-bucket-index" { 1.0 } else { 0.0 };
            assert_eq!(expected, value, "{state}");
        }
    }

    struct ProbeFilter {
        metrics: Arc<BucketIndexBlockMetadataFetcherMetrics>,
        seen_loaded: parking_lot::Mutex<Vec<f64>>,
        fail: bool,
    }

    #[async_trait::async_trait]
    impl MetadataFilter for ProbeFilter {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn filter(
            &self,
            _metas: &mut HashMap<Ulid, BlockMeta>,
            synced: &GaugeVec,
        ) -> Result<(), mimir_storage::tsdb_blocks::block::fetcher::MetaFetcherError> {
            self.seen_loaded
                .lock()
                .push(self.metrics.synced_value(LOADED));
            synced.with_label_values(&["duplicate"]).set(7.0);
            if self.fail {
                return Err(
                    mimir_storage::tsdb_blocks::block::fetcher::MetaFetcherError::MetaCorrupted,
                );
            }
            Ok(())
        }
    }

    #[test]
    fn synced_keeps_the_previous_snapshot_during_a_sync_and_after_a_filter_error() {
        let registry = Registry::new();
        let metrics = Arc::new(BucketIndexBlockMetadataFetcherMetrics::new(Some(&registry)));
        let bucket = mimir_storage::BucketClient::new_in_memory("test");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let index = Index {
            version: 1,
            blocks: vec![
                Block {
                    id: Ulid::new(),
                    min_time: 0,
                    max_time: 10,
                    ..Default::default()
                },
                Block {
                    id: Ulid::new(),
                    min_time: 10,
                    max_time: 20,
                    ..Default::default()
                },
                Block {
                    id: Ulid::new(),
                    min_time: 20,
                    max_time: 30,
                    ..Default::default()
                },
            ]
            .into(),
            updated_at: 1,
            ..Default::default()
        };
        runtime
            .block_on(mimir_storage::tsdb_blocks::bucketindex::write_index(
                &bucket, "tenant", &index,
            ))
            .unwrap();
        let loader = Arc::new(BucketIndexLoader::new("tenant", bucket));

        let first = BucketIndexBlockMetadataFetcher::new(
            "tenant",
            Arc::clone(&loader),
            Arc::clone(&metrics),
            Vec::new(),
        );
        assert_eq!(3, runtime.block_on(first.fetch()).unwrap().0.len());
        assert_eq!(3.0, metrics.synced_value(LOADED));

        let probe = Arc::new(ProbeFilter {
            metrics: Arc::clone(&metrics),
            seen_loaded: parking_lot::Mutex::new(Vec::new()),
            fail: false,
        });
        let second = BucketIndexBlockMetadataFetcher::new(
            "tenant",
            Arc::clone(&loader),
            Arc::clone(&metrics),
            vec![probe.clone()],
        );
        runtime.block_on(second.fetch()).unwrap();
        assert_eq!(
            vec![3.0],
            *probe.seen_loaded.lock(),
            "mid-sync scrape saw a reset gauge"
        );
        assert_eq!(7.0, metrics.synced_value("duplicate"));

        let failing = Arc::new(ProbeFilter {
            metrics: Arc::clone(&metrics),
            seen_loaded: parking_lot::Mutex::new(Vec::new()),
            fail: true,
        });
        let third = BucketIndexBlockMetadataFetcher::new(
            "tenant",
            loader,
            Arc::clone(&metrics),
            vec![failing],
        );
        let failures_before = metrics.sync_failures();
        assert!(runtime.block_on(third.fetch()).is_err());
        assert_eq!(failures_before + 1, metrics.sync_failures());
        let after = exported_states(&registry);
        assert_eq!(
            after.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
            GO_STATES
        );
        assert_eq!(3.0, metrics.synced_value(LOADED));
        assert_eq!(7.0, metrics.synced_value("duplicate"));
    }
}

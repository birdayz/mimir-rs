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
    block_discovery_latency: prometheus::Histogram,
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
                        prometheus::Histogram::with_opts(prometheus::HistogramOpts::new(
                            "block_discovery_latency_fallback",
                            "fallback",
                        )),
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
        self.metrics.synced.reset();
        init_synced_states(&self.metrics.synced);
        let mut metas = HashMap::new();
        let mut partials = Vec::new();
        let idx = match self.loader.fetch_index().await {
            Ok(idx) => idx,
            Err(BucketIndexError::IndexNotFound) => {
                self.metrics
                    .synced
                    .with_label_values(&[NO_BUCKET_INDEX])
                    .set(1.0);
                self.metrics
                    .sync_duration
                    .observe(start.elapsed().as_secs_f64());
                return Ok((metas, partials));
            }
            Err(BucketIndexError::IndexCorrupted(_)) => {
                self.metrics
                    .synced
                    .with_label_values(&[CORRUPTED_BUCKET_INDEX])
                    .set(1.0);
                self.metrics
                    .sync_duration
                    .observe(start.elapsed().as_secs_f64());
                return Ok((metas, partials));
            }
            Err(err) => {
                self.metrics
                    .synced
                    .with_label_values(&[mimir_storage::tsdb_blocks::block::fetcher::FAILED_META])
                    .set(1.0);
                self.metrics.sync_failures.inc();
                self.metrics
                    .sync_duration
                    .observe(start.elapsed().as_secs_f64());
                return Err(format!("read bucket index: {err}"));
            }
        };

        let old_idx = self.loader.index();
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
                self.metrics
                    .block_discovery_latency
                    .observe(now - created);
            }
            metas.insert(block.id, block.thanos_meta());
        }
        for filter in &self.filters {
            filter
                .filter_with_bucket_index(&mut metas, &idx, &self.metrics.synced)
                .await
                .map_err(|e| e.to_string())?;
        }
        self.metrics
            .synced
            .with_label_values(&[LOADED])
            .set(metas.len() as f64);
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
        let names: Vec<String> = exported_states(&registry).into_iter().map(|(n, _)| n).collect();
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
}

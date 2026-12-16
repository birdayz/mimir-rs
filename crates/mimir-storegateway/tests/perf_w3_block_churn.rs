//! Block churn: hundreds of block load/unload cycles must not retain blocks, index-header
//! readers, file handles or series-hash-cache entries.

mod common;

use std::sync::{Arc, Weak};

use common::*;
use mimir_storage::tsdb_blocks::bucketindex::{write_index, Updater};
use mimir_storage::BucketClient;
use mimir_storegateway::bucket::BucketBlock;
use mimir_storegateway::bucket_stores::BucketStores;
use mimir_tsdb::labels::Labels;
use ulid::Ulid;

const TOTAL_BLOCKS: usize = 240;
const WINDOW: usize = 4;
const HASH_CACHE_BYTES: u64 = 36 * 4 * 64;

fn open_fds() -> usize {
    std::fs::read_dir("/proc/self/fd").map(|d| d.count()).unwrap_or(0)
}

fn rss_kib() -> u64 {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    statm
        .split_whitespace()
        .nth(1)
        .and_then(|pages| pages.parse::<u64>().ok())
        .map_or(0, |pages| pages * 4)
}

fn block_series(block: usize) -> Vec<SeriesSpec> {
    let base = (block as i64) * 1000;
    (0..6)
        .map(|i| SeriesSpec {
            labels: Labels::from_pairs([
                ("__name__", "metric"),
                ("block", format!("{block}").as_str()),
                ("i", format!("{i}").as_str()),
            ]),
            samples: float_samples(base..base + 40, 10, i as f64),
        })
        .collect()
}

#[test]
fn block_churn_retains_no_blocks_readers_handles_or_hash_entries() {
    let stage = tempfile::tempdir().unwrap();
    let staged: Vec<StagedBlock> = (0..TOTAL_BLOCKS)
        .map(|b| {
            stage_block(
                stage.path(),
                (b as i64) * 1000,
                (b as i64) * 1000 + 400,
                block_series(b),
                20,
                0,
            )
        })
        .collect();
    let refs: Vec<&StagedBlock> = staged.iter().collect();
    let bucket = BucketClient::new_in_memory("test");
    upload_blocks(&bucket, &[(TENANT, &refs)]);
    let user_bucket = bucket.for_user(TENANT);
    let (full, _) = run(async { Updater::new(&user_bucket, "", 1, 1).update_index(None).await.unwrap() });
    let mut ordered: Vec<Ulid> = full.blocks.iter().map(|b| b.id).collect();
    ordered.sort_by_key(|id| full.blocks.iter().find(|b| b.id == *id).map(|b| b.min_time));
    assert_eq!(TOTAL_BLOCKS, ordered.len());

    let publish = |from: usize| {
        let live: std::collections::HashSet<Ulid> =
            ordered[from..(from + WINDOW).min(ordered.len())].iter().copied().collect();
        let mut idx = full.clone();
        idx.blocks.retain(|b| live.contains(&b.id));
        run(async { write_index(&user_bucket, "", &idx).await.unwrap() });
    };

    let sync = tempfile::tempdir().unwrap();
    let mut cfg = mimir_config::BucketStoreConfig::default();
    cfg.index_header.lazy_loading_enabled = true;
    cfg.series_hash_cache_max_size_bytes = HASH_CACHE_BYTES;
    publish(0);
    let stores = BucketStores::new(bucket.clone())
        .try_with_bucket_store_config(cfg)
        .unwrap()
        .with_sync_dir(sync.path().to_string_lossy().into_owned());
    stores.initial_sync().unwrap();

    let mut tracked: Vec<(Ulid, Weak<BucketBlock>, Weak<dyn mimir_storage::indexheader::Reader>)> =
        Vec::new();
    let mut fds_after_warmup = 0;
    let mut rss_after_warmup = 0;
    let mut max_entries = 0u64;
    let full_range = series_request("metric", 0, (TOTAL_BLOCKS as i64) * 1000, false, 0);
    let mut sharded = full_range.clone();
    sharded.matchers.push(eq_matcher(mimir_storage::sharding::SHARD_LABEL, "1_of_2"));

    for start in 0..=(TOTAL_BLOCKS - WINDOW) {
        publish(start);
        stores.sync_blocks().unwrap();
        let store = stores.get_store(TENANT).unwrap();
        store.block_set.for_each(|block| {
            if !tracked.iter().any(|(id, _, _)| *id == block.meta.ulid) {
                tracked.push((
                    block.meta.ulid,
                    Arc::downgrade(block),
                    Arc::downgrade(&block.index_header_reader),
                ));
            }
        });
        let unsharded = decode_series(&stores.series(TENANT, &full_range).unwrap());
        assert_eq!(WINDOW * 6, unsharded.len(), "cycle {start}");
        let half = decode_series(&stores.series(TENANT, &sharded).unwrap());
        assert!(half.len() <= WINDOW * 6);
        max_entries = max_entries.max(stores.series_hash_cache.entry_count());
        if start == 2 * WINDOW {
            fds_after_warmup = open_fds();
            rss_after_warmup = rss_kib();
        }
    }

    let store = stores.get_store(TENANT).unwrap();
    let open: Vec<Ulid> = store.block_set.open_blocks_ulids();
    assert_eq!(WINDOW, open.len());
    let mut retained_blocks = 0;
    let mut retained_readers = 0;
    for (id, block, reader) in &tracked {
        if open.contains(id) {
            continue;
        }
        if block.upgrade().is_some() {
            retained_blocks += 1;
        }
        if reader.upgrade().is_some() {
            retained_readers += 1;
        }
    }
    assert!(tracked.len() >= TOTAL_BLOCKS - 1, "tracked only {} blocks", tracked.len());
    assert_eq!(0, retained_blocks, "unloaded BucketBlocks still referenced");
    assert_eq!(0, retained_readers, "unloaded index-header readers still referenced");

    let fds = open_fds();
    println!(
        "[CHURN] cycles={} blocks_loaded={} fds_after_warmup={fds_after_warmup} fds_end={fds} rss_growth_kib={} hash_entries_max={max_entries} hash_tracked_blocks={}",
        TOTAL_BLOCKS - WINDOW + 1,
        tracked.len(),
        rss_kib().saturating_sub(rss_after_warmup),
        stores.series_hash_cache.tracked_block_count(),
    );
    assert!(
        fds <= fds_after_warmup + 8,
        "open file handles grew from {fds_after_warmup} to {fds} over the churn"
    );
    let rss_growth = rss_kib().saturating_sub(rss_after_warmup);
    assert!(rss_growth < 96 * 1024, "RSS grew by {rss_growth} KiB over the churn");

    let per_generation = HASH_CACHE_BYTES / 36 / 4;
    assert!(
        max_entries <= per_generation * 4,
        "series hash cache admitted {max_entries} entries, budget is {}",
        per_generation * 4
    );
    assert!(
        stores.series_hash_cache.tracked_block_count() <= 4 * (WINDOW + 2),
        "series hash cache still tracks {} blocks",
        stores.series_hash_cache.tracked_block_count()
    );
    stores.close_all().unwrap();
}

//! Block churn: hundreds of block load/unload cycles must not retain blocks, index-header
//! readers, file handles or series-hash-cache entries.

mod common;

use std::collections::BTreeSet;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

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

type LabelPairs = Vec<(String, String)>;

fn label_sets(series: &[SeriesOut]) -> BTreeSet<LabelPairs> {
    series.iter().map(|s| s.labels.clone()).collect()
}

fn in_shard_one_of_two(labels: &LabelPairs) -> bool {
    let hash = Labels::from_pairs(labels.iter().map(|(n, v)| (n.as_str(), v.as_str()))).stable_hash();
    hash.is_multiple_of(2)
}

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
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
    let mut total_unsharded = 0usize;
    let mut total_sharded = 0usize;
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
        let unsharded_sets = label_sets(&unsharded);
        let expected_half: BTreeSet<LabelPairs> = unsharded_sets
            .iter()
            .filter(|labels| in_shard_one_of_two(labels))
            .cloned()
            .collect();
        assert_eq!(half.len(), label_sets(&half).len(), "cycle {start}: duplicate series");
        assert_eq!(expected_half, label_sets(&half), "cycle {start}: wrong shard membership");
        total_unsharded += unsharded.len();
        total_sharded += half.len();
        assert_eq!(
            WINDOW * 6,
            stores.series_hash_cache.entry_count() as usize,
            "cycle {start}: hashes of exactly the live blocks must be resident"
        );
        assert_eq!(
            WINDOW,
            stores.series_hash_cache.tracked_block_count(),
            "cycle {start}: unloaded blocks must not stay tracked"
        );
        max_entries = max_entries.max(stores.series_hash_cache.entry_count());
        if start == 2 * WINDOW {
            fds_after_warmup = open_fds();
            rss_after_warmup = rss_kib();
        }
    }

    assert!(total_sharded > 0, "the shard never matched a series");
    assert!(total_sharded < total_unsharded, "the shard filter never excluded a series");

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
    let cache = &stores.series_hash_cache;
    let live: Vec<Arc<BucketBlock>> = {
        let mut blocks = Vec::new();
        store.block_set.for_each(|block| blocks.push(Arc::clone(block)));
        blocks
    };
    assert_eq!(WINDOW, live.len());
    assert_eq!(WINDOW * 6, cache.entry_count() as usize);

    // Removing one populated block returns exactly its hashes.
    store.remove_block(live[0].meta.ulid).unwrap();
    assert_eq!((WINDOW - 1) * 6, cache.entry_count() as usize);
    assert_eq!(WINDOW - 1, cache.tracked_block_count());

    // A query still pinned to a cold block resumes after the unload started: whatever it stores
    // must be gone once the last reader drained.
    let cold = &live[1];
    let cold_id = cold.meta.ulid.to_string();
    cache.evict_block(TENANT, &cold_id);
    assert_eq!((WINDOW - 2) * 6, cache.entry_count() as usize);
    let pin = cold.try_pin().expect("block is still open");
    let handle = cache.get_block_cache(TENANT, &cold_id);
    std::thread::scope(|scope| {
        let removal = scope.spawn(|| store.remove_block(cold.meta.ulid).unwrap());
        wait_until("the block to stop admitting pins", || cold.try_pin().is_none());
        handle.store_many(&[(1, 11), (2, 22), (3, 33)]);
        drop(pin);
        removal.join().unwrap();
    });
    assert_eq!((WINDOW - 2) * 6, cache.entry_count() as usize, "unloaded block repopulated");
    assert_eq!(WINDOW - 2, cache.tracked_block_count());
    assert_eq!(None, cache.get_block_cache(TENANT, &cold_id).fetch(1));

    // Same for the tenant-wide close, which must also drop every remaining block of the tenant.
    let half = decode_series(&stores.series(TENANT, &sharded).unwrap());
    assert!(!half.is_empty());
    assert_eq!((WINDOW - 2) * 6, cache.entry_count() as usize);
    let last = &live[2];
    let last_id = last.meta.ulid.to_string();
    cache.evict_block(TENANT, &last_id);
    let pin = last.try_pin().expect("block is still open");
    let handle = cache.get_block_cache(TENANT, &last_id);
    std::thread::scope(|scope| {
        let closing = scope.spawn(|| stores.close_bucket_store(TENANT).unwrap());
        wait_until("the tenant close to stop admitting pins", || last.try_pin().is_none());
        handle.store_many(&[(7, 70), (8, 80)]);
        drop(pin);
        closing.join().unwrap();
    });
    assert_eq!(0, cache.entry_count(), "closed tenant left hashes charged");
    assert_eq!(0, cache.tracked_block_count());
    stores.close_all().unwrap();
}

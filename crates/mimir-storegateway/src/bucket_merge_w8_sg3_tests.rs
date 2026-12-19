//! W8-SG3: linear k-way chunk-ref merge equals the old stable sort, Go merge-tree order
//! preserved, and the batch loader's output stays label-sorted.

use super::*;

fn key(r: &CompactChunkRef) -> (u32, u32, u32, u32, i64, i64) {
    (
        r.block_idx,
        r.segment_file,
        r.seg_file_offset,
        r.length,
        r.min_time,
        r.max_time,
    )
}

fn keys(refs: &[CompactChunkRef]) -> Vec<(u32, u32, u32, u32, i64, i64)> {
    refs.iter().map(key).collect()
}

fn cref(block_idx: u32, seg_file_offset: u32, min_time: i64, max_time: i64) -> CompactChunkRef {
    CompactChunkRef {
        block_idx,
        segment_file: 1,
        seg_file_offset,
        length: 32,
        min_time,
        max_time,
    }
}

fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn stable_sorted(parts: &[&[CompactChunkRef]]) -> Vec<CompactChunkRef> {
    let mut out: Vec<CompactChunkRef> = parts.iter().flat_map(|p| p.iter().copied()).collect();
    out.sort_by(|a, b| a.time_order(b));
    out
}

#[test]
fn merge_equals_stable_sort_random() {
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    for _ in 0..50_000 {
        let k = 1 + (xorshift64(&mut state) % 40) as usize;
        let mut owned: Vec<Vec<CompactChunkRef>> = Vec::with_capacity(k);
        for block in 0..k {
            let r = xorshift64(&mut state) % 16;
            let len = if r < 12 {
                (r % 4) as usize
            } else {
                (4 + r % 5) as usize
            };
            let mut part = Vec::with_capacity(len);
            for pos in 0..len {
                let min_time = (xorshift64(&mut state) % 4) as i64;
                let max_time = min_time + (xorshift64(&mut state) % 3) as i64;
                part.push(cref(block as u32, pos as u32, min_time, max_time));
            }
            part.sort_by(|a, b| a.time_order(b));
            owned.push(part);
        }
        let parts: Vec<&[CompactChunkRef]> = owned.iter().map(|p| p.as_slice()).collect();
        let expected = stable_sorted(&parts);
        let mut out = Vec::new();
        let merged = merge_time_ordered_parts(&parts, &mut out);
        if k <= MAX_MERGE_PARTS {
            assert!(merged, "k={k}");
            assert_eq!(keys(&out), keys(&expected), "k={k}");
        } else {
            assert!(!merged, "k={k}");
            assert!(out.is_empty(), "k={k}");
        }
    }
}

fn assert_all_paths_match(parts: &[&[CompactChunkRef]], expected: &[CompactChunkRef]) {
    let mut out = Vec::new();
    assert!(merge_time_ordered_parts(parts, &mut out));
    assert_eq!(keys(&out), keys(expected));
}

#[test]
fn merge_hits_each_path() {
    // Concatenation: parts already in time order.
    let a = [cref(1, 0, 0, 1), cref(1, 1, 2, 3)];
    let b = [cref(0, 0, 4, 5), cref(0, 1, 6, 7)];
    let parts: [&[CompactChunkRef]; 2] = [&a, &b];
    assert_all_paths_match(&parts, &stable_sorted(&parts));
    let mut out = Vec::new();
    assert!(merge_time_ordered_parts(&parts, &mut out));
    assert_eq!(keys(&out), keys(&[&a[..], &b[..]].concat()));

    // Reverse fast path: strictly time-disjoint parts laid out later-first.
    let later = [cref(1, 0, 10, 11), cref(1, 1, 12, 13)];
    let earlier = [cref(0, 0, 0, 1), cref(0, 1, 2, 3)];
    let parts: [&[CompactChunkRef]; 2] = [&later, &earlier];
    assert_all_paths_match(&parts, &stable_sorted(&parts));
    let mut out = Vec::new();
    assert!(merge_time_ordered_parts(&parts, &mut out));
    let mut want = earlier.to_vec();
    want.extend_from_slice(&later);
    assert_eq!(keys(&out), keys(&want));

    // General k-way merge: interleaved ranges.
    let p0 = [cref(2, 0, 0, 1), cref(2, 1, 4, 5)];
    let p1 = [cref(1, 0, 2, 3), cref(1, 1, 6, 7)];
    let p2 = [cref(0, 0, 8, 9)];
    let parts: [&[CompactChunkRef]; 3] = [&p0, &p1, &p2];
    assert_all_paths_match(&parts, &stable_sorted(&parts));

    // Equal (min,max) across all parts: stable order is slice order.
    let p0 = [cref(2, 0, 7, 7), cref(2, 1, 7, 7)];
    let p1 = [cref(1, 0, 7, 7)];
    let p2 = [cref(0, 0, 7, 7), cref(0, 1, 7, 7)];
    let parts: [&[CompactChunkRef]; 3] = [&p0, &p1, &p2];
    assert_all_paths_match(&parts, &stable_sorted(&parts));

    // An adjacent tie (a.last == b.first) is still concatenation.
    let p0 = [cref(1, 0, 0, 1), cref(1, 1, 2, 2)];
    let p1 = [cref(0, 0, 2, 2), cref(0, 1, 3, 3)];
    let parts: [&[CompactChunkRef]; 2] = [&p0, &p1];
    let mut out = Vec::new();
    assert!(merge_time_ordered_parts(&parts, &mut out));
    assert_eq!(keys(&out), keys(&[&p0[..], &p1[..]].concat()));

    // The same tie laid out reversed must not take the strict reverse fast path; the general
    // merge still yields exactly the stable sort.
    let parts: [&[CompactChunkRef]; 2] = [&p1, &p0];
    assert_all_paths_match(&parts, &stable_sorted(&parts));
    let mut out = Vec::new();
    assert!(merge_time_ordered_parts(&parts, &mut out));
    assert_eq!(keys(&out), keys(&stable_sorted(&parts)));
}

fn fallback_merge(
    parts: &[&[CompactChunkRef]],
    out: &mut Vec<CompactChunkRef>,
    scratch: &mut Vec<CompactChunkRef>,
) {
    let merged_len: usize = parts.iter().map(|p| p.len()).sum();
    scratch.clear();
    scratch.reserve(merged_len);
    for part in parts {
        scratch.extend_from_slice(part);
    }
    scratch.sort_by(|a, b| a.time_order(b));
    out.extend_from_slice(scratch);
}

#[test]
fn merge_rejects_unsorted_part() {
    let bad = [cref(0, 0, 5, 5), cref(0, 1, 1, 1)];
    let good = [cref(1, 0, 0, 0)];
    let parts: [&[CompactChunkRef]; 2] = [&bad, &good];
    let mut out = vec![cref(9, 9, 9, 9)];
    let before = keys(&out);
    assert!(!merge_time_ordered_parts(&parts, &mut out));
    assert_eq!(keys(&out), before);

    let mut out = Vec::new();
    let mut scratch = Vec::new();
    fallback_merge(&parts, &mut out, &mut scratch);
    assert_eq!(keys(&out), keys(&stable_sorted(&parts)));
}

fn to_go_ref(r: &CompactChunkRef) -> crate::series_refs::seriesChunkRef {
    crate::series_refs::seriesChunkRef {
        blockID: Ulid::from_parts(r.block_idx as u64, 0),
        segmentFile: r.segment_file,
        segFileOffset: r.seg_file_offset,
        length: r.length,
        minTime: r.min_time,
        maxTime: r.max_time,
    }
}

fn go_tree(block_refs: &[Vec<CompactChunkRef>]) -> Vec<crate::series_refs::seriesChunkRef> {
    fn tree(parts: &[Vec<CompactChunkRef>]) -> crate::series_refs::seriesChunkRefs {
        if parts.len() == 1 {
            return crate::series_refs::seriesChunkRefs {
                lset: Labels::empty(),
                refs: parts[0].iter().map(to_go_ref).collect(),
            };
        }
        let h = parts.len() / 2;
        let a = tree(&parts[..h]);
        let b = tree(&parts[h..]);
        crate::series_refs::merge_series_chunk_refs(&a, &b)
    }
    tree(block_refs).refs
}

fn go_keys(refs: &[crate::series_refs::seriesChunkRef]) -> Vec<(u32, u32, i64, i64)> {
    refs.iter()
        .map(|r| (r.segmentFile, r.segFileOffset, r.minTime, r.maxTime))
        .collect()
}

fn compact_time_keys(refs: &[CompactChunkRef]) -> Vec<(u32, u32, i64, i64)> {
    refs.iter()
        .map(|r| (r.segment_file, r.seg_file_offset, r.min_time, r.max_time))
        .collect()
}

#[test]
fn merge_matches_go_merge_tree() {
    let mut state = 0xD1B5_4A32_D192_ED03u64;
    for _ in 0..2_000 {
        let k = 1 + (xorshift64(&mut state) % 13) as usize;
        let mut blocks: Vec<Vec<CompactChunkRef>> = Vec::with_capacity(k);
        for block in 0..k {
            let len = (xorshift64(&mut state) % 6) as usize;
            let mut part = Vec::with_capacity(len);
            for pos in 0..len {
                let min_time = (xorshift64(&mut state) % 5) as i64;
                let max_time = min_time + (xorshift64(&mut state) % 2) as i64;
                part.push(cref(block as u32, pos as u32, min_time, max_time));
            }
            part.sort_by(|a, b| a.time_order(b));
            blocks.push(part);
        }
        let expected = go_tree(&blocks);
        let reversed: Vec<&[CompactChunkRef]> = blocks.iter().rev().map(|p| p.as_slice()).collect();
        let mut out = Vec::new();
        assert!(merge_time_ordered_parts(&reversed, &mut out));
        assert_eq!(compact_time_keys(&out), go_keys(&expected), "k={k}");
    }
}

fn test_meta(id: Ulid) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time: 0,
        max_time: 10_000,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: mimir_storage::shipper::ThanosMeta {
            version: 1,
            labels: Default::default(),
            source: mimir_storage::shipper::SourceType::Test,
            segment_files: vec!["000001".to_string()],
            ..Default::default()
        },
    }
}

fn build_index(
    series: &[(Labels, Vec<mimir_tsdb::chunks_block::ChunkMeta>)],
) -> (Ulid, Vec<u8>, BlockMeta) {
    let dir = tempfile::tempdir().unwrap();
    let id = Ulid::from_parts(7, 7);
    let path = dir.path().join("index");
    let mut writer = mimir_tsdb::index::IndexWriter::new(&path).unwrap();
    let mut sorted: Vec<&(Labels, Vec<mimir_tsdb::chunks_block::ChunkMeta>)> =
        series.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let mut symbols: Vec<String> = sorted
        .iter()
        .flat_map(|(l, _)| l.iter().flat_map(|(n, v)| [n.to_string(), v.to_string()]))
        .collect();
    symbols.sort();
    symbols.dedup();
    for symbol in symbols {
        writer.add_symbol(&symbol).unwrap();
    }
    for (i, (labels, metas)) in sorted.iter().enumerate() {
        let mut metas = (*metas).clone();
        for (chunk_idx, meta) in metas.iter_mut().enumerate() {
            meta.ref_id = 8 + (i as u64) * 4 + chunk_idx as u64;
        }
        writer.add_series(i as u64, labels, &metas).unwrap();
    }
    writer.close().unwrap();
    let index = std::fs::read(path).unwrap();
    (id, index, test_meta(id))
}

fn make_block_with_cache(
    id: Ulid,
    index: Vec<u8>,
    meta: BlockMeta,
    cache: Arc<dyn IndexCache>,
) -> Arc<BucketBlock> {
    let mut objects = HashMap::new();
    objects.insert(format!("{id}/index"), index.clone());
    objects.insert(format!("{id}/chunks/000001"), Vec::new());
    Arc::new(BucketBlock::new(
        "bench-user".to_string(),
        meta,
        Arc::new(crate::bucket::ObjectBucketReader::new(objects)),
        "unused".to_string(),
        cache,
        Arc::new(crate::bucket_index_reader::IndexBytesHeaderReader::new(index).unwrap()),
        crate::partitioner::new_gap_based_partitioners(1, 1, 1, None),
    ))
}

#[derive(Clone)]
struct SelectNameOnly;

impl PostingsSelectionStrategy for SelectNameOnly {
    fn name(&self) -> String {
        "select-name-only".to_string()
    }

    fn select_postings(
        &self,
        groups: &mut [PostingGroup],
    ) -> (Vec<PostingGroup>, Vec<PostingGroup>) {
        let mut selected = Vec::new();
        let mut omitted = Vec::new();
        for group in groups.iter() {
            if group.keys.iter().any(|k| k.name == "__name__") {
                selected.push(group.clone());
            } else {
                omitted.push(group.clone());
            }
        }
        (selected, omitted)
    }
}

fn test_labels(name: &str, instance: &str, job: &str) -> Labels {
    Labels::from_pairs([("__name__", name), ("instance", instance), ("job", job)])
}

#[test]
fn load_series_batch_output_is_sorted() {
    // Three blocks, each with its own label set, plus cached and uncached loads, pending
    // matchers and several batch limits. Every emitted batch must be label-sorted, which is
    // the invariant the removed re-sort used to enforce.
    let mut checked = 0usize;
    for block_idx in 0..3u32 {
        let mut series = Vec::new();
        for i in 0..40usize {
            let instance = format!("b{block_idx}i{i:02}");
            let job = if i % 2 == 0 { "keep" } else { "drop" };
            let name = if i % 5 == 0 { "other" } else { "metric" };
            series.push((
                test_labels(name, &instance, job),
                vec![mimir_tsdb::chunks_block::ChunkMeta {
                    ref_id: crate::series_refs::chunk_ref(1, 8 + i as u32),
                    min_time: 0,
                    max_time: 100,
                    chunk: None,
                }],
            ));
        }
        let (id, index, meta) = build_index(&series);
        let block =
            make_block_with_cache(id, index, meta, crate::bucket::new_in_memory_index_cache());
        let strategy: Arc<dyn PostingsSelectionStrategy> = Arc::new(SelectNameOnly);
        let index_reader = block.index_reader(strategy);
        let matchers = vec![
            LabelMatcher::new(mimir_tsdb::matcher::MatchType::Equal, "__name__", "metric").unwrap(),
            LabelMatcher::new(mimir_tsdb::matcher::MatchType::Equal, "job", "keep").unwrap(),
        ];
        let (postings, pending, _) = index_reader
            .expanded_postings_with_pending_cancelable_inner(&matchers, &|| false)
            .unwrap();
        let (cached_postings, cached_pending, from_cache) = index_reader
            .expanded_postings_with_pending_cancelable_inner(&matchers, &|| false)
            .unwrap();
        assert!(from_cache);
        assert_eq!(postings, cached_postings);
        assert_eq!(pending, cached_pending);
        assert!(!postings.is_empty());

        let hasher = crate::series_refs::cachedSeriesHasher::with_capacity(1024);
        for shard in [
            None,
            Some(mimir_storage::sharding::ShardSelector::new(1, 3)),
        ] {
            for (postings, pending, from_cache) in [
                (&postings, &pending, false),
                (&cached_postings, &cached_pending, true),
            ] {
                for batch_limit in [1usize, 7, 256] {
                    let stats = Arc::new(crate::stats::SafeQueryStats::new());
                    let ctx = LoadCtx {
                        min_time: 0,
                        max_time: 100,
                        matchers: &matchers,
                        shard: shard.as_ref(),
                        batch_limit,
                        request_stats: &stats,
                    };
                    let mut offset = 0usize;
                    let mut batch_count = 0usize;
                    while offset < postings.len() {
                        let batch = load_series_batch(
                            &block,
                            &index_reader,
                            Some(&hasher),
                            postings,
                            pending,
                            offset,
                            block_idx,
                            &ctx,
                            from_cache,
                            &|| false,
                        )
                        .unwrap();
                        assert_ne!(batch.next_offset, offset);
                        offset = batch.next_offset;
                        let labels: Vec<Labels> =
                            batch.series.iter().map(|(l, _)| l.clone()).collect();
                        let mut expected = labels.clone();
                        expected.sort_by(cmp_labels_fast);
                        assert_eq!(labels, expected, "batch_limit={batch_limit}");
                        assert!(
                            labels.windows(2).all(|w| {
                                cmp_labels_fast(&w[0], &w[1]) != std::cmp::Ordering::Greater
                            }),
                            "batch_limit={batch_limit}"
                        );
                        batch_count += 1;
                        checked += labels.len();
                    }
                    assert!(batch_count > 0);
                    assert_eq!(offset, postings.len());
                }
            }
        }
    }
    assert!(checked > 0);
}

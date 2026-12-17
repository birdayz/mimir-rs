//! Wave 4 Tier-1 hardcore differential conformance against the Go oracle.
//!
//! Every assertion is differential: Rust either reproduces the exact Go
//! behaviour (bytes, keys, protobuf, query results) or the test fails. The Go
//! oracle is never weakened to match Rust.
//!
//! Slices:
//! 1. cache keys + snappy/zstd envelopes
//! 2. bucket index (.json.gz) bidirectional
//! 3. Alertmanager nflog/silence/clusterpb/alertmanagerpb protobuf
//! 4. binary/sparse index-header bidirectional
//! 5. PromQL + StreamingPromQL edge-case differential matrix

mod w4_tier1_support;

use base64::Engine as _;
use mimir_storage::tsdb_blocks::bucketcache::{compose_caching_key, content_key, maybe_hash_name};
use mimir_storage::tsdb_blocks::indexcache::{
    canonical_label_matchers_key, canonical_postings_key, expanded_postings_cache_key,
    label_names_cache_key, label_values_cache_key, postings_cache_key, postings_cache_key_label_id,
    series_for_postings_cache_key, series_for_ref_cache_key, Label, LabelMatcher, MatchType,
    ShardSelector,
};
use w4_tier1_support::*;

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn std_b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn oracle_cache_key(req: &CacheKeyReq) -> CacheKeyResp {
    invoke_oracle("cache-key", req).expect("cache-key oracle")
}

fn rust_cache_key(req: &CacheKeyReq) -> CacheKeyResp {
    let mut out = CacheKeyResp::default();
    let id = if req.block_id.is_empty() {
        ulid::Ulid::nil()
    } else {
        ulid::Ulid::from_string(&req.block_id).expect("valid ULID")
    };
    let label = Label::new(req.name.clone(), req.value.clone());
    match req.kind.as_str() {
        "postings" => {
            out.key = postings_cache_key(&req.user_id, id, &label);
            let (id, len) = postings_cache_key_label_id(&label);
            out.label_id_b64 = b64(&id[..len]);
            out.label_len = len;
        }
        "postings_label_id" => {
            let (id, len) = postings_cache_key_label_id(&label);
            out.label_id_b64 = b64(&id[..len]);
            out.label_len = len;
        }
        "series_for_ref" => {
            out.key = series_for_ref_cache_key(&req.user_id, id, req.postings[0]);
        }
        "expanded_postings" => {
            out.key =
                expanded_postings_cache_key(&req.user_id, id, &req.matchers_key, &req.strategy);
        }
        "series_for_postings" => {
            let shard = match (req.shard_index, req.shard_count) {
                (Some(index), Some(count)) => Some(ShardSelector::new(index, count)),
                _ => None,
            };
            out.key = series_for_postings_cache_key(&req.user_id, id, shard, &req.postings_key);
        }
        "label_names" => {
            out.key = label_names_cache_key(&req.user_id, id, &req.matchers_key);
        }
        "label_values" => {
            out.key = label_values_cache_key(&req.user_id, id, &req.label_name, &req.matchers_key);
        }
        "canonical_postings" => {
            out.key = canonical_postings_key(&req.postings);
        }
        "canonical_matchers" => {
            let mut matchers = Vec::new();
            for m in &req.matchers {
                let mt = match m.match_type {
                    0 => MatchType::Equal,
                    1 => MatchType::NotEqual,
                    2 => MatchType::RegexMatch,
                    _ => MatchType::RegexNotMatch,
                };
                matchers.push(LabelMatcher::new(mt, m.name.clone(), m.pattern.clone()));
            }
            out.key = canonical_label_matchers_key(&matchers);
        }
        "bucket_content" => {
            out.key = compose_caching_key("content", &req.user_id, &[&maybe_hash_name(&req.name)]);
        }
        "bucket_content_lock" => {
            out.key = compose_caching_key(
                "content",
                &req.user_id,
                &[&maybe_hash_name(&req.name), "lock"],
            );
        }
        "bucket_attrs" => {
            out.key = compose_caching_key("attrs", &req.user_id, &[&maybe_hash_name(&req.name)]);
        }
        "bucket_attrs_lock" => {
            out.key = compose_caching_key(
                "attrs",
                &req.user_id,
                &[&maybe_hash_name(&req.name), "lock"],
            );
        }
        "bucket_exists" => {
            out.key = compose_caching_key("exists", &req.user_id, &[&maybe_hash_name(&req.name)]);
        }
        "bucket_exists_lock" => {
            out.key = compose_caching_key(
                "exists",
                &req.user_id,
                &[&maybe_hash_name(&req.name), "lock"],
            );
        }
        "bucket_iter" => {
            let name = maybe_hash_name(&req.name);
            let mut values = vec![name.as_str()];
            if req.recursive {
                values.push("recursive");
            }
            out.key = compose_caching_key("iter", &req.user_id, &values);
        }
        "bucket_subrange" => {
            let name = maybe_hash_name(&req.name);
            out.key = compose_caching_key(
                "subrange",
                &req.user_id,
                &[&name, &req.start.to_string(), &req.end.to_string()],
            );
        }
        "bucket_content_key_exported" => {
            out.key = content_key(&req.user_id, &req.name);
        }
        other => panic!("unknown cache-key kind {other}"),
    }
    out
}

#[test]
fn slice1_cache_keys_and_compression_match_go() {
    oracle_bin_ready();
    let ulid = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

    let mut cases: Vec<CacheKeyReq> = Vec::new();
    for (name, value) in [
        ("__name__", "http_requests_total"),
        ("a", "b"),
        ("", ""),
        ("exactly-16-chars", "1234567890123456"),
        ("job", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        ("节点", "value-值"),
    ] {
        cases.push(CacheKeyReq {
            kind: "postings".into(),
            user_id: "user".into(),
            block_id: ulid.into(),
            name: name.into(),
            value: value.into(),
            ..CacheKeyReq::default()
        });
    }
    cases.push(CacheKeyReq {
        kind: "postings_label_id".into(),
        name: "a".repeat(40),
        value: "v".into(),
        ..CacheKeyReq::default()
    });
    for postings in [vec![1], vec![1, 2, 3, 1000], vec![u64::MAX, 0, 42]] {
        cases.push(CacheKeyReq {
            kind: "canonical_postings".into(),
            postings: postings.clone(),
            ..CacheKeyReq::default()
        });
        for id in [0, 10, u64::MAX] {
            cases.push(CacheKeyReq {
                kind: "series_for_ref".into(),
                user_id: "user".into(),
                block_id: ulid.into(),
                postings: vec![id],
                ..CacheKeyReq::default()
            });
        }
    }
    for (key, strategy, shard, name, label_name) in [
        (
            format!("a=b{}", char::from(0)),
            "inorder",
            Some((3, 16)),
            "n",
            "job",
        ),
        (
            format!("job=~.*example.com{}", char::from(0)),
            "reverse",
            None,
            "n",
            "instance",
        ),
    ] {
        cases.push(CacheKeyReq {
            kind: "expanded_postings".into(),
            user_id: "user".into(),
            block_id: ulid.into(),
            matchers_key: key.clone(),
            strategy: strategy.into(),
            ..CacheKeyReq::default()
        });
        cases.push(CacheKeyReq {
            kind: "series_for_postings".into(),
            user_id: "user".into(),
            block_id: ulid.into(),
            shard_index: shard.map(|s| s.0),
            shard_count: shard.map(|s| s.1),
            postings_key: "pk".into(),
            ..CacheKeyReq::default()
        });
        cases.push(CacheKeyReq {
            kind: "label_names".into(),
            user_id: "user".into(),
            block_id: ulid.into(),
            matchers_key: key.clone(),
            ..CacheKeyReq::default()
        });
        cases.push(CacheKeyReq {
            kind: "label_values".into(),
            user_id: "user".into(),
            block_id: ulid.into(),
            label_name: label_name.into(),
            matchers_key: key.clone(),
            ..CacheKeyReq::default()
        });
        cases.push(CacheKeyReq {
            kind: "canonical_matchers".into(),
            matchers: vec![
                MatcherJson {
                    match_type: 0,
                    name: "a".into(),
                    pattern: "b".into(),
                },
                MatcherJson {
                    match_type: 2,
                    name: "a".into(),
                    pattern: "b.*".into(),
                },
                MatcherJson {
                    match_type: 0,
                    name: "a".into(),
                    pattern: "a".into(),
                },
                MatcherJson {
                    match_type: 3,
                    name: "z".into(),
                    pattern: "q".into(),
                },
            ],
            ..CacheKeyReq::default()
        });
        let _ = name;
    }
    for name in [
        "index.json",
        "a".repeat(43).as_str(),
        "a".repeat(44).as_str(),
        "tenant/01ARZ3NDEKTSV4RRFFQ69G5FAV/index-header",
    ] {
        for kind in [
            "bucket_content",
            "bucket_content_lock",
            "bucket_attrs",
            "bucket_attrs_lock",
            "bucket_exists",
            "bucket_exists_lock",
            "bucket_content_key_exported",
        ] {
            cases.push(CacheKeyReq {
                kind: kind.into(),
                user_id: "u".into(),
                name: name.into(),
                ..CacheKeyReq::default()
            });
        }
        cases.push(CacheKeyReq {
            kind: "bucket_iter".into(),
            user_id: "u".into(),
            name: name.into(),
            recursive: true,
            ..CacheKeyReq::default()
        });
        cases.push(CacheKeyReq {
            kind: "bucket_subrange".into(),
            user_id: "u".into(),
            name: name.into(),
            start: -1,
            end: 1 << 33,
            ..CacheKeyReq::default()
        });
    }
    // Empty bucket id must not leave a leading ':' (composeCachingKey).
    cases.push(CacheKeyReq {
        kind: "bucket_content".into(),
        user_id: String::new(),
        name: "n".into(),
        ..CacheKeyReq::default()
    });

    for case in &cases {
        let go = oracle_cache_key(case);
        assert!(
            go.error.is_empty(),
            "go oracle error {:?}: {}",
            case,
            go.error
        );
        let rust = rust_cache_key(case);
        assert_eq!(rust.key, go.key, "cache key mismatch for {case:?}");
        assert_eq!(rust.label_id_b64, go.label_id_b64, "label id for {case:?}");
        assert_eq!(rust.label_len, go.label_len, "label len for {case:?}");
    }

    // Snappy block format and the extended zstd/s2/none envelope must be
    // byte-exact with Go dskit compression.
    let payloads = [
        b"".to_vec(),
        b"hello world hello world hello world".to_vec(),
        (0u8..=255).collect::<Vec<_>>(),
        vec![7u8; 100_000],
    ];
    let req = CompressionReq {
        values: payloads.iter().map(|p| std_b64(p)).collect(),
    };
    let go: CompressionResp = invoke_oracle("compression-snappy", &req).expect("snappy oracle");
    assert!(go.error.is_empty(), "go snappy error: {}", go.error);
    for (i, value) in payloads.iter().enumerate() {
        let rust = mimir_cache::compression::encode_snappy(value);
        assert_eq!(std_b64(&rust), go.snappy_b64[i], "snappy encoding {i}");
        assert_eq!(
            mimir_cache::compression::decode_snappy(&rust).expect("decode"),
            *value,
            "snappy roundtrip {i}"
        );
        // Rust envelope decode must accept the Go dskit bytes.
        let raw = base64::engine::general_purpose::STANDARD
            .decode(&go.snappy_b64[i])
            .unwrap();
        assert_eq!(
            mimir_cache::compression::decode_value(&raw).expect("decode_value"),
            *value
        );
    }
    let decode_req = CompressionResp {
        snappy_b64: go.snappy_b64.clone(),
        ..CompressionResp::default()
    };
    let go_decoded: CompressionResp =
        invoke_oracle("compression-snappy-decode", &decode_req).expect("snappy decode oracle");
    assert_eq!(go_decoded.decoded, go.decoded, "go decode response");
}

fn thanos_json(meta: &mimir_storage::shipper::BlockMeta) -> ThanosMetaJson {
    ThanosMetaJson {
        block_id: meta.ulid.to_string(),
        min_time: meta.min_time,
        max_time: meta.max_time,
        version: meta.thanos.version,
        num_series: meta.stats.num_series,
        level: meta.compaction.level,
        hints: meta.compaction.hints.clone(),
        labels: meta.thanos.labels.clone().into_iter().collect(),
        source: meta.thanos.source.as_str().to_string(),
        segment_files: meta.thanos.segment_files.clone(),
    }
}

#[tokio::test]
async fn slice2_bucket_index_bidirectional_matches_go() {
    use mimir_storage::bucket::{
        read_tenant_deletion_mark, write_tenant_deletion_mark, BucketClient, TenantDeletionMark,
    };
    use mimir_storage::tsdb_blocks::bucketindex::{
        read_index, write_index, Block, BlockDeletionMark, BlockDeletionMarks, Blocks, Index,
    };
    use std::collections::BTreeMap;

    oracle_bin_ready();
    let dir = tempfile::tempdir().expect("tempdir");
    let dir_path = dir.path().to_string_lossy().to_string();
    let user = "tenant-a";
    let block1 = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let block2 = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
    let mark1 = "01ARZ3NDEKTSV4RRFFQ69G5FAX";
    let mark2 = "01ARZ3NDEKTSV4RRFFQ69G5FAY";

    let go_req = BucketIndexReq {
        dir: dir_path.clone(),
        user_id: user.into(),
        version: 2,
        updated_at: 1_700_000_000_123,
        blocks: vec![
            BucketBlockJson {
                block_id: block1.into(),
                min_time: -100,
                max_time: 200,
                segments_format: "1b6d".into(),
                segments_num: 3,
                uploaded_at: 111,
                compactor_shard_id: "1_of_4".into(),
                source: "compactor".into(),
                compaction_level: 2,
                out_of_order: true,
                num_series: 42,
                labels: BTreeMap::from([("cluster".into(), "us-east".into())]),
            },
            BucketBlockJson {
                block_id: block2.into(),
                min_time: 0,
                max_time: 0,
                source: "receive-source".into(),
                ..BucketBlockJson::default()
            },
        ],
        marks: vec![
            BucketMarkJson {
                block_id: mark1.into(),
                deletion_time: 999,
            },
            BucketMarkJson {
                block_id: mark2.into(),
                deletion_time: 1_700_000_000,
            },
        ],
        tenant_mark: Some(1_700_000_000),
        tenant_finished: Some(1_700_000_100),
        ..BucketIndexReq::default()
    };

    let go_write: BucketIndexResp =
        invoke_oracle("bucket-index-write", &go_req).expect("go bucket-index-write");
    assert_eq!(go_write.version, 2);
    assert_eq!(go_write.updated_at, 1_700_000_000_123);
    assert_eq!(go_write.gzip_name, "bucket-index.json");
    assert_eq!(go_write.block_ulids, vec![block1, block2]);
    assert_eq!(go_write.mark_ulids, vec![mark1, mark2]);
    assert_eq!(go_write.tenant_mark, Some(1_700_000_000));
    assert_eq!(go_write.tenant_finished, Some(1_700_000_100));
    assert_eq!(go_write.thanos_meta[0].hints, vec!["from-out-of-order"]);
    assert_eq!(go_write.thanos_meta[0].version, 1);
    assert_eq!(
        go_write.thanos_meta[0].segment_files,
        vec!["000001", "000002", "000003"]
    );
    assert_eq!(go_write.thanos_meta[1].source, "receive-source");

    let bucket = BucketClient::new_filesystem(dir.path()).expect("fs bucket");
    let idx = read_index(&bucket, user)
        .await
        .expect("rust reads Go index");
    assert_eq!(idx.version, 2);
    assert_eq!(idx.updated_at, 1_700_000_000_123);
    assert_eq!(idx.blocks.0.len(), 2);
    assert_eq!(idx.blocks.0[0].id, block1.parse::<ulid::Ulid>().unwrap());
    assert_eq!(idx.blocks.0[0].min_time, -100);
    assert_eq!(idx.blocks.0[0].max_time, 200);
    assert_eq!(idx.blocks.0[0].segments_num, 3);
    assert_eq!(idx.blocks.0[0].compactor_shard_id, "1_of_4");
    assert_eq!(idx.blocks.0[0].source, "compactor");
    assert_eq!(idx.blocks.0[0].compaction_level, 2);
    assert!(idx.blocks.0[0].out_of_order);
    assert_eq!(idx.blocks.0[0].num_series, 42);
    assert_eq!(
        idx.blocks.0[0].labels.get("cluster").map(String::as_str),
        Some("us-east")
    );
    assert_eq!(idx.block_deletion_marks.0.len(), 2);
    assert_eq!(idx.block_deletion_marks.0[0].deletion_time, 999);
    assert_eq!(idx.block_deletion_marks.0[1].deletion_time, 1_700_000_000);
    assert_eq!(
        thanos_json(&idx.blocks.0[0].thanos_meta()),
        go_write.thanos_meta[0]
    );
    assert_eq!(
        thanos_json(&idx.blocks.0[1].thanos_meta()),
        go_write.thanos_meta[1]
    );

    let tenant_mark = read_tenant_deletion_mark(&bucket, user)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        tenant_mark,
        TenantDeletionMark {
            deletion_time: 1_700_000_000,
            finished_time: 1_700_000_100
        }
    );

    // Direction 2: Rust writes; Go reads, including tenant deletion marks.
    let rust_index = Index {
        version: 2,
        updated_at: 1_800_000_000_456,
        blocks: Blocks(vec![
            Block {
                id: block2.parse::<ulid::Ulid>().unwrap(),
                min_time: i64::MIN / 2,
                max_time: i64::MAX / 2,
                segments_format: "1b6d".into(),
                segments_num: 2,
                uploaded_at: 222,
                compactor_shard_id: String::new(),
                source: "compactor.repair".into(),
                compaction_level: 7,
                out_of_order: false,
                num_series: u64::MAX / 2,
                labels: BTreeMap::from([("z".into(), "last".into()), ("a".into(), "first".into())]),
            },
            Block {
                id: block1.parse::<ulid::Ulid>().unwrap(),
                ..Block::default()
            },
        ]),
        block_deletion_marks: BlockDeletionMarks(vec![BlockDeletionMark {
            id: mark1.parse::<ulid::Ulid>().unwrap(),
            deletion_time: -5,
        }]),
    };
    write_index(&bucket, user, &rust_index)
        .await
        .expect("rust writes index");
    write_tenant_deletion_mark(
        &bucket,
        user,
        &TenantDeletionMark {
            deletion_time: 1_800_000_000,
            finished_time: 0,
        },
    )
    .await
    .unwrap();

    let go_read: BucketIndexResp = invoke_oracle(
        "bucket-index-verify",
        &BucketIndexReq {
            dir: dir_path.clone(),
            user_id: user.into(),
            ..BucketIndexReq::default()
        },
    )
    .expect("go reads Rust index");
    assert_eq!(go_read.version, 2);
    assert_eq!(go_read.updated_at, 1_800_000_000_456);
    assert_eq!(go_read.blocks.len(), 2);
    assert_eq!(go_read.blocks[0].block_id, block2);
    assert_eq!(go_read.blocks[0].min_time, i64::MIN / 2);
    assert_eq!(go_read.blocks[0].max_time, i64::MAX / 2);
    assert_eq!(go_read.blocks[0].segments_num, 2);
    assert_eq!(go_read.blocks[0].source, "compactor.repair");
    assert_eq!(go_read.blocks[0].compaction_level, 7);
    assert_eq!(go_read.blocks[0].num_series, u64::MAX / 2);
    assert_eq!(
        go_read.blocks[0].labels.get("a").map(String::as_str),
        Some("first")
    );
    assert_eq!(go_read.blocks[1].block_id, block1);
    assert_eq!(go_read.blocks[1].min_time, 0);
    assert_eq!(go_read.marks[0].block_id, mark1);
    assert_eq!(go_read.marks[0].deletion_time, -5);
    assert_eq!(go_read.tenant_mark, Some(1_800_000_000));
    assert_eq!(go_read.thanos_meta[0].version, 1);
    assert_eq!(
        go_read.thanos_meta[0].segment_files,
        vec!["000001", "000002"]
    );
    assert_eq!(go_read.thanos_meta[0].source, "compactor.repair");

    // Go's own round-trip encoder must also reproduce the same semantic index.
    let go_round: BucketIndexResp = invoke_oracle(
        "bucket-index-roundtrip",
        &BucketIndexReq {
            dir: dir_path.clone(),
            user_id: user.into(),
            blocks: go_req.blocks.clone(),
            marks: go_req.marks.clone(),
            version: 1,
            updated_at: -9,
            ..BucketIndexReq::default()
        },
    )
    .expect("go roundtrip");
    assert_eq!(go_round.version, 1);
    assert_eq!(go_round.updated_at, -9);
    assert_eq!(go_round.block_ulids, vec![block1, block2]);
    assert_eq!(go_round.mark_ulids, vec![mark1, mark2]);
    let raw: serde_json::Value = serde_json::from_str(&go_round.raw_json).expect("go raw json");
    assert_eq!(raw["version"], 1);
    assert_eq!(raw["updated_at"], -9);
    assert_eq!(raw["blocks"][0]["block_id"], block1);
    assert_eq!(raw["blocks"][0]["segments_format"], "1b6d");
    assert_eq!(raw["blocks"][1]["source"], "receive-source");
    assert_eq!(
        raw["block_deletion_marks"][1]["deletion_time"],
        1_700_000_000
    );
}

fn ts_to_proto(ts: &Option<TimestampJson>) -> Option<prost_types::Timestamp> {
    ts.as_ref().map(|t| prost_types::Timestamp {
        seconds: t.seconds,
        nanos: t.nanos,
    })
}

fn ts_from_proto(ts: Option<prost_types::Timestamp>) -> Option<TimestampJson> {
    ts.map(|t| TimestampJson {
        seconds: t.seconds,
        nanos: t.nanos,
    })
}

fn decode_b64(value: &str) -> Vec<u8> {
    if value.is_empty() {
        return Vec::new();
    }
    base64::engine::general_purpose::STANDARD
        .decode(value)
        .expect("valid base64")
}

fn encode_b64(value: &[u8]) -> String {
    if value.is_empty() {
        return String::new();
    }
    std_b64(value)
}

fn nflog_to_proto(entry: &NflogEntryJson) -> mimir_alertmanager::nflog::nflogpb::Entry {
    use mimir_alertmanager::nflog::nflogpb::receiver_data_value::Value;
    use mimir_alertmanager::nflog::nflogpb::{Receiver, ReceiverDataValue};
    let mut out = mimir_alertmanager::nflog::nflogpb::Entry {
        group_key: decode_b64(&entry.group_key_b64),
        receiver: entry.receiver.as_ref().map(|r| Receiver {
            group_name: r.group_name.clone(),
            integration: r.integration.clone(),
            idx: r.idx,
        }),
        group_hash: decode_b64(&entry.group_hash_b64),
        resolved: entry.resolved,
        timestamp: ts_to_proto(&entry.timestamp),
        firing_alerts: entry.firing_alerts.clone(),
        resolved_alerts: entry.resolved_alerts.clone(),
        receiver_data: Default::default(),
    };
    for (key, value) in &entry.receiver_data {
        let value = match value.kind.as_str() {
            "str" => Some(Value::StrVal(value.str.clone())),
            "int" => Some(Value::IntVal(value.int)),
            "double" => Some(Value::DoubleVal(value.double)),
            _ => None,
        };
        out.receiver_data
            .insert(key.clone(), ReceiverDataValue { value });
    }
    out
}

fn nflog_from_proto(entry: &mimir_alertmanager::nflog::nflogpb::Entry) -> NflogEntryJson {
    use mimir_alertmanager::nflog::nflogpb::receiver_data_value::Value;
    let mut out = NflogEntryJson {
        group_key_b64: encode_b64(&entry.group_key),
        receiver: entry.receiver.as_ref().map(|r| ReceiverJson {
            group_name: r.group_name.clone(),
            integration: r.integration.clone(),
            idx: r.idx,
        }),
        group_hash_b64: encode_b64(&entry.group_hash),
        resolved: entry.resolved,
        timestamp: ts_from_proto(entry.timestamp),
        firing_alerts: entry.firing_alerts.clone(),
        resolved_alerts: entry.resolved_alerts.clone(),
        receiver_data: Default::default(),
    };
    for (key, value) in &entry.receiver_data {
        let data = match &value.value {
            Some(Value::StrVal(v)) => ReceiverDataJson {
                kind: "str".into(),
                str: v.clone(),
                ..ReceiverDataJson::default()
            },
            Some(Value::IntVal(v)) => ReceiverDataJson {
                kind: "int".into(),
                int: *v,
                ..ReceiverDataJson::default()
            },
            Some(Value::DoubleVal(v)) => ReceiverDataJson {
                kind: "double".into(),
                double: *v,
                ..ReceiverDataJson::default()
            },
            None => ReceiverDataJson::default(),
        };
        out.receiver_data.insert(key.clone(), data);
    }
    out
}

fn silence_to_proto(silence: &SilenceJson) -> mimir_alertmanager::silence::silencepb::Silence {
    use mimir_alertmanager::silence::silencepb::{Comment, Matcher, MatcherSet};
    let matchers = |list: &[MatcherJson]| -> Vec<Matcher> {
        list.iter()
            .map(|m| Matcher {
                r#type: m.match_type as i32,
                name: m.name.clone(),
                pattern: m.pattern.clone(),
            })
            .collect()
    };
    mimir_alertmanager::silence::silencepb::Silence {
        id: silence.id.clone(),
        matchers: matchers(&silence.matchers),
        starts_at: ts_to_proto(&silence.starts_at),
        ends_at: ts_to_proto(&silence.ends_at),
        updated_at: ts_to_proto(&silence.updated_at),
        comments: silence
            .comments
            .iter()
            .map(|c| Comment {
                author: c.author.clone(),
                comment: c.comment.clone(),
                timestamp: ts_to_proto(&c.timestamp),
            })
            .collect(),
        created_by: silence.created_by.clone(),
        comment: silence.comment.clone(),
        annotations: silence.annotations.clone().into_iter().collect(),
        matcher_sets: silence
            .matcher_sets
            .iter()
            .map(|s| MatcherSet {
                matchers: matchers(&s.matchers),
            })
            .collect(),
        receiver_matcher_sets: silence
            .receiver_matcher_sets
            .iter()
            .map(|s| MatcherSet {
                matchers: matchers(&s.matchers),
            })
            .collect(),
    }
}

fn silence_from_proto(silence: &mimir_alertmanager::silence::silencepb::Silence) -> SilenceJson {
    let matcher_json = |m: &mimir_alertmanager::silence::silencepb::Matcher| MatcherJson {
        match_type: m.r#type as i64,
        name: m.name.clone(),
        pattern: m.pattern.clone(),
    };
    SilenceJson {
        id: silence.id.clone(),
        matchers: silence.matchers.iter().map(matcher_json).collect(),
        starts_at: ts_from_proto(silence.starts_at),
        ends_at: ts_from_proto(silence.ends_at),
        updated_at: ts_from_proto(silence.updated_at),
        comments: silence
            .comments
            .iter()
            .map(|c| CommentJson {
                author: c.author.clone(),
                comment: c.comment.clone(),
                timestamp: ts_from_proto(c.timestamp),
            })
            .collect(),
        created_by: silence.created_by.clone(),
        comment: silence.comment.clone(),
        annotations: silence
            .annotations
            .clone()
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>(),
        matcher_sets: silence
            .matcher_sets
            .iter()
            .map(|s| MatcherSetJson {
                matchers: s.matchers.iter().map(matcher_json).collect(),
            })
            .collect(),
        receiver_matcher_sets: silence
            .receiver_matcher_sets
            .iter()
            .map(|s| MatcherSetJson {
                matchers: s.matchers.iter().map(matcher_json).collect(),
            })
            .collect(),
    }
}

fn full_state_to_proto(state: &FullStateJson) -> mimir_alertmanager::clusterpb::FullState {
    mimir_alertmanager::clusterpb::FullState {
        parts: state
            .parts
            .iter()
            .map(|p| mimir_alertmanager::clusterpb::Part {
                key: p.key.clone(),
                data: decode_b64(&p.data_b64),
            })
            .collect(),
    }
}

fn full_state_from_proto(state: &mimir_alertmanager::clusterpb::FullState) -> FullStateJson {
    FullStateJson {
        parts: state
            .parts
            .iter()
            .map(|p| PartJson {
                key: p.key.clone(),
                data_b64: encode_b64(&p.data),
            })
            .collect(),
    }
}

fn zero_time_ts() -> Option<TimestampJson> {
    Some(TimestampJson {
        seconds: -62_135_596_800,
        nanos: 0,
    })
}

fn alertmanager_rust_encode(req: &AlertmanagerReq) -> Vec<u8> {
    use prost::Message;
    match req.kind.as_str() {
        "nflog_entry" => nflog_to_proto(req.nflog_entry.as_ref().unwrap()).encode_to_vec(),
        "mesh_entry" => {
            let mesh = req.mesh_entry.as_ref().unwrap();
            mimir_alertmanager::nflog::nflogpb::MeshEntry {
                entry: mesh.entry.as_ref().map(nflog_to_proto),
                expires_at: ts_to_proto(&mesh.expires_at),
            }
            .encode_to_vec()
        }
        "silence" => {
            let mut silence = req.silence.clone().unwrap();
            if req.zero_time {
                silence.starts_at = zero_time_ts();
                silence.ends_at = zero_time_ts();
                silence.updated_at = zero_time_ts();
            }
            silence_to_proto(&silence).encode_to_vec()
        }
        "mesh_silence" => {
            let mesh = req.mesh_silence.as_ref().unwrap();
            let mut silence = mesh.silence.clone();
            if req.zero_time {
                if let Some(s) = silence.as_mut() {
                    s.starts_at = zero_time_ts();
                    s.ends_at = zero_time_ts();
                    s.updated_at = zero_time_ts();
                }
            }
            mimir_alertmanager::silence::silencepb::MeshSilence {
                silence: silence.as_ref().map(silence_to_proto),
                expires_at: ts_to_proto(&mesh.expires_at),
            }
            .encode_to_vec()
        }
        "full_state" => full_state_to_proto(req.full_state.as_ref().unwrap()).encode_to_vec(),
        "alertmanager_update_response" => mimir_alertmanager::alertmanagerpb::UpdateStateResponse {
            status: req.update_status.unwrap_or(0),
            error: req.update_error.clone(),
        }
        .encode_to_vec(),
        "alertmanager_read_response" => mimir_alertmanager::alertmanagerpb::ReadStateResponse {
            status: req.read_status.unwrap_or(1),
            error: req.read_error.clone(),
            state: req.read_state.as_ref().map(full_state_to_proto),
        }
        .encode_to_vec(),
        other => panic!("unknown alertmanager kind {other}"),
    }
}

fn alertmanager_rust_decode(req: &AlertmanagerReq) -> AlertmanagerReq {
    use prost::Message;
    let data = decode_b64(&req.data_b64);
    let mut out = AlertmanagerReq {
        kind: req.kind.clone(),
        ..AlertmanagerReq::default()
    };
    match req.kind.as_str() {
        "nflog_entry" => {
            let msg = mimir_alertmanager::nflog::nflogpb::Entry::decode(data.as_slice())
                .expect("decode nflog entry");
            out.nflog_entry = Some(nflog_from_proto(&msg));
        }
        "mesh_entry" => {
            let msg = mimir_alertmanager::nflog::nflogpb::MeshEntry::decode(data.as_slice())
                .expect("decode mesh entry");
            out.mesh_entry = Some(MeshEntryJson {
                entry: msg.entry.as_ref().map(nflog_from_proto),
                expires_at: ts_from_proto(msg.expires_at),
            });
        }
        "silence" => {
            let msg = mimir_alertmanager::silence::silencepb::Silence::decode(data.as_slice())
                .expect("decode silence");
            out.silence = Some(silence_from_proto(&msg));
        }
        "mesh_silence" => {
            let msg = mimir_alertmanager::silence::silencepb::MeshSilence::decode(data.as_slice())
                .expect("decode mesh silence");
            out.mesh_silence = Some(MeshSilenceJson {
                silence: msg.silence.as_ref().map(silence_from_proto),
                expires_at: ts_from_proto(msg.expires_at),
            });
        }
        "full_state" => {
            let msg = mimir_alertmanager::clusterpb::FullState::decode(data.as_slice())
                .expect("decode full state");
            out.full_state = Some(full_state_from_proto(&msg));
        }
        "alertmanager_update_response" => {
            let msg =
                mimir_alertmanager::alertmanagerpb::UpdateStateResponse::decode(data.as_slice())
                    .expect("decode update");
            out.update_status = Some(msg.status);
            out.update_error = msg.error;
        }
        "alertmanager_read_response" => {
            let msg =
                mimir_alertmanager::alertmanagerpb::ReadStateResponse::decode(data.as_slice())
                    .expect("decode read");
            out.read_status = Some(msg.status);
            out.read_error = msg.error;
            out.read_state = msg.state.as_ref().map(full_state_from_proto);
        }
        other => panic!("unknown alertmanager kind {other}"),
    }
    out
}

fn check_alertmanager_roundtrip(req: &AlertmanagerReq) {
    let go_encoded: AlertmanagerResp =
        invoke_oracle("alertmanager-encode", req).expect("go alertmanager-encode");
    assert!(
        go_encoded.error.is_empty(),
        "go error: {}",
        go_encoded.error
    );

    // Go encode -> Go decode is the canonical semantic expectation.
    let go_decoded: AlertmanagerResp = invoke_oracle(
        "alertmanager-decode",
        &AlertmanagerReq {
            kind: req.kind.clone(),
            data_b64: go_encoded.data_b64.clone(),
            ..AlertmanagerReq::default()
        },
    )
    .expect("go alertmanager-decode");
    assert!(
        go_decoded.error.is_empty(),
        "go decode error: {}",
        go_decoded.error
    );
    let go_decoded = go_decoded.decoded.unwrap();

    // Go bytes must decode identically in Rust.
    let rust_decoded = alertmanager_rust_decode(&AlertmanagerReq {
        kind: req.kind.clone(),
        data_b64: go_encoded.data_b64.clone(),
        ..AlertmanagerReq::default()
    });
    assert_eq!(
        rust_decoded.nflog_entry, go_decoded.nflog_entry,
        "{} rust decode",
        req.kind
    );
    assert_eq!(
        rust_decoded.mesh_entry, go_decoded.mesh_entry,
        "{} rust decode",
        req.kind
    );
    assert_eq!(
        rust_decoded.silence, go_decoded.silence,
        "{} rust decode",
        req.kind
    );
    assert_eq!(
        rust_decoded.mesh_silence, go_decoded.mesh_silence,
        "{} rust decode",
        req.kind
    );
    assert_eq!(
        rust_decoded.full_state, go_decoded.full_state,
        "{} rust decode",
        req.kind
    );
    assert_eq!(
        rust_decoded.update_status, go_decoded.update_status,
        "{} rust decode",
        req.kind
    );
    assert_eq!(
        rust_decoded.update_error, go_decoded.update_error,
        "{} rust decode",
        req.kind
    );
    assert_eq!(
        rust_decoded.read_status, go_decoded.read_status,
        "{} rust decode",
        req.kind
    );
    assert_eq!(
        rust_decoded.read_error, go_decoded.read_error,
        "{} rust decode",
        req.kind
    );
    assert_eq!(
        rust_decoded.read_state, go_decoded.read_state,
        "{} rust decode",
        req.kind
    );

    // Rust bytes must decode identically in Go. Protobuf has multiple valid
    // encodings (e.g. empty map values); semantic equality is the contract.
    let rust_bytes = alertmanager_rust_encode(req);
    let rust_via_go: AlertmanagerResp = invoke_oracle(
        "alertmanager-decode",
        &AlertmanagerReq {
            kind: req.kind.clone(),
            data_b64: encode_b64(&rust_bytes),
            ..AlertmanagerReq::default()
        },
    )
    .expect("go decode rust bytes");
    assert!(
        rust_via_go.error.is_empty(),
        "go decode rust error: {}",
        rust_via_go.error
    );
    let rust_via_go = rust_via_go.decoded.unwrap();
    assert_eq!(
        rust_via_go.nflog_entry, go_decoded.nflog_entry,
        "{} rust encode",
        req.kind
    );
    assert_eq!(
        rust_via_go.mesh_entry, go_decoded.mesh_entry,
        "{} rust encode",
        req.kind
    );
    assert_eq!(
        rust_via_go.silence, go_decoded.silence,
        "{} rust encode",
        req.kind
    );
    assert_eq!(
        rust_via_go.mesh_silence, go_decoded.mesh_silence,
        "{} rust encode",
        req.kind
    );
    assert_eq!(
        rust_via_go.full_state, go_decoded.full_state,
        "{} rust encode",
        req.kind
    );
    assert_eq!(
        rust_via_go.update_status, go_decoded.update_status,
        "{} rust encode",
        req.kind
    );
    assert_eq!(
        rust_via_go.update_error, go_decoded.update_error,
        "{} rust encode",
        req.kind
    );
    assert_eq!(
        rust_via_go.read_status, go_decoded.read_status,
        "{} rust encode",
        req.kind
    );
    assert_eq!(
        rust_via_go.read_error, go_decoded.read_error,
        "{} rust encode",
        req.kind
    );
    assert_eq!(
        rust_via_go.read_state, go_decoded.read_state,
        "{} rust encode",
        req.kind
    );
}

#[test]
fn slice3_alertmanager_protobuf_matches_go_bidirectionally() {
    oracle_bin_ready();

    let rich_nflog = NflogEntryJson {
        group_key_b64: std_b64(b"group-key:{}/{alertname=~\"foo.*\"}"),
        receiver: Some(ReceiverJson {
            group_name: "default".into(),
            integration: "email".into(),
            idx: 7,
        }),
        group_hash_b64: std_b64(&[0, 1, 2, 255, 254]),
        resolved: true,
        timestamp: Some(TimestampJson {
            seconds: 1_700_000_000,
            nanos: 123_456_789,
        }),
        firing_alerts: vec![0, 1, u64::MAX],
        resolved_alerts: vec![9, 8],
        receiver_data: [
            (
                "str".to_string(),
                ReceiverDataJson {
                    kind: "str".into(),
                    str: "value".into(),
                    ..ReceiverDataJson::default()
                },
            ),
            (
                "int".to_string(),
                ReceiverDataJson {
                    kind: "int".into(),
                    int: -42,
                    ..ReceiverDataJson::default()
                },
            ),
            (
                "double".to_string(),
                ReceiverDataJson {
                    kind: "double".into(),
                    double: -0.5,
                    ..ReceiverDataJson::default()
                },
            ),
            ("empty".to_string(), ReceiverDataJson::default()),
        ]
        .into_iter()
        .collect(),
    };
    check_alertmanager_roundtrip(&AlertmanagerReq {
        kind: "nflog_entry".into(),
        nflog_entry: Some(rich_nflog.clone()),
        ..AlertmanagerReq::default()
    });
    check_alertmanager_roundtrip(&AlertmanagerReq {
        kind: "nflog_entry".into(),
        nflog_entry: Some(NflogEntryJson {
            timestamp: None,
            ..NflogEntryJson::default()
        }),
        ..AlertmanagerReq::default()
    });
    check_alertmanager_roundtrip(&AlertmanagerReq {
        kind: "mesh_entry".into(),
        mesh_entry: Some(MeshEntryJson {
            entry: Some(rich_nflog.clone()),
            expires_at: Some(TimestampJson {
                seconds: 1_800_000_000,
                nanos: 1,
            }),
        }),
        ..AlertmanagerReq::default()
    });

    let rich_silence = SilenceJson {
        id: "silence-1".into(),
        matchers: vec![
            MatcherJson {
                match_type: 0,
                name: "alertname".into(),
                pattern: "HighErrors".into(),
            },
            MatcherJson {
                match_type: 1,
                name: "job".into(),
                pattern: "api".into(),
            },
            MatcherJson {
                match_type: 2,
                name: "instance".into(),
                pattern: "i-.*".into(),
            },
            MatcherJson {
                match_type: 3,
                name: "cluster".into(),
                pattern: "dev-.*".into(),
            },
        ],
        starts_at: Some(TimestampJson {
            seconds: 1_700_000_000,
            nanos: 10,
        }),
        ends_at: Some(TimestampJson {
            seconds: 1_700_003_600,
            nanos: 20,
        }),
        updated_at: Some(TimestampJson {
            seconds: 1_700_000_100,
            nanos: 30,
        }),
        comments: vec![CommentJson {
            author: "oncall".into(),
            comment: "maintenance".into(),
            timestamp: Some(TimestampJson {
                seconds: 1_700_000_000,
                nanos: 0,
            }),
        }],
        created_by: "alice".into(),
        comment: "legacy comment".into(),
        annotations: [("summary".to_string(), "silence summary".to_string())]
            .into_iter()
            .collect(),
        matcher_sets: vec![MatcherSetJson {
            matchers: vec![
                MatcherJson {
                    match_type: 0,
                    name: "a".into(),
                    pattern: "b".into(),
                },
                MatcherJson {
                    match_type: 2,
                    name: "c".into(),
                    pattern: "d.*".into(),
                },
            ],
        }],
        receiver_matcher_sets: vec![
            MatcherSetJson {
                matchers: vec![MatcherJson {
                    match_type: 0,
                    name: "receiver".into(),
                    pattern: "ops".into(),
                }],
            },
            MatcherSetJson { matchers: vec![] },
        ],
    };
    check_alertmanager_roundtrip(&AlertmanagerReq {
        kind: "silence".into(),
        silence: Some(rich_silence.clone()),
        ..AlertmanagerReq::default()
    });
    // Go's zero time.Time is year 1 and marshals as seconds=-62135596800,
    // which differs from a nil/absent timestamp.
    check_alertmanager_roundtrip(&AlertmanagerReq {
        kind: "silence".into(),
        silence: Some(SilenceJson {
            id: "zero-time".into(),
            matchers: rich_silence.matchers.clone(),
            created_by: "bob".into(),
            ..SilenceJson::default()
        }),
        zero_time: true,
        ..AlertmanagerReq::default()
    });
    check_alertmanager_roundtrip(&AlertmanagerReq {
        kind: "mesh_silence".into(),
        mesh_silence: Some(MeshSilenceJson {
            silence: Some(rich_silence.clone()),
            expires_at: Some(TimestampJson {
                seconds: 1_900_000_000,
                nanos: 999_999_999,
            }),
        }),
        ..AlertmanagerReq::default()
    });

    let state = FullStateJson {
        parts: vec![
            PartJson {
                key: "nflog".into(),
                data_b64: std_b64(&[0, 255, 1, 2, 3]),
            },
            PartJson {
                key: "silences".into(),
                data_b64: std_b64(b"payload"),
            },
        ],
    };
    check_alertmanager_roundtrip(&AlertmanagerReq {
        kind: "full_state".into(),
        full_state: Some(state.clone()),
        ..AlertmanagerReq::default()
    });
    check_alertmanager_roundtrip(&AlertmanagerReq {
        kind: "alertmanager_update_response".into(),
        update_status: Some(2),
        update_error: "merge failed".into(),
        ..AlertmanagerReq::default()
    });
    check_alertmanager_roundtrip(&AlertmanagerReq {
        kind: "alertmanager_read_response".into(),
        read_status: Some(1),
        read_state: Some(state),
        ..AlertmanagerReq::default()
    });
    check_alertmanager_roundtrip(&AlertmanagerReq {
        kind: "alertmanager_read_response".into(),
        read_status: Some(3),
        read_error: "user not found".into(),
        ..AlertmanagerReq::default()
    });
}

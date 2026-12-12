//! 1:1 ports of cmd/metaconvert/main_test.go's two upstream test functions.
//!
//! Ported from github.com/grafana/mimir/cmd/metaconvert/main_test.go.

use std::collections::BTreeMap;

use mimir_common::logging::{LogFormat, LogLevel};
use mimir_metaconvert::logging::{ConvertLogger, SharedBuffer};
use mimir_storage::bucket::BucketClient;
use mimir_storage::shipper::{
    download_meta, BlockMeta, BlockMetaCompaction, SourceType, ThanosDownsample, ThanosMeta,
    META_FILENAME,
};
use ulid::Ulid;

// Upstream: cmd/metaconvert/main_test.go::TestConvertTenantBlocks
#[tokio::test]
async fn test_convert_tenant_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let bkt = BucketClient::new_filesystem(dir.path()).unwrap();
    let ctx_bucket = bkt.clone();

    let block_with_no_labels_but_many_other_fields = Ulid::from_parts(1, 0);
    let block_with_wrong_tenant = Ulid::from_parts(2, 0);
    let block_with_many_mimir_labels = Ulid::from_parts(3, 0);
    let block_with_no_changes_required = Ulid::from_parts(4, 0);

    const TENANT: &str = "target_tenant";

    let input_metas = input_metas(
        block_with_no_labels_but_many_other_fields,
        block_with_wrong_tenant,
        block_with_many_mimir_labels,
        block_with_no_changes_required,
    );

    for (b, m) in &input_metas {
        upload_metadata_with_source(&ctx_bucket, *b, m, source_for(*b)).await;
    }

    let logs = SharedBuffer::default();
    let logger = ConvertLogger::new(LogFormat::Logfmt, LogLevel::Info, Box::new(logs.clone()));

    mimir_metaconvert::convert_tenant_blocks(&bkt, TENANT, false, &logger)
        .await
        .unwrap();

    let mut expected = input_metas.clone();
    expected
        .get_mut(&block_with_wrong_tenant)
        .unwrap()
        .thanos
        .labels
        .clear();
    expected
        .get_mut(&block_with_many_mimir_labels)
        .unwrap()
        .thanos
        .labels = BTreeMap::from([("__compactor_shard_id__".to_string(), "1_of_10".to_string())]);
    expected
        .get_mut(&block_with_no_changes_required)
        .unwrap()
        .thanos
        .labels
        .clear();

    for (b, m) in &expected {
        let meta = download_meta_with_source(&ctx_bucket, *b, source_for(*b)).await;
        assert_eq!(&meta, m, "{b}");
    }

    assert_eq!(
        logs.contents().trim().lines().collect::<Vec<_>>(),
        vec![
            "level=info tenant=target_tenant msg=\"no changes required\" block=00000000010000000000000000",
            "level=warn tenant=target_tenant msg=\"removing unknown label\" block=00000000020000000000000000 label=__org_id__ value=\"wrong tenant\"",
            "level=warn tenant=target_tenant msg=\"removing unknown label\" block=00000000020000000000000000 label=test value=label",
            "level=info tenant=target_tenant msg=\"changes required, uploading meta.json file\" block=00000000020000000000000000",
            "level=info tenant=target_tenant msg=\"meta.json file uploaded successfully\" block=00000000020000000000000000",
            "level=warn tenant=target_tenant msg=\"removing unknown label\" block=00000000030000000000000000 label=__ingester_id__ value=ingester-1",
            "level=warn tenant=target_tenant msg=\"removing unknown label\" block=00000000030000000000000000 label=__org_id__ value=fake",
            "level=info tenant=target_tenant msg=\"changes required, uploading meta.json file\" block=00000000030000000000000000",
            "level=info tenant=target_tenant msg=\"meta.json file uploaded successfully\" block=00000000030000000000000000",
            "level=warn tenant=target_tenant msg=\"removing unknown label\" block=00000000040000000000000000 label=__org_id__ value=target_tenant",
            "level=info tenant=target_tenant msg=\"changes required, uploading meta.json file\" block=00000000040000000000000000",
            "level=info tenant=target_tenant msg=\"meta.json file uploaded successfully\" block=00000000040000000000000000",
        ],
        "logs:\n{}",
        logs.contents()
    );
}

// Upstream: cmd/metaconvert/main_test.go::TestConvertTenantBlocksDryMode
#[tokio::test]
async fn test_convert_tenant_blocks_dry_mode() {
    let dir = tempfile::tempdir().unwrap();
    let bkt = BucketClient::new_filesystem(dir.path()).unwrap();
    let ctx_bucket = bkt.clone();

    let block_with_no_labels_but_many_other_fields = Ulid::from_parts(1, 0);
    let block_with_wrong_tenant = Ulid::from_parts(2, 0);
    let block_with_many_mimir_labels = Ulid::from_parts(3, 0);
    let block_with_no_changes_required = Ulid::from_parts(4, 0);

    const TENANT: &str = "target_tenant";

    let input_metas = input_metas(
        block_with_no_labels_but_many_other_fields,
        block_with_wrong_tenant,
        block_with_many_mimir_labels,
        block_with_no_changes_required,
    );

    for (b, m) in &input_metas {
        upload_metadata_with_source(&ctx_bucket, *b, m, source_for(*b)).await;
    }

    let logs = SharedBuffer::default();
    let logger = ConvertLogger::new(LogFormat::Logfmt, LogLevel::Info, Box::new(logs.clone()));

    mimir_metaconvert::convert_tenant_blocks(&bkt, TENANT, true, &logger)
        .await
        .unwrap();

    // Dry mode leaves every object byte-for-byte untouched.
    for (b, m) in &input_metas {
        let meta = download_meta_with_source(&ctx_bucket, *b, source_for(*b)).await;
        assert_eq!(&meta, m);
    }

    assert_eq!(
        logs.contents().trim().lines().collect::<Vec<_>>(),
        vec![
            "level=info tenant=target_tenant msg=\"no changes required\" block=00000000010000000000000000",
            "level=warn tenant=target_tenant msg=\"removing unknown label\" block=00000000020000000000000000 label=__org_id__ value=\"wrong tenant\"",
            "level=warn tenant=target_tenant msg=\"removing unknown label\" block=00000000020000000000000000 label=test value=label",
            "level=warn tenant=target_tenant msg=\"changes required, not uploading back due to dry run\" block=00000000020000000000000000",
            "level=warn tenant=target_tenant msg=\"removing unknown label\" block=00000000030000000000000000 label=__ingester_id__ value=ingester-1",
            "level=warn tenant=target_tenant msg=\"removing unknown label\" block=00000000030000000000000000 label=__org_id__ value=fake",
            "level=warn tenant=target_tenant msg=\"changes required, not uploading back due to dry run\" block=00000000030000000000000000",
            "level=warn tenant=target_tenant msg=\"removing unknown label\" block=00000000040000000000000000 label=__org_id__ value=target_tenant",
            "level=warn tenant=target_tenant msg=\"changes required, not uploading back due to dry run\" block=00000000040000000000000000",
        ],
        "logs:\n{}",
        logs.contents()
    );
}

fn input_metas(
    block_with_no_labels_but_many_other_fields: Ulid,
    block_with_wrong_tenant: Ulid,
    block_with_many_mimir_labels: Ulid,
    block_with_no_changes_required: Ulid,
) -> BTreeMap<Ulid, BlockMeta> {
    let tenant = "target_tenant";
    let base = |ulid| BlockMeta {
        ulid,
        min_time: 0,
        max_time: 0,
        stats: Default::default(),
        compaction: BlockMetaCompaction::default(),
        version: 0,
        out_of_order: false,
        thanos: ThanosMeta::default(),
    };
    BTreeMap::from([
        (
            block_with_no_labels_but_many_other_fields,
            BlockMeta {
                ulid: block_with_no_labels_but_many_other_fields,
                min_time: 100,
                max_time: 200,
                stats: Default::default(),
                compaction: BlockMetaCompaction {
                    level: 5,
                    sources: vec![block_with_no_labels_but_many_other_fields],
                    ..Default::default()
                },
                version: 1,
                out_of_order: false,
                thanos: ThanosMeta {
                    version: 10,
                    labels: BTreeMap::new(),
                    downsample: ThanosDownsample { resolution: 15 },
                    source: SourceType::Empty,
                    segment_files: Vec::new(),
                    files: Vec::new(),
                },
            },
        ),
        (
            block_with_wrong_tenant,
            BlockMeta {
                thanos: ThanosMeta {
                    labels: BTreeMap::from([
                        ("test".to_string(), "label".to_string()),
                        ("__org_id__".to_string(), "wrong tenant".to_string()),
                    ]),
                    ..Default::default()
                },
                ..base(block_with_wrong_tenant)
            },
        ),
        (
            block_with_many_mimir_labels,
            BlockMeta {
                thanos: ThanosMeta {
                    labels: BTreeMap::from([
                        ("__org_id__".to_string(), "fake".to_string()),
                        ("__compactor_shard_id__".to_string(), "1_of_10".to_string()),
                        ("__ingester_id__".to_string(), "ingester-1".to_string()),
                    ]),
                    ..Default::default()
                },
                ..base(block_with_many_mimir_labels)
            },
        ),
        (
            block_with_no_changes_required,
            BlockMeta {
                thanos: ThanosMeta {
                    labels: BTreeMap::from([("__org_id__".to_string(), tenant.to_string())]),
                    ..Default::default()
                },
                ..base(block_with_no_changes_required)
            },
        ),
    ])
}

fn source_for(id: Ulid) -> Option<&'static str> {
    (id == Ulid::from_parts(1, 0)).then_some("ingester")
}

async fn upload_metadata_with_source(
    bucket: &BucketClient,
    id: Ulid,
    meta: &BlockMeta,
    source: Option<&str>,
) {
    let body = match source {
        Some(source) => mimir_metaconvert::encode_meta_json_with_source(meta, source).unwrap(),
        None => mimir_metaconvert::encode_meta_json(meta).unwrap(),
    };
    bucket
        .upload(&format!("{id}/{META_FILENAME}"), body)
        .await
        .unwrap();
}

async fn download_meta_with_source(
    bucket: &BucketClient,
    id: Ulid,
    source: Option<&str>,
) -> BlockMeta {
    match download_meta(bucket, id).await {
        Ok(meta) => meta,
        Err(_) => {
            let raw = bucket
                .download(&format!("{id}/{META_FILENAME}"))
                .await
                .unwrap();
            let mut value: serde_json::Value = serde_json::from_slice(&raw).unwrap();
            assert_eq!(
                value.pointer("/thanos/source").and_then(|v| v.as_str()),
                source
            );
            value["thanos"]["source"] = serde_json::Value::String(String::new());
            serde_json::from_value(value).unwrap()
        }
    }
}

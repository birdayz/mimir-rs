#![allow(non_snake_case)]

//! Upstream: pkg/compactor/block_upload_test.go (9 tests)

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::{to_bytes, Body};
use axum::http::StatusCode;
use mimir_compactor::block_upload::{
    BlockUploadSettings, BlockUploadState, StaticBlockUploadConfigProvider, UPLOADING_META_FILENAME,
};
use mimir_storage::shipper::{BlockFile, BlockMeta, ThanosMeta, META_FILENAME};
use mimir_storage::BucketClient;
use ulid::Ulid;

fn id(s: &str) -> Ulid {
    Ulid::from_string(s).expect("ulid")
}

fn temp_bucket() -> (tempfile::TempDir, BucketClient) {
    let dir = tempfile::tempdir().expect("tempdir");
    let bucket = BucketClient::new_filesystem(dir.path()).expect("bucket");
    (dir, bucket)
}

fn provider() -> Arc<StaticBlockUploadConfigProvider> {
    let mut p = StaticBlockUploadConfigProvider::default();
    p.block_upload_enabled.insert("test".to_string(), true);
    p.block_upload_enabled.insert("tenant".to_string(), true);
    Arc::new(p)
}

fn state(bucket: BucketClient, cfg: Arc<StaticBlockUploadConfigProvider>) -> Arc<BlockUploadState> {
    Arc::new(BlockUploadState::new(
        bucket,
        cfg,
        BlockUploadSettings {
            block_ranges: vec![
                Duration::from_secs(2 * 3600),
                Duration::from_secs(12 * 3600),
                Duration::from_secs(24 * 3600),
            ],
            data_dir: tempfile::tempdir()
                .expect("tempdir")
                .keep()
                .to_string_lossy()
                .into_owned(),
            max_validation_concurrency: 1,
        },
    ))
}

fn meta(block_id: Ulid, min_time: i64, max_time: i64) -> BlockMeta {
    BlockMeta {
        ulid: block_id,
        min_time,
        max_time,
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
            files: vec![
                BlockFile {
                    rel_path: META_FILENAME.to_string(),
                    size_bytes: 0,
                },
                BlockFile {
                    rel_path: "index".to_string(),
                    size_bytes: 1,
                },
                BlockFile {
                    rel_path: "chunks/000001".to_string(),
                    size_bytes: 1024,
                },
            ],
        },
    }
}

async fn call(
    state: Arc<BlockUploadState>,
    _method: &str,
    uri: &str,
    tenant: Option<&str>,
    body: impl Into<Body>,
) -> (StatusCode, String) {
    let block = uri
        .split("/api/v1/upload/block/")
        .nth(1)
        .and_then(|rest| rest.split('/').next())
        .unwrap_or("")
        .split('?')
        .next()
        .unwrap_or("")
        .to_string();
    let mut headers = axum::http::HeaderMap::new();
    if let Some(tenant) = tenant {
        headers.insert("X-Scope-OrgID", tenant.parse().expect("header"));
    }
    let body_bytes = to_bytes(body.into(), usize::MAX).await.expect("body");
    if uri.ends_with("/start") {
        let resp = mimir_compactor::block_upload::start_block_upload_handler(
            axum::extract::State(state),
            axum::extract::Path(block),
            headers,
            body_bytes,
        )
        .await;
        let status = resp.status();
        let body = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
        return (status, String::from_utf8_lossy(&body).into_owned());
    }
    if uri.contains("/files") {
        let path = uri
            .split("path=")
            .nth(1)
            .map(|p| p.to_string())
            .unwrap_or_default();
        let path = percent_decode(&path);
        let resp = mimir_compactor::block_upload::upload_block_file_handler(
            axum::extract::State(state),
            axum::extract::Path(block),
            axum::extract::Query(mimir_compactor::block_upload::UploadFileQuery {
                path: Some(path),
            }),
            headers,
            Body::from(body_bytes),
        )
        .await;
        let status = resp.status();
        let body = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
        return (status, String::from_utf8_lossy(&body).into_owned());
    }
    if uri.ends_with("/finish") {
        let resp = mimir_compactor::block_upload::finish_block_upload_handler(
            axum::extract::State(state),
            axum::extract::Path(block),
            headers,
        )
        .await;
        let status = resp.status();
        let body = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
        return (status, String::from_utf8_lossy(&body).into_owned());
    }
    let resp = mimir_compactor::block_upload::get_block_upload_state_handler(
        axum::extract::State(state),
        axum::extract::Path(block),
        headers,
    )
    .await;
    let status = resp.status();
    let body = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
    (status, String::from_utf8_lossy(&body).into_owned())
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

// Upstream: pkg/compactor/block_upload_test.go::TestMultitenantCompactor_StartBlockUpload
#[tokio::test]
async fn TestMultitenantCompactor_StartBlockUpload() {
    let block = id("01G3FZ0JWJYJC0ZM6Y9778P6KD");
    let now = now_ms();
    let valid = meta(block, now - 1000, now);

    let large = BlockMeta {
        min_time: now - 25 * 3600 * 1000,
        max_time: now - 25 * 3600 * 1000 + 25 * 3600 * 1000,
        ..valid.clone()
    };
    let crossing = BlockMeta {
        min_time: (now / (24 * 3600 * 1000) - 2) * (24 * 3600 * 1000) + 12 * 3600 * 1000,
        max_time: (now / (24 * 3600 * 1000) - 2) * (24 * 3600 * 1000) + 36 * 3600 * 1000,
        ..valid.clone()
    };
    let boundary_min = (now / (24 * 3600 * 1000) - 2) * (24 * 3600 * 1000);
    let at_boundary = BlockMeta {
        min_time: boundary_min,
        max_time: boundary_min + 24 * 3600 * 1000,
        ..valid.clone()
    };

    struct Case {
        name: &'static str,
        tenant: Option<&'static str>,
        block: &'static str,
        body: Vec<u8>,
        retention: Duration,
        disable_upload: bool,
        max_size: i64,
        status: StatusCode,
        contains: &'static str,
    }
    let mut invalid_path = valid.clone();
    invalid_path.thanos.files = vec![BlockFile {
        rel_path: "chunks/invalid-file".to_string(),
        size_bytes: 1024,
    }];
    let mut downsampled = valid.clone();
    downsampled.thanos.downsample.resolution = 1000;
    let mut missing_size = valid.clone();
    missing_size.thanos.files.last_mut().unwrap().size_bytes = 0;
    let mut negative = valid.clone();
    negative.min_time = -1;
    negative.max_time = 0;
    let mut bad_version = valid.clone();
    bad_version.version = 0;
    let mut future = valid.clone();
    future.min_time = 1704915591000000;
    future.max_time = 1704915597000001;
    let mut bad_shard = valid.clone();
    bad_shard
        .thanos
        .labels
        .insert("__compactor_shard_id__".to_string(), "test".to_string());
    let mut different_id = valid.clone();
    different_id.ulid = id("11A2FZ0JWJYJC0ZM6Y9778P6KD");
    let mut empty_shard = valid.clone();
    empty_shard
        .thanos
        .labels
        .insert("__compactor_shard_id__".to_string(), String::new());
    let mut no_shard = valid.clone();
    no_shard.thanos.labels.clear();

    let valid_json = serde_json::to_vec(&valid).unwrap();
    let cases = vec![
        Case {
            name: "missing tenant ID",
            tenant: None,
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: valid_json.clone(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "invalid tenant ID",
        },
        Case {
            name: "missing block ID",
            tenant: Some("test"),
            block: "",
            body: valid_json.clone(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "invalid block ID",
        },
        Case {
            name: "invalid block ID",
            tenant: Some("test"),
            block: "1234",
            body: valid_json.clone(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "invalid block ID",
        },
        Case {
            name: "missing body",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: Vec::new(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "malformed request body",
        },
        Case {
            name: "malformed body",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: b"{".to_vec(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "malformed request body",
        },
        Case {
            name: "invalid file path",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&invalid_path).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "file with invalid path: chunks/invalid-file",
        },
        Case {
            name: "contains downsampled data",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&downsampled).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "block contains downsampled data",
        },
        Case {
            name: "missing file size",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&missing_size).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "file with invalid size: chunks/000001",
        },
        Case {
            name: "invalid minTime",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&negative).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "invalid minTime/maxTime: minTime=-1, maxTime=0",
        },
        Case {
            name: "maxTime before minTime",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&BlockMeta {
                min_time: 1,
                max_time: 0,
                ..valid.clone()
            })
            .unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "invalid minTime/maxTime: minTime=1, maxTime=0",
        },
        Case {
            name: "block before retention period",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&BlockMeta {
                min_time: 0,
                max_time: 1000,
                ..valid.clone()
            })
            .unwrap(),
            retention: Duration::from_secs(10),
            disable_upload: false,
            max_size: 0,
            status: StatusCode::UNPROCESSABLE_ENTITY,
            contains: "block max time (1970-01-01 00:00:01 +0000 UTC) older than retention period",
        },
        Case {
            name: "invalid version",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&bad_version).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "version must be 1",
        },
        Case {
            name: "block in the future",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&future).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "block time(s) greater than the present",
        },
        Case {
            name: "ignore retention period if == 0",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&BlockMeta {
                min_time: 0,
                max_time: 1000,
                ..valid.clone()
            })
            .unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::OK,
            contains: "",
        },
        Case {
            name: "ignore retention period if < 0",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&BlockMeta {
                min_time: 0,
                max_time: 1000,
                ..valid.clone()
            })
            .unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::OK,
            contains: "",
        },
        Case {
            name: "invalid compactor shard ID label",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&bad_shard).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "invalid __compactor_shard_id__ external label",
        },
        Case {
            name: "complete block already exists",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: valid_json.clone(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::CONFLICT,
            contains: "block already exists",
        },
        Case {
            name: "too large of a request body",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: vec![b'A'; 1024 * 1024 + 1],
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::PAYLOAD_TOO_LARGE,
            contains: "The block metadata was too large (maximum size allowed is 1048576 bytes)",
        },
        Case {
            name: "block upload disabled",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: valid_json.clone(),
            retention: Duration::ZERO,
            disable_upload: true,
            max_size: 0,
            status: StatusCode::BAD_REQUEST,
            contains: "block upload is disabled",
        },
        Case {
            name: "max block size exceeded",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: valid_json.clone(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 1,
            status: StatusCode::BAD_REQUEST,
            contains: "block exceeds the maximum block size limit of 1 bytes",
        },
        Case {
            name: "block with too big time range",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&large).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::UNPROCESSABLE_ENTITY,
            contains:
                "block duration (1d1h) is larger than max configured compactor time range (1d)",
        },
        Case {
            name: "block crossing the day boundary",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&crossing).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::UNPROCESSABLE_ENTITY,
            contains: "block time range crosses boundary of configured compactor time range (1d)",
        },
        Case {
            name: "block spanning entire max time range",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&at_boundary).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::OK,
            contains: "",
        },
        Case {
            name: "valid request",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: valid_json.clone(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::OK,
            contains: "",
        },
        Case {
            name: "valid request with empty compactor shard ID label",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&empty_shard).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::OK,
            contains: "",
        },
        Case {
            name: "valid request without compactor shard ID label",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&no_shard).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::OK,
            contains: "",
        },
        Case {
            name: "valid request with different block ID in meta file",
            tenant: Some("test"),
            block: "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            body: serde_json::to_vec(&different_id).unwrap(),
            retention: Duration::ZERO,
            disable_upload: false,
            max_size: 0,
            status: StatusCode::OK,
            contains: "",
        },
    ];

    for case in cases {
        let (_dir, bucket) = temp_bucket();
        if case.name == "complete block already exists" {
            bucket
                .for_user("test")
                .upload(
                    &format!("{}/{META_FILENAME}", case.block),
                    serde_json::to_vec(&valid).unwrap(),
                )
                .await
                .unwrap();
        }
        let mut cfg = StaticBlockUploadConfigProvider::default();
        cfg.block_upload_enabled
            .insert("test".to_string(), !case.disable_upload);
        cfg.retention_periods
            .insert("test".to_string(), case.retention);
        cfg.max_block_size_bytes
            .insert("test".to_string(), case.max_size);
        let state = state(bucket, Arc::new(cfg));
        let uri = if case.block.is_empty() {
            "/api/v1/upload/block//start".to_string()
        } else {
            format!("/api/v1/upload/block/{}/start", case.block)
        };
        let (status, body) = call(state.clone(), "POST", &uri, case.tenant, case.body).await;
        assert_eq!(status, case.status, "{}", case.name);
        if !case.contains.is_empty() {
            assert!(body.contains(case.contains), "{}: {body}", case.name);
        }
        if case.status == StatusCode::OK {
            let uploaded = bucket_download(
                state.bucket.for_user("test"),
                case.block,
                UPLOADING_META_FILENAME,
            )
            .await;
            let uploaded: serde_json::Value = serde_json::from_slice(&uploaded).unwrap();
            assert_eq!(uploaded["thanos"]["source"], "upload", "{}", case.name);
            assert_eq!(
                uploaded["compaction"]["sources"][0], case.block,
                "{}",
                case.name
            );
        }
    }
}

async fn bucket_download(bucket: BucketClient, block: &str, name: &str) -> Vec<u8> {
    bucket
        .download(&format!("{block}/{name}"))
        .await
        .expect("download")
        .to_vec()
}

// Upstream: pkg/compactor/block_upload_test.go::TestMultitenantCompactor_UploadBlockFile
#[tokio::test]
async fn TestMultitenantCompactor_UploadBlockFile() {
    let block = id("01G3FZ0JWJYJC0ZM6Y9778P6KD");
    let mut valid = meta(block, now_ms() - 1000, now_ms());
    valid.thanos.files = vec![
        BlockFile {
            rel_path: "index".to_string(),
            size_bytes: 1,
        },
        BlockFile {
            rel_path: "chunks/000001".to_string(),
            size_bytes: 7,
        },
    ];
    for (name, tenant, path, body, expected, expected_body) in [
        (
            "without tenant ID",
            None,
            "chunks/000001",
            "content",
            StatusCode::BAD_REQUEST,
            "invalid tenant ID",
        ),
        (
            "without block ID",
            Some("test"),
            "chunks/000001",
            "content",
            StatusCode::BAD_REQUEST,
            "invalid block ID",
        ),
        (
            "invalid block ID",
            Some("test"),
            "chunks/000001",
            "content",
            StatusCode::BAD_REQUEST,
            "invalid block ID",
        ),
        (
            "without path",
            Some("test"),
            "",
            "content",
            StatusCode::BAD_REQUEST,
            "missing or invalid file path",
        ),
        (
            "invalid path",
            Some("test"),
            "../chunks/000001",
            "content",
            StatusCode::BAD_REQUEST,
            "invalid path: \"../chunks/000001\"",
        ),
        (
            "empty file",
            Some("test"),
            "chunks/000001",
            "",
            StatusCode::BAD_REQUEST,
            "file cannot be empty",
        ),
        (
            "attempt block metadata file",
            Some("test"),
            META_FILENAME,
            "content",
            StatusCode::BAD_REQUEST,
            "meta.json is not allowed",
        ),
        (
            "attempt in-flight block metadata file",
            Some("test"),
            UPLOADING_META_FILENAME,
            "content",
            StatusCode::BAD_REQUEST,
            "invalid path: \"uploading-meta.json\"",
        ),
        (
            "block upload disabled",
            Some("test"),
            "chunks/000001",
            "content",
            StatusCode::BAD_REQUEST,
            "block upload is disabled",
        ),
        (
            "complete block already exists",
            Some("test"),
            "chunks/000001",
            "content",
            StatusCode::CONFLICT,
            "block already exists",
        ),
        (
            "missing in-flight meta file",
            Some("test"),
            "chunks/000001",
            "content",
            StatusCode::NOT_FOUND,
            "block upload not started",
        ),
        (
            "invalid file size",
            Some("test"),
            "chunks/000001",
            "contentcontent",
            StatusCode::BAD_REQUEST,
            "file size doesn't match meta.json",
        ),
        (
            "unexpected file",
            Some("test"),
            "chunks/111111",
            "content",
            StatusCode::BAD_REQUEST,
            "unexpected file",
        ),
        (
            "valid request",
            Some("test"),
            "chunks/000001",
            "content",
            StatusCode::OK,
            "",
        ),
        (
            "valid request, with unknown content-length",
            Some("test"),
            "chunks/000001",
            "content",
            StatusCode::OK,
            "",
        ),
    ] {
        let (_dir, bucket) = temp_bucket();
        if name == "complete block already exists" {
            bucket
                .for_user("test")
                .upload(&format!("{block}/{META_FILENAME}"), "x")
                .await
                .unwrap();
        } else if name != "missing in-flight meta file" {
            bucket
                .for_user("test")
                .upload(
                    &format!("{block}/{UPLOADING_META_FILENAME}"),
                    serde_json::to_vec(&valid).unwrap(),
                )
                .await
                .unwrap();
        }
        let mut cfg = StaticBlockUploadConfigProvider::default();
        cfg.block_upload_enabled
            .insert("test".to_string(), name != "block upload disabled");
        let st = state(bucket.clone(), Arc::new(cfg));
        let block_part = if name == "without block ID" {
            ""
        } else if name == "invalid block ID" {
            "1234"
        } else {
            "01G3FZ0JWJYJC0ZM6Y9778P6KD"
        };
        let uri = if block_part.is_empty() {
            format!("/api/v1/upload/block/files?path={}", urlencoding(path))
        } else {
            format!(
                "/api/v1/upload/block/{block_part}/files?path={}",
                urlencoding(path)
            )
        };
        let (status, response) = call(st, "POST", &uri, tenant, body).await;
        assert_eq!(status, expected, "{name}: {response}");
        if !expected_body.is_empty() {
            assert!(response.contains(expected_body), "{name}: {response}");
        }
        if status == StatusCode::OK {
            let got =
                bucket_download(bucket.for_user("test"), &block.to_string(), "chunks/000001").await;
            assert_eq!(got, b"content");
        }
    }

    // Multiple sequential uploads of the same file.
    let (_dir, bucket) = temp_bucket();
    bucket
        .for_user("test")
        .upload(
            &format!("{block}/{UPLOADING_META_FILENAME}"),
            serde_json::to_vec(&valid).unwrap(),
        )
        .await
        .unwrap();
    let st = state(bucket.clone(), provider());
    for content in ["aaaaaaa", "bbbbbbb"] {
        let uri = format!("/api/v1/upload/block/{block}/files?path=chunks/000001");
        let (status, _) = call(st.clone(), "POST", &uri, Some("test"), content).await;
        assert_eq!(status, StatusCode::OK);
    }
    assert_eq!(
        bucket_download(bucket.for_user("test"), &block.to_string(), "chunks/000001").await,
        b"bbbbbbb"
    );
}

fn urlencoding(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

// Upstream: pkg/compactor/block_upload_test.go::TestMultitenantCompactor_FinishBlockUpload
#[tokio::test]
async fn TestMultitenantCompactor_FinishBlockUpload() {
    let block = id("01G3FZ0JWJYJC0ZM6Y9778P6KD");
    let valid = meta(block, now_ms() - 1000, now_ms());
    for (
        name,
        tenant,
        block_part,
        setup,
        validation_enabled,
        max_concurrency,
        set_concurrency,
        ready,
        expected,
        expected_body,
    ) in [
        (
            "without tenant ID",
            None,
            "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            "none",
            false,
            0,
            0,
            true,
            StatusCode::BAD_REQUEST,
            "invalid tenant ID",
        ),
        (
            "without block ID",
            Some("test"),
            "",
            "none",
            false,
            0,
            0,
            true,
            StatusCode::BAD_REQUEST,
            "invalid block ID",
        ),
        (
            "invalid block ID",
            Some("test"),
            "1234",
            "none",
            false,
            0,
            0,
            true,
            StatusCode::BAD_REQUEST,
            "invalid block ID",
        ),
        (
            "block upload disabled",
            Some("test"),
            "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            "none",
            false,
            0,
            0,
            true,
            StatusCode::BAD_REQUEST,
            "block upload is disabled",
        ),
        (
            "complete block already exists",
            Some("test"),
            "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            "complete",
            false,
            0,
            0,
            true,
            StatusCode::CONFLICT,
            "block already exists",
        ),
        (
            "missing in-flight meta file",
            Some("test"),
            "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            "none",
            false,
            0,
            0,
            true,
            StatusCode::NOT_FOUND,
            "block upload not started",
        ),
        (
            "corrupt in-flight meta file",
            Some("test"),
            "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            "corrupt",
            false,
            0,
            0,
            true,
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal server error",
        ),
        (
            "uploading meta file fails",
            Some("test"),
            "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            "valid",
            false,
            0,
            0,
            true,
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal server error",
        ),
        (
            "too many concurrent validations",
            Some("test"),
            "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            "valid",
            true,
            2,
            2,
            true,
            StatusCode::TOO_MANY_REQUESTS,
            "too many block upload validations in progress, limit is 2",
        ),
        (
            "unlimited validation concurrency when limit is 0",
            Some("test"),
            "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            "valid",
            true,
            0,
            5,
            true,
            StatusCode::OK,
            "",
        ),
        (
            "compactor not yet started",
            Some("test"),
            "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            "none",
            false,
            0,
            0,
            false,
            StatusCode::SERVICE_UNAVAILABLE,
            "compactor not ready",
        ),
        (
            "valid request",
            Some("test"),
            "01G3FZ0JWJYJC0ZM6Y9778P6KD",
            "valid",
            false,
            0,
            0,
            true,
            StatusCode::OK,
            "",
        ),
    ] {
        let (_dir, bucket) = temp_bucket();
        if setup == "complete" {
            bucket
                .for_user("test")
                .upload(
                    &format!("{block}/{META_FILENAME}"),
                    serde_json::to_vec(&valid).unwrap(),
                )
                .await
                .unwrap();
        } else if setup == "valid" {
            upload_valid_files(&bucket, block, &valid).await;
        } else if setup == "corrupt" {
            bucket
                .for_user("test")
                .upload(&format!("{block}/{UPLOADING_META_FILENAME}"), "{")
                .await
                .unwrap();
        }
        if name == "uploading meta file fails" {
            let path = _dir
                .path()
                .join("test")
                .join(block.to_string())
                .join(META_FILENAME);
            let _ = std::fs::remove_file(&path);
            std::fs::create_dir_all(&path).unwrap();
        }
        let mut cfg = StaticBlockUploadConfigProvider::default();
        cfg.block_upload_enabled
            .insert("test".to_string(), name != "block upload disabled");
        cfg.validation_enabled
            .insert("test".to_string(), validation_enabled);
        let mut st = BlockUploadState::new(
            bucket.clone(),
            Arc::new(cfg),
            BlockUploadSettings {
                max_validation_concurrency: max_concurrency,
                ..Default::default()
            },
        );
        st.ready = ready;
        st.set_validations(set_concurrency);
        let st = Arc::new(st);
        let uri = if block_part.is_empty() {
            "/api/v1/upload/block//finish".to_string()
        } else {
            format!("/api/v1/upload/block/{block_part}/finish")
        };
        let (status, body) = call(st, "POST", &uri, tenant, "").await;
        assert_eq!(status, expected, "{name}: {body}");
        if !expected_body.is_empty() {
            assert!(body.contains(expected_body), "{name}: {body}");
        }
        if status == StatusCode::OK && !validation_enabled {
            assert!(bucket
                .for_user("test")
                .exists(&format!("{block}/{META_FILENAME}"))
                .await
                .unwrap());
        }
    }
}

async fn upload_valid_files(bucket: &BucketClient, block: Ulid, meta: &BlockMeta) {
    let user = bucket.for_user("test");
    user.upload(
        &format!("{block}/{UPLOADING_META_FILENAME}"),
        serde_json::to_vec(meta).unwrap(),
    )
    .await
    .unwrap();
    for file in &meta.thanos.files {
        if file.rel_path == META_FILENAME {
            continue;
        }
        user.upload(
            &format!("{block}/{}", file.rel_path),
            vec![0u8; file.size_bytes.max(0) as usize],
        )
        .await
        .unwrap();
    }
}

// Upstream: pkg/compactor/block_upload_test.go::TestMultitenantCompactor_ValidateAndComplete

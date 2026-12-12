//! Ports of Mimir `pkg/storage/tsdb/block/global_markers_test.go` and
//! `global_markers_bucket_client_test.go`.

use mimir_storage::bucket::{BucketClient, BucketError, ObjectUploadOptions, UploadCondition};
use mimir_storage::shipper::{DELETION_MARK_FILENAME, NO_COMPACT_MARK_FILENAME};
use mimir_storage::tsdb_blocks::block::markers::{
    deletion_mark_filepath, filter_supported_upload_options, get_global_mark_path_from_block_mark,
    is_deletion_mark, is_deletion_mark_filename, is_no_compact_mark, is_no_compact_mark_filename,
    list_block_deletion_marks, no_compact_mark_filepath, GlobalMarkersBucket,
    ObjectUploadOptionType,
};
use prometheus::Registry;
use std::collections::HashSet;
use tempfile::TempDir;
use ulid::Ulid;

fn id(n: u64) -> Ulid {
    Ulid::from_parts(n, 0)
}

fn fs_bucket() -> (BucketClient, TempDir) {
    let dir = TempDir::new().expect("tempdir");
    let bkt = BucketClient::new_filesystem(dir.path()).expect("filesystem bucket");
    (bkt, dir)
}

fn mark_cases(block_id: Ulid) -> Vec<(&'static str, String, String)> {
    vec![
        (
            "deletion mark",
            format!("{block_id}/{DELETION_MARK_FILENAME}"),
            deletion_mark_filepath(block_id),
        ),
        (
            "no compact",
            format!("{block_id}/{NO_COMPACT_MARK_FILENAME}"),
            no_compact_mark_filepath(block_id),
        ),
    ]
}

pub async fn verify_path_exists(bkt: &GlobalMarkersBucket, name: &str, expected: bool) {
    let ok = bkt.exists(name).await.expect("exists");
    assert_eq!(expected, ok, "{name}");
}

async fn verify_client_path_exists(bkt: &BucketClient, name: &str, expected: bool) {
    let ok = bkt.exists(name).await.expect("exists");
    assert_eq!(expected, ok, "{name}");
}

// Upstream: pkg/storage/tsdb/block/global_markers_test.go::TestDeletionMarkFilepath
#[test]
fn test_deletion_mark_filepath() {
    let b = id(1);
    assert_eq!(
        format!("markers/{b}-deletion-mark.json"),
        deletion_mark_filepath(b)
    );
}

// Upstream: pkg/storage/tsdb/block/global_markers_test.go::TestIsDeletionMarkFilename
#[test]
fn test_is_deletion_mark_filename() {
    let expected = id(1);
    assert!(!is_deletion_mark_filename("xxx").1);
    assert!(!is_deletion_mark_filename("xxx-deletion-mark.json").1);
    assert!(!is_deletion_mark_filename("tenant-deletion-mark.json").1);
    let (actual, ok) = is_deletion_mark_filename(&format!("{expected}-deletion-mark.json"));
    assert!(ok);
    assert_eq!(expected, actual);
}

// Upstream: pkg/storage/tsdb/block/global_markers_test.go::TestNoCompactMarkFilepath
#[test]
fn test_no_compact_mark_filepath() {
    let b = id(1);
    assert_eq!(
        format!("markers/{b}-no-compact-mark.json"),
        no_compact_mark_filepath(b)
    );
}

// Upstream: pkg/storage/tsdb/block/global_markers_test.go::TestIsNoCompactMarkFilename
#[test]
fn test_is_no_compact_mark_filename() {
    let expected = id(1);
    assert!(!is_no_compact_mark_filename("xxx").1);
    assert!(!is_no_compact_mark_filename("xxx-no-compact-mark.json").1);
    assert!(!is_no_compact_mark_filename("tenant-no-compact-mark.json").1);
    let (actual, ok) = is_no_compact_mark_filename(&format!("{expected}-no-compact-mark.json"));
    assert!(ok);
    assert_eq!(expected, actual);
}

// Upstream: pkg/storage/tsdb/block/global_markers_test.go::TestListBlockDeletionMarks
#[tokio::test]
async fn test_list_block_deletion_marks() {
    let (block1, block2, block3) = (id(1), id(2), id(3));

    // should return an empty map on empty bucket
    let (bkt, _d) = fs_bucket();
    let marks = list_block_deletion_marks(&bkt).await.expect("list");
    assert!(marks.is_empty());

    // should return a map with the locations of the block deletion marks found
    let (bkt, _d) = fs_bucket();
    bkt.upload(&deletion_mark_filepath(block1), "{}")
        .await
        .expect("upload");
    bkt.upload(&no_compact_mark_filepath(block2), "{}")
        .await
        .expect("upload");
    bkt.upload(&deletion_mark_filepath(block3), "{}")
        .await
        .expect("upload");
    let marks = list_block_deletion_marks(&bkt).await.expect("list");
    assert_eq!(HashSet::from([block1, block3]), marks);
}

// Upstream: pkg/storage/tsdb/block/global_markers_bucket_client_test.go::TestGlobalMarkersBucket_Delete_ShouldSucceedIfDeletionMarkDoesNotExistInTheBlockButExistInTheGlobalLocation
#[tokio::test]
async fn test_global_markers_bucket_delete_should_succeed_if_deletion_mark_does_not_exist_in_the_block_but_exist_in_the_global_location(
) {
    let block_id = id(1);
    for global_path in [
        deletion_mark_filepath(block_id),
        no_compact_mark_filepath(block_id),
    ] {
        let (bkt, _d) = fs_bucket();
        let bkt = GlobalMarkersBucket::new(bkt);

        bkt.upload(&global_path, b"{}").await.expect("upload");
        verify_path_exists(&bkt, &global_path, true).await;

        bkt.delete(&global_path).await.expect("delete");
        verify_path_exists(&bkt, &global_path, false).await;
    }
}

// Upstream: pkg/storage/tsdb/block/global_markers_bucket_client_test.go::TestGlobalMarkersBucket_DeleteShouldDeleteGlobalMarkIfBlockMarkerDoesntExist
#[tokio::test]
async fn test_global_markers_bucket_delete_should_delete_global_mark_if_block_marker_doesnt_exist()
{
    for (name, block_marker, global_marker) in mark_cases(id(1)) {
        let (bkt, _d) = fs_bucket();
        let bkt = GlobalMarkersBucket::new(bkt);

        bkt.upload(&global_marker, b"{}").await.expect(name);
        verify_path_exists(&bkt, &global_marker, true).await;

        bkt.delete(&block_marker).await.expect(name);
        verify_path_exists(&bkt, &global_marker, false).await;
    }
}

// Upstream: pkg/storage/tsdb/block/global_markers_bucket_client_test.go::TestUploadToGlobalMarkerPath
#[tokio::test]
async fn test_upload_to_global_marker_path() {
    for (name, block_marker, global_marker) in mark_cases(id(1)) {
        let (bkt, _d) = fs_bucket();
        let bkt = GlobalMarkersBucket::new(bkt);

        bkt.upload(&block_marker, b"mark file").await.expect(name);
        verify_path_exists(&bkt, &global_marker, true).await;
        let original = bkt.inner().download(&block_marker).await.expect("original");
        let global = bkt.inner().download(&global_marker).await.expect("global");
        assert_eq!(&original[..], b"mark file");
        assert_eq!(original, global);
    }
}

// Upstream: pkg/storage/tsdb/block/global_markers_bucket_client_test.go::TestGlobalMarkersBucket_UploadOptions
#[tokio::test]
async fn test_global_markers_bucket_upload_options() {
    // supported options exclude conditional options
    let parent = [
        ObjectUploadOptionType::ContentType,
        ObjectUploadOptionType::IfNotExists,
        ObjectUploadOptionType::IfMatch,
        ObjectUploadOptionType::IfNotMatch,
    ];
    assert_eq!(
        vec![ObjectUploadOptionType::ContentType],
        filter_supported_upload_options(&parent)
    );
    let wrapper = GlobalMarkersBucket::new(BucketClient::new_in_memory("inmem"));
    assert_eq!(
        vec![ObjectUploadOptionType::ContentType],
        wrapper.supported_object_upload_options()
    );

    // upload rejects conditional options without writing marker
    for (name, block_marker, global_marker) in mark_cases(id(1)) {
        let parent = BucketClient::new_in_memory("inmem");
        let bkt = GlobalMarkersBucket::new(parent.clone());

        let err = bkt
            .upload_with_options(
                &block_marker,
                b"mark file",
                ObjectUploadOptions {
                    content_type: None,
                    condition: Some(UploadCondition::IfNotExists),
                },
            )
            .await
            .expect_err(name);
        assert!(
            matches!(err, BucketError::UploadOptionInvalid(_)),
            "{err:?}"
        );

        verify_client_path_exists(&parent, &block_marker, false).await;
        verify_client_path_exists(&parent, &global_marker, false).await;
    }
}

// Upstream: pkg/storage/tsdb/block/global_markers_bucket_client_test.go::TestGlobalMarkersBucket_ExistShouldReportTrueOnlyIfBothExist
#[tokio::test]
async fn test_global_markers_bucket_exist_should_report_true_only_if_both_exist() {
    for (name, block_marker, global_marker) in mark_cases(id(1)) {
        let (bkt, _d) = fs_bucket();
        let bkt = GlobalMarkersBucket::new(bkt);

        bkt.upload(&global_marker, b"mark file").await.expect(name);
        verify_path_exists(&bkt, &global_marker, true).await;
        verify_path_exists(&bkt, &block_marker, false).await;

        bkt.upload(&block_marker, b"mark file").await.expect(name);
        verify_path_exists(&bkt, &global_marker, true).await;
        verify_path_exists(&bkt, &block_marker, true).await;

        bkt.delete(&global_marker).await.expect(name);
        verify_path_exists(&bkt, &global_marker, false).await;
        verify_path_exists(&bkt, &block_marker, false).await;
    }
}

// Upstream: pkg/storage/tsdb/block/global_markers_bucket_client_test.go::TestGlobalMarkersBucket_getGlobalMarkPathFromBlockMark
#[test]
fn test_global_markers_bucket_get_global_mark_path_from_block_mark() {
    let mut tests: Vec<(String, String)> = vec![
        (String::new(), String::new()),
        ("01FV060K6XXCS8BCD2CH6C3GBR/index".into(), String::new()),
    ];
    for marker in [DELETION_MARK_FILENAME, NO_COMPACT_MARK_FILENAME] {
        tests.push((marker.into(), String::new()));
        tests.push((
            format!("01FV060K6XXCS8BCD2CH6C3GBR/{marker}"),
            format!("markers/01FV060K6XXCS8BCD2CH6C3GBR-{marker}"),
        ));
        tests.push((
            format!("/path/to/01FV060K6XXCS8BCD2CH6C3GBR/{marker}"),
            format!("/path/to/markers/01FV060K6XXCS8BCD2CH6C3GBR-{marker}"),
        ));
        tests.push((format!("invalid-block-id/{marker}"), String::new()));
    }
    for (name, expected) in tests {
        assert_eq!(
            expected,
            get_global_mark_path_from_block_mark(&name),
            "{name:?}"
        );
    }
}

fn check_mark(f: fn(&str) -> (Ulid, bool), filename: &str) {
    let block1 = id(1);
    let tests = [
        (String::new(), false, Ulid::nil()),
        (filename.to_string(), false, Ulid::nil()),
        (format!("{block1}/index"), false, Ulid::nil()),
        (format!("{block1}/{filename}"), true, block1),
        (format!("/path/to/{block1}/{filename}"), true, block1),
    ];
    for (name, ok, expected) in tests {
        let (actual_id, actual_ok) = f(&name);
        assert_eq!(ok, actual_ok, "{name:?}");
        assert_eq!(expected, actual_id, "{name:?}");
    }
}

// Upstream: pkg/storage/tsdb/block/global_markers_bucket_client_test.go::TestGlobalMarkersBucket_isDeletionMark
#[test]
fn test_global_markers_bucket_is_deletion_mark() {
    check_mark(is_deletion_mark, "deletion-mark.json");
}

// Upstream: pkg/storage/tsdb/block/global_markers_bucket_client_test.go::TestGlobalMarkersBucket_isNoCompactMark
#[test]
fn test_global_markers_bucket_is_no_compact_mark() {
    check_mark(is_no_compact_mark, "no-compact-mark.json");
}

fn op_counter(reg: &Registry, family: &str, operation: &str) -> f64 {
    for mf in reg.gather() {
        if mf.get_name() != family {
            continue;
        }
        for m in mf.get_metric() {
            if m.get_label()
                .iter()
                .any(|l| l.get_name() == "operation" && l.get_value() == operation)
            {
                return m.get_counter().get_value();
            }
        }
    }
    panic!("metric {family}{{operation={operation}}} not found");
}

// Upstream: pkg/storage/tsdb/block/global_markers_bucket_client_test.go::TestBucketWithGlobalMarkers_ShouldWorkCorrectlyWithBucketMetrics
#[tokio::test]
async fn test_bucket_with_global_markers_should_work_correctly_with_bucket_metrics() {
    let reg = Registry::new();
    let (bkt, _d) = fs_bucket();
    let bkt = bkt.with_metrics(&reg, "test").expect("metrics");
    let bkt = GlobalMarkersBucket::new(bkt);
    let user_bkt = GlobalMarkersBucket::new(bkt.inner().for_user("user-1"));

    let err = user_bkt.get("does-not-exist").await.expect_err("missing");
    assert!(err.is_not_found());

    let ops = "thanos_objstore_bucket_operations_total";
    let fails = "thanos_objstore_bucket_operation_failures_total";
    for op in [
        "attributes",
        "delete",
        "exists",
        "get_range",
        "iter",
        "upload",
    ] {
        assert_eq!(0.0, op_counter(&reg, ops, op), "{op}");
        assert_eq!(0.0, op_counter(&reg, fails, op), "{op}");
    }
    assert_eq!(1.0, op_counter(&reg, ops, "get"));
    assert_eq!(1.0, op_counter(&reg, fails, "get"));

    let err = user_bkt
        .inner()
        .with_expected_not_found()
        .download("does-not-exist")
        .await
        .expect_err("missing");
    assert!(err.is_not_found());

    assert_eq!(2.0, op_counter(&reg, ops, "get"));
    assert_eq!(1.0, op_counter(&reg, fails, "get"));
    for op in [
        "attributes",
        "delete",
        "exists",
        "get_range",
        "iter",
        "upload",
    ] {
        assert_eq!(0.0, op_counter(&reg, ops, op), "{op}");
        assert_eq!(0.0, op_counter(&reg, fails, op), "{op}");
    }
}

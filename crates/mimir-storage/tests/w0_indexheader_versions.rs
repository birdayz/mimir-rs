//! Upstream tests for index-header version filenames and on-disk discovery.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/versions_test.go.

use std::collections::HashMap;
use std::fs;

use mimir_storage::indexheader::{
    index_header_filename, index_headers_on_disk, remove_index_headers, OnDiskIndexHeader,
    BINARY_FORMAT_V1, BINARY_FORMAT_V2, INDEX_HEADER_FILENAME, SPARSE_INDEX_HEADER_FILENAME,
};

fn write_file(path: impl AsRef<std::path::Path>, content: &str) {
    fs::write(path, content).unwrap();
}

#[test]
// Upstream: pkg/storage/indexheader/versions_test.go::TestIndexHeaderFilename
fn test_index_header_filename() {
    assert_eq!(
        INDEX_HEADER_FILENAME,
        index_header_filename(BINARY_FORMAT_V1)
    );
    assert_eq!("index-header-v2", index_header_filename(BINARY_FORMAT_V2));
    assert_eq!("index-header-v3", index_header_filename(3));
}

#[test]
// Upstream: pkg/storage/indexheader/versions_test.go::TestIndexHeadersOnDisk
fn test_index_headers_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    assert!(index_headers_on_disk(dir.path()).unwrap().is_empty());

    write_file(dir.path().join("index-header"), "v1");
    write_file(dir.path().join("index-header-v2"), "v2");
    write_file(dir.path().join("index-header-v9"), "v9");
    let headers = index_headers_on_disk(dir.path()).unwrap();
    let versions: HashMap<i32, String> = headers
        .into_iter()
        .map(|header| {
            (
                header.version,
                header
                    .path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
            )
        })
        .collect();
    assert_eq!(
        HashMap::from([
            (1, "index-header".to_string()),
            (2, "index-header-v2".to_string()),
            (9, "index-header-v9".to_string()),
        ]),
        versions
    );

    let dir = tempfile::tempdir().unwrap();
    for name in [
        SPARSE_INDEX_HEADER_FILENAME,
        "indexheader",
        "index-header-vN",
        "index-header-v2-extra",
        "meta.json",
        "index-header.tmp",
        "index-header-v2.tmp",
    ] {
        write_file(dir.path().join(name), "ignored");
    }
    fs::create_dir(dir.path().join("index-header-v2")).unwrap();
    assert!(index_headers_on_disk(dir.path()).unwrap().is_empty());
}

struct RemoveCase {
    extant_files: &'static [&'static str],
    files_outside: &'static [&'static str],
    remove: fn(&std::path::Path, &std::path::Path) -> Vec<OnDiskIndexHeader>,
    want_err: bool,
    remaining: &'static [&'static str],
}

#[test]
// Upstream: pkg/storage/indexheader/versions_test.go::TestRemoveIndexHeaders
fn test_remove_index_headers() {
    let cases = [
        RemoveCase {
            extant_files: &[
                "index-header",
                "index-header-v2",
                "index-header-v9",
                SPARSE_INDEX_HEADER_FILENAME,
            ],
            files_outside: &[],
            remove: |block_dir, _| {
                vec![
                    OnDiskIndexHeader {
                        version: BINARY_FORMAT_V1,
                        path: block_dir.join("index-header"),
                        info: fs::metadata(block_dir.join("index-header")).unwrap(),
                    },
                    OnDiskIndexHeader {
                        version: 9,
                        path: block_dir.join("index-header-v9"),
                        info: fs::metadata(block_dir.join("index-header-v9")).unwrap(),
                    },
                ]
            },
            want_err: false,
            remaining: &["index-header-v2", SPARSE_INDEX_HEADER_FILENAME],
        },
        RemoveCase {
            extant_files: &["index-header-v2"],
            files_outside: &[],
            remove: |_, _| Vec::new(),
            want_err: false,
            remaining: &["index-header-v2"],
        },
        RemoveCase {
            extant_files: &[],
            files_outside: &[],
            remove: |block_dir, _| {
                vec![OnDiskIndexHeader {
                    version: BINARY_FORMAT_V1,
                    path: block_dir.join("index-header"),
                    info: fs::metadata(block_dir).unwrap(),
                }]
            },
            want_err: false,
            remaining: &[],
        },
        RemoveCase {
            extant_files: &[],
            files_outside: &["index-header-v2"],
            remove: |_, outside_dir| {
                vec![OnDiskIndexHeader {
                    version: BINARY_FORMAT_V2,
                    path: outside_dir.join("index-header-v2"),
                    info: fs::metadata(outside_dir.join("index-header-v2")).unwrap(),
                }]
            },
            want_err: true,
            remaining: &[],
        },
    ];

    for case in cases {
        let block_dir = tempfile::tempdir().unwrap();
        let outside_dir = tempfile::tempdir().unwrap();
        for name in case.extant_files {
            write_file(block_dir.path().join(name), "content");
        }
        for name in case.files_outside {
            write_file(outside_dir.path().join(name), "content");
        }
        let to_remove = (case.remove)(block_dir.path(), outside_dir.path());
        let result = remove_index_headers(block_dir.path(), &to_remove);
        assert_eq!(case.want_err, result.is_err(), "{:?}", result.err());

        let mut remaining: Vec<String> = fs::read_dir(block_dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        remaining.sort();
        let mut expected = case.remaining.to_vec();
        expected.sort();
        assert_eq!(expected, remaining);
        for name in case.files_outside {
            assert!(outside_dir.path().join(name).exists());
        }
    }
}

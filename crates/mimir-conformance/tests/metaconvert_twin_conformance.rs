//! Go-vs-Rust twin-CLI conformance for metaconvert.
//!
//! Builds upstream cmd/metaconvert from .ref/mimir, runs both CLIs on identical filesystem
//! buckets, and asserts exit-code parity plus byte-equivalent meta.json files (including
//! -dry-run and error paths).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::OnceLock;

use mimir_common::logging::{LogFormat, LogLevel};
use mimir_storage::shipper::{
    BlockMeta, BlockMetaCompaction, SourceType, ThanosDownsample, ThanosMeta,
};
use ulid::Ulid;

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}

fn go_metaconvert() -> PathBuf {
    static BUILT: OnceLock<std::result::Result<PathBuf, String>> = OnceLock::new();
    match BUILT.get_or_init(|| {
        let root = workspace_root();
        let bin = mimir_conformance::oracle::go_helper_bin("metaconvert");
        if bin.exists() {
            return Ok(bin);
        }
        let status = Command::new("go")
            .arg("-C")
            .arg(root.join(".ref/mimir"))
            .args(["build", "-mod=vendor", "-o"])
            .arg(&bin)
            .arg("./cmd/metaconvert")
            .status()
            .map_err(|e| format!("run go build for metaconvert: {e}"))?;
        if !status.success() {
            return Err("go build metaconvert failed".to_string());
        }
        Ok(bin)
    }) {
        Ok(bin) => bin.clone(),
        Err(err) => panic!("{err}"),
    }
}

fn rust_metaconvert() -> PathBuf {
    let path = mimir_conformance::oracle::rust_debug_bin("metaconvert");
    assert!(
        path.exists(),
        "missing {}; build it with cargo build -p mimir-metaconvert",
        path.display()
    );
    path
}

fn run(bin: &Path, args: &[&str], cwd: &Path) -> Output {
    Command::new(bin)
        .args(args)
        .current_dir(cwd)
        .output()
        .unwrap_or_else(|e| panic!("run {}: {e}", bin.display()))
}

fn normalize_stderr(output: &Output, prog: &Path) -> String {
    let text = String::from_utf8_lossy(&output.stderr);
    let prog = prog.to_string_lossy();
    let text = text.replace(prog.as_ref(), "metaconvert");
    // Timestamps and caller information are intentionally not part of the conformance contract
    // for runtime logs; the upstream unit tests cover exact log messages without them.
    text.lines()
        .map(|line| {
            let line = if let Some(idx) = line.find("ts=") {
                let rest = &line[idx..];
                if let Some(sp) = rest.find(" caller=") {
                    let after_caller = &rest[sp + 1..];
                    if let Some(sp2) = after_caller.find(' ') {
                        return format!("{}{}", &line[..idx], &after_caller[sp2 + 1..]);
                    }
                }
                line
            } else {
                line
            };
            line.to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
        + if output.stderr.is_empty() { "" } else { "\n" }
}

fn write_fixture(root: &Path) {
    std::fs::create_dir_all(root).unwrap();
    std::fs::write(root.join("not-a-block.txt"), b"ignored").unwrap();
    let metas = fixture_metas();
    for (tenant, id, meta) in metas {
        let dir = root.join(tenant).join(id.to_string());
        std::fs::create_dir_all(&dir).unwrap();
        // Go's block.SourceType is an open string; exercise a source value that the
        // mimir_storage::shipper::SourceType enum does not contain.
        let body = if id == Ulid::from_parts(1, 0) {
            mimir_metaconvert::encode_meta_json_with_source(&meta, "ingester").unwrap()
        } else {
            mimir_metaconvert::encode_meta_json(&meta).unwrap()
        };
        std::fs::write(dir.join("meta.json"), body).unwrap();
    }
    // A meta.json with omitted fields is valid for Go's json.Unmarshal and must be converted
    // into the zero-value-filled full metadata, not skipped as a download error.
    let sparse_dir = root
        .join("target_tenant")
        .join(Ulid::from_parts(5, 0).to_string());
    std::fs::create_dir_all(&sparse_dir).unwrap();
    std::fs::write(
        sparse_dir.join("meta.json"),
        b"{\"ulid\":\"00000000050000000000000000\"}\n",
    )
    .unwrap();
}

fn fixture_metas() -> Vec<(&'static str, Ulid, BlockMeta)> {
    let no_labels = Ulid::from_parts(1, 0);
    let wrong_tenant = Ulid::from_parts(2, 0);
    let many_labels = Ulid::from_parts(3, 0);
    let shard_only = Ulid::from_parts(4, 0);
    let mut out = vec![
        (
            "target_tenant",
            no_labels,
            BlockMeta {
                ulid: no_labels,
                min_time: 100,
                max_time: 200,
                stats: Default::default(),
                compaction: BlockMetaCompaction {
                    level: 5,
                    sources: vec![no_labels],
                    ..Default::default()
                },
                version: 1,
                out_of_order: false,
                thanos: ThanosMeta {
                    version: 10,
                    labels: BTreeMap::new(),
                    downsample: ThanosDownsample { resolution: 15 },
                    source: SourceType::Empty,
                    segment_files: vec![],
                    files: vec![],
                },
            },
        ),
        (
            "target_tenant",
            wrong_tenant,
            BlockMeta {
                ulid: wrong_tenant,
                min_time: 0,
                max_time: 0,
                stats: Default::default(),
                compaction: BlockMetaCompaction::default(),
                version: 0,
                out_of_order: false,
                thanos: ThanosMeta {
                    labels: BTreeMap::from([
                        ("test".to_string(), "label".to_string()),
                        ("__org_id__".to_string(), "wrong tenant".to_string()),
                    ]),
                    ..Default::default()
                },
            },
        ),
        (
            "target_tenant",
            many_labels,
            BlockMeta {
                ulid: many_labels,
                min_time: 0,
                max_time: 0,
                stats: Default::default(),
                compaction: BlockMetaCompaction::default(),
                version: 0,
                out_of_order: false,
                thanos: ThanosMeta {
                    labels: BTreeMap::from([
                        ("__org_id__".to_string(), "fake".to_string()),
                        ("__compactor_shard_id__".to_string(), "1_of_10".to_string()),
                        ("__ingester_id__".to_string(), "ingester-1".to_string()),
                    ]),
                    ..Default::default()
                },
            },
        ),
        (
            "other_tenant",
            shard_only,
            BlockMeta {
                ulid: shard_only,
                min_time: 0,
                max_time: 0,
                stats: Default::default(),
                compaction: BlockMetaCompaction::default(),
                version: 0,
                out_of_order: false,
                thanos: ThanosMeta {
                    labels: BTreeMap::from([(
                        "__compactor_shard_id__".to_string(),
                        "2_of_10".to_string(),
                    )]),
                    ..Default::default()
                },
            },
        ),
    ];
    out.sort_by_key(|(_, id, _)| *id);
    out
}

fn copy_tree(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let target = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn meta_files(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    for entry in walk(root) {
        if entry.ends_with("meta.json") {
            out.insert(
                entry
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                std::fs::read(&entry).unwrap(),
            );
        }
    }
    out
}

fn walk(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                stack.push(path);
            } else {
                out.push(path);
            }
        }
    }
    out.sort();
    out
}

#[test]
fn twin_metaconvert_cli_and_meta_json_parity() {
    let go = go_metaconvert();
    let rust = rust_metaconvert();
    let tmp = tempfile::tempdir().unwrap();
    let go_root = tmp.path().join("go-bucket");
    let rust_root = tmp.path().join("rust-bucket");
    write_fixture(&go_root);
    copy_tree(&go_root, &rust_root);

    let go_out = run(
        &go,
        &[
            "-tenant",
            "target_tenant",
            "-filesystem.dir",
            go_root.to_str().unwrap(),
        ],
        tmp.path(),
    );
    let rust_out = run(
        &rust,
        &[
            "-tenant",
            "target_tenant",
            "-filesystem.dir",
            rust_root.to_str().unwrap(),
        ],
        tmp.path(),
    );

    assert_eq!(go_out.status.code(), rust_out.status.code());
    assert_eq!(go_out.status.code(), Some(0));
    assert_eq!(
        normalize_stderr(&go_out, &go),
        normalize_stderr(&rust_out, &rust),
        "runtime log mismatch"
    );
    assert_eq!(
        meta_files(&go_root),
        meta_files(&rust_root),
        "meta.json bytes differ"
    );
}

#[test]
fn twin_metaconvert_dry_run_parity() {
    let go = go_metaconvert();
    let rust = rust_metaconvert();
    let tmp = tempfile::tempdir().unwrap();
    let go_root = tmp.path().join("go-bucket");
    let rust_root = tmp.path().join("rust-bucket");
    write_fixture(&go_root);
    copy_tree(&go_root, &rust_root);
    let before = meta_files(&go_root);

    let go_out = run(
        &go,
        &[
            "-dry-run",
            "-tenant",
            "target_tenant",
            "-filesystem.dir",
            go_root.to_str().unwrap(),
        ],
        tmp.path(),
    );
    let rust_out = run(
        &rust,
        &[
            "-dry-run",
            "-tenant",
            "target_tenant",
            "-filesystem.dir",
            rust_root.to_str().unwrap(),
        ],
        tmp.path(),
    );

    assert_eq!(go_out.status.code(), rust_out.status.code());
    assert_eq!(go_out.status.code(), Some(0));
    assert_eq!(
        normalize_stderr(&go_out, &go),
        normalize_stderr(&rust_out, &rust),
        "dry-run log mismatch"
    );
    assert_eq!(meta_files(&go_root), before, "Go dry-run mutated meta.json");
    assert_eq!(
        meta_files(&rust_root),
        before,
        "Rust dry-run mutated meta.json"
    );
}

#[test]
fn twin_metaconvert_cli_errors_and_usage_parity() {
    let go = go_metaconvert();
    let rust = rust_metaconvert();
    let tmp = tempfile::tempdir().unwrap();

    let cases: &[&[&str]] = &[
        &["-h"],
        &["-unknown.flag"],
        &["-tenant"],
        &["-log.level=bogus"],
        &["-dry-run=bogus"],
    ];

    for args in cases {
        let go_out = run(&go, args, tmp.path());
        let rust_out = run(&rust, args, tmp.path());
        assert_eq!(
            go_out.status.code(),
            rust_out.status.code(),
            "exit code for {args:?}"
        );
        let go_text = normalize_stderr(&go_out, &go);
        let rust_text = normalize_stderr(&rust_out, &rust);
        // The usage text's first line contains argv[0]; normalize_stderr handles it. Both
        // binaries print the full flag defaults on parse errors.
        assert_eq!(go_text, rust_text, "stderr for {args:?}");
    }

    // No tenant.
    let go_out = run(&go, &[], tmp.path());
    let rust_out = run(&rust, &[], tmp.path());
    assert_eq!(go_out.status.code(), rust_out.status.code());
    assert_eq!(go_out.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&go_out.stderr),
        String::from_utf8_lossy(&rust_out.stderr)
    );

    // Positional arguments.
    let go_out = run(&go, &["extra"], tmp.path());
    let rust_out = run(&rust, &["extra"], tmp.path());
    assert_eq!(go_out.status.code(), rust_out.status.code());
    assert_eq!(go_out.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&go_out.stderr),
        String::from_utf8_lossy(&rust_out.stderr)
    );
}

// Keep the logging imports used by the fixture's parity contract explicit.
#[allow(dead_code)]
fn _logging_types(_: LogFormat, _: LogLevel) {}

//! Differential for pkg/storage/ingest/reader.go getStartOffset and reader_test.go.
use std::{fs, process::Command};

use mimir_conformance::oracle::workspace_root;
use serde_json::json;

#[path = "../../mimir-storage/tests/upstream_storage_part2_helpers.rs"]
mod helpers;
#[path = "../../mimir-storage/tests/replay/boundary.rs"]
mod replay;

#[tokio::test]
async fn replay_boundary() {
    let root = workspace_root();
    assert!(Command::new(root.join("scripts/fetch-upstream-mimir.sh"))
        .arg("--check")
        .status()
        .unwrap()
        .success());
    let upstream = root.join(".ref/mimir").canonicalize().unwrap();
    let pkg = upstream.join("pkg/storage/ingest");
    let tmp = tempfile::tempdir().unwrap();
    let reader = pkg.join("reader.go");
    let patched = tmp.path().join("reader.go");
    // Inject only the clock. Keep upstream's subtraction, Kafka timestamp
    // conversion, retries, and start/last offset calculation intact.
    let src = fs::read_to_string(&reader).unwrap();
    let cutoff = "time.Now().Add(-r.kafkaCfg.MaxReplayPeriod)";
    assert_eq!(src.matches(cutoff).count(), 1);
    let src = src.replace(cutoff, "replayNow.Add(-r.kafkaCfg.MaxReplayPeriod)");
    fs::write(&patched, format!("{src}\nvar replayNow time.Time\n")).unwrap();
    let overlay = tmp.path().join("overlay.json");
    let output = tmp.path().join("results.json");
    let files = json!({"Replace": {
        (reader.to_str().unwrap()): patched,
        (pkg.join("replay_boundary_test.go").to_str().unwrap()): root.join("tests/go-oracle/replay/boundary_test.go"),
    }});
    fs::write(&overlay, files.to_string()).unwrap();
    let status = Command::new("go")
        .current_dir(upstream)
        .args(["test", "-mod=vendor", "-count=1", "-overlay"])
        .arg(overlay)
        .args(["-run", "^TestReplayBoundaryOracle$", "./pkg/storage/ingest"])
        .env("REPLAY_OUTPUT", &output)
        .status()
        .unwrap();
    assert!(status.success());
    let go: serde_json::Value = serde_json::from_slice(&fs::read(output).unwrap()).unwrap();
    let tail_ms = go["Tail"].as_i64().unwrap();
    let mut rust = Vec::new();
    for (delta, extra) in [(0, 0), (1, 0), (0, 1)] {
        let ((start, last), lookups) = replay::run(tail_ms, delta, extra).await;
        rust.push(json!({"Start":start, "Last":last, "Lookups":lookups}));
    }
    assert_eq!(json!(rust), go["Results"]);
}

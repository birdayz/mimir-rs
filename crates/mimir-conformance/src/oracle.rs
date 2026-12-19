//! Helpers to locate, build, and invoke `target/go-oracle` and `target/go-mimir`.

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::OnceLock;

use anyhow::{bail, Context, Result};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

/// Returns the workspace root directory.
pub fn workspace_root() -> PathBuf {
    // CARGO_MANIFEST_DIR is crates/mimir-conformance
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("crates/mimir-conformance has workspace root two levels up")
        .to_path_buf()
}

/// Returns the effective Cargo target directory, matching Cargo’s CARGO_TARGET_DIR semantics.
pub fn cargo_target_dir() -> PathBuf {
    match std::env::var_os("CARGO_TARGET_DIR") {
        Some(dir) => {
            let path = PathBuf::from(dir);
            if path.is_absolute() {
                path
            } else {
                workspace_root().join(path)
            }
        }
        None => workspace_root().join("target"),
    }
}

/// Returns the path to a Rust binary in the debug profile.
pub fn rust_debug_bin(name: &str) -> PathBuf {
    cargo_target_dir().join("debug").join(name)
}

/// Returns the path to a Go helper binary.
pub fn go_helper_bin(name: &str) -> PathBuf {
    cargo_target_dir().join(format!("go-{name}"))
}

/// Returns the path to `target/go-oracle`.
pub fn go_oracle_bin() -> PathBuf {
    cargo_target_dir().join("go-oracle")
}

/// One `querier-error-type` oracle result. `retryable` is the frontend
/// `apierror.IsRetryableAPIErrorType` view; `blocks_store_should_retry` is the
/// store-gateway replica retry decision (`blocksStoreQuerier.shouldRetry`).
#[derive(Debug, Clone, Deserialize)]
pub struct QuerierErrorTypeResult {
    pub name: String,
    pub query_error_type: String,
    pub status: String,
    pub message: String,
    pub translated: String,
    #[serde(default)]
    pub retryable: bool,
    #[serde(default)]
    pub blocks_store_should_retry: bool,
}

#[derive(Debug, Deserialize)]
pub struct QuerierErrorTypeResponse {
    pub results: Vec<QuerierErrorTypeResult>,
}

/// Returns the path to `target/go-mimir`.
pub fn go_mimir_bin() -> PathBuf {
    cargo_target_dir().join("go-mimir")
}

/// Returns the path to `target/release/mimir`.
pub fn rust_mimir_release_bin() -> PathBuf {
    cargo_target_dir().join("release").join("mimir")
}

/// Ensures `target/release/mimir` exists, building it if missing.
pub fn ensure_rust_mimir_release_built() -> Result<PathBuf> {
    let bin = rust_mimir_release_bin();
    if bin.exists() {
        return Ok(bin);
    }
    let status = Command::new("cargo")
        .args(["build", "--release", "-p", "mimir-cmd"])
        .current_dir(workspace_root())
        .status()
        .context("failed to execute cargo build --release -p mimir-cmd")?;
    if !status.success() {
        bail!("cargo build --release -p mimir-cmd exited with status {status}");
    }
    Ok(bin)
}

fn binary_fresh_against_files(binary: &Path, inputs: &[PathBuf]) -> bool {
    let Ok(bin_mtime) = binary.metadata().and_then(|m| m.modified()) else {
        return false;
    };
    for input in inputs {
        let Ok(src_mtime) = input.metadata().and_then(|m| m.modified()) else {
            return false;
        };
        if src_mtime > bin_mtime {
            return false;
        }
    }
    true
}

fn oracle_sources_manifest_path(oracle: &Path) -> PathBuf {
    let mut os = oracle.as_os_str().to_os_string();
    os.push(".sources");
    PathBuf::from(os)
}

fn collect_go_source_names(oracle_dir: &Path) -> Option<Vec<String>> {
    let entries = std::fs::read_dir(oracle_dir).ok()?;
    let mut names = Vec::new();
    for entry in entries {
        let entry = entry.ok()?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("go") {
            names.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    names.sort();
    Some(names)
}

fn go_oracle_is_fresh_in(oracle: &Path, oracle_dir: &Path, extra_inputs: &[PathBuf]) -> bool {
    let Ok(oracle_mtime) = oracle.metadata().and_then(|m| m.modified()) else {
        return false;
    };
    if !binary_fresh_against_files(oracle, extra_inputs) {
        return false;
    }
    // Directory mtime detects deleted/added files even before a manifest exists.
    let Ok(dir_mtime) = oracle_dir.metadata().and_then(|m| m.modified()) else {
        return false;
    };
    if dir_mtime > oracle_mtime {
        return false;
    }
    let Some(go_names) = collect_go_source_names(oracle_dir) else {
        return false;
    };
    if go_names.is_empty() {
        return false;
    }
    // If a source-set manifest exists alongside the binary, require exact source-set equality
    // so deletions invalidate freshness even when VCS/copy restores directory mtimes.
    let manifest_path = oracle_sources_manifest_path(oracle);
    if manifest_path.exists() {
        let Ok(recorded) = std::fs::read_to_string(&manifest_path) else {
            return false;
        };
        if recorded != go_names.join("\n") {
            return false;
        }
    }
    for name in &go_names {
        let path = oracle_dir.join(name);
        let Ok(src_mtime) = path.metadata().and_then(|m| m.modified()) else {
            return false;
        };
        if src_mtime > oracle_mtime {
            return false;
        }
    }
    true
}

fn ensure_go_oracle_built_with(
    oracle: &Path,
    mimir: &Path,
    oracle_dir: &Path,
    upstream_pin: &Path,
    build_script: &Path,
    run_builder: impl FnOnce(&Path, bool) -> std::result::Result<(), String>,
) -> std::result::Result<PathBuf, String> {
    let shared_inputs = [upstream_pin.to_path_buf(), build_script.to_path_buf()];
    let mimir_fresh = mimir.exists() && binary_fresh_against_files(mimir, &shared_inputs);
    let oracle_fresh = oracle.exists() && go_oracle_is_fresh_in(oracle, oracle_dir, &shared_inputs);
    if oracle_fresh && mimir_fresh {
        return Ok(oracle.to_path_buf());
    }
    run_builder(build_script, !mimir_fresh)?;
    if let Some(go_names) = collect_go_source_names(oracle_dir) {
        let _ = std::fs::write(oracle_sources_manifest_path(oracle), go_names.join("\n"));
    }
    Ok(oracle.to_path_buf())
}

/// Ensures `target/go-oracle` (and `target/go-mimir`) exist and are up to date with
/// `tests/go-oracle/*.go`, `UPSTREAM_MIMIR`, and `scripts/build-go-oracle.sh`.
pub fn ensure_go_oracle_built() -> Result<PathBuf> {
    static BUILT: OnceLock<std::result::Result<PathBuf, String>> = OnceLock::new();
    match BUILT.get_or_init(|| {
        let root = workspace_root();
        let oracle = go_oracle_bin();
        let mimir = go_mimir_bin();
        let upstream_pin = root.join("UPSTREAM_MIMIR");
        let build_script = root.join("scripts").join("build-go-oracle.sh");
        let oracle_dir = root.join("tests").join("go-oracle");
        ensure_go_oracle_built_with(
            &oracle,
            &mimir,
            &oracle_dir,
            &upstream_pin,
            &build_script,
            |script, rebuild_mimir| {
                let mut cmd = Command::new(script);
                cmd.current_dir(&root);
                if rebuild_mimir {
                    cmd.arg("--rebuild-mimir");
                }
                let status = cmd
                    .status()
                    .map_err(|err| format!("failed to execute {}: {err}", script.display()))?;
                if !status.success() {
                    return Err(format!(
                        "{} exited with status {}",
                        script.display(),
                        status
                    ));
                }
                Ok(())
            },
        )
    }) {
        Ok(oracle) => Ok(oracle.clone()),
        Err(err) => bail!("{err}"),
    }
}

/// Invokes `target/go-oracle <subcommand>` with JSON on stdin and deserializes JSON from stdout.
pub fn invoke_oracle<Req: Serialize, Resp: DeserializeOwned>(
    subcommand: &str,
    req: &Req,
) -> Result<Resp> {
    let bin = ensure_go_oracle_built()?;
    let payload = serde_json::to_vec(req).context("serialize oracle request")?;

    let mut child = Command::new(&bin)
        .arg(subcommand)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("failed to spawn {} {}", bin.display(), subcommand))?;

    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(&payload).context("write oracle stdin")?;
    }

    let output = child
        .wait_with_output()
        .context("wait for go-oracle output")?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "go-oracle {} failed ({}): {}",
            subcommand,
            output.status,
            stderr.trim()
        );
    }

    serde_json::from_slice(&output.stdout).with_context(|| {
        format!(
            "decode go-oracle {} stdout: {}",
            subcommand,
            String::from_utf8_lossy(&output.stdout)
        )
    })
}

/// Invokes `target/go-mimir` with the given arguments and returns its combined output.
pub fn run_go_mimir(args: &[&str]) -> Result<std::process::Output> {
    let _ = ensure_go_oracle_built()?;
    let bin = go_mimir_bin();
    Command::new(&bin)
        .args(args)
        .output()
        .with_context(|| format!("failed to run {}", bin.display()))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelJson {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HashSeriesRequest {
    pub user_id: String,
    pub metric_name: String,
    pub labels: Vec<LabelJson>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HashSeriesResponse {
    pub shard_by_user: u32,
    pub shard_by_metric_name: u32,
    pub shard_by_all_labels: u32,
    pub prom_labels_hash: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct W7fLabelsRequest {
    pub sets: Vec<Vec<LabelJson>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct W7fLabelsResponse {
    pub hash: Vec<u64>,
    pub byte_size: Vec<usize>,
    #[serde(with = "base64_bytes_vec")]
    pub bytes: Vec<Vec<u8>>,
    pub compare: Vec<Vec<i32>>,
}

mod base64_bytes_vec {
    use base64::Engine as _;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(value: &[Vec<u8>], serializer: S) -> Result<S::Ok, S::Error> {
        let encoded: Vec<String> = value
            .iter()
            .map(|bytes| base64::engine::general_purpose::STANDARD.encode(bytes))
            .collect();
        encoded.serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<Vec<u8>>, D::Error> {
        let encoded = Vec::<Option<String>>::deserialize(deserializer)?;
        encoded
            .iter()
            .map(|value| match value {
                Some(value) => base64::engine::general_purpose::STANDARD
                    .decode(value)
                    .map_err(serde::de::Error::custom),
                None => Ok(Vec::new()),
            })
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SampleJson {
    pub timestamp_ms: i64,
    pub value: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExemplarJson {
    pub labels: Vec<LabelJson>,
    pub value: f64,
    pub timestamp_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpanJson {
    pub offset: i32,
    pub length: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct HistogramJson {
    #[serde(default)]
    pub st: i64,
    pub timestamp_ms: i64,
    pub schema: i32,
    pub zero_threshold: f64,
    #[serde(default)]
    pub zero_count: u64,
    #[serde(default)]
    pub zero_count_float: f64,
    #[serde(default)]
    pub count: u64,
    #[serde(default)]
    pub count_float: f64,
    pub sum: f64,
    pub reset_hint: u32,
    #[serde(default)]
    pub is_float: bool,
    #[serde(default)]
    pub positive_spans: Vec<SpanJson>,
    #[serde(default)]
    pub positive_deltas: Vec<i64>,
    #[serde(default)]
    pub positive_counts: Vec<f64>,
    #[serde(default)]
    pub negative_spans: Vec<SpanJson>,
    #[serde(default)]
    pub negative_deltas: Vec<i64>,
    #[serde(default)]
    pub negative_counts: Vec<f64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub custom_values: Vec<f64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataJson {
    #[serde(rename = "type")]
    pub metric_type: String,
    pub metric_family_name: String,
    pub help: String,
    pub unit: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct TimeSeriesJson {
    pub labels: Vec<LabelJson>,
    #[serde(default)]
    pub samples: Vec<SampleJson>,
    #[serde(default)]
    pub exemplars: Vec<ExemplarJson>,
    #[serde(default)]
    pub histograms: Vec<HistogramJson>,
    #[serde(default)]
    pub created_timestamp: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct WriteRequestJson {
    #[serde(default)]
    pub mode: String,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub skip_label_validation: bool,
    #[serde(default)]
    pub skip_label_count_validation: bool,
    #[serde(default)]
    pub timeseries: Vec<TimeSeriesJson>,
    #[serde(default)]
    pub metadata: Vec<MetadataJson>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BytesB64Response {
    pub bytes_b64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecodeWriteRequest {
    pub mode: String,
    pub bytes_b64: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChunkSampleJson {
    #[serde(default)]
    pub st: i64,
    pub t: i64,
    pub v: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct EncodeChunkRequest {
    pub encoding: u8,
    #[serde(default)]
    pub samples: Vec<ChunkSampleJson>,
    #[serde(default)]
    pub histograms: Vec<HistogramJson>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecodeChunkRequest {
    pub encoding: u8,
    pub bytes_b64: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChunkResponse {
    pub encoding: u8,
    pub num_samples: usize,
    #[serde(default)]
    pub bytes_b64: String,
    #[serde(default)]
    pub samples: Vec<ChunkSampleJson>,
    #[serde(default)]
    pub histograms: Vec<HistogramJson>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct TsdbSeriesFixtureJson {
    pub labels: Vec<LabelJson>,
    #[serde(default)]
    pub samples: Vec<ChunkSampleJson>,
    #[serde(default)]
    pub histograms: Vec<HistogramJson>,
    #[serde(default)]
    pub exemplars: Vec<ExemplarJson>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteTsdbFixtureRequest {
    pub dir: String,
    #[serde(default)]
    pub compact: bool,
    #[serde(default)]
    pub out_of_order_time_window_ms: i64,
    pub series: Vec<TsdbSeriesFixtureJson>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteTsdbFixtureResponse {
    pub status: String,
    #[serde(default)]
    pub blocks: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyTsdbDirRequest {
    pub dir: String,
    #[serde(default)]
    pub read_only: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VerifyTsdbDirResponse {
    pub block_ulids: Vec<String>,
    pub head_series: u64,
    pub series: Vec<TsdbSeriesFixtureJson>,
}

// --- Wave 2 oracle types ---

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionTokensRequest {
    pub partitions: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionTokensResponse {
    pub tokens_by_partition: Vec<Vec<u32>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RingLookupRequest {
    pub desc_b64: String,
    pub replication_factor: i32,
    pub heartbeat_timeout_ms: i64,
    pub zone_awareness_enabled: bool,
    pub op: String,
    pub token: u32,
    pub now_unix_sec: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RingLookupResponse {
    #[serde(default)]
    pub instance_ids: Vec<String>,
    #[serde(default)]
    pub max_errors: i32,
    #[serde(default)]
    pub max_unavailable_zones: i32,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RingMergeRequest {
    pub local_b64: String,
    pub remote_b64: String,
    pub cas: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RingMergeResponse {
    pub merged_b64: String,
    #[serde(default)]
    pub change_b64: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionRingLookupRequest {
    pub desc_b64: String,
    pub max_derived_token_partitions: i32,
    pub token: u32,
    pub op: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionRingLookupResponse {
    #[serde(default)]
    pub partition_id: Option<i32>,
    #[serde(default)]
    pub owners: Vec<String>,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KfakeRecordInput {
    pub partition: i32,
    pub tenant: String,
    pub version: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression: Option<String>,
    pub write_request: WriteRequestJson,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KfakeBrokerRequest {
    pub topic: String,
    pub partitions: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression: Option<String>,
    #[serde(default)]
    pub records: Vec<KfakeRecordInput>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KfakePartitionOffset {
    pub partition: i32,
    pub start_offset: i64,
    pub end_offset: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KfakeBrokerReady {
    pub broker_addr: String,
    pub topic: String,
    #[serde(default)]
    pub offsets: Vec<KfakePartitionOffset>,
}

/// RAII guard for a live `go-oracle kfake-broker` daemon.
///
/// Spawns `go-oracle kfake-broker`, sends the seed configuration line, waits for the
/// ready JSON line containing `broker_addr` and `offsets`, and keeps stdin open until
/// dropped. Dropping closes stdin so the Go process shuts down `kfake` cleanly.
pub struct SpawnedKfakeBroker {
    child: Child,
    stdin: Option<ChildStdin>,
    pub ready: KfakeBrokerReady,
}

impl SpawnedKfakeBroker {
    pub fn spawn(req: &KfakeBrokerRequest) -> Result<Self> {
        Self::spawn_with_port(req, None)
    }

    /// Like [`Self::spawn`], with the broker listening on `127.0.0.1:<port>` when `port` is set.
    pub fn spawn_with_port(req: &KfakeBrokerRequest, port: Option<u16>) -> Result<Self> {
        let bin = ensure_go_oracle_built()?;
        let mut value = serde_json::to_value(req).context("serialize kfake-broker request")?;
        if let (Some(port), Some(obj)) = (port, value.as_object_mut()) {
            obj.insert("port".to_string(), serde_json::Value::from(port));
        }
        let mut payload = serde_json::to_vec(&value).context("serialize kfake-broker request")?;
        payload.push(b'\n');

        let mut child = Command::new(&bin)
            .arg("kfake-broker")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("failed to spawn {} kfake-broker", bin.display()))?;

        let mut stdin = child
            .stdin
            .take()
            .context("kfake-broker child missing stdin")?;
        stdin
            .write_all(&payload)
            .context("write kfake-broker config line")?;
        stdin.flush().context("flush kfake-broker stdin")?;

        let stdout = child
            .stdout
            .take()
            .context("kfake-broker child missing stdout")?;
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let n = reader
            .read_line(&mut line)
            .context("read kfake-broker ready line")?;
        if n == 0 {
            drop(stdin);
            let mut stderr_buf = String::new();
            if let Some(mut stderr) = child.stderr.take() {
                let _ = stderr.read_to_string(&mut stderr_buf);
            }
            let status = child.wait().context("wait for failed kfake-broker")?;
            bail!(
                "go-oracle kfake-broker exited before ready ({}): {}",
                status,
                stderr_buf.trim()
            );
        }

        let ready: KfakeBrokerReady = serde_json::from_str(&line)
            .with_context(|| format!("decode kfake-broker ready line: {}", line.trim()))?;

        Ok(Self {
            child,
            stdin: Some(stdin),
            ready,
        })
    }

    pub fn broker_addr(&self) -> &str {
        &self.ready.broker_addr
    }

    pub fn topic(&self) -> &str {
        &self.ready.topic
    }

    pub fn offsets(&self) -> &[KfakePartitionOffset] {
        &self.ready.offsets
    }
}

impl Drop for SpawnedKfakeBroker {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.child.wait();
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct HttpGrpcCallRequest {
    pub grpc_addr: String,
    pub method: String,
    pub url: String,
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub body_b64: String,
    /// Sent as `x-scope-orgid` gRPC metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpGrpcCallResponse {
    pub code: i32,
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub body_b64: String,
    #[serde(default)]
    pub raw_grpc_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrpcIngesterCheckRequest {
    pub grpc_addr: String,
    pub tenant: String,
    pub compression: String,
    pub metric_name: String,
    pub timestamp_ms: i64,
    pub value: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrpcIngesterCheckResponse {
    pub series_count: usize,
    pub chunks_count: usize,
    pub label_values: Vec<String>,
    pub cardinality_count: u64,
}

#[cfg(test)]
mod freshness_tests {
    use super::*;
    use std::time::{Duration, SystemTime};

    #[test]
    fn go_oracle_freshness_detects_stale_sources_upstream_pin_and_missing_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let src_dir = dir.path().join("go-oracle");
        std::fs::create_dir_all(&src_dir).unwrap();
        let go_file = src_dir.join("main.go");
        let pin_file = dir.path().join("UPSTREAM_MIMIR");
        let bin_file = dir.path().join("go-oracle-bin");
        std::fs::write(&go_file, "package main").unwrap();
        std::fs::write(&pin_file, "v3.2.5").unwrap();
        std::fs::write(&bin_file, "bin").unwrap();

        let now = SystemTime::now();
        let t0 = now - Duration::from_secs(60);
        let t1 = now + Duration::from_secs(10);
        let t2 = now + Duration::from_secs(20);
        let set_mtime = |p: &Path, t: SystemTime| {
            std::fs::OpenOptions::new()
                .write(true)
                .open(p)
                .unwrap()
                .set_modified(t)
                .unwrap();
        };

        // Binary newer than both go source and UPSTREAM_MIMIR -> fresh!
        set_mtime(&go_file, t0);
        set_mtime(&pin_file, t0);
        set_mtime(&bin_file, t1);
        assert!(go_oracle_is_fresh_in(
            &bin_file,
            &src_dir,
            std::slice::from_ref(&pin_file)
        ));
        assert!(binary_fresh_against_files(
            &bin_file,
            std::slice::from_ref(&pin_file)
        ));

        // Touch go source newer than binary -> stale!
        set_mtime(&go_file, t2);
        assert!(!go_oracle_is_fresh_in(
            &bin_file,
            &src_dir,
            std::slice::from_ref(&pin_file)
        ));

        // Restore go source older, touch UPSTREAM_MIMIR newer -> both oracle & mimir stale!
        set_mtime(&go_file, t0);
        set_mtime(&pin_file, t2);
        assert!(!go_oracle_is_fresh_in(
            &bin_file,
            &src_dir,
            std::slice::from_ref(&pin_file)
        ));
        assert!(!binary_fresh_against_files(
            &bin_file,
            std::slice::from_ref(&pin_file)
        ));

        // Missing source dir or missing pin file must fail closed (false), never true!
        set_mtime(&pin_file, t0);
        assert!(!go_oracle_is_fresh_in(
            &bin_file,
            &dir.path().join("does-not-exist"),
            std::slice::from_ref(&pin_file),
        ));
        assert!(!go_oracle_is_fresh_in(
            &bin_file,
            &src_dir,
            &[dir.path().join("missing-pin")],
        ));

        // F29/F30/F51: Exercise production rebuild decision with independently dated oracle, mimir,
        // source, pin, script, and deleted .go source while another .go file survives!
        let go_file_2 = src_dir.join("extra.go");
        let mimir_bin = dir.path().join("go-mimir");
        let script_file = dir.path().join("build-go-oracle.sh");
        std::fs::write(&go_file_2, "package main").unwrap();
        std::fs::write(&mimir_bin, "mimir-bin").unwrap();
        std::fs::write(&script_file, "#!/bin/sh").unwrap();
        set_mtime(&go_file, t0);
        set_mtime(&go_file_2, t0);
        set_mtime(&pin_file, t0);
        set_mtime(&script_file, t0);
        set_mtime(&bin_file, t1);
        set_mtime(&mimir_bin, t1);
        // Write source manifest matching both files (simulating prior build).
        std::fs::write(oracle_sources_manifest_path(&bin_file), "extra.go\nmain.go").unwrap();

        // 1) Everything fresh -> builder NOT invoked (note: touch dir mtime older than t1 via rebuild).
        let calls: std::cell::RefCell<Vec<bool>> = std::cell::RefCell::new(Vec::new());
        let _ = ensure_go_oracle_built_with(
            &bin_file,
            &mimir_bin,
            &src_dir,
            &pin_file,
            &script_file,
            |_, rebuild_mimir| {
                calls.borrow_mut().push(rebuild_mimir);
                // Simulate build refreshing oracle binary timestamp to newer than src_dir.
                let now_plus = SystemTime::now() + Duration::from_secs(60);
                set_mtime(&bin_file, now_plus);
                Ok(())
            },
        )
        .unwrap();
        // Now oracle is newer than src_dir AND manifest matches both files -> fresh!
        assert!(go_oracle_is_fresh_in(
            &bin_file,
            &src_dir,
            &[pin_file.clone(), script_file.clone()],
        ));

        // 2) Delete extra.go while main.go survives -> MUST invalidate oracle freshness!
        std::fs::remove_file(&go_file_2).unwrap();
        assert!(
            !go_oracle_is_fresh_in(
                &bin_file,
                &src_dir,
                &[pin_file.clone(), script_file.clone()]
            ),
            "deleting a .go source file while another survives must invalidate freshness"
        );
        // Rebuilding oracle when mimir is still fresh -> rebuild_mimir == false!
        calls.borrow_mut().clear();
        let t_future = SystemTime::now() + Duration::from_secs(120);
        set_mtime(&mimir_bin, t_future);
        ensure_go_oracle_built_with(
            &bin_file,
            &mimir_bin,
            &src_dir,
            &pin_file,
            &script_file,
            |_, rebuild_mimir| {
                calls.borrow_mut().push(rebuild_mimir);
                set_mtime(&bin_file, t_future);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            *calls.borrow(),
            vec![false],
            "oracle-only stale must not pass --rebuild-mimir"
        );

        // 3) Touch build_script newer than mimir -> MUST pass --rebuild-mimir == true!
        calls.borrow_mut().clear();
        set_mtime(&script_file, t_future + Duration::from_secs(10));
        ensure_go_oracle_built_with(
            &bin_file,
            &mimir_bin,
            &src_dir,
            &pin_file,
            &script_file,
            |_, rebuild_mimir| {
                calls.borrow_mut().push(rebuild_mimir);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            *calls.borrow(),
            vec![true],
            "stale build script must pass --rebuild-mimir"
        );
    }
}

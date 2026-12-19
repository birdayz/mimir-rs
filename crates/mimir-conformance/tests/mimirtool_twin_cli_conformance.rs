//! Go-vs-Rust twin-process CLI conformance for mimirtool.
//!
//! Builds the upstream Go mimirtool (if needed) and the Rust port, runs both with identical
//! arguments and diffs stdout, stderr and exit codes.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn go_binary() -> PathBuf {
    static BUILT: OnceLock<std::result::Result<PathBuf, String>> = OnceLock::new();
    match BUILT.get_or_init(|| {
        let root = repo_root();
        let binary = mimir_conformance::oracle::go_helper_bin("mimirtool");
        if binary.exists() {
            return Ok(binary);
        }
        let status = Command::new("go")
            .args(["-C", ".ref/mimir", "build", "-mod=vendor", "-o"])
            .arg(&binary)
            .arg("./cmd/mimirtool")
            .current_dir(&root)
            .status()
            .map_err(|e| format!("failed to run go build: {e}"))?;
        if !status.success() {
            return Err("go build mimirtool failed".to_string());
        }
        Ok(binary)
    }) {
        Ok(binary) => binary.clone(),
        Err(err) => panic!("{err}"),
    }
}

fn rust_binary() -> PathBuf {
    static BUILT: OnceLock<std::result::Result<PathBuf, String>> = OnceLock::new();
    match BUILT.get_or_init(|| {
        let root = repo_root();
        let status = Command::new(env!("CARGO"))
            .args(["build", "-p", "mimirtool", "--bin", "mimirtool"])
            .current_dir(&root)
            .status()
            .map_err(|e| format!("failed to run cargo build: {e}"))?;
        if !status.success() {
            return Err("cargo build -p mimirtool failed".to_string());
        }
        Ok(mimir_conformance::oracle::rust_debug_bin("mimirtool"))
    }) {
        Ok(binary) => binary.clone(),
        Err(err) => panic!("{err}"),
    }
}

fn run(binary: &Path, args: &[&str], cwd: &Path, extra_env: &[(&str, &str)]) -> Output {
    let mut command = Command::new(binary);
    command.args(args).current_dir(cwd);
    command.env("HTTPS_PROXY", "http://127.0.0.1:1");
    command.env("HTTP_PROXY", "http://127.0.0.1:1");
    command.env("ALL_PROXY", "http://127.0.0.1:1");
    command.env("NO_PROXY", "127.0.0.1,localhost");
    for (key, value) in extra_env {
        command.env(key, value);
    }
    match command.output() {
        Ok(output) => output,
        Err(err) => panic!("failed to run {}: {err}", binary.display()),
    }
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).replace("\r\n", "\n")
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).replace("\r\n", "\n")
}

fn normalize_stderr(text: &str) -> String {
    let mut normalized = String::new();
    for line in text.lines() {
        let line = line
            .strip_prefix("go-mimirtool:")
            .map(|rest| format!("mimirtool:{rest}"))
            .unwrap_or_else(|| line.to_string());
        let line = match line.strip_prefix("ts=") {
            Some(rest) => rest
                .split_once(' ')
                .map(|(_, rest)| rest.to_string())
                .unwrap_or(rest.to_string()),
            None => line,
        };
        normalized.push_str(&line);
        normalized.push('\n');
    }
    if !text.ends_with('\n') {
        normalized.pop();
    }
    normalized
}

fn assert_same(args: &[&str], cwd: &Path, extra_env: &[(&str, &str)]) {
    let go = run(&go_binary(), args, cwd, extra_env);
    let rust = run(&rust_binary(), args, cwd, extra_env);
    assert_eq!(
        go.status.code(),
        rust.status.code(),
        "exit code for {args:?}: rust stderr: {}",
        stderr(&rust)
    );
    assert_eq!(stdout(&go), stdout(&rust), "stdout for {args:?}");
    assert_eq!(
        normalize_stderr(&stderr(&go)),
        normalize_stderr(&stderr(&rust)),
        "stderr for {args:?}"
    );
}

fn assert_same_success(args: &[&str], cwd: &Path, extra_env: &[(&str, &str)]) {
    let go = run(&go_binary(), args, cwd, extra_env);
    assert_eq!(
        go.status.code(),
        Some(0),
        "Go failed for {args:?}: {}",
        stderr(&go)
    );
    assert_same(args, cwd, extra_env);
}

fn sorted_lines(text: &str) -> Vec<String> {
    let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
    lines.sort();
    lines
}

fn testdata(path: &str) -> PathBuf {
    repo_root().join("crates/mimirtool/testdata").join(path)
}

fn testdata_str(path: &str) -> String {
    testdata(path).to_string_lossy().into_owned()
}

#[derive(Clone)]
struct Route {
    method: &'static str,
    target: String,
    status: u16,
    body: String,
}

struct MockServer {
    address: String,
    requests: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MockServer {
    fn start(routes: Vec<Route>) -> Self {
        let listener = match TcpListener::bind("127.0.0.1:0") {
            Ok(listener) => listener,
            Err(err) => panic!("bind mock server: {err}"),
        };
        let address = match listener.local_addr() {
            Ok(addr) => format!("http://{addr}"),
            Err(err) => panic!("mock server address: {err}"),
        };
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let thread_requests = Arc::clone(&requests);
        let thread_stop = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            while !thread_stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => handle_connection(stream, &routes, &thread_requests),
                    Err(_) => break,
                }
            }
        });
        Self {
            address,
            requests,
            stop,
            handle: Some(handle),
        }
    }

    fn requests(&self) -> Vec<String> {
        match self.requests.lock() {
            Ok(requests) => requests.clone(),
            Err(err) => panic!("requests lock: {err}"),
        }
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let address = self
            .address
            .strip_prefix("http://")
            .unwrap_or("")
            .parse::<std::net::SocketAddr>();
        if let Ok(address) = address {
            let _ = TcpStream::connect(address);
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_connection(mut stream: TcpStream, routes: &[Route], requests: &Arc<Mutex<Vec<String>>>) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut data = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        match stream.read(&mut chunk) {
            Ok(0) => return,
            Ok(read) => {
                data.extend_from_slice(&chunk[..read]);
                if let Some(position) = data.windows(4).position(|window| window == b"\r\n\r\n") {
                    break position + 4;
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(1));
            }
            Err(_) => return,
        }
    };
    let head = String::from_utf8_lossy(&data[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default().to_string();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().unwrap_or(0);
            }
        }
    }
    while data.len() < header_end + content_length {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(read) => data.extend_from_slice(&chunk[..read]),
            Err(_) => break,
        }
    }
    if let Ok(mut requests) = requests.lock() {
        requests.push(format!("{method} {target}"));
    }
    let route = routes
        .iter()
        .find(|route| route.method == method && route.target == target);
    let (status, body) = match route {
        Some(route) => (route.status, route.body.as_bytes()),
        None => (404, b"not found".as_slice()),
    };
    let reason = if status == 200 { "OK" } else { "Not Found" };
    let response = format!(
        "HTTP/1.1 {status} {reason}
Content-Type: application/json
Content-Length: {}
Connection: close

",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.write_all(body);
    let _ = stream.flush();
}

// Upstream twin: Go and Rust CLIs must expose the same version metadata.
#[test]
fn twin_version_output_matches() {
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let go = run(&go_binary(), &["version"], temp.path(), &[]);
    let rust = run(&rust_binary(), &["version"], temp.path(), &[]);
    assert_eq!(go.status.code(), rust.status.code());
    let strip_toolchain = |text: String| {
        text.lines()
            .filter(|line| !line.starts_with("  go version:"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    assert_eq!(strip_toolchain(stdout(&go)), strip_toolchain(stdout(&rust)));
    assert_eq!(stderr(&go), stderr(&rust));
}

// Upstream twin: promql formatting must match byte-for-byte.
#[test]
fn twin_promql_format_matches() {
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    for query in [
        "sum(rate(http_requests_total[5m]))",
        "sum by (job) (rate(http_requests_total{code=~\"5..\"}[5m]))",
        "histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket[5m])) by (le))",
    ] {
        assert_same_success(&["promql", "format", query], temp.path(), &[]);
        assert_same_success(&["promql", "format", "--pretty", query], temp.path(), &[]);
    }
}

// Upstream twin: Alertmanager config/template verification must accept the same input.
#[test]
fn twin_alertmanager_verify_matches() {
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let config = testdata_str("commands/alertmanager_config.yaml");
    let template = testdata_str("commands/alertmanager_template.tmpl");
    assert_same_success(
        &["alertmanager", "verify", &config, &template],
        temp.path(),
        &[],
    );
}

// Upstream twin: analyze rule-file must produce the same JSON document.
#[test]
fn twin_analyze_rule_file_json_matches() {
    let go_dir = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let rust_dir = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let rules = testdata_str("rules/basic_namespace.yaml");
    let args = ["analyze", "rule-file", "--output", "out.json", &rules];
    let go = run(&go_binary(), &args, go_dir.path(), &[]);
    let rust = run(&rust_binary(), &args, rust_dir.path(), &[]);
    assert_eq!(go.status.code(), rust.status.code());
    assert_eq!(stdout(&go), stdout(&rust));
    assert_eq!(stderr(&go), stderr(&rust));
    let go_json = std::fs::read_to_string(go_dir.path().join("out.json"))
        .unwrap_or_else(|err| panic!("{err}"));
    let rust_json = std::fs::read_to_string(rust_dir.path().join("out.json"))
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(go_json, rust_json);
    let parsed: serde_json::Value =
        serde_json::from_str(&go_json).unwrap_or_else(|err| panic!("{err}"));
    assert!(parsed.get("metricsUsed").is_some());
    assert!(parsed.get("ruleGroups").is_some());
}

// Upstream twin: analyze dashboard must produce the same JSON document.
#[test]
fn twin_analyze_dashboard_json_matches() {
    let go_dir = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let rust_dir = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let dashboard = testdata_str("commands/apiserver.json");
    let args = ["analyze", "dashboard", "--output", "out.json", &dashboard];
    let go = run(&go_binary(), &args, go_dir.path(), &[]);
    let rust = run(&rust_binary(), &args, rust_dir.path(), &[]);
    assert_eq!(go.status.code(), rust.status.code());
    assert_eq!(stdout(&go), stdout(&rust));
    assert_eq!(stderr(&go), stderr(&rust));
    let go_json = std::fs::read_to_string(go_dir.path().join("out.json"))
        .unwrap_or_else(|err| panic!("{err}"));
    let rust_json = std::fs::read_to_string(rust_dir.path().join("out.json"))
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(go_json, rust_json);
    let parsed: serde_json::Value =
        serde_json::from_str(&go_json).unwrap_or_else(|err| panic!("{err}"));
    assert!(parsed.get("metricsUsed").is_some());
    assert!(parsed.get("dashboards").is_some());
}

// Upstream twin: analyze grafana must fetch dashboards and write the same JSON.
#[test]
fn twin_analyze_grafana_json_matches() {
    let dashboard = include_str!("../../mimirtool/testdata/commands/apiserver.json");
    let routes = vec![
        Route {
            method: "GET",
            target: "/api/search?page=1&type=dash-db".to_string(),
            status: 200,
            body: r#"[{"uid":"abc","title":"Dash","folderTitle":"Folder"}]"#.to_string(),
        },
        Route {
            method: "GET",
            target: "/api/search?page=2&type=dash-db".to_string(),
            status: 200,
            body: "[]".to_string(),
        },
        Route {
            method: "GET",
            target: "/api/dashboards/uid/abc".to_string(),
            status: 200,
            body: format!(r#"{{"dashboard":{dashboard}}}"#),
        },
    ];
    let server = MockServer::start(routes);
    let go_dir = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let rust_dir = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let args = [
        "analyze",
        "grafana",
        "--address",
        &server.address,
        "--output",
        "out.json",
    ];
    let go = run(&go_binary(), &args, go_dir.path(), &[]);
    let rust = run(&rust_binary(), &args, rust_dir.path(), &[]);
    assert_eq!(
        go.status.code(),
        rust.status.code(),
        "go stderr: {} rust stderr: {} requests: {:?}",
        stderr(&go),
        stderr(&rust),
        server.requests()
    );
    assert_eq!(stdout(&go), stdout(&rust));
    assert_eq!(stderr(&go), stderr(&rust));
    let go_json = std::fs::read_to_string(go_dir.path().join("out.json"))
        .unwrap_or_else(|err| panic!("{err}"));
    let rust_json = std::fs::read_to_string(rust_dir.path().join("out.json"))
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(go_json, rust_json);
    let parsed: serde_json::Value =
        serde_json::from_str(&go_json).unwrap_or_else(|err| panic!("{err}"));
    let dashboard: serde_json::Value = serde_json::from_str(include_str!(
        "../../mimirtool/testdata/commands/apiserver.json"
    ))
    .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(
        parsed["dashboards"][0]["uid"], dashboard["uid"],
        "{go_json}"
    );
    assert!(server
        .requests()
        .iter()
        .any(|request| request == "GET /api/dashboards/uid/abc"));
}

fn write_rule_file(dir: &Path, name: &str, contents: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, contents).unwrap_or_else(|err| panic!("{err}"));
    path.to_string_lossy().into_owned()
}

// Upstream twin: rules check must accept/reject recording rule names identically.
#[test]
fn twin_rules_check_matches() {
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let valid = write_rule_file(
        temp.path(),
        "valid.yaml",
        "namespace: example_namespace
groups:
- name: example_rule_group
  rules:
  - record: job:up:sum
    expr: sum(up)
",
    );
    assert_same_success(&["rules", "check", &valid], temp.path(), &[]);
    let invalid = write_rule_file(
        temp.path(),
        "invalid.yaml",
        "namespace: example_namespace
groups:
- name: example_rule_group
  rules:
  - record: summed_up
    expr: sum(up)
",
    );
    assert_same(&["rules", "check", &invalid], temp.path(), &[]);
    assert_same(&["rules", "check", "--strict", &invalid], temp.path(), &[]);
    assert_same(
        &["rules", "check", "/does/not/exist.yaml"],
        temp.path(),
        &[],
    );
}

// Upstream twin: rules lint must format files identically, with and without dry-run.
#[test]
fn twin_rules_lint_matches() {
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let contents = "namespace: example_namespace
groups:
- name: example_rule_group
  rules:
  - record: job:up:sum
    expr: sum by(job)(rate(http_requests_total[5m]))
";
    let dry = write_rule_file(temp.path(), "dry.yaml", contents);
    assert_same_success(&["rules", "lint", "--dry-run", &dry], temp.path(), &[]);
    let go_file = write_rule_file(temp.path(), "go.yaml", contents);
    let rust_file = write_rule_file(temp.path(), "rust.yaml", contents);
    let go = run(&go_binary(), &["rules", "lint", &go_file], temp.path(), &[]);
    let rust = run(
        &rust_binary(),
        &["rules", "lint", &rust_file],
        temp.path(),
        &[],
    );
    assert_eq!(go.status.code(), rust.status.code());
    assert_eq!(stdout(&go), stdout(&rust));
    assert_eq!(
        normalize_stderr(&stderr(&go)),
        normalize_stderr(&stderr(&rust))
    );
    let go_yaml = std::fs::read_to_string(&go_file).unwrap_or_else(|err| panic!("{err}"));
    let rust_yaml = std::fs::read_to_string(&rust_file).unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(go_yaml, rust_yaml);
}

fn ruler_routes(body: String) -> Vec<Route> {
    vec![Route {
        method: "GET",
        target: "/prometheus/config/v1/rules".to_string(),
        status: 200,
        body,
    }]
}

fn diff_rule_file(dir: &Path) -> String {
    write_rule_file(
        dir,
        "diff.yaml",
        "namespace: example_namespace
groups:
- name: existing_group
  rules:
  - record: new:metric:sum
    expr: sum(new_metric)
- name: added_group
  rules:
  - record: added:metric:sum
    expr: sum(added_metric)
",
    )
}

// Upstream twin: rules diff must print the same changes from a real Ruler API.
#[test]
fn twin_rules_diff_matches() {
    let server = MockServer::start(ruler_routes(
        "example_namespace:
- name: existing_group
  rules:
  - record: old:metric:sum
    expr: sum(old_metric)
- name: removed_group
  rules:
  - record: removed:metric:sum
    expr: sum(removed_metric)
"
        .to_string(),
    ));
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let rules = diff_rule_file(temp.path());
    assert_same_success(
        &[
            "rules",
            "diff",
            "--address",
            &server.address,
            "--id",
            "tenant",
            "--disable-color",
            &rules,
        ],
        temp.path(),
        &[],
    );
    assert!(server
        .requests()
        .iter()
        .any(|request| request == "GET /prometheus/config/v1/rules"));
}

// Upstream twin: rules sync must execute and summarize the same changes.
#[test]
fn twin_rules_sync_matches() {
    let body = "example_namespace:
- name: existing_group
  rules:
  - record: old:metric:sum
    expr: sum(old_metric)
- name: removed_group
  rules:
  - record: removed:metric:sum
    expr: sum(removed_metric)
"
    .to_string();
    let mut routes = ruler_routes(body.clone());
    routes.push(Route {
        method: "POST",
        target: "/prometheus/config/v1/rules/example_namespace".to_string(),
        status: 200,
        body: String::new(),
    });
    routes.push(Route {
        method: "DELETE",
        target: "/prometheus/config/v1/rules/example_namespace/removed_group".to_string(),
        status: 200,
        body: String::new(),
    });
    let go_server = MockServer::start(routes.clone());
    let rust_server = MockServer::start(routes);
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let rules = diff_rule_file(temp.path());
    let go_args = [
        "rules",
        "sync",
        "--address",
        &go_server.address,
        "--id",
        "tenant",
        &rules,
    ];
    let rust_args = [
        "rules",
        "sync",
        "--address",
        &rust_server.address,
        "--id",
        "tenant",
        &rules,
    ];
    let go = run(&go_binary(), &go_args, temp.path(), &[]);
    let rust = run(&rust_binary(), &rust_args, temp.path(), &[]);
    assert_eq!(go.status.code(), rust.status.code(), "Go: {}", stderr(&go));
    assert_eq!(stdout(&go), stdout(&rust));
    assert_eq!(
        sorted_lines(&normalize_stderr(&stderr(&go))),
        sorted_lines(&normalize_stderr(&stderr(&rust)))
    );
    let mut go_requests = go_server.requests();
    let mut rust_requests = rust_server.requests();
    go_requests.sort();
    rust_requests.sort();
    assert_eq!(go_requests, rust_requests);
}

// Upstream twin: backfill --dry-run validates the same real TSDB block.
#[test]
fn twin_backfill_dry_run_matches() {
    let block = repo_root().join("crates/mimirtool/tests/testdata/verify/valid");
    let block = block.to_string_lossy().into_owned();
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    assert_same_success(&["backfill", "--dry-run", &block], temp.path(), &[]);
    assert_same(
        &["backfill", "--dry-run", "/does/not/exist"],
        temp.path(),
        &[],
    );
}

// Upstream twin: the oracle has no separate backfill verify subcommand.
#[test]
fn twin_backfill_verify_unsupported_matches() {
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    assert_same(&["backfill", "verify"], temp.path(), &[]);
}

// Upstream twin: runtime-config validation must accept/reject identical YAML.
#[test]
fn twin_runtime_config_validate_matches() {
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let valid = testdata_str("commands/runtimeconfig/valid.yaml");
    let invalid = testdata_str("commands/runtimeconfig/invalid.yaml");
    assert_same_success(
        &["runtime-config", "validate", "--config-file", &valid],
        temp.path(),
        &[],
    );
    assert_same(
        &["runtime-config", "validate", "--config-file", &invalid],
        temp.path(),
        &[],
    );
    assert_same(&["runtime-config", "validate"], temp.path(), &[]);
}

// Upstream twin: this build has no runtime-config diff subcommand.
#[test]
fn twin_runtime_config_diff_unsupported_matches() {
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    assert_same(&["runtime-config", "diff", "ignored"], temp.path(), &[]);
    assert_same(&["runtimeconfig", "diff", "ignored"], temp.path(), &[]);
}

// Upstream twin: config convert must emit identical YAML/flags.
#[test]
fn twin_config_convert_matches() {
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    let yaml = testdata_str("config/ingester-ring-old.yaml");
    let flags = testdata_str("config/common-flags-old.txt");
    assert_same_success(
        &["config", "convert", "--yaml-file", &yaml],
        temp.path(),
        &[],
    );
    assert_same_success(
        &["config", "convert", "--flags-file", &flags],
        temp.path(),
        &[],
    );
    assert_same(
        &[
            "config",
            "convert",
            "--yaml-file",
            &yaml,
            "--flags-file",
            &flags,
        ],
        temp.path(),
        &[],
    );
    assert_same(&["config", "convert"], temp.path(), &[]);
}

// Upstream twin: this build has no config inspect subcommand.
#[test]
fn twin_config_inspect_unsupported_matches() {
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    assert_same(&["config", "inspect", "/does/not/exist"], temp.path(), &[]);
}

// Upstream twin: unknown commands must fail identically.
#[test]
fn twin_unknown_command_matches() {
    let temp = tempfile::tempdir().unwrap_or_else(|err| panic!("{err}"));
    assert_same(&["unknown-command"], temp.path(), &[]);
    assert_same(&["rules"], temp.path(), &[]);
}

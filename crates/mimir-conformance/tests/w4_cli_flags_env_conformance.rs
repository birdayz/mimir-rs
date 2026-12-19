//! W4 CLI / flag / env-var / exit-code differential conformance for all four binaries.
//!
//! Runs the upstream Go binaries (`target/go-{mimir,query-tee,metaconvert,mimirtool}`) and the
//! Rust ports (`MIMIR_CONFORMANCE_RUST_BIN_DIR`, else `target/debug`, else `target/release`) with
//! identical argv, environment and working directory, and asserts identical exit code, stdout
//! and stderr. Both binaries are invoked through a symlink with the same name so `os.Args[0]`
//! matches; only log timestamps, `caller=` and the toolchain line of `-version` are normalized.
//!
//! Upstream sources: cmd/mimir/main.go, pkg/mimir/mimir.go (`Config.Validate`),
//! cmd/query-tee/main.go, tools/querytee/proxy.go, cmd/metaconvert/main.go,
//! cmd/mimirtool/main.go, pkg/mimirtool/commands/*.go.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use tempfile::TempDir;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root")
}

fn rust_bin_path(name: &str) -> PathBuf {
    if let Some(dir) = std::env::var_os("MIMIR_CONFORMANCE_RUST_BIN_DIR").filter(|v| !v.is_empty())
    {
        return PathBuf::from(dir).join(name);
    }
    for profile in ["release", "debug"] {
        let candidate = mimir_conformance::oracle::cargo_target_dir()
            .join(profile)
            .join(name);
        if candidate.exists() {
            return candidate;
        }
    }
    panic!(
        "Rust binary `{name}` not found in target/{{release,debug}}; run `cargo build --bin {name}` or set MIMIR_CONFORMANCE_RUST_BIN_DIR"
    );
}

#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    code: i32,
    stdout: String,
    stderr: String,
}

struct Twin {
    _dirs: TempDir,
    go: PathBuf,
    rust: PathBuf,
    work: PathBuf,
}

impl Twin {
    fn new(name: &str) -> Self {
        let go_src = mimir_conformance::oracle::go_helper_bin(name);
        assert!(
            go_src.exists(),
            "missing Go reference binary {}",
            go_src.display()
        );
        let rust_src = rust_bin_path(name);
        assert!(
            rust_src.exists(),
            "missing Rust binary {}",
            rust_src.display()
        );
        let dirs = tempfile::tempdir().expect("tempdir");
        let (go_dir, rust_dir, work) = (
            dirs.path().join("g"),
            dirs.path().join("r"),
            dirs.path().join("w"),
        );
        for d in [&go_dir, &rust_dir, &work] {
            std::fs::create_dir_all(d).expect("mkdir");
        }
        let (go, rust) = (go_dir.join(name), rust_dir.join(name));
        std::os::unix::fs::symlink(&go_src, &go).expect("symlink go");
        std::os::unix::fs::symlink(&rust_src, &rust).expect("symlink rust");
        Self {
            _dirs: dirs,
            go,
            rust,
            work,
        }
    }

    fn file(&self, name: &str, content: &str) -> String {
        let p = self.work.join(name);
        std::fs::write(&p, content).expect("write fixture");
        p.display().to_string()
    }

    fn run_one(&self, bin: &Path, args: &[&str], env: &[(&str, &str)]) -> Outcome {
        let mut cmd = Command::new(bin);
        cmd.args(args)
            .current_dir(&self.work)
            .stdin(Stdio::null())
            .env_remove("MIMIR_ADDRESS")
            .env_remove("MIMIR_TENANT_ID")
            .env("MIMIRTOOL_SKIP_VERSION_CHECK", "1");
        for (k, v) in env {
            cmd.env(k, v);
        }
        let out = cmd
            .output()
            .unwrap_or_else(|e| panic!("run {}: {e}", bin.display()));
        let dir = bin
            .parent()
            .map(|p| p.display().to_string())
            .unwrap_or_default();
        let norm = |b: &[u8]| normalize(&String::from_utf8_lossy(b).replace(&dir, "<bin>"));
        Outcome {
            code: out.status.code().unwrap_or(-1),
            stdout: norm(&out.stdout),
            stderr: norm(&out.stderr),
        }
    }

    #[track_caller]
    fn assert_same(&self, args: &[&str], env: &[(&str, &str)]) -> Outcome {
        let go = self.run_one(&self.go, args, env);
        let rust = self.run_one(&self.rust, args, env);
        assert_eq!(go, rust, "Go/Rust divergence for args {args:?} env {env:?}");
        go
    }
}

/// Replaces RFC3339 second-precision timestamps (remote-read's `time.Now()` defaults).
fn mask_times(line: &str) -> String {
    let b = line.as_bytes();
    let mut out = String::with_capacity(line.len());
    let mut i = 0;
    while i < b.len() {
        let is_ts = i + 20 <= b.len()
            && b[i..i + 20].iter().enumerate().all(|(j, c)| match j {
                4 | 7 => *c == b'-',
                10 => *c == b'T',
                13 | 16 => *c == b':',
                19 => *c == b'Z',
                _ => c.is_ascii_digit(),
            });
        if is_ts {
            out.push_str("<time>");
            i += 20;
        } else {
            let ch = line[i..].chars().next().unwrap_or(' ');
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

fn normalize(s: &str) -> String {
    s.lines()
        .map(mask_times)
        .map(|line| {
            let line = line.as_str();
            if line.starts_with("  go version:") {
                return "  go version:       <toolchain>".to_string();
            }
            line.split(' ')
                .filter(|tok| !tok.starts_with("ts=") && !tok.starts_with("caller="))
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

// ---------------------------------------------------------------- mimir

#[test]
fn mimir_help_version_modules_and_flag_errors() {
    let t = Twin::new("mimir");
    for args in [
        &["-help"][..],
        &["-h"],
        &["--help"],
        &["-help-all"],
        &["-version"],
        &["--version"],
        &["-modules"],
        &["-bogus"],
        &["--bogus"],
        &["-server.http-listen-port=abc"],
        &["-server.http-listen-port"],
        &["-config.expand-env=maybe"],
        &["-target="],
    ] {
        t.assert_same(args, &[]);
    }
}

#[test]
fn mimir_print_config_for_every_target() {
    let t = Twin::new("mimir");
    for target in [
        "all",
        "distributor",
        "ingester",
        "store-gateway",
        "compactor",
        "compactor-scheduler",
        "query-frontend",
        "query-scheduler",
        "querier",
        "ruler",
        "alertmanager",
        "block-builder",
        "block-builder-scheduler",
        "usage-tracker",
        "overrides-exporter",
        "continuous-test",
        "backend",
        "ingester,querier",
    ] {
        let flag = format!("-target={target}");
        t.assert_same(&["-print.config", &flag], &[]);
        t.assert_same(&["-modules", &flag], &[]);
    }
}

#[test]
fn mimir_strict_yaml_rejects_unknown_fields_in_every_section() {
    let t = Twin::new("mimir");
    for section in [
        "distributor",
        "ingester",
        "store_gateway",
        "compactor",
        "compactor_scheduler",
        "frontend",
        "frontend_worker",
        "query_scheduler",
        "querier",
        "ruler",
        "alertmanager",
        "block_builder",
        "block_builder_scheduler",
        "usage_tracker",
        "overrides_exporter",
        "vault",
        "limits",
        "server",
        "memberlist",
        "blocks_storage",
        "ruler_storage",
        "alertmanager_storage",
        "common",
        "ingest_storage",
        "tenant_federation",
        "api",
        "activity_tracker",
        "runtime_config",
        "usage_stats",
    ] {
        let f = t.file(
            &format!("{section}.yaml"),
            &format!("{section}:\n  zzz_bogus: 1\n"),
        );
        let cfg = format!("-config.file={f}");
        let out = t.assert_same(&["-print.config", &cfg], &[]);
        assert_ne!(out.code, 0, "unknown field in {section} must be rejected");
    }
    let top = t.file("top.yaml", "target: ingester\nbogus_field: 1\n");
    t.assert_same(&["-print.config", &format!("-config.file={top}")], &[]);
    let missing = t.work.join("missing.yaml").display().to_string();
    t.assert_same(&[&format!("-config.file={missing}")], &[]);
}

#[test]
fn mimir_env_expansion_and_common_inheritance() {
    let t = Twin::new("mimir");
    let f = t.file(
        "env.yaml",
        "ingester:\n  ring:\n    replication_factor: ${RF:3}\n    kvstore:\n      store: ${KV}\n",
    );
    let cfg = format!("-config.file={f}");
    t.assert_same(&["-print.config", &cfg, "-config.expand-env"], &[]);
    t.assert_same(
        &["-print.config", &cfg, "-config.expand-env"],
        &[("KV", "consul"), ("RF", "5")],
    );
    t.assert_same(&["-print.config", &cfg], &[]);

    let common = t.file(
        "common.yaml",
        "common:\n  storage:\n    backend: s3\n    s3:\n      bucket_name: b\n      endpoint: e\nblocks_storage:\n  s3:\n    bucket_name: c\n",
    );
    t.assert_same(&["-print.config", &format!("-config.file={common}")], &[]);
    t.assert_same(
        &[
            "-print.config",
            "-common.storage.backend=gcs",
            "-common.storage.gcs.bucket-name=zz",
        ],
        &[],
    );
}

/// Flags whose parsing or effective YAML diverged before W4: uint flags accepting negatives,
/// `flagext.StringSlice` append semantics on top of registration defaults, `tsdb.DurationList`,
/// `flagext.StringSliceCSVMulti`, `flagext.Secret` omitempty zero-ness and Go JSON errors.
#[test]
fn mimir_flag_parsing_semantics() {
    let t = Twin::new("mimir");
    let cases: &[&[&str]] = &[
        &["-ruler-storage.s3.part-size=-1"],
        &["-alertmanager-storage.s3.part-size=-1"],
        &["-query-frontend.results-cache.memcached.addresses-lookup-pool-size=-1"],
        &["-distributor.reactive-limiter.min-limit=-1"],
        &["-querier.streaming-chunks-per-ingester-buffer-size=-1"],
        &[
            "-ruler.ring.instance-interface-names=a",
            "-ruler.ring.instance-interface-names=b,c",
        ],
        &["-store-gateway.sharding-ring.instance-interface-names=x1"],
        &["-ruler.ring.etcd.endpoints="],
        &[
            "-distributor.ring.etcd.endpoints=a,b",
            "-distributor.ring.etcd.endpoints=c",
        ],
        &["-compactor.block-ranges=1h,2h"],
        &["-compactor.block-ranges=1h,x"],
        &["-compactor.block-ranges="],
        &[
            "-alertmanager.tenants-exempt-from-config-validation-for-existing-config=a,b",
            "-alertmanager.tenants-exempt-from-config-validation-for-existing-config=c",
        ],
        &["-alertmanager.tenants-exempt-from-config-validation-for-existing-config="],
        &["-vault.auth.token=abc", "-vault.auth.approle.role-id=r"],
        &[
            "-vault.auth.kubernetes.service-account-token=x1",
            "-vault.auth.kubernetes.role-name=r",
        ],
        &["-vault.auth.userpass.password=x1"],
        &["-ruler.max-rules-per-rule-group-by-namespace=x"],
        &["-ruler.max-rules-per-rule-group-by-namespace="],
        &["-validation.cost-attribution-trackers=x"],
        &["-ingest-storage.kafka.sasl-oauthbearer-extensions="],
        &["-alertmanager.notification-rate-limit-per-integration=x"],
    ];
    for args in cases {
        let mut full = vec!["-print.config"];
        full.extend_from_slice(args);
        t.assert_same(&full, &[]);
    }
}

/// `pkg/mimir/mimir.go:Config.Validate` branches for the sections Rust keeps as effective YAML.
#[test]
fn mimir_config_validate_matches_go() {
    let t = Twin::new("mimir");
    let flag_cases: &[&[&str]] = &[
        &["-compactor.compaction-jobs-order=x1"],
        &["-compactor.max-opening-blocks-concurrency=0"],
        &["-compactor.max-closing-blocks-concurrency=0"],
        &["-compactor.symbols-flushers-concurrency=0"],
        &["-compactor.max-block-upload-validation-concurrency=-1"],
        &["-compactor.block-ranges=3h,2h"],
        &["-compactor.scheduler-client.enabled=true"],
        &["-compactor.scheduler-client.enable-ring-based-cleanup=false"],
        &["-compactor-scheduler.bbolt.dir="],
        &["-compactor-scheduler.bbolt.shard-count=0"],
        &["-compactor-scheduler.lease-duration=0s"],
        &["-compactor-scheduler.max-leases=-1"],
        &["-compactor-scheduler.planning-interval=-1s"],
        &["-compactor-scheduler.tenant-discovery-interval=0s"],
        &["-compactor-scheduler.repeated-failure-report-threshold=-1"],
        &["-distributor.ingestion-tenant-shard-size=-1"],
        &["-distributor.retry-after-header.min-backoff=0s"],
        &["-distributor.retry-after-header.max-backoff=0s"],
        &["-distributor.reactive-limiter.min-limit-factor=0.5"],
        &["-querier.frontend-client.grpc-compression=x1"],
        &["-querier.scheduler-client.grpc-compression=x1"],
        &["-querier.streaming-chunks-per-ingester-buffer-size=0"],
        &["-querier.streaming-chunks-per-store-gateway-buffer-size=0"],
        &["-querier.mimir-query-engine.cardinality-estimation.bucket-size=0s"],
        &["-querier.mimir-query-engine.cardinality-estimation.ttl=0s"],
        &["-querier.mimir-query-engine.cardinality-estimation.max-buckets-read-per-selector=0"],
        &["-querier.mimir-query-engine.cardinality-estimation.estimate-update-threshold=-1"],
        &["-querier.mimir-query-engine.range-vector-splitting.enabled=true"],
        &["-querier.mimir-query-engine.range-vector-splitting.enable-subquery-splitting=true"],
        &["-querier.query-ingesters-within=1h"],
        &["-query-frontend.grpc-client-config.grpc-compression=x1"],
        &["-query-frontend.query-result-response-format=x1"],
        &["-query-frontend.cardinality-estimation-cache.backend=x1"],
        &["-query-frontend.enable-remote-execution=false"],
        &["-query-frontend.use-mimir-query-engine-for-sharding=false"],
        &["-query-frontend.query-engine=prometheus"],
        &["-query-frontend.remote-execution-batch-size=0"],
        &["-query-frontend.remote-execution-series-metadata-batch-size=0"],
        &["-query-scheduler.service-discovery-mode=x1"],
        &["-query-scheduler.max-used-instances=-1"],
        &["-query-scheduler.max-used-instances=3"],
        &["-ruler.client.grpc-compression=x1"],
        &["-ruler.distributor.grpc-client-config.grpc-compression=x1"],
        &["-ruler.query-frontend.query-result-response-format=x1"],
        &["-ruler.independent-rule-evaluation-concurrency-min-duration-percentage=-1"],
        &["-ruler.ring-change-debounce=1h"],
        &["-ruler.tenant-shard-size=-1"],
        &["-store-gateway.tenant-shard-size=-1"],
        &["-store-gateway.tenant-shard-size-per-zone=-1"],
        &["-overrides-exporter.ring.wait-stability-min-duration=1h"],
        &["-blocks-storage.bucket-store.ignore-deletion-marks-while-querying-delay=0s"],
        &["-blocks-storage.bucket-store.index-header.version=3"],
        &["-blocks-storage.bucket-store.index-header.lazy-loading-concurrency=-1"],
        &["-ingest-storage.read-consistency=x1"],
        &["-instrument-reference-leaks.percentage=1e9"],
        &["-target=usage-tracker"],
        &["-target=usage-tracker", "-usage-tracker.idle-timeout=2h"],
    ];
    for args in flag_cases {
        let mut full = vec!["-print.config"];
        full.extend_from_slice(args);
        t.assert_same(&full, &[]);
    }
    let yaml_cases = [
        "compactor:\n  block_ranges: [3h, 2h]\n",
        "compactor:\n  scheduler_client:\n    enabled: true\n    scheduler_endpoint: x:1\n    metadata_cache:\n      backend: memcached\n",
        "ruler:\n  distributor:\n    address: http://foo\n",
        "ruler:\n  query_frontend:\n    address: dns://foo\n",
        "frontend:\n  cache_results: true\n",
        "frontend:\n  cache_results: true\n  results_cache:\n    backend: memcached\n",
        "frontend:\n  log_query_request_headers: Authorization,X-Foo,cookie\n",
        "frontend:\n  queue_reservation_enabled: true\n",
        "query_scheduler:\n  service_discovery_mode: ring\nfrontend_worker:\n  scheduler_address: x:1\n",
        "query_scheduler:\n  queue_reservation_enabled: true\n  queue_reservation_timeout: 0s\n",
        "querier:\n  mimir_query_engine:\n    range_vector_splitting:\n      enabled: true\n      intermediate_results_cache:\n        backend: memcached\n",
        "store_gateway:\n  dynamic_replication:\n    enabled: true\n    multiple: 1\n",
        "limits:\n  store_gateway_tenant_shard_size: 3\n  store_gateway_tenant_shard_size_per_zone: 2\n",
        "store_gateway:\n  read_compartment_id: 2\n",
        "distributor:\n  write_compartment_id: 2\n",
        "usage_tracker:\n  enabled: true\n  partitions: 3\n",
        "usage_tracker:\n  enabled: true\n  num_shards: 512\n",
        "overrides_exporter:\n  ring:\n    wait_stability_min_duration: 10m\n",
    ];
    for (i, yaml) in yaml_cases.iter().enumerate() {
        let f = t.file(&format!("v{i}.yaml"), yaml);
        t.assert_same(&["-print.config", &format!("-config.file={f}")], &[]);
    }
}

// ---------------------------------------------------------------- query-tee

#[test]
fn query_tee_help_flags_and_exit_codes() {
    let t = Twin::new("query-tee");
    for args in [
        &["-help"][..],
        &["-h"],
        &["--help"],
        &["-proxy.compare-responses", "-h"],
        &["-bogus"],
        &["-version"],
        &["-backend.read-timeout=x"],
        &["-backend.read-timeout"],
        &["-backend.skip-tls-verify=maybe"],
        &["-log.level=foo"],
        &["-proxy.compare-skip-samples-before=garbage"],
        &["-server.http-listen-port=abc"],
        &["-backend.endpoints=http://a", "extra"],
        &["-backend.endpoints="],
    ] {
        t.assert_same(args, &[]);
    }
}

#[test]
fn query_tee_backend_config_file_errors() {
    let t = Twin::new("query-tee");
    let missing = t.work.join("missing.yaml").display().to_string();
    let fixtures = [
        missing,
        t.file("prop.yaml", "a:\n  request_proportion: 2\n"),
        t.file("host.yaml", "zz:\n  request_proportion: 0.5\n"),
        t.file("age.json", r#"{"a":{"min_data_queried_age":"xx"}}"#),
    ];
    for f in &fixtures {
        let flag = format!("-backend.config-file={f}");
        let out = t.assert_same(
            &[
                "-backend.endpoints=http://a:1,http://b:2",
                "-server.http-listen-port=0",
                "-server.grpc-listen-port=0",
                "-server.metrics-port=0",
                &flag,
            ],
            &[],
        );
        assert_eq!(out.code, 1, "{f}: {out:?}");
    }
    t.assert_same(
        &[
            "-backend.endpoints=http://a:1",
            "-proxy.secondary-backends-request-proportion=0.5",
        ],
        &[],
    );
}

// ---------------------------------------------------------------- metaconvert

#[test]
fn metaconvert_help_flags_and_exit_codes() {
    let t = Twin::new("metaconvert");
    for args in [
        &["-help"][..],
        &["-h"],
        &["-bogus"],
        &[],
        &["-dry-run"],
        &["-backend=s3"],
        &["-tenant=x", "-backend=bogus"],
        &["x", "y"],
        &["-dry-run=maybe"],
        &["-log.level=nope"],
    ] {
        t.assert_same(args, &[]);
    }
}

// ---------------------------------------------------------------- mimirtool

#[test]
fn mimirtool_matching_commands_and_env_vars() {
    let t = Twin::new("mimirtool");
    let rules = t.file(
        "r.yaml",
        "groups:\n- name: g\n  rules:\n  - record: a:b\n    expr: sum(rate(x[5m]))\n",
    );
    let bad = t.file(
        "bad.yaml",
        "groups:\n- name: g\n  rules:\n  - record: a:b\n    expr: sum(rate(x[5m]\n",
    );
    let cases: Vec<Vec<&str>> = vec![
        vec!["rules", "lint", &rules],
        vec!["rules", "lint", &bad],
        vec!["rules", "check", &rules],
        vec!["analyze", "rule-file", &rules],
        vec!["promql", "format", "sum(rate(x[5m]))by(a)"],
        vec!["promql", "format", "--pretty", "sum(rate(x[5m]))by(a)"],
        vec!["alertmanager", "verify", "/nonexistent"],
        vec!["backfill"],
        vec!["acl"],
        vec!["acl", "bogus"],
        vec!["acl", "generate-header", "--rule=x"],
        vec!["acl", "generate-header", "--id=t", "--rule=bad{"],
        vec![
            "acl",
            "generate-header",
            "--id",
            "t",
            "--rule",
            "x",
            "--rule",
            r#"y{a="b,c/d;e f!(*)"}"#,
        ],
        vec!["acl", "generate-header", "--id=t", "--rule=x", "extra"],
        vec!["acl", "generate-header", "--id=t", "--rule=x", "--bogus"],
        vec!["acl", "generate-header", "--id=t", "--rule"],
    ];
    for args in &cases {
        t.assert_same(args, &[]);
    }
    t.assert_same(
        &["acl", "generate-header", "--rule=x"],
        &[("MIMIR_TENANT_ID", "env-tenant")],
    );
}

fn mimirtool_command_paths() -> Vec<Vec<String>> {
    let model: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(
            repo_root().join("crates/mimirtool/src/kingpin/generated/model.json"),
        )
        .expect("kingpin model"),
    )
    .expect("kingpin model json");
    fn walk(c: &serde_json::Value, path: Vec<String>, out: &mut Vec<Vec<String>>) {
        out.push(path.clone());
        for s in c["commands"].as_array().into_iter().flatten() {
            let mut p = path.clone();
            p.push(s["name"].as_str().unwrap_or_default().to_string());
            walk(s, p, out);
        }
    }
    let mut out = Vec::new();
    walk(&model, Vec::new(), &mut out);
    out
}

/// kingpin context-sensitive `--help` and `--help-long` for every mimirtool command path,
/// `help <command>` and `--help-man`.
#[test]
fn mimirtool_kingpin_help_tree() {
    let t = Twin::new("mimirtool");
    for path in mimirtool_command_paths() {
        for opt in ["--help", "--help-long"] {
            let mut args: Vec<&str> = path.iter().map(String::as_str).collect();
            args.push(opt);
            t.assert_same(&args, &[]);
        }
        if !path.is_empty() && path[0] != "help" {
            let mut args = vec!["help"];
            args.extend(path.iter().map(String::as_str));
            t.assert_same(&args, &[]);
        }
    }
    for args in [
        &[][..],
        &["--help-man"],
        &["help"],
        &["--help", "rules"],
        &["rules", "--help", "lint"],
    ] {
        t.assert_same(args, &[]);
    }
}

/// kingpin parse, value-validation, envar and required-flag errors (single missing flag only:
/// kingpin lists several missing flags in Go map order).
#[test]
fn mimirtool_kingpin_parse_errors() {
    let t = Twin::new("mimirtool");
    let cases: &[&[&str]] = &[
        &["--bogus"],
        &["-v"],
        &["-h"],
        &["help", "bogus"],
        &["help", "rules", "bogus"],
        &["rules"],
        &["rules", "bogus"],
        &["rules", "lint", "--bogus"],
        &["rules", "--no-address"],
        &["rules", "list", "--address"],
        &["rules", "list", "--address=x"],
        &["rules", "lint", "--dry-run=false"],
        &["--log.level=bogus", "rules", "lint"],
        &["--log.level=bogus", "--bogus"],
        &["--log.level=debug", "promql", "format", "up"],
        &["remote-read", "export"],
        &[
            "remote-read",
            "export",
            "--address=x",
            "--read-timeout=1d2h",
            "--bogus",
        ],
        &["remote-read", "export", "--address=x", "--read-timeout=zz"],
        &["remote-read", "export", "--address=x", "--selector=bad{"],
        &["loadgen", "--active-series=1.5x"],
        &["loadgen", "--active-series=1.5", "--bogus"],
        &[
            "analyze",
            "ruler",
            "--address=x",
            "--output=1",
            "--output=2",
        ],
        &["rules", "list", "--address=x", "--id=y", "--format=bogus"],
        &[
            "rules",
            "list",
            "--address=x",
            "--id=y",
            "--extra-headers=bad",
        ],
        &["backfill", "/nonexistent"],
        &["backfill", "/etc/hostname"],
        &["validate", "alerts-file", "/nonexistent"],
        &["validate", "alerts-file", "/tmp"],
        &["rules", "lint", "--", "--dry-run"],
        &["blocks", "list", "--bogus"],
        &["blocks", "list", "--s3.bucket-lookup-type=x"],
        &["blocks", "list", "--s3.max-idle-connections=x"],
        &["@/nonexistent"],
        &["promql"],
        &["version", "extra"],
        &["partition-ring"],
        &["acl", "generate-header", "--", "--id"],
        &["alertmanager", "get", "--id=t"],
    ];
    for args in cases {
        t.assert_same(args, &[]);
    }
    t.assert_same(
        &["rules", "list", "--format=bogus"],
        &[("MIMIR_ADDRESS", "http://x"), ("MIMIR_TENANT_ID", "t")],
    );
    t.assert_same(
        &["rules", "list"],
        &[
            ("MIMIR_EXTRA_HEADERS", "bad"),
            ("MIMIR_ADDRESS", "http://x"),
            ("MIMIR_TENANT_ID", "t"),
        ],
    );
    t.assert_same(
        &["alertmanager", "get", "--id=t"],
        &[
            ("MIMIR_TLS_INSECURE_SKIP_VERIFY", "maybe"),
            ("MIMIR_ADDRESS", "x"),
        ],
    );
}

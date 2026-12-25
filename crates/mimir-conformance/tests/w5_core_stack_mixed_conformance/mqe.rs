//! Test 1: mixed MQE remote-execution matrix. Go and Rust query-frontend, query-scheduler and
//! querier processes are combined over one memberlist cluster with `grpc_compression` snappy/s2,
//! `parallelize_shardable_queries: true`, `cardinality_analysis_enabled: true` and
//! `frontend_worker.grpc_client_config.max_send_msg_size: 419430400`, and every response is diffed
//! against the all-Go stack.
//!
//! Remote execution (not the httpgrpc fallback) is asserted through the Go metrics
//! `cortex_querier_request_duration_seconds{method="gRPC",route="querierpb.EvaluateQueryRequest"}`
//! (pkg/querier/dispatcher.go `queryResponseWriter.Finish`, route = `proto.MessageName`) on the
//! querier and `cortex_request_duration_seconds{method="gRPC",route="/frontendv2pb.FrontendForQuerier/QueryResultStream"}`
//! on the query-frontend gRPC server.

use std::path::Path;
use std::time::Duration;

use mimir_conformance::twin::Impl;
use serde_json::Value;

use super::common::*;

pub const EVAL_ROUTE: &str = "querierpb.EvaluateQueryRequest";
pub const STREAM_ROUTE: &str = "/frontendv2pb.FrontendForQuerier/QueryResultStream";
pub const RESULT_ROUTE: &str = "/frontendv2pb.FrontendForQuerier/QueryResult";

const TENANT: &str = "tenant-a";
const STEP_MS: i64 = 15_000;
const POINTS: i64 = 61;
const JOBS: [&str; 3] = ["api", "db", "web"];
const BUCKETS: [&str; 4] = ["0.1", "0.5", "1", "+Inf"];

pub fn data_layer(root: &Path, compression: &str) -> String {
    format!(
        r#"blocks_storage:
  backend: filesystem
  filesystem:
    dir: {bucket}
  tsdb:
    dir: {tsdb}
    ship_interval: 0s
  bucket_store:
    sync_dir: {sync}
ingester:
  ring:
    instance_addr: 127.0.0.1
    replication_factor: 1
    min_ready_duration: 0s
    final_sleep: 0s
    heartbeat_period: 1s
ingester_client:
  grpc_client_config:
    grpc_compression: "{compression}"
limits:
  cardinality_analysis_enabled: true
"#,
        bucket = root.join("bucket").display(),
        tsdb = root.join("tsdb").display(),
        sync = root.join("sync").display(),
    )
}

fn query_layer(compression: &str, scheduler_grpc: u16, frontend_grpc: u16) -> String {
    format!(
        r#"frontend:
  address: 127.0.0.1
  port: {frontend_grpc}
  scheduler_address: 127.0.0.1:{scheduler_grpc}
  parallelize_shardable_queries: true
  grpc_client_config:
    grpc_compression: "{compression}"
frontend_worker:
  scheduler_address: 127.0.0.1:{scheduler_grpc}
  grpc_client_config:
    grpc_compression: "{compression}"
    max_send_msg_size: 419430400
  query_scheduler_grpc_client_config:
    grpc_compression: "{compression}"
query_scheduler:
  grpc_client_config:
    grpc_compression: "{compression}"
"#
    )
}

pub struct DataCluster {
    pub ingester: Node,
    pub distributor: Node,
    pub seed: u16,
    pub root: std::path::PathBuf,
}

pub async fn start_data(which: Impl, root: &Path, compression: &str) -> DataCluster {
    let root = root.join(format!("data-{}", which.name()));
    std::fs::create_dir_all(&root).unwrap();
    let ip = ports();
    let seed = ip.memberlist;
    let data = data_layer(&root, compression);
    let ing_yaml = merged(&[
        &base_layer("ingester", "ingester-zone-a-0", &ip, seed),
        &data,
        "ingester:\n  ring:\n    instance_id: ingester-zone-a-0\n",
    ]);
    let ingester = boot(which, "ingester", &root, &ing_yaml, ip, true).await;
    let dp = ports();
    let dist_yaml = merged(&[
        &base_layer("distributor", "distributor-0", &dp, seed),
        &data,
    ]);
    let distributor = boot(which, "distributor", &root, &dist_yaml, dp, true).await;
    DataCluster {
        ingester,
        distributor,
        seed,
        root,
    }
}

pub struct QueryPath {
    pub frontend: Node,
    pub scheduler: Node,
    pub querier: Node,
    pub label: String,
}

impl QueryPath {
    pub fn stop(self) {
        self.frontend.stop();
        self.querier.stop();
        self.scheduler.stop();
    }
}

pub async fn start_path(
    data: &DataCluster,
    fe: Impl,
    sched: Impl,
    q: Impl,
    compression: &str,
    name: &str,
) -> QueryPath {
    let root = data.root.join(name);
    let data_l = data_layer(&data.root, compression);
    let sp = ports();
    let fp = ports();
    let qp = ports();
    let ql = query_layer(compression, sp.grpc, fp.grpc);
    let scheduler = boot(
        sched,
        "query-scheduler",
        &root,
        &merged(&[
            &base_layer(
                "query-scheduler",
                &format!("{name}-scheduler"),
                &sp,
                data.seed,
            ),
            &data_l,
            &ql,
        ]),
        sp,
        true,
    )
    .await;
    let querier = boot(
        q,
        "querier",
        &root,
        &merged(&[
            &base_layer("querier", &format!("{name}-querier"), &qp, data.seed),
            &data_l,
            &ql,
            &format!("frontend_worker:\n  id: {name}-querier\n"),
        ]),
        qp,
        true,
    )
    .await;
    let frontend = boot(
        fe,
        "query-frontend",
        &root,
        &merged(&[
            &base_layer(
                "query-frontend",
                &format!("{name}-frontend"),
                &fp,
                data.seed,
            ),
            &data_l,
            &ql,
        ]),
        fp,
        true,
    )
    .await;
    let c = client();
    eventually(
        "querier connected to query-scheduler",
        Duration::from_secs(60),
        || {
            let c = c.clone();
            let port = scheduler.p.http;
            async move {
                let body = c
                    .get(format!("http://127.0.0.1:{port}/metrics"))
                    .send()
                    .await
                    .map_err(|e| e.to_string())?
                    .text()
                    .await
                    .map_err(|e| e.to_string())?;
                let n = metric_sum(
                    &body,
                    "cortex_query_scheduler_connected_querier_clients",
                    &[],
                );
                if n >= 1.0 {
                    Ok(())
                } else {
                    Err(format!("connected_querier_clients={n}"))
                }
            }
        },
        || {
            format!(
                "scheduler:\n{}\nquerier:\n{}",
                scheduler.log_tail(),
                querier.log_tail()
            )
        },
    )
    .await;
    QueryPath {
        label: format!(
            "{} frontend -> {} scheduler -> {} querier",
            fe.name(),
            sched.name(),
            q.name()
        ),
        frontend,
        scheduler,
        querier,
    }
}

/// The base timestamp shared by every cluster of one test, so pushes and queries are identical.
pub fn workload_t0() -> i64 {
    let now = now_ms();
    now - now % 60_000 - (POINTS - 1) * STEP_MS - 60_000
}

pub async fn push_workload(client: &reqwest::Client, data: &DataCluster, t0: i64) {
    for k in 0..POINTS {
        let ts = t0 + k * STEP_MS;
        let mut batch = Vec::new();
        for (p, job) in (0..12).map(|p| (p, JOBS[p % 3])) {
            let pod = format!("p{p:02}");
            batch.push(series(
                "w5_requests_total",
                &[("job", job), ("pod", &pod)],
                &[(ts, ((p as i64 + 1) * k) as f64)],
            ));
        }
        for r in 0..5 {
            let room = format!("r{r}");
            batch.push(series(
                "w5_temperature",
                &[("room", &room), ("job", JOBS[r % 3])],
                &[(ts, 15.0 + r as f64 * 2.5 + (k % 7) as f64 * 0.5)],
            ));
        }
        for (j, job) in JOBS.iter().enumerate() {
            let mut cumulative = 0i64;
            for (b, le) in BUCKETS.iter().enumerate() {
                cumulative += (b as i64 + 1 + j as i64) * k;
                batch.push(series(
                    "w5_latency_seconds_bucket",
                    &[("job", job), ("le", le)],
                    &[(ts, cumulative as f64)],
                ));
            }
            batch.push(series(
                "w5_latency_seconds_count",
                &[("job", job)],
                &[(ts, cumulative as f64)],
            ));
            batch.push(series(
                "w5_latency_seconds_sum",
                &[("job", job)],
                &[(ts, cumulative as f64 * 0.37)],
            ));
        }
        let (code, body) = push(client, data.distributor.p.http, TENANT, batch).await;
        assert_eq!(
            code,
            200,
            "{} push at {ts}: {body}\n{}",
            data.distributor.name,
            data.distributor.log_tail()
        );
    }
}

pub const QUERIES: [&str; 9] = [
    "sum(w5_requests_total)",
    "sum by (job) (rate(w5_requests_total[5m]))",
    "avg(w5_requests_total)",
    "avg by (job) (w5_temperature)",
    "topk(3, w5_requests_total)",
    "histogram_quantile(0.9, sum by (le) (rate(w5_latency_seconds_bucket[5m])))",
    "max_over_time(sum(w5_requests_total)[5m:1m])",
    "count(w5_temperature > 17)",
    "sum by (job) (increase(w5_latency_seconds_count[2m])) / ignoring(job) group_left sum(increase(w5_latency_seconds_count[2m]))",
];

pub fn read_paths(t0: i64) -> Vec<String> {
    let end = (t0 + (POINTS - 1) * STEP_MS) / 1000;
    let start = end - 600;
    let mut out = Vec::new();
    for q in QUERIES {
        out.push(format!(
            "/prometheus/api/v1/query?query={}&time={end}",
            enc(q)
        ));
        out.push(format!(
            "/prometheus/api/v1/query_range?query={}&start={start}&end={end}&step=30",
            enc(q)
        ));
    }
    out.push("/prometheus/api/v1/cardinality/label_names".to_string());
    out.push(format!(
        "/prometheus/api/v1/cardinality/label_names?selector={}",
        enc("{job=\"api\"}")
    ));
    out.push(
        "/prometheus/api/v1/cardinality/label_values?label_names[]=job&label_names[]=room"
            .to_string(),
    );
    out.push("/prometheus/api/v1/cardinality/active_series?selector=w5_requests_total".to_string());
    out.push(format!(
        "/prometheus/api/v1/cardinality/active_series?selector={}",
        enc("{job=\"db\"}")
    ));
    out
}

/// Go merges sharded active-series responses in arrival order; everything else is compared raw.
fn normalize(path: &str, body: &str) -> String {
    if !path.contains("/cardinality/active_series") {
        return body.to_string();
    }
    let Ok(mut v) = serde_json::from_str::<Value>(body) else {
        return body.to_string();
    };
    if let Some(arr) = v.get_mut("data").and_then(Value::as_array_mut) {
        arr.sort_by_key(|s| s.to_string());
    }
    v.to_string()
}

pub struct PathResult {
    pub responses: Vec<(String, u16, String)>,
    pub eval_ok: f64,
    pub stream_ok: f64,
    pub result_ok: f64,
}

pub async fn run_reads(client: &reqwest::Client, path: &QueryPath, t0: i64) -> PathResult {
    let q0 = path.querier.metrics(client).await;
    let f0 = path.frontend.metrics(client).await;
    let mut responses = Vec::new();
    for p in read_paths(t0) {
        let (code, body) = get(client, path.frontend.p.http, &p, TENANT, &[]).await;
        responses.push((p.clone(), code, normalize(&p, &body)));
    }
    let q1 = path.querier.metrics(client).await;
    let f1 = path.frontend.metrics(client).await;
    let eval = |m: &str| {
        metric_sum(
            m,
            "cortex_querier_request_duration_seconds_count",
            &[
                ("method", "gRPC"),
                ("route", EVAL_ROUTE),
                ("status_code", "OK"),
            ],
        )
    };
    let fe = |m: &str, route: &str| {
        metric_sum(
            m,
            "cortex_request_duration_seconds_count",
            &[("method", "gRPC"), ("route", route), ("status_code", "OK")],
        )
    };
    PathResult {
        responses,
        eval_ok: eval(&q1) - eval(&q0),
        stream_ok: fe(&f1, STREAM_ROUTE) - fe(&f0, STREAM_ROUTE),
        result_ok: fe(&f1, RESULT_ROUTE) - fe(&f0, RESULT_ROUTE),
    }
}

pub fn diff(
    label: &str,
    baseline: &PathResult,
    got: &PathResult,
    exact_counts: bool,
) -> Vec<String> {
    let mut errs = Vec::new();
    for ((path, bc, bb), (_, gc, gb)) in baseline.responses.iter().zip(&got.responses) {
        if bc != &200 {
            errs.push(format!(
                "[{label}] all-Go baseline {path} returned {bc}: {bb}"
            ));
        }
        if bc != gc || bb != gb {
            errs.push(format!(
                "[{label}] {path}\n  go:   {bc} {bb}\n  got:  {gc} {gb}"
            ));
        }
    }
    if got.eval_ok <= 0.0 {
        errs.push(format!(
            "[{label}] querier served no remote-execution requests (route {EVAL_ROUTE}: +{})",
            got.eval_ok
        ));
    }
    if got.stream_ok <= 0.0 {
        errs.push(format!(
            "[{label}] query-frontend received no {STREAM_ROUTE} calls (+{})",
            got.stream_ok
        ));
    }
    if exact_counts {
        if got.eval_ok != baseline.eval_ok {
            errs.push(format!(
                "[{label}] {EVAL_ROUTE} count {} != all-Go {}",
                got.eval_ok, baseline.eval_ok
            ));
        }
        if got.stream_ok != baseline.stream_ok {
            errs.push(format!(
                "[{label}] {STREAM_ROUTE} count {} != all-Go {}",
                got.stream_ok, baseline.stream_ok
            ));
        }
        if got.result_ok != baseline.result_ok {
            errs.push(format!(
                "[{label}] {RESULT_ROUTE} (httpgrpc) count {} != all-Go {}",
                got.result_ok, baseline.result_ok
            ));
        }
    }
    errs
}

/// Runs one matrix case for one compression: all-Go baseline on a Go data cluster, then the
/// mixed path (on the same Go data cluster, or on an all-Rust data cluster for `all_rust`).
pub async fn run_case(
    tmp: &Path,
    compression: &str,
    fe: Impl,
    sched: Impl,
    q: Impl,
    all_rust: bool,
) -> Vec<String> {
    let c = client();
    let t0 = workload_t0();
    let root = tmp.join(compression);
    let go_data = start_data(Impl::Go, &root, compression).await;
    push_workload(&c, &go_data, t0).await;
    let base_path = start_path(
        &go_data,
        Impl::Go,
        Impl::Go,
        Impl::Go,
        compression,
        "baseline",
    )
    .await;
    let baseline = run_reads(&c, &base_path, t0).await;
    base_path.stop();
    let mut errs = Vec::new();
    if baseline.eval_ok <= 0.0 || baseline.stream_ok <= 0.0 {
        errs.push(format!(
            "all-Go baseline did not use remote execution: eval={} stream={}",
            baseline.eval_ok, baseline.stream_ok
        ));
    }
    let (rust_data, data) = if all_rust {
        let rd = start_data(Impl::Rust, &root, compression).await;
        push_workload(&c, &rd, t0).await;
        (Some(rd), None)
    } else {
        (None, Some(&go_data))
    };
    let data = data.unwrap_or_else(|| rust_data.as_ref().unwrap());
    let path = start_path(data, fe, sched, q, compression, "case").await;
    let label = format!("{compression}: {}", path.label);
    let got = run_reads(&c, &path, t0).await;
    errs.extend(diff(&label, &baseline, &got, fe == Impl::Go && !all_rust));
    if !errs.is_empty() {
        errs.push(format!(
            "[{label}] frontend log tail:\n{}\nscheduler log tail:\n{}\nquerier log tail:\n{}",
            path.frontend.log_tail(),
            path.scheduler.log_tail(),
            path.querier.log_tail()
        ));
    }
    path.stop();
    if let Some(rd) = rust_data {
        rd.distributor.stop();
        rd.ingester.stop();
    }
    go_data.distributor.stop();
    go_data.ingester.stop();
    errs
}

pub fn run_matrix(fe: Impl, sched: Impl, q: Impl, all_rust: bool) {
    let _permit = heavy_permit();
    mimir_common::block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut errs = Vec::new();
        for compression in ["snappy", "s2"] {
            errs.extend(run_case(tmp.path(), compression, fe, sched, q, all_rust).await);
        }
        assert!(
            errs.is_empty(),
            "{} mismatches:\n{}",
            errs.len(),
            errs.join("\n")
        );
    });
}

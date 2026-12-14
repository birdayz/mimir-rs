//! Wave 2 Track T0-D Tier-2 conformance: boot the unmodified Go mimir and the Rust port
//! side by side for every Wave 0/1 target newly wired into mimir-cmd.
//!
//! Every test uses isolated loopback ports from mimir_conformance::free_test_port() and compares
//! observable HTTP/gRPC state. Dynamic timestamps, ports and process-specific IDs are normalized
//! before comparison.

use std::path::Path;
use std::time::Duration;

use mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME;
use mimir_conformance::free_test_port;
use mimir_conformance::oracle::{KfakeBrokerRequest, SpawnedKfakeBroker};
use mimir_conformance::twin::{http_get, start_mimir, wait_ready, Impl, Proc};
use mimir_proto::blockbuilderschedulerpb::block_builder_scheduler_client::BlockBuilderSchedulerClient;
use mimir_proto::blockbuilderschedulerpb::{AssignJobRequest, UpdateJobRequest};
use mimir_proto::cortexpb;
use mimir_proto::ingesterpb::ingester_client::IngesterClient;
use mimir_proto::ingesterpb::UserStatsRequest;
use mimir_proto::prost::Message as _;
use mimir_usagetracker::usagetrackerpb::usage_tracker_client::UsageTrackerClient;
use mimir_usagetracker::usagetrackerpb::{
    GetUsersCloseToLimitRequest, TrackSeriesBatchRequest, TrackSeriesBatchUser,
};
use serde_json::Value;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;

const BOTH: [Impl; 2] = [Impl::Go, Impl::Rust];

#[derive(Clone, Copy)]
struct Ports {
    http: u16,
    grpc: u16,
    memberlist: u16,
}

fn ports() -> Ports {
    Ports {
        http: free_test_port(),
        grpc: free_test_port(),
        memberlist: free_test_port(),
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}

fn base(target: &str, p: &Ports) -> String {
    format!(
        r#"target: {target}
multitenancy_enabled: true
server:
  http_listen_address: 127.0.0.1
  http_listen_port: {http}
  grpc_listen_address: 127.0.0.1
  grpc_listen_port: {grpc}
  log_level: warn
usage_stats:
  enabled: false
activity_tracker:
  filepath: ""
memberlist:
  node_name: {target}
  bind_addr: [127.0.0.1]
  bind_port: {memberlist}
  advertise_addr: 127.0.0.1
  advertise_port: {memberlist}
"#,
        http = p.http,
        grpc = p.grpc,
        memberlist = p.memberlist,
    )
}

fn with_tenant<T>(tenant: &str, msg: T) -> tonic::Request<T> {
    let mut req = tonic::Request::new(msg);
    req.metadata_mut().insert(
        LOWER_ORG_ID_HEADER_NAME,
        MetadataValue::try_from(tenant).unwrap(),
    );
    req
}

async fn get(client: &reqwest::Client, port: u16, path: &str) -> (u16, String) {
    let (code, _, body) = http_get(client, port, path, false).await.unwrap();
    (code, body)
}

fn strip_between(body: &str, start: &str, end: &str) -> String {
    let mut out = body.to_string();
    while let Some(i) = out.find(start) {
        let Some(j) = out[i..].find(end) else {
            break;
        };
        out.replace_range(i..i + j + end.len(), "<dynamic>");
    }
    out
}

fn normalize_services(body: &str) -> String {
    let out = strip_between(body, "<p>Current time: ", "</p>");
    out.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

fn normalize_usage_json(path: &str, body: &str) -> String {
    let mut v: Value = serde_json::from_str(body).expect("usage tracker JSON");
    if path == "/usage-tracker/partitions" {
        v["now"] = Value::from("<time>");
        return v.to_string();
    }
    if path == "/usage-tracker/instance-ring" {
        if let Some(shards) = v["shards"].as_array_mut() {
            for s in shards {
                s["timestamp"] = Value::from("<time>");
                s["registered_timestamp"] = Value::from("<time>");
                s["read_only_updated_timestamp"] = Value::from("<time>");
                if let Some(addr) = s["address"].as_str() {
                    let host = addr.rsplit_once(':').map_or(addr, |(h, _)| h);
                    s["address"] = Value::from(format!("{host}:<port>"));
                }
            }
        }
    }
    if let Some(partitions) = v["partitions"].as_array_mut() {
        for p in partitions {
            p["state_timestamp"] = Value::from("<time>");
            if let Some(tokens) = p["tokens"].as_array_mut() {
                let n = tokens.len();
                *tokens = vec![Value::from("<token>"); n];
            }
        }
    }
    normalize_ring(&v.to_string())
}

fn normalize_ring(body: &str) -> String {
    let mut v: Value = serde_json::from_str(body).unwrap_or(Value::String(body.to_string()));
    if v.get("now").is_some() {
        v["now"] = Value::from("<time>");
    }
    if let Some(shards) = v["shards"].as_array_mut() {
        shards.sort_by_key(|s| s["id"].as_str().unwrap_or("").to_string());
        for s in shards {
            if let Some(tokens) = s["tokens"].as_array_mut() {
                let n = tokens.len();
                *tokens = vec![Value::from("<token>"); n];
            }
        }
    }
    if let Some(instances) = v["instances"].as_array_mut() {
        for i in instances {
            i["timestamp"] = Value::from("<time>");
        }
    }
    v.to_string()
}

fn metric_lines(body: &str, prefixes: &[&str]) -> Vec<String> {
    body.lines()
        .filter(|l| !l.starts_with('#') && prefixes.iter().any(|p| l.starts_with(p)))
        .map(str::to_string)
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn prometheus_remote_write(series: Vec<cortexpb::TimeSeries>) -> Vec<u8> {
    let req = cortexpb::WriteRequest {
        timeseries: series,
        ..Default::default()
    };
    snap::raw::Encoder::new()
        .compress_vec(&req.encode_to_vec())
        .unwrap()
}

async fn remote_write_push(
    client: &reqwest::Client,
    port: u16,
    tenant: &str,
    body: Vec<u8>,
) -> (u16, String) {
    let resp = client
        .post(format!("http://127.0.0.1:{port}/api/v1/push"))
        .header(LOWER_ORG_ID_HEADER_NAME, tenant)
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .header("X-Prometheus-Remote-Write-Version", "0.1.0")
        .body(body)
        .send()
        .await
        .unwrap();
    (resp.status().as_u16(), resp.text().await.unwrap())
}

async fn ingester_user_stats(port: u16, tenant: &str) -> (f64, u64) {
    let channel = Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = IngesterClient::new(channel);
    let resp = client
        .user_stats(with_tenant(
            tenant,
            UserStatsRequest {
                count_method: 0,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    (resp.ingestion_rate, resp.num_series)
}

async fn wait_for_series(port: u16, tenant: &str, want: u64) -> (f64, u64) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let stats = ingester_user_stats(port, tenant).await;
        if stats.1 == want {
            return stats;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "series count did not reach {want}: {stats:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn assert_ready_same(go: &Proc, rust: &Proc, go_body: &str, rust_body: &str) {
    assert_eq!(go_body, rust_body, "ready body differs:
GO:
{}
RUST:
{}", go.log(), rust.log());
}

async fn boot(which: Impl, name: &str, dir: &Path, yaml: &str) -> (Proc, reqwest::Client) {
    let client = client();
    let proc = start_mimir(which, name, dir, yaml, &[]);
    (proc, client)
}

async fn stop(mut proc: Proc) {
    proc.sigterm();
    let status = proc
        .wait_exit(Duration::from_secs(30))
        .unwrap_or_else(|| panic!("{} did not stop:
{}", proc.name, proc.log()));
    assert!(status.success(), "{} exit {status}:
{}", proc.name, proc.log());
}

#[test]
fn w2_overrides_exporter_twin() {
    mimir_common::block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let p = ports();
            let dir = tmp.path().join(which.name());
            let yaml = format!(
                "{}overrides_exporter:
  enabled_metrics: ingestion_rate,ingestion_burst_size
  ring:
    enabled: true
    kvstore:
      store: inmemory
", base("overrides-exporter", &p)
            );
            let (mut proc, client) = boot(which, "overrides-exporter", &dir, &yaml).await;
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(30)).await;
            let (code, ready) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200);
            let (code, ring) = get(&client, p.http, "/overrides-exporter/ring").await;
            assert_eq!(code, 200);
            assert!(!ring.is_empty());
            let (code, metrics) = get(&client, p.http, "/metrics").await;
            assert_eq!(code, 200);
            let selected = metric_lines(&metrics, &["cortex_overrides", "cortex_limits"]);
            assert!(!selected.is_empty(), "{} missing override metrics", which.name());
            procs.push((proc, ready, selected));
        }
        assert_ready_same(&procs[0].0, &procs[1].0, &procs[0].1, &procs[1].1);
        assert_eq!(procs[0].2, procs[1].2, "override metric families differ");
        for (proc, ..) in procs {
            stop(proc).await;
        }
    });
}

#[test]
fn w2_usage_tracker_twin() {
    mimir_common::block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut brokers = Vec::new();
        let mut procs = Vec::new();
        for which in BOTH {
            let events_broker = SpawnedKfakeBroker::spawn(&KfakeBrokerRequest {
                topic: "usage-tracker-events".into(),
                partitions: 8,
                compression: None,
                records: vec![],
            })
            .unwrap();
            let snapshots_broker = SpawnedKfakeBroker::spawn(&KfakeBrokerRequest {
                topic: "usage-tracker-snapshots".into(),
                partitions: 8,
                compression: None,
                records: vec![],
            })
            .unwrap();
            let p = ports();
            let dir = tmp.path().join(which.name());
            let yaml = format!(
                "{}usage_tracker:
  enabled: true
  partitions: 8
  partition_reconcile_interval: 1s
  instance_ring:
    instance_id: usage-tracker-0
    instance_addr: 127.0.0.1
  partition_ring:
    kvstore:
      store: inmemory
  events_storage_writer:
    address: {}
    topic: {}
    auto_create_topic_default_partitions: 8
  events_storage_reader:
    address: {}
    topic: {}
  snapshots_metadata_writer:
    address: {}
    topic: {}
    auto_create_topic_default_partitions: 8
  snapshots_metadata_reader:
    address: {}
    topic: {}
", base("usage-tracker", &p),
                events_broker.broker_addr(), events_broker.topic(),
                events_broker.broker_addr(), events_broker.topic(),
                snapshots_broker.broker_addr(), snapshots_broker.topic(),
                snapshots_broker.broker_addr(), snapshots_broker.topic(),
            );
            brokers.push((events_broker, snapshots_broker));
            let (mut proc, client) = boot(which, "usage-tracker", &dir, &yaml).await;
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(60)).await;
            let (code, body) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {body}", which.name());
            let mut pages = Vec::new();
            for path in ["/usage-tracker/partitions", "/usage-tracker/instance-ring", "/usage-tracker/partition-ring"] {
                let (code, body) = {
                    let (code, _, body) = http_get(&client, p.http, path, true).await.unwrap();
                    (code, body)
                };
                assert_eq!(code, 200, "{} {path}: {body}", which.name());
                pages.push((path, normalize_usage_json(path, &body)));
            }
            let channel = Channel::from_shared(format!("http://127.0.0.1:{}", p.grpc))
                .unwrap()
                .connect()
                .await
                .unwrap();
            let mut grpc = UsageTrackerClient::new(channel);
            let track = grpc
                .track_series_batch(with_tenant("tenant-a", TrackSeriesBatchRequest {
                    partitions: vec![mimir_usagetracker::usagetrackerpb::TrackSeriesBatchPartition {
                        partition: 0,
                        users: vec![TrackSeriesBatchUser {
                            user_id: "tenant-a".into(),
                            series_hashes: vec![1, 2, 3],
                        }],
                    }],
                }))
                .await
                .unwrap()
                .into_inner();
            let close = grpc
                .get_users_close_to_limit(with_tenant("tenant-a", GetUsersCloseToLimitRequest { partition: 0 }))
                .await
                .unwrap()
                .into_inner();
            procs.push((proc, pages, track.rejections.len(), close.partition));
        }
        if procs[0].1 != procs[1].1 {
            for ((gp, gv), (_, rv)) in procs[0].1.iter().zip(&procs[1].1) {
                if gv != rv {
                    eprintln!("DIFF {gp}:\nGO: {gv}\nRUST: {rv}");
                }
            }
        }
        assert_eq!(procs[0].1, procs[1].1, "usage tracker pages differ");
        assert_eq!(procs[0].2, procs[1].2, "TrackSeriesBatch rejection count differs");
        assert_eq!(procs[0].3, procs[1].3, "GetUsersCloseToLimit partition differs");
        for (proc, ..) in procs {
            stop(proc).await;
        }
    });
}

#[test]
fn w2_distributor_ingester_twin() {
    mimir_common::block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let p = ports();
            let dir = tmp.path().join(which.name());
            let yaml = format!(
                "{}ingester:
  ring:
    kvstore:
      store: inmemory
    replication_factor: 1
    min_ready_duration: 0s
    final_sleep: 0s
    instance_addr: 127.0.0.1
blocks_storage:
  backend: filesystem
  filesystem:
    dir: {}
  tsdb:
    dir: {}
    ship_interval: 0s
distributor:
  ring:
    kvstore:
      store: inmemory
    instance_addr: 127.0.0.1
",
                base("distributor,ingester", &p),
                dir.join("blocks").display(),
                dir.join("tsdb").display(),
            );
            let (mut proc, client) = boot(which, "distributor-ingester", &dir, &yaml).await;
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(60)).await;
            let (code, ready) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {ready}", which.name());
            let body = prometheus_remote_write(vec![cortexpb::TimeSeries {
                labels: vec![
                    cortexpb::LabelPair::from_strs("__name__", "w2_twin_metric"),
                    cortexpb::LabelPair::from_strs("job", "twin"),
                ],
                samples: vec![cortexpb::Sample {
                    value: 42.0,
                    timestamp_ms: 1_700_000_000_000,
                }],
                ..Default::default()
            }]);
            let (code, push) = remote_write_push(&client, p.http, "tenant-a", body).await;
            assert_eq!(code, 200, "{} push: {push}", which.name());
            let stats = wait_for_series(p.grpc, "tenant-a", 1).await;
            assert_eq!(stats.1, 1);
            let (code, services) = get(&client, p.http, "/services").await;
            assert_eq!(code, 200);
            assert!(services.contains("distributor-service"));
            assert!(services.contains("ingester-service"));
            procs.push((proc, ready, normalize_services(&services), stats));
        }
        assert_ready_same(&procs[0].0, &procs[1].0, &procs[0].1, &procs[1].1);
        assert_eq!(procs[0].2, procs[1].2, "services page differs");
        assert_eq!(procs[0].3, procs[1].3, "user stats differ");
        for (proc, ..) in procs {
            stop(proc).await;
        }
    });
}

#[test]
fn w2_alertmanager_twin() {
    mimir_common::block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let config_dir = tmp.path().join("configs");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::write(
            config_dir.join("tenant-a.yaml"),
            "route:\n  receiver: default\nreceivers:\n  - name: default\n",
        )
        .unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let p = ports();
            let dir = tmp.path().join(which.name());
            let yaml = format!(
                "{}alertmanager:
  data_dir: {}
  external_url: http://127.0.0.1:{}/alertmanager
alertmanager_storage:
  backend: local
  local:
    path: {}
",
                base("alertmanager", &p),
                dir.join("data-alertmanager").display(),
                p.http,
                config_dir.display(),
            );
            let (mut proc, client) = boot(which, "alertmanager", &dir, &yaml).await;
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(60)).await;
            let (code, ready) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {ready}", which.name());
            let (code, status) = get(&client, p.http, "/multitenant_alertmanager/status").await;
            assert_eq!(code, 200);
            assert!(status.trim_end().contains("Alertmanager Status: Running"));
            let (code, configs) = get(&client, p.http, "/multitenant_alertmanager/configs").await;
            assert_eq!(code, 200);
            assert!(configs.contains("tenant-a"));
            assert!(configs.contains("receiver: default"));
            let (code, services) = get(&client, p.http, "/services").await;
            assert_eq!(code, 200);
            assert!(services.contains("alertmanager"));
            procs.push((proc, ready, status, configs, normalize_services(&services)));
        }
        assert_ready_same(&procs[0].0, &procs[1].0, &procs[0].1, &procs[1].1);
        assert_eq!(procs[0].2, procs[1].2, "status page differs");
        assert_eq!(procs[0].3, procs[1].3, "configs differ");
        assert_eq!(procs[0].4, procs[1].4, "services page differs");
        for (proc, ..) in procs {
            stop(proc).await;
        }
    });
}

#[test]
fn w2_block_builder_scheduler_twin() {
    mimir_common::block_on_for_tests(async {
        let broker = SpawnedKfakeBroker::spawn(&KfakeBrokerRequest {
            topic: "ingest".into(),
            partitions: 1,
            compression: None,
            records: vec![],
        })
        .unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let p = ports();
            let dir = tmp.path().join(which.name());
            let yaml = format!(
                "{}ingest_storage:
  kafka:
    address: {}
    topic: {}
    auto_create_topic_default_partitions: 1
",
                base("block-builder-scheduler", &p),
                broker.broker_addr(),
                broker.topic(),
            );
            let (mut proc, client) = boot(which, "block-builder-scheduler", &dir, &yaml).await;
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(60)).await;
            let (code, ready) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {ready}", which.name());
            let (code, services) = get(&client, p.http, "/services").await;
            assert_eq!(code, 200);
            assert!(services.contains("block-builder-scheduler"));
            let services = normalize_services(&services);
            let (code, metrics) = get(&client, p.http, "/metrics").await;
            assert_eq!(code, 200);
            let selected = metric_lines(
                &metrics,
                &["cortex_blockbuilder_scheduler_", "cortex_blockbuilder_scheduler_outstanding_jobs"],
            );
            assert!(!selected.is_empty(), "{} missing scheduler metrics", which.name());
            let channel = Channel::from_shared(format!("http://127.0.0.1:{}", p.grpc))
                .unwrap()
                .connect()
                .await
                .unwrap();
            let mut grpc = BlockBuilderSchedulerClient::new(channel);
            let assign = grpc
                .assign_job(AssignJobRequest {
                    worker_id: "worker-1".into(),
                })
                .await;
            let update = grpc
                .update_job(UpdateJobRequest {
                    key: None,
                    worker_id: "worker-1".into(),
                    spec: None,
                    complete: true,
                })
                .await;
            procs.push((proc, ready, services, selected, assign.err().map(|e| e.code()), update.err().map(|e| e.code())));
        }
        assert_ready_same(&procs[0].0, &procs[1].0, &procs[0].1, &procs[1].1);
        assert_eq!(procs[0].2, procs[1].2, "services page differs");
        assert_eq!(procs[0].3, procs[1].3, "scheduler metrics differ");
        assert_eq!(procs[0].4, procs[1].4, "AssignJob outcome differs");
        assert_eq!(procs[0].5, procs[1].5, "UpdateJob outcome differs");
        for (proc, ..) in procs {
            // Upstream dereferences a nil req.Spec in UpdateJob, which panics and kills the
            // process; the client observes codes.Unknown. There is nothing to stop gracefully.
            if proc.name == "go-block-builder-scheduler" {
                drop(proc);
            } else {
                stop(proc).await;
            }
        }
    });
}

#[test]
fn w2_continuous_test_twin() {
    mimir_common::block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let p = ports();
            let dir = tmp.path().join(which.name());
            let yaml = base("continuous-test", &p);
            let extra = vec![
                format!("-tests.write-endpoint=http://127.0.0.1:{}", p.http),
                format!("-tests.read-endpoint=http://127.0.0.1:{}", p.http),
                "-tests.write-read-series-test.num-series=0".to_string(),
            ];
            let client = client();
            let mut proc = start_mimir(which, "continuous-test", &dir, &yaml, &extra);
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(60)).await;
            let (code, ready) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {ready}", which.name());
            let (code, services) = get(&client, p.http, "/services").await;
            assert_eq!(code, 200);
            assert!(services.contains("continuous-test"));
            let services = normalize_services(&services);
            let (code, metrics) = get(&client, p.http, "/metrics").await;
            assert_eq!(code, 200);
            let selected = metric_lines(
                &metrics,
                &[
                    "mimir_continuous_test_writes_total",
                    "mimir_continuous_test_queries_total",
                ],
            );
            assert!(!selected.is_empty(), "{} missing continuous-test metrics", which.name());
            procs.push((proc, ready, services, selected));
        }
        assert_ready_same(&procs[0].0, &procs[1].0, &procs[0].1, &procs[1].1);
        assert_eq!(procs[0].2, procs[1].2, "services page differs");
        assert_eq!(procs[0].3, procs[1].3, "continuous-test metrics differ");
        for (proc, ..) in procs {
            stop(proc).await;
        }
    });
}

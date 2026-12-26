//! Wave 2 Track T0-E Tier-2 conformance: boot the unmodified Go mimir and the Rust port
//! side by side for the five Wave 2 targets wired into mimir-cmd (store-gateway, compactor,
//! compactor-scheduler, query-scheduler, query-frontend).
//!
//! Every test uses isolated loopback ports from mimir_conformance::free_test_port() and compares
//! observable HTTP/gRPC state. Dynamic timestamps, ports and process-specific IDs are normalized.

use std::path::Path;
use std::time::Duration;

use mimir_common::block_on_for_tests;
use mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME;
use mimir_conformance::free_test_port;
use mimir_conformance::twin::{http_get, start_mimir, wait_ready, Impl, Proc};
use mimir_proto::compactorschedulerpb::compactor_scheduler_client::CompactorSchedulerClient;
use mimir_proto::compactorschedulerpb::LeaseJobRequest;
use mimir_proto::frontendv2pb::frontend_for_querier_client::FrontendForQuerierClient;
use mimir_proto::frontendv2pb::QueryResultRequest;
use mimir_proto::schedulerpb::scheduler_for_frontend_client::SchedulerForFrontendClient;
use mimir_proto::schedulerpb::scheduler_for_querier_client::SchedulerForQuerierClient;
use mimir_proto::schedulerpb::NotifyQuerierShutdownRequest;
use mimir_proto::storegatewaypb::store_gateway_client::StoreGatewayClient;
use mimir_proto::storepb::{LabelMatcher, LabelNamesRequest, LabelValuesRequest, SeriesRequest};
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

async fn get(client: &reqwest::Client, port: u16, path: &str) -> (u16, String) {
    let (code, _, body) = http_get(client, port, path, false).await.unwrap();
    (code, body)
}

fn with_tenant<T>(tenant: &str, msg: T) -> tonic::Request<T> {
    let mut req = tonic::Request::new(msg);
    req.metadata_mut().insert(
        LOWER_ORG_ID_HEADER_NAME,
        MetadataValue::try_from(tenant).unwrap(),
    );
    req
}

// Store-gateway's RPC contract takes the tenant from its own metadata key; the gRPC auth
// interceptor additionally requires x-scope-orgid.
fn with_store_tenant<T>(tenant: &str, msg: T) -> tonic::Request<T> {
    let mut req = with_tenant(tenant, msg);
    req.metadata_mut()
        .insert("__org_id__", MetadataValue::try_from(tenant).unwrap());
    req
}

async fn channel(port: u16) -> Channel {
    Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap()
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

fn normalize_services(body: &str) -> Vec<String> {
    let v: Value = serde_json::from_str(body).unwrap_or(Value::String(body.to_string()));
    if let Some(services) = v["services"].as_array() {
        let mut out: Vec<String> = services
            .iter()
            .map(|s| {
                format!(
                    "{}={}",
                    s["name"].as_str().unwrap_or(""),
                    s["status"].as_str().unwrap_or("")
                )
            })
            .collect();
        out.sort();
        return out;
    }
    strip_between(body, "<p>Current time: ", "</p>")
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect()
}

fn normalize_tenants(body: &str) -> Vec<String> {
    let mut v: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    if let Some(obj) = v.as_object_mut() {
        obj.remove("now");
    }
    v["tenants"]
        .as_array()
        .map(|tenants| {
            let mut out: Vec<String> = tenants
                .iter()
                .map(|t| t.as_str().unwrap_or_default().to_string())
                .collect();
            out.sort();
            out
        })
        .unwrap_or_else(|| {
            strip_between(body, "<p>Current time: ", "</p>")
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .map(str::to_string)
                .collect()
        })
}

fn metric_names(body: &str, prefixes: &[&str]) -> Vec<String> {
    let mut out: Vec<String> = body
        .lines()
        .filter(|l| !l.starts_with('#'))
        .filter_map(|l| l.split(['{', ' ']).next())
        .filter(|name| prefixes.iter().any(|p| name.starts_with(p)))
        .map(str::to_string)
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    out.sort();
    out
}

async fn boot(which: Impl, name: &str, dir: &Path, yaml: &str) -> (Proc, reqwest::Client) {
    let client = client();
    let proc = start_mimir(which, name, dir, yaml, &[]);
    (proc, client)
}

async fn stop(mut proc: Proc) {
    proc.sigterm();
    let status = proc.wait_exit(Duration::from_secs(30)).unwrap_or_else(|| {
        panic!(
            "{} did not stop:
{}",
            proc.name,
            proc.log()
        )
    });
    assert!(
        status.success(),
        "{} exit {status}:
{}",
        proc.name,
        proc.log()
    );
}

fn eq_label(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher {
        r#type: mimir_proto::storepb::label_matcher::Type::LabelMatcher_EQ as i32,
        name: name.to_string(),
        value: value.to_string(),
    }
}

/// Writes a real ULID block into the filesystem bucket under `tenant` and publishes its
/// bucket index. Returns the block ULID so the store-gateway twin can query it.
async fn write_block_and_bucket_index(bucket_dir: &Path, tenant: &str) -> String {
    let mint = 1_700_000_000_000i64;
    let maxt = mint + 10_000;
    let mut xc = mimir_tsdb::chunkenc::XorChunk::new();
    {
        let mut app = xc.appender().unwrap();
        app.append(0, mint, 1.5).unwrap();
        app.append(0, maxt - 1, 2.5).unwrap();
    }
    let tenant_dir = bucket_dir.join(tenant);
    std::fs::create_dir_all(&tenant_dir).unwrap();
    let meta = mimir_tsdb::compact::write_block_from_series(
        &tenant_dir,
        mint,
        maxt,
        vec![mimir_tsdb::compact::CompactionSeries {
            labels: mimir_tsdb::labels::Labels::from_pairs([
                ("__name__", "w3_sg_metric"),
                ("job", "twin"),
            ]),
            chunks: vec![mimir_tsdb::chunks_block::ChunkMeta {
                ref_id: 0,
                min_time: mint,
                max_time: maxt - 1,
                chunk: Some(mimir_tsdb::chunkenc::EncodedChunk::Xor(xc)),
            }],
            tombstones: Vec::new(),
        }],
        mimir_tsdb::block::BlockMetaCompaction::default(),
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let ulid = meta.ulid.to_string();
    let storage_meta =
        mimir_storage::BlockMeta::read_from_dir(tenant_dir.join(ulid.clone())).unwrap();

    let index = mimir_storage::tsdb_blocks::bucketindex::Index {
        version: mimir_storage::tsdb_blocks::bucketindex::INDEX_VERSION_2,
        blocks: mimir_storage::tsdb_blocks::bucketindex::Blocks(vec![
            mimir_storage::tsdb_blocks::bucketindex::block_from_thanos_meta(&storage_meta),
        ]),
        block_deletion_marks: Default::default(),
        updated_at: 1,
    };
    let bucket = mimir_storage::BucketClient::new_filesystem(bucket_dir).unwrap();
    mimir_storage::tsdb_blocks::bucketindex::write_index(&bucket, tenant, &index)
        .await
        .unwrap();
    ulid
}

#[test]
fn w3_query_scheduler_twin() {
    block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let p = ports();
            let dir = tmp.path().join(which.name());
            let yaml = format!(
                "{}query_scheduler:
  service_discovery_mode: ring
  ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
",
                base("query-scheduler", &p)
            );
            let (mut proc, client) = boot(which, "query-scheduler", &dir, &yaml).await;
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(30)).await;
            let (code, ready) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {ready}", which.name());
            let (_, _, services) = http_get(&client, p.http, "/services", true).await.unwrap();
            let services = normalize_services(&services);
            assert!(
                services.iter().any(|s| s == "query-scheduler=Running"),
                "{} services: {services:?}",
                which.name()
            );
            let (code, ring) = get(&client, p.http, "/query-scheduler/ring").await;
            assert_eq!(code, 200, "{} ring: {ring}", which.name());
            assert!(
                ring.contains("Ring Status"),
                "{} ring page missing title",
                which.name()
            );
            let (code, metrics) = get(&client, p.http, "/metrics").await;
            assert_eq!(code, 200);
            let names = metric_names(&metrics, &["cortex_query_scheduler_"]);
            assert!(names
                .iter()
                .any(|n| n == "cortex_query_scheduler_connected_frontend_clients"));
            assert!(names
                .iter()
                .any(|n| n == "cortex_query_scheduler_connected_querier_clients"));
            assert!(names
                .iter()
                .any(|n| n == "cortex_query_scheduler_max_outstanding_requests_per_tenant"));

            let ch = channel(p.grpc).await;
            let mut frontend = SchedulerForFrontendClient::new(ch.clone());
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            tx.send(mimir_proto::schedulerpb::FrontendToScheduler {
                r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::INIT as i32,
                frontend_address: format!("127.0.0.1:{}", p.grpc),
                ..Default::default()
            })
            .await
            .unwrap();
            let mut stream = frontend
                .frontend_loop(tokio_stream::wrappers::ReceiverStream::new(rx))
                .await
                .unwrap()
                .into_inner();
            let first = stream.message().await.unwrap().unwrap();
            let mut querier = SchedulerForQuerierClient::new(ch);
            let shutdown = querier
                .notify_querier_shutdown(NotifyQuerierShutdownRequest {
                    querier_id: "querier-1".to_string(),
                })
                .await;
            procs.push((proc, ready, services, names, first.status, shutdown.is_ok()));
        }
        assert_eq!(procs[0].1, procs[1].1, "ready body differs");
        assert_eq!(procs[0].2, procs[1].2, "services differ");
        assert_eq!(procs[0].3, procs[1].3, "scheduler metric names differ");
        assert_eq!(procs[0].4, procs[1].4, "frontend INIT response differs");
        assert_eq!(
            procs[0].5, procs[1].5,
            "NotifyQuerierShutdown outcome differs"
        );
        assert_eq!(procs[0].4, 0, "frontend INIT should return OK");
        assert!(procs[0].5, "NotifyQuerierShutdown should succeed");
        for (proc, ..) in procs {
            stop(proc).await;
        }
    });
}

#[test]
fn w3_compactor_scheduler_twin() {
    block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let p = ports();
            let dir = tmp.path().join(which.name());
            let yaml = format!(
                "{}blocks_storage:
  backend: filesystem
  filesystem:
    dir: {}
compactor:
  data_dir: {}
",
                base("compactor-scheduler", &p),
                dir.join("blocks").display(),
                dir.join("data-compactor").display(),
            );
            let (mut proc, client) = boot(which, "compactor-scheduler", &dir, &yaml).await;
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(30)).await;
            let (code, ready) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {ready}", which.name());
            let (_, _, services) = http_get(&client, p.http, "/services", true).await.unwrap();
            let services = normalize_services(&services);
            assert!(
                services.iter().any(|s| s == "compactor-scheduler=Running"),
                "{} services: {services:?}",
                which.name()
            );
            let (code, metrics) = get(&client, p.http, "/metrics").await;
            assert_eq!(code, 200);
            let names = metric_names(&metrics, &["cortex_compactor_scheduler_"]);
            for expected in [
                "cortex_compactor_scheduler_active_jobs",
                "cortex_compactor_scheduler_pending_jobs",
                "cortex_compactor_scheduler_jobs_completed_total",
                "cortex_compactor_scheduler_repeated_job_failures_total",
            ] {
                assert!(
                    names.iter().any(|n| n == expected),
                    "{} missing metric {expected}: {names:?}",
                    which.name()
                );
            }
            let ch = channel(p.grpc).await;
            let mut grpc = CompactorSchedulerClient::new(ch);
            let lease = grpc
                .lease_job(with_tenant(
                    "tenant-a",
                    LeaseJobRequest {
                        worker_id: "worker-1".to_string(),
                        lane_requests: vec![],
                    },
                ))
                .await;
            let no_job = match lease {
                Ok(resp) => {
                    let resp = resp.into_inner();
                    resp.key.is_none() && resp.spec.is_none()
                }
                Err(_) => false,
            };
            procs.push((proc, ready, services, names, no_job));
        }
        assert_eq!(procs[0].1, procs[1].1, "ready body differs");
        assert_eq!(procs[0].2, procs[1].2, "services differ");
        assert_eq!(procs[0].3, procs[1].3, "scheduler metric names differ");
        assert_eq!(procs[0].4, procs[1].4, "LeaseJob empty outcome differs");
        assert!(
            procs[0].4,
            "LeaseJob with no jobs should return an empty response"
        );
        for (proc, ..) in procs {
            stop(proc).await;
        }
    });
}

#[test]
fn w3_compactor_twin() {
    block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let p = ports();
            let dir = tmp.path().join(which.name());
            let bucket_dir = dir.join("blocks");
            std::fs::create_dir_all(&bucket_dir).unwrap();
            // A real ULID block without a bucket index: the compactor must discover it and
            // generate the tenant bucket-index.json.gz.
            let ulid = {
                let mint = 1_700_000_000_000i64;
                let maxt = mint + 10_000;
                let mut xc = mimir_tsdb::chunkenc::XorChunk::new();
                {
                    let mut app = xc.appender().unwrap();
                    app.append(0, mint, 1.5).unwrap();
                    app.append(0, maxt - 1, 2.5).unwrap();
                }
                let tenant_dir = bucket_dir.join("tenant-a");
                std::fs::create_dir_all(&tenant_dir).unwrap();
                let meta = mimir_tsdb::compact::write_block_from_series(
                    &tenant_dir,
                    mint,
                    maxt,
                    vec![mimir_tsdb::compact::CompactionSeries {
                        labels: mimir_tsdb::labels::Labels::from_pairs([
                            ("__name__", "w3_compactor_metric"),
                            ("job", "twin"),
                        ]),
                        chunks: vec![mimir_tsdb::chunks_block::ChunkMeta {
                            ref_id: 0,
                            min_time: mint,
                            max_time: maxt - 1,
                            chunk: Some(mimir_tsdb::chunkenc::EncodedChunk::Xor(xc)),
                        }],
                        tombstones: Vec::new(),
                    }],
                    mimir_tsdb::block::BlockMetaCompaction::default(),
                    false,
                    0,
                )
                .unwrap()
                .unwrap();
                meta.ulid.to_string()
            };
            let yaml = format!(
                "{}blocks_storage:
  backend: filesystem
  filesystem:
    dir: {}
compactor:
  data_dir: {}
  compaction_interval: 1h
  sharding_ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
",
                base("compactor", &p),
                bucket_dir.display(),
                dir.join("data-compactor").display(),
            );
            let (mut proc, client) = boot(which, "compactor", &dir, &yaml).await;
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(60)).await;
            let (code, ready) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {ready}", which.name());
            let (_, _, services) = http_get(&client, p.http, "/services", true).await.unwrap();
            let services = normalize_services(&services);
            assert!(
                services.iter().any(|s| s == "compactor=Running"),
                "{} services: {services:?}",
                which.name()
            );
            let (code, ring) = get(&client, p.http, "/compactor/ring").await;
            assert_eq!(code, 200, "{} ring: {ring}", which.name());
            assert!(
                ring.contains("Ring Status"),
                "{} ring page missing title",
                which.name()
            );
            let (code, tenants) = get(&client, p.http, "/compactor/tenants").await;
            assert_eq!(code, 200, "{} tenants: {tenants}", which.name());
            assert!(
                tenants.contains("tenant-a"),
                "{} tenants page: {tenants}",
                which.name()
            );

            let bucket_index = bucket_dir.join("tenant-a").join("bucket-index.json.gz");
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            while !bucket_index.exists() && std::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            assert!(
                bucket_index.exists(),
                "{} did not generate bucket-index.json.gz (ulid {ulid}):
{}",
                which.name(),
                proc.log()
            );
            let idx = mimir_storage::tsdb_blocks::bucketindex::read_index(
                mimir_storage::BucketClient::new_filesystem(&bucket_dir).unwrap(),
                "tenant-a",
            )
            .await
            .unwrap();
            assert!(
                idx.blocks.iter().any(|b| b.id.to_string() == ulid),
                "{} bucket index does not contain {ulid}: {:?}",
                which.name(),
                idx.blocks
                    .iter()
                    .map(|b| b.id.to_string())
                    .collect::<Vec<_>>()
            );

            // cortex_compactor_meta_blocks_synced has no series before the first tenant is compacted.
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            let metrics = loop {
                let (code, metrics) = get(&client, p.http, "/metrics").await;
                assert_eq!(code, 200);
                if metrics
                    .lines()
                    .any(|l| l == "cortex_compactor_runs_completed_total 1")
                {
                    break metrics;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "{} did not complete a compaction run:\n{}",
                    which.name(),
                    proc.log()
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            };
            let names = metric_names(&metrics, &["cortex_compactor_"]);
            for expected in [
                "cortex_compactor_runs_started_total",
                "cortex_compactor_runs_completed_total",
                "cortex_compactor_blocks_marked_for_deletion_total",
                "cortex_compactor_last_successful_run_timestamp_seconds",
            ] {
                assert!(
                    names.iter().any(|n| n == expected),
                    "{} missing metric {expected}",
                    which.name()
                );
            }
            procs.push((proc, ready, services, names));
        }
        assert_eq!(procs[0].1, procs[1].1, "ready body differs");
        assert_eq!(procs[0].2, procs[1].2, "services differ");
        assert_eq!(procs[0].3, procs[1].3, "compactor metric names differ");
        for (proc, ..) in procs {
            stop(proc).await;
        }
    });
}

#[test]
fn w3_store_gateway_twin() {
    block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let p = ports();
            let dir = tmp.path().join(which.name());
            let bucket_dir = dir.join("blocks");
            std::fs::create_dir_all(&bucket_dir).unwrap();
            let ulid = write_block_and_bucket_index(&bucket_dir, "tenant-a").await;
            let yaml = format!(
                "{}blocks_storage:
  backend: filesystem
  filesystem:
    dir: {}
  bucket_store:
    sync_dir: {}
store_gateway:
  sharding_ring:
    replication_factor: 1
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
",
                base("store-gateway", &p),
                bucket_dir.display(),
                dir.join("sync").display(),
            );
            let (mut proc, client) = boot(which, "store-gateway", &dir, &yaml).await;
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(60)).await;
            let (code, ready) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {ready}", which.name());
            let (_, _, services) = http_get(&client, p.http, "/services", true).await.unwrap();
            let services = normalize_services(&services);
            assert!(
                services.iter().any(|s| s == "store-gateway=Running"),
                "{} services: {services:?}",
                which.name()
            );
            let (code, ring) = get(&client, p.http, "/store-gateway/ring").await;
            assert_eq!(code, 200, "{} ring: {ring}", which.name());
            assert!(
                ring.contains("Ring Status"),
                "{} ring page missing title",
                which.name()
            );

            let tenants = {
                let deadline = std::time::Instant::now() + Duration::from_secs(30);
                loop {
                    let (code, _, body) = http_get(&client, p.http, "/store-gateway/tenants", true)
                        .await
                        .unwrap();
                    assert_eq!(code, 200);
                    if body.contains("tenant-a") {
                        break normalize_tenants(&body);
                    }
                    assert!(
                        std::time::Instant::now() < deadline,
                        "{} never synced tenant-a: {body}
{}",
                        which.name(),
                        proc.log()
                    );
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            };

            let ch = channel(p.grpc).await;
            let mut grpc = StoreGatewayClient::new(ch);
            let names = grpc
                .label_names(with_store_tenant(
                    "tenant-a",
                    LabelNamesRequest {
                        start: 0,
                        end: i64::MAX,
                        matchers: vec![],
                        limit: 0,
                        request_hints: None,
                    },
                ))
                .await
                .unwrap()
                .into_inner();
            let values = grpc
                .label_values(with_store_tenant(
                    "tenant-a",
                    LabelValuesRequest {
                        label: "__name__".to_string(),
                        start: 0,
                        end: i64::MAX,
                        matchers: vec![],
                        limit: 0,
                        request_hints: None,
                    },
                ))
                .await
                .unwrap()
                .into_inner();
            let mut series = grpc
                .series(with_store_tenant(
                    "tenant-a",
                    SeriesRequest {
                        min_time: 0,
                        max_time: i64::MAX,
                        matchers: vec![eq_label("__name__", "w3_sg_metric")],
                        skip_chunks: false,
                        request_hints: None,
                        limit: 0,
                        streaming_chunks_batch_size: 0,
                    },
                ))
                .await
                .unwrap()
                .into_inner();
            let mut series_labels = Vec::new();
            let mut chunk_count = 0usize;
            while let Some(msg) = series.message().await.unwrap() {
                match msg.result {
                    Some(mimir_proto::storepb::series_response::Result::StreamingSeries(batch)) => {
                        for s in batch.series {
                            let mut labels: Vec<String> = s
                                .labels
                                .into_iter()
                                .map(|l| format!("{}={}", l.name, l.value))
                                .collect();
                            labels.sort();
                            series_labels.push(labels.join(","));
                        }
                    }
                    Some(mimir_proto::storepb::series_response::Result::StreamingChunks(batch)) => {
                        chunk_count += batch.series.iter().map(|s| s.chunks.len()).sum::<usize>();
                    }
                    _ => {}
                }
            }
            series_labels.sort();

            let (code, metrics) = get(&client, p.http, "/metrics").await;
            assert_eq!(code, 200);
            let names_metrics = metric_names(
                &metrics,
                &[
                    "cortex_bucket_store_",
                    "cortex_bucket_stores_",
                    "cortex_ring_",
                ],
            );
            for expected in [
                "cortex_bucket_store_blocks_loaded",
                "cortex_bucket_store_block_loads_total",
                "cortex_bucket_stores_tenants_discovered",
                "cortex_ring_members",
            ] {
                assert!(
                    names_metrics.iter().any(|n| n == expected),
                    "{} missing metric {expected}: {:?}",
                    which.name(),
                    names_metrics
                );
            }
            procs.push((
                proc,
                ready,
                services,
                tenants,
                names.names,
                values.values,
                series_labels,
                chunk_count,
                names_metrics,
                ulid,
            ));
        }
        assert_eq!(procs[0].1, procs[1].1, "ready body differs");
        assert_eq!(procs[0].2, procs[1].2, "services differ");
        assert_eq!(procs[0].3, procs[1].3, "tenants page differs");
        assert_eq!(procs[0].4, procs[1].4, "label names differ");
        assert_eq!(procs[0].5, procs[1].5, "label values differ");
        assert_eq!(procs[0].6, procs[1].6, "series labels differ");
        assert_eq!(procs[0].7, procs[1].7, "series chunk count differs");
        assert_eq!(procs[0].8, procs[1].8, "store-gateway metric names differ");
        assert_ne!(procs[0].9, procs[1].9, "twin ULIDs should be independent");
        assert!(
            procs[0].4.contains(&"__name__".to_string()),
            "missing __name__ label"
        );
        assert!(
            procs[0].5.contains(&"w3_sg_metric".to_string()),
            "missing metric value"
        );
        assert!(
            procs[0].6.iter().any(|s| s.contains("w3_sg_metric")),
            "missing series"
        );
        assert!(procs[0].7 > 0, "missing chunks");
        for (proc, ..) in procs {
            stop(proc).await;
        }
    });
}

#[test]
fn w3_query_frontend_twin() {
    block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let sched_ports = ports();
            let fe_ports = Ports {
                http: free_test_port(),
                grpc: free_test_port(),
                memberlist: free_test_port(),
            };
            // Start the scheduler for this implementation first, then point the frontend at it.
            let sched_dir = tmp.path().join(format!("{}-scheduler", which.name()));
            let sched_yaml = format!(
                "{}query_scheduler:
  service_discovery_mode: ring
  ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
",
                base("query-scheduler", &sched_ports)
            );
            let (mut sched, sched_client) =
                boot(which, "query-frontend-scheduler", &sched_dir, &sched_yaml).await;
            wait_ready(
                &sched_client,
                &mut sched,
                sched_ports.http,
                Duration::from_secs(30),
            )
            .await;

            let dir = tmp.path().join(which.name());
            let yaml = format!(
                "{}frontend:
  scheduler_address: 127.0.0.1:{}
  address: 127.0.0.1
  port: {}
  wait_for_querier_ring_on_startup: false
",
                base("query-frontend", &fe_ports),
                sched_ports.grpc,
                fe_ports.grpc,
            );
            let (mut proc, client) = boot(which, "query-frontend", &dir, &yaml).await;
            wait_ready(&client, &mut proc, fe_ports.http, Duration::from_secs(60)).await;
            let (code, ready) = get(&client, fe_ports.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {ready}", which.name());
            let (_, _, services) = http_get(&client, fe_ports.http, "/services", true)
                .await
                .unwrap();
            let services = normalize_services(&services);
            assert!(
                services.iter().any(|s| s == "query-frontend=Running"),
                "{} services: {services:?}",
                which.name()
            );

            // Query route behavior must match, including the missing tenant error.
            let (code, no_tenant) =
                get(&client, fe_ports.http, "/prometheus/api/v1/query?query=up").await;
            let resp = client
                .get(format!(
                    "http://127.0.0.1:{}/prometheus/api/v1/query?query=up",
                    fe_ports.http
                ))
                .header(LOWER_ORG_ID_HEADER_NAME, "tenant-a")
                .send()
                .await
                .unwrap();
            let tenant_code = resp.status().as_u16();
            let tenant_body = resp.text().await.unwrap();

            let (code_metrics, metrics) = get(&client, fe_ports.http, "/metrics").await;
            assert_eq!(code_metrics, 200);
            let names = metric_names(&metrics, &["cortex_query_frontend_"]);
            for expected in [
                "cortex_query_frontend_queries_in_progress",
                "cortex_query_frontend_connected_schedulers",
                "cortex_query_frontend_enqueue_requests_total",
            ] {
                assert!(
                    names.iter().any(|n| n == expected),
                    "{} missing metric {expected}",
                    which.name()
                );
            }

            // Live frontend<->scheduler wiring: the scheduler must observe the frontend
            // connection, and both gRPC services must be served by the scheduler.
            let sched_metrics = {
                let deadline = std::time::Instant::now() + Duration::from_secs(30);
                loop {
                    let (code, body) = get(&sched_client, sched_ports.http, "/metrics").await;
                    assert_eq!(code, 200);
                    let connected = body
                        .lines()
                        .find(|l| {
                            l.starts_with("cortex_query_scheduler_connected_frontend_clients ")
                        })
                        .and_then(|l| l.split_whitespace().nth(1))
                        .and_then(|v| v.parse::<f64>().ok())
                        .unwrap_or(0.0);
                    if connected >= 1.0 {
                        break body;
                    }
                    assert!(
                        std::time::Instant::now() < deadline,
                        "{} frontend never connected to scheduler:
{}",
                        which.name(),
                        proc.log()
                    );
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            };
            let sched_names = metric_names(&sched_metrics, &["cortex_query_scheduler_"]);
            assert!(sched_names
                .iter()
                .any(|n| n == "cortex_query_scheduler_connected_frontend_clients"));

            let ch = channel(sched_ports.grpc).await;
            let mut sched_frontend = SchedulerForFrontendClient::new(ch.clone());
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            tx.send(mimir_proto::schedulerpb::FrontendToScheduler {
                r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::INIT as i32,
                frontend_address: format!("127.0.0.1:{}", sched_ports.grpc),
                ..Default::default()
            })
            .await
            .unwrap();
            let mut stream = sched_frontend
                .frontend_loop(tokio_stream::wrappers::ReceiverStream::new(rx))
                .await
                .unwrap()
                .into_inner();
            let init = stream.message().await.unwrap().unwrap();
            let mut sched_querier = SchedulerForQuerierClient::new(ch);
            let shutdown = sched_querier
                .notify_querier_shutdown(NotifyQuerierShutdownRequest {
                    querier_id: "querier-1".to_string(),
                })
                .await;

            // QueryResult on the frontend's FrontendForQuerier is only registered when the
            // frontend is not using a scheduler.
            let fe_ch = channel(fe_ports.grpc).await;
            let mut fe_querier = FrontendForQuerierClient::new(fe_ch);
            let query_result = fe_querier
                .query_result(with_tenant(
                    "tenant-a",
                    QueryResultRequest {
                        query_id: 1,
                        http_response: None,
                        stats: None,
                    },
                ))
                .await
                .err()
                .map(|e| e.code());

            procs.push((
                proc,
                sched,
                ready,
                services,
                code,
                no_tenant,
                tenant_code,
                tenant_body,
                names,
                init.status,
                shutdown.is_ok(),
                query_result,
            ));
        }
        assert_eq!(procs[0].2, procs[1].2, "ready body differs");
        assert_eq!(procs[0].3, procs[1].3, "services differ");
        assert_eq!(procs[0].4, procs[1].4, "no-tenant status differs");
        assert_eq!(procs[0].5, procs[1].5, "no-tenant body differs");
        assert_eq!(procs[0].6, procs[1].6, "tenant query status differs");
        assert_eq!(procs[0].7, procs[1].7, "tenant query body differs");
        assert_eq!(procs[0].8, procs[1].8, "frontend metric names differ");
        assert_eq!(procs[0].9, procs[1].9, "scheduler INIT status differs");
        assert_eq!(procs[0].10, procs[1].10, "NotifyQuerierShutdown differs");
        assert_eq!(
            procs[0].11, procs[1].11,
            "FrontendForQuerier availability differs"
        );
        assert_eq!(procs[0].4, 401, "missing tenant should be 401");
        assert!(procs[0].5.contains("no org id"));
        assert_eq!(procs[0].9, 0, "scheduler INIT should be OK");
        assert!(procs[0].10);
        for (proc, sched, ..) in procs {
            stop(proc).await;
            stop(sched).await;
        }
    });
}

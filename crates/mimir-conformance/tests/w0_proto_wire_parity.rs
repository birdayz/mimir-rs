//! W0-T1 differential wire-parity tests for newly added proto packages.
//!
//! For every message: build a deterministic Rust value, ask the Go oracle to
//! marshal the equivalent generated Go message, and assert identical bytes.
//! Then feed the Rust bytes back to the oracle (raw mode) and assert the
//! Go-unmarshaled/re-marshaled bytes are identical too.

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::OnceLock;

use mimir_proto::alertmanagerpb;
use mimir_proto::alertspb;
use mimir_proto::blockbuilderschedulerpb;
use mimir_proto::compactorschedulerpb;
use mimir_proto::compat::{LabelAdapter, PromLabel};
use mimir_proto::cortexpb;
use mimir_proto::distributorpb;
use mimir_proto::frontendv2pb;
use mimir_proto::httpgrpcpb;
use mimir_proto::indexheaderpb;
use mimir_proto::querierpb;
use mimir_proto::queryrangepb;
use mimir_proto::rulerpb;
use mimir_proto::rulespb;
use mimir_proto::schedulerpb;
use mimir_proto::statspb;
use mimir_proto::storepb;
use mimir_proto::streamingpromqlpb;
use mimir_proto::usagetrackerpb;
use mimir_proto::well_known::{GoDuration, GoTimestamp};
use prost::Message;
use serde::Deserialize;

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn b64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64_ALPHABET[((n >> 18) & 63) as usize] as char);
        out.push(B64_ALPHABET[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            B64_ALPHABET[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            B64_ALPHABET[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn b64_decode(input: &str) -> Vec<u8> {
    let mut values = Vec::with_capacity(input.len());
    for byte in input.bytes() {
        if byte == b'=' {
            break;
        }
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => panic!("invalid base64 byte {byte}"),
        };
        values.push(value as u32);
    }
    let mut out = Vec::with_capacity(values.len() * 3 / 4);
    for chunk in values.chunks(4) {
        let n = (chunk[0] << 18)
            | (chunk.get(1).copied().unwrap_or(0) << 12)
            | (chunk.get(2).copied().unwrap_or(0) << 6)
            | chunk.get(3).copied().unwrap_or(0);
        out.push((n >> 16) as u8);
        if chunk.len() > 2 {
            out.push((n >> 8) as u8);
        }
        if chunk.len() > 3 {
            out.push(n as u8);
        }
    }
    out
}

fn oracle() -> PathBuf {
    static ORACLE: OnceLock<PathBuf> = OnceLock::new();
    ORACLE
        .get_or_init(|| {
            mimir_conformance::oracle::ensure_go_oracle_built().expect("build go-oracle")
        })
        .clone()
}

#[derive(Debug, Deserialize)]
struct OracleResponse {
    marshal_b64: String,
    unmarshal_b64: String,
    #[serde(default)]
    unmarshal_json: serde_json::Value,
}

fn invoke(payload: &serde_json::Value) -> OracleResponse {
    use std::io::Write as _;
    let mut child = Command::new(oracle())
        .arg("w0-proto")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn go-oracle");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(payload).unwrap())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "go-oracle w0-proto failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("decode oracle response")
}

fn check<M: prost::Message>(name: &str, msg: &M) {
    let rust = msg.encode_to_vec();
    let payload = serde_json::json!({"message": name, "bytes_b64": b64_encode(&rust)});
    let response = invoke(&payload);
    let go_bytes = b64_decode(&response.marshal_b64);
    let go_roundtrip = b64_decode(&response.unmarshal_b64);
    assert_eq!(
        go_bytes, rust,
        "{name}: Go unmarshal + marshal changed bytes"
    );
    assert_eq!(go_roundtrip, rust, "{name}: Go roundtrip bytes differ");
    assert!(
        !response.unmarshal_json.is_null(),
        "{name}: empty JSON view"
    );

    // Oracle build-mode parity: the Go-built message must equal the Rust value.
    let build_payload = build_payload(name);
    if let Some(payload) = build_payload {
        let response = invoke(&payload);
        let go_built = b64_decode(&response.marshal_b64);
        assert_eq!(go_built, rust, "{name}: Go-built bytes differ from Rust");
    }
}

/// Builds the JSON payload used by the Go oracle's deterministic builders.
/// Returns None for messages whose builders use values not mirrored here.
fn build_payload(name: &str) -> Option<serde_json::Value> {
    let value = match name {
        "alertspb.AlertConfigDesc" => serde_json::json!({
            "message": name,
            "fields": {
                "user": {"string": "user-1"},
                "raw_config": {"string": "route: {}"},
                "template_filename": {"string": "a.tmpl"},
                "template_body": {"string": "body-a"}
            },
            "nested": {"template": {"fields": {
                "filename": {"string": "b.tmpl"},
                "body": {"string": "body-b"}
            }}}
        }),
        "alertspb.FullStateDesc" => serde_json::json!({"message": name}),
        "alertmanagerpb.UpdateStateResponse" => serde_json::json!({
            "message": name,
            "fields": {"status": {"int": 2}, "error": {"string": "merge failed"}}
        }),
        "alertmanagerpb.ReadStateResponse" => serde_json::json!({
            "message": name,
            "fields": {"status": {"int": 1}, "error": {"string": ""}}
        }),
        "alertmanagerpb.clusterpb.FullState" => serde_json::json!({"message": name}),
        "alertmanagerpb.clusterpb.MemberlistMessage" => serde_json::json!({
            "message": name,
            "fields": {
                "version": {"string": "v1"},
                "kind": {"int": 1},
                "from_addr": {"string": "127.0.0.1:7946"}
            }
        }),
        "blockbuilderschedulerpb.JobSpec" => serde_json::json!({
            "message": name,
            "fields": {
                "topic": {"string": "ingest"},
                "partition": {"int": 2},
                "start_offset": {"int": 10},
                "end_offset": {"int": 20}
            }
        }),
        "blockbuilderschedulerpb.UpdateJobRequest" => serde_json::json!({
            "message": name,
            "fields": {"worker_id": {"string": "worker-1"}, "complete": {"bool": true}}
        }),
        "blockbuilderschedulerpb.AssignJobResponse" => serde_json::json!({"message": name}),
        "compactorschedulerpb.LeaseJobRequest" => serde_json::json!({
            "message": name,
            "fields": {"worker_id": {"string": "worker-2"}}
        }),
        "compactorschedulerpb.PlannedJobsRequest" => serde_json::json!({
            "message": name,
            "fields": {"tenant": {"string": "tenant-a"}}
        }),
        "compactorschedulerpb.StoredCompactionJob" => serde_json::json!({"message": name}),
        "distributorpb.ReplicaDesc" => serde_json::json!({
            "message": name,
            "fields": {
                "replica": {"string": "replica-a"},
                "received_at": {"int": 1},
                "deleted_at": {"int": 2},
                "elected_at": {"int": 3},
                "elected_changes": {"int": 4}
            }
        }),
        "frontendv2pb.QueryResultRequest" => serde_json::json!({
            "message": name,
            "fields": {"query_id": {"uint": 42}}
        }),
        "frontendv2pb.QueryResultMetadata" => serde_json::json!({
            "message": name,
            "fields": {"code": {"int": 200}}
        }),
        "frontendv2pb.QueryResultStreamRequest" => serde_json::json!({"message": name}),
        "indexheaderpb.Sparse" => serde_json::json!({"message": name}),
        "querierpb.Annotations" => serde_json::json!({
            "message": name,
            "strings": ["warn-1", "warn-2"],
            "fields": {"infos": {"string": "info-1"}}
        }),
        "querierpb.SeriesMetadata" => serde_json::json!({
            "message": name,
            "labels": [{"name": "__name__", "value": "up"}, {"name": "job", "value": "api"}],
            "fields": {"drop_name": {"bool": true}}
        }),
        "querierpb.EvaluateQueryRequest" => serde_json::json!({
            "message": name,
            "fields": {
                "batch_size": {"uint": 10},
                "series_metadata_batch_size": {"uint": 20},
                "enable_per_node_annotations": {"bool": true}
            }
        }),
        "querierpb.EvaluateQueryResponse" => serde_json::json!({"message": name}),
        "querierpb.EvaluateQueryResponseEvaluationCompleted" => {
            serde_json::json!({"message": name})
        }
        "querymiddleware.PrometheusResponse" => serde_json::json!({
            "message": name,
            "labels": [{"name": "__name__", "value": "up"}]
        }),
        "querymiddleware.CachedHTTPResponse" => serde_json::json!({
            "message": name,
            "fields": {
                "cache_key": {"string": "cache-key"},
                "status_code": {"int": 201}
            }
        }),
        "querymiddleware.Extent" => serde_json::json!({
            "message": name,
            "fields": {
                "start": {"int": 5},
                "end": {"int": 6},
                "trace_id": {"string": "trace"},
                "query_timestamp_ms": {"int": 7}
            }
        }),
        "querymiddleware.QueryStatistics" => serde_json::json!({
            "message": name,
            "fields": {
                "estimated_series_count": {"uint": 9},
                "user_id": {"string": "user-2"}
            }
        }),
        "rulerpb.RulesRequest" => serde_json::json!({
            "message": name,
            "strings": ["rule-a", "rule-b"],
            "fields": {
                "filter": {"int": 1},
                "rule_group": {"string": "group-a"},
                "exclude_alerts": {"bool": true},
                "max_groups": {"int": 3},
                "next_token": {"string": "next"}
            }
        }),
        "rulerpb.GroupStateDesc" => serde_json::json!({
            "message": name,
            "fields": {
                "evaluation_timestamp": {"int": 1_700_000_000_123_456_789i64},
                "evaluation_duration": {"int": 1_500_000}
            }
        }),
        "rulerpb.AlertStateDesc" => serde_json::json!({
            "message": name,
            "labels": [{"name": "severity", "value": "critical"}],
            "fields": {
                "value": {"int": 7},
                "active_at": {"int": 1_700_000_000_000_000_001i64},
                "fired_at": {"int": 1_700_000_000_000_000_002i64},
                "resolved_at": {"int": 1_700_000_000_000_000_003i64},
                "last_sent_at": {"int": 1_700_000_000_000_000_004i64},
                "valid_until": {"int": 1_700_000_000_000_000_005i64},
                "keep_firing_since": {"int": 1_700_000_000_000_000_006i64}
            }
        }),
        "rulespb.RuleGroupDesc" => serde_json::json!({
            "message": name,
            "strings": ["tenant-a", "tenant-b"],
            "labels": [{"name": "team", "value": "observability"}],
            "fields": {
                "name": {"string": "group"},
                "namespace": {"string": "namespace"},
                "interval": {"int": 60_000_000_000i64},
                "user": {"string": "user-1"},
                "evaluation_delay": {"int": 5_000_000_000i64},
                "query_offset": {"int": 2_000_000_000i64},
                "align": {"bool": true},
                "limit": {"int": 10}
            }
        }),
        "schedulerpb.SchedulerToQuerier" => serde_json::json!({
            "message": name,
            "fields": {
                "query_id": {"uint": 99},
                "frontend_address": {"string": "frontend:9095"},
                "user_id": {"string": "user-1"},
                "stats_enabled": {"bool": true},
                "queue_time_nanos": {"int": 12345},
                "root_query_id": {"string": "root"}
            }
        }),
        "schedulerpb.FrontendToScheduler" => serde_json::json!({
            "message": name,
            "strings": ["dim-a", "dim-b"],
            "fields": {
                "type": {"int": 3},
                "frontend_address": {"string": "frontend:9095"},
                "query_id": {"uint": 100},
                "user_id": {"string": "user-1"},
                "stats_enabled": {"bool": true},
                "root_query_id": {"string": "root"},
                "reservation_id": {"string": "reservation"},
                "slots": {"uint": 4}
            }
        }),
        "schedulerpb.SchedulerToFrontend" => serde_json::json!({
            "message": name,
            "fields": {
                "status": {"int": 2},
                "error": {"string": "boom"},
                "queue_reservation_supported": {"bool": true}
            }
        }),
        "statspb.Stats" => serde_json::json!({
            "message": name,
            "fields": {
                "wall_time": {"int": 1_000_000},
                "fetched_series_count": {"uint": 2},
                "fetched_chunk_bytes": {"uint": 3},
                "fetched_chunks_count": {"uint": 4},
                "sharded_queries": {"int": 5},
                "split_queries": {"int": 6},
                "fetched_index_bytes": {"uint": 7},
                "estimated_series_count": {"uint": 8},
                "queue_time": {"int": 9},
                "encode_time": {"int": 10},
                "samples_processed": {"uint": 11},
                "spun_off_subqueries": {"int": 12},
                "remote_execution_request_count": {"int": 13},
                "split_range_vectors": {"int": 14},
                "equivalent_samples_read": {"uint": 15},
                "physical_samples_read": {"uint": 16},
                "retries": {"int": 17}
            }
        }),
        "storepb.SeriesRequest" => serde_json::json!({
            "message": name,
            "fields": {
                "min_time": {"int": 1},
                "max_time": {"int": 2},
                "skip_chunks": {"bool": true},
                "limit": {"int": 5},
                "streaming_chunks_batch_size": {"uint": 6}
            }
        }),
        "storepb.SeriesResponse" => serde_json::json!({"message": name}),
        "storepb.LabelValuesResponse" => serde_json::json!({
            "message": name,
            "strings": ["a", "b"]
        }),
        "storepb.SearchLabelNamesRequest" => serde_json::json!({
            "message": name,
            "fields": {
                "start": {"int": 1},
                "end": {"int": 2},
                "limit": {"int": 50}
            }
        }),
        "storepb.SearchResultBatch" => serde_json::json!({"message": name}),
        "storepb.CachedSeries" => serde_json::json!({"message": name}),
        "streamingpromqlpb.planning.EncodedQueryPlan" => serde_json::json!({
            "message": name,
            "fields": {
                "root_node": {"int": 4},
                "original_expression": {"string": "sum(rate(up[1m]))"},
                "enable_delayed_name_removal": {"bool": true},
                "version": {"int": 1},
                "lookback_delta": {"int": 300_000_000_000i64},
                "cache_disabled": {"bool": true}
            }
        }),
        "streamingpromqlpb.core.FunctionCallDetails" => serde_json::json!({"message": name}),
        "streamingpromqlpb.types.EncodedQueryTimeRange" => serde_json::json!({
            "message": name,
            "fields": {
                "start_t": {"int": 1},
                "end_t": {"int": 2},
                "interval_ms": {"int": 3},
                "is_instant": {"bool": true}
            }
        }),
        "usagetrackerpb.TrackSeriesBatchRequest" => serde_json::json!({"message": name}),
        "usagetrackerpb.SeriesCreatedEvent" => serde_json::json!({
            "message": name,
            "uints": [1, 2, 3],
            "fields": {
                "user_id": {"string": "user-3"},
                "timestamp": {"int": 123}
            }
        }),
        "usagetrackerpb.GetUsersCloseToLimitResponse" => serde_json::json!({
            "message": name,
            "strings": ["a", "b"],
            "fields": {"partition": {"int": 2}}
        }),
        _ => return None,
    };
    Some(value)
}
fn labels() -> Vec<LabelAdapter> {
    vec![
        LabelAdapter::new("__name__", "up"),
        LabelAdapter::new("job", "api"),
    ]
}

fn sample_stats() -> statspb::Stats {
    statspb::Stats {
        wall_time: GoDuration(1_000_000),
        fetched_series_count: 2,
        fetched_chunk_bytes: 3,
        fetched_chunks_count: 4,
        sharded_queries: 5,
        split_queries: 6,
        fetched_index_bytes: 7,
        estimated_series_count: 8,
        queue_time: GoDuration(9),
        encode_time: GoDuration(10),
        samples_processed: 11,
        spun_off_subqueries: 12,
        remote_execution_request_count: 13,
        split_range_vectors: 14,
        equivalent_samples_read: 15,
        physical_samples_read: 16,
        retries: 17,
        seen_selector_cardinalities: vec![statspb::SelectorCardinality {
            matchers: vec![statspb::LabelMatcher {
                r#type: 0,
                name: "job".to_string(),
                value: "api".to_string(),
            }],
            min_t: 1,
            max_t: 2,
            series_count: 3,
        }],
        estimated_selector_cardinalities: vec![statspb::SelectorCardinality {
            matchers: vec![statspb::LabelMatcher {
                r#type: 1,
                name: "instance".to_string(),
                value: "i".to_string(),
            }],
            min_t: 4,
            max_t: 5,
            series_count: 6,
        }],
    }
}

#[test]
fn w0_alertspb_wire_parity() {
    check(
        "alertspb.AlertConfigDesc",
        &alertspb::AlertConfigDesc {
            user: "user-1".to_string(),
            raw_config: "route: {}".to_string(),
            templates: vec![
                alertspb::TemplateDesc {
                    filename: "a.tmpl".to_string(),
                    body: "body-a".to_string(),
                },
                alertspb::TemplateDesc {
                    filename: "b.tmpl".to_string(),
                    body: "body-b".to_string(),
                },
            ],
        },
    );
    check(
        "alertspb.FullStateDesc",
        &alertspb::FullStateDesc {
            state: Some(alertmanagerpb::clusterpb::FullState {
                parts: vec![alertmanagerpb::clusterpb::Part {
                    key: "k".to_string(),
                    data: b"v".to_vec(),
                }],
            }),
        },
    );
}

#[test]
fn w0_alertmanagerpb_wire_parity() {
    check(
        "alertmanagerpb.UpdateStateResponse",
        &alertmanagerpb::UpdateStateResponse {
            status: alertmanagerpb::UpdateStateStatus::MERGE_ERROR as i32,
            error: "merge failed".to_string(),
        },
    );
    check(
        "alertmanagerpb.ReadStateResponse",
        &alertmanagerpb::ReadStateResponse {
            status: alertmanagerpb::ReadStateStatus::READ_OK as i32,
            error: String::new(),
            state: Some(alertmanagerpb::clusterpb::FullState {
                parts: vec![alertmanagerpb::clusterpb::Part {
                    key: "k".to_string(),
                    data: b"v".to_vec(),
                }],
            }),
        },
    );
    check(
        "alertmanagerpb.clusterpb.FullState",
        &alertmanagerpb::clusterpb::FullState {
            parts: vec![
                alertmanagerpb::clusterpb::Part {
                    key: "k".to_string(),
                    data: b"v".to_vec(),
                },
                alertmanagerpb::clusterpb::Part {
                    key: "empty".to_string(),
                    data: Vec::new(),
                },
            ],
        },
    );
    check(
        "alertmanagerpb.clusterpb.MemberlistMessage",
        &alertmanagerpb::clusterpb::MemberlistMessage {
            version: "v1".to_string(),
            kind: alertmanagerpb::clusterpb::memberlist_message::Kind::PACKET as i32,
            from_addr: "127.0.0.1:7946".to_string(),
            msg: b"payload".to_vec(),
        },
    );
}

#[test]
fn w0_blockbuilderschedulerpb_wire_parity() {
    check(
        "blockbuilderschedulerpb.JobSpec",
        &blockbuilderschedulerpb::JobSpec {
            topic: "ingest".to_string(),
            partition: 2,
            start_offset: 10,
            end_offset: 20,
            offset_ranges: HashMap::from([(
                3,
                blockbuilderschedulerpb::OffsetRange {
                    start_offset: 500,
                    end_offset: 700,
                },
            )]),
        },
    );
    check(
        "blockbuilderschedulerpb.UpdateJobRequest",
        &blockbuilderschedulerpb::UpdateJobRequest {
            key: Some(blockbuilderschedulerpb::JobKey {
                id: "job/1".to_string(),
                epoch: 9,
            }),
            worker_id: "worker-1".to_string(),
            spec: Some(blockbuilderschedulerpb::JobSpec {
                topic: "topic".to_string(),
                partition: 2,
                start_offset: 10,
                end_offset: 20,
                offset_ranges: HashMap::new(),
            }),
            complete: true,
        },
    );
    check(
        "blockbuilderschedulerpb.AssignJobResponse",
        &blockbuilderschedulerpb::AssignJobResponse {
            key: Some(blockbuilderschedulerpb::JobKey {
                id: "job/2".to_string(),
                epoch: 10,
            }),
            spec: Some(blockbuilderschedulerpb::JobSpec {
                topic: "topic".to_string(),
                partition: 3,
                start_offset: 0,
                end_offset: 0,
                offset_ranges: HashMap::new(),
            }),
        },
    );
}

#[test]
fn w0_compactorschedulerpb_wire_parity() {
    check(
        "compactorschedulerpb.LeaseJobRequest",
        &compactorschedulerpb::LeaseJobRequest {
            worker_id: "worker-2".to_string(),
            lane_requests: vec![
                compactorschedulerpb::LaneRequest {
                    job_type: compactorschedulerpb::JobType::JOB_TYPE_COMPACTION as i32,
                },
                compactorschedulerpb::LaneRequest {
                    job_type: compactorschedulerpb::JobType::JOB_TYPE_PLANNING as i32,
                },
            ],
        },
    );
    check(
        "compactorschedulerpb.PlannedJobsRequest",
        &compactorschedulerpb::PlannedJobsRequest {
            key: Some(compactorschedulerpb::JobKey {
                id: "job/3".to_string(),
                epoch: 11,
            }),
            tenant: "tenant-a".to_string(),
            jobs: vec![compactorschedulerpb::PlannedCompactionJob {
                id: "b1".to_string(),
                job: Some(compactorschedulerpb::CompactionJob {
                    block_ids: vec![vec![0x01, 0x02], vec![0x03]],
                    split: true,
                    total_blocks_bytes: 1234,
                }),
            }],
        },
    );
    check(
        "compactorschedulerpb.StoredCompactionJob",
        &compactorschedulerpb::StoredCompactionJob {
            info: Some(compactorschedulerpb::StoredJobInfo {
                creation_time: 100,
                status: compactorschedulerpb::StoredJobStatus::STORED_JOB_STATUS_LEASED as i32,
                status_time: 200,
                num_leases: 3,
                epoch: 7,
            }),
            job: Some(compactorschedulerpb::CompactionJob {
                block_ids: vec![vec![0xaa]],
                split: false,
                total_blocks_bytes: 99,
            }),
            order: 5,
        },
    );
}

#[test]
fn w0_distributorpb_wire_parity() {
    check(
        "distributorpb.ReplicaDesc",
        &distributorpb::ReplicaDesc {
            replica: "replica-a".to_string(),
            received_at: 1,
            deleted_at: 2,
            elected_at: 3,
            elected_changes: 4,
        },
    );
}

#[test]
fn w0_frontendv2pb_wire_parity() {
    let stats = statspb::SafeStats::from(statspb::Stats {
        wall_time: GoDuration(5_000_000),
        fetched_series_count: 9,
        ..Default::default()
    });
    check(
        "frontendv2pb.QueryResultRequest",
        &frontendv2pb::QueryResultRequest {
            query_id: 42,
            http_response: Some(httpgrpcpb::HttpResponse {
                code: 200,
                headers: vec![httpgrpcpb::Header {
                    key: "X-Test".to_string(),
                    values: vec!["a".to_string(), "b".to_string()],
                }],
                body: bytes::Bytes::from_static(b"hello"),
            }),
            stats: Some(stats),
        },
    );
    check(
        "frontendv2pb.QueryResultMetadata",
        &frontendv2pb::QueryResultMetadata {
            code: 200,
            headers: vec![httpgrpcpb::Header {
                key: "X-Foo".to_string(),
                values: vec!["bar".to_string()],
            }],
            stats: Some(statspb::SafeStats::from(statspb::Stats {
                fetched_chunks_count: 4,
                ..Default::default()
            })),
        },
    );
    check(
        "frontendv2pb.QueryResultStreamRequest",
        &frontendv2pb::QueryResultStreamRequest {
            query_id: 42,
            data: Some(
                frontendv2pb::query_result_stream_request::Data::EvaluateQueryResponse(
                    querierpb::EvaluateQueryResponse {
                        message: Some(querierpb::evaluate_query_response::Message::StringValue(
                            querierpb::EvaluateQueryResponseStringValue {
                                node_index: 1,
                                value: "x".to_string(),
                            },
                        )),
                    },
                ),
            ),
        },
    );
}

#[test]
fn w0_indexheaderpb_wire_parity() {
    check(
        "indexheaderpb.Sparse",
        &indexheaderpb::Sparse {
            symbols: Some(indexheaderpb::Symbols {
                offsets: vec![1, -2, 300],
                symbols_count: 3,
            }),
            postings_offset_table: Some(indexheaderpb::PostingOffsetTable {
                postings: HashMap::from([(
                    "__name__".to_string(),
                    indexheaderpb::PostingValueOffsets {
                        offsets: vec![indexheaderpb::PostingOffset {
                            value: "up".to_string(),
                            table_off: 10,
                        }],
                        last_val_offset: 99,
                    },
                )]),
                posting_offset_in_memory_sampling: 32,
            }),
        },
    );
}

#[test]
fn w0_querierpb_wire_parity() {
    check(
        "querierpb.Annotations",
        &querierpb::Annotations {
            warnings: vec!["warn-1".to_string(), "warn-2".to_string()],
            infos: vec!["info-1".to_string()],
        },
    );
    check(
        "querierpb.SeriesMetadata",
        &querierpb::SeriesMetadata {
            labels: labels(),
            drop_name: true,
        },
    );
    check(
        "querierpb.EvaluateQueryRequest",
        &querierpb::EvaluateQueryRequest {
            plan: streamingpromqlpb::planning::EncodedQueryPlan {
                time_range: streamingpromqlpb::types::EncodedQueryTimeRange {
                    start_t: 1,
                    end_t: 2,
                    interval_milliseconds: 3,
                    is_instant: false,
                },
                nodes: Vec::new(),
                root_node: 4,
                original_expression: String::new(),
                enable_delayed_name_removal: false,
                version: 0,
                lookback_delta: GoDuration(0),
                cache_disabled: false,
                explain: Vec::new(),
            },
            nodes: vec![querierpb::EvaluationNode {
                node_index: 7,
                time_range: streamingpromqlpb::types::EncodedQueryTimeRange {
                    start_t: 10,
                    end_t: 20,
                    interval_milliseconds: 0,
                    is_instant: false,
                },
            }],
            batch_size: 10,
            series_metadata_batch_size: 20,
            enable_per_node_annotations: true,
        },
    );
    check(
        "querierpb.EvaluateQueryResponse",
        &querierpb::EvaluateQueryResponse {
            message: Some(
                querierpb::evaluate_query_response::Message::InstantVectorSeriesData(
                    querierpb::EvaluateQueryResponseInstantVectorSeriesData {
                        node_index: 1,
                        series: vec![querierpb::InstantVectorSeriesData {
                            floats: vec![cortexpb::FloatSample {
                                value: 1.25,
                                timestamp_ms: 5,
                            }],
                            histograms: Vec::new(),
                        }],
                    },
                ),
            ),
        },
    );
    check(
        "querierpb.EvaluateQueryResponseEvaluationCompleted",
        &querierpb::EvaluateQueryResponseEvaluationCompleted {
            annotations: querierpb::Annotations {
                warnings: vec!["w".to_string()],
                infos: Vec::new(),
            },
            stats: statspb::Stats {
                wall_time: GoDuration(1234),
                fetched_series_count: 2,
                seen_selector_cardinalities: vec![statspb::SelectorCardinality {
                    matchers: vec![statspb::LabelMatcher {
                        r#type: 0,
                        name: "job".to_string(),
                        value: "x".to_string(),
                    }],
                    min_t: 1,
                    max_t: 2,
                    series_count: 3,
                }],
                ..Default::default()
            },
            per_node_stats: HashMap::from([(
                1,
                streamingpromqlpb::types::EncodedOperatorEvaluationStats {
                    all_series: streamingpromqlpb::types::EncodedSubsetStats {
                        samples_processed_per_step: vec![1, 2],
                        samples_read_if_subsequent_step: Vec::new(),
                        samples_read_if_first_step: Vec::new(),
                        samples_per_node: Vec::new(),
                    },
                    subsets: Vec::new(),
                    time_range: streamingpromqlpb::types::EncodedQueryTimeRange {
                        start_t: 0,
                        end_t: 0,
                        interval_milliseconds: 0,
                        is_instant: false,
                    },
                },
            )]),
            per_node_annotations: HashMap::from([(
                1,
                querierpb::Annotations {
                    warnings: Vec::new(),
                    infos: vec!["i".to_string()],
                },
            )]),
        },
    );
}

#[test]
fn w0_querymiddleware_wire_parity() {
    check(
        "querymiddleware.PrometheusResponse",
        &queryrangepb::PrometheusResponse {
            status: "success".to_string(),
            data: Some(queryrangepb::PrometheusData {
                result_type: "matrix".to_string(),
                result: vec![queryrangepb::SampleStream {
                    labels: vec![LabelAdapter::new("__name__", "up")],
                    samples: vec![cortexpb::FloatSample {
                        value: 2.0,
                        timestamp_ms: 1,
                    }],
                    histograms: Vec::new(),
                }],
            }),
            error_type: String::new(),
            error: String::new(),
            headers: Vec::new(),
            warnings: vec!["w".to_string()],
            infos: vec!["i".to_string()],
            node_cost: vec![queryrangepb::NodeQueryCost {
                node_id: 1,
                samples_read: 2,
            }],
        },
    );
    check(
        "querymiddleware.CachedHTTPResponse",
        &queryrangepb::CachedHTTPResponse {
            cache_key: "cache-key".to_string(),
            status_code: 201,
            headers: vec![
                queryrangepb::CachedHTTPHeader {
                    name: "a".to_string(),
                    value: "1".to_string(),
                },
                queryrangepb::CachedHTTPHeader {
                    name: "a".to_string(),
                    value: "2".to_string(),
                },
            ],
            body: b"body".to_vec(),
        },
    );
    check(
        "querymiddleware.Extent",
        &queryrangepb::Extent {
            start: 5,
            end: 6,
            trace_id: "trace".to_string(),
            response: None,
            query_timestamp_ms: 7,
        },
    );
    check(
        "querymiddleware.QueryStatistics",
        &queryrangepb::QueryStatistics {
            estimated_series_count: 9,
            user_id: "user-2".to_string(),
        },
    );
}
#[test]
fn w0_rulerpb_wire_parity() {
    check(
        "rulerpb.RulesRequest",
        &rulerpb::RulesRequest {
            filter: rulerpb::rules_request::RuleType::AlertingRule as i32,
            rule_name: vec!["rule-a".to_string(), "rule-b".to_string()],
            rule_group: vec!["group-a".to_string()],
            file: vec!["f".to_string()],
            exclude_alerts: true,
            max_groups: 3,
            next_token: "next".to_string(),
        },
    );
    check(
        "rulerpb.GroupStateDesc",
        &rulerpb::GroupStateDesc {
            group: Some(rulespb::RuleGroupDesc {
                name: "g".to_string(),
                namespace: "ns".to_string(),
                ..Default::default()
            }),
            active_rules: vec![rulerpb::RuleStateDesc {
                rule: Some(rulespb::RuleDesc {
                    record: "r".to_string(),
                    expr: "up".to_string(),
                    ..Default::default()
                }),
                state: "inactive".to_string(),
                evaluation_timestamp: GoTimestamp::UNIX_EPOCH,
                ..Default::default()
            }],
            evaluation_timestamp: GoTimestamp::from_unix_seconds(1_700_000_000, 123_456_789),
            evaluation_duration: GoDuration(1_500_000),
        },
    );
    check(
        "rulerpb.AlertStateDesc",
        &rulerpb::AlertStateDesc {
            state: "firing".to_string(),
            labels: vec![LabelAdapter::new("severity", "critical")],
            annotations: vec![LabelAdapter::new("a", "b")],
            value: 7.0,
            active_at: GoTimestamp::from_unix_seconds(1_700_000_000, 1),
            fired_at: GoTimestamp::from_unix_seconds(1_700_000_000, 2),
            resolved_at: GoTimestamp::from_unix_seconds(1_700_000_000, 3),
            last_sent_at: GoTimestamp::from_unix_seconds(1_700_000_000, 4),
            valid_until: GoTimestamp::from_unix_seconds(1_700_000_000, 5),
            keep_firing_since: GoTimestamp::from_unix_seconds(1_700_000_000, 6),
        },
    );
}

#[test]
fn w0_go_timestamp_zero_value_wire_parity() {
    fn alert(resolved_at: GoTimestamp) -> rulerpb::AlertStateDesc {
        rulerpb::AlertStateDesc {
            state: "firing".into(),
            labels: vec![LabelAdapter::new("severity", "critical")],
            annotations: vec![LabelAdapter::new("a", "b")],
            value: 7.0,
            resolved_at,
            ..Default::default()
        }
    }

    let empty = GoTimestamp::default();
    assert_eq!(empty, GoTimestamp::UNIX_EPOCH);
    assert_eq!(empty.encode_to_vec(), Vec::<u8>::new());

    let nanos_only = alert(GoTimestamp::from_unix_seconds(0, 1));
    let response = invoke(&serde_json::json!({
        "message": "rulerpb.AlertStateDesc",
        "fields": {
            "value": {"int": 7},
            "resolved_at": {"int": 1},
        },
        "labels": [{"name": "severity", "value": "critical"}],
    }));
    let go_built = b64_decode(&response.marshal_b64);
    assert_eq!(go_built, nanos_only.encode_to_vec());
    let response = invoke(&serde_json::json!({
        "message": "rulerpb.AlertStateDesc",
        "bytes_b64": b64_encode(&nanos_only.encode_to_vec()),
    }));
    assert_eq!(b64_decode(&response.unmarshal_b64), nanos_only.encode_to_vec());

    let go_zero = alert(GoTimestamp::GO_ZERO);
    // The oracle builds an actual zero Go time.Time for the missing field.
    let response = invoke(&serde_json::json!({
        "message": "rulerpb.AlertStateDesc",
        "fields": {
            "value": {"int": 7},
        },
        "labels": [{"name": "severity", "value": "critical"}],
    }));
    let go_built = b64_decode(&response.marshal_b64);
    assert_eq!(go_built, go_zero.encode_to_vec());
    let response = invoke(&serde_json::json!({
        "message": "rulerpb.AlertStateDesc",
        "bytes_b64": b64_encode(&go_zero.encode_to_vec()),
    }));
    let go_roundtrip = b64_decode(&response.unmarshal_b64);
    assert_eq!(go_roundtrip, go_zero.encode_to_vec());
}

#[test]
fn w0_rulespb_wire_parity() {
    check(
        "rulespb.RuleGroupDesc",
        &rulespb::RuleGroupDesc {
            name: "group".to_string(),
            namespace: "namespace".to_string(),
            interval: GoDuration(60_000_000_000),
            rules: vec![rulespb::RuleDesc {
                expr: "up".to_string(),
                record: "job:up:sum".to_string(),
                alert: String::new(),
                r#for: GoDuration(300_000_000_000),
                keep_firing_for: GoDuration(120_000_000_000),
                labels: vec![LabelAdapter::new("l", "v")],
                annotations: vec![LabelAdapter::new("a", "b")],
            }],
            user: "user-1".to_string(),
            options: Vec::new(),
            source_tenants: vec!["tenant-a".to_string(), "tenant-b".to_string()],
            evaluation_delay: GoDuration(5_000_000_000),
            query_offset: GoDuration(2_000_000_000),
            align_evaluation_time_on_interval: true,
            labels: vec![LabelAdapter::new("team", "observability")],
            limit: 10,
        },
    );
}

#[test]
fn w0_schedulerpb_wire_parity() {
    check(
        "schedulerpb.SchedulerToQuerier",
        &schedulerpb::SchedulerToQuerier {
            query_id: 99,
            frontend_address: "frontend:9095".to_string(),
            user_id: "user-1".to_string(),
            stats_enabled: true,
            queue_time_nanos: 12_345,
            root_query_id: "root".to_string(),
            payload: Some(schedulerpb::scheduler_to_querier::Payload::ProtobufRequest(
                schedulerpb::ProtobufRequest {
                    payload: None,
                    metadata: vec![schedulerpb::MetadataItem {
                        key: "k".to_string(),
                        value: vec!["v".to_string()],
                    }],
                },
            )),
        },
    );
    check(
        "schedulerpb.FrontendToScheduler",
        &schedulerpb::FrontendToScheduler {
            r#type: schedulerpb::FrontendToSchedulerType::RESERVE as i32,
            frontend_address: "frontend:9095".to_string(),
            query_id: 100,
            user_id: "user-1".to_string(),
            stats_enabled: true,
            additional_queue_dimensions: vec!["dim-a".to_string(), "dim-b".to_string()],
            root_query_id: "root".to_string(),
            reservation_id: "reservation".to_string(),
            slots: 4,
            payload: Some(schedulerpb::frontend_to_scheduler::Payload::HttpRequest(
                httpgrpcpb::HttpRequest {
                    method: "GET".to_string(),
                    url: "/x".to_string(),
                    headers: Vec::new(),
                    body: bytes::Bytes::new(),
                },
            )),
        },
    );
    check(
        "schedulerpb.SchedulerToFrontend",
        &schedulerpb::SchedulerToFrontend {
            status: schedulerpb::SchedulerToFrontendStatus::ERROR as i32,
            error: "boom".to_string(),
            queue_reservation_supported: true,
        },
    );
}

#[test]
fn w0_statspb_wire_parity() {
    check("statspb.Stats", &sample_stats());
}

#[test]
fn w0_storepb_wire_parity() {
    check(
        "storepb.SeriesRequest",
        &storepb::SeriesRequest {
            min_time: 1,
            max_time: 2,
            matchers: vec![
                storepb::LabelMatcher {
                    r#type: storepb::label_matcher::Type::LabelMatcher_EQ as i32,
                    name: "__name__".to_string(),
                    value: "up".to_string(),
                },
                storepb::LabelMatcher {
                    r#type: storepb::label_matcher::Type::LabelMatcher_RE as i32,
                    name: "job".to_string(),
                    value: "api.*".to_string(),
                },
            ],
            skip_chunks: true,
            request_hints: Some(storepb::SeriesRequestHints {
                block_matchers: vec![storepb::LabelMatcher {
                    r#type: storepb::label_matcher::Type::LabelMatcher_NEQ as i32,
                    name: "x".to_string(),
                    value: "y".to_string(),
                }],
            }),
            limit: 5,
            streaming_chunks_batch_size: 6,
        },
    );
    check(
        "storepb.SeriesResponse",
        &storepb::SeriesResponse {
            result: Some(storepb::series_response::Result::StreamingChunks(
                storepb::StreamingChunksBatch {
                    series: vec![storepb::StreamingChunks {
                        series_index: 1,
                        chunks: vec![storepb::AggrChunk {
                            min_time: 1,
                            max_time: 2,
                            raw: storepb::Chunk {
                                r#type: storepb::chunk::Encoding::Chunk_XOR as i32,
                                data: bytes::Bytes::from_static(b"raw"),
                            },
                        }],
                    }],
                },
            )),
        },
    );
    check(
        "storepb.LabelValuesResponse",
        &storepb::LabelValuesResponse {
            values: vec!["a".to_string(), "b".to_string()],
            warnings: vec!["w".to_string()],
            response_hints: Some(storepb::LabelValuesResponseHints {
                queried_blocks: vec![storepb::Block {
                    id: "block-1".to_string(),
                }],
            }),
        },
    );
    check(
        "storepb.SearchLabelNamesRequest",
        &storepb::SearchLabelNamesRequest {
            start: 1,
            end: 2,
            matchers: vec![storepb::LabelMatcher {
                r#type: storepb::label_matcher::Type::LabelMatcher_EQ as i32,
                name: "a".to_string(),
                value: "b".to_string(),
            }],
            filter: Some(storepb::SearchFilter {
                terms: vec!["foo".to_string(), "bar".to_string()],
                case_insensitive: true,
                fuzz_alg: storepb::search_filter::FuzzAlg::FUZZ_ALG_JARO_WINKLER as i32,
                fuzz_threshold: 3,
            }),
            ordering: storepb::SearchOrdering::ORDER_BY_SCORE_DESC as i32,
            limit: 50,
            request_hints: None,
        },
    );
    check(
        "storepb.SearchResultBatch",
        &storepb::SearchResultBatch {
            results: vec![
                storepb::search_result_batch::Result {
                    value: "a".to_string(),
                    score: 0.5,
                },
                storepb::search_result_batch::Result {
                    value: "b".to_string(),
                    score: 1.25,
                },
            ],
            warnings: vec!["w".to_string()],
            response_hints: Some(storepb::SearchResponseHints {
                queried_blocks: vec![
                    storepb::Block {
                        id: "b1".to_string(),
                    },
                    storepb::Block {
                        id: "b2".to_string(),
                    },
                ],
            }),
        },
    );
    check(
        "storepb.CachedSeries",
        &storepb::CachedSeries {
            series: vec![cortexpb::Metric {
                labels: vec![cortexpb::LabelPair {
                    name: bytes::Bytes::from_static(b"__name__"),
                    value: bytes::Bytes::from_static(b"up"),
                }],
            }],
            diff_encoded_postings: vec![0x01, 0x02],
        },
    );
}

#[test]
fn w0_streamingpromqlpb_wire_parity() {
    check(
        "streamingpromqlpb.planning.EncodedQueryPlan",
        &streamingpromqlpb::planning::EncodedQueryPlan {
            time_range: streamingpromqlpb::types::EncodedQueryTimeRange {
                start_t: 1,
                end_t: 2,
                interval_milliseconds: 3,
                is_instant: true,
            },
            nodes: vec![streamingpromqlpb::planning::EncodedNode {
                node_type: streamingpromqlpb::planning::NodeType::NODE_TYPE_VECTOR_SELECTOR as i32,
                details: vec![0x01, 0x02],
                children: vec![1, 2],
                r#type: "VectorSelector".to_string(),
                description: "up".to_string(),
                children_labels: vec!["child".to_string()],
                node_id: 9,
            }],
            root_node: 4,
            original_expression: "sum(rate(up[1m]))".to_string(),
            enable_delayed_name_removal: true,
            version: 1,
            lookback_delta: GoDuration(300_000_000_000),
            cache_disabled: true,
            explain: vec![streamingpromqlpb::types::ExplainValue::EXPLAIN_VALUE_COST as i32],
        },
    );
    check(
        "streamingpromqlpb.core.FunctionCallDetails",
        &streamingpromqlpb::core::FunctionCallDetails {
            function: streamingpromqlpb::functions::Function::FUNCTION_RATE as i32,
            absent_labels: vec![LabelAdapter::new("__name__", "up")],
            expression_position: streamingpromqlpb::core::PositionRange { start: 1, end: 2 },
        },
    );
    check(
        "streamingpromqlpb.types.EncodedQueryTimeRange",
        &streamingpromqlpb::types::EncodedQueryTimeRange {
            start_t: 1,
            end_t: 2,
            interval_milliseconds: 3,
            is_instant: true,
        },
    );
}

#[test]
fn w0_streamingpromqlpb_selector_timestamp_presence_parity() {
    use streamingpromqlpb::core::{
        LabelMatcher, MatrixSelectorDetails, PositionRange, VectorSelectorDetails,
    };
    let matchers = vec![LabelMatcher {
        r#type: 0,
        name: "__name__".into(),
        value: "up".into(),
    }];
    let cases = [
        (None, None),
        (Some(0i64), Some(GoTimestamp::UNIX_EPOCH)),
        (
            Some(1_234_000_000i64),
            Some(GoTimestamp::from_unix_seconds(1, 234_000_000)),
        ),
    ];
    for (nanos, timestamp) in cases {
        let with_timestamp = |mut fields: serde_json::Value| {
            if let Some(nanos) = nanos {
                fields["timestamp"] = serde_json::json!({"int": nanos});
            }
            fields
        };

        let vector = VectorSelectorDetails {
            matchers: matchers.clone(),
            timestamp,
            offset: GoDuration(5_000_000_000),
            expression_position: PositionRange { start: 1, end: 2 },
            return_sample_timestamps: true,
            ..Default::default()
        };
        let response = invoke(&serde_json::json!({
            "message": "streamingpromqlpb.core.VectorSelectorDetails",
            "fields": with_timestamp(serde_json::json!({
                "offset": {"int": 5_000_000_000i64},
                "return_sample_timestamps": {"bool": true}
            })),
        }));
        let go_built = b64_decode(&response.marshal_b64);
        assert_eq!(go_built, vector.encode_to_vec(), "vector selector {nanos:?}");
        let decoded = VectorSelectorDetails::decode(go_built.as_slice()).unwrap();
        assert_eq!(decoded.timestamp, timestamp, "vector selector {nanos:?}");
        check("streamingpromqlpb.core.VectorSelectorDetails", &vector);

        let matrix = MatrixSelectorDetails {
            matchers: matchers.clone(),
            timestamp,
            offset: GoDuration(5_000_000_000),
            range: GoDuration(60_000_000_000),
            expression_position: PositionRange { start: 3, end: 9 },
            anchored: true,
            ..Default::default()
        };
        let response = invoke(&serde_json::json!({
            "message": "streamingpromqlpb.core.MatrixSelectorDetails",
            "fields": with_timestamp(serde_json::json!({
                "offset": {"int": 5_000_000_000i64},
                "range": {"int": 60_000_000_000i64},
                "anchored": {"bool": true}
            })),
        }));
        let go_built = b64_decode(&response.marshal_b64);
        assert_eq!(go_built, matrix.encode_to_vec(), "matrix selector {nanos:?}");
        let decoded = MatrixSelectorDetails::decode(go_built.as_slice()).unwrap();
        assert_eq!(decoded.timestamp, timestamp, "matrix selector {nanos:?}");
        check("streamingpromqlpb.core.MatrixSelectorDetails", &matrix);
    }
    let omitted = VectorSelectorDetails::default();
    assert_eq!(omitted.timestamp, None);
    assert!(!omitted.encode_to_vec().starts_with(&[0x12]));
}

#[test]
fn w0_usagetrackerpb_wire_parity() {
    check(
        "usagetrackerpb.TrackSeriesBatchRequest",
        &usagetrackerpb::TrackSeriesBatchRequest {
            partitions: vec![usagetrackerpb::TrackSeriesBatchPartition {
                partition: 1,
                users: vec![usagetrackerpb::TrackSeriesBatchUser {
                    user_id: "u".to_string(),
                    series_hashes: vec![1, 2, 3],
                }],
            }],
        },
    );
    check(
        "usagetrackerpb.SeriesCreatedEvent",
        &usagetrackerpb::SeriesCreatedEvent {
            user_id: "user-3".to_string(),
            timestamp: 123,
            series_hashes: vec![1, 2, 3],
        },
    );
    check(
        "usagetrackerpb.GetUsersCloseToLimitResponse",
        &usagetrackerpb::GetUsersCloseToLimitResponse {
            sorted_user_ids: vec!["a".to_string(), "b".to_string()],
            partition: 2,
        },
    );
}

#[test]
fn w0_label_adapter_is_used() {
    let label = PromLabel {
        name: "a".to_string(),
        value: "b".to_string(),
    };
    let adapter = LabelAdapter::new(label.name.clone(), label.value.clone());
    assert_eq!(adapter.name, label.name);
    assert_eq!(adapter.value, label.value);
}

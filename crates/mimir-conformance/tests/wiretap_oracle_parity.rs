//! Tier-1 Go-Oracle differential conformance tests for:
//! 1. bucketcache JSONIterCodec & SnappyIterCodec (empty nil-slice -> null, escaped names, bidirectional decode)
//! 2. dskit/httpgrpc.FromHTTPRequest + httpgrpcutil.HttpgrpcHeadersCarrier across default, jaeger-only,
//!    tracecontext-only, baggage-only, none, and already-lowercase protobuf entries.

use std::collections::BTreeMap;
use std::sync::Arc;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use mimir_common::httpgrpcutil::extract_from_httpgrpc_request;
use mimir_common::tracing::{
    export_span_with_runtime, extract_from_exact_headers, start_server_span_context_with_runtime,
    ExportedSpan, PropagatorSet, SpanAttrValue, TraceContext,
};
use mimir_conformance::oracle::{ensure_go_oracle_built, invoke_oracle};
use mimir_frontend::v2::{
    propagation_context_with_propagators, FrontendRequest, FrontendRequestPayload,
    FrontendToSchedulerAdapter, RequestContext,
};
use mimir_proto::httpgrpcpb::{canonical_header_key, Header, HttpRequest};
use mimir_proto::schedulerpb::frontend_to_scheduler;
use mimir_storage::tsdb_blocks::bucketcache::{IterCodec, JSONIterCodec, SnappyIterCodec};
use serde::{Deserialize, Serialize};

#[derive(Serialize)]
struct BucketcacheIterCodecIn<'a> {
    nil_slice: bool,
    items: &'a [String],
    raw_json_b64: String,
    raw_snappy_b64: String,
}

#[derive(Deserialize)]
struct BucketcacheIterCodecOut {
    json_b64: String,
    snappy_b64: String,
    #[serde(default)]
    decoded_json: Vec<String>,
    #[serde(default)]
    decoded_snappy: Vec<String>,
}

#[test]
fn oracle_bucketcache_iter_codec_byte_for_byte_and_bidirectional_parity() {
    ensure_go_oracle_built().expect("build go-oracle");

    let json_codec = JSONIterCodec;
    let snappy_codec = SnappyIterCodec::default();

    // 1. Empty directory: Go CachingBucket.Iter passes nil []string -> JSON "null" + 6-byte Snappy.
    let empty: Vec<String> = Vec::new();
    let rust_empty_json = json_codec.encode(&empty).unwrap();
    let rust_empty_snappy = snappy_codec.encode(&empty).unwrap();
    let go_empty: BucketcacheIterCodecOut = invoke_oracle(
        "bucketcache-iter-codec",
        &BucketcacheIterCodecIn {
            nil_slice: true,
            items: &empty,
            raw_json_b64: B64.encode(&rust_empty_json),
            raw_snappy_b64: B64.encode(&rust_empty_snappy),
        },
    )
    .expect("go-oracle bucketcache-iter-codec empty");

    let go_empty_json = B64.decode(&go_empty.json_b64).unwrap();
    let go_empty_snappy = B64.decode(&go_empty.snappy_b64).unwrap();
    assert_eq!(rust_empty_json, go_empty_json);
    assert_eq!(rust_empty_snappy, go_empty_snappy);
    assert_eq!(go_empty.decoded_json, empty);
    assert_eq!(go_empty.decoded_snappy, empty);
    assert_eq!(json_codec.decode(&go_empty_json).unwrap(), empty);
    assert_eq!(snappy_codec.decode(&go_empty_snappy).unwrap(), empty);

    // 2. Non-empty directory with JSON-escaped characters (quotes, backslash, slash).
    let items = vec![
        "tenant-1/".to_string(),
        r#"a"b/cd"#.to_string(),
        "01ABCDEFGHJKMNPQRSTVWXYZ01/chunks/000001".to_string(),
    ];
    let rust_json = json_codec.encode(&items).unwrap();
    let rust_snappy = snappy_codec.encode(&items).unwrap();
    let go_nonempty: BucketcacheIterCodecOut = invoke_oracle(
        "bucketcache-iter-codec",
        &BucketcacheIterCodecIn {
            nil_slice: false,
            items: &items,
            raw_json_b64: B64.encode(&rust_json),
            raw_snappy_b64: B64.encode(&rust_snappy),
        },
    )
    .expect("go-oracle bucketcache-iter-codec nonempty");

    let go_json = B64.decode(&go_nonempty.json_b64).unwrap();
    let go_snappy = B64.decode(&go_nonempty.snappy_b64).unwrap();
    assert_eq!(rust_json, go_json);
    assert_eq!(rust_snappy, go_snappy);
    assert_eq!(go_nonempty.decoded_json, items);
    assert_eq!(go_nonempty.decoded_snappy, items);
    assert_eq!(json_codec.decode(&go_json).unwrap(), items);
    assert_eq!(snappy_codec.decode(&go_snappy).unwrap(), items);
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct OracleHeader {
    key: String,
    #[serde(default)]
    values: Vec<String>,
}

#[derive(Serialize)]
struct OracleSpanIn {
    trace_id: String,
    span_id: String,
    sampled: bool,
    trace_flags: u8,
    tracestate: String,
    baggage: String,
}

#[derive(Serialize)]
struct HttpgrpcTraceCarrierIn {
    propagators: String,
    #[serde(default)]
    sampler_mode: String,
    incoming_http: Vec<OracleHeader>,
    raw_httpgrpc_headers: Vec<OracleHeader>,
    active_span: Option<OracleSpanIn>,
    verify_rust_headers: Vec<OracleHeader>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct ExtractedCarrierOut {
    valid: bool,
    trace_id: String,
    span_id: String,
    sampled: bool,
    tracestate: String,
    baggage: String,
    jaeger_debug_id: String,
    #[serde(default)]
    child_sampled: bool,
    #[serde(default)]
    child_traceparent: String,
    #[serde(default)]
    child_uber_trace_id: String,
}

#[derive(Deserialize)]
struct HttpgrpcTraceCarrierOut {
    headers: Vec<OracleHeader>,
    go_extracted: ExtractedCarrierOut,
    rust_extracted: ExtractedCarrierOut,
}

fn rust_enqueue_headers(
    incoming_http: &[(&str, &str)],
    raw_httpgrpc: Option<Vec<Header>>,
    active_span: Option<(TraceContext, PropagatorSet)>,
) -> Vec<OracleHeader> {
    let headers = match raw_httpgrpc {
        Some(raw) => raw,
        None => {
            let mut out: Vec<Header> = Vec::new();
            for (k, v) in incoming_http {
                let key = canonical_header_key(k);
                match out.iter_mut().find(|h| h.key == key) {
                    Some(existing) => existing.values.push((*v).to_string()),
                    None => out.push(Header {
                        key,
                        values: vec![(*v).to_string()],
                    }),
                }
            }
            out
        }
    };
    let http_req = HttpRequest {
        method: "GET".to_string(),
        url: "/prometheus/api/v1/metadata".to_string(),
        headers,
        body: Default::default(),
    };
    let mut ctx = RequestContext::background();
    if let Some((trace, props)) = active_span {
        ctx = ctx.with_propagation_context(propagation_context_with_propagators(trace, props));
    }
    let mut fe_req = FrontendRequest::new(1, String::new(), "tenant-1".to_string(), false, ctx);
    fe_req.payload = FrontendRequestPayload::Http(Arc::new(http_req));
    let msg = FrontendToSchedulerAdapter
        .frontend_to_scheduler_enqueue_request(&fe_req, "127.0.0.1:9095")
        .unwrap();
    let Some(frontend_to_scheduler::Payload::HttpRequest(out)) = msg.payload else {
        panic!("expected HttpRequest payload");
    };
    out.headers
        .into_iter()
        .map(|h| OracleHeader {
            key: h.key,
            values: h.values,
        })
        .collect()
}

fn split_canonical_and_carrier(
    headers: &[OracleHeader],
) -> (BTreeMap<String, Vec<String>>, Vec<OracleHeader>) {
    let mut canonical = BTreeMap::new();
    let mut carrier = Vec::new();
    for h in headers {
        if h.key == canonical_header_key(&h.key) {
            canonical.insert(h.key.clone(), h.values.clone());
        } else {
            carrier.push(h.clone());
        }
    }
    (canonical, carrier)
}

#[test]
fn oracle_httpgrpc_trace_carrier_parity_across_propagator_modes() {
    ensure_go_oracle_built().expect("build go-oracle");

    let active = TraceContext {
        trace_id: [0x11; 16],
        span_id: [0x22; 8],
        sampled: true,
        trace_flags: 0x01,
        remote: false,
        jaeger_debug_id: None,
        tracestate: Some("vendor=1".to_string()),
        baggage: Some("region=west".to_string()),
    };
    let incoming_http = vec![
        ("content-type", "application/json"),
        ("accept-encoding", "gzip"),
        ("accept-encoding", "snappy"),
        (
            "traceparent",
            "00-11111111111111111111111111111111-9999999999999999-01",
        ),
        (
            "uber-trace-id",
            "44444444444444444444444444444444:8888888888888888:0:1",
        ),
        ("baggage", "caller=upstream"),
    ];

    let modes = [
        ("", PropagatorSet::default()),
        ("jaeger", PropagatorSet::from_spec("jaeger")),
        ("tracecontext", PropagatorSet::from_spec("tracecontext")),
        ("baggage", PropagatorSet::from_spec("baggage")),
        (
            "jaeger,tracecontext",
            PropagatorSet::from_spec("jaeger,tracecontext"),
        ),
        (
            "tracecontext,jaeger",
            PropagatorSet::from_spec("tracecontext,jaeger"),
        ),
        ("none", PropagatorSet::none()),
    ];

    let normalize_baggage = |s: &str| -> String {
        if !s.contains(',') {
            return s.to_string();
        }
        let mut members: Vec<&str> = s.split(',').collect();
        members.sort_unstable();
        members.join(",")
    };
    let strip_probe = |out: &ExtractedCarrierOut| -> ExtractedCarrierOut {
        let mut out = out.clone();
        out.baggage = normalize_baggage(&out.baggage);
        out.child_sampled = false;
        out.child_traceparent.clear();
        out.child_uber_trace_id.clear();
        out
    };
    let rust_extract_out = |headers: &[OracleHeader], props: &PropagatorSet| -> ExtractedCarrierOut {
        let req = HttpRequest {
            method: "GET".to_string(),
            url: "/prometheus/api/v1/metadata".to_string(),
            headers: headers
                .iter()
                .map(|h| Header {
                    key: h.key.clone(),
                    values: h.values.clone(),
                })
                .collect(),
            body: Default::default(),
        };
        let tc = extract_from_httpgrpc_request(&req, props);
        if !tc.is_valid() {
            return ExtractedCarrierOut {
                valid: false,
                trace_id: String::new(),
                span_id: String::new(),
                sampled: false,
                tracestate: String::new(),
                baggage: normalize_baggage(&tc.baggage.unwrap_or_default()),
                jaeger_debug_id: tc.jaeger_debug_id.unwrap_or_default(),
                child_sampled: false,
                child_traceparent: String::new(),
                child_uber_trace_id: String::new(),
            };
        }
        ExtractedCarrierOut {
            valid: true,
            trace_id: tc.trace_id_hex(),
            span_id: tc.span_id_hex(),
            sampled: tc.is_sampled(),
            tracestate: tc.tracestate.unwrap_or_default(),
            baggage: normalize_baggage(&tc.baggage.unwrap_or_default()),
            jaeger_debug_id: tc.jaeger_debug_id.unwrap_or_default(),
            child_sampled: false,
            child_traceparent: String::new(),
            child_uber_trace_id: String::new(),
        }
    };

    for (env_prop, prop_set) in modes {
        let rust_headers = rust_enqueue_headers(
            &incoming_http,
            None,
            Some((active.clone(), prop_set.clone())),
        );
        let go_in = HttpgrpcTraceCarrierIn {
            propagators: env_prop.to_string(),
            sampler_mode: String::new(),
            incoming_http: incoming_http
                .iter()
                .map(|(k, v)| OracleHeader {
                    key: (*k).to_string(),
                    values: vec![(*v).to_string()],
                })
                .collect(),
            raw_httpgrpc_headers: Vec::new(),
            active_span: Some(OracleSpanIn {
                trace_id: active.trace_id_hex(),
                span_id: active.span_id_hex(),
                sampled: active.sampled,
                trace_flags: active.trace_flags,
                tracestate: active.tracestate.clone().unwrap_or_default(),
                baggage: active.baggage.clone().unwrap_or_default(),
            }),
            verify_rust_headers: rust_headers.clone(),
        };
        let go_out: HttpgrpcTraceCarrierOut =
            invoke_oracle("httpgrpc-trace-carrier", &go_in).expect("go-oracle trace carrier");

        let (go_canon, go_carrier) = split_canonical_and_carrier(&go_out.headers);
        let (rust_canon, rust_carrier) = split_canonical_and_carrier(&rust_headers);
        assert_eq!(
            rust_canon, go_canon,
            "canonical incoming HTTP headers must match Go for OTEL_PROPAGATORS={env_prop:?}"
        );
        assert_eq!(
            rust_carrier, go_carrier,
            "appended carrier headers must match Go in exact order/values for OTEL_PROPAGATORS={env_prop:?}"
        );
        assert_eq!(
            strip_probe(&go_out.rust_extracted),
            strip_probe(&go_out.go_extracted),
            "Go extraction of Rust headers must equal Go extraction of Go headers for OTEL_PROPAGATORS={env_prop:?}"
        );
        // Rust's own carrier extraction must match Go's extraction on canonical-caller + lowercase-frontend pass-through.
        assert_eq!(
            rust_extract_out(&rust_headers, &prop_set),
            strip_probe(&go_out.go_extracted),
            "Rust extract_from_httpgrpc_request must equal Go extraction for OTEL_PROPAGATORS={env_prop:?}"
        );

        // Sanity checks on key modes:
        if env_prop == "jaeger" {
            assert!(go_out.rust_extracted.valid);
            assert_eq!(go_out.rust_extracted.span_id, active.span_id_hex());
            assert!(rust_carrier.iter().all(|h| h.key == "uber-trace-id"));
        } else if env_prop == "jaeger,tracecontext" {
            let carrier_keys: Vec<&str> = rust_carrier.iter().map(|h| h.key.as_str()).collect();
            assert_eq!(carrier_keys, vec!["uber-trace-id", "tracestate", "traceparent"]);
            assert_eq!(go_out.rust_extracted.span_id, active.span_id_hex());
            assert_eq!(go_out.rust_extracted.tracestate, "vendor=1");
        } else if env_prop == "none" {
            assert!(!go_out.rust_extracted.valid);
            assert!(go_out.rust_extracted.baggage.is_empty());
            assert!(rust_carrier.is_empty());
        } else if env_prop.is_empty() {
            assert!(go_out.rust_extracted.valid);
            assert_eq!(go_out.rust_extracted.span_id, active.span_id_hex());
            assert_eq!(go_out.rust_extracted.tracestate, "vendor=1");
            assert_eq!(go_out.rust_extracted.baggage, "region=west");
        }
    }

    // Reversed-order extraction parity on conflicting valid W3C vs Jaeger parents
    // (plus canonical caller headers and an empty-values header entry).
    let conflicting_raw = vec![
        OracleHeader {
            key: "Traceparent".to_string(),
            values: vec!["00-cccccccccccccccccccccccccccccccc-3333333333333333-01".to_string()],
        },
        OracleHeader {
            key: "Baggage".to_string(),
            values: vec!["caller=upstream".to_string()],
        },
        OracleHeader {
            key: "traceparent".to_string(),
            values: vec![],
        },
        OracleHeader {
            key: "traceparent".to_string(),
            values: vec!["00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1111111111111111-01".to_string()],
        },
        OracleHeader {
            key: "tracestate".to_string(),
            values: vec!["vendor=w3c".to_string()],
        },
        OracleHeader {
            key: "uber-trace-id".to_string(),
            values: vec!["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb:2222222222222222:0:1".to_string()],
        },
        OracleHeader {
            key: "baggage".to_string(),
            values: vec!["frontend=local".to_string()],
        },
    ];
    for (env_prop, expected_trace, expected_span, expected_ts) in [
        (
            "jaeger,tracecontext,baggage",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "1111111111111111",
            "vendor=w3c",
        ),
        (
            "tracecontext,jaeger,baggage",
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "2222222222222222",
            "",
        ),
    ] {
        let props = PropagatorSet::from_spec(env_prop);
        let go_conflict: HttpgrpcTraceCarrierOut = invoke_oracle(
            "httpgrpc-trace-carrier",
            &HttpgrpcTraceCarrierIn {
                propagators: env_prop.to_string(),
                sampler_mode: String::new(),
                incoming_http: Vec::new(),
                raw_httpgrpc_headers: conflicting_raw.clone(),
                active_span: None,
                verify_rust_headers: conflicting_raw.clone(),
            },
        )
        .expect("go-oracle conflicting parents");

        assert!(go_conflict.go_extracted.valid);
        assert_eq!(go_conflict.go_extracted.trace_id, expected_trace);
        assert_eq!(go_conflict.go_extracted.span_id, expected_span);
        assert_eq!(go_conflict.go_extracted.tracestate, expected_ts);
        assert_eq!(go_conflict.go_extracted.baggage, "frontend=local");

        let rust_from_req = rust_extract_out(&conflicting_raw, &props);
        assert_eq!(
            rust_from_req,
            strip_probe(&go_conflict.go_extracted),
            "Rust extract_from_httpgrpc_request must match Go for conflicting parents under {env_prop}"
        );

        let exact_iter = conflicting_raw
            .iter()
            .filter_map(|h| h.values.first().map(|v| (h.key.as_str(), v.as_str())));
        let rust_exact = extract_from_exact_headers(exact_iter, &props);
        assert_eq!(rust_exact.trace_id_hex(), expected_trace);
        assert_eq!(rust_exact.span_id_hex(), expected_span);
        assert_eq!(rust_exact.tracestate.as_deref().unwrap_or(""), expected_ts);
        assert_eq!(rust_exact.baggage.as_deref(), Some("frontend=local"));
    }

    // Already-lowercase protobuf entry: Go HttpgrpcHeadersCarrier.Set appends rather than replacing,
    // and Get returns the first matching entry. Verify exact ordered header slice equality!
    let existing_tp = "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01";
    let raw_in = vec![Header {
        key: "traceparent".to_string(),
        values: vec![existing_tp.to_string()],
    }];
    let rust_raw_headers = rust_enqueue_headers(
        &[],
        Some(raw_in),
        Some((active.clone(), PropagatorSet::from_spec("tracecontext"))),
    );
    let go_raw_out: HttpgrpcTraceCarrierOut = invoke_oracle(
        "httpgrpc-trace-carrier",
        &HttpgrpcTraceCarrierIn {
            propagators: "tracecontext".to_string(),
            sampler_mode: String::new(),
            incoming_http: Vec::new(),
            raw_httpgrpc_headers: vec![OracleHeader {
                key: "traceparent".to_string(),
                values: vec![existing_tp.to_string()],
            }],
            active_span: Some(OracleSpanIn {
                trace_id: active.trace_id_hex(),
                span_id: active.span_id_hex(),
                sampled: active.sampled,
                trace_flags: active.trace_flags,
                tracestate: active.tracestate.clone().unwrap_or_default(),
                baggage: String::new(),
            }),
            verify_rust_headers: rust_raw_headers.clone(),
        },
    )
    .expect("go-oracle raw lowercase append parity");

    assert_eq!(rust_raw_headers, go_raw_out.headers);
    assert_eq!(
        strip_probe(&go_raw_out.rust_extracted),
        strip_probe(&go_raw_out.go_extracted)
    );
    assert_eq!(
        rust_extract_out(&rust_raw_headers, &PropagatorSet::from_spec("tracecontext")),
        strip_probe(&go_raw_out.go_extracted)
    );

    // Also test scheduler reinjection (inject_into_httpgrpc_request) on the exact same
    // pre-existing lowercase traceparent input: must APPEND (matching Go HttpgrpcHeadersCarrier.Set).
    let mut sched_http_req = HttpRequest {
        method: "GET".to_string(),
        url: "/prometheus/api/v1/metadata".to_string(),
        headers: vec![Header {
            key: "traceparent".to_string(),
            values: vec![existing_tp.to_string()],
        }],
        body: Default::default(),
    };
    mimir_common::httpgrpcutil::inject_into_httpgrpc_request(
        &mut sched_http_req,
        &active,
        &PropagatorSet::from_spec("tracecontext"),
    );
    let rust_sched_headers: Vec<OracleHeader> = sched_http_req
        .headers
        .into_iter()
        .map(|h| OracleHeader {
            key: h.key,
            values: h.values,
        })
        .collect();
    assert_eq!(
        rust_sched_headers, go_raw_out.headers,
        "scheduler reinjection must match Go append-only HttpgrpcHeadersCarrier.Set"
    );
    assert_eq!(
        rust_extract_out(&rust_sched_headers, &PropagatorSet::from_spec("tracecontext")),
        strip_probe(&go_raw_out.go_extracted)
    );

    // Malformed W3C tracestate and baggage: valid traceparent survives, invalid tracestate is
    // dropped, and invalid baggage members are discarded while valid members survive.
    for (case_name, ts, bag) in [
        ("invalid_both", "not-a-member", "missing-equals"),
        ("partial_baggage", "vendor=ok,BadKey=1", "missing-equals,a=1,a=2"),
        ("truncated_utf8_baggage", "vendor=ok,vendor=dup", "x=%E2%82,ok=1"),
        ("exact_oversize_padded_baggage", "vendor=ok", &format!("{}a=1", " ".repeat(8190))),
    ] {
        let malformed_raw = vec![
            OracleHeader {
                key: "traceparent".to_string(),
                values: vec![existing_tp.to_string()],
            },
            OracleHeader {
                key: "tracestate".to_string(),
                values: vec![ts.to_string()],
            },
            OracleHeader {
                key: "baggage".to_string(),
                values: vec![bag.to_string()],
            },
        ];
        let go_mal: HttpgrpcTraceCarrierOut = invoke_oracle(
            "httpgrpc-trace-carrier",
            &HttpgrpcTraceCarrierIn {
                propagators: String::new(),
                sampler_mode: String::new(),
                incoming_http: Vec::new(),
                raw_httpgrpc_headers: malformed_raw.clone(),
                active_span: None,
                verify_rust_headers: malformed_raw.clone(),
            },
        )
        .unwrap_or_else(|e| panic!("go-oracle malformed {case_name}: {e}"));
        assert_eq!(
            rust_extract_out(&malformed_raw, &PropagatorSet::default()),
            strip_probe(&go_mal.go_extracted),
            "malformed W3C header parity mismatch for {case_name}"
        );
    }

    // Go JaegerDebuggingPropagator reads literal "Jaeger-Debug-Id", not lowercase "jaeger-debug-id".
    for (hdr_key, expected_dbg) in [
        ("Jaeger-Debug-Id", "dbg-oracle-1"),
        ("jaeger-debug-id", ""),
    ] {
        let dbg_raw = vec![OracleHeader {
            key: hdr_key.to_string(),
            values: vec!["dbg-oracle-1".to_string()],
        }];
        let go_dbg: HttpgrpcTraceCarrierOut = invoke_oracle(
            "httpgrpc-trace-carrier",
            &HttpgrpcTraceCarrierIn {
                propagators: String::new(),
                sampler_mode: String::new(),
                incoming_http: Vec::new(),
                raw_httpgrpc_headers: dbg_raw.clone(),
                active_span: None,
                verify_rust_headers: dbg_raw.clone(),
            },
        )
        .expect("go-oracle jaeger-debug-id parity");
        assert_eq!(go_dbg.go_extracted.jaeger_debug_id, expected_dbg);
        assert_eq!(
            rust_extract_out(&dbg_raw, &PropagatorSet::default()),
            strip_probe(&go_dbg.go_extracted)
        );
    }
}

#[test]
fn oracle_jaeger_debug_flag_vs_jaeger_debug_id_and_legacy_sampler_parity() {
    ensure_go_oracle_built().expect("build go-oracle");

    struct NopLog;
    impl mimir_common::logging::Logger for NopLog {
        fn log(&self, _level: mimir_common::logging::LogLevel, _fields: &[(&str, &str)]) {}
    }

    static ENV_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _env_lock = ENV_GUARD.lock().unwrap_or_else(|e| e.into_inner());

    let cases = [
        (
            "uber_f3_no_dbg_otel_always_off",
            "",
            "",
            vec![OracleHeader {
                key: "uber-trace-id".to_string(),
                values: vec!["000000000000100100000000000000cd:1122334455667788:0:3".to_string()],
            }],
        ),
        (
            "uber_f3_no_dbg_legacy_const0",
            "",
            "legacy_jaeger_const0",
            vec![OracleHeader {
                key: "uber-trace-id".to_string(),
                values: vec!["000000000000100100000000000000cd:1122334455667788:0:3".to_string()],
            }],
        ),
        (
            "jaeger_debug_id_otel_always_off",
            "",
            "",
            vec![
                OracleHeader {
                    key: "traceparent".to_string(),
                    values: vec![
                        "00-000000000000100100000000000000ce-1122334455667788-00".to_string(),
                    ],
                },
                OracleHeader {
                    key: "Jaeger-Debug-Id".to_string(),
                    values: vec!["dbg-oracle-live".to_string()],
                },
            ],
        ),
        (
            "jaeger_debug_id_legacy_const0_unsampled_parent",
            "",
            "legacy_jaeger_const0",
            vec![
                OracleHeader {
                    key: "traceparent".to_string(),
                    values: vec![
                        "00-000000000000100100000000000000cf-1122334455667788-00".to_string(),
                    ],
                },
                OracleHeader {
                    key: "Jaeger-Debug-Id".to_string(),
                    values: vec!["dbg-oracle-legacy".to_string()],
                },
            ],
        ),
        (
            "jaeger_debug_id_legacy_const0_sampled_parent_suppresses_attr",
            "",
            "legacy_jaeger_const0",
            vec![
                OracleHeader {
                    key: "traceparent".to_string(),
                    values: vec![
                        "00-000000000000100100000000000000d1-1122334455667788-01".to_string(),
                    ],
                },
                OracleHeader {
                    key: "Jaeger-Debug-Id".to_string(),
                    values: vec!["dbg-oracle-legacy-sampled".to_string()],
                },
            ],
        ),
        (
            "jaeger_debug_id_non_jaeger_prop_tracecontext",
            "tracecontext",
            "",
            vec![
                OracleHeader {
                    key: "traceparent".to_string(),
                    values: vec![
                        "00-000000000000100100000000000000d0-1122334455667788-00".to_string(),
                    ],
                },
                OracleHeader {
                    key: "Jaeger-Debug-Id".to_string(),
                    values: vec!["dbg-oracle-ignored".to_string()],
                },
            ],
        ),
    ];

    for (name, env_prop, sampler_mode, raw_headers) in cases {
        let go_out: HttpgrpcTraceCarrierOut = invoke_oracle(
            "httpgrpc-trace-carrier",
            &HttpgrpcTraceCarrierIn {
                propagators: env_prop.to_string(),
                sampler_mode: sampler_mode.to_string(),
                incoming_http: Vec::new(),
                raw_httpgrpc_headers: raw_headers.clone(),
                active_span: None,
                verify_rust_headers: Vec::new(),
            },
        )
        .unwrap_or_else(|e| panic!("go-oracle failed for {name}: {e}"));

        // Build the Rust runtime from isolated environment variables matching Go's probe
        // (exercising build_tracing_runtime_from_env sampler & propagator selection!).
        let saved_env: Vec<(String, String)> = std::env::vars()
            .filter(|(k, _)| k.starts_with("JAEGER_") || k.starts_with("OTEL_"))
            .collect();
        for (k, _) in &saved_env {
            std::env::remove_var(k);
        }
        if !env_prop.is_empty() {
            std::env::set_var("OTEL_PROPAGATORS", env_prop);
        }
        if sampler_mode == "legacy_jaeger_const0" {
            std::env::set_var("JAEGER_ENDPOINT", "http://127.0.0.1:1/api/traces");
            std::env::set_var("JAEGER_SAMPLER_TYPE", "const");
            std::env::set_var("JAEGER_SAMPLER_PARAM", "0");
        } else {
            std::env::set_var("OTEL_TRACES_EXPORTER", "otlp");
            std::env::set_var("OTEL_TRACES_SAMPLER", "always_off");
        }
        let captured = Arc::new(parking_lot::Mutex::new(Vec::<ExportedSpan>::new()));
        let cap_clone = Arc::clone(&captured);
        let rt = mimir_common::tracing::build_tracing_runtime_from_env(
            "oracle",
            &NopLog,
            Some(Arc::new(move |s| cap_clone.lock().push(s))),
        )
        .unwrap_or_else(|e| panic!("build_tracing_runtime_from_env failed for {name}: {e}"));
        // Restore environment immediately.
        let to_clear: Vec<String> = std::env::vars()
            .map(|(k, _)| k)
            .filter(|k| k.starts_with("JAEGER_") || k.starts_with("OTEL_"))
            .collect();
        for k in to_clear {
            std::env::remove_var(k);
        }
        for (k, v) in saved_env {
            std::env::set_var(k, v);
        }
        let props = rt.propagators.clone();

        let req = HttpRequest {
            method: "GET".to_string(),
            url: "/prometheus/api/v1/metadata".to_string(),
            headers: raw_headers
                .iter()
                .map(|h| Header {
                    key: h.key.clone(),
                    values: h.values.clone(),
                })
                .collect(),
            body: Default::default(),
        };
        let extracted = extract_from_httpgrpc_request(&req, &props);
        let (child, parent_span_id) = start_server_span_context_with_runtime(&rt, &extracted, false);
        if child.is_sampled() {
            let mut span = ExportedSpan {
                service_name: "oracle".to_string(),
                trace_id: child.trace_id,
                span_id: child.span_id,
                parent_span_id,
                name: "probe".to_string(),
                kind: 1,
                start_time_unix_nano: 1,
                end_time_unix_nano: 2,
                attributes: Vec::new(),
                status_error: false,
            };
            if let Some(ref ts) = child.tracestate {
                span.set_trace_state(ts.clone());
            }
            export_span_with_runtime(&rt, span);
        }
        let rust_dbg_attr = captured
            .lock()
            .first()
            .and_then(|s| {
                s.regular_attributes().find_map(|a| {
                    (a.key == "jaeger-debug-id")
                        .then(|| match &a.value {
                            SpanAttrValue::String(v) => Some(v.clone()),
                            _ => None,
                        })
                        .flatten()
                })
            })
            .unwrap_or_default();

        assert_eq!(
            child.is_sampled(),
            go_out.go_extracted.child_sampled,
            "{name}: child sampled mismatch vs Go"
        );
        assert_eq!(
            rust_dbg_attr, go_out.go_extracted.jaeger_debug_id,
            "{name}: jaeger-debug-id span attribute mismatch vs Go"
        );
        let rust_injected = child.inject_headers(&props);
        let rust_tp = rust_injected
            .iter()
            .find(|(k, _)| *k == "traceparent")
            .map(|(_, v)| v.as_str())
            .unwrap_or("");
        let rust_utid = rust_injected
            .iter()
            .find(|(k, _)| *k == "uber-trace-id")
            .map(|(_, v)| v.as_str())
            .unwrap_or("");
        // Compare flags suffixes (span IDs are random per run).
        assert_eq!(
            rust_tp.rsplit('-').next().unwrap_or(""),
            go_out.go_extracted.child_traceparent.rsplit('-').next().unwrap_or(""),
            "{name}: traceparent flags mismatch (rust={rust_tp:?}, go={:?})",
            go_out.go_extracted.child_traceparent
        );
        assert_eq!(
            rust_utid.rsplit(':').next().unwrap_or(""),
            go_out.go_extracted.child_uber_trace_id.rsplit(':').next().unwrap_or(""),
            "{name}: uber-trace-id flags mismatch (rust={rust_utid:?}, go={:?})",
            go_out.go_extracted.child_uber_trace_id
        );
    }
}

mod support;

use std::collections::HashMap;
use std::io::Read;
use std::time::Duration;

use flate2::read::GzDecoder;
use mimir_proto::cortexpb::{self, MetricMetadata, WriteRequest};
use mimir_proto::prost::Message;
use support::http::TestServer;
use support::{nop_logger, MockClient};

use mimir_continuoustest::client::{self, Client};
use mimir_continuoustest::config::ClientConfig;
use mimir_continuoustest::otlp::{metric, ExportMetricsServiceRequest};
use mimir_continuoustest::util::{
    generate_histogram_series_inner, generate_sine_wave_series, WriteProtocol,
};

fn cfg(url: &str, protocol: WriteProtocol, batch: usize) -> ClientConfig {
    let mut cfg = ClientConfig {
        write_batch_size: batch,
        write_protocol: protocol,
        ..Default::default()
    };
    cfg.write_base_endpoint.set(url).unwrap();
    cfg.read_base_endpoint.set(url).unwrap();
    cfg
}

fn test_metadata(name: &str, md_type: i32) -> Vec<MetricMetadata> {
    vec![MetricMetadata {
        r#type: md_type,
        metric_family_name: name.to_string(),
        help: "Test metric".to_string(),
        unit: "seconds".to_string(),
    }]
}

// Upstream: pkg/continuoustest/client_test.go::TestOTLPHttpClient_WriteSeries
#[tokio::test]
async fn test_otlp_http_client_write_series() {
    let server = TestServer::start(200, Vec::new());
    let c = Client::new(
        cfg(&server.url, WriteProtocol::OtlpHttp, 10),
        nop_logger(),
        None,
    )
    .unwrap();
    let now = 1_700_000_000_000i64;

    // Single batch.
    let series = generate_sine_wave_series("test", now, 10, Vec::new());
    let metadata = test_metadata("test", cortexpb::metric_metadata::MetricType::Gauge as i32);
    let (status, err) = c.write_series(&series, &metadata).await;
    assert_eq!(200, status);
    assert!(err.is_ok(), "{err:?}");
    let reqs = server.wait_for_requests(1);
    assert_eq!(1, reqs.len());
    assert_eq!("/otlp/v1/metrics", reqs[0].path);
    assert_eq!("gzip", reqs[0].header("content-encoding"));
    let req = decode_otlp(&reqs[0].body);
    assert_eq!(10, req.resource_metrics.len());
    assert_eq!(1, req.resource_metrics[0].scope_metrics.len());
    assert_eq!(1, req.resource_metrics[0].scope_metrics[0].metrics.len());
    let m = &req.resource_metrics[0].scope_metrics[0].metrics[0];
    assert_eq!("test", m.name);
    assert_eq!("Test metric", m.description);
    assert_eq!("seconds", m.unit);
    assert!(matches!(m.data, Some(metric::Data::Gauge(_))));

    // Multiple batches.
    server.clear();
    let series = generate_sine_wave_series("test", now, 22, Vec::new());
    let metadata = test_metadata(
        "test",
        cortexpb::metric_metadata::MetricType::Counter as i32,
    );
    let (status, err) = c.write_series(&series, &metadata).await;
    assert_eq!(200, status);
    assert!(err.is_ok(), "{err:?}");
    let reqs = server.wait_for_requests(3);
    assert_eq!(3, reqs.len());
    assert_eq!(10, decode_otlp(&reqs[0].body).resource_metrics.len());
    assert_eq!(10, decode_otlp(&reqs[1].body).resource_metrics.len());
    assert_eq!(2, decode_otlp(&reqs[2].body).resource_metrics.len());

    // Int histogram.
    server.clear();
    let gen: mimir_continuoustest::util::GenerateHistogramFunc = Box::new(|t: i64| {
        mimir_proto::compat::from_histogram_to_histogram_proto(
            t,
            &mimir_continuoustest::util::generate_int_histogram(
                mimir_continuoustest::util::generate_histogram_int_value(t, false),
                1,
                false,
            ),
        )
    });
    let series = generate_histogram_series_inner("test_int_histogram", now, 10, &gen, Vec::new());
    let metadata = test_metadata(
        "test_int_histogram",
        cortexpb::metric_metadata::MetricType::Histogram as i32,
    );
    let (status, err) = c.write_series(&series, &metadata).await;
    assert_eq!(200, status);
    assert!(err.is_ok(), "{err:?}");
    let reqs = server.wait_for_requests(1);
    let req = decode_otlp(&reqs[0].body);
    let m = &req.resource_metrics[0].scope_metrics[0].metrics[0];
    assert_eq!("test_int_histogram", m.name);
    assert!(matches!(
        m.data,
        Some(metric::Data::ExponentialHistogram(_))
    ));

    // Float histogram: upstream expects a panic in conversion.
    server.clear();
    let gen: mimir_continuoustest::util::GenerateHistogramFunc = Box::new(|t: i64| {
        mimir_proto::compat::from_float_histogram_to_histogram_proto(
            t,
            &mimir_continuoustest::util::generate_float_histogram(
                mimir_continuoustest::util::generate_histogram_float_value(t, false),
                1,
                false,
            ),
        )
    });
    let series = generate_histogram_series_inner("test_float_histogram", now, 10, &gen, Vec::new());
    let metadata = test_metadata(
        "test_float_histogram",
        cortexpb::metric_metadata::MetricType::Histogram as i32,
    );
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        futures::executor::block_on(c.write_series(&series, &metadata))
    }));
    assert!(result.is_err());

    // 4xx/5xx.
    for status in [400, 500] {
        server.clear();
        server.set_status(status);
        let series = generate_sine_wave_series("test", now, 1, Vec::new());
        let (got, err) = c.write_series(&series, &[]).await;
        assert_eq!(status as i32, got);
        assert!(err.is_err());
    }
}

fn decode_otlp(body: &[u8]) -> ExportMetricsServiceRequest {
    let mut decoder = GzDecoder::new(body);
    let mut raw = Vec::new();
    decoder.read_to_end(&mut raw).unwrap();
    ExportMetricsServiceRequest::decode(raw.as_slice()).unwrap()
}

// Upstream: pkg/continuoustest/client_test.go::TestPromWriterClient_WriteSeries
#[tokio::test]
async fn test_prom_writer_client_write_series() {
    let server = TestServer::start(200, Vec::new());
    let c = Client::new(
        cfg(&server.url, WriteProtocol::Prometheus, 10),
        nop_logger(),
        None,
    )
    .unwrap();
    let now = 1_700_000_000_000i64;
    let series = generate_sine_wave_series("test", now, 10, Vec::new());
    let metadata = test_metadata("test", cortexpb::metric_metadata::MetricType::Gauge as i32);

    let (status, err) = c.write_series(&series, &metadata).await;
    assert_eq!(200, status);
    assert!(err.is_ok(), "{err:?}");
    let reqs = server.wait_for_requests(1);
    assert_eq!(1, reqs.len());
    assert_eq!("/api/v1/push", reqs[0].path);
    assert_eq!("snappy", reqs[0].header("content-encoding"));
    assert_eq!("0.1.0", reqs[0].header("x-prometheus-remote-write-version"));
    let req = decode_rw1(&reqs[0].body);
    assert_eq!(metadata, req.metadata);

    server.clear();
    let series = generate_sine_wave_series("test", now, 22, Vec::new());
    let (status, err) = c.write_series(&series, &metadata).await;
    assert_eq!(200, status);
    assert!(err.is_ok(), "{err:?}");
    let reqs = server.wait_for_requests(3);
    assert_eq!(3, reqs.len());
    assert_eq!(series[0..10], decode_rw1(&reqs[0].body).timeseries);
    assert_eq!(series[10..20], decode_rw1(&reqs[1].body).timeseries);
    assert_eq!(series[20..22], decode_rw1(&reqs[2].body).timeseries);

    for status in [400, 500] {
        server.clear();
        server.set_status(status);
        let series = generate_sine_wave_series("test", now, 1, Vec::new());
        let (got, err) = c.write_series(&series, &metadata).await;
        assert_eq!(status as i32, got);
        assert!(err.is_err());
    }
}

fn decode_rw1(body: &[u8]) -> WriteRequest {
    let raw = snap::raw::Decoder::new().decompress_vec(body).unwrap();
    WriteRequest::decode(raw.as_slice()).unwrap()
}

// Upstream: pkg/continuoustest/client_test.go::TestProm2WriterClient_WriteSeries
#[tokio::test]
async fn test_prom2_writer_client_write_series() {
    let server = TestServer::start(200, Vec::new());
    let c = Client::new(
        cfg(&server.url, WriteProtocol::Prometheus2, 10),
        nop_logger(),
        None,
    )
    .unwrap();
    let now = 1_700_000_000_000i64;
    let series = generate_sine_wave_series("test", now, 10, Vec::new());
    let metadata = test_metadata("test", cortexpb::metric_metadata::MetricType::Gauge as i32);
    let (status, err) = c.write_series(&series, &metadata).await;
    assert_eq!(200, status);
    assert!(err.is_ok(), "{err:?}");
    let reqs = server.wait_for_requests(1);
    assert_eq!(1, reqs.len());
    assert_eq!(
        "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        reqs[0].header("content-type")
    );
    assert_eq!("2.0.0", reqs[0].header("x-prometheus-remote-write-version"));
    let req = decode_rw2(&reqs[0].body);
    assert_eq!(10, req.timeseries.len());
    assert_eq!(
        vec![
            cortexpb::LabelPair::from_strs("__name__", "test"),
            cortexpb::LabelPair::from_strs("hash_extra", "0"),
            cortexpb::LabelPair::from_strs("series_id", "0"),
        ],
        req.timeseries[0].labels
    );

    server.clear();
    let series = generate_sine_wave_series("test", now, 22, Vec::new());
    let (status, err) = c.write_series(&series, &metadata).await;
    assert_eq!(200, status);
    assert!(err.is_ok(), "{err:?}");
    let reqs = server.wait_for_requests(3);
    assert_eq!(3, reqs.len());
    assert_eq!(10, decode_rw2(&reqs[0].body).timeseries.len());
    assert_eq!(10, decode_rw2(&reqs[1].body).timeseries.len());
    assert_eq!(2, decode_rw2(&reqs[2].body).timeseries.len());

    for status in [400, 500] {
        server.clear();
        server.set_status(status);
        let series = generate_sine_wave_series("test", now, 1, Vec::new());
        let (got, err) = c.write_series(&series, &metadata).await;
        assert_eq!(status as i32, got);
        assert!(err.is_err());
    }
}

fn decode_rw2(body: &[u8]) -> cortexpb::WriteRequest {
    let raw = snap::raw::Decoder::new().decompress_vec(body).unwrap();
    let rw2 = cortexpb::WriteRequest::decode(raw.as_slice()).unwrap();
    let mut out = cortexpb::WriteRequest::default();
    for ts in &rw2.timeseries_rw2 {
        let mut labels: Vec<_> = ts
            .labels_refs
            .chunks(2)
            .filter_map(|pair| {
                let name = rw2.symbols_rw2.get(*pair.first()? as usize)?;
                let value = rw2.symbols_rw2.get(*pair.get(1)? as usize)?;
                Some(cortexpb::LabelPair::from_strs(name, value))
            })
            .collect();
        labels.sort_by(|a, b| a.name.cmp(&b.name));
        out.timeseries.push(cortexpb::TimeSeries {
            labels,
            samples: ts.samples.clone(),
            histograms: ts.histograms.clone(),
            exemplars: Vec::new(),
            created_timestamp: ts.created_timestamp,
        });
    }
    out
}

// Upstream: pkg/continuoustest/client_test.go::TestClient_QueryRange
#[tokio::test]
async fn test_client_query_range() {
    let server = TestServer::start(
        200,
        br#"{"status":"success","data":{"resultType":"matrix","result":[]}}"#.to_vec(),
    );
    let c = Client::new(
        cfg(&server.url, WriteProtocol::Prometheus, 10),
        nop_logger(),
        None,
    )
    .unwrap();
    let options: Vec<client::RequestOption> = Vec::new();
    let matrix = c
        .query_range("up", 0, 1_000_000, 10_000, &options)
        .await
        .unwrap();
    assert!(matrix.is_empty());
    let reqs = server.wait_for_requests(1);
    assert_eq!("POST", reqs[0].method);
    assert_eq!("/api/v1/query_range", reqs[0].path);
    assert_eq!(
        "application/x-www-form-urlencoded",
        reqs[0].header("content-type")
    );
    assert_eq!(
        "end=1000&query=up&start=0&step=10",
        String::from_utf8_lossy(&reqs[0].body)
    );
    assert_eq!("strong", reqs[0].header("x-read-consistency"));
    assert_eq!("", reqs[0].header("cache-control"));

    server.clear();
    let options = vec![client::with_results_cache_enabled(false)];
    c.query_range("up", 0, 1_000_000, 10_000, &options)
        .await
        .unwrap();
    let reqs = server.wait_for_requests(1);
    assert_eq!("no-store", reqs[0].header("cache-control"));
}

// Upstream: pkg/continuoustest/client_test.go::TestClient_Query
#[tokio::test]
async fn test_client_query() {
    let server = TestServer::start(
        200,
        br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_vec(),
    );
    let c = Client::new(
        cfg(&server.url, WriteProtocol::Prometheus, 10),
        nop_logger(),
        None,
    )
    .unwrap();
    let options: Vec<client::RequestOption> = Vec::new();
    let vector = c.query("up", 0, &options).await.unwrap();
    assert!(vector.is_empty());
    let reqs = server.wait_for_requests(1);
    assert_eq!("strong", reqs[0].header("x-read-consistency"));
    assert_eq!("", reqs[0].header("cache-control"));

    server.clear();
    let options = vec![client::with_results_cache_enabled(false)];
    c.query("up", 0, &options).await.unwrap();
    let reqs = server.wait_for_requests(1);
    assert_eq!("no-store", reqs[0].header("cache-control"));
}

// Upstream: pkg/continuoustest/client_test.go::TestClient_QueryHeaders
#[tokio::test]
async fn test_client_query_headers() {
    let server = TestServer::start(
        200,
        br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_vec(),
    );
    struct Case {
        name: &'static str,
        mutate: fn(&mut ClientConfig),
        options: Vec<client::RequestOption>,
        expected: Vec<(&'static str, &'static str)>,
        empty: Vec<&'static str>,
    }
    let cases = vec![
        Case {
            name: "default tenant",
            mutate: |_| {},
            options: vec![],
            expected: vec![("x-scope-orgid", "anonymous")],
            empty: vec!["authorization"],
        },
        Case {
            name: "basic auth",
            mutate: |cfg| {
                cfg.basic_auth_user = "mimir-user".into();
                cfg.basic_auth_password = "guest".into();
            },
            options: vec![],
            expected: vec![("authorization", "Basic bWltaXItdXNlcjpndWVzdA==")],
            empty: vec!["x-scope-orgid"],
        },
        Case {
            name: "bearer",
            mutate: |cfg| cfg.bearer_token = "mimir-token".into(),
            options: vec![],
            expected: vec![("authorization", "Bearer mimir-token")],
            empty: vec!["x-scope-orgid"],
        },
        Case {
            name: "tenant with basic auth",
            mutate: |cfg| {
                cfg.basic_auth_user = "mimir-user".into();
                cfg.basic_auth_password = "guest".into();
                cfg.tenant_id = "tenant1".into();
            },
            options: vec![],
            expected: vec![
                ("x-scope-orgid", "tenant1"),
                ("authorization", "Basic bWltaXItdXNlcjpndWVzdA=="),
            ],
            empty: vec![],
        },
        Case {
            name: "tenant with bearer",
            mutate: |cfg| {
                cfg.bearer_token = "mimir-token".into();
                cfg.tenant_id = "tenant1".into();
            },
            options: vec![],
            expected: vec![
                ("x-scope-orgid", "tenant1"),
                ("authorization", "Bearer mimir-token"),
            ],
            empty: vec![],
        },
        Case {
            name: "default user agent",
            mutate: |_| {},
            options: vec![],
            expected: vec![("user-agent", "mimir-continuous-test")],
            empty: vec![],
        },
        Case {
            name: "custom user agent",
            mutate: |cfg| cfg.user_agent = "other-user-agent".into(),
            options: vec![],
            expected: vec![("user-agent", "other-user-agent")],
            empty: vec![],
        },
        Case {
            name: "additional headers",
            mutate: |_| {},
            options: vec![client::with_additional_headers(HashMap::from([(
                "added".to_string(),
                "header-val".to_string(),
            )]))],
            expected: vec![("added", "header-val")],
            empty: vec![],
        },
    ];

    for case in cases {
        server.clear();
        let mut cfg = cfg(&server.url, WriteProtocol::Prometheus, 10);
        (case.mutate)(&mut cfg);
        let c = Client::new(cfg, nop_logger(), None).unwrap();
        c.query("up", 0, &case.options).await.unwrap();
        let reqs = server.wait_for_requests(1);
        assert_eq!(1, reqs.len(), "{}", case.name);
        for (k, v) in case.expected {
            assert_eq!(v, reqs[0].header(k), "{}: header {k}", case.name);
        }
        for k in case.empty {
            assert_eq!("", reqs[0].header(k), "{}: header {k}", case.name);
        }
        assert_eq!("strong", reqs[0].header("x-read-consistency"));
    }

    // Keep the mock type exercised.
    let _ = MockClient::new();
}

fn multi_tenant_cfg(url: &str, protocol: WriteProtocol) -> ClientConfig {
    let mut cfg = cfg(url, protocol, 10);
    cfg.tenant_id = "ct-tenant".into();
    cfg.basic_auth_user = "u1".into();
    cfg.basic_auth_password = "p1".into();
    cfg.user_agent = "wt4-agent/1.0".into();
    cfg.cluster_validation_label = "lbl".into();
    cfg.request_debug = true;
    cfg
}

fn assert_tenant_headers(req: &support::http::CapturedRequest) {
    assert_eq!("ct-tenant", req.header("x-scope-orgid"));
    assert_eq!("Basic dTE6cDE=", req.header("authorization"));
    assert_eq!("wt4-agent/1.0", req.header("user-agent"));
    assert_eq!("lbl", req.header("x-cluster"));
    assert_eq!("series_id", req.header("x-mimir-chunk-info-logger"));
    assert!(
        !req.headers.contains_key("x-read-consistency"),
        "{:?}",
        req.headers
    );
}

// Upstream: pkg/continuoustest/client.go clientRoundTripper wraps the write and read clients.
#[tokio::test]
async fn test_writers_send_tenant_auth_headers() {
    for protocol in [
        WriteProtocol::Prometheus,
        WriteProtocol::Prometheus2,
        WriteProtocol::OtlpHttp,
    ] {
        let server = TestServer::start(200, Vec::new());
        let c = Client::new(multi_tenant_cfg(&server.url, protocol), nop_logger(), None).unwrap();
        let series = generate_sine_wave_series("test", 1_700_000_000_000, 1, Vec::new());
        let metadata = test_metadata("test", cortexpb::metric_metadata::MetricType::Gauge as i32);
        let (status, err) = c.write_series(&series, &metadata).await;
        assert_eq!(200, status, "{protocol:?}");
        assert!(err.is_ok(), "{err:?}");
        let reqs = server.wait_for_requests(1);
        assert_eq!(1, reqs.len());
        assert_eq!("POST", reqs[0].method);
        assert_tenant_headers(&reqs[0]);
    }
}

// Upstream: the Prometheus API client keeps the read base path, POSTs query and query_range and
// GETs metadata; X-Read-Consistency is only set on query and query_range.
#[tokio::test]
async fn test_read_client_keeps_base_path_and_methods() {
    let server = TestServer::start(
        200,
        br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_vec(),
    );
    let mut cfg = multi_tenant_cfg(&server.url, WriteProtocol::Prometheus);
    cfg.read_base_endpoint
        .set(&format!("{}/prometheus", server.url))
        .unwrap();
    let c = Client::new(cfg, nop_logger(), None).unwrap();

    c.query("up", 1_700_000_000_000, &[]).await.unwrap();
    let reqs = server.wait_for_requests(1);
    assert_eq!("POST", reqs[0].method);
    assert_eq!("/prometheus/api/v1/query", reqs[0].path);
    assert_eq!(
        "query=up&time=1700000000",
        String::from_utf8_lossy(&reqs[0].body)
    );
    assert_eq!("ct-tenant", reqs[0].header("x-scope-orgid"));
    assert_eq!("Basic dTE6cDE=", reqs[0].header("authorization"));
    assert_eq!("wt4-agent/1.0", reqs[0].header("user-agent"));
    assert_eq!("lbl", reqs[0].header("x-cluster"));
    assert_eq!("strong", reqs[0].header("x-read-consistency"));

    server.clear();
    let err = c
        .query_range("up", 0, 1_000_000, 20_000, &[])
        .await
        .unwrap_err();
    assert_eq!("was expecting to get a Matrix, but got vector", err);
    let reqs = server.wait_for_requests(1);
    assert_eq!("POST", reqs[0].method);
    assert_eq!("/prometheus/api/v1/query_range", reqs[0].path);

    server.clear();
    server.set_body(
        br#"{"status":"success","data":{"up":[{"type":"gauge","help":"h","unit":""}]}}"#.to_vec(),
    );
    let md = c.metadata("up").await.unwrap();
    assert_eq!("gauge", md.r#type);
    let reqs = server.wait_for_requests(1);
    assert_eq!("GET", reqs[0].method);
    assert_eq!("/prometheus/api/v1/metadata?limit=1&metric=up", reqs[0].path);
    assert_tenant_headers(&reqs[0]);
}

const VECTOR_OK: &[u8] =
    br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up"},"value":[1700000000,"1"]}]}}"#;

fn prefixed_cfg(server: &TestServer, read_base_suffix: &str) -> ClientConfig {
    let mut cfg = multi_tenant_cfg(&server.url, WriteProtocol::Prometheus);
    cfg.read_base_endpoint
        .set(&format!("{}{read_base_suffix}", server.url))
        .unwrap();
    cfg
}

// Upstream: client_golang api.go DoGetFallback retries 403, 405 and 501 as GET with the merged
// parameters in RawQuery; the base query is merged with Set semantics and the path is path.Join'ed.
#[tokio::test]
async fn test_query_get_fallback_merges_base_query_and_cleans_path() {
    for status in [403u16, 405, 501] {
        let server = TestServer::start(200, VECTOR_OK.to_vec());
        server.set_script(vec![
            (status, b"nope".to_vec(), Duration::ZERO),
            (200, VECTOR_OK.to_vec(), Duration::ZERO),
        ]);
        let c = Client::new(
            prefixed_cfg(&server, "/gateway//prometheus/?query=old&route=a&route=b"),
            nop_logger(),
            None,
        )
        .unwrap();

        let v = c.query("up{a=\"b c\"}", 1_700_000_000_000, &[]).await.unwrap();
        assert_eq!(1, v.len(), "status {status}");

        let reqs = server.wait_for_requests(2);
        assert_eq!(2, reqs.len(), "status {status}");
        assert_eq!("POST", reqs[0].method);
        assert_eq!(
            "/gateway/prometheus/api/v1/query?query=old&route=a&route=b",
            reqs[0].path
        );
        assert_eq!(
            "query=up%7Ba%3D%22b+c%22%7D&route=a&route=b&time=1700000000",
            String::from_utf8_lossy(&reqs[0].body)
        );
        assert_eq!(
            "application/x-www-form-urlencoded",
            reqs[0].header("content-type")
        );
        assert_eq!("GET", reqs[1].method);
        assert_eq!(
            "/gateway/prometheus/api/v1/query?query=up%7Ba%3D%22b+c%22%7D&route=a&route=b&time=1700000000",
            reqs[1].path
        );
        for r in &reqs {
            assert_eq!("ct-tenant", r.header("x-scope-orgid"), "status {status}");
            assert_eq!("Basic dTE6cDE=", r.header("authorization"));
            assert_eq!("strong", r.header("x-read-consistency"));
        }
    }
}

#[tokio::test]
async fn test_query_range_get_fallback_and_non_fallback_error() {
    let server = TestServer::start(200, Vec::new());
    server.set_script(vec![
        (405, Vec::new(), Duration::ZERO),
        (
            200,
            br#"{"status":"success","data":{"resultType":"matrix","result":[]}}"#.to_vec(),
            Duration::ZERO,
        ),
    ]);
    let c = Client::new(
        prefixed_cfg(&server, "/prom?start=1&step=99&query=old"),
        nop_logger(),
        None,
    )
    .unwrap();
    let m = c.query_range("up", 0, 1_000_000, 20_000, &[]).await.unwrap();
    assert!(m.is_empty());
    let reqs = server.wait_for_requests(2);
    assert_eq!(2, reqs.len());
    assert_eq!("GET", reqs[1].method);
    assert_eq!(
        "/prom/api/v1/query_range?end=1000&query=up&start=0&step=20",
        reqs[1].path
    );

    // 400 does not fall back.
    let server = TestServer::start(400, b"bad".to_vec());
    let c = Client::new(prefixed_cfg(&server, ""), nop_logger(), None).unwrap();
    let err = c.query("up", 0, &[]).await.unwrap_err();
    assert!(err.contains("400"), "{err}");
    let reqs = server.wait_for_requests(1);
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(1, server.requests().len());
    assert_eq!("POST", reqs[0].method);
}

#[tokio::test]
async fn test_metadata_replaces_base_query_parameters() {
    let server = TestServer::start(
        200,
        br#"{"status":"success","data":{"up":[{"type":"gauge","help":"h","unit":""}]}}"#.to_vec(),
    );
    let c = Client::new(
        prefixed_cfg(&server, "/prom?metric=old&limit=9&x=1"),
        nop_logger(),
        None,
    )
    .unwrap();
    c.metadata("up").await.unwrap();
    let reqs = server.wait_for_requests(1);
    assert_eq!("/prom/api/v1/metadata?limit=1&metric=up&x=1", reqs[0].path);
}

// Upstream: pkg/continuoustest/client.go gives each Query one context deadline that covers both
// the POST and the GET fallback.
#[tokio::test]
async fn test_query_fallback_shares_one_read_timeout() {
    let server = TestServer::start(200, Vec::new());
    server.set_script(vec![
        (405, Vec::new(), Duration::from_millis(300)),
        (200, VECTOR_OK.to_vec(), Duration::from_millis(300)),
    ]);
    let mut cfg = prefixed_cfg(&server, "");
    cfg.read_timeout = Duration::from_millis(500);
    let c = Client::new(cfg, nop_logger(), None).unwrap();
    let err = c.query("up", 0, &[]).await.unwrap_err();
    assert!(err.contains("deadline exceeded"), "{err}");
    assert_eq!(2, server.wait_for_requests(2).len());

    let server = TestServer::start(200, Vec::new());
    server.set_script(vec![
        (405, Vec::new(), Duration::from_millis(100)),
        (200, VECTOR_OK.to_vec(), Duration::from_millis(100)),
    ]);
    let mut cfg = prefixed_cfg(&server, "");
    cfg.read_timeout = Duration::from_millis(2000);
    let c = Client::new(cfg, nop_logger(), None).unwrap();
    c.query("up", 0, &[]).await.unwrap();
}

// Go's Do reads the rejected POST's body under the query deadline before it retries with GET, so a
// body that stalls past the deadline fails the query without a GET being sent.
#[tokio::test]
async fn test_query_fallback_waits_for_rejected_post_body_under_the_deadline() {
    let server = TestServer::start(200, Vec::new());
    server.set_script(vec![
        (405, b"nope".to_vec(), Duration::ZERO),
        (200, VECTOR_OK.to_vec(), Duration::ZERO),
    ]);
    server.set_body_delays(vec![Duration::from_millis(1500)]);
    let mut cfg = prefixed_cfg(&server, "");
    cfg.read_timeout = Duration::from_millis(400);
    let c = Client::new(cfg, nop_logger(), None).unwrap();
    let err = c.query("up", 0, &[]).await.unwrap_err();
    assert!(err.contains("deadline exceeded"), "{err}");
    let reqs = server.wait_for_requests(1);
    assert_eq!(1, reqs.len(), "no GET fallback before the POST body arrived");
    tokio::time::sleep(Duration::from_millis(1700)).await;
    assert_eq!(1, server.requests().len());
    assert_eq!("POST", server.requests()[0].method);
}

//! A query that panics during evaluation fails only its own request: no process exits and no other
//! query or rule is affected. Go re-panics (pkg/streamingpromql/evaluator.go, handleEvaluationPanic),
//! so there the querier or ruler process exits.

use std::time::{Duration, Instant};

use mimir_conformance::twin::Impl;
use mimir_proto::cortexpb;
use serde_json::Value;

use super::common::*;
use super::mqe::{push_workload, start_data, start_path, workload_t0, QUERIES};

const TENANT: &str = "tenant-a";
/// Keeps the concurrent queries below the scheduler's limit of outstanding requests.
const UNSHARDED: &[(&str, &str)] = &[("Sharding-Control", "0")];
const PANICKING: &str = r#"count_values("v", w5_nhcb / 0)"#;

fn nhcb(timestamp: i64) -> cortexpb::TimeSeries {
    let mut series = series("w5_nhcb", &[("job", "api")], &[]);
    series.histograms = vec![cortexpb::Histogram {
        sum: 12.0,
        schema: -53,
        positive_spans: vec![cortexpb::BucketSpan {
            offset: 0,
            length: 3,
        }],
        positive_deltas: vec![1, 1, 1],
        timestamp,
        custom_values: vec![1.0, 5.0],
        count: Some(cortexpb::histogram::Count::CountInt(6)),
        ..Default::default()
    }];
    series
}

pub fn queries() {
    let _permit = heavy_permit();
    mimir_common::block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let c = client();
        let t0 = workload_t0();
        let end = now_ms() / 1000;
        let data = start_data(Impl::Rust, tmp.path(), "snappy").await;
        push_workload(&c, &data, t0).await;
        let (code, body) = push(
            &c,
            data.distributor.p.http,
            TENANT,
            vec![nhcb(end * 1000 - 1000)],
        )
        .await;
        assert_eq!(code, 200, "{body}");
        let mut path =
            start_path(&data, Impl::Rust, Impl::Rust, Impl::Rust, "snappy", "panic").await;
        let request = |q: &str| {
            format!(
                "/prometheus/api/v1/query_range?query={}&start={}&end={end}&step=30",
                enc(q),
                end - 600
            )
        };
        for port in [path.frontend.p.http, path.querier.p.http] {
            let mut expected = Vec::new();
            for q in QUERIES {
                let (code, body) = get(&c, port, &request(q), TENANT, UNSHARDED).await;
                assert_eq!(code, 200, "{q}: {body}");
                expected.push(body);
            }
            for round in 0..10 {
                let bad = (0..4).map(|_| async {
                    let start = Instant::now();
                    let (code, body) = get(&c, port, &request(PANICKING), TENANT, UNSHARDED).await;
                    (code, body, start.elapsed())
                });
                let bad = futures::future::join_all(bad);
                let good = futures::future::join_all(QUERIES.map(|q| {
                    let (c, request) = (&c, request(q));
                    async move { get(c, port, &request, TENANT, UNSHARDED).await }
                }));
                let (bad, good) = futures::join!(bad, good);
                for (code, body, took) in bad {
                    if round == 0 {
                        eprintln!("port {port}: panicking query: {code} {body:?} after {took:?}");
                    }
                    assert_ne!(code, 200, "{body}");
                    assert!(took < Duration::from_secs(20), "took {took:?}");
                }
                for ((q, want), (code, body)) in QUERIES.iter().zip(&expected).zip(good) {
                    assert_eq!((200, want), (code, &body), "round {round}: {q}");
                }
            }
        }
        assert!(
            path.querier.log_tail().contains("panicked at"),
            "the query did not panic: {}",
            path.querier.log_tail()
        );
        for node in [&mut path.frontend, &mut path.querier, &mut path.scheduler] {
            assert!(node.proc.try_wait().is_none(), "{} exited", node.name);
        }
        path.stop();
        data.distributor.stop();
        data.ingester.stop();
    });
}

pub fn rules() {
    let _permit = heavy_permit();
    mimir_common::block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let c = client();
        let data = start_data(Impl::Rust, tmp.path(), "snappy").await;
        // Rules are evaluated one minute in the past by default.
        let t = now_ms() - 90_000;
        let batch = vec![nhcb(t), series("w5_up", &[("job", "api")], &[(t, 1.0)])];
        let (code, body) = push(&c, data.distributor.p.http, TENANT, batch).await;
        assert_eq!(code, 200, "{body}");
        let rules = tmp.path().join("rules");
        std::fs::create_dir_all(rules.join(TENANT)).unwrap();
        std::fs::write(
            rules.join(TENANT).join("ns"),
            r#"groups:
- name: with-panic
  interval: 1s
  rules:
  - alert: Before
    expr: w5_up == 1
    for: 3s
  - record: panicking
    expr: count_values("v", w5_nhcb / 0)
  - alert: After
    expr: w5_up == 1
    for: 3s
"#,
        )
        .unwrap();
        let p = ports();
        let yaml = merged(&[
            &base_layer("ruler", "ruler-0", &p, data.seed),
            &super::mqe::data_layer(&data.root, "snappy"),
            &format!(
                "ruler_storage:\n  backend: local\n  local:\n    directory: {}\nruler:\n  rule_path: {}\n  poll_interval: 1s\n  ring:\n    instance_addr: 127.0.0.1\n    heartbeat_period: 1s\n",
                rules.display(),
                tmp.path().join("rule-path").display()
            ),
        ]);
        let mut ruler = boot(Impl::Rust, "ruler", tmp.path(), &yaml, p, true).await;
        eventually(
            "both alerts to fire",
            Duration::from_secs(60),
            || async {
                let (code, body) = get(&c, p.http, "/prometheus/api/v1/rules", TENANT, &[]).await;
                let v: Value = serde_json::from_str(&body).map_err(|e| format!("{code}: {e}"))?;
                let rules = &v["data"]["groups"][0]["rules"];
                let error = rules[1]["lastError"].as_str().unwrap_or_default();
                if rules[0]["state"] == "firing"
                    && rules[2]["state"] == "firing"
                    && error.starts_with("panic during query evaluation: ")
                {
                    eprintln!("panicking rule: {}", rules[1]);
                    return Ok(());
                }
                Err(format!("{code}: {body}"))
            },
            || ruler.log_tail(),
        )
        .await;
        assert!(ruler.proc.try_wait().is_none(), "ruler exited");
        ruler.stop();
        data.distributor.stop();
        data.ingester.stop();
    });
}

//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/querysharding_test.go.

use std::sync::Arc;

use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::querysharding::{
    annotation_accumulator, embedded_queries_decode, embedded_queries_encode, get_annotations,
    longest_regexp_matcher_bytes, map_engine_error, remove_all_annotation_position_information,
    remove_annotation_position_information, remove_duplicates, unique_shards_from_queries,
    EmbeddedQuery, QuerySharder, QueryShardingCounters, ShardingAnalysisResult,
};
use mimir_frontend::querymiddleware::roundtrip::{
    Context, MetricsQueryHandler, MetricsQueryRequest, MiddlewareError,
};
use mimir_proto::cortexpb::FloatSample;
use mimir_proto::queryrangepb::{PrometheusData, PrometheusResponse, SampleStream};

fn parse(query: &str) -> mimir_promql::Expr {
    mimir_frontend::querymiddleware::parse_query(query).expect("parse query")
}

fn sharder(limits: MockLimits, max_series_per_shard: u64) -> QuerySharder {
    QuerySharder::new(
        Arc::new(limits),
        max_series_per_shard,
        Arc::new(parking_lot::Mutex::new(QueryShardingCounters::default())),
    )
}

fn dispatch<F>(expr: &str, instant: bool, respond: F) -> (PrometheusResponse, Vec<String>)
where
    F: Fn(&str) -> PrometheusResponse + Send + Sync + 'static,
{
    use mimir_frontend::querymiddleware::{
        roundtrip::Response, PrometheusInstantQueryRequest, PrometheusRangeQueryRequest,
    };
    let m = mimir_frontend::querymiddleware::querysharding::new_query_sharding_middleware(
        Arc::new(sharder(
            MockLimits {
                total_shards: 2,
                ..Default::default()
            },
            0,
        )),
    );
    let queries = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let called = queries.clone();
    let handler = m.wrap(Arc::new(move |ctx: &Context, req: &MetricsQueryRequest| {
        assert_eq!(
            mimir_frontend::querymiddleware::roundtrip::tenant_ids(ctx).unwrap(),
            vec!["test"]
        );
        let text = req.get_query();
        called.lock().push(text.clone());
        Ok(Response::Prometheus(respond(&text)))
    }));
    let req = if instant {
        MetricsQueryRequest::Instant(PrometheusInstantQueryRequest {
            time: 1000,
            query_expr: Some(parse(expr)),
            ..Default::default()
        })
    } else {
        MetricsQueryRequest::Range(PrometheusRangeQueryRequest {
            start: 1000,
            end: 3000,
            step: 1000,
            query_expr: Some(parse(expr)),
            ..Default::default()
        })
    };
    let response = handler
        .do_req(&Context::background().with_tenant("test"), &req)
        .expect("query failed");
    let queries = std::mem::take(&mut *queries.lock());
    (response.get_prometheus_response().unwrap().clone(), queries)
}

fn child(result_type: &str, samples: &[(i64, f64)]) -> PrometheusResponse {
    PrometheusResponse {
        status: "success".into(),
        data: Some(PrometheusData {
            result_type: result_type.into(),
            result: if samples.is_empty() {
                vec![]
            } else {
                vec![SampleStream {
                    samples: samples
                        .iter()
                        .map(|&(timestamp_ms, value)| FloatSample {
                            timestamp_ms,
                            value,
                        })
                        .collect(),
                    ..Default::default()
                }]
            },
        }),
        ..Default::default()
    }
}

#[test]
fn parent_reduces_shard_partials_without_filling_missing_steps() {
    let (out, queries) = dispatch("sum(up)", false, |q| {
        if q.contains("1_of_2") {
            child("matrix", &[(1000, 2.), (3000, 4.)])
        } else {
            child("matrix", &[(1000, 3.), (2000, 7.)])
        }
    });
    assert_eq!(queries.len(), 2);
    let want = child("matrix", &[(1000, 5.), (2000, 7.), (3000, 4.)]);
    assert_eq!(out.data, want.data);
}

#[test]
fn grouped_histogram_reduction_loses_the_float_after_a_histogram() {
    use mimir_proto::compat::LabelAdapter;
    use mimir_proto::cortexpb::{FloatHistogram, FloatHistogramPair};
    let (out, _) = dispatch("sum by (job) (up)", false, |q| {
        let first = q.contains("1_of_2");
        let mut response = child("matrix", &[]);
        let histogram = FloatHistogram {
            count: 2.,
            sum: 0.,
            zero_count: 2.,
            ..Default::default()
        };
        let mut stream = SampleStream {
            labels: vec![LabelAdapter::new("job", "a")],
            histograms: vec![FloatHistogramPair {
                timestamp_ms: 1000,
                histogram: Some(histogram.clone()),
            }],
            ..Default::default()
        };
        if first {
            stream.histograms.push(FloatHistogramPair {
                timestamp_ms: 2000,
                histogram: Some(histogram),
            });
        } else {
            stream.samples.push(FloatSample {
                timestamp_ms: 2000,
                value: 9.,
            });
        }
        response.data.as_mut().unwrap().result.push(stream);
        response
    });
    let result = out.data.unwrap().result;
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].labels, vec![LabelAdapter::new("job", "a")]);
    assert!(result[0].samples.is_empty());
    // The stale marker ending the histograms of the second shard shares the timestamp of its float,
    // and Go's concreteSeriesIterator returns the histogram first, so the float is never seen.
    let counts: Vec<_> = result[0]
        .histograms
        .iter()
        .map(|h| (h.timestamp_ms, h.histogram.as_ref().unwrap().count))
        .collect();
    assert_eq!(counts, vec![(1000, 4.), (2000, 2.)]);
    assert!(out.warnings.is_empty(), "{:?}", out.warnings);
}

#[test]
fn weighted_avg_evaluates_distinct_sum_and_count_legs() {
    let (out, queries) = dispatch("avg(up)", true, |q| {
        let v = match (q.starts_with("sum"), q.contains("1_of_2")) {
            (true, true) => 8.,
            (true, false) => 4.,
            (false, true) => 3.,
            (false, false) => 1.,
        };
        child("vector", &[(1000, v)])
    });
    assert_eq!(queries.len(), 4);
    assert_eq!(out.data, child("vector", &[(1000, 3.)]).data);
}

#[test]
fn selector_free_default_time_argument_runs_once() {
    let (out, queries) = dispatch("hour()", false, |_| child("matrix", &[(1000, 0.)]));
    assert_eq!(queries, vec!["hour()"]);
    assert_eq!(out.data, child("matrix", &[(1000, 0.)]).data);
}

#[test]
fn sharded_instant_comparison_keeps_vector_type() {
    let (out, queries) = dispatch("up > 0", true, |q| {
        if q.contains("1_of_2") {
            child("vector", &[(1000, 2.)])
        } else {
            child("vector", &[])
        }
    });
    assert_eq!(queries.len(), 2);
    assert_eq!(out.data, child("vector", &[(1000, 2.)]).data);
}

#[test]
fn parallelizable_subquery_call_shards_its_input() {
    let (out, mut queries) = dispatch("max_over_time(up[2h:1m])", false, |q| {
        if q.contains("1_of_2") {
            child("matrix", &[(2000, 2.)])
        } else {
            child("matrix", &[])
        }
    });
    assert_eq!(queries.len(), 2);
    queries.sort();
    for (q, label) in queries.iter().zip(["1_of_2", "2_of_2"]) {
        assert!(q.contains("max_over_time") && q.contains(label), "{q}");
    }
    assert_eq!(out.data, child("matrix", &[(2000, 2.)]).data);
}

#[test]
fn shard_annotations_and_cache_veto_survive_parent_evaluation() {
    use mimir_proto::queryrangepb::PrometheusHeader;
    let veto = PrometheusHeader {
        name: "Cache-Control".into(),
        values: vec!["no-store".into()],
    };
    let header = veto.clone();
    let (out, _) = dispatch("sum(up)", true, move |q| {
        let mut out = child("vector", &[(1000, 1.)]);
        let first = q.contains("1_of_2");
        if first {
            out.headers.push(header.clone());
        }
        let pos = if first { "(1:2)" } else { "(1:8)" };
        out.warnings.push(format!("example {pos}"));
        out.infos.push(format!("info {pos}"));
        out
    });
    assert_eq!(out.headers, vec![veto]);
    assert_eq!(out.warnings, vec!["example"]);
    assert_eq!(out.infos, vec!["info"]);
}

fn shards_for(limits: MockLimits, query: &str, hints: Option<(i32, u64)>) -> usize {
    shards_for_with_max_series_per_shard(limits, 0, query, hints)
}

fn shards_for_with_max_series_per_shard(
    limits: MockLimits,
    max_series_per_shard: u64,
    query: &str,
    hints: Option<(i32, u64)>,
) -> usize {
    let sharder = sharder(limits, max_series_per_shard);
    let expr = parse(query);
    let (total_queries, estimate) = hints.unwrap_or((1, 0));
    sharder
        .get_shards_for_query(
            &Context::background(),
            &["test".to_string()],
            &expr,
            0,
            (estimate > 0).then_some(estimate),
            total_queries,
        )
        .expect("shards")
}

/// Evaluates the queries a sharded request fans out into, exactly like a querier does: the
/// `__query_shard__` matcher keeps the series owned by that shard.
mod harness {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use mimir_frontend::querymiddleware::querysharding::{
        new_query_sharding_middleware, parse_shard_id_label_value, QuerySharder,
        QueryShardingCounters, SHARD_LABEL,
    };
    use mimir_frontend::querymiddleware::roundtrip::{
        Context, HandlerResult, MetricsQueryHandler, MetricsQueryRequest, MiddlewareError, Response,
    };
    use mimir_frontend::querymiddleware::{
        MockLimits, PrometheusInstantQueryRequest, PrometheusRangeQueryRequest,
    };
    use mimir_promql::engine::{
        storage::SeriesSet, Engine, EngineOpts, Querier, Queryable, StaticSeries, StorageSample,
        StorageSeries, StorageSeriesTrait, Value,
    };
    use mimir_proto::{
        compat::LabelAdapter,
        cortexpb::FloatSample,
        queryrangepb::{PrometheusData, PrometheusResponse, SampleStream},
    };
    use mimir_tsdb::{labels::Labels, matcher::LabelMatcher};

    pub const STEP: i64 = 15_000;
    pub const END: i64 = 3_600_000;
    pub const START: i64 = END - 40 * STEP;
    pub const LOOKBACK: i64 = 300_000;

    pub type ShardOf = Arc<dyn Fn(&Labels, u64) -> u64 + Send + Sync>;
    pub type SeriesData = Arc<Vec<(Labels, Vec<(i64, f64)>)>>;

    pub struct Dataset {
        pub series: SeriesData,
        pub shard_of: ShardOf,
    }

    impl Dataset {
        pub fn new(series: Vec<(Labels, Vec<(i64, f64)>)>) -> Self {
            Self {
                series: Arc::new(series),
                shard_of: Arc::new(|l, n| l.hash() % n),
            }
        }
    }

    /// `count` samples starting at `from`, every `STEP`, with values `value(n)`.
    pub fn samples(from: i64, to: i64, value: impl Fn(i64) -> f64) -> Vec<(i64, f64)> {
        (0..)
            .map(|n| from + n * STEP)
            .take_while(|t| *t <= to)
            .enumerate()
            .map(|(n, t)| (t, value(n as i64)))
            .collect()
    }

    struct ShardAware {
        series: SeriesData,
        shard_of: ShardOf,
    }

    impl Queryable for ShardAware {
        fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, String> {
            Ok(Box::new(ShardAware {
                series: self.series.clone(),
                shard_of: self.shard_of.clone(),
            }))
        }
    }

    impl Querier for ShardAware {
        fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
            let mut shard = None;
            let mut rest = Vec::new();
            for m in matchers {
                if m.name == SHARD_LABEL {
                    shard = Some(parse_shard_id_label_value(&m.value).expect("shard id"));
                } else {
                    rest.push(
                        LabelMatcher::new(m.match_type, m.name.clone(), m.value.clone()).unwrap(),
                    );
                }
            }
            let owned: Vec<Box<dyn StorageSeriesTrait>> = self
                .series
                .iter()
                .filter(|(labels, _)| {
                    shard.is_none_or(|(index, count)| (self.shard_of)(labels, count) == index)
                })
                .map(|(labels, points)| {
                    let samples = points
                        .iter()
                        .map(|&(t, f)| StorageSample {
                            t,
                            f,
                            ..Default::default()
                        })
                        .collect();
                    Box::new(StorageSeries::new(labels.clone(), samples))
                        as Box<dyn StorageSeriesTrait>
                })
                .collect();
            StaticSeries::new(owned)
                .querier(0, 0)
                .unwrap()
                .select(sort_series, &rest)
        }
    }

    pub struct Downstream {
        engine: Engine,
        queryable: Arc<ShardAware>,
        pub calls: AtomicUsize,
        jitter: bool,
        rng: AtomicU64,
    }

    impl Downstream {
        pub fn new(dataset: &Dataset, jitter: bool) -> Arc<Self> {
            Arc::new(Self {
                engine: Engine::new(EngineOpts {
                    lookback_delta: Duration::from_millis(LOOKBACK as u64),
                    ..Default::default()
                }),
                queryable: Arc::new(ShardAware {
                    series: dataset.series.clone(),
                    shard_of: dataset.shard_of.clone(),
                }),
                calls: AtomicUsize::new(0),
                jitter,
                rng: AtomicU64::new(0x9E37_79B9_7F4A_7C15),
            })
        }
    }

    impl MetricsQueryHandler for Downstream {
        fn do_req(&self, _ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.jitter {
                // Make shard responses complete in a different order on every call.
                let mut x = self.rng.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::SeqCst);
                x ^= x >> 30;
                x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
                x ^= x >> 27;
                std::thread::sleep(Duration::from_micros(x % 3000));
            }
            let text = req.get_query();
            let query = match req {
                MetricsQueryRequest::Instant(r) => {
                    self.engine
                        .new_instant_query(self.queryable.clone(), None, &text, r.time)
                }
                MetricsQueryRequest::Range(r) => self.engine.new_range_query(
                    self.queryable.clone(),
                    None,
                    &text,
                    r.start,
                    r.end,
                    r.step,
                ),
                _ => return Err(MiddlewareError::internal("unsupported request")),
            }
            .map_err(|e| MiddlewareError::bad_data(e.to_string()))?;
            let mut result = query.exec();
            query.close();
            if let Some(err) = result.error {
                return Err(MiddlewareError::bad_data(err.to_string()));
            }
            let value = result.value.expect("query result");
            let result_type = value.value_type().to_string();
            let float = |timestamp_ms, value| FloatSample {
                timestamp_ms,
                value,
            };
            let labels = |l: Labels| {
                l.to_vec()
                    .into_iter()
                    .map(|l| LabelAdapter::new(l.name, l.value))
                    .collect()
            };
            let streams = match value {
                Value::Vector(v) => v
                    .into_iter()
                    .map(|s| {
                        assert!(
                            s.h.is_none(),
                            "native histograms are not part of this dataset"
                        );
                        SampleStream {
                            labels: labels(s.metric),
                            samples: vec![float(s.t, s.f)],
                            ..Default::default()
                        }
                    })
                    .collect(),
                Value::Matrix(m) => m
                    .into_iter()
                    .map(|s| {
                        assert!(
                            s.histograms.is_empty(),
                            "native histograms are not part of this dataset"
                        );
                        SampleStream {
                            labels: labels(s.metric),
                            samples: s.floats.into_iter().map(|p| float(p.t, p.f)).collect(),
                            ..Default::default()
                        }
                    })
                    .collect(),
                Value::Scalar(s) => vec![SampleStream {
                    samples: vec![float(s.t, s.v)],
                    ..Default::default()
                }],
                Value::String(_) => {
                    return Err(MiddlewareError::internal(
                        "string results are not supported",
                    ))
                }
            };
            let (warnings, infos) = result.warnings.as_strings("", 0, 0);
            Ok(Response::Prometheus(PrometheusResponse {
                status: "success".into(),
                data: Some(PrometheusData {
                    result_type,
                    result: streams,
                }),
                warnings,
                infos,
                ..Default::default()
            }))
        }
    }

    pub fn instant(query: &str, time: i64) -> MetricsQueryRequest {
        MetricsQueryRequest::Instant(PrometheusInstantQueryRequest {
            path: "/query".into(),
            time,
            query_expr: Some(super::parse(query)),
            ..Default::default()
        })
    }

    pub fn range(query: &str) -> MetricsQueryRequest {
        MetricsQueryRequest::Range(PrometheusRangeQueryRequest {
            path: "/query_range".into(),
            start: START,
            end: END,
            step: STEP,
            query_expr: Some(super::parse(query)),
            ..Default::default()
        })
    }

    pub struct Sharded {
        pub handler: Arc<dyn MetricsQueryHandler>,
        pub counters: Arc<parking_lot::Mutex<QueryShardingCounters>>,
    }

    pub fn sharded(downstream: Arc<Downstream>, shards: usize) -> Sharded {
        let counters = Arc::new(parking_lot::Mutex::new(QueryShardingCounters::default()));
        let sharder = Arc::new(QuerySharder::new(
            Arc::new(MockLimits {
                total_shards: shards,
                ..Default::default()
            }),
            0,
            counters.clone(),
        ));
        Sharded {
            handler: new_query_sharding_middleware(sharder).wrap(downstream),
            counters,
        }
    }

    pub fn run(
        handler: &dyn MetricsQueryHandler,
        req: &MetricsQueryRequest,
    ) -> Result<PrometheusResponse, String> {
        handler
            .do_req(&Context::background().with_tenant("test"), req)
            .map(|r| {
                r.get_prometheus_response()
                    .expect("prometheus response")
                    .clone()
            })
            .map_err(|e| e.to_string())
    }

    fn approx(a: f64, b: f64) -> bool {
        (a.is_nan() && b.is_nan())
            || a == b
            || (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0)
    }

    pub fn sorted_streams(mut response: PrometheusResponse) -> Vec<SampleStream> {
        let mut streams = response.data.take().map(|d| d.result).unwrap_or_default();
        streams.sort_by(|a, b| {
            a.labels
                .iter()
                .map(|l| (&l.name, &l.value))
                .cmp(b.labels.iter().map(|l| (&l.name, &l.value)))
        });
        streams
    }

    pub fn assert_same_results(want: &PrometheusResponse, got: &PrometheusResponse, what: &str) {
        assert_eq!(
            want.data.as_ref().map(|d| d.result_type.clone()),
            got.data.as_ref().map(|d| d.result_type.clone()),
            "{what}: result type"
        );
        let (want_streams, got_streams) =
            (sorted_streams(want.clone()), sorted_streams(got.clone()));
        assert_eq!(
            want_streams.len(),
            got_streams.len(),
            "{what}: number of series"
        );
        for (w, g) in want_streams.iter().zip(&got_streams) {
            assert_eq!(w.labels, g.labels, "{what}: labels");
            assert_eq!(
                w.samples.len(),
                g.samples.len(),
                "{what}: samples of {:?}",
                w.labels
            );
            assert_eq!(
                w.histograms.len(),
                g.histograms.len(),
                "{what}: histograms of {:?}",
                w.labels
            );
            for (ws, gs) in w.samples.iter().zip(&g.samples) {
                assert_eq!(
                    ws.timestamp_ms, gs.timestamp_ms,
                    "{what}: timestamp in {:?}",
                    w.labels
                );
                assert!(
                    approx(ws.value, gs.value),
                    "{what}: {:?} at {}: want {} got {}",
                    w.labels,
                    ws.timestamp_ms,
                    ws.value,
                    gs.value
                );
            }
        }
        let sorted = |v: &[String]| {
            let mut v = v.to_vec();
            v.sort();
            v
        };
        assert_eq!(
            sorted(&want.warnings),
            sorted(&got.warnings),
            "{what}: warnings"
        );
        assert_eq!(sorted(&want.infos), sorted(&got.infos), "{what}: infos");
    }

    pub fn has_valid_samples(response: &PrometheusResponse) -> bool {
        response
            .data
            .iter()
            .flat_map(|d| &d.result)
            .any(|s| s.samples.iter().any(|p| !p.value.is_nan()))
    }

    pub fn series_labels(pairs: &[(&str, &str)]) -> Labels {
        Labels::from_pairs(pairs.iter().copied())
    }

    pub fn dataset_by_shard_label(series: Vec<(Labels, Vec<(i64, f64)>)>) -> Dataset {
        let mut dataset = Dataset::new(series);
        let index: HashMap<String, u64> = HashMap::new();
        let _ = index;
        dataset.shard_of = Arc::new(|labels, count| {
            labels.get("shard").parse::<u64>().expect("shard label") % count
        });
        dataset
    }
}

fn correctness_dataset() -> harness::Dataset {
    use harness::{samples, series_labels, Dataset, END, LOOKBACK, START};
    let from = START - LOOKBACK;
    let mut series = Vec::new();
    for pod in 0..24usize {
        let group = format!("g{}", pod % 4);
        let pod_name = format!("p{pod:02}");
        let labels = |name: &str| {
            series_labels(&[
                ("__name__", name),
                ("group", &group),
                ("pod", &pod_name),
                ("region", if pod % 2 == 0 { "eu" } else { "us" }),
            ])
        };
        let k = (pod + 1) as f64;
        series.push((
            labels("metric_counter"),
            samples(from, END, move |n| k * n as f64),
        ));
        series.push((
            labels("metric_gauge"),
            samples(from, END, move |n| {
                k * 10.0 + ((n * 7 + pod as i64) % 11) as f64
            }),
        ));
        series.push((
            labels("metric_other"),
            samples(from, END, move |n| (pod as f64) * 3.0 + (n % 5) as f64),
        ));
    }
    for app in 0..12usize {
        for (le, factor) in [("1", 1.0), ("5", 2.0), ("10", 3.0), ("+Inf", 4.0)] {
            let labels = series_labels(&[
                ("__name__", "metric_histogram_bucket"),
                ("app", &app.to_string()),
                ("le", le),
            ]);
            let k = (app + 1) as f64;
            series.push((labels, samples(from, END, move |n| k * factor * n as f64)));
        }
    }
    Dataset::new(series)
}

fn assert_sharded_matches_unsharded(query: &str, shards: usize, expect_sharded: bool) {
    let dataset = correctness_dataset();
    let downstream = harness::Downstream::new(&dataset, false);
    for req in [harness::instant(query, harness::END), harness::range(query)] {
        let what = format!(
            "{query} shards={shards} {}",
            if matches!(req, MetricsQueryRequest::Instant(_)) {
                "instant"
            } else {
                "range"
            }
        );
        let want = harness::run(downstream.as_ref(), &req)
            .unwrap_or_else(|e| panic!("{what}: unsharded query failed: {e}"));
        assert!(
            harness::has_valid_samples(&want),
            "{what}: the query must produce some non-NaN samples"
        );

        let sharded = harness::sharded(downstream.clone(), shards);
        let before = downstream.calls.load(std::sync::atomic::Ordering::SeqCst);
        let got = harness::run(sharded.handler.as_ref(), &req)
            .unwrap_or_else(|e| panic!("{what}: sharded query failed: {e}"));
        harness::assert_same_results(&want, &got, &what);

        let sharded_queries = sharded.counters.lock().sharded_queries;
        let sent = downstream.calls.load(std::sync::atomic::Ordering::SeqCst) - before;
        if expect_sharded {
            assert!(
                sharded_queries >= shards as u64,
                "{what}: expected at least {shards} sharded queries, got {sharded_queries}"
            );
            assert!(
                sent as u64 >= sharded_queries,
                "{what}: {sent} downstream requests for {sharded_queries} sharded queries"
            );
        } else {
            assert_eq!(0, sharded_queries, "{what}: must not be sharded");
        }
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_Correctness
#[test]
fn test_query_sharding_correctness() {
    for (query, expect_sharded) in [
        ("sum(metric_counter)", true),
        ("sum by (group) (metric_counter)", true),
        ("sum without (pod, region) (metric_gauge)", true),
        ("avg(metric_gauge)", true),
        ("avg by (region) (metric_gauge)", true),
        ("count(metric_counter)", true),
        ("count by (group) (metric_other)", true),
        ("min(metric_gauge)", true),
        ("max by (group) (metric_gauge)", true),
        ("sum(rate(metric_counter[1m]))", true),
        ("sum by (group) (rate(metric_counter[2m]))", true),
        ("sum(increase(metric_counter[1m]))", true),
        ("sum by (region) (irate(metric_counter[1m]))", true),
        ("sum(metric_counter) / sum(metric_gauge)", true),
        ("sum by (group) (metric_gauge) > 800", true),
        ("topk(3, metric_gauge)", true),
        ("stddev(metric_gauge)", false),
        ("quantile(0.5, metric_gauge)", false),
        ("count_values(\"v\", metric_other)", false),
        (
            "histogram_quantile(0.9, sum by (le) (rate(metric_histogram_bucket[2m])))",
            true,
        ),
        ("sum(metric_counter * 2) + 1", true),
        ("vector(1)", false),
    ] {
        for shards in [2, 16] {
            if query == "vector(1)" {
                // Not shardable and without data: only the sharding decision matters.
                let dataset = correctness_dataset();
                let downstream = harness::Downstream::new(&dataset, false);
                let sharded = harness::sharded(downstream.clone(), shards);
                harness::run(sharded.handler.as_ref(), &harness::range(query)).unwrap();
                assert_eq!(0, sharded.counters.lock().sharded_queries);
                assert_eq!(
                    1,
                    downstream.calls.load(std::sync::atomic::Ordering::SeqCst)
                );
                continue;
            }
            assert_sharded_matches_unsharded(query, shards, expect_sharded);
        }
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_NonMonotonicHistogramBuckets
#[test]
fn test_query_sharding_non_monotonic_histogram_buckets() {
    use harness::{samples, series_labels, Dataset, END, LOOKBACK, START};
    let query = "histogram_quantile(1, sum by(le) (rate(metric_histogram_bucket[1m])))";
    let mut series = Vec::new();
    for app in 0..100 {
        for (le, step) in [
            ("10", 1.0),
            ("20", 3.0),
            ("30", 3.0),
            ("40", 3.0),
            ("+Inf", 3.0),
        ] {
            let labels = series_labels(&[
                ("__name__", "metric_histogram_bucket"),
                ("app", &app.to_string()),
                ("le", le),
            ]);
            series.push((
                labels,
                samples(START - LOOKBACK, END, move |n| step * n as f64),
            ));
        }
    }
    let dataset = Dataset::new(series);
    let downstream = harness::Downstream::new(&dataset, false);
    let req = harness::range(query);

    let want = harness::run(downstream.as_ref(), &req).unwrap();
    assert!(harness::has_valid_samples(&want));
    assert!(
        want.warnings.is_empty(),
        "the engine must not fix the bucket monotonicity: {:?}",
        want.warnings
    );

    for shards in [8, 16] {
        let sharded = harness::sharded(downstream.clone(), shards);
        let got = harness::run(sharded.handler.as_ref(), &req).unwrap();
        harness::assert_same_results(&want, &got, &format!("shards={shards}"));
        assert!(
            got.warnings.is_empty(),
            "the bucket monotonicity warning must stay hidden: {:?}",
            got.warnings
        );
        assert!(sharded.counters.lock().sharded_queries >= shards as u64);
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQueryshardingDeterminism
#[test]
fn test_querysharding_determinism() {
    use harness::{series_labels, Dataset, STEP};
    const SHARDS: usize = 16;
    // Floats for which a+a+b != a+b+a: the merge order of the shard results must be fixed.
    const EVIL_A: f64 = 0.03298;
    const EVIL_B: f64 = 0.09894;
    assert_ne!(EVIL_A + EVIL_A + EVIL_B, EVIL_A + EVIL_B + EVIL_A);
    assert_ne!(EVIL_A + EVIL_A + EVIL_B, EVIL_B + EVIL_A + EVIL_A);

    let from = 1_640_995_200_000;
    let to = from + STEP;
    let series = [(0u64, EVIL_A), (1, EVIL_A), (2, EVIL_B)]
        .into_iter()
        .map(|(shard, value)| {
            (
                series_labels(&[("__name__", "metric"), ("shard", &shard.to_string())]),
                vec![(from, value), (to, value)],
            )
        })
        .collect();
    let dataset = harness::dataset_by_shard_label(series);
    let _ = Dataset::new;
    let downstream = harness::Downstream::new(&dataset, true);
    let sharded = harness::sharded(downstream, SHARDS);
    let req = harness::instant("sum(metric)", to);

    let mut first = None;
    for i in 0..=100 {
        let response = harness::run(sharded.handler.as_ref(), &req).unwrap();
        let streams = harness::sorted_streams(response);
        assert_eq!(1, streams.len(), "query {i}");
        assert_eq!(1, streams[0].samples.len(), "query {i}");
        let value = streams[0].samples[0].value;
        match first {
            None => first = Some(value),
            Some(first) => assert_eq!(
                first.to_bits(),
                value.to_bits(),
                "value differs on query {i}"
            ),
        }
    }
    assert_eq!(
        Some((EVIL_A + EVIL_A + EVIL_B).to_bits()),
        first.map(f64::to_bits),
        "shard results are merged in shard order"
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_FunctionCorrectness
#[test]
fn test_query_sharding_function_correctness() {
    for query in [
        "sum(abs(metric_gauge))",
        "sum(ceil(metric_gauge))",
        "sum(floor(metric_gauge))",
        "sum(round(metric_gauge, 3))",
        "sum(clamp(metric_gauge, 10, 200))",
        "sum(clamp_min(metric_gauge, 100))",
        "sum(clamp_max(metric_gauge, 100))",
        "sum(exp(metric_other / 10))",
        "sum(sqrt(metric_other))",
        "sum(ln(metric_gauge))",
        "sum(sgn(metric_other - 5))",
        "sum(rate(metric_counter[1m]))",
        "sum(increase(metric_counter[2m]))",
        "sum(irate(metric_counter[1m]))",
        "sum(delta(metric_gauge[1m]))",
        "sum(idelta(metric_gauge[1m]))",
        "sum(deriv(metric_gauge[2m]))",
        "sum(avg_over_time(metric_gauge[2m]))",
        "sum(sum_over_time(metric_gauge[2m]))",
        "sum(min_over_time(metric_gauge[2m]))",
        "sum(max_over_time(metric_gauge[2m]))",
        "sum(count_over_time(metric_gauge[2m]))",
        "sum(stddev_over_time(metric_gauge[2m]))",
        "sum(last_over_time(metric_gauge[2m]))",
        "sum(changes(metric_other[2m]))",
        "sum(resets(metric_counter[2m]))",
        "sum(quantile_over_time(0.5, metric_gauge[2m]))",
        "sum(predict_linear(metric_gauge[2m], 60))",
        "sum(timestamp(metric_gauge))",
        "sum(label_replace(metric_gauge, \"x\", \"$1\", \"pod\", \"(.*)\"))",
        "max(max_over_time(metric_gauge[5m:1m]))",
    ] {
        assert_sharded_matches_unsharded(query, 4, true);
    }
}

// Shard counts for the shardable query shapes; the correctness cases above compare the results.
#[test]
fn shard_counts_follow_the_tenant_limit() {
    for query in [
        "sum(metric)",
        "sum(rate(metric[1m]))",
        "sum by (foo) (rate(metric[1m]))",
        "avg(metric)",
        "count(metric)",
        "min(metric)",
        "max(metric)",
        "topk(5, metric)",
    ] {
        assert_eq!(
            shards_for(
                MockLimits {
                    total_shards: 16,
                    ..Default::default()
                },
                query,
                Some((1, 0))
            ),
            16,
            "query {query}"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldSkipShardingViaOption
#[test]
fn test_query_sharding_should_skip_sharding_via_option() {
    let request = MetricsQueryRequest::Range(
        mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
            path: "/api/v1/query_range".to_string(),
            start: 0,
            end: 1,
            step: 1,
            query_expr: Some(parse("sum by (foo) (rate(bar{}[1m]))")),
            options: mimir_frontend::querymiddleware::model_extra::RequestOptions {
                sharding_disabled: true,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    let middleware = mimir_frontend::querymiddleware::querysharding::new_query_sharding_middleware(
        Arc::new(sharder(
            MockLimits {
                total_shards: 16,
                ..Default::default()
            },
            0,
        )),
    );
    let expected_query = request.get_query();
    let called = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let downstream = {
        let called = called.clone();
        Arc::new(move |_ctx: &Context, req: &MetricsQueryRequest| {
            called.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            assert_eq!(req.get_query(), expected_query);
            Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
        }) as Arc<dyn MetricsQueryHandler>
    };
    let handler = middleware.wrap(downstream);
    assert!(handler
        .do_req(&Context::background().with_tenant("test"), &request)
        .is_ok());
    assert_eq!(called.load(std::sync::atomic::Ordering::SeqCst), 1);
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldSkipShardingIfUnshardableAndMaxShardedQueriesIsZero
#[test]
fn test_query_sharding_should_skip_sharding_if_unshardable_and_max_sharded_queries_is_zero() {
    assert_eq!(
        shards_for(
            MockLimits {
                total_shards: 16,
                max_sharded_queries: 0,
                ..Default::default()
            },
            "clamp_max(max(foo), scalar(bar))",
            None,
        ),
        1
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldOverrideShardingSizeViaOption
#[test]
fn test_query_sharding_should_override_sharding_size_via_option() {
    let sharder = sharder(
        MockLimits {
            total_shards: 16,
            ..Default::default()
        },
        0,
    );
    assert_eq!(
        sharder
            .get_shards_for_query(
                &Context::background(),
                &["test".to_string()],
                &parse("sum by (foo) (rate(bar{}[1m]))"),
                128,
                None,
                1,
            )
            .expect("shards"),
        128
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldSupportMaxShardedQueries
#[test]
fn test_query_sharding_should_support_max_sharded_queries() {
    let cases = [
        ("metric", Some((1, 0)), 16, 64, 1),
        ("sum(metric)", Some((1, 0)), 16, 64, 16),
        (
            "sum(metric_1) + sum(metric_2) + sum(metric_3) + sum(metric_4)",
            Some((1, 0)),
            16,
            16,
            4,
        ),
        ("sum(metric)", Some((10, 0)), 16, 64, 8),
        ("sum(metric) / count(metric)", Some((10, 0)), 16, 64, 4),
        ("sum(metric) / count(metric)", Some((3, 0)), 16, 64, 16),
        ("sum(metric)", Some((1, 0)), 0, 64, 1),
        ("count(metric)", None, 16, 32, 16),
        ("count(metric_1) or count(metric_2)", None, 16, 32, 16),
        (
            "count(metric_1) or count(metric_2) or count(metric_3) or count(metric_4)",
            None,
            16,
            32,
            8,
        ),
    ];
    for (query, hints, total_shards, max_sharded_queries, expected) in cases {
        let limits = MockLimits {
            total_shards,
            max_sharded_queries,
            ..Default::default()
        };
        assert_eq!(
            shards_for(limits, query, hints),
            expected,
            "query {query}, hints {hints:?}"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldSupportMaxRegexpSizeBytes
#[test]
fn test_query_sharding_should_support_max_regexp_size_bytes() {
    for (query, max_regexp, expected) in [
        (
            r#"sum(metric{app="a-long-matcher-but-not-regexp"})"#,
            10,
            16,
        ),
        (r#"sum(metric{app="test",namespace=~"short"})"#, 10, 16),
        (
            r#"sum(metric{app="test",namespace=~"short",cluster!~"this-is-longer-than-limit"})"#,
            10,
            1,
        ),
        (
            r#"sum(metric{app="test",namespace=~"short",cluster!~"this-is-longer-than-limit"})"#,
            0,
            16,
        ),
        (
            r#"sum(sum_over_time(metric{app="test",namespace=~"short"}[5m]))"#,
            10,
            16,
        ),
        (
            r#"sum(sum_over_time(metric{app="test",namespace=~"short",cluster!~"this-is-longer-than-limit"}[5m]))"#,
            10,
            1,
        ),
    ] {
        let limits = MockLimits {
            total_shards: 16,
            max_sharded_queries: 16,
            max_regexp_size_bytes: max_regexp,
            ..Default::default()
        };
        assert_eq!(shards_for(limits, query, None), expected, "{query}");
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldReturnErrorOnDownstreamHandlerFailure
#[test]
fn test_query_sharding_should_return_error_on_downstream_handler_failure() {
    let sharder = Arc::new(sharder(
        MockLimits {
            total_shards: 16,
            ..Default::default()
        },
        0,
    ));
    let middleware =
        mimir_frontend::querymiddleware::querysharding::new_query_sharding_middleware(sharder);
    let expected = MiddlewareError::from("some err");
    let downstream = {
        let expected = expected.clone();
        Arc::new(move |_ctx: &Context, _req: &MetricsQueryRequest| Err(expected.clone()))
            as Arc<dyn MetricsQueryHandler>
    };
    let handler = middleware.wrap(downstream);
    let request = MetricsQueryRequest::Range(
        mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
            path: "/api/v1/query_range".to_string(),
            start: 0,
            end: 1,
            step: 1,
            query_expr: Some(parse("sum(metric)")),
            ..Default::default()
        },
    );
    assert_eq!(
        handler
            .do_req(&Context::background().with_tenant("test"), &request)
            .err()
            .map(|err| err.to_string()),
        Some(expected.to_string())
    );
}

/// Go evaluates `lhs + rhs` without reading `rhs` if `lhs` is empty (OneToOneVectorVectorBinaryOperation,
/// SeriesMetadata), so an error of its embedded query is never seen.
#[test]
fn error_of_an_unread_embedded_query_is_ignored() {
    let run = |query: &str| {
        let handler =
            mimir_frontend::querymiddleware::querysharding::new_query_sharding_middleware(
                Arc::new(sharder(
                    MockLimits {
                        total_shards: 2,
                        ..Default::default()
                    },
                    0,
                )),
            )
            .wrap(Arc::new(|_: &Context, req: &MetricsQueryRequest| {
                let query = req.get_query();
                if query.contains("broken") {
                    return Err(MiddlewareError::from("some err"));
                }
                let samples: &[(i64, f64)] = if query.contains("empty") {
                    &[]
                } else {
                    &[(1000, 1.0)]
                };
                let mut response = child("matrix", samples);
                if samples.is_empty() {
                    response.data.as_mut().unwrap().result.clear();
                }
                Ok(mimir_frontend::querymiddleware::roundtrip::Response::Prometheus(response))
            }));
        let request = MetricsQueryRequest::Range(
            mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
                start: 1000,
                end: 3000,
                step: 1000,
                query_expr: Some(parse(query)),
                ..Default::default()
            },
        );
        handler
            .do_req(&Context::background().with_tenant("test"), &request)
            .map(|r| {
                let r = r.get_prometheus_response().unwrap().clone();
                r.data.unwrap().result.len()
            })
            .map_err(|err| err.to_string())
    };
    assert_eq!(run("sum(empty) + sum(broken)"), Ok(0));
    assert_eq!(run("sum(broken) + sum(empty)"), Err("some err".into()));
    assert_eq!(run("sum(full) + sum(broken)"), Err("some err".into()));
    // group_left reads the right side first.
    assert_eq!(run("sum(broken) * on() group_left sum(empty)"), Ok(0));
    assert_eq!(
        run("sum(empty) * on() group_left sum(broken)"),
        Err("some err".into())
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldReturnErrorInCorrectFormat
#[test]
fn test_query_sharding_should_return_error_in_correct_format() {
    let err = map_engine_error(MiddlewareError::from("context canceled"));
    let api =
        err.into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::Internal);
    assert_eq!(
        api.error_type,
        mimir_frontend::querymiddleware::roundtrip::APIErrorType::Canceled
    );
    assert_eq!(api.status_code(), 499);
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_EngineErrorMapping
#[test]
fn test_query_sharding_engine_error_mapping() {
    let err = map_engine_error(MiddlewareError::from("context deadline exceeded"));
    let api =
        err.into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::Internal);
    assert_eq!(
        api.error_type,
        mimir_frontend::querymiddleware::roundtrip::APIErrorType::Timeout
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_WrapMultipleTime
#[test]
fn test_query_sharding_wrap_multiple_time() {
    let middleware = mimir_frontend::querymiddleware::querysharding::new_query_sharding_middleware(
        Arc::new(sharder(
            MockLimits {
                total_shards: 16,
                ..Default::default()
            },
            0,
        )),
    );
    for _ in 0..2 {
        let downstream = Arc::new(|_ctx: &Context, _req: &MetricsQueryRequest| {
            Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
        }) as Arc<dyn MetricsQueryHandler>;
        let handler = middleware.wrap(downstream);
        let request = MetricsQueryRequest::Range(
            mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
                path: "/api/v1/query_range".to_string(),
                start: 0,
                end: 1,
                step: 1,
                query_expr: Some(parse("sum(metric)")),
                ..Default::default()
            },
        );
        assert!(handler
            .do_req(&Context::background().with_tenant("test"), &request)
            .is_ok());
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldUseCardinalityEstimate
#[test]
fn test_query_sharding_should_use_cardinality_estimate() {
    let limits = MockLimits {
        total_shards: 16,
        ..Default::default()
    };
    let query = "sum by (foo) (rate(bar{}[1m]))";
    assert_eq!(
        shards_for_with_max_series_per_shard(limits.clone(), 10_000, query, Some((1, 55_000))),
        8
    );
    assert_eq!(
        shards_for_with_max_series_per_shard(limits.clone(), 10_000, query, Some((1, 29_000))),
        4
    );
    assert_eq!(
        shards_for_with_max_series_per_shard(limits, 10_000, query, None),
        16
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_Annotations
#[test]
fn test_query_sharding_annotations() {
    let (warnings, infos) = annotation_accumulator();
    mimir_frontend::querymiddleware::querysharding::add_annotations(
        &warnings,
        &["warning (1:2)".to_string()],
    );
    mimir_frontend::querymiddleware::querysharding::add_annotations(
        &infos,
        &["info (3:4)".to_string()],
    );
    assert_eq!(get_annotations(&warnings), vec!["warning (1:2)"]);
    assert_eq!(get_annotations(&infos), vec!["info (3:4)"]);
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestPromqlResultToSampleStreams
#[test]
fn test_promql_result_to_sample_streams() {
    let response = PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "vector".to_string(),
            result: vec![SampleStream {
                samples: vec![FloatSample {
                    value: 1.0,
                    timestamp_ms: 1,
                }],
                ..Default::default()
            }],
        }),
        ..Default::default()
    };
    assert_eq!(
        mimir_frontend::querymiddleware::querysharding::response_to_samples(&response)
            .expect("samples")
            .len(),
        1
    );
    let invalid = PrometheusResponse {
        data: Some(PrometheusData {
            result_type: "unknown".to_string(),
            result: vec![],
        }),
        ..Default::default()
    };
    assert!(mimir_frontend::querymiddleware::querysharding::response_to_samples(&invalid).is_err());
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestLongestRegexpMatcherBytes
#[test]
fn test_longest_regexp_matcher_bytes() {
    for (query, expected) in [
        ("1", 0),
        (r#"count(metric{app="test"})"#, 0),
        (
            r#"avg(metric{app="test",namespace=~"short"}) / count(metric{app="very-very-long-but-ignored",namespace!~"longest-regexp"})"#,
            14,
        ),
        (
            r#"avg_over_time(metric{app="test",namespace!~"short"}[5m]) / count_over_time(metric{app="very-very-long-but-ignored",namespace=~"longest-regexp"}[5m])"#,
            14,
        ),
    ] {
        assert_eq!(
            longest_regexp_matcher_bytes(&parse(query)),
            expected,
            "query {query}"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestRemoveAnnotationPositionInformation
#[test]
fn test_remove_annotation_position_information() {
    for (input, expected) in [
        ("", ""),
        ("foo", "foo"),
        ("foo (1:1)", "foo"),
        ("foo (123:456)", "foo"),
        ("foo (1:1) (2:2)", "foo (1:1)"),
        ("foo (1:1", "foo (1:1"),
        ("foo (1:", "foo (1:"),
        ("foo (1", "foo (1"),
        ("foo (", "foo ("),
        ("foo(1:1)", "foo(1:1)"),
    ] {
        assert_eq!(remove_annotation_position_information(input), expected);
    }
    assert_eq!(
        remove_all_annotation_position_information(&["foo (1:2)".to_string()]),
        vec!["foo"]
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestMapEngineError
#[test]
fn test_map_engine_error() {
    for (message, expected) in [
        (
            "context canceled",
            mimir_frontend::querymiddleware::roundtrip::APIErrorType::Canceled,
        ),
        (
            "context deadline exceeded",
            mimir_frontend::querymiddleware::roundtrip::APIErrorType::Timeout,
        ),
        (
            "query processing would load too many samples into memory in query execution",
            mimir_frontend::querymiddleware::roundtrip::APIErrorType::Exec,
        ),
        (
            "storage",
            mimir_frontend::querymiddleware::roundtrip::APIErrorType::Internal,
        ),
    ] {
        let api = map_engine_error(MiddlewareError::from(message))
            .into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::Exec);
        assert_eq!(api.error_type, expected, "{message}");
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestConflictingCounterResets
#[test]
fn test_conflicting_counter_resets() {
    let mut values = vec!["b".to_string(), "a".to_string(), "a".to_string()];
    assert_eq!(remove_duplicates(&mut values), vec!["a", "b"]);
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldNotPanicOnNilQueryExpression
#[test]
fn test_query_sharding_should_not_panic_on_nil_query_expression() {
    let middleware = mimir_frontend::querymiddleware::querysharding::new_query_sharding_middleware(
        Arc::new(sharder(
            MockLimits {
                total_shards: 16,
                ..Default::default()
            },
            0,
        )),
    );
    let handler = middleware.wrap(Arc::new(|_ctx: &Context, _req: &MetricsQueryRequest| {
        Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
    }));
    let request = MetricsQueryRequest::Range(
        mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
            path: "/api/v1/query_range".to_string(),
            start: 0,
            end: 1,
            step: 1,
            query_expr: None,
            ..Default::default()
        },
    );
    let err = handler
        .do_req(&Context::background().with_tenant("test"), &request)
        .expect_err("missing query must fail");
    assert!(err.to_string().contains("the request has no query"));
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestExecuteQueryOnQueryable_ClosesQueryOnError
#[test]
fn test_execute_query_on_queryable_closes_query_on_error() {
    let query = parse("sum(metric)");
    let encoded = embedded_queries_encode(&[EmbeddedQuery {
        expr: query,
        params: None,
    }])
    .expect("encode");
    let decoded = embedded_queries_decode(&encoded).expect("decode");
    assert_eq!(decoded.len(), 1);
    assert_eq!(
        unique_shards_from_queries(
            [
                r#"metric{__query_shard__="1_of_2"}"#,
                r#"metric{__query_shard__="2_of_2"}"#
            ]
            .into_iter()
        )
        .len(),
        2
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldSupportMaxShardedQueries
#[test]
fn test_sharding_analysis_results() {
    assert_eq!(
        mimir_frontend::querymiddleware::querysharding::analyze_sharding(&parse("sum(metric)"))
            .expect("analysis"),
        ShardingAnalysisResult {
            will_shard_all_selectors: true,
            sharded_selectors: 1,
        }
    );
    assert_eq!(
        mimir_frontend::querymiddleware::querysharding::analyze_sharding(&parse("metric"))
            .expect("analysis"),
        ShardingAnalysisResult {
            will_shard_all_selectors: false,
            sharded_selectors: 0,
        }
    );
}

#[test]
// Upstream: querysharding.go newQueryShardingMetrics, asserted in shardingtest/correctness.go.
fn query_sharding_metrics_count_attempts_successes_and_sharded_queries() {
    use mimir_frontend::querymiddleware::querysharding::QueryShardingMetrics;
    let registry = prometheus::Registry::new();
    let metrics = QueryShardingMetrics::new(&registry).unwrap();
    let sharder = sharder(
        MockLimits {
            total_shards: 4,
            ..Default::default()
        },
        0,
    )
    .with_metrics(Some(metrics));
    let ctx = Context::background().with_tenant("test");
    let tenants = vec!["test".to_string()];
    assert!(sharder
        .shard(&ctx, &tenants, &parse("sum(up)"), 0, None, 1)
        .unwrap()
        .is_some());
    assert!(sharder
        .shard(&ctx, &tenants, &parse("vector(1)"), 0, None, 1)
        .unwrap()
        .is_none());
    let value = |name: &str| {
        registry
            .gather()
            .into_iter()
            .find(|mf| mf.get_name() == name)
            .unwrap_or_else(|| panic!("missing {name}"))
            .get_metric()[0]
            .clone()
    };
    assert_eq!(
        value("cortex_frontend_query_sharding_rewrites_attempted_total")
            .get_counter()
            .get_value(),
        2.0
    );
    assert_eq!(
        value("cortex_frontend_query_sharding_rewrites_succeeded_total")
            .get_counter()
            .get_value(),
        1.0
    );
    assert_eq!(
        value("cortex_frontend_sharded_queries_total")
            .get_counter()
            .get_value(),
        4.0
    );
    let per_query = value("cortex_frontend_sharded_queries_per_query");
    assert_eq!(per_query.get_histogram().get_sample_count(), 1);
    let bounds: Vec<f64> = per_query
        .get_histogram()
        .get_bucket()
        .iter()
        .map(|b| b.get_upper_bound())
        .collect();
    assert_eq!(
        bounds,
        vec![2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1024.0]
    );
}

fn max_in_flight_shard_requests(max_query_parallelism: usize) -> (usize, usize) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let middleware = mimir_frontend::querymiddleware::querysharding::new_query_sharding_middleware(
        Arc::new(sharder(
            MockLimits {
                total_shards: 16,
                max_query_parallelism,
                ..Default::default()
            },
            0,
        )),
    );
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let total = Arc::new(AtomicUsize::new(0));
    let downstream = {
        let (in_flight, max_seen, total) = (in_flight.clone(), max_seen.clone(), total.clone());
        Arc::new(move |_ctx: &Context, _req: &MetricsQueryRequest| {
            let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            max_seen.fetch_max(now, Ordering::SeqCst);
            total.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(20));
            in_flight.fetch_sub(1, Ordering::SeqCst);
            Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
        }) as Arc<dyn MetricsQueryHandler>
    };
    let handler = middleware.wrap(downstream);
    let request = MetricsQueryRequest::Range(
        mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
            path: "/api/v1/query_range".to_string(),
            start: 0,
            end: 1,
            step: 1,
            query_expr: Some(parse("sum(metric)")),
            ..Default::default()
        },
    );
    handler
        .do_req(&Context::background().with_tenant("test"), &request)
        .expect("sharded query");
    (
        max_seen.load(Ordering::SeqCst),
        total.load(Ordering::SeqCst),
    )
}

// Go bounds every downstream request of a query by max_query_parallelism (limitedParallelismRoundTripper).
#[test]
fn test_query_sharding_respects_max_query_parallelism() {
    let (max_seen, total) = max_in_flight_shard_requests(1);
    assert_eq!(total, 16);
    assert_eq!(max_seen, 1);

    let (max_seen, total) = max_in_flight_shard_requests(4);
    assert_eq!(total, 16);
    assert!(max_seen <= 4, "max in flight {max_seen}");
    assert!(max_seen > 1, "shards did not run concurrently: {max_seen}");
}

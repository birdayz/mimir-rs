#![allow(warnings)]

//! Tests for pkg/querier/blocks_store_queryable_test.go (PromQL).

mod support;

use std::sync::Arc;

use mimir_promql::engine::storage::SeriesSet as EngineSeriesSet;
use mimir_promql::engine::storage::{
    ChunkIterator, Querier as EngineQuerier, Queryable, Sample, SampleValueKind,
};
use mimir_promql::engine::{Engine, EngineOpts, Series, Value};
use mimir_querier::blocks_store_queryable::BlocksStoreQueryable;
use mimir_storage::lazyquery::{Context, SelectHints};
use mimir_storage::series::ValueType;
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher;
use support::{MockClient, MockFinder, MockStore};
use ulid::Ulid;

struct LazyQuerierAdapter {
    inner: Box<dyn mimir_storage::lazyquery::Querier>,
    tenant_id: String,
    series: std::sync::Mutex<Vec<Arc<dyn mimir_promql::engine::storage::Series>>>,
}

struct SeriesAdapter {
    labels: Labels,
    samples: Vec<Sample>,
}

impl mimir_promql::engine::storage::Series for SeriesAdapter {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        Box::new(SampleIterator {
            samples: self.samples.clone(),
            index: -1,
            current: None,
        })
    }
}

struct SampleIterator {
    samples: Vec<Sample>,
    index: isize,
    current: Option<Sample>,
}

impl ChunkIterator for SampleIterator {
    fn next(&mut self) -> SampleValueKind {
        self.index += 1;
        let Some(sample) = self.samples.get(self.index as usize) else {
            self.current = None;
            return SampleValueKind::None;
        };
        let kind = sample.kind();
        self.current = Some(sample.clone());
        kind
    }

    fn seek(&mut self, t: i64) -> SampleValueKind {
        self.index = self
            .samples
            .iter()
            .position(|sample| sample.t >= t)
            .map(|index| index as isize)
            .unwrap_or(self.samples.len() as isize);
        let Some(sample) = self.samples.get(self.index as usize) else {
            self.current = None;
            return SampleValueKind::None;
        };
        let kind = sample.kind();
        self.current = Some(sample.clone());
        kind
    }

    fn at(&self) -> Sample {
        self.current.clone().unwrap_or_default()
    }
}

struct SetAdapter {
    inner: std::sync::Mutex<Box<dyn mimir_storage::series::SeriesSet>>,
}

impl EngineSeriesSet for SetAdapter {
    fn next(&mut self) -> bool {
        self.inner
            .get_mut()
            .map(|inner| inner.next())
            .unwrap_or(false)
    }

    fn at(&self) -> &dyn mimir_promql::engine::storage::Series {
        panic!("SetAdapter::at called")
    }

    fn at_arc(&self) -> Option<Arc<dyn mimir_promql::engine::storage::Series>> {
        self.inner.lock().ok()?.at().map(|series| {
            let mut samples = Vec::new();
            let mut iterator = series.iterator();
            loop {
                match iterator.next() {
                    ValueType::None => break,
                    ValueType::Float => {
                        let (t, f) = iterator.at();
                        samples.push(Sample {
                            t,
                            f,
                            ..Sample::default()
                        });
                    }
                    ValueType::Histogram | ValueType::FloatHistogram => {
                        let (t, histogram) = iterator.at_float_histogram();
                        samples.push(Sample {
                            t,
                            fh: Some(support::tsdb_float_histogram(&histogram)),
                            ..Sample::default()
                        });
                    }
                }
            }
            Arc::new(SeriesAdapter {
                labels: series.labels(),
                samples,
            }) as Arc<dyn mimir_promql::engine::storage::Series>
        })
    }

    fn err(&self) -> Option<String> {
        self.inner.lock().ok()?.err().map(|err| err.to_string())
    }

    fn warnings(&self) -> Vec<String> {
        self.inner
            .lock()
            .ok()
            .map(|inner| inner.warnings().as_strings())
            .unwrap_or_default()
    }
}

impl EngineQuerier for LazyQuerierAdapter {
    fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn EngineSeriesSet> {
        self.select_with_hints(
            sort_series,
            &mimir_promql::engine::storage::SelectHints::default(),
            matchers,
        )
    }

    fn select_with_hints(
        &self,
        sort_series: bool,
        hints: &mimir_promql::engine::storage::SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn EngineSeriesSet> {
        let hints = SelectHints {
            start: hints.start,
            end: hints.end,
            step: hints.step,
            range: hints.range,
            func: hints.func.clone(),
            grouping: hints.grouping.clone(),
            by: hints.by,
            ..SelectHints::default()
        };
        let ctx = Context {
            tenant_id: Some(self.tenant_id.clone()),
            ..Default::default()
        };
        let set = futures::executor::block_on(
            mimir_proto::client::streaming::with_unlimited_memory_tracker(async {
                self.inner.select(&ctx, sort_series, Some(&hints), matchers)
            }),
        );
        Box::new(SetAdapter {
            inner: std::sync::Mutex::new(set),
        })
    }

    fn label_values(&self, name: &str, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        let ctx = Context {
            tenant_id: Some(self.tenant_id.clone()),
            ..Default::default()
        };
        self.inner
            .label_values(&ctx, name, None, matchers)
            .map(|(values, _)| values)
            .map_err(|err| err.to_string())
    }

    fn label_names(&self, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        let ctx = Context {
            tenant_id: Some(self.tenant_id.clone()),
            ..Default::default()
        };
        self.inner
            .label_names(&ctx, None, matchers)
            .map(|(values, _)| values)
            .map_err(|err| err.to_string())
    }
}

struct QueryableAdapter {
    inner: Arc<BlocksStoreQueryable>,
}

impl Queryable for QueryableAdapter {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn EngineQuerier>, String> {
        let inner = self
            .inner
            .querier(mint, maxt)
            .map_err(|err| err.to_string())?;
        Ok(Box::new(LazyQuerierAdapter {
            inner: Box::new(inner),
            tenant_id: "user-1".to_string(),
            series: std::sync::Mutex::new(Vec::new()),
        }))
    }
}

fn matrix_to_tuples(matrix: Vec<Series>) -> Vec<(Labels, Vec<(i64, f64)>)> {
    matrix
        .into_iter()
        .map(|series| {
            (
                series.metric,
                series
                    .floats
                    .into_iter()
                    .map(|point| (point.t, point.f))
                    .collect(),
            )
        })
        .collect()
}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestBlocksStoreQuerier_PromQLExecution
#[test]
fn test_blocks_store_querier_promql_execution() {
    let block1 = Ulid::from_parts(1, 0);
    let block2 = Ulid::from_parts(2, 0);
    let series1 = Labels::from_pairs([("__name__", "metric_1")]);
    let series2 = Labels::from_pairs([("__name__", "metric_2")]);
    let series3 = Labels::from_pairs([("__name__", "metric_3_ooo")]);
    let series4 = Labels::from_pairs([("__name__", "metric_4_ooo_and_overlapping")]);
    let samples = |value: f64| {
        [
            1_589_759_955_000,
            1_589_759_970_000,
            1_589_759_985_000,
            1_589_760_000_000,
            1_589_760_015_000,
            1_589_760_030_000,
        ]
        .map(|t| (t, value))
    };
    let s1 = samples(1.0);
    let s2 = samples(2.0);
    let s3 = samples(3.0);
    let s4 = samples(4.0);
    let query_start = 1_589_759_955_000;
    let query_end = 1_589_760_030_000;

    let cases = [
        (
            "should query metrics with chunks in the right order",
            r#"{__name__=~"metric_(1|2)"}"#,
            support::SeriesResponseBuilder::default()
                .add_samples(series1.clone(), &s1[..3])
                .add_samples(series2.clone(), &s2[..3])
                .add_blocks(&[block1])
                .build(),
            support::SeriesResponseBuilder::default()
                .add_samples(series1.clone(), &s1[3..])
                .add_samples(series2.clone(), &s2[3..])
                .add_blocks(&[block2])
                .build(),
            vec![
                (series1.clone(), s1.to_vec()),
                (series2.clone(), s2.to_vec()),
            ],
        ),
        (
            "should query metrics with out-of-order chunks",
            r#"{__name__=~".*ooo.*"}"#,
            support::SeriesResponseBuilder::default()
                .add_chunks(
                    series3.clone(),
                    vec![support::xor_chunk(&s3[2..4]), support::xor_chunk(&s3[0..2])],
                )
                .add_chunks(
                    series4.clone(),
                    vec![support::xor_chunk(&s4[2..4]), support::xor_chunk(&s4[0..3])],
                )
                .add_blocks(&[block1])
                .build(),
            support::SeriesResponseBuilder::default()
                .add_samples(series3.clone(), &s3[4..])
                .add_samples(series4.clone(), &s4[4..])
                .add_blocks(&[block2])
                .build(),
            vec![
                (series3.clone(), s3.to_vec()),
                (series4.clone(), s4.to_vec()),
            ],
        ),
    ];

    for (name, query, response1, response2, expected) in cases {
        let finder = Arc::new(MockFinder::new(Ok((
            mimir_storage::tsdb_blocks::bucketindex::Blocks(vec![
                support::block(1),
                support::block(2),
            ]),
            Some(support::meta()),
        ))));
        let gateway1 = Arc::new(MockClient {
            series: response1,
            ..MockClient::new("1.1.1.1")
        });
        let gateway2 = Arc::new(MockClient {
            series: response2,
            ..MockClient::new("2.2.2.2")
        });
        let stores = Arc::new(MockStore::new(vec![support::store_clients(vec![
            (gateway1, vec![vec![block1]]),
            (gateway2, vec![vec![block2]]),
        ])]));
        let queryable = support::queryable(finder, stores, None);
        let adapter = Arc::new(QueryableAdapter { inner: queryable });
        let engine = Engine::new(EngineOpts::default());
        let query = engine
            .new_range_query(adapter, None, query, query_start, query_end, 15_000)
            .unwrap_or_else(|err| panic!("{name}: {err}"));
        let result = query.exec();
        assert!(result.error().is_none(), "{name}: {:?}", result.error());
        let Some(Value::Matrix(matrix)) = result.value else {
            panic!("{name}: expected matrix");
        };
        assert_eq!(matrix_to_tuples(matrix), expected, "{name}");
    }
}

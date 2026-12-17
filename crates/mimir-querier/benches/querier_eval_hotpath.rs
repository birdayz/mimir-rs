//! Release-only hot-path benchmark for the querier's streaming PromQL path.
//!
//! Run on the VM with:
//!   CARGO_TARGET_DIR=/workspace/mimir-rs/target cargo bench --locked --release --bench querier_eval_hotpath

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use mimir_querier::batch::{new_chunk_merge_iterator_owned, ChunkSlice};
use mimir_querier::blocks_store_queryable::ChainedSeries;
use mimir_querier::dispatcher::LazyStorageSeriesIterator;
use mimir_storage::chunk::{new_for_encoding, Encoding, SamplePair};
use mimir_storage::series::{Series, SeriesIterator};
use mimir_streamingpromql::operators::selectors::{
    Storage, StorageQuerier, StorageSeries, StorageSeriesIterator, StorageSeriesSet,
    ValueType as SvType,
};
use mimir_streamingpromql::{Engine, EngineOptions, QueryLimits};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher;

const SERIES: usize = 5_000;
const LABEL_COUNT: usize = 10;
const SAMPLES: usize = 120;
const STEP_MS: i64 = 15_000;
const RANGE_MS: i64 = 5 * 60 * 1000;
const QUERY_STEPS: i64 = 60;
const BASE_MS: i64 = 1_700_000_000_000;

fn labels_for(i: usize) -> Labels {
    let instance = format!("10.42.{}.{}:9100", (i >> 8) & 0xff, i & 0xff);
    let pod = format!("http-{i:05}-7d9f8c6b5-x2k4p");
    let node = format!("ip-10-42-{}-{}.ec2.internal", (i >> 8) & 0xff, i & 0xff);
    let pairs = [
        ("__name__", "http_requests_total"),
        ("cluster", "prod-us-east-1"),
        ("container", "http"),
        ("instance", instance.as_str()),
        (
            "job",
            if i.is_multiple_of(2) {
                "api"
            } else {
                "gateway"
            },
        ),
        (
            "namespace",
            ["checkout", "search", "identity", "billing"][i % 4],
        ),
        ("node", node.as_str()),
        ("pod", pod.as_str()),
        ("region", ["us-east-1", "us-east-2", "us-west-2"][i % 3]),
        ("version", ["v1.8.2", "v1.8.3", "v1.9.0"][i % 3]),
    ];
    debug_assert_eq!(pairs.len(), LABEL_COUNT);
    Labels::from_pairs(pairs)
}

fn chunk(series_idx: usize, source_idx: usize, offset: i64) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusXorChunk).expect("xor chunk");
    let from = BASE_MS + offset;
    let through = from + (SAMPLES as i64 - 1) * STEP_MS;
    let mut value = 1_000.0 + series_idx as f64 * 17.0 + source_idx as f64 * 0.25;
    for sample in 0..SAMPLES {
        let t = from + sample as i64 * STEP_MS;
        value += 3.0 + (sample % 9) as f64 * 0.5 + (series_idx % 13) as f64 * 0.125;
        data.add(SamplePair {
            timestamp: t,
            value,
        })
        .expect("append xor sample");
    }
    ChunkSlice::new(from, through, data)
}

fn source(series_idx: usize, source_idx: usize) -> Arc<dyn Series> {
    struct XorSource {
        labels: Labels,
        chunks: Vec<ChunkSlice>,
    }
    impl Series for XorSource {
        fn labels(&self) -> Labels {
            self.labels.clone()
        }
        fn iterator(&self) -> Box<dyn SeriesIterator> {
            new_chunk_merge_iterator_owned(self.labels.clone(), self.chunks.clone())
        }
    }
    let chunks = if source_idx == 0 {
        vec![chunk(series_idx, source_idx, 0)]
    } else {
        vec![chunk(series_idx, source_idx, -(RANGE_MS / 2))]
    };
    Arc::new(XorSource {
        labels: labels_for(series_idx),
        chunks,
    })
}

fn chained(series_idx: usize, sources: usize) -> Arc<dyn Series> {
    let labels = labels_for(series_idx);
    let sources = (0..sources)
        .map(|source_idx| source(series_idx, source_idx))
        .collect();
    Arc::new(ChainedSeries::new(labels, sources))
}

struct BenchStorage {
    series: Vec<Arc<dyn StorageSeries>>,
}

impl Storage for BenchStorage {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn StorageQuerier>, mimir_streamingpromql::types::Error> {
        Ok(Box::new(BenchQuerier {
            series: self.series.clone(),
            index: None,
        }))
    }
}

struct BenchQuerier {
    series: Vec<Arc<dyn StorageSeries>>,
    index: Option<usize>,
}

impl StorageQuerier for BenchQuerier {
    fn select(
        &mut self,
        _hints: &mimir_streamingpromql::operators::selectors::SelectHints,
        matchers: &[LabelMatcher],
    ) -> Result<Box<dyn StorageSeriesSet>, mimir_streamingpromql::types::Error> {
        Ok(Box::new(BenchSeriesSet {
            series: self
                .series
                .iter()
                .filter(|series| {
                    matchers
                        .iter()
                        .all(|m| m.matches(series.labels().get(&m.name)))
                })
                .cloned()
                .collect(),
            index: self.index.take(),
        }))
    }
}

struct BenchSeriesSet {
    series: Vec<Arc<dyn StorageSeries>>,
    index: Option<usize>,
}

impl StorageSeriesSet for BenchSeriesSet {
    fn next(&mut self) -> bool {
        let next = self.index.map_or(0, |i| i + 1);
        if next >= self.series.len() {
            self.index = Some(next);
            return false;
        }
        self.index = Some(next);
        true
    }

    fn at(&self) -> Option<Arc<dyn StorageSeries>> {
        self.index.and_then(|i| self.series.get(i).cloned())
    }
}

fn storage_series(series_count: usize, sources: usize) -> Arc<dyn Storage> {
    let series = (0..series_count)
        .map(|i| {
            let inner = chained(i, sources);
            Arc::new(LazyStorageSeriesAdapter {
                labels: inner.labels(),
                inner,
            }) as Arc<dyn StorageSeries>
        })
        .collect();
    Arc::new(BenchStorage { series })
}

struct LazyStorageSeriesAdapter {
    labels: Labels,
    inner: Arc<dyn Series>,
}

impl StorageSeries for LazyStorageSeriesAdapter {
    fn labels(&self) -> &Labels {
        &self.labels
    }
    fn samples(&self) -> &[mimir_streamingpromql::operators::selectors::StorageSample] {
        &[]
    }
    fn lazy_iterator(&self) -> Option<Box<dyn StorageSeriesIterator>> {
        Some(Box::new(LazyStorageSeriesIterator::new_for_bench(
            self.inner.iterator(),
        )))
    }
}

fn eval_engine(engine: &Engine, storage: Arc<dyn Storage>, expr: &str) -> u64 {
    let start = BASE_MS + RANGE_MS / 2;
    let end = start + (QUERY_STEPS - 1) * STEP_MS;
    let mut query = engine
        .new_range_query(storage, expr, start, end, STEP_MS)
        .expect("range query");
    let result = query.exec();
    query.close();
    assert!(result.is_success(), "query failed: {:?}", result.error);
    let value = &result.value;
    let mut checksum = 0u64;
    match value {
        mimir_streamingpromql::Value::Matrix(series) => {
            checksum = checksum.wrapping_add(series.len() as u64);
            for s in series {
                checksum = checksum.wrapping_add(s.floats.len() as u64);
                for p in &s.floats {
                    checksum = checksum.wrapping_add((p.t as u64) ^ p.f.to_bits());
                }
            }
        }
        mimir_streamingpromql::Value::Vector(samples) => {
            checksum = checksum.wrapping_add(samples.len() as u64);
            for p in samples {
                checksum = checksum.wrapping_add((p.t as u64) ^ p.f.to_bits());
            }
        }
        other => panic!("unexpected query result: {other:?}"),
    }
    assert!(checksum != 0, "empty query result");
    checksum
}

fn raw_batch_sum(iter: &mut dyn StorageSeriesIterator) -> u64 {
    let mut buf = [(0_i64, 0.0_f64); 12];
    let mut checksum = 0u64;
    loop {
        let (n, vt) = iter.next_float_batch(&mut buf, i64::MAX);
        for &(t, v) in &buf[..n] {
            checksum = checksum.wrapping_add((t as u64) ^ v.to_bits());
        }
        if vt != SvType::Float {
            break;
        }
        if n == 0 {
            break;
        }
    }
    checksum
}

fn measure(name: &str, items: usize, mut one: impl FnMut() -> u64) {
    for _ in 0..2 {
        black_box(one());
    }
    let mut runs = [0.0f64; 7];
    for run in &mut runs {
        let start = Instant::now();
        black_box(one());
        *run = start.elapsed().as_secs_f64() * 1000.0;
    }
    runs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let median_ms = runs[runs.len() / 2];
    let ns_per_item = median_ms * 1e6 / items as f64;
    let throughput = items as f64 / (median_ms / 1000.0);
    println!(
        "BENCH {name} median_ms={median_ms:.6} ns_per_item={ns_per_item:.3} throughput={throughput:.3}"
    );
}

fn main() {
    let one_src = storage_series(SERIES, 1);
    let two_src = storage_series(SERIES, 2);
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).expect("engine");
    measure(
        "querier_eval_sum_rate_by_region_job",
        (QUERY_STEPS as usize) * 2,
        || {
            let a = eval_engine(
                &engine,
                Arc::clone(&one_src),
                "sum by (region, job) (rate(http_requests_total[5m]))",
            );
            let b = eval_engine(
                &engine,
                Arc::clone(&two_src),
                "sum by (region, job) (rate(http_requests_total[5m]))",
            );
            a ^ b
        },
    );
    measure("querier_eval_topk_increase", QUERY_STEPS as usize, || {
        eval_engine(
            &engine,
            Arc::clone(&two_src),
            "topk(10, sum by (pod) (increase(http_requests_total[5m])))",
        )
    });

    let raw_one: Vec<Arc<dyn Series>> = (0..SERIES).map(|i| source(i, 0)).collect();
    measure("querier_iter_1src_xor_batch", SERIES, || {
        let mut checksum = 0u64;
        for series in &raw_one {
            let mut iter = LazyStorageSeriesIterator::new_for_bench(series.iterator());
            checksum = checksum.wrapping_add(raw_batch_sum(&mut iter));
        }
        checksum
    });

    let raw_three: Vec<Arc<dyn Series>> = (0..SERIES / 2).map(|i| chained(i, 3)).collect();
    measure("querier_iter_3src_chained_xor", SERIES / 2, || {
        let mut checksum = 0u64;
        for series in &raw_three {
            let mut iter = LazyStorageSeriesIterator::new_for_bench(series.iterator());
            checksum = checksum.wrapping_add(raw_batch_sum(&mut iter));
        }
        checksum
    });
}

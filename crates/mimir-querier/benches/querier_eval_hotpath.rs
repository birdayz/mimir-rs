//! Release-only hot-path benchmarks for the querier's streaming PromQL,
//! chunk-batch, chained-series, and production lazy storage-adapter paths.
//!
//! Upstream Go references (the harness itself is Rust-specific):
//! - pkg/streamingpromql/engine.go for range-query evaluation.
//! - pkg/streamingpromql/operators/functions/rate_increase.go for rate/increase.
//! - pkg/querier/batch/merge.go for chunk batching and merging.
//! - pkg/querier/blocks_store_queryable.go for ChainedSeries/merge_group.
//!
//! Run on the VM with:
//!   CARGO_TARGET_DIR=/workspace/mimir-rs/target cargo bench --locked --release --bench querier_eval_hotpath

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use mimir_querier::batch::{new_chunk_merge_iterator_owned, ChunkSlice};
use mimir_querier::blocks_store_queryable::ChainedSeries;
use mimir_querier::dispatcher::{
    LazyStorageSeries, LazyStorageSeriesIterator, LazyStorageSeriesSet,
};
use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
use mimir_storage::chunk::Encoding as StorageEncoding;
use mimir_storage::series::{new_concrete_series_set_from_unsorted_series, Series, SeriesIterator};
use mimir_streamingpromql::operators::selectors::{
    SelectHints, Storage, StorageQuerier, StorageSeries, StorageSeriesIterator, StorageSeriesSet,
    ValueType as StorageValueType,
};
use mimir_streamingpromql::{Engine, EngineOptions, QueryLimits, Value};
use mimir_tsdb::chunkenc::XorChunk;
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher;

const SERIES: usize = 5_000;
const LABEL_COUNT: usize = 10;
const SAMPLES: usize = 120;
const EXPECTED_2SRC_SAMPLES: usize = 130;
const EXPECTED_3SRC_SAMPLES: usize = 131;
const SOURCE2_EXCLUSIVE_SAMPLE: usize = 60;
const SOURCE2_EXCLUSIVE_STEP: i64 = 55;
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

/// Every source uses the same value at the same absolute timestamp. Overlap
/// boundaries therefore have a fixture-derived expected value regardless of
/// which tied source the production chained iterator selects.
fn increment_for(series_idx: usize, global_step: i64) -> f64 {
    3.0 + global_step.rem_euclid(9) as f64 * 0.5 + series_idx as f64 * 0.001
}

fn value_at(series_idx: usize, global_step: i64) -> f64 {
    let mut value = 1_000.0 + series_idx as f64 * 17.0;
    if global_step >= 0 {
        for step in 0..=global_step {
            value += increment_for(series_idx, step);
        }
    } else {
        for step in global_step..0 {
            value -= increment_for(series_idx, step);
        }
    }
    value
}

fn timestamp(global_step: i64) -> i64 {
    BASE_MS + global_step * STEP_MS
}

fn source2_exclusive_point(series_idx: usize) -> (i64, f64) {
    (
        timestamp(SOURCE2_EXCLUSIVE_STEP) + STEP_MS / 2,
        value_at(series_idx, SOURCE2_EXCLUSIVE_STEP) + 0.25,
    )
}

/// Builds one TSDB XOR chunk with a single appender held for all samples.
fn chunk(series_idx: usize, source_idx: usize, offset: i64) -> ChunkSlice {
    let mut data = XorChunk::new();
    let from = BASE_MS + offset;
    let through = from + (SAMPLES as i64 - 1) * STEP_MS;
    {
        let mut appender = data.appender().expect("new XOR chunk appender");
        for sample in 0..SAMPLES {
            let (t, v) = if source_idx == 2 && sample == SOURCE2_EXCLUSIVE_SAMPLE {
                source2_exclusive_point(series_idx)
            } else {
                let t = from + sample as i64 * STEP_MS;
                let global_step = (t - BASE_MS) / STEP_MS;
                (t, value_at(series_idx, global_step))
            };
            appender.append(0, t, v).expect("append xor sample");
        }
    }
    let data =
        new_from_encoding_id_and_bytes(StorageEncoding::PrometheusXorChunk as u8, data.as_bytes())
            .expect("xor chunk bytes");
    ChunkSlice::new(from, through, data)
}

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

fn source(series_idx: usize, source_idx: usize) -> Arc<dyn Series> {
    // Distinct offsets preserve heavy overlap while giving every source
    // exclusive timestamps: source 0 has steps 115..=119, source 1 has
    // -10..=-6, and source 2 has the mid-step sample at 55.5.
    let offset_steps = [0, -10, -5][source_idx];
    let chunks = vec![chunk(series_idx, source_idx, offset_steps * STEP_MS)];
    Arc::new(XorSource {
        labels: labels_for(series_idx),
        chunks,
    })
}

/// One series carrying all three replicas' chunks, as distributor_queryable passes them:
/// overlapping chunks merged by pkg/querier/batch, not by ChainedSeries.
fn replica_overlap_source(series_idx: usize) -> Arc<dyn Series> {
    let chunks = (0..3)
        .map(|s| chunk(series_idx, s, [0, -10, -5][s] * STEP_MS))
        .collect();
    Arc::new(XorSource {
        labels: labels_for(series_idx),
        chunks,
    })
}

/// Matches production merge_group: singleton groups return the source
/// directly rather than paying for a chained iterator.
fn merged_source(series_idx: usize, sources: usize) -> Arc<dyn Series> {
    if sources == 1 {
        return source(series_idx, 0);
    }
    let labels = labels_for(series_idx);
    let sources = (0..sources)
        .map(|source_idx| source(series_idx, source_idx))
        .collect();
    Arc::new(ChainedSeries::new(labels, sources))
}

struct BenchStorage {
    series: Vec<Arc<dyn Series>>,
}

impl Storage for BenchStorage {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn StorageQuerier>, mimir_streamingpromql::types::Error> {
        Ok(Box::new(BenchQuerier {
            series: self.series.clone(),
        }))
    }
}

struct BenchQuerier {
    series: Vec<Arc<dyn Series>>,
}

impl StorageQuerier for BenchQuerier {
    fn select(
        &mut self,
        _hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Result<Box<dyn StorageSeriesSet>, mimir_streamingpromql::types::Error> {
        let selected: Vec<Arc<dyn Series>> = self
            .series
            .iter()
            .filter(|series| {
                let labels = series.labels();
                matchers
                    .iter()
                    .all(|matcher| matcher.matches(labels.get(&matcher.name)))
            })
            .cloned()
            .collect();
        // Production queryable wraps its storage SeriesSet in
        // LazyStorageSeriesSet, which constructs LazyStorageSeries lazily.
        Ok(Box::new(LazyStorageSeriesSet::new_for_bench(
            new_concrete_series_set_from_unsorted_series(selected),
        )))
    }
}

fn storage_series(series_count: usize, sources: usize) -> Arc<dyn Storage> {
    let series = (0..series_count)
        .map(|i| merged_source(i, sources))
        .collect::<Vec<_>>();
    Arc::new(BenchStorage { series })
}

fn query_start() -> i64 {
    BASE_MS + RANGE_MS / 2
}

fn query_end() -> i64 {
    query_start() + (QUERY_STEPS - 1) * STEP_MS
}

fn expected_step_timestamps() -> impl Iterator<Item = i64> {
    (0..QUERY_STEPS).map(|step| query_start() + step * STEP_MS)
}

fn matrix(value: &Value) -> &[mimir_streamingpromql::Series] {
    match value {
        Value::Matrix(series) => series,
        other => panic!("expected range-query Value::Matrix, got {other:?}"),
    }
}

fn assert_steps(series: &mimir_streamingpromql::Series, context: &str) {
    assert_eq!(
        series.floats.len(),
        QUERY_STEPS as usize,
        "{context}: step count"
    );
    assert!(
        series.histograms.is_empty(),
        "{context}: unexpected histograms"
    );
    for (point, expected_t) in series.floats.iter().zip(expected_step_timestamps()) {
        assert_eq!(point.t, expected_t, "{context}: step timestamp");
        assert!(point.f.is_finite(), "{context}: non-finite value");
    }
}

/// Independently computes the expected extrapolated rate/increase for one
/// fixture series over a step-aligned 5-minute range.
fn expected_extrapolated(
    series_idx: usize,
    range_start: i64,
    range_end: i64,
    min_global_step: i64,
    max_global_step: i64,
    is_rate: bool,
) -> f64 {
    let start_step = (range_start - BASE_MS) / STEP_MS;
    let end_step = (range_end - BASE_MS) / STEP_MS;
    assert_eq!(timestamp(start_step), range_start);
    assert_eq!(timestamp(end_step), range_end);
    let first_step = (start_step + 1).max(min_global_step);
    let last_step = end_step.min(max_global_step);
    assert!(first_step <= last_step);
    let first_t = timestamp(first_step);
    let last_t = timestamp(last_step);
    let first = value_at(series_idx, first_step);
    let last = value_at(series_idx, last_step);
    let count = (last_step - first_step + 1) as usize;
    let delta = last - first;
    let sampled_interval = (last_t - first_t) as f64 / 1000.0;
    let range_seconds = (range_end - range_start) as f64 / 1000.0;
    let mut duration_to_start = (first_t - range_start) as f64 / 1000.0;
    let mut duration_to_end = (range_end - last_t) as f64 / 1000.0;
    let count_m1 = count as f64 - 1.0;
    let average = sampled_interval / count_m1;
    let threshold = average * 1.1;
    if duration_to_start >= threshold {
        duration_to_start = average / 2.0;
    }
    if duration_to_end >= threshold {
        duration_to_end = average / 2.0;
    }
    let mut factor = (sampled_interval + duration_to_start + duration_to_end) / sampled_interval;
    if is_rate {
        factor /= range_seconds;
    }
    delta * factor
}

fn fixture_group_members(
    groups: &BTreeMap<(String, String), usize>,
) -> BTreeMap<(String, String), Vec<usize>> {
    let mut members: BTreeMap<(String, String), Vec<usize>> =
        groups.keys().map(|key| (key.clone(), Vec::new())).collect();
    for series_idx in 0..SERIES {
        let labels = labels_for(series_idx);
        let key = (
            labels.get("region").to_string(),
            labels.get("job").to_string(),
        );
        members
            .get_mut(&key)
            .expect("fixture group must be declared")
            .push(series_idx);
    }
    assert_eq!(members.values().map(Vec::len).sum::<usize>(), SERIES);
    members
}

fn assert_rate_result(engine: &Engine, storage: Arc<dyn Storage>, min_global_step: i64) {
    let mut query = engine
        .new_range_query(
            storage,
            "sum by (region, job) (rate(http_requests_total[5m]))",
            query_start(),
            query_end(),
            STEP_MS,
        )
        .expect("rate range query");
    let result = query.exec();
    query.close();
    assert!(result.is_success(), "rate query failed: {:?}", result.error);
    let series = matrix(&result.value);
    assert_eq!(series.len(), 6, "region/job group count");

    let mut expected_groups: BTreeMap<(String, String), usize> = BTreeMap::new();
    for region in ["us-east-1", "us-east-2", "us-west-2"] {
        for job in ["api", "gateway"] {
            expected_groups.insert((region.to_string(), job.to_string()), 0);
        }
    }
    let mut actual_groups = HashMap::new();
    for item in series {
        assert_steps(item, "rate group");
        let key = (
            item.metric.get("region").to_string(),
            item.metric.get("job").to_string(),
        );
        assert!(
            expected_groups.contains_key(&key),
            "unexpected group {key:?}"
        );
        let expected_metric =
            Labels::from_pairs([("job", key.1.as_str()), ("region", key.0.as_str())]);
        assert_eq!(
            item.metric, expected_metric,
            "rate group must contain only its grouping labels"
        );
        *expected_groups.get_mut(&key).unwrap() += 1;
        actual_groups.insert(key, item);
    }
    assert!(expected_groups.values().all(|count| *count == 1));

    let members = fixture_group_members(&expected_groups);
    for (region, job) in expected_groups.keys() {
        let key = (region.clone(), job.clone());
        let item = actual_groups[&key];
        for (step, point) in item.floats.iter().enumerate() {
            let range_end = point.t;
            let range_start = range_end - RANGE_MS;
            let mut expected = 0.0;
            for &series_idx in &members[&key] {
                expected += expected_extrapolated(
                    series_idx,
                    range_start,
                    range_end,
                    min_global_step,
                    119,
                    true,
                );
            }
            let tolerance = 1e-12 * expected.abs().max(1.0);
            assert!(
                (point.f - expected).abs() <= tolerance,
                "rate {region}/{job} step {step}: got {}, expected {expected}",
                point.f
            );
        }
    }
}

fn assert_topk_result(engine: &Engine, storage: Arc<dyn Storage>) {
    let mut query = engine
        .new_range_query(
            storage,
            "topk(10, sum by (pod) (increase(http_requests_total[5m])))",
            query_start(),
            query_end(),
            STEP_MS,
        )
        .expect("topk range query");
    let result = query.exec();
    query.close();
    assert!(result.is_success(), "topk query failed: {:?}", result.error);
    let series = matrix(&result.value);
    assert_eq!(series.len(), 10, "topk series count");

    let mut by_pod = HashMap::new();
    for item in series {
        assert_steps(item, "topk series");
        let pod = item.metric.get("pod").to_string();
        assert!(!pod.is_empty(), "topk lost pod label");
        let expected_metric = Labels::from_pairs([("pod", pod.as_str())]);
        assert_eq!(
            item.metric, expected_metric,
            "topk group must contain only the pod grouping label"
        );
        assert!(by_pod.insert(pod, item).is_none(), "duplicate topk pod");
    }
    let expected_pods: BTreeSet<String> = (SERIES - 10..SERIES)
        .map(|i| labels_for(i).get("pod").to_string())
        .collect();
    let actual_pods: BTreeSet<String> = by_pod.keys().cloned().collect();
    assert_eq!(actual_pods, expected_pods, "topk pod set");

    for (pod, item) in &by_pod {
        let series_idx = (0..SERIES)
            .find(|i| labels_for(*i).get("pod") == pod)
            .expect("pod must belong to a fixture series");
        for point in &item.floats {
            let expected =
                expected_extrapolated(series_idx, point.t - RANGE_MS, point.t, -10, 119, false);
            let tolerance = 1e-12 * expected.abs().max(1.0);
            assert!(
                (point.f - expected).abs() <= tolerance,
                "topk pod {pod} step {}: got {}, expected {expected}",
                point.t,
                point.f
            );
        }
    }

    for step in 0..QUERY_STEPS as usize {
        let mut expected: Vec<f64> = (0..SERIES)
            .map(|series_idx| {
                let range_end = query_start() + step as i64 * STEP_MS;
                expected_extrapolated(series_idx, range_end - RANGE_MS, range_end, -10, 119, false)
            })
            .collect();
        expected.sort_by(|a, b| b.partial_cmp(a).unwrap());
        let mut actual: Vec<f64> = series.iter().map(|item| item.floats[step].f).collect();
        actual.sort_by(|a, b| b.partial_cmp(a).unwrap());
        for rank in 0..10 {
            let tolerance = 1e-12 * expected[rank].abs().max(1.0);
            assert!(
                (actual[rank] - expected[rank]).abs() <= tolerance,
                "topk step {step} rank {rank}: got {}, expected {}",
                actual[rank],
                expected[rank]
            );
        }
    }
}

fn selected_series(
    storage: &dyn Storage,
    matchers: &[LabelMatcher],
) -> Vec<Arc<dyn StorageSeries>> {
    let mut querier = storage.querier(i64::MIN, i64::MAX).expect("bench querier");
    let mut set = querier
        .select(&SelectHints::default(), matchers)
        .expect("bench select");
    let mut selected = Vec::new();
    while set.next() {
        selected.push(set.at().expect("selected series"));
    }
    assert!(set.err().is_none(), "series set error: {:?}", set.err());
    selected
}

fn eval_engine(engine: &Engine, storage: Arc<dyn Storage>, expr: &str) -> u64 {
    let mut query = engine
        .new_range_query(storage, expr, query_start(), query_end(), STEP_MS)
        .expect("range query");
    let result = query.exec();
    query.close();
    assert!(result.is_success(), "query failed: {:?}", result.error);
    let series = matrix(&result.value);
    let mut checksum = series.len() as u64;
    for item in series {
        assert_steps(item, "timed query result");
        for point in &item.floats {
            checksum = checksum.wrapping_add((point.t as u64) ^ point.f.to_bits());
        }
    }
    assert!(checksum != 0, "empty query result");
    checksum
}

fn raw_batch_sum(iter: &mut dyn StorageSeriesIterator) -> (u64, usize) {
    let mut buf = [(0_i64, 0.0_f64); 12];
    let mut checksum = 0u64;
    let mut sample_count = 0usize;
    loop {
        let (n, vt) = iter.next_float_batch(&mut buf, i64::MAX);
        for &(t, v) in &buf[..n] {
            checksum = checksum.wrapping_add((t as u64) ^ v.to_bits());
        }
        sample_count += n;
        if vt == StorageValueType::None {
            assert!(iter.err().is_none(), "iterator error: {:?}", iter.err());
            break;
        }
        assert_eq!(vt, StorageValueType::Float, "unexpected value type");
        assert!(n > 0, "iterator made no progress");
    }
    (checksum, sample_count)
}

fn drain_samples(iter: &mut dyn StorageSeriesIterator) -> Vec<(i64, f64)> {
    let mut buf = [(0_i64, 0.0_f64); 12];
    let mut samples = Vec::new();
    loop {
        let (n, vt) = iter.next_float_batch(&mut buf, i64::MAX);
        samples.extend_from_slice(&buf[..n]);
        if vt != StorageValueType::Float {
            assert_eq!(vt, StorageValueType::None, "unexpected value type");
            break;
        }
        assert!(n > 0, "iterator made no progress");
    }
    assert!(iter.err().is_none(), "iterator error: {:?}", iter.err());
    samples
}

fn assert_value_at(samples: &[(i64, f64)], series_idx: usize, global_step: i64) {
    let t = timestamp(global_step);
    let value = samples
        .iter()
        .find(|(sample_t, _)| *sample_t == t)
        .unwrap_or_else(|| panic!("missing timestamp {t}"))
        .1;
    assert_eq!(value, value_at(series_idx, global_step));
}

fn validate_raw_iterators() {
    let one = source(7, 0);
    let mut iter = LazyStorageSeriesIterator::new_for_bench(one.iterator());
    let samples = drain_samples(&mut iter);
    assert_eq!(samples.len(), SAMPLES, "1-source sample count");
    let unique: BTreeSet<i64> = samples.iter().map(|sample| sample.0).collect();
    assert_eq!(unique.len(), SAMPLES, "1-source unique timestamps");
    for step in [0, 1, 59, 119] {
        assert_value_at(&samples, 7, step);
    }

    let three = merged_source(7, 3);
    let mut iter = LazyStorageSeriesIterator::new_for_bench(three.iterator());
    let samples = drain_samples(&mut iter);
    assert_eq!(
        samples.len(),
        EXPECTED_3SRC_SAMPLES,
        "3-source sample count"
    );
    let unique: BTreeSet<i64> = samples.iter().map(|sample| sample.0).collect();
    assert_eq!(
        unique.len(),
        EXPECTED_3SRC_SAMPLES,
        "3-source unique timestamps"
    );
    assert!(samples.windows(2).all(|pair| pair[0].0 < pair[1].0));
    // -10..=-6 are source 1 only, 115..=119 are source 0 only, and the
    // mid-step 55.5 timestamp is source 2 only.
    for step in [-10, -6, -5, -1, 0, 1, 55, 56, 109, 110, 114, 115, 119] {
        assert_value_at(&samples, 7, step);
    }
    let (s2_t, s2_v) = source2_exclusive_point(7);
    let got_s2 = samples
        .iter()
        .find(|(sample_t, _)| *sample_t == s2_t)
        .expect("missing source-2 exclusive sample")
        .1;
    assert_eq!(got_s2.to_bits(), s2_v.to_bits());

    let overlap = replica_overlap_source(7);
    let mut overlap_iter = LazyStorageSeriesIterator::new_for_bench(overlap.iterator());
    let overlap_samples = drain_samples(&mut overlap_iter);
    assert_eq!(
        overlap_samples.len(),
        EXPECTED_3SRC_SAMPLES,
        "replica-overlap sample count"
    );
    assert!(overlap_samples.windows(2).all(|pair| pair[0].0 < pair[1].0));
    let chained: Vec<(i64, u64)> = samples.iter().map(|&(t, v)| (t, v.to_bits())).collect();
    let overlap: Vec<(i64, u64)> = overlap_samples
        .iter()
        .map(|&(t, v)| (t, v.to_bits()))
        .collect();
    assert_eq!(
        overlap, chained,
        "replica-overlap merge must match ChainedSeries"
    );

    // Prove omitting any single source drops its exclusive sample.
    let omit_cases = [
        ([1usize, 2], timestamp(119)),
        ([0usize, 2], timestamp(-10)),
        ([0usize, 1], s2_t),
    ];
    for (kept, missing_t) in omit_cases {
        let partial = ChainedSeries::new(
            labels_for(7),
            kept.into_iter().map(|idx| source(7, idx)).collect(),
        );
        let mut partial_iter = LazyStorageSeriesIterator::new_for_bench(partial.iterator());
        let partial_samples = drain_samples(&mut partial_iter);
        assert!(
            partial_samples.len() < EXPECTED_3SRC_SAMPLES,
            "omitting a source must shrink the merged stream"
        );
        assert!(
            !partial_samples.iter().any(|(t, _)| *t == missing_t),
            "omitted source's exclusive timestamp {missing_t} unexpectedly survived"
        );
    }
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

    assert_rate_result(&engine, Arc::clone(&one_src), 0);
    assert_rate_result(&engine, Arc::clone(&two_src), -10);
    assert_topk_result(&engine, Arc::clone(&two_src));

    let selected = selected_series(
        one_src.as_ref(),
        &[LabelMatcher::new(
            mimir_tsdb::matcher::MatchType::Equal,
            "__name__",
            "http_requests_total",
        )
        .expect("metric matcher")],
    );
    assert_eq!(selected.len(), SERIES);
    assert!(selected
        .iter()
        .all(|series| series.labels().get("__name__") == "http_requests_total"));

    validate_raw_iterators();

    // Exercise the production LazyStorageSeries adapter explicitly as well;
    // LazyStorageSeriesSet constructs the same adapter in select().
    let lazy = LazyStorageSeries::new_for_bench(labels_for(7), source(7, 0));
    let mut lazy_iter = lazy.lazy_iterator().expect("lazy iterator");
    let mut lazy_count = 0usize;
    loop {
        match lazy_iter.next() {
            StorageValueType::Float => lazy_count += 1,
            StorageValueType::None => break,
            other => panic!("unexpected lazy value type: {other:?}"),
        }
    }
    assert!(lazy_iter.err().is_none());
    assert_eq!(lazy_count, SAMPLES);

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
        let mut sample_count = 0usize;
        for series in &raw_one {
            let mut iter = LazyStorageSeriesIterator::new_for_bench(series.iterator());
            let (series_checksum, series_samples) = raw_batch_sum(&mut iter);
            checksum = checksum.wrapping_add(series_checksum);
            sample_count += series_samples;
        }
        assert_eq!(sample_count, SERIES * SAMPLES, "timed 1-source samples");
        checksum
    });

    let raw_two: Vec<Arc<dyn Series>> = (0..SERIES / 2).map(|i| merged_source(i, 2)).collect();
    measure("querier_iter_2src_chained_xor", SERIES / 2, || {
        let mut checksum = 0u64;
        let mut sample_count = 0usize;
        for series in &raw_two {
            let mut iter = LazyStorageSeriesIterator::new_for_bench(series.iterator());
            let (series_checksum, series_samples) = raw_batch_sum(&mut iter);
            checksum = checksum.wrapping_add(series_checksum);
            sample_count += series_samples;
        }
        assert_eq!(
            sample_count,
            (SERIES / 2) * EXPECTED_2SRC_SAMPLES,
            "timed 2-source samples"
        );
        checksum
    });

    let raw_replica_overlap: Vec<Arc<dyn Series>> =
        (0..SERIES / 2).map(replica_overlap_source).collect();
    measure("querier_iter_3replica_overlap_xor", SERIES / 2, || {
        let mut checksum = 0u64;
        let mut sample_count = 0usize;
        for series in &raw_replica_overlap {
            let mut iter = LazyStorageSeriesIterator::new_for_bench(series.iterator());
            let (series_checksum, series_samples) = raw_batch_sum(&mut iter);
            checksum = checksum.wrapping_add(series_checksum);
            sample_count += series_samples;
        }
        assert_eq!(
            sample_count,
            (SERIES / 2) * EXPECTED_3SRC_SAMPLES,
            "timed replica-overlap samples"
        );
        checksum
    });

    let raw_three: Vec<Arc<dyn Series>> = (0..SERIES / 2).map(|i| merged_source(i, 3)).collect();
    measure("querier_iter_3src_chained_xor", SERIES / 2, || {
        let mut checksum = 0u64;
        let mut sample_count = 0usize;
        for series in &raw_three {
            let mut iter = LazyStorageSeriesIterator::new_for_bench(series.iterator());
            let (series_checksum, series_samples) = raw_batch_sum(&mut iter);
            checksum = checksum.wrapping_add(series_checksum);
            sample_count += series_samples;
        }
        assert_eq!(
            sample_count,
            (SERIES / 2) * EXPECTED_3SRC_SAMPLES,
            "timed 3-source samples"
        );
        checksum
    });
}

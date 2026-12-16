//! W4b old-vs-new Store SeriesResponse and QueryStreamResponse decode pipeline benchmark.
//!
//! Payload construction is deliberately outside all timed regions. Each timed operation uses
//! a fresh deduplicator so the measured path includes first-use insertion rather than only
//! cache hits from previous iterations.

use std::hint::black_box;
use std::sync::Mutex;
use std::time::Instant;

use bytes::Bytes;
use mimir_proto::client::streaming::{
    MemoryConsumptionTracker, SeriesDeduplicatorMetrics, SeriesLabelsDeduplicator,
};
use mimir_proto::compat::SharedPromLabels;
use mimir_proto::ingesterpb;
use mimir_proto::prost::Message as _;
use mimir_proto::query_stream_dec::RawQueryStreamFrame;
use mimir_proto::query_stream_enc::{QueryStreamBatchBuilder, RawChunk};
use mimir_proto::storepb::{self, AggrChunk};
use mimir_proto::storepb_dec::{RawSeriesResponse, RawSeriesResult};
use mimir_proto::storepb_enc::SeriesBatchEncoder;
use mimir_tsdb::labels::Labels;

const BENCH_SERIES: usize = 40_000;
const BENCH_CHUNKS: usize = 40_000;
const CORRECTNESS_SERIES: usize = 96;
const CORRECTNESS_CHUNKS: usize = 17;
const DEFAULT_WARMUP_ITERS: usize = 2;
const DEFAULT_MEASURE_ITERS: usize = 7;
const LABEL_PAIRS_PER_SERIES: usize = 8;

static TEST_SERIAL: Mutex<()> = Mutex::new(());

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct OutputCounts {
    series: usize,
    chunks: usize,
    labels: usize,
    chunk_data_bytes: usize,
}

#[derive(Clone, Copy, Debug)]
struct LogicalBytes {
    payload_per_op: usize,
    labels_per_op: usize,
    chunk_data_per_op: usize,
}

#[derive(Debug, Default)]
struct RunOutput {
    labels: Vec<Labels>,
    counts: OutputCounts,
    chunk_checksum: u64,
}

struct PipelineCtx {
    dedup: SeriesLabelsDeduplicator,
    tracker: MemoryConsumptionTracker,
}

struct StoreWorkload {
    series_frame: Bytes,
    chunks_frame: Bytes,
    expected: OutputCounts,
    bytes: LogicalBytes,
}

struct QueryStreamWorkload {
    frame: Bytes,
    expected: OutputCounts,
    bytes: LogicalBytes,
}

struct StoreInput {
    series_frame: Bytes,
    chunks_frame: Bytes,
}

struct QueryStreamInput {
    frame: Bytes,
}

#[derive(Debug)]
struct BenchStats {
    samples_ns: Vec<u64>,
    sorted_ns: Vec<u64>,
    total_ns: u128,
}

impl BenchStats {
    fn new(samples_ns: Vec<u64>) -> Self {
        let total_ns = samples_ns.iter().map(|&ns| ns as u128).sum();
        let mut sorted_ns = samples_ns.clone();
        sorted_ns.sort_unstable();
        Self {
            samples_ns,
            sorted_ns,
            total_ns,
        }
    }

    fn iterations(&self) -> usize {
        self.samples_ns.len()
    }

    fn ns_per_op(&self) -> u128 {
        self.total_ns / self.samples_ns.len() as u128
    }

    fn median_ns_per_op(&self) -> u128 {
        let n = self.sorted_ns.len();
        if n % 2 == 1 {
            self.sorted_ns[n / 2] as u128
        } else {
            (self.sorted_ns[n / 2 - 1] as u128 + self.sorted_ns[n / 2] as u128) / 2
        }
    }

    fn min_ns_per_op(&self) -> u64 {
        self.sorted_ns[0]
    }

    fn max_ns_per_op(&self) -> u64 {
        self.sorted_ns[self.sorted_ns.len() - 1]
    }
}

fn fresh_ctx() -> PipelineCtx {
    PipelineCtx {
        dedup: SeriesLabelsDeduplicator::new(SeriesDeduplicatorMetrics::new(None)),
        tracker: MemoryConsumptionTracker::unlimited(),
    }
}

fn store_input(workload: &StoreWorkload) -> StoreInput {
    StoreInput {
        series_frame: workload.series_frame.clone(),
        chunks_frame: workload.chunks_frame.clone(),
    }
}

fn query_stream_input(workload: &QueryStreamWorkload) -> QueryStreamInput {
    QueryStreamInput {
        frame: workload.frame.clone(),
    }
}

#[inline]
fn mix_u64(mut hash: u64, value: u64) -> u64 {
    hash ^= value.wrapping_add(0x9e3779b97f4a7c15);
    hash = hash.wrapping_mul(0xbf58476d1ce4e5b9);
    hash.rotate_left(27)
}

#[inline]
fn mix_i64(hash: u64, value: i64) -> u64 {
    mix_u64(hash, value as u64)
}

#[inline]
fn mix_chunk(
    hash: u64,
    series_index: u64,
    ordinal: usize,
    min_time: i64,
    max_time: i64,
    encoding: i32,
    data: &Bytes,
) -> u64 {
    let hash = mix_u64(hash, series_index);
    let hash = mix_u64(hash, ordinal as u64);
    let hash = mix_i64(hash, min_time);
    let hash = mix_i64(hash, max_time);
    let hash = mix_i64(hash, encoding as i64);
    let hash = mix_u64(hash, data.len() as u64);
    let hash = mix_u64(hash, data.first().copied().unwrap_or_default() as u64);
    mix_u64(hash, data.last().copied().unwrap_or_default() as u64)
}

#[inline]
fn old_shared_to_labels(shared: SharedPromLabels) -> Labels {
    let bytes = shared
        .try_stringlabels_bytes()
        .expect("benchmark labels fit stringlabels framing");
    Labels::try_from_raw_stringlabels_bytes(bytes).expect("benchmark labels are valid stringlabels")
}

#[inline]
fn new_shared_to_labels(shared: SharedPromLabels) -> Labels {
    Labels::from_valid_stringlabels(
        shared
            .try_valid_stringlabels()
            .expect("benchmark labels fit stringlabels framing"),
    )
}

fn old_store_pipeline(input: StoreInput, ctx: &PipelineCtx) -> RunOutput {
    let mut out = RunOutput::default();

    let response = storepb::SeriesResponse::decode(input.series_frame)
        .expect("valid encoded Store SeriesResponse");
    let Some(storepb::series_response::Result::StreamingSeries(batch)) = response.result else {
        panic!("Store series frame did not contain StreamingSeries");
    };
    out.counts.series = batch.series.len();
    out.labels.reserve(batch.series.len());
    for series in &batch.series {
        out.counts.labels += series.labels.len();
        let (shared, _) = ctx
            .dedup
            .deduplicate_adapters_shared(&series.labels, &ctx.tracker)
            .expect("unlimited query memory tracker");
        out.labels.push(old_shared_to_labels(shared));
    }

    let response = storepb::SeriesResponse::decode(input.chunks_frame)
        .expect("valid encoded Store chunks response");
    let Some(storepb::series_response::Result::StreamingChunks(batch)) = response.result else {
        panic!("Store chunks frame did not contain StreamingChunks");
    };
    for entry in &batch.series {
        for (ordinal, chunk) in entry.chunks.iter().enumerate() {
            out.counts.chunks += 1;
            out.counts.chunk_data_bytes += chunk.raw.data.len();
            out.chunk_checksum = mix_chunk(
                out.chunk_checksum,
                entry.series_index,
                ordinal,
                chunk.min_time,
                chunk.max_time,
                chunk.raw.r#type,
                &chunk.raw.data,
            );
        }
    }
    black_box(out)
}

fn new_store_pipeline(input: StoreInput, ctx: &PipelineCtx) -> RunOutput {
    let mut out = RunOutput::default();

    let response =
        RawSeriesResponse::decode(input.series_frame).expect("valid raw Store SeriesResponse");
    assert!(matches!(
        response.result(),
        Some(RawSeriesResult::StreamingSeries { .. })
    ));
    let mut flat_pairs = Vec::new();
    let mut ranges = Vec::new();
    response
        .decode_all_series_pairs(&mut flat_pairs, &mut ranges)
        .expect("valid Store series labels");
    let batches: Vec<&[(&str, &str)]> = ranges
        .iter()
        .map(|range| &flat_pairs[range.clone()])
        .collect();
    let mut deduped = Vec::with_capacity(ranges.len());
    ctx.dedup
        .deduplicate_str_pairs_batch(&batches, &ctx.tracker, &mut deduped)
        .expect("unlimited query memory tracker");
    out.counts.series = ranges.len();
    for range in &ranges {
        out.counts.labels += range.len();
    }
    out.labels.reserve(deduped.len());
    for (shared, _) in deduped {
        out.labels.push(new_shared_to_labels(shared));
    }

    let response =
        RawSeriesResponse::decode(input.chunks_frame).expect("valid raw Store chunks response");
    let Some(RawSeriesResult::StreamingChunks(batch)) = response.result() else {
        panic!("Store chunks frame did not contain StreamingChunks");
    };
    for entry in batch {
        for (ordinal, chunk) in entry.chunks.iter().enumerate() {
            out.counts.chunks += 1;
            out.counts.chunk_data_bytes += chunk.data.len();
            out.chunk_checksum = mix_chunk(
                out.chunk_checksum,
                entry.series_index,
                ordinal,
                chunk.min_time,
                chunk.max_time,
                chunk.raw_type,
                &chunk.data,
            );
        }
    }
    black_box(out)
}

fn old_query_stream_pipeline(input: QueryStreamInput, ctx: &PipelineCtx) -> RunOutput {
    let mut out = RunOutput::default();
    let response = ingesterpb::QueryStreamResponse::decode(input.frame)
        .expect("valid encoded QueryStreamResponse");

    out.counts.series = response.streaming_series.len();
    out.labels.reserve(response.streaming_series.len());
    for series in &response.streaming_series {
        out.counts.labels += series.labels.len();
        let (shared, _) = ctx
            .dedup
            .deduplicate_label_pairs_shared(&series.labels, &ctx.tracker)
            .expect("unlimited query memory tracker");
        out.labels.push(old_shared_to_labels(shared));
    }

    for entry in &response.streaming_series_chunks {
        for (ordinal, chunk) in entry.chunks.iter().enumerate() {
            out.counts.chunks += 1;
            out.counts.chunk_data_bytes += chunk.data.len();
            out.chunk_checksum = mix_chunk(
                out.chunk_checksum,
                entry.series_index,
                ordinal,
                chunk.start_timestamp_ms,
                chunk.end_timestamp_ms,
                chunk.encoding,
                &chunk.data,
            );
        }
    }
    black_box(out)
}

fn new_query_stream_pipeline(input: QueryStreamInput, ctx: &PipelineCtx) -> RunOutput {
    let mut out = RunOutput::default();
    let response = RawQueryStreamFrame::decode(input.frame).expect("valid raw QueryStreamResponse");

    let mut flat_pairs = Vec::new();
    let mut ranges = Vec::new();
    response
        .decode_all_series_pairs(&mut flat_pairs, &mut ranges)
        .expect("valid QueryStream series labels");
    let batches: Vec<&[(&str, &str)]> = ranges
        .iter()
        .map(|range| &flat_pairs[range.clone()])
        .collect();
    let mut deduped = Vec::with_capacity(ranges.len());
    ctx.dedup
        .deduplicate_str_pairs_batch(&batches, &ctx.tracker, &mut deduped)
        .expect("unlimited query memory tracker");
    out.counts.series = ranges.len();
    for range in &ranges {
        out.counts.labels += range.len();
    }
    out.labels.reserve(deduped.len());
    for (shared, _) in deduped {
        out.labels.push(new_shared_to_labels(shared));
    }

    for entry in &response.parsed().streaming_series_chunks {
        for (ordinal, chunk) in entry.chunks.iter().enumerate() {
            out.counts.chunks += 1;
            out.counts.chunk_data_bytes += chunk.data.len();
            out.chunk_checksum = mix_chunk(
                out.chunk_checksum,
                entry.series_index,
                ordinal,
                chunk.start_timestamp_ms,
                chunk.end_timestamp_ms,
                chunk.encoding,
                &chunk.data,
            );
        }
    }
    black_box(out)
}

fn benchmark_labels(series: usize) -> Vec<Vec<(String, String)>> {
    (0..series)
        .map(|i| {
            vec![
                (
                    "__name__".to_string(),
                    "http_request_duration_seconds".to_string(),
                ),
                ("cluster".to_string(), format!("prod-{:02}", i % 8)),
                ("container".to_string(), "server".to_string()),
                (
                    "instance".to_string(),
                    format!(
                        "10.{}.{}.{}:8080",
                        (i >> 16) & 0xff,
                        (i >> 8) & 0xff,
                        i & 0xff
                    ),
                ),
                ("job".to_string(), "api-server".to_string()),
                ("namespace".to_string(), format!("tenant-{:03}", i % 257)),
                ("pod".to_string(), format!("api-server-{i:05}")),
                ("shard".to_string(), format!("shard-{:02}", i % 32)),
            ]
        })
        .collect()
}

fn chunk_data(series_index: usize) -> Vec<u8> {
    let len = 128 + (series_index % 5) * 64;
    (0..len)
        .map(|j| (series_index.wrapping_mul(31).wrapping_add(j * 17)) as u8)
        .collect()
}

fn chunk_data_len(series_index: usize) -> usize {
    128 + (series_index % 5) * 64
}

fn label_bytes(labels: &[Vec<(String, String)>]) -> usize {
    labels
        .iter()
        .flat_map(|series| series.iter())
        .map(|(name, value)| name.len() + value.len())
        .sum()
}

fn expected_counts(series: usize, chunks: usize) -> OutputCounts {
    OutputCounts {
        series,
        chunks,
        labels: series * LABEL_PAIRS_PER_SERIES,
        chunk_data_bytes: (0..chunks).map(chunk_data_len).sum(),
    }
}

fn build_store_workload(labels: &[Vec<(String, String)>], chunks: usize) -> StoreWorkload {
    let mut series_encoder = SeriesBatchEncoder::with_capacity(1024 * 1024);
    series_encoder.begin_series_batch();
    for series in labels {
        series_encoder.push_series(
            series
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_str())),
        );
    }
    let series_frame = series_encoder.finish_series_batch(false);

    let mut chunks_encoder = SeriesBatchEncoder::with_capacity(1024 * 1024);
    chunks_encoder.begin_chunks_batch();
    for i in 0..chunks {
        let data = chunk_data(i);
        let chunk = AggrChunk {
            min_time: 1_700_000_000_000,
            max_time: 1_700_000_000_000 + i as i64,
            raw: storepb::Chunk {
                r#type: storepb::chunk::Encoding::Chunk_XOR as i32,
                data: Bytes::copy_from_slice(&data),
            },
        };
        chunks_encoder.push_chunks(i as u64, std::slice::from_ref(&chunk));
    }
    let chunks_frame = chunks_encoder.finish_chunks_batch();

    let expected = expected_counts(labels.len(), chunks);
    let bytes = LogicalBytes {
        payload_per_op: series_frame.len() + chunks_frame.len(),
        labels_per_op: label_bytes(labels),
        chunk_data_per_op: expected.chunk_data_bytes,
    };
    StoreWorkload {
        series_frame,
        chunks_frame,
        expected,
        bytes,
    }
}

fn build_query_stream_workload(
    labels: &[Vec<(String, String)>],
    chunks: usize,
) -> QueryStreamWorkload {
    let mut encoder = QueryStreamBatchBuilder::with_capacity(1024 * 1024);
    for (i, series) in labels.iter().enumerate() {
        encoder.push_series_pairs(
            series
                .iter()
                .map(|(name, value)| (name.as_bytes(), value.as_bytes())),
            i64::from(i < chunks),
        );
    }
    encoder.set_end_of_series_stream();
    for i in 0..chunks {
        let data = chunk_data(i);
        let chunk = RawChunk {
            encoding: 0,
            min_timestamp_ms: 1_700_000_000_000,
            max_timestamp_ms: 1_700_000_000_000 + i as i64,
            data: &data,
        };
        encoder.push_series_chunks(i as u64, std::slice::from_ref(&chunk));
    }
    let frame = encoder.finish();

    let expected = expected_counts(labels.len(), chunks);
    let bytes = LogicalBytes {
        payload_per_op: frame.len(),
        labels_per_op: label_bytes(labels),
        chunk_data_per_op: expected.chunk_data_bytes,
    };
    QueryStreamWorkload {
        frame,
        expected,
        bytes,
    }
}

fn measure<I, C>(
    warmup_iterations: usize,
    measure_iterations: usize,
    mut make_input: impl FnMut() -> I,
    mut make_ctx: impl FnMut() -> C,
    mut op: impl FnMut(I, &C) -> RunOutput,
) -> (BenchStats, RunOutput) {
    for _ in 0..warmup_iterations {
        let input = make_input();
        let ctx = make_ctx();
        black_box(op(input, &ctx));
    }

    let mut samples_ns = Vec::with_capacity(measure_iterations);
    let mut last = None;
    for _ in 0..measure_iterations {
        // Input cloning and fresh empty dedup state are outside the timed decode pipeline.
        let input = make_input();
        let ctx = make_ctx();
        let start = Instant::now();
        let output = op(input, &ctx);
        let elapsed_ns = start.elapsed().as_nanos();
        let output = black_box(output);
        samples_ns.push(u64::try_from(elapsed_ns).unwrap_or(u64::MAX));
        last = Some(output);
    }

    (
        BenchStats::new(samples_ns),
        last.expect("at least one measured iteration"),
    )
}

fn format_ratio_ppm(numerator: u128, denominator: u128) -> String {
    if denominator == 0 {
        return "inf".to_string();
    }
    let ppm = numerator.saturating_mul(1_000_000) / denominator;
    format!("{}.{:06}", ppm / 1_000_000, ppm % 1_000_000)
}

fn print_result(
    bench: &str,
    pipeline: &str,
    warmup_iterations: usize,
    stats: &BenchStats,
    output: &RunOutput,
    bytes: LogicalBytes,
) {
    println!(
        "bench={bench} pipeline={pipeline} iterations={} warmup={} series={} chunks={} labels={} bytes_per_op={} label_bytes_per_op={} chunk_data_bytes_per_op={} total_ns={} ns_per_op={} median_ns_per_op={} min_ns_per_op={} max_ns_per_op={} samples_ns={:?} dedup_state=fresh_per_op",
        stats.iterations(),
        warmup_iterations,
        output.counts.series,
        output.counts.chunks,
        output.counts.labels,
        bytes.payload_per_op,
        bytes.labels_per_op,
        bytes.chunk_data_per_op,
        stats.total_ns,
        stats.ns_per_op(),
        stats.median_ns_per_op(),
        stats.min_ns_per_op(),
        stats.max_ns_per_op(),
        stats.samples_ns,
    );
}

fn print_speedup(bench: &str, old: &BenchStats, new: &BenchStats) {
    let mean_ppm = old
        .total_ns
        .saturating_mul(1_000_000)
        .checked_div(new.total_ns)
        .map_or_else(|| "inf".to_string(), |v| v.to_string());
    println!(
        "bench={bench} metric=speedup old_total_ns={} new_total_ns={} old_ns_per_op={} new_ns_per_op={} old_over_new_mean_x={} old_over_new_median_x={} old_over_new_mean_ppm={}",
        old.total_ns,
        new.total_ns,
        old.ns_per_op(),
        new.ns_per_op(),
        format_ratio_ppm(old.total_ns, new.total_ns),
        format_ratio_ppm(old.median_ns_per_op(), new.median_ns_per_op()),
        mean_ppm,
    );
}

fn assert_store_chunks_equivalent(frame: &Bytes) {
    let old = match storepb::SeriesResponse::decode(frame.clone())
        .expect("valid encoded Store chunks response")
        .result
    {
        Some(storepb::series_response::Result::StreamingChunks(batch)) => batch,
        other => panic!("expected Store chunks, got {other:?}"),
    };
    let raw = RawSeriesResponse::decode(frame.clone()).expect("valid raw Store response");
    let Some(RawSeriesResult::StreamingChunks(new)) = raw.result() else {
        panic!("expected raw Store chunks");
    };
    assert_eq!(old.series.len(), new.len());
    for (old_entry, new_entry) in old.series.iter().zip(new) {
        assert_eq!(old_entry.series_index, new_entry.series_index);
        assert_eq!(old_entry.chunks.len(), new_entry.chunks.len());
        for (old_chunk, new_chunk) in old_entry.chunks.iter().zip(&new_entry.chunks) {
            assert_eq!(old_chunk.min_time, new_chunk.min_time);
            assert_eq!(old_chunk.max_time, new_chunk.max_time);
            assert_eq!(old_chunk.raw.r#type, new_chunk.raw_type);
            assert_eq!(old_chunk.raw.data, new_chunk.data);
        }
    }
}

fn assert_query_stream_chunks_equivalent(frame: &Bytes) {
    let old = ingesterpb::QueryStreamResponse::decode(frame.clone())
        .expect("valid encoded QueryStreamResponse");
    let new = RawQueryStreamFrame::decode(frame.clone()).expect("valid raw QueryStreamResponse");
    assert_eq!(
        old.streaming_series_chunks.len(),
        new.parsed().streaming_series_chunks.len()
    );
    for (old_entry, new_entry) in old
        .streaming_series_chunks
        .iter()
        .zip(&new.parsed().streaming_series_chunks)
    {
        assert_eq!(old_entry.series_index, new_entry.series_index);
        assert_eq!(old_entry.chunks.len(), new_entry.chunks.len());
        for (old_chunk, new_chunk) in old_entry.chunks.iter().zip(&new_entry.chunks) {
            assert_eq!(old_chunk.start_timestamp_ms, new_chunk.start_timestamp_ms);
            assert_eq!(old_chunk.end_timestamp_ms, new_chunk.end_timestamp_ms);
            assert_eq!(old_chunk.encoding, new_chunk.encoding);
            assert_eq!(old_chunk.data, new_chunk.data);
        }
    }
}

fn env_iterations(name: &str, default: usize, allow_zero: bool) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|&value| allow_zero || value > 0)
        .unwrap_or(default)
}

#[test]
fn perf_w4b_stream_dec_correctness() {
    let _serial = TEST_SERIAL.lock().unwrap();
    let labels = benchmark_labels(CORRECTNESS_SERIES);
    let store = build_store_workload(&labels, CORRECTNESS_CHUNKS);
    let query = build_query_stream_workload(&labels, CORRECTNESS_CHUNKS);

    let old_store = old_store_pipeline(store_input(&store), &fresh_ctx());
    let new_store = new_store_pipeline(store_input(&store), &fresh_ctx());
    assert_eq!(old_store.counts, store.expected);
    assert_eq!(new_store.counts, store.expected);
    assert_eq!(old_store.labels, new_store.labels);
    assert_eq!(old_store.chunk_checksum, new_store.chunk_checksum);
    assert_store_chunks_equivalent(&store.chunks_frame);

    let old_query = old_query_stream_pipeline(query_stream_input(&query), &fresh_ctx());
    let new_query = new_query_stream_pipeline(query_stream_input(&query), &fresh_ctx());
    assert_eq!(old_query.counts, query.expected);
    assert_eq!(new_query.counts, query.expected);
    assert_eq!(old_query.labels, new_query.labels);
    assert_eq!(old_query.chunk_checksum, new_query.chunk_checksum);
    assert_query_stream_chunks_equivalent(&query.frame);
}

#[test]
fn perf_w4b_stream_dec_bench() {
    let _serial = TEST_SERIAL.lock().unwrap();
    let warmup_iterations =
        env_iterations("MIMIR_W4B_STREAM_DEC_WARMUP", DEFAULT_WARMUP_ITERS, true);
    let measure_iterations =
        env_iterations("MIMIR_W4B_STREAM_DEC_ITERS", DEFAULT_MEASURE_ITERS, false);

    let labels = benchmark_labels(BENCH_SERIES);
    let store = build_store_workload(&labels, BENCH_CHUNKS);
    let query = build_query_stream_workload(&labels, BENCH_CHUNKS);
    drop(labels);

    println!(
        "note=allocation counts are NOT measured in this benchmark; measure allocations separately with heaptrack or jemalloc on the VM; bytes_per_op is logical payload/label/chunk bytes, not allocated bytes"
    );
    println!(
        "bench=store workload=series_plus_chunks series={} chunks={} labels={} series_payload_bytes={} chunks_payload_bytes={}",
        store.expected.series,
        store.expected.chunks,
        store.expected.labels,
        store.series_frame.len(),
        store.chunks_frame.len(),
    );
    let (old_store_stats, old_store_output) = measure(
        warmup_iterations,
        measure_iterations,
        || store_input(&store),
        fresh_ctx,
        old_store_pipeline,
    );
    let (new_store_stats, new_store_output) = measure(
        warmup_iterations,
        measure_iterations,
        || store_input(&store),
        fresh_ctx,
        new_store_pipeline,
    );
    assert_eq!(old_store_output.counts, store.expected);
    assert_eq!(new_store_output.counts, store.expected);
    assert_eq!(old_store_output.labels, new_store_output.labels);
    assert_eq!(
        old_store_output.chunk_checksum,
        new_store_output.chunk_checksum
    );
    print_result(
        "store",
        "old_prost_adapters",
        warmup_iterations,
        &old_store_stats,
        &old_store_output,
        store.bytes,
    );
    print_result(
        "store",
        "new_raw_batch",
        warmup_iterations,
        &new_store_stats,
        &new_store_output,
        store.bytes,
    );
    print_speedup("store", &old_store_stats, &new_store_stats);

    println!(
        "bench=query_stream workload=series_plus_chunks series={} chunks={} labels={} payload_bytes={}",
        query.expected.series, query.expected.chunks, query.expected.labels, query.frame.len(),
    );
    let (old_query_stats, old_query_output) = measure(
        warmup_iterations,
        measure_iterations,
        || query_stream_input(&query),
        fresh_ctx,
        old_query_stream_pipeline,
    );
    let (new_query_stats, new_query_output) = measure(
        warmup_iterations,
        measure_iterations,
        || query_stream_input(&query),
        fresh_ctx,
        new_query_stream_pipeline,
    );
    assert_eq!(old_query_output.counts, query.expected);
    assert_eq!(new_query_output.counts, query.expected);
    assert_eq!(old_query_output.labels, new_query_output.labels);
    assert_eq!(
        old_query_output.chunk_checksum,
        new_query_output.chunk_checksum
    );
    print_result(
        "query_stream",
        "old_prost_label_pairs",
        warmup_iterations,
        &old_query_stats,
        &old_query_output,
        query.bytes,
    );
    print_result(
        "query_stream",
        "new_raw_batch",
        warmup_iterations,
        &new_query_stats,
        &new_query_output,
        query.bytes,
    );
    print_speedup("query_stream", &old_query_stats, &new_query_stats);
}

#[test]
fn perf_w4b_alloc_old_once() {
    let _serial = TEST_SERIAL.lock().unwrap();
    let labels = benchmark_labels(BENCH_SERIES);
    let store = build_store_workload(&labels, BENCH_CHUNKS);
    let query = build_query_stream_workload(&labels, BENCH_CHUNKS);
    black_box(old_store_pipeline(store_input(&store), &fresh_ctx()));
    black_box(old_query_stream_pipeline(
        query_stream_input(&query),
        &fresh_ctx(),
    ));
}

#[test]
fn perf_w4b_alloc_new_once() {
    let _serial = TEST_SERIAL.lock().unwrap();
    let labels = benchmark_labels(BENCH_SERIES);
    let store = build_store_workload(&labels, BENCH_CHUNKS);
    let query = build_query_stream_workload(&labels, BENCH_CHUNKS);
    black_box(new_store_pipeline(store_input(&store), &fresh_ctx()));
    black_box(new_query_stream_pipeline(
        query_stream_input(&query),
        &fresh_ctx(),
    ));
}

//! Prometheus remote read handler.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/remote_read.go

use std::sync::Arc;

use mimir_common::http_util::{
    parse_proto_reader, serialize_proto_response, CompressionType, HttpResponse,
};
use mimir_proto::compat::{
    from_float_histogram_to_histogram_proto, from_histogram_to_histogram_proto,
};
use mimir_proto::cortexpb::{LabelPair, Sample, TimeSeries};
use mimir_storage::series::{Annotations, Series, SeriesSet};
use mimir_tsdb::chunkenc::{self, EncodedChunk, Encoding, ValueType};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use prost::Message;

pub const MAX_REMOTE_READ_QUERY_SIZE: usize = 1024 * 1024;
pub const MAX_REMOTE_READ_FRAME_BYTES: usize = 1024 * 1024;
pub const STATUS_CLIENT_CLOSED_REQUEST: u16 = 499;

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum ReadResponseType {
    Samples = 0,
    StreamedXorChunks = 1,
}

#[derive(Clone, PartialEq, Message)]
pub struct ReadRequest {
    #[prost(message, repeated, tag = "1")]
    pub queries: Vec<Query>,
    #[prost(
        enumeration = "ReadResponseType",
        repeated,
        packed = "false",
        tag = "2"
    )]
    pub accepted_response_types: Vec<i32>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Query {
    #[prost(int64, tag = "1")]
    pub start_timestamp_ms: i64,
    #[prost(int64, tag = "2")]
    pub end_timestamp_ms: i64,
    #[prost(message, repeated, tag = "3")]
    pub matchers: Vec<RemoteLabelMatcher>,
    #[prost(message, optional, tag = "4")]
    pub hints: Option<ReadHints>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RemoteLabelMatcher {
    #[prost(int32, tag = "1")]
    pub r#type: i32,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(string, tag = "3")]
    pub value: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ReadHints {
    #[prost(int64, tag = "1")]
    pub step_ms: i64,
    #[prost(string, tag = "2")]
    pub func: String,
    #[prost(int64, tag = "3")]
    pub start_ms: i64,
    #[prost(int64, tag = "4")]
    pub end_ms: i64,
    #[prost(string, repeated, tag = "5")]
    pub grouping: Vec<String>,
    #[prost(bool, tag = "6")]
    pub by: bool,
    #[prost(int64, tag = "7")]
    pub range_ms: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ReadResponse {
    #[prost(message, repeated, tag = "1")]
    pub results: Vec<QueryResult>,
}

#[derive(Clone, PartialEq, Message)]
pub struct QueryResult {
    #[prost(message, repeated, tag = "1")]
    pub timeseries: Vec<TimeSeries>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChunkedReadResponse {
    #[prost(message, repeated, tag = "1")]
    pub chunked_series: Vec<ChunkedSeries>,
    #[prost(int64, tag = "2")]
    pub query_index: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChunkedSeries {
    #[prost(message, repeated, tag = "1")]
    pub labels: Vec<LabelPair>,
    #[prost(message, repeated, tag = "2")]
    pub chunks: Vec<RemoteChunk>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RemoteChunk {
    #[prost(int64, tag = "1")]
    pub min_time_ms: i64,
    #[prost(int64, tag = "2")]
    pub max_time_ms: i64,
    #[prost(int32, tag = "3")]
    pub r#type: i32,
    #[prost(bytes, tag = "4")]
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, Default)]
pub struct QueryPlan {
    pub start: i64,
    pub end: i64,
    pub min_t: i64,
    pub max_t: i64,
    pub matchers: Vec<LabelMatcher>,
    pub hints: mimir_storage::lazyquery::SelectHints,
}

pub fn query_from_remote_read_query(query: &Query) -> Result<QueryPlan, String> {
    let mut matchers = Vec::with_capacity(query.matchers.len());
    for matcher in &query.matchers {
        let match_type = match matcher.r#type {
            0 => MatchType::Equal,
            1 => MatchType::NotEqual,
            2 => MatchType::RegexMatch,
            3 => MatchType::RegexNotMatch,
            _ => return Err("invalid matcher type".to_string()),
        };
        matchers.push(
            LabelMatcher::new(match_type, matcher.name.clone(), matcher.value.clone())
                .map_err(|err| err.to_string())?,
        );
    }

    let mut hints = mimir_storage::lazyquery::SelectHints {
        start: query.start_timestamp_ms,
        end: query.end_timestamp_ms,
        ..Default::default()
    };
    let mut min_t = query.start_timestamp_ms;
    let mut max_t = query.end_timestamp_ms;
    if let Some(read_hints) = &query.hints {
        if read_hints.start_ms > 0 {
            hints.start = read_hints.start_ms;
            min_t = read_hints.start_ms;
        }
        if read_hints.end_ms > 0 {
            hints.end = read_hints.end_ms;
            max_t = read_hints.end_ms;
        }
    }
    Ok(QueryPlan {
        start: query.start_timestamp_ms,
        end: query.end_timestamp_ms,
        min_t,
        max_t,
        matchers,
        hints,
    })
}

pub fn negotiate_response_type(accepted: &[i32]) -> Result<ReadResponseType, String> {
    if accepted.is_empty() {
        return Ok(ReadResponseType::Samples);
    }
    for value in accepted {
        match value {
            0 => return Ok(ReadResponseType::Samples),
            1 => return Ok(ReadResponseType::StreamedXorChunks),
            _ => {}
        }
    }
    let mut requested = String::from("[");
    for (idx, value) in accepted.iter().enumerate() {
        if idx > 0 {
            requested.push(' ');
        }
        requested.push_str(&value.to_string());
    }
    requested.push(']');
    Err(format!(
        "server does not support any of the requested response types: {requested}; supported: map[SAMPLES:{{}} STREAMED_XOR_CHUNKS:{{}}]"
    ))
}

pub fn remote_read_error_status_code(err: &str) -> u16 {
    let lower = err.to_ascii_lowercase();
    if lower.contains("context canceled") {
        STATUS_CLIENT_CLOSED_REQUEST
    } else if lower.contains("(err-mimir-max-")
        || lower.contains("the query time range exceeds the limit")
        || lower.contains("the query hit the max")
        || lower.contains("exceeded the maximum")
        || lower.contains("limit exceeded")
        || lower.contains("max_fetched_")
        || lower.contains("max_estimated_")
        || lower.contains("max_query_")
    {
        400
    } else {
        500
    }
}

pub fn remote_read_error_status_code_from_err(err: &(dyn std::error::Error + 'static)) -> u16 {
    if mimir_common::errors::error_has_context_error(
        err,
        mimir_common::errors::ContextError::Canceled,
    ) {
        return STATUS_CLIENT_CLOSED_REQUEST;
    }
    if mimir_config::limits::is_limit_error(err)
        || err
            .downcast_ref::<mimir_proto::client::streaming::LimitError>()
            .is_some()
    {
        return 400;
    }
    remote_read_error_status_code(&err.to_string())
}

pub fn labels_to_prompb(labels: &Labels) -> Vec<LabelPair> {
    labels
        .iter()
        .map(|(name, value)| LabelPair::from_strs(name, value))
        .collect()
}

fn is_stale_nan(value: f64) -> bool {
    value.to_bits() == chunkenc::STALE_NAN_BITS
}

fn equivalent_histogram_count(histogram: &mimir_proto::compat::PromHistogram) -> u64 {
    let size = 168
        + (histogram.positive_spans.len()
            + histogram.negative_spans.len()
            + histogram.positive_buckets.len()
            + histogram.negative_buckets.len()
            + histogram.custom_values.len())
            * 8;
    ((size as u64) + 8) / 16
}

fn equivalent_float_histogram_count(histogram: &mimir_proto::compat::PromFloatHistogram) -> u64 {
    let size = 168
        + (histogram.positive_spans.len()
            + histogram.negative_spans.len()
            + histogram.positive_buckets.len()
            + histogram.negative_buckets.len()
            + histogram.custom_values.len())
            * 8;
    ((size as u64) + 8) / 16
}

fn equivalent_tsdb_histogram_count(histogram: &chunkenc::Histogram) -> u64 {
    let size = 168
        + (histogram.positive_spans.len()
            + histogram.negative_spans.len()
            + histogram.positive_buckets.len()
            + histogram.negative_buckets.len()
            + histogram.custom_values.len())
            * 8;
    ((size as u64) + 8) / 16
}

fn equivalent_tsdb_float_histogram_count(histogram: &chunkenc::FloatHistogram) -> u64 {
    ((histogram.size() as u64) + 8) / 16
}

pub fn series_set_to_query_result(
    set: &mut dyn SeriesSet,
    filter_start_ms: i64,
    filter_end_ms: i64,
) -> (QueryResult, u64, u64, Option<String>) {
    let mut result = QueryResult::default();
    let mut physical = 0_u64;
    let mut equivalent = 0_u64;
    while set.next() {
        let Some(series) = set.at() else {
            break;
        };
        let mut samples = Vec::new();
        let mut histograms = Vec::new();
        let mut iter = series.iterator();
        loop {
            match iter.next() {
                ValueType::None => break,
                ValueType::Float => {
                    let (t, v) = iter.at();
                    if t < filter_start_ms || t > filter_end_ms {
                        continue;
                    }
                    samples.push(Sample {
                        value: v,
                        timestamp_ms: t,
                    });
                    if !is_stale_nan(v) {
                        physical += 1;
                        equivalent += 1;
                    }
                }
                ValueType::Histogram => {
                    let (t, h) = iter.at_histogram();
                    if t < filter_start_ms || t > filter_end_ms {
                        continue;
                    }
                    let count = equivalent_histogram_count(&h);
                    let proto = from_histogram_to_histogram_proto(t, &h);
                    if !is_stale_nan(h.sum) {
                        physical += count;
                        equivalent += count;
                    }
                    histograms.push(proto);
                }
                ValueType::FloatHistogram => {
                    let (t, h) = iter.at_float_histogram();
                    if t < filter_start_ms || t > filter_end_ms {
                        continue;
                    }
                    let count = equivalent_float_histogram_count(&h);
                    let proto = from_float_histogram_to_histogram_proto(t, &h);
                    if !is_stale_nan(h.sum) {
                        physical += count;
                        equivalent += count;
                    }
                    histograms.push(proto);
                }
            }
        }
        if let Some(err) = iter.err() {
            return (result, physical, equivalent, Some(err.to_string()));
        }
        result.timeseries.push(TimeSeries {
            labels: labels_to_prompb(&series.labels()),
            samples,
            histograms,
            ..Default::default()
        });
    }
    (
        result,
        physical,
        equivalent,
        set.err().map(|err| err.to_string()),
    )
}

fn decode_chunk(chunk: &EncodedChunk, min_t_ms: i64, max_t_ms: i64) -> (u64, u64, Option<String>) {
    let mut physical = 0_u64;
    let mut equivalent = 0_u64;
    let mut histogram_weight = 0_u64;
    let mut have_histogram_weight = false;

    fn account_float(value: f64, physical: &mut u64, equivalent: &mut u64) {
        if !is_stale_nan(value) {
            *physical += 1;
            *equivalent += 1;
        }
    }

    fn account_histogram(
        sum: f64,
        weight: u64,
        physical: &mut u64,
        equivalent: &mut u64,
        histogram_weight: &mut u64,
        have_histogram_weight: &mut bool,
    ) -> bool {
        if is_stale_nan(sum) {
            return false;
        }
        if !*have_histogram_weight {
            *histogram_weight = weight;
            *have_histogram_weight = true;
        }
        *physical += *histogram_weight;
        *equivalent += *histogram_weight;
        true
    }

    macro_rules! count_float {
        ($t:expr, $value:expr) => {{
            let t = $t;
            if t >= min_t_ms && t <= max_t_ms {
                account_float($value, &mut physical, &mut equivalent);
            }
        }};
    }

    macro_rules! count_histogram {
        ($t:expr, $histogram:expr, $weight:expr) => {{
            let t = $t;
            if t >= min_t_ms && t <= max_t_ms {
                account_histogram(
                    $histogram.sum,
                    $weight,
                    &mut physical,
                    &mut equivalent,
                    &mut histogram_weight,
                    &mut have_histogram_weight,
                );
            }
        }};
    }

    let mut decode = || -> Result<(), String> {
        match chunk {
            EncodedChunk::Xor(c) => {
                let mut iter = c.iter();
                while let Some((t, v)) = iter.next_sample().map_err(|err| err.to_string())? {
                    count_float!(t, v);
                }
                Ok(())
            }
            EncodedChunk::Xor2(c) => {
                let mut iter = c.iter();
                while let Some((t, v)) = iter.next_sample().map_err(|err| err.to_string())? {
                    count_float!(t, v);
                }
                Ok(())
            }
            EncodedChunk::Histogram(c) => {
                let mut iter = c.iter();
                while let Some((t, h)) = iter.next_histogram().map_err(|err| err.to_string())? {
                    let weight = equivalent_tsdb_histogram_count(&h);
                    count_histogram!(t, h, weight);
                }
                Ok(())
            }
            EncodedChunk::HistogramSt(c) => {
                let mut iter = c.iter();
                while let Some((t, h)) = iter.next_histogram().map_err(|err| err.to_string())? {
                    let weight = equivalent_tsdb_histogram_count(&h);
                    count_histogram!(t, h, weight);
                }
                Ok(())
            }
            EncodedChunk::FloatHistogram(c) => {
                let mut iter = c.iter();
                while let Some((t, fh)) =
                    iter.next_float_histogram().map_err(|err| err.to_string())?
                {
                    let weight = equivalent_tsdb_float_histogram_count(&fh);
                    count_histogram!(t, fh, weight);
                }
                Ok(())
            }
            EncodedChunk::FloatHistogramSt(c) => {
                let mut iter = c.iter();
                while let Some((t, fh)) =
                    iter.next_float_histogram().map_err(|err| err.to_string())?
                {
                    let weight = equivalent_tsdb_float_histogram_count(&fh);
                    count_histogram!(t, fh, weight);
                }
                Ok(())
            }
        }
    };
    match decode() {
        Ok(()) => (physical, equivalent, None),
        Err(err) => (physical, equivalent, Some(err)),
    }
}

pub fn sample_counts_for_chunk(
    chunk: &EncodedChunk,
    min_t_ms: i64,
    max_t_ms: i64,
) -> (u64, u64, Option<String>) {
    decode_chunk(chunk, min_t_ms, max_t_ms)
}

pub fn initialized_frame_bytes_remaining(max_bytes_in_frame: usize, labels: &[LabelPair]) -> isize {
    max_bytes_in_frame as isize
        - labels
            .iter()
            .map(|label| label.encoded_len() as isize)
            .sum::<isize>()
}

pub fn build_chunk_frame(
    query_index: usize,
    labels: Vec<LabelPair>,
    chunks: Vec<RemoteChunk>,
) -> Result<Vec<u8>, String> {
    let response = ChunkedReadResponse {
        chunked_series: vec![ChunkedSeries { labels, chunks }],
        query_index: query_index as i64,
    };
    Ok(response.encode_to_vec())
}

pub fn write_chunked_frame(out: &mut Vec<u8>, frame: &[u8]) {
    if frame.is_empty() {
        return;
    }
    let mut length = [0u8; 10];
    let mut value = frame.len() as u64;
    let mut index = 0;
    while value >= 0x80 {
        length[index] = (value as u8) | 0x80;
        value >>= 7;
        index += 1;
    }
    length[index] = value as u8;
    index += 1;
    out.extend_from_slice(&length[..index]);
    let crc = crc32c::crc32c(frame);
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(frame);
}

pub fn read_chunked_frames(data: &[u8], max_frame_len: usize) -> Result<Vec<Vec<u8>>, String> {
    let mut frames = Vec::new();
    let mut offset = 0usize;
    while offset < data.len() {
        let mut length = 0u64;
        let mut shift = 0u32;
        loop {
            let byte = *data
                .get(offset)
                .ok_or_else(|| "unexpected end of chunked response".to_string())?;
            offset += 1;
            length |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift >= 64 {
                return Err("invalid chunk length varint".to_string());
            }
        }
        if length > max_frame_len as u64 {
            return Err(format!(
                "chunked response frame size {} exceeds limit {max_frame_len}",
                length
            ));
        }
        let length = length as usize;
        let crc_bytes = data
            .get(offset..offset + 4)
            .ok_or_else(|| "unexpected end of chunked response checksum".to_string())?;
        offset += 4;
        let expected_crc =
            u32::from_be_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
        let frame = data
            .get(offset..offset + length)
            .ok_or_else(|| "unexpected end of chunked response frame".to_string())?;
        offset += length;
        if crc32c::crc32c(frame) != expected_crc {
            return Err("chunked response checksum mismatch".to_string());
        }
        frames.push(frame.to_vec());
    }
    Ok(frames)
}

pub trait RemoteReadQuerier: Send {
    fn select(
        &self,
        sort_series: bool,
        hints: &mimir_storage::lazyquery::SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet>;
    fn close(&self) -> Result<(), String>;
}

pub trait RemoteReadQueryable: Send + Sync {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn RemoteReadQuerier>, String>;
    fn chunk_querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn RemoteReadChunkQuerier>, String>;
}

#[derive(Clone, Debug)]
pub struct RemoteChunkMeta {
    pub min_time: i64,
    pub max_time: i64,
    pub chunk: EncodedChunk,
}

pub trait RemoteChunkSeries: Send + Sync {
    fn labels(&self) -> Labels;
    fn chunks(&self) -> Result<Vec<RemoteChunkMeta>, String>;
}

pub trait RemoteChunkSeriesSet: Send {
    fn next(&mut self) -> bool;
    fn at(&mut self) -> Option<Arc<dyn RemoteChunkSeries>>;
    fn err(&self) -> Option<String>;
}

pub trait RemoteReadBody: Send {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize>;
}

pub trait RemoteReadChunkQuerier: Send {
    fn select(
        &self,
        sort_series: bool,
        hints: &mimir_storage::lazyquery::SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn RemoteChunkSeriesSet>;
    fn close(&self) -> Result<(), String>;
}

pub struct ArcSeries(pub Arc<dyn Series>);
impl Series for ArcSeries {
    fn labels(&self) -> Labels {
        self.0.labels()
    }
    fn iterator(&self) -> Box<dyn mimir_storage::series::SeriesIterator> {
        self.0.iterator()
    }
}

fn query_sample_result(
    queryable: &dyn RemoteReadQueryable,
    stats: &Option<Arc<crate::stats::SafeStats>>,
    query: &Query,
) -> Result<QueryResult, String> {
    let plan = query_from_remote_read_query(query)?;
    let querier = queryable.querier(plan.start, plan.end)?;
    let mut set = querier.select(false, &plan.hints, &plan.matchers);
    let (result, physical, equivalent, err) =
        series_set_to_query_result(set.as_mut(), plan.min_t, plan.max_t);
    if let Some(stats) = stats {
        stats.add_physical_samples_read(physical);
        stats.add_equivalent_samples_read(equivalent);
    }
    let _ = querier.close();
    if let Some(err) = err {
        return Err(err);
    }
    Ok(result)
}

pub struct RemoteReadSamples<'a> {
    queryable: &'a dyn RemoteReadQueryable,
    stats: Option<Arc<crate::stats::SafeStats>>,
    max_concurrency: usize,
}

impl<'a> RemoteReadSamples<'a> {
    pub fn new(
        queryable: &'a dyn RemoteReadQueryable,
        stats: Option<Arc<crate::stats::SafeStats>>,
        max_concurrency: usize,
    ) -> Self {
        Self {
            queryable,
            stats,
            max_concurrency,
        }
    }

    pub fn execute(&self, request: &ReadRequest) -> Result<Vec<u8>, String> {
        let jobs = request.queries.len();
        if jobs == 0 {
            return Ok(ReadResponse::default().encode_to_vec());
        }
        let workers = if self.max_concurrency == 0 {
            jobs
        } else {
            self.max_concurrency.min(jobs)
        };
        let next = std::sync::atomic::AtomicUsize::new(0);
        let results = parking_lot::Mutex::new(
            (0..jobs)
                .map(|_| None)
                .collect::<Vec<Option<Result<QueryResult, String>>>>(),
        );
        let query_ctx = mimir_proto::client::streaming::QueryContextSnapshot::capture();
        let trace_ctx = mimir_common::tracing::current_propagation_context();
        let runtime = tokio::runtime::Handle::try_current().ok();
        std::thread::scope(|scope| {
            for _ in 0..workers {
                let next = &next;
                let results = &results;
                let stats = &self.stats;
                let query_ctx = &query_ctx;
                let trace_ctx = trace_ctx.clone();
                let runtime = runtime.clone();
                scope.spawn(move || {
                    let _entered = runtime.as_ref().map(tokio::runtime::Handle::enter);
                    mimir_common::tracing::with_sync_trace_context(
                        trace_ctx.unwrap_or_default(),
                        || {
                            query_ctx.sync_scope(|| loop {
                                let idx = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                if idx >= jobs {
                                    break;
                                }
                                let result = query_sample_result(
                                    self.queryable,
                                    stats,
                                    &request.queries[idx],
                                );
                                results.lock()[idx] = Some(result);
                            })
                        },
                    )
                });
            }
        });

        let mut response = ReadResponse {
            results: Vec::with_capacity(jobs),
        };
        for slot in results.into_inner() {
            match slot {
                Some(Ok(result)) => response.results.push(result),
                Some(Err(err)) => return Err(err),
                None => return Err("remote read query did not complete".to_string()),
            }
        }
        Ok(response.encode_to_vec())
    }
}

fn encoding_to_prompb(encoding: Encoding) -> i32 {
    match encoding {
        Encoding::None => 0,
        Encoding::Xor => 1,
        Encoding::Histogram => 2,
        Encoding::FloatHistogram => 3,
        Encoding::Xor2 => 4,
        Encoding::HistogramSt => 5,
        Encoding::FloatHistogramSt => 6,
    }
}

struct EmptyChunkSeriesSet;

impl RemoteChunkSeriesSet for EmptyChunkSeriesSet {
    fn next(&mut self) -> bool {
        false
    }
    fn at(&mut self) -> Option<Arc<dyn RemoteChunkSeries>> {
        None
    }
    fn err(&self) -> Option<String> {
        None
    }
}

struct StreamingQuery {
    index: usize,
    min_t: i64,
    max_t: i64,
    querier: Box<dyn RemoteReadChunkQuerier>,
    set: Box<dyn RemoteChunkSeriesSet>,
}

struct ActiveSeries {
    index: usize,
    min_t: i64,
    max_t: i64,
    labels: Vec<LabelPair>,
    label_bytes: usize,
    remaining_chunks: std::vec::IntoIter<RemoteChunkMeta>,
}

/// Streaming remote-read body. It owns the per-query chunk sets and produces
/// one bounded frame at a time instead of buffering the whole response.
pub struct RemoteReadStreamBody {
    queries: std::collections::VecDeque<StreamingQuery>,
    current: Option<StreamingQuery>,
    active_series: Option<ActiveSeries>,
    max_bytes_in_frame: usize,
    stats: Option<Arc<crate::stats::SafeStats>>,
    frame: Vec<u8>,
    frame_offset: usize,
    done: bool,
}

impl RemoteReadStreamBody {
    fn new(
        request: ReadRequest,
        queryable: &dyn RemoteReadQueryable,
        max_bytes_in_frame: usize,
        stats: Option<Arc<crate::stats::SafeStats>>,
    ) -> Result<Self, String> {
        let mut queries = std::collections::VecDeque::with_capacity(request.queries.len());
        for (index, query) in request.queries.iter().enumerate() {
            let plan = query_from_remote_read_query(query)?;
            let querier = queryable.chunk_querier(plan.start, plan.end)?;
            let set = querier.select(true, &plan.hints, &plan.matchers);
            queries.push_back(StreamingQuery {
                index,
                min_t: plan.min_t,
                max_t: plan.max_t,
                querier,
                set,
            });
        }
        Ok(Self {
            queries,
            current: None,
            active_series: None,
            max_bytes_in_frame,
            stats,
            frame: Vec::new(),
            frame_offset: 0,
            done: false,
        })
    }

    fn fill_frame(&mut self) -> Result<(), String> {
        loop {
            if let Some(mut active) = self.active_series.take() {
                let mut used = active.label_bytes;
                let mut chunks = Vec::new();
                while let Some(chunk) = active.remaining_chunks.next() {
                    let (physical, equivalent, err) =
                        sample_counts_for_chunk(&chunk.chunk, active.min_t, active.max_t);
                    if let Some(stats) = &self.stats {
                        stats.add_physical_samples_read(physical);
                        stats.add_equivalent_samples_read(equivalent);
                    }
                    if let Some(err) = err {
                        return Err(format!("compute sample counts: {err}"));
                    }
                    let chunk = RemoteChunk {
                        min_time_ms: chunk.min_time,
                        max_time_ms: chunk.max_time,
                        r#type: encoding_to_prompb(chunk.chunk.encoding()),
                        data: chunk.chunk.as_bytes().to_vec(),
                    };
                    used += chunk.encoded_len();
                    chunks.push(chunk);
                    if used >= self.max_bytes_in_frame {
                        let has_more = active.remaining_chunks.len() > 0;
                        let index = active.index;
                        let labels = if has_more {
                            active.labels.clone()
                        } else {
                            std::mem::take(&mut active.labels)
                        };
                        if has_more {
                            self.active_series = Some(active);
                        }
                        self.write_frame(index, labels, chunks)?;
                        return Ok(());
                    }
                }
                if !chunks.is_empty() {
                    self.write_frame(active.index, active.labels, chunks)?;
                    return Ok(());
                }
                continue;
            }

            if self.current.is_none() {
                self.current = self.queries.pop_front();
                if self.current.is_none() {
                    self.done = true;
                    return Ok(());
                }
            }
            let (mut set, index, min_t, max_t) = {
                let Some(current) = self.current.as_mut() else {
                    continue;
                };
                let set = std::mem::replace(&mut current.set, Box::new(EmptyChunkSeriesSet));
                (set, current.index, current.min_t, current.max_t)
            };
            if !set.next() {
                if let Some(err) = set.err() {
                    return Err(err);
                }
                if let Some(current) = self.current.take() {
                    let _ = current.querier.close();
                }
                continue;
            }
            let series = set.at();
            if let Some(current) = self.current.as_mut() {
                current.set = set;
            }
            let Some(series) = series else {
                continue;
            };
            let series_chunks = series.chunks()?;
            if series_chunks.is_empty() {
                continue;
            }
            let labels = labels_to_prompb(&series.labels());
            let label_bytes = labels
                .iter()
                .map(|label| label.encoded_len())
                .sum::<usize>();
            self.active_series = Some(ActiveSeries {
                index,
                min_t,
                max_t,
                labels,
                label_bytes,
                remaining_chunks: series_chunks.into_iter(),
            });
        }
    }

    fn write_frame(
        &mut self,
        index: usize,
        labels: Vec<LabelPair>,
        chunks: Vec<RemoteChunk>,
    ) -> Result<(), String> {
        let frame = build_chunk_frame(index, labels, chunks)?;
        write_chunked_frame(&mut self.frame, &frame);
        self.frame_offset = 0;
        Ok(())
    }
}

impl std::io::Read for RemoteReadStreamBody {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.frame_offset >= self.frame.len() && !self.done {
            self.frame.clear();
            self.frame_offset = 0;
            self.fill_frame().map_err(std::io::Error::other)?;
        }
        if self.frame_offset >= self.frame.len() {
            return Ok(0);
        }
        let count = (self.frame.len() - self.frame_offset).min(buf.len());
        buf[..count].copy_from_slice(&self.frame[self.frame_offset..self.frame_offset + count]);
        self.frame_offset += count;
        Ok(count)
    }
}

pub fn handle_remote_read_streaming(
    request_body: &[u8],
    queryable: &dyn RemoteReadQueryable,
    max_bytes_in_frame: usize,
    max_concurrency: usize,
    stats: Option<Arc<crate::stats::SafeStats>>,
) -> HttpResponse {
    let mut response = HttpResponse::new();
    let request: ReadRequest = match parse_proto_reader(
        &mut &request_body[..],
        request_body.len(),
        MAX_REMOTE_READ_QUERY_SIZE,
        CompressionType::RawSnappy,
    ) {
        Ok((_, request)) => request,
        Err(err) => {
            response.status = 400;
            response.body = err.into_bytes();
            return response;
        }
    };
    let response_type = match negotiate_response_type(&request.accepted_response_types) {
        Ok(response_type) => response_type,
        Err(err) => {
            response.status = 400;
            response.body = err.into_bytes();
            return response;
        }
    };

    if response_type == ReadResponseType::StreamedXorChunks {
        response.headers.insert(
            "Content-Type".into(),
            crate::api::CONTENT_TYPE_REMOTE_READ_STREAMED_CHUNKS.into(),
        );
        let body = match RemoteReadStreamBody::new(request, queryable, max_bytes_in_frame, stats) {
            Ok(body) => body,
            Err(err) => {
                response.status = remote_read_error_status_code(&err);
                response.headers.insert(
                    "Content-Type".into(),
                    mimir_common::http_util::CONTENT_TYPE_TEXT.into(),
                );
                response.body = err.into_bytes();
                return response;
            }
        };
        response.body_stream = Some(Box::new(body));
        return response;
    }

    match response_type {
        ReadResponseType::Samples => {
            let plan = RemoteReadSamples::new(queryable, stats, max_concurrency);
            match plan.execute(&request) {
                Ok(body) => match snap::raw::Encoder::new().compress_vec(&body) {
                    Ok(compressed) => {
                        response
                            .headers
                            .insert("Content-Type".into(), "application/x-protobuf".into());
                        response
                            .headers
                            .insert("Content-Encoding".into(), "snappy".into());
                        response.body = compressed;
                    }
                    Err(err) => {
                        response.status = 500;
                        response.headers.insert(
                            "Content-Type".into(),
                            mimir_common::http_util::CONTENT_TYPE_TEXT.into(),
                        );
                        response.body = format!("snappy encoding: {err}").into_bytes();
                    }
                },
                Err(err) => {
                    response.status = remote_read_error_status_code(&err);
                    response.headers.insert(
                        "Content-Type".into(),
                        mimir_common::http_util::CONTENT_TYPE_TEXT.into(),
                    );
                    response.body = err.into_bytes();
                }
            }
        }
        ReadResponseType::StreamedXorChunks => {
            unreachable!("streaming responses returned above")
        }
    }
    response
}

pub fn handle_remote_read(
    request_body: &[u8],
    queryable: &dyn RemoteReadQueryable,
    max_bytes_in_frame: usize,
    max_concurrency: usize,
    stats: Option<Arc<crate::stats::SafeStats>>,
) -> HttpResponse {
    let mut response = handle_remote_read_streaming(
        request_body,
        queryable,
        max_bytes_in_frame,
        max_concurrency,
        stats,
    );
    if let Some(mut body) = response.body_stream.take() {
        let mut buf = Vec::new();
        let mut chunk = [0_u8; 64 * 1024];
        loop {
            match body.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
                Err(err) => {
                    response.status = remote_read_error_status_code(&err.to_string());
                    response.headers.insert(
                        "Content-Type".into(),
                        mimir_common::http_util::CONTENT_TYPE_TEXT.into(),
                    );
                    response.body = err.to_string().into_bytes();
                    return response;
                }
            }
        }
        response.body = buf;
    }
    response
}

pub fn serialize_read_response<M: Message>(response: &M) -> Result<Vec<u8>, String> {
    serialize_proto_response(
        &mut HttpResponse::new(),
        response,
        CompressionType::RawSnappy,
    )?;
    Ok(Vec::new())
}

#[allow(dead_code)]
fn _annotations(a: &Annotations) -> usize {
    a.len()
}

#[cfg(test)]
mod samples_trace_propagation_tests {
    use super::*;
    use mimir_common::tracing::TraceContext;
    use mimir_storage::series::ConcreteSeriesSet;

    type CapturedSamples =
        Arc<parking_lot::Mutex<Vec<(std::thread::ThreadId, Option<TraceContext>)>>>;

    struct CaptureSamplesQueryable {
        captured: CapturedSamples,
    }

    struct CaptureSamplesQuerier {
        captured: CapturedSamples,
    }

    impl RemoteReadQueryable for CaptureSamplesQueryable {
        fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn RemoteReadQuerier>, String> {
            Ok(Box::new(CaptureSamplesQuerier {
                captured: Arc::clone(&self.captured),
            }))
        }

        fn chunk_querier(
            &self,
            _mint: i64,
            _maxt: i64,
        ) -> Result<Box<dyn RemoteReadChunkQuerier>, String> {
            unreachable!("default SAMPLES read must not use chunk_querier")
        }
    }

    impl RemoteReadQuerier for CaptureSamplesQuerier {
        fn select(
            &self,
            _sort_series: bool,
            _hints: &mimir_storage::lazyquery::SelectHints,
            _matchers: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            self.captured.lock().push((
                std::thread::current().id(),
                mimir_common::tracing::current_propagation_context(),
            ));
            Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
        }

        fn close(&self) -> Result<(), String> {
            Ok(())
        }
    }

    fn encoded_default_samples_request() -> Vec<u8> {
        let req = ReadRequest {
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10_000,
                matchers: vec![RemoteLabelMatcher {
                    r#type: 0,
                    name: "job".to_string(),
                    value: "demo".to_string(),
                }],
                hints: None,
            }],
            accepted_response_types: Vec::new(), // omitted => default SAMPLES
        };
        snap::raw::Encoder::new()
            .compress_vec(&req.encode_to_vec())
            .unwrap()
    }

    #[test]
    fn default_samples_remote_read_propagates_trace_and_baggage_only_across_scoped_worker() {
        let caller_tid = std::thread::current().id();
        let body = encoded_default_samples_request();

        // 1. Traced request with valid trace/span + tracestate + baggage.
        let traced = TraceContext {
            trace_id: [0x55; 16],
            span_id: [0x66; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("v=1".to_string()),
            baggage: Some("tenant=samples,role=reader".to_string()),
        };
        let captured = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let q = CaptureSamplesQueryable {
            captured: Arc::clone(&captured),
        };
        let resp = mimir_common::tracing::with_sync_trace_context(traced.clone(), || {
            handle_remote_read_streaming(&body, &q, MAX_REMOTE_READ_FRAME_BYTES, 2, None)
        });
        assert_eq!(resp.status, 200);
        assert!(resp.body_stream.is_none());
        let seen = captured.lock().clone();
        assert_eq!(seen.len(), 1);
        assert_ne!(
            seen[0].0, caller_tid,
            "SAMPLES query runs on a scoped worker thread"
        );
        assert_eq!(seen[0].1.as_ref(), Some(&traced));

        // 2. Baggage-only request (invalid trace/span IDs, non-empty baggage).
        let baggage_only = TraceContext {
            baggage: Some("env=baggage-only".to_string()),
            ..TraceContext::default()
        };
        captured.lock().clear();
        let resp = mimir_common::tracing::with_sync_trace_context(baggage_only.clone(), || {
            handle_remote_read_streaming(&body, &q, MAX_REMOTE_READ_FRAME_BYTES, 2, None)
        });
        assert_eq!(resp.status, 200);
        let seen = captured.lock().clone();
        assert_eq!(seen.len(), 1);
        assert_ne!(seen[0].0, caller_tid);
        assert_eq!(seen[0].1.as_ref(), Some(&baggage_only));

        // 3. Untraced request stays None.
        captured.lock().clear();
        let resp = handle_remote_read_streaming(&body, &q, MAX_REMOTE_READ_FRAME_BYTES, 2, None);
        assert_eq!(resp.status, 200);
        let seen = captured.lock().clone();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].1, None);
    }
}

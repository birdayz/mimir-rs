//! Output side of the `Series` stream: either fully materialised `SeriesResponse` structs or raw,
//! pre-encoded wire frames.
//!
//! Ported from the response construction in github.com/grafana/mimir/pkg/storegateway/bucket.go
//! (`streamingSeriesSetForBlocks` / `sendStreamingSeriesLabelsAndStats` / `sendStreamingChunks`).

use std::time::{Duration, Instant};

use bytes::Bytes;
use mimir_proto::storepb::{
    new_streaming_chunks_response, new_streaming_series_response, AggrChunk, SeriesResponse,
    StreamingChunks, StreamingChunksBatch, StreamingSeries, StreamingSeriesBatch,
};
use mimir_proto::storepb_enc::{ChunkPart, SeriesBatchEncoder};
use mimir_tsdb::labels::Labels;
use prost::Message as _;

use crate::bucket::{check_canceled, CancelFn};

/// Series encoded between two cancellation probes.
const CANCEL_CHECK_EVERY: usize = 64;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SinkDurations {
    pub(crate) encode: Duration,
    pub(crate) send: Duration,
}

pub(crate) trait SeriesSink {
    /// Hints, stats and estimate messages: tiny, built as structs by every sink.
    fn send_response(&mut self, resp: SeriesResponse) -> Result<(), String>;
    /// Sends `series` as one streaming-series batch and leaves it empty.
    /// Probes `is_canceled` every `CANCEL_CHECK_EVERY` series and drops the unfinished batch
    /// (sending nothing) once it is canceled.
    fn send_series_batch(
        &mut self,
        series: &mut Vec<Labels>,
        is_end: bool,
        is_canceled: &CancelFn,
    ) -> Result<(), String>;
    fn push_chunk_parts(&mut self, series_index: u64, parts: &[ChunkPart<'_>]);
    fn buffered_chunk_series(&self) -> usize;
    /// Sends the buffered chunks as one streaming-chunks batch; no-op when nothing is buffered.
    fn flush_chunks(&mut self) -> Result<(), String>;
    fn take_durations(&mut self) -> SinkDurations;
}

fn timed_send<T>(
    durations: &mut SinkDurations,
    send: &mut dyn FnMut(T) -> Result<(), String>,
    message: T,
) -> Result<(), String> {
    let start = Instant::now();
    let result = send(message);
    durations.send += start.elapsed();
    result
}

/// Sink producing `SeriesResponse` structs.
pub(crate) struct StructSeriesSink<'a> {
    send: &'a mut dyn FnMut(SeriesResponse) -> Result<(), String>,
    chunks: Vec<StreamingChunks>,
    durations: SinkDurations,
}

impl<'a> StructSeriesSink<'a> {
    pub(crate) fn new(send: &'a mut dyn FnMut(SeriesResponse) -> Result<(), String>) -> Self {
        Self {
            send,
            chunks: Vec::new(),
            durations: SinkDurations::default(),
        }
    }
}

impl SeriesSink for StructSeriesSink<'_> {
    fn send_response(&mut self, resp: SeriesResponse) -> Result<(), String> {
        timed_send(&mut self.durations, &mut *self.send, resp)
    }

    fn send_series_batch(
        &mut self,
        series: &mut Vec<Labels>,
        is_end: bool,
        is_canceled: &CancelFn,
    ) -> Result<(), String> {
        let encode_start = Instant::now();
        let mut batch = Vec::with_capacity(series.len());
        for (i, lset) in series.drain(..).enumerate() {
            if i % CANCEL_CHECK_EVERY == 0 {
                check_canceled(is_canceled)?;
            }
            batch.push(StreamingSeries {
                labels: lset
                    .iter()
                    .map(|(name, value)| mimir_proto::compat::LabelAdapter {
                        name: name.to_string(),
                        value: value.to_string(),
                    })
                    .collect(),
            });
        }
        let resp = new_streaming_series_response(StreamingSeriesBatch {
            series: batch,
            is_end_of_series_stream: is_end,
        });
        self.durations.encode += encode_start.elapsed();
        timed_send(&mut self.durations, &mut *self.send, resp)
    }

    fn push_chunk_parts(&mut self, series_index: u64, parts: &[ChunkPart<'_>]) {
        self.chunks.push(StreamingChunks {
            series_index,
            chunks: parts
                .iter()
                .map(|p| AggrChunk {
                    min_time: p.min_time,
                    max_time: p.max_time,
                    raw: mimir_proto::storepb::Chunk {
                        r#type: p.r#type,
                        data: Bytes::copy_from_slice(p.data),
                    },
                })
                .collect(),
        });
    }

    fn buffered_chunk_series(&self) -> usize {
        self.chunks.len()
    }

    fn flush_chunks(&mut self) -> Result<(), String> {
        if self.chunks.is_empty() {
            return Ok(());
        }
        let encode_start = Instant::now();
        let resp = new_streaming_chunks_response(StreamingChunksBatch {
            series: std::mem::take(&mut self.chunks),
        });
        self.durations.encode += encode_start.elapsed();
        timed_send(&mut self.durations, &mut *self.send, resp)
    }

    fn take_durations(&mut self) -> SinkDurations {
        std::mem::take(&mut self.durations)
    }
}

/// Sink producing pre-encoded `SeriesResponse` wire frames (no per-label `String`s, no
/// per-series struct tree); each frame is byte-identical to `SeriesResponse::encode`.
pub(crate) struct RawSeriesSink<'a> {
    send: &'a mut dyn FnMut(Bytes) -> Result<(), String>,
    enc: SeriesBatchEncoder,
    open_chunk_series: usize,
    durations: SinkDurations,
}

impl<'a> RawSeriesSink<'a> {
    pub(crate) fn new(send: &'a mut dyn FnMut(Bytes) -> Result<(), String>) -> Self {
        Self {
            send,
            enc: SeriesBatchEncoder::with_capacity(64 * 1024),
            open_chunk_series: 0,
            durations: SinkDurations::default(),
        }
    }
}

impl SeriesSink for RawSeriesSink<'_> {
    fn send_response(&mut self, resp: SeriesResponse) -> Result<(), String> {
        let encode_start = Instant::now();
        let frame = Bytes::from(resp.encode_to_vec());
        self.durations.encode += encode_start.elapsed();
        timed_send(&mut self.durations, &mut *self.send, frame)
    }

    fn send_series_batch(
        &mut self,
        series: &mut Vec<Labels>,
        is_end: bool,
        is_canceled: &CancelFn,
    ) -> Result<(), String> {
        let encode_start = Instant::now();
        self.enc.begin_series_batch();
        for (i, lset) in series.iter().enumerate() {
            if i % CANCEL_CHECK_EVERY == 0 {
                check_canceled(is_canceled)?;
            }
            self.enc.push_series(lset.iter());
        }
        series.clear();
        let frame = self.enc.finish_series_batch(is_end);
        self.durations.encode += encode_start.elapsed();
        timed_send(&mut self.durations, &mut *self.send, frame)
    }

    fn push_chunk_parts(&mut self, series_index: u64, parts: &[ChunkPart<'_>]) {
        let encode_start = Instant::now();
        if self.open_chunk_series == 0 {
            self.enc.begin_chunks_batch();
        }
        self.enc.push_chunk_parts(series_index, parts);
        self.open_chunk_series += 1;
        self.durations.encode += encode_start.elapsed();
    }

    fn buffered_chunk_series(&self) -> usize {
        self.open_chunk_series
    }

    fn flush_chunks(&mut self) -> Result<(), String> {
        if self.open_chunk_series == 0 {
            return Ok(());
        }
        let encode_start = Instant::now();
        let frame = self.enc.finish_chunks_batch();
        self.open_chunk_series = 0;
        self.durations.encode += encode_start.elapsed();
        timed_send(&mut self.durations, &mut *self.send, frame)
    }

    fn take_durations(&mut self) -> SinkDurations {
        std::mem::take(&mut self.durations)
    }
}

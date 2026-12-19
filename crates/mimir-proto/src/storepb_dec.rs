//! Zero-copy raw protobuf decoder for storepb::SeriesResponse.
//!
//! The decoder retains one gRPC frame as Bytes. Labels are validated UTF-8 slices into
//! that frame and chunks are Bytes sub-slices, so no per-label or per-chunk buffer is
//! allocated. The parsing rules mirror the prost-generated SeriesResponse implementation.

use crate::raw_wire::{
    check_field_wire_type, enter_nested_message, RawDecodeError, RawDecodeResult, WireCursor,
    WireType, RECURSION_LIMIT,
};
use std::ops::Range;

use bytes::{Buf, Bytes};
use prost::Message as _;

pub const TAG_WARNING: u32 = 2;
pub const TAG_STATS: u32 = 4;
pub const TAG_STREAMING_SERIES: u32 = 5;
pub const TAG_STREAMING_CHUNKS: u32 = 6;
pub const TAG_STREAMING_CHUNKS_ESTIMATE: u32 = 7;
pub const TAG_RESPONSE_HINTS: u32 = 8;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawStats {
    pub fetched_index_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawBlock {
    pub id: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawSeriesResponseHints {
    pub queried_blocks: Vec<RawBlock>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawStreamingChunksEstimate {
    pub estimated_chunk_count: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct LabelSpan {
    name: Range<usize>,
    value: Range<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SeriesLabels {
    spans: Range<usize>,
    whole_utf8: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawAggrChunk {
    pub min_time: i64,
    pub max_time: i64,
    pub raw_type: i32,
    pub data: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawStreamingChunks {
    pub series_index: u64,
    pub chunks: Vec<RawAggrChunk>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RawSeriesResult {
    Warning(String),
    Stats(RawStats),
    StreamingSeries { is_end_of_series_stream: bool },
    StreamingChunks(Vec<RawStreamingChunks>),
    StreamingChunksEstimate(RawStreamingChunksEstimate),
    ResponseHints(RawSeriesResponseHints),
}

/// A complete SeriesResponse gRPC payload with zero-copy access to the active result.
#[derive(Clone, Debug)]
pub struct RawSeriesResponse {
    frame: Bytes,
    result: Option<RawSeriesResult>,
    series: Vec<Range<usize>>,
    label_spans: Vec<LabelSpan>,
    series_labels: Vec<SeriesLabels>,
    encoded_len: usize,
    compat: Option<Box<crate::storepb::SeriesResponse>>,
}

impl RawSeriesResponse {
    #[inline]
    pub fn decode(frame: Bytes) -> RawDecodeResult<Self> {
        let mut cursor = WireCursor::new(&frame);
        let remaining_depth = RECURSION_LIMIT;
        let mut result = None;
        let mut series = Vec::new();
        let mut series_encoded_len = Vec::new();
        let mut label_spans = Vec::new();
        let mut series_labels = Vec::new();
        while !cursor.is_empty() {
            let (tag, wire_type) = cursor.read_key()?;
            match tag {
                TAG_WARNING => {
                    check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                    let payload = cursor.read_len_delimited()?;
                    let warning = simdutf8::basic::from_utf8(payload)
                        .map_err(|_| {
                            RawDecodeError::new("invalid string value: data is not UTF-8 encoded")
                        })?
                        .to_string();
                    result = Some(RawSeriesResult::Warning(warning));
                    series.clear();
                    series_encoded_len.clear();
                    label_spans.clear();
                    series_labels.clear();
                }
                TAG_STATS => {
                    check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                    let nested_depth = enter_nested_message(remaining_depth)?;
                    let payload = cursor.read_len_delimited()?;
                    let stats = match &mut result {
                        Some(RawSeriesResult::Stats(stats)) => {
                            decode_stats_into(payload, stats, nested_depth)?;
                            RawSeriesResult::Stats(stats.clone())
                        }
                        _ => {
                            let mut stats = RawStats::default();
                            decode_stats_into(payload, &mut stats, nested_depth)?;
                            RawSeriesResult::Stats(stats)
                        }
                    };
                    result = Some(stats);
                    series.clear();
                    series_encoded_len.clear();
                    label_spans.clear();
                    series_labels.clear();
                }
                TAG_STREAMING_SERIES => {
                    check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                    let nested_depth = enter_nested_message(remaining_depth)?;
                    let payload = cursor.read_len_delimited()?;
                    if !matches!(result, Some(RawSeriesResult::StreamingSeries { .. })) {
                        series.clear();
                        series_encoded_len.clear();
                        label_spans.clear();
                        series_labels.clear();
                    }
                    let end = decode_streaming_series_batch(
                        payload,
                        &frame,
                        nested_depth,
                        &mut series,
                        &mut series_encoded_len,
                        &mut label_spans,
                        &mut series_labels,
                    )?;
                    match &mut result {
                        Some(RawSeriesResult::StreamingSeries {
                            is_end_of_series_stream,
                        }) => {
                            if let Some(end) = end {
                                *is_end_of_series_stream = end;
                            }
                        }
                        _ => {
                            result = Some(RawSeriesResult::StreamingSeries {
                                is_end_of_series_stream: end.unwrap_or(false),
                            });
                        }
                    }
                }
                TAG_STREAMING_CHUNKS => {
                    check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                    let nested_depth = enter_nested_message(remaining_depth)?;
                    let payload = cursor.read_len_delimited()?;
                    let chunks = decode_streaming_chunks(&frame, payload, nested_depth)?;
                    match &mut result {
                        Some(RawSeriesResult::StreamingChunks(existing)) => {
                            existing.extend(chunks);
                        }
                        _ => {
                            result = Some(RawSeriesResult::StreamingChunks(chunks));
                        }
                    }
                    series.clear();
                    series_encoded_len.clear();
                    label_spans.clear();
                    series_labels.clear();
                }
                TAG_STREAMING_CHUNKS_ESTIMATE => {
                    check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                    let nested_depth = enter_nested_message(remaining_depth)?;
                    let payload = cursor.read_len_delimited()?;
                    let estimate = match &mut result {
                        Some(RawSeriesResult::StreamingChunksEstimate(estimate)) => {
                            decode_estimate_into(payload, estimate, nested_depth)?;
                            RawStreamingChunksEstimate {
                                estimated_chunk_count: estimate.estimated_chunk_count,
                            }
                        }
                        _ => {
                            let mut estimate = RawStreamingChunksEstimate::default();
                            decode_estimate_into(payload, &mut estimate, nested_depth)?;
                            estimate
                        }
                    };
                    result = Some(RawSeriesResult::StreamingChunksEstimate(estimate));
                    series.clear();
                    series_encoded_len.clear();
                    label_spans.clear();
                    series_labels.clear();
                }
                TAG_RESPONSE_HINTS => {
                    check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                    let nested_depth = enter_nested_message(remaining_depth)?;
                    let payload = cursor.read_len_delimited()?;
                    let mut hints = match result {
                        Some(RawSeriesResult::ResponseHints(hints)) => hints,
                        _ => RawSeriesResponseHints::default(),
                    };
                    decode_hints_into(payload, &mut hints, nested_depth)?;
                    result = Some(RawSeriesResult::ResponseHints(hints));
                    series.clear();
                    series_encoded_len.clear();
                    label_spans.clear();
                    series_labels.clear();
                }
                _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
            }
        }
        let encoded_len = raw_series_response_encoded_len(result.as_ref(), &series_encoded_len);
        Ok(Self {
            frame,
            result,
            series,
            label_spans,
            series_labels,
            encoded_len,
            compat: None,
        })
    }

    #[inline]
    pub fn result(&self) -> Option<&RawSeriesResult> {
        self.result.as_ref()
    }

    #[inline]
    pub fn take_result(self) -> Option<RawSeriesResult> {
        self.result
    }

    #[inline]
    pub fn frame(&self) -> &Bytes {
        &self.frame
    }

    #[inline]
    pub fn series_len(&self) -> usize {
        self.series.len()
    }

    /// Decodes all series in this StreamingSeriesBatch into one flat pair vector.
    /// ranges[i] indexes into pairs for series i.
    pub fn decode_all_series_pairs<'a>(
        &'a self,
        pairs: &mut Vec<(&'a str, &'a str)>,
        ranges: &mut Vec<std::ops::Range<usize>>,
    ) -> RawDecodeResult<()> {
        ranges.clear();
        ranges.reserve(self.series.len());
        pairs.reserve(self.series.len().min(4096).saturating_mul(4));
        debug_assert_eq!(self.series.len(), self.series_labels.len());
        for (range, labels) in self.series.iter().zip(&self.series_labels) {
            let start = pairs.len();
            push_series_pairs(&self.frame, range, labels, &self.label_spans, pairs)?;
            ranges.push(start..pairs.len());
        }
        Ok(())
    }

    /// Decodes a StreamingSeriesBatch payload into one flat pair vector. For compatibility
    /// with the raw frame decoder API.
    pub fn decode_all_series_pairs_from_batch_payload<'a>(
        payload: &'a [u8],
        pairs: &mut Vec<(&'a str, &'a str)>,
        ranges: &mut Vec<std::ops::Range<usize>>,
    ) -> RawDecodeResult<()> {
        let mut cursor = WireCursor::new(payload);
        ranges.clear();
        let batch_depth = enter_nested_message(RECURSION_LIMIT)?;
        while !cursor.is_empty() {
            let (tag, wire_type) = cursor.read_key()?;
            match tag {
                1 => {
                    check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                    let series_depth = enter_nested_message(batch_depth)?;
                    let entry = cursor.read_len_delimited()?;
                    let start = pairs.len();
                    decode_store_label_pairs(entry, pairs, series_depth)?;
                    ranges.push(start..pairs.len());
                }
                2 => {
                    check_field_wire_type(tag, wire_type, WireType::Varint)?;
                    let _ = cursor.read_varint()?;
                }
                _ => cursor.skip_field(wire_type, tag, batch_depth)?,
            }
        }
        Ok(())
    }

    /// Decodes one streaming series into out, returning the number of label pairs.
    /// The pairs borrow from this response's frame.
    pub fn decode_series_pairs<'a>(
        &'a self,
        index: usize,
        out: &mut Vec<(&'a str, &'a str)>,
    ) -> RawDecodeResult<usize> {
        let range = self
            .series
            .get(index)
            .ok_or_else(|| RawDecodeError::new("series index out of range"))?;
        let labels = self
            .series_labels
            .get(index)
            .ok_or_else(|| RawDecodeError::new("series index out of range"))?;
        let start = out.len();
        push_series_pairs(&self.frame, range, labels, &self.label_spans, out)?;
        Ok(out.len() - start)
    }

    /// Encoded size of all known fields, matching prost::Message::encoded_len.
    #[inline]
    pub fn encoded_len(&self) -> usize {
        self.encoded_len
    }

    #[inline]
    pub fn into_frame(self) -> Bytes {
        self.frame
    }

    /// Wraps a decoded test/compat response. The raw view retains exactly the same values;
    /// compat chunks keep their original Vec allocation for the reader's fast handoff.
    pub fn from_decoded(msg: crate::storepb::SeriesResponse) -> Self {
        let mut encoded = bytes::BytesMut::new();
        let _ = msg.encode(&mut encoded);
        let mut raw = Self::decode(encoded.freeze()).unwrap_or_else(|_| Self::empty_fallback());
        raw.compat = Some(Box::new(msg));
        raw
    }

    fn empty_fallback() -> Self {
        Self {
            frame: Bytes::new(),
            result: None,
            series: Vec::new(),
            label_spans: Vec::new(),
            series_labels: Vec::new(),
            encoded_len: 0,
            compat: None,
        }
    }

    #[inline]
    pub fn take_compat(&mut self) -> Option<crate::storepb::SeriesResponse> {
        self.compat.take().map(|msg| *msg)
    }

    /// Converts to the generated protobuf representation, preserving label and chunk values.
    pub fn into_owned(self) -> crate::storepb::SeriesResponse {
        if let Some(msg) = self.compat {
            return *msg;
        }
        let Self {
            frame,
            result,
            series,
            ..
        } = self;
        if let Some(RawSeriesResult::StreamingSeries {
            is_end_of_series_stream,
        }) = result
        {
            let mut owned_series = Vec::with_capacity(series.len());
            for range in series {
                let mut pairs = Vec::new();
                let _ = decode_store_label_pairs(&frame[range], &mut pairs, RECURSION_LIMIT - 2);
                owned_series.push(crate::storepb::StreamingSeries {
                    labels: pairs
                        .into_iter()
                        .map(|(name, value)| crate::compat::LabelAdapter {
                            name: name.to_string(),
                            value: value.to_string(),
                        })
                        .collect(),
                });
            }
            return crate::storepb::SeriesResponse {
                result: Some(crate::storepb::series_response::Result::StreamingSeries(
                    crate::storepb::StreamingSeriesBatch {
                        series: owned_series,
                        is_end_of_series_stream,
                    },
                )),
            };
        }
        crate::storepb::SeriesResponse {
            result: decode_result_to_owned(result),
        }
    }
}

fn decode_store_label_pairs<'a>(
    payload: &'a [u8],
    out: &mut Vec<(&'a str, &'a str)>,
    remaining_depth: usize,
) -> RawDecodeResult<()> {
    let mut cursor = WireCursor::new(payload);
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let nested_depth = enter_nested_message(remaining_depth)?;
                let label = cursor.read_len_delimited()?;
                out.push(decode_label(label, nested_depth)?);
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok(())
}

fn check_str(whole: Option<&str>, entry: &[u8], s: &[u8]) -> RawDecodeResult<()> {
    if s.is_empty() {
        return Ok(());
    }
    let a = s.as_ptr() as usize - entry.as_ptr() as usize;
    let ok = match whole {
        Some(w) => w.is_char_boundary(a) && w.is_char_boundary(a + s.len()),
        None => simdutf8::basic::from_utf8(s).is_ok(),
    };
    if ok {
        Ok(())
    } else {
        Err(RawDecodeError::new(
            "invalid string value: data is not UTF-8 encoded",
        ))
    }
}

fn push_series_pairs<'a>(
    frame: &'a [u8],
    range: &Range<usize>,
    labels: &SeriesLabels,
    spans: &[LabelSpan],
    out: &mut Vec<(&'a str, &'a str)>,
) -> RawDecodeResult<()> {
    let entry = &frame[range.clone()];
    let whole = if labels.whole_utf8 {
        simdutf8::basic::from_utf8(entry).ok()
    } else {
        None
    };
    for span in &spans[labels.spans.clone()] {
        out.push((
            span_str(frame, range.start, whole, &span.name)?,
            span_str(frame, range.start, whole, &span.value)?,
        ));
    }
    Ok(())
}

fn span_str<'a>(
    frame: &'a [u8],
    base: usize,
    whole: Option<&'a str>,
    range: &Range<usize>,
) -> RawDecodeResult<&'a str> {
    if range.is_empty() {
        return Ok("");
    }
    if let Some(whole) = whole {
        if let Some(s) = whole.get(range.start - base..range.end - base) {
            return Ok(s);
        }
    }
    simdutf8::basic::from_utf8(&frame[range.clone()])
        .map_err(|_| RawDecodeError::new("invalid string value: data is not UTF-8 encoded"))
}

#[allow(clippy::too_many_arguments)]
fn decode_streaming_series_batch(
    payload: &[u8],
    frame: &Bytes,
    remaining_depth: usize,
    series: &mut Vec<Range<usize>>,
    encoded_lens: &mut Vec<usize>,
    label_spans: &mut Vec<LabelSpan>,
    series_labels: &mut Vec<SeriesLabels>,
) -> RawDecodeResult<Option<bool>> {
    let mut cursor = WireCursor::new(payload);
    let mut end = None;
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let nested_depth = enter_nested_message(remaining_depth)?;
                let entry = cursor.read_len_delimited()?;
                let whole = simdutf8::basic::from_utf8(entry).ok();
                let base = entry.as_ptr() as usize - frame.as_ptr() as usize;
                let mut label_cursor = WireCursor::new(entry);
                let mut entry_len = 0usize;
                let spans_start = label_spans.len();
                while !label_cursor.is_empty() {
                    let (label_tag, label_wire_type) = label_cursor.read_key()?;
                    match label_tag {
                        1 => {
                            check_field_wire_type(
                                label_tag,
                                label_wire_type,
                                WireType::LengthDelimited,
                            )?;
                            let label_depth = enter_nested_message(nested_depth)?;
                            let label = label_cursor.read_len_delimited()?;
                            let (name, value, label_len) =
                                decode_label_spans(label, entry, whole, label_depth)?;
                            let name_range = absolute_range(entry, name, base);
                            let value_range = absolute_range(entry, value, base);
                            entry_len +=
                                1 + crate::raw_wire::varint_len(label_len as u64) + label_len;
                            label_spans.push(LabelSpan {
                                name: name_range,
                                value: value_range,
                            });
                        }
                        _ => label_cursor.skip_field(label_wire_type, label_tag, nested_depth)?,
                    }
                }
                encoded_lens.push(entry_len);
                series.push(base..base + entry.len());
                series_labels.push(SeriesLabels {
                    spans: spans_start..label_spans.len(),
                    whole_utf8: whole.is_some(),
                });
                debug_assert_eq!(series.len(), series_labels.len());
            }
            2 => {
                check_field_wire_type(tag, wire_type, WireType::Varint)?;
                end = Some(cursor.read_varint()? != 0);
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok(end)
}

fn absolute_range(entry: &[u8], bytes: &[u8], base: usize) -> Range<usize> {
    if bytes.is_empty() {
        return 0..0;
    }
    let start = bytes.as_ptr() as usize - entry.as_ptr() as usize;
    base + start..base + start + bytes.len()
}

fn decode_label_spans<'a>(
    payload: &'a [u8],
    entry: &'a [u8],
    whole: Option<&str>,
    remaining_depth: usize,
) -> RawDecodeResult<(&'a [u8], &'a [u8], usize)> {
    let mut cursor = WireCursor::new(payload);
    let mut name: &[u8] = b"";
    let mut value: &[u8] = b"";
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                name = cursor.read_len_delimited()?;
                check_str(whole, entry, name)?;
            }
            2 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                value = cursor.read_len_delimited()?;
                check_str(whole, entry, value)?;
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    let mut len = 0usize;
    if !name.is_empty() {
        len += 1 + crate::raw_wire::varint_len(name.len() as u64) + name.len();
    }
    if !value.is_empty() {
        len += 1 + crate::raw_wire::varint_len(value.len() as u64) + value.len();
    }
    Ok((name, value, len))
}

fn decode_label(payload: &[u8], remaining_depth: usize) -> RawDecodeResult<(&str, &str)> {
    let mut cursor = WireCursor::new(payload);
    let mut name = "";
    let mut value = "";
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let bytes = cursor.read_len_delimited()?;
                name = simdutf8::basic::from_utf8(bytes).map_err(|_| {
                    RawDecodeError::new("invalid string value: data is not UTF-8 encoded")
                })?;
            }
            2 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let bytes = cursor.read_len_delimited()?;
                value = simdutf8::basic::from_utf8(bytes).map_err(|_| {
                    RawDecodeError::new("invalid string value: data is not UTF-8 encoded")
                })?;
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok((name, value))
}

fn decode_stats_into(
    payload: &[u8],
    stats: &mut RawStats,
    remaining_depth: usize,
) -> RawDecodeResult<()> {
    let mut cursor = WireCursor::new(payload);
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::Varint)?;
                stats.fetched_index_bytes = cursor.read_varint()?;
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok(())
}

fn decode_estimate_into(
    payload: &[u8],
    estimate: &mut RawStreamingChunksEstimate,
    remaining_depth: usize,
) -> RawDecodeResult<()> {
    let mut cursor = WireCursor::new(payload);
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::Varint)?;
                estimate.estimated_chunk_count = cursor.read_varint()?;
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok(())
}

fn decode_hints_into(
    payload: &[u8],
    hints: &mut RawSeriesResponseHints,
    remaining_depth: usize,
) -> RawDecodeResult<()> {
    let mut cursor = WireCursor::new(payload);
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let nested_depth = enter_nested_message(remaining_depth)?;
                let block = cursor.read_len_delimited()?;
                hints
                    .queried_blocks
                    .push(decode_block(block, nested_depth)?);
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok(())
}

fn decode_block(payload: &[u8], remaining_depth: usize) -> RawDecodeResult<RawBlock> {
    let mut cursor = WireCursor::new(payload);
    let mut id = String::new();
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let bytes = cursor.read_len_delimited()?;
                id = simdutf8::basic::from_utf8(bytes)
                    .map_err(|_| {
                        RawDecodeError::new("invalid string value: data is not UTF-8 encoded")
                    })?
                    .to_string();
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok(RawBlock { id })
}

fn decode_streaming_chunks(
    frame: &Bytes,
    payload: &[u8],
    remaining_depth: usize,
) -> RawDecodeResult<Vec<RawStreamingChunks>> {
    let mut cursor = WireCursor::new(payload);
    let mut out = Vec::new();
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let nested_depth = enter_nested_message(remaining_depth)?;
                let entry = cursor.read_len_delimited()?;
                out.push(decode_streaming_chunks_entry(frame, entry, nested_depth)?);
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok(out)
}

fn decode_streaming_chunks_entry(
    frame: &Bytes,
    payload: &[u8],
    remaining_depth: usize,
) -> RawDecodeResult<RawStreamingChunks> {
    let mut cursor = WireCursor::new(payload);
    let mut series_index = 0u64;
    let mut chunks = Vec::new();
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::Varint)?;
                series_index = cursor.read_varint()?;
            }
            2 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let nested_depth = enter_nested_message(remaining_depth)?;
                let chunk = cursor.read_len_delimited()?;
                chunks.push(decode_aggr_chunk(frame, chunk, nested_depth)?);
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok(RawStreamingChunks {
        series_index,
        chunks,
    })
}

fn decode_aggr_chunk(
    frame: &Bytes,
    payload: &[u8],
    remaining_depth: usize,
) -> RawDecodeResult<RawAggrChunk> {
    let mut cursor = WireCursor::new(payload);
    let mut min_time = None;
    let mut max_time = None;
    let mut raw_type = None;
    let mut data: Option<Bytes> = None;
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::Varint)?;
                min_time = Some(cursor.read_varint()? as i64);
            }
            2 => {
                check_field_wire_type(tag, wire_type, WireType::Varint)?;
                max_time = Some(cursor.read_varint()? as i64);
            }
            3 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let nested_depth = enter_nested_message(remaining_depth)?;
                let raw = cursor.read_len_delimited()?;
                let (typ, bytes) = decode_raw_chunk(frame, raw, nested_depth)?;
                if let Some(typ) = typ {
                    raw_type = Some(typ);
                }
                if let Some(bytes) = bytes {
                    data = Some(bytes);
                }
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok(RawAggrChunk {
        min_time: min_time.unwrap_or(0),
        max_time: max_time.unwrap_or(0),
        raw_type: raw_type.unwrap_or(0),
        data: data.unwrap_or_default(),
    })
}

fn decode_raw_chunk(
    frame: &Bytes,
    payload: &[u8],
    remaining_depth: usize,
) -> RawDecodeResult<(Option<i32>, Option<Bytes>)> {
    let mut cursor = WireCursor::new(payload);
    let mut typ = None;
    let mut data = None;
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::Varint)?;
                typ = Some(cursor.read_varint()? as i32);
            }
            2 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let bytes = cursor.read_len_delimited()?;
                let start = bytes.as_ptr() as usize - frame.as_ptr() as usize;
                data = Some(frame.slice(start..start + bytes.len()));
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok((typ, data))
}

#[derive(Clone, Debug, Default)]
pub struct RawSeriesFrameDecoder;

impl RawSeriesFrameDecoder {
    #[inline]
    pub fn decode(frame: Bytes) -> RawDecodeResult<RawSeriesResponse> {
        RawSeriesResponse::decode(frame)
    }
}

/// Tonic codec for gatewaypb.StoreGateway/Series receiving raw frames.
#[derive(Clone, Debug, Default)]
pub struct RawSeriesCodec<Req = crate::storepb::SeriesRequest> {
    _pd: std::marker::PhantomData<Req>,
}

impl<Req> RawSeriesCodec<Req> {
    pub fn new() -> Self {
        Self {
            _pd: std::marker::PhantomData,
        }
    }
}

pub struct RawSeriesEncoder<Req>(std::marker::PhantomData<Req>);

impl<Req> Default for RawSeriesEncoder<Req> {
    fn default() -> Self {
        Self(std::marker::PhantomData)
    }
}

impl<Req> tonic::codec::Encoder for RawSeriesEncoder<Req>
where
    Req: prost::Message + Send + 'static,
{
    type Item = Req;
    type Error = tonic::Status;

    fn encode(
        &mut self,
        item: Self::Item,
        dst: &mut tonic::codec::EncodeBuf<'_>,
    ) -> Result<(), Self::Error> {
        item.encode(dst)
            .map_err(|e| tonic::Status::internal(e.to_string()))
    }
}

pub struct RawSeriesDecoder;

impl tonic::codec::Decoder for RawSeriesDecoder {
    type Item = RawSeriesResponse;
    type Error = tonic::Status;

    fn decode(
        &mut self,
        src: &mut tonic::codec::DecodeBuf<'_>,
    ) -> Result<Option<Self::Item>, Self::Error> {
        let frame = src.copy_to_bytes(src.remaining());
        RawSeriesResponse::decode(frame)
            .map(Some)
            .map_err(|e| tonic::Status::internal(e.to_string()))
    }
}

impl<Req> tonic::codec::Codec for RawSeriesCodec<Req>
where
    Req: prost::Message + Send + 'static,
{
    type Encode = Req;
    type Decode = RawSeriesResponse;
    type Encoder = RawSeriesEncoder<Req>;
    type Decoder = RawSeriesDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        RawSeriesEncoder::default()
    }

    fn decoder(&mut self) -> Self::Decoder {
        RawSeriesDecoder
    }
}

#[inline]
pub fn decode_result_to_owned(
    result: Option<RawSeriesResult>,
) -> Option<crate::storepb::series_response::Result> {
    use crate::storepb::series_response::Result as R;
    Some(match result? {
        RawSeriesResult::Warning(w) => R::Warning(w),
        RawSeriesResult::Stats(s) => R::Stats(crate::storepb::Stats {
            fetched_index_bytes: s.fetched_index_bytes,
        }),
        RawSeriesResult::StreamingSeries {
            is_end_of_series_stream,
        } => R::StreamingSeries(crate::storepb::StreamingSeriesBatch {
            series: Vec::new(),
            is_end_of_series_stream,
        }),
        RawSeriesResult::StreamingChunks(entries) => {
            R::StreamingChunks(crate::storepb::StreamingChunksBatch {
                series: entries
                    .into_iter()
                    .map(|entry| crate::storepb::StreamingChunks {
                        series_index: entry.series_index,
                        chunks: entry
                            .chunks
                            .into_iter()
                            .map(|chunk| crate::storepb::AggrChunk {
                                min_time: chunk.min_time,
                                max_time: chunk.max_time,
                                raw: crate::storepb::Chunk {
                                    r#type: chunk.raw_type,
                                    data: chunk.data,
                                },
                            })
                            .collect(),
                    })
                    .collect(),
            })
        }
        RawSeriesResult::StreamingChunksEstimate(est) => {
            R::StreamingChunksEstimate(crate::storepb::StreamingChunksEstimate {
                estimated_chunk_count: est.estimated_chunk_count,
            })
        }
        RawSeriesResult::ResponseHints(hints) => {
            R::ResponseHints(crate::storepb::SeriesResponseHints {
                queried_blocks: hints
                    .queried_blocks
                    .into_iter()
                    .map(|block| crate::storepb::Block { id: block.id })
                    .collect(),
            })
        }
    })
}

#[inline]
pub fn chunk_data_is_zero_copy(frame: &Bytes, data: &Bytes) -> bool {
    if data.is_empty() {
        return true;
    }
    let start = frame.as_ptr() as usize;
    let end = start + frame.len();
    let ptr = data.as_ptr() as usize;
    ptr >= start && ptr + data.len() <= end
}

/// Encodes one RawAggrChunk exactly as prost AggrChunk::encoded_len.
#[inline]
pub fn raw_aggr_chunk_encoded_len(chunk: &RawAggrChunk) -> usize {
    let mut len = 0usize;
    if chunk.min_time != 0 {
        len += 1 + crate::raw_wire::varint_len(chunk.min_time as u64);
    }
    if chunk.max_time != 0 {
        len += 1 + crate::raw_wire::varint_len(chunk.max_time as u64);
    }
    let mut raw = 0usize;
    if chunk.raw_type != 0 {
        raw += 1 + crate::raw_wire::varint_len(chunk.raw_type as i64 as u64);
    }
    if !chunk.data.is_empty() {
        raw += 1 + crate::raw_wire::varint_len(chunk.data.len() as u64) + chunk.data.len();
    }
    len + 1 + crate::raw_wire::varint_len(raw as u64) + raw
}

fn raw_series_response_encoded_len(
    result: Option<&RawSeriesResult>,
    series_encoded_len: &[usize],
) -> usize {
    match result {
        None => 0,
        Some(RawSeriesResult::Warning(w)) => {
            let payload = w.len();
            1 + crate::raw_wire::varint_len(payload as u64) + payload
        }
        Some(RawSeriesResult::Stats(stats)) => {
            let payload = if stats.fetched_index_bytes != 0 {
                1 + crate::raw_wire::varint_len(stats.fetched_index_bytes)
            } else {
                0
            };
            1 + crate::raw_wire::varint_len(payload as u64) + payload
        }
        Some(RawSeriesResult::StreamingSeries {
            is_end_of_series_stream,
        }) => {
            let mut payload = 0usize;
            for entry_len in series_encoded_len {
                payload += 1 + crate::raw_wire::varint_len(*entry_len as u64) + entry_len;
            }
            if *is_end_of_series_stream {
                payload += 2;
            }
            1 + crate::raw_wire::varint_len(payload as u64) + payload
        }
        Some(RawSeriesResult::StreamingChunks(entries)) => {
            let mut payload = 0usize;
            for entry in entries {
                let mut entry_len = 0usize;
                if entry.series_index != 0 {
                    entry_len += 1 + crate::raw_wire::varint_len(entry.series_index);
                }
                for chunk in &entry.chunks {
                    let chunk_len = raw_aggr_chunk_encoded_len(chunk);
                    entry_len += 1 + crate::raw_wire::varint_len(chunk_len as u64) + chunk_len;
                }
                payload += 1 + crate::raw_wire::varint_len(entry_len as u64) + entry_len;
            }
            1 + crate::raw_wire::varint_len(payload as u64) + payload
        }
        Some(RawSeriesResult::StreamingChunksEstimate(est)) => {
            let payload = if est.estimated_chunk_count != 0 {
                1 + crate::raw_wire::varint_len(est.estimated_chunk_count)
            } else {
                0
            };
            1 + crate::raw_wire::varint_len(payload as u64) + payload
        }
        Some(RawSeriesResult::ResponseHints(hints)) => {
            let mut payload = 0usize;
            for block in &hints.queried_blocks {
                let block_len = if block.id.is_empty() {
                    0
                } else {
                    1 + crate::raw_wire::varint_len(block.id.len() as u64) + block.id.len()
                };
                payload += 1 + crate::raw_wire::varint_len(block_len as u64) + block_len;
            }
            1 + crate::raw_wire::varint_len(payload as u64) + payload
        }
    }
}

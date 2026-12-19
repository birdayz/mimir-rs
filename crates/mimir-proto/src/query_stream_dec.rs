//! Zero-copy raw protobuf decoder for ingesterpb::QueryStreamResponse.
//!
//! One gRPC frame is retained as Bytes. Streaming series labels are borrowed directly from
//! that frame, while chunk payloads are Bytes sub-slices. The decoder mirrors prost's parsing
//! rules for all fields of QueryStreamResponse.

use crate::raw_wire::{
    check_field_wire_type, enter_nested_message, RawDecodeError, RawDecodeResult, WireCursor,
    WireType, RECURSION_LIMIT,
};
use std::ops::Range;

use bytes::{Buf, Bytes};
use prost::Message as _;

pub const TAG_STREAMING_SERIES: u32 = 3;
pub const TAG_IS_END_OF_SERIES_STREAM: u32 = 4;
pub const TAG_STREAMING_SERIES_CHUNKS: u32 = 5;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawQueryStreamSeries {
    pub label_ranges_start: usize,
    pub label_ranges_end: usize,
    pub chunk_count: i64,
    pub encoded_len: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawQueryChunk {
    pub start_timestamp_ms: i64,
    pub end_timestamp_ms: i64,
    pub encoding: i32,
    pub data: Bytes,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawQueryStreamSeriesChunks {
    pub series_index: u64,
    pub chunks: Vec<RawQueryChunk>,
    pub encoded_len: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawLabelSpan {
    pub name: Range<usize>,
    pub value: Range<usize>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawQueryStreamResponse {
    pub streaming_series: Vec<RawQueryStreamSeries>,
    pub label_ranges: Vec<Range<usize>>,
    pub label_spans: Vec<RawLabelSpan>,
    pub is_end_of_series_stream: bool,
    pub streaming_series_chunks: Vec<RawQueryStreamSeriesChunks>,
    pub encoded_len: usize,
}

/// A decoded QueryStreamResponse retaining its original gRPC frame.
#[derive(Clone, Debug)]
pub struct RawQueryStreamFrame {
    frame: Bytes,
    parsed: RawQueryStreamResponse,
    owned_chunks: Option<Vec<crate::ingesterpb::QueryStreamSeriesChunks>>,
}

impl RawQueryStreamFrame {
    pub fn decode(frame: Bytes) -> RawDecodeResult<Self> {
        let mut cursor = WireCursor::new(&frame);
        let mut parsed = RawQueryStreamResponse::default();
        while !cursor.is_empty() {
            let (tag, wire_type) = cursor.read_key()?;
            match tag {
                TAG_STREAMING_SERIES => {
                    check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                    let nested_depth = enter_nested_message(RECURSION_LIMIT)?;
                    let payload = cursor.read_len_delimited()?;
                    let start = payload.as_ptr() as usize - frame.as_ptr() as usize;
                    let series = decode_query_stream_series(
                        payload,
                        start,
                        &mut parsed.label_ranges,
                        &mut parsed.label_spans,
                        nested_depth,
                    )?;
                    parsed.streaming_series.push(series);
                }
                TAG_IS_END_OF_SERIES_STREAM => {
                    check_field_wire_type(tag, wire_type, WireType::Varint)?;
                    let value = cursor.read_varint()?;
                    parsed.is_end_of_series_stream = value != 0;
                }
                TAG_STREAMING_SERIES_CHUNKS => {
                    check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                    let nested_depth = enter_nested_message(RECURSION_LIMIT)?;
                    let payload = cursor.read_len_delimited()?;
                    parsed
                        .streaming_series_chunks
                        .push(decode_query_stream_chunks(&frame, payload, nested_depth)?);
                }
                _ => cursor.skip_field(wire_type, tag, RECURSION_LIMIT)?,
            }
        }
        parsed.encoded_len = raw_query_stream_response_encoded_len(&parsed, &frame);
        Ok(Self {
            frame,
            parsed,
            owned_chunks: None,
        })
    }

    /// Compatibility constructor used by non-raw QueryStream implementations. Keeps the
    /// original chunk vectors (and their allocations) intact for the existing reader API.
    pub fn from_decoded(mut msg: crate::ingesterpb::QueryStreamResponse) -> Self {
        let mut encoded = bytes::BytesMut::new();
        let _ = msg.encode(&mut encoded);
        let frame = encoded.freeze();
        let parsed = Self::decode(frame.clone())
            .map(|decoded| decoded.parsed)
            .unwrap_or_default();
        let owned_chunks = Some(std::mem::take(&mut msg.streaming_series_chunks));
        Self {
            frame,
            parsed,
            owned_chunks,
        }
    }

    #[inline]
    pub fn take_owned_chunks(&mut self) -> Option<Vec<crate::ingesterpb::QueryStreamSeriesChunks>> {
        self.owned_chunks.take()
    }

    #[inline]
    pub fn parsed(&self) -> &RawQueryStreamResponse {
        &self.parsed
    }

    #[inline]
    pub fn parsed_mut(&mut self) -> &mut RawQueryStreamResponse {
        &mut self.parsed
    }

    #[inline]
    pub fn frame(&self) -> &Bytes {
        &self.frame
    }

    #[inline]
    pub fn into_frame(self) -> Bytes {
        self.frame
    }

    #[inline]
    pub fn encoded_len(&self) -> usize {
        self.parsed.encoded_len
    }

    #[inline]
    pub fn into_parsed(self) -> RawQueryStreamResponse {
        self.parsed
    }

    #[inline]
    pub fn take_parsed(&mut self) -> RawQueryStreamResponse {
        std::mem::take(&mut self.parsed)
    }

    #[inline]
    pub fn into_parts(self) -> (Bytes, RawQueryStreamResponse) {
        (self.frame, self.parsed)
    }

    pub fn into_owned(self) -> crate::ingesterpb::QueryStreamResponse {
        let (frame, parsed) = self.into_parts();
        let mut streaming_series = Vec::with_capacity(parsed.streaming_series.len());
        for series in &parsed.streaming_series {
            let mut labels = Vec::new();
            for pair in &parsed.label_ranges[series.label_ranges_start..series.label_ranges_end] {
                let (name, value) =
                    decode_label_pair_bytes(&frame[pair.clone()], RECURSION_LIMIT - 2)
                        .unwrap_or((b"", b""));
                labels.push(crate::cortexpb::LabelPair {
                    name: Bytes::copy_from_slice(name),
                    value: Bytes::copy_from_slice(value),
                });
            }
            streaming_series.push(crate::ingesterpb::QueryStreamSeries {
                labels,
                chunk_count: series.chunk_count,
            });
        }
        let streaming_series_chunks = parsed
            .streaming_series_chunks
            .into_iter()
            .map(|entry| crate::ingesterpb::QueryStreamSeriesChunks {
                series_index: entry.series_index,
                chunks: entry.chunks.into_iter().map(owned_chunk).collect(),
            })
            .collect();
        crate::ingesterpb::QueryStreamResponse {
            streaming_series,
            is_end_of_series_stream: parsed.is_end_of_series_stream,
            streaming_series_chunks,
        }
    }

    /// Materializes all streaming series label pairs into one reusable flat pair vector.
    /// Returns (series index, pair range) for each series, preserving response order.
    pub fn decode_all_series_pairs<'a>(
        &'a self,
        out: &mut Vec<(&'a str, &'a str)>,
        ranges: &mut Vec<std::ops::Range<usize>>,
    ) -> RawDecodeResult<()> {
        ranges.clear();
        ranges.reserve(self.parsed.streaming_series.len());
        for series in &self.parsed.streaming_series {
            let start = out.len();
            let range = series.label_ranges_start..series.label_ranges_end;
            push_query_series_pairs(
                &self.frame,
                &self.parsed.label_ranges[range.clone()],
                &self.parsed.label_spans[range.clone()],
                out,
            )?;
            ranges.push(start..out.len());
        }
        Ok(())
    }

    /// Decodes one streaming series label set into out. Invalid UTF-8 bytes are handled by
    /// the separate lossy fallback because QueryStream's LabelPair fields are proto bytes.
    pub fn decode_series_pairs<'a>(
        &'a self,
        index: usize,
        out: &mut Vec<(&'a str, &'a str)>,
    ) -> RawDecodeResult<usize> {
        let series = self
            .parsed
            .streaming_series
            .get(index)
            .ok_or_else(|| RawDecodeError::new("series index out of range"))?;
        let start = out.len();
        let range = series.label_ranges_start..series.label_ranges_end;
        push_query_series_pairs(
            &self.frame,
            &self.parsed.label_ranges[range.clone()],
            &self.parsed.label_spans[range.clone()],
            out,
        )?;
        Ok(out.len() - start)
    }

    pub fn has_invalid_utf8_labels(&self) -> RawDecodeResult<bool> {
        for pair in &self.parsed.label_ranges {
            let (name, value) =
                decode_label_pair_bytes(&self.frame[pair.clone()], RECURSION_LIMIT - 2)?;
            if simdutf8::basic::from_utf8(name).is_err()
                || simdutf8::basic::from_utf8(value).is_err()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[derive(Clone, Debug, Default)]
pub struct RawQueryStreamFrameDecoder;

impl RawQueryStreamFrameDecoder {
    #[inline]
    pub fn decode(frame: Bytes) -> RawDecodeResult<RawQueryStreamFrame> {
        RawQueryStreamFrame::decode(frame)
    }
}

fn decode_query_stream_series(
    payload: &[u8],
    frame_start: usize,
    label_ranges: &mut Vec<Range<usize>>,
    label_spans: &mut Vec<RawLabelSpan>,
    remaining_depth: usize,
) -> RawDecodeResult<RawQueryStreamSeries> {
    let mut cursor = WireCursor::new(payload);
    let start_index = label_ranges.len();
    let mut chunk_count = 0i64;
    let mut payload_len = 0usize;
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let nested_depth = enter_nested_message(remaining_depth)?;
                let label = cursor.read_len_delimited()?;
                let start = label.as_ptr() as usize - payload.as_ptr() as usize;
                let (name, value, label_len) = decode_label_pair_spans(label, nested_depth)?;
                payload_len += 1 + crate::raw_wire::varint_len(label_len as u64) + label_len;
                label_ranges.push(frame_start + start..frame_start + start + label.len());
                let label_start = frame_start + start;
                label_spans.push(RawLabelSpan {
                    name: absolute_label_span(payload, frame_start, label_start, name),
                    value: absolute_label_span(payload, frame_start, label_start, value),
                });
            }
            2 => {
                check_field_wire_type(tag, wire_type, WireType::Varint)?;
                chunk_count = cursor.read_varint()? as i64;
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    if chunk_count != 0 {
        payload_len += 1 + crate::raw_wire::varint_len(chunk_count as u64);
    }
    Ok(RawQueryStreamSeries {
        label_ranges_start: start_index,
        label_ranges_end: label_ranges.len(),
        chunk_count,
        encoded_len: payload_len,
    })
}

fn absolute_label_span(
    payload: &[u8],
    frame_start: usize,
    label_start: usize,
    bytes: &[u8],
) -> Range<usize> {
    if bytes.is_empty() {
        return label_start..label_start;
    }
    let start = frame_start + bytes.as_ptr() as usize - payload.as_ptr() as usize;
    start..start + bytes.len()
}

fn decode_label_pair_spans(
    payload: &[u8],
    remaining_depth: usize,
) -> RawDecodeResult<(&[u8], &[u8], usize)> {
    let (name, value) = decode_label_pair_bytes(payload, remaining_depth)?;
    let mut len = 0usize;
    if !name.is_empty() {
        len += 1 + crate::raw_wire::varint_len(name.len() as u64) + name.len();
    }
    if !value.is_empty() {
        len += 1 + crate::raw_wire::varint_len(value.len() as u64) + value.len();
    }
    Ok((name, value, len))
}

fn push_query_series_pairs<'a>(
    frame: &'a [u8],
    ranges: &[Range<usize>],
    spans: &[RawLabelSpan],
    out: &mut Vec<(&'a str, &'a str)>,
) -> RawDecodeResult<()> {
    debug_assert_eq!(ranges.len(), spans.len());
    let whole_range = match (ranges.first(), ranges.last()) {
        (Some(first), Some(last)) => first.start..last.end,
        _ => 0..0,
    };
    let whole = if whole_range.is_empty() {
        None
    } else {
        simdutf8::basic::from_utf8(&frame[whole_range.clone()]).ok()
    };
    for span in spans {
        let name = query_span_str(
            frame,
            whole_range.start,
            whole,
            &span.name,
            "invalid UTF-8 in QueryStream label name",
        )?;
        let value = query_span_str(
            frame,
            whole_range.start,
            whole,
            &span.value,
            "invalid UTF-8 in QueryStream label value",
        )?;
        out.push((name, value));
    }
    Ok(())
}

fn query_span_str<'a>(
    frame: &'a [u8],
    base: usize,
    whole: Option<&'a str>,
    range: &Range<usize>,
    error: &'static str,
) -> RawDecodeResult<&'a str> {
    if range.is_empty() {
        return Ok("");
    }
    if let Some(whole) = whole {
        if let Some(s) = whole.get(range.start - base..range.end - base) {
            return Ok(s);
        }
    }
    simdutf8::basic::from_utf8(&frame[range.clone()]).map_err(|_| RawDecodeError::new(error))
}

fn decode_label_pair_bytes(
    payload: &[u8],
    remaining_depth: usize,
) -> RawDecodeResult<(&[u8], &[u8])> {
    let mut cursor = WireCursor::new(payload);
    let mut name: &[u8] = b"";
    let mut value: &[u8] = b"";
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                name = cursor.read_len_delimited()?;
            }
            2 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                value = cursor.read_len_delimited()?;
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok((name, value))
}

fn decode_query_stream_chunks(
    frame: &Bytes,
    payload: &[u8],
    remaining_depth: usize,
) -> RawDecodeResult<RawQueryStreamSeriesChunks> {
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
                chunks.push(decode_query_chunk(frame, chunk, nested_depth)?);
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    let encoded_len = query_series_chunks_encoded_len_parts(series_index, &chunks);
    Ok(RawQueryStreamSeriesChunks {
        series_index,
        chunks,
        encoded_len,
    })
}

fn decode_query_chunk(
    frame: &Bytes,
    payload: &[u8],
    remaining_depth: usize,
) -> RawDecodeResult<RawQueryChunk> {
    let mut cursor = WireCursor::new(payload);
    let mut start_timestamp_ms = 0i64;
    let mut end_timestamp_ms = 0i64;
    let mut encoding = 0i32;
    let mut data = Bytes::new();
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::Varint)?;
                start_timestamp_ms = cursor.read_varint()? as i64;
            }
            2 => {
                check_field_wire_type(tag, wire_type, WireType::Varint)?;
                end_timestamp_ms = cursor.read_varint()? as i64;
            }
            3 => {
                check_field_wire_type(tag, wire_type, WireType::Varint)?;
                encoding = cursor.read_varint()? as i32;
            }
            4 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let bytes = cursor.read_len_delimited()?;
                let start = bytes.as_ptr() as usize - frame.as_ptr() as usize;
                data = frame.slice(start..start + bytes.len());
            }
            _ => cursor.skip_field(wire_type, tag, remaining_depth)?,
        }
    }
    Ok(RawQueryChunk {
        start_timestamp_ms,
        end_timestamp_ms,
        encoding,
        data,
    })
}

pub fn query_series_chunks_encoded_len(chunks: &RawQueryStreamSeriesChunks) -> usize {
    query_series_chunks_encoded_len_parts(chunks.series_index, &chunks.chunks)
}

#[inline]
fn query_series_chunks_encoded_len_parts(series_index: u64, chunks: &[RawQueryChunk]) -> usize {
    let mut payload = 0usize;
    if series_index != 0 {
        payload += 1 + crate::raw_wire::varint_len(series_index);
    }
    for chunk in chunks {
        let chunk_len = query_chunk_encoded_len(chunk);
        payload += 1 + crate::raw_wire::varint_len(chunk_len as u64) + chunk_len;
    }
    payload
}

#[inline]
pub fn query_chunk_encoded_len(chunk: &RawQueryChunk) -> usize {
    let mut len = 0usize;
    if chunk.start_timestamp_ms != 0 {
        len += 1 + crate::raw_wire::varint_len(chunk.start_timestamp_ms as u64);
    }
    if chunk.end_timestamp_ms != 0 {
        len += 1 + crate::raw_wire::varint_len(chunk.end_timestamp_ms as u64);
    }
    if chunk.encoding != 0 {
        len += 1 + crate::raw_wire::varint_len(chunk.encoding as i64 as u64);
    }
    if !chunk.data.is_empty() {
        len += 1 + crate::raw_wire::varint_len(chunk.data.len() as u64) + chunk.data.len();
    }
    len
}

/// Converts raw labels to the exactly equivalent owned pairs, using lossy UTF-8 conversion
/// for the proto-bytes query label representation.
pub fn lossy_label_pairs(payload: &[u8]) -> RawDecodeResult<Vec<(String, String)>> {
    let mut cursor = WireCursor::new(payload);
    let mut out = Vec::new();
    let series_depth = enter_nested_message(RECURSION_LIMIT)?;
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key()?;
        match tag {
            1 => {
                check_field_wire_type(tag, wire_type, WireType::LengthDelimited)?;
                let label_depth = enter_nested_message(series_depth)?;
                let label = cursor.read_len_delimited()?;
                let (name, value) = decode_label_pair_bytes(label, label_depth)?;
                out.push((
                    String::from_utf8_lossy(name).into_owned(),
                    String::from_utf8_lossy(value).into_owned(),
                ));
            }
            2 => {
                check_field_wire_type(tag, wire_type, WireType::Varint)?;
                let _ = cursor.read_varint()?;
            }
            _ => cursor.skip_field(wire_type, tag, series_depth)?,
        }
    }
    Ok(out)
}

/// Tonic codec for cortex.Ingester/QueryStream receiving raw frames.
#[derive(Clone, Debug, Default)]
pub struct RawQueryStreamCodec<Req = crate::ingesterpb::QueryRequest> {
    _pd: std::marker::PhantomData<Req>,
}

impl<Req> RawQueryStreamCodec<Req> {
    pub fn new() -> Self {
        Self {
            _pd: std::marker::PhantomData,
        }
    }
}

pub struct RawQueryStreamEncoder<Req>(std::marker::PhantomData<Req>);

impl<Req> Default for RawQueryStreamEncoder<Req> {
    fn default() -> Self {
        Self(std::marker::PhantomData)
    }
}

impl<Req> tonic::codec::Encoder for RawQueryStreamEncoder<Req>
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

pub struct RawQueryStreamDecoder;

impl tonic::codec::Decoder for RawQueryStreamDecoder {
    type Item = RawQueryStreamFrame;
    type Error = tonic::Status;

    fn decode(
        &mut self,
        src: &mut tonic::codec::DecodeBuf<'_>,
    ) -> Result<Option<Self::Item>, Self::Error> {
        let frame = src.copy_to_bytes(src.remaining());
        RawQueryStreamFrame::decode(frame)
            .map(Some)
            .map_err(|e| tonic::Status::internal(e.to_string()))
    }
}

impl<Req> tonic::codec::Codec for RawQueryStreamCodec<Req>
where
    Req: prost::Message + Send + 'static,
{
    type Encode = Req;
    type Decode = RawQueryStreamFrame;
    type Encoder = RawQueryStreamEncoder<Req>;
    type Decoder = RawQueryStreamDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        RawQueryStreamEncoder::default()
    }

    fn decoder(&mut self) -> Self::Decoder {
        RawQueryStreamDecoder
    }
}

#[inline]
pub fn owned_chunk(chunk: RawQueryChunk) -> crate::ingesterpb::Chunk {
    crate::ingesterpb::Chunk {
        start_timestamp_ms: chunk.start_timestamp_ms,
        end_timestamp_ms: chunk.end_timestamp_ms,
        encoding: chunk.encoding,
        data: chunk.data,
    }
}

#[inline]
pub fn invalid_utf8_error(context: &'static str) -> RawDecodeError {
    RawDecodeError::new(format!("invalid UTF-8 in {context}"))
}

fn raw_query_stream_response_encoded_len(parsed: &RawQueryStreamResponse, _frame: &Bytes) -> usize {
    let mut total = 0usize;
    for series in &parsed.streaming_series {
        total += 1 + crate::raw_wire::varint_len(series.encoded_len as u64) + series.encoded_len;
    }
    if parsed.is_end_of_series_stream {
        total += 2;
    }
    for entry in &parsed.streaming_series_chunks {
        total += 1 + crate::raw_wire::varint_len(entry.encoded_len as u64) + entry.encoded_len;
    }
    total
}

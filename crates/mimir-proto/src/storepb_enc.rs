//! Zero-allocation protobuf wire encoder for `storepb::SeriesResponse` streaming batches.
//!
//! Encodes `StreamingSeriesBatch` (labels straight from borrowed `(&str, &str)` pairs) and
//! `StreamingChunksBatch` (straight from `AggrChunk` slices) into one reusable `BytesMut`, so a
//! batch is a single contiguous frame instead of a tree of `String`/`Vec` heap objects that is
//! encoded and immediately dropped. The output is byte-for-byte what `prost::Message::encode` yields
//! for the equivalent `SeriesResponse`.
//!
//! Ported from wire schema in `pkg/storegateway/storepb/rpc.proto` (`SeriesResponse`,
//! `StreamingSeriesBatch`, `StreamingChunksBatch`) and `types.proto` (`AggrChunk`, `Chunk`).

use bytes::{BufMut, Bytes, BytesMut};

use crate::query_stream_enc::varint_len;
use crate::storepb::AggrChunk;

/// `SeriesResponse.streaming_series` (field 5, length-delimited).
const TAG_STREAMING_SERIES: u8 = 0x2a;
/// `SeriesResponse.streaming_chunks` (field 6, length-delimited).
const TAG_STREAMING_CHUNKS: u8 = 0x32;
/// Room for the outer tag plus the longest possible varint length.
const FRAME_HEADER_RESERVE: usize = 11;

#[inline(always)]
fn write_varint(dst: &mut BytesMut, mut v: u64) {
    if v < 0x80 {
        dst.put_u8(v as u8);
        return;
    }
    let mut buf = [0u8; 10];
    let mut i = 0usize;
    while v >= 0x80 {
        buf[i] = (v as u8 & 0x7f) | 0x80;
        v >>= 7;
        i += 1;
    }
    buf[i] = v as u8;
    dst.extend_from_slice(&buf[..=i]);
}

#[inline(always)]
const fn len_delimited_len(payload: usize) -> usize {
    1 + varint_len(payload as u64) + payload
}

#[inline(always)]
const fn label_payload_len(name_len: usize, value_len: usize) -> usize {
    let n = if name_len == 0 {
        0
    } else {
        len_delimited_len(name_len)
    };
    let v = if value_len == 0 {
        0
    } else {
        len_delimited_len(value_len)
    };
    n + v
}

/// A borrowed aggregate chunk ready for direct wire encoding.
#[derive(Clone, Copy, Debug)]
pub struct ChunkPart<'a> {
    pub min_time: i64,
    pub max_time: i64,
    pub r#type: i32,
    pub data: &'a [u8],
}

impl<'a> From<&'a AggrChunk> for ChunkPart<'a> {
    fn from(chunk: &'a AggrChunk) -> Self {
        Self {
            min_time: chunk.min_time,
            max_time: chunk.max_time,
            r#type: chunk.raw.r#type,
            data: &chunk.raw.data[..],
        }
    }
}

impl ChunkPart<'_> {
    /// == `prost::Message::encoded_len(&AggrChunk)` of the equivalent chunk.
    pub fn encoded_len(&self) -> usize {
        part_payload_len(self).0
    }
}

#[inline(always)]
fn part_payload_len(part: &ChunkPart<'_>) -> (usize, usize) {
    let mut raw = 0usize;
    if part.r#type != 0 {
        raw += 1 + varint_len(part.r#type as i64 as u64);
    }
    if !part.data.is_empty() {
        raw += len_delimited_len(part.data.len());
    }
    let mut len = len_delimited_len(raw);
    if part.min_time != 0 {
        len += 1 + varint_len(part.min_time as u64);
    }
    if part.max_time != 0 {
        len += 1 + varint_len(part.max_time as u64);
    }
    (len, raw)
}

fn write_chunk_part(dst: &mut BytesMut, part: &ChunkPart<'_>) {
    let (len, raw_len) = part_payload_len(part);
    dst.put_u8(0x12); // StreamingChunks.chunks
    write_varint(dst, len as u64);
    if part.min_time != 0 {
        dst.put_u8(0x08); // AggrChunk.min_time
        write_varint(dst, part.min_time as u64);
    }
    if part.max_time != 0 {
        dst.put_u8(0x10); // AggrChunk.max_time
        write_varint(dst, part.max_time as u64);
    }
    dst.put_u8(0x1a); // AggrChunk.raw
    write_varint(dst, raw_len as u64);
    if part.r#type != 0 {
        dst.put_u8(0x08); // Chunk.type
        write_varint(dst, part.r#type as i64 as u64);
    }
    if !part.data.is_empty() {
        dst.put_u8(0x12); // Chunk.data
        write_varint(dst, part.data.len() as u64);
        dst.extend_from_slice(part.data);
    }
}

/// Wire size of one `StreamingChunks` message (excluding its own tag and length prefix), i.e. the
/// quantity Go's `seriesChunks.Size()` budgets a batch with.
pub fn streaming_chunks_parts_payload_len(series_index: u64, parts: &[ChunkPart<'_>]) -> usize {
    let mut len = if series_index != 0 {
        1 + varint_len(series_index)
    } else {
        0
    };
    for part in parts {
        len += len_delimited_len(part_payload_len(part).0);
    }
    len
}

/// `streaming_chunks_parts_payload_len` over the equivalent `AggrChunk` slices.
pub fn streaming_chunks_payload_len(series_index: u64, chunks: &[AggrChunk]) -> usize {
    let mut len = if series_index != 0 {
        1 + varint_len(series_index)
    } else {
        0
    };
    for chunk in chunks {
        len += len_delimited_len(part_payload_len(&ChunkPart::from(chunk)).0);
    }
    len
}

/// Builds `SeriesResponse` frames for streaming series / streaming chunks batches into a single
/// reusable buffer. At most one batch is open at a time.
#[derive(Debug, Default)]
pub struct SeriesBatchEncoder {
    buf: BytesMut,
}

impl SeriesBatchEncoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(capacity + FRAME_HEADER_RESERVE),
        }
    }

    /// Number of bytes buffered in the open batch (excluding the reserved frame header).
    pub fn body_len(&self) -> usize {
        self.buf.len().saturating_sub(FRAME_HEADER_RESERVE)
    }

    fn begin(&mut self) {
        debug_assert!(self.buf.is_empty(), "previous batch was not finished");
        self.buf.reserve(FRAME_HEADER_RESERVE + 4096);
        self.buf.put_bytes(0, FRAME_HEADER_RESERVE);
    }

    fn finish(&mut self, tag: u8) -> Bytes {
        let body = (self.buf.len() - FRAME_HEADER_RESERVE) as u64;
        let vlen = varint_len(body);
        let start = FRAME_HEADER_RESERVE - 1 - vlen;
        self.buf[start] = tag;
        let mut v = body;
        for slot in &mut self.buf[start + 1..FRAME_HEADER_RESERVE] {
            *slot = if v >= 0x80 {
                (v as u8 & 0x7f) | 0x80
            } else {
                v as u8
            };
            v >>= 7;
        }
        drop(self.buf.split_to(start));
        self.buf.split().freeze()
    }

    /// Drops the open batch without producing a frame.
    pub fn abort(&mut self) {
        self.buf.clear();
    }

    /// Opens a `StreamingSeriesBatch` frame.
    pub fn begin_series_batch(&mut self) {
        self.begin();
    }

    /// Appends one `StreamingSeries` to the open series batch from borrowed label pairs.
    pub fn push_series<'a, I>(&mut self, labels: I)
    where
        I: Iterator<Item = (&'a str, &'a str)> + Clone,
    {
        let mut series_len = 0usize;
        for (name, value) in labels.clone() {
            series_len += len_delimited_len(label_payload_len(name.len(), value.len()));
        }
        self.buf.reserve(len_delimited_len(series_len));
        self.buf.put_u8(0x0a); // StreamingSeriesBatch.series
        write_varint(&mut self.buf, series_len as u64);
        for (name, value) in labels {
            let pair_len = label_payload_len(name.len(), value.len());
            self.buf.put_u8(0x0a); // StreamingSeries.labels
            write_varint(&mut self.buf, pair_len as u64);
            if !name.is_empty() {
                self.buf.put_u8(0x0a); // LabelAdapter.name
                write_varint(&mut self.buf, name.len() as u64);
                self.buf.extend_from_slice(name.as_bytes());
            }
            if !value.is_empty() {
                self.buf.put_u8(0x12); // LabelAdapter.value
                write_varint(&mut self.buf, value.len() as u64);
                self.buf.extend_from_slice(value.as_bytes());
            }
        }
    }

    /// Closes the series batch and returns the complete `SeriesResponse` frame.
    pub fn finish_series_batch(&mut self, is_end_of_series_stream: bool) -> Bytes {
        if is_end_of_series_stream {
            self.buf.put_u8(0x10); // StreamingSeriesBatch.is_end_of_series_stream
            self.buf.put_u8(1);
        }
        self.finish(TAG_STREAMING_SERIES)
    }

    /// Opens a `StreamingChunksBatch` frame.
    pub fn begin_chunks_batch(&mut self) {
        self.begin();
    }

    /// Appends one `StreamingChunks` entry to the open chunks batch and returns its payload size
    /// (see [`streaming_chunks_payload_len`]).
    pub fn push_chunks(&mut self, series_index: u64, chunks: &[AggrChunk]) -> usize {
        let payload = streaming_chunks_payload_len(series_index, chunks);
        self.buf.reserve(len_delimited_len(payload));
        self.buf.put_u8(0x0a); // StreamingChunksBatch.series
        write_varint(&mut self.buf, payload as u64);
        if series_index != 0 {
            self.buf.put_u8(0x08); // StreamingChunks.series_index
            write_varint(&mut self.buf, series_index);
        }
        for chunk in chunks {
            write_chunk_part(&mut self.buf, &ChunkPart::from(chunk));
        }
        payload
    }

    /// Appends one `StreamingChunks` entry built from borrowed chunk parts and returns its
    /// payload size (see [`streaming_chunks_parts_payload_len`]).
    pub fn push_chunk_parts(&mut self, series_index: u64, parts: &[ChunkPart<'_>]) -> usize {
        let payload = streaming_chunks_parts_payload_len(series_index, parts);
        self.buf.reserve(len_delimited_len(payload));
        self.buf.put_u8(0x0a); // StreamingChunksBatch.series
        write_varint(&mut self.buf, payload as u64);
        if series_index != 0 {
            self.buf.put_u8(0x08); // StreamingChunks.series_index
            write_varint(&mut self.buf, series_index);
        }
        for part in parts {
            write_chunk_part(&mut self.buf, part);
        }
        payload
    }

    /// Closes the chunks batch and returns the complete `SeriesResponse` frame.
    pub fn finish_chunks_batch(&mut self) -> Bytes {
        self.finish(TAG_STREAMING_CHUNKS)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compat::LabelAdapter;
    use crate::storepb::{
        new_streaming_chunks_response, new_streaming_series_response, Chunk, StreamingChunks,
        StreamingChunksBatch, StreamingSeries, StreamingSeriesBatch,
    };
    use prost::Message as _;

    fn series_cases() -> Vec<Vec<Vec<(&'static str, &'static str)>>> {
        let long: &'static str = Box::leak("x".repeat(300).into_boxed_str());
        vec![
            vec![],
            vec![vec![]],
            vec![vec![], vec![]],
            vec![vec![("__name__", "up")]],
            vec![vec![("", "")], vec![("a", ""), ("", "b")]],
            vec![
                vec![
                    ("__name__", "métric_ünï"),
                    ("job", "日本語"),
                    ("emoji", "🦀"),
                ],
                vec![("long", long), ("k", "v")],
            ],
            vec![(0..64).map(|_| ("name", long)).collect()],
        ]
    }

    #[test]
    fn series_batches_are_byte_identical_to_prost() {
        let mut enc = SeriesBatchEncoder::new();
        for case in series_cases() {
            for end in [false, true] {
                enc.begin_series_batch();
                for labels in &case {
                    enc.push_series(labels.iter().copied());
                }
                let raw = enc.finish_series_batch(end);
                let expected = new_streaming_series_response(StreamingSeriesBatch {
                    series: case
                        .iter()
                        .map(|labels| StreamingSeries {
                            labels: labels
                                .iter()
                                .map(|(n, v)| LabelAdapter {
                                    name: n.to_string(),
                                    value: v.to_string(),
                                })
                                .collect(),
                        })
                        .collect(),
                    is_end_of_series_stream: end,
                })
                .encode_to_vec();
                assert_eq!(&raw[..], &expected[..], "case {case:?} end={end}");
            }
        }
    }

    fn chunk(min: i64, max: i64, typ: i32, data: &[u8]) -> AggrChunk {
        AggrChunk {
            min_time: min,
            max_time: max,
            raw: Chunk {
                r#type: typ,
                data: Bytes::copy_from_slice(data),
            },
        }
    }

    #[test]
    fn chunks_batches_are_byte_identical_to_prost() {
        let big = vec![0xabu8; 70_000];
        let entries: Vec<(u64, Vec<AggrChunk>)> = vec![
            (0, vec![]),
            (0, vec![AggrChunk::default()]),
            (1, vec![chunk(0, 0, 0, &[])]),
            (
                2,
                vec![
                    chunk(1, 2, 0, b"xor"),
                    chunk(3, 4, 1, b"hist"),
                    chunk(5, 6, 2, b"fhist"),
                ],
            ),
            (
                127,
                vec![chunk(-1, i64::MIN, 3, b"x"), chunk(i64::MAX, 0, 5, &big)],
            ),
            (
                u64::MAX,
                vec![chunk(1_700_000_000_000, 1_700_000_120_000, 4, &[0u8; 200])],
            ),
            (128, vec![chunk(0, 5, -1, b"neg-type")]),
        ];
        for upto in 0..=entries.len() {
            let mut enc = SeriesBatchEncoder::new();
            enc.begin_chunks_batch();
            let mut expected_series = Vec::new();
            for (idx, chunks) in &entries[..upto] {
                let payload = enc.push_chunks(*idx, chunks);
                let entry = StreamingChunks {
                    series_index: *idx,
                    chunks: chunks.clone(),
                };
                assert_eq!(payload, entry.encoded_len());
                expected_series.push(entry);
            }
            let raw = enc.finish_chunks_batch();
            let expected = new_streaming_chunks_response(StreamingChunksBatch {
                series: expected_series,
            })
            .encode_to_vec();
            assert_eq!(&raw[..], &expected[..], "upto {upto}");
        }
    }

    #[test]
    fn chunk_parts_are_byte_identical_to_prost() {
        let mut cases: Vec<(u64, Vec<AggrChunk>)> = Vec::new();
        for min_time in [0, 1, -1, i64::MIN, i64::MAX, 1_700_000_000_000] {
            for max_time in [0, 1, -1, i64::MIN, i64::MAX, 1_700_000_000_000] {
                cases.push((0, vec![chunk(min_time, max_time, 0, b"")]));
            }
        }
        for series_index in [0, 1, 127, 128, u64::MAX] {
            for typ in 0..=6 {
                for data_len in [0usize, 1, 127, 128, 16_384] {
                    let data: Vec<u8> = (0..data_len).map(|i| (i as u8).wrapping_mul(31)).collect();
                    cases.push((
                        series_index,
                        vec![chunk(1_700_000_000_000, 1_700_000_120_000, typ, &data)],
                    ));
                }
            }
        }
        for (idx, chunks) in &cases {
            let mut enc = SeriesBatchEncoder::new();
            enc.begin_chunks_batch();
            let parts: Vec<ChunkPart<'_>> = chunks.iter().map(ChunkPart::from).collect();
            let payload = enc.push_chunk_parts(*idx, &parts);
            let entry = StreamingChunks {
                series_index: *idx,
                chunks: chunks.clone(),
            };
            assert_eq!(payload, entry.encoded_len());
            for (part, chunk) in parts.iter().zip(chunks) {
                assert_eq!(part.encoded_len(), prost::Message::encoded_len(chunk));
            }
            let raw = enc.finish_chunks_batch();
            let expected = new_streaming_chunks_response(StreamingChunksBatch {
                series: vec![entry],
            })
            .encode_to_vec();
            assert_eq!(&raw[..], &expected[..], "case {idx}");
        }
    }

    #[test]
    fn encoder_reuses_buffer_across_frames_and_roundtrips() {
        let mut enc = SeriesBatchEncoder::with_capacity(64);
        let mut frames = Vec::new();
        for i in 0..50u64 {
            enc.begin_chunks_batch();
            enc.push_chunks(
                i,
                &[chunk(
                    i as i64,
                    i as i64 + 1,
                    0,
                    &vec![i as u8; (i as usize) * 37],
                )],
            );
            frames.push((i, enc.finish_chunks_batch()));
            enc.begin_series_batch();
            enc.push_series([("i", "v"), ("n", "x")].into_iter());
            let s = enc.finish_series_batch(i == 49);
            let decoded = crate::storepb::SeriesResponse::decode(&s[..]).unwrap();
            assert!(matches!(
                decoded.result,
                Some(crate::storepb::series_response::Result::StreamingSeries(_))
            ));
        }
        for (i, f) in frames {
            let decoded = crate::storepb::SeriesResponse::decode(&f[..]).unwrap();
            let Some(crate::storepb::series_response::Result::StreamingChunks(b)) = decoded.result
            else {
                panic!("not chunks");
            };
            assert_eq!(b.series[0].series_index, i);
            assert_eq!(b.series[0].chunks[0].raw.data.len(), (i as usize) * 37);
        }
    }
}

//! Zero-allocation protobuf wire encoder for `ingesterpb::QueryStreamResponse`.
//!
//! Encodes `QueryStreamSeries` directly from raw Prometheus `stringlabels` bytes or
//! `(name: &[u8], val: &[u8])` iterators, and `QueryStreamSeriesChunks` directly from
//! raw chunk metadata + `&[u8]` chunk payloads into `bytes::BytesMut` without
//! allocating `Vec<cortexpb::LabelPair>`, `Bytes::slice` refcounts, or `Vec<ingesterpb::Chunk>`.
//!
//! Ported from wire schema in `pkg/ingester/client/ingester.proto` (`QueryStreamResponse`).

use bytes::{BufMut, Bytes, BytesMut};

/// Error returned when encoding a `QueryStreamResponse` from raw `stringlabels` bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum QueryStreamEncodeError {
    #[error("truncated stringlabels buffer")]
    TruncatedStringLabels,
}

/// Borrowed raw TSDB chunk view for zero-alloc `QueryStreamResponse` encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawChunk<'a> {
    pub encoding: i32,
    pub min_timestamp_ms: i64,
    pub max_timestamp_ms: i64,
    pub data: &'a [u8],
}

/// Returns the number of bytes required to encode `v` as an unsigned protobuf base-128 varint.
#[inline(always)]
pub const fn varint_len(v: u64) -> usize {
    let bits = 64usize - (v | 1).leading_zeros() as usize;
    (bits * 9 + 64) >> 6
}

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

/// Backpatches a 2-byte length placeholder at `len_pos` for the payload written
/// in `[body_start..dst.len())`, shrinking or growing the varint in place.
#[inline(always)]
fn backpatch_len_prefixed(dst: &mut BytesMut, len_pos: usize, body_start: usize, payload_len: usize) {
    let actual_vlen = varint_len(payload_len as u64);
    if actual_vlen == 2 {
        let v = payload_len as u64;
        dst[len_pos] = (v as u8 & 0x7f) | 0x80;
        dst[len_pos + 1] = (v >> 7) as u8;
    } else if actual_vlen == 1 {
        dst[len_pos] = payload_len as u8;
        dst.copy_within(body_start.., len_pos + 1);
        dst.truncate(dst.len() - 1);
    } else {
        let extra = actual_vlen - 2;
        let old_len = dst.len();
        dst.resize(old_len + extra, 0);
        dst.copy_within(body_start..old_len, body_start + extra);
        let mut v = payload_len as u64;
        let mut idx = len_pos;
        while v >= 0x80 {
            dst[idx] = (v as u8 & 0x7f) | 0x80;
            v >>= 7;
            idx += 1;
        }
        dst[idx] = v as u8;
    }
}

#[cold]
#[inline(never)]
fn decode_stringlabel_len_slow(
    data: &[u8],
    pos: usize,
) -> Result<(usize, usize), QueryStreamEncodeError> {
    let tail = data
        .get(pos + 1..pos + 4)
        .ok_or(QueryStreamEncodeError::TruncatedStringLabels)?;
    let len = (tail[0] as usize) | ((tail[1] as usize) << 8) | ((tail[2] as usize) << 16);
    Ok((len, pos + 4))
}

#[inline(always)]
fn decode_stringlabel_len(
    data: &[u8],
    pos: usize,
) -> Result<(usize, usize), QueryStreamEncodeError> {
    let b = *data
        .get(pos)
        .ok_or(QueryStreamEncodeError::TruncatedStringLabels)?;
    if b < 255 {
        Ok((b as usize, pos + 1))
    } else {
        decode_stringlabel_len_slow(data, pos)
    }
}

#[inline(always)]
fn label_pair_payload_len(name_len: usize, val_len: usize) -> usize {
    let k = if name_len == 0 {
        0
    } else {
        1 + varint_len(name_len as u64) + name_len
    };
    let v = if val_len == 0 {
        0
    } else {
        1 + varint_len(val_len as u64) + val_len
    };
    k + v
}

#[inline(always)]
fn write_label_pair(dst: &mut BytesMut, name: &[u8], val: &[u8], pair_payload_len: usize) {
    dst.put_u8(0x0a); // field 1 (QueryStreamSeries.labels), wire type 2
    write_varint(dst, pair_payload_len as u64);
    if !name.is_empty() {
        dst.put_u8(0x0a); // field 1 (LabelPair.name), wire type 2
        write_varint(dst, name.len() as u64);
        dst.extend_from_slice(name);
    }
    if !val.is_empty() {
        dst.put_u8(0x12); // field 2 (LabelPair.value), wire type 2
        write_varint(dst, val.len() as u64);
        dst.extend_from_slice(val);
    }
}

/// Returns the exact protobuf payload length of one raw TSDB chunk.
#[inline(always)]
fn raw_chunk_payload_len(chunk: &RawChunk<'_>) -> usize {
    let mut len = 0usize;
    if chunk.min_timestamp_ms != 0 {
        len += 1 + varint_len(chunk.min_timestamp_ms as u64);
    }
    if chunk.max_timestamp_ms != 0 {
        len += 1 + varint_len(chunk.max_timestamp_ms as u64);
    }
    if chunk.encoding != 0 {
        len += 1 + varint_len(chunk.encoding as i64 as u64);
    }
    if !chunk.data.is_empty() {
        len += 1 + varint_len(chunk.data.len() as u64) + chunk.data.len();
    }
    len
}

#[inline(always)]
fn write_raw_chunk(dst: &mut BytesMut, chunk: &RawChunk<'_>, payload_len: usize) {
    dst.put_u8(0x12); // field 2 (QueryStreamSeriesChunks.chunks), wire type 2
    write_varint(dst, payload_len as u64);
    if chunk.min_timestamp_ms != 0 {
        dst.put_u8(0x08); // field 1 (start_timestamp_ms), wire type 0
        write_varint(dst, chunk.min_timestamp_ms as u64);
    }
    if chunk.max_timestamp_ms != 0 {
        dst.put_u8(0x10); // field 2 (end_timestamp_ms), wire type 0
        write_varint(dst, chunk.max_timestamp_ms as u64);
    }
    if chunk.encoding != 0 {
        dst.put_u8(0x18); // field 3 (encoding), wire type 0
        write_varint(dst, chunk.encoding as i64 as u64);
    }
    if !chunk.data.is_empty() {
        dst.put_u8(0x22); // field 4 (data), wire type 2
        write_varint(dst, chunk.data.len() as u64);
        dst.extend_from_slice(chunk.data);
    }
}

/// Spare capacity `write_stringlabels_entry` guarantees before writing one entry.
///
/// 3 + 2*L + 28 covers the outer tag, the 2-byte length placeholder, the
/// optional chunk_count field (<= 11 bytes) and the worst-case expansion of
/// every label pair (each pair writes at most twice its stringlabels bytes).
/// Slice lengths are at most isize::MAX; the saturating ops keep it total.
#[inline(always)]
const fn stringlabels_entry_scratch_len(sl_len: usize) -> usize {
    sl_len.saturating_mul(2).saturating_add(31)
}

#[inline(always)]
fn write_stringlabels_entry(
    dst: &mut BytesMut,
    outer_tag: u8,
    stringlabels: &[u8],
    chunk_count: Option<i64>,
) -> Result<(), QueryStreamEncodeError> {
    let sl_len = stringlabels.len();
    // Guarantee spare capacity before the raw fast-copy writes below. The
    // 2-byte placeholder can shrink by one byte at the end, so an exact
    // wire-size reservation would let the final pair write one byte past
    // capacity for payloads that land below 128 bytes on the 2-byte path.
    // Batch callers that pre-size with the `estimate_*` helpers include this
    // scratch for the largest entry, so this check normally does not grow.
    let max_needed = stringlabels_entry_scratch_len(sl_len);
    if max_needed > dst.capacity().saturating_sub(dst.len()) {
        dst.reserve(max_needed);
    }
    // A 1-byte length varint is only possible for short stringlabels: above
    // 63 bytes even the maximum 11-byte chunk_count field makes 2*L + cc >= 128.
    // Skipping the chunk_count varint work for longer entries keeps the common
    // multi-label path cheap.
    let one_byte_len = if sl_len < 64 {
        let cc_len = match chunk_count {
            Some(cc) if cc != 0 => 1 + varint_len(cc as u64),
            _ => 0,
        };
        sl_len.saturating_mul(2).saturating_add(cc_len) < 128
    } else {
        false
    };
    let start_len = dst.len();
    dst.put_u8(outer_tag);
    let len_pos = dst.len();
    if one_byte_len {
        dst.put_u8(0);
    } else {
        dst.put_u16(0);
    }
    let body_start = dst.len();

    let mut pos = 0usize;
    while pos < sl_len {
        let b0 = stringlabels[pos];
        if b0 < 128 && pos + 1 + (b0 as usize) < sl_len {
            let klen = b0 as usize;
            let kstart = pos + 1;
            let kend = kstart + klen;
            let b1 = stringlabels[kend];
            if b1 < 128 && kend + 1 + (b1 as usize) <= sl_len {
                let vlen = b1 as usize;
                let vstart = kend + 1;
                let vend = vstart + vlen;
                pos = vend;
                if klen > 0 && vlen > 0 {
                    let pair_len = 4 + klen + vlen;
                    if pair_len < 128 {
                        let total = 6 + klen + vlen;
                        // The scratch reserve above makes this branch cold;
                        // the unsafe write below relies only on this check.
                        if BufMut::chunk_mut(dst).len() < total {
                            write_label_pair(
                                dst,
                                &stringlabels[kstart..kend],
                                &stringlabels[vstart..vend],
                                pair_len,
                            );
                            continue;
                        }
                        // SAFETY: the check above guarantees spare capacity >= `total`.
                        // `BufMut::chunk_mut` returns `&mut UninitSlice` covering spare capacity
                        // `[dst.len()..dst.capacity()]` with valid Stacked-Borrows provenance.
                        unsafe {
                            let spare = BufMut::chunk_mut(dst);
                            debug_assert!(spare.len() >= total);
                            let ptr = spare.as_mut_ptr();
                            *ptr = 0x0a;
                            *ptr.add(1) = pair_len as u8;
                            *ptr.add(2) = 0x0a;
                            *ptr.add(3) = klen as u8;
                            std::ptr::copy_nonoverlapping(
                                stringlabels.as_ptr().add(kstart),
                                ptr.add(4),
                                klen,
                            );
                            *ptr.add(4 + klen) = 0x12;
                            *ptr.add(5 + klen) = vlen as u8;
                            std::ptr::copy_nonoverlapping(
                                stringlabels.as_ptr().add(vstart),
                                ptr.add(6 + klen),
                                vlen,
                            );
                            BufMut::advance_mut(dst, total);
                        }
                        continue;
                    }
                }
                let pair_len = label_pair_payload_len(klen, vlen);
                write_label_pair(dst, &stringlabels[kstart..kend], &stringlabels[vstart..vend], pair_len);
                continue;
            }
        }
        let (klen, kstart) = match decode_stringlabel_len(stringlabels, pos) {
            Ok(v) => v,
            Err(e) => {
                dst.truncate(start_len);
                return Err(e);
            }
        };
        let Some(kend) = kstart.checked_add(klen).filter(|&e| e <= sl_len) else {
            dst.truncate(start_len);
            return Err(QueryStreamEncodeError::TruncatedStringLabels);
        };
        let (vlen, vstart) = match decode_stringlabel_len(stringlabels, kend) {
            Ok(v) => v,
            Err(e) => {
                dst.truncate(start_len);
                return Err(e);
            }
        };
        let Some(vend) = vstart.checked_add(vlen).filter(|&e| e <= sl_len) else {
            dst.truncate(start_len);
            return Err(QueryStreamEncodeError::TruncatedStringLabels);
        };
        pos = vend;
        let pair_len = label_pair_payload_len(klen, vlen);
        write_label_pair(dst, &stringlabels[kstart..kend], &stringlabels[vstart..vend], pair_len);
    }
    if let Some(cc) = chunk_count {
        if cc != 0 {
            dst.put_u8(0x10);
            write_varint(dst, cc as u64);
        }
    }

    let payload_len = dst.len() - body_start;
    if one_byte_len {
        debug_assert!(payload_len < 128);
        dst[len_pos] = payload_len as u8;
    } else {
        backpatch_len_prefixed(dst, len_pos, body_start, payload_len);
    }
    Ok(())
}

/// Typical-case wire size of one stringlabels entry, from lengths only.
///
/// Reads only the slice length and chunk count, never the label bytes. This
/// is an estimate, not a bound: typical label pairs carry ~4 bytes of protobuf
/// overhead per ~20+ stringlabels bytes, which 1.25x + 8 covers. Stringlabels
/// made mostly of tiny pairs can exceed it, which only costs a buffer grow.
#[inline(always)]
fn stringlabels_entry_estimate_len(stringlabels_len: usize, chunk_count: Option<i64>) -> usize {
    let cc_len = match chunk_count {
        Some(cc) if cc != 0 => 1 + varint_len(cc as u64),
        _ => 0,
    };
    stringlabels_len
        .saturating_add(stringlabels_len >> 2)
        .saturating_add(8)
        .saturating_add(cc_len)
}

/// Sums per-entry estimates and adds the scratch the largest entry needs on
/// top of its own estimate, so the per-entry capacity check in
/// `write_stringlabels_entry` does not grow a buffer pre-sized with this value
/// as long as every entry stays within its estimate.
fn estimate_stringlabels_batch_len<I>(entries: I) -> usize
where
    I: IntoIterator<Item = (usize, Option<i64>)>,
{
    let mut total = 0usize;
    let mut max_sl_len = None::<usize>;
    for (sl_len, chunk_count) in entries {
        total = total.saturating_add(stringlabels_entry_estimate_len(sl_len, chunk_count));
        max_sl_len = Some(max_sl_len.map_or(sl_len, |m| m.max(sl_len)));
    }
    match max_sl_len {
        None => 0,
        Some(max) => total.saturating_add(
            stringlabels_entry_scratch_len(max)
                .saturating_sub(stringlabels_entry_estimate_len(max, None)),
        ),
    }
}

/// Capacity estimate for a `QueryStreamResponse` holding `series` as
/// stringlabels entries (plus the end-of-series marker when requested).
///
/// O(N_series) over slice lengths only; see `stringlabels_entry_estimate_len`
/// for when it can fall short. Pre-size the buffer with this value before
/// `encode_query_stream_timeseries_batch` or a run of
/// `QueryStreamBatchBuilder::push_series_stringlabels` calls.
pub fn estimate_query_stream_timeseries_batch_len<'a, I>(
    series: I,
    is_end_of_series_stream: bool,
) -> usize
where
    I: IntoIterator<Item = (&'a [u8], i64)>,
{
    let est = estimate_stringlabels_batch_len(
        series
            .into_iter()
            .map(|(stringlabels, chunk_count)| (stringlabels.len(), Some(chunk_count))),
    );
    if is_end_of_series_stream {
        est.saturating_add(2)
    } else {
        est
    }
}

/// Capacity estimate for a `MetricsForLabelMatchersResponse` holding
/// `metrics`. Pre-size the buffer with this value before
/// `encode_metrics_for_label_matchers_response`.
pub fn estimate_metrics_for_label_matchers_response_len<'a, I>(metrics: I) -> usize
where
    I: IntoIterator<Item = &'a [u8]>,
{
    estimate_stringlabels_batch_len(metrics.into_iter().map(|sl| (sl.len(), None)))
}

/// Appends one `QueryStreamResponse.streaming_series` entry (field 3) encoded directly from
/// raw `stringlabels` bytes into `dst`.
pub fn encode_query_stream_series_stringlabels(
    dst: &mut BytesMut,
    stringlabels: &[u8],
    chunk_count: i64,
) -> Result<(), QueryStreamEncodeError> {
    write_stringlabels_entry(dst, 0x1a, stringlabels, Some(chunk_count))
}

/// Appends one `MetricsForLabelMatchersResponse.metric` entry (field 1, tag `0x0a`) encoded
/// directly from raw `stringlabels` bytes into `dst` without allocating `Vec<LabelPair>`.
pub fn encode_metric_stringlabels(
    dst: &mut BytesMut,
    stringlabels: &[u8],
) -> Result<(), QueryStreamEncodeError> {
    write_stringlabels_entry(dst, 0x0a, stringlabels, None)
}

/// Encodes a sequence of raw `stringlabels` byte slices into a single
/// `MetricsForLabelMatchersResponse` protobuf message in `dst`.
///
/// Makes no up-front reservation of its own (one-shot iterators are fine):
/// pre-size `dst` with `estimate_metrics_for_label_matchers_response_len` to
/// encode typical label sets into a single allocation.
pub fn encode_metrics_for_label_matchers_response<'a, I>(
    dst: &mut BytesMut,
    metrics: I,
) -> Result<(), QueryStreamEncodeError>
where
    I: IntoIterator<Item = &'a [u8]>,
{
    for sl in metrics {
        write_stringlabels_entry(dst, 0x0a, sl, None)?;
    }
    Ok(())
}

/// Appends one `QueryStreamResponse.streaming_series` entry (field 3) encoded directly from an
/// iterator of `(name, val)` byte slices using single-pass varint backpatching.
pub fn encode_query_stream_series_pairs<'a, I>(dst: &mut BytesMut, labels: I, chunk_count: i64)
where
    I: IntoIterator<Item = (&'a [u8], &'a [u8])>,
{
    dst.reserve(256);
    dst.put_u8(0x1a); // field 3 (QueryStreamResponse.streaming_series), wire type 2
    // Reserve 2 bytes for the varint length (exact for 128..=16383 byte series, single copy_within otherwise).
    dst.put_u16(0);
    let body_start = dst.len();

    for (name, val) in labels {
        let pair_len = label_pair_payload_len(name.len(), val.len());
        write_label_pair(dst, name, val, pair_len);
    }
    if chunk_count != 0 {
        dst.put_u8(0x10); // field 2 (QueryStreamSeries.chunk_count), wire type 0
        write_varint(dst, chunk_count as u64);
    }

    let payload_len = dst.len() - body_start;
    let actual_vlen = varint_len(payload_len as u64);
    if actual_vlen == 2 {
        let v = payload_len as u64;
        dst[body_start - 2] = (v as u8 & 0x7f) | 0x80;
        dst[body_start - 1] = (v >> 7) as u8;
    } else if actual_vlen == 1 {
        dst[body_start - 2] = payload_len as u8;
        dst.copy_within(body_start.., body_start - 1);
        dst.truncate(dst.len() - 1);
    } else {
        let extra = actual_vlen - 2;
        let old_len = dst.len();
        dst.resize(old_len + extra, 0);
        dst.copy_within(body_start..old_len, body_start + extra);
        let mut v = payload_len as u64;
        let mut idx = body_start - 2;
        while v >= 0x80 {
            dst[idx] = (v as u8 & 0x7f) | 0x80;
            v >>= 7;
            idx += 1;
        }
        dst[idx] = v as u8;
    }
}

/// Returns the exact protobuf wire byte length of one `QueryStreamResponse.streaming_series_chunks`
/// entry (field 5 tag + varint length + payload).
#[inline]
pub fn encoded_series_chunks_len(series_index: u64, chunks: &[RawChunk<'_>]) -> usize {
    let payload = series_chunks_payload_len(series_index, chunks);
    1 + varint_len(payload as u64) + payload
}

/// Size of QueryStreamSeriesChunks itself (Go's seriesChunks.Size() batch budget).
#[inline]
pub fn series_chunks_payload_len(series_index: u64, chunks: &[RawChunk<'_>]) -> usize {
    series_chunks_payload_len_iter(series_index, chunks.iter().copied())
}

/// Exact payload length of one `QueryStreamSeriesChunks` entry from an iterator of raw chunks.
#[inline]
pub fn series_chunks_payload_len_iter<'a, I>(series_index: u64, chunks: I) -> usize
where
    I: IntoIterator<Item = RawChunk<'a>>,
{
    let mut payload_len = if series_index != 0 {
        1 + varint_len(series_index)
    } else {
        0
    };
    for chunk in chunks {
        let clen = raw_chunk_payload_len(&chunk);
        payload_len += 1 + varint_len(clen as u64) + clen;
    }
    payload_len
}

/// Appends one `QueryStreamResponse.streaming_series_chunks` entry (field 5) directly from raw
/// chunk metadata + `&[u8]` chunk bytes into `dst`.
pub fn encode_query_stream_series_chunks(
    dst: &mut BytesMut,
    series_index: u64,
    chunks: &[RawChunk<'_>],
) {
    let sc_payload_len = series_chunks_payload_len(series_index, chunks);
    dst.reserve(1 + varint_len(sc_payload_len as u64) + sc_payload_len);
    write_series_chunks(dst, series_index, sc_payload_len, chunks.iter().copied());
}

/// Writes one `QueryStreamResponse.streaming_series_chunks` entry (field 5).
///
/// `payload_len` is written verbatim as the entry's length prefix, so it must
/// equal `series_chunks_payload_len_iter(series_index, chunks)` for exactly the
/// items `chunks` yields here; any mismatch produces a corrupt message
/// (checked by a debug assertion). Capacity is grown as needed.
#[inline]
fn write_series_chunks<'a, I>(dst: &mut BytesMut, series_index: u64, payload_len: usize, chunks: I)
where
    I: IntoIterator<Item = RawChunk<'a>>,
{
    dst.put_u8(0x2a); // field 5 (QueryStreamResponse.streaming_series_chunks), wire type 2
    write_varint(dst, payload_len as u64);
    let body_start = dst.len();
    if series_index != 0 {
        dst.put_u8(0x08); // field 1 (QueryStreamSeriesChunks.series_index), wire type 0
        write_varint(dst, series_index);
    }
    for chunk in chunks {
        let clen = raw_chunk_payload_len(&chunk);
        write_raw_chunk(dst, &chunk, clen);
    }
    debug_assert_eq!(
        dst.len() - body_start,
        payload_len,
        "streaming_series_chunks payload_len does not match the bytes written"
    );
}

/// Encodes a batch of `(stringlabels_bytes, chunk_count)` series into a single `QueryStreamResponse`
/// protobuf message in `dst`.
///
/// Makes no up-front reservation of its own (one-shot iterators are fine):
/// pre-size `dst` with `estimate_query_stream_timeseries_batch_len` to encode
/// typical label sets into a single allocation.
pub fn encode_query_stream_timeseries_batch<'a, I>(
    dst: &mut BytesMut,
    series: I,
    is_end_of_series_stream: bool,
) -> Result<(), QueryStreamEncodeError>
where
    I: IntoIterator<Item = (&'a [u8], i64)>,
{
    for (stringlabels, chunk_count) in series {
        write_stringlabels_entry(dst, 0x1a, stringlabels, Some(chunk_count))?;
    }
    if is_end_of_series_stream {
        dst.extend_from_slice(&[0x20, 0x01]);
    }
    Ok(())
}

/// Encodes a batch of `(series_index, chunks)` entries into a single `QueryStreamResponse`
/// protobuf message in `dst`.
///
/// Reserves the exact wire length once up front (an O(N_chunks) pass over
/// chunk metadata and data lengths), so the batch is written without growing.
pub fn encode_query_stream_chunks_batch(
    dst: &mut BytesMut,
    series_chunks: &[(u64, &[RawChunk<'_>])],
) {
    let total = series_chunks.iter().fold(0usize, |total, (series_index, chunks)| {
        total.saturating_add(encoded_series_chunks_len(*series_index, chunks))
    });
    dst.reserve(total);
    for (series_index, chunks) in series_chunks {
        encode_query_stream_series_chunks(dst, *series_index, chunks);
    }
}

/// Reusable builder for zero-alloc `QueryStreamResponse` protobuf messages in `BytesMut`.
#[derive(Debug, Default)]
pub struct QueryStreamBatchBuilder {
    buf: BytesMut,
    end_of_series_written: bool,
}

impl QueryStreamBatchBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(capacity),
            end_of_series_written: false,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    #[inline]
    pub fn clear(&mut self) {
        self.buf.clear();
        self.end_of_series_written = false;
    }

    /// Reserves capacity for at least `additional` more bytes in the current batch.
    ///
    /// Streaming callers that reuse a builder across `finish()` should call this before
    /// starting the next batch so the retained allocation can grow without a mid-batch
    /// realloc/copy.
    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        self.buf.reserve(additional);
    }

    /// Returns the number of bytes the current batch allocation can hold without reallocating.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.buf.capacity()
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.buf
    }

    #[inline]
    pub fn push_series_stringlabels(
        &mut self,
        stringlabels: &[u8],
        chunk_count: i64,
    ) -> Result<(), QueryStreamEncodeError> {
        write_stringlabels_entry(&mut self.buf, 0x1a, stringlabels, Some(chunk_count))
    }

    #[inline]
    pub fn push_series_pairs<'a, I>(&mut self, labels: I, chunk_count: i64)
    where
        I: IntoIterator<Item = (&'a [u8], &'a [u8])>,
    {
        encode_query_stream_series_pairs(&mut self.buf, labels, chunk_count);
    }

    #[inline]
    pub fn set_end_of_series_stream(&mut self) {
        if !self.end_of_series_written {
            self.buf.extend_from_slice(&[0x20, 0x01]);
            self.end_of_series_written = true;
        }
    }

    #[inline]
    pub fn push_series_chunks(&mut self, series_index: u64, chunks: &[RawChunk<'_>]) {
        encode_query_stream_series_chunks(&mut self.buf, series_index, chunks);
    }

    /// Appends one `streaming_series_chunks` entry from an iterator of raw chunks
    /// whose payload length the caller already computed.
    ///
    /// `payload_len` must equal `series_chunks_payload_len_iter(series_index, chunks)`
    /// for exactly the items `chunks` yields here, or the output is corrupt
    /// (checked by a debug assertion).
    #[inline]
    pub fn push_series_chunks_iter_with_len<'a, I>(
        &mut self,
        series_index: u64,
        payload_len: usize,
        chunks: I,
    ) where
        I: IntoIterator<Item = RawChunk<'a>>,
    {
        write_series_chunks(&mut self.buf, series_index, payload_len, chunks);
    }

    /// Splits off the encoded protobuf message as `Bytes`, retaining buffer capacity for reuse.
    #[inline]
    pub fn finish(&mut self) -> Bytes {
        self.end_of_series_written = false;
        self.buf.split().freeze()
    }

    /// Splits off the encoded protobuf message as `BytesMut`, retaining remaining spare capacity.
    #[inline]
    pub fn take_bytes_mut(&mut self) -> BytesMut {
        self.end_of_series_written = false;
        self.buf.split()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{cortexpb, ingesterpb};
    use prost::Message;

    fn encode_stringlabels(pairs: &[(&[u8], &[u8])]) -> Vec<u8> {
        let mut buf = Vec::new();
        for &(k, v) in pairs {
            for part in [k, v] {
                if part.len() < 255 {
                    buf.push(part.len() as u8);
                } else {
                    buf.push(255);
                    buf.push((part.len() & 0xff) as u8);
                    buf.push(((part.len() >> 8) & 0xff) as u8);
                    buf.push(((part.len() >> 16) & 0xff) as u8);
                }
                buf.extend_from_slice(part);
            }
        }
        buf
    }

    fn make_prost_series(pairs: &[(&[u8], &[u8])], chunk_count: i64) -> ingesterpb::QueryStreamSeries {
        ingesterpb::QueryStreamSeries {
            labels: pairs
                .iter()
                .map(|&(k, v)| cortexpb::LabelPair {
                    name: Bytes::copy_from_slice(k),
                    value: Bytes::copy_from_slice(v),
                })
                .collect(),
            chunk_count,
        }
    }

    #[test]
    fn test_varint_len_boundaries() {
        let mut test_vals = vec![0u64, 1, 127, 128, u64::MAX - 1, u64::MAX];
        for shift in 1..64 {
            let p = 1u64 << shift;
            test_vals.push(p - 1);
            test_vals.push(p);
            test_vals.push(p + 1);
        }
        for v in test_vals {
            let mut tmp = BytesMut::new();
            write_varint(&mut tmp, v);
            assert_eq!(tmp.len(), varint_len(v), "varint_len mismatch for {v}");
            assert_eq!(tmp.len(), prost::encoding::encoded_len_varint(v));
        }
    }

    #[test]
    fn test_series_batch_parity_empty_long_and_negative_counts() {
        let long_k = vec![b'k'; 300];
        let long_v = vec![b'v'; 17_000];
        let s1: Vec<(&[u8], &[u8])> = vec![];
        let s2: Vec<(&[u8], &[u8])> = vec![(b"", b""), (b"only_k", b""), (b"", b"only_v")];
        let s3: Vec<(&[u8], &[u8])> = vec![
            (b"__name__", b"http_requests_total"),
            (b"instance", b"10.0.0.1:8080"),
            (b"job", b"api"),
        ];
        let s4: Vec<(&[u8], &[u8])> = vec![(&long_k, &long_v)];

        let cases = vec![
            (s1, 0i64),
            (s2, -1i64),
            (s3, 42i64),
            (s4, i64::MIN),
        ];

        let encoded_sl: Vec<(Vec<u8>, i64)> = cases
            .iter()
            .map(|(pairs, cc)| (encode_stringlabels(pairs), *cc))
            .collect();

        for end_flag in [false, true] {
            let mut dst = BytesMut::new();
            encode_query_stream_timeseries_batch(
                &mut dst,
                encoded_sl.iter().map(|(b, cc)| (b.as_slice(), *cc)),
                end_flag,
            )
            .unwrap();

            let mut builder_pairs = QueryStreamBatchBuilder::with_capacity(4096);
            for (pairs, cc) in &cases {
                builder_pairs.push_series_pairs(pairs.iter().copied(), *cc);
            }
            if end_flag {
                builder_pairs.set_end_of_series_stream();
            }
            let pairs_bytes = builder_pairs.finish();

            let prost_msg = ingesterpb::QueryStreamResponse {
                streaming_series: cases
                    .iter()
                    .map(|(pairs, cc)| make_prost_series(pairs, *cc))
                    .collect(),
                is_end_of_series_stream: end_flag,
                streaming_series_chunks: Vec::new(),
            };
            let prost_bytes = prost_msg.encode_to_vec();

            assert_eq!(&dst[..], &prost_bytes[..], "stringlabels wire mismatch (end={end_flag})");
            assert_eq!(&pairs_bytes[..], &prost_bytes[..], "pairs wire mismatch (end={end_flag})");

            let decoded = ingesterpb::QueryStreamResponse::decode(&dst[..]).unwrap();
            assert_eq!(decoded, prost_msg);
        }
    }

    #[test]
    fn test_chunks_batch_parity_all_encodings_and_negative_timestamps() {
        let encodings = [0, 4, 5, 6, 7, 8, 9, -1, i32::MIN, i32::MAX];
        let payload_small = b"xor-chunk-bytes";
        let payload_large = vec![0xab; 4096];

        let mut raw_chunks = Vec::new();
        let mut prost_chunks = Vec::new();
        for (idx, &enc) in encodings.iter().enumerate() {
            let (min_ts, max_ts, data): (i64, i64, &[u8]) = match idx % 4 {
                0 => (0, 0, &[]),
                1 => (-1_700_000_000_000, -1_699_999_000_000, payload_small),
                2 => (i64::MIN, i64::MAX, &payload_large),
                _ => (-1, 0, b"\x00\x01\x02"),
            };
            raw_chunks.push(RawChunk {
                encoding: enc,
                min_timestamp_ms: min_ts,
                max_timestamp_ms: max_ts,
                data,
            });
            prost_chunks.push(ingesterpb::Chunk {
                start_timestamp_ms: min_ts,
                end_timestamp_ms: max_ts,
                encoding: enc,
                data: Bytes::copy_from_slice(data),
            });
        }

        let empty_slice: &[RawChunk<'_>] = &[];
        let mut builder = QueryStreamBatchBuilder::with_capacity(8192);
        builder.push_series_chunks(0, empty_slice);
        builder.push_series_chunks(1, &raw_chunks[..4]);
        builder.push_series_chunks(u64::MAX, &raw_chunks[4..]);
        let wire = builder.finish();

        let prost_msg = ingesterpb::QueryStreamResponse {
            streaming_series: Vec::new(),
            is_end_of_series_stream: false,
            streaming_series_chunks: vec![
                ingesterpb::QueryStreamSeriesChunks {
                    series_index: 0,
                    chunks: Vec::new(),
                },
                ingesterpb::QueryStreamSeriesChunks {
                    series_index: 1,
                    chunks: prost_chunks[..4].to_vec(),
                },
                ingesterpb::QueryStreamSeriesChunks {
                    series_index: u64::MAX,
                    chunks: prost_chunks[4..].to_vec(),
                },
            ],
        };
        let prost_wire = prost_msg.encode_to_vec();

        assert_eq!(&wire[..], &prost_wire[..]);
        let decoded = ingesterpb::QueryStreamResponse::decode(&wire[..]).unwrap();
        assert_eq!(decoded, prost_msg);
    }

    #[test]
    fn test_multi_mb_batch_parity() {
        let num_series = if cfg!(miri) { 24usize } else { 2000usize };
        let num_chunks = if cfg!(miri) { 8u64 } else { 1000u64 };
        let mut sl_items = Vec::with_capacity(num_series);
        let mut prost_series = Vec::with_capacity(num_series);
        for i in 0..num_series {
            let metric = format!("metric_{i}");
            let pod = format!("pod-{:05}", i);
            let pairs: Vec<(&[u8], &[u8])> = vec![
                (b"__name__", metric.as_bytes()),
                (b"cluster", b"prod-eu-west-1"),
                (b"namespace", b"monitoring"),
                (b"pod", pod.as_bytes()),
            ];
            sl_items.push((encode_stringlabels(&pairs), (i % 7) as i64));
            prost_series.push(make_prost_series(&pairs, (i % 7) as i64));
        }

        let big_chunk = vec![0x5a; 4096];
        let mut builder = QueryStreamBatchBuilder::with_capacity(if cfg!(miri) { 4096 } else { 64 * 1024 });
        for (sl, cc) in &sl_items {
            builder.push_series_stringlabels(sl, *cc).unwrap();
        }
        builder.set_end_of_series_stream();

        let mut prost_sc = Vec::with_capacity(num_chunks as usize);
        for i in 0..num_chunks {
            let rc = [RawChunk {
                encoding: 4,
                min_timestamp_ms: 1_700_000_000_000 + i as i64 * 1000,
                max_timestamp_ms: 1_700_000_060_000 + i as i64 * 1000,
                data: &big_chunk,
            }];
            builder.push_series_chunks(i, &rc);
            prost_sc.push(ingesterpb::QueryStreamSeriesChunks {
                series_index: i,
                chunks: vec![ingesterpb::Chunk {
                    start_timestamp_ms: rc[0].min_timestamp_ms,
                    end_timestamp_ms: rc[0].max_timestamp_ms,
                    encoding: 4,
                    data: Bytes::from_static(&[0x5a; 4096]),
                }],
            });
        }

        let wire = builder.finish();
        let min_wire_len = if cfg!(miri) { 32 * 1024 } else { 4 * 1024 * 1024 };
        assert!(wire.len() > min_wire_len);

        let prost_msg = ingesterpb::QueryStreamResponse {
            streaming_series: prost_series,
            is_end_of_series_stream: true,
            streaming_series_chunks: prost_sc,
        };
        let prost_wire = prost_msg.encode_to_vec();
        assert_eq!(&wire[..], &prost_wire[..]);

        let decoded = ingesterpb::QueryStreamResponse::decode(&wire[..]).unwrap();
        assert_eq!(decoded, prost_msg);
    }

    fn make_stringlabels_batch(series_count: usize, typical: bool) -> Vec<Vec<u8>> {
        (0..series_count)
            .map(|i| {
                if typical {
                    let metric = [
                        "http_server_requests_total",
                        "grpc_server_handled_total",
                        "process_cpu_seconds_total",
                    ][i % 3];
                    let instance = format!("10.42.{}.{}:8080", (i >> 8) & 0xff, i & 0xff);
                    let job = format!("prod-{}/service", ["api", "checkout", "auth"][i % 3]);
                    let pod = format!("svc-{}-{:05}", ["api", "checkout", "auth"][i % 3], i);
                    encode_stringlabels(&[
                        (b"__name__", metric.as_bytes()),
                        (b"cluster", b"prod-us-east-1"),
                        (b"container", b"application"),
                        (b"instance", instance.as_bytes()),
                        (b"job", job.as_bytes()),
                        (b"namespace", b"prod-monitoring"),
                        (b"pod", pod.as_bytes()),
                        (b"status_code", b"200"),
                        (b"region", b"us-east-1"),
                        (b"shard", b"0001"),
                    ])
                } else {
                    let pod = format!("p{i}");
                    encode_stringlabels(&[
                        (b"__name__", b"up"),
                        (b"job", b"api"),
                        (b"pod", pod.as_bytes()),
                    ])
                }
            })
            .collect()
    }

    fn prost_response(series: &[(&[u8], i64)], end: bool) -> Vec<u8> {
        ingesterpb::QueryStreamResponse {
            streaming_series: series
                .iter()
                .map(|(sl, cc)| ingesterpb::QueryStreamSeries {
                    labels: decode_stringlabels(sl),
                    chunk_count: *cc,
                })
                .collect(),
            is_end_of_series_stream: end,
            streaming_series_chunks: Vec::new(),
        }
        .encode_to_vec()
    }

    fn decode_stringlabels(sl: &[u8]) -> Vec<cortexpb::LabelPair> {
        let mut out = Vec::new();
        let mut pos = 0;
        while pos < sl.len() {
            let (klen, kstart) = decode_stringlabel_len(sl, pos).unwrap();
            let (vlen, vstart) = decode_stringlabel_len(sl, kstart + klen).unwrap();
            out.push(cortexpb::LabelPair {
                name: Bytes::copy_from_slice(&sl[kstart..kstart + klen]),
                value: Bytes::copy_from_slice(&sl[vstart..vstart + vlen]),
            });
            pos = vstart + vlen;
        }
        out
    }

    #[test]
    fn test_timeseries_batch_estimate_presize_does_not_grow() {
        for typical in [false, true] {
            let series = make_stringlabels_batch(10_000, typical);
            let input: Vec<(&[u8], i64)> = series
                .iter()
                .map(|sl| (sl.as_slice(), 3i64))
                .collect();
            let estimate = estimate_query_stream_timeseries_batch_len(input.iter().copied(), true);
            let mut dst = BytesMut::with_capacity(estimate);
            let (ptr, cap) = (dst.as_ptr(), dst.capacity());
            encode_query_stream_timeseries_batch(&mut dst, input.iter().copied(), true).unwrap();
            assert_eq!(dst.as_ptr(), ptr, "typical={typical}: buffer moved");
            assert_eq!(dst.capacity(), cap, "typical={typical}: buffer grew");
            assert_eq!(&dst[..], &prost_response(&input, true)[..]);
        }
    }

    #[test]
    fn test_metrics_estimate_presize_does_not_grow() {
        for typical in [false, true] {
            let metrics = make_stringlabels_batch(10_000, typical);
            let estimate = estimate_metrics_for_label_matchers_response_len(
                metrics.iter().map(Vec::as_slice),
            );
            let mut dst = BytesMut::with_capacity(estimate);
            let (ptr, cap) = (dst.as_ptr(), dst.capacity());
            encode_metrics_for_label_matchers_response(&mut dst, metrics.iter().map(Vec::as_slice))
                .unwrap();
            assert_eq!(dst.as_ptr(), ptr, "typical={typical}: buffer moved");
            assert_eq!(dst.capacity(), cap, "typical={typical}: buffer grew");
            let prost_wire = ingesterpb::MetricsForLabelMatchersResponse {
                metric: metrics
                    .iter()
                    .map(|sl| cortexpb::Metric {
                        labels: decode_stringlabels(sl),
                    })
                    .collect(),
            }
            .encode_to_vec();
            assert_eq!(&dst[..], &prost_wire[..]);
        }
        assert_eq!(estimate_metrics_for_label_matchers_response_len(std::iter::empty()), 0);
        assert_eq!(estimate_query_stream_timeseries_batch_len(std::iter::empty(), false), 0);
        assert_eq!(estimate_query_stream_timeseries_batch_len(std::iter::empty(), true), 2);
    }

    #[test]
    fn test_chunks_batch_reserves_exact_wire_len_once() {
        let data = vec![0xabu8; 128];
        let chunks = [
            RawChunk {
                encoding: 1,
                min_timestamp_ms: 1_700_000_000_000,
                max_timestamp_ms: 1_700_000_600_000,
                data: &data,
            },
            RawChunk {
                encoding: 1,
                min_timestamp_ms: -1,
                max_timestamp_ms: i64::MAX,
                data: &data,
            },
        ];
        for n in [1u64, 2, 10_000] {
            let entries: Vec<(u64, &[RawChunk<'_>])> =
                (0..n).map(|i| (i, chunks.as_slice())).collect();
            let mut dst = BytesMut::new();
            encode_query_stream_chunks_batch(&mut dst, &entries);
            let prost_wire = ingesterpb::QueryStreamResponse {
                streaming_series: Vec::new(),
                is_end_of_series_stream: false,
                streaming_series_chunks: entries
                    .iter()
                    .map(|(i, cs)| ingesterpb::QueryStreamSeriesChunks {
                        series_index: *i,
                        chunks: cs
                            .iter()
                            .map(|c| ingesterpb::Chunk {
                                start_timestamp_ms: c.min_timestamp_ms,
                                end_timestamp_ms: c.max_timestamp_ms,
                                encoding: c.encoding,
                                data: Bytes::copy_from_slice(c.data),
                            })
                            .collect(),
                    })
                    .collect(),
            }
            .encode_to_vec();
            assert_eq!(&dst[..], &prost_wire[..], "n={n}");
            // A single exact reserve on an empty buffer: capacity == wire length.
            assert_eq!(dst.capacity(), prost_wire.len(), "n={n}");
        }
    }

    #[test]
    fn test_builder_reserve_then_finish_avoids_mid_batch_growth() {
        let series = make_stringlabels_batch(128, true);
        let input: Vec<(&[u8], i64)> = series.iter().map(|sl| (sl.as_slice(), 3i64)).collect();
        let expected = prost_response(&input, true);
        let estimate = estimate_query_stream_timeseries_batch_len(input.iter().copied(), true);
        let mut builder = QueryStreamBatchBuilder::new();
        for round in 0..2 {
            // After finish(), only spare capacity is retained; reserve() before
            // the next batch restores a single batch-sized allocation.
            builder.reserve(estimate);
            let cap = builder.capacity();
            builder.push_series_stringlabels(input[0].0, 3).unwrap();
            let ptr = builder.as_bytes().as_ptr();
            for (sl, cc) in &input[1..] {
                builder.push_series_stringlabels(sl, *cc).unwrap();
            }
            builder.set_end_of_series_stream();
            assert_eq!(builder.capacity(), cap, "round {round}: batch grew");
            assert_eq!(builder.as_bytes().as_ptr(), ptr, "round {round}: batch moved");
            assert_eq!(&builder.finish()[..], &expected[..]);
        }
    }

    #[test]
    fn test_varint_width_matches_exact_payload_for_all_stringlabels() {
        // Exhaustively validate the 1-byte/2-byte length-varint selection for
        // short label parts across the 128-byte boundary, including empty parts,
        // with every chunk_count width (0 omits the field; i64::MIN takes 11 bytes).
        for klen in 0usize..8 {
            for vlen in 0usize..8 {
                for count in 1usize..12 {
                    let mut pairs = Vec::new();
                    let k = vec![b'k'; klen];
                    let v = vec![b'v'; vlen];
                    for _ in 0..count {
                        pairs.push((k.as_slice(), v.as_slice()));
                    }
                    let sl = encode_stringlabels(&pairs);
                    let mut dst = BytesMut::new();
                    encode_metric_stringlabels(&mut dst, &sl).unwrap();
                    let msg = ingesterpb::MetricsForLabelMatchersResponse {
                        metric: vec![cortexpb::Metric {
                            labels: pairs
                                .iter()
                                .map(|&(k, v)| cortexpb::LabelPair {
                                    name: Bytes::copy_from_slice(k),
                                    value: Bytes::copy_from_slice(v),
                                })
                                .collect(),
                        }],
                    };
                    assert_eq!(&dst[..], &msg.encode_to_vec()[..], "klen={klen} vlen={vlen} count={count}");

                    for cc in [0i64, 1, 127, 128, i64::MAX, i64::MIN] {
                        let mut dst = BytesMut::new();
                        encode_query_stream_series_stringlabels(&mut dst, &sl, cc).unwrap();
                        let expected = ingesterpb::QueryStreamResponse {
                            streaming_series: vec![make_prost_series(&pairs, cc)],
                            is_end_of_series_stream: false,
                            streaming_series_chunks: Vec::new(),
                        }
                        .encode_to_vec();
                        assert_eq!(
                            &dst[..],
                            &expected[..],
                            "klen={klen} vlen={vlen} count={count} cc={cc}"
                        );
                    }
                }
            }
        }
        // Long label parts exercise the 2-byte placeholder and the 3-byte varint
        // backpatch path, including payload sizes around 16 KiB.
        for &vlen in &[120usize, 121, 122, 123, 124, 127, 128, 200, 16_000, 16_383, 16_384] {
            let k = vec![b'k'; 20];
            let v = vec![b'v'; vlen];
            let sl = encode_stringlabels(&[(&k, &v)]);
            let mut dst = BytesMut::new();
            encode_query_stream_series_stringlabels(&mut dst, &sl, i64::MIN).unwrap();
            let msg = ingesterpb::QueryStreamResponse {
                streaming_series: vec![ingesterpb::QueryStreamSeries {
                    labels: vec![cortexpb::LabelPair {
                        name: Bytes::copy_from_slice(&k),
                        value: Bytes::copy_from_slice(&v),
                    }],
                    chunk_count: i64::MIN,
                }],
                is_end_of_series_stream: false,
                streaming_series_chunks: Vec::new(),
            };
            assert_eq!(&dst[..], &msg.encode_to_vec()[..], "vlen={vlen}");
        }
    }

    #[test]
    fn test_one_byte_length_choice_near_128_with_chunk_count() {
        // Single pair of total stringlabels length L = 2 + k + v; sweep L across
        // the sl_len < 64 cut-off and payloads across 127/128 for every
        // chunk_count width.
        for k in 1usize..=40 {
            for v in 1usize..=40 {
                let kb = vec![b'k'; k];
                let vb = vec![b'v'; v];
                let pairs = [(kb.as_slice(), vb.as_slice()), (kb.as_slice(), vb.as_slice())];
                let sl = encode_stringlabels(&pairs);
                for cc in [0i64, 1, 127, 128, i64::MAX, i64::MIN] {
                    let mut dst = BytesMut::new();
                    encode_query_stream_series_stringlabels(&mut dst, &sl, cc).unwrap();
                    let expected = ingesterpb::QueryStreamResponse {
                        streaming_series: vec![make_prost_series(&pairs, cc)],
                        is_end_of_series_stream: false,
                        streaming_series_chunks: Vec::new(),
                    }
                    .encode_to_vec();
                    assert_eq!(&dst[..], &expected[..], "k={k} v={v} cc={cc}");
                }
            }
        }
    }

    #[test]
    fn test_short_series_uses_one_byte_length_varint() {
        let series = make_stringlabels_batch(1_000, false);
        let mut dst = BytesMut::new();
        encode_query_stream_timeseries_batch(
            &mut dst,
            series.iter().map(|sl| (sl.as_slice(), 0i64)),
            false,
        )
        .unwrap();
        assert_eq!(dst[0], 0x1a);
        assert!(dst[1] < 128, "short series length must be a 1-byte varint");
        let decoded = ingesterpb::QueryStreamResponse::decode(&dst[..]).unwrap();
        assert_eq!(decoded.streaming_series.len(), 1_000);
    }

    type Pair = (Vec<u8>, Vec<u8>);
    type PairList = Vec<Pair>;

    /// Builds a 65-byte stringlabels entry whose encoded payload is 101 bytes.
    ///
    /// 65 * 2 >= 128 forces the 2-byte length placeholder, but the 101-byte
    /// payload only needs a 1-byte length. The tail therefore shrinks by one
    /// byte, so writing the last pair must not rely on an exact-wire-size
    /// reservation.
    fn make_shrinking_two_byte_len_entry() -> (Vec<u8>, PairList) {
        let mut pairs: PairList = (0..8)
            .map(|i| (vec![b'a' + i as u8], vec![b'0' + i as u8; 4]))
            .collect();
        pairs.push((b"xy".to_vec(), vec![b'z'; 5]));
        let sl = encode_stringlabels(
            &pairs
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect::<Vec<_>>(),
        );
        assert_eq!(sl.len(), 65);
        assert_eq!(decode_stringlabels(&sl).len(), pairs.len());
        let as_slices: Vec<(&[u8], &[u8])> =
            pairs.iter().map(|(k, v)| (k.as_slice(), v.as_slice())).collect();
        assert_eq!(make_prost_series(&as_slices, 0).encoded_len(), 101);
        assert!(sl.len() * 2 >= 128);
        (sl, pairs)
    }

    #[test]
    fn test_shrinking_two_byte_len_entry_tight_buffer_no_overflow() {
        let (sl, pairs) = make_shrinking_two_byte_len_entry();
        for cc in [0i64, 3] {
            let exact = prost_response(&[(sl.as_slice(), cc)], false).len();
            let mut dst = BytesMut::with_capacity(exact);
            write_stringlabels_entry(&mut dst, 0x1a, &sl, Some(cc)).unwrap();
            assert_eq!(dst.len(), exact);
            assert!(dst.capacity() >= exact);

            let decoded = ingesterpb::QueryStreamResponse::decode(&dst[..]).unwrap();
            assert_eq!(decoded.streaming_series.len(), 1);
            assert_eq!(decoded.streaming_series[0].chunk_count, cc);
            let expected = make_prost_series(
                &pairs
                    .iter()
                    .map(|(k, v)| (k.as_slice(), v.as_slice()))
                    .collect::<Vec<_>>(),
                cc,
            );
            assert_eq!(decoded.streaming_series[0], expected);
        }
    }

    #[test]
    fn test_shrinking_two_byte_len_entry_last_in_tight_batch() {
        let (sl, _) = make_shrinking_two_byte_len_entry();
        let short = encode_stringlabels(&[(b"__name__", b"up")]);
        let batch = [(short.as_slice(), 0i64), (sl.as_slice(), 3i64)];
        let exact = prost_response(&batch, false).len();
        let mut dst = BytesMut::with_capacity(exact);
        encode_query_stream_timeseries_batch(&mut dst, batch.iter().copied(), false).unwrap();
        assert_eq!(dst.len(), exact);
        assert!(dst.capacity() >= exact);
        let decoded = ingesterpb::QueryStreamResponse::decode(&dst[..]).unwrap();
        assert_eq!(decoded.streaming_series.len(), 2);
        assert_eq!(decoded.streaming_series[1].chunk_count, 3);
    }

    #[test]
    fn test_shrinking_two_byte_len_entry_safe_builder_fresh_capacity() {
        // Safe public API: a fresh builder has no caller-provided reservation.
        let (sl, _) = make_shrinking_two_byte_len_entry();
        let mut builder = QueryStreamBatchBuilder::new();
        builder.push_series_stringlabels(&sl, 0).unwrap();
        let decoded = ingesterpb::QueryStreamResponse::decode(builder.finish()).unwrap();
        assert_eq!(decoded.streaming_series.len(), 1);
    }

    fn chunks_parity_fixture<'a>(small: &'a [u8], boundary: &'a [u8], large: &'a [u8]) -> [RawChunk<'a>; 3] {
        [
            RawChunk {
                encoding: 1,
                min_timestamp_ms: 1_700_000_000_000,
                max_timestamp_ms: 1_700_000_060_000,
                data: small,
            },
            RawChunk {
                encoding: 4,
                min_timestamp_ms: -1,
                max_timestamp_ms: i64::MAX,
                data: boundary,
            },
            RawChunk {
                encoding: 9,
                min_timestamp_ms: i64::MIN,
                max_timestamp_ms: 0,
                data: large,
            },
        ]
    }

    #[test]
    fn test_chunks_iter_with_len_matches_prost_and_slice_encoder() {
        let (small, boundary, large) = ([0x11u8; 37], [0x22u8; 128], [0x33u8; 4096]);
        let raw = chunks_parity_fixture(&small, &boundary, &large);
        for series_index in [0u64, 1, u64::MAX] {
            let expected = ingesterpb::QueryStreamResponse {
                streaming_series: Vec::new(),
                is_end_of_series_stream: false,
                streaming_series_chunks: vec![ingesterpb::QueryStreamSeriesChunks {
                    series_index,
                    chunks: raw
                        .iter()
                        .map(|c| ingesterpb::Chunk {
                            start_timestamp_ms: c.min_timestamp_ms,
                            end_timestamp_ms: c.max_timestamp_ms,
                            encoding: c.encoding,
                            data: Bytes::copy_from_slice(c.data),
                        })
                        .collect(),
                }],
            }
            .encode_to_vec();

            // Production shape: size from a clone of a mapped slice iterator,
            // then write from the original.
            let iter = raw.iter().copied();
            let len = series_chunks_payload_len_iter(series_index, iter.clone());
            let mut builder = QueryStreamBatchBuilder::new();
            builder.push_series_chunks_iter_with_len(series_index, len, iter);
            assert_eq!(&builder.finish()[..], &expected[..], "series_index={series_index}");

            let mut slice = BytesMut::new();
            encode_query_stream_series_chunks(&mut slice, series_index, &raw);
            assert_eq!(&slice[..], &expected[..], "series_index={series_index}");
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "payload_len does not match")]
    fn test_chunks_iter_with_wrong_len_is_caught_in_debug() {
        let (small, boundary, large) = ([0x11u8; 37], [0x22u8; 128], [0x33u8; 4096]);
        let raw = chunks_parity_fixture(&small, &boundary, &large);
        let len = series_chunks_payload_len(7, &raw);
        let mut builder = QueryStreamBatchBuilder::new();
        builder.push_series_chunks_iter_with_len(7, len - 1, raw.iter().copied());
    }

    #[test]
    fn test_truncated_stringlabels_rejected() {
        let mut dst = BytesMut::new();
        assert_eq!(
            encode_query_stream_series_stringlabels(&mut dst, &[5, b'a', b'b'], 1),
            Err(QueryStreamEncodeError::TruncatedStringLabels)
        );
        assert!(dst.is_empty());
        assert_eq!(
            encode_query_stream_series_stringlabels(&mut dst, &[255, 10, 0], 1),
            Err(QueryStreamEncodeError::TruncatedStringLabels)
        );
        assert_eq!(
            encode_query_stream_series_stringlabels(&mut dst, &[1, b'k'], 1),
            Err(QueryStreamEncodeError::TruncatedStringLabels)
        );
    }

    #[test]
    fn test_metrics_for_label_matchers_raw_wire_parity() {
        let long_val = vec![b'x'; 300];
        let series_cases: Vec<Vec<(&[u8], &[u8])>> = vec![
            vec![],
            vec![(b"__name__", b"up")],
            vec![(b"__name__", b"http_requests_total"), (b"empty_val", b""), (b"job", b"api")],
            vec![(b"__name__", b"long_metric"), (b"payload", &long_val)],
        ];

        let mut sl_bufs = Vec::new();
        let mut prost_metrics = Vec::new();
        for pairs in &series_cases {
            sl_bufs.push(encode_stringlabels(pairs));
            prost_metrics.push(cortexpb::Metric {
                labels: pairs
                    .iter()
                    .map(|&(k, v)| cortexpb::LabelPair {
                        name: Bytes::copy_from_slice(k),
                        value: Bytes::copy_from_slice(v),
                    })
                    .collect(),
            });
        }

        let mut raw_dst = BytesMut::new();
        encode_metrics_for_label_matchers_response(
            &mut raw_dst,
            sl_bufs.iter().map(|v| v.as_slice()),
        )
        .unwrap();
        let prost_resp = ingesterpb::MetricsForLabelMatchersResponse {
            metric: prost_metrics,
        };
        let prost_wire = prost_resp.encode_to_vec();
        assert_eq!(&raw_dst[..], &prost_wire[..]);

        let decoded = ingesterpb::MetricsForLabelMatchersResponse::decode(&raw_dst[..]).unwrap();
        assert_eq!(decoded, prost_resp);

        // Empty response produces 0 bytes.
        let mut empty_dst = BytesMut::new();
        encode_metrics_for_label_matchers_response(&mut empty_dst, std::iter::empty()).unwrap();
        assert!(empty_dst.is_empty());
        assert!(ingesterpb::MetricsForLabelMatchersResponse::default()
            .encode_to_vec()
            .is_empty());
    }
}

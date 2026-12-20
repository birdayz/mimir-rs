//! Iterator and batch types for encoded chunks.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/chunk.go and
//! pkg/storage/chunk/prometheus_chunk.go.

use mimir_tsdb::chunkenc::{self, ChunkError as TsdbChunkError, FloatHistogram, Histogram};

use super::chunk_data::ChunkData;

pub use mimir_tsdb::chunkenc::{CounterResetHint as HistogramCounterResetHint, ValueType};

/// Number of samples per batch, matching Go `chunk.BatchSize`.
pub const BATCH_SIZE: usize = 12;
/// Alias matching the upstream Go constant name.
#[allow(non_upper_case_globals)]
pub const BatchSize: usize = BATCH_SIZE;

/// Prometheus `model.SamplePair` equivalent.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SamplePair {
    pub timestamp: i64,
    pub value: f64,
}

/// Prometheus `model.SampleValue` equivalent.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SampleValue(pub f64);

impl From<SampleValue> for f64 {
    #[inline]
    fn from(value: SampleValue) -> Self {
        value.0
    }
}

impl From<f64> for SampleValue {
    #[inline]
    fn from(value: f64) -> Self {
        Self(value)
    }
}

/// Error returned by the chunk facade.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkError {
    /// Wrapping error from Prometheus chunk codecs.
    Prometheus(String),
    /// Error reported by an `ErrorIterator`.
    Iterator(String),
    /// An operation is invalid for the chunk's type.
    Unsupported(&'static str),
    /// Unsupported operation with a dynamically constructed message.
    UnsupportedMessage(String),
}

impl std::fmt::Display for ChunkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Prometheus(msg) | Self::Iterator(msg) => f.write_str(msg),
            Self::Unsupported(msg) => f.write_str(msg),
            Self::UnsupportedMessage(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for ChunkError {}

impl From<TsdbChunkError> for ChunkError {
    #[inline]
    fn from(value: TsdbChunkError) -> Self {
        Self::Prometheus(value.to_string())
    }
}

#[derive(Clone, Debug, PartialEq)]
enum DecodedValues {
    Float(Vec<(i64, f64)>),
    FloatSt(Vec<(i64, f64, i64)>),
    Histogram(Vec<(i64, i64, Box<Histogram>)>),
    FloatHistogram(Vec<(i64, i64, Box<FloatHistogram>)>),
}

impl DecodedValues {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Float(v) => v.len(),
            Self::FloatSt(v) => v.len(),
            Self::Histogram(v) => v.len(),
            Self::FloatHistogram(v) => v.len(),
        }
    }

    #[inline]
    fn value_type(&self) -> ValueType {
        match self {
            Self::Float(_) | Self::FloatSt(_) => ValueType::Float,
            Self::Histogram(_) => ValueType::Histogram,
            Self::FloatHistogram(_) => ValueType::FloatHistogram,
        }
    }

    #[inline]
    fn timestamp(&self, idx: usize) -> i64 {
        match self {
            Self::Float(v) => v[idx].0,
            Self::FloatSt(v) => v[idx].0,
            Self::Histogram(v) => v[idx].0,
            Self::FloatHistogram(v) => v[idx].0,
        }
    }

    #[inline]
    fn start_timestamp(&self, idx: usize) -> i64 {
        match self {
            Self::Float(_) => 0,
            Self::FloatSt(v) => v[idx].2,
            Self::Histogram(v) => v[idx].1,
            Self::FloatHistogram(v) => v[idx].1,
        }
    }
}

/// A batch of samples yielded by a chunk iterator.
///
/// Float values are stored in `values`. Integer and float histogram values
/// are stored in `histogram_values` / `float_histogram_values` and are
/// addressable by the same index as `timestamps`.
#[derive(Clone, Debug, PartialEq)]
pub struct Batch {
    pub timestamps: [i64; BATCH_SIZE],
    pub values: [f64; BATCH_SIZE],
    pub histogram_values: Vec<Histogram>,
    pub float_histogram_values: Vec<FloatHistogram>,
    pub value_type: ValueType,
    pub index: isize,
    pub length: usize,
    iterator_ids: [i32; BATCH_SIZE],
}

impl Default for Batch {
    fn default() -> Self {
        Self {
            timestamps: [0; BATCH_SIZE],
            values: [0.0; BATCH_SIZE],
            histogram_values: Vec::new(),
            float_histogram_values: Vec::new(),
            value_type: ValueType::None,
            index: 0,
            length: 0,
            iterator_ids: [0; BATCH_SIZE],
        }
    }
}

impl Batch {
    /// Resets the batch header while retaining lane capacity.
    #[inline]
    pub fn reset_header(&mut self, vt: ValueType) {
        self.value_type = vt;
        self.index = 0;
        self.length = 0;
        self.iterator_ids.fill(0);
    }

    /// Copies all fixed-width lanes and header state, leaving histogram lanes untouched.
    #[inline]
    pub fn copy_fixed_from(&mut self, src: &Batch) {
        self.timestamps = src.timestamps;
        self.values = src.values;
        self.value_type = src.value_type;
        self.index = src.index;
        self.length = src.length;
        self.iterator_ids = src.iterator_ids;
    }

    /// Go `Batch.HasNext`.
    #[inline]
    pub fn has_next(&self) -> ValueType {
        if self.index >= 0 && (self.index as usize) < self.length {
            self.value_type
        } else {
            ValueType::None
        }
    }

    /// Go `Batch.Next`.
    #[inline]
    pub fn next(&mut self) {
        self.index += 1;
    }

    /// Go `Batch.AtTime`.
    #[inline]
    pub fn at_time(&self) -> i64 {
        self.timestamps[self.index as usize]
    }

    /// Go `Batch.At` for float samples.
    #[inline]
    pub fn at(&self) -> (i64, f64) {
        let i = self.index as usize;
        (self.timestamps[i], self.values[i])
    }

    /// Go `Batch.AtHistogram`.
    #[inline]
    pub fn at_histogram(&self) -> Option<(i64, &Histogram)> {
        let i = self.index as usize;
        self.histogram_values
            .get(i)
            .map(|h| (self.timestamps[i], h))
    }

    /// Go `Batch.AtFloatHistogram`.
    #[inline]
    pub fn at_float_histogram(&self) -> Option<(i64, &FloatHistogram)> {
        let i = self.index as usize;
        self.float_histogram_values
            .get(i)
            .map(|h| (self.timestamps[i], h))
    }

    /// Go `Batch.GetIteratorID`.
    #[inline]
    pub fn get_iterator_id(&self) -> i32 {
        self.iterator_ids[self.index as usize]
    }

    /// Go `Batch.SetIteratorID`.
    #[inline]
    pub fn set_iterator_id(&mut self, id: i32) {
        self.iterator_ids[self.index as usize] = id;
    }

    /// Fills `iterator_ids[..self.length]` with `id`.
    #[inline]
    pub fn fill_iterator_ids(&mut self, id: i32) {
        self.iterator_ids[..self.length].fill(id);
    }
}

/// Shared interface for encoded chunks (Go `chunk.EncodedChunk`).
pub trait EncodedChunk: std::fmt::Debug + Send + Sync {
    fn add(&mut self, sample: SamplePair) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError>;
    fn add_histogram(
        &mut self,
        timestamp: i64,
        histogram: &Histogram,
    ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError>;
    fn add_float_histogram(
        &mut self,
        timestamp: i64,
        histogram: &FloatHistogram,
    ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError>;
    fn new_iterator(&self, reuse: Option<Box<dyn Iterator>>) -> Box<dyn Iterator>;
    fn marshal(&self) -> Result<Vec<u8>, ChunkError>;
    fn marshal_to(&self, writer: &mut dyn std::io::Write) -> Result<(), ChunkError> {
        let bytes = self.marshal()?;
        writer
            .write_all(&bytes)
            .map_err(|e| ChunkError::UnsupportedMessage(e.to_string()))
    }
    fn unmarshal_from_buf(&mut self, buf: &[u8]) -> Result<(), ChunkError>;
    fn unmarshal_from_bytes(&mut self, buf: bytes::Bytes) -> Result<(), ChunkError> {
        self.unmarshal_from_buf(&buf)
    }
    fn encoding(&self) -> crate::chunk::Encoding;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn as_bytes(&self) -> &[u8];
    fn clone_box(&self) -> Box<dyn EncodedChunk>;
}

impl Clone for Box<dyn EncodedChunk> {
    fn clone(&self) -> Self {
        self.clone_box()
    }
}

/// Shared iterator interface (Go `chunk.Iterator`).
pub trait Iterator: std::fmt::Debug + Send {
    fn scan(&mut self) -> ValueType;
    fn find_at_or_after(&mut self, time: i64) -> ValueType;
    fn value(&self) -> SamplePair;
    fn at_histogram(&mut self) -> (i64, Histogram);
    fn at_float_histogram(&mut self) -> (i64, FloatHistogram);
    fn at_histogram_ref(&self) -> Option<(i64, &Histogram)> {
        None
    }
    fn at_float_histogram_ref(&self) -> Option<(i64, &FloatHistogram)> {
        None
    }

    fn batch_into(
        &mut self,
        size: usize,
        vt: ValueType,
        out: &mut Batch,
        pool: &mut super::histogram_pool::HistogramPool,
    ) {
        pool.recycle_lanes(out);
        *out = self.batch(size, vt);
    }

    fn at_histogram_into(&mut self, dst: &mut Histogram) -> i64 {
        let (t, h) = self.at_histogram();
        *dst = h;
        t
    }

    fn at_float_histogram_into(&mut self, dst: &mut FloatHistogram) -> i64 {
        let (t, h) = self.at_float_histogram();
        *dst = h;
        t
    }

    fn timestamp(&self) -> i64;
    fn at_st(&self) -> i64;
    fn batch(&mut self, size: usize, value_type: ValueType) -> Batch;
    fn err(&self) -> Option<ChunkError>;

    fn fill_float_samples(&mut self, dst: &mut [(i64, f64)], stop_after_t: i64) -> usize {
        let _ = (dst, stop_after_t);
        0
    }

    /// Optional ST-aware batch read. The generic default declines it (returns 0) because
    /// most implementations do not forward `at_st` through a batch; callers then fall back to
    /// the exact scalar path. Implementations that can produce correct STs override it.
    fn fill_float_samples_with_st(
        &mut self,
        _dst: &mut [(i64, f64)],
        _st_dst: &mut [i64],
        _stop_after_t: i64,
    ) -> usize {
        0
    }

    #[doc(hidden)]
    fn reset_chunk(&mut self, _chunk: &ChunkData) -> bool {
        false
    }

    #[doc(hidden)]
    fn reset_chunk_owned(&mut self, chunk: &mut Option<ChunkData>) -> bool {
        chunk.as_ref().is_some_and(|c| self.reset_chunk(c))
    }
}

/// Decoded iterator shared by all six Prometheus chunk wrappers.
#[derive(Clone, Debug)]
pub struct DecodedChunkIterator {
    values: DecodedValues,
    next_index: usize,
    current: Option<usize>,
    err: Option<ChunkError>,
}

impl DecodedChunkIterator {
    fn new(values: DecodedValues, _value_type: ValueType, err: Option<ChunkError>) -> Self {
        Self {
            values,
            next_index: 0,
            current: None,
            err,
        }
    }

    fn error(err: ChunkError) -> Self {
        Self {
            values: DecodedValues::Float(Vec::new()),
            next_index: 0,
            current: None,
            err: Some(err),
        }
    }

    #[inline]
    fn current_index(&self) -> Option<usize> {
        self.current.filter(|&i| i < self.values.len())
    }
}

impl Iterator for DecodedChunkIterator {
    fn scan(&mut self) -> ValueType {
        if self.err.is_some() || self.next_index >= self.values.len() {
            return ValueType::None;
        }
        self.current = Some(self.next_index);
        self.next_index += 1;
        self.values.value_type()
    }

    fn find_at_or_after(&mut self, time: i64) -> ValueType {
        if self.err.is_some() {
            return ValueType::None;
        }

        if let Some(idx) = self.current_index() {
            let cur_t = self.values.timestamp(idx);
            if cur_t == time {
                return self.values.value_type();
            }
            if cur_t > time {
                // Go's wrapper resets to a fresh iterator in this case so
                // FindAtOrAfter always returns the OLDEST value at or after
                // the requested time.
                self.next_index = 0;
                self.current = None;
            }
        }

        let len = self.values.len();
        if self.next_index >= len {
            return ValueType::None;
        }
        let found = match &self.values {
            DecodedValues::Float(v) => {
                self.next_index + v[self.next_index..].partition_point(|&(t, _)| t < time)
            }
            DecodedValues::FloatSt(v) => {
                self.next_index + v[self.next_index..].partition_point(|&(t, _, _)| t < time)
            }
            DecodedValues::Histogram(v) => {
                self.next_index + v[self.next_index..].partition_point(|(t, _, _)| *t < time)
            }
            DecodedValues::FloatHistogram(v) => {
                self.next_index + v[self.next_index..].partition_point(|(t, _, _)| *t < time)
            }
        };
        if found < len {
            self.current = Some(found);
            self.next_index = found + 1;
            self.values.value_type()
        } else {
            self.current = Some(len - 1);
            self.next_index = len;
            ValueType::None
        }
    }

    fn value(&self) -> SamplePair {
        let Some(idx) = self.current_index() else {
            return SamplePair {
                timestamp: 0,
                value: 0.0,
            };
        };
        match &self.values {
            DecodedValues::Float(v) => SamplePair {
                timestamp: v[idx].0,
                value: v[idx].1,
            },
            DecodedValues::FloatSt(v) => SamplePair {
                timestamp: v[idx].0,
                value: v[idx].1,
            },
            _ => panic!("no float value"),
        }
    }

    fn at_histogram(&mut self) -> (i64, Histogram) {
        let Some(idx) = self.current_index() else {
            panic!("cannot call xorIterator.AtHistogram");
        };
        match &self.values {
            DecodedValues::Histogram(v) => (v[idx].0, (*v[idx].2).clone()),
            _ => panic!("cannot call xorIterator.AtHistogram"),
        }
    }

    fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
        let Some(idx) = self.current_index() else {
            panic!("no float histogram");
        };
        match &self.values {
            DecodedValues::FloatHistogram(v) => (v[idx].0, (*v[idx].2).clone()),
            // The integer histogram iterator in Prometheus also supports
            // AtFloatHistogram by converting the integer histogram.
            DecodedValues::Histogram(v) => (v[idx].0, v[idx].2.to_float_int_accumulated()),
            _ => panic!("no float histogram"),
        }
    }

    fn at_float_histogram_into(&mut self, dst: &mut FloatHistogram) -> i64 {
        let Some(idx) = self.current_index() else {
            panic!("no float histogram");
        };
        match &self.values {
            // Match Go's AtFloatHistogram(fh != nil): convert the integer
            // histogram into the caller's buffer, summing bucket deltas.
            DecodedValues::Histogram(v) => {
                *dst = v[idx].2.to_float();
                v[idx].0
            }
            DecodedValues::FloatHistogram(v) => {
                super::histogram_pool::copy_float_histogram_into(v[idx].2.as_ref(), dst);
                v[idx].0
            }
            _ => panic!("no float histogram"),
        }
    }

    fn at_histogram_ref(&self) -> Option<(i64, &Histogram)> {
        let idx = self.current_index()?;
        match &self.values {
            DecodedValues::Histogram(v) => Some((v[idx].0, v[idx].2.as_ref())),
            _ => None,
        }
    }

    fn at_float_histogram_ref(&self) -> Option<(i64, &FloatHistogram)> {
        let idx = self.current_index()?;
        match &self.values {
            DecodedValues::FloatHistogram(v) => Some((v[idx].0, v[idx].2.as_ref())),
            _ => None,
        }
    }

    fn timestamp(&self) -> i64 {
        self.current_index()
            .map_or(0, |idx| self.values.timestamp(idx))
    }

    fn at_st(&self) -> i64 {
        self.current_index()
            .map_or(0, |idx| self.values.start_timestamp(idx))
    }

    fn batch(&mut self, size: usize, value_type: ValueType) -> Batch {
        let mut batch = Batch {
            value_type,
            index: 0,
            ..Default::default()
        };
        if size == 0 || value_type == ValueType::None || self.err.is_some() {
            return batch;
        }
        assert!(
            matches!(
                value_type,
                ValueType::Float | ValueType::Histogram | ValueType::FloatHistogram
            ),
            "invalid chunk encoding {value_type:?}"
        );

        let Some(mut current) = self.current else {
            return batch;
        };
        let len = self.values.len();
        let limit = size;
        while batch.length < limit && current < len {
            match (value_type, &self.values) {
                (ValueType::Float, DecodedValues::Float(v)) => {
                    batch.timestamps[batch.length] = v[current].0;
                    batch.values[batch.length] = v[current].1;
                }
                (ValueType::Float, DecodedValues::FloatSt(v)) => {
                    batch.timestamps[batch.length] = v[current].0;
                    batch.values[batch.length] = v[current].1;
                }
                (ValueType::Histogram, DecodedValues::Histogram(v)) => {
                    batch.timestamps[batch.length] = v[current].0;
                    batch.histogram_values.push((*v[current].2).clone());
                }
                (ValueType::FloatHistogram, DecodedValues::FloatHistogram(v)) => {
                    batch.timestamps[batch.length] = v[current].0;
                    batch.float_histogram_values.push((*v[current].2).clone());
                }
                _ => panic!(
                    "chunk encoding expected to be consistent in chunk start {:?} now {:?}",
                    value_type,
                    self.values.value_type()
                ),
            }
            batch.length += 1;

            if batch.length >= limit || current + 1 >= len {
                self.current = Some(current);
                self.next_index = current + 1;
                break;
            }
            current += 1;
            self.current = Some(current);
            self.next_index = current + 1;
        }
        batch
    }

    fn err(&self) -> Option<ChunkError> {
        self.err.clone()
    }
}

/// Lazy, allocation-free decoder for Prometheus XOR chunks.
///
/// Bit-for-bit equivalent to `chunkenc::XorIterator`, but owns its chunk so
/// it needs no lifetime and decodes samples only when asked for them.
#[derive(Clone, Debug)]
pub struct StreamingXorIterator {
    chunk: ChunkData,
    st: XorState,
}

#[derive(Clone, Debug)]
struct XorState {
    byte_pos: usize,
    bit_buf: u64,
    valid_bits: u8,
    num_total: u16,
    num_read: u16,
    leading: u8,
    trailing: u8,
    t: i64,
    val: f64,
    t_delta: u64,
    has_current: bool,
    err: Option<ChunkError>,
}

const XOR_HEADER_SIZE: usize = 2;

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
struct XorStateSnapshot {
    byte_pos: usize,
    bit_buf: u64,
    valid_bits: u8,
    num_total: u16,
    num_read: u16,
    leading: u8,
    trailing: u8,
    t: i64,
    val_bits: u64,
    t_delta: u64,
    has_current: bool,
    err: Option<ChunkError>,
}

#[inline]
fn xor_data(chunk: &ChunkData) -> &[u8] {
    let b = chunk.as_bytes();
    if b.len() < XOR_HEADER_SIZE {
        &[]
    } else {
        &b[XOR_HEADER_SIZE..]
    }
}

#[inline(always)]
fn refill_inline(data: &[u8], byte_pos: &mut usize, bit_buf: &mut u64, valid_bits: &mut u8) {
    if *valid_bits >= 56 {
        return;
    }
    if *byte_pos + 8 <= data.len() {
        let mut w = [0u8; 8];
        w.copy_from_slice(&data[*byte_pos..*byte_pos + 8]);
        let w = u64::from_be_bytes(w);
        let room = 64 - *valid_bits;
        let consumed = room / 8;
        let residual = room % 8;
        // Only append the whole bytes that fit after the valid bits. The
        // remaining bits must stay in data for the next refill; inserting them
        // now would leave them below the valid window where a later shift moves
        // them into the bitstream as duplicated/garbage bits.
        *bit_buf |= (w >> *valid_bits) & (!0u64 << residual);
        *byte_pos += usize::from(consumed);
        *valid_bits += consumed * 8;
    } else {
        while *valid_bits <= 56 && *byte_pos < data.len() {
            *bit_buf |= u64::from(data[*byte_pos]) << (56 - *valid_bits);
            *valid_bits += 8;
            *byte_pos += 1;
        }
    }
}

/// Reads n (1..=32) bits, refilling as needed.
#[inline(always)]
fn take_bits(
    data: &[u8],
    byte_pos: &mut usize,
    bit_buf: &mut u64,
    valid_bits: &mut u8,
    n: u8,
) -> Option<u64> {
    if *valid_bits < n {
        refill_inline(data, byte_pos, bit_buf, valid_bits);
        if *valid_bits < n {
            return None;
        }
    }
    let v = *bit_buf >> (64 - u32::from(n));
    *bit_buf <<= n;
    *valid_bits -= n;
    Some(v)
}

#[inline(always)]
fn bitmask(nbits: u8) -> u64 {
    if nbits >= 64 {
        u64::MAX
    } else {
        (1u64 << nbits) - 1
    }
}

/// Go bit test used by the XOR fast paths: (buffer >> (valid - from_top)) & 1.
/// Go shifts are by uint8 and produce zero for counts >= 64.
#[inline(always)]
fn bit_from_top(bit_buf: u64, valid: u8, from_top: u8) -> bool {
    let shift = valid.wrapping_sub(from_top);
    shift < 64 && (bit_buf >> shift) & 1 != 0
}

/// Exact port of Prometheus' bstreamReader.loadNextBuffer. nbits is the
/// minimum number of bits the caller still needs; it decides how many bytes
/// the short-tail path loads.
#[inline(always)]
fn load_next_buffer_inline(
    data: &[u8],
    byte_pos: &mut usize,
    bit_buf: &mut u64,
    valid_bits: &mut u8,
    nbits: u8,
) -> bool {
    if *byte_pos >= data.len() {
        return false;
    }
    if *byte_pos + 8 < data.len() {
        let mut w = [0u8; 8];
        w.copy_from_slice(&data[*byte_pos..*byte_pos + 8]);
        *bit_buf = u64::from_be_bytes(w);
        *byte_pos += 8;
        *valid_bits = 64;
        return true;
    }

    let mut nbytes = usize::from(nbits / 8) + 1;
    if *byte_pos + nbytes > data.len() {
        nbytes = data.len() - *byte_pos;
    }
    let mut buffer = 0u64;
    let mut skip = 0usize;
    if *byte_pos + nbytes == data.len() {
        // Go snapshots the final byte at iterator construction because it can
        // be concurrently written. Chunks here are immutable, so it matches.
        if let Some(&last) = data.last() {
            buffer |= u64::from(last);
        }
        skip = 1;
    }
    for i in 0..nbytes.saturating_sub(skip) {
        buffer |= u64::from(data[*byte_pos + i]) << (8 * (nbytes - i - 1));
    }
    *bit_buf = buffer;
    *byte_pos += nbytes;
    *valid_bits = (nbytes * 8) as u8;
    true
}

/// Exact port of Prometheus' bstreamReader.readBit.
#[inline(always)]
fn read_bit_inline(
    data: &[u8],
    byte_pos: &mut usize,
    bit_buf: &mut u64,
    valid_bits: &mut u8,
) -> Result<bool, TsdbChunkError> {
    if *valid_bits == 0 && !load_next_buffer_inline(data, byte_pos, bit_buf, valid_bits, 1) {
        return Err(TsdbChunkError::UnexpectedEof);
    }
    *valid_bits = valid_bits.wrapping_sub(1);
    Ok(*valid_bits < 64 && (*bit_buf >> *valid_bits) & 1 != 0)
}

/// Exact port of Prometheus' bstreamReader.readBits. Short tail loads are
/// allowed: missing low bits read as zero and valid wraps, matching the Go
/// uint8 arithmetic in the cross-buffer path.
#[inline(always)]
fn read_bits_inline(
    data: &[u8],
    byte_pos: &mut usize,
    bit_buf: &mut u64,
    valid_bits: &mut u8,
    nbits: u8,
) -> Result<u64, TsdbChunkError> {
    if nbits == 0 {
        return Ok(0);
    }
    debug_assert!(nbits <= 64);
    if *valid_bits == 0 && !load_next_buffer_inline(data, byte_pos, bit_buf, valid_bits, nbits) {
        return Err(TsdbChunkError::UnexpectedEof);
    }
    if nbits <= *valid_bits {
        *valid_bits -= nbits;
        let v = if *valid_bits >= 64 {
            0
        } else {
            (*bit_buf >> *valid_bits) & bitmask(nbits)
        };
        return Ok(v);
    }

    let remaining = nbits - *valid_bits;
    let high = if remaining >= 64 {
        0
    } else {
        (*bit_buf & bitmask(*valid_bits)) << remaining
    };
    let mut v = high;
    *valid_bits = 0;
    if !load_next_buffer_inline(data, byte_pos, bit_buf, valid_bits, remaining) {
        return Err(TsdbChunkError::UnexpectedEof);
    }
    let shift = valid_bits.wrapping_sub(remaining);
    if shift < 64 {
        v |= (*bit_buf >> shift) & bitmask(remaining);
    }
    *valid_bits = shift;
    Ok(v)
}

/// Loads the exact full big-endian word used by the interior decode loop.
/// The loop only calls this with at least eight bytes available, matching
/// bstreamReader's non-EOF loadNextBuffer branch.
#[inline(always)]
fn load_be_u64(data: &[u8], byte_pos: &mut usize, bit_buf: &mut u64) {
    debug_assert!(*byte_pos + 8 <= data.len());
    let mut w = [0u8; 8];
    w.copy_from_slice(&data[*byte_pos..*byte_pos + 8]);
    *bit_buf = u64::from_be_bytes(w);
    *byte_pos += 8;
}

/// Register-local readBit for positions where an 8-byte load cannot hit EOF.
#[inline(always)]
fn interior_bit(data: &[u8], byte_pos: &mut usize, bit_buf: &mut u64, valid: &mut u8) -> bool {
    if *valid == 0 {
        load_be_u64(data, byte_pos, bit_buf);
        *valid = 64;
    }
    *valid -= 1;
    (*bit_buf >> *valid) & 1 != 0
}

/// Register-local readBits for positions where an 8-byte load cannot hit EOF.
#[inline(always)]
fn interior_bits(
    data: &[u8],
    byte_pos: &mut usize,
    bit_buf: &mut u64,
    valid: &mut u8,
    n: u8,
) -> u64 {
    if n == 0 {
        return 0;
    }
    if n <= *valid {
        *valid -= n;
        return (*bit_buf >> *valid) & bitmask(n);
    }

    let rem = n - *valid;
    let high = if rem >= 64 {
        0
    } else {
        (*bit_buf & bitmask(*valid)) << rem
    };
    *valid = 0;
    load_be_u64(data, byte_pos, bit_buf);
    *valid = 64 - rem;
    high | ((*bit_buf >> *valid) & bitmask(rem))
}

impl XorState {
    /// Go xorIterator.readValue for the scalar and register-local decode paths.
    #[inline(always)]
    fn read_value_state(&mut self, data: &[u8]) -> Result<(), TsdbChunkError> {
        if self.valid_bits >= 1 {
            let value_unchanged = !bit_from_top(self.bit_buf, self.valid_bits, 1);
            if value_unchanged {
                self.valid_bits -= 1;
                return Ok(());
            }
            if self.leading != 0xff {
                // Go uint8 arithmetic: 64 - leading - trailing.
                let mbits = 64u8.wrapping_sub(self.leading).wrapping_sub(self.trailing);
                let needed = 2u8.wrapping_add(mbits);
                if self.valid_bits >= needed {
                    let reuse = !bit_from_top(self.bit_buf, self.valid_bits, 2);
                    if reuse {
                        self.valid_bits -= 2;
                        let shift = self.valid_bits.wrapping_sub(mbits);
                        let bits = if shift >= 64 {
                            0
                        } else {
                            (self.bit_buf >> shift) & bitmask(mbits)
                        };
                        self.valid_bits = self.valid_bits.wrapping_sub(mbits);
                        if self.trailing < 64 {
                            self.val = f64::from_bits(self.val.to_bits() ^ (bits << self.trailing));
                        }
                        return Ok(());
                    }
                }
            }
        }

        if !self.read_bit(data)? {
            return Ok(());
        }
        let (new_trailing, mbits) = if !self.read_bit(data)? {
            let mb = 64u8.wrapping_sub(self.leading).wrapping_sub(self.trailing);
            (self.trailing, mb)
        } else {
            let nl = self.read_bits(5, data)? as u8;
            let mut mb = self.read_bits(6, data)? as u8;
            if mb == 0 {
                mb = 64;
            }
            let nt = 64u8.wrapping_sub(nl).wrapping_sub(mb);
            self.leading = nl;
            self.trailing = nt;
            (nt, mb)
        };
        let bits = self.read_bits(mbits, data)?;
        if new_trailing < 64 {
            self.val = f64::from_bits(self.val.to_bits() ^ (bits << new_trailing));
        }
        Ok(())
    }

    /// One sample, exactly matching Go xorIterator.Next.
    fn decode_next_sample(&mut self, data: &[u8]) -> Result<bool, TsdbChunkError> {
        if self.num_read == self.num_total {
            return Ok(false);
        }
        if self.num_read == 0 {
            self.t = self.read_varint(data)?;
            self.val = f64::from_bits(self.read_bits(64, data)?);
            self.num_read += 1;
            return Ok(true);
        }
        if self.num_read == 1 {
            self.t_delta = self.read_uvarint(data)?;
            self.t = self.t.wrapping_add(self.t_delta as i64);
            self.read_value_state(data)?;
            self.num_read += 1;
            return Ok(true);
        }

        // Fast path: for the most common case of regular scrape intervals,
        // dod is 0 which is encoded as a single 0 bit.
        if self.valid_bits >= 1 {
            let dod_zero = !bit_from_top(self.bit_buf, self.valid_bits, 1);
            if dod_zero {
                self.valid_bits -= 1;
                self.t = self.t.wrapping_add(self.t_delta as i64);
                self.read_value_state(data)?;
                self.num_read += 1;
                return Ok(true);
            }
        }

        let mut d: u8 = 0;
        for _ in 0..4 {
            d <<= 1;
            if !self.read_bit(data)? {
                break;
            }
            d |= 1;
        }
        let mut sz: u8 = 0;
        let mut dod: i64 = 0;
        match d {
            0b0 => {}
            0b10 => sz = 14,
            0b110 => sz = 17,
            0b1110 => sz = 20,
            _ => dod = self.read_bits(64, data)? as i64,
        }
        if sz != 0 {
            let mut bits = self.read_bits(sz, data)?;
            if bits > (1u64 << (sz - 1)) {
                bits = bits.wrapping_sub(1u64 << sz);
            }
            dod = bits as i64;
        }
        self.t_delta = (self.t_delta as i64).wrapping_add(dod) as u64;
        self.t = self.t.wrapping_add(self.t_delta as i64);
        self.read_value_state(data)?;
        self.num_read += 1;
        Ok(true)
    }

    /// Register-local batch loop. The interior keeps the bit cursor and sample
    /// state in locals; the short tail falls back to the exact scalar decoder.
    #[inline(always)]
    fn decode_run(&mut self, data: &[u8], mut emit: impl FnMut(i64, u64) -> bool) -> bool {
        debug_assert!(self.num_read >= 2);
        if self.err.is_some() {
            return false;
        }

        let mut byte_pos = self.byte_pos;
        let mut bit_buf = self.bit_buf;
        let mut valid_bits = self.valid_bits;
        let mut num_read = self.num_read;
        let mut t = self.t;
        let mut val_bits = self.val.to_bits();
        let mut t_delta = self.t_delta;
        let mut leading = self.leading;
        let mut trailing = self.trailing;
        let num_total = self.num_total;
        let mut stopped = false;
        let mut advanced = false;

        // A sample is at most 145 bits, so three 8-byte loads cover it. With
        // 24 bytes of lookahead every load takes bstreamReader's exact full
        // word branch and cannot observe EOF.
        while num_read < num_total && byte_pos + 24 < data.len() {
            if valid_bits >= 1 && !bit_from_top(bit_buf, valid_bits, 1) {
                valid_bits -= 1;
                t = t.wrapping_add(t_delta as i64);
            } else {
                let mut d: u8 = 0;
                for _ in 0..4 {
                    d <<= 1;
                    if !interior_bit(data, &mut byte_pos, &mut bit_buf, &mut valid_bits) {
                        break;
                    }
                    d |= 1;
                }
                let mut sz: u8 = 0;
                let mut dod: i64 = 0;
                match d {
                    0b0 => {}
                    0b10 => sz = 14,
                    0b110 => sz = 17,
                    0b1110 => sz = 20,
                    _ => {
                        dod = interior_bits(data, &mut byte_pos, &mut bit_buf, &mut valid_bits, 64)
                            as i64
                    }
                }
                if sz != 0 {
                    let mut bits =
                        interior_bits(data, &mut byte_pos, &mut bit_buf, &mut valid_bits, sz);
                    if bits > (1u64 << (sz - 1)) {
                        bits = bits.wrapping_sub(1u64 << sz);
                    }
                    dod = bits as i64;
                }
                t_delta = (t_delta as i64).wrapping_add(dod) as u64;
                t = t.wrapping_add(t_delta as i64);
            }

            // xorIterator.readValue: unchanged/reuse fast paths, then the
            // two-bit control and new leading/trailing slow path.
            let mut value_done = false;
            if valid_bits >= 1 {
                if !bit_from_top(bit_buf, valid_bits, 1) {
                    valid_bits -= 1;
                    value_done = true;
                } else if leading != 0xff {
                    let mbits = 64u8.wrapping_sub(leading).wrapping_sub(trailing);
                    let needed = 2u8.wrapping_add(mbits);
                    if valid_bits >= needed {
                        let reuse = !bit_from_top(bit_buf, valid_bits, 2);
                        if reuse {
                            valid_bits -= 2;
                            let shift = valid_bits.wrapping_sub(mbits);
                            let bits = if shift >= 64 {
                                0
                            } else {
                                (bit_buf >> shift) & bitmask(mbits)
                            };
                            valid_bits = valid_bits.wrapping_sub(mbits);
                            if trailing < 64 {
                                val_bits ^= bits << trailing;
                            }
                            value_done = true;
                        }
                    }
                }
            }
            if !value_done && interior_bit(data, &mut byte_pos, &mut bit_buf, &mut valid_bits) {
                let (new_trailing, mbits) =
                    if !interior_bit(data, &mut byte_pos, &mut bit_buf, &mut valid_bits) {
                        (trailing, 64u8.wrapping_sub(leading).wrapping_sub(trailing))
                    } else {
                        let new_leading =
                            interior_bits(data, &mut byte_pos, &mut bit_buf, &mut valid_bits, 5)
                                as u8;
                        let mut mbits =
                            interior_bits(data, &mut byte_pos, &mut bit_buf, &mut valid_bits, 6)
                                as u8;
                        if mbits == 0 {
                            mbits = 64;
                        }
                        let new_trailing = 64u8.wrapping_sub(new_leading).wrapping_sub(mbits);
                        leading = new_leading;
                        trailing = new_trailing;
                        (new_trailing, mbits)
                    };
                let bits = interior_bits(data, &mut byte_pos, &mut bit_buf, &mut valid_bits, mbits);
                if new_trailing < 64 {
                    val_bits ^= bits << new_trailing;
                }
            }

            num_read += 1;
            advanced = true;
            if emit(t, val_bits) {
                stopped = true;
                break;
            }
        }

        self.byte_pos = byte_pos;
        self.bit_buf = bit_buf;
        self.valid_bits = valid_bits;
        self.num_read = num_read;
        self.t = t;
        self.val = f64::from_bits(val_bits);
        self.t_delta = t_delta;
        self.leading = leading;
        self.trailing = trailing;

        if !stopped {
            while self.num_read < self.num_total {
                if self.err.is_some() {
                    break;
                }
                match self.decode_next_sample(data) {
                    Ok(true) => {
                        advanced = true;
                        if emit(self.t, self.val.to_bits()) {
                            stopped = true;
                            break;
                        }
                    }
                    Ok(false) => break,
                    Err(e) => {
                        self.err = Some(ChunkError::from(e));
                        break;
                    }
                }
            }
        }
        if advanced {
            self.has_current = true;
        }
        stopped
    }

    #[cfg(test)]
    fn state(&self) -> XorStateSnapshot {
        XorStateSnapshot {
            byte_pos: self.byte_pos,
            bit_buf: self.bit_buf,
            valid_bits: self.valid_bits,
            num_total: self.num_total,
            num_read: self.num_read,
            leading: self.leading,
            trailing: self.trailing,
            t: self.t,
            val_bits: self.val.to_bits(),
            t_delta: self.t_delta,
            has_current: self.has_current,
            err: self.err.clone(),
        }
    }

    fn new(chunk: &ChunkData) -> Self {
        let mut st = Self {
            byte_pos: 0,
            bit_buf: 0,
            valid_bits: 0,
            num_total: 0,
            num_read: 0,
            leading: 0,
            trailing: 0,
            t: i64::MIN,
            val: 0.0,
            t_delta: 0,
            has_current: false,
            err: None,
        };
        st.rewind(chunk);
        st
    }

    fn rewind(&mut self, chunk: &ChunkData) {
        let b = chunk.as_bytes();
        self.num_total = if b.len() < XOR_HEADER_SIZE {
            0
        } else {
            u16::from_be_bytes([b[0], b[1]])
        };
        self.byte_pos = 0;
        self.bit_buf = 0;
        self.valid_bits = 0;
        self.num_read = 0;
        self.leading = 0;
        self.trailing = 0;
        self.t = i64::MIN;
        self.val = 0.0;
        self.t_delta = 0;
        self.has_current = false;
        self.err = None;
    }

    #[inline]
    fn read_bits(&mut self, nbits: u8, data: &[u8]) -> Result<u64, TsdbChunkError> {
        read_bits_inline(
            data,
            &mut self.byte_pos,
            &mut self.bit_buf,
            &mut self.valid_bits,
            nbits,
        )
    }

    #[inline]
    fn read_bit(&mut self, data: &[u8]) -> Result<bool, TsdbChunkError> {
        read_bit_inline(
            data,
            &mut self.byte_pos,
            &mut self.bit_buf,
            &mut self.valid_bits,
        )
    }

    fn read_uvarint(&mut self, data: &[u8]) -> Result<u64, TsdbChunkError> {
        let mut x = 0u64;
        let mut s = 0u32;
        for _ in 0..10 {
            let byt = self.read_bits(8, data)? as u8;
            if byt < 0x80 {
                if s >= 64 || (s == 63 && byt > 1) {
                    return Err(TsdbChunkError::UnexpectedEof);
                }
                return Ok(x | (u64::from(byt) << s));
            }
            x |= u64::from(byt & 0x7f) << s;
            s += 7;
        }
        Err(TsdbChunkError::UnexpectedEof)
    }

    fn read_varint(&mut self, data: &[u8]) -> Result<i64, TsdbChunkError> {
        let ux = self.read_uvarint(data)?;
        let x = (ux >> 1) as i64;
        Ok(if (ux & 1) != 0 { !x } else { x })
    }

    /// Advances to the next sample; `false` at the end or on error.
    #[inline]
    fn advance_with_data(&mut self, data: &[u8]) -> bool {
        if self.err.is_some() || self.num_read == self.num_total {
            return false;
        }
        match self.decode_next_sample(data) {
            Ok(true) => {
                self.has_current = true;
                true
            }
            Ok(false) => false,
            Err(e) => {
                self.err = Some(ChunkError::from(e));
                false
            }
        }
    }
}

impl StreamingXorIterator {
    pub fn new(chunk: impl Into<ChunkData>) -> Self {
        let chunk = chunk.into();
        let st = XorState::new(&chunk);
        Self { chunk, st }
    }

    fn rewind(&mut self) {
        self.st.rewind(&self.chunk);
    }
}

impl Iterator for StreamingXorIterator {
    fn scan(&mut self) -> ValueType {
        if self.st.advance_with_data(xor_data(&self.chunk)) {
            ValueType::Float
        } else {
            ValueType::None
        }
    }

    fn find_at_or_after(&mut self, time: i64) -> ValueType {
        if self.st.t > time {
            self.rewind();
        }
        if self.st.err.is_some() {
            return ValueType::None;
        }
        if self.st.has_current && self.st.t == time {
            return ValueType::Float;
        }
        let data = xor_data(&self.chunk);
        while self.st.num_read < 2 {
            match self.st.decode_next_sample(data) {
                Ok(true) => {
                    self.st.has_current = true;
                    if self.st.t >= time {
                        return ValueType::Float;
                    }
                }
                Ok(false) => return ValueType::None,
                Err(e) => {
                    self.st.err = Some(ChunkError::from(e));
                    return ValueType::None;
                }
            }
        }
        if self.st.decode_run(data, |t, _| t >= time) {
            ValueType::Float
        } else {
            ValueType::None
        }
    }

    fn fill_float_samples(&mut self, dst: &mut [(i64, f64)], stop_after_t: i64) -> usize {
        let data = xor_data(&self.chunk);
        let mut n = 0;
        while n < dst.len() && self.st.num_read < 2 {
            if !self.st.advance_with_data(data) {
                return n;
            }
            dst[n] = (self.st.t, self.st.val);
            n += 1;
            if self.st.t >= stop_after_t {
                return n;
            }
        }
        if n < dst.len() {
            let cap = dst.len();
            self.st.decode_run(data, |t, vb| {
                dst[n] = (t, f64::from_bits(vb));
                n += 1;
                n == cap || t >= stop_after_t
            });
        }
        n
    }

    fn fill_float_samples_with_st(
        &mut self,
        dst: &mut [(i64, f64)],
        st_dst: &mut [i64],
        stop_after_t: i64,
    ) -> usize {
        let cap = dst.len().min(st_dst.len());
        if cap == 0 {
            return 0;
        }
        let data = xor_data(&self.chunk);
        let mut n = 0;
        while n < cap && self.st.num_read < 2 {
            if !self.st.advance_with_data(data) {
                return n;
            }
            dst[n] = (self.st.t, self.st.val);
            st_dst[n] = 0;
            n += 1;
            if self.st.t >= stop_after_t {
                return n;
            }
        }
        if n < cap {
            self.st.decode_run(data, |t, vb| {
                dst[n] = (t, f64::from_bits(vb));
                st_dst[n] = 0;
                n += 1;
                n == cap || t >= stop_after_t
            });
        }
        n
    }

    fn value(&self) -> SamplePair {
        if !self.st.has_current {
            return SamplePair {
                timestamp: 0,
                value: 0.0,
            };
        }
        SamplePair {
            timestamp: self.st.t,
            value: self.st.val,
        }
    }

    fn at_histogram(&mut self) -> (i64, Histogram) {
        panic!("cannot call xorIterator.AtHistogram");
    }

    fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
        panic!("no float histogram");
    }

    fn timestamp(&self) -> i64 {
        if self.st.t != i64::MIN {
            self.st.t
        } else {
            0
        }
    }

    fn at_st(&self) -> i64 {
        0
    }

    fn batch(&mut self, size: usize, value_type: ValueType) -> Batch {
        let mut batch = Batch {
            value_type,
            index: 0,
            ..Default::default()
        };
        if size == 0 || value_type == ValueType::None || self.st.err.is_some() {
            return batch;
        }
        assert!(
            matches!(
                value_type,
                ValueType::Float | ValueType::Histogram | ValueType::FloatHistogram
            ),
            "invalid chunk encoding {value_type:?}"
        );
        if !self.st.has_current {
            return batch;
        }
        assert!(
            value_type == ValueType::Float,
            "chunk encoding expected to be consistent in chunk start {:?} now {:?}",
            value_type,
            ValueType::Float
        );
        let data = xor_data(&self.chunk);
        batch.timestamps[0] = self.st.t;
        batch.values[0] = self.st.val;
        batch.length = 1;
        if size == 1 {
            return batch;
        }
        while batch.length < size && self.st.num_read < 2 {
            if !self.st.advance_with_data(data) {
                return batch;
            }
            batch.timestamps[batch.length] = self.st.t;
            batch.values[batch.length] = self.st.val;
            batch.length += 1;
        }
        if batch.length < size {
            let target = size;
            self.st.decode_run(data, |t, value_bits| {
                batch.timestamps[batch.length] = t;
                batch.values[batch.length] = f64::from_bits(value_bits);
                batch.length += 1;
                batch.length == target
            });
        }
        batch
    }

    fn err(&self) -> Option<ChunkError> {
        self.st.err.clone()
    }

    fn reset_chunk(&mut self, chunk: &ChunkData) -> bool {
        if !matches!(chunk.encoding(), chunkenc::Encoding::Xor) {
            return false;
        }
        self.chunk = chunk.clone();
        self.st.rewind(&self.chunk);
        true
    }

    fn reset_chunk_owned(&mut self, chunk: &mut Option<ChunkData>) -> bool {
        let Some(c) = chunk.as_ref() else {
            return false;
        };
        if !matches!(c.encoding(), chunkenc::Encoding::Xor) {
            return false;
        }
        self.chunk = chunk.take().expect("checked Some");
        self.st.rewind(&self.chunk);
        true
    }
}

#[inline]
fn xor_read_bits(
    br: &mut chunkenc::bstream::BitReader<'_>,
    value: &mut f64,
    leading: &mut u8,
    trailing: &mut u8,
) -> Result<(), TsdbChunkError> {
    if !br.read_bit()? {
        return Ok(());
    }
    let (new_trailing, mbits) = if !br.read_bit()? {
        let Some(mb) = 64u8
            .checked_sub(*leading)
            .and_then(|r| r.checked_sub(*trailing))
        else {
            return Err(TsdbChunkError::InvalidChunk);
        };
        if mb == 0 {
            return Err(TsdbChunkError::InvalidChunk);
        }
        (*trailing, mb)
    } else {
        let bits = br.read_bits(11)?;
        let nl = (bits >> 6) as u8;
        let mut mb = (bits & 0x3f) as u8;
        if mb == 0 {
            mb = 64;
        }
        let Some(nt) = 64u8.checked_sub(nl).and_then(|r| r.checked_sub(mb)) else {
            return Err(TsdbChunkError::InvalidChunk);
        };
        *leading = nl;
        *trailing = nt;
        (nt, mb)
    };
    let bits = br.read_bits(mbits)?;
    *value = f64::from_bits(value.to_bits() ^ (bits << new_trailing));
    Ok(())
}

#[inline]
fn counter_reset_hint_from_header(
    crh: chunkenc::CounterResetHeader,
    num_read: u16,
) -> HistogramCounterResetHint {
    if crh == chunkenc::CounterResetHeader::GaugeType {
        HistogramCounterResetHint::GaugeType
    } else if num_read > 1 {
        HistogramCounterResetHint::NotCounterReset
    } else {
        HistogramCounterResetHint::UnknownCounterReset
    }
}

#[inline]
fn checked_count_spans(spans: &[chunkenc::HistogramSpan]) -> Option<usize> {
    spans
        .iter()
        .try_fold(0usize, |acc, s| acc.checked_add(s.length as usize))
}

fn validate_spans_for_reduce(
    spans: &[chunkenc::HistogramSpan],
    num_buckets: usize,
) -> Result<(), TsdbChunkError> {
    let mut end_idx: i64 = 0;
    for (n, span) in spans.iter().enumerate() {
        if n > 0 && span.offset < 0 {
            return Err(TsdbChunkError::InvalidChunk);
        }
        if n == 0 && span.offset == i32::MIN {
            return Err(TsdbChunkError::InvalidChunk);
        }
        end_idx = end_idx
            .saturating_add(i64::from(span.offset))
            .saturating_add(i64::from(span.length));
        if end_idx.saturating_sub(1) > i64::from(i32::MAX) {
            return Err(TsdbChunkError::InvalidChunk);
        }
    }
    if checked_count_spans(spans) != Some(num_buckets) {
        return Err(TsdbChunkError::InvalidChunk);
    }
    Ok(())
}

// Wide i64 bucket index reduction matching mimir-tsdb/src/chunkenc/{histogram,float_histogram}.rs
// so reserved schemas >= 40 (shift >= 32) never overflow i32 shift width.
fn reduce_int_resolution_wide(h: &mut Histogram, target_schema: i32) -> Result<(), TsdbChunkError> {
    if h.schema <= target_schema || h.schema == chunkenc::CUSTOM_BUCKETS_SCHEMA {
        return Ok(());
    }
    let shift = (h.schema - target_schema) as u32;
    (h.positive_spans, h.positive_buckets) =
        reduce_int_side_wide(&h.positive_spans, &h.positive_buckets, shift)?;
    (h.negative_spans, h.negative_buckets) =
        reduce_int_side_wide(&h.negative_spans, &h.negative_buckets, shift)?;
    h.schema = target_schema;
    Ok(())
}

fn reduce_int_side_wide(
    spans: &[chunkenc::HistogramSpan],
    buckets: &[i64],
    shift: u32,
) -> Result<(Vec<chunkenc::HistogramSpan>, Vec<i64>), TsdbChunkError> {
    validate_spans_for_reduce(spans, buckets.len())?;
    if spans.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut new_spans: Vec<chunkenc::HistogramSpan> = Vec::new();
    let mut new_deltas: Vec<i64> = Vec::new();

    let mut orig_idx = 0i64;
    let mut bucket_i = 0usize;
    let mut cur_abs = 0i64;
    let mut prev_new_idx: Option<i64> = None;
    let mut prev_new_abs = 0i64;

    let mut acc_idx: Option<i64> = None;
    let mut acc_count = 0i64;

    for span in spans {
        orig_idx += i64::from(span.offset);
        for _ in 0..span.length {
            let Some(&d) = buckets.get(bucket_i) else {
                return Err(TsdbChunkError::InvalidChunk);
            };
            bucket_i += 1;
            cur_abs = cur_abs.wrapping_add(d);
            let shifted = if shift >= 64 {
                if orig_idx <= 0 {
                    -1
                } else {
                    0
                }
            } else {
                (orig_idx - 1) >> shift
            };
            let target_idx = shifted + 1;
            match acc_idx {
                Some(idx) if idx == target_idx => {
                    acc_count = acc_count.wrapping_add(cur_abs);
                }
                Some(idx) => {
                    flush_int_bucket_wide(
                        idx,
                        acc_count,
                        &mut prev_new_idx,
                        &mut prev_new_abs,
                        &mut new_spans,
                        &mut new_deltas,
                    );
                    acc_idx = Some(target_idx);
                    acc_count = cur_abs;
                }
                None => {
                    acc_idx = Some(target_idx);
                    acc_count = cur_abs;
                }
            }
            orig_idx += 1;
        }
    }
    if bucket_i != buckets.len() {
        return Err(TsdbChunkError::InvalidChunk);
    }
    if let Some(idx) = acc_idx {
        flush_int_bucket_wide(
            idx,
            acc_count,
            &mut prev_new_idx,
            &mut prev_new_abs,
            &mut new_spans,
            &mut new_deltas,
        );
    }
    Ok((new_spans, new_deltas))
}

fn flush_int_bucket_wide(
    idx: i64,
    abs_val: i64,
    prev_idx: &mut Option<i64>,
    prev_abs: &mut i64,
    spans: &mut Vec<chunkenc::HistogramSpan>,
    deltas: &mut Vec<i64>,
) {
    match *prev_idx {
        None => {
            spans.push(chunkenc::HistogramSpan {
                offset: idx as i32,
                length: 1,
            });
        }
        Some(p) => {
            let gap = idx.wrapping_sub(p).wrapping_sub(1);
            if gap == 0 {
                spans.last_mut().unwrap().length += 1;
            } else {
                spans.push(chunkenc::HistogramSpan {
                    offset: gap as i32,
                    length: 1,
                });
            }
        }
    }
    deltas.push(abs_val.wrapping_sub(*prev_abs));
    *prev_idx = Some(idx);
    *prev_abs = abs_val;
}

fn reduce_float_resolution_wide(
    fh: &mut FloatHistogram,
    target_schema: i32,
) -> Result<(), TsdbChunkError> {
    if fh.schema <= target_schema || fh.schema == chunkenc::CUSTOM_BUCKETS_SCHEMA {
        return Ok(());
    }
    let shift = (fh.schema - target_schema) as u32;
    (fh.positive_spans, fh.positive_buckets) =
        reduce_float_side_wide(&fh.positive_spans, &fh.positive_buckets, shift)?;
    (fh.negative_spans, fh.negative_buckets) =
        reduce_float_side_wide(&fh.negative_spans, &fh.negative_buckets, shift)?;
    fh.schema = target_schema;
    Ok(())
}

fn reduce_float_side_wide(
    spans: &[chunkenc::HistogramSpan],
    buckets: &[f64],
    shift: u32,
) -> Result<(Vec<chunkenc::HistogramSpan>, Vec<f64>), TsdbChunkError> {
    validate_spans_for_reduce(spans, buckets.len())?;
    if spans.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut new_spans: Vec<chunkenc::HistogramSpan> = Vec::new();
    let mut new_counts: Vec<f64> = Vec::new();

    let mut orig_idx = 0i64;
    let mut bucket_i = 0usize;
    let mut prev_new_idx: Option<i64> = None;
    let mut acc_idx: Option<i64> = None;
    let mut acc_count = 0.0f64;

    for span in spans {
        orig_idx += i64::from(span.offset);
        for _ in 0..span.length {
            let Some(&val) = buckets.get(bucket_i) else {
                return Err(TsdbChunkError::InvalidChunk);
            };
            bucket_i += 1;
            let shifted = if shift >= 64 {
                if orig_idx <= 0 {
                    -1
                } else {
                    0
                }
            } else {
                (orig_idx - 1) >> shift
            };
            let target_idx = shifted + 1;
            match acc_idx {
                Some(idx) if idx == target_idx => {
                    acc_count += val;
                }
                Some(idx) => {
                    flush_float_bucket_wide(
                        idx,
                        acc_count,
                        &mut prev_new_idx,
                        &mut new_spans,
                        &mut new_counts,
                    );
                    acc_idx = Some(target_idx);
                    acc_count = val;
                }
                None => {
                    acc_idx = Some(target_idx);
                    acc_count = val;
                }
            }
            orig_idx += 1;
        }
    }
    if bucket_i != buckets.len() {
        return Err(TsdbChunkError::InvalidChunk);
    }
    if let Some(idx) = acc_idx {
        flush_float_bucket_wide(
            idx,
            acc_count,
            &mut prev_new_idx,
            &mut new_spans,
            &mut new_counts,
        );
    }
    Ok((new_spans, new_counts))
}

fn flush_float_bucket_wide(
    idx: i64,
    val: f64,
    prev_idx: &mut Option<i64>,
    spans: &mut Vec<chunkenc::HistogramSpan>,
    counts: &mut Vec<f64>,
) {
    match *prev_idx {
        None => {
            spans.push(chunkenc::HistogramSpan {
                offset: idx as i32,
                length: 1,
            });
        }
        Some(p) => {
            let gap = idx.wrapping_sub(p).wrapping_sub(1);
            if gap == 0 {
                spans.last_mut().unwrap().length += 1;
            } else {
                spans.push(chunkenc::HistogramSpan {
                    offset: gap as i32,
                    length: 1,
                });
            }
        }
    }
    counts.push(val);
    *prev_idx = Some(idx);
}

fn stale_histogram_ref() -> &'static Histogram {
    static STALE: std::sync::OnceLock<Histogram> = std::sync::OnceLock::new();
    STALE.get_or_init(|| Histogram {
        sum: chunkenc::stale_nan(),
        ..Default::default()
    })
}

fn stale_float_histogram_ref() -> &'static FloatHistogram {
    static STALE: std::sync::OnceLock<FloatHistogram> = std::sync::OnceLock::new();
    STALE.get_or_init(|| FloatHistogram {
        sum: chunkenc::stale_nan(),
        ..Default::default()
    })
}

const XOR2_HEADER_SIZE: usize = 3;

#[derive(Debug, Default)]
struct Xor2State {
    byte_pos: usize,
    bit_buf: u64,
    valid_bits: u8,
    num_total: u16,
    num_read: u16,
    first_st_known: bool,
    first_st_change_on: u8,
    leading: u8,
    trailing: u8,
    st: i64,
    t: i64,
    val: f64,
    t_delta: u64,
    st_diff: i64,
    baseline_v: f64,
    has_current: bool,
    err: Option<ChunkError>,
}

impl Xor2State {
    fn rewind(&mut self, b: &[u8]) {
        self.byte_pos = XOR2_HEADER_SIZE;
        self.bit_buf = 0;
        self.valid_bits = 0;
        self.num_read = 0;
        self.leading = 0;
        self.trailing = 0;
        self.st = 0;
        self.t = 0;
        self.val = 0.0;
        self.t_delta = 0;
        self.st_diff = 0;
        self.baseline_v = 0.0;
        self.has_current = false;
        self.err = None;
        if b.len() < XOR2_HEADER_SIZE {
            self.num_total = 0;
            self.first_st_known = false;
            self.first_st_change_on = 0;
        } else {
            self.num_total = u16::from_be_bytes([b[0], b[1]]);
            let (known, change_on) = chunkenc::st::read_st_header(&b[2..]);
            self.first_st_known = known;
            self.first_st_change_on = change_on;
        }
    }

    #[inline(always)]
    fn read_bit(&mut self, data: &[u8]) -> Result<bool, TsdbChunkError> {
        if self.valid_bits == 0 {
            refill_inline(
                data,
                &mut self.byte_pos,
                &mut self.bit_buf,
                &mut self.valid_bits,
            );
            if self.valid_bits == 0 {
                return Err(TsdbChunkError::UnexpectedEof);
            }
        }
        let b = (self.bit_buf >> 63) != 0;
        self.bit_buf <<= 1;
        self.valid_bits -= 1;
        Ok(b)
    }

    #[inline(always)]
    fn read_bits(&mut self, data: &[u8], nbits: u8) -> Result<u64, TsdbChunkError> {
        if nbits == 0 {
            return Ok(0);
        }
        if nbits > 32 {
            let hi = self.read_bits(data, nbits - 32)?;
            let lo = self.read_bits(data, 32)?;
            return Ok((hi << 32) | lo);
        }
        take_bits(
            data,
            &mut self.byte_pos,
            &mut self.bit_buf,
            &mut self.valid_bits,
            nbits,
        )
        .ok_or(TsdbChunkError::UnexpectedEof)
    }

    fn read_uvarint(&mut self, data: &[u8]) -> Result<u64, TsdbChunkError> {
        let mut x = 0u64;
        let mut s = 0u32;
        for _ in 0..10 {
            let byt = self.read_bits(data, 8)? as u8;
            if byt < 0x80 {
                if s >= 64 || (s == 63 && byt > 1) {
                    return Err(TsdbChunkError::UnexpectedEof);
                }
                return Ok(x | (u64::from(byt) << s));
            }
            x |= u64::from(byt & 0x7f) << s;
            s += 7;
        }
        Err(TsdbChunkError::UnexpectedEof)
    }

    fn read_varint(&mut self, data: &[u8]) -> Result<i64, TsdbChunkError> {
        let ux = self.read_uvarint(data)?;
        let x = (ux >> 1) as i64;
        Ok(if (ux & 1) != 0 { !x } else { x })
    }

    fn read_varbit_int(&mut self, data: &[u8]) -> Result<i64, TsdbChunkError> {
        let mut d: u8 = 0;
        for _ in 0..8 {
            d <<= 1;
            if !self.read_bit(data)? {
                break;
            }
            d |= 1;
        }
        let sz: u8 = match d {
            0b0 => return Ok(0),
            0b10 => 3,
            0b110 => 6,
            0b1110 => 9,
            0b11110 => 12,
            0b111110 => 18,
            0b1111110 => 25,
            0b11111110 => 56,
            0b11111111 => return Ok(self.read_bits(data, 64)? as i64),
            other => return Err(TsdbChunkError::InvalidVarbitPattern(other)),
        };
        let mut bits = self.read_bits(data, sz)?;
        if bits > (1u64 << (sz - 1)) {
            bits = bits.wrapping_sub(1u64 << sz);
        }
        Ok(bits as i64)
    }

    #[inline(always)]
    fn read_xor2_control(&mut self, data: &[u8]) -> Result<u8, TsdbChunkError> {
        if !self.read_bit(data)? {
            return Ok(0);
        }
        if !self.read_bit(data)? {
            return Ok(1);
        }
        if !self.read_bit(data)? {
            return Ok(2);
        }
        if !self.read_bit(data)? {
            return Ok(3);
        }
        if !self.read_bit(data)? {
            Ok(4)
        } else {
            Ok(5)
        }
    }

    #[inline(always)]
    fn read_dod(&mut self, data: &[u8], w: u8) -> Result<(), TsdbChunkError> {
        let mut b = self.read_bits(data, w)?;
        if w < 64 && b >= (1u64 << (w - 1)) {
            b = b.wrapping_sub(1u64 << w);
        }
        self.t_delta = (self.t_delta as i64).wrapping_add(b as i64) as u64;
        self.t = self.t.wrapping_add(self.t_delta as i64);
        Ok(())
    }

    #[inline(always)]
    fn decode_new_leading_trailing(&mut self, data: &[u8]) -> Result<(), TsdbChunkError> {
        let nl = self.read_bits(data, 5)? as u8;
        let mut sigbits = self.read_bits(data, 6)? as u8;
        if sigbits == 0 {
            sigbits = 64;
        }
        let Some(nt) = 64u8.checked_sub(nl).and_then(|r| r.checked_sub(sigbits)) else {
            return Err(TsdbChunkError::InvalidChunk);
        };
        self.leading = nl;
        self.trailing = nt;
        let value_bits = self.read_bits(data, sigbits)?;
        let vbits = self.baseline_v.to_bits() ^ (value_bits << self.trailing);
        self.val = f64::from_bits(vbits);
        self.baseline_v = self.val;
        Ok(())
    }

    #[inline(always)]
    fn decode_value(&mut self, data: &[u8]) -> Result<(), TsdbChunkError> {
        if !self.read_bit(data)? {
            self.val = self.baseline_v;
            return Ok(());
        }
        if !self.read_bit(data)? {
            let Some(sz) = 64u8
                .checked_sub(self.leading)
                .and_then(|r| r.checked_sub(self.trailing))
            else {
                return Err(TsdbChunkError::InvalidChunk);
            };
            if sz == 0 {
                return Err(TsdbChunkError::InvalidChunk);
            }
            let value_bits = self.read_bits(data, sz)?;
            let vbits = self.baseline_v.to_bits() ^ (value_bits << self.trailing);
            self.val = f64::from_bits(vbits);
            self.baseline_v = self.val;
            return Ok(());
        }
        if !self.read_bit(data)? {
            return self.decode_new_leading_trailing(data);
        }
        self.val = chunkenc::stale_nan();
        Ok(())
    }

    #[inline(always)]
    fn decode_value_known_non_zero(&mut self, data: &[u8]) -> Result<(), TsdbChunkError> {
        if !self.read_bit(data)? {
            let Some(sz) = 64u8
                .checked_sub(self.leading)
                .and_then(|r| r.checked_sub(self.trailing))
            else {
                return Err(TsdbChunkError::InvalidChunk);
            };
            if sz == 0 {
                return Err(TsdbChunkError::InvalidChunk);
            }
            let value_bits = self.read_bits(data, sz)?;
            let vbits = self.baseline_v.to_bits() ^ (value_bits << self.trailing);
            self.val = f64::from_bits(vbits);
            self.baseline_v = self.val;
            return Ok(());
        }
        self.decode_new_leading_trailing(data)
    }

    #[inline]
    fn decode_next(&mut self, data: &[u8]) -> Result<bool, TsdbChunkError> {
        if self.num_read == self.num_total {
            return Ok(false);
        }
        if self.num_read == 0 {
            let t = self.read_varint(data)?;
            let v_bits = self.read_bits(data, 64)?;
            self.t = t;
            self.val = f64::from_bits(v_bits);
            if !chunkenc::is_stale_nan(self.val) {
                self.baseline_v = self.val;
            }
            if self.first_st_known {
                let st_diff = self.read_varint(data)?;
                self.st = t.wrapping_sub(st_diff);
            }
            self.num_read += 1;
            self.has_current = true;
            return Ok(true);
        }
        if self.num_read == 1 {
            let t_delta = self.read_uvarint(data)?;
            let prev_t = self.t;
            self.t_delta = t_delta;
            self.t = self.t.wrapping_add(t_delta as i64);
            self.decode_value(data)?;
            if self.first_st_change_on == 1 {
                let sdod = self.read_varbit_int(data)?;
                self.st_diff = sdod;
                self.st = prev_t.wrapping_sub(sdod);
            }
            self.num_read += 1;
            self.has_current = true;
            return Ok(true);
        }

        let prev_t = self.t;
        let saved_num_read = self.num_read;
        let ctrl = self.read_xor2_control(data)?;
        match ctrl {
            0 => {
                self.t = self.t.wrapping_add(self.t_delta as i64);
                self.val = self.baseline_v;
            }
            1 => {
                self.t = self.t.wrapping_add(self.t_delta as i64);
                self.decode_value_known_non_zero(data)?;
            }
            2 => {
                self.read_dod(data, 13)?;
                self.decode_value(data)?;
            }
            3 => {
                self.read_dod(data, 20)?;
                self.decode_value(data)?;
            }
            4 => {
                self.read_dod(data, 64)?;
                self.decode_value(data)?;
            }
            _ => {
                self.t = self.t.wrapping_add(self.t_delta as i64);
                self.val = chunkenc::stale_nan();
            }
        }
        if self.first_st_change_on > 0 && saved_num_read >= u16::from(self.first_st_change_on) {
            let sdod = self.read_varbit_int(data)?;
            if saved_num_read == u16::from(self.first_st_change_on) {
                self.st_diff = sdod;
            } else {
                self.st_diff = self.st_diff.wrapping_add(sdod);
            }
            self.st = prev_t.wrapping_sub(self.st_diff);
        }
        self.num_read += 1;
        self.has_current = true;
        Ok(true)
    }

    #[inline]
    fn advance_one(&mut self, data: &[u8]) -> bool {
        if self.err.is_some() || self.num_read == self.num_total {
            return false;
        }
        match self.decode_next(data) {
            Ok(v) => v,
            Err(e) => {
                self.err = Some(ChunkError::from(e));
                false
            }
        }
    }
}

#[derive(Debug)]
pub struct StreamingXor2Iterator {
    chunk: ChunkData,
    st: Xor2State,
}

impl StreamingXor2Iterator {
    pub fn new(chunk: impl Into<ChunkData>) -> Self {
        let chunk = chunk.into();
        let mut st = Xor2State::default();
        st.rewind(chunk.as_bytes());
        Self { chunk, st }
    }
}

impl Iterator for StreamingXor2Iterator {
    fn scan(&mut self) -> ValueType {
        if self.st.advance_one(self.chunk.as_bytes()) {
            ValueType::Float
        } else {
            ValueType::None
        }
    }

    fn find_at_or_after(&mut self, time: i64) -> ValueType {
        if self.st.t > time {
            self.st.rewind(self.chunk.as_bytes());
        }
        if self.st.err.is_some() {
            return ValueType::None;
        }
        if self.st.has_current && self.st.t == time {
            return ValueType::Float;
        }
        let data = self.chunk.as_bytes();
        while self.st.advance_one(data) {
            if self.st.t >= time {
                return ValueType::Float;
            }
        }
        ValueType::None
    }

    fn fill_float_samples(&mut self, dst: &mut [(i64, f64)], stop_after_t: i64) -> usize {
        if dst.is_empty() || self.st.err.is_some() {
            return 0;
        }
        let data = self.chunk.as_bytes();
        let mut n = 0;
        while n < dst.len() && self.st.advance_one(data) {
            dst[n] = (self.st.t, self.st.val);
            n += 1;
            if self.st.t >= stop_after_t {
                break;
            }
        }
        n
    }

    fn fill_float_samples_with_st(
        &mut self,
        dst: &mut [(i64, f64)],
        st_dst: &mut [i64],
        stop_after_t: i64,
    ) -> usize {
        let cap = dst.len().min(st_dst.len());
        if cap == 0 || self.st.err.is_some() {
            return 0;
        }
        let data = self.chunk.as_bytes();
        let mut n = 0;
        while n < cap && self.st.advance_one(data) {
            dst[n] = (self.st.t, self.st.val);
            st_dst[n] = self.st.st;
            n += 1;
            if self.st.t >= stop_after_t {
                break;
            }
        }
        n
    }

    fn value(&self) -> SamplePair {
        if !self.st.has_current {
            return SamplePair {
                timestamp: 0,
                value: 0.0,
            };
        }
        SamplePair {
            timestamp: self.st.t,
            value: self.st.val,
        }
    }

    fn at_histogram(&mut self) -> (i64, Histogram) {
        panic!("cannot call xorIterator.AtHistogram");
    }

    fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
        panic!("no float histogram");
    }

    fn timestamp(&self) -> i64 {
        if self.st.has_current {
            self.st.t
        } else {
            0
        }
    }

    fn at_st(&self) -> i64 {
        if self.st.has_current {
            self.st.st
        } else {
            0
        }
    }

    fn batch(&mut self, size: usize, value_type: ValueType) -> Batch {
        let mut batch = Batch {
            value_type,
            index: 0,
            ..Default::default()
        };
        if size == 0 || value_type == ValueType::None || self.st.err.is_some() {
            return batch;
        }
        assert!(
            matches!(
                value_type,
                ValueType::Float | ValueType::Histogram | ValueType::FloatHistogram
            ),
            "invalid chunk encoding {value_type:?}"
        );
        if !self.st.has_current {
            return batch;
        }
        assert!(
            value_type == ValueType::Float,
            "chunk encoding expected to be consistent in chunk start {:?} now {:?}",
            value_type,
            ValueType::Float
        );
        let data = self.chunk.as_bytes();
        loop {
            batch.timestamps[batch.length] = self.st.t;
            batch.values[batch.length] = self.st.val;
            batch.length += 1;
            if batch.length >= size || !self.st.advance_one(data) {
                break;
            }
        }
        batch
    }

    fn err(&self) -> Option<ChunkError> {
        self.st.err.clone()
    }

    fn reset_chunk(&mut self, chunk: &ChunkData) -> bool {
        if !matches!(chunk.encoding(), chunkenc::Encoding::Xor2) {
            return false;
        }
        self.chunk = chunk.clone();
        self.st.rewind(self.chunk.as_bytes());
        true
    }

    fn reset_chunk_owned(&mut self, chunk: &mut Option<ChunkData>) -> bool {
        let Some(c) = chunk.as_ref() else {
            return false;
        };
        if !matches!(c.encoding(), chunkenc::Encoding::Xor2) {
            return false;
        }
        self.chunk = chunk.take().expect("checked Some");
        self.st.rewind(self.chunk.as_bytes());
        true
    }
}

const HISTOGRAM_HEADER_SIZE: usize = 3;

#[derive(Debug)]
struct HistogramState {
    rd: chunkenc::bstream::BitReaderState,
    num_total: u16,
    num_read: u16,
    counter_reset_header: chunkenc::CounterResetHeader,
    has_st: bool,
    st_dec: chunkenc::st::StDecoder,
    t: i64,
    t_delta: i64,
    cnt_delta: i64,
    z_cnt_delta: i64,
    leading: u8,
    trailing: u8,
    p_buckets_delta: Vec<i64>,
    n_buckets_delta: Vec<i64>,
    current: Histogram,
    needs_reduce: bool,
    reduced: Option<Histogram>,
    reduced_for_num_read: u16,
    has_current: bool,
    err: Option<ChunkError>,
}

impl Default for HistogramState {
    fn default() -> Self {
        Self {
            rd: chunkenc::bstream::BitReaderState::default(),
            num_total: 0,
            num_read: 0,
            counter_reset_header: chunkenc::CounterResetHeader::UnknownCounterReset,
            has_st: false,
            st_dec: chunkenc::st::StDecoder::default(),
            t: i64::MIN,
            t_delta: 0,
            cnt_delta: 0,
            z_cnt_delta: 0,
            leading: 0,
            trailing: 0,
            p_buckets_delta: Vec::new(),
            n_buckets_delta: Vec::new(),
            current: Histogram::default(),
            needs_reduce: false,
            reduced: None,
            reduced_for_num_read: 0,
            has_current: false,
            err: None,
        }
    }
}

impl HistogramState {
    fn rewind(&mut self, chunk: &ChunkData) {
        let b = chunk.as_bytes();
        self.rd = chunkenc::bstream::BitReaderState::default();
        self.num_read = 0;
        self.t = i64::MIN;
        self.t_delta = 0;
        self.cnt_delta = 0;
        self.z_cnt_delta = 0;
        self.leading = 0;
        self.trailing = 0;
        self.p_buckets_delta.clear();
        self.n_buckets_delta.clear();
        self.current.schema = 0;
        self.current.zero_threshold = 0.0;
        self.current.zero_count = 0;
        self.current.count = 0;
        self.current.sum = 0.0;
        self.current.counter_reset_hint = HistogramCounterResetHint::UnknownCounterReset;
        self.current.positive_spans.clear();
        self.current.negative_spans.clear();
        self.current.positive_buckets.clear();
        self.current.negative_buckets.clear();
        self.current.custom_values.clear();
        self.needs_reduce = false;
        self.reduced = None;
        self.reduced_for_num_read = 0;
        self.has_current = false;
        self.err = None;
        self.has_st = matches!(chunk.encoding(), chunkenc::Encoding::HistogramSt);
        if b.len() < HISTOGRAM_HEADER_SIZE {
            self.num_total = 0;
            self.counter_reset_header = chunkenc::CounterResetHeader::UnknownCounterReset;
            self.st_dec = chunkenc::st::StDecoder::default();
        } else if self.has_st {
            self.num_total =
                u16::from_be_bytes([b[0], b[1]]) & chunkenc::st::HISTOGRAM_ST_SAMPLE_COUNT_MASK;
            self.counter_reset_header = chunkenc::CounterResetHeader::from_header_byte(b[0]);
            let (first_st_known, first_st_change_on) = chunkenc::st::read_st_header(&b[2..]);
            self.st_dec = chunkenc::st::StDecoder {
                st: 0,
                st_diff: 0,
                first_st_change_on,
                first_st_known,
            };
        } else {
            self.num_total = u16::from_be_bytes([b[0], b[1]]);
            self.counter_reset_header = chunkenc::CounterResetHeader::from_header_byte(b[2]);
            self.st_dec = chunkenc::st::StDecoder::default();
        }
    }

    fn materialize_reduced_if_needed(&mut self) {
        if !self.needs_reduce || !self.has_current || chunkenc::is_stale_nan(self.current.sum) {
            return;
        }
        if self.reduced_for_num_read == self.num_read && self.reduced.is_some() {
            return;
        }
        let mut h = self.current.clone();
        let _ = reduce_int_resolution_wide(&mut h, chunkenc::EXPONENTIAL_SCHEMA_MAX);
        self.reduced = Some(h);
        self.reduced_for_num_read = self.num_read;
    }

    #[cold]
    #[inline(never)]
    fn decode_first_br(
        &mut self,
        br: &mut chunkenc::bstream::BitReader<'_>,
    ) -> Result<bool, TsdbChunkError> {
        let prev_t = self.t;
        let (schema, zero_threshold) = chunkenc::histogram_meta::read_histogram_chunk_layout_into(
            br,
            &mut self.current.positive_spans,
            &mut self.current.negative_spans,
            &mut self.current.custom_values,
        )?;
        if !chunkenc::histogram_model::is_known_schema(schema) {
            return Err(TsdbChunkError::UnknownSchema(schema));
        }
        let (Some(num_p), Some(num_n)) = (
            checked_count_spans(&self.current.positive_spans),
            checked_count_spans(&self.current.negative_spans),
        ) else {
            return Err(TsdbChunkError::InvalidChunk);
        };
        let Some(total_buckets) = num_p.checked_add(num_n) else {
            return Err(TsdbChunkError::InvalidChunk);
        };
        if total_buckets > br.remaining_bits() || total_buckets > 1_000_000 {
            return Err(TsdbChunkError::InvalidChunk);
        }

        self.current.schema = schema;
        self.current.zero_threshold = zero_threshold;
        self.needs_reduce = schema > chunkenc::EXPONENTIAL_SCHEMA_MAX
            && schema <= chunkenc::EXPONENTIAL_SCHEMA_MAX_RESERVED;

        self.current.positive_buckets.clear();
        self.current.positive_buckets.resize(num_p, 0);
        self.p_buckets_delta.clear();
        self.p_buckets_delta.resize(num_p, 0);
        self.current.negative_buckets.clear();
        self.current.negative_buckets.resize(num_n, 0);
        self.n_buckets_delta.clear();
        self.n_buckets_delta.resize(num_n, 0);

        self.t = chunkenc::varbit::read_varbit_int_strict(br)?;
        self.current.count = chunkenc::varbit::read_varbit_uint(br)?;
        self.current.zero_count = chunkenc::varbit::read_varbit_uint(br)?;
        self.current.sum = f64::from_bits(br.read_bits(64)?);

        for slot in &mut self.current.positive_buckets {
            *slot = chunkenc::varbit::read_varbit_int_strict(br)?;
        }
        for slot in &mut self.current.negative_buckets {
            *slot = chunkenc::varbit::read_varbit_int_strict(br)?;
        }
        if self.needs_reduce {
            validate_spans_for_reduce(
                &self.current.positive_spans,
                self.current.positive_buckets.len(),
            )?;
            validate_spans_for_reduce(
                &self.current.negative_spans,
                self.current.negative_buckets.len(),
            )?;
        }

        self.num_read += 1;
        self.current.counter_reset_hint =
            counter_reset_hint_from_header(self.counter_reset_header, self.num_read);
        if self.has_st {
            self.st_dec.decode(br, self.num_read, self.t, prev_t)?;
        }
        self.has_current = true;
        Ok(true)
    }

    fn decode_next_br(
        &mut self,
        br: &mut chunkenc::bstream::BitReader<'_>,
    ) -> Result<bool, TsdbChunkError> {
        if self.num_read == self.num_total {
            return Ok(false);
        }
        if self.num_read == 0 {
            return self.decode_first_br(br);
        }
        let prev_t = self.t;

        let t_dod = chunkenc::varbit::read_varbit_int_strict(br)?;
        self.t_delta = self.t_delta.wrapping_add(t_dod);
        self.t = self.t.wrapping_add(self.t_delta);

        let cnt_dod = chunkenc::varbit::read_varbit_int_strict(br)?;
        self.cnt_delta = self.cnt_delta.wrapping_add(cnt_dod);
        self.current.count = (self.current.count as i64).wrapping_add(self.cnt_delta) as u64;

        let z_cnt_dod = chunkenc::varbit::read_varbit_int_strict(br)?;
        self.z_cnt_delta = self.z_cnt_delta.wrapping_add(z_cnt_dod);
        self.current.zero_count =
            (self.current.zero_count as i64).wrapping_add(self.z_cnt_delta) as u64;

        xor_read_bits(
            br,
            &mut self.current.sum,
            &mut self.leading,
            &mut self.trailing,
        )?;

        if !chunkenc::is_stale_nan(self.current.sum) {
            if !self.current.positive_buckets.is_empty() {
                br.decode_varbit_int_deltas_strict(
                    &mut self.current.positive_buckets,
                    &mut self.p_buckets_delta,
                )?;
            }
            if !self.current.negative_buckets.is_empty() {
                br.decode_varbit_int_deltas_strict(
                    &mut self.current.negative_buckets,
                    &mut self.n_buckets_delta,
                )?;
            }
        }

        self.num_read += 1;
        self.current.counter_reset_hint =
            counter_reset_hint_from_header(self.counter_reset_header, self.num_read);
        if self.has_st {
            self.st_dec.decode(br, self.num_read, self.t, prev_t)?;
        }
        self.has_current = true;
        Ok(true)
    }

    fn advance_one(&mut self, payload: &[u8]) -> bool {
        if self.err.is_some() || self.num_read == self.num_total {
            return false;
        }
        let mut br = chunkenc::bstream::BitReader::resume(payload, self.rd);
        let res = self.decode_next_br(&mut br);
        self.rd = br.state();
        match res {
            Ok(true) => {
                self.materialize_reduced_if_needed();
                true
            }
            Ok(false) => false,
            Err(e) => {
                self.err = Some(ChunkError::from(e));
                false
            }
        }
    }

    fn at_histogram_ref(&self) -> Option<(i64, &Histogram)> {
        if !self.has_current {
            return None;
        }
        if chunkenc::is_stale_nan(self.current.sum) {
            return Some((self.t, stale_histogram_ref()));
        }
        if self.needs_reduce {
            return self.reduced.as_ref().map(|h| (self.t, h));
        }
        Some((self.t, &self.current))
    }
}

#[derive(Debug)]
pub struct StreamingHistogramIterator {
    chunk: ChunkData,
    st: HistogramState,
}

impl StreamingHistogramIterator {
    pub fn new(chunk: impl Into<ChunkData>) -> Self {
        let chunk = chunk.into();
        let mut st = HistogramState::default();
        st.rewind(&chunk);
        Self { chunk, st }
    }
}

impl Iterator for StreamingHistogramIterator {
    fn scan(&mut self) -> ValueType {
        let payload = self
            .chunk
            .as_bytes()
            .get(HISTOGRAM_HEADER_SIZE..)
            .unwrap_or(&[]);
        if self.st.advance_one(payload) {
            ValueType::Histogram
        } else {
            ValueType::None
        }
    }

    fn find_at_or_after(&mut self, time: i64) -> ValueType {
        if self.st.t > time {
            self.st.rewind(&self.chunk);
        }
        if self.st.err.is_some() {
            return ValueType::None;
        }
        if self.st.has_current && self.st.t == time {
            self.st.materialize_reduced_if_needed();
            return ValueType::Histogram;
        }
        if self.st.num_read == self.st.num_total {
            return ValueType::None;
        }
        let payload = self
            .chunk
            .as_bytes()
            .get(HISTOGRAM_HEADER_SIZE..)
            .unwrap_or(&[]);
        let mut br = chunkenc::bstream::BitReader::resume(payload, self.st.rd);
        let mut found = false;
        loop {
            match self.st.decode_next_br(&mut br) {
                Ok(true) => {
                    if self.st.t >= time {
                        found = true;
                        break;
                    }
                }
                Ok(false) => break,
                Err(e) => {
                    self.st.err = Some(ChunkError::from(e));
                    break;
                }
            }
        }
        self.st.rd = br.state();
        if found {
            self.st.materialize_reduced_if_needed();
            ValueType::Histogram
        } else {
            ValueType::None
        }
    }

    fn value(&self) -> SamplePair {
        if !self.st.has_current {
            return SamplePair {
                timestamp: 0,
                value: 0.0,
            };
        }
        panic!("no float value");
    }

    fn at_histogram(&mut self) -> (i64, Histogram) {
        let Some((t, h)) = self.st.at_histogram_ref() else {
            panic!("cannot call xorIterator.AtHistogram");
        };
        (t, h.clone())
    }

    fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
        let Some((t, h)) = self.st.at_histogram_ref() else {
            panic!("no float histogram");
        };
        if chunkenc::is_stale_nan(h.sum) {
            (
                t,
                FloatHistogram {
                    sum: chunkenc::stale_nan(),
                    ..Default::default()
                },
            )
        } else {
            (t, h.to_float_int_accumulated())
        }
    }

    fn at_histogram_into(&mut self, dst: &mut Histogram) -> i64 {
        let Some((t, h)) = self.st.at_histogram_ref() else {
            panic!("cannot call xorIterator.AtHistogram");
        };
        super::histogram_pool::copy_histogram_into(h, dst);
        t
    }

    fn at_float_histogram_into(&mut self, dst: &mut FloatHistogram) -> i64 {
        let Some((t, h)) = self.st.at_histogram_ref() else {
            panic!("no float histogram");
        };
        if chunkenc::is_stale_nan(h.sum) {
            dst.counter_reset_hint = chunkenc::CounterResetHint::UnknownCounterReset;
            dst.schema = 0;
            dst.zero_threshold = 0.0;
            dst.zero_count = 0.0;
            dst.count = 0.0;
            dst.sum = chunkenc::stale_nan();
            dst.positive_spans.clear();
            dst.negative_spans.clear();
            dst.positive_buckets.clear();
            dst.negative_buckets.clear();
            dst.custom_values.clear();
        } else {
            h.to_float_in_place(dst);
        }
        t
    }

    fn at_histogram_ref(&self) -> Option<(i64, &Histogram)> {
        self.st.at_histogram_ref()
    }

    fn timestamp(&self) -> i64 {
        if self.st.has_current {
            self.st.t
        } else {
            0
        }
    }

    fn at_st(&self) -> i64 {
        if self.st.has_current && self.st.has_st {
            self.st.st_dec.st
        } else {
            0
        }
    }

    fn batch(&mut self, size: usize, value_type: ValueType) -> Batch {
        let mut batch = Batch {
            value_type,
            index: 0,
            ..Default::default()
        };
        if size == 0 || value_type == ValueType::None || self.st.err.is_some() {
            return batch;
        }
        assert!(
            matches!(
                value_type,
                ValueType::Float | ValueType::Histogram | ValueType::FloatHistogram
            ),
            "invalid chunk encoding {value_type:?}"
        );
        if !self.st.has_current {
            return batch;
        }
        assert!(
            value_type == ValueType::Histogram,
            "chunk encoding expected to be consistent in chunk start {:?} now {:?}",
            value_type,
            ValueType::Histogram
        );
        let payload = self
            .chunk
            .as_bytes()
            .get(HISTOGRAM_HEADER_SIZE..)
            .unwrap_or(&[]);
        let mut br = chunkenc::bstream::BitReader::resume(payload, self.st.rd);
        loop {
            self.st.materialize_reduced_if_needed();
            if let Some((t, h)) = self.st.at_histogram_ref() {
                batch.timestamps[batch.length] = t;
                batch.histogram_values.push(h.clone());
                batch.length += 1;
            }
            if batch.length >= size {
                break;
            }
            match self.st.decode_next_br(&mut br) {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => {
                    self.st.err = Some(ChunkError::from(e));
                    break;
                }
            }
        }
        self.st.rd = br.state();
        batch
    }

    fn batch_into(
        &mut self,
        size: usize,
        value_type: ValueType,
        batch: &mut Batch,
        pool: &mut super::histogram_pool::HistogramPool,
    ) {
        pool.recycle_lanes(batch);
        batch.reset_header(value_type);
        if size == 0 || value_type == ValueType::None || self.st.err.is_some() {
            return;
        }
        assert!(
            matches!(
                value_type,
                ValueType::Float | ValueType::Histogram | ValueType::FloatHistogram
            ),
            "invalid chunk encoding {value_type:?}"
        );
        if !self.st.has_current {
            return;
        }
        assert!(
            value_type == ValueType::Histogram,
            "chunk encoding expected to be consistent in chunk start {:?} now {:?}",
            value_type,
            ValueType::Histogram
        );
        let payload = self
            .chunk
            .as_bytes()
            .get(HISTOGRAM_HEADER_SIZE..)
            .unwrap_or(&[]);
        let mut br = chunkenc::bstream::BitReader::resume(payload, self.st.rd);
        loop {
            self.st.materialize_reduced_if_needed();
            if let Some((t, h)) = self.st.at_histogram_ref() {
                batch.timestamps[batch.length] = t;
                let mut dst = pool.get_h();
                super::histogram_pool::copy_histogram_into(h, &mut dst);
                batch.histogram_values.push(dst);
                batch.length += 1;
            }
            if batch.length >= size {
                break;
            }
            match self.st.decode_next_br(&mut br) {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => {
                    self.st.err = Some(ChunkError::from(e));
                    break;
                }
            }
        }
        self.st.rd = br.state();
    }

    fn err(&self) -> Option<ChunkError> {
        self.st.err.clone()
    }

    fn reset_chunk(&mut self, chunk: &ChunkData) -> bool {
        if !matches!(
            chunk.encoding(),
            chunkenc::Encoding::Histogram | chunkenc::Encoding::HistogramSt
        ) {
            return false;
        }
        self.chunk = chunk.clone();
        self.st.rewind(&self.chunk);
        true
    }

    fn reset_chunk_owned(&mut self, chunk: &mut Option<ChunkData>) -> bool {
        let Some(c) = chunk.as_ref() else {
            return false;
        };
        if !matches!(
            c.encoding(),
            chunkenc::Encoding::Histogram | chunkenc::Encoding::HistogramSt
        ) {
            return false;
        }
        self.chunk = chunk.take().expect("checked Some");
        self.st.rewind(&self.chunk);
        true
    }
}

#[derive(Debug)]
struct FloatHistogramState {
    rd: chunkenc::bstream::BitReaderState,
    num_total: u16,
    num_read: u16,
    counter_reset_header: chunkenc::CounterResetHeader,
    has_st: bool,
    st_dec: chunkenc::st::StDecoder,
    t: i64,
    t_delta: i64,
    sum_leading: u8,
    sum_trailing: u8,
    cnt_leading: u8,
    cnt_trailing: u8,
    z_cnt_leading: u8,
    z_cnt_trailing: u8,
    p_buckets_leading: Vec<u8>,
    p_buckets_trailing: Vec<u8>,
    n_buckets_leading: Vec<u8>,
    n_buckets_trailing: Vec<u8>,
    current: FloatHistogram,
    needs_reduce: bool,
    reduced: Option<FloatHistogram>,
    reduced_for_num_read: u16,
    has_current: bool,
    err: Option<ChunkError>,
}

impl Default for FloatHistogramState {
    fn default() -> Self {
        Self {
            rd: chunkenc::bstream::BitReaderState::default(),
            num_total: 0,
            num_read: 0,
            counter_reset_header: chunkenc::CounterResetHeader::UnknownCounterReset,
            has_st: false,
            st_dec: chunkenc::st::StDecoder::default(),
            t: i64::MIN,
            t_delta: 0,
            sum_leading: 0,
            sum_trailing: 0,
            cnt_leading: 0,
            cnt_trailing: 0,
            z_cnt_leading: 0,
            z_cnt_trailing: 0,
            p_buckets_leading: Vec::new(),
            p_buckets_trailing: Vec::new(),
            n_buckets_leading: Vec::new(),
            n_buckets_trailing: Vec::new(),
            current: FloatHistogram::default(),
            needs_reduce: false,
            reduced: None,
            reduced_for_num_read: 0,
            has_current: false,
            err: None,
        }
    }
}

impl FloatHistogramState {
    fn rewind(&mut self, chunk: &ChunkData) {
        let b = chunk.as_bytes();
        self.rd = chunkenc::bstream::BitReaderState::default();
        self.num_read = 0;
        self.t = i64::MIN;
        self.t_delta = 0;
        self.sum_leading = 0;
        self.sum_trailing = 0;
        self.cnt_leading = 0;
        self.cnt_trailing = 0;
        self.z_cnt_leading = 0;
        self.z_cnt_trailing = 0;
        self.p_buckets_leading.clear();
        self.p_buckets_trailing.clear();
        self.n_buckets_leading.clear();
        self.n_buckets_trailing.clear();
        self.current.schema = 0;
        self.current.zero_threshold = 0.0;
        self.current.zero_count = 0.0;
        self.current.count = 0.0;
        self.current.sum = 0.0;
        self.current.counter_reset_hint = HistogramCounterResetHint::UnknownCounterReset;
        self.current.positive_spans.clear();
        self.current.negative_spans.clear();
        self.current.positive_buckets.clear();
        self.current.negative_buckets.clear();
        self.current.custom_values.clear();
        self.needs_reduce = false;
        self.reduced = None;
        self.reduced_for_num_read = 0;
        self.has_current = false;
        self.err = None;
        self.has_st = matches!(chunk.encoding(), chunkenc::Encoding::FloatHistogramSt);
        if b.len() < HISTOGRAM_HEADER_SIZE {
            self.num_total = 0;
            self.counter_reset_header = chunkenc::CounterResetHeader::UnknownCounterReset;
            self.st_dec = chunkenc::st::StDecoder::default();
        } else if self.has_st {
            self.num_total =
                u16::from_be_bytes([b[0], b[1]]) & chunkenc::st::HISTOGRAM_ST_SAMPLE_COUNT_MASK;
            self.counter_reset_header = chunkenc::CounterResetHeader::from_header_byte(b[0]);
            let (first_st_known, first_st_change_on) = chunkenc::st::read_st_header(&b[2..]);
            self.st_dec = chunkenc::st::StDecoder {
                st: 0,
                st_diff: 0,
                first_st_change_on,
                first_st_known,
            };
        } else {
            self.num_total = u16::from_be_bytes([b[0], b[1]]);
            self.counter_reset_header = chunkenc::CounterResetHeader::from_header_byte(b[2]);
            self.st_dec = chunkenc::st::StDecoder::default();
        }
    }

    fn materialize_reduced_if_needed(&mut self) {
        if !self.needs_reduce || !self.has_current || chunkenc::is_stale_nan(self.current.sum) {
            return;
        }
        if self.reduced_for_num_read == self.num_read && self.reduced.is_some() {
            return;
        }
        let mut h = self.current.clone();
        let _ = reduce_float_resolution_wide(&mut h, chunkenc::EXPONENTIAL_SCHEMA_MAX);
        self.reduced = Some(h);
        self.reduced_for_num_read = self.num_read;
    }

    #[cold]
    #[inline(never)]
    fn decode_first_br(
        &mut self,
        br: &mut chunkenc::bstream::BitReader<'_>,
    ) -> Result<bool, TsdbChunkError> {
        let prev_t = self.t;
        let (schema, zero_threshold) = chunkenc::histogram_meta::read_histogram_chunk_layout_into(
            br,
            &mut self.current.positive_spans,
            &mut self.current.negative_spans,
            &mut self.current.custom_values,
        )?;
        if !chunkenc::histogram_model::is_known_schema(schema) {
            return Err(TsdbChunkError::UnknownSchema(schema));
        }
        let (Some(num_p), Some(num_n)) = (
            checked_count_spans(&self.current.positive_spans),
            checked_count_spans(&self.current.negative_spans),
        ) else {
            return Err(TsdbChunkError::InvalidChunk);
        };
        let Some(total_buckets) = num_p.checked_add(num_n) else {
            return Err(TsdbChunkError::InvalidChunk);
        };
        if total_buckets > br.remaining_bits() / 64 || total_buckets > 1_000_000 {
            return Err(TsdbChunkError::InvalidChunk);
        }

        self.current.schema = schema;
        self.current.zero_threshold = zero_threshold;
        self.needs_reduce = schema > chunkenc::EXPONENTIAL_SCHEMA_MAX
            && schema <= chunkenc::EXPONENTIAL_SCHEMA_MAX_RESERVED;

        self.current.positive_buckets.clear();
        self.current.positive_buckets.resize(num_p, 0.0);
        self.p_buckets_leading.clear();
        self.p_buckets_leading.resize(num_p, 0);
        self.p_buckets_trailing.clear();
        self.p_buckets_trailing.resize(num_p, 0);
        self.current.negative_buckets.clear();
        self.current.negative_buckets.resize(num_n, 0.0);
        self.n_buckets_leading.clear();
        self.n_buckets_leading.resize(num_n, 0);
        self.n_buckets_trailing.clear();
        self.n_buckets_trailing.resize(num_n, 0);

        self.t = chunkenc::varbit::read_varbit_int_strict(br)?;
        self.current.count = f64::from_bits(br.read_bits(64)?);
        self.current.zero_count = f64::from_bits(br.read_bits(64)?);
        self.current.sum = f64::from_bits(br.read_bits(64)?);

        for slot in &mut self.current.positive_buckets {
            *slot = f64::from_bits(br.read_bits(64)?);
        }
        for slot in &mut self.current.negative_buckets {
            *slot = f64::from_bits(br.read_bits(64)?);
        }
        if self.needs_reduce {
            validate_spans_for_reduce(
                &self.current.positive_spans,
                self.current.positive_buckets.len(),
            )?;
            validate_spans_for_reduce(
                &self.current.negative_spans,
                self.current.negative_buckets.len(),
            )?;
        }

        self.num_read += 1;
        self.current.counter_reset_hint =
            counter_reset_hint_from_header(self.counter_reset_header, self.num_read);
        if self.has_st {
            self.st_dec.decode(br, self.num_read, self.t, prev_t)?;
        }
        self.has_current = true;
        Ok(true)
    }

    fn decode_next_br(
        &mut self,
        br: &mut chunkenc::bstream::BitReader<'_>,
    ) -> Result<bool, TsdbChunkError> {
        if self.num_read == self.num_total {
            return Ok(false);
        }
        if self.num_read == 0 {
            return self.decode_first_br(br);
        }
        let prev_t = self.t;

        let t_dod = chunkenc::varbit::read_varbit_int_strict(br)?;
        self.t_delta = self.t_delta.wrapping_add(t_dod);
        self.t = self.t.wrapping_add(self.t_delta);

        xor_read_bits(
            br,
            &mut self.current.count,
            &mut self.cnt_leading,
            &mut self.cnt_trailing,
        )?;
        xor_read_bits(
            br,
            &mut self.current.zero_count,
            &mut self.z_cnt_leading,
            &mut self.z_cnt_trailing,
        )?;
        xor_read_bits(
            br,
            &mut self.current.sum,
            &mut self.sum_leading,
            &mut self.sum_trailing,
        )?;

        if !chunkenc::is_stale_nan(self.current.sum) {
            for i in 0..self.current.positive_buckets.len() {
                xor_read_bits(
                    br,
                    &mut self.current.positive_buckets[i],
                    &mut self.p_buckets_leading[i],
                    &mut self.p_buckets_trailing[i],
                )?;
            }
            for i in 0..self.current.negative_buckets.len() {
                xor_read_bits(
                    br,
                    &mut self.current.negative_buckets[i],
                    &mut self.n_buckets_leading[i],
                    &mut self.n_buckets_trailing[i],
                )?;
            }
        }

        self.num_read += 1;
        self.current.counter_reset_hint =
            counter_reset_hint_from_header(self.counter_reset_header, self.num_read);
        if self.has_st {
            self.st_dec.decode(br, self.num_read, self.t, prev_t)?;
        }
        self.has_current = true;
        Ok(true)
    }

    fn advance_one(&mut self, payload: &[u8]) -> bool {
        if self.err.is_some() || self.num_read == self.num_total {
            return false;
        }
        let mut br = chunkenc::bstream::BitReader::resume(payload, self.rd);
        let res = self.decode_next_br(&mut br);
        self.rd = br.state();
        match res {
            Ok(true) => {
                self.materialize_reduced_if_needed();
                true
            }
            Ok(false) => false,
            Err(e) => {
                self.err = Some(ChunkError::from(e));
                false
            }
        }
    }

    fn at_float_histogram_ref(&self) -> Option<(i64, &FloatHistogram)> {
        if !self.has_current {
            return None;
        }
        if chunkenc::is_stale_nan(self.current.sum) {
            return Some((self.t, stale_float_histogram_ref()));
        }
        if self.needs_reduce {
            return self.reduced.as_ref().map(|h| (self.t, h));
        }
        Some((self.t, &self.current))
    }
}

#[derive(Debug)]
pub struct StreamingFloatHistogramIterator {
    chunk: ChunkData,
    st: FloatHistogramState,
}

impl StreamingFloatHistogramIterator {
    pub fn new(chunk: impl Into<ChunkData>) -> Self {
        let chunk = chunk.into();
        let mut st = FloatHistogramState::default();
        st.rewind(&chunk);
        Self { chunk, st }
    }
}

impl Iterator for StreamingFloatHistogramIterator {
    fn scan(&mut self) -> ValueType {
        let payload = self
            .chunk
            .as_bytes()
            .get(HISTOGRAM_HEADER_SIZE..)
            .unwrap_or(&[]);
        if self.st.advance_one(payload) {
            ValueType::FloatHistogram
        } else {
            ValueType::None
        }
    }

    fn find_at_or_after(&mut self, time: i64) -> ValueType {
        if self.st.t > time {
            self.st.rewind(&self.chunk);
        }
        if self.st.err.is_some() {
            return ValueType::None;
        }
        if self.st.has_current && self.st.t == time {
            self.st.materialize_reduced_if_needed();
            return ValueType::FloatHistogram;
        }
        if self.st.num_read == self.st.num_total {
            return ValueType::None;
        }
        let payload = self
            .chunk
            .as_bytes()
            .get(HISTOGRAM_HEADER_SIZE..)
            .unwrap_or(&[]);
        let mut br = chunkenc::bstream::BitReader::resume(payload, self.st.rd);
        let mut found = false;
        loop {
            match self.st.decode_next_br(&mut br) {
                Ok(true) => {
                    if self.st.t >= time {
                        found = true;
                        break;
                    }
                }
                Ok(false) => break,
                Err(e) => {
                    self.st.err = Some(ChunkError::from(e));
                    break;
                }
            }
        }
        self.st.rd = br.state();
        if found {
            self.st.materialize_reduced_if_needed();
            ValueType::FloatHistogram
        } else {
            ValueType::None
        }
    }

    fn value(&self) -> SamplePair {
        if !self.st.has_current {
            return SamplePair {
                timestamp: 0,
                value: 0.0,
            };
        }
        panic!("no float value");
    }

    fn at_histogram(&mut self) -> (i64, Histogram) {
        panic!("cannot call xorIterator.AtHistogram");
    }

    fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
        let Some((t, h)) = self.st.at_float_histogram_ref() else {
            panic!("no float histogram");
        };
        (t, h.clone())
    }

    fn at_float_histogram_into(&mut self, dst: &mut FloatHistogram) -> i64 {
        let Some((t, h)) = self.st.at_float_histogram_ref() else {
            panic!("no float histogram");
        };
        super::histogram_pool::copy_float_histogram_into(h, dst);
        t
    }

    fn at_float_histogram_ref(&self) -> Option<(i64, &FloatHistogram)> {
        self.st.at_float_histogram_ref()
    }

    fn timestamp(&self) -> i64 {
        if self.st.has_current {
            self.st.t
        } else {
            0
        }
    }

    fn at_st(&self) -> i64 {
        if self.st.has_current && self.st.has_st {
            self.st.st_dec.st
        } else {
            0
        }
    }

    fn batch(&mut self, size: usize, value_type: ValueType) -> Batch {
        let mut batch = Batch {
            value_type,
            index: 0,
            ..Default::default()
        };
        if size == 0 || value_type == ValueType::None || self.st.err.is_some() {
            return batch;
        }
        assert!(
            matches!(
                value_type,
                ValueType::Float | ValueType::Histogram | ValueType::FloatHistogram
            ),
            "invalid chunk encoding {value_type:?}"
        );
        if !self.st.has_current {
            return batch;
        }
        assert!(
            value_type == ValueType::FloatHistogram,
            "chunk encoding expected to be consistent in chunk start {:?} now {:?}",
            value_type,
            ValueType::FloatHistogram
        );
        let payload = self
            .chunk
            .as_bytes()
            .get(HISTOGRAM_HEADER_SIZE..)
            .unwrap_or(&[]);
        let mut br = chunkenc::bstream::BitReader::resume(payload, self.st.rd);
        loop {
            self.st.materialize_reduced_if_needed();
            if let Some((t, h)) = self.st.at_float_histogram_ref() {
                batch.timestamps[batch.length] = t;
                batch.float_histogram_values.push(h.clone());
                batch.length += 1;
            }
            if batch.length >= size {
                break;
            }
            match self.st.decode_next_br(&mut br) {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => {
                    self.st.err = Some(ChunkError::from(e));
                    break;
                }
            }
        }
        self.st.rd = br.state();
        batch
    }

    fn batch_into(
        &mut self,
        size: usize,
        value_type: ValueType,
        batch: &mut Batch,
        pool: &mut super::histogram_pool::HistogramPool,
    ) {
        pool.recycle_lanes(batch);
        batch.reset_header(value_type);
        if size == 0 || value_type == ValueType::None || self.st.err.is_some() {
            return;
        }
        assert!(
            matches!(
                value_type,
                ValueType::Float | ValueType::Histogram | ValueType::FloatHistogram
            ),
            "invalid chunk encoding {value_type:?}"
        );
        if !self.st.has_current {
            return;
        }
        assert!(
            value_type == ValueType::FloatHistogram,
            "chunk encoding expected to be consistent in chunk start {:?} now {:?}",
            value_type,
            ValueType::FloatHistogram
        );
        let payload = self
            .chunk
            .as_bytes()
            .get(HISTOGRAM_HEADER_SIZE..)
            .unwrap_or(&[]);
        let mut br = chunkenc::bstream::BitReader::resume(payload, self.st.rd);
        loop {
            self.st.materialize_reduced_if_needed();
            if let Some((t, h)) = self.st.at_float_histogram_ref() {
                batch.timestamps[batch.length] = t;
                let mut dst = pool.get_fh();
                super::histogram_pool::copy_float_histogram_into(h, &mut dst);
                batch.float_histogram_values.push(dst);
                batch.length += 1;
            }
            if batch.length >= size {
                break;
            }
            match self.st.decode_next_br(&mut br) {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => {
                    self.st.err = Some(ChunkError::from(e));
                    break;
                }
            }
        }
        self.st.rd = br.state();
    }

    fn err(&self) -> Option<ChunkError> {
        self.st.err.clone()
    }

    fn reset_chunk(&mut self, chunk: &ChunkData) -> bool {
        if !matches!(
            chunk.encoding(),
            chunkenc::Encoding::FloatHistogram | chunkenc::Encoding::FloatHistogramSt
        ) {
            return false;
        }
        self.chunk = chunk.clone();
        self.st.rewind(&self.chunk);
        true
    }

    fn reset_chunk_owned(&mut self, chunk: &mut Option<ChunkData>) -> bool {
        let Some(c) = chunk.as_ref() else {
            return false;
        };
        if !matches!(
            c.encoding(),
            chunkenc::Encoding::FloatHistogram | chunkenc::Encoding::FloatHistogramSt
        ) {
            return false;
        }
        self.chunk = chunk.take().expect("checked Some");
        self.st.rewind(&self.chunk);
        true
    }
}

pub(crate) fn new_streaming_iterator(
    chunk: impl Into<ChunkData>,
    reuse: Option<Box<dyn Iterator>>,
) -> Box<dyn Iterator> {
    let mut chunk = Some(chunk.into());
    if let Some(mut it) = reuse {
        if it.reset_chunk_owned(&mut chunk) {
            return it;
        }
    }
    let chunk = chunk.expect("chunk unconsumed when reset_chunk_owned returned false");
    match chunk.encoding() {
        chunkenc::Encoding::Xor => Box::new(StreamingXorIterator::new(chunk)),
        chunkenc::Encoding::Xor2 => Box::new(StreamingXor2Iterator::new(chunk)),
        chunkenc::Encoding::Histogram | chunkenc::Encoding::HistogramSt => {
            Box::new(StreamingHistogramIterator::new(chunk))
        }
        chunkenc::Encoding::FloatHistogram | chunkenc::Encoding::FloatHistogramSt => {
            Box::new(StreamingFloatHistogramIterator::new(chunk))
        }
        chunkenc::Encoding::None => Box::new(ErrorIterator::new("unknown chunk encoding")),
    }
}

/// Error iterator matching Go `chunk.ErrorIterator`.
#[derive(Debug, Clone)]
pub struct ErrorIterator {
    message: String,
}

impl ErrorIterator {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl Iterator for ErrorIterator {
    fn scan(&mut self) -> ValueType {
        ValueType::None
    }
    fn find_at_or_after(&mut self, _time: i64) -> ValueType {
        ValueType::None
    }
    fn value(&self) -> SamplePair {
        panic!("no values")
    }
    fn at_histogram(&mut self) -> (i64, Histogram) {
        panic!("no integer histograms")
    }
    fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
        panic!("no float histograms")
    }
    fn timestamp(&self) -> i64 {
        panic!("no samples")
    }
    fn at_st(&self) -> i64 {
        panic!("no samples")
    }
    fn batch(&mut self, _size: usize, _value_type: ValueType) -> Batch {
        panic!("no values")
    }
    fn err(&self) -> Option<ChunkError> {
        Some(ChunkError::Iterator(self.message.clone()))
    }
}

fn decode_error(err: TsdbChunkError) -> Box<dyn Iterator> {
    Box::new(DecodedChunkIterator::error(ChunkError::from(err)))
}

fn decode_chunk(
    chunk: &chunkenc::EncodedChunk,
) -> Result<(DecodedValues, ValueType), TsdbChunkError> {
    use chunkenc::EncodedChunk as C;
    let cap = chunk.num_samples();
    match chunk {
        C::Xor(c) => {
            let mut values = Vec::with_capacity(cap);
            let mut it = c.iter();
            while let Some((timestamp, value)) = it.next_sample()? {
                values.push((timestamp, value));
            }
            Ok((DecodedValues::Float(values), ValueType::Float))
        }
        C::Xor2(c) => {
            let mut values = Vec::with_capacity(cap);
            let mut it = c.iter();
            while let Some((timestamp, value)) = it.next_sample()? {
                values.push((timestamp, value, it.at_st()));
            }
            Ok((DecodedValues::FloatSt(values), ValueType::Float))
        }
        C::Histogram(c) => {
            let mut values = Vec::with_capacity(cap);
            let mut it = c.iter();
            while let Some((timestamp, histogram)) = it.next_histogram()? {
                values.push((timestamp, 0, Box::new(histogram)));
            }
            Ok((DecodedValues::Histogram(values), ValueType::Histogram))
        }
        C::HistogramSt(c) => {
            let mut values = Vec::with_capacity(cap);
            let mut it = c.iter();
            while let Some((timestamp, histogram)) = it.next_histogram()? {
                values.push((timestamp, it.at_st(), Box::new(histogram)));
            }
            Ok((DecodedValues::Histogram(values), ValueType::Histogram))
        }
        C::FloatHistogram(c) => {
            let mut values = Vec::with_capacity(cap);
            let mut it = c.iter();
            while let Some((timestamp, histogram)) = it.next_float_histogram()? {
                values.push((timestamp, 0, Box::new(histogram)));
            }
            Ok((
                DecodedValues::FloatHistogram(values),
                ValueType::FloatHistogram,
            ))
        }
        C::FloatHistogramSt(c) => {
            let mut values = Vec::with_capacity(cap);
            let mut it = c.iter();
            while let Some((timestamp, histogram)) = it.next_float_histogram()? {
                values.push((timestamp, it.at_st(), Box::new(histogram)));
            }
            Ok((
                DecodedValues::FloatHistogram(values),
                ValueType::FloatHistogram,
            ))
        }
    }
}

pub(crate) fn decoded_iterator(chunk: &chunkenc::EncodedChunk) -> Box<dyn Iterator> {
    match decode_chunk(chunk) {
        Ok((values, value_type)) => Box::new(DecodedChunkIterator::new(values, value_type, None)),
        Err(err) => decode_error(err),
    }
}

#[allow(dead_code)]
pub(crate) fn new_decoded_iterator(chunk: &chunkenc::EncodedChunk) -> Box<dyn Iterator> {
    decoded_iterator(chunk)
}

#[cfg(test)]
#[path = "iterator_batch_tests.rs"]
mod iterator_batch_tests;

#[cfg(test)]
#[path = "w8a_histogram_tests.rs"]
mod w8a_histogram_tests;

#[cfg(test)]
#[path = "w9_rewind_tests.rs"]
mod w9_rewind_tests;

#[cfg(test)]
mod streaming_xor_tests {
    use super::*;
    use std::sync::Arc;

    const STALE_NAN: u64 = 0x7ff0_0000_0000_0002;

    fn build(samples: &[(i64, f64)]) -> Arc<chunkenc::EncodedChunk> {
        let mut c = chunkenc::XorChunk::new();
        {
            let mut app = c.appender().unwrap();
            for &(t, v) in samples {
                app.append(0, t, v).unwrap();
            }
        }
        Arc::new(chunkenc::EncodedChunk::Xor(c))
    }

    fn truncated(full: &chunkenc::EncodedChunk, len: usize) -> Arc<chunkenc::EncodedChunk> {
        Arc::new(chunkenc::EncodedChunk::Xor(chunkenc::XorChunk::from_bytes(
            full.as_bytes()[..len].to_vec(),
        )))
    }

    fn datasets() -> Vec<Vec<(i64, f64)>> {
        let mut out = vec![
            vec![],
            vec![(1000, 1.5)],
            vec![(1000, 1.5), (2000, 2.5)],
            (0..120).map(|i| (i * 15_000, i as f64)).collect(),
            (0..120)
                .map(|i| (1_700_000_000_000 + i * 1000 + (i * i) % 7, (i as f64).sin()))
                .collect(),
            vec![
                (-5_000_000_000, 1.0),
                (-4_999_999_999, 1.0),
                (-4_000_000_000, 2.0),
                (10, 3.0),
                (3_000_000_000_000, 4.0),
                (3_000_000_000_001, 4.0),
                (i64::MAX / 4, 5.0),
            ],
            vec![
                (1, f64::NAN),
                (2, f64::from_bits(STALE_NAN)),
                (3, 0.0),
                (4, f64::INFINITY),
                (5, f64::NEG_INFINITY),
                (6, -0.0),
                (7, f64::MIN_POSITIVE),
            ],
        ];
        out.push(
            (0..50)
                .map(|i| {
                    (
                        i * 10 + if i % 9 == 0 { 100_000 } else { 0 },
                        (i % 3) as f64,
                    )
                })
                .scan(i64::MIN, |last, (t, v)| {
                    let t = t.max(last.saturating_add(1));
                    *last = t;
                    Some((t, v))
                })
                .collect(),
        );
        out
    }

    fn bits(sp: SamplePair) -> (i64, u64) {
        (sp.timestamp, sp.value.to_bits())
    }

    #[test]
    fn scan_matches_xor_iterator_and_decoded() {
        for samples in datasets() {
            let chunk = build(&samples);
            let mut s = StreamingXorIterator::new(Arc::clone(&chunk));
            let mut d = decoded_iterator(&chunk);
            let mut got = Vec::new();
            while s.scan() == ValueType::Float {
                assert_eq!(d.scan(), ValueType::Float);
                assert_eq!(bits(s.value()), bits(d.value()));
                assert_eq!(s.timestamp(), d.timestamp());
                assert_eq!(s.at_st(), 0);
                got.push(bits(s.value()));
            }
            assert_eq!(d.scan(), ValueType::None);
            assert!(s.err().is_none());
            let want: Vec<_> = samples.iter().map(|&(t, v)| (t, v.to_bits())).collect();
            assert_eq!(got, want);
            assert_eq!(s.scan(), ValueType::None);
        }
    }

    #[test]
    fn find_at_or_after_matches_decoded() {
        for samples in datasets() {
            let chunk = build(&samples);
            let mut times: Vec<i64> = vec![i64::MIN, -1, 0, i64::MAX];
            for &(t, _) in &samples {
                times.extend([t - 1, t, t + 1]);
            }
            // Fresh iterator per time.
            for &t in &times {
                let mut s = StreamingXorIterator::new(Arc::clone(&chunk));
                let mut d = decoded_iterator(&chunk);
                assert_eq!(s.find_at_or_after(t), d.find_at_or_after(t), "t={t}");
                assert_eq!(s.timestamp(), d.timestamp(), "t={t}");
                assert_eq!(bits(s.value()), bits(d.value()), "t={t}");
            }
            // Same iterator, increasing then decreasing seeks, mixed with scans.
            let mut s = StreamingXorIterator::new(Arc::clone(&chunk));
            let mut d = decoded_iterator(&chunk);
            let mut seq = times.clone();
            seq.sort();
            let mut rev = seq.clone();
            rev.reverse();
            seq.extend(rev);
            for (i, &t) in seq.iter().enumerate() {
                assert_eq!(s.find_at_or_after(t), d.find_at_or_after(t), "t={t}");
                assert_eq!(s.timestamp(), d.timestamp(), "t={t}");
                assert_eq!(bits(s.value()), bits(d.value()), "t={t}");
                if i % 3 == 0 {
                    assert_eq!(s.scan(), d.scan());
                    assert_eq!(s.timestamp(), d.timestamp());
                    assert_eq!(bits(s.value()), bits(d.value()));
                }
            }
        }
    }

    #[test]
    fn batch_matches_decoded() {
        for samples in datasets() {
            let chunk = build(&samples);
            for size in [1usize, 5, BATCH_SIZE] {
                let mut s = StreamingXorIterator::new(Arc::clone(&chunk));
                let mut d = decoded_iterator(&chunk);
                loop {
                    let (vs, vd) = (s.scan(), d.scan());
                    assert_eq!(vs, vd);
                    if vs == ValueType::None {
                        break;
                    }
                    let bs = s.batch(size, vs);
                    let bd = d.batch(size, vd);
                    assert_eq!(bs.length, bd.length);
                    assert_eq!(bs.index, bd.index);
                    for i in 0..bs.length {
                        assert_eq!(bs.timestamps[i], bd.timestamps[i]);
                        assert_eq!(bs.values[i].to_bits(), bd.values[i].to_bits());
                    }
                    assert_eq!(s.timestamp(), d.timestamp());
                }
            }
        }
        let mut s = StreamingXorIterator::new(build(&[(1, 1.0)]));
        assert_eq!(s.batch(0, ValueType::Float).length, 0);
        assert_eq!(s.batch(4, ValueType::None).length, 0);
        assert_eq!(s.batch(4, ValueType::Float).length, 0);
    }

    #[test]
    fn decoded_integer_histogram_at_float_histogram_into_sums_in_f64() {
        let h = Histogram {
            schema: 0,
            count: 3,
            sum: 6.0,
            positive_spans: vec![chunkenc::HistogramSpan {
                offset: 0,
                length: 3,
            }],
            positive_buckets: vec![1i64 << 53, 1, 1],
            ..Default::default()
        };
        let chunk_values = DecodedValues::Histogram(vec![(1_000, 0, Box::new(h))]);
        let mut it = DecodedChunkIterator::new(chunk_values, ValueType::Histogram, None);
        assert_eq!(it.scan(), ValueType::Histogram);

        let mut dst = FloatHistogram {
            positive_buckets: vec![f64::NAN; 4],
            ..Default::default()
        };
        assert_eq!(it.at_float_histogram_into(&mut dst), 1_000);
        let want = [1i64 << 53, 1i64 << 53, 1i64 << 53];
        assert_eq!(
            dst.positive_buckets
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>(),
            want.iter()
                .map(|&v| (v as f64).to_bits())
                .collect::<Vec<_>>()
        );
        assert_eq!(dst.count.to_bits(), 3.0f64.to_bits());
        assert_eq!(dst.sum.to_bits(), 6.0f64.to_bits());

        // AtFloatHistogram(nil) on an integer histogram accumulates in int64,
        // so it differs above 2^53; AtFloatHistogram(fh != nil) must not.
        let (_, nil) = it.at_float_histogram();
        assert_eq!(
            nil.positive_buckets
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>(),
            [
                (1i64 << 53) as f64,
                (1i64 << 53) as f64,
                ((1i64 << 53) + 2) as f64
            ]
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>()
        );
    }

    #[test]
    fn truncated_chunks_match_tsdb_iterator_error_behaviour() {
        for samples in datasets() {
            let full = build(&samples);
            let len = full.as_bytes().len();
            for cut in 0..len {
                let chunk = truncated(&full, cut);
                let chunkenc::EncodedChunk::Xor(x) = &*chunk else {
                    unreachable!()
                };
                let mut want = Vec::new();
                let mut want_err = None;
                let mut it = x.iter();
                loop {
                    match it.next_sample() {
                        Ok(Some((t, v))) => want.push((t, v.to_bits())),
                        Ok(None) => break,
                        Err(e) => {
                            want_err = Some(ChunkError::from(e));
                            break;
                        }
                    }
                }
                let mut s = StreamingXorIterator::new(Arc::clone(&chunk));
                let mut got = Vec::new();
                while s.scan() == ValueType::Float {
                    got.push(bits(s.value()));
                }
                assert_eq!(got, want, "cut={cut}");
                assert_eq!(s.err(), want_err, "cut={cut}");

                // Mimir's chunk iterator wrapper rewinds to a fresh iterator
                // when the current timestamp is past the seek target; otherwise
                // Go's xorIterator.Seek returns ValNone if an error was latched.
                let mut reference = x.iter();
                let mut ref_errored = false;
                loop {
                    match reference.next_sample() {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(_) => {
                            ref_errored = true;
                            break;
                        }
                    }
                }
                let want_seek = if reference.at().0 > 0 {
                    let mut fresh = x.iter();
                    matches!(fresh.seek(0), Ok(Some(_)))
                } else if ref_errored {
                    false
                } else {
                    matches!(reference.seek(0), Ok(Some(_)))
                };
                assert_eq!(
                    s.find_at_or_after(0) != ValueType::None,
                    want_seek,
                    "cut={cut}"
                );
            }
        }
    }

    #[test]
    fn not_set_and_wrapper_use_streaming_iterator() {
        use crate::chunk::PrometheusXorChunk;
        let mut c = PrometheusXorChunk::new();
        assert!(c.new_iterator(None).err().is_some());
        for i in 0..120 {
            c.add(SamplePair {
                timestamp: i * 1000,
                value: i as f64,
            })
            .unwrap();
        }
        let mut it = c.new_iterator(None);
        let mut n = 0;
        while it.scan() == ValueType::Float {
            assert_eq!(it.value().timestamp, n * 1000);
            n += 1;
        }
        assert_eq!(n, 120);
        assert!(it.err().is_none());
    }

    #[test]
    fn fill_float_samples_matches_scan() {
        for samples in datasets() {
            let chunk = build(&samples);
            for cap in [1usize, 3, 12, 500] {
                for stop in [i64::MIN, 15_000 * 5, i64::MAX] {
                    let mut a = StreamingXorIterator::new(Arc::clone(&chunk));
                    let mut want = Vec::new();
                    while a.scan() == ValueType::Float {
                        let v = a.value();
                        want.push((v.timestamp, v.value.to_bits()));
                        if v.timestamp >= stop && want.len() % cap == 0 {
                            break;
                        }
                    }
                    let mut b = StreamingXorIterator::new(Arc::clone(&chunk));
                    let mut got = Vec::new();
                    let mut dst = vec![(0i64, 0f64); cap];
                    loop {
                        let n = b.fill_float_samples(&mut dst, stop);
                        if n == 0 {
                            break;
                        }
                        got.extend(dst[..n].iter().map(|&(t, v)| (t, v.to_bits())));
                        if n < cap || dst[n - 1].0 >= stop {
                            break;
                        }
                    }
                    assert!(got.len() <= samples.len());
                    for (g, s) in got.iter().zip(samples.iter()) {
                        assert_eq!(*g, (s.0, s.1.to_bits()));
                    }
                    if stop == i64::MAX {
                        assert_eq!(got.len(), samples.len(), "cap={cap}");
                        assert!(b.err().is_none());
                    }
                    let _ = want;
                }
            }
        }
    }

    #[test]
    fn fill_float_samples_truncated_sets_error() {
        let full = build(
            &(0..50)
                .map(|i| (i * 1000, i as f64 * 1.1))
                .collect::<Vec<_>>(),
        );
        // Cut inside the second sample's timestamp delta. Go decodes the
        // first sample and reports an EOF on the truncated tail.
        let cut = truncated(&full, 11);
        let mut it = StreamingXorIterator::new(cut);
        let mut dst = [(0i64, 0f64); 64];
        let n = it.fill_float_samples(&mut dst, i64::MAX);
        assert_eq!(n, 1);
        assert!(it.err().is_some());
    }

    #[test]
    fn decode_run_long_chunks_match_scan_state() {
        fn xorshift(state: &mut u64) -> u64 {
            let mut x = *state;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            *state = x;
            x
        }

        let mut seed = 0x4d59_5df4_d0f3_3173u64;
        let mut samples: Vec<(i64, f64)> = Vec::with_capacity(2_000);
        let mut t = 1_700_000_000_000i64;
        let mut delta = 1_000i64;
        let dods = [
            0,
            1_000,
            -1_000,
            100_000,
            -100_000,
            1_000_000,
            -1_000_000,
            1i64 << 30,
            -(1i64 << 30),
        ];
        for i in 0..2_000 {
            if i == 1 {
                t = t.wrapping_add(delta);
            } else if i >= 2 {
                delta = delta.wrapping_add(dods[(i / 2) % dods.len()]);
                t = t.wrapping_add(delta);
            }
            let value = match i % 29 {
                0 => f64::NAN,
                1 => f64::from_bits(STALE_NAN),
                2 => f64::INFINITY,
                3 => f64::NEG_INFINITY,
                4 => -0.0,
                5 if i > 0 => samples[i - 1].1,
                _ => f64::from_bits(xorshift(&mut seed)),
            };
            samples.push((t, value));
        }
        let chunk = build(&samples);
        let chunk_data = ChunkData::from(Arc::clone(&chunk));
        let data = xor_data(&chunk_data);

        for cap in [1usize, 2, 3, 4, 8, 12, 64, 4096] {
            let mut got = StreamingXorIterator::new(Arc::clone(&chunk));
            let mut want = StreamingXorIterator::new(Arc::clone(&chunk));
            assert_eq!(got.st.state(), want.st.state(), "cap={cap}");

            // decode_run is the interior path after the first two samples.
            for _ in 0..2 {
                let (g, w) = (got.scan(), want.scan());
                assert_eq!(g, w, "cap={cap}");
                assert_eq!(got.st.state(), want.st.state(), "cap={cap}");
            }

            loop {
                let mut got_values = Vec::new();
                let mut want_values = Vec::new();
                let before = got.st.num_read;
                let got_stop = got.st.decode_run(data, |t, v| {
                    got_values.push((t, v));
                    got_values.len() == cap
                });
                for _ in 0..cap {
                    if want.scan() != ValueType::Float {
                        break;
                    }
                    let sp = want.value();
                    want_values.push((sp.timestamp, sp.value.to_bits()));
                }
                assert_eq!(got_values, want_values, "cap={cap}");
                assert_eq!(got.st.state(), want.st.state(), "cap={cap}");
                let done = want.st.num_read == want.st.num_total;
                if got_stop || done || got.st.num_read == before {
                    break;
                }
            }
            assert_eq!(got.st.state(), want.st.state(), "final cap={cap}");
            assert!(got.err().is_none(), "cap={cap}: {:?}", got.err());
        }
    }

    #[test]
    fn decode_run_truncated_cuts_match_tsdb_reference() {
        let long = (0..2_000)
            .map(|i| {
                (
                    1_700_000_000_000 + i * 1_000 + (i * i) % 11,
                    if i % 17 == 0 {
                        f64::from_bits(STALE_NAN)
                    } else {
                        (i as f64 * 0.25).sin()
                    },
                )
            })
            .collect::<Vec<_>>();
        let mut sets = datasets();
        sets.push(long);
        for (set_idx, samples) in sets.iter().enumerate() {
            let full = build(samples);
            for cut in 0..full.as_bytes().len() {
                let chunk = truncated(&full, cut);
                let chunkenc::EncodedChunk::Xor(x) = &*chunk else {
                    unreachable!()
                };

                for cap in [1usize, 3, 12, 500] {
                    let mut reference = x.iter();
                    let mut want_values = Vec::new();
                    let mut want_err = None;
                    loop {
                        match reference.next_sample() {
                            Ok(Some((t, v))) => want_values.push((t, v.to_bits())),
                            Ok(None) => break,
                            Err(e) => {
                                want_err = Some(ChunkError::from(e));
                                break;
                            }
                        }
                    }

                    let mut scan_it = StreamingXorIterator::new(Arc::clone(&chunk));
                    let mut scan_values = Vec::new();
                    while scan_it.scan() == ValueType::Float {
                        let sp = scan_it.value();
                        scan_values.push((sp.timestamp, sp.value.to_bits()));
                    }
                    assert_eq!(scan_values, want_values, "scan set={set_idx} cut={cut}");
                    assert_eq!(scan_it.err(), want_err, "scan set={set_idx} cut={cut}");

                    let mut got_it = StreamingXorIterator::new(Arc::clone(&chunk));
                    let mut got_values = Vec::new();
                    let mut dst = vec![(0i64, 0f64); cap];
                    loop {
                        let before = got_it.st.num_read;
                        let n = got_it.fill_float_samples(&mut dst, i64::MAX);
                        got_values.extend(dst[..n].iter().map(|&(t, v)| (t, v.to_bits())));
                        if n == 0 || got_it.st.num_read == before {
                            break;
                        }
                    }
                    assert_eq!(
                        got_values, want_values,
                        "fill set={set_idx} cut={cut} cap={cap}"
                    );
                    assert_eq!(
                        got_it.err(),
                        want_err,
                        "fill set={set_idx} cut={cut} cap={cap}"
                    );
                    assert_eq!(
                        got_it.timestamp(),
                        scan_it.timestamp(),
                        "fill set={set_idx} cut={cut} cap={cap}"
                    );

                    let mut got_it = StreamingXorIterator::new(Arc::clone(&chunk));
                    let mut got_values = Vec::new();
                    let mut first = true;
                    let mut skip = 0;
                    loop {
                        if first {
                            if got_it.scan() != ValueType::Float {
                                break;
                            }
                            first = false;
                        }
                        let b = got_it.batch(BATCH_SIZE, ValueType::Float);
                        for i in skip..b.length {
                            got_values.push((b.timestamps[i], b.values[i].to_bits()));
                        }
                        if b.length < BATCH_SIZE {
                            break;
                        }
                        // batch() returns the current sample first; skip it after
                        // the first full batch because it is already recorded.
                        skip = 1;
                    }
                    assert_eq!(
                        got_values, want_values,
                        "batch set={set_idx} cut={cut} cap={cap}"
                    );
                    assert_eq!(
                        got_it.err(),
                        want_err,
                        "batch set={set_idx} cut={cut} cap={cap}"
                    );
                    assert_eq!(
                        got_it.timestamp(),
                        scan_it.timestamp(),
                        "batch set={set_idx} cut={cut} cap={cap}"
                    );
                }
            }
        }
    }

    #[test]
    fn decode_run_random_payloads_match_scan() {
        let mut seed = 0x243f_6a88_85a3_08d3u64;
        let mut xorshift = || {
            let mut x = seed;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            seed = x;
            x
        };
        for case_idx in 0..2_000 {
            let len = (xorshift() % 513) as usize;
            let mut bytes = vec![0u8; len];
            for byte in &mut bytes {
                *byte = xorshift() as u8;
            }
            if len >= 2 {
                let count = if case_idx % 2 == 0 {
                    xorshift() as u16
                } else {
                    u16::MAX
                };
                bytes[..2].copy_from_slice(&count.to_be_bytes());
            }
            let chunk = Arc::new(chunkenc::EncodedChunk::Xor(chunkenc::XorChunk::from_bytes(
                bytes,
            )));
            let chunk_data = ChunkData::from(Arc::clone(&chunk));
            let data = xor_data(&chunk_data);

            let mut want = StreamingXorIterator::new(Arc::clone(&chunk));
            let mut want_values = Vec::new();
            while want.scan() == ValueType::Float {
                let sp = want.value();
                want_values.push((sp.timestamp, sp.value.to_bits()));
            }

            let mut got = StreamingXorIterator::new(Arc::clone(&chunk));
            let mut got_values = Vec::new();
            while got.st.num_read < 2 && got.st.err.is_none() {
                if !got.st.advance_with_data(data) {
                    break;
                }
                got_values.push((got.st.t, got.st.val.to_bits()));
            }
            while got.st.err.is_none() && got.st.num_read < got.st.num_total {
                let before = got.st.num_read;
                got.st.decode_run(data, |t, v| {
                    got_values.push((t, v));
                    false
                });
                if got.st.num_read == before {
                    break;
                }
            }
            assert_eq!(got_values, want_values, "case={case_idx} len={len}");
            assert_eq!(got.st.state(), want.st.state(), "case={case_idx} len={len}");
        }
    }

    #[test]
    fn new_from_encoding_id_and_bytes_roundtrip() {
        use crate::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
        let chunk = build(&[(1, 1.0), (2, 2.0)]);
        let c = new_from_encoding_id_and_bytes(4, chunk.as_bytes()).unwrap();
        assert_eq!(c.len(), 2);
        assert_eq!(c.as_bytes(), chunk.as_bytes());
        assert_eq!(
            new_from_encoding_id_and_bytes(99, &[])
                .unwrap_err()
                .to_string(),
            "unknown chunk encoding: 99"
        );
    }

    fn build_xor2(samples: &[(i64, i64, f64)]) -> Arc<chunkenc::EncodedChunk> {
        let mut c = chunkenc::Xor2Chunk::new();
        {
            let mut app = c.appender().unwrap();
            for &(st, t, v) in samples {
                app.append(st, t, v).unwrap();
            }
        }
        Arc::new(chunkenc::EncodedChunk::Xor2(c))
    }

    fn sample_int_hist(i: i64, schema: i32, stale: bool) -> Histogram {
        if stale {
            return Histogram {
                schema,
                sum: chunkenc::stale_nan(),
                ..Default::default()
            };
        }
        if schema == chunkenc::CUSTOM_BUCKETS_SCHEMA {
            return Histogram {
                schema,
                count: (i as u64 + 1) * 5,
                sum: (i as f64 + 1.0) * 12.5,
                positive_spans: vec![chunkenc::HistogramSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_buckets: vec![i + 1, 2, 1],
                custom_values: vec![0.1, 0.5, 1.0],
                ..Default::default()
            };
        }
        Histogram {
            schema,
            zero_threshold: 0.001,
            zero_count: (i as u64 + 1) * 2,
            count: (i as u64 + 1) * 10,
            sum: (i as f64 + 1.0) * 42.25,
            positive_spans: vec![chunkenc::HistogramSpan {
                offset: 0,
                length: 3,
            }],
            positive_buckets: vec![i + 2, 1, 3],
            negative_spans: vec![chunkenc::HistogramSpan {
                offset: 0,
                length: 2,
            }],
            negative_buckets: vec![i + 1, 0],
            ..Default::default()
        }
    }

    fn sample_float_hist(i: i64, schema: i32, stale: bool) -> FloatHistogram {
        if stale {
            return FloatHistogram {
                schema,
                sum: chunkenc::stale_nan(),
                ..Default::default()
            };
        }
        if schema == chunkenc::CUSTOM_BUCKETS_SCHEMA {
            return FloatHistogram {
                schema,
                count: (i as f64 + 1.0) * 5.5,
                sum: (i as f64 + 1.0) * 12.75,
                positive_spans: vec![chunkenc::HistogramSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_buckets: vec![(i as f64) + 1.5, 2.25, 1.75],
                custom_values: vec![0.1, 0.5, 1.0],
                ..Default::default()
            };
        }
        FloatHistogram {
            schema,
            zero_threshold: 0.001,
            zero_count: (i as f64 + 1.0) * 2.5,
            count: (i as f64 + 1.0) * 10.5,
            sum: (i as f64 + 1.0) * 42.125,
            positive_spans: vec![chunkenc::HistogramSpan {
                offset: 0,
                length: 3,
            }],
            positive_buckets: vec![(i as f64) + 2.5, 1.25, 3.0],
            negative_spans: vec![chunkenc::HistogramSpan {
                offset: 0,
                length: 2,
            }],
            negative_buckets: vec![(i as f64) + 1.0, 0.5],
            ..Default::default()
        }
    }

    fn build_hist_chunk(
        samples: &[(i64, Histogram)],
        cr: chunkenc::CounterResetHeader,
    ) -> Arc<chunkenc::EncodedChunk> {
        let mut c = chunkenc::HistogramChunk::new();
        {
            let mut app = c.appender().unwrap();
            for (t, h) in samples {
                app.append_histogram(None, 0, *t, h, true).unwrap();
            }
            app.set_counter_reset_header(cr);
        }
        Arc::new(chunkenc::EncodedChunk::Histogram(c))
    }

    fn build_hist_st_chunk(
        samples: &[(i64, i64, Histogram)],
        cr: chunkenc::CounterResetHeader,
    ) -> Arc<chunkenc::EncodedChunk> {
        let mut c = chunkenc::HistogramStChunk::new();
        {
            let mut app = c.appender().unwrap();
            for (st, t, h) in samples {
                app.append_histogram(None, *st, *t, h, true).unwrap();
            }
            app.set_counter_reset_header(cr);
        }
        Arc::new(chunkenc::EncodedChunk::HistogramSt(c))
    }

    fn build_fhist_chunk(
        samples: &[(i64, FloatHistogram)],
        cr: chunkenc::CounterResetHeader,
    ) -> Arc<chunkenc::EncodedChunk> {
        let mut c = chunkenc::FloatHistogramChunk::new();
        {
            let mut app = c.appender().unwrap();
            for (t, h) in samples {
                app.append_float_histogram(None, 0, *t, h, true).unwrap();
            }
            app.set_counter_reset_header(cr);
        }
        Arc::new(chunkenc::EncodedChunk::FloatHistogram(c))
    }

    fn build_fhist_st_chunk(
        samples: &[(i64, i64, FloatHistogram)],
        cr: chunkenc::CounterResetHeader,
    ) -> Arc<chunkenc::EncodedChunk> {
        let mut c = chunkenc::FloatHistogramStChunk::new();
        {
            let mut app = c.appender().unwrap();
            for (st, t, h) in samples {
                app.append_float_histogram(None, *st, *t, h, true).unwrap();
            }
            app.set_counter_reset_header(cr);
        }
        Arc::new(chunkenc::EncodedChunk::FloatHistogramSt(c))
    }

    #[derive(Debug, PartialEq, Eq)]
    struct HistBits {
        hint: i32,
        schema: i32,
        zt: u64,
        zc: u64,
        cnt: u64,
        sum: u64,
        ps: Vec<(i32, u32)>,
        ns: Vec<(i32, u32)>,
        pb: Vec<i64>,
        nb: Vec<i64>,
        cv: Vec<u64>,
    }

    fn hist_bits(h: &Histogram) -> HistBits {
        HistBits {
            hint: h.counter_reset_hint as i32,
            schema: h.schema,
            zt: h.zero_threshold.to_bits(),
            zc: h.zero_count,
            cnt: h.count,
            sum: h.sum.to_bits(),
            ps: h
                .positive_spans
                .iter()
                .map(|s| (s.offset, s.length))
                .collect(),
            ns: h
                .negative_spans
                .iter()
                .map(|s| (s.offset, s.length))
                .collect(),
            pb: h.positive_buckets.clone(),
            nb: h.negative_buckets.clone(),
            cv: h.custom_values.iter().map(|v| v.to_bits()).collect(),
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct FHistBits {
        hint: i32,
        schema: i32,
        zt: u64,
        zc: u64,
        cnt: u64,
        sum: u64,
        ps: Vec<(i32, u32)>,
        ns: Vec<(i32, u32)>,
        pb: Vec<u64>,
        nb: Vec<u64>,
        cv: Vec<u64>,
    }

    fn fhist_bits(h: &FloatHistogram) -> FHistBits {
        FHistBits {
            hint: h.counter_reset_hint as i32,
            schema: h.schema,
            zt: h.zero_threshold.to_bits(),
            zc: h.zero_count.to_bits(),
            cnt: h.count.to_bits(),
            sum: h.sum.to_bits(),
            ps: h
                .positive_spans
                .iter()
                .map(|s| (s.offset, s.length))
                .collect(),
            ns: h
                .negative_spans
                .iter()
                .map(|s| (s.offset, s.length))
                .collect(),
            pb: h.positive_buckets.iter().map(|v| v.to_bits()).collect(),
            nb: h.negative_buckets.iter().map(|v| v.to_bits()).collect(),
            cv: h.custom_values.iter().map(|v| v.to_bits()).collect(),
        }
    }

    #[test]
    fn streaming_xor2_matches_decoded_across_scan_seek_batch_fill_and_truncation() {
        let datasets: Vec<Vec<(i64, i64, f64)>> = vec![
            vec![],
            vec![(0, 1000, 1.5)],
            vec![(500, 1000, 1.5), (500, 2000, 2.5)],
            vec![
                (500, 1000, 1.5),
                (1500, 2000, 2.5),
                (1500, 3000, f64::from_bits(STALE_NAN)),
                (2500, 4000, 4.5),
            ],
            (0..120)
                .map(|i| {
                    let st = if i < 20 {
                        1_700_000_000_000
                    } else {
                        1_700_000_000_000 + (i / 15) * 10_000
                    };
                    let t = 1_700_000_000_000 + i * 15_000 + if i % 11 == 0 { 5000 } else { 0 };
                    let v = if i % 17 == 5 {
                        f64::from_bits(STALE_NAN)
                    } else {
                        (i as f64) * 1.375
                    };
                    (st, t, v)
                })
                .collect(),
        ];

        for samples in &datasets {
            let chunk = build_xor2(samples);
            let mut dec = new_decoded_iterator(&chunk);
            let mut strm = new_streaming_iterator(Arc::clone(&chunk), None);

            loop {
                let dv = dec.scan();
                let sv = strm.scan();
                assert_eq!(sv, dv);
                if dv == ValueType::None {
                    break;
                }
                assert_eq!(strm.value().timestamp, dec.value().timestamp);
                assert_eq!(strm.value().value.to_bits(), dec.value().value.to_bits());
                assert_eq!(strm.at_st(), dec.at_st());
            }
            assert_eq!(strm.err(), dec.err());

            // Seek forward, exact, backward (rewind), and past EOF.
            let mut dec = new_decoded_iterator(&chunk);
            let mut strm = new_streaming_iterator(Arc::clone(&chunk), None);
            let mut seek_targets = vec![i64::MIN, 0, i64::MAX];
            if !samples.is_empty() {
                seek_targets.push(samples[samples.len() / 2].1);
                seek_targets.push(samples[0].1);
                seek_targets.push(samples[samples.len() - 1].1);
                seek_targets.push(samples[samples.len() - 1].1 + 1);
                seek_targets.push(samples[0].1 - 1);
            }
            for t in seek_targets {
                let dv = dec.find_at_or_after(t);
                let sv = strm.find_at_or_after(t);
                assert_eq!(sv, dv, "seek t={t}");
                if dv == ValueType::Float {
                    assert_eq!(strm.value().timestamp, dec.value().timestamp);
                    assert_eq!(strm.value().value.to_bits(), dec.value().value.to_bits());
                    assert_eq!(strm.at_st(), dec.at_st());
                }
            }

            // fill_float_samples parity
            let mut strm = new_streaming_iterator(Arc::clone(&chunk), None);
            let mut got = Vec::new();
            let mut buf = [(0i64, 0f64); 7];
            loop {
                let n = strm.fill_float_samples(&mut buf, i64::MAX);
                if n == 0 {
                    break;
                }
                for &(t, v) in &buf[..n] {
                    got.push((t, v.to_bits()));
                }
            }
            let want: Vec<(i64, u64)> = samples.iter().map(|&(_, t, v)| (t, v.to_bits())).collect();
            assert_eq!(got, want);
            assert!(strm.err().is_none());

            // fill_float_samples stop_after_t boundary check (both exact and strictly between samples).
            if samples.len() >= 4 {
                let mut strm = new_streaming_iterator(Arc::clone(&chunk), None);
                let mut buf = [(0i64, 0f64); 16];
                let exact_stop = samples[1].1;
                let n1 = strm.fill_float_samples(&mut buf, exact_stop);
                assert_eq!(n1, 2);
                assert_eq!(buf[0].0, samples[0].1);
                assert_eq!(buf[1].0, exact_stop);
                // Resuming must start at samples[2] without skipping it.
                let between_stop = samples[2].1.saturating_add(1);
                let n2 = strm.fill_float_samples(&mut buf, between_stop);
                assert_eq!(n2, 2);
                assert_eq!(buf[0].0, samples[2].1);
                assert_eq!(buf[1].0, samples[3].1);
            }

            // batch parity
            let mut dec = new_decoded_iterator(&chunk);
            let mut strm = new_streaming_iterator(Arc::clone(&chunk), None);
            let dv = dec.scan();
            let sv = strm.scan();
            assert_eq!(sv, dv);
            if dv == ValueType::Float {
                let db = dec.batch(BATCH_SIZE, ValueType::Float);
                let sb = strm.batch(BATCH_SIZE, ValueType::Float);
                assert_eq!(sb.length, db.length);
                assert_eq!(&sb.timestamps[..sb.length], &db.timestamps[..db.length]);
                for i in 0..sb.length {
                    assert_eq!(sb.values[i].to_bits(), db.values[i].to_bits());
                }
            }
        }

        // Byte-by-byte truncation parity.
        let full = build_xor2(
            &(0..25)
                .map(|i| (1000 + i * 10, 2000 + i * 1000, i as f64 * 0.5))
                .collect::<Vec<_>>(),
        );
        let raw = full.as_bytes();
        for cut in 0..raw.len() {
            let trunc = Arc::new(chunkenc::EncodedChunk::Xor2(
                chunkenc::Xor2Chunk::from_bytes(raw[..cut].to_vec()),
            ));
            let mut dec = new_decoded_iterator(&trunc);
            let mut strm = new_streaming_iterator(Arc::clone(&trunc), None);
            while strm.scan() == ValueType::Float {}
            while dec.scan() == ValueType::Float {}
            assert_eq!(strm.err().is_some(), dec.err().is_some(), "xor2 cut={cut}");
        }
    }

    #[test]
    fn streaming_histograms_match_decoded_bit_for_bit_across_all_4_variants() {
        let headers = [
            chunkenc::CounterResetHeader::UnknownCounterReset,
            chunkenc::CounterResetHeader::CounterReset,
            chunkenc::CounterResetHeader::NotCounterReset,
            chunkenc::CounterResetHeader::GaugeType,
        ];
        let schemas = [-2, 0, 3, 8, 9, 40, chunkenc::CUSTOM_BUCKETS_SCHEMA];

        let mut chunks: Vec<Arc<chunkenc::EncodedChunk>> = vec![
            build_hist_chunk(&[], chunkenc::CounterResetHeader::UnknownCounterReset),
            build_hist_st_chunk(&[], chunkenc::CounterResetHeader::UnknownCounterReset),
            build_fhist_chunk(&[], chunkenc::CounterResetHeader::UnknownCounterReset),
            build_fhist_st_chunk(&[], chunkenc::CounterResetHeader::UnknownCounterReset),
        ];

        for &cr in &headers {
            for &schema in &schemas {
                let int_samples: Vec<(i64, Histogram)> = (0..20)
                    .map(|i| (10_000 + i * 15_000, sample_int_hist(i, schema, i == 19)))
                    .collect();
                chunks.push(build_hist_chunk(&int_samples, cr));

                let int_st_samples: Vec<(i64, i64, Histogram)> = (0..20)
                    .map(|i| {
                        let st = if i < 5 { 5_000 } else { 5_000 + (i / 5) * 1000 };
                        (st, 10_000 + i * 15_000, sample_int_hist(i, schema, i == 19))
                    })
                    .collect();
                chunks.push(build_hist_st_chunk(&int_st_samples, cr));

                let float_samples: Vec<(i64, FloatHistogram)> = (0..20)
                    .map(|i| (10_000 + i * 15_000, sample_float_hist(i, schema, i == 19)))
                    .collect();
                chunks.push(build_fhist_chunk(&float_samples, cr));

                let float_st_samples: Vec<(i64, i64, FloatHistogram)> = (0..20)
                    .map(|i| {
                        let st = if i < 5 { 5_000 } else { 5_000 + (i / 5) * 1000 };
                        (
                            st,
                            10_000 + i * 15_000,
                            sample_float_hist(i, schema, i == 19),
                        )
                    })
                    .collect();
                chunks.push(build_fhist_st_chunk(&float_st_samples, cr));
            }
        }

        let mut reuse_iter: Option<Box<dyn Iterator>> = None;
        for chunk in &chunks {
            // Exercise both fresh and reused iterator paths!
            for pass in 0..2 {
                let mut dec = new_decoded_iterator(chunk);
                let mut strm = if pass == 0 {
                    new_streaming_iterator(Arc::clone(chunk), None)
                } else {
                    new_streaming_iterator(Arc::clone(chunk), reuse_iter.take())
                };
                let mut timestamps = Vec::new();
                loop {
                    let dv = dec.scan();
                    let sv = strm.scan();
                    assert_eq!(sv, dv);
                    if dv == ValueType::None {
                        break;
                    }
                    assert_eq!(strm.timestamp(), dec.timestamp());
                    assert_eq!(strm.at_st(), dec.at_st());
                    timestamps.push(strm.timestamp());
                    match dv {
                        ValueType::Histogram => {
                            let (dt, dh) = dec.at_histogram();
                            let (st_ref, sh_ref) = strm.at_histogram_ref().expect("ref");
                            assert_eq!(st_ref, dt);
                            assert_eq!(hist_bits(sh_ref), hist_bits(&dh));
                            let (st_fh, sfh) = strm.at_float_histogram();
                            let (dt_fh, dfh) = dec.at_float_histogram();
                            assert_eq!(st_fh, dt_fh);
                            assert_eq!(fhist_bits(&sfh), fhist_bits(&dfh));
                        }
                        ValueType::FloatHistogram => {
                            let (dt, dh) = dec.at_float_histogram();
                            let (st_ref, sh_ref) = strm.at_float_histogram_ref().expect("ref");
                            assert_eq!(st_ref, dt);
                            assert_eq!(fhist_bits(sh_ref), fhist_bits(&dh));
                        }
                        _ => unreachable!(),
                    }
                }
                assert_eq!(strm.err(), dec.err());

                // Seek forward, exact, backward (rewind), and past EOF.
                let mut dec = new_decoded_iterator(chunk);
                let mut strm = new_streaming_iterator(Arc::clone(chunk), Some(strm));
                let targets = if timestamps.is_empty() {
                    vec![0, 100]
                } else {
                    vec![
                        timestamps[timestamps.len() / 2],
                        timestamps[0],
                        timestamps[timestamps.len() - 1],
                        timestamps[timestamps.len() - 1] + 1,
                        timestamps[0] - 1,
                    ]
                };
                for t in targets {
                    let dv = dec.find_at_or_after(t);
                    let sv = strm.find_at_or_after(t);
                    assert_eq!(sv, dv);
                    assert_eq!(strm.at_st(), dec.at_st());
                    if dv == ValueType::Histogram {
                        assert_eq!(
                            hist_bits(&strm.at_histogram().1),
                            hist_bits(&dec.at_histogram().1)
                        );
                    } else if dv == ValueType::FloatHistogram {
                        assert_eq!(
                            fhist_bits(&strm.at_float_histogram().1),
                            fhist_bits(&dec.at_float_histogram().1)
                        );
                    }
                }

                // Batch parity.
                let mut dec = new_decoded_iterator(chunk);
                let mut strm = new_streaming_iterator(Arc::clone(chunk), Some(strm));
                let dv = dec.scan();
                let sv = strm.scan();
                assert_eq!(sv, dv);
                if dv != ValueType::None {
                    let db = dec.batch(5, dv);
                    let sb = strm.batch(5, sv);
                    assert_eq!(sb.length, db.length);
                    assert_eq!(&sb.timestamps[..sb.length], &db.timestamps[..db.length]);
                    assert_eq!(sb.histogram_values.len(), db.histogram_values.len());
                    for (a, b) in sb.histogram_values.iter().zip(db.histogram_values.iter()) {
                        assert_eq!(hist_bits(a), hist_bits(b));
                    }
                    assert_eq!(
                        sb.float_histogram_values.len(),
                        db.float_histogram_values.len()
                    );
                    for (a, b) in sb
                        .float_histogram_values
                        .iter()
                        .zip(db.float_histogram_values.iter())
                    {
                        assert_eq!(fhist_bits(a), fhist_bits(b));
                    }
                }
                if pass == 1 {
                    reuse_iter = Some(strm);
                }
            }
        }

        // Byte-by-byte truncation parity for all 4 histogram chunk encodings.
        let full_h = build_hist_chunk(
            &(0..10)
                .map(|i| (10_000 + i * 1000, sample_int_hist(i, 0, false)))
                .collect::<Vec<_>>(),
            chunkenc::CounterResetHeader::NotCounterReset,
        );
        let full_hst = build_hist_st_chunk(
            &(0..10)
                .map(|i| {
                    (
                        5_000 + i * 10,
                        10_000 + i * 1000,
                        sample_int_hist(i, 0, false),
                    )
                })
                .collect::<Vec<_>>(),
            chunkenc::CounterResetHeader::NotCounterReset,
        );
        let full_fh = build_fhist_chunk(
            &(0..10)
                .map(|i| (10_000 + i * 1000, sample_float_hist(i, 0, false)))
                .collect::<Vec<_>>(),
            chunkenc::CounterResetHeader::NotCounterReset,
        );
        let full_fhst = build_fhist_st_chunk(
            &(0..10)
                .map(|i| {
                    (
                        5_000 + i * 10,
                        10_000 + i * 1000,
                        sample_float_hist(i, 0, false),
                    )
                })
                .collect::<Vec<_>>(),
            chunkenc::CounterResetHeader::NotCounterReset,
        );
        for (kind, full) in [
            ("h", full_h),
            ("hst", full_hst),
            ("fh", full_fh),
            ("fhst", full_fhst),
        ] {
            let raw = full.as_bytes();
            for cut in 0..raw.len() {
                let bytes = raw[..cut].to_vec();
                let trunc = Arc::new(match kind {
                    "h" => chunkenc::EncodedChunk::Histogram(chunkenc::HistogramChunk::from_bytes(
                        bytes,
                    )),
                    "hst" => chunkenc::EncodedChunk::HistogramSt(
                        chunkenc::HistogramStChunk::from_bytes(bytes),
                    ),
                    "fh" => chunkenc::EncodedChunk::FloatHistogram(
                        chunkenc::FloatHistogramChunk::from_bytes(bytes),
                    ),
                    _ => chunkenc::EncodedChunk::FloatHistogramSt(
                        chunkenc::FloatHistogramStChunk::from_bytes(bytes),
                    ),
                });
                let mut dec = new_decoded_iterator(&trunc);
                let mut strm = new_streaming_iterator(Arc::clone(&trunc), None);
                while strm.scan() != ValueType::None {}
                while dec.scan() != ValueType::None {}
                assert_eq!(
                    strm.err().is_some(),
                    dec.err().is_some(),
                    "{kind} cut={cut}"
                );
            }
        }
    }

    #[test]
    fn bench_streaming_vs_decoded_iterators() {
        let xor2 = build_xor2(
            &(0..120)
                .map(|i| {
                    (
                        1_700_000_000_000,
                        1_700_000_000_000 + i * 15_000,
                        i as f64 * 1.25,
                    )
                })
                .collect::<Vec<_>>(),
        );
        let hist = build_hist_chunk(
            &(0..120)
                .map(|i| (1_700_000_000_000 + i * 15_000, sample_int_hist(i, 3, false)))
                .collect::<Vec<_>>(),
            chunkenc::CounterResetHeader::NotCounterReset,
        );
        let fhist = build_fhist_chunk(
            &(0..120)
                .map(|i| {
                    (
                        1_700_000_000_000 + i * 15_000,
                        sample_float_hist(i, 3, false),
                    )
                })
                .collect::<Vec<_>>(),
            chunkenc::CounterResetHeader::NotCounterReset,
        );
        let target_t = 1_700_000_000_000 + 10 * 15_000;
        let iters = 200usize;

        for (label, chunk) in [
            ("xor2", xor2),
            ("histogram", hist),
            ("float_histogram", fhist),
        ] {
            // Verify exact seek return type and timestamp on fresh and reused iterators outside the timing loop.
            let expected_vt = match label {
                "xor2" => ValueType::Float,
                "histogram" => ValueType::Histogram,
                _ => ValueType::FloatHistogram,
            };
            {
                let mut dec = new_decoded_iterator(&chunk);
                assert_eq!(dec.find_at_or_after(target_t), expected_vt);
                assert_eq!(dec.timestamp(), target_t);
                let mut fresh = new_streaming_iterator(Arc::clone(&chunk), None);
                assert_eq!(fresh.find_at_or_after(target_t), expected_vt);
                assert_eq!(fresh.timestamp(), target_t);
                let mut reused = new_streaming_iterator(Arc::clone(&chunk), Some(fresh));
                assert_eq!(reused.find_at_or_after(target_t), expected_vt);
                assert_eq!(reused.timestamp(), target_t);
            }

            // Instant query seek to sample 10 of 120: eager decoded vs lazy streaming + reuse
            let t0 = std::time::Instant::now();
            let mut sum_old = 0i128;
            for _ in 0..iters {
                let mut it = new_decoded_iterator(&chunk);
                let vt = it.find_at_or_after(target_t);
                assert_eq!(vt, expected_vt);
                sum_old += i128::from(std::hint::black_box(it.timestamp()));
            }
            let old_seek = t0.elapsed();

            let t1 = std::time::Instant::now();
            let mut sum_new = 0i128;
            let mut reuse: Option<Box<dyn Iterator>> = None;
            for _ in 0..iters {
                let mut it = new_streaming_iterator(Arc::clone(&chunk), reuse.take());
                let vt = it.find_at_or_after(target_t);
                assert_eq!(vt, expected_vt);
                sum_new += i128::from(std::hint::black_box(it.timestamp()));
                reuse = Some(it);
            }
            let new_seek = t1.elapsed();
            assert_eq!(sum_old, i128::from(target_t) * iters as i128);
            assert_eq!(sum_new, sum_old);

            // Full scan of all 120 samples: eager decoded vs lazy streaming + reuse
            let t2 = std::time::Instant::now();
            let mut scan_old = 0usize;
            for _ in 0..iters {
                let mut it = new_decoded_iterator(&chunk);
                while it.scan() != ValueType::None {
                    scan_old += 1;
                }
            }
            let old_scan = t2.elapsed();

            let t3 = std::time::Instant::now();
            let mut scan_new = 0usize;
            let mut reuse2: Option<Box<dyn Iterator>> = None;
            for _ in 0..iters {
                let mut it = new_streaming_iterator(Arc::clone(&chunk), reuse2.take());
                while it.scan() != ValueType::None {
                    scan_new += 1;
                }
                reuse2 = Some(it);
            }
            let new_scan = t3.elapsed();
            assert_eq!(scan_old, scan_new);

            eprintln!(
                "BENCH chunk_iter[{label}] seek@10/120: old={:?} new={:?} ({:.2}x) | full_scan: old={:?} new={:?} ({:.2}x)",
                old_seek,
                new_seek,
                old_seek.as_secs_f64() / new_seek.as_secs_f64().max(1e-9),
                old_scan,
                new_scan,
                old_scan.as_secs_f64() / new_scan.as_secs_f64().max(1e-9),
            );
        }
    }

    #[test]
    fn reserved_schema_40_and_52_reduce_bucket_index_with_wide_i64_shift_across_all_4_variants() {
        // Schema 40 (shift=32) and schema 52 (shift=44) with bucket index 2 must reduce to schema 8 index 1.
        for schema in [40, 52] {
            let h_int = Histogram {
                schema,
                zero_threshold: 0.001,
                zero_count: 1,
                count: 7,
                sum: 15.5,
                positive_spans: vec![chunkenc::HistogramSpan {
                    offset: 2,
                    length: 1,
                }],
                positive_buckets: vec![6],
                negative_spans: vec![chunkenc::HistogramSpan {
                    offset: 2,
                    length: 1,
                }],
                negative_buckets: vec![3],
                ..Default::default()
            };
            let h_float = FloatHistogram {
                schema,
                zero_threshold: 0.001,
                zero_count: 1.5,
                count: 7.5,
                sum: 15.5,
                positive_spans: vec![chunkenc::HistogramSpan {
                    offset: 2,
                    length: 1,
                }],
                positive_buckets: vec![6.0],
                negative_spans: vec![chunkenc::HistogramSpan {
                    offset: 2,
                    length: 1,
                }],
                negative_buckets: vec![3.0],
                ..Default::default()
            };

            let int_chunks = [
                build_hist_chunk(
                    &[(1000, h_int.clone())],
                    chunkenc::CounterResetHeader::NotCounterReset,
                ),
                build_hist_st_chunk(
                    &[(500, 1000, h_int)],
                    chunkenc::CounterResetHeader::NotCounterReset,
                ),
            ];
            for chunk in int_chunks {
                let mut dec = new_decoded_iterator(&chunk);
                let mut strm = new_streaming_iterator(Arc::clone(&chunk), None);
                assert_eq!(dec.scan(), ValueType::Histogram);
                assert_eq!(strm.scan(), ValueType::Histogram);
                let (dt, dh) = dec.at_histogram();
                let (st, sh) = strm.at_histogram();
                assert_eq!(st, dt);
                assert_eq!(sh.schema, chunkenc::EXPONENTIAL_SCHEMA_MAX);
                assert_eq!(
                    sh.positive_spans,
                    vec![chunkenc::HistogramSpan {
                        offset: 1,
                        length: 1
                    }]
                );
                assert_eq!(sh.positive_buckets, vec![6]);
                assert_eq!(
                    sh.negative_spans,
                    vec![chunkenc::HistogramSpan {
                        offset: 1,
                        length: 1
                    }]
                );
                assert_eq!(sh.negative_buckets, vec![3]);
                assert_eq!(hist_bits(&sh), hist_bits(&dh));
            }

            let float_chunks = [
                build_fhist_chunk(
                    &[(1000, h_float.clone())],
                    chunkenc::CounterResetHeader::NotCounterReset,
                ),
                build_fhist_st_chunk(
                    &[(500, 1000, h_float)],
                    chunkenc::CounterResetHeader::NotCounterReset,
                ),
            ];
            for chunk in float_chunks {
                let mut dec = new_decoded_iterator(&chunk);
                let mut strm = new_streaming_iterator(Arc::clone(&chunk), None);
                assert_eq!(dec.scan(), ValueType::FloatHistogram);
                assert_eq!(strm.scan(), ValueType::FloatHistogram);
                let (dt, dh) = dec.at_float_histogram();
                let (st, sh) = strm.at_float_histogram();
                assert_eq!(st, dt);
                assert_eq!(sh.schema, chunkenc::EXPONENTIAL_SCHEMA_MAX);
                assert_eq!(
                    sh.positive_spans,
                    vec![chunkenc::HistogramSpan {
                        offset: 1,
                        length: 1
                    }]
                );
                assert_eq!(sh.positive_buckets, vec![6.0]);
                assert_eq!(
                    sh.negative_spans,
                    vec![chunkenc::HistogramSpan {
                        offset: 1,
                        length: 1
                    }]
                );
                assert_eq!(sh.negative_buckets, vec![3.0]);
                assert_eq!(fhist_bits(&sh), fhist_bits(&dh));
            }
        }
    }

    #[test]
    fn reserved_schema_seek_past_eof_then_exact_last_exposes_current_reduced_histogram() {
        // Covers both fresh (empty reduced cache) and previously populated cache across all 4 encodings.
        for schema in [9, 40] {
            let int_samples = vec![
                (1000, sample_int_hist(0, schema, false)),
                (2000, sample_int_hist(1, schema, false)),
                (3000, sample_int_hist(2, schema, false)),
            ];
            let int_st_samples = vec![
                (500, 1000, sample_int_hist(0, schema, false)),
                (500, 2000, sample_int_hist(1, schema, false)),
                (500, 3000, sample_int_hist(2, schema, false)),
            ];
            let float_samples = vec![
                (1000, sample_float_hist(0, schema, false)),
                (2000, sample_float_hist(1, schema, false)),
                (3000, sample_float_hist(2, schema, false)),
            ];
            let float_st_samples = vec![
                (500, 1000, sample_float_hist(0, schema, false)),
                (500, 2000, sample_float_hist(1, schema, false)),
                (500, 3000, sample_float_hist(2, schema, false)),
            ];

            let chunks = [
                build_hist_chunk(&int_samples, chunkenc::CounterResetHeader::NotCounterReset),
                build_hist_st_chunk(
                    &int_st_samples,
                    chunkenc::CounterResetHeader::NotCounterReset,
                ),
                build_fhist_chunk(
                    &float_samples,
                    chunkenc::CounterResetHeader::NotCounterReset,
                ),
                build_fhist_st_chunk(
                    &float_st_samples,
                    chunkenc::CounterResetHeader::NotCounterReset,
                ),
            ];

            for chunk in chunks {
                let mut ref_dec = new_decoded_iterator(&chunk);
                let expected_vt = ref_dec.find_at_or_after(3000);
                assert_ne!(expected_vt, ValueType::None);

                for populate_first in [false, true] {
                    let mut strm = new_streaming_iterator(Arc::clone(&chunk), None);
                    if populate_first {
                        assert_eq!(strm.find_at_or_after(1000), expected_vt);
                        assert_eq!(strm.timestamp(), 1000);
                    }
                    // Seek strictly past EOF (3001 > 3000).
                    assert_eq!(strm.find_at_or_after(3001), ValueType::None);
                    // Now seek back to exact last timestamp (3000): must materialize last reduced histogram!
                    assert_eq!(strm.find_at_or_after(3000), expected_vt);
                    match expected_vt {
                        ValueType::Histogram => {
                            let (dt, dh) = ref_dec.at_histogram();
                            let (st_ref, sh_ref) =
                                strm.at_histogram_ref().expect("reduced ref present");
                            assert_eq!(st_ref, dt);
                            assert_eq!(hist_bits(sh_ref), hist_bits(&dh));
                            let (st, sh) = strm.at_histogram();
                            assert_eq!(st, dt);
                            assert_eq!(hist_bits(&sh), hist_bits(&dh));
                        }
                        ValueType::FloatHistogram => {
                            let (dt, dh) = ref_dec.at_float_histogram();
                            let (st_ref, sh_ref) =
                                strm.at_float_histogram_ref().expect("reduced ref present");
                            assert_eq!(st_ref, dt);
                            assert_eq!(fhist_bits(sh_ref), fhist_bits(&dh));
                            let (st, sh) = strm.at_float_histogram();
                            assert_eq!(st, dt);
                            assert_eq!(fhist_bits(&sh), fhist_bits(&dh));
                        }
                        _ => unreachable!(),
                    }
                }
            }
        }
    }

    #[test]
    fn public_prometheus_chunk_wrappers_decode_intact_prefix_lazily_before_tail_truncation_error() {
        use crate::chunk::prometheus_chunk::{
            PrometheusFloatHistogramChunk, PrometheusFloatHistogramSTChunk,
            PrometheusHistogramChunk, PrometheusHistogramSTChunk, PrometheusXor2Chunk,
        };

        let find_tail_cut =
            |full: &Arc<chunkenc::EncodedChunk>, raw: &[u8]| -> (usize, ChunkError) {
                let mut dec = new_decoded_iterator(full);
                assert_ne!(dec.scan(), ValueType::None);
                let cut = raw.len() - 1;
                let trunc_tsdb = match &**full {
                    chunkenc::EncodedChunk::Xor2(_) => chunkenc::EncodedChunk::Xor2(
                        chunkenc::Xor2Chunk::from_bytes(raw[..cut].to_vec()),
                    ),
                    chunkenc::EncodedChunk::Histogram(_) => chunkenc::EncodedChunk::Histogram(
                        chunkenc::HistogramChunk::from_bytes(raw[..cut].to_vec()),
                    ),
                    chunkenc::EncodedChunk::HistogramSt(_) => chunkenc::EncodedChunk::HistogramSt(
                        chunkenc::HistogramStChunk::from_bytes(raw[..cut].to_vec()),
                    ),
                    chunkenc::EncodedChunk::FloatHistogram(_) => {
                        chunkenc::EncodedChunk::FloatHistogram(
                            chunkenc::FloatHistogramChunk::from_bytes(raw[..cut].to_vec()),
                        )
                    }
                    chunkenc::EncodedChunk::FloatHistogramSt(_) => {
                        chunkenc::EncodedChunk::FloatHistogramSt(
                            chunkenc::FloatHistogramStChunk::from_bytes(raw[..cut].to_vec()),
                        )
                    }
                    _ => unreachable!(),
                };
                let expected_err = new_decoded_iterator(&trunc_tsdb)
                    .err()
                    .expect("truncated tail must produce a terminal error");
                (cut, expected_err)
            };

        // 1. Xor2 via public PrometheusXor2Chunk
        {
            let samples: Vec<(i64, i64, f64)> = (0..6)
                .map(|i| (500 + i * 10, 1000 + i * 1000, (i as f64) * 3.5 + 1.25))
                .collect();
            let full = build_xor2(&samples);
            let raw = full.as_bytes();
            let (cut, expected_err) = find_tail_cut(&full, raw);

            let mut wrapped = PrometheusXor2Chunk::new();
            wrapped.unmarshal_from_buf(&raw[..cut]).unwrap();
            let mut it = wrapped.new_iterator(None);
            assert!(
                it.err().is_none(),
                "lazy constructor must not fail eagerly on tail corruption"
            );
            assert_eq!(it.find_at_or_after(samples[0].1), ValueType::Float);
            assert_eq!(it.value().timestamp, samples[0].1);
            assert_eq!(it.value().value.to_bits(), samples[0].2.to_bits());
            assert_eq!(it.at_st(), samples[0].0);
            assert!(
                it.err().is_none(),
                "seeking intact prefix must not observe tail error"
            );
            while it.scan() == ValueType::Float {}
            assert_eq!(it.err(), Some(expected_err));
        }

        // 2. Histogram via public PrometheusHistogramChunk
        {
            let samples: Vec<(i64, Histogram)> = (0..6)
                .map(|i| (10_000 + i * 1000, sample_int_hist(i, 0, false)))
                .collect();
            let full = build_hist_chunk(&samples, chunkenc::CounterResetHeader::NotCounterReset);
            let raw = full.as_bytes();
            let (cut, expected_err) = find_tail_cut(&full, raw);

            let mut wrapped = PrometheusHistogramChunk::new();
            wrapped.unmarshal_from_buf(&raw[..cut]).unwrap();
            let mut it = wrapped.new_iterator(None);
            assert!(it.err().is_none());
            assert_eq!(it.find_at_or_after(samples[0].0), ValueType::Histogram);
            let (t0, h0) = it.at_histogram();
            assert_eq!(t0, samples[0].0);
            assert_eq!(h0.count, samples[0].1.count);
            assert_eq!(h0.sum.to_bits(), samples[0].1.sum.to_bits());
            assert!(it.err().is_none());
            while it.scan() == ValueType::Histogram {}
            assert_eq!(it.err(), Some(expected_err));
        }

        // 3. HistogramSt via public PrometheusHistogramSTChunk
        {
            let samples: Vec<(i64, i64, Histogram)> = (0..6)
                .map(|i| {
                    (
                        5_000 + i * 10,
                        10_000 + i * 1000,
                        sample_int_hist(i, 0, false),
                    )
                })
                .collect();
            let full = build_hist_st_chunk(&samples, chunkenc::CounterResetHeader::NotCounterReset);
            let raw = full.as_bytes();
            let (cut, expected_err) = find_tail_cut(&full, raw);

            let mut wrapped = PrometheusHistogramSTChunk::new();
            wrapped.unmarshal_from_buf(&raw[..cut]).unwrap();
            let mut it = wrapped.new_iterator(None);
            assert!(it.err().is_none());
            assert_eq!(it.find_at_or_after(samples[0].1), ValueType::Histogram);
            assert_eq!(it.at_st(), samples[0].0);
            let (t0, h0) = it.at_histogram();
            assert_eq!(t0, samples[0].1);
            assert_eq!(h0.count, samples[0].2.count);
            assert!(it.err().is_none());
            while it.scan() == ValueType::Histogram {}
            assert_eq!(it.err(), Some(expected_err));
        }

        // 4. FloatHistogram via public PrometheusFloatHistogramChunk
        {
            let samples: Vec<(i64, FloatHistogram)> = (0..6)
                .map(|i| (10_000 + i * 1000, sample_float_hist(i, 0, false)))
                .collect();
            let full = build_fhist_chunk(&samples, chunkenc::CounterResetHeader::NotCounterReset);
            let raw = full.as_bytes();
            let (cut, expected_err) = find_tail_cut(&full, raw);

            let mut wrapped = PrometheusFloatHistogramChunk::new();
            wrapped.unmarshal_from_buf(&raw[..cut]).unwrap();
            let mut it = wrapped.new_iterator(None);
            assert!(it.err().is_none());
            assert_eq!(it.find_at_or_after(samples[0].0), ValueType::FloatHistogram);
            let (t0, h0) = it.at_float_histogram();
            assert_eq!(t0, samples[0].0);
            assert_eq!(h0.count.to_bits(), samples[0].1.count.to_bits());
            assert!(it.err().is_none());
            while it.scan() == ValueType::FloatHistogram {}
            assert_eq!(it.err(), Some(expected_err));
        }

        // 5. FloatHistogramSt via public PrometheusFloatHistogramSTChunk
        {
            let samples: Vec<(i64, i64, FloatHistogram)> = (0..6)
                .map(|i| {
                    (
                        5_000 + i * 10,
                        10_000 + i * 1000,
                        sample_float_hist(i, 0, false),
                    )
                })
                .collect();
            let full =
                build_fhist_st_chunk(&samples, chunkenc::CounterResetHeader::NotCounterReset);
            let raw = full.as_bytes();
            let (cut, expected_err) = find_tail_cut(&full, raw);

            let mut wrapped = PrometheusFloatHistogramSTChunk::new();
            wrapped.unmarshal_from_buf(&raw[..cut]).unwrap();
            let mut it = wrapped.new_iterator(None);
            assert!(it.err().is_none());
            assert_eq!(it.find_at_or_after(samples[0].1), ValueType::FloatHistogram);
            assert_eq!(it.at_st(), samples[0].0);
            let (t0, h0) = it.at_float_histogram();
            assert_eq!(t0, samples[0].1);
            assert_eq!(h0.count.to_bits(), samples[0].2.count.to_bits());
            assert!(it.err().is_none());
            while it.scan() == ValueType::FloatHistogram {}
            assert_eq!(it.err(), Some(expected_err));
        }
    }

    #[test]
    fn reserved_schema_40_wide_span_gap_keeps_distinct_buckets_0_and_1_across_all_4_encodings() {
        // F8: Spans (offset=-2, length=1) and (offset=i32::MAX, length=1) describe bucket indices
        // -2 and 2147483646. Reducing schema 40 -> 8 (shift=32) must map them to buckets 0 and 1,
        // never wrapping i32::MAX + 1 into a negative bucket index.
        let wide_spans = vec![
            chunkenc::HistogramSpan {
                offset: -2,
                length: 1,
            },
            chunkenc::HistogramSpan {
                offset: i32::MAX,
                length: 1,
            },
        ];
        let h_int = Histogram {
            schema: 40,
            zero_threshold: 0.001,
            zero_count: 1,
            count: 18,
            sum: 42.5,
            positive_spans: wide_spans.clone(),
            positive_buckets: vec![5, 7], // abs counts: 5 at -2 -> bucket 0, 12 at 2147483646 -> bucket 1
            negative_spans: wide_spans.clone(),
            negative_buckets: vec![3, 4], // abs counts: 3 at -2 -> bucket 0, 7 at 2147483646 -> bucket 1
            ..Default::default()
        };
        let h_float = FloatHistogram {
            schema: 40,
            zero_threshold: 0.001,
            zero_count: 1.5,
            count: 18.5,
            sum: 42.5,
            positive_spans: wide_spans.clone(),
            positive_buckets: vec![5.0, 12.0],
            negative_spans: wide_spans,
            negative_buckets: vec![3.0, 7.0],
            ..Default::default()
        };
        let expected_spans = vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 2,
        }];

        let int_chunks = [
            build_hist_chunk(
                &[(1000, h_int.clone())],
                chunkenc::CounterResetHeader::NotCounterReset,
            ),
            build_hist_st_chunk(
                &[(500, 1000, h_int)],
                chunkenc::CounterResetHeader::NotCounterReset,
            ),
        ];
        for chunk in int_chunks {
            let mut strm = new_streaming_iterator(chunk, None);
            assert_eq!(strm.scan(), ValueType::Histogram);
            let (t, sh) = strm.at_histogram();
            assert_eq!(t, 1000);
            assert_eq!(sh.schema, chunkenc::EXPONENTIAL_SCHEMA_MAX);
            assert_eq!(sh.positive_spans, expected_spans);
            assert_eq!(sh.positive_buckets, vec![5, 7]);
            assert_eq!(sh.negative_spans, expected_spans);
            assert_eq!(sh.negative_buckets, vec![3, 4]);
            assert!(strm.err().is_none());
        }

        let float_chunks = [
            build_fhist_chunk(
                &[(1000, h_float.clone())],
                chunkenc::CounterResetHeader::NotCounterReset,
            ),
            build_fhist_st_chunk(
                &[(500, 1000, h_float)],
                chunkenc::CounterResetHeader::NotCounterReset,
            ),
        ];
        for chunk in float_chunks {
            let mut strm = new_streaming_iterator(chunk, None);
            assert_eq!(strm.scan(), ValueType::FloatHistogram);
            let (t, sh) = strm.at_float_histogram();
            assert_eq!(t, 1000);
            assert_eq!(sh.schema, chunkenc::EXPONENTIAL_SCHEMA_MAX);
            assert_eq!(sh.positive_spans, expected_spans);
            assert_eq!(sh.positive_buckets, vec![5.0, 12.0]);
            assert_eq!(sh.negative_spans, expected_spans);
            assert_eq!(sh.negative_buckets, vec![3.0, 7.0]);
            assert!(strm.err().is_none());
        }
    }

    #[test]
    fn streaming_iterator_reset_chunk_reuses_same_box_and_falls_back_on_encoding_change() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct TrackingResetIterator {
            inner: Box<dyn Iterator>,
            accepted: Arc<AtomicUsize>,
            rejected: Arc<AtomicUsize>,
        }

        impl Iterator for TrackingResetIterator {
            fn scan(&mut self) -> ValueType {
                self.inner.scan()
            }
            fn find_at_or_after(&mut self, time: i64) -> ValueType {
                self.inner.find_at_or_after(time)
            }
            fn value(&self) -> SamplePair {
                self.inner.value()
            }
            fn at_histogram(&mut self) -> (i64, Histogram) {
                self.inner.at_histogram()
            }
            fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
                self.inner.at_float_histogram()
            }
            fn at_histogram_ref(&self) -> Option<(i64, &Histogram)> {
                self.inner.at_histogram_ref()
            }
            fn at_float_histogram_ref(&self) -> Option<(i64, &FloatHistogram)> {
                self.inner.at_float_histogram_ref()
            }
            fn timestamp(&self) -> i64 {
                self.inner.timestamp()
            }
            fn at_st(&self) -> i64 {
                self.inner.at_st()
            }
            fn batch(&mut self, size: usize, value_type: ValueType) -> Batch {
                self.inner.batch(size, value_type)
            }
            fn err(&self) -> Option<ChunkError> {
                self.inner.err()
            }
            fn fill_float_samples(&mut self, dst: &mut [(i64, f64)], stop_after_t: i64) -> usize {
                self.inner.fill_float_samples(dst, stop_after_t)
            }
            fn fill_float_samples_with_st(
                &mut self,
                dst: &mut [(i64, f64)],
                st_dst: &mut [i64],
                stop_after_t: i64,
            ) -> usize {
                self.inner
                    .fill_float_samples_with_st(dst, st_dst, stop_after_t)
            }
            fn reset_chunk(&mut self, chunk: &ChunkData) -> bool {
                let ok = self.inner.reset_chunk(chunk);
                if ok {
                    self.accepted.fetch_add(1, Ordering::Relaxed);
                } else {
                    self.rejected.fetch_add(1, Ordering::Relaxed);
                }
                ok
            }
        }

        let build_xor = |samples: &[(i64, f64)]| -> Arc<chunkenc::EncodedChunk> {
            let mut c = chunkenc::XorChunk::new();
            {
                let mut app = c.appender().unwrap();
                for &(t, v) in samples {
                    app.append(0, t, v).unwrap();
                }
            }
            Arc::new(chunkenc::EncodedChunk::Xor(c))
        };

        let xor_a = build_xor(&[(1000, 1.0), (2000, 2.0)]);
        let xor_b = build_xor(&[(3000, 3.0), (4000, 4.0)]);
        let xor2_a = build_xor2(&[(500, 1000, 10.0), (500, 2000, 20.0)]);
        let xor2_b = build_xor2(&[(600, 3000, 30.0), (600, 4000, 40.0)]);
        let hist_a = build_hist_chunk(
            &[
                (1000, sample_int_hist(0, 1, false)),
                (2000, sample_int_hist(1, 1, false)),
            ],
            chunkenc::CounterResetHeader::NotCounterReset,
        );
        let hist_st_b = build_hist_st_chunk(
            &[
                (500, 3000, sample_int_hist(2, 1, false)),
                (500, 4000, sample_int_hist(3, 1, false)),
            ],
            chunkenc::CounterResetHeader::NotCounterReset,
        );
        let fhist_a = build_fhist_chunk(
            &[
                (1000, sample_float_hist(0, 1, false)),
                (2000, sample_float_hist(1, 1, false)),
            ],
            chunkenc::CounterResetHeader::NotCounterReset,
        );
        let fhist_st_b = build_fhist_st_chunk(
            &[
                (500, 3000, sample_float_hist(2, 1, false)),
                (500, 4000, sample_float_hist(3, 1, false)),
            ],
            chunkenc::CounterResetHeader::NotCounterReset,
        );

        // 1. Compatible pairs across all 4 streaming iterator families must accept reset_chunk
        //    and return the exact same boxed iterator allocation.
        for (first_chunk, second_chunk) in [
            (Arc::clone(&xor_a), Arc::clone(&xor_b)),
            (Arc::clone(&xor2_a), Arc::clone(&xor2_b)),
            (Arc::clone(&hist_a), Arc::clone(&hist_st_b)),
            (Arc::clone(&fhist_a), Arc::clone(&fhist_st_b)),
        ] {
            let accepted = Arc::new(AtomicUsize::new(0));
            let rejected = Arc::new(AtomicUsize::new(0));
            let wrapped: Box<dyn Iterator> = Box::new(TrackingResetIterator {
                inner: new_streaming_iterator(Arc::clone(&first_chunk), None),
                accepted: Arc::clone(&accepted),
                rejected: Arc::clone(&rejected),
            });
            let addr_before = &*wrapped as *const dyn Iterator as *const () as usize;

            let mut reused = new_streaming_iterator(Arc::clone(&second_chunk), Some(wrapped));
            let addr_after = &*reused as *const dyn Iterator as *const () as usize;
            assert_eq!(
                accepted.load(Ordering::Relaxed),
                1,
                "compatible chunk must accept reset_chunk"
            );
            assert_eq!(rejected.load(Ordering::Relaxed), 0);
            assert_eq!(
                addr_after, addr_before,
                "compatible reset must reuse the exact same Box"
            );

            let mut dec = new_decoded_iterator(&second_chunk);
            loop {
                let sv = reused.scan();
                let dv = dec.scan();
                assert_eq!(sv, dv);
                if sv == ValueType::None {
                    break;
                }
                assert_eq!(reused.timestamp(), dec.timestamp());
                assert_eq!(reused.at_st(), dec.at_st());
                match sv {
                    ValueType::Float => assert_eq!(reused.value(), dec.value()),
                    ValueType::Histogram => {
                        assert_eq!(
                            hist_bits(&reused.at_histogram().1),
                            hist_bits(&dec.at_histogram().1)
                        );
                    }
                    ValueType::FloatHistogram => {
                        assert_eq!(
                            fhist_bits(&reused.at_float_histogram().1),
                            fhist_bits(&dec.at_float_histogram().1)
                        );
                    }
                    ValueType::None => unreachable!(),
                }
            }
        }

        // 2. Incompatible encoding changes must reject reset_chunk and fall back cleanly.
        for (first_chunk, other_chunk) in [
            (Arc::clone(&xor_a), Arc::clone(&xor2_a)),
            (Arc::clone(&xor2_a), Arc::clone(&hist_a)),
            (Arc::clone(&hist_a), Arc::clone(&fhist_a)),
            (Arc::clone(&fhist_a), Arc::clone(&xor_a)),
        ] {
            let accepted = Arc::new(AtomicUsize::new(0));
            let rejected = Arc::new(AtomicUsize::new(0));
            let wrapped: Box<dyn Iterator> = Box::new(TrackingResetIterator {
                inner: new_streaming_iterator(Arc::clone(&first_chunk), None),
                accepted: Arc::clone(&accepted),
                rejected: Arc::clone(&rejected),
            });

            let mut fallback = new_streaming_iterator(Arc::clone(&other_chunk), Some(wrapped));
            assert_eq!(accepted.load(Ordering::Relaxed), 0);
            assert_eq!(
                rejected.load(Ordering::Relaxed),
                1,
                "encoding change must reject reset_chunk"
            );

            let mut dec = new_decoded_iterator(&other_chunk);
            loop {
                let sv = fallback.scan();
                let dv = dec.scan();
                assert_eq!(sv, dv);
                if sv == ValueType::None {
                    break;
                }
                assert_eq!(fallback.timestamp(), dec.timestamp());
                assert_eq!(fallback.at_st(), dec.at_st());
            }
        }
    }

    #[test]
    fn reset_chunk_owned_moves_without_cloning_and_reuses_histogram_layout_across_mixed_schemas() {
        use std::sync::Arc;

        let make_hist_chunk = |h: Histogram| -> Arc<chunkenc::EncodedChunk> {
            let mut c = chunkenc::HistogramChunk::new();
            {
                let mut app = c.appender().unwrap();
                app.append_histogram(None, 0, 1_000, &h, false).unwrap();
                app.append_histogram(None, 0, 2_000, &h, false).unwrap();
            }
            Arc::new(chunkenc::EncodedChunk::Histogram(c))
        };

        let exp_hist = Histogram {
            schema: 0,
            zero_threshold: 0.001,
            zero_count: 2,
            count: 10,
            sum: 12.5,
            positive_spans: vec![chunkenc::HistogramSpan {
                offset: 0,
                length: 3,
            }],
            positive_buckets: vec![2, 1, 2],
            negative_spans: vec![chunkenc::HistogramSpan {
                offset: -1,
                length: 2,
            }],
            negative_buckets: vec![1, 1],
            ..Default::default()
        };
        let custom_hist = Histogram {
            schema: chunkenc::CUSTOM_BUCKETS_SCHEMA,
            count: 6,
            sum: 4.5,
            positive_spans: vec![chunkenc::HistogramSpan {
                offset: 0,
                length: 2,
            }],
            positive_buckets: vec![3, 0],
            custom_values: vec![0.1, 1.0, 10.0],
            ..Default::default()
        };
        let stale_hist = Histogram {
            schema: 0,
            sum: chunkenc::stale_nan(),
            ..Default::default()
        };

        let c_exp = make_hist_chunk(exp_hist.clone());
        let c_custom = make_hist_chunk(custom_hist.clone());
        let c_stale = make_hist_chunk(stale_hist);
        let c_xor = {
            let mut xc = chunkenc::XorChunk::new();
            {
                let mut app = xc.appender().unwrap();
                app.append(0, 1_000, 1.0).unwrap();
            }
            Arc::new(chunkenc::EncodedChunk::Xor(xc))
        };

        let mut it = new_streaming_iterator(Arc::clone(&c_exp), None);
        assert_eq!(it.scan(), ValueType::Histogram);
        assert_eq!(it.at_histogram().1.positive_buckets.len(), 3);

        // Compatible owned reset takes the Option without incrementing Arc strong_count.
        let mut opt_custom = Some(ChunkData::Owned(Arc::clone(&c_custom)));
        assert_eq!(Arc::strong_count(&c_custom), 2);
        assert!(it.reset_chunk_owned(&mut opt_custom));
        assert!(opt_custom.is_none());
        assert_eq!(Arc::strong_count(&c_custom), 2);
        assert_eq!(it.scan(), ValueType::Histogram);
        let (_, h) = it.at_histogram();
        assert_eq!(h.schema, chunkenc::CUSTOM_BUCKETS_SCHEMA);
        assert_eq!(h.custom_values, vec![0.1, 1.0, 10.0]);
        assert!(h.negative_spans.is_empty());

        // Incompatible owned reset leaves Option untouched.
        let mut opt_xor = Some(ChunkData::Owned(Arc::clone(&c_xor)));
        assert!(!it.reset_chunk_owned(&mut opt_xor));
        assert!(opt_xor.is_some());

        // Reuse back onto stale NaN and then back to exp schema.
        let mut opt_stale = Some(ChunkData::Owned(Arc::clone(&c_stale)));
        assert!(it.reset_chunk_owned(&mut opt_stale));
        assert_eq!(it.scan(), ValueType::Histogram);
        assert!(chunkenc::is_stale_nan(it.at_histogram().1.sum));

        let mut opt_exp = Some(ChunkData::Owned(Arc::clone(&c_exp)));
        assert!(it.reset_chunk_owned(&mut opt_exp));
        assert_eq!(it.scan(), ValueType::Histogram);
        let (_, h2) = it.at_histogram();
        assert_eq!(h2.schema, 0);
        assert_eq!(h2.negative_spans.len(), 1);
        assert!(h2.custom_values.is_empty());
    }
}

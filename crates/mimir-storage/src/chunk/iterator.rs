//! Iterator and batch types for encoded chunks.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/chunk.go and
//! pkg/storage/chunk/prometheus_chunk.go.

use mimir_tsdb::chunkenc::{self, ChunkError as TsdbChunkError, FloatHistogram, Histogram};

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
enum DecodedValue {
    Float {
        timestamp: i64,
        value: f64,
        st: i64,
    },
    Histogram {
        timestamp: i64,
        histogram: Histogram,
        st: i64,
    },
    FloatHistogram {
        timestamp: i64,
        histogram: FloatHistogram,
        st: i64,
    },
}

impl DecodedValue {
    #[inline]
    fn value_type(&self) -> ValueType {
        match self {
            Self::Float { .. } => ValueType::Float,
            Self::Histogram { .. } => ValueType::Histogram,
            Self::FloatHistogram { .. } => ValueType::FloatHistogram,
        }
    }

    #[inline]
    fn timestamp(&self) -> i64 {
        match self {
            Self::Float { timestamp, .. }
            | Self::Histogram { timestamp, .. }
            | Self::FloatHistogram { timestamp, .. } => *timestamp,
        }
    }

    #[inline]
    fn start_timestamp(&self) -> i64 {
        match self {
            Self::Float { st, .. }
            | Self::Histogram { st, .. }
            | Self::FloatHistogram { st, .. } => *st,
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
pub trait Iterator: std::fmt::Debug {
    fn scan(&mut self) -> ValueType;
    fn find_at_or_after(&mut self, time: i64) -> ValueType;
    fn value(&self) -> SamplePair;
    fn at_histogram(&mut self) -> (i64, Histogram);
    fn at_float_histogram(&mut self) -> (i64, FloatHistogram);
    fn timestamp(&self) -> i64;
    fn at_st(&self) -> i64;
    fn batch(&mut self, size: usize, value_type: ValueType) -> Batch;
    fn err(&self) -> Option<ChunkError>;
}

/// Decoded iterator shared by all six Prometheus chunk wrappers.
#[derive(Clone, Debug)]
pub struct DecodedChunkIterator {
    values: Vec<DecodedValue>,
    next_index: usize,
    current: Option<usize>,
    err: Option<ChunkError>,
}

impl DecodedChunkIterator {
    fn new(values: Vec<DecodedValue>, _value_type: ValueType, err: Option<ChunkError>) -> Self {
        Self {
            values,
            next_index: 0,
            current: None,
            err,
        }
    }

    fn error(err: ChunkError) -> Self {
        Self {
            values: Vec::new(),
            next_index: 0,
            current: None,
            err: Some(err),
        }
    }

    fn current_value(&self) -> Option<&DecodedValue> {
        self.current.and_then(|i| self.values.get(i))
    }
}

impl Iterator for DecodedChunkIterator {
    fn scan(&mut self) -> ValueType {
        if self.err.is_some() || self.next_index >= self.values.len() {
            return ValueType::None;
        }
        let value = &self.values[self.next_index];
        self.current = Some(self.next_index);
        self.next_index += 1;
        value.value_type()
    }

    fn find_at_or_after(&mut self, time: i64) -> ValueType {
        if self.err.is_some() {
            return ValueType::None;
        }

        if let Some(current) = self.current_value() {
            if current.timestamp() == time {
                return current.value_type();
            }
            if current.timestamp() > time {
                // Go's wrapper resets to a fresh iterator in this case so
                // FindAtOrAfter always returns the OLDEST value at or after
                // the requested time.
                self.next_index = 0;
                self.current = None;
            }
        }

        while self.next_index < self.values.len() {
            let value = &self.values[self.next_index];
            self.current = Some(self.next_index);
            self.next_index += 1;
            if value.timestamp() >= time {
                return value.value_type();
            }
        }
        ValueType::None
    }

    fn value(&self) -> SamplePair {
        match self.current_value() {
            Some(DecodedValue::Float {
                timestamp, value, ..
            }) => SamplePair {
                timestamp: *timestamp,
                value: *value,
            },
            Some(_) => panic!("no float value"),
            None => SamplePair {
                timestamp: 0,
                value: 0.0,
            },
        }
    }

    fn at_histogram(&mut self) -> (i64, Histogram) {
        match self.current_value() {
            Some(DecodedValue::Histogram {
                timestamp,
                histogram,
                ..
            }) => (*timestamp, histogram.clone()),
            _ => panic!("cannot call xorIterator.AtHistogram"),
        }
    }

    fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
        match self.current_value() {
            Some(DecodedValue::FloatHistogram {
                timestamp,
                histogram,
                ..
            }) => (*timestamp, histogram.clone()),
            // The integer histogram iterator in Prometheus also supports
            // AtFloatHistogram by converting the integer histogram.
            Some(DecodedValue::Histogram {
                timestamp,
                histogram,
                ..
            }) => (*timestamp, histogram.to_float()),
            _ => panic!("no float histogram"),
        }
    }

    fn timestamp(&self) -> i64 {
        self.current_value().map_or(0, DecodedValue::timestamp)
    }

    fn at_st(&self) -> i64 {
        self.current_value()
            .map_or(0, DecodedValue::start_timestamp)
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
        let limit = size;
        while batch.length < limit {
            let Some(value) = self.values.get(current) else {
                break;
            };
            match (value_type, value) {
                (
                    ValueType::Float,
                    DecodedValue::Float {
                        timestamp, value, ..
                    },
                ) => {
                    batch.timestamps[batch.length] = *timestamp;
                    batch.values[batch.length] = *value;
                }
                (
                    ValueType::Histogram,
                    DecodedValue::Histogram {
                        timestamp,
                        histogram,
                        ..
                    },
                ) => {
                    batch.timestamps[batch.length] = *timestamp;
                    batch.histogram_values.push(histogram.clone());
                }
                (
                    ValueType::FloatHistogram,
                    DecodedValue::FloatHistogram {
                        timestamp,
                        histogram,
                        ..
                    },
                ) => {
                    batch.timestamps[batch.length] = *timestamp;
                    batch.float_histogram_values.push(histogram.clone());
                }
                _ => panic!(
                    "chunk encoding expected to be consistent in chunk start {:?} now {:?}",
                    value_type,
                    value.value_type()
                ),
            }
            batch.length += 1;

            if batch.length >= limit || current + 1 >= self.values.len() {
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
) -> Result<(Vec<DecodedValue>, ValueType), TsdbChunkError> {
    use chunkenc::EncodedChunk as C;
    let mut values = Vec::new();
    let value_type = match chunk {
        C::Xor(c) => {
            let mut it = c.iter();
            while let Some((timestamp, value)) = it.next_sample()? {
                values.push(DecodedValue::Float {
                    timestamp,
                    value,
                    st: 0,
                });
            }
            ValueType::Float
        }
        C::Xor2(c) => {
            let mut it = c.iter();
            while let Some((timestamp, value)) = it.next_sample()? {
                values.push(DecodedValue::Float {
                    timestamp,
                    value,
                    st: it.at_st(),
                });
            }
            ValueType::Float
        }
        C::Histogram(c) => {
            let mut it = c.iter();
            while let Some((timestamp, histogram)) = it.next_histogram()? {
                values.push(DecodedValue::Histogram {
                    timestamp,
                    histogram,
                    st: 0,
                });
            }
            ValueType::Histogram
        }
        C::HistogramSt(c) => {
            let mut it = c.iter();
            while let Some((timestamp, histogram)) = it.next_histogram()? {
                values.push(DecodedValue::Histogram {
                    timestamp,
                    histogram,
                    st: it.at_st(),
                });
            }
            ValueType::Histogram
        }
        C::FloatHistogram(c) => {
            let mut it = c.iter();
            while let Some((timestamp, histogram)) = it.next_float_histogram()? {
                values.push(DecodedValue::FloatHistogram {
                    timestamp,
                    histogram,
                    st: 0,
                });
            }
            ValueType::FloatHistogram
        }
        C::FloatHistogramSt(c) => {
            let mut it = c.iter();
            while let Some((timestamp, histogram)) = it.next_float_histogram()? {
                values.push(DecodedValue::FloatHistogram {
                    timestamp,
                    histogram,
                    st: it.at_st(),
                });
            }
            ValueType::FloatHistogram
        }
    };
    Ok((values, value_type))
}

pub(crate) fn decoded_iterator(chunk: &chunkenc::EncodedChunk) -> Box<dyn Iterator> {
    match decode_chunk(chunk) {
        Ok((values, value_type)) => Box::new(DecodedChunkIterator::new(values, value_type, None)),
        Err(err) => decode_error(err),
    }
}

pub(crate) fn new_decoded_iterator(chunk: &chunkenc::EncodedChunk) -> Box<dyn Iterator> {
    decoded_iterator(chunk)
}

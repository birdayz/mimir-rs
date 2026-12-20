//! Query-side encoded chunk storage: either an owned TSDB chunk or received
//! bytes aliased the way Go `chunkenc.FromData` aliases them.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/prometheus_chunk.go
//! (prometheusChunk.chunk).

use std::sync::Arc;

use bytes::Bytes;
use mimir_tsdb::chunkenc::{self, Encoding};

use super::iterator::{new_streaming_iterator, ChunkError, EncodedChunk, Iterator};

/// The payload of a query-side Prometheus chunk wrapper.
#[derive(Clone, Debug)]
pub enum ChunkData {
    /// Built or mutated locally (Add*, unmarshal_from_buf, tests).
    Owned(Arc<chunkenc::EncodedChunk>),
    /// Received bytes aliased like Go chunkenc.FromData; never mutated in place.
    Shared { encoding: Encoding, bytes: Bytes },
}

impl ChunkData {
    pub fn shared(encoding: Encoding, bytes: Bytes) -> Result<Self, ChunkError> {
        if encoding == Encoding::None {
            return Err(ChunkError::Unsupported("unknown chunk encoding"));
        }
        Ok(Self::Shared { encoding, bytes })
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Owned(chunk) => chunk.as_bytes(),
            Self::Shared { bytes, .. } => bytes,
        }
    }

    #[inline]
    pub fn encoding(&self) -> Encoding {
        match self {
            Self::Owned(chunk) => chunk.encoding(),
            Self::Shared { encoding, .. } => *encoding,
        }
    }

    #[inline]
    pub fn num_samples(&self) -> usize {
        match self {
            Self::Owned(chunk) => chunk.num_samples(),
            Self::Shared { encoding, bytes } => chunkenc::header_num_samples(*encoding, bytes),
        }
    }

    pub fn to_tsdb(&self) -> chunkenc::EncodedChunk {
        match self {
            Self::Owned(chunk) => (**chunk).clone(),
            Self::Shared { encoding, bytes } => decode_tsdb_chunk(*encoding, bytes)
                .expect("ChunkData::Shared always has a concrete encoding"),
        }
    }

    pub(crate) fn make_mut(&mut self) -> &mut chunkenc::EncodedChunk {
        if let Self::Shared { .. } = self {
            *self = Self::Owned(Arc::new(self.to_tsdb()));
        }
        match self {
            Self::Owned(chunk) => Arc::make_mut(chunk),
            Self::Shared { .. } => unreachable!("converted to Owned above"),
        }
    }
}

impl From<Arc<chunkenc::EncodedChunk>> for ChunkData {
    fn from(chunk: Arc<chunkenc::EncodedChunk>) -> Self {
        Self::Owned(chunk)
    }
}

impl From<chunkenc::EncodedChunk> for ChunkData {
    fn from(chunk: chunkenc::EncodedChunk) -> Self {
        Self::Owned(Arc::new(chunk))
    }
}

/// Inline query-side reference to an encoded chunk: either a raw `(Encoding, Bytes)`
/// pair with zero heap allocation, or a boxed/Arc `EncodedChunk` trait object.
#[derive(Clone, Debug)]
pub enum ChunkRef {
    /// Hot path (store-gateway & ingester wire chunks): inline encoding + Bytes, zero heap alloc.
    Shared { encoding: Encoding, bytes: Bytes },
    /// Fallback for locally built/mutated or test EncodedChunk implementations.
    Dynamic(Arc<dyn EncodedChunk>),
}

impl ChunkRef {
    pub fn from_encoding_id_and_bytes(id: u8, bytes: Bytes) -> Result<Self, ChunkError> {
        let Some(encoding) = super::encoding::Encoding::from_u8(id) else {
            return Err(ChunkError::UnsupportedMessage(format!(
                "unknown chunk encoding: {id}"
            )));
        };
        Ok(Self::Shared {
            encoding: encoding.tsdb_encoding(),
            bytes,
        })
    }

    #[inline]
    pub fn encoding(&self) -> super::encoding::Encoding {
        match self {
            Self::Shared { encoding, .. } => super::encoding::Encoding::from_tsdb(*encoding)
                .expect("ChunkRef::Shared always has a concrete encoding"),
            Self::Dynamic(arc) => arc.encoding(),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::Shared { encoding, bytes } => chunkenc::header_num_samples(*encoding, bytes),
            Self::Dynamic(arc) => arc.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Shared { bytes, .. } => bytes,
            Self::Dynamic(arc) => arc.as_bytes(),
        }
    }

    pub fn marshal(&self) -> Result<Vec<u8>, ChunkError> {
        match self {
            Self::Shared { bytes, .. } => Ok(bytes.to_vec()),
            Self::Dynamic(arc) => arc.marshal(),
        }
    }

    pub fn new_iterator(&self, reuse: Option<Box<dyn Iterator>>) -> Box<dyn Iterator> {
        match self {
            Self::Shared { encoding, bytes } => new_streaming_iterator(
                ChunkData::Shared {
                    encoding: *encoding,
                    bytes: bytes.clone(),
                },
                reuse,
            ),
            Self::Dynamic(arc) => arc.new_iterator(reuse),
        }
    }

    pub fn take_iterator(&mut self, reuse: Option<Box<dyn Iterator>>) -> Box<dyn Iterator> {
        match self {
            Self::Shared { encoding, bytes } => {
                let moved = std::mem::take(bytes);
                new_streaming_iterator(
                    ChunkData::Shared {
                        encoding: *encoding,
                        bytes: moved,
                    },
                    reuse,
                )
            }
            Self::Dynamic(arc) => arc.new_iterator(reuse),
        }
    }

    pub fn clone_box(&self) -> Box<dyn EncodedChunk> {
        match self {
            Self::Shared { encoding, bytes } => {
                let enc = super::encoding::Encoding::from_tsdb(*encoding)
                    .expect("ChunkRef::Shared always has a concrete encoding");
                super::prometheus_chunk::new_box_from_encoding_and_bytes(enc, bytes.clone())
            }
            Self::Dynamic(arc) => arc.clone_box(),
        }
    }

    pub fn into_arc(self) -> Arc<dyn EncodedChunk> {
        match self {
            Self::Shared { encoding, bytes } => {
                let enc = super::encoding::Encoding::from_tsdb(encoding)
                    .expect("ChunkRef::Shared always has a concrete encoding");
                super::prometheus_chunk::new_arc_from_encoding_id_and_bytes(enc as u8, bytes)
                    .expect("ChunkRef::Shared always has a concrete encoding")
            }
            Self::Dynamic(arc) => arc,
        }
    }
}

impl From<Arc<dyn EncodedChunk>> for ChunkRef {
    #[inline]
    fn from(arc: Arc<dyn EncodedChunk>) -> Self {
        Self::Dynamic(arc)
    }
}

impl From<Box<dyn EncodedChunk>> for ChunkRef {
    #[inline]
    fn from(boxed: Box<dyn EncodedChunk>) -> Self {
        Self::Dynamic(Arc::from(boxed))
    }
}

#[cfg(test)]
#[path = "chunk_data_tests.rs"]
mod chunk_data_tests;

pub(crate) fn decode_tsdb_chunk(
    encoding: Encoding,
    buf: &[u8],
) -> Result<chunkenc::EncodedChunk, ChunkError> {
    Ok(match encoding {
        Encoding::Xor => chunkenc::EncodedChunk::Xor(chunkenc::XorChunk::from_bytes(buf.to_vec())),
        Encoding::Xor2 => {
            chunkenc::EncodedChunk::Xor2(chunkenc::Xor2Chunk::from_bytes(buf.to_vec()))
        }
        Encoding::Histogram => {
            chunkenc::EncodedChunk::Histogram(chunkenc::HistogramChunk::from_bytes(buf.to_vec()))
        }
        Encoding::HistogramSt => chunkenc::EncodedChunk::HistogramSt(
            chunkenc::HistogramStChunk::from_bytes(buf.to_vec()),
        ),
        Encoding::FloatHistogram => chunkenc::EncodedChunk::FloatHistogram(
            chunkenc::FloatHistogramChunk::from_bytes(buf.to_vec()),
        ),
        Encoding::FloatHistogramSt => chunkenc::EncodedChunk::FloatHistogramSt(
            chunkenc::FloatHistogramStChunk::from_bytes(buf.to_vec()),
        ),
        Encoding::None => return Err(ChunkError::Unsupported("unknown chunk encoding")),
    })
}

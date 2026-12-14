//! Bit-exact Prometheus block chunks segment writer & memory-mapped reader (`chunks/000001`).
//!
//! Ported from github.com/prometheus/prometheus/tsdb/chunks/chunks.go.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

use memmap2::{Mmap, MmapOptions};
use smallvec::SmallVec;
use thiserror::Error;

use crate::chunkenc::{
    ChunkError, EncodedChunk, Encoding, FloatHistogram, FloatHistogramChunk,
    FloatHistogramStChunk, Histogram, HistogramChunk, HistogramStChunk, Xor2Chunk, XorChunk,
    float_histogram::AppendFloatHistogramOutcome,
    float_histogram_st::AppendFloatHistogramStOutcome,
    histogram::AppendHistogramOutcome,
    histogram_st::AppendHistogramStOutcome,
};
use crate::encoding::{decode_uvarint, put_uvarint};

pub const MAGIC_CHUNKS: u32 = 0x85BD_40DD;
pub const MAGIC_CHUNKS_SIZE: usize = 4;
pub const CHUNKS_FORMAT_V1: u8 = 1;
pub const CHUNKS_FORMAT_VERSION_SIZE: usize = 1;
pub const SEGMENT_HEADER_PADDING_SIZE: usize = 3;
pub const SEGMENT_HEADER_SIZE: usize =
    MAGIC_CHUNKS_SIZE + CHUNKS_FORMAT_VERSION_SIZE + SEGMENT_HEADER_PADDING_SIZE;

pub const DEFAULT_CHUNK_SEGMENT_SIZE: usize = 512 * 1024 * 1024;
pub const MAX_CHUNK_LENGTH_FIELD_SIZE: usize = 5;
pub const CHUNK_ENCODING_SIZE: usize = 1;
pub const CRC_SIZE: usize = 4;
const DEFAULT_BUFFER_SIZE: usize = 8 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum BlockChunksError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("invalid block chunk segment {index}: {message}")]
    Corruption { index: usize, message: String },
    #[error("segment index {index} out of range (count {count})")]
    SegmentOutOfRange { index: usize, count: usize },
    #[error("chunk decode error: {0}")]
    Chunk(#[from] ChunkError),
    #[error("block chunks writer closed")]
    Closed,
}

/// Packed 64-bit reference to a chunk inside a persisted block:
/// `(segment_index_0_based << 32) | byte_offset`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct BlockChunkRef(pub u64);

impl BlockChunkRef {
    #[inline]
    pub const fn new(file_index: u32, file_offset: u32) -> Self {
        Self(((file_index as u64) << 32) | (file_offset as u64))
    }

    #[inline]
    pub const fn unpack(self) -> (u32, u32) {
        ((self.0 >> 32) as u32, (self.0 & 0xffff_ffff) as u32)
    }

    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

/// Chunk metadata used across Head, Block, and Compactor (`chunks.Meta`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkMeta {
    pub ref_id: u64,
    pub min_time: i64,
    pub max_time: i64,
    pub chunk: Option<EncodedChunk>,
}

/// Orders chunk metas by ascending `min_time`, breaking ties by ascending `ref_id`
/// (Go `lessByMinTimeAndMinRef`).
#[inline]
pub fn less_by_min_time_and_min_ref(a: &ChunkMeta, b: &ChunkMeta) -> std::cmp::Ordering {
    a.min_time
        .cmp(&b.min_time)
        .then_with(|| a.ref_id.cmp(&b.ref_id))
}

impl ChunkMeta {
    #[inline]
    pub const fn overlaps_closed_interval(&self, mint: i64, maxt: i64) -> bool {
        self.min_time <= maxt && mint <= self.max_time
    }
}

#[inline]
pub fn block_chunk_file_path(dir: &Path, seq: usize) -> PathBuf {
    dir.join(format!("{seq:06}"))
}

fn list_segment_files(dir: &Path) -> Result<Vec<(usize, PathBuf)>, BlockChunksError> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let fname = entry.file_name();
        let Some(name_str) = fname.to_str() else {
            continue;
        };
        if let Ok(seq) = name_str.parse::<usize>() {
            files.push((seq, entry.path()));
        }
    }
    files.sort_by_key(|(seq, _)| *seq);
    Ok(files)
}

/// Writer for Prometheus block `chunks/000001`, `000002`, ... segment files.
pub struct BlockChunksWriter {
    dir: PathBuf,
    segment_size: usize,
    seq: usize,
    pos: usize,
    cur_writer: Option<BufWriter<File>>,
    closed: bool,
}

impl BlockChunksWriter {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, BlockChunksError> {
        Self::with_segment_size(dir, DEFAULT_CHUNK_SEGMENT_SIZE)
    }

    pub fn with_segment_size(
        dir: impl AsRef<Path>,
        segment_size: usize,
    ) -> Result<Self, BlockChunksError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let segment_size = if segment_size == 0 {
            DEFAULT_CHUNK_SEGMENT_SIZE
        } else {
            segment_size
        };
        let existing = list_segment_files(&dir)?;
        let seq = existing.last().map_or(0, |(s, _)| *s);
        Ok(Self {
            dir,
            segment_size,
            seq,
            pos: 0,
            cur_writer: None,
            closed: false,
        })
    }

    fn finalize_tail(&mut self) -> Result<(), BlockChunksError> {
        if let Some(mut w) = self.cur_writer.take() {
            w.flush()?;
            let file = w.into_inner().map_err(|e| e.into_error())?;
            file.sync_all()?;
        }
        Ok(())
    }

    fn cut(&mut self) -> Result<(), BlockChunksError> {
        self.finalize_tail()?;
        self.seq += 1;
        let path = block_chunk_file_path(&self.dir, self.seq);
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&path)?;

        let mut hdr = [0u8; SEGMENT_HEADER_SIZE];
        hdr[..MAGIC_CHUNKS_SIZE].copy_from_slice(&MAGIC_CHUNKS.to_be_bytes());
        hdr[MAGIC_CHUNKS_SIZE] = CHUNKS_FORMAT_V1;
        f.write_all(&hdr)?;

        self.cur_writer = Some(BufWriter::with_capacity(DEFAULT_BUFFER_SIZE, f));
        self.pos = SEGMENT_HEADER_SIZE;
        Ok(())
    }

    /// Writes `chunks` into the block chunk segments, updating each [`ChunkMeta::ref_id`]
    /// to its [`BlockChunkRef`].
    pub fn write_chunks(&mut self, chunks: &mut [ChunkMeta]) -> Result<(), BlockChunksError> {
        if self.closed {
            return Err(BlockChunksError::Closed);
        }
        if chunks.is_empty() {
            return Ok(());
        }

        let mut batch_size: usize = 0;
        let mut batch_start: usize = 0;
        let mut batches: SmallVec<[std::ops::Range<usize>; 2]> = SmallVec::new();
        batches.push(0..0);
        let mut first_batch = true;

        for (i, chk) in chunks.iter().enumerate() {
            let encoded = chk.chunk.as_ref().ok_or_else(|| {
                BlockChunksError::Io(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "ChunkMeta.chunk must be populated before write_chunks",
                ))
            })?;
            let data_len = encoded.as_bytes().len();
            let chk_size =
                MAX_CHUNK_LENGTH_FIELD_SIZE + CHUNK_ENCODING_SIZE + data_len + CRC_SIZE;
            batch_size += chk_size;

            let mut cut_new_batch = (i != 0) && (batch_size + SEGMENT_HEADER_SIZE > self.segment_size);

            if first_batch && self.pos > SEGMENT_HEADER_SIZE {
                cut_new_batch = batch_size + self.pos > self.segment_size;
                if cut_new_batch {
                    first_batch = false;
                }
            }

            if cut_new_batch {
                batch_start = i;
                batches.push(i..i);
                batch_size = chk_size;
            }
            if let Some(last) = batches.last_mut() {
                *last = batch_start..(i + 1);
            }
        }

        if self.pos == 0 {
            self.cut()?;
        }

        let mut len_buf = [0u8; 11];
        let last_batch_idx = batches.len() - 1;
        for (bi, range) in batches.into_iter().enumerate() {
            for chk in &mut chunks[range] {
                let encoded = chk.chunk.as_ref().ok_or_else(|| {
                    BlockChunksError::Io(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "ChunkMeta.chunk must be populated before write_chunks",
                    ))
                })?;
                let data = encoded.as_bytes();

                // BlockChunkRef uses 0-based segment index (`self.seq - 1`).
                let seg_idx = (self.seq.saturating_sub(1)) as u32;
                chk.ref_id = BlockChunkRef::new(seg_idx, self.pos as u32).as_u64();

                let ulen = put_uvarint(&mut len_buf, data.len() as u64);
                let enc_u8 = encoded.encoding().as_u8();
                let crc = crc32c::crc32c_append(crc32c::crc32c(&[enc_u8]), data);

                let w = self.cur_writer.as_mut().ok_or_else(|| {
                    BlockChunksError::Io(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "chunk writer is closed",
                    ))
                })?;
                let total_len = ulen + CHUNK_ENCODING_SIZE + data.len() + CRC_SIZE;
                if total_len <= 528 {
                    let mut staged = [0u8; 528];
                    staged[..ulen].copy_from_slice(&len_buf[..ulen]);
                    staged[ulen] = enc_u8;
                    let data_start = ulen + CHUNK_ENCODING_SIZE;
                    let data_end = data_start + data.len();
                    staged[data_start..data_end].copy_from_slice(data);
                    staged[data_end..total_len].copy_from_slice(&crc.to_be_bytes());
                    w.write_all(&staged[..total_len])?;
                } else {
                    len_buf[ulen] = enc_u8;
                    w.write_all(&len_buf[..ulen + CHUNK_ENCODING_SIZE])?;
                    w.write_all(data)?;
                    w.write_all(&crc.to_be_bytes())?;
                }

                self.pos += ulen + CHUNK_ENCODING_SIZE + data.len() + CRC_SIZE;
            }
            if bi < last_batch_idx {
                self.cut()?;
            }
        }
        Ok(())
    }

    pub fn close(mut self) -> Result<(), BlockChunksError> {
        self.close_inner()
    }

    fn close_inner(&mut self) -> Result<(), BlockChunksError> {
        if self.closed {
            return Ok(());
        }
        self.finalize_tail()?;
        self.closed = true;
        Ok(())
    }
}

impl Drop for BlockChunksWriter {
    fn drop(&mut self) {
        let _ = self.close_inner();
    }
}

#[derive(Debug)]
enum BlockSegmentData {
    Mmap(Mmap),
    Bytes(Vec<u8>),
}

impl std::ops::Deref for BlockSegmentData {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        match self {
            Self::Mmap(m) => m,
            Self::Bytes(b) => b,
        }
    }
}

/// Memory-mapped reader for Prometheus block `chunks/000001`, ... segment files.
#[derive(Debug)]
pub struct BlockChunksReader {
    segments: Vec<BlockSegmentData>,
    total_size: usize,
}

impl BlockChunksReader {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, BlockChunksError> {
        let files = list_segment_files(dir.as_ref())?;
        let mut segments = Vec::with_capacity(files.len());
        let mut total_size = 0usize;

        for (i, (seq, path)) in files.into_iter().enumerate() {
            if seq != i + 1 {
                return Err(BlockChunksError::Corruption {
                    index: i,
                    message: format!(
                        "non-contiguous chunk segment sequence {seq} (expected {})",
                        i + 1
                    ),
                });
            }
            let f = File::open(&path)?;
            // SAFETY: persisted block chunk segments are immutable once written.
            let mmap = unsafe { MmapOptions::new().map(&f)? };
            if mmap.len() < SEGMENT_HEADER_SIZE {
                return Err(BlockChunksError::Corruption {
                    index: i,
                    message: "segment header too short".to_string(),
                });
            }
            let magic = u32::from_be_bytes([mmap[0], mmap[1], mmap[2], mmap[3]]);
            if magic != MAGIC_CHUNKS {
                return Err(BlockChunksError::Corruption {
                    index: i,
                    message: format!("invalid magic number {magic:#x}"),
                });
            }
            let version = mmap[MAGIC_CHUNKS_SIZE];
            if version != CHUNKS_FORMAT_V1 {
                return Err(BlockChunksError::Corruption {
                    index: i,
                    message: format!("invalid chunk format version {version}"),
                });
            }
            total_size += mmap.len();
            segments.push(BlockSegmentData::Mmap(mmap));
        }

        Ok(Self {
            segments,
            total_size,
        })
    }

    /// Constructs a reader directly over raw segment byte slices (used in unit tests).
    pub fn from_raw_bytes(segments: Vec<Vec<u8>>) -> Self {
        let total_size = segments.iter().map(|s| s.len()).sum();
        Self {
            segments: segments.into_iter().map(BlockSegmentData::Bytes).collect(),
            total_size,
        }
    }

    #[inline]
    pub fn total_size(&self) -> usize {
        self.total_size
    }

    /// Reads, CRC-verifies, and header-validates the chunk referenced by `chunk_ref`
    /// (`BlockChunkRef`), borrowing its payload bytes directly from the immutable segment mmap
    /// without allocating a `Vec<u8>`.
    #[inline]
    pub fn chunk_raw(&self, chunk_ref: u64) -> Result<(Encoding, &[u8]), BlockChunksError> {
        let (seg_idx_u32, offset_u32) = BlockChunkRef(chunk_ref).unpack();
        let seg_idx = seg_idx_u32 as usize;
        let chk_start = offset_u32 as usize;

        let mmap = self.segments.get(seg_idx).ok_or(BlockChunksError::SegmentOutOfRange {
            index: seg_idx,
            count: self.segments.len(),
        })?;
        let slice: &[u8] = mmap;

        if chk_start >= slice.len() {
            return Err(BlockChunksError::Corruption {
                index: seg_idx,
                message: format!("chunk offset {chk_start} past segment end {}", slice.len()),
            });
        }

        let (data_len, ulen) = {
            let b0 = slice[chk_start];
            if b0 < 0x80 {
                (b0 as usize, 1usize)
            } else if chk_start + 1 < slice.len() && slice[chk_start + 1] < 0x80 {
                (
                    ((b0 & 0x7f) as usize) | ((slice[chk_start + 1] as usize) << 7),
                    2usize,
                )
            } else {
                let len_end = (chk_start + MAX_CHUNK_LENGTH_FIELD_SIZE).min(slice.len());
                let (v, n) = decode_uvarint(&slice[chk_start..len_end]).ok_or_else(|| {
                    BlockChunksError::Corruption {
                        index: seg_idx,
                        message: "invalid chunk length uvarint".to_string(),
                    }
                })?;
                let v = usize::try_from(v).map_err(|_| BlockChunksError::Corruption {
                    index: seg_idx,
                    message: "chunk data length overflow".to_string(),
                })?;
                (v, n)
            }
        };

        let enc_start = chk_start + ulen;
        let data_start = enc_start + CHUNK_ENCODING_SIZE;
        let data_end = data_start.checked_add(data_len).ok_or_else(|| {
            BlockChunksError::Corruption {
                index: seg_idx,
                message: "chunk data length overflow".to_string(),
            }
        })?;
        let chk_end = data_end.checked_add(CRC_SIZE).ok_or_else(|| {
            BlockChunksError::Corruption {
                index: seg_idx,
                message: "chunk data length overflow".to_string(),
            }
        })?;
        if chk_end > slice.len() {
            return Err(BlockChunksError::Corruption {
                index: seg_idx,
                message: format!(
                    "chunk extends past segment end (need {chk_end}, have {})",
                    slice.len()
                ),
            });
        }

        let expected_crc =
            u32::from_be_bytes(slice[data_end..chk_end].try_into().unwrap());
        let actual_crc = crc32c::crc32c(&slice[enc_start..data_end]);
        if actual_crc != expected_crc {
            return Err(BlockChunksError::Corruption {
                index: seg_idx,
                message: format!(
                    "checksum mismatch expected:{expected_crc:#x}, actual:{actual_crc:#x}"
                ),
            });
        }

        let encoding = Encoding::from_u8(slice[enc_start])?;
        let data = &slice[data_start..data_end];
        let min_hdr = match encoding {
            Encoding::Xor => 2,
            Encoding::Xor2
            | Encoding::Histogram
            | Encoding::HistogramSt
            | Encoding::FloatHistogram
            | Encoding::FloatHistogramSt => 3,
            Encoding::None => return Err(BlockChunksError::Chunk(ChunkError::InvalidEncoding(0))),
        };
        if data.len() < min_hdr {
            return Err(BlockChunksError::Chunk(ChunkError::InvalidHeader {
                len: data.len(),
                min: min_hdr,
            }));
        }
        Ok((encoding, data))
    }

    /// Reads and CRC-verifies the chunk referenced by `chunk_ref` (`BlockChunkRef`).
    pub fn chunk(&self, chunk_ref: u64) -> Result<EncodedChunk, BlockChunksError> {
        let (encoding, data) = self.chunk_raw(chunk_ref)?;
        EncodedChunk::from_bytes(encoding, data.to_vec()).map_err(BlockChunksError::Chunk)
    }
}

/// Returns the sample count encoded in a validated raw TSDB chunk slice without allocating an
/// `EncodedChunk`, matching `EncodedChunk::num_samples()` identically across all encodings.
#[inline]
pub fn chunk_raw_num_samples(encoding: Encoding, data: &[u8]) -> usize {
    match encoding {
        Encoding::Xor | Encoding::Xor2 => {
            if data.len() < 2 {
                0
            } else {
                u16::from_be_bytes([data[0], data[1]]) as usize
            }
        }
        Encoding::Histogram | Encoding::FloatHistogram => {
            if data.len() < 3 {
                0
            } else {
                u16::from_be_bytes([data[0], data[1]]) as usize
            }
        }
        Encoding::HistogramSt | Encoding::FloatHistogramSt => {
            if data.len() < 3 {
                0
            } else {
                (u16::from_be_bytes([data[0], data[1]]) & 0x3FFF) as usize
            }
        }
        Encoding::None => 0,
    }
}

/// Sample value for [`chunk_from_samples`] (matching Go `chunks.Sample`).
#[derive(Clone, Debug)]
pub enum BlockSampleValue {
    Float(f64),
    Histogram(Histogram),
    FloatHistogram(FloatHistogram),
}

/// Input sample for [`chunk_from_samples`].
#[derive(Clone, Debug)]
pub struct BlockSample {
    pub st: i64,
    pub t: i64,
    pub value: BlockSampleValue,
}

/// Computes the exact serialized byte size of `chunk` inside a block chunk segment
/// (`uvarint(len(data)) + encoding(1) + len(data) + crc32c(4)`), matching Go `EncodedSizeInBytes`.
pub fn encoded_size_in_bytes(chunk: &EncodedChunk) -> usize {
    let mut len_buf = [0u8; MAX_CHUNK_LENGTH_FIELD_SIZE];
    let data_len = chunk.as_bytes().len();
    let ulen = put_uvarint(&mut len_buf, data_len as u64);
    ulen + CHUNK_ENCODING_SIZE + data_len + CRC_SIZE
}

/// Builds a [`ChunkMeta`] holding a compacted single chunk from `samples`,
/// matching Go `chunks.ChunkFromSamples`.
pub fn chunk_from_samples(samples: &[BlockSample]) -> Result<ChunkMeta, BlockChunksError> {
    if samples.is_empty() {
        return Ok(ChunkMeta {
            ref_id: 0,
            min_time: 0,
            max_time: 0,
            chunk: None,
        });
    }
    let mint = samples[0].t;
    let maxt = samples[samples.len() - 1].t;
    let has_st = samples.iter().any(|s| s.st != 0);

    let chunk = match &samples[0].value {
        BlockSampleValue::Float(_) => {
            if has_st {
                let mut c = Xor2Chunk::new();
                {
                    let mut app = c.appender()?;
                    for s in samples {
                        let BlockSampleValue::Float(v) = s.value else {
                            return Err(BlockChunksError::Chunk(ChunkError::InvalidChunk));
                        };
                        app.append(s.st, s.t, v)?;
                    }
                }
                c.compact();
                EncodedChunk::Xor2(c)
            } else {
                let mut c = XorChunk::new();
                {
                    let mut app = c.appender()?;
                    for s in samples {
                        let BlockSampleValue::Float(v) = s.value else {
                            return Err(BlockChunksError::Chunk(ChunkError::InvalidChunk));
                        };
                        app.append(s.st, s.t, v)?;
                    }
                }
                c.compact();
                EncodedChunk::Xor(c)
            }
        }
        BlockSampleValue::Histogram(_) => {
            if has_st {
                let mut c = HistogramStChunk::new();
                {
                    let mut app = c.appender()?;
                    for s in samples {
                        let BlockSampleValue::Histogram(ref h) = s.value else {
                            return Err(BlockChunksError::Chunk(ChunkError::InvalidChunk));
                        };
                        if matches!(
                            app.append_histogram(None, s.st, s.t, h, false)?,
                            AppendHistogramStOutcome::NewChunk(_)
                        ) {
                            return Err(BlockChunksError::Chunk(ChunkError::CapacityExceeded));
                        }
                    }
                }
                c.compact();
                EncodedChunk::HistogramSt(c)
            } else {
                let mut c = HistogramChunk::new();
                {
                    let mut app = c.appender()?;
                    for s in samples {
                        let BlockSampleValue::Histogram(ref h) = s.value else {
                            return Err(BlockChunksError::Chunk(ChunkError::InvalidChunk));
                        };
                        if matches!(
                            app.append_histogram(None, s.st, s.t, h, false)?,
                            AppendHistogramOutcome::NewChunk(_)
                        ) {
                            return Err(BlockChunksError::Chunk(ChunkError::CapacityExceeded));
                        }
                    }
                }
                c.compact();
                EncodedChunk::Histogram(c)
            }
        }
        BlockSampleValue::FloatHistogram(_) => {
            if has_st {
                let mut c = FloatHistogramStChunk::new();
                {
                    let mut app = c.appender()?;
                    for s in samples {
                        let BlockSampleValue::FloatHistogram(ref fh) = s.value else {
                            return Err(BlockChunksError::Chunk(ChunkError::InvalidChunk));
                        };
                        if matches!(
                            app.append_float_histogram(None, s.st, s.t, fh, false)?,
                            AppendFloatHistogramStOutcome::NewChunk(_)
                        ) {
                            return Err(BlockChunksError::Chunk(ChunkError::CapacityExceeded));
                        }
                    }
                }
                c.compact();
                EncodedChunk::FloatHistogramSt(c)
            } else {
                let mut c = FloatHistogramChunk::new();
                {
                    let mut app = c.appender()?;
                    for s in samples {
                        let BlockSampleValue::FloatHistogram(ref fh) = s.value else {
                            return Err(BlockChunksError::Chunk(ChunkError::InvalidChunk));
                        };
                        if matches!(
                            app.append_float_histogram(None, s.st, s.t, fh, false)?,
                            AppendFloatHistogramOutcome::NewChunk(_)
                        ) {
                            return Err(BlockChunksError::Chunk(ChunkError::CapacityExceeded));
                        }
                    }
                }
                c.compact();
                EncodedChunk::FloatHistogram(c)
            }
        }
    };

    Ok(ChunkMeta {
        ref_id: 0,
        min_time: mint,
        max_time: maxt,
        chunk: Some(chunk),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunkenc::XorChunk;

    #[test]
    fn write_and_read_block_chunks_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let mut c1 = XorChunk::new();
        {
            let mut app = c1.appender().unwrap();
            app.append(0, 1000, 1.0).unwrap();
            app.append(0, 2000, 2.0).unwrap();
        }
        c1.compact();
        let mut c2 = XorChunk::new();
        {
            let mut app = c2.appender().unwrap();
            app.append(0, 3000, 3.0).unwrap();
        }
        c2.compact();

        let mut metas = vec![
            ChunkMeta {
                ref_id: 0,
                min_time: 1000,
                max_time: 2000,
                chunk: Some(EncodedChunk::Xor(c1.clone())),
            },
            ChunkMeta {
                ref_id: 0,
                min_time: 3000,
                max_time: 3000,
                chunk: Some(EncodedChunk::Xor(c2.clone())),
            },
        ];

        {
            let mut w = BlockChunksWriter::open(dir.path()).unwrap();
            w.write_chunks(&mut metas).unwrap();
            w.close().unwrap();
        }

        assert!(block_chunk_file_path(dir.path(), 1).exists());
        let reader = BlockChunksReader::open(dir.path()).unwrap();
        assert_eq!(
            reader.chunk(metas[0].ref_id).unwrap(),
            EncodedChunk::Xor(c1)
        );
        assert_eq!(
            reader.chunk(metas[1].ref_id).unwrap(),
            EncodedChunk::Xor(c2)
        );
    }

    #[test]
    fn open_missing_chunks_dir_returns_io_error() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("chunks");
        let err = BlockChunksReader::open(&missing).expect_err("missing chunks dir must fail");
        assert!(matches!(err, BlockChunksError::Io(ref io_err) if io_err.kind() == io::ErrorKind::NotFound));
    }

    #[test]
    fn chunk_raw_and_num_samples_match_chunk_across_encodings_and_detect_crc() {
        let dir = tempfile::tempdir().unwrap();
        let mut c_xor = XorChunk::new();
        {
            let mut app = c_xor.appender().unwrap();
            for i in 0..80i64 {
                app.append(0, 1000 + i * 100, (i as f64) * 1.125).unwrap();
            }
        }
        let mut c_xor2 = Xor2Chunk::new();
        {
            let mut app = c_xor2.appender().unwrap();
            for i in 0..10i64 {
                app.append(500, 1000 + i * 100, i as f64).unwrap();
            }
        }

        let make_hist = |k: i64| Histogram {
            counter_reset_hint: crate::chunkenc::CounterResetHint::GaugeType,
            schema: 0,
            zero_threshold: 0.001,
            zero_count: (k + 1) as u64,
            count: (k + 3) as u64,
            sum: (k as f64) * 2.5 + 1.0,
            positive_spans: vec![crate::chunkenc::HistogramSpan { offset: 0, length: 1 }],
            positive_buckets: vec![2],
            ..Histogram::default()
        };
        let make_fhist = |k: i64| FloatHistogram {
            counter_reset_hint: crate::chunkenc::CounterResetHint::GaugeType,
            schema: 0,
            zero_threshold: 0.001,
            zero_count: (k + 1) as f64,
            count: (k + 3) as f64,
            sum: (k as f64) * 2.5 + 1.0,
            positive_spans: vec![crate::chunkenc::HistogramSpan { offset: 0, length: 1 }],
            positive_buckets: vec![2.0],
            ..FloatHistogram::default()
        };

        let hist_samples: Vec<BlockSample> = (0..5i64)
            .map(|k| BlockSample { st: 0, t: 1000 + k * 100, value: BlockSampleValue::Histogram(make_hist(k)) })
            .collect();
        let hist_st_samples: Vec<BlockSample> = (0..6i64)
            .map(|k| BlockSample { st: 500, t: 1000 + k * 100, value: BlockSampleValue::Histogram(make_hist(k)) })
            .collect();
        let fhist_samples: Vec<BlockSample> = (0..4i64)
            .map(|k| BlockSample { st: 0, t: 1000 + k * 100, value: BlockSampleValue::FloatHistogram(make_fhist(k)) })
            .collect();
        let fhist_st_samples: Vec<BlockSample> = (0..7i64)
            .map(|k| BlockSample { st: 500, t: 1000 + k * 100, value: BlockSampleValue::FloatHistogram(make_fhist(k)) })
            .collect();

        let cm_hist = chunk_from_samples(&hist_samples).unwrap();
        let cm_hist_st = chunk_from_samples(&hist_st_samples).unwrap();
        let cm_fhist = chunk_from_samples(&fhist_samples).unwrap();
        let cm_fhist_st = chunk_from_samples(&fhist_st_samples).unwrap();

        // Verify ST histogram encodings actually carry nonzero top-2 header bits so the 0x3FFF
        // mask in `chunk_raw_num_samples` is actively exercised.
        assert_ne!(
            u16::from_be_bytes([
                cm_hist_st.chunk.as_ref().unwrap().as_bytes()[0],
                cm_hist_st.chunk.as_ref().unwrap().as_bytes()[1],
            ]) & !0x3FFF,
            0,
            "HistogramSt fixture must set nonzero ST header flags"
        );
        assert_ne!(
            u16::from_be_bytes([
                cm_fhist_st.chunk.as_ref().unwrap().as_bytes()[0],
                cm_fhist_st.chunk.as_ref().unwrap().as_bytes()[1],
            ]) & !0x3FFF,
            0,
            "FloatHistogramSt fixture must set nonzero ST header flags"
        );

        let expected: Vec<(Encoding, Vec<u8>, usize)> = vec![
            (Encoding::Xor, c_xor.as_bytes().to_vec(), 80),
            (Encoding::Xor2, c_xor2.as_bytes().to_vec(), 10),
            (Encoding::Histogram, cm_hist.chunk.as_ref().unwrap().as_bytes().to_vec(), 5),
            (Encoding::HistogramSt, cm_hist_st.chunk.as_ref().unwrap().as_bytes().to_vec(), 6),
            (Encoding::FloatHistogram, cm_fhist.chunk.as_ref().unwrap().as_bytes().to_vec(), 4),
            (Encoding::FloatHistogramSt, cm_fhist_st.chunk.as_ref().unwrap().as_bytes().to_vec(), 7),
        ];

        let mut metas = vec![
            ChunkMeta { ref_id: 0, min_time: 1000, max_time: 8900, chunk: Some(EncodedChunk::Xor(c_xor)) },
            ChunkMeta { ref_id: 0, min_time: 1000, max_time: 1900, chunk: Some(EncodedChunk::Xor2(c_xor2)) },
            cm_hist,
            cm_hist_st,
            cm_fhist,
            cm_fhist_st,
        ];
        let mut w = BlockChunksWriter::open(dir.path()).unwrap();
        w.write_chunks(&mut metas).unwrap();
        w.close().unwrap();

        let reader = BlockChunksReader::open(dir.path()).unwrap();
        for (cm, (exp_enc, exp_bytes, exp_count)) in metas.iter().zip(expected.iter()) {
            let (raw_enc, raw_bytes) = reader.chunk_raw(cm.ref_id).unwrap();
            assert_eq!(raw_enc, *exp_enc);
            assert_eq!(raw_bytes, exp_bytes.as_slice());
            assert_eq!(chunk_raw_num_samples(raw_enc, raw_bytes), *exp_count);
            let owned = reader.chunk(cm.ref_id).unwrap();
            assert_eq!(owned.encoding(), *exp_enc);
            assert_eq!(owned.num_samples(), *exp_count);
        }

        // Flip a byte in segment 0 to verify chunk_raw enforces CRC32C identically.
        let mut seg = fs::read(block_chunk_file_path(dir.path(), 1)).unwrap();
        seg[16] ^= 0xff;
        let corrupt = BlockChunksReader::from_raw_bytes(vec![seg]);
        assert!(matches!(
            corrupt.chunk_raw(metas[0].ref_id),
            Err(BlockChunksError::Corruption { .. })
        ));

        // Helper to build a CRC32C-valid single-chunk segment for raw header validation checks.
        let make_crc_valid_seg = |enc_byte: u8, payload: &[u8]| -> (BlockChunksReader, u64) {
            let mut seg = Vec::new();
            seg.extend_from_slice(&MAGIC_CHUNKS.to_be_bytes());
            seg.push(CHUNKS_FORMAT_V1);
            seg.extend_from_slice(&[0u8; 3]);
            let off = seg.len() as u64;
            let mut len_buf = [0u8; 10];
            let n = put_uvarint(&mut len_buf, payload.len() as u64);
            seg.extend_from_slice(&len_buf[..n]);
            let crc_start = seg.len();
            seg.push(enc_byte);
            seg.extend_from_slice(payload);
            let crc = crc32c::crc32c(&seg[crc_start..]);
            seg.extend_from_slice(&crc.to_be_bytes());
            (BlockChunksReader::from_raw_bytes(vec![seg]), BlockChunkRef::new(0, off as u32).as_u64())
        };

        // CRC-valid short XOR header (1 byte < min 2) -> InvalidHeader { len: 1, min: 2 }.
        let (r_short_xor, ref_short_xor) = make_crc_valid_seg(Encoding::Xor.as_u8(), &[0u8]);
        assert!(matches!(
            r_short_xor.chunk_raw(ref_short_xor),
            Err(BlockChunksError::Chunk(ChunkError::InvalidHeader { len: 1, min: 2 }))
        ));

        // CRC-valid short 3-byte-format header (Histogram with 2 bytes < min 3) -> InvalidHeader { len: 2, min: 3 }.
        let (r_short_hist, ref_short_hist) = make_crc_valid_seg(Encoding::Histogram.as_u8(), &[0u8, 1]);
        assert!(matches!(
            r_short_hist.chunk_raw(ref_short_hist),
            Err(BlockChunksError::Chunk(ChunkError::InvalidHeader { len: 2, min: 3 }))
        ));

        // CRC-valid invalid encoding byte (0 = None, 99 = unknown) -> InvalidEncoding.
        let (r_none, ref_none) = make_crc_valid_seg(0, &[0u8, 1, 2]);
        assert!(matches!(
            r_none.chunk_raw(ref_none),
            Err(BlockChunksError::Chunk(ChunkError::InvalidEncoding(0)))
        ));
        let (r_bad_enc, ref_bad_enc) = make_crc_valid_seg(99, &[0u8, 1, 2]);
        assert!(matches!(
            r_bad_enc.chunk_raw(ref_bad_enc),
            Err(BlockChunksError::Chunk(ChunkError::InvalidEncoding(99)))
        ));
    }
}

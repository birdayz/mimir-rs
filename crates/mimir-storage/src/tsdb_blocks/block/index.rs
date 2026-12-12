//! Prometheus TSDB block index health checks, verification and rewrite support.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/tsdb/block/index.go

use std::fs;
use std::io::{Read, Write};
use std::path::Path;

use thiserror::Error;
use ulid::Ulid;

use crate::shipper::{BlockMeta, BlockStats};

pub const MAGIC_INDEX: u32 = 0xBAAA_D700;
pub const INDEX_FORMAT_V1: u8 = 1;
pub const INDEX_FORMAT_V2: u8 = 2;
pub const INDEX_FORMAT_V3: u8 = 3;
pub const INDEX_FILENAME: &str = "index";
pub const CHUNKS_DIRNAME: &str = "chunks";
pub const SERIES_BYTE_ALIGN: usize = 16;
pub const INDEX_TOC_LEN: usize = 6 * 8 + 4;

#[derive(Debug, Error)]
pub enum BlockIndexError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid index magic number {0:#x}")]
    InvalidMagic(u32),
    #[error("unknown index file version {0}")]
    UnknownVersion(u8),
    #[error("index file too small to contain a valid TOC (size: {size}, minimum: {min})")]
    TocTooSmall { size: usize, min: usize },
    #[error("read index TOC: {0}")]
    Toc(String),
    #[error("invalid TOC: {0}")]
    InvalidToc(String),
    #[error("read symbols: {0}")]
    Symbols(String),
    #[error("unknown symbol offset {0}")]
    UnknownSymbol(u32),
    #[error("invalid series: {0}")]
    Series(String),
    #[error("index checksum mismatch (expected {expected:#x}, actual {actual:#x})")]
    Checksum { expected: u32, actual: u32 },
    #[error("open index file: {0}")]
    OpenIndex(String),
    #[error("get all postings: {0}")]
    Postings(String),
    #[error("empty label set detected for series {0}")]
    EmptyLabels(u64),
    #[error("series {current} out of order; previous {previous}")]
    OutOfOrderSeries { current: String, previous: String },
    #[error("empty chunks for series {0}")]
    EmptyChunks(u64),
    #[error("walk postings: {0}")]
    WalkPostings(String),
    #[error("chunk error: {0}")]
    Chunk(String),
    #[error("meta error: {0}")]
    Meta(#[from] crate::shipper::ShipperError),
}

/// Ported from block.HealthStats.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HealthStats {
    pub index_format: u8,
    pub symbol_table_size: u64,
    pub total_series: i64,
    pub out_of_order_series: i64,
    pub out_of_order_chunks: i64,
    pub duplicated_chunks: i64,
    pub outside_chunks: i64,
    pub complete_outside_chunks: i64,
    pub issue_347_outside_chunks: i64,
    pub out_of_order_labels: i64,
}

impl HealthStats {
    pub fn unsupported_index_format(&self) -> Result<(), BlockIndexError> {
        if self.index_format != INDEX_FORMAT_V2 {
            return Err(BlockIndexError::Toc(format!(
                "index uses format {} which is not supported ([2] are supported)",
                self.index_format
            )));
        }
        Ok(())
    }

    pub fn out_of_order_labels_err(&self) -> Option<String> {
        (self.out_of_order_labels > 0).then(|| {
            format!(
                "index contains {} postings with out of order labels",
                self.out_of_order_labels
            )
        })
    }

    pub fn issue_347_outside_chunks_err(&self) -> Option<String> {
        (self.issue_347_outside_chunks > 0).then(|| {
            format!(
                "found {} chunks outside the block time range introduced by https://github.com/prometheus/tsdb/issues/347",
                self.issue_347_outside_chunks
            )
        })
    }

    pub fn out_of_order_chunks_err(&self) -> Option<String> {
        if self.out_of_order_chunks <= 0 {
            return None;
        }
        Some(format!(
            "{}/{} series have an average of {:.3} out-of-order chunks: {:.3} of these are exact duplicates (in terms of data and time range)",
            self.out_of_order_series,
            self.total_series,
            self.out_of_order_chunks as f64 / self.out_of_order_series as f64,
            self.duplicated_chunks as f64 / self.out_of_order_chunks as f64,
        ))
    }

    pub fn critical_err(&self) -> Option<String> {
        let mut msgs = Vec::new();
        let partial =
            self.outside_chunks - (self.complete_outside_chunks + self.issue_347_outside_chunks);
        if partial > 0 {
            msgs.push(format!(
                "found {partial} chunks partially outside the block time range"
            ));
        }
        if self.complete_outside_chunks > 0 {
            msgs.push(format!(
                "found {} chunks completely outside the block time range",
                self.complete_outside_chunks
            ));
        }
        (!msgs.is_empty()).then(|| msgs.join(", "))
    }

    pub fn any_err(&self) -> Option<String> {
        let mut msgs = Vec::new();
        if let Some(e) = self.critical_err() {
            msgs.push(e);
        }
        if let Err(e) = self.unsupported_index_format() {
            msgs.push(e.to_string());
        }
        if let Some(e) = self.issue_347_outside_chunks_err() {
            msgs.push(e);
        }
        if let Some(e) = self.out_of_order_labels_err() {
            msgs.push(e);
        }
        if let Some(e) = self.out_of_order_chunks_err() {
            msgs.push(e);
        }
        (!msgs.is_empty()).then(|| msgs.join(", "))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkEncoding {
    Xor,
    Histogram,
    FloatHistogram,
    Xor2,
    HistogramSt,
    FloatHistogramSt,
}

impl ChunkEncoding {
    pub fn as_u8(self) -> u8 {
        match self {
            Self::Xor => 1,
            Self::Histogram => 2,
            Self::FloatHistogram => 3,
            Self::Xor2 => 4,
            Self::HistogramSt => 5,
            Self::FloatHistogramSt => 6,
        }
    }

    pub fn from_u8(value: u8) -> Result<Self, BlockIndexError> {
        match value {
            1 => Ok(Self::Xor),
            2 => Ok(Self::Histogram),
            3 => Ok(Self::FloatHistogram),
            4 => Ok(Self::Xor2),
            5 => Ok(Self::HistogramSt),
            6 => Ok(Self::FloatHistogramSt),
            other => Err(BlockIndexError::Chunk(format!(
                "unsupported chunk encoding {other}"
            ))),
        }
    }

    pub fn is_histogram(self) -> bool {
        matches!(
            self,
            Self::Histogram | Self::FloatHistogram | Self::HistogramSt | Self::FloatHistogramSt
        )
    }
}

/// In-memory chunk used by rewrite and stats tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkData {
    pub encoding: ChunkEncoding,
    pub num_samples: u64,
    pub data: Vec<u8>,
}

impl ChunkData {
    pub fn from_encoded(encoding: ChunkEncoding, data: Vec<u8>) -> Result<Self, BlockIndexError> {
        let num_samples = if data.len() < 2 {
            return Err(BlockIndexError::Chunk("chunk header too short".to_string()));
        } else {
            u16::from_be_bytes([data[0], data[1]]) as u64
        };
        Ok(Self {
            encoding,
            num_samples,
            data,
        })
    }

    /// Builds a minimal chunk payload whose first two bytes hold the sample count. This is
    /// sufficient for index/stat tests; actual sample payloads are only copied by rewrite.
    pub fn for_test(encoding: ChunkEncoding, num_samples: u64) -> Self {
        let mut data = vec![0u8; 8];
        data[..2].copy_from_slice(&(num_samples as u16).to_be_bytes());
        data[2] = encoding.as_u8();
        Self {
            encoding,
            num_samples,
            data,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkMeta {
    pub ref_id: u64,
    pub min_time: i64,
    pub max_time: i64,
    pub chunk: ChunkData,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesEntry {
    pub labels: Vec<(String, String)>,
    pub chunks: Vec<ChunkMeta>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Toc {
    symbols: u64,
    series: u64,
    label_indices: u64,
    label_indices_table: u64,
    postings: u64,
    postings_table: u64,
}

fn be32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

fn be64(bytes: &[u8]) -> u64 {
    u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ])
}

fn read_toc(bytes: &[u8]) -> Result<Toc, BlockIndexError> {
    if bytes.len() < INDEX_TOC_LEN {
        return Err(BlockIndexError::TocTooSmall {
            size: bytes.len(),
            min: INDEX_TOC_LEN,
        });
    }
    let start = bytes.len() - INDEX_TOC_LEN;
    let payload = &bytes[start..start + 48];
    let expected = be32(&bytes[start + 48..start + 52]);
    let actual = crc32c::crc32c(payload);
    if expected != actual {
        return Err(BlockIndexError::Checksum { expected, actual });
    }
    Ok(Toc {
        symbols: be64(&payload[0..8]),
        series: be64(&payload[8..16]),
        label_indices: be64(&payload[16..24]),
        label_indices_table: be64(&payload[24..32]),
        postings: be64(&payload[32..40]),
        postings_table: be64(&payload[40..48]),
    })
}

fn read_uvarint(bytes: &[u8], pos: &mut usize) -> Result<u64, BlockIndexError> {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = *bytes
            .get(*pos)
            .ok_or_else(|| BlockIndexError::Series("unexpected end of varint".to_string()))?;
        *pos += 1;
        if shift == 63 && byte > 1 {
            return Err(BlockIndexError::Series("varint overflow".to_string()));
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok(value);
        }
        shift += 7;
        if shift >= 64 {
            return Err(BlockIndexError::Series("varint overflow".to_string()));
        }
    }
}

fn read_varint(bytes: &[u8], pos: &mut usize) -> Result<i64, BlockIndexError> {
    let ux = read_uvarint(bytes, pos)?;
    let x = (ux >> 1) as i64;
    Ok(if ux & 1 != 0 { !x } else { x })
}

fn read_uvarint_bytes<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<&'a [u8], BlockIndexError> {
    let len = read_uvarint(bytes, pos)? as usize;
    let end = pos
        .checked_add(len)
        .ok_or_else(|| BlockIndexError::Series("byte slice overflow".to_string()))?;
    let out = bytes
        .get(*pos..end)
        .ok_or_else(|| BlockIndexError::Series("unexpected end of byte slice".to_string()))?;
    *pos = end;
    Ok(out)
}

fn read_symbols(bytes: &[u8], toc: &Toc) -> Result<Vec<String>, BlockIndexError> {
    let start = toc.symbols as usize;
    let len = bytes
        .get(start..start + 4)
        .ok_or_else(|| BlockIndexError::Symbols("missing symbol table length".to_string()))?;
    let table_len = be32(len) as usize;
    let end = start
        .checked_add(4 + table_len + 4)
        .ok_or_else(|| BlockIndexError::Symbols("symbol table overflow".to_string()))?;
    if end > bytes.len() {
        return Err(BlockIndexError::Symbols(
            "symbol table past end".to_string(),
        ));
    }
    let payload = &bytes[start + 4..start + 4 + table_len];
    if payload.len() < 4 {
        return Err(BlockIndexError::Symbols(
            "symbol table payload too short".to_string(),
        ));
    }
    let expected = be32(&bytes[start + 4 + table_len..end]);
    let actual = crc32c::crc32c(payload);
    if expected != actual {
        return Err(BlockIndexError::Checksum { expected, actual });
    }
    let count = be32(&payload[..4]) as usize;
    let mut pos = 4usize;
    let mut symbols = Vec::with_capacity(count);
    for _ in 0..count {
        let raw = read_uvarint_bytes(payload, &mut pos)
            .map_err(|e| BlockIndexError::Symbols(format!("decode symbol: {e}")))?;
        let symbol = std::str::from_utf8(raw)
            .map_err(|e| BlockIndexError::Symbols(format!("invalid utf-8 symbol: {e}")))?;
        symbols.push(symbol.to_string());
    }
    Ok(symbols)
}

type DecodedSeries = (Vec<(String, String)>, Vec<ChunkMeta>);

fn read_series_entry(
    bytes: &[u8],
    symbols: &[String],
    series_offset: u64,
) -> Result<DecodedSeries, BlockIndexError> {
    let start = series_offset as usize;
    let mut pos = start;
    let len = read_uvarint(bytes, &mut pos)? as usize;
    let body_start = pos;
    let body_end = body_start
        .checked_add(len)
        .ok_or_else(|| BlockIndexError::Series("series length overflow".to_string()))?;
    let crc_end = body_end
        .checked_add(4)
        .ok_or_else(|| BlockIndexError::Series("series crc overflow".to_string()))?;
    if crc_end > bytes.len() {
        return Err(BlockIndexError::Series("series past end".to_string()));
    }
    let expected = be32(&bytes[body_end..crc_end]);
    let actual = crc32c::crc32c(&bytes[body_start..body_end]);
    if expected != actual {
        return Err(BlockIndexError::Checksum { expected, actual });
    }
    let body = &bytes[body_start..body_end];
    let mut pos = 0usize;
    let label_count = read_uvarint(body, &mut pos)?;
    let mut labels = Vec::with_capacity(label_count as usize);
    for _ in 0..label_count {
        let name_idx = read_uvarint(body, &mut pos)? as u32;
        let value_idx = read_uvarint(body, &mut pos)? as u32;
        let name = symbols
            .get(name_idx as usize)
            .ok_or(BlockIndexError::UnknownSymbol(name_idx))?;
        let value = symbols
            .get(value_idx as usize)
            .ok_or(BlockIndexError::UnknownSymbol(value_idx))?;
        labels.push((name.clone(), value.clone()));
    }

    let chunk_count = read_uvarint(body, &mut pos)?;
    let mut chunks = Vec::with_capacity(chunk_count as usize);
    if chunk_count > 0 {
        let first_min = read_varint(body, &mut pos)?;
        let first_delta = read_uvarint(body, &mut pos)? as i64;
        let first_ref = read_uvarint(body, &mut pos)?;
        let mut min_time = first_min;
        let mut max_time = first_min.wrapping_add(first_delta);
        let mut ref_id = first_ref;
        chunks.push(ChunkMeta {
            ref_id,
            min_time,
            max_time,
            chunk: ChunkData::for_test(ChunkEncoding::Xor, 0),
        });
        let mut prev_max = max_time;
        for _ in 1..chunk_count {
            let delta_min = read_uvarint(body, &mut pos)? as i64;
            let delta_max = read_uvarint(body, &mut pos)? as i64;
            min_time = prev_max.wrapping_add(delta_min);
            max_time = min_time.wrapping_add(delta_max);
            ref_id = ref_id.wrapping_add(read_varint(body, &mut pos)? as u64);
            chunks.push(ChunkMeta {
                ref_id,
                min_time,
                max_time,
                chunk: ChunkData::for_test(ChunkEncoding::Xor, 0),
            });
            prev_max = max_time;
        }
    }
    Ok((labels, chunks))
}

fn all_postings_from_table(bytes: &[u8], toc: &Toc) -> Result<Vec<u64>, BlockIndexError> {
    let start = toc.postings_table as usize;
    let len_bytes = bytes
        .get(start..start + 4)
        .ok_or_else(|| BlockIndexError::Postings("missing postings table length".to_string()))?;
    let table_len = be32(len_bytes) as usize;
    let payload_start = start + 4;
    let payload_end = payload_start
        .checked_add(table_len)
        .ok_or_else(|| BlockIndexError::Postings("postings table overflow".to_string()))?;
    let crc_end = payload_end + 4;
    if crc_end > bytes.len() {
        return Err(BlockIndexError::Postings(
            "postings table past end".to_string(),
        ));
    }
    let expected = be32(&bytes[payload_end..crc_end]);
    let actual = crc32c::crc32c(&bytes[payload_start..payload_end]);
    if expected != actual {
        return Err(BlockIndexError::Checksum { expected, actual });
    }
    let payload = &bytes[payload_start..payload_end];
    if payload.len() < 4 {
        return Err(BlockIndexError::Postings(
            "postings table payload too short".to_string(),
        ));
    }
    let count = be32(&payload[..4]) as usize;
    let mut pos = 4usize;
    let mut all_offsets = Vec::new();
    for _ in 0..count {
        let key_count = read_uvarint(payload, &mut pos)?;
        if key_count != 2 {
            return Err(BlockIndexError::Postings(format!(
                "expected 2 keys, got {key_count}"
            )));
        }
        let name = read_uvarint_bytes(payload, &mut pos)?;
        let value = read_uvarint_bytes(payload, &mut pos)?;
        let offset = read_uvarint(payload, &mut pos)?;
        if name.is_empty() && value.is_empty() {
            all_offsets.push(offset);
        }
    }
    let mut result = Vec::new();
    for offset in all_offsets {
        let raw = bytes
            .get(offset as usize..)
            .ok_or_else(|| BlockIndexError::Postings("postings offset past end".to_string()))?;
        let mut pos = 0usize;
        let len = read_uvarint(raw, &mut pos)? as usize;
        let end = pos + len;
        let body = raw
            .get(pos..end)
            .ok_or_else(|| BlockIndexError::Postings("postings body past end".to_string()))?;
        let mut pos = 0usize;
        let n = be32(&body[pos..pos + 4]) as usize;
        pos += 4;
        for _ in 0..n {
            result.push(be32(&body[pos..pos + 4]) as u64);
            pos += 4;
        }
    }
    Ok(result)
}

/// Ported from block.readIndexSymbolTableSize.
pub fn read_index_symbol_table_size(path: impl AsRef<Path>) -> Result<u64, BlockIndexError> {
    let bytes = fs::read(path)?;
    let toc = read_toc(&bytes)?;
    if toc.series <= toc.symbols {
        return Err(BlockIndexError::InvalidToc(format!(
            "series offset ({}) before symbols offset ({})",
            toc.series, toc.symbols
        )));
    }
    Ok(toc.series - toc.symbols)
}

/// Ported from block.GatherBlockHealthStats.
pub fn gather_block_health_stats(
    block_dir: impl AsRef<Path>,
    min_time: i64,
    max_time: i64,
    check_chunks: bool,
) -> Result<HealthStats, BlockIndexError> {
    let block_dir = block_dir.as_ref();
    let index_path = block_dir.join(INDEX_FILENAME);
    let bytes = fs::read(&index_path).map_err(|e| BlockIndexError::OpenIndex(e.to_string()))?;
    let toc = read_toc(&bytes)?;
    let version = *bytes
        .get(4)
        .ok_or_else(|| BlockIndexError::OpenIndex("missing version".to_string()))?;
    let mut stats = HealthStats {
        index_format: version,
        ..Default::default()
    };
    stats.symbol_table_size = {
        if toc.series <= toc.symbols {
            return Err(BlockIndexError::InvalidToc(format!(
                "series offset ({}) before symbols offset ({})",
                toc.series, toc.symbols
            )));
        }
        toc.series - toc.symbols
    };
    let symbols = read_symbols(&bytes, &toc)?;
    let postings = all_postings_from_table(&bytes, &toc)?;
    let chunks_data = if check_chunks {
        Some(read_chunks_dir(&block_dir.join(CHUNKS_DIRNAME))?)
    } else {
        None
    };

    let mut last_labels: Vec<(String, String)> = Vec::new();
    for id in postings {
        let (labels, mut chunks) =
            read_series_entry(&bytes, &symbols, id * SERIES_BYTE_ALIGN as u64)?;
        stats.total_series += 1;
        if labels.is_empty() {
            return Err(BlockIndexError::EmptyLabels(id));
        }
        if !last_labels.is_empty() && labels <= last_labels {
            return Err(BlockIndexError::OutOfOrderSeries {
                current: format!("{labels:?}"),
                previous: format!("{last_labels:?}"),
            });
        }
        let mut last_name = String::new();
        for (idx, (name, _)) in labels.iter().enumerate() {
            if idx > 0 && name < &last_name {
                stats.out_of_order_labels += 1;
            }
            last_name = name.clone();
        }
        if chunks.is_empty() {
            return Err(BlockIndexError::EmptyChunks(id));
        }

        if let Some(all_chunks) = &chunks_data {
            for chunk in &mut chunks {
                let raw = all_chunks
                    .iter()
                    .find(|c| c.ref_id == chunk.ref_id)
                    .ok_or_else(|| {
                        BlockIndexError::Chunk(format!("chunk ref {} not found", chunk.ref_id))
                    })?;
                chunk.chunk = raw.chunk.clone();
                verify_chunk(chunk)?;
            }
        }

        let mut out_of_order = 0i64;
        for i in 0..chunks.len() {
            let c = &chunks[i];
            if c.min_time < min_time || c.max_time > max_time {
                stats.outside_chunks += 1;
                if c.min_time > max_time || c.max_time < min_time {
                    stats.complete_outside_chunks += 1;
                } else if c.min_time == max_time {
                    stats.issue_347_outside_chunks += 1;
                }
            }
            if i == 0 {
                continue;
            }
            let prev = &chunks[i - 1];
            if c.min_time > prev.max_time {
                continue;
            }
            if c.min_time == prev.min_time && c.max_time == prev.max_time {
                stats.duplicated_chunks += 1;
                continue;
            }
            out_of_order += 1;
        }
        if out_of_order > 0 {
            stats.out_of_order_series += 1;
            stats.out_of_order_chunks += out_of_order;
        }
        last_labels = labels;
    }
    Ok(stats)
}

fn read_chunks_dir(dir: &Path) -> Result<Vec<ChunkMeta>, BlockIndexError> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Ok(seq) = name.parse::<u32>() {
            files.push((seq, entry.path()));
        }
    }
    files.sort_by_key(|(seq, _)| *seq);
    let mut result = Vec::new();
    for (idx, (_, path)) in files.into_iter().enumerate() {
        let bytes = fs::read(path)?;
        if bytes.len() < 8 {
            return Err(BlockIndexError::Chunk(
                "segment header too short".to_string(),
            ));
        }
        if be32(&bytes[..4]) != 0x85BD_40DD {
            return Err(BlockIndexError::Chunk(
                "invalid chunk segment magic".to_string(),
            ));
        }
        let mut pos = 8usize;
        while pos < bytes.len() {
            let mut vp = pos;
            let data_len = read_uvarint(&bytes, &mut vp)? as usize;
            if vp >= bytes.len() {
                break;
            }
            let encoding = ChunkEncoding::from_u8(bytes[vp])?;
            let data_start = vp + 1;
            let data_end = data_start + data_len;
            let crc_end = data_end + 4;
            if crc_end > bytes.len() {
                return Err(BlockIndexError::Chunk("chunk past segment end".to_string()));
            }
            let expected = be32(&bytes[data_end..crc_end]);
            let actual = crc32c::crc32c(&bytes[vp..data_end]);
            if expected != actual {
                return Err(BlockIndexError::Checksum { expected, actual });
            }
            let chunk = ChunkData::from_encoded(encoding, bytes[data_start..data_end].to_vec())?;
            result.push(ChunkMeta {
                ref_id: ((idx as u64) << 32) | pos as u64,
                min_time: 0,
                max_time: 0,
                chunk,
            });
            pos = crc_end;
        }
    }
    Ok(result)
}

fn verify_chunk(chunk: &ChunkMeta) -> Result<(), BlockIndexError> {
    if chunk.chunk.data.is_empty() {
        return Err(BlockIndexError::Chunk(format!(
            "empty chunk {}",
            chunk.ref_id
        )));
    }
    if chunk.chunk.num_samples == 0 {
        return Err(BlockIndexError::Chunk(format!(
            "no samples found in chunk {}",
            chunk.ref_id
        )));
    }
    Ok(())
}

/// Ported from block.VerifyBlock.
pub fn verify_block(
    block_dir: impl AsRef<Path>,
    min_time: i64,
    max_time: i64,
    check_chunks: bool,
) -> Result<(), BlockIndexError> {
    let stats = gather_block_health_stats(block_dir, min_time, max_time, check_chunks)?;
    match stats.any_err() {
        Some(err) => Err(BlockIndexError::Toc(err)),
        None => Ok(()),
    }
}

/// Ported from block.updateStats.
pub fn update_stats(stats: &mut BlockStats, series: u64, chunks: &[ChunkMeta]) {
    stats.num_series += series;
    stats.num_chunks += chunks.len() as u64;
    for chunk in chunks {
        stats.num_samples += chunk.chunk.num_samples;
        if chunk.chunk.encoding.is_histogram() {
            stats.num_histogram_samples += chunk.chunk.num_samples;
        } else {
            stats.num_float_samples += chunk.chunk.num_samples;
        }
    }
}

/// Writes a complete Prometheus TSDB block from in-memory series. Used by rewrite and tests.
pub fn write_block(
    dir: impl AsRef<Path>,
    meta: &BlockMeta,
    series: &mut [SeriesEntry],
) -> Result<(), BlockIndexError> {
    let dir = dir.as_ref();
    fs::create_dir_all(dir.join(CHUNKS_DIRNAME))?;
    for entry in series.iter() {
        let mut prev = None;
        for chunk in &entry.chunks {
            if chunk.max_time < chunk.min_time {
                return Err(BlockIndexError::Series(
                    "invalid chunk time range".to_string(),
                ));
            }
            if let Some(prev) = prev {
                if chunk.min_time <= prev {
                    return Err(BlockIndexError::Series("chunks overlap".to_string()));
                }
            }
            prev = Some(chunk.max_time);
        }
    }
    series.sort_by(|a, b| a.labels.cmp(&b.labels));

    let mut symbols: Vec<String> = Vec::new();
    for entry in series.iter() {
        for (name, value) in &entry.labels {
            symbols.push(name.clone());
            symbols.push(value.clone());
        }
    }
    symbols.sort();
    symbols.dedup();

    // Write chunks segment and update refs.
    let mut chunk_bytes = Vec::new();
    chunk_bytes.extend_from_slice(&0x85BD_40DDu32.to_be_bytes());
    chunk_bytes.push(1);
    chunk_bytes.extend_from_slice(&[0, 0, 0]);
    for entry in series.iter_mut() {
        for chunk in &mut entry.chunks {
            let offset = chunk_bytes.len();
            let data = &chunk.chunk.data;
            write_uvarint(&mut chunk_bytes, data.len() as u64);
            let encoding_offset = chunk_bytes.len();
            chunk_bytes.push(chunk.chunk.encoding.as_u8());
            chunk_bytes.extend_from_slice(data);
            let crc = crc32c::crc32c(&chunk_bytes[encoding_offset..]);
            chunk_bytes.extend_from_slice(&crc.to_be_bytes());
            chunk.ref_id = offset as u64;
        }
    }
    fs::write(dir.join(CHUNKS_DIRNAME).join("000001"), &chunk_bytes)?;

    let mut index = Vec::new();
    index.extend_from_slice(&MAGIC_INDEX.to_be_bytes());
    index.push(INDEX_FORMAT_V2);

    let symbols_offset = index.len() as u64;
    let mut symbol_body = Vec::new();
    symbol_body.extend_from_slice(&(symbols.len() as u32).to_be_bytes());
    for symbol in &symbols {
        write_uvarint(&mut symbol_body, symbol.len() as u64);
        symbol_body.extend_from_slice(symbol.as_bytes());
    }
    index.extend_from_slice(&((symbol_body.len()) as u32).to_be_bytes());
    let symbol_crc = crc32c::crc32c(&symbol_body);
    index.extend_from_slice(&symbol_body);
    index.extend_from_slice(&symbol_crc.to_be_bytes());

    let series_offset = index.len() as u64;
    let mut all_series_ids = Vec::new();
    let symbol_index =
        |s: &str| -> u32 { symbols.binary_search(&s.to_string()).unwrap_or(0) as u32 };
    let mut series_bodies = Vec::new();
    for (idx, entry) in series.iter().enumerate() {
        while index.len() % SERIES_BYTE_ALIGN != 0 {
            index.push(0);
        }
        let id = (index.len() / SERIES_BYTE_ALIGN) as u64;
        all_series_ids.push(id);
        let mut body = Vec::new();
        write_uvarint(&mut body, entry.labels.len() as u64);
        for (name, value) in &entry.labels {
            write_uvarint(&mut body, symbol_index(name) as u64);
            write_uvarint(&mut body, symbol_index(value) as u64);
        }
        write_uvarint(&mut body, entry.chunks.len() as u64);
        if let Some(first) = entry.chunks.first() {
            write_varint(&mut body, first.min_time);
            write_uvarint(
                &mut body,
                first.max_time.wrapping_sub(first.min_time) as u64,
            );
            write_uvarint(&mut body, first.ref_id);
            let mut prev_max = first.max_time;
            let mut prev_ref = first.ref_id as i64;
            for chunk in &entry.chunks[1..] {
                write_uvarint(&mut body, chunk.min_time.wrapping_sub(prev_max) as u64);
                write_uvarint(
                    &mut body,
                    chunk.max_time.wrapping_sub(chunk.min_time) as u64,
                );
                write_varint(&mut body, chunk.ref_id as i64 - prev_ref);
                prev_max = chunk.max_time;
                prev_ref = chunk.ref_id as i64;
            }
        }
        let mut framed = Vec::new();
        write_uvarint(&mut framed, body.len() as u64);
        framed.extend_from_slice(&body);
        let crc = crc32c::crc32c(&body);
        framed.extend_from_slice(&crc.to_be_bytes());
        index.extend_from_slice(&framed);
        series_bodies.push((idx, id));
    }

    let label_indices = index.len() as u64;
    while index.len() % 4 != 0 {
        index.push(0);
    }
    let postings_offset = index.len() as u64;
    let mut all_postings = Vec::new();
    all_postings.extend_from_slice(&(all_series_ids.len() as u32).to_be_bytes());
    for id in &all_series_ids {
        all_postings.extend_from_slice(&(*id as u32).to_be_bytes());
    }
    let all_postings_crc = crc32c::crc32c(&all_postings);
    let mut raw_postings = Vec::new();
    write_uvarint(&mut raw_postings, all_postings.len() as u64);
    raw_postings.extend_from_slice(&all_postings);
    raw_postings.extend_from_slice(&all_postings_crc.to_be_bytes());
    index.extend_from_slice(&raw_postings);

    let label_indices_table = index.len() as u64;
    let postings_table = index.len() as u64;
    let mut table_body = Vec::new();
    table_body.extend_from_slice(&1u32.to_be_bytes());
    write_uvarint(&mut table_body, 2);
    write_uvarint(&mut table_body, 0);
    write_uvarint(&mut table_body, 0);
    write_uvarint(&mut table_body, postings_offset);
    let mut table = Vec::new();
    table.extend_from_slice(&(table_body.len() as u32).to_be_bytes());
    table.extend_from_slice(&table_body);
    let table_crc = crc32c::crc32c(&table_body);
    table.extend_from_slice(&table_crc.to_be_bytes());
    index.extend_from_slice(&table);

    let toc = [
        symbols_offset,
        series_offset,
        label_indices,
        label_indices_table,
        postings_offset,
        postings_table,
    ];
    for value in toc {
        index.extend_from_slice(&value.to_be_bytes());
    }
    let toc_crc = crc32c::crc32c(&index[index.len() - 48..]);
    index.extend_from_slice(&toc_crc.to_be_bytes());

    let index_path = dir.join(INDEX_FILENAME);
    fs::write(&index_path, &index)?;
    meta.write_to_dir(dir)?;
    Ok(())
}

fn write_uvarint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn write_varint(out: &mut Vec<u8>, value: i64) {
    let mut ux = (value as u64) << 1;
    if value < 0 {
        ux = !ux;
    }
    write_uvarint(out, ux);
}

/// Reads all series and raw chunk payloads from a block written by write_block or Go TSDB.
pub fn read_block_series(dir: impl AsRef<Path>) -> Result<Vec<SeriesEntry>, BlockIndexError> {
    let dir = dir.as_ref();
    let bytes = fs::read(dir.join(INDEX_FILENAME))?;
    let toc = read_toc(&bytes)?;
    let symbols = read_symbols(&bytes, &toc)?;
    let ids = all_postings_from_table(&bytes, &toc)?;
    let chunk_metas = read_chunks_dir(&dir.join(CHUNKS_DIRNAME))?;
    let mut result = Vec::new();
    for id in ids {
        let (labels, mut chunks) =
            read_series_entry(&bytes, &symbols, id * SERIES_BYTE_ALIGN as u64)?;
        for chunk in &mut chunks {
            let raw = chunk_metas
                .iter()
                .find(|c| c.ref_id == chunk.ref_id)
                .ok_or_else(|| {
                    BlockIndexError::Chunk(format!("chunk ref {} not found", chunk.ref_id))
                })?;
            chunk.chunk = raw.chunk.clone();
        }
        result.push(SeriesEntry { labels, chunks });
    }
    Ok(result)
}

/// Ported from block.rewrite (the subset used by Rewrite tests and callers): copy chunks
/// unless the ignore predicate rejects them, then rebuild the index and stats.
pub fn rewrite(
    source_dir: impl AsRef<Path>,
    dest_dir: impl AsRef<Path>,
    meta: &mut BlockMeta,
    mut ignore: impl FnMut(&ChunkMeta) -> bool,
) -> Result<(), BlockIndexError> {
    let mut series = read_block_series(source_dir)?;
    let mut kept_series = Vec::new();
    for mut entry in series.drain(..) {
        entry.chunks.retain(|chunk| !ignore(chunk));
        if !entry.chunks.is_empty() {
            kept_series.push(entry);
        }
    }
    meta.stats = BlockStats::default();
    for entry in &kept_series {
        update_stats(&mut meta.stats, 1, &entry.chunks);
    }
    write_block(dest_dir, meta, &mut kept_series)
}

/// Ported from block.IgnoreCompleteOutsideChunk.
pub fn ignore_complete_outside_chunk(min_time: i64, max_time: i64, chunk: &ChunkMeta) -> bool {
    chunk.min_time > max_time || chunk.max_time < min_time
}

/// Ported from block.IgnoreIssue347OutsideChunk.
pub fn ignore_issue_347_outside_chunk(max_time: i64, chunk: &ChunkMeta) -> bool {
    chunk.min_time == max_time
}

/// Ported from block.IgnoreDuplicateOutsideChunk.
pub fn ignore_duplicate_outside_chunk(
    last: Option<&ChunkMeta>,
    current: &ChunkMeta,
) -> Result<bool, BlockIndexError> {
    let Some(last) = last else {
        return Ok(false);
    };
    if current.min_time > last.max_time {
        return Ok(false);
    }
    if current.min_time != last.min_time || current.max_time != last.max_time {
        return Err(BlockIndexError::Series(format!(
            "non-sequential chunks not equal: [{}, {}] and [{}, {}]",
            last.min_time, last.max_time, current.min_time, current.max_time
        )));
    }
    if last.chunk.data != current.chunk.data {
        return Err(BlockIndexError::Series(format!(
            "non-sequential chunks not equal: {last:?} and {current:?}"
        )));
    }
    Ok(true)
}

/// Public convenience for callers that need chunk files from a block directory.
pub fn block_chunks(dir: impl AsRef<Path>) -> Result<Vec<ChunkMeta>, BlockIndexError> {
    read_chunks_dir(&dir.as_ref().join(CHUNKS_DIRNAME))
}

/// Helper for tests: get the block ULID from a directory name.
pub fn block_id_from_dir(dir: impl AsRef<Path>) -> Result<Ulid, BlockIndexError> {
    let name = dir
        .as_ref()
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| BlockIndexError::OpenIndex("invalid block dir".to_string()))?;
    Ulid::from_string(name).map_err(|e| BlockIndexError::OpenIndex(e.to_string()))
}

/// Ensure std::io traits remain used when only helper APIs are exercised.
#[allow(dead_code)]
fn _io_marker<R: Read, W: Write>(_: R, _: W) {}

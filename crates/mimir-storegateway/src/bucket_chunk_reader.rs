//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket_chunk_reader.go

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use mimir_proto::storepb::chunk::Encoding as ProtoEncoding;
use mimir_proto::storepb::{AggrChunk, Chunk};
use ulid::Ulid;

use crate::bucket::{check_canceled, BucketReader, CancelFn};
use crate::stats::{QueryStats, SafeQueryStats};

/// Go: maxChunkDataLen.
pub const MAX_CHUNK_DATA_LEN: usize = 512 * 1024 * 1024;
pub const CHUNK_ENCODING_SIZE: usize = 1;
pub const CRC32_SIZE: usize = 4;
pub const CHUNK_BYTES_SLAB_SIZE: usize = 16 * 1024;
pub const SERIES_CHUNKS_SLAB_SIZE: usize = 4 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LoadIdx {
    pub offset: u32,
    pub length: u32,
    pub series_entry: usize,
    pub chunk_entry: usize,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SeriesChunks {
    pub labels: mimir_tsdb::labels::Labels,
    pub chunks: Vec<AggrChunk>,
}

pub type ChunkRangeReader = dyn Fn(&str, u64, u64) -> io::Result<Vec<u8>> + Send + Sync;

/// Go: bucketChunkReader. Reads persisted chunk segments from object storage.
pub struct BucketChunkReader {
    pub block_id: Ulid,
    pub chunk_objects: Vec<String>,
    pub reader: Arc<dyn BucketReader>,
    pub partitioner: Arc<dyn crate::partitioner::Partitioner>,
    pub partitioners: Option<Arc<crate::partitioner::BlockPartitioners>>,
    pub to_load: Vec<Vec<LoadIdx>>,
    pub chunk_counter: AtomicI64,
    /// Set by `BucketBlock::chunk_reader`: the reader holds one pending-reader count on the
    /// block, released when the reader is dropped.
    pub block: Option<Arc<crate::bucket::BucketBlock>>,
}

impl Drop for BucketChunkReader {
    fn drop(&mut self) {
        if let Some(block) = self.block.take() {
            block.release_reader();
        }
    }
}

impl BucketChunkReader {
    pub fn new(block_id: Ulid, chunk_objects: Vec<String>, reader: Arc<dyn BucketReader>) -> Self {
        Self {
            block_id,
            chunk_objects,
            reader,
            partitioner: Arc::new(crate::partitioner::GapBasedPartitioner::new(0, None)),
            partitioners: None,
            to_load: Vec::new(),
            chunk_counter: AtomicI64::new(-1),
            block: None,
        }
    }

    pub fn reset(&mut self) {
        for loads in &mut self.to_load {
            loads.clear();
        }
    }

    pub fn add_load(
        &mut self,
        id: u64,
        series_entry: usize,
        chunk_entry: usize,
        length: u32,
    ) -> Result<(), String> {
        let seq = (id >> 32) as usize;
        let off = id as u32;
        if seq >= self.chunk_objects.len() {
            return Err(format!("reference sequence {seq} out of range"));
        }
        if self.to_load.len() <= seq {
            self.to_load.resize(seq + 1, Vec::new());
        }
        self.to_load[seq].push(LoadIdx {
            offset: off,
            length: length.max(5),
            series_entry,
            chunk_entry,
        });
        Ok(())
    }

    pub fn load(
        &mut self,
        result: &mut [SeriesChunks],
        stats: &SafeQueryStats,
    ) -> Result<(), String> {
        self.load_with_cancel(result, stats, &|| false)
    }

    pub fn load_with_cancel(
        &mut self,
        result: &mut [SeriesChunks],
        stats: &SafeQueryStats,
        is_canceled: &CancelFn,
    ) -> Result<(), String> {
        check_canceled(is_canceled)?;
        let mut local = QueryStats::default();
        let mut to_load = std::mem::take(&mut self.to_load);
        for (seq, loads) in to_load.iter_mut().enumerate() {
            loads.sort_by_key(|l| l.offset);
            if loads.is_empty() {
                continue;
            }
            let parts = match &self.partitioners {
                Some(p) => p.chunks.partition(loads.len(), &|i| {
                    let l = &loads[i];
                    (l.offset as u64, l.offset as u64 + l.length as u64)
                }),
                None => self.partitioner.partition(loads.len(), &|i| {
                    let l = &loads[i];
                    (l.offset as u64, l.offset as u64 + l.length as u64)
                }),
            };
            for part in parts {
                check_canceled(is_canceled)?;
                self.load_chunks(
                    seq,
                    &part,
                    &loads[part.elem_rng[0]..part.elem_rng[1]],
                    result,
                    &mut local,
                )?;
                check_canceled(is_canceled)?;
            }
        }
        self.to_load = to_load;
        stats.merge(&local);
        Ok(())
    }

    fn load_chunks(
        &self,
        seq: usize,
        part: &crate::partitioner::Part,
        loads: &[LoadIdx],
        result: &mut [SeriesChunks],
        stats: &mut QueryStats,
    ) -> Result<(), String> {
        let name = self
            .chunk_objects
            .get(seq)
            .ok_or_else(|| format!("unknown segment file for index {seq}"))?;
        stats.chunks_fetched += loads.len();
        stats.chunks_fetched_size_sum += (part.end - part.start) as usize;
        let bytes = self
            .reader
            .read_range(name, part.start, part.end - part.start)
            .map_err(|e| format!("get range reader: {e}"))?;
        for (i, load) in loads.iter().enumerate() {
            let relative = load.offset as u64 - part.start;
            let mut cursor = relative as usize;
            let (data_len, n) =
                read_uvarint(&bytes[cursor..]).map_err(|e| format!("parsing chunk length: {e}"))?;
            cursor += n;
            if data_len > MAX_CHUNK_DATA_LEN as u64 {
                return Err(format!("chunk seq {seq}: parsed data length {data_len} exceeds expected maximum chunk size {MAX_CHUNK_DATA_LEN}"));
            }
            let full_len = CHUNK_ENCODING_SIZE + data_len as usize + CRC32_SIZE;
            let mut chunk = vec![0u8; full_len];
            let available = bytes.len().saturating_sub(cursor);
            let copied = available.min(full_len);
            chunk[..copied].copy_from_slice(&bytes[cursor..cursor + copied]);
            if copied < full_len {
                let chunks_left = loads.len() - 1 - i;
                if chunks_left != 0 {
                    return Err(format!("underread with {chunks_left} more remaining chunks in seq {seq} start {} end {}", part.start, part.end));
                }
                let start = part.start + cursor as u64 + copied as u64;
                let rest = self
                    .reader
                    .read_range(name, start, (full_len - copied) as u64)
                    .map_err(|e| {
                        format!(
                            "refetching chunk seq {seq} offset {:#x} length {}: {e}",
                            load.offset, load.length
                        )
                    })?;
                if rest.len() < full_len - copied {
                    return Err("read refetched chunk: unexpected EOF".to_string());
                }
                chunk[copied..].copy_from_slice(&rest[..full_len - copied]);
                stats.chunks_refetched += 1;
                stats.chunks_refetched_size_sum += full_len - copied;
            }
            let verify = self.chunk_counter.fetch_add(1, Ordering::SeqCst) + 1;
            if verify % 128 == 0 {
                populate_checksummed_chunk(
                    &mut result[load.series_entry].chunks[load.chunk_entry],
                    &chunk,
                )?;
            } else {
                populate_chunk(
                    &mut result[load.series_entry].chunks[load.chunk_entry],
                    &chunk[..CHUNK_ENCODING_SIZE + data_len as usize],
                )?;
            }
            stats.chunks_touched += 1;
            stats.chunks_touched_size_sum +=
                n + CHUNK_ENCODING_SIZE + data_len as usize + CRC32_SIZE;
        }
        Ok(())
    }
}

fn read_uvarint(mut b: &[u8]) -> io::Result<(u64, usize)> {
    let mut x = 0u64;
    let mut s = 0u32;
    for i in 0..10 {
        if b.is_empty() {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EOF"));
        }
        let c = b[0];
        b = &b[1..];
        if c < 0x80 {
            if i == 9 && c > 1 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "varint overflow",
                ));
            }
            return Ok((x | ((c as u64) << s), i + 1));
        }
        x |= ((c & 0x7f) as u64) << s;
        s += 7;
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "varint overflow",
    ))
}

fn chunk_encoding(byte: u8) -> Result<ProtoEncoding, String> {
    match byte {
        1 => Ok(ProtoEncoding::Chunk_XOR),
        2 => Ok(ProtoEncoding::Chunk_Histogram),
        3 => Ok(ProtoEncoding::Chunk_FloatHistogram),
        4 => Ok(ProtoEncoding::Chunk_XOR2),
        5 => Ok(ProtoEncoding::Chunk_HistogramST),
        6 => Ok(ProtoEncoding::Chunk_FloatHistogramST),
        other => Err(format!("unsupported chunk encoding {other}")),
    }
}

/// Go: populateChunk.
pub fn populate_chunk(out: &mut AggrChunk, encoding_and_data: &[u8]) -> Result<(), String> {
    if encoding_and_data.is_empty() {
        return Err("empty chunk".to_string());
    }
    out.raw = Chunk {
        r#type: chunk_encoding(encoding_and_data[0])? as i32,
        data: Bytes::copy_from_slice(&encoding_and_data[1..]),
    };
    Ok(())
}

/// Go: populateChecksummedChunk.
pub fn populate_checksummed_chunk(out: &mut AggrChunk, full: &[u8]) -> Result<(), String> {
    if full.len() < CRC32_SIZE {
        return Err(format!(
            "buffer too small to contain checksum: {} bytes",
            full.len()
        ));
    }
    let split = full.len() - CRC32_SIZE;
    populate_chunk(out, &full[..split])?;
    let expected = u32::from_be_bytes(full[split..].try_into().unwrap_or([0; 4]));
    let actual = crc32c::crc32c(&full[..split]);
    if actual != expected {
        return Err(format!(
            "chunk crc32 mismatch expected {expected:x}, got {actual:x}"
        ));
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct InMemoryBucketReader {
    pub objects: HashMap<String, Bytes>,
    pub reads: Arc<std::sync::Mutex<Vec<(String, u64, u64)>>>,
}

impl InMemoryBucketReader {
    pub fn new(objects: HashMap<String, Bytes>) -> Self {
        Self {
            objects,
            reads: Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }
}

impl BucketReader for InMemoryBucketReader {
    fn read_range(&self, name: &str, offset: u64, length: u64) -> io::Result<Vec<u8>> {
        if let Ok(mut reads) = self.reads.lock() {
            reads.push((name.to_string(), offset, length));
        }
        let data = self
            .objects
            .get(name)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "not found"))?;
        let start = (offset as usize).min(data.len());
        let end = ((offset + length) as usize).min(data.len());
        Ok(data[start..end].to_vec())
    }
}

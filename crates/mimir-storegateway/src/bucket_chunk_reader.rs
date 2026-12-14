//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket_chunk_reader.go

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};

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
        self.load_inner(result, stats, None)
    }

    pub fn load_with_cancel(
        &mut self,
        result: &mut [SeriesChunks],
        stats: &SafeQueryStats,
        is_canceled: &CancelFn,
    ) -> Result<(), String> {
        self.load_inner(result, stats, Some(is_canceled))
    }

    fn load_inner(
        &mut self,
        result: &mut [SeriesChunks],
        stats: &SafeQueryStats,
        is_canceled: Option<&CancelFn>,
    ) -> Result<(), String> {
        if let Some(is_canceled) = is_canceled {
            check_canceled(is_canceled)?;
        }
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
                if let Some(is_canceled) = is_canceled {
                    check_canceled(is_canceled)?;
                }
                self.load_chunks(
                    seq,
                    &part,
                    &loads[part.elem_rng[0]..part.elem_rng[1]],
                    result,
                    &mut local,
                    is_canceled,
                )?;
                if let Some(is_canceled) = is_canceled {
                    check_canceled(is_canceled)?;
                }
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
        is_canceled: Option<&CancelFn>,
    ) -> Result<(), String> {
        let name = self
            .chunk_objects
            .get(seq)
            .ok_or_else(|| format!("unknown segment file for index {seq}"))?;
        stats.chunks_fetched += loads.len();
        stats.chunks_fetched_size_sum += (part.end - part.start) as usize;
        let bytes = read_range_cancelable(
            &self.reader,
            name,
            part.start,
            part.end - part.start,
            is_canceled,
        )?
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
                let rest = read_range_cancelable(
                    &self.reader,
                    name,
                    start,
                    (full_len - copied) as u64,
                    is_canceled,
                )?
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

const CANCEL_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(5);
const PERMIT_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);
const MAX_INFLIGHT_CHUNK_READS: usize = 128;

static CHUNK_READ_PERMITS: ChunkReadPermits = ChunkReadPermits::new(MAX_INFLIGHT_CHUNK_READS);

/// Bounds the detached range-read threads, which outlive a canceled caller.
struct ChunkReadPermits {
    inflight: Mutex<usize>,
    released: Condvar,
    max: usize,
}

struct ChunkReadPermit {
    permits: &'static ChunkReadPermits,
}

impl ChunkReadPermits {
    const fn new(max: usize) -> Self {
        Self {
            inflight: Mutex::new(0),
            released: Condvar::new(),
            max,
        }
    }

    fn acquire(&'static self, is_canceled: &CancelFn) -> Result<ChunkReadPermit, String> {
        let mut inflight = self.inflight.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            check_canceled(is_canceled)?;
            if *inflight < self.max {
                *inflight += 1;
                return Ok(ChunkReadPermit { permits: self });
            }
            inflight = self
                .released
                .wait_timeout(inflight, PERMIT_POLL_INTERVAL)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

impl Drop for ChunkReadPermit {
    fn drop(&mut self) {
        let mut inflight = self
            .permits
            .inflight
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *inflight -= 1;
        drop(inflight);
        self.permits.released.notify_one();
    }
}

/// Runs a blocking range read so a canceled query stops waiting on a stalled object store.
/// The read itself cannot be interrupted: it finishes on its own thread and the result is
/// discarded, but the caller returns (and releases its block pin) as soon as the cancel fires.
/// The read thread keeps its permit until the read actually returns, so canceled queries cannot
/// pile up more than `MAX_INFLIGHT_CHUNK_READS` detached reads.
/// The outer error is the cancellation; the inner one is the read failure.
fn read_range_cancelable(
    reader: &Arc<dyn BucketReader>,
    name: &str,
    offset: u64,
    length: u64,
    is_canceled: Option<&CancelFn>,
) -> Result<io::Result<Vec<u8>>, String> {
    read_range_cancelable_with(&CHUNK_READ_PERMITS, reader, name, offset, length, is_canceled)
}

fn read_range_cancelable_with(
    permits: &'static ChunkReadPermits,
    reader: &Arc<dyn BucketReader>,
    name: &str,
    offset: u64,
    length: u64,
    is_canceled: Option<&CancelFn>,
) -> Result<io::Result<Vec<u8>>, String> {
    let Some(is_canceled) = is_canceled else {
        return Ok(reader.read_range(name, offset, length));
    };
    check_canceled(is_canceled)?;
    let permit = permits.acquire(is_canceled)?;
    let (tx, rx) = std::sync::mpsc::channel();
    let reader = Arc::clone(reader);
    let name = name.to_string();
    std::thread::Builder::new()
        .name("chunk-range-read".to_string())
        .spawn(move || {
            let _permit = permit;
            let _ = tx.send(reader.read_range(&name, offset, length));
        })
        .map_err(|e| format!("spawning range read: {e}"))?;
    loop {
        match rx.recv_timeout(CANCEL_POLL_INTERVAL) {
            Ok(result) => return Ok(result),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => check_canceled(is_canceled)?,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Err("chunk range read thread panicked".to_string())
            }
        }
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};

    use super::*;

    static TEST_PERMITS: ChunkReadPermits = ChunkReadPermits::new(1);

    struct StalledReader {
        release: Arc<AtomicBool>,
        exited: Arc<AtomicBool>,
    }

    impl BucketReader for StalledReader {
        fn read_range(&self, _: &str, _: u64, _: u64) -> io::Result<Vec<u8>> {
            while !self.release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
            self.exited.store(true, Ordering::SeqCst);
            Ok(Vec::new())
        }
    }

    fn inflight() -> usize {
        *TEST_PERMITS
            .inflight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn wait_for(mut condition: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !condition() {
            assert!(Instant::now() < deadline, "condition not reached in time");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn canceled_chunk_read_holds_its_permit_until_the_read_exits() {
        let release = Arc::new(AtomicBool::new(false));
        let exited = Arc::new(AtomicBool::new(false));
        let reader: Arc<dyn BucketReader> = Arc::new(StalledReader {
            release: Arc::clone(&release),
            exited: Arc::clone(&exited),
        });
        let canceled = AtomicBool::new(false);
        let first_canceled = || canceled.load(Ordering::SeqCst);

        std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                read_range_cancelable_with(&TEST_PERMITS, &reader, "x", 0, 1, Some(&first_canceled))
            });
            wait_for(|| inflight() == 1);
            canceled.store(true, Ordering::SeqCst);
            let err = first.join().unwrap().unwrap_err();
            assert_eq!(crate::bucket_stores::ERR_CONTEXT_CANCELED, err);
        });

        assert_eq!(1, inflight(), "the permit must outlive the canceled caller");
        assert!(!exited.load(Ordering::SeqCst));

        let started = Instant::now();
        let second_canceled = || started.elapsed() > Duration::from_millis(50);
        let err = read_range_cancelable_with(&TEST_PERMITS, &reader, "y", 0, 1, Some(&second_canceled))
            .unwrap_err();
        assert_eq!(crate::bucket_stores::ERR_CONTEXT_CANCELED, err);
        assert_eq!(1, inflight(), "a caller canceled while waiting must not take a permit");

        release.store(true, Ordering::SeqCst);
        wait_for(|| inflight() == 0);
        assert!(exited.load(Ordering::SeqCst));
    }
}

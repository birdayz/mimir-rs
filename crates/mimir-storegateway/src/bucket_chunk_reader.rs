//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket_chunk_reader.go

use std::collections::{HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};

use bytes::Bytes;
use mimir_proto::storepb::chunk::Encoding as ProtoEncoding;
use mimir_proto::storepb::{AggrChunk, Chunk};
use ulid::Ulid;

use crate::bucket::{check_canceled, BucketRangeData, BucketReader, CancelFn};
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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ChunkView {
    pub(crate) off: u32,
    pub(crate) len: u32,
    pub(crate) r#type: i32,
}

#[derive(Debug, Default)]
pub(crate) struct ChunkArena {
    pub(crate) data: Vec<u8>,
    pub(crate) views: Vec<ChunkView>,
}

impl ChunkArena {
    pub(crate) fn payload(&self, v: &ChunkView) -> &[u8] {
        &self.data[v.off as usize..v.off as usize + v.len as usize]
    }
}

pub(crate) enum ChunkOut<'a> {
    Aggr(&'a mut [SeriesChunks]),
    Arena(&'a mut ChunkArena),
}

impl<'a> ChunkOut<'a> {
    fn reborrow(&mut self) -> ChunkOut<'_> {
        match self {
            ChunkOut::Aggr(result) => ChunkOut::Aggr(result),
            ChunkOut::Arena(arena) => ChunkOut::Arena(arena),
        }
    }

    fn put(&mut self, load: &LoadIdx, encoding_and_data: &[u8]) -> Result<(), String> {
        match self {
            ChunkOut::Aggr(result) => populate_chunk(
                &mut result[load.series_entry].chunks[load.chunk_entry],
                encoding_and_data,
            ),
            ChunkOut::Arena(arena) => {
                if encoding_and_data.is_empty() {
                    return Err("empty chunk".to_string());
                }
                let r#type = chunk_encoding(encoding_and_data[0])? as i32;
                let payload = &encoding_and_data[1..];
                let off = u32::try_from(arena.data.len())
                    .map_err(|_| "chunk arena exceeds u32::MAX bytes".to_string())?;
                let len = u32::try_from(payload.len())
                    .map_err(|_| "chunk arena exceeds u32::MAX bytes".to_string())?;
                off.checked_add(len)
                    .ok_or_else(|| "chunk arena exceeds u32::MAX bytes".to_string())?;
                if load.chunk_entry >= arena.views.len() {
                    return Err("chunk view index out of range".to_string());
                }
                arena.data.extend_from_slice(payload);
                arena.views[load.chunk_entry] = ChunkView { off, len, r#type };
                Ok(())
            }
        }
    }

    fn put_checksummed(&mut self, load: &LoadIdx, full: &[u8]) -> Result<(), String> {
        if full.len() < CRC32_SIZE {
            return Err(format!(
                "buffer too small to contain checksum: {} bytes",
                full.len()
            ));
        }
        let split = full.len() - CRC32_SIZE;
        self.put(load, &full[..split])?;
        let expected = u32::from_be_bytes(full[split..].try_into().unwrap_or([0; 4]));
        let actual = crc32c::crc32c(&full[..split]);
        if actual != expected {
            return Err(format!(
                "chunk crc32 mismatch expected {expected:x}, got {actual:x}"
            ));
        }
        Ok(())
    }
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
        let n_objects = chunk_objects.len();
        Self {
            block_id,
            chunk_objects,
            reader,
            partitioner: Arc::new(crate::partitioner::GapBasedPartitioner::new(0, None)),
            partitioners: None,
            to_load: vec![Vec::new(); n_objects],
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
        self.load_inner(&mut ChunkOut::Aggr(result), stats, None)
    }

    pub fn load_with_cancel(
        &mut self,
        result: &mut [SeriesChunks],
        stats: &SafeQueryStats,
        is_canceled: &CancelFn,
    ) -> Result<(), String> {
        self.load_inner(&mut ChunkOut::Aggr(result), stats, Some(is_canceled))
    }

    pub(crate) fn load_arena_with_cancel(
        &mut self,
        arena: &mut ChunkArena,
        stats: &SafeQueryStats,
        is_canceled: &CancelFn,
    ) -> Result<(), String> {
        self.load_inner(&mut ChunkOut::Arena(arena), stats, Some(is_canceled))
    }

    fn load_inner(
        &mut self,
        out: &mut ChunkOut<'_>,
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
                    out,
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
        out: &mut ChunkOut<'_>,
        stats: &mut QueryStats,
        is_canceled: Option<&CancelFn>,
    ) -> Result<(), String> {
        let name = self
            .chunk_objects
            .get(seq)
            .ok_or_else(|| format!("unknown segment file for index {seq}"))?;
        stats.chunks_fetched += loads.len();
        stats.chunks_fetched_size_sum += (part.end - part.start) as usize;
        let data = read_range_data_cancelable(
            &self.reader,
            name,
            part.start,
            part.end - part.start,
            is_canceled,
        )?
        .map_err(|e| format!("get range reader: {e}"))?;
        match &data {
            BucketRangeData::Contiguous(bytes) => {
                self.decode_contiguous(seq, name, part, loads, bytes, out, stats, is_canceled)
            }
            BucketRangeData::Subranges {
                start_offset,
                length,
                base_offset,
                subrange_size,
                slices,
            } => self.decode_subranges(
                seq,
                name,
                part,
                loads,
                SubrangeView {
                    start_offset: *start_offset,
                    range_end: start_offset.saturating_add(*length),
                    base_offset: *base_offset,
                    subrange_size: *subrange_size,
                    slices,
                },
                out,
                stats,
                is_canceled,
            ),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn decode_contiguous(
        &self,
        seq: usize,
        name: &str,
        part: &crate::partitioner::Part,
        loads: &[LoadIdx],
        bytes: &Bytes,
        out: &mut ChunkOut<'_>,
        stats: &mut QueryStats,
        is_canceled: Option<&CancelFn>,
    ) -> Result<(), String> {
        let zero_copy = bytes.len() <= ZERO_COPY_MAX_BYTES;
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
            let available = bytes.len().saturating_sub(cursor);
            if available >= full_len {
                let verify = self.chunk_counter.fetch_add(1, Ordering::SeqCst) + 1;
                let mut out = out.reborrow();
                if verify % 128 == 0 {
                    out.put_checksummed(load, &bytes[cursor..cursor + full_len])?;
                } else if let ChunkOut::Aggr(result) = &mut out {
                    let data_start = cursor + CHUNK_ENCODING_SIZE;
                    let data_end = data_start + data_len as usize;
                    let r#type = chunk_encoding(bytes[cursor])? as i32;
                    let data = if zero_copy {
                        bytes.slice(data_start..data_end)
                    } else {
                        Bytes::copy_from_slice(&bytes[data_start..data_end])
                    };
                    result[load.series_entry].chunks[load.chunk_entry].raw = Chunk { r#type, data };
                } else {
                    chunk_encoding(bytes[cursor])?;
                    out.put(
                        load,
                        &bytes[cursor..cursor + CHUNK_ENCODING_SIZE + data_len as usize],
                    )?;
                }
                stats.chunks_touched += 1;
                stats.chunks_touched_size_sum +=
                    n + CHUNK_ENCODING_SIZE + data_len as usize + CRC32_SIZE;
                continue;
            }
            let mut chunk = vec![0u8; full_len];
            let copied = available;
            chunk[..copied].copy_from_slice(&bytes[cursor..cursor + copied]);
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
            let verify = self.chunk_counter.fetch_add(1, Ordering::SeqCst) + 1;
            if verify % 128 == 0 {
                out.put_checksummed(load, &chunk)?;
            } else {
                out.put(load, &chunk[..CHUNK_ENCODING_SIZE + data_len as usize])?;
            }
            stats.chunks_touched += 1;
            stats.chunks_touched_size_sum +=
                n + CHUNK_ENCODING_SIZE + data_len as usize + CRC32_SIZE;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn decode_subranges(
        &self,
        seq: usize,
        name: &str,
        part: &crate::partitioner::Part,
        loads: &[LoadIdx],
        view: SubrangeView<'_>,
        out: &mut ChunkOut<'_>,
        stats: &mut QueryStats,
        is_canceled: Option<&CancelFn>,
    ) -> Result<(), String> {
        let SubrangeView {
            start_offset,
            range_end,
            base_offset,
            subrange_size,
            slices,
        } = view;
        if subrange_size == 0 {
            return Err("invalid zero subrange size".to_string());
        }
        let mut scratch: Vec<u8> = Vec::new();
        for (i, load) in loads.iter().enumerate() {
            let abs_off = load.offset as u64;
            if abs_off < start_offset || abs_off < base_offset {
                return Err(format!(
                    "chunk seq {seq} offset {abs_off} is before the loaded range start {start_offset}"
                ));
            }
            let idx = ((abs_off - base_offset) / subrange_size) as usize;
            let in_slice = ((abs_off - base_offset) % subrange_size) as usize;
            if let Some(slice) = slices.get(idx).filter(|s| in_slice < s.len()) {
                if let Ok((data_len, n)) = read_uvarint(&slice[in_slice..]) {
                    if data_len > MAX_CHUNK_DATA_LEN as u64 {
                        return Err(format!("chunk seq {seq}: parsed data length {data_len} exceeds expected maximum chunk size {MAX_CHUNK_DATA_LEN}"));
                    }
                    let full_len = CHUNK_ENCODING_SIZE + data_len as usize + CRC32_SIZE;
                    let cursor = in_slice + n;
                    if cursor + full_len <= slice.len()
                        && abs_off + (n + full_len) as u64 <= range_end
                    {
                        let verify = self.chunk_counter.fetch_add(1, Ordering::SeqCst) + 1;
                        let mut out = out.reborrow();
                        if verify % 128 == 0 {
                            out.put_checksummed(load, &slice[cursor..cursor + full_len])?;
                        } else {
                            out.put(
                                load,
                                &slice[cursor..cursor + CHUNK_ENCODING_SIZE + data_len as usize],
                            )?;
                        }
                        stats.chunks_touched += 1;
                        stats.chunks_touched_size_sum += n + full_len;
                        continue;
                    }
                }
            }

            scratch.clear();
            read_subrange_bytes(
                base_offset,
                subrange_size,
                range_end,
                slices,
                abs_off,
                10,
                &mut scratch,
            );
            let (data_len, n) =
                read_uvarint(&scratch).map_err(|e| format!("parsing chunk length: {e}"))?;
            if data_len > MAX_CHUNK_DATA_LEN as u64 {
                return Err(format!("chunk seq {seq}: parsed data length {data_len} exceeds expected maximum chunk size {MAX_CHUNK_DATA_LEN}"));
            }
            let full_len = CHUNK_ENCODING_SIZE + data_len as usize + CRC32_SIZE;
            scratch.clear();
            read_subrange_bytes(
                base_offset,
                subrange_size,
                range_end,
                slices,
                abs_off + n as u64,
                full_len,
                &mut scratch,
            );
            if scratch.len() < full_len {
                let chunks_left = loads.len() - 1 - i;
                if chunks_left != 0 {
                    return Err(format!("underread with {chunks_left} more remaining chunks in seq {seq} start {} end {}", part.start, part.end));
                }
                let copied = scratch.len();
                let start = abs_off + n as u64 + copied as u64;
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
                scratch.extend_from_slice(&rest[..full_len - copied]);
                stats.chunks_refetched += 1;
                stats.chunks_refetched_size_sum += full_len - copied;
            }
            let verify = self.chunk_counter.fetch_add(1, Ordering::SeqCst) + 1;
            if verify % 128 == 0 {
                out.put_checksummed(load, &scratch)?;
            } else {
                out.put(load, &scratch[..CHUNK_ENCODING_SIZE + data_len as usize])?;
            }
            stats.chunks_touched += 1;
            stats.chunks_touched_size_sum += n + full_len;
        }
        Ok(())
    }
}

/// Largest range buffer whose chunk payloads may share its allocation; bigger buffers are copied
/// per chunk so a long-lived chunk never pins a multi-MB read.
const ZERO_COPY_MAX_BYTES: usize = 32 * 1024;

struct SubrangeView<'a> {
    start_offset: u64,
    range_end: u64,
    base_offset: u64,
    subrange_size: u64,
    slices: &'a [Vec<u8>],
}

/// Appends up to `max_len` bytes starting at `abs_off` across adjacent subrange slices, stopping
/// at `range_end` or at the end of the available slice data.
fn read_subrange_bytes(
    base_offset: u64,
    subrange_size: u64,
    range_end: u64,
    slices: &[Vec<u8>],
    abs_off: u64,
    max_len: usize,
    dst: &mut Vec<u8>,
) {
    let end = abs_off.saturating_add(max_len as u64).min(range_end);
    let mut pos = abs_off;
    while pos < end {
        let rel = pos - base_offset;
        let idx = (rel / subrange_size) as usize;
        let in_slice = (rel % subrange_size) as usize;
        let Some(slice) = slices.get(idx) else { break };
        if in_slice >= slice.len() {
            break;
        }
        let take = (slice.len() - in_slice).min((end - pos) as usize);
        dst.extend_from_slice(&slice[in_slice..in_slice + take]);
        pos += take as u64;
    }
}

const CANCEL_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(5);
const PERMIT_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);
const MAX_INFLIGHT_CHUNK_READS: usize = 128;

static CHUNK_READ_PERMITS: ChunkReadPermits = ChunkReadPermits::new(MAX_INFLIGHT_CHUNK_READS);

type ChunkReadJob = Box<dyn FnOnce() + Send>;

const CHUNK_READ_WORKER_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

static CHUNK_READ_POOL: ChunkReadPool = ChunkReadPool::new();

struct ChunkReadPoolState {
    queue: VecDeque<ChunkReadJob>,
    idle: usize,
    total: usize,
}

/// Reusable worker threads for range reads; idle workers exit after a quiet period.
struct ChunkReadPool {
    state: Mutex<ChunkReadPoolState>,
    wake: Condvar,
}

impl ChunkReadPool {
    const fn new() -> Self {
        Self {
            state: Mutex::new(ChunkReadPoolState {
                queue: VecDeque::new(),
                idle: 0,
                total: 0,
            }),
            wake: Condvar::new(),
        }
    }

    fn submit(&'static self, job: ChunkReadJob) -> Result<(), String> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.queue.push_back(job);
        if state.queue.len() > state.idle && state.total < MAX_INFLIGHT_CHUNK_READS {
            state.total += 1;
            let spawned = std::thread::Builder::new()
                .name("chunk-range-read".to_string())
                .spawn(move || self.worker());
            if let Err(e) = spawned {
                state.total -= 1;
                state.queue.pop_back();
                return Err(format!("spawning range read: {e}"));
            }
        }
        drop(state);
        self.wake.notify_one();
        Ok(())
    }

    fn worker(&'static self) {
        loop {
            let job = {
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                loop {
                    if let Some(job) = state.queue.pop_front() {
                        break job;
                    }
                    state.idle += 1;
                    let (guard, timeout) = self
                        .wake
                        .wait_timeout(state, CHUNK_READ_WORKER_IDLE_TIMEOUT)
                        .unwrap_or_else(PoisonError::into_inner);
                    state = guard;
                    state.idle -= 1;
                    if timeout.timed_out() && state.queue.is_empty() {
                        state.total -= 1;
                        return;
                    }
                }
            };
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
        }
    }
}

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
    read_range_cancelable_with(
        &CHUNK_READ_PERMITS,
        reader,
        name,
        offset,
        length,
        is_canceled,
    )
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
    let reader = Arc::clone(reader);
    let name = name.to_string();
    run_cancelable(permits, is_canceled, move || {
        reader.read_range(&name, offset, length)
    })
}

/// Same as `read_range_cancelable`, but keeps the subrange slices of a caching bucket intact.
fn read_range_data_cancelable(
    reader: &Arc<dyn BucketReader>,
    name: &str,
    offset: u64,
    length: u64,
    is_canceled: Option<&CancelFn>,
) -> Result<io::Result<BucketRangeData>, String> {
    read_range_data_cancelable_with(
        &CHUNK_READ_PERMITS,
        reader,
        name,
        offset,
        length,
        is_canceled,
    )
}

fn read_range_data_cancelable_with(
    permits: &'static ChunkReadPermits,
    reader: &Arc<dyn BucketReader>,
    name: &str,
    offset: u64,
    length: u64,
    is_canceled: Option<&CancelFn>,
) -> Result<io::Result<BucketRangeData>, String> {
    let Some(is_canceled) = is_canceled else {
        return Ok(reader.read_range_data(name, offset, length));
    };
    let reader = Arc::clone(reader);
    let name = name.to_string();
    run_cancelable(permits, is_canceled, move || {
        reader.read_range_data(&name, offset, length)
    })
}

fn run_cancelable<T: Send + 'static>(
    permits: &'static ChunkReadPermits,
    is_canceled: &CancelFn,
    job: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    check_canceled(is_canceled)?;
    let permit = permits.acquire(is_canceled)?;
    let (tx, rx) = std::sync::mpsc::channel();
    CHUNK_READ_POOL.submit(Box::new(move || {
        let _permit = permit;
        let _ = tx.send(job());
    }))?;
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
#[path = "bucket_chunk_reader_arena_tests.rs"]
mod arena_tests;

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

    fn encoded_chunk(data: &[u8]) -> Vec<u8> {
        let mut body = vec![1u8];
        body.extend_from_slice(data);
        let crc = crc32c::crc32c(&body);
        let mut out = vec![data.len() as u8];
        out.extend_from_slice(&body);
        out.extend_from_slice(&crc.to_be_bytes());
        out
    }

    fn load_all(object: Vec<u8>, loads: &[(u32, u32)]) -> Vec<AggrChunk> {
        let mut objects = HashMap::new();
        objects.insert("000001".to_string(), Bytes::from(object));
        let reader: Arc<dyn BucketReader> = Arc::new(InMemoryBucketReader::new(objects));
        load_with_reader(reader, loads)
    }

    fn load_with_reader(reader: Arc<dyn BucketReader>, loads: &[(u32, u32)]) -> Vec<AggrChunk> {
        let mut cr = BucketChunkReader::new(Ulid::nil(), vec!["000001".to_string()], reader);
        let mut result = vec![SeriesChunks {
            labels: Default::default(),
            chunks: vec![AggrChunk::default(); loads.len()],
        }];
        for (i, (off, len)) in loads.iter().enumerate() {
            cr.add_load(*off as u64, 0, i, *len).unwrap();
        }
        cr.load(&mut result, &SafeQueryStats::default()).unwrap();
        result.remove(0).chunks
    }

    fn encoded_chunk_varint(data: &[u8]) -> Vec<u8> {
        let mut body = vec![1u8];
        body.extend_from_slice(data);
        let crc = crc32c::crc32c(&body);
        let mut out = Vec::new();
        let mut v = data.len() as u64;
        while v >= 0x80 {
            out.push((v as u8 & 0x7f) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
        out.extend_from_slice(&body);
        out.extend_from_slice(&crc.to_be_bytes());
        out
    }

    struct SubrangeReader {
        data: Vec<u8>,
        subrange_size: u64,
    }

    impl BucketReader for SubrangeReader {
        fn read_range(&self, _: &str, offset: u64, length: u64) -> io::Result<Vec<u8>> {
            let len = self.data.len();
            let start = (offset as usize).min(len);
            let end = (offset.saturating_add(length) as usize).min(len);
            Ok(self.data[start..end].to_vec())
        }

        fn read_range_data(
            &self,
            _: &str,
            offset: u64,
            length: u64,
        ) -> io::Result<BucketRangeData> {
            let ss = self.subrange_size;
            let len = self.data.len() as u64;
            let end = offset.saturating_add(length).min(len);
            let start = offset.min(end);
            let base = (start / ss) * ss;
            let mut slices = Vec::new();
            let mut off = base;
            while off < end {
                let e = (off + ss).min(len);
                slices.push(self.data[off as usize..e as usize].to_vec());
                off += ss;
            }
            Ok(BucketRangeData::Subranges {
                start_offset: start,
                length: end - start,
                base_offset: base,
                subrange_size: ss,
                slices,
            })
        }
    }

    fn subrange_load(payloads: &[Vec<u8>], subrange_size: u64) -> Vec<AggrChunk> {
        let mut object = Vec::new();
        let mut loads = Vec::new();
        for p in payloads {
            let enc = encoded_chunk_varint(p);
            loads.push((object.len() as u32, enc.len() as u32));
            object.extend_from_slice(&enc);
        }
        let reader: Arc<dyn BucketReader> = Arc::new(SubrangeReader {
            data: object,
            subrange_size,
        });
        load_with_reader(reader, &loads)
    }

    fn assert_payloads(chunks: &[AggrChunk], payloads: &[Vec<u8>]) {
        assert_eq!(chunks.len(), payloads.len());
        for (chunk, p) in chunks.iter().zip(payloads) {
            assert_eq!(chunk.raw.r#type, ProtoEncoding::Chunk_XOR as i32);
            assert_eq!(&chunk.raw.data[..], &p[..]);
        }
    }

    #[test]
    fn subranges_chunks_within_one_subrange() {
        let payloads = vec![
            b"aaaaaaaa".to_vec(),
            b"bbbbbbbbbb".to_vec(),
            b"cccccc".to_vec(),
        ];
        assert_payloads(&subrange_load(&payloads, 1024), &payloads);
    }

    #[test]
    fn subranges_varint_crossing_a_subrange_boundary() {
        let first = b"abc".to_vec();
        let second = vec![7u8; 200];
        let ss = encoded_chunk_varint(&first).len() as u64 + 1;
        let payloads = vec![first, second, b"tail".to_vec()];
        assert_payloads(&subrange_load(&payloads, ss), &payloads);
    }

    #[test]
    fn subranges_body_and_crc_crossing_subrange_boundaries() {
        let payloads: Vec<Vec<u8>> = (0..12u8)
            .map(|i| {
                (0..(3 + i as usize * 5))
                    .map(|j| i.wrapping_add(j as u8))
                    .collect()
            })
            .collect();
        assert_payloads(&subrange_load(&payloads, 16), &payloads);
    }

    #[test]
    fn subranges_underread_refetches_the_chunk_tail() {
        let payload = b"0123456789abcdefghij".to_vec();
        let object = encoded_chunk_varint(&payload);
        let reader: Arc<dyn BucketReader> = Arc::new(SubrangeReader {
            data: object,
            subrange_size: 16,
        });
        let chunks = load_with_reader(reader, &[(0, 5)]);
        assert_eq!(&chunks[0].raw.data[..], &payload[..]);
    }

    #[test]
    fn dense_and_refetch_paths_decode_chunks_identically() {
        let payloads: [&[u8]; 3] = [b"aaaaaaaa", b"bbbbbbbbbb", b"cccccc"];
        let mut object = Vec::new();
        let mut loads = Vec::new();
        for p in payloads {
            let enc = encoded_chunk(p);
            loads.push((object.len() as u32, enc.len() as u32));
            object.extend_from_slice(&enc);
        }
        let dense = load_all(object.clone(), &loads);
        for (chunk, p) in dense.iter().zip(payloads) {
            assert_eq!(chunk.raw.r#type, ProtoEncoding::Chunk_XOR as i32);
            assert_eq!(&chunk.raw.data[..], p);
        }

        let single = encoded_chunk(b"0123456789abcdefghij");
        let refetched = load_all(single, &[(0, 5)]);
        assert_eq!(&refetched[0].raw.data[..], b"0123456789abcdefghij");
    }

    #[test]
    fn many_sequential_cancelable_reads_reuse_workers_and_release_permits() {
        static PERMITS: ChunkReadPermits = ChunkReadPermits::new(4);
        let mut objects = HashMap::new();
        objects.insert("x".to_string(), Bytes::from_static(b"0123456789"));
        let reader: Arc<dyn BucketReader> = Arc::new(InMemoryBucketReader::new(objects));
        let never = || false;
        for _ in 0..200 {
            let got = read_range_cancelable_with(&PERMITS, &reader, "x", 2, 3, Some(&never))
                .unwrap()
                .unwrap();
            assert_eq!(got, b"234");
        }
        wait_for(|| {
            *PERMITS
                .inflight
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                == 0
        });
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
        let err =
            read_range_cancelable_with(&TEST_PERMITS, &reader, "y", 0, 1, Some(&second_canceled))
                .unwrap_err();
        assert_eq!(crate::bucket_stores::ERR_CONTEXT_CANCELED, err);
        assert_eq!(
            1,
            inflight(),
            "a caller canceled while waiting must not take a permit"
        );

        release.store(true, Ordering::SeqCst);
        wait_for(|| inflight() == 0);
        assert!(exited.load(Ordering::SeqCst));
    }
}

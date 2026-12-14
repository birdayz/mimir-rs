//! Bit-exact Prometheus `chunks_head` (`ChunkDiskMapper`) mmap-backed head chunk files.
//!
//! Ported from github.com/prometheus/prometheus/tsdb/chunks/head_chunks.go
//! and github.com/prometheus/prometheus/tsdb/chunks/chunks.go.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, RwLock};

use memmap2::{Mmap, MmapOptions};
use thiserror::Error;

use crate::chunkenc::{ChunkError, EncodedChunk, Encoding};
use crate::encoding::{decode_uvarint, put_uvarint};

pub const MAGIC_HEAD_CHUNKS: u32 = 0x0130_BC91;
pub const MAGIC_CHUNKS_SIZE: usize = 4;
pub const HEAD_CHUNKS_FORMAT_V1: u8 = 1;
pub const CHUNKS_FORMAT_VERSION_SIZE: usize = 1;
pub const SEGMENT_HEADER_PADDING_SIZE: usize = 3;
pub const HEAD_CHUNK_FILE_HEADER_SIZE: usize =
    MAGIC_CHUNKS_SIZE + CHUNKS_FORMAT_VERSION_SIZE + SEGMENT_HEADER_PADDING_SIZE;

pub const MAX_HEAD_CHUNK_FILE_SIZE: usize = 128 * 1024 * 1024;
/// Go `HeadChunkFilePreallocationSize` (`MinWriteBufferSize * 2` = 128 KiB on non-Windows).
pub const HEAD_CHUNK_FILE_PREALLOCATION_SIZE: usize = 131_072;
pub const SERIES_REF_SIZE: usize = 8;
pub const MINT_MAXT_SIZE: usize = 8;
pub const CHUNK_ENCODING_SIZE: usize = 1;
pub const MAX_CHUNK_LENGTH_FIELD_SIZE: usize = 5;
pub const CRC_SIZE: usize = 4;
pub const MAX_HEAD_CHUNK_META_SIZE: usize =
    SERIES_REF_SIZE + 2 * MINT_MAXT_SIZE + CHUNK_ENCODING_SIZE + MAX_CHUNK_LENGTH_FIELD_SIZE + CRC_SIZE;

pub const OUT_OF_ORDER_MASK: u8 = 0b1000_0000;
pub const DEFAULT_WRITE_BUFFER_SIZE: usize = 4 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum HeadChunksError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("corruption in head chunk file {file_index} ({dir:?}): {message}")]
    Corruption {
        dir: PathBuf,
        file_index: i64,
        message: String,
    },
    /// Invalid head chunk file header (size / magic / version). Matches the plain
    /// (non-`CorruptionErr`) errors of Go `ChunkDiskMapper.openMMapFiles`.
    #[error("{path:?}: {message}")]
    InvalidFile { path: PathBuf, message: String },
    #[error("unsequential head chunk files: {prev} followed by {next}")]
    NonSequentialFiles { prev: usize, next: usize },
    #[error("chunk decode error: {0}")]
    Chunk(#[from] ChunkError),
    #[error("head chunks writer closed")]
    Closed,
    /// Go `Head.loadMmappedChunks` out-of-sequence in-order m-mapped chunk (plain error,
    /// not a `CorruptionErr`).
    #[error("out of sequence m-mapped chunk for series ref {series_ref}, last chunk: [{last_mint}, {last_maxt}], new: [{mint}, {maxt}]")]
    OutOfSequenceChunk {
        series_ref: u64,
        last_mint: i64,
        last_maxt: i64,
        mint: i64,
        maxt: i64,
    },
    /// Go `ChunkDiskMapper.DeleteCorrupted`: `cannot handle error: %w`.
    #[error("cannot handle error: {0}")]
    CannotHandle(String),
}

/// 64-bit packed reference to a head chunk on disk: `(seq << 32) | offset`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct ChunkDiskMapperRef(pub u64);

impl ChunkDiskMapperRef {
    #[inline]
    pub const fn new(seq: u32, offset: u32) -> Self {
        Self(((seq as u64) << 32) | (offset as u64))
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

/// Bit 23 of a 24-bit `HeadChunkID` marks an out-of-order chunk reference (Go `oooChunkIDMask`).
pub const OOO_CHUNK_ID_MASK: u32 = 1 << 23;

/// Exclusive upper bound of a 24-bit `HeadChunkID` (`1 << 24`).
pub const MAX_HEAD_CHUNK_ID: u32 = 1 << 24;

/// Packs a 40-bit `series_ref` and 24-bit `chunk_id` into a 64-bit `ChunkRef` (Go `chunks.NewHeadChunkRef`).
#[inline]
pub const fn pack_head_chunk_ref(series_ref: u64, chunk_id: u32) -> u64 {
    (series_ref << 24) | ((chunk_id as u64) & 0x00ff_ffff)
}

/// Unpacks a 64-bit `ChunkRef` into `(series_ref, raw_chunk_id_without_ooo_bit, is_ooo)` (Go `unpackHeadChunkRef`).
#[inline]
pub const fn unpack_head_chunk_ref(chunk_ref: u64) -> (u64, u32, bool) {
    let series_ref = chunk_ref >> 24;
    let id = (chunk_ref & 0x00ff_ffff) as u32;
    let is_ooo = (id & OOO_CHUNK_ID_MASK) != 0;
    let raw_id = id & (OOO_CHUNK_ID_MASK - 1);
    (series_ref, raw_id, is_ooo)
}

/// Computes the 24-bit OOO `HeadChunkID` for position `pos` starting at `first_ooo_chunk_id`,
/// wrapping modularly within `OOO_CHUNK_ID_MASK` and setting the OOO flag bit (Go `memSeries.oooHeadChunkID`).
#[inline]
pub const fn ooo_head_chunk_id(first_ooo_chunk_id: u32, pos: usize) -> u32 {
    let wrapped = (((first_ooo_chunk_id as usize) + pos) % (OOO_CHUNK_ID_MASK as usize)) as u32;
    wrapped | OOO_CHUNK_ID_MASK
}

/// Resolves a raw OOO `HeadChunkID` (with `OOO_CHUNK_ID_MASK` stripped) back into an index
/// into `ooo_mmapped_chunks` of length `len`, handling modular wraparound (Go `memSeries.oooChunk`).
#[inline]
pub const fn resolve_ooo_chunk_pos(first_ooo_chunk_id: u32, raw_chunk_id: u32, len: usize) -> Option<usize> {
    let mask = OOO_CHUNK_ID_MASK as usize;
    let pos = ((raw_chunk_id as usize) + mask - ((first_ooo_chunk_id as usize) % mask)) % mask;
    if pos < len {
        Some(pos)
    } else {
        None
    }
}

/// Metadata yielded when iterating over all chunks in `chunks_head`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadChunkRecord {
    pub series_ref: u64,
    pub chunk_ref: ChunkDiskMapperRef,
    pub mint: i64,
    pub maxt: i64,
    pub num_samples: u16,
    pub encoding: Encoding,
    pub is_ooo: bool,
}

#[inline]
pub fn head_chunk_file_path(dir: &Path, seq: usize) -> PathBuf {
    dir.join(format!("{seq:06}"))
}

fn cleanup_tmp_chunk_files(dir: &Path) -> Result<(), HeadChunksError> {
    if !dir.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let fname = entry.file_name();
        let Some(name_str) = fname.to_str() else {
            continue;
        };
        if name_str.starts_with('.') && name_str.ends_with(".tmp") {
            match fs::remove_file(entry.path()) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(HeadChunksError::Io(e)),
            }
        }
    }
    Ok(())
}

fn list_chunk_files(dir: &Path) -> Result<BTreeMap<usize, PathBuf>, HeadChunksError> {
    let mut res = BTreeMap::new();
    if !dir.exists() {
        return Ok(res);
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let fname = entry.file_name();
        let Some(name_str) = fname.to_str() else {
            continue;
        };
        if let Ok(seq) = name_str.parse::<usize>() {
            res.insert(seq, entry.path());
        }
    }
    Ok(res)
}

fn repair_last_chunk_file(files: &mut BTreeMap<usize, PathBuf>) -> Result<(), HeadChunksError> {
    let Some((&last_seq, last_path)) = files.iter().next_back() else {
        return Ok(());
    };
    if last_seq == 0 {
        return Ok(());
    }
    let mut f = File::open(last_path)?;
    let mut buf = [0u8; MAGIC_CHUNKS_SIZE];
    let n = f.read(&mut buf)?;
    drop(f);

    if n < MAGIC_CHUNKS_SIZE || u32::from_be_bytes(buf) == 0 {
        match fs::remove_file(last_path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(HeadChunksError::Io(e)),
        }
        files.remove(&last_seq);
    }
    Ok(())
}

/// Fault-injection decision for testing `ENOSPC`/`EIO` write rollbacks.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub enum WriteFaultAction {
    PassThrough,
    PartialThenError {
        prefix_len: usize,
        err_kind: io::ErrorKind,
    },
    Error(io::ErrorKind),
}

/// Fault-injection hook invoked per write call with the slice length being written.
#[doc(hidden)]
pub type WriteFaultHook = Arc<dyn Fn(usize) -> WriteFaultAction + Send + Sync>;

/// Writer for Prometheus `chunks_head/000001`, `000002`, ... files.
pub struct HeadChunksWriter {
    dir: PathBuf,
    max_file_size: usize,
    write_buffer_size: usize,
    queue_metrics: Option<crate::metrics::ChunkWriteQueueMetrics>,
    seq: usize,
    offset: usize,
    file_offset: usize,
    cur_file: Option<File>,
    write_buf: Vec<u8>,
    record_buf: Vec<u8>,
    cut_on_next_chunk: bool,
    discard_epoch: u64,
    last_written_ref: ChunkDiskMapperRef,
    last_flushed_ref: ChunkDiskMapperRef,
    /// Maximum `ChunkDiskMapperRef` actually flushed to disk during each past `discard_epoch`.
    /// Indexed by `epoch as usize` for `epoch < self.discard_epoch`.
    flushed_up_to_by_epoch: smallvec::SmallVec<[ChunkDiskMapperRef; 4]>,
    closed: bool,
    /// Set once `close` runs: the directory lock may be released right after, so `Drop` must not
    /// touch segments by path and writes are refused.
    close_attempted: bool,
    fault_hook: Option<WriteFaultHook>,
    /// A rollback that could not truncate records flushed past `snap.offset` out of `snap.seq`.
    /// Writes are rejected until the truncation completes, so a retry cannot write them twice.
    pending_rollback: Option<PendingRollback>,
    /// Shared watermark + rollback generation coordinated with any in-process `ActiveReadFile`
    /// opened on `cur_file`.
    cur_coord: Option<Arc<ActiveSegmentCoord>>,
}

#[derive(Clone, Copy, Debug)]
struct PendingRollback {
    snap: HeadChunksSnapshot,
    /// Keep writing into `snap.seq` at `snap.offset` once truncated.
    resume: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct FlushedRefWatermark {
    last_flushed_ref: ChunkDiskMapperRef,
    discard_epoch: u64,
    flushed_up_to_by_epoch: smallvec::SmallVec<[ChunkDiskMapperRef; 4]>,
}

impl FlushedRefWatermark {
    #[inline]
    pub(crate) fn last_flushed_ref(&self) -> ChunkDiskMapperRef {
        self.last_flushed_ref
    }

    #[inline]
    pub(crate) fn is_flushed(&self, ref_id: ChunkDiskMapperRef, write_epoch: Option<u64>) -> bool {
        if ref_id.as_u64() == 0 {
            return false;
        }
        let Some(ep) = write_epoch else {
            return false;
        };
        if ep == self.discard_epoch {
            ref_id <= self.last_flushed_ref
        } else if let Some(&max_flushed) = self.flushed_up_to_by_epoch.get(ep as usize) {
            ref_id <= max_flushed
        } else {
            false
        }
    }

    #[inline]
    pub(crate) fn is_discarded(&self, ref_id: ChunkDiskMapperRef, write_epoch: Option<u64>) -> bool {
        if ref_id.as_u64() == 0 {
            return true;
        }
        let Some(ep) = write_epoch else {
            return true;
        };
        if ep == self.discard_epoch {
            false
        } else if let Some(&max_flushed) = self.flushed_up_to_by_epoch.get(ep as usize) {
            ref_id > max_flushed
        } else {
            true
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct HeadChunksSnapshot {
    pub(crate) seq: usize,
    offset: usize,
    file_offset: usize,
    write_buf_len: usize,
    cut_on_next_chunk: bool,
    had_active_file: bool,
    pub(crate) discard_epoch: u64,
    last_written_ref: ChunkDiskMapperRef,
    last_flushed_ref: ChunkDiskMapperRef,
}

impl HeadChunksWriter {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, HeadChunksError> {
        Self::with_max_file_size(dir, MAX_HEAD_CHUNK_FILE_SIZE)
    }

    pub fn with_max_file_size(
        dir: impl AsRef<Path>,
        max_file_size: usize,
    ) -> Result<Self, HeadChunksError> {
        Self::with_options(dir, max_file_size, DEFAULT_WRITE_BUFFER_SIZE)
    }

    /// Opens the writer with Go `HeadChunksWriteBufferSize` (`write_buffer_size`).
    pub fn with_options(
        dir: impl AsRef<Path>,
        max_file_size: usize,
        write_buffer_size: usize,
    ) -> Result<Self, HeadChunksError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        cleanup_tmp_chunk_files(&dir)?;
        let mut files = list_chunk_files(&dir)?;
        repair_last_chunk_file(&mut files)?;
        let seq = files.keys().next_back().copied().unwrap_or(0);

        Ok(Self {
            dir,
            max_file_size,
            write_buffer_size: write_buffer_size.max(1),
            queue_metrics: None,
            seq,
            offset: 0,
            file_offset: 0,
            cur_file: None,
            write_buf: Vec::new(),
            record_buf: Vec::new(),
            cut_on_next_chunk: false,
            discard_epoch: 0,
            last_written_ref: ChunkDiskMapperRef(0),
            last_flushed_ref: ChunkDiskMapperRef(0),
            flushed_up_to_by_epoch: smallvec::SmallVec::new(),
            closed: false,
            close_attempted: false,
            fault_hook: None,
            pending_rollback: None,
            cur_coord: None,
        })
    }

    #[inline]
    pub(crate) fn discard_epoch(&self) -> u64 {
        self.discard_epoch
    }

    #[inline]
    pub(crate) fn flushed_watermark(&self) -> FlushedRefWatermark {
        FlushedRefWatermark {
            last_flushed_ref: self.last_flushed_ref,
            discard_epoch: self.discard_epoch,
            flushed_up_to_by_epoch: self.flushed_up_to_by_epoch.clone(),
        }
    }

    #[inline]
    fn prealloc_len_u64(&self) -> u64 {
        #[cfg(unix)]
        {
            HEAD_CHUNK_FILE_PREALLOCATION_SIZE.min(self.max_file_size) as u64
        }
        #[cfg(not(unix))]
        {
            0
        }
    }

    /// Completes a pending rollback first: a snapshot taken while `snap.seq` awaits truncation
    /// would record no active file, and a rollback to it could not truncate that segment again.
    pub(crate) fn take_snapshot(&mut self) -> Result<HeadChunksSnapshot, HeadChunksError> {
        if self.closed || self.close_attempted {
            return Err(HeadChunksError::Closed);
        }
        self.ensure_no_pending_rollback()?;
        Ok(HeadChunksSnapshot {
            seq: self.seq,
            offset: self.offset,
            file_offset: self.file_offset,
            write_buf_len: self.write_buf.len(),
            cut_on_next_chunk: self.cut_on_next_chunk,
            had_active_file: self.cur_file.is_some(),
            discard_epoch: self.discard_epoch,
            last_written_ref: self.last_written_ref,
            last_flushed_ref: self.last_flushed_ref,
        })
    }

    pub(crate) fn rollback_snapshot(&mut self, snap: HeadChunksSnapshot) {
        let snap_surviving_ref = if snap.seq == 0 || snap.write_buf_len == 0 {
            snap.last_flushed_ref
        } else {
            snap.last_written_ref
        };
        if self.seq > snap.seq {
            let prealloc_len = self.prealloc_len_u64();
            if let Some(ref coord) = self.cur_coord {
                coord.flushed_watermark.store(0, Ordering::Release);
                coord.rollback_gen.fetch_add(1, Ordering::AcqRel);
            }
            self.cur_coord = None;
            self.cur_file = None;
            for s in (snap.seq + 1)..=self.seq {
                let _ = fs::remove_file(head_chunk_file_path(&self.dir, s));
            }
            if snap.had_active_file
                && snap.write_buf_len == 0
                && snap.seq > 0
                && snap.offset >= HEAD_CHUNK_FILE_HEADER_SIZE
            {
                if let Err(e) = self.reopen_truncated(&snap, prealloc_len) {
                    tracing::error!(err = %e, seq = snap.seq, "failed to truncate head chunk file on rollback");
                    self.pending_rollback = Some(PendingRollback { snap, resume: false });
                }
            }
            self.seq = snap.seq;
            self.file_offset = 0;
            self.offset = 0;
            self.write_buf.clear();
            self.cut_on_next_chunk = snap.cut_on_next_chunk;
            self.last_written_ref = snap_surviving_ref;
            if self.last_flushed_ref > snap_surviving_ref {
                self.last_flushed_ref = snap_surviving_ref;
            }
            for entry in self
                .flushed_up_to_by_epoch
                .iter_mut()
                .skip(snap.discard_epoch as usize)
            {
                if *entry > snap_surviving_ref {
                    *entry = snap_surviving_ref;
                }
            }
        } else if self.file_offset == snap.file_offset && self.discard_epoch == snap.discard_epoch {
            self.write_buf.truncate(snap.write_buf_len);
            self.offset = snap.offset;
            self.cut_on_next_chunk = snap.cut_on_next_chunk;
            self.last_written_ref = snap.last_written_ref;
        } else if self.file_offset >= snap.offset {
            let prealloc_len = self.prealloc_len_u64();
            if self.cur_file.is_none()
                && snap.had_active_file
                && snap.seq > 0
                && snap.offset >= HEAD_CHUNK_FILE_HEADER_SIZE
            {
                // A cut closed snap.seq after flushing records written since the snapshot, then
                // failed before advancing seq: truncate snap.seq and keep writing there.
                match self.reopen_truncated(&snap, prealloc_len) {
                    Ok(f) => {
                        let path = head_chunk_file_path(&self.dir, snap.seq);
                        self.cur_coord =
                            register_active_segment_coord(&f, &path, snap.offset as u64);
                        self.cur_file = Some(f);
                    }
                    Err(e) => {
                        tracing::error!(err = %e, seq = snap.seq, "failed to truncate head chunk file on rollback");
                        self.pending_rollback = Some(PendingRollback { snap, resume: true });
                    }
                }
            } else if let Some(ref mut file) = self.cur_file {
                let saved_pos = snap.offset as u64;
                if let Some(ref coord) = self.cur_coord {
                    coord.flushed_watermark.store(saved_pos, Ordering::Release);
                }
                let rollback_len = if saved_pos >= HEAD_CHUNK_FILE_HEADER_SIZE as u64 {
                    saved_pos.max(prealloc_len)
                } else {
                    saved_pos
                };
                let _ = file.set_len(saved_pos);
                if rollback_len > saved_pos {
                    let _ = file.set_len(rollback_len);
                }
                let _ = file.seek(SeekFrom::Start(saved_pos));
                if let Some(ref coord) = self.cur_coord {
                    coord.rollback_gen.fetch_add(1, Ordering::AcqRel);
                }
            }
            self.file_offset = snap.offset;
            self.offset = snap.offset;
            self.write_buf.clear();
            self.cut_on_next_chunk = snap.cut_on_next_chunk;
            self.last_written_ref = snap_surviving_ref;
            if self.last_flushed_ref > snap_surviving_ref {
                self.last_flushed_ref = snap_surviving_ref;
            }
            for entry in self
                .flushed_up_to_by_epoch
                .iter_mut()
                .skip(snap.discard_epoch as usize)
            {
                if *entry > snap_surviving_ref {
                    *entry = snap_surviving_ref;
                }
            }
        } else {
            self.write_buf.clear();
            self.offset = self.file_offset;
            self.last_written_ref = self.last_flushed_ref;
        }
    }

    /// Truncates `snap.seq` back to `snap.offset` (keeping the preallocated length) and returns
    /// it opened for writing at that offset.
    fn reopen_truncated(&self, snap: &HeadChunksSnapshot, prealloc_len: u64) -> io::Result<File> {
        #[cfg(test)]
        if DENY_WRITABLE_REOPEN_FOR_TEST.with(std::cell::Cell::get) {
            return Err(io::Error::from_raw_os_error(libc::EMFILE));
        }
        let path = head_chunk_file_path(&self.dir, snap.seq);
        let mut f = OpenOptions::new().write(true).open(&path)?;
        let saved_pos = snap.offset as u64;
        notify_segment_truncated(&f, &path, saved_pos);
        f.set_len(saved_pos)?;
        let rollback_len = saved_pos.max(prealloc_len);
        if rollback_len > saved_pos {
            f.set_len(rollback_len)?;
        }
        f.sync_all()?;
        f.seek(SeekFrom::Start(saved_pos))?;
        notify_segment_truncated(&f, &path, saved_pos);
        Ok(f)
    }

    #[inline]
    fn ensure_no_pending_rollback(&mut self) -> Result<(), HeadChunksError> {
        if self.pending_rollback.is_some() {
            self.complete_pending_rollback()?;
        }
        Ok(())
    }

    #[cold]
    fn complete_pending_rollback(&mut self) -> Result<(), HeadChunksError> {
        let Some(p) = self.pending_rollback else {
            return Ok(());
        };
        match self.reopen_truncated(&p.snap, self.prealloc_len_u64()) {
            Ok(f) => {
                if p.resume {
                    let path = head_chunk_file_path(&self.dir, p.snap.seq);
                    self.cur_coord =
                        register_active_segment_coord(&f, &path, p.snap.offset as u64);
                    self.cur_file = Some(f);
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(HeadChunksError::Io(e)),
        }
        self.pending_rollback = None;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn set_max_file_size_for_test(&mut self, max_file_size: usize) {
        self.max_file_size = max_file_size;
    }

    /// Installs or clears a write fault-injection hook (used by durability tests).
    #[doc(hidden)]
    pub fn set_write_fault_hook(&mut self, hook: Option<WriteFaultHook>) {
        self.fault_hook = hook;
    }

    fn write_all_with_hook(
        file: &mut File,
        hook: Option<&WriteFaultHook>,
        buf: &[u8],
    ) -> io::Result<()> {
        let mut written = 0usize;
        while written < buf.len() {
            let slice = &buf[written..];
            let res = match hook {
                None => file.write(slice),
                Some(h) => match h(slice.len()) {
                    WriteFaultAction::PassThrough => file.write(slice),
                    WriteFaultAction::PartialThenError {
                        prefix_len,
                        err_kind,
                    } => {
                        let p = prefix_len.min(slice.len());
                        if p > 0 {
                            file.write_all(&slice[..p])?;
                        }
                        Err(io::Error::new(err_kind, "injected head chunks write fault"))
                    }
                    WriteFaultAction::Error(err_kind) => {
                        Err(io::Error::new(err_kind, "injected head chunks write fault"))
                    }
                },
            };
            match res {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "failed to write whole head chunk buffer",
                    ));
                }
                Ok(n) => written += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn flush_write_buf(&mut self) -> Result<(), HeadChunksError> {
        if self.write_buf.is_empty() {
            return Ok(());
        }
        let prealloc_len = self.prealloc_len_u64();
        let Some(ref mut file) = self.cur_file else {
            return Ok(());
        };
        let saved_pos = self.file_offset as u64;
        if let Err(e) = Self::write_all_with_hook(file, self.fault_hook.as_ref(), &self.write_buf) {
            if let Some(ref coord) = self.cur_coord {
                coord.flushed_watermark.store(saved_pos, Ordering::Release);
            }
            let rollback_len = if saved_pos >= HEAD_CHUNK_FILE_HEADER_SIZE as u64 {
                saved_pos.max(prealloc_len)
            } else {
                saved_pos
            };
            let _ = file.set_len(saved_pos);
            if rollback_len > saved_pos {
                let _ = file.set_len(rollback_len);
            }
            let _ = file.seek(SeekFrom::Start(saved_pos));
            if let Some(ref coord) = self.cur_coord {
                coord.rollback_gen.fetch_add(1, Ordering::AcqRel);
            }
            self.offset = self.file_offset;
            self.write_buf.clear();
            self.last_written_ref = self.last_flushed_ref;
            self.flushed_up_to_by_epoch.push(self.last_flushed_ref);
            self.discard_epoch = self.discard_epoch.wrapping_add(1);
            return Err(HeadChunksError::Io(e));
        }
        self.file_offset += self.write_buf.len();
        self.write_buf.clear();
        self.last_flushed_ref = self.last_written_ref;
        if let Some(ref coord) = self.cur_coord {
            coord
                .flushed_watermark
                .store(self.file_offset as u64, Ordering::Release);
        }
        Ok(())
    }

    pub fn cut_new_file(&mut self) -> Result<(), HeadChunksError> {
        if self.closed || self.close_attempted {
            return Err(HeadChunksError::Closed);
        }
        self.ensure_no_pending_rollback()?;
        self.finalize_current()?;
        let next_seq = self.seq + 1;
        let path = head_chunk_file_path(&self.dir, next_seq);
        // Stage the new segment at a hidden temporary name until its 8-byte header is
        // written and flushed, then atomically rename into place so concurrent
        // HeadChunksReader::refresh_in_place() calls never observe a 0-byte/headerless segment.
        let tmp_path = self.dir.join(format!(".{next_seq:06}.tmp"));
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_path)?;

        let prealloc_len = self.prealloc_len_u64();
        if prealloc_len > 0 {
            if let Err(e) = f.set_len(prealloc_len).and_then(|()| f.seek(SeekFrom::Start(0))) {
                drop(f);
                let _ = fs::remove_file(&tmp_path);
                return Err(HeadChunksError::Io(e));
            }
        }

        let mut hdr = [0u8; HEAD_CHUNK_FILE_HEADER_SIZE];
        hdr[..MAGIC_CHUNKS_SIZE].copy_from_slice(&MAGIC_HEAD_CHUNKS.to_be_bytes());
        hdr[MAGIC_CHUNKS_SIZE] = HEAD_CHUNKS_FORMAT_V1;
        if let Err(e) = Self::write_all_with_hook(&mut f, self.fault_hook.as_ref(), &hdr)
            .and_then(|()| f.flush())
        {
            drop(f);
            let _ = fs::remove_file(&tmp_path);
            return Err(HeadChunksError::Io(e));
        }

        let coord = register_active_segment_coord(&f, &path, HEAD_CHUNK_FILE_HEADER_SIZE as u64);
        if let Err(e) = fs::rename(&tmp_path, &path) {
            drop(coord);
            drop(f);
            let _ = fs::remove_file(&tmp_path);
            return Err(HeadChunksError::Io(e));
        }

        self.seq = next_seq;
        self.cur_coord = coord;
        self.cur_file = Some(f);
        self.file_offset = HEAD_CHUNK_FILE_HEADER_SIZE;
        self.offset = HEAD_CHUNK_FILE_HEADER_SIZE;
        self.write_buf.clear();
        self.cut_on_next_chunk = false;
        Ok(())
    }

    fn finalize_current(&mut self) -> Result<(), HeadChunksError> {
        if self.cur_file.is_some() {
            self.flush_write_buf()?;
            if let Some(ref file) = self.cur_file {
                file.sync_all()?;
            }
            if let Some(ref coord) = self.cur_coord {
                coord
                    .flushed_watermark
                    .store(self.file_offset as u64, Ordering::Release);
            }
            self.cur_coord = None;
            self.cur_file = None;
        }
        Ok(())
    }

    /// Writes a chunk to `chunks_head` and returns its packed [`ChunkDiskMapperRef`].
    pub fn write_chunk(
        &mut self,
        series_ref: u64,
        mint: i64,
        maxt: i64,
        chunk: &EncodedChunk,
        is_ooo: bool,
    ) -> Result<ChunkDiskMapperRef, HeadChunksError> {
        self.write_raw_chunk_bytes(
            series_ref,
            mint,
            maxt,
            chunk.encoding().as_u8(),
            chunk.as_bytes(),
            is_ooo,
        )
    }

    pub fn write_raw_chunk_bytes(
        &mut self,
        series_ref: u64,
        mint: i64,
        maxt: i64,
        encoding: u8,
        data: &[u8],
        is_ooo: bool,
    ) -> Result<ChunkDiskMapperRef, HeadChunksError> {
        if self.closed || self.close_attempted {
            return Err(HeadChunksError::Closed);
        }
        self.ensure_no_pending_rollback()?;

        let mut meta_buf = [0u8; MAX_HEAD_CHUNK_META_SIZE];
        meta_buf[0..8].copy_from_slice(&series_ref.to_be_bytes());
        meta_buf[8..16].copy_from_slice(&mint.to_be_bytes());
        meta_buf[16..24].copy_from_slice(&maxt.to_be_bytes());
        let mut enc_byte = encoding;
        if is_ooo {
            enc_byte |= OUT_OF_ORDER_MASK;
        }
        meta_buf[24] = enc_byte;
        let ulen = put_uvarint(&mut meta_buf[25..], data.len() as u64);
        let hdr_len = 25 + ulen;

        let crc = crc32c::crc32c(&meta_buf[..hdr_len]);
        let crc = crc32c::crc32c_append(crc, data);

        self.record_buf.clear();
        self.record_buf.reserve(hdr_len + data.len() + CRC_SIZE);
        self.record_buf.extend_from_slice(&meta_buf[..hdr_len]);
        self.record_buf.extend_from_slice(data);
        self.record_buf.extend_from_slice(&crc.to_be_bytes());
        let needed = self.record_buf.len();

        if self.cut_on_next_chunk
            || self.cur_file.is_none()
            || self.offset + needed > self.max_file_size
        {
            self.cut_new_file()?;
        }

        let chunk_offset = self.offset;
        let ref_id = ChunkDiskMapperRef::new(self.seq as u32, chunk_offset as u32);
        let mut flushed_now = false;
        if self.write_buf.len() + needed > self.write_buffer_size {
            self.flush_write_buf()?;
            if needed >= self.write_buffer_size {
                let prealloc_len = self.prealloc_len_u64();
                let file = self.cur_file.as_mut().ok_or(HeadChunksError::Closed)?;
                let saved_pos = self.offset as u64;
                if let Err(e) =
                    Self::write_all_with_hook(file, self.fault_hook.as_ref(), &self.record_buf)
                {
                    if let Some(ref coord) = self.cur_coord {
                        coord.flushed_watermark.store(saved_pos, Ordering::Release);
                    }
                    let rollback_len = if saved_pos >= HEAD_CHUNK_FILE_HEADER_SIZE as u64 {
                        saved_pos.max(prealloc_len)
                    } else {
                        saved_pos
                    };
                    let _ = file.set_len(saved_pos);
                    if rollback_len > saved_pos {
                        let _ = file.set_len(rollback_len);
                    }
                    let _ = file.seek(SeekFrom::Start(saved_pos));
                    if let Some(ref coord) = self.cur_coord {
                        coord.rollback_gen.fetch_add(1, Ordering::AcqRel);
                    }
                    return Err(HeadChunksError::Io(e));
                }
                self.file_offset += needed;
                self.offset += needed;
                if let Some(ref coord) = self.cur_coord {
                    coord
                        .flushed_watermark
                        .store(self.file_offset as u64, Ordering::Release);
                }
                flushed_now = true;
            } else {
                self.write_buf.extend_from_slice(&self.record_buf);
                self.offset += needed;
            }
        } else {
            self.write_buf.extend_from_slice(&self.record_buf);
            self.offset += needed;
        }

        self.last_written_ref = ref_id;
        if flushed_now {
            self.last_flushed_ref = ref_id;
        }
        if let Some(m) = self.queue_metrics.as_ref() {
            m.adds.inc();
            m.completed.inc();
        }
        Ok(ref_id)
    }

    /// Attaches the Go `chunk_write_queue` operation counters.
    pub fn set_queue_metrics(&mut self, m: crate::metrics::ChunkWriteQueueMetrics) {
        self.queue_metrics = Some(m);
    }

    pub fn flush(&mut self) -> Result<(), HeadChunksError> {
        if self.close_attempted && !self.closed {
            return Err(HeadChunksError::Closed);
        }
        self.ensure_no_pending_rollback()?;
        self.flush_write_buf()
    }

    pub fn has_active_file(&self) -> bool {
        self.cur_file.is_some()
    }

    pub fn cur_file_has_chunks(&self) -> bool {
        self.cur_file.is_some() && self.offset > HEAD_CHUNK_FILE_HEADER_SIZE
    }

    pub fn cut_file_on_next_chunk(&mut self) {
        self.cut_on_next_chunk = true;
    }

    /// Flushes and closes the active segment file if it has at least `min_bytes` written so
    /// `HeadChunksReader` can mmap it read-only (avoiding per-chunk `pread()` syscalls during
    /// head compaction). The next write automatically creates segment `seq + 1`.
    pub fn seal_active_file_if_at_least(
        &mut self,
        min_bytes: usize,
    ) -> Result<bool, HeadChunksError> {
        if self.closed || self.cur_file.is_none() || self.offset < min_bytes {
            return Ok(false);
        }
        self.finalize_current()?;
        Ok(true)
    }

    pub fn current_seq(&self) -> usize {
        self.seq
    }

    /// The segment readers must keep on positioned reads: the open one, or one still awaiting
    /// rollback truncation.
    pub fn active_file_seq(&self) -> Option<usize> {
        match (&self.cur_file, self.pending_rollback) {
            (Some(_), _) => Some(self.seq),
            (None, Some(p)) => Some(p.snap.seq),
            (None, None) => None,
        }
    }

    /// Ensures sequence numbering never regresses below `min_seq` across startup/truncation
    /// (matching Go `ChunkDiskMapper` monotonic `evtlPos.seq`).
    pub fn ensure_min_seq(&mut self, min_seq: usize) {
        if min_seq > self.seq {
            self.seq = min_seq;
        }
    }

    pub fn close_mut(&mut self) -> Result<(), HeadChunksError> {
        self.close_inner()
    }

    pub fn close(mut self) -> Result<(), HeadChunksError> {
        self.close_inner()
    }

    fn close_inner(&mut self) -> Result<(), HeadChunksError> {
        if self.closed {
            return Ok(());
        }
        self.close_attempted = true;
        self.ensure_no_pending_rollback()?;
        self.finalize_current()?;
        self.closed = true;
        Ok(())
    }
}

impl Drop for HeadChunksWriter {
    fn drop(&mut self) {
        if !self.close_attempted {
            let _ = self.close_inner();
        }
    }
}

const ACTIVE_PAGE_SHIFT: usize = 16;
const ACTIVE_PAGE_SIZE: usize = 1 << ACTIVE_PAGE_SHIFT; // 64 KiB
const ACTIVE_CACHE_SHARDS: usize = 16;
const ACTIVE_CACHE_SLOTS_PER_SHARD: usize = 32; // 512 pages = 32 MiB max per active segment

#[cfg(unix)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct ActiveFileKey {
    dev: u64,
    ino: u64,
}

#[cfg(not(unix))]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ActiveFileKey(PathBuf);

fn active_file_key(file: &File, path: &Path) -> io::Result<ActiveFileKey> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let _ = path;
        let meta = file.metadata()?;
        Ok(ActiveFileKey {
            dev: meta.dev(),
            ino: meta.ino(),
        })
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        Ok(ActiveFileKey(fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())))
    }
}

/// Shared watermark + rollback generation linking an active segment writer (`HeadChunksWriter` or
/// `ChunkDiskMapper`) to any in-process `ActiveReadFile` opened on the same segment inode.
struct ActiveSegmentCoord {
    key: ActiveFileKey,
    /// Bytes strictly below `flushed_watermark` have been durably flushed by the writer at the
    /// current `rollback_gen`. Readers only admit complete 64 KiB pages with
    /// `page_end <= flushed_watermark`.
    flushed_watermark: AtomicU64,
    /// Incremented on every writer rollback, truncation, or failed-flush rewind so cached pages
    /// stamped with an earlier generation become invisible immediately (even before `refresh`).
    rollback_gen: AtomicU64,
}

impl Drop for ActiveSegmentCoord {
    fn drop(&mut self) {
        if let Some(reg) = ACTIVE_SEGMENT_COORDS.get() {
            let mut map = reg.lock();
            if let Some(w) = map.get(&self.key) {
                if w.strong_count() == 0 {
                    map.remove(&self.key);
                }
            }
        }
    }
}

static ACTIVE_SEGMENT_COORDS: OnceLock<Mutex<HashMap<ActiveFileKey, Weak<ActiveSegmentCoord>>>> =
    OnceLock::new();

fn active_segment_coords() -> &'static Mutex<HashMap<ActiveFileKey, Weak<ActiveSegmentCoord>>> {
    ACTIVE_SEGMENT_COORDS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn register_active_segment_coord(
    file: &File,
    path: &Path,
    initial_watermark: u64,
) -> Option<Arc<ActiveSegmentCoord>> {
    let key = active_file_key(file, path).ok()?;
    let mut map = active_segment_coords().lock();
    if let Some(existing) = map.get(&key).and_then(Weak::upgrade) {
        existing.flushed_watermark.store(initial_watermark, Ordering::Release);
        existing.rollback_gen.fetch_add(1, Ordering::AcqRel);
        return Some(existing);
    }
    #[allow(clippy::clone_on_copy)]
    let coord = Arc::new(ActiveSegmentCoord {
        key: key.clone(),
        flushed_watermark: AtomicU64::new(initial_watermark),
        rollback_gen: AtomicU64::new(0),
    });
    map.insert(key, Arc::downgrade(&coord));
    Some(coord)
}

fn lookup_active_segment_coord(file: &File, path: &Path) -> Option<Arc<ActiveSegmentCoord>> {
    let key = active_file_key(file, path).ok()?;
    let map = active_segment_coords().lock();
    map.get(&key).and_then(Weak::upgrade)
}

fn notify_segment_truncated(file: &File, path: &Path, new_watermark: u64) {
    if let Some(coord) = lookup_active_segment_coord(file, path) {
        coord.flushed_watermark.store(new_watermark, Ordering::Release);
        coord.rollback_gen.fetch_add(1, Ordering::AcqRel);
    }
}

struct ActivePageSlot {
    page_idx: usize,
    gen: u64,
    data: Vec<u8>,
}

impl ActivePageSlot {
    fn empty() -> Self {
        Self {
            page_idx: usize::MAX,
            gen: 0,
            data: Vec::new(),
        }
    }
}

struct ActivePageShard {
    slots: Vec<ActivePageSlot>,
}

impl ActivePageShard {
    fn new() -> Self {
        Self { slots: Vec::new() }
    }

    #[inline]
    fn get(&self, page_idx: usize, gen: u64) -> Option<&[u8]> {
        let slot_idx = (page_idx >> 4) & (ACTIVE_CACHE_SLOTS_PER_SHARD - 1);
        let slot = self.slots.get(slot_idx)?;
        if slot.page_idx == page_idx && slot.gen == gen {
            Some(&slot.data)
        } else {
            None
        }
    }

    fn install(&mut self, page_idx: usize, gen: u64, data: Vec<u8>) {
        if self.slots.is_empty() {
            self.slots.resize_with(ACTIVE_CACHE_SLOTS_PER_SHARD, ActivePageSlot::empty);
        }
        let slot_idx = (page_idx >> 4) & (ACTIVE_CACHE_SLOTS_PER_SHARD - 1);
        let slot = &mut self.slots[slot_idx];
        slot.page_idx = page_idx;
        slot.gen = gen;
        slot.data = data;
    }

    fn invalidate_page(&mut self, page_idx: usize) {
        let slot_idx = (page_idx >> 4) & (ACTIVE_CACHE_SLOTS_PER_SHARD - 1);
        if let Some(slot) = self.slots.get_mut(slot_idx) {
            if slot.page_idx == page_idx {
                slot.page_idx = usize::MAX;
            }
        }
    }

    fn clear(&mut self) {
        self.slots.clear();
    }

    #[cfg(test)]
    fn live_count(&self, gen: u64) -> usize {
        self.slots
            .iter()
            .filter(|s| s.page_idx != usize::MAX && s.gen == gen)
            .count()
    }
}

struct ActiveReadFile {
    #[cfg(unix)]
    file: File,
    #[cfg(not(unix))]
    file: Mutex<File>,
    coord: Option<Arc<ActiveSegmentCoord>>,
    shards: [RwLock<ActivePageShard>; ACTIVE_CACHE_SHARDS],
    max_cached_page: AtomicUsize,
    #[cfg(test)]
    disk_reads: AtomicU64,
    #[cfg(test)]
    disk_read_bytes: AtomicU64,
}

impl ActiveReadFile {
    fn open_read_only(path: &Path) -> io::Result<Self> {
        #[cfg(test)]
        deny_read_open_for_test()?;
        let file = OpenOptions::new().read(true).open(path)?;
        let coord = lookup_active_segment_coord(&file, path);
        Ok(Self {
            #[cfg(unix)]
            file,
            #[cfg(not(unix))]
            file: Mutex::new(file),
            coord,
            shards: std::array::from_fn(|_| RwLock::new(ActivePageShard::new())),
            max_cached_page: AtomicUsize::new(usize::MAX),
            #[cfg(test)]
            disk_reads: AtomicU64::new(0),
            #[cfg(test)]
            disk_read_bytes: AtomicU64::new(0),
        })
    }

    #[inline]
    fn current_rollback_gen(&self) -> u64 {
        self.coord
            .as_ref()
            .map_or(0, |c| c.rollback_gen.load(Ordering::Acquire))
    }

    #[inline]
    fn flushed_watermark(&self) -> Option<u64> {
        self.coord
            .as_ref()
            .map(|c| c.flushed_watermark.load(Ordering::Acquire))
    }

    #[cfg(test)]
    fn disk_reads(&self) -> u64 {
        self.disk_reads.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn disk_read_bytes(&self) -> u64 {
        self.disk_read_bytes.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn live_cached_pages(&self) -> usize {
        let gen = self.current_rollback_gen();
        self.shards.iter().map(|s| s.read().live_count(gen)).sum()
    }

    fn file_len(&self) -> io::Result<u64> {
        #[cfg(unix)]
        {
            Ok(self.file.metadata()?.len())
        }
        #[cfg(not(unix))]
        {
            Ok(self.file.lock().metadata()?.len())
        }
    }

    fn read_at_all(&self, mut buf: &mut [u8], mut offset: u64) -> io::Result<usize> {
        let mut total = 0usize;
        while !buf.is_empty() {
            #[cfg(test)]
            self.disk_reads.fetch_add(1, Ordering::Relaxed);
            #[cfg(unix)]
            let res = std::os::unix::fs::FileExt::read_at(&self.file, buf, offset);
            #[cfg(not(unix))]
            let res = {
                let mut f = self.file.lock();
                f.seek(SeekFrom::Start(offset)).and_then(|_| f.read(buf))
            };
            match res {
                Ok(0) => break,
                Ok(n) => {
                    #[cfg(test)]
                    self.disk_read_bytes.fetch_add(n as u64, Ordering::Relaxed);
                    total += n;
                    offset += n as u64;
                    buf = &mut buf[n..];
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(total)
    }

    #[inline]
    fn shard_for(&self, page_idx: usize) -> &RwLock<ActivePageShard> {
        &self.shards[page_idx & (ACTIVE_CACHE_SHARDS - 1)]
    }

    /// Loads page `page_idx` from disk. Only complete 64 KiB pages strictly within a coordinated
    /// in-process writer's published `flushed_watermark` (at a stable `rollback_gen`) are admitted
    /// into the cache; uncoordinated cross-process active files and partial/unflushed tail pages
    /// return `Ok(false)` without allocating or reading 64 KiB.
    fn load_page(&self, page_idx: usize) -> io::Result<bool> {
        let Some(ref coord) = self.coord else {
            return Ok(false);
        };
        let page_off = (page_idx as u64) << ACTIVE_PAGE_SHIFT;
        let Some(page_end) = page_off.checked_add(ACTIVE_PAGE_SIZE as u64) else {
            return Ok(false);
        };
        let gen_before = coord.rollback_gen.load(Ordering::Acquire);
        let wm = coord.flushed_watermark.load(Ordering::Acquire);
        if page_end > wm {
            return Ok(false);
        }
        let mut buf = vec![0u8; ACTIVE_PAGE_SIZE];
        let n = self.read_at_all(&mut buf, page_off)?;
        if n < ACTIVE_PAGE_SIZE {
            self.shard_for(page_idx).write().invalidate_page(page_idx);
            return Ok(false);
        }
        if coord.rollback_gen.load(Ordering::Acquire) != gen_before
            || page_end > coord.flushed_watermark.load(Ordering::Acquire)
        {
            self.shard_for(page_idx).write().invalidate_page(page_idx);
            return Ok(false);
        }
        self.shard_for(page_idx).write().install(page_idx, gen_before, buf);
        let mut cur = self.max_cached_page.load(Ordering::Relaxed);
        while cur == usize::MAX || page_idx > cur {
            match self.max_cached_page.compare_exchange_weak(
                cur,
                page_idx,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
        Ok(true)
    }

    fn read_cached_into(&self, off: usize, dst: &mut [u8]) -> io::Result<usize> {
        let mut copied = 0usize;
        while copied < dst.len() {
            let cur_off = off + copied;
            let page_idx = cur_off >> ACTIVE_PAGE_SHIFT;
            let rel = cur_off & (ACTIVE_PAGE_SIZE - 1);
            let gen = self.current_rollback_gen();
            let shard = self.shard_for(page_idx);
            let hit = {
                let guard = shard.read();
                if let Some(page) = guard.get(page_idx, gen) {
                    let avail = (page.len() - rel).min(dst.len() - copied);
                    dst[copied..copied + avail].copy_from_slice(&page[rel..rel + avail]);
                    copied += avail;
                    true
                } else {
                    false
                }
            };
            if !hit {
                if self.load_page(page_idx)? {
                    let gen_after = self.current_rollback_gen();
                    let guard = shard.read();
                    if let Some(page) = guard.get(page_idx, gen_after) {
                        let avail = (page.len() - rel).min(dst.len() - copied);
                        dst[copied..copied + avail].copy_from_slice(&page[rel..rel + avail]);
                        copied += avail;
                        continue;
                    }
                }
                let n = self.read_at_all(&mut dst[copied..], cur_off as u64)?;
                copied += n;
                break;
            }
        }
        Ok(copied)
    }

    fn invalidate_page(&self, page_idx: usize) {
        self.shard_for(page_idx).write().invalidate_page(page_idx);
    }

    fn invalidate_range(&self, start_off: usize, end_off: usize) {
        if end_off <= start_off {
            return;
        }
        let first = start_off >> ACTIVE_PAGE_SHIFT;
        let last = (end_off - 1) >> ACTIVE_PAGE_SHIFT;
        if last - first >= ACTIVE_CACHE_SHARDS * ACTIVE_CACHE_SLOTS_PER_SHARD {
            self.invalidate_all();
            return;
        }
        for p in first..=last {
            self.invalidate_page(p);
        }
    }

    fn invalidate_tail_page(&self) {
        let max_p = self.max_cached_page.load(Ordering::Acquire);
        if max_p != usize::MAX {
            self.invalidate_page(max_p);
        }
    }

    fn invalidate_all(&self) {
        self.max_cached_page.store(usize::MAX, Ordering::Release);
        for shard in &self.shards {
            shard.write().clear();
        }
    }
}

/// Positioned-read handle on one segment, see [`HeadChunksReader::pin_segment`].
pub(crate) struct PinnedSegment {
    seq: usize,
    file: ActiveReadFile,
}

#[cfg(test)]
thread_local! {
    /// Successful `map_and_validate_file` calls left on this thread before each further one fails
    /// like an exhausted `vm.max_map_count`; `None` disables the cap.
    pub(crate) static MMAP_CALLS_LEFT_FOR_TEST: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
    /// Fails every read-only segment open on this thread like an exhausted descriptor table.
    pub(crate) static DENY_READ_OPENS_FOR_TEST: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Fails every writable rollback reopen on this thread like an exhausted descriptor table.
    pub(crate) static DENY_WRITABLE_REOPEN_FOR_TEST: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn deny_read_open_for_test() -> io::Result<()> {
    if DENY_READ_OPENS_FOR_TEST.with(std::cell::Cell::get) {
        return Err(io::Error::from_raw_os_error(libc::EMFILE));
    }
    Ok(())
}

/// Memory-mapped reader for Prometheus `chunks_head/000001`, ... files.
/// Sealed segments (`< active_seq`) are mapped read-only; the currently active
/// writable segment (`active_seq`) is read via positioned `pread` I/O and never
/// memory-mapped, avoiding UB/SIGBUS on concurrent appends or rollbacks.
pub struct HeadChunksReader {
    dir: PathBuf,
    files: BTreeMap<usize, Mmap>,
    active_file: Option<(usize, ActiveReadFile)>,
}

impl HeadChunksReader {
    /// Opens and memory-maps all head chunk files in `dir`, repairing any empty/zeroed
    /// trailing file left behind by a crash before header write (startup only).
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, HeadChunksError> {
        Self::open_inner(dir.as_ref(), true, None)
    }

    /// Opens and memory-maps all head chunk files in `dir` WITHOUT repairing or deleting
    /// files on disk (safe for runtime refreshes while [`HeadChunksWriter`] is active).
    pub fn open_no_repair(dir: impl AsRef<Path>) -> Result<Self, HeadChunksError> {
        Self::open_inner(dir.as_ref(), false, None)
    }

    /// Opens head chunk files without repair, keeping `active_seq` on positioned `pread`
    /// I/O instead of mapping it into memory.
    pub fn open_no_repair_with_active(
        dir: impl AsRef<Path>,
        active_seq: Option<usize>,
    ) -> Result<Self, HeadChunksError> {
        Self::open_inner(dir.as_ref(), false, active_seq)
    }

    fn open_inner(
        dir: &Path,
        repair: bool,
        active_seq: Option<usize>,
    ) -> Result<Self, HeadChunksError> {
        let dir = dir.to_path_buf();
        let mut paths = list_chunk_files(&dir)?;
        if repair {
            repair_last_chunk_file(&mut paths)?;
        }

        let mut files = BTreeMap::new();
        let mut active_file = None;
        let mut prev_seq: Option<usize> = None;

        for (seq, path) in paths {
            if let Some(prev) = prev_seq {
                if seq != prev + 1 {
                    return Err(HeadChunksError::NonSequentialFiles { prev, next: seq });
                }
            }
            prev_seq = Some(seq);

            if active_seq == Some(seq) {
                let arf = Self::validate_active_file(&path)?;
                active_file = Some((seq, arf));
            } else {
                let mmap = Self::map_and_validate_file(&path)?;
                files.insert(seq, mmap);
            }
        }

        Ok(Self {
            dir,
            files,
            active_file,
        })
    }

    fn validate_active_file(path: &Path) -> Result<ActiveReadFile, HeadChunksError> {
        let arf = ActiveReadFile::open_read_only(path)?;
        let mut hdr = [0u8; HEAD_CHUNK_FILE_HEADER_SIZE];
        let n = arf.read_at_all(&mut hdr, 0)?;
        if n < HEAD_CHUNK_FILE_HEADER_SIZE {
            return Err(HeadChunksError::InvalidFile {
                path: path.to_path_buf(),
                message: "invalid head chunk file header: invalid size".to_string(),
            });
        }
        let magic = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
        if magic != MAGIC_HEAD_CHUNKS {
            return Err(HeadChunksError::InvalidFile {
                path: path.to_path_buf(),
                message: format!("invalid magic number {magic:x}"),
            });
        }
        let version = hdr[MAGIC_CHUNKS_SIZE];
        if version != HEAD_CHUNKS_FORMAT_V1 {
            return Err(HeadChunksError::InvalidFile {
                path: path.to_path_buf(),
                message: format!("invalid chunk format version {version}"),
            });
        }
        Ok(arf)
    }

    fn map_and_validate_file(path: &Path) -> Result<Mmap, HeadChunksError> {
        #[cfg(test)]
        MMAP_CALLS_LEFT_FOR_TEST.with(|left| match left.get() {
            Some(0) => Err(io::Error::new(io::ErrorKind::OutOfMemory, "injected mmap failure")),
            Some(n) => {
                left.set(Some(n - 1));
                Ok(())
            }
            None => Ok(()),
        })?;
        #[cfg(test)]
        deny_read_open_for_test()?;
        let file = File::open(path)?;
        // SAFETY: files are opened read-only for mmap inspection of persisted head chunks.
        let mmap = unsafe { MmapOptions::new().map(&file)? };

        // Header validation errors are NOT `CorruptionErr` in Go
        // (`openMMapFiles` returns plain `fmt.Errorf`), so they are fatal for
        // `NewHead` and never trigger the m-map chunk repair path.
        if mmap.len() < HEAD_CHUNK_FILE_HEADER_SIZE {
            return Err(HeadChunksError::InvalidFile {
                path: path.to_path_buf(),
                message: "invalid head chunk file header: invalid size".to_string(),
            });
        }
        let magic = u32::from_be_bytes([mmap[0], mmap[1], mmap[2], mmap[3]]);
        if magic != MAGIC_HEAD_CHUNKS {
            return Err(HeadChunksError::InvalidFile {
                path: path.to_path_buf(),
                message: format!("invalid magic number {magic:x}"),
            });
        }
        let version = mmap[MAGIC_CHUNKS_SIZE];
        if version != HEAD_CHUNKS_FORMAT_V1 {
            return Err(HeadChunksError::InvalidFile {
                path: path.to_path_buf(),
                message: format!("invalid chunk format version {version}"),
            });
        }
        Ok(mmap)
    }

    /// Refreshes mapped segments in place without repairing/deleting files on disk.
    /// Sealed segments (`< active_seq`) are mapped read-only; the currently active
    /// writable segment (`active_seq`) is kept as a positioned `ActiveReadFile` handle
    /// and never memory-mapped.
    pub fn refresh_in_place(&mut self) -> Result<(), HeadChunksError> {
        self.refresh_in_place_with_active(None)
    }

    /// Refreshes mapped segments in place with explicit knowledge of the writer's
    /// currently open writable `active_seq`.
    pub fn refresh_in_place_with_active(
        &mut self,
        active_seq: Option<usize>,
    ) -> Result<(), HeadChunksError> {
        let paths = list_chunk_files(&self.dir)?;
        let prev_tail_seq = self.files.keys().next_back().copied();

        // Handles on files gone from disk go now. Everything else is staged and committed only
        // once every segment opened and validated, so a refresh failing on EMFILE, ENOMEM or
        // `vm.max_map_count` leaves the existing handles serving every published ref.
        self.files.retain(|seq, _| paths.contains_key(seq));
        if self.active_file.as_ref().is_some_and(|(s, _)| !paths.contains_key(s)) {
            self.active_file = None;
        }

        let mut staged_maps = Vec::new();
        let mut staged_active = None;
        let mut prev_seq: Option<usize> = None;
        for (&seq, path) in &paths {
            if let Some(prev) = prev_seq {
                if seq != prev + 1 {
                    return Err(HeadChunksError::NonSequentialFiles { prev, next: seq });
                }
            }
            prev_seq = Some(seq);

            if active_seq == Some(seq) {
                if !self.active_file.as_ref().is_some_and(|(s, _)| *s == seq) {
                    staged_active = Some((seq, Self::validate_active_file(path)?));
                }
                continue;
            }

            if let Some(existing) = self.files.get(&seq) {
                if prev_tail_seq != Some(seq) || fs::metadata(path)?.len() as usize == existing.len() {
                    continue;
                }
            }
            staged_maps.push((seq, Self::map_and_validate_file(path)?));
        }

        if let Some(seq) = active_seq {
            self.files.remove(&seq);
        }
        self.files.extend(staged_maps);
        if staged_active.is_some() {
            self.active_file = staged_active;
        } else if let Some((s, ref arf)) = self.active_file {
            if Some(s) != active_seq {
                self.active_file = None;
            } else {
                arf.invalidate_tail_page();
            }
        }

        Ok(())
    }

    /// Drops any mapped or active segments with sequence `>= min_drop_seq`
    /// (must be called before unlinking rolled-back segments on disk).
    pub(crate) fn drop_segments_from(&mut self, min_drop_seq: usize) {
        let to_drop: Vec<usize> = self
            .files
            .keys()
            .copied()
            .filter(|&seq| seq >= min_drop_seq)
            .collect();
        for seq in to_drop {
            self.files.remove(&seq);
        }
        if let Some((s, ref arf)) = self.active_file {
            if s >= min_drop_seq {
                self.active_file = None;
            } else if s + 1 >= min_drop_seq {
                arf.invalidate_all();
            }
        }
    }

    /// Opens a positioned-read handle on a mapped `seq` before a rollback truncates it, so the
    /// refs that survive the rollback stay readable even if the segment cannot be remapped
    /// afterwards. A `seq` already on positioned reads keeps its handle and needs no new one.
    pub(crate) fn pin_segment(&self, seq: usize) -> Option<PinnedSegment> {
        if let Some((active_seq, ref arf)) = self.active_file {
            if active_seq == seq {
                arf.invalidate_all();
            }
            return None;
        }
        if !self.files.contains_key(&seq) {
            return None;
        }
        Self::validate_active_file(&head_chunk_file_path(&self.dir, seq))
            .ok()
            .map(|file| PinnedSegment { seq, file })
    }

    /// Called after a refresh failed following a rollback of `seq`. A mapping longer than the
    /// file (or one that cannot be stat'ed) is dropped so no access faults past its end, and if
    /// `seq` is then neither mapped nor held as the active file, `pin` takes the free
    /// positioned-read slot. A later successful refresh maps `seq` and releases it.
    pub(crate) fn keep_segment_readable(&mut self, seq: usize, pin: Option<PinnedSegment>) {
        if let Some(mmap) = self.files.get(&seq) {
            let disk_len = fs::metadata(head_chunk_file_path(&self.dir, seq)).map(|m| m.len() as usize);
            if matches!(disk_len, Ok(len) if len >= mmap.len()) {
                return;
            }
            self.files.remove(&seq);
        }
        if let Some((active_seq, ref arf)) = self.active_file {
            if active_seq == seq {
                arf.invalidate_all();
            }
            return;
        }
        if let Some(pin) = pin.filter(|p| p.seq == seq) {
            self.active_file = Some((pin.seq, pin.file));
        }
    }

    #[cfg(test)]
    pub(crate) fn positioned_read_seq(&self) -> Option<usize> {
        self.active_file.as_ref().map(|(s, _)| *s)
    }

    #[cfg(test)]
    pub(crate) fn is_mapped(&self, seq: usize) -> bool {
        self.files.contains_key(&seq)
    }

    #[inline]
    pub fn file_count(&self) -> usize {
        self.files.len() + usize::from(self.active_file.is_some())
    }

    #[inline]
    pub fn has_file(&self, seq: usize) -> bool {
        self.files.contains_key(&seq)
            || self.active_file.as_ref().is_some_and(|(s, _)| *s == seq)
    }

    pub fn max_seq(&self) -> usize {
        self.files
            .keys()
            .next_back()
            .copied()
            .into_iter()
            .chain(self.active_file.as_ref().map(|(s, _)| *s))
            .max()
            .unwrap_or(0)
    }

    /// Reads and CRC-validates the chunk referenced by `chunk_ref`.
    pub fn chunk(&self, chunk_ref: ChunkDiskMapperRef) -> Result<EncodedChunk, HeadChunksError> {
        let (seq_u32, offset_u32) = chunk_ref.unpack();
        let seq = seq_u32 as usize;
        let start_of_entry = offset_u32 as usize;

        if let Some(mmap) = self.files.get(&seq) {
            return ChunkDiskMapper::decode_chunk_from_slice(&self.dir, seq, start_of_entry, mmap);
        }
        if let Some((active_seq, ref arf)) = self.active_file {
            if seq == active_seq {
                return ChunkDiskMapper::decode_chunk_from_active_file(
                    &self.dir,
                    seq,
                    start_of_entry,
                    arf,
                );
            }
        }
        Err(HeadChunksError::Corruption {
            dir: self.dir.clone(),
            file_index: seq as i64,
            message: format!("head chunk file index {seq} does not exist"),
        })
    }

    fn iterate_slice_raw<F>(
        dir: &Path,
        seq: usize,
        bytes: &[u8],
        mut f: F,
    ) -> Result<(), HeadChunksError>
    where
        F: FnMut(HeadChunkRecord, u8) -> Result<(), HeadChunksError>,
    {
        let file_end = bytes.len();
        let mut idx = HEAD_CHUNK_FILE_HEADER_SIZE;

        while idx < file_end {
            if file_end - idx < MAX_HEAD_CHUNK_META_SIZE {
                if bytes[idx..file_end].iter().all(|&b| b == 0) {
                    break;
                }
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: format!(
                        "trailing non-zero bytes without complete chunk header at offset {idx}"
                    ),
                });
            }

            let start_idx = idx;
            let chunk_ref = ChunkDiskMapperRef::new(seq as u32, start_idx as u32);

            let series_ref = u64::from_be_bytes([
                bytes[idx],
                bytes[idx + 1],
                bytes[idx + 2],
                bytes[idx + 3],
                bytes[idx + 4],
                bytes[idx + 5],
                bytes[idx + 6],
                bytes[idx + 7],
            ]);
            idx += SERIES_REF_SIZE;
            let mint = i64::from_be_bytes([
                bytes[idx],
                bytes[idx + 1],
                bytes[idx + 2],
                bytes[idx + 3],
                bytes[idx + 4],
                bytes[idx + 5],
                bytes[idx + 6],
                bytes[idx + 7],
            ]);
            idx += MINT_MAXT_SIZE;
            let maxt = i64::from_be_bytes([
                bytes[idx],
                bytes[idx + 1],
                bytes[idx + 2],
                bytes[idx + 3],
                bytes[idx + 4],
                bytes[idx + 5],
                bytes[idx + 6],
                bytes[idx + 7],
            ]);
            idx += MINT_MAXT_SIZE;

            if series_ref == 0 && mint == 0 && maxt == 0 {
                break;
            }

            let raw_enc_byte = bytes[idx];
            idx += CHUNK_ENCODING_SIZE;
            let is_ooo = (raw_enc_byte & OUT_OF_ORDER_MASK) != 0;
            let stripped_enc = raw_enc_byte & !OUT_OF_ORDER_MASK;
            let encoding = Encoding::from_u8(stripped_enc).unwrap_or(Encoding::None);

            let (data_len, ulen) = decode_uvarint(
                &bytes[idx..(idx + MAX_CHUNK_LENGTH_FIELD_SIZE).min(file_end)],
            )
            .ok_or_else(|| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "invalid chunk length uvarint".to_string(),
            })?;
            idx += ulen;

            let data_len = usize::try_from(data_len).map_err(|_| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk data length overflow".to_string(),
            })?;
            let entry_end = idx
                .checked_add(data_len)
                .and_then(|end| end.checked_add(CRC_SIZE))
                .ok_or_else(|| HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: "chunk data length overflow".to_string(),
                })?;
            if data_len < 2 || entry_end > file_end {
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: "chunk data extends past end of head chunk file".to_string(),
                });
            }

            let raw_num_samples = u16::from_be_bytes([bytes[idx], bytes[idx + 1]]);
            let num_samples = match encoding {
                Encoding::HistogramSt | Encoding::FloatHistogramSt => raw_num_samples & 0x3FFF,
                _ => raw_num_samples,
            };
            idx += data_len;

            let expected_crc = u32::from_be_bytes([
                bytes[idx],
                bytes[idx + 1],
                bytes[idx + 2],
                bytes[idx + 3],
            ]);
            let actual_crc = crc32c::crc32c(&bytes[start_idx..idx]);
            if actual_crc != expected_crc {
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: format!(
                        "checksum mismatch expected:{expected_crc:#x}, actual:{actual_crc:#x}"
                    ),
                });
            }
            idx += CRC_SIZE;

            f(
                HeadChunkRecord {
                    series_ref,
                    chunk_ref,
                    mint,
                    maxt,
                    num_samples,
                    encoding,
                    is_ooo,
                },
                stripped_enc,
            )?;
        }
        Ok(())
    }

    fn read_active_file_bytes(arf: &ActiveReadFile) -> Result<Vec<u8>, HeadChunksError> {
        let len_u64 = arf.file_len()?;
        let len = usize::try_from(len_u64).map_err(|_| {
            HeadChunksError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                "active head chunk file exceeds addressable memory",
            ))
        })?;
        let mut buf = vec![0u8; len];
        let read_n = arf.read_at_all(&mut buf, 0)?;
        buf.truncate(read_n);
        Ok(buf)
    }

    /// Iterates over every chunk across all head chunk files in ascending sequence order,
    /// verifying CRC32C checksums for each entry.
    pub fn iterate_all_chunks<F>(&self, mut f: F) -> Result<(), HeadChunksError>
    where
        F: FnMut(HeadChunkRecord) -> Result<(), HeadChunksError>,
    {
        self.iterate_all_chunks_raw(|rec, _| f(rec))
    }

    /// Port of Go `ChunkDiskMapper.DeleteCorrupted`: deletes the corrupt head chunk file
    /// named by a [`HeadChunksError::Corruption`] and every file after it. Any other error
    /// cannot be handled and is returned as [`HeadChunksError::CannotHandle`].
    pub fn delete_corrupted(&mut self, original: &HeadChunksError) -> Result<(), HeadChunksError> {
        let HeadChunksError::Corruption { file_index, .. } = original else {
            return Err(HeadChunksError::CannotHandle(original.to_string()));
        };
        let mut segs: Vec<usize> = self
            .files
            .keys()
            .copied()
            .filter(|&seq| seq as i64 >= *file_index)
            .collect();
        if let Some((active_seq, _)) = self.active_file {
            if active_seq as i64 >= *file_index {
                segs.push(active_seq);
            }
        }
        segs.sort_unstable();
        segs.dedup();
        self.delete_files(&segs)
    }

    /// Port of Go `ChunkDiskMapper.Truncate(math.MaxUint32)` at startup (no file is being
    /// written yet): deletes every head chunk file.
    pub fn delete_all(&mut self) -> Result<(), HeadChunksError> {
        let mut segs: Vec<usize> = self.files.keys().copied().collect();
        if let Some((active_seq, _)) = self.active_file {
            segs.push(active_seq);
        }
        segs.sort_unstable();
        segs.dedup();
        self.delete_files(&segs)
    }

    /// Port of Go `ChunkDiskMapper.deleteFiles`: unmaps and removes the given files,
    /// stopping at the first removal error.
    fn delete_files(&mut self, segs: &[usize]) -> Result<(), HeadChunksError> {
        for &seq in segs {
            self.files.remove(&seq);
            if self.active_file.as_ref().is_some_and(|(s, _)| *s == seq) {
                self.active_file = None;
            }
        }
        for &seq in segs {
            fs::remove_file(head_chunk_file_path(&self.dir, seq))?;
        }
        Ok(())
    }

    /// Collects all [`HeadChunkRecord`]s into a vector.
    pub fn collect_all_chunks(&self) -> Result<Vec<HeadChunkRecord>, HeadChunksError> {
        let mut out = Vec::new();
        self.iterate_all_chunks(|rec| {
            out.push(rec);
            Ok(())
        })?;
        Ok(out)
    }

    /// Unmaps and deletes all head chunk files with sequence `< before_seq` in place.
    pub fn truncate_in_place(&mut self, before_seq: usize) -> Result<(), HeadChunksError> {
        self.truncate_in_place_except(before_seq, None)
    }

    /// Unmaps and deletes all head chunk files with sequence `< before_seq` except `active_seq`
    /// in place (`ChunkDiskMapper.Truncate` in Go `head_chunks.go`).
    pub fn truncate_in_place_except(
        &mut self,
        before_seq: usize,
        active_seq: Option<usize>,
    ) -> Result<(), HeadChunksError> {
        let to_remove: Vec<usize> = self
            .files
            .keys()
            .copied()
            .filter(|&seq| seq < before_seq && active_seq.is_none_or(|a| seq < a))
            .collect();
        for seq in to_remove {
            // Drop Mmap before unlinking so /proc/self/maps never retains `(deleted)` mappings.
            self.files.remove(&seq);
            let p = head_chunk_file_path(&self.dir, seq);
            match fs::remove_file(p) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(HeadChunksError::Io(e)),
            }
        }
        Ok(())
    }

    /// Deletes all head chunk files with sequence `< before_seq`.
    pub fn truncate(mut self, before_seq: usize) -> Result<Self, HeadChunksError> {
        self.truncate_in_place(before_seq)?;
        Ok(self)
    }

    /// Like [`Self::iterate_all_chunks`], also passing the raw masked-off encoding byte
    /// (`raw_enc & !OUT_OF_ORDER_MASK`) to `f`.
    pub fn iterate_all_chunks_raw<F>(&self, mut f: F) -> Result<(), HeadChunksError>
    where
        F: FnMut(HeadChunkRecord, u8) -> Result<(), HeadChunksError>,
    {
        let mut active_emitted = false;
        for (&seq, mmap) in &self.files {
            if !active_emitted {
                if let Some((active_seq, ref arf)) = self.active_file {
                    if active_seq < seq {
                        let bytes = Self::read_active_file_bytes(arf)?;
                        Self::iterate_slice_raw(&self.dir, active_seq, &bytes, &mut f)?;
                        active_emitted = true;
                    }
                }
            }
            Self::iterate_slice_raw(&self.dir, seq, mmap, &mut f)?;
        }
        if !active_emitted {
            if let Some((active_seq, ref arf)) = self.active_file {
                let bytes = Self::read_active_file_bytes(arf)?;
                Self::iterate_slice_raw(&self.dir, active_seq, &bytes, &mut f)?;
            }
        }
        Ok(())
    }
}

/// Reads the header bytes from `rdr` into `buf` and drops/closes `rdr` (Go `readChunkHeaderAndClose`).
pub fn read_chunk_header_and_close<R: Read>(mut rdr: R, buf: &mut [u8]) -> io::Result<usize> {
    let res = rdr.read(buf);
    drop(rdr);
    res
}

/// Deletes `path` using `remove_fn`, retrying with exponential backoff when `is_retryable` returns true.
pub fn remove_chunk_file_with_retry<F, P>(
    path: &Path,
    mut remove_fn: F,
    mut is_retryable: P,
) -> io::Result<()>
where
    F: FnMut(&Path) -> io::Result<()>,
    P: FnMut(&io::Error) -> bool,
{
    const INITIAL_BACKOFF: Duration = Duration::from_millis(1);
    const MAX_BACKOFF: Duration = Duration::from_millis(250);
    const DEADLINE: Duration = Duration::from_secs(2);

    let mut backoff = INITIAL_BACKOFF;
    let start = Instant::now();
    loop {
        match remove_fn(path) {
            Ok(()) => return Ok(()),
            Err(e) if !is_retryable(&e) || start.elapsed() >= DEADLINE => return Err(e),
            Err(_) => {
                thread::sleep(backoff);
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
        }
    }
}

/// Repairs the last head chunk file in `files` using an injectable `remove_fn` and retry predicate.
pub fn repair_last_chunk_file_with_remover<F, P>(
    files: &mut BTreeMap<usize, PathBuf>,
    mut remove_fn: F,
    mut is_retryable: P,
) -> Result<(), HeadChunksError>
where
    F: FnMut(&Path) -> io::Result<()>,
    P: FnMut(&io::Error) -> bool,
{
    let Some((&last_seq, last_path)) = files.iter().next_back() else {
        return Ok(());
    };
    if last_seq == 0 {
        return Ok(());
    }
    let f = File::open(last_path)?;
    let mut buf = [0u8; MAGIC_CHUNKS_SIZE];
    let n = read_chunk_header_and_close(f, &mut buf)?;
    if n < MAGIC_CHUNKS_SIZE || u32::from_be_bytes(buf) == 0 {
        match remove_chunk_file_with_retry(last_path, &mut remove_fn, &mut is_retryable) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(HeadChunksError::Io(e)),
        }
        files.remove(&last_seq);
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub enum ChunkPayload {
    Encoded(EncodedChunk),
    Raw { encoding: u8, bytes: Vec<u8> },
}

impl ChunkPayload {
    #[inline]
    pub fn encoding_u8(&self) -> u8 {
        match self {
            Self::Encoded(c) => c.encoding().as_u8(),
            Self::Raw { encoding, .. } => *encoding,
        }
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Encoded(c) => c.as_bytes(),
            Self::Raw { bytes, .. } => bytes,
        }
    }

    #[inline]
    pub fn as_encoded(&self) -> Option<&EncodedChunk> {
        match self {
            Self::Encoded(c) => Some(c),
            Self::Raw { .. } => None,
        }
    }
}

pub type ChunkWriteCallback = Box<dyn FnOnce(Result<(), HeadChunksError>) + Send>;

pub struct ChunkWriteJob {
    pub series_ref: u64,
    pub mint: i64,
    pub maxt: i64,
    pub chk: Option<ChunkPayload>,
    pub r#ref: ChunkDiskMapperRef,
    pub cut_file: bool,
    pub is_ooo: bool,
    pub callback: Option<ChunkWriteCallback>,
}

impl Default for ChunkWriteJob {
    fn default() -> Self {
        Self {
            series_ref: 0,
            mint: 0,
            maxt: 0,
            chk: None,
            r#ref: ChunkDiskMapperRef(0),
            cut_file: false,
            is_ooo: false,
            callback: None,
        }
    }
}

struct QueueSegment {
    segment: Vec<Option<ChunkWriteJob>>,
    next_read: usize,
    next_write: usize,
}

struct WriteJobQueueInner {
    segments: VecDeque<QueueSegment>,
    size: usize,
    closed: bool,
}

/// Bounded segmented blocking FIFO queue matching Go `tsdb/chunks/queue.go:writeJobQueue`.
pub struct WriteJobQueue {
    max_size: usize,
    segment_size: usize,
    inner: Mutex<WriteJobQueueInner>,
    pushed: Condvar,
    popped: Condvar,
}

impl WriteJobQueue {
    pub fn new(max_size: usize, segment_size: usize) -> Self {
        assert!(max_size > 0 && segment_size > 0, "invalid queue");
        Self {
            max_size,
            segment_size,
            inner: Mutex::new(WriteJobQueueInner {
                segments: VecDeque::new(),
                size: 0,
                closed: false,
            }),
            pushed: Condvar::new(),
            popped: Condvar::new(),
        }
    }

    pub fn close(&self) {
        let mut g = self.inner.lock();
        g.closed = true;
        self.pushed.notify_all();
        self.popped.notify_all();
    }

    pub fn push(&self, job: ChunkWriteJob) -> bool {
        self.push_or_return(job).is_ok()
    }

    fn push_or_return(&self, job: ChunkWriteJob) -> Result<(), ChunkWriteJob> {
        let mut g = self.inner.lock();
        while !g.closed && g.size >= self.max_size {
            self.popped.wait(&mut g);
        }
        if g.closed {
            return Err(job);
        }
        let need_new = match g.segments.back() {
            None => true,
            Some(last) => last.next_write >= self.segment_size,
        };
        if need_new {
            let mut segment = Vec::with_capacity(self.segment_size);
            segment.resize_with(self.segment_size, || None);
            g.segments.push_back(QueueSegment {
                segment,
                next_read: 0,
                next_write: 0,
            });
        }
        let last = g.segments.back_mut().unwrap();
        let nw = last.next_write;
        last.segment[nw] = Some(job);
        last.next_write += 1;
        g.size += 1;
        self.pushed.notify_one();
        Ok(())
    }

    pub fn pop(&self) -> Option<ChunkWriteJob> {
        let mut g = self.inner.lock();
        while g.size == 0 {
            if g.closed {
                return None;
            }
            self.pushed.wait(&mut g);
        }
        let pop_front = {
            let first = g.segments.front_mut().unwrap();
            let nr = first.next_read;
            let job = first.segment[nr].take().expect("queue slot occupied");
            first.next_read += 1;
            (job, first.next_read >= self.segment_size)
        };
        g.size -= 1;
        if pop_front.1 {
            g.segments.pop_front();
        }
        let job = pop_front.0;
        self.popped.notify_one();
        Some(job)
    }

    pub fn length(&self) -> usize {
        self.inner.lock().size
    }

    #[doc(hidden)]
    pub fn assert_invariants(&self) {
        let g = self.inner.lock();
        let mut total_size = 0usize;
        let len = g.segments.len();
        for (idx, s) in g.segments.iter().enumerate() {
            assert_eq!(s.segment.len(), self.segment_size);
            assert!(s.next_read <= s.next_write);
            total_size += s.next_write - s.next_read;
            let is_first = idx == 0;
            let is_last = idx + 1 == len;
            if !is_first {
                assert_eq!(s.next_read, 0);
            }
            if is_first && s.next_read == s.next_write {
                assert!(s.next_write < s.segment.len());
            }
            if !is_first && !is_last {
                assert_eq!(s.next_write, s.segment.len());
            }
            assert!(s.next_write > 0);
        }
        assert_eq!(g.size, total_size);
    }

    #[doc(hidden)]
    pub fn first_segment_indices(&self) -> Option<(usize, usize)> {
        self.inner
            .lock()
            .segments
            .front()
            .map(|s| (s.next_read, s.next_write))
    }
}

pub type WriteChunkFn = Arc<
    dyn Fn(u64, i64, i64, Option<ChunkPayload>, ChunkDiskMapperRef, bool, bool) -> Result<(), HeadChunksError>
        + Send
        + Sync,
>;

const MAX_CHUNK_QUEUE_SEGMENT_SIZE: usize = 8192;

struct ChunkRefMapState {
    map: HashMap<ChunkDiskMapperRef, ChunkPayload>,
    peak_size: usize,
    last_shrink: Instant,
}

/// Async non-blocking chunk write queue matching Go `tsdb/chunks/chunk_write_queue.go`.
pub struct ChunkWriteQueue {
    jobs: Arc<WriteJobQueue>,
    ref_map: Arc<RwLock<ChunkRefMapState>>,
    is_running: Mutex<bool>,
    worker: Mutex<Option<JoinHandle<()>>>,
    write_chunk: Arc<RwLock<WriteChunkFn>>,
    metrics: Option<crate::metrics::ChunkWriteQueueMetrics>,
}

impl ChunkWriteQueue {
    pub fn new(
        metrics: Option<crate::metrics::ChunkWriteQueueMetrics>,
        size: usize,
        write_chunk: WriteChunkFn,
    ) -> Self {
        let seg_size = size.min(MAX_CHUNK_QUEUE_SEGMENT_SIZE);
        let jobs = Arc::new(WriteJobQueue::new(size, seg_size));
        let ref_map = Arc::new(RwLock::new(ChunkRefMapState {
            map: HashMap::new(),
            peak_size: 0,
            last_shrink: Instant::now(),
        }));
        let write_chunk = Arc::new(RwLock::new(write_chunk));

        let q = Self {
            jobs,
            ref_map,
            is_running: Mutex::new(false),
            worker: Mutex::new(None),
            write_chunk,
            metrics,
        };
        q.start();
        q
    }

    fn start(&self) {
        let jobs = Arc::clone(&self.jobs);
        let ref_map = Arc::clone(&self.ref_map);
        let write_chunk = Arc::clone(&self.write_chunk);
        let metrics = self.metrics.clone();
        let handle = thread::Builder::new()
            .name("chunk-write-queue".to_string())
            .spawn(move || {
                while let Some(mut job) = jobs.pop() {
                    let f = Arc::clone(&*write_chunk.read());
                    let payload = job.chk.take();
                    let res = f(
                        job.series_ref,
                        job.mint,
                        job.maxt,
                        payload,
                        job.r#ref,
                        job.is_ooo,
                        job.cut_file,
                    );
                    if let Some(cb) = job.callback.take() {
                        cb(res);
                    }
                    let mut g = ref_map.write();
                    g.map.remove(&job.r#ref);
                    if let Some(ref m) = metrics {
                        m.completed.inc();
                    }
                    if g.map.is_empty()
                        && g.peak_size >= 1000
                        && g.last_shrink.elapsed() >= Duration::from_secs(600)
                    {
                        let new_cap = g.peak_size / 2;
                        g.map = HashMap::with_capacity(new_cap);
                        g.peak_size = 0;
                        g.last_shrink = Instant::now();
                    }
                }
            })
            .expect("spawn chunk-write-queue worker");
        *self.worker.lock() = Some(handle);
        *self.is_running.lock() = true;
    }

    pub fn set_write_chunk_for_test(&self, f: WriteChunkFn) {
        *self.write_chunk.write() = f;
    }

    pub fn write_chunk_fn(&self) -> WriteChunkFn {
        Arc::clone(&*self.write_chunk.read())
    }

    pub fn add_job(&self, job: ChunkWriteJob) -> Result<(), HeadChunksError> {
        self.add_job_with_return(job).map_err(|b| b.0)
    }

    pub(crate) fn add_job_with_return(
        &self,
        job: ChunkWriteJob,
    ) -> Result<(), Box<(HeadChunksError, ChunkWriteJob)>> {
        let mut running = self.is_running.lock();
        if !*running {
            return Err(Box::new((HeadChunksError::Closed, job)));
        }
        {
            let mut g = self.ref_map.write();
            let val = job.chk.clone().unwrap_or(ChunkPayload::Raw {
                encoding: 0,
                bytes: Vec::new(),
            });
            g.map.insert(job.r#ref, val);
            if g.map.len() > g.peak_size {
                g.peak_size = g.map.len();
            }
        }
        let ref_id = job.r#ref;
        if let Err(job) = self.jobs.push_or_return(job) {
            self.ref_map.write().map.remove(&ref_id);
            *running = false;
            return Err(Box::new((HeadChunksError::Closed, job)));
        }
        if let Some(ref m) = self.metrics {
            m.adds.inc();
        }
        Ok(())
    }

    pub fn get(&self, ref_id: ChunkDiskMapperRef) -> Option<ChunkPayload> {
        let g = self.ref_map.read();
        g.map.get(&ref_id).cloned()
    }

    pub fn queue_size(&self) -> usize {
        self.ref_map.read().map.len()
    }

    pub fn queue_is_empty(&self) -> bool {
        self.queue_size() == 0
    }

    pub fn queue_is_full(&self) -> bool {
        self.queue_size() == self.jobs.max_size + 1
    }

    pub fn stop(&self) {
        let mut running = self.is_running.lock();
        if !*running {
            return;
        }
        *running = false;
        drop(running);
        self.jobs.close();
        if let Some(handle) = self.worker.lock().take() {
            let _ = handle.join();
        }
    }
}

impl Drop for ChunkWriteQueue {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Default)]
struct EvtlPos {
    seq: u64,
    offset: u64,
    cut_file: bool,
}

impl EvtlPos {
    fn bytes_to_write_for_chunk(chk_len: usize) -> u64 {
        let mut len_buf = [0u8; MAX_CHUNK_LENGTH_FIELD_SIZE];
        let ulen = put_uvarint(&mut len_buf, chk_len as u64);
        (SERIES_REF_SIZE + 2 * MINT_MAXT_SIZE + CHUNK_ENCODING_SIZE + ulen + chk_len + CRC_SIZE)
            as u64
    }

    fn should_cut_new_file(&self, bytes_to_write: u64) -> bool {
        if self.cut_file || self.seq == 0 {
            return true;
        }
        (self.offset + bytes_to_write) > MAX_HEAD_CHUNK_FILE_SIZE as u64
    }

    fn advance_to_new_file(&mut self) {
        self.seq += 1;
        self.offset = HEAD_CHUNK_FILE_HEADER_SIZE as u64;
    }

    fn get_next_chunk_ref(&mut self, chk_len: usize) -> (ChunkDiskMapperRef, bool) {
        let bytes_to_write = Self::bytes_to_write_for_chunk(chk_len);
        let mut cut_file = false;
        if self.should_cut_new_file(bytes_to_write) {
            self.advance_to_new_file();
            self.cut_file = false;
            cut_file = true;
        }
        let chk_offset = self.offset;
        self.offset += bytes_to_write;
        (ChunkDiskMapperRef::new(self.seq as u32, chk_offset as u32), cut_file)
    }
}



struct MapperReadState {
    /// Sealed, immutable head chunk files mapped read-only.
    /// Active `cur_file` is never inserted here as an `Mmap`.
    mmaps: BTreeMap<usize, Arc<Mmap>>,
    /// Read-only handle for positioned I/O on the currently active unsealed file.
    active_file: Option<(usize, Arc<ActiveReadFile>)>,
    cur_file_seq: usize,
    closed: bool,
}

struct MapperWriteState {
    cur_file: Option<File>,
    cur_coord: Option<Arc<ActiveSegmentCoord>>,
    cur_file_seq: usize,
    cur_file_offset: usize,
    file_maxt_set: bool,
    write_buf: Vec<u8>,
    write_buffer_size: usize,
    closed: bool,
}

/// Full Go `chunks.ChunkDiskMapper` supporting buffered writes, optional async `ChunkWriteQueue`,
/// in-memory buffered chunk reads, mmap reads for sealed files, positioned I/O for the active file,
/// `IterateAllChunks`, and `Truncate`.
///
/// Strict lock acquisition order: `evtl_pos` -> `write_path_mtx` -> `read_path_mtx` -> `chunk_buffer`.
pub struct ChunkDiskMapper {
    dir: PathBuf,
    evtl_pos: Mutex<EvtlPos>,
    read_path_mtx: RwLock<MapperReadState>,
    write_path_mtx: Mutex<MapperWriteState>,
    chunk_buffer: RwLock<HashMap<ChunkDiskMapperRef, ChunkPayload>>,
    write_queue: std::sync::OnceLock<Arc<ChunkWriteQueue>>,
}

impl ChunkDiskMapper {
    pub fn open(
        dir: impl AsRef<Path>,
        write_buffer_size: usize,
        write_queue_size: usize,
        queue_metrics: Option<crate::metrics::ChunkWriteQueueMetrics>,
    ) -> Result<Arc<Self>, HeadChunksError> {
        if !write_buffer_size.is_multiple_of(1024) {
            return Err(HeadChunksError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("ChunkDiskMapper write buffer size should be a multiple of 1024 (actual: {write_buffer_size})"),
            )));
        }
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let mut files = list_chunk_files(&dir)?;
        repair_last_chunk_file(&mut files)?;

        let mut mmaps = BTreeMap::new();
        let mut prev_seq: Option<usize> = None;
        for (seq, path) in &files {
            if let Some(prev) = prev_seq {
                if *seq != prev + 1 {
                    return Err(HeadChunksError::NonSequentialFiles {
                        prev,
                        next: *seq,
                    });
                }
            }
            prev_seq = Some(*seq);
            let mmap = HeadChunksReader::map_and_validate_file(path)?;
            mmaps.insert(*seq, Arc::new(mmap));
        }
        let last_seq = prev_seq.unwrap_or(0);

        let cdm = Arc::new(Self {
            dir,
            evtl_pos: Mutex::new(EvtlPos {
                seq: last_seq as u64,
                offset: 0,
                cut_file: last_seq > 0,
            }),
            read_path_mtx: RwLock::new(MapperReadState {
                mmaps,
                active_file: None,
                cur_file_seq: last_seq,
                closed: false,
            }),
            write_path_mtx: Mutex::new(MapperWriteState {
                cur_file: None,
                cur_coord: None,
                cur_file_seq: last_seq,
                cur_file_offset: 0,
                file_maxt_set: false,
                write_buf: Vec::with_capacity(write_buffer_size),
                write_buffer_size,
                closed: false,
            }),
            chunk_buffer: RwLock::new(HashMap::new()),
            write_queue: std::sync::OnceLock::new(),
        });

        if write_queue_size > 0 {
            let weak = Arc::downgrade(&cdm);
            let write_fn: WriteChunkFn = Arc::new(move |series_ref, mint, maxt, chk, ref_id, is_ooo, cut_file| {
                let Some(cdm) = weak.upgrade() else {
                    return Err(HeadChunksError::Closed);
                };
                let payload = chk.expect("chunk payload must be present");
                cdm.write_chunk_internal(series_ref, mint, maxt, &payload, ref_id, is_ooo, cut_file)
            });
            let queue = Arc::new(ChunkWriteQueue::new(queue_metrics, write_queue_size, write_fn));
            let _ = cdm.write_queue.set(queue);
        }
        Ok(cdm)
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn write_queue(&self) -> Option<&Arc<ChunkWriteQueue>> {
        self.write_queue.get()
    }

    pub fn is_queue_empty(&self) -> bool {
        self.write_queue.get().is_none_or(|q| q.queue_is_empty())
    }

    pub fn cur_file_sequence(&self) -> usize {
        self.write_path_mtx.lock().cur_file_seq
    }

    pub fn write_buf_buffered(&self) -> usize {
        self.write_path_mtx.lock().write_buf.len()
    }

    pub fn mmapped_file_count(&self) -> usize {
        let r = self.read_path_mtx.read();
        r.mmaps.len() + usize::from(r.active_file.is_some())
    }

    pub fn has_mmapped_file(&self, seq: usize) -> bool {
        let r = self.read_path_mtx.read();
        r.mmaps.contains_key(&seq) || r.active_file.as_ref().is_some_and(|(s, _)| *s == seq)
    }

    pub fn file_maxt_set(&self) -> bool {
        self.write_path_mtx.lock().file_maxt_set
    }

    pub fn cut_new_file(&self) {
        self.evtl_pos.lock().cut_file = true;
    }

    #[doc(hidden)]
    pub fn cut_empty_file_for_test(&self) -> Result<(), HeadChunksError> {
        let seq = {
            let mut pos = self.evtl_pos.lock();
            pos.advance_to_new_file();
            pos.seq as usize
        };
        let mut st = self.write_path_mtx.lock();
        self.cut_seq_locked(&mut st, seq)
    }

    fn flush_buffer_locked(
        st: &mut MapperWriteState,
        read_path_mtx: &RwLock<MapperReadState>,
        chunk_buffer: &RwLock<HashMap<ChunkDiskMapperRef, ChunkPayload>>,
    ) -> Result<(), HeadChunksError> {
        if !st.write_buf.is_empty() {
            let old_off = st.cur_file_offset;
            let len = st.write_buf.len();
            if let Some(ref mut f) = st.cur_file {
                f.write_all(&st.write_buf)?;
                f.flush()?;
                st.cur_file_offset += len;
                if let Some(ref coord) = st.cur_coord {
                    coord
                        .flushed_watermark
                        .store(st.cur_file_offset as u64, Ordering::Release);
                }
            }
            st.write_buf.clear();
            let r = read_path_mtx.read();
            if let Some((active_seq, ref arf)) = r.active_file {
                if active_seq == st.cur_file_seq {
                    arf.invalidate_range(old_off, old_off + len);
                }
            }
        }
        chunk_buffer.write().clear();
        Ok(())
    }

    fn finalize_cur_file_locked(
        &self,
        st: &mut MapperWriteState,
        map_sealed: bool,
    ) -> Result<(), HeadChunksError> {
        if st.cur_file.is_some() {
            Self::flush_buffer_locked(st, &self.read_path_mtx, &self.chunk_buffer)?;
            if let Some(f) = st.cur_file.take() {
                f.sync_all()?;
                drop(f);
            }
            st.cur_coord = None;
            let seq = st.cur_file_seq;
            if map_sealed {
                let path = head_chunk_file_path(&self.dir, seq);
                let mmap = HeadChunksReader::map_and_validate_file(&path)?;
                let mut r = self.read_path_mtx.write();
                r.active_file = None;
                r.mmaps.insert(seq, Arc::new(mmap));
            } else {
                self.read_path_mtx.write().active_file = None;
            }
        }
        Ok(())
    }

    fn cut_seq_locked(&self, st: &mut MapperWriteState, file_seq: usize) -> Result<(), HeadChunksError> {
        self.finalize_cur_file_locked(st, true)?;
        let path = head_chunk_file_path(&self.dir, file_seq);
        let tmp_path = self.dir.join(format!(".{file_seq:06}.tmp"));
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&tmp_path)?;
        #[cfg(unix)]
        {
            let prealloc_len = HEAD_CHUNK_FILE_PREALLOCATION_SIZE as u64;
            if let Err(e) = f.set_len(prealloc_len).and_then(|()| f.seek(SeekFrom::Start(0))) {
                drop(f);
                let _ = fs::remove_file(&tmp_path);
                return Err(HeadChunksError::Io(e));
            }
        }
        let mut hdr = [0u8; HEAD_CHUNK_FILE_HEADER_SIZE];
        hdr[..MAGIC_CHUNKS_SIZE].copy_from_slice(&MAGIC_HEAD_CHUNKS.to_be_bytes());
        hdr[MAGIC_CHUNKS_SIZE] = HEAD_CHUNKS_FORMAT_V1;
        if let Err(e) = f.write_all(&hdr).and_then(|()| f.flush()) {
            drop(f);
            let _ = fs::remove_file(&tmp_path);
            return Err(HeadChunksError::Io(e));
        }
        let coord = register_active_segment_coord(&f, &path, HEAD_CHUNK_FILE_HEADER_SIZE as u64);
        if let Err(e) = fs::rename(&tmp_path, &path) {
            drop(coord);
            drop(f);
            let _ = fs::remove_file(&tmp_path);
            return Err(HeadChunksError::Io(e));
        }
        let active_read = Arc::new(ActiveReadFile::open_read_only(&path)?);
        {
            let mut r = self.read_path_mtx.write();
            r.active_file = Some((file_seq, active_read));
            r.cur_file_seq = file_seq;
        }
        st.cur_coord = coord;
        st.cur_file = Some(f);
        st.cur_file_seq = file_seq;
        st.cur_file_offset = HEAD_CHUNK_FILE_HEADER_SIZE;
        Ok(())
    }

    pub fn write_chunk<F>(
        &self,
        series_ref: u64,
        mint: i64,
        maxt: i64,
        chunk: EncodedChunk,
        is_ooo: bool,
        callback: F,
    ) -> ChunkDiskMapperRef
    where
        F: FnOnce(Result<(), HeadChunksError>) + Send + 'static,
    {
        self.write_payload(series_ref, mint, maxt, ChunkPayload::Encoded(chunk), is_ooo, callback)
    }

    pub fn write_payload<F>(
        &self,
        series_ref: u64,
        mint: i64,
        maxt: i64,
        payload: ChunkPayload,
        is_ooo: bool,
        callback: F,
    ) -> ChunkDiskMapperRef
    where
        F: FnOnce(Result<(), HeadChunksError>) + Send + 'static,
    {
        let mut pos = self.evtl_pos.lock();
        let (ref_id, cut_file) = pos.get_next_chunk_ref(payload.as_bytes().len());
        if let Some(q) = self.write_queue.get() {
            let job = ChunkWriteJob {
                series_ref,
                mint,
                maxt,
                chk: Some(payload),
                r#ref: ref_id,
                cut_file,
                is_ooo,
                callback: Some(Box::new(callback)),
            };
            if let Err(err_box) = q.add_job_with_return(job) {
                let (e, mut job) = *err_box;
                drop(pos);
                if let Some(cb) = job.callback.take() {
                    cb(Err(e));
                }
            }
            return ref_id;
        }
        let res = self.write_chunk_internal(series_ref, mint, maxt, &payload, ref_id, is_ooo, cut_file);
        drop(pos);
        callback(res);
        ref_id
    }

    #[allow(clippy::too_many_arguments)]
    fn write_chunk_internal(
        &self,
        series_ref: u64,
        mint: i64,
        maxt: i64,
        payload: &ChunkPayload,
        ref_id: ChunkDiskMapperRef,
        is_ooo: bool,
        cut_file: bool,
    ) -> Result<(), HeadChunksError> {
        let mut st = self.write_path_mtx.lock();
        if st.closed {
            return Err(HeadChunksError::Closed);
        }
        if cut_file {
            let (exp_seq, exp_off) = ref_id.unpack();
            self.cut_seq_locked(&mut st, exp_seq as usize)?;
            if st.cur_file_seq != exp_seq as usize || st.cur_file_offset != exp_off as usize {
                return Err(HeadChunksError::Io(io::Error::other(format!(
                    "expected newly cut file {exp_seq}:{exp_off}, got {}:{}",
                    st.cur_file_seq, st.cur_file_offset
                ))));
            }
        }

        let data = payload.as_bytes();
        let mut meta_buf = [0u8; MAX_HEAD_CHUNK_META_SIZE];
        meta_buf[0..8].copy_from_slice(&series_ref.to_be_bytes());
        meta_buf[8..16].copy_from_slice(&mint.to_be_bytes());
        meta_buf[16..24].copy_from_slice(&maxt.to_be_bytes());
        let mut enc_byte = payload.encoding_u8();
        if is_ooo {
            enc_byte |= OUT_OF_ORDER_MASK;
        }
        meta_buf[24] = enc_byte;
        let ulen = put_uvarint(&mut meta_buf[25..], data.len() as u64);
        let hdr_len = 25 + ulen;
        let crc = crc32c::crc32c(&meta_buf[..hdr_len]);
        let crc = crc32c::crc32c_append(crc, data);
        let needed = hdr_len + data.len() + CRC_SIZE;

        if needed < st.write_buffer_size && st.write_buf.len() + needed > st.write_buffer_size {
            Self::flush_buffer_locked(&mut st, &self.read_path_mtx, &self.chunk_buffer)?;
        }

        if needed >= st.write_buffer_size {
            Self::flush_buffer_locked(&mut st, &self.read_path_mtx, &self.chunk_buffer)?;
            let old_off = st.cur_file_offset;
            let cur_seq = st.cur_file_seq;
            let mut wrote = false;
            if let Some(ref mut f) = st.cur_file {
                f.write_all(&meta_buf[..hdr_len])?;
                f.write_all(data)?;
                f.write_all(&crc.to_be_bytes())?;
                f.flush()?;
                wrote = true;
            }
            if wrote {
                st.cur_file_offset += needed;
                if let Some(ref coord) = st.cur_coord {
                    coord
                        .flushed_watermark
                        .store(st.cur_file_offset as u64, Ordering::Release);
                }
                let r = self.read_path_mtx.read();
                if let Some((active_seq, ref arf)) = r.active_file {
                    if active_seq == cur_seq {
                        arf.invalidate_range(old_off, old_off + needed);
                    }
                }
            }
        } else {
            st.write_buf.extend_from_slice(&meta_buf[..hdr_len]);
            st.write_buf.extend_from_slice(data);
            st.write_buf.extend_from_slice(&crc.to_be_bytes());
            self.chunk_buffer.write().insert(ref_id, payload.clone());
        }
        Ok(())
    }

    fn decode_chunk_from_slice(
        dir: &Path,
        seq: usize,
        off: usize,
        bytes: &[u8],
    ) -> Result<EncodedChunk, HeadChunksError> {
        let chk_start = off
            .checked_add(SERIES_REF_SIZE + 2 * MINT_MAXT_SIZE)
            .ok_or_else(|| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk offset overflow".to_string(),
            })?;
        if chk_start
            .checked_add(MAX_CHUNK_LENGTH_FIELD_SIZE)
            .is_none_or(|end| end > bytes.len())
        {
            return Err(HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "not enough bytes to read chunk length".to_string(),
            });
        }
        let raw_enc = bytes[chk_start] & !OUT_OF_ORDER_MASK;
        let encoding = Encoding::from_u8(raw_enc).map_err(|_| HeadChunksError::Corruption {
            dir: dir.to_path_buf(),
            file_index: seq as i64,
            message: "invalid chunk encoding \"<unknown>\"".to_string(),
        })?;
        let len_start = chk_start + CHUNK_ENCODING_SIZE;
        let (data_len, ulen) = decode_uvarint(
            &bytes[len_start..(len_start + MAX_CHUNK_LENGTH_FIELD_SIZE).min(bytes.len())],
        )
        .ok_or_else(|| HeadChunksError::Corruption {
            dir: dir.to_path_buf(),
            file_index: seq as i64,
            message: "invalid chunk length uvarint".to_string(),
        })?;
        let data_len = usize::try_from(data_len).map_err(|_| HeadChunksError::Corruption {
            dir: dir.to_path_buf(),
            file_index: seq as i64,
            message: "chunk data length overflow".to_string(),
        })?;
        if data_len < 2 {
            return Err(HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk data extends past end of head chunk file".to_string(),
            });
        }
        let data_start = len_start + ulen;
        let data_end = data_start
            .checked_add(data_len)
            .ok_or_else(|| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk data length overflow".to_string(),
            })?;
        let chk_end = data_end
            .checked_add(CRC_SIZE)
            .ok_or_else(|| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk data length overflow".to_string(),
            })?;
        if chk_end > bytes.len() {
            return Err(HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "not enough bytes to read chunk data and CRC".to_string(),
            });
        }
        let expected_crc = u32::from_be_bytes([
            bytes[data_end],
            bytes[data_end + 1],
            bytes[data_end + 2],
            bytes[data_end + 3],
        ]);
        let actual_crc = crc32c::crc32c(&bytes[off..data_end]);
        if actual_crc != expected_crc {
            return Err(HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: format!(
                    "checksum mismatch expected:{expected_crc:#x}, actual:{actual_crc:#x}"
                ),
            });
        }
        EncodedChunk::from_bytes(encoding, bytes[data_start..data_end].to_vec()).map_err(|e| {
            HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: e.to_string(),
            }
        })
    }

    #[inline]
    fn try_decode_chunk_in_page_slice(
        bytes: &[u8],
        page_full: bool,
    ) -> Option<Result<EncodedChunk, bool>> {
        // Returns:
        // - Some(Ok(chunk)) on valid hit inside this single page
        // - Some(Err(true)) when the valid header indicates the chunk straddles the page boundary
        // - None when bytes are truncated/zeroed/corrupt (caller should reload page or fallback)
        const REL_ENC: usize = SERIES_REF_SIZE + 2 * MINT_MAXT_SIZE;
        const MIN_HDR_FOR_LEN: usize = REL_ENC + MAX_CHUNK_LENGTH_FIELD_SIZE;
        if bytes.len() < MIN_HDR_FOR_LEN {
            return if page_full { Some(Err(true)) } else { None };
        }
        let raw_enc = bytes[REL_ENC] & !OUT_OF_ORDER_MASK;
        let encoding = Encoding::from_u8(raw_enc).ok()?;
        let rel_len = REL_ENC + CHUNK_ENCODING_SIZE;
        let (data_len, ulen) = {
            let b0 = bytes[rel_len];
            if b0 < 0x80 {
                (b0 as usize, 1usize)
            } else if rel_len + 1 < bytes.len() && bytes[rel_len + 1] < 0x80 {
                (
                    ((b0 & 0x7f) as usize) | ((bytes[rel_len + 1] as usize) << 7),
                    2usize,
                )
            } else {
                let (v, n) = decode_uvarint(
                    &bytes[rel_len..bytes.len().min(rel_len + MAX_CHUNK_LENGTH_FIELD_SIZE)],
                )?;
                (usize::try_from(v).ok()?, n)
            }
        };
        if data_len < 2 {
            return None;
        }
        let rel_data_start = rel_len + ulen;
        let rel_data_end = rel_data_start.checked_add(data_len)?;
        let rel_chk_end = rel_data_end.checked_add(CRC_SIZE)?;
        if rel_chk_end > bytes.len() {
            return if page_full { Some(Err(true)) } else { None };
        }
        let expected_crc = u32::from_be_bytes([
            bytes[rel_data_end],
            bytes[rel_data_end + 1],
            bytes[rel_data_end + 2],
            bytes[rel_data_end + 3],
        ]);
        let actual_crc = crc32c::crc32c(&bytes[..rel_data_end]);
        if actual_crc != expected_crc {
            return None;
        }
        let chunk = EncodedChunk::from_bytes(encoding, bytes[rel_data_start..rel_data_end].to_vec())
            .ok()?;
        Some(Ok(chunk))
    }

    fn try_decode_chunk_across_cached_pages(
        off: usize,
        active_file: &ActiveReadFile,
    ) -> Result<Option<EncodedChunk>, HeadChunksError> {
        const STACK_READ_LEN: usize = 512;
        const REL_ENC: usize = SERIES_REF_SIZE + 2 * MINT_MAXT_SIZE;
        const MIN_HDR_FOR_LEN: usize = REL_ENC + MAX_CHUNK_LENGTH_FIELD_SIZE;
        let mut stack_buf = [0u8; STACK_READ_LEN];
        let hdr_read = active_file.read_cached_into(off, &mut stack_buf)?;
        if hdr_read < MIN_HDR_FOR_LEN {
            return Ok(None);
        }
        let raw_enc = stack_buf[REL_ENC] & !OUT_OF_ORDER_MASK;
        let Ok(encoding) = Encoding::from_u8(raw_enc) else {
            return Ok(None);
        };
        let rel_len = REL_ENC + CHUNK_ENCODING_SIZE;
        let Some((data_len, ulen)) = decode_uvarint(
            &stack_buf[rel_len..hdr_read.min(rel_len + MAX_CHUNK_LENGTH_FIELD_SIZE)],
        ) else {
            return Ok(None);
        };
        let Ok(data_len) = usize::try_from(data_len) else {
            return Ok(None);
        };
        if data_len < 2 {
            return Ok(None);
        }
        let rel_data_start = rel_len + ulen;
        let Some(rel_data_end) = rel_data_start.checked_add(data_len) else {
            return Ok(None);
        };
        let Some(rel_chk_end) = rel_data_end.checked_add(CRC_SIZE) else {
            return Ok(None);
        };
        let mut heap_buf;
        let full: &[u8] = if rel_chk_end <= hdr_read {
            &stack_buf[..rel_chk_end]
        } else {
            // Validate absolute end against segment length (and writer watermark when active)
            // before allocating, and grow incrementally in bounded page steps to prevent OOM on
            // corrupt cross-page varint lengths.
            let file_len = active_file.file_len()?;
            let max_valid_end = active_file
                .flushed_watermark()
                .map_or(file_len, |wm| wm.min(file_len));
            let Some(abs_end) = (off as u64).checked_add(rel_chk_end as u64) else {
                return Ok(None);
            };
            if abs_end > max_valid_end {
                return Ok(None);
            }
            let init_cap = rel_chk_end.min(ACTIVE_PAGE_SIZE);
            heap_buf = Vec::with_capacity(init_cap);
            heap_buf.extend_from_slice(&stack_buf[..hdr_read]);
            let mut cur_len = hdr_read;
            while cur_len < rel_chk_end {
                let step = (rel_chk_end - cur_len).min(ACTIVE_PAGE_SIZE);
                let start = cur_len;
                heap_buf.resize(start + step, 0);
                let got =
                    active_file.read_cached_into(off + start, &mut heap_buf[start..start + step])?;
                if got < step {
                    return Ok(None);
                }
                cur_len += got;
            }
            &heap_buf
        };
        let expected_crc = u32::from_be_bytes([
            full[rel_data_end],
            full[rel_data_end + 1],
            full[rel_data_end + 2],
            full[rel_data_end + 3],
        ]);
        if crc32c::crc32c(&full[..rel_data_end]) != expected_crc {
            return Ok(None);
        }
        Ok(EncodedChunk::from_bytes(encoding, full[rel_data_start..rel_data_end].to_vec()).ok())
    }

    fn decode_chunk_from_active_file(
        dir: &Path,
        seq: usize,
        off: usize,
        active_file: &ActiveReadFile,
    ) -> Result<EncodedChunk, HeadChunksError> {
        let page_idx = off >> ACTIVE_PAGE_SHIFT;
        let rel = off & (ACTIVE_PAGE_SIZE - 1);
        let shard = active_file.shard_for(page_idx);

        // Fast path: 1 shard read lock, 0 syscalls, 0 page copies.
        // Speculative cache-fill errors are treated as misses so an unreadable neighboring sector
        // cannot fail a healthy chunk read; only the exact uncached read propagates I/O errors.
        let gen = active_file.current_rollback_gen();
        let mut straddles = false;
        let mut had_cached_page = false;
        {
            let guard = shard.read();
            if let Some(page) = guard.get(page_idx, gen) {
                had_cached_page = true;
                if rel < page.len() {
                    match Self::try_decode_chunk_in_page_slice(
                        &page[rel..],
                        page.len() == ACTIVE_PAGE_SIZE,
                    ) {
                        Some(Ok(chunk)) => return Ok(chunk),
                        Some(Err(true)) => straddles = true,
                        _ => {}
                    }
                }
            }
        }

        if straddles {
            if let Ok(Some(chunk)) = Self::try_decode_chunk_across_cached_pages(off, active_file) {
                return Ok(chunk);
            }
        } else if !had_cached_page {
            // Cold page miss: populate 64 KiB page once, then decode from cache.
            if let Ok(true) = active_file.load_page(page_idx) {
                let gen_after = active_file.current_rollback_gen();
                let mut straddles_after_load = false;
                {
                    let guard = shard.read();
                    if let Some(page) = guard.get(page_idx, gen_after) {
                        if rel < page.len() {
                            match Self::try_decode_chunk_in_page_slice(
                                &page[rel..],
                                page.len() == ACTIVE_PAGE_SIZE,
                            ) {
                                Some(Ok(chunk)) => return Ok(chunk),
                                Some(Err(true)) => straddles_after_load = true,
                                _ => {}
                            }
                        }
                    }
                }
                if straddles_after_load {
                    if let Ok(Some(chunk)) =
                        Self::try_decode_chunk_across_cached_pages(off, active_file)
                    {
                        return Ok(chunk);
                    }
                }
            }
        } else {
            // Cached page failed decode: reload from disk once and retry before falling back.
            if let Ok(true) = active_file.load_page(page_idx) {
                let gen_after = active_file.current_rollback_gen();
                let mut straddles_after_reload = false;
                {
                    let guard = shard.read();
                    if let Some(page) = guard.get(page_idx, gen_after) {
                        if rel < page.len() {
                            match Self::try_decode_chunk_in_page_slice(
                                &page[rel..],
                                page.len() == ACTIVE_PAGE_SIZE,
                            ) {
                                Some(Ok(chunk)) => return Ok(chunk),
                                Some(Err(true)) => straddles_after_reload = true,
                                _ => {}
                            }
                        }
                    }
                }
                if straddles_after_reload {
                    active_file.invalidate_page(page_idx + 1);
                    if let Ok(Some(chunk)) =
                        Self::try_decode_chunk_across_cached_pages(off, active_file)
                    {
                        return Ok(chunk);
                    }
                }
            }
        }

        Self::decode_chunk_from_active_file_uncached(dir, seq, off, active_file)
    }

    fn decode_chunk_from_active_file_uncached(
        dir: &Path,
        seq: usize,
        off: usize,
        active_file: &ActiveReadFile,
    ) -> Result<EncodedChunk, HeadChunksError> {
        const STACK_READ_LEN: usize = 512;
        let chk_start = off
            .checked_add(SERIES_REF_SIZE + 2 * MINT_MAXT_SIZE)
            .ok_or_else(|| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk offset overflow".to_string(),
            })?;
        // Single 512-byte stack pread covers 99.9% of float XOR chunks in 1 syscall with zero
        // fstat() and zero intermediate heap buffer allocation.
        let mut stack_buf = [0u8; STACK_READ_LEN];
        let hdr_read = active_file.read_at_all(&mut stack_buf, off as u64)?;
        let min_hdr_for_len = SERIES_REF_SIZE + 2 * MINT_MAXT_SIZE + MAX_CHUNK_LENGTH_FIELD_SIZE;
        if hdr_read < min_hdr_for_len {
            return Err(HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "not enough bytes to read chunk length".to_string(),
            });
        }
        let rel_enc = chk_start - off;
        let raw_enc = stack_buf[rel_enc] & !OUT_OF_ORDER_MASK;
        let encoding = Encoding::from_u8(raw_enc).map_err(|_| HeadChunksError::Corruption {
            dir: dir.to_path_buf(),
            file_index: seq as i64,
            message: "invalid chunk encoding \"<unknown>\"".to_string(),
        })?;
        let rel_len = rel_enc + CHUNK_ENCODING_SIZE;
        let (data_len, ulen) = decode_uvarint(
            &stack_buf[rel_len..hdr_read.min(rel_len + MAX_CHUNK_LENGTH_FIELD_SIZE)],
        )
        .ok_or_else(|| HeadChunksError::Corruption {
            dir: dir.to_path_buf(),
            file_index: seq as i64,
            message: "invalid chunk length uvarint".to_string(),
        })?;
        let data_len = usize::try_from(data_len).map_err(|_| HeadChunksError::Corruption {
            dir: dir.to_path_buf(),
            file_index: seq as i64,
            message: "chunk data length overflow".to_string(),
        })?;
        if data_len < 2 {
            return Err(HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk data extends past end of head chunk file".to_string(),
            });
        }
        let rel_data_start = rel_len + ulen;
        let rel_data_end = rel_data_start
            .checked_add(data_len)
            .ok_or_else(|| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk data length overflow".to_string(),
            })?;
        let rel_chk_end = rel_data_end
            .checked_add(CRC_SIZE)
            .ok_or_else(|| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk data length overflow".to_string(),
            })?;

        let mut heap_buf;
        let full: &[u8] = if rel_chk_end <= hdr_read {
            &stack_buf[..rel_chk_end]
        } else {
            let file_len = active_file.file_len()?;
            let abs_end = (off as u64)
                .checked_add(rel_chk_end as u64)
                .ok_or_else(|| HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: "chunk data length overflow".to_string(),
                })?;
            if abs_end > file_len {
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: "not enough bytes to read chunk data and CRC".to_string(),
                });
            }
            heap_buf = vec![0u8; rel_chk_end];
            heap_buf[..hdr_read].copy_from_slice(&stack_buf[..hdr_read]);
            let tail_read =
                active_file.read_at_all(&mut heap_buf[hdr_read..], (off + hdr_read) as u64)?;
            if hdr_read + tail_read < rel_chk_end {
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: "not enough bytes to read chunk data and CRC".to_string(),
                });
            }
            &heap_buf
        };
        let expected_crc = u32::from_be_bytes([
            full[rel_data_end],
            full[rel_data_end + 1],
            full[rel_data_end + 2],
            full[rel_data_end + 3],
        ]);
        let actual_crc = crc32c::crc32c(&full[..rel_data_end]);
        if actual_crc != expected_crc {
            return Err(HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: format!(
                    "checksum mismatch expected:{expected_crc:#x}, actual:{actual_crc:#x}"
                ),
            });
        }
        EncodedChunk::from_bytes(encoding, full[rel_data_start..rel_data_end].to_vec()).map_err(
            |e| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: e.to_string(),
            },
        )
    }

    pub fn chunk(&self, ref_id: ChunkDiskMapperRef) -> Result<EncodedChunk, HeadChunksError> {
        let r = self.read_path_mtx.read();
        if r.closed {
            return Err(HeadChunksError::Closed);
        }
        if let Some(q) = self.write_queue.get() {
            if let Some(ChunkPayload::Encoded(c)) = q.get(ref_id) {
                return Ok(c);
            }
        }
        let (seq_u32, off_u32) = ref_id.unpack();
        let seq = seq_u32 as usize;
        let off = off_u32 as usize;
        if seq == r.cur_file_seq {
            if let Some(ChunkPayload::Encoded(c)) = self.chunk_buffer.read().get(&ref_id) {
                return Ok(c.clone());
            }
        }
        if let Some(mmap) = r.mmaps.get(&seq) {
            return Self::decode_chunk_from_slice(&self.dir, seq, off, mmap);
        }
        if let Some((active_seq, ref active_file)) = r.active_file {
            if active_seq == seq {
                return Self::decode_chunk_from_active_file(&self.dir, seq, off, active_file);
            }
        }
        if seq > r.cur_file_seq {
            return Err(HeadChunksError::Corruption {
                dir: self.dir.clone(),
                file_index: -1,
                message: format!("head chunk file index {seq} more than current open file"),
            });
        }
        Err(HeadChunksError::Corruption {
            dir: self.dir.clone(),
            file_index: seq as i64,
            message: format!("head chunk file index {seq} does not exist on disk"),
        })
    }

    fn iterate_slice_raw<F>(
        dir: &Path,
        seq: usize,
        bytes: &[u8],
        file_end: usize,
        f: &mut F,
    ) -> Result<(), HeadChunksError>
    where
        F: FnMut(HeadChunkRecord, u8) -> Result<(), HeadChunksError>,
    {
        let mut idx = HEAD_CHUNK_FILE_HEADER_SIZE;
        while idx < file_end {
            if file_end - idx < MAX_HEAD_CHUNK_META_SIZE {
                if bytes[idx..file_end].iter().all(|&b| b == 0) {
                    break;
                }
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: format!("trailing non-zero bytes at offset {idx}"),
                });
            }
            let start_idx = idx;
            let chunk_ref = ChunkDiskMapperRef::new(seq as u32, start_idx as u32);
            let series_ref = u64::from_be_bytes(bytes[idx..idx + 8].try_into().unwrap());
            idx += SERIES_REF_SIZE;
            let mint = i64::from_be_bytes(bytes[idx..idx + 8].try_into().unwrap());
            idx += MINT_MAXT_SIZE;
            let maxt = i64::from_be_bytes(bytes[idx..idx + 8].try_into().unwrap());
            idx += MINT_MAXT_SIZE;
            if series_ref == 0 && mint == 0 && maxt == 0 {
                break;
            }
            let raw_enc_byte = bytes[idx];
            idx += CHUNK_ENCODING_SIZE;
            let is_ooo = (raw_enc_byte & OUT_OF_ORDER_MASK) != 0;
            let stripped_enc = raw_enc_byte & !OUT_OF_ORDER_MASK;
            let encoding = Encoding::from_u8(stripped_enc).unwrap_or(Encoding::None);
            let Some((data_len, ulen)) = decode_uvarint(
                &bytes[idx..(idx + MAX_CHUNK_LENGTH_FIELD_SIZE).min(file_end)],
            ) else {
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: "invalid chunk length uvarint".to_string(),
                });
            };
            idx += ulen;
            let data_len = usize::try_from(data_len).map_err(|_| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk data length overflow".to_string(),
            })?;
            let data_end = idx.checked_add(data_len).ok_or_else(|| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk data length overflow".to_string(),
            })?;
            let chk_end = data_end.checked_add(CRC_SIZE).ok_or_else(|| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk data length overflow".to_string(),
            })?;
            if data_len < 2 || chk_end > file_end {
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: "chunk data extends past end of file".to_string(),
                });
            }
            let raw_num_samples = u16::from_be_bytes([bytes[idx], bytes[idx + 1]]);
            let num_samples = match encoding {
                Encoding::HistogramSt | Encoding::FloatHistogramSt => raw_num_samples & 0x3FFF,
                _ => raw_num_samples,
            };
            idx = data_end;
            let expected_crc = u32::from_be_bytes(bytes[idx..idx + CRC_SIZE].try_into().unwrap());
            let actual_crc = crc32c::crc32c(&bytes[start_idx..idx]);
            if actual_crc != expected_crc {
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: format!(
                        "checksum mismatch expected:{expected_crc:#x}, actual:{actual_crc:#x}"
                    ),
                });
            }
            idx += CRC_SIZE;
            f(
                HeadChunkRecord {
                    series_ref,
                    chunk_ref,
                    mint,
                    maxt,
                    num_samples,
                    encoding,
                    is_ooo,
                },
                stripped_enc,
            )?;
        }
        Ok(())
    }

    fn iterate_active_file_raw<F>(
        dir: &Path,
        seq: usize,
        active_file: &ActiveReadFile,
        file_end: usize,
        f: &mut F,
    ) -> Result<(), HeadChunksError>
    where
        F: FnMut(HeadChunkRecord, u8) -> Result<(), HeadChunksError>,
    {
        const HDR_PREFIX_LEN: usize =
            SERIES_REF_SIZE + 2 * MINT_MAXT_SIZE + CHUNK_ENCODING_SIZE + MAX_CHUNK_LENGTH_FIELD_SIZE;
        let mut idx = HEAD_CHUNK_FILE_HEADER_SIZE;
        let mut rec_buf = Vec::new();
        while idx < file_end {
            if file_end - idx < MAX_HEAD_CHUNK_META_SIZE {
                let rem = file_end - idx;
                rec_buf.resize(rem, 0);
                let n = active_file.read_at_all(&mut rec_buf, idx as u64)?;
                if n < rem {
                    return Err(HeadChunksError::Corruption {
                        dir: dir.to_path_buf(),
                        file_index: seq as i64,
                        message: "unexpected EOF while reading active head chunk file".to_string(),
                    });
                }
                if rec_buf.iter().all(|&b| b == 0) {
                    break;
                }
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: format!("trailing non-zero bytes at offset {idx}"),
                });
            }
            let start_idx = idx;
            let chunk_ref = ChunkDiskMapperRef::new(seq as u32, start_idx as u32);
            let mut hdr = [0u8; HDR_PREFIX_LEN];
            let max_hdr = HDR_PREFIX_LEN.min(file_end - idx);
            let n = active_file.read_at_all(&mut hdr[..max_hdr], idx as u64)?;
            if n < max_hdr {
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: "unexpected EOF reading chunk header".to_string(),
                });
            }
            let series_ref = u64::from_be_bytes(hdr[0..8].try_into().unwrap());
            let mint = i64::from_be_bytes(hdr[8..16].try_into().unwrap());
            let maxt = i64::from_be_bytes(hdr[16..24].try_into().unwrap());
            if series_ref == 0 && mint == 0 && maxt == 0 {
                break;
            }
            let raw_enc_byte = hdr[24];
            let is_ooo = (raw_enc_byte & OUT_OF_ORDER_MASK) != 0;
            let stripped_enc = raw_enc_byte & !OUT_OF_ORDER_MASK;
            let encoding = Encoding::from_u8(stripped_enc).unwrap_or(Encoding::None);
            let Some((data_len, ulen)) = decode_uvarint(&hdr[25..max_hdr]) else {
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: "invalid chunk length uvarint".to_string(),
                });
            };
            let data_len = usize::try_from(data_len).map_err(|_| HeadChunksError::Corruption {
                dir: dir.to_path_buf(),
                file_index: seq as i64,
                message: "chunk data length overflow".to_string(),
            })?;
            let rel_data_start = 25 + ulen;
            let rel_data_end = rel_data_start
                .checked_add(data_len)
                .ok_or_else(|| HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: "chunk data length overflow".to_string(),
                })?;
            let rel_chk_end = rel_data_end
                .checked_add(CRC_SIZE)
                .ok_or_else(|| HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: "chunk data length overflow".to_string(),
                })?;
            if data_len < 2 || start_idx.checked_add(rel_chk_end).is_none_or(|e| e > file_end) {
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: "chunk data extends past end of file".to_string(),
                });
            }
            rec_buf.resize(rel_chk_end, 0);
            let copy_len = max_hdr.min(rel_chk_end);
            rec_buf[..copy_len].copy_from_slice(&hdr[..copy_len]);
            if rel_chk_end > max_hdr {
                let tail_needed = rel_chk_end - max_hdr;
                let n_tail = active_file
                    .read_at_all(&mut rec_buf[max_hdr..], (start_idx + max_hdr) as u64)?;
                if n_tail < tail_needed {
                    return Err(HeadChunksError::Corruption {
                        dir: dir.to_path_buf(),
                        file_index: seq as i64,
                        message: "chunk data extends past end of file".to_string(),
                    });
                }
            }
            let raw_num_samples =
                u16::from_be_bytes([rec_buf[rel_data_start], rec_buf[rel_data_start + 1]]);
            let num_samples = match encoding {
                Encoding::HistogramSt | Encoding::FloatHistogramSt => raw_num_samples & 0x3FFF,
                _ => raw_num_samples,
            };
            let expected_crc =
                u32::from_be_bytes(rec_buf[rel_data_end..rel_chk_end].try_into().unwrap());
            let actual_crc = crc32c::crc32c(&rec_buf[..rel_data_end]);
            if actual_crc != expected_crc {
                return Err(HeadChunksError::Corruption {
                    dir: dir.to_path_buf(),
                    file_index: seq as i64,
                    message: format!(
                        "checksum mismatch expected:{expected_crc:#x}, actual:{actual_crc:#x}"
                    ),
                });
            }
            idx = start_idx + rel_chk_end;
            f(
                HeadChunkRecord {
                    series_ref,
                    chunk_ref,
                    mint,
                    maxt,
                    num_samples,
                    encoding,
                    is_ooo,
                },
                stripped_enc,
            )?;
        }
        Ok(())
    }

    pub fn iterate_all_chunks_raw<F>(&self, mut f: F) -> Result<(), HeadChunksError>
    where
        F: FnMut(HeadChunkRecord, u8) -> Result<(), HeadChunksError>,
    {
        let mut st = self.write_path_mtx.lock();
        if st.cur_file.is_some() && !st.write_buf.is_empty() {
            Self::flush_buffer_locked(&mut st, &self.read_path_mtx, &self.chunk_buffer)?;
        }
        let cur_file_offset = st.cur_file_offset;
        let (mmaps_snapshot, active_snapshot) = {
            let r = self.read_path_mtx.read();
            let mmaps: Vec<(usize, Arc<Mmap>)> =
                r.mmaps.iter().map(|(&seq, m)| (seq, Arc::clone(m))).collect();
            let active = r
                .active_file
                .as_ref()
                .map(|(seq, file)| (*seq, Arc::clone(file), cur_file_offset));
            (mmaps, active)
        };

        let mut res = Ok(());
        for (seq, mmap) in mmaps_snapshot {
            if let Err(e) = Self::iterate_slice_raw(&self.dir, seq, &mmap, mmap.len(), &mut f) {
                res = Err(e);
                break;
            }
        }
        if res.is_ok() {
            if let Some((seq, active_file, file_end)) = active_snapshot {
                if file_end > HEAD_CHUNK_FILE_HEADER_SIZE {
                    if let Err(e) = Self::iterate_active_file_raw(
                        &self.dir,
                        seq,
                        &active_file,
                        file_end,
                        &mut f,
                    ) {
                        res = Err(e);
                    }
                }
            }
        }
        st.file_maxt_set = true;
        res
    }

    pub fn truncate(&self, file_no: usize) -> Result<(), HeadChunksError> {
        let cur_seq = self.write_path_mtx.lock().cur_file_seq;
        let removed: Vec<usize> = {
            let r = self.read_path_mtx.read();
            r.mmaps
                .keys()
                .copied()
                .take_while(|&seq| seq != cur_seq && seq < file_no)
                .collect()
        };
        let cur_has_chunks = {
            let st = self.write_path_mtx.lock();
            st.cur_file.is_some() && (st.cur_file_offset + st.write_buf.len()) > HEAD_CHUNK_FILE_HEADER_SIZE
        };
        if cur_has_chunks {
            self.cut_new_file();
        }
        {
            let mut r = self.read_path_mtx.write();
            for &seq in &removed {
                r.mmaps.remove(&seq);
            }
        }
        for seq in removed {
            match fs::remove_file(head_chunk_file_path(&self.dir, seq)) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(HeadChunksError::Io(e)),
            }
        }
        Ok(())
    }

    pub fn close(&self) -> Result<(), HeadChunksError> {
        if let Some(q) = self.write_queue.get() {
            q.stop();
        }
        let _pos = self.evtl_pos.lock();
        let mut st = self.write_path_mtx.lock();
        if st.closed {
            return Ok(());
        }
        let finalize_res = self.finalize_cur_file_locked(&mut st, false);
        st.closed = true;
        {
            let mut r = self.read_path_mtx.write();
            r.closed = true;
            r.active_file = None;
            r.mmaps.clear();
        }
        self.chunk_buffer.write().clear();
        finalize_res
    }
}

impl Drop for ChunkDiskMapper {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunkenc::XorChunk;

    #[test]
    fn write_and_mmap_read_head_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let mut xc = XorChunk::new();
        {
            let mut app = xc.appender().unwrap();
            app.append(0, 1000, 1.5).unwrap();
            app.append(0, 2000, 2.5).unwrap();
        }
        let encoded = EncodedChunk::Xor(xc.clone());

        let (r1, r2);
        {
            let mut w = HeadChunksWriter::with_max_file_size(dir.path(), 70).unwrap();
            r1 = w.write_chunk(10, 1000, 2000, &encoded, false).unwrap();
            r2 = w.write_chunk(10, 1000, 2000, &encoded, true).unwrap();
            w.close().unwrap();
        }
        assert_eq!(r1.unpack().0, 1);
        assert_eq!(r2.unpack().0, 2);

        let reader = HeadChunksReader::open(dir.path()).unwrap();
        let metas = reader.collect_all_chunks().unwrap();
        assert_eq!(metas.len(), 2);
        assert!(!metas[0].is_ooo);
        assert!(metas[1].is_ooo);
        assert_eq!(metas[0].series_ref, 10);
        assert_eq!(metas[0].num_samples, 2);

        assert_eq!(reader.chunk(r1).unwrap(), encoded);
        assert_eq!(reader.chunk(r2).unwrap(), encoded);
    }

    #[test]
    fn truncate_in_place_except_keeps_active_and_newer_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut xc = XorChunk::new();
        xc.appender().unwrap().append(0, 1000, 1.0).unwrap();
        let encoded = EncodedChunk::Xor(xc);

        {
            let mut w = HeadChunksWriter::with_max_file_size(dir.path(), 70).unwrap();
            for i in 0..4 {
                w.write_chunk(10, 1000 + i * 100, 1000 + i * 100, &encoded, false)
                    .unwrap();
            }
            w.close().unwrap();
        }
        let mut reader = HeadChunksReader::open(dir.path()).unwrap();
        assert_eq!(reader.file_count(), 4);

        reader.truncate_in_place_except(usize::MAX, Some(3)).unwrap();
        assert!(!reader.has_file(1));
        assert!(!reader.has_file(2));
        assert!(reader.has_file(3));
        assert!(reader.has_file(4));
        assert!(head_chunk_file_path(dir.path(), 3).exists());
        assert!(head_chunk_file_path(dir.path(), 4).exists());
    }

    #[test]
    fn iterate_all_chunks_corrupt_huge_uvarint_length_returns_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let path = head_chunk_file_path(dir.path(), 1);
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&MAGIC_HEAD_CHUNKS.to_be_bytes());
        bytes.push(HEAD_CHUNKS_FORMAT_V1);
        bytes.extend_from_slice(&[0u8; SEGMENT_HEADER_PADDING_SIZE]);
        // series_ref = 1, mint = 100, maxt = 200, encoding = Xor(1)
        bytes.extend_from_slice(&1u64.to_be_bytes());
        bytes.extend_from_slice(&100i64.to_be_bytes());
        bytes.extend_from_slice(&200i64.to_be_bytes());
        bytes.push(1);
        // 10-byte uvarint = u64::MAX
        bytes.extend_from_slice(&[0xffu8; 9]);
        bytes.push(0x01);
        bytes.extend_from_slice(&[0u8; 32]);
        fs::write(&path, &bytes).unwrap();

        let reader = HeadChunksReader::open_no_repair(dir.path()).unwrap();
        let err = reader.collect_all_chunks().unwrap_err();
        assert!(matches!(err, HeadChunksError::Corruption { .. }), "got {err:?}");
    }

    #[test]
    fn synchronous_cut_new_file_refresh_and_truncate_without_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let mut xc = XorChunk::new();
        xc.appender().unwrap().append(0, 1000, 1.0).unwrap();
        let encoded = EncodedChunk::Xor(xc);

        let mut w = HeadChunksWriter::open(dir.path()).unwrap();
        let r1 = w.write_chunk(10, 1000, 1000, &encoded, false).unwrap();
        assert_eq!(r1.unpack().0, 1);
        assert!(w.cur_file_has_chunks());

        let mut reader = HeadChunksReader::open_no_repair(dir.path()).unwrap();
        reader.refresh_in_place().unwrap();
        assert!(reader.has_file(1));

        // Synchronously cut a new header-only file (seq 2), refresh reader, and truncate seq 1.
        w.cut_new_file().unwrap();
        assert_eq!(w.current_seq(), 2);
        assert!(!w.cur_file_has_chunks());
        reader.refresh_in_place().unwrap();
        reader
            .truncate_in_place_except(usize::MAX, Some(w.current_seq()))
            .unwrap();

        assert!(!reader.has_file(1));
        assert!(!head_chunk_file_path(dir.path(), 1).exists());
        assert!(reader.has_file(2));
        #[cfg(unix)]
        let expected_cut_len = HEAD_CHUNK_FILE_PREALLOCATION_SIZE as u64;
        #[cfg(not(unix))]
        let expected_cut_len = HEAD_CHUNK_FILE_HEADER_SIZE as u64;
        assert_eq!(
            fs::metadata(head_chunk_file_path(dir.path(), 2)).unwrap().len(),
            expected_cut_len
        );
        assert!(reader.collect_all_chunks().unwrap().is_empty());

        // Subsequent write lands in seq 2 (no extra file cut) and is readable after reopen.
        let r2 = w.write_chunk(10, 2000, 2000, &encoded, false).unwrap();
        assert_eq!(r2.unpack().0, 2);
        w.close().unwrap();

        let reopened = HeadChunksReader::open(dir.path()).unwrap();
        assert_eq!(reopened.collect_all_chunks().unwrap().len(), 1);
        assert_eq!(reopened.chunk(r2).unwrap(), encoded);
    }

    #[test]
    fn rollback_snapshot_branch1_clamps_last_flushed_and_epoch_watermarks_and_reuses_seq() {
        let mut xc = XorChunk::new();
        xc.appender().unwrap().append(0, 1000, 1.0).unwrap();
        let encoded = EncodedChunk::Xor(xc);

        // Subcase A: snap.seq == 0 -> cut_new_file & flush in seq 1..2 -> flush error -> rollback.
        let dir0 = tempfile::tempdir().unwrap();
        let mut wb = HeadChunksWriter::with_options(dir0.path(), 80, 128).unwrap();
        let sb = wb.take_snapshot().unwrap();
        assert_eq!(sb.seq, 0);
        let rb1 = wb.write_chunk(10, 1000, 1000, &encoded, false).unwrap();
        let rb2 = wb.write_chunk(10, 2000, 2000, &encoded, false).unwrap();
        assert_eq!(rb1.unpack().0, 1);
        assert_eq!(rb2.unpack().0, 2);
        wb.flush().unwrap();
        assert_eq!(wb.flushed_watermark().last_flushed_ref(), rb2);
        let _rb3 = wb.write_chunk(10, 3000, 3000, &encoded, false).unwrap();
        wb.set_write_fault_hook(Some(Arc::new(|len| {
            if len > 8 {
                WriteFaultAction::Error(io::ErrorKind::StorageFull)
            } else {
                WriteFaultAction::PassThrough
            }
        })));
        assert!(wb.flush().is_err());
        wb.set_write_fault_hook(None);

        wb.rollback_snapshot(sb);
        assert_eq!(wb.current_seq(), 0);
        assert!(!head_chunk_file_path(dir0.path(), 1).exists());
        assert!(!head_chunk_file_path(dir0.path(), 2).exists());
        assert!(!head_chunk_file_path(dir0.path(), 3).exists());
        let wm0 = wb.flushed_watermark();
        assert_eq!(wm0.last_flushed_ref(), ChunkDiskMapperRef(0));
        assert!(!wm0.is_flushed(rb1, Some(0)));
        assert!(!wm0.is_flushed(rb2, Some(0)));
        assert!(!wm0.is_flushed(rb1, Some(1)));

        let r_reused = wb.write_chunk(10, 4000, 4000, &encoded, false).unwrap();
        assert_eq!(r_reused.unpack().0, 1);
        wb.close().unwrap();
        let reader0 = HeadChunksReader::open(dir0.path()).unwrap();
        let all0 = reader0.collect_all_chunks().unwrap();
        assert_eq!(all0.len(), 1);
        assert_eq!(all0[0].mint, 4000);

        // Subcase B: snap.seq == 1 with snap.write_buf_len > 0 -> cut seq 2 -> flush -> rollback.
        let dir1 = tempfile::tempdir().unwrap();
        let mut w1 = HeadChunksWriter::with_options(dir1.path(), 80, 4096).unwrap();
        let c1 = w1.write_chunk(10, 1000, 1000, &encoded, false).unwrap();
        assert_eq!(c1.unpack().0, 1);
        let snap1 = w1.take_snapshot().unwrap();
        assert_eq!(snap1.seq, 1);
        assert!(snap1.write_buf_len > 0);

        let c2 = w1.write_chunk(10, 2000, 2000, &encoded, false).unwrap();
        assert_eq!(c2.unpack().0, 2);
        w1.flush().unwrap();
        assert_eq!(w1.flushed_watermark().last_flushed_ref(), c2);

        let _c3 = w1.write_chunk(10, 3000, 3000, &encoded, false).unwrap();
        w1.set_write_fault_hook(Some(Arc::new(|len| {
            if len > 8 {
                WriteFaultAction::Error(io::ErrorKind::StorageFull)
            } else {
                WriteFaultAction::PassThrough
            }
        })));
        assert!(w1.flush().is_err());
        w1.set_write_fault_hook(None);

        w1.rollback_snapshot(snap1);
        assert_eq!(w1.current_seq(), 1);
        assert!(head_chunk_file_path(dir1.path(), 1).exists());
        assert!(!head_chunk_file_path(dir1.path(), 2).exists());
        assert!(!head_chunk_file_path(dir1.path(), 3).exists());

        let wm1 = w1.flushed_watermark();
        assert_eq!(wm1.last_flushed_ref(), c1);
        assert!(wm1.is_flushed(c1, Some(0)));
        assert!(!wm1.is_flushed(c2, Some(0)));
        assert!(!wm1.is_flushed(c2, Some(1)));

        let c_next = w1.write_chunk(10, 5000, 5000, &encoded, false).unwrap();
        assert_eq!(c_next.unpack().0, 2);
        w1.close().unwrap();

        let reader1 = HeadChunksReader::open(dir1.path()).unwrap();
        let all1 = reader1.collect_all_chunks().unwrap();
        assert_eq!(all1.len(), 2);
        assert_eq!(reader1.chunk(c1).unwrap(), encoded);
        assert_eq!(reader1.chunk(c_next).unwrap(), encoded);
    }

    #[test]
    fn rollback_snapshot_branch3_with_buffered_snap_rolls_back_truncated_flushed_refs() {
        let dir = tempfile::tempdir().unwrap();
        let mut xc = XorChunk::new();
        xc.appender().unwrap().append(0, 1000, 1.0).unwrap();
        let encoded = EncodedChunk::Xor(xc);

        let mut w = HeadChunksWriter::with_options(dir.path(), 4096, 64).unwrap();
        let c1 = w.write_chunk(10, 1000, 1000, &encoded, false).unwrap();
        let snap = w.take_snapshot().unwrap();
        assert_eq!(snap.seq, 1);
        assert!(snap.write_buf_len > 0);
        assert_eq!(snap.last_flushed_ref, ChunkDiskMapperRef(0));
        assert_eq!(snap.last_written_ref, c1);

        let c2 = w.write_chunk(10, 2000, 2000, &encoded, false).unwrap();
        w.flush().unwrap();
        assert_eq!(w.flushed_watermark().last_flushed_ref(), c2);

        let _c3 = w.write_chunk(10, 3000, 3000, &encoded, false).unwrap();
        w.set_write_fault_hook(Some(Arc::new(|len| {
            if len > 8 {
                WriteFaultAction::Error(io::ErrorKind::StorageFull)
            } else {
                WriteFaultAction::PassThrough
            }
        })));
        assert!(w.flush().is_err());
        w.set_write_fault_hook(None);

        w.rollback_snapshot(snap);
        let wm = w.flushed_watermark();
        assert_eq!(wm.last_flushed_ref(), c1);
        assert!(wm.is_flushed(c1, Some(0)));
        assert!(!wm.is_flushed(c2, Some(0)));
        assert!(!wm.is_flushed(c2, Some(1)));

        let c_after = w.write_chunk(10, 4000, 4000, &encoded, false).unwrap();
        assert_eq!(c_after.unpack(), (1, snap.offset as u32));
        w.close().unwrap();

        let reader = HeadChunksReader::open(dir.path()).unwrap();
        let all = reader.collect_all_chunks().unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].mint, 1000);
        assert_eq!(all[1].mint, 4000);
        assert_eq!(reader.chunk(c1).unwrap(), encoded);
        assert_eq!(reader.chunk(c_after).unwrap(), encoded);
    }

    fn one_sample_chunk() -> EncodedChunk {
        let mut xc = XorChunk::new();
        xc.appender().unwrap().append(0, 1000, 1.0).unwrap();
        EncodedChunk::Xor(xc)
    }

    fn fail_segment_headers(w: &mut HeadChunksWriter) {
        w.set_write_fault_hook(Some(Arc::new(|len| {
            if len == HEAD_CHUNK_FILE_HEADER_SIZE {
                WriteFaultAction::Error(io::ErrorKind::StorageFull)
            } else {
                WriteFaultAction::PassThrough
            }
        })));
    }

    /// Segment 1 holds a flushed record at mint 1000. A batch writes mint 2000, then cuts for mint
    /// 3000: the cut flushes 2000 into segment 1 and the segment 2 header fails. The rollback
    /// cannot reopen segment 1, so truncating 2000 out of it stays pending with no active file.
    fn writer_with_pending_rollback(dir: &Path, encoded: &EncodedChunk) -> (HeadChunksWriter, HeadChunksSnapshot) {
        let mut w = HeadChunksWriter::with_options(dir, MAX_HEAD_CHUNK_FILE_SIZE, 4096).unwrap();
        w.write_chunk(10, 1000, 1000, encoded, false).unwrap();
        w.flush().unwrap();
        fail_segment_headers(&mut w);
        let snap = w.take_snapshot().unwrap();
        w.write_chunk(10, 2000, 2000, encoded, false).unwrap();
        w.cut_file_on_next_chunk();
        DENY_WRITABLE_REOPEN_FOR_TEST.with(|c| c.set(true));
        assert!(w.write_chunk(10, 3000, 3000, encoded, false).is_err());
        w.rollback_snapshot(snap);
        assert!(w.pending_rollback.is_some());
        assert!(!w.has_active_file());
        (w, snap)
    }

    fn record_keys(dir: &Path) -> Vec<(u64, i64, i64)> {
        HeadChunksReader::open(dir)
            .unwrap()
            .collect_all_chunks()
            .unwrap()
            .iter()
            .map(|r| (r.series_ref, r.mint, r.maxt))
            .collect()
    }

    #[test]
    fn take_snapshot_completes_pending_rollback_so_a_failed_retry_cannot_duplicate_records() {
        let dir = tempfile::tempdir().unwrap();
        let encoded = one_sample_chunk();
        let (mut w, first) = writer_with_pending_rollback(dir.path(), &encoded);

        assert!(w.take_snapshot().is_err(), "no snapshot may be taken over a pending rollback");
        assert!(w.pending_rollback.is_some());
        DENY_WRITABLE_REOPEN_FOR_TEST.with(|c| c.set(false));

        // The retry fails the same way; its rollback must truncate segment 1 again.
        let snap = w.take_snapshot().unwrap();
        assert!(w.pending_rollback.is_none());
        assert!(snap.had_active_file);
        assert_eq!((snap.seq, snap.offset), (first.seq, first.offset));
        let retried = w.write_chunk(10, 2000, 2000, &encoded, false).unwrap();
        assert_eq!(retried.unpack(), (1, first.offset as u32));
        w.cut_file_on_next_chunk();
        assert!(w.write_chunk(10, 3000, 3000, &encoded, false).is_err());
        w.rollback_snapshot(snap);
        assert!(w.pending_rollback.is_none());
        assert!(w.has_active_file());

        w.set_write_fault_hook(None);
        let c2 = w.write_chunk(10, 2000, 2000, &encoded, false).unwrap();
        let c3 = w.write_chunk(10, 3000, 3000, &encoded, false).unwrap();
        assert_eq!(c2.unpack(), (1, first.offset as u32));
        assert_eq!(c3.unpack().0, 1);
        w.close().unwrap();
        assert_eq!(
            record_keys(dir.path()),
            [(10, 1000, 1000), (10, 2000, 2000), (10, 3000, 3000)],
            "no record may be written twice"
        );
    }

    #[test]
    fn drop_after_failed_close_leaves_segments_to_the_next_owner() {
        let dir = tempfile::tempdir().unwrap();
        let encoded = one_sample_chunk();
        let (mut w, _) = writer_with_pending_rollback(dir.path(), &encoded);
        assert!(w.close_mut().is_err());
        DENY_WRITABLE_REOPEN_FOR_TEST.with(|c| c.set(false));

        // The directory lock is gone: the next owner keeps segment 1 as it found it and appends.
        let mut next = HeadChunksWriter::open(dir.path()).unwrap();
        let r = next.write_chunk(11, 4000, 4000, &encoded, false).unwrap();
        assert_eq!(r.unpack().0, 2);
        next.flush().unwrap();
        let reader = HeadChunksReader::open(dir.path()).unwrap();
        let seg1 = head_chunk_file_path(dir.path(), 1);
        let seg1_bytes = fs::read(&seg1).unwrap();
        let keys = record_keys(dir.path());
        assert_eq!(keys, [(10, 1000, 1000), (10, 2000, 2000), (11, 4000, 4000)]);

        assert!(matches!(w.take_snapshot(), Err(HeadChunksError::Closed)));
        assert_eq!(fs::read(&seg1).unwrap(), seg1_bytes, "take_snapshot after failed close must not touch segment 1");

        drop(w);
        assert_eq!(fs::read(&seg1).unwrap(), seg1_bytes, "dropping the old writer must not touch segment 1");
        let got: Vec<_> = reader
            .collect_all_chunks()
            .unwrap()
            .iter()
            .map(|r| (r.series_ref, r.mint, r.maxt))
            .collect();
        assert_eq!(got, keys);
        next.close().unwrap();
        assert_eq!(record_keys(dir.path()), keys);
    }

    #[test]
    fn chunk_disk_mapper_active_file_past_128kib_preallocation() {
        let dir = tempfile::tempdir().unwrap();
        // Small write buffer (1024 bytes) so writes flush into the active cur_file and
        // bypass chunk_buffer well past the 128 KiB (131,072 byte) preallocation size.
        let cdm = ChunkDiskMapper::open(dir.path(), 1024, 0, None).unwrap();

        let mut xc = XorChunk::new();
        {
            let mut app = xc.appender().unwrap();
            for i in 0..200 {
                app.append(0, i * 1000, (i as f64) * 1.25 + 0.5).unwrap();
            }
        }
        let encoded = EncodedChunk::Xor(xc);

        let mut refs = Vec::new();
        let mut total_bytes = HEAD_CHUNK_FILE_HEADER_SIZE;
        let mut seq_num = 0usize;
        while total_bytes <= 220 * 1024 {
            let s = seq_num as u64 + 1;
            let r = cdm.write_chunk(s, 0, 199_000, encoded.clone(), false, |res| res.unwrap());
            refs.push((s, r));
            total_bytes = refs.last().unwrap().1.unpack().1 as usize;
            seq_num += 1;
        }
        assert_eq!(cdm.cur_file_sequence(), 1);
        assert!(
            refs.last().unwrap().1.unpack().1 as usize > HEAD_CHUNK_FILE_PREALLOCATION_SIZE,
            "expected chunks past 128 KiB preallocation"
        );

        // Active file must NOT be mapped as an Mmap while open, yet all chunks (including >128 KiB)
        // must be readable via chunk() and iterate_all_chunks_raw().
        for &(_s, r) in &refs {
            let got = cdm.chunk(r).unwrap();
            assert_eq!(got, encoded);
        }

        let mut seen = Vec::new();
        cdm.iterate_all_chunks_raw(|rec, _| {
            seen.push((rec.series_ref, rec.chunk_ref));
            // Calling chunk() from inside iterate_all_chunks_raw callback must not deadlock.
            assert_eq!(cdm.chunk(rec.chunk_ref).unwrap(), encoded);
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, refs);

        cdm.close().unwrap();

        // Reopen as sealed mmap and verify everything still reads cleanly.
        let reopened = ChunkDiskMapper::open(dir.path(), 1024, 0, None).unwrap();
        for &(_s, r) in &refs {
            assert_eq!(reopened.chunk(r).unwrap(), encoded);
        }
        reopened.close().unwrap();
    }

    #[test]
    fn chunk_disk_mapper_write_payload_propagates_closed_queue_error_to_callback() {
        let dir = tempfile::tempdir().unwrap();
        let cdm = ChunkDiskMapper::open(dir.path(), 1024, 8, None).unwrap();
        let mut xc = XorChunk::new();
        xc.appender().unwrap().append(0, 1000, 1.0).unwrap();
        let encoded = EncodedChunk::Xor(xc);

        cdm.close().unwrap();
        let cb_res = Arc::new(Mutex::new(None::<Result<(), HeadChunksError>>));
        let cb_res2 = Arc::clone(&cb_res);
        let _ = cdm.write_chunk(1, 1000, 1000, encoded, false, move |res| {
            *cb_res2.lock() = Some(res);
        });
        let got = cb_res.lock().take().expect("callback must be invoked on closed queue");
        assert!(matches!(got, Err(HeadChunksError::Closed)));
    }

    #[test]
    fn active_file_page_cache_handles_straddling_tail_append_and_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = HeadChunksWriter::open(dir.path()).unwrap();
        let mut refs_and_chunks = Vec::new();
        // Write > 140 KiB so pages 0 and 1 are complete 64 KiB pages below flushed_watermark,
        // page 2 is a partial trailing page, and chunks straddle the page 0 -> page 1 boundary.
        let mut i = 0u64;
        while w.offset < 2 * ACTIVE_PAGE_SIZE + 8192 {
            let mut xc = XorChunk::new();
            {
                let mut app = xc.appender().unwrap();
                for s in 0..40i64 {
                    app.append(0, (i as i64) * 1000 + s * 10, (i as f64) + (s as f64) * 0.25)
                        .unwrap();
                }
            }
            let enc = EncodedChunk::Xor(xc);
            let r = w
                .write_chunk(i + 1, (i as i64) * 1000, (i as i64) * 1000 + 390, &enc, false)
                .unwrap();
            refs_and_chunks.push((r, enc));
            i += 1;
        }
        w.flush().unwrap();
        let active_seq = w.active_file_seq();
        assert_eq!(active_seq, Some(1));
        assert!(
            w.file_offset >= 2 * ACTIVE_PAGE_SIZE,
            "fixture must flush at least 2 complete 64 KiB pages, got {}",
            w.file_offset
        );

        // Identify an interior record on full page 0 and a record proven from consecutive offsets
        // to cross the 64 KiB page boundary between full page 0 and full page 1 (F9).
        let interior_idx = 1usize;
        let interior_start = refs_and_chunks[interior_idx].0.unpack().1 as usize;
        let interior_end = refs_and_chunks[interior_idx + 1].0.unpack().1 as usize;
        assert_eq!(interior_start >> ACTIVE_PAGE_SHIFT, 0);
        assert_eq!((interior_end - 1) >> ACTIVE_PAGE_SHIFT, 0);

        let straddle_idx = (0..refs_and_chunks.len() - 1)
            .find(|&idx| {
                let s = refs_and_chunks[idx].0.unpack().1 as usize;
                let e = refs_and_chunks[idx + 1].0.unpack().1 as usize;
                (s >> ACTIVE_PAGE_SHIFT) == 0 && ((e - 1) >> ACTIVE_PAGE_SHIFT) == 1
            })
            .expect("must have a chunk straddling the page 0 -> page 1 boundary");

        let mut reader = HeadChunksReader::open_no_repair_with_active(dir.path(), active_seq).unwrap();
        let active_reads = |r: &HeadChunksReader| r.active_file.as_ref().unwrap().1.disk_reads();

        // Cold pass populates full pages 0 and 1.
        for (r, exp) in &refs_and_chunks {
            assert_eq!(&reader.chunk(*r).unwrap(), exp);
        }
        assert!(active_reads(&reader) > 0);

        // Warm pass (F9): both the interior record and the cross-page record spanning two resident
        // full pages must perform ZERO additional disk preads.
        let reads_before_warm = active_reads(&reader);
        assert_eq!(reader.chunk(refs_and_chunks[interior_idx].0).unwrap(), refs_and_chunks[interior_idx].1);
        assert_eq!(reader.chunk(refs_and_chunks[straddle_idx].0).unwrap(), refs_and_chunks[straddle_idx].1);
        for (r, exp) in &refs_and_chunks {
            let off = r.unpack().1 as usize;
            if off + 512 <= 2 * ACTIVE_PAGE_SIZE {
                assert_eq!(&reader.chunk(*r).unwrap(), exp);
            }
        }
        assert_eq!(
            active_reads(&reader),
            reads_before_warm,
            "warm reads of resident full-page interior & cross-page records must do 0 disk preads"
        );

        // Partial trailing page (F18): repeated tail reads must NOT attempt a wasted 64 KiB page
        // load before falling back; reading a chunk on partial page 2 does 1 exact 512-byte pread.
        let tail_existing = refs_and_chunks
            .iter()
            .find(|(r, _)| (r.unpack().1 as usize) >= 2 * ACTIVE_PAGE_SIZE)
            .expect("must have chunk on partial trailing page 2");
        let reads_before_tail = active_reads(&reader);
        let bytes_before_tail = reader.active_file.as_ref().unwrap().1.disk_read_bytes();
        assert_eq!(reader.chunk(tail_existing.0).unwrap(), tail_existing.1);
        assert_eq!(
            active_reads(&reader) - reads_before_tail,
            1,
            "partial trailing page must bypass 64 KiB load_page and do 1 exact pread"
        );
        assert_eq!(
            reader.active_file.as_ref().unwrap().1.disk_read_bytes() - bytes_before_tail,
            512,
            "partial trailing page must not read 64 KiB before uncached fallback"
        );

        // F10: Take snapshot, write enough chunks so `tail_ref1` lives inside a COMPLETE 64 KiB
        // page (page 2) that is warmed and proven resident in cache, then roll back and verify
        // invalidation BEFORE refresh AND replacement payload at the same offset.
        let snap = w.take_snapshot().unwrap();
        let tail_chunk_a = one_sample_chunk();
        let tail_ref1 = w.write_chunk(9991, 10_000, 10_000, &tail_chunk_a, false).unwrap();
        let tail_page = (tail_ref1.unpack().1 as usize) >> ACTIVE_PAGE_SHIFT;
        let fill_target = (tail_page + 1) * ACTIVE_PAGE_SIZE + 1024;
        let mut seq_i = 10_000u64;
        while w.offset < fill_target {
            w.write_chunk(seq_i, 10_000, 10_000, &tail_chunk_a, false).unwrap();
            seq_i += 1;
        }
        w.flush().unwrap();
        assert!(w.file_offset >= (tail_page + 1) * ACTIVE_PAGE_SIZE);

        // Warm `tail_ref1`'s full page in TWO independent active readers (F6/F20/F21):
        // `reader` receives the explicit `drop_segments_from` hook while `reader2` does NOT,
        // proving the writer's `rollback_gen` bump invalidates independent readers immediately.
        let reader2 = HeadChunksReader::open_no_repair_with_active(dir.path(), active_seq).unwrap();
        assert_eq!(reader.chunk(tail_ref1).unwrap(), tail_chunk_a);
        let reads_before_res = active_reads(&reader);
        assert_eq!(reader.chunk(tail_ref1).unwrap(), tail_chunk_a);
        assert_eq!(
            active_reads(&reader),
            reads_before_res,
            "tail_ref1's full page must be resident in reader before rollback"
        );
        assert_eq!(reader2.chunk(tail_ref1).unwrap(), tail_chunk_a);
        let reads_before_res2 = active_reads(&reader2);
        assert_eq!(reader2.chunk(tail_ref1).unwrap(), tail_chunk_a);
        assert_eq!(
            active_reads(&reader2),
            reads_before_res2,
            "tail_ref1's full page must be resident in reader2 before rollback"
        );
        assert!(reader2.active_file.as_ref().unwrap().1.live_cached_pages() > 0);

        // Drop hook clears `reader`'s cached pages immediately while `reader2` retains its cached page.
        reader.drop_segments_from(snap.seq + 1);
        assert_eq!(
            reader.active_file.as_ref().unwrap().1.live_cached_pages(),
            0,
            "drop_segments_from must immediately clear active page cache"
        );
        assert!(
            reader2.active_file.as_ref().unwrap().1.live_cached_pages() > 0,
            "reader2 must still hold its cached page before writer rollback"
        );
        w.rollback_snapshot(snap);

        // BEFORE calling refresh on either reader: writer's rollback_gen bump must invalidate
        // `reader2` immediately and BOTH readers must reject the rolled-back ref.
        assert_eq!(
            reader2.active_file.as_ref().unwrap().1.live_cached_pages(),
            0,
            "writer rollback_gen bump must immediately invalidate independent active reader cache"
        );
        assert!(
            matches!(reader.chunk(tail_ref1), Err(HeadChunksError::Corruption { .. })),
            "rolled-back active chunk must not be served from cache before refresh (reader)"
        );
        assert!(
            matches!(reader2.chunk(tail_ref1), Err(HeadChunksError::Corruption { .. })),
            "rolled-back active chunk must not be served from cache before refresh (reader2)"
        );

        // Rewrite a DIFFERENT payload at the exact same offset and verify on BOTH readers BEFORE refresh.
        let mut xc_rep = XorChunk::new();
        {
            let mut app = xc_rep.appender().unwrap();
            app.append(0, 77_000, 99.5).unwrap();
            app.append(0, 78_000, 101.25).unwrap();
        }
        let replacement_chunk = EncodedChunk::Xor(xc_rep);
        assert_ne!(replacement_chunk, tail_chunk_a);
        let reused_ref = w
            .write_chunk(9991, 77_000, 78_000, &replacement_chunk, false)
            .unwrap();
        assert_eq!(reused_ref, tail_ref1, "writer must reuse exact rolled-back offset");
        w.flush().unwrap();
        assert_eq!(
            reader.chunk(reused_ref).unwrap(),
            replacement_chunk,
            "reused offset must return replacement payload even before refresh (reader)"
        );
        assert_eq!(
            reader2.chunk(reused_ref).unwrap(),
            replacement_chunk,
            "reused offset must return replacement payload even before refresh (reader2)"
        );

        reader.refresh_in_place_with_active(w.active_file_seq()).unwrap();
        assert_eq!(reader.chunk(reused_ref).unwrap(), replacement_chunk);
        // Earlier chunks before `snap` remain readable.
        assert_eq!(reader.chunk(refs_and_chunks[0].0).unwrap(), refs_and_chunks[0].1);
        assert_eq!(
            reader.chunk(refs_and_chunks.last().unwrap().0).unwrap(),
            refs_and_chunks.last().unwrap().1
        );
    }

    #[test]
    fn failed_flush_partial_write_with_concurrent_neighbor_read_never_caches_discarded_chunk() {
        // Astra F6 regression:
        // 1. Flush record A on preallocated page 0.
        // 2. Buffer record B (after A) + record B2, then trigger a flush that writes B's bytes to
        //    disk before failing with ENOSPC.
        // 3. While B's bytes are physically on disk (inside the fault hook BEFORE rewind!), read
        //    neighbor A via an active reader (attempting to cache page 0 containing both A and B).
        // 4. Flush fails and rewinds back to the start of B.
        // 5. Write record C (different payload!) at the exact same offset as B and flush.
        // 6. WITHOUT calling reader.refresh(), reading C must return C, NEVER discarded B.
        let dir = tempfile::tempdir().unwrap();
        let mut w = HeadChunksWriter::with_options(dir.path(), MAX_HEAD_CHUNK_FILE_SIZE, 64 * 1024)
            .unwrap();

        let make_chunk = |val: f64| -> EncodedChunk {
            let mut xc = XorChunk::new();
            {
                let mut app = xc.appender().unwrap();
                app.append(0, 1000, val).unwrap();
                app.append(0, 2000, val + 1.0).unwrap();
            }
            EncodedChunk::Xor(xc)
        };
        let chunk_a = make_chunk(10.0);
        let chunk_b = make_chunk(20.0);
        let chunk_c = make_chunk(30.0);
        assert_ne!(chunk_b, chunk_c);

        let ref_a = w.write_chunk(1, 1000, 2000, &chunk_a, false).unwrap();
        w.flush().unwrap();
        let reader = Arc::new(
            HeadChunksReader::open_no_repair_with_active(dir.path(), w.active_file_seq()).unwrap(),
        );

        let ref_b = w.write_chunk(2, 1000, 2000, &chunk_b, false).unwrap();
        let b_end_off = w.offset;
        let _ref_b2 = w.write_chunk(3, 1000, 2000, &chunk_b, false).unwrap();
        let b_len = b_end_off - (ref_b.unpack().1 as usize);

        // Fault hook: writes record B completely to disk, then injects ENOSPC on the remainder
        // while synchronously reading neighbor A from `reader` before `flush_write_buf` rewinds!
        let reader_for_hook = Arc::clone(&reader);
        let chunk_a_for_hook = chunk_a.clone();
        let hook_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hook_calls_c = Arc::clone(&hook_calls);
        w.set_write_fault_hook(Some(Arc::new(move |_len| {
            let call = hook_calls_c.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                WriteFaultAction::PartialThenError {
                    prefix_len: b_len,
                    err_kind: io::ErrorKind::StorageFull,
                }
            } else {
                WriteFaultAction::PassThrough
            }
        })));
        let err = w.flush().unwrap_err();
        assert!(matches!(err, HeadChunksError::Io(_)));
        w.set_write_fault_hook(None);

        // Also test reading neighbor A *mid-flush* right after partial write succeeds:
        // Re-buffer B + B2 and use a 2-step flush where step 1 writes B via PartialThenError?
        // Even better: trigger a second partial-write race where we read A on the hook's 2nd call
        // by first writing B cleanly via a custom hook that returns Error AFTER reading A!
        // Note: on the first flush above, PartialThenError wrote B to disk and then rewound.
        // Now simulate the exact concurrent interleaving where a reader reads A *between*
        // partial write of B and rewind:
        let ref_b_retry = w.write_chunk(2, 1000, 2000, &chunk_b, false).unwrap();
        assert_eq!(ref_b_retry, ref_b);
        let _ref_b2_retry = w.write_chunk(3, 1000, 2000, &chunk_b, false).unwrap();
        let path_seg1 = head_chunk_file_path(dir.path(), 1);
        let raw_b_offset = ref_b.unpack().1 as u64;
        let b_bytes_snapshot = w.write_buf[..b_len].to_vec();
        w.set_write_fault_hook(Some(Arc::new(move |_len| {
            // Write B's valid CRC record directly into the file at `raw_b_offset` as if the first
            // partial write() succeeded, THEN read neighbor A concurrently BEFORE returning Err!
            {
                let mut f = OpenOptions::new().write(true).open(&path_seg1).unwrap();
                f.seek(SeekFrom::Start(raw_b_offset)).unwrap();
                f.write_all(&b_bytes_snapshot).unwrap();
                f.flush().unwrap();
            }
            // Concurrent reader reads published neighbor A while B is physically on page 0.
            assert_eq!(reader_for_hook.chunk(ref_a).unwrap(), chunk_a_for_hook);
            WriteFaultAction::Error(io::ErrorKind::StorageFull)
        })));
        assert!(w.flush().is_err());
        w.set_write_fault_hook(None);

        // Writer rewound to ref_b's offset; now reuse that exact offset for C and flush.
        let ref_c = w.write_chunk(2, 1000, 2000, &chunk_c, false).unwrap();
        assert_eq!(ref_c, ref_b, "writer must reuse rewound offset for C");
        w.flush().unwrap();

        // WITHOUT refreshing `reader`: reading ref_c must return C, NEVER discarded B!
        assert_eq!(reader.chunk(ref_c).unwrap(), chunk_c);
        assert_eq!(reader.chunk(ref_a).unwrap(), chunk_a);
    }

    #[test]
    fn cross_page_decode_rejects_corrupt_oversized_varint_without_oom() {
        // Astra F7/F8 regression: a corrupt 4 GiB varint length in a 128 KiB active segment on a
        // cached full page must return HeadChunksError::Corruption immediately without attempting
        // a multi-GiB heap allocation.
        let dir = tempfile::tempdir().unwrap();
        let seg_path = head_chunk_file_path(dir.path(), 1);
        let mut seg = vec![0u8; 2 * ACTIVE_PAGE_SIZE];
        seg[0..4].copy_from_slice(&MAGIC_HEAD_CHUNKS.to_be_bytes());
        seg[4] = HEAD_CHUNKS_FORMAT_V1;

        // Place a corrupt chunk header near the end of page 0 so it routes to the cross-page path.
        let corrupt_off = ACTIVE_PAGE_SIZE - 40;
        let rel_enc = corrupt_off + SERIES_REF_SIZE + 2 * MINT_MAXT_SIZE;
        seg[rel_enc] = Encoding::Xor.as_u8();
        let ulen = put_uvarint(&mut seg[rel_enc + 1..], u32::MAX as u64);
        assert!(ulen <= MAX_CHUNK_LENGTH_FIELD_SIZE);
        fs::write(&seg_path, &seg).unwrap();

        let reader = HeadChunksReader::open_no_repair_with_active(dir.path(), Some(1)).unwrap();
        let corrupt_ref = ChunkDiskMapperRef::new(1, corrupt_off as u32);
        let err = reader
            .chunk(corrupt_ref)
            .expect_err("corrupt 4 GiB cross-page varint length must return Corruption");
        assert!(
            matches!(err, HeadChunksError::Corruption { .. }),
            "expected Corruption, got {err:?}"
        );
    }

    #[test]
    fn uncoordinated_active_reader_never_caches_pages_and_sees_external_offset_reuse() {
        // Astra F4 regression: an active reader opened without an in-process writer coordinate
        // (e.g. a second process) must NEVER admit pages into the active page cache, so an
        // external writer rolling back and reusing the exact same offset is always observed.
        let dir = tempfile::tempdir().unwrap();
        let make_chunk = |val: f64| -> EncodedChunk {
            let mut xc = XorChunk::new();
            {
                let mut app = xc.appender().unwrap();
                app.append(0, 10_000, val).unwrap();
                app.append(0, 20_000, val + 1.0).unwrap();
            }
            EncodedChunk::Xor(xc)
        };
        let chunk_a = make_chunk(42.0);
        let chunk_b = make_chunk(99.0);
        assert_ne!(chunk_a, chunk_b);

        let target_ref = {
            let mut w = HeadChunksWriter::open(dir.path()).unwrap();
            let first_ref = w.write_chunk(1, 10_000, 20_000, &chunk_a, false).unwrap();
            let mut seq_i = 2u64;
            while w.offset < ACTIVE_PAGE_SIZE + 4096 {
                w.write_chunk(seq_i, 10_000, 20_000, &chunk_a, false).unwrap();
                seq_i += 1;
            }
            w.flush().unwrap();
            first_ref
            // Dropping `w` removes its ActiveSegmentCoord from the in-process registry.
        };

        // Open active reader with NO in-process writer coordinate (simulating a second process).
        let reader = HeadChunksReader::open_no_repair_with_active(dir.path(), Some(1)).unwrap();
        let af = &reader.active_file.as_ref().unwrap().1;
        assert!(af.coord.is_none(), "reader must be uncoordinated after writer drop");

        assert_eq!(reader.chunk(target_ref).unwrap(), chunk_a);
        assert_eq!(
            af.live_cached_pages(),
            0,
            "uncoordinated active reader must never admit pages into cache"
        );

        // Simulate an external process rolling back and rewriting a different record at the exact
        // same offset on full page 0 (keeping the segment >= 64 KiB).
        let repl_dir = tempfile::tempdir().unwrap();
        let repl_bytes = {
            let mut rw = HeadChunksWriter::open(repl_dir.path()).unwrap();
            let r_ref = rw.write_chunk(1, 10_000, 20_000, &chunk_b, false).unwrap();
            assert_eq!(r_ref, target_ref);
            let rec_end = rw.offset;
            rw.flush().unwrap();
            let raw = fs::read(head_chunk_file_path(repl_dir.path(), 1)).unwrap();
            raw[HEAD_CHUNK_FILE_HEADER_SIZE..rec_end].to_vec()
        };
        {
            let seg_path = head_chunk_file_path(dir.path(), 1);
            let mut f = OpenOptions::new().write(true).open(&seg_path).unwrap();
            f.seek(SeekFrom::Start(target_ref.unpack().1 as u64)).unwrap();
            f.write_all(&repl_bytes).unwrap();
            f.flush().unwrap();
        }

        // WITHOUT refresh: uncoordinated active reader must observe chunk_b, never stale chunk_a.
        assert_eq!(
            reader.chunk(target_ref).unwrap(),
            chunk_b,
            "uncoordinated active reader must observe external same-offset replacement without refresh"
        );
        assert_eq!(af.live_cached_pages(), 0);
    }
}

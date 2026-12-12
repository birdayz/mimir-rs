//! Decbuf factories and file-handle pooling.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/encoding/factory.go,
//! github.com/grafana/mimir/pkg/storage/indexheader/encoding/file_factory.go,
//! github.com/grafana/mimir/pkg/storage/indexheader/encoding/bucket_factory.go,
//! and github.com/grafana/mimir/pkg/util/filepool/filepool.go.

use std::collections::HashMap;
use std::fs::File;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock, Weak};

use crate::indexheader::encoding::bucket_bridge::{block_on_bucket, BucketRead, IntoBucketRead};
use crate::indexheader::encoding::bucket_reader::BucketBufReader;
use crate::indexheader::encoding::encoding::{Crc32Table, Decbuf};
use crate::indexheader::encoding::error::{EncodingError, Result};
use crate::indexheader::encoding::file_reader::{FilePoolCloser, FileReader};
use crate::indexheader::encoding::reader::BufReader;

/// Index sections use a 4-byte big-endian uint32 content length.
pub const NUM_LEN_BYTES: usize = 4;
/// CRC32 trailer size.
pub const CRC32_SIZE: usize = 4;

pub trait DecbufFactory: Send + Sync {
    /// Returns a reader positioned at offset + 4 with a verified CRC.
    fn new_decbuf_at_checked(&self, offset: usize, table: Option<&Crc32Table>) -> Decbuf;

    /// Returns a reader positioned at offset + 4 without verifying the CRC.
    fn new_decbuf_at_unchecked(&self, offset: usize) -> Decbuf {
        self.new_decbuf_at_checked(offset, None)
    }

    /// Returns a reader over the entire underlying data segment.
    fn new_raw_decbuf(&self) -> Decbuf;

    /// Returns a reader over a subsection of a table.
    fn new_decbuf_in_section(
        &self,
        table_offset: usize,
        section_start_offset: usize,
        section_end_offset: usize,
    ) -> Decbuf;

    fn close(&self) -> Result<()>;

    /// Whether this factory reads from remote object storage.
    fn is_remote(&self) -> bool {
        false
    }
}

#[derive(Debug)]
pub struct FilePoolMetrics {
    pub open_count: prometheus::IntCounter,
    pub pooled_open_count: prometheus::IntCounter,
    pub close_count: prometheus::IntCounter,
    pub pooled_close_count: prometheus::IntCounter,
}

impl Default for FilePoolMetrics {
    fn default() -> Self {
        Self {
            open_count: counter(
                "file_handle_unpooled_open_total",
                "Total number of times index-header file has been opened instead of using a pooled handle.",
            ),
            pooled_open_count: counter(
                "file_handle_pooled_open_total",
                "Total number of times a pooled index-header file handle has been used instead of opened.",
            ),
            close_count: counter(
                "file_handle_unpooled_close_total",
                "Total number of times index-header file has been closed instead of returning the handle to the pool.",
            ),
            pooled_close_count: counter(
                "file_handle_pooled_close_total",
                "Total number of times pooled index-header file handle has been returned to the pool instead of closed.",
            ),
        }
    }
}

fn counter(name: &'static str, help: &'static str) -> prometheus::IntCounter {
    if let Ok(counter) = prometheus::IntCounter::new(name, help) {
        return counter;
    }
    if let Ok(counter) = prometheus::IntCounter::new(
        "indexheader_invalid_metric",
        "fallback for an invalid static index-header metric definition",
    ) {
        return counter;
    }
    unreachable!("hardcoded fallback metric must be valid")
}

impl FilePoolMetrics {
    pub fn new(registry: Option<&prometheus::Registry>) -> Self {
        let metrics = Self::default();
        if let Some(registry) = registry {
            let _ = registry.register(Box::new(metrics.open_count.clone()));
            let _ = registry.register(Box::new(metrics.pooled_open_count.clone()));
            let _ = registry.register(Box::new(metrics.close_count.clone()));
            let _ = registry.register(Box::new(metrics.pooled_close_count.clone()));
        }
        metrics
    }
}

/// Pool of open file handles for one index-header file.
pub struct FilePool {
    path: PathBuf,
    handles: Mutex<Vec<File>>,
    capacity: usize,
    stopped: RwLock<bool>,
    metrics: Arc<FilePoolMetrics>,
}

impl FilePool {
    pub fn new(path: impl Into<PathBuf>, capacity: usize, metrics: Arc<FilePoolMetrics>) -> Self {
        Self {
            path: path.into(),
            handles: Mutex::new(Vec::new()),
            capacity,
            stopped: RwLock::new(false),
            metrics,
        }
    }

    pub fn get(&self) -> Result<File> {
        if *self
            .stopped
            .read()
            .map_err(|_| EncodingError::PoolStopped)?
        {
            return Err(EncodingError::PoolStopped);
        }
        let pooled = self
            .handles
            .lock()
            .map_err(|_| EncodingError::message("file pool lock poisoned"))?
            .pop();
        if let Some(file) = pooled {
            self.metrics.pooled_open_count.inc();
            return Ok(file);
        }
        self.metrics.open_count.inc();
        Ok(File::open(&self.path)?)
    }

    pub fn put(&self, file: File) -> Result<()> {
        if *self
            .stopped
            .read()
            .map_err(|_| EncodingError::PoolStopped)?
        {
            self.metrics.close_count.inc();
            return Ok(());
        }
        let mut handles = self
            .handles
            .lock()
            .map_err(|_| EncodingError::message("file pool lock poisoned"))?;
        if self.capacity > 0 && handles.len() < self.capacity {
            self.metrics.pooled_close_count.inc();
            handles.push(file);
            Ok(())
        } else {
            self.metrics.close_count.inc();
            drop(file);
            Ok(())
        }
    }

    pub fn stop(&self) {
        if let Ok(mut stopped) = self.stopped.write() {
            *stopped = true;
        }
        if let Ok(mut handles) = self.handles.lock() {
            handles.clear();
        }
    }
}

impl FilePoolCloser for FilePool {
    fn put(&self, file: File) -> Result<()> {
        FilePool::put(self, file)
    }
}

struct FilePoolCloserRef {
    pool: Weak<FilePool>,
}

impl FilePoolCloser for FilePoolCloserRef {
    fn put(&self, file: File) -> Result<()> {
        match self.pool.upgrade() {
            Some(pool) => pool.put(file),
            None => Ok(()),
        }
    }
}

/// Creates file-backed Decbuf instances for one index-header file.
pub struct FilePoolDecbufFactory {
    files: Arc<FilePool>,
}

impl FilePoolDecbufFactory {
    pub fn new(
        path: impl Into<PathBuf>,
        max_idle_file_handles: usize,
        metrics: Arc<FilePoolMetrics>,
    ) -> Self {
        Self {
            files: Arc::new(FilePool::new(path, max_idle_file_handles, metrics)),
        }
    }

    pub fn from_path(path: impl Into<PathBuf>, max_idle_file_handles: usize) -> Self {
        Self::new(
            path,
            max_idle_file_handles,
            Arc::new(FilePoolMetrics::default()),
        )
    }

    fn reader_at(&self, offset: usize, length: usize) -> Result<FileReader> {
        let file = self.files.get()?;
        let closer: Arc<dyn FilePoolCloser> = Arc::new(FilePoolCloserRef {
            pool: Arc::downgrade(&self.files),
        });
        FileReader::new(file, offset, length, closer)
    }

    fn content_length_at(&self, offset: usize) -> Result<usize> {
        let mut reader = self.reader_at(offset, NUM_LEN_BYTES)?;
        let mut bytes = [0u8; NUM_LEN_BYTES];
        match reader.read_into(&mut bytes) {
            Ok(()) => Ok(u32::from_be_bytes(bytes) as usize),
            Err(e) => Err(e),
        }
    }
}

impl DecbufFactory for FilePoolDecbufFactory {
    fn new_decbuf_at_checked(&self, offset: usize, table: Option<&Crc32Table>) -> Decbuf {
        let result = (|| -> Result<Decbuf> {
            let content_length = self
                .content_length_at(offset)
                .map_err(|e| EncodingError::context("open file for decbuf", e))?;
            let buffer_length = NUM_LEN_BYTES
                .checked_add(content_length)
                .and_then(|v| v.checked_add(CRC32_SIZE))
                .ok_or(EncodingError::InvalidSize)?;
            let reader = self.reader_at(offset, buffer_length)?;
            let mut d = Decbuf::from_reader(Box::new(reader));
            d.reset_at(NUM_LEN_BYTES);
            if let Some(err) = d.err() {
                return Ok(Decbuf::from_error(clone_error(err)));
            }
            if let Some(table) = table {
                d.check_crc32(table);
                if let Some(err) = d.err() {
                    return Ok(Decbuf::from_error(clone_error(err)));
                }
                d.reset_at(NUM_LEN_BYTES);
            }
            Ok(d)
        })();
        match result {
            Ok(d) => d,
            Err(e) => Decbuf::from_error(e),
        }
    }

    fn new_raw_decbuf(&self) -> Decbuf {
        let result = (|| -> Result<Decbuf> {
            let file = self.files.get()?;
            let size = file.metadata()?.len();
            let size = usize::try_from(size).map_err(|_| EncodingError::InvalidSize)?;
            let closer: Arc<dyn FilePoolCloser> = Arc::new(FilePoolCloserRef {
                pool: Arc::downgrade(&self.files),
            });
            Ok(Decbuf::from_reader(Box::new(FileReader::new(
                file, 0, size, closer,
            )?)))
        })();
        match result {
            Ok(d) => d,
            Err(e) => Decbuf::from_error(EncodingError::context("stat file for decbuf", e)),
        }
    }

    fn new_decbuf_in_section(
        &self,
        _table_offset: usize,
        _section_start_offset: usize,
        _section_end_offset: usize,
    ) -> Decbuf {
        Decbuf::from_error(EncodingError::Unsupported(
            "NewDecbufInSection not implemented for FilePoolDecbufFactory".to_string(),
        ))
    }

    fn close(&self) -> Result<()> {
        self.files.stop();
        Ok(())
    }
}

/// Creates bucket-reader-backed Decbuf instances for one object.
pub struct BucketDecbufFactory {
    bkt: Arc<dyn BucketRead>,
    object_path: String,
    section_len_cache: Mutex<HashMap<usize, usize>>,
}

impl BucketDecbufFactory {
    pub fn new(bkt: impl IntoBucketRead, object_path: impl Into<String>) -> Self {
        Self {
            bkt: bkt.into_bucket_read(),
            object_path: object_path.into(),
            section_len_cache: Mutex::new(HashMap::with_capacity(2)),
        }
    }

    pub fn with_bucket_read(bkt: Arc<dyn BucketRead>, object_path: impl Into<String>) -> Self {
        Self {
            bkt,
            object_path: object_path.into(),
            section_len_cache: Mutex::new(HashMap::with_capacity(2)),
        }
    }

    fn cached_content_length(&self, offset: usize) -> Result<Option<usize>> {
        Ok(self
            .section_len_cache
            .lock()
            .map_err(|_| EncodingError::message("section length cache lock poisoned"))?
            .get(&offset)
            .copied())
    }

    fn content_length(&self, offset: usize) -> Result<usize> {
        if let Some(length) = self.cached_content_length(offset)? {
            return Ok(length);
        }
        let bkt = Arc::clone(&self.bkt);
        let object_path = self.object_path.clone();
        let attrs =
            block_on_bucket(async move { bkt.attributes(&object_path).await }).map_err(|e| {
                EncodingError::context(format!("get size from {}", self.object_path), e)
            })?;
        if offset > attrs.size as usize {
            return Err(EncodingError::message(format!(
                "offset greater than object size of {}",
                self.object_path
            )));
        }
        let mut cache = self
            .section_len_cache
            .lock()
            .map_err(|_| EncodingError::message("section length cache lock poisoned"))?;
        if let Some(length) = cache.get(&offset) {
            return Ok(*length);
        }
        let meta_reader = BucketBufReader::with_buffer_size(
            Arc::clone(&self.bkt),
            self.object_path.clone(),
            offset,
            attrs.size as usize - offset,
            4096,
        );
        let mut meta_reader = meta_reader;
        let mut bytes = [0u8; NUM_LEN_BYTES];
        match meta_reader.read_into(&mut bytes) {
            Ok(()) => {
                let length = u32::from_be_bytes(bytes) as usize;
                cache.insert(offset, length);
                Ok(length)
            }
            Err(e) => Err(e),
        }
    }
}

impl DecbufFactory for BucketDecbufFactory {
    fn is_remote(&self) -> bool {
        true
    }

    fn new_decbuf_at_checked(&self, offset: usize, table: Option<&Crc32Table>) -> Decbuf {
        let result = (|| -> Result<Decbuf> {
            let content_length = self.content_length(offset)?;
            let buffer_length = NUM_LEN_BYTES
                .checked_add(content_length)
                .and_then(|v| v.checked_add(CRC32_SIZE))
                .ok_or(EncodingError::InvalidSize)?;
            let mut reader = BucketBufReader::new(
                Arc::clone(&self.bkt),
                self.object_path.clone(),
                offset,
                buffer_length,
            );
            reader.skip(NUM_LEN_BYTES)?;
            let mut d = Decbuf::from_reader(Box::new(reader));
            if let Some(table) = table {
                d.check_crc32(table);
                if let Some(err) = d.err() {
                    return Ok(Decbuf::from_error(clone_error(err)));
                }
                d.reset_at(NUM_LEN_BYTES);
            }
            Ok(d)
        })();
        match result {
            Ok(d) => d,
            Err(e) => Decbuf::from_error(e),
        }
    }

    fn new_decbuf_in_section(
        &self,
        table_offset: usize,
        section_start_offset: usize,
        section_end_offset: usize,
    ) -> Decbuf {
        let result = (|| -> Result<Decbuf> {
            let length = self.content_length(table_offset)?;
            let table_relative_end_offset = NUM_LEN_BYTES
                .checked_add(length)
                .ok_or(EncodingError::InvalidSize)?;
            let section_end_offset = section_end_offset.min(table_relative_end_offset);
            let section_length = section_end_offset
                .checked_sub(section_start_offset)
                .filter(|v| *v > 0)
                .ok_or_else(|| EncodingError::message("section length must be greater than 0"))?;
            let base = table_offset
                .checked_add(section_start_offset)
                .ok_or(EncodingError::InvalidSize)?;
            Ok(Decbuf::from_reader(Box::new(BucketBufReader::new(
                Arc::clone(&self.bkt),
                self.object_path.clone(),
                base,
                section_length,
            ))))
        })();
        match result {
            Ok(d) => d,
            Err(e) => Decbuf::from_error(e),
        }
    }

    fn new_raw_decbuf(&self) -> Decbuf {
        let result = (|| -> Result<Decbuf> {
            let bkt = Arc::clone(&self.bkt);
            let object_path = self.object_path.clone();
            let attrs = block_on_bucket(async move { bkt.attributes(&object_path).await })
                .map_err(|e| {
                    EncodingError::context(format!("get size from {}", self.object_path), e)
                })?;
            let size = usize::try_from(attrs.size).map_err(|_| EncodingError::InvalidSize)?;
            Ok(Decbuf::from_reader(Box::new(BucketBufReader::new(
                Arc::clone(&self.bkt),
                self.object_path.clone(),
                0,
                size,
            ))))
        })();
        match result {
            Ok(d) => d,
            Err(e) => Decbuf::from_error(e),
        }
    }

    fn close(&self) -> Result<()> {
        Ok(())
    }
}

fn clone_error(err: &EncodingError) -> EncodingError {
    match err {
        EncodingError::InvalidSize => EncodingError::InvalidSize,
        EncodingError::InvalidChecksum => EncodingError::InvalidChecksum,
        EncodingError::PoolStopped => EncodingError::PoolStopped,
        EncodingError::BufferFull => EncodingError::BufferFull,
        EncodingError::Eof => EncodingError::Eof,
        EncodingError::MissingReader => EncodingError::MissingReader,
        EncodingError::Unsupported(s) => EncodingError::Unsupported(s.clone()),
        EncodingError::Message(s) => EncodingError::Message(s.clone()),
        EncodingError::Io(e) => EncodingError::Io(std::io::Error::new(e.kind(), e.to_string())),
        EncodingError::Bucket(e) => EncodingError::Message(e.to_string()),
        EncodingError::Context { context, source } => EncodingError::Context {
            context: context.clone(),
            source: Box::new(clone_error(source)),
        },
    }
}

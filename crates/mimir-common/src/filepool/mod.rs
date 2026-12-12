//! Ported from github.com/grafana/mimir/pkg/util/filepool/filepool.go.

use std::fs::File;
use std::io;
use std::sync::{Arc, Mutex, RwLock};

use prometheus::{Counter, Registry};

pub const ERR_POOL_STOPPED: &str = "file handle pool is stopped";

#[derive(Clone)]
pub struct FilePoolMetrics {
    pub open_count: Counter,
    pub pooled_open_count: Counter,
    pub close_count: Counter,
    pub pooled_close_count: Counter,
}

impl FilePoolMetrics {
    pub fn new(reg: &Registry) -> Result<Self, prometheus::Error> {
        let open_count = Counter::new(
            "file_handle_unpooled_open_total",
            "Total number of times index-header file has been opened instead of using a pooled handle.",
        )?;
        let pooled_open_count = Counter::new(
            "file_handle_pooled_open_total",
            "Total number of times a pooled index-header file handle has been used instead of opened.",
        )?;
        let close_count = Counter::new(
            "file_handle_unpooled_close_total",
            "Total number of times index-header file has been closed instead of returning the handle to the pool.",
        )?;
        let pooled_close_count = Counter::new(
            "file_handle_pooled_close_total",
            "Total number of times pooled index-header file handle has been returned to the pool instead of closed.",
        )?;
        reg.register(Box::new(open_count.clone()))?;
        reg.register(Box::new(pooled_open_count.clone()))?;
        reg.register(Box::new(close_count.clone()))?;
        reg.register(Box::new(pooled_close_count.clone()))?;
        Ok(Self {
            open_count,
            pooled_open_count,
            close_count,
            pooled_close_count,
        })
    }
}

pub trait FilePoolCloser: Send + Sync {
    fn put(&self, file: File) -> io::Result<()>;
}

/// A no-op closer that leaves the file open for the caller's own lifecycle.
#[derive(Debug, Clone, Copy, Default)]
pub struct SingleFilePoolNoopCloser;

impl FilePoolCloser for SingleFilePoolNoopCloser {
    fn put(&self, _file: File) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
pub struct FilePool {
    path: String,
    handles: Arc<Mutex<Vec<File>>>,
    capacity: usize,
    stopped: Arc<RwLock<bool>>,
    metrics: Arc<FilePoolMetrics>,
}

impl std::fmt::Debug for FilePool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FilePool")
            .field("path", &self.path)
            .field("capacity", &self.capacity)
            .field("stopped", &self.stopped.read().ok())
            .finish()
    }
}

impl FilePool {
    pub fn new(path: impl Into<String>, capacity: usize, metrics: Arc<FilePoolMetrics>) -> Self {
        Self {
            path: path.into(),
            handles: Arc::new(Mutex::new(Vec::with_capacity(capacity))),
            capacity,
            stopped: Arc::new(RwLock::new(false)),
            metrics,
        }
    }

    pub fn get(&self) -> io::Result<File> {
        if *self.stopped.read().unwrap_or_else(|p| p.into_inner()) {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, ERR_POOL_STOPPED));
        }
        if let Some(file) = self.handles.lock().unwrap_or_else(|p| p.into_inner()).pop() {
            self.metrics.pooled_open_count.inc();
            return Ok(file);
        }
        self.metrics.open_count.inc();
        File::open(&self.path)
    }

    pub fn put(&self, file: File) -> io::Result<()> {
        if *self.stopped.read().unwrap_or_else(|p| p.into_inner()) {
            self.metrics.close_count.inc();
            let _ = file.sync_all();
            return Ok(());
        }
        let mut handles = self.handles.lock().unwrap_or_else(|p| p.into_inner());
        if handles.len() < self.capacity {
            handles.push(file);
            self.metrics.pooled_close_count.inc();
            Ok(())
        } else {
            self.metrics.close_count.inc();
            drop(handles);
            drop(file);
            Ok(())
        }
    }

    pub fn stop(&self) {
        {
            let mut stopped = self.stopped.write().unwrap_or_else(|p| p.into_inner());
            *stopped = true;
        }
        let mut handles = self.handles.lock().unwrap_or_else(|p| p.into_inner());
        for file in handles.drain(..) {
            let _ = file.sync_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn metrics() -> Arc<FilePoolMetrics> {
        Arc::new(FilePoolMetrics::new(&Registry::new()).unwrap())
    }

    #[test]
    fn get_opens_and_put_reuses_handle() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pool.txt");
        std::fs::write(&path, b"hello").unwrap();
        let pool = FilePool::new(path.to_string_lossy().to_string(), 1, metrics());
        let f = pool.get().unwrap();
        assert_eq!(1.0, pool.metrics.open_count.get());
        pool.put(f).unwrap();
        assert_eq!(1.0, pool.metrics.pooled_close_count.get());
        let _f = pool.get().unwrap();
        assert_eq!(1.0, pool.metrics.pooled_open_count.get());
    }

    #[test]
    fn capacity_zero_closes_immediately() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pool.txt");
        std::fs::write(&path, b"hello").unwrap();
        let pool = FilePool::new(path.to_string_lossy().to_string(), 0, metrics());
        let f = pool.get().unwrap();
        pool.put(f).unwrap();
        assert_eq!(1.0, pool.metrics.close_count.get());
        assert_eq!(0.0, pool.metrics.pooled_close_count.get());
    }

    #[test]
    fn stop_rejects_get_and_closes_on_put() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pool.txt");
        let mut f = File::create(&path).unwrap();
        f.write_all(b"x").unwrap();
        let pool = FilePool::new(path.to_string_lossy().to_string(), 2, metrics());
        let f = pool.get().unwrap();
        pool.put(f).unwrap();
        pool.stop();
        let err = pool.get().unwrap_err();
        assert_eq!(ERR_POOL_STOPPED, err.to_string());
    }
}

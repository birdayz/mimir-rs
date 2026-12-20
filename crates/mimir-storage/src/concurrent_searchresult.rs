//! Eagerly prefetches a search result set on a background thread.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/concurrent_searchresult.go

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};

use crate::lazyquery::{Annotations, SearchResult, SearchResultSet, StorageError};

type SharedChild = Arc<dyn SearchResultSet>;

struct Inner {
    cur: Mutex<SearchResult>,
    warnings: Mutex<Annotations>,
    err: Mutex<Option<StorageError>>,
}

/// A SearchResultSet that pulls a child on a background thread into a bounded
/// channel. Child value strings are cloned at the channel boundary.
pub struct ConcurrentSearchResultSet {
    rx: Mutex<Option<mpsc::Receiver<SearchResult>>>,
    inner: Arc<Inner>,
    child: SharedChild,
    done: Mutex<Option<std::thread::JoinHandle<()>>>,
    close_result: Mutex<Option<Result<(), StorageError>>>,
    cancel: Arc<AtomicBool>,
}

impl ConcurrentSearchResultSet {
    /// Starts the producer. buf_size is clamped to at least 1.
    pub fn new(child: Box<dyn SearchResultSet>, buf_size: usize) -> Self {
        let (tx, rx) = mpsc::sync_channel::<SearchResult>(buf_size.max(1));
        let inner = Arc::new(Inner {
            cur: Mutex::new(SearchResult::default()),
            warnings: Mutex::new(Annotations::new()),
            err: Mutex::new(None),
        });
        let child: SharedChild = Arc::from(child);
        let cancel = Arc::new(AtomicBool::new(false));
        let producer = {
            let inner = Arc::clone(&inner);
            let child = Arc::clone(&child);
            let cancel = Arc::clone(&cancel);
            std::thread::spawn(move || {
                let mut last_warn_count = 0usize;
                loop {
                    if cancel.load(Ordering::SeqCst) {
                        break;
                    }
                    if !child.next() {
                        break;
                    }
                    let mut result = child.at();
                    result.value = String::from(result.value.as_str());
                    let warns = child.warnings();
                    if warns.len() > last_warn_count {
                        last_warn_count = warns.len();
                        *inner.warnings.lock().unwrap_or_else(|e| e.into_inner()) = warns;
                    }
                    if tx.send(result).is_err() {
                        break;
                    }
                }
                *inner.err.lock().unwrap_or_else(|e| e.into_inner()) = child.err();
                *inner.warnings.lock().unwrap_or_else(|e| e.into_inner()) = child.warnings();
            })
        };
        Self {
            rx: Mutex::new(Some(rx)),
            inner,
            child,
            done: Mutex::new(Some(producer)),
            close_result: Mutex::new(None),
            cancel,
        }
    }
}

impl SearchResultSet for ConcurrentSearchResultSet {
    fn next(&self) -> bool {
        let guard = self.rx.lock().unwrap_or_else(|e| e.into_inner());
        let Some(rx) = guard.as_ref() else {
            return false;
        };
        match rx.recv() {
            Ok(result) => {
                *self.inner.cur.lock().unwrap_or_else(|e| e.into_inner()) = result;
                true
            }
            Err(_) => false,
        }
    }

    fn at(&self) -> SearchResult {
        self.inner
            .cur
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn warnings(&self) -> Annotations {
        self.inner
            .warnings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn err(&self) -> Option<StorageError> {
        self.inner
            .err
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn close(&self) -> Result<(), StorageError> {
        self.close_shared()
    }

    fn close_shared(&self) -> Result<(), StorageError> {
        let mut result = self.close_result.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = result.as_ref() {
            return existing.clone();
        }
        self.cancel.store(true, Ordering::SeqCst);
        let child_result = self.child.close_shared();
        drop(self.rx.lock().unwrap_or_else(|e| e.into_inner()).take());
        if let Some(handle) = self.done.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = handle.join();
        }
        *result = Some(child_result.clone());
        child_result
    }
}

impl Drop for ConcurrentSearchResultSet {
    fn drop(&mut self) {
        let _ = self.close_shared();
    }
}

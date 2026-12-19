//! Typed error carried across the Prometheus storage boundary.
//!
//! Ported from github.com/prometheus/prometheus/storage/generic.go
//! (`ErrSeriesSet` / `storage.Err`) and Go error chaining semantics.

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;

/// A type-erased Go-compatible storage error.
///
/// The wrapper itself is only the Rust boundary; classification walks `source()`
/// with Go `errors.Is/As` semantics, so the wrapped error keeps its concrete type.
#[derive(Clone)]
pub struct StorageError(Arc<dyn StdError + Send + Sync + 'static>);

impl StorageError {
    pub fn new<E: StdError + Send + Sync + 'static>(err: E) -> Self {
        Self(Arc::new(err))
    }

    pub fn from_arc(err: Arc<dyn StdError + Send + Sync + 'static>) -> Self {
        Self(err)
    }

    /// Go `errors.New`: a plain leaf error with no source.
    pub fn msg(msg: impl Into<String>) -> Self {
        Self::new(mimir_common::errors::PlainError::new(msg))
    }

    pub fn inner(&self) -> &(dyn StdError + Send + Sync + 'static) {
        self.0.as_ref()
    }

    pub fn into_arc(self) -> Arc<dyn StdError + Send + Sync + 'static> {
        self.0
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl fmt::Debug for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl StdError for StorageError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(self.0.as_ref())
    }
}

impl From<String> for StorageError {
    fn from(value: String) -> Self {
        Self::msg(value)
    }
}

impl From<&str> for StorageError {
    fn from(value: &str) -> Self {
        Self::msg(value)
    }
}

impl PartialEq for StorageError {
    fn eq(&self, other: &Self) -> bool {
        self.to_string() == other.to_string()
    }
}

impl Eq for StorageError {}

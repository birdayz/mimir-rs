//! Annotation collection returned alongside storage query results.
//!
//! Ported from github.com/grafana/mimir/vendor/github.com/prometheus/prometheus/util/annotations/annotations.go

use std::collections::BTreeMap;
use std::fmt;

/// A deduplicated set of warnings and informational annotations.
///
/// Prometheus keys annotations by their error text, so adding or merging an
/// annotation with the same message replaces the previous entry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Annotations {
    entries: BTreeMap<String, String>,
}

impl Annotations {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `error` (or its display text) to the set, returning `self`.
    pub fn add(&mut self, error: impl fmt::Display) -> &mut Self {
        let message = error.to_string();
        self.entries.insert(message.clone(), message);
        self
    }

    /// Merges all annotations from `other` into `self`, returning `self`.
    pub fn merge(&mut self, other: &Annotations) -> &mut Self {
        for (key, value) in &other.entries {
            self.entries.insert(key.clone(), value.clone());
        }
        self
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn as_strings(&self) -> Vec<String> {
        self.entries.values().cloned().collect()
    }

    pub fn iter(&self) -> impl Iterator<Item = &str> {
        self.entries.values().map(String::as_str)
    }
}

impl From<String> for Annotations {
    fn from(value: String) -> Self {
        let mut out = Self::new();
        out.add(value);
        out
    }
}

impl From<&str> for Annotations {
    fn from(value: &str) -> Self {
        let mut out = Self::new();
        out.add(value);
        out
    }
}

impl FromIterator<String> for Annotations {
    fn from_iter<T: IntoIterator<Item = String>>(iter: T) -> Self {
        let mut out = Self::new();
        for message in iter {
            out.add(message);
        }
        out
    }
}

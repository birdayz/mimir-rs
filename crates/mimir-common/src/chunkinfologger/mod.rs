//! Chunk-info debug logging for ingester and store-gateway queries.
//!
//! Ported from github.com/grafana/mimir/pkg/util/chunkinfologger/chunkinfologger.go

pub mod debugheader;

use std::fmt::Write as _;
use std::sync::Arc;

use crate::logging::{LogLevel, Logger};

/// Maximum accumulated chunk-info size before a log line is flushed.
pub const MAX_SIZE: usize = 57_344;

/// Go spelling of the maximum accumulated chunk-info size.
#[allow(non_upper_case_globals)]
pub const maxSize: usize = MAX_SIZE;

/// Requested alias for the maximum accumulated chunk-info size.
#[allow(non_upper_case_globals)]
pub const maxSizeBytes: usize = MAX_SIZE;

/// A single label name/value pair.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Label {
    pub name: String,
    pub value: String,
}

impl Label {
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }
}

/// A small ordered label set with Prometheus labels.Labels Get semantics.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct LabelSet {
    labels: Vec<Label>,
}

impl LabelSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_pairs<K, V, I>(pairs: I) -> Self
    where
        K: Into<String>,
        V: Into<String>,
        I: IntoIterator<Item = (K, V)>,
    {
        let mut labels = Self::new();
        for (name, value) in pairs {
            labels.add(name, value);
        }
        labels
    }

    pub fn get(&self, name: &str) -> &str {
        if name.is_empty() {
            return "";
        }
        self.labels
            .iter()
            .find(|label| label.name == name)
            .map(|label| label.value.as_str())
            .unwrap_or("")
    }

    pub fn set(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        let value = value.into();
        if let Some(label) = self.labels.iter_mut().find(|label| label.name == name) {
            label.value = value;
            return;
        }
        self.labels.push(Label { name, value });
    }

    pub fn add(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.labels.push(Label::new(name, value));
    }

    pub fn labels(&self) -> &[Label] {
        &self.labels
    }

    pub fn is_empty(&self) -> bool {
        self.labels.is_empty()
    }

    pub fn len(&self) -> usize {
        self.labels.len()
    }
}

impl<K, V> FromIterator<(K, V)> for LabelSet
where
    K: Into<String>,
    V: Into<String>,
{
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        Self::from_pairs(iter)
    }
}

impl<K, V, const N: usize> From<[(K, V); N]> for LabelSet
where
    K: Into<String>,
    V: Into<String>,
{
    fn from(pairs: [(K, V); N]) -> Self {
        Self::from_pairs(pairs)
    }
}

/// Ingester chunk fields used by chunk-info logging.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IngesterChunk {
    pub start_timestamp_ms: i64,
    pub end_timestamp_ms: i64,
    pub data: Vec<u8>,
}

/// Store-gateway aggregate chunk fields used by chunk-info logging.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoreGatewayAggrChunk {
    pub min_time: i64,
    pub max_time: i64,
    pub data: Vec<u8>,
}

/// Buffers per-series source chunk information and writes it as structured logs.
pub struct ChunkInfoLogger {
    chunk_info: String,
    msg: String,
    trace_id: String,
    span_id: String,
    logger: Arc<dyn Logger>,
    labels: Vec<String>,

    // first_source tracks when a comma is needed before the source info.
    first_source: bool,
}

impl ChunkInfoLogger {
    pub fn new(
        msg: impl Into<String>,
        trace_id: impl Into<String>,
        span_id: impl Into<String>,
        logger: Arc<dyn Logger>,
        labels: Vec<String>,
    ) -> Self {
        Self {
            chunk_info: String::new(),
            msg: msg.into(),
            trace_id: trace_id.into(),
            span_id: span_id.into(),
            logger,
            labels,
            first_source: false,
        }
    }

    pub fn set_msg(&mut self, msg: impl Into<String>) {
        self.msg = msg.into();
    }

    pub fn log_select(&mut self, msg: &str, min_t: i64, max_t: i64) {
        self.log(&[
            ("msg", msg.to_string()),
            ("minT", min_t.to_string()),
            ("maxT", max_t.to_string()),
        ]);
    }

    fn log(&self, key_values: &[(&str, String)]) {
        let mut fields = Vec::with_capacity(key_values.len() + 6);
        for (key, value) in key_values {
            fields.push((*key, value.as_str()));
        }
        fields.push(("chunkinfo", "true"));
        fields.push(("traceId", self.trace_id.as_str()));
        fields.push(("spanId", self.span_id.as_str()));
        self.logger.log(LogLevel::Info, &fields);
    }

    pub fn start_series(&mut self, labels: &LabelSet) {
        self.first_source = true;
        if self.chunk_info.is_empty() {
            self.chunk_info.push_str("{\"");
        } else {
            self.chunk_info.push_str(",\"");
        }
        for (i, label) in self.labels.iter().enumerate() {
            if i > 0 {
                self.chunk_info.push(',');
            }
            // Yes, we write an empty string if the label is not present in the labels.
            self.chunk_info.push_str(labels.get(label));
        }
        self.chunk_info.push_str("\":{");
    }

    /// Closes a series in the chunk info and dumps it into the log if it exceeds the max size.
    pub fn end_series(&mut self, last_one: bool) {
        self.chunk_info.push('}');
        if last_one || self.chunk_info.len() > MAX_SIZE {
            self.chunk_info.push('}');
            self.log_info();
            self.chunk_info.clear();
        }
    }

    fn log_info(&self) {
        self.log(&[("msg", self.msg.clone()), ("info", self.chunk_info.clone())]);
    }

    /// Formats the chunk info from ingesters.
    pub fn format_ingester_chunk_info(&mut self, source_id: &str, chunks: &[IngesterChunk]) {
        self.format_chunk_info(source_id, chunks.len(), |i| {
            let chunk = &chunks[i];
            format_chunk(
                chunk.start_timestamp_ms,
                chunk.end_timestamp_ms,
                &chunk.data,
            )
        });
    }

    pub fn format_store_gateway_chunk_info(
        &mut self,
        source_id: &str,
        chunks: &[StoreGatewayAggrChunk],
    ) {
        self.format_chunk_info(source_id, chunks.len(), |i| {
            let chunk = &chunks[i];
            format_chunk(chunk.min_time, chunk.max_time, &chunk.data)
        });
    }

    pub fn format_chunk_info<F>(&mut self, source_id: &str, length: usize, ith: F)
    where
        F: Fn(usize) -> String,
    {
        self.start_source_info(source_id);
        for i in 0..length {
            if i > 0 {
                self.chunk_info.push(',');
            }
            self.chunk_info.push('"');
            self.chunk_info.push_str(&ith(i));
            self.chunk_info.push('"');
        }
        self.end_source_info();
    }

    fn start_source_info(&mut self, source_id: &str) {
        if self.first_source {
            self.first_source = false;
        } else {
            self.chunk_info.push(',');
        }
        self.chunk_info.push('"');
        self.chunk_info.push_str(source_id);
        self.chunk_info.push_str("\":[");
    }

    fn end_source_info(&mut self) {
        self.chunk_info.push(']');
    }

    /// Go-style aliases.
    #[allow(non_snake_case)]
    pub fn SetMsg(&mut self, msg: impl Into<String>) {
        self.set_msg(msg);
    }

    #[allow(non_snake_case)]
    pub fn LogSelect(&mut self, msg: &str, min_t: i64, max_t: i64) {
        self.log_select(msg, min_t, max_t);
    }

    #[allow(non_snake_case)]
    pub fn StartSeries(&mut self, labels: &LabelSet) {
        self.start_series(labels);
    }

    #[allow(non_snake_case)]
    pub fn EndSeries(&mut self, last_one: bool) {
        self.end_series(last_one);
    }

    #[allow(non_snake_case)]
    pub fn FormatIngesterChunkInfo(&mut self, source_id: &str, chunks: &[IngesterChunk]) {
        self.format_ingester_chunk_info(source_id, chunks);
    }

    #[allow(non_snake_case)]
    pub fn FormatStoreGatewayChunkInfo(
        &mut self,
        source_id: &str,
        chunks: &[StoreGatewayAggrChunk],
    ) {
        self.format_store_gateway_chunk_info(source_id, chunks);
    }
}

/// Formats one chunk as start:duration:length:crc32.
///
/// Times are truncated to seconds and the maximum time is relative to the start time.
pub fn format_chunk(min_t: i64, max_t: i64, data: &[u8]) -> String {
    let mut out = String::with_capacity(32);
    let start_seconds = min_t / 1000;
    let duration_seconds = max_t / 1000 - start_seconds;
    let _ = write!(
        out,
        "{}:{}:{}:{:x}",
        start_seconds,
        duration_seconds,
        data.len(),
        crc32_ieee(data)
    );
    out
}

/// Go-style alias for format_chunk.
#[allow(non_snake_case)]
pub fn formatChunk(min_t: i64, max_t: i64, data: &[u8]) -> String {
    format_chunk(min_t, max_t, data)
}

const CRC32_IEEE_TABLE: [u32; 256] = make_crc32_ieee_table();

const fn make_crc32_ieee_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xedb8_8320
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

/// Computes CRC-32 using the IEEE polynomial, matching Go's crc32.ChecksumIEEE.
pub fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;
    for &byte in data {
        let index = ((crc as u8) ^ byte) as usize;
        crc = (crc >> 8) ^ CRC32_IEEE_TABLE[index];
    }
    crc ^ 0xffff_ffff
}

#[cfg(test)]
mod tests;

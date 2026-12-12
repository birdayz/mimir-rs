//! Extraction of chunk-info debug logging settings from propagation carriers.
//!
//! Ported from github.com/grafana/mimir/pkg/util/chunkinfologger/debugheader.go

use crate::propagation::{Carrier, Context, ContextKey, Extractor, Result};

/// HTTP header that enables chunk-info logging and selects the logged label names.
pub const CHUNK_INFO_LOGGING_HEADER: &str = "X-Mimir-Chunk-Info-Logger";

/// Go-style alias for the header name.
#[allow(non_upper_case_globals)]
pub const ChunkInfoLoggingHeader: &str = CHUNK_INFO_LOGGING_HEADER;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct ChunkInfoLoggingContextType;

fn chunk_info_logging_context_key() -> ContextKey<ChunkInfoLoggingContextType> {
    ContextKey::new("chunk-info-logging")
}

/// Extracts chunk-info logging labels from the propagation carrier.
#[derive(Clone, Copy, Debug, Default)]
pub struct DebugHeaderExtractor;

impl Extractor for DebugHeaderExtractor {
    fn extract_from_carrier(&self, ctx: &Context, carrier: &dyn Carrier) -> Result<Context> {
        let value = carrier.get(CHUNK_INFO_LOGGING_HEADER);
        if value.is_empty() {
            return Ok(ctx.clone());
        }
        let labels = value.split(',').map(str::to_string).collect::<Vec<_>>();
        Ok(context_with_chunk_info_logging(ctx, labels))
    }
}

/// Go-style name for the debug-header extractor.
pub type ChunkInfoLoggerExtractor = DebugHeaderExtractor;

/// Descriptive alias for the debug-header extractor.
pub type DebugHeader = DebugHeaderExtractor;

/// Alias matching Go's chunkinfologger.Extractor type name.
pub type ChunkInfoLoggingExtractor = DebugHeaderExtractor;

/// Stores chunk-info logging labels in ctx.
pub fn context_with_chunk_info_logging(ctx: &Context, labels: Vec<String>) -> Context {
    ctx.with_value(chunk_info_logging_context_key(), labels)
}

/// Returns true when chunk-info logging is enabled in ctx.
pub fn is_chunk_info_logging_enabled(ctx: &Context) -> bool {
    ctx.contains_key(&chunk_info_logging_context_key())
}

/// Returns the configured chunk-info label names, or an empty vector when disabled.
pub fn chunk_info_logging_from_context(ctx: &Context) -> Vec<String> {
    ctx.value::<ChunkInfoLoggingContextType, Vec<String>>(&chunk_info_logging_context_key())
        .cloned()
        .unwrap_or_default()
}

/// Go-style aliases.
#[allow(non_snake_case)]
pub fn ContextWithChunkInfoLogging(ctx: &Context, labels: Vec<String>) -> Context {
    context_with_chunk_info_logging(ctx, labels)
}

#[allow(non_snake_case)]
pub fn IsChunkInfoLoggingEnabled(ctx: &Context) -> bool {
    is_chunk_info_logging_enabled(ctx)
}

#[allow(non_snake_case)]
pub fn ChunkInfoLoggingFromContext(ctx: &Context) -> Vec<String> {
    chunk_info_logging_from_context(ctx)
}

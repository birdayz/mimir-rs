//! Mimir binary and sparse index-header readers.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/.

pub mod binary_writer;
pub mod encoding;
pub mod header;
pub mod index;
pub mod lazy_binary_reader;
pub mod reader_pool;
pub mod snapshotter;
pub mod stream_binary_reader;
pub mod versions;

pub use binary_writer::{
    build_index_header_bytes, build_v2_from_v1, write_binary, write_index_header_file,
    write_index_header_from_index, BinaryTOC, FileWriter,
};
pub use header::{
    block_dir, BlockMeta, Config, IndexHeaderError, LabelFilter, OnDiskIndexHeader, Range, Reader,
    SymbolsReader, TOCCompat, BINARY_FORMAT_V1, BINARY_FORMAT_V2, BINARY_TOC_LEN,
    DEFAULT_EAGER_LOADING_PERSIST_INTERVAL, DEFAULT_LAZY_LOADING_CONCURRENCY,
    DEFAULT_LAZY_LOADING_CONCURRENCY_QUEUE_TIMEOUT, DEFAULT_LAZY_LOADING_ENABLED,
    DEFAULT_LAZY_LOADING_IDLE_TIMEOUT, HEADER_LEN, INDEX_FILENAME, INDEX_FORMAT_V2,
    INDEX_HEADER_FILENAME, INDEX_HEADER_FILENAME_V2, MAGIC_INDEX, SPARSE_INDEX_HEADER_FILENAME,
};
pub use versions::{
    index_header_filename, index_header_path, index_headers_on_disk, remove_index_headers,
};

pub use snapshotter::{
    restore_loaded_blocks, BlocksLoader, Snapshotter, SnapshotterConfig, SnapshotterError,
    LAZY_LOADED_HEADERS_LIST_FILE_NAME,
};
pub use stream_binary_reader::{
    new_stream_binary_reader, new_stream_binary_reader_with_context, StreamBinaryReader,
    StreamBinaryReaderMetrics,
};

pub use lazy_binary_reader::{
    ensure_index_header_on_disk, LazyBinaryReader, LazyBinaryReaderMetrics,
    LazyBinaryReaderOptions, LazyLoadingGate, SharedReader, UNLOADING_BIT,
};
pub use reader_pool::{ReaderPool, ReaderPoolMetrics};

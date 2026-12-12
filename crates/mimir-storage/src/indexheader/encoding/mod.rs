//! Encoding primitives used by the index-header readers.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/encoding/*.go.

pub mod bucket_bridge;
pub mod bucket_reader;
#[allow(clippy::module_inception)]
pub mod encoding;
pub mod error;
pub mod factory;
pub mod file_reader;
pub mod reader;

mod buffer;

pub use bucket_bridge::{BucketRead, IntoBucketRead};
pub use bucket_reader::{BucketBufReader, BucketReader, READ_BUFFER_SIZE};
pub use encoding::{decode_uvarint, Crc32Table, Decbuf};
pub use error::{EncodingError, Result};
pub use factory::{
    BucketDecbufFactory, DecbufFactory, FilePool, FilePoolDecbufFactory, FilePoolMetrics,
    CRC32_SIZE, NUM_LEN_BYTES,
};
pub use file_reader::{FilePoolCloser, FileReader, SingleFilePoolNoopCloser, READER_BUFFER_SIZE};
pub use reader::BufReader;

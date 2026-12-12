//! Ported upstream tests for indexheader encoding bucket readers.
//!
//! Source: github.com/grafana/mimir/pkg/storage/indexheader/encoding/bucket_reader_test.go

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use mimir_storage::bucket::{BucketError, ObjectAttributes};
use mimir_storage::indexheader::encoding::{BucketBufReader, BucketRead, BufReader, EncodingError};

const TEST_CONTENTS: &[u8] = b"abcdefghijklmnopqrstuvwxyz1234567890";
const TEST_OBJECT: &str = "test-object";
const TEST_BUF_POOL_SIZE: usize = 16;

#[derive(Clone, Default)]
struct TrackingBucket {
    data: Arc<Vec<u8>>,
    calls: Arc<Mutex<Vec<(u64, u64)>>>,
}

impl TrackingBucket {
    fn new(data: Vec<u8>) -> Self {
        Self {
            data: Arc::new(data),
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn calls(&self) -> Vec<(u64, u64)> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl BucketRead for TrackingBucket {
    async fn get_range(&self, _name: &str, offset: u64, length: u64) -> Result<Bytes, BucketError> {
        self.calls.lock().unwrap().push((offset, length));
        let start = offset as usize;
        if start >= self.data.len() {
            return Ok(Bytes::new());
        }
        let end = start.saturating_add(length as usize).min(self.data.len());
        Ok(Bytes::copy_from_slice(&self.data[start..end]))
    }

    async fn attributes(&self, _name: &str) -> Result<ObjectAttributes, BucketError> {
        Ok(ObjectAttributes {
            size: self.data.len() as u64,
            last_modified_unix_secs: 0,
        })
    }

    async fn get(&self, _name: &str) -> Result<Bytes, BucketError> {
        Ok(Bytes::copy_from_slice(&self.data))
    }

    fn with_expected_not_found(&self) -> Arc<dyn BucketRead> {
        Arc::new(self.clone())
    }
}

struct FailingBucket {
    err: BucketError,
}

impl Clone for FailingBucket {
    fn clone(&self) -> Self {
        Self {
            err: BucketError::Config(self.err.to_string()),
        }
    }
}

#[async_trait]
impl BucketRead for FailingBucket {
    async fn get_range(
        &self,
        _name: &str,
        _offset: u64,
        _length: u64,
    ) -> Result<Bytes, BucketError> {
        Err(BucketError::Config(self.err.to_string()))
    }

    async fn attributes(&self, _name: &str) -> Result<ObjectAttributes, BucketError> {
        Err(BucketError::Config(self.err.to_string()))
    }

    async fn get(&self, _name: &str) -> Result<Bytes, BucketError> {
        Err(BucketError::Config(self.err.to_string()))
    }

    fn with_expected_not_found(&self) -> Arc<dyn BucketRead> {
        Arc::new(self.clone())
    }
}

fn new_test_buf_reader(base: usize, length: usize) -> (BucketBufReader, TrackingBucket) {
    let bkt = TrackingBucket::new(TEST_CONTENTS.to_vec());
    let bucket: Arc<dyn BucketRead> = Arc::new(bkt.clone());
    let reader =
        BucketBufReader::with_buffer_size(bucket, TEST_OBJECT, base, length, TEST_BUF_POOL_SIZE);
    (reader, bkt)
}

fn new_failing_buf_reader() -> BucketBufReader {
    let bkt: Arc<dyn BucketRead> = Arc::new(FailingBucket {
        err: BucketError::Config("storage error".to_string()),
    });
    BucketBufReader::with_buffer_size(bkt, "obj", 0, 10, TEST_BUF_POOL_SIZE)
}

fn assert_invalid_size(err: &EncodingError) {
    assert!(err.is_invalid_size(), "expected invalid size, got {err:?}");
}

fn assert_config_error(err: &EncodingError) {
    assert!(err.to_string().contains("storage error"), "got {err:?}");
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Read_Sequential
#[test]
fn test_bucket_buf_reader_read_sequential() {
    let (mut r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    assert_eq!(r.read(5).unwrap(), &TEST_CONTENTS[..5]);
    assert_eq!(r.offset(), 5);
    assert_eq!(r.read(5).unwrap(), &TEST_CONTENTS[5..10]);
    assert_eq!(r.offset(), 10);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Read_ExactLength
#[test]
fn test_bucket_buf_reader_read_exact_length() {
    let (mut r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    assert_eq!(r.read(TEST_CONTENTS.len()).unwrap(), TEST_CONTENTS);
    assert_eq!(r.offset(), TEST_CONTENTS.len());
    assert_eq!(r.len(), 0);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Read_BeyondEnd
#[test]
fn test_bucket_buf_reader_read_beyond_end() {
    let (mut r, _) = new_test_buf_reader(0, 10);
    assert_invalid_size(&r.read(11).unwrap_err());
    assert_eq!(r.offset(), 10);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Read_BeyondEndAfterPartialConsumption
#[test]
fn test_bucket_buf_reader_read_beyond_end_after_partial_consumption() {
    let (mut r, _) = new_test_buf_reader(0, 10);
    r.read(3).unwrap();
    assert_invalid_size(&r.read(8).unwrap_err());
    assert_eq!(r.offset(), 10);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_ReadInto_Basic
#[test]
fn test_bucket_buf_reader_read_into_basic() {
    let (mut r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    let mut buf = [0u8; 5];
    r.read_into(&mut buf).unwrap();
    assert_eq!(&buf, &TEST_CONTENTS[..5]);
    assert_eq!(r.offset(), 5);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_ReadInto_BeyondEnd
#[test]
fn test_bucket_buf_reader_read_into_beyond_end() {
    let (mut r, _) = new_test_buf_reader(0, 5);
    let mut buf = [0u8; 6];
    assert_invalid_size(&r.read_into(&mut buf).unwrap_err());
    assert_eq!(r.offset(), 5);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Skip_Basic
#[test]
fn test_bucket_buf_reader_skip_basic() {
    let (mut r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    r.skip(10).unwrap();
    assert_eq!(r.offset(), 10);
    assert_eq!(r.len(), TEST_CONTENTS.len() - 10);
    assert_eq!(r.read(3).unwrap(), &TEST_CONTENTS[10..13]);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Skip_ToEnd
#[test]
fn test_bucket_buf_reader_skip_to_end() {
    let (mut r, _) = new_test_buf_reader(0, 10);
    r.skip(10).unwrap();
    assert_eq!(r.offset(), 10);
    assert_eq!(r.len(), 0);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Skip_BeyondEnd
#[test]
fn test_bucket_buf_reader_skip_beyond_end() {
    let (mut r, _) = new_test_buf_reader(0, 10);
    assert_invalid_size(&r.skip(11).unwrap_err());
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Peek_Basic
#[test]
fn test_bucket_buf_reader_peek_basic() {
    let (mut r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    assert_eq!(r.peek(5).unwrap(), &TEST_CONTENTS[..5]);
    assert_eq!(r.offset(), 0);
    assert_eq!(r.peek(5).unwrap(), &TEST_CONTENTS[..5]);
    assert_eq!(r.peek(3).unwrap(), &TEST_CONTENTS[..3]);
    assert_eq!(r.peek(10).unwrap(), &TEST_CONTENTS[..10]);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Peek_PastSegmentEnd
#[test]
fn test_bucket_buf_reader_peek_past_segment_end() {
    let (mut r, _) = new_test_buf_reader(0, 5);
    assert_eq!(r.peek(10).unwrap(), &TEST_CONTENTS[..5]);
    assert_eq!(r.offset(), 0);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Peek_AtEnd
#[test]
fn test_bucket_buf_reader_peek_at_end() {
    let (mut r, _) = new_test_buf_reader(0, 5);
    r.skip(5).unwrap();
    assert!(r.peek(1).unwrap().is_empty());
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Peek_Skip
#[test]
fn test_bucket_buf_reader_peek_skip() {
    let (mut r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    assert_eq!(r.peek(5).unwrap(), &TEST_CONTENTS[..5]);
    assert_eq!(r.offset(), 0);
    r.skip(5).unwrap();
    assert_eq!(r.offset(), 5);
    assert_eq!(r.peek(5).unwrap(), &TEST_CONTENTS[5..10]);
    r.skip(3).unwrap();
    assert_eq!(r.offset(), 8);
    r.skip(8).unwrap();
    assert_eq!(r.offset(), 16);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Peek_Read
#[test]
fn test_bucket_buf_reader_peek_read() {
    let (mut r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    assert_eq!(r.peek(5).unwrap(), &TEST_CONTENTS[..5]);
    assert_eq!(r.offset(), 0);
    assert_eq!(r.read(5).unwrap(), &TEST_CONTENTS[..5]);
    assert_eq!(r.offset(), 5);
    assert_eq!(r.peek(5).unwrap(), &TEST_CONTENTS[5..10]);
    assert_eq!(r.read(3).unwrap(), &TEST_CONTENTS[5..8]);
    assert_eq!(r.offset(), 8);
    assert_eq!(r.read(8).unwrap(), &TEST_CONTENTS[8..16]);
    assert_eq!(r.offset(), 16);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Reset
#[test]
fn test_bucket_buf_reader_reset() {
    let (mut r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    assert_eq!(r.read(10).unwrap(), &TEST_CONTENTS[..10]);
    r.reset().unwrap();
    assert_eq!(r.offset(), 0);
    assert_eq!(r.len(), TEST_CONTENTS.len());
    assert_eq!(r.read(10).unwrap(), &TEST_CONTENTS[..10]);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_ResetAt_Middle
#[test]
fn test_bucket_buf_reader_reset_at_middle() {
    let (mut r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    r.reset_at(10).unwrap();
    assert_eq!(r.offset(), 10);
    assert_eq!(r.len(), TEST_CONTENTS.len() - 10);
    assert_eq!(r.read(5).unwrap(), &TEST_CONTENTS[10..15]);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_ResetAt_End
#[test]
fn test_bucket_buf_reader_reset_at_end() {
    let (mut r, _) = new_test_buf_reader(0, 10);
    r.reset_at(10).unwrap();
    assert_eq!(r.offset(), 10);
    assert_eq!(r.len(), 0);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_ResetAt_BeyondEnd
#[test]
fn test_bucket_buf_reader_reset_at_beyond_end() {
    let (mut r, _) = new_test_buf_reader(0, 10);
    assert_invalid_size(&r.reset_at(11).unwrap_err());
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Len
#[test]
fn test_bucket_buf_reader_len() {
    let (mut r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    assert_eq!(r.len(), TEST_CONTENTS.len());
    r.skip(10).unwrap();
    assert_eq!(r.len(), TEST_CONTENTS.len() - 10);
    r.read(5).unwrap();
    assert_eq!(r.len(), TEST_CONTENTS.len() - 15);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Size
#[test]
fn test_bucket_buf_reader_size() {
    let (r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    assert_eq!(r.size(), TEST_BUF_POOL_SIZE);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Buffered
#[test]
fn test_bucket_buf_reader_buffered() {
    let (mut r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    assert_eq!(r.buffered(), 0);
    r.read(1).unwrap();
    assert_eq!(r.buffered(), TEST_BUF_POOL_SIZE - 1);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Close
#[test]
fn test_bucket_buf_reader_close() {
    let (mut r, _) = new_test_buf_reader(0, TEST_CONTENTS.len());
    r.close().unwrap();
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_GetRangeCalls_Buffering
#[test]
fn test_bucket_buf_reader_get_range_calls_buffering() {
    let (mut r, bkt) = new_test_buf_reader(0, TEST_CONTENTS.len());
    for _ in 0..TEST_BUF_POOL_SIZE {
        r.read(1).unwrap();
    }
    assert_eq!(bkt.calls().len(), 1);
    r.read(1).unwrap();
    assert_eq!(bkt.calls().len(), 2);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_GetRangeCalls_ResetRefetches
#[test]
fn test_bucket_buf_reader_get_range_calls_reset_refetches() {
    let (mut r, bkt) = new_test_buf_reader(0, TEST_CONTENTS.len());
    r.read(1).unwrap();
    assert_eq!(bkt.calls().len(), 1);
    r.reset().unwrap();
    r.read(1).unwrap();
    assert_eq!(bkt.calls().len(), 2);
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_Read_GetRangeError
#[test]
fn test_bucket_buf_reader_read_get_range_error() {
    let mut r = new_failing_buf_reader();
    assert_config_error(&r.read(5).unwrap_err());
}

// Upstream: pkg/storage/indexheader/encoding/bucket_reader_test.go::TestBucketBufReader_ReadInto_GetRangeError
#[test]
fn test_bucket_buf_reader_read_into_get_range_error() {
    let mut r = new_failing_buf_reader();
    let mut buf = [0u8; 5];
    assert_config_error(&r.read_into(&mut buf).unwrap_err());
}

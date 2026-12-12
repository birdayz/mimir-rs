//! Ported upstream tests for indexheader encoding factories.
//!
//! Source: github.com/grafana/mimir/pkg/storage/indexheader/encoding/factory_test.go

use std::io::Write;
use std::os::fd::AsRawFd;
use std::sync::Arc;

use bytes::Bytes;
use mimir_storage::bucket::BucketClient;
use mimir_storage::indexheader::encoding::{
    BucketDecbufFactory, Crc32Table, Decbuf, DecbufFactory, EncodingError, FilePoolDecbufFactory,
    FilePoolMetrics, NUM_LEN_BYTES,
};
use tempfile::TempDir;

const TEST_CONTENT_SIZE: usize = 4096;

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn table() -> Crc32Table {
    Crc32Table::castagnoli()
}

fn create_test_encoder(num_bytes: usize) -> Vec<u8> {
    vec![0x01; num_bytes]
}

fn create_test_encoder_with_test_byte(
    num_bytes: usize,
    test_byte_offset: usize,
    test_byte: u8,
) -> Vec<u8> {
    let mut bytes = vec![0x01; num_bytes];
    bytes[test_byte_offset] = test_byte;
    bytes
}

fn append_crc(bytes: &mut Vec<u8>, table: &Crc32Table) {
    let crc = table.checksum(bytes);
    bytes.extend_from_slice(&crc.to_be_bytes());
}

fn assert_invalid_checksum(d: &Decbuf) {
    assert!(
        d.err().is_some_and(EncodingError::is_invalid_checksum),
        "expected invalid checksum, got {:?}",
        d.err()
    );
}

fn assert_invalid_size(d: &Decbuf) {
    assert!(
        d.err().is_some_and(EncodingError::is_invalid_size),
        "expected invalid size, got {:?}",
        d.err()
    );
}

struct Factories {
    _dir: TempDir,
    disk_pooled: Option<FilePoolDecbufFactory>,
    disk_no_pool: Option<FilePoolDecbufFactory>,
    bucket: Option<BucketDecbufFactory>,
}

fn factories_with_bytes(content_len: usize, content: &[u8]) -> Factories {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("test-file");
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(content_len as u32).to_be_bytes());
    bytes.extend_from_slice(content);
    std::fs::File::create(&path)
        .unwrap()
        .write_all(&bytes)
        .unwrap();

    let metrics = Arc::new(FilePoolMetrics::default());
    let disk_pooled = FilePoolDecbufFactory::new(&path, 1, Arc::clone(&metrics));
    let disk_no_pool = FilePoolDecbufFactory::new(&path, 0, metrics);

    let bucket_client = BucketClient::new_in_memory("test");
    block_on(bucket_client.upload("test-file", Bytes::copy_from_slice(&bytes))).unwrap();
    let bucket = BucketDecbufFactory::new(bucket_client, "test-file");

    Factories {
        _dir: dir,
        disk_pooled: Some(disk_pooled),
        disk_no_pool: Some(disk_no_pool),
        bucket: Some(bucket),
    }
}

// Upstream: pkg/storage/indexheader/encoding/factory_test.go::TestDecbufFactory_NewDecbufAtChecked_InvalidCRC
#[test]
fn test_decbuf_factory_new_decbuf_at_checked_invalid_crc() {
    let mut content = create_test_encoder(TEST_CONTENT_SIZE);
    content.extend_from_slice(&[0, 0, 0, 0]);
    let factories = factories_with_bytes(TEST_CONTENT_SIZE, &content);
    for factory in [
        factories.disk_pooled.as_ref().unwrap() as &dyn DecbufFactory,
        factories.disk_no_pool.as_ref().unwrap(),
        factories.bucket.as_ref().unwrap(),
    ] {
        let mut d = factory.new_decbuf_at_checked(0, Some(&table()));
        assert_invalid_checksum(&d);
        d.close().unwrap();
    }
}

// Upstream: pkg/storage/indexheader/encoding/factory_test.go::TestDecbufFactory_NewDecbufAtChecked_InvalidLength
#[test]
fn test_decbuf_factory_new_decbuf_at_checked_invalid_length() {
    let mut content = create_test_encoder(TEST_CONTENT_SIZE);
    append_crc(&mut content, &table());
    let factories = factories_with_bytes(TEST_CONTENT_SIZE + 1000, &content);
    for factory in [
        factories.disk_pooled.as_ref().unwrap() as &dyn DecbufFactory,
        factories.disk_no_pool.as_ref().unwrap(),
        factories.bucket.as_ref().unwrap(),
    ] {
        let mut d = factory.new_decbuf_at_checked(0, Some(&table()));
        assert_invalid_size(&d);
        d.close().unwrap();
    }
}

// Upstream: pkg/storage/indexheader/encoding/factory_test.go::TestDecbufFactory_NewDecbufAtChecked_HappyPath
#[test]
fn test_decbuf_factory_new_decbuf_at_checked_happy_path() {
    let mut content = create_test_encoder(TEST_CONTENT_SIZE);
    append_crc(&mut content, &table());
    let factories = factories_with_bytes(TEST_CONTENT_SIZE, &content);
    for factory in [
        factories.disk_pooled.as_ref().unwrap() as &dyn DecbufFactory,
        factories.disk_no_pool.as_ref().unwrap(),
        factories.bucket.as_ref().unwrap(),
    ] {
        let mut d = factory.new_decbuf_at_checked(0, Some(&table()));
        assert!(d.err().is_none(), "{:?}", d.err());
        assert_eq!(d.len(), TEST_CONTENT_SIZE + 4);
        d.close().unwrap();
    }
}

// Upstream: pkg/storage/indexheader/encoding/factory_test.go::TestDecbufFactory_NewDecbufAtChecked_MultipleInstances
#[test]
fn test_decbuf_factory_new_decbuf_at_checked_multiple_instances() {
    let mut content = create_test_encoder(TEST_CONTENT_SIZE);
    append_crc(&mut content, &table());
    let factories = factories_with_bytes(TEST_CONTENT_SIZE, &content);
    let factory = factories.disk_pooled.as_ref().unwrap();

    let mut d1 = factory.new_decbuf_at_checked(0, Some(&table()));
    assert!(d1.err().is_none(), "{:?}", d1.err());
    let fd1 = d1
        .reader()
        .unwrap()
        .as_any()
        .downcast_ref::<mimir_storage::indexheader::encoding::FileReader>()
        .unwrap()
        .file()
        .unwrap()
        .as_raw_fd();
    d1.close().unwrap();

    let mut d2 = factory.new_decbuf_at_checked(0, Some(&table()));
    assert!(d2.err().is_none(), "{:?}", d2.err());
    let fd2 = d2
        .reader()
        .unwrap()
        .as_any()
        .downcast_ref::<mimir_storage::indexheader::encoding::FileReader>()
        .unwrap()
        .file()
        .unwrap()
        .as_raw_fd();
    d2.close().unwrap();

    assert_eq!(fd1, fd2);
}

// Upstream: pkg/storage/indexheader/encoding/factory_test.go::TestDecbufFactory_NewDecbufAtChecked_Concurrent
#[test]
fn test_decbuf_factory_new_decbuf_at_checked_concurrent() {
    const RUNS: usize = 100;
    const CONCURRENCY: usize = 10;

    let mut content = create_test_encoder(TEST_CONTENT_SIZE);
    append_crc(&mut content, &table());
    let factories = factories_with_bytes(TEST_CONTENT_SIZE, &content);
    for factory in [
        Arc::new(factories.disk_pooled.unwrap()) as Arc<dyn DecbufFactory>,
        Arc::new(factories.disk_no_pool.unwrap()),
        Arc::new(factories.bucket.unwrap()),
    ] {
        let mut threads = Vec::new();
        for _ in 0..CONCURRENCY {
            let factory = Arc::clone(&factory);
            threads.push(std::thread::spawn(move || {
                for _ in 0..RUNS {
                    let mut d = factory.new_decbuf_at_checked(0, Some(&table()));
                    if let Some(err) = d.err().map(|e| format!("{e:?}")) {
                        let _ = d.close();
                        return Err(err);
                    }
                    d.close().map_err(|e| format!("{e:?}"))?;
                }
                Ok(())
            }));
        }
        for thread in threads {
            thread.join().unwrap().unwrap();
        }
    }
}

// Upstream: pkg/storage/indexheader/encoding/factory_test.go::TestDecbufFactory_NewDecbufAtUnchecked_HappyPath
#[test]
fn test_decbuf_factory_new_decbuf_at_unchecked_happy_path() {
    let mut content = create_test_encoder(TEST_CONTENT_SIZE);
    append_crc(&mut content, &table());
    let factories = factories_with_bytes(TEST_CONTENT_SIZE, &content);
    for factory in [
        factories.disk_pooled.as_ref().unwrap() as &dyn DecbufFactory,
        factories.disk_no_pool.as_ref().unwrap(),
        factories.bucket.as_ref().unwrap(),
    ] {
        let mut d = factory.new_decbuf_at_unchecked(0);
        assert!(d.err().is_none(), "{:?}", d.err());
        assert_eq!(d.len(), TEST_CONTENT_SIZE + 4);
        d.close().unwrap();
    }
}

// Upstream: pkg/storage/indexheader/encoding/factory_test.go::TestDecbufFactory_NewDecbufRaw_HappyPath
#[test]
fn test_decbuf_factory_new_decbuf_raw_happy_path() {
    let mut content = create_test_encoder(TEST_CONTENT_SIZE);
    append_crc(&mut content, &table());
    let factories = factories_with_bytes(TEST_CONTENT_SIZE, &content);
    for factory in [
        factories.disk_pooled.as_ref().unwrap() as &dyn DecbufFactory,
        factories.disk_no_pool.as_ref().unwrap(),
        factories.bucket.as_ref().unwrap(),
    ] {
        let mut d = factory.new_raw_decbuf();
        assert!(d.err().is_none(), "{:?}", d.err());
        assert_eq!(d.len(), 4 + TEST_CONTENT_SIZE + 4);
        d.close().unwrap();
    }
}

// Upstream: pkg/storage/indexheader/encoding/factory_test.go::TestDecbufFactory_NewDecbufInSection_HappyPath
#[test]
fn test_decbuf_factory_new_decbuf_in_section_happy_path() {
    let test_byte = 0x02;
    let start_offset = 10;
    let end_offset = 25;
    let mut content = create_test_encoder_with_test_byte(
        TEST_CONTENT_SIZE,
        start_offset - NUM_LEN_BYTES,
        test_byte,
    );
    append_crc(&mut content, &table());
    let factories = factories_with_bytes(TEST_CONTENT_SIZE, &content);
    let mut d =
        factories
            .bucket
            .as_ref()
            .unwrap()
            .new_decbuf_in_section(0, start_offset, end_offset);
    assert!(d.err().is_none(), "{:?}", d.err());
    assert_eq!(d.len(), end_offset - start_offset);
    assert_eq!(d.byte(), test_byte);
    d.close().unwrap();
}

// Upstream: pkg/storage/indexheader/encoding/factory_test.go::TestDecbufFactory_NewDecbufInSection_SectionEndOffsetBeyondTableLength
#[test]
fn test_decbuf_factory_new_decbuf_in_section_section_end_offset_beyond_table_length() {
    let test_byte = 0x02;
    let mut content =
        create_test_encoder_with_test_byte(TEST_CONTENT_SIZE, 10 - NUM_LEN_BYTES, test_byte);
    append_crc(&mut content, &table());
    let factories = factories_with_bytes(TEST_CONTENT_SIZE, &content);
    let mut d =
        factories
            .bucket
            .as_ref()
            .unwrap()
            .new_decbuf_in_section(0, 10, TEST_CONTENT_SIZE + 1000);
    assert!(d.err().is_none(), "{:?}", d.err());
    assert_eq!(d.len(), TEST_CONTENT_SIZE + NUM_LEN_BYTES - 10);
    assert_eq!(d.byte(), test_byte);
    d.close().unwrap();
}

// Upstream: pkg/storage/indexheader/encoding/factory_test.go::TestDecbufFactory_NewDecbufInSection_SectionEndOffsetBeforeStartOffset
#[test]
fn test_decbuf_factory_new_decbuf_in_section_section_end_offset_before_start_offset() {
    let mut content = create_test_encoder(TEST_CONTENT_SIZE);
    append_crc(&mut content, &table());
    let factories = factories_with_bytes(TEST_CONTENT_SIZE, &content);
    let d = factories
        .bucket
        .as_ref()
        .unwrap()
        .new_decbuf_in_section(0, 2500, 30);
    assert!(d.err().is_some(), "expected error, got none");
}

// Upstream: pkg/storage/indexheader/encoding/factory_test.go::TestDecbufFactory_Stop
#[test]
fn test_decbuf_factory_stop() {
    let mut content = create_test_encoder(TEST_CONTENT_SIZE);
    append_crc(&mut content, &table());
    let factories = factories_with_bytes(TEST_CONTENT_SIZE, &content);
    let factory = factories.disk_pooled.as_ref().unwrap();
    factory.close().unwrap();

    let mut d = factory.new_raw_decbuf();
    assert!(
        d.err().is_some_and(EncodingError::is_pool_stopped),
        "expected pool stopped, got {:?}",
        d.err()
    );
    d.close().unwrap();
}

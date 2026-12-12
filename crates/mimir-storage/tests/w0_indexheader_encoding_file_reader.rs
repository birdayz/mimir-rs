//! Ported upstream tests for indexheader encoding readers.
//!
//! Source: github.com/grafana/mimir/pkg/storage/indexheader/encoding/file_reader_test.go

use std::fs::File;
use std::io::Write;
use std::sync::Arc;

use mimir_storage::indexheader::encoding::{
    BufReader, EncodingError, FilePoolCloser, FileReader, SingleFilePoolNoopCloser,
};
use tempfile::TempDir;

fn open_reader(path: &std::path::Path, base: usize, length: usize) -> FileReader {
    let file = File::open(path).unwrap();
    let closer: Arc<dyn FilePoolCloser> = Arc::new(SingleFilePoolNoopCloser);
    FileReader::new(file, base, length, closer).unwrap()
}

fn test_readers<F>(test: F)
where
    F: Fn(&mut FileReader),
{
    let contents = b"abcdefghij1234567890";

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("test-file");
    File::create(&path).unwrap().write_all(contents).unwrap();
    let mut reader = open_reader(&path, 0, contents.len());
    test(&mut reader);

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("test-file");
    let mut file = File::create(&path).unwrap();
    file.write_all(b"ABCDE").unwrap();
    file.write_all(contents).unwrap();
    drop(file);
    let mut reader = open_reader(&path, 5, contents.len());
    test(&mut reader);
}

fn assert_invalid_size(err: &EncodingError) {
    assert!(err.is_invalid_size(), "expected invalid size, got {err:?}");
}

// Upstream: pkg/storage/indexheader/encoding/file_reader_test.go::TestReaders_Read
#[test]
fn test_readers_read() {
    test_readers(|r| {
        assert_eq!(r.read(5).unwrap(), b"abcde");
        assert_eq!(r.read(5).unwrap(), b"fghij");

        let err = r.read(12).unwrap_err();
        assert_invalid_size(&err);

        let err = r.read(1).unwrap_err();
        assert_invalid_size(&err);
    });
}

// Upstream: pkg/storage/indexheader/encoding/file_reader_test.go::TestReaders_ReadInto
#[test]
fn test_readers_read_into() {
    test_readers(|r| {
        let mut first = [0u8; 5];
        r.read_into(&mut first).unwrap();
        assert_eq!(&first, b"abcde");

        let mut second = [0u8; 5];
        r.read_into(&mut second).unwrap();
        assert_eq!(&second, b"fghij");

        let mut beyond = [0u8; 12];
        assert_invalid_size(&r.read_into(&mut beyond).unwrap_err());
        let mut after = [0u8; 1];
        assert_invalid_size(&r.read_into(&mut after).unwrap_err());
    });
}

// Upstream: pkg/storage/indexheader/encoding/file_reader_test.go::TestReaders_Peek
#[test]
fn test_readers_peek() {
    test_readers(|r| {
        assert_eq!(r.peek(5).unwrap(), b"abcde");
        assert_eq!(r.peek(5).unwrap(), b"abcde");
        assert_eq!(r.read(5).unwrap(), b"abcde");
        assert_eq!(r.peek(5).unwrap(), b"fghij");
        assert_eq!(r.peek(20).unwrap(), b"fghij1234567890");
        assert_eq!(r.read(15).unwrap(), b"fghij1234567890");
        assert!(r.peek(1).unwrap().is_empty());
    });
}

// Upstream: pkg/storage/indexheader/encoding/file_reader_test.go::TestReaders_Reset
#[test]
fn test_readers_reset() {
    test_readers(|r| {
        assert_eq!(r.read(5).unwrap(), b"abcde");
        r.reset().unwrap();
        assert_eq!(r.read(5).unwrap(), b"abcde");
    });
}

// Upstream: pkg/storage/indexheader/encoding/file_reader_test.go::TestReaders_ResetAt
#[test]
fn test_readers_reset_at() {
    test_readers(|r| {
        r.reset_at(5).unwrap();
        assert_eq!(r.read(5).unwrap(), b"fghij");

        r.reset_at(0).unwrap();
        assert_eq!(r.read(5).unwrap(), b"abcde");

        r.reset_at(19).unwrap();
        assert_eq!(r.read(1).unwrap(), b"0");

        r.reset_at(20).unwrap();
        assert_invalid_size(&r.reset_at(21).unwrap_err());
    });
}

// Upstream: pkg/storage/indexheader/encoding/file_reader_test.go::TestReaders_Skip
#[test]
fn test_readers_skip() {
    test_readers(|r| {
        assert_eq!(r.peek(5).unwrap(), b"abcde");
        assert_eq!(r.len(), 20);

        r.skip(5).unwrap();
        assert_eq!(r.read(5).unwrap(), b"fghij");
        assert_eq!(r.len(), 10);

        r.skip(5).unwrap();
        assert_eq!(r.peek(5).unwrap(), b"67890");
        assert_eq!(r.len(), 5);

        r.skip(5).unwrap();
        assert_eq!(r.len(), 0);
        assert_invalid_size(&r.skip(1).unwrap_err());
    });
}

// Upstream: pkg/storage/indexheader/encoding/file_reader_test.go::TestReaders_Len
#[test]
fn test_readers_len() {
    test_readers(|r| {
        assert_eq!(r.len(), 20);
        r.read(5).unwrap();
        assert_eq!(r.len(), 15);
        r.read(2).unwrap();
        assert_eq!(r.len(), 13);
        r.peek(3).unwrap();
        assert_eq!(r.len(), 13);
        assert_invalid_size(&r.read(14).unwrap_err());
        assert_eq!(r.len(), 0);
        r.reset().unwrap();
        assert_eq!(r.len(), 20);
        r.reset_at(3).unwrap();
        assert_eq!(r.len(), 17);
    });
}

// Upstream: pkg/storage/indexheader/encoding/file_reader_test.go::TestReaders_Position
#[test]
fn test_readers_position() {
    test_readers(|r| {
        assert_eq!(r.offset(), 0);
        r.read(5).unwrap();
        assert_eq!(r.offset(), 5);
        r.read(2).unwrap();
        assert_eq!(r.offset(), 7);
        r.peek(3).unwrap();
        assert_eq!(r.offset(), 7);
        assert_invalid_size(&r.read(14).unwrap_err());
        assert_eq!(r.offset(), 20);
        r.reset().unwrap();
        assert_eq!(r.offset(), 0);
        r.reset_at(3).unwrap();
        assert_eq!(r.offset(), 3);
    });
}

// Upstream: pkg/storage/indexheader/encoding/file_reader_test.go::TestReaders_CreationWithEmptyContents
#[test]
fn test_readers_creation_with_empty_contents() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("test-file");
    File::create(&path).unwrap();

    let mut r = open_reader(&path, 0, 0);
    assert_invalid_size(&r.skip(1).unwrap_err());
    assert_invalid_size(&r.reset_at(1).unwrap_err());
}

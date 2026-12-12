//! Ported upstream tests for indexheader encoding Decbuf.
//!
//! Source: github.com/grafana/mimir/pkg/storage/indexheader/encoding/encoding_test.go

use std::io::Write;
use std::path::Path;

use bytes::Bytes;
use mimir_storage::bucket::BucketClient;
use mimir_storage::indexheader::encoding::{
    BucketDecbufFactory, Crc32Table, Decbuf, DecbufFactory, EncodingError, FilePoolDecbufFactory,
};
use tempfile::TempDir;

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn raw_decbufs(dir: &Path, bytes: &[u8]) -> Vec<(&'static str, Decbuf)> {
    let file_path = dir.join("test-file");
    std::fs::File::create(&file_path)
        .unwrap()
        .write_all(bytes)
        .unwrap();

    let disk_factory = FilePoolDecbufFactory::from_path(&file_path, 0);
    let disk = disk_factory.new_raw_decbuf();
    assert!(disk.err().is_none(), "disk decbuf: {:?}", disk.err());

    let bucket = BucketClient::new_in_memory("test");
    block_on(bucket.upload("test-file", Bytes::copy_from_slice(bytes))).unwrap();
    let bucket_factory = BucketDecbufFactory::new(bucket, "test-file");
    let bucket = bucket_factory.new_raw_decbuf();
    assert!(bucket.err().is_none(), "bucket decbuf: {:?}", bucket.err());

    vec![("disk", disk), ("bucket", bucket)]
}

fn run_all_buf_reader_types<F>(name: &str, bytes: &[u8], mut test_fn: F)
where
    F: FnMut(&str, Decbuf),
{
    let dir = TempDir::new().unwrap();
    for (reader_name, dec) in raw_decbufs(dir.path(), bytes) {
        let case = if name.is_empty() {
            format!("BufReader={reader_name}")
        } else {
            format!("{name}/BufReader={reader_name}")
        };
        test_fn(&case, dec);
    }
}

fn assert_invalid_size(dec: &Decbuf) {
    assert!(
        dec.err().is_some_and(EncodingError::is_invalid_size),
        "expected invalid size, got {:?}",
        dec.err()
    );
}

fn assert_no_err(dec: &Decbuf) {
    assert!(dec.err().is_none(), "unexpected error: {:?}", dec.err());
}

fn uvarint_bytes(value: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut x = value.len() as u64;
    while x >= 0x80 {
        out.push((x as u8) | 0x80);
        x >>= 7;
    }
    out.push(x as u8);
    out.extend_from_slice(value);
    out
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_Be32HappyPath
#[test]
fn test_decbuf_be32_happy_path() {
    for c in [0u32, 1, 0xFFFF_FFFF] {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&c.to_be_bytes());
        run_all_buf_reader_types(&c.to_string(), &bytes, |_, mut dec| {
            assert_eq!(dec.len(), 4);
            assert_eq!(dec.offset(), 0);
            let actual = dec.be32();
            assert_no_err(&dec);
            assert_eq!(actual, c);
            assert_eq!(dec.len(), 0);
            assert_eq!(dec.offset(), 4);
        });
    }
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_Be32InsufficientBuffer
#[test]
fn test_decbuf_be32_insufficient_buffer() {
    run_all_buf_reader_types("", &0xFFFF_FFFFu32.to_be_bytes()[..2], |_, mut dec| {
        let _ = dec.be32();
        assert_invalid_size(&dec);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_Be32intHappyPath
#[test]
fn test_decbuf_be32int_happy_path() {
    for c in [0usize, 1, 0xFFFF_FFFF] {
        let bytes = (c as u32).to_be_bytes();
        run_all_buf_reader_types(&c.to_string(), &bytes, |_, mut dec| {
            assert_eq!(dec.len(), 4);
            assert_eq!(dec.offset(), 0);
            let actual = dec.be32int();
            assert_no_err(&dec);
            assert_eq!(actual, c);
            assert_eq!(dec.len(), 0);
            assert_eq!(dec.offset(), 4);
        });
    }
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_Be32intInsufficientBuffer
#[test]
fn test_decbuf_be32int_insufficient_buffer() {
    run_all_buf_reader_types("", &0xFFFF_FFFFu32.to_be_bytes()[..2], |_, mut dec| {
        let _ = dec.be32int();
        assert_invalid_size(&dec);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_Be64HappyPath
#[test]
fn test_decbuf_be64_happy_path() {
    for c in [0u64, 1, 0xFFFF_FFFF_FFFF_FFFF] {
        let bytes = c.to_be_bytes();
        run_all_buf_reader_types(&c.to_string(), &bytes, |_, mut dec| {
            assert_eq!(dec.len(), 8);
            assert_eq!(dec.offset(), 0);
            let actual = dec.be64();
            assert_no_err(&dec);
            assert_eq!(actual, c);
            assert_eq!(dec.len(), 0);
            assert_eq!(dec.offset(), 8);
        });
    }
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_Be64InsufficientBuffer
#[test]
fn test_decbuf_be64_insufficient_buffer() {
    run_all_buf_reader_types("", &[0x01], |_, mut dec| {
        let _ = dec.be64();
        assert_invalid_size(&dec);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_SkipHappyPath
#[test]
fn test_decbuf_skip_happy_path() {
    let expected = 0x12345678u32;
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&0xFFFF_FFFFu32.to_be_bytes());
    bytes.extend_from_slice(&expected.to_be_bytes());
    run_all_buf_reader_types("", &bytes, |_, mut dec| {
        assert_eq!(dec.len(), 8);
        assert_eq!(dec.offset(), 0);
        dec.skip(4);
        assert_no_err(&dec);
        assert_eq!(dec.len(), 4);
        assert_eq!(dec.offset(), 4);
        let actual = dec.be32();
        assert_no_err(&dec);
        assert_eq!(actual, expected);
        assert_eq!(dec.len(), 0);
        assert_eq!(dec.offset(), 8);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_SkipMultipleBufferReads
#[test]
fn test_decbuf_skip_multiple_buffer_reads() {
    let bytes = vec![0x01; 4096 * 5];
    run_all_buf_reader_types("", &bytes, |_, mut dec| {
        dec.skip(4096 * 4);
        assert_no_err(&dec);
        assert_eq!(dec.len(), 4096);
        assert_eq!(dec.offset(), 4096 * 4);
        assert_eq!(dec.byte(), 0x01);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_SkipInsufficientBuffer
#[test]
fn test_decbuf_skip_insufficient_buffer() {
    run_all_buf_reader_types("", &[0x01], |_, mut dec| {
        dec.skip(2);
        assert_invalid_size(&dec);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_SkipUvarintBytesHappyPath
#[test]
fn test_decbuf_skip_uvarint_bytes_happy_path() {
    let expected = 0x567890ABu32;
    let mut bytes = uvarint_bytes(&[0x12, 0x34]);
    bytes.extend_from_slice(&expected.to_be_bytes());
    run_all_buf_reader_types("", &bytes, |_, mut dec| {
        assert_eq!(dec.len(), 7);
        assert_eq!(dec.offset(), 0);
        dec.skip_uvarint_bytes();
        assert_no_err(&dec);
        assert_eq!(dec.len(), 4);
        assert_eq!(dec.offset(), 3);
        let actual = dec.be32();
        assert_no_err(&dec);
        assert_eq!(actual, expected);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_SkipUvarintBytesEndOfFile
#[test]
fn test_decbuf_skip_uvarint_bytes_end_of_file() {
    run_all_buf_reader_types("", &0x12345678u32.to_be_bytes(), |_, mut dec| {
        dec.be32();
        assert_no_err(&dec);
        assert_eq!(dec.len(), 0);
        assert_eq!(dec.offset(), 4);
        dec.skip_uvarint_bytes();
        assert_invalid_size(&dec);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_SkipUvarintBytesOnlyHaveLength
#[test]
fn test_decbuf_skip_uvarint_bytes_only_have_length() {
    let bytes = uvarint_bytes(&[0x12, 0x34]);
    run_all_buf_reader_types("", &bytes[..bytes.len() - 2], |_, mut dec| {
        assert_eq!(dec.len(), 1);
        assert_eq!(dec.offset(), 0);
        dec.skip_uvarint_bytes();
        assert_invalid_size(&dec);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_SkipUvarintBytesPartialValue
#[test]
fn test_decbuf_skip_uvarint_bytes_partial_value() {
    let bytes = uvarint_bytes(&[0x12, 0x34]);
    run_all_buf_reader_types("", &bytes[..bytes.len() - 1], |_, mut dec| {
        assert_eq!(dec.len(), 2);
        assert_eq!(dec.offset(), 0);
        dec.skip_uvarint_bytes();
        assert_invalid_size(&dec);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_UvarintHappyPath
#[test]
fn test_decbuf_uvarint_happy_path() {
    for (value, encoded_len) in [(0usize, 1), (1, 1), (127, 1), (128, 2), (0xFFFF_FFFF, 5)] {
        let mut bytes = Vec::new();
        let mut x = value as u64;
        while x >= 0x80 {
            bytes.push((x as u8) | 0x80);
            x >>= 7;
        }
        bytes.push(x as u8);
        run_all_buf_reader_types(&value.to_string(), &bytes, |_, mut dec| {
            assert_eq!(dec.len(), encoded_len);
            assert_eq!(dec.offset(), 0);
            let actual = dec.uvarint();
            assert_no_err(&dec);
            assert_eq!(actual, value);
            assert_eq!(dec.len(), 0);
            assert_eq!(dec.offset(), encoded_len);
        });
    }
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_UvarintInsufficientBuffer
#[test]
fn test_decbuf_uvarint_insufficient_buffer() {
    let mut bytes = Vec::new();
    let mut x = 0xFFFF_FFFFu64;
    while x >= 0x80 {
        bytes.push((x as u8) | 0x80);
        x >>= 7;
    }
    bytes.push(x as u8);
    run_all_buf_reader_types("", &bytes[..2], |_, mut dec| {
        let _ = dec.uvarint();
        assert_invalid_size(&dec);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_Uvarint64HappyPath
#[test]
fn test_decbuf_uvarint64_happy_path() {
    for (value, encoded_len) in [
        (0u64, 1),
        (1, 1),
        (127, 1),
        (128, 2),
        (0xFFFF_FFFF, 5),
        (0xFFFF_FFFF_FFFF_FFFF, 10),
    ] {
        let mut bytes = Vec::new();
        let mut x = value;
        while x >= 0x80 {
            bytes.push((x as u8) | 0x80);
            x >>= 7;
        }
        bytes.push(x as u8);
        run_all_buf_reader_types(&value.to_string(), &bytes, |_, mut dec| {
            assert_eq!(dec.len(), encoded_len);
            assert_eq!(dec.offset(), 0);
            let actual = dec.uvarint64();
            assert_no_err(&dec);
            assert_eq!(actual, value);
            assert_eq!(dec.len(), 0);
            assert_eq!(dec.offset(), encoded_len);
        });
    }
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_Uvarint64InsufficientBuffer
#[test]
fn test_decbuf_uvarint64_insufficient_buffer() {
    let mut bytes = Vec::new();
    let mut x = 0xFFFF_FFFFu64;
    while x >= 0x80 {
        bytes.push((x as u8) | 0x80);
        x >>= 7;
    }
    bytes.push(x as u8);
    run_all_buf_reader_types("", &bytes[..2], |_, mut dec| {
        let _ = dec.uvarint64();
        assert_invalid_size(&dec);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_UnsafeUvarintBytesHappyPath
#[test]
fn test_decbuf_unsafe_uvarint_bytes_happy_path() {
    let long127 = "1234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567";
    let long128 = "12345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678";
    let cases: Vec<(&str, Vec<u8>, usize)> = vec![
        ("nil slice", Vec::new(), 1),
        ("empty slice", Vec::new(), 1),
        ("single byte", vec![0x12], 1),
        ("127 bytes", long127.as_bytes().to_vec(), 1),
        ("128 bytes", long128.as_bytes().to_vec(), 2),
    ];
    for (name, value, encoded_size_len) in cases {
        let bytes = uvarint_bytes(&value);
        run_all_buf_reader_types(name, &bytes, |_, mut dec| {
            let size = encoded_size_len + value.len();
            assert_eq!(dec.len(), size);
            assert_eq!(dec.offset(), 0);
            let actual = dec.unsafe_uvarint_bytes().unwrap().to_vec();
            assert_no_err(&dec);
            assert_eq!(actual, value);
            assert_eq!(dec.len(), 0);
            assert_eq!(dec.offset(), size);
        });
    }
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_UnsafeUvarintBytesInsufficientBuffer
#[test]
fn test_decbuf_unsafe_uvarint_bytes_insufficient_buffer() {
    let bytes = uvarint_bytes(b"123456");
    run_all_buf_reader_types("", &bytes[..2], |_, mut dec| {
        let _ = dec.unsafe_uvarint_bytes();
        assert_invalid_size(&dec);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_UnsafeUvarintBytesSkipDoesNotCauseBufferFill
#[test]
fn test_decbuf_unsafe_uvarint_bytes_skip_does_not_cause_buffer_fill() {
    const EXPECTED_SLICES: usize = 32;
    const EXPECTED_BYTES: usize = 983;
    let mut bytes = Vec::new();
    for base in 0..EXPECTED_SLICES {
        bytes.extend_from_slice(&uvarint_bytes(&vec![base as u8; EXPECTED_BYTES]));
    }
    run_all_buf_reader_types("", &bytes, |_, mut dec| {
        for base in 0..EXPECTED_SLICES {
            let slice = dec.unsafe_uvarint_bytes().unwrap().to_vec();
            assert_no_err(&dec);
            assert_eq!(slice.len(), EXPECTED_BYTES);
            assert!(slice.iter().all(|v| *v == base as u8));
        }
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_UvarintStrHappyPath
#[test]
fn test_decbuf_uvarint_str_happy_path() {
    let long127 = "1234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567";
    let long128 = "12345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678";
    let cases: Vec<(&str, String, usize)> = vec![
        ("empty string", String::new(), 1),
        ("single byte", "a".to_string(), 1),
        ("127 bytes", long127.to_string(), 1),
        ("128 bytes", long128.to_string(), 2),
    ];
    for (name, value, encoded_size_len) in cases {
        let bytes = uvarint_bytes(value.as_bytes());
        run_all_buf_reader_types(name, &bytes, |_, mut dec| {
            let size = encoded_size_len + value.len();
            assert_eq!(dec.len(), size);
            assert_eq!(dec.offset(), 0);
            let actual = dec.uvarint_str();
            assert_no_err(&dec);
            assert_eq!(actual, value);
            assert_eq!(dec.len(), 0);
            assert_eq!(dec.offset(), size);
        });
    }
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_UvarintStrInsufficientBuffer
#[test]
fn test_decbuf_uvarint_str_insufficient_buffer() {
    let bytes = uvarint_bytes(b"123456");
    run_all_buf_reader_types("", &bytes[..2], |_, mut dec| {
        let _ = dec.uvarint_str();
        assert_invalid_size(&dec);
    });
}

// Upstream: pkg/storage/indexheader/encoding/encoding_test.go::TestDecbuf_Crc32
#[test]
fn test_decbuf_crc32() {
    let table = Crc32Table::castagnoli();

    let small_match = [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x4f, 0x4d, 0xfb, 0xab];
    run_all_buf_reader_types("", &small_match, |_, mut dec| {
        dec.check_crc32(&table);
        assert_no_err(&dec);
    });

    let mut large_match = vec![0x01; 4 * 1024 * 1024 + 1];
    let crc = table.checksum(&large_match);
    large_match.extend_from_slice(&crc.to_be_bytes());
    run_all_buf_reader_types("", &large_match, |_, mut dec| {
        dec.check_crc32(&table);
        assert_no_err(&dec);
    });

    let small_mismatch = [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x4f, 0x4d, 0xfb, 0xff];
    run_all_buf_reader_types("", &small_mismatch, |_, mut dec| {
        dec.check_crc32(&table);
        assert!(
            dec.err().is_some_and(EncodingError::is_invalid_checksum),
            "expected invalid checksum, got {:?}",
            dec.err()
        );
    });

    let mut large_mismatch = vec![0x01; 4 * 1024 * 1024 + 1];
    large_mismatch.extend_from_slice(&[0x00, 0x01, 0x02, 0x03]);
    run_all_buf_reader_types("", &large_mismatch, |_, mut dec| {
        dec.check_crc32(&table);
        assert!(
            dec.err().is_some_and(EncodingError::is_invalid_checksum),
            "expected invalid checksum, got {:?}",
            dec.err()
        );
    });

    run_all_buf_reader_types("", &[0x4f, 0x4d, 0xfb, 0xab], |_, mut dec| {
        dec.check_crc32(&table);
        assert_invalid_size(&dec);
    });

    run_all_buf_reader_types("", &[0x4f, 0x4d, 0xfb], |_, mut dec| {
        dec.check_crc32(&table);
        assert_invalid_size(&dec);
    });
}

//! Ported from github.com/grafana/dskit/grpcencoding/snappy/snappy.go
//!
//! Uses Snappy **framing** (stream) format (`\xff\x06\x00\x00sNaPpY` magic + framed CRC32C chunks),
//! matching `github.com/golang/snappy` `NewBufferedWriter` / `NewReader`.

use std::cell::RefCell;

use bytes::{BufMut, Bytes, BytesMut};

/// Name registered for the Snappy gRPC compressor (`grpc-encoding: snappy`).
pub const SNAPPY_ENCODING_NAME: &str = "snappy";

/// Snappy gRPC compressor matching `github.com/grafana/dskit/grpcencoding/snappy`.
#[derive(Debug, Default, Clone, Copy)]
pub struct SnappyCompressor;

impl SnappyCompressor {
    pub fn new() -> Self {
        Self
    }

    pub fn name(&self) -> &'static str {
        SNAPPY_ENCODING_NAME
    }

    pub fn compress(&self, input: &[u8]) -> std::io::Result<Vec<u8>> {
        compress_framed(input)
    }

    pub fn decompress(&self, input: &[u8]) -> std::io::Result<Vec<u8>> {
        decompress_framed(input)
    }

    pub fn decompress_bounded(&self, input: &[u8], max_out_len: usize) -> std::io::Result<Vec<u8>> {
        let mut out = Vec::new();
        decompress_framed_bounded_into(input, &mut out, max_out_len)?;
        Ok(out)
    }
}

const CHUNK_TYPE_COMPRESSED: u8 = 0x00;
const CHUNK_TYPE_UNCOMPRESSED: u8 = 0x01;
const CHUNK_TYPE_PADDING: u8 = 0xfe;
const CHUNK_TYPE_STREAM_IDENTIFIER: u8 = 0xff;
const MAGIC_SNAPPY: &[u8; 6] = b"sNaPpY";
const MAX_SNAPPY_BLOCK_SIZE: usize = 1 << 16;

thread_local! {
    static SNAPPY_RAW_DECODER: RefCell<snap::raw::Decoder> =
        RefCell::new(snap::raw::Decoder::new());
    static SNAPPY_RAW_ENCODER: RefCell<(snap::raw::Encoder, Vec<u8>)> =
        RefCell::new((snap::raw::Encoder::new(), Vec::new()));
}

/// Error payload attached to `std::io::ErrorKind::InvalidData` when a bounded framed
/// decompression exceeds its configured byte limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecompressLimitExceeded {
    pub limit: usize,
}

impl std::fmt::Display for DecompressLimitExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "decompressed payload exceeds limit {}", self.limit)
    }
}

impl std::error::Error for DecompressLimitExceeded {}

/// Compresses `input` using Snappy framing format (stream format).
pub fn compress_framed(input: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(input.len() / 2 + 32);
    compress_framed_into(input, &mut out)?;
    Ok(out)
}

#[inline]
pub fn max_framed_compress_reserve(input_len: usize) -> usize {
    let chunks = input_len.div_ceil(MAX_SNAPPY_BLOCK_SIZE).max(1);
    10 + input_len + chunks * 8
}

/// Compresses `input` using Snappy framing format directly into a `BytesMut`, reserving capacity
/// once up front to avoid reallocations across 64 KiB Snappy blocks.
///
/// Uses Go's exact whole-block compressibility decision (`snappy.NewBufferedWriter`).
pub fn compress_framed_bytes_mut(input: &[u8], out: &mut BytesMut) -> std::io::Result<()> {
    out.reserve(max_framed_compress_reserve(input.len()));
    compress_framed_buf(input, out)
}

/// Alias used by the ingester read-path benchmark and callers that spell out the destination
/// type: compress a Snappy framed stream directly into a `BytesMut`.
#[inline]
pub fn compress_framed_into_bytes_mut(input: &[u8], out: &mut BytesMut) -> std::io::Result<()> {
    compress_framed_bytes_mut(input, out)
}

/// Compresses `input` using Snappy framing format directly into any `BufMut` (e.g. `BytesMut`
/// or `Vec<u8>`) using a thread-local `snap::raw::Encoder` without allocating a 64 KiB buffer.
///
/// Uses Go's exact whole-block compressibility decision (`snappy.NewBufferedWriter`).
pub fn compress_framed_buf<B: BufMut>(input: &[u8], out: &mut B) -> std::io::Result<()> {
    out.put_slice(b"\xff\x06\x00\x00sNaPpY");
    if input.is_empty() {
        return Ok(());
    }
    SNAPPY_RAW_ENCODER.with(|cell| {
        if let Ok(mut guard) = cell.try_borrow_mut() {
            let (enc, scratch) = &mut *guard;
            compress_chunks_with(enc, scratch, input, out)
        } else {
            let mut enc = snap::raw::Encoder::new();
            let mut scratch = Vec::new();
            compress_chunks_with(&mut enc, &mut scratch, input, out)
        }
    })
}

#[inline(always)]
fn put_chunk_header<B: BufMut>(out: &mut B, chunk_type: u8, payload_len: usize, crc: u32) {
    let crc_le = crc.to_le_bytes();
    let hdr = [
        chunk_type,
        (payload_len & 0xff) as u8,
        ((payload_len >> 8) & 0xff) as u8,
        ((payload_len >> 16) & 0xff) as u8,
        crc_le[0],
        crc_le[1],
        crc_le[2],
        crc_le[3],
    ];
    out.put_slice(&hdr);
}

fn compress_chunks_with<B: BufMut>(
    enc: &mut snap::raw::Encoder,
    scratch: &mut Vec<u8>,
    input: &[u8],
    out: &mut B,
) -> std::io::Result<()> {
    let max_needed = snap::raw::max_compress_len(input.len().min(MAX_SNAPPY_BLOCK_SIZE));
    if scratch.len() < max_needed {
        scratch.resize(max_needed, 0);
    }

    for chunk in input.chunks(MAX_SNAPPY_BLOCK_SIZE) {
        let crc = crate::s2::masked_crc32c(chunk);
        let comp_len = enc
            .compress(chunk, scratch)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        if comp_len < chunk.len() - (chunk.len() / 8) {
            put_chunk_header(out, CHUNK_TYPE_COMPRESSED, 4 + comp_len, crc);
            out.put_slice(&scratch[..comp_len]);
        } else {
            put_chunk_header(out, CHUNK_TYPE_UNCOMPRESSED, 4 + chunk.len(), crc);
            out.put_slice(chunk);
        }
    }
    Ok(())
}

/// Compresses `input` using Snappy framing format into `out` (appending to `out`).
pub fn compress_framed_into(input: &[u8], out: &mut Vec<u8>) -> std::io::Result<()> {
    out.reserve(max_framed_compress_reserve(input.len()));
    compress_framed_buf(input, out)
}

/// Default maximum decompressed gRPC frame size for [`decode_grpc_frame`] (64 MiB).
pub const DEFAULT_MAX_GRPC_FRAME_DECOMPRESSED_LEN: usize = 64 * 1024 * 1024;

/// Decompresses Snappy framed stream bytes into a `Vec<u8>`.
pub fn decompress_framed(input: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(input.len().saturating_mul(2).min(64 * 1024));
    decompress_framed_into(input, &mut out)?;
    Ok(out)
}

/// Decompresses Snappy framed stream bytes into `out` (appending to `out`).
pub fn decompress_framed_into(input: &[u8], out: &mut Vec<u8>) -> std::io::Result<()> {
    decompress_framed_bounded_into(input, out, usize::MAX).map(|_| ())
}

#[inline]
fn decompress_raw_block(src: &[u8], dst: &mut [u8]) -> std::io::Result<usize> {
    SNAPPY_RAW_DECODER
        .with(|cell| {
            if let Ok(mut dec) = cell.try_borrow_mut() {
                dec.decompress(src, dst)
            } else {
                snap::raw::Decoder::new().decompress(src, dst)
            }
        })
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// Decompresses Snappy framed stream bytes into `dst`, stopping BEFORE growing `dst` if more than
/// `max_len` decompressed bytes would be produced.
///
/// Returns the number of decompressed bytes appended to `dst`.
pub fn decompress_framed_bounded_into(
    src: &[u8],
    dst: &mut Vec<u8>,
    max_len: usize,
) -> std::io::Result<usize> {
    let start = dst.len();
    let mut pos = 0usize;
    let mut read_header = false;

    while pos < src.len() {
        let hdr = src.get(pos..pos + 4).ok_or_else(|| {
            dst.truncate(start);
            std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "snappy: truncated chunk header",
            )
        })?;
        pos += 4;
        let chunk_type = hdr[0];
        if !read_header && chunk_type != CHUNK_TYPE_STREAM_IDENTIFIER {
            dst.truncate(start);
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "snappy: missing stream identifier",
            ));
        }

        let chunk_len = (hdr[1] as usize) | ((hdr[2] as usize) << 8) | ((hdr[3] as usize) << 16);
        let chunk_end = pos.checked_add(chunk_len).ok_or_else(|| {
            dst.truncate(start);
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "snappy: chunk length overflow",
            )
        })?;
        let chunk = src.get(pos..chunk_end).ok_or_else(|| {
            dst.truncate(start);
            std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "snappy: truncated chunk payload",
            )
        })?;
        pos = chunk_end;

        match chunk_type {
            CHUNK_TYPE_STREAM_IDENTIFIER => {
                if chunk != MAGIC_SNAPPY {
                    dst.truncate(start);
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "snappy: invalid stream identifier",
                    ));
                }
                read_header = true;
            }
            CHUNK_TYPE_COMPRESSED => {
                if chunk.len() < 4 {
                    dst.truncate(start);
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "snappy: compressed chunk shorter than checksum",
                    ));
                }
                let checksum = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
                let block = &chunk[4..];
                let dec_len = snap::raw::decompress_len(block).map_err(|e| {
                    dst.truncate(start);
                    std::io::Error::new(std::io::ErrorKind::InvalidData, e)
                })?;
                if dec_len > MAX_SNAPPY_BLOCK_SIZE {
                    dst.truncate(start);
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "snappy: decoded block exceeds max block size",
                    ));
                }
                let produced = dst.len() - start;
                if dec_len > max_len || produced > max_len - dec_len {
                    dst.truncate(start);
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        DecompressLimitExceeded { limit: max_len },
                    ));
                }
                let dst_start = dst.len();
                dst.resize(dst_start + dec_len, 0);
                let written = match decompress_raw_block(block, &mut dst[dst_start..]) {
                    Ok(n) => n,
                    Err(e) => {
                        dst.truncate(start);
                        return Err(e);
                    }
                };
                if written != dec_len {
                    dst.truncate(start);
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "snappy: decoded length mismatch",
                    ));
                }
                if crate::s2::masked_crc32c(&dst[dst_start..]) != checksum {
                    dst.truncate(start);
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "snappy: CRC mismatch",
                    ));
                }
            }
            CHUNK_TYPE_UNCOMPRESSED => {
                if chunk.len() < 4 {
                    dst.truncate(start);
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "snappy: uncompressed chunk shorter than checksum",
                    ));
                }
                let checksum = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
                let payload = &chunk[4..];
                if payload.len() > MAX_SNAPPY_BLOCK_SIZE {
                    dst.truncate(start);
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "snappy: uncompressed block exceeds max block size",
                    ));
                }
                let produced = dst.len() - start;
                if payload.len() > max_len || produced > max_len - payload.len() {
                    dst.truncate(start);
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        DecompressLimitExceeded { limit: max_len },
                    ));
                }
                if crate::s2::masked_crc32c(payload) != checksum {
                    dst.truncate(start);
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "snappy: CRC mismatch",
                    ));
                }
                dst.extend_from_slice(payload);
            }
            CHUNK_TYPE_PADDING | 0x80..=0xfd => {
                // Padding and reserved skippable chunks: payload already consumed above.
            }
            0x02..=0x7f => {
                dst.truncate(start);
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("snappy: unsupported unskippable chunk 0x{chunk_type:02x}"),
                ));
            }
        }
    }

    Ok(dst.len() - start)
}

/// Encodes a single gRPC length-prefixed message frame (1-byte compressed flag + 4-byte BE length + payload),
/// using Snappy framing compression when `compress == true`.
pub fn encode_grpc_frame(payload: &[u8], compress: bool) -> std::io::Result<Bytes> {
    if !compress {
        let mut buf = BytesMut::with_capacity(5 + payload.len());
        buf.put_u8(0);
        buf.put_u32(payload.len() as u32);
        buf.put_slice(payload);
        return Ok(buf.freeze());
    }
    let mut buf = BytesMut::with_capacity(5 + max_framed_compress_reserve(payload.len()));
    buf.extend_from_slice(&[1, 0, 0, 0, 0]);
    compress_framed_buf(payload, &mut buf)?;
    let comp_len = (buf.len() - 5) as u32;
    buf[1..5].copy_from_slice(&comp_len.to_be_bytes());
    Ok(buf.freeze())
}

/// Decodes a single gRPC length-prefixed message frame with a bounded maximum decompressed size
/// (defaulting to [`DEFAULT_MAX_GRPC_FRAME_DECOMPRESSED_LEN`] in [`decode_grpc_frame`]).
pub fn decode_grpc_frame_bounded(
    frame: &[u8],
    max_decompressed_len: usize,
) -> std::io::Result<Bytes> {
    if frame.len() < 5 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "gRPC frame shorter than 5-byte header",
        ));
    }
    let compressed_flag = frame[0];
    let len = u32::from_be_bytes([frame[1], frame[2], frame[3], frame[4]]) as usize;
    let frame_end = 5usize.checked_add(len).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "gRPC frame length overflow",
        )
    })?;
    let body = frame.get(5..frame_end).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "gRPC frame body shorter than declared length",
        )
    })?;
    match compressed_flag {
        0 => {
            if body.len() > max_decompressed_len {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    DecompressLimitExceeded {
                        limit: max_decompressed_len,
                    },
                ));
            }
            Ok(Bytes::copy_from_slice(body))
        }
        1 => {
            let mut out = Vec::with_capacity(
                body.len()
                    .saturating_mul(2)
                    .min(max_decompressed_len)
                    .min(64 * 1024),
            );
            decompress_framed_bounded_into(body, &mut out, max_decompressed_len)?;
            Ok(Bytes::from(out))
        }
        other => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid gRPC compression flag: {other}"),
        )),
    }
}

/// Decodes a single gRPC length-prefixed message frame, decompressing Snappy framed payload if the
/// compressed flag byte is `1`, bounded by [`DEFAULT_MAX_GRPC_FRAME_DECOMPRESSED_LEN`].
pub fn decode_grpc_frame(frame: &[u8]) -> std::io::Result<Bytes> {
    decode_grpc_frame_bounded(frame, DEFAULT_MAX_GRPC_FRAME_DECOMPRESSED_LEN)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_snappy_framed_roundtrip_and_magic() {
        let input = b"hello snappy framing format! repeated repeated repeated data 1234567890";
        let compressed = compress_framed(input).expect("compress");
        // Stream identifier chunk is 10 bytes: ff 06 00 00 sNaPpY
        assert!(compressed.starts_with(b"\xff\x06\x00\x00sNaPpY"));
        let decompressed = decompress_framed(&compressed).expect("decompress");
        assert_eq!(decompressed, input);
    }

    #[test]
    fn test_snappy_framed_empty() {
        let compressed = compress_framed(b"").expect("compress empty");
        let decompressed = decompress_framed(&compressed).expect("decompress empty");
        assert!(decompressed.is_empty());
    }

    #[test]
    fn test_snappy_framed_large_multi_chunk() {
        // Larger than 64 KiB max block size to force multiple framing chunks
        let len = if cfg!(miri) { 70_000 } else { 150_000 };
        let input: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        let compressed = compress_framed(&input).expect("compress large");
        let decompressed = decompress_framed(&compressed).expect("decompress large");
        assert_eq!(decompressed, input);
    }

    #[test]
    fn test_grpc_frame_roundtrip() {
        let payload = b"protobuf-payload-bytes";
        let uncomp = encode_grpc_frame(payload, false).unwrap();
        assert_eq!(uncomp[0], 0);
        assert_eq!(decode_grpc_frame(&uncomp).unwrap().as_ref(), payload);

        let comp = encode_grpc_frame(payload, true).unwrap();
        assert_eq!(comp[0], 1);
        assert_eq!(decode_grpc_frame(&comp).unwrap().as_ref(), payload);
    }

    #[test]
    fn test_snappy_framed_bounded_zip_bomb_rejected() {
        let big = vec![b'z'; if cfg!(miri) { 68 * 1024 } else { 256 * 1024 }];
        let compressed = compress_framed(&big).expect("compress");
        // Snappy framed compresses 256 KiB of identical bytes down to a tiny payload.
        assert!(compressed.len() < 16 * 1024);

        let mut dst = b"prefix".to_vec();
        let err = decompress_framed_bounded_into(&compressed, &mut dst, 4096).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(
            err.get_ref()
                .and_then(|e| e.downcast_ref::<DecompressLimitExceeded>()),
            Some(&DecompressLimitExceeded { limit: 4096 })
        );
        // dst is restored to its pre-call length and never grew past max_len + 1 + prefix.
        assert_eq!(dst, b"prefix");

        // Exact boundary succeeds.
        let exact = compress_framed(&vec![b'x'; 4096]).expect("compress exact");
        let mut ok_dst = Vec::new();
        let n = decompress_framed_bounded_into(&exact, &mut ok_dst, 4096).unwrap();
        assert_eq!(n, 4096);
        assert_eq!(ok_dst.len(), 4096);
    }

    #[test]
    fn test_snappy_framed_incompressible_padding_skippable_and_errors() {
        // High-entropy > 150 KiB payload forces FrameEncoder to emit uncompressed (0x01) + multiple chunks.
        let mut state: u64 = 0x1234_5678_9abc_def0;
        let mut input = vec![0u8; if cfg!(miri) { 68_000 } else { 160_000 }];
        for b in &mut input {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *b = (state & 0xff) as u8;
        }
        let mut compressed = compress_framed(&input).expect("compress incompressible");

        // Append a padding chunk (0xfe) and a reserved skippable chunk (0x85).
        compressed.extend_from_slice(&[0xfe, 0x04, 0x00, 0x00, 1, 2, 3, 4]);
        compressed.extend_from_slice(&[0x85, 0x02, 0x00, 0x00, 9, 9]);

        // Verify byte-for-byte parity with snap::read::FrameDecoder AND our zero-alloc parser.
        let mut ref_out = Vec::new();
        std::io::Read::read_to_end(
            &mut snap::read::FrameDecoder::new(&compressed[..]),
            &mut ref_out,
        )
        .unwrap();
        assert_eq!(ref_out, input);

        let our_out = decompress_framed(&compressed).unwrap();
        assert_eq!(our_out, ref_out);

        // Reserved unskippable chunk (0x02..=0x7f) must fail with InvalidData.
        let mut bad_unskippable = compressed.clone();
        bad_unskippable.extend_from_slice(&[0x42, 0x01, 0x00, 0x00, 0x00]);
        let mut dst = Vec::new();
        let err =
            decompress_framed_bounded_into(&bad_unskippable, &mut dst, 1_000_000).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(dst.is_empty());

        // Corrupted CRC on uncompressed chunk must fail.
        let mut bad_uncomp_crc = Vec::new();
        bad_uncomp_crc.extend_from_slice(b"\xff\x06\x00\x00sNaPpY");
        bad_uncomp_crc.extend_from_slice(&[0x01, 0x07, 0x00, 0x00]);
        bad_uncomp_crc.extend_from_slice(&0xdead_beefu32.to_le_bytes());
        bad_uncomp_crc.extend_from_slice(b"abc");
        let err = decompress_framed_bounded_into(&bad_uncomp_crc, &mut dst, 1024).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

        // Corrupted CRC on compressed chunk must fail.
        let mut bad_comp_crc = compress_framed(b"aaaaaaaaaaaaaaaaaaaa").unwrap();
        let last = bad_comp_crc.len() - 1;
        bad_comp_crc[last] ^= 0xff;
        let err = decompress_framed_bounded_into(&bad_comp_crc, &mut dst, 1024).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

        // Missing stream identifier must fail.
        let err = decompress_framed_bounded_into(
            &[0x01, 0x05, 0x00, 0x00, 0, 0, 0, 0, b'a'],
            &mut dst,
            1024,
        )
        .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

        // Zip-bomb: dst with exact preallocated capacity 16 must NOT grow when chunk declares 64 KiB.
        let bomb = compress_framed(&vec![b'q'; 65_536]).unwrap();
        let mut bounded_dst = Vec::with_capacity(16);
        let err = decompress_framed_bounded_into(&bomb, &mut bounded_dst, 16).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(bounded_dst.capacity(), 16);
        assert!(bounded_dst.is_empty());
    }

    #[test]
    fn exact_whole_block_compress_framed_bytes_mut_roundtrips_and_never_grows_after_reserve() {
        let mut state: u64 = 0xfeed_face_cafe_beef;
        let mut next_rand = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state & 0xff) as u8
        };

        // Mixed incompressible + compressible 4-block payload:
        // Block 0 & 1 incompressible, block 2 compressible, block 3 incompressible.
        let mut input = Vec::with_capacity(256 * 1024);
        for _ in 0..131_072 {
            input.push(next_rand());
        }
        for i in 0..65_536usize {
            input.push(b"http_requests_total,cluster=prod-eu,job=api "[i % 44]);
        }
        for _ in 0..65_536 {
            input.push(next_rand());
        }
        let mut out = BytesMut::new();
        compress_framed_bytes_mut(&input, &mut out).unwrap();
        assert!(
            out.len() < input.len() - 40_000,
            "expected block 2 to compress: {}",
            out.len()
        );
        let mut ref_out = Vec::new();
        std::io::Read::read_to_end(&mut snap::read::FrameDecoder::new(&out[..]), &mut ref_out)
            .unwrap();
        assert_eq!(ref_out, input);
        assert_eq!(decompress_framed(&out).unwrap(), input);

        // Adversarial mixed-compressibility block (Go snappy.NewBufferedWriter parity):
        // Block 0: incompressible 64 KiB; Block 1: zeros except incompressible 2 KiB windows at
        // offset 0 and offset 32 KiB. Whole-block decision MUST compress block 1 (0x00) well
        // under 100 KiB.
        let mut adversarial = vec![0u8; 2 * MAX_SNAPPY_BLOCK_SIZE];
        for b in &mut adversarial[..MAX_SNAPPY_BLOCK_SIZE] {
            *b = next_rand();
        }
        for b in &mut adversarial[MAX_SNAPPY_BLOCK_SIZE..MAX_SNAPPY_BLOCK_SIZE + 2048] {
            *b = next_rand();
        }
        let mid = MAX_SNAPPY_BLOCK_SIZE + MAX_SNAPPY_BLOCK_SIZE / 2;
        for b in &mut adversarial[mid..mid + 2048] {
            *b = next_rand();
        }
        let mut exact_out = BytesMut::new();
        compress_framed_bytes_mut(&adversarial, &mut exact_out).unwrap();
        let blk1_hdr_off = 10 + 8 + MAX_SNAPPY_BLOCK_SIZE;
        assert_eq!(exact_out[10], CHUNK_TYPE_UNCOMPRESSED);
        assert_eq!(exact_out[blk1_hdr_off], CHUNK_TYPE_COMPRESSED);
        assert!(
            exact_out.len() < 100 * 1024,
            "exact whole-block encode must fit 100 KiB limit, got {}",
            exact_out.len()
        );
        let mut dec_exact = Vec::new();
        std::io::Read::read_to_end(
            &mut snap::read::FrameDecoder::new(&exact_out[..]),
            &mut dec_exact,
        )
        .unwrap();
        assert_eq!(dec_exact, adversarial);
        assert_eq!(decompress_framed(&exact_out).unwrap(), adversarial);

        // F13: Verify zero output capacity growth after initial reserve for multi-block
        // incompressible input with a partial final block, both empty and nonempty destination.
        let mut incomp = vec![0u8; 2 * MAX_SNAPPY_BLOCK_SIZE + 1234];
        for b in &mut incomp {
            *b = next_rand();
        }
        let expected_wire_len = max_framed_compress_reserve(incomp.len());
        for prefix in [&[][..], &[1u8, 0, 0, 0, 0][..]] {
            let mut dst = BytesMut::from(prefix);
            dst.reserve(expected_wire_len);
            let cap_after_reserve = dst.capacity();
            let ptr_after_reserve = dst.as_ptr();
            compress_framed_buf(&incomp, &mut dst).unwrap();
            assert_eq!(
                dst.len(),
                prefix.len() + expected_wire_len,
                "incompressible multi-block + partial tail must match exact reserve bound"
            );
            assert_eq!(
                dst.capacity(),
                cap_after_reserve,
                "output BytesMut must not reallocate after initial reserve"
            );
            assert_eq!(
                dst.as_ptr(),
                ptr_after_reserve,
                "output BytesMut buffer address must remain stable after initial reserve"
            );
            assert_eq!(decompress_framed(&dst[prefix.len()..]).unwrap(), incomp);

            // Same check via compress_framed_bytes_mut on a pre-reserved nonempty destination.
            let mut dst2 = BytesMut::from(prefix);
            dst2.reserve(expected_wire_len);
            let cap2 = dst2.capacity();
            let ptr2 = dst2.as_ptr();
            compress_framed_bytes_mut(&incomp, &mut dst2).unwrap();
            assert_eq!(dst2.capacity(), cap2);
            assert_eq!(dst2.as_ptr(), ptr2);
            assert_eq!(dst2, dst);
        }
    }
}

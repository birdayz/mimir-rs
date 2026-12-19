//! Matched Wave 7A receive-path microbenchmarks.
//!
//! Usage: cargo bench -p mimir-common --bench wave7a_receive_wire -- <identities|compressed>
//!
//! The workload and timing loops are intentionally dependency-free (std Instant + black_box)
//! so the exact same file can be copied onto a baseline checkout without changing Cargo.lock.

use std::hint::black_box;
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use mimir_common::grpc_compression::{
    compress_grpc_payload_into, BoundedDecompressAlgo, BoundedGrpcDecompressBody,
};

const WARMUP: usize = 2;
const MEASURE: usize = 7;
const OPS: usize = 256;

fn raw_frame(payload: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(5 + payload.len());
    b.put_u8(0);
    b.put_u32(payload.len() as u32);
    b.put_slice(payload);
    b.freeze()
}

fn compressed_frame(enc: &str, payload: &[u8]) -> Bytes {
    let mut body = BytesMut::new();
    compress_grpc_payload_into(enc, payload, &mut body).unwrap();
    let mut out = BytesMut::with_capacity(5 + body.len());
    out.put_u8(1);
    out.put_u32(body.len() as u32);
    out.extend_from_slice(&body);
    out.freeze()
}

struct SliceBody(std::collections::VecDeque<Bytes>);
impl hyper::body::Body for SliceBody {
    type Data = Bytes;
    type Error = tonic::Status;
    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        match self.0.pop_front() {
            Some(b) => std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(b)))),
            None => std::task::Poll::Ready(None),
        }
    }
}

fn drain_body<B>(body: B) -> usize
where
    B: hyper::body::Body<Data = Bytes, Error = tonic::Status>,
{
    let mut body = std::pin::pin!(body);
    let mut checksum = 0usize;
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    loop {
        match hyper::body::Body::poll_frame(std::pin::Pin::new(&mut body), &mut cx) {
            std::task::Poll::Ready(Some(Ok(frame))) => {
                if frame.is_data() {
                    let data = frame.into_data().unwrap();
                    checksum = checksum
                        .wrapping_add(data.len())
                        .wrapping_add(data.first().copied().unwrap_or_default() as usize)
                        .wrapping_add(data.last().copied().unwrap_or_default() as usize);
                }
            }
            std::task::Poll::Ready(Some(Err(e))) => panic!("receive: {e}"),
            std::task::Poll::Ready(None) => break,
            std::task::Poll::Pending => panic!("test body should never pend"),
        }
    }
    checksum
}

fn receive(chunks: Vec<Bytes>, algo: BoundedDecompressAlgo, max_recv: usize) -> usize {
    drain_body(BoundedGrpcDecompressBody::new_client_streaming(
        tonic::body::BoxBody::new(SliceBody(chunks.into())),
        algo,
        max_recv,
    ))
}

fn measure<F: FnMut()>(name: &str, mut run: F) -> Duration {
    for _ in 0..WARMUP {
        run();
    }
    let mut best = Duration::MAX;
    for _ in 0..MEASURE {
        let start = Instant::now();
        run();
        let elapsed = start.elapsed();
        if elapsed < best {
            best = elapsed;
        }
    }
    println!(
        "bench={name} ops={OPS} best_ns={} ns_per_op={:.2}",
        best.as_nanos(),
        best.as_nanos() as f64 / OPS as f64
    );
    best
}

fn main() {
    let which = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "identities".to_string());
    match which.as_str() {
        "identities" => {
            let payload = vec![0x5a; 512 * 1024];
            let frame = raw_frame(&payload);
            measure("grpc_receive_uncompressed_512k_single", || {
                for _ in 0..OPS {
                    black_box(receive(
                        vec![black_box(frame.clone())],
                        BoundedDecompressAlgo::Identity,
                        payload.len(),
                    ));
                }
            });
            let chunk_a = frame.slice(0..200_000);
            let chunk_b = frame.slice(200_000..);
            measure("grpc_receive_uncompressed_512k_split2", || {
                for _ in 0..OPS {
                    black_box(receive(
                        vec![black_box(chunk_a.clone()), black_box(chunk_b.clone())],
                        BoundedDecompressAlgo::Identity,
                        payload.len(),
                    ));
                }
            });
            let mut coalesced = BytesMut::new();
            for _ in 0..8 {
                coalesced.extend_from_slice(&frame);
            }
            let coalesced = coalesced.freeze();
            measure("grpc_receive_uncompressed_8x512k_coalesced", || {
                for _ in 0..OPS {
                    black_box(receive(
                        vec![black_box(coalesced.clone())],
                        BoundedDecompressAlgo::Identity,
                        payload.len(),
                    ));
                }
            });
        }
        "compressed" => {
            let payload = {
                let pat = b"series{tenant=\"tenant-a\",job=\"mimir-tsdb\"} 0123456789abcdef";
                pat.iter()
                    .copied()
                    .cycle()
                    .take(512 * 1024)
                    .collect::<Vec<_>>()
            };
            for (name, algo) in [
                ("snappy", BoundedDecompressAlgo::Snappy),
                ("gzip", BoundedDecompressAlgo::Gzip),
                ("s2", BoundedDecompressAlgo::S2),
                ("zstd", BoundedDecompressAlgo::Zstd),
            ] {
                let frame = compressed_frame(name, &payload);
                measure(&format!("grpc_receive_{name}_512k_single"), || {
                    for _ in 0..OPS {
                        black_box(receive(vec![black_box(frame.clone())], algo, payload.len()));
                    }
                });
                let split = frame.len() / 2;
                let a = frame.slice(..split);
                let b = frame.slice(split..);
                measure(&format!("grpc_receive_{name}_512k_split2"), || {
                    for _ in 0..OPS {
                        black_box(receive(
                            vec![black_box(a.clone()), black_box(b.clone())],
                            algo,
                            payload.len(),
                        ));
                    }
                });
            }
        }
        other => panic!("unknown benchmark group: {other}"),
    }
}

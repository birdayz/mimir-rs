//! gRPC message compression shared by every internal client and server.
//!
//! Ported from:
//! - google.golang.org/grpc/rpc_util.go (compress, recvAndDecompress, checkRecvPayload)
//! - google.golang.org/grpc/server.go (processUnaryRPC/processStreamingRPC compressor selection)
//! - github.com/grafana/dskit/grpcencoding/snappy/snappy.go
//! - github.com/grafana/mimir/pkg/util/grpcencoding/s2/s2.go

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use http::HeaderValue;
use tonic::Status;


fn s2_compress_framed_into(input: &[u8], out: &mut BytesMut) -> Result<(), std::io::Error> {
    let mut buf = Vec::with_capacity(input.len() / 2 + 32);
    mimir_proto::s2::compress_framed_into(input, &mut buf)?;
    out.extend_from_slice(&buf);
    Ok(())
}

#[doc(hidden)]
pub fn compress_grpc_payload_into(
    enc: &str,
    payload: &[u8],
    out: &mut BytesMut,
) -> Result<(), std::io::Error> {
    use std::io::Write as _;
    match enc {
        "gzip" => {
            let mut encoder =
                flate2::write::GzEncoder::new(out.writer(), flate2::Compression::default());
            encoder.write_all(payload)?;
            encoder.finish()?;
            Ok(())
        }
        "zstd" => zstd::stream::copy_encode(payload, out.writer(), 0),
        "snappy" => mimir_proto::snappy::compress_framed_bytes_mut(payload, out),
        "s2" => s2_compress_framed_into(payload, out),
        _ => {
            out.put_slice(payload);
            Ok(())
        }
    }
}

#[doc(hidden)]
#[derive(Clone, Copy)]
pub enum BoundedDecompressAlgo {
    Identity,
    Gzip,
    Zstd,
    Snappy,
    S2,
}

/// Pre-Tonic streaming request body wrapper enforcing `max_recv` on wire frame lengths,
/// bounding `gzip`/`zstd`/`snappy`/`s2` decompression to `max_recv`, and enforcing
/// non-client-streaming gRPC cardinality (0 frames or 2+ frames -> `Code::Internal`) before
/// emitting frame 1 so inner handlers never execute on frame 1 when frame 2 is present.
fn zstd_window_log_max(max_recv: usize) -> u32 {
    // Standard streaming zstd encoders at default level 3 emit windowLog=21 (2 MiB) when
    // uncompressed size is unknown; cap to [21, 23] (2 MiB..8 MiB) so normal frames work
    // while preventing multi-hundred-MiB / GiB window-allocation bombs.
    if max_recv == 0 {
        return 21;
    }
    let bits = usize::BITS - (max_recv - 1).leading_zeros();
    bits.clamp(21, 23)
}

#[doc(hidden)]
#[allow(clippy::result_large_err)]
pub async fn drive_bounded_grpc_decompress_for_test(
    chunks: Vec<Bytes>,
    algo: &str,
    max_recv: usize,
) -> Result<Vec<u8>, Status> {
    use http_body_util::BodyExt as _;

    struct VecBody(std::collections::VecDeque<Bytes>);
    impl hyper::body::Body for VecBody {
        type Data = Bytes;
        type Error = Status;
        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
            match self.0.pop_front() {
                Some(b) => Poll::Ready(Some(Ok(hyper::body::Frame::data(b)))),
                None => Poll::Ready(None),
            }
        }
    }

    let algo = match algo {
        "gzip" => BoundedDecompressAlgo::Gzip,
        "zstd" => BoundedDecompressAlgo::Zstd,
        "snappy" => BoundedDecompressAlgo::Snappy,
        "s2" => BoundedDecompressAlgo::S2,
        _ => BoundedDecompressAlgo::Identity,
    };
    let inner = tonic::body::BoxBody::new(VecBody(chunks.into()));
    let body = BoundedGrpcDecompressBody::new(inner, algo, max_recv);
    let collected = body.collect().await?;
    Ok(collected.to_bytes().to_vec())
}

#[doc(hidden)]
pub struct BoundedGrpcDecompressBody {
    inner: tonic::body::BoxBody,
    algo: BoundedDecompressAlgo,
    max_recv: usize,
    in_buf: BytesMut,
    out_buf: BytesMut,
    buffered_frame1: Option<Bytes>,
    frames_seen: usize,
    pending_trailers: Option<http::HeaderMap>,
    done: bool,
    client_streaming: bool,
    identity_compressed_error: Option<String>,
}

impl BoundedGrpcDecompressBody {
    pub fn new(inner: tonic::body::BoxBody, algo: BoundedDecompressAlgo, max_recv: usize) -> Self {
        Self {
            inner,
            algo,
            max_recv,
            in_buf: BytesMut::new(),
            out_buf: BytesMut::new(),
            buffered_frame1: None,
            frames_seen: 0,
            pending_trailers: None,
            done: false,
            client_streaming: false,
            identity_compressed_error: None,
        }
    }

    pub fn new_client_streaming(
        inner: tonic::body::BoxBody,
        algo: BoundedDecompressAlgo,
        max_recv: usize,
    ) -> Self {
        Self {
            client_streaming: true,
            ..Self::new(inner, algo, max_recv)
        }
    }

    /// Client-streaming RPCs forward every message as soon as it is complete; the unary
    /// cardinality checks do not apply.
    #[allow(clippy::result_large_err)]
    fn poll_client_streaming(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, Status>>> {
        loop {
            match self.drain_one_frame() {
                Ok(Some(frame)) => return Poll::Ready(Some(Ok(hyper::body::Frame::data(frame)))),
                Ok(None) => {}
                Err(st) => {
                    self.done = true;
                    return Poll::Ready(Some(Err(st)));
                }
            }
            match hyper::body::Body::poll_frame(Pin::new(&mut self.inner), cx) {
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(data) => self.in_buf.extend_from_slice(&data),
                    Err(frame) => {
                        if !self.in_buf.is_empty() {
                            self.done = true;
                            return Poll::Ready(Some(Err(Status::internal(
                                "Unexpected EOF decoding stream.",
                            ))));
                        }
                        if frame.is_trailers() {
                            self.done = true;
                        }
                        return Poll::Ready(Some(Ok(frame)));
                    }
                },
                Poll::Ready(Some(Err(e))) => {
                    self.done = true;
                    return Poll::Ready(Some(Err(e)));
                }
                Poll::Ready(None) => {
                    self.done = true;
                    if !self.in_buf.is_empty() {
                        return Poll::Ready(Some(Err(Status::internal(
                            "Unexpected EOF decoding stream.",
                        ))));
                    }
                    return Poll::Ready(None);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }

    #[allow(clippy::result_large_err)]
    fn check_incoming_header(&self) -> Result<(), Status> {
        if self.in_buf.len() >= 5 {
            let msg_len = u32::from_be_bytes([
                self.in_buf[1],
                self.in_buf[2],
                self.in_buf[3],
                self.in_buf[4],
            ]) as usize;
            if msg_len > self.max_recv {
                return Err(Status::resource_exhausted(format!(
                    "grpc: received message larger than max ({msg_len} vs. {})",
                    self.max_recv
                )));
            }
        }
        Ok(())
    }

    /// Decompresses at most one complete gRPC frame from `self.in_buf`, returning its
    /// uncompressed 5-byte-framed `Bytes` if a complete frame was available.
    #[allow(clippy::result_large_err)]
    fn drain_one_frame(&mut self) -> Result<Option<Bytes>, Status> {
        use std::io::Read as _;
        if self.in_buf.len() < 5 {
            return Ok(None);
        }
        let flag = self.in_buf[0];
        let msg_len = u32::from_be_bytes([
            self.in_buf[1],
            self.in_buf[2],
            self.in_buf[3],
            self.in_buf[4],
        ]) as usize;
        if msg_len > self.max_recv {
            return Err(Status::resource_exhausted(format!(
                "grpc: received message larger than max ({msg_len} vs. {})",
                self.max_recv
            )));
        }
        let Some(frame_end) = 5usize.checked_add(msg_len) else {
            return Err(Status::internal("gRPC frame length overflow"));
        };
        if self.in_buf.len() < frame_end {
            return Ok(None);
        }
        match self.algo {
            BoundedDecompressAlgo::Identity => match flag {
                0 => {
                    return Ok(Some(self.in_buf.split_to(frame_end).freeze()));
                }
                1 => {
                    return Err(Status::internal(
                        self.identity_compressed_error.clone().unwrap_or_else(|| {
                            "grpc: compressed flag set with identity or empty encoding".to_string()
                        }),
                    ));
                }
                other => {
                    return Err(Status::internal(format!(
                        "protocol error: received message with invalid compression flag: {other} (valid flags are 0 and 1), while sending request"
                    )));
                }
            },
            BoundedDecompressAlgo::Gzip
            | BoundedDecompressAlgo::Zstd
            | BoundedDecompressAlgo::Snappy
            | BoundedDecompressAlgo::S2 => match flag {
                0 => {
                    self.out_buf.extend_from_slice(&self.in_buf[..frame_end]);
                }
                1 => {
                    let compressed = &self.in_buf[5..frame_end];
                    let limit = (self.max_recv as u64).saturating_add(1);
                    let mut decompressed =
                        Vec::with_capacity(compressed.len().min(self.max_recv).min(64 * 1024));
                    let map_custom_err = |codec: &str, e: std::io::Error| -> Status {
                        if e.get_ref()
                            .is_some_and(|r| r.is::<mimir_proto::snappy::DecompressLimitExceeded>())
                        {
                            Status::resource_exhausted(format!(
                                "grpc: received message after decompression larger than max {}",
                                self.max_recv
                            ))
                        } else {
                            Status::internal(format!("{codec} decompression failed: {e}"))
                        }
                    };
                    match self.algo {
                        BoundedDecompressAlgo::Gzip => {
                            let mut dec = flate2::read::MultiGzDecoder::new(compressed).take(limit);
                            dec.read_to_end(&mut decompressed).map_err(|e| {
                                Status::internal(format!("gzip decompression failed: {e}"))
                            })?;
                        }
                        BoundedDecompressAlgo::Zstd => {
                            let window_log = zstd_window_log_max(self.max_recv);
                            let mut dec = zstd::stream::read::Decoder::new(compressed).map_err(|e| {
                                Status::internal(format!("zstd decompression failed: {e}"))
                            })?;
                            dec.window_log_max(window_log).map_err(|e| {
                                Status::internal(format!("zstd decompression failed: {e}"))
                            })?;
                            dec.take(limit).read_to_end(&mut decompressed).map_err(|e| {
                                Status::internal(format!("zstd decompression failed: {e}"))
                            })?;
                        }
                        BoundedDecompressAlgo::Snappy => {
                            mimir_proto::snappy::decompress_framed_bounded_into(
                                compressed,
                                &mut decompressed,
                                self.max_recv,
                            )
                            .map_err(|e| map_custom_err("snappy", e))?;
                        }
                        BoundedDecompressAlgo::S2 => {
                            mimir_proto::s2::decompress_framed_into(
                                compressed,
                                &mut decompressed,
                                self.max_recv,
                            )
                            .map_err(|e| map_custom_err("s2", e))?;
                        }
                        BoundedDecompressAlgo::Identity => unreachable!(),
                    }
                    if decompressed.len() > self.max_recv {
                        return Err(Status::resource_exhausted(format!(
                            "grpc: received message after decompression larger than max {}",
                            self.max_recv
                        )));
                    }
                    let dec_len_u32 = u32::try_from(decompressed.len()).map_err(|_| {
                        Status::resource_exhausted(format!(
                            "grpc: received message after decompression larger than max {}",
                            self.max_recv
                        ))
                    })?;
                    self.out_buf.put_u8(0);
                    self.out_buf.extend_from_slice(&dec_len_u32.to_be_bytes());
                    self.out_buf.extend_from_slice(&decompressed);
                }
                other => {
                    return Err(Status::internal(format!(
                        "protocol error: received message with invalid compression flag: {other} (valid flags are 0 and 1), while sending request"
                    )));
                }
            },
        }
        self.in_buf.advance(frame_end);
        Ok(Some(self.out_buf.split().freeze()))
    }

    #[allow(clippy::result_large_err)]
    fn process_buffered_frames(&mut self) -> Result<(), Status> {
        while self.in_buf.len() >= 5 {
            self.check_incoming_header()?;
            let Some(frame) = self.drain_one_frame()? else {
                break;
            };
            if self.frames_seen == 0 {
                self.buffered_frame1 = Some(frame);
                self.frames_seen = 1;
            } else {
                self.buffered_frame1 = None;
                return Err(Status::internal(
                    "cardinality violation: received multiple request messages for non-client-streaming RPC",
                ));
            }
        }
        Ok(())
    }
}

impl hyper::body::Body for BoundedGrpcDecompressBody {
    type Data = Bytes;
    type Error = Status;

    #[allow(clippy::result_large_err)]
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        if let Some(trailers) = self.pending_trailers.take() {
            self.done = true;
            return Poll::Ready(Some(Ok(hyper::body::Frame::trailers(trailers))));
        }
        if self.done {
            return Poll::Ready(None);
        }
        if self.client_streaming {
            return self.poll_client_streaming(cx);
        }
        if let Err(st) = self.process_buffered_frames() {
            self.buffered_frame1 = None;
            self.done = true;
            return Poll::Ready(Some(Err(st)));
        }
        loop {
            match Pin::new(&mut self.inner).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => {
                    if frame.is_data() {
                        if let Ok(data) = frame.into_data() {
                            if !data.is_empty() {
                                if self.frames_seen >= 1 {
                                    self.buffered_frame1 = None;
                                    self.done = true;
                                    return Poll::Ready(Some(Err(Status::internal(
                                        "cardinality violation: received multiple request messages for non-client-streaming RPC",
                                    ))));
                                }
                                if self.frames_seen == 0
                                    && matches!(self.algo, BoundedDecompressAlgo::Identity)
                                    && self.in_buf.is_empty()
                                    && data.len() >= 5
                                    && data[0] == 0
                                {
                                    let msg_len = u32::from_be_bytes([
                                        data[1], data[2], data[3], data[4],
                                    ]) as usize;
                                    if msg_len > self.max_recv {
                                        self.done = true;
                                        return Poll::Ready(Some(Err(Status::resource_exhausted(
                                            format!(
                                                "grpc: received message larger than max ({msg_len} vs. {})",
                                                self.max_recv
                                            ),
                                        ))));
                                    }
                                    if 5usize.checked_add(msg_len) == Some(data.len()) {
                                        self.buffered_frame1 = Some(data);
                                        self.frames_seen = 1;
                                        continue;
                                    }
                                }
                                if self.in_buf.len() < 5 && self.in_buf.len() + data.len() >= 5 {
                                    let need = 5 - self.in_buf.len();
                                    self.in_buf.extend_from_slice(&data[..need]);
                                    if let Err(st) = self.check_incoming_header() {
                                        self.buffered_frame1 = None;
                                        self.done = true;
                                        return Poll::Ready(Some(Err(st)));
                                    }
                                    self.in_buf.extend_from_slice(&data[need..]);
                                } else {
                                    self.in_buf.extend_from_slice(&data);
                                    if let Err(st) = self.check_incoming_header() {
                                        self.buffered_frame1 = None;
                                        self.done = true;
                                        return Poll::Ready(Some(Err(st)));
                                    }
                                }
                                if let Err(st) = self.process_buffered_frames() {
                                    self.buffered_frame1 = None;
                                    self.done = true;
                                    return Poll::Ready(Some(Err(st)));
                                }
                            }
                        }
                    } else {
                        match frame.into_trailers() {
                            Ok(trailers) => {
                                if !self.in_buf.is_empty() {
                                    self.buffered_frame1 = None;
                                    self.done = true;
                                    return Poll::Ready(Some(Err(Status::internal(
                                        "Unexpected EOF decoding stream.",
                                    ))));
                                }
                                if self.frames_seen == 0 {
                                    self.done = true;
                                    return Poll::Ready(Some(Err(Status::internal(
                                        "cardinality violation: received no request message from non-client-streaming RPC",
                                    ))));
                                }
                                if let Some(f1) = self.buffered_frame1.take() {
                                    self.pending_trailers = Some(trailers);
                                    return Poll::Ready(Some(Ok(hyper::body::Frame::data(f1))));
                                }
                                self.done = true;
                                return Poll::Ready(Some(Ok(hyper::body::Frame::trailers(
                                    trailers,
                                ))));
                            }
                            Err(other_frame) => {
                                return Poll::Ready(Some(Ok(other_frame)));
                            }
                        }
                    }
                }
                Poll::Ready(Some(Err(e))) => {
                    self.buffered_frame1 = None;
                    self.done = true;
                    return Poll::Ready(Some(Err(e)));
                }
                Poll::Ready(None) => {
                    if !self.in_buf.is_empty() {
                        self.buffered_frame1 = None;
                        self.done = true;
                        return Poll::Ready(Some(Err(Status::internal(
                            "Unexpected EOF decoding stream.",
                        ))));
                    }
                    if self.frames_seen == 0 {
                        self.done = true;
                        return Poll::Ready(Some(Err(Status::internal(
                            "cardinality violation: received no request message from non-client-streaming RPC",
                        ))));
                    }
                    self.done = true;
                    if let Some(f1) = self.buffered_frame1.take() {
                        return Poll::Ready(Some(Ok(hyper::body::Frame::data(f1))));
                    }
                    return Poll::Ready(None);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.done
    }
}

fn status_to_trailers(status: Status) -> http::HeaderMap {
    let mut headers = status.into_http().into_parts().0.headers;
    headers.remove(http::header::CONTENT_TYPE);
    headers
}

#[doc(hidden)]
pub struct CompressGrpcBody {
    inner: tonic::body::BoxBody,
    encoding: Option<&'static str>,
    max_send: usize,
    buf: BytesMut,
    out_buf: BytesMut,
    out_queue: std::collections::VecDeque<Bytes>,
    pending_trailers: Option<http::HeaderMap>,
    done: bool,
    request: bool,
    pending_error: Option<Status>,
    #[cfg(test)]
    staged_bytes: usize,
    #[cfg(test)]
    last_encoded_payload_ptr: usize,
}

impl CompressGrpcBody {
    pub fn new(inner: tonic::body::BoxBody, encoding: Option<&'static str>, max_send: usize) -> Self {
        Self {
            inner,
            encoding,
            max_send,
            buf: BytesMut::new(),
            out_buf: BytesMut::new(),
            out_queue: std::collections::VecDeque::new(),
            pending_trailers: None,
            done: false,
            request: false,
            pending_error: None,
            #[cfg(test)]
            staged_bytes: 0,
            #[cfg(test)]
            last_encoded_payload_ptr: 0,
        }
    }

    /// Request bodies fail with the status instead of ending in `grpc-status` trailers.
    pub fn new_request(
        inner: tonic::body::BoxBody,
        encoding: Option<&'static str>,
        max_send: usize,
    ) -> Self {
        Self {
            request: true,
            ..Self::new(inner, encoding, max_send)
        }
    }

    fn encode_complete_frame(
        encoding: Option<&'static str>,
        max_send: usize,
        frame: &[u8],
        out_buf: &mut BytesMut,
        #[cfg(test)] last_payload_ptr: &mut usize,
    ) -> Result<(), Box<Status>> {
        let flag = frame[0];
        let msg_len = frame.len() - 5;
        #[cfg(test)]
        {
            *last_payload_ptr = frame[5..].as_ptr() as usize;
        }
        if flag == 0 && msg_len > 0 {
            if let Some(enc) = encoding {
                let reserve_hint = match enc {
                    "snappy" => 5 + mimir_proto::snappy::max_framed_compress_reserve(msg_len),
                    _ => 5 + (msg_len / 2) + 64,
                };
                out_buf.reserve(reserve_hint);
                let hdr_pos = out_buf.len();
                out_buf.extend_from_slice(&[1, 0, 0, 0, 0]);
                let comp_res = if enc == "snappy" {
                    mimir_proto::snappy::compress_framed_buf(&frame[5..], out_buf)
                } else {
                    compress_grpc_payload_into(enc, &frame[5..], out_buf)
                };
                if let Err(e) = comp_res {
                    out_buf.truncate(hdr_pos);
                    return Err(Box::new(Status::internal(format!(
                        "compress gRPC response: {e}"
                    ))));
                }
                let comp_len = out_buf.len() - (hdr_pos + 5);
                if comp_len > max_send {
                    out_buf.truncate(hdr_pos);
                    return Err(Box::new(Status::resource_exhausted(format!(
                        "trying to send message larger than max ({comp_len} vs. {max_send})"
                    ))));
                }
                let Ok(comp_len_u32) = u32::try_from(comp_len) else {
                    out_buf.truncate(hdr_pos);
                    return Err(Box::new(Status::internal(
                        "compressed gRPC response frame exceeds u32::MAX",
                    )));
                };
                out_buf[hdr_pos + 1..hdr_pos + 5].copy_from_slice(&comp_len_u32.to_be_bytes());
                return Ok(());
            }
        }
        if msg_len > max_send {
            return Err(Box::new(Status::resource_exhausted(format!(
                "trying to send message larger than max ({msg_len} vs. {max_send})"
            ))));
        }
        out_buf.extend_from_slice(frame);
        Ok(())
    }

    fn drain_frames_from_slice(&mut self, data: &[u8]) -> Result<usize, Box<Status>> {
        let mut pos = 0usize;
        while data.len() - pos >= 5 {
            let msg_len = u32::from_be_bytes([
                data[pos + 1],
                data[pos + 2],
                data[pos + 3],
                data[pos + 4],
            ]) as usize;
            let Some(frame_end) = pos.checked_add(5).and_then(|v| v.checked_add(msg_len)) else {
                break;
            };
            if data.len() < frame_end {
                break;
            }
            Self::encode_complete_frame(
                self.encoding,
                self.max_send,
                &data[pos..frame_end],
                &mut self.out_buf,
                #[cfg(test)]
                &mut self.last_encoded_payload_ptr,
            )?;
            pos = frame_end;
        }
        if !self.out_buf.is_empty() {
            self.out_queue.push_back(self.out_buf.split().freeze());
        }
        Ok(pos)
    }

    fn drain_frames(&mut self) -> Result<(), Box<Status>> {
        let mut pos = 0usize;
        while self.buf.len() - pos >= 5 {
            let msg_len = u32::from_be_bytes([
                self.buf[pos + 1],
                self.buf[pos + 2],
                self.buf[pos + 3],
                self.buf[pos + 4],
            ]) as usize;
            let Some(frame_end) = pos.checked_add(5).and_then(|v| v.checked_add(msg_len)) else {
                break;
            };
            if self.buf.len() < frame_end {
                break;
            }
            if let Err(e) = Self::encode_complete_frame(
                self.encoding,
                self.max_send,
                &self.buf[pos..frame_end],
                &mut self.out_buf,
                #[cfg(test)]
                &mut self.last_encoded_payload_ptr,
            ) {
                self.buf.clear();
                return Err(e);
            }
            pos = frame_end;
        }
        if pos > 0 {
            self.buf.advance(pos);
        }
        if !self.out_buf.is_empty() {
            self.out_queue.push_back(self.out_buf.split().freeze());
        }
        Ok(())
    }
}

impl hyper::body::Body for CompressGrpcBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        if let Some(chunk) = self.out_queue.pop_front() {
            return Poll::Ready(Some(Ok(hyper::body::Frame::data(chunk))));
        }
        if let Some(status) = self.pending_error.take() {
            self.done = true;
            return Poll::Ready(Some(Err(status)));
        }
        if let Some(trailers) = self.pending_trailers.take() {
            self.done = true;
            return Poll::Ready(Some(Ok(hyper::body::Frame::trailers(trailers))));
        }
        if self.done {
            return Poll::Ready(None);
        }
        loop {
            match Pin::new(&mut self.inner).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => {
                    if frame.is_data() {
                        if let Ok(data) = frame.into_data() {
                            // Zero-copy fast path: when `self.buf` is empty and incoming `data`
                            // holds complete frame(s), pass through uncompressed frames verbatim
                            // or compress directly from `data` without copying into `self.buf`.
                            let drain_res = if self.buf.is_empty() && data.len() >= 5 {
                                let msg_len = u32::from_be_bytes([
                                    data[1], data[2], data[3], data[4],
                                ]) as usize;
                                if self.encoding.is_none()
                                    && 5usize.checked_add(msg_len) == Some(data.len())
                                {
                                    if msg_len > self.max_send {
                                        Err(Box::new(Status::resource_exhausted(format!(
                                            "trying to send message larger than max ({msg_len} vs. {})",
                                            self.max_send
                                        ))))
                                    } else {
                                        self.out_queue.push_back(data);
                                        Ok(())
                                    }
                                } else {
                                    match self.drain_frames_from_slice(&data) {
                                        Ok(consumed) => {
                                            if consumed < data.len() {
                                                #[cfg(test)]
                                                {
                                                    self.staged_bytes += data.len() - consumed;
                                                }
                                                self.buf.extend_from_slice(&data[consumed..]);
                                            }
                                            Ok(())
                                        }
                                        Err(status) => Err(status),
                                    }
                                }
                            } else {
                                #[cfg(test)]
                                {
                                    self.staged_bytes += data.len();
                                }
                                self.buf.extend_from_slice(&data);
                                self.drain_frames()
                            };
                            if let Err(status) = drain_res {
                                if !self.out_buf.is_empty() {
                                    let chunk = self.out_buf.split().freeze();
                                    self.out_queue.push_back(chunk);
                                }
                                if self.request {
                                    if let Some(chunk) = self.out_queue.pop_front() {
                                        self.pending_error = Some(*status);
                                        return Poll::Ready(Some(Ok(hyper::body::Frame::data(chunk))));
                                    }
                                    self.done = true;
                                    return Poll::Ready(Some(Err(*status)));
                                }
                                let err_trailers = status_to_trailers(*status);
                                if let Some(chunk) = self.out_queue.pop_front() {
                                    self.pending_trailers = Some(err_trailers);
                                    return Poll::Ready(Some(Ok(hyper::body::Frame::data(chunk))));
                                }
                                self.done = true;
                                return Poll::Ready(Some(Ok(hyper::body::Frame::trailers(
                                    err_trailers,
                                ))));
                            }
                            if let Some(chunk) = self.out_queue.pop_front() {
                                return Poll::Ready(Some(Ok(hyper::body::Frame::data(chunk))));
                            }
                        }
                    } else {
                        match frame.into_trailers() {
                            Ok(trailers) => {
                                if !self.buf.is_empty() {
                                    self.pending_trailers = Some(trailers);
                                    let rem = self.buf.split().freeze();
                                    return Poll::Ready(Some(Ok(hyper::body::Frame::data(rem))));
                                }
                                self.done = true;
                                return Poll::Ready(Some(Ok(hyper::body::Frame::trailers(
                                    trailers,
                                ))));
                            }
                            Err(other_frame) => {
                                if !self.buf.is_empty() {
                                    let rem = self.buf.split().freeze();
                                    return Poll::Ready(Some(Ok(hyper::body::Frame::data(rem))));
                                }
                                return Poll::Ready(Some(Ok(other_frame)));
                            }
                        }
                    }
                }
                Poll::Ready(None) => {
                    self.done = true;
                    if !self.buf.is_empty() {
                        let rem = self.buf.split().freeze();
                        return Poll::Ready(Some(Ok(hyper::body::Frame::data(rem))));
                    }
                    return Poll::Ready(None);
                }
                other => return other,
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.done
            || (self.out_queue.is_empty()
                && self.buf.is_empty()
                && self.pending_trailers.is_none()
                && self.inner.is_end_stream())
    }
}

/// Mimir methods whose request side is a stream; every other method sends exactly one request
/// message and gets grpc-go's unary request-cardinality checks on the server.
pub const CLIENT_STREAMING_METHODS: &[&str] = &[
    "/schedulerpb.SchedulerForFrontend/FrontendLoop",
    "/schedulerpb.SchedulerForQuerier/QuerierLoop",
    "/frontendv2pb.FrontendForQuerier/QueryResultStream",
];

/// Mimir gRPC services; their methods other than [`CLIENT_STREAMING_METHODS`] take exactly one
/// request message.
pub const MIMIR_SERVICES: &[&str] = &[
    "cortex.Ingester",
    "grpc.health.v1.Health",
    "httpgrpc.HTTP",
    "schedulerpb.SchedulerForFrontend",
    "schedulerpb.SchedulerForQuerier",
    "frontendv2pb.FrontendForQuerier",
    "gatewaypb.StoreGateway",
    "distributor.Distributor",
    "ruler.Ruler",
    "alertmanagerpb.Alertmanager",
    "usagetrackerpb.UsageTracker",
    "schedulerpb.BlockBuilderScheduler",
    "compactorschedulerpb.CompactorScheduler",
];

/// Compressors registered in a Go Mimir binary (`encoding.RegisterCompressor` from grpc-go
/// gzip, dskit snappy and Mimir s2), in registration order.
pub const GO_REGISTERED_COMPRESSORS: &str = "gzip,snappy,s2";

#[derive(Clone, Debug)]
enum ClientCompression {
    None,
    Registered(&'static str),
    Unregistered(String),
}

/// Client side of dskit `grpcclient.Config.CallOptions`: `grpc.UseCompressor`,
/// `grpc.MaxCallSendMsgSize` and `grpc.MaxCallRecvMsgSize` applied below tonic, so every
/// compressor registered in Go Mimir (`gzip`, `snappy`, `s2`) works in both directions and
/// limits report grpc-go's errors. Responses are decompressed by their `grpc-encoding`, like
/// grpc-go clients do, whatever the request used. Tonic clients built on top must disable their
/// own limits (`max_decoding_message_size(usize::MAX)`) and compression.
#[derive(Clone, Debug)]
pub struct GrpcCompressionChannel<S = tonic::transport::Channel> {
    inner: S,
    compression: ClientCompression,
    max_recv: usize,
    max_send: usize,
}

struct PrependFrameBody {
    first: Option<hyper::body::Frame<Bytes>>,
    inner: CompressGrpcBody,
}

impl hyper::body::Body for PrependFrameBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        if let Some(frame) = self.first.take() {
            return Poll::Ready(Some(Ok(frame)));
        }
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.first.is_none() && hyper::body::Body::is_end_stream(&self.inner)
    }
}

/// The ingester client channel, kept under its historical name.
pub type CustomCompressionChannel = GrpcCompressionChannel<tonic::transport::Channel>;

impl<S> GrpcCompressionChannel<S> {
    pub fn new(inner: S, grpc_compression: &str, max_recv: usize, max_send: usize) -> Self {
        let compression = match grpc_compression {
            "" | "identity" => ClientCompression::None,
            "gzip" => ClientCompression::Registered("gzip"),
            "snappy" => ClientCompression::Registered("snappy"),
            "s2" => ClientCompression::Registered("s2"),
            other => ClientCompression::Unregistered(other.to_string()),
        };
        Self {
            inner,
            compression,
            max_recv,
            max_send,
        }
    }

    pub fn encoding(&self) -> Option<&'static str> {
        match self.compression {
            ClientCompression::Registered(enc) => Some(enc),
            _ => None,
        }
    }

    pub fn get_ref(&self) -> &S {
        &self.inner
    }
}

impl<S, B> tower::Service<http::Request<tonic::body::BoxBody>> for GrpcCompressionChannel<S>
where
    S: tower::Service<http::Request<tonic::body::BoxBody>, Response = http::Response<B>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = S::Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let encoding = match &self.compression {
            ClientCompression::Unregistered(name) => {
                // grpc-go stream.go newClientStreamWithParams: `encoding.GetCompressor(ct) == nil`.
                let resp = Status::internal(format!(
                    "grpc: Compressor is not installed for requested grpc-encoding {name:?}"
                ))
                .into_http();
                return Box::pin(async move { Ok(resp) });
            }
            ClientCompression::Registered(enc) => Some(*enc),
            ClientCompression::None => None,
        };
        let (max_recv, max_send) = (self.max_recv, self.max_send);
        let headers = req.headers_mut();
        match encoding {
            Some(enc) => {
                headers.insert("grpc-encoding", HeaderValue::from_static(enc));
            }
            None => {
                headers.remove("grpc-encoding");
            }
        }
        headers.insert(
            "grpc-accept-encoding",
            HeaderValue::from_static(GO_REGISTERED_COMPRESSORS),
        );
        let (parts, body) = req.into_parts();
        let mut body = CompressGrpcBody::new_request(body, encoding, max_send);
        // grpc-go encodes, compresses and size-checks a message in SendMsg before writing it, so
        // an oversized single-message request fails locally and never reaches the server.
        // Client-streaming bodies are left to the transport.
        let first = if CLIENT_STREAMING_METHODS.contains(&parts.uri.path()) {
            None
        } else {
            match hyper::body::Body::poll_frame(
                Pin::new(&mut body),
                &mut Context::from_waker(std::task::Waker::noop()),
            ) {
                Poll::Ready(Some(Err(status))) => {
                    let resp = status.into_http();
                    return Box::pin(async move { Ok(resp) });
                }
                Poll::Ready(Some(Ok(frame))) => Some(frame),
                Poll::Ready(None) | Poll::Pending => None,
            }
        };
        let req = http::Request::from_parts(
            parts,
            tonic::body::BoxBody::new(PrependFrameBody { first, inner: body }),
        );
        let fut = self.inner.call(req);
        Box::pin(async move {
            let resp = fut.await?;
            let (mut parts, body) = resp.into_parts();
            let mut unregistered = None;
            let algo = match parts.headers.remove("grpc-encoding") {
                None => BoundedDecompressAlgo::Identity,
                Some(v) => match v.as_bytes() {
                    b"" | b"identity" => BoundedDecompressAlgo::Identity,
                    b"gzip" => BoundedDecompressAlgo::Gzip,
                    b"snappy" => BoundedDecompressAlgo::Snappy,
                    b"s2" => BoundedDecompressAlgo::S2,
                    other => {
                        unregistered = Some(String::from_utf8_lossy(other).into_owned());
                        BoundedDecompressAlgo::Identity
                    }
                },
            };
            let mut body = BoundedGrpcDecompressBody::new_client_streaming(
                tonic::body::boxed(body),
                algo,
                max_recv,
            );
            if let Some(name) = unregistered {
                body.identity_compressed_error = Some(format!(
                    "grpc: Decompressor is not installed for grpc-encoding {name:?}"
                ));
            }
            Ok(http::Response::from_parts(
                parts,
                tonic::body::BoxBody::new(body),
            ))
        })
    }
}

/// grpc-go `processStreamingRPC`: a request whose `grpc-encoding` names no registered
/// compressor (`encoding.GetCompressor(rc) == nil`) ends before any interceptor runs with a
/// trailers-only `Unimplemented` status (`writeStatus`).
pub fn unregistered_compressor_response(
    headers: &http::HeaderMap,
) -> Option<http::Response<tonic::body::BoxBody>> {
    let rc = headers.get("grpc-encoding")?.as_bytes();
    if matches!(rc, b"" | b"identity" | b"gzip" | b"snappy" | b"s2") {
        return None;
    }
    let message = format!(
        "grpc: Decompressor is not installed for grpc-encoding {}",
        go_quote(rc)
    );
    let content_type = headers
        .get(http::header::CONTENT_TYPE)
        .filter(|v| v.as_bytes().starts_with(b"application/grpc"))
        .cloned()
        .unwrap_or_else(|| HeaderValue::from_static("application/grpc"));
    let mut resp = http::Response::new(tonic::body::empty_body());
    let h = resp.headers_mut();
    h.insert(http::header::CONTENT_TYPE, content_type);
    h.insert("grpc-status", HeaderValue::from_static("12"));
    if let Ok(v) = HeaderValue::from_str(&encode_grpc_message(&message)) {
        h.insert("grpc-message", v);
    }
    Some(resp)
}

/// Go `fmt` `%q` of a header value.
fn go_quote(raw: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::from("\"");
    for chunk in raw.utf8_chunks() {
        for c in chunk.valid().chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                c if (c as u32) < 0x20 || c == '\u{7f}' => {
                    let _ = write!(out, "\\x{:02x}", c as u32);
                }
                c => out.push(c),
            }
        }
        for b in chunk.invalid() {
            let _ = write!(out, "\\x{b:02x}");
        }
    }
    out.push('"');
    out
}

/// grpc-go `encodeGrpcMessage`: printable ASCII except `%` stays, every other byte is `%XX`.
fn encode_grpc_message(msg: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(msg.len());
    for &b in msg.as_bytes() {
        if (b' '..=b'~').contains(&b) && b != b'%' {
            out.push(b as char);
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// Request extension set by the first [`GrpcCompressionEchoService`] a request passes through,
/// so nested ones (per-service wrappers below the server-wide one) do not decode twice.
#[derive(Clone, Copy, Debug)]
pub struct GrpcCompressionHandled;

/// Echoes the client's `grpc-encoding` (`gzip`, `zstd`, `snappy`, `s2`) unconditionally on gRPC
/// responses like Go `grpc.NewServer`, enforces bounded pre-Tonic decompression on `gzip`/`zstd`
/// and `max_recv`/`max_send` with `Code::ResourceExhausted`, and advertises supported
/// encodings in `grpc-accept-encoding` on unsupported-compressor errors.
#[derive(Clone)]
pub struct GrpcCompressionEchoService<S> {
    inner: S,
    max_recv: usize,
    max_send: usize,
    client_streaming_methods: &'static [&'static str],
    unary_services: Option<&'static [&'static str]>,
}

impl<S> GrpcCompressionEchoService<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            max_recv: usize::MAX,
            max_send: usize::MAX,
            client_streaming_methods: &[],
            unary_services: None,
        }
    }

    pub fn new_with_limits(inner: S, max_recv: usize, max_send: usize) -> Self {
        Self {
            inner,
            max_recv,
            max_send,
            client_streaming_methods: &[],
            unary_services: None,
        }
    }

    /// Restricts the unary request-cardinality checks to methods of these services (`pkg.Service`)
    /// that are not in the client-streaming list; any other method is treated as client-streaming.
    /// Used when the service set is open, e.g. in front of all of a server's routes.
    pub fn with_unary_services(mut self, services: &'static [&'static str]) -> Self {
        self.unary_services = Some(services);
        self
    }

    /// Full gRPC method paths (`/pkg.Service/Method`) whose request side is a stream.
    pub fn with_client_streaming_methods(mut self, methods: &'static [&'static str]) -> Self {
        self.client_streaming_methods = methods;
        self
    }

    pub fn max_recv_msg_size(mut self, max_recv: usize) -> Self {
        self.max_recv = max_recv;
        self
    }

    pub fn max_send_msg_size(mut self, max_send: usize) -> Self {
        self.max_send = max_send;
        self
    }
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for GrpcCompressionEchoService<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> tower::Service<http::Request<tonic::body::BoxBody>> for GrpcCompressionEchoService<S>
where
    S: tower::Service<
            http::Request<tonic::body::BoxBody>,
            Response = http::Response<tonic::body::BoxBody>,
        > + Send
        + 'static,
    S::Error: Send + 'static,
    S::Future: Send + 'static,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = S::Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        if req.extensions().get::<GrpcCompressionHandled>().is_some() {
            return Box::pin(self.inner.call(req));
        }
        req.extensions_mut().insert(GrpcCompressionHandled);
        if let Some(resp) = unregistered_compressor_response(req.headers()) {
            return Box::pin(async move { Ok(resp) });
        }
        let req_enc: Option<&'static str> =
            match req.headers().get("grpc-encoding").map(HeaderValue::as_bytes) {
                Some(b"gzip") => Some("gzip"),
                Some(b"snappy") => Some("snappy"),
                Some(b"s2") => Some("s2"),
                _ => None,
            };
        // grpc-go server.go:1415-1427 unconditionally echoes incoming grpc-encoding when it
        // names a registered compressor (regardless of grpc-accept-encoding).
        let echo_enc = req_enc;
        let max_recv = self.max_recv;
        let max_send = self.max_send;
        let path = req.uri().path();
        let client_streaming = self.client_streaming_methods.contains(&path)
            || self.unary_services.is_some_and(|services| {
                !path
                    .strip_prefix('/')
                    .and_then(|p| p.split_once('/'))
                    .is_some_and(|(service, _)| services.contains(&service))
            });
        let bounded = move |b, algo, max_recv| {
            if client_streaming {
                BoundedGrpcDecompressBody::new_client_streaming(b, algo, max_recv)
            } else {
                BoundedGrpcDecompressBody::new(b, algo, max_recv)
            }
        };
        match req_enc {
            Some("gzip") => {
                req.headers_mut().remove("grpc-encoding");
                req.headers_mut().remove(http::header::CONTENT_LENGTH);
                req = req.map(|b| {
                    tonic::body::BoxBody::new(bounded(
                        b,
                        BoundedDecompressAlgo::Gzip,
                        max_recv,
                    ))
                });
            }
            Some("snappy") => {
                req.headers_mut().remove("grpc-encoding");
                req.headers_mut().remove(http::header::CONTENT_LENGTH);
                req = req.map(|b| {
                    tonic::body::BoxBody::new(bounded(
                        b,
                        BoundedDecompressAlgo::Snappy,
                        max_recv,
                    ))
                });
            }
            Some("s2") => {
                req.headers_mut().remove("grpc-encoding");
                req.headers_mut().remove(http::header::CONTENT_LENGTH);
                req = req.map(|b| {
                    tonic::body::BoxBody::new(bounded(
                        b,
                        BoundedDecompressAlgo::S2,
                        max_recv,
                    ))
                });
            }
            _ => {
                req = req.map(|b| {
                    tonic::body::BoxBody::new(bounded(
                        b,
                        BoundedDecompressAlgo::Identity,
                        max_recv,
                    ))
                });
            }
        }
        let fut = self.inner.call(req);
        Box::pin(async move {
            let mut resp = fut.await?;
            if !resp.headers().contains_key("grpc-status") {
                if let Some(enc) = echo_enc {
                    if !resp.headers().contains_key("grpc-encoding") {
                        resp.headers_mut()
                            .insert("grpc-encoding", HeaderValue::from_static(enc));
                        resp = resp.map(|body| {
                            tonic::body::BoxBody::new(CompressGrpcBody::new(
                                body,
                                Some(enc),
                                max_send,
                            ))
                        });
                    } else if max_send < usize::MAX {
                        resp = resp.map(|body| {
                            tonic::body::BoxBody::new(CompressGrpcBody::new(body, None, max_send))
                        });
                    }
                } else if max_send < usize::MAX {
                    resp = resp.map(|body| {
                        tonic::body::BoxBody::new(CompressGrpcBody::new(body, None, max_send))
                    });
                }
            }
            Ok(resp)
        })
    }
}

#[cfg(test)]
mod compress_grpc_body_tests {
    use super::*;
    use http_body_util::BodyExt as _;

    struct SliceBody(std::collections::VecDeque<Bytes>);
    impl hyper::body::Body for SliceBody {
        type Data = Bytes;
        type Error = Status;
        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
            match self.0.pop_front() {
                Some(b) => Poll::Ready(Some(Ok(hyper::body::Frame::data(b)))),
                None => Poll::Ready(None),
            }
        }
    }

    fn make_raw_frame(payload: &[u8]) -> Bytes {
        let mut b = BytesMut::with_capacity(5 + payload.len());
        b.put_u8(0);
        b.put_u32(payload.len() as u32);
        b.put_slice(payload);
        b.freeze()
    }

    #[tokio::test]
    async fn compress_grpc_body_fast_path_handles_single_multi_split_and_passthrough() {
        let p1 = vec![b'a'; 120_000];
        let p2 = b"second-frame-payload".to_vec();
        let f1 = make_raw_frame(&p1);
        let f2 = make_raw_frame(&p2);

        // 1. Single complete frame fast path (snappy): zero staged bytes AND compressor input
        // pointer must alias the retained input Bytes payload directly (F3).
        let f1_payload_ptr = f1[5..].as_ptr() as usize;
        let inner = tonic::body::BoxBody::new(SliceBody(vec![f1.clone()].into()));
        let mut body = CompressGrpcBody::new(inner, Some("snappy"), 4 * 1024 * 1024);
        let frame = body.frame().await.unwrap().unwrap();
        assert_eq!(
            body.staged_bytes,
            0,
            "complete compressed frame must copy 0 bytes into staging buffer"
        );
        assert_eq!(
            body.last_encoded_payload_ptr,
            f1_payload_ptr,
            "complete compressed frame must compress directly from retained input payload"
        );
        assert_eq!(
            body.buf.capacity(),
            0,
            "complete compressed frame must compress directly from input slice without staging"
        );
        let wire = frame.into_data().unwrap();
        assert!(body.frame().await.is_none());
        assert_eq!(wire[0], 1, "snappy output frame must set compressed flag 1");
        let len1 = u32::from_be_bytes([wire[1], wire[2], wire[3], wire[4]]) as usize;
        assert_eq!(5 + len1, wire.len());
        let decoded = mimir_proto::snappy::decode_grpc_frame(&wire).unwrap();
        assert_eq!(&decoded[..], &p1[..]);

        // 2. Two complete frames + partial third coalesced in one Bytes, followed by remainder:
        // verify every output envelope has flag 1, decodes cleanly, and cursor ends at wire.len().
        let p3 = b"third-split-frame-payload".to_vec();
        let f3 = make_raw_frame(&p3);
        let mut combined = BytesMut::new();
        combined.extend_from_slice(&f1);
        combined.extend_from_slice(&f2);
        combined.extend_from_slice(&f3[..7]);
        let part1 = combined.freeze();
        let part2 = f3.slice(7..);
        let inner = tonic::body::BoxBody::new(SliceBody(vec![part1, part2].into()));
        let mut body = CompressGrpcBody::new(inner, Some("snappy"), 4 * 1024 * 1024);
        let mut wire_buf = BytesMut::new();
        while let Some(frame) = body.frame().await {
            wire_buf.extend_from_slice(&frame.unwrap().into_data().unwrap());
        }
        assert_eq!(
            body.staged_bytes,
            f3.len(),
            "only split third frame should be copied into staging buffer"
        );
        let wire = wire_buf.freeze();
        let mut cursor = 0usize;
        for expected in [&p1[..], &p2[..], &p3[..]] {
            assert!(cursor + 5 <= wire.len(), "truncated gRPC envelope at {cursor}");
            assert_eq!(wire[cursor], 1, "expected compressed flag 1 at offset {cursor}");
            let flen = u32::from_be_bytes([
                wire[cursor + 1],
                wire[cursor + 2],
                wire[cursor + 3],
                wire[cursor + 4],
            ]) as usize;
            let end = cursor + 5 + flen;
            assert!(end <= wire.len(), "frame exceeds wire length: {end} > {}", wire.len());
            let dec = mimir_proto::snappy::decode_grpc_frame(&wire[cursor..end]).unwrap();
            assert_eq!(&dec[..], expected);
            cursor = end;
        }
        assert_eq!(cursor, wire.len(), "unexpected trailing wire bytes");

        // 3. Uncompressed zero-copy passthrough: pointer identity must match retained input Bytes.
        let f2_ptr = f2.as_ptr();
        let inner = tonic::body::BoxBody::new(SliceBody(vec![f2.clone()].into()));
        let mut body = CompressGrpcBody::new(inner, None, 4 * 1024 * 1024);
        let frame = body.frame().await.unwrap().unwrap();
        let out_bytes = frame.into_data().unwrap();
        assert_eq!(
            out_bytes.as_ptr(),
            f2_ptr,
            "uncompressed passthrough must forward input Bytes zero-copy"
        );
        assert_eq!(out_bytes, f2);
        assert_eq!(body.buf.capacity(), 0);
        assert!(body.frame().await.is_none());
    }

    #[tokio::test]
    async fn compress_grpc_body_snappy_uses_exact_whole_block_encoding_with_unequal_limits_and_truncates_on_error() {
        let mut state: u64 = 0xfeed_face_cafe_beef;
        let mut next_rand = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state & 0xff) as u8
        };
        // Adversarial 128 KiB payload: block 0 incompressible, block 1 zeros except incompressible
        // 2 KiB windows at offsets 0 and 32 KiB. Go's whole-block Snappy decision compresses
        // block 1 well under 100 KiB even when the sender's max_send is 256 KiB.
        let mut payload = vec![0u8; 128 * 1024];
        for b in &mut payload[..65_536] {
            *b = next_rand();
        }
        for b in &mut payload[65_536..65_536 + 2048] {
            *b = next_rand();
        }
        for b in &mut payload[65_536 + 32_768..65_536 + 32_768 + 2048] {
            *b = next_rand();
        }
        let frame = make_raw_frame(&payload);

        // F2/F12: Unequal sender (256 KiB) / receiver (128 KiB) limits end to end.
        // Exact whole-block Snappy MUST compress block 1 (chunk type 0x00) regardless of the
        // larger sender limit so a 128 KiB receiver accepts the wire frame.
        let sender_limit = 256 * 1024;
        let receiver_limit = 128 * 1024;
        let inner = tonic::body::BoxBody::new(SliceBody(vec![frame.clone()].into()));
        let body = CompressGrpcBody::new_request(inner, Some("snappy"), sender_limit);
        let wire = body.collect().await.expect("sender must succeed").to_bytes();
        assert_eq!(wire[0], 1);
        let comp_len = u32::from_be_bytes([wire[1], wire[2], wire[3], wire[4]]) as usize;
        assert_eq!(5 + comp_len, wire.len());
        assert!(comp_len < 100 * 1024, "exact encoding must compress block 1, got {comp_len}");
        let blk1_hdr_off = 5 + 10 + 8 + 65_536;
        assert_eq!(wire[5 + 10], 0x01, "block 0 must be uncompressed chunk");
        assert_eq!(wire[blk1_hdr_off], 0x00, "block 1 must be compressed chunk");

        let rx_inner = tonic::body::BoxBody::new(SliceBody(vec![wire.clone()].into()));
        let rx_body = BoundedGrpcDecompressBody::new(
            rx_inner,
            BoundedDecompressAlgo::Snappy,
            receiver_limit,
        );
        let rx_uncomp = rx_body
            .collect()
            .await
            .expect("128 KiB receiver must accept exact whole-block Snappy frame")
            .to_bytes();
        assert_eq!(rx_uncomp[0], 0);
        assert_eq!(&rx_uncomp[5..], &payload[..]);

        // Small sender limit (100 KiB) succeeds on adversarial payload and rejects truly
        // incompressible 128 KiB payload with RESOURCE_EXHAUSTED.
        let max_send = 100 * 1024;
        let inner = tonic::body::BoxBody::new(SliceBody(vec![frame].into()));
        let body = CompressGrpcBody::new_request(inner, Some("snappy"), max_send);
        let wire_small = body.collect().await.expect("exact encode must fit 100 KiB").to_bytes();
        assert_eq!(wire_small, wire);

        let mut incompressible = vec![0u8; 128 * 1024];
        for b in &mut incompressible {
            *b = next_rand();
        }
        let bad_frame = make_raw_frame(&incompressible);
        let inner = tonic::body::BoxBody::new(SliceBody(vec![bad_frame.clone()].into()));
        let body = CompressGrpcBody::new_request(inner, Some("snappy"), max_send);
        let err = body.collect().await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);

        // F11: When a second coalesced frame fails, only the completed first frame is emitted
        // before the error — zero unfinished header/payload bytes from the failed frame leak.
        let ok_payload = b"first-completed-frame".to_vec();
        let ok_frame = make_raw_frame(&ok_payload);
        let mut coalesced = BytesMut::with_capacity(ok_frame.len() + bad_frame.len());
        coalesced.extend_from_slice(&ok_frame);
        coalesced.extend_from_slice(&bad_frame);
        let inner = tonic::body::BoxBody::new(SliceBody(vec![coalesced.freeze()].into()));
        let mut body = CompressGrpcBody::new_request(inner, Some("snappy"), max_send);
        let first_wire = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(first_wire[0], 1);
        let first_len = u32::from_be_bytes([first_wire[1], first_wire[2], first_wire[3], first_wire[4]]) as usize;
        assert_eq!(5 + first_len, first_wire.len(), "no trailing failed-frame bytes may be flushed");
        assert_eq!(&mimir_proto::snappy::decode_grpc_frame(&first_wire).unwrap()[..], &ok_payload[..]);
        let second_err = body.frame().await.unwrap().unwrap_err();
        assert_eq!(second_err.code(), tonic::Code::ResourceExhausted);
        assert!(body.frame().await.is_none());
    }
}


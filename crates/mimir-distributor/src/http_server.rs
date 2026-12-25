//! Distributor HTTP handler wiring.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/http_server.go.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, Request};
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router;
use http_body_util::BodyExt as _;
use mimir_common::errors::ErrorWithStatus;
use mimir_proto::cortexpb::{
    Exemplar, LabelPair, MetricMetadata, TimeSeries, WriteRequest, WriteResponse,
};
use mimir_proto::zerocopy::{DecodeOptions, WriteRequestScratch};

use crate::borrowed_kafka_push::{BorrowedFastPath, PreparedPush};
use crate::distributor::{Distributor, RequestState};
use crate::errors::DistributorMaxWriteMessageSizeError;
use crate::push::{PushLimits, PushMetrics, RetryConfig};

pub const DEFAULT_MAX_REQUEST_SIZE: usize = 100 * 1024 * 1024;

#[derive(Clone)]
pub struct HttpPushHandler {
    pub distributor: Arc<Distributor>,
    pub metrics: Arc<PushMetrics>,
    pub retry: RetryConfig,
    pub max_request_size: usize,
    pub allow_skip_label_name_validation: bool,
    pub allow_skip_label_count_validation: bool,
}

enum PushBody {
    Stream(Body),
    Bytes(bytes::Bytes),
}

impl HttpPushHandler {
    pub async fn push(&self, req: Request<Body>) -> Response {
        let (parts, body) = req.into_parts();
        let shared = parts
            .extensions
            .get::<crate::distributor::SharedRequestState>()
            .cloned();
        self.push_source(&parts.headers, PushBody::Stream(body), shared)
            .await
    }

    /// Like [`Self::push`], for a body the caller already read (at most `max_request_size + 1` bytes).
    pub async fn push_body(&self, headers: &HeaderMap, body: bytes::Bytes) -> Response {
        self.push_source(headers, PushBody::Bytes(body), None).await
    }

    /// Like [`Self::push_body`], preserving request state installed by the gRPC
    /// inflight method limiter before the HTTP bridge dispatched the request.
    pub async fn push_body_with_state(
        &self,
        headers: &HeaderMap,
        body: bytes::Bytes,
        shared: Option<crate::distributor::SharedRequestState>,
    ) -> Response {
        self.push_source(headers, PushBody::Bytes(body), shared)
            .await
    }

    async fn push_source(
        &self,
        headers: &HeaderMap,
        body: PushBody,
        shared: Option<crate::distributor::SharedRequestState>,
    ) -> Response {
        // Go writes a 400 for a malformed Content-Type but does not return: it
        // pushes the body as RW1 and appends any later error to the same body.
        let (is_rw2, content_type_error) = match is_remote_write_2(headers) {
            Ok(is_rw2) => (is_rw2, None),
            Err(err) => (false, Some(err)),
        };
        let response = self.push_parsed(headers, body, is_rw2, shared).await;
        let Some(message) = content_type_error else {
            return response;
        };
        let later_body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap_or_default();
        let mut first = crate::push::go_http_error(400, &message);
        first.body_mut().extend_from_slice(&later_body);
        first.map(Body::from)
    }

    async fn push_parsed(
        &self,
        headers: &HeaderMap,
        body: PushBody,
        is_rw2: bool,
        shared: Option<crate::distributor::SharedRequestState>,
    ) -> Response {
        // Go always reports the written counts for RW2, so every pre-admission
        // rejection (size, Snappy, protobuf, in-flight) carries explicit zeros.
        let rejected = |mut response: Response| {
            if is_rw2 {
                add_write_response_stats(&mut response, &Default::default());
            }
            response
        };
        let content_length = headers
            .get(axum::http::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<usize>().ok());
        if let Some(content_length) = content_length {
            if content_length > self.max_request_size {
                return rejected(go_http_error(
                    400,
                    &DistributorMaxWriteMessageSizeError {
                        compressed: content_length,
                        actual: 0,
                        limit: self.max_request_size,
                    }
                    .to_string(),
                ));
            }
        }
        let body = match body {
            PushBody::Bytes(body) => body,
            PushBody::Stream(body) => {
                match read_limited(body, self.max_request_size.saturating_add(1)).await {
                    Ok(body) => body,
                    Err(err) => return rejected(go_http_error(400, &format!("read body: {err}"))),
                }
            }
        };
        let user_id =
            mimir_common::tenant::extract_org_id_from_http_headers(headers).unwrap_or_default();
        let compressed_size = content_length.map(|n| n as i64).unwrap_or(-1);
        let shared_state = shared.unwrap_or_else(|| {
            crate::distributor::SharedRequestState::new(RequestState::default())
        });
        let (result, state) = if self.distributor.can_use_borrowed_kafka_fast_path()
            || self.distributor.can_use_borrowed_classic_fast_path()
        {
            match self.borrowed_fast_step(
                headers,
                &body,
                compressed_size,
                is_rw2,
                &user_id,
                &shared_state,
            ) {
                FastStep::Rejected(response) => return rejected(*response),
                FastStep::Early(result, state) => (result, state),
                FastStep::Prepared(prepared, mut state) => {
                    let result = self
                        .distributor
                        .finish_borrowed_kafka_push(prepared, &mut state)
                        .await;
                    (result, state)
                }
                FastStep::PreparedClassic(prepared, mut state) => {
                    let result = self
                        .distributor
                        .finish_borrowed_classic_push(prepared, &mut state)
                        .await;
                    (result, state)
                }
                FastStep::Fallback(write_request, _initial_state) => {
                    let result = self
                        .distributor
                        .push_with_state_shared(&user_id, write_request, shared_state.clone())
                        .await;
                    (result, shared_state.lock().clone())
                }
            }
        } else {
            let capture_raw = !is_rw2 && self.distributor.timeseries_unmarshal_caching_enabled();
            let (mut write_request, raw_timeseries, uncompressed_size) =
                match decode_body_with_size_and_raw(
                    is_rw2,
                    capture_raw,
                    &body,
                    self.max_request_size,
                ) {
                    Ok(decoded) => decoded,
                    Err(response) => return rejected(*response),
                };
            self.metrics.observe_request_body_size(
                &user_id,
                "push",
                uncompressed_size as i64,
                compressed_size,
            );
            let skip_label_name =
                self.effective_skip_label_name(headers, write_request.skip_label_validation);
            let skip_label_count =
                self.effective_skip_label_count(headers, write_request.skip_label_count_validation);
            write_request.skip_label_validation = skip_label_name;
            write_request.skip_label_count_validation = skip_label_count;
            {
                let mut guard = shared_state.lock();
                guard.unmarshal_from_rw2 = is_rw2;
                guard.uncompressed_body_size = uncompressed_size;
                guard.raw_timeseries = raw_timeseries;
            }
            let result = self
                .distributor
                .push_with_state_shared(&user_id, write_request, shared_state.clone())
                .await;
            (result, shared_state.lock().clone())
        };
        self.build_response(headers, is_rw2, result, state)
    }

    fn effective_skip_label_name(&self, headers: &HeaderMap, requested: bool) -> bool {
        self.allow_skip_label_name_validation
            && requested
            && header_str(headers, crate::push::SKIP_LABEL_NAME_VALIDATION_HEADER) == Some("true")
    }

    fn effective_skip_label_count(&self, headers: &HeaderMap, requested: bool) -> bool {
        self.allow_skip_label_count_validation
            && requested
            && header_str(headers, crate::push::SKIP_LABEL_COUNT_VALIDATION_HEADER) == Some("true")
    }

    /// Decompresses, decodes and (when eligible) fully prepares the push in thread-local buffers.
    /// Every thread-local borrow ends before this returns, so callers may await afterwards.
    fn borrowed_fast_step(
        &self,
        headers: &HeaderMap,
        body: &[u8],
        compressed_size: i64,
        is_rw2: bool,
        user_id: &str,
        shared: &crate::distributor::SharedRequestState,
    ) -> FastStep {
        SNAPPY_DECODE_BUF.with(|buf_cell| {
            DECODE_SCRATCH.with(|scratch_cell| {
                let mut buf = buf_cell.borrow_mut();
                let mut scratch = scratch_cell.borrow_mut();
                let step = match crate::push::decompress_snappy_into(
                    body,
                    self.max_request_size,
                    &mut buf,
                ) {
                    Err(err) => FastStep::Rejected(bad_request(err.to_string())),
                    Ok(()) => {
                        let opts = if is_rw2 {
                            DecodeOptions::rw2()
                        } else {
                            DecodeOptions::classic()
                        };
                        match mimir_proto::zerocopy::decode_write_request(&buf, opts, &mut scratch)
                        {
                            Err(err) => FastStep::Rejected(bad_request(err.to_string())),
                            Ok(mut borrowed) => {
                                let uncompressed_size = buf.len();
                                self.metrics.observe_request_body_size(
                                    user_id,
                                    "push",
                                    uncompressed_size as i64,
                                    compressed_size,
                                );
                                borrowed.skip_label_validation = self.effective_skip_label_name(
                                    headers,
                                    borrowed.skip_label_validation,
                                );
                                borrowed.skip_label_count_validation = self
                                    .effective_skip_label_count(
                                        headers,
                                        borrowed.skip_label_count_validation,
                                    );
                                let mut state = shared.lock().clone();
                                state.unmarshal_from_rw2 = is_rw2;
                                state.uncompressed_body_size = uncompressed_size;
                                let fast = if self.distributor.can_use_borrowed_kafka_fast_path() {
                                    self.distributor.prepare_borrowed_kafka_push(
                                        user_id, &borrowed, is_rw2, &mut state,
                                    )
                                } else {
                                    self.distributor.prepare_borrowed_classic_push(
                                        user_id, &borrowed, is_rw2, &mut state,
                                    )
                                };
                                match fast {
                                    BorrowedFastPath::Prepared(prepared) => {
                                        FastStep::Prepared(prepared, state)
                                    }
                                    BorrowedFastPath::PreparedClassic(prepared) => {
                                        FastStep::PreparedClassic(prepared, state)
                                    }
                                    BorrowedFastPath::EarlyReturn(result) => {
                                        FastStep::Early(result, state)
                                    }
                                    BorrowedFastPath::Fallback => {
                                        let backing = bytes::Bytes::copy_from_slice(&buf);
                                        let capture_raw = !is_rw2
                                            && self
                                                .distributor
                                                .timeseries_unmarshal_caching_enabled();
                                        let (write_request, raw_timeseries) =
                                            to_owned_write_request_with_raw(
                                                &backing,
                                                &borrowed,
                                                capture_raw,
                                            );
                                        state.raw_timeseries = raw_timeseries;
                                        FastStep::Fallback(write_request, state)
                                    }
                                }
                            }
                        }
                    }
                };
                scratch.clear_or_shrink(MAX_RETAINED_SCRATCH_BYTES);
                if buf.capacity() > MAX_RETAINED_SCRATCH_BYTES {
                    *buf = Vec::new();
                }
                match &step {
                    FastStep::Early(_, state)
                    | FastStep::Prepared(_, state)
                    | FastStep::PreparedClassic(_, state)
                    | FastStep::Fallback(_, state) => {
                        *shared.lock() = state.clone();
                    }
                    FastStep::Rejected(_) => {}
                }
                step
            })
        })
    }

    fn build_response(
        &self,
        headers: &HeaderMap,
        is_rw2: bool,
        result: Result<WriteResponse, ErrorWithStatus>,
        state: RequestState,
    ) -> Response {
        let mut response = match &result {
            Ok(_) => Response::new(Body::empty()),
            Err(err) => {
                if mimir_common::errors::error_has_context_error(
                    err,
                    mimir_common::errors::ContextError::Canceled,
                ) {
                    return go_http_error(
                        crate::push::STATUS_CLIENT_CLOSED_REQUEST,
                        &err.to_string(),
                    );
                }
                go_http_error(
                    crate::push::to_http_status(err),
                    &crate::push::valid_utf8_message(&err.to_string()),
                )
            }
        };
        // RW2 reports the samples/histograms/exemplars received in the
        // request once it passes admission, regardless of whether the push
        // succeeds. Decode failures and pre-admission rejections stay at zero.
        if is_rw2 {
            add_write_response_stats(
                &mut response,
                &state.write_response_stats.unwrap_or_default(),
            );
        }
        match result {
            Ok(_) => {
                crate::push::add_success_headers(response.headers_mut(), state.artificial_delay);
            }
            Err(err) => {
                crate::push::add_error_headers(
                    response.headers_mut(),
                    &err,
                    header_str(headers, "retry-attempt"),
                    crate::push::to_http_status(&err),
                    &self.retry,
                );
            }
        }
        response
    }
}

enum FastStep {
    Rejected(Box<Response>),
    Early(Result<WriteResponse, ErrorWithStatus>, RequestState),
    Prepared(PreparedPush, RequestState),
    PreparedClassic(
        crate::borrowed_classic_push::PreparedClassicPush,
        RequestState,
    ),
    Fallback(WriteRequest, RequestState),
}

/// Go `http.Error`: plain-text body terminated by a newline plus nosniff.
fn go_http_error(status: u16, message: &str) -> Response {
    crate::push::go_http_error(status, message).map(Body::from)
}

/// Reads at most `limit` bytes, like Go's `io.LimitReader(body, maxSize+1)`.
async fn read_limited(body: Body, limit: usize) -> Result<bytes::Bytes, axum::Error> {
    let mut body = body;
    let mut out = bytes::BytesMut::new();
    while out.len() < limit {
        let Some(frame) = body.frame().await else {
            break;
        };
        if let Ok(data) = frame?.into_data() {
            let take = data.len().min(limit - out.len());
            out.extend_from_slice(&data[..take]);
        }
    }
    Ok(out.freeze())
}

/// Go `addWriteResponseStats`.
fn add_write_response_stats(response: &mut Response, stats: &crate::push::WriteResponseStats) {
    for (name, value) in [
        (crate::push::RW20_WRITTEN_SAMPLES_HEADER, stats.samples),
        (
            crate::push::RW20_WRITTEN_HISTOGRAMS_HEADER,
            stats.histograms,
        ),
        (crate::push::RW20_WRITTEN_EXEMPLARS_HEADER, stats.exemplars),
    ] {
        if let Ok(value) = value.to_string().parse() {
            response
                .headers_mut()
                .insert(axum::http::HeaderName::from_static(name), value);
        }
    }
}

fn bad_request(message: impl Into<String>) -> Box<Response> {
    Box::new(go_http_error(400, &message.into()))
}

pub type DecodeWriteRequestResult = Result<WriteRequest, Box<Response>>;

pub fn is_remote_write_2(headers: &HeaderMap) -> Result<bool, String> {
    crate::push::is_remote_write_2(headers)
}

thread_local! {
    static DECODE_SCRATCH: std::cell::RefCell<WriteRequestScratch> =
        std::cell::RefCell::new(WriteRequestScratch::new());
    static SNAPPY_DECODE_BUF: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Cap on the decode buffers a worker thread keeps between requests, so one huge or dense request
/// does not pin its buffers for the life of the thread. Applied to allocated capacity, not body size.
const MAX_RETAINED_SCRATCH_BYTES: usize = 4 * 1024 * 1024;

fn slice_from_backing(backing: &bytes::Bytes, slice: &[u8]) -> bytes::Bytes {
    if slice.is_empty() {
        return bytes::Bytes::new();
    }
    let start = backing.as_ptr() as usize;
    let end = start + backing.len();
    let ptr = slice.as_ptr() as usize;
    if ptr >= start && ptr + slice.len() <= end {
        backing.slice_ref(slice)
    } else {
        bytes::Bytes::copy_from_slice(slice)
    }
}

fn label_pairs_from_backing<'l>(
    backing: &bytes::Bytes,
    labels: impl ExactSizeIterator<Item = mimir_proto::zerocopy::BorrowedLabel<'l>>,
) -> Vec<LabelPair> {
    labels
        .map(|l| LabelPair {
            name: slice_from_backing(backing, l.name),
            value: slice_from_backing(backing, l.value),
        })
        .collect()
}

fn to_owned_write_request_with_raw(
    backing: &bytes::Bytes,
    borrowed: &mimir_proto::zerocopy::BorrowedWriteRequest<'_, '_>,
    capture_raw: bool,
) -> (WriteRequest, Vec<Option<bytes::Bytes>>) {
    let mut timeseries = Vec::with_capacity(borrowed.timeseries_len());
    let mut raw_timeseries = if capture_raw {
        Vec::with_capacity(borrowed.timeseries_len())
    } else {
        Vec::new()
    };
    for ts in borrowed.timeseries() {
        if capture_raw {
            raw_timeseries.push(ts.raw_bytes().map(|raw| slice_from_backing(backing, raw)));
        }
        timeseries.push(TimeSeries {
            labels: label_pairs_from_backing(backing, ts.labels()),
            samples: ts.samples().to_vec(),
            exemplars: ts
                .exemplars()
                .map(|e| Exemplar {
                    labels: label_pairs_from_backing(backing, e.labels()),
                    value: e.value(),
                    timestamp_ms: e.timestamp_ms(),
                })
                .collect(),
            histograms: ts.histograms().map(|h| h.to_owned_histogram()).collect(),
            created_timestamp: ts.created_timestamp(),
        });
    }
    let metadata = borrowed
        .metadata()
        .map(|m| MetricMetadata {
            r#type: m.metric_type,
            metric_family_name: m.metric_family_name.to_owned(),
            help: m.help.to_owned(),
            unit: m.unit.to_owned(),
        })
        .collect();
    let req = WriteRequest {
        timeseries,
        source: borrowed.source,
        metadata,
        symbols_rw2: Vec::new(),
        timeseries_rw2: Vec::new(),
        skip_label_validation: borrowed.skip_label_validation,
        skip_label_count_validation: borrowed.skip_label_count_validation,
    };
    (req, raw_timeseries)
}

fn decode_body(is_rw2: bool, body: &[u8], max_request_size: usize) -> DecodeWriteRequestResult {
    decode_body_with_size_and_raw(
        is_rw2,
        !is_rw2 && mimir_proto::timeseries::is_timeseries_unmarshal_caching_enabled(),
        body,
        max_request_size,
    )
    .map(|(req, _, _)| req)
}

type DecodedBodyWithRaw = (WriteRequest, Vec<Option<bytes::Bytes>>, usize);

fn decode_body_with_size_and_raw(
    is_rw2: bool,
    capture_raw: bool,
    body: &[u8],
    max_request_size: usize,
) -> Result<DecodedBodyWithRaw, Box<Response>> {
    let decompressed = crate::push::decompress_snappy_from_buffer(body, max_request_size)
        .map_err(|err| bad_request(err.to_string()))?;
    let uncompressed_size = decompressed.len();
    let decompressed = bytes::Bytes::from(decompressed);
    let opts = if is_rw2 {
        DecodeOptions::rw2()
    } else {
        DecodeOptions::classic()
    };
    DECODE_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        let result =
            decode_write_request_borrowed_with_raw(&decompressed, opts, capture_raw, &mut scratch)
                .map(|(req, raw)| (req, raw, uncompressed_size))
                .map_err(|err| bad_request(err.to_string()));
        scratch.clear_or_shrink(MAX_RETAINED_SCRATCH_BYTES);
        result
    })
}

fn decode_write_request_borrowed_with_raw(
    decompressed: &bytes::Bytes,
    opts: DecodeOptions<'_>,
    capture_raw: bool,
    scratch: &mut WriteRequestScratch,
) -> Result<(WriteRequest, Vec<Option<bytes::Bytes>>), mimir_proto::zerocopy::DecodeError> {
    let borrowed = mimir_proto::zerocopy::decode_write_request(decompressed, opts, scratch)?;
    Ok(to_owned_write_request_with_raw(
        decompressed,
        &borrowed,
        capture_raw,
    ))
}

pub fn decode_write_request(headers: &HeaderMap, body: &[u8]) -> DecodeWriteRequestResult {
    decode_write_request_with_limit(headers, body, DEFAULT_MAX_REQUEST_SIZE)
}

pub fn decode_write_request_with_limit(
    headers: &HeaderMap,
    body: &[u8],
    max_request_size: usize,
) -> DecodeWriteRequestResult {
    let is_rw2 = is_remote_write_2(headers).map_err(bad_request)?;
    if body.len() > max_request_size {
        return Err(bad_request(
            DistributorMaxWriteMessageSizeError {
                compressed: body.len(),
                actual: 0,
                limit: max_request_size,
            }
            .to_string(),
        ));
    }
    decode_body(is_rw2, body, max_request_size)
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

pub fn router(handler: HttpPushHandler) -> Router {
    Router::new()
        .route(
            "/api/v1/push",
            post(
                move |State(handler): State<HttpPushHandler>, request: Request<Body>| {
                    let handler = handler.clone();
                    async move { handler.push(request).await }
                },
            ),
        )
        .route("/distributor/health", get(|| async { "healthy" }))
        .layer(DefaultBodyLimit::disable())
        .with_state(handler)
}

pub async fn handle_push(distributor: &Distributor, request: WriteRequest) -> Result<(), String> {
    distributor
        .push_request("", request)
        .await
        .map(|_| ())
        .map_err(|err| err.to_string())
}

pub fn push_limits(limits: &dyn PushLimits, tenant: &str) -> i64 {
    limits.max_global_exemplars_per_user(tenant)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mimir_proto::cortexpb::Histogram;
    use mimir_proto::timeseries::PreallocWriteRequest;
    use prost::Message;

    fn sample_request() -> WriteRequest {
        WriteRequest {
            timeseries: vec![
                TimeSeries {
                    labels: vec![
                        LabelPair::from_strs("__name__", "up"),
                        LabelPair::from_strs("job", "api"),
                        LabelPair::from_strs("empty", ""),
                    ],
                    samples: vec![mimir_proto::cortexpb::Sample {
                        timestamp_ms: 5,
                        value: 1.5,
                    }],
                    exemplars: vec![Exemplar {
                        labels: vec![LabelPair::from_strs("trace_id", "abc")],
                        value: 2.0,
                        timestamp_ms: 6,
                    }],
                    histograms: vec![Histogram {
                        sum: 3.0,
                        timestamp: 7,
                        schema: 2,
                        ..Default::default()
                    }],
                    created_timestamp: 9,
                },
                TimeSeries {
                    labels: vec![LabelPair::from_strs("a", "b")],
                    ..Default::default()
                },
            ],
            metadata: vec![MetricMetadata {
                r#type: 1,
                metric_family_name: "up".into(),
                help: "h".into(),
                unit: "u".into(),
            }],
            source: 1,
            skip_label_validation: true,
            skip_label_count_validation: true,
            ..Default::default()
        }
    }

    fn compress(raw: &[u8]) -> Vec<u8> {
        snap::raw::Encoder::new().compress_vec(raw).unwrap()
    }

    fn reference(is_rw2: bool, raw: &[u8]) -> WriteRequest {
        let mut req = PreallocWriteRequest {
            unmarshal_from_rw2: is_rw2,
            ..Default::default()
        };
        req.unmarshal(raw).unwrap();
        req.write_request
    }

    #[test]
    fn zero_copy_decode_matches_prealloc_rw1() {
        let raw = sample_request().encode_to_vec();
        let got = decode_body(false, &compress(&raw), DEFAULT_MAX_REQUEST_SIZE).unwrap();
        assert_eq!(got, reference(false, &raw));
    }

    #[test]
    fn zero_copy_decode_matches_prealloc_rw2() {
        let mut raw = Vec::new();
        mimir_proto::zerocopy::encode_write_request_rw2_bytes(&sample_request(), 0, None, &mut raw)
            .unwrap();
        let got = decode_body(true, &compress(&raw), DEFAULT_MAX_REQUEST_SIZE).unwrap();
        assert_eq!(got, reference(true, &raw));
    }

    #[test]
    fn decode_errors_match() {
        let raw = [0x0a, 0xff, 0xff];
        let err = decode_body(false, &compress(&raw), DEFAULT_MAX_REQUEST_SIZE).unwrap_err();
        let mut req = PreallocWriteRequest::default();
        let want = req.unmarshal(&raw).unwrap_err().to_string();
        let body =
            futures::executor::block_on(axum::body::to_bytes(err.into_body(), usize::MAX)).unwrap();
        assert!(String::from_utf8_lossy(&body).contains(&want));
    }

    #[test]
    fn dense_decode_scratch_is_not_retained_above_cap() {
        let mut req = WriteRequest::default();
        for i in 0..200_000 {
            req.timeseries.push(TimeSeries {
                labels: vec![
                    LabelPair::from_strs("__name__", "dense"),
                    LabelPair::from_strs("i", i.to_string()),
                ],
                samples: vec![mimir_proto::cortexpb::Sample {
                    timestamp_ms: 1,
                    value: 1.0,
                }],
                ..Default::default()
            });
        }
        let raw = req.encode_to_vec();
        let mut scratch = WriteRequestScratch::new();
        {
            let opts = DecodeOptions::classic();
            let _ = mimir_proto::zerocopy::decode_write_request(&raw, opts, &mut scratch).unwrap();
        }
        assert!(scratch.allocated_bytes() > MAX_RETAINED_SCRATCH_BYTES);
        scratch.clear_or_shrink(MAX_RETAINED_SCRATCH_BYTES);
        assert!(scratch.allocated_bytes() <= MAX_RETAINED_SCRATCH_BYTES);

        let small = sample_request().encode_to_vec();
        {
            let opts = DecodeOptions::classic();
            let _ =
                mimir_proto::zerocopy::decode_write_request(&small, opts, &mut scratch).unwrap();
        }
        scratch.clear_or_shrink(MAX_RETAINED_SCRATCH_BYTES);
        assert!(scratch.allocated_bytes() <= MAX_RETAINED_SCRATCH_BYTES);

        let compressed = compress(&raw);
        decode_body(false, &compressed, DEFAULT_MAX_REQUEST_SIZE).unwrap();
        DECODE_SCRATCH.with(|cell| {
            assert!(cell.borrow().allocated_bytes() <= MAX_RETAINED_SCRATCH_BYTES);
        });
    }

    #[test]
    fn slice_from_backing_handles_foreign_and_empty() {
        let backing = bytes::Bytes::from_static(b"hello world");
        assert!(slice_from_backing(&backing, &backing[..0]).is_empty());
        let inner = slice_from_backing(&backing, &backing[6..]);
        assert_eq!(inner.as_ptr(), backing[6..].as_ptr());
        assert_eq!(slice_from_backing(&backing, b"other").as_ref(), b"other");
    }
}

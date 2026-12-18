//! Active native histogram metrics sharding middleware.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/shard_active_native_histogram_metrics.go.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::limits::Limits;
use super::roundtrip::{APIError, APIErrorType, Context, MiddlewareError, RoundTripper};
use super::shard_by_series_base::{
    dispatch_sharded_requests, ShardBySeriesBase, ShardStats, SHARD_COUNT_TOO_LOW,
};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ActiveMetricWithBucketCount {
    #[serde(default)]
    pub metric: String,
    #[serde(default)]
    pub series_count: u64,
    #[serde(default)]
    pub bucket_count: u64,
    #[serde(default)]
    pub avg_bucket_count: f64,
    #[serde(default)]
    pub min_bucket_count: u64,
    #[serde(default)]
    pub max_bucket_count: u64,
}

impl ActiveMetricWithBucketCount {
    pub fn update_average(&mut self) {
        self.avg_bucket_count = self.bucket_count as f64 / self.series_count as f64;
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ActiveNativeHistogramMetricsResponse {
    #[serde(default)]
    pub data: Option<Vec<ActiveMetricWithBucketCount>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

pub struct ShardActiveNativeHistogramMetricsMiddleware {
    pub base: ShardBySeriesBase,
}

impl ShardActiveNativeHistogramMetricsMiddleware {
    pub fn new(
        upstream: Arc<dyn RoundTripper>,
        max_concurrency: usize,
        limits: Arc<dyn Limits>,
    ) -> Self {
        Self {
            base: ShardBySeriesBase {
                upstream,
                limits,
                max_concurrency,
                request_framed_responses: false,
            },
        }
    }

    pub fn round_trip(
        &self,
        ctx: &Context,
        req: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        let Some(reqs) = self.base.sharded_requests(ctx, req)? else {
            return self.base.upstream.round_trip(req);
        };
        let encoding = req
            .headers()
            .get("Accept-Encoding")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        self.merge_responses_with_context(ctx, reqs, &encoding)
    }

    pub fn merge_responses(
        &self,
        reqs: Vec<http::Request<Vec<u8>>>,
        encoding: &str,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        self.merge_responses_with_context(&Context::background(), reqs, encoding)
    }

    pub fn merge_responses_with_context(
        &self,
        ctx: &Context,
        reqs: Vec<http::Request<Vec<u8>>>,
        encoding: &str,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        let mut merged: BTreeMap<String, ActiveMetricWithBucketCount> = BTreeMap::new();
        let mut error = String::new();
        struct StopOnDrop(Arc<AtomicBool>);
        impl Drop for StopOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let stop = StopOnDrop(Arc::new(AtomicBool::new(false)));
        let results = dispatch_sharded_requests(
            self.base.upstream.clone(),
            reqs,
            self.base.max_concurrency,
            stop.0.clone(),
            |upstream, req| {
                let stats = ShardStats::start(req);
                (stats, upstream.round_trip(req))
            },
        );
        loop {
            if let Some(cause) = ctx.cancel_cause() {
                error = format!(
                    "error merging partial responses: aborted streaming because context was cancelled: {cause}"
                );
                break;
            }
            let Ok((stats, response)) = results.recv() else {
                break;
            };
            let response = response?;
            if response.status() == http::StatusCode::PAYLOAD_TOO_LARGE {
                return Err(APIError::new(
                    APIErrorType::TooLargeEntry,
                    format!("{SHARD_COUNT_TOO_LOW}: try increasing the requested shard count"),
                )
                .into());
            }
            if response.status() != http::StatusCode::OK {
                return Err(MiddlewareError::internal(format!(
                    "received unexpected response from upstream: status {}, body: {}",
                    response.status().as_u16(),
                    String::from_utf8_lossy(response.body())
                )));
            }
            match decode_partial(response.body()) {
                Ok(items) => {
                    stats.merge();
                    for item in items {
                        if item.metric.is_empty() {
                            continue;
                        }
                        let entry = merged.entry(item.metric.clone()).or_insert_with(|| {
                            ActiveMetricWithBucketCount {
                                metric: item.metric.clone(),
                                min_bucket_count: item.min_bucket_count,
                                ..Default::default()
                            }
                        });
                        entry.series_count += item.series_count;
                        entry.bucket_count += item.bucket_count;
                        entry.min_bucket_count = entry.min_bucket_count.min(item.min_bucket_count);
                        entry.max_bucket_count = entry.max_bucket_count.max(item.max_bucket_count);
                    }
                }
                Err(err) => error = format!("error merging partial responses: {err}"),
            }
        }
        let mut response = ActiveNativeHistogramMetricsResponse::default();
        let mut status = http::StatusCode::OK;
        let mut body = Vec::new();
        if error.is_empty() {
            if !merged.is_empty() {
                for item in merged.values_mut() {
                    item.update_average();
                }
                response.data = Some(merged.into_values().collect());
            }
            if let Some(error) = non_finite_average_error(&response) {
                // Go's jsoniter.Marshal fails on NaN/Inf and the middleware
                // replaces the whole body with a raw error envelope.
                status = http::StatusCode::INTERNAL_SERVER_ERROR;
                body = format!("{{\"status\":\"error\",\"error\":\"{error}\"}}").into_bytes();
            } else {
                marshal_response(&mut body, &response)?;
            }
        } else {
            response.status = "error".to_string();
            response.error = error;
            status = http::StatusCode::INTERNAL_SERVER_ERROR;
            marshal_response(&mut body, &response)?;
        }
        let mut builder = http::Response::builder()
            .status(status)
            .header("Content-Type", "application/json");
        if encoding == "snappy" {
            builder = builder.header("Content-Encoding", "snappy");
            body = snap::raw::Encoder::new()
                .compress_vec(&body)
                .map_err(|err| MiddlewareError::internal(err.to_string()))?;
        }
        builder
            .body(body)
            .map_err(|err| MiddlewareError::internal(err.to_string()))
    }
}

/// Returns the exact error jsoniter produces when it fails to marshal a
/// non-finite average. Encoding continues after the failure, so every later
/// field and container wraps the error again; a later non-finite average
/// overwrites the error and starts a new wrapping chain.
fn non_finite_average_error(response: &ActiveNativeHistogramMetricsResponse) -> Option<String> {
    let data = response.data.as_ref()?;
    let mut error: Option<String> = None;
    for item in data {
        // Every field encoder wraps an existing non-nil stream.Error with its
        // own name, even after a failed write (jsoniter reflect_struct_encoder
        // and reflect_slice). WriteFloat64 overwrites the error, so a later
        // non-finite average starts a fresh chain.
        for field in ["Metric", "SeriesCount", "BucketCount"] {
            error = error.map(|err| format!("{field}: {err}"));
        }
        if item.avg_bucket_count.is_nan() {
            error = Some("AvgBucketCount: unsupported value: NaN".to_string());
        } else if item.avg_bucket_count == f64::INFINITY {
            error = Some("AvgBucketCount: unsupported value: +Inf".to_string());
        } else if item.avg_bucket_count == f64::NEG_INFINITY {
            error = Some("AvgBucketCount: unsupported value: -Inf".to_string());
        } else {
            error = error.map(|err| format!("AvgBucketCount: {err}"));
        }
        for field in ["MinBucketCount", "MaxBucketCount"] {
            error = error.map(|err| format!("{field}: {err}"));
        }
        error = error.map(|err| format!("cardinality.ActiveMetricWithBucketCount.{err}"));
    }
    error = error.map(|err| format!("[]cardinality.ActiveMetricWithBucketCount: {err}"));
    error = error.map(|err| format!("Data: {err}"));
    error.map(|err| format!("cardinality.ActiveNativeHistogramMetricsResponse.{err}"))
}

/// jsoniter ConfigDefault.Marshal for the merged response. Field order and
/// formatting follow the Go struct, including jsoniter's non-lossy float
/// encoding and HTML-safe string escaping.
fn marshal_response(
    out: &mut Vec<u8>,
    response: &ActiveNativeHistogramMetricsResponse,
) -> Result<(), MiddlewareError> {
    out.push(b'{');
    let mut wrote_field = true;
    out.extend_from_slice(b"\"data\":");
    match &response.data {
        Some(items) => {
            out.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                marshal_item(out, item)?;
            }
            out.push(b']');
        }
        None => out.extend_from_slice(b"null"),
    }
    if !response.status.is_empty() {
        if wrote_field {
            out.push(b',');
        }
        wrote_field = true;
        out.extend_from_slice(b"\"status\":");
        write_jsoniter_string(out, &response.status);
    }
    if !response.error.is_empty() {
        if wrote_field {
            out.push(b',');
        }
        out.extend_from_slice(b"\"error\":");
        write_jsoniter_string(out, &response.error);
    }
    out.push(b'}');
    Ok(())
}

fn marshal_item(
    out: &mut Vec<u8>,
    item: &ActiveMetricWithBucketCount,
) -> Result<(), MiddlewareError> {
    out.extend_from_slice(b"{\"metric\":");
    write_jsoniter_string(out, &item.metric);
    out.extend_from_slice(b",\"series_count\":");
    out.extend_from_slice(item.series_count.to_string().as_bytes());
    out.extend_from_slice(b",\"bucket_count\":");
    out.extend_from_slice(item.bucket_count.to_string().as_bytes());
    out.extend_from_slice(b",\"avg_bucket_count\":");
    if let Some(value) = jsoniter_float(item.avg_bucket_count) {
        out.extend_from_slice(value.as_bytes());
    } else {
        return Err(MiddlewareError::internal("unsupported float"));
    }
    out.extend_from_slice(b",\"min_bucket_count\":");
    out.extend_from_slice(item.min_bucket_count.to_string().as_bytes());
    out.extend_from_slice(b",\"max_bucket_count\":");
    out.extend_from_slice(item.max_bucket_count.to_string().as_bytes());
    out.push(b'}');
    Ok(())
}

/// jsoniter ConfigDefault `WriteFloat64` uses `strconv.AppendFloat` with
/// `f` format, or `e` when |v| < 1e-6 or |v| >= 1e21. Unlike encoding/json,
/// it keeps the leading zero in negative exponents (`3.14159e-07`).
fn jsoniter_float(value: f64) -> Option<String> {
    let text = mimir_common::logging::go_format_float_json(value)?;
    let Some(e) = text.find('e') else {
        return Some(text);
    };
    let (mantissa, exponent) = text.split_at(e + 1);
    let Some(digits) = exponent.strip_prefix('-') else {
        return Some(text);
    };
    if digits.len() == 1 {
        return Some(format!("{mantissa}-0{digits}"));
    }
    Some(text)
}

/// jsoniter ConfigDefault string encoding (EscapeHTML=true): escapes quotes,
/// backslashes, control bytes, HTML-sensitive characters and U+2028/U+2029.
fn write_jsoniter_string(out: &mut Vec<u8>, value: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    let bytes = value.as_bytes();
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        let byte = bytes[i];
        let escape: &[u8] = match byte {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            b'<' => b"\\u003c",
            b'>' => b"\\u003e",
            b'&' => b"\\u0026",
            0x00..=0x1f => {
                out.extend_from_slice(&bytes[start..i]);
                out.extend_from_slice(&[
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[(byte >> 4) as usize],
                    HEX[(byte & 0xf) as usize],
                ]);
                i += 1;
                start = i;
                continue;
            }
            0x20..=0x7f => {
                i += 1;
                continue;
            }
            _ => {
                let ch = value[i..].chars().next().unwrap_or('\u{fffd}');
                let len = ch.len_utf8();
                match ch {
                    '\u{2028}' => {
                        out.extend_from_slice(&bytes[start..i]);
                        out.extend_from_slice(b"\\u2028");
                        i += len;
                        start = i;
                        continue;
                    }
                    '\u{2029}' => {
                        out.extend_from_slice(&bytes[start..i]);
                        out.extend_from_slice(b"\\u2029");
                        i += len;
                        start = i;
                        continue;
                    }
                    _ => {
                        i += len;
                        continue;
                    }
                }
            }
        };
        out.extend_from_slice(&bytes[start..i]);
        out.extend_from_slice(escape);
        i += 1;
        start = i;
    }
    out.extend_from_slice(&bytes[start..]);
    out.push(b'"');
}

fn decode_partial(body: &[u8]) -> Result<Vec<ActiveMetricWithBucketCount>, String> {
    let mut iter = JsonIter::new(body);
    let mut found_data = false;
    loop {
        if iter.failed() {
            break;
        }
        let field = iter.read_object();
        if iter.failed() {
            break;
        }
        if field == "error" {
            return Err(format!("error in partial response: {}", iter.read_string()));
        }
        if field == "data" {
            found_data = true;
            break;
        }
        iter.skip_any();
    }
    if !found_data {
        return Err(format!(
            "expected data field at top level, found {}",
            iter.current_buffer()
        ));
    }
    if iter.next_non_space() != Some(b'[') {
        return Err("expected data field to contain an array".to_string());
    }
    let mut items = Vec::new();
    while iter.read_array() {
        items.push(iter.read_value::<ActiveMetricWithBucketCount>()?);
    }
    if let Some(error) = iter.error {
        return Err(error);
    }
    Ok(items)
}

/// Minimal port of the jsoniter iterator behavior used by Go's
/// \`for it.Error == nil { field := it.ReadObject(); ... }\` loop in
/// shard_active_native_histogram_metrics.go. The 4 KiB buffer refills and the
/// head/tail state are reproduced so \`CurrentBuffer()\` matches jsoniter.
struct JsonIter<'a> {
    input: &'a [u8],
    pos: usize,
    buf_start: usize,
    buf: Vec<u8>,
    head: usize,
    tail: usize,
    error: Option<String>,
}

impl<'a> JsonIter<'a> {
    const BUF_SIZE: usize = 4096;

    fn new(input: &'a [u8]) -> Self {
        Self {
            input,
            pos: 0,
            buf_start: 0,
            buf: Vec::new(),
            head: 0,
            tail: 0,
            error: None,
        }
    }

    fn failed(&self) -> bool {
        self.error.is_some()
    }

    fn load_more(&mut self) -> bool {
        if self.pos >= self.input.len() {
            if self.error.is_none() {
                self.error = Some("EOF".to_string());
            }
            return false;
        }
        let start = self.pos;
        let end = (start + Self::BUF_SIZE).min(self.input.len());
        self.buf.clear();
        self.buf.extend_from_slice(&self.input[start..end]);
        self.pos = end;
        self.buf_start = start;
        self.head = 0;
        self.tail = self.buf.len();
        true
    }

    fn current_abs(&self) -> usize {
        self.buf_start + self.head
    }

    fn seek(&mut self, abs: usize) {
        if abs < self.buf_start || abs > self.pos {
            return;
        }
        while abs > self.buf_start + self.tail {
            if !self.load_more() {
                return;
            }
        }
        self.head = abs - self.buf_start;
    }

    fn next_token(&mut self) -> u8 {
        loop {
            let mut i = self.head;
            while i < self.tail {
                let c = self.buf[i];
                if !matches!(c, b' ' | b'\n' | b'\t' | b'\r') {
                    self.head = i + 1;
                    return c;
                }
                i += 1;
            }
            if !self.load_more() {
                return 0;
            }
        }
    }

    fn unread_byte(&mut self) {
        if self.error.is_none() {
            self.head = self.head.saturating_sub(1);
        }
    }

    fn skip_bytes(&mut self, count: usize) {
        self.seek(self.current_abs().saturating_add(count));
    }

    fn read_string(&mut self) -> String {
        let c = self.next_token();
        if c == b'n' {
            self.skip_bytes(3);
            return String::new();
        }
        if c != b'"' {
            self.error = Some("ReadString: expects \" or n".to_string());
            return String::new();
        }
        let start = self.current_abs();
        let mut i = start;
        while i < self.input.len() {
            match self.input[i] {
                b'"' => {
                    let raw = &self.input[start - 1..=i];
                    self.seek(i + 1);
                    return serde_json::from_slice(raw).unwrap_or_default();
                }
                b'\\' => i += 2,
                _ => i += 1,
            }
        }
        self.error = Some("ReadString: incomplete string".to_string());
        String::new()
    }

    fn read_object(&mut self) -> String {
        let c = self.next_token();
        match c {
            b'n' => {
                self.skip_bytes(3);
                String::new()
            }
            b'{' => {
                let c = self.next_token();
                if c == b'"' {
                    self.unread_byte();
                    let field = self.read_string();
                    let c = self.next_token();
                    if c != b':' {
                        self.error = Some("ReadObject: expect :".to_string());
                    }
                    field
                } else if c == b'}' {
                    String::new()
                } else {
                    self.error = Some("ReadObject: expect \" after {".to_string());
                    String::new()
                }
            }
            b',' => {
                let field = self.read_string();
                let c = self.next_token();
                if c != b':' {
                    self.error = Some("ReadObject: expect :".to_string());
                }
                field
            }
            b'}' => String::new(),
            0 => String::new(),
            _ => {
                self.error = Some("ReadObject: expect { or , or }".to_string());
                String::new()
            }
        }
    }

    fn next_non_space(&mut self) -> Option<u8> {
        let c = self.next_token();
        if c == 0 {
            None
        } else {
            self.unread_byte();
            Some(c)
        }
    }

    fn read_array(&mut self) -> bool {
        match self.next_token() {
            b'n' => {
                self.skip_bytes(3);
                false
            }
            b'[' => {
                let c = self.next_token();
                if c != b']' {
                    self.unread_byte();
                    true
                } else {
                    false
                }
            }
            b']' => false,
            b',' => true,
            _ => {
                self.error = Some("ReadArray: expect [ or , or ] or n".to_string());
                false
            }
        }
    }

    fn skip_any(&mut self) {
        match self.next_token() {
            b'"' => {
                self.unread_byte();
                let _ = self.read_string();
            }
            b'n' => self.skip_bytes(3),
            b't' => self.skip_bytes(3),
            b'f' => self.skip_bytes(4),
            b'{' => self.skip_object(),
            b'[' => self.skip_array(),
            0 => {}
            _ => {
                let mut i = self.current_abs();
                while i < self.input.len()
                    && !matches!(
                        self.input[i],
                        b' ' | b'\n' | b'\r' | b'\t' | b',' | b'}' | b']'
                    )
                {
                    i += 1;
                }
                self.seek(i);
            }
        }
    }

    fn skip_object(&mut self) {
        if self.next_token() == b'}' {
            return;
        }
        self.unread_byte();
        loop {
            let _ = self.read_string();
            if self.next_token() != b':' {
                return;
            }
            self.skip_any();
            match self.next_token() {
                b',' => {}
                b'}' => return,
                _ => return,
            }
        }
    }

    fn skip_array(&mut self) {
        if self.next_token() == b']' {
            return;
        }
        self.unread_byte();
        loop {
            self.skip_any();
            match self.next_token() {
                b',' => {}
                b']' => return,
                _ => return,
            }
        }
    }

    fn read_value<T: serde::de::DeserializeOwned>(&mut self) -> Result<T, String> {
        let start = self.current_abs();
        if start >= self.input.len() {
            return Err("EOF".to_string());
        }
        let mut stream =
            serde_json::Deserializer::from_slice(&self.input[start..]).into_iter::<T>();
        let value = match stream.next() {
            Some(Ok(value)) => value,
            Some(Err(err)) => return Err(err.to_string()),
            None => return Err("EOF".to_string()),
        };
        let consumed = stream.byte_offset();
        self.seek(start + consumed);
        Ok(value)
    }

    fn current_buffer(&self) -> String {
        let peek_start = self.head.saturating_sub(10);
        let around = String::from_utf8_lossy(&self.buf[peek_start..self.head.min(self.tail)]);
        let whole = String::from_utf8_lossy(&self.buf[..self.tail]);
        format!(
            "parsing #{} byte, around ...|{around}|..., whole buffer ...|{whole}|...",
            self.head
        )
    }
}

//! Ported from github.com/grafana/mimir/pkg/distributor/influxpush/parser.go
//!
//! The Influx line protocol scanner follows the vendored
//! github.com/influxdata/influxdb/v2/models implementation used by Mimir.

use std::io::{self, Read};

use flate2::read::MultiGzDecoder;
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::Sample;
use mimir_proto::timeseries::{global_timeseries_pool, PoolTimeSeries, PreallocTimeseries};
use thiserror::Error;

pub const INTERNAL_LABEL: &str = "__proxy_source__";
pub const INTERNAL_LABEL_VALUE: &str = "influx";
pub const METRIC_NAME_LABEL: &str = "__name__";
pub const ERR_READ_LIMIT_EXCEEDED: &str = "read limit exceeded";
pub const MAX_KEY_LENGTH: usize = 65535;

const MIN_NANO_TIME: i64 = i64::MIN + 2;
const MAX_NANO_TIME: i64 = i64::MAX - 1;

const TAG_KEY_STATE: i32 = 0;
const TAG_VALUE_STATE: i32 = 1;
const FIELDS_STATE: i32 = 2;
const INVALID_STATE: i32 = -1;

const RESERVED_TAG_KEYS: &[&[u8]] = &[b"\xff", b"\x00", b"_field", b"_measurement", b"time"];

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum InfluxError {
    #[error("precision supplied is not valid: {0}")]
    InvalidPrecision(String),
    #[error("gzip compression error: {0}")]
    Gzip(String),
    #[error("can't read body: {0}")]
    ReadBody(String),
    #[error("problem reading body: {0}")]
    CloseBody(String),
    #[error("can't parse points: {0}")]
    ParsePoints(String),
    #[error("can't get fields from point: {0}")]
    Fields(String),
    #[error("{0}")]
    Other(String),
    #[error("read limit exceeded")]
    ReadLimitExceeded,
}

impl InfluxError {
    pub fn is_read_limit_exceeded(&self) -> bool {
        match self {
            Self::ReadLimitExceeded => true,
            Self::CloseBody(message) | Self::ReadBody(message) | Self::Other(message) => {
                message == ERR_READ_LIMIT_EXCEEDED
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum FieldValue {
    Float(f64),
    Integer(i64),
    Unsigned(u64),
    Boolean(bool),
    String(String),
    Empty,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct InfluxTag {
    key: Vec<u8>,
    value: Vec<u8>,
}

#[derive(Debug, Clone)]
struct RawPoint {
    key: Vec<u8>,
    fields: Vec<u8>,
    timestamp_ns: i64,
}

struct LimitState {
    remaining: i64,
    exceeded: bool,
}

/// Reader used by the Influx parser. It mirrors the gzip wrapping and
/// NewLimitedReadCloser behavior from the Go implementation; the limit is
/// enforced when the reader is closed, after read_to_end reports EOF.
pub struct BatchReader {
    inner: Box<dyn Read>,
    limit: Option<LimitState>,
    closed: bool,
    error: Option<InfluxError>,
}

impl BatchReader {
    pub fn close(&mut self) -> Result<(), InfluxError> {
        if let Some(error) = self.error.take() {
            self.closed = true;
            return Err(error);
        }
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        if let Some(limit) = &self.limit {
            if limit.exceeded {
                return Err(InfluxError::ReadLimitExceeded);
            }
        }
        Ok(())
    }
}

impl Read for BatchReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.closed {
            return Ok(0);
        }
        let Some(limit) = &mut self.limit else {
            return self.inner.read(buf);
        };
        if limit.remaining <= 0 {
            limit.exceeded = true;
            return Ok(0);
        }
        let max = usize::try_from(limit.remaining).unwrap_or(usize::MAX);
        let read_len = buf.len().min(max);
        let n = self.inner.read(&mut buf[..read_len])?;
        limit.remaining -= n as i64;
        Ok(n)
    }
}

/// Wraps a body in gzip decompression when requested and applies the same
/// read-limit semantics as batchReadCloser in parser.go.
pub fn batch_read_closer<R: Read + 'static>(
    reader: R,
    encoding: &str,
    max_batch_size_bytes: i64,
) -> Result<BatchReader, InfluxError> {
    let mut inner: Box<dyn Read> = Box::new(reader);
    if encoding == "gzip" || encoding == "x-gzip" {
        let mut decoder = MultiGzDecoder::new(inner);
        let mut probe = [];
        decoder
            .read(&mut probe)
            .map_err(|err| InfluxError::Gzip(err.to_string()))?;
        inner = Box::new(decoder);
    }

    let limit = if max_batch_size_bytes > 0 {
        Some(LimitState {
            remaining: max_batch_size_bytes,
            exceeded: false,
        })
    } else {
        None
    };
    Ok(BatchReader {
        inner,
        limit,
        closed: false,
        error: None,
    })
}

/// Parse an Influx line protocol body.
///
/// precision is the precision query value; empty means ns.
/// content_encoding is the Content-Encoding header value.
/// Returns the converted series, the number of uncompressed body bytes read,
/// and the parse error, matching ParseInfluxLineReader.
pub fn parse_influx_line_reader<R: Read + 'static>(
    body: R,
    precision: &str,
    content_encoding: &str,
    max_size: usize,
) -> (Vec<PreallocTimeseries>, usize, Result<(), InfluxError>) {
    let precision = if precision.is_empty() {
        "ns"
    } else {
        precision
    };
    if !valid_precision(precision) {
        return (
            Vec::new(),
            0,
            Err(InfluxError::InvalidPrecision(precision.to_string())),
        );
    }

    let max_size = i64::try_from(max_size).unwrap_or(i64::MAX);
    let mut reader = match batch_read_closer(body, content_encoding, max_size) {
        Ok(reader) => reader,
        Err(err) => return (Vec::new(), 0, Err(err)),
    };

    let mut data = Vec::new();
    if let Err(err) = reader.read_to_end(&mut data) {
        return (
            Vec::new(),
            data.len(),
            Err(InfluxError::ReadBody(err.to_string())),
        );
    }
    let data_len = data.len();
    if let Err(err) = reader.close() {
        return (Vec::new(), data_len, Err(close_error(err)));
    }

    let (points, parse_error) = parse_points_with_precision(&data, current_time_nanos(), precision);
    if let Some(err) = parse_error {
        return (Vec::new(), data_len, Err(InfluxError::ParsePoints(err)));
    }

    match write_request_from_influx_points(&points) {
        Ok(series) => (series, data_len, Ok(())),
        Err(err) => (Vec::new(), data_len, Err(err)),
    }
}

/// Convenience form for callers holding an HTTP request.
pub fn parse_influx_line_request<B: Read + 'static>(
    request: http::Request<B>,
    max_size: usize,
) -> (Vec<PreallocTimeseries>, usize, Result<(), InfluxError>) {
    let precision = request
        .uri()
        .query()
        .and_then(|query| query_parameter(query, "precision"))
        .unwrap_or_else(|| "ns".to_string());
    let encoding = request
        .headers()
        .get(http::header::CONTENT_ENCODING)
        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
        .unwrap_or_default();
    parse_influx_line_reader(request.into_body(), &precision, &encoding, max_size)
}

fn close_error(error: InfluxError) -> InfluxError {
    match error {
        InfluxError::ReadLimitExceeded => {
            InfluxError::CloseBody(ERR_READ_LIMIT_EXCEEDED.to_string())
        }
        other => InfluxError::CloseBody(other.to_string()),
    }
}

fn current_time_nanos() -> i64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX),
        Err(_) => 0,
    }
}

fn valid_precision(precision: &str) -> bool {
    matches!(precision, "ns" | "us" | "ms" | "s")
}

fn precision_multiplier(precision: &str) -> i64 {
    match precision {
        "us" => 1_000,
        "ms" => 1_000_000,
        "s" => 1_000_000_000,
        _ => 1,
    }
}

fn truncate_to_precision(timestamp_ns: i64, precision: &str) -> i64 {
    let unit = match precision {
        "us" => 1_000,
        "ms" => 1_000_000,
        "s" => 1_000_000_000,
        _ => return timestamp_ns,
    };
    timestamp_ns - timestamp_ns.rem_euclid(unit)
}

fn query_parameter(query: &str, wanted: &str) -> Option<String> {
    for pair in query.split('&') {
        let mut parts = pair.splitn(2, '=');
        let key = parts.next().unwrap_or_default();
        if percent_decode(key) != wanted {
            continue;
        }
        let value = parts.next().unwrap_or_default();
        return Some(percent_decode(value));
    }
    None
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hi = hex_value(bytes[i + 1]);
                let lo = hex_value(bytes[i + 2]);
                if let (Some(hi), Some(lo)) = (hi, lo) {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn parse_points_with_precision(
    data: &[u8],
    default_time_ns: i64,
    precision: &str,
) -> (Vec<RawPoint>, Option<String>) {
    let mut points = Vec::new();
    let mut failed = Vec::new();
    let mut pos = 0usize;

    while pos < data.len() {
        let (next, block) = scan_line(data, pos);
        pos = next + 1;
        if block.is_empty() {
            continue;
        }
        let start = skip_whitespace(block, 0);
        if start >= block.len() {
            continue;
        }
        if block[start] == b'#' {
            continue;
        }
        let block = if block.last() == Some(&b'\n') {
            &block[..block.len() - 1]
        } else {
            block
        };
        match parse_point(block, start, default_time_ns, precision) {
            Ok(point) => points.push(point),
            Err(err) => failed.push(format!(
                "unable to parse '{}': {}",
                String::from_utf8_lossy(&block[start..]),
                err
            )),
        }
    }

    if failed.is_empty() {
        (points, None)
    } else {
        (
            points,
            Some(failed.join(
                "
",
            )),
        )
    }
}

fn parse_point(
    block: &[u8],
    start: usize,
    default_time_ns: i64,
    precision: &str,
) -> Result<RawPoint, String> {
    let buf = &block[start..];
    let (pos, key, err) = scan_key(buf, 0);
    if let Some(err) = err {
        return Err(err);
    }
    if key.is_empty() {
        return Err("missing measurement".to_string());
    }
    if key.len() > MAX_KEY_LENGTH {
        return Err(format!(
            "max key length exceeded: {} > {}",
            key.len(),
            MAX_KEY_LENGTH
        ));
    }

    let (pos, fields, err) = scan_fields(buf, pos);
    if let Some(err) = err {
        return Err(err);
    }
    if fields.is_empty() {
        return Err("missing fields".to_string());
    }

    let mut max_key_err = None;
    let walk_err = walk_fields(fields, |field_key, _| {
        let size = key.len() + 4 + field_key.len();
        if size > MAX_KEY_LENGTH {
            max_key_err = Some(format!(
                "max key length exceeded: {} > {}",
                size, MAX_KEY_LENGTH
            ));
            return false;
        }
        true
    });
    if let Some(err) = walk_err {
        return Err(err);
    }
    if let Some(err) = max_key_err {
        return Err(err);
    }

    let (pos, timestamp, err) = scan_time(buf, pos);
    if let Some(err) = err {
        return Err(err);
    }

    let timestamp_ns = if timestamp.is_empty() {
        truncate_to_precision(default_time_ns, precision)
    } else {
        let timestamp = parse_int_bytes(timestamp, 10, 64)?;
        let timestamp_ns = safe_calc_time(timestamp, precision)?;
        for &byte in &buf[pos..] {
            if byte != b' ' {
                return Err("point is invalid".to_string());
            }
        }
        timestamp_ns
    };

    Ok(RawPoint {
        key,
        fields: fields.to_vec(),
        timestamp_ns,
    })
}

fn safe_calc_time(timestamp: i64, precision: &str) -> Result<i64, String> {
    if let Some(timestamp_ns) = safe_signed_mult(timestamp, precision_multiplier(precision)) {
        if (MIN_NANO_TIME..=MAX_NANO_TIME).contains(&timestamp_ns) {
            return Ok(timestamp_ns);
        }
    }
    Err(format!(
        "time outside range {} - {}",
        MIN_NANO_TIME, MAX_NANO_TIME
    ))
}

fn safe_signed_mult(a: i64, b: i64) -> Option<i64> {
    if a == 0 || b == 0 || a == 1 || b == 1 {
        return Some(a.wrapping_mul(b));
    }
    if a == MIN_NANO_TIME || b == MAX_NANO_TIME {
        return None;
    }
    let product = a.wrapping_mul(b);
    if product / b == a {
        Some(product)
    } else {
        None
    }
}

fn scan_line(buf: &[u8], start: usize) -> (usize, &[u8]) {
    let mut i = start;
    let mut quoted = false;
    let mut fields = false;
    let mut equals = 0usize;
    let mut commas = 0usize;

    while i < buf.len() {
        if buf[i] == b'\\' && i + 2 < buf.len() {
            i += 2;
            continue;
        }
        if buf[i] == b' ' {
            fields = true;
        }
        if fields {
            if !quoted && buf[i] == b'=' {
                i += 1;
                equals += 1;
                continue;
            } else if !quoted && buf[i] == b',' {
                i += 1;
                commas += 1;
                continue;
            } else if buf[i] == b'"' && equals > commas {
                i += 1;
                quoted = !quoted;
                continue;
            }
        }
        if buf[i] == b'\n' && !quoted {
            break;
        }
        i += 1;
    }
    (i, &buf[start..i])
}

fn skip_whitespace(buf: &[u8], mut i: usize) -> usize {
    while i < buf.len() {
        if buf[i] != b' ' && buf[i] != b'\t' && buf[i] != 0 {
            break;
        }
        i += 1;
    }
    i
}

fn scan_measurement(buf: &[u8], mut i: usize) -> (i32, usize, Option<String>) {
    if i >= buf.len() || buf[i] == b',' {
        return (INVALID_STATE, i, Some("missing measurement".to_string()));
    }
    loop {
        i += 1;
        if i >= buf.len() {
            return (INVALID_STATE, i, Some("missing fields".to_string()));
        }
        if buf[i - 1] == b'\\' {
            continue;
        }
        if buf[i] == b',' {
            return (TAG_KEY_STATE, i + 1, None);
        }
        if buf[i] == b' ' {
            return (FIELDS_STATE, i, None);
        }
    }
}

fn scan_key(buf: &[u8], i: usize) -> (usize, Vec<u8>, Option<String>) {
    let start = skip_whitespace(buf, i);
    let mut i = start;
    let mut sorted = true;

    let (state, next, err) = scan_measurement(buf, i);
    i = next;
    if let Some(err) = err {
        return (i, buf[start..i.min(buf.len())].to_vec(), Some(err));
    }

    let mut indices = vec![0usize; 100];
    let mut commas = 0usize;
    if state == TAG_KEY_STATE {
        let (next, tag_commas, tag_indices, err) = scan_tags(buf, i, indices);
        i = next;
        commas = tag_commas;
        indices = tag_indices;
        if let Some(err) = err {
            return (i, buf[start..i.min(buf.len())].to_vec(), Some(err));
        }
    }

    for j in 0..commas {
        if indices[j + 1] == 0 || indices[j + 1] - 1 > buf.len() {
            continue;
        }
        let tag = &buf[indices[j]..indices[j + 1] - 1];
        let (_, key) = scan_to(tag, 0, b'=');
        if RESERVED_TAG_KEYS.contains(&key) {
            return (
                i,
                buf[start..i.min(buf.len())].to_vec(),
                Some(format!(
                    "cannot use reserved tag key {:?}",
                    String::from_utf8_lossy(key)
                )),
            );
        }
    }

    if commas >= 2 {
        for j in 0..commas - 1 {
            let left = scan_to(&buf[indices[j]..indices[j + 1] - 1], 0, b'=').1;
            let right = scan_to(&buf[indices[j + 1]..indices[j + 2] - 1], 0, b'=').1;
            match left.cmp(right) {
                std::cmp::Ordering::Greater => {
                    sorted = false;
                    break;
                }
                std::cmp::Ordering::Equal => {
                    return (
                        i,
                        buf[start..i.min(buf.len())].to_vec(),
                        Some("duplicate tags".to_string()),
                    );
                }
                std::cmp::Ordering::Less => {}
            }
        }
    }

    if !sorted && commas > 0 {
        let measurement_end = indices[0].saturating_sub(1);
        let measurement = &buf[start..measurement_end.min(buf.len())];
        let mut sorted_indices = indices[..commas].to_vec();
        insertion_sort(buf, &mut sorted_indices);

        let mut key = vec![0u8; i.saturating_sub(start)];
        let mut key_pos = copy_bytes(&mut key, 0, measurement);
        for index in sorted_indices.iter().copied() {
            if key_pos < key.len() {
                key[key_pos] = b',';
            }
            key_pos += 1;
            let (_, value) = scan_to_space_or(buf, index, b',');
            key_pos = copy_bytes(&mut key, key_pos, value);
        }

        for j in 0..commas - 1 {
            let left = scan_to(&buf[sorted_indices[j]..], 0, b'=').1;
            let right = scan_to(&buf[sorted_indices[j + 1]..], 0, b'=').1;
            if left == right {
                return (i, key, Some("duplicate tags".to_string()));
            }
        }
        return (i, key, None);
    }

    (i, buf[start..i.min(buf.len())].to_vec(), None)
}

fn copy_bytes(dst: &mut [u8], offset: usize, src: &[u8]) -> usize {
    if offset >= dst.len() {
        return offset;
    }
    let count = src.len().min(dst.len() - offset);
    dst[offset..offset + count].copy_from_slice(&src[..count]);
    offset + count
}

fn scan_tags(
    buf: &[u8],
    mut i: usize,
    mut indices: Vec<usize>,
) -> (usize, usize, Vec<usize>, Option<String>) {
    let mut commas = 0usize;
    let mut state = TAG_KEY_STATE;
    let mut err = None;

    loop {
        match state {
            TAG_KEY_STATE => {
                if commas >= indices.len() {
                    let new_len = indices.capacity().max(indices.len() + 1).max(1) * 2;
                    indices.resize(new_len, 0);
                }
                indices[commas] = i;
                commas += 1;
                let (next, key_err) = scan_tags_key(buf, i);
                i = next;
                err = key_err;
                state = TAG_VALUE_STATE;
            }
            TAG_VALUE_STATE => {
                let (next_state, next, value_err) = scan_tags_value(buf, i);
                state = next_state;
                i = next;
                err = value_err;
            }
            FIELDS_STATE => {
                if commas >= indices.len() {
                    indices.resize(indices.len() + 1, 0);
                }
                indices[commas] = i + 1;
                return (i, commas, indices, None);
            }
            _ => return (i, commas, indices, err),
        }

        if let Some(err) = err {
            return (i, commas, indices, Some(err));
        }
    }
}

fn scan_tags_key(buf: &[u8], mut i: usize) -> (usize, Option<String>) {
    if i >= buf.len() || buf[i] == b' ' || buf[i] == b',' || buf[i] == b'=' {
        return (i, Some("missing tag key".to_string()));
    }
    loop {
        i += 1;
        if i >= buf.len() || ((buf[i] == b' ' || buf[i] == b',') && buf[i - 1] != b'\\') {
            return (i, Some("missing tag value".to_string()));
        }
        if buf[i] == b'=' && buf[i - 1] != b'\\' {
            return (i + 1, None);
        }
    }
}

fn scan_tags_value(buf: &[u8], mut i: usize) -> (i32, usize, Option<String>) {
    if i >= buf.len() || buf[i] == b',' || buf[i] == b' ' {
        return (INVALID_STATE, i, Some("missing tag value".to_string()));
    }
    loop {
        i += 1;
        if i >= buf.len() {
            return (INVALID_STATE, i, Some("missing fields".to_string()));
        }
        if buf[i] == b'=' && buf[i - 1] != b'\\' {
            return (INVALID_STATE, i, Some("invalid tag format".to_string()));
        }
        if buf[i] == b',' && buf[i - 1] != b'\\' {
            return (TAG_KEY_STATE, i + 1, None);
        }
        if buf[i] == b' ' && buf[i - 1] != b'\\' {
            return (FIELDS_STATE, i, None);
        }
    }
}

fn insertion_sort(buf: &[u8], indices: &mut [usize]) {
    for i in 1..indices.len() {
        let mut j = i;
        while j > 0 && less(buf, indices, j, j - 1) {
            indices.swap(j, j - 1);
            j -= 1;
        }
    }
}

fn less(buf: &[u8], indices: &[usize], i: usize, j: usize) -> bool {
    let a = scan_to(buf, indices[i], b'=').1;
    let b = scan_to(buf, indices[j], b'=').1;
    a < b
}

fn scan_to(buf: &[u8], mut i: usize, stop: u8) -> (usize, &[u8]) {
    let start = i;
    while i < buf.len() {
        if buf[i] == stop && (i == 0 || buf[i - 1] != b'\\') {
            break;
        }
        i += 1;
    }
    (i, &buf[start..i.min(buf.len())])
}

fn scan_to_space_or(buf: &[u8], mut i: usize, stop: u8) -> (usize, &[u8]) {
    let start = i;
    if i < buf.len() && (buf[i] == stop || buf[i] == b' ') {
        return (i, &buf[start..i]);
    }
    loop {
        i += 1;
        if i > 0 && buf.get(i - 1) == Some(&b'\\') {
            continue;
        }
        if i >= buf.len() {
            return (i, &buf[start..i.min(buf.len())]);
        }
        if buf[i] == stop || buf[i] == b' ' {
            return (i, &buf[start..i]);
        }
    }
}

fn scan_fields(buf: &[u8], i: usize) -> (usize, &[u8], Option<String>) {
    let start = skip_whitespace(buf, i);
    let mut i = start;
    let mut quoted = false;
    let mut equals = 0usize;
    let mut commas = 0usize;

    while i < buf.len() {
        if buf[i] == b'\\' && i + 1 < buf.len() {
            i += 2;
            continue;
        }
        if buf[i] == b'"' && equals > commas {
            quoted = !quoted;
            i += 1;
            continue;
        }
        if buf[i] == b'=' && !quoted {
            equals += 1;
            if i > 0 && buf[i - 1] == b' ' && i >= 2 && buf[i - 2] != b'\\' {
                return (i, &buf[start..i], Some("missing field key".to_string()));
            }
            if i > 0 && buf[i - 1] == b',' && i >= 2 && buf[i - 2] != b'\\' {
                return (i, &buf[start..i], Some("missing field key".to_string()));
            }
            if i + 1 >= buf.len() {
                return (i, &buf[start..i], Some("missing field value".to_string()));
            }
            if buf[i + 1] == b',' || buf[i + 1] == b' ' {
                return (i, &buf[start..i], Some("missing field value".to_string()));
            }
            if is_numeric(buf[i + 1]) || matches!(buf[i + 1], b'-' | b'N' | b'n') {
                let (next, err) = scan_number(buf, i + 1);
                i = next;
                if let Some(err) = err {
                    return (i, &buf[start..i.min(buf.len())], Some(err));
                }
                continue;
            }
            if buf[i + 1] != b'"' {
                let (next, _, err) = scan_boolean(buf, i + 1);
                i = next;
                if let Some(err) = err {
                    return (i, &buf[start..i.min(buf.len())], Some(err));
                }
                continue;
            }
        }
        if buf[i] == b',' && !quoted {
            commas += 1;
        }
        if buf[i] == b' ' && !quoted {
            break;
        }
        i += 1;
    }

    if quoted {
        return (
            i,
            &buf[start..i.min(buf.len())],
            Some("unbalanced quotes".to_string()),
        );
    }
    if equals == 0 || commas != equals.saturating_sub(1) {
        return (
            i,
            &buf[start..i.min(buf.len())],
            Some("invalid field format".to_string()),
        );
    }
    (i, &buf[start..i.min(buf.len())], None)
}

fn scan_time(buf: &[u8], i: usize) -> (usize, &[u8], Option<String>) {
    let start = skip_whitespace(buf, i);
    let mut i = start;
    while i < buf.len() {
        if buf[i] == b'\n' || buf[i] == b' ' {
            break;
        }
        if i == start && buf[i] == b'-' {
            i += 1;
            continue;
        }
        if !buf[i].is_ascii_digit() {
            return (i, &buf[start..i], Some("bad timestamp".to_string()));
        }
        i += 1;
    }
    (i, &buf[start..i], None)
}

fn scan_number(buf: &[u8], mut i: usize) -> (usize, Option<String>) {
    let start = i;
    let mut is_int = false;
    let mut is_unsigned = false;

    if i < buf.len() && buf[i] == b'-' {
        i += 1;
        if i == buf.len() {
            return (i, Some("invalid number".to_string()));
        }
    }

    let mut decimal = false;
    let mut scientific = false;
    while i < buf.len() {
        if buf[i] == b',' || buf[i] == b' ' {
            break;
        }
        if buf[i] == b'i' && i > start && !is_int && !is_unsigned {
            is_int = true;
            i += 1;
            continue;
        } else if buf[i] == b'u' && i > start && !is_int && !is_unsigned {
            is_unsigned = true;
            i += 1;
            continue;
        }
        if buf[i] == b'.' {
            if decimal {
                return (i, Some("invalid number".to_string()));
            }
            decimal = true;
        }
        if i > start && (buf[i] == b'e' || buf[i] == b'E') {
            scientific = true;
            i += 1;
            continue;
        }
        if (buf[i] == b'+' || buf[i] == b'-') && i > 0 && matches!(buf[i - 1], b'e' | b'E') {
            i += 1;
            continue;
        }
        if i + 2 < buf.len() && matches!(buf[i], b'N' | b'n') {
            return (i, Some("invalid number".to_string()));
        }
        if !is_numeric(buf[i]) {
            return (i, Some("invalid number".to_string()));
        }
        i += 1;
    }

    if (is_int || is_unsigned) && (decimal || scientific) {
        return (i, Some("invalid number".to_string()));
    }

    let mut numeric_digits = i - start;
    if is_int {
        numeric_digits = numeric_digits.saturating_sub(1);
    }
    if decimal {
        numeric_digits = numeric_digits.saturating_sub(1);
    }
    if buf.get(start) == Some(&b'-') {
        numeric_digits = numeric_digits.saturating_sub(1);
    }
    if numeric_digits == 0 {
        return (i, Some("invalid number".to_string()));
    }

    if is_int {
        if i == 0 || buf[i - 1] != b'i' {
            return (i, Some("invalid number".to_string()));
        }
        let digits = &buf[start..i - 1];
        if digits.len() >= 19 || digits.len() >= 20 {
            if let Err(err) = parse_int_bytes(digits, 10, 64) {
                return (
                    i,
                    Some(format!(
                        "unable to parse integer {}: {}",
                        String::from_utf8_lossy(digits),
                        err
                    )),
                );
            }
        }
    } else if is_unsigned {
        if i == 0 || buf[i - 1] != b'u' {
            return (i, Some("invalid number".to_string()));
        }
        let digits = &buf[start..i - 1];
        if digits.first() == Some(&b'-') {
            return (i, Some("invalid number".to_string()));
        }
        if digits.len() >= 20 {
            if let Err(err) = parse_uint_bytes(digits, 10, 64) {
                return (
                    i,
                    Some(format!(
                        "unable to parse unsigned {}: {}",
                        String::from_utf8_lossy(digits),
                        err
                    )),
                );
            }
        }
    } else if (scientific || (i - start) >= 25 || (i - start) >= 27)
        && parse_float_bytes(&buf[start..i]).is_err()
    {
        return (i, Some("invalid float".to_string()));
    }

    (i, None)
}

fn scan_boolean(buf: &[u8], mut i: usize) -> (usize, &[u8], Option<String>) {
    let start = i;
    if i < buf.len() && !matches!(buf[i], b't' | b'f' | b'T' | b'F') {
        return (i, &buf[start..start], Some("invalid boolean".to_string()));
    }

    i += 1;
    while i < buf.len() {
        if buf[i] == b',' || buf[i] == b' ' {
            break;
        }
        i += 1;
    }
    let value = &buf[start..i];

    if i - start == 1 {
        return (i, value, None);
    }
    if matches!(buf[start], b't' | b'T') && i - start != 4 {
        return (i, &buf[start..i], Some("invalid boolean".to_string()));
    }
    if matches!(buf[start], b'f' | b'F') && i - start != 5 {
        return (i, &buf[start..i], Some("invalid boolean".to_string()));
    }

    let valid = match buf[start] {
        b't' => value == b"true",
        b'f' => value == b"false",
        b'T' => value == b"TRUE" || value == b"True",
        b'F' => value == b"FALSE" || value == b"False",
        _ => false,
    };
    if !valid {
        return (i, &buf[start..i], Some("invalid boolean".to_string()));
    }
    (i, value, None)
}

fn is_numeric(byte: u8) -> bool {
    byte.is_ascii_digit() || byte == b'.'
}

fn walk_fields(mut buf: &[u8], mut f: impl FnMut(&[u8], &[u8]) -> bool) -> Option<String> {
    while !buf.is_empty() {
        let (i, key) = scan_to(buf, 0, b'=');
        if i > buf.len().saturating_sub(2) {
            return Some(format!(
                "invalid value: field-key={}",
                String::from_utf8_lossy(key)
            ));
        }
        buf = &buf[i + 1..];
        let (value_end, value) = scan_field_value(buf, 0);
        buf = &buf[value_end..];
        if !f(key, value) {
            break;
        }
        if !buf.is_empty() {
            buf = &buf[1..];
        }
    }
    None
}

fn scan_field_value(buf: &[u8], mut i: usize) -> (usize, &[u8]) {
    let start = i;
    let mut quoted = false;
    while i < buf.len() {
        if buf[i] == b'\\' && i + 1 < buf.len() && (buf[i + 1] == b'"' || buf[i + 1] == b'\\') {
            i += 2;
            continue;
        }
        if buf[i] == b'"' {
            i += 1;
            quoted = !quoted;
            continue;
        }
        if buf[i] == b',' && !quoted {
            break;
        }
        i += 1;
    }
    (i, &buf[start..i])
}

fn parse_fields(buf: &[u8]) -> Result<Vec<(Vec<u8>, FieldValue)>, String> {
    let mut fields: Vec<(Vec<u8>, FieldValue)> = Vec::new();
    let mut pos = 0usize;

    while pos < buf.len() {
        let (eq, raw_key) = scan_to(buf, pos, b'=');
        if eq >= buf.len() {
            break;
        }
        let key = append_unescaped(raw_key);
        let (value_end, raw_value) = scan_field_value(buf, eq + 1);
        pos = value_end.saturating_add(1);

        if key.is_empty() {
            continue;
        }
        let value = parse_field_value(raw_value)?;
        if let Some(existing) = fields.iter_mut().find(|(field, _)| *field == key) {
            existing.1 = value;
        } else {
            fields.push((key, value));
        }
    }
    Ok(fields)
}

fn parse_field_value(raw: &[u8]) -> Result<FieldValue, String> {
    if raw.is_empty() {
        return Ok(FieldValue::Empty);
    }
    if raw[0] == b'"' {
        if raw.len() < 2 {
            return Err("invalid string value".to_string());
        }
        return Ok(FieldValue::String(
            String::from_utf8_lossy(&unescape_string_field(&raw[1..raw.len() - 1])).into_owned(),
        ));
    }
    if b"0123456789-.nNiIu".contains(&raw[0]) {
        if raw.last() == Some(&b'i') {
            let digits = &raw[..raw.len() - 1];
            return parse_int_bytes(digits, 10, 64)
                .map(FieldValue::Integer)
                .map_err(|err| format!("unable to parse integer value {:?}: {}", digits, err));
        }
        if raw.last() == Some(&b'u') {
            let digits = &raw[..raw.len() - 1];
            return parse_uint_bytes(digits, 10, 64)
                .map(FieldValue::Unsigned)
                .map_err(|err| format!("unable to parse unsigned value {:?}: {}", digits, err));
        }
        return parse_float_bytes(raw)
            .map(FieldValue::Float)
            .map_err(|err| {
                format!(
                    "unable to parse floating point value {:?}: {}",
                    String::from_utf8_lossy(raw),
                    err
                )
            });
    }
    parse_bool_bytes(raw)
        .map(FieldValue::Boolean)
        .map_err(|err| format!("unable to parse bool value {:?}: {}", raw, err))
}

fn append_unescaped(src: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(src.len());
    let mut i = 0usize;
    while i < src.len() {
        if src[i] == b'\\' && i + 1 < src.len() && matches!(src[i + 1], b',' | b'"' | b' ' | b'=') {
            i += 1;
            continue;
        }
        out.push(src[i]);
        i += 1;
    }
    out
}

#[allow(dead_code)]
fn unescape_measurement(src: &[u8]) -> Vec<u8> {
    let mut out = replace_bytes(src, b"\\,", b",");
    out = replace_bytes(&out, b"\\ ", b" ");
    out
}

fn unescape_tag(src: &[u8]) -> Vec<u8> {
    let mut out = replace_bytes(src, b"\\,", b",");
    out = replace_bytes(&out, b"\\ ", b" ");
    replace_bytes(&out, b"\\=", b"=")
}

#[allow(dead_code)]
fn escape_unescape(src: &[u8]) -> Vec<u8> {
    if !src.contains(&b'\\') {
        return src.to_vec();
    }
    let mut out = Vec::with_capacity(src.len());
    let mut i = 0usize;
    while i < src.len() {
        if src[i] == b'\\' && i + 1 < src.len() {
            match src[i + 1] {
                b',' => {
                    out.push(b',');
                    i += 2;
                    continue;
                }
                b'"' => {
                    out.push(b'"');
                    i += 2;
                    continue;
                }
                b' ' => {
                    out.push(b' ');
                    i += 2;
                    continue;
                }
                b'=' => {
                    out.push(b'=');
                    i += 2;
                    continue;
                }
                _ => {}
            }
        }
        out.push(src[i]);
        i += 1;
    }
    out
}

fn unescape_string_field(src: &[u8]) -> Vec<u8> {
    if !src.contains(&b'\\') {
        return src.to_vec();
    }
    let mut out = Vec::with_capacity(src.len());
    let mut i = 0usize;
    while i < src.len() {
        if src[i] == b'\\' && i + 1 < src.len() {
            match src[i + 1] {
                b'\\' => {
                    out.push(b'\\');
                    i += 2;
                    continue;
                }
                b'"' => {
                    out.push(b'"');
                    i += 2;
                    continue;
                }
                _ => {}
            }
        }
        out.push(src[i]);
        i += 1;
    }
    out
}

fn replace_bytes(src: &[u8], from: &[u8], to: &[u8]) -> Vec<u8> {
    if from.is_empty() || src.len() < from.len() {
        return src.to_vec();
    }
    let mut out = Vec::with_capacity(src.len());
    let mut i = 0usize;
    while i < src.len() {
        if src[i..].starts_with(from) {
            out.extend_from_slice(to);
            i += from.len();
        } else {
            out.push(src[i]);
            i += 1;
        }
    }
    out
}

fn parse_tags(key: &[u8]) -> Vec<InfluxTag> {
    if key.is_empty() {
        return Vec::new();
    }
    let (_, name) = scan_to(key, 0, b',');
    if name.is_empty() {
        return Vec::new();
    }
    let has_escape = key.contains(&b'\\');
    let mut tags = Vec::new();
    let mut i = name.len() + 1;

    while i < key.len() {
        let (next, raw_key) = scan_to(key, i, b'=');
        i = next;
        let (next, raw_value) = scan_tag_value(key, i.saturating_add(1));
        i = next;
        if raw_value.is_empty() {
            continue;
        }
        let (tag_key, tag_value) = if has_escape {
            (unescape_tag(raw_key), unescape_tag(raw_value))
        } else {
            (raw_key.to_vec(), raw_value.to_vec())
        };
        tags.push(InfluxTag {
            key: tag_key,
            value: tag_value,
        });
        i = i.saturating_add(1);
    }
    tags
}

fn scan_tag_value(buf: &[u8], mut i: usize) -> (usize, &[u8]) {
    let start = i;
    while i < buf.len() {
        if buf[i] == b',' && i > 0 && buf[i - 1] != b'\\' {
            break;
        }
        i += 1;
    }
    if i > buf.len() {
        return (i, &[]);
    }
    (i, &buf[start..i.min(buf.len())])
}

fn measurement_name(key: &[u8]) -> Vec<u8> {
    let (_, name) = scan_to(key, 0, b',');
    escape_unescape(name)
}

fn replace_invalid_chars(mut value: Vec<u8>) -> Vec<u8> {
    for byte in &mut value {
        if !(byte.is_ascii_lowercase()
            || byte.is_ascii_uppercase()
            || byte.is_ascii_digit()
            || *byte == b'_')
        {
            *byte = b'_';
        }
    }
    if value.first().is_some_and(u8::is_ascii_digit) {
        value.insert(0, b'_');
    }
    value
}

fn write_request_from_influx_points(
    points: &[RawPoint],
) -> Result<Vec<PreallocTimeseries>, InfluxError> {
    let mut series = global_timeseries_pool().prealloc_timeseries_slice_from_pool();
    if series.capacity() < points.len() {
        series = Vec::with_capacity(points.len());
    }

    for point in points {
        series = influx_point_to_timeseries(point, series)?;
    }
    Ok(series)
}

fn influx_point_to_timeseries(
    point: &RawPoint,
    mut series: Vec<PreallocTimeseries>,
) -> Result<Vec<PreallocTimeseries>, InfluxError> {
    let fields = parse_fields(&point.fields).map_err(InfluxError::Fields)?;
    let tags = parse_tags(&point.key);

    for (field, value) in fields {
        let value = match value {
            FieldValue::Float(value) => value,
            FieldValue::Integer(value) => value as f64,
            FieldValue::Boolean(true) => 1.0,
            FieldValue::Boolean(false) => 0.0,
            FieldValue::Unsigned(_) | FieldValue::String(_) | FieldValue::Empty => continue,
        };

        let mut name = replace_invalid_chars(measurement_name(&point.key));
        if field != b"value" {
            name.push(b'_');
            name.extend(replace_invalid_chars(field));
        }

        let mut labels = Vec::with_capacity(tags.len() + 2);
        labels.push(LabelAdapter::new(
            METRIC_NAME_LABEL,
            String::from_utf8_lossy(&name).into_owned(),
        ));
        labels.push(LabelAdapter::new(INTERNAL_LABEL, INTERNAL_LABEL_VALUE));
        for tag in &tags {
            if tag.key == b"__name__" || tag.key == INTERNAL_LABEL.as_bytes() {
                continue;
            }
            labels.push(LabelAdapter::new(
                String::from_utf8_lossy(&replace_invalid_chars(tag.key.clone())).into_owned(),
                String::from_utf8_lossy(&tag.value).into_owned(),
            ));
        }
        labels.sort_by(|a, b| a.name.cmp(&b.name));

        let ts = PoolTimeSeries {
            labels,
            samples: vec![Sample {
                value,
                timestamp_ms: time_to_millis(point.timestamp_ns),
            }],
            exemplars: Vec::new(),
            histograms: Vec::new(),
            created_timestamp: 0,
            skip_unmarshaling_exemplars: false,
        };
        series.push(PreallocTimeseries::from_timeseries(ts));
    }

    Ok(series)
}

fn time_to_millis(timestamp_ns: i64) -> i64 {
    timestamp_ns.div_euclid(1_000_000_000) * 1_000
        + timestamp_ns.rem_euclid(1_000_000_000) / 1_000_000
}

fn parse_int_bytes(bytes: &[u8], radix: u32, bit_size: u32) -> Result<i64, String> {
    let text = std::str::from_utf8(bytes).map_err(|err| err.to_string())?;
    match (radix, bit_size) {
        (10, 64) => text.parse::<i64>().map_err(|err| err.to_string()),
        _ => Err("unsupported integer format".to_string()),
    }
}

fn parse_uint_bytes(bytes: &[u8], radix: u32, bit_size: u32) -> Result<u64, String> {
    let text = std::str::from_utf8(bytes).map_err(|err| err.to_string())?;
    match (radix, bit_size) {
        (10, 64) => text.parse::<u64>().map_err(|err| err.to_string()),
        _ => Err("unsupported unsigned format".to_string()),
    }
}

fn parse_float_bytes(bytes: &[u8]) -> Result<f64, String> {
    let text = std::str::from_utf8(bytes).map_err(|err| err.to_string())?;
    let value = text.parse::<f64>().map_err(|err| err.to_string())?;
    if value.is_infinite() {
        return Err("value out of range".to_string());
    }
    Ok(value)
}

fn parse_bool_bytes(bytes: &[u8]) -> Result<bool, String> {
    match bytes {
        b"t" | b"T" | b"true" | b"TRUE" | b"True" => Ok(true),
        b"f" | b"F" | b"false" | b"FALSE" | b"False" => Ok(false),
        _ => Err("invalid boolean".to_string()),
    }
}

/// Test helper equivalent to TimeseriesToInfluxRequest in
/// github.com/grafana/mimir/pkg/distributor/influx.go.
pub fn timeseries_to_influx_request(timeseries: &[PreallocTimeseries]) -> String {
    let mut out = String::new();
    for timeseries in timeseries {
        let Some(ts) = timeseries.timeseries.as_deref() else {
            continue;
        };
        let mut name = String::new();
        let mut others = Vec::new();
        for label in &ts.labels {
            if label.name == METRIC_NAME_LABEL {
                name = label.value.clone();
            } else if label.name != INTERNAL_LABEL {
                others.push(format!("{}={}", label.name, label.value));
            }
        }

        out.push_str(&name);
        if !others.is_empty() {
            out.push(',');
            out.push_str(&others.join(","));
        }
        if let Some(sample) = ts.samples.first() {
            out.push_str(&format!(
                " value={:.6} {}",
                sample.value,
                sample.timestamp_ms.saturating_mul(1_000_000)
            ));
        }
        out.push('\n');
    }
    out
}

pub fn pool_timeseries_to_influx_request(timeseries: &[PoolTimeSeries]) -> String {
    let wrapped: Vec<PreallocTimeseries> = timeseries
        .iter()
        .cloned()
        .map(PreallocTimeseries::from_timeseries)
        .collect();
    timeseries_to_influx_request(&wrapped)
}

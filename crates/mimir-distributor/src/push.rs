//! Remote Write HTTP push handler, retry-after handling, and push metrics.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/push.go

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use http::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_TYPE};
use http::{Request as HttpRequest, Response, StatusCode};
use mimir_common::errors::{DoNotLogError, ErrorWithStatus};
use mimir_common::logging::{go_format_float_v, LogLevel, LogValue, Logger};
use mimir_common::native_histogram::{HistogramOpts, HistogramVec};
use mimir_config::{LimitsConfig, Overrides};
use mimir_proto::cortexpb::WriteRequest;
use mimir_proto::grpcutilpb;
use mimir_proto::httpgrpcpb;
use mimir_proto::timeseries::PreallocWriteRequest;
use prometheus::{CounterVec, Opts, Registry};
use rand::Rng;

use crate::errors::{
    error_cause_to_http_status_code, find_distributor_error, find_error_with_http_status_code,
    http_response_from_error, is_do_not_log_error, DistributorMaxWriteMessageSizeError, PushError,
};
use crate::instance_limits::{err_max_inflight_requests_bytes_reached, InstanceLimitsError};
use crate::request::Request;

pub const SKIP_LABEL_NAME_VALIDATION_HEADER: &str = "X-Mimir-SkipLabelNameValidation";
pub const SKIP_LABEL_COUNT_VALIDATION_HEADER: &str = "X-Mimir-SkipLabelCountValidation";
pub const STATUS_CLIENT_CLOSED_REQUEST: u16 = 499;
pub const RW20_WRITTEN_SAMPLES_HEADER: &str = "X-Prometheus-Remote-Write-Samples-Written";
pub const RW20_WRITTEN_HISTOGRAMS_HEADER: &str = "X-Prometheus-Remote-Write-Histograms-Written";
pub const RW20_WRITTEN_EXEMPLARS_HEADER: &str = "X-Prometheus-Remote-Write-Exemplars-Written";

const APP_PROTO_CONTENT_TYPE: &str = "application/x-protobuf";

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct WriteResponseStats {
    pub samples: i64,
    pub histograms: i64,
    pub exemplars: i64,
}

pub type PushFunc = Arc<dyn Fn(&mut Request) -> Result<(), PushError> + Send + Sync>;

/// Retry-After header configuration (distributor.RetryConfig).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryConfig {
    pub enabled: bool,
    pub min_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            min_backoff: Duration::from_secs(6),
            max_backoff: Duration::from_secs(96),
        }
    }
}

impl RetryConfig {
    pub const FLAG_ENABLED: &'static str = "distributor.retry-after-header.enabled";
    pub const FLAG_MIN_BACKOFF: &'static str = "distributor.retry-after-header.min-backoff";
    pub const FLAG_MAX_BACKOFF: &'static str = "distributor.retry-after-header.max-backoff";

    pub fn validate(&self) -> Result<(), &'static str> {
        if self.min_backoff < Duration::from_secs(1) {
            return Err("min-backoff should be greater than or equal to 1s");
        }
        if self.max_backoff < Duration::from_secs(1) {
            return Err("max-backoff should be greater than or equal to 1s");
        }
        Ok(())
    }
}

pub trait PushLimits: Send + Sync {
    fn max_global_exemplars_per_user(&self, tenant_id: &str) -> i64;
    fn ingestion_artificial_delay(&self, tenant_id: &str) -> Duration {
        let _ = tenant_id;
        Duration::ZERO
    }
}

impl PushLimits for Overrides {
    fn max_global_exemplars_per_user(&self, tenant_id: &str) -> i64 {
        Overrides::max_global_exemplars_per_user(self, tenant_id)
    }

    fn ingestion_artificial_delay(&self, tenant_id: &str) -> Duration {
        let limits: Arc<LimitsConfig> = self.for_tenant(tenant_id);
        let nanos = limits.ingestion_artificial_delay.0;
        if nanos <= 0 {
            Duration::ZERO
        } else {
            Duration::from_nanos(nanos as u64)
        }
    }
}

impl PushLimits for LimitsConfig {
    fn max_global_exemplars_per_user(&self, _tenant_id: &str) -> i64 {
        self.max_global_exemplars_per_user
    }

    fn ingestion_artificial_delay(&self, _tenant_id: &str) -> Duration {
        let nanos = self.ingestion_artificial_delay.0;
        if nanos <= 0 {
            Duration::ZERO
        } else {
            Duration::from_nanos(nanos as u64)
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct PushMetrics {
    uncompressed_body_size: Option<HistogramVec>,
    compression_ratio: Option<HistogramVec>,
    influx_request_counter: Option<CounterVec>,
    influx_uncompressed_body_size: Option<HistogramVec>,
    otlp_request_counter: Option<CounterVec>,
    otlp_content_type_counter: Option<CounterVec>,
    otlp_requests_with_job_or_instance_resource_attribute: Option<CounterVec>,
    otlp_array_lengths: Option<HistogramVec>,
}

impl PushMetrics {
    pub fn new(registry: Option<&Registry>) -> Self {
        let native_opts = |name: &str, help: &str| {
            HistogramOpts::new(name, help).native(1.1, 100, Duration::from_secs(3600))
        };
        let Some(registry) = registry else {
            return Self {
                uncompressed_body_size: None,
                compression_ratio: None,
                influx_request_counter: None,
                influx_uncompressed_body_size: None,
                otlp_request_counter: None,
                otlp_content_type_counter: None,
                otlp_requests_with_job_or_instance_resource_attribute: None,
                otlp_array_lengths: None,
            };
        };
        let uncompressed_body_size = HistogramVec::new(
            native_opts(
                "cortex_distributor_uncompressed_request_body_size_bytes",
                "Size of uncompressed request body in bytes.",
            ),
            &["user", "handler"],
        )
        .ok();
        let compression_ratio = HistogramVec::new(
            native_opts(
                "cortex_distributor_request_body_compression_ratio",
                "Compression ratio (uncompressed size / compressed size).",
            ),
            &["handler"],
        )
        .ok();
        let influx_request_counter = CounterVec::new(
            Opts::new(
                "cortex_distributor_influx_requests_total",
                "The total number of Influx requests that have come in to the distributor.",
            ),
            &["user"],
        )
        .ok();
        let influx_uncompressed_body_size = HistogramVec::new(
            native_opts(
                "cortex_distributor_influx_uncompressed_request_body_size_bytes",
                "Size of uncompressed request body in bytes.",
            ),
            &["user"],
        )
        .ok();
        let otlp_request_counter = CounterVec::new(
            Opts::new(
                "cortex_distributor_otlp_requests_total",
                "The total number of OTLP requests that have come in to the distributor.",
            ),
            &["user"],
        )
        .ok();
        let otlp_content_type_counter = CounterVec::new(
            Opts::new(
                "cortex_distributor_otlp_requests_by_content_type_total",
                "Total number of requests with a given content type.",
            ),
            &["content_type"],
        )
        .ok();
        let otlp_requests_with_job_or_instance_resource_attribute = CounterVec::new(
            Opts::new(
                "cortex_distributor_otlp_requests_with_job_or_instance_resource_attribute_total",
                "The total number of OTLP requests that carry at least one resource with \"job\" or \"instance\" as a resource attribute key.",
            ),
            &["user"],
        )
        .ok();
        let otlp_array_lengths = HistogramVec::new(
            native_opts(
                "cortex_distributor_otlp_array_lengths",
                "Number of elements in the arrays of OTLP requests.",
            ),
            &["field"],
        )
        .ok();
        register(registry, &uncompressed_body_size);
        register(registry, &compression_ratio);
        register_counter(registry, &influx_request_counter);
        register(registry, &influx_uncompressed_body_size);
        register_counter(registry, &otlp_request_counter);
        register_counter(registry, &otlp_content_type_counter);
        register_counter(
            registry,
            &otlp_requests_with_job_or_instance_resource_attribute,
        );
        register(registry, &otlp_array_lengths);
        Self {
            uncompressed_body_size,
            compression_ratio,
            influx_request_counter,
            influx_uncompressed_body_size,
            otlp_request_counter,
            otlp_content_type_counter,
            otlp_requests_with_job_or_instance_resource_attribute,
            otlp_array_lengths,
        }
    }

    pub fn inc_influx_request(&self, user: &str) {
        if let Some(counter) = &self.influx_request_counter {
            counter.with_label_values(&[user]).inc();
        }
    }

    pub fn observe_influx_uncompressed_body_size(&self, user: &str, size: f64) {
        if let Some(hist) = &self.influx_uncompressed_body_size {
            hist.with_label_values(&[user]).observe(size);
        }
    }

    pub fn inc_otlp_request(&self, user: &str) {
        if let Some(counter) = &self.otlp_request_counter {
            counter.with_label_values(&[user]).inc();
        }
    }

    pub fn inc_otlp_request_with_job_or_instance_resource_attribute(&self, user: &str) {
        if let Some(counter) = &self.otlp_requests_with_job_or_instance_resource_attribute {
            counter.with_label_values(&[user]).inc();
        }
    }

    pub fn inc_otlp_content_type(&self, content_type: &str) {
        if let Some(counter) = &self.otlp_content_type_counter {
            counter.with_label_values(&[content_type]).inc();
        }
    }

    pub fn observe_otlp_array_lengths(&self, field: &str, length: usize) {
        if let Some(hist) = &self.otlp_array_lengths {
            hist.with_label_values(&[field]).observe(length as f64);
        }
    }

    pub fn observe_request_body_size(
        &self,
        user: &str,
        handler: &str,
        uncompressed_size: i64,
        compressed_size: i64,
    ) {
        if compressed_size > 0 {
            if let Some(ratio) = &self.compression_ratio {
                ratio
                    .with_label_values(&[handler])
                    .observe(uncompressed_size as f64 / compressed_size as f64);
            }
        }
        if let Some(hist) = &self.uncompressed_body_size {
            hist.with_label_values(&[user, handler])
                .observe(uncompressed_size as f64);
        }
    }

    pub fn delete_user_metrics(&self, user: &str) {
        if let Some(counter) = &self.influx_request_counter {
            let _ = counter.remove_label_values(&[user]);
        }
        if let Some(hist) = &self.influx_uncompressed_body_size {
            hist.remove_label_values(&[user]);
        }
        if let Some(counter) = &self.otlp_request_counter {
            let _ = counter.remove_label_values(&[user]);
        }
        if let Some(counter) = &self.otlp_requests_with_job_or_instance_resource_attribute {
            let _ = counter.remove_label_values(&[user]);
        }
        if let Some(hist) = &self.uncompressed_body_size {
            hist.remove_label_values(&[user]);
        }
    }
}

fn register(registry: &Registry, collector: &Option<HistogramVec>) {
    if let Some(collector) = collector {
        let _ = registry.register(Box::new(collector.clone()));
    }
}

fn register_counter(registry: &Registry, collector: &Option<CounterVec>) {
    if let Some(collector) = collector {
        let _ = registry.register(Box::new(collector.clone()));
    }
}

/// Response body wrapper matching Go's http.Error headers.
pub fn go_http_error(status: u16, message: &str) -> Response<Vec<u8>> {
    let mut response = Response::new(Vec::new());
    *response.status_mut() =
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let headers = response.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    headers.insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    let mut body = message.as_bytes().to_vec();
    body.push(b'\n');
    *response.body_mut() = body;
    response
}

pub fn valid_utf8_message(message: &str) -> String {
    String::from_utf8_lossy(message.as_bytes()).into_owned()
}

fn log_push(
    logger: &dyn Logger,
    tenant: Option<&str>,
    level: LogLevel,
    msg: &str,
    err: &str,
    source_ips: Option<&str>,
) {
    let mut kvs = Vec::new();
    if let Some(tenant) = tenant {
        kvs.push(("user", LogValue::Str(tenant.into())));
    }
    kvs.push(("msg", LogValue::Str(msg.into())));
    kvs.push(("err", LogValue::Str(err.into())));
    if let Some(source_ips) = source_ips {
        kvs.push(("sourceIPs", LogValue::Str(source_ips.into())));
    }
    logger.log_values(level, &kvs);
}

/// isRemoteWrite2.
pub fn is_remote_write_2(headers: &HeaderMap) -> Result<bool, String> {
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if content_type.is_empty() {
        return Ok(false);
    }
    let mut parts = content_type.split(';');
    if parts.next() != Some(APP_PROTO_CONTENT_TYPE) {
        return Ok(false);
    }
    for parameter in parts {
        let parameter = parameter.trim();
        let pair: Vec<&str> = parameter.split('=').collect();
        if pair.len() != 2 {
            return Err(format!(
                "as per https://www.rfc-editor.org/rfc/rfc9110#parameter expected parameters to be key-values, got {parameter} in {content_type} content-type"
            ));
        }
        if pair[0] == "proto" {
            return match pair[1] {
                "prometheus.WriteRequest" => Ok(false),
                "io.prometheus.write.v2.Request" => Ok(true),
                _ => Err(format!(
                    "got {content_type} content type; expected prometheus.WriteRequest or io.prometheus.write.v2.Request"
                )),
            };
        }
    }
    Ok(false)
}

/// calculateRetryAfter.
pub fn calculate_retry_after(
    retry_attempt_header: &str,
    min_backoff: Duration,
    max_backoff: Duration,
) -> String {
    const JITTER_FACTOR: f64 = 0.5;

    let mut retry_attempt = retry_attempt_header.parse::<i64>().unwrap_or(1);
    if retry_attempt < 1 {
        retry_attempt = 1;
    }

    let mut delay_seconds =
        min_backoff.as_secs_f64() * 2f64.powf(retry_attempt.saturating_sub(1) as f64);
    delay_seconds = max_backoff.as_secs_f64().min(delay_seconds);
    let jitter_amount = (delay_seconds * JITTER_FACTOR) as i64;
    if jitter_amount > 0 {
        let random = rand::thread_rng().gen_range(0..=(jitter_amount.saturating_mul(2)));
        delay_seconds += (random - jitter_amount) as f64;
    }
    delay_seconds = max_backoff.as_secs_f64().min(delay_seconds);
    delay_seconds = min_backoff.as_secs_f64().max(delay_seconds);
    (delay_seconds as i64).to_string()
}

pub fn add_success_headers(headers: &mut HeaderMap, delay: Option<Duration>) {
    if let Some(delay) = delay {
        let ms = delay.as_secs_f64() * 1000.0;
        let rendered = go_format_float_v(ms);
        if let Ok(value) = HeaderValue::from_str(&format!("artificial_delay;dur={rendered}")) {
            headers.append(HeaderName::from_static("server-timing"), value);
        }
    }
}

pub fn add_error_headers(
    headers: &mut HeaderMap,
    err: &(dyn std::error::Error + 'static),
    retry_attempt: Option<&str>,
    response_code: u16,
    retry_cfg: &RetryConfig,
) {
    if is_do_not_log_error(err) {
        headers.insert(
            HeaderName::from_static("x-donotlogerror"),
            HeaderValue::from_static("true"),
        );
    }
    if (response_code == 429 || response_code / 100 == 5) && retry_cfg.enabled {
        let retry_seconds = calculate_retry_after(
            retry_attempt.unwrap_or(""),
            retry_cfg.min_backoff,
            retry_cfg.max_backoff,
        );
        if let Ok(value) = HeaderValue::from_str(&retry_seconds) {
            headers.insert(HeaderName::from_static("retry-after"), value);
        }
    }
}

/// toHTTPStatus.
pub fn to_http_status(err: &(dyn std::error::Error + 'static)) -> u16 {
    if mimir_common::errors::error_has_context_error(
        err,
        mimir_common::errors::ContextError::DeadlineExceeded,
    ) {
        return 500;
    }
    if let Some(status) = find_error_with_http_status_code(err) {
        return status;
    }
    if let Some(distributor_err) = find_distributor_error(err) {
        return error_cause_to_http_status_code(crate::errors::Error::cause(distributor_err));
    }
    500
}

pub fn to_otlp_grpc_http_status(err: &(dyn std::error::Error + 'static)) -> (i32, u16, bool) {
    if mimir_common::errors::error_has_context_error(
        err,
        mimir_common::errors::ContextError::DeadlineExceeded,
    ) {
        return (tonic::Code::Internal as i32, 503, false);
    }
    let Some(distributor_err) = find_distributor_error(err) else {
        return (tonic::Code::Internal as i32, 503, false);
    };
    let grpc = crate::errors::error_cause_to_grpc_status_code(crate::errors::Error::cause(
        distributor_err,
    )) as i32;
    let http = find_error_with_http_status_code(err).unwrap_or_else(|| {
        error_cause_to_http_status_code(crate::errors::Error::cause(distributor_err))
    });
    (
        grpc,
        http_retryable_to_otlp_retryable(http),
        distributor_err.is_soft(),
    )
}

pub fn http_retryable_to_otlp_retryable(status: u16) -> u16 {
    if status / 100 == 5 {
        let mask = status % 100;
        if mask <= 1 || mask > 4 {
            return 503;
        }
    }
    status
}

/// Tracks the distributor's per-instance inflight push byte budget.
///
/// Port of the byte-accounting part of Distributor.limitsMiddleware /
/// startPushRequest. A request is rejected when its compressed size (with the
/// upstream decompression estimate) would push the total over the limit.
#[derive(Debug)]
pub struct InflightBytesLimiter {
    limit: AtomicI64,
    inflight: AtomicI64,
}

impl InflightBytesLimiter {
    pub fn new(limit: i64, starting_inflight_bytes: i64) -> Self {
        Self {
            limit: AtomicI64::new(limit),
            inflight: AtomicI64::new(starting_inflight_bytes),
        }
    }

    pub fn start(
        &self,
        content_length: i64,
    ) -> Result<InflightBytesGuard<'_>, InstanceLimitsError> {
        let mut size = 0;
        if content_length > 0 {
            size = content_length;
            let current = self.inflight.fetch_add(size, Ordering::AcqRel) + size;
            if self.limit.load(Ordering::Acquire) > 0
                && current + 8 * content_length > self.limit.load(Ordering::Acquire)
            {
                self.inflight.fetch_sub(size, Ordering::AcqRel);
                return Err(err_max_inflight_requests_bytes_reached());
            }
        }
        Ok(InflightBytesGuard {
            limiter: self,
            size,
        })
    }

    fn finish(&self, size: i64) {
        if size > 0 {
            self.inflight.fetch_sub(size, Ordering::AcqRel);
        }
    }

    pub fn inflight(&self) -> i64 {
        self.inflight.load(Ordering::Acquire)
    }
}

#[derive(Debug)]
pub struct InflightBytesGuard<'a> {
    limiter: &'a InflightBytesLimiter,
    size: i64,
}

impl InflightBytesGuard<'_> {
    pub fn check_write_request(
        &mut self,
        write_request_size: i64,
    ) -> Result<(), InstanceLimitsError> {
        if self.size > 0 {
            return Ok(());
        }
        let current = self
            .limiter
            .inflight
            .fetch_add(write_request_size, Ordering::AcqRel)
            + write_request_size;
        if self.limiter.limit.load(Ordering::Acquire) > 0
            && current > self.limiter.limit.load(Ordering::Acquire)
        {
            self.limiter
                .inflight
                .fetch_sub(write_request_size, Ordering::AcqRel);
            return Err(err_max_inflight_requests_bytes_reached());
        }
        self.size = write_request_size;
        Ok(())
    }

    pub fn finish(mut self) {
        self.limiter.finish(self.size);
        self.size = 0;
    }
}

impl Drop for InflightBytesGuard<'_> {
    fn drop(&mut self) {
        self.limiter.finish(self.size);
    }
}

pub struct HandlerConfig<'a> {
    pub max_recv_msg_size: usize,
    pub allow_skip_label_name_validation: bool,
    pub allow_skip_label_count_validation: bool,
    pub limits: &'a dyn PushLimits,
    pub retry_cfg: RetryConfig,
    pub push_metrics: Option<&'a PushMetrics>,
    pub source_ips: Option<&'a str>,
    pub logger: Option<&'a dyn Logger>,
    /// Port of Distributor.outerMaybeDelayMiddleware: record the configured
    /// per-tenant artificial delay on successful pushes.
    pub artificial_delay: bool,
}

impl<'a> HandlerConfig<'a> {
    pub fn new(limits: &'a dyn PushLimits) -> Self {
        Self {
            max_recv_msg_size: 100 * 1024 * 1024,
            allow_skip_label_name_validation: false,
            allow_skip_label_count_validation: false,
            limits,
            retry_cfg: RetryConfig {
                enabled: false,
                min_backoff: Duration::ZERO,
                max_backoff: Duration::ZERO,
            },
            push_metrics: None,
            source_ips: None,
            logger: None,
            artificial_delay: true,
        }
    }
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

fn tenant_id(headers: &HeaderMap) -> Option<String> {
    mimir_common::tenant::extract_org_id_from_http_headers(headers).ok()
}

#[allow(clippy::too_many_arguments)]
fn parse_request(
    body: &[u8],
    content_encoding_snappy: bool,
    max_size: usize,
    content_length: i64,
    is_rw2: bool,
    skip_exemplars: bool,
    allow_skip_name: bool,
    allow_skip_count: bool,
    headers: &HeaderMap,
) -> Result<(WriteRequest, usize), PushError> {
    let uncompressed_size = if content_encoding_snappy {
        let decoded_len = snap::raw::decompress_len(body).map_err(|e| {
            Box::new(crate::errors::MessageError(format!(
                "getting snappy decoded length: {e}"
            ))) as PushError
        })?;
        if decoded_len > max_size {
            return Err(Box::new(DistributorMaxWriteMessageSizeError {
                compressed: 0,
                actual: decoded_len,
                limit: max_size,
            }));
        }
        let decoded = snap::raw::Decoder::new()
            .decompress_vec(body)
            .map_err(|e| {
                Box::new(crate::errors::MessageError(format!(
                    "decompress snappy: {e}"
                ))) as PushError
            })?;
        if decoded.len() > max_size {
            return Err(Box::new(DistributorMaxWriteMessageSizeError {
                compressed: 0,
                actual: decoded.len(),
                limit: max_size,
            }));
        }
        decoded
    } else {
        if body.len() > max_size {
            return Err(Box::new(DistributorMaxWriteMessageSizeError {
                compressed: 0,
                actual: body.len(),
                limit: max_size,
            }));
        }
        body.to_vec()
    };
    if content_length > 0 && content_length as usize > max_size {
        return Err(Box::new(DistributorMaxWriteMessageSizeError {
            compressed: content_length as usize,
            actual: 0,
            limit: max_size,
        }));
    }

    let mut req = PreallocWriteRequest {
        unmarshal_from_rw2: is_rw2,
        skip_unmarshaling_exemplars: skip_exemplars,
        ..Default::default()
    };
    req.unmarshal(&uncompressed_size)
        .map_err(|e| Box::new(crate::errors::MessageError(e.to_string())) as PushError)?;
    let mut write_request = req.write_request;
    let skip_label_name = allow_skip_name
        && write_request.skip_label_validation
        && header_str(headers, SKIP_LABEL_NAME_VALIDATION_HEADER) == Some("true");
    let skip_label_count = allow_skip_count
        && write_request.skip_label_count_validation
        && header_str(headers, SKIP_LABEL_COUNT_VALIDATION_HEADER) == Some("true");
    write_request.skip_label_validation = skip_label_name;
    write_request.skip_label_count_validation = skip_label_count;
    Ok((write_request, uncompressed_size.len()))
}

/// Core handler, equivalent to the closure returned by Go's Handler.
pub fn handle_http_push(
    request: &HttpRequest<Vec<u8>>,
    cfg: &HandlerConfig<'_>,
    push: &PushFunc,
) -> Response<Vec<u8>> {
    let headers = request.headers();
    let tenant = tenant_id(headers);
    let is_rw2 = match is_remote_write_2(headers) {
        Ok(v) => v,
        Err(msg) => return go_http_error(400, &msg),
    };

    let content_length = headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);
    let body = request.body().clone();
    let skip_exemplars = tenant
        .as_deref()
        .map(|t| cfg.limits.max_global_exemplars_per_user(t) == 0)
        .unwrap_or(false);
    let content_encoding_snappy = header_str(headers, "content-encoding")
        .map(|v| v.eq_ignore_ascii_case("snappy"))
        .unwrap_or(true);
    let allow_name = cfg.allow_skip_label_name_validation;
    let allow_count = cfg.allow_skip_label_count_validation;
    let max_size = cfg.max_recv_msg_size;
    let headers_for_supplier = headers.clone();
    let metrics = cfg.push_metrics.cloned();
    let tenant_for_supplier = tenant.clone();
    let logger = cfg.logger;
    let source_ips = cfg.source_ips;

    let supplier: crate::request::SupplierFunc = Box::new(move || {
        let result = parse_request(
            &body,
            content_encoding_snappy,
            max_size,
            content_length,
            is_rw2,
            skip_exemplars,
            allow_name,
            allow_count,
            &headers_for_supplier,
        );
        match result {
            Ok((req, size)) => {
                if let (Some(metrics), Some(tenant)) = (&metrics, tenant_for_supplier.as_deref()) {
                    metrics.observe_request_body_size(tenant, "push", size as i64, content_length);
                }
                (Some(req), None, size, None)
            }
            Err(err) => {
                let text = match http_response_from_error(err.as_ref()) {
                    Some(resp) => String::from_utf8_lossy(&resp.body).into_owned(),
                    None => err.to_string(),
                };
                (None, None, 0, Some(text))
            }
        }
    });

    let mut req = Request::new(supplier);
    req.content_length = content_length;

    let started = Instant::now();
    let mut response = Response::new(Vec::new());
    match push(&mut req) {
        Ok(()) => {
            if cfg.artificial_delay {
                if let Some(tenant) = tenant.as_deref() {
                    let delay = cfg.limits.ingestion_artificial_delay(tenant);
                    if !delay.is_zero() {
                        req.artificial_delay = Some(delay.saturating_sub(started.elapsed()));
                    }
                }
            }
            if is_rw2 {
                let stats = WriteResponseStats::default();
                if let Ok(value) = HeaderValue::from_str(&stats.samples.to_string()) {
                    response
                        .headers_mut()
                        .insert(HeaderName::from_static(RW20_WRITTEN_SAMPLES_HEADER), value);
                }
                if let Ok(value) = HeaderValue::from_str(&stats.histograms.to_string()) {
                    response.headers_mut().insert(
                        HeaderName::from_static(RW20_WRITTEN_HISTOGRAMS_HEADER),
                        value,
                    );
                }
                if let Ok(value) = HeaderValue::from_str(&stats.exemplars.to_string()) {
                    response.headers_mut().insert(
                        HeaderName::from_static(RW20_WRITTEN_EXEMPLARS_HEADER),
                        value,
                    );
                }
            }
            add_success_headers(response.headers_mut(), req.artificial_delay);
            *response.status_mut() = StatusCode::OK;
            req.clean_up();
        }
        Err(err) => {
            req.clean_up();
            if mimir_common::errors::error_has_context_error(
                err.as_ref(),
                mimir_common::errors::ContextError::Canceled,
            ) {
                if let Some(logger) = logger {
                    log_push(
                        logger,
                        tenant.as_deref(),
                        LogLevel::Warn,
                        "push request canceled",
                        &err.to_string(),
                        None,
                    );
                }
                return go_http_error(STATUS_CLIENT_CLOSED_REQUEST, &err.to_string());
            }
            let (code, message) = match http_response_from_error(err.as_ref()) {
                Some(resp) => (
                    resp.code as u16,
                    String::from_utf8_lossy(&resp.body).into_owned(),
                ),
                None => (to_http_status(err.as_ref()), err.to_string()),
            };
            if code != 202 {
                let retry_attempt = header_str(headers, "retry-attempt");
                add_error_headers(
                    response.headers_mut(),
                    err.as_ref(),
                    retry_attempt,
                    code,
                    &cfg.retry_cfg,
                );
                if let Some(logger) = logger {
                    let mut attrs = Vec::new();
                    if let Some(source_ips) = source_ips {
                        attrs.push(("sourceIPs", LogValue::Str(source_ips.into())));
                    }
                    attrs.push(("httpCode", LogValue::U64(code as u64)));
                    attrs.push(("err", LogValue::Str(err.to_string().into())));
                    if code / 100 == 4 {
                        attrs.push(("insight", LogValue::Bool(true)));
                    }
                    if let Some(attempt) = retry_attempt.and_then(|v| v.parse::<i64>().ok()) {
                        if attempt > 0 {
                            attrs.push(("retryAttempt", LogValue::I64(attempt)));
                        }
                    }
                    let mut kvs = Vec::new();
                    if let Some(tenant) = tenant.as_deref() {
                        kvs.push(("user", LogValue::Str(tenant.into())));
                    }
                    kvs.push((
                        "msg",
                        LogValue::Str(
                            "detected an error while ingesting Prometheus remote-write request (the request may have been partially ingested)"
                                .into(),
                        ),
                    ));
                    kvs.extend(attrs);
                    logger.log_values(LogLevel::Error, &kvs);
                }
            }
            let _ = source_ips;
            let mut error_response = go_http_error(code, &valid_utf8_message(&message));
            error_response
                .headers_mut()
                .extend(response.headers_mut().drain());
            return error_response;
        }
    }
    response
}

/// Convenience function mirroring Go's Handler(...).
pub fn handler<'a>(
    limits: &'a dyn PushLimits,
    retry_cfg: RetryConfig,
    push: PushFunc,
) -> impl Fn(&HttpRequest<Vec<u8>>) -> Response<Vec<u8>> + 'a {
    move |request| {
        let cfg = HandlerConfig {
            limits,
            retry_cfg: retry_cfg.clone(),
            ..HandlerConfig::new(limits)
        };
        handle_http_push(request, &cfg, &push)
    }
}

pub fn extract_http_response_from_status(
    status: &tonic::Status,
) -> Option<httpgrpcpb::HttpResponse> {
    grpcutilpb::extract_http_response(status)
}

pub fn wrap_do_not_log<E: std::error::Error + Send + Sync + 'static>(err: E) -> DoNotLogError<E> {
    DoNotLogError(err)
}

pub fn as_error_with_status(err: &ErrorWithStatus) -> &ErrorWithStatus {
    err
}

#[allow(dead_code)]
fn _assert_error_traits(_err: &dyn std::error::Error) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_config_validation_matches_upstream() {
        let default_cfg = RetryConfig::default();
        assert!(default_cfg.validate().is_ok());
        assert_eq!(
            RetryConfig {
                enabled: true,
                min_backoff: Duration::ZERO,
                max_backoff: Duration::from_secs(3),
            }
            .validate(),
            Err("min-backoff should be greater than or equal to 1s")
        );
        assert_eq!(
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(3),
                max_backoff: Duration::ZERO,
            }
            .validate(),
            Err("max-backoff should be greater than or equal to 1s")
        );
    }

    #[test]
    fn retry_after_is_clamped_to_backoff_range() {
        for attempt in ["", "nope", "-1", "1", "2", "3", "9223372036854775807"] {
            let value =
                calculate_retry_after(attempt, Duration::from_secs(2), Duration::from_secs(8))
                    .parse::<i64>()
                    .unwrap_or_else(|_| panic!("invalid retry-after for {attempt:?}"));
            assert!((1..=8).contains(&value), "{attempt:?}: {value}");
        }
    }

    #[test]
    fn remote_write_content_type_detection_matches_upstream() {
        let mut headers = HeaderMap::new();
        assert!(!is_remote_write_2(&headers).unwrap_or(true));
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static(
                "application/x-protobuf; proto=io.prometheus.write.v2.Request",
            ),
        );
        assert!(is_remote_write_2(&headers).unwrap_or(false));
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-protobuf; proto=unknown"),
        );
        assert!(is_remote_write_2(&headers).is_err());
    }

    #[test]
    fn success_headers_render_artificial_delay() {
        let mut headers = HeaderMap::new();
        add_success_headers(&mut headers, Some(Duration::from_millis(500)));
        assert_eq!(
            headers.get("server-timing").and_then(|v| v.to_str().ok()),
            Some("artificial_delay;dur=500")
        );
        let mut empty = HeaderMap::new();
        add_success_headers(&mut empty, None);
        assert!(empty.is_empty());
    }
}

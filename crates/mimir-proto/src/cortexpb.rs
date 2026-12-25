//! Ported from github.com/grafana/mimir/pkg/mimirpb/mimir.proto and errors.go

use bytes::Bytes;

#[derive(Clone, PartialEq, prost::Message)]
pub struct WriteRequest {
    #[prost(message, repeated, tag = "1")]
    pub timeseries: Vec<TimeSeries>,
    #[prost(enumeration = "write_request::SourceEnum", tag = "2")]
    pub source: i32,
    #[prost(message, repeated, tag = "3")]
    pub metadata: Vec<MetricMetadata>,
    #[prost(string, repeated, tag = "4")]
    pub symbols_rw2: Vec<String>,
    #[prost(message, repeated, tag = "5")]
    pub timeseries_rw2: Vec<TimeSeriesRw2>,
    #[prost(bool, tag = "1000")]
    pub skip_label_validation: bool,
    #[prost(bool, tag = "1001")]
    pub skip_label_count_validation: bool,
}

pub mod write_request {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum SourceEnum {
        Api = 0,
        Rule = 1,
        Otlp = 2,
    }

    impl SourceEnum {
        pub fn as_str_name(&self) -> &'static str {
            match self {
                SourceEnum::Api => "API",
                SourceEnum::Rule => "RULE",
                SourceEnum::Otlp => "OTLP",
            }
        }

        pub fn from_str_name(value: &str) -> Option<Self> {
            match value {
                "API" => Some(Self::Api),
                "RULE" => Some(Self::Rule),
                "OTLP" => Some(Self::Otlp),
                _ => None,
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct WriteResponse {}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ErrorCause {
    Unknown = 0,
    ReplicasDidNotMatch = 1,
    TooManyClusters = 2,
    BadData = 3,
    IngestionRateLimited = 4,
    RequestRateLimited = 5,
    InstanceLimit = 6,
    ServiceUnavailable = 7,
    TsdbUnavailable = 8,
    TooBusy = 9,
    CircuitBreakerOpen = 10,
    MethodNotAllowed = 11,
    TenantLimit = 12,
    ActiveSeriesLimited = 13,
}

impl ErrorCause {
    pub fn as_str_name(&self) -> &'static str {
        match self {
            ErrorCause::Unknown => "ERROR_CAUSE_UNKNOWN",
            ErrorCause::ReplicasDidNotMatch => "ERROR_CAUSE_REPLICAS_DID_NOT_MATCH",
            ErrorCause::TooManyClusters => "ERROR_CAUSE_TOO_MANY_CLUSTERS",
            ErrorCause::BadData => "ERROR_CAUSE_BAD_DATA",
            ErrorCause::IngestionRateLimited => "ERROR_CAUSE_INGESTION_RATE_LIMITED",
            ErrorCause::RequestRateLimited => "ERROR_CAUSE_REQUEST_RATE_LIMITED",
            ErrorCause::InstanceLimit => "ERROR_CAUSE_INSTANCE_LIMIT",
            ErrorCause::ServiceUnavailable => "ERROR_CAUSE_SERVICE_UNAVAILABLE",
            ErrorCause::TsdbUnavailable => "ERROR_CAUSE_TSDB_UNAVAILABLE",
            ErrorCause::TooBusy => "ERROR_CAUSE_TOO_BUSY",
            ErrorCause::CircuitBreakerOpen => "ERROR_CAUSE_CIRCUIT_BREAKER_OPEN",
            ErrorCause::MethodNotAllowed => "ERROR_CAUSE_METHOD_NOT_ALLOWED",
            ErrorCause::TenantLimit => "ERROR_CAUSE_TENANT_LIMIT",
            ErrorCause::ActiveSeriesLimited => "ERROR_CAUSE_ACTIVE_SERIES_LIMITED",
        }
    }

    pub fn from_str_name(value: &str) -> Option<Self> {
        match value {
            "ERROR_CAUSE_UNKNOWN" => Some(Self::Unknown),
            "ERROR_CAUSE_REPLICAS_DID_NOT_MATCH" => Some(Self::ReplicasDidNotMatch),
            "ERROR_CAUSE_TOO_MANY_CLUSTERS" => Some(Self::TooManyClusters),
            "ERROR_CAUSE_BAD_DATA" => Some(Self::BadData),
            "ERROR_CAUSE_INGESTION_RATE_LIMITED" => Some(Self::IngestionRateLimited),
            "ERROR_CAUSE_REQUEST_RATE_LIMITED" => Some(Self::RequestRateLimited),
            "ERROR_CAUSE_INSTANCE_LIMIT" => Some(Self::InstanceLimit),
            "ERROR_CAUSE_SERVICE_UNAVAILABLE" => Some(Self::ServiceUnavailable),
            "ERROR_CAUSE_TSDB_UNAVAILABLE" => Some(Self::TsdbUnavailable),
            "ERROR_CAUSE_TOO_BUSY" => Some(Self::TooBusy),
            "ERROR_CAUSE_CIRCUIT_BREAKER_OPEN" => Some(Self::CircuitBreakerOpen),
            "ERROR_CAUSE_METHOD_NOT_ALLOWED" => Some(Self::MethodNotAllowed),
            "ERROR_CAUSE_TENANT_LIMIT" => Some(Self::TenantLimit),
            "ERROR_CAUSE_ACTIVE_SERIES_LIMITED" => Some(Self::ActiveSeriesLimited),
            _ => None,
        }
    }
}

/// Ported from `IsClientErrorCause` in `pkg/mimirpb/errors.go`.
pub fn is_client_error_cause(cause: ErrorCause) -> bool {
    matches!(cause, ErrorCause::BadData | ErrorCause::TenantLimit)
}

/// Ported from `IsClientError` in `pkg/mimirpb/errors.go`.
///
/// Returns `true` if `status` represents a gRPC or `httpgrpc` 4xx status code,
/// or carries `cortexpb::ErrorDetails` with a client error cause (`BadData` or `TenantLimit`).
pub fn is_client_error(status: &tonic::Status) -> bool {
    if let Some(resp) = crate::grpcutilpb::extract_http_response(status) {
        if resp.code / 100 == 4 {
            return true;
        }
    }
    if let Some(raw_code) = status
        .metadata()
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<i32>().ok())
    {
        if raw_code / 100 == 4 {
            return true;
        }
    }
    if !status.details().is_empty() {
        if let Ok(rpc_status) = crate::grpcutilpb::decode_status_details(status) {
            if rpc_status.code / 100 == 4 {
                return true;
            }
            for any in &rpc_status.details {
                if let Some(Ok(err_details)) = crate::grpcutilpb::unpack_any::<ErrorDetails>(
                    any,
                    crate::grpcutilpb::CORTEXPB_ERROR_DETAILS_TYPE_URL,
                ) {
                    if let Ok(cause) = ErrorCause::try_from(err_details.cause) {
                        return is_client_error_cause(cause);
                    }
                    return false;
                }
            }
        }
    }
    false
}

/// Ported from `IsClientError` in `pkg/mimirpb/errors.go` for generic Rust errors.
pub fn is_client_error_err(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        if let Some(status) = e.downcast_ref::<tonic::Status>() {
            return is_client_error(status);
        }
        cur = e.source();
    }
    false
}

#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct ErrorDetails {
    #[prost(enumeration = "ErrorCause", tag = "1")]
    pub cause: i32,
    #[prost(bool, tag = "2")]
    pub soft: bool,
    #[prost(int64, tag = "3")]
    pub rejected_samples: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct TimeSeries {
    #[prost(message, repeated, tag = "1")]
    pub labels: Vec<LabelPair>,
    #[prost(message, repeated, tag = "2")]
    pub samples: Vec<Sample>,
    #[prost(message, repeated, tag = "3")]
    pub exemplars: Vec<Exemplar>,
    #[prost(message, repeated, tag = "4")]
    pub histograms: Vec<Histogram>,
    #[prost(int64, tag = "6")]
    pub created_timestamp: i64,
}

#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub struct LabelPair {
    #[prost(bytes = "bytes", tag = "1")]
    pub name: Bytes,
    #[prost(bytes = "bytes", tag = "2")]
    pub value: Bytes,
}

#[inline]
fn from_utf8_compat(bytes: &[u8]) -> Result<&str, std::str::Utf8Error> {
    match simdutf8::basic::from_utf8(bytes) {
        Ok(s) => Ok(s),
        Err(_) => std::str::from_utf8(bytes),
    }
}

impl LabelPair {
    pub fn from_strs(name: impl AsRef<str>, value: impl AsRef<str>) -> Self {
        Self {
            name: Bytes::copy_from_slice(name.as_ref().as_bytes()),
            value: Bytes::copy_from_slice(value.as_ref().as_bytes()),
        }
    }

    pub fn from_static(name: &'static str, value: &'static str) -> Self {
        Self {
            name: Bytes::from_static(name.as_bytes()),
            value: Bytes::from_static(value.as_bytes()),
        }
    }

    pub fn name_str(&self) -> Result<&str, std::str::Utf8Error> {
        from_utf8_compat(&self.name)
    }

    pub fn value_str(&self) -> Result<&str, std::str::Utf8Error> {
        from_utf8_compat(&self.value)
    }
}

#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct Sample {
    #[prost(double, tag = "1")]
    pub value: f64,
    #[prost(int64, tag = "2")]
    pub timestamp_ms: i64,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct MetricMetadata {
    #[prost(enumeration = "metric_metadata::MetricType", tag = "1")]
    pub r#type: i32,
    #[prost(string, tag = "2")]
    pub metric_family_name: String,
    #[prost(string, tag = "4")]
    pub help: String,
    #[prost(string, tag = "5")]
    pub unit: String,
}

pub mod metric_metadata {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum MetricType {
        Unknown = 0,
        Counter = 1,
        Gauge = 2,
        Histogram = 3,
        Gaugehistogram = 4,
        Summary = 5,
        Info = 6,
        Stateset = 7,
    }

    impl MetricType {
        pub fn as_str_name(&self) -> &'static str {
            match self {
                MetricType::Unknown => "UNKNOWN",
                MetricType::Counter => "COUNTER",
                MetricType::Gauge => "GAUGE",
                MetricType::Histogram => "HISTOGRAM",
                MetricType::Gaugehistogram => "GAUGEHISTOGRAM",
                MetricType::Summary => "SUMMARY",
                MetricType::Info => "INFO",
                MetricType::Stateset => "STATESET",
            }
        }

        pub fn from_str_name(value: &str) -> Option<Self> {
            match value {
                "UNKNOWN" => Some(Self::Unknown),
                "COUNTER" => Some(Self::Counter),
                "GAUGE" => Some(Self::Gauge),
                "HISTOGRAM" => Some(Self::Histogram),
                "GAUGEHISTOGRAM" => Some(Self::Gaugehistogram),
                "SUMMARY" => Some(Self::Summary),
                "INFO" => Some(Self::Info),
                "STATESET" => Some(Self::Stateset),
                _ => None,
            }
        }
    }
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Metric {
    #[prost(message, repeated, tag = "1")]
    pub labels: Vec<LabelPair>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Exemplar {
    #[prost(message, repeated, tag = "1")]
    pub labels: Vec<LabelPair>,
    #[prost(double, tag = "2")]
    pub value: f64,
    #[prost(int64, tag = "3")]
    pub timestamp_ms: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Histogram {
    #[prost(double, tag = "3")]
    pub sum: f64,
    #[prost(sint32, tag = "4")]
    pub schema: i32,
    #[prost(double, tag = "5")]
    pub zero_threshold: f64,
    #[prost(message, repeated, tag = "8")]
    pub negative_spans: Vec<BucketSpan>,
    #[prost(sint64, repeated, tag = "9")]
    pub negative_deltas: Vec<i64>,
    #[prost(double, repeated, tag = "10")]
    pub negative_counts: Vec<f64>,
    #[prost(message, repeated, tag = "11")]
    pub positive_spans: Vec<BucketSpan>,
    #[prost(sint64, repeated, tag = "12")]
    pub positive_deltas: Vec<i64>,
    #[prost(double, repeated, tag = "13")]
    pub positive_counts: Vec<f64>,
    #[prost(enumeration = "histogram::ResetHint", tag = "14")]
    pub reset_hint: i32,
    #[prost(int64, tag = "15")]
    pub timestamp: i64,
    #[prost(double, repeated, tag = "16")]
    pub custom_values: Vec<f64>,
    #[prost(oneof = "histogram::Count", tags = "1, 2")]
    pub count: Option<histogram::Count>,
    #[prost(oneof = "histogram::ZeroCount", tags = "6, 7")]
    pub zero_count: Option<histogram::ZeroCount>,
}

impl Histogram {
    pub fn is_float_histogram(&self) -> bool {
        matches!(self.count, Some(histogram::Count::CountFloat(_)))
    }

    pub fn is_gauge(&self) -> bool {
        self.reset_hint == histogram::ResetHint::Gauge as i32
    }
}

pub mod histogram {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum ResetHint {
        Unknown = 0,
        Yes = 1,
        No = 2,
        Gauge = 3,
    }

    impl ResetHint {
        pub fn as_str_name(&self) -> &'static str {
            match self {
                ResetHint::Unknown => "UNKNOWN",
                ResetHint::Yes => "YES",
                ResetHint::No => "NO",
                ResetHint::Gauge => "GAUGE",
            }
        }

        pub fn from_str_name(value: &str) -> Option<Self> {
            match value {
                "UNKNOWN" => Some(Self::Unknown),
                "YES" => Some(Self::Yes),
                "NO" => Some(Self::No),
                "GAUGE" => Some(Self::Gauge),
                _ => None,
            }
        }
    }

    #[derive(Clone, Copy, PartialEq, prost::Oneof)]
    pub enum Count {
        #[prost(uint64, tag = "1")]
        CountInt(u64),
        #[prost(double, tag = "2")]
        CountFloat(f64),
    }

    #[derive(Clone, Copy, PartialEq, prost::Oneof)]
    pub enum ZeroCount {
        #[prost(uint64, tag = "6")]
        ZeroCountInt(u64),
        #[prost(double, tag = "7")]
        ZeroCountFloat(f64),
    }
}

#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct FloatSample {
    #[prost(double, tag = "1")]
    pub value: f64,
    #[prost(int64, tag = "2")]
    pub timestamp_ms: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct FloatHistogram {
    #[prost(double, tag = "2")]
    pub count: f64,
    #[prost(double, tag = "3")]
    pub sum: f64,
    #[prost(sint32, tag = "4")]
    pub schema: i32,
    #[prost(double, tag = "5")]
    pub zero_threshold: f64,
    #[prost(double, tag = "7")]
    pub zero_count: f64,
    #[prost(message, repeated, tag = "8")]
    pub negative_spans: Vec<BucketSpan>,
    #[prost(double, repeated, tag = "10")]
    pub negative_buckets: Vec<f64>,
    #[prost(message, repeated, tag = "11")]
    pub positive_spans: Vec<BucketSpan>,
    #[prost(double, repeated, tag = "13")]
    pub positive_buckets: Vec<f64>,
    #[prost(uint32, tag = "14")]
    pub counter_reset_hint: u32,
    #[prost(double, repeated, tag = "16")]
    pub custom_values: Vec<f64>,
}

#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct BucketSpan {
    #[prost(sint32, tag = "1")]
    pub offset: i32,
    #[prost(uint32, tag = "2")]
    pub length: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct FloatHistogramPair {
    #[prost(message, optional, tag = "1")]
    pub histogram: Option<FloatHistogram>,
    #[prost(int64, tag = "2")]
    pub timestamp_ms: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SampleHistogram {
    #[prost(double, tag = "1")]
    pub count: f64,
    #[prost(double, tag = "2")]
    pub sum: f64,
    #[prost(message, repeated, tag = "3")]
    pub buckets: Vec<HistogramBucket>,
}

#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct HistogramBucket {
    #[prost(int32, tag = "1")]
    pub boundaries: i32,
    #[prost(double, tag = "2")]
    pub lower: f64,
    #[prost(double, tag = "3")]
    pub upper: f64,
    #[prost(double, tag = "4")]
    pub count: f64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SampleHistogramPair {
    #[prost(message, optional, tag = "1")]
    pub histogram: Option<SampleHistogram>,
    #[prost(int64, tag = "2")]
    pub timestamp: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum QueryStatus {
    Error = 0,
    Success = 1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum QueryErrorType {
    None = 0,
    Timeout = 1,
    Canceled = 2,
    Execution = 3,
    BadData = 4,
    Internal = 5,
    Unavailable = 6,
    NotFound = 7,
    NotAcceptable = 8,
    TooManyRequests = 9,
    TooLargeEntry = 10,
    CostLimit = 11,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct QueryResponse {
    #[prost(enumeration = "QueryStatus", tag = "1")]
    pub status: i32,
    #[prost(enumeration = "QueryErrorType", tag = "2")]
    pub error_type: i32,
    #[prost(string, tag = "3")]
    pub error: String,
    #[prost(string, repeated, tag = "8")]
    pub warnings: Vec<String>,
    #[prost(string, repeated, tag = "9")]
    pub infos: Vec<String>,
    #[prost(oneof = "query_response::Data", tags = "4, 5, 6, 7")]
    pub data: Option<query_response::Data>,
}

pub mod query_response {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Data {
        #[prost(message, tag = "4")]
        String(super::StringData),
        #[prost(message, tag = "5")]
        Vector(super::VectorData),
        #[prost(message, tag = "6")]
        Scalar(super::ScalarData),
        #[prost(message, tag = "7")]
        Matrix(super::MatrixData),
    }
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct StringData {
    #[prost(string, tag = "1")]
    pub value: String,
    #[prost(int64, tag = "2")]
    pub timestamp_ms: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct VectorData {
    #[prost(message, repeated, tag = "1")]
    pub samples: Vec<VectorSample>,
    #[prost(message, repeated, tag = "2")]
    pub histograms: Vec<VectorHistogram>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct VectorSample {
    #[prost(string, repeated, tag = "1")]
    pub metric: Vec<String>,
    #[prost(double, tag = "2")]
    pub value: f64,
    #[prost(int64, tag = "3")]
    pub timestamp_ms: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct VectorHistogram {
    #[prost(string, repeated, tag = "1")]
    pub metric: Vec<String>,
    #[prost(message, optional, tag = "2")]
    pub histogram: Option<FloatHistogram>,
    #[prost(int64, tag = "3")]
    pub timestamp_ms: i64,
}

#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct ScalarData {
    #[prost(double, tag = "1")]
    pub value: f64,
    #[prost(int64, tag = "2")]
    pub timestamp_ms: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct MatrixData {
    #[prost(message, repeated, tag = "1")]
    pub series: Vec<MatrixSeries>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct MatrixSeries {
    #[prost(string, repeated, tag = "1")]
    pub metric: Vec<String>,
    #[prost(message, repeated, tag = "2")]
    pub samples: Vec<FloatSample>,
    #[prost(message, repeated, tag = "3")]
    pub histograms: Vec<FloatHistogramPair>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct WriteRequestRw2 {
    #[prost(string, repeated, tag = "4")]
    pub symbols: Vec<String>,
    #[prost(message, repeated, tag = "5")]
    pub timeseries: Vec<TimeSeriesRw2>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct TimeSeriesRw2 {
    #[prost(uint32, repeated, tag = "1")]
    pub labels_refs: Vec<u32>,
    #[prost(message, repeated, tag = "2")]
    pub samples: Vec<Sample>,
    #[prost(message, repeated, tag = "3")]
    pub histograms: Vec<Histogram>,
    #[prost(message, repeated, tag = "4")]
    pub exemplars: Vec<ExemplarRw2>,
    #[prost(message, optional, tag = "5")]
    pub metadata: Option<MetadataRw2>,
    #[prost(int64, tag = "6")]
    pub created_timestamp: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ExemplarRw2 {
    #[prost(uint32, repeated, tag = "1")]
    pub labels_refs: Vec<u32>,
    #[prost(double, tag = "2")]
    pub value: f64,
    #[prost(int64, tag = "3")]
    pub timestamp: i64,
}

#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct MetadataRw2 {
    #[prost(enumeration = "metadata_rw2::MetricType", tag = "1")]
    pub r#type: i32,
    #[prost(uint32, tag = "3")]
    pub help_ref: u32,
    #[prost(uint32, tag = "4")]
    pub unit_ref: u32,
}

pub mod metadata_rw2 {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum MetricType {
        Unspecified = 0,
        Counter = 1,
        Gauge = 2,
        Histogram = 3,
        Gaugehistogram = 4,
        Summary = 5,
        Info = 6,
        Stateset = 7,
    }

    impl MetricType {
        pub fn as_str_name(&self) -> &'static str {
            match self {
                MetricType::Unspecified => "METRIC_TYPE_UNSPECIFIED",
                MetricType::Counter => "METRIC_TYPE_COUNTER",
                MetricType::Gauge => "METRIC_TYPE_GAUGE",
                MetricType::Histogram => "METRIC_TYPE_HISTOGRAM",
                MetricType::Gaugehistogram => "METRIC_TYPE_GAUGEHISTOGRAM",
                MetricType::Summary => "METRIC_TYPE_SUMMARY",
                MetricType::Info => "METRIC_TYPE_INFO",
                MetricType::Stateset => "METRIC_TYPE_STATESET",
            }
        }

        pub fn from_str_name(value: &str) -> Option<Self> {
            match value {
                "METRIC_TYPE_UNSPECIFIED" => Some(Self::Unspecified),
                "METRIC_TYPE_COUNTER" => Some(Self::Counter),
                "METRIC_TYPE_GAUGE" => Some(Self::Gauge),
                "METRIC_TYPE_HISTOGRAM" => Some(Self::Histogram),
                "METRIC_TYPE_GAUGEHISTOGRAM" => Some(Self::Gaugehistogram),
                "METRIC_TYPE_SUMMARY" => Some(Self::Summary),
                "METRIC_TYPE_INFO" => Some(Self::Info),
                "METRIC_TYPE_STATESET" => Some(Self::Stateset),
                _ => None,
            }
        }
    }
}

pub type WriteRequestRW2 = WriteRequestRw2;
pub type TimeSeriesRW2 = TimeSeriesRw2;
pub type ExemplarRW2 = ExemplarRw2;
pub type MetadataRW2 = MetadataRw2;

pub const MINIMUM_HISTOGRAM_SCHEMA: i32 = -4;
pub const MAXIMUM_HISTOGRAM_SCHEMA: i32 = 8;
pub const NATIVE_HISTOGRAMS_WITH_CUSTOM_BUCKETS_SCHEMA: i32 = -53;

pub const QUERY_RESPONSE_MIME_TYPE_TYPE: &str = "application";
pub const QUERY_RESPONSE_MIME_TYPE_SUB_TYPE: &str = "vnd.mimir.queryresponse+protobuf";
pub const QUERY_RESPONSE_MIME_TYPE: &str = "application/vnd.mimir.queryresponse+protobuf";

/// One `TimeSeries` entry in `PreallocWriteRequestMessage`: either cached unmodified RW1 wire
/// bytes (Go `PreallocTimeseries.marshalledData`) or a regular `TimeSeries` encoded normally.
#[derive(Clone, Debug, PartialEq)]
pub enum PreallocSeriesWire {
    Raw(Bytes),
    Owned(TimeSeries),
}

/// Outbound `WriteRequest` wrapper that emits cached unmodified RW1 `TimeSeries` wire bytes
/// verbatim on field 1, matching Go `PreallocTimeseries.MarshalToSizedBuffer`
/// (`pkg/mimirpb/timeseries.go:309-315`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PreallocWriteRequestMessage {
    pub timeseries: Vec<PreallocSeriesWire>,
    pub source: i32,
    pub metadata: Vec<MetricMetadata>,
    pub skip_label_validation: bool,
    pub skip_label_count_validation: bool,
}

impl prost::Message for PreallocWriteRequestMessage {
    fn encode_raw(&self, buf: &mut impl prost::bytes::BufMut)
    where
        Self: Sized,
    {
        for ts in &self.timeseries {
            match ts {
                PreallocSeriesWire::Raw(raw) => {
                    prost::encoding::encode_key(1, prost::encoding::WireType::LengthDelimited, buf);
                    prost::encoding::encode_varint(raw.len() as u64, buf);
                    buf.put_slice(raw);
                }
                PreallocSeriesWire::Owned(ts) => {
                    prost::encoding::message::encode(1, ts, buf);
                }
            }
        }
        if self.source != 0 {
            prost::encoding::int32::encode(2, &self.source, buf);
        }
        for m in &self.metadata {
            prost::encoding::message::encode(3, m, buf);
        }
        if self.skip_label_validation {
            prost::encoding::bool::encode(1000, &self.skip_label_validation, buf);
        }
        if self.skip_label_count_validation {
            prost::encoding::bool::encode(1001, &self.skip_label_count_validation, buf);
        }
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: prost::encoding::WireType,
        buf: &mut impl prost::bytes::Buf,
        ctx: prost::encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError>
    where
        Self: Sized,
    {
        match tag {
            1 => {
                let mut ts = TimeSeries::default();
                prost::encoding::message::merge(wire_type, &mut ts, buf, ctx)?;
                self.timeseries.push(PreallocSeriesWire::Owned(ts));
                Ok(())
            }
            2 => prost::encoding::int32::merge(wire_type, &mut self.source, buf, ctx),
            3 => {
                let mut m = MetricMetadata::default();
                prost::encoding::message::merge(wire_type, &mut m, buf, ctx)?;
                self.metadata.push(m);
                Ok(())
            }
            1000 => {
                prost::encoding::bool::merge(wire_type, &mut self.skip_label_validation, buf, ctx)
            }
            1001 => prost::encoding::bool::merge(
                wire_type,
                &mut self.skip_label_count_validation,
                buf,
                ctx,
            ),
            _ => prost::encoding::skip_field(wire_type, tag, buf, ctx),
        }
    }

    fn encoded_len(&self) -> usize {
        let mut len = 0usize;
        for ts in &self.timeseries {
            match ts {
                PreallocSeriesWire::Raw(raw) => {
                    len += prost::encoding::key_len(1)
                        + prost::encoding::encoded_len_varint(raw.len() as u64)
                        + raw.len();
                }
                PreallocSeriesWire::Owned(ts) => {
                    len += prost::encoding::message::encoded_len(1, ts);
                }
            }
        }
        if self.source != 0 {
            len += prost::encoding::int32::encoded_len(2, &self.source);
        }
        for m in &self.metadata {
            len += prost::encoding::message::encoded_len(3, m);
        }
        if self.skip_label_validation {
            len += prost::encoding::bool::encoded_len(1000, &self.skip_label_validation);
        }
        if self.skip_label_count_validation {
            len += prost::encoding::bool::encoded_len(1001, &self.skip_label_count_validation);
        }
        len
    }

    fn clear(&mut self) {
        self.timeseries.clear();
        self.source = 0;
        self.metadata.clear();
        self.skip_label_validation = false;
        self.skip_label_count_validation = false;
    }
}

/// Encode-only outbound `WriteRequest` for one ingester that borrows the series and metadata of
/// a write request shared by every replica, mirroring Go where each per-ingester request holds
/// `[]PreallocTimeseries` pointers into the single decoded request (`pkg/distributor/distributor.go`
/// `send`) and marshals them in place (`PreallocTimeseries.MarshalToSizedBuffer`,
/// `pkg/mimirpb/timeseries.go:309-315`).
///
/// Encoding walks `indexes` and writes each entry straight out of `request`: cached unmodified RW1
/// wire bytes verbatim, otherwise the decoded `TimeSeries`. The bytes are identical to encoding
/// [`PreallocWriteRequestMessage`] (or `WriteRequest::for_indexes` when nothing is cached), but no
/// per-series `TimeSeries` or `Bytes` is cloned. Materializing a cloned message per ingester bumped
/// the shared request buffer's atomic refcount once per label name and value (or once per cached
/// series), concurrently from every replica's task and again on drop, so those cache-line-contended
/// atomics became the distributor's dominant CPU cost on many-core hosts.
///
/// `skip_label_count_validation` is never emitted, as in both materialized forms.
#[derive(Clone, Debug, Default)]
pub struct SharedWriteRequestSlice {
    pub request: std::sync::Arc<WriteRequest>,
    /// Optional unmodified RW1 wire bytes per `request.timeseries` index.
    pub raw_timeseries: Option<std::sync::Arc<[Option<Bytes>]>>,
    /// Entries owned by this replica: `< initial_metadata_index` selects `request.timeseries[i]`,
    /// otherwise `request.metadata[i - initial_metadata_index]`. Out-of-range entries are skipped.
    pub indexes: std::sync::Arc<[usize]>,
    pub initial_metadata_index: usize,
}

enum SharedSliceSeries<'a> {
    Raw(&'a Bytes),
    Owned(&'a TimeSeries),
}

impl SharedWriteRequestSlice {
    fn series(&self) -> impl Iterator<Item = SharedSliceSeries<'_>> + '_ {
        self.indexes.iter().filter_map(move |&i| {
            if i >= self.initial_metadata_index {
                return None;
            }
            if let Some(raw) = self
                .raw_timeseries
                .as_ref()
                .and_then(|r| r.get(i))
                .and_then(Option::as_ref)
            {
                return Some(SharedSliceSeries::Raw(raw));
            }
            self.request.timeseries.get(i).map(SharedSliceSeries::Owned)
        })
    }

    fn metadata(&self) -> impl Iterator<Item = &MetricMetadata> + '_ {
        self.indexes.iter().filter_map(move |&i| {
            i.checked_sub(self.initial_metadata_index)
                .and_then(|j| self.request.metadata.get(j))
        })
    }
}

impl prost::Message for SharedWriteRequestSlice {
    fn encode_raw(&self, buf: &mut impl prost::bytes::BufMut)
    where
        Self: Sized,
    {
        for ts in self.series() {
            match ts {
                SharedSliceSeries::Raw(raw) => {
                    prost::encoding::encode_key(1, prost::encoding::WireType::LengthDelimited, buf);
                    prost::encoding::encode_varint(raw.len() as u64, buf);
                    buf.put_slice(raw);
                }
                SharedSliceSeries::Owned(ts) => prost::encoding::message::encode(1, ts, buf),
            }
        }
        if self.request.source != 0 {
            prost::encoding::int32::encode(2, &self.request.source, buf);
        }
        for m in self.metadata() {
            prost::encoding::message::encode(3, m, buf);
        }
        if self.request.skip_label_validation {
            prost::encoding::bool::encode(1000, &self.request.skip_label_validation, buf);
        }
    }

    fn merge_field(
        &mut self,
        _tag: u32,
        _wire_type: prost::encoding::WireType,
        _buf: &mut impl prost::bytes::Buf,
        _ctx: prost::encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError>
    where
        Self: Sized,
    {
        Err(prost::DecodeError::new(
            "SharedWriteRequestSlice is encode-only; decode into WriteRequest",
        ))
    }

    fn encoded_len(&self) -> usize {
        let mut len = 0usize;
        for ts in self.series() {
            len += match ts {
                SharedSliceSeries::Raw(raw) => {
                    prost::encoding::key_len(1)
                        + prost::encoding::encoded_len_varint(raw.len() as u64)
                        + raw.len()
                }
                SharedSliceSeries::Owned(ts) => prost::encoding::message::encoded_len(1, ts),
            };
        }
        if self.request.source != 0 {
            len += prost::encoding::int32::encoded_len(2, &self.request.source);
        }
        for m in self.metadata() {
            len += prost::encoding::message::encoded_len(3, m);
        }
        if self.request.skip_label_validation {
            len += prost::encoding::bool::encoded_len(1000, &self.request.skip_label_validation);
        }
        len
    }

    fn clear(&mut self) {
        *self = Self::default();
    }
}

/// Encode-only outbound `WriteRequest` whose wire bytes were serialized ahead of time (the
/// distributor's borrowed classic push builds each ingester's request straight from the decoded
/// request body). The bytes are emitted verbatim.
#[derive(Clone, Debug, Default)]
pub struct PreEncodedWriteRequest(pub Bytes);

impl prost::Message for PreEncodedWriteRequest {
    fn encode_raw(&self, buf: &mut impl prost::bytes::BufMut)
    where
        Self: Sized,
    {
        buf.put_slice(&self.0);
    }

    fn merge_field(
        &mut self,
        _tag: u32,
        _wire_type: prost::encoding::WireType,
        _buf: &mut impl prost::bytes::Buf,
        _ctx: prost::encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError>
    where
        Self: Sized,
    {
        Err(prost::DecodeError::new(
            "PreEncodedWriteRequest is encode-only; decode into WriteRequest",
        ))
    }

    fn encoded_len(&self) -> usize {
        self.0.len()
    }

    fn clear(&mut self) {
        self.0 = Bytes::new();
    }
}

impl WriteRequest {
    /// Returns the minimum timestamp (milliseconds) among all series in the WriteRequest,
    /// or `i64::MAX` if empty. Ported from `WriteRequest.MinTimestamp` in `pkg/mimirpb/custom.go`.
    pub fn min_timestamp(&self) -> i64 {
        let mut min = i64::MAX;
        for series in &self.timeseries {
            for entry in &series.samples {
                if entry.timestamp_ms < min {
                    min = entry.timestamp_ms;
                }
            }
            for entry in &series.histograms {
                if entry.timestamp < min {
                    min = entry.timestamp;
                }
            }
            for entry in &series.exemplars {
                if entry.timestamp_ms < min {
                    min = entry.timestamp_ms;
                }
            }
        }
        min
    }

    /// Returns whether the WriteRequest has no data to ingest.
    /// Ported from `WriteRequest.IsEmpty` in `pkg/mimirpb/custom.go`.
    pub fn is_empty(&self) -> bool {
        self.timeseries.is_empty() && self.metadata.is_empty()
    }

    /// Returns only the marshalled size of the `Metadata` field (`tag = 3`).
    pub fn metadata_size(&self) -> usize {
        use prost::Message as _;
        let mut n = 0usize;
        for e in &self.metadata {
            let l = e.encoded_len();
            n += 1 + l + prost::encoding::encoded_len_varint(l as u64);
        }
        n
    }

    /// Returns only the marshalled size of the `Timeseries` field (`tag = 1`).
    pub fn timeseries_size(&self) -> usize {
        use prost::Message as _;
        let mut n = 0usize;
        for e in &self.timeseries {
            let l = e.encoded_len();
            n += 1 + l + prost::encoding::encoded_len_varint(l as u64);
        }
        n
    }

    /// Returns only the marshalled size of the `TimeseriesRW2` field (`tag = 5`).
    pub fn timeseries_rw2_size(&self) -> usize {
        use prost::Message as _;
        let mut n = 0usize;
        for e in &self.timeseries_rw2 {
            let l = e.encoded_len();
            n += 1 + l + prost::encoding::encoded_len_varint(l as u64);
        }
        n
    }

    /// Returns only the marshalled size of the `SymbolsRW2` field (`tag = 4`).
    pub fn symbols_rw2_size(&self) -> usize {
        let mut n = 0usize;
        for s in &self.symbols_rw2 {
            let l = s.len();
            n += 1 + l + prost::encoding::encoded_len_varint(l as u64);
        }
        n
    }

    /// Builds a new `WriteRequest` containing only the timeseries and metadata for `indexes`.
    /// Assumes indexes `< initial_metadata_index` refer to `timeseries`, and `>= initial_metadata_index` refer to `metadata`.
    /// Ported from `WriteRequest.ForIndexes` in `pkg/mimirpb/timeseries.go`.
    pub fn for_indexes(&self, indexes: &[usize], initial_metadata_index: usize) -> Self {
        let mut timeseries_count = 0usize;
        let mut metadata_count = 0usize;
        for &i in indexes {
            if i >= initial_metadata_index {
                metadata_count += 1;
            } else {
                timeseries_count += 1;
            }
        }
        let mut timeseries = Vec::with_capacity(timeseries_count);
        let mut metadata = Vec::with_capacity(metadata_count);
        for &i in indexes {
            if i >= initial_metadata_index {
                metadata.push(self.metadata[i - initial_metadata_index].clone());
            } else {
                timeseries.push(self.timeseries[i].clone());
            }
        }
        Self {
            timeseries,
            metadata,
            source: self.source,
            skip_label_validation: self.skip_label_validation,
            ..Default::default()
        }
    }
}

impl Histogram {
    /// Counts the total number of buckets in the native histogram.
    /// Ported from `Histogram.BucketCount` in `pkg/mimirpb/custom.go`.
    pub fn bucket_count(&self) -> usize {
        self.positive_counts.len()
            + self.negative_counts.len()
            + self.positive_deltas.len()
            + self.negative_deltas.len()
    }
}

impl QueryStatus {
    pub fn to_prometheus_string(self) -> Result<&'static str, String> {
        match self {
            QueryStatus::Success => Ok("success"),
            QueryStatus::Error => Ok("error"),
        }
    }

    pub fn from_prometheus_string(s: &str) -> Result<Self, String> {
        match s {
            "success" => Ok(QueryStatus::Success),
            "error" => Ok(QueryStatus::Error),
            _ => Err(format!("unknown Prometheus status value: '{s}'")),
        }
    }
}

impl QueryErrorType {
    pub fn to_prometheus_string(self) -> Result<&'static str, String> {
        match self {
            QueryErrorType::None => Ok(""),
            QueryErrorType::Timeout => Ok("timeout"),
            QueryErrorType::Canceled => Ok("canceled"),
            QueryErrorType::Execution => Ok("execution"),
            QueryErrorType::BadData => Ok("bad_data"),
            QueryErrorType::Internal => Ok("internal"),
            QueryErrorType::Unavailable => Ok("unavailable"),
            QueryErrorType::NotFound => Ok("not_found"),
            QueryErrorType::NotAcceptable => Ok("not_acceptable"),
            QueryErrorType::TooLargeEntry => Ok("too_large_entry"),
            QueryErrorType::TooManyRequests => Ok("too_many_requests"),
            QueryErrorType::CostLimit => Ok("cost_limit"),
        }
    }

    pub fn from_prometheus_string(s: &str) -> Result<Self, String> {
        match s {
            "" => Ok(QueryErrorType::None),
            "timeout" => Ok(QueryErrorType::Timeout),
            "canceled" => Ok(QueryErrorType::Canceled),
            "execution" => Ok(QueryErrorType::Execution),
            "bad_data" => Ok(QueryErrorType::BadData),
            "internal" => Ok(QueryErrorType::Internal),
            "unavailable" => Ok(QueryErrorType::Unavailable),
            "not_found" => Ok(QueryErrorType::NotFound),
            "not_acceptable" => Ok(QueryErrorType::NotAcceptable),
            "too_large_entry" => Ok(QueryErrorType::TooLargeEntry),
            "too_many_requests" => Ok(QueryErrorType::TooManyRequests),
            "cost_limit" => Ok(QueryErrorType::CostLimit),
            _ => Err(format!("unknown Prometheus error type value: '{s}'")),
        }
    }

    /// Ported from `ErrorTypeFromAPIErrorType` in `pkg/mimirpb/query_response_extra.go`.
    /// Go `QueryErrorType.String()` (e.g. `QUERY_ERROR_TYPE_CANCELED`).
    pub fn go_string(self) -> String {
        match self {
            QueryErrorType::None => "QUERY_ERROR_TYPE_NONE".to_string(),
            QueryErrorType::Timeout => "QUERY_ERROR_TYPE_TIMEOUT".to_string(),
            QueryErrorType::Canceled => "QUERY_ERROR_TYPE_CANCELED".to_string(),
            QueryErrorType::Execution => "QUERY_ERROR_TYPE_EXECUTION".to_string(),
            QueryErrorType::BadData => "QUERY_ERROR_TYPE_BAD_DATA".to_string(),
            QueryErrorType::Internal => "QUERY_ERROR_TYPE_INTERNAL".to_string(),
            QueryErrorType::Unavailable => "QUERY_ERROR_TYPE_UNAVAILABLE".to_string(),
            QueryErrorType::NotFound => "QUERY_ERROR_TYPE_NOT_FOUND".to_string(),
            QueryErrorType::NotAcceptable => "QUERY_ERROR_TYPE_NOT_ACCEPTABLE".to_string(),
            QueryErrorType::TooLargeEntry => "QUERY_ERROR_TYPE_TOO_LARGE_ENTRY".to_string(),
            QueryErrorType::TooManyRequests => "QUERY_ERROR_TYPE_TOO_MANY_REQUESTS".to_string(),
            QueryErrorType::CostLimit => "QUERY_ERROR_TYPE_COST_LIMIT".to_string(),
        }
    }

    pub fn from_api_error_type(t: &str) -> Result<Self, String> {
        match t {
            "" => Ok(QueryErrorType::None),
            "timeout" => Ok(QueryErrorType::Timeout),
            "canceled" => Ok(QueryErrorType::Canceled),
            "execution" => Ok(QueryErrorType::Execution),
            "bad_data" => Ok(QueryErrorType::BadData),
            "internal" => Ok(QueryErrorType::Internal),
            "unavailable" => Ok(QueryErrorType::Unavailable),
            "not_found" => Ok(QueryErrorType::NotFound),
            "too_many_requests" => Ok(QueryErrorType::TooManyRequests),
            "too_large_entry" => Ok(QueryErrorType::TooLargeEntry),
            "not_acceptable" => Ok(QueryErrorType::NotAcceptable),
            "cost_limit" => Ok(QueryErrorType::CostLimit),
            _ => Err(format!("unknown API error type {t:?}")),
        }
    }
}

#[cfg(test)]
mod sample_neg_zero_tests {
    use super::Sample;
    use crate::timeseries::PreallocTimeseries;
    use prost::Message;

    #[test]
    fn fresh_sample_omits_both_positive_and_negative_zero_matching_go_mimirpb() {
        // Upstream Go pkg/mimirpb/mimir.pb.go Sample.MarshalToSizedBuffer / Size tests `m.Value != 0`,
        // which omits field 1 for both +0.0 and -0.0 (leaving only tag 0x10 + varint timestamp).
        let ts = 1_797_332_400_000_i64;
        let expected_fresh_zero: Vec<u8> = {
            let mut v = Vec::new();
            prost::encoding::int64::encode(2, &ts, &mut v);
            v
        };

        for value in [0.0_f64, -0.0_f64] {
            let sample = Sample {
                value,
                timestamp_ms: ts,
            };
            let encoded = sample.encode_to_vec();
            assert_eq!(encoded.len(), sample.encoded_len());
            assert_eq!(encoded, expected_fresh_zero);
            let decoded = Sample::decode(encoded.as_slice()).expect("decode fresh zero sample");
            assert_eq!(decoded.value.to_bits(), 0.0_f64.to_bits());
            assert_eq!(decoded.timestamp_ms, ts);
        }

        // Explicit field 1 carrying IEEE-754 -0.0 still decodes with the negative sign bit intact.
        let mut explicit_neg_zero_sample =
            vec![0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80];
        explicit_neg_zero_sample.extend_from_slice(&expected_fresh_zero);
        let decoded = Sample::decode(explicit_neg_zero_sample.as_slice())
            .expect("decode explicit -0.0 sample");
        assert_eq!(decoded.value.to_bits(), (-0.0_f64).to_bits());
        assert_eq!(decoded.timestamp_ms, ts);
    }

    #[test]
    fn prealloc_timeseries_cached_forwarding_preserves_explicit_negative_zero_wire_bytes() {
        // Upstream Go pkg/mimirpb/timeseries.go PreallocTimeseries.Unmarshal caches marshalledData
        // and forwards raw wire bytes verbatim when the series is unmodified.
        let ts = 1_797_332_400_000_i64;
        let mut raw_sample = vec![0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80];
        prost::encoding::int64::encode(2, &ts, &mut raw_sample);

        let mut raw_ts = Vec::new();
        // Field 2 (samples): length-delimited embedded Sample with explicit -0.0.
        prost::encoding::encode_key(2, prost::encoding::WireType::LengthDelimited, &mut raw_ts);
        prost::encoding::encode_varint(raw_sample.len() as u64, &mut raw_ts);
        raw_ts.extend_from_slice(&raw_sample);

        let mut prealloc = PreallocTimeseries::default();
        prealloc
            .unmarshal(&raw_ts)
            .expect("unmarshal raw timeseries");
        assert_eq!(prealloc.size(), raw_ts.len());
        assert_eq!(prealloc.marshal(), raw_ts);
        assert_eq!(prealloc.ts().samples.len(), 1);
        assert_eq!(
            prealloc.ts().samples[0].value.to_bits(),
            (-0.0_f64).to_bits()
        );
    }
}

#[cfg(test)]
mod utf8_fast_path_tests {
    use super::LabelPair;
    use bytes::Bytes;

    #[test]
    fn label_pair_accessors_match_std_on_valid_and_invalid_utf8() {
        let cases: &[(&[u8], bool)] = &[
            (b"", true),
            (b"ascii", true),
            ("héllo 🦀".as_bytes(), true),
            (&[0xc3], false),
            (&[0xc3, 0x28], false),
            (&[0xe2, 0x82], false),
            (&[0xf0, 0x28, 0x8c, 0xbc], false),
            (&[0xed, 0xa0, 0x80], false),
            (&[0xf4, 0x90, 0x80, 0x80], false),
            (&[0xff], false),
        ];
        for &(bytes, _) in cases {
            let pair = LabelPair {
                name: Bytes::copy_from_slice(bytes),
                value: Bytes::copy_from_slice(bytes),
            };
            let expected = std::str::from_utf8(bytes);
            for actual in [pair.name_str(), pair.value_str()] {
                assert_eq!(actual.map(str::as_bytes), expected.map(str::as_bytes));
                if let (Err(a), Err(e)) = (actual, expected) {
                    assert_eq!(a.valid_up_to(), e.valid_up_to(), "{bytes:?}");
                    assert_eq!(a.error_len(), e.error_len(), "{bytes:?}");
                    assert_eq!(a.to_string(), e.to_string(), "{bytes:?}");
                }
            }
        }
    }
}

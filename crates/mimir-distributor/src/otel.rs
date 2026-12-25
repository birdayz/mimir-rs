//! OTLP HTTP ingestion and translation to Mimir time series.
//!
//! Ported from pkg/distributor/otel.go and the vendored Prometheus OTLP
//! remote-write translator used by that handler.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::io::Read;

use flate2::read::MultiGzDecoder;
use http::header::{HeaderValue, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE};
use http::{Request, Response, StatusCode};
use mimir_proto::compat::{PromLabel, PromLabels};
use mimir_proto::cortexpb::{self, metric_metadata};
use mimir_proto::grpcutilpb::google_rpc;
use mimir_proto::timeseries::{PoolTimeSeries, PreallocTimeseries};
use prost::Message as _;

pub use crate::push::PushMetrics;
use serde_json::{Map as JsonMap, Value as JsonValue};

pub const PB_CONTENT_TYPE: &str = "application/x-protobuf";
pub const JSON_CONTENT_TYPE: &str = "application/json";
pub const OTEL_PARSE_ERROR: &str = "otlp_parse_error";
pub const MAX_ERR_MSG_LEN: usize = 1024;
pub const OTLP_ADD_SUFFIXES_HEADER: &str = "X-Mimir-OTLP-AddSuffixes";
pub const OTLP_TRANSLATION_STRATEGY_HEADER: &str = "X-Mimir-OTLP-TranslationStrategy";
pub const STATUS_CLIENT_CLOSED_REQUEST: u16 = 499;

const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;
const TARGET_INFO: &str = "target_info";
const DEFAULT_LOOKBACK_MS: i64 = 5 * 60 * 1000;
const EXPONENTIAL_SCHEMA_MIN: i32 = -4;
const EXPONENTIAL_SCHEMA_MAX: i32 = 8;
const CUSTOM_BUCKETS_SCHEMA: i32 = -53;

/// Wire-compatible OTLP metrics protobuf messages from
/// opentelemetry.proto.metrics.v1, common.v1 and resource.v1.
pub mod otlp {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, prost::Enumeration)]
    #[repr(i32)]
    pub enum AggregationTemporality {
        Unspecified = 0,
        Delta = 1,
        Cumulative = 2,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct MetricsData {
        #[prost(message, repeated, tag = "1")]
        pub resource_metrics: Vec<ResourceMetrics>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ExportMetricsServiceRequest {
        #[prost(message, repeated, tag = "1")]
        pub resource_metrics: Vec<ResourceMetrics>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ExportMetricsServiceResponse {
        #[prost(message, optional, tag = "1")]
        pub partial_success: Option<ExportMetricsPartialSuccess>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ExportMetricsPartialSuccess {
        #[prost(int64, tag = "1")]
        pub rejected_data_points: i64,
        #[prost(string, tag = "2")]
        pub error_message: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ResourceMetrics {
        #[prost(message, optional, tag = "1")]
        pub resource: Option<Resource>,
        #[prost(message, repeated, tag = "2")]
        pub scope_metrics: Vec<ScopeMetrics>,
        #[prost(string, tag = "3")]
        pub schema_url: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Resource {
        #[prost(message, repeated, tag = "1")]
        pub attributes: Vec<KeyValue>,
        #[prost(uint32, tag = "2")]
        pub dropped_attributes_count: u32,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ScopeMetrics {
        #[prost(message, optional, tag = "1")]
        pub scope: Option<InstrumentationScope>,
        #[prost(message, repeated, tag = "2")]
        pub metrics: Vec<Metric>,
        #[prost(string, tag = "3")]
        pub schema_url: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct InstrumentationScope {
        #[prost(string, tag = "1")]
        pub name: String,
        #[prost(string, tag = "2")]
        pub version: String,
        #[prost(message, repeated, tag = "3")]
        pub attributes: Vec<KeyValue>,
        #[prost(uint32, tag = "4")]
        pub dropped_attributes_count: u32,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Metric {
        #[prost(string, tag = "1")]
        pub name: String,
        #[prost(string, tag = "2")]
        pub description: String,
        #[prost(string, tag = "3")]
        pub unit: String,
        #[prost(message, repeated, tag = "12")]
        pub metadata: Vec<KeyValue>,
        #[prost(oneof = "MetricData", tags = "5, 7, 9, 10, 11")]
        pub data: Option<MetricData>,
    }

    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum MetricData {
        #[prost(message, tag = "5")]
        Gauge(Gauge),
        #[prost(message, tag = "7")]
        Sum(Sum),
        #[prost(message, tag = "9")]
        Histogram(Histogram),
        #[prost(message, tag = "10")]
        ExponentialHistogram(ExponentialHistogram),
        #[prost(message, tag = "11")]
        Summary(Summary),
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Gauge {
        #[prost(message, repeated, tag = "1")]
        pub data_points: Vec<NumberDataPoint>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Sum {
        #[prost(message, repeated, tag = "1")]
        pub data_points: Vec<NumberDataPoint>,
        #[prost(enumeration = "AggregationTemporality", tag = "2")]
        pub aggregation_temporality: i32,
        #[prost(bool, tag = "3")]
        pub is_monotonic: bool,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Histogram {
        #[prost(message, repeated, tag = "1")]
        pub data_points: Vec<HistogramDataPoint>,
        #[prost(enumeration = "AggregationTemporality", tag = "2")]
        pub aggregation_temporality: i32,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ExponentialHistogram {
        #[prost(message, repeated, tag = "1")]
        pub data_points: Vec<ExponentialHistogramDataPoint>,
        #[prost(enumeration = "AggregationTemporality", tag = "2")]
        pub aggregation_temporality: i32,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Summary {
        #[prost(message, repeated, tag = "1")]
        pub data_points: Vec<SummaryDataPoint>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct NumberDataPoint {
        #[prost(message, repeated, tag = "7")]
        pub attributes: Vec<KeyValue>,
        #[prost(fixed64, tag = "2")]
        pub start_time_unix_nano: u64,
        #[prost(fixed64, tag = "3")]
        pub time_unix_nano: u64,
        #[prost(message, repeated, tag = "5")]
        pub exemplars: Vec<Exemplar>,
        #[prost(uint32, tag = "8")]
        pub flags: u32,
        #[prost(oneof = "NumberValue", tags = "4, 6")]
        pub value: Option<NumberValue>,
    }

    #[derive(Clone, Copy, PartialEq, prost::Oneof)]
    pub enum NumberValue {
        #[prost(double, tag = "4")]
        AsDouble(f64),
        #[prost(sfixed64, tag = "6")]
        AsInt(i64),
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct HistogramDataPoint {
        #[prost(message, repeated, tag = "9")]
        pub attributes: Vec<KeyValue>,
        #[prost(fixed64, tag = "2")]
        pub start_time_unix_nano: u64,
        #[prost(fixed64, tag = "3")]
        pub time_unix_nano: u64,
        #[prost(fixed64, tag = "4")]
        pub count: u64,
        #[prost(double, optional, tag = "5")]
        pub sum: Option<f64>,
        #[prost(fixed64, repeated, packed = "true", tag = "6")]
        pub bucket_counts: Vec<u64>,
        #[prost(double, repeated, packed = "true", tag = "7")]
        pub explicit_bounds: Vec<f64>,
        #[prost(message, repeated, tag = "8")]
        pub exemplars: Vec<Exemplar>,
        #[prost(uint32, tag = "10")]
        pub flags: u32,
        #[prost(double, optional, tag = "11")]
        pub min: Option<f64>,
        #[prost(double, optional, tag = "12")]
        pub max: Option<f64>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ExponentialHistogramDataPoint {
        #[prost(message, repeated, tag = "1")]
        pub attributes: Vec<KeyValue>,
        #[prost(fixed64, tag = "2")]
        pub start_time_unix_nano: u64,
        #[prost(fixed64, tag = "3")]
        pub time_unix_nano: u64,
        #[prost(fixed64, tag = "4")]
        pub count: u64,
        #[prost(double, optional, tag = "5")]
        pub sum: Option<f64>,
        #[prost(sint32, tag = "6")]
        pub scale: i32,
        #[prost(fixed64, tag = "7")]
        pub zero_count: u64,
        #[prost(message, optional, tag = "8")]
        pub positive: Option<Buckets>,
        #[prost(message, optional, tag = "9")]
        pub negative: Option<Buckets>,
        #[prost(uint32, tag = "10")]
        pub flags: u32,
        #[prost(message, repeated, tag = "11")]
        pub exemplars: Vec<Exemplar>,
        #[prost(double, optional, tag = "12")]
        pub min: Option<f64>,
        #[prost(double, optional, tag = "13")]
        pub max: Option<f64>,
        #[prost(double, tag = "14")]
        pub zero_threshold: f64,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Buckets {
        #[prost(sint32, tag = "1")]
        pub offset: i32,
        #[prost(uint64, repeated, packed = "true", tag = "2")]
        pub bucket_counts: Vec<u64>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct SummaryDataPoint {
        #[prost(message, repeated, tag = "7")]
        pub attributes: Vec<KeyValue>,
        #[prost(fixed64, tag = "2")]
        pub start_time_unix_nano: u64,
        #[prost(fixed64, tag = "3")]
        pub time_unix_nano: u64,
        #[prost(fixed64, tag = "4")]
        pub count: u64,
        #[prost(double, tag = "5")]
        pub sum: f64,
        #[prost(message, repeated, tag = "6")]
        pub quantile_values: Vec<ValueAtQuantile>,
        #[prost(uint32, tag = "8")]
        pub flags: u32,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ValueAtQuantile {
        #[prost(double, tag = "1")]
        pub quantile: f64,
        #[prost(double, tag = "2")]
        pub value: f64,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Exemplar {
        #[prost(message, repeated, tag = "7")]
        pub filtered_attributes: Vec<KeyValue>,
        #[prost(fixed64, tag = "2")]
        pub time_unix_nano: u64,
        #[prost(bytes = "vec", tag = "4")]
        pub span_id: Vec<u8>,
        #[prost(bytes = "vec", tag = "5")]
        pub trace_id: Vec<u8>,
        #[prost(oneof = "ExemplarValue", tags = "3, 6")]
        pub value: Option<ExemplarValue>,
    }

    #[derive(Clone, Copy, PartialEq, prost::Oneof)]
    pub enum ExemplarValue {
        #[prost(double, tag = "3")]
        AsDouble(f64),
        #[prost(int64, tag = "6")]
        AsInt(i64),
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct KeyValue {
        #[prost(string, tag = "1")]
        pub key: String,
        #[prost(message, optional, tag = "2")]
        pub value: Option<AnyValue>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct AnyValue {
        #[prost(oneof = "AnyValueValue", tags = "1, 2, 3, 4, 5, 6, 7, 8")]
        pub value: Option<AnyValueValue>,
    }

    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum AnyValueValue {
        #[prost(string, tag = "1")]
        StringValue(String),
        #[prost(bool, tag = "2")]
        BoolValue(bool),
        #[prost(int64, tag = "3")]
        IntValue(i64),
        #[prost(double, tag = "4")]
        DoubleValue(f64),
        #[prost(message, tag = "5")]
        ArrayValue(ArrayValue),
        #[prost(message, tag = "6")]
        KvlistValue(KeyValueList),
        #[prost(bytes = "vec", tag = "7")]
        BytesValue(Vec<u8>),
        #[prost(int32, tag = "8")]
        StringValueStrindex(i32),
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ArrayValue {
        #[prost(message, repeated, tag = "1")]
        pub values: Vec<AnyValue>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct KeyValueList {
        #[prost(message, repeated, tag = "1")]
        pub values: Vec<KeyValue>,
    }

    impl NumberDataPoint {
        pub fn value(&self) -> f64 {
            match self.value {
                Some(NumberValue::AsDouble(v)) => v,
                Some(NumberValue::AsInt(v)) => v as f64,
                None => 0.0,
            }
        }
    }

    impl Exemplar {
        pub fn value(&self) -> f64 {
            match self.value {
                Some(ExemplarValue::AsDouble(v)) => v,
                Some(ExemplarValue::AsInt(v)) => v as f64,
                None => 0.0,
            }
        }
    }
}

pub fn parse_otlp_protobuf(data: &[u8]) -> Result<otlp::MetricsData, prost::DecodeError> {
    otlp::MetricsData::decode(data)
}

pub fn parse_otlp_json(data: &[u8]) -> Result<otlp::MetricsData, String> {
    let value: JsonValue = serde_json::from_slice(data).map_err(|e| e.to_string())?;
    parse_metrics_data_json(&value)
}

fn parse_metrics_data_json(value: &JsonValue) -> Result<otlp::MetricsData, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "OTLP JSON request must be an object".to_string())?;
    Ok(otlp::MetricsData {
        resource_metrics: json_array(obj, "resourceMetrics", "resource_metrics")
            .into_iter()
            .map(parse_resource_metrics_json)
            .collect::<Result<Vec<_>, _>>()?,
    })
}

fn parse_resource_metrics_json(value: &JsonValue) -> Result<otlp::ResourceMetrics, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "resourceMetrics must be an object".to_string())?;
    Ok(otlp::ResourceMetrics {
        resource: obj.get("resource").map(parse_resource_json).transpose()?,
        scope_metrics: json_array(obj, "scopeMetrics", "scope_metrics")
            .into_iter()
            .map(parse_scope_metrics_json)
            .collect::<Result<Vec<_>, _>>()?,
        schema_url: json_string(obj, "schemaUrl", "schema_url"),
    })
}

fn parse_resource_json(value: &JsonValue) -> Result<otlp::Resource, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "resource must be an object".to_string())?;
    Ok(otlp::Resource {
        attributes: parse_key_values_field(obj.get("attributes"))?,
        dropped_attributes_count: json_u64(
            obj,
            "droppedAttributesCount",
            "dropped_attributes_count",
        ) as u32,
    })
}

fn parse_scope_metrics_json(value: &JsonValue) -> Result<otlp::ScopeMetrics, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "scopeMetrics must be an object".to_string())?;
    Ok(otlp::ScopeMetrics {
        scope: obj.get("scope").map(parse_scope_json).transpose()?,
        metrics: json_array(obj, "metrics", "metrics")
            .into_iter()
            .map(parse_metric_json)
            .collect::<Result<Vec<_>, _>>()?,
        schema_url: json_string(obj, "schemaUrl", "schema_url"),
    })
}

fn parse_scope_json(value: &JsonValue) -> Result<otlp::InstrumentationScope, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "scope must be an object".to_string())?;
    Ok(otlp::InstrumentationScope {
        name: json_string(obj, "name", "name"),
        version: json_string(obj, "version", "version"),
        attributes: parse_key_values_field(obj.get("attributes"))?,
        dropped_attributes_count: json_u64(
            obj,
            "droppedAttributesCount",
            "dropped_attributes_count",
        ) as u32,
    })
}

fn parse_metric_json(value: &JsonValue) -> Result<otlp::Metric, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "metric must be an object".to_string())?;
    let mut data = None;
    if let Some(gauge) = obj.get("gauge") {
        data = Some(otlp::MetricData::Gauge(otlp::Gauge {
            data_points: json_array_from(gauge, "dataPoints", "data_points")
                .into_iter()
                .map(parse_number_point_json)
                .collect::<Result<Vec<_>, _>>()?,
        }));
    } else if let Some(sum) = obj.get("sum") {
        let sum_obj = sum
            .as_object()
            .ok_or_else(|| "sum must be an object".to_string())?;
        data = Some(otlp::MetricData::Sum(otlp::Sum {
            data_points: json_array_from(sum, "dataPoints", "data_points")
                .into_iter()
                .map(parse_number_point_json)
                .collect::<Result<Vec<_>, _>>()?,
            aggregation_temporality: parse_temporality_json(
                sum_obj
                    .get("aggregationTemporality")
                    .or_else(|| sum_obj.get("aggregation_temporality")),
            ),
            is_monotonic: sum_obj
                .get("isMonotonic")
                .or_else(|| sum_obj.get("is_monotonic"))
                .and_then(JsonValue::as_bool)
                .unwrap_or(false),
        }));
    } else if let Some(histogram) = obj.get("histogram") {
        let hist_obj = histogram
            .as_object()
            .ok_or_else(|| "histogram must be an object".to_string())?;
        data = Some(otlp::MetricData::Histogram(otlp::Histogram {
            data_points: json_array_from(histogram, "dataPoints", "data_points")
                .into_iter()
                .map(parse_histogram_point_json)
                .collect::<Result<Vec<_>, _>>()?,
            aggregation_temporality: parse_temporality_json(
                hist_obj
                    .get("aggregationTemporality")
                    .or_else(|| hist_obj.get("aggregation_temporality")),
            ),
        }));
    } else if let Some(histogram) = obj
        .get("exponentialHistogram")
        .or_else(|| obj.get("exponential_histogram"))
    {
        let hist_obj = histogram
            .as_object()
            .ok_or_else(|| "exponentialHistogram must be an object".to_string())?;
        data = Some(otlp::MetricData::ExponentialHistogram(
            otlp::ExponentialHistogram {
                data_points: json_array_from(histogram, "dataPoints", "data_points")
                    .into_iter()
                    .map(parse_exponential_point_json)
                    .collect::<Result<Vec<_>, _>>()?,
                aggregation_temporality: parse_temporality_json(
                    hist_obj
                        .get("aggregationTemporality")
                        .or_else(|| hist_obj.get("aggregation_temporality")),
                ),
            },
        ));
    } else if let Some(summary) = obj.get("summary") {
        data = Some(otlp::MetricData::Summary(otlp::Summary {
            data_points: json_array_from(summary, "dataPoints", "data_points")
                .into_iter()
                .map(parse_summary_point_json)
                .collect::<Result<Vec<_>, _>>()?,
        }));
    }
    Ok(otlp::Metric {
        name: json_string(obj, "name", "name"),
        description: json_string(obj, "description", "description"),
        unit: json_string(obj, "unit", "unit"),
        metadata: parse_key_values_field(obj.get("metadata"))?,
        data,
    })
}

fn parse_number_point_json(value: &JsonValue) -> Result<otlp::NumberDataPoint, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "number datapoint must be an object".to_string())?;
    let number_value = if let Some(v) = obj.get("asInt").or_else(|| obj.get("as_int")) {
        Some(otlp::NumberValue::AsInt(json_value_i64(v)))
    } else {
        obj.get("asDouble")
            .or_else(|| obj.get("as_double"))
            .map(|v| otlp::NumberValue::AsDouble(json_value_f64(v)))
    };
    Ok(otlp::NumberDataPoint {
        attributes: parse_key_values_field(obj.get("attributes"))?,
        start_time_unix_nano: json_u64(obj, "startTimeUnixNano", "start_time_unix_nano"),
        time_unix_nano: json_u64(obj, "timeUnixNano", "time_unix_nano"),
        exemplars: json_array(obj, "exemplars", "exemplars")
            .into_iter()
            .map(parse_exemplar_json)
            .collect::<Result<Vec<_>, _>>()?,
        flags: json_u64(obj, "flags", "flags") as u32,
        value: number_value,
    })
}

fn parse_histogram_point_json(value: &JsonValue) -> Result<otlp::HistogramDataPoint, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "histogram datapoint must be an object".to_string())?;
    Ok(otlp::HistogramDataPoint {
        attributes: parse_key_values_field(obj.get("attributes"))?,
        start_time_unix_nano: json_u64(obj, "startTimeUnixNano", "start_time_unix_nano"),
        time_unix_nano: json_u64(obj, "timeUnixNano", "time_unix_nano"),
        count: json_u64(obj, "count", "count"),
        sum: obj.get("sum").map(json_value_f64),
        bucket_counts: json_array(obj, "bucketCounts", "bucket_counts")
            .into_iter()
            .map(json_value_u64)
            .collect(),
        explicit_bounds: json_array(obj, "explicitBounds", "explicit_bounds")
            .into_iter()
            .map(json_value_f64)
            .collect(),
        exemplars: json_array(obj, "exemplars", "exemplars")
            .into_iter()
            .map(parse_exemplar_json)
            .collect::<Result<Vec<_>, _>>()?,
        flags: json_u64(obj, "flags", "flags") as u32,
        min: obj.get("min").map(json_value_f64),
        max: obj.get("max").map(json_value_f64),
    })
}

fn parse_exponential_point_json(
    value: &JsonValue,
) -> Result<otlp::ExponentialHistogramDataPoint, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "exponential histogram datapoint must be an object".to_string())?;
    Ok(otlp::ExponentialHistogramDataPoint {
        attributes: parse_key_values_field(obj.get("attributes"))?,
        start_time_unix_nano: json_u64(obj, "startTimeUnixNano", "start_time_unix_nano"),
        time_unix_nano: json_u64(obj, "timeUnixNano", "time_unix_nano"),
        count: json_u64(obj, "count", "count"),
        sum: obj.get("sum").map(json_value_f64),
        scale: json_i64(obj, "scale", "scale") as i32,
        zero_count: json_u64(obj, "zeroCount", "zero_count"),
        positive: obj.get("positive").map(parse_buckets_json).transpose()?,
        negative: obj.get("negative").map(parse_buckets_json).transpose()?,
        flags: json_u64(obj, "flags", "flags") as u32,
        exemplars: json_array(obj, "exemplars", "exemplars")
            .into_iter()
            .map(parse_exemplar_json)
            .collect::<Result<Vec<_>, _>>()?,
        min: obj.get("min").map(json_value_f64),
        max: obj.get("max").map(json_value_f64),
        zero_threshold: obj
            .get("zeroThreshold")
            .or_else(|| obj.get("zero_threshold"))
            .map(json_value_f64)
            .unwrap_or(0.0),
    })
}

fn parse_buckets_json(value: &JsonValue) -> Result<otlp::Buckets, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "buckets must be an object".to_string())?;
    Ok(otlp::Buckets {
        offset: json_i64(obj, "offset", "offset") as i32,
        bucket_counts: json_array(obj, "bucketCounts", "bucket_counts")
            .into_iter()
            .map(json_value_u64)
            .collect(),
    })
}

fn parse_summary_point_json(value: &JsonValue) -> Result<otlp::SummaryDataPoint, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "summary datapoint must be an object".to_string())?;
    let quantile_values = json_array(obj, "quantileValues", "quantile_values")
        .into_iter()
        .map(|q| {
            let q = q
                .as_object()
                .ok_or_else(|| "quantile value must be an object".to_string())?;
            Ok(otlp::ValueAtQuantile {
                quantile: q.get("quantile").map(json_value_f64).unwrap_or(0.0),
                value: q.get("value").map(json_value_f64).unwrap_or(0.0),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(otlp::SummaryDataPoint {
        attributes: parse_key_values_field(obj.get("attributes"))?,
        start_time_unix_nano: json_u64(obj, "startTimeUnixNano", "start_time_unix_nano"),
        time_unix_nano: json_u64(obj, "timeUnixNano", "time_unix_nano"),
        count: json_u64(obj, "count", "count"),
        sum: obj.get("sum").map(json_value_f64).unwrap_or(0.0),
        quantile_values,
        flags: json_u64(obj, "flags", "flags") as u32,
    })
}

fn parse_exemplar_json(value: &JsonValue) -> Result<otlp::Exemplar, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "exemplar must be an object".to_string())?;
    let exemplar_value = if let Some(v) = obj.get("asInt").or_else(|| obj.get("as_int")) {
        Some(otlp::ExemplarValue::AsInt(json_value_i64(v)))
    } else {
        obj.get("asDouble")
            .or_else(|| obj.get("as_double"))
            .map(|v| otlp::ExemplarValue::AsDouble(json_value_f64(v)))
    };
    Ok(otlp::Exemplar {
        filtered_attributes: parse_key_values_field(
            obj.get("filteredAttributes")
                .or_else(|| obj.get("filtered_attributes")),
        )?,
        time_unix_nano: json_u64(obj, "timeUnixNano", "time_unix_nano"),
        span_id: obj
            .get("spanId")
            .or_else(|| obj.get("span_id"))
            .and_then(JsonValue::as_str)
            .map(decode_hex_or_base64)
            .unwrap_or_default(),
        trace_id: obj
            .get("traceId")
            .or_else(|| obj.get("trace_id"))
            .and_then(JsonValue::as_str)
            .map(decode_hex_or_base64)
            .unwrap_or_default(),
        value: exemplar_value,
    })
}

fn parse_key_values_field(value: Option<&JsonValue>) -> Result<Vec<otlp::KeyValue>, String> {
    value
        .and_then(JsonValue::as_array)
        .map(|values| {
            values
                .iter()
                .map(parse_key_value_json)
                .collect::<Result<Vec<_>, _>>()
        })
        .unwrap_or_else(|| Ok(Vec::new()))
}

fn parse_key_value_json(value: &JsonValue) -> Result<otlp::KeyValue, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "keyValue must be an object".to_string())?;
    Ok(otlp::KeyValue {
        key: json_string(obj, "key", "key"),
        value: obj.get("value").map(parse_any_value_json).transpose()?,
    })
}

fn parse_any_value_json(value: &JsonValue) -> Result<otlp::AnyValue, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "AnyValue must be an object".to_string())?;
    let val = if let Some(v) = obj.get("stringValue") {
        otlp::AnyValueValue::StringValue(v.as_str().unwrap_or_default().to_string())
    } else if let Some(v) = obj.get("boolValue") {
        otlp::AnyValueValue::BoolValue(v.as_bool().unwrap_or(false))
    } else if let Some(v) = obj.get("intValue") {
        otlp::AnyValueValue::IntValue(json_value_i64(v))
    } else if let Some(v) = obj.get("doubleValue") {
        otlp::AnyValueValue::DoubleValue(json_value_f64(v))
    } else if let Some(v) = obj.get("arrayValue") {
        let values = v
            .as_object()
            .and_then(|o| o.get("values"))
            .and_then(JsonValue::as_array)
            .map(|values| {
                values
                    .iter()
                    .map(parse_any_value_json)
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?
            .unwrap_or_default();
        otlp::AnyValueValue::ArrayValue(otlp::ArrayValue { values })
    } else if let Some(v) = obj.get("kvlistValue") {
        let values = v
            .as_object()
            .and_then(|o| o.get("values"))
            .map(|values| parse_key_values_field(Some(values)))
            .transpose()?
            .unwrap_or_default();
        otlp::AnyValueValue::KvlistValue(otlp::KeyValueList { values })
    } else if let Some(v) = obj.get("bytesValue").and_then(JsonValue::as_str) {
        otlp::AnyValueValue::BytesValue(decode_hex_or_base64(v))
    } else {
        return Ok(otlp::AnyValue { value: None });
    };
    Ok(otlp::AnyValue { value: Some(val) })
}

fn parse_temporality_json(value: Option<&JsonValue>) -> i32 {
    match value {
        Some(JsonValue::String(s)) => match s.as_str() {
            "AGGREGATION_TEMPORALITY_DELTA" => otlp::AggregationTemporality::Delta as i32,
            "AGGREGATION_TEMPORALITY_CUMULATIVE" => otlp::AggregationTemporality::Cumulative as i32,
            _ => otlp::AggregationTemporality::Unspecified as i32,
        },
        Some(v) => json_value_i64(v) as i32,
        None => 0,
    }
}

fn json_array<'a>(
    obj: &'a JsonMap<String, JsonValue>,
    camel: &str,
    snake: &str,
) -> Vec<&'a JsonValue> {
    obj.get(camel)
        .or_else(|| obj.get(snake))
        .and_then(JsonValue::as_array)
        .map(|v| v.iter().collect())
        .unwrap_or_default()
}

fn json_array_from<'a>(obj: &'a JsonValue, camel: &str, snake: &str) -> Vec<&'a JsonValue> {
    obj.as_object()
        .map(|o| json_array(o, camel, snake))
        .unwrap_or_default()
}

fn json_string(obj: &JsonMap<String, JsonValue>, camel: &str, snake: &str) -> String {
    obj.get(camel)
        .or_else(|| obj.get(snake))
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string()
}

fn json_u64(obj: &JsonMap<String, JsonValue>, camel: &str, snake: &str) -> u64 {
    obj.get(camel)
        .or_else(|| obj.get(snake))
        .map(json_value_u64)
        .unwrap_or(0)
}

fn json_i64(obj: &JsonMap<String, JsonValue>, camel: &str, snake: &str) -> i64 {
    obj.get(camel)
        .or_else(|| obj.get(snake))
        .map(json_value_i64)
        .unwrap_or(0)
}

fn json_value_u64(value: &JsonValue) -> u64 {
    if let Some(v) = value.as_u64() {
        return v;
    }
    if let Some(v) = value.as_i64() {
        return v.max(0) as u64;
    }
    value
        .as_str()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0)
}

fn json_value_i64(value: &JsonValue) -> i64 {
    if let Some(v) = value.as_i64() {
        return v;
    }
    if let Some(v) = value.as_u64() {
        return v as i64;
    }
    value
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0)
}

fn json_value_f64(value: &JsonValue) -> f64 {
    if let Some(v) = value.as_f64() {
        return v;
    }
    match value.as_str() {
        Some("NaN") => f64::NAN,
        Some("Infinity") => f64::INFINITY,
        Some("-Infinity") => f64::NEG_INFINITY,
        Some(s) => s.parse::<f64>().unwrap_or(0.0),
        None => 0.0,
    }
}

fn decode_hex_or_base64(value: &str) -> Vec<u8> {
    if value.len().is_multiple_of(2) && value.bytes().all(|b| b.is_ascii_hexdigit()) {
        let mut out = Vec::with_capacity(value.len() / 2);
        for i in (0..value.len()).step_by(2) {
            if let Ok(v) = u8::from_str_radix(&value[i..i + 2], 16) {
                out.push(v);
            }
        }
        return out;
    }
    decode_base64(value)
}

fn decode_base64(value: &str) -> Vec<u8> {
    fn sextet(b: u8) -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() * 3 / 4);
    let mut i = 0;
    while i + 3 < bytes.len() {
        if bytes[i] == b'=' {
            break;
        }
        let a = match sextet(bytes[i]) {
            Some(v) => v,
            None => return Vec::new(),
        };
        let b = match sextet(bytes[i + 1]) {
            Some(v) => v,
            None => return Vec::new(),
        };
        out.push((a << 2) | (b >> 4));
        if bytes[i + 2] == b'=' {
            break;
        }
        let c = match sextet(bytes[i + 2]) {
            Some(v) => v,
            None => return Vec::new(),
        };
        out.push((b << 4) | (c >> 2));
        if bytes[i + 3] == b'=' {
            break;
        }
        let d = match sextet(bytes[i + 3]) {
            Some(v) => v,
            None => return Vec::new(),
        };
        out.push((c << 6) | d);
        i += 4;
    }
    out
}

fn encode_base64(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let a = chunk[0];
        let b = chunk.get(1).copied().unwrap_or(0);
        let c = chunk.get(2).copied().unwrap_or(0);
        out.push(TABLE[(a >> 2) as usize] as char);
        out.push(TABLE[(((a & 0x03) << 4) | (b >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(((b & 0x0f) << 2) | (c >> 6)) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(c & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

impl otlp::AnyValue {
    pub fn as_string(&self) -> String {
        use otlp::AnyValueValue;
        match self.value.as_ref() {
            None | Some(AnyValueValue::StringValueStrindex(_)) => String::new(),
            Some(AnyValueValue::StringValue(v)) => v.clone(),
            Some(AnyValueValue::BoolValue(v)) => v.to_string(),
            Some(AnyValueValue::IntValue(v)) => v.to_string(),
            Some(AnyValueValue::DoubleValue(v)) => go_float64_to_string(*v),
            Some(AnyValueValue::BytesValue(v)) => encode_base64(v),
            Some(AnyValueValue::ArrayValue(_) | AnyValueValue::KvlistValue(_)) => {
                let mut out = String::new();
                // Go ignores the error for NaN and Inf and is left with an empty string.
                push_json(&mut out, Some(self)).map_or_else(String::new, |()| out)
            }
        }
    }
}

/// Go `marshalJSONNoHTMLEscape` in pdata's `pcommon/value.go`; `None` where `encoding/json` fails.
fn push_json(out: &mut String, value: Option<&otlp::AnyValue>) -> Option<()> {
    use otlp::AnyValueValue;
    match value.and_then(|v| v.value.as_ref()) {
        None | Some(AnyValueValue::StringValueStrindex(_)) => out.push_str("null"),
        Some(AnyValueValue::StringValue(v)) => push_json_string(out, v),
        Some(AnyValueValue::BoolValue(v)) => out.push_str(&v.to_string()),
        Some(AnyValueValue::IntValue(v)) => out.push_str(&v.to_string()),
        Some(AnyValueValue::DoubleValue(v)) => {
            out.push_str(&mimir_common::logging::go_format_float_json(*v)?);
        }
        // Go's copy of empty bytes is a nil slice.
        Some(AnyValueValue::BytesValue(v)) if v.is_empty() => out.push_str("null"),
        Some(AnyValueValue::BytesValue(v)) => push_json_string(out, &encode_base64(v)),
        Some(AnyValueValue::ArrayValue(v)) => {
            out.push('[');
            for (i, value) in v.values.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                push_json(out, Some(value))?;
            }
            out.push(']');
        }
        Some(AnyValueValue::KvlistValue(v)) => {
            let map: BTreeMap<&str, Option<&otlp::AnyValue>> = v
                .values
                .iter()
                .map(|kv| (kv.key.as_str(), kv.value.as_ref()))
                .collect();
            out.push('{');
            for (i, (key, value)) in map.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                push_json_string(out, key);
                out.push(':');
                push_json(out, value)?;
            }
            out.push('}');
        }
    }
    Some(())
}

/// `encoding/json` also escapes U+2028 and U+2029, `serde_json` does not.
fn push_json_string(out: &mut String, value: &str) {
    let quoted = JsonValue::from(value).to_string();
    out.push_str(
        &quoted
            .replace('\u{2028}', "\\u2028")
            .replace('\u{2029}', "\\u2029"),
    );
}

fn go_float64_to_string(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v == f64::INFINITY {
        return "Infinity".to_string();
    }
    if v == f64::NEG_INFINITY {
        return "-Infinity".to_string();
    }
    mimir_common::logging::go_format_float_json(v).unwrap_or_default()
}

fn attrs_to_map(attrs: &[otlp::KeyValue]) -> BTreeMap<String, String> {
    attrs
        .iter()
        .map(|kv| {
            (
                kv.key.clone(),
                kv.value
                    .as_ref()
                    .map(otlp::AnyValue::as_string)
                    .unwrap_or_default(),
            )
        })
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TranslationStrategy {
    UnderscoreEscapingWithSuffixes,
    UnderscoreEscapingWithoutSuffixes,
    NoUTF8EscapingWithSuffixes,
    NoTranslation,
}

impl TranslationStrategy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::UnderscoreEscapingWithSuffixes => "UnderscoreEscapingWithSuffixes",
            Self::UnderscoreEscapingWithoutSuffixes => "UnderscoreEscapingWithoutSuffixes",
            Self::NoUTF8EscapingWithSuffixes => "NoUTF8EscapingWithSuffixes",
            Self::NoTranslation => "NoTranslation",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "UnderscoreEscapingWithSuffixes" => Some(Self::UnderscoreEscapingWithSuffixes),
            "UnderscoreEscapingWithoutSuffixes" => Some(Self::UnderscoreEscapingWithoutSuffixes),
            "NoUTF8EscapingWithSuffixes" => Some(Self::NoUTF8EscapingWithSuffixes),
            "NoTranslation" => Some(Self::NoTranslation),
            _ => None,
        }
    }

    pub fn should_escape(&self) -> bool {
        matches!(
            self,
            Self::UnderscoreEscapingWithSuffixes | Self::UnderscoreEscapingWithoutSuffixes
        )
    }

    pub fn should_add_suffixes(&self) -> bool {
        matches!(
            self,
            Self::UnderscoreEscapingWithSuffixes | Self::NoUTF8EscapingWithSuffixes
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NameValidationScheme {
    Legacy,
    Utf8,
}

#[derive(Clone, Debug, Default)]
pub struct ResourceAttributePromotion {
    pub promote: Vec<String>,
    pub promote_all: bool,
    pub ignore: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct OtlpLimits {
    pub suffixes_enabled: bool,
    pub created_timestamp_zero_ingestion_enabled: bool,
    pub promote_resource_attributes: Vec<String>,
    pub keep_identifying_resource_attributes: bool,
    pub convert_histograms_to_nhcb: bool,
    pub promote_scope_metadata: bool,
    pub native_delta_ingestion: bool,
    pub translation_strategy: TranslationStrategy,
    pub name_validation_scheme: NameValidationScheme,
    pub label_name_underscore_sanitization: bool,
    pub label_name_preserve_multiple_underscores: bool,
}

impl Default for OtlpLimits {
    fn default() -> Self {
        Self {
            suffixes_enabled: false,
            created_timestamp_zero_ingestion_enabled: false,
            promote_resource_attributes: Vec::new(),
            keep_identifying_resource_attributes: false,
            convert_histograms_to_nhcb: false,
            promote_scope_metadata: false,
            native_delta_ingestion: false,
            translation_strategy: TranslationStrategy::UnderscoreEscapingWithoutSuffixes,
            name_validation_scheme: NameValidationScheme::Legacy,
            label_name_underscore_sanitization: true,
            label_name_preserve_multiple_underscores: true,
        }
    }
}

pub trait OtlpHandlerLimits {
    fn otel_metric_suffixes_enabled(&self, tenant: &str) -> bool;
    fn otel_created_timestamp_zero_ingestion_enabled(&self, tenant: &str) -> bool;
    fn promote_otel_resource_attributes(&self, tenant: &str) -> Vec<String>;
    fn otel_keep_identifying_resource_attributes(&self, tenant: &str) -> bool;
    fn otel_convert_histograms_to_nhcb(&self, tenant: &str) -> bool;
    fn otel_promote_scope_metadata(&self, tenant: &str) -> bool;
    fn otel_native_delta_ingestion(&self, tenant: &str) -> bool;
    fn otel_translation_strategy(&self, tenant: &str) -> TranslationStrategy;
    fn name_validation_scheme(&self, tenant: &str) -> NameValidationScheme;
    fn otel_label_name_underscore_sanitization(&self, tenant: &str) -> bool;
    fn otel_label_name_preserve_multiple_underscores(&self, tenant: &str) -> bool;
}

impl OtlpHandlerLimits for OtlpLimits {
    fn otel_metric_suffixes_enabled(&self, _tenant: &str) -> bool {
        self.suffixes_enabled
    }

    fn otel_created_timestamp_zero_ingestion_enabled(&self, _tenant: &str) -> bool {
        self.created_timestamp_zero_ingestion_enabled
    }

    fn promote_otel_resource_attributes(&self, _tenant: &str) -> Vec<String> {
        self.promote_resource_attributes.clone()
    }

    fn otel_keep_identifying_resource_attributes(&self, _tenant: &str) -> bool {
        self.keep_identifying_resource_attributes
    }

    fn otel_convert_histograms_to_nhcb(&self, _tenant: &str) -> bool {
        self.convert_histograms_to_nhcb
    }

    fn otel_promote_scope_metadata(&self, _tenant: &str) -> bool {
        self.promote_scope_metadata
    }

    fn otel_native_delta_ingestion(&self, _tenant: &str) -> bool {
        self.native_delta_ingestion
    }

    fn otel_translation_strategy(&self, _tenant: &str) -> TranslationStrategy {
        self.translation_strategy.clone()
    }

    fn name_validation_scheme(&self, _tenant: &str) -> NameValidationScheme {
        self.name_validation_scheme
    }

    fn otel_label_name_underscore_sanitization(&self, _tenant: &str) -> bool {
        self.label_name_underscore_sanitization
    }

    fn otel_label_name_preserve_multiple_underscores(&self, _tenant: &str) -> bool {
        self.label_name_preserve_multiple_underscores
    }
}

pub fn apply_translation_headers(
    strategy_header: &str,
    suffixes_header: &str,
    limits: &dyn OtlpHandlerLimits,
    limits_key: &str,
) -> Result<TranslationStrategy, String> {
    if !strategy_header.is_empty() {
        return TranslationStrategy::parse(strategy_header).ok_or_else(|| {
            format!(
                "invalid value for {OTLP_TRANSLATION_STRATEGY_HEADER} header: {strategy_header:?}"
            )
        });
    }
    let add_suffixes = match suffixes_header {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => true,
        "0" | "f" | "F" | "FALSE" | "false" | "False" => false,
        _ => {
            return Err(format!(
                "invalid value for {OTLP_ADD_SUFFIXES_HEADER} header: {suffixes_header:?}, expected \"true\" or \"false\""
            ))
        }
    };
    let mut strategy = limits.otel_translation_strategy(limits_key);
    strategy = match strategy {
        TranslationStrategy::UnderscoreEscapingWithSuffixes => {
            if add_suffixes {
                TranslationStrategy::UnderscoreEscapingWithSuffixes
            } else {
                TranslationStrategy::UnderscoreEscapingWithoutSuffixes
            }
        }
        TranslationStrategy::UnderscoreEscapingWithoutSuffixes => {
            if add_suffixes {
                TranslationStrategy::UnderscoreEscapingWithSuffixes
            } else {
                TranslationStrategy::UnderscoreEscapingWithoutSuffixes
            }
        }
        TranslationStrategy::NoUTF8EscapingWithSuffixes => {
            if add_suffixes {
                TranslationStrategy::NoUTF8EscapingWithSuffixes
            } else {
                TranslationStrategy::NoTranslation
            }
        }
        TranslationStrategy::NoTranslation => {
            if add_suffixes {
                TranslationStrategy::NoUTF8EscapingWithSuffixes
            } else {
                TranslationStrategy::NoTranslation
            }
        }
    };
    Ok(strategy)
}

pub fn validate_translation_strategy(
    strategy: &TranslationStrategy,
    limits: &dyn OtlpHandlerLimits,
    limits_key: &str,
) -> Result<(), String> {
    match limits.name_validation_scheme(limits_key) {
        NameValidationScheme::Legacy if !strategy.should_escape() => {
            return Err(format!(
                "metric and label name validation scheme is {}, but incompatible OTel translation strategy: {}",
                "legacy",
                strategy.as_str()
            ));
        }
        NameValidationScheme::Utf8 if strategy.should_escape() => {
            return Err(format!(
                "metric and label name validation scheme is {}, but incompatible OTel translation strategy: {}",
                "utf8",
                strategy.as_str()
            ));
        }
        _ => {}
    }
    let add_suffixes = limits.otel_metric_suffixes_enabled(limits_key);
    if add_suffixes != strategy.should_add_suffixes() {
        return Err(format!(
            "OTel metric suffixes are {}, but incompatible OTel translation strategy: {}",
            if add_suffixes { "enabled" } else { "disabled" },
            strategy.as_str()
        ));
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct ConversionOptions {
    pub add_suffixes: bool,
    pub enable_ct_zero_ingestion: bool,
    pub keep_identifying_resource_attributes: bool,
    pub convert_histograms_to_nhcb: bool,
    pub promote_scope_metadata: bool,
    pub promote_resource_attributes: Vec<String>,
    pub allow_delta_temporality: bool,
    pub allow_utf8: bool,
    pub underscore_sanitization: bool,
    pub preserve_multiple_underscores: bool,
}

impl Default for ConversionOptions {
    fn default() -> Self {
        Self {
            add_suffixes: false,
            enable_ct_zero_ingestion: false,
            keep_identifying_resource_attributes: false,
            convert_histograms_to_nhcb: false,
            promote_scope_metadata: false,
            promote_resource_attributes: Vec::new(),
            allow_delta_temporality: false,
            allow_utf8: false,
            underscore_sanitization: true,
            preserve_multiple_underscores: true,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ConversionOutput {
    pub timeseries: Vec<PreallocTimeseries>,
    pub metadata: Vec<cortexpb::MetricMetadata>,
    pub dropped: usize,
    pub error: Option<String>,
}

pub struct OtlpMimirConverter {
    pub appender: crate::otlpappender::MimirAppender,
    pub err: Vec<String>,
    seen_target_info: HashSet<(u64, i64)>,
    label_cache: HashMap<String, String>,
}

impl OtlpMimirConverter {
    pub fn new(appender: crate::otlpappender::MimirAppender) -> Self {
        Self {
            appender,
            err: Vec::new(),
            seen_target_info: HashSet::new(),
            label_cache: HashMap::new(),
        }
    }

    pub fn dropped_total(&self) -> usize {
        self.err.len()
    }

    pub fn err(&self) -> Option<mimir_storage::series::StorageError> {
        if self.err.is_empty() {
            None
        } else {
            Some(
                format!(
                    "otlp parse error: {}",
                    truncate_str(&self.err.join("\n"), MAX_ERR_MSG_LEN)
                )
                .into(),
            )
        }
    }

    pub fn to_series_and_metadata(
        &mut self,
        md: &otlp::MetricsData,
        opts: &ConversionOptions,
    ) -> (Vec<PreallocTimeseries>, Vec<cortexpb::MetricMetadata>) {
        self.appender.enable_created_timestamp_zero_ingestion = opts.enable_ct_zero_ingestion;
        self.convert(md, opts);
        self.appender.get_result()
    }

    fn convert(&mut self, md: &otlp::MetricsData, opts: &ConversionOptions) {
        if !self.err.is_empty() {
            return;
        }
        for resource_metrics in &md.resource_metrics {
            let resource_attrs = resource_metrics
                .resource
                .as_ref()
                .map(|r| attrs_to_map(&r.attributes))
                .unwrap_or_default();
            let mut resource_ctx =
                ResourceContext::new(resource_attrs, opts, &mut self.label_cache);
            let mut earliest = u64::MAX;
            let mut latest = 0u64;
            for scope_metrics in &resource_metrics.scope_metrics {
                let scope = scope_metrics.scope.as_ref();
                let scope_ctx = ScopeContext::new(
                    scope,
                    &scope_metrics.schema_url,
                    opts,
                    &mut self.label_cache,
                );
                for metric in &scope_metrics.metrics {
                    let (min_ts, max_ts) = metric_timestamps(metric);
                    earliest = earliest.min(min_ts);
                    latest = latest.max(max_ts);
                    self.convert_metric(metric, opts, &mut resource_ctx, &scope_ctx);
                }
            }
            if earliest < u64::MAX {
                self.add_target_info(&resource_ctx, opts, earliest, latest);
            }
        }
    }

    fn convert_metric(
        &mut self,
        metric: &otlp::Metric,
        opts: &ConversionOptions,
        resource: &mut ResourceContext,
        scope: &ScopeContext,
    ) {
        let mut temporalities: Vec<(bool, i32)> = Vec::new();
        match metric.data.as_ref() {
            Some(otlp::MetricData::Gauge(_)) => temporalities.push((false, 0)),
            Some(otlp::MetricData::Sum(sum)) => {
                temporalities.push((true, sum.aggregation_temporality))
            }
            Some(otlp::MetricData::Histogram(h)) => {
                temporalities.push((true, h.aggregation_temporality))
            }
            Some(otlp::MetricData::ExponentialHistogram(h)) => {
                temporalities.push((true, h.aggregation_temporality))
            }
            Some(otlp::MetricData::Summary(_)) => temporalities.push((false, 0)),
            None => {
                self.err.push("unsupported metric type".to_string());
                return;
            }
        }
        for (has_temporality, temporality) in temporalities {
            if has_temporality
                && temporality != otlp::AggregationTemporality::Cumulative as i32
                && !(opts.allow_delta_temporality
                    && temporality == otlp::AggregationTemporality::Delta as i32)
            {
                self.err.push(format!(
                    "invalid temporality and type combination for metric {:?}",
                    metric.name
                ));
                return;
            }
        }
        let metric_type = translator_metric_type(metric);
        let family_name = match build_metric_name(
            &metric.name,
            &metric.unit,
            metric_type,
            opts.add_suffixes,
            opts.allow_utf8,
        ) {
            Ok(name) => name,
            Err(err) => {
                self.err.push(err);
                return;
            }
        };
        let metadata = crate::otlpappender::Metadata {
            metric_type: otel_metric_metadata_type(metric),
            unit: unit_namer(&metric.unit, opts.allow_utf8),
            help: metric.description.clone(),
        };
        let append_opts = crate::otlpappender::AppendOptions {
            metadata,
            metric_family_name: family_name.clone(),
            exemplars: Vec::new(),
        };
        match metric.data.as_ref() {
            Some(otlp::MetricData::Gauge(gauge)) => {
                if gauge.data_points.is_empty() {
                    return;
                }
                for point in &gauge.data_points {
                    self.append_number_point(point, opts, resource, scope, &append_opts, false);
                }
            }
            Some(otlp::MetricData::Sum(sum)) => {
                if sum.data_points.is_empty() {
                    return;
                }
                for point in &sum.data_points {
                    self.append_number_point(point, opts, resource, scope, &append_opts, true);
                }
            }
            Some(otlp::MetricData::Histogram(histogram)) => {
                if histogram.data_points.is_empty() {
                    return;
                }
                for point in &histogram.data_points {
                    if opts.convert_histograms_to_nhcb {
                        self.append_nhcb_point(
                            point,
                            opts,
                            resource,
                            scope,
                            &family_name,
                            &append_opts,
                            histogram.aggregation_temporality,
                        );
                    } else {
                        self.append_classic_histogram_point(
                            point,
                            opts,
                            resource,
                            scope,
                            &family_name,
                            &append_opts,
                        );
                    }
                }
            }
            Some(otlp::MetricData::ExponentialHistogram(histogram)) => {
                if histogram.data_points.is_empty() {
                    return;
                }
                for point in &histogram.data_points {
                    self.append_exponential_point(
                        point,
                        opts,
                        resource,
                        scope,
                        &family_name,
                        &append_opts,
                        histogram.aggregation_temporality,
                    );
                }
            }
            Some(otlp::MetricData::Summary(summary)) => {
                if summary.data_points.is_empty() {
                    return;
                }
                for point in &summary.data_points {
                    self.append_summary_point(
                        point,
                        opts,
                        resource,
                        scope,
                        &family_name,
                        &append_opts,
                    );
                }
            }
            None => {}
        }
    }

    fn append_number_point(
        &mut self,
        point: &otlp::NumberDataPoint,
        opts: &ConversionOptions,
        resource: &ResourceContext,
        scope: &ScopeContext,
        append_opts: &crate::otlpappender::AppendOptions,
        include_exemplars: bool,
    ) {
        let mut labels = match create_attributes(
            &point.attributes,
            opts,
            resource,
            scope,
            &mut self.label_cache,
            &[("__name__", append_opts.metric_family_name.as_str())],
        ) {
            Ok(labels) => labels,
            Err(err) => {
                self.err.push(err);
                return;
            }
        };
        let mut append_opts = append_opts.clone();
        if include_exemplars {
            let exemplars = match self.get_exemplars(&point.exemplars, opts) {
                Ok(exemplars) => exemplars,
                Err(err) => {
                    self.err.push(err);
                    return;
                }
            };
            append_opts.exemplars = exemplars;
        }
        let value = if point.flags & 1 != 0 {
            f64::from_bits(STALE_NAN_BITS)
        } else {
            point.value()
        };
        if let Err(err) = self.appender.append_sample(
            std::mem::take(&mut labels),
            (point.start_time_unix_nano / 1_000_000) as i64,
            (point.time_unix_nano / 1_000_000) as i64,
            value,
            append_opts,
        ) {
            self.err.push(err);
        }
    }

    fn append_summary_point(
        &mut self,
        point: &otlp::SummaryDataPoint,
        opts: &ConversionOptions,
        resource: &ResourceContext,
        scope: &ScopeContext,
        family_name: &str,
        append_opts: &crate::otlpappender::AppendOptions,
    ) {
        let base = match create_attributes(
            &point.attributes,
            opts,
            resource,
            scope,
            &mut self.label_cache,
            &[],
        ) {
            Ok(labels) => labels,
            Err(err) => {
                self.err.push(err);
                return;
            }
        };
        let stale = point.flags & 1 != 0;
        let mut append_point = |name: String, value: f64, extra: Option<(&str, &str)>| {
            let mut labels = base.clone();
            if let Some((k, v)) = extra {
                set_label(&mut labels, k, v);
            }
            set_label(&mut labels, "__name__", &name);
            self.append_single(
                labels,
                point.start_time_unix_nano,
                point.time_unix_nano,
                value,
                append_opts,
            );
        };
        append_point(
            format!("{family_name}_sum"),
            if stale {
                f64::from_bits(STALE_NAN_BITS)
            } else {
                point.sum
            },
            None,
        );
        append_point(
            format!("{family_name}_count"),
            if stale {
                f64::from_bits(STALE_NAN_BITS)
            } else {
                point.count as f64
            },
            None,
        );
        for quantile in &point.quantile_values {
            append_point(
                family_name.to_string(),
                if stale {
                    f64::from_bits(STALE_NAN_BITS)
                } else {
                    quantile.value
                },
                Some(("quantile", &format_float(quantile.quantile))),
            );
        }
    }

    fn append_classic_histogram_point(
        &mut self,
        point: &otlp::HistogramDataPoint,
        opts: &ConversionOptions,
        resource: &ResourceContext,
        scope: &ScopeContext,
        family_name: &str,
        append_opts: &crate::otlpappender::AppendOptions,
    ) {
        let base = match create_attributes(
            &point.attributes,
            opts,
            resource,
            scope,
            &mut self.label_cache,
            &[],
        ) {
            Ok(labels) => labels,
            Err(err) => {
                self.err.push(err);
                return;
            }
        };
        let stale = point.flags & 1 != 0;
        let exemplars = match self.get_exemplars(&point.exemplars, opts) {
            Ok(exemplars) => exemplars,
            Err(err) => {
                self.err.push(err);
                return;
            }
        };
        if let Some(sum) = point.sum {
            let mut labels = base.clone();
            set_label(&mut labels, "__name__", &format!("{family_name}_sum"));
            self.append_single(
                labels,
                point.start_time_unix_nano,
                point.time_unix_nano,
                if stale {
                    f64::from_bits(STALE_NAN_BITS)
                } else {
                    sum
                },
                append_opts,
            );
        }
        let mut labels = base.clone();
        set_label(&mut labels, "__name__", &format!("{family_name}_count"));
        self.append_single(
            labels,
            point.start_time_unix_nano,
            point.time_unix_nano,
            if stale {
                f64::from_bits(STALE_NAN_BITS)
            } else {
                point.count as f64
            },
            append_opts,
        );

        let mut cumulative = 0u64;
        let mut next_exemplar = 0usize;
        for (i, bound) in point
            .explicit_bounds
            .iter()
            .enumerate()
            .take(point.bucket_counts.len())
        {
            cumulative = cumulative.saturating_add(point.bucket_counts[i]);
            if bound.is_infinite() && bound.is_sign_positive() {
                continue;
            }
            let mut point_exemplars = Vec::new();
            while next_exemplar < exemplars.len() && exemplars[next_exemplar].value <= *bound {
                point_exemplars.push(exemplars[next_exemplar].clone());
                next_exemplar += 1;
            }
            point_exemplars.sort_by_key(|a| a.timestamp_ms);
            let mut labels = base.clone();
            set_label(&mut labels, "__name__", &format!("{family_name}_bucket"));
            set_label(&mut labels, "le", &format_float(*bound));
            let mut opts = append_opts.clone();
            opts.exemplars = point_exemplars;
            self.append_single(
                labels,
                point.start_time_unix_nano,
                point.time_unix_nano,
                if stale {
                    f64::from_bits(STALE_NAN_BITS)
                } else {
                    cumulative as f64
                },
                &opts,
            );
        }
        let mut inf_exemplars = exemplars[next_exemplar..].to_vec();
        inf_exemplars.sort_by_key(|a| a.timestamp_ms);
        let mut labels = base;
        set_label(&mut labels, "__name__", &format!("{family_name}_bucket"));
        set_label(&mut labels, "le", "+Inf");
        let mut opts = append_opts.clone();
        opts.exemplars = inf_exemplars;
        self.append_single(
            labels,
            point.start_time_unix_nano,
            point.time_unix_nano,
            if stale {
                f64::from_bits(STALE_NAN_BITS)
            } else {
                point.count as f64
            },
            &opts,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn append_exponential_point(
        &mut self,
        point: &otlp::ExponentialHistogramDataPoint,
        opts: &ConversionOptions,
        resource: &ResourceContext,
        scope: &ScopeContext,
        family_name: &str,
        append_opts: &crate::otlpappender::AppendOptions,
        temporality: i32,
    ) {
        let histogram = match exponential_to_native(point, temporality) {
            Ok(histogram) => histogram,
            Err(err) => {
                self.err.push(err);
                return;
            }
        };
        let labels = match create_attributes(
            &point.attributes,
            opts,
            resource,
            scope,
            &mut self.label_cache,
            &[("__name__", family_name)],
        ) {
            Ok(labels) => labels,
            Err(err) => {
                self.err.push(err);
                return;
            }
        };
        let mut append_opts = append_opts.clone();
        append_opts.exemplars = match self.get_exemplars(&point.exemplars, opts) {
            Ok(exemplars) => exemplars,
            Err(err) => {
                self.err.push(err);
                return;
            }
        };
        if let Err(err) = self.appender.append_histogram(
            labels,
            (point.start_time_unix_nano / 1_000_000) as i64,
            (point.time_unix_nano / 1_000_000) as i64,
            histogram,
            append_opts,
        ) {
            self.err.push(err);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn append_nhcb_point(
        &mut self,
        point: &otlp::HistogramDataPoint,
        opts: &ConversionOptions,
        resource: &ResourceContext,
        scope: &ScopeContext,
        family_name: &str,
        append_opts: &crate::otlpappender::AppendOptions,
        temporality: i32,
    ) {
        let histogram = explicit_to_custom_buckets(point, temporality);
        let labels = match create_attributes(
            &point.attributes,
            opts,
            resource,
            scope,
            &mut self.label_cache,
            &[("__name__", family_name)],
        ) {
            Ok(labels) => labels,
            Err(err) => {
                self.err.push(err);
                return;
            }
        };
        let mut append_opts = append_opts.clone();
        append_opts.exemplars = match self.get_exemplars(&point.exemplars, opts) {
            Ok(exemplars) => exemplars,
            Err(err) => {
                self.err.push(err);
                return;
            }
        };
        if let Err(err) = self.appender.append_histogram(
            labels,
            (point.start_time_unix_nano / 1_000_000) as i64,
            (point.time_unix_nano / 1_000_000) as i64,
            histogram,
            append_opts,
        ) {
            self.err.push(err);
        }
    }

    fn append_single(
        &mut self,
        labels: PromLabels,
        start_ns: u64,
        time_ns: u64,
        value: f64,
        append_opts: &crate::otlpappender::AppendOptions,
    ) {
        if let Err(err) = self.appender.append_sample(
            labels,
            (start_ns / 1_000_000) as i64,
            (time_ns / 1_000_000) as i64,
            value,
            append_opts.clone(),
        ) {
            self.err.push(err);
        }
    }

    fn get_exemplars(
        &mut self,
        exemplars: &[otlp::Exemplar],
        _opts: &ConversionOptions,
    ) -> Result<Vec<cortexpb::Exemplar>, String> {
        let mut out = Vec::with_capacity(exemplars.len());
        for ex in exemplars {
            let mut labels = Vec::new();
            let mut rune_count = 0usize;
            let mut has_trace = false;
            let mut has_span = false;
            if !ex.trace_id.is_empty() {
                has_trace = true;
                let value = hex_lower(&ex.trace_id);
                rune_count += "trace_id".chars().count() + value.chars().count();
                labels.push(cortexpb::LabelPair::from_strs("trace_id", value));
            }
            if !ex.span_id.is_empty() {
                has_span = true;
                let value = hex_lower(&ex.span_id);
                rune_count += "span_id".chars().count() + value.chars().count();
                labels.push(cortexpb::LabelPair::from_strs("span_id", value));
            }
            let filtered: Vec<&otlp::KeyValue> = ex
                .filtered_attributes
                .iter()
                .filter(|kv| {
                    !((has_trace && kv.key == "trace_id") || (has_span && kv.key == "span_id"))
                })
                .collect();
            for kv in &filtered {
                rune_count += kv.key.chars().count()
                    + kv.value
                        .as_ref()
                        .map(otlp::AnyValue::as_string)
                        .unwrap_or_default()
                        .chars()
                        .count();
            }
            if rune_count <= 128 {
                for kv in filtered {
                    labels.push(cortexpb::LabelPair::from_strs(
                        &kv.key,
                        kv.value
                            .as_ref()
                            .map(otlp::AnyValue::as_string)
                            .unwrap_or_default(),
                    ));
                }
            }
            labels.sort_by(|a, b| a.name.cmp(&b.name));
            out.push(cortexpb::Exemplar {
                labels,
                value: ex.value(),
                timestamp_ms: (ex.time_unix_nano / 1_000_000) as i64,
            });
        }
        out.sort_by_key(|a| a.timestamp_ms);
        Ok(out)
    }

    fn add_target_info(
        &mut self,
        resource: &ResourceContext,
        opts: &ConversionOptions,
        earliest_ns: u64,
        latest_ns: u64,
    ) {
        if resource.attributes.is_empty() {
            return;
        }
        let identifying = ["service.namespace", "service.name", "service.instance.id"];
        let non_identifying = resource
            .attributes
            .keys()
            .filter(|key| !identifying.contains(&key.as_str()))
            .count();
        if !opts.keep_identifying_resource_attributes && non_identifying == 0 {
            return;
        }
        let ignore: &[&str] = if opts.keep_identifying_resource_attributes {
            &[]
        } else {
            &identifying
        };
        let mut target_opts = ConversionOptions {
            promote_resource_attributes: Vec::new(),
            ..opts.clone()
        };
        target_opts.promote_scope_metadata = false;
        let labels = match create_attributes_from_map(
            &resource.attributes,
            &target_opts,
            resource,
            &ScopeContext::empty(),
            &mut self.label_cache,
            ignore,
            &[("__name__", TARGET_INFO)],
            false,
        ) {
            Ok(labels) => labels,
            Err(err) => {
                self.err.push(err);
                return;
            }
        };
        if !labels
            .labels
            .iter()
            .any(|l| l.name == "job" || l.name == "instance")
        {
            return;
        }
        let append_opts = crate::otlpappender::AppendOptions {
            metadata: crate::otlpappender::Metadata {
                metric_type: metric_metadata::MetricType::Gauge,
                unit: String::new(),
                help: "Target metadata".to_string(),
            },
            metric_family_name: TARGET_INFO.to_string(),
            exemplars: Vec::new(),
        };
        let labels_hash = labels.hash();
        let interval_ms = DEFAULT_LOOKBACK_MS / 2;
        let earliest_ms = (earliest_ns / 1_000_000) as i64;
        let latest_ms = (latest_ns / 1_000_000) as i64;
        let mut timestamp = earliest_ms;
        while timestamp < latest_ms {
            if self.seen_target_info.insert((labels_hash, timestamp)) {
                if let Err(err) = self.appender.append_sample(
                    labels.clone(),
                    0,
                    timestamp,
                    1.0,
                    append_opts.clone(),
                ) {
                    self.err.push(err);
                }
            }
            timestamp = timestamp.saturating_add(interval_ms);
        }
        if self.seen_target_info.insert((labels_hash, latest_ms)) {
            if let Err(err) = self
                .appender
                .append_sample(labels, 0, latest_ms, 1.0, append_opts)
            {
                self.err.push(err);
            }
        }
    }
}

fn metric_timestamps(metric: &otlp::Metric) -> (u64, u64) {
    let mut min_ts = u64::MAX;
    let mut max_ts = 0u64;
    let mut observe = |ts: u64| {
        min_ts = min_ts.min(ts);
        max_ts = max_ts.max(ts);
    };
    match metric.data.as_ref() {
        Some(otlp::MetricData::Gauge(g)) => {
            for p in &g.data_points {
                observe(p.time_unix_nano);
            }
        }
        Some(otlp::MetricData::Sum(s)) => {
            for p in &s.data_points {
                observe(p.time_unix_nano);
            }
        }
        Some(otlp::MetricData::Histogram(h)) => {
            for p in &h.data_points {
                observe(p.time_unix_nano);
            }
        }
        Some(otlp::MetricData::ExponentialHistogram(h)) => {
            for p in &h.data_points {
                observe(p.time_unix_nano);
            }
        }
        Some(otlp::MetricData::Summary(s)) => {
            for p in &s.data_points {
                observe(p.time_unix_nano);
            }
        }
        None => {}
    }
    (min_ts, max_ts)
}

struct ResourceContext {
    attributes: BTreeMap<String, String>,
    job: String,
    instance: String,
    promoted: Vec<(String, String)>,
}

impl ResourceContext {
    fn new(
        attributes: BTreeMap<String, String>,
        opts: &ConversionOptions,
        cache: &mut HashMap<String, String>,
    ) -> Self {
        let mut job = String::new();
        if let Some(service_name) = attributes.get("service.name") {
            job = if let Some(namespace) = attributes.get("service.namespace") {
                format!("{namespace}/{service_name}")
            } else {
                service_name.clone()
            };
        }
        let instance = attributes
            .get("service.instance.id")
            .cloned()
            .unwrap_or_default();
        let mut promoted = Vec::new();
        if !opts.promote_resource_attributes.is_empty() {
            for key in &opts.promote_resource_attributes {
                if let Some(value) = attributes.get(key) {
                    if let Ok(name) = build_label_name(key, opts, cache) {
                        promoted.push((name, value.clone()));
                    }
                }
            }
        }
        Self {
            attributes,
            job,
            instance,
            promoted,
        }
    }
}

struct ScopeContext {
    name: String,
    version: String,
    schema_url: String,
    attrs: Vec<(String, String)>,
    enabled: bool,
}

impl ScopeContext {
    fn new(
        scope: Option<&otlp::InstrumentationScope>,
        schema_url: &str,
        opts: &ConversionOptions,
        cache: &mut HashMap<String, String>,
    ) -> Self {
        let Some(scope) = scope else {
            return Self::empty();
        };
        if !opts.promote_scope_metadata || scope.name.is_empty() {
            return Self::empty();
        }
        let mut attrs = Vec::new();
        for kv in &scope.attributes {
            if let Ok(name) = build_label_name(&format!("otel_scope_{}", kv.key), opts, cache) {
                attrs.push((
                    name,
                    kv.value
                        .as_ref()
                        .map(otlp::AnyValue::as_string)
                        .unwrap_or_default(),
                ));
            }
        }
        Self {
            name: scope.name.clone(),
            version: scope.version.clone(),
            schema_url: schema_url.to_string(),
            attrs,
            enabled: true,
        }
    }

    fn empty() -> Self {
        Self {
            name: String::new(),
            version: String::new(),
            schema_url: String::new(),
            attrs: Vec::new(),
            enabled: false,
        }
    }
}

fn create_attributes(
    attrs: &[otlp::KeyValue],
    opts: &ConversionOptions,
    resource: &ResourceContext,
    scope: &ScopeContext,
    cache: &mut HashMap<String, String>,
    extras: &[(&str, &str)],
) -> Result<PromLabels, String> {
    let attrs = attrs_to_map(attrs);
    create_attributes_from_map(
        &attrs,
        opts,
        resource,
        scope,
        cache,
        &["__name__"],
        extras,
        true,
    )
}

#[allow(clippy::too_many_arguments)]
fn create_attributes_from_map(
    attrs: &BTreeMap<String, String>,
    opts: &ConversionOptions,
    resource: &ResourceContext,
    scope: &ScopeContext,
    cache: &mut HashMap<String, String>,
    ignore: &[&str],
    extras: &[(&str, &str)],
    log_on_overwrite: bool,
) -> Result<PromLabels, String> {
    let mut sorted: Vec<(&String, &String)> = attrs
        .iter()
        .filter(|(key, _)| !ignore.contains(&key.as_str()))
        .collect();
    sorted.sort_by(|a, b| a.0.cmp(b.0));
    let mut builder: BTreeMap<String, String> = BTreeMap::new();
    if opts.allow_utf8 {
        for (key, value) in sorted {
            builder.insert(key.clone(), value.clone());
        }
    } else {
        for (key, value) in sorted {
            let final_key = build_label_name(key, opts, cache)?;
            if let Some(existing) = builder.get(&final_key).cloned() {
                if !existing.is_empty() {
                    builder.insert(final_key, format!("{existing};{value}"));
                    continue;
                }
            }
            builder.insert(final_key, value.clone());
        }
    }
    if !opts.promote_resource_attributes.is_empty() {
        for (name, value) in &resource.promoted {
            let existing = builder.entry(name.clone()).or_default();
            if existing.is_empty() {
                existing.clone_from(value);
            }
        }
    }
    if !resource.job.is_empty() {
        builder.insert("job".to_string(), resource.job.clone());
    }
    if !resource.instance.is_empty() {
        builder.insert("instance".to_string(), resource.instance.clone());
    }
    if scope.enabled {
        for (name, value) in &scope.attrs {
            builder.insert(name.clone(), value.clone());
        }
        builder.insert("otel_scope_name".to_string(), scope.name.clone());
        builder.insert("otel_scope_version".to_string(), scope.version.clone());
        builder.insert(
            "otel_scope_schema_url".to_string(),
            scope.schema_url.clone(),
        );
    }
    for (name, value) in extras {
        if name.len() > 4 && name.starts_with("__") && name.ends_with("__") {
            builder.insert((*name).to_string(), (*value).to_string());
            continue;
        }
        let name = build_label_name(name, opts, cache)?;
        let _ = log_on_overwrite;
        builder.insert(name, (*value).to_string());
    }
    Ok(PromLabels {
        // Go's labels.Builder drops labels without a value.
        labels: builder
            .into_iter()
            .filter(|(_, value)| !value.is_empty())
            .map(|(name, value)| PromLabel { name, value })
            .collect(),
    })
}

fn set_label(labels: &mut PromLabels, name: &str, value: &str) {
    if let Some(existing) = labels.labels.iter_mut().find(|l| l.name == name) {
        existing.value = value.to_string();
        return;
    }
    labels.labels.push(PromLabel {
        name: name.to_string(),
        value: value.to_string(),
    });
    labels.labels.sort_by(|a, b| a.name.cmp(&b.name));
}

fn build_label_name(
    label: &str,
    opts: &ConversionOptions,
    cache: &mut HashMap<String, String>,
) -> Result<String, String> {
    if let Some(cached) = cache.get(label) {
        return Ok(cached.clone());
    }
    let result = label_namer(label, opts)?;
    cache.insert(label.to_string(), result.clone());
    Ok(result)
}

fn label_namer(label: &str, opts: &ConversionOptions) -> Result<String, String> {
    if label.is_empty() {
        return Err("label name is empty".to_string());
    }
    if opts.allow_utf8 {
        if label.chars().all(|c| c == '_') {
            return Err(format!("label name {label:?} contains only underscores"));
        }
        return Ok(label.to_string());
    }
    let sanitized = sanitize_label_name(label, opts.preserve_multiple_underscores);
    let mut chars = sanitized.chars();
    let first = chars.next().ok_or_else(|| {
        format!("normalization for label name {label:?} resulted in invalid name")
    })?;
    let mut result = if first.is_ascii_digit() {
        format!("key_{sanitized}")
    } else if opts.underscore_sanitization
        && sanitized.starts_with('_')
        && !sanitized.starts_with("__")
    {
        format!("key{sanitized}")
    } else {
        sanitized
    };
    if result.chars().all(|c| c == '_') {
        return Err(format!(
            "normalization for label name {label:?} resulted in invalid name {result:?}"
        ));
    }
    if result.is_empty() {
        result.push('_');
    }
    Ok(result)
}

fn sanitize_label_name(name: &str, preserve_multiple_underscores: bool) -> String {
    if preserve_multiple_underscores {
        return name
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
    }
    let (is_reserved, inner) = if name.len() >= 4 && name.starts_with("__") && name.ends_with("__")
    {
        (true, &name[2..name.len() - 2])
    } else {
        (false, name)
    };
    let mut result = String::with_capacity(name.len());
    let mut prev_underscore = false;
    for c in inner.chars() {
        if c.is_ascii_alphanumeric() {
            result.push(c);
            prev_underscore = false;
        } else if !prev_underscore {
            result.push('_');
            prev_underscore = true;
        }
    }
    if is_reserved {
        format!("__{result}__")
    } else {
        result
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MetricKind {
    Unknown,
    NonMonotonicCounter,
    MonotonicCounter,
    Gauge,
    Histogram,
    ExponentialHistogram,
    Summary,
}

fn translator_metric_type(metric: &otlp::Metric) -> MetricKind {
    match metric.data.as_ref() {
        Some(otlp::MetricData::Gauge(_)) => MetricKind::Gauge,
        Some(otlp::MetricData::Sum(sum)) => {
            if sum.is_monotonic {
                MetricKind::MonotonicCounter
            } else {
                MetricKind::NonMonotonicCounter
            }
        }
        Some(otlp::MetricData::Histogram(_)) => MetricKind::Histogram,
        Some(otlp::MetricData::ExponentialHistogram(_)) => MetricKind::ExponentialHistogram,
        Some(otlp::MetricData::Summary(_)) => MetricKind::Summary,
        None => MetricKind::Unknown,
    }
}

fn otel_metric_metadata_type(metric: &otlp::Metric) -> metric_metadata::MetricType {
    match metric.data.as_ref() {
        Some(otlp::MetricData::Gauge(_)) => metric_metadata::MetricType::Gauge,
        Some(otlp::MetricData::Sum(sum)) => {
            if sum.aggregation_temporality == otlp::AggregationTemporality::Delta as i32 {
                metric_metadata::MetricType::Unknown
            } else if sum.is_monotonic {
                metric_metadata::MetricType::Counter
            } else {
                metric_metadata::MetricType::Gauge
            }
        }
        Some(otlp::MetricData::Histogram(h)) => {
            if h.aggregation_temporality == otlp::AggregationTemporality::Delta as i32 {
                metric_metadata::MetricType::Unknown
            } else {
                metric_metadata::MetricType::Histogram
            }
        }
        Some(otlp::MetricData::ExponentialHistogram(h)) => {
            if h.aggregation_temporality == otlp::AggregationTemporality::Delta as i32 {
                metric_metadata::MetricType::Unknown
            } else {
                metric_metadata::MetricType::Histogram
            }
        }
        Some(otlp::MetricData::Summary(_)) => metric_metadata::MetricType::Summary,
        None => metric_metadata::MetricType::Unknown,
    }
}

fn build_metric_name(
    name: &str,
    unit: &str,
    kind: MetricKind,
    add_suffixes: bool,
    allow_utf8: bool,
) -> Result<String, String> {
    if allow_utf8 {
        let mut result = name.to_string();
        if add_suffixes {
            // Match upstream otlptranslator MetricNamer.buildMetricName: trims happen top-to-bottom
            // while suffix appends are deferred (LIFO: main_unit, per_unit, _total, _ratio).
            let append_ratio = if unit == "1" && kind == MetricKind::Gauge {
                result = trim_suffix_and_delimiter(&result, "ratio")?;
                true
            } else {
                false
            };
            let append_total = if kind == MetricKind::MonotonicCounter {
                result = trim_suffix_and_delimiter(&result, "total")?;
                true
            } else {
                false
            };
            let (main_unit, per_unit) = build_unit_suffixes(unit);
            let append_per_unit = if !per_unit.is_empty() {
                result = trim_suffix_and_delimiter(&result, &per_unit)?;
                true
            } else {
                false
            };
            if !main_unit.is_empty() && !result.ends_with(&main_unit) {
                result.push('_');
                result.push_str(&main_unit);
            }
            if append_per_unit {
                result.push('_');
                result.push_str(&per_unit);
            }
            if append_total {
                result.push_str("_total");
            }
            if append_ratio {
                result.push_str("_ratio");
            }
        }
        return Ok(result);
    }
    let mut tokens: Vec<String> = if add_suffixes {
        name.split(|c: char| !is_valid_metric_char(c))
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect()
    } else {
        let joined = name
            .split(|c: char| !is_valid_metric_char(c) && c != '_')
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("_");
        let mut tokens = vec![joined];
        if tokens[0].starts_with(|c: char| c.is_ascii_digit()) {
            tokens[0].insert(0, '_');
        }
        tokens
    };
    if add_suffixes {
        let (main_unit_raw, per_unit_raw) = build_unit_suffixes(unit);
        let main_unit = cleanup_unit(&main_unit_raw);
        let mut per_unit = cleanup_unit(&per_unit_raw);
        let mut main_unit = main_unit;
        if tokens.iter().any(|t| t == &main_unit) {
            main_unit.clear();
        }
        if per_unit == "per_" {
            per_unit.clear();
        } else {
            while per_unit.ends_with('_') {
                per_unit.pop();
            }
            if tokens.iter().any(|t| t == &per_unit) {
                per_unit.clear();
            }
        }
        if !per_unit.is_empty() {
            while main_unit.ends_with('_') {
                main_unit.pop();
            }
        }
        if !main_unit.is_empty() {
            tokens.push(main_unit);
        }
        if !per_unit.is_empty() {
            tokens.push(per_unit);
        }
        if kind == MetricKind::MonotonicCounter {
            tokens.retain(|t| t != "total");
            tokens.push("total".to_string());
        }
        if unit == "1" && kind == MetricKind::Gauge {
            tokens.retain(|t| t != "ratio");
            tokens.push("ratio".to_string());
        }
    }
    let mut normalized = tokens.join("_");
    if normalized.is_empty() {
        return Err(format!(
            "normalization for metric {name:?} resulted in empty name"
        ));
    }
    if normalized.starts_with(|c: char| c.is_ascii_digit()) {
        normalized.insert(0, '_');
    }
    if normalized.chars().all(|c| c == '_') {
        return Err(format!(
            "normalization for metric {name:?} resulted in invalid name {normalized:?}"
        ));
    }
    Ok(normalized)
}

fn trim_suffix_and_delimiter(name: &str, suffix: &str) -> Result<String, String> {
    if let Some(prefix) = name.strip_suffix(suffix) {
        if prefix.len() > 1 {
            let cut = prefix.len() - 1;
            if !prefix.is_char_boundary(cut) {
                return Err(format!(
                    "trimming suffix {suffix:?} from metric {name:?} produced invalid UTF-8"
                ));
            }
            return Ok(prefix[..cut].to_string());
        }
    }
    Ok(name.to_string())
}

fn is_valid_metric_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == ':'
}

fn unit_namer(unit: &str, allow_utf8: bool) -> String {
    let (main, per) = build_unit_suffixes(unit);
    let (mut main, mut per) = if allow_utf8 {
        (main, per)
    } else {
        (cleanup_unit(&main), cleanup_unit(&per))
    };
    let mut result = match (main.is_empty(), per.is_empty()) {
        (false, false) => format!("{main}_{per}"),
        (false, true) => std::mem::take(&mut main),
        (true, false) => std::mem::take(&mut per),
        (true, true) => String::new(),
    };
    if result.starts_with('_') {
        result.remove(0);
    }
    if result.ends_with('_') {
        result.pop();
    }
    result
}

fn build_unit_suffixes(unit: &str) -> (String, String) {
    let mut split = unit.splitn(2, '/');
    let main = split.next().unwrap_or_default().trim();
    let per = split.next().unwrap_or_default().trim();
    let main = if main.is_empty() || main.contains(['{', '}']) {
        String::new()
    } else {
        unit_map(main).to_string()
    };
    let mut per = if per.is_empty() || per.contains(['{', '}']) {
        String::new()
    } else {
        per_unit_map(per).to_string()
    };
    if !per.is_empty() {
        per = format!("per_{per}");
    }
    (main, per)
}

fn unit_map(unit: &str) -> &str {
    match unit {
        "d" => "days",
        "h" => "hours",
        "min" => "minutes",
        "s" => "seconds",
        "ms" => "milliseconds",
        "us" => "microseconds",
        "ns" => "nanoseconds",
        "By" => "bytes",
        "KiBy" => "kibibytes",
        "MiBy" => "mebibytes",
        "GiBy" => "gibibytes",
        "TiBy" => "tibibytes",
        "KBy" => "kilobytes",
        "MBy" => "megabytes",
        "GBy" => "gigabytes",
        "TBy" => "terabytes",
        "m" => "meters",
        "V" => "volts",
        "A" => "amperes",
        "J" => "joules",
        "W" => "watts",
        "g" => "grams",
        "Cel" => "celsius",
        "Hz" => "hertz",
        "1" => "",
        "%" => "percent",
        other => other,
    }
}

fn per_unit_map(unit: &str) -> &str {
    match unit {
        "s" => "second",
        "m" => "minute",
        "h" => "hour",
        "d" => "day",
        "w" => "week",
        "mo" => "month",
        "y" => "year",
        other => other,
    }
}

fn cleanup_unit(unit: &str) -> String {
    let mut result = String::new();
    let mut prev_underscore = false;
    for c in unit.chars() {
        let c = if is_valid_metric_char(c) { c } else { '_' };
        if c == '_' {
            if !prev_underscore {
                result.push(c);
            }
            prev_underscore = true;
        } else {
            result.push(c);
            prev_underscore = false;
        }
    }
    result.strip_prefix('_').unwrap_or(&result).to_string()
}

/// Go `strconv.FormatFloat(value, 'f', -1, 64)`.
fn format_float(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value == f64::INFINITY {
        return "+Inf".to_string();
    }
    if value == f64::NEG_INFINITY {
        return "-Inf".to_string();
    }
    mimir_common::go_float::shortest(value)
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn exponential_to_native(
    point: &otlp::ExponentialHistogramDataPoint,
    temporality: i32,
) -> Result<cortexpb::Histogram, String> {
    let mut scale = point.scale;
    if scale < EXPONENTIAL_SCHEMA_MIN {
        return Err(format!(
            "cannot convert exponential to native histogram. Scale must be >= {EXPONENTIAL_SCHEMA_MIN}, was {scale}"
        ));
    }
    let mut scale_down = 0;
    if scale > EXPONENTIAL_SCHEMA_MAX {
        scale_down = scale - EXPONENTIAL_SCHEMA_MAX;
        scale = EXPONENTIAL_SCHEMA_MAX;
    }
    let empty_positive = otlp::Buckets::default();
    let positive = point.positive.as_ref().unwrap_or(&empty_positive);
    let negative = point.negative.as_ref().unwrap_or(&empty_positive);
    let (positive_spans, positive_deltas) =
        convert_buckets_layout(&positive.bucket_counts, positive.offset, scale_down, true);
    let (negative_spans, negative_deltas) =
        convert_buckets_layout(&negative.bucket_counts, negative.offset, scale_down, true);
    let stale = point.flags & 1 != 0;
    let sum = if stale {
        f64::from_bits(STALE_NAN_BITS)
    } else {
        point.sum.unwrap_or(0.0)
    };
    Ok(cortexpb::Histogram {
        count: Some(cortexpb::histogram::Count::CountInt(if stale {
            f64::from_bits(STALE_NAN_BITS).to_bits()
        } else {
            point.count
        })),
        sum,
        schema: scale,
        zero_threshold: point.zero_threshold,
        zero_count: Some(cortexpb::histogram::ZeroCount::ZeroCountInt(
            point.zero_count,
        )),
        negative_spans,
        negative_deltas,
        negative_counts: Vec::new(),
        positive_spans,
        positive_deltas,
        positive_counts: Vec::new(),
        reset_hint: if temporality == otlp::AggregationTemporality::Delta as i32 {
            cortexpb::histogram::ResetHint::Gauge as i32
        } else {
            cortexpb::histogram::ResetHint::Unknown as i32
        },
        timestamp: (point.time_unix_nano / 1_000_000) as i64,
        custom_values: Vec::new(),
    })
}

fn explicit_to_custom_buckets(
    point: &otlp::HistogramDataPoint,
    temporality: i32,
) -> cortexpb::Histogram {
    let mut offset = 0usize;
    while offset < point.bucket_counts.len() && point.bucket_counts[offset] == 0 {
        offset += 1;
    }
    let (positive_spans, positive_deltas) =
        convert_buckets_layout(&point.bucket_counts[offset..], offset as i32, 0, false);
    let stale = point.flags & 1 != 0;
    cortexpb::Histogram {
        count: Some(cortexpb::histogram::Count::CountInt(if stale {
            f64::from_bits(STALE_NAN_BITS).to_bits()
        } else {
            point.count
        })),
        sum: if stale {
            f64::from_bits(STALE_NAN_BITS)
        } else {
            point.sum.unwrap_or(0.0)
        },
        schema: CUSTOM_BUCKETS_SCHEMA,
        zero_threshold: 0.0,
        zero_count: Some(cortexpb::histogram::ZeroCount::ZeroCountInt(0)),
        negative_spans: Vec::new(),
        negative_deltas: Vec::new(),
        negative_counts: Vec::new(),
        positive_spans,
        positive_deltas,
        positive_counts: Vec::new(),
        reset_hint: if temporality == otlp::AggregationTemporality::Delta as i32 {
            cortexpb::histogram::ResetHint::Gauge as i32
        } else {
            cortexpb::histogram::ResetHint::Unknown as i32
        },
        timestamp: (point.time_unix_nano / 1_000_000) as i64,
        custom_values: point.explicit_bounds.clone(),
    }
}

fn convert_buckets_layout(
    bucket_counts: &[u64],
    offset: i32,
    scale_down: i32,
    adjust_offset: bool,
) -> (Vec<cortexpb::BucketSpan>, Vec<i64>) {
    if bucket_counts.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let mut spans = Vec::new();
    let mut deltas = Vec::new();
    let mut count = 0i64;
    let mut prev_count = 0i64;
    let mut bucket_idx = (offset >> scale_down) + 1;
    let mut last_idx = bucket_idx - 1;
    let initial_offset = if adjust_offset {
        (offset >> scale_down) + 1
    } else {
        offset
    };
    spans.push(cortexpb::BucketSpan {
        offset: initial_offset,
        length: 0,
    });
    for (i, bucket_count) in bucket_counts.iter().enumerate() {
        let next_bucket_idx = ((i as i32 + offset) >> scale_down) + 1;
        if bucket_idx == next_bucket_idx {
            count += *bucket_count as i64;
            continue;
        }
        if count != 0 {
            append_bucket(
                &mut spans,
                &mut deltas,
                &mut last_idx,
                bucket_idx,
                count,
                &mut prev_count,
            );
        }
        count = *bucket_count as i64;
        bucket_idx = next_bucket_idx;
    }
    append_bucket(
        &mut spans,
        &mut deltas,
        &mut last_idx,
        bucket_idx,
        count,
        &mut prev_count,
    );
    (spans, deltas)
}

fn append_bucket(
    spans: &mut Vec<cortexpb::BucketSpan>,
    deltas: &mut Vec<i64>,
    last_idx: &mut i32,
    bucket_idx: i32,
    count: i64,
    prev_count: &mut i64,
) {
    let gap = bucket_idx - *last_idx - 1;
    if gap > 2 {
        spans.push(cortexpb::BucketSpan {
            offset: gap,
            length: 0,
        });
    } else {
        for _ in 0..gap.max(0) {
            if let Some(last) = spans.last_mut() {
                last.length += 1;
            }
            deltas.push(-*prev_count);
            *prev_count = 0;
        }
    }
    if let Some(last) = spans.last_mut() {
        last.length += 1;
    }
    deltas.push(count - *prev_count);
    *prev_count = count;
    *last_idx = bucket_idx;
}

pub fn translate_buckets_layout(spans: &[cortexpb::BucketSpan], deltas: &[i64]) -> (i32, Vec<u64>) {
    if spans.is_empty() {
        return (0, Vec::new());
    }
    let first_offset = spans[0].offset;
    let mut bucket_count = spans[0].length as usize;
    for span in &spans[1..] {
        bucket_count += (span.offset + span.length as i32) as usize;
    }
    let mut buckets = vec![0u64; bucket_count];
    let mut bucket_idx = 0usize;
    let mut delta_idx = 0usize;
    let mut current = 0i64;
    let mut spans = spans.to_vec();
    spans[0].offset = 0;
    for span in spans {
        bucket_idx = (bucket_idx as i32 + span.offset) as usize;
        for _ in 0..span.length {
            if let Some(delta) = deltas.get(delta_idx) {
                current += *delta;
            }
            if let Some(bucket) = buckets.get_mut(bucket_idx) {
                *bucket = current as u64;
            }
            delta_idx += 1;
            bucket_idx += 1;
        }
    }
    (first_offset - 1, buckets)
}

fn truncate_str(value: &str, max_len: usize) -> String {
    if value.len() <= max_len {
        value.to_string()
    } else {
        value[..max_len].to_string()
    }
}

#[derive(Clone, Debug)]
pub enum NestedError {
    Message(String),
    Join(Vec<NestedError>),
}

impl NestedError {
    pub fn message(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }

    pub fn join(errors: Vec<NestedError>) -> Self {
        Self::Join(errors)
    }
}

pub fn truncated_error_message(errors: &[String], max_len: usize) -> String {
    let nested = NestedError::Join(
        errors
            .iter()
            .map(|error| NestedError::Message(error.clone()))
            .collect(),
    );
    truncated_nested_error_message(&nested, max_len)
}

/// Port of Go's errors.Join traversal in otel.go's truncatedErrorMessage.
pub fn truncated_nested_error_message(error: &NestedError, max_len: usize) -> String {
    let mut result = String::new();
    let mut stack = vec![error];
    while let Some(error) = stack.pop() {
        if result.len() >= max_len {
            break;
        }
        match error {
            NestedError::Message(message) => {
                if !result.is_empty() {
                    result.push('\n');
                }
                result.push_str(message);
            }
            NestedError::Join(errors) => {
                for error in errors.iter().rev() {
                    stack.push(error);
                }
            }
        }
    }
    truncate_str(&result, max_len)
}

pub fn otel_metrics_to_series_and_metadata(
    md: &otlp::MetricsData,
    opts: &ConversionOptions,
) -> ConversionOutput {
    let mut converter =
        OtlpMimirConverter::new(crate::otlpappender::MimirAppender::new_combined_appender());
    let (timeseries, metadata) = converter.to_series_and_metadata(md, opts);
    let dropped = converter.dropped_total();
    let error = converter.err();
    if timeseries.is_empty() && dropped > 0 {
        ConversionOutput {
            timeseries: Vec::new(),
            metadata: Vec::new(),
            dropped,
            error: error.map(|err| err.to_string()),
        }
    } else {
        ConversionOutput {
            timeseries,
            metadata,
            dropped,
            error: None,
        }
    }
}

// ---- HTTP handler ---------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct RetryConfig {
    pub enabled: bool,
    pub min_backoff_ms: i64,
    pub max_backoff_ms: i64,
}

#[derive(Clone, Debug)]
pub struct OtlpPushRequest {
    pub timeseries: Vec<PreallocTimeseries>,
    pub metadata: Vec<cortexpb::MetricMetadata>,
    pub source: cortexpb::write_request::SourceEnum,
    pub content_length: i64,
    pub uncompressed_body_size: usize,
    pub name_validation_scheme_override: Option<NameValidationScheme>,
    pub artificial_delay_ms: f64,
}

impl Default for OtlpPushRequest {
    fn default() -> Self {
        Self {
            timeseries: Vec::new(),
            metadata: Vec::new(),
            source: cortexpb::write_request::SourceEnum::Otlp,
            content_length: 0,
            uncompressed_body_size: 0,
            name_validation_scheme_override: None,
            artificial_delay_ms: -1.0,
        }
    }
}

impl OtlpPushRequest {
    pub fn write_request(&self) -> cortexpb::WriteRequest {
        cortexpb::WriteRequest {
            timeseries: self
                .timeseries
                .iter()
                .filter_map(|ts| ts.timeseries.as_deref().map(PoolTimeSeries::to_proto))
                .collect(),
            source: self.source as i32,
            metadata: self.metadata.clone(),
            symbols_rw2: Vec::new(),
            timeseries_rw2: Vec::new(),
            skip_label_validation: false,
            skip_label_count_validation: false,
        }
    }

    pub fn metric_name(&self, index: usize) -> Option<&str> {
        self.timeseries
            .get(index)?
            .timeseries
            .as_ref()?
            .labels
            .iter()
            .find(|l| l.name == "__name__")
            .map(|l| l.value.as_str())
    }
}

pub trait PushFn: Send + Sync {
    fn push(
        &self,
        req: &mut OtlpPushRequest,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

impl<F> PushFn for F
where
    F: Fn(&mut OtlpPushRequest) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
        + Send
        + Sync,
{
    fn push(
        &self,
        req: &mut OtlpPushRequest,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self(req)
    }
}

pub fn inspect_otlp_resource_metrics(
    metrics: &crate::push::PushMetrics,
    req: &otlp::MetricsData,
) -> bool {
    let mut has_job_or_instance = false;
    metrics.observe_otlp_array_lengths("resource_metrics", req.resource_metrics.len());
    for resource_metrics in &req.resource_metrics {
        if !has_job_or_instance {
            if let Some(resource) = &resource_metrics.resource {
                if resource
                    .attributes
                    .iter()
                    .any(|attr| attr.key == "job" || attr.key == "instance")
                {
                    has_job_or_instance = true;
                }
            }
        }
        metrics.observe_otlp_array_lengths("scope_metrics", resource_metrics.scope_metrics.len());
        for scope in &resource_metrics.scope_metrics {
            metrics.observe_otlp_array_lengths("metrics", scope.metrics.len());
        }
    }
    has_job_or_instance
}

#[derive(Clone, Debug)]
pub struct OtlpHttpError {
    pub code: u16,
    pub grpc_code: i32,
    pub message: String,
    pub soft: bool,
    pub rejected_data_points: i64,
    pub retry_after: bool,
}

impl OtlpHttpError {
    pub fn new(code: u16, grpc_code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            grpc_code,
            message: message.into(),
            soft: false,
            rejected_data_points: 0,
            retry_after: false,
        }
    }

    pub fn soft(mut self, rejected_data_points: i64) -> Self {
        self.soft = true;
        self.rejected_data_points = rejected_data_points;
        self
    }
}

pub trait OtlpPushError: std::error::Error {
    fn otlp_status(&self) -> OtlpHttpError;
}

impl OtlpPushError for OtlpHttpError {
    fn otlp_status(&self) -> OtlpHttpError {
        self.clone()
    }
}

impl std::fmt::Display for OtlpHttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for OtlpHttpError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DistributorError {
    pub cause: cortexpb::ErrorCause,
    pub soft: bool,
    pub rejected_samples: i64,
    pub http_status: Option<u16>,
    pub message: String,
}

impl DistributorError {
    pub fn new(cause: cortexpb::ErrorCause, message: impl Into<String>) -> Self {
        Self {
            cause,
            soft: false,
            rejected_samples: 0,
            http_status: None,
            message: message.into(),
        }
    }

    pub fn with_soft(mut self, soft: bool) -> Self {
        self.soft = soft;
        self
    }

    pub fn with_rejected_samples(mut self, rejected_samples: i64) -> Self {
        self.rejected_samples = rejected_samples;
        self
    }

    pub fn with_http_status(mut self, status: u16) -> Self {
        self.http_status = Some(status);
        self
    }
}

impl fmt::Display for DistributorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for DistributorError {}

fn error_cause_to_grpc_status(cause: cortexpb::ErrorCause) -> i32 {
    match cause {
        cortexpb::ErrorCause::BadData => 3,
        cortexpb::ErrorCause::TenantLimit => 9,
        cortexpb::ErrorCause::IngestionRateLimited
        | cortexpb::ErrorCause::RequestRateLimited
        | cortexpb::ErrorCause::ActiveSeriesLimited => 8,
        cortexpb::ErrorCause::ReplicasDidNotMatch => 6,
        cortexpb::ErrorCause::TooManyClusters => 9,
        cortexpb::ErrorCause::CircuitBreakerOpen | cortexpb::ErrorCause::InstanceLimit => 14,
        cortexpb::ErrorCause::MethodNotAllowed => 12,
        _ => 13,
    }
}

fn error_cause_to_http_status(cause: cortexpb::ErrorCause) -> u16 {
    match cause {
        cortexpb::ErrorCause::BadData | cortexpb::ErrorCause::TenantLimit => 400,
        cortexpb::ErrorCause::IngestionRateLimited
        | cortexpb::ErrorCause::RequestRateLimited
        | cortexpb::ErrorCause::ActiveSeriesLimited => 429,
        cortexpb::ErrorCause::ReplicasDidNotMatch => 202,
        cortexpb::ErrorCause::TooManyClusters => 400,
        cortexpb::ErrorCause::TsdbUnavailable
        | cortexpb::ErrorCause::ServiceUnavailable
        | cortexpb::ErrorCause::CircuitBreakerOpen
        | cortexpb::ErrorCause::InstanceLimit => 503,
        cortexpb::ErrorCause::MethodNotAllowed => 501,
        _ => 500,
    }
}

fn error_chain_find<'a, T: std::error::Error + 'static>(
    err: &'a (dyn std::error::Error + 'static),
) -> Option<&'a T> {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if let Some(found) = e.downcast_ref::<T>() {
            return Some(found);
        }
        cur = e.source();
    }
    None
}

fn common_cause_to_cortex(cause: mimir_common::errors::ErrorCause) -> cortexpb::ErrorCause {
    match cause {
        mimir_common::errors::ErrorCause::Unknown => cortexpb::ErrorCause::Unknown,
        mimir_common::errors::ErrorCause::ReplicasDidNotMatch => {
            cortexpb::ErrorCause::ReplicasDidNotMatch
        }
        mimir_common::errors::ErrorCause::TooManyClusters => cortexpb::ErrorCause::TooManyClusters,
        mimir_common::errors::ErrorCause::BadData => cortexpb::ErrorCause::BadData,
        mimir_common::errors::ErrorCause::IngestionRateLimited => {
            cortexpb::ErrorCause::IngestionRateLimited
        }
        mimir_common::errors::ErrorCause::RequestRateLimited => {
            cortexpb::ErrorCause::RequestRateLimited
        }
        mimir_common::errors::ErrorCause::InstanceLimit => cortexpb::ErrorCause::InstanceLimit,
        mimir_common::errors::ErrorCause::ServiceUnavailable => {
            cortexpb::ErrorCause::ServiceUnavailable
        }
        mimir_common::errors::ErrorCause::TsdbUnavailable => cortexpb::ErrorCause::TsdbUnavailable,
        mimir_common::errors::ErrorCause::TooBusy => cortexpb::ErrorCause::TooBusy,
        mimir_common::errors::ErrorCause::CircuitBreakerOpen => {
            cortexpb::ErrorCause::CircuitBreakerOpen
        }
        mimir_common::errors::ErrorCause::MethodNotAllowed => {
            cortexpb::ErrorCause::MethodNotAllowed
        }
        mimir_common::errors::ErrorCause::TenantLimit => cortexpb::ErrorCause::TenantLimit,
        mimir_common::errors::ErrorCause::ActiveSeriesLimited => {
            cortexpb::ErrorCause::ActiveSeriesLimited
        }
    }
}

fn error_with_status_http_code(ews: &mimir_common::errors::ErrorWithStatus) -> u16 {
    if ews.ctx_err == Some(mimir_common::errors::ContextError::Canceled) {
        return 499;
    }
    if ews.ctx_err == Some(mimir_common::errors::ContextError::DeadlineExceeded) {
        return 503;
    }
    if let Some(code) = ews.http_status {
        return code;
    }
    if let Some(details) = ews.details {
        return error_cause_to_http_status(common_cause_to_cortex(details.cause));
    }
    503
}

pub fn to_otlp_grpc_http_status(err: &(dyn std::error::Error + 'static)) -> (i32, u16, bool) {
    if mimir_common::errors::error_has_context_error(
        err,
        mimir_common::errors::ContextError::Canceled,
    ) {
        return (1, 499, false);
    }
    if mimir_common::errors::error_has_context_error(
        err,
        mimir_common::errors::ContextError::DeadlineExceeded,
    ) {
        return (4, 503, false);
    }
    if let Some(ews) = error_chain_find::<mimir_common::errors::ErrorWithStatus>(err) {
        let http = error_with_status_http_code(ews);
        let soft = ews.details.map(|d| d.soft).unwrap_or(false);
        let grpc = if let Some(details) = ews.details {
            error_cause_to_grpc_status(common_cause_to_cortex(details.cause))
        } else {
            ews.grpc_code as i32
        };
        return (grpc, http_retryable_to_otlp_retryable(http), soft);
    }
    if let Some(status) = crate::errors::tonic_status_in_chain(err) {
        let http = crate::errors::http_status_or_unavailable(status);
        return (
            crate::errors::status_http_code(status).unwrap_or(status.code() as i32),
            http_retryable_to_otlp_retryable(http),
            false,
        );
    }
    let Some(distributor) = err.downcast_ref::<DistributorError>() else {
        return (13, 503, false);
    };
    let grpc_code = error_cause_to_grpc_status(distributor.cause);
    let http_code = distributor
        .http_status
        .unwrap_or_else(|| error_cause_to_http_status(distributor.cause));
    (
        grpc_code,
        http_retryable_to_otlp_retryable(http_code),
        distributor.soft,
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

pub fn valid_utf8_message(message: &str) -> String {
    String::from_utf8_lossy(message.as_bytes()).into_owned()
}

pub fn write_otlp_response(
    request_content_type: Option<&str>,
    http_code: u16,
    payload: &[u8],
    payload_is_json: bool,
) -> Response<Vec<u8>> {
    let content_type = match request_content_type {
        Some(PB_CONTENT_TYPE) | Some(JSON_CONTENT_TYPE) => {
            request_content_type.unwrap_or(PB_CONTENT_TYPE)
        }
        _ => PB_CONTENT_TYPE,
    };
    let mut builder = Response::builder()
        .status(http_code)
        .header("X-Content-Type-Options", "nosniff")
        .header(CONTENT_TYPE, content_type)
        .header(CONTENT_LENGTH, payload.len().to_string());
    if payload_is_json && content_type == PB_CONTENT_TYPE {
        builder = builder.header(CONTENT_TYPE, JSON_CONTENT_TYPE);
    }
    builder.body(payload.to_vec()).unwrap_or_else(|_| {
        Response::builder()
            .status(500)
            .header("X-Content-Type-Options", "nosniff")
            .header(CONTENT_TYPE, "text/plain")
            .header(CONTENT_LENGTH, "0")
            .body(Vec::new())
            .unwrap_or_else(|_| Response::new(Vec::new()))
    })
}

#[derive(serde::Serialize)]
struct GoExportMetricsServiceResponse<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    partial_success: Option<GoExportMetricsPartialSuccess<'a>>,
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

#[derive(serde::Serialize)]
struct GoExportMetricsPartialSuccess<'a> {
    #[serde(skip_serializing_if = "is_zero_i64")]
    rejected_data_points: i64,
    #[serde(skip_serializing_if = "str::is_empty")]
    error_message: &'a str,
}

pub fn marshal_export_response(
    content_type: Option<&str>,
    response: &otlp::ExportMetricsServiceResponse,
) -> (Vec<u8>, bool) {
    if content_type == Some(JSON_CONTENT_TYPE) {
        // Matches Go encoding/json.Marshal on colmetricpb.ExportMetricsServiceResponse.
        let wire = GoExportMetricsServiceResponse {
            partial_success: response.partial_success.as_ref().map(|p| {
                GoExportMetricsPartialSuccess {
                    rejected_data_points: p.rejected_data_points,
                    error_message: &p.error_message,
                }
            }),
        };
        (
            go_json_html_escape(serde_json::to_vec(&wire).unwrap_or_else(|_| b"{}".to_vec())),
            true,
        )
    } else {
        (response.encode_to_vec(), false)
    }
}

pub fn marshal_status(content_type: Option<&str>, status: &google_rpc::Status) -> (Vec<u8>, bool) {
    if content_type == Some(JSON_CONTENT_TYPE) {
        let mut root = JsonMap::new();
        if status.code != 0 {
            root.insert("code".to_string(), JsonValue::from(status.code));
        }
        if !status.message.is_empty() {
            root.insert(
                "message".to_string(),
                JsonValue::String(status.message.clone()),
            );
        }
        if !status.details.is_empty() {
            root.insert(
                "details".to_string(),
                JsonValue::Array(
                    status
                        .details
                        .iter()
                        .map(|any| {
                            let mut obj = JsonMap::new();
                            obj.insert(
                                "@type".to_string(),
                                JsonValue::String(any.type_url.clone()),
                            );
                            obj.insert(
                                "value".to_string(),
                                JsonValue::String(encode_base64(&any.value)),
                            );
                            JsonValue::Object(obj)
                        })
                        .collect(),
                ),
            );
        }
        (
            go_json_html_escape(serde_json::to_vec(&root).unwrap_or_else(|_| b"{}".to_vec())),
            true,
        )
    } else {
        (status.encode_to_vec(), false)
    }
}

/// Go `encoding/json` escapes `<`, `>`, `&`, U+2028 and U+2029 inside strings.
fn go_json_html_escape(encoded: Vec<u8>) -> Vec<u8> {
    let text = String::from_utf8_lossy(&encoded);
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '<' => out.push_str("\\u003c"),
            '>' => out.push_str("\\u003e"),
            '&' => out.push_str("\\u0026"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c => out.push(c),
        }
    }
    out.into_bytes()
}

pub fn write_error_response(
    request_content_type: Option<&str>,
    http_code: u16,
    grpc_code: i32,
    message: &str,
) -> Response<Vec<u8>> {
    let status = google_rpc::Status {
        code: grpc_code,
        message: valid_utf8_message(message),
        details: Vec::new(),
    };
    let (payload, is_json) = marshal_status(request_content_type, &status);
    write_otlp_response(request_content_type, http_code, &payload, is_json)
}

pub fn write_success_response(
    request_content_type: Option<&str>,
    rejected_data_points: i64,
    error_message: String,
) -> Response<Vec<u8>> {
    let response = otlp::ExportMetricsServiceResponse {
        partial_success: if rejected_data_points == 0 && error_message.is_empty() {
            None
        } else {
            Some(otlp::ExportMetricsPartialSuccess {
                rejected_data_points,
                error_message,
            })
        },
    };
    let (payload, is_json) = marshal_export_response(request_content_type, &response);
    write_otlp_response(request_content_type, 200, &payload, is_json)
}

fn add_error_headers(
    headers: &mut http::HeaderMap,
    retry: &RetryConfig,
    request: &Request<Vec<u8>>,
) {
    if retry.enabled {
        let retry_attempt = request
            .headers()
            .get("Retry-Attempt")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let seconds = calculate_retry_after(retry_attempt, retry);
        if let Ok(value) = HeaderValue::from_str(&seconds) {
            headers.insert("Retry-After", value);
        }
    }
}

fn calculate_retry_after(retry_attempt: &str, retry: &RetryConfig) -> String {
    let attempt = retry_attempt.parse::<u32>().unwrap_or(0);
    let backoff = if attempt == 0 {
        retry.min_backoff_ms
    } else {
        retry
            .min_backoff_ms
            .saturating_mul(1i64.checked_shl(attempt.min(30)).unwrap_or(i64::MAX))
            .min(retry.max_backoff_ms)
    };
    let seconds = (backoff as f64 / 1000.0).ceil().max(0.0) as i64;
    seconds.to_string()
}

pub struct OtlpHandlerConfig {
    pub max_recv_msg_size: usize,
    pub allow_translation_headers: bool,
    pub retry: RetryConfig,
    pub tenant_id: String,
    pub limits: OtlpLimits,
    pub resource_attribute_promotion: ResourceAttributePromotion,
    pub keep_identifying_resource_attributes: bool,
    pub push_metrics: Option<crate::push::PushMetrics>,
}

impl Default for OtlpHandlerConfig {
    fn default() -> Self {
        Self {
            max_recv_msg_size: 100 * 1024 * 1024,
            allow_translation_headers: false,
            retry: RetryConfig::default(),
            tenant_id: "fake".to_string(),
            limits: OtlpLimits::default(),
            resource_attribute_promotion: ResourceAttributePromotion::default(),
            keep_identifying_resource_attributes: false,
            push_metrics: None,
        }
    }
}

pub fn otlp_handler<F>(
    config: OtlpHandlerConfig,
    push: F,
) -> impl Fn(Request<Vec<u8>>) -> Response<Vec<u8>> + Send + Sync + 'static
where
    F: Fn(&mut OtlpPushRequest) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
        + Send
        + Sync
        + 'static,
{
    move |request: Request<Vec<u8>>| {
        let request_content_type = request
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let response_content_type = match request_content_type.as_deref() {
            Some(PB_CONTENT_TYPE) | Some(JSON_CONTENT_TYPE) => request_content_type.clone(),
            _ => Some(PB_CONTENT_TYPE.to_string()),
        };
        let content_encoding = request
            .headers()
            .get(CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let content_length = request.body().len() as i64;
        if content_length > config.max_recv_msg_size as i64 {
            let size_error = if content_encoding.is_empty() {
                DistributorMaxOtlpRequestSizeError {
                    compressed: 0,
                    actual: content_length as usize,
                    limit: config.max_recv_msg_size,
                }
            } else {
                DistributorMaxOtlpRequestSizeError {
                    compressed: content_length as usize,
                    actual: 0,
                    limit: config.max_recv_msg_size,
                }
            };
            let err = write_error_response(
                response_content_type.as_deref(),
                413,
                413,
                &size_error.to_string(),
            );
            return err;
        }
        let compression = match content_encoding.as_str() {
            "" => Compression::None,
            "gzip" => Compression::Gzip,
            "lz4" => Compression::Lz4,
            "zstd" => Compression::Zstd,
            other => {
                return write_error_response(
                    response_content_type.as_deref(),
                    415,
                    415,
                    &format!(
                        "unsupported compression: {other}. Only \"gzip\", \"lz4\", \"zstd\", or no compression supported"
                    ),
                )
            }
        };
        let decoded = match decompress(request.body(), compression, config.max_recv_msg_size) {
            Ok(decoded) => decoded,
            Err(err) => {
                let too_large = matches!(err, DecodeError::TooLarge { .. });
                let message = match err {
                    DecodeError::TooLarge {
                        compressed,
                        actual,
                        limit,
                    } => DistributorMaxOtlpRequestSizeError {
                        compressed,
                        actual,
                        limit,
                    }
                    .to_string(),
                    DecodeError::Message(msg) => msg,
                };
                return write_error_response(
                    response_content_type.as_deref(),
                    if too_large { 413 } else { 400 },
                    if too_large { 413 } else { 400 },
                    &message,
                );
            }
        };
        let md = match request_content_type.as_deref() {
            Some(PB_CONTENT_TYPE) => match parse_otlp_protobuf(&decoded) {
                Ok(md) => md,
                Err(err) => {
                    let message = if err.to_string().contains("buffer underflow") {
                        "unexpected EOF".to_string()
                    } else {
                        err.to_string()
                    };
                    return write_error_response(
                        response_content_type.as_deref(),
                        400,
                        400,
                        &message,
                    )
                }
            },
            Some(JSON_CONTENT_TYPE) => match parse_otlp_json(&decoded) {
                Ok(md) => md,
                Err(err) => {
                    return write_error_response(
                        response_content_type.as_deref(),
                        400,
                        400,
                        &err,
                    )
                }
            },
            _ => {
                return write_error_response(
                    response_content_type.as_deref(),
                    415,
                    415,
                    &format!(
                        "unsupported content type: {}, supported: [{JSON_CONTENT_TYPE}, {PB_CONTENT_TYPE}]",
                        request_content_type.as_deref().unwrap_or("")
                    ),
                )
            }
        };
        let tenant = config.tenant_id.clone();
        let promote_resource_attributes = if config.resource_attribute_promotion.promote.is_empty()
            && !config.resource_attribute_promotion.promote_all
        {
            config.limits.promote_resource_attributes.clone()
        } else if config.resource_attribute_promotion.promote_all {
            config.resource_attribute_promotion.ignore.to_vec()
        } else {
            config.resource_attribute_promotion.promote.clone()
        };
        let mut scheme_override = None;
        let mut strategy = config.limits.otel_translation_strategy(&tenant);
        let mut translation_headers_applied = false;
        if config.allow_translation_headers {
            let strategy_header = request
                .headers()
                .get(OTLP_TRANSLATION_STRATEGY_HEADER)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let suffixes_header = request
                .headers()
                .get(OTLP_ADD_SUFFIXES_HEADER)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if !strategy_header.is_empty() || !suffixes_header.is_empty() {
                match apply_translation_headers(
                    strategy_header,
                    suffixes_header,
                    &config.limits,
                    &tenant,
                ) {
                    Ok(s) => strategy = s,
                    Err(err) => {
                        return write_error_response(response_content_type.as_deref(), 400, 3, &err)
                    }
                }
                translation_headers_applied = true;
                if !strategy.should_escape()
                    && config.limits.name_validation_scheme(&tenant) != NameValidationScheme::Utf8
                {
                    scheme_override = Some(NameValidationScheme::Utf8);
                }
            }
        }
        if !translation_headers_applied {
            if let Err(err) = validate_translation_strategy(&strategy, &config.limits, &tenant) {
                let _ = err;
            }
        }
        if let Some(metrics) = &config.push_metrics {
            metrics.inc_otlp_request(&tenant);
            metrics.observe_request_body_size(
                &tenant,
                "otlp",
                decoded.len() as i64,
                content_length,
            );
            metrics.inc_otlp_content_type(request_content_type.as_deref().unwrap_or(""));
            if inspect_otlp_resource_metrics(metrics, &md) {
                metrics.inc_otlp_request_with_job_or_instance_resource_attribute(&tenant);
            }
        }
        let conversion_opts = ConversionOptions {
            add_suffixes: strategy.should_add_suffixes(),
            enable_ct_zero_ingestion: config
                .limits
                .otel_created_timestamp_zero_ingestion_enabled(&tenant),
            keep_identifying_resource_attributes: config.keep_identifying_resource_attributes
                || config
                    .limits
                    .otel_keep_identifying_resource_attributes(&tenant),
            convert_histograms_to_nhcb: config.limits.otel_convert_histograms_to_nhcb(&tenant),
            promote_scope_metadata: config.limits.otel_promote_scope_metadata(&tenant),
            promote_resource_attributes,
            allow_delta_temporality: config.limits.otel_native_delta_ingestion(&tenant),
            allow_utf8: !strategy.should_escape(),
            underscore_sanitization: config
                .limits
                .otel_label_name_underscore_sanitization(&tenant),
            preserve_multiple_underscores: config
                .limits
                .otel_label_name_preserve_multiple_underscores(&tenant),
        };
        let mut converter =
            OtlpMimirConverter::new(crate::otlpappender::MimirAppender::new_combined_appender());
        let (timeseries, metadata) = converter.to_series_and_metadata(&md, &conversion_opts);
        let mut push_req = OtlpPushRequest {
            timeseries,
            metadata,
            content_length,
            uncompressed_body_size: decoded.len(),
            name_validation_scheme_override: scheme_override,
            ..OtlpPushRequest::default()
        };
        let push_result = crate::distributor::with_push_uncompressed_body_size(
            push_req.uncompressed_body_size,
            || push(&mut push_req),
        );
        if let Err(err) = push_result {
            if mimir_common::errors::error_has_context_error(
                err.as_ref(),
                mimir_common::errors::ContextError::Canceled,
            ) {
                return write_error_response(
                    response_content_type.as_deref(),
                    499,
                    1,
                    "push request context canceled",
                );
            }
            if let Some(too_long) =
                error_chain_find::<crate::validate::LabelValueTooLongError>(err.as_ref())
            {
                let value_trunc: String = too_long.label.value.chars().take(200).collect();
                let series_trunc: String = too_long.series.chars().take(200).collect();
                let msg = format!(
                    "received a metric whose attribute value length of {} exceeds the limit of {}, attribute: '{}', value: '{}' (truncated) metric: '{}'. See: https://grafana.com/docs/grafana-cloud/send-data/otlp/otlp-format-considerations/#metrics-ingestion-limits",
                    too_long.label.value.len(),
                    too_long.limit,
                    too_long.label.name,
                    value_trunc,
                    series_trunc,
                );
                return write_error_response(response_content_type.as_deref(), 400, 3, &msg);
            }
            let status = if let Some(otlp_err) = err.downcast_ref::<OtlpHttpError>() {
                otlp_err.clone()
            } else if let Some(ews) =
                error_chain_find::<mimir_common::errors::ErrorWithStatus>(err.as_ref())
            {
                let (grpc, http, soft) = to_otlp_grpc_http_status(ews);
                OtlpHttpError {
                    code: http,
                    grpc_code: grpc,
                    message: ews.message.clone(),
                    soft,
                    rejected_data_points: ews.details.map(|d| d.rejected_samples).unwrap_or(0),
                    retry_after: false,
                }
            } else if mimir_common::errors::error_has_context_error(
                err.as_ref(),
                mimir_common::errors::ContextError::DeadlineExceeded,
            ) {
                OtlpHttpError {
                    code: 503,
                    grpc_code: 4,
                    message: err.to_string(),
                    soft: false,
                    rejected_data_points: 0,
                    retry_after: false,
                }
            } else if let Some(dist_err) = err.downcast_ref::<DistributorError>() {
                let (grpc, http, soft) = to_otlp_grpc_http_status(dist_err);
                OtlpHttpError {
                    code: http,
                    grpc_code: grpc,
                    message: dist_err.message.clone(),
                    soft,
                    rejected_data_points: dist_err.rejected_samples,
                    retry_after: false,
                }
            } else if let Some(status) = crate::errors::tonic_status_in_chain(err.as_ref()) {
                OtlpHttpError {
                    code: http_retryable_to_otlp_retryable(
                        crate::errors::http_status_or_unavailable(status),
                    ),
                    grpc_code: crate::errors::status_http_code(status)
                        .unwrap_or(status.code() as i32),
                    message: status.message().to_string(),
                    soft: false,
                    rejected_data_points: 0,
                    retry_after: false,
                }
            } else {
                OtlpHttpError {
                    code: 503,
                    grpc_code: 503,
                    message: err.to_string(),
                    soft: false,
                    rejected_data_points: 0,
                    retry_after: false,
                }
            };
            if status.soft {
                let mut response = write_success_response(
                    response_content_type.as_deref(),
                    status.rejected_data_points,
                    status.message,
                );
                add_success_headers(response.headers_mut(), push_req.artificial_delay_ms);
                return response;
            }
            let mut response = write_error_response(
                response_content_type.as_deref(),
                status.code,
                status.grpc_code,
                &status.message,
            );
            if status.retry_after || status.code == 429 || status.code / 100 == 5 {
                add_error_headers(response.headers_mut(), &config.retry, &request);
            }
            return response;
        }
        if let Some(otlp_err) = converter.err() {
            return write_error_response(
                response_content_type.as_deref(),
                400,
                400,
                &otlp_err.to_string(),
            );
        }
        let mut response =
            write_success_response(response_content_type.as_deref(), 0, String::new());
        add_success_headers(response.headers_mut(), push_req.artificial_delay_ms);
        response
    }
}

// ---- Influx line protocol compatibility ----------------------------------
// Ported from pkg/distributor/influx.go and influxpush/parser.go.

#[derive(Clone, Debug)]
pub struct InfluxHandlerConfig {
    pub max_recv_msg_size: usize,
    pub retry: RetryConfig,
    pub tenant_id: String,
    pub push_metrics: Option<crate::push::PushMetrics>,
}

impl Default for InfluxHandlerConfig {
    fn default() -> Self {
        Self {
            max_recv_msg_size: 1 << 20,
            retry: RetryConfig::default(),
            tenant_id: "fake".to_string(),
            push_metrics: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InfluxReadLimitExceeded;

impl fmt::Display for InfluxReadLimitExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("read limit exceeded")
    }
}

impl std::error::Error for InfluxReadLimitExceeded {}

#[derive(Clone, Debug, PartialEq)]
pub struct InfluxPoint {
    pub measurement: String,
    pub tags: Vec<(String, String)>,
    pub fields: Vec<(String, f64)>,
    pub timestamp_ns: i64,
}

pub fn timeseries_to_influx_request(timeseries: &[cortexpb::TimeSeries]) -> String {
    let mut result = String::new();
    for ts in timeseries {
        let mut name = String::new();
        let mut others = Vec::new();
        for label in &ts.labels {
            let key = label.name_str().unwrap_or_default();
            let value = label.value_str().unwrap_or_default();
            if key == "__name__" {
                name = value.to_string();
            } else if key != "__proxy_source__" {
                others.push(format!("{key}={value}"));
            }
        }
        let mut line = name;
        if !others.is_empty() {
            line.push(',');
            line.push_str(&others.join(","));
        }
        if let Some(sample) = ts.samples.first() {
            line.push_str(&format!(
                " value={:.6} {}",
                sample.value,
                sample.timestamp_ms.saturating_mul(1_000_000)
            ));
        }
        result.push_str(&line);
        result.push('\n');
    }
    result
}

pub fn influx_handler<F>(
    config: InfluxHandlerConfig,
    push: F,
) -> impl Fn(Request<Vec<u8>>) -> Response<Vec<u8>> + Send + Sync + 'static
where
    F: Fn(&mut OtlpPushRequest) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
        + Send
        + Sync
        + 'static,
{
    move |request: Request<Vec<u8>>| {
        let tenant = request
            .headers()
            .get("X-Scope-OrgID")
            .and_then(|v| v.to_str().ok())
            .unwrap_or(&config.tenant_id)
            .to_string();
        if tenant.is_empty() {
            return Response::builder()
                .status(500)
                .body(Vec::new())
                .unwrap_or_else(|_| Response::new(Vec::new()));
        }
        if let Some(metrics) = &config.push_metrics {
            metrics.inc_influx_request(&tenant);
        }
        let query = request.uri().query().unwrap_or("");
        let precision = crate::influxpush::query_parameter(query, "precision").unwrap_or_default();
        let encoding = request
            .headers()
            .get(CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let (timeseries, bytes_read, parsed) = crate::influxpush::parse_influx_line_reader(
            std::io::Cursor::new(request.body().clone()),
            &precision,
            encoding,
            config.max_recv_msg_size,
        );
        // Go wraps every parse error, including the read limit, in
        // httpgrpc.Error(400), so the 413 branch in InfluxHandler never fires.
        // Go's supplier returns before Push runs, so per-request sample/exemplar
        // histograms are NOT observed on parse errors.
        if parsed.is_err() {
            return Response::builder()
                .status(400)
                .body(Vec::new())
                .unwrap_or_else(|_| Response::new(Vec::new()));
        }
        if let Some(metrics) = &config.push_metrics {
            metrics.observe_influx_uncompressed_body_size(&tenant, bytes_read as f64);
        }
        let decoded_len = bytes_read;

        let mut push_req = OtlpPushRequest {
            timeseries,
            source: cortexpb::write_request::SourceEnum::Api,
            content_length: request.body().len() as i64,
            uncompressed_body_size: decoded_len,
            ..OtlpPushRequest::default()
        };
        match crate::distributor::with_push_uncompressed_body_size(
            push_req.uncompressed_body_size,
            || push(&mut push_req),
        ) {
            Ok(()) => {
                let mut response = Response::builder()
                    .status(204)
                    .body(Vec::new())
                    .unwrap_or_else(|_| Response::new(Vec::new()));
                add_success_headers(response.headers_mut(), push_req.artificial_delay_ms);
                response
            }
            Err(err) => {
                let mut response = Response::new(Vec::new());
                let mut retry = false;
                let status = if mimir_common::errors::error_has_context_error(
                    err.as_ref(),
                    mimir_common::errors::ContextError::Canceled,
                ) {
                    499
                } else if error_chain_find::<InfluxReadLimitExceeded>(err.as_ref()).is_some() {
                    413
                } else if mimir_common::errors::error_has_context_error(
                    err.as_ref(),
                    mimir_common::errors::ContextError::DeadlineExceeded,
                ) {
                    503
                } else if let Some(ews) =
                    error_chain_find::<mimir_common::errors::ErrorWithStatus>(err.as_ref())
                {
                    error_with_status_http_code(ews)
                } else if let Some(st) = crate::errors::tonic_status_in_chain(err.as_ref()) {
                    crate::errors::http_status_or_unavailable(st)
                } else if err.downcast_ref::<OtlpHttpError>().is_some() {
                    let e = err.downcast_ref::<OtlpHttpError>().cloned();
                    e.map(|e| e.code).unwrap_or(500)
                } else if err.downcast_ref::<DistributorError>().is_some() {
                    let e = err.downcast_ref::<DistributorError>().cloned();
                    e.map(|e| {
                        e.http_status
                            .unwrap_or_else(|| error_cause_to_http_status(e.cause))
                    })
                    .unwrap_or(503)
                } else {
                    503
                };
                if status == 429 || status / 100 == 5 {
                    retry = true;
                }
                *response.status_mut() =
                    StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                if retry {
                    add_error_headers(response.headers_mut(), &config.retry, &request);
                }
                response
            }
        }
    }
}

fn add_success_headers(headers: &mut http::HeaderMap, delay_ms: f64) {
    if delay_ms >= 0.0 {
        if let Ok(value) =
            HeaderValue::from_str(&format!("artificial_delay;dur={}", format_float(delay_ms)))
        {
            headers.insert("Server-Timing", value);
        }
    }
}

#[derive(Clone, Copy)]
enum Compression {
    None,
    Gzip,
    Lz4,
    Zstd,
}

#[derive(Debug)]
enum DecodeError {
    /// Go util.MsgSizeTooLargeErr, preserving whichever sizes were known.
    TooLarge {
        compressed: usize,
        actual: usize,
        limit: usize,
    },
    Message(String),
}

fn decompress(data: &[u8], compression: Compression, max: usize) -> Result<Vec<u8>, DecodeError> {
    let mut out = Vec::new();
    match compression {
        Compression::None => {
            if data.len() > max {
                return Err(DecodeError::TooLarge {
                    compressed: 0,
                    actual: data.len(),
                    limit: max,
                });
            }
            out.extend_from_slice(data);
        }
        Compression::Gzip => {
            let mut decoder = MultiGzDecoder::new(data);
            read_bounded(&mut decoder, max, &mut out, "gzip")?;
        }
        Compression::Zstd => {
            let mut decoder = zstd::stream::read::Decoder::new(data)
                .map_err(|e| DecodeError::Message(format!("create zstd reader: {e}")))?;
            read_bounded(&mut decoder, max, &mut out, "zstd")?;
        }
        Compression::Lz4 => {
            let mut decoder = Lz4FrameDecoder::new(data)?;
            while decoder.pos < decoder.data.len() {
                if !decoder.read_frame(&mut out)? {
                    break;
                }
                if out.len() > max {
                    // Go's decompressRequest reads max+1 bytes and reports an unknown size.
                    return Err(DecodeError::TooLarge {
                        compressed: 0,
                        actual: 0,
                        limit: max,
                    });
                }
            }
        }
    }
    Ok(out)
}

fn read_bounded<R: Read>(
    reader: &mut R,
    max: usize,
    out: &mut Vec<u8>,
    codec: &str,
) -> Result<(), DecodeError> {
    let mut limited = reader.take(max as u64 + 1);
    limited
        .read_to_end(out)
        .map_err(|e| DecodeError::Message(format!("{codec} decompress: {e}")))?;
    if out.len() > max {
        return Err(DecodeError::TooLarge {
            compressed: 0,
            actual: 0,
            limit: max,
        });
    }
    Ok(())
}

/// Minimal LZ4 frame decoder for OTLP HTTP content encoding. It supports the
/// frame format used by github.com/pierrec/lz4/v4 and independent/linked blocks.
struct Lz4FrameDecoder {
    data: Vec<u8>,
    pos: usize,
    dict: Vec<u8>,
    skippable: bool,
}

impl Lz4FrameDecoder {
    fn new(data: &[u8]) -> Result<Self, DecodeError> {
        if data.len() < 4 {
            return Err(DecodeError::Message("lz4 frame is too short".to_string()));
        }
        Ok(Self {
            data: data.to_vec(),
            pos: 0,
            dict: Vec::new(),
            skippable: false,
        })
    }

    fn read_frame(&mut self, out: &mut Vec<u8>) -> Result<bool, DecodeError> {
        if self.pos == self.data.len() {
            return Ok(false);
        }
        if self.pos + 4 > self.data.len() {
            return Err(DecodeError::Message("invalid lz4 frame header".to_string()));
        }
        let magic = u32::from_le_bytes([
            self.data[self.pos],
            self.data[self.pos + 1],
            self.data[self.pos + 2],
            self.data[self.pos + 3],
        ]);
        self.pos += 4;
        if (0x184D2A50..=0x184D2A5F).contains(&magic) {
            if self.pos + 4 > self.data.len() {
                return Err(DecodeError::Message(
                    "invalid lz4 skippable frame".to_string(),
                ));
            }
            let len = u32::from_le_bytes([
                self.data[self.pos],
                self.data[self.pos + 1],
                self.data[self.pos + 2],
                self.data[self.pos + 3],
            ]) as usize;
            self.pos += 4;
            self.pos = self
                .pos
                .checked_add(len)
                .filter(|end| *end <= self.data.len())
                .ok_or_else(|| DecodeError::Message("invalid lz4 skippable size".to_string()))?;
            self.skippable = true;
            return Ok(true);
        }
        if magic != 0x184D2204 {
            return Err(DecodeError::Message("invalid lz4 frame magic".to_string()));
        }
        if self.pos + 3 > self.data.len() {
            return Err(DecodeError::Message(
                "truncated lz4 frame descriptor".to_string(),
            ));
        }
        let flg = self.data[self.pos];
        let bd = self.data[self.pos + 1];
        self.pos += 2;
        let version = (flg >> 6) & 0x03;
        if version != 1 {
            return Err(DecodeError::Message(
                "unsupported lz4 frame version".to_string(),
            ));
        }
        let block_independence = flg & 0x20 != 0;
        let block_checksum = flg & 0x10 != 0;
        let content_size_flag = flg & 0x08 != 0;
        let content_checksum = flg & 0x04 != 0;
        let dict_id_flag = flg & 0x01 != 0;
        if bd & 0x8f != 0 {
            return Err(DecodeError::Message(
                "invalid lz4 block descriptor".to_string(),
            ));
        }
        if content_size_flag {
            self.pos += 8;
        }
        if dict_id_flag {
            self.pos += 4;
        }
        self.pos += 1;
        if self.pos > self.data.len() {
            return Err(DecodeError::Message("truncated lz4 descriptor".to_string()));
        }
        if !block_independence {
            self.dict.clear();
        }
        loop {
            if self.pos + 4 > self.data.len() {
                return Err(DecodeError::Message("truncated lz4 block size".to_string()));
            }
            let block_size = u32::from_le_bytes([
                self.data[self.pos],
                self.data[self.pos + 1],
                self.data[self.pos + 2],
                self.data[self.pos + 3],
            ]) as usize;
            self.pos += 4;
            if block_size == 0 {
                break;
            }
            if self.pos + block_size > self.data.len() {
                return Err(DecodeError::Message("truncated lz4 block".to_string()));
            }
            let uncompressed = block_size & 0x8000_0000 != 0;
            let block_size = block_size & 0x7fff_ffff;
            let block = &self.data[self.pos..self.pos + block_size];
            self.pos += block_size;
            if block_checksum {
                self.pos += 4;
            }
            if uncompressed {
                out.extend_from_slice(block);
                if block_independence {
                    self.dict.clear();
                }
                self.dict.extend_from_slice(block);
            } else {
                let start = out.len();
                decode_lz4_block(block, out, &self.dict)?;
                if block_independence {
                    self.dict.clear();
                }
                self.dict.extend_from_slice(&out[start..]);
            }
            if self.pos > self.data.len() {
                return Err(DecodeError::Message("truncated lz4 checksum".to_string()));
            }
        }
        if content_checksum {
            self.pos = self
                .pos
                .checked_add(4)
                .filter(|end| *end <= self.data.len())
                .ok_or_else(|| DecodeError::Message("truncated lz4 checksum".to_string()))?;
        }
        Ok(true)
    }
}

fn decode_lz4_block(block: &[u8], out: &mut Vec<u8>, dict: &[u8]) -> Result<(), DecodeError> {
    let mut ip = 0usize;
    while ip < block.len() {
        let token = block[ip];
        ip += 1;
        let mut literal_len = (token >> 4) as usize;
        if literal_len == 15 {
            loop {
                let b = *block.get(ip).ok_or_else(|| {
                    DecodeError::Message("truncated lz4 literal length".to_string())
                })?;
                ip += 1;
                literal_len += b as usize;
                if b != 255 {
                    break;
                }
            }
        }
        let literal_end = ip
            .checked_add(literal_len)
            .filter(|end| *end <= block.len())
            .ok_or_else(|| DecodeError::Message("truncated lz4 literals".to_string()))?;
        out.extend_from_slice(&block[ip..literal_end]);
        ip = literal_end;
        if ip == block.len() {
            break;
        }
        if ip + 2 > block.len() {
            return Err(DecodeError::Message("truncated lz4 offset".to_string()));
        }
        let offset = u16::from_le_bytes([block[ip], block[ip + 1]]) as usize;
        ip += 2;
        if offset == 0 {
            return Err(DecodeError::Message("invalid lz4 offset 0".to_string()));
        }
        let mut match_len = (token & 0x0f) as usize;
        if match_len == 15 {
            loop {
                let b = *block.get(ip).ok_or_else(|| {
                    DecodeError::Message("truncated lz4 match length".to_string())
                })?;
                ip += 1;
                match_len += b as usize;
                if b != 255 {
                    break;
                }
            }
        }
        match_len += 4;
        let available = out.len();
        let total = available + dict.len();
        if offset > total {
            return Err(DecodeError::Message(
                "lz4 offset before frame start".to_string(),
            ));
        }
        for i in 0..match_len {
            let back = offset;
            let source_index = available + i;
            let value = if source_index >= back {
                out[source_index - back]
            } else {
                let dict_index = dict.len() + source_index - back;
                *dict.get(dict_index).ok_or_else(|| {
                    DecodeError::Message("invalid lz4 dictionary reference".to_string())
                })?
            };
            out.push(value);
        }
    }
    Ok(())
}

#[derive(Debug)]
pub struct DistributorMaxOtlpRequestSizeError {
    pub compressed: usize,
    pub actual: usize,
    pub limit: usize,
}

impl fmt::Display for DistributorMaxOtlpRequestSizeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let desc = if self.actual > 0 {
            format!(" of {} bytes (uncompressed)", self.actual)
        } else if self.compressed > 0 {
            format!(" of {} bytes (compressed)", self.compressed)
        } else {
            String::new()
        };
        write!(
            f,
            "the incoming OTLP request has been rejected because its message size{desc} is larger than the allowed limit of {} bytes (err-mimir-distributor-max-otlp-request-size). To adjust the related limit, configure -distributor.max-otlp-request-size, or contact your service administrator.",
            self.limit
        )
    }
}

impl std::error::Error for DistributorMaxOtlpRequestSizeError {}

#[derive(Clone, Debug, Default)]
pub struct PromTimeSeries {
    pub labels: Vec<cortexpb::LabelPair>,
    pub samples: Vec<cortexpb::Sample>,
    pub exemplars: Vec<cortexpb::Exemplar>,
    pub histograms: Vec<cortexpb::Histogram>,
}

fn otlp_string_key_value(key: String, value: String) -> otlp::KeyValue {
    otlp::KeyValue {
        key,
        value: Some(otlp::AnyValue {
            value: Some(otlp::AnyValueValue::StringValue(value)),
        }),
    }
}

fn prom_label_to_otlp(label: &cortexpb::LabelPair) -> otlp::KeyValue {
    otlp_string_key_value(
        String::from_utf8_lossy(label.name.as_ref()).into_owned(),
        String::from_utf8_lossy(label.value.as_ref()).into_owned(),
    )
}

fn prom_exemplar_to_otlp(exemplar: &cortexpb::Exemplar) -> otlp::Exemplar {
    otlp::Exemplar {
        filtered_attributes: exemplar.labels.iter().map(prom_label_to_otlp).collect(),
        time_unix_nano: exemplar.timestamp_ms.saturating_mul(1_000_000) as u64,
        span_id: Vec::new(),
        trace_id: Vec::new(),
        value: Some(otlp::ExemplarValue::AsDouble(exemplar.value)),
    }
}

fn apply_metric_metadata(
    metric: &mut otlp::Metric,
    metadata: &[cortexpb::MetricMetadata],
    name: &str,
) {
    for metadata in metadata {
        if metadata.metric_family_name == name {
            metric.description = metadata.help.clone();
            metric.unit = metadata.unit.clone();
        }
    }
}

pub fn timeseries_to_otlp_request(
    timeseries: &[PromTimeSeries],
    metadata: &[cortexpb::MetricMetadata],
) -> otlp::MetricsData {
    let mut result = otlp::MetricsData::default();

    for ts in timeseries {
        let mut name = String::new();
        let mut attributes = Vec::new();
        for label in &ts.labels {
            if label.name.as_ref() == b"__name__" {
                name = String::from_utf8_lossy(label.value.as_ref()).into_owned();
            } else {
                attributes.push(prom_label_to_otlp(label));
            }
        }

        let mut scope_metrics = Vec::new();

        if !ts.samples.is_empty() {
            let mut metric = otlp::Metric {
                name: name.clone(),
                description: String::new(),
                unit: String::new(),
                metadata: Vec::new(),
                data: Some(otlp::MetricData::Gauge(otlp::Gauge {
                    data_points: Vec::new(),
                })),
            };
            apply_metric_metadata(&mut metric, metadata, &name);

            let mut data_points = Vec::with_capacity(ts.samples.len());
            for (i, sample) in ts.samples.iter().enumerate() {
                let mut data_point = otlp::NumberDataPoint {
                    attributes: attributes.clone(),
                    start_time_unix_nano: 0,
                    time_unix_nano: sample.timestamp_ms.saturating_mul(1_000_000) as u64,
                    exemplars: Vec::new(),
                    flags: 0,
                    value: Some(otlp::NumberValue::AsDouble(sample.value)),
                };
                if i == 0 {
                    data_point.exemplars = ts.exemplars.iter().map(prom_exemplar_to_otlp).collect();
                }
                data_points.push(data_point);
            }
            if let Some(otlp::MetricData::Gauge(gauge)) = &mut metric.data {
                gauge.data_points = data_points;
            }
            scope_metrics.push(otlp::ScopeMetrics {
                scope: None,
                metrics: vec![metric],
                schema_url: String::new(),
            });
        }

        if !ts.histograms.is_empty() {
            let mut metric = otlp::Metric {
                name: name.clone(),
                description: String::new(),
                unit: String::new(),
                metadata: Vec::new(),
                data: Some(otlp::MetricData::ExponentialHistogram(
                    otlp::ExponentialHistogram {
                        data_points: Vec::new(),
                        aggregation_temporality: otlp::AggregationTemporality::Cumulative as i32,
                    },
                )),
            };
            apply_metric_metadata(&mut metric, metadata, &name);

            let mut data_points = Vec::with_capacity(ts.histograms.len());
            for (i, histogram) in ts.histograms.iter().enumerate() {
                let (positive_offset, positive_counts) =
                    translate_buckets_layout(&histogram.positive_spans, &histogram.positive_deltas);
                let (negative_offset, negative_counts) =
                    translate_buckets_layout(&histogram.negative_spans, &histogram.negative_deltas);
                let count = match histogram.count {
                    Some(cortexpb::histogram::Count::CountInt(count)) => count,
                    _ => 0,
                };
                let zero_count = match histogram.zero_count {
                    Some(cortexpb::histogram::ZeroCount::ZeroCountInt(zero_count)) => zero_count,
                    _ => 0,
                };
                let mut data_point = otlp::ExponentialHistogramDataPoint {
                    attributes: attributes.clone(),
                    start_time_unix_nano: 0,
                    time_unix_nano: histogram.timestamp.saturating_mul(1_000_000) as u64,
                    count,
                    sum: Some(histogram.sum),
                    scale: histogram.schema,
                    zero_count,
                    positive: Some(otlp::Buckets {
                        offset: positive_offset,
                        bucket_counts: positive_counts,
                    }),
                    negative: Some(otlp::Buckets {
                        offset: negative_offset,
                        bucket_counts: negative_counts,
                    }),
                    flags: 0,
                    exemplars: Vec::new(),
                    min: None,
                    max: None,
                    zero_threshold: 0.0,
                };
                if i == 0 {
                    data_point.exemplars = ts.exemplars.iter().map(prom_exemplar_to_otlp).collect();
                }
                data_points.push(data_point);
            }
            if let Some(otlp::MetricData::ExponentialHistogram(histogram)) = &mut metric.data {
                histogram.data_points = data_points;
            }
            scope_metrics.push(otlp::ScopeMetrics {
                scope: None,
                metrics: vec![metric],
                schema_url: String::new(),
            });
        }

        result.resource_metrics.push(otlp::ResourceMetrics {
            resource: Some(otlp::Resource {
                attributes: vec![otlp_string_key_value(
                    "resource.attr".to_string(),
                    "value".to_string(),
                )],
                dropped_attributes_count: 0,
            }),
            scope_metrics,
            schema_url: String::new(),
        });
    }

    result
}

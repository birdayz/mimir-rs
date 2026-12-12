//! Ported from github.com/grafana/mimir/tools/querytee/response_comparator.go

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use regex::Regex;
use serde::Deserialize;
use serde_json::Value;

use crate::config::ComparisonResult;

pub const SUCCESS: ComparisonResult = ComparisonResult::Success;

/// Prometheus model time in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct ModelTime(pub i64);

impl ModelTime {
    pub fn from_unix_ms(ms: i64) -> Self {
        Self(ms)
    }

    pub fn unix_ms(self) -> i64 {
        self.0
    }

    pub fn unix_seconds(self) -> i64 {
        self.0.div_euclid(1000)
    }

    pub fn time(self) -> DateTime<Utc> {
        let secs = self.0.div_euclid(1000);
        let ms = self.0.rem_euclid(1000) as u32;
        Utc.timestamp_opt(secs, ms * 1_000_000)
            .single()
            .unwrap_or_else(|| Utc.timestamp_opt(0, 0).single().unwrap_or_default())
    }
}

impl std::fmt::Display for ModelTime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&format_float(self.0 as f64 / 1000.0))
    }
}

/// A label set, rendered like prometheus/common/model.Metric.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
#[serde(transparent)]
pub struct Metric(pub BTreeMap<String, String>);

impl Metric {
    pub fn fingerprint(&self) -> Vec<(String, String)> {
        self.0.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }
}

impl std::fmt::Display for Metric {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = self.0.get("__name__").cloned().unwrap_or_default();
        let mut labels: Vec<String> = self
            .0
            .iter()
            .filter(|(k, _)| k.as_str() != "__name__")
            .map(|(k, v)| format!("{k}={}", go_quote(v)))
            .collect();
        labels.sort();
        match (name.is_empty(), labels.is_empty()) {
            (false, true) => f.write_str(&name),
            (_, true) => f.write_str("{}"),
            _ => write!(f, "{name}{{{}}}", labels.join(", ")),
        }
    }
}

fn go_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\x{:02x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[derive(Debug, Clone)]
pub struct SamplePair {
    pub timestamp: ModelTime,
    pub value: f64,
}

impl SamplePair {
    fn parse(value: &Value) -> Result<Self, String> {
        let arr = value.as_array().ok_or("sample pair must be an array")?;
        if arr.len() != 2 {
            return Err(format!("wrong number of fields: {} != 2", arr.len()));
        }
        Ok(Self {
            timestamp: parse_model_time(&arr[0])?,
            value: parse_sample_value(&arr[1])?,
        })
    }
}

impl std::fmt::Display for SamplePair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} @[{}]", format_float(self.value), self.timestamp)
    }
}

#[derive(Debug, Clone)]
pub struct HistogramBucket {
    pub boundaries: i64,
    pub lower: f64,
    pub upper: f64,
    pub count: f64,
}

impl HistogramBucket {
    fn parse(value: &Value) -> Result<Self, String> {
        let arr = value
            .as_array()
            .ok_or("histogram bucket must be an array")?;
        if arr.len() != 4 {
            return Err(format!("wrong number of fields: {} != 4", arr.len()));
        }
        let boundaries = arr[0]
            .as_i64()
            .ok_or_else(|| "histogram bucket boundaries must be an integer".to_string())?;
        Ok(Self {
            boundaries,
            lower: parse_sample_value(&arr[1])?,
            upper: parse_sample_value(&arr[2])?,
            count: parse_sample_value(&arr[3])?,
        })
    }

    fn equal_with_tolerance(&self, other: &Self, opts: &SampleComparisonOptions) -> bool {
        compare_sample_value(self.lower, other.lower, opts)
            && compare_sample_value(self.upper, other.upper, opts)
            && compare_sample_value(self.count, other.count, opts)
            && self.boundaries == other.boundaries
    }
}

impl std::fmt::Display for HistogramBucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let lower_inclusive = self.boundaries == 1 || self.boundaries == 3;
        let upper_inclusive = self.boundaries == 0 || self.boundaries == 3;
        write!(
            f,
            "{}{},{}{}:{}",
            if lower_inclusive { '[' } else { '(' },
            format_float(self.lower),
            format_float(self.upper),
            if upper_inclusive { ']' } else { ')' },
            format_float(self.count)
        )
    }
}

#[derive(Debug, Clone)]
pub struct SampleHistogram {
    pub count: f64,
    pub sum: f64,
    pub buckets: Vec<HistogramBucket>,
}

impl SampleHistogram {
    fn parse(value: &Value) -> Result<Self, String> {
        let obj = value.as_object().ok_or("histogram must be an object")?;
        let count = parse_sample_value(obj.get("count").unwrap_or(&Value::Null))?;
        let sum = parse_sample_value(obj.get("sum").unwrap_or(&Value::Null))?;
        let mut buckets = Vec::new();
        if let Some(raw) = obj.get("buckets") {
            let arr = raw.as_array().ok_or("histogram buckets must be an array")?;
            for b in arr {
                buckets.push(HistogramBucket::parse(b)?);
            }
        }
        Ok(Self {
            count,
            sum,
            buckets,
        })
    }
}

impl std::fmt::Display for SampleHistogram {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Count: {}, Sum: {}, Buckets: [{}]",
            go_fixed(self.count),
            go_fixed(self.sum),
            self.buckets
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        )
    }
}

#[derive(Debug, Clone)]
pub struct SampleHistogramPair {
    pub timestamp: ModelTime,
    pub histogram: SampleHistogram,
}

impl SampleHistogramPair {
    fn parse(value: &Value) -> Result<Self, String> {
        let arr = value.as_array().ok_or("histogram pair must be an array")?;
        if arr.len() != 2 {
            return Err(format!("wrong number of fields: {} != 2", arr.len()));
        }
        Ok(Self {
            timestamp: parse_model_time(&arr[0])?,
            histogram: SampleHistogram::parse(&arr[1])?,
        })
    }
}

impl std::fmt::Display for SampleHistogramPair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} @[{}]", self.histogram, self.timestamp)
    }
}

#[derive(Debug, Clone, Default)]
pub struct SampleStream {
    pub metric: Metric,
    pub values: Vec<SamplePair>,
    pub histograms: Vec<SampleHistogramPair>,
}

impl SampleStream {
    fn parse(value: &Value) -> Result<Self, String> {
        let obj = value.as_object().ok_or("sample stream must be an object")?;
        let metric: Metric = serde_json::from_value(
            obj.get("metric")
                .cloned()
                .unwrap_or_else(|| Value::Object(Default::default())),
        )
        .map_err(|e| e.to_string())?;
        let mut values = Vec::new();
        if let Some(raw) = obj.get("values") {
            for v in raw.as_array().ok_or("values must be an array")? {
                values.push(SamplePair::parse(v)?);
            }
        }
        let mut histograms = Vec::new();
        if let Some(raw) = obj.get("histograms") {
            for v in raw.as_array().ok_or("histograms must be an array")? {
                histograms.push(SampleHistogramPair::parse(v)?);
            }
        }
        Ok(Self {
            metric,
            values,
            histograms,
        })
    }
}

impl std::fmt::Display for SampleStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut lines: Vec<String> = self.values.iter().map(ToString::to_string).collect();
        lines.extend(self.histograms.iter().map(ToString::to_string));
        write!(f, "{} =>\n{}", self.metric, lines.join("\n"))
    }
}

#[derive(Debug, Clone)]
pub struct VectorSample {
    pub metric: Metric,
    pub value: Option<SamplePair>,
    pub histogram: Option<SampleHistogramPair>,
}

impl VectorSample {
    fn parse(value: &Value) -> Result<Self, String> {
        let obj = value.as_object().ok_or("vector sample must be an object")?;
        let metric: Metric = serde_json::from_value(
            obj.get("metric")
                .cloned()
                .unwrap_or_else(|| Value::Object(Default::default())),
        )
        .map_err(|e| e.to_string())?;
        let value = obj.get("value").map(SamplePair::parse).transpose()?;
        let histogram = obj
            .get("histogram")
            .map(SampleHistogramPair::parse)
            .transpose()?;
        Ok(Self {
            metric,
            value,
            histogram,
        })
    }
}

#[derive(Debug, Clone)]
pub struct SamplesResponse {
    pub status: String,
    pub error_type: String,
    pub error: String,
    pub warnings: Vec<String>,
    pub infos: Vec<String>,
    pub result_type: String,
    pub result: Option<Value>,
}

impl SamplesResponse {
    pub fn parse(raw: &[u8]) -> Result<Self, String> {
        let v: Value = serde_json::from_slice(raw).map_err(|e| e.to_string())?;
        let obj = v.as_object().ok_or("response is not a JSON object")?;
        let get_string = |key: &str| {
            obj.get(key)
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string()
        };
        let get_strings = |key: &str| {
            obj.get(key)
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default()
        };
        let data = obj.get("data").and_then(Value::as_object);
        Ok(Self {
            status: get_string("status"),
            error_type: get_string("errorType"),
            error: get_string("error"),
            warnings: get_strings("warnings"),
            infos: get_strings("infos"),
            result_type: data
                .and_then(|d| d.get("resultType"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            result: data.and_then(|d| d.get("result")).cloned(),
        })
    }
}

#[derive(Debug, Clone)]
pub struct SampleComparisonOptions {
    pub tolerance: f64,
    pub use_relative_error: bool,
    pub skip_recent_samples: Duration,
    pub skip_samples_before: ModelTime,
    pub require_exact_error_match: bool,
}

impl Default for SampleComparisonOptions {
    fn default() -> Self {
        Self {
            tolerance: 0.0,
            use_relative_error: false,
            skip_recent_samples: Duration::ZERO,
            skip_samples_before: ModelTime(0),
            require_exact_error_match: false,
        }
    }
}

pub type SamplesComparatorFunc = fn(
    expected: &Value,
    actual: &Value,
    evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String>;

#[derive(Clone)]
pub struct SamplesComparator {
    pub opts: SampleComparisonOptions,
    sample_types_comparator: BTreeMap<String, SamplesComparatorFunc>,
}

impl SamplesComparator {
    pub fn new(opts: SampleComparisonOptions) -> Self {
        let mut sample_types_comparator: BTreeMap<String, SamplesComparatorFunc> = BTreeMap::new();
        sample_types_comparator.insert("matrix".to_string(), compare_matrix);
        sample_types_comparator.insert("vector".to_string(), compare_vector);
        sample_types_comparator.insert("scalar".to_string(), compare_scalar);
        Self {
            opts,
            sample_types_comparator,
        }
    }

    pub fn register_samples_type(&mut self, samples_type: &str, comparator: SamplesComparatorFunc) {
        self.sample_types_comparator
            .insert(samples_type.to_string(), comparator);
    }

    pub fn compare(
        &self,
        expected_response: &[u8],
        actual_response: &[u8],
        query_evaluation_time: DateTime<Utc>,
    ) -> (ComparisonResult, Result<(), String>) {
        let expected = match SamplesResponse::parse(expected_response) {
            Ok(v) => v,
            Err(e) => {
                return (
                    ComparisonResult::Failed,
                    Err(format!("unable to unmarshal expected response: {e}")),
                )
            }
        };
        let actual = match SamplesResponse::parse(actual_response) {
            Ok(v) => v,
            Err(e) => {
                return (
                    ComparisonResult::Failed,
                    Err(format!("unable to unmarshal actual response: {e}")),
                )
            }
        };

        if expected.status != actual.status {
            return (
                ComparisonResult::Failed,
                Err(format!(
                    "expected status {} but got {}",
                    expected.status, actual.status
                )),
            );
        }
        if expected.error_type != actual.error_type {
            return (
                ComparisonResult::Failed,
                Err(format!(
                    "expected error type '{}' but got '{}'",
                    expected.error_type, actual.error_type
                )),
            );
        }
        if !self.errors_match(&expected.error, &actual.error) {
            return (
                ComparisonResult::Failed,
                Err(format!(
                    "expected error '{}' but got '{}'",
                    expected.error, actual.error
                )),
            );
        }
        if expected.result_type != actual.result_type {
            return (
                ComparisonResult::Failed,
                Err(format!(
                    "expected resultType {} but got {}",
                    expected.result_type, actual.result_type
                )),
            );
        }
        if expected.result_type.is_empty()
            && actual.result_type.is_empty()
            && expected.result.is_none()
            && actual.result.is_none()
        {
            return (ComparisonResult::Success, Ok(()));
        }
        let Some(comparator) = self.sample_types_comparator.get(&expected.result_type) else {
            return (
                ComparisonResult::Failed,
                Err(format!(
                    "resultType {} not registered for comparison",
                    expected.result_type
                )),
            );
        };
        let empty = Value::Null;
        if let Err(e) = comparator(
            expected.result.as_ref().unwrap_or(&empty),
            actual.result.as_ref().unwrap_or(&empty),
            query_evaluation_time,
            &self.opts,
        ) {
            return (ComparisonResult::Failed, Err(e));
        }
        if !slices_equal_ignoring_order(&expected.warnings, &actual.warnings) {
            return (
                ComparisonResult::Failed,
                Err(format!(
                    "expected warning annotations {} but got {}",
                    format_annotations(&expected.warnings),
                    format_annotations(&actual.warnings)
                )),
            );
        }
        if !slices_equal_ignoring_order(&expected.infos, &actual.infos) {
            return (
                ComparisonResult::Failed,
                Err(format!(
                    "expected info annotations {} but got {}",
                    format_annotations(&expected.infos),
                    format_annotations(&actual.infos)
                )),
            );
        }
        (ComparisonResult::Success, Ok(()))
    }

    fn errors_match(&self, expected: &str, actual: &str) -> bool {
        if expected == actual {
            return true;
        }
        if self.opts.require_exact_error_match {
            return false;
        }
        for class in error_equivalence_classes() {
            if class.iter().any(|p| p.is_match(expected))
                && class.iter().any(|p| p.is_match(actual))
            {
                return true;
            }
        }
        false
    }
}

fn error_equivalence_classes() -> Vec<Vec<Regex>> {
    let patterns: &[&[&str]] = &[
        &[
            "invalid parameter \"query\": invalid expression type \"range vector\" for range query, must be Scalar or instant Vector",
            "invalid parameter \"query\": query expression produces a range vector, but expression for range queries must produce an instant vector or scalar",
        ],
        &[
            "invalid parameter \"query\": invalid expression type \"string\" for range query, must be Scalar or instant Vector",
            "invalid parameter \"query\": query expression produces a string, but expression for range queries must produce an instant vector or scalar",
        ],
        &[
            r"found duplicate series for the match group \{.*\} on the (left|right) hand-side of the operation: \[.*\];many-to-many matching not allowed: matching labels must be unique on one side",
            r"found duplicate series for the match group \{.*\} on the (left|right) side of the operation at timestamp \d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(.\d+)?Z: \{.*\} and \{.*\}",
        ],
        &[
            r"multiple matches for labels: many-to-one matching must be explicit \(group_left/group_right\)",
            r"found duplicate series for the match group \{.*\} on the (left|right) side of the operation at timestamp \d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(.\d+)?Z: \{.*\} and \{.*\}",
        ],
    ];
    patterns
        .iter()
        .map(|class| {
            class
                .iter()
                .filter_map(|p| Regex::new(p).ok())
                .collect::<Vec<_>>()
        })
        .collect()
}

fn slices_equal_ignoring_order(a: &[String], b: &[String]) -> bool {
    if a.is_empty() && b.is_empty() {
        return true;
    }
    if a.len() != b.len() {
        return false;
    }
    let mut a = a.to_vec();
    let mut b = b.to_vec();
    a.sort();
    b.sort();
    a == b
}

fn format_annotations(annotations: &[String]) -> String {
    format!(
        "[{}]",
        annotations
            .iter()
            .map(|a| go_quote(a))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

fn format_timestamp(t: ModelTime) -> String {
    let time = t.time();
    let base = time.format("%Y-%m-%dT%H:%M:%S").to_string();
    let nanos = time.timestamp_subsec_nanos();
    if nanos == 0 {
        return format!("{base}Z");
    }
    let mut frac = format!("{nanos:09}");
    while frac.ends_with('0') {
        frac.pop();
    }
    format!("{base}.{frac}Z")
}

fn parse_model_time(value: &Value) -> Result<ModelTime, String> {
    match value {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                return Ok(ModelTime(i.saturating_mul(1000)));
            }
            let raw = n.to_string();
            parse_model_time_text(&raw)
        }
        Value::String(s) => parse_model_time_text(s),
        _ => Err(format!("invalid timestamp: {value}")),
    }
}

fn parse_model_time_text(raw: &str) -> Result<ModelTime, String> {
    let (base, frac, found) = match raw.split_once('.') {
        Some((b, f)) => (b, f, true),
        None => (raw, "", false),
    };
    if !found {
        let v: i64 = base
            .parse()
            .map_err(|e: std::num::ParseIntError| e.to_string())?;
        return Ok(ModelTime(v.saturating_mul(1000)));
    }
    let v: i64 = base
        .parse()
        .map_err(|e: std::num::ParseIntError| e.to_string())?;
    let mut frac = frac.to_string();
    let prec = 3_i32 - frac.len() as i32;
    if prec < 0 {
        frac.truncate(3);
    }
    let mut va: i64 = frac
        .parse()
        .map_err(|e: std::num::ParseIntError| e.to_string())?;
    match prec {
        1 => va *= 10,
        2 => va *= 100,
        _ => {}
    }
    if base.starts_with('-') {
        va = -va;
    }
    Ok(ModelTime(v.saturating_mul(1000).saturating_add(va)))
}

fn parse_sample_value(value: &Value) -> Result<f64, String> {
    match value {
        Value::String(s) => parse_go_float(s),
        Value::Number(n) => n.as_f64().ok_or_else(|| format!("invalid float: {n}")),
        Value::Null => Err("float value must be a quoted string".to_string()),
        _ => Err("sample value must be a quoted string".to_string()),
    }
}

fn parse_go_float(s: &str) -> Result<f64, String> {
    match s {
        "NaN" => Ok(f64::NAN),
        "Inf" | "+Inf" | "+Infinity" | "Infinity" => Ok(f64::INFINITY),
        "-Inf" | "-Infinity" => Ok(f64::NEG_INFINITY),
        _ => s.parse::<f64>().map_err(|e| e.to_string()),
    }
}

/// strconv.FormatFloat(f, 'f', -1, 64).
pub fn format_float(f: f64) -> String {
    if f.is_nan() {
        return "NaN".to_string();
    }
    if f == f64::INFINITY {
        return "+Inf".to_string();
    }
    if f == f64::NEG_INFINITY {
        return "-Inf".to_string();
    }
    if f == 0.0 {
        return if f.is_sign_negative() {
            "-0".to_string()
        } else {
            "0".to_string()
        };
    }
    let mut s = format!("{f}");
    if s.contains('e') || s.contains('E') {
        s = expand_exponent(f);
    }
    s
}

fn go_fixed(f: f64) -> String {
    if f.is_nan() {
        return "NaN".to_string();
    }
    if f == f64::INFINITY {
        return "+Inf".to_string();
    }
    if f == f64::NEG_INFINITY {
        return "-Inf".to_string();
    }
    format!("{f:.6}")
}

fn expand_exponent(f: f64) -> String {
    let negative = f.is_sign_negative();
    let abs = f.abs();
    let sci = format!("{abs:e}");
    let (mantissa, exp) = sci.split_once('e').unwrap_or((sci.as_str(), "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let digits: String = mantissa.chars().filter(|c| c.is_ascii_digit()).collect();
    let point = mantissa.find('.').unwrap_or(mantissa.len());
    let new_point = point as i32 + exp;
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if new_point <= 0 {
        out.push_str("0.");
        for _ in 0..(-new_point) {
            out.push('0');
        }
        out.push_str(&digits);
    } else if new_point as usize >= digits.len() {
        out.push_str(&digits);
        for _ in 0..(new_point as usize - digits.len()) {
            out.push('0');
        }
    } else {
        out.push_str(&digits[..new_point as usize]);
        out.push('.');
        out.push_str(&digits[new_point as usize..]);
    }
    if out.contains('.') {
        while out.ends_with('0') {
            out.pop();
        }
        if out.ends_with('.') {
            out.pop();
        }
    }
    out
}

fn compare_sample_value(first: f64, second: f64, opts: &SampleComparisonOptions) -> bool {
    if (first.is_nan() && second.is_nan())
        || (first == f64::INFINITY && second == f64::INFINITY)
        || (first == f64::NEG_INFINITY && second == f64::NEG_INFINITY)
    {
        return true;
    }
    if opts.tolerance <= 0.0 {
        return first.to_bits() == second.to_bits();
    }
    if opts.use_relative_error && second != 0.0 {
        return (first - second).abs() / second.abs() <= opts.tolerance;
    }
    (first - second).abs() <= opts.tolerance
}

fn compare_sample_pair(
    expected: &SamplePair,
    actual: &SamplePair,
    query_evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String> {
    if expected.timestamp.0 < opts.skip_samples_before.0
        && actual.timestamp.0 < opts.skip_samples_before.0
    {
        return Ok(());
    }
    if expected.timestamp != actual.timestamp {
        return Err(format!(
            "expected timestamp {} ({}) but got {} ({})",
            expected.timestamp,
            format_timestamp(expected.timestamp),
            actual.timestamp,
            format_timestamp(actual.timestamp)
        ));
    }
    if !opts.skip_recent_samples.is_zero()
        && query_evaluation_time.signed_duration_since(expected.timestamp.time())
            < chrono::Duration::from_std(opts.skip_recent_samples)
                .unwrap_or(chrono::Duration::zero())
    {
        return Ok(());
    }
    if !compare_sample_value(expected.value, actual.value, opts) {
        return Err(format!(
            "expected value {} for timestamp {} ({}) but got {}",
            format_float(expected.value),
            expected.timestamp,
            format_timestamp(expected.timestamp),
            format_float(actual.value)
        ));
    }
    Ok(())
}

fn compare_sample_histogram_pair(
    expected: &SampleHistogramPair,
    actual: &SampleHistogramPair,
    query_evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String> {
    if expected.timestamp.0 < opts.skip_samples_before.0
        && actual.timestamp.0 < opts.skip_samples_before.0
    {
        return Ok(());
    }
    if expected.timestamp != actual.timestamp {
        return Err(format!(
            "expected timestamp {} but got {}",
            expected.timestamp, actual.timestamp
        ));
    }
    if !opts.skip_recent_samples.is_zero()
        && query_evaluation_time.signed_duration_since(expected.timestamp.time())
            < chrono::Duration::from_std(opts.skip_recent_samples)
                .unwrap_or(chrono::Duration::zero())
    {
        return Ok(());
    }
    if !compare_sample_value(expected.histogram.sum, actual.histogram.sum, opts) {
        return Err(format!(
            "expected sum {} for timestamp {} but got {}",
            format_float(expected.histogram.sum),
            expected.timestamp,
            format_float(actual.histogram.sum)
        ));
    }
    if !compare_sample_value(expected.histogram.count, actual.histogram.count, opts) {
        return Err(format!(
            "expected count {} for timestamp {} but got {}",
            format_float(expected.histogram.count),
            expected.timestamp,
            format_float(actual.histogram.count)
        ));
    }
    let buckets_equal = expected.histogram.buckets.len() == actual.histogram.buckets.len()
        && expected
            .histogram
            .buckets
            .iter()
            .zip(actual.histogram.buckets.iter())
            .all(|(a, b)| a.equal_with_tolerance(b, opts));
    if !buckets_equal {
        return Err(format!(
            "expected buckets {} for timestamp {} but got {}",
            format_buckets(&expected.histogram.buckets),
            expected.timestamp,
            format_buckets(&actual.histogram.buckets)
        ));
    }
    Ok(())
}

fn format_buckets(buckets: &[HistogramBucket]) -> String {
    format!(
        "[{}]",
        buckets
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(" ")
    )
}

fn compare_pairs<T, F>(s1: &[T], s2: &[T], compare: F) -> (usize, Result<(), String>)
where
    F: Fn(&T, &T) -> Result<(), String>,
{
    let mut i = 0;
    while i < s1.len() && i < s2.len() {
        if let Err(e) = compare(&s1[i], &s2[i]) {
            return (i, Err(e));
        }
        i += 1;
    }
    (i, Ok(()))
}

fn trim_beginning<T, F>(s: &[T], skip: F) -> &[T]
where
    F: Fn(&T) -> bool,
{
    let mut i = 0;
    while i < s.len() {
        if !skip(&s[i]) {
            break;
        }
        i += 1;
    }
    &s[i..]
}

fn all_matrix_samples_outside_comparable_window(
    m: &[SampleStream],
    query_evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> bool {
    if opts.skip_recent_samples.is_zero() && opts.skip_samples_before.0 == 0 {
        return false;
    }
    let skip_recent =
        chrono::Duration::from_std(opts.skip_recent_samples).unwrap_or(chrono::Duration::zero());
    for series in m {
        for sample in &series.values {
            if query_evaluation_time.signed_duration_since(sample.timestamp.time()) > skip_recent
                && sample.timestamp.0 >= opts.skip_samples_before.0
            {
                return false;
            }
        }
        for sample in &series.histograms {
            if query_evaluation_time.signed_duration_since(sample.timestamp.time()) > skip_recent
                && sample.timestamp.0 >= opts.skip_samples_before.0
            {
                return false;
            }
        }
    }
    true
}

fn all_vector_samples_outside_comparable_window(
    v: &[VectorSample],
    query_evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> bool {
    if opts.skip_recent_samples.is_zero() && opts.skip_samples_before.0 == 0 {
        return false;
    }
    let skip_recent =
        chrono::Duration::from_std(opts.skip_recent_samples).unwrap_or(chrono::Duration::zero());
    for sample in v {
        let ts = sample_timestamp(sample);
        if query_evaluation_time.signed_duration_since(ts.time()) > skip_recent
            && ts.0 >= opts.skip_samples_before.0
        {
            return false;
        }
    }
    true
}

fn compare_matrix_samples(
    expected: &SampleStream,
    actual: &SampleStream,
    query_evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String> {
    let (expected_tail, expected_float_err) =
        compare_pairs(&expected.values, &actual.values, |a, b| {
            compare_sample_pair(a, b, query_evaluation_time, opts).map_err(|e| {
                format!(
                    "float sample pair does not match for metric {}: {e}",
                    expected.metric
                )
            })
        });
    expected_float_err?;
    let (expected_hist_tail, expected_hist_err) =
        compare_pairs(&expected.histograms, &actual.histograms, |a, b| {
            compare_sample_histogram_pair(a, b, query_evaluation_time, opts).map_err(|e| {
                format!(
                    "histogram sample pair does not match for metric {}: {e}",
                    expected.metric
                )
            })
        });
    expected_hist_err?;

    let expected_float_count = expected.values.len();
    let actual_float_count = actual.values.len();
    let expected_histogram_count = expected.histograms.len();
    let actual_histogram_count = actual.histograms.len();

    if expected_float_count == actual_float_count
        && expected_histogram_count == actual_histogram_count
    {
        return Ok(());
    }

    let skip_recent =
        chrono::Duration::from_std(opts.skip_recent_samples).unwrap_or(chrono::Duration::zero());
    let can_skip_float = can_skip_all_samples(
        |p: &SamplePair| {
            query_evaluation_time.signed_duration_since(p.timestamp.time()) - skip_recent
                < chrono::Duration::zero()
                || p.timestamp.0 < opts.skip_samples_before.0
        },
        &[
            &expected.values[expected_tail..],
            &actual.values[expected_tail..],
        ],
    );
    let can_skip_hist = can_skip_all_samples(
        |p: &SampleHistogramPair| {
            query_evaluation_time.signed_duration_since(p.timestamp.time()) - skip_recent
                < chrono::Duration::zero()
                || p.timestamp.0 < opts.skip_samples_before.0
        },
        &[
            &expected.histograms[expected_hist_tail..],
            &actual.histograms[expected_hist_tail..],
        ],
    );
    if can_skip_float && can_skip_hist {
        return Ok(());
    }

    Err(format!(
        "expected {expected_float_count} float sample(s) and {expected_histogram_count} histogram sample(s) for metric {} but got {actual_float_count} float sample(s) and {actual_histogram_count} histogram sample(s)",
        expected.metric
    ))
}

fn can_skip_all_samples<T, F>(skip: F, slices: &[&[T]]) -> bool
where
    F: Fn(&T) -> bool,
{
    for s in slices {
        for p in *s {
            if !skip(p) {
                return false;
            }
        }
    }
    true
}

fn compare_matrix(
    expected_raw: &Value,
    actual_raw: &Value,
    query_evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String> {
    let mut expected = parse_matrix(expected_raw)?;
    let mut actual = parse_matrix(actual_raw)?;

    if all_matrix_samples_outside_comparable_window(&expected, query_evaluation_time, opts)
        && all_matrix_samples_outside_comparable_window(&actual, query_evaluation_time, opts)
    {
        return Ok(());
    }

    if opts.skip_samples_before.0 > 0 {
        let exp_len = expected.len();
        let act_len = actual.len();
        for series in &mut expected {
            series.values = trim_beginning(&series.values, |p| {
                p.timestamp.0 < opts.skip_samples_before.0
            })
            .to_vec();
            series.histograms = trim_beginning(&series.histograms, |p| {
                p.timestamp.0 < opts.skip_samples_before.0
            })
            .to_vec();
        }
        expected.retain(|s| !s.values.is_empty() || !s.histograms.is_empty());
        for series in &mut actual {
            series.values = trim_beginning(&series.values, |p| {
                p.timestamp.0 < opts.skip_samples_before.0
            })
            .to_vec();
            series.histograms = trim_beginning(&series.histograms, |p| {
                p.timestamp.0 < opts.skip_samples_before.0
            })
            .to_vec();
        }
        actual.retain(|s| !s.values.is_empty() || !s.histograms.is_empty());
        let e_changed = expected.len() != exp_len;
        let a_changed = actual.len() != act_len;
        let result = compare_matrix_inner(expected, actual, query_evaluation_time, opts);
        return result.map_err(|e| {
            if e_changed && a_changed {
                format!("{e} (also, some series were completely filtered out from the expected and actual response due to the 'skip samples before')")
            } else if a_changed {
                format!("{e} (also, some series were completely filtered out from the actual response due to the 'skip samples before')")
            } else if e_changed {
                format!("{e} (also, some series were completely filtered out from the expected response due to the 'skip samples before')")
            } else {
                e
            }
        });
    }

    compare_matrix_inner(expected, actual, query_evaluation_time, opts)
}

fn compare_matrix_inner(
    expected: Vec<SampleStream>,
    actual: Vec<SampleStream>,
    query_evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String> {
    if expected.len() != actual.len() {
        return Err(format!(
            "expected {} metrics but got {}",
            expected.len(),
            actual.len()
        ));
    }
    let mut by_fingerprint: BTreeMap<Vec<(String, String)>, usize> = BTreeMap::new();
    for (i, metric) in actual.iter().enumerate() {
        by_fingerprint.insert(metric.metric.fingerprint(), i);
    }
    for expected_metric in &expected {
        let Some(idx) = by_fingerprint.get(&expected_metric.metric.fingerprint()) else {
            return Err(format!(
                "expected metric {} missing from actual response",
                expected_metric.metric
            ));
        };
        let actual_metric = &actual[*idx];
        if let Err(e) =
            compare_matrix_samples(expected_metric, actual_metric, query_evaluation_time, opts)
        {
            return Err(format!(
                "{e}\nExpected result for series:\n{expected_metric}\n\nActual result for series:\n{actual_metric}"
            ));
        }
    }
    Ok(())
}

fn parse_matrix(raw: &Value) -> Result<Vec<SampleStream>, String> {
    let arr = raw.as_array().ok_or("matrix result must be an array")?;
    arr.iter().map(SampleStream::parse).collect()
}

fn parse_vector(raw: &Value) -> Result<Vec<VectorSample>, String> {
    let arr = raw.as_array().ok_or("vector result must be an array")?;
    arr.iter().map(VectorSample::parse).collect()
}

fn compare_vector(
    expected_raw: &Value,
    actual_raw: &Value,
    query_evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String> {
    let mut expected = parse_vector(expected_raw)?;
    let mut actual = parse_vector(actual_raw)?;

    if all_vector_samples_outside_comparable_window(&expected, query_evaluation_time, opts)
        && all_vector_samples_outside_comparable_window(&actual, query_evaluation_time, opts)
    {
        return Ok(());
    }

    if opts.skip_samples_before.0 > 0 {
        let exp_len = expected.len();
        let act_len = actual.len();
        expected.retain(|p| sample_timestamp(p).0 >= opts.skip_samples_before.0);
        actual.retain(|p| sample_timestamp(p).0 >= opts.skip_samples_before.0);
        let e_changed = expected.len() != exp_len;
        let a_changed = actual.len() != act_len;
        return compare_vector_inner(expected, actual, query_evaluation_time, opts).map_err(|e| {
            if e_changed && a_changed {
                format!("{e} (also, some samples were filtered out from the expected and actual response due to the 'skip samples before'; if all samples have been filtered out, this could cause the check on the expected number of metrics to fail)")
            } else if a_changed {
                format!("{e} (also, some samples were filtered out from the actual response due to the 'skip samples before'; if all samples have been filtered out, this could cause the check on the expected number of metrics to fail)")
            } else if e_changed {
                format!("{e} (also, some samples were filtered out from the expected response due to the 'skip samples before'; if all samples have been filtered out, this could cause the check on the expected number of metrics to fail)")
            } else {
                e
            }
        });
    }

    compare_vector_inner(expected, actual, query_evaluation_time, opts)
}

fn sample_timestamp(sample: &VectorSample) -> ModelTime {
    sample
        .value
        .as_ref()
        .map(|p| p.timestamp)
        .or_else(|| sample.histogram.as_ref().map(|p| p.timestamp))
        .unwrap_or_default()
}

fn compare_vector_inner(
    expected: Vec<VectorSample>,
    actual: Vec<VectorSample>,
    query_evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String> {
    if expected.len() != actual.len() {
        return Err(format!(
            "expected {} metrics but got {}",
            expected.len(),
            actual.len()
        ));
    }
    let mut by_fingerprint: BTreeMap<Vec<(String, String)>, usize> = BTreeMap::new();
    for (i, sample) in actual.iter().enumerate() {
        by_fingerprint.insert(sample.metric.fingerprint(), i);
    }
    for expected_metric in &expected {
        let Some(idx) = by_fingerprint.get(&expected_metric.metric.fingerprint()) else {
            return Err(format!(
                "expected metric {} missing from actual response",
                expected_metric.metric
            ));
        };
        let actual_metric = &actual[*idx];
        if expected_metric.histogram.is_none() && actual_metric.histogram.is_none() {
            let ep = expected_metric.value.clone().unwrap_or_default();
            let ap = actual_metric.value.clone().unwrap_or_default();
            compare_sample_pair(&ep, &ap, query_evaluation_time, opts).map_err(|e| {
                format!(
                    "float sample pair does not match for metric {}: {e}",
                    expected_metric.metric
                )
            })?;
        } else if expected_metric.histogram.is_some() && actual_metric.histogram.is_none() {
            return Err(format!(
                "sample pair does not match for metric {}: expected histogram but got float value",
                expected_metric.metric
            ));
        } else if expected_metric.histogram.is_none() && actual_metric.histogram.is_some() {
            return Err(format!(
                "sample pair does not match for metric {}: expected float value but got histogram",
                expected_metric.metric
            ));
        } else {
            let ep = expected_metric.histogram.clone().ok_or_else(|| {
                format!(
                    "sample pair does not match for metric {}: expected histogram but got float value",
                    expected_metric.metric
                )
            })?;
            let ap = actual_metric.histogram.clone().ok_or_else(|| {
                format!(
                    "sample pair does not match for metric {}: expected float value but got histogram",
                    expected_metric.metric
                )
            })?;
            compare_sample_histogram_pair(&ep, &ap, query_evaluation_time, opts).map_err(|e| {
                format!(
                    "histogram sample pair does not match for metric {}: {e}",
                    expected_metric.metric
                )
            })?;
        }
    }
    Ok(())
}

fn compare_scalar(
    expected_raw: &Value,
    actual_raw: &Value,
    query_evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String> {
    let expected = SamplePair::parse(expected_raw)?;
    let actual = SamplePair::parse(actual_raw)?;
    compare_sample_pair(&expected, &actual, query_evaluation_time, opts)
}

impl Default for SamplePair {
    fn default() -> Self {
        Self {
            timestamp: ModelTime::default(),
            value: 0.0,
        }
    }
}

pub fn compare_matrix_for_test(
    expected: &[u8],
    actual: &[u8],
    evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String> {
    let expected: Value = serde_json::from_slice(expected).map_err(|e| e.to_string())?;
    let actual: Value = serde_json::from_slice(actual).map_err(|e| e.to_string())?;
    compare_matrix(&expected, &actual, evaluation_time, opts)
}

pub fn compare_vector_for_test(
    expected: &[u8],
    actual: &[u8],
    evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String> {
    let expected: Value = serde_json::from_slice(expected).map_err(|e| e.to_string())?;
    let actual: Value = serde_json::from_slice(actual).map_err(|e| e.to_string())?;
    compare_vector(&expected, &actual, evaluation_time, opts)
}

pub fn compare_scalar_for_test(
    expected: &[u8],
    actual: &[u8],
    evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String> {
    let expected: Value = serde_json::from_slice(expected).map_err(|e| e.to_string())?;
    let actual: Value = serde_json::from_slice(actual).map_err(|e| e.to_string())?;
    compare_scalar(&expected, &actual, evaluation_time, opts)
}

pub fn compare_sample_histogram_pair_for_test(
    expected: &SampleHistogramPair,
    actual: &SampleHistogramPair,
    evaluation_time: DateTime<Utc>,
    opts: &SampleComparisonOptions,
) -> Result<(), String> {
    compare_sample_histogram_pair(expected, actual, evaluation_time, opts)
}

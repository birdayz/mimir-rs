//! Ported from github.com/prometheus/prometheus/promql/value.go

use mimir_common::go_float;
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;

use super::annotations::Annotations;

pub type Matrix = Vec<Series>;
pub type Vector = Vec<Sample>;

#[derive(Clone, Debug, PartialEq)]
pub struct StringValue {
    pub t: i64,
    pub v: String,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Scalar {
    pub t: i64,
    pub v: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Series {
    pub metric: Labels,
    pub floats: Vec<FPoint>,
    pub histograms: Vec<HPoint>,
    pub drop_name: bool,
}

impl Series {
    pub fn new(metric: Labels) -> Self {
        Self {
            metric,
            floats: Vec::new(),
            histograms: Vec::new(),
            drop_name: false,
        }
    }

    pub(super) fn from_sample(t: i64, sample: Sample) -> Self {
        let mut series = Self::new(sample.metric);
        series.drop_name = sample.drop_name;
        match sample.h {
            Some(h) => series.histograms.push(HPoint { t, h }),
            None => series.floats.push(FPoint { t, f: sample.f }),
        }
        series
    }

    pub fn total_samples(&self) -> i64 {
        self.floats.len() as i64 + self.histograms.iter().map(|h| h.size() as i64).sum::<i64>()
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FPoint {
    pub t: i64,
    pub f: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HPoint {
    pub t: i64,
    pub h: FloatHistogram,
}

impl HPoint {
    pub fn size(&self) -> usize {
        (self.h.size() + 8) / 16
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Sample {
    pub t: i64,
    pub f: f64,
    pub h: Option<FloatHistogram>,
    pub metric: Labels,
    pub drop_name: bool,
}

impl Sample {
    pub fn float(metric: Labels, t: i64, f: f64) -> Self {
        Self {
            t,
            f,
            h: None,
            metric,
            drop_name: false,
        }
    }

    pub fn histogram(metric: Labels, t: i64, h: FloatHistogram) -> Self {
        Self {
            t,
            f: 0.0,
            h: Some(h),
            metric,
            drop_name: false,
        }
    }
}

pub fn total_samples(v: &[Sample]) -> i64 {
    v.iter()
        .map(|s| 1 + s.h.as_ref().map_or(0, |h| h.size() as i64 / 16))
        .sum()
}

pub fn vector_contains_same_label_set(v: &[Sample]) -> bool {
    if v.len() < 2 {
        return false;
    }
    let mut hashes = std::collections::HashSet::with_capacity(v.len());
    v.iter().any(|s| !hashes.insert(s.metric.hash()))
}

pub fn matrix_contains_same_label_set(m: &[Series]) -> bool {
    if m.len() < 2 {
        return false;
    }
    let mut hashes = std::collections::HashSet::with_capacity(m.len());
    m.iter().any(|s| !hashes.insert(s.metric.hash()))
}

/// Prometheus parser.Value result variants, preserving concrete result types.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Matrix(Matrix),
    Vector(Vector),
    Scalar(Scalar),
    String(StringValue),
}

impl Value {
    pub fn value_type(&self) -> crate::value::ValueType {
        match self {
            Self::Matrix(_) => crate::value::ValueType::Matrix,
            Self::Vector(_) => crate::value::ValueType::Vector,
            Self::Scalar(_) => crate::value::ValueType::Scalar,
            Self::String(_) => crate::value::ValueType::String,
        }
    }
}

#[derive(Clone, Debug)]
pub struct QueryResult {
    pub value: Option<Value>,
    pub warnings: Annotations,
    pub error: Option<super::engine::EngineError>,
    pub error_source: Option<std::sync::Arc<dyn std::error::Error + Send + Sync>>,
}

pub fn format_float(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v == f64::INFINITY {
        "+Inf".to_string()
    } else if v == f64::NEG_INFINITY {
        "-Inf".to_string()
    } else if v == 0.0 && v.is_sign_negative() {
        "-0".to_string()
    } else {
        go_float::shortest(v)
    }
}

/// Go strconv.FormatFloat(v, 'g', -1, 64) used by Prometheus label rendering.
pub fn format_go_float(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v.is_infinite() {
        return if v.is_sign_negative() {
            "-Inf".to_string()
        } else {
            "+Inf".to_string()
        };
    }
    if v == 0.0 {
        return if v.is_sign_negative() {
            "-0".to_string()
        } else {
            "0".to_string()
        };
    }
    let a = v.abs();
    if !(1e-6..1e21).contains(&a) {
        let s = go_float::shortest_exp(v);
        if let Some((mant, exp)) = s.split_once('e') {
            let mant = mant.trim_end_matches('0').trim_end_matches('.');
            let exp: i32 = exp.parse().unwrap_or(0);
            return format!("{mant}e{exp:+03}");
        }
        return s;
    }
    go_float::shortest(v)
}

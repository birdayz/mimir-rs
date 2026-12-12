//! Shared HTTP response parsing for the query client.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/client.go (response decoding).

use mimir_proto::compat::PromSampleHistogram;

use crate::util::{QueryValue, SampleHistogramPair, SamplePair, SampleStream};

pub(crate) fn parse_query_response(
    value: &serde_json::Value,
    expect_matrix: bool,
) -> Result<QueryValue, String> {
    let status = value
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    if status != "success" {
        return Err(format!("query failed with status {status}"));
    }
    let data = value
        .get("data")
        .ok_or_else(|| "query response missing data".to_string())?;
    let result_type = data
        .get("resultType")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    let result = data
        .get("result")
        .and_then(|v| v.as_array())
        .ok_or_else(|| "query response missing result".to_string())?;

    if expect_matrix {
        if result_type != "matrix" {
            return Err(format!(
                "was expecting to get a Matrix, but got {result_type}"
            ));
        }
        let mut matrix = Vec::with_capacity(result.len());
        for entry in result {
            matrix.push(parse_stream(entry)?);
        }
        Ok(QueryValue::Matrix(matrix))
    } else {
        if result_type != "vector" {
            return Err(format!(
                "was expecting to get a Vector, but got {result_type}"
            ));
        }
        let mut vector = Vec::with_capacity(result.len());
        for entry in result {
            let metric = parse_metric(entry.get("metric"));
            if let Some(hist) = entry.get("histogram") {
                let (ts, histogram) = parse_histogram_pair(hist)?;
                vector.push(SampleStream {
                    metric,
                    histograms: vec![SampleHistogramPair {
                        timestamp_ms: ts,
                        histogram: Some(histogram),
                    }],
                    values: Vec::new(),
                });
            } else {
                let (ts, value) = parse_value_pair(
                    entry
                        .get("value")
                        .ok_or_else(|| "vector entry missing value".to_string())?,
                )?;
                vector.push(SampleStream {
                    metric,
                    values: vec![SamplePair {
                        timestamp_ms: ts,
                        value,
                    }],
                    histograms: Vec::new(),
                });
            }
        }
        Ok(QueryValue::Vector(vector))
    }
}

pub(crate) fn parse_metric(value: Option<&serde_json::Value>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    if let Some(obj) = value.and_then(|v| v.as_object()) {
        for (k, v) in obj {
            if let Some(s) = v.as_str() {
                out.push((k.clone(), s.to_string()));
            }
        }
    }
    out.sort();
    out
}

fn parse_stream(entry: &serde_json::Value) -> Result<SampleStream, String> {
    let metric = parse_metric(entry.get("metric"));
    let mut values = Vec::new();
    let mut histograms = Vec::new();
    if let Some(arr) = entry.get("values").and_then(|v| v.as_array()) {
        for v in arr {
            let (ts, value) = parse_value_pair(v)?;
            values.push(SamplePair {
                timestamp_ms: ts,
                value,
            });
        }
    }
    if let Some(arr) = entry.get("histograms").and_then(|v| v.as_array()) {
        for h in arr {
            let (ts, histogram) = parse_histogram_pair(h)?;
            histograms.push(SampleHistogramPair {
                timestamp_ms: ts,
                histogram: Some(histogram),
            });
        }
    }
    Ok(SampleStream {
        metric,
        values,
        histograms,
    })
}

pub(crate) fn parse_value_pair(value: &serde_json::Value) -> Result<(i64, f64), String> {
    let arr = value
        .as_array()
        .ok_or_else(|| "sample pair is not an array".to_string())?;
    if arr.len() != 2 {
        return Err("sample pair must have 2 elements".to_string());
    }
    let ts = parse_prom_time(&arr[0])?;
    let v = arr[1]
        .as_str()
        .ok_or_else(|| "sample value is not a string".to_string())?;
    let value = v.parse::<f64>().map_err(|e| e.to_string())?;
    Ok((ts, value))
}

pub(crate) fn parse_histogram_pair(
    value: &serde_json::Value,
) -> Result<(i64, PromSampleHistogram), String> {
    let arr = value
        .as_array()
        .ok_or_else(|| "histogram pair is not an array".to_string())?;
    if arr.len() != 2 {
        return Err("histogram pair must have 2 elements".to_string());
    }
    let ts = parse_prom_time(&arr[0])?;
    let histogram = parse_sample_histogram(&arr[1])?;
    Ok((ts, histogram))
}

fn parse_sample_histogram(value: &serde_json::Value) -> Result<PromSampleHistogram, String> {
    let count = parse_prom_float(
        value
            .get("count")
            .ok_or_else(|| "histogram missing count".to_string())?,
    )?;
    let sum = parse_prom_float(
        value
            .get("sum")
            .ok_or_else(|| "histogram missing sum".to_string())?,
    )?;
    let buckets_value = value
        .get("buckets")
        .and_then(|v| v.as_array())
        .ok_or_else(|| "histogram missing buckets".to_string())?;
    let mut buckets = Vec::with_capacity(buckets_value.len());
    for bucket in buckets_value {
        let arr = bucket
            .as_array()
            .ok_or_else(|| "histogram bucket must be an array".to_string())?;
        if arr.len() != 4 {
            return Err("histogram bucket must have 4 elements".to_string());
        }
        buckets.push(mimir_proto::compat::PromHistogramBucket {
            boundaries: arr[0].as_i64().unwrap_or_default() as i32,
            lower: parse_prom_float(&arr[1])?,
            upper: parse_prom_float(&arr[2])?,
            count: parse_prom_float(&arr[3])?,
        });
    }
    Ok(PromSampleHistogram {
        count,
        sum,
        buckets,
    })
}

fn parse_prom_float(value: &serde_json::Value) -> Result<f64, String> {
    if let Some(s) = value.as_str() {
        return s.parse::<f64>().map_err(|e| e.to_string());
    }
    value
        .as_f64()
        .ok_or_else(|| format!("invalid float value {value}"))
}

pub(crate) fn parse_prom_time(value: &serde_json::Value) -> Result<i64, String> {
    if let Some(f) = value.as_f64() {
        return Ok((f * 1000.0) as i64);
    }
    let s = value
        .as_str()
        .ok_or_else(|| format!("invalid timestamp {value}"))?;
    parse_prom_time_string(s)
}

pub(crate) fn parse_prom_time_string(s: &str) -> Result<i64, String> {
    if let Some((base, frac)) = s.split_once('.') {
        let secs: i64 = base
            .parse()
            .map_err(|e: std::num::ParseIntError| e.to_string())?;
        let mut millis: i64 = frac
            .get(..3.min(frac.len()))
            .unwrap_or(frac)
            .parse()
            .map_err(|e: std::num::ParseIntError| e.to_string())?;
        let digits = frac.len().min(3);
        for _ in digits..3 {
            millis *= 10;
        }
        Ok(secs * 1000 + if secs < 0 { -millis } else { millis })
    } else {
        let secs: i64 = s
            .parse()
            .map_err(|e: std::num::ParseIntError| e.to_string())?;
        Ok(secs * 1000)
    }
}

//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/loadgen.go.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use mimir_proto::cortexpb::{LabelPair, Sample, TimeSeries, WriteRequest};
use mimir_proto::prost::Message;
use prometheus::{HistogramOpts, HistogramVec};

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

#[derive(Clone, Debug)]
pub struct LoadgenCommand {
    pub write_url: String,
    pub active_series: usize,
    pub scrape_interval: Duration,
    pub parallelism: usize,
    pub batch_size: usize,
    pub write_timeout: Duration,
    pub metric_name: String,
    pub query_url: String,
    pub query: String,
    pub query_parallelism: usize,
    pub query_timeout: Duration,
    pub query_duration: Duration,
    pub metrics_listen_address: String,
}

impl Default for LoadgenCommand {
    fn default() -> Self {
        Self {
            write_url: String::new(),
            active_series: 1000,
            scrape_interval: Duration::from_secs(15),
            parallelism: 10,
            batch_size: 100,
            write_timeout: Duration::from_millis(500),
            metric_name: "node_cpu_seconds_total".to_string(),
            query_url: String::new(),
            query: "sum(node_cpu_seconds_total)".to_string(),
            query_parallelism: 10,
            query_timeout: Duration::from_secs(20),
            query_duration: Duration::from_secs(3600),
            metrics_listen_address: "127.0.0.1:8080".to_string(),
        }
    }
}

impl LoadgenCommand {
    pub fn run(&self) -> Result<()> {
        if self.write_url.is_empty() && self.query_url.is_empty() {
            return Err(anyhow!(
                "either a -write-url or -query-url flag must be provided to run the loadgen command"
            ));
        }
        start_metrics_server(&self.metrics_listen_address);
        let stop = Arc::new(AtomicBool::new(false));
        let mut threads = Vec::new();
        if !self.write_url.is_empty() {
            eprintln!(
                "setting up write load gen:\n  url={}\n  parallelism: {}\n  active_series: {}\n interval: {}",
                self.write_url,
                self.parallelism,
                self.active_series,
                format_go_duration(self.scrape_interval)
            );
            let metrics_per_shard = self
                .active_series
                .checked_div(self.parallelism)
                .unwrap_or(self.active_series);
            let mut from = 0usize;
            while from < self.active_series {
                let to = (from + metrics_per_shard).min(self.active_series);
                let cmd = self.clone();
                let stop = Arc::clone(&stop);
                threads.push(std::thread::spawn(move || cmd.run_write_shard(from, to, stop)));
                if metrics_per_shard == 0 {
                    break;
                }
                from += metrics_per_shard;
            }
        } else {
            eprintln!("write load generation is disabled, -write-url flag has not been set");
        }
        if !self.query_url.is_empty() {
            eprintln!(
                "setting up query load gen:\n  url={}\n  parallelism: {}\n  query: {}",
                self.query_url, self.query_parallelism, self.query
            );
            for _ in 0..self.query_parallelism {
                let cmd = self.clone();
                let stop = Arc::clone(&stop);
                threads.push(std::thread::spawn(move || cmd.run_query_shard(stop)));
            }
        } else {
            eprintln!("query load generation is disabled, -query-url flag has not been set");
        }
        for thread in threads {
            let _ = thread.join();
        }
        Ok(())
    }

    fn run_write_shard(&self, from: usize, to: usize, stop: Arc<AtomicBool>) {
        loop {
            self.run_scrape(from, to);
            if stop.load(Ordering::Relaxed) {
                return;
            }
            std::thread::sleep(self.scrape_interval);
        }
    }

    fn run_scrape(&self, from: usize, to: usize) {
        let mut start = from;
        while start < to {
            let end = (start + self.batch_size).min(to);
            if let Err(err) = self.run_batch(start, end) {
                eprintln!("error sending batch: {err}");
            }
            start = end;
        }
        println!("sent {} samples", to - from);
    }

    fn build_write_request(&self, from: usize, to: usize, now: i64) -> WriteRequest {
        let mut timeseries = Vec::with_capacity(to - from);
        for i in from..to {
            timeseries.push(TimeSeries {
                labels: vec![
                    LabelPair::from_strs("__name__", &self.metric_name),
                    LabelPair::from_static("job", "node_exporter"),
                    LabelPair::from_strs("instance", format!("instance{i}")),
                    LabelPair::from_static("cpu", "0"),
                    LabelPair::from_static("mode", "idle"),
                ],
                samples: vec![Sample {
                    value: pseudo_random(),
                    timestamp_ms: now,
                }],
                exemplars: Vec::new(),
                histograms: Vec::new(),
                created_timestamp: 0,
            });
        }
        WriteRequest {
            timeseries,
            source: 0,
            metadata: Vec::new(),
            symbols_rw2: Vec::new(),
            timeseries_rw2: Vec::new(),
            skip_label_validation: false,
            skip_label_count_validation: false,
        }
    }

    fn run_batch(&self, from: usize, to: usize) -> Result<()> {
        let now = chrono::Utc::now().timestamp_millis();
        let request = self.build_write_request(from, to, now);
        let mut encoded = Vec::new();
        request.encode(&mut encoded).map_err(|err| anyhow!(err))?;
        let compressed = mimir_proto::s2::encode_snappy(&encoded);
        let client = reqwest::blocking::Client::builder()
            .timeout(self.write_timeout)
            .build()?;
        let response = client
            .post(&self.write_url)
            .header("Content-Encoding", "snappy")
            .header("Content-Type", "application/x-protobuf")
            .header("User-Agent", crate::client::client::user_agent())
            .header("X-Prometheus-Remote-Write-Version", "0.1.0")
            .body(compressed)
            .send()?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().unwrap_or_default();
            return Err(anyhow!(
                "server returned HTTP status {}: {}",
                status,
                body.trim()
            ));
        }
        Ok(())
    }

    fn run_query_shard(&self, stop: Arc<AtomicBool>) {
        while !stop.load(Ordering::Relaxed) {
            let _ = self.run_query();
        }
    }

    fn run_query(&self) -> Result<()> {
        let end = chrono::Utc::now();
        let start = end - chrono::Duration::from_std(self.query_duration).unwrap_or_default();
        let url = format!(
            "{}/api/v1/query_range?query={}&start={}&end={}&step=60",
            self.query_url.trim_end_matches('/'),
            url_encode(&self.query),
            format_time_param(start),
            format_time_param(end)
        );
        let client = reqwest::blocking::Client::builder()
            .timeout(self.query_timeout)
            .build()?;
        let response = client.get(url).send()?;
        let body = response.text().unwrap_or_default();
        let value: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
        if value.get("status").and_then(|status| status.as_str()) == Some("error") {
            let err = value
                .get("error")
                .and_then(|error| error.as_str())
                .unwrap_or_default();
            eprintln!("error doing query: {err}");
        }
        Ok(())
    }
}

fn start_metrics_server(address: &str) {
    let address = address.to_string();
    std::thread::spawn(move || {
        let listener = match std::net::TcpListener::bind(&address) {
            Ok(listener) => listener,
            Err(err) => {
                eprintln!("metrics listener failed: {err}");
                return;
            }
        };
        for stream in listener.incoming().flatten() {
            let mut stream = stream;
            use prometheus::Encoder;
            let mut body = Vec::new();
            let _ = prometheus::TextEncoder::new().encode(&prometheus::gather(), &mut body);
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            use std::io::Write;
            let _ = stream.write_all(header.as_bytes());
            let _ = stream.write_all(&body);
        }
    });
}

fn loadgen_buckets() -> Vec<f64> {
    let mut buckets = vec![
        0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
    ];
    buckets.push(15.0);
    buckets
}

fn pseudo_random() -> f64 {
    use std::sync::atomic::AtomicU64;
    static STATE: AtomicU64 = AtomicU64::new(0x9e3779b97f4a7c15);
    let mut state = STATE.load(Ordering::Relaxed);
    loop {
        let next = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        match STATE.compare_exchange_weak(state, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return (next >> 11) as f64 / ((1u64 << 53) as f64),
            Err(actual) => state = actual,
        }
    }
}

fn url_encode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
            out.push(char::from(b"0123456789ABCDEF"[(byte & 15) as usize]));
        }
    }
    out
}

fn format_time_param(time: chrono::DateTime<chrono::Utc>) -> String {
    let seconds = time.timestamp() as f64 + f64::from(time.timestamp_subsec_nanos()) / 1e9;
    let mut text = format!("{seconds:.9}");
    while text.contains('.') && text.ends_with('0') {
        text.pop();
    }
    if text.ends_with('.') {
        text.pop();
    }
    text
}

fn format_go_duration(duration: Duration) -> String {
    let secs = duration.as_secs();
    let nanos = duration.subsec_nanos();
    if nanos == 0 {
        if secs.is_multiple_of(60) {
            let mins = secs / 60;
            if mins.is_multiple_of(60) {
                return format!("{}h{}m0s", mins / 60, mins % 60);
            }
            return format!("{mins}m0s");
        }
        return format!("{secs}s");
    }
    format!("{secs}.{nanos:09}s")
}

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    let _ = prometheus::register(Box::new(HistogramVec::new(
        HistogramOpts::new(
            "loadgen_write_request_duration_seconds",
            "Time spent sending remote write requests.",
        )
        .buckets(loadgen_buckets()),
        &["success"],
    )?));
    let _ = prometheus::register(Box::new(HistogramVec::new(
        HistogramOpts::new(
            "loadgen_query_request_duration_seconds",
            "Time spent querying.",
        )
        .buckets(loadgen_buckets()),
        &["success"],
    )?));
    let mut cmd = LoadgenCommand::default();
    if !ctx.flag("write-url").is_empty() {
        cmd.write_url = ctx.flag("write-url").to_string();
    }
    if !ctx.flag("series-name").is_empty() {
        cmd.metric_name = ctx.flag("series-name").to_string();
    }
    if ctx.int("active-series") > 0 {
        cmd.active_series = ctx.int("active-series") as usize;
    }
    if !ctx.duration("scrape-interval").is_zero() {
        cmd.scrape_interval = ctx.duration("scrape-interval");
    }
    if ctx.int("parallelism") > 0 {
        cmd.parallelism = ctx.int("parallelism") as usize;
    }
    if ctx.int("batch-size") > 0 {
        cmd.batch_size = ctx.int("batch-size") as usize;
    }
    if !ctx.duration("write-timeout").is_zero() {
        cmd.write_timeout = ctx.duration("write-timeout");
    }
    if !ctx.flag("query-url").is_empty() {
        cmd.query_url = ctx.flag("query-url").to_string();
    }
    if !ctx.flag("query").is_empty() {
        cmd.query = ctx.flag("query").to_string();
    }
    if ctx.int("query-parallelism") > 0 {
        cmd.query_parallelism = ctx.int("query-parallelism") as usize;
    }
    if !ctx.duration("query-timeout").is_zero() {
        cmd.query_timeout = ctx.duration("query-timeout");
    }
    if !ctx.duration("query-duration").is_zero() {
        cmd.query_duration = ctx.duration("query-duration");
    }
    if !ctx.flag("metrics-listen-address").is_empty() {
        cmd.metrics_listen_address = ctx.flag("metrics-listen-address").to_string();
    }
    cmd.run()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loadgen_instance_label_is_not_zero_padded() {
        let cmd = LoadgenCommand {
            metric_name: "wt2_loadgen_total".to_string(),
            ..Default::default()
        };
        let req = cmd.build_write_request(0, 3, 1_700_000_000_000);
        let instances: Vec<&str> = req
            .timeseries
            .iter()
            .map(|ts| {
                let bytes = ts
                    .labels
                    .iter()
                    .find(|l| l.name.as_ref() == b"instance")
                    .unwrap()
                    .value
                    .as_ref();
                std::str::from_utf8(bytes).unwrap()
            })
            .collect();
        assert_eq!(instances, vec!["instance0", "instance1", "instance2"]);
    }
}


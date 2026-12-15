//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/push_gateway.go.

use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use anyhow::{anyhow, Result};

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;
use crate::log::Logger;

struct Pusher {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    done: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

fn state() -> &'static Mutex<Option<Pusher>> {
    static STATE: OnceLock<Mutex<Option<Pusher>>> = OnceLock::new();
    STATE.get_or_init(|| Mutex::new(None))
}

pub fn start(ctx: &Context) -> Result<()> {
    let logger = logger(ctx);
    if !ctx.has("push-gateway.endpoint") || ctx.flag("push-gateway.endpoint").is_empty() {
        logger.debug("push-gateway not configured", &[]);
        return Ok(());
    }
    let endpoint = ctx.flag("push-gateway.endpoint").to_string();
    let job = ctx.flag("push-gateway.job").to_string();
    let interval = if ctx.duration("push-gateway.interval").is_zero() {
        Duration::from_secs(60)
    } else {
        ctx.duration("push-gateway.interval")
    };
    if job.is_empty() {
        logger.debug("push-gateway not configured", &[]);
        return Ok(());
    }
    logger.debug(
        "push-gateway enabled",
        &[
            ("endpoint", endpoint.clone()),
            ("job_name", job.clone()),
            ("interval", format_go_duration(interval)),
        ],
    );
    if let Err(err) = push(&logger, &endpoint, &job, "PUT", gather_metrics()) {
        logger.error(
            "unable to forward metrics to pushgateway",
            &[("err", err.to_string())],
        );
    }
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let thread = Pusher {
        stop: std::sync::Arc::clone(&stop),
        done: std::sync::Arc::clone(&done),
    };
    *state().lock().unwrap_or_else(|e| e.into_inner()) = Some(thread);
    let logger = logger.clone();
    std::thread::spawn(move || {
        let mut next = std::time::Instant::now() + interval;
        loop {
            if stop.load(std::sync::atomic::Ordering::SeqCst) {
                if let Err(err) = push(&logger, &endpoint, &job, "POST", gather_metrics()) {
                    logger.error(
                        "unable to forward metrics to pushgateway",
                        &[("err", err.to_string())],
                    );
                }
                done.store(true, std::sync::atomic::Ordering::SeqCst);
                return;
            }
            if std::time::Instant::now() >= next {
                if let Err(err) = push(&logger, &endpoint, &job, "POST", gather_metrics()) {
                    logger.error(
                        "unable to forward metrics to pushgateway",
                        &[("err", err.to_string())],
                    );
                }
                next = std::time::Instant::now() + interval;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    });
    Ok(())
}

pub fn stop(_ctx: &Context) {
    let Some(pusher) = state().lock().unwrap_or_else(|e| e.into_inner()).take() else {
        return;
    };
    pusher.stop.store(true, std::sync::atomic::Ordering::SeqCst);
    while !pusher.done.load(std::sync::atomic::Ordering::SeqCst) {
        std::thread::yield_now();
    }
}

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    start(ctx)
}

fn logger(ctx: &Context) -> Logger {
    let level = match ctx.flag("log.level") {
        "" => "info",
        level => level,
    };
    Logger::new(level).unwrap_or_default()
}

fn push(logger: &Logger, endpoint: &str, job: &str, method: &str, body: Vec<u8>) -> Result<()> {
    let url = push_url(endpoint, job)?;
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let response = client
        .request(method.parse().map_err(|err| anyhow!("{err}"))?, url.clone())
        .header("User-Agent", "Go-http-client/1.1")
        .header(
            "Content-Type",
            "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited",
        )
        .body(body)
        .send()
        .map_err(|err| anyhow!(crate::client::logging::go_transport_error(method, &url, &err)))?;
    if response.status() != reqwest::StatusCode::OK
        && response.status() != reqwest::StatusCode::ACCEPTED
    {
        let status = response.status();
        let body = response.text().unwrap_or_default();
        return Err(anyhow!(
            "unexpected status code {} while pushing to {}: {}",
            status.as_u16(),
            url,
            body
        ));
    }
    let _ = logger;
    Ok(())
}

fn ensure_default_collectors() {
    static REGISTERED: OnceLock<()> = OnceLock::new();
    REGISTERED.get_or_init(|| {
        let _ = prometheus::register(Box::new(DefaultProcessCollector::new()));
    });
}

/// Standard Prometheus process collector matching client_golang's DefaultRegisterer init()
/// so initial Pushgateway PUT carries process_* families rather than an empty 0-byte body.
struct DefaultProcessCollector {
    start_time_fallback: f64,
    descs: Vec<prometheus::core::Desc>,
}

const PROCESS_METRICS: &[(&str, &str, prometheus::proto::MetricType)] = &[
    (
        "process_cpu_seconds_total",
        "Total user and system CPU time spent in seconds.",
        prometheus::proto::MetricType::COUNTER,
    ),
    (
        "process_open_fds",
        "Number of open file descriptors.",
        prometheus::proto::MetricType::GAUGE,
    ),
    (
        "process_max_fds",
        "Maximum number of open file descriptors.",
        prometheus::proto::MetricType::GAUGE,
    ),
    (
        "process_virtual_memory_bytes",
        "Virtual memory size in bytes.",
        prometheus::proto::MetricType::GAUGE,
    ),
    (
        "process_virtual_memory_max_bytes",
        "Maximum amount of virtual memory available in bytes.",
        prometheus::proto::MetricType::GAUGE,
    ),
    (
        "process_resident_memory_bytes",
        "Resident memory size in bytes.",
        prometheus::proto::MetricType::GAUGE,
    ),
    (
        "process_start_time_seconds",
        "Start time of the process since unix epoch in seconds.",
        prometheus::proto::MetricType::GAUGE,
    ),
];

impl DefaultProcessCollector {
    fn new() -> Self {
        let start_time_fallback = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        let descs = PROCESS_METRICS
            .iter()
            .map(|(name, help, _)| {
                prometheus::core::Desc::new(
                    (*name).to_string(),
                    (*help).to_string(),
                    Vec::new(),
                    std::collections::HashMap::new(),
                )
                .expect("valid process metric desc")
            })
            .collect();
        Self {
            start_time_fallback,
            descs,
        }
    }

    fn collect_values(&self) -> std::collections::HashMap<&'static str, f64> {
        let mut values = std::collections::HashMap::new();
        if let Ok(stat) = std::fs::read_to_string("/proc/self/stat") {
            if let Some(after_comm) = stat.rfind(')').and_then(|pos| stat.get(pos + 2..)) {
                let fields: Vec<&str> = after_comm.split_whitespace().collect();
                let get = |n: usize| fields.get(n - 3).copied();
                if let (Some(utime), Some(stime)) = (
                    get(14).and_then(|s| s.parse::<u64>().ok()),
                    get(15).and_then(|s| s.parse::<u64>().ok()),
                ) {
                    values.insert("process_cpu_seconds_total", (utime + stime) as f64 / 100.0);
                }
                if let Some(vsize) = get(23).and_then(|s| s.parse::<u64>().ok()) {
                    values.insert("process_virtual_memory_bytes", vsize as f64);
                }
                if let (Some(starttime), Ok(proc_stat)) = (
                    get(22).and_then(|s| s.parse::<u64>().ok()),
                    std::fs::read_to_string("/proc/stat"),
                ) {
                    if let Some(btime) = proc_stat
                        .lines()
                        .find_map(|line| line.strip_prefix("btime "))
                        .and_then(|v| v.trim().parse::<u64>().ok())
                    {
                        values.insert(
                            "process_start_time_seconds",
                            btime as f64 + starttime as f64 / 100.0,
                        );
                    }
                }
            }
        }
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            if let Some(rss_kb) = status
                .lines()
                .find_map(|line| line.strip_prefix("VmRSS:"))
                .and_then(|rest| rest.split_whitespace().next())
                .and_then(|v| v.parse::<u64>().ok())
            {
                values.insert("process_resident_memory_bytes", (rss_kb * 1024) as f64);
            }
        }
        if let Ok(rd) = std::fs::read_dir("/proc/self/fd") {
            values.insert("process_open_fds", rd.count() as f64);
        }
        if let Ok(limits) = std::fs::read_to_string("/proc/self/limits") {
            let parse_limit = |prefix: &str| -> Option<f64> {
                let line = limits.lines().find(|l| l.starts_with(prefix))?;
                let soft = line[prefix.len()..].split_whitespace().next()?;
                if soft == "unlimited" {
                    Some(u64::MAX as f64)
                } else {
                    soft.parse::<u64>().ok().map(|v| v as f64)
                }
            };
            if let Some(v) = parse_limit("Max open files") {
                values.insert("process_max_fds", v);
            }
            if let Some(v) = parse_limit("Max address space") {
                values.insert("process_virtual_memory_max_bytes", v);
            }
        }
        values
            .entry("process_start_time_seconds")
            .or_insert(self.start_time_fallback);
        values
    }
}

impl prometheus::core::Collector for DefaultProcessCollector {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let values = self.collect_values();
        let mut out = Vec::new();
        for (name, help, typ) in PROCESS_METRICS {
            let Some(&value) = values.get(name) else {
                continue;
            };
            let mut metric = prometheus::proto::Metric::default();
            match typ {
                prometheus::proto::MetricType::COUNTER => {
                    let mut c = prometheus::proto::Counter::default();
                    c.set_value(value);
                    metric.set_counter(c);
                }
                _ => {
                    let mut g = prometheus::proto::Gauge::default();
                    g.set_value(value);
                    metric.set_gauge(g);
                }
            }
            let mut mf = prometheus::proto::MetricFamily::default();
            mf.set_name((*name).to_string());
            mf.set_help((*help).to_string());
            mf.set_field_type(*typ);
            mf.set_metric(vec![metric].into());
            out.push(mf);
        }
        out
    }
}

/// Delimited protobuf exposition of the default registry, byte for byte.
pub fn gather_metrics() -> Vec<u8> {
    ensure_default_collectors();
    use prometheus::Encoder;
    let mut buffer = Vec::new();
    let encoder = prometheus::ProtobufEncoder::new();
    let _ = encoder.encode(&prometheus::gather(), &mut buffer);
    buffer
}

/// client_golang push.New(...).fullURL() for a job-only grouping.
pub fn push_url(endpoint: &str, job: &str) -> Result<String> {
    let endpoint = if endpoint.contains("://") {
        endpoint.to_string()
    } else {
        format!("http://{endpoint}")
    };
    let endpoint = endpoint.trim_end_matches('/');
    let (job, suffix) = if job.is_empty() {
        ("=".to_string(), "@base64")
    } else if job.contains('/') {
        (base64_url(job), "@base64")
    } else {
        (job.to_string(), "")
    };
    let job = if suffix.is_empty() {
        crate::client::client::path_escape(&job)
    } else {
        job
    };
    Ok(format!("{endpoint}/metrics/job{suffix}/{job}"))
}

fn format_go_duration(duration: Duration) -> String {
    mimir_config::format_go_duration(duration.as_nanos() as i64)
}

fn base64_url(value: &str) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    #[test]
    fn push_sends_binary_protobuf_unchanged() {
        let gauge = prometheus::Gauge::new(
            "mimirtool_push_gateway_binary_test",
            "binary payload regression",
        )
        .unwrap();
        gauge.set(1.234_567_890_123e-7);
        prometheus::register(Box::new(gauge.clone())).unwrap();
        let body = gather_metrics();
        assert!(std::str::from_utf8(&body).is_err(), "payload must contain non-UTF-8 bytes");

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut buffer = [0u8; 4096];
            loop {
                let read = stream.read(&mut buffer).unwrap();
                request.extend_from_slice(&buffer[..read]);
                if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&request[..end]).to_lowercase();
                    let length: usize = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:"))
                        .map(|value| value.trim().parse().unwrap())
                        .unwrap_or(0);
                    if request.len() >= end + 4 + length {
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                            .unwrap();
                        return (head, request[end + 4..end + 4 + length].to_vec());
                    }
                }
            }
        });
        push(&Logger::default(), &address.to_string(), "ci", "PUT", body.clone()).unwrap();
        let (head, received) = server.join().unwrap();
        assert!(head.starts_with("put /metrics/job/ci http/1.1"), "{head}");
        assert!(
            head.contains("user-agent: go-http-client/1.1"),
            "expected Go-http-client/1.1 User-Agent header: {head}"
        );
        assert_eq!(received, body);
    }

    #[test]
    fn initial_gather_metrics_is_non_empty_with_process_families() {
        let body = gather_metrics();
        assert!(!body.is_empty(), "initial PUT body must not be 0 bytes");
        let names: Vec<String> = prometheus::gather()
            .into_iter()
            .map(|mf| mf.get_name().to_string())
            .collect();
        assert!(
            names.iter().any(|name| name == "process_start_time_seconds"),
            "missing process_start_time_seconds in default gather: {names:?}"
        );
    }

    #[test]
    fn push_url_escapes_like_client_golang() {
        assert_eq!(
            push_url("pgw:9091/", "ci:main").unwrap(),
            "http://pgw:9091/metrics/job/ci:main"
        );
        assert_eq!(
            push_url("http://pgw", "a b").unwrap(),
            "http://pgw/metrics/job/a%20b"
        );
        assert_eq!(
            push_url("http://pgw", "a/b").unwrap(),
            "http://pgw/metrics/job@base64/YS9i"
        );
        assert_eq!(push_url("http://pgw", "").unwrap(), "http://pgw/metrics/job@base64/=");
    }
}

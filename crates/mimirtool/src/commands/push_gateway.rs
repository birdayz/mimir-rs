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
    (
        "process_network_receive_bytes_total",
        "Number of bytes received by the process over the network.",
        prometheus::proto::MetricType::COUNTER,
    ),
    (
        "process_network_transmit_bytes_total",
        "Number of bytes sent by the process over the network.",
        prometheus::proto::MetricType::COUNTER,
    ),
];

#[cfg(target_os = "linux")]
const MAX_PROC_NETSTAT_BYTES: u64 = 1024 * 1024;

#[cfg(any(target_os = "linux", test))]
const MAX_PROC_NETSTAT_LINE_BYTES: usize = 64 * 1024;

/// Parses /proc/self/net/netstat matching github.com/prometheus/procfs parseProcNetstat
/// and client_golang process_collector_procfsenabled.go (IpExt InOctets / OutOctets).
#[cfg(any(target_os = "linux", test))]
fn parse_proc_netstat_ipext_octets(content: &str) -> Option<(f64, f64)> {
    let mut lines = content.lines();
    let mut in_octets = 0.0f64;
    let mut out_octets = 0.0f64;
    while let Some(header_line) = lines.next() {
        if header_line.len() > MAX_PROC_NETSTAT_LINE_BYTES {
            return None;
        }
        let value_line = lines.next().unwrap_or("");
        if value_line.len() > MAX_PROC_NETSTAT_LINE_BYTES {
            return None;
        }
        let name_parts: Vec<&str> = header_line.split(' ').collect();
        let value_parts: Vec<&str> = value_line.split(' ').collect();
        if name_parts.len() != value_parts.len() || name_parts.is_empty() {
            return None;
        }
        let protocol = name_parts[0].trim_end_matches(':');
        for i in 1..name_parts.len() {
            let value = value_parts[i].parse::<f64>().ok()?;
            if protocol == "IpExt" {
                match name_parts[i] {
                    "InOctets" => in_octets = value,
                    "OutOctets" => out_octets = value,
                    _ => {}
                }
            }
        }
    }
    Some((in_octets, out_octets))
}

#[cfg(target_os = "linux")]
fn read_bounded_proc_netstat(path: &std::path::Path) -> std::io::Result<String> {
    use std::io::Read;
    let file = std::fs::File::open(path)?;
    let mut buf = Vec::new();
    file.take(MAX_PROC_NETSTAT_BYTES).read_to_end(&mut buf)?;
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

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
        #[cfg(target_os = "linux")]
        if let Ok(netstat) =
            read_bounded_proc_netstat(std::path::Path::new("/proc/self/net/netstat"))
        {
            if let Some((in_octets, out_octets)) = parse_proc_netstat_ipext_octets(&netstat) {
                values.insert("process_network_receive_bytes_total", in_octets);
                values.insert("process_network_transmit_bytes_total", out_octets);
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
        assert!(
            std::str::from_utf8(&body).is_err(),
            "payload must contain non-UTF-8 bytes"
        );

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
        push(
            &Logger::default(),
            &address.to_string(),
            "ci",
            "PUT",
            body.clone(),
        )
        .unwrap();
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
            names
                .iter()
                .any(|name| name == "process_start_time_seconds"),
            "missing process_start_time_seconds in default gather: {names:?}"
        );
    }

    #[derive(Debug, PartialEq)]
    struct DecodedMetricFamily {
        name: String,
        help: String,
        metric_type: u64,
        metric_count: usize,
    }

    fn read_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
        let mut out = 0u64;
        let mut shift = 0u32;
        while *pos < buf.len() && shift < 64 {
            let b = buf[*pos];
            *pos += 1;
            out |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Some(out);
            }
            shift += 7;
        }
        None
    }

    fn skip_wire_field(buf: &[u8], pos: &mut usize, wire_type: u64) -> Option<()> {
        match wire_type {
            0 => {
                read_varint(buf, pos)?;
            }
            1 => {
                *pos = pos.checked_add(8)?;
                if *pos > buf.len() {
                    return None;
                }
            }
            2 => {
                let len = read_varint(buf, pos)? as usize;
                *pos = pos.checked_add(len)?;
                if *pos > buf.len() {
                    return None;
                }
            }
            5 => {
                *pos = pos.checked_add(4)?;
                if *pos > buf.len() {
                    return None;
                }
            }
            _ => return None,
        }
        Some(())
    }

    fn decode_delimited_metric_families(bytes: &[u8]) -> Vec<DecodedMetricFamily> {
        let mut pos = 0usize;
        let mut families = Vec::new();
        while pos < bytes.len() {
            let msg_len =
                read_varint(bytes, &mut pos).expect("valid delimited frame varint") as usize;
            let msg = &bytes[pos..pos + msg_len];
            pos += msg_len;

            let mut mpos = 0usize;
            let mut name = String::new();
            let mut help = String::new();
            let mut metric_type = u64::MAX;
            let mut metric_count = 0usize;
            while mpos < msg.len() {
                let tag = read_varint(msg, &mut mpos).expect("valid field tag");
                let field_num = tag >> 3;
                let wire_type = tag & 0x7;
                match (field_num, wire_type) {
                    (1, 2) => {
                        let len = read_varint(msg, &mut mpos).unwrap() as usize;
                        name = String::from_utf8(msg[mpos..mpos + len].to_vec()).unwrap();
                        mpos += len;
                    }
                    (2, 2) => {
                        let len = read_varint(msg, &mut mpos).unwrap() as usize;
                        help = String::from_utf8(msg[mpos..mpos + len].to_vec()).unwrap();
                        mpos += len;
                    }
                    (3, 0) => {
                        metric_type = read_varint(msg, &mut mpos).unwrap();
                    }
                    (4, 2) => {
                        let len = read_varint(msg, &mut mpos).unwrap() as usize;
                        mpos += len;
                        metric_count += 1;
                    }
                    _ => skip_wire_field(msg, &mut mpos, wire_type).expect("valid wire field"),
                }
            }
            families.push(DecodedMetricFamily {
                name,
                help,
                metric_type,
                metric_count,
            });
        }
        families
    }

    #[test]
    fn parse_proc_netstat_extracts_ipext_octets() {
        let sample = "TcpExt: SyncookiesSent SyncookiesRecv
TcpExt: 0 12
IpExt: InNoRoutes InOctets OutOctets ReasmOverlaps
IpExt: 0 123456 654321 0
";
        assert_eq!(
            parse_proc_netstat_ipext_octets(sample),
            Some((123_456.0, 654_321.0))
        );

        // Clean empty file matches Go procfs (returns zero octets, not None).
        assert_eq!(parse_proc_netstat_ipext_octets(""), Some((0.0, 0.0)));

        // Mismatched value-line protocol prefix still parses like Go procfs.
        let mismatched_prefix = "IpExt: InOctets OutOctets
Other: 111 222
";
        assert_eq!(
            parse_proc_netstat_ipext_octets(mismatched_prefix),
            Some((111.0, 222.0))
        );

        let missing_ipext = "TcpExt: SyncookiesSent
TcpExt: 0
";
        assert_eq!(
            parse_proc_netstat_ipext_octets(missing_ipext),
            Some((0.0, 0.0))
        );

        let malformed = "IpExt: InOctets OutOctets
IpExt: 123
";
        assert_eq!(parse_proc_netstat_ipext_octets(malformed), None);
    }

    #[test]
    fn initial_put_decodes_delimited_protobuf_process_families() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let stop_flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_bg = std::sync::Arc::clone(&stop_flag);
        let server = std::thread::spawn(move || {
            let mut captured = Vec::new();
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while !stop_bg.load(std::sync::atomic::Ordering::SeqCst)
                && std::time::Instant::now() < deadline
            {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let mut request = Vec::new();
                        let mut buffer = [0u8; 4096];
                        loop {
                            let read = match stream.read(&mut buffer) {
                                Ok(0) | Err(_) => break,
                                Ok(n) => n,
                            };
                            request.extend_from_slice(&buffer[..read]);
                            if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                                let head = String::from_utf8_lossy(&request[..end]).to_lowercase();
                                let length: usize = head
                                    .lines()
                                    .find_map(|line| line.strip_prefix("content-length:"))
                                    .map(|value| value.trim().parse().unwrap())
                                    .unwrap_or(0);
                                if request.len() >= end + 4 + length {
                                    let _ = stream.write_all(
                                        b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nConnection: close\r\n\r\n",
                                    );
                                    captured
                                        .push((head, request[end + 4..end + 4 + length].to_vec()));
                                    break;
                                }
                            }
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
            captured
        });

        let ctx = Context::new(vec!["version".to_string()])
            .with_flag("push-gateway.endpoint", &format!("http://{address}"))
            .with_flag("push-gateway.job", "ci")
            .with_flag("push-gateway.interval", "60s");
        start(&ctx).unwrap();
        stop(&ctx);
        stop_flag.store(true, std::sync::atomic::Ordering::SeqCst);

        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 2);
        let (put_head, put_body) = &requests[0];
        assert!(
            put_head.starts_with("put /metrics/job/ci http/1.1"),
            "{put_head}"
        );
        assert!(
            put_head.contains("content-type: application/vnd.google.protobuf; proto=io.prometheus.client.metricfamily; encoding=delimited"),
            "{put_head}"
        );
        assert!(!put_body.is_empty(), "initial PUT body must not be empty");

        let families = decode_delimited_metric_families(put_body);
        let by_name: std::collections::HashMap<&str, &DecodedMetricFamily> =
            families.iter().map(|f| (f.name.as_str(), f)).collect();

        // Prometheus MetricType enum: COUNTER = 0, GAUGE = 1
        const GAUGE: u64 = 1;

        let start_time = by_name
            .get("process_start_time_seconds")
            .unwrap_or_else(|| panic!("missing process_start_time_seconds: {families:?}"));
        assert_eq!(start_time.metric_type, GAUGE);
        assert_eq!(start_time.metric_count, 1);

        #[cfg(target_os = "linux")]
        {
            const COUNTER: u64 = 0;
            let expected: &[(&str, u64, &str)] = &[
                ("process_cpu_seconds_total", COUNTER, "/proc/self/stat"),
                ("process_open_fds", GAUGE, "/proc/self/fd"),
                ("process_max_fds", GAUGE, "/proc/self/limits"),
                ("process_virtual_memory_bytes", GAUGE, "/proc/self/stat"),
                (
                    "process_virtual_memory_max_bytes",
                    GAUGE,
                    "/proc/self/limits",
                ),
                ("process_resident_memory_bytes", GAUGE, "/proc/self/status"),
                ("process_start_time_seconds", GAUGE, "/proc/self/stat"),
                (
                    "process_network_receive_bytes_total",
                    COUNTER,
                    "/proc/self/net/netstat",
                ),
                (
                    "process_network_transmit_bytes_total",
                    COUNTER,
                    "/proc/self/net/netstat",
                ),
            ];
            for &(name, expected_type, proc_path) in expected {
                if !std::path::Path::new(proc_path).exists() {
                    continue;
                }
                let mf = by_name
                    .get(name)
                    .unwrap_or_else(|| panic!("missing {name} in decoded PUT body: {families:?}"));
                assert_eq!(mf.metric_type, expected_type, "wrong type for {name}");
                assert_eq!(mf.metric_count, 1, "expected 1 sample for {name}");
                assert!(!mf.help.is_empty(), "missing help for {name}");
            }
        }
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
        assert_eq!(
            push_url("http://pgw", "").unwrap(),
            "http://pgw/metrics/job@base64/="
        );
    }
}

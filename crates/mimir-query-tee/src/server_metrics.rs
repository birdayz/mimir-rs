//! Ported from github.com/grafana/dskit/server/metrics.go, dskit/middleware/instrument.go,
//! and dskit/middleware/grpc_stats.go

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, RwLock};

use prometheus::core::{Collector, Desc};
use prometheus::proto::{Gauge as ProtoGauge, Metric, MetricFamily, MetricType};
use prometheus::{CounterVec, GaugeVec, HistogramOpts, HistogramVec, Opts, Registry};

use crate::config::QUERYTEE_METRICS_NAMESPACE;

/// Ported from github.com/grafana/dskit/middleware/grpc_stats.go (StreamTracker).
/// Tracks active gRPC streams per transport connection and exports the maximum
/// concurrent stream count across all active connections at scrape time.
pub struct StreamTracker {
    desc: Desc,
    conns: RwLock<HashMap<u64, Arc<AtomicI64>>>,
}

impl StreamTracker {
    pub fn new() -> Self {
        let desc = must(Desc::new(
            "grpc_concurrent_streams_by_conn_max".to_string(),
            "The current number of concurrent streams in the connection with the most concurrent streams."
                .to_string(),
            Vec::new(),
            HashMap::new(),
        ));
        Self {
            desc,
            conns: RwLock::new(HashMap::new()),
        }
    }

    pub fn open_stream(&self, conn_id: u64) {
        let existing = self
            .conns
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&conn_id)
            .cloned();
        let entry = match existing {
            Some(entry) => entry,
            None => {
                let mut map = self.conns.write().unwrap_or_else(|e| e.into_inner());
                Arc::clone(
                    map.entry(conn_id)
                        .or_insert_with(|| Arc::new(AtomicI64::new(0))),
                )
            }
        };
        entry.fetch_add(1, Ordering::Relaxed);
    }

    pub fn close_stream(&self, conn_id: u64) {
        let existing = self
            .conns
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&conn_id)
            .cloned();
        let Some(entry) = existing else {
            return;
        };
        let remaining = entry.fetch_sub(1, Ordering::Relaxed) - 1;
        if remaining <= 0 {
            let mut map = self.conns.write().unwrap_or_else(|e| e.into_inner());
            if map
                .get(&conn_id)
                .is_none_or(|c| c.load(Ordering::Relaxed) <= 0)
            {
                map.remove(&conn_id);
            }
        }
    }

    pub fn max_streams(&self) -> i64 {
        let map = self.conns.read().unwrap_or_else(|e| e.into_inner());
        let mut max = 0i64;
        for count in map.values() {
            let v = count.load(Ordering::Relaxed);
            if v > max {
                max = v;
            }
        }
        max
    }
}

impl Default for StreamTracker {
    fn default() -> Self {
        Self::new()
    }
}

struct StreamTrackerCollector(Arc<StreamTracker>);

impl Collector for StreamTrackerCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.0.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut gauge = ProtoGauge::default();
        gauge.set_value(self.0.max_streams() as f64);
        let mut metric = Metric::default();
        metric.set_gauge(gauge);
        let mut mf = MetricFamily::default();
        mf.set_name(self.0.desc.fq_name.clone());
        mf.set_help(self.0.desc.help.clone());
        mf.set_field_type(MetricType::GAUGE);
        mf.set_metric(vec![metric].into());
        vec![mf]
    }
}

const DEF_BUCKETS: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 100.0,
];

pub struct ServerMetrics {
    pub tcp_connections: GaugeVec,
    pub tcp_connections_limit: GaugeVec,
    pub grpc_concurrent_streams_limit: GaugeVec,
    pub grpc_stream_tracker: Option<Arc<StreamTracker>>,
    pub request_duration: HistogramVec,
    pub received_message_size: HistogramVec,
    pub sent_message_size: HistogramVec,
    pub inflight_requests: GaugeVec,
}

fn must<T>(value: Result<T, prometheus::Error>) -> T {
    match value {
        Ok(v) => v,
        Err(err) => panic!("invalid server metric definition: {err}"),
    }
}

impl ServerMetrics {
    pub fn new(registry: Option<&Registry>, throughput_unit: &str, cutoff_ms: i64) -> Self {
        Self::new_with_grpc_stats(registry, throughput_unit, cutoff_ms, true, true)
    }

    pub fn new_with_grpc_stats(
        registry: Option<&Registry>,
        throughput_unit: &str,
        cutoff_ms: i64,
        grpc_stats_tracking_enabled: bool,
        grpc_collect_max_streams_by_conn: bool,
    ) -> Self {
        let ns = QUERYTEE_METRICS_NAMESPACE;
        let body_buckets = must(prometheus::exponential_buckets(4.0, 4.0, 15));
        let tcp_connections = must(GaugeVec::new(
            Opts::new(
                "tcp_connections",
                "Current number of accepted TCP connections.",
            )
            .namespace(ns),
            &["protocol"],
        ));
        let tcp_connections_limit = must(GaugeVec::new(
            Opts::new(
                "tcp_connections_limit",
                "The max number of TCP connections that can be accepted (0 means no limit).",
            )
            .namespace(ns),
            &["protocol"],
        ));
        let grpc_concurrent_streams_limit = must(GaugeVec::new(
            Opts::new(
                "grpc_concurrent_streams_limit",
                "The max number of concurrent streams that can be accepted (0 means no limit).",
            )
            .namespace(ns),
            &[],
        ));
        let grpc_stream_tracker = if grpc_stats_tracking_enabled && grpc_collect_max_streams_by_conn
        {
            Some(Arc::new(StreamTracker::new()))
        } else {
            None
        };
        let request_duration = must(HistogramVec::new(
            HistogramOpts::new(
                "request_duration_seconds",
                "Time (in seconds) spent serving HTTP requests.",
            )
            .namespace(ns)
            .buckets(DEF_BUCKETS.to_vec()),
            &["method", "route", "status_code", "ws"],
        ));
        let per_tenant_request_duration = must(HistogramVec::new(
            HistogramOpts::new(
                "per_tenant_request_duration_seconds",
                "Time (in seconds) spent serving HTTP requests for a particular tenant.",
            )
            .namespace(ns)
            .buckets(DEF_BUCKETS.to_vec()),
            &["method", "route", "status_code", "ws", "tenant"],
        ));
        let per_tenant_request_total = must(CounterVec::new(
            Opts::new(
                "per_tenant_request_total",
                "Total count of requests for a particular tenant.",
            )
            .namespace(ns),
            &["method", "route", "status_code", "ws", "tenant"],
        ));
        let received_message_size = must(HistogramVec::new(
            HistogramOpts::new(
                "request_message_bytes",
                "Size (in bytes) of messages received in the request.",
            )
            .namespace(ns)
            .buckets(body_buckets.clone()),
            &["method", "route"],
        ));
        let sent_message_size = must(HistogramVec::new(
            HistogramOpts::new(
                "response_message_bytes",
                "Size (in bytes) of messages sent in response.",
            )
            .namespace(ns)
            .buckets(body_buckets),
            &["method", "route"],
        ));
        let inflight_requests = must(GaugeVec::new(
            Opts::new("inflight_requests", "Current number of inflight requests.").namespace(ns),
            &["method", "route"],
        ));
        let request_throughput = must(HistogramVec::new(
            HistogramOpts::new(
                format!("request_throughput_{throughput_unit}"),
                "Server throughput of running requests.",
            )
            .namespace(ns)
            .const_label("cutoff_ms", cutoff_ms.to_string())
            .buckets(DEF_BUCKETS.to_vec()),
            &["method", "route"],
        ));
        let invalid_cluster_requests = must(CounterVec::new(
            Opts::new(
                "server_invalid_cluster_validation_label_requests_total",
                "Number of requests received by server with invalid cluster validation label.",
            )
            .namespace(ns),
            &[
                "protocol",
                "method",
                "cluster_validation_label",
                "request_cluster_validation_label",
            ],
        ));
        if let Some(registry) = registry {
            let _ = registry.register(Box::new(tcp_connections.clone()));
            let _ = registry.register(Box::new(tcp_connections_limit.clone()));
            let _ = registry.register(Box::new(grpc_concurrent_streams_limit.clone()));
            if let Some(tracker) = &grpc_stream_tracker {
                let _ = registry.register(Box::new(StreamTrackerCollector(Arc::clone(tracker))));
            }
            let _ = registry.register(Box::new(request_duration.clone()));
            let _ = registry.register(Box::new(per_tenant_request_duration));
            let _ = registry.register(Box::new(per_tenant_request_total));
            let _ = registry.register(Box::new(received_message_size.clone()));
            let _ = registry.register(Box::new(sent_message_size.clone()));
            let _ = registry.register(Box::new(inflight_requests.clone()));
            let _ = registry.register(Box::new(request_throughput));
            let _ = registry.register(Box::new(invalid_cluster_requests));
        }
        Self {
            tcp_connections,
            tcp_connections_limit,
            grpc_concurrent_streams_limit,
            grpc_stream_tracker,
            request_duration,
            received_message_size,
            sent_message_size,
            inflight_requests,
        }
    }
}

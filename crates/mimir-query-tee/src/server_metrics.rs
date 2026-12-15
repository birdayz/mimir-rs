//! Ported from github.com/grafana/dskit/server/metrics.go and dskit/middleware/instrument.go

use prometheus::{CounterVec, Gauge, GaugeVec, HistogramOpts, HistogramVec, Opts, Registry};

use crate::config::QUERYTEE_METRICS_NAMESPACE;

const DEF_BUCKETS: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 100.0,
];

pub struct ServerMetrics {
    pub tcp_connections: GaugeVec,
    pub tcp_connections_limit: GaugeVec,
    pub grpc_concurrent_streams_limit: GaugeVec,
    pub grpc_concurrent_streams_by_conn_max: Gauge,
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
        let grpc_concurrent_streams_by_conn_max = must(Gauge::with_opts(Opts::new(
            "grpc_concurrent_streams_by_conn_max",
            "The current number of concurrent streams in the connection with the most concurrent streams.",
        )));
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
            if grpc_stats_tracking_enabled && grpc_collect_max_streams_by_conn {
                let _ = registry.register(Box::new(grpc_concurrent_streams_by_conn_max.clone()));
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
            grpc_concurrent_streams_by_conn_max,
            request_duration,
            received_message_size,
            sent_message_size,
            inflight_requests,
        }
    }
}

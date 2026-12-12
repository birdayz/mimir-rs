//! Per-tenant Alertmanager metric aggregation.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertmanager_metrics.go

use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::RwLock;
use prometheus::core::{Collector, Desc};
use prometheus::proto;
use prometheus::{Registry, TextEncoder};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricKind {
    Counter,
    Gauge,
    Summary,
    Histogram,
}

#[derive(Debug, Clone)]
pub struct MetricDesc {
    pub name: &'static str,
    pub help: &'static str,
    pub labels: &'static [&'static str],
    pub kind: MetricKind,
}

impl MetricDesc {
    pub const fn new(
        name: &'static str,
        help: &'static str,
        labels: &'static [&'static str],
        kind: MetricKind,
    ) -> Self {
        Self {
            name,
            help,
            labels,
            kind,
        }
    }

    fn source(&self) -> &str {
        self.name.strip_prefix("cortex_").unwrap_or(self.name)
    }

    fn extra_labels(&self) -> Vec<&'static str> {
        self.labels
            .iter()
            .copied()
            .filter(|label| *label != "user")
            .collect()
    }

    fn per_tenant(&self) -> bool {
        self.labels.contains(&"user")
    }

    fn desc(&self) -> Option<Desc> {
        Desc::new(
            self.name.to_string(),
            self.help.to_string(),
            self.labels.iter().map(|s| (*s).to_string()).collect(),
            Default::default(),
        )
        .ok()
    }
}

macro_rules! metric_descs {
    ($($name:ident: $metric:literal, $help:literal, [$($label:literal),*], $kind:ident;)*) => {
        $(pub const $name: MetricDesc = MetricDesc::new($metric, $help, &[$($label),*], MetricKind::$kind);)*
        pub const ALL_DESCS: &[MetricDesc] = &[$($name),*];
    };
}

metric_descs! {
    ALERTS_RECEIVED: "cortex_alertmanager_alerts_received_total", "The total number of received alerts.", ["user"], Counter;
    ALERTS_INVALID: "cortex_alertmanager_alerts_invalid_total", "The total number of received alerts that were invalid.", ["user"], Counter;
    NUM_NOTIFICATIONS: "cortex_alertmanager_notifications_total", "The total number of attempted notifications.", ["user", "integration"], Counter;
    NUM_FAILED_NOTIFICATIONS: "cortex_alertmanager_notifications_failed_total", "The total number of failed notifications.", ["user", "integration", "reason"], Counter;
    NUM_NOTIFICATION_REQUESTS_TOTAL: "cortex_alertmanager_notification_requests_total", "The total number of attempted notification requests.", ["user", "integration"], Counter;
    NUM_NOTIFICATION_REQUESTS_FAILED_TOTAL: "cortex_alertmanager_notification_requests_failed_total", "The total number of failed notification requests.", ["user", "integration"], Counter;
    NUM_NOTIFICATION_SUPPRESSED_TOTAL: "cortex_alertmanager_notifications_suppressed_total", "The total number of notifications suppressed for being silenced, inhibited, outside of active time intervals or within muted time intervals.", ["user", "reason"], Counter;
    NOTIFICATION_LATENCY_SECONDS: "cortex_alertmanager_notification_latency_seconds", "The latency of notifications in seconds.", [], Histogram;
    NFLOG_GC_DURATION: "cortex_alertmanager_nflog_gc_duration_seconds", "Duration of the last notification log garbage collection cycle.", [], Summary;
    NFLOG_SNAPSHOT_DURATION: "cortex_alertmanager_nflog_snapshot_duration_seconds", "Duration of the last notification log snapshot.", [], Summary;
    NFLOG_SNAPSHOT_SIZE: "cortex_alertmanager_nflog_snapshot_size_bytes", "Size of the last notification log snapshot in bytes.", [], Gauge;
    NFLOG_MAINTENANCE_TOTAL: "cortex_alertmanager_nflog_maintenance_total", "How many maintenances were executed for the notification log.", [], Counter;
    NFLOG_MAINTENANCE_ERRORS_TOTAL: "cortex_alertmanager_nflog_maintenance_errors_total", "How many maintenances were executed for the notification log that failed.", [], Counter;
    NFLOG_QUERIES_TOTAL: "cortex_alertmanager_nflog_queries_total", "Number of notification log queries were received.", [], Counter;
    NFLOG_QUERY_ERRORS_TOTAL: "cortex_alertmanager_nflog_query_errors_total", "Number notification log received queries that failed.", [], Counter;
    NFLOG_QUERY_DURATION: "cortex_alertmanager_nflog_query_duration_seconds", "Duration of notification log query evaluation.", [], Histogram;
    NFLOG_PROPAGATED_MESSAGES_TOTAL: "cortex_alertmanager_nflog_gossip_messages_propagated_total", "Number of received gossip messages that have been further gossiped.", [], Counter;
    MARKER_ALERTS: "cortex_alertmanager_alerts", "How many alerts by state.", ["user", "state"], Gauge;
    SILENCES_GC_DURATION: "cortex_alertmanager_silences_gc_duration_seconds", "Duration of the last silence garbage collection cycle.", [], Summary;
    SILENCES_MAINTENANCE_TOTAL: "cortex_alertmanager_silences_maintenance_total", "How many maintenances were executed for silences.", [], Counter;
    SILENCES_MAINTENANCE_ERRORS_TOTAL: "cortex_alertmanager_silences_maintenance_errors_total", "How many maintenances were executed for silences that failed.", [], Counter;
    SILENCES_SNAPSHOT_DURATION: "cortex_alertmanager_silences_snapshot_duration_seconds", "Duration of the last silence snapshot.", [], Summary;
    SILENCES_SNAPSHOT_SIZE: "cortex_alertmanager_silences_snapshot_size_bytes", "Size of the last silence snapshot in bytes.", [], Gauge;
    SILENCES_QUERIES_TOTAL: "cortex_alertmanager_silences_queries_total", "How many silence queries were received.", [], Counter;
    SILENCES_QUERY_ERRORS_TOTAL: "cortex_alertmanager_silences_query_errors_total", "How many silence received queries did not succeed.", [], Counter;
    SILENCES_QUERY_DURATION: "cortex_alertmanager_silences_query_duration_seconds", "Duration of silence query evaluation.", [], Histogram;
    SILENCES_PROPAGATED_MESSAGES_TOTAL: "cortex_alertmanager_silences_gossip_messages_propagated_total", "Number of received gossip messages that have been further gossiped.", [], Counter;
    SILENCES: "cortex_alertmanager_silences", "How many silences by state.", ["user", "state"], Gauge;
    CONFIG_HASH: "cortex_alertmanager_config_hash", "Hash of the currently loaded alertmanager configuration. Note that this is not a cryptographically strong hash.", ["user"], Gauge;
    PARTIAL_MERGES: "cortex_alertmanager_partial_state_merges_total", "Number of times we have received a partial state to merge for a key.", ["user"], Counter;
    PARTIAL_MERGES_FAILED: "cortex_alertmanager_partial_state_merges_failed_total", "Number of times we have failed to merge a partial state received for a key.", ["user"], Counter;
    REPLICATION_TOTAL: "cortex_alertmanager_state_replication_total", "Number of times we have tried to replicate a state to other alertmanagers", ["user"], Counter;
    REPLICATION_FAILED: "cortex_alertmanager_state_replication_failed_total", "Number of times we have failed to replicate a state to other alertmanagers", ["user"], Counter;
    FETCH_REPLICA_STATE_TOTAL: "cortex_alertmanager_state_fetch_replica_state_total", "Number of times we have tried to read and merge the full state from another replica.", [], Counter;
    FETCH_REPLICA_STATE_FAILED: "cortex_alertmanager_state_fetch_replica_state_failed_total", "Number of times we have failed to read and merge the full state from another replica.", [], Counter;
    INITIAL_SYNC_TOTAL: "cortex_alertmanager_state_initial_sync_total", "Number of times we have tried to sync initial state from peers or storage.", [], Counter;
    INITIAL_SYNC_COMPLETED: "cortex_alertmanager_state_initial_sync_completed_total", "Number of times we have completed syncing initial state for each possible outcome.", ["outcome"], Counter;
    INITIAL_SYNC_DURATION: "cortex_alertmanager_state_initial_sync_duration_seconds", "Time spent syncing initial state from peers or storage.", [], Histogram;
    PERSIST_TOTAL: "cortex_alertmanager_state_persist_total", "Number of times we have tried to persist the running state to storage.", [], Counter;
    PERSIST_FAILED: "cortex_alertmanager_state_persist_failed_total", "Number of times we have failed to persist the running state to storage.", [], Counter;
    DISPATCHER_AGGR_GROUPS: "cortex_alertmanager_dispatcher_aggregation_groups", "Number of active aggregation groups", [], Gauge;
    DISPATCHER_PROCESSING_DURATION: "cortex_alertmanager_dispatcher_alert_processing_duration_seconds", "Summary of latencies for the processing of alerts.", [], Summary;
    DISPATCHER_AGGREGATION_GROUPS_LIMIT_REACHED: "cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total", "Number of times when dispatcher failed to create new aggregation group due to limit.", ["user"], Counter;
    NOTIFICATION_RATE_LIMITED: "cortex_alertmanager_notification_rate_limited_total", "Total number of rate-limited notifications per integration.", ["user", "integration"], Counter;
    INSERT_ALERT_FAILURES: "cortex_alertmanager_alerts_insert_limited_total", "Total number of failures to store alert due to hitting alertmanager limits.", ["user"], Counter;
    ALERTS_LIMITER_ALERTS_COUNT: "cortex_alertmanager_alerts_limiter_current_alerts", "Number of alerts tracked by alerts limiter.", ["user"], Gauge;
    ALERTS_LIMITER_ALERTS_SIZE: "cortex_alertmanager_alerts_limiter_current_alerts_size_bytes", "Total size of alerts tracked by alerts limiter.", ["user"], Gauge;
}

#[derive(Debug, Clone)]
struct TenantRegistry {
    metrics: Arc<Registry>,
    removed: bool,
}

#[derive(Debug, Clone, Default)]
struct Aggregate {
    value: f64,
    count: u64,
    buckets: BTreeMap<u64, (f64, u64)>,
}

pub struct AlertmanagerMetrics {
    regs: RwLock<BTreeMap<String, TenantRegistry>>,
    descs: Vec<Desc>,
    sticky: RwLock<BTreeMap<String, Vec<proto::MetricFamily>>>,
}

impl AlertmanagerMetrics {
    pub fn new() -> Self {
        Self {
            regs: RwLock::new(BTreeMap::new()),
            descs: ALL_DESCS.iter().filter_map(MetricDesc::desc).collect(),
            sticky: RwLock::new(BTreeMap::new()),
        }
    }

    pub fn add_user_registry(&self, user: &str, reg: Arc<Registry>) {
        self.sticky.write().remove(user);
        self.regs.write().insert(
            user.to_string(),
            TenantRegistry {
                metrics: reg,
                removed: false,
            },
        );
    }

    pub fn remove_user_registry(&self, user: &str) {
        let mut regs = self.regs.write();
        if let Some(reg) = regs.get(user) {
            let sticky = reg
                .metrics
                .gather()
                .into_iter()
                .filter(|mf| {
                    matches!(
                        mf.get_field_type(),
                        proto::MetricType::COUNTER
                            | proto::MetricType::HISTOGRAM
                            | proto::MetricType::SUMMARY
                    )
                })
                .collect();
            self.sticky.write().insert(user.to_string(), sticky);
        }
        if let Some(reg) = regs.get_mut(user) {
            reg.removed = true;
        }
    }

    pub fn gather(&self) -> Vec<proto::MetricFamily> {
        Collector::collect(self)
    }

    pub fn describe_names(&self) -> Vec<&'static str> {
        ALL_DESCS.iter().map(|d| d.name).collect()
    }

    fn tenant_metrics(
        &self,
        source: &str,
        include_sticky: bool,
    ) -> Vec<(String, Vec<proto::MetricFamily>)> {
        let mut out = Vec::new();
        for (user, reg) in self.regs.read().iter().filter(|(_, reg)| !reg.removed) {
            out.push((
                user.clone(),
                reg.metrics
                    .gather()
                    .into_iter()
                    .filter(|mf| mf.get_name() == source)
                    .collect(),
            ));
        }
        if include_sticky {
            for (user, families) in self.sticky.read().iter() {
                out.push((
                    user.clone(),
                    families
                        .iter()
                        .filter(|mf| mf.get_name() == source)
                        .cloned()
                        .collect(),
                ));
            }
        }
        out
    }

    fn collect_desc(&self, desc: &MetricDesc) -> Vec<proto::MetricFamily> {
        if desc.name == CONFIG_HASH.name {
            return self.collect_config_hash(desc);
        }
        let include_sticky = desc.kind != MetricKind::Gauge;
        let per_tenant = self.tenant_metrics(desc.source(), include_sticky);
        let mut grouped: BTreeMap<Vec<(String, String)>, Aggregate> = BTreeMap::new();
        let mut saw_source = false;
        let is_snapshot_gauge =
            desc.name == NFLOG_SNAPSHOT_SIZE.name || desc.name == SILENCES_SNAPSHOT_SIZE.name;

        for (user, families) in per_tenant {
            if families.is_empty() {
                continue;
            }
            saw_source = true;
            let mut by_labels: BTreeMap<Vec<(String, String)>, Aggregate> = BTreeMap::new();
            for family in families {
                for metric in family.get_metric() {
                    let mut labels = BTreeMap::new();
                    for pair in metric.get_label() {
                        if desc.extra_labels().contains(&pair.get_name()) {
                            labels
                                .insert(pair.get_name().to_string(), pair.get_value().to_string());
                        }
                    }
                    if desc.per_tenant() || is_snapshot_gauge {
                        labels.insert("user".into(), user.clone());
                    }
                    let key = labels.into_iter().collect::<Vec<_>>();
                    merge_metric(desc.kind, by_labels.entry(key).or_default(), metric);
                }
            }
            if desc.per_tenant() || is_snapshot_gauge {
                for (labels, aggregate) in by_labels {
                    if should_skip_zero(desc.name) && aggregate.is_zero() {
                        continue;
                    }
                    grouped.insert(labels, aggregate);
                }
            } else {
                for (labels, aggregate) in by_labels {
                    merge_aggregate(grouped.entry(labels).or_default(), &aggregate);
                }
            }
        }

        if grouped.is_empty() && !saw_source {
            return Vec::new();
        }
        if grouped.is_empty() && saw_source {
            grouped.insert(Vec::new(), Aggregate::default());
        }
        vec![metric_family(desc, grouped)]
    }

    fn collect_config_hash(&self, desc: &MetricDesc) -> Vec<proto::MetricFamily> {
        let mut grouped = BTreeMap::new();
        for (user, families) in self.tenant_metrics(desc.source(), false) {
            let mut max_value = f64::NEG_INFINITY;
            let mut found = false;
            for family in families {
                for metric in family.get_metric() {
                    found = true;
                    max_value = max_value.max(metric.get_gauge().get_value());
                }
            }
            if found {
                grouped.insert(
                    vec![("user".to_string(), user)],
                    Aggregate {
                        value: max_value,
                        ..Aggregate::default()
                    },
                );
            }
        }
        if grouped.is_empty() {
            Vec::new()
        } else {
            vec![metric_family(desc, grouped)]
        }
    }
}

fn should_skip_zero(name: &str) -> bool {
    const SKIPPED: &[&str] = &[
        ALERTS_RECEIVED.name,
        ALERTS_INVALID.name,
        NUM_NOTIFICATIONS.name,
        NUM_FAILED_NOTIFICATIONS.name,
        NUM_NOTIFICATION_REQUESTS_TOTAL.name,
        NUM_NOTIFICATION_REQUESTS_FAILED_TOTAL.name,
        NUM_NOTIFICATION_SUPPRESSED_TOTAL.name,
        MARKER_ALERTS.name,
        SILENCES.name,
        PARTIAL_MERGES.name,
        PARTIAL_MERGES_FAILED.name,
        REPLICATION_TOTAL.name,
        REPLICATION_FAILED.name,
        NOTIFICATION_RATE_LIMITED.name,
    ];
    SKIPPED.contains(&name)
}

fn merge_aggregate(dst: &mut Aggregate, src: &Aggregate) {
    dst.value += src.value;
    dst.count += src.count;
    for (bucket, (sum, count)) in &src.buckets {
        let entry = dst.buckets.entry(*bucket).or_default();
        entry.0 += sum;
        entry.1 += count;
    }
}

fn merge_metric(kind: MetricKind, dst: &mut Aggregate, metric: &proto::Metric) {
    match kind {
        MetricKind::Counter => dst.value += metric.get_counter().get_value(),
        MetricKind::Gauge => dst.value += metric.get_gauge().get_value(),
        MetricKind::Summary => {
            dst.value += metric.get_summary().get_sample_sum();
            dst.count += metric.get_summary().get_sample_count();
        }
        MetricKind::Histogram => {
            let histogram = metric.get_histogram();
            dst.value += histogram.get_sample_sum();
            dst.count += histogram.get_sample_count();
            for bucket in histogram.get_bucket() {
                let entry = dst
                    .buckets
                    .entry(bucket.get_upper_bound().to_bits())
                    .or_default();
                entry.0 = bucket.get_upper_bound();
                entry.1 += bucket.get_cumulative_count();
            }
        }
    }
}

impl Aggregate {
    fn is_zero(&self) -> bool {
        self.value == 0.0 && self.count == 0 && self.buckets.values().all(|(_, count)| *count == 0)
    }
}

fn metric_family(
    desc: &MetricDesc,
    grouped: BTreeMap<Vec<(String, String)>, Aggregate>,
) -> proto::MetricFamily {
    let mut metrics = Vec::new();
    for (labels, aggregate) in grouped {
        let mut metric = proto::Metric::default();
        let pairs = labels
            .into_iter()
            .map(|(name, value)| {
                let mut pair = proto::LabelPair::default();
                pair.set_name(name);
                pair.set_value(value);
                pair
            })
            .collect::<Vec<_>>();
        metric.set_label(pairs.into());
        match desc.kind {
            MetricKind::Counter => {
                let mut counter = proto::Counter::default();
                counter.set_value(aggregate.value);
                metric.set_counter(counter);
            }
            MetricKind::Gauge => {
                let mut gauge = proto::Gauge::default();
                gauge.set_value(aggregate.value);
                metric.set_gauge(gauge);
            }
            MetricKind::Summary => {
                let mut summary = proto::Summary::default();
                summary.set_sample_sum(aggregate.value);
                summary.set_sample_count(aggregate.count);
                metric.set_summary(summary);
            }
            MetricKind::Histogram => {
                let mut histogram = proto::Histogram::default();
                histogram.set_sample_sum(aggregate.value);
                histogram.set_sample_count(aggregate.count);
                let buckets = aggregate
                    .buckets
                    .into_values()
                    .map(|(bound, count)| {
                        let mut bucket = proto::Bucket::default();
                        bucket.set_upper_bound(bound);
                        bucket.set_cumulative_count(count);
                        bucket
                    })
                    .collect::<Vec<_>>();
                histogram.set_bucket(buckets.into());
                metric.set_histogram(histogram);
            }
        }
        metrics.push(metric);
    }
    let mut family = proto::MetricFamily::default();
    family.set_name(desc.name.to_string());
    family.set_help(desc.help.to_string());
    family.set_field_type(match desc.kind {
        MetricKind::Counter => proto::MetricType::COUNTER,
        MetricKind::Gauge => proto::MetricType::GAUGE,
        MetricKind::Summary => proto::MetricType::SUMMARY,
        MetricKind::Histogram => proto::MetricType::HISTOGRAM,
    });
    family.set_metric(metrics.into());
    family
}

impl Default for AlertmanagerMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Collector for AlertmanagerMetrics {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<proto::MetricFamily> {
        ALL_DESCS
            .iter()
            .flat_map(|desc| self.collect_desc(desc))
            .collect()
    }
}

pub fn gather_and_compare(registry: &Registry, expected: &str) -> Result<(), String> {
    let gathered = registry.gather();
    let mut encoded = String::new();
    TextEncoder::new()
        .encode_utf8(&gathered, &mut encoded)
        .map_err(|e| e.to_string())?;
    if encoded.trim() == expected.trim() {
        Ok(())
    } else {
        Err(format!(
            "metric output mismatch\n--- expected ---\n{expected}\n--- actual ---\n{encoded}"
        ))
    }
}

#[cfg(test)]
mod tests;

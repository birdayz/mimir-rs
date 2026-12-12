#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::Arc;

use mimir_common::logging::{LogLevel, Logger};
use mimir_config::limits::LimitsConfig;
use mimir_overrides_exporter::{OverridesExporter, TenantLimits};
use prometheus::core::Collector;
use prometheus::{Registry, TextEncoder};

pub struct NopLogger;

impl Logger for NopLogger {
    fn log(&self, _level: LogLevel, _kvs: &[(&str, &str)]) {}
}

pub fn nop_logger() -> Arc<dyn Logger> {
    Arc::new(NopLogger)
}

pub fn collect_families(collector: &OverridesExporter) -> Vec<prometheus::proto::MetricFamily> {
    let registry = Registry::new();
    registry
        .register(Box::new(collector.clone()))
        .expect("register collector");
    registry.gather()
}

// Go testutil.CollectAndCount.
pub fn collect_and_count(collector: &OverridesExporter, metric_name: &str) -> usize {
    collect_families(collector)
        .iter()
        .find(|mf| mf.get_name() == metric_name)
        .map(|mf| mf.get_metric().len())
        .unwrap_or(0)
}

// Go testutil.CollectAndCompare.
pub fn collect_and_compare(
    collector: &OverridesExporter,
    expected: &str,
    metric_names: &[&str],
) -> Result<(), String> {
    let families = collect_families(collector);
    let mut buf = String::new();
    let encoder = TextEncoder::new();
    for family in &families {
        if metric_names.is_empty() || metric_names.contains(&family.get_name()) {
            encoder
                .encode_utf8(std::slice::from_ref(family), &mut buf)
                .map_err(|e| e.to_string())?;
        }
    }
    let expected = normalize(expected);
    let actual = normalize(&buf);
    if expected == actual {
        Ok(())
    } else {
        Err(format!(
            "metric output mismatch
--- expected ---
{expected}
--- actual ---
{actual}
"
        ))
    }
}

fn normalize(s: &str) -> String {
    let mut headers = Vec::new();
    let mut samples = Vec::new();
    for line in s.lines().map(str::trim_end).filter(|line| !line.is_empty()) {
        if line.starts_with('#') {
            headers.push(line.to_string());
        } else {
            samples.push(line.to_string());
        }
    }
    samples.sort();
    headers.extend(samples);
    headers.join(
        "
",
    ) + "
"
}

pub fn limits_map(entries: Vec<(&str, LimitsConfig)>) -> HashMap<String, Arc<LimitsConfig>> {
    entries
        .into_iter()
        .map(|(tenant, limits)| (tenant.to_string(), Arc::new(limits)))
        .collect()
}

pub struct MockTenantLimits(pub HashMap<String, Arc<LimitsConfig>>);

impl TenantLimits for MockTenantLimits {
    fn by_user_id(&self, user_id: &str) -> Option<Arc<LimitsConfig>> {
        self.0.get(user_id).cloned()
    }

    fn all_by_user_id(&self) -> HashMap<String, Arc<LimitsConfig>> {
        self.0.clone()
    }
}

pub fn make_tenant_limits(entries: Vec<(&str, LimitsConfig)>) -> Arc<dyn TenantLimits> {
    Arc::new(MockTenantLimits(limits_map(entries)))
}

#[allow(dead_code)]
pub fn assert_collector_send_sync(_c: &dyn Collector) {}

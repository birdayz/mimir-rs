//! Per-tenant peak queue depth collector.
//!
//! Ported from github.com/grafana/mimir/pkg/queue/max_queue_length.go

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use prometheus::core::{Collector, Desc};
use prometheus::proto;

#[derive(Debug, Clone, Copy, Default)]
struct TenantQueueDepth {
    current: usize,
    max: usize,
}

#[derive(Debug, Clone)]
pub struct MaxQueueLengthGauge {
    desc: Desc,
    tenants: Arc<Mutex<HashMap<String, TenantQueueDepth>>>,
}

impl MaxQueueLengthGauge {
    pub fn new(
        name: impl Into<String>,
        help: impl Into<String>,
        const_labels: HashMap<String, String>,
    ) -> Self {
        let desc = Desc::new(
            name.into(),
            help.into(),
            vec!["user".to_string()],
            const_labels,
        )
        .unwrap_or_else(|_| unreachable!("valid max queue length metric descriptor"));
        Self {
            desc,
            tenants: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn inc(&self, tenant_id: &str) {
        let mut tenants = self.tenants.lock();
        let depth = tenants.entry(tenant_id.to_string()).or_default();
        depth.current += 1;
        if depth.current > depth.max {
            depth.max = depth.current;
        }
    }

    pub fn dec(&self, tenant_id: &str) {
        let mut tenants = self.tenants.lock();
        if let Some(depth) = tenants.get_mut(tenant_id) {
            depth.current = depth.current.saturating_sub(1);
        }
    }

    pub fn delete_tenant(&self, tenant_id: &str) {
        self.tenants.lock().remove(tenant_id);
    }

    pub fn peaks(&self) -> Vec<(String, usize)> {
        let mut tenants = self.tenants.lock();
        let mut peaks = Vec::with_capacity(tenants.len());
        for (tenant_id, depth) in tenants.iter_mut() {
            peaks.push((tenant_id.clone(), depth.max));
            depth.max = depth.current;
        }
        peaks
    }
}

impl Collector for MaxQueueLengthGauge {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<proto::MetricFamily> {
        let mut family = proto::MetricFamily::new();
        family.set_name(self.desc.fq_name.clone());
        family.set_help(self.desc.help.clone());
        family.set_field_type(proto::MetricType::GAUGE);
        for (tenant_id, peak) in self.peaks() {
            let mut label = proto::LabelPair::new();
            label.set_name("user".to_string());
            label.set_value(tenant_id);
            let mut gauge = proto::Gauge::new();
            gauge.set_value(peak as f64);
            let mut metric = proto::Metric::new();
            metric.set_label(vec![label].into());
            metric.set_gauge(gauge);
            family.mut_metric().push(metric);
        }
        vec![family]
    }
}

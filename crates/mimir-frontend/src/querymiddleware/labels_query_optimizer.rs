//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/labels_query_optimizer.go.

use std::sync::Arc;

use mimir_promql::Parser;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

use super::codec::{Codec, CodecContext};
use super::limits::{all_true_per_tenant, Limits};
use super::request_metrics::QueryMiddlewareMetrics;
use super::roundtrip::{is_labels_query, tenant_ids, MiddlewareError, RoundTripper};

pub const LABELS_OPTIMIZER_QUERIES_TOTAL_HELP: &str =
    "Total number of label API requests processed by the optimizer when enabled.";
pub const LABELS_OPTIMIZER_REWRITTEN_HELP: &str =
    "Total number of label API requests that have been optimized.";
pub const LABELS_OPTIMIZER_FAILED_HELP: &str =
    "Total number of label API requests that failed to get optimized.";

pub struct LabelsOptimizerMetrics {
    pub total: std::sync::atomic::AtomicU64,
    pub rewritten: std::sync::atomic::AtomicU64,
    pub failed: std::sync::atomic::AtomicU64,
}

impl Default for LabelsOptimizerMetrics {
    fn default() -> Self {
        Self {
            total: 0.into(),
            rewritten: 0.into(),
            failed: 0.into(),
        }
    }
}

pub fn new_labels_query_optimizer(
    limits: Arc<dyn Limits>,
    next: Arc<dyn RoundTripper>,
    metrics: Arc<LabelsOptimizerMetrics>,
) -> LabelsQueryOptimizer {
    LabelsQueryOptimizer {
        limits,
        next,
        metrics: OptimizerCounters::Local(metrics),
        codec: Codec::default(),
    }
}

pub(crate) fn registered_labels_query_optimizer(
    codec: Codec,
    limits: Arc<dyn Limits>,
    next: Arc<dyn RoundTripper>,
    metrics: Arc<QueryMiddlewareMetrics>,
) -> LabelsQueryOptimizer {
    LabelsQueryOptimizer {
        codec,
        limits,
        next,
        metrics: OptimizerCounters::Registered(metrics),
    }
}

enum OptimizerCounters {
    Local(Arc<LabelsOptimizerMetrics>),
    Registered(Arc<QueryMiddlewareMetrics>),
}

pub struct LabelsQueryOptimizer {
    limits: Arc<dyn Limits>,
    next: Arc<dyn RoundTripper>,
    metrics: OptimizerCounters,
    codec: Codec,
}

impl LabelsQueryOptimizer {
    pub fn round_trip(
        &self,
        req: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        let ctx = super::tripperware::context_from_request(req);
        let Ok(tenants) = tenant_ids(&ctx) else {
            return Err(MiddlewareError::bad_data("no org id"));
        };
        if !all_true_per_tenant(&tenants, |tenant| {
            self.limits.labels_query_optimizer_enabled(tenant)
        }) {
            return self.next.round_trip(req);
        }
        if !is_labels_query(req.uri().path()) {
            return self.next.round_trip(req);
        }
        let Ok(parsed) = self.codec.decode_labels_series_query_request(req) else {
            return self.next.round_trip(req);
        };
        match &self.metrics {
            OptimizerCounters::Local(m) => {
                m.total.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            OptimizerCounters::Registered(m) => m.labels_optimizer_total.inc(),
        }
        let Ok((optimized, true)) =
            optimize_labels_request_matchers(parsed.get_label_matcher_sets())
        else {
            return self.next.round_trip(req);
        };
        let codec_ctx = CodecContext {
            read_consistency: ctx.read_consistency.clone(),
            read_consistency_max_delay: ctx.read_consistency_max_delay,
            user_id: Some(tenants.join("|")),
            ..Default::default()
        };
        let encoded = self.codec.encode_labels_series_query_request(
            &codec_ctx,
            &parsed.with_label_matcher_sets(optimized),
        );
        let Ok(mut encoded) = encoded else {
            match &self.metrics {
                OptimizerCounters::Local(m) => {
                    m.failed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                OptimizerCounters::Registered(m) => m.labels_optimizer_failed.inc(),
            }
            return self.next.round_trip(req);
        };
        *encoded.extensions_mut() = req.extensions().clone();
        for header in [
            crate::labelaccess::HTTP_HEADER_KEY,
            super::codec::READ_CONSISTENCY_MAX_DELAY_HEADER,
        ] {
            encoded.headers_mut().remove(header);
            for value in req.headers().get_all(header) {
                encoded.headers_mut().append(header, value.clone());
            }
        }
        if let Some(policies) = req.extensions().get::<crate::labelaccess::LabelPolicySet>() {
            crate::labelaccess::inject_label_matchers_http(encoded.headers_mut(), policies)
                .map_err(MiddlewareError::internal)?;
        }
        match &self.metrics {
            OptimizerCounters::Local(m) => {
                m.rewritten
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            OptimizerCounters::Registered(m) => m.labels_optimizer_rewritten.inc(),
        }
        self.next.round_trip(&encoded)
    }
}

pub fn optimize_labels_request_matchers(
    raw_matcher_sets: &[String],
) -> Result<(Vec<String>, bool), String> {
    let mut parsed = Vec::with_capacity(raw_matcher_sets.len());
    for raw in raw_matcher_sets {
        let (matchers, result) = mimir_promql::promqlext::new_promql_parser().parse_metric_selector(raw);
        result.map_err(|err| err.to_string())?;
        parsed.push(matchers.unwrap_or_default());
    }

    let mut optimized = false;
    let mut optimized_raw = Vec::with_capacity(raw_matcher_sets.len());
    for matchers in parsed {
        let mut kept = Vec::new();
        let mut has_non_empty = false;
        for matcher in matchers {
            if !matcher.matches_empty() {
                has_non_empty = true;
            }
            if matcher.match_type == MatchType::RegexMatch && matcher.value == ".*" {
                optimized = true;
                continue;
            }
            if matcher.name == "__name__"
                && matcher.match_type == MatchType::NotEqual
                && matcher.value.is_empty()
            {
                optimized = true;
                continue;
            }
            kept.push(matcher);
        }
        if !has_non_empty {
            return Ok((raw_matcher_sets.to_vec(), false));
        }
        if kept.is_empty() {
            return Ok((Vec::new(), true));
        }
        optimized_raw.push(label_matchers_to_string(&kept));
    }
    Ok((optimized_raw, optimized))
}

pub fn label_matchers_to_string(matchers: &[LabelMatcher]) -> String {
    let mut parts = Vec::with_capacity(matchers.len());
    for matcher in matchers {
        let name = if label_name_requires_quoting(&matcher.name) {
            format!("{:?}", matcher.name)
        } else {
            matcher.name.clone()
        };
        parts.push(format!(
            "{name}{}{}",
            matcher.match_type,
            quote_go_string(&matcher.value)
        ));
    }
    format!("{{{}}}", parts.join(","))
}

fn label_name_requires_quoting(name: &str) -> bool {
    if name.is_empty() {
        return true;
    }
    for (index, c) in name.chars().enumerate() {
        if !(c == '_' || c.is_ascii_alphabetic() || (index > 0 && c.is_ascii_digit())) {
            return true;
        }
    }
    false
}

fn quote_go_string(value: &str) -> String {
    let mut out = String::from("\"");
    for c in value.chars() {
        match c {
            '\"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('\"');
    out
}

//! Ported from github.com/grafana/mimir/pkg/querier/metadata_handler.go and
//! pkg/querier/tenantfederation/merge_metadata.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::response::Response;
use mimir_querier::distributor_queryable::{
    Distributor as QuerierDistributor, MetricsMetadataRequest, ScrapeMetadata,
};

use super::json::{self, Escape};
use super::{response, ApiRequest};
use crate::targets_querier::{DistributorAdapter, QuerierModule};

/// util.WriteJSONResponse after w.WriteHeader(400): the Content-Type header is set too late, so
/// net/http sniffs the body as text/plain.
fn metadata_error(message: &str) -> Response {
    let mut body = String::from("{\"status\":\"error\",\"error\":");
    json::write_string(&mut body, message, Escape::Std);
    body.push('}');
    response(400, Some("text/plain; charset=utf-8"), body)
}

fn parse_i32(raw: &str) -> Option<i32> {
    super::form::go_atoi(raw).ok().and_then(|v| i32::try_from(v).ok())
}

struct TenantSupplier<'a> {
    module: &'a QuerierModule,
    request: &'a MetricsMetadataRequest,
    propagation: &'a mimir_common::propagation::Context,
}

impl mimir_querier::tenantfederation::merge_metadata::MetadataSupplier for TenantSupplier<'_> {
    fn metrics_metadata(&self, tenant_id: &str) -> Result<Vec<ScrapeMetadata>, String> {
        match self.module.distributor.as_ref() {
            Some(distributor) => {
                let ctx = mimir_storage::lazyquery::Context {
                    tenant_id: Some(tenant_id.to_string()),
                    propagation: self.propagation.clone(),
                };
                DistributorAdapter::for_module(
                    self.module,
                    Arc::clone(distributor),
                    tenant_id.to_string(),
                )
                .metrics_metadata(&ctx, self.request)
                    .map_err(|e| e.to_string())
            }
            None => Ok(Vec::new()),
        }
    }
}

pub(crate) fn handle_metadata(module: &Arc<QuerierModule>, tenant: &str, request: &ApiRequest) -> Response {
    let form = &request.form;
    let mut limit = -1;
    let raw = form.get("limit");
    if !raw.is_empty() {
        match parse_i32(raw) {
            Some(parsed) => limit = parsed,
            None => return metadata_error("limit must be a number"),
        }
    }
    let mut limit_per_metric = -1;
    let raw = form.get("limit_per_metric");
    if !raw.is_empty() {
        match parse_i32(raw) {
            Some(parsed) => limit_per_metric = parsed,
            None => return metadata_error("limit_per_metric must be a number"),
        }
    }
    let req = MetricsMetadataRequest {
        metric: form.get("metric").to_string(),
        limit,
        limit_per_metric,
        metric_names: Vec::new(),
    };
    let supplier = TenantSupplier {
        module,
        request: &req,
        propagation: &request.propagation,
    };
    let tenant_ids: Vec<String> = tenant.split('|').map(str::to_string).collect();
    let items = match mimir_querier::tenantfederation::merge_metadata::merge_metadata_suppliers(&supplier, &tenant_ids) {
        Ok(items) => items,
        Err(err) => return metadata_error(&err),
    };
    let mut metrics: BTreeMap<String, Vec<ScrapeMetadata>> = BTreeMap::new();
    for item in items {
        let present = metrics.contains_key(&item.metric_family);
        if present {
            let entries = metrics.get(&item.metric_family).map(Vec::len).unwrap_or(0);
            if limit_per_metric > 0 && entries >= limit_per_metric as usize {
                continue;
            }
        } else if limit >= 0 && metrics.len() >= limit as usize {
            break;
        }
        metrics.entry(item.metric_family.clone()).or_default().push(item);
    }
    let mut body = String::from("{\"status\":\"success\",\"data\":{");
    for (idx, (family, entries)) in metrics.iter().enumerate() {
        if idx > 0 {
            body.push(',');
        }
        json::write_string(&mut body, family, Escape::Std);
        body.push_str(":[");
        for (i, entry) in entries.iter().enumerate() {
            if i > 0 {
                body.push(',');
            }
            body.push_str("{\"type\":");
            json::write_string(&mut body, &entry.metric_type, Escape::Std);
            body.push_str(",\"help\":");
            json::write_string(&mut body, &entry.help, Escape::Std);
            body.push_str(",\"unit\":");
            json::write_string(&mut body, &entry.unit, Escape::Std);
            body.push('}');
        }
        body.push(']');
    }
    body.push_str("}}");
    response(200, Some("application/json"), body)
}

//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertspb/alerts.proto and compat.go

#![allow(
    unused_imports,
    non_camel_case_types,
    non_snake_case,
    clippy::derive_partial_eq_without_eq,
    clippy::large_enum_variant,
    clippy::upper_case_acronyms
)]

use prost::Message as _;

#[derive(Clone, PartialEq, prost::Message)]
pub struct AlertConfigDesc {
    #[prost(string, tag = "1")]
    pub user: String,
    #[prost(string, tag = "2")]
    pub raw_config: String,
    #[prost(message, repeated, tag = "3")]
    pub templates: Vec<crate::alertspb::TemplateDesc>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct TemplateDesc {
    #[prost(string, tag = "1")]
    pub filename: String,
    #[prost(string, tag = "2")]
    pub body: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct FullStateDesc {
    #[prost(message, optional, tag = "1")]
    pub state: Option<crate::alertmanagerpb::clusterpb::FullState>,
}

/// Sentinel error mirroring `ErrNotFound` in `alertspb/compat.go`.
pub const ERR_NOT_FOUND: &str = "alertmanager storage object not found";

/// Ported from `ToProto` in `alertspb/compat.go`.
pub fn to_proto(
    cfg: &str,
    templates: &std::collections::HashMap<String, String>,
    user: &str,
) -> AlertConfigDesc {
    let mut template_descs: Vec<TemplateDesc> = templates
        .iter()
        .map(|(filename, body)| TemplateDesc {
            filename: filename.clone(),
            body: body.clone(),
        })
        .collect();
    template_descs.sort_by(|a, b| a.filename.cmp(&b.filename));
    AlertConfigDesc {
        user: user.to_string(),
        raw_config: cfg.to_string(),
        templates: template_descs,
    }
}

/// Ported from `ParseTemplates` in `alertspb/compat.go`.
pub fn parse_templates(cfg: &AlertConfigDesc) -> std::collections::HashMap<String, String> {
    let mut templates = std::collections::HashMap::with_capacity(cfg.templates.len());
    for template in &cfg.templates {
        templates.insert(template.filename.clone(), template.body.clone());
    }
    templates
}

//! Alertmanager config/state envelope protobuf types.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertspb/alerts.proto
//! and github.com/grafana/mimir/pkg/alertmanager/alertspb/compat.go

use std::collections::BTreeMap;

use prost::Message;

use crate::clusterpb::FullState;

pub const ERR_NOT_FOUND: &str = "alertmanager storage object not found";

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct NotFound;

impl std::fmt::Display for NotFound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(ERR_NOT_FOUND)
    }
}
impl std::error::Error for NotFound {}

#[derive(Clone, PartialEq, Message)]
pub struct TemplateDesc {
    #[prost(string, tag = "1")]
    pub filename: String,
    #[prost(string, tag = "2")]
    pub body: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct AlertConfigDesc {
    #[prost(string, tag = "1")]
    pub user: String,
    #[prost(string, tag = "2")]
    pub raw_config: String,
    #[prost(message, repeated, tag = "3")]
    pub templates: Vec<TemplateDesc>,
}

#[derive(Clone, PartialEq, Message)]
pub struct FullStateDesc {
    #[prost(message, optional, tag = "1")]
    pub state: Option<FullState>,
}

pub fn to_proto(cfg: &str, templates: &BTreeMap<String, String>, user: &str) -> AlertConfigDesc {
    AlertConfigDesc {
        user: user.to_string(),
        raw_config: cfg.to_string(),
        templates: templates
            .iter()
            .map(|(filename, body)| TemplateDesc {
                filename: filename.clone(),
                body: body.clone(),
            })
            .collect(),
    }
}

pub fn parse_templates(cfg: &AlertConfigDesc) -> BTreeMap<String, String> {
    cfg.templates
        .iter()
        .map(|t| (t.filename.clone(), t.body.clone()))
        .collect()
}

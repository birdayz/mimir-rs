//! Ported from github.com/grafana/mimir/pkg/util/version/info.go and info_handler.go.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

pub static VERSION: &str = env!("CARGO_PKG_VERSION");
pub static REVISION: &str = "unknown";
pub static BRANCH: &str = "unknown";
pub static GO_VERSION: &str = "unknown";

pub fn platform() -> String {
    format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH)
}

pub fn print(program: &str) -> String {
    format!(
        "{program}, version {VERSION} (branch: {BRANCH}, revision: {REVISION})
  go version:       {GO_VERSION}
  platform:         {}",
        platform()
    )
}

pub fn info() -> String {
    format!("(version={VERSION}, branch={BRANCH}, revision={REVISION})")
}

pub fn user_agent() -> String {
    format!("mimir/{VERSION}")
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BuildInfoResponse {
    pub status: String,
    #[serde(rename = "data")]
    pub build_info: BuildInfo,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BuildInfo {
    pub application: String,
    pub version: String,
    pub revision: String,
    pub branch: String,
    #[serde(rename = "goVersion")]
    pub go_version: String,
    pub features: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct BuildInfoFeatures {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub ruler_config_api: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub alertmanager_config_api: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub query_sharding: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub federated_rules: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub ingest_storage: String,
}

pub fn build_info_response(application: &str, features: serde_json::Value) -> BuildInfoResponse {
    BuildInfoResponse {
        status: "success".to_string(),
        build_info: BuildInfo {
            application: application.to_string(),
            version: VERSION.to_string(),
            revision: REVISION.to_string(),
            branch: BRANCH.to_string(),
            go_version: GO_VERSION.to_string(),
            features,
        },
    }
}

pub fn build_info_json(application: &str, features: serde_json::Value) -> String {
    serde_json::to_string(&build_info_response(application, features)).unwrap_or_default()
}

pub fn build_info_handler(
    application: &str,
    features: serde_json::Value,
) -> Arc<dyn Fn() -> String + Send + Sync> {
    let body = build_info_json(application, features);
    Arc::new(move || body.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Upstream: pkg/util/version/info_handler_test.go::TestBuildInfoHandler
    #[test]
    fn test_build_info_handler() {
        let application = "name";
        let features = serde_json::json!({"feature_1": "true", "feature_2": "false"});
        let handler = build_info_handler(application, features.clone());
        let body: BuildInfoResponse = serde_json::from_str(&handler()).unwrap();
        assert_eq!(
            BuildInfoResponse {
                status: "success".to_string(),
                build_info: BuildInfo {
                    application: application.to_string(),
                    version: VERSION.to_string(),
                    revision: REVISION.to_string(),
                    branch: BRANCH.to_string(),
                    go_version: GO_VERSION.to_string(),
                    features,
                },
            },
            body
        );
    }
}

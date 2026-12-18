//! Multitenant Alertmanager configuration API.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/api.go

pub mod v2;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::alertspb::AlertConfigDesc;
use crate::alertstore::AlertStore;
use crate::config::{Config, HttpConfig, OAuth2, SnsConfig, TlsConfig};

pub const ERR_MARSHALLING_YAML: &str = "error marshalling YAML Alertmanager config";
pub const ERR_VALIDATING_CONFIG: &str = "error validating Alertmanager config";
pub const ERR_READING_CONFIGURATION: &str = "unable to read the Alertmanager config";
pub const ERR_STORING_CONFIGURATION: &str = "unable to store the Alertmanager config";
pub const ERR_DELETING_CONFIGURATION: &str = "unable to delete the Alertmanager config";
pub const ERR_NO_ORG_ID: &str = "unable to determine the OrgID";
pub const ERR_LIST_ALL_USER: &str = "unable to list the Alertmanager users";
pub const ERR_CONFIGURATION_TOO_BIG: &str =
    "Alertmanager configuration is too big, limit: %d bytes";
pub const ERR_TOO_MANY_TEMPLATES: &str = "too many templates in the configuration: %d (limit: %d)";
pub const ERR_TEMPLATE_TOO_BIG: &str = "template %s is too big: %d bytes (limit: %d bytes)";
pub const FETCH_CONCURRENCY: usize = 16;

pub const ERR_FILE_NOT_ALLOWED: &str = "settings that load files are not allowed";
pub const ERR_HTTP_HEADER_FILE_NOT_ALLOWED: &str = "setting http_headers.*.files is not allowed";
pub const ERR_PROXY_URL_NOT_ALLOWED: &str = "setting proxy_url is not allowed";
pub const ERR_PROXY_FROM_ENVIRONMENT_URL_NOT_ALLOWED: &str =
    "setting proxy_from_environment is not allowed";
pub const ERR_SNS_USE_AWS_HTTP_CLIENT_NOT_ALLOWED: &str =
    "setting use_aws_http_client is not allowed";
pub const ERR_TLS_CONFIG_NOT_ALLOWED: &str = "setting TLS ca, cert, or key is not allowed";
pub const ERR_SNS_CREDENTIALS_REQUIRED: &str =
    "explicit SNS credentials (access key and secret key) are required";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserConfig {
    #[serde(default)]
    pub template_files: BTreeMap<String, String>,
    #[serde(default)]
    pub alertmanager_config: String,
}

impl UserConfig {
    pub fn from_desc(desc: &AlertConfigDesc) -> Self {
        Self {
            template_files: crate::alertspb::parse_templates(desc),
            alertmanager_config: desc.raw_config.clone(),
        }
    }

    pub fn to_desc(&self, user: &str) -> AlertConfigDesc {
        crate::alertspb::to_proto(&self.alertmanager_config, &self.template_files, user)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl ApiResponse {
    /// Go `http.Error`: `text/plain; charset=utf-8` + `nosniff`.
    pub fn text(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            headers: BTreeMap::from([
                ("Content-Type".into(), "text/plain; charset=utf-8".into()),
                ("X-Content-Type-Options".into(), "nosniff".into()),
            ]),
            body: format!("{}\n", body.into()).into_bytes(),
        }
    }

    pub fn empty(status: u16) -> Self {
        Self {
            status,
            headers: BTreeMap::new(),
            body: Vec::new(),
        }
    }

    pub fn yaml(status: u16, body: Vec<u8>) -> Self {
        Self {
            status,
            headers: BTreeMap::from([("Content-Type".into(), "application/yaml".into())]),
            body,
        }
    }
}

pub trait ConfigLimits: Send + Sync {
    fn alertmanager_max_config_size(&self, user: &str) -> usize;
    fn alertmanager_max_templates_count(&self, user: &str) -> usize;
    fn alertmanager_max_template_size(&self, user: &str) -> usize;
    fn alertmanager_receivers_block_cidr_networks(&self, _user: &str) -> Vec<String> {
        Vec::new()
    }
    fn alertmanager_receivers_block_private_addresses(&self, _user: &str) -> bool {
        false
    }
    fn alertmanager_max_alerts_count(&self, _user: &str) -> i32 {
        0
    }
    fn alertmanager_max_alerts_size_bytes(&self, _user: &str) -> i64 {
        0
    }
    fn alertmanager_max_silences_count(&self, _user: &str) -> i32 {
        0
    }
    fn alertmanager_max_silence_size_bytes(&self, _user: &str) -> i32 {
        0
    }
    fn alertmanager_max_dispatcher_aggregation_groups(&self, _user: &str) -> i32 {
        0
    }
    /// Go `Overrides.NotificationRateLimit`: `f64::INFINITY` means unlimited.
    fn notification_rate_limit(&self, _user: &str, _integration: &str) -> f64 {
        f64::INFINITY
    }
    /// Go `Overrides.NotificationBurstSize`.
    fn notification_burst_size(&self, _user: &str, _integration: &str) -> i32 {
        i32::MAX
    }
}

fn clamp_i32(v: i64) -> i32 {
    v.clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32
}

fn normalized_notification_rate_limit(l: &mimir_config::LimitsConfig, integration: &str) -> f64 {
    let v = l
        .alertmanager_notification_rate_limit_per_integration
        .get(integration)
        .copied()
        .unwrap_or(l.alertmanager_notification_rate_limit);
    if v == 0.0 || v == f64::INFINITY {
        f64::INFINITY
    } else if v < 0.0 {
        0.0
    } else {
        v
    }
}

fn notification_burst(limit: f64) -> i32 {
    if limit == 0.0 {
        0
    } else if limit >= f64::from(i32::MAX) {
        i32::MAX
    } else if limit < 1.0 {
        1
    } else {
        limit as i32
    }
}

impl ConfigLimits for () {
    fn alertmanager_max_config_size(&self, _user: &str) -> usize {
        0
    }
    fn alertmanager_max_templates_count(&self, _user: &str) -> usize {
        0
    }
    fn alertmanager_max_template_size(&self, _user: &str) -> usize {
        0
    }
}

impl ConfigLimits for mimir_config::LimitsConfig {
    fn alertmanager_max_config_size(&self, _user: &str) -> usize {
        self.alertmanager_max_config_size_bytes.max(0) as usize
    }

    fn alertmanager_max_templates_count(&self, _user: &str) -> usize {
        self.alertmanager_max_templates_count.max(0) as usize
    }

    fn alertmanager_max_template_size(&self, _user: &str) -> usize {
        self.alertmanager_max_template_size_bytes.max(0) as usize
    }

    fn alertmanager_receivers_block_cidr_networks(&self, _user: &str) -> Vec<String> {
        self.alertmanager_receivers_firewall_block_cidr_networks
            .0
            .clone()
    }

    fn alertmanager_receivers_block_private_addresses(&self, _user: &str) -> bool {
        self.alertmanager_receivers_firewall_block_private_addresses
    }

    fn alertmanager_max_alerts_count(&self, _user: &str) -> i32 {
        self.alertmanager_max_alerts_count as i32
    }

    fn alertmanager_max_alerts_size_bytes(&self, _user: &str) -> i64 {
        self.alertmanager_max_alerts_size_bytes
    }

    fn alertmanager_max_silences_count(&self, _user: &str) -> i32 {
        clamp_i32(self.alertmanager_max_silences_count)
    }

    fn alertmanager_max_silence_size_bytes(&self, _user: &str) -> i32 {
        clamp_i32(self.alertmanager_max_silence_size_bytes)
    }

    fn alertmanager_max_dispatcher_aggregation_groups(&self, _user: &str) -> i32 {
        clamp_i32(self.alertmanager_max_dispatcher_aggregation_groups)
    }

    fn notification_rate_limit(&self, _user: &str, integration: &str) -> f64 {
        normalized_notification_rate_limit(self, integration)
    }

    fn notification_burst_size(&self, _user: &str, integration: &str) -> i32 {
        notification_burst(normalized_notification_rate_limit(self, integration))
    }
}

impl ConfigLimits for mimir_config::Overrides {
    fn alertmanager_max_config_size(&self, user: &str) -> usize {
        self.for_tenant(user)
            .alertmanager_max_config_size_bytes
            .max(0) as usize
    }

    fn alertmanager_max_templates_count(&self, user: &str) -> usize {
        self.for_tenant(user)
            .alertmanager_max_templates_count
            .max(0) as usize
    }

    fn alertmanager_max_template_size(&self, user: &str) -> usize {
        self.for_tenant(user)
            .alertmanager_max_template_size_bytes
            .max(0) as usize
    }

    fn alertmanager_receivers_block_cidr_networks(&self, user: &str) -> Vec<String> {
        self.for_tenant(user)
            .alertmanager_receivers_firewall_block_cidr_networks
            .0
            .clone()
    }

    fn alertmanager_receivers_block_private_addresses(&self, user: &str) -> bool {
        self.for_tenant(user)
            .alertmanager_receivers_firewall_block_private_addresses
    }

    fn alertmanager_max_alerts_count(&self, user: &str) -> i32 {
        self.for_tenant(user).alertmanager_max_alerts_count as i32
    }

    fn alertmanager_max_alerts_size_bytes(&self, user: &str) -> i64 {
        self.for_tenant(user).alertmanager_max_alerts_size_bytes
    }

    fn alertmanager_max_silences_count(&self, user: &str) -> i32 {
        clamp_i32(self.for_tenant(user).alertmanager_max_silences_count)
    }

    fn alertmanager_max_silence_size_bytes(&self, user: &str) -> i32 {
        clamp_i32(self.for_tenant(user).alertmanager_max_silence_size_bytes)
    }

    fn alertmanager_max_dispatcher_aggregation_groups(&self, user: &str) -> i32 {
        clamp_i32(
            self.for_tenant(user)
                .alertmanager_max_dispatcher_aggregation_groups,
        )
    }

    fn notification_rate_limit(&self, user: &str, integration: &str) -> f64 {
        normalized_notification_rate_limit(&self.for_tenant(user), integration)
    }

    fn notification_burst_size(&self, user: &str, integration: &str) -> i32 {
        notification_burst(normalized_notification_rate_limit(
            &self.for_tenant(user),
            integration,
        ))
    }
}

pub trait AlertmanagerApiConfig {
    fn utf8_migration_logging(&self) -> bool;
    fn require_explicit_sns_receiver_credentials(&self) -> bool;
}

impl AlertmanagerApiConfig for () {
    fn utf8_migration_logging(&self) -> bool {
        false
    }
    fn require_explicit_sns_receiver_credentials(&self) -> bool {
        false
    }
}

fn marshal_user_config(user: Option<&str>, cfg: &UserConfig) -> Result<String, String> {
    use serde_yaml::{Mapping, Value};
    let mut files = Mapping::new();
    for (name, body) in &cfg.template_files {
        files.insert(Value::String(name.clone()), Value::String(body.clone()));
    }
    mimir_config::yaml_v3_emit::sort_mapping_like_go(&mut files)?;
    let mut fields = Mapping::new();
    fields.insert(
        Value::String("template_files".into()),
        Value::Mapping(files),
    );
    fields.insert(
        Value::String("alertmanager_config".into()),
        Value::String(cfg.alertmanager_config.clone()),
    );
    let value = match user {
        Some(user) => {
            let mut outer = Mapping::new();
            outer.insert(Value::String(user.to_string()), Value::Mapping(fields));
            Value::Mapping(outer)
        }
        None => Value::Mapping(fields),
    };
    mimir_config::yaml_v3_emit::marshal_struct(&value)
}

/// Go `tenant.TenantID` + `http.Error`: handler-level rejection of a
/// request that reached it without an authenticated tenant in context.
pub fn missing_tenant_response() -> ApiResponse {
    ApiResponse::text(401, format!("{ERR_NO_ORG_ID}: no org id"))
}

pub async fn get_user_config(store: &dyn AlertStore, user: Option<&str>) -> ApiResponse {
    let Some(user) = user else {
        return missing_tenant_response();
    };
    match store.get_alert_config(user).await {
        Ok(cfg) => match marshal_user_config(None, &UserConfig::from_desc(&cfg)) {
            Ok(body) => ApiResponse::yaml(200, body.into_bytes()),
            Err(e) => ApiResponse::text(500, format!("{ERR_MARSHALLING_YAML}: {e}")),
        },
        Err(e) if crate::alertstore::is_not_found(&e) => ApiResponse::text(404, e.to_string()),
        Err(e) => ApiResponse::text(500, e.to_string()),
    }
}

pub async fn set_user_config(
    store: &dyn AlertStore,
    user: Option<&str>,
    payload: &[u8],
    limits: &dyn ConfigLimits,
    alertmanager_config: &dyn AlertmanagerApiConfig,
) -> ApiResponse {
    let Some(user) = user else {
        return missing_tenant_response();
    };
    let max_config_size = limits.alertmanager_max_config_size(user);
    if max_config_size > 0 && payload.len() > max_config_size {
        return ApiResponse::text(
            400,
            ERR_CONFIGURATION_TOO_BIG.replace("%d", &max_config_size.to_string()),
        );
    }

    let cfg: UserConfig = match serde_yaml::from_slice(payload) {
        Ok(cfg) => cfg,
        Err(e) => {
            return ApiResponse::text(400, format!("{ERR_MARSHALLING_YAML}: {e}"));
        }
    };
    let desc = cfg.to_desc(user);
    if let Err(e) = validate_user_config(&desc, limits, alertmanager_config) {
        return ApiResponse::text(400, format!("{ERR_VALIDATING_CONFIG}: {e}"));
    }
    match store.set_alert_config(&desc).await {
        Ok(()) => ApiResponse::empty(201),
        Err(e) => ApiResponse::text(500, format!("{ERR_STORING_CONFIGURATION}: {e}")),
    }
}

pub async fn delete_user_config(store: &dyn AlertStore, user: Option<&str>) -> ApiResponse {
    let Some(user) = user else {
        return missing_tenant_response();
    };
    match store.delete_alert_config(user).await {
        Ok(()) => ApiResponse::empty(200),
        Err(e) => ApiResponse::text(500, format!("{ERR_DELETING_CONFIGURATION}: {e}")),
    }
}

pub async fn list_all_configs(store: &dyn AlertStore) -> ApiResponse {
    let users = match store.list_all_users().await {
        Ok(users) => users,
        Err(e) => {
            return ApiResponse::text(500, format!("{ERR_LIST_ALL_USER}: {e}"));
        }
    };
    let mut out = Vec::new();
    for user in users {
        match store.get_alert_config(&user).await {
            Ok(cfg) => match marshal_user_config(Some(&user), &UserConfig::from_desc(&cfg)) {
                Ok(yaml) => out.extend(yaml.as_bytes()),
                Err(e) => {
                    return ApiResponse::text(500, format!("{ERR_MARSHALLING_YAML}: {e}"));
                }
            },
            Err(e) if crate::alertstore::is_not_found(&e) => {}
            Err(e) => return ApiResponse::text(500, e.to_string()),
        }
    }
    ApiResponse::yaml(200, out)
}

pub fn validate_user_config(
    cfg: &AlertConfigDesc,
    limits: &dyn ConfigLimits,
    alertmanager_config: &dyn AlertmanagerApiConfig,
) -> Result<(), String> {
    if cfg.raw_config.is_empty() {
        return Err(
            "configuration provided is empty, if you'd like to remove your configuration please use the delete configuration endpoint"
                .into(),
        );
    }
    let am_cfg = Config::load(&cfg.raw_config)?;
    validate_alertmanager_config(&am_cfg, alertmanager_config)?;

    for name in &am_cfg.templates {
        validate_template_filename(name)?;
    }
    let max_templates = limits.alertmanager_max_templates_count(&cfg.user);
    if max_templates > 0 && cfg.templates.len() > max_templates {
        return Err(ERR_TOO_MANY_TEMPLATES
            .replacen("%d", &cfg.templates.len().to_string(), 1)
            .replacen("%d", &max_templates.to_string(), 1));
    }
    let max_template_size = limits.alertmanager_max_template_size(&cfg.user);
    if max_template_size > 0 {
        for tmpl in &cfg.templates {
            if tmpl.body.len() > max_template_size {
                return Err(ERR_TEMPLATE_TOO_BIG
                    .replacen("%s", &tmpl.filename, 1)
                    .replacen("%d", &tmpl.body.len().to_string(), 1)
                    .replacen("%d", &max_template_size.to_string(), 1));
            }
        }
    }

    for tmpl in &cfg.templates {
        validate_template_filename(&tmpl.filename)?;
    }

    let temp_dir = make_temp_dir(&format!("validate-config-{}", cfg.user))?;
    for tmpl in &cfg.templates {
        let path = match safe_template_filepath(&temp_dir, &tmpl.filename) {
            Ok(path) => path,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&temp_dir);
                return Err(e);
            }
        };
        if store_template_file(&path, &tmpl.body).is_err() {
            let _ = std::fs::remove_dir_all(&temp_dir);
            return Err(format!("unable to store template file '{}'", tmpl.filename));
        }
    }
    let result = crate::alertmanager_template::load_templates(&cfg.templates);
    let _ = std::fs::remove_dir_all(&temp_dir);
    result.map(|_| ())
}

pub fn validate_alertmanager_config<T: Serialize + ?Sized>(
    cfg: &T,
    alertmanager_config: &dyn AlertmanagerApiConfig,
) -> Result<(), String> {
    let value = serde_yaml::to_value(cfg).map_err(|e| e.to_string())?;
    validate_config_value(&value, alertmanager_config, "")
}

fn validate_config_value(
    value: &serde_yaml::Value,
    alertmanager_config: &dyn AlertmanagerApiConfig,
    path: &str,
) -> Result<(), String> {
    match value {
        serde_yaml::Value::Mapping(map) => {
            for (key, value) in map {
                let Some(key) = key.as_str() else {
                    continue;
                };
                let child_path = if path.is_empty() {
                    key.to_string()
                } else {
                    format!("{path}.{key}")
                };
                match key {
                    "http_headers" => validate_http_headers_value(value)?,
                    "oauth2" => validate_oauth2_value(value)?,
                    "tls_config" => validate_tls_value(value)?,
                    "sns_configs" => validate_sns_configs_value(value, alertmanager_config)?,
                    _ => {}
                }
                if key.ends_with("_file") && !yaml_empty(value) {
                    return Err(ERR_FILE_NOT_ALLOWED.into());
                }
                if matches!(
                    key,
                    "http_headers" | "proxy_connect_header" | "endpoint_params" | "claims"
                ) {
                    continue;
                }
                if (key == "ca" || key == "cert" || key == "key")
                    && path.ends_with("tls_config")
                    && !yaml_empty(value)
                {
                    return Err(ERR_TLS_CONFIG_NOT_ALLOWED.into());
                }
                validate_config_value(value, alertmanager_config, &child_path)?;
            }
        }
        serde_yaml::Value::Sequence(values) => {
            for value in values {
                validate_config_value(value, alertmanager_config, path)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn yaml_empty(value: &serde_yaml::Value) -> bool {
    match value {
        serde_yaml::Value::Null => true,
        serde_yaml::Value::String(s) => s.is_empty(),
        serde_yaml::Value::Sequence(v) => v.is_empty(),
        serde_yaml::Value::Mapping(v) => v.is_empty(),
        _ => false,
    }
}

fn validate_http_headers_value(value: &serde_yaml::Value) -> Result<(), String> {
    let Some(headers) = value.as_mapping() else {
        return Ok(());
    };
    for (name, header) in headers {
        let _ = name;
        if let Some(header) = header.as_mapping() {
            if header
                .get(serde_yaml::Value::String("files".into()))
                .is_some_and(|files| !yaml_empty(files))
            {
                return Err(ERR_HTTP_HEADER_FILE_NOT_ALLOWED.into());
            }
        }
    }
    Ok(())
}

fn validate_oauth2_value(value: &serde_yaml::Value) -> Result<(), String> {
    let Some(oauth) = value.as_mapping() else {
        return Ok(());
    };
    if oauth
        .get(serde_yaml::Value::String("proxy_url".into()))
        .is_some_and(|v| !yaml_empty(v))
    {
        return Err(ERR_PROXY_URL_NOT_ALLOWED.into());
    }
    if oauth
        .get(serde_yaml::Value::String("proxy_from_environment".into()))
        .and_then(serde_yaml::Value::as_bool)
        .unwrap_or(false)
    {
        return Err(ERR_PROXY_FROM_ENVIRONMENT_URL_NOT_ALLOWED.into());
    }
    Ok(())
}

fn validate_tls_value(value: &serde_yaml::Value) -> Result<(), String> {
    let Some(tls) = value.as_mapping() else {
        return Ok(());
    };
    for key in ["ca", "cert", "key"] {
        if tls
            .get(serde_yaml::Value::String(key.into()))
            .is_some_and(|v| !yaml_empty(v))
        {
            return Err(ERR_TLS_CONFIG_NOT_ALLOWED.into());
        }
    }
    Ok(())
}

fn validate_sns_configs_value(
    value: &serde_yaml::Value,
    alertmanager_config: &dyn AlertmanagerApiConfig,
) -> Result<(), String> {
    let Some(configs) = value.as_sequence() else {
        return Ok(());
    };
    for config in configs {
        let Some(config) = config.as_mapping() else {
            continue;
        };
        let use_aws_http_client = config
            .get(serde_yaml::Value::String("use_aws_http_client".into()))
            .and_then(serde_yaml::Value::as_bool)
            .unwrap_or(false);
        if use_aws_http_client {
            return Err(ERR_SNS_USE_AWS_HTTP_CLIENT_NOT_ALLOWED.into());
        }
        if alertmanager_config.require_explicit_sns_receiver_credentials() {
            let sigv4 = config
                .get(serde_yaml::Value::String("sigv4".into()))
                .and_then(serde_yaml::Value::as_mapping);
            let access = sigv4
                .and_then(|s| s.get(serde_yaml::Value::String("access_key".into())))
                .is_some_and(|v| !yaml_empty(v));
            let secret = sigv4
                .and_then(|s| s.get(serde_yaml::Value::String("secret_key".into())))
                .is_some_and(|v| !yaml_empty(v));
            if access != secret {
                return Err(
                    "must provide a AWS SigV4 Access key and Secret Key if credentials are specified in the SigV4 config"
                        .into(),
                );
            }
            if !access {
                return Err(ERR_SNS_CREDENTIALS_REQUIRED.into());
            }
        }
    }
    Ok(())
}

pub fn validate_http_config_public(cfg: &HttpConfig) -> Result<(), String> {
    let basic_file = cfg
        .basic_auth
        .as_ref()
        .is_some_and(|b| !b.username_file.is_empty() || !b.password_file.is_empty());
    let oauth_file = cfg.oauth2.as_ref().is_some_and(|o| {
        !o.client_secret_file.is_empty()
            || !o.client_certificate_key_file.is_empty()
            || !o.tls_config.ca_file.is_empty()
            || !o.tls_config.cert_file.is_empty()
            || !o.tls_config.key_file.is_empty()
    });
    if !cfg.bearer_token_file.is_empty()
        || cfg
            .authorization
            .as_ref()
            .is_some_and(|a| !a.credentials_file.is_empty())
        || basic_file
        || oauth_file
        || !cfg.tls_config.ca_file.is_empty()
        || !cfg.tls_config.cert_file.is_empty()
        || !cfg.tls_config.key_file.is_empty()
    {
        return Err(ERR_FILE_NOT_ALLOWED.into());
    }
    if let Some(headers) = &cfg.http_headers {
        for header in headers.values() {
            validate_http_headers_files(&header.files)?;
        }
    }
    validate_receiver_tls_config(&cfg.tls_config)?;
    if let Some(oauth) = &cfg.oauth2 {
        validate_oauth2(oauth)?;
    }
    Ok(())
}

fn validate_oauth2(cfg: &OAuth2) -> Result<(), String> {
    if !cfg.client_secret_file.is_empty() || !cfg.client_certificate_key_file.is_empty() {
        return Err(ERR_FILE_NOT_ALLOWED.into());
    }
    if cfg.proxy_url.is_some() {
        return Err(ERR_PROXY_URL_NOT_ALLOWED.into());
    }
    if cfg.proxy_from_environment {
        return Err(ERR_PROXY_FROM_ENVIRONMENT_URL_NOT_ALLOWED.into());
    }
    validate_receiver_tls_config(&cfg.tls_config)
}

pub fn validate_http_headers_files(files: &[String]) -> Result<(), String> {
    if files.is_empty() {
        Ok(())
    } else {
        Err(ERR_HTTP_HEADER_FILE_NOT_ALLOWED.into())
    }
}

pub fn validate_receiver_tls_config(cfg: &TlsConfig) -> Result<(), String> {
    if !cfg.ca.is_empty()
        || !cfg.cert.is_empty()
        || !cfg.key.is_empty()
        || !cfg.ca_file.is_empty()
        || !cfg.cert_file.is_empty()
        || !cfg.key_file.is_empty()
    {
        Err(ERR_TLS_CONFIG_NOT_ALLOWED.into())
    } else {
        Ok(())
    }
}

pub fn validate_sns_receiver_config(
    cfg: &SnsConfig,
    alertmanager_config: &dyn AlertmanagerApiConfig,
) -> Result<(), String> {
    if alertmanager_config.require_explicit_sns_receiver_credentials() {
        if cfg.sigv4.access_key.is_empty() != cfg.sigv4.secret_key.is_empty() {
            return Err(
                "must provide a AWS SigV4 Access key and Secret Key if credentials are specified in the SigV4 config"
                    .into(),
            );
        }
        if cfg.sigv4.access_key.is_empty() {
            return Err(ERR_SNS_CREDENTIALS_REQUIRED.into());
        }
    }
    if cfg.use_aws_http_client {
        return Err(ERR_SNS_USE_AWS_HTTP_CLIENT_NOT_ALLOWED.into());
    }
    Ok(())
}

/// Go `validateTemplateFilename`: `filepath.Base(f) != f` or
/// `filepath.Dir(filepath.Clean(f)) != "."`, which on Unix rejects exactly the
/// empty name and any name containing a separator.
pub fn validate_template_filename(filename: &str) -> Result<(), String> {
    if filename.is_empty() || filename.contains('/') {
        return Err(format!(
            "invalid template name {}: the template name cannot contain any path",
            crate::util::go_quote(filename)
        ));
    }
    Ok(())
}

/// Go `os.MkdirTemp(os.TempDir(), pattern)`: a fresh, uniquely named directory.
fn make_temp_dir(pattern: &str) -> Result<std::path::PathBuf, String> {
    let base = std::env::temp_dir();
    for _ in 0..10000 {
        let dir = base.join(format!("{pattern}{}", rand::random::<u32>()));
        match std::fs::create_dir(&dir) {
            Ok(()) => return Ok(dir),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(format!("mkdirtemp {}: {e}", dir.display())),
        }
    }
    Err(format!(
        "mkdirtemp {}: too many attempts",
        base.join(pattern).display()
    ))
}

pub fn safe_template_filepath(dir: &Path, template_name: &str) -> Result<PathBuf, String> {
    let container = absolute_lexical(dir)?;
    let joined = if Path::new(template_name).is_absolute() {
        PathBuf::from(template_name)
    } else {
        container.join(template_name)
    };
    let actual = absolute_lexical(&joined)?;
    if actual == container {
        return Err(format!("invalid template name {template_name:?}"));
    }
    if !actual.starts_with(&container) {
        return Err(format!(
            "invalid template name {template_name:?}: the template filepath is escaping the per-tenant local directory"
        ));
    }
    Ok(actual)
}

fn absolute_lexical(path: &Path) -> Result<PathBuf, String> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| e.to_string())?
            .join(path)
    };
    let mut out = PathBuf::new();
    for component in absolute.components() {
        match component {
            std::path::Component::Prefix(prefix) => out.push(prefix.as_os_str()),
            std::path::Component::RootDir => out.push(Path::new("/")),
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            std::path::Component::Normal(part) => out.push(part),
        }
    }
    Ok(out)
}

pub fn store_template_file(path: &Path, content: &str) -> Result<bool, String> {
    let parent = path
        .parent()
        .ok_or_else(|| "invalid template path".to_string())?;
    std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    match std::fs::read_to_string(path) {
        Ok(existing) if existing == content => return Ok(false),
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.to_string()),
    }
    std::fs::write(path, content).map_err(|e| e.to_string())?;
    Ok(true)
}

pub async fn store_template_file_async(
    store: Arc<dyn AlertStore>,
    user: &str,
) -> Result<(), String> {
    let _ = (store, user);
    Ok(())
}

#[cfg(test)]
mod api_test_store {
    include!("test_store.rs");
}

#[cfg(test)]
mod tests;

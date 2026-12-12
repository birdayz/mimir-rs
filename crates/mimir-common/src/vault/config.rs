//! Vault configuration and CLI flag registration.
//!
//! Ported from github.com/grafana/mimir/pkg/vault/vault.go (Config) and
//! github.com/grafana/mimir/pkg/vault/auth.go (AuthConfig and auth method configs).

use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::vault_impl::SecretsEngine;

pub const APP_ROLE: &str = "approle";
pub const KUBERNETES: &str = "kubernetes";
pub const USER_PASS: &str = "userpass";
pub const TOKEN: &str = "token";

pub const VAULT_ENABLED_FLAG: &str = "vault.enabled";
pub const VAULT_URL_FLAG: &str = "vault.url";
pub const VAULT_MOUNT_PATH_FLAG: &str = "vault.mount-path";
pub const VAULT_AUTH_TYPE_FLAG: &str = "vault.auth.type";

pub const VAULT_ENABLED_USAGE: &str = "Enables fetching of keys and certificates from Vault";
pub const VAULT_URL_USAGE: &str = "Location of the Vault server";
pub const VAULT_MOUNT_PATH_USAGE: &str = "Location of secrets engine within Vault";
pub const VAULT_AUTH_TYPE_USAGE: &str =
    "Authentication type to use. Supported types are: approle, kubernetes, userpass, token";

/// flagext.Secret: a string that is masked when rendered as YAML.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct SecretValue(String);

impl SecretValue {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn with_value(value: impl Into<String>) -> Self {
        Self::new(value)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn set(&mut self, value: impl Into<String>) {
        self.0 = value.into();
    }
}

impl fmt::Display for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_empty() {
            f.write_str("\"\"")
        } else {
            f.write_str("\"********\"")
        }
    }
}

impl Serialize for SecretValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.is_empty() {
            serializer.serialize_str("")
        } else {
            serializer.serialize_str("********")
        }
    }
}

impl<'de> Deserialize<'de> for SecretValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self(String::deserialize(deserializer)?))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthAppRole {
    #[serde(rename = "role_id")]
    pub role_id: String,
    #[serde(rename = "secret_id")]
    pub secret_id: SecretValue,
    #[serde(rename = "wrapping_token", skip_serializing_if = "std::ops::Not::not")]
    pub wrapping_token: bool,
    #[serde(rename = "mount_path", skip_serializing_if = "String::is_empty")]
    pub mount_path: String,
}

impl AuthAppRole {
    pub fn is_zero(&self) -> bool {
        self.role_id.is_empty()
            && self.secret_id.is_empty()
            && !self.wrapping_token
            && self.mount_path.is_empty()
    }

    /// AuthAppRole.RegisterFlagsWithPrefix.
    pub fn register_flags_with_prefix(&self, prefix: &str) -> Vec<VaultFlag> {
        vec![
            VaultFlag::string(
                format!("{prefix}approle.role-id"),
                &self.role_id,
                "Role ID of the AppRole",
            ),
            VaultFlag::secret(
                format!("{prefix}approle.secret-id"),
                &self.secret_id,
                "Secret ID issued against the AppRole",
            ),
            VaultFlag::bool(
                format!("{prefix}approle.wrapping-token"),
                self.wrapping_token,
                "Response wrapping token if the Secret ID is response wrapped",
            ),
            VaultFlag::string(
                format!("{prefix}approle.mount-path"),
                &self.mount_path,
                "Path if the Vault backend was mounted using a non-default path",
            ),
        ]
    }

    /// Go's AuthAppRole.RegisterFlagsWithPrefix name.
    #[allow(non_snake_case)]
    pub fn RegisterFlagsWithPrefix(&self, prefix: &str) -> Vec<VaultFlag> {
        self.register_flags_with_prefix(prefix)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthKubernetes {
    #[serde(rename = "role_name")]
    pub role_name: String,
    #[serde(
        rename = "service_account_token",
        skip_serializing_if = "SecretValue::is_empty"
    )]
    pub service_account_token: SecretValue,
    #[serde(
        rename = "service_account_token_path",
        skip_serializing_if = "String::is_empty"
    )]
    pub service_account_token_path: String,
    #[serde(rename = "mount_path", skip_serializing_if = "String::is_empty")]
    pub mount_path: String,
}

impl AuthKubernetes {
    pub fn is_zero(&self) -> bool {
        self.role_name.is_empty()
            && self.service_account_token.is_empty()
            && self.service_account_token_path.is_empty()
            && self.mount_path.is_empty()
    }

    /// AuthKubernetes.RegisterFlagsWithPrefix.
    pub fn register_flags_with_prefix(&self, prefix: &str) -> Vec<VaultFlag> {
        vec![
            VaultFlag::string(
                format!("{prefix}kubernetes.role-name"),
                &self.role_name,
                "The Kubernetes named role",
            ),
            VaultFlag::secret(
                format!("{prefix}kubernetes.service-account-token"),
                &self.service_account_token,
                "The Service Account JWT",
            ),
            VaultFlag::string(
                format!("{prefix}kubernetes.service-account-token-path"),
                &self.service_account_token_path,
                "Path to where the Kubernetes service account token is mounted. By default it lives at /var/run/secrets/kubernetes.io/serviceaccount/token. Field will be used if the service_account_token is not specified.",
            ),
            VaultFlag::string(
                format!("{prefix}kubernetes.mount-path"),
                &self.mount_path,
                "Path if the Vault backend was mounted using a non-default path",
            ),
        ]
    }

    /// Go's AuthKubernetes.RegisterFlagsWithPrefix name.
    #[allow(non_snake_case)]
    pub fn RegisterFlagsWithPrefix(&self, prefix: &str) -> Vec<VaultFlag> {
        self.register_flags_with_prefix(prefix)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthUserPass {
    #[serde(rename = "username")]
    pub username: String,
    #[serde(rename = "password")]
    pub password: SecretValue,
    #[serde(rename = "mount_path", skip_serializing_if = "String::is_empty")]
    pub mount_path: String,
}

impl AuthUserPass {
    pub fn is_zero(&self) -> bool {
        self.username.is_empty() && self.password.is_empty() && self.mount_path.is_empty()
    }

    /// AuthUserPass.RegisterFlagsWithPrefix.
    pub fn register_flags_with_prefix(&self, prefix: &str) -> Vec<VaultFlag> {
        vec![
            VaultFlag::string(
                format!("{prefix}userpass.username"),
                &self.username,
                "The userpass auth method username",
            ),
            VaultFlag::secret(
                format!("{prefix}userpass.password"),
                &self.password,
                "The userpass auth method password",
            ),
            VaultFlag::string(
                format!("{prefix}userpass.mount-path"),
                &self.mount_path,
                "Path if the Vault backend was mounted using a non-default path",
            ),
        ]
    }

    /// Go's AuthUserPass.RegisterFlagsWithPrefix name.
    #[allow(non_snake_case)]
    pub fn RegisterFlagsWithPrefix(&self, prefix: &str) -> Vec<VaultFlag> {
        self.register_flags_with_prefix(prefix)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthToken {
    #[serde(rename = "token")]
    pub token: SecretValue,
}

impl AuthToken {
    pub fn is_zero(&self) -> bool {
        self.token.is_empty()
    }

    /// AuthToken.RegisterFlagsWithPrefix.
    pub fn register_flags_with_prefix(&self, prefix: &str) -> Vec<VaultFlag> {
        vec![VaultFlag::secret(
            format!("{prefix}token"),
            &self.token,
            "The token used to authenticate against Vault",
        )]
    }

    /// Go's AuthToken.RegisterFlagsWithPrefix name.
    #[allow(non_snake_case)]
    pub fn RegisterFlagsWithPrefix(&self, prefix: &str) -> Vec<VaultFlag> {
        self.register_flags_with_prefix(prefix)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthConfig {
    #[serde(rename = "type")]
    pub auth_type: String,
    #[serde(rename = "approle", skip_serializing_if = "AuthAppRole::is_zero")]
    pub auth_approle: AuthAppRole,
    #[serde(rename = "kubernetes", skip_serializing_if = "AuthKubernetes::is_zero")]
    pub auth_kubernetes: AuthKubernetes,
    #[serde(rename = "userpass", skip_serializing_if = "AuthUserPass::is_zero")]
    pub auth_user_pass: AuthUserPass,
    #[serde(rename = "token", skip_serializing_if = "AuthToken::is_zero")]
    pub auth_token: AuthToken,
}

impl AuthConfig {
    pub fn supported_methods(&self) -> [&'static str; 4] {
        [APP_ROLE, KUBERNETES, USER_PASS, TOKEN]
    }

    /// AuthConfig.RegisterFlagsWithPrefix.
    pub fn register_flags_with_prefix(&self, prefix: &str) -> Vec<VaultFlag> {
        let mut flags = vec![VaultFlag::string(
            format!("{prefix}type"),
            &self.auth_type,
            VAULT_AUTH_TYPE_USAGE,
        )];
        flags.extend(self.auth_approle.register_flags_with_prefix(prefix));
        flags.extend(self.auth_kubernetes.register_flags_with_prefix(prefix));
        flags.extend(self.auth_user_pass.register_flags_with_prefix(prefix));
        flags.extend(self.auth_token.register_flags_with_prefix(prefix));
        flags
    }

    /// Go's AuthConfig.RegisterFlagsWithPrefix name.
    #[allow(non_snake_case)]
    pub fn RegisterFlagsWithPrefix(&self, prefix: &str) -> Vec<VaultFlag> {
        self.register_flags_with_prefix(prefix)
    }

    fn apply_flag(&mut self, name: &str, value: &str) -> Result<bool, String> {
        let Some(rest) = name.strip_prefix(VAULT_AUTH_TYPE_FLAG_PREFIX) else {
            return Ok(false);
        };
        match rest {
            "type" => self.auth_type = value.to_string(),
            "approle.role-id" => self.auth_approle.role_id = value.to_string(),
            "approle.secret-id" => self.auth_approle.secret_id.set(value),
            "approle.wrapping-token" => {
                self.auth_approle.wrapping_token = parse_go_bool(value)?;
            }
            "approle.mount-path" => self.auth_approle.mount_path = value.to_string(),
            "kubernetes.role-name" => self.auth_kubernetes.role_name = value.to_string(),
            "kubernetes.service-account-token" => {
                self.auth_kubernetes.service_account_token.set(value);
            }
            "kubernetes.service-account-token-path" => {
                self.auth_kubernetes.service_account_token_path = value.to_string();
            }
            "kubernetes.mount-path" => self.auth_kubernetes.mount_path = value.to_string(),
            "userpass.username" => self.auth_user_pass.username = value.to_string(),
            "userpass.password" => self.auth_user_pass.password.set(value),
            "userpass.mount-path" => self.auth_user_pass.mount_path = value.to_string(),
            "token" => self.auth_token.token.set(value),
            _ => return Ok(false),
        }
        Ok(true)
    }
}

const VAULT_AUTH_TYPE_FLAG_PREFIX: &str = "vault.auth.";

/// Configuration for the Vault client used to fetch secrets (vault).
#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Config {
    #[serde(rename = "enabled")]
    pub enabled: bool,
    #[serde(rename = "url")]
    pub url: String,
    #[serde(rename = "mount_path")]
    pub mount_path: String,
    #[serde(rename = "auth")]
    pub auth: AuthConfig,
    /// Test-only secret engine. Go's Mock SecretsEngine (yaml:"-").
    #[serde(skip)]
    pub mock: Option<Arc<dyn SecretsEngine>>,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("enabled", &self.enabled)
            .field("url", &self.url)
            .field("mount_path", &self.mount_path)
            .field("auth", &self.auth)
            .field("mock", &self.mock.as_ref().map(|_| "<mock>"))
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfigError {
    EmptyUrl,
    EmptyMountPath,
    InvalidAuth(String),
    UnsupportedAuthMethod,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyUrl => f.write_str("empty vault URL supplied"),
            Self::EmptyMountPath => f.write_str("empty vault mount path supplied"),
            Self::InvalidAuth(err) => write!(f, "invalid vault auth supplied: {err}"),
            Self::UnsupportedAuthMethod => f.write_str("unsupported auth method"),
        }
    }
}

impl std::error::Error for ConfigError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlagKind {
    Bool,
    String,
    Secret,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VaultFlag {
    pub name: String,
    pub kind: FlagKind,
    pub default_value: String,
    pub usage: String,
}

impl VaultFlag {
    fn bool(name: String, value: bool, usage: &str) -> Self {
        Self {
            name,
            kind: FlagKind::Bool,
            default_value: value.to_string(),
            usage: usage.to_string(),
        }
    }

    fn string(name: String, value: &str, usage: &str) -> Self {
        Self {
            name,
            kind: FlagKind::String,
            default_value: value.to_string(),
            usage: usage.to_string(),
        }
    }

    fn secret(name: String, value: &SecretValue, usage: &str) -> Self {
        Self {
            name,
            kind: FlagKind::Secret,
            default_value: value.to_string(),
            usage: usage.to_string(),
        }
    }
}

pub trait VaultFlagRegistrar {
    fn register_flag(&mut self, flag: VaultFlag);
}

impl Config {
    /// Config.Validate (pkg/vault/vault.go).
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !self.enabled {
            return Ok(());
        }
        if self.url.is_empty() {
            return Err(ConfigError::EmptyUrl);
        }
        if self.mount_path.is_empty() {
            return Err(ConfigError::EmptyMountPath);
        }
        self.auth
            .auth_method()
            .map(|_| ())
            .map_err(|err| ConfigError::InvalidAuth(err.to_string()))
    }

    /// Go's Config.Validate name.
    #[allow(non_snake_case)]
    pub fn Validate(&self) -> Result<(), ConfigError> {
        self.validate()
    }

    /// All vault.* flags, in the same order as Config.RegisterFlags.
    pub fn register_flags(&self) -> Vec<VaultFlag> {
        self.register_flags_with_prefix("vault.")
    }

    /// Config.RegisterFlags with a custom flag prefix (vault. in Mimir).
    pub fn register_flags_with_prefix(&self, prefix: &str) -> Vec<VaultFlag> {
        let mut flags = vec![
            VaultFlag::bool(
                format!("{prefix}enabled"),
                self.enabled,
                VAULT_ENABLED_USAGE,
            ),
            VaultFlag::string(format!("{prefix}url"), &self.url, VAULT_URL_USAGE),
            VaultFlag::string(
                format!("{prefix}mount-path"),
                &self.mount_path,
                VAULT_MOUNT_PATH_USAGE,
            ),
        ];
        flags.extend(
            self.auth
                .register_flags_with_prefix(&format!("{prefix}auth.")),
        );
        flags
    }

    /// Go's Config.RegisterFlags name.
    #[allow(non_snake_case)]
    pub fn RegisterFlags(&self) -> Vec<VaultFlag> {
        self.register_flags()
    }

    pub fn register_flags_into(&self, sink: &mut dyn VaultFlagRegistrar) {
        self.register_flags_into_with_prefix("vault.", sink);
    }

    pub fn register_flags_into_with_prefix(&self, prefix: &str, sink: &mut dyn VaultFlagRegistrar) {
        for flag in self.register_flags_with_prefix(prefix) {
            sink.register_flag(flag);
        }
    }

    /// Applies a parsed flag value. Returns false when name is not a vault flag.
    pub fn apply_flag(&mut self, name: &str, value: &str) -> Result<bool, String> {
        match name {
            VAULT_ENABLED_FLAG => self.enabled = parse_go_bool(value)?,
            VAULT_URL_FLAG => self.url = value.to_string(),
            VAULT_MOUNT_PATH_FLAG => self.mount_path = value.to_string(),
            _ => return self.auth.apply_flag(name, value),
        }
        Ok(true)
    }
}

fn parse_go_bool(value: &str) -> Result<bool, String> {
    match value {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        _ => Err(format!("invalid boolean value {value:?} for vault flag")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_matches_go() {
        let mut cfg = Config::default();
        assert_eq!(Ok(()), cfg.validate());

        cfg.enabled = true;
        assert_eq!(Err(ConfigError::EmptyUrl), cfg.validate());
        assert_eq!(
            "empty vault URL supplied",
            cfg.validate()
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default()
        );

        cfg.url = "http://vault:8200".to_string();
        assert_eq!(Err(ConfigError::EmptyMountPath), cfg.validate());
        assert_eq!(
            "empty vault mount path supplied",
            cfg.validate()
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default()
        );

        cfg.mount_path = "secret".to_string();
        assert_eq!(
            Err(ConfigError::InvalidAuth(
                "unsupported auth method".to_string()
            )),
            cfg.validate()
        );
        assert_eq!(
            "invalid vault auth supplied: unsupported auth method",
            cfg.validate()
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default()
        );

        for auth_type in [APP_ROLE, KUBERNETES, USER_PASS, TOKEN] {
            cfg.auth.auth_type = auth_type.to_string();
            assert_eq!(Ok(()), cfg.validate());
        }
        cfg.auth.auth_type = "bogus".to_string();
        assert_eq!(
            "invalid vault auth supplied: unsupported auth method",
            cfg.validate()
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default()
        );
    }

    #[test]
    fn flag_names_match_go() {
        let cfg = Config::default();
        let flags = cfg.register_flags();
        let names: Vec<String> = flags.iter().map(|f| f.name.clone()).collect();
        assert_eq!(
            vec![
                "vault.enabled",
                "vault.url",
                "vault.mount-path",
                "vault.auth.type",
                "vault.auth.approle.role-id",
                "vault.auth.approle.secret-id",
                "vault.auth.approle.wrapping-token",
                "vault.auth.approle.mount-path",
                "vault.auth.kubernetes.role-name",
                "vault.auth.kubernetes.service-account-token",
                "vault.auth.kubernetes.service-account-token-path",
                "vault.auth.kubernetes.mount-path",
                "vault.auth.userpass.username",
                "vault.auth.userpass.password",
                "vault.auth.userpass.mount-path",
                "vault.auth.token",
            ],
            names
        );
        let kinds: Vec<FlagKind> = flags.iter().map(|f| f.kind).collect();
        assert_eq!(
            vec![
                FlagKind::Bool,
                FlagKind::String,
                FlagKind::String,
                FlagKind::String,
                FlagKind::String,
                FlagKind::Secret,
                FlagKind::Bool,
                FlagKind::String,
                FlagKind::String,
                FlagKind::Secret,
                FlagKind::String,
                FlagKind::String,
                FlagKind::String,
                FlagKind::Secret,
                FlagKind::String,
                FlagKind::Secret,
            ],
            kinds
        );
        assert_eq!(VAULT_AUTH_TYPE_USAGE, flags[3].usage);
        assert_eq!(
            "vault.auth.approle.role-id",
            cfg.register_flags_with_prefix("vault.")[4].name
        );
        assert_eq!(
            "custom.auth.token",
            cfg.auth.register_flags_with_prefix("custom.auth.")[12].name
        );
    }

    #[test]
    fn apply_flags_round_trip() {
        let mut cfg = Config::default();
        for (name, value) in [
            ("vault.enabled", "true"),
            ("vault.url", "http://vault:8200"),
            ("vault.mount-path", "secret"),
            ("vault.auth.type", "approle"),
            ("vault.auth.approle.role-id", "role"),
            ("vault.auth.approle.secret-id", "secret-id"),
            ("vault.auth.approle.wrapping-token", "1"),
            ("vault.auth.approle.mount-path", "approle-mount"),
            ("vault.auth.kubernetes.role-name", "k8s"),
            ("vault.auth.kubernetes.service-account-token", "jwt"),
            (
                "vault.auth.kubernetes.service-account-token-path",
                "/tmp/token",
            ),
            ("vault.auth.kubernetes.mount-path", "k8s-mount"),
            ("vault.auth.userpass.username", "user"),
            ("vault.auth.userpass.password", "pass"),
            ("vault.auth.userpass.mount-path", "userpass-mount"),
            ("vault.auth.token", "token"),
        ] {
            assert_eq!(Ok(true), cfg.apply_flag(name, value), "{name}");
        }
        assert!(cfg.enabled);
        assert_eq!("http://vault:8200", cfg.url);
        assert_eq!("secret", cfg.mount_path);
        assert_eq!("approle", cfg.auth.auth_type);
        assert_eq!("role", cfg.auth.auth_approle.role_id);
        assert_eq!("secret-id", cfg.auth.auth_approle.secret_id.as_str());
        assert!(cfg.auth.auth_approle.wrapping_token);
        assert_eq!("approle-mount", cfg.auth.auth_approle.mount_path);
        assert_eq!("k8s", cfg.auth.auth_kubernetes.role_name);
        assert_eq!(
            "jwt",
            cfg.auth.auth_kubernetes.service_account_token.as_str()
        );
        assert_eq!(
            "/tmp/token",
            cfg.auth.auth_kubernetes.service_account_token_path
        );
        assert_eq!("k8s-mount", cfg.auth.auth_kubernetes.mount_path);
        assert_eq!("user", cfg.auth.auth_user_pass.username);
        assert_eq!("pass", cfg.auth.auth_user_pass.password.as_str());
        assert_eq!("userpass-mount", cfg.auth.auth_user_pass.mount_path);
        assert_eq!("token", cfg.auth.auth_token.token.as_str());
        assert_eq!(Ok(false), cfg.apply_flag("other.flag", "x"));
        assert!(cfg.apply_flag("vault.enabled", "not-bool").is_err());
    }

    #[test]
    fn serde_names_match_yaml_tags() {
        let cfg = Config {
            enabled: true,
            url: "http://vault:8200".to_string(),
            mount_path: "secret".to_string(),
            auth: AuthConfig {
                auth_type: APP_ROLE.to_string(),
                auth_approle: AuthAppRole {
                    role_id: "role".to_string(),
                    secret_id: SecretValue::with_value("secret-id"),
                    wrapping_token: true,
                    mount_path: "mount".to_string(),
                },
                auth_kubernetes: AuthKubernetes {
                    role_name: "k8s".to_string(),
                    service_account_token: SecretValue::with_value("jwt"),
                    service_account_token_path: "/token".to_string(),
                    mount_path: "k8s-mount".to_string(),
                },
                auth_user_pass: AuthUserPass {
                    username: "user".to_string(),
                    password: SecretValue::with_value("pass"),
                    mount_path: "userpass-mount".to_string(),
                },
                auth_token: AuthToken {
                    token: SecretValue::with_value("token"),
                },
            },
            mock: None,
        };
        let value = match serde_json::to_value(&cfg) {
            Ok(value) => value,
            Err(err) => panic!("serialize: {err}"),
        };
        assert_eq!(true, value["enabled"]);
        assert_eq!("http://vault:8200", value["url"]);
        assert_eq!("secret", value["mount_path"]);
        assert_eq!(APP_ROLE, value["auth"]["type"]);
        assert_eq!("role", value["auth"]["approle"]["role_id"]);
        assert_eq!("********", value["auth"]["approle"]["secret_id"]);
        assert_eq!(true, value["auth"]["approle"]["wrapping_token"]);
        assert_eq!("mount", value["auth"]["approle"]["mount_path"]);
        assert_eq!("k8s", value["auth"]["kubernetes"]["role_name"]);
        assert_eq!(
            "********",
            value["auth"]["kubernetes"]["service_account_token"]
        );
        assert_eq!(
            "/token",
            value["auth"]["kubernetes"]["service_account_token_path"]
        );
        assert_eq!("k8s-mount", value["auth"]["kubernetes"]["mount_path"]);
        assert_eq!("user", value["auth"]["userpass"]["username"]);
        assert_eq!("********", value["auth"]["userpass"]["password"]);
        assert_eq!("userpass-mount", value["auth"]["userpass"]["mount_path"]);
        assert_eq!("********", value["auth"]["token"]["token"]);

        let raw = serde_json::json!({
            "enabled": true,
            "url": "http://vault:8200",
            "mount_path": "secret",
            "auth": {
                "type": "approle",
                "approle": {"role_id": "role", "secret_id": "secret-id"},
                "kubernetes": {"service_account_token": "jwt"},
                "userpass": {"password": "pass"},
                "token": {"token": "token"}
            }
        });
        let parsed: Config = match serde_json::from_value(raw) {
            Ok(value) => value,
            Err(err) => panic!("deserialize: {err}"),
        };
        assert_eq!("secret-id", parsed.auth.auth_approle.secret_id.as_str());
        assert_eq!(
            "jwt",
            parsed.auth.auth_kubernetes.service_account_token.as_str()
        );
        assert_eq!("pass", parsed.auth.auth_user_pass.password.as_str());
        assert_eq!("token", parsed.auth.auth_token.token.as_str());
    }

    #[test]
    fn empty_auth_methods_are_omitted_like_omitempty() {
        let cfg = AuthConfig::default();
        let value = match serde_json::to_value(&cfg) {
            Ok(value) => value,
            Err(err) => panic!("serialize: {err}"),
        };
        assert_eq!("", value["type"]);
        for key in ["approle", "kubernetes", "userpass", "token"] {
            assert!(
                !value.as_object().is_some_and(|obj| obj.contains_key(key)),
                "{key} should be omitted"
            );
        }
        let cfg = AuthConfig {
            auth_type: TOKEN.to_string(),
            auth_token: AuthToken {
                token: SecretValue::with_value("token"),
            },
            ..AuthConfig::default()
        };
        let value = match serde_json::to_value(&cfg) {
            Ok(value) => value,
            Err(err) => panic!("serialize: {err}"),
        };
        assert_eq!("********", value["token"]["token"]);
        assert!(!value
            .as_object()
            .is_some_and(|obj| obj.contains_key("approle")));
    }

    #[test]
    fn empty_secrets_serialize_as_empty_string() {
        let cfg = AuthConfig {
            auth_type: APP_ROLE.to_string(),
            auth_approle: AuthAppRole {
                wrapping_token: true,
                ..AuthAppRole::default()
            },
            ..AuthConfig::default()
        };
        let value = match serde_json::to_value(&cfg) {
            Ok(value) => value,
            Err(err) => panic!("serialize: {err}"),
        };
        assert_eq!("", value["approle"]["secret_id"]);
        let cfg = AuthConfig {
            auth_type: USER_PASS.to_string(),
            auth_user_pass: AuthUserPass {
                mount_path: "userpass".to_string(),
                ..AuthUserPass::default()
            },
            ..AuthConfig::default()
        };
        let value = match serde_json::to_value(&cfg) {
            Ok(value) => value,
            Err(err) => panic!("serialize: {err}"),
        };
        assert_eq!("", value["userpass"]["password"]);
        let cfg = AuthConfig {
            auth_type: TOKEN.to_string(),
            ..AuthConfig::default()
        };
        let value = match serde_json::to_value(&cfg) {
            Ok(value) => value,
            Err(err) => panic!("serialize: {err}"),
        };
        assert!(!value
            .as_object()
            .is_some_and(|obj| obj.contains_key("token")));
        assert!(!value
            .as_object()
            .is_some_and(|obj| obj.contains_key("kubernetes")));
    }
}

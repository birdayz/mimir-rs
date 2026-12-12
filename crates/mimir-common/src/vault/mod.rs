//! HashiCorp Vault configuration, authentication, KV v2 client, and token lease renewal.
//!
//! Ported from github.com/grafana/mimir/pkg/vault (vault.go, auth.go).

mod auth;
mod client;
mod config;
#[allow(clippy::module_inception)]
mod vault_impl;
mod watcher;

pub use auth::{
    AppRoleAuth, AppRoleLoginOption, AuthFactory, AuthFactoryReal, AuthMethod, AuthMethodKind,
    KubernetesAuth, KubernetesLoginOption, Password, SecretID, UserpassAuth, UserpassLoginOption,
};
pub use client::{
    parse_secret, Client, KVSecret, KVVersionMetadata, KVv2, Secret, SecretAuth, VaultAuthMethod,
    VaultClient, VaultError,
};
pub use config::{
    AuthAppRole, AuthConfig, AuthKubernetes, AuthToken, AuthUserPass, Config, ConfigError,
    FlagKind, SecretValue, VaultFlag, VaultFlagRegistrar, APP_ROLE, KUBERNETES, TOKEN, USER_PASS,
    VAULT_AUTH_TYPE_FLAG, VAULT_ENABLED_FLAG, VAULT_MOUNT_PATH_FLAG, VAULT_URL_FLAG,
};
pub use vault_impl::{SecretsEngine, Vault};
pub use watcher::{
    LifetimeWatcher, LifetimeWatcherError, LifetimeWatcherInput, RenewBehavior, RenewOutput,
    WatcherEvent,
};

pub(crate) type BoxFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

//! Vault client and token lease lifecycle.
//!
//! Ported from github.com/grafana/mimir/pkg/vault/vault.go.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use prometheus::{Counter, Gauge, Opts, Registry};
use serde_json::Value;
use tokio::sync::Mutex;

use crate::logging::{LogLevel, Logger};

use super::auth::{get_auth_token_real, AuthFactory, AuthFactoryReal, AuthMethodKind};
use super::client::{go_debug_value, go_type_name, Client, KVSecret, Secret, VaultError};
use super::config::{AuthConfig, Config};
use super::watcher::{LifetimeWatcher, LifetimeWatcherInput, WatcherEvent};

pub const TOKEN_LEASE_RENEWAL_ACTIVE_METRIC: &str = "cortex_vault_token_lease_renewal_active";
pub const TOKEN_LEASE_RENEWAL_SUCCESS_METRIC: &str =
    "cortex_vault_token_lease_renewal_success_total";
pub const AUTH_SUCCESS_METRIC: &str = "cortex_vault_auth_success_total";

/// pkg/vault.SecretsEngine.
pub trait SecretsEngine: Send + Sync {
    fn get<'a>(&'a self, path: &'a str) -> super::BoxFuture<'a, Result<Option<KVSecret>, String>>;
}

impl SecretsEngine for super::client::KVv2 {
    fn get<'a>(&'a self, path: &'a str) -> super::BoxFuture<'a, Result<Option<KVSecret>, String>> {
        Box::pin(async move {
            super::client::KVv2::get(self, path)
                .await
                .map_err(|err| err.to_string())
        })
    }
}

pub struct Vault {
    pub(crate) kv_store: Arc<dyn SecretsEngine>,
    pub(crate) auth: AuthConfig,
    pub(crate) client: Option<Client>,
    pub(crate) token: Arc<Mutex<Option<Secret>>>,
    pub(crate) logger: Option<Arc<dyn Logger>>,
    pub(crate) auth_lease_renewal_active: Gauge,
    pub(crate) auth_lease_renewal_success_total: Counter,
    pub(crate) auth_success_total: Counter,
}

impl fmt::Debug for Vault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Vault")
            .field("auth", &self.auth)
            .field("client", &self.client)
            .finish_non_exhaustive()
    }
}

impl Vault {
    /// NewVault. The mock secret engine bypasses authentication and metrics,
    /// exactly like Go's cfg.Mock branch.
    pub fn new(
        cfg: Config,
        logger: Option<Arc<dyn Logger>>,
        registry: Option<&Registry>,
    ) -> Result<Self, VaultError> {
        block_on(Self::new_async(cfg, logger, registry)).map_err(VaultError::Other)?
    }

    /// Async variant of NewVault for callers already running on tokio.
    pub async fn new_async(
        cfg: Config,
        logger: Option<Arc<dyn Logger>>,
        registry: Option<&Registry>,
    ) -> Result<Self, VaultError> {
        Self::new_with_auth_factory_async(cfg, logger, registry, &AuthFactoryReal).await
    }

    /// NewVault with an injectable auth factory (used by tests).
    pub fn new_with_auth_factory(
        cfg: Config,
        logger: Option<Arc<dyn Logger>>,
        registry: Option<&Registry>,
        factory: &dyn AuthFactory,
    ) -> Result<Self, VaultError> {
        block_on(Self::new_with_auth_factory_async(
            cfg, logger, registry, factory,
        ))
        .map_err(VaultError::Other)?
    }

    /// Async variant of NewVault with an injectable auth factory.
    pub async fn new_with_auth_factory_async(
        cfg: Config,
        logger: Option<Arc<dyn Logger>>,
        registry: Option<&Registry>,
        factory: &dyn AuthFactory,
    ) -> Result<Self, VaultError> {
        if let Some(mock) = cfg.mock {
            return Ok(Self {
                kv_store: mock,
                auth: cfg.auth,
                client: None,
                token: Arc::new(Mutex::new(None)),
                logger,
                auth_lease_renewal_active: unregistered_gauge(
                    TOKEN_LEASE_RENEWAL_ACTIVE_METRIC,
                    "Gauge to check whether token renewal is active or not (0 active, 1 inactive).",
                )?,
                auth_lease_renewal_success_total: unregistered_counter(
                    TOKEN_LEASE_RENEWAL_SUCCESS_METRIC,
                    "Number of successful token lease renewals. Token is renewed as it approaches the end of its ttl.",
                )?,
                auth_success_total: unregistered_counter(
                    AUTH_SUCCESS_METRIC,
                    "Number of successful authentications. Authentication occurs when the token has reached its max_ttl and the lease can no longer be renewed.",
                )?,
            });
        }

        let client = Client::new(cfg.url.clone())?;
        let token = super::auth::get_auth_token(&cfg.auth, factory, &client)
            .await
            .map_err(|err| {
                VaultError::Other(format!("failed to get auth token from vault: {err}"))
            })?;

        let auth_lease_renewal_active = gauge(
            TOKEN_LEASE_RENEWAL_ACTIVE_METRIC,
            "Gauge to check whether token renewal is active or not (0 active, 1 inactive).",
        )?;
        let auth_lease_renewal_success_total = counter(
            TOKEN_LEASE_RENEWAL_SUCCESS_METRIC,
            "Number of successful token lease renewals. Token is renewed as it approaches the end of its ttl.",
        )?;
        let auth_success_total = counter(
            AUTH_SUCCESS_METRIC,
            "Number of successful authentications. Authentication occurs when the token has reached its max_ttl and the lease can no longer be renewed.",
        )?;
        register(registry, &auth_lease_renewal_active)?;
        register(registry, &auth_lease_renewal_success_total)?;
        register(registry, &auth_success_total)?;
        auth_success_total.inc();

        Ok(Self {
            kv_store: Arc::new(client.kv_v2(cfg.mount_path.clone())),
            auth: cfg.auth,
            client: Some(client),
            token: Arc::new(Mutex::new(token)),
            logger,
            auth_lease_renewal_active,
            auth_lease_renewal_success_total,
            auth_success_total,
        })
    }

    /// Vault.ReadSecret.
    pub async fn read_secret(&self, path: &str) -> Result<Vec<u8>, String> {
        let secret = self
            .kv_store
            .get(path)
            .await
            .map_err(|err| format!("unable to read secret from vault: {err}"))?;

        let Some(secret) = secret else {
            return Err("secret data is nil".to_string());
        };
        let Some(data) = secret.data else {
            return Err("secret data is nil".to_string());
        };

        match data.get("value") {
            Some(Value::String(value)) => Ok(value.clone().into_bytes()),
            value => Err(format!(
                "secret data type is not string, found {} value: {} at path: {}",
                go_type_name(value),
                go_debug_value(value),
                path
            )),
        }
    }

    /// Vault.ReadSecret as a synchronous call for TLS config readers.
    pub fn read_secret_blocking(&self, path: &str) -> Result<Vec<u8>, String> {
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err(
                "read_secret_blocking called from an async runtime; use read_secret().await"
                    .to_string(),
            );
        }
        match block_on(self.read_secret(path)) {
            Ok(result) => result,
            Err(err) => Err(err),
        }
    }

    /// Synchronous alias matching Go's `Vault.ReadSecret` name.
    #[allow(non_snake_case)]
    pub fn ReadSecret(&self, path: &str) -> Result<Vec<u8>, String> {
        self.read_secret_blocking(path)
    }

    /// Vault.KeepRenewingTokenLease. The watcher receiver is cancelled by sending true.
    pub async fn keep_renewing_token_lease(
        &self,
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), String> {
        self.auth_lease_renewal_active.inc();
        let _active_guard = ActiveGaugeGuard(self.auth_lease_renewal_active.clone());

        loop {
            if *ctx.borrow() {
                return Ok(());
            }
            let token = self.token.lock().await.clone();
            let watcher = LifetimeWatcher::new(
                self.client
                    .clone()
                    .ok_or_else(|| "vault client is not initialized".to_string())?,
                LifetimeWatcherInput {
                    secret: token,
                    ..LifetimeWatcherInput::default()
                },
            )
            .map_err(|err| format!("error initializing auth token lifetime watcher: {err}"))?;

            self.manage_token_lifecycle(ctx, watcher).await?;

            if *ctx.borrow() {
                return Ok(());
            }

            let new_token = self
                .authenticate()
                .await
                .inspect_err(|err| {
                    log_error(
                        self.logger.clone(),
                        "error during re-authentication after token expiry",
                        err,
                    );
                })
                .map_err(|err| err.to_string())?;
            self.auth_success_total.inc();
            *self.token.lock().await = new_token;
        }
    }

    async fn manage_token_lifecycle(
        &self,
        ctx: &tokio::sync::watch::Receiver<bool>,
        mut watcher: LifetimeWatcher,
    ) -> Result<(), String> {
        let mut cancel = ctx.clone();
        loop {
            tokio::select! {
                changed = cancel.changed() => {
                    if changed.is_err() || *cancel.borrow() {
                        watcher.stop();
                        return Ok(());
                    }
                }
                event = watcher.next_event() => {
                    match event {
                        Some(WatcherEvent::Renewed(renewal)) => {
                            if let Some(auth) = renewal.secret.as_ref().and_then(|s| s.auth.as_ref()) {
                                let lease = auth.lease_duration.max(0) as u64;
                                log_debug(
                                    self.logger.clone(),
                                    "token renewed",
                                    &[("leaseDuration", duration_string(lease))],
                                );
                                self.auth_lease_renewal_success_total.inc();
                            }
                        }
                        Some(WatcherEvent::Done(_)) | None => {
                            watcher.stop();
                            return Ok(());
                        }
                    }
                }
            }
        }
    }

    async fn authenticate(&self) -> Result<Option<Secret>, String> {
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| "vault client is not initialized".to_string())?;
        get_auth_token_real(&self.auth, client)
            .await
            .map_err(|err| err.to_string())
    }

    pub fn auth_method(&self) -> Result<AuthMethodKind, String> {
        self.auth.auth_method()
    }

    pub fn auth_success_total_value(&self) -> f64 {
        self.auth_success_total.get()
    }

    /// Metrics registered by `NewVault`, matching the promauto fields.
    pub fn auth_lease_renewal_active(&self) -> &Gauge {
        &self.auth_lease_renewal_active
    }

    pub fn auth_lease_renewal_success_total(&self) -> &Counter {
        &self.auth_lease_renewal_success_total
    }

    pub fn auth_success_total(&self) -> &Counter {
        &self.auth_success_total
    }

    /// Go's `Vault.KeepRenewingTokenLease` (blocking wrapper).
    pub fn keep_renewing_token_lease_blocking(
        &self,
        ctx: tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), String> {
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err("keep_renewing_token_lease_blocking called from an async runtime; use keep_renewing_token_lease().await".to_string());
        }
        match block_on(self.keep_renewing_token_lease(&ctx)) {
            Ok(result) => result,
            Err(err) => Err(err),
        }
    }

    /// Go's `Vault.KeepRenewingTokenLease` name.
    #[allow(non_snake_case)]
    pub fn KeepRenewingTokenLease(
        &self,
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), String> {
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err("KeepRenewingTokenLease called from an async runtime; use keep_renewing_token_lease().await".to_string());
        }
        match block_on(self.keep_renewing_token_lease(ctx)) {
            Ok(result) => result,
            Err(err) => Err(err),
        }
    }

    pub fn auth_lease_renewal_active_value(&self) -> f64 {
        self.auth_lease_renewal_active.get()
    }

    pub fn auth_lease_renewal_success_total_value(&self) -> f64 {
        self.auth_lease_renewal_success_total.get()
    }
}

struct ActiveGaugeGuard(Gauge);

impl Drop for ActiveGaugeGuard {
    fn drop(&mut self) {
        self.0.dec();
    }
}

fn duration_string(seconds: u64) -> String {
    let duration = Duration::from_secs(seconds);
    let nanos = duration.as_nanos().min(i64::MAX as u128) as i64;
    go_duration_string(nanos)
}

/// time.Duration.String() for the seconds-only durations used in lease logs.
fn go_duration_string(nanos: i64) -> String {
    if nanos == 0 {
        return "0s".to_string();
    }
    let seconds = nanos / 1_000_000_000;
    let sub = nanos % 1_000_000_000;
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    let secs = seconds % 60;
    let mut out = String::new();
    if hours > 0 {
        out.push_str(&format!("{hours}h{minutes}m"));
    }
    if minutes > 0 {
        out.push_str(&format!("{minutes}m"));
    }
    out.push_str(&format!("{secs}"));
    if sub != 0 {
        let mut frac = format!("{sub:09}");
        while frac.ends_with('0') {
            frac.pop();
        }
        out.push('.');
        out.push_str(&frac);
    }
    out.push('s');
    out
}

fn log_debug(logger: Option<Arc<dyn Logger>>, msg: &str, fields: &[(&str, String)]) {
    if let Some(logger) = logger {
        let mut kvs: Vec<(&str, &str)> = Vec::with_capacity(fields.len() + 1);
        kvs.push(("msg", msg));
        for (key, value) in fields {
            kvs.push((key, value));
        }
        logger.log(LogLevel::Debug, &kvs);
    }
}

fn log_error(logger: Option<Arc<dyn Logger>>, msg: &str, err: &str) {
    if let Some(logger) = logger {
        logger.log(LogLevel::Error, &[("msg", msg), ("err", err)]);
    }
}

fn gauge(name: &str, help: &str) -> Result<Gauge, VaultError> {
    Gauge::with_opts(Opts::new(name, help))
        .map_err(|err| VaultError::Other(format!("creating metric {name}: {err}")))
}

fn counter(name: &str, help: &str) -> Result<Counter, VaultError> {
    Counter::with_opts(Opts::new(name, help))
        .map_err(|err| VaultError::Other(format!("creating metric {name}: {err}")))
}

fn unregistered_gauge(name: &str, help: &str) -> Result<Gauge, VaultError> {
    gauge(name, help)
}

fn unregistered_counter(name: &str, help: &str) -> Result<Counter, VaultError> {
    counter(name, help)
}

fn register<T: prometheus::core::Collector + Clone + 'static>(
    registry: Option<&Registry>,
    metric: &T,
) -> Result<(), VaultError> {
    if let Some(registry) = registry {
        registry
            .register(Box::new(metric.clone()))
            .map_err(|err| VaultError::Other(format!("registering metric: {err}")))?;
    }
    Ok(())
}

/// Runs a future to completion for synchronous callers.
fn block_on<F>(future: F) -> Result<F::Output, String>
where
    F: Future + Send,
    F::Output: Send,
{
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread {
            return std::thread::scope(|scope| {
                match scope.spawn(|| block_on_new_current_thread(future)).join() {
                    Ok(result) => result,
                    Err(_) => Err("vault blocking call panicked".to_string()),
                }
            });
        }
        return Ok(handle.block_on(future));
    }
    block_on_new_current_thread(future)
}

fn block_on_new_current_thread<F>(future: F) -> Result<F::Output, String>
where
    F: Future + Send,
    F::Output: Send,
{
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| format!("failed to build vault runtime: {err}"))?;
    Ok(runtime.block_on(future))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vault::client::KVSecret;
    use serde_json::{Map, Value};
    use std::collections::BTreeMap;
    use std::sync::Arc;

    struct MockValue {
        secret: Option<KVSecret>,
        err: Option<String>,
    }

    struct MockKVStore {
        values: BTreeMap<String, MockValue>,
    }

    fn kv_secret(value: Value) -> Option<KVSecret> {
        let mut data = Map::new();
        data.insert("value".to_string(), value);
        Some(KVSecret {
            data: Some(data),
            ..KVSecret::default()
        })
    }

    impl MockKVStore {
        fn new() -> Self {
            let mut values = BTreeMap::new();
            values.insert(
                "test/secret1".to_string(),
                MockValue {
                    secret: kv_secret(Value::String("foo1".to_string())),
                    err: None,
                },
            );
            values.insert(
                "test/secret2".to_string(),
                MockValue {
                    secret: kv_secret(Value::String("foo2".to_string())),
                    err: None,
                },
            );
            values.insert(
                "test/secret3".to_string(),
                MockValue {
                    secret: None,
                    err: Some("non-existent path".to_string()),
                },
            );
            values.insert(
                "test/secret4".to_string(),
                MockValue {
                    secret: None,
                    err: None,
                },
            );
            values.insert(
                "test/secret5".to_string(),
                MockValue {
                    secret: kv_secret(Value::from(123)),
                    err: None,
                },
            );
            values.insert(
                "test/secret6".to_string(),
                MockValue {
                    secret: kv_secret(Value::Null),
                    err: None,
                },
            );
            Self { values }
        }
    }

    impl SecretsEngine for MockKVStore {
        fn get<'a>(
            &'a self,
            path: &'a str,
        ) -> crate::vault::BoxFuture<'a, Result<Option<KVSecret>, String>> {
            Box::pin(async move {
                let value = self.values.get(path).ok_or_else(|| "missing".to_string())?;
                match &value.err {
                    Some(err) => Err(err.clone()),
                    None => Ok(value.secret.clone()),
                }
            })
        }
    }

    fn mock_vault(mock: MockKVStore) -> Vault {
        let new_gauge = Gauge::with_opts(Opts::new(
            TOKEN_LEASE_RENEWAL_ACTIVE_METRIC,
            "Gauge to check whether token renewal is active or not (0 active, 1 inactive).",
        ));
        let new_renewal_counter = Counter::with_opts(Opts::new(
            TOKEN_LEASE_RENEWAL_SUCCESS_METRIC,
            "Number of successful token lease renewals. Token is renewed as it approaches the end of its ttl.",
        ));
        let new_auth_counter = Counter::with_opts(Opts::new(
            AUTH_SUCCESS_METRIC,
            "Number of successful authentications. Authentication occurs when the token has reached its max_ttl and the lease can no longer be renewed.",
        ));
        Vault {
            kv_store: Arc::new(mock),
            auth: AuthConfig::default(),
            client: None,
            token: Arc::new(Mutex::new(None)),
            logger: None,
            auth_lease_renewal_active: match new_gauge {
                Ok(gauge) => gauge,
                Err(err) => panic!("build gauge: {err}"),
            },
            auth_lease_renewal_success_total: match new_renewal_counter {
                Ok(counter) => counter,
                Err(err) => panic!("build counter: {err}"),
            },
            auth_success_total: match new_auth_counter {
                Ok(counter) => counter,
                Err(err) => panic!("build counter: {err}"),
            },
        }
    }

    // Upstream: pkg/vault/vault_test.go::TestReadSecret
    #[tokio::test]
    async fn test_read_secret() {
        let mock_kv_store = MockKVStore::new();
        let mimir_vault_client = mock_vault(mock_kv_store);

        struct Case {
            name: &'static str,
            path: &'static str,
            expect_error: bool,
            expected_value: &'static str,
            error_msg: &'static str,
        }

        let tests = [
            Case {
                name: "read secret1 with no error",
                path: "test/secret1",
                expect_error: false,
                expected_value: "foo1",
                error_msg: "",
            },
            Case {
                name: "read secret2 with no error",
                path: "test/secret2",
                expect_error: false,
                expected_value: "foo2",
                error_msg: "",
            },
            Case {
                name: "read secret with non-existent path",
                path: "test/secret3",
                expect_error: true,
                expected_value: "",
                error_msg: "unable to read secret from vault",
            },
            Case {
                name: "secret returned is nil",
                path: "test/secret4",
                expect_error: true,
                expected_value: "",
                error_msg: "secret data is nil",
            },
            Case {
                name: "secret data is not a string",
                path: "test/secret5",
                expect_error: true,
                expected_value: "",
                error_msg: "secret data type is not string, found int value: 123",
            },
            Case {
                name: "secret data is nil",
                path: "test/secret6",
                expect_error: true,
                expected_value: "",
                error_msg: "secret data type is not string, found <nil> value: <nil>",
            },
        ];

        for test in tests {
            let secret = mimir_vault_client.read_secret(test.path).await;
            if test.expect_error {
                let err = match secret {
                    Ok(_) => panic!("{}: expected error, got success", test.name),
                    Err(err) => err,
                };
                assert!(
                    err.contains(test.error_msg),
                    "{}: error {:?} does not contain {:?}",
                    test.name,
                    err,
                    test.error_msg
                );
            } else {
                match secret {
                    Ok(secret) => assert_eq!(
                        test.expected_value,
                        String::from_utf8_lossy(&secret),
                        "{}",
                        test.name
                    ),
                    Err(err) => panic!("{}: expected success, got {err}", test.name),
                }
            }
        }
    }

    #[test]
    fn read_secret_sync_uses_same_errors() {
        let vault = mock_vault(MockKVStore::new());
        let value = vault.read_secret_blocking("test/secret1");
        match value {
            Ok(value) => assert_eq!("foo1", String::from_utf8_lossy(&value)),
            Err(err) => panic!("unexpected error: {err}"),
        }
    }

    #[test]
    fn vault_metric_names_match_go() {
        assert_eq!(
            TOKEN_LEASE_RENEWAL_ACTIVE_METRIC,
            "cortex_vault_token_lease_renewal_active"
        );
        assert_eq!(
            TOKEN_LEASE_RENEWAL_SUCCESS_METRIC,
            "cortex_vault_token_lease_renewal_success_total"
        );
        assert_eq!(AUTH_SUCCESS_METRIC, "cortex_vault_auth_success_total");
    }
}

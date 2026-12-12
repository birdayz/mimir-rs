//! Authentication methods for Vault.
//!
//! Ported from github.com/grafana/mimir/pkg/vault/auth.go.

use std::fmt;

use serde_json::{json, Value};

use super::client::{Client, Secret, VaultAuthMethod, VaultError};
use super::config::{
    AuthAppRole, AuthConfig, AuthKubernetes, AuthToken, AuthUserPass, APP_ROLE, KUBERNETES, TOKEN,
    USER_PASS,
};
use super::BoxFuture;

/// api/auth/approle.SecretID.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SecretID {
    pub from_file: String,
    pub from_env: String,
    pub from_string: String,
}

impl SecretID {
    pub fn new(value: impl Into<String>) -> Self {
        Self {
            from_string: value.into(),
            ..Self::default()
        }
    }

    /// approle.SecretID.validate.
    pub fn validate(&self) -> Result<(), String> {
        let sources = [
            !self.from_file.is_empty(),
            !self.from_env.is_empty(),
            !self.from_string.is_empty(),
        ]
        .into_iter()
        .filter(|present| *present)
        .count();
        if sources == 0 {
            return Err(
                "secret ID for AppRole must be provided with a source file, environment variable, or plaintext string"
                    .to_string(),
            );
        }
        if sources > 1 {
            return Err("only one source for the secret ID should be specified".to_string());
        }
        Ok(())
    }
}

/// api/auth/userpass.Password.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Password {
    pub from_file: String,
    pub from_env: String,
    pub from_string: String,
}

impl Password {
    pub fn new(value: impl Into<String>) -> Self {
        Self {
            from_string: value.into(),
            ..Self::default()
        }
    }

    /// userpass.Password.validate.
    pub fn validate(&self) -> Result<(), String> {
        let sources = [
            !self.from_file.is_empty(),
            !self.from_env.is_empty(),
            !self.from_string.is_empty(),
        ]
        .into_iter()
        .filter(|present| *present)
        .count();
        if sources == 0 {
            return Err(
                "password for Userpass auth must be provided with a source file, environment variable, or plaintext string"
                    .to_string(),
            );
        }
        if sources > 1 {
            return Err("only one source for the password should be specified".to_string());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AppRoleAuth {
    pub role_id: String,
    pub secret_id: SecretID,
    pub mount_path: String,
    pub unwrap: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KubernetesAuth {
    pub role_name: String,
    pub mount_path: String,
    pub service_account_token: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UserpassAuth {
    pub username: String,
    pub password: Password,
    pub mount_path: String,
}

/// approle.LoginOption.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppRoleLoginOption {
    MountPath(String),
    WrappingToken,
}

/// kubernetes.LoginOption.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KubernetesLoginOption {
    MountPath(String),
    ServiceAccountToken(String),
    ServiceAccountTokenPath(String),
    ServiceAccountTokenEnv(String),
}

/// userpass.LoginOption.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UserpassLoginOption {
    MountPath(String),
}

/// authFactory from auth.go: constructors are mockable for authenticate tests.
pub trait AuthFactory: Send + Sync {
    fn new_app_role_auth(
        &self,
        role_id: &str,
        secret_id: &SecretID,
        opts: &[AppRoleLoginOption],
    ) -> Result<AppRoleAuth, String>;

    fn new_kubernetes_auth(
        &self,
        role_name: &str,
        opts: &[KubernetesLoginOption],
    ) -> Result<KubernetesAuth, String>;

    fn new_userpass_auth(
        &self,
        username: &str,
        password: &Password,
        opts: &[UserpassLoginOption],
    ) -> Result<UserpassAuth, String>;
}

/// authFactoryReal.
#[derive(Clone, Copy, Debug, Default)]
pub struct AuthFactoryReal;

impl AuthFactoryReal {
    fn read_file(path: &str) -> Result<String, String> {
        let bytes = std::fs::read(path).map_err(|err| err.to_string())?;
        let mut value = String::from_utf8_lossy(&bytes).to_string();
        if value.ends_with('\n') {
            value.pop();
        }
        Ok(value)
    }
}

impl AuthFactory for AuthFactoryReal {
    fn new_app_role_auth(
        &self,
        role_id: &str,
        secret_id: &SecretID,
        opts: &[AppRoleLoginOption],
    ) -> Result<AppRoleAuth, String> {
        if role_id.is_empty() {
            return Err("no role ID provided for login".to_string());
        }
        secret_id
            .validate()
            .map_err(|err| format!("invalid secret ID: {err}"))?;

        let mut auth = AppRoleAuth {
            role_id: role_id.to_string(),
            secret_id: secret_id.clone(),
            mount_path: "approle".to_string(),
            unwrap: false,
        };
        for opt in opts {
            match opt {
                AppRoleLoginOption::MountPath(path) => auth.mount_path = path.clone(),
                AppRoleLoginOption::WrappingToken => auth.unwrap = true,
            }
        }
        Ok(auth)
    }

    fn new_kubernetes_auth(
        &self,
        role_name: &str,
        opts: &[KubernetesLoginOption],
    ) -> Result<KubernetesAuth, String> {
        if role_name.is_empty() {
            return Err("no role name was provided".to_string());
        }
        let mut auth = KubernetesAuth {
            role_name: role_name.to_string(),
            mount_path: "kubernetes".to_string(),
            service_account_token: String::new(),
        };
        for opt in opts {
            match opt {
                KubernetesLoginOption::MountPath(path) => auth.mount_path = path.clone(),
                KubernetesLoginOption::ServiceAccountToken(token) => {
                    auth.service_account_token = token.clone();
                }
                KubernetesLoginOption::ServiceAccountTokenPath(path) => {
                    auth.service_account_token = Self::read_file(path).map_err(|err| {
                        format!("error reading service account token from file: {err}")
                    })?;
                }
                KubernetesLoginOption::ServiceAccountTokenEnv(name) => {
                    let token = std::env::var(name).unwrap_or_default();
                    if token.is_empty() {
                        return Err(
                            "service account token was specified with an environment variable with an empty value"
                                .to_string(),
                        );
                    }
                    auth.service_account_token = token;
                }
            }
        }
        if auth.service_account_token.is_empty() {
            auth.service_account_token = Self::read_file(
                "/var/run/secrets/kubernetes.io/serviceaccount/token",
            )
            .map_err(|err| {
                format!("error reading service account token from default location: {err}")
            })?;
        }
        Ok(auth)
    }

    fn new_userpass_auth(
        &self,
        username: &str,
        password: &Password,
        opts: &[UserpassLoginOption],
    ) -> Result<UserpassAuth, String> {
        if username.is_empty() {
            return Err("no user name provided for login".to_string());
        }
        password
            .validate()
            .map_err(|err| format!("invalid password: {err}"))?;
        let mut auth = UserpassAuth {
            username: username.to_string(),
            password: password.clone(),
            mount_path: "userpass".to_string(),
        };
        for opt in opts {
            match opt {
                UserpassLoginOption::MountPath(path) => auth.mount_path = path.clone(),
            }
        }
        Ok(auth)
    }
}

impl VaultAuthMethod for AppRoleAuth {
    fn login<'a>(
        &'a self,
        client: &'a Client,
    ) -> BoxFuture<'a, Result<Option<Secret>, VaultError>> {
        Box::pin(async move {
            let mut login_data = serde_json::Map::new();
            login_data.insert("role_id".to_string(), json!(self.role_id));

            let secret_id = if !self.secret_id.from_file.is_empty() {
                AuthFactoryReal::read_file(&self.secret_id.from_file)
                    .map_err(|err| VaultError::Other(format!("error reading secret ID: {err}")))?
            } else if !self.secret_id.from_env.is_empty() {
                let value = std::env::var(&self.secret_id.from_env).unwrap_or_default();
                if value.is_empty() {
                    return Err(VaultError::Other(format!(
                        "secret ID was specified with an environment variable {:?} with an empty value",
                        self.secret_id.from_env
                    )));
                }
                value
            } else {
                self.secret_id.from_string.clone()
            };

            if self.unwrap {
                let unwrapped = client
                    .unwrap(&secret_id)
                    .await
                    .map_err(|err| {
                        VaultError::Other(format!(
                            "unable to unwrap response wrapping token: {err}"
                        ))
                    })?
                    .ok_or_else(|| {
                        VaultError::Other(
                            "unable to unwrap response wrapping token: empty response".to_string(),
                        )
                    })?;
                let value = unwrapped
                    .data
                    .as_ref()
                    .and_then(|data| data.get("secret_id"))
                    .cloned()
                    .unwrap_or(Value::Null);
                login_data.insert("secret_id".to_string(), value);
            } else {
                login_data.insert("secret_id".to_string(), json!(secret_id));
            }

            let path = format!("auth/{}/login", self.mount_path);
            client
                .logical_write(&path, &Value::Object(login_data))
                .await
        })
    }
}

impl VaultAuthMethod for KubernetesAuth {
    fn login<'a>(
        &'a self,
        client: &'a Client,
    ) -> BoxFuture<'a, Result<Option<Secret>, VaultError>> {
        Box::pin(async move {
            let body = json!({
                "jwt": self.service_account_token,
                "role": self.role_name,
            });
            let path = format!("auth/{}/login", self.mount_path);
            client.logical_write(&path, &body).await
        })
    }
}

impl VaultAuthMethod for UserpassAuth {
    fn login<'a>(
        &'a self,
        client: &'a Client,
    ) -> BoxFuture<'a, Result<Option<Secret>, VaultError>> {
        Box::pin(async move {
            let password = if !self.password.from_file.is_empty() {
                AuthFactoryReal::read_file(&self.password.from_file)
                    .map_err(|err| VaultError::Other(format!("error reading password: {err}")))?
            } else if !self.password.from_env.is_empty() {
                let value = std::env::var(&self.password.from_env).unwrap_or_default();
                if value.is_empty() {
                    return Err(VaultError::Other(
                        "password was specified with an environment variable with an empty value"
                            .to_string(),
                    ));
                }
                value
            } else {
                self.password.from_string.clone()
            };
            let body = json!({ "password": password });
            let path = format!("auth/{}/login/{}", self.mount_path, self.username);
            client.logical_write(&path, &body).await
        })
    }
}

/// authMethod interface from auth.go.
pub trait AuthMethod {
    fn authenticate<'a>(
        &'a self,
        factory: &'a dyn AuthFactory,
        client: &'a Client,
    ) -> BoxFuture<'a, Result<Option<Secret>, VaultError>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthMethodKind {
    AppRole,
    Kubernetes,
    UserPass,
    Token,
}

impl fmt::Display for AuthMethodKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AppRole => f.write_str(APP_ROLE),
            Self::Kubernetes => f.write_str(KUBERNETES),
            Self::UserPass => f.write_str(USER_PASS),
            Self::Token => f.write_str(TOKEN),
        }
    }
}

impl AuthMethod for AuthAppRole {
    fn authenticate<'a>(
        &'a self,
        factory: &'a dyn AuthFactory,
        client: &'a Client,
    ) -> BoxFuture<'a, Result<Option<Secret>, VaultError>> {
        Box::pin(async move {
            let secret_id = SecretID::new(self.secret_id.as_str());
            let mut opts = Vec::new();
            if self.wrapping_token {
                opts.push(AppRoleLoginOption::WrappingToken);
            }
            if !self.mount_path.is_empty() {
                opts.push(AppRoleLoginOption::MountPath(self.mount_path.clone()));
            }
            let auth = factory
                .new_app_role_auth(&self.role_id, &secret_id, &opts)
                .map_err(|err| {
                    VaultError::Other(format!(
                        "unable to initialize approle authentication: {err}"
                    ))
                })?;
            client.login(&auth).await.map_err(|err| {
                VaultError::Other(format!(
                    "unable to log in with approle authentication: {err}"
                ))
            })
        })
    }
}

impl AuthMethod for AuthKubernetes {
    fn authenticate<'a>(
        &'a self,
        factory: &'a dyn AuthFactory,
        client: &'a Client,
    ) -> BoxFuture<'a, Result<Option<Secret>, VaultError>> {
        Box::pin(async move {
            let mut opts = Vec::new();
            if !self.service_account_token.is_empty() {
                opts.push(KubernetesLoginOption::ServiceAccountToken(
                    self.service_account_token.as_str().to_string(),
                ));
            }
            if !self.service_account_token_path.is_empty() {
                opts.push(KubernetesLoginOption::ServiceAccountTokenPath(
                    self.service_account_token_path.clone(),
                ));
            }
            if !self.mount_path.is_empty() {
                opts.push(KubernetesLoginOption::MountPath(self.mount_path.clone()));
            }
            let auth = factory
                .new_kubernetes_auth(&self.role_name, &opts)
                .map_err(|err| {
                    VaultError::Other(format!(
                        "unable to initialize kubernetes authentication: {err}"
                    ))
                })?;
            client.login(&auth).await.map_err(|err| {
                VaultError::Other(format!(
                    "unable to log in with kubernetes authentication: {err}"
                ))
            })
        })
    }
}

impl AuthMethod for AuthUserPass {
    fn authenticate<'a>(
        &'a self,
        factory: &'a dyn AuthFactory,
        client: &'a Client,
    ) -> BoxFuture<'a, Result<Option<Secret>, VaultError>> {
        Box::pin(async move {
            let mut opts = Vec::new();
            if !self.mount_path.is_empty() {
                opts.push(UserpassLoginOption::MountPath(self.mount_path.clone()));
            }
            let password = Password::new(self.password.as_str());
            let auth = factory
                .new_userpass_auth(&self.username, &password, &opts)
                .map_err(|err| {
                    VaultError::Other(format!(
                        "unable to initialize userpass authentication: {err}"
                    ))
                })?;
            client.login(&auth).await.map_err(|err| {
                VaultError::Other(format!(
                    "unable to log in with userpass authentication: {err}"
                ))
            })
        })
    }
}

impl AuthMethod for AuthToken {
    fn authenticate<'a>(
        &'a self,
        _factory: &'a dyn AuthFactory,
        client: &'a Client,
    ) -> BoxFuture<'a, Result<Option<Secret>, VaultError>> {
        Box::pin(async move {
            client.set_token(self.token.as_str());
            Ok(None)
        })
    }
}

impl AuthConfig {
    /// AuthConfig.authMethod.
    pub fn auth_method(&self) -> Result<AuthMethodKind, String> {
        match self.auth_type.as_str() {
            APP_ROLE => Ok(AuthMethodKind::AppRole),
            KUBERNETES => Ok(AuthMethodKind::Kubernetes),
            USER_PASS => Ok(AuthMethodKind::UserPass),
            TOKEN => Ok(AuthMethodKind::Token),
            _ => Err("unsupported auth method".to_string()),
        }
    }

    /// Go's `AuthConfig.authMethod` name.
    #[allow(non_snake_case)]
    pub fn authMethod(&self) -> Result<AuthMethodKind, String> {
        self.auth_method()
    }

    pub async fn authenticate(
        &self,
        factory: &dyn AuthFactory,
        client: &Client,
    ) -> Result<Option<Secret>, VaultError> {
        match self.auth_method().map_err(VaultError::Other)? {
            AuthMethodKind::AppRole => self.auth_approle.authenticate(factory, client).await,
            AuthMethodKind::Kubernetes => self.auth_kubernetes.authenticate(factory, client).await,
            AuthMethodKind::UserPass => self.auth_user_pass.authenticate(factory, client).await,
            AuthMethodKind::Token => self.auth_token.authenticate(factory, client).await,
        }
    }
}

/// getAuthToken: dispatch to the configured auth method.
pub async fn get_auth_token(
    auth: &AuthConfig,
    factory: &dyn AuthFactory,
    client: &Client,
) -> Result<Option<Secret>, VaultError> {
    auth.authenticate(factory, client).await
}

/// getAuthToken with the real auth factory.
pub async fn get_auth_token_real(
    auth: &AuthConfig,
    client: &Client,
) -> Result<Option<Secret>, VaultError> {
    get_auth_token(auth, &AuthFactoryReal, client).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vault::config::{AuthConfig, Config, SecretValue};
    use parking_lot::Mutex;
    use std::time::Duration;

    #[derive(Debug)]
    enum AuthCall {
        AppRole {
            role_id: String,
            secret_id: SecretID,
            opts: Vec<AppRoleLoginOption>,
        },
        Kubernetes {
            role_name: String,
            opts: Vec<KubernetesLoginOption>,
        },
        Userpass {
            username: String,
            password: Password,
            opts: Vec<UserpassLoginOption>,
        },
    }

    #[derive(Default)]
    struct AuthFactoryMock {
        calls: Mutex<Vec<AuthCall>>,
    }

    impl AuthFactory for AuthFactoryMock {
        fn new_app_role_auth(
            &self,
            role_id: &str,
            secret_id: &SecretID,
            opts: &[AppRoleLoginOption],
        ) -> Result<AppRoleAuth, String> {
            self.calls.lock().push(AuthCall::AppRole {
                role_id: role_id.to_string(),
                secret_id: secret_id.clone(),
                opts: opts.to_vec(),
            });
            Ok(AppRoleAuth::default())
        }

        fn new_kubernetes_auth(
            &self,
            role_name: &str,
            opts: &[KubernetesLoginOption],
        ) -> Result<KubernetesAuth, String> {
            self.calls.lock().push(AuthCall::Kubernetes {
                role_name: role_name.to_string(),
                opts: opts.to_vec(),
            });
            Ok(KubernetesAuth::default())
        }

        fn new_userpass_auth(
            &self,
            username: &str,
            password: &Password,
            opts: &[UserpassLoginOption],
        ) -> Result<UserpassAuth, String> {
            self.calls.lock().push(AuthCall::Userpass {
                username: username.to_string(),
                password: password.clone(),
                opts: opts.to_vec(),
            });
            Ok(UserpassAuth::default())
        }
    }

    fn new_unreachable_client() -> Client {
        let mut client = match Client::new("http://127.0.0.1:0") {
            Ok(client) => client,
            Err(err) => panic!("build client: {err}"),
        };
        client.set_request_timeout(Duration::from_millis(100));
        client
    }

    async fn authenticate(config: &AuthConfig, factory: &AuthFactoryMock) {
        if let Err(err) = config.auth_method() {
            panic!("authMethod failed: {err}");
        }
        let client = new_unreachable_client();
        let _ = config.authenticate(factory, &client).await;
    }

    // Upstream: pkg/vault/auth_test.go::TestAppRoleAuthenticate
    #[tokio::test]
    async fn test_app_role_authenticate() {
        let test_role_id = "testRoleID";
        let test_secret_id = "testSecretID";
        let test_mount_path = "testMountPath";

        let cfg = Config {
            enabled: true,
            auth: AuthConfig {
                auth_type: APP_ROLE.to_string(),
                auth_approle: AuthAppRole {
                    role_id: test_role_id.to_string(),
                    secret_id: SecretValue::with_value(test_secret_id),
                    wrapping_token: true,
                    mount_path: test_mount_path.to_string(),
                },
                ..AuthConfig::default()
            },
            ..Config::default()
        };
        let factory = AuthFactoryMock::default();
        authenticate(&cfg.auth, &factory).await;

        let calls = factory.calls.lock();
        match calls.as_slice() {
            [AuthCall::AppRole {
                role_id,
                secret_id,
                opts,
            }] => {
                assert_eq!(test_role_id, role_id);
                assert_eq!(
                    &SecretID {
                        from_file: String::new(),
                        from_env: String::new(),
                        from_string: test_secret_id.to_string(),
                    },
                    secret_id
                );
                assert_eq!(2, opts.len());
                assert!(opts.iter().all(|opt| matches!(
                    opt,
                    AppRoleLoginOption::MountPath(_) | AppRoleLoginOption::WrappingToken
                )));
            }
            other => panic!("unexpected calls: {other:?}"),
        }
    }

    // Upstream: pkg/vault/auth_test.go::TestAppRoleAuthenticateSingleLoginOption
    #[tokio::test]
    async fn test_app_role_authenticate_single_login_option() {
        let test_role_id = "testRoleID";
        let test_secret_id = "testSecretID";

        let cfg = Config {
            enabled: true,
            auth: AuthConfig {
                auth_type: APP_ROLE.to_string(),
                auth_approle: AuthAppRole {
                    role_id: test_role_id.to_string(),
                    secret_id: SecretValue::with_value(test_secret_id),
                    wrapping_token: true,
                    mount_path: String::new(),
                },
                ..AuthConfig::default()
            },
            ..Config::default()
        };
        let factory = AuthFactoryMock::default();
        authenticate(&cfg.auth, &factory).await;

        let calls = factory.calls.lock();
        match calls.as_slice() {
            [AuthCall::AppRole {
                role_id,
                secret_id,
                opts,
            }] => {
                assert_eq!(test_role_id, role_id);
                assert_eq!(
                    &SecretID {
                        from_file: String::new(),
                        from_env: String::new(),
                        from_string: test_secret_id.to_string(),
                    },
                    secret_id
                );
                assert_eq!(1, opts.len());
                assert!(opts.iter().all(|opt| matches!(
                    opt,
                    AppRoleLoginOption::MountPath(_) | AppRoleLoginOption::WrappingToken
                )));
            }
            other => panic!("unexpected calls: {other:?}"),
        }
    }

    // Upstream: pkg/vault/auth_test.go::TestKubernetesAuthenticate
    #[tokio::test]
    async fn test_kubernetes_authenticate() {
        let test_role_name = "testRoleName";
        let test_token = "testToken";
        let test_path = "testPath";
        let test_mount_path = "testMountPath";

        let cfg = Config {
            enabled: true,
            auth: AuthConfig {
                auth_type: KUBERNETES.to_string(),
                auth_kubernetes: AuthKubernetes {
                    role_name: test_role_name.to_string(),
                    service_account_token: SecretValue::with_value(test_token),
                    service_account_token_path: test_path.to_string(),
                    mount_path: test_mount_path.to_string(),
                },
                ..AuthConfig::default()
            },
            ..Config::default()
        };
        let factory = AuthFactoryMock::default();
        authenticate(&cfg.auth, &factory).await;

        let calls = factory.calls.lock();
        match calls.as_slice() {
            [AuthCall::Kubernetes { role_name, opts }] => {
                assert_eq!(test_role_name, role_name);
                assert_eq!(3, opts.len());
                assert!(opts.iter().all(|opt| matches!(
                    opt,
                    KubernetesLoginOption::ServiceAccountToken(_)
                        | KubernetesLoginOption::ServiceAccountTokenPath(_)
                        | KubernetesLoginOption::MountPath(_)
                )));
            }
            other => panic!("unexpected calls: {other:?}"),
        }
    }

    // Upstream: pkg/vault/auth_test.go::TestKubernetesAuthenticateSingleLoginOption
    #[tokio::test]
    async fn test_kubernetes_authenticate_single_login_option() {
        let test_role_name = "testRoleName";
        let test_token = "testToken";
        let test_mount_path = "testMountPath";

        let cfg = Config {
            enabled: true,
            auth: AuthConfig {
                auth_type: KUBERNETES.to_string(),
                auth_kubernetes: AuthKubernetes {
                    role_name: test_role_name.to_string(),
                    service_account_token: SecretValue::with_value(test_token),
                    service_account_token_path: String::new(),
                    mount_path: test_mount_path.to_string(),
                },
                ..AuthConfig::default()
            },
            ..Config::default()
        };
        let factory = AuthFactoryMock::default();
        authenticate(&cfg.auth, &factory).await;

        let calls = factory.calls.lock();
        match calls.as_slice() {
            [AuthCall::Kubernetes { role_name, opts }] => {
                assert_eq!(test_role_name, role_name);
                assert_eq!(2, opts.len());
                assert!(opts.iter().all(|opt| matches!(
                    opt,
                    KubernetesLoginOption::ServiceAccountToken(_)
                        | KubernetesLoginOption::ServiceAccountTokenPath(_)
                        | KubernetesLoginOption::MountPath(_)
                )));
            }
            other => panic!("unexpected calls: {other:?}"),
        }
    }

    // Upstream: pkg/vault/auth_test.go::TestUserpassAuthenticate
    #[tokio::test]
    async fn test_userpass_authenticate() {
        let test_username = "testUser";
        let test_password = "testPW";
        let test_mount_path = "testMountPath";

        let cfg = Config {
            enabled: true,
            auth: AuthConfig {
                auth_type: USER_PASS.to_string(),
                auth_user_pass: AuthUserPass {
                    username: test_username.to_string(),
                    password: SecretValue::with_value(test_password),
                    mount_path: test_mount_path.to_string(),
                },
                ..AuthConfig::default()
            },
            ..Config::default()
        };
        let factory = AuthFactoryMock::default();
        authenticate(&cfg.auth, &factory).await;

        let calls = factory.calls.lock();
        match calls.as_slice() {
            [AuthCall::Userpass {
                username,
                password,
                opts,
            }] => {
                assert_eq!(test_username, username);
                assert_eq!(test_password, password.from_string);
                assert_eq!(1, opts.len());
                assert!(opts
                    .iter()
                    .all(|opt| matches!(opt, UserpassLoginOption::MountPath(_))));
            }
            other => panic!("unexpected calls: {other:?}"),
        }
    }

    #[test]
    fn auth_method_and_factory_errors_match_go() {
        let mut cfg = AuthConfig::default();
        assert_eq!(
            "unsupported auth method",
            match cfg.auth_method() {
                Ok(_) => panic!("expected error"),
                Err(err) => err,
            }
        );
        cfg.auth_type = TOKEN.to_string();
        assert_eq!(Ok(AuthMethodKind::Token), cfg.auth_method());
        assert_eq!(
            "no role ID provided for login",
            match AuthFactoryReal.new_app_role_auth("", &SecretID::new("x"), &[]) {
                Ok(_) => panic!("expected error"),
                Err(err) => err,
            }
        );
        assert_eq!(
            "no role name was provided",
            match AuthFactoryReal.new_kubernetes_auth("", &[]) {
                Ok(_) => panic!("expected error"),
                Err(err) => err,
            }
        );
        assert_eq!(
            "no user name provided for login",
            match AuthFactoryReal.new_userpass_auth("", &Password::new("x"), &[]) {
                Ok(_) => panic!("expected error"),
                Err(err) => err,
            }
        );
    }
}

//! Notification pipeline and receiver integrations.
//!
//! Ported from Prometheus Alertmanager's notify package and receiver
//! implementations. The HTTP integrations expose their exact JSON payload
//! structures and share retry/rate-limit/dedup stages.

use crate::config::{
    DiscordConfig, EmailConfig, HttpConfig, IncidentioConfig, JiraConfig, MSTeamsConfig,
    MSTeamsV2Config, MattermostConfig, OpsGenieConfig, PagerdutyConfig, PushoverConfig, Receiver,
    RocketchatConfig, SlackConfig, SnsConfig, TelegramConfig, VictorOpsConfig, WebexConfig,
    WebhookConfig, WechatConfig,
};
pub use crate::provider::Alert;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use reqwest::Client;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub type Result<T> = std::result::Result<T, NotifyError>;

/// Outbound HTTP client used by receiver integrations. Direct clients preserve
/// the pre-firewall behavior; firewalled clients validate the target and every
/// DNS answer before a connection can be made; configured clients additionally
/// apply an integration's `http_config` (auth, headers, TLS, proxy, redirects).
#[derive(Clone)]
pub enum ReceiverClient {
    Direct(Client),
    Firewall(crate::firewall::FirewallClient),
    Configured(Arc<ConfiguredClient>),
}

impl Default for ReceiverClient {
    /// Like Go's default `http_config`: no proxy unless `proxy_from_environment`. A plain
    /// `reqwest::Client::new()` would pick up HTTP(S)_PROXY from the environment.
    fn default() -> Self {
        Self::Direct(
            Client::builder()
                .no_proxy()
                .build()
                .expect("build default receiver HTTP client"),
        )
    }
}

impl ReceiverClient {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn firewalled(policy: crate::firewall::ReceiverFirewallPolicy) -> Result<Self> {
        Ok(Self::Firewall(crate::firewall::FirewallClient::new(
            policy,
        )?))
    }

    pub fn firewalled_with(provider: crate::firewall::FirewallPolicyProvider) -> Result<Self> {
        Ok(Self::Firewall(
            crate::firewall::FirewallClient::with_provider(provider)?,
        ))
    }

    /// Go `commoncfg.NewClientFromConfig` plus the Mimir firewall dialer. A missing
    /// `http_config` behaves like the default one: no proxy unless
    /// `proxy_from_environment`, redirects followed, HTTP/2 enabled.
    pub fn from_http_config(
        cfg: Option<&HttpConfig>,
        firewall: Option<crate::firewall::FirewallPolicyProvider>,
    ) -> Result<Self> {
        let default = HttpConfig::default();
        let cfg = cfg.unwrap_or(&default);
        cfg.validate()
            .map_err(|e| NotifyError::Failed(format!("invalid http_config: {e}")))?;
        let params = ClientParams {
            tls: &cfg.tls_config,
            proxy_url: cfg.proxy_url.as_ref().map(|u| u.0.as_str()),
            no_proxy: &cfg.no_proxy,
            proxy_from_environment: cfg.proxy_from_environment,
            proxy_connect_header: &cfg.proxy_connect_header,
            follow_redirects: cfg.follow_redirects,
            enable_http2: cfg.enable_http2,
        };
        let base = BaseClient::build(&params, firewall.as_ref())?;
        let auth = HttpAuth::from_config(cfg, firewall.as_ref())?;
        Ok(Self::Configured(Arc::new(ConfiguredClient { base, auth })))
    }

    async fn request(
        &self,
        method: reqwest::Method,
        url: &str,
        authorization: bool,
    ) -> Result<reqwest::RequestBuilder> {
        let req = match self {
            Self::Direct(client) => client.request(method, url),
            Self::Firewall(client) => client.request(method, url).await?,
            Self::Configured(configured) => {
                let request = configured.base.request(method, url).await?;
                configured.auth.apply(request, authorization).await?
            }
        };
        Ok(req)
    }

    pub async fn post(&self, url: &str) -> Result<reqwest::RequestBuilder> {
        self.request(reqwest::Method::POST, url, true).await
    }

    pub async fn get(&self, url: &str) -> Result<reqwest::RequestBuilder> {
        self.request(reqwest::Method::GET, url, true).await
    }

    pub async fn put(&self, url: &str) -> Result<reqwest::RequestBuilder> {
        self.request(reqwest::Method::PUT, url, true).await
    }

    /// For requests that carry their own `Authorization` header: Go's credential
    /// round trippers leave a request that already has one untouched.
    pub async fn post_without_authorization(&self, url: &str) -> Result<reqwest::RequestBuilder> {
        self.request(reqwest::Method::POST, url, false).await
    }

    pub async fn get_without_authorization(&self, url: &str) -> Result<reqwest::RequestBuilder> {
        self.request(reqwest::Method::GET, url, false).await
    }

    pub async fn put_without_authorization(&self, url: &str) -> Result<reqwest::RequestBuilder> {
        self.request(reqwest::Method::PUT, url, false).await
    }
}

pub struct ConfiguredClient {
    base: BaseClient,
    auth: HttpAuth,
}

mod transport;
use transport::{client_build_error, BaseClient, ClientParams};

/// Go `commoncfg.SecretReader`: inline text, a file re-read (and trimmed) on every
/// fetch, or nothing.
#[derive(Clone)]
enum SecretSource {
    Empty,
    Inline(String),
    File(String),
}

impl SecretSource {
    fn new(text: &str, file: &str, reference: &str) -> Result<Self> {
        if !text.is_empty() {
            Ok(Self::Inline(text.into()))
        } else if !file.is_empty() {
            Ok(Self::File(file.into()))
        } else if !reference.is_empty() {
            Err(NotifyError::Failed(
                "cannot use secret ref without manager".into(),
            ))
        } else {
            Ok(Self::Empty)
        }
    }

    async fn fetch(&self) -> Result<String> {
        match self {
            Self::Empty => Ok(String::new()),
            Self::Inline(text) => Ok(text.clone()),
            Self::File(path) => tokio::fs::read_to_string(path)
                .await
                .map(|text| text.trim().to_string())
                .map_err(|e| NotifyError::Recoverable(format!("unable to read file {path}: {e}"))),
        }
    }
}

#[derive(Clone)]
enum AuthKind {
    None,
    Authorization {
        auth_type: String,
        credentials: SecretSource,
    },
    Basic {
        username: SecretSource,
        password: SecretSource,
    },
    OAuth2(Arc<OAuth2Provider>),
}

struct HttpAuth {
    kind: AuthKind,
    headers: Vec<(String, SecretSource)>,
}

impl HttpAuth {
    fn from_config(
        cfg: &HttpConfig,
        firewall: Option<&crate::firewall::FirewallPolicyProvider>,
    ) -> Result<Self> {
        let kind = if let Some(a) = &cfg.authorization {
            let auth_type = match a.r#type.trim() {
                "" => "Bearer".to_string(),
                other => other.to_string(),
            };
            AuthKind::Authorization {
                auth_type,
                credentials: SecretSource::new(
                    a.credentials.expose(),
                    &a.credentials_file,
                    &a.credentials_ref,
                )?,
            }
        } else if !cfg.bearer_token.is_empty() || !cfg.bearer_token_file.is_empty() {
            AuthKind::Authorization {
                auth_type: "Bearer".into(),
                credentials: SecretSource::new(
                    cfg.bearer_token.expose(),
                    &cfg.bearer_token_file,
                    "",
                )?,
            }
        } else if let Some(b) = &cfg.basic_auth {
            AuthKind::Basic {
                username: SecretSource::new(&b.username, &b.username_file, &b.username_ref)?,
                password: SecretSource::new(
                    b.password.expose(),
                    &b.password_file,
                    &b.password_ref,
                )?,
            }
        } else if let Some(o) = &cfg.oauth2 {
            AuthKind::OAuth2(Arc::new(OAuth2Provider::new(o, firewall)?))
        } else {
            AuthKind::None
        };
        let mut headers = Vec::new();
        for (name, header) in cfg.http_headers.iter().flatten() {
            reqwest::header::HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
                client_build_error(&format!("invalid http_headers name {name:?}"), e)
            })?;
            for value in &header.values {
                headers.push((name.clone(), SecretSource::Inline(value.clone())));
            }
            for secret in &header.secrets {
                headers.push((
                    name.clone(),
                    SecretSource::Inline(secret.expose().to_string()),
                ));
            }
            for file in &header.files {
                headers.push((name.clone(), SecretSource::File(file.clone())));
            }
        }
        Ok(Self { kind, headers })
    }

    async fn apply(
        &self,
        mut request: reqwest::RequestBuilder,
        authorization: bool,
    ) -> Result<reqwest::RequestBuilder> {
        for (name, source) in &self.headers {
            request = request.header(name.as_str(), source.fetch().await?);
        }
        if !authorization {
            return Ok(request);
        }
        match &self.kind {
            AuthKind::None => Ok(request),
            AuthKind::Authorization {
                auth_type,
                credentials,
            } => {
                let credentials = credentials.fetch().await?;
                Ok(request.header(
                    reqwest::header::AUTHORIZATION,
                    format!("{auth_type} {credentials}"),
                ))
            }
            AuthKind::Basic { username, password } => {
                let username = username.fetch().await?;
                let password = password.fetch().await?;
                Ok(request.basic_auth(username, Some(password)))
            }
            AuthKind::OAuth2(provider) => {
                let (token_type, token) = provider.token().await?;
                Ok(request.header(
                    reqwest::header::AUTHORIZATION,
                    format!("{token_type} {token}"),
                ))
            }
        }
    }
}

struct CachedToken {
    credential: String,
    token_type: String,
    access_token: String,
    expires_at: Option<std::time::Instant>,
}

#[derive(serde::Deserialize)]
struct OAuth2TokenResponse {
    #[serde(default)]
    access_token: String,
    #[serde(default)]
    token_type: String,
    #[serde(default)]
    expires_in: Option<Value>,
    #[serde(default)]
    error: String,
}

struct JwtGrant {
    key: SecretSource,
    key_id: String,
    algorithm: &'static dyn ring::signature::RsaEncoding,
    algorithm_name: &'static str,
    iss: String,
    subject: String,
    audience: String,
    claims: BTreeMap<String, Value>,
}

enum Grant {
    ClientCredentials {
        client_id: String,
        client_secret: SecretSource,
    },
    JwtBearer(JwtGrant),
}

/// Go `clientcredentials.Config` and `JwtGrantTypeConfig` token sources with the
/// `oauth2` package's 10s expiry delta.
struct OAuth2Provider {
    grant: Grant,
    scopes: Vec<String>,
    token_url: String,
    endpoint_params: BTreeMap<String, String>,
    base: BaseClient,
    cache: tokio::sync::Mutex<Option<CachedToken>>,
}

const OAUTH2_EXPIRY_DELTA: Duration = Duration::from_secs(10);
const OAUTH2_MAX_RESPONSE_BYTES: usize = 1 << 20;

fn query_escape(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

/// Go reads token responses through `io.LimitReader(r.Body, 1<<20)`.
async fn read_limited(mut response: reqwest::Response, limit: usize) -> reqwest::Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        let room = limit - body.len();
        body.extend_from_slice(&chunk[..chunk.len().min(room)]);
        if body.len() >= limit {
            break;
        }
    }
    Ok(body)
}

fn base64url(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

impl JwtGrant {
    fn new(cfg: &crate::config::OAuth2) -> Result<Self> {
        let (algorithm, algorithm_name): (&'static dyn ring::signature::RsaEncoding, &'static str) =
            match cfg.signature_algorithm.as_str() {
                "RS384" => (&ring::signature::RSA_PKCS1_SHA384, "RS384"),
                "RS512" => (&ring::signature::RSA_PKCS1_SHA512, "RS512"),
                _ => (&ring::signature::RSA_PKCS1_SHA256, "RS256"),
            };
        Ok(Self {
            key: SecretSource::new(
                cfg.client_certificate_key.expose(),
                &cfg.client_certificate_key_file,
                &cfg.client_certificate_key_ref,
            )?,
            key_id: cfg.client_certificate_key_id.clone(),
            algorithm,
            algorithm_name,
            iss: if cfg.iss.is_empty() {
                cfg.client_id.clone()
            } else {
                cfg.iss.clone()
            },
            subject: cfg.client_id.clone(),
            audience: if cfg.audience.is_empty() {
                cfg.token_url.clone()
            } else {
                cfg.audience.clone()
            },
            claims: cfg.claims.clone(),
        })
    }

    fn assertion(&self, pem: &str, scopes: &str) -> Result<String> {
        use rustls::pki_types::{pem::PemObject as _, PrivateKeyDer};
        let der = PrivateKeyDer::from_pem_slice(pem.as_bytes()).map_err(|e| {
            NotifyError::Failed(format!("oauth2: unable to parse private key: {e}"))
        })?;
        let key = match &der {
            PrivateKeyDer::Pkcs1(k) => ring::signature::RsaKeyPair::from_der(k.secret_pkcs1_der()),
            PrivateKeyDer::Pkcs8(k) => {
                ring::signature::RsaKeyPair::from_pkcs8(k.secret_pkcs8_der())
            }
            _ => {
                return Err(NotifyError::Failed(
                    "oauth2: key is of invalid type, an RSA private key is required".into(),
                ))
            }
        }
        .map_err(|e| NotifyError::Failed(format!("oauth2: unable to parse private key: {e}")))?;

        let now = Utc::now().timestamp();
        let mut claims = serde_json::Map::new();
        claims.insert("iss".into(), json!(self.iss));
        claims.insert("sub".into(), json!(self.subject));
        claims.insert("jti".into(), json!(uuid::Uuid::new_v4().to_string()));
        claims.insert("aud".into(), json!(self.audience));
        claims.insert("iat".into(), json!(now));
        claims.insert("exp".into(), json!(now + 600));
        if !scopes.is_empty() {
            claims.insert("scope".into(), json!(scopes));
        }
        for (name, value) in &self.claims {
            claims.insert(name.clone(), value.clone());
        }
        let mut header = serde_json::Map::new();
        header.insert("alg".into(), json!(self.algorithm_name));
        header.insert("typ".into(), json!("JWT"));
        if !self.key_id.is_empty() {
            header.insert("kid".into(), json!(self.key_id));
        }
        let signing_input = format!(
            "{}.{}",
            base64url(
                &serde_json::to_vec(&header).map_err(|e| NotifyError::Failed(e.to_string()))?
            ),
            base64url(
                &serde_json::to_vec(&claims).map_err(|e| NotifyError::Failed(e.to_string()))?
            ),
        );
        let mut signature = vec![0u8; key.public().modulus_len()];
        key.sign(
            self.algorithm,
            &ring::rand::SystemRandom::new(),
            signing_input.as_bytes(),
            &mut signature,
        )
        .map_err(|e| NotifyError::Failed(format!("oauth2: unable to sign assertion: {e}")))?;
        Ok(format!("{signing_input}.{}", base64url(&signature)))
    }
}

impl OAuth2Provider {
    fn new(
        cfg: &crate::config::OAuth2,
        firewall: Option<&crate::firewall::FirewallPolicyProvider>,
    ) -> Result<Self> {
        let params = ClientParams {
            tls: &cfg.tls_config,
            proxy_url: cfg.proxy_url.as_ref().map(|u| u.0.as_str()),
            no_proxy: &cfg.no_proxy,
            proxy_from_environment: cfg.proxy_from_environment,
            proxy_connect_header: &cfg.proxy_connect_header,
            follow_redirects: true,
            enable_http2: true,
        };
        let grant = if cfg.grant_type == crate::config::GRANT_TYPE_JWT_BEARER {
            Grant::JwtBearer(JwtGrant::new(cfg)?)
        } else {
            Grant::ClientCredentials {
                client_id: cfg.client_id.clone(),
                client_secret: SecretSource::new(
                    cfg.client_secret.expose(),
                    &cfg.client_secret_file,
                    &cfg.client_secret_ref,
                )?,
            }
        };
        Ok(Self {
            grant,
            scopes: cfg.scopes.clone(),
            token_url: cfg.token_url.clone(),
            endpoint_params: cfg.endpoint_params.clone(),
            base: BaseClient::build(&params, firewall)?,
            cache: tokio::sync::Mutex::new(None),
        })
    }

    /// Go's `oauth2RoundTripper` reads a mutable credential before every
    /// request and rebuilds its token source when it changed.
    async fn credential(&self) -> Result<String> {
        match &self.grant {
            Grant::ClientCredentials { client_secret, .. } => client_secret.fetch().await,
            Grant::JwtBearer(jwt) => jwt.key.fetch().await,
        }
    }

    async fn token(&self) -> Result<(String, String)> {
        let credential = self.credential().await?;
        let mut cache = self.cache.lock().await;
        if let Some(token) = cache.as_ref() {
            let valid = token.credential == credential
                && match token.expires_at {
                    None => true,
                    Some(expires_at) => std::time::Instant::now() < expires_at,
                };
            if valid {
                return Ok((token.token_type.clone(), token.access_token.clone()));
            }
        }
        let fresh = self.fetch(credential).await?;
        let out = (fresh.token_type.clone(), fresh.access_token.clone());
        *cache = Some(fresh);
        Ok(out)
    }

    async fn fetch(&self, credential: String) -> Result<CachedToken> {
        match &self.grant {
            Grant::JwtBearer(jwt) => {
                let scopes = self.scopes.join(" ");
                let assertion = jwt.assertion(&credential, &scopes)?;
                let form_body = {
                    let mut form = url::form_urlencoded::Serializer::new(String::new());
                    form.append_pair("grant_type", crate::config::GRANT_TYPE_JWT_BEARER);
                    form.append_pair("assertion", &assertion);
                    if !scopes.is_empty() {
                        form.append_pair("scope", &scopes);
                    }
                    for (key, value) in &self.endpoint_params {
                        if key != "grant_type"
                            && (key == "assertion" || (key == "scope" && !scopes.is_empty()))
                        {
                            return Err(NotifyError::Failed(format!(
                                "oauth2: cannot overwrite parameter {key:?}"
                            )));
                        }
                        form.append_pair(key, value);
                    }
                    form.finish()
                };
                let request = self
                    .base
                    .request(reqwest::Method::POST, &self.token_url)
                    .await?
                    .header(
                        reqwest::header::CONTENT_TYPE,
                        "application/x-www-form-urlencoded",
                    )
                    .body(form_body);
                self.send(request, credential).await
            }
            Grant::ClientCredentials { client_id, .. } => {
                let mut last_error = None;
                for credentials_in_params in [false, true] {
                    match self
                        .fetch_once(client_id, &credential, credentials_in_params)
                        .await
                    {
                        Ok(token) => return Ok(token),
                        Err(e) => last_error = Some(e),
                    }
                }
                Err(last_error
                    .unwrap_or_else(|| NotifyError::Failed("oauth2: cannot fetch token".into())))
            }
        }
    }

    async fn fetch_once(
        &self,
        client_id: &str,
        secret: &str,
        credentials_in_params: bool,
    ) -> Result<CachedToken> {
        let form_body = {
            let mut form = url::form_urlencoded::Serializer::new(String::new());
            form.append_pair("grant_type", "client_credentials");
            if !self.scopes.is_empty() {
                form.append_pair("scope", &self.scopes.join(" "));
            }
            for (key, value) in &self.endpoint_params {
                if key == "grant_type" || key == "scope" {
                    return Err(NotifyError::Failed(format!(
                        "oauth2: cannot overwrite parameter {key:?}"
                    )));
                }
                form.append_pair(key, value);
            }
            if credentials_in_params {
                form.append_pair("client_id", client_id);
                if !secret.is_empty() {
                    form.append_pair("client_secret", secret);
                }
            }
            form.finish()
        };
        let mut request = self
            .base
            .request(reqwest::Method::POST, &self.token_url)
            .await?
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(form_body);
        if !credentials_in_params {
            request = request.basic_auth(query_escape(client_id), Some(query_escape(secret)));
        }
        self.send(request, secret.to_string()).await
    }

    async fn send(
        &self,
        request: reqwest::RequestBuilder,
        credential: String,
    ) -> Result<CachedToken> {
        let response = request.send().await.map_err(|e| {
            NotifyError::Recoverable(redact_url(&format!("oauth2: cannot fetch token: {e}")))
        })?;
        let status = response.status();
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|v| {
                v.split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase()
            })
            .unwrap_or_default();
        let body = read_limited(response, OAUTH2_MAX_RESPONSE_BYTES)
            .await
            .map_err(|e| {
                NotifyError::Recoverable(redact_url(&format!("oauth2: cannot fetch token: {e}")))
            })?;
        let retrieve_error = |code: &str| {
            NotifyError::Recoverable(format!(
                "oauth2: cannot fetch token: {status}\nResponse: {}{}",
                String::from_utf8_lossy(&body),
                if code.is_empty() {
                    String::new()
                } else {
                    format!("\nError: {code}")
                }
            ))
        };
        let parsed = if matches!(
            content_type.as_str(),
            "application/x-www-form-urlencoded" | "text/plain"
        ) {
            let values: BTreeMap<String, String> = url::form_urlencoded::parse(&body)
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect();
            OAuth2TokenResponse {
                access_token: values.get("access_token").cloned().unwrap_or_default(),
                token_type: values.get("token_type").cloned().unwrap_or_default(),
                expires_in: values.get("expires_in").map(|v| Value::String(v.clone())),
                error: values.get("error").cloned().unwrap_or_default(),
            }
        } else {
            match serde_json::from_slice::<OAuth2TokenResponse>(&body) {
                Ok(parsed) => parsed,
                Err(_) if !status.is_success() => return Err(retrieve_error("")),
                Err(e) => {
                    return Err(NotifyError::Failed(format!(
                        "oauth2: cannot parse json: {e}"
                    )));
                }
            }
        };
        if !status.is_success() || !parsed.error.is_empty() {
            return Err(retrieve_error(&parsed.error));
        }
        if parsed.access_token.is_empty() {
            return Err(NotifyError::Failed(
                "oauth2: server response missing access_token".into(),
            ));
        }
        let token_type = match parsed.token_type.to_ascii_lowercase().as_str() {
            "" | "bearer" => "Bearer".to_string(),
            "mac" => "MAC".to_string(),
            "basic" => "Basic".to_string(),
            _ => parsed.token_type,
        };
        let expires_in = parsed.expires_in.and_then(|v| match v {
            Value::Number(n) => n.as_i64(),
            Value::String(s) => s.parse().ok(),
            _ => None,
        });
        let expires_at = expires_in
            .filter(|secs| *secs > 0)
            .and_then(|secs| {
                std::time::Instant::now().checked_add(Duration::from_secs(secs as u64))
            })
            .and_then(|at| at.checked_sub(OAUTH2_EXPIRY_DELTA));
        Ok(CachedToken {
            credential,
            token_type,
            access_token: parsed.access_token,
            expires_at,
        })
    }
}

#[derive(Debug, thiserror::Error, Clone)]
pub enum NotifyError {
    #[error("failed to notify due to rate limits")]
    RateLimited,
    #[error("notification failed: {0}")]
    Failed(String),
    #[error("recoverable notification failure: {0}")]
    Recoverable(String),
    #[error("missing context value: {0}")]
    MissingContext(String),
    #[error("notification timed out")]
    Timeout,
}
impl NotifyError {
    pub fn recoverable(&self) -> bool {
        matches!(self, Self::Recoverable(_) | Self::Timeout)
    }
}

#[async_trait]
pub trait Notifier: Send + Sync {
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool>;
    fn send_resolved(&self) -> bool {
        true
    }
}

/// A notifier plus its receiver/integration identity.
#[derive(Clone)]
pub struct Integration {
    pub name: String,
    pub index: usize,
    pub receiver: String,
    pub send_resolved: bool,
    notifier: Arc<dyn Notifier>,
}
impl Integration {
    pub fn new(
        name: impl Into<String>,
        index: usize,
        receiver: impl Into<String>,
        send_resolved: bool,
        notifier: Arc<dyn Notifier>,
    ) -> Self {
        Self {
            name: name.into(),
            index,
            receiver: receiver.into(),
            send_resolved,
            notifier,
        }
    }
    /// Go `wrapNotifier`: replace the notifier with a wrapped one.
    pub fn wrap_notifier(mut self, f: impl FnOnce(Arc<dyn Notifier>) -> Arc<dyn Notifier>) -> Self {
        self.notifier = f(self.notifier);
        self
    }
    pub async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        self.notifier.notify(ctx, alerts).await
    }
}
impl std::fmt::Debug for Integration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}[{}]", self.name, self.index)
    }
}

/// Data exposed to templates and webhook payloads, matching template.Data.
#[derive(Debug, Clone, Serialize)]
pub struct TemplateData {
    pub receiver: String,
    pub status: String,
    pub alerts: Vec<TemplateAlert>,
    #[serde(rename = "notification_reason")]
    pub notification_reason: String,
    #[serde(rename = "groupLabels")]
    pub group_labels: BTreeMap<String, String>,
    #[serde(rename = "commonLabels")]
    pub common_labels: BTreeMap<String, String>,
    #[serde(rename = "commonAnnotations")]
    pub common_annotations: BTreeMap<String, String>,
    #[serde(rename = "routeLabels")]
    pub route_labels: BTreeMap<String, String>,
    #[serde(rename = "externalURL")]
    pub external_url: String,
}
#[derive(Debug, Clone)]
pub struct TemplateAlert {
    pub status: String,
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
    pub starts_at: DateTime<Utc>,
    pub ends_at: DateTime<Utc>,
    pub generator_url: String,
    pub fingerprint: String,
}
impl Serialize for TemplateAlert {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut st = s.serialize_struct("Alert", 7)?;
        st.serialize_field("status", &self.status)?;
        st.serialize_field("labels", &self.labels)?;
        st.serialize_field("annotations", &self.annotations)?;
        st.serialize_field("startsAt", &crate::util::go_time_json(&self.starts_at))?;
        st.serialize_field("endsAt", &crate::util::go_time_json(&self.ends_at))?;
        st.serialize_field("generatorURL", &self.generator_url)?;
        st.serialize_field("fingerprint", &self.fingerprint)?;
        st.end()
    }
}
impl TemplateData {
    pub fn new(
        receiver: impl Into<String>,
        group_labels: BTreeMap<String, String>,
        external_url: impl Into<String>,
        alerts: &[Alert],
    ) -> Self {
        let now = Utc::now();
        let mut firing = 0;
        let mut common_labels = alerts.first().map(|a| a.labels.clone()).unwrap_or_default();
        let mut common_annotations = alerts
            .first()
            .map(|a| a.annotations.clone())
            .unwrap_or_default();
        let ta: Vec<_> = alerts
            .iter()
            .map(|a| {
                // Go's Alert.ResolvedAt treats an explicit zero EndsAt as
                // "not resolved", so a zero-time ends_at is still firing.
                let resolved = !crate::util::is_go_zero_time(a.ends_at) && a.ends_at <= now;
                if !resolved {
                    firing += 1;
                }
                for k in common_labels.keys().cloned().collect::<Vec<_>>() {
                    if a.labels.get(&k) != common_labels.get(&k) {
                        common_labels.remove(&k);
                    }
                }
                for k in common_annotations.keys().cloned().collect::<Vec<_>>() {
                    if a.annotations.get(&k) != common_annotations.get(&k) {
                        common_annotations.remove(&k);
                    }
                }
                TemplateAlert {
                    status: if resolved {
                        "resolved".into()
                    } else {
                        "firing".into()
                    },
                    labels: a.labels.clone(),
                    annotations: a.annotations.clone(),
                    starts_at: a.starts_at,
                    // Go aggrGroup.flush clears EndsAt on every alert that
                    // is still firing.
                    ends_at: if resolved {
                        a.ends_at
                    } else {
                        crate::util::go_zero_time()
                    },
                    generator_url: a.generator_url.clone(),
                    fingerprint: a.fingerprint().to_string(),
                }
            })
            .collect();
        let receiver = receiver.into();
        Self {
            receiver: crate::util::go_quote_meta(&receiver),
            status: if firing == alerts.len() {
                "firing".into()
            } else if firing == 0 {
                "resolved".into()
            } else {
                "firing".into()
            },
            alerts: ta,
            notification_reason: "unknown".into(),
            group_labels,
            common_labels,
            common_annotations,
            route_labels: BTreeMap::new(),
            external_url: external_url.into(),
        }
    }
    pub fn firing(&self) -> Vec<TemplateAlert> {
        self.alerts
            .iter()
            .filter(|a| a.status == "firing")
            .cloned()
            .collect()
    }
    pub fn resolved(&self) -> Vec<TemplateAlert> {
        self.alerts
            .iter()
            .filter(|a| a.status == "resolved")
            .cloned()
            .collect()
    }
}

pub trait TemplateRenderer: Send + Sync {
    /// Go `ExecuteTextString`; template errors are reported, never swallowed.
    fn try_render(&self, text: &str, data: &TemplateData) -> std::result::Result<String, String>;
    /// Go `ExecuteHTMLString`.
    fn try_render_html(
        &self,
        text: &str,
        data: &TemplateData,
    ) -> std::result::Result<String, String> {
        self.try_render(text, data)
    }
}
#[derive(Debug, Default, Clone)]
pub struct PlainTemplate;
impl TemplateRenderer for PlainTemplate {
    fn try_render(&self, text: &str, _data: &TemplateData) -> std::result::Result<String, String> {
        Ok(text.into())
    }
}

/// Renderer backed by Alertmanager's real template engine.
#[derive(Clone)]
pub struct AlertmanagerTemplate {
    pub template: Arc<crate::template::Template>,
}
impl AlertmanagerTemplate {
    pub fn new(template: crate::template::Template) -> Self {
        Self {
            template: Arc::new(template),
        }
    }
}
impl From<&TemplateData> for crate::template::Data {
    fn from(d: &TemplateData) -> Self {
        let alerts = d
            .alerts
            .iter()
            .map(|a| crate::template::Alert {
                status: a.status.clone(),
                labels: crate::template::KV(a.labels.clone()),
                annotations: crate::template::KV(a.annotations.clone()),
                starts_at: a.starts_at,
                ends_at: a.ends_at,
                generator_url: a.generator_url.clone(),
                fingerprint: a.fingerprint.clone(),
            })
            .collect();
        Self {
            receiver: d.receiver.clone(),
            status: d.status.clone(),
            alerts: crate::template::Alerts(alerts),
            notification_reason: d.notification_reason.clone(),
            group_labels: crate::template::KV(d.group_labels.clone()),
            common_labels: crate::template::KV(d.common_labels.clone()),
            common_annotations: crate::template::KV(d.common_annotations.clone()),
            route_labels: crate::template::KV(d.route_labels.clone()),
            external_url: d.external_url.clone(),
            route_labels_rendered: true,
        }
    }
}
impl TemplateRenderer for AlertmanagerTemplate {
    fn try_render(&self, text: &str, data: &TemplateData) -> std::result::Result<String, String> {
        self.template
            .execute_text_string(text, &data.into())
            .map_err(|e| e.to_string())
    }
    fn try_render_html(
        &self,
        text: &str,
        data: &TemplateData,
    ) -> std::result::Result<String, String> {
        self.template
            .execute_html_string(text, &data.into())
            .map_err(|e| e.to_string())
    }
}

/// Context for one notification attempt.
#[derive(Clone)]
pub struct NotifyContext {
    pub group_key: String,
    pub receiver: String,
    pub group_labels: BTreeMap<String, String>,
    pub route_labels: BTreeMap<String, String>,
    pub external_url: String,
    pub notification_reason: String,
    pub renderer: Arc<dyn TemplateRenderer>,
    pub now: DateTime<Utc>,
}
impl NotifyContext {
    pub fn new(group_key: impl Into<String>, receiver: impl Into<String>) -> Self {
        Self {
            group_key: group_key.into(),
            receiver: receiver.into(),
            group_labels: BTreeMap::new(),
            route_labels: BTreeMap::new(),
            external_url: String::new(),
            notification_reason: "unknown".into(),
            renderer: Arc::new(PlainTemplate),
            now: Utc::now(),
        }
    }
    pub fn data(&self, alerts: &[Alert]) -> TemplateData {
        let mut d = TemplateData::new(
            self.receiver.clone(),
            self.group_labels.clone(),
            self.external_url.clone(),
            alerts,
        );
        d.route_labels = self.route_labels.clone();
        d.notification_reason = self.notification_reason.clone();
        d
    }
}

/// Go `notify.TmplText` / `notify.TmplHTML`: the first template error is
/// sticky, later calls return "" and the notifier aborts through [`Tmpl::check`]
/// before anything is sent.
struct Tmpl<'a> {
    ctx: &'a NotifyContext,
    data: &'a TemplateData,
    err: parking_lot::Mutex<Option<String>>,
}
impl<'a> Tmpl<'a> {
    fn new(ctx: &'a NotifyContext, data: &'a TemplateData) -> Self {
        Self {
            ctx,
            data,
            err: parking_lot::Mutex::new(None),
        }
    }
    fn text(&self, text: &str) -> String {
        self.run(|| self.ctx.renderer.try_render(text, self.data))
    }
    fn html(&self, text: &str) -> String {
        self.run(|| self.ctx.renderer.try_render_html(text, self.data))
    }
    fn run(&self, f: impl FnOnce() -> std::result::Result<String, String>) -> String {
        let mut err = self.err.lock();
        if err.is_some() {
            return String::new();
        }
        match f() {
            Ok(s) => s,
            Err(e) => {
                *err = Some(e);
                String::new()
            }
        }
    }
    fn error(&self) -> Option<String> {
        self.err.lock().clone()
    }
    fn check(&self) -> Result<()> {
        match self.error() {
            Some(e) => Err(NotifyError::Failed(format!("templating error: {e}"))),
            None => Ok(()),
        }
    }
}

fn url_str(v: &Option<crate::config::SecretUrl>) -> String {
    v.as_ref()
        .and_then(|s| s.as_ref())
        .map(|u| u.as_str().to_string())
        .unwrap_or_default()
}
fn file_or(value: &str, file: &str) -> Result<String> {
    if !value.is_empty() {
        Ok(value.into())
    } else if !file.is_empty() {
        std::fs::read_to_string(file)
            .map(|s| s.trim().to_string())
            .map_err(|e| NotifyError::Failed(e.to_string()))
    } else {
        Ok(String::new())
    }
}

async fn post_json(client: &ReceiverClient, url: &str, body: &Value) -> Result<reqwest::Response> {
    let response = client
        .post(url)
        .await?
        .header(reqwest::header::USER_AGENT, USER_AGENT_HEADER)
        .json(body)
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(redact_url(&e.to_string())))?;
    Ok(response)
}
async fn post_json_plain(
    client: &ReceiverClient,
    url: &str,
    body: &Value,
) -> Result<reqwest::Response> {
    let response = client
        .post(url)
        .await?
        .json(body)
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(redact_url(&e.to_string())))?;
    Ok(response)
}
/// Go `notify.Retrier{}`: 2xx succeeds, 5xx retries, everything else is final.
async fn check_response(response: reqwest::Response) -> Result<bool> {
    check_response_codes(response, &[], true, false).await
}
/// Go `notify.Retrier{RetryCodes: ...}.Check`. `wrap_reason` mirrors
/// `NewErrorWithReason`: the error then carries the `status <code>` marker the
/// dispatcher maps to a failure reason, otherwise the reason stays `other`.
async fn check_response_codes(
    response: reqwest::Response,
    retry_codes: &[u16],
    wrap_reason: bool,
    pagerduty_details: bool,
) -> Result<bool> {
    let status = response.status().as_u16();
    let body = response.text().await.unwrap_or_default();
    if (200..300).contains(&status) {
        return Ok(false);
    }
    let details = if pagerduty_details {
        pagerduty_error_details(status, &body)
    } else {
        body
    };
    let msg = if wrap_reason {
        format!("status {status}: {details}")
    } else {
        format!("unexpected status code {status}: {details}")
    };
    if status / 100 == 5 || retry_codes.contains(&status) {
        Err(NotifyError::Recoverable(msg))
    } else {
        Err(NotifyError::Failed(msg))
    }
}
/// Go `pagerduty.errDetails`.
fn pagerduty_error_details(status: u16, body: &str) -> String {
    if status != 400 {
        return String::new();
    }
    #[derive(serde::Deserialize)]
    struct Pgr {
        #[serde(default)]
        message: String,
        #[serde(default)]
        errors: Vec<String>,
    }
    match serde_json::from_str::<Pgr>(body) {
        Ok(p) => format!("{}: {}", p.message, p.errors.join(",")),
        Err(_) => String::new(),
    }
}
fn redact_url(s: &str) -> String {
    static RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| regex::Regex::new(r"https?://[^\s)]+").unwrap_or_else(|_| unreachable!()))
        .replace_all(s, "[REDACTED]")
        .into_owned()
}
/// Go `notify.TruncateInRunes`: the last kept rune is replaced by the `…`
/// truncation marker, except for tiny limits.
fn truncate_runes(s: &str, max: usize) -> (String, bool) {
    let count = s.chars().count();
    if count <= max {
        return (s.into(), false);
    }
    if max <= 3 {
        return (s.chars().take(max).collect(), true);
    }
    let mut out: String = s.chars().take(max - 1).collect();
    out.push('…');
    (out, true)
}

/// Go `notify.UserAgentHeader = version.ComponentUserAgent("Alertmanager")`.
pub const USER_AGENT_HEADER: &str = "Alertmanager/";

/// Webhook payload version 4.
#[derive(Debug, Clone, Serialize)]
pub struct WebhookMessage {
    #[serde(flatten)]
    pub data: TemplateData,
    pub version: String,
    #[serde(rename = "groupKey")]
    pub group_key: String,
    #[serde(rename = "truncatedAlerts")]
    pub truncated_alerts: u64,
}
fn yaml_to_json(value: serde_yaml::Value) -> Value {
    match value {
        serde_yaml::Value::Null => Value::Null,
        serde_yaml::Value::Bool(b) => Value::Bool(b),
        serde_yaml::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::from(i)
            } else if let Some(u) = n.as_u64() {
                Value::from(u)
            } else {
                n.as_f64()
                    .and_then(serde_json::Number::from_f64)
                    .map_or(Value::Null, Value::Number)
            }
        }
        serde_yaml::Value::String(s) => Value::String(s),
        serde_yaml::Value::Sequence(items) => {
            Value::Array(items.into_iter().map(yaml_to_json).collect())
        }
        serde_yaml::Value::Mapping(map) => Value::Object(
            map.into_iter()
                .filter_map(|(k, v)| match k {
                    serde_yaml::Value::String(k) => Some((k, yaml_to_json(v))),
                    _ => None,
                })
                .collect(),
        ),
        serde_yaml::Value::Tagged(tagged) => yaml_to_json(tagged.value),
    }
}

/// yaml.v2 resolves these plain scalars where serde_yaml (YAML 1.2) keeps strings.
fn yaml_v2_plain_scalar(text: &str) -> Option<Value> {
    match text {
        "y" | "Y" | "yes" | "Yes" | "YES" | "on" | "On" | "ON" => return Some(Value::Bool(true)),
        "n" | "N" | "no" | "No" | "NO" | "off" | "Off" | "OFF" => return Some(Value::Bool(false)),
        _ => {}
    }
    if !text.starts_with(|c: char| c.is_ascii_digit() || c == '+' || c == '-') {
        return None;
    }
    let plain = text.replace('_', "");
    let (negative, body) = match plain.as_bytes().first()? {
        b'-' => (true, &plain[1..]),
        b'+' => (false, &plain[1..]),
        _ => (false, plain.as_str()),
    };
    let (radix, digits) = if let Some(rest) = body.strip_prefix("0x") {
        (16, rest)
    } else if let Some(rest) = body.strip_prefix("0o") {
        (8, rest)
    } else if let Some(rest) = body.strip_prefix("0b") {
        (2, rest)
    } else if body.len() > 1 && body.starts_with('0') {
        (8, &body[1..])
    } else {
        (10, body)
    };
    if digits.is_empty() || digits.starts_with(['+', '-']) {
        return None;
    }
    let magnitude = i128::from_str_radix(digits, radix).ok()?;
    let n = if negative { -magnitude } else { magnitude };
    i64::try_from(n)
        .map(Value::from)
        .ok()
        .or_else(|| u64::try_from(n).ok().map(Value::from))
}

/// Go `template.DeepCopyWithTemplate`: object keys and string values are templated; a
/// rendered string that parses as non-string YAML is replaced by that structured value.
fn deep_copy_with_template(
    value: &Value,
    render: &mut dyn FnMut(&str) -> std::result::Result<String, String>,
) -> std::result::Result<Value, String> {
    match value {
        Value::String(text) => {
            let rendered = render(text)?;
            if rendered.trim().is_empty() {
                return Ok(Value::Null);
            }
            if let Some(scalar) = yaml_v2_plain_scalar(rendered.trim()) {
                return Ok(scalar);
            }
            Ok(match serde_yaml::from_str::<serde_yaml::Value>(&rendered) {
                Ok(serde_yaml::Value::String(_)) | Err(_) => Value::String(rendered),
                Ok(parsed) => yaml_to_json(parsed),
            })
        }
        Value::Array(items) => items
            .iter()
            .map(|item| deep_copy_with_template(item, render))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map(Value::Array),
        Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (key, item) in map {
                let key = render(key)?;
                out.insert(key, deep_copy_with_template(item, render)?);
            }
            Ok(Value::Object(out))
        }
        other => Ok(other.clone()),
    }
}

pub struct Webhook {
    pub config: WebhookConfig,
    pub client: ReceiverClient,
}
impl Webhook {
    pub fn new(config: WebhookConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Webhook {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let max = self.config.max_alerts as usize;
        let n = if max > 0 {
            alerts.len().min(max)
        } else {
            alerts.len()
        };
        let tt = Tmpl::new(ctx, &data);
        let url = tt.text(&file_or(&self.config.url.0, &self.config.url_file)?);
        tt.check()?;
        let msg = WebhookMessage {
            data: ctx.data(&alerts[..n]),
            version: "4".into(),
            group_key: ctx.group_key.clone(),
            truncated_alerts: alerts.len().saturating_sub(n) as u64,
        };
        if url.is_empty() {
            return Err(NotifyError::Failed(
                "webhook URL is empty after templating".into(),
            ));
        }
        let body = match &self.config.payload {
            Some(p) => {
                let mut render_text = |text: &str| ctx.renderer.try_render(text, &msg.data);
                deep_copy_with_template(p, &mut render_text).map_err(|e| {
                    NotifyError::Failed(format!("failed to render custom payload: {e}"))
                })?
            }
            None => serde_json::to_value(&msg).map_err(|e| NotifyError::Failed(e.to_string()))?,
        };
        let _ = data;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

#[derive(Debug, Serialize)]
struct SlackAttachment {
    title: String,
    title_link: String,
    pretext: String,
    text: String,
    fallback: String,
    callback_id: String,
    image_url: String,
    thumb_url: String,
    footer: String,
    color: String,
    mrkdwn_in: Vec<String>,
    fields: Vec<SlackFieldPayload>,
    actions: Vec<SlackActionPayload>,
}
#[derive(Debug, Serialize)]
struct SlackFieldPayload {
    title: String,
    value: String,
    short: bool,
}
#[derive(Debug, Serialize)]
struct SlackActionPayload {
    r#type: String,
    text: String,
    url: String,
    style: String,
    name: String,
    value: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    confirm: Option<SlackConfirmPayload>,
}
#[derive(Debug, Serialize)]
struct SlackConfirmPayload {
    title: String,
    text: String,
    ok_text: String,
    dismiss_text: String,
}
#[derive(Debug, Serialize)]
struct SlackRequest {
    channel: String,
    username: String,
    icon_emoji: String,
    icon_url: String,
    link_names: bool,
    text: String,
    attachments: Vec<SlackAttachment>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ts: Option<String>,
}
pub struct Slack {
    pub config: SlackConfig,
    pub client: ReceiverClient,
}
impl Slack {
    pub fn new(config: SlackConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Slack {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let r = |s: &str| tt.text(s);
        let md = if self.config.mrkdwn_in.is_empty() {
            vec!["fallback".into(), "pretext".into(), "text".into()]
        } else {
            self.config.mrkdwn_in.clone()
        };
        // Go evaluates the attachment scalars first, then fields and actions,
        // then the request fields; the first template error blanks everything
        // after it but Slack still sends (slack.go never checks the error).
        let title = truncate_runes(&r(&self.config.title), 1024).0;
        let title_link = r(&self.config.title_link);
        let pretext = r(&self.config.pretext);
        let text = r(&self.config.text);
        let fallback = r(&self.config.fallback);
        let callback_id = r(&self.config.callback_id);
        let image_url = r(&self.config.image_url);
        let thumb_url = r(&self.config.thumb_url);
        let footer = r(&self.config.footer);
        let color = r(&self.config.color);
        let fields = self
            .config
            .fields
            .iter()
            .map(|f| SlackFieldPayload {
                title: r(&f.title),
                value: r(&f.value),
                short: f.short.unwrap_or(self.config.short_fields),
            })
            .collect();
        let actions = self
            .config
            .actions
            .iter()
            .map(|a| SlackActionPayload {
                r#type: r(&a.r#type),
                text: r(&a.text),
                url: r(&a.url),
                style: r(&a.style),
                name: r(&a.name),
                value: r(&a.value),
                confirm: a.confirm.as_ref().map(|c| SlackConfirmPayload {
                    title: r(&c.title),
                    text: r(&c.text),
                    ok_text: r(&c.ok_text),
                    dismiss_text: r(&c.dismiss_text),
                }),
            })
            .collect();
        let att = SlackAttachment {
            title,
            title_link,
            pretext,
            text,
            fallback,
            callback_id,
            image_url,
            thumb_url,
            footer,
            color,
            mrkdwn_in: md,
            fields,
            actions,
        };
        let req = SlackRequest {
            channel: r(&self.config.channel),
            username: r(&self.config.username),
            icon_emoji: r(&self.config.icon_emoji),
            icon_url: r(&self.config.icon_url),
            link_names: self.config.link_names,
            text: r(&self.config.message_text),
            attachments: vec![att],
            ts: None,
        };
        let mut url = url_str(&self.config.api_url);
        if url.is_empty() {
            url = file_or("", &self.config.api_url_file)?;
        }
        if url.is_empty() {
            url = self
                .config
                .app_url
                .as_ref()
                .map(|u| u.as_str().to_string())
                .unwrap_or_default();
        }
        let body = serde_json::to_value(&req).map_err(|e| NotifyError::Failed(e.to_string()))?;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

const PAGERDUTY_API_V1: &str = "https://events.pagerduty.com/generic/2010-04-15/create_event.json";
const PAGERDUTY_MAX_EVENT_SIZE: usize = 512000;
const PAGERDUTY_MAX_DESCRIPTION_RUNES: usize = 1024;

#[derive(Debug, Serialize)]
struct PagerDutyPayload {
    summary: String,
    source: String,
    severity: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    class: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    component: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    group: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    custom_details: BTreeMap<String, Value>,
}
/// Go `pagerDutyMessage`, shared by the v1 and v2 event APIs. Field order and
/// omission rules follow the Go struct tags, so `event_action` and `payload`
/// are always present (empty / null on v1).
#[derive(Debug, Serialize)]
struct PagerDutyMessage {
    #[serde(skip_serializing_if = "String::is_empty")]
    routing_key: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    service_key: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    dedup_key: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    incident_key: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    event_type: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    description: String,
    event_action: String,
    payload: Option<PagerDutyPayload>,
    #[serde(skip_serializing_if = "String::is_empty")]
    client: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    client_url: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    details: BTreeMap<String, Value>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    images: Vec<Value>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    links: Vec<Value>,
}
pub struct PagerDuty {
    pub config: PagerdutyConfig,
    pub client: ReceiverClient,
    /// Go `Notifier.apiV1`: the hard-coded v1 endpoint, set only for `service_key` configs.
    pub api_v1: String,
}
impl PagerDuty {
    pub fn new(config: PagerdutyConfig) -> Self {
        let api_v1 = if !config.service_key.is_empty() || !config.service_key_file.is_empty() {
            PAGERDUTY_API_V1.to_string()
        } else {
            String::new()
        };
        Self {
            config,
            client: ReceiverClient::new(),
            api_v1,
        }
    }
    pub fn dedup_key(&self, group_key: &str) -> String {
        group_key_sha256(group_key)
    }
    fn encode_message(&self, msg: &mut PagerDutyMessage) -> Result<Value> {
        let mut body =
            serde_json::to_value(&*msg).map_err(|e| NotifyError::Failed(e.to_string()))?;
        let len = serde_json::to_vec(&body).map(|v| v.len()).unwrap_or(0);
        if len > PAGERDUTY_MAX_EVENT_SIZE {
            let truncated = json!({"error": "Custom details have been removed because the original event exceeds the maximum size of 512kB"});
            let truncated: BTreeMap<String, Value> = serde_json::from_value(truncated)
                .map_err(|e| NotifyError::Failed(e.to_string()))?;
            if !self.api_v1.is_empty() {
                msg.details = truncated;
            } else if let Some(p) = msg.payload.as_mut() {
                p.custom_details = truncated;
            }
            body = serde_json::to_value(&*msg).map_err(|e| NotifyError::Failed(e.to_string()))?;
        }
        Ok(body)
    }
    async fn notify_v1(
        &self,
        ctx: &NotifyContext,
        data: &TemplateData,
        event_type: &str,
        details: BTreeMap<String, Value>,
    ) -> Result<bool> {
        let tt = Tmpl::new(ctx, data);
        let description = truncate_runes(
            &tt.text(&self.config.description),
            PAGERDUTY_MAX_DESCRIPTION_RUNES,
        )
        .0;
        let service_key = file_or(
            self.config.service_key.expose(),
            &self.config.service_key_file,
        )?;
        let mut msg = PagerDutyMessage {
            routing_key: String::new(),
            service_key: tt.text(&service_key),
            dedup_key: String::new(),
            incident_key: self.dedup_key(&ctx.group_key),
            event_type: event_type.into(),
            description,
            event_action: String::new(),
            payload: None,
            client: String::new(),
            client_url: String::new(),
            details,
            images: Vec::new(),
            links: Vec::new(),
        };
        if event_type == "trigger" {
            msg.client = tt.text(&self.config.client);
            msg.client_url = tt.text(&self.config.client_url);
        }
        if let Some(e) = tt.error() {
            return Err(NotifyError::Failed(format!(
                "failed to template PagerDuty v1 message: {e}"
            )));
        }
        if msg.service_key.is_empty() {
            return Err(NotifyError::Failed("service key cannot be empty".into()));
        }
        let body = self.encode_message(&mut msg)?;
        let response = post_json(&self.client, &self.api_v1, &body)
            .await
            .map_err(|e| {
                NotifyError::Recoverable(format!("failed to post message to PagerDuty v1: {e}"))
            })?;
        check_response_codes(response, &[403], false, true).await
    }
    async fn notify_v2(
        &self,
        ctx: &NotifyContext,
        data: &TemplateData,
        event_type: &str,
        details: BTreeMap<String, Value>,
    ) -> Result<bool> {
        let tt = Tmpl::new(ctx, data);
        let severity = if self.config.severity.is_empty() {
            "error"
        } else {
            self.config.severity.as_str()
        };
        let summary = truncate_runes(
            &tt.text(&self.config.description),
            PAGERDUTY_MAX_DESCRIPTION_RUNES,
        )
        .0;
        let routing_key = file_or(
            self.config.routing_key.expose(),
            &self.config.routing_key_file,
        )?;
        let mut msg = PagerDutyMessage {
            routing_key: tt.text(&routing_key),
            service_key: String::new(),
            dedup_key: self.dedup_key(&ctx.group_key),
            incident_key: String::new(),
            event_type: String::new(),
            description: String::new(),
            event_action: event_type.into(),
            payload: Some(PagerDutyPayload {
                summary,
                source: tt.text(&self.config.source),
                severity: tt.text(severity),
                class: tt.text(&self.config.class),
                component: tt.text(&self.config.component),
                group: tt.text(&self.config.group),
                custom_details: details,
            }),
            client: tt.text(&self.config.client),
            client_url: tt.text(&self.config.client_url),
            details: BTreeMap::new(),
            images: Vec::new(),
            links: Vec::new(),
        };
        for i in &self.config.images {
            let (src, alt, href) = (tt.text(&i.src), tt.text(&i.alt), tt.text(&i.href));
            if !src.is_empty() {
                msg.images
                    .push(json!({"src": src, "alt": alt, "href": href}));
            }
        }
        for l in &self.config.links {
            let (href, text) = (tt.text(&l.href), tt.text(&l.text));
            if !href.is_empty() {
                msg.links.push(json!({"href": href, "text": text}));
            }
        }
        if let Some(e) = tt.error() {
            return Err(NotifyError::Failed(format!(
                "failed to template PagerDuty v2 message: {e}"
            )));
        }
        if msg.routing_key.is_empty() {
            return Err(NotifyError::Failed("routing key cannot be empty".into()));
        }
        let body = self.encode_message(&mut msg)?;
        let url = self
            .config
            .url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let response = post_json(&self.client, &url, &body).await.map_err(|e| {
            NotifyError::Recoverable(format!("failed to post message to PagerDuty: {e}"))
        })?;
        check_response_codes(response, &[429], true, true).await
    }
}
#[async_trait]
impl Notifier for PagerDuty {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let event_type = if data.status == "resolved" {
            "resolve"
        } else {
            "trigger"
        };
        let dt = Tmpl::new(ctx, &data);
        let mut details = BTreeMap::new();
        for (k, v) in &self.config.details {
            let mut render_text = |text: &str| {
                let out = dt.text(text);
                match dt.error() {
                    Some(e) => Err(e),
                    None => Ok(out),
                }
            };
            let rendered = deep_copy_with_template(v, &mut render_text)
                .map_err(|e| NotifyError::Failed(format!("failed to render details: {e}")))?;
            details.insert(k.clone(), rendered);
        }
        let run = async {
            if self.api_v1.is_empty() {
                self.notify_v2(ctx, &data, event_type, details).await
            } else {
                self.notify_v1(ctx, &data, event_type, details).await
            }
        };
        match crate::config::duration::deadline(self.config.timeout) {
            None => run.await,
            Some(deadline) => match tokio::time::timeout(deadline, run).await {
                Ok(result) => result,
                Err(_) => Err(NotifyError::Recoverable(format!(
                    "configured pagerduty timeout reached ({})",
                    crate::config::format_go_duration(self.config.timeout.0)
                ))),
            },
        }
    }
}

#[derive(Debug, Serialize)]
struct OpsGenieMessage {
    alias: String,
    message: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    description: String,
    details: BTreeMap<String, String>,
    source: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    responders: Vec<OpsGenieResponder>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tags: Vec<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    note: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    priority: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    entity: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    actions: Vec<String>,
}
#[derive(Debug, Serialize, PartialEq, Eq)]
struct OpsGenieResponder {
    #[serde(skip_serializing_if = "String::is_empty")]
    id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    name: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    username: String,
    r#type: String,
}
pub struct OpsGenie {
    pub config: OpsGenieConfig,
    pub client: ReceiverClient,
}
impl OpsGenie {
    pub fn new(config: OpsGenieConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
    pub fn alias(&self, group_key: &str) -> String {
        group_key_sha256(group_key)
    }
    /// Go `createRequests`: the ordered `(method, url, body)` list for one notification.
    fn create_requests(
        &self,
        ctx: &NotifyContext,
        data: &TemplateData,
        tt: &Tmpl<'_>,
    ) -> Result<Vec<(reqwest::Method, String, Value)>> {
        let base = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let alias = self.alias(&ctx.group_key);
        let mut details = data.common_labels.clone();
        for (k, v) in &self.config.details {
            details.insert(k.clone(), tt.text(v));
        }
        let mut requests = Vec::new();
        if data.status == "resolved" {
            let url = url_with_alias_query(&base, &format!("v2/alerts/{alias}/close"));
            requests.push((
                reqwest::Method::POST,
                url,
                json!({"source": tt.text(&self.config.source)}),
            ));
            return Ok(requests);
        }
        let message = truncate_runes(&tt.text(&self.config.message), 130).0;
        let mut responders = Vec::new();
        for r in &self.config.responders {
            let responder = OpsGenieResponder {
                id: tt.text(&r.id),
                name: tt.text(&r.name),
                username: tt.text(&r.username),
                r#type: tt.text(&r.r#type),
            };
            if responder.id.is_empty()
                && responder.name.is_empty()
                && responder.username.is_empty()
                && responder.r#type.is_empty()
            {
                continue;
            }
            if responder.r#type == "teams" {
                for team in safe_split(&responder.name, ",") {
                    responders.push(OpsGenieResponder {
                        id: String::new(),
                        name: tt.text(&team),
                        username: String::new(),
                        r#type: tt.text("team"),
                    });
                }
                continue;
            }
            responders.push(responder);
        }
        let msg = OpsGenieMessage {
            alias: alias.clone(),
            message: message.clone(),
            description: tt.text(&self.config.description),
            details,
            source: tt.text(&self.config.source),
            responders,
            tags: safe_split(&tt.text(&self.config.tags), ","),
            note: tt.text(&self.config.note),
            priority: tt.text(&self.config.priority),
            entity: tt.text(&self.config.entity),
            actions: safe_split(&tt.text(&self.config.actions), ","),
        };
        let description = msg.description.clone();
        requests.push((
            reqwest::Method::POST,
            url_with_path_suffix(&base, "v2/alerts"),
            serde_json::to_value(&msg).map_err(|e| NotifyError::Failed(e.to_string()))?,
        ));
        if self.config.update_alerts {
            let message_url = url_with_alias_query(&base, &format!("v2/alerts/{alias}/message"));
            let message_body = if message.is_empty() {
                json!({})
            } else {
                json!({"message": message})
            };
            requests.push((reqwest::Method::PUT, message_url, message_body));
            let description_url =
                url_with_alias_query(&base, &format!("v2/alerts/{alias}/description"));
            let description_body = if description.is_empty() {
                json!({})
            } else {
                json!({"description": description})
            };
            requests.push((reqwest::Method::PUT, description_url, description_body));
        }
        Ok(requests)
    }
}
#[async_trait]
impl Notifier for OpsGenie {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let requests = self.create_requests(ctx, &data, &tt)?;
        let api_key = if self.config.api_key.is_empty() {
            let content = std::fs::read_to_string(&self.config.api_key_file)
                .map_err(|e| NotifyError::Failed(format!("read key_file error: {e}")))?;
            tt.text(&content).trim().to_string()
        } else {
            tt.text(self.config.api_key.expose())
        };
        if let Some(e) = tt.error() {
            return Err(NotifyError::Failed(format!("templating error: {e}")));
        }
        for (method, url, body) in requests {
            let builder = if method == reqwest::Method::PUT {
                self.client.put_without_authorization(&url).await?
            } else {
                self.client.post_without_authorization(&url).await?
            };
            let response = builder
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .header(
                    reqwest::header::AUTHORIZATION,
                    format!("GenieKey {api_key}"),
                )
                .header(reqwest::header::USER_AGENT, USER_AGENT_HEADER)
                .body(serde_json::to_vec(&body).map_err(|e| NotifyError::Failed(e.to_string()))?)
                .send()
                .await
                .map_err(|e| NotifyError::Recoverable(redact_url(&e.to_string())))?;
            check_response_codes(response, &[429], true, false).await?;
        }
        Ok(false)
    }
}
/// Go `safeSplit`: split the trimmed string and drop empty elements (the
/// elements themselves keep their surrounding whitespace).
fn safe_split(s: &str, sep: &str) -> Vec<String> {
    s.trim()
        .split(sep)
        .filter(|x| !x.is_empty())
        .map(String::from)
        .collect()
}
/// Go `u.Path += suffix; q := u.Query(); q.Set("identifierType", "alias");
/// u.RawQuery = q.Encode()`: the other query parameters survive, sorted by key.
fn url_with_alias_query(base: &str, suffix: &str) -> String {
    let Ok(mut u) = url::Url::parse(base) else {
        return format!("{base}{suffix}?identifierType=alias");
    };
    let path = format!("{}{suffix}", u.path());
    u.set_path(&path);
    let mut query: Vec<(String, String)> = u
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .filter(|(k, _)| k != "identifierType")
        .collect();
    query.push(("identifierType".into(), "alias".into()));
    query.sort_by(|a, b| a.0.cmp(&b.0));
    let encoded = query
        .iter()
        .map(|(k, v)| format!("{}={}", go_query_escape(k), go_query_escape(v)))
        .collect::<Vec<_>>()
        .join("&");
    u.set_query(Some(&encoded));
    u.to_string()
}
/// Go `url.QueryEscape`.
fn go_query_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}
/// Go `url.URL.Path += suffix` followed by `String()`.
fn url_with_path_suffix(base: &str, suffix: &str) -> String {
    match url::Url::parse(base) {
        Ok(mut u) => {
            let path = format!("{}{suffix}", u.path());
            u.set_path(&path);
            u.to_string()
        }
        Err(_) => format!("{base}{suffix}"),
    }
}

#[derive(Debug, Serialize)]
struct VictorOpsMessage {
    message_type: String,
    entity_id: String,
    entity_display_name: String,
    state_message: String,
    monitoring_tool: String,
    #[serde(flatten)]
    custom_fields: BTreeMap<String, String>,
}
pub struct VictorOps {
    pub config: VictorOpsConfig,
    pub client: ReceiverClient,
}
impl VictorOps {
    pub fn new(config: VictorOpsConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
    pub fn entity_id(&self, group_key: &str) -> String {
        group_key_sha256(group_key)
    }
}
#[async_trait]
impl Notifier for VictorOps {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let r = |s: &str| tt.text(s);
        let mut custom = BTreeMap::new();
        for (k, v) in &self.config.custom_fields {
            custom.insert(k.clone(), r(v));
        }
        let msg = VictorOpsMessage {
            message_type: if data.status == "resolved" {
                "RECOVERY".into()
            } else {
                r(&self.config.message_type)
            },
            entity_id: self.entity_id(&ctx.group_key),
            entity_display_name: r(&self.config.entity_display_name),
            state_message: r(&self.config.state_message),
            monitoring_tool: r(&self.config.monitoring_tool),
            custom_fields: custom,
        };
        let base = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let key = r(self.config.api_key.expose());
        let url = format!("{base}{key}/{}", r(&self.config.routing_key));
        let body = serde_json::to_value(&msg).map_err(|e| NotifyError::Failed(e.to_string()))?;
        tt.check()?;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct Pushover {
    pub config: PushoverConfig,
    pub client: ReceiverClient,
    /// Go `Notifier.apiURL`, overridable for tests.
    pub api_url: String,
}
impl Pushover {
    pub fn new(config: PushoverConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
            api_url: "https://api.pushover.net/1/messages.json".into(),
        }
    }
}
#[async_trait]
impl Notifier for Pushover {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let r = |s: &str| tt.text(s);
        let token = file_or(self.config.token.expose(), &self.config.token_file)?;
        let user = file_or(self.config.user_key.expose(), &self.config.user_key_file)?;
        let message = if self.config.html {
            tt.html(&self.config.message)
        } else {
            r(&self.config.message)
        };
        let mut msg = truncate_runes(&message, 1024).0;
        if msg.trim().is_empty() {
            msg = "(no details)".into();
        }
        let mut q: Vec<(String, String)> = vec![
            ("token".into(), r(&token)),
            ("user".into(), r(&user)),
            (
                "title".into(),
                truncate_runes(&r(&self.config.title), 250).0,
            ),
            ("message".into(), msg.trim().into()),
            ("url".into(), truncate_runes(&r(&self.config.url), 512).0),
            ("url_title".into(), r(&self.config.url_title)),
            ("priority".into(), r(&self.config.priority)),
            (
                "retry".into(),
                crate::config::duration::go_seconds(self.config.retry).to_string(),
            ),
            (
                "expire".into(),
                crate::config::duration::go_seconds(self.config.expire).to_string(),
            ),
            ("device".into(), r(&self.config.device)),
            ("sound".into(), r(&self.config.sound)),
        ];
        if self.config.html {
            q.push(("html".into(), "1".into()));
        }
        if self.config.monospace {
            q.push(("monospace".into(), "1".into()));
        }
        let ttl_seconds = crate::config::duration::go_seconds(self.config.ttl);
        if ttl_seconds > 0 {
            q.push(("ttl".into(), ttl_seconds.to_string()));
        }
        tt.check()?;
        q.sort_by(|a, b| a.0.cmp(&b.0));
        let query = q
            .iter()
            .map(|(k, v)| format!("{}={}", urlencoding(k), urlencoding(v)))
            .collect::<Vec<_>>()
            .join("&");
        let url = format!("{}?{query}", self.api_url);
        let resp = self
            .client
            .post(&url)
            .await?
            .header(reqwest::header::USER_AGENT, USER_AGENT_HEADER)
            .header(reqwest::header::CONTENT_TYPE, "text/plain")
            .body("")
            .send()
            .await
            .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
        check_response(resp).await
    }
}

#[derive(Debug, Serialize)]
struct WeChatMessage {
    #[serde(skip_serializing_if = "WeChatMessageContent::is_empty")]
    text: WeChatMessageContent,
    #[serde(skip_serializing_if = "String::is_empty")]
    touser: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    toparty: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    totag: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    agentid: String,
    safe: String,
    msgtype: String,
    #[serde(skip_serializing_if = "WeChatMessageContent::is_empty")]
    markdown: WeChatMessageContent,
}
#[derive(Debug, Serialize, Default)]
struct WeChatMessageContent {
    content: String,
}
impl WeChatMessageContent {
    fn is_empty(&self) -> bool {
        self.content.is_empty()
    }
}
pub struct WeChat {
    pub config: WechatConfig,
    pub client: ReceiverClient,
    token: parking_lot::Mutex<Option<(String, DateTime<Utc>)>>,
}
impl WeChat {
    pub fn new(config: WechatConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
            token: parking_lot::Mutex::new(None),
        }
    }
}
#[async_trait]
impl Notifier for WeChat {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let r = |s: &str| tt.text(s);
        let base = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let token = if let Some((t, at)) = self.token.lock().clone() {
            if Utc::now().signed_duration_since(at) < chrono::Duration::hours(2) {
                Some(t)
            } else {
                None
            }
        } else {
            None
        };
        let token = match token {
            Some(t) => t,
            None => {
                let secret = file_or(
                    self.config.api_secret.expose(),
                    &self.config.api_secret_file,
                )?;
                let corp_secret = r(&secret);
                let corp_id = r(&self.config.corp_id);
                tt.check()?;
                let url = format!(
                    "{base}gettoken?corpsecret={}&corpid={}",
                    urlencoding(&corp_secret),
                    urlencoding(&corp_id)
                );
                let body = self
                    .client
                    .get(&url)
                    .await?
                    .send()
                    .await
                    .map_err(|e| NotifyError::Recoverable(e.to_string()))?
                    .bytes()
                    .await
                    .map_err(|e| NotifyError::Failed(e.to_string()))?;
                let v: Value = serde_json::from_slice(&body)
                    .map_err(|e| NotifyError::Failed(e.to_string()))?;
                let t = match &v {
                    Value::Null => String::new(),
                    Value::Object(m) => match go_json_field(m, "access_token") {
                        None | Some(Value::Null) => String::new(),
                        Some(Value::String(t)) => t.clone(),
                        Some(other) => {
                            return Err(NotifyError::Failed(format!(
                                "json: cannot unmarshal {} into Go struct field token.access_token of type string",
                                go_json_kind(other)
                            )))
                        }
                    },
                    other => {
                        return Err(NotifyError::Failed(format!(
                            "json: cannot unmarshal {} into Go value of type wechat.token",
                            go_json_kind(other)
                        )))
                    }
                };
                if t.is_empty() {
                    return Err(NotifyError::Failed("invalid APISecret for CorpID".into()));
                }
                *self.token.lock() = Some((t.clone(), Utc::now()));
                t
            }
        };
        let content = r(&self.config.message);
        let mut msg = WeChatMessage {
            text: WeChatMessageContent::default(),
            touser: r(&self.config.to_user),
            toparty: r(&self.config.to_party),
            totag: r(&self.config.to_tag),
            agentid: r(&self.config.agent_id),
            safe: "0".into(),
            msgtype: self.config.message_type.clone(),
            markdown: WeChatMessageContent::default(),
        };
        if self.config.message_type == "markdown" {
            msg.markdown.content = content
        } else {
            msg.text.content = content
        }
        tt.check()?;
        let url = format!("{base}message/send?access_token={}", urlencoding(&token));
        let body = serde_json::to_value(&msg).map_err(|e| NotifyError::Failed(e.to_string()))?;
        let resp = post_json(&self.client, &url, &body).await?;
        let status = resp.status();
        if status.as_u16() != 200 {
            return Err(NotifyError::Recoverable(format!(
                "status {}: unexpected status code {}",
                status.as_u16(),
                status.as_u16()
            )));
        }
        let body = resp
            .bytes()
            .await
            .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
        let v: Value =
            serde_json::from_slice(&body).map_err(|e| NotifyError::Recoverable(e.to_string()))?;
        let (code, errmsg) = wechat_decode_response(&v).map_err(NotifyError::Recoverable)?;
        let errmsg = errmsg.as_str();
        if code == 0 {
            Ok(false)
        } else if code == 42001 {
            *self.token.lock() = None;
            Err(NotifyError::Recoverable(errmsg.into()))
        } else {
            Err(NotifyError::Failed(errmsg.into()))
        }
    }
}
/// `weChatResponse{Code int \`errcode\`; Error string \`errmsg\`}` decoded like `encoding/json`:
/// missing and null fields keep their zero value, a mistyped one fails the decode.
fn wechat_decode_response(v: &Value) -> std::result::Result<(i64, String), String> {
    let mismatch = |field: &str, got: &Value, ty: &str| {
        format!(
            "json: cannot unmarshal {} into Go struct field weChatResponse.{field} of type {ty}",
            go_json_kind(got)
        )
    };
    let obj = match v {
        Value::Null => return Ok((0, String::new())),
        Value::Object(m) => m,
        other => {
            return Err(format!(
                "json: cannot unmarshal {} into Go value of type wechat.weChatResponse",
                go_json_kind(other)
            ))
        }
    };
    let code = match go_json_field(obj, "errcode") {
        None | Some(Value::Null) => 0,
        Some(n) if n.is_i64() => n.as_i64().unwrap_or(0),
        Some(other) => return Err(mismatch("errcode", other, "int")),
    };
    let msg = match go_json_field(obj, "errmsg") {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(m)) => m.clone(),
        Some(other) => return Err(mismatch("errmsg", other, "string")),
    };
    Ok((code, msg))
}

/// `encoding/json` field lookup: exact key first, then a case-insensitive match.
fn go_json_field<'a>(map: &'a serde_json::Map<String, Value>, name: &str) -> Option<&'a Value> {
    map.get(name).or_else(|| {
        map.iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v)
    })
}

fn urlencoding(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

pub struct Telegram {
    pub config: TelegramConfig,
    pub client: ReceiverClient,
}
impl Telegram {
    pub fn new(config: TelegramConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Telegram {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let r = |s: &str| tt.text(s);
        let base = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let text = if self.config.parse_mode == "HTML" {
            let text = tt.html(&self.config.message);
            tt.check()?;
            if text.chars().count() > 4096 {
                "Alertmanager notification could not be sent: message length exceeds Telegram limits.\n\t\t\tPlease check the template used for producing the message content.".to_string()
            } else {
                text
            }
        } else {
            let text = truncate_runes(&r(&self.config.message), 4096).0;
            tt.check()?;
            text
        };
        let token = if self.config.bot_token_file.is_empty() {
            self.config.bot_token.expose().to_string()
        } else {
            std::fs::read_to_string(&self.config.bot_token_file)
                .map(|s| s.trim().to_string())
                .map_err(|e| {
                    NotifyError::Recoverable(format!(
                        "could not read {}: {e}",
                        self.config.bot_token_file
                    ))
                })?
        };
        let chat = if self.config.chat_id_file.is_empty() {
            self.config.chat_id.to_string()
        } else {
            let content = std::fs::read_to_string(&self.config.chat_id_file).map_err(|e| {
                NotifyError::Recoverable(format!(
                    "could not read {}: {e}",
                    self.config.chat_id_file
                ))
            })?;
            content
                .trim()
                .parse::<i64>()
                .map_err(|e| {
                    NotifyError::Recoverable(format!(
                        "could not parse chat_id from {}: {e}",
                        self.config.chat_id_file
                    ))
                })?
                .to_string()
        };
        let url = format!("{}/bot{}/sendMessage", base.trim_end_matches('/'), token);
        // Go notify/telegram/telegram.go delegates to gopkg.in/telebot.v3, which
        // sends every parameter as a string and always disables the web page preview.
        let mut body = json!({"chat_id":chat,"text":text,"disable_web_page_preview":"true"});
        if !self.config.parse_mode.is_empty() {
            body["parse_mode"] = json!(self.config.parse_mode);
        }
        if self.config.disable_notifications {
            body["disable_notification"] = json!("true");
        }
        if self.config.message_thread_id != 0 {
            body["message_thread_id"] = json!(self.config.message_thread_id.to_string());
        }
        let response = post_json_plain(&self.client, &url, &body).await?;
        let data = read_body_capped(response, TELEGRAM_MAX_RESPONSE_BYTES).await?;
        telegram_check_response(&data).map_err(NotifyError::Recoverable)?;
        Ok(false)
    }
}

/// A configured endpoint chooses the size of its reply, so reads stop at this cap.
const TELEGRAM_MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

async fn read_body_capped(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| NotifyError::Recoverable(redact_url(&e.to_string())))?
    {
        if body.len().saturating_add(chunk.len()) > limit {
            return Err(NotifyError::Recoverable(format!(
                "response body exceeds {limit} bytes"
            )));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[derive(Clone, Copy)]
enum GoKind {
    Int,
    Str,
    Bool,
    Obj,
    Arr,
    Msg,
    User,
    Chat,
    UserArr,
    StrArr,
    Any,
}

const TELEGRAM_MESSAGE_FIELDS: &[(&str, GoKind, &str)] = &[
    ("message_id", GoKind::Int, "int"),
    ("message_thread_id", GoKind::Int, "int"),
    ("from", GoKind::User, "*User"),
    ("date", GoKind::Int, "int64"),
    ("chat", GoKind::Chat, "*Chat"),
    ("sender_chat", GoKind::Chat, "*Chat"),
    ("forward_from", GoKind::User, "*User"),
    ("forward_from_chat", GoKind::Chat, "*Chat"),
    ("forward_from_message_id", GoKind::Int, "int"),
    ("forward_signature", GoKind::Str, "string"),
    ("forward_sender_name", GoKind::Str, "string"),
    ("forward_date", GoKind::Int, "int"),
    ("forward_origin", GoKind::Obj, "*MessageOrigin"),
    ("is_automatic_forward", GoKind::Bool, "bool"),
    ("reply_to_message", GoKind::Msg, "*Message"),
    ("story", GoKind::Obj, "*Story"),
    ("external_reply", GoKind::Obj, "*ExternalReplyInfo"),
    ("quote", GoKind::Obj, "*TextQuote"),
    ("via_bot", GoKind::User, "*User"),
    ("reply_to_story", GoKind::Obj, "*Story"),
    ("edit_date", GoKind::Int, "int64"),
    ("is_topic_message", GoKind::Bool, "bool"),
    ("has_protected_content", GoKind::Bool, "bool"),
    ("media_group_id", GoKind::Str, "string"),
    ("author_signature", GoKind::Str, "string"),
    ("text", GoKind::Str, "string"),
    ("entities", GoKind::Arr, "Entities"),
    ("link_preview_options", GoKind::Obj, "*PreviewOptions"),
    ("caption", GoKind::Str, "string"),
    ("caption_entities", GoKind::Arr, "Entities"),
    ("audio", GoKind::Obj, "*Audio"),
    ("document", GoKind::Obj, "*Document"),
    ("photo", GoKind::Any, "*Photo"),
    ("sticker", GoKind::Obj, "*Sticker"),
    ("voice", GoKind::Obj, "*Voice"),
    ("video_note", GoKind::Obj, "*VideoNote"),
    ("video", GoKind::Obj, "*Video"),
    ("animation", GoKind::Obj, "*Animation"),
    ("contact", GoKind::Obj, "*Contact"),
    ("location", GoKind::Obj, "*Location"),
    ("venue", GoKind::Obj, "*Venue"),
    ("poll", GoKind::Obj, "*Poll"),
    ("game", GoKind::Obj, "*Game"),
    ("dice", GoKind::Obj, "*Dice"),
    ("giveaway", GoKind::Obj, "*Giveaway"),
    ("giveaway_winners", GoKind::Obj, "*GiveawayWinners"),
    ("giveaway_created", GoKind::Obj, "*GiveawayCreated"),
    ("giveaway_completed", GoKind::Obj, "*GiveawayCompleted"),
    ("new_chat_member", GoKind::User, "*User"),
    ("left_chat_member", GoKind::User, "*User"),
    ("new_chat_title", GoKind::Str, "string"),
    ("new_chat_photo", GoKind::Any, "*Photo"),
    ("new_chat_members", GoKind::UserArr, "[]User"),
    ("delete_chat_photo", GoKind::Bool, "bool"),
    ("group_chat_created", GoKind::Bool, "bool"),
    ("supergroup_chat_created", GoKind::Bool, "bool"),
    ("channel_chat_created", GoKind::Bool, "bool"),
    ("migrate_to_chat_id", GoKind::Int, "int64"),
    ("migrate_from_chat_id", GoKind::Int, "int64"),
    ("pinned_message", GoKind::Msg, "*Message"),
    ("invoice", GoKind::Obj, "*Invoice"),
    ("successful_payment", GoKind::Obj, "*Payment"),
    ("users_shared", GoKind::Obj, "*RecipientShared"),
    ("chat_shared", GoKind::Obj, "*RecipientShared"),
    ("connected_website", GoKind::Str, "string"),
    ("video_chat_started", GoKind::Obj, "*VideoChatStarted"),
    ("video_chat_ended", GoKind::Obj, "*VideoChatEnded"),
    (
        "video_chat_participants_invited",
        GoKind::Obj,
        "*VideoChatParticipants",
    ),
    ("video_chat_scheduled", GoKind::Obj, "*VideoChatScheduled"),
    ("web_app_data", GoKind::Obj, "*WebAppData"),
    ("proximity_alert_triggered", GoKind::Obj, "*ProximityAlert"),
    (
        "message_auto_delete_timer_changed",
        GoKind::Obj,
        "*AutoDeleteTimer",
    ),
    ("reply_markup", GoKind::Obj, "*ReplyMarkup"),
    ("boost_added", GoKind::Obj, "*BoostAdded"),
    ("sender_boost_count", GoKind::Int, "int"),
    ("forum_topic_created", GoKind::Obj, "*Topic"),
    ("forum_topic_closed", GoKind::Obj, "*struct{}"),
    ("forum_topic_reopened", GoKind::Obj, "*Topic"),
    ("forum_topic_edited", GoKind::Obj, "*Topic"),
    ("general_topic_hidden", GoKind::Obj, "*struct{}"),
    ("general_topic_unhidden", GoKind::Obj, "*struct{}"),
    ("has_media_spoiler", GoKind::Bool, "bool"),
    ("write_access_allowed", GoKind::Obj, "*WriteAccessAllowed"),
];

const TELEGRAM_USER_FIELDS: &[(&str, GoKind, &str)] = &[
    ("id", GoKind::Int, "int64"),
    ("first_name", GoKind::Str, "string"),
    ("last_name", GoKind::Str, "string"),
    ("is_forum", GoKind::Bool, "bool"),
    ("username", GoKind::Str, "string"),
    ("language_code", GoKind::Str, "string"),
    ("is_bot", GoKind::Bool, "bool"),
    ("is_premium", GoKind::Bool, "bool"),
    ("added_to_attachment_menu", GoKind::Bool, "bool"),
    ("active_usernames", GoKind::StrArr, "[]string"),
    ("emoji_status_custom_emoji_id", GoKind::Str, "string"),
    ("can_join_groups", GoKind::Bool, "bool"),
    ("can_read_all_group_messages", GoKind::Bool, "bool"),
    ("supports_inline_queries", GoKind::Bool, "bool"),
];

const TELEGRAM_CHAT_FIELDS: &[(&str, GoKind, &str)] = &[
    ("id", GoKind::Int, "int64"),
    ("type", GoKind::Str, "ChatType"),
    ("title", GoKind::Str, "string"),
    ("first_name", GoKind::Str, "string"),
    ("last_name", GoKind::Str, "string"),
    ("username", GoKind::Str, "string"),
    ("bio", GoKind::Str, "string"),
    ("photo", GoKind::Obj, "*ChatPhoto"),
    ("description", GoKind::Str, "string"),
    ("invite_link", GoKind::Str, "string"),
    ("pinned_message", GoKind::Msg, "*Message"),
    ("permissions", GoKind::Obj, "*Rights"),
    ("available_reactions", GoKind::Arr, "[]Reaction"),
    ("slow_mode_delay", GoKind::Int, "int"),
    ("sticker_set_name", GoKind::Str, "string"),
    ("can_set_sticker_set", GoKind::Bool, "bool"),
    ("custom_emoji_sticker_set_name", GoKind::Str, "string"),
    ("linked_chat_id", GoKind::Int, "int64"),
    ("location", GoKind::Obj, "*ChatLocation"),
    ("has_private_forwards", GoKind::Bool, "bool"),
    ("has_protected_content", GoKind::Bool, "bool"),
    (
        "has_restricted_voice_and_video_messages",
        GoKind::Bool,
        "bool",
    ),
    ("has_hidden_members", GoKind::Bool, "bool"),
    ("has_aggressive_anti_spam_enabled", GoKind::Bool, "bool"),
    ("emoji_status_custom_emoji_id", GoKind::Str, "string"),
    ("emoji_status_expiration_date", GoKind::Int, "int64"),
    ("background_custom_emoji_id", GoKind::Str, "string"),
    ("accent_color_id", GoKind::Int, "int"),
    ("profile_accent_color_id", GoKind::Int, "int"),
    ("profile_background_custom_emoji_id", GoKind::Str, "string"),
    ("has_visible_history", GoKind::Bool, "bool"),
    ("unrestrict_boost_count", GoKind::Int, "int"),
];

/// Whether `value` decodes into a Go field of `kind` (`null` always does).
fn telegram_decode_value(
    value: &Value,
    kind: GoKind,
    ty: &str,
    path: &str,
) -> std::result::Result<(), String> {
    if value.is_null() {
        return Ok(());
    }
    let fits = match kind {
        GoKind::Int => value.is_i64(),
        GoKind::Str => value.is_string(),
        GoKind::Bool => value.is_boolean(),
        GoKind::Obj => value.is_object(),
        GoKind::Arr => value.is_array(),
        GoKind::Any => true,
        GoKind::Msg | GoKind::User | GoKind::Chat => match value.as_object() {
            Some(obj) => {
                let fields = match kind {
                    GoKind::Msg => TELEGRAM_MESSAGE_FIELDS,
                    GoKind::User => TELEGRAM_USER_FIELDS,
                    _ => TELEGRAM_CHAT_FIELDS,
                };
                return telegram_decode_object(obj, fields, path);
            }
            None => false,
        },
        GoKind::UserArr | GoKind::StrArr => match value.as_array() {
            Some(items) => {
                let (inner, inner_ty) = if matches!(kind, GoKind::UserArr) {
                    (GoKind::User, "User")
                } else {
                    (GoKind::Str, "string")
                };
                for item in items {
                    telegram_decode_value(item, inner, inner_ty, path)?;
                }
                true
            }
            None => false,
        },
    };
    if fits {
        Ok(())
    } else {
        Err(format!(
            "json: cannot unmarshal {} into Go struct field {path} of type {ty}",
            go_json_kind(value)
        ))
    }
}

fn telegram_decode_object(
    obj: &serde_json::Map<String, Value>,
    fields: &[(&str, GoKind, &str)],
    owner: &str,
) -> std::result::Result<(), String> {
    for (key, value) in obj {
        let field = fields.iter().find(|(name, _, _)| name == key).or_else(|| {
            fields
                .iter()
                .find(|(name, _, _)| name.eq_ignore_ascii_case(key))
        });
        if let Some((name, kind, ty)) = field {
            telegram_decode_value(value, *kind, ty, &format!("{owner}.{name}"))?;
        }
    }
    Ok(())
}

/// telebot.v3 `Bot.Raw` + `extractMessage`: the HTTP status is ignored, the
/// `ok` envelope and the typed `Message` decide.
fn telegram_check_response(data: &[u8]) -> std::result::Result<(), String> {
    let value: Value = serde_json::from_slice(data).map_err(|e| e.to_string())?;
    let empty = serde_json::Map::new();
    let envelope = match &value {
        Value::Object(envelope) => envelope,
        Value::Null => &empty,
        other => {
            return Err(format!(
                "json: cannot unmarshal {} into Go value of type struct",
                go_json_kind(other)
            ))
        }
    };
    let typed = |name: &str, fits: fn(&Value) -> bool| {
        go_json_field(envelope, name).is_none_or(|v| v.is_null() || fits(v))
    };
    // `extractOk` treats an envelope it cannot decode as success and lets
    // `extractMessage` decide.
    let envelope_decodes = typed("ok", Value::is_boolean)
        && typed("error_code", Value::is_i64)
        && typed("description", Value::is_string)
        && typed("parameters", Value::is_object);
    if envelope_decodes {
        let ok = go_json_field(envelope, "ok")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !ok {
            let description = go_json_field(envelope, "description")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let code = go_json_field(envelope, "error_code")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            return Err(format!("telegram: {description} ({code})"));
        }
    }
    match go_json_field(envelope, "result") {
        None | Some(Value::Null) => Ok(()),
        Some(Value::Object(message)) => {
            telegram_decode_object(message, TELEGRAM_MESSAGE_FIELDS, "Message")
                .map_err(|e| format!("telebot: {e}"))
        }
        Some(Value::Bool(true)) => Err("telegram: result is True".into()),
        Some(other) => Err(format!(
            "telebot: json: cannot unmarshal {} into Go struct field .Result of type telebot.Message",
            go_json_kind(other)
        )),
    }
}
fn go_json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

pub struct Webex {
    pub config: WebexConfig,
    pub client: ReceiverClient,
}
impl Webex {
    pub fn new(config: WebexConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Webex {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let r = |s: &str| tt.text(s);
        let url = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let body = json!({"markdown":r(&self.config.message),"roomId":r(&self.config.room_id)});
        tt.check()?;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct MSTeams {
    pub config: MSTeamsConfig,
    pub client: ReceiverClient,
}
impl MSTeams {
    pub fn new(config: MSTeamsConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for MSTeams {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let r = |s: &str| tt.text(s);
        let color = if data.status == "resolved" {
            "00FF00"
        } else {
            "FF0000"
        };
        let url = if let Some(u) = &self.config.webhook_url {
            url_str(&Some(u.clone()))
        } else {
            file_or("", &self.config.webhook_url_file)?
        };
        let body = json!({"@context":"http://schema.org/extensions","type":"MessageCard","title":r(&self.config.title),"summary":r(&self.config.summary),"text":r(&self.config.text),"themeColor":color});
        tt.check()?;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}
pub struct MSTeamsV2 {
    pub config: MSTeamsV2Config,
    pub client: ReceiverClient,
}
impl MSTeamsV2 {
    pub fn new(config: MSTeamsV2Config) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for MSTeamsV2 {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let r = |s: &str| tt.text(s);
        let color = if data.status == "resolved" {
            "Good"
        } else if data.status == "firing" {
            "Attention"
        } else {
            "Default"
        };
        let url = if let Some(u) = &self.config.webhook_url {
            url_str(&Some(u.clone()))
        } else {
            file_or("", &self.config.webhook_url_file)?
        };
        let body = json!({"type":"message","attachments":[{"contentType":"application/vnd.microsoft.card.adaptive","contentUrl":null,"content":{"$schema":"http://adaptivecards.io/schemas/adaptive-card.json","type":"AdaptiveCard","version":"1.2","body":[{"type":"TextBlock","text":r(&self.config.title),"weight":"Bolder","size":"Medium","wrap":true,"style":"heading","color":color},{"type":"TextBlock","text":r(&self.config.text),"wrap":true}],"msteams":{"width":"full"}}}]});
        tt.check()?;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct Discord {
    pub config: DiscordConfig,
    pub client: ReceiverClient,
}
impl Discord {
    pub fn new(config: DiscordConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Discord {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let r = |s: &str| tt.text(s);
        let color = if data.status == "resolved" {
            0x00ff00
        } else if data.status == "firing" {
            0xff0000
        } else {
            0x808080
        };
        let url = if let Some(u) = &self.config.webhook_url {
            url_str(&Some(u.clone()))
        } else {
            file_or("", &self.config.webhook_url_file)?
        };
        let body = json!({"content":truncate_runes(&r(&self.config.content),2000).0,"username":self.config.username,"avatar_url":self.config.avatar_url,"embeds":[{"title":truncate_runes(&r(&self.config.title),256).0,"description":truncate_runes(&r(&self.config.message),4096).0,"color":color}]});
        tt.check()?;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct Rocketchat {
    pub config: RocketchatConfig,
    pub client: ReceiverClient,
}
impl Rocketchat {
    pub fn new(config: RocketchatConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Rocketchat {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let r = |s: &str| tt.text(s);
        let base = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let fields:Vec<Value>=self.config.fields.iter().map(|f|json!({"title":r(&f.title),"value":r(&f.value),"short":f.short.unwrap_or(self.config.short_fields)})).collect();
        let actions: Vec<Value> = self
            .config
            .actions
            .iter()
            .map(|a| json!({"type":"button","text":r(&a.text),"url":r(&a.url),"msg":r(&a.msg)}))
            .collect();
        let body = json!({"channel":r(&self.config.channel),"text":r(&self.config.text),"parseUrls":true,"alias":"","emoji":r(&self.config.emoji),"avatar":r(&self.config.icon_url),"attachments":[{"title":truncate_runes(&r(&self.config.title),250).0,"title_link":r(&self.config.title_link),"text":r(&self.config.text),"image_url":r(&self.config.image_url),"thumb_url":r(&self.config.thumb_url),"color":r(&self.config.color),"fields":fields,"actions":actions}],"actions":actions});
        let url = format!("{}api/v1/chat.postMessage", base);
        tt.check()?;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct Mattermost {
    pub config: MattermostConfig,
    pub client: ReceiverClient,
}
impl Mattermost {
    pub fn new(config: MattermostConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Mattermost {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let r = |s: &str| tt.text(s);
        let url = if let Some(u) = &self.config.webhook_url {
            url_str(&Some(u.clone()))
        } else {
            file_or("", &self.config.webhook_url_file)?
        };
        let fields:Vec<Value>=self.config.fields.iter().map(|f|json!({"title":r(&f.title),"value":r(&f.value),"short":f.short.unwrap_or(false)})).collect();
        let attachments = if self.config.attachments.is_empty() {
            json!([{"fallback":r(&self.config.fallback),"color":r(&self.config.color),"pretext":r(&self.config.pretext),"author_name":r(&self.config.author_name),"author_link":r(&self.config.author_link),"author_icon":r(&self.config.author_icon),"title":r(&self.config.title),"title_link":r(&self.config.title_link),"text":r(&self.config.text),"fields":fields,"thumb_url":r(&self.config.thumb_url),"footer":r(&self.config.footer),"footer_icon":r(&self.config.footer_icon),"image_url":r(&self.config.image_url)}])
        } else {
            serde_json::to_value(&self.config.attachments).unwrap_or(Value::Array(vec![]))
        };
        let mut body = json!({"text":r(&self.config.text),"channel":r(&self.config.channel),"username":r(&self.config.username),"icon_url":r(&self.config.icon_url),"icon_emoji":r(&self.config.icon_emoji),"attachments":attachments,"type":self.config.r#type});
        if let Some(p) = &self.config.props {
            body["props"] = json!({"card":r(&p.card)});
        }
        if let Some(p) = &self.config.priority {
            body["priority"] = json!({"priority":r(&p.priority),"requested_ack":p.requested_ack,"persistent_notifications":p.persistent_notifications});
        }
        tt.check()?;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct Incidentio {
    pub config: IncidentioConfig,
    pub client: ReceiverClient,
}
impl Incidentio {
    pub fn new(config: IncidentioConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Incidentio {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let n = if self.config.max_alerts > 0 {
            alerts.len().min(self.config.max_alerts as usize)
        } else {
            alerts.len()
        };
        let msg = WebhookMessage {
            data: ctx.data(&alerts[..n]),
            version: "4".into(),
            group_key: ctx.group_key.clone(),
            truncated_alerts: alerts.len().saturating_sub(n) as u64,
        };
        let url = if let Some(u) = &self.config.url {
            u.as_str().to_string()
        } else {
            file_or("", &self.config.url_file)?
        };
        let mut req = if self.config.alert_source_token.is_empty() {
            self.client.post(&url).await?
        } else {
            self.client.post_without_authorization(&url).await?
        };
        if !self.config.alert_source_token.is_empty() {
            req = req.bearer_auth(self.config.alert_source_token.expose());
        }
        let resp = req
            .header(reqwest::header::USER_AGENT, USER_AGENT_HEADER)
            .json(&msg)
            .send()
            .await
            .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
        check_response_codes(resp, &[429], true, false).await
    }
}

pub struct Jira {
    pub config: JiraConfig,
    pub client: ReceiverClient,
}
/// Go `issue` as far as the notifier reads it back from a search.
struct JiraIssue {
    key: String,
    status_category_key: Option<String>,
}
const JIRA_MAX_SUMMARY_RUNES: usize = 255;
const JIRA_MAX_DESCRIPTION_RUNES: usize = 32767;

/// Go `url.URL.JoinPath`: join with a single slash and clean the result.
fn join_url_path(base: &str, elem: &str) -> String {
    match url::Url::parse(base) {
        Ok(mut u) => {
            let mut parts: Vec<&str> = Vec::new();
            let joined = format!("{}/{elem}", u.path());
            for seg in joined.split('/') {
                match seg {
                    "" | "." => {}
                    ".." => {
                        parts.pop();
                    }
                    s => parts.push(s),
                }
            }
            u.set_path(&format!("/{}", parts.join("/")));
            u.to_string()
        }
        Err(_) => format!(
            "{}/{}",
            base.trim_end_matches('/'),
            elem.trim_start_matches('/')
        ),
    }
}
/// Go `%q` / `strconv.Quote`.
fn go_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{b}' => out.push_str("\\v"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                out.push_str(&format!("\\x{:02x}", c as u32));
            }
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
impl Jira {
    pub fn new(config: JiraConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
    fn base(&self) -> String {
        self.config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default()
    }
    fn is_api_v3(&self) -> bool {
        url::Url::parse(&self.base())
            .map(|u| u.path().trim_end_matches('/').ends_with("/3"))
            .unwrap_or(false)
    }
    /// Go `doAPIRequestFullPath`: returns the response body; transport errors are
    /// final, 5xx and 429 are retried.
    async fn do_request(
        &self,
        method: reqwest::Method,
        url: &str,
        body: Option<&Value>,
    ) -> Result<Vec<u8>> {
        let builder = match method {
            reqwest::Method::PUT => self.client.put(url).await?,
            reqwest::Method::GET => self.client.get(url).await?,
            _ => self.client.post(url).await?,
        };
        let mut builder = builder
            .header(reqwest::header::USER_AGENT, "Go-http-client/1.1")
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(reqwest::header::ACCEPT_LANGUAGE, "en");
        if let Some(body) = body {
            builder = builder
                .body(serde_json::to_vec(body).map_err(|e| NotifyError::Failed(e.to_string()))?);
        }
        let response = builder
            .send()
            .await
            .map_err(|e| NotifyError::Failed(redact_url(&e.to_string())))?;
        let status = response.status().as_u16();
        let bytes = response
            .bytes()
            .await
            .map_err(|e| NotifyError::Failed(e.to_string()))?;
        if (200..300).contains(&status) {
            return Ok(bytes.to_vec());
        }
        let msg = format!("status {status}: {}", String::from_utf8_lossy(&bytes));
        if status / 100 == 5 || status == 429 {
            Err(NotifyError::Recoverable(msg))
        } else {
            Err(NotifyError::Failed(msg))
        }
    }
    async fn api_request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Vec<u8>> {
        self.do_request(method, &join_url_path(&self.base(), path), body)
            .await
    }
    fn prepare_issue_request_body(&self, tt: &Tmpl<'_>, group_id: &str) -> Result<Value> {
        let text = |s: &str| -> std::result::Result<String, String> {
            let out = tt.text(s);
            match tt.error() {
                Some(e) => Err(e),
                None => Ok(out),
            }
        };
        let ctx_err = |what: &str, e: String| NotifyError::Failed(format!("{what}: {e}"));
        let summary =
            text(&self.config.summary.template).map_err(|e| ctx_err("summary template", e))?;
        let project = text(&self.config.project).map_err(|e| ctx_err("project template", e))?;
        let issue_type =
            text(&self.config.issue_type).map_err(|e| ctx_err("issue_type template", e))?;
        let mut custom = serde_json::Map::new();
        for (key, value) in &self.config.fields {
            let mut render_text = |s: &str| text(s);
            let rendered = deep_copy_with_template(value, &mut render_text)
                .map_err(|e| ctx_err("fields template", e))?;
            custom.insert(key.clone(), rendered);
        }
        let summary = truncate_runes(&summary, JIRA_MAX_SUMMARY_RUNES).0;
        let description = text(&self.config.description.template)
            .map_err(|e| ctx_err("description template", e))?;
        let description = truncate_runes(&description, JIRA_MAX_DESCRIPTION_RUNES).0;
        let mut fields = serde_json::Map::new();
        fields.insert("summary".into(), json!(summary));
        if self.is_api_v3() {
            let trimmed = description.trim();
            if !trimmed.is_empty() {
                let raw: Value = serde_json::from_str(trimmed).map_err(|_| {
                    NotifyError::Failed("description template: invalid JSON for API v3".into())
                })?;
                fields.insert("description".into(), raw);
            }
        } else if !description.is_empty() {
            fields.insert("description".into(), json!(description));
        }
        fields.insert("issuetype".into(), json!({"name": issue_type}));
        let mut labels = Vec::with_capacity(self.config.labels.len() + 1);
        for (i, label) in self.config.labels.iter().enumerate() {
            labels.push(text(label).map_err(|e| ctx_err(&format!("labels[{i}] template"), e))?);
        }
        labels.push(format!("ALERT{{{group_id}}}"));
        labels.sort();
        fields.insert("labels".into(), json!(labels));
        let priority = text(&self.config.priority).map_err(|e| ctx_err("priority template", e))?;
        if !priority.is_empty() {
            fields.insert("priority".into(), json!({"name": priority}));
        }
        fields.insert("project".into(), json!({"key": project}));
        for (k, v) in custom {
            fields.insert(k, v);
        }
        Ok(json!({"fields": Value::Object(fields)}))
    }
    async fn search_existing_issue(
        &self,
        tt: &Tmpl<'_>,
        group_label: &str,
        firing: bool,
    ) -> Result<Option<JiraIssue>> {
        let mut jql = String::new();
        if !self.config.wont_fix_resolution.is_empty() {
            jql.push_str(&format!(
                "(resolution is EMPTY or resolution != {}) and ",
                go_quote(&self.config.wont_fix_resolution)
            ));
        }
        let reopen_minutes = (self.config.reopen_duration.as_secs() / 60) as i64;
        if firing && !self.config.reopen_transition.is_empty() && reopen_minutes > 0 {
            jql.push_str(&format!(
                "(resolutiondate is EMPTY OR resolutiondate >= -{reopen_minutes}m) and "
            ));
        } else {
            jql.push_str("statusCategory != Done and ");
        }
        let alert_label = format!("ALERT{{{group_label}}}");
        let project = tt.text(&self.config.project);
        if let Some(e) = tt.error() {
            return Err(NotifyError::Failed(format!(
                "failed to look up existing issues: invalid project template or value: {e}"
            )));
        }
        jql.push_str(&format!(
            "project={} and labels={} order by status ASC,resolutiondate DESC",
            go_quote(&project),
            go_quote(&alert_label)
        ));
        let request = json!({"fields": ["status"], "jql": jql, "maxResults": 2});
        let base = self.base();
        let host_is_cloud = url::Url::parse(&base)
            .ok()
            .and_then(|u| u.host_str().map(|h| h.ends_with("atlassian.net")))
            .unwrap_or(false);
        let search_url = if self.config.api_type == "cloud"
            || (self.config.api_type == "auto" && host_is_cloud)
        {
            join_url_path(&base, "/search/jql").replacen("/rest/api/2/", "/rest/api/3/", 1)
        } else {
            join_url_path(&base, "/search")
        };
        let response = self
            .do_request(reqwest::Method::POST, &search_url, Some(&request))
            .await
            .map_err(|e| {
                wrap_error(
                    "failed to look up existing issues: HTTP request to JIRA API",
                    e,
                )
            })?;
        let parsed: Value = serde_json::from_slice(&response)
            .map_err(|e| NotifyError::Failed(format!("failed to look up existing issues: {e}")))?;
        jira_decode_search_result(&parsed)
            .map_err(|e| NotifyError::Failed(format!("failed to look up existing issues: {e}")))
    }
    async fn transition_issue(&self, issue: Option<&JiraIssue>, firing: bool) -> Result<()> {
        let Some(issue) = issue else {
            return Ok(());
        };
        let Some(category) = issue.status_category_key.as_deref() else {
            return Ok(());
        };
        if issue.key.is_empty() {
            return Ok(());
        }
        let transition = if firing {
            if category != "done" {
                return Ok(());
            }
            &self.config.reopen_transition
        } else {
            if category == "done" {
                return Ok(());
            }
            &self.config.resolve_transition
        };
        if transition.is_empty() {
            return Ok(());
        }
        let path = format!("issue/{}/transitions", issue.key);
        let listing = self.api_request(reqwest::Method::GET, &path, None).await?;
        let parsed: Value =
            serde_json::from_slice(&listing).map_err(|e| NotifyError::Failed(e.to_string()))?;
        let id = parsed
            .get("transitions")
            .and_then(Value::as_array)
            .and_then(|all| {
                all.iter().find_map(|t| {
                    (t.get("name").and_then(Value::as_str) == Some(transition.as_str()))
                        .then(|| t.get("id").and_then(Value::as_str).unwrap_or_default())
                })
            })
            .ok_or_else(|| {
                NotifyError::Failed(format!(
                    "can't find transition {transition} for issue {}",
                    issue.key
                ))
            })?
            .to_string();
        self.api_request(
            reqwest::Method::POST,
            &path,
            Some(&json!({"transition": {"id": id}})),
        )
        .await?;
        Ok(())
    }
}
/// `issueSearchResult{Issues []issue}` decoded like `encoding/json`: absent and null
/// fields are empty, a mistyped one fails the whole decode, and only the first issue is used.
fn jira_decode_search_result(v: &Value) -> std::result::Result<Option<JiraIssue>, String> {
    let obj = match v {
        Value::Null => return Ok(None),
        Value::Object(m) => m,
        other => {
            return Err(format!(
                "json: cannot unmarshal {} into Go value of type jira.issueSearchResult",
                go_json_kind(other)
            ))
        }
    };
    let issues = match go_json_field(obj, "issues") {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Array(issues)) => issues,
        Some(other) => {
            return Err(format!(
                "json: cannot unmarshal {} into Go struct field issueSearchResult.issues of type []jira.issue",
                go_json_kind(other)
            ))
        }
    };
    let mut first = None;
    for (i, issue) in issues.iter().enumerate() {
        let decoded = jira_decode_issue(issue)?;
        if i == 0 {
            first = Some(decoded);
        }
    }
    Ok(first)
}

fn jira_decode_issue(v: &Value) -> std::result::Result<JiraIssue, String> {
    const PATH: &str = "issueSearchResult.issues";
    let mismatch = |field: &str, got: &Value, ty: &str| {
        format!(
            "json: cannot unmarshal {} into Go struct field {PATH}.{field} of type {ty}",
            go_json_kind(got)
        )
    };
    let mut issue = JiraIssue {
        key: String::new(),
        status_category_key: None,
    };
    let obj = match v {
        Value::Null => return Ok(issue),
        Value::Object(m) => m,
        other => return Err(mismatch("", other, "jira.issue")),
    };
    match go_json_field(obj, "key") {
        None | Some(Value::Null) => {}
        Some(Value::String(key)) => issue.key = key.clone(),
        Some(other) => return Err(mismatch("key", other, "string")),
    }
    if let Some(transition) = go_json_field(obj, "transition") {
        jira_decode_id_name(transition, "transition")?;
    }
    let fields = match go_json_field(obj, "fields") {
        None | Some(Value::Null) => return Ok(issue),
        Some(Value::Object(fields)) => fields,
        Some(other) => return Err(mismatch("fields", other, "jira.issueFields")),
    };
    for name in ["issuetype", "priority", "resolution"] {
        if let Some(v) = go_json_field(fields, name) {
            jira_decode_id_name(v, name)?;
        }
    }
    let typed = |name: &str, kind: GoKind, ty: &str| match go_json_field(fields, name) {
        Some(v) => telegram_decode_value(v, kind, ty, &format!("{PATH}.fields.{name}")),
        None => Ok(()),
    };
    typed("labels", GoKind::StrArr, "[]string")?;
    typed("summary", GoKind::Str, "string")?;
    typed("project", GoKind::Obj, "jira.issueProject")?;
    if let Some(Value::Object(project)) = go_json_field(fields, "project") {
        if let Some(key) = go_json_field(project, "key") {
            telegram_decode_value(
                key,
                GoKind::Str,
                "string",
                &format!("{PATH}.fields.project.key"),
            )?;
        }
    }
    match go_json_field(fields, "status") {
        None | Some(Value::Null) => {}
        Some(Value::Object(status)) => {
            if let Some(name) = go_json_field(status, "name") {
                telegram_decode_value(
                    name,
                    GoKind::Str,
                    "string",
                    &format!("{PATH}.fields.status.name"),
                )?;
            }
            match go_json_field(status, "statusCategory") {
                None | Some(Value::Null) => {}
                Some(Value::Object(category)) => match go_json_field(category, "key") {
                    None | Some(Value::Null) => {}
                    Some(Value::String(key)) => issue.status_category_key = Some(key.clone()),
                    Some(other) => {
                        return Err(mismatch(
                            "fields.status.statusCategory.key",
                            other,
                            "string",
                        ))
                    }
                },
                Some(other) => {
                    return Err(mismatch("fields.status.statusCategory", other, "struct"))
                }
            }
        }
        Some(other) => return Err(mismatch("fields.status", other, "jira.issueStatus")),
    }
    Ok(issue)
}

fn jira_decode_id_name(v: &Value, field: &str) -> std::result::Result<(), String> {
    match v {
        Value::Null => Ok(()),
        Value::Object(m) => {
            for name in ["id", "name"] {
                if let Some(v) = go_json_field(m, name) {
                    telegram_decode_value(
                        v,
                        GoKind::Str,
                        "string",
                        &format!("issueSearchResult.issues.{field}.{name}"),
                    )?;
                }
            }
            Ok(())
        }
        other => Err(format!(
            "json: cannot unmarshal {} into Go struct field issueSearchResult.issues.{field} of type jira.idNameValue",
            go_json_kind(other)
        )),
    }
}

fn wrap_error(context: &str, err: NotifyError) -> NotifyError {
    match err {
        NotifyError::Recoverable(m) => NotifyError::Recoverable(format!("{context}: {m}")),
        NotifyError::Failed(m) => NotifyError::Failed(format!("{context}: {m}")),
        other => other,
    }
}
#[async_trait]
impl Notifier for Jira {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let firing = data.status != "resolved";
        let group_id = group_key_sha256(&ctx.group_key);
        let mut existing = self.search_existing_issue(&tt, &group_id, firing).await?;
        if existing.is_none() {
            // Issues created before the label switched to the group-key hash carry
            // `ALERT{<raw group key>}`; the PUT below rewrites their labels with the
            // hashed one, which migrates them.
            existing = self
                .search_existing_issue(&tt, &ctx.group_key, firing)
                .await?;
        }
        let (method, path) = match &existing {
            None => {
                if !firing {
                    return Ok(false);
                }
                (reqwest::Method::POST, "issue".to_string())
            }
            Some(issue) => (reqwest::Method::PUT, format!("issue/{}", issue.key)),
        };
        let mut body = self.prepare_issue_request_body(&tt, &group_id)?;
        if method == reqwest::Method::PUT {
            if let Some(fields) = body.get_mut("fields").and_then(Value::as_object_mut) {
                if self.config.description.enable_update == Some(false) {
                    fields.remove("description");
                }
                if self.config.summary.enable_update == Some(false) {
                    fields.remove("summary");
                }
            }
        }
        self.api_request(method.clone(), &path, Some(&body))
            .await
            .map_err(|e| wrap_error(&format!("failed to {method} request to {path:?}"), e))?;
        self.transition_issue(existing.as_ref(), firing).await?;
        Ok(false)
    }
}

/// SNS HTTP query-protocol publisher with AWS Signature Version 4 signing.
/// Credential discovery (ECS, IMDS, STS) carries the workload's own tokens, so
/// it never goes through a receiver's tenant-controlled proxy or TLS settings.
/// Unlike the receiver clients, it keeps honouring HTTP(S)_PROXY from the environment, the only
/// way to reach STS, ECS or IMDS through an egress proxy here.
fn credentials_client() -> &'static ReceiverClient {
    static CLIENT: std::sync::OnceLock<ReceiverClient> = std::sync::OnceLock::new();
    CLIENT.get_or_init(|| ReceiverClient::Direct(Client::new()))
}

pub struct Sns {
    pub config: SnsConfig,
    pub client: ReceiverClient,
}
impl Sns {
    pub fn new(config: SnsConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}

#[derive(Debug, Clone)]
struct AwsCredentials {
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let mut mac = Hmac::<Sha256>::new_from_slice(key)
        .unwrap_or_else(|_| unreachable!("HMAC accepts keys of any size"));
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn sha256_hex(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(data);
    hex::encode(h.finalize())
}

struct Ini {
    sections: BTreeMap<String, BTreeMap<String, String>>,
}
impl Ini {
    fn load(path: &str) -> std::result::Result<Self, String> {
        let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
        let mut sections = BTreeMap::new();
        let mut current = BTreeMap::new();
        let mut name = "default".to_string();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with(['#', ';']) {
                continue;
            }
            if let Some(section) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
                sections.insert(name.clone(), std::mem::take(&mut current));
                name = section.trim().to_string();
            } else if let Some((k, v)) = line.split_once('=') {
                current.insert(k.trim().to_string(), v.trim().to_string());
            }
        }
        sections.insert(name, current);
        Ok(Self { sections })
    }
    fn section(&self, name: &str) -> std::result::Result<&BTreeMap<String, String>, String> {
        self.sections
            .get(name)
            .ok_or_else(|| "missing section".into())
    }
}

struct SnsCredentialsConfig {
    access_key: String,
    secret_key: String,
    profile: String,
    role_arn: String,
    external_id: String,
    /// Effective receiver region (`sigv4.region`, else the default chain);
    /// used for STS endpoint selection and signing, like the AWS SDK's
    /// `config.WithRegion`.
    region: String,
}

impl SnsCredentialsConfig {
    fn effective_region(&self) -> String {
        if self.region.is_empty() {
            sns_region(&self.profile)
        } else {
            self.region.clone()
        }
    }
}

fn sns_env_credentials() -> Option<AwsCredentials> {
    let access_key = std::env::var("AWS_ACCESS_KEY_ID").unwrap_or_default();
    let secret_key = std::env::var("AWS_SECRET_ACCESS_KEY").unwrap_or_default();
    if access_key.is_empty() || secret_key.is_empty() {
        return None;
    }
    Some(AwsCredentials {
        access_key,
        secret_key,
        session_token: std::env::var("AWS_SESSION_TOKEN")
            .ok()
            .filter(|v| !v.is_empty()),
    })
}

async fn sns_credentials(
    config: &SnsCredentialsConfig,
    client: &ReceiverClient,
) -> Result<AwsCredentials> {
    let region = config.effective_region();
    let source = if !config.access_key.is_empty() {
        AwsCredentials {
            access_key: config.access_key.clone(),
            secret_key: config.secret_key.clone(),
            session_token: None,
        }
    } else {
        sns_credentials_from_default_chain(&config.profile, client, &region).await?
    };
    if config.role_arn.is_empty() {
        return Ok(source);
    }
    sns_assume_role(
        client,
        &source,
        &config.role_arn,
        &config.external_id,
        "",
        &region,
    )
    .await
}

async fn sns_credentials_from_default_chain(
    profile: &str,
    client: &ReceiverClient,
    region: &str,
) -> Result<AwsCredentials> {
    if !profile.is_empty() {
        let Some(values) = sns_shared_profile_data(profile) else {
            return Err(NotifyError::Failed(format!(
                "failed to get shared config profile, {profile}"
            )));
        };
        return sns_credentials_from_profile(profile, &values, client, region).await;
    }
    if let Some(creds) = sns_env_credentials() {
        return Ok(creds);
    }
    let token_file = std::env::var("AWS_WEB_IDENTITY_TOKEN_FILE").unwrap_or_default();
    let web_identity_role = std::env::var("AWS_ROLE_ARN").unwrap_or_default();
    if !token_file.is_empty() && !web_identity_role.is_empty() {
        let token = std::fs::read_to_string(&token_file)
            .map_err(|e| NotifyError::Failed(format!("read web identity token: {e}")))?;
        let session = std::env::var("AWS_ROLE_SESSION_NAME").unwrap_or_default();
        return sns_sts_web_identity_with_session(
            client,
            region,
            &web_identity_role,
            token.trim(),
            &session,
        )
        .await;
    }
    if let Some(values) = sns_shared_profile_data("") {
        return sns_credentials_from_profile("", &values, client, region).await;
    }
    if let Some(creds) = sns_ecs_credentials(client).await? {
        return Ok(creds);
    }
    sns_imds_credentials(client).await
}

/// Maximum `source_profile` chain length before it is treated as a cycle.
const SNS_MAX_SOURCE_PROFILE_DEPTH: usize = 8;

/// AWS SDK `resolveCredsFromProfile`: a `source_profile` is resolved from
/// the shared config/credentials files (recursively), never from the
/// container or instance metadata fallbacks; each profile in the chain then
/// assumes its own `role_arn`.
async fn sns_credentials_from_profile(
    profile: &str,
    values: &BTreeMap<String, String>,
    client: &ReceiverClient,
    region: &str,
) -> Result<AwsCredentials> {
    let mut chain: Vec<(String, BTreeMap<String, String>)> =
        vec![(profile.to_string(), values.clone())];
    loop {
        let (name, current) = chain.last().cloned().unwrap_or_default();
        let source = current.get("source_profile").cloned().unwrap_or_default();
        if source.is_empty() {
            break;
        }
        if source == name {
            // AWS SDK `setFromIniSections`: the self-linked instance only
            // contributes static keys; without them it is a cycle, never a
            // fall-through to container/instance metadata.
            let has_keys = ["aws_access_key_id", "aws_secret_access_key"]
                .iter()
                .all(|k| current.get(*k).is_some_and(|v| !v.is_empty()));
            if has_keys {
                break;
            }
            return Err(NotifyError::Failed(format!(
                "failed to resolve source_profile chain for profile {profile}: profile {source} names itself as source_profile without static credentials (cycle)"
            )));
        }
        if chain.len() > SNS_MAX_SOURCE_PROFILE_DEPTH || chain.iter().any(|(n, _)| *n == source) {
            return Err(NotifyError::Failed(format!(
                "failed to resolve source_profile chain for profile {profile}: cycle or too deep at {source}"
            )));
        }
        let Some(source_values) = sns_shared_profile_data(&source) else {
            return Err(NotifyError::Failed(format!(
                "failed to get shared config profile, {source}"
            )));
        };
        chain.push((source, source_values));
    }
    let (_, base) = chain.last().cloned().unwrap_or_default();
    let value = |v: &BTreeMap<String, String>, k: &str| v.get(k).cloned().unwrap_or_default();
    let access_key = value(&base, "aws_access_key_id");
    let secret_key = value(&base, "aws_secret_access_key");
    let credential_source = value(&base, "credential_source");
    let token_file = value(&base, "web_identity_token_file");
    let base_role = value(&base, "role_arn");
    let mut credentials = if !access_key.is_empty() && !secret_key.is_empty() {
        AwsCredentials {
            access_key,
            secret_key,
            session_token: Some(value(&base, "aws_session_token")).filter(|v| !v.is_empty()),
        }
    } else if !credential_source.is_empty() {
        match credential_source.as_str() {
            "Environment" => sns_env_credentials().ok_or_else(|| {
                NotifyError::Failed(
                    "credential_source Environment: no credentials in environment".into(),
                )
            })?,
            "Ec2InstanceMetadata" => sns_imds_credentials(client).await?,
            "EcsContainer" => sns_ecs_credentials(client).await?.ok_or_else(|| {
                NotifyError::Failed(
                    "credential_source EcsContainer: container credentials not configured".into(),
                )
            })?,
            other => {
                return Err(NotifyError::Failed(format!(
                    "unsupported credential_source {other:?}"
                )))
            }
        }
    } else if !token_file.is_empty() && !base_role.is_empty() {
        let token = std::fs::read_to_string(token_file)
            .map_err(|e| NotifyError::Failed(format!("read web identity token: {e}")))?;
        let creds = sns_sts_web_identity_with_session(
            client,
            region,
            &base_role,
            token.trim(),
            &value(&base, "role_session_name"),
        )
        .await?;
        if chain.len() == 1 {
            return Ok(creds);
        }
        chain.pop();
        creds
    } else if chain.len() > 1 {
        let (name, _) = chain.last().cloned().unwrap_or_default();
        return Err(NotifyError::Failed(format!(
            "source_profile {name} has no static credentials, credential_source or web identity"
        )));
    } else if let Some(creds) = sns_ecs_credentials(client).await? {
        creds
    } else {
        sns_imds_credentials(client).await?
    };
    for (_, step) in chain.iter().rev() {
        let role_arn = value(step, "role_arn");
        if role_arn.is_empty() {
            continue;
        }
        credentials = sns_assume_role(
            client,
            &credentials,
            &role_arn,
            &value(step, "external_id"),
            &value(step, "role_session_name"),
            region,
        )
        .await?;
    }
    Ok(credentials)
}

fn sns_region(profile: &str) -> String {
    let env_region = std::env::var("AWS_REGION")
        .or_else(|_| std::env::var("AWS_DEFAULT_REGION"))
        .ok()
        .filter(|v| !v.is_empty());
    if let Some(region) = env_region {
        return region;
    }
    if let Some(region) = sns_profile_value(profile, "region").filter(|r| !r.is_empty()) {
        return region;
    }
    if !profile.is_empty() {
        return String::new();
    }
    let env_profile = std::env::var("AWS_PROFILE")
        .or_else(|_| std::env::var("AWS_DEFAULT_PROFILE"))
        .ok()
        .filter(|v| !v.is_empty());
    if let Some(profile) = env_profile {
        if let Some(region) = sns_profile_value(&profile, "region") {
            return region;
        }
    }
    String::new()
}

fn aws_home() -> String {
    std::env::var("HOME").unwrap_or_default()
}

fn sns_shared_profile_data(profile: &str) -> Option<BTreeMap<String, String>> {
    let profile = if profile.is_empty() {
        std::env::var("AWS_PROFILE")
            .or_else(|_| std::env::var("AWS_DEFAULT_PROFILE"))
            .unwrap_or_else(|_| "default".into())
    } else {
        profile.to_string()
    };
    let home = aws_home();
    let creds_file = std::env::var("AWS_SHARED_CREDENTIALS_FILE")
        .unwrap_or_else(|_| format!("{home}/.aws/credentials"));
    let config_file =
        std::env::var("AWS_CONFIG_FILE").unwrap_or_else(|_| format!("{home}/.aws/config"));
    let mut merged = BTreeMap::new();
    if let Ok(ini) = Ini::load(&config_file) {
        let section = if profile == "default" {
            "default".into()
        } else {
            format!("profile {profile}")
        };
        if let Ok(values) = ini.section(&section) {
            merged.extend(values.clone());
        }
    }
    if let Ok(ini) = Ini::load(&creds_file) {
        if let Ok(values) = ini.section(&profile) {
            merged.extend(values.clone());
        }
    }
    (!merged.is_empty()).then_some(merged)
}

fn sns_profile_value(profile: &str, key: &str) -> Option<String> {
    sns_shared_profile_data(profile).and_then(|p| p.get(key).cloned())
}

async fn sns_ecs_credentials(client: &ReceiverClient) -> Result<Option<AwsCredentials>> {
    let relative = std::env::var("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI").unwrap_or_default();
    let full = std::env::var("AWS_CONTAINER_CREDENTIALS_FULL_URI").unwrap_or_default();
    if relative.is_empty() && full.is_empty() {
        return Ok(None);
    }
    let url = if !relative.is_empty() {
        format!("http://169.254.170.2{relative}")
    } else {
        full
    };
    sns_ecs_credentials_from_url(client, &url).await.map(Some)
}

async fn sns_ecs_credentials_from_url(
    client: &ReceiverClient,
    url: &str,
) -> Result<AwsCredentials> {
    let mut token = std::env::var("AWS_CONTAINER_AUTHORIZATION_TOKEN").unwrap_or_default();
    let token_file = std::env::var("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE").unwrap_or_default();
    if !token_file.is_empty() {
        token = std::fs::read_to_string(token_file).unwrap_or_default();
    }
    let mut req = if token.is_empty() {
        client.get(url).await?
    } else {
        client.get_without_authorization(url).await?
    };
    if !token.is_empty() {
        req = req.header("Authorization", token.trim());
    }
    let response = req
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    let body: Value = response
        .json()
        .await
        .map_err(|e| NotifyError::Failed(e.to_string()))?;
    Ok(AwsCredentials {
        access_key: body["AccessKeyId"].as_str().unwrap_or_default().into(),
        secret_key: body["SecretAccessKey"].as_str().unwrap_or_default().into(),
        session_token: body["Token"].as_str().map(str::to_string),
    })
}

async fn sns_imds_credentials(client: &ReceiverClient) -> Result<AwsCredentials> {
    if std::env::var("AWS_EC2_METADATA_DISABLED").is_ok_and(|v| v.eq_ignore_ascii_case("true")) {
        return Err(NotifyError::Failed(
            "SNS requires AWS SigV4 access key and secret key".into(),
        ));
    }
    let endpoint = std::env::var("AWS_EC2_METADATA_SERVICE_ENDPOINT")
        .unwrap_or_else(|_| "http://169.254.169.254".into())
        .trim_end_matches('/')
        .to_string();
    let token = client
        .put(&format!("{endpoint}/latest/api/token"))
        .await?
        .header("X-aws-ec2-metadata-token-ttl-seconds", "21600")
        .send()
        .await
        .ok()
        .filter(|r| r.status().is_success())
        .map(|r| async move { r.text().await.unwrap_or_default() });
    let token = match token {
        Some(token) => token.await,
        None => String::new(),
    };
    let mut role_req = client
        .get(&format!(
            "{endpoint}/latest/meta-data/iam/security-credentials/"
        ))
        .await?;
    if !token.is_empty() {
        role_req = role_req.header("X-aws-ec2-metadata-token", token.clone());
    }
    let role = role_req
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?
        .text()
        .await
        .map_err(|e| NotifyError::Failed(e.to_string()))?;
    let mut req = client
        .get(&format!(
            "{endpoint}/latest/meta-data/iam/security-credentials/{role}"
        ))
        .await?;
    if !token.is_empty() {
        req = req.header("X-aws-ec2-metadata-token", token);
    }
    let body: Value = req
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?
        .json()
        .await
        .map_err(|e| NotifyError::Failed(e.to_string()))?;
    let access_key = body["AccessKeyId"].as_str().unwrap_or_default();
    let secret_key = body["SecretAccessKey"].as_str().unwrap_or_default();
    if access_key.is_empty() || secret_key.is_empty() {
        return Err(NotifyError::Failed(
            "SNS requires AWS SigV4 access key and secret key".into(),
        ));
    }
    Ok(AwsCredentials {
        access_key: access_key.into(),
        secret_key: secret_key.into(),
        session_token: body["Token"].as_str().map(str::to_string),
    })
}

fn sns_sts_endpoint(region: &str) -> String {
    std::env::var("AWS_ENDPOINT_URL_STS")
        .unwrap_or_else(|_| format!("https://sts.{region}.amazonaws.com/"))
}

async fn sns_assume_role(
    client: &ReceiverClient,
    source: &AwsCredentials,
    role_arn: &str,
    external_id: &str,
    role_session_name: &str,
    region: &str,
) -> Result<AwsCredentials> {
    let session_name = if role_session_name.is_empty() {
        std::env::var("AWS_ROLE_SESSION_NAME")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| {
                format!(
                    "aws-go-sdk-{}",
                    Utc::now().timestamp_nanos_opt().unwrap_or_default()
                )
            })
    } else {
        role_session_name.to_string()
    };
    let body = {
        let mut body = url::form_urlencoded::Serializer::new(String::new());
        body.append_pair("Action", "AssumeRole")
            .append_pair("Version", "2011-06-15")
            .append_pair("RoleArn", role_arn)
            .append_pair("RoleSessionName", &session_name);
        if !external_id.is_empty() {
            body.append_pair("ExternalId", external_id);
        }
        body.finish()
    };
    sns_sts_request(client, region, source, body).await
}

async fn sns_sts_web_identity_with_session(
    client: &ReceiverClient,
    region: &str,
    role_arn: &str,
    token: &str,
    profile_session_name: &str,
) -> Result<AwsCredentials> {
    let session_name = if !profile_session_name.is_empty() {
        profile_session_name.to_string()
    } else {
        std::env::var("AWS_ROLE_SESSION_NAME")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| {
                format!(
                    "aws-go-sdk-{}",
                    Utc::now().timestamp_nanos_opt().unwrap_or_default()
                )
            })
    };
    let body = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("Action", "AssumeRoleWithWebIdentity")
        .append_pair("Version", "2011-06-15")
        .append_pair("RoleArn", role_arn)
        .append_pair("RoleSessionName", &session_name)
        .append_pair("WebIdentityToken", token)
        .finish();
    let sts_url = sns_sts_endpoint(region);
    let response = client
        .post(&sts_url)
        .await?
        .header("content-type", "application/x-www-form-urlencoded")
        .body(body)
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    sns_sts_response(response).await
}

async fn sns_sts_request(
    client: &ReceiverClient,
    region: &str,
    source: &AwsCredentials,
    body: String,
) -> Result<AwsCredentials> {
    let content_type = "application/x-www-form-urlencoded";
    let url = sns_sts_endpoint(region);
    let headers = sigv4_authorization_for_service(
        "POST",
        &url,
        &body,
        content_type,
        source,
        region,
        "sts",
        Utc::now(),
    )?;
    let mut req = client
        .post_without_authorization(&url)
        .await?
        .header(reqwest::header::CONTENT_TYPE, content_type)
        .body(body);
    for (name, value) in headers {
        req = req.header(name, value);
    }
    let response = req
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    sns_sts_response(response).await
}

async fn sns_sts_response(response: reqwest::Response) -> Result<AwsCredentials> {
    if !response.status().is_success() {
        return Err(NotifyError::Recoverable(format!(
            "STS request failed: {}",
            response.status()
        )));
    }
    let body = response
        .text()
        .await
        .map_err(|e| NotifyError::Failed(e.to_string()))?;
    let mut xml = quick_xml::Reader::from_str(&body);
    xml.config_mut().trim_text(true);
    let mut access_key = String::new();
    let mut secret_key = String::new();
    let mut session_token = None;
    let mut current = String::new();
    loop {
        match xml.read_event() {
            Ok(quick_xml::events::Event::Start(e)) => {
                current = String::from_utf8_lossy(e.name().as_ref()).to_string();
            }
            Ok(quick_xml::events::Event::Text(text)) => {
                let value = text.unescape().unwrap_or_default().to_string();
                match current.as_str() {
                    "AccessKeyId" => access_key = value,
                    "SecretAccessKey" => secret_key = value,
                    "SessionToken" => session_token = Some(value),
                    _ => {}
                }
            }
            Ok(quick_xml::events::Event::End(_)) => current.clear(),
            Ok(quick_xml::events::Event::Eof) => break,
            Err(e) => return Err(NotifyError::Failed(e.to_string())),
            _ => {}
        }
    }
    if access_key.is_empty() || secret_key.is_empty() {
        return Err(NotifyError::Failed(
            "STS response missing credentials".into(),
        ));
    }
    Ok(AwsCredentials {
        access_key,
        secret_key,
        session_token,
    })
}

fn sns_publish_form(
    message: String,
    subject: String,
    attrs: BTreeMap<String, String>,
    topic_arn: String,
    target_arn: String,
    phone_number: String,
) -> String {
    let mut pairs = vec![
        ("Action".to_string(), "Publish".to_string()),
        ("Version".to_string(), "2010-03-31".to_string()),
        ("Message".to_string(), message),
    ];
    if !subject.is_empty() {
        pairs.push(("Subject".into(), subject));
    }
    if !topic_arn.is_empty() {
        pairs.push(("TopicArn".into(), topic_arn));
    }
    if !target_arn.is_empty() {
        pairs.push(("TargetArn".into(), target_arn));
    }
    if !phone_number.is_empty() {
        pairs.push(("PhoneNumber".into(), phone_number));
    }
    for (i, (name, value)) in attrs.into_iter().enumerate() {
        let n = i + 1;
        pairs.push((format!("MessageAttributes.entry.{n}.Name"), name));
        pairs.push((
            format!("MessageAttributes.entry.{n}.Value.DataType"),
            "String".into(),
        ));
        pairs.push((
            format!("MessageAttributes.entry.{n}.Value.StringValue"),
            value,
        ));
    }
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (k, v) in pairs {
        serializer.append_pair(&k, &v);
    }
    serializer.finish()
}

fn sigv4_authorization(
    method: &str,
    url: &str,
    body: &str,
    content_type: &str,
    credentials: &AwsCredentials,
    region: &str,
    now: DateTime<Utc>,
) -> Result<Vec<(String, String)>> {
    sigv4_authorization_for_service(
        method,
        url,
        body,
        content_type,
        credentials,
        region,
        "sns",
        now,
    )
}

#[allow(clippy::too_many_arguments)]
fn sigv4_authorization_for_service(
    method: &str,
    url: &str,
    body: &str,
    content_type: &str,
    credentials: &AwsCredentials,
    region: &str,
    service: &str,
    now: DateTime<Utc>,
) -> Result<Vec<(String, String)>> {
    let parsed = url::Url::parse(url).map_err(|e| NotifyError::Failed(e.to_string()))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| NotifyError::Failed("SNS endpoint has no host".into()))?;
    let host = match parsed.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    };
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date = now.format("%Y%m%d").to_string();
    let payload_hash = sha256_hex(body.as_bytes());
    let canonical_headers =
        format!("content-type:{content_type}\nhost:{host}\nx-amz-date:{amz_date}\n");
    let signed_headers = if credentials.session_token.is_some() {
        "content-type;host;x-amz-date;x-amz-security-token"
    } else {
        "content-type;host;x-amz-date"
    };
    let canonical_headers = match &credentials.session_token {
        Some(token) => format!("{canonical_headers}x-amz-security-token:{token}\n"),
        None => canonical_headers,
    };
    let canonical_request =
        format!("{method}\n/\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let k_date = hmac_sha256(
        format!("AWS4{}", credentials.secret_key).as_bytes(),
        date.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        credentials.access_key
    );
    let mut headers = vec![
        ("Authorization".into(), authorization),
        ("x-amz-date".into(), amz_date),
        ("host".into(), host),
    ];
    if let Some(token) = &credentials.session_token {
        headers.push(("x-amz-security-token".into(), token.clone()));
    }
    Ok(headers)
}

#[async_trait]
impl Notifier for Sns {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let r = |s: &str| tt.text(s);
        let attrs = self
            .config
            .attributes
            .iter()
            .map(|(k, v)| (r(k), r(v)))
            .collect();
        let message = r(&self.config.message);
        let subject = r(&self.config.subject);
        let topic_arn = r(&self.config.topic_arn);
        let target_arn = r(&self.config.target_arn);
        let phone_number = r(&self.config.phone_number);
        let mut body = sns_publish_form(
            message,
            subject,
            attrs,
            topic_arn.clone(),
            target_arn,
            phone_number,
        );
        if topic_arn.ends_with(".fifo") {
            let group_id = crate::notify::group_key_sha256(&ctx.group_key);
            let mut serializer = url::form_urlencoded::Serializer::new(String::new());
            for (k, v) in url::form_urlencoded::parse(body.as_bytes()) {
                serializer.append_pair(&k, &v);
            }
            serializer.append_pair("MessageDeduplicationId", &group_id);
            serializer.append_pair("MessageGroupId", &group_id);
            body = serializer.finish();
        }
        let api_url = r(&self.config.api_url);
        if let Some(e) = tt.error() {
            return Err(NotifyError::Recoverable(format!("templating error: {e}")));
        }
        let region = if self.config.sigv4.region.is_empty() {
            sns_region(&self.config.sigv4.profile)
        } else {
            self.config.sigv4.region.clone()
        };
        if region.is_empty() {
            return Err(NotifyError::Failed(
                "region not configured in sns.sigv4.region or in default credentials chain".into(),
            ));
        }
        let url = if api_url.is_empty() {
            format!("https://sns.{region}.amazonaws.com/")
        } else {
            api_url
        };
        let credentials = sns_credentials(
            &SnsCredentialsConfig {
                access_key: self.config.sigv4.access_key.clone(),
                secret_key: self.config.sigv4.secret_key.expose().to_string(),
                profile: self.config.sigv4.profile.clone(),
                role_arn: self.config.sigv4.role_arn.clone(),
                external_id: self.config.sigv4.external_id.clone(),
                region: region.clone(),
            },
            credentials_client(),
        )
        .await?;
        let content_type = "application/x-www-form-urlencoded; charset=utf-8";
        let headers = sigv4_authorization(
            "POST",
            &url,
            &body,
            content_type,
            &credentials,
            &region,
            Utc::now(),
        )?;
        let mut req = self
            .client
            .post_without_authorization(&url)
            .await?
            .header(reqwest::header::CONTENT_TYPE, content_type)
            .body(body);
        for (name, value) in headers {
            req = req.header(name, value);
        }
        let response = req
            .send()
            .await
            .map_err(|e| NotifyError::Recoverable(redact_url(&e.to_string())))?;
        check_response(response).await
    }
}
/// Minimal SMTP client supporting EHLO, STARTTLS and AUTH PLAIN.
pub struct Email {
    pub config: EmailConfig,
}
impl Email {
    pub fn new(config: EmailConfig) -> Self {
        Self { config }
    }
}

/// Go `net/smtp` `validateLine`, extended to NUL: a command or header
/// built from rendered data must stay on a single line.
pub fn smtp_validate_line(line: &str) -> Result<()> {
    if line.contains(['\r', '\n', '\0']) {
        return Err(NotifyError::Failed(
            "smtp: A line must not contain CR, LF or NUL".into(),
        ));
    }
    Ok(())
}

/// A complete SMTP reply (RFC 5321 4.2), possibly multi-line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SmtpReply {
    pub code: u16,
    pub lines: Vec<String>,
}

impl SmtpReply {
    pub fn raw(&self) -> String {
        self.lines.join("\r\n")
    }
}

/// Read one complete reply: loop over reads until a final `NNN ` (or bare
/// `NNN`) line terminated by CRLF; `NNN-` lines are continuations. EOF
/// before the reply is complete is an error. Bytes after the reply stay in
/// `rd` for the next read.
pub async fn smtp_read_reply<S>(stream: &mut S, rd: &mut Vec<u8>) -> Result<SmtpReply>
where
    S: tokio::io::AsyncRead + Unpin,
{
    let mut code = None;
    let mut lines = Vec::new();
    let mut total = 0usize;
    loop {
        while let Some(end) = rd.iter().position(|b| *b == b'\n') {
            if end > SMTP_MAX_REPLY_LINE {
                return Err(smtp_reply_too_long("line"));
            }
            total += end + 1;
            if total > SMTP_MAX_REPLY_BYTES {
                return Err(smtp_reply_too_long("multi-line reply"));
            }
            let mut line: Vec<u8> = rd.drain(..=end).collect();
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            let line = String::from_utf8_lossy(&line).to_string();
            let bytes = line.as_bytes();
            if bytes.len() < 3 || !bytes[..3].iter().all(u8::is_ascii_digit) {
                return Err(NotifyError::Recoverable(format!(
                    "SMTP: short or malformed response: {line:?}"
                )));
            }
            let this: u16 = line[..3].parse().unwrap_or_default();
            if code.is_some_and(|c| c != this) {
                return Err(NotifyError::Recoverable(format!(
                    "SMTP: mismatched multi-line response code: {line:?}"
                )));
            }
            code = Some(this);
            let last = match bytes.get(3) {
                None | Some(b' ') => true,
                Some(b'-') => false,
                Some(_) => {
                    return Err(NotifyError::Recoverable(format!(
                        "SMTP: malformed response: {line:?}"
                    )))
                }
            };
            lines.push(line);
            if last {
                return Ok(SmtpReply { code: this, lines });
            }
        }
        if rd.len() > SMTP_MAX_REPLY_LINE {
            return Err(smtp_reply_too_long("line"));
        }
        let mut chunk = [0u8; 4096];
        let n = stream
            .read(&mut chunk)
            .await
            .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
        if n == 0 {
            return Err(NotifyError::Recoverable(
                "SMTP: unexpected EOF before a complete reply".into(),
            ));
        }
        rd.extend_from_slice(&chunk[..n]);
    }
}

/// Longest single SMTP reply line accepted from a smarthost.
pub const SMTP_MAX_REPLY_LINE: usize = 8 << 10;
/// Largest complete (multi-line) SMTP reply accepted from a smarthost.
pub const SMTP_MAX_REPLY_BYTES: usize = 64 << 10;
/// QUIT after an accepted message is cleanup only; never wait on it long.
const SMTP_QUIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

fn smtp_reply_too_long(what: &str) -> NotifyError {
    NotifyError::Recoverable(format!("SMTP: response {what} too long"))
}

/// Go `textproto.Reader.ReadResponse(expectCode)`: a 3-digit `expect` must
/// match exactly, a 2-digit one matches its prefix (`25` accepts 250/251).
fn smtp_expect(reply: SmtpReply, expect: u16) -> Result<String> {
    let matches = match expect {
        100..=999 => reply.code == expect,
        10..=99 => reply.code / 10 == expect,
        _ => reply.code / 100 == expect,
    };
    if matches {
        Ok(reply.raw())
    } else {
        Err(NotifyError::Recoverable(format!("SMTP: {}", reply.raw())))
    }
}

async fn smtp_cmd<S>(stream: &mut S, rd: &mut Vec<u8>, cmd: &str, expect: u16) -> Result<String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    smtp_validate_line(cmd)?;
    stream
        .write_all(format!("{cmd}\r\n").as_bytes())
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    smtp_expect(smtp_read_reply(stream, rd).await?, expect)
}

/// Go `textproto.DotWriter`: bare LF becomes CRLF (an existing CRLF is kept
/// as is), lines starting with `.` are dot-stuffed, and the body is closed
/// with `.\r\n` on its own line.
pub fn smtp_dot_encode(body: &[u8]) -> Vec<u8> {
    #[derive(PartialEq)]
    enum State {
        Begin,
        BeginLine,
        Data,
        Cr,
    }
    let mut out = Vec::with_capacity(body.len() + 8);
    let mut state = State::Begin;
    for &c in body {
        match state {
            State::Begin | State::BeginLine | State::Data => {
                if state != State::Data && c == b'.' {
                    out.push(b'.');
                }
                state = State::Data;
                if c == b'\r' {
                    state = State::Cr;
                }
                if c == b'\n' {
                    out.push(b'\r');
                    state = State::BeginLine;
                }
            }
            State::Cr => {
                state = State::Data;
                if c == b'\n' {
                    state = State::BeginLine;
                }
            }
        }
        out.push(c);
    }
    match state {
        State::Begin | State::Data => out.extend_from_slice(b"\r\n"),
        State::Cr => out.push(b'\n'),
        State::BeginLine => {}
    }
    out.extend_from_slice(b".\r\n");
    out
}

fn smtp_tls_config(config: &EmailConfig) -> Result<tokio_rustls::rustls::ClientConfig> {
    transport::smtp_client_config(&config.tls_config.clone().unwrap_or_default())
}

fn smtp_tls_server_name(config: &EmailConfig) -> String {
    let server_name = config
        .tls_config
        .as_ref()
        .map(|t| t.server_name.as_str())
        .unwrap_or_default();
    if server_name.is_empty() {
        config.smarthost.host.clone()
    } else {
        server_name.to_string()
    }
}

async fn smtp_starttls<S>(
    mut stream: S,
    rd: &mut Vec<u8>,
    config: &EmailConfig,
) -> Result<tokio_rustls::client::TlsStream<S>>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    smtp_cmd(&mut stream, rd, "STARTTLS", 220).await?;
    // Never let plaintext pipelined after the STARTTLS reply be read as if
    // it came over TLS.
    rd.clear();
    let tls_config = smtp_tls_config(config)?;
    let server_name = smtp_tls_server_name(config);
    let server_name = tokio_rustls::rustls::pki_types::ServerName::try_from(server_name)
        .map_err(|e| NotifyError::Failed(format!("invalid TLS server name: {e}")))?;
    let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(tls_config));
    connector
        .connect(server_name, stream)
        .await
        .map_err(|e| NotifyError::Recoverable(format!("send STARTTLS command: {e}")))
}

/// The extensions a server advertised in its EHLO reply (Go \`smtp.Client.ext\`):
/// every line after the greeting, split at the first space.
#[derive(Debug, Default, Clone)]
struct SmtpExtensions(BTreeMap<String, String>);
impl SmtpExtensions {
    fn parse(ehlo_reply: &str) -> Self {
        let mut ext = BTreeMap::new();
        for line in ehlo_reply.split("\r\n").skip(1) {
            let text = line.get(4..).unwrap_or_default();
            let (k, v) = text.split_once(' ').unwrap_or((text, ""));
            ext.insert(k.to_string(), v.to_string());
        }
        Self(ext)
    }
    fn get(&self, name: &str) -> Option<&str> {
        self.0.get(&name.to_uppercase()).map(String::as_str)
    }
}

/// Go \`smtp.Auth\` implementations used by the email notifier.
enum SmtpAuth {
    Plain {
        identity: String,
        username: String,
        password: String,
    },
    Login {
        username: String,
        password: String,
    },
    CramMd5 {
        username: String,
        secret: String,
    },
}
impl SmtpAuth {
    fn type_name(&self) -> &'static str {
        match self {
            Self::Plain { .. } => "*smtp.plainAuth",
            Self::Login { .. } => "*email.loginAuth",
            Self::CramMd5 { .. } => "*smtp.cramMD5Auth",
        }
    }
    /// Go \`Auth.Start\`: mechanism name and optional initial response.
    fn start(&self, config: &EmailConfig, tls: bool) -> Result<(&'static str, Option<Vec<u8>>)> {
        let local = matches!(
            config.smarthost.host.as_str(),
            "localhost" | "127.0.0.1" | "::1"
        );
        let cleartext_password = matches!(self, Self::Plain { .. } | Self::Login { .. });
        if cleartext_password && !tls && !local {
            return Err(NotifyError::Recoverable(format!(
                "{} auth: unencrypted connection",
                self.type_name()
            )));
        }
        match self {
            Self::Plain {
                identity,
                username,
                password,
            } => Ok((
                "PLAIN",
                Some(format!("{identity}\0{username}\0{password}").into_bytes()),
            )),
            Self::Login { .. } => Ok(("LOGIN", Some(Vec::new()))),
            Self::CramMd5 { .. } => Ok(("CRAM-MD5", None)),
        }
    }
    /// Go \`Auth.Next\`.
    fn next(&self, from_server: &[u8], more: bool) -> std::result::Result<Option<Vec<u8>>, String> {
        if !more {
            return Ok(None);
        }
        match self {
            Self::Plain { .. } => Err("unexpected server challenge".into()),
            Self::Login { username, password } => {
                match String::from_utf8_lossy(from_server).to_lowercase().as_str() {
                    "username:" => Ok(Some(username.clone().into_bytes())),
                    "password:" => Ok(Some(password.clone().into_bytes())),
                    _ => Err("unexpected server challenge".into()),
                }
            }
            Self::CramMd5 { username, secret } => {
                use hmac::{Hmac, Mac};
                let mut mac = Hmac::<md5::Md5>::new_from_slice(secret.as_bytes())
                    .map_err(|e| e.to_string())?;
                mac.update(from_server);
                let digest = mac.finalize().into_bytes();
                Ok(Some(
                    format!("{username} {}", hex::encode(digest)).into_bytes(),
                ))
            }
        }
    }
}

impl Email {
    fn password(&self) -> Result<String> {
        if !self.config.auth_password_file.is_empty() {
            let content =
                std::fs::read_to_string(&self.config.auth_password_file).map_err(|e| {
                    NotifyError::Failed(format!(
                        "could not read {}: {e}",
                        self.config.auth_password_file
                    ))
                })?;
            return Ok(content.trim().to_string());
        }
        Ok(self.config.auth_password.expose().to_string())
    }
    fn auth_secret(&self) -> Result<String> {
        if !self.config.auth_secret_file.is_empty() {
            let content = std::fs::read_to_string(&self.config.auth_secret_file).map_err(|e| {
                NotifyError::Failed(format!(
                    "could not read {}: {e}",
                    self.config.auth_secret_file
                ))
            })?;
            return Ok(content.trim().to_string());
        }
        Ok(self.config.auth_secret.expose().to_string())
    }
    /// Go \`Email.auth\`: the first server-advertised mechanism we can build.
    fn auth(&self, mechs: &str) -> Result<Option<SmtpAuth>> {
        let username = self.config.auth_username.clone();
        if username.is_empty() {
            return Ok(None);
        }
        let mut errs: Vec<String> = Vec::new();
        for mech in mechs.split(' ') {
            match mech {
                "CRAM-MD5" => match self.auth_secret() {
                    Err(e) => errs.push(e.to_string()),
                    Ok(secret) if secret.is_empty() => {
                        errs.push("missing secret for CRAM-MD5 auth mechanism".into())
                    }
                    Ok(secret) => return Ok(Some(SmtpAuth::CramMd5 { username, secret })),
                },
                "PLAIN" => match self.password() {
                    Err(e) => errs.push(e.to_string()),
                    Ok(password) if password.is_empty() => {
                        errs.push("missing password for PLAIN auth mechanism".into())
                    }
                    Ok(password) => {
                        return Ok(Some(SmtpAuth::Plain {
                            identity: self.config.auth_identity.clone(),
                            username,
                            password,
                        }))
                    }
                },
                "LOGIN" => match self.password() {
                    Err(e) => errs.push(e.to_string()),
                    Ok(password) if password.is_empty() => {
                        errs.push("missing password for LOGIN auth mechanism".into())
                    }
                    Ok(password) => return Ok(Some(SmtpAuth::Login { username, password })),
                },
                other => errs.push(format!("unknown auth mechanism: {other}")),
            }
        }
        Err(NotifyError::Recoverable(format!(
            "find auth mechanism: {}",
            errs.join("\n")
        )))
    }
}

/// Go \`smtp.Client.Auth\`.
async fn smtp_authenticate<S>(
    stream: &mut S,
    rd: &mut Vec<u8>,
    config: &EmailConfig,
    auth: &SmtpAuth,
    tls: bool,
) -> Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use base64::Engine;
    let b64 = base64::engine::general_purpose::STANDARD;
    let fail = |msg: String| NotifyError::Recoverable(format!("{} auth: {msg}", auth.type_name()));
    let (mech, initial) = auth.start(config, tls)?;
    let command = format!("AUTH {mech} {}", b64.encode(initial.unwrap_or_default()));
    let mut reply = smtp_raw_cmd(stream, rd, command.trim()).await?;
    loop {
        let text = reply
            .lines
            .iter()
            .map(|l| l.get(4..).unwrap_or_default())
            .collect::<Vec<_>>()
            .join("\n");
        let challenge = match reply.code {
            334 => b64.decode(text.as_bytes()).map_err(|e| e.to_string()),
            235 => Ok(text.clone().into_bytes()),
            code => Err(format!("{code:03} {text}")),
        };
        let response = match challenge {
            Ok(msg) => auth.next(&msg, reply.code == 334),
            Err(e) => Err(e),
        };
        match response {
            Err(e) => {
                let _ = smtp_cmd(stream, rd, "*", 501).await;
                let _ = smtp_cmd(stream, rd, "QUIT", 221).await;
                return Err(fail(e));
            }
            Ok(None) => return Ok(()),
            Ok(Some(resp)) => {
                reply = smtp_raw_cmd(stream, rd, &b64.encode(resp)).await?;
            }
        }
    }
}

async fn smtp_raw_cmd<S>(stream: &mut S, rd: &mut Vec<u8>, cmd: &str) -> Result<SmtpReply>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    smtp_validate_line(cmd)?;
    stream
        .write_all(format!("{cmd}\r\n").as_bytes())
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    smtp_read_reply(stream, rd).await
}

struct SmtpEnvelope<'a> {
    from: &'a str,
    to: &'a [String],
    message: &'a str,
}

#[allow(clippy::too_many_arguments)]
async fn smtp_send_authenticated<S>(
    mut stream: S,
    mut rd: Vec<u8>,
    email: &Email,
    ext: &SmtpExtensions,
    envelope: &SmtpEnvelope<'_>,
    encrypted: bool,
) -> Result<bool>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    smtp_deliver(&mut stream, &mut rd, email, ext, envelope, encrypted).await?;
    // The message is accepted once DATA got its 250: QUIT is best-effort
    // cleanup detached from the flush deadline, so neither a failing nor a
    // slow QUIT can make RetryStage resend accepted mail (Alertmanager only
    // logs a failed `Quit`).
    tokio::spawn(async move {
        let _ = tokio::time::timeout(
            SMTP_QUIT_TIMEOUT,
            smtp_cmd(&mut stream, &mut rd, "QUIT", 221),
        )
        .await;
    });
    Ok(false)
}

async fn smtp_deliver<S>(
    stream: &mut S,
    rd: &mut Vec<u8>,
    email: &Email,
    ext: &SmtpExtensions,
    envelope: &SmtpEnvelope<'_>,
    encrypted: bool,
) -> Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let wrap = |context: &str, e: NotifyError| match e {
        NotifyError::Failed(m) | NotifyError::Recoverable(m) => {
            NotifyError::Recoverable(format!("{context}: {m}"))
        }
        other => other,
    };
    if let Some(mechs) = ext.get("AUTH") {
        if let Some(auth) = email.auth(mechs)? {
            smtp_authenticate(stream, rd, &email.config, &auth, encrypted).await?;
        }
    }
    smtp_validate_line(envelope.from)?;
    let mut mail = format!(
        "MAIL FROM:<{}>",
        crate::smtp_mime::smtp_path_address(envelope.from)
    );
    if ext.get("8BITMIME").is_some() {
        mail.push_str(" BODY=8BITMIME");
    }
    if ext.get("SMTPUTF8").is_some() {
        mail.push_str(" SMTPUTF8");
    }
    smtp_cmd(stream, rd, &mail, 250)
        .await
        .map_err(|e| wrap("send MAIL command", e))?;
    for addr in envelope.to {
        smtp_validate_line(addr)?;
        smtp_cmd(
            stream,
            rd,
            &format!("RCPT TO:<{}>", crate::smtp_mime::smtp_path_address(addr)),
            25,
        )
        .await
        .map_err(|e| wrap("send RCPT command", e))?;
    }
    smtp_cmd(stream, rd, "DATA", 354)
        .await
        .map_err(|e| wrap("send DATA command", e))?;
    stream
        .write_all(&smtp_dot_encode(envelope.message.as_bytes()))
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    smtp_expect(smtp_read_reply(stream, rd).await?, 250)
        .map_err(|e| wrap("delivery failure", e))?;
    Ok(())
}

impl Email {
    /// Go `Email.Notify` message assembly: headers, threading, `Date` and the
    /// `multipart/alternative` body with text and HTML parts.
    fn build_message(
        &self,
        ctx: &NotifyContext,
        data: &TemplateData,
        tt: &Tmpl<'_>,
    ) -> Result<String> {
        let mut headers = self.config.headers.clone();
        headers
            .entry("Subject".into())
            .or_insert_with(|| crate::config::DEFAULT_EMAIL_SUBJECT.into());
        headers
            .entry("To".into())
            .or_insert_with(|| self.config.to.clone());
        headers
            .entry("From".into())
            .or_insert_with(|| self.config.from.clone());
        let mut message = String::new();
        for (header, template) in &headers {
            let value = ctx.renderer.try_render(template, data).map_err(|e| {
                NotifyError::Failed(format!("execute {header:?} header template: {e}"))
            })?;
            smtp_validate_line(header)?;
            message.push_str(&format!(
                "{header}: {}\r\n",
                crate::smtp_mime::q_encode_header(&value)
            ));
        }
        let _ = tt;
        if !headers.contains_key("Message-Id") {
            message.push_str(&format!(
                "Message-Id: <{}.{}@{}>\r\n",
                Utc::now().timestamp_nanos_opt().unwrap_or_default(),
                rand::random::<u64>(),
                mimir_config::ingester::default_hostname()
            ));
        }
        if self.config.threading.enabled {
            let thread_by = if self.config.threading.thread_by_date != "none" {
                chrono::Local::now().format("%Y-%m-%d").to_string()
            } else {
                String::new()
            };
            let key_hash = group_key_sha256(&ctx.group_key);
            let thread_root = format!("<alert-{}-{thread_by}@alertmanager>", &key_hash[..16]);
            message.push_str(&format!(
                "References: {thread_root}\r\nIn-Reply-To: {thread_root}\r\n"
            ));
        }
        let boundary = crate::smtp_mime::random_boundary();
        message.push_str(&format!(
            "Date: {}\r\nContent-Type: multipart/alternative;  boundary={boundary}\r\nMIME-Version: 1.0\r\n\r\n",
            chrono::Local::now().format("%a, %d %b %Y %H:%M:%S %z")
        ));
        let mut first = true;
        if !self.config.text.is_empty() {
            let body = ctx
                .renderer
                .try_render(&self.config.text, data)
                .map_err(|e| NotifyError::Failed(format!("execute text template: {e}")))?;
            message.push_str(&crate::smtp_mime::multipart_part(
                &boundary,
                first,
                &[
                    ("Content-Transfer-Encoding", "quoted-printable"),
                    ("Content-Type", "text/plain; charset=UTF-8"),
                ],
                &crate::smtp_mime::quoted_printable(body.as_bytes()),
            ));
            first = false;
        }
        if !self.config.html.is_empty() {
            let body = ctx
                .renderer
                .try_render_html(&self.config.html, data)
                .map_err(|e| NotifyError::Failed(format!("execute html template: {e}")))?;
            message.push_str(&crate::smtp_mime::multipart_part(
                &boundary,
                first,
                &[
                    ("Content-Transfer-Encoding", "quoted-printable"),
                    ("Content-Type", "text/html; charset=UTF-8"),
                ],
                &crate::smtp_mime::quoted_printable(body.as_bytes()),
            ));
        }
        message.push_str(&crate::smtp_mime::multipart_close(&boundary));
        Ok(message)
    }
}

#[async_trait]
impl Notifier for Email {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let tt = Tmpl::new(ctx, &data);
        let from = tt.text(&self.config.from);
        if let Some(e) = tt.error() {
            return Err(NotifyError::Failed(format!("execute 'from' template: {e}")));
        }
        let to = tt.text(&self.config.to);
        if let Some(e) = tt.error() {
            return Err(NotifyError::Failed(format!("execute 'to' template: {e}")));
        }
        smtp_validate_line(&from)?;
        smtp_validate_line(&to)?;
        let from_addrs = crate::smtp_mime::parse_address_list(&from)
            .map_err(|e| NotifyError::Failed(format!("parse 'from' addresses: {e}")))?;
        if from_addrs.len() != 1 {
            return Err(NotifyError::Failed(format!(
                "must be exactly one 'from' address (got: {})",
                from_addrs.len()
            )));
        }
        let to_addrs = crate::smtp_mime::parse_address_list(&to)
            .map_err(|e| NotifyError::Failed(format!("parse 'to' addresses: {e}")))?;
        let message = self.build_message(ctx, &data, &tt)?;
        let envelope = SmtpEnvelope {
            from: &from_addrs[0],
            to: &to_addrs,
            message: &message,
        };
        let host = self.config.smarthost.as_string();
        let mut stream = TcpStream::connect(&host).await.map_err(|e| {
            NotifyError::Recoverable(format!("establish connection to server: {e}"))
        })?;
        let mut rd = Vec::new();
        let hello = if self.config.hello.is_empty() {
            "localhost"
        } else {
            &self.config.hello
        };
        let require_tls = self.config.require_tls.unwrap_or(true);
        let implicit_tls = self
            .config
            .force_implicit_tls
            .unwrap_or(self.config.smarthost.port == "465");
        if implicit_tls {
            let tls_config = smtp_tls_config(&self.config)?;
            let server_name = smtp_tls_server_name(&self.config);
            let server_name = tokio_rustls::rustls::pki_types::ServerName::try_from(server_name)
                .map_err(|e| NotifyError::Failed(format!("invalid TLS server name: {e}")))?;
            let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(tls_config));
            let mut tls = connector.connect(server_name, stream).await.map_err(|e| {
                NotifyError::Recoverable(format!("establish TLS connection to server: {e}"))
            })?;
            smtp_expect(smtp_read_reply(&mut tls, &mut rd).await?, 220)?;
            let ehlo = smtp_cmd(&mut tls, &mut rd, &format!("EHLO {hello}"), 250)
                .await
                .map_err(|e| wrap_error("send EHLO command", e))?;
            let ext = SmtpExtensions::parse(&ehlo);
            return smtp_send_authenticated(tls, rd, self, &ext, &envelope, true).await;
        }
        smtp_expect(smtp_read_reply(&mut stream, &mut rd).await?, 220)?;
        let ehlo = smtp_cmd(&mut stream, &mut rd, &format!("EHLO {hello}"), 250)
            .await
            .map_err(|e| wrap_error("send EHLO command", e))?;
        let ext = SmtpExtensions::parse(&ehlo);
        if require_tls {
            if ext.get("STARTTLS").is_none() {
                return Err(NotifyError::Recoverable(format!(
                    "'require_tls' is true (default) but \"{}\" does not advertise the STARTTLS extension",
                    self.config.smarthost
                )));
            }
            let mut tls = smtp_starttls(stream, &mut rd, &self.config).await?;
            let ehlo = smtp_cmd(&mut tls, &mut rd, &format!("EHLO {hello}"), 250)
                .await
                .map_err(|e| wrap_error("send EHLO command", e))?;
            let ext = SmtpExtensions::parse(&ehlo);
            return smtp_send_authenticated(tls, rd, self, &ext, &envelope, true).await;
        }
        smtp_send_authenticated(stream, rd, self, &ext, &envelope, false).await
    }
}
/// Fanout executes all receiver integrations concurrently-ish and joins errors.
pub async fn fanout(
    integrations: &[Integration],
    ctx: &NotifyContext,
    alerts: &[Alert],
) -> Result<bool> {
    let mut retry = false;
    let mut errors = Vec::new();
    for i in integrations {
        match i.notify(ctx, alerts).await {
            Ok(r) => retry |= r,
            Err(e) => {
                retry |= e.recoverable();
                errors.push(e.to_string());
            }
        }
    }
    if errors.is_empty() {
        Ok(retry)
    } else if retry {
        Err(NotifyError::Recoverable(errors.join("; ")))
    } else {
        Err(NotifyError::Failed(errors.join("; ")))
    }
}

/// Retry with exponential backoff; returns the last error after max attempts.
pub async fn retry<F, Fut>(mut f: F, max_attempts: usize, base: Duration) -> Result<bool>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let mut attempt = 0;
    loop {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) if e.recoverable() && attempt + 1 < max_attempts => {
                attempt += 1;
                tokio::time::sleep(base.saturating_mul(1 << attempt.min(8))).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Mute stage combining silence, inhibition and time intervals.
pub struct MuteStage {
    pub silencer: Option<Arc<crate::silence::Silencer>>,
    pub inhibitor: Option<Arc<crate::inhibit::Inhibitor>>,
    pub intervener: Option<crate::timeinterval::Intervener>,
    pub mute_intervals: Vec<String>,
    pub active_intervals: Vec<String>,
}
impl MuteStage {
    pub fn should_mute(&self, alert: &Alert, now: DateTime<Utc>) -> bool {
        if let Some(s) = &self.silencer {
            if !s.mutes_at(&alert.labels, now).is_empty() {
                return true;
            }
        }
        if let Some(i) = &self.inhibitor {
            if i.mutes_at(&alert.labels, now) {
                return true;
            }
        }
        if let Some(iv) = &self.intervener {
            if iv
                .mutes(&self.mute_intervals, now)
                .map(|(m, _)| m)
                .unwrap_or(false)
            {
                return true;
            }
            if !iv
                .mutes(&self.active_intervals, now)
                .map(|(m, _)| !m)
                .unwrap_or(false)
            {
                return true;
            }
        }
        false
    }
}

/// Build all configured integrations for a receiver.
pub fn build_integrations(receiver: &Receiver) -> Vec<Integration> {
    build_integrations_with_firewall(receiver, None).unwrap_or_default()
}

pub fn build_integrations_with_firewall(
    receiver: &Receiver,
    firewall: Option<crate::firewall::FirewallPolicyProvider>,
) -> Result<Vec<Integration>> {
    let mut out = Vec::new();
    let name = receiver.name.clone();
    macro_rules! add {
        ($field:ident,$ty:ty,$n:expr) => {
            let mut idx = 0;
            for c in &receiver.$field {
                let mut notifier = <$ty>::new(c.clone());
                notifier.client =
                    ReceiverClient::from_http_config(c.http_config.as_ref(), firewall.clone())?;
                out.push(Integration::new(
                    $n,
                    idx,
                    name.clone(),
                    c.send_resolved,
                    Arc::new(notifier),
                ));
                idx += 1;
            }
        };
    }
    macro_rules! add_email {
        ($field:ident,$ty:ty,$n:expr) => {
            let mut idx = 0;
            for c in &receiver.$field {
                out.push(Integration::new(
                    $n,
                    idx,
                    name.clone(),
                    c.send_resolved,
                    Arc::new(<$ty>::new(c.clone())),
                ));
                idx += 1;
            }
        };
    }
    add!(webhook_configs, Webhook, "webhook");
    add!(slack_configs, Slack, "slack");
    add!(pagerduty_configs, PagerDuty, "pagerduty");
    add!(opsgenie_configs, OpsGenie, "opsgenie");
    add!(victorops_configs, VictorOps, "victorops");
    add!(pushover_configs, Pushover, "pushover");
    add!(wechat_configs, WeChat, "wechat");
    add!(telegram_configs, Telegram, "telegram");
    add!(webex_configs, Webex, "webex");
    add!(msteams_configs, MSTeams, "msteams");
    add!(msteamsv2_configs, MSTeamsV2, "msteamsv2");
    add!(discord_configs, Discord, "discord");
    add!(rocketchat_configs, Rocketchat, "rocketchat");
    add!(mattermost_configs, Mattermost, "mattermost");
    add!(jira_configs, Jira, "jira");
    add!(incidentio_configs, Incidentio, "incidentio");
    add!(sns_configs, Sns, "sns");
    add_email!(email_configs, Email, "email");
    Ok(out)
}

/// Notification dedup hash over sorted labels.
pub fn hash_alert(alert: &Alert) -> u64 {
    crate::util::fingerprint(&alert.labels)
}
pub fn group_key_hash(group_key: &str) -> String {
    format!("{:016x}", crate::util::xxh64(group_key.as_bytes()))
}

pub fn group_key_sha256(group_key: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(group_key.as_bytes());
    format!("{:x}", h.finalize())
}
pub fn resolved_alerts(alerts: &[Alert], now: DateTime<Utc>) -> (Vec<u64>, Vec<u64>) {
    let mut firing = Vec::new();
    let mut resolved = Vec::new();
    for a in alerts {
        if a.ends_at <= now {
            resolved.push(hash_alert(a))
        } else {
            firing.push(hash_alert(a))
        }
    }
    firing.sort_unstable();
    resolved.sort_unstable();
    (firing, resolved)
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tests {
    use super::*;
    fn alert(name: &str) -> Alert {
        let mut a = Alert::default();
        a.labels.insert("alertname".into(), name.into());
        a.starts_at = Utc::now() - chrono::Duration::minutes(1);
        a.ends_at = Utc::now() + chrono::Duration::hours(1);
        a
    }
    #[test]
    fn webhook_payload_fields() {
        let data = TemplateData::new("recv", BTreeMap::new(), "http://am", &[alert("A")]);
        let msg = WebhookMessage {
            data,
            version: "4".into(),
            group_key: "g".into(),
            truncated_alerts: 0,
        };
        let v = serde_json::to_value(msg).unwrap();
        assert_eq!(v["version"], "4");
        assert_eq!(v["groupKey"], "g");
        assert!(v["alerts"].is_array());
    }
    #[test]
    fn dedup_hashes_sorted() {
        let a = alert("A");
        assert_eq!(hash_alert(&a), hash_alert(&a.clone()));
    }
    #[test]
    fn real_template_renderer_renders_group_and_receiver() {
        let template = crate::template::Template::new("tenant-a").unwrap();
        let mut ctx = NotifyContext::new("route:{}:labels", "receiver-a");
        ctx.group_labels
            .insert("alertname".into(), "TestAlert".into());
        ctx.renderer = Arc::new(AlertmanagerTemplate::new(template));
        let rendered = ctx
            .renderer
            .try_render(
                "{{ .Receiver }} {{ .GroupLabels.alertname }}",
                &ctx.data(&[alert("TestAlert")]),
            )
            .unwrap();
        assert_eq!(rendered, "receiver-a TestAlert");
    }

    #[test]
    fn dedup_keys_match_alertmanager_sha256() {
        let key = "{}:{alertname=\"A\"}";
        let expected = "ad4b39d3af6c5f089ddb8504a474cd124febe3ef322f263d58074fb0c51dc572";
        assert_eq!(group_key_sha256(key), expected);
        assert_eq!(PagerDuty::new(Default::default()).dedup_key(key), expected);
        assert_eq!(OpsGenie::new(Default::default()).alias(key), expected);
        assert_eq!(VictorOps::new(Default::default()).entity_id(key), expected);
    }

    #[test]
    fn sns_publish_form_uses_query_action_publish() {
        let body = sns_publish_form(
            "hello".into(),
            "subject".into(),
            BTreeMap::from([("key".into(), "value".into())]),
            "arn:aws:sns:us-east-2:123:topic".into(),
            String::new(),
            String::new(),
        );
        let params: BTreeMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
            .into_owned()
            .collect();
        assert_eq!(params["Action"], "Publish");
        assert_eq!(params["Version"], "2010-03-31");
        assert_eq!(params["TopicArn"], "arn:aws:sns:us-east-2:123:topic");
        assert!(!params.contains_key("MessageGroupId"));
        assert_eq!(
            params["MessageAttributes.entry.1.Value.StringValue"],
            "value"
        );
    }

    #[tokio::test]
    async fn sns_notifier_sends_signed_publish_form() {
        use axum::extract::State;
        use axum::http::HeaderMap;
        use tokio::sync::mpsc;

        let (tx, mut rx) = mpsc::unbounded_channel::<(HeaderMap, String)>();
        let app = axum::Router::new()
            .route(
                "/",
                axum::routing::post(
                    |State(tx): State<mpsc::UnboundedSender<(HeaderMap, String)>>,
                     headers: HeaderMap,
                     body: String| async move {
                        let _ = tx.send((headers, body));
                        "<PublishResponse><PublishResult><MessageId>id</MessageId></PublishResult></PublishResponse>"
                    },
                ),
            )
            .with_state(tx);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let config = SnsConfig {
            api_url: format!("http://{addr}/"),
            sigv4: crate::config::SigV4Config {
                region: "us-east-2".into(),
                access_key: "AKIDEXAMPLE".into(),
                secret_key: crate::config::Secret("secret".into()),
                ..Default::default()
            },
            topic_arn: "arn:aws:sns:us-east-2:123:topic.fifo".into(),
            subject: "subject".into(),
            message: "hello".into(),
            ..Default::default()
        };
        let sns = Sns::new(config);
        sns.notify(&NotifyContext::new("group", "sns"), &[alert("A")])
            .await
            .unwrap();
        let (headers, body) = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let auth = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap();
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"));
        assert!(auth.contains("/us-east-2/sns/aws4_request, SignedHeaders="));
        let params: BTreeMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
            .into_owned()
            .collect();
        assert_eq!(params["Action"], "Publish");
        assert_eq!(params["TopicArn"], "arn:aws:sns:us-east-2:123:topic.fifo");
        assert_eq!(params["Message"], "hello");
        let group_id = crate::notify::group_key_sha256("group");
        assert_eq!(params["MessageGroupId"], group_id);
        assert_eq!(params["MessageDeduplicationId"], group_id);
    }

    #[test]
    fn sns_sigv4_authorization_has_required_scope_and_signature() {
        let credentials = AwsCredentials {
            access_key: "AKIDEXAMPLE".into(),
            secret_key: "secret".into(),
            session_token: None,
        };
        let now = chrono::TimeZone::with_ymd_and_hms(&Utc, 2024, 1, 2, 3, 4, 5).unwrap();
        let headers = sigv4_authorization(
            "POST",
            "https://sns.us-east-2.amazonaws.com/",
            "Action=Publish&Version=2010-03-31&Message=hello",
            "application/x-www-form-urlencoded; charset=utf-8",
            &credentials,
            "us-east-2",
            now,
        )
        .unwrap();
        let auth = headers
            .iter()
            .find(|(name, _)| name == "Authorization")
            .map(|(_, value)| value.as_str())
            .unwrap();
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20240102/us-east-2/sns/aws4_request, SignedHeaders=content-type;host;x-amz-date, Signature="));
        assert!(auth.contains("Signature="));
        assert_eq!(
            headers
                .iter()
                .find(|(name, _)| name == "x-amz-date")
                .map(|(_, value)| value.as_str()),
            Some("20240102T030405Z")
        );
    }

    #[tokio::test]
    async fn smtp_plain_auth_refused_over_cleartext_remote() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.2:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.write_all(b"220 localhost ESMTP\r\n").await.unwrap();
            let mut buf = [0u8; 1024];
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                let line = String::from_utf8_lossy(&buf[..n]).to_string();
                let _ = tx.send(line.clone());
                if line.starts_with("EHLO") {
                    socket
                        .write_all(b"250-localhost\r\n250-AUTH PLAIN\r\n250 OK\r\n")
                        .await
                        .unwrap();
                } else {
                    socket.write_all(b"250 OK\r\n").await.unwrap();
                }
            }
        });
        let config = EmailConfig {
            to: "to@example.com".into(),
            from: "from@example.com".into(),
            smarthost: crate::config::HostPort {
                host: addr.ip().to_string(),
                port: addr.port().to_string(),
            },
            require_tls: Some(false),
            auth_username: "user".into(),
            auth_password: crate::config::Secret("pw".into()),
            ..Default::default()
        };
        let err = Email::new(config)
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("unencrypted connection"));
        let mut commands = String::new();
        while let Ok(Some(line)) =
            tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await
        {
            commands.push_str(&line);
        }
        assert!(!commands.contains("AUTH PLAIN"));
    }

    #[tokio::test]
    async fn smtp_implicit_tls_handshakes_before_greeting() {
        use rustls::pki_types::pem::PemObject as _;
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let cert = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../mimir-cmd/tests/testdata/exporter_toolkit_web/server.crt");
        let key = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../mimir-cmd/tests/testdata/exporter_toolkit_web/server.key");
        let certs: Vec<_> = rustls::pki_types::CertificateDer::pem_file_iter(cert)
            .unwrap()
            .map(|cert| cert.unwrap())
            .collect();
        let key = rustls::pki_types::PrivateKeyDer::from_pem_file(key).unwrap();
        let server_config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(socket).await.unwrap();
            tls.write_all(b"220 localhost ESMTP\r\n").await.unwrap();
            let mut buf = [0u8; 1024];
            loop {
                let n = tls.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                let line = String::from_utf8_lossy(&buf[..n]).to_string();
                let _ = tx.send(line.clone());
                if line.starts_with("EHLO") {
                    tls.write_all(b"250-localhost\r\n250-AUTH PLAIN\r\n250 OK\r\n")
                        .await
                        .unwrap();
                } else {
                    tls.write_all(b"250 OK\r\n").await.unwrap();
                }
            }
        });
        let config = EmailConfig {
            to: "to@example.com".into(),
            from: "from@example.com".into(),
            smarthost: crate::config::HostPort {
                host: addr.ip().to_string(),
                port: addr.port().to_string(),
            },
            force_implicit_tls: Some(true),
            tls_config: Some(crate::config::TlsConfig {
                insecure_skip_verify: true,
                server_name: "localhost".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        // No auth is configured so a successful handshake reaches MAIL FROM; use a
        // short timeout because the test server only reads the first command.
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            Email::new(config).notify(&NotifyContext::new("group", "email"), &[alert("A")]),
        )
        .await;
        let first = rx.recv().await.unwrap();
        assert!(
            first.starts_with("EHLO"),
            "TLS handshake must precede SMTP: {first:?}"
        );
        let second = rx.recv().await.unwrap();
        assert!(
            second.contains("MAIL FROM"),
            "client must use the TLS stream: {second:?}"
        );
    }

    #[tokio::test]
    async fn smtp_require_tls_refuses_cleartext_auth_and_mail() {
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.write_all(b"220 localhost ESMTP\r\n").await.unwrap();
            let mut buf = [0u8; 1024];
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                let line = String::from_utf8_lossy(&buf[..n]).to_string();
                let _ = tx.send(line.clone());
                if line.starts_with("EHLO") {
                    socket
                        .write_all(b"250-localhost\r\n250-AUTH PLAIN\r\n250 OK\r\n")
                        .await
                        .unwrap();
                } else {
                    socket.write_all(b"250 OK\r\n").await.unwrap();
                }
            }
        });

        let mut config = EmailConfig {
            to: "to@example.com".into(),
            from: "from@example.com".into(),
            smarthost: crate::config::HostPort {
                host: addr.ip().to_string(),
                port: addr.port().to_string(),
            },
            require_tls: Some(true),
            ..Default::default()
        };
        config.auth_username = "user".into();
        config.auth_password = crate::config::Secret("password".into());
        let err = Email::new(config)
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("does not advertise the STARTTLS extension"));
        let mut commands = String::new();
        while let Ok(Some(line)) =
            tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await
        {
            commands.push_str(&line);
        }
        assert!(commands.contains("EHLO"));
        assert!(!commands.contains("AUTH PLAIN"));
        assert!(!commands.contains("MAIL FROM"));
        assert!(!commands.contains("DATA"));
    }

    #[test]
    fn retry_returns_unrecoverable() {
        let e = NotifyError::Failed("x".into());
        assert!(!e.recoverable());
    }
    #[test]
    fn builds_integrations() {
        let mut r = Receiver::default();
        r.name = "r".into();
        r.webhook_configs.push(WebhookConfig {
            url: crate::config::SecretTemplateUrl("http://localhost".into()),
            ..Default::default()
        });
        assert_eq!(build_integrations(&r).len(), 1);
    }

    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct EnvGuard {
        saved: Vec<(String, Option<String>)>,
        _lock: std::sync::MutexGuard<'static, ()>,
    }
    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (k, v) in self.saved.drain(..) {
                match v {
                    Some(v) => std::env::set_var(k, v),
                    None => std::env::remove_var(k),
                }
            }
        }
    }
    fn env_guard(vars: &[(&str, &str)]) -> EnvGuard {
        let lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let saved = vars
            .iter()
            .map(|(k, _)| ((*k).to_string(), std::env::var(k).ok()))
            .collect();
        for (k, v) in vars {
            std::env::set_var(k, v);
        }
        EnvGuard { saved, _lock: lock }
    }
    fn env_guard_owned(vars: Vec<(&str, String)>) -> EnvGuard {
        let lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let saved = vars
            .iter()
            .map(|(k, _)| ((*k).to_string(), std::env::var(k).ok()))
            .collect();
        for (k, v) in &vars {
            std::env::set_var(k, v);
        }
        EnvGuard { saved, _lock: lock }
    }

    fn with_env<T>(vars: &[(&str, &str)], f: impl FnOnce() -> T) -> T {
        let _env = env_guard(vars);
        f()
    }

    #[test]
    fn sns_credentials_resolve_env_with_session_token() {
        let creds = with_env(
            &[
                ("AWS_ACCESS_KEY_ID", "env-ak"),
                ("AWS_SECRET_ACCESS_KEY", "env-sk"),
                ("AWS_SESSION_TOKEN", "env-token"),
                ("AWS_PROFILE", ""),
                ("AWS_DEFAULT_PROFILE", ""),
                ("AWS_CONFIG_FILE", "/nonexistent"),
                ("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent"),
                ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", ""),
                ("AWS_CONTAINER_CREDENTIALS_FULL_URI", ""),
                ("AWS_WEB_IDENTITY_TOKEN_FILE", ""),
                ("AWS_ROLE_ARN", ""),
            ],
            || {
                let config = SnsCredentialsConfig {
                    access_key: String::new(),
                    secret_key: String::new(),
                    profile: String::new(),
                    role_arn: String::new(),
                    external_id: String::new(),
                    region: String::new(),
                };
                let client = ReceiverClient::new();
                futures::executor::block_on(sns_credentials(&config, &client)).unwrap()
            },
        );
        assert_eq!(creds.access_key, "env-ak");
        assert_eq!(creds.secret_key, "env-sk");
        assert_eq!(creds.session_token.as_deref(), Some("env-token"));
    }

    #[tokio::test]
    async fn sns_credentials_resolve_shared_profile_and_assume_role() {
        let dir = tempfile::tempdir().unwrap();
        let creds_file = dir.path().join("credentials");
        std::fs::write(
            &creds_file,
            "[profile-a]\naws_access_key_id = profile-ak\naws_secret_access_key = profile-sk\naws_session_token = profile-token\n",
        )
        .unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let app = axum::Router::new().route(
            "/",
            axum::routing::post(move |body: String| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(body);
                    r#"<AssumeRoleResponse><AssumeRoleResult><Credentials><AccessKeyId>role-ak</AccessKeyId><SecretAccessKey>role-sk</SecretAccessKey><SessionToken>role-token</SessionToken></Credentials></AssumeRoleResult></AssumeRoleResponse>"#
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let config_file = dir.path().join("config");
        let sts_endpoint = format!("http://{addr}/");
        let _env = env_guard(&[
            ("AWS_SHARED_CREDENTIALS_FILE", creds_file.to_str().unwrap()),
            ("AWS_CONFIG_FILE", config_file.to_str().unwrap()),
            ("AWS_ENDPOINT_URL_STS", sts_endpoint.as_str()),
            ("HOME", dir.path().to_str().unwrap()),
            ("AWS_REGION", "us-east-1"),
            ("AWS_ACCESS_KEY_ID", ""),
            ("AWS_SECRET_ACCESS_KEY", ""),
            ("AWS_SESSION_TOKEN", ""),
        ]);
        let mut config = SnsCredentialsConfig {
            access_key: "tenant-ak".into(),
            secret_key: "tenant-sk".into(),
            profile: "profile-a".into(),
            role_arn: "arn:aws:iam::123:role/r".into(),
            external_id: "external-123".into(),
            region: String::new(),
        };
        let creds = sns_credentials(&config, &ReceiverClient::new())
            .await
            .unwrap();
        assert_eq!(creds.access_key, "role-ak");
        assert_eq!(creds.secret_key, "role-sk");
        assert_eq!(creds.session_token.as_deref(), Some("role-token"));
        let body = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(body.contains("Action=AssumeRole"));
        assert!(body.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A123%3Arole%2Fr"));
        assert!(body.contains("ExternalId=external-123"));

        config.access_key.clear();
        config.secret_key.clear();
        let creds = sns_credentials(&config, &ReceiverClient::new())
            .await
            .unwrap();
        assert_eq!(creds.access_key, "role-ak");
        assert_eq!(creds.session_token.as_deref(), Some("role-token"));
        let body = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(body.contains("Action=AssumeRole"));
    }

    #[tokio::test]
    async fn sns_credentials_resolve_ecs_and_imds() {
        let app = axum::Router::new()
            .route(
                "/creds",
                axum::routing::get(|| async {
                    r#"{"AccessKeyId":"ecs-ak","SecretAccessKey":"ecs-sk","Token":"ecs-token"}"#
                }),
            )
            .route(
                "/latest/api/token",
                axum::routing::put(|| async { "imds-token" }),
            )
            .route(
                "/latest/meta-data/iam/security-credentials/",
                axum::routing::get(|| async { "role" }),
            )
            .route(
                "/latest/meta-data/iam/security-credentials/role",
                axum::routing::get(|| async {
                    r#"{"AccessKeyId":"imds-ak","SecretAccessKey":"imds-sk","Token":"imds-token"}"#
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let endpoint = format!("http://{addr}");
        let _env = env_guard_owned(vec![
            ("AWS_ACCESS_KEY_ID", String::new()),
            ("AWS_SECRET_ACCESS_KEY", String::new()),
            ("AWS_SESSION_TOKEN", String::new()),
            ("AWS_PROFILE", String::new()),
            ("AWS_DEFAULT_PROFILE", String::new()),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", String::new()),
            ("AWS_ROLE_ARN", String::new()),
            ("AWS_CONTAINER_AUTHORIZATION_TOKEN", "bearer".into()),
            ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", String::new()),
            (
                "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                format!("{endpoint}/creds"),
            ),
        ]);
        let creds = sns_credentials_from_default_chain("", &ReceiverClient::new(), &sns_region(""))
            .await
            .unwrap();
        assert_eq!(creds.access_key, "ecs-ak");
        assert_eq!(creds.session_token.as_deref(), Some("ecs-token"));
    }

    #[tokio::test]
    async fn sns_credentials_resolve_web_identity() {
        let dir = tempfile::tempdir().unwrap();
        let token = dir.path().join("token");
        std::fs::write(&token, "jwt").unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let app = axum::Router::new().route(
            "/",
            axum::routing::post(move |body: String| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(body);
                    r#"<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>web-ak</AccessKeyId><SecretAccessKey>web-sk</SecretAccessKey><SessionToken>web-token</SessionToken></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"#
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let endpoint = format!("http://{addr}/");
        let token_path = token.to_str().unwrap();
        let _env = env_guard(&[
            ("AWS_ACCESS_KEY_ID", ""),
            ("AWS_SECRET_ACCESS_KEY", ""),
            ("AWS_SESSION_TOKEN", ""),
            ("AWS_PROFILE", ""),
            ("AWS_DEFAULT_PROFILE", ""),
            ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", ""),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", ""),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", token_path),
            ("AWS_ROLE_ARN", "arn:aws:iam::123:role/web"),
            ("AWS_ENDPOINT_URL_STS", endpoint.as_str()),
            ("AWS_REGION", "us-east-1"),
        ]);
        let creds = sns_credentials_from_default_chain("", &ReceiverClient::new(), &sns_region(""))
            .await
            .unwrap();
        assert_eq!(creds.access_key, "web-ak");
        let body = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(body.contains("Action=AssumeRoleWithWebIdentity"));
        assert!(body.contains("WebIdentityToken=jwt"));
        assert!(body.contains("RoleSessionName=aws-go-sdk-"));
    }

    #[test]
    fn sns_static_credentials_do_not_inherit_env_session_token() {
        let creds = with_env(
            &[
                ("AWS_SESSION_TOKEN", "ambient-token"),
                ("AWS_ACCESS_KEY_ID", "env-ak"),
                ("AWS_SECRET_ACCESS_KEY", "env-sk"),
            ],
            || {
                let config = SnsCredentialsConfig {
                    access_key: "tenant-ak".into(),
                    secret_key: "tenant-sk".into(),
                    profile: String::new(),
                    role_arn: String::new(),
                    external_id: String::new(),
                    region: String::new(),
                };
                let client = ReceiverClient::new();
                futures::executor::block_on(sns_credentials(&config, &client)).unwrap()
            },
        );
        assert_eq!(creds.access_key, "tenant-ak");
        assert_eq!(creds.session_token, None);
    }

    #[test]
    fn sns_fifo_publish_has_message_group_id() {
        let body = sns_publish_form(
            "hello".into(),
            String::new(),
            BTreeMap::new(),
            "arn:aws:sns:us-east-1:123:topic.fifo".into(),
            String::new(),
            String::new(),
        );
        let group_id = crate::notify::group_key_sha256("group-a");
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in url::form_urlencoded::parse(body.as_bytes()) {
            serializer.append_pair(&k, &v);
        }
        serializer.append_pair("MessageDeduplicationId", &group_id);
        serializer.append_pair("MessageGroupId", &group_id);
        let params: BTreeMap<String, String> =
            url::form_urlencoded::parse(serializer.finish().as_bytes())
                .into_owned()
                .collect();
        assert_eq!(params["MessageGroupId"], group_id);
        assert_eq!(params["MessageDeduplicationId"], group_id);
    }
    fn sts_server() -> (
        axum::Router,
        tokio::sync::mpsc::UnboundedReceiver<(String, String)>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<(String, String)>();
        let app = axum::Router::new().route(
            "/",
            axum::routing::post(move |headers: axum::http::HeaderMap, body: String| {
                let tx = tx.clone();
                async move {
                    let auth = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    let _ = tx.send((auth, body));
                    r#"<AssumeRoleResponse><AssumeRoleResult><Credentials><AccessKeyId>role-ak</AccessKeyId><SecretAccessKey>role-sk</SecretAccessKey><SessionToken>role-token</SessionToken></Credentials></AssumeRoleResult></AssumeRoleResponse>"#
                }
            }),
        );
        (app, rx)
    }

    async fn serve(app: axum::Router) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        addr
    }

    #[tokio::test]
    async fn sns_source_profile_is_resolved_from_shared_files_not_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let config_file = dir.path().join("config");
        std::fs::write(
            &config_file,
            "[profile chained]\nrole_arn = arn:aws:iam::123:role/chained\nsource_profile = base\nrole_session_name = chained-session\n",
        )
        .unwrap();
        let creds_file = dir.path().join("credentials");
        std::fs::write(
            &creds_file,
            "[base]\naws_access_key_id = base-ak\naws_secret_access_key = base-sk\n",
        )
        .unwrap();
        let metadata_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits = metadata_hits.clone();
        let metadata = axum::Router::new().fallback(move || {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                r#"{"AccessKeyId":"metadata-ak","SecretAccessKey":"metadata-sk","Token":"t"}"#
            }
        });
        let metadata_addr = serve(metadata).await;
        let (sts, mut sts_rx) = sts_server();
        let sts_addr = serve(sts).await;
        let sts_endpoint = format!("http://{sts_addr}/");
        let metadata_url = format!("http://{metadata_addr}/creds");
        let metadata_endpoint = format!("http://{metadata_addr}");
        let _env = env_guard_owned(vec![
            (
                "AWS_SHARED_CREDENTIALS_FILE",
                creds_file.to_str().unwrap().into(),
            ),
            ("AWS_CONFIG_FILE", config_file.to_str().unwrap().into()),
            ("AWS_ENDPOINT_URL_STS", sts_endpoint),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", metadata_url),
            ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", String::new()),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", metadata_endpoint),
            ("AWS_EC2_METADATA_DISABLED", String::new()),
            ("HOME", dir.path().to_str().unwrap().into()),
            ("AWS_REGION", "us-east-1".into()),
            ("AWS_ACCESS_KEY_ID", String::new()),
            ("AWS_SECRET_ACCESS_KEY", String::new()),
            ("AWS_SESSION_TOKEN", String::new()),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", String::new()),
            ("AWS_ROLE_ARN", String::new()),
        ]);
        let config = SnsCredentialsConfig {
            access_key: String::new(),
            secret_key: String::new(),
            profile: "chained".into(),
            role_arn: String::new(),
            external_id: String::new(),
            region: String::new(),
        };
        let creds = sns_credentials(&config, &ReceiverClient::new())
            .await
            .unwrap();
        assert_eq!(creds.access_key, "role-ak");
        let (auth, body) = tokio::time::timeout(std::time::Duration::from_secs(1), sts_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(auth.contains("Credential=base-ak/"), "{auth}");
        assert!(auth.contains("/us-east-1/sts/aws4_request"), "{auth}");
        assert!(body.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A123%3Arole%2Fchained"));
        assert!(body.contains("RoleSessionName=chained-session"));
        assert_eq!(
            metadata_hits.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "source_profile fell through to ECS/IMDS"
        );

        std::fs::write(
            &config_file,
            "[profile chained]\nrole_arn = arn:aws:iam::123:role/chained\nsource_profile = empty\n[profile empty]\nregion = us-east-1\n",
        )
        .unwrap();
        let err = sns_credentials(&config, &ReceiverClient::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("source_profile empty"), "{err}");
        std::fs::write(
            &config_file,
            "[profile chained]\nrole_arn = arn:aws:iam::123:role/chained\nsource_profile = missing\n",
        )
        .unwrap();
        let err = sns_credentials(&config, &ReceiverClient::new())
            .await
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("failed to get shared config profile, missing"));
        assert_eq!(metadata_hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn sns_self_linked_source_profile_is_a_cycle_not_a_metadata_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let config_file = dir.path().join("config");
        std::fs::write(
            &config_file,
            "[profile selfish]\nrole_arn = arn:aws:iam::123:role/selfish\nsource_profile = selfish\n",
        )
        .unwrap();
        let creds_file = dir.path().join("credentials");
        std::fs::write(&creds_file, "").unwrap();
        let metadata_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits = metadata_hits.clone();
        let metadata = axum::Router::new().fallback(move || {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                r#"{"AccessKeyId":"metadata-ak","SecretAccessKey":"metadata-sk","Token":"t"}"#
            }
        });
        let metadata_addr = serve(metadata).await;
        let (sts, mut sts_rx) = sts_server();
        let sts_addr = serve(sts).await;
        let _env = env_guard_owned(vec![
            (
                "AWS_SHARED_CREDENTIALS_FILE",
                creds_file.to_str().unwrap().into(),
            ),
            ("AWS_CONFIG_FILE", config_file.to_str().unwrap().into()),
            ("AWS_ENDPOINT_URL_STS", format!("http://{sts_addr}/")),
            (
                "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                format!("http://{metadata_addr}/creds"),
            ),
            ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", String::new()),
            (
                "AWS_EC2_METADATA_SERVICE_ENDPOINT",
                format!("http://{metadata_addr}"),
            ),
            ("AWS_EC2_METADATA_DISABLED", String::new()),
            ("HOME", dir.path().to_str().unwrap().into()),
            ("AWS_REGION", "us-east-1".into()),
            ("AWS_ACCESS_KEY_ID", String::new()),
            ("AWS_SECRET_ACCESS_KEY", String::new()),
            ("AWS_SESSION_TOKEN", String::new()),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", String::new()),
            ("AWS_ROLE_ARN", String::new()),
        ]);
        let config = SnsCredentialsConfig {
            access_key: String::new(),
            secret_key: String::new(),
            profile: "selfish".into(),
            role_arn: String::new(),
            external_id: String::new(),
            region: String::new(),
        };
        let err = sns_credentials(&config, &ReceiverClient::new())
            .await
            .unwrap_err();
        assert!(!err.recoverable());
        assert!(err.to_string().contains("cycle"), "{err}");
        assert!(err.to_string().contains("selfish"), "{err}");
        assert_eq!(
            metadata_hits.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "self-linked source_profile fell through to ECS/IMDS"
        );
        assert!(sts_rx.try_recv().is_err(), "no role may be assumed");

        std::fs::write(
            &creds_file,
            "[selfish]\naws_access_key_id = self-ak\naws_secret_access_key = self-sk\n",
        )
        .unwrap();
        let creds = sns_credentials(&config, &ReceiverClient::new())
            .await
            .unwrap();
        assert_eq!(creds.access_key, "role-ak");
        let (auth, body) = tokio::time::timeout(std::time::Duration::from_secs(1), sts_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(auth.contains("Credential=self-ak/"), "{auth}");
        assert!(body.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A123%3Arole%2Fselfish"));
        assert_eq!(metadata_hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// Minimal smarthost: `reply` maps each command line to its response
    /// (`None` closes the connection); `data_reply` answers the message body.
    async fn scripted_smtp(
        greeting: &'static [u8],
        reply: fn(&str) -> Option<&'static [u8]>,
        data_reply: &'static [u8],
    ) -> (
        std::net::SocketAddr,
        tokio::sync::mpsc::UnboundedReceiver<String>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            if socket.write_all(greeting).await.is_err() {
                return;
            }
            let mut pending = Vec::new();
            let mut in_data = false;
            let mut buf = [0u8; 4096];
            loop {
                let n = socket.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    return;
                }
                pending.extend_from_slice(&buf[..n]);
                loop {
                    if in_data {
                        let Some(end) = pending.windows(5).position(|w| w == b"\r\n.\r\n") else {
                            break;
                        };
                        pending.drain(..end + 5);
                        in_data = false;
                        let _ = tx.send("<body>".into());
                        if socket.write_all(data_reply).await.is_err() {
                            return;
                        }
                        continue;
                    }
                    let Some(end) = pending.windows(2).position(|w| w == b"\r\n") else {
                        break;
                    };
                    let line = String::from_utf8_lossy(&pending[..end]).to_string();
                    pending.drain(..end + 2);
                    let _ = tx.send(line.clone());
                    let Some(response) = reply(&line) else {
                        return;
                    };
                    if line == "DATA" && response.starts_with(b"354") {
                        in_data = true;
                    }
                    if socket.write_all(response).await.is_err() {
                        return;
                    }
                }
            }
        });
        (addr, rx)
    }

    fn smtp_config(addr: std::net::SocketAddr) -> EmailConfig {
        EmailConfig {
            to: "to@example.com".into(),
            from: "from@example.com".into(),
            smarthost: crate::config::HostPort {
                host: "127.0.0.1".into(),
                port: addr.port().to_string(),
            },
            require_tls: Some(false),
            ..Default::default()
        }
    }

    fn standard_reply(line: &str) -> Option<&'static [u8]> {
        Some(match line {
            l if l.starts_with("EHLO") => b"250-localhost\r\n250 AUTH PLAIN\r\n",
            "DATA" => b"354 go ahead\r\n",
            "QUIT" => b"221 bye\r\n",
            l if l.starts_with("AUTH") => b"235 2.7.0 Authentication successful\r\n",
            _ => b"250 OK\r\n",
        })
    }

    async fn drain_commands(rx: &mut tokio::sync::mpsc::UnboundedReceiver<String>) -> Vec<String> {
        let mut seen = Vec::new();
        while let Ok(Some(line)) =
            tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv()).await
        {
            seen.push(line);
        }
        seen
    }

    #[tokio::test]
    async fn smtp_reply_reader_caps_line_and_total_reply_size() {
        use tokio::io::AsyncWriteExt;
        let (mut client, mut server) = tokio::io::duplex(1 << 16);
        tokio::spawn(async move {
            let endless = vec![b'2'; 4096];
            while server.write_all(&endless).await.is_ok() {}
        });
        let err = smtp_read_reply(&mut client, &mut Vec::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("line too long"), "{err}");

        let (mut client, mut server) = tokio::io::duplex(1 << 16);
        tokio::spawn(async move {
            let line = format!("250-{}\r\n", "x".repeat(1000));
            while server.write_all(line.as_bytes()).await.is_ok() {}
        });
        let err = smtp_read_reply(&mut client, &mut Vec::new())
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("multi-line reply too long"),
            "{err}"
        );

        let (mut client, mut server) = tokio::io::duplex(1 << 16);
        let max_line = format!("250 {}\r\n", "y".repeat(SMTP_MAX_REPLY_LINE - 5));
        server.write_all(max_line.as_bytes()).await.unwrap();
        let reply = smtp_read_reply(&mut client, &mut Vec::new()).await.unwrap();
        assert_eq!(reply.code, 250);
    }

    #[tokio::test]
    async fn smtp_requires_the_exact_reply_code_per_command() {
        let (addr, mut rx) = scripted_smtp(
            b"220 localhost\r\n",
            standard_reply,
            b"354 still waiting\r\n",
        )
        .await;
        let err = Email::new(smtp_config(addr))
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.recoverable());
        assert!(err.to_string().contains("354 still waiting"), "{err}");
        assert!(!drain_commands(&mut rx).await.contains(&"QUIT".to_string()));

        let (addr, mut rx) = scripted_smtp(
            b"220 localhost\r\n",
            |line| {
                if line == "DATA" {
                    Some(b"250 OK\r\n")
                } else {
                    standard_reply(line)
                }
            },
            b"250 queued\r\n",
        )
        .await;
        let err = Email::new(smtp_config(addr))
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("250 OK"), "{err}");
        assert!(!drain_commands(&mut rx)
            .await
            .contains(&"<body>".to_string()));

        let (addr, _rx) =
            scripted_smtp(b"250 not a greeting\r\n", standard_reply, b"250 queued\r\n").await;
        let err = Email::new(smtp_config(addr))
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not a greeting"), "{err}");

        let (addr, mut rx) = scripted_smtp(
            b"220 localhost\r\n",
            |line| {
                if line.starts_with("AUTH") {
                    Some(b"250 OK\r\n")
                } else {
                    standard_reply(line)
                }
            },
            b"250 queued\r\n",
        )
        .await;
        let mut config = smtp_config(addr);
        config.auth_username = "user".into();
        config.auth_password = crate::config::Secret("pw".into());
        let err = Email::new(config)
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("250 OK"), "{err}");
        assert!(!drain_commands(&mut rx)
            .await
            .iter()
            .any(|l| l.starts_with("MAIL")));

        let (addr, mut rx) = scripted_smtp(
            b"220 localhost\r\n",
            |line| {
                if line.starts_with("RCPT") {
                    Some(b"251 forwarded\r\n")
                } else {
                    standard_reply(line)
                }
            },
            b"250 queued\r\n",
        )
        .await;
        let retry = Email::new(smtp_config(addr))
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap();
        assert!(!retry);
        assert!(drain_commands(&mut rx)
            .await
            .contains(&"<body>".to_string()));
    }

    #[tokio::test]
    async fn smtp_quit_failure_after_accepted_data_is_not_an_error() {
        for quit in [None, Some(&b"554 no thanks\r\n"[..])] {
            let (addr, mut rx) = match quit {
                None => {
                    scripted_smtp(
                        b"220 localhost\r\n",
                        |line| {
                            if line == "QUIT" {
                                None
                            } else {
                                standard_reply(line)
                            }
                        },
                        b"250 queued as 1\r\n",
                    )
                    .await
                }
                Some(_) => {
                    scripted_smtp(
                        b"220 localhost\r\n",
                        |line| {
                            if line == "QUIT" {
                                Some(b"554 no thanks\r\n")
                            } else {
                                standard_reply(line)
                            }
                        },
                        b"250 queued as 1\r\n",
                    )
                    .await
                }
            };
            let retry = Email::new(smtp_config(addr))
                .notify(&NotifyContext::new("group", "email"), &[alert("A")])
                .await
                .expect("an accepted message must not be reported as failed");
            assert!(!retry, "an accepted message must not be retried");
            let seen = drain_commands(&mut rx).await;
            assert!(seen.contains(&"<body>".to_string()), "{seen:?}");
            assert_eq!(seen.last().map(String::as_str), Some("QUIT"), "{seen:?}");
        }
    }

    #[tokio::test]
    async fn smtp_slow_quit_near_flush_deadline_does_not_resend_accepted_mail() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let tx = tx.clone();
                tokio::spawn(async move {
                    let (rd, mut wr) = socket.into_split();
                    let mut lines = tokio::io::BufReader::new(rd).lines();
                    if wr.write_all(b"220 localhost\r\n").await.is_err() {
                        return;
                    }
                    let mut in_data = false;
                    while let Ok(Some(line)) = lines.next_line().await {
                        if in_data {
                            if line == "." {
                                in_data = false;
                                let _ = tx.send("<body>".into());
                                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                                if wr.write_all(b"250 queued as 1\r\n").await.is_err() {
                                    return;
                                }
                            }
                            continue;
                        }
                        let _ = tx.send(line.clone());
                        let reply: &[u8] = match line.as_str() {
                            "DATA" => {
                                in_data = true;
                                b"354 go ahead\r\n"
                            }
                            "QUIT" => {
                                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                                b"221 bye\r\n"
                            }
                            _ => b"250 OK\r\n",
                        };
                        if wr.write_all(reply).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });

        let email = Email::new(smtp_config(addr));
        let ctx = NotifyContext::new("group", "email");
        let started = tokio::time::Instant::now();
        let deadline = started + std::time::Duration::from_millis(400);
        let mut attempts = 0;
        let delivered = loop {
            attempts += 1;
            match tokio::time::timeout_at(deadline, email.notify(&ctx, &[alert("A")])).await {
                Ok(Ok(retry)) => break Ok(retry),
                Ok(Err(e)) if e.recoverable() && tokio::time::Instant::now() < deadline => {}
                other => break Err(format!("{other:?}")),
            }
        };
        assert_eq!(delivered, Ok(false), "accepted mail reported as failed");
        assert_eq!(attempts, 1, "accepted mail must not be resent");
        assert!(started.elapsed() < std::time::Duration::from_millis(400));

        let mut seen = Vec::new();
        while let Ok(Some(line)) =
            tokio::time::timeout(std::time::Duration::from_millis(1500), rx.recv()).await
        {
            seen.push(line);
        }
        assert_eq!(
            seen.iter().filter(|l| *l == "<body>").count(),
            1,
            "{seen:?}"
        );
        assert_eq!(seen.last().map(String::as_str), Some("QUIT"), "{seen:?}");
    }

    #[tokio::test]
    async fn sns_sigv4_region_drives_sts_endpoint_and_signing() {
        use axum::http::HeaderMap;
        let (sts, mut sts_rx) = sts_server();
        let sts_addr = serve(sts).await;
        let (publish_tx, mut publish_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let publish = axum::Router::new().route(
            "/",
            axum::routing::post(move |headers: HeaderMap| {
                let tx = publish_tx.clone();
                async move {
                    let _ = tx.send(
                        headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string(),
                    );
                    "<PublishResponse><PublishResult><MessageId>id</MessageId></PublishResult></PublishResponse>"
                }
            }),
        );
        let publish_addr = serve(publish).await;
        let dir = tempfile::tempdir().unwrap();
        let sts_endpoint = format!("http://{sts_addr}/");
        let _env = env_guard_owned(vec![
            ("AWS_ENDPOINT_URL_STS", sts_endpoint),
            ("AWS_REGION", "us-east-1".into()),
            ("AWS_DEFAULT_REGION", "us-east-1".into()),
            ("AWS_CONFIG_FILE", "/nonexistent".into()),
            ("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent".into()),
            ("HOME", dir.path().to_str().unwrap().into()),
        ]);
        let config = SnsConfig {
            api_url: format!("http://{publish_addr}/"),
            sigv4: crate::config::SigV4Config {
                region: "eu-west-3".into(),
                access_key: "AKIDEXAMPLE".into(),
                secret_key: crate::config::Secret("secret".into()),
                role_arn: "arn:aws:iam::123:role/sns".into(),
                ..Default::default()
            },
            topic_arn: "arn:aws:sns:eu-west-3:123:topic".into(),
            message: "hello".into(),
            ..Default::default()
        };
        Sns::new(config)
            .notify(&NotifyContext::new("group", "sns"), &[alert("A")])
            .await
            .unwrap();
        let (sts_auth, _) = tokio::time::timeout(std::time::Duration::from_secs(5), sts_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(sts_auth.contains("Credential=AKIDEXAMPLE/"), "{sts_auth}");
        assert!(
            sts_auth.contains("/eu-west-3/sts/aws4_request"),
            "STS must be signed for sigv4.region: {sts_auth}"
        );
        let publish_auth =
            tokio::time::timeout(std::time::Duration::from_secs(5), publish_rx.recv())
                .await
                .unwrap()
                .unwrap();
        assert!(
            publish_auth.contains("Credential=role-ak/"),
            "{publish_auth}"
        );
        assert!(
            publish_auth.contains("/eu-west-3/sns/aws4_request"),
            "{publish_auth}"
        );

        std::env::remove_var("AWS_ENDPOINT_URL_STS");
        assert_eq!(
            sns_sts_endpoint("eu-west-3"),
            "https://sts.eu-west-3.amazonaws.com/"
        );
    }

    #[test]
    fn smtp_envelope_and_headers_reject_line_breaks() {
        for bad in [
            "a@b.c\r\nRCPT TO:<evil@x>",
            "a@b.c\nDATA",
            "a@b.c\0",
            "a\rb",
        ] {
            assert!(smtp_validate_line(bad).is_err(), "{bad:?}");
        }
        assert!(smtp_validate_line("Alert <a@b.c>").is_ok());
    }

    #[tokio::test]
    async fn smtp_injection_in_rendered_envelope_is_rejected_before_sending() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (to, header) in [("to@example.com\r\nRCPT TO:<evil@example.com>", "ok")] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
            tokio::spawn(async move {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                socket.write_all(b"220 localhost ESMTP\r\n").await.unwrap();
                let mut buf = [0u8; 1024];
                loop {
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    let _ = tx.send(String::from_utf8_lossy(&buf[..n]).to_string());
                    socket.write_all(b"250 OK\r\n").await.unwrap();
                }
            });
            let config = EmailConfig {
                to: to.into(),
                from: "from@example.com".into(),
                smarthost: crate::config::HostPort {
                    host: "127.0.0.1".into(),
                    port: addr.port().to_string(),
                },
                require_tls: Some(false),
                headers: [("X-Custom".to_string(), header.to_string())].into(),
                ..Default::default()
            };
            let err = Email::new(config)
                .notify(&NotifyContext::new("group", "email"), &[alert("A")])
                .await
                .unwrap_err();
            assert!(!err.recoverable());
            assert!(
                err.to_string().contains("must not contain CR, LF or NUL"),
                "{err}"
            );
            let mut seen = String::new();
            while let Ok(Some(chunk)) =
                tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await
            {
                seen.push_str(&chunk);
            }
            assert!(!seen.contains("evil"), "{seen}");
            assert!(!seen.contains("MAIL FROM"), "{seen}");
        }
    }

    #[test]
    fn smtp_dot_encoding_matches_go_dot_writer() {
        assert_eq!(smtp_dot_encode(b"a\nb"), b"a\r\nb\r\n.\r\n");
        assert_eq!(smtp_dot_encode(b"a\r\nb\r\n"), b"a\r\nb\r\n.\r\n");
        assert_eq!(
            smtp_dot_encode(b".x\n..y\r\n.\nz."),
            b"..x\r\n...y\r\n..\r\nz.\r\n.\r\n"
        );
        assert_eq!(smtp_dot_encode(b"line\r"), b"line\r\n.\r\n");
        assert_eq!(smtp_dot_encode(b""), b"\r\n.\r\n");
        let encoded = smtp_dot_encode(b"Subject: s\r\n\r\nbody\n.\nend");
        assert!(!encoded.windows(3).any(|w| w == b"\r\r\n"));
        assert!(!encoded[..encoded.len() - 5]
            .windows(5)
            .any(|w| w == b"\r\n.\r\n"));
    }

    #[tokio::test]
    async fn smtp_reply_reader_handles_multiline_split_reads_and_eof() {
        use tokio::io::AsyncWriteExt;
        let (mut client, mut server) = tokio::io::duplex(64);
        tokio::spawn(async move {
            for chunk in [
                &b"250-mail.example"[..],
                b".com\r\n250-PIPE",
                b"LINING\r\n250 STARTTLS\r\n354 go",
            ] {
                server.write_all(chunk).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            server.write_all(b" ahead\r\n221 bye").await.unwrap();
        });
        let mut rd = Vec::new();
        let reply = smtp_read_reply(&mut client, &mut rd).await.unwrap();
        assert_eq!(reply.code, 250);
        assert_eq!(
            reply.lines,
            vec!["250-mail.example.com", "250-PIPELINING", "250 STARTTLS"]
        );
        let reply = smtp_read_reply(&mut client, &mut rd).await.unwrap();
        assert_eq!(reply.code, 354);
        assert_eq!(reply.lines, vec!["354 go ahead"]);
        let err = smtp_read_reply(&mut client, &mut rd).await.unwrap_err();
        assert!(err.to_string().contains("unexpected EOF"), "{err}");

        let (mut client, mut server) = tokio::io::duplex(64);
        server.write_all(b"250-first\r\n").await.unwrap();
        drop(server);
        let err = smtp_read_reply(&mut client, &mut Vec::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("unexpected EOF"), "{err}");

        let (mut client, mut server) = tokio::io::duplex(64);
        server
            .write_all(b"250-first\r\n550 second\r\n")
            .await
            .unwrap();
        let err = smtp_read_reply(&mut client, &mut Vec::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("mismatched"), "{err}");

        let (mut client, mut server) = tokio::io::duplex(64);
        server.write_all(b"OK\r\n").await.unwrap();
        assert!(smtp_read_reply(&mut client, &mut Vec::new()).await.is_err());
    }

    #[tokio::test]
    async fn smtp_data_is_dot_stuffed_and_multiline_ehlo_is_consumed() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<Vec<u8>>();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket
                .write_all(b"220-localhost ESMTP\r\n220 ready\r\n")
                .await
                .unwrap();
            let mut seen = Vec::new();
            let mut in_data = false;
            let mut buf = [0u8; 4096];
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                seen.extend_from_slice(&buf[..n]);
                if in_data {
                    if seen.ends_with(b"\r\n.\r\n") {
                        in_data = false;
                        socket.write_all(b"250 queued\r\n").await.unwrap();
                    }
                    continue;
                }
                let text = String::from_utf8_lossy(&buf[..n]).to_string();
                if text.starts_with("EHLO") {
                    socket
                        .write_all(b"250-localhost\r\n250-8BITMIME\r\n250 SIZE 1000\r\n")
                        .await
                        .unwrap();
                } else if text.starts_with("DATA") {
                    in_data = true;
                    socket.write_all(b"354 go ahead\r\n").await.unwrap();
                } else if text.starts_with("QUIT") {
                    socket.write_all(b"221 bye\r\n").await.unwrap();
                    break;
                } else {
                    socket.write_all(b"250 OK\r\n").await.unwrap();
                }
            }
            let _ = tx.send(seen);
        });
        let config = EmailConfig {
            to: "to@example.com".into(),
            from: "from@example.com".into(),
            smarthost: crate::config::HostPort {
                host: "127.0.0.1".into(),
                port: addr.port().to_string(),
            },
            require_tls: Some(false),
            text: "first\n.hidden\r\nlast".into(),
            ..Default::default()
        };
        Email::new(config)
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap();
        let seen = String::from_utf8(
            tokio::time::timeout(std::time::Duration::from_secs(5), rx)
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert!(seen.contains("first\r\n..hidden\r\nlast\r\n--"), "{seen:?}");
        assert!(seen.contains("--\r\n.\r\n"), "{seen:?}");
        assert!(!seen.contains("\r\r\n"), "{seen:?}");
        let commands: Vec<_> = seen
            .split("\r\n")
            .filter(|l| {
                ["EHLO", "MAIL", "RCPT", "DATA", "QUIT"]
                    .iter()
                    .any(|c| l.starts_with(c))
            })
            .collect();
        assert_eq!(commands.first().copied(), Some("EHLO localhost"));
        assert_eq!(
            commands[commands.len() - 4..],
            [
                "MAIL FROM:<from@example.com> BODY=8BITMIME",
                "RCPT TO:<to@example.com>",
                "DATA",
                "QUIT"
            ]
        );
    }

    type SeenRequests = Arc<std::sync::Mutex<Vec<String>>>;

    fn http_reply(status: &str, extra_headers: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n{extra_headers}\r\n{body}",
            body.len()
        )
    }

    fn http_ok() -> String {
        http_reply("200 OK", "", "")
    }

    fn telegram_ok() -> String {
        http_reply(
            "200 OK",
            "",
            "{\"ok\":true,\"result\":{\"message_id\":1,\"chat\":{\"id\":5}}}",
        )
    }

    async fn read_http_request<S: tokio::io::AsyncRead + Unpin>(stream: &mut S) -> Option<String> {
        let mut buf: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            if let Some(head_end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                let len = head
                    .split("\r\n")
                    .find_map(|line| {
                        let (key, value) = line.split_once(':')?;
                        if key.eq_ignore_ascii_case("content-length") {
                            value.trim().parse::<usize>().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                if buf.len() >= head_end + 4 + len {
                    return Some(String::from_utf8_lossy(&buf).to_string());
                }
            }
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
    }

    async fn serve_http<S>(
        mut stream: S,
        responder: Arc<dyn Fn(&str) -> String + Send + Sync>,
        seen: SeenRequests,
    ) where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        if let Some(request) = read_http_request(&mut stream).await {
            let reply = responder(&request);
            seen.lock().unwrap().push(request);
            let _ = stream.write_all(reply.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    }

    fn test_tls_acceptor() -> tokio_rustls::TlsAcceptor {
        test_tls_acceptor_with(Vec::new(), None)
    }

    fn test_tls_acceptor_with(
        alpn: Vec<Vec<u8>>,
        versions: Option<Vec<&'static rustls::SupportedProtocolVersion>>,
    ) -> tokio_rustls::TlsAcceptor {
        use rustls::pki_types::pem::PemObject as _;
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../mimir-cmd/tests/testdata/exporter_toolkit_web");
        let certs: Vec<_> =
            rustls::pki_types::CertificateDer::pem_file_iter(dir.join("server.crt"))
                .unwrap()
                .map(|cert| cert.unwrap())
                .collect();
        let key = rustls::pki_types::PrivateKeyDer::from_pem_file(dir.join("server.key")).unwrap();
        let builder = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ));
        let builder = match versions {
            Some(versions) => builder.with_protocol_versions(&versions).unwrap(),
            None => builder.with_safe_default_protocol_versions().unwrap(),
        };
        let mut config = builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap();
        config.alpn_protocols = alpn;
        tokio_rustls::TlsAcceptor::from(Arc::new(config))
    }

    async fn spawn_http_mock(
        tls: bool,
        responder: impl Fn(&str) -> String + Send + Sync + 'static,
    ) -> (std::net::SocketAddr, SeenRequests) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen: SeenRequests = Arc::default();
        let responder: Arc<dyn Fn(&str) -> String + Send + Sync> = Arc::new(responder);
        let acceptor = tls.then(test_tls_acceptor);
        let seen_for_task = seen.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let responder = responder.clone();
                let seen = seen_for_task.clone();
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    match acceptor {
                        Some(acceptor) => {
                            if let Ok(stream) = acceptor.accept(socket).await {
                                serve_http(stream, responder, seen).await;
                            }
                        }
                        None => serve_http(socket, responder, seen).await,
                    }
                });
            }
        });
        (addr, seen)
    }

    fn header_values(request: &str, name: &str) -> Vec<String> {
        request
            .split("\r\n")
            .skip(1)
            .take_while(|line| !line.is_empty())
            .filter_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.eq_ignore_ascii_case(name)
                    .then(|| value.trim().to_string())
            })
            .collect()
    }

    fn request_body(request: &str) -> &str {
        request
            .split_once("\r\n\r\n")
            .map(|(_, body)| body)
            .unwrap_or_default()
    }

    fn http_cfg(yaml: &str) -> HttpConfig {
        serde_yaml::from_str(yaml).unwrap()
    }

    fn webhook_receiver(url: &str, http_config: Option<HttpConfig>) -> Receiver {
        let mut receiver = Receiver::default();
        receiver.name = "r".into();
        receiver.webhook_configs.push(WebhookConfig {
            url: crate::config::SecretTemplateUrl(url.into()),
            http_config,
            ..Default::default()
        });
        receiver
    }

    async fn send_webhook(receiver: &Receiver) -> Result<bool> {
        let integrations = build_integrations_with_firewall(receiver, None)?;
        integrations[0]
            .notify(&NotifyContext::new("group", "r"), &[alert("A")])
            .await
    }

    async fn send_to(addr: std::net::SocketAddr, cfg: HttpConfig) -> Result<bool> {
        send_webhook(&webhook_receiver(&format!("http://{addr}/"), Some(cfg))).await
    }

    #[tokio::test]
    async fn http_config_basic_auth_inline_is_sent() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        send_to(
            addr,
            http_cfg("basic_auth:\n  username: user\n  password: pass\n"),
        )
        .await
        .unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(
            header_values(&seen[0], "authorization"),
            ["Basic dXNlcjpwYXNz"]
        );
    }

    #[tokio::test]
    async fn http_config_basic_auth_files_are_read_and_trimmed() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("u"), "alice\n").unwrap();
        std::fs::write(dir.path().join("p"), "pw\n").unwrap();
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg = http_cfg(&format!(
            "basic_auth:\n  username_file: {0}/u\n  password_file: {0}/p\n",
            dir.path().display()
        ));
        send_to(addr, cfg).await.unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(
            header_values(&seen[0], "authorization"),
            ["Basic YWxpY2U6cHc="]
        );
    }

    #[tokio::test]
    async fn http_config_authorization_type_defaults_to_bearer() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        send_to(
            addr,
            http_cfg("authorization:\n  type: Token\n  credentials: abc\n"),
        )
        .await
        .unwrap();
        send_to(
            addr,
            http_cfg("authorization:\n  type: ''\n  credentials: abc\n"),
        )
        .await
        .unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(header_values(&seen[0], "authorization"), ["Token abc"]);
        assert_eq!(header_values(&seen[1], "authorization"), ["Bearer abc"]);
    }

    #[tokio::test]
    async fn http_config_bearer_token_and_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, " from-file \n").unwrap();
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        send_to(addr, http_cfg("bearer_token: inline\n"))
            .await
            .unwrap();
        send_to(
            addr,
            http_cfg(&format!("bearer_token_file: {}\n", path.display())),
        )
        .await
        .unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(header_values(&seen[0], "authorization"), ["Bearer inline"]);
        assert_eq!(
            header_values(&seen[1], "authorization"),
            ["Bearer from-file"]
        );
    }

    #[tokio::test]
    async fn http_config_unreadable_credentials_file_is_an_error() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let err = send_to(addr, http_cfg("bearer_token_file: /nonexistent/token\n"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("unable to read file"), "{err}");
        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn http_config_http_headers_values_secrets_and_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h");
        std::fs::write(&path, "from-file\n").unwrap();
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg = http_cfg(&format!(
            "http_headers:\n  X-Custom:\n    values: [one, two]\n    secrets: [hush]\n    files: [{}]\n  X-Other:\n    values: [x]\n",
            path.display()
        ));
        send_to(addr, cfg).await.unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(
            header_values(&seen[0], "x-custom"),
            ["one", "two", "hush", "from-file"]
        );
        assert_eq!(header_values(&seen[0], "x-other"), ["x"]);
    }

    fn token_reply(expires_in: u64) -> String {
        http_reply(
            "200 OK",
            "Content-Type: application/json\r\n",
            &format!(
                "{{\"access_token\":\"tok\",\"token_type\":\"bearer\",\"expires_in\":{expires_in}}}"
            ),
        )
    }

    fn oauth2_cfg(token_addr: std::net::SocketAddr) -> HttpConfig {
        http_cfg(&format!(
            "oauth2:\n  client_id: id\n  client_secret: secret\n  token_url: http://{token_addr}/token\n  scopes: [a, b]\n  endpoint_params:\n    k: v\n"
        ))
    }

    #[tokio::test]
    async fn http_config_oauth2_fetches_and_caches_token() {
        let (token_addr, token_seen) = spawn_http_mock(false, |_| token_reply(3600)).await;
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let receiver = webhook_receiver(&format!("http://{addr}/"), Some(oauth2_cfg(token_addr)));
        let integrations = build_integrations_with_firewall(&receiver, None).unwrap();
        let ctx = NotifyContext::new("group", "r");
        integrations[0].notify(&ctx, &[alert("A")]).await.unwrap();
        integrations[0].notify(&ctx, &[alert("A")]).await.unwrap();

        let token_seen = token_seen.lock().unwrap();
        assert_eq!(token_seen.len(), 1, "token must be cached");
        assert!(
            token_seen[0].starts_with("POST /token "),
            "{}",
            token_seen[0]
        );
        assert_eq!(
            header_values(&token_seen[0], "authorization"),
            ["Basic aWQ6c2VjcmV0"]
        );
        let body = request_body(&token_seen[0]);
        assert!(body.contains("grant_type=client_credentials"), "{body}");
        assert!(body.contains("scope=a+b"), "{body}");
        assert!(body.contains("k=v"), "{body}");
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        for request in seen.iter() {
            assert_eq!(header_values(request, "authorization"), ["Bearer tok"]);
        }
    }

    #[tokio::test]
    async fn http_config_oauth2_refetches_expired_token() {
        let (token_addr, token_seen) = spawn_http_mock(false, |_| token_reply(5)).await;
        let (addr, _seen) = spawn_http_mock(false, |_| http_ok()).await;
        let receiver = webhook_receiver(&format!("http://{addr}/"), Some(oauth2_cfg(token_addr)));
        let integrations = build_integrations_with_firewall(&receiver, None).unwrap();
        let ctx = NotifyContext::new("group", "r");
        integrations[0].notify(&ctx, &[alert("A")]).await.unwrap();
        integrations[0].notify(&ctx, &[alert("A")]).await.unwrap();
        assert_eq!(token_seen.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn http_config_oauth2_falls_back_to_credentials_in_body() {
        let (token_addr, token_seen) = spawn_http_mock(false, |request| {
            if request.to_ascii_lowercase().contains("\r\nauthorization:") {
                http_reply("401 Unauthorized", "", "")
            } else {
                token_reply(3600)
            }
        })
        .await;
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        send_to(addr, oauth2_cfg(token_addr)).await.unwrap();
        let token_seen = token_seen.lock().unwrap();
        assert_eq!(token_seen.len(), 2);
        let body = request_body(&token_seen[1]);
        assert!(body.contains("client_id=id"), "{body}");
        assert!(body.contains("client_secret=secret"), "{body}");
        assert_eq!(
            header_values(&seen.lock().unwrap()[0], "authorization"),
            ["Bearer tok"]
        );
    }

    #[tokio::test]
    async fn http_config_oauth2_token_failure_fails_notification_without_contacting_receiver() {
        let (token_addr, _) = spawn_http_mock(false, |_| {
            http_reply("500 Internal Server Error", "", "nope")
        })
        .await;
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let err = send_to(addr, oauth2_cfg(token_addr)).await.unwrap_err();
        assert!(
            err.to_string().contains("oauth2: cannot fetch token"),
            "{err}"
        );
        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn http_config_follow_redirects() {
        let responder = |request: &str| {
            if request.starts_with("POST / ") {
                http_reply("302 Found", "Location: /final\r\n", "")
            } else {
                http_ok()
            }
        };
        let (addr, seen) = spawn_http_mock(false, responder).await;
        send_to(addr, HttpConfig::default()).await.unwrap();
        assert_eq!(seen.lock().unwrap().len(), 2);

        let (addr, seen) = spawn_http_mock(false, responder).await;
        let err = send_to(addr, http_cfg("follow_redirects: false\n"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("302"), "{err}");
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    async fn assert_connect_headers_only_on_tunnel(cfg: HttpConfig, proxy_seen: SeenRequests) {
        let _ = send_webhook(&webhook_receiver(
            "http://target.invalid:9/hook",
            Some(cfg.clone()),
        ))
        .await;
        let _ = send_webhook(&webhook_receiver(
            "https://target.invalid:9443/hook",
            Some(cfg),
        ))
        .await;
        let seen = proxy_seen.lock().unwrap();
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert!(
            seen[0].starts_with("POST http://target.invalid:9/hook HTTP/1.1"),
            "{}",
            seen[0]
        );
        assert!(
            header_values(&seen[0], "x-proxy").is_empty(),
            "CONNECT-only header leaked onto a forwarded request: {}",
            seen[0]
        );
        assert!(
            seen[1].starts_with("CONNECT target.invalid:9443 HTTP/1.1"),
            "{}",
            seen[1]
        );
        assert_eq!(header_values(&seen[1], "x-proxy"), ["shh"]);
    }

    #[tokio::test]
    async fn http_config_proxy_url_connect_headers_are_sent_on_the_tunnel_only() {
        let (proxy_addr, proxy_seen) =
            spawn_http_mock(false, |_| http_reply("502 Bad Gateway", "", "")).await;
        let cfg = http_cfg(&format!(
            "proxy_url: http://{proxy_addr}\nproxy_connect_header:\n  X-Proxy:\n    - shh\n"
        ));
        assert_connect_headers_only_on_tunnel(cfg, proxy_seen).await;
    }

    #[tokio::test]
    async fn http_config_environment_proxy_connect_headers_are_sent_on_the_tunnel_only() {
        let (proxy_addr, proxy_seen) =
            spawn_http_mock(false, |_| http_reply("502 Bad Gateway", "", "")).await;
        let proxy_url = format!("http://{proxy_addr}");
        let _env = env_guard(&[
            ("HTTP_PROXY", proxy_url.as_str()),
            ("http_proxy", proxy_url.as_str()),
            ("HTTPS_PROXY", proxy_url.as_str()),
            ("https_proxy", proxy_url.as_str()),
            ("NO_PROXY", ""),
            ("no_proxy", ""),
        ]);
        let cfg = http_cfg(
            "proxy_from_environment: true\nproxy_connect_header:\n  X-Proxy:\n    - shh\n",
        );
        let integrations_for = |url: &str| {
            build_integrations_with_firewall(&webhook_receiver(url, Some(cfg.clone())), None)
                .unwrap()
        };
        let plain = integrations_for("http://target.invalid:9/hook");
        let tunnel = integrations_for("https://target.invalid:9443/hook");
        drop(_env);
        let ctx = NotifyContext::new("group", "r");
        let _ = plain[0].notify(&ctx, &[alert("A")]).await;
        let _ = tunnel[0].notify(&ctx, &[alert("A")]).await;
        let seen = proxy_seen.lock().unwrap();
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert!(header_values(&seen[0], "x-proxy").is_empty(), "{}", seen[0]);
        assert!(
            seen[1].starts_with("CONNECT target.invalid:9443 HTTP/1.1"),
            "{}",
            seen[1]
        );
        assert_eq!(header_values(&seen[1], "x-proxy"), ["shh"]);
    }

    #[tokio::test]
    async fn http_config_ignores_environment_proxy_unless_requested() {
        let (proxy_addr, proxy_seen) = spawn_http_mock(false, |_| http_ok()).await;
        let (target_addr, target_seen) = spawn_http_mock(false, |_| http_ok()).await;
        let proxy_url = format!("http://{proxy_addr}");
        let (ignoring, using, default) = with_env(
            &[
                ("HTTP_PROXY", proxy_url.as_str()),
                ("http_proxy", proxy_url.as_str()),
                ("NO_PROXY", ""),
                ("no_proxy", ""),
            ],
            || {
                let using_cfg = HttpConfig {
                    proxy_from_environment: true,
                    ..Default::default()
                };
                (
                    ReceiverClient::from_http_config(None, None).unwrap(),
                    ReceiverClient::from_http_config(Some(&using_cfg), None).unwrap(),
                    ReceiverClient::new(),
                )
            },
        );
        let url = format!("http://{target_addr}/");
        ignoring.post(&url).await.unwrap().send().await.unwrap();
        assert_eq!(target_seen.lock().unwrap().len(), 1);
        assert!(proxy_seen.lock().unwrap().is_empty());

        // The default client (notifiers built with `X::new`) must not read the environment
        // proxy either; a plain reqwest::Client::new() would send this to the proxy mock.
        let _ = default
            .post("http://target.invalid:9/")
            .await
            .unwrap()
            .send()
            .await;
        assert!(proxy_seen.lock().unwrap().is_empty());

        using.post(&url).await.unwrap().send().await.unwrap();
        assert_eq!(
            target_seen.lock().unwrap().len(),
            2,
            "Go's environment proxy selection always bypasses loopback"
        );
        assert!(proxy_seen.lock().unwrap().is_empty());

        let remote = "http://target.invalid:9/";
        let _ = using.post(remote).await.unwrap().send().await;
        let proxied = proxy_seen.lock().unwrap();
        assert_eq!(proxied.len(), 1);
        assert!(
            proxied[0].starts_with(&format!("POST {remote} HTTP/1.1")),
            "{}",
            proxied[0]
        );
    }

    #[tokio::test]
    async fn http_config_tls_server_name_override() {
        let (addr, seen) = spawn_http_mock(true, |_| http_ok()).await;
        let url = format!("https://{addr}/hook");
        let ca = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../mimir-cmd/tests/testdata/exporter_toolkit_web/tls-ca-chain.pem");
        let ca_str = ca.display().to_string();

        let good = http_cfg(&format!(
            "tls_config:\n  ca_file: {ca_str}\n  server_name: localhost\n"
        ));
        send_webhook(&webhook_receiver(&url, Some(good)))
            .await
            .unwrap();
        assert_eq!(seen.lock().unwrap().len(), 1);

        let wrong = http_cfg(&format!(
            "tls_config:\n  ca_file: {ca_str}\n  server_name: wrong.example.com\n"
        ));
        assert!(
            send_webhook(&webhook_receiver(&url, Some(wrong)))
                .await
                .is_err(),
            "wrong server_name must fail certificate verification even though URL host is in SAN"
        );
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn http_config_tls_insecure_skip_verify() {
        let (addr, seen) = spawn_http_mock(true, |_| http_ok()).await;
        let url = format!("https://{addr}/hook");
        let strict = send_webhook(&webhook_receiver(&url, None)).await;
        assert!(strict.is_err(), "self-signed certificate must be rejected");
        assert!(seen.lock().unwrap().is_empty());

        let insecure = http_cfg("tls_config:\n  insecure_skip_verify: true\n");
        send_webhook(&webhook_receiver(&url, Some(insecure)))
            .await
            .unwrap();
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[test]
    fn http_config_unsupported_tls_settings_fail_explicitly() {
        let refs = http_cfg("tls_config:\n  ca_ref: some-secret\n");
        let err = ReceiverClient::from_http_config(Some(&refs), None)
            .err()
            .unwrap();
        assert!(err.to_string().contains("secret ref"), "{err}");
        let bad_sni = http_cfg("tls_config:\n  server_name: 'not a valid:host/name'\n");
        let err = ReceiverClient::from_http_config(Some(&bad_sni), None)
            .err()
            .unwrap();
        assert!(err.to_string().contains("server_name"), "{err}");
        let missing = http_cfg("tls_config:\n  ca_file: /nonexistent/ca.pem\n");
        assert!(ReceiverClient::from_http_config(Some(&missing), None).is_err());
    }

    type TlsObservations = Arc<std::sync::Mutex<Vec<(Option<String>, Option<Vec<u8>>)>>>;

    async fn spawn_tls_observer(
        alpn: Vec<Vec<u8>>,
        versions: Option<Vec<&'static rustls::SupportedProtocolVersion>>,
    ) -> (std::net::SocketAddr, TlsObservations) {
        let acceptor = test_tls_acceptor_with(alpn, versions);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let observed: TlsObservations = Arc::default();
        let observed_for_task = observed.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                let observed = observed_for_task.clone();
                tokio::spawn(async move {
                    let Ok(mut stream) = acceptor.accept(socket).await else {
                        return;
                    };
                    let (_, conn) = stream.get_ref();
                    let alpn = conn.alpn_protocol().map(<[u8]>::to_vec);
                    let sni = conn.server_name().map(str::to_string);
                    observed.lock().unwrap().push((sni, alpn.clone()));
                    if alpn.as_deref() != Some(b"h2") {
                        if read_http_request(&mut stream).await.is_some() {
                            let _ = stream.write_all(http_ok().as_bytes()).await;
                        }
                        let _ = stream.shutdown().await;
                    }
                });
            }
        });
        (addr, observed)
    }

    fn testdata(name: &str) -> String {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../mimir-cmd/tests/testdata/exporter_toolkit_web")
            .join(name)
            .display()
            .to_string()
    }

    #[tokio::test]
    async fn http_config_enable_http2_controls_the_negotiated_protocol() {
        for (enabled, expected) in [(true, b"h2".as_slice()), (false, b"http/1.1".as_slice())] {
            let (addr, observed) =
                spawn_tls_observer(vec![b"h2".to_vec(), b"http/1.1".to_vec()], None).await;
            let cfg = http_cfg(&format!(
                "enable_http2: {enabled}\ntls_config:\n  insecure_skip_verify: true\n"
            ));
            let _ = send_webhook(&webhook_receiver(
                &format!("https://{addr}/hook"),
                Some(cfg),
            ))
            .await;
            let observed = observed.lock().unwrap();
            assert_eq!(observed.len(), 1);
            assert_eq!(
                observed[0].1.as_deref(),
                Some(expected),
                "enable_http2={enabled}"
            );
        }
    }

    #[tokio::test]
    async fn http_config_server_name_is_sent_as_sni_and_keeps_the_dial_address() {
        let (addr, observed) = spawn_tls_observer(Vec::new(), None).await;
        let cfg = http_cfg(&format!(
            "tls_config:\n  ca_file: {}\n  server_name: localhost\n",
            testdata("tls-ca-chain.pem")
        ));
        send_webhook(&webhook_receiver(
            &format!("https://{addr}/hook"),
            Some(cfg),
        ))
        .await
        .unwrap();
        assert_eq!(observed.lock().unwrap()[0].0.as_deref(), Some("localhost"));

        let skip =
            http_cfg("tls_config:\n  insecure_skip_verify: true\n  server_name: sni.example\n");
        send_webhook(&webhook_receiver(
            &format!("https://{addr}/hook"),
            Some(skip),
        ))
        .await
        .unwrap();
        assert_eq!(
            observed.lock().unwrap()[1].0.as_deref(),
            Some("sni.example")
        );
    }

    #[tokio::test]
    async fn http_config_server_name_sends_the_original_host_header() {
        let (plain, seen) = spawn_http_mock(true, |_| http_ok()).await;
        let cfg = http_cfg(&format!(
            "tls_config:\n  ca_file: {}\n  server_name: localhost\n",
            testdata("tls-ca-chain.pem")
        ));
        send_webhook(&webhook_receiver(
            &format!("https://{plain}/hook"),
            Some(cfg),
        ))
        .await
        .unwrap();
        assert_eq!(
            header_values(&seen.lock().unwrap()[0], "host"),
            [plain.to_string()]
        );
    }

    #[tokio::test]
    async fn http_config_tls_versions_bound_the_negotiated_protocol() {
        let (addr, observed) =
            spawn_tls_observer(Vec::new(), Some(vec![&rustls::version::TLS12])).await;
        let url = format!("https://{addr}/hook");
        for (yaml, ok) in [
            ("min_version: TLS13\n", false),
            ("max_version: TLS12\n", true),
            ("max_version: TLS11\n", false),
        ] {
            let cfg = http_cfg(&format!(
                "tls_config:\n  insecure_skip_verify: true\n  server_name: localhost\n  {yaml}"
            ));
            let result = send_webhook(&webhook_receiver(&url, Some(cfg))).await;
            assert_eq!(result.is_ok(), ok, "{yaml}: {result:?}");
        }
        assert_eq!(observed.lock().unwrap().len(), 1);
        let inverted = http_cfg("tls_config:\n  min_version: TLS13\n  max_version: TLS12\n");
        assert!(ReceiverClient::from_http_config(Some(&inverted), None).is_err());
    }

    #[tokio::test]
    async fn http_config_tls_files_are_reloaded_and_fail_closed() {
        let (addr, _observed) = spawn_tls_observer(Vec::new(), None).await;
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca.pem");
        std::fs::copy(testdata("client_selfsigned.pem"), &ca).unwrap();
        let cfg = http_cfg(&format!(
            "tls_config:\n  ca_file: {}\n  server_name: localhost\n",
            ca.display()
        ));
        let receiver = webhook_receiver(&format!("https://{addr}/hook"), Some(cfg));
        let integrations = build_integrations_with_firewall(&receiver, None).unwrap();
        let ctx = NotifyContext::new("group", "r");
        assert!(
            integrations[0].notify(&ctx, &[alert("A")]).await.is_err(),
            "an unrelated CA must not verify the server"
        );

        std::fs::copy(testdata("tls-ca-chain.pem"), &ca).unwrap();
        integrations[0].notify(&ctx, &[alert("A")]).await.unwrap();

        std::fs::remove_file(&ca).unwrap();
        assert!(
            integrations[0].notify(&ctx, &[alert("A")]).await.is_err(),
            "a vanished CA file must not keep trusting the old one"
        );
    }

    #[tokio::test]
    async fn http_config_proxy_with_firewall_checks_the_proxy_socket() {
        let (proxy_addr, proxy_seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg = http_cfg(&format!("proxy_url: http://{proxy_addr}\n"));
        let firewall = crate::firewall::static_policy(crate::firewall::ReceiverFirewallPolicy {
            block_cidr_networks: vec![],
            block_private_addresses: true,
        });
        let client = ReceiverClient::from_http_config(Some(&cfg), Some(firewall)).unwrap();
        let err = client.post("http://203.0.113.9/hook").await.err().unwrap();
        assert!(err.to_string().contains("blocked address"), "{err}");
        assert!(proxy_seen.lock().unwrap().is_empty());
    }

    #[test]
    fn http_config_invalid_config_is_rejected_when_building_integrations() {
        let cfg = http_cfg("bearer_token: a\nbasic_auth:\n  username: u\n");
        let receiver = webhook_receiver("http://localhost/", Some(cfg));
        assert!(build_integrations_with_firewall(&receiver, None).is_err());
    }

    #[tokio::test]
    async fn http_config_applies_per_integration() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let mut receiver = Receiver::default();
        receiver.name = "r".into();
        for token in ["first", "second"] {
            receiver.webhook_configs.push(WebhookConfig {
                url: crate::config::SecretTemplateUrl(format!("http://{addr}/")),
                http_config: Some(http_cfg(&format!("bearer_token: {token}\n"))),
                ..Default::default()
            });
        }
        let integrations = build_integrations_with_firewall(&receiver, None).unwrap();
        let ctx = NotifyContext::new("group", "r");
        for integration in &integrations {
            integration.notify(&ctx, &[alert("A")]).await.unwrap();
        }
        let seen = seen.lock().unwrap();
        assert_eq!(header_values(&seen[0], "authorization"), ["Bearer first"]);
        assert_eq!(header_values(&seen[1], "authorization"), ["Bearer second"]);
    }

    #[tokio::test]
    async fn http_config_authorization_is_not_duplicated_when_integration_sets_its_own() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let incidentio: crate::config::IncidentioConfig = serde_yaml::from_str(&format!(
            "url: http://{addr}/\nalert_source_token: own\nhttp_config:\n  authorization:\n    credentials: configured\n"
        ))
        .unwrap();
        let mut receiver = Receiver::default();
        receiver.name = "r".into();
        receiver.incidentio_configs.push(incidentio);
        let integrations = build_integrations_with_firewall(&receiver, None).unwrap();
        integrations[0]
            .notify(&NotifyContext::new("group", "r"), &[alert("A")])
            .await
            .unwrap();
        assert_eq!(
            header_values(&seen.lock().unwrap()[0], "authorization"),
            ["Bearer own"]
        );
    }

    fn templating_ctx() -> NotifyContext {
        let mut ctx = NotifyContext::new("group", "receiver-a");
        ctx.group_labels
            .insert("alertname".into(), "TestAlert".into());
        ctx.renderer = Arc::new(AlertmanagerTemplate::new(
            crate::template::Template::new("tenant-a").unwrap(),
        ));
        ctx
    }

    fn payload_webhook(addr: std::net::SocketAddr, payload: Value, max_alerts: u64) -> Webhook {
        let mut webhook = Webhook::new(WebhookConfig {
            url: crate::config::SecretTemplateUrl(format!("http://{addr}/")),
            payload: Some(payload),
            max_alerts,
            ..Default::default()
        });
        webhook.client = ReceiverClient::new();
        webhook
    }

    #[tokio::test]
    async fn webhook_custom_payload_is_templated() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let payload = json!({
            "{{ .Receiver }}": "{{ .GroupLabels.alertname }}",
            "count": "{{ .Alerts | len }}",
            "nested": {"list": ["{{ .Receiver }}", "plain"]},
            "num": 7,
            "flag": "true",
            "empty": "{{ \"\" }}"
        });
        payload_webhook(addr, payload, 0)
            .notify(&templating_ctx(), &[alert("A")])
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        let body: Value = serde_json::from_str(request_body(&seen[0])).unwrap();
        assert_eq!(
            body,
            json!({
                "receiver-a": "TestAlert",
                "count": 1,
                "nested": {"list": ["receiver-a", "plain"]},
                "num": 7,
                "flag": true,
                "empty": null
            })
        );
    }

    #[tokio::test]
    async fn webhook_custom_payload_uses_truncated_alerts() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let payload = json!({"count": "{{ .Alerts | len }}"});
        payload_webhook(addr, payload, 1)
            .notify(&templating_ctx(), &[alert("A"), alert("B")])
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        let body: Value = serde_json::from_str(request_body(&seen[0])).unwrap();
        assert_eq!(body, json!({"count": 1}));
        // F51: match header name case-insensitively, assert single value case-sensitively.
        let raw_headers = seen[0].split("\r\n\r\n").next().unwrap_or("");
        let ua_values: Vec<&str> = raw_headers
            .lines()
            .filter_map(|l| l.split_once(':'))
            .filter(|(k, _)| k.eq_ignore_ascii_case("user-agent"))
            .map(|(_, v)| v.trim())
            .collect();
        assert_eq!(
            ua_values,
            vec!["Alertmanager/"],
            "expected single exact User-Agent: Alertmanager/ header, got:\n{raw_headers}"
        );
    }

    #[tokio::test]
    async fn jira_does_not_force_alertmanager_user_agent() {
        // F43: Go notify/jira/jira.go sets Content-Type and Accept-Language: en,
        // NOT notify.UserAgentHeader.
        let (addr, seen) = spawn_http_mock(false, |_| {
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 13\r\n\r\n{\"issues\":[]}"
                .to_string()
        })
        .await;
        let cfg = JiraConfig {
            api_url: Some(crate::config::Url::parse(&format!("http://{addr}/rest/api/2")).unwrap()),
            project: "OPS".into(),
            issue_type: "Bug".into(),
            summary: crate::config::JiraFieldConfig {
                template: "{{ .CommonLabels.alertname }}".into(),
                enable_update: None,
            },
            ..Default::default()
        };
        Jira::new(cfg)
            .notify(&templating_ctx(), &[alert("A")])
            .await
            .unwrap();
        {
            let seen = seen.lock().unwrap();
            assert_eq!(
                seen.len(),
                3,
                "expected Jira search, legacy-label search and create requests"
            );
            for raw in seen.iter() {
                let headers = raw.split("\r\n\r\n").next().unwrap_or("");
                let ua_values: Vec<&str> = headers
                    .lines()
                    .filter_map(|l| l.split_once(':'))
                    .filter(|(k, _)| k.eq_ignore_ascii_case("user-agent"))
                    .map(|(_, v)| v.trim())
                    .collect();
                assert!(
                    !ua_values.contains(&"Alertmanager/"),
                    "Jira must not send Alertmanager/ User-Agent:\n{headers}"
                );
                assert!(
                    headers.lines().any(|l| {
                        l.split_once(':').is_some_and(|(k, v)| {
                            k.eq_ignore_ascii_case("accept-language") && v.trim() == "en"
                        })
                    }),
                    "Jira must send Accept-Language: en:\n{headers}"
                );
            }
        }

        // F50: Jira search returning an existing issue must PUT /issue/<key> with
        // Accept-Language: en and NO Alertmanager/ User-Agent.
        let (put_addr, put_seen) = spawn_http_mock(false, |raw| {
            if raw.starts_with("POST ") {
                let body = r#"{"issues":[{"key":"OPS-42"}]}"#;
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
            } else {
                http_ok()
            }
        })
        .await;
        let put_cfg = JiraConfig {
            api_url: Some(
                crate::config::Url::parse(&format!("http://{put_addr}/rest/api/2")).unwrap(),
            ),
            project: "OPS".into(),
            issue_type: "Bug".into(),
            summary: crate::config::JiraFieldConfig {
                template: "{{ .CommonLabels.alertname }}".into(),
                enable_update: None,
            },
            ..Default::default()
        };
        Jira::new(put_cfg)
            .notify(&templating_ctx(), &[alert("A")])
            .await
            .unwrap();
        let put_seen = put_seen.lock().unwrap();
        assert_eq!(put_seen.len(), 2, "expected Jira search + PUT update");
        assert!(put_seen[1].starts_with("PUT /rest/api/2/issue/OPS-42 "));
        let put_headers = put_seen[1].split("\r\n\r\n").next().unwrap_or("");
        assert!(!put_headers.lines().any(|l| {
            l.split_once(':').is_some_and(|(k, v)| {
                k.eq_ignore_ascii_case("user-agent") && v.trim() == "Alertmanager/"
            })
        }));
        assert!(put_headers.lines().any(|l| {
            l.split_once(':')
                .is_some_and(|(k, v)| k.eq_ignore_ascii_case("accept-language") && v.trim() == "en")
        }));
    }

    #[tokio::test]
    async fn telegram_omits_alertmanager_user_agent_and_incidentio_sets_it() {
        // F48/F49: Telegram uses telebot.v3, NOT notify.PostJSON.
        let (tg_addr, tg_seen) = spawn_http_mock(false, |_| telegram_ok()).await;
        let tg_cfg = TelegramConfig {
            api_url: Some(crate::config::Url::parse(&format!("http://{tg_addr}")).unwrap()),
            bot_token: crate::config::Secret::from("tok"),
            chat_id: 12345,
            message: "hi".into(),
            ..Default::default()
        };
        Telegram::new(tg_cfg)
            .notify(&templating_ctx(), &[alert("A")])
            .await
            .unwrap();
        {
            let tg_seen = tg_seen.lock().unwrap();
            assert_eq!(tg_seen.len(), 1);
            let tg_headers = tg_seen[0].split("\r\n\r\n").next().unwrap_or("");
            assert!(
                !tg_headers.lines().any(|l| {
                    l.split_once(':').is_some_and(|(k, v)| {
                        k.eq_ignore_ascii_case("user-agent") && v.trim() == "Alertmanager/"
                    })
                }),
                "Telegram must not send Alertmanager/ User-Agent:\n{tg_headers}"
            );
        }

        // F50: Incident.io calls PostJSON and must send exact User-Agent: Alertmanager/.
        let (inc_addr, inc_seen) = spawn_http_mock(false, |_| http_ok()).await;
        let inc_cfg = IncidentioConfig {
            url: Some(crate::config::Url::parse(&format!("http://{inc_addr}/alert")).unwrap()),
            alert_source_token: crate::config::Secret::from("sec"),
            ..Default::default()
        };
        Incidentio::new(inc_cfg)
            .notify(&templating_ctx(), &[alert("A")])
            .await
            .unwrap();
        let inc_seen = inc_seen.lock().unwrap();
        assert_eq!(inc_seen.len(), 1);
        let inc_headers = inc_seen[0].split("\r\n\r\n").next().unwrap_or("");
        let ua_vals: Vec<&str> = inc_headers
            .lines()
            .filter_map(|l| l.split_once(':'))
            .filter(|(k, _)| k.eq_ignore_ascii_case("user-agent"))
            .map(|(_, v)| v.trim())
            .collect();
        assert_eq!(
            ua_vals,
            vec!["Alertmanager/"],
            "Incident.io must send exact User-Agent: Alertmanager/\n{inc_headers}"
        );
    }

    #[tokio::test]
    async fn webhook_custom_payload_template_error_fails_notification() {
        for payload in [
            json!({"a": "{{ .Receiver"}),
            json!({"{{ .Receiver": "a"}),
            json!({"nested": [{"a": "{{ if }}"}]}),
        ] {
            let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
            let err = payload_webhook(addr, payload.clone(), 0)
                .notify(&templating_ctx(), &[alert("A")])
                .await
                .unwrap_err();
            assert!(
                matches!(&err, NotifyError::Failed(m) if m.contains("failed to render custom payload")),
                "{payload}: {err:?}"
            );
            assert!(!err.recoverable());
            assert!(seen.lock().unwrap().is_empty(), "{payload}");
        }
    }

    const TEST_RSA_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDWVeGwWtGLDHqF\nTx6c1j6UiYKttLWLdpoyayPIL8+c01b3sU+FJLHg8ojWBZ6T9iAtPL++rUO0jzTE\nOEHujKyjrsrSddLygOUyQZpUKhvg4uSh7TIk4fDstKtY6IovGsH1fVD2zaaNayCg\nIXWfr7fZtQVe2LmXzkZ5tkyP0xMqEbgAphZWoYZYR4msu+CnDZ6MN6SN58M6u+kC\nNYnM5n9gs0mFT+OgURXbzuY81V4j8YcEj3E8A0yjJB+w8EUY6rpY2DiWjALTasN8\n3bSLmlrwJvwOXZTx2aSI5CRaxmEt9MsbHhSObumS5Tmo1PGajAmXznq91Rc0SyU+\nG6gItqZpAgMBAAECggEAAmOZrOgOPuEIOpUrr67ZqrkvqjUB8wiC5n34O6KAy2w1\no3QoAUFr9Chv6wbMAjUznZ14O61dvFT+TxObdIe/4uEvZJIopEhYhatih36iqeqN\nhtqIfQ3BrDnFUSviYm0HbW+Up/OZ4CiqB+7nizyfrX8NjMWYp/8GHRQxnUbKh2T+\n8KlJwaahn6LOCPZyN5poNZfwqBI5EIPtJxc4RBP2BqMCtaavO3Cx6ibsiagy/KKl\n7tjlXK6WavU8ytOQaoqF7pTQVoRHCyfswDx1NXurg7rN/YgCsZ0KvkEooHxgd1N3\n8yLqCMVbQUeNkz6LiMrAoSxjpHQlstFRuaGSTQsUQQKBgQDzxo+Z6cGlCub1bHoJ\nrn54VhuGOjAU1HnNhC5K1HZMNF70IbOeePV0BSe0q5qBXg2Q6tLwI6snpEST+ILH\nwdGE+243RW9PlRb+Wr0sfD1CKJ8Fx2kvA07v4L+TI6R2cN4xb/pMpT+TYKOeMaZg\n0On1cbOdBeBfK8Ig1hSVgT9DOQKBgQDhFWLpb13xrfMuLYPV5v5OVkxkaXzCSpOG\n5c3/nF3wusXBnrKQdKgUfNIOfpLGDVV7RW06+pL7+kNVusGC6RR8pNGXBCYkHCuA\nY8MoO+mgQvN4sz3pp9g0SkIL0gcf72ZnsX7WNtjEie9NvODYKQdif8/veJlf6KN1\n98gEHuaMsQKBgQC8IDASB2N5isBSBjTn49GV7F2xaJZSfObCw482EGB6zq+4l4mW\ncqJ5tsC9nPDPhVXS0GWZDO242fxSdSX4IosepSqZXOxZ7iSghkYXXomn1NFkFFAI\nB/WTCU7OrmLtRI00ecYgACbgBWQ/YPGVJaRn1idWtoJA7/QQgyW/es7ngQKBgGC+\nuYIOjTmZBAJgK99f5wSy0SkDsk0sktaTpgRtKG+VR/TeCnBOxAPyVrNGMj4QcyKG\nB9om49CMlC6gFBb5qgWdLj0T2nUA6q3Hs5VykwuAW3gQytbIfwSSumqsPsW6N7Dw\nOM1IS8nGY+Zs/dPLZtIuj6illH8F1mSZOQ6UXZIxAoGBAKAAjxZcJFKaGreoEu4l\nzU+zv3MEOG/Sciy92ZJZ06erhGZ9y8QyEx1yQVNJudVZo7pS6xKzVjQBqDaEpLNj\nn3mqFhbRQyFNvF0aOxmBswcN7Wg+b5psa/70dlmXz+zjfbx+MS9AgkVmpR7t+NVB\n08V6Go1dFHmzDpj6pRns2bJa\n-----END PRIVATE KEY-----";

    #[tokio::test]
    async fn http_config_oauth2_jwt_bearer_grant_signs_an_assertion() {
        use base64::Engine as _;
        let (token_addr, token_seen) = spawn_http_mock(false, |_| token_reply(3600)).await;
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg = http_cfg(&format!(
            "oauth2:\n  client_id: sub-id\n  iss: issuer\n  grant_type: urn:ietf:params:oauth:grant-type:jwt-bearer\n  client_certificate_key_id: kid-1\n  client_certificate_key: |\n{}  token_url: http://{token_addr}/token\n  scopes: [a, b]\n  signature_algorithm: RS384\n  claims:\n    extra: claim\n",
            TEST_RSA_KEY
                .lines()
                .map(|l| format!("    {l}\n"))
                .collect::<String>()
        ));
        send_to(addr, cfg).await.unwrap();
        let token_seen = token_seen.lock().unwrap();
        assert_eq!(token_seen.len(), 1);
        assert!(header_values(&token_seen[0], "authorization").is_empty());
        let form: BTreeMap<String, String> =
            url::form_urlencoded::parse(request_body(&token_seen[0]).as_bytes())
                .into_owned()
                .collect();
        assert_eq!(
            form["grant_type"],
            "urn:ietf:params:oauth:grant-type:jwt-bearer"
        );
        assert_eq!(form["scope"], "a b");
        let parts: Vec<&str> = form["assertion"].split('.').collect();
        assert_eq!(parts.len(), 3);
        let decode = |s: &str| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(s)
                .unwrap()
        };
        let header: Value = serde_json::from_slice(&decode(parts[0])).unwrap();
        assert_eq!(
            header,
            json!({"alg": "RS384", "typ": "JWT", "kid": "kid-1"})
        );
        let claims: Value = serde_json::from_slice(&decode(parts[1])).unwrap();
        assert_eq!(claims["iss"], "issuer");
        assert_eq!(claims["sub"], "sub-id");
        assert_eq!(claims["aud"], format!("http://{token_addr}/token"));
        assert_eq!(claims["scope"], "a b");
        assert_eq!(claims["extra"], "claim");
        assert!(claims["exp"].as_i64().unwrap() > claims["iat"].as_i64().unwrap());

        use rustls::pki_types::{pem::PemObject as _, PrivateKeyDer};
        let der = PrivateKeyDer::from_pem_slice(TEST_RSA_KEY.as_bytes()).unwrap();
        let PrivateKeyDer::Pkcs8(pkcs8) = der else {
            panic!("pkcs8")
        };
        let pair = ring::signature::RsaKeyPair::from_pkcs8(pkcs8.secret_pkcs8_der()).unwrap();
        let public = ring::signature::UnparsedPublicKey::new(
            &ring::signature::RSA_PKCS1_2048_8192_SHA384,
            pair.public().as_ref().to_vec(),
        );
        public
            .verify(
                format!("{}.{}", parts[0], parts[1]).as_bytes(),
                &decode(parts[2]),
            )
            .unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(header_values(&seen[0], "authorization"), ["Bearer tok"]);
    }

    #[tokio::test]
    async fn http_config_oauth2_accepts_form_encoded_token_responses() {
        let (token_addr, _) = spawn_http_mock(false, |_| {
            http_reply(
                "200 OK",
                "Content-Type: application/x-www-form-urlencoded\r\n",
                "access_token=formtok&token_type=bearer&expires_in=3600",
            )
        })
        .await;
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        send_to(addr, oauth2_cfg(token_addr)).await.unwrap();
        assert_eq!(
            header_values(&seen.lock().unwrap()[0], "authorization"),
            ["Bearer formtok"]
        );
    }

    #[tokio::test]
    async fn http_config_oauth2_rereads_a_rotated_client_secret_before_using_the_cached_token() {
        let dir = tempfile::tempdir().unwrap();
        let secret = dir.path().join("secret");
        std::fs::write(&secret, "first\n").unwrap();
        let (token_addr, token_seen) = spawn_http_mock(false, |_| token_reply(3600)).await;
        let (addr, _seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg = http_cfg(&format!(
            "oauth2:\n  client_id: id\n  client_secret_file: {}\n  token_url: http://{token_addr}/token\n",
            secret.display()
        ));
        let receiver = webhook_receiver(&format!("http://{addr}/"), Some(cfg));
        let integrations = build_integrations_with_firewall(&receiver, None).unwrap();
        let ctx = NotifyContext::new("group", "r");
        integrations[0].notify(&ctx, &[alert("A")]).await.unwrap();
        integrations[0].notify(&ctx, &[alert("A")]).await.unwrap();
        assert_eq!(token_seen.lock().unwrap().len(), 1);

        std::fs::write(&secret, "second\n").unwrap();
        integrations[0].notify(&ctx, &[alert("A")]).await.unwrap();
        let token_seen = token_seen.lock().unwrap();
        assert_eq!(
            token_seen.len(),
            2,
            "rotated secret must invalidate the cached token"
        );
        assert_ne!(
            header_values(&token_seen[0], "authorization"),
            header_values(&token_seen[1], "authorization")
        );
    }

    #[tokio::test]
    async fn http_config_oauth2_token_response_is_bounded() {
        let (token_addr, _) = spawn_http_mock(false, |_| {
            let body = format!("{{\"access_token\":\"{}\"}}", "a".repeat(3 << 20));
            http_reply("200 OK", "Content-Type: application/json\r\n", &body)
        })
        .await;
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let err = send_to(addr, oauth2_cfg(token_addr)).await.unwrap_err();
        assert!(
            err.to_string().len() < (1 << 20) + 1024,
            "{}",
            err.to_string().len()
        );
        assert!(seen.lock().unwrap().is_empty());

        let (token_addr, _) = spawn_http_mock(false, |_| {
            http_reply("500 Internal Server Error", "", &"x".repeat(3 << 20))
        })
        .await;
        let err = send_to(addr, oauth2_cfg(token_addr)).await.unwrap_err();
        assert!(
            err.to_string().len() < (1 << 20) + 1024,
            "{}",
            err.to_string().len()
        );
    }

    #[tokio::test]
    async fn webhook_custom_payload_resolves_yaml_v2_scalars() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let payload = json!({"a": "yes", "b": "On", "c": "off", "d": "n", "e": "0o17", "f": "1_000", "g": "no way"});
        payload_webhook(addr, payload, 0)
            .notify(&templating_ctx(), &[alert("A")])
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        let body: Value = serde_json::from_str(request_body(&seen[0])).unwrap();
        assert_eq!(
            body,
            json!({"a": true, "b": true, "c": false, "d": false, "e": 15, "f": 1000, "g": "no way"})
        );
    }

    #[test]
    fn smtp_tls_config_honors_or_rejects_every_setting() {
        let tls = |yaml: &str| -> crate::config::TlsConfig { serde_yaml::from_str(yaml).unwrap() };
        assert!(transport::smtp_client_config(&tls("min_version: TLS13\n")).is_ok());
        assert!(
            transport::smtp_client_config(&tls("min_version: TLS13\nmax_version: TLS12\n"))
                .is_err()
        );
        assert!(transport::smtp_client_config(&tls("max_version: TLS11\n")).is_err());
        assert!(transport::smtp_client_config(&tls("ca_ref: x\n")).is_err());
        let inline_ca = std::fs::read_to_string(testdata("tls-ca-chain.pem")).unwrap();
        let yaml = format!(
            "ca: |\n{}",
            inline_ca
                .lines()
                .map(|l| format!("  {l}\n"))
                .collect::<String>()
        );
        assert!(transport::smtp_client_config(&tls(&yaml)).is_ok());
        assert!(transport::smtp_client_config(&tls("ca: not a pem\n")).is_err());
    }

    #[tokio::test]
    async fn smtp_tls_config_enforces_the_minimum_version() {
        let (addr, _observed) =
            spawn_tls_observer(Vec::new(), Some(vec![&rustls::version::TLS12])).await;
        for (yaml, ok) in [
            ("insecure_skip_verify: true\nmin_version: TLS13\n", false),
            ("insecure_skip_verify: true\nmin_version: TLS12\n", true),
        ] {
            let cfg = transport::smtp_client_config(&serde_yaml::from_str(yaml).unwrap()).unwrap();
            let connector = tokio_rustls::TlsConnector::from(Arc::new(cfg));
            let stream = TcpStream::connect(addr).await.unwrap();
            let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
            assert_eq!(connector.connect(name, stream).await.is_ok(), ok, "{yaml}");
        }
    }

    #[test]
    fn deep_copy_with_template_matches_go_semantics() {
        let mut identity = |text: &str| Ok::<_, String>(text.to_string());
        let value = json!({
            "yaml_map": "{\"a\": \"b\"}",
            "int": "42",
            "plain": "hello",
            "blank": "  ",
            "non_string_keys": "1: a",
            "list": ["true", "x"],
            "literal": 1.5
        });
        assert_eq!(
            deep_copy_with_template(&value, &mut identity).unwrap(),
            json!({
                "yaml_map": {"a": "b"},
                "int": 42,
                "plain": "hello",
                "blank": null,
                "non_string_keys": {},
                "list": [true, "x"],
                "literal": 1.5
            })
        );
        let mut failing = |text: &str| {
            if text == "boom" {
                Err("template error".to_string())
            } else {
                Ok(text.to_string())
            }
        };
        assert_eq!(
            deep_copy_with_template(&json!({"k": ["ok", {"boom": "x"}]}), &mut failing),
            Err("template error".to_string())
        );
    }

    // ---- Receiver parity regressions against Go Alertmanager v0.32 ----

    fn real_ctx(group_key: &str) -> NotifyContext {
        let mut ctx = NotifyContext::new(group_key, "r");
        ctx.renderer = Arc::new(AlertmanagerTemplate::new(
            crate::template::Template::new("tenant").unwrap(),
        ));
        ctx
    }
    fn resolved_alert(name: &str) -> Alert {
        let mut a = alert(name);
        a.starts_at = Utc::now() - chrono::Duration::hours(2);
        a.ends_at = Utc::now() - chrono::Duration::hours(1);
        a
    }
    fn request_line(request: &str) -> &str {
        request.lines().next().unwrap_or_default()
    }
    fn json_body(request: &str) -> Value {
        serde_json::from_str(request_body(request)).unwrap()
    }
    fn query_param(request: &str, key: &str) -> Option<String> {
        let target = request_line(request).split(' ').nth(1)?;
        url::Url::parse(&format!("http://x{target}"))
            .ok()?
            .query_pairs()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.into_owned())
    }

    #[tokio::test]
    async fn opsgenie_sends_genie_key_on_every_request_and_keeps_tag_whitespace() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg: OpsGenieConfig = serde_yaml::from_str(&format!(
            "api_key: OGKEY\napi_url: http://{addr}/\nupdate_alerts: true\nmessage: m\ndescription: d\nsource: s\ntags: 't1,t2, t3 ,x'\npriority: P3\n"
        ))
        .unwrap();
        OpsGenie::new(cfg)
            .notify(&NotifyContext::new("group", "r"), &[alert("A")])
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        let alias = group_key_sha256("group");
        assert_eq!(seen.len(), 3);
        assert!(request_line(&seen[0]).starts_with("POST /v2/alerts HTTP"));
        assert!(request_line(&seen[1]).starts_with(&format!(
            "PUT /v2/alerts/{alias}/message?identifierType=alias HTTP"
        )));
        assert!(request_line(&seen[2]).starts_with(&format!(
            "PUT /v2/alerts/{alias}/description?identifierType=alias HTTP"
        )));
        for request in seen.iter() {
            assert_eq!(header_values(request, "authorization"), ["GenieKey OGKEY"]);
            assert_eq!(header_values(request, "content-type"), ["application/json"]);
            assert_eq!(header_values(request, "user-agent"), [USER_AGENT_HEADER]);
        }
        let create = json_body(&seen[0]);
        assert_eq!(create["tags"], json!(["t1", "t2", " t3 ", "x"]));
        assert_eq!(create["priority"], "P3");
        assert_eq!(create["alias"], alias);
        assert_eq!(json_body(&seen[1]), json!({"message": "m"}));
        assert_eq!(json_body(&seen[2]), json!({"description": "d"}));
    }

    #[tokio::test]
    async fn opsgenie_close_request_is_authenticated_and_uses_alias_identifier() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg: OpsGenieConfig = serde_yaml::from_str(&format!(
            "api_key: OGKEY\napi_url: http://{addr}/\nsource: s\nupdate_alerts: true\n"
        ))
        .unwrap();
        OpsGenie::new(cfg)
            .notify(&NotifyContext::new("group", "r"), &[resolved_alert("A")])
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(request_line(&seen[0]).starts_with(&format!(
            "POST /v2/alerts/{}/close?identifierType=alias HTTP",
            group_key_sha256("group")
        )));
        assert_eq!(header_values(&seen[0], "authorization"), ["GenieKey OGKEY"]);
        assert_eq!(json_body(&seen[0]), json!({"source": "s"}));
    }

    #[tokio::test]
    async fn opsgenie_templates_priority_responders_and_aborts_on_template_errors() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg: OpsGenieConfig = serde_yaml::from_str(&format!(
            "api_key: K\napi_url: http://{addr}/\nmessage: m\ndescription: d\nsource: s\npriority: '{{{{ if eq .CommonLabels.severity \"critical\" }}}}P1{{{{ else }}}}P3{{{{ end }}}}'\nresponders:\n- name: 'a, b'\n  type: teams\n- type: user\n"
        ))
        .unwrap();
        let mut a = alert("A");
        a.labels.insert("severity".into(), "warning".into());
        OpsGenie::new(cfg.clone())
            .notify(&real_ctx("group"), &[a])
            .await
            .unwrap();
        let body = json_body(&seen.lock().unwrap()[0]);
        assert_eq!(body["priority"], "P3");
        assert_eq!(
            body["responders"],
            json!([
                {"name": "a", "type": "team"},
                {"name": " b", "type": "team"},
                {"type": "user"}
            ])
        );

        let mut bad = cfg;
        bad.message = "{{ .Alerts.Nope }}".into();
        let err = OpsGenie::new(bad)
            .notify(&real_ctx("group"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(!err.recoverable(), "{err}");
        assert!(err.to_string().contains("templating error"), "{err}");
        assert_eq!(seen.lock().unwrap().len(), 1, "nothing may be sent");
    }

    #[tokio::test]
    async fn pagerduty_v2_body_has_no_v1_fields_no_timestamp_and_defaults_severity_to_error() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg: PagerdutyConfig = serde_yaml::from_str(&format!(
            "routing_key: RK\nurl: http://{addr}/v2/enqueue\ndescription: desc\nsource: src\nclient: c\nclient_url: cu\nclass: cl\ndetails:\n  state: '{{{{ .Status }}}}'\nimages:\n- src: ''\n- src: http://img\n  alt: a\nlinks:\n- href: http://l\n  text: t\n"
        ))
        .unwrap();
        let pd = PagerDuty::new(cfg);
        pd.notify(&real_ctx("group"), &[alert("A")]).await.unwrap();
        pd.notify(&real_ctx("group"), &[resolved_alert("A")])
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        let dedup = group_key_sha256("group");
        assert_eq!(
            json_body(&seen[0]),
            json!({
                "routing_key": "RK",
                "dedup_key": dedup,
                "event_action": "trigger",
                "payload": {
                    "summary": "desc",
                    "source": "src",
                    "severity": "error",
                    "class": "cl",
                    "custom_details": {"state": "firing"}
                },
                "client": "c",
                "client_url": "cu",
                "images": [{"src": "http://img", "alt": "a", "href": ""}],
                "links": [{"href": "http://l", "text": "t"}]
            })
        );
        let resolved = json_body(&seen[1]);
        assert_eq!(resolved["event_action"], "resolve");
        assert_eq!(resolved["payload"]["severity"], "error");
        assert!(resolved["payload"].get("timestamp").is_none());
    }

    #[tokio::test]
    async fn pagerduty_v1_uses_trigger_event_type_and_ignores_v2_fields() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg: PagerdutyConfig = serde_yaml::from_str(
            "service_key: SK\nurl: http://ignored.invalid/\ndescription: desc\nclient: c\nclient_url: cu\nseverity: critical\ndetails:\n  k: v\n",
        )
        .unwrap();
        let mut pd = PagerDuty::new(cfg);
        assert_eq!(
            pd.api_v1,
            "https://events.pagerduty.com/generic/2010-04-15/create_event.json"
        );
        pd.api_v1 = format!("http://{addr}/v1");
        pd.notify(&NotifyContext::new("group", "r"), &[alert("A")])
            .await
            .unwrap();
        pd.notify(&NotifyContext::new("group", "r"), &[resolved_alert("A")])
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(
            json_body(&seen[0]),
            json!({
                "service_key": "SK",
                "incident_key": group_key_sha256("group"),
                "event_type": "trigger",
                "description": "desc",
                "event_action": "",
                "payload": null,
                "client": "c",
                "client_url": "cu",
                "details": {"k": "v"}
            })
        );
        let resolve = json_body(&seen[1]);
        assert_eq!(resolve["event_type"], "resolve");
        assert!(resolve.get("client").is_none() && resolve.get("client_url").is_none());
        assert!(resolve.get("dedup_key").is_none());
    }

    async fn retry_outcome(kind: &str, status: u16) -> NotifyError {
        let (addr, _seen) = spawn_http_mock(false, move |_| {
            http_reply(&format!("{status} Status"), "", "{}")
        })
        .await;
        let ctx = NotifyContext::new("group", "r");
        let alerts = [alert("A")];
        let result: Result<bool> = match kind {
            "webhook" => {
                Webhook::new(WebhookConfig {
                    url: crate::config::SecretTemplateUrl(format!("http://{addr}/")),
                    ..Default::default()
                })
                .notify(&ctx, &alerts)
                .await
            }
            "opsgenie" => {
                let cfg: OpsGenieConfig = serde_yaml::from_str(&format!(
                    "api_key: K\napi_url: http://{addr}/\nmessage: m\n"
                ))
                .unwrap();
                OpsGenie::new(cfg).notify(&ctx, &alerts).await
            }
            "pagerduty-v2" => {
                let cfg: PagerdutyConfig =
                    serde_yaml::from_str(&format!("routing_key: K\nurl: http://{addr}/\n"))
                        .unwrap();
                PagerDuty::new(cfg).notify(&ctx, &alerts).await
            }
            "pagerduty-v1" => {
                let cfg: PagerdutyConfig = serde_yaml::from_str("service_key: K\n").unwrap();
                let mut pd = PagerDuty::new(cfg);
                pd.api_v1 = format!("http://{addr}/");
                pd.notify(&ctx, &alerts).await
            }
            "telegram" => {
                let cfg: TelegramConfig = serde_yaml::from_str(&format!(
                    "api_url: http://{addr}\nbot_token: t\nchat_id: 1\nmessage: m\n"
                ))
                .unwrap();
                Telegram::new(cfg).notify(&ctx, &alerts).await
            }
            "discord" => {
                let cfg: DiscordConfig =
                    serde_yaml::from_str(&format!("webhook_url: http://{addr}/\nmessage: m\n"))
                        .unwrap();
                Discord::new(cfg).notify(&ctx, &alerts).await
            }
            "victorops" => {
                let cfg: VictorOpsConfig = serde_yaml::from_str(&format!(
                    "api_url: http://{addr}/\napi_key: k\nrouting_key: r\n"
                ))
                .unwrap();
                VictorOps::new(cfg).notify(&ctx, &alerts).await
            }
            "webex" => {
                let cfg: WebexConfig = serde_yaml::from_str(&format!(
                    "api_url: http://{addr}/\nroom_id: r\nmessage: m\n"
                ))
                .unwrap();
                Webex::new(cfg).notify(&ctx, &alerts).await
            }
            other => unreachable!("{other}"),
        };
        result.unwrap_err()
    }

    #[tokio::test]
    async fn retry_matrix_matches_go_retriers() {
        let cases: &[(&str, u16, bool)] = &[
            ("webhook", 429, false),
            ("webhook", 500, true),
            ("webhook", 400, false),
            ("discord", 429, false),
            ("victorops", 429, false),
            ("webex", 429, false),
            ("opsgenie", 429, true),
            ("opsgenie", 503, true),
            ("opsgenie", 400, false),
            ("pagerduty-v2", 429, true),
            ("pagerduty-v2", 403, false),
            ("pagerduty-v1", 403, true),
            ("pagerduty-v1", 429, false),
            ("pagerduty-v1", 500, true),
            ("telegram", 400, true),
            ("telegram", 401, true),
            ("telegram", 404, true),
            ("telegram", 429, true),
            ("telegram", 500, true),
        ];
        for (kind, status, expected) in cases {
            let err = retry_outcome(kind, *status).await;
            assert_eq!(err.recoverable(), *expected, "{kind} {status}: {err}");
        }
    }

    #[tokio::test]
    async fn failure_reason_marker_is_kept_only_where_go_wraps_the_error() {
        // Go wraps webhook/opsgenie/pagerduty-v2 errors with a failure reason;
        // Telegram and PagerDuty v1 stay on the default "other" reason.
        let wrapped = retry_outcome("opsgenie", 429).await.to_string();
        assert!(wrapped.contains("status 429"), "{wrapped}");
        for kind in ["telegram", "pagerduty-v1"] {
            let unwrapped = retry_outcome(kind, 500).await.to_string();
            assert!(!unwrapped.contains("status 500"), "{kind}: {unwrapped}");
        }
    }

    #[tokio::test]
    async fn telegram_html_mode_escapes_interpolations_and_sends_string_parameters() {
        let (addr, seen) = spawn_http_mock(false, |_| telegram_ok()).await;
        let cfg: TelegramConfig = serde_yaml::from_str(&format!(
            "api_url: http://{addr}\nbot_token: tok\nchat_id: 5\nparse_mode: HTML\nmessage: '{{{{ .CommonLabels.x }}}}'\ndisable_notifications: true\nmessage_thread_id: 7\n"
        ))
        .unwrap();
        let mut a = alert("A");
        a.labels.insert("x".into(), "<b> & \"q\" it's".into());
        Telegram::new(cfg)
            .notify(&real_ctx("group"), &[a])
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        assert!(request_line(&seen[0]).starts_with("POST /bottok/sendMessage HTTP"));
        assert_eq!(
            json_body(&seen[0]),
            json!({
                "chat_id": "5",
                "text": "&lt;b&gt; &amp; &#34;q&#34; it&#39;s",
                "parse_mode": "HTML",
                "disable_web_page_preview": "true",
                "disable_notification": "true",
                "message_thread_id": "7"
            })
        );
    }

    #[tokio::test]
    async fn telegram_markdown_mode_does_not_escape_and_omits_unset_options() {
        let (addr, seen) = spawn_http_mock(false, |_| telegram_ok()).await;
        let cfg: TelegramConfig = serde_yaml::from_str(&format!(
            "api_url: http://{addr}\nbot_token: tok\nchat_id: 5\nparse_mode: ''\nmessage: '{{{{ .CommonLabels.x }}}}'\n"
        ))
        .unwrap();
        let mut a = alert("A");
        a.labels.insert("x".into(), "<b>".into());
        Telegram::new(cfg)
            .notify(&real_ctx("group"), &[a])
            .await
            .unwrap();
        assert_eq!(
            json_body(&seen.lock().unwrap()[0]),
            json!({"chat_id": "5", "text": "<b>", "disable_web_page_preview": "true"})
        );
    }

    #[tokio::test]
    async fn pushover_html_mode_escapes_interpolations_and_sorts_the_query() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg: PushoverConfig = serde_yaml::from_str(
            "token: t\nuser_key: u\nhtml: true\nmessage: '{{ .CommonLabels.x }}'\ntitle: ti\nurl: ''\n",
        )
        .unwrap();
        let mut po = Pushover::new(cfg);
        po.api_url = format!("http://{addr}/1/messages.json");
        let mut a = alert("A");
        a.labels.insert("x".into(), "<high> & \"hot\" it's".into());
        po.notify(&real_ctx("group"), &[a]).await.unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(
            query_param(&seen[0], "message").unwrap(),
            "&lt;high&gt; &amp; &#34;hot&#34; it&#39;s"
        );
        assert_eq!(query_param(&seen[0], "html").unwrap(), "1");
        let target = request_line(&seen[0]).split(' ').nth(1).unwrap();
        let keys: Vec<&str> = target
            .split_once('?')
            .unwrap()
            .1
            .split('&')
            .map(|kv| kv.split('=').next().unwrap())
            .collect();
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        assert_eq!(keys, sorted);
        assert_eq!(header_values(&seen[0], "content-type"), ["text/plain"]);
    }

    fn jira_config(addr: std::net::SocketAddr, extra: &str) -> JiraConfig {
        serde_yaml::from_str(&format!(
            "api_url: http://{addr}/rest/api/2/\nproject: WT\nissue_type: Bug\nsummary:\n  template: sum\ndescription:\n  template: desc\n{extra}"
        ))
        .unwrap()
    }

    #[tokio::test]
    async fn jira_creates_issue_with_hashed_group_label_clean_paths_and_templated_fields() {
        let (addr, seen) = spawn_http_mock(false, |req| {
            if request_line(req).contains("/search") {
                http_reply("200 OK", "", "{\"issues\":[]}")
            } else {
                http_reply("201 Created", "", "{}")
            }
        })
        .await;
        let cfg = jira_config(
            addr,
            "fields:\n  customfield_10001: '{{ .Status }}'\nlabels:\n- zzz\n- aaa\n",
        );
        Jira::new(cfg)
            .notify(&real_ctx("group-key"), &[alert("A")])
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        let hash = group_key_sha256("group-key");
        assert_eq!(seen.len(), 3);
        assert!(
            request_line(&seen[0]).starts_with("POST /rest/api/2/search HTTP"),
            "{}",
            request_line(&seen[0])
        );
        assert!(
            request_line(&seen[1]).starts_with("POST /rest/api/2/search HTTP"),
            "{}",
            request_line(&seen[1])
        );
        assert_eq!(
            json_body(&seen[1])["jql"],
            "statusCategory != Done and project=\"WT\" and labels=\"ALERT{group-key}\" order by status ASC,resolutiondate DESC"
        );
        assert!(
            request_line(&seen[2]).starts_with("POST /rest/api/2/issue HTTP"),
            "{}",
            request_line(&seen[2])
        );
        assert_eq!(
            json_body(&seen[0]),
            json!({
                "fields": ["status"],
                "jql": format!("statusCategory != Done and project=\"WT\" and labels=\"ALERT{{{hash}}}\" order by status ASC,resolutiondate DESC"),
                "maxResults": 2
            })
        );
        let issue = json_body(&seen[2]);
        assert_eq!(
            issue["fields"]["labels"],
            json!([format!("ALERT{{{hash}}}"), "aaa", "zzz"])
        );
        assert_eq!(issue["fields"]["customfield_10001"], "firing");
        assert_eq!(issue["fields"]["project"], json!({"key": "WT"}));
        assert_eq!(issue["fields"]["summary"], "sum");
        assert_eq!(header_values(&seen[0], "accept-language"), ["en"]);
    }

    #[tokio::test]
    async fn jira_jql_keeps_resolution_and_reopen_clauses() {
        let (addr, seen) =
            spawn_http_mock(false, |_| http_reply("200 OK", "", "{\"issues\":[]}")).await;
        let cfg = jira_config(
            addr,
            "wont_fix_resolution: \"Won't Fix\"\nreopen_transition: Reopen\nreopen_duration: 1h\n",
        );
        Jira::new(cfg)
            .notify(&NotifyContext::new("g", "r"), &[alert("A")])
            .await
            .unwrap();
        let jql = json_body(&seen.lock().unwrap()[0])["jql"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(
            jql.starts_with("(resolution is EMPTY or resolution != \"Won't Fix\") and (resolutiondate is EMPTY OR resolutiondate >= -60m) and project=\"WT\""),
            "{jql}"
        );
    }

    #[tokio::test]
    async fn jira_resolves_existing_issue_through_the_named_transition() {
        let (addr, seen) = spawn_http_mock(false, |req| {
            let line = request_line(req);
            if line.starts_with("POST /rest/api/2/search") {
                http_reply(
                    "200 OK",
                    "",
                    "{\"issues\":[{\"key\":\"WT-1\",\"fields\":{\"status\":{\"statusCategory\":{\"key\":\"indeterminate\"}}}}]}",
                )
            } else if line.starts_with("GET /rest/api/2/issue/WT-1/transitions") {
                http_reply(
                    "200 OK",
                    "",
                    "{\"transitions\":[{\"id\":\"11\",\"name\":\"Start\"},{\"id\":\"31\",\"name\":\"Done\"}]}",
                )
            } else {
                http_reply("204 No Content", "", "")
            }
        })
        .await;
        let cfg = jira_config(addr, "resolve_transition: Done\n");
        Jira::new(cfg)
            .notify(&NotifyContext::new("g", "r"), &[resolved_alert("A")])
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        let lines: Vec<String> = seen
            .iter()
            .map(|r| request_line(r).split(" HTTP").next().unwrap().to_string())
            .collect();
        assert_eq!(
            lines,
            [
                "POST /rest/api/2/search",
                "PUT /rest/api/2/issue/WT-1",
                "GET /rest/api/2/issue/WT-1/transitions",
                "POST /rest/api/2/issue/WT-1/transitions"
            ]
        );
        assert_eq!(json_body(&seen[3]), json!({"transition": {"id": "31"}}));
    }

    #[tokio::test]
    async fn jira_does_not_create_issues_for_resolved_groups() {
        let (addr, seen) =
            spawn_http_mock(false, |_| http_reply("200 OK", "", "{\"issues\":[]}")).await;
        Jira::new(jira_config(addr, ""))
            .notify(&NotifyContext::new("g", "r"), &[resolved_alert("A")])
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2, "hashed and legacy label searches only");
        assert!(seen
            .iter()
            .all(|r| request_line(r).starts_with("POST /rest/api/2/search HTTP")));
    }

    #[tokio::test]
    async fn template_errors_abort_the_notification_instead_of_sending_blank_fields() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        for broken in [
            "{{ .Alerts.Nope }}",
            "{{ index .Alerts 5 }}",
            "{{ nosuchfunc }}",
            "{{ template \"does.not.exist\" . }}",
        ] {
            let cfg: DiscordConfig = serde_yaml::from_str(&format!(
                "webhook_url: http://{addr}/\nmessage: '{broken}'\n"
            ))
            .unwrap();
            let err = Discord::new(cfg)
                .notify(&real_ctx("group"), &[alert("A")])
                .await
                .unwrap_err();
            assert!(!err.recoverable(), "{broken}: {err}");
            assert!(
                err.to_string().contains("templating error"),
                "{broken}: {err}"
            );
        }
        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn slack_still_sends_after_a_template_error_with_every_later_field_blank() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg: SlackConfig = serde_yaml::from_str(&format!(
            "api_url: http://{addr}/\ntitle: ok\ntext: '{{{{ .Alerts.Nope }}}}'\nfallback: literal\ncolor: red\nchannel: '#c'\n"
        ))
        .unwrap();
        Slack::new(cfg)
            .notify(&real_ctx("group"), &[alert("A")])
            .await
            .unwrap();
        let body = json_body(&seen.lock().unwrap()[0]);
        assert_eq!(body["attachments"][0]["title"], "ok");
        assert_eq!(body["attachments"][0]["text"], "");
        assert_eq!(body["attachments"][0]["fallback"], "");
        assert_eq!(body["attachments"][0]["color"], "");
        assert_eq!(body["channel"], "");
    }

    #[tokio::test]
    async fn missing_map_keys_render_empty_without_blanking_the_template() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg: SlackConfig = serde_yaml::from_str(&format!(
            "api_url: http://{addr}/\ntitle: 't[{{{{ .CommonLabels.nonexist }}}}]'\ntext: '{{{{ with .CommonAnnotations.summary }}}}{{{{ . }}}}{{{{ else }}}}none{{{{ end }}}}'\n"
        ))
        .unwrap();
        Slack::new(cfg)
            .notify(&real_ctx("group"), &[alert("A")])
            .await
            .unwrap();
        let body = json_body(&seen.lock().unwrap()[0]);
        assert_eq!(body["attachments"][0]["title"], "t[]");
        assert_eq!(body["attachments"][0]["text"], "none");
    }

    #[tokio::test]
    async fn start_and_end_times_format_inside_notification_templates() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg: SlackConfig = serde_yaml::from_str(&format!(
            "api_url: http://{addr}/\ntitle: '{{{{ range .Alerts }}}}{{{{ .StartsAt.Format \"2006\" }}}}{{{{ end }}}}'\ntext: '{{{{ range .Alerts }}}}{{{{ .EndsAt.Format \"2006\" }}}}{{{{ end }}}}'\n"
        ))
        .unwrap();
        Slack::new(cfg)
            .notify(&real_ctx("group"), &[alert("A")])
            .await
            .unwrap();
        let body = json_body(&seen.lock().unwrap()[0]);
        let year = Utc::now().format("%Y").to_string();
        assert_eq!(body["attachments"][0]["title"], year.as_str());
        assert_eq!(body["attachments"][0]["text"], "0001");
    }

    struct SmtpMock {
        addr: std::net::SocketAddr,
        transcript: tokio::sync::oneshot::Receiver<String>,
    }

    const CRAM_CHALLENGE: &str = "<1896.697170952@postoffice.reston.mci.net>";

    async fn spawn_smtp_mock(extensions: &'static [&'static str]) -> SmtpMock {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, transcript) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (read, mut write) = socket.into_split();
            let mut read = BufReader::new(read);
            let mut log = String::new();
            write.write_all(b"220 localhost ESMTP\r\n").await.unwrap();
            let mut line = String::new();
            loop {
                line.clear();
                if read.read_line(&mut line).await.unwrap_or(0) == 0 {
                    break;
                }
                log.push_str(&line);
                let cmd = line.trim_end().to_string();
                if cmd.starts_with("EHLO") {
                    let mut reply = String::from("250-localhost\r\n");
                    for (i, ext) in extensions.iter().enumerate() {
                        let sep = if i + 1 == extensions.len() { ' ' } else { '-' };
                        reply.push_str(&format!("250{sep}{ext}\r\n"));
                    }
                    if extensions.is_empty() {
                        reply = "250 localhost\r\n".into();
                    }
                    write.write_all(reply.as_bytes()).await.unwrap();
                } else if cmd == "AUTH CRAM-MD5" {
                    use base64::Engine;
                    let challenge =
                        base64::engine::general_purpose::STANDARD.encode(CRAM_CHALLENGE);
                    write
                        .write_all(format!("334 {challenge}\r\n").as_bytes())
                        .await
                        .unwrap();
                    line.clear();
                    read.read_line(&mut line).await.unwrap();
                    log.push_str(&line);
                    write.write_all(b"235 ok\r\n").await.unwrap();
                } else if cmd == "AUTH LOGIN" {
                    write.write_all(b"334 VXNlcm5hbWU6\r\n").await.unwrap();
                    line.clear();
                    read.read_line(&mut line).await.unwrap();
                    log.push_str(&line);
                    write.write_all(b"334 UGFzc3dvcmQ6\r\n").await.unwrap();
                    line.clear();
                    read.read_line(&mut line).await.unwrap();
                    log.push_str(&line);
                    write.write_all(b"235 ok\r\n").await.unwrap();
                } else if cmd.starts_with("AUTH PLAIN") {
                    write.write_all(b"235 ok\r\n").await.unwrap();
                } else if cmd == "DATA" {
                    write.write_all(b"354 go\r\n").await.unwrap();
                    loop {
                        line.clear();
                        if read.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        log.push_str(&line);
                        if line == ".\r\n" {
                            break;
                        }
                    }
                    write.write_all(b"250 queued\r\n").await.unwrap();
                } else if cmd == "QUIT" {
                    write.write_all(b"221 bye\r\n").await.unwrap();
                    break;
                } else {
                    write.write_all(b"250 OK\r\n").await.unwrap();
                }
            }
            let _ = tx.send(log);
        });
        SmtpMock { addr, transcript }
    }

    fn smtp_email(addr: std::net::SocketAddr) -> EmailConfig {
        EmailConfig {
            to: "to@example.com".into(),
            from: "from@example.com".into(),
            smarthost: crate::config::HostPort {
                host: "127.0.0.1".into(),
                port: addr.port().to_string(),
            },
            require_tls: Some(false),
            ..Default::default()
        }
    }

    async fn send_email(
        config: EmailConfig,
        mock: SmtpMock,
        ctx: &NotifyContext,
    ) -> (Result<bool>, String) {
        let result = Email::new(config).notify(ctx, &[alert("A")]).await;
        let log = tokio::time::timeout(std::time::Duration::from_secs(5), mock.transcript)
            .await
            .ok()
            .and_then(|r| r.ok())
            .unwrap_or_default();
        (result, log)
    }

    #[tokio::test]
    async fn email_sends_multipart_alternative_with_date_message_id_and_one_ehlo() {
        use base64::Engine;
        let mock = spawn_smtp_mock(&["8BITMIME", "SMTPUTF8", "AUTH CRAM-MD5"]).await;
        let mut config = smtp_email(mock.addr);
        config.to = "Ops <ops@example.com>, \"Two, Esq\" <two@example.com>".into();
        config.auth_username = "user".into();
        config.auth_secret = crate::config::Secret("secret".into());
        config.text = "plain {{ .Status }}".into();
        config.headers = [("Subject".to_string(), "[{{ .Status }}] ü".to_string())].into();
        let (result, log) = send_email(config, mock, &real_ctx("group")).await;
        assert!(!result.unwrap());
        assert_eq!(log.matches("EHLO ").count(), 1, "{log}");
        assert!(
            log.contains("MAIL FROM:<from@example.com> BODY=8BITMIME SMTPUTF8\r\n"),
            "{log}"
        );
        assert!(log.contains("RCPT TO:<ops@example.com>\r\n"), "{log}");
        assert!(log.contains("RCPT TO:<two@example.com>\r\n"), "{log}");
        let mut mac = <hmac::Hmac<md5::Md5> as hmac::Mac>::new_from_slice(b"secret").unwrap();
        hmac::Mac::update(&mut mac, CRAM_CHALLENGE.as_bytes());
        let expected = base64::engine::general_purpose::STANDARD.encode(format!(
            "user {}",
            hex::encode(hmac::Mac::finalize(mac).into_bytes())
        ));
        assert!(log.contains(&format!("{expected}\r\n")), "{log}");
        assert!(
            log.contains("Subject: =?utf-8?q?[firing]_=C3=BC?=\r\n"),
            "{log}"
        );
        assert!(
            log.contains("To: Ops <ops@example.com>, \"Two, Esq\" <two@example.com>\r\n"),
            "{log}"
        );
        assert!(log.contains("\r\nMessage-Id: <"), "{log}");
        assert!(log.contains("\r\nDate: "), "{log}");
        assert!(log.contains("\r\nMIME-Version: 1.0\r\n\r\n"), "{log}");
        assert!(
            log.contains("\r\nContent-Type: multipart/alternative;  boundary="),
            "{log}"
        );
        let text_at = log
            .find("Content-Type: text/plain; charset=UTF-8")
            .expect("text part");
        let html_at = log
            .find("Content-Type: text/html; charset=UTF-8")
            .expect("html part");
        assert!(
            text_at < html_at,
            "html is the preferred alternative and goes last"
        );
        assert!(
            log.contains("Content-Transfer-Encoding: quoted-printable\r\n"),
            "{log}"
        );
        assert!(log.contains("plain firing"), "{log}");
        assert!(
            log[html_at..].contains("DOCTYPE html"),
            "default html template rendered"
        );
        assert!(log.contains("--\r\n.\r\n"), "{log}");
    }

    #[tokio::test]
    async fn email_header_values_are_q_encoded_so_line_breaks_cannot_inject_headers() {
        let mock = spawn_smtp_mock(&[]).await;
        let mut config = smtp_email(mock.addr);
        config.html = String::new();
        config.text = "t".into();
        config.headers = [(
            "X-Custom".to_string(),
            "x\r\nBcc: evil@example.com".to_string(),
        )]
        .into();
        let (result, log) = send_email(config, mock, &NotifyContext::new("group", "r")).await;
        result.unwrap();
        assert!(!log.contains("\r\nBcc:"), "{log}");
        assert!(
            log.contains("X-Custom: =?utf-8?q?x=0D=0ABcc:_evil@example.com?=\r\n"),
            "{log}"
        );
    }

    #[tokio::test]
    async fn email_authenticates_with_the_first_mechanism_we_can_build() {
        use base64::Engine;
        let b64 = base64::engine::general_purpose::STANDARD;
        let mock = spawn_smtp_mock(&["AUTH PLAIN LOGIN"]).await;
        let mut config = smtp_email(mock.addr);
        config.auth_username = "user".into();
        config.auth_password = crate::config::Secret("pw".into());
        config.auth_identity = "ident".into();
        let (result, log) = send_email(config, mock, &NotifyContext::new("group", "r")).await;
        result.unwrap();
        assert!(
            log.contains(&format!("AUTH PLAIN {}\r\n", b64.encode("ident\0user\0pw"))),
            "{log}"
        );

        let mock = spawn_smtp_mock(&["AUTH LOGIN"]).await;
        let mut config = smtp_email(mock.addr);
        config.auth_username = "user".into();
        config.auth_password = crate::config::Secret("pw".into());
        let (result, log) = send_email(config, mock, &NotifyContext::new("group", "r")).await;
        result.unwrap();
        assert!(log.contains("AUTH LOGIN\r\n"), "{log}");
        assert!(
            log.contains(&format!(
                "{}\r\n{}\r\n",
                b64.encode("user"),
                b64.encode("pw")
            )),
            "{log}"
        );

        let mock = spawn_smtp_mock(&["AUTH CRAM-MD5"]).await;
        let mut config = smtp_email(mock.addr);
        config.auth_username = "user".into();
        config.auth_password = crate::config::Secret("pw".into());
        let (result, log) = send_email(config, mock, &NotifyContext::new("group", "r")).await;
        let err = result.unwrap_err();
        assert!(err.recoverable(), "{err}");
        assert!(
            err.to_string()
                .contains("missing secret for CRAM-MD5 auth mechanism"),
            "{err}"
        );
        assert!(!log.contains("MAIL FROM"), "{log}");
    }

    #[test]
    fn cram_md5_matches_rfc_2195_example() {
        let auth = SmtpAuth::CramMd5 {
            username: "tim".into(),
            secret: "tanstaaftanstaaf".into(),
        };
        let response = auth
            .next(b"<1896.697170952@postoffice.reston.mci.net>", true)
            .unwrap()
            .unwrap();
        assert_eq!(
            String::from_utf8(response).unwrap(),
            "tim b913a602c7eda7a495b4e6e7334d3890"
        );
    }

    #[tokio::test]
    async fn email_threading_headers_follow_thread_by_date() {
        let mock = spawn_smtp_mock(&[]).await;
        let mut config = smtp_email(mock.addr);
        config.threading = crate::config::EmailThreading {
            enabled: true,
            thread_by_date: "daily".into(),
        };
        let (result, log) = send_email(config, mock, &NotifyContext::new("group", "r")).await;
        result.unwrap();
        let hash = &group_key_sha256("group")[..16];
        let day = chrono::Local::now().format("%Y-%m-%d");
        let root = format!("<alert-{hash}-{day}@alertmanager>");
        assert!(log.contains(&format!("References: {root}\r\n")), "{log}");
        assert!(log.contains(&format!("In-Reply-To: {root}\r\n")), "{log}");

        let mock = spawn_smtp_mock(&[]).await;
        let mut config = smtp_email(mock.addr);
        config.threading = crate::config::EmailThreading {
            enabled: true,
            thread_by_date: "none".into(),
        };
        let (result, log) = send_email(config, mock, &NotifyContext::new("group", "r")).await;
        result.unwrap();
        assert!(
            log.contains(&format!("References: <alert-{hash}-@alertmanager>\r\n")),
            "{log}"
        );

        let mock = spawn_smtp_mock(&[]).await;
        let (result, log) = send_email(
            smtp_email(mock.addr),
            mock,
            &NotifyContext::new("group", "r"),
        )
        .await;
        result.unwrap();
        assert!(
            !log.contains("References:") && !log.contains("In-Reply-To:"),
            "{log}"
        );
    }

    #[tokio::test]
    async fn email_missing_starttls_is_retried_and_template_errors_are_not() {
        let mock = spawn_smtp_mock(&["8BITMIME"]).await;
        let mut config = smtp_email(mock.addr);
        config.require_tls = Some(true);
        let (result, _) = send_email(config, mock, &NotifyContext::new("group", "r")).await;
        let err = result.unwrap_err();
        assert!(err.recoverable(), "{err}");
        assert!(
            err.to_string()
                .contains("does not advertise the STARTTLS extension"),
            "{err}"
        );

        let mut config = smtp_email("127.0.0.1:9".parse().unwrap());
        config.text = "{{ .Alerts.Nope }}".into();
        let err = Email::new(config)
            .notify(&real_ctx("group"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(!err.recoverable(), "{err}");
        assert!(err.to_string().contains("execute text template"), "{err}");
    }

    #[tokio::test]
    async fn jira_migrates_an_issue_that_only_has_the_legacy_raw_group_label() {
        let hash = group_key_sha256("g");
        let (addr, seen) = spawn_http_mock(false, move |req| {
            let line = request_line(req);
            if line.starts_with("POST /rest/api/2/search") {
                if json_body(req)["jql"]
                    .as_str()
                    .is_some_and(|jql| jql.contains("labels=\"ALERT{g}\""))
                {
                    http_reply(
                        "200 OK",
                        "",
                        "{\"issues\":[{\"key\":\"WT-9\",\"fields\":{\"status\":{\"statusCategory\":{\"key\":\"indeterminate\"}}}}]}",
                    )
                } else {
                    http_reply("200 OK", "", "{\"issues\":[]}")
                }
            } else {
                http_reply("204 No Content", "", "")
            }
        })
        .await;
        Jira::new(jira_config(addr, ""))
            .notify(&NotifyContext::new("g", "r"), &[resolved_alert("A")])
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 3, "{seen:?}");
        assert!(json_body(&seen[0])["jql"]
            .as_str()
            .unwrap()
            .contains(&format!("labels=\"ALERT{{{hash}}}\"")));
        assert!(request_line(&seen[2]).starts_with("PUT /rest/api/2/issue/WT-9 HTTP"));
        assert!(json_body(&seen[2])["fields"]["labels"]
            .as_array()
            .unwrap()
            .contains(&json!(format!("ALERT{{{hash}}}"))));
    }

    #[tokio::test]
    async fn opsgenie_genie_key_replaces_inherited_http_authorization() {
        for http in [
            "basic_auth:\n  username: u\n  password: p\n",
            "authorization:\n  type: Bearer\n  credentials: inherited\n",
            "bearer_token: inherited\n",
        ] {
            let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
            let cfg: OpsGenieConfig = serde_yaml::from_str(&format!(
                "api_key: OGKEY\napi_url: http://{addr}/\nupdate_alerts: true\nmessage: m\ndescription: d\nsource: s\n"
            ))
            .unwrap();
            let http: crate::config::HttpConfig = serde_yaml::from_str(http).unwrap();
            let mut og = OpsGenie::new(cfg);
            og.client = ReceiverClient::from_http_config(Some(&http), None).unwrap();
            og.notify(&NotifyContext::new("group", "r"), &[alert("A")])
                .await
                .unwrap();
            og.notify(&NotifyContext::new("group", "r"), &[resolved_alert("A")])
                .await
                .unwrap();
            let seen = seen.lock().unwrap();
            assert_eq!(seen.len(), 4);
            for request in seen.iter() {
                assert_eq!(
                    header_values(request, "authorization"),
                    ["GenieKey OGKEY"],
                    "{http:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn opsgenie_identifier_type_joins_the_configured_api_url_query() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let cfg: OpsGenieConfig = serde_yaml::from_str(&format!(
            "api_key: K\napi_url: 'http://{addr}/?tenant=ops&identifierType=id#frag'\nupdate_alerts: true\nmessage: m\ndescription: d\nsource: s\n"
        ))
        .unwrap();
        let og = OpsGenie::new(cfg);
        og.notify(&NotifyContext::new("group", "r"), &[alert("A")])
            .await
            .unwrap();
        og.notify(&NotifyContext::new("group", "r"), &[resolved_alert("A")])
            .await
            .unwrap();
        let alias = group_key_sha256("group");
        let seen = seen.lock().unwrap();
        let lines: Vec<&str> = seen
            .iter()
            .map(|r| request_line(r).split(" HTTP").next().unwrap())
            .collect();
        assert_eq!(
            lines,
            [
                "POST /v2/alerts?tenant=ops&identifierType=id".to_string(),
                format!("PUT /v2/alerts/{alias}/message?identifierType=alias&tenant=ops"),
                format!("PUT /v2/alerts/{alias}/description?identifierType=alias&tenant=ops"),
                format!("POST /v2/alerts/{alias}/close?identifierType=alias&tenant=ops"),
            ]
        );
    }

    #[test]
    fn go_query_escape_matches_net_url() {
        assert_eq!(go_query_escape("a b&c=d~e*f"), "a+b%26c%3Dd~e%2Af");
    }

    #[tokio::test]
    async fn smtp_login_auth_refused_over_cleartext_remote() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.2:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.write_all(b"220 localhost ESMTP\r\n").await.unwrap();
            let mut buf = [0u8; 1024];
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                let line = String::from_utf8_lossy(&buf[..n]).to_string();
                let _ = tx.send(line.clone());
                if line.starts_with("EHLO") {
                    socket
                        .write_all(b"250-localhost\r\n250-AUTH LOGIN\r\n250 OK\r\n")
                        .await
                        .unwrap();
                } else {
                    socket.write_all(b"250 OK\r\n").await.unwrap();
                }
            }
        });
        let config = EmailConfig {
            to: "to@example.com".into(),
            from: "from@example.com".into(),
            smarthost: crate::config::HostPort {
                host: addr.ip().to_string(),
                port: addr.port().to_string(),
            },
            require_tls: Some(false),
            auth_username: "user".into(),
            auth_password: crate::config::Secret("pw".into()),
            ..Default::default()
        };
        let err = Email::new(config)
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("unencrypted connection"), "{err}");
        let mut commands = String::new();
        while let Ok(Some(line)) =
            tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await
        {
            commands.push_str(&line);
        }
        assert!(!commands.contains("AUTH LOGIN"), "{commands}");
    }

    #[tokio::test]
    async fn email_delivers_to_quoted_local_parts_and_group_members() {
        let mock = spawn_smtp_mock(&[]).await;
        let mut config = smtp_email(mock.addr);
        config.to = "\"ops\"@example.com, Team: a@example.com, \"B\" <b@example.com>;, \"a b\"@example.com, \"x\\\"y\"@example.com".into();
        config.from = "\"alert mgr\"@example.com".into();
        let (result, log) = send_email(config, mock, &NotifyContext::new("group", "r")).await;
        result.unwrap();
        for rcpt in [
            "ops@example.com",
            "a@example.com",
            "b@example.com",
            "\"a b\"@example.com",
            "\"x\\\"y\"@example.com",
        ] {
            assert!(log.contains(&format!("RCPT TO:<{rcpt}>\r\n")), "{log}");
        }
        assert!(
            log.contains("MAIL FROM:<\"alert mgr\"@example.com>"),
            "{log}"
        );
    }

    #[tokio::test]
    async fn telegram_requires_a_decodable_ok_message_before_acknowledging() {
        for (status, body, recoverable_err) in [
            ("200 OK", "", true),
            ("200 OK", "null", true),
            ("200 OK", "[]", true),
            ("200 OK", "<html>login</html>", true),
            ("200 OK", "{\"ok\":false,\"error_code\":400,\"description\":\"Bad Request: chat not found\"}", true),
            ("200 OK", "{\"ok\":true,\"result\":true}", true),
            ("200 OK", "{\"ok\":true,\"result\":false}", true),
            ("200 OK", "{\"ok\":true,\"result\":\"x\"}", true),
            ("200 OK", "{\"ok\":true,\"result\":[]}", true),
            ("200 OK", "{\"ok\":true,\"result\":{\"message_id\":\"1\"}}", true),
            ("200 OK", "{\"ok\":true,\"result\":{\"message_id\":1.5}}", true),
            ("200 OK", "{\"ok\":true,\"result\":{\"message_id\":1,\"text\":5}}", true),
            ("200 OK", "{\"ok\":true,\"result\":{\"message_id\":1,\"chat\":{\"id\":\"5\"}}}", true),
            ("200 OK", "{\"ok\":true,\"result\":{\"message_id\":1,\"from\":{\"is_bot\":\"yes\"}}}", true),
            ("200 OK", "{\"ok\":true,\"result\":{\"message_id\":1,\"reply_to_message\":{\"message_id\":[]}}}", true),
            ("200 OK", "{\"ok\":true,\"result\":{\"message_id\":1,\"entities\":{}}}", true),
            ("200 OK", "{\"ok\":true,\"result\":{\"message_id\":null,\"chat\":null}}", false),
            ("200 OK", "{\"ok\":true,\"result\":{\"message_id\":1,\"chat\":{\"id\":5},\"unknown\":[1]}}", false),
            ("200 OK", "{\"ok\":true,\"result\":{\"Message_ID\":1}}", false),
            ("200 OK", "{\"ok\":true,\"result\":{\"message_id\":1,\"chat\":{\"id\":5}}}", false),
            ("200 OK", "{\"ok\":\"yes\",\"result\":{\"message_id\":1}}", false),
            ("500 Internal Server Error", "{\"ok\":true,\"result\":{\"message_id\":1,\"chat\":{\"id\":5}}}", false),
            ("200 OK", "{\"ok\":true,\"result\":{\"message_id\":1,\"entities\":null}}", false),
        ] {
            let body = body.to_string();
            let (addr, seen) =
                spawn_http_mock(false, move |_| http_reply(status, "", &body)).await;
            let cfg: TelegramConfig = serde_yaml::from_str(&format!(
                "api_url: http://{addr}\nbot_token: tok\nchat_id: 5\nmessage: m\n"
            ))
            .unwrap();
            let result = Telegram::new(cfg)
                .notify(&real_ctx("group"), &[alert("A")])
                .await;
            assert_eq!(seen.lock().unwrap().len(), 1);
            match (result, recoverable_err) {
                (Ok(retry), false) => assert!(!retry),
                (Err(e), true) => assert!(e.recoverable(), "{e}"),
                (other, _) => panic!("unexpected {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn telegram_credential_file_problems_are_retried_and_chat_ids_are_validated() {
        let (addr, seen) = spawn_http_mock(false, |_| telegram_ok()).await;
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing");
        let token = dir.path().join("token");
        std::fs::write(&token, "tok\n").unwrap();
        let chat = dir.path().join("chat");
        std::fs::write(&chat, "not-a-number\n").unwrap();
        let run = |token_file: String, chat_file: String| {
            let cfg: TelegramConfig = serde_yaml::from_str(&format!(
                "api_url: http://{addr}\nbot_token_file: '{token_file}'\nchat_id_file: '{chat_file}'\nmessage: m\n"
            ))
            .unwrap();
            async move {
                Telegram::new(cfg)
                    .notify(&real_ctx("group"), &[alert("A")])
                    .await
            }
        };
        let err = run(missing.display().to_string(), chat.display().to_string())
            .await
            .unwrap_err();
        assert!(err.recoverable(), "{err}");
        let err = run(token.display().to_string(), missing.display().to_string())
            .await
            .unwrap_err();
        assert!(err.recoverable(), "{err}");
        let err = run(token.display().to_string(), chat.display().to_string())
            .await
            .unwrap_err();
        assert!(err.recoverable(), "{err}");
        assert!(err.to_string().contains("could not parse chat_id"), "{err}");
        assert!(seen.lock().unwrap().is_empty());
        std::fs::write(&chat, " -100123 \n").unwrap();
        run(token.display().to_string(), chat.display().to_string())
            .await
            .unwrap();
        assert_eq!(json_body(&seen.lock().unwrap()[0])["chat_id"], "-100123");
    }

    #[tokio::test]
    async fn telegram_stops_reading_an_oversized_response() {
        let big = "x".repeat(TELEGRAM_MAX_RESPONSE_BYTES + 1);
        let (addr, _seen) = spawn_http_mock(false, move |_| http_reply("200 OK", "", &big)).await;
        let cfg: TelegramConfig = serde_yaml::from_str(&format!(
            "api_url: http://{addr}\nbot_token: tok\nchat_id: 5\nmessage: m\n"
        ))
        .unwrap();
        let err = Telegram::new(cfg)
            .notify(&real_ctx("group"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.recoverable(), "{err}");
        assert!(err.to_string().contains("exceeds"), "{err}");
    }

    #[tokio::test]
    async fn wechat_credential_template_errors_abort_before_the_token_request() {
        for (secret, corp) in [("{{ .Alerts.Nope }}", "c"), ("s", "{{ .Alerts.Nope }}")] {
            let (addr, seen) = spawn_http_mock(false, |_| {
                http_reply("200 OK", "", "{\"access_token\":\"T\",\"errcode\":0}")
            })
            .await;
            let cfg: WechatConfig = serde_yaml::from_str(&format!(
                "api_url: http://{addr}/\napi_secret: '{secret}'\ncorp_id: '{corp}'\nmessage: m\nto_user: u\n"
            ))
            .unwrap();
            let err = WeChat::new(cfg)
                .notify(&real_ctx("group"), &[alert("A")])
                .await
                .unwrap_err();
            assert!(!err.recoverable(), "{err}");
            assert!(err.to_string().contains("templating error"), "{err}");
            assert!(
                seen.lock().unwrap().is_empty(),
                "{:?}",
                seen.lock().unwrap()
            );
        }
    }

    #[tokio::test]
    async fn wechat_rejects_malformed_replies_instead_of_acknowledging() {
        for (body, ok) in [
            ("{\"errcode\":\"40001\",\"errmsg\":\"bad\"}", false),
            ("{\"errcode\":1.5}", false),
            ("{\"errcode\":0,\"errmsg\":5}", false),
            ("[]", false),
            ("\"x\"", false),
            ("{\"errcode\":[0]}", false),
            ("null", true),
            ("{}", true),
            ("{\"errcode\":null,\"errmsg\":null}", true),
            ("{\"ERRCODE\":0}", true),
        ] {
            let reply = body.to_string();
            let (addr, _seen) = spawn_http_mock(false, move |req| {
                if request_line(req).contains("gettoken") {
                    http_reply("200 OK", "", "{\"access_token\":\"T\"}")
                } else {
                    http_reply("200 OK", "", &reply)
                }
            })
            .await;
            let cfg: WechatConfig = serde_yaml::from_str(&format!(
                "api_url: http://{addr}/\napi_secret: s\ncorp_id: c\nmessage: m\nto_user: u\n"
            ))
            .unwrap();
            let result = WeChat::new(cfg)
                .notify(&real_ctx("group"), &[alert("A")])
                .await;
            match (result, ok) {
                (Ok(retry), true) => assert!(!retry, "{body}"),
                (Err(e), false) => assert!(e.recoverable(), "{body}: {e}"),
                (other, _) => panic!("{body}: unexpected {other:?}"),
            }
        }
        for token_reply in ["{\"access_token\":5}", "[]", "{}", "null"] {
            let reply = token_reply.to_string();
            let (addr, seen) =
                spawn_http_mock(false, move |_| http_reply("200 OK", "", &reply)).await;
            let cfg: WechatConfig = serde_yaml::from_str(&format!(
                "api_url: http://{addr}/\napi_secret: s\ncorp_id: c\nmessage: m\nto_user: u\n"
            ))
            .unwrap();
            let err = WeChat::new(cfg)
                .notify(&real_ctx("group"), &[alert("A")])
                .await
                .unwrap_err();
            assert!(!err.recoverable(), "{token_reply}: {err}");
            assert_eq!(seen.lock().unwrap().len(), 1, "{token_reply}");
        }
    }

    #[test]
    fn jira_search_results_decode_like_the_typed_go_struct() {
        let key = |v: &str| {
            jira_decode_search_result(&serde_json::from_str(v).unwrap())
                .map(|i| i.map(|i| (i.key, i.status_category_key)))
        };
        assert_eq!(key("null").unwrap(), None);
        assert_eq!(key("{}").unwrap(), None);
        assert_eq!(key("{\"issues\":null}").unwrap(), None);
        assert_eq!(key("{\"issues\":[]}").unwrap(), None);
        assert!(key("{\"issues\":[{\"key\":\"A-1\"},{\"key\":5}]}").is_err());
        assert_eq!(
            key("{\"issues\":[{\"key\":\"A-1\",\"fields\":{\"status\":{\"statusCategory\":{\"key\":\"done\"}}}}]}")
                .unwrap(),
            Some(("A-1".into(), Some("done".into())))
        );
        assert_eq!(
            key("{\"issues\":[null]}").unwrap(),
            Some((String::new(), None))
        );
        for bad in [
            "[]",
            "\"x\"",
            "{\"issues\":{}}",
            "{\"issues\":\"x\"}",
            "{\"issues\":[[]]}",
            "{\"issues\":[{\"key\":5}]}",
            "{\"issues\":[{\"key\":\"A\",\"fields\":[]}]}",
            "{\"issues\":[{\"key\":\"A\",\"fields\":{\"status\":{\"statusCategory\":{\"key\":1}}}}]}",
            "{\"issues\":[{\"key\":\"A\",\"fields\":{\"status\":\"x\"}}]}",
            "{\"issues\":[{\"key\":\"A\",\"fields\":{\"labels\":[1]}}]}",
            "{\"issues\":[{\"key\":\"A\",\"fields\":{\"priority\":{\"id\":3}}}]}",
        ] {
            assert!(key(bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn jira_does_not_create_issues_from_malformed_search_replies() {
        let (addr, seen) = spawn_http_mock(false, |req| {
            if request_line(req).contains("/search") {
                http_reply("200 OK", "", "{\"issues\":{}}")
            } else {
                http_reply("201 Created", "", "{\"key\":\"A-1\"}")
            }
        })
        .await;
        let cfg: JiraConfig = serde_yaml::from_str(&format!(
            "api_url: http://{addr}/rest/api/2/\nproject: P\nissue_type: Bug\n"
        ))
        .unwrap();
        let err = Jira::new(cfg)
            .notify(&real_ctx("group"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(!err.recoverable(), "{err}");
        let seen = seen.lock().unwrap();
        assert!(
            seen.iter()
                .all(|r| !request_line(r).contains("POST /rest/api/2/issue")),
            "{seen:?}"
        );
    }

    #[tokio::test]
    async fn wechat_does_not_post_a_message_after_a_template_error() {
        let (addr, seen) = spawn_http_mock(false, |req| {
            if request_line(req).contains("gettoken") {
                http_reply("200 OK", "", "{\"access_token\":\"T\"}")
            } else {
                http_reply("200 OK", "", "{\"errcode\":0}")
            }
        })
        .await;
        let cfg: WechatConfig = serde_yaml::from_str(&format!(
            "api_url: http://{addr}/\napi_secret: s\ncorp_id: c\nmessage: '{{{{ .Alerts.Nope }}}}'\nto_user: u\n"
        ))
        .unwrap();
        let err = WeChat::new(cfg)
            .notify(&real_ctx("group"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(!err.recoverable(), "{err}");
        assert!(err.to_string().contains("templating error"), "{err}");
        let seen = seen.lock().unwrap();
        assert!(
            seen.iter()
                .all(|r| !request_line(r).contains("message/send")),
            "{seen:?}"
        );
    }

    #[tokio::test]
    async fn wechat_retries_http_failures_and_expired_tokens() {
        for (status, body, expected) in [
            ("500 Internal Server Error", "{}", true),
            ("200 OK", "not json", true),
            ("200 OK", "{\"errcode\":42001,\"errmsg\":\"expired\"}", true),
            ("200 OK", "{\"errcode\":40001,\"errmsg\":\"bad\"}", false),
        ] {
            let reply_body = body.to_string();
            let (addr, _seen) = spawn_http_mock(false, move |req| {
                if request_line(req).contains("gettoken") {
                    http_reply("200 OK", "", "{\"access_token\":\"T\"}")
                } else {
                    http_reply(status, "", &reply_body)
                }
            })
            .await;
            let cfg: WechatConfig = serde_yaml::from_str(&format!(
                "api_url: http://{addr}/\napi_secret: s\ncorp_id: c\nmessage: m\nto_user: u\n"
            ))
            .unwrap();
            let err = WeChat::new(cfg)
                .notify(&real_ctx("group"), &[alert("A")])
                .await
                .unwrap_err();
            assert_eq!(err.recoverable(), expected, "{status} {body:?}: {err}");
        }
    }

    #[tokio::test]
    async fn sns_publish_input_template_errors_are_retried_without_publishing() {
        let (addr, seen) = spawn_http_mock(false, |_| http_ok()).await;
        let config = SnsConfig {
            api_url: format!("http://{addr}/"),
            sigv4: crate::config::SigV4Config {
                region: "us-east-2".into(),
                access_key: "AKIDEXAMPLE".into(),
                secret_key: crate::config::Secret("secret".into()),
                ..Default::default()
            },
            topic_arn: "arn:aws:sns:us-east-2:123:topic".into(),
            message: "{{ .Alerts.Nope }}".into(),
            ..Default::default()
        };
        let err = Sns::new(config)
            .notify(&real_ctx("group"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.recoverable(), "{err}");
        assert!(err.to_string().contains("templating error"), "{err}");
        assert!(seen.lock().unwrap().is_empty());
    }
}

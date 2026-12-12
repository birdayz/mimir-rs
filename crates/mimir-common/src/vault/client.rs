//! Minimal HashiCorp Vault HTTP API client (KV v2, logical reads, auth login).
//!
//! Ported from github.com/hashicorp/vault/api (client.go, logical.go, kv_v2.go,
//! secret.go, auth.go and the auth methods under api/auth).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Map, Value};

use super::BoxFuture;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VaultError {
    HttpClient(String),
    Url(String),
    MissingData(&'static str),
    UnexpectedData(String),
    NotFound(String),
    Response(String),
    Json(String),
    Other(String),
}

impl fmt::Display for VaultError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HttpClient(err) => f.write_str(err),
            Self::Url(err) => f.write_str(err),
            Self::MissingData(what) => write!(f, "missing expected '{what}' element"),
            Self::UnexpectedData(what) => write!(f, "unexpected type for 'data' element: {what}"),
            Self::NotFound(at) => write!(f, "secret not found: at {at}"),
            Self::Response(err) => f.write_str(err),
            Self::Json(err) => f.write_str(err),
            Self::Other(err) => f.write_str(err),
        }
    }
}

impl std::error::Error for VaultError {}

impl From<reqwest::Error> for VaultError {
    fn from(err: reqwest::Error) -> Self {
        Self::HttpClient(err.to_string())
    }
}

/// api.Secret.
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct Secret {
    #[serde(default)]
    pub request_id: String,
    #[serde(default)]
    pub lease_id: String,
    #[serde(default)]
    pub lease_duration: i64,
    #[serde(default)]
    pub renewable: bool,
    #[serde(default)]
    pub data: Option<Map<String, Value>>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub auth: Option<SecretAuth>,
    #[serde(default)]
    pub wrap_info: Option<Value>,
    #[serde(default)]
    pub mount_type: String,
}

impl Secret {
    pub fn new(data: Map<String, Value>) -> Self {
        Self {
            data: Some(data),
            ..Self::default()
        }
    }

    pub fn token_id(&self) -> Option<&str> {
        if let Some(auth) = &self.auth {
            if !auth.client_token.is_empty() {
                return Some(&auth.client_token);
            }
        }
        self.data
            .as_ref()
            .and_then(|data| data.get("id"))
            .and_then(Value::as_str)
    }
}

/// api.SecretAuth.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
pub struct SecretAuth {
    #[serde(default)]
    pub client_token: String,
    #[serde(default)]
    pub accessor: String,
    #[serde(default)]
    pub policies: Vec<String>,
    #[serde(default)]
    pub token_policies: Vec<String>,
    #[serde(default)]
    pub identity_policies: Vec<String>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    #[serde(default)]
    pub orphan: bool,
    #[serde(default)]
    pub entity_id: String,
    #[serde(default)]
    pub lease_duration: i64,
    #[serde(default)]
    pub renewable: bool,
    #[serde(default)]
    pub mfa_requirement: Option<Value>,
}

/// api.KVVersionMetadata.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KVVersionMetadata {
    pub version: i64,
    pub created_time: String,
    pub deletion_time: String,
    pub destroyed: bool,
}

/// api.KVSecret returned by KVv2 get.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct KVSecret {
    pub data: Option<Map<String, Value>>,
    pub version_metadata: Option<KVVersionMetadata>,
    pub custom_metadata: Option<Map<String, Value>>,
    pub raw: Option<Secret>,
}

impl KVSecret {
    pub fn new(data: Map<String, Value>) -> Self {
        Self {
            data: Some(data),
            ..Self::default()
        }
    }
}

/// A secret engine (SecretsEngine in pkg/vault/vault.go).
pub trait VaultClient: Send + Sync {
    fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<KVSecret>, VaultError>>;
}

/// KV v2 secrets engine handle.
#[derive(Clone)]
pub struct KVv2 {
    client: Client,
    mount_path: String,
}

impl KVv2 {
    pub fn new(client: Client, mount_path: impl Into<String>) -> Self {
        Self {
            client,
            mount_path: mount_path.into(),
        }
    }

    /// KVv2.Get.
    pub async fn get(&self, path: &str) -> Result<Option<KVSecret>, VaultError> {
        let path_to_read = format!("{}/data/{}", self.mount_path, path);
        let secret = self
            .client
            .logical_read(&path_to_read)
            .await
            .map_err(|err| {
                VaultError::Other(format!(
                    "error encountered while reading secret at {path_to_read}: {err}"
                ))
            })?;
        let Some(secret) = secret else {
            return Err(VaultError::NotFound(path_to_read));
        };
        let kv_secret = extract_data_and_version_metadata(secret).map_err(|err| {
            VaultError::Other(format!("error parsing secret at {path_to_read}: {err}"))
        })?;
        Ok(Some(kv_secret))
    }
}

impl VaultClient for KVv2 {
    fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<KVSecret>, VaultError>> {
        Box::pin(KVv2::get(self, path))
    }
}

fn extract_data_and_version_metadata(secret: Secret) -> Result<KVSecret, VaultError> {
    let mut data = None;
    if let Some(secret_data) = &secret.data {
        let data_interface = secret_data
            .get("data")
            .ok_or(VaultError::MissingData("data"))?;
        if !data_interface.is_null() {
            data = Some(
                data_interface
                    .as_object()
                    .cloned()
                    .ok_or(VaultError::UnexpectedData(
                        "map[string]interface {} (map[string]interface {}{})".to_string(),
                    ))?,
            );
        }
    }

    let version_metadata = extract_version_metadata(secret.data.as_ref())?;
    let custom_metadata = extract_custom_metadata(&secret);

    Ok(KVSecret {
        data,
        version_metadata,
        custom_metadata,
        raw: Some(secret),
    })
}

fn extract_custom_metadata(secret: &Secret) -> Option<Map<String, Value>> {
    // Logical writes return custom_metadata at the top level; reads nest it under metadata.
    let data = secret.data.as_ref()?;
    let custom = if let Some(custom) = data.get("custom_metadata") {
        custom
    } else {
        data.get("metadata")?.as_object()?.get("custom_metadata")?
    };
    custom.as_object().cloned()
}

fn extract_version_metadata(
    secret_data: Option<&Map<String, Value>>,
) -> Result<Option<KVVersionMetadata>, VaultError> {
    let Some(secret_data) = secret_data else {
        return Ok(None);
    };

    let nested_storage;
    let metadata_map = if let Some(value) = secret_data.get("metadata") {
        nested_storage = value.as_object().cloned().ok_or_else(|| {
            VaultError::Other(format!(
                "unexpected type for 'metadata' element: {}",
                go_value(value)
            ))
        })?;
        &nested_storage
    } else {
        secret_data
    };

    let version = metadata_map
        .get("version")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let created_time = metadata_map
        .get("created_time")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let deletion_time = metadata_map
        .get("deletion_time")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let destroyed = metadata_map
        .get("destroyed")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    Ok(Some(KVVersionMetadata {
        version,
        created_time,
        deletion_time,
        destroyed,
    }))
}

/// Renders a JSON value the way Go's %T/%#v does for the types Vault returns.
pub(crate) fn go_value(value: &Value) -> String {
    match value {
        Value::Null => "<nil> value: <nil>".to_string(),
        Value::Bool(v) => format!("bool value: {v}"),
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                format!("int value: {n}")
            } else {
                format!("float64 value: {n}")
            }
        }
        Value::String(s) => format!("string value: {s:?}"),
        Value::Array(values) => format!(
            "[]interface {{}} value: [{}]",
            values
                .iter()
                .map(go_value_debug)
                .collect::<Vec<_>>()
                .join(" ")
        ),
        Value::Object(map) => format!(
            "map[string]interface {{}} value: map[string]interface {{}}{{{}}}",
            map.iter()
                .map(|(key, value)| format!("{key:?}:{}", go_value_debug(value)))
                .collect::<Vec<_>>()
                .join(" ")
        ),
    }
}

fn go_value_debug(value: &Value) -> String {
    match value {
        Value::Null => "<nil>".to_string(),
        Value::Bool(v) => v.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => format!("{s:?}"),
        Value::Array(values) => format!(
            "[]interface {{}}{{{}}}",
            values
                .iter()
                .map(go_value_debug)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Value::Object(map) => format!(
            "map[string]interface {{}}{{{}}}",
            map.iter()
                .map(|(key, value)| format!("{key:?}:{}", go_value_debug(value)))
                .collect::<Vec<_>>()
                .join(" ")
        ),
    }
}

/// HTTP client with a Vault token.
#[derive(Clone)]
pub struct Client {
    inner: Arc<ClientInner>,
}

struct ClientInner {
    http: reqwest::Client,
    base_url: String,
    token: Mutex<String>,
    request_timeout: Duration,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("base_url", &self.inner.base_url)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// api.NewClient with config.Address = address.
    pub fn new(address: impl Into<String>) -> Result<Self, VaultError> {
        let address = address.into();
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(DEFAULT_TIMEOUT)
            .build()?;
        Self::with_reqwest(address, http)
    }

    /// Creates a client using an already configured reqwest client.
    pub fn with_reqwest(
        address: impl Into<String>,
        http: reqwest::Client,
    ) -> Result<Self, VaultError> {
        let address = address.into();
        let parsed = reqwest::Url::parse(&address)
            .map_err(|err| VaultError::Url(format!("invalid vault URL {address:?}: {err}")))?;
        if parsed.scheme() != "http" && parsed.scheme() != "https" {
            return Err(VaultError::Url(format!(
                "invalid vault URL {address:?}: unsupported scheme {}",
                parsed.scheme()
            )));
        }
        Ok(Self {
            inner: Arc::new(ClientInner {
                http,
                base_url: address.trim_end_matches('/').to_string(),
                token: Mutex::new(String::new()),
                request_timeout: DEFAULT_TIMEOUT,
            }),
        })
    }

    pub fn base_url(&self) -> &str {
        &self.inner.base_url
    }

    pub fn set_request_timeout(&mut self, timeout: Duration) {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.request_timeout = timeout;
        }
    }

    /// Client.SetToken.
    pub fn set_token(&self, token: impl Into<String>) {
        *self.inner.token.lock() = token.into();
    }

    /// Client.Token.
    pub fn token(&self) -> String {
        self.inner.token.lock().clone()
    }

    pub fn clear_token(&self) {
        self.inner.token.lock().clear();
    }

    fn url(&self, logical_path: &str) -> String {
        format!(
            "{}/v1/{}",
            self.inner.base_url,
            logical_path.trim_start_matches('/')
        )
    }

    pub fn kv_v2(&self, mount_path: impl Into<String>) -> KVv2 {
        KVv2::new(self.clone(), mount_path)
    }

    pub async fn logical_read(&self, logical_path: &str) -> Result<Option<Secret>, VaultError> {
        let url = self.url(logical_path);
        let request = self
            .inner
            .http
            .get(&url)
            .timeout(self.inner.request_timeout)
            .header(reqwest::header::ACCEPT, "application/json");
        let request = self.with_token(request);
        let response = request.send().await?;
        self.parse_logical_response("GET", url, response).await
    }

    pub async fn logical_write(
        &self,
        logical_path: &str,
        body: &Value,
    ) -> Result<Option<Secret>, VaultError> {
        let url = self.url(logical_path);
        let request = self
            .inner
            .http
            .put(&url)
            .timeout(self.inner.request_timeout)
            .header(reqwest::header::ACCEPT, "application/json")
            .json(body);
        let request = self.with_token(request);
        let response = request.send().await?;
        self.parse_logical_response("PUT", url, response).await
    }

    pub async fn logical_write_with_token(
        &self,
        logical_path: &str,
        body: &Value,
        token: &str,
    ) -> Result<Option<Secret>, VaultError> {
        let url = self.url(logical_path);
        let mut request = self
            .inner
            .http
            .put(&url)
            .timeout(self.inner.request_timeout)
            .header(reqwest::header::ACCEPT, "application/json")
            .json(body);
        if !token.is_empty() {
            request = request.header("X-Vault-Token", token);
        }
        let response = request.send().await?;
        self.parse_logical_response("PUT", url, response).await
    }

    fn with_token(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        let token = self.token();
        if token.is_empty() {
            request
        } else {
            request.header("X-Vault-Token", token)
        }
    }

    async fn parse_logical_response(
        &self,
        method: &str,
        url: String,
        response: reqwest::Response,
    ) -> Result<Option<Secret>, VaultError> {
        let status = response.status();
        let namespace = response
            .headers()
            .get("X-Vault-Namespace")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let body = response.bytes().await?;

        // logical.ParseRawResponseAndCloseBody: 404 means "no secret" unless the
        // body carries warnings or data.
        if status.as_u16() == 404 {
            let secret = parse_secret(&body)?;
            if let Some(secret) = secret {
                if !secret.warnings.is_empty() || secret.data.is_some() {
                    return Ok(Some(secret));
                }
            }
            return Ok(None);
        }

        let success = (200..400).contains(&status.as_u16());
        if !success {
            return Err(VaultError::Response(response_error(
                method,
                &url,
                status.as_u16(),
                &namespace,
                &body,
            )));
        }

        parse_secret(&body)
    }

    /// Auth.Login: logs in and checks the returned client_token.
    pub async fn login<M: VaultAuthMethod + ?Sized>(
        &self,
        auth_method: &M,
    ) -> Result<Option<Secret>, VaultError> {
        let secret = auth_method
            .login(self)
            .await
            .map_err(|err| VaultError::Other(format!("unable to log in to auth method: {err}")))?;
        match secret {
            Some(secret)
                if secret
                    .auth
                    .as_ref()
                    .is_some_and(|auth| !auth.client_token.is_empty()) =>
            {
                let token = secret
                    .auth
                    .as_ref()
                    .map(|auth| auth.client_token.clone())
                    .unwrap_or_default();
                self.set_token(token);
                Ok(Some(secret))
            }
            mut maybe_secret => {
                if let Some(secret) = &mut maybe_secret {
                    secret
                        .warnings
                        .push("expected secret to contain ClientToken".to_string());
                }
                Err(VaultError::Other(
                    "response did not return ClientToken, client token not set".to_string(),
                ))
            }
        }
    }

    /// Unwraps a response-wrapping token (Logical.Unwrap).
    pub async fn unwrap(&self, wrapping_token: &str) -> Result<Option<Secret>, VaultError> {
        let wrapping_token = wrapping_token.trim().to_string();
        let current = self.token();
        let mut body = Value::Object(Map::new());
        if !wrapping_token.is_empty() {
            if current.is_empty() {
                self.set_token(&wrapping_token);
            } else if wrapping_token != current {
                body = serde_json::json!({ "token": wrapping_token });
            }
        }
        self.logical_write("sys/wrapping/unwrap", &body).await
    }
}

/// api.AuthMethod.
pub trait VaultAuthMethod: Send + Sync {
    fn login<'a>(&'a self, client: &'a Client)
        -> BoxFuture<'a, Result<Option<Secret>, VaultError>>;
}

fn response_error(method: &str, url: &str, status: u16, namespace: &str, body: &[u8]) -> String {
    #[derive(Deserialize)]
    struct ErrorResponse {
        #[serde(default)]
        errors: Vec<String>,
    }

    let (raw, errors) = match serde_json::from_slice::<ErrorResponse>(body) {
        Ok(parsed) => (false, parsed.errors),
        Err(_) => (true, vec![String::from_utf8_lossy(body).to_string()]),
    };
    let ns = if !namespace.is_empty() && namespace != "root/" {
        format!("Namespace: {namespace}\n")
    } else {
        String::new()
    };
    let kind = if raw { "Raw Message" } else { "Errors" };
    let mut out = format!(
        "Error making API request.\n\n{ns}URL: {method} {url}\nCode: {status}. {kind}:\n\n"
    );
    if raw && errors.len() == 1 {
        out.push_str(&errors[0]);
    } else {
        for error in errors {
            out.push_str(&format!("* {error}"));
        }
    }
    out
}

/// Parses a Vault JSON secret (api.ParseSecret).
pub fn parse_secret(bytes: &[u8]) -> Result<Option<Secret>, VaultError> {
    if bytes.is_empty() {
        return Ok(None);
    }

    #[derive(Deserialize)]
    struct RawSecret {
        #[serde(default)]
        request_id: String,
        #[serde(default)]
        lease_id: String,
        #[serde(default)]
        lease_duration: i64,
        #[serde(default)]
        renewable: bool,
        #[serde(default)]
        data: Option<Map<String, Value>>,
        #[serde(default)]
        warnings: Vec<String>,
        #[serde(default)]
        auth: Option<SecretAuth>,
        #[serde(default)]
        wrap_info: Option<Value>,
        #[serde(default)]
        mount_type: String,
    }

    let raw: RawSecret =
        serde_json::from_slice(bytes).map_err(|err| VaultError::Json(err.to_string()))?;
    let is_zero = raw.request_id.is_empty()
        && raw.lease_id.is_empty()
        && raw.lease_duration == 0
        && !raw.renewable
        && raw.data.is_none()
        && raw.warnings.is_empty()
        && raw.auth.is_none()
        && raw.wrap_info.is_none()
        && raw.mount_type.is_empty();

    if !is_zero {
        return Ok(Some(Secret {
            request_id: raw.request_id,
            lease_id: raw.lease_id,
            lease_duration: raw.lease_duration,
            renewable: raw.renewable,
            data: raw.data,
            warnings: raw.warnings,
            auth: raw.auth,
            wrap_info: raw.wrap_info,
            mount_type: raw.mount_type,
        }));
    }

    let top: Map<String, Value> =
        serde_json::from_slice(bytes).map_err(|err| VaultError::Json(err.to_string()))?;
    if let Some(errors) = top.get("errors") {
        if top.len() == 1 {
            return Ok(None);
        }
        let errors = errors
            .as_array()
            .and_then(|values| {
                values
                    .iter()
                    .map(|value| value.as_str().map(str::to_string))
                    .collect::<Option<Vec<_>>>()
            })
            .ok_or_else(|| VaultError::Json("invalid errors field".to_string()))?;
        return Err(VaultError::Other(errors.join(" ")));
    }
    let mut secret = Secret::default();
    if !top.is_empty() {
        secret.data = Some(top);
    }
    Ok(Some(secret))
}

/// api.Secret.Data type name for the ReadSecret error.
pub(crate) fn go_type_name(value: Option<&Value>) -> &'static str {
    match value {
        None | Some(Value::Null) => "<nil>",
        Some(Value::Bool(_)) => "bool",
        Some(Value::Number(n)) if n.is_i64() || n.is_u64() => "int",
        Some(Value::Number(_)) => "float64",
        Some(Value::String(_)) => "string",
        Some(Value::Array(_)) => "[]interface {}",
        Some(Value::Object(_)) => "map[string]interface {}",
    }
}

/// api.Secret.Data value rendering for the ReadSecret error.
pub(crate) fn go_debug_value(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => "<nil>".to_string(),
        Some(value) => go_value_debug(value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn mock_vault_server(
        response_body: &'static str,
    ) -> (String, tokio::task::JoinHandle<String>) {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) => panic!("bind: {err}"),
        };
        let addr = match listener.local_addr() {
            Ok(addr) => addr,
            Err(err) => panic!("local addr: {err}"),
        };
        let handle = tokio::spawn(async move {
            let (mut socket, _) = match listener.accept().await {
                Ok(conn) => conn,
                Err(err) => panic!("accept: {err}"),
            };
            let mut buf = vec![0u8; 8192];
            let n = match socket.read(&mut buf).await {
                Ok(n) => n,
                Err(err) => panic!("read: {err}"),
            };
            let request = String::from_utf8_lossy(&buf[..n]).to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_body.len(),
                response_body
            );
            if let Err(err) = socket.write_all(response.as_bytes()).await {
                panic!("write: {err}");
            }
            request
        });
        (format!("http://{addr}"), handle)
    }

    #[tokio::test]
    async fn kv_v2_get_reads_data_and_sends_token() {
        let body = r#"{"request_id":"req","data":{"data":{"value":"foo"},"metadata":{"version":3,"created_time":"2024-01-01T00:00:00Z","deletion_time":"","destroyed":false}}}"#;
        let (url, handle) = mock_vault_server(body).await;
        let client = match Client::new(url) {
            Ok(client) => client,
            Err(err) => panic!("client: {err}"),
        };
        client.set_token("test-token");
        let secret = match client.kv_v2("secret").get("path").await {
            Ok(secret) => secret,
            Err(err) => panic!("get: {err}"),
        };
        let secret = match secret {
            Some(secret) => secret,
            None => panic!("expected secret"),
        };
        assert_eq!(
            Some(&Value::String("foo".to_string())),
            secret.data.as_ref().and_then(|data| data.get("value"))
        );
        assert_eq!(
            3,
            secret
                .version_metadata
                .as_ref()
                .map(|m| m.version)
                .unwrap_or_default()
        );
        let request = match handle.await {
            Ok(request) => request,
            Err(err) => panic!("server: {err}"),
        };
        assert!(
            request.starts_with("GET /v1/secret/data/path "),
            "{request}"
        );
        assert!(
            request
                .to_ascii_lowercase()
                .contains("x-vault-token: test-token"),
            "{request}"
        );
    }

    #[tokio::test]
    async fn kv_v2_get_maps_404_to_not_found() {
        let (url, handle) = mock_vault_server("").await;
        let client = match Client::new(url) {
            Ok(client) => client,
            Err(err) => panic!("client: {err}"),
        };
        let err = match client.kv_v2("secret").get("missing").await {
            Ok(_) => panic!("expected not found"),
            Err(err) => err.to_string(),
        };
        assert!(err.contains("secret not found"), "{err}");
        let _ = handle.await;
    }

    #[test]
    fn parse_secret_handles_raw_data_and_errors() {
        let raw = match parse_secret(br#"{"foo":"bar"}"#) {
            Ok(secret) => secret,
            Err(err) => panic!("parse: {err}"),
        };
        let raw = match raw {
            Some(secret) => secret,
            None => panic!("expected secret"),
        };
        assert_eq!(
            Some("bar"),
            raw.data
                .as_ref()
                .and_then(|d| d.get("foo"))
                .and_then(Value::as_str)
        );

        let errors = match parse_secret(br#"{"errors":["one","two"],"foo":"bar"}"#) {
            Ok(_) => panic!("expected errors"),
            Err(err) => err.to_string(),
        };
        assert_eq!("one two", errors);

        let only_errors = match parse_secret(br#"{"errors":["missing"]}"#) {
            Ok(secret) => secret,
            Err(err) => panic!("parse: {err}"),
        };
        assert!(only_errors.is_none());
    }

    #[test]
    fn secret_data_error_rendering_matches_go() {
        assert_eq!("int value: 123", go_value(&Value::from(123)));
        assert_eq!("<nil> value: <nil>", go_value(&Value::Null));
        assert_eq!("int", go_type_name(Some(&Value::from(123))));
        assert_eq!("<nil>", go_type_name(Some(&Value::Null)));
        assert_eq!("123", go_debug_value(Some(&Value::from(123))));
        assert_eq!("<nil>", go_debug_value(Some(&Value::Null)));
    }

    #[test]
    fn client_token_set_and_clear() {
        let client = match Client::new("http://127.0.0.1:8200") {
            Ok(client) => client,
            Err(err) => panic!("client: {err}"),
        };
        assert_eq!("", client.token());
        client.set_token("abc");
        assert_eq!("abc", client.token());
        client.clear_token();
        assert_eq!("", client.token());
    }

    #[test]
    fn parses_vault_secret_auth() {
        let secret = match parse_secret(
            br#"{"auth":{"client_token":"tok","lease_duration":12,"renewable":true}}"#,
        ) {
            Ok(secret) => secret,
            Err(err) => panic!("parse: {err}"),
        };
        let secret = match secret {
            Some(secret) => secret,
            None => panic!("expected secret"),
        };
        assert_eq!(Some("tok"), secret.token_id());
        let auth = match secret.auth {
            Some(auth) => auth,
            None => panic!("expected auth"),
        };
        assert_eq!(12, auth.lease_duration);
        assert!(auth.renewable);
    }

    #[test]
    fn default_engine_trait_is_object_safe() {
        let _ = Arc::new(KVv2::new(
            match Client::new("http://127.0.0.1:8200") {
                Ok(client) => client,
                Err(err) => panic!("client: {err}"),
            },
            "secret",
        )) as Arc<dyn VaultClient>;
    }
}

//! Ported from github.com/grafana/mimir/pkg/mimirtool/client/client.go.

use std::collections::BTreeMap;
use std::io::Read;

use serde::{Deserialize, Serialize};

use crate::client::logging;

pub use crate::client::client_compat::{build_request_url, check_response, join_url_path};


pub use crate::client::tls_config::TlsConfig;


pub const RULER_API_PATH: &str = "/prometheus/config/v1/rules";
pub const LEGACY_API_PATH: &str = "/api/v1/rules";
pub const ERR_RESOURCE_NOT_FOUND: &str = "requested resource not found";
pub const ERR_CONFLICT: &str = "conflict with current state of target resource";
pub const ERR_TOO_MANY_REQUESTS: &str = "too many requests";
pub const ERR_MIMIR_CLIENT_INIT: &str = "Mimir client initialization unsuccessful";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub address: String,
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub tls: TlsConfig,
    #[serde(default)]
    pub sigv4: crate::client::sigv4::SigV4Config,
    #[serde(default)]
    pub use_legacy_routes: bool,
    #[serde(default)]
    pub mimir_http_prefix: String,
    #[serde(default)]
    pub auth_token: String,
    #[serde(default)]
    pub extra_headers: BTreeMap<String, String>,
}

#[derive(Clone, Debug)]
pub struct MimirClient {
    pub user: String,
    pub key: String,
    pub id: String,
    pub endpoint: url::Url,
    pub api_path: String,
    pub auth_token: String,
    pub extra_headers: BTreeMap<String, String>,
    pub(crate) signer: Option<std::sync::Arc<crate::client::sigv4::SigV4Signer>>,
    pub(crate) http_client: reqwest::blocking::Client,
    pub(crate) logger: crate::log::Logger,
}

pub fn path_escape(value: &str) -> String {
    let mut escaped = String::new();
    for byte in value.bytes() {
        if is_path_segment_byte(byte) {
            escaped.push(byte as char);
        } else {
            escaped.push('%');
            escaped.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
            escaped.push(char::from(b"0123456789ABCDEF"[(byte & 15) as usize]));
        }
    }
    escaped
}

fn is_path_segment_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'-' | b'.' | b'_' | b'~' | b'$' | b'&' | b'+' | b'=' | b':' | b'@'
        )
}

pub fn version() -> &'static str {
    crate::version::version()
}

pub fn info() -> String {
    crate::version::info()
}

pub fn user_agent() -> String {
    format!("mimirtool/{} {}", version(), info())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClientErrorKind {
    NotFound,
    Conflict,
    TooManyRequests,
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientError {
    message: String,
    kind: ClientErrorKind,
}

impl ClientError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: ClientErrorKind::Other,
        }
    }

    pub fn is_not_found(&self) -> bool {
        self.kind == ClientErrorKind::NotFound
    }

    pub fn is_conflict(&self) -> bool {
        self.kind == ClientErrorKind::Conflict
    }

    pub fn is_too_many_requests(&self) -> bool {
        self.kind == ClientErrorKind::TooManyRequests
    }

    pub fn wrap(self, prefix: impl std::fmt::Display) -> Self {
        Self {
            message: format!("{prefix}: {}", self.message),
            kind: self.kind,
        }
    }

    pub(crate) fn conflict() -> Self {
        Self::sentinel(ClientErrorKind::Conflict, ERR_CONFLICT)
    }

    fn sentinel(kind: ClientErrorKind, message: &str) -> Self {
        Self {
            message: message.to_string(),
            kind,
        }
    }

    fn matches_text(&self, other: &str) -> bool {
        match self.kind {
            ClientErrorKind::NotFound if other == ERR_RESOURCE_NOT_FOUND => true,
            ClientErrorKind::Conflict if other == ERR_CONFLICT => true,
            ClientErrorKind::TooManyRequests if other == ERR_TOO_MANY_REQUESTS => true,
            _ => self.message == other,
        }
    }
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ClientError {}

impl From<String> for ClientError {
    fn from(message: String) -> Self {
        Self::new(message)
    }
}

impl From<ClientError> for String {
    fn from(err: ClientError) -> Self {
        err.message
    }
}

impl PartialEq<&str> for ClientError {
    fn eq(&self, other: &&str) -> bool {
        self.matches_text(other)
    }
}

impl PartialEq<str> for ClientError {
    fn eq(&self, other: &str) -> bool {
        self.matches_text(other)
    }
}

impl PartialEq<String> for ClientError {
    fn eq(&self, other: &String) -> bool {
        self.matches_text(other)
    }
}

pub fn validate_auth_config(
    user: &str,
    key: &str,
    auth_token: &str,
    sigv4_configured: bool,
) -> Result<(), String> {
    let mut configured = Vec::new();
    if !user.is_empty() || !key.is_empty() {
        configured.push("basic_auth");
    }
    if !auth_token.is_empty() {
        configured.push("auth_token");
    }
    if sigv4_configured {
        configured.push("sigv4");
    }
    if configured.len() > 1 {
        return Err(format!(
            "at most one of basic_auth, auth_token or sigv4 must be configured, got: {}",
            configured.join(", ")
        ));
    }
    Ok(())
}

fn http_client(config: &Config) -> Result<reqwest::blocking::Client, String> {
    let mut builder = reqwest::blocking::Client::builder();
    if let Some(tls) = config.tls.get_tls_config().map_err(|err| err.to_string())? {
        builder = builder.use_preconfigured_tls((*tls.config).clone());
    }
    builder.build().map_err(|err| err.to_string())
}

impl MimirClient {
    pub fn new(config: Config) -> Result<Self, String> {
        Self::new_with_logger(config, crate::log::Logger::default())
    }

    pub fn new_with_logger(config: Config, logger: crate::log::Logger) -> Result<Self, String> {
        let endpoint = url::Url::parse(&config.address).map_err(|err| err.to_string())?;
        validate_auth_config(
            &config.user,
            &config.key,
            &config.auth_token,
            config.sigv4.is_configured(),
        )?;
        config.sigv4.validate()?;
        logging::log_new_client(&logger, &config.address, &config.id);

        let http_client = match http_client(&config) {
            Ok(client) => client,
            Err(_err) => {
                if let Err(tls_err) = config.tls.get_tls_config() {
                    logging::log_tls_files_error(
                        &logger,
                        &config.tls.ca_path,
                        &config.tls.cert_path,
                        &config.tls.key_path,
                        &tls_err.to_string(),
                    );
                }
                return Err(ERR_MIMIR_CLIENT_INIT.to_string());
            }
        };

        let signer = if config.sigv4.is_configured() {
            match crate::client::sigv4::SigV4Signer::new(&config.sigv4) {
                Ok(signer) => Some(std::sync::Arc::new(signer)),
                Err(err) => {
                    logger.error(
                        "error configuring SigV4 for Mimir client",
                        &[("err", err.clone())],
                    );
                    return Err(err);
                }
            }
        } else {
            None
        };

        let api_path = if config.use_legacy_routes {
            join_url_path(&config.mimir_http_prefix, LEGACY_API_PATH)
        } else {
            RULER_API_PATH.to_string()
        };
        Ok(Self {
            user: config.user,
            key: config.key,
            id: config.id,
            endpoint,
            api_path,
            auth_token: config.auth_token,
            extra_headers: config.extra_headers,
            signer,
            http_client,
            logger,
        })
    }

    pub fn build_url(&self, path: &str) -> Result<url::Url, String> {
        build_request_url(self.endpoint.as_str(), path)
    }

    pub fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<reqwest::blocking::Response, String> {
        let url = self.build_url(path)?;
        let mut request = self.http_client.request(method.clone(), url.clone());
        if !self.user.is_empty() {
            request = request.basic_auth(&self.user, Some(&self.key));
        } else if !self.key.is_empty() {
            request = request.basic_auth(&self.id, Some(&self.key));
        } else if !self.auth_token.is_empty() {
            request = request.bearer_auth(&self.auth_token);
        }
        for (key, value) in &self.extra_headers {
            request = request.header(key, value);
        }
        let mut request = request
            .header("X-Scope-OrgID", &self.id)
            .header("User-Agent", user_agent());
        if let Some(body) = body {
            request = request.body(body);
        }
        self.logger.debug(
            "sending request to Grafana Mimir API",
            &[
                ("url", url.as_str().to_string()),
                ("method", method.as_str().to_string()),
            ],
        );
        let mut request = request.build().map_err(|err| err.to_string())?;
        if let Some(signer) = &self.signer {
            signer.sign_request(&mut request)?;
        }
        match self.http_client.execute(request) {
            Ok(response) => Ok(response),
            Err(err) => {
                let err = logging::go_transport_error(method.as_str(), url.as_str(), &err);
                logging::log_send_error(&self.logger, url.as_str(), method.as_str(), &err);
                Err(err)
            }
        }
    }

    pub fn do_request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<reqwest::blocking::Response, ClientError> {
        let mut response = self.request(method.clone(), path, body)?;
        let url = self.build_url(path)?;
        if let Err(err) = self.check_response(&mut response) {
            return Err(err.wrap(format!(
                "{} request to {} failed",
                method.as_str(),
                url.as_str()
            )));
        }
        Ok(response)
    }

    fn check_response(&self, response: &mut reqwest::blocking::Response) -> Result<(), ClientError> {
        let status = response.status();
        let status_line = status.to_string();
        self.logger
            .debug("checking response", &[("status", status_line.clone())]);
        if status.is_success() {
            return Ok(());
        }
        let mut head = Vec::new();
        if let Err(err) = response.by_ref().take(1024).read_to_end(&mut head) {
            return Err(ClientError::new(format!("reading body: {err}")));
        }
        let body_str = String::from_utf8_lossy(&head).into_owned();
        let fields = [("status", status_line.clone()), ("body", body_str)];
        let sentinel = match status.as_u16() {
            404 => Some(ClientError::sentinel(
                ClientErrorKind::NotFound,
                ERR_RESOURCE_NOT_FOUND,
            )),
            409 => Some(ClientError::sentinel(
                ClientErrorKind::Conflict,
                ERR_CONFLICT,
            )),
            429 => Some(ClientError::sentinel(
                ClientErrorKind::TooManyRequests,
                ERR_TOO_MANY_REQUESTS,
            )),
            _ => None,
        };
        if let Some(err) = sentinel {
            self.logger.debug("response", &fields);
            return Err(err);
        }
        self.logger.error("response", &fields);
        if head.is_empty() {
            Err(ClientError::new(format!(
                "server returned HTTP status: {status_line}"
            )))
        } else {
            Err(ClientError::new(format!(
                "server returned HTTP status: {status_line}, body: {}",
                crate::client::client_compat::go_quote_body(&head)
            )))
        }
    }

    pub fn query(&self, query: &str) -> Result<reqwest::blocking::Response, ClientError> {
        let path = format!(
            "/prometheus/api/v1/query?query={}&time={}",
            url::form_urlencoded::byte_serialize(query.as_bytes()).collect::<String>(),
            chrono::Utc::now().timestamp()
        );
        self.do_request(reqwest::Method::GET, &path, None)
    }
}

//! Go flag-compatible CLI parsing and exact -h/-help output for metaconvert.
//!
//! Ported from github.com/grafana/mimir/cmd/metaconvert/main.go's flag registration and
//! from Go's standard flag package (FlagSet.Parse, failf, PrintDefaults). The full set of
//! bucket flags is registered through mimir_config; their names, defaults and Go type labels
//! are verified against the upstream binary by the twin conformance test.

use mimir_config::{BucketConfig, ConfigError, FlagSet, LogLevel};

/// One flag's entry in Go flag.PrintDefaults output.
#[derive(Debug, Clone, Copy)]
pub struct FlagHelp {
    pub name: &'static str,
    pub type_name: &'static str,
    pub usage: &'static str,
}

/// All 98 flags in Go -h output order, with Go type labels and usage text.
pub static FLAGS: &[FlagHelp] = &[
    FlagHelp { name: "azure.account-key", type_name: "value", usage: "Azure storage account key. If unset, Azure managed identities will be used for authentication instead." },
    FlagHelp { name: "azure.account-name", type_name: "string", usage: "Azure storage account name" },
    FlagHelp { name: "azure.connection-string", type_name: "connection-string", usage: "If connection-string is set, the value of `endpoint-suffix` will not be used. Use this method over `account-key` if you need to authenticate via a SAS token. Or if you use the Azurite emulator." },
    FlagHelp { name: "azure.container-name", type_name: "string", usage: "Azure storage container name" },
    FlagHelp { name: "azure.endpoint-suffix", type_name: "string", usage: "Azure storage endpoint suffix without schema. The account name will be prefixed to this value to create the FQDN. If set to empty string, default endpoint suffix is used." },
    FlagHelp { name: "azure.expect-continue-timeout", type_name: "duration", usage: "The time to wait for a server's first response headers after fully writing the request headers if the request has an Expect header. Set to 0 to send the request body immediately." },
    FlagHelp { name: "azure.http.force-attempt-http2", type_name: "", usage: "If enabled, the HTTP client attempts HTTP/2 for HTTPS connections. Without this option, a client with a custom TLS configuration uses HTTP/1.1." },
    FlagHelp { name: "azure.http.idle-conn-timeout", type_name: "duration", usage: "The time an idle connection remains idle before closing." },
    FlagHelp { name: "azure.http.insecure-skip-verify", type_name: "", usage: "If the client connects to object storage via HTTPS and this option is enabled, the client accepts any certificate and hostname." },
    FlagHelp { name: "azure.http.response-header-timeout", type_name: "duration", usage: "The amount of time the client waits for a server's response headers." },
    FlagHelp { name: "azure.http.tls-ca-path", type_name: "string", usage: "Path to the Certificate Authority (CA) certificates to validate the server certificate. If not set, the host's root CA certificates are used." },
    FlagHelp { name: "azure.http.tls-cert-path", type_name: "string", usage: "Path to the client certificate, which is used for authenticating with the server. This setting also requires you to configure the key path." },
    FlagHelp { name: "azure.http.tls-key-path", type_name: "string", usage: "Path to the key for the client certificate. This setting also requires you to configure the client certificate." },
    FlagHelp { name: "azure.http.tls-server-name", type_name: "string", usage: "Override the expected name on the server certificate." },
    FlagHelp { name: "azure.max-connections-per-host", type_name: "int", usage: "Maximum number of connections per host. Set to 0 for no limit. The limit applies per bucket client, and a single process can create several clients for the same storage configuration, so its total connections to a host can exceed this value." },
    FlagHelp { name: "azure.max-idle-connections", type_name: "int", usage: "Maximum number of idle (keep-alive) connections across all hosts. Set to 0 for no limit." },
    FlagHelp { name: "azure.max-idle-connections-per-host", type_name: "int", usage: "Maximum number of idle (keep-alive) connections to keep per-host. Set to 0 to use a built-in default value of 2." },
    FlagHelp { name: "azure.max-retries", type_name: "int", usage: "Number of retries for recoverable errors" },
    FlagHelp { name: "azure.tls-handshake-timeout", type_name: "duration", usage: "Maximum time to wait for a TLS handshake. Set to 0 for no limit." },
    FlagHelp { name: "azure.user-assigned-id", type_name: "string", usage: "User assigned managed identity. If empty, then System assigned identity is used." },
    FlagHelp { name: "backend", type_name: "string", usage: "Backend storage to use. Supported backends are: s3, gcs, azure, swift, filesystem." },
    FlagHelp { name: "dry-run", type_name: "", usage: "Don't make changes; only report what needs to be done" },
    FlagHelp { name: "filesystem.dir", type_name: "string", usage: "Local filesystem storage directory." },
    FlagHelp { name: "gcs.bucket-name", type_name: "string", usage: "GCS bucket name" },
    FlagHelp { name: "gcs.enable-upload-retries", type_name: "", usage: "Enable automatic retries for GCS uploads using the RetryAlways policy. Uploads will be retried on transient errors. Note: this does not guarantee idempotency." },
    FlagHelp { name: "gcs.expect-continue-timeout", type_name: "duration", usage: "The time to wait for a server's first response headers after fully writing the request headers if the request has an Expect header. Set to 0 to send the request body immediately." },
    FlagHelp { name: "gcs.http.force-attempt-http2", type_name: "", usage: "If enabled, the HTTP client attempts HTTP/2 for HTTPS connections. Without this option, a client with a custom TLS configuration uses HTTP/1.1." },
    FlagHelp { name: "gcs.http.idle-conn-timeout", type_name: "duration", usage: "The time an idle connection remains idle before closing." },
    FlagHelp { name: "gcs.http.insecure-skip-verify", type_name: "", usage: "If the client connects to object storage via HTTPS and this option is enabled, the client accepts any certificate and hostname." },
    FlagHelp { name: "gcs.http.response-header-timeout", type_name: "duration", usage: "The amount of time the client waits for a server's response headers." },
    FlagHelp { name: "gcs.http.tls-ca-path", type_name: "string", usage: "Path to the Certificate Authority (CA) certificates to validate the server certificate. If not set, the host's root CA certificates are used." },
    FlagHelp { name: "gcs.http.tls-cert-path", type_name: "string", usage: "Path to the client certificate, which is used for authenticating with the server. This setting also requires you to configure the key path." },
    FlagHelp { name: "gcs.http.tls-key-path", type_name: "string", usage: "Path to the key for the client certificate. This setting also requires you to configure the client certificate." },
    FlagHelp { name: "gcs.http.tls-server-name", type_name: "string", usage: "Override the expected name on the server certificate." },
    FlagHelp { name: "gcs.max-connections-per-host", type_name: "int", usage: "Maximum number of connections per host. Set to 0 for no limit. The limit applies per bucket client, and a single process can create several clients for the same storage configuration, so its total connections to a host can exceed this value." },
    FlagHelp { name: "gcs.max-idle-connections", type_name: "int", usage: "Maximum number of idle (keep-alive) connections across all hosts. Set to 0 for no limit." },
    FlagHelp { name: "gcs.max-idle-connections-per-host", type_name: "int", usage: "Maximum number of idle (keep-alive) connections to keep per-host. Set to 0 to use a built-in default value of 2." },
    FlagHelp { name: "gcs.max-retries", type_name: "int", usage: "Maximum number of attempts for GCS operations (0 = unlimited, 1 = no retries). Applies to both regular and upload retry modes." },
    FlagHelp { name: "gcs.service-account", type_name: "value", usage: "JSON either from a Google Developers Console client_credentials.json file, or a Google Developers service account key. Needs to be valid JSON, not a filesystem path." },
    FlagHelp { name: "gcs.tls-handshake-timeout", type_name: "duration", usage: "Maximum time to wait for a TLS handshake. Set to 0 for no limit." },
    FlagHelp { name: "log.format", type_name: "string", usage: "Output log messages in the given format. Valid formats: [logfmt, json]" },
    FlagHelp { name: "log.level", type_name: "value", usage: "Only log messages with the given severity or above. Valid levels: [debug, info, warn, error]" },
    FlagHelp { name: "s3.access-key-id", type_name: "string", usage: "S3 access key ID" },
    FlagHelp { name: "s3.bucket-lookup-type", type_name: "value", usage: "Bucket lookup style type, used to access bucket in S3-compatible service. Default is auto. Supported values are: auto, path, virtual-hosted." },
    FlagHelp { name: "s3.bucket-name", type_name: "string", usage: "S3 bucket name" },
    FlagHelp { name: "s3.dualstack-enabled", type_name: "", usage: "When enabled, direct all AWS S3 requests to the dual-stack IPv4/IPv6 endpoint for the configured region." },
    FlagHelp { name: "s3.endpoint", type_name: "string", usage: "The S3 bucket endpoint. It could be an AWS S3 endpoint listed at https://docs.aws.amazon.com/general/latest/gr/s3.html or the address of an S3-compatible service in hostname:port format." },
    FlagHelp { name: "s3.expect-continue-timeout", type_name: "duration", usage: "The time to wait for a server's first response headers after fully writing the request headers if the request has an Expect header. Set to 0 to send the request body immediately." },
    FlagHelp { name: "s3.http.force-attempt-http2", type_name: "", usage: "If enabled, the HTTP client attempts HTTP/2 for HTTPS connections. Without this option, a client with a custom TLS configuration uses HTTP/1.1." },
    FlagHelp { name: "s3.http.idle-conn-timeout", type_name: "duration", usage: "The time an idle connection remains idle before closing." },
    FlagHelp { name: "s3.http.insecure-skip-verify", type_name: "", usage: "If the client connects to object storage via HTTPS and this option is enabled, the client accepts any certificate and hostname." },
    FlagHelp { name: "s3.http.response-header-timeout", type_name: "duration", usage: "The amount of time the client waits for a server's response headers." },
    FlagHelp { name: "s3.http.tls-ca-path", type_name: "string", usage: "Path to the Certificate Authority (CA) certificates to validate the server certificate. If not set, the host's root CA certificates are used." },
    FlagHelp { name: "s3.http.tls-cert-path", type_name: "string", usage: "Path to the client certificate, which is used for authenticating with the server. This setting also requires you to configure the key path." },
    FlagHelp { name: "s3.http.tls-key-path", type_name: "string", usage: "Path to the key for the client certificate. This setting also requires you to configure the client certificate." },
    FlagHelp { name: "s3.http.tls-server-name", type_name: "string", usage: "Override the expected name on the server certificate." },
    FlagHelp { name: "s3.insecure", type_name: "", usage: "If enabled, use http:// for the S3 endpoint instead of https://. This could be useful in local dev/test environments while using an S3-compatible backend storage, like Minio." },
    FlagHelp { name: "s3.list-objects-version", type_name: "string", usage: "Use a specific version of the S3 list object API. Supported values are v1 or v2. Default is unset." },
    FlagHelp { name: "s3.max-connections-per-host", type_name: "int", usage: "Maximum number of connections per host. Set to 0 for no limit. The limit applies per bucket client, and a single process can create several clients for the same storage configuration, so its total connections to a host can exceed this value." },
    FlagHelp { name: "s3.max-idle-connections", type_name: "int", usage: "Maximum number of idle (keep-alive) connections across all hosts. Set to 0 for no limit." },
    FlagHelp { name: "s3.max-idle-connections-per-host", type_name: "int", usage: "Maximum number of idle (keep-alive) connections to keep per-host. Set to 0 to use a built-in default value of 2." },
    FlagHelp { name: "s3.native-aws-auth-enabled", type_name: "", usage: "If enabled, it will use the default authentication methods of the AWS SDK for go based on known environment variables and known AWS config files." },
    FlagHelp { name: "s3.part-size", type_name: "uint", usage: "The minimum file size in bytes used for multipart uploads. If 0, the value is optimally computed for each object." },
    FlagHelp { name: "s3.region", type_name: "string", usage: "S3 region. If unset, the client will issue a S3 GetBucketLocation API call to autodetect it." },
    FlagHelp { name: "s3.secret-access-key", type_name: "value", usage: "S3 secret access key" },
    FlagHelp { name: "s3.send-content-md5", type_name: "", usage: "If enabled, a Content-MD5 header is sent with S3 Put Object requests. Consumes more resources to compute the MD5, but may improve compatibility with object storage services that do not support checksums." },
    FlagHelp { name: "s3.session-token", type_name: "value", usage: "S3 session token" },
    FlagHelp { name: "s3.signature-version", type_name: "string", usage: "The signature version to use for authenticating against S3. Supported values are: v4, v2." },
    FlagHelp { name: "s3.sse.kms-encryption-context", type_name: "string", usage: "KMS Encryption Context used for object encryption. It expects JSON formatted string." },
    FlagHelp { name: "s3.sse.kms-key-id", type_name: "string", usage: "KMS Key ID used to encrypt objects in S3" },
    FlagHelp { name: "s3.sse.type", type_name: "string", usage: "Enable AWS Server Side Encryption. Supported values: SSE-KMS, SSE-S3." },
    FlagHelp { name: "s3.storage-class", type_name: "string", usage: "The S3 storage class to use, not set by default. Details can be found at https://aws.amazon.com/s3/storage-classes/. Supported values are: STANDARD, REDUCED_REDUNDANCY, STANDARD_IA, ONEZONE_IA, INTELLIGENT_TIERING, GLACIER, DEEP_ARCHIVE, OUTPOSTS, GLACIER_IR, SNOW, EXPRESS_ONEZONE, FSX_OPENZFS, FSX_ONTAP" },
    FlagHelp { name: "s3.sts-endpoint", type_name: "string", usage: "Accessing S3 resources using temporary, secure credentials provided by AWS Security Token Service." },
    FlagHelp { name: "s3.tls-handshake-timeout", type_name: "duration", usage: "Maximum time to wait for a TLS handshake. Set to 0 for no limit." },
    FlagHelp { name: "s3.trace.enabled", type_name: "", usage: "When enabled, low-level S3 HTTP operation information is logged at the debug level." },
    FlagHelp { name: "storage-prefix", type_name: "string", usage: "Prefix for all objects stored in the backend storage. For simplicity, it may only contain digits and English alphabet letters." },
    FlagHelp { name: "swift.application-credential-id", type_name: "string", usage: "OpenStack Swift application credential id" },
    FlagHelp { name: "swift.application-credential-name", type_name: "string", usage: "OpenStack Swift application credential name" },
    FlagHelp { name: "swift.application-credential-secret", type_name: "value", usage: "OpenStack Swift application credential secret" },
    FlagHelp { name: "swift.auth-url", type_name: "string", usage: "OpenStack Swift authentication URL" },
    FlagHelp { name: "swift.auth-version", type_name: "int", usage: "OpenStack Swift authentication API version. 0 to autodetect." },
    FlagHelp { name: "swift.connect-timeout", type_name: "duration", usage: "Time after which a connection attempt is aborted." },
    FlagHelp { name: "swift.container-name", type_name: "string", usage: "Name of the OpenStack Swift container to put chunks in." },
    FlagHelp { name: "swift.domain-id", type_name: "string", usage: "OpenStack Swift user's domain ID." },
    FlagHelp { name: "swift.domain-name", type_name: "string", usage: "OpenStack Swift user's domain name." },
    FlagHelp { name: "swift.max-retries", type_name: "int", usage: "Max retries on requests error." },
    FlagHelp { name: "swift.password", type_name: "value", usage: "OpenStack Swift API key." },
    FlagHelp { name: "swift.project-domain-id", type_name: "string", usage: "ID of the OpenStack Swift project's domain (v3 auth only), only needed if it differs the from user domain." },
    FlagHelp { name: "swift.project-domain-name", type_name: "string", usage: "Name of the OpenStack Swift project's domain (v3 auth only), only needed if it differs from the user domain." },
    FlagHelp { name: "swift.project-id", type_name: "string", usage: "OpenStack Swift project ID (v2,v3 auth only)." },
    FlagHelp { name: "swift.project-name", type_name: "string", usage: "OpenStack Swift project name (v2,v3 auth only)." },
    FlagHelp { name: "swift.region-name", type_name: "string", usage: "OpenStack Swift Region to use (v2,v3 auth only)." },
    FlagHelp { name: "swift.request-timeout", type_name: "duration", usage: "Time after which an idle request is aborted. The timeout watchdog is reset each time some data is received, so the timeout triggers after X time no data is received on a request." },
    FlagHelp { name: "swift.user-domain-id", type_name: "string", usage: "OpenStack Swift user's domain ID." },
    FlagHelp { name: "swift.user-domain-name", type_name: "string", usage: "OpenStack Swift user's domain name." },
    FlagHelp { name: "swift.user-id", type_name: "string", usage: "OpenStack Swift user ID." },
    FlagHelp { name: "swift.username", type_name: "string", usage: "OpenStack Swift username." },
    FlagHelp { name: "tenant", type_name: "string", usage: "Tenant to process" },
];

/// cfg is metaconvert's config (cmd/metaconvert/main.go).
#[derive(Clone, Debug)]
pub struct Config {
    pub log_level: LogLevel,
    pub log_format: String,
    pub bucket: BucketConfig,
    pub dry_run: bool,
    pub tenant: String,
}

impl Default for Config {
    fn default() -> Self {
        let mut cfg = Self {
            log_level: LogLevel::Info,
            log_format: String::new(),
            bucket: BucketConfig::default(),
            dry_run: false,
            tenant: String::new(),
        };
        // metaconvert uses flagext defaults: the filesystem directory is empty, not "blocks".
        cfg.bucket.backend_cfg.filesystem.dir = String::new();
        cfg
    }
}

/// Registers exactly the flags metaconvert registers, in Go order (flag order does not affect
/// the alphabetically sorted help output, but parsing and defaults do).
pub fn register_flags(fs: &mut FlagSet<Config>, cfg: &Config) {
    fs.log_level_var(
        "log.level",
        cfg.log_level,
        "Only log messages with the given severity or above. Valid levels: [debug, info, warn, error]",
        |c| &c.log_level,
        |c| &mut c.log_level,
    );
    cfg.bucket
        .register_flags_into_with_dir("", "", fs, |c| &c.bucket, |c| &mut c.bucket);
    fs.string_var(
        "log.format",
        "logfmt",
        "Output log messages in the given format. Valid formats: [logfmt, json]",
        |c| &c.log_format,
        |c| &mut c.log_format,
    );
    fs.bool_var(
        "dry-run",
        false,
        "Don't make changes; only report what needs to be done",
        |c| &c.dry_run,
        |c| &mut c.dry_run,
    );
    fs.string_var(
        "tenant",
        "",
        "Tenant to process",
        |c| &c.tenant,
        |c| &mut c.tenant,
    );
}

/// Runs Go flag.FlagSet.Parse semantics for -h/-help (exit 0) and parse errors (exit 2).
pub enum ParseOutcome {
    Run(Box<Config>),
    Exit { code: i32, stderr: String },
}

pub fn parse_args(prog: &str, args: &[String]) -> ParseOutcome {
    let mut cfg = Config::default();
    let mut fs = FlagSet::new();
    register_flags(&mut fs, &cfg);

    // flag.Parse's special -h/-help handling happens before any registered lookup and exits
    // immediately with ErrHelp (status 0). Detect whether parsing would reach one of them.
    if help_requested(args) {
        return ParseOutcome::Exit {
            code: 0,
            stderr: usage(prog),
        };
    }

    // Go's flag package prints the error and then calls usage() before ExitOnError exits 2.
    let parsed = fs.parse(&mut cfg, args);
    match parsed {
        Ok(rest) => {
            if !rest.is_empty() {
                return ParseOutcome::Exit {
                    code: 1,
                    stderr: format!(
                        "the command does not support any argument, but some were provided: {}\n",
                        rest.join(" ")
                    ),
                };
            }
            ParseOutcome::Run(Box::new(cfg))
        }
        Err(ConfigError::Flag(msg)) if msg == "flag: help requested" => ParseOutcome::Exit {
            code: 0,
            stderr: usage(prog),
        },
        Err(ConfigError::Flag(msg)) => ParseOutcome::Exit {
            code: 2,
            stderr: format!("{msg}\n{}", usage(prog)),
        },
        Err(err) => ParseOutcome::Exit {
            code: 2,
            stderr: format!("{err}\n{}", usage(prog)),
        },
    }
}

/// metaconvert's custom flag.Usage:
/// fmt.Fprintln(out, os.Args[0], "is a tool ...") then "Flags:" then flag.PrintDefaults().
pub fn usage(prog: &str) -> String {
    let mut out = String::new();
    out.push_str(prog);
    out.push_str(" is a tool to update meta.json files to conform to Mimir requirements.\n");
    out.push_str("Flags:\n");
    for f in FLAGS {
        let mut line = format!("  -{}", f.name);
        if !f.type_name.is_empty() {
            line.push(' ');
            line.push_str(f.type_name);
        }
        if line.len() <= 4 {
            line.push('\t');
        } else {
            line.push_str("\n    \t");
        }
        line.push_str(f.usage);
        if let Some(default) = default_annotation(f.name) {
            line.push_str(" (default ");
            line.push_str(&default);
            line.push(')');
        }
        out.push_str(&line);
        out.push('\n');
    }
    out
}

fn default_annotation(name: &str) -> Option<String> {
    match name {
        "azure.connection-string" => None,
        "azure.expect-continue-timeout" => Some("1s".into()),
        "azure.http.idle-conn-timeout" => Some("1m30s".into()),
        "azure.http.response-header-timeout" => Some("2m0s".into()),
        "azure.tls-handshake-timeout" => Some("10s".into()),
        "azure.max-idle-connections" => Some("100".into()),
        "azure.max-idle-connections-per-host" => Some("100".into()),
        "azure.max-retries" => Some("20".into()),
        "backend" => Some("\"filesystem\"".into()),
        "gcs.enable-upload-retries" => Some("true".into()),
        "gcs.expect-continue-timeout" => Some("1s".into()),
        "gcs.http.idle-conn-timeout" => Some("1m30s".into()),
        "gcs.http.response-header-timeout" => Some("2m0s".into()),
        "gcs.tls-handshake-timeout" => Some("10s".into()),
        "gcs.max-idle-connections" => Some("100".into()),
        "gcs.max-idle-connections-per-host" => Some("100".into()),
        "gcs.max-retries" => Some("20".into()),
        "log.format" => Some("\"logfmt\"".into()),
        "log.level" => Some("info".into()),
        "s3.bucket-lookup-type" => None,
        "s3.dualstack-enabled" => Some("true".into()),
        "s3.expect-continue-timeout" => Some("1s".into()),
        "s3.http.idle-conn-timeout" => Some("1m30s".into()),
        "s3.http.response-header-timeout" => Some("2m0s".into()),
        "s3.http.tls-handshake-timeout" => Some("10s".into()),
        "s3.max-idle-connections" => Some("100".into()),
        "s3.max-idle-connections-per-host" => Some("100".into()),
        "s3.signature-version" => Some("\"v4\"".into()),
        "s3.tls-handshake-timeout" => Some("10s".into()),
        "swift.auth-version" => None,
        "swift.connect-timeout" => Some("10s".into()),
        "swift.max-retries" => Some("3".into()),
        "swift.request-timeout" => Some("5s".into()),
        _ => None,
    }
}

fn help_requested(args: &[String]) -> bool {
    let mut i = 0;
    while i < args.len() {
        let s = &args[i];
        if s.len() < 2 || !s.starts_with('-') {
            return false;
        }
        let mut num_minuses = 1;
        if s.as_bytes()[1] == b'-' {
            num_minuses += 1;
            if s.len() == 2 {
                return false;
            }
        }
        let mut name = &s[num_minuses..];
        if name.is_empty() || name.starts_with('-') || name.starts_with('=') {
            return false;
        }
        let mut has_value = false;
        if let Some(eq_pos) = name.find('=') {
            name = &name[..eq_pos];
            has_value = true;
        }
        if name == "h" || name == "help" {
            return true;
        }
        let Some(flag) = FLAGS.iter().find(|f| f.name == name) else {
            return false;
        };
        if flag.type_name.is_empty() || has_value {
            i += 1;
        } else if i + 1 < args.len() {
            i += 2;
        } else {
            return false;
        }
    }
    false
}

/// Go flagext.ParseFlagsWithoutArguments: no positional arguments are supported.
pub fn parse_flags_without_arguments(
    fs: &mut FlagSet<Config>,
    cfg: &mut Config,
    args: &[String],
) -> Result<(), ConfigError> {
    let rest = fs.parse(cfg, args)?;
    if !rest.is_empty() {
        return Err(ConfigError::Flag(format!(
            "the command does not support any argument, but some were provided: {}",
            rest.join(" ")
        )));
    }
    Ok(())
}

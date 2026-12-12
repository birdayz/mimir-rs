//! Configuration for the continuous test tool.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/config.go,
//! client.go, manager.go, write_read_series.go, write_read_ooo.go,
//! and ingest_storage_record.go (flag defaults).

use std::time::Duration;

use mimir_config::{KafkaConfig, MimirConfig, URLValue};

use crate::util::WriteProtocol;

pub const DEFAULT_TENANT: &str = "anonymous";
pub const DEFAULT_USER_AGENT: &str = "mimir-continuous-test";

#[derive(Clone, Debug)]
pub struct ClientConfig {
    pub tenant_id: String,
    pub basic_auth_user: String,
    pub basic_auth_password: String,
    pub bearer_token: String,
    pub write_base_endpoint: URLValue,
    pub write_batch_size: usize,
    pub write_timeout: Duration,
    pub write_protocol: WriteProtocol,
    pub read_base_endpoint: URLValue,
    pub read_timeout: Duration,
    pub request_debug: bool,
    pub user_agent: String,
    pub cluster_validation_label: String,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            tenant_id: DEFAULT_TENANT.to_string(),
            basic_auth_user: String::new(),
            basic_auth_password: String::new(),
            bearer_token: String::new(),
            write_base_endpoint: URLValue::default(),
            write_batch_size: 1000,
            write_timeout: Duration::from_secs(5),
            write_protocol: WriteProtocol::Prometheus,
            read_base_endpoint: URLValue::default(),
            read_timeout: Duration::from_secs(60),
            request_debug: false,
            user_agent: DEFAULT_USER_AGENT.to_string(),
            cluster_validation_label: String::new(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ManagerConfig {
    pub smoke_test: bool,
    pub run_interval: Duration,
}

impl Default for ManagerConfig {
    fn default() -> Self {
        Self {
            smoke_test: false,
            run_interval: Duration::from_secs(5 * 60),
        }
    }
}

#[derive(Clone, Debug)]
pub struct WriteReadSeriesTestConfig {
    pub num_series: i64,
    pub max_query_age: Duration,
    pub with_floats: bool,
    pub with_histograms: bool,
    pub fan_out_query: bool,
}

impl Default for WriteReadSeriesTestConfig {
    fn default() -> Self {
        Self {
            num_series: 1000,
            max_query_age: Duration::from_secs(48 * 3600),
            with_floats: true,
            with_histograms: false,
            fan_out_query: false,
        }
    }
}

#[derive(Clone, Debug)]
pub struct IngestStorageRecordTestConfig {
    pub enabled: bool,
    pub kafka: KafkaConfig,
    pub consumer_group: String,
    pub max_jump_limit_per_partition: i64,
    pub max_records_per_run: i64,
    pub records_processed_percent: i64,
}

impl Default for IngestStorageRecordTestConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            kafka: KafkaConfig::default(),
            consumer_group: "ingest-storage-record".to_string(),
            max_jump_limit_per_partition: 500_000_000,
            max_records_per_run: 200_000,
            records_processed_percent: 5,
        }
    }
}

#[derive(Clone, Debug)]
pub struct WriteReadOOOTestConfig {
    pub enabled: bool,
    pub num_series: i64,
    pub max_ooo_lag: Duration,
    pub max_query_age: Duration,
}

impl Default for WriteReadOOOTestConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            num_series: 5000,
            max_ooo_lag: Duration::from_secs(3600),
            max_query_age: Duration::from_secs(7 * 24 * 3600),
        }
    }
}

impl WriteReadOOOTestConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.num_series <= 0 {
            return Err("the number of series must be greater than 0".to_string());
        }
        if self.max_ooo_lag >= crate::write_read_ooo::OOO_TEST_WRITE_MAX_AGE {
            return Err(format!(
                "the max OOO lag ({}) must be less than the max write age and OOO window for the cell ({})",
                humantime_duration(self.max_ooo_lag),
                humantime_duration(crate::write_read_ooo::OOO_TEST_WRITE_MAX_AGE)
            ));
        }
        Ok(())
    }
}

pub(crate) fn humantime_duration(d: Duration) -> String {
    mimir_config::format_go_duration(d.as_nanos() as i64)
}

#[derive(Clone, Debug, Default)]
pub struct Config {
    pub client: ClientConfig,
    pub manager: ManagerConfig,
    pub write_read_series_test: WriteReadSeriesTestConfig,
    pub ingest_storage_record_test: IngestStorageRecordTestConfig,
    pub write_read_ooo_test: WriteReadOOOTestConfig,
}

impl Config {
    pub fn register_flags_into<T: 'static>(
        &self,
        f: &mut mimir_config::FlagSet<T>,
        get: impl Fn(&T) -> &Self + Copy + 'static,
        get_mut: impl Fn(&mut T) -> &mut Self + Copy + 'static,
    ) {
        f.string_var(
            "tests.tenant-id",
            &self.client.tenant_id,
            "The tenant ID to use to write and read metrics in tests.",
            move |t| &get(t).client.tenant_id,
            move |t| &mut get_mut(t).client.tenant_id,
        );
        f.string_var(
            "tests.basic-auth-user",
            &self.client.basic_auth_user,
            "The username to use for HTTP bearer authentication. (mutually exclusive with bearer-token flag)",
            move |t| &get(t).client.basic_auth_user,
            move |t| &mut get_mut(t).client.basic_auth_user,
        );
        f.string_var(
            "tests.basic-auth-password",
            &self.client.basic_auth_password,
            "The password to use for HTTP bearer authentication. (mutually exclusive with bearer-token flag)",
            move |t| &get(t).client.basic_auth_password,
            move |t| &mut get_mut(t).client.basic_auth_password,
        );
        f.string_var(
            "tests.bearer-token",
            &self.client.bearer_token,
            "The bearer token to use for HTTP bearer authentication. (mutually exclusive with basic-auth flags)",
            move |t| &get(t).client.bearer_token,
            move |t| &mut get_mut(t).client.bearer_token,
        );
        f.register_raw(
            "tests.write-endpoint",
            false,
            "value",
            self.client.write_base_endpoint.to_string(),
            "The base endpoint on the write path. The URL should have no trailing slash. The specific API path is appended by the tool to the URL, for example /api/v1/push for the remote write API endpoint, so the configured URL must not include it.",
            move |t, s| {
                get_mut(t).client.write_base_endpoint.set(s)?;
                Ok(())
            },
            move |t| get(t).client.write_base_endpoint.to_string(),
        );
        f.register_raw(
            "tests.write-batch-size",
            false,
            "int",
            self.client.write_batch_size.to_string(),
            "The maximum number of series to write in a single request.",
            move |t, s| {
                let v: i64 = s
                    .parse()
                    .map_err(|_| mimir_config::ConfigError::Flag("invalid int".to_string()))?;
                get_mut(t).client.write_batch_size = v.max(0) as usize;
                Ok(())
            },
            move |t| get(t).client.write_batch_size.to_string(),
        );
        register_duration_flag(
            f,
            "tests.write-timeout",
            self.client.write_timeout,
            "The timeout for a single write request.",
            move |t| get(t).client.write_timeout,
            move |t, v| get_mut(t).client.write_timeout = v,
        );
        f.register_raw(
            "tests.write-protocol",
            false,
            "value",
            self.client.write_protocol.to_string(),
            "The protocol to use to write series data. Supported values are: prometheus, prometheus2, otlp-http (default \"prometheus\")",
            move |t, s| {
                get_mut(t).client.write_protocol =
                    WriteProtocol::parse(s).map_err(mimir_config::ConfigError::Flag)?;
                Ok(())
            },
            move |t| get(t).client.write_protocol.to_string(),
        );
        f.register_raw(
            "tests.read-endpoint",
            false,
            "value",
            self.client.read_base_endpoint.to_string(),
            "The base endpoint on the read path. The URL should have no trailing slash. The specific API path is appended by the tool to the URL, for example /api/v1/query_range for range query API, so the configured URL must not include it.",
            move |t, s| {
                get_mut(t).client.read_base_endpoint.set(s)?;
                Ok(())
            },
            move |t| get(t).client.read_base_endpoint.to_string(),
        );
        register_duration_flag(
            f,
            "tests.read-timeout",
            self.client.read_timeout,
            "The timeout for a single read request.",
            move |t| get(t).client.read_timeout,
            move |t, v| get_mut(t).client.read_timeout = v,
        );
        f.bool_var(
            "tests.send-chunks-debugging-header",
            self.client.request_debug,
            "Request debugging on the server side via header.",
            move |t| &get(t).client.request_debug,
            move |t| &mut get_mut(t).client.request_debug,
        );
        f.string_var(
            "tests.client.user-agent",
            &self.client.user_agent,
            "The value the Mimir client should send in the User-Agent header.",
            move |t| &get(t).client.user_agent,
            move |t| &mut get_mut(t).client.user_agent,
        );
        f.string_var(
            "tests.client.cluster-validation.label",
            &self.client.cluster_validation_label,
            "Optionally define the cluster validation label.",
            move |t| &get(t).client.cluster_validation_label,
            move |t| &mut get_mut(t).client.cluster_validation_label,
        );
        f.bool_var(
            "tests.smoke-test",
            self.manager.smoke_test,
            "Run a smoke test, i.e. run all tests once and exit.",
            move |t| &get(t).manager.smoke_test,
            move |t| &mut get_mut(t).manager.smoke_test,
        );
        register_duration_flag(
            f,
            "tests.run-interval",
            self.manager.run_interval,
            "How frequently tests should run.",
            move |t| get(t).manager.run_interval,
            move |t, v| get_mut(t).manager.run_interval = v,
        );
        f.i64_var(
            "tests.write-read-series-test.num-series",
            self.write_read_series_test.num_series,
            "Number of series used for the test.",
            move |t| &get(t).write_read_series_test.num_series,
            move |t| &mut get_mut(t).write_read_series_test.num_series,
        );
        register_duration_flag(
            f,
            "tests.write-read-series-test.max-query-age",
            self.write_read_series_test.max_query_age,
            "How back in the past metrics can be queried at most.",
            move |t| get(t).write_read_series_test.max_query_age,
            move |t, v| get_mut(t).write_read_series_test.max_query_age = v,
        );
        f.bool_var(
            "tests.write-read-series-test.float-samples-enabled",
            self.write_read_series_test.with_floats,
            "Set to true to use float samples",
            move |t| &get(t).write_read_series_test.with_floats,
            move |t| &mut get_mut(t).write_read_series_test.with_floats,
        );
        f.bool_var(
            "tests.write-read-series-test.histogram-samples-enabled",
            self.write_read_series_test.with_histograms,
            "Set to true to use native histogram samples",
            move |t| &get(t).write_read_series_test.with_histograms,
            move |t| &mut get_mut(t).write_read_series_test.with_histograms,
        );
        f.bool_var(
            "tests.write-read-series-test.fan-out-query-enabled",
            self.write_read_series_test.fan_out_query,
            "Set to true to additionally run each test query with a regex metric-name matcher. This prevents the query from being pinned to a single ingest-storage compartment, forcing the read path to fan out across all compartments and validating cross-compartment query result merging. Roughly doubles the number of queries issued per run.",
            move |t| &get(t).write_read_series_test.fan_out_query,
            move |t| &mut get_mut(t).write_read_series_test.fan_out_query,
        );
        f.bool_var(
            "tests.ingest-storage-record.enabled",
            self.ingest_storage_record_test.enabled,
            "Whether the test for ingest-storage record correctness is enabled.",
            move |t| &get(t).ingest_storage_record_test.enabled,
            move |t| &mut get_mut(t).ingest_storage_record_test.enabled,
        );
        f.string_var(
            "tests.ingest-storage-record.consumer-group",
            &self.ingest_storage_record_test.consumer_group,
            "The Kafka consumer group used for getting/setting commmitted offsets.",
            move |t| &get(t).ingest_storage_record_test.consumer_group,
            move |t| &mut get_mut(t).ingest_storage_record_test.consumer_group,
        );
        f.i64_var(
            "tests.ingest-storage-record.max-jump-size",
            self.ingest_storage_record_test.max_jump_limit_per_partition,
            "If a partition increases by this many offsets in a run, we skip processing it, to protect against downloading unexpectedly huge batches.",
            move |t| &get(t).ingest_storage_record_test.max_jump_limit_per_partition,
            move |t| &mut get_mut(t).ingest_storage_record_test.max_jump_limit_per_partition,
        );
        f.i64_var(
            "tests.ingest-storage-record.max-records-per-run",
            self.ingest_storage_record_test.max_records_per_run,
            "Limit on the number of total records to be processed in a run, to keep memory bounded in large cells. This limit is approximate, we might go over by a partial fetch.",
            move |t| &get(t).ingest_storage_record_test.max_records_per_run,
            move |t| &mut get_mut(t).ingest_storage_record_test.max_records_per_run,
        );
        f.i64_var(
            "tests.ingest-storage-record.records-processed-percent",
            self.ingest_storage_record_test.records_processed_percent,
            "The approximate percent of records to actually fetch and compare.",
            move |t| &get(t).ingest_storage_record_test.records_processed_percent,
            move |t| {
                &mut get_mut(t)
                    .ingest_storage_record_test
                    .records_processed_percent
            },
        );
        f.bool_var(
            "tests.write-read-ooo-test.enabled",
            self.write_read_ooo_test.enabled,
            "Enables a test that writes samples out-of-order and verifies query results.",
            move |t| &get(t).write_read_ooo_test.enabled,
            move |t| &mut get_mut(t).write_read_ooo_test.enabled,
        );
        f.i64_var(
            "tests.write-read-ooo-test.num-series",
            self.write_read_ooo_test.num_series,
            "Number of series used for the test.",
            move |t| &get(t).write_read_ooo_test.num_series,
            move |t| &mut get_mut(t).write_read_ooo_test.num_series,
        );
        register_duration_flag(
            f,
            "tests.write-read-ooo-test.max-ooo-lag",
            self.write_read_ooo_test.max_ooo_lag,
            "The maximum time in which the writing of a sample might be delayed. Must be smaller than the tenant's out-of-order time window or delayed writes are rejected.",
            move |t| get(t).write_read_ooo_test.max_ooo_lag,
            move |t, v| get_mut(t).write_read_ooo_test.max_ooo_lag = v,
        );
        register_duration_flag(
            f,
            "tests.write-read-ooo-test.max-query-age",
            self.write_read_ooo_test.max_query_age,
            "How back in the past metrics can be queried at most.",
            move |t| get(t).write_read_ooo_test.max_query_age,
            move |t, v| get_mut(t).write_read_ooo_test.max_query_age = v,
        );
    }

    /// Builds the effective continuous-test configuration from Mimir's parsed config. The test
    /// configs are flag-only, so effective values are defaults or CLI values from Mimir's
    /// extra-flag registry.
    pub fn from_mimir_config(cfg: &MimirConfig) -> Result<Self, String> {
        let mut out = Self::default();
        out.ingest_storage_record_test.kafka = cfg.ingest_storage.kafka.clone();

        macro_rules! string_flag {
            ($name:literal, $dst:expr) => {
                if let Some(v) = cfg.extra_cli_flag_value($name) {
                    *$dst = v.to_string();
                }
            };
        }
        macro_rules! bool_flag {
            ($name:literal, $dst:expr) => {
                if let Some(v) = cfg.extra_cli_flag_value($name) {
                    *$dst = parse_go_bool(v)?;
                }
            };
        }
        macro_rules! int_flag {
            ($name:literal, $dst:expr) => {
                if let Some(v) = cfg.extra_cli_flag_value($name) {
                    *$dst = v
                        .parse::<i64>()
                        .map_err(|_| format!("invalid value {v:?} for -{}", $name))?;
                }
            };
        }
        macro_rules! duration_flag {
            ($name:literal, $dst:expr) => {
                if let Some(v) = cfg.extra_cli_flag_value($name) {
                    let nanos = mimir_config::parse_go_duration(v)
                        .map_err(|_| format!("invalid value {v:?} for -{}", $name))?;
                    *$dst = Duration::from_nanos(nanos.max(0) as u64);
                }
            };
        }
        macro_rules! url_flag {
            ($name:literal, $dst:expr) => {
                if let Some(v) = cfg.extra_cli_flag_value($name) {
                    $dst.set(v).map_err(|e| e.to_string())?;
                }
            };
        }

        string_flag!("tests.tenant-id", &mut out.client.tenant_id);
        string_flag!("tests.basic-auth-user", &mut out.client.basic_auth_user);
        string_flag!(
            "tests.basic-auth-password",
            &mut out.client.basic_auth_password
        );
        string_flag!("tests.bearer-token", &mut out.client.bearer_token);
        url_flag!("tests.write-endpoint", out.client.write_base_endpoint);
        if let Some(v) = cfg.extra_cli_flag_value("tests.write-batch-size") {
            out.client.write_batch_size = v
                .parse::<usize>()
                .map_err(|_| format!("invalid value {v:?} for -tests.write-batch-size"))?;
        }
        duration_flag!("tests.write-timeout", &mut out.client.write_timeout);
        if let Some(v) = cfg.extra_cli_flag_value("tests.write-protocol") {
            out.client.write_protocol = WriteProtocol::parse(v)?;
        }
        url_flag!("tests.read-endpoint", out.client.read_base_endpoint);
        duration_flag!("tests.read-timeout", &mut out.client.read_timeout);
        bool_flag!(
            "tests.send-chunks-debugging-header",
            &mut out.client.request_debug
        );
        string_flag!("tests.client.user-agent", &mut out.client.user_agent);
        string_flag!(
            "tests.client.cluster-validation.label",
            &mut out.client.cluster_validation_label
        );
        bool_flag!("tests.smoke-test", &mut out.manager.smoke_test);
        duration_flag!("tests.run-interval", &mut out.manager.run_interval);
        int_flag!(
            "tests.write-read-series-test.num-series",
            &mut out.write_read_series_test.num_series
        );
        duration_flag!(
            "tests.write-read-series-test.max-query-age",
            &mut out.write_read_series_test.max_query_age
        );
        bool_flag!(
            "tests.write-read-series-test.float-samples-enabled",
            &mut out.write_read_series_test.with_floats
        );
        bool_flag!(
            "tests.write-read-series-test.histogram-samples-enabled",
            &mut out.write_read_series_test.with_histograms
        );
        bool_flag!(
            "tests.write-read-series-test.fan-out-query-enabled",
            &mut out.write_read_series_test.fan_out_query
        );
        bool_flag!(
            "tests.ingest-storage-record.enabled",
            &mut out.ingest_storage_record_test.enabled
        );
        string_flag!(
            "tests.ingest-storage-record.consumer-group",
            &mut out.ingest_storage_record_test.consumer_group
        );
        int_flag!(
            "tests.ingest-storage-record.max-jump-size",
            &mut out.ingest_storage_record_test.max_jump_limit_per_partition
        );
        int_flag!(
            "tests.ingest-storage-record.max-records-per-run",
            &mut out.ingest_storage_record_test.max_records_per_run
        );
        int_flag!(
            "tests.ingest-storage-record.records-processed-percent",
            &mut out.ingest_storage_record_test.records_processed_percent
        );
        bool_flag!(
            "tests.write-read-ooo-test.enabled",
            &mut out.write_read_ooo_test.enabled
        );
        int_flag!(
            "tests.write-read-ooo-test.num-series",
            &mut out.write_read_ooo_test.num_series
        );
        duration_flag!(
            "tests.write-read-ooo-test.max-ooo-lag",
            &mut out.write_read_ooo_test.max_ooo_lag
        );
        duration_flag!(
            "tests.write-read-ooo-test.max-query-age",
            &mut out.write_read_ooo_test.max_query_age
        );
        Ok(out)
    }

    pub fn validate(&self) -> Result<(), String> {
        self.write_read_ooo_test.validate()?;
        if self.write_read_series_test.num_series < 0 {
            return Err("the number of series must be greater than or equal to 0".to_string());
        }
        Ok(())
    }
}

fn parse_go_bool(s: &str) -> Result<bool, String> {
    match s {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        _ => Err(format!("invalid boolean value {s:?}")),
    }
}

fn register_duration_flag<T: 'static>(
    f: &mut mimir_config::FlagSet<T>,
    name: &str,
    default: Duration,
    usage: &str,
    get: impl Fn(&T) -> Duration + 'static,
    set: impl Fn(&mut T, Duration) + 'static,
) {
    f.register_raw(
        name,
        false,
        "duration",
        mimir_config::format_go_duration(default.as_nanos() as i64),
        usage,
        move |t, s| {
            let nanos = mimir_config::parse_go_duration(s)
                .map_err(|_| mimir_config::ConfigError::Flag("invalid duration".to_string()))?;
            set(t, Duration::from_nanos(nanos.max(0) as u64));
            Ok(())
        },
        move |t| mimir_config::format_go_duration(get(t).as_nanos() as i64),
    );
}

pub fn latest_record_version() -> i32 {
    mimir_proto::symbols::LATEST_RECORD_VERSION as i32
}

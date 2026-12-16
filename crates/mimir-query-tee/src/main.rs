//! Ported from github.com/grafana/mimir/cmd/query-tee/main.go

use std::sync::Arc;

use mimir_config::{ConfigError, FlagSet};

enum CliExit {
    Help(String),
    FlagError(String, String),
    Args(String),
}

fn parse_cli(cfg: &mut ProxyConfig, args: &[String]) -> Result<(), CliExit> {
    let mut flags = FlagSet::new();
    cfg.register_flags(&mut flags);
    let parsed = flags.parse(cfg, args);
    let usage = format!(
        "Usage of {}:\n{}",
        std::env::args().next().unwrap_or_default(),
        flags.format_go_defaults()
    );
    let rest = match parsed {
        Ok(rest) => rest,
        Err(ConfigError::Flag(msg)) if msg == "flag: help requested" => {
            return Err(CliExit::Help(usage));
        }
        Err(ConfigError::Flag(msg)) => return Err(CliExit::FlagError(msg, usage)),
        Err(err) => return Err(CliExit::FlagError(err.to_string(), usage)),
    };
    if !rest.is_empty() {
        return Err(CliExit::Args(format!(
            "the command does not support any argument, but some were provided: {}",
            rest.join(" ")
        )));
    }
    Ok(())
}

use mimir_query_tee::{mimir_read_routes, Proxy, ProxyConfig};
use prometheus::Registry;

fn main() {
    mimir_common::raise_nofile_rlimit();

    let mut cfg = ProxyConfig::default();
    let args: Vec<String> = std::env::args().skip(1).collect();
    match parse_cli(&mut cfg, &args) {
        Ok(()) => {}
        Err(CliExit::Help(usage)) => {
            eprint!("{usage}");
            std::process::exit(0);
        }
        Err(CliExit::FlagError(msg, usage)) => {
            eprintln!("{msg}");
            eprint!("{usage}");
            std::process::exit(2);
        }
        Err(CliExit::Args(msg)) => {
            eprintln!("{msg}");
            std::process::exit(1);
        }
    }
    let format = mimir_common::logging::LogFormat::parse("logfmt");
    mimir_query_tee::logging::init_logger(cfg.server.server.log_level, format);
    let logger = Arc::new(
        mimir_common::logging::global_logger()
            .map(|sink| MimicLogger { sink: Some(sink) })
            .unwrap_or_default(),
    );

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("failed to start runtime: {err}");
            std::process::exit(1);
        }
    };
    runtime.block_on(async move {
        let mut span_exporter_handle = None;
        match mimir_cmd::app::try_build_span_exporter_with_handle() {
            Ok((span_exporter, handle)) => {
                match mimir_common::tracing::init_otel_or_jaeger_from_env(
                    &mimir_query_tee::trace::service_name(),
                    logger.as_ref(),
                    span_exporter,
                ) {
                    Ok(_) => span_exporter_handle = handle,
                    Err(err) => {
                        if let Some(handle) = handle {
                            handle.shutdown(std::time::Duration::from_secs(5), logger.as_ref()).await;
                        }
                        mimir_query_tee::logging::log(
                            logger.as_ref(),
                            mimir_common::logging::LogLevel::Error,
                            &[("msg", "Failed to setup tracing"), ("err", &err)],
                        );
                    }
                }
            }
            Err(err) => mimir_query_tee::logging::log(
                logger.as_ref(),
                mimir_common::logging::LogLevel::Error,
                &[("msg", "Failed to setup tracing"), ("err", &err)],
            ),
        }
        let registry = Arc::new(Registry::new());
        let mut instrumentation = mimir_query_tee::instrumentation::InstrumentationServer::new(
            cfg.server.metrics_port,
            registry.clone(),
            logger.clone(),
        );
        if let Err(err) = instrumentation.start().await {
            mimir_query_tee::logging::log(
                logger.as_ref(),
                mimir_common::logging::LogLevel::Error,
                &[
                    ("msg", "Unable to start instrumentation server"),
                    ("err", &err),
                ],
            );
            std::process::exit(1);
        }
        let routes = mimir_read_routes(&cfg);
        let mut proxy = match Proxy::new(cfg, logger.clone(), routes, Some(registry)) {
            Ok(proxy) => proxy,
            Err(err) => {
                mimir_query_tee::logging::log(
                    logger.as_ref(),
                    mimir_common::logging::LogLevel::Error,
                    &[("msg", "Unable to initialize the proxy"), ("err", &err)],
                );
                std::process::exit(1);
            }
        };
        if let Err(err) = proxy.start().await {
            mimir_query_tee::logging::log(
                logger.as_ref(),
                mimir_common::logging::LogLevel::Error,
                &[("msg", "Unable to start the proxy"), ("err", &err)],
            );
            std::process::exit(1);
        }
        proxy.await_done().await;
        if let Some(handle) = span_exporter_handle {
            handle.shutdown(std::time::Duration::from_secs(5), logger.as_ref()).await;
        }
    });
}

#[derive(Clone, Default)]
struct MimicLogger {
    sink: Option<Arc<mimir_common::logging::LogSink>>,
}

impl mimir_common::logging::Logger for MimicLogger {
    fn log(&self, level: mimir_common::logging::LogLevel, kvs: &[(&str, &str)]) {
        if let Some(sink) = &self.sink {
            sink.log(level, kvs);
        } else {
            use std::io::Write as _;
            let _ = writeln!(std::io::stderr(), "{level:?} {kvs:?}");
        }
    }
}

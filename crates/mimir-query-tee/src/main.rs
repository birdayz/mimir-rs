//! Ported from github.com/grafana/mimir/cmd/query-tee/main.go

use std::sync::Arc;

use mimir_config::FlagSet;

pub fn parse_cli(cfg: &mut ProxyConfig, args: &[String]) -> Result<bool, String> {
    let mut flags = FlagSet::new();
    cfg.register_flags(&mut flags);
    if args.iter().any(|arg| {
        matches!(
            arg.as_str(),
            "-h" | "-help" | "--help" | "-help-all" | "--help-all"
        )
    }) {
        let usage =
            flags.format_usage("query-tee", args.iter().any(|arg| arg.contains("help-all")));
        print!("{usage}");
        if !args.iter().any(|arg| arg.contains("help-all")) {
            for name in flags.flag_names() {
                if usage.contains(&format!("-{name} ")) {
                    continue;
                }
                let entry_type = flags.get_value(cfg, name).map(|_| "").unwrap_or("");
                let _ = entry_type;
                let default = flags.get_value(cfg, name).unwrap_or_default();
                let mut line = format!("  -{name}");
                if !default.is_empty() {
                    line.push_str(&format!(
                        "
        {default}"
                    ));
                }
                println!("{line}");
            }
        }
        return Ok(true);
    }
    let rest = flags.parse(cfg, args).map_err(|e| e.to_string())?;
    if !rest.is_empty() {
        return Err(format!(
            "the command does not support any argument, but some were provided: {}",
            rest.join(" ")
        ));
    }
    Ok(false)
}
use mimir_query_tee::{mimir_read_routes, Proxy, ProxyConfig};
use prometheus::Registry;

fn main() {
    let mut cfg = ProxyConfig::default();
    let args: Vec<String> = std::env::args().skip(1).collect();
    match parse_cli(&mut cfg, &args) {
        Ok(true) => return,
        Ok(false) => {}
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(1);
        }
    }
    let format = mimir_common::logging::LogFormat::parse(&cfg.server.server.log_format);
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

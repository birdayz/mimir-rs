//! Ported from github.com/grafana/mimir/pkg/mimirtool/log/log.go.

use std::io::Write;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Debug,
    Info,
    Warn,
    Error,
}

impl Level {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "debug" => Some(Self::Debug),
            "info" => Some(Self::Info),
            "warn" => Some(Self::Warn),
            "error" => Some(Self::Error),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Logger {
    level: Level,
    enabled: bool,
    context: Vec<(String, String)>,
    sink: Option<Arc<Mutex<Vec<u8>>>>,
}

impl Default for Logger {
    fn default() -> Self {
        Self {
            level: Level::Info,
            enabled: false,
            context: Vec::new(),
            sink: None,
        }
    }
}

impl Logger {
    pub fn new(level: &str) -> Result<Self, String> {
        Level::parse(level)
            .map(|level| Self {
                level,
                enabled: true,
                context: Vec::new(),
                sink: None,
            })
            .ok_or_else(|| format!("unrecognized log level {level:?}"))
    }

    pub fn with_sink(&self, sink: Arc<Mutex<Vec<u8>>>) -> Self {
        let mut out = self.clone();
        out.sink = Some(sink);
        out
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// go-kit `log.With(logger, kvs...)`: the fields follow `level` and precede `msg`.
    pub fn with(&self, fields: &[(&str, String)]) -> Self {
        let mut out = self.clone();
        out.context
            .extend(fields.iter().map(|(k, v)| (k.to_string(), v.clone())));
        out
    }

    pub fn log(&self, level: Level, msg: &str, fields: &[(&str, String)]) {
        if !self.enabled || level < self.level {
            return;
        }
        // go-kit logfmt: log.With(base, "ts", log.DefaultTimestampUTC) wrapped by level.NewFilter.
        let ts = mimir_common::logging::format_rfc3339_nano_utc(std::time::SystemTime::now());
        let mut kvs: Vec<(&str, &str)> = vec![("ts", &ts), ("level", level.as_str())];
        kvs.extend(self.context.iter().map(|(k, v)| (k.as_str(), v.as_str())));
        kvs.push(("msg", msg));
        kvs.extend(fields.iter().map(|(k, v)| (*k, v.as_str())));
        let line = mimir_common::logging::format_logfmt_line(&kvs);
        let trimmed = line.trim_end_matches('\n');
        if let Some(sink) = &self.sink {
            if let Ok(mut buf) = sink.lock() {
                let _ = writeln!(&mut *buf, "{trimmed}");
            }
        } else {
            let _ = writeln!(std::io::stderr(), "{trimmed}");
        }
    }

    pub fn info(&self, msg: &str, fields: &[(&str, String)]) {
        self.log(Level::Info, msg, fields);
    }

    pub fn warn(&self, msg: &str, fields: &[(&str, String)]) {
        self.log(Level::Warn, msg, fields);
    }

    pub fn error(&self, msg: &str, fields: &[(&str, String)]) {
        self.log(Level::Error, msg, fields);
    }

    pub fn debug(&self, msg: &str, fields: &[(&str, String)]) {
        self.log(Level::Debug, msg, fields);
    }
}

//! go-kit/dskit-compatible structured logging used by metaconvert.
//!
//! Ported from github.com/grafana/mimir/pkg/util/log/log.go (InitLogger), with the timestamp
//! and caller context omitted for unit tests exactly as cmd/metaconvert/main_test.go does by
//! using a bare log.NewLogfmtLogger.

use std::io::Write;
use std::sync::{Arc, Mutex};

use mimir_common::logging::{
    encode_json_record, encode_logfmt_record, LogFormat, LogLevel, LogValue, Logger,
};

pub struct ConvertLogger {
    format: LogFormat,
    min_level: LogLevel,
    writer: Arc<Mutex<Box<dyn Write + Send>>>,
    context: Vec<(String, String)>,
}

impl ConvertLogger {
    pub fn new(format: LogFormat, min_level: LogLevel, writer: Box<dyn Write + Send>) -> Self {
        Self {
            format,
            min_level,
            writer: Arc::new(Mutex::new(writer)),
            context: Vec::new(),
        }
    }

    pub fn with_fields(&self, kvs: &[(&str, &str)]) -> Self {
        let mut context = self.context.clone();
        context.extend(
            kvs.iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string())),
        );
        Self {
            format: self.format,
            min_level: self.min_level,
            writer: Arc::clone(&self.writer),
            context,
        }
    }
}

impl Logger for ConvertLogger {
    fn log(&self, level: LogLevel, kvs: &[(&str, &str)]) {
        let pairs: Vec<(&str, LogValue<'_>)> = kvs.iter().map(|&(k, v)| (k, v.into())).collect();
        self.log_values(level, &pairs);
    }

    fn log_values(&self, level: LogLevel, kvs: &[(&str, LogValue<'_>)]) {
        if level < self.min_level {
            return;
        }
        let level_v = LogValue::Str(level.as_str().into());
        let mut all: Vec<(&str, LogValue<'_>)> =
            Vec::with_capacity(2 + self.context.len() + kvs.len());
        // level.Warn/Info/Error use go-kit's WithPrefix, so the level key comes first; the
        // tenant context is appended by the nested log.With call.
        all.push(("level", level_v));
        for (k, v) in &self.context {
            all.push((k.as_str(), LogValue::Str(v.as_str().into())));
        }
        all.extend(kvs.iter().map(|(k, v)| (*k, v.clone())));

        let mut line = String::with_capacity(64 + kvs.len() * 24);
        let ok = match self.format {
            LogFormat::Logfmt => encode_logfmt_record(&mut line, &all),
            LogFormat::Json => encode_json_record(&mut line, &all),
        };
        if ok {
            if let Ok(mut writer) = self.writer.lock() {
                let _ = writer.write_all(line.as_bytes());
            }
        }
    }
}

/// In-memory writer for unit tests, equivalent to dskit/concurrency.SyncBuffer.
#[derive(Clone, Default)]
pub struct SharedBuffer {
    pub inner: Arc<Mutex<Vec<u8>>>,
}

impl SharedBuffer {
    pub fn contents(&self) -> String {
        self.inner
            .lock()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .unwrap_or_default()
    }
}

impl Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self.inner.lock() {
            Ok(mut b) => {
                b.extend_from_slice(buf);
                Ok(buf.len())
            }
            Err(_) => Err(std::io::Error::other("shared buffer lock poisoned")),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

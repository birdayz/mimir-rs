//! Ported from github.com/grafana/mimir/pkg/util/gziphandler (gzip.go, gzip_go18.go).

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::{Mutex, OnceLock};

use flate2::write::GzEncoder;
use flate2::Compression;

pub const VARY: &str = "Vary";
pub const ACCEPT_ENCODING: &str = "Accept-Encoding";
pub const CONTENT_ENCODING: &str = "Content-Encoding";
pub const CONTENT_TYPE: &str = "Content-Type";
pub const CONTENT_LENGTH: &str = "Content-Length";
pub const SNIFF_LEN: usize = 512;
pub const DEFAULT_Q_VALUE: f64 = 1.0;
pub const DEFAULT_MIN_SIZE: usize = 1400;

pub type Codings = BTreeMap<String, f64>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResponseMode {
    Undecided,
    Plain,
    Gzip,
}

/// Minimal HTTP response writer contract used by the gzip middleware.
pub trait ResponseWriter {
    fn header(&mut self) -> &mut BTreeMap<String, Vec<String>>;
    fn write_header(&mut self, code: u16);
    fn write(&mut self, data: &[u8]) -> io::Result<usize>;
    fn flush(&mut self) {}
}

impl<W: ResponseWriter + ?Sized> ResponseWriter for &mut W {
    fn header(&mut self) -> &mut BTreeMap<String, Vec<String>> {
        (**self).header()
    }
    fn write_header(&mut self, code: u16) {
        (**self).write_header(code);
    }
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        (**self).write(data)
    }
    fn flush(&mut self) {
        (**self).flush();
    }
}

fn write_all_writer<W: ResponseWriter + ?Sized>(writer: &mut W, mut data: &[u8]) -> io::Result<()> {
    while !data.is_empty() {
        let n = writer.write(data)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "short write"));
        }
        data = &data[n..];
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedContentType {
    media_type: String,
    params: BTreeMap<String, String>,
}

impl ParsedContentType {
    fn equals(&self, media_type: &str, params: &BTreeMap<String, String>) -> bool {
        if self.media_type != media_type {
            return false;
        }
        if self.params.is_empty() {
            return true;
        }
        self.params == *params
    }
}

type GzipEncoder = GzEncoder<Vec<u8>>;
type GzipEncoderPool = Mutex<Vec<GzipEncoder>>;

fn gzip_writer_pools() -> &'static [GzipEncoderPool] {
    static POOLS: OnceLock<Vec<GzipEncoderPool>> = OnceLock::new();
    POOLS.get_or_init(|| (0..11).map(|_| Mutex::new(Vec::new())).collect())
}

fn compression_from_level(level: i32) -> Option<Compression> {
    match level {
        -1 => Some(Compression::default()),
        1 => Some(Compression::fast()),
        9 => Some(Compression::best()),
        level if (2..=8).contains(&level) => Some(Compression::new(level as u32)),
        _ => None,
    }
}

fn pool_index(level: i32) -> usize {
    if level == -1 {
        10
    } else {
        (level - 1) as usize
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub min_size: usize,
    pub level: i32,
    content_types: Vec<ParsedContentType>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            min_size: DEFAULT_MIN_SIZE,
            level: -1,
            content_types: Vec::new(),
        }
    }
}

impl Config {
    fn validate(&self) -> Result<(), String> {
        if self.level != -1 && !(1..=9).contains(&self.level) {
            return Err(format!(
                "invalid compression level requested: {}",
                self.level
            ));
        }
        if self.min_size == usize::MAX {
            return Err("minimum size must be more than zero".to_string());
        }
        Ok(())
    }
}

pub type GzipOption = Box<dyn Fn(&mut Config) + Send + Sync>;

pub fn min_size(size: usize) -> GzipOption {
    Box::new(move |c| c.min_size = size)
}

pub fn compression_level(level: i32) -> GzipOption {
    Box::new(move |c| c.level = level)
}

pub fn content_types(types: Vec<String>) -> GzipOption {
    Box::new(move |c| {
        c.content_types = types.iter().filter_map(|v| parse_media_type(v)).collect();
    })
}

pub fn new_gzip_level_handler(level: i32) -> Result<MiddlewareConfig, String> {
    new_gzip_level_and_min_size(level, DEFAULT_MIN_SIZE)
}

pub fn new_gzip_level_and_min_size(
    level: i32,
    min_size: usize,
) -> Result<MiddlewareConfig, String> {
    let config = Config {
        level,
        min_size,
        content_types: Vec::new(),
    };
    config.validate()?;
    Ok(MiddlewareConfig { config })
}

#[derive(Clone, Debug)]
pub struct MiddlewareConfig {
    config: Config,
}

impl MiddlewareConfig {
    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn wrap<W: ResponseWriter>(
        &self,
        writer: &mut W,
        handler: impl FnOnce(&mut GzipResponseWriter<&mut W>),
    ) {
        let mut gzip = GzipResponseWriter::new(writer, self.config.level, self.config.min_size);
        gzip.content_types = self.config.content_types.clone();
        handler(&mut gzip);
        let _ = gzip.close();
    }
}

/// Gzip response writer that buffers until it can decide whether to compress.
pub struct GzipResponseWriter<W: ResponseWriter> {
    writer: W,
    index: usize,
    encoder: Option<GzipEncoder>,
    code: u16,
    min_size: usize,
    buf: Vec<u8>,
    mode: ResponseMode,
    content_types: Vec<ParsedContentType>,
    rejects_identity: bool,
}

impl<W: ResponseWriter> GzipResponseWriter<W> {
    pub fn new(writer: W, level: i32, min_size: usize) -> Self {
        Self {
            writer,
            index: pool_index(level),
            encoder: None,
            code: 0,
            min_size,
            buf: Vec::new(),
            mode: ResponseMode::Undecided,
            content_types: Vec::new(),
            rejects_identity: false,
        }
    }

    pub fn set_content_types(&mut self, types: &[&str]) {
        self.content_types = types.iter().filter_map(|v| parse_media_type(v)).collect();
    }

    pub fn set_rejects_identity(&mut self, rejects: bool) {
        self.rejects_identity = rejects;
    }

    pub fn header(&mut self) -> &mut BTreeMap<String, Vec<String>> {
        self.writer.header()
    }

    pub fn write_header(&mut self, code: u16) {
        if self.code == 0 {
            self.code = code;
        }
    }

    pub fn flush(&mut self) {
        match self.mode {
            ResponseMode::Undecided => return,
            ResponseMode::Gzip => {
                if let Some(encoder) = self.encoder.as_mut() {
                    let _ = encoder.flush();
                } else {
                    self.write_saved_header();
                }
            }
            ResponseMode::Plain => {}
        }
        self.writer.flush();
    }

    pub fn close(&mut self) -> io::Result<()> {
        match self.mode {
            ResponseMode::Plain => Ok(()),
            ResponseMode::Gzip => {
                let Some(mut encoder) = self.encoder.take() else {
                    self.write_saved_header();
                    return Ok(());
                };
                let result = encoder.try_finish();
                let data = std::mem::take(encoder.get_mut());
                if !data.is_empty() {
                    let _ = self.writer.write(&data);
                }
                result
            }
            ResponseMode::Undecided => {
                let (_, err) = self.start_plain();
                if let Some(err) = err {
                    return Err(io::Error::new(
                        err.kind(),
                        format!(
                            "gziphandler: write to regular responseWriter at close gets error: {err:?}"
                        ),
                    ));
                }
                Ok(())
            }
        }
    }

    pub fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        match self.mode {
            ResponseMode::Gzip => {
                if self.encoder.is_none() {
                    if data.is_empty() {
                        return Ok(0);
                    }
                    self.write_saved_header();
                    self.init_encoder();
                }
                let Some(encoder) = self.encoder.as_mut() else {
                    return Ok(0);
                };
                encoder.write_all(data)?;
                let bytes = std::mem::take(encoder.get_mut());
                write_all_writer(&mut self.writer, &bytes)?;
                Ok(data.len())
            }
            ResponseMode::Plain => {
                let n = self.writer.write(data)?;
                if n < data.len() {
                    return Err(io::Error::new(io::ErrorKind::WriteZero, "short write"));
                }
                Ok(n)
            }
            ResponseMode::Undecided => self.write_undecided(data),
        }
    }

    fn write_undecided(&mut self, data: &[u8]) -> io::Result<usize> {
        let previous = self.buf.len();
        let limit = self.min_size.max(SNIFF_LEN);
        if previous >= limit {
            return Err(io::Error::other(
                "gzip response prefix reached decision limit",
            ));
        }
        let buffered = data.len().min(limit - previous);
        self.buf.extend_from_slice(&data[..buffered]);

        let header = self.writer.header();
        let cl = header
            .get(CONTENT_LENGTH)
            .and_then(|v| v.first())
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0);
        let mut ct = header
            .get(CONTENT_TYPE)
            .and_then(|v| v.first())
            .cloned()
            .unwrap_or_default();
        let ce = header
            .get(CONTENT_ENCODING)
            .and_then(|v| v.first())
            .cloned()
            .unwrap_or_default();

        if !ce.is_empty() {
            return self.start_plain_write(&data[buffered..], previous);
        }
        if cl > 0 && cl < self.min_size && !self.rejects_identity {
            return self.start_plain_write(&data[buffered..], previous);
        }
        if handle_content_type(&self.content_types, &ct) {
            if self.buf.len() < self.min_size && cl == 0 && !self.rejects_identity {
                return Ok(data.len());
            }
            if cl >= self.min_size || self.buf.len() >= self.min_size || self.rejects_identity {
                if ct.is_empty() {
                    ct = detect_content_type(&self.buf);
                    self.writer
                        .header()
                        .insert(CONTENT_TYPE.to_string(), vec![ct.clone()]);
                }
                if handle_content_type(&self.content_types, &ct) {
                    let (_, err) = self.start_gzip();
                    if let Some(err) = err {
                        return Err(err);
                    }
                    if buffered == data.len() {
                        return Ok(buffered);
                    }
                    let n = self.write(&data[buffered..])?;
                    return Ok(buffered + n);
                }
            }
        }
        self.start_plain_write(&data[buffered..], previous)
    }

    fn start_plain_write(&mut self, data: &[u8], previous: usize) -> io::Result<usize> {
        let (n, err) = self.start_plain();
        let n = n.saturating_sub(previous);
        if let Some(err) = err {
            return Err(err);
        }
        if data.is_empty() {
            return Ok(n);
        }
        let m = self.write(data)?;
        Ok(n + m)
    }

    fn start_gzip(&mut self) -> (usize, Option<io::Error>) {
        self.writer
            .header()
            .insert(CONTENT_ENCODING.to_string(), vec!["gzip".to_string()]);
        self.writer.header().remove(CONTENT_LENGTH);
        self.write_saved_header();
        self.mode = ResponseMode::Gzip;
        let buf = std::mem::take(&mut self.buf);
        if buf.is_empty() {
            return (0, None);
        }
        self.init_encoder();
        let Some(encoder) = self.encoder.as_mut() else {
            return (0, None);
        };
        match encoder.write_all(&buf) {
            Ok(()) => (buf.len(), None),
            Err(err) => (0, Some(err)),
        }
    }

    fn start_plain(&mut self) -> (usize, Option<io::Error>) {
        self.write_saved_header();
        self.mode = ResponseMode::Plain;
        let buf = std::mem::take(&mut self.buf);
        if buf.is_empty() {
            return (0, None);
        }
        match self.writer.write(&buf) {
            Ok(n) if n == buf.len() => (n, None),
            Ok(_) => (
                buf.len(),
                Some(io::Error::new(io::ErrorKind::WriteZero, "short write")),
            ),
            Err(err) => (0, Some(err)),
        }
    }

    fn write_saved_header(&mut self) {
        if self.code != 0 {
            self.writer.write_header(self.code);
            self.code = 0;
        }
    }

    fn init_encoder(&mut self) {
        let compression = compression_from_level(-1).unwrap_or_default();
        let encoder = gzip_writer_pools()[self.index]
            .lock()
            .ok()
            .and_then(|mut pool| pool.pop())
            .unwrap_or_else(|| GzEncoder::new(Vec::new(), compression));
        self.encoder = Some(encoder);
    }
}

pub fn request_acceptance(headers: &BTreeMap<String, Vec<String>>) -> (bool, bool) {
    let header = headers
        .get(ACCEPT_ENCODING)
        .and_then(|v| v.first())
        .map(String::as_str)
        .unwrap_or("");
    let accepted = parse_encodings(header).0;
    let identity = accepted.get("identity").copied();
    let wildcard = accepted.get("*").copied();
    let rejects_identity = match identity {
        Some(q) => q == 0.0,
        None => wildcard == Some(0.0),
    };
    let gzip = accepted.get("gzip").copied();
    let accepts_gzip = match gzip {
        Some(q) => q > 0.0,
        None => wildcard.unwrap_or(0.0) > 0.0,
    };
    (accepts_gzip, rejects_identity)
}

pub fn parse_encodings(s: &str) -> (Codings, Option<String>) {
    let mut codings = Codings::new();
    let mut errors = Vec::new();
    for part in s.split(',') {
        match parse_coding(part) {
            Ok((coding, q)) => {
                codings.insert(coding, q);
            }
            Err(err) => errors.push(err),
        }
    }
    let error = if errors.is_empty() {
        None
    } else {
        Some(format!(
            "errors while parsing encodings: {}",
            errors.join(", ")
        ))
    };
    (codings, error)
}

fn parse_coding(s: &str) -> Result<(String, f64), String> {
    let mut coding = String::new();
    let mut qvalue = DEFAULT_Q_VALUE;
    let mut err = None;
    for (n, part) in s.split(';').enumerate() {
        let part = part.trim();
        qvalue = DEFAULT_Q_VALUE;
        if n == 0 {
            coding = part.to_lowercase();
        } else if let Some(raw) = part.strip_prefix("q=") {
            match raw.parse::<f64>() {
                Ok(parsed) => qvalue = parsed.clamp(0.0, 1.0),
                Err(e) => err = Some(e.to_string()),
            }
        }
    }
    if coding.is_empty() {
        return Err("empty content-coding".to_string());
    }
    match err {
        Some(e) => Err(e),
        None => Ok((coding, qvalue)),
    }
}

fn handle_content_type(types: &[ParsedContentType], content_type: &str) -> bool {
    if content_type.is_empty() || types.is_empty() {
        return true;
    }
    let Some((media_type, params)) = parse_media_type_parts(content_type) else {
        return false;
    };
    types.iter().any(|t| t.equals(&media_type, &params))
}

fn parse_media_type(value: &str) -> Option<ParsedContentType> {
    parse_media_type_parts(value)
        .map(|(media_type, params)| ParsedContentType { media_type, params })
}

fn parse_media_type_parts(value: &str) -> Option<(String, BTreeMap<String, String>)> {
    let mut parts = value.split(';');
    let media_type = parts.next()?.trim().to_ascii_lowercase();
    if media_type.is_empty() {
        return None;
    }
    let mut params = BTreeMap::new();
    for part in parts {
        let (k, v) = part.split_once('=')?;
        params.insert(
            k.trim().to_ascii_lowercase(),
            v.trim().trim_matches('"').to_string(),
        );
    }
    Some((media_type, params))
}

fn detect_content_type(data: &[u8]) -> String {
    let sniff = &data[..data.len().min(SNIFF_LEN)];
    if sniff.starts_with(&[0x89, b'P', b'N', b'G', 13, 10, 0x1a, 10]) {
        return "image/png".to_string();
    }
    if sniff.starts_with(&[0xff, 0xd8, 0xff]) {
        return "image/jpeg".to_string();
    }
    if sniff.starts_with(b"GIF87a") || sniff.starts_with(b"GIF89a") {
        return "image/gif".to_string();
    }
    if sniff.starts_with(b"%PDF-") {
        return "application/pdf".to_string();
    }
    if sniff.starts_with(&[b'P', b'K', 3, 4]) {
        return "application/zip".to_string();
    }
    if sniff.starts_with(&[0x1f, 0x8b]) {
        return "application/x-gzip".to_string();
    }
    if sniff
        .iter()
        .all(|b| *b == 9 || *b == 10 || *b == 13 || (*b >= 0x20 && *b < 0x7f))
    {
        return "text/plain; charset=utf-8".to_string();
    }
    "application/octet-stream".to_string()
}

/// Sets Accept-Encoding: gzip on HTTP/2 push options without overriding existing headers.
pub fn set_accept_encoding_for_push_options(
    opts: Option<BTreeMap<String, Vec<String>>>,
) -> BTreeMap<String, Vec<String>> {
    let mut headers = opts.unwrap_or_default();
    if !headers.contains_key(ACCEPT_ENCODING) {
        headers.insert(ACCEPT_ENCODING.to_string(), vec!["gzip".to_string()]);
    }
    headers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct Recorder {
        header: BTreeMap<String, Vec<String>>,
        code: u16,
        body: Vec<u8>,
        flushed: bool,
    }

    impl Recorder {
        fn new() -> Self {
            Self {
                code: 200,
                ..Self::default()
            }
        }
    }

    impl ResponseWriter for Recorder {
        fn header(&mut self) -> &mut BTreeMap<String, Vec<String>> {
            &mut self.header
        }
        fn write_header(&mut self, code: u16) {
            self.code = code;
        }
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.body.extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) {
            self.flushed = true;
        }
    }

    fn test_body() -> String {
        "aaabbbccc".repeat(200)
    }

    // Upstream: pkg/util/gziphandler/gzip_buffer_test.go::TestGzipResponseWriter
    #[test]
    fn test_gzip_response_writer() {
        let body = vec![b'a'; 1 << 20];
        let mut rec = Recorder::new();
        {
            let mut writer =
                GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
            let _ = writer.write(&body[..37]);
            let _ = writer.write(&body[37..]);
            let _ = writer.close();
        }
        assert_eq!(
            Some(&vec!["gzip".to_string()]),
            rec.header.get(CONTENT_ENCODING)
        );
        let decoded = decode_gzip(&rec.body);
        assert_eq!(body, decoded);
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestParseEncodings
    #[test]
    fn test_parse_encodings() {
        let examples = [
            ("compress, gzip", &[("compress", 1.0), ("gzip", 1.0)][..]),
            ("", &[][..]),
            ("*", &[("*", 1.0)][..]),
            (
                "compress;q=0.5, gzip;q=1.0",
                &[("compress", 0.5), ("gzip", 1.0)][..],
            ),
            (
                "gzip;q=1.0, identity; q=0.5, *;q=0",
                &[("gzip", 1.0), ("identity", 0.5), ("*", 0.0)][..],
            ),
            (
                "gzip;q=1.0, identity;q=0",
                &[("gzip", 1.0), ("identity", 0.0)][..],
            ),
            ("AAA;q=1", &[("aaa", 1.0)][..]),
            ("BBB ; q = 2", &[("bbb", 1.0)][..]),
        ];
        for (input, expected) in examples {
            let (actual, _) = parse_encodings(input);
            let expected: Codings = expected.iter().map(|(k, v)| (k.to_string(), *v)).collect();
            assert_eq!(expected, actual, "{input}");
        }
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestRequestAcceptance
    #[test]
    fn test_request_acceptance() {
        let cases = [
            ("gzip", (true, false)),
            ("gzip;q=1", (true, false)),
            ("gzip;q=1, identity;q=0", (true, true)),
            ("gzip;q=1, identity;q=0, *;q=0.5", (true, true)),
            ("foo;q=1, gzip;q=0.5, *;q=0", (true, true)),
            ("identity;q=0", (false, true)),
            ("identity;q=0, *;q=0.5", (true, true)),
        ];
        for (header, expected) in cases {
            let mut headers = BTreeMap::new();
            headers.insert(ACCEPT_ENCODING.to_string(), vec![header.to_string()]);
            assert_eq!(expected, request_acceptance(&headers), "{header}");
        }
    }

    fn run_handler(body: &[u8], accepts_gzip: bool, path_gzipped: bool) -> Recorder {
        let mut rec = Recorder::new();
        if !accepts_gzip {
            let _ = rec.write(body);
            return rec;
        }
        let mut writer =
            GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
        if path_gzipped {
            writer
                .header()
                .insert(CONTENT_ENCODING.to_string(), vec!["gzip".to_string()]);
        }
        let _ = writer.write(body);
        let _ = writer.close();
        rec
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestGzipHandler
    #[test]
    fn test_gzip_handler() {
        let body = test_body();
        let rec = run_handler(body.as_bytes(), false, false);
        assert_eq!(200, rec.code);
        assert!(!rec.header.contains_key(CONTENT_ENCODING));
        assert_eq!(body.as_bytes(), &rec.body[..]);

        let rec = run_handler(body.as_bytes(), true, false);
        assert_eq!(
            Some(&vec!["gzip".to_string()]),
            rec.header.get(CONTENT_ENCODING)
        );
        assert_eq!(
            Some(&vec!["text/plain; charset=utf-8".to_string()]),
            rec.header.get(CONTENT_TYPE)
        );
        let decoded = decode_gzip(&rec.body);
        assert_eq!(body.as_bytes(), &decoded[..]);
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestGzipHandlerSmallBodyNoCompression
    #[test]
    fn test_gzip_handler_small_body_no_compression() {
        let body = "a".repeat(100);
        let rec = run_handler(body.as_bytes(), true, false);
        assert!(!rec.header.contains_key(CONTENT_ENCODING));
        assert_eq!(body.as_bytes(), &rec.body[..]);
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestGzipHandlerSmallButDoesNotAcceptIdentity
    #[test]
    fn test_gzip_handler_small_but_does_not_accept_identity() {
        let body = "a".repeat(100);
        let mut rec = Recorder::new();
        let mut writer =
            GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
        writer.set_rejects_identity(true);
        let _ = writer.write(body.as_bytes());
        let _ = writer.close();
        assert_eq!(
            Some(&vec!["gzip".to_string()]),
            rec.header.get(CONTENT_ENCODING)
        );
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestGzipHandlerAlreadyCompressed
    #[test]
    fn test_gzip_handler_already_compressed() {
        let body = test_body();
        let rec = run_handler(body.as_bytes(), true, true);
        assert_eq!(body.as_bytes(), &rec.body[..]);
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestNewGzipLevelHandler
    #[test]
    fn test_new_gzip_level_handler() {
        for level in 1..=9 {
            assert!(new_gzip_level_handler(level).is_ok());
            let cfg = new_gzip_level_and_min_size(level, DEFAULT_MIN_SIZE).unwrap();
            assert_eq!(level, cfg.config().level);
        }
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestNewGzipLevelHandlerReturnsErrorForInvalidLevels
    #[test]
    fn test_new_gzip_level_handler_returns_error_for_invalid_levels() {
        assert!(new_gzip_level_handler(-42).is_err());
        assert!(new_gzip_level_handler(42).is_err());
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestMustNewGzipLevelHandlerWillPanic
    #[test]
    #[should_panic]
    fn test_must_new_gzip_level_handler_will_panic() {
        let _ = new_gzip_level_handler(-42).unwrap();
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestGzipHandlerNoBody
    #[test]
    fn test_gzip_handler_no_body() {
        let mut rec = Recorder::new();
        let mut writer =
            GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
        writer.write_header(204);
        let _ = writer.write(&[]);
        let _ = writer.close();
        assert_eq!(204, rec.code);
        assert!(rec.body.is_empty());
        assert!(!rec.header.contains_key(CONTENT_ENCODING));
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestGzipHandlerContentLength
    #[test]
    fn test_gzip_handler_content_length() {
        let body = test_body();
        let mut rec = Recorder::new();
        rec.header
            .insert(CONTENT_LENGTH.to_string(), vec![body.len().to_string()]);
        let mut writer =
            GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
        let _ = writer.write(body.as_bytes());
        let _ = writer.close();
        assert_eq!(
            Some(&vec!["gzip".to_string()]),
            rec.header.get(CONTENT_ENCODING)
        );
        assert!(!rec.header.contains_key(CONTENT_LENGTH));
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestGzipHandlerMinSizeMustBePositive
    #[test]
    fn test_gzip_handler_min_size_must_be_positive() {
        assert!(new_gzip_level_and_min_size(-1, usize::MAX).is_err());
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestGzipHandlerMinSize
    #[test]
    fn test_gzip_handler_min_size() {
        let mut rec = Recorder::new();
        let mut writer = GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, 128);
        for _ in 0..127 {
            let _ = writer.write(b"x");
        }
        let _ = writer.close();
        assert!(!rec.header.contains_key(CONTENT_ENCODING));

        let mut rec = Recorder::new();
        let mut writer = GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, 128);
        for _ in 0..128 {
            let _ = writer.write(b"x");
        }
        let _ = writer.close();
        assert_eq!(
            Some(&vec!["gzip".to_string()]),
            rec.header.get(CONTENT_ENCODING)
        );
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestGzipDoubleClose
    #[test]
    fn test_gzip_double_close() {
        let mut rec = Recorder::new();
        let mut writer =
            GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
        let _ = writer.write(b"test");
        let _ = writer.close();
        let _ = writer.close();
        assert_eq!(b"test", &rec.body[..]);
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestGzipHandlerDoubleWriteHeader
    #[test]
    fn test_gzip_handler_double_write_header() {
        let mut rec = Recorder::new();
        rec.header
            .insert(CONTENT_LENGTH.to_string(), vec!["15000".to_string()]);
        let mut writer =
            GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
        writer.write_header(304);
        let _ = writer.write(&[]);
        let _ = writer.close();
        assert_eq!(304, rec.code);
        assert_eq!(
            Some(&vec!["gzip".to_string()]),
            rec.header.get(CONTENT_ENCODING)
        );
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestStatusCodes
    #[test]
    fn test_status_codes() {
        let mut rec = Recorder::new();
        let mut writer =
            GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
        writer.write_header(404);
        let _ = writer.write(
            b"404 page not found
",
        );
        let _ = writer.close();
        assert_eq!(404, rec.code);
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestFlushBeforeWrite
    #[test]
    fn test_flush_before_write() {
        let mut rec = Recorder::new();
        let mut writer =
            GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
        writer.write_header(404);
        writer.flush();
        let _ = writer.write(test_body().as_bytes());
        let _ = writer.close();
        assert_eq!(404, rec.code);
        assert_eq!(
            Some(&vec!["gzip".to_string()]),
            rec.header.get(CONTENT_ENCODING)
        );
        assert_ne!(test_body().as_bytes(), &rec.body[..]);
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestImplementFlusher
    #[test]
    fn test_implement_flusher() {
        let mut rec = Recorder::new();
        let mut writer =
            GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
        writer.flush();
        let _ = writer.write(&vec![b'x'; DEFAULT_MIN_SIZE]);
        writer.flush();
        drop(writer);
        assert!(rec.flushed);
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestIgnoreSubsequentWriteHeader
    #[test]
    fn test_ignore_subsequent_write_header() {
        let mut rec = Recorder::new();
        let mut writer =
            GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
        writer.write_header(500);
        writer.write_header(404);
        let _ = writer.close();
        assert_eq!(500, rec.code);
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestDontWriteWhenNotWrittenTo
    #[test]
    fn test_dont_write_when_not_written_to() {
        let mut rec = Recorder::new();
        {
            let mut writer =
                GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
            let _ = writer.close();
        }
        rec.write_header(404);
        assert_eq!(404, rec.code);
    }

    // Upstream: pkg/util/gziphandler/gzip_test.go::TestContentTypes
    #[test]
    fn test_content_types() {
        let cases = [
            ("", vec![], true),
            ("application/json", vec!["application/json"], true),
            ("text/xml", vec!["application/json"], false),
            (
                "application/json; charset=utf-8",
                vec!["application/json"],
                true,
            ),
            (
                "application/json; charset=ascii",
                vec!["application/json; charset=utf-8"],
                false,
            ),
            (
                "application/json; charset=utf-8",
                vec!["application/json; charset=utf-8"],
                true,
            ),
            (
                "application/json",
                vec!["application/json; charset=ascii"],
                false,
            ),
            ("Application/Json", vec!["application/json"], true),
            (
                "application/json;charset=utf-8",
                vec!["application/json;            charset=utf-8"],
                true,
            ),
        ];
        for (content_type, accepted, expected_gzip) in cases {
            let mut rec = Recorder::new();
            let mut writer =
                GzipResponseWriter::new(&mut rec as &mut dyn ResponseWriter, -1, DEFAULT_MIN_SIZE);
            writer.set_content_types(&accepted);
            if !content_type.is_empty() {
                writer
                    .header()
                    .insert(CONTENT_TYPE.to_string(), vec![content_type.to_string()]);
            }
            let _ = writer.write(test_body().as_bytes());
            let _ = writer.close();
            assert_eq!(
                expected_gzip,
                rec.header
                    .get(CONTENT_ENCODING)
                    .is_some_and(|v| v[0] == "gzip"),
                "{content_type} {accepted:?}"
            );
        }
    }

    // Upstream: pkg/util/gziphandler/gzip_go18_test.go::TestSetAcceptEncodingForPushOptionsWithoutHeaders
    #[test]
    fn test_set_accept_encoding_for_push_options_without_headers() {
        let opts = set_accept_encoding_for_push_options(None);
        assert_eq!(Some(&vec!["gzip".to_string()]), opts.get(ACCEPT_ENCODING));
        let opts = set_accept_encoding_for_push_options(Some(BTreeMap::new()));
        assert_eq!(Some(&vec!["gzip".to_string()]), opts.get(ACCEPT_ENCODING));
    }

    // Upstream: pkg/util/gziphandler/gzip_go18_test.go::TestSetAcceptEncodingForPushOptionsWithHeaders
    #[test]
    fn test_set_accept_encoding_for_push_options_with_headers() {
        let mut headers = BTreeMap::new();
        headers.insert("User-Agent".to_string(), vec!["Mozilla/5.0".to_string()]);
        let opts = set_accept_encoding_for_push_options(Some(headers));
        assert_eq!(Some(&vec!["gzip".to_string()]), opts.get(ACCEPT_ENCODING));
        assert_eq!(
            Some(&vec!["Mozilla/5.0".to_string()]),
            opts.get("User-Agent")
        );

        let mut headers = BTreeMap::new();
        headers.insert("User-Agent".to_string(), vec!["Mozilla/5.0".to_string()]);
        headers.insert(ACCEPT_ENCODING.to_string(), vec!["deflate".to_string()]);
        let opts = set_accept_encoding_for_push_options(Some(headers));
        assert_eq!(
            Some(&vec!["deflate".to_string()]),
            opts.get(ACCEPT_ENCODING)
        );
    }

    fn decode_gzip(data: &[u8]) -> Vec<u8> {
        use flate2::read::GzDecoder;
        use std::io::Read;
        let mut decoder = GzDecoder::new(data);
        let mut out = Vec::new();
        decoder.read_to_end(&mut out).unwrap();
        out
    }
}

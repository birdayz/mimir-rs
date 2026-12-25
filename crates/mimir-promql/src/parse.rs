//! Ported from github.com/prometheus/prometheus/promql/parser/parse.go and
//! github.com/prometheus/prometheus/promql/parser/generated_parser.y
//!
//! PromQL parser: recursive-descent parser with precedence climbing that
//! reproduces the upstream goyacc grammar exactly (AST shapes, position
//! ranges, and error messages).

use std::collections::HashMap;

use mimir_tsdb::chunkenc::{
    CounterResetHint as TsdbCounterResetHint, FloatHistogram as TsdbFloatHistogram, HistogramSpan,
};
use mimir_tsdb::labels::{Label, Labels, LabelsBuilder};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

use crate::ast::*;
use crate::functions::{Function, FUNCTIONS};
use crate::lex::*;
use crate::posrange::{Pos, PositionRange};
use crate::value::{documented_type, ValueType};

/// Options configures PromQL parsing.
#[derive(Clone, Debug, Default)]
pub struct Options {
    pub enable_unquoted_utf8_names: bool,
    pub enable_experimental_functions: bool,
    pub enable_binop_fill_modifiers: bool,
    /// If Some, replaces the default function set.
    pub functions: Option<HashMap<&'static str, Function>>,
}

impl Options {
    fn functions(&self) -> HashMap<&'static str, Function> {
        match &self.functions {
            Some(f) => f.clone(),
            None => FUNCTIONS.clone(),
        }
    }
}

/// The PromQL parser interface.
pub trait Parser {
    fn parse_expr(&self, input: &str) -> (Option<Expr>, Result<(), ParseFailure>);
    fn parse_expr_bytes(&self, input: &[u8]) -> (Option<Expr>, Result<(), ParseFailure>) {
        let lossy = String::from_utf8_lossy(input).into_owned();
        let (expr, err) = self.parse_expr(&lossy);
        (expr, err)
    }
    fn parse_metric(&self, input: &str) -> (Option<Labels>, Result<(), ParseFailure>);
    fn parse_metric_selector(
        &self,
        input: &str,
    ) -> (Option<Vec<LabelMatcher>>, Result<(), ParseFailure>);
    fn parse_metric_selector_bytes(
        &self,
        input: &[u8],
    ) -> (Option<Vec<LabelMatcher>>, Result<(), ParseFailure>) {
        let lossy = String::from_utf8_lossy(input).into_owned();
        self.parse_metric_selector(&lossy)
    }
    fn parse_metric_selectors(
        &self,
        matchers: &[String],
    ) -> (Option<Vec<Vec<LabelMatcher>>>, Result<(), ParseFailure>);
    fn parse_series_desc(
        &self,
        input: &str,
    ) -> (
        Option<Labels>,
        Option<Vec<SequenceValue>>,
        Result<(), ParseFailure>,
    );
}

/// The default PromQL parser.
#[derive(Clone, Debug)]
pub struct PromQLParser {
    options: Options,
}

impl PromQLParser {
    pub fn new(mut opts: Options) -> Self {
        if let Some(f) = &opts.functions {
            opts.functions = Some(f.clone());
        }
        Self { options: opts }
    }

    pub fn options(&self) -> &Options {
        &self.options
    }
}

/// Returns a parser with the given options.
pub fn new_parser(opts: Options) -> PromQLParser {
    PromQLParser::new(opts)
}

impl Parser for PromQLParser {
    fn parse_expr(&self, input: &str) -> (Option<Expr>, Result<(), ParseFailure>) {
        let mut p = ParserState::new(input, &self.options);
        p.parse_expr()
    }

    fn parse_expr_bytes(&self, input: &[u8]) -> (Option<Expr>, Result<(), ParseFailure>) {
        let mut p = ParserState::new_bytes(input, &self.options);
        p.parse_expr()
    }

    fn parse_metric(&self, input: &str) -> (Option<Labels>, Result<(), ParseFailure>) {
        let mut p = ParserState::new(input, &self.options);
        p.parse_metric()
    }

    fn parse_metric_selector(
        &self,
        input: &str,
    ) -> (Option<Vec<LabelMatcher>>, Result<(), ParseFailure>) {
        let mut p = ParserState::new(input, &self.options);
        p.parse_metric_selector()
    }

    fn parse_metric_selector_bytes(
        &self,
        input: &[u8],
    ) -> (Option<Vec<LabelMatcher>>, Result<(), ParseFailure>) {
        let mut p = ParserState::new_bytes(input, &self.options);
        p.parse_metric_selector()
    }

    fn parse_metric_selectors(
        &self,
        matchers: &[String],
    ) -> (Option<Vec<Vec<LabelMatcher>>>, Result<(), ParseFailure>) {
        let mut out = Vec::new();
        for s in matchers {
            let (m, err) = self.parse_metric_selector(s);
            if let Err(e) = err {
                return (None, Err(e));
            }
            out.push(m.unwrap_or_default());
        }
        (Some(out), Ok(()))
    }

    fn parse_series_desc(
        &self,
        input: &str,
    ) -> (
        Option<Labels>,
        Option<Vec<SequenceValue>>,
        Result<(), ParseFailure>,
    ) {
        let mut p = ParserState::new(input, &self.options);
        p.lex.set_series_desc(true);
        p.retokenize();
        p.parse_series_desc()
    }
}

/// SequenceValue is an omittable value in a sequence of time series values.
#[derive(Clone, Debug, PartialEq)]
pub struct SequenceValue {
    pub value: f64,
    pub omitted: bool,
    pub histogram: Option<FloatHistogram>,
    pub counter_reset_hint_set: bool,
}

impl SequenceValue {
    pub fn to_string(&self) -> String {
        if self.omitted {
            return "_".to_string();
        }
        if let Some(h) = &self.histogram {
            return h.to_string();
        }
        format!("{:.6}", self.value)
    }
}

/// Span is a run of buckets with the same encoding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    pub offset: i32,
    pub length: u32,
}

/// CounterResetHint mirrors histogram.CounterResetHint.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CounterResetHint {
    #[default]
    Unknown,
    CounterReset,
    NotCounterReset,
    GaugeType,
}

/// FloatHistogram is the parser-visible native histogram representation.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct FloatHistogram {
    pub schema: i32,
    pub zero_threshold: f64,
    pub zero_count: f64,
    pub count: f64,
    pub sum: f64,
    pub positive_spans: Vec<Span>,
    pub positive_buckets: Vec<f64>,
    pub negative_spans: Vec<Span>,
    pub negative_buckets: Vec<f64>,
    pub custom_values: Vec<f64>,
    pub counter_reset_hint: CounterResetHint,
}

impl FloatHistogram {
    pub fn to_string(&self) -> String {
        format!(
            "count:{} sum:{} schema:{}",
            format_go_float(self.count),
            format_go_float(self.sum),
            self.schema
        )
    }

    /// TestExpression renders the histogram in the unit-test series syntax.
    pub fn test_expression(&self) -> String {
        let mut m = self.clone();
        m.compact();
        let mut res: Vec<String> = Vec::new();
        if m.schema != 0 {
            res.push(format!("schema:{}", m.schema));
        }
        if m.count != 0.0 {
            res.push(format!("count:{}", format_go_float(m.count)));
        }
        if m.sum != 0.0 {
            res.push(format!("sum:{}", format_go_float(m.sum)));
        }
        if m.zero_count != 0.0 {
            res.push(format!("z_bucket:{}", format_go_float(m.zero_count)));
        }
        if m.zero_threshold != 0.0 {
            res.push(format!("z_bucket_w:{}", format_go_float(m.zero_threshold)));
        }
        if !m.custom_values.is_empty() {
            let values: Vec<String> = m
                .custom_values
                .iter()
                .map(|v| format_go_float(*v))
                .collect();
            res.push(format!("custom_values:[{}]", values.join(" ")));
        }
        match m.counter_reset_hint {
            CounterResetHint::Unknown => {}
            CounterResetHint::CounterReset => res.push("counter_reset_hint:reset".to_string()),
            CounterResetHint::NotCounterReset => {
                res.push("counter_reset_hint:not_reset".to_string())
            }
            CounterResetHint::GaugeType => res.push("counter_reset_hint:gauge".to_string()),
        }
        add_buckets(
            &mut res,
            "buckets",
            "offset",
            &m.positive_buckets,
            &m.positive_spans,
        );
        add_buckets(
            &mut res,
            "n_buckets",
            "n_offset",
            &m.negative_buckets,
            &m.negative_spans,
        );
        format!("{{{{{}}}}}", res.join(" "))
    }

    /// Adds two histograms (schema must match).
    pub fn add(&self, other: &FloatHistogram) -> Result<FloatHistogram, String> {
        combine_histograms(self, other, false)
    }

    /// Subtracts other from self (schema must match).
    pub fn sub(&self, other: &FloatHistogram) -> Result<FloatHistogram, String> {
        combine_histograms(self, other, true)
    }

    pub fn copy(&self) -> FloatHistogram {
        self.clone()
    }

    fn compact(&mut self) {
        let mut histogram = tsdb_histogram(self);
        histogram.compact(isize::MAX as usize);
        *self = float_histogram(&histogram);
    }
}

fn add_buckets(
    res: &mut Vec<String>,
    buckets_key: &str,
    offset_key: &str,
    buckets: &[f64],
    spans: &[Span],
) {
    for span in spans {
        if span.offset != 0 {
            res.push(format!("{}:{}", offset_key, span.offset));
        }
    }
    if !buckets.is_empty() {
        let bucket_str: Vec<String> = buckets.iter().map(|b| format_go_float(*b)).collect();
        res.push(format!("{}:[{}]", buckets_key, bucket_str.join(" ")));
    }
}

fn span_to_tsdb(span: &Span) -> HistogramSpan {
    HistogramSpan {
        offset: span.offset,
        length: span.length,
    }
}

fn span_from_tsdb(span: &HistogramSpan) -> Span {
    Span {
        offset: span.offset,
        length: span.length,
    }
}

fn counter_reset_hint_to_tsdb(hint: CounterResetHint) -> TsdbCounterResetHint {
    match hint {
        CounterResetHint::Unknown => TsdbCounterResetHint::UnknownCounterReset,
        CounterResetHint::CounterReset => TsdbCounterResetHint::CounterReset,
        CounterResetHint::NotCounterReset => TsdbCounterResetHint::NotCounterReset,
        CounterResetHint::GaugeType => TsdbCounterResetHint::GaugeType,
    }
}

fn counter_reset_hint_from_tsdb(hint: TsdbCounterResetHint) -> CounterResetHint {
    match hint {
        TsdbCounterResetHint::UnknownCounterReset => CounterResetHint::Unknown,
        TsdbCounterResetHint::CounterReset => CounterResetHint::CounterReset,
        TsdbCounterResetHint::NotCounterReset => CounterResetHint::NotCounterReset,
        TsdbCounterResetHint::GaugeType => CounterResetHint::GaugeType,
    }
}

fn tsdb_histogram(histogram: &FloatHistogram) -> TsdbFloatHistogram {
    TsdbFloatHistogram {
        counter_reset_hint: counter_reset_hint_to_tsdb(histogram.counter_reset_hint),
        schema: histogram.schema,
        zero_threshold: histogram.zero_threshold,
        zero_count: histogram.zero_count,
        count: histogram.count,
        sum: histogram.sum,
        positive_spans: histogram.positive_spans.iter().map(span_to_tsdb).collect(),
        negative_spans: histogram.negative_spans.iter().map(span_to_tsdb).collect(),
        positive_buckets: histogram.positive_buckets.clone(),
        negative_buckets: histogram.negative_buckets.clone(),
        custom_values: histogram.custom_values.clone(),
    }
}

fn float_histogram(histogram: &TsdbFloatHistogram) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: counter_reset_hint_from_tsdb(histogram.counter_reset_hint),
        schema: histogram.schema,
        zero_threshold: histogram.zero_threshold,
        zero_count: histogram.zero_count,
        count: histogram.count,
        sum: histogram.sum,
        positive_spans: histogram
            .positive_spans
            .iter()
            .map(span_from_tsdb)
            .collect(),
        negative_spans: histogram
            .negative_spans
            .iter()
            .map(span_from_tsdb)
            .collect(),
        positive_buckets: histogram.positive_buckets.clone(),
        negative_buckets: histogram.negative_buckets.clone(),
        custom_values: histogram.custom_values.clone(),
    }
}

fn combine_histograms(
    a: &FloatHistogram,
    b: &FloatHistogram,
    subtract: bool,
) -> Result<FloatHistogram, String> {
    let mut histogram = tsdb_histogram(a);
    let other = tsdb_histogram(b);
    let result = if subtract {
        histogram.sub(&other)
    } else {
        histogram.add(&other)
    };
    result.map_err(|e| e.to_string())?;
    Ok(float_histogram(&histogram))
}

/// ParseErr wraps a parsing error with line and position context.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseErr {
    pub position_range: PositionRange,
    pub err: String,
    pub query: String,
    pub line_offset: i64,
}

impl ParseErr {
    pub fn error(&self) -> String {
        format!(
            "{}: parse error: {}",
            self.position_range
                .start_pos_input(&self.query, self.line_offset),
            self.err
        )
    }
}

impl std::fmt::Display for ParseErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.error())
    }
}

/// ParseErrors is a list of parse errors.
#[derive(Clone, Debug, Default)]
pub struct ParseErrors(pub Vec<ParseErr>);

impl ParseErrors {
    pub fn error(&self) -> String {
        if !self.0.is_empty() {
            return self.0[0].error();
        }
        "error contains no error message".to_string()
    }
}

impl std::fmt::Display for ParseErrors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.error())
    }
}

/// The error type returned by the parser.
#[derive(Clone, Debug)]
pub struct ParseFailure {
    pub errors: ParseErrors,
    pub unexpected: bool,
}

impl ParseFailure {
    pub fn error_string(&self) -> String {
        if self.unexpected {
            return ERR_UNEXPECTED.to_string();
        }
        self.errors.error()
    }
}

impl std::fmt::Display for ParseFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.error_string())
    }
}

/// ErrUnexpected is returned when the parser recovers from a runtime panic.
pub const ERR_UNEXPECTED: &str = "unexpected error";

fn parse_duration(ds: &str) -> Result<i64, String> {
    if ds == "0" {
        return Ok(0);
    }
    if ds.is_empty() {
        return Err("empty duration string".to_string());
    }
    let orig = ds;
    let mut s = ds;
    let mut dur: u64 = 0;
    let mut last_unit_pos = -1i32;
    while !s.is_empty() {
        let bytes = s.as_bytes();
        if !bytes[0].is_ascii_digit() {
            return Err(format!("not a valid duration string: {:?}", orig));
        }
        let mut i = 0;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        let v: u64 = match s[..i].parse() {
            Ok(v) => v,
            Err(_) => return Err(format!("not a valid duration string: {:?}", orig)),
        };
        s = &s[i..];
        let bytes = s.as_bytes();
        let mut j = 0;
        while j < bytes.len() && !bytes[j].is_ascii_digit() {
            j += 1;
        }
        if j == 0 {
            return Err(format!("not a valid duration string: {:?}", orig));
        }
        let unit_str = &s[..j];
        s = &s[j..];
        let (pos, mult) = match unit_str {
            "y" => (0, 1000u64 * 60 * 60 * 24 * 365),
            "w" => (1, 1000u64 * 60 * 60 * 24 * 7),
            "d" => (2, 1000u64 * 60 * 60 * 24),
            "h" => (3, 1000u64 * 60 * 60),
            "m" => (4, 1000u64 * 60),
            "s" => (5, 1000u64),
            "ms" => (6, 1u64),
            _ => {
                return Err(format!(
                    "unknown unit {:?} in duration {:?}",
                    unit_str, orig
                ))
            }
        };
        if pos <= last_unit_pos {
            return Err(format!("not a valid duration string: {:?}", orig));
        }
        last_unit_pos = pos;
        if v > (1u64 << 63) / mult {
            return Err("duration out of range".to_string());
        }
        dur += v * mult;
        if dur > (1u64 << 63) - 1 {
            return Err("duration out of range".to_string());
        }
    }
    Ok((dur as i64) * 1_000_000)
}

fn unquote_string_bytes(s: &str) -> Result<Vec<u8>, String> {
    if s.len() < 2 {
        return Err("invalid syntax".to_string());
    }
    let bytes = s.as_bytes();
    let quote = bytes[0];
    if bytes[bytes.len() - 1] != quote {
        return Err("invalid syntax".to_string());
    }
    let inner = &s[1..s.len() - 1];
    if quote == b'\x60' {
        return Ok(inner.as_bytes().to_vec());
    }
    let mut out: Vec<u8> = Vec::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\\' {
            let mut buf = [0u8; 4];
            out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            continue;
        }
        let Some(esc) = chars.next() else {
            return Err("invalid syntax".to_string());
        };
        match esc {
            'a' => out.push(0x07),
            'b' => out.push(0x08),
            'f' => out.push(0x0c),
            'n' => out.push(b'\n'),
            'r' => out.push(b'\r'),
            't' => out.push(b'\t'),
            'v' => out.push(0x0b),
            '\\' => out.push(b'\\'),
            '\'' if quote == b'\'' => out.push(b'\''),
            '"' if quote == b'"' => out.push(b'"'),
            '0'..='7' => {
                let mut value = esc as u32 - '0' as u32;
                for _ in 0..2 {
                    match chars.next() {
                        Some(d @ '0'..='7') => value = value * 8 + (d as u32 - '0' as u32),
                        _ => return Err("invalid syntax".to_string()),
                    }
                }
                if value > 255 {
                    return Err("invalid syntax".to_string());
                }
                out.push(value as u8);
            }
            'x' => {
                let mut value = 0u32;
                for _ in 0..2 {
                    let d = chars.next().ok_or("invalid syntax")?;
                    value = value * 16 + hex_digit(d).ok_or("invalid syntax")?;
                }
                out.push(value as u8);
            }
            'u' => {
                let mut value = 0u32;
                for _ in 0..4 {
                    let d = chars.next().ok_or("invalid syntax")?;
                    value = value * 16 + hex_digit(d).ok_or("invalid syntax")?;
                }
                let mut buf = [0u8; 4];
                let c = char::from_u32(value).ok_or("invalid syntax")?;
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
            'U' => {
                let mut value = 0u32;
                for _ in 0..8 {
                    let d = chars.next().ok_or("invalid syntax")?;
                    value = value * 16 + hex_digit(d).ok_or("invalid syntax")?;
                }
                let mut buf = [0u8; 4];
                let c = char::from_u32(value).ok_or("invalid syntax")?;
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
            _ => return Err("invalid syntax".to_string()),
        }
    }
    Ok(out)
}

fn hex_digit(c: char) -> Option<u32> {
    match c {
        '0'..='9' => Some(c as u32 - '0' as u32),
        'a'..='f' => Some(c as u32 - 'a' as u32 + 10),
        'A'..='F' => Some(c as u32 - 'A' as u32 + 10),
        _ => None,
    }
}

fn duration_literal_out_of_range(val: f64) -> bool {
    val > 9223372036854775808.0 / 1e9 || val < -9223372036854775808.0 / 1e9
}

#[derive(Clone, Debug)]
struct Token {
    item: Item,
    start: Pos,
    end: Pos,
}

impl Token {
    fn range(&self) -> PositionRange {
        PositionRange::new(self.start, self.end)
    }
}

fn build_tokens(lex: &mut Lexer) -> (Vec<Token>, Vec<ParseErr>, String) {
    let input = lex.input_string();
    let mut tokens = Vec::new();
    let mut errors = Vec::new();
    loop {
        let item = lex.next_item();
        if item.typ == ItemType::Eof {
            break;
        }
        if item.typ == ItemType::Error {
            let start = lex.start_pos();
            let raw_len = lex.input_len_bytes() as Pos;
            errors.push(ParseErr {
                position_range: PositionRange::new(start, raw_len),
                err: item.val.clone(),
                query: input.clone(),
                line_offset: 0,
            });
            let token = Token {
                item: item.clone(),
                start,
                end: raw_len,
            };
            tokens.push(token);
            break;
        }
        if item.typ == ItemType::Comment {
            continue;
        }
        let start = item.pos;
        let end = item.pos + item.val.len() as Pos;
        tokens.push(Token { item, start, end });
    }
    (tokens, errors, input)
}

struct ParserState {
    lex: Lexer,
    input: String,
    tokens: Vec<Token>,
    pos: usize,
    last_closing: Pos,
    parse_errors: Vec<ParseErr>,
    options: Options,
    functions: HashMap<&'static str, Function>,
    cur: Token,
    prev_end: Pos,
    histogram_hint_set: bool,
    lex_error: Option<ParseErr>,
    lex_error_recorded: bool,
    lex_error_index: usize,
    duration_context: (&'static str, &'static str),
    depth: usize,
    aggregate_depth: usize,
    offset_reads_ahead: bool,
    deep_input: bool,
    deep_type: ValueType,
    deep_start: Pos,
}

impl ParserState {
    fn new(input: &str, options: &Options) -> Self {
        let mut lex = Lexer::new(input);
        lex.set_unquoted_utf8_names(options.enable_unquoted_utf8_names);
        Self::new_with_lexer(lex, options)
    }

    fn new_bytes(input: &[u8], options: &Options) -> Self {
        let mut lex = Lexer::from_bytes(input);
        lex.set_unquoted_utf8_names(options.enable_unquoted_utf8_names);
        Self::new_with_lexer(lex, options)
    }

    fn new_with_lexer(mut lex: Lexer, options: &Options) -> Self {
        let input_len_bytes = lex.input_len_bytes();
        let input = lex.input_string();
        let (tokens, mut errors, _) = build_tokens(&mut lex);
        let cur = tokens.first().cloned().unwrap_or(Token {
            item: Item::new(ItemType::Eof, input.len() as Pos, ""),
            start: input.len() as Pos,
            end: input.len() as Pos,
        });
        let mut state = Self {
            lex,
            input,
            tokens,
            pos: 0,
            last_closing: 0,
            parse_errors: Vec::new(),
            options: options.clone(),
            functions: options.functions(),
            cur,
            prev_end: 0,
            histogram_hint_set: false,
            lex_error: errors.pop(),
            lex_error_recorded: false,
            lex_error_index: 0,
            duration_context: RANGE_CONTEXT,
            offset_reads_ahead: false,
            depth: 0,
            aggregate_depth: 0,
            deep_input: input_len_bytes > 16 * 1024,
            deep_type: ValueType::None,
            deep_start: 0,
        };
        state.surface_lex_error();
        state
    }

    /// Go's parser lexes on demand, so a lexer error counts only once the parser reads that token.
    fn surface_lex_error(&mut self) {
        if self.at(ItemType::Error) {
            if let Some(err) = self.lex_error.take() {
                self.lex_error_index = self.parse_errors.len();
                self.parse_errors.push(err);
                self.lex_error_recorded = true;
            }
        }
    }

    fn retokenize(&mut self) {
        let mut lex = Lexer::new(&self.input);
        lex.set_unquoted_utf8_names(self.options.enable_unquoted_utf8_names);
        lex.set_series_desc(true);
        let (tokens, mut errors, _) = build_tokens(&mut lex);
        self.lex = lex;
        self.tokens = tokens;
        self.parse_errors = Vec::new();
        self.lex_error = errors.pop();
        self.lex_error_recorded = false;
        self.pos = 0;
        self.cur = self.tokens.first().cloned().unwrap_or(Token {
            item: Item::new(ItemType::Eof, 0, ""),
            start: 0,
            end: 0,
        });
        self.surface_lex_error();
    }

    fn bump(&mut self) -> Token {
        let t = self.cur.clone();
        if self.pos < self.tokens.len() {
            self.pos += 1;
            self.prev_end = t.end;
            let input_end = self.lex.input_len_bytes() as Pos;
            self.cur = self.tokens.get(self.pos).cloned().unwrap_or(Token {
                item: Item::new(ItemType::Eof, input_end, ""),
                start: input_end,
                end: input_end,
            });
            self.surface_lex_error();
            match t.item.typ {
                ItemType::RightBrace
                | ItemType::RightParen
                | ItemType::RightBracket
                | ItemType::Duration
                | ItemType::Number => self.last_closing = t.end,
                _ => {}
            }
        }
        t
    }

    fn at(&self, typ: ItemType) -> bool {
        self.cur.item.typ == typ
    }

    fn eat(&mut self, typ: ItemType) -> Option<Token> {
        if self.at(typ) {
            Some(self.bump())
        } else {
            None
        }
    }

    fn input(&self) -> String {
        self.input.clone()
    }

    fn add_parse_err(&mut self, range: PositionRange, err: impl Into<String>) {
        self.parse_errors.push(ParseErr {
            position_range: range,
            err: err.into(),
            query: self.input(),
            line_offset: 0,
        });
    }

    /// An error of a rule that yacc reduces without a lookahead token, that is before Go's lexer
    /// has seen the current token.
    fn add_reduce_errf(&mut self, range: PositionRange, args: std::fmt::Arguments<'_>) {
        self.add_reduce_err(range, args.to_string());
    }

    fn add_reduce_err(&mut self, range: PositionRange, err: impl Into<String>) {
        self.add_parse_err(range, err);
        if self.lex_error_recorded && self.at(ItemType::Error) {
            self.parse_errors[self.lex_error_index..].rotate_right(1);
            self.lex_error_index += 1;
        }
    }

    /// Without a modifier, yacc reads a token to see whether one follows.
    fn add_aggregate_errf(
        &mut self,
        has_modifier: bool,
        range: PositionRange,
        args: std::fmt::Arguments<'_>,
    ) {
        if has_modifier {
            self.add_reduce_errf(range, args);
        } else {
            self.add_parse_errf(range, args);
        }
    }

    fn add_offset_err(&mut self, range: PositionRange, err: impl Into<String>) {
        if self.offset_reads_ahead {
            self.add_parse_err(range, err);
        } else {
            self.add_reduce_err(range, err);
        }
    }

    fn unexpected_in_duration(&mut self) {
        let (context, expected) = self.duration_context;
        self.unexpected(context, expected);
    }

    fn add_parse_errf(&mut self, range: PositionRange, args: std::fmt::Arguments<'_>) {
        self.add_parse_err(range, args.to_string());
    }

    fn unexpected(&mut self, context: &str, expected: &str) {
        if self.cur.item.typ == ItemType::Error {
            return;
        }
        let (context, expected) = if context.is_empty() && self.aggregate_depth > 0 {
            // yacc unwinds to the innermost `aggregate_op error` rule of generated_parser.y.
            ("aggregation", "")
        } else {
            (context, expected)
        };
        let mut msg = String::from("unexpected ");
        msg.push_str(&self.cur.item.desc());
        if !context.is_empty() {
            msg.push_str(" in ");
            msg.push_str(context);
        }
        if !expected.is_empty() {
            msg.push_str(", expected ");
            msg.push_str(expected);
        }
        let range = self.cur.range();
        self.add_parse_err(range, msg);
    }

    fn failure_result(&self) -> Result<(), ParseFailure> {
        if self.parse_errors.is_empty() {
            Ok(())
        } else {
            Err(ParseFailure {
                errors: ParseErrors(self.sorted_parse_errors()),
                unexpected: false,
            })
        }
    }

    fn sorted_parse_errors(&self) -> Vec<ParseErr> {
        self.parse_errors.clone()
    }

    fn parse_expr(&mut self) -> (Option<Expr>, Result<(), ParseFailure>) {
        if self.at(ItemType::Eof) {
            if self.parse_errors.is_empty() {
                self.add_parse_err(PositionRange::default(), "no expression found in input");
            }
            return (None, self.failure_result());
        }
        let mut expr = self.parse_expr_bp(0);
        if self.lex_error_recorded {
            return (None, self.failure_result());
        }
        if (!self.at(ItemType::Eof) || expr.is_none()) && self.parse_errors.is_empty() {
            self.unexpected("", "");
        }
        if self.deep_input {
            // Pathological inputs are parsed for errors only; avoid building a
            // deeply nested AST whose recursive check/drop would overflow.
            if !self.parse_errors.is_empty() {
                return (
                    None,
                    Err(ParseFailure {
                        errors: ParseErrors(self.sorted_parse_errors()),
                        unexpected: false,
                    }),
                );
            }
            if let Some(e) = &mut expr {
                self.check_ast(e);
            }
            return (expr, self.failure_result());
        }
        if self.parse_errors.is_empty() {
            if let Some(e) = &mut expr {
                self.check_ast(e);
            }
        }
        if self.parse_errors.is_empty() {
            (expr, Ok(()))
        } else {
            (
                expr,
                Err(ParseFailure {
                    errors: ParseErrors(self.sorted_parse_errors()),
                    unexpected: false,
                }),
            )
        }
    }

    fn parse_metric(&mut self) -> (Option<Labels>, Result<(), ParseFailure>) {
        let mut labels = self.parse_metric_inner();
        if !self.at(ItemType::Eof) {
            self.unexpected("", "");
        }
        if labels.is_none() {
            labels = Some(Labels::empty());
        }
        let result = self.failure_result();
        (labels, result)
    }

    fn parse_metric_inner(&mut self) -> Option<Labels> {
        if self.at(ItemType::LeftBrace) {
            let set = self.parse_label_set()?;
            return Some(Labels::from_labels(set));
        }
        let Some(name) = self.parse_metric_identifier() else {
            return Some(Labels::empty());
        };
        let set = if self.at(ItemType::LeftBrace) {
            self.parse_label_set()?
        } else {
            Vec::new()
        };
        let mut builder = LabelsBuilder::new(Labels::from_labels(set));
        builder.set(crate::labels::METRIC_NAME, &name.val);
        Some(builder.labels())
    }

    fn parse_metric_selector(&mut self) -> (Option<Vec<LabelMatcher>>, Result<(), ParseFailure>) {
        if self.at(ItemType::Eof) {
            self.add_parse_err(PositionRange::default(), "no expression found in input");
            return (None, self.failure_result());
        }
        let mut expr = if self.at(ItemType::LeftBrace) {
            match self.parse_label_matchers() {
                Some(e) => e,
                None => {
                    if self.parse_errors.is_empty() {
                        self.unexpected("vector selector", "");
                    }
                    return (None, self.failure_result());
                }
            }
        } else {
            match self.parse_metric_identifier() {
                Some(ident) => self.parse_vector_selector_with_name(ident),
                None => {
                    if self.parse_errors.is_empty() {
                        self.unexpected("vector selector", "");
                    }
                    return (None, self.failure_result());
                }
            }
        };
        if !self.at(ItemType::Eof) {
            self.unexpected("", "");
        }
        let result = self.failure_result();
        match &mut expr {
            Expr::VectorSelector(vs) => (Some(std::mem::take(&mut vs.label_matchers)), result),
            _ => (None, result),
        }
    }

    fn parse_series_desc(
        &mut self,
    ) -> (
        Option<Labels>,
        Option<Vec<SequenceValue>>,
        Result<(), ParseFailure>,
    ) {
        let labels = self.parse_metric_inner();
        let mut values = Vec::new();
        if self.at(ItemType::Eof) {
            let result = self.failure_result();
            return (labels, Some(values), result);
        }
        if !self.at(ItemType::Space) {
            self.unexpected("series values", "");
            let result = self.failure_result();
            return (labels, None, result);
        }
        while self.at(ItemType::Space) {
            while self.at(ItemType::Space) {
                self.bump();
            }
            if self.at(ItemType::Eof) {
                break;
            }
            match self.parse_series_item() {
                Some(mut v) => values.append(&mut v),
                None => {
                    self.unexpected("series values", "");
                    break;
                }
            }
            if !self.at(ItemType::Eof) && !self.at(ItemType::Space) {
                if !self.parse_errors.is_empty() {
                    break;
                }
                self.unexpected("series values", "");
                break;
            }
        }
        if self.parse_errors.is_empty() && !self.at(ItemType::Eof) && !self.at(ItemType::Space) {
            self.unexpected("series values", "");
        }
        let result = self.failure_result();
        (labels, Some(values), result)
    }

    fn parse_series_item(&mut self) -> Option<Vec<SequenceValue>> {
        if self.at(ItemType::Blank) {
            self.bump();
            if self.at(ItemType::Times) {
                self.bump();
                let count = self.parse_uint()?;
                return Some(vec![
                    SequenceValue {
                        value: 0.0,
                        omitted: true,
                        histogram: None,
                        counter_reset_hint_set: false,
                    };
                    count as usize
                ]);
            }
            return Some(vec![SequenceValue {
                value: 0.0,
                omitted: true,
                histogram: None,
                counter_reset_hint_set: false,
            }]);
        }
        if self.at(ItemType::OpenHist) {
            let hist = self.parse_histogram_series_value()?;
            let hint_set = self.histogram_hint_set;
            if self.at(ItemType::Times) {
                self.bump();
                let count = self.parse_uint()?;
                let sv = SequenceValue {
                    value: 0.0,
                    omitted: false,
                    histogram: Some(hist),
                    counter_reset_hint_set: hint_set,
                };
                let mut out = Vec::new();
                for _ in 0..=count {
                    out.push(sv.clone());
                }
                return Some(out);
            }
            if self.at(ItemType::Add) || self.at(ItemType::Sub) {
                let is_add = self.at(ItemType::Add);
                self.bump();
                let inc = self.parse_histogram_series_value()?;
                if !self.at(ItemType::Times) {
                    self.unexpected("series values", "x");
                    return None;
                }
                self.bump();
                let count = self.parse_uint()?;
                return Some(self.histograms_series(&hist, &inc, count, hint_set, is_add));
            }
            return Some(vec![SequenceValue {
                value: 0.0,
                omitted: false,
                histogram: Some(hist),
                counter_reset_hint_set: hint_set,
            }]);
        }
        if self.at(ItemType::Identifier) && self.cur.item.val == "stale" {
            self.bump();
            return Some(vec![SequenceValue {
                value: f64::from_bits(0x7ff0000000000002),
                omitted: false,
                histogram: None,
                counter_reset_hint_set: false,
            }]);
        }
        let mut value = self.parse_signed_series_number()?;
        if self.at(ItemType::Times) {
            self.bump();
            let count = self.parse_uint()?;
            let mut out = Vec::new();
            for _ in 0..=count {
                out.push(SequenceValue {
                    value,
                    omitted: false,
                    histogram: None,
                    counter_reset_hint_set: false,
                });
            }
            return Some(out);
        }
        if (self.at(ItemType::Add) || self.at(ItemType::Sub))
            && self.cur.start == self.prev_end
            && self.peek_is_number_ahead()
        {
            let delta = self.parse_signed_series_number()?;
            if !self.at(ItemType::Times) {
                self.unexpected("series values", "x");
                return None;
            }
            self.bump();
            let count = self.parse_uint()?;
            let mut out = Vec::new();
            for _ in 0..=count {
                out.push(SequenceValue {
                    value,
                    omitted: false,
                    histogram: None,
                    counter_reset_hint_set: false,
                });
                value += delta;
            }
            return Some(out);
        }
        Some(vec![SequenceValue {
            value,
            omitted: false,
            histogram: None,
            counter_reset_hint_set: false,
        }])
    }

    fn peek_is_number_ahead(&self) -> bool {
        let pos = self.pos + 1;
        pos < self.tokens.len()
            && matches!(
                self.tokens[pos].item.typ,
                ItemType::Number | ItemType::Duration
            )
    }

    fn parse_signed_series_number(&mut self) -> Option<f64> {
        if self.at(ItemType::Identifier) && self.cur.item.val == "stale" {
            self.bump();
            return Some(f64::from_bits(0x7ff0000000000002));
        }
        let mut sign = 1.0;
        if self.at(ItemType::Add) {
            self.bump();
        } else if self.at(ItemType::Sub) {
            sign = -1.0;
            self.bump();
        }
        match self.cur.item.typ {
            ItemType::Number => {
                let t = self.bump();
                Some(sign * self.number(&t.item.val, t.range()))
            }
            ItemType::Duration => {
                let t = self.bump();
                match parse_duration(&t.item.val) {
                    Ok(ns) => Some(sign * ns as f64 / 1e9),
                    Err(e) => {
                        self.add_parse_err(t.range(), e);
                        Some(0.0)
                    }
                }
            }
            _ => {
                self.unexpected("series values", "number or \"stale\"");
                None
            }
        }
    }

    fn parse_uint(&mut self) -> Option<u64> {
        if !self.at(ItemType::Number) {
            self.unexpected("series values", "");
            return None;
        }
        let t = self.bump();
        match t.item.val.parse::<u64>() {
            Ok(v) => Some(v),
            Err(e) => {
                self.add_parse_errf(
                    t.range(),
                    format_args!("invalid repetition in series values: {e}"),
                );
                Some(0)
            }
        }
    }

    fn parse_int(&mut self) -> Option<i64> {
        if self.at(ItemType::Sub) {
            self.bump();
            let v = self.parse_uint()?;
            Some(-(v as i64))
        } else {
            let v = self.parse_uint()?;
            Some(v as i64)
        }
    }

    fn histograms_series(
        &mut self,
        base: &FloatHistogram,
        inc: &FloatHistogram,
        times: u64,
        hint_set: bool,
        add: bool,
    ) -> Vec<SequenceValue> {
        let mut out = Vec::with_capacity(times as usize + 1);
        out.push(SequenceValue {
            value: 0.0,
            omitted: false,
            histogram: Some(base.clone()),
            counter_reset_hint_set: hint_set,
        });
        let mut cur = base.clone();
        for _ in 1..=times {
            if cur.schema > inc.schema {
                let start = self.cur.start.saturating_sub(1).min(self.prev_end);
                self.add_parse_err(
                    PositionRange::new(start, self.cur.end),
                    format!(
                        "error combining histograms: cannot merge from schema {} to {}",
                        inc.schema, cur.schema
                    ),
                );
                return out;
            }
            let combined = if add { cur.add(inc) } else { cur.sub(inc) };
            match combined {
                Ok(c) => cur = c,
                Err(e) => {
                    self.add_parse_err(self.cur.range(), e);
                    return out;
                }
            }
            out.push(SequenceValue {
                value: 0.0,
                omitted: false,
                histogram: Some(cur.clone()),
                counter_reset_hint_set: hint_set,
            });
        }
        out
    }

    fn parse_histogram_series_value(&mut self) -> Option<FloatHistogram> {
        self.eat(ItemType::OpenHist)?;
        if self.at(ItemType::CloseHist) {
            self.bump();
            self.histogram_hint_set = false;
            return Some(FloatHistogram::default());
        }
        let mut desc: HashMap<String, HistValue> = HashMap::new();
        if self.at(ItemType::Space) {
            self.bump();
            while self.at(ItemType::Space) {
                self.bump();
            }
            if !self.at(ItemType::CloseHist) {
                self.unexpected("series values", "");
                return None;
            }
        }
        while !self.at(ItemType::CloseHist) && !self.at(ItemType::Eof) {
            if self.at(ItemType::Space) {
                self.bump();
                continue;
            }
            let key = self.cur.item.typ;
            let key_name = match key {
                ItemType::SchemaDesc => "schema",
                ItemType::SumDesc => "sum",
                ItemType::CountDesc => "count",
                ItemType::ZeroBucketDesc => "z_bucket",
                ItemType::ZeroBucketWidthDesc => "z_bucket_w",
                ItemType::CustomValuesDesc => "custom_values",
                ItemType::BucketsDesc => "buckets",
                ItemType::OffsetDesc => "offset",
                ItemType::NegativeBucketsDesc => "n_buckets",
                ItemType::NegativeOffsetDesc => "n_offset",
                ItemType::CounterResetHintDesc => "counter_reset_hint",
                _ => {
                    self.unexpected(
                        "histogram description",
                        "histogram description key, e.g. buckets:[5 10 7]",
                    );
                    return None;
                }
            };
            self.bump();
            if !self.at(ItemType::Colon) {
                self.unexpected("histogram description", "colon");
                return None;
            }
            self.bump();
            let value = match key {
                ItemType::SchemaDesc | ItemType::OffsetDesc | ItemType::NegativeOffsetDesc => {
                    HistValue::Int(self.parse_int()?)
                }
                ItemType::SumDesc | ItemType::CountDesc | ItemType::ZeroBucketDesc => {
                    HistValue::Float(self.parse_signed_or_unsigned_number()?)
                }
                ItemType::ZeroBucketWidthDesc => HistValue::Float(self.parse_number_value()?),
                ItemType::CustomValuesDesc
                | ItemType::BucketsDesc
                | ItemType::NegativeBucketsDesc => HistValue::BucketSet(self.parse_bucket_set()?),
                ItemType::CounterResetHintDesc => {
                    let t = self.cur.item.typ;
                    self.bump();
                    HistValue::Hint(t)
                }
                _ => return None,
            };
            if desc.contains_key(key_name) {
                self.add_parse_errf(
                    PositionRange::default(),
                    format_args!("duplicate key \"{key_name}\" in histogram"),
                );
            } else {
                desc.insert(key_name.to_string(), value);
            }
        }
        self.eat(ItemType::CloseHist)?;
        Some(self.build_histogram_from_map(&desc))
    }

    fn build_histogram_from_map(&mut self, desc: &HashMap<String, HistValue>) -> FloatHistogram {
        let mut output = FloatHistogram::default();
        self.histogram_hint_set = false;
        if let Some(HistValue::Int(v)) = desc.get("schema") {
            output.schema = *v as i32;
        }
        if let Some(HistValue::Float(f)) = desc.get("sum") {
            output.sum = *f;
        }
        if let Some(HistValue::Float(f)) = desc.get("count") {
            output.count = *f;
        }
        if let Some(HistValue::Float(f)) = desc.get("z_bucket") {
            output.zero_count = *f;
        }
        if let Some(HistValue::Float(f)) = desc.get("z_bucket_w") {
            output.zero_threshold = *f;
        }
        if let Some(HistValue::BucketSet(b)) = desc.get("custom_values") {
            output.custom_values = b.clone();
        }
        if let Some(v) = desc.get("counter_reset_hint") {
            self.histogram_hint_set = true;
            if let HistValue::Hint(t) = v {
                output.counter_reset_hint = match t {
                    ItemType::UnknownCounterReset => CounterResetHint::Unknown,
                    ItemType::CounterReset => CounterResetHint::CounterReset,
                    ItemType::NotCounterReset => CounterResetHint::NotCounterReset,
                    ItemType::GaugeType => CounterResetHint::GaugeType,
                    other => {
                        self.add_parse_errf(
                            self.cur.range(),
                            format_args!("error parsing counter_reset_hint: unknown value {other}"),
                        );
                        CounterResetHint::Unknown
                    }
                };
            }
        }
        let (buckets, spans) = self.build_histogram_buckets_and_spans(desc, "buckets", "offset");
        output.positive_buckets = buckets;
        output.positive_spans = spans;
        let (buckets, spans) =
            self.build_histogram_buckets_and_spans(desc, "n_buckets", "n_offset");
        output.negative_buckets = buckets;
        output.negative_spans = spans;
        output
    }

    fn build_histogram_buckets_and_spans(
        &mut self,
        desc: &HashMap<String, HistValue>,
        buckets_key: &str,
        offset_key: &str,
    ) -> (Vec<f64>, Vec<Span>) {
        let mut bucket_count = 0usize;
        let mut buckets = Vec::new();
        if let Some(v) = desc.get(buckets_key) {
            if let HistValue::BucketSet(b) = v {
                bucket_count = b.len();
                buckets = b.clone();
            } else {
                self.add_parse_errf(
                    self.cur.range(),
                    format_args!("error parsing {buckets_key} float array"),
                );
            }
        }
        let mut offset = 0i32;
        if let Some(v) = desc.get(offset_key) {
            if let HistValue::Int(i) = v {
                offset = *i as i32;
            } else {
                self.add_parse_errf(
                    self.cur.range(),
                    format_args!("error parsing {offset_key} number"),
                );
            }
        }
        let mut spans = Vec::new();
        if bucket_count > 0 {
            spans.push(Span {
                offset,
                length: bucket_count as u32,
            });
        }
        (buckets, spans)
    }

    fn parse_bucket_set(&mut self) -> Option<Vec<f64>> {
        self.eat(ItemType::LeftBracket)?;
        let mut out = Vec::new();
        if self.at(ItemType::Space) {
            self.unexpected("series values", "");
            return None;
        }
        while !self.at(ItemType::RightBracket) {
            out.push(self.parse_signed_or_unsigned_number()?);
            if self.at(ItemType::Space) {
                self.bump();
                if self.at(ItemType::RightBracket) {
                    break;
                }
            }
        }
        self.eat(ItemType::RightBracket)?;
        Some(out)
    }

    fn parse_number_value(&mut self) -> Option<f64> {
        match self.cur.item.typ {
            ItemType::Number => {
                let t = self.bump();
                Some(self.number(&t.item.val, t.range()))
            }
            ItemType::Duration => {
                let t = self.bump();
                match parse_duration(&t.item.val) {
                    Ok(ns) => Some(ns as f64 / 1e9),
                    Err(e) => {
                        self.add_parse_err(t.range(), e);
                        Some(0.0)
                    }
                }
            }
            _ => None,
        }
    }

    fn parse_signed_or_unsigned_number(&mut self) -> Option<f64> {
        if self.at(ItemType::Add) || self.at(ItemType::Sub) {
            let sign = if self.at(ItemType::Sub) { -1.0 } else { 1.0 };
            self.bump();
            self.parse_number_value().map(|v| sign * v)
        } else {
            self.parse_number_value()
        }
    }

    fn parse_metric_identifier(&mut self) -> Option<Item> {
        let t = self.cur.clone();
        let allowed = matches!(
            t.item.typ,
            ItemType::Identifier
                | ItemType::MetricIdentifier
                | ItemType::Avg
                | ItemType::BitAnd
                | ItemType::BitOr
                | ItemType::BitXor
                | ItemType::BottomK
                | ItemType::By
                | ItemType::Count
                | ItemType::CountValues
                | ItemType::Fill
                | ItemType::FillLeft
                | ItemType::FillRight
                | ItemType::Group
                | ItemType::Land
                | ItemType::Lor
                | ItemType::Lunless
                | ItemType::Max
                | ItemType::Min
                | ItemType::Offset
                | ItemType::Quantile
                | ItemType::Stddev
                | ItemType::Stdvar
                | ItemType::Sum
                | ItemType::TopK
                | ItemType::Without
                | ItemType::Start
                | ItemType::End
                | ItemType::LimitK
                | ItemType::LimitRatio
                | ItemType::Step
                | ItemType::Range
                | ItemType::Anchored
                | ItemType::Smoothed
                | ItemType::MaxOf
                | ItemType::MinOf
        );
        if !allowed {
            return None;
        }
        self.bump();
        Some(t.item)
    }

    fn parse_label_set(&mut self) -> Option<Vec<Label>> {
        self.eat(ItemType::LeftBrace)?;
        let mut out = Vec::new();
        if self.at(ItemType::RightBrace) {
            self.bump();
            return Some(out);
        }
        loop {
            if self.at(ItemType::Eof) {
                self.unexpected("label set", "closing brace");
                return Some(out);
            }
            let name_item = self.cur.clone();
            let name = if self.at(ItemType::Identifier) {
                self.bump();
                name_item.item.val
            } else if self.at(ItemType::String) {
                self.bump();
                let val = self.unquote_string(&name_item.item.val, name_item.range());
                if !self.at(ItemType::Eql) {
                    if self.at(ItemType::Comma) || self.at(ItemType::RightBrace) {
                        out.push(Label::new(crate::labels::METRIC_NAME, val));
                        if self.at(ItemType::Comma) {
                            self.bump();
                            if self.at(ItemType::RightBrace) {
                                self.bump();
                                break;
                            }
                            continue;
                        }
                        self.bump();
                        break;
                    }
                    if self.at(ItemType::Eof) {
                        self.unexpected("label set", "\"=\"");
                    } else {
                        self.unexpected("label set", "\",\" or \"}\"");
                    }
                    return Some(out);
                }
                val
            } else {
                self.unexpected("label set", "identifier or \"}\"");
                return Some(out);
            };
            if !self.at(ItemType::Eql) {
                self.unexpected("label set", "\"=\"");
                return Some(out);
            }
            self.bump();
            if !self.at(ItemType::String) {
                self.unexpected("label set", "string");
                return Some(out);
            }
            let val_tok = self.bump();
            let value = self.unquote_string(&val_tok.item.val, val_tok.range());
            out.push(Label::new(name, value));
            if self.at(ItemType::Comma) {
                self.bump();
                if self.at(ItemType::RightBrace) {
                    self.bump();
                    break;
                }
                continue;
            }
            if self.at(ItemType::RightBrace) {
                self.bump();
                break;
            }
            if !self.at(ItemType::Error) {
                self.unexpected("label set", "\",\" or \"}\"");
            }
            break;
        }
        Some(out)
    }

    fn parse_label_matchers(&mut self) -> Option<Expr> {
        let left = self.eat(ItemType::LeftBrace)?;
        let mut matchers = Vec::new();
        if self.at(ItemType::RightBrace) {
            let right = self.bump();
            return Some(Expr::VectorSelector(Box::new(VectorSelector {
                name: String::new(),
                label_matchers: matchers,
                pos_range: PositionRange::new(left.start, right.end),
                ..empty_vector_selector()
            })));
        }
        loop {
            let errors_before = self.parse_errors.len();
            let matcher = self.parse_label_matcher();
            if let Some(m) = matcher {
                matchers.push(m);
            }
            if self.parse_errors.len() > errors_before {
                // Upstream recovers the malformed matcher list with a single
                // error production and resumes at the closing brace.
                while !self.at(ItemType::Eof) && !self.at(ItemType::RightBrace) {
                    self.bump();
                }
                if self.at(ItemType::RightBrace) {
                    self.bump();
                }
                return Some(Expr::VectorSelector(Box::new(VectorSelector {
                    name: String::new(),
                    label_matchers: matchers,
                    pos_range: PositionRange::new(left.start, self.prev_end),
                    ..empty_vector_selector()
                })));
            }
            if self.at(ItemType::Comma) {
                self.bump();
                if self.at(ItemType::RightBrace) {
                    let right = self.bump();
                    return Some(Expr::VectorSelector(Box::new(VectorSelector {
                        name: String::new(),
                        label_matchers: matchers,
                        pos_range: PositionRange::new(left.start, right.end),
                        ..empty_vector_selector()
                    })));
                }
                continue;
            }
            if self.at(ItemType::RightBrace) {
                let right = self.bump();
                return Some(Expr::VectorSelector(Box::new(VectorSelector {
                    name: String::new(),
                    label_matchers: matchers,
                    pos_range: PositionRange::new(left.start, right.end),
                    ..empty_vector_selector()
                })));
            }
            self.unexpected("label matching", "\",\" or \"}\"");
            return Some(Expr::VectorSelector(Box::new(VectorSelector {
                name: String::new(),
                label_matchers: matchers,
                pos_range: PositionRange::new(left.start, self.cur.end),
                ..empty_vector_selector()
            })));
        }
    }

    fn parse_label_matcher(&mut self) -> Option<LabelMatcher> {
        if self.at(ItemType::Identifier) {
            let name = self.bump();
            if !matches!(
                self.cur.item.typ,
                ItemType::Eql | ItemType::Neq | ItemType::EqlRegex | ItemType::NeqRegex
            ) {
                self.unexpected("label matching", "label matching operator");
                return None;
            }
            let op = self.bump();
            if !self.at(ItemType::String) {
                if self.at(ItemType::Error) {
                    return None;
                }
                self.unexpected("label matching", "string");
                return None;
            }
            let value = self.bump();
            return self.new_label_matcher(&name.item, &op.item, &value.item);
        }
        if self.at(ItemType::String) {
            let string_tok = self.bump();
            let name = self.string_identifier(&string_tok);
            if matches!(
                self.cur.item.typ,
                ItemType::Eql | ItemType::Neq | ItemType::EqlRegex | ItemType::NeqRegex
            ) {
                let op = self.bump();
                if !self.at(ItemType::String) {
                    if self.at(ItemType::Eof) && self.lex_error_recorded {
                        return None;
                    }
                    self.unexpected("label matching", "string");
                    return None;
                }
                let value = self.bump();
                return self.new_label_matcher(&name, &op.item, &value.item);
            }
            return self.new_metric_name_matcher(&name);
        }
        self.unexpected("label matching", "identifier or \"}\"");
        None
    }

    fn string_identifier(&mut self, tok: &Token) -> Item {
        let unquoted = self.unquote_string(&tok.item.val, tok.range());
        Item::new(ItemType::MetricIdentifier, tok.start, unquoted)
    }

    fn parse_vector_selector_with_name(&mut self, ident: Item) -> Expr {
        let start = ident.pos;
        let name = ident.val.clone();
        if self.at(ItemType::LeftBrace) {
            if let Some(Expr::VectorSelector(mut vs)) = self.parse_label_matchers() {
                vs.pos_range = PositionRange::new(start, vs.pos_range.end);
                vs.name = name;
                self.assemble_vector_selector(&mut vs);
                if self.deep_input {
                    self.check_vector_selector_deep(&vs);
                }
                return Expr::VectorSelector(vs);
            }
            return Expr::VectorSelector(Box::new(VectorSelector {
                name,
                pos_range: PositionRange::new(start, self.prev_end),
                ..empty_vector_selector()
            }));
        }
        let mut vs = VectorSelector {
            name,
            pos_range: ident.position_range(),
            ..empty_vector_selector()
        };
        self.assemble_vector_selector(&mut vs);
        if self.deep_input {
            self.check_vector_selector_deep(&vs);
        }
        Expr::VectorSelector(Box::new(vs))
    }

    fn deep_type_for_operand(&self, expr: &Expr) -> ValueType {
        match expr {
            Expr::NumberLiteral(_) | Expr::Duration(_) => ValueType::Scalar,
            Expr::StringLiteral(_) => ValueType::String,
            Expr::VectorSelector(_) | Expr::Aggregate(_) => ValueType::Vector,
            Expr::MatrixSelector(_) | Expr::Subquery(_) => ValueType::Matrix,
            Expr::Call(c) => c.func.return_type,
            Expr::Paren(p) => self.deep_type_for_operand(&p.expr),
            Expr::Unary(u) => self.deep_type_for_operand(&u.expr),
            Expr::StepInvariant(s) => self.deep_type_for_operand(&s.expr),
            Expr::Binary(b) => {
                let lt = self.deep_type_for_operand(&b.lhs);
                let rt = self.deep_type_for_operand(&b.rhs);
                if lt == ValueType::Scalar && rt == ValueType::Scalar {
                    ValueType::Scalar
                } else {
                    ValueType::Vector
                }
            }
        }
    }

    fn parse_expr_bp(&mut self, min_bp: u8) -> Option<Expr> {
        self.depth += 1;
        if self.depth > 1000 {
            self.depth -= 1;
            if self.parse_errors.is_empty() {
                self.add_parse_err(self.cur.range(), "expression is too deeply nested");
            }
            return None;
        }
        let lhs = self.parse_prefix();
        if lhs.is_none() {
            self.depth -= 1;
            return None;
        }
        let mut lhs = lhs.unwrap_or_else(|| {
            Expr::NumberLiteral(NumberLiteral {
                val: 0.0,
                duration: false,
                pos_range: PositionRange::default(),
            })
        });
        loop {
            if self.at(ItemType::Eof) {
                break;
            }
            if self.at(ItemType::Offset) {
                self.bump();
                let offset_expr = self.parse_offset_duration_expr()?;
                self.apply_offset(&mut lhs, offset_expr);
                continue;
            }
            if self.at(ItemType::Anchored) {
                self.bump();
                self.set_anchored(&mut lhs);
                continue;
            }
            if self.at(ItemType::Smoothed) {
                self.bump();
                self.set_smoothed(&mut lhs);
                continue;
            }
            if self.at(ItemType::At) {
                self.bump();
                let at_expr = if self.at(ItemType::Start) || self.at(ItemType::End) {
                    let op = self.bump();
                    if !self.at(ItemType::LeftParen) {
                        self.unexpected("@", "timestamp");
                        break;
                    }
                    self.bump();
                    if !self.at(ItemType::RightParen) {
                        self.unexpected("@", "timestamp");
                        break;
                    }
                    self.bump();
                    AtExpr::Preprocessor(op.item)
                } else {
                    match self.parse_signed_or_unsigned_number() {
                        Some(v) => AtExpr::Timestamp(v),
                        None => {
                            self.unexpected("@", "timestamp");
                            break;
                        }
                    }
                };
                self.apply_at(&mut lhs, at_expr);
                continue;
            }
            if self.at(ItemType::LeftBracket) {
                if let Some(inner) = self.parse_range_or_subquery(&mut lhs) {
                    lhs = inner;
                    continue;
                }
            }
            let Some((l_bp, r_bp)) = infix_binding_power(self.cur.item.typ) else {
                break;
            };
            if l_bp < min_bp {
                break;
            }
            let op = self.bump();
            let modifiers = match self.parse_bin_modifier() {
                Some(m) => m,
                None => break,
            };
            let Some(rhs) = self.parse_expr_bp(r_bp) else {
                if self.at(ItemType::Eof) && self.parse_errors.is_empty() {
                    self.unexpected("", "");
                }
                self.depth -= 1;
                return Some(lhs);
            };
            if self.deep_input {
                let lhs_type = if self.deep_type == ValueType::None {
                    lhs.value_type()
                } else {
                    self.deep_type
                };
                let rhs_type = self.deep_type_for_operand(&rhs);
                self.deep_type = if lhs_type == ValueType::Scalar && rhs_type == ValueType::Scalar {
                    ValueType::Scalar
                } else {
                    ValueType::Vector
                };
            } else {
                lhs = self.new_binary_expression(lhs, op.item, modifiers, rhs);
            }
        }
        self.depth -= 1;
        Some(lhs)
    }

    fn parse_prefix(&mut self) -> Option<Expr> {
        let t = self.cur.clone();
        if t.item.typ.is_aggregator() {
            if self.aggregate_starts_here() {
                return self.parse_aggregate_expr();
            }
            self.bump();
            return Some(self.parse_vector_selector_with_name(t.item));
        }
        if t.item.typ == ItemType::LeftParen {
            self.bump();
            let inner = self.parse_expr_bp(0)?;
            let right = match self.eat(ItemType::RightParen) {
                Some(r) => r,
                None => {
                    self.unexpected("", "");
                    return Some(Expr::Paren(Box::new(ParenExpr {
                        expr: Box::new(inner),
                        pos_range: PositionRange::new(t.start, self.cur.end),
                    })));
                }
            };
            return Some(Expr::Paren(Box::new(ParenExpr {
                expr: Box::new(inner),
                pos_range: PositionRange::new(t.start, right.end),
            })));
        }
        if t.item.typ == ItemType::Add || t.item.typ == ItemType::Sub {
            self.bump();
            let expr = self.parse_expr_bp(PREFIX_BP)?;
            if let Expr::NumberLiteral(mut nl) = expr {
                if t.item.typ == ItemType::Sub {
                    nl.val *= -1.0;
                }
                nl.pos_range.start = t.start;
                return Some(Expr::NumberLiteral(nl));
            }
            return Some(Expr::Unary(Box::new(UnaryExpr {
                op: t.item.typ,
                expr: Box::new(expr),
                start_pos: t.start,
            })));
        }
        if t.item.typ == ItemType::Number || t.item.typ == ItemType::Duration {
            self.bump();
            return Some(Expr::NumberLiteral(self.number_duration_literal(&t)));
        }
        if t.item.typ == ItemType::String {
            self.bump();
            let (val, raw) = self.unquote_string_literal(&t.item.val, t.range());
            return Some(Expr::StringLiteral(StringLiteral {
                val,
                raw,
                pos_range: t.range(),
            }));
        }
        if t.item.typ == ItemType::LeftBrace {
            let vs = self.parse_label_matchers()?;
            let mut vs = match vs {
                Expr::VectorSelector(vs) => *vs,
                other => return Some(other),
            };
            self.assemble_vector_selector(&mut vs);
            if self.deep_input {
                self.check_vector_selector_deep(&vs);
            }
            return Some(Expr::VectorSelector(Box::new(vs)));
        }
        if is_function_name_token(t.item.typ) {
            match self.try_parse_function_call() {
                Some(Some(expr)) => return Some(expr),
                Some(None) => return None,
                None => {}
            }
        }
        if is_metric_identifier(t.item.typ) {
            self.bump();
            return Some(self.parse_vector_selector_with_name(t.item));
        }
        if t.item.typ == ItemType::Eof {
            return None;
        }
        self.unexpected("", "");
        self.bump();
        None
    }

    fn number_duration_literal(&mut self, t: &Token) -> NumberLiteral {
        if t.item.typ == ItemType::Number {
            NumberLiteral {
                val: self.number(&t.item.val, t.range()),
                duration: false,
                pos_range: t.range(),
            }
        } else {
            let mut dur = 0i64;
            match parse_duration(&t.item.val) {
                Ok(v) => dur = v,
                Err(e) => self.add_reduce_err(t.range(), e),
            }
            NumberLiteral {
                val: dur as f64 / 1e9,
                duration: true,
                pos_range: t.range(),
            }
        }
    }

    fn number(&mut self, val: &str, range: PositionRange) -> f64 {
        let cleaned: String = val.chars().filter(|c| *c != '_').collect();
        let underscores_ok = underscore_ok(val);
        if underscores_ok {
            if let Ok(n) = parse_go_int(&cleaned) {
                return n as f64;
            }
        }
        let parsed = if underscores_ok {
            parse_go_float(&cleaned)
        } else {
            Err(format!(
                "strconv.ParseFloat: parsing {}: invalid syntax",
                go_quote(val)
            ))
        };
        match parsed {
            Ok(f) => f,
            Err(e) => {
                self.add_reduce_errf(range, format_args!("error parsing number: {e}"));
                0.0
            }
        }
    }

    fn aggregate_starts_here(&self) -> bool {
        let next = self.tokens.get(self.pos + 1).map(|t| t.item.typ);
        matches!(
            next,
            Some(ItemType::LeftParen) | Some(ItemType::By) | Some(ItemType::Without)
        )
    }

    fn parse_aggregate_expr(&mut self) -> Option<Expr> {
        let op = self.bump();
        let ret = self.parse_aggregate_expr_body(op);
        if !self.parse_errors.is_empty() {
            return ret;
        }
        ret
    }

    fn check_vector_selector_deep(&mut self, vs: &VectorSelector) {
        if !vs.name.is_empty() {
            for m in vs
                .label_matchers
                .iter()
                .take(vs.label_matchers.len().saturating_sub(1))
            {
                if m.name == crate::labels::METRIC_NAME {
                    self.add_parse_errf(
                        vs.pos_range,
                        format_args!(
                            "metric name must not be set twice: {:?} or {:?}",
                            vs.name, m.value
                        ),
                    );
                }
            }
            return;
        }
        if vs.bypass_empty_matcher_check {
            return;
        }
        let not_empty = vs.label_matchers.iter().any(|lm| !lm.matches(""));
        if !not_empty {
            self.add_parse_err(
                vs.pos_range,
                "vector selector must contain at least one non-empty matcher",
            );
        }
    }

    fn parse_aggregate_expr_body(&mut self, op: Token) -> Option<Expr> {
        let mut ret = AggregateExpr {
            unquoted_utf8_names: self.options.enable_unquoted_utf8_names,
            op: op.item.typ,
            expr: None,
            param: None,
            grouping: Vec::new(),
            without: false,
            pos_range: PositionRange::default(),
        };
        let mut had_prefix_modifier = false;
        if self.at(ItemType::By) || self.at(ItemType::Without) {
            had_prefix_modifier = true;
            let without = self.at(ItemType::Without);
            self.bump();
            let errors_before = self.parse_errors.len();
            let grouping = match self.parse_grouping_labels() {
                Some(g) => g,
                None => return Some(Expr::Aggregate(Box::new(ret))),
            };
            ret.grouping = grouping;
            ret.without = without;
            if self.parse_errors.len() > errors_before {
                return Some(Expr::Aggregate(Box::new(ret)));
            }
        }
        if !self.at(ItemType::LeftParen) {
            if !self.lex_error_recorded {
                self.unexpected("aggregation", "");
            }
            return Some(Expr::Aggregate(Box::new(ret)));
        }
        self.aggregate_depth += 1;
        let args = self.parse_function_call_body();
        self.aggregate_depth -= 1;
        // Without its closing parenthesis the rule is not reduced at all.
        let mut has_modifier = had_prefix_modifier && args.is_some();
        let args = match args {
            Some(a) => a,
            None => {
                // Empty/invalid aggregate body: still report the aggregate's
                // own arity error below when no arguments were collected.
                if self.parse_errors.is_empty() {
                    return Some(Expr::Aggregate(Box::new(ret)));
                }
                Expressions(Vec::new())
            }
        };
        if !had_prefix_modifier && (self.at(ItemType::By) || self.at(ItemType::Without)) {
            let without = self.at(ItemType::Without);
            self.bump();
            let grouping = match self.parse_grouping_labels() {
                Some(g) => g,
                None => return Some(Expr::Aggregate(Box::new(ret))),
            };
            ret.grouping = grouping;
            ret.without = without;
            has_modifier = true;
        }
        ret.pos_range = PositionRange::new(op.start, self.last_closing);
        ret.op = op.item.typ;
        if args.0.is_empty() {
            self.add_aggregate_errf(
                has_modifier,
                ret.pos_range,
                format_args!("no arguments for aggregate expression provided"),
            );
            return Some(Expr::Aggregate(Box::new(ret)));
        }
        let mut desired_args = 1usize;
        if ret.op.is_aggregator_with_param() {
            if !self.options.enable_experimental_functions && ret.op.is_experimental_aggregator() {
                self.add_aggregate_errf(
                    has_modifier,
                    ret.pos_range,
                    format_args!("function {:?} is not enabled", ret.op.to_string()),
                );
                return Some(Expr::Aggregate(Box::new(ret)));
            }
            desired_args = 2;
            ret.param = Some(Box::new(args.0[0].clone()));
        }
        if args.0.len() != desired_args {
            self.add_aggregate_errf(
                has_modifier,
                ret.pos_range,
                format_args!(
                    "wrong number of arguments for aggregate expression provided, expected {desired_args}, got {}",
                    args.0.len()
                ),
            );
            return Some(Expr::Aggregate(Box::new(ret)));
        }
        ret.expr = Some(Box::new(args.0[desired_args - 1].clone()));
        Some(Expr::Aggregate(Box::new(ret)))
    }

    fn parse_grouping_labels(&mut self) -> Option<Vec<String>> {
        if !self.at(ItemType::LeftParen) {
            self.unexpected("grouping opts", "\"(\"");
            return None;
        }
        self.bump();
        let mut labels = Vec::new();
        if self.at(ItemType::RightParen) {
            self.bump();
            return Some(labels);
        }
        loop {
            if self.at(ItemType::Eof) {
                self.unexpected("grouping opts", "label");
                return Some(labels);
            }
            let t = self.cur.clone();
            if self.at(ItemType::String) {
                self.bump();
                let unquoted = self.unquote_string(&t.item.val, t.range());
                if !is_valid_utf8_label_name(&unquoted) {
                    self.add_reduce_errf(
                        t.range(),
                        format_args!("invalid label name for grouping: {}", go_quote(&unquoted)),
                    );
                }
                labels.push(unquoted);
            } else if self.is_maybe_label() {
                self.bump();
                if !is_valid_utf8_label_name(&t.item.val) {
                    self.add_reduce_errf(
                        t.range(),
                        format_args!("invalid label name for grouping: {}", go_quote(&t.item.val)),
                    );
                }
                labels.push(t.item.val);
            } else {
                self.unexpected("grouping opts", "label");
                while !self.at(ItemType::Eof) && !self.at(ItemType::RightParen) {
                    self.bump();
                }
                if self.at(ItemType::RightParen) {
                    self.bump();
                }
                return Some(labels);
            }
            if self.at(ItemType::Comma) {
                self.bump();
                if self.at(ItemType::RightParen) {
                    self.bump();
                    break;
                }
                continue;
            }
            if self.at(ItemType::RightParen) {
                self.bump();
                break;
            }
            self.unexpected("grouping opts", "\",\" or \")\"");
            return None;
        }
        Some(labels)
    }

    fn is_maybe_label(&self) -> bool {
        matches!(
            self.cur.item.typ,
            ItemType::Avg
                | ItemType::Bool
                | ItemType::BottomK
                | ItemType::By
                | ItemType::Count
                | ItemType::CountValues
                | ItemType::Group
                | ItemType::GroupLeft
                | ItemType::GroupRight
                | ItemType::Fill
                | ItemType::FillLeft
                | ItemType::FillRight
                | ItemType::Identifier
                | ItemType::Ignoring
                | ItemType::Land
                | ItemType::Lor
                | ItemType::Lunless
                | ItemType::Max
                | ItemType::MetricIdentifier
                | ItemType::Min
                | ItemType::Offset
                | ItemType::On
                | ItemType::Quantile
                | ItemType::Stddev
                | ItemType::Stdvar
                | ItemType::Sum
                | ItemType::TopK
                | ItemType::Start
                | ItemType::End
                | ItemType::Atan2
                | ItemType::BitAnd
                | ItemType::BitOr
                | ItemType::BitXor
                | ItemType::LimitK
                | ItemType::LimitRatio
                | ItemType::Step
                | ItemType::Range
                | ItemType::Anchored
                | ItemType::Smoothed
                | ItemType::MaxOf
                | ItemType::MinOf
        )
    }

    fn parse_function_call_body(&mut self) -> Option<Expressions> {
        self.eat(ItemType::LeftParen)?;
        let mut args = Vec::new();
        if self.at(ItemType::RightParen) {
            self.bump();
            return Some(Expressions(args));
        }
        loop {
            if self.at(ItemType::Eof) {
                break;
            }
            let arg = self.parse_expr_bp(0)?;
            args.push(arg);
            if self.at(ItemType::Comma) {
                let comma = self.bump();
                if !starts_expr(self.cur.item.typ) {
                    self.add_parse_errf(
                        comma.range(),
                        format_args!("trailing commas not allowed in function call args"),
                    );
                    break;
                }
                continue;
            }
            break;
        }
        if !self.at(ItemType::RightParen) {
            if self.lex_error_recorded {
                // The lexer error is presented to the grammar as end-of-input,
                // so a call body truncated by it fails to reduce.
                return None;
            }
            self.unexpected("", "");
        } else {
            self.bump();
        }
        Some(Expressions(args))
    }

    fn try_parse_function_call(&mut self) -> Option<Option<Expr>> {
        let t = self.cur.clone();
        if !is_function_name_token(t.item.typ) {
            return None;
        }
        if self.pos + 1 >= self.tokens.len() {
            return None;
        }
        if self.tokens[self.pos + 1].item.typ != ItemType::LeftParen {
            return None;
        }
        let func = self.functions.get(t.item.val.as_str()).cloned();
        self.bump();
        let args = match self.parse_function_call_body() {
            Some(a) => a,
            None => return Some(None),
        };
        let func = match func {
            Some(f) => f,
            None => {
                self.add_reduce_errf(
                    t.range(),
                    format_args!("unknown function with name {}", go_quote(&t.item.val)),
                );
                Function {
                    name: t.item.val.clone(),
                    arg_types: Vec::new(),
                    variadic: 0,
                    return_type: ValueType::None,
                    experimental: false,
                }
            }
        };
        if func.experimental && !self.options.enable_experimental_functions {
            self.add_reduce_errf(
                t.range(),
                format_args!("function {:?} is not enabled", t.item.val),
            );
        }
        let pos_range = PositionRange::new(t.start, self.last_closing);
        Some(Some(Expr::Call(Box::new(Call {
            func,
            args,
            pos_range,
        }))))
    }

    fn parse_bin_modifier(&mut self) -> Option<BinaryExpr> {
        let mut ret = BinaryExpr {
            unquoted_utf8_names: self.options.enable_unquoted_utf8_names,
            op: ItemType::Eof,
            lhs: Box::new(Expr::NumberLiteral(NumberLiteral {
                val: 0.0,
                duration: false,
                pos_range: PositionRange::default(),
            })),
            rhs: Box::new(Expr::NumberLiteral(NumberLiteral {
                val: 0.0,
                duration: false,
                pos_range: PositionRange::default(),
            })),
            vector_matching: Some(VectorMatching {
                card: VectorMatchCardinality::OneToOne,
                matching_labels: Vec::new(),
                on: false,
                include: Vec::new(),
                fill_values: VectorMatchFillValues::default(),
            }),
            return_bool: false,
        };
        if self.at(ItemType::Bool) {
            self.bump();
            ret.return_bool = true;
        }
        let mut had_on_or_ignoring = false;
        if self.at(ItemType::On) || self.at(ItemType::Ignoring) {
            had_on_or_ignoring = true;
            let on = self.at(ItemType::On);
            self.bump();
            let labels = self.parse_grouping_labels()?;
            if let Some(vm) = &mut ret.vector_matching {
                vm.matching_labels = labels;
                vm.on = on;
            }
        }
        if had_on_or_ignoring && (self.at(ItemType::GroupLeft) || self.at(ItemType::GroupRight)) {
            let left = self.at(ItemType::GroupLeft);
            self.bump();
            let include = if self.at(ItemType::LeftParen) {
                self.parse_grouping_labels()?
            } else if starts_expr(self.cur.item.typ) {
                Vec::new()
            } else {
                self.unexpected("grouping opts", "\"(\"");
                return None;
            };
            if let Some(vm) = &mut ret.vector_matching {
                vm.card = if left {
                    VectorMatchCardinality::ManyToOne
                } else {
                    VectorMatchCardinality::OneToMany
                };
                vm.include = include;
            }
        }
        loop {
            if self.at(ItemType::Fill) {
                self.bump();
                let value = self.parse_fill_value()?;
                if let Some(vm) = &mut ret.vector_matching {
                    vm.fill_values.lhs = Some(value);
                    vm.fill_values.rhs = Some(value);
                }
                continue;
            }
            if self.at(ItemType::FillLeft) {
                self.bump();
                let value = self.parse_fill_value()?;
                if let Some(vm) = &mut ret.vector_matching {
                    vm.fill_values.lhs = Some(value);
                }
                continue;
            }
            if self.at(ItemType::FillRight) {
                self.bump();
                let value = self.parse_fill_value()?;
                if let Some(vm) = &mut ret.vector_matching {
                    vm.fill_values.rhs = Some(value);
                }
                continue;
            }
            break;
        }
        Some(ret)
    }

    fn parse_fill_value(&mut self) -> Option<f64> {
        if !self.at(ItemType::LeftParen) {
            self.unexpected("fill", "\"(\"");
            return None;
        }
        self.bump();
        let sign = if self.at(ItemType::Sub) {
            self.bump();
            -1.0
        } else if self.at(ItemType::Add) {
            self.bump();
            1.0
        } else {
            1.0
        };
        let lit = if self.at(ItemType::Number) || self.at(ItemType::Duration) {
            let t = self.bump();
            self.number_duration_literal(&t)
        } else {
            self.unexpected("fill", "number");
            return None;
        };
        if !self.at(ItemType::RightParen) {
            self.unexpected("fill", "\")\"");
            return None;
        }
        self.bump();
        Some(sign * lit.val)
    }

    fn new_binary_expression(
        &mut self,
        lhs: Expr,
        op: Item,
        modifiers: BinaryExpr,
        rhs: Expr,
    ) -> Expr {
        let mut ret = modifiers;
        ret.op = op.typ;
        ret.lhs = Box::new(lhs);
        ret.rhs = Box::new(rhs);
        if !self.options.enable_binop_fill_modifiers {
            if let Some(vm) = &ret.vector_matching {
                if vm.fill_values.lhs.is_some() || vm.fill_values.rhs.is_some() {
                    let range = merge_ranges(&ret.lhs, &ret.rhs);
                    self.add_parse_err(
                        range,
                        "binop fill modifiers are experimental and not enabled",
                    );
                }
            }
        }
        Expr::Binary(Box::new(ret))
    }

    fn check_positive_duration(&mut self, expr: &Expr) {
        if let Expr::NumberLiteral(nl) = expr {
            if nl.val <= 0.0 {
                self.add_parse_errf(
                    nl.pos_range,
                    format_args!("duration must be greater than 0"),
                );
            }
        }
    }

    fn parse_offset_duration_expr(&mut self) -> Option<Expr> {
        self.duration_context = OFFSET_CONTEXT;
        self.offset_reads_ahead = false;
        if self.at(ItemType::Step) || self.at(ItemType::Range) {
            let t = self.bump();
            self.expect_paren_pair()?;
            return Some(Expr::Duration(Box::new(DurationExpr {
                op: t.item.typ,
                lhs: None,
                rhs: None,
                wrapped: false,
                start_pos: t.start,
                end_pos: self.prev_end,
            })));
        }
        if self.at(ItemType::MaxOf) || self.at(ItemType::MinOf) {
            let t = self.bump();
            if self.eat(ItemType::LeftParen).is_none() {
                self.unexpected_in_duration();
                return None;
            }
            let lhs = self.parse_duration_expr_bp(0)?;
            if !self.at(ItemType::Comma) {
                self.unexpected_in_duration();
                return None;
            }
            self.bump();
            let rhs = self.parse_duration_expr_bp(0)?;
            let right = self.expect_duration_paren()?;
            let end_pos = right.end;
            return Some(Expr::Duration(Box::new(DurationExpr {
                op: t.item.typ,
                lhs: Some(Box::new(lhs)),
                rhs: Some(Box::new(rhs)),
                wrapped: false,
                start_pos: t.start,
                end_pos,
            })));
        }
        let sign = if self.at(ItemType::Add) || self.at(ItemType::Sub) {
            Some(self.bump())
        } else {
            None
        };
        if let Some(sign) = &sign {
            if self.at(ItemType::Add) || self.at(ItemType::Sub) {
                let expr = self.parse_duration_expr_bp(PREFIX_BP)?;
                return Some(self.apply_unary_op_to_duration_expr(sign, expr, false));
            }
        }
        if self.at(ItemType::LeftParen) {
            let Some(sign) = sign else {
                self.offset_reads_ahead = true;
                return self.parse_duration_expr_bp(0);
            };
            self.bump();
            let inner = self.parse_duration_expr_bp(0)?;
            self.expect_duration_paren()?;
            return Some(self.apply_unary_op_to_duration_expr(&sign, inner, true));
        }
        if self.at(ItemType::Step) || self.at(ItemType::Range) {
            let t = self.bump();
            self.expect_paren_pair()?;
            let inner = Expr::Duration(Box::new(DurationExpr {
                op: t.item.typ,
                lhs: None,
                rhs: None,
                wrapped: false,
                start_pos: t.start,
                end_pos: self.prev_end,
            }));
            if let Some(sign) = sign {
                return Some(Expr::Duration(Box::new(DurationExpr {
                    op: sign.item.typ,
                    lhs: None,
                    rhs: Some(Box::new(inner)),
                    wrapped: false,
                    start_pos: sign.start,
                    end_pos: 0,
                })));
            }
            return Some(Expr::Duration(Box::new(DurationExpr {
                op: t.item.typ,
                lhs: None,
                rhs: None,
                wrapped: false,
                start_pos: t.start,
                end_pos: self.prev_end,
            })));
        }
        if self.at(ItemType::MaxOf) || self.at(ItemType::MinOf) {
            let t = self.bump();
            if !self.at(ItemType::LeftParen) {
                self.unexpected_in_duration();
                return None;
            }
            self.bump();
            let lhs = self.parse_duration_expr_bp(0)?;
            if !self.at(ItemType::Comma) {
                self.unexpected_in_duration();
                return None;
            }
            self.bump();
            let rhs = self.parse_duration_expr_bp(0)?;
            let right = self.expect_duration_paren()?;
            let end_pos = right.end;
            let inner = Expr::Duration(Box::new(DurationExpr {
                op: t.item.typ,
                lhs: Some(Box::new(lhs)),
                rhs: Some(Box::new(rhs)),
                wrapped: false,
                start_pos: t.start,
                end_pos,
            }));
            if let Some(sign) = sign {
                return Some(Expr::Duration(Box::new(DurationExpr {
                    op: sign.item.typ,
                    lhs: None,
                    rhs: Some(Box::new(inner)),
                    wrapped: false,
                    start_pos: sign.start,
                    end_pos,
                })));
            }
            return Some(inner);
        }
        let mut nl = if self.at(ItemType::Number) || self.at(ItemType::Duration) {
            let t = self.bump();
            self.number_duration_literal(&t)
        } else {
            self.unexpected_in_duration();
            return None;
        };
        if let Some(sign) = sign {
            if sign.item.typ == ItemType::Sub {
                nl.val *= -1.0;
            }
            if duration_literal_out_of_range(nl.val) {
                self.add_reduce_errf(sign.range(), format_args!("duration out of range"));
                return Some(Expr::NumberLiteral(NumberLiteral {
                    val: 0.0,
                    duration: false,
                    pos_range: PositionRange::default(),
                }));
            }
            nl.pos_range.start = sign.start;
            return Some(Expr::NumberLiteral(nl));
        }
        if duration_literal_out_of_range(nl.val) {
            self.add_reduce_errf(nl.pos_range, format_args!("duration out of range"));
            return Some(Expr::NumberLiteral(NumberLiteral {
                val: 0.0,
                duration: false,
                pos_range: PositionRange::default(),
            }));
        }
        Some(Expr::NumberLiteral(nl))
    }

    fn parse_duration_expr_bp(&mut self, min_bp: u8) -> Option<Expr> {
        let mut lhs = self.parse_duration_prefix()?;
        loop {
            if self.at(ItemType::Eof)
                || self.at(ItemType::RightParen)
                || self.at(ItemType::Comma)
                || self.at(ItemType::RightBracket)
                || self.at(ItemType::Colon)
            {
                break;
            }
            let Some((l_bp, r_bp)) = duration_infix_bp(self.cur.item.typ) else {
                break;
            };
            if l_bp < min_bp {
                break;
            }
            let op = self.bump();
            let rhs = self.parse_duration_expr_bp(r_bp)?;
            if op.item.typ == ItemType::Div {
                if let Expr::NumberLiteral(nl) = &rhs {
                    if nl.val == 0.0 {
                        self.add_parse_errf(op.range(), format_args!("division by zero"));
                        return Some(Expr::NumberLiteral(NumberLiteral {
                            val: 0.0,
                            duration: false,
                            pos_range: PositionRange::default(),
                        }));
                    }
                }
            }
            if op.item.typ == ItemType::Mod {
                if let Expr::NumberLiteral(nl) = &rhs {
                    if nl.val == 0.0 {
                        self.add_parse_errf(op.range(), format_args!("modulo by zero"));
                        return Some(Expr::NumberLiteral(NumberLiteral {
                            val: 0.0,
                            duration: false,
                            pos_range: PositionRange::default(),
                        }));
                    }
                }
            }
            lhs = Expr::Duration(Box::new(DurationExpr {
                op: op.item.typ,
                lhs: Some(Box::new(lhs)),
                rhs: Some(Box::new(rhs)),
                wrapped: false,
                start_pos: 0,
                end_pos: 0,
            }));
        }
        Some(lhs)
    }

    fn parse_duration_prefix(&mut self) -> Option<Expr> {
        let t = self.cur.clone();
        if t.item.typ == ItemType::Add || t.item.typ == ItemType::Sub {
            self.bump();
            let expr = self.parse_duration_expr_bp(PREFIX_BP)?;
            return Some(self.apply_unary_op_to_duration_expr(&t, expr, false));
        }
        if t.item.typ == ItemType::LeftParen {
            self.bump();
            let inner = self.parse_duration_expr_bp(0)?;
            let right = self.expect_duration_paren()?;
            let end_pos = right.end;
            return Some(self.wrap_paren_duration_expr(inner, t.start, end_pos));
        }
        if t.item.typ == ItemType::Step || t.item.typ == ItemType::Range {
            if self
                .tokens
                .get(self.pos + 1)
                .is_none_or(|next| next.item.typ != ItemType::LeftParen)
            {
                self.bump();
                self.unexpected_in_duration();
                return None;
            }
            self.bump();
            self.expect_paren_pair()?;
            return Some(Expr::Duration(Box::new(DurationExpr {
                op: t.item.typ,
                lhs: None,
                rhs: None,
                wrapped: false,
                start_pos: t.start,
                end_pos: self.prev_end,
            })));
        }
        if t.item.typ == ItemType::MaxOf || t.item.typ == ItemType::MinOf {
            self.bump();
            if !self.at(ItemType::LeftParen) {
                self.unexpected_in_duration();
                return None;
            }
            self.bump();
            let lhs = self.parse_duration_expr_bp(0)?;
            if !self.at(ItemType::Comma) {
                self.unexpected_in_duration();
                return None;
            }
            self.bump();
            let rhs = self.parse_duration_expr_bp(0)?;
            let right = self.expect_duration_paren()?;
            let end_pos = right.end;
            return Some(Expr::Duration(Box::new(DurationExpr {
                op: t.item.typ,
                lhs: Some(Box::new(lhs)),
                rhs: Some(Box::new(rhs)),
                wrapped: false,
                start_pos: t.start,
                end_pos,
            })));
        }
        if t.item.typ == ItemType::Number || t.item.typ == ItemType::Duration {
            self.bump();
            let mut nl = self.number_duration_literal(&t);
            nl.duration = t.item.typ == ItemType::Duration;
            if duration_literal_out_of_range(nl.val) {
                self.add_reduce_errf(nl.pos_range, format_args!("duration out of range"));
                return Some(Expr::NumberLiteral(NumberLiteral {
                    val: 0.0,
                    duration: false,
                    pos_range: PositionRange::default(),
                }));
            }
            return Some(Expr::NumberLiteral(nl));
        }
        self.unexpected_in_duration();
        None
    }

    fn expect_paren_pair(&mut self) -> Option<()> {
        if self.eat(ItemType::LeftParen).is_none() {
            self.unexpected_in_duration();
            return None;
        }
        self.expect_duration_paren().map(|_| ())
    }

    fn expect_duration_paren(&mut self) -> Option<Token> {
        let right = self.eat(ItemType::RightParen);
        if right.is_none() {
            self.unexpected_in_duration();
        }
        right
    }

    fn wrap_paren_duration_expr(&mut self, expr: Expr, start: Pos, end: Pos) -> Expr {
        match expr {
            Expr::Duration(mut de) => {
                de.wrapped = true;
                Expr::Duration(de)
            }
            other => Expr::Duration(Box::new(DurationExpr {
                op: ItemType::Add,
                lhs: None,
                rhs: Some(Box::new(other)),
                wrapped: true,
                start_pos: start,
                end_pos: end,
            })),
        }
    }

    fn apply_unary_op_to_duration_expr(&mut self, op: &Token, expr: Expr, wrapped: bool) -> Expr {
        let expr = if wrapped {
            let pr = expr.position_range();
            self.wrap_paren_duration_expr(expr, pr.start, pr.end)
        } else {
            expr
        };
        match expr {
            Expr::Duration(mut de) => {
                if op.item.typ == ItemType::Sub {
                    return Expr::Duration(Box::new(DurationExpr {
                        op: ItemType::Sub,
                        lhs: None,
                        rhs: Some(Box::new(Expr::Duration(de))),
                        wrapped: false,
                        start_pos: op.start,
                        end_pos: 0,
                    }));
                }
                de.wrapped = de.wrapped || wrapped;
                Expr::Duration(de)
            }
            Expr::NumberLiteral(mut nl) => {
                if op.item.typ == ItemType::Sub {
                    nl.val *= -1.0;
                }
                if duration_literal_out_of_range(nl.val) {
                    self.add_parse_errf(op.range(), format_args!("duration out of range"));
                    return Expr::NumberLiteral(NumberLiteral {
                        val: 0.0,
                        duration: false,
                        pos_range: PositionRange::default(),
                    });
                }
                nl.pos_range.start = op.start;
                Expr::NumberLiteral(nl)
            }
            _ => {
                self.add_parse_errf(
                    op.range(),
                    format_args!("expected number literal or duration expression"),
                );
                Expr::NumberLiteral(NumberLiteral {
                    val: 0.0,
                    duration: false,
                    pos_range: PositionRange::default(),
                })
            }
        }
    }

    fn parse_range_or_subquery(&mut self, expr: &mut Expr) -> Option<Expr> {
        if !self.at(ItemType::LeftBracket) {
            return None;
        }
        let left = self.bump();
        if self.at(ItemType::RightBracket) {
            self.unexpected(
                "subquery or range selector",
                "number, duration, step(), or range()",
            );
            return Some(expr.clone());
        }
        if self.at(ItemType::Colon) {
            self.add_parse_err(
                PositionRange::new(left.start, self.cur.end),
                "unexpected colon before duration in duration expression",
            );
            return Some(expr.clone());
        }
        self.duration_context = RANGE_CONTEXT;
        let range_expr = match self.parse_duration_expr_bp(0) {
            Some(e) => e,
            None => return Some(expr.clone()),
        };
        self.check_positive_duration(&range_expr);
        if self.at(ItemType::RightBracket) {
            let right = self.bump();
            let mut err_msg = String::new();
            if let Expr::VectorSelector(vs) = expr {
                if vs.original_offset_ns != 0 || vs.original_offset_expr.is_some() {
                    err_msg = "no offset modifiers allowed before range".to_string();
                } else if vs.timestamp.is_some() || vs.start_or_end != ItemType::Eof {
                    err_msg = "no @ modifiers allowed before range".to_string();
                }
            } else {
                err_msg = "ranges only allowed for vector selectors".to_string();
            }
            if !err_msg.is_empty() {
                self.add_reduce_err(PositionRange::new(left.start, right.end), err_msg);
            }
            let mut range_ns = 0i64;
            if let Expr::NumberLiteral(nl) = &range_expr {
                range_ns = (nl.val * 1e9).round() as i64;
            }
            let range_expr_opt = match &range_expr {
                Expr::Duration(de) => Some(Box::new(Expr::Duration(de.clone()))),
                _ => None,
            };
            return Some(Expr::MatrixSelector(Box::new(MatrixSelector {
                vector_selector: Box::new(expr.clone()),
                range_ns,
                range_expr: range_expr_opt,
                end_pos: right.end,
            })));
        }
        if self.at(ItemType::Colon) {
            self.bump();
            let mut step_expr = None;
            if !self.at(ItemType::RightBracket) {
                self.duration_context = SUBQUERY_STEP_CONTEXT;
                match self.parse_duration_expr_bp(0) {
                    Some(e) => {
                        self.check_positive_duration(&e);
                        step_expr = Some(e);
                    }
                    None => return Some(expr.clone()),
                }
            }
            if !self.at(ItemType::RightBracket) {
                self.unexpected("subquery selector", "\"]\"");
                return Some(expr.clone());
            }
            let right = self.bump();
            let mut range_ns = 0i64;
            if let Expr::NumberLiteral(nl) = &range_expr {
                range_ns = (nl.val * 1e9).round() as i64;
            }
            let mut step_ns = 0i64;
            if let Some(Expr::NumberLiteral(nl)) = &step_expr {
                step_ns = (nl.val * 1e9).round() as i64;
            }
            if self.deep_input {
                let inner_type = self.deep_type;
                if inner_type != ValueType::Vector {
                    self.add_parse_errf(
                        PositionRange::new(self.deep_start, right.end),
                        format_args!(
                            "subquery is only allowed on instant vector, got {} instead",
                            inner_type.as_str()
                        ),
                    );
                }
                self.deep_type = ValueType::Matrix;
                return Some(Expr::Subquery(Box::new(SubqueryExpr {
                    expr: Box::new(Expr::NumberLiteral(NumberLiteral {
                        val: 0.0,
                        duration: false,
                        pos_range: PositionRange::default(),
                    })),
                    range_ns,
                    range_expr: None,
                    original_offset_ns: 0,
                    original_offset_expr: None,
                    offset_ns: 0,
                    timestamp: None,
                    start_or_end: ItemType::Eof,
                    step_ns,
                    step_expr: None,
                    end_pos: right.end,
                })));
            }
            return Some(Expr::Subquery(Box::new(SubqueryExpr {
                expr: Box::new(expr.clone()),
                range_ns,
                range_expr: match &range_expr {
                    Expr::Duration(de) => Some(Box::new(Expr::Duration(de.clone()))),
                    _ => None,
                },
                original_offset_ns: 0,
                original_offset_expr: None,
                offset_ns: 0,
                timestamp: None,
                start_or_end: ItemType::Eof,
                step_ns,
                step_expr: match &step_expr {
                    Some(Expr::Duration(de)) => Some(Box::new(Expr::Duration(de.clone()))),
                    _ => None,
                },
                end_pos: right.end,
            })));
        }
        self.unexpected("subquery or range", "\":\" or \"]\"");
        Some(expr.clone())
    }

    fn apply_offset(&mut self, expr: &mut Expr, offset_expr: Expr) {
        match offset_expr {
            Expr::NumberLiteral(nl) => {
                let ns = (nl.val * 1e9).round() as i64;
                self.add_offset(expr, ns);
            }
            Expr::Duration(de) => {
                self.add_offset_expr(expr, de);
            }
            _ => {
                self.add_parse_err(
                    expr.position_range(),
                    "expected number literal or duration expression",
                );
            }
        }
    }

    fn add_offset(&mut self, expr: &mut Expr, offset: i64) {
        let range = expr.position_range();
        match expr {
            Expr::VectorSelector(vs) => {
                if vs.original_offset_ns != 0 || vs.original_offset_expr.is_some() {
                    self.add_offset_err(range, "offset may not be set multiple times");
                    return;
                }
                vs.original_offset_ns = offset;
                vs.pos_range.end = self.last_closing;
            }
            Expr::MatrixSelector(ms) => match ms.vector_selector.as_mut() {
                Expr::VectorSelector(vs) => {
                    if vs.original_offset_ns != 0 || vs.original_offset_expr.is_some() {
                        self.add_offset_err(range, "offset may not be set multiple times");
                        return;
                    }
                    vs.original_offset_ns = offset;
                    ms.end_pos = self.last_closing;
                }
                _ => {
                    self.add_offset_err(range, "ranges only allowed for vector selectors");
                }
            },
            Expr::Subquery(sq) => {
                if sq.original_offset_ns != 0 || sq.original_offset_expr.is_some() {
                    self.add_offset_err(range, "offset may not be set multiple times");
                    return;
                }
                sq.original_offset_ns = offset;
                sq.end_pos = self.last_closing;
            }
            _ => {
                self.add_offset_err(
                    range,
                    "offset modifier must be preceded by an instant vector selector or range vector selector or a subquery",
                );
            }
        }
    }

    fn add_offset_expr(&mut self, expr: &mut Expr, offset_expr: Box<DurationExpr>) {
        let range = expr.position_range();
        match expr {
            Expr::VectorSelector(vs) => {
                if vs.original_offset_ns != 0 || vs.original_offset_expr.is_some() {
                    self.add_offset_err(range, "offset may not be set multiple times");
                    return;
                }
                vs.original_offset_expr = Some(Box::new(Expr::Duration(offset_expr)));
                vs.pos_range.end = self.last_closing;
            }
            Expr::MatrixSelector(ms) => match ms.vector_selector.as_mut() {
                Expr::VectorSelector(vs) => {
                    if vs.original_offset_ns != 0 || vs.original_offset_expr.is_some() {
                        self.add_offset_err(range, "offset may not be set multiple times");
                        return;
                    }
                    vs.original_offset_expr = Some(Box::new(Expr::Duration(offset_expr)));
                    ms.end_pos = self.last_closing;
                }
                _ => {
                    self.add_offset_err(range, "ranges only allowed for vector selectors");
                }
            },
            Expr::Subquery(sq) => {
                if sq.original_offset_ns != 0 || sq.original_offset_expr.is_some() {
                    self.add_offset_err(range, "offset may not be set multiple times");
                    return;
                }
                sq.original_offset_expr = Some(Box::new(Expr::Duration(offset_expr)));
                sq.end_pos = self.last_closing;
            }
            _ => {
                self.add_offset_err(
                    range,
                    "offset modifier must be preceded by an instant vector selector or range vector selector or a subquery",
                );
            }
        }
    }

    fn set_anchored(&mut self, expr: &mut Expr) {
        let range = expr.position_range();
        match expr {
            Expr::VectorSelector(vs) => {
                vs.anchored = true;
                if vs.smoothed {
                    self.add_reduce_err(
                        range,
                        "anchored and smoothed modifiers cannot be used together",
                    );
                }
            }
            Expr::MatrixSelector(ms) => {
                if let Expr::VectorSelector(vs) = ms.vector_selector.as_mut() {
                    vs.anchored = true;
                    if vs.smoothed {
                        self.add_reduce_err(
                            range,
                            "anchored and smoothed modifiers cannot be used together",
                        );
                    }
                }
            }
            Expr::Subquery(_) => {
                self.add_reduce_err(range, "anchored modifier is not supported for subqueries");
            }
            _ => {
                self.add_reduce_err(range, "anchored modifier not implemented");
            }
        }
    }

    fn set_smoothed(&mut self, expr: &mut Expr) {
        let range = expr.position_range();
        match expr {
            Expr::VectorSelector(vs) => {
                vs.smoothed = true;
                if vs.anchored {
                    self.add_reduce_err(
                        range,
                        "anchored and smoothed modifiers cannot be used together",
                    );
                }
            }
            Expr::MatrixSelector(ms) => {
                if let Expr::VectorSelector(vs) = ms.vector_selector.as_mut() {
                    vs.smoothed = true;
                    if vs.anchored {
                        self.add_reduce_err(
                            range,
                            "anchored and smoothed modifiers cannot be used together",
                        );
                    }
                }
            }
            Expr::Subquery(_) => {
                self.add_reduce_err(range, "smoothed modifier is not supported for subqueries");
            }
            _ => {
                self.add_reduce_err(range, "smoothed modifier not implemented");
            }
        }
    }

    fn apply_at(&mut self, expr: &mut Expr, at: AtExpr) {
        match at {
            AtExpr::Timestamp(ts) => self.set_timestamp(expr, ts),
            AtExpr::Preprocessor(op) => self.set_at_modifier_preprocessor(expr, op),
        }
    }

    fn set_timestamp(&mut self, expr: &mut Expr, ts: f64) {
        if ts.is_infinite() || ts.is_nan() || ts >= i64::MAX as f64 || ts <= i64::MIN as f64 {
            let ts_str = if ts == f64::INFINITY {
                "+Inf".to_string()
            } else if ts == f64::NEG_INFINITY {
                "-Inf".to_string()
            } else if ts.is_nan() {
                "NaN".to_string()
            } else {
                format!("{:.6}", ts)
            };
            self.add_reduce_errf(
                expr.position_range(),
                format_args!("timestamp out of bounds for @ modifier: {ts_str}"),
            );
        }
        let timestamp_ms = (ts * 1000.0).round() as i64;
        let range = expr.position_range();
        match expr {
            Expr::VectorSelector(vs) => {
                if vs.timestamp.is_some()
                    || vs.start_or_end == ItemType::Start
                    || vs.start_or_end == ItemType::End
                {
                    self.add_reduce_err(range, "@ <timestamp> may not be set multiple times");
                    return;
                }
                vs.timestamp = Some(timestamp_ms);
                vs.pos_range.end = self.last_closing;
            }
            Expr::MatrixSelector(ms) => match ms.vector_selector.as_mut() {
                Expr::VectorSelector(vs) => {
                    if vs.timestamp.is_some()
                        || vs.start_or_end == ItemType::Start
                        || vs.start_or_end == ItemType::End
                    {
                        self.add_reduce_err(range, "@ <timestamp> may not be set multiple times");
                        return;
                    }
                    vs.timestamp = Some(timestamp_ms);
                    ms.end_pos = self.last_closing;
                }
                _ => {
                    self.add_reduce_err(range, "ranges only allowed for vector selectors");
                }
            },
            Expr::Subquery(sq) => {
                if sq.timestamp.is_some()
                    || sq.start_or_end == ItemType::Start
                    || sq.start_or_end == ItemType::End
                {
                    self.add_reduce_err(range, "@ <timestamp> may not be set multiple times");
                    return;
                }
                sq.timestamp = Some(timestamp_ms);
                sq.end_pos = self.last_closing;
            }
            _ => {
                self.add_reduce_err(
                    range,
                    "@ modifier must be preceded by an instant vector selector or range vector selector or a subquery",
                );
            }
        }
    }

    fn set_at_modifier_preprocessor(&mut self, expr: &mut Expr, op: Item) {
        let range = expr.position_range();
        match expr {
            Expr::VectorSelector(vs) => {
                if vs.timestamp.is_some()
                    || vs.start_or_end == ItemType::Start
                    || vs.start_or_end == ItemType::End
                {
                    self.add_reduce_err(range, "@ <timestamp> may not be set multiple times");
                    return;
                }
                vs.start_or_end = op.typ;
                vs.pos_range.end = self.last_closing;
            }
            Expr::MatrixSelector(ms) => match ms.vector_selector.as_mut() {
                Expr::VectorSelector(vs) => {
                    if vs.timestamp.is_some()
                        || vs.start_or_end == ItemType::Start
                        || vs.start_or_end == ItemType::End
                    {
                        self.add_reduce_err(range, "@ <timestamp> may not be set multiple times");
                        return;
                    }
                    vs.start_or_end = op.typ;
                    ms.end_pos = self.last_closing;
                }
                _ => {
                    self.add_reduce_err(range, "ranges only allowed for vector selectors");
                }
            },
            Expr::Subquery(sq) => {
                if sq.timestamp.is_some()
                    || sq.start_or_end == ItemType::Start
                    || sq.start_or_end == ItemType::End
                {
                    self.add_reduce_err(range, "@ <timestamp> may not be set multiple times");
                    return;
                }
                sq.start_or_end = op.typ;
                sq.end_pos = self.last_closing;
            }
            _ => {
                self.add_reduce_err(
                    range,
                    "@ modifier must be preceded by an instant vector selector or range vector selector or a subquery",
                );
            }
        }
    }

    fn assemble_vector_selector(&mut self, vs: &mut VectorSelector) {
        vs.unquoted_utf8_names = self.options.enable_unquoted_utf8_names;
        if !vs.name.is_empty() {
            match LabelMatcher::new(MatchType::Equal, crate::labels::METRIC_NAME, &vs.name) {
                Ok(m) => vs.label_matchers.push(m),
                Err(e) => self.add_parse_err(vs.pos_range, e.to_string()),
            }
        }
    }

    fn new_label_matcher(
        &mut self,
        label: &Item,
        operator: &Item,
        value: &Item,
    ) -> Option<LabelMatcher> {
        let op = operator.typ;
        let val = self.unquote_string(&value.val, value.position_range());
        let match_type = match op {
            ItemType::Eql => MatchType::Equal,
            ItemType::Neq => MatchType::NotEqual,
            ItemType::EqlRegex => MatchType::RegexMatch,
            ItemType::NeqRegex => MatchType::RegexNotMatch,
            _ => {
                self.add_reduce_errf(operator.position_range(), format_args!("invalid operator"));
                return None;
            }
        };
        match LabelMatcher::new(match_type, label.val.clone(), val) {
            Ok(m) => Some(m),
            Err(e) => {
                let range = PositionRange::new(label.pos, value.pos + value.val.len() as Pos);
                self.add_reduce_errf(range, format_args!("{e}"));
                None
            }
        }
    }

    fn new_metric_name_matcher(&mut self, value: &Item) -> Option<LabelMatcher> {
        match LabelMatcher::new(
            MatchType::Equal,
            crate::labels::METRIC_NAME,
            value.val.clone(),
        ) {
            Ok(m) => Some(m),
            Err(e) => {
                self.add_reduce_errf(value.position_range(), format_args!("{e}"));
                None
            }
        }
    }

    fn unquote_string(&mut self, s: &str, range: PositionRange) -> String {
        match unquote_string_bytes(s) {
            Ok(raw) => String::from_utf8_lossy(&raw).into_owned(),
            Err(e) => {
                self.add_reduce_errf(
                    range,
                    format_args!("error unquoting string {}: {}", go_quote(s), e),
                );
                String::new()
            }
        }
    }

    fn unquote_string_literal(&mut self, s: &str, range: PositionRange) -> (String, Vec<u8>) {
        match unquote_string_bytes(s) {
            Ok(raw) => (String::from_utf8_lossy(&raw).into_owned(), raw),
            Err(e) => {
                self.add_reduce_errf(
                    range,
                    format_args!("error unquoting string {}: {}", go_quote(s), e),
                );
                (String::new(), Vec::new())
            }
        }
    }

    fn check_ast(&mut self, expr: &mut Expr) -> ValueType {
        let mut typ = match expr {
            Expr::NumberLiteral(_) | Expr::Duration(_) => ValueType::Scalar,
            Expr::StringLiteral(_) => ValueType::String,
            Expr::VectorSelector(_) => ValueType::Vector,
            Expr::MatrixSelector(_) | Expr::Subquery(_) => ValueType::Matrix,
            Expr::Call(c) => c.func.return_type,
            Expr::Aggregate(_) => ValueType::Vector,
            Expr::Binary(b) => {
                if b.lhs.value_type() == ValueType::Scalar
                    && b.rhs.value_type() == ValueType::Scalar
                {
                    ValueType::Scalar
                } else {
                    ValueType::Vector
                }
            }
            Expr::Paren(p) => p.expr.value_type(),
            Expr::Unary(u) => u.expr.value_type(),
            Expr::StepInvariant(s) => s.expr.value_type(),
        };
        match expr {
            Expr::Aggregate(n) => {
                if !n.op.is_aggregator() {
                    self.add_parse_errf(
                        n.pos_range,
                        format_args!(
                            "aggregation operator expected in aggregation expression but got {:?}",
                            n.op.to_string()
                        ),
                    );
                }
                if let Some(inner) = n.expr.as_mut() {
                    let t = self.check_ast(inner);
                    if t != ValueType::Vector {
                        self.add_parse_errf(
                            inner.position_range(),
                            format_args!(
                                "expected type instant vector in aggregation expression, got {}",
                                documented_type(t)
                            ),
                        );
                    }
                }
                if matches!(
                    n.op,
                    ItemType::TopK
                        | ItemType::BottomK
                        | ItemType::Quantile
                        | ItemType::LimitK
                        | ItemType::LimitRatio
                ) {
                    if let Some(param) = n.param.as_mut() {
                        let t = self.check_ast(param);
                        if t != ValueType::Scalar {
                            self.add_parse_errf(
                                param.position_range(),
                                format_args!(
                                    "expected type scalar in aggregation parameter, got {}",
                                    documented_type(t)
                                ),
                            );
                        }
                    }
                }
                if n.op == ItemType::CountValues {
                    if let Some(param) = n.param.as_mut() {
                        let t = self.check_ast(param);
                        if t != ValueType::String {
                            self.add_parse_errf(
                                param.position_range(),
                                format_args!(
                                    "expected type string in aggregation parameter, got {}",
                                    documented_type(t)
                                ),
                            );
                        }
                    }
                }
            }
            Expr::Binary(n) => {
                let lt = self.check_ast(&mut n.lhs);
                let rt = self.check_ast(&mut n.rhs);
                let op_range = binary_op_range(&self.input, &n.lhs, &n.rhs);
                if n.return_bool && !n.op.is_comparison_operator() {
                    self.add_parse_err(
                        op_range,
                        "bool modifier can only be used on comparison operators",
                    );
                }
                if n.op.is_comparison_operator()
                    && !n.return_bool
                    && n.rhs.value_type() == ValueType::Scalar
                    && n.lhs.value_type() == ValueType::Scalar
                {
                    self.add_parse_err(
                        op_range,
                        "comparisons between scalars must use BOOL modifier",
                    );
                }
                if n.op.is_set_operator() {
                    if let Some(vm) = &mut n.vector_matching {
                        if vm.card == VectorMatchCardinality::OneToOne {
                            vm.card = VectorMatchCardinality::ManyToMany;
                        }
                    }
                }
                if let Some(vm) = &n.vector_matching {
                    for l1 in &vm.matching_labels {
                        for l2 in &vm.include {
                            if l1 == l2 && vm.on {
                                self.add_parse_errf(
                                    op_range,
                                    format_args!(
                                        "label {:?} must not occur in ON and GROUP clause at once",
                                        l1
                                    ),
                                );
                            }
                        }
                    }
                }
                if !n.op.is_operator() {
                    self.add_parse_errf(
                        n.position_range(),
                        format_args!(
                            "binary expression does not support operator {:?}",
                            n.op.to_string()
                        ),
                    );
                }
                if lt != ValueType::Scalar && lt != ValueType::Vector {
                    self.add_parse_err(
                        n.lhs.position_range(),
                        "binary expression must contain only scalar and instant vector types",
                    );
                }
                if rt != ValueType::Scalar && rt != ValueType::Vector {
                    self.add_parse_err(
                        n.rhs.position_range(),
                        "binary expression must contain only scalar and instant vector types",
                    );
                }
                let mut clear_matching = false;
                if let Some(vm) = &n.vector_matching {
                    if lt != ValueType::Vector || rt != ValueType::Vector {
                        if !vm.matching_labels.is_empty() {
                            self.add_parse_err(
                                merge_ranges(&n.lhs, &n.rhs),
                                "vector matching only allowed between instant vectors",
                            );
                        }
                        if vm.fill_values.lhs.is_some() || vm.fill_values.rhs.is_some() {
                            self.add_parse_err(
                                merge_ranges(&n.lhs, &n.rhs),
                                "filling in missing series only allowed between instant vectors",
                            );
                        }
                        clear_matching = true;
                    } else if n.op.is_set_operator() {
                        if vm.card == VectorMatchCardinality::OneToMany
                            || vm.card == VectorMatchCardinality::ManyToOne
                        {
                            self.add_parse_errf(
                                merge_ranges(&n.lhs, &n.rhs),
                                format_args!(
                                    "no grouping allowed for {:?} operation",
                                    n.op.to_string()
                                ),
                            );
                        }
                        if vm.card != VectorMatchCardinality::ManyToMany {
                            self.add_parse_err(
                                merge_ranges(&n.lhs, &n.rhs),
                                "set operations must always be many-to-many",
                            );
                        }
                        if vm.fill_values.lhs.is_some() || vm.fill_values.rhs.is_some() {
                            self.add_parse_err(
                                merge_ranges(&n.lhs, &n.rhs),
                                "filling in missing series not allowed for set operators",
                            );
                        }
                    }
                }
                if clear_matching {
                    n.vector_matching = None;
                }
                if (lt == ValueType::Scalar || rt == ValueType::Scalar) && n.op.is_set_operator() {
                    self.add_parse_errf(
                        n.position_range(),
                        format_args!(
                            "set operator {:?} not allowed in binary scalar expression",
                            n.op.to_string()
                        ),
                    );
                }
            }
            Expr::Call(n) => {
                let nargs = n.func.arg_types.len();
                if n.func.variadic == 0 {
                    if nargs != n.args.0.len() {
                        self.add_parse_errf(
                            n.pos_range,
                            format_args!(
                                "expected {nargs} argument(s) in call to {:?}, got {}",
                                n.func.name,
                                n.args.0.len()
                            ),
                        );
                    }
                } else {
                    let na = nargs as i64 - 1;
                    if na > n.args.0.len() as i64 {
                        self.add_parse_errf(
                            n.pos_range,
                            format_args!(
                                "expected at least {na} argument(s) in call to {:?}, got {}",
                                n.func.name,
                                n.args.0.len()
                            ),
                        );
                    } else if n.func.variadic > 0 && na + n.func.variadic < n.args.0.len() as i64 {
                        self.add_parse_errf(
                            n.pos_range,
                            format_args!(
                                "expected at most {} argument(s) in call to {:?}, got {}",
                                na + n.func.variadic,
                                n.func.name,
                                n.args.0.len()
                            ),
                        );
                    }
                }
                if n.func.name == "info" && n.args.0.len() > 1 {
                    if n.args.0[1].value_type() != ValueType::Vector {
                        self.add_parse_errf(
                            n.pos_range,
                            format_args!(
                                "expected type instant vector in call to function {:?}, got {}",
                                n.func.name,
                                documented_type(n.args.0[1].value_type())
                            ),
                        );
                    }
                    if let Expr::VectorSelector(vs) = &n.args.0[1] {
                        if !vs.name.is_empty() {
                            self.add_parse_err(
                                n.args.0[1].position_range(),
                                "expected label selectors only, got vector selector instead",
                            );
                        } else {
                            if vs.label_matchers.is_empty() {
                                self.add_parse_err(
                                    vs.pos_range,
                                    "data label selector must contain at least one label matcher",
                                );
                            }
                        }
                    } else {
                        self.add_parse_err(
                            n.args.0[1].position_range(),
                            "expected label selectors only",
                        );
                    }
                    if let Expr::VectorSelector(vs) = &mut n.args.0[1] {
                        if vs.name.is_empty() {
                            vs.bypass_empty_matcher_check = true;
                        }
                    }
                }
                for i in 0..n.args.0.len() {
                    let mut idx = i;
                    if idx >= n.func.arg_types.len() {
                        if n.func.variadic == 0 {
                            break;
                        }
                        idx = n.func.arg_types.len().saturating_sub(1);
                    }
                    let want = n
                        .func
                        .arg_types
                        .get(idx)
                        .copied()
                        .unwrap_or(ValueType::None);
                    let got = self.check_ast(&mut n.args.0[i]);
                    if got != want {
                        self.add_parse_errf(
                            n.args.0[i].position_range(),
                            format_args!(
                                "expected type {} in call to function {:?}, got {}",
                                documented_type(want),
                                n.func.name,
                                documented_type(got)
                            ),
                        );
                    }
                }
            }
            Expr::Paren(n) => {
                self.check_ast(&mut n.expr);
            }
            Expr::Unary(n) => {
                if n.op != ItemType::Add && n.op != ItemType::Sub {
                    self.add_parse_err(
                        n.position_range(),
                        "only + and - operators allowed for unary expressions",
                    );
                }
                let t = self.check_ast(&mut n.expr);
                if t != ValueType::Scalar && t != ValueType::Vector {
                    self.add_parse_errf(
                        n.position_range(),
                        format_args!(
                            "unary expression only allowed on expressions of type scalar or instant vector, got {}",
                            quoted_type(t)
                        ),
                    );
                }
            }
            Expr::Subquery(n) => {
                let t = self.check_ast(&mut n.expr);
                if t != ValueType::Vector {
                    self.add_parse_errf(
                        n.position_range(),
                        format_args!(
                            "subquery is only allowed on instant vector, got {} instead",
                            t.as_str()
                        ),
                    );
                }
            }
            Expr::MatrixSelector(n) => {
                self.check_ast(&mut n.vector_selector);
            }
            Expr::VectorSelector(n) => {
                if !n.name.is_empty() {
                    for m in n
                        .label_matchers
                        .iter()
                        .take(n.label_matchers.len().saturating_sub(1))
                    {
                        if m.name == crate::labels::METRIC_NAME {
                            self.add_parse_errf(
                                n.pos_range,
                                format_args!(
                                    "metric name must not be set twice: {:?} or {:?}",
                                    n.name, m.value
                                ),
                            );
                        }
                    }
                } else if !n.bypass_empty_matcher_check {
                    let mut not_empty = false;
                    for lm in &n.label_matchers {
                        if !lm.matches("") {
                            not_empty = true;
                            break;
                        }
                    }
                    if !not_empty {
                        self.add_parse_err(
                            n.pos_range,
                            "vector selector must contain at least one non-empty matcher",
                        );
                    }
                }
            }
            Expr::NumberLiteral(_)
            | Expr::StringLiteral(_)
            | Expr::Duration(_)
            | Expr::StepInvariant(_) => {}
        }
        if let Expr::Call(c) = expr {
            typ = c.func.return_type;
        }
        typ
    }
}

fn binary_op_range(input: &str, lhs: &Expr, rhs: &Expr) -> PositionRange {
    let bytes = input.as_bytes();
    let mut start = lhs.position_range().end;
    while (start as usize) < bytes.len() && is_space_byte(bytes[start as usize]) {
        start += 1;
    }
    let mut end = rhs.position_range().start - 1;
    while end >= 0 && (end as usize) < bytes.len() && is_space_byte(bytes[end as usize]) {
        end -= 1;
    }
    PositionRange::new(start, end)
}

fn quoted_type(t: ValueType) -> String {
    format!("{:?}", documented_type(t))
}

fn is_space_byte(b: u8) -> bool {
    b == b' ' || b == b'\t' || b == b'\n' || b == b'\r'
}

fn is_valid_utf8_label_name(s: &str) -> bool {
    !s.is_empty()
}

/// Go's strconv `underscoreOK`: underscores must separate digits, or a base prefix and a digit.
fn underscore_ok(s: &str) -> bool {
    let lower = s.to_ascii_lowercase();
    let (digits, prefixed) = match ["0b", "0o", "0x"]
        .iter()
        .find_map(|p| lower.strip_prefix(p))
    {
        Some(rest) => (rest, true),
        None => (lower.as_str(), false),
    };
    let hex = lower.starts_with("0x");
    let mut last = if prefixed { '0' } else { '^' };
    for c in digits.chars() {
        if c.is_ascii_digit() || (hex && c.is_ascii_hexdigit()) {
            last = '0';
        } else if c == '_' {
            if last != '0' {
                return false;
            }
            last = '_';
        } else {
            if last == '_' {
                return false;
            }
            last = '!';
        }
    }
    last != '_'
}

fn parse_go_int(s: &str) -> Result<i64, String> {
    if let Some(rest) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        return i64::from_str_radix(rest, 16).map_err(|e| e.to_string());
    }
    if let Some(rest) = s.strip_prefix("0o").or_else(|| s.strip_prefix("0O")) {
        return i64::from_str_radix(rest, 8).map_err(|e| e.to_string());
    }
    if let Some(rest) = s.strip_prefix("0b").or_else(|| s.strip_prefix("0B")) {
        return i64::from_str_radix(rest, 2).map_err(|e| e.to_string());
    }
    if s.len() > 1 && s.starts_with('0') && !s.contains('.') {
        if let Ok(v) = i64::from_str_radix(&s[1..], 8) {
            return Ok(v);
        }
    }
    s.parse::<i64>().map_err(|e| e.to_string())
}

fn parse_go_float(s: &str) -> Result<f64, String> {
    let lower = s.to_ascii_lowercase();
    if lower == "inf" || lower == "+inf" {
        return Ok(f64::INFINITY);
    }
    if lower == "-inf" {
        return Ok(f64::NEG_INFINITY);
    }
    if lower == "nan" || lower == "+nan" {
        return Ok(f64::NAN);
    }
    if lower == "-nan" {
        return Ok(f64::NAN);
    }
    if lower.starts_with("0x") || lower.starts_with("-0x") || lower.starts_with("+0x") {
        let (sign, rest) = if let Some(r) = s.strip_prefix("-0x") {
            (-1.0, r)
        } else if let Some(r) = s.strip_prefix("+0x") {
            (1.0, r)
        } else {
            (1.0, &s[2..])
        };
        let mut mantissa = String::new();
        let mut exp = 0i32;
        let mut parts = rest.splitn(2, ['p', 'P']);
        let base = parts.next().unwrap_or("");
        let Some(e) = parts.next() else {
            return Err(format!(
                "strconv.ParseFloat: parsing {}: invalid syntax",
                go_quote(s)
            ));
        };
        exp += e
            .parse::<i32>()
            .map_err(|_| "invalid exponent".to_string())?;
        let mut dot_seen = false;
        let mut frac_digits = 0;
        for c in base.chars() {
            if c == '.' {
                dot_seen = true;
                continue;
            }
            mantissa.push(c);
            if dot_seen {
                frac_digits += 1;
            }
        }
        let int = i64::from_str_radix(&mantissa, 16).map_err(|_| {
            format!(
                "strconv.ParseFloat: parsing {}: invalid syntax",
                go_quote(s)
            )
        })?;
        return Ok(sign * int as f64 * 2f64.powi(exp - frac_digits * 4));
    }
    match s.parse::<f64>() {
        Ok(v)
            if v.is_infinite()
                && !s.eq_ignore_ascii_case("inf")
                && !s.eq_ignore_ascii_case("+inf")
                && !s.eq_ignore_ascii_case("-inf") =>
        {
            Err(format!(
                "strconv.ParseFloat: parsing {:?}: value out of range",
                s
            ))
        }
        Ok(v) => Ok(v),
        Err(e) => {
            let kind = if e.to_string().contains("inf")
                || e.to_string().contains("number too large")
                || s.len() > 300
            {
                "value out of range"
            } else {
                "invalid syntax"
            };
            Err(format!("strconv.ParseFloat: parsing {:?}: {}", s, kind))
        }
    }
}

fn empty_vector_selector() -> VectorSelector {
    VectorSelector {
        unquoted_utf8_names: false,
        name: String::new(),
        original_offset_ns: 0,
        original_offset_expr: None,
        offset_ns: 0,
        timestamp: None,
        skip_histogram_buckets: false,
        start_or_end: ItemType::Eof,
        label_matchers: Vec::new(),
        bypass_empty_matcher_check: false,
        anchored: false,
        smoothed: false,
        pos_range: PositionRange::default(),
    }
}

enum AtExpr {
    Timestamp(f64),
    Preprocessor(Item),
}

#[derive(Clone, Debug)]
enum HistValue {
    Int(i64),
    Float(f64),
    BucketSet(Vec<f64>),
    Hint(ItemType),
}

const RANGE_CONTEXT: (&str, &str) = (
    "subquery or range selector",
    "number, duration, step(), or range()",
);
const SUBQUERY_STEP_CONTEXT: (&str, &str) = (
    "subquery selector",
    "number, duration, step(), range(), or \"]\"",
);
const OFFSET_CONTEXT: (&str, &str) = ("offset", "number, duration, step(), or range()");

fn is_function_name_token(typ: ItemType) -> bool {
    matches!(
        typ,
        ItemType::Identifier
            | ItemType::Start
            | ItemType::End
            | ItemType::Step
            | ItemType::Range
            | ItemType::MaxOf
            | ItemType::MinOf
    )
}

/// `metric_identifier` in generated_parser.y.
fn is_metric_identifier(typ: ItemType) -> bool {
    matches!(
        typ,
        ItemType::Avg
            | ItemType::BitAnd
            | ItemType::BitOr
            | ItemType::BitXor
            | ItemType::BottomK
            | ItemType::By
            | ItemType::Count
            | ItemType::CountValues
            | ItemType::Fill
            | ItemType::FillLeft
            | ItemType::FillRight
            | ItemType::Group
            | ItemType::Identifier
            | ItemType::Land
            | ItemType::Lor
            | ItemType::Lunless
            | ItemType::Max
            | ItemType::MetricIdentifier
            | ItemType::Min
            | ItemType::Offset
            | ItemType::Quantile
            | ItemType::Stddev
            | ItemType::Stdvar
            | ItemType::Sum
            | ItemType::TopK
            | ItemType::Without
            | ItemType::Start
            | ItemType::End
            | ItemType::LimitK
            | ItemType::LimitRatio
            | ItemType::Step
            | ItemType::Range
            | ItemType::Anchored
            | ItemType::Smoothed
            | ItemType::MaxOf
            | ItemType::MinOf
    )
}

fn starts_expr(typ: ItemType) -> bool {
    is_metric_identifier(typ)
        || is_function_name_token(typ)
        || matches!(
            typ,
            ItemType::LeftParen
                | ItemType::LeftBrace
                | ItemType::Add
                | ItemType::Sub
                | ItemType::Number
                | ItemType::Duration
                | ItemType::String
        )
}

// unary_op expr %prec MUL: the unary operator binds like MUL, so the operand
// consumes only operators of strictly higher precedence (^ and above).
const PREFIX_BP: u8 = 10;

fn infix_binding_power(typ: ItemType) -> Option<(u8, u8)> {
    let bp = match typ {
        ItemType::Lor => (1, 2),
        ItemType::Land | ItemType::Lunless => (3, 4),
        ItemType::Eqlc
        | ItemType::Gte
        | ItemType::Gtr
        | ItemType::Lss
        | ItemType::Lte
        | ItemType::Neq
        | ItemType::TrimUpper
        | ItemType::TrimLower => (5, 6),
        ItemType::Add | ItemType::Sub => (7, 8),
        ItemType::Mul
        | ItemType::Div
        | ItemType::Mod
        | ItemType::Atan2
        | ItemType::BitAnd
        | ItemType::BitOr
        | ItemType::BitXor => (9, 10),
        ItemType::Pow => (12, 11),
        _ => return None,
    };
    Some(bp)
}

fn duration_infix_bp(typ: ItemType) -> Option<(u8, u8)> {
    match typ {
        ItemType::Add | ItemType::Sub => Some((7, 8)),
        ItemType::Mul | ItemType::Div | ItemType::Mod => Some((9, 10)),
        ItemType::Pow => Some((12, 11)),
        _ => None,
    }
}

/// ParseMetric parses a metric selector into a label set.
pub fn parse_metric(input: &str) -> (Option<Labels>, Result<(), ParseFailure>) {
    PromQLParser::new(Options::default()).parse_metric(input)
}

/// ParseMetricSelector parses a metric selector into label matchers.
pub fn parse_metric_selector(input: &str) -> (Option<Vec<LabelMatcher>>, Result<(), ParseFailure>) {
    PromQLParser::new(Options::default()).parse_metric_selector(input)
}

/// ParseExpr parses the input into an expression AST.
pub fn parse_expr(input: &str) -> (Option<Expr>, Result<(), ParseFailure>) {
    PromQLParser::new(Options::default()).parse_expr(input)
}

/// Test-only public wrapper for duration parsing.
pub fn parse_duration_public(s: &str) -> Result<i64, String> {
    parse_duration(s)
}

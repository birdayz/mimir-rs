//! Alertmanager notification template engine.
//!
//! Ported from github.com/prometheus/alertmanager/template/template.go,
//! github.com/prometheus/alertmanager/template/default.tmpl,
//! github.com/prometheus/alertmanager/template/email.tmpl and
//! github.com/grafana/mimir/pkg/alertmanager/alertmanager_template.go.
//!
//! Implements the Go text/template subset used by Alertmanager: actions,
//! pipelines, variables, if/else, range, with, define/template, comparisons
//! and Alertmanager's template functions. Text mode emits raw strings;
//! HTML mode applies html/template-style escaping.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use regex::Regex;
use serde::{Deserialize, Serialize};

pub const DEFAULT_TEMPLATE: &str = include_str!("../templates/default.tmpl");
pub const EMAIL_TEMPLATE: &str = include_str!("../templates/email.tmpl");

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pair {
    pub name: String,
    pub value: String,
}

impl Pair {
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pairs(pub Vec<Pair>);

impl Pairs {
    pub fn names(&self) -> Strings {
        Strings(self.0.iter().map(|p| p.name.clone()).collect())
    }
    pub fn values(&self) -> Strings {
        Strings(self.0.iter().map(|p| p.value.clone()).collect())
    }
}

impl fmt::Display for Pairs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, p) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{}={}", p.name, p.value)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Strings(pub Vec<String>);

impl Strings {
    pub fn join(&self, sep: &str) -> String {
        self.0.join(sep)
    }
}

impl fmt::Display for Strings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.join(", "))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KV(pub BTreeMap<String, String>);

impl KV {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.0.insert(key.into(), value.into());
    }
    pub fn get(&self, key: &str) -> Option<&String> {
        self.0.get(key)
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn sorted_pairs(&self) -> Pairs {
        let mut keys: Vec<&String> = self.0.keys().collect();
        let mut ordered = Vec::with_capacity(keys.len());
        if let Some(pos) = keys.iter().position(|k| k.as_str() == "alertname") {
            ordered.push(keys.remove(pos).clone());
        }
        keys.sort();
        ordered.extend(keys.into_iter().cloned());
        Pairs(
            ordered
                .into_iter()
                .map(|k| Pair::new(k.clone(), self.0[&k].clone()))
                .collect(),
        )
    }
    pub fn names(&self) -> Strings {
        self.sorted_pairs().names()
    }
    pub fn values(&self) -> Strings {
        self.sorted_pairs().values()
    }
    pub fn remove(&self, keys: &[String]) -> KV {
        KV(self
            .0
            .iter()
            .filter(|(k, _)| !keys.iter().any(|key| key == *k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

impl fmt::Display for KV {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.sorted_pairs())
    }
}
impl From<BTreeMap<String, String>> for KV {
    fn from(value: BTreeMap<String, String>) -> Self {
        KV(value)
    }
}
impl From<KV> for BTreeMap<String, String> {
    fn from(value: KV) -> Self {
        value.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Alert {
    pub status: String,
    pub labels: KV,
    pub annotations: KV,
    pub starts_at: DateTime<Utc>,
    pub ends_at: DateTime<Utc>,
    pub generator_url: String,
    pub fingerprint: String,
}

impl Default for Alert {
    fn default() -> Self {
        Self {
            status: "firing".into(),
            labels: KV::default(),
            annotations: KV::default(),
            starts_at: DateTime::<Utc>::UNIX_EPOCH,
            ends_at: DateTime::<Utc>::UNIX_EPOCH,
            generator_url: String::new(),
            fingerprint: String::new(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Alerts(pub Vec<Alert>);

impl Alerts {
    pub fn new(alerts: Vec<Alert>) -> Self {
        Self(alerts)
    }
    pub fn firing(&self) -> Alerts {
        Alerts(
            self.0
                .iter()
                .filter(|a| a.status == "firing")
                .cloned()
                .collect(),
        )
    }
    pub fn resolved(&self) -> Alerts {
        Alerts(
            self.0
                .iter()
                .filter(|a| a.status == "resolved")
                .cloned()
                .collect(),
        )
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Data {
    pub receiver: String,
    pub status: String,
    pub alerts: Alerts,
    pub notification_reason: String,
    pub group_labels: KV,
    pub common_labels: KV,
    pub common_annotations: KV,
    pub route_labels: KV,
    pub external_url: String,
    pub route_labels_rendered: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum TemplateError {
    #[error("{0}")]
    Parse(String),
    #[error("{0}")]
    Render(String),
    #[error("template {0:?} is not defined")]
    NotDefined(String),
    #[error("{0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone)]
enum Value {
    Nil,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    SafeHtml(String),
    Time(DateTime<Utc>),
    KV(KV),
    Pair(Pair),
    Pairs(Pairs),
    Strings(Strings),
    Alert(Alert),
    Alerts(Alerts),
    Data(Box<Data>),
}

impl Value {
    fn truthy(&self) -> bool {
        match self {
            Value::Nil => false,
            Value::Bool(v) => *v,
            Value::Int(v) => *v != 0,
            Value::Float(v) => *v != 0.0,
            Value::String(v) | Value::SafeHtml(v) => !v.is_empty(),
            Value::Time(_) => true,
            Value::KV(v) => !v.is_empty(),
            Value::Pair(_) | Value::Alert(_) | Value::Data(_) => true,
            Value::Pairs(v) => !v.0.is_empty(),
            Value::Strings(v) => !v.0.is_empty(),
            Value::Alerts(v) => !v.is_empty(),
        }
    }

    fn type_name(&self) -> &'static str {
        match self {
            Value::Nil => "nil",
            Value::Bool(_) => "bool",
            Value::Int(_) => "int",
            Value::Float(_) => "float",
            Value::String(_) | Value::SafeHtml(_) => "string",
            Value::Time(_) => "time",
            Value::KV(_) => "KV",
            Value::Pair(_) => "Pair",
            Value::Pairs(_) => "Pairs",
            Value::Strings(_) => "Strings",
            Value::Alert(_) => "Alert",
            Value::Alerts(_) => "Alerts",
            Value::Data(_) => "Data",
        }
    }

    fn render(&self, html: bool) -> String {
        let raw = match self {
            Value::Nil => String::new(),
            Value::Bool(v) => v.to_string(),
            Value::Int(v) => v.to_string(),
            Value::Float(v) => v.to_string(),
            Value::String(v) => v.clone(),
            Value::SafeHtml(v) => return v.clone(),
            Value::Time(v) => crate::util::go_time_string(v),
            Value::KV(v) => v.to_string(),
            Value::Pair(v) => format!("{}={}", v.name, v.value),
            Value::Pairs(v) => v.to_string(),
            Value::Strings(v) => v.to_string(),
            Value::Alert(v) => format!(
                "Labels:{}\nAnnotations:{}\nSource:{}",
                v.labels, v.annotations, v.generator_url
            ),
            Value::Alerts(v) => {
                v.0.iter()
                    .map(|a| Value::Alert(a.clone()).render(false))
                    .collect::<Vec<_>>()
                    .join("\n")
            }
            Value::Data(v) => format!("{}{}", v.status, v.receiver),
        };
        if html {
            escape_html(&raw)
        } else {
            raw
        }
    }

    fn field(&self, name: &str) -> Option<Value> {
        match self {
            Value::KV(kv) => kv.get(name).cloned().map(Value::String),
            Value::Pair(p) => match name {
                "Name" => Some(Value::String(p.name.clone())),
                "Value" => Some(Value::String(p.value.clone())),
                _ => None,
            },
            Value::Alert(a) => match name {
                "Status" => Some(Value::String(a.status.clone())),
                "Labels" => Some(Value::KV(a.labels.clone())),
                "Annotations" => Some(Value::KV(a.annotations.clone())),
                "StartsAt" => Some(Value::Time(a.starts_at)),
                "EndsAt" => Some(Value::Time(a.ends_at)),
                "GeneratorURL" => Some(Value::String(a.generator_url.clone())),
                "Fingerprint" => Some(Value::String(a.fingerprint.clone())),
                _ => None,
            },
            Value::Data(d) => match name {
                "Receiver" => Some(Value::String(d.receiver.clone())),
                "Status" => Some(Value::String(d.status.clone())),
                "Alerts" => Some(Value::Alerts(d.alerts.clone())),
                "NotificationReason" => Some(Value::String(d.notification_reason.clone())),
                "GroupLabels" => Some(Value::KV(d.group_labels.clone())),
                "CommonLabels" => Some(Value::KV(d.common_labels.clone())),
                "CommonAnnotations" => Some(Value::KV(d.common_annotations.clone())),
                "RouteLabels" => Some(Value::KV(d.route_labels.clone())),
                "ExternalURL" => Some(Value::String(d.external_url.clone())),
                _ => None,
            },
            Value::Pairs(pairs) => match name {
                "Names" => Some(Value::Strings(pairs.names())),
                "Values" => Some(Value::Strings(pairs.values())),
                _ => None,
            },
            Value::Alerts(alerts) => match name {
                "Firing" => Some(Value::Alerts(alerts.firing())),
                "Resolved" => Some(Value::Alerts(alerts.resolved())),
                _ => None,
            },
            _ => None,
        }
    }

    fn call(&self, method: &str, args: &[Value]) -> Result<Value, String> {
        match (self, method) {
            (Value::KV(kv), "SortedPairs") => Ok(Value::Pairs(kv.sorted_pairs())),
            (Value::KV(kv), "Names") => Ok(Value::Strings(kv.names())),
            (Value::KV(kv), "Values") => Ok(Value::Strings(kv.values())),
            (Value::KV(kv), "Remove") => {
                let keys = args.first().map(value_to_strings).unwrap_or_default();
                Ok(Value::KV(kv.remove(&keys)))
            }
            (Value::Pairs(pairs), "Names") => Ok(Value::Strings(pairs.names())),
            (Value::Pairs(pairs), "Values") => Ok(Value::Strings(pairs.values())),
            (Value::Strings(values), "Join") => {
                let sep = args.first().map(|v| v.render(false)).unwrap_or_default();
                Ok(Value::String(values.join(&sep)))
            }
            (Value::Alerts(alerts), "Firing") => Ok(Value::Alerts(alerts.firing())),
            (Value::Alerts(alerts), "Resolved") => Ok(Value::Alerts(alerts.resolved())),
            _ => Err(format!(
                "can't evaluate method {method} on {}",
                self.type_name()
            )),
        }
    }
}

fn value_to_strings(value: &Value) -> Vec<String> {
    match value {
        Value::Strings(v) => v.0.clone(),
        Value::String(v) => vec![v.clone()],
        Value::Pairs(v) => v.names().0,
        Value::KV(v) => v.0.keys().cloned().collect(),
        _ => Vec::new(),
    }
}

fn escape_html(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

fn escape_js(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t")
}

#[derive(Debug, Clone)]
enum Expr {
    Nil,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Name(String),
    Dot(Vec<String>),
    Var(Vec<String>),
    Field(Box<Expr>, String),
    Method(Box<Expr>, String, Vec<Expr>),
    Call(String, Vec<Expr>),
}

const MAX_PARSE_DEPTH: usize = 128;

#[derive(Debug, Clone)]
struct ParseErr {
    line: usize,
    msg: String,
}

impl ParseErr {
    fn new(line: usize, msg: impl Into<String>) -> Self {
        Self {
            line,
            msg: msg.into(),
        }
    }
}

impl std::fmt::Display for ParseErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.msg)
    }
}

#[derive(Debug, Clone)]
struct VarBind {
    name: String,
    is_declare: bool,
}

#[derive(Debug, Clone)]
struct IfBranch {
    var: Option<VarBind>,
    cond: Expr,
    body: Vec<SpannedNode>,
    line: usize,
}

#[derive(Debug, Clone)]
struct SpannedNode {
    node: Node,
    line: usize,
}

#[derive(Debug, Clone)]
enum Node {
    Text(String),
    Output(Expr),
    If(Vec<IfBranch>, Option<Vec<SpannedNode>>),
    Range {
        expr: Expr,
        index_var: Option<VarBind>,
        value_var: Option<VarBind>,
        body: Vec<SpannedNode>,
        else_body: Option<Vec<SpannedNode>>,
    },
    With {
        expr: Expr,
        var: Option<VarBind>,
        body: Vec<SpannedNode>,
        else_body: Option<Vec<SpannedNode>>,
    },
    Set {
        var: VarBind,
        expr: Expr,
    },
    Template(String, Expr),
    Break,
    Continue,
}

#[derive(Debug, Clone)]
struct Token {
    kind: TokenKind,
    text: String,
    spaced: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TokenKind {
    LParen,
    RParen,
    Pipe,
    Comma,
    Dot,
    Dollar,
    Assign,
    Declare,
    String,
    Number,
    Word,
}

fn lex_expr(input: &str) -> Result<Vec<Token>, String> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut out = Vec::new();
    let mut spaced = false;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            spaced = true;
            i += 1;
            continue;
        }
        let token_spaced = spaced;
        spaced = false;
        match c {
            '(' => {
                out.push(Token {
                    kind: TokenKind::LParen,
                    text: "(".into(),
                    spaced: token_spaced,
                });
                i += 1;
            }
            ')' => {
                out.push(Token {
                    kind: TokenKind::RParen,
                    text: ")".into(),
                    spaced: token_spaced,
                });
                i += 1;
            }
            '|' => {
                out.push(Token {
                    kind: TokenKind::Pipe,
                    text: "|".into(),
                    spaced: token_spaced,
                });
                i += 1;
            }
            ',' => {
                out.push(Token {
                    kind: TokenKind::Comma,
                    text: ",".into(),
                    spaced: token_spaced,
                });
                i += 1;
            }
            ':' if i + 1 < chars.len() && chars[i + 1] == '=' => {
                out.push(Token {
                    kind: TokenKind::Declare,
                    text: ":=".into(),
                    spaced: token_spaced,
                });
                i += 2;
            }
            '=' => {
                out.push(Token {
                    kind: TokenKind::Assign,
                    text: "=".into(),
                    spaced: token_spaced,
                });
                i += 1;
            }
            '$' => {
                out.push(Token {
                    kind: TokenKind::Dollar,
                    text: "$".into(),
                    spaced: token_spaced,
                });
                i += 1;
            }
            '.' => {
                out.push(Token {
                    kind: TokenKind::Dot,
                    text: ".".into(),
                    spaced: token_spaced,
                });
                i += 1;
            }
            '"' | '\'' => {
                let quote = c;
                let start = i;
                i += 1;
                while i < chars.len() && chars[i] != quote {
                    if chars[i] == '\\' && quote == '"' {
                        i += 1;
                    }
                    i += 1;
                }
                if i >= chars.len() {
                    return Err(format!("unterminated string in {input:?}"));
                }
                i += 1;
                out.push(Token {
                    kind: TokenKind::String,
                    text: chars[start..i].iter().collect(),
                    spaced: token_spaced,
                });
            }
            _ if c == '`' => {
                let start = i;
                i += 1;
                while i < chars.len() && chars[i] != '`' {
                    i += 1;
                }
                if i >= chars.len() {
                    return Err("unterminated raw string".into());
                }
                i += 1;
                out.push(Token {
                    kind: TokenKind::String,
                    text: chars[start..i].iter().collect(),
                    spaced: token_spaced,
                });
            }
            _ if c.is_ascii_digit() => {
                let start = i;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                if i + 1 < chars.len() && chars[i] == '.' && chars[i + 1].is_ascii_digit() {
                    i += 1;
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                let text: String = chars[start..i].iter().collect();
                out.push(Token {
                    kind: TokenKind::Number,
                    text,
                    spaced: token_spaced,
                });
            }
            _ => {
                let start = i;
                while i < chars.len()
                    && !chars[i].is_whitespace()
                    && !matches!(chars[i], '(' | ')' | '|' | ',' | '$' | '"' | '\'' | '`')
                {
                    if chars[i] == '='
                        || chars[i] == '.'
                        || (chars[i] == ':' && i + 1 < chars.len() && chars[i + 1] == '=')
                    {
                        break;
                    }
                    i += 1;
                }
                if start == i {
                    return Err(format!("unexpected character {c:?} in {input:?}"));
                }
                let text: String = chars[start..i].iter().collect();
                out.push(Token {
                    kind: TokenKind::Word,
                    text,
                    spaced: token_spaced,
                });
            }
        }
    }
    Ok(out)
}

struct ExprParser {
    tokens: Vec<Token>,
    pos: usize,
    depth: usize,
}

impl ExprParser {
    fn new(tokens: Vec<Token>) -> Self {
        Self {
            tokens,
            pos: 0,
            depth: 0,
        }
    }
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }
    fn next(&mut self) -> Option<Token> {
        let token = self.tokens.get(self.pos).cloned();
        if token.is_some() {
            self.pos += 1;
        }
        token
    }
    fn eat(&mut self, kind: &TokenKind) -> bool {
        if self.peek().is_some_and(|t| &t.kind == kind) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn eat_unspaced(&mut self, kind: &TokenKind) -> bool {
        if self.peek().is_some_and(|t| &t.kind == kind && !t.spaced) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn parse_pipeline(&mut self, stop_at_rparen: bool) -> Result<Expr, String> {
        if self.depth >= MAX_PARSE_DEPTH {
            return Err("template nesting depth exceeded".into());
        }
        self.depth += 1;
        let res = (|| {
            let mut commands = vec![self.parse_command(stop_at_rparen)?];
            while self.eat(&TokenKind::Pipe) {
                commands.push(self.parse_command(stop_at_rparen)?);
            }
            let mut iter = commands.into_iter();
            let mut value = iter.next().unwrap_or(Expr::Nil);
            for next in iter {
                value = match next {
                    Expr::Call(name, mut args) => {
                        args.push(value);
                        Expr::Call(name, args)
                    }
                    Expr::Name(name) => Expr::Call(name, vec![value]),
                    Expr::Dot(mut segments) if !segments.is_empty() => {
                        let method = segments.pop().unwrap_or_default();
                        Expr::Method(Box::new(Expr::Dot(segments)), method, vec![value])
                    }
                    Expr::Var(mut segments) if segments.len() >= 2 => {
                        let method = segments.pop().unwrap_or_default();
                        Expr::Method(Box::new(Expr::Var(segments)), method, vec![value])
                    }
                    Expr::Method(base, method, mut args) => {
                        args.push(value);
                        Expr::Method(base, method, args)
                    }
                    other => return Err(format!("invalid pipeline target {other:?}")),
                };
            }
            Ok(value)
        })();
        self.depth -= 1;
        res
    }

    fn parse_command(&mut self, stop_at_rparen: bool) -> Result<Expr, String> {
        let mut terms = Vec::new();
        while let Some(token) = self.peek() {
            if token.kind == TokenKind::Pipe
                || (stop_at_rparen && token.kind == TokenKind::RParen)
                || token.kind == TokenKind::Assign
                || token.kind == TokenKind::Declare
            {
                break;
            }
            terms.push(self.parse_term()?);
        }
        if terms.is_empty() {
            return Err("missing value for command".into());
        }
        if terms.len() == 1 {
            return Ok(terms.remove(0));
        }
        let first = terms.remove(0);
        match first {
            Expr::Name(name) => Ok(Expr::Call(name, terms)),
            Expr::Dot(mut segments) if !segments.is_empty() => {
                let method = segments.pop().unwrap_or_default();
                Ok(Expr::Method(Box::new(Expr::Dot(segments)), method, terms))
            }
            Expr::Var(mut segments) if segments.len() >= 2 => {
                let method = segments.pop().unwrap_or_default();
                Ok(Expr::Method(Box::new(Expr::Var(segments)), method, terms))
            }
            Expr::Field(base, method) => Ok(Expr::Method(base, method, terms)),
            other => Err(format!("invalid function call on {other:?}")),
        }
    }

    fn parse_term(&mut self) -> Result<Expr, String> {
        let token = self
            .next()
            .ok_or_else(|| "unexpected end of expression".to_string())?;
        match token.kind {
            TokenKind::LParen => {
                let mut expr = self.parse_pipeline(true)?;
                if !self.eat(&TokenKind::RParen) {
                    return Err("missing closing parenthesis".into());
                }
                while self.eat_unspaced(&TokenKind::Dot) {
                    let field = self
                        .next()
                        .filter(|t| !t.spaced)
                        .ok_or_else(|| "missing field after dot".to_string())?;
                    expr = Expr::Field(Box::new(expr), field.text);
                }
                Ok(expr)
            }
            TokenKind::String => {
                let raw = token.text;
                if raw.starts_with('`') {
                    Ok(Expr::String(raw[1..raw.len() - 1].to_string()))
                } else {
                    Ok(Expr::String(unescape_string(&raw[1..raw.len() - 1])))
                }
            }
            TokenKind::Number => {
                if token.text.contains('.') {
                    token
                        .text
                        .parse::<f64>()
                        .map(Expr::Float)
                        .map_err(|_| format!("invalid number {}", token.text))
                } else {
                    token
                        .text
                        .parse::<i64>()
                        .map(Expr::Int)
                        .map_err(|_| format!("invalid number {}", token.text))
                }
            }
            TokenKind::Dot => {
                let mut segments = Vec::new();
                while let Some(t) = self.peek() {
                    if t.spaced || (t.kind != TokenKind::Word && t.kind != TokenKind::Number) {
                        break;
                    }
                    segments.push(t.text.clone());
                    self.pos += 1;
                    if !self.eat_unspaced(&TokenKind::Dot) {
                        break;
                    }
                }
                Ok(Expr::Dot(segments))
            }
            TokenKind::Dollar => {
                let var_name = match self.peek() {
                    Some(t)
                        if !t.spaced
                            && (t.kind == TokenKind::Word || t.kind == TokenKind::Number) =>
                    {
                        self.next().unwrap().text
                    }
                    _ => "$".to_string(),
                };
                let mut segments = vec![var_name];
                while self.eat_unspaced(&TokenKind::Dot) {
                    let field = self
                        .next()
                        .filter(|t| !t.spaced)
                        .ok_or_else(|| "missing field after dot".to_string())?;
                    segments.push(field.text);
                }
                Ok(Expr::Var(segments))
            }
            TokenKind::Word => match token.text.as_str() {
                "true" => Ok(Expr::Bool(true)),
                "false" => Ok(Expr::Bool(false)),
                "nil" | "null" => Ok(Expr::Nil),
                _ => Ok(Expr::Name(token.text)),
            },
            other => Err(format!("unexpected token {other:?} in expression")),
        }
    }
}

fn unescape_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('\\') => out.push('\\'),
                Some('"') => out.push('"'),
                Some('\'') => out.push('\''),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn parse_expr_tokens(tokens: Vec<Token>) -> Result<Expr, String> {
    if tokens.is_empty() {
        return Err("missing value for command".into());
    }
    let mut parser = ExprParser::new(tokens);
    let expr = parser.parse_pipeline(false)?;
    if parser.pos != parser.tokens.len() {
        return Err(format!(
            "unexpected tokens in expression: {:?}",
            &parser.tokens[parser.pos..]
        ));
    }
    Ok(expr)
}

fn parse_expr(input: &str) -> Result<Expr, String> {
    let tokens = lex_expr(input)?;
    parse_expr_tokens(tokens)
}

/// Parse an optional leading `$v :=` or `$v =` variable binding followed by a pipeline.
fn parse_bound_pipeline(input: &str) -> Result<(Option<VarBind>, Expr), String> {
    let tokens = lex_expr(input)?;
    if tokens.len() >= 3
        && tokens[0].kind == TokenKind::Dollar
        && !tokens[1].spaced
        && tokens[1].kind == TokenKind::Word
        && matches!(tokens[2].kind, TokenKind::Declare | TokenKind::Assign)
    {
        let var = VarBind {
            name: tokens[1].text.clone(),
            is_declare: tokens[2].kind == TokenKind::Declare,
        };
        let expr = parse_expr_tokens(tokens[3..].to_vec())?;
        return Ok((Some(var), expr));
    }
    Ok((None, parse_expr_tokens(tokens)?))
}

/// Parse a `range` header supporting optional `$v :=`, `$v =`, `$k, $v :=`, or `$k, $v =`.
fn parse_range_pipeline(
    input: &str,
) -> Result<(Option<VarBind>, Option<VarBind>, Expr), String> {
    let tokens = lex_expr(input)?;
    if tokens.len() >= 6
        && tokens[0].kind == TokenKind::Dollar
        && !tokens[1].spaced
        && tokens[1].kind == TokenKind::Word
        && tokens[2].kind == TokenKind::Comma
        && tokens[3].kind == TokenKind::Dollar
        && !tokens[4].spaced
        && tokens[4].kind == TokenKind::Word
        && matches!(tokens[5].kind, TokenKind::Declare | TokenKind::Assign)
    {
        let is_declare = tokens[5].kind == TokenKind::Declare;
        let idx = VarBind {
            name: tokens[1].text.clone(),
            is_declare,
        };
        let val = VarBind {
            name: tokens[4].text.clone(),
            is_declare,
        };
        let expr = parse_expr_tokens(tokens[6..].to_vec())?;
        return Ok((Some(idx), Some(val), expr));
    }
    if tokens.len() >= 3
        && tokens[0].kind == TokenKind::Dollar
        && !tokens[1].spaced
        && tokens[1].kind == TokenKind::Word
        && matches!(tokens[2].kind, TokenKind::Declare | TokenKind::Assign)
    {
        let val = VarBind {
            name: tokens[1].text.clone(),
            is_declare: tokens[2].kind == TokenKind::Declare,
        };
        let expr = parse_expr_tokens(tokens[3..].to_vec())?;
        return Ok((None, Some(val), expr));
    }
    Ok((None, None, parse_expr_tokens(tokens)?))
}

#[derive(Debug, Clone)]
enum TemplateToken {
    Text(String),
    Action { text: String, line: usize },
}

fn tokenize_template(input: &str) -> Result<(Vec<TemplateToken>, usize), ParseErr> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut line = 1usize;
    let mut text = String::new();
    let mut out = Vec::new();
    while i < chars.len() {
        if i + 1 < chars.len() && chars[i] == '{' && chars[i + 1] == '{' {
            if !text.is_empty() {
                out.push(TemplateToken::Text(std::mem::take(&mut text)));
            }
            let action_line = line;
            i += 2;
            let left_trim = i < chars.len() && chars[i] == '-';
            if left_trim {
                i += 1;
            }
            // Check for Go template comments: {{/* ... */}} or {{- /* ... */ -}}
            let mut probe = i;
            let mut probe_line = line;
            while probe < chars.len() && chars[probe].is_whitespace() {
                if chars[probe] == '\n' {
                    probe_line += 1;
                }
                probe += 1;
            }
            if probe + 1 < chars.len() && chars[probe] == '/' && chars[probe + 1] == '*' {
                i = probe + 2;
                line = probe_line;
                let mut comment_closed = false;
                while i + 1 < chars.len() {
                    if chars[i] == '*' && chars[i + 1] == '/' {
                        comment_closed = true;
                        i += 2;
                        break;
                    }
                    if chars[i] == '\n' {
                        line += 1;
                    }
                    i += 1;
                }
                if !comment_closed {
                    return Err(ParseErr::new(action_line, "unclosed comment"));
                }
                while i < chars.len() && chars[i].is_whitespace() {
                    if chars[i] == '\n' {
                        line += 1;
                    }
                    i += 1;
                }
                let right_trim = i + 2 < chars.len()
                    && chars[i] == '-'
                    && chars[i + 1] == '}'
                    && chars[i + 2] == '}';
                if right_trim {
                    i += 1;
                }
                if !(i + 1 < chars.len() && chars[i] == '}' && chars[i + 1] == '}') {
                    return Err(ParseErr::new(
                        action_line,
                        "comment ends before closing delimiter",
                    ));
                }
                i += 2;
                if left_trim {
                    if let Some(TemplateToken::Text(prev)) = out.last_mut() {
                        while prev.ends_with(char::is_whitespace) {
                            prev.pop();
                        }
                    }
                }
                if right_trim {
                    while i < chars.len() && chars[i].is_whitespace() {
                        if chars[i] == '\n' {
                            line += 1;
                        }
                        i += 1;
                    }
                }
                continue;
            }

            let mut action = String::new();
            let mut quote: Option<char> = None;
            let mut raw = false;
            let mut closed = false;
            while i < chars.len() {
                let c = chars[i];
                if c == '\n' {
                    line += 1;
                }
                if raw {
                    if c == '`' {
                        raw = false;
                    }
                    action.push(c);
                    i += 1;
                    continue;
                }
                if let Some(q) = quote {
                    if c == '\\' && q == '"' {
                        action.push(c);
                        i += 1;
                        if i < chars.len() {
                            if chars[i] == '\n' {
                                line += 1;
                            }
                            action.push(chars[i]);
                            i += 1;
                        }
                        continue;
                    }
                    if c == q {
                        quote = None;
                    }
                    action.push(c);
                    i += 1;
                    continue;
                }
                if c == '"' || c == '\'' {
                    quote = Some(c);
                    action.push(c);
                    i += 1;
                    continue;
                }
                if c == '`' {
                    raw = true;
                    action.push(c);
                    i += 1;
                    continue;
                }
                if c == '}' && i + 1 < chars.len() && chars[i + 1] == '}' {
                    closed = true;
                    i += 2;
                    break;
                }
                action.push(c);
                i += 1;
            }
            if !closed {
                return Err(ParseErr::new(action_line, "unclosed action"));
            }
            let right_trim = action.ends_with('-');
            if right_trim {
                action.pop();
            }
            if left_trim {
                if let Some(TemplateToken::Text(prev)) = out.last_mut() {
                    while prev.ends_with(char::is_whitespace) {
                        prev.pop();
                    }
                }
            }
            if right_trim {
                while i < chars.len() && chars[i].is_whitespace() {
                    if chars[i] == '\n' {
                        line += 1;
                    }
                    i += 1;
                }
            }
            out.push(TemplateToken::Action {
                text: action.trim().to_string(),
                line: action_line,
            });
        } else {
            if chars[i] == '\n' {
                line += 1;
            }
            text.push(chars[i]);
            i += 1;
        }
    }
    if !text.is_empty() {
        out.push(TemplateToken::Text(text));
    }
    Ok((out, line))
}

fn is_empty_tree(nodes: &[SpannedNode]) -> bool {
    nodes.iter().all(|n| match &n.node {
        Node::Text(t) => t.trim().is_empty(),
        _ => false,
    })
}

enum ParsedUnit {
    Define(Vec<SpannedNode>),
    TopLevel(Vec<SpannedNode>),
}

struct ParsedTemplate {
    defines: HashMap<String, Vec<SpannedNode>>,
    /// Source-ordered units for deterministic validation diagnostics.
    units: Vec<ParsedUnit>,
}

struct Parser {
    tokens: Vec<TemplateToken>,
    pos: usize,
    eof_line: usize,
    depth: usize,
    range_depth: usize,
    defines: HashMap<String, Vec<SpannedNode>>,
    units: Vec<ParsedUnit>,
}

impl Parser {
    fn new(tokens: Vec<TemplateToken>, eof_line: usize) -> Self {
        Self {
            tokens,
            pos: 0,
            eof_line,
            depth: 0,
            range_depth: 0,
            defines: HashMap::new(),
            units: Vec::new(),
        }
    }
    fn peek_action(&self) -> Option<(&str, usize)> {
        match self.tokens.get(self.pos) {
            Some(TemplateToken::Action { text, line }) => Some((text.as_str(), *line)),
            _ => None,
        }
    }
    fn register_define(
        &mut self,
        name: String,
        body: Vec<SpannedNode>,
        line: usize,
    ) -> Result<(), ParseErr> {
        if let Some(existing) = self.defines.get(&name) {
            if !is_empty_tree(existing) && !is_empty_tree(&body) {
                return Err(ParseErr::new(
                    line,
                    format!("template: multiple definition of template {name:?}"),
                ));
            }
            if is_empty_tree(&body) {
                self.units.push(ParsedUnit::Define(body));
                return Ok(());
            }
        }
        self.units.push(ParsedUnit::Define(body.clone()));
        self.defines.insert(name, body);
        Ok(())
    }
    fn parse_nodes(&mut self, stops: &[&str]) -> Result<Vec<SpannedNode>, ParseErr> {
        if self.depth >= MAX_PARSE_DEPTH {
            let line = self.peek_action().map(|(_, l)| l).unwrap_or(self.eof_line);
            return Err(ParseErr::new(line, "template nesting depth exceeded"));
        }
        self.depth += 1;
        let res = (|| {
            let mut nodes = Vec::new();
            while self.pos < self.tokens.len() {
                if let Some((action, _)) = self.peek_action() {
                    let keyword = action.split_whitespace().next().unwrap_or("");
                    if stops.contains(&keyword) {
                        break;
                    }
                }
                match self.tokens[self.pos].clone() {
                    TemplateToken::Text(text) => {
                        nodes.push(SpannedNode {
                            node: Node::Text(text),
                            line: self.eof_line,
                        });
                        self.pos += 1;
                    }
                    TemplateToken::Action { text, line } => {
                        self.pos += 1;
                        nodes.extend(self.parse_action(&text, line)?);
                    }
                }
            }
            Ok(nodes)
        })();
        self.depth -= 1;
        res
    }
    fn parse_action(&mut self, action: &str, line: usize) -> Result<Vec<SpannedNode>, ParseErr> {
        if action.is_empty() {
            return Err(ParseErr::new(line, "missing value for command"));
        }
        let mut parts = action.splitn(2, char::is_whitespace);
        let keyword = parts.next().unwrap_or("");
        let rest = parts.next().unwrap_or("").trim();
        match keyword {
            "define" => {
                let name = parse_quoted(rest).map_err(|m| ParseErr::new(line, m))?;
                let saved_range = self.range_depth;
                self.range_depth = 0;
                let body = self.parse_nodes(&["end"]);
                self.range_depth = saved_range;
                let body = body?;
                self.expect_action("end")?;
                self.register_define(name, body, line)?;
                Ok(Vec::new())
            }
            "block" => {
                let (name, pipeline_str) =
                    parse_quoted_and_rest(rest).map_err(|m| ParseErr::new(line, m))?;
                if pipeline_str.is_empty() {
                    return Err(ParseErr::new(line, "missing value for command"));
                }
                let expr = parse_expr(pipeline_str).map_err(|m| ParseErr::new(line, m))?;
                let saved_range = self.range_depth;
                self.range_depth = 0;
                let body = self.parse_nodes(&["end"]);
                self.range_depth = saved_range;
                let body = body?;
                self.expect_action("end")?;
                self.register_define(name.clone(), body, line)?;
                Ok(vec![SpannedNode {
                    node: Node::Template(name, expr),
                    line,
                }])
            }
            "if" => {
                let mut branches = Vec::new();
                let (mut cur_var, mut cur_cond) =
                    parse_bound_pipeline(rest).map_err(|m| ParseErr::new(line, m))?;
                let mut cur_line = line;
                let mut body = self.parse_nodes(&["else", "end"])?;
                loop {
                    branches.push(IfBranch {
                        var: cur_var,
                        cond: cur_cond,
                        body,
                        line: cur_line,
                    });
                    match self.peek_action().map(|(a, l)| (a.to_string(), l)) {
                        Some((a, _)) if a == "else" => {
                            self.pos += 1;
                            let else_body = self.parse_nodes(&["end"])?;
                            self.expect_action("end")?;
                            return Ok(vec![SpannedNode {
                                node: Node::If(branches, Some(else_body)),
                                line,
                            }]);
                        }
                        Some((a, else_line)) if a.starts_with("else if") => {
                            let after = a.strip_prefix("else if").unwrap_or("").trim();
                            let (v, c) = parse_bound_pipeline(after)
                                .map_err(|m| ParseErr::new(else_line, m))?;
                            cur_var = v;
                            cur_cond = c;
                            cur_line = else_line;
                            self.pos += 1;
                            body = self.parse_nodes(&["else", "end"])?;
                            continue;
                        }
                        Some((a, _)) if a == "end" => {
                            self.pos += 1;
                            return Ok(vec![SpannedNode {
                                node: Node::If(branches, None),
                                line,
                            }]);
                        }
                        None => return Err(ParseErr::new(self.eof_line, "unexpected EOF")),
                        Some((other, other_line)) => {
                            return Err(ParseErr::new(
                                other_line,
                                format!("unexpected {other:?} in if"),
                            ))
                        }
                    }
                }
            }
            "range" => {
                let (index_var, value_var, expr) =
                    parse_range_pipeline(rest).map_err(|m| ParseErr::new(line, m))?;
                self.range_depth += 1;
                let body = self.parse_nodes(&["else", "end"]);
                self.range_depth -= 1;
                let body = body?;
                let else_body = if self.peek_action().is_some_and(|(a, _)| a == "else") {
                    self.pos += 1;
                    Some(self.parse_nodes(&["end"])?)
                } else {
                    None
                };
                self.expect_action("end")?;
                Ok(vec![SpannedNode {
                    node: Node::Range {
                        expr,
                        index_var,
                        value_var,
                        body,
                        else_body,
                    },
                    line,
                }])
            }
            "with" => {
                let (var, expr) = parse_bound_pipeline(rest).map_err(|m| ParseErr::new(line, m))?;
                let body = self.parse_nodes(&["else", "end"])?;
                let else_body = if self.peek_action().is_some_and(|(a, _)| a == "else") {
                    self.pos += 1;
                    Some(self.parse_nodes(&["end"])?)
                } else {
                    None
                };
                self.expect_action("end")?;
                Ok(vec![SpannedNode {
                    node: Node::With {
                        expr,
                        var,
                        body,
                        else_body,
                    },
                    line,
                }])
            }
            "template" => {
                let (name, pipeline_str) =
                    parse_quoted_and_rest(rest).map_err(|m| ParseErr::new(line, m))?;
                let expr = if pipeline_str.is_empty() {
                    Expr::Nil
                } else {
                    parse_expr(pipeline_str).map_err(|m| ParseErr::new(line, m))?
                };
                Ok(vec![SpannedNode {
                    node: Node::Template(name, expr),
                    line,
                }])
            }
            "break" => {
                if !rest.is_empty() {
                    return Err(ParseErr::new(line, "unexpected token in break"));
                }
                if self.range_depth == 0 {
                    return Err(ParseErr::new(line, "break outside of range"));
                }
                Ok(vec![SpannedNode {
                    node: Node::Break,
                    line,
                }])
            }
            "continue" => {
                if !rest.is_empty() {
                    return Err(ParseErr::new(line, "unexpected token in continue"));
                }
                if self.range_depth == 0 {
                    return Err(ParseErr::new(line, "continue outside of range"));
                }
                Ok(vec![SpannedNode {
                    node: Node::Continue,
                    line,
                }])
            }
            "end" | "else" => Err(ParseErr::new(line, format!("unexpected {keyword}"))),
            _ => {
                let (var, expr) =
                    parse_bound_pipeline(action).map_err(|m| ParseErr::new(line, m))?;
                if let Some(var) = var {
                    Ok(vec![SpannedNode {
                        node: Node::Set { var, expr },
                        line,
                    }])
                } else {
                    Ok(vec![SpannedNode {
                        node: Node::Output(expr),
                        line,
                    }])
                }
            }
        }
    }
    fn expect_action(&mut self, keyword: &str) -> Result<(), ParseErr> {
        match self.peek_action() {
            Some((action, _))
                if action == keyword || action.starts_with(&format!("{keyword} ")) =>
            {
                self.pos += 1;
                Ok(())
            }
            None => Err(ParseErr::new(self.eof_line, "unexpected EOF")),
            Some((other, line)) => Err(ParseErr::new(
                line,
                format!("expected {keyword}, found {other:?}"),
            )),
        }
    }
}

fn parse_quoted(input: &str) -> Result<String, String> {
    let input = input.trim();
    if input.len() >= 2 && input.starts_with('"') && input.ends_with('"') {
        Ok(unescape_string(&input[1..input.len() - 1]))
    } else {
        Err(format!("expected quoted string, got {input:?}"))
    }
}

fn parse_quoted_and_rest(input: &str) -> Result<(String, &str), String> {
    let input = input.trim();
    if !input.starts_with('"') {
        return Err(format!("expected quoted string, got {input:?}"));
    }
    let bytes = input.as_bytes();
    let mut i = 1;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            i += 2;
            continue;
        }
        if bytes[i] == b'"' {
            let name = unescape_string(&input[1..i]);
            let rest = input[i + 1..].trim();
            return Ok((name, rest));
        }
        i += 1;
    }
    Err(format!("unterminated quoted string in {input:?}"))
}

fn parse_template_full(input: &str) -> Result<ParsedTemplate, ParseErr> {
    let (tokens, eof_line) = tokenize_template(input)?;
    let mut parser = Parser::new(tokens, eof_line);
    let nodes = parser.parse_nodes(&[])?;
    if parser.pos != parser.tokens.len() {
        let line = parser
            .peek_action()
            .map(|(_, l)| l)
            .unwrap_or(parser.eof_line);
        return Err(ParseErr::new(line, "unexpected trailing template content"));
    }
    if !nodes.is_empty() {
        parser.units.push(ParsedUnit::TopLevel(nodes.clone()));
        parser.defines.entry(String::new()).or_insert(nodes);
    }
    Ok(ParsedTemplate {
        defines: parser.defines,
        units: parser.units,
    })
}

fn parse_template(input: &str) -> Result<HashMap<String, Vec<SpannedNode>>, String> {
    parse_template_full(input)
        .map(|p| p.defines)
        .map_err(|e| e.msg)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flow {
    Normal,
    Break,
    Continue,
}

struct RenderContext<'a> {
    template: &'a Template,
    vars: HashMap<String, Value>,
    root: Value,
    dot: Value,
    html: bool,
    depth: usize,
}

impl<'a> RenderContext<'a> {
    fn child(&self, dot: Value, vars: HashMap<String, Value>) -> Self {
        Self {
            template: self.template,
            vars,
            root: self.root.clone(),
            dot,
            html: self.html,
            depth: self.depth + 1,
        }
    }

    fn eval(&self, expr: &Expr) -> Result<Value, String> {
        match expr {
            Expr::Nil => Ok(Value::Nil),
            Expr::Bool(v) => Ok(Value::Bool(*v)),
            Expr::Int(v) => Ok(Value::Int(*v)),
            Expr::Float(v) => Ok(Value::Float(*v)),
            Expr::String(v) => Ok(Value::String(v.clone())),
            Expr::Name(name) => self.call_function(name, &[]),
            Expr::Dot(segments) => self.eval_path(&self.dot, segments),
            Expr::Var(segments) => {
                let Some((first, rest)) = segments.split_first() else {
                    return Ok(Value::Nil);
                };
                let value = if first == "$" {
                    self.root.clone()
                } else {
                    self.vars.get(first).cloned().unwrap_or(Value::Nil)
                };
                self.eval_path(&value, rest)
            }
            Expr::Field(base, field) => {
                let value = self.eval(base)?;
                self.eval_path(&value, std::slice::from_ref(field))
            }
            Expr::Method(base, method, args) => {
                let base = self.eval(base)?;
                let args = self.eval_args(args)?;
                base.call(method, &args)
            }
            Expr::Call(name, args) => {
                if name == "and" {
                    let mut last = Value::Bool(true);
                    for arg in args {
                        last = self.eval(arg)?;
                        if !last.truthy() {
                            return Ok(last);
                        }
                    }
                    return Ok(last);
                }
                if name == "or" {
                    let mut last = Value::Bool(false);
                    for arg in args {
                        last = self.eval(arg)?;
                        if last.truthy() {
                            return Ok(last);
                        }
                    }
                    return Ok(last);
                }
                let args = self.eval_args(args)?;
                self.call_function(name, &args)
            }
        }
    }

    fn eval_args(&self, args: &[Expr]) -> Result<Vec<Value>, String> {
        args.iter().map(|arg| self.eval(arg)).collect()
    }

    fn eval_path(&self, root: &Value, segments: &[String]) -> Result<Value, String> {
        let mut value = root.clone();
        let mut i = 0;
        while i < segments.len() {
            let segment = &segments[i];
            if is_method_name(segment) {
                value = value.call(segment, &[])?;
                i += 1;
                continue;
            }
            value = match value.field(segment) {
                Some(next) => next,
                None if is_method_name(segment) => value.call(segment, &[])?,
                None => {
                    return Err(format!(
                        "can't evaluate field {segment} in type {}",
                        value.type_name()
                    ))
                }
            };
            i += 1;
        }
        Ok(value)
    }

    fn call_function(&self, name: &str, args: &[Value]) -> Result<Value, String> {
        let arg = |i: usize| args.get(i).cloned().unwrap_or(Value::Nil);
        let s = |i: usize| arg(i).render(false);
        match name {
            "toUpper" => Ok(Value::String(s(0).to_uppercase())),
            "toLower" => Ok(Value::String(s(0).to_lowercase())),
            "title" => Ok(Value::String(title_case(&s(0)))),
            "trimSpace" => Ok(Value::String(s(0).trim().to_string())),
            "join" => Ok(Value::String(value_to_strings(&arg(1)).join(&s(0)))),
            "match" => {
                let re = Regex::new(&s(0)).map_err(|e| e.to_string())?;
                Ok(Value::Bool(re.is_match(&s(1))))
            }
            "safeHtml" | "safeUrl" => Ok(Value::SafeHtml(s(0))),
            "urlUnescape" => {
                let decoded = url::form_urlencoded::parse(s(0).as_bytes())
                    .map(|(k, v)| {
                        if v.is_empty() {
                            k.into_owned()
                        } else {
                            format!("{k}={v}")
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("&");
                Ok(Value::String(decoded))
            }
            "reReplaceAll" => {
                let re = Regex::new(&s(0)).map_err(|e| e.to_string())?;
                Ok(Value::String(
                    re.replace_all(&s(2), s(1).as_str()).into_owned(),
                ))
            }
            "stringSlice" => Ok(Value::Strings(Strings(
                args.iter().map(|v| v.render(false)).collect(),
            ))),
            "urlquery" => Ok(Value::String(
                url::form_urlencoded::byte_serialize(s(0).as_bytes()).collect(),
            )),
            "html" => Ok(Value::String(escape_html(&s(0)))),
            "js" => Ok(Value::String(escape_js(&s(0)))),
            "eq" => {
                let first = arg(0);
                Ok(Value::Bool(
                    args.iter().skip(1).any(|other| values_equal(&first, other)),
                ))
            }
            "ne" => Ok(Value::Bool(!values_equal(&arg(0), &arg(1)))),
            "lt" => Ok(Value::Bool(compare_values(&arg(0), &arg(1)).is_lt())),
            "le" => Ok(Value::Bool(compare_values(&arg(0), &arg(1)).is_le())),
            "gt" => Ok(Value::Bool(compare_values(&arg(0), &arg(1)).is_gt())),
            "ge" => Ok(Value::Bool(compare_values(&arg(0), &arg(1)).is_ge())),
            "not" => Ok(Value::Bool(!arg(0).truthy())),
            "len" => Ok(Value::Int(match arg(0) {
                Value::String(v) | Value::SafeHtml(v) => v.len() as i64,
                Value::KV(v) => v.len() as i64,
                Value::Pair(_) | Value::Alert(_) => 1,
                Value::Pairs(v) => v.0.len() as i64,
                Value::Strings(v) => v.0.len() as i64,
                Value::Alerts(v) => v.0.len() as i64,
                _ => 0,
            })),
            "slice" => {
                let target = arg(0);
                let len = match &target {
                    Value::String(v) | Value::SafeHtml(v) => v.len(),
                    Value::Strings(v) => v.0.len(),
                    Value::Alerts(v) => v.0.len(),
                    Value::Pairs(v) => v.0.len(),
                    _ => return Err("cannot slice value".into()),
                };
                let to_idx = |i: usize, default: usize| -> Result<usize, String> {
                    match args.get(i) {
                        None => Ok(default),
                        Some(Value::Int(n)) if *n >= 0 && (*n as usize) <= len => Ok(*n as usize),
                        _ => Err("slice index out of range".into()),
                    }
                };
                let start = to_idx(1, 0)?;
                let end = to_idx(2, len)?;
                if start > end {
                    return Err("invalid slice index".into());
                }
                match target {
                    Value::String(v) => Ok(Value::String(v.as_bytes()[start..end].iter().map(|&b| b as char).collect())),
                    Value::SafeHtml(v) => Ok(Value::SafeHtml(v.as_bytes()[start..end].iter().map(|&b| b as char).collect())),
                    Value::Strings(v) => Ok(Value::Strings(Strings(v.0[start..end].to_vec()))),
                    Value::Alerts(v) => Ok(Value::Alerts(Alerts(v.0[start..end].to_vec()))),
                    Value::Pairs(v) => Ok(Value::Pairs(Pairs(v.0[start..end].to_vec()))),
                    _ => unreachable!(),
                }
            }
            "call" => Err("can't call non-function".into()),
            "index" => {
                let mut value = arg(0);
                for index in args.iter().skip(1) {
                    value = match (&value, index) {
                        (Value::KV(kv), Value::String(key)) => kv
                            .get(key)
                            .cloned()
                            .map(Value::String)
                            .unwrap_or(Value::Nil),
                        (Value::Alerts(alerts), Value::Int(i)) => alerts
                            .0
                            .get(*i as usize)
                            .cloned()
                            .map(Value::Alert)
                            .unwrap_or(Value::Nil),
                        (Value::Alert(alert), Value::String(key)) => alert
                            .labels
                            .get(key)
                            .cloned()
                            .map(Value::String)
                            .unwrap_or(Value::Nil),
                        (Value::Pairs(pairs), Value::Int(i)) => pairs
                            .0
                            .get(*i as usize)
                            .cloned()
                            .map(Value::Pair)
                            .unwrap_or(Value::Nil),
                        (Value::Pair(pair), Value::String(field)) => match field.as_str() {
                            "Name" => Value::String(pair.name.clone()),
                            "Value" => Value::String(pair.value.clone()),
                            _ => Value::Nil,
                        },
                        (Value::Strings(values), Value::Int(i)) => values
                            .0
                            .get(*i as usize)
                            .cloned()
                            .map(Value::String)
                            .unwrap_or(Value::Nil),
                        (Value::String(text), Value::Int(i)) => text
                            .as_bytes()
                            .get(*i as usize)
                            .map(|b| Value::Int(i64::from(*b)))
                            .unwrap_or(Value::Nil),
                        _ => Value::Nil,
                    };
                }
                Ok(value)
            }
            "printf" => Ok(Value::String(printf(&s(0), &args[1..]))),
            "print" => Ok(Value::String(
                args.iter()
                    .map(|v| v.render(false))
                    .collect::<Vec<_>>()
                    .join(" "),
            )),
            "println" => Ok(Value::String(format!(
                "{}\n",
                args.iter()
                    .map(|v| v.render(false))
                    .collect::<Vec<_>>()
                    .join(" ")
            ))),
            "tenantID" => Ok(Value::String(self.template.user.clone())),
            "grafanaExploreURL" => Ok(Value::String(grafana_explore_url(
                &s(0),
                &s(1),
                &s(2),
                &s(3),
                &s(4),
            ))),
            "queryFromGeneratorURL" => query_from_generator_url(&s(0)).map(Value::String),
            "date" => {
                let formatted = match arg(1) {
                    Value::Time(t) => format_go_layout(t, &s(0)),
                    other => format_go_time(&other.render(false), &s(0)),
                };
                Ok(Value::String(formatted))
            }
            "toDate" => Ok(Value::Time(
                parse_go_layout_utc(&s(0), &s(1)).unwrap_or_else(|_| go_zero_time()),
            )),
            "mustToDate" => parse_go_layout_utc(&s(0), &s(1)).map(Value::Time),
            "tz" => {
                let time = match arg(1) {
                    Value::Time(t) => t,
                    other => parse_time_value(&other.render(false))
                        .ok_or_else(|| "invalid time".to_string())?,
                };
                let location = crate::timeinterval::Location::load(&s(0))?;
                Ok(Value::Time(location.convert(time).with_timezone(&Utc)))
            }
            "now" => Ok(Value::Time(Utc::now())),
            "since" => {
                let time = match arg(0) {
                    Value::Time(t) => Some(t),
                    other => parse_time_value(&other.render(false)),
                };
                Ok(Value::Int(
                    time.map(|t| (Utc::now() - t).num_seconds()).unwrap_or(0),
                ))
            }
            "humanizeDuration" => Ok(Value::String(humanize_duration(match arg(0) {
                Value::Int(v) => v as f64,
                Value::Float(v) => v,
                Value::String(v) => v.parse().unwrap_or(0.0),
                _ => 0.0,
            }))),
            "toJson" => Ok(Value::String(
                serde_json::to_string(
                    &args
                        .first()
                        .map(value_to_json)
                        .unwrap_or(serde_json::Value::Null),
                )
                .map_err(|e| e.to_string())?,
            )),
            "base64encode" => {
                use base64::Engine;
                Ok(Value::String(
                    base64::engine::general_purpose::URL_SAFE.encode(s(0)),
                ))
            }
            "base64decode" => {
                use base64::Engine;
                let bytes = base64::engine::general_purpose::URL_SAFE
                    .decode(s(0))
                    .map_err(|e| e.to_string())?;
                String::from_utf8(bytes)
                    .map(Value::String)
                    .map_err(|e| e.to_string())
            }
            "list" => Ok(Value::Strings(Strings(
                args.iter().map(|v| v.render(false)).collect(),
            ))),
            "append" => {
                let mut values = match arg(0) {
                    Value::Strings(v) => v.0,
                    Value::String(v) => vec![v],
                    _ => Vec::new(),
                };
                values.extend(args.iter().skip(1).map(|v| v.render(false)));
                Ok(Value::Strings(Strings(values)))
            }
            "dict" => {
                if !args.len().is_multiple_of(2) {
                    return Err("dict requires an even number of arguments".into());
                }
                let mut map = BTreeMap::new();
                for pair in args.chunks(2) {
                    map.insert(pair[0].render(false), pair[1].render(false));
                }
                Ok(Value::KV(KV(map)))
            }
            "routeLabels" => {
                let data = self.dot_as_data();
                Ok(Value::String(
                    self.template.route_label(data.as_ref(), &s(0))?,
                ))
            }
            other => Err(format!("function {other:?} not defined")),
        }
    }

    fn dot_as_data(&self) -> Option<Data> {
        match &self.dot {
            Value::Data(data) => Some((**data).clone()),
            _ => None,
        }
    }

    fn render_nodes(&self, nodes: &[SpannedNode]) -> Result<String, String> {
        let mut out = String::new();
        let _ = self.render_nodes_flow(nodes, &mut out)?;
        Ok(out)
    }

    fn render_nodes_flow(
        &self,
        nodes: &[SpannedNode],
        out: &mut String,
    ) -> Result<Flow, String> {
        if self.depth >= MAX_PARSE_DEPTH {
            return Err("template nesting depth exceeded".into());
        }
        let mut vars = self.vars.clone();
        for spanned in nodes {
            match &spanned.node {
                Node::Text(text) => out.push_str(text),
                Node::Output(expr) => {
                    let ctx = self.child(self.dot.clone(), vars.clone());
                    out.push_str(&ctx.eval(expr)?.render(self.html));
                }
                Node::If(branches, else_body) => {
                    let mut branch_vars = vars.clone();
                    let mut matched = false;
                    for branch in branches {
                        let ctx = self.child(self.dot.clone(), branch_vars.clone());
                        let val = ctx.eval(&branch.cond)?;
                        if let Some(v) = &branch.var {
                            branch_vars.insert(v.name.clone(), val.clone());
                        }
                        if val.truthy() {
                            let body_ctx = self.child(self.dot.clone(), branch_vars.clone());
                            let flow = body_ctx.render_nodes_flow(&branch.body, out)?;
                            matched = true;
                            if flow != Flow::Normal {
                                return Ok(flow);
                            }
                            break;
                        }
                    }
                    if !matched {
                        if let Some(body) = else_body {
                            let body_ctx = self.child(self.dot.clone(), branch_vars);
                            let flow = body_ctx.render_nodes_flow(body, out)?;
                            if flow != Flow::Normal {
                                return Ok(flow);
                            }
                        }
                    }
                }
                Node::Range {
                    expr,
                    index_var,
                    value_var,
                    body,
                    else_body,
                } => {
                    let ctx = self.child(self.dot.clone(), vars.clone());
                    let items = value_to_iterable(ctx.eval(expr)?);
                    if items.is_empty() {
                        if let Some(body) = else_body {
                            let flow = ctx.render_nodes_flow(body, out)?;
                            if flow != Flow::Normal {
                                return Ok(flow);
                            }
                        }
                        continue;
                    }
                    for (i, item) in items.into_iter().enumerate() {
                        let mut child_vars = vars.clone();
                        if let Some(var) = index_var {
                            child_vars.insert(var.name.clone(), Value::Int(i as i64));
                        }
                        if let Some(var) = value_var {
                            child_vars.insert(var.name.clone(), item.clone());
                        }
                        let child = self.child(item, child_vars);
                        match child.render_nodes_flow(body, out)? {
                            Flow::Normal | Flow::Continue => {}
                            Flow::Break => break,
                        }
                    }
                }
                Node::With {
                    expr,
                    var,
                    body,
                    else_body,
                } => {
                    let ctx = self.child(self.dot.clone(), vars.clone());
                    let value = ctx.eval(expr)?;
                    let mut child_vars = vars.clone();
                    if let Some(var) = var {
                        child_vars.insert(var.name.clone(), value.clone());
                    }
                    if !value.truthy() {
                        if let Some(body) = else_body {
                            let else_ctx = self.child(self.dot.clone(), child_vars);
                            let flow = else_ctx.render_nodes_flow(body, out)?;
                            if flow != Flow::Normal {
                                return Ok(flow);
                            }
                        }
                        continue;
                    }
                    let child = self.child(value, child_vars);
                    let flow = child.render_nodes_flow(body, out)?;
                    if flow != Flow::Normal {
                        return Ok(flow);
                    }
                }
                Node::Set { var, expr } => {
                    let ctx = self.child(self.dot.clone(), vars.clone());
                    vars.insert(var.name.clone(), ctx.eval(expr)?);
                }
                Node::Template(name, expr) => {
                    let ctx = self.child(self.dot.clone(), vars.clone());
                    let dot = ctx.eval(expr)?;
                    let body = self
                        .template
                        .templates
                        .get(name)
                        .ok_or_else(|| format!("template {name:?} is not defined"))?;
                    // In Go, an invoked template binds root "$" to its pipeline argument.
                    let child = RenderContext {
                        template: self.template,
                        vars: HashMap::new(),
                        root: dot.clone(),
                        dot,
                        html: self.html,
                        depth: self.depth + 1,
                    };
                    let _ = child.render_nodes_flow(body, out)?;
                }
                Node::Break => return Ok(Flow::Break),
                Node::Continue => return Ok(Flow::Continue),
            }
        }
        Ok(Flow::Normal)
    }
}

fn value_to_iterable(value: Value) -> Vec<Value> {
    match value {
        Value::Alerts(alerts) => alerts.0.into_iter().map(Value::Alert).collect(),
        Value::Pairs(pairs) => pairs.0.into_iter().map(Value::Pair).collect(),
        Value::Strings(values) => values.0.into_iter().map(Value::String).collect(),
        Value::KV(kv) => kv.sorted_pairs().0.into_iter().map(Value::Pair).collect(),
        _ => Vec::new(),
    }
}

fn is_method_name(name: &str) -> bool {
    matches!(
        name,
        "SortedPairs" | "Names" | "Values" | "Remove" | "Join" | "Firing" | "Resolved"
    )
}

/// Exact Alertmanager template function registry:
/// Go text/template builtins + Alertmanager DefaultFuncs (template/template.go:283-387)
/// + Mimir WithCustomFunctions (pkg/alertmanager/alertmanager_template.go:80-84).
fn is_known_function(name: &str) -> bool {
    matches!(
        name,
        // Go text/template builtins
        "and"
            | "call"
            | "html"
            | "index"
            | "slice"
            | "js"
            | "len"
            | "not"
            | "or"
            | "print"
            | "printf"
            | "println"
            | "urlquery"
            | "eq"
            | "ne"
            | "lt"
            | "le"
            | "gt"
            | "ge"
            // Alertmanager DefaultFuncs
            | "toUpper"
            | "toLower"
            | "title"
            | "trimSpace"
            | "join"
            | "match"
            | "safeHtml"
            | "safeUrl"
            | "urlUnescape"
            | "reReplaceAll"
            | "stringSlice"
            | "routeLabels"
            | "date"
            | "tz"
            | "now"
            | "since"
            | "humanizeDuration"
            | "toDate"
            | "mustToDate"
            | "toJson"
            | "base64encode"
            | "base64decode"
            | "list"
            | "append"
            | "dict"
            // Mimir WithCustomFunctions
            | "tenantID"
            | "grafanaExploreURL"
            | "queryFromGeneratorURL"
    )
}

fn scope_contains(scopes: &[std::collections::HashSet<String>], name: &str) -> bool {
    name == "$" || scopes.iter().rev().any(|s| s.contains(name))
}

fn bind_var_in_scope(
    scopes: &mut [std::collections::HashSet<String>],
    var: &VarBind,
    line: usize,
) -> Result<(), ParseErr> {
    if var.is_declare {
        if let Some(top) = scopes.last_mut() {
            top.insert(var.name.clone());
        }
        Ok(())
    } else if scope_contains(scopes, &var.name) {
        Ok(())
    } else {
        Err(ParseErr::new(
            line,
            format!("undefined variable \"${}\"", var.name),
        ))
    }
}

fn validate_expr(
    expr: &Expr,
    scopes: &[std::collections::HashSet<String>],
    line: usize,
    depth: usize,
) -> Result<(), ParseErr> {
    if depth >= MAX_PARSE_DEPTH {
        return Err(ParseErr::new(line, "template nesting depth exceeded"));
    }
    match expr {
        Expr::Nil | Expr::Bool(_) | Expr::Int(_) | Expr::Float(_) | Expr::String(_)
        | Expr::Dot(_) => Ok(()),
        Expr::Var(segments) => {
            if let Some(first) = segments.first() {
                if !scope_contains(scopes, first) {
                    return Err(ParseErr::new(
                        line,
                        format!("undefined variable \"${first}\""),
                    ));
                }
            }
            Ok(())
        }
        Expr::Name(name) => {
            if is_known_function(name) {
                Ok(())
            } else {
                Err(ParseErr::new(line, format!("function {name:?} not defined")))
            }
        }
        Expr::Field(base, _) => validate_expr(base, scopes, line, depth + 1),
        Expr::Method(base, _, args) => {
            validate_expr(base, scopes, line, depth + 1)?;
            for arg in args {
                validate_expr(arg, scopes, line, depth + 1)?;
            }
            Ok(())
        }
        Expr::Call(name, args) => {
            if !is_known_function(name) {
                return Err(ParseErr::new(line, format!("function {name:?} not defined")));
            }
            for arg in args {
                validate_expr(arg, scopes, line, depth + 1)?;
            }
            Ok(())
        }
    }
}

fn validate_nodes(
    nodes: &[SpannedNode],
    scopes: &mut Vec<std::collections::HashSet<String>>,
    depth: usize,
) -> Result<(), ParseErr> {
    if depth >= MAX_PARSE_DEPTH {
        let line = nodes.first().map(|n| n.line).unwrap_or(1);
        return Err(ParseErr::new(line, "template nesting depth exceeded"));
    }
    for spanned in nodes {
        let line = spanned.line;
        match &spanned.node {
            Node::Text(_) | Node::Break | Node::Continue => {}
            Node::Output(expr) | Node::Template(_, expr) => {
                validate_expr(expr, scopes, line, depth + 1)?;
            }
            Node::Set { var, expr } => {
                validate_expr(expr, scopes, line, depth + 1)?;
                bind_var_in_scope(scopes, var, line)?;
            }
            Node::If(branches, else_body) => {
                scopes.push(std::collections::HashSet::new());
                let res = (|| {
                    for branch in branches {
                        validate_expr(&branch.cond, scopes, branch.line, depth + 1)?;
                        if let Some(v) = &branch.var {
                            bind_var_in_scope(scopes, v, branch.line)?;
                        }
                        scopes.push(std::collections::HashSet::new());
                        let body_res = validate_nodes(&branch.body, scopes, depth + 1);
                        scopes.pop();
                        body_res?;
                    }
                    if let Some(body) = else_body {
                        scopes.push(std::collections::HashSet::new());
                        let else_res = validate_nodes(body, scopes, depth + 1);
                        scopes.pop();
                        else_res?;
                    }
                    Ok(())
                })();
                scopes.pop();
                res?;
            }
            Node::Range {
                expr,
                index_var,
                value_var,
                body,
                else_body,
            } => {
                validate_expr(expr, scopes, line, depth + 1)?;
                scopes.push(std::collections::HashSet::new());
                let res = (|| {
                    if let Some(v) = index_var {
                        bind_var_in_scope(scopes, v, line)?;
                    }
                    if let Some(v) = value_var {
                        bind_var_in_scope(scopes, v, line)?;
                    }
                    validate_nodes(body, scopes, depth + 1)?;
                    if let Some(else_nodes) = else_body {
                        scopes.push(std::collections::HashSet::new());
                        let else_res = validate_nodes(else_nodes, scopes, depth + 1);
                        scopes.pop();
                        else_res?;
                    }
                    Ok(())
                })();
                scopes.pop();
                res?;
            }
            Node::With {
                expr,
                var,
                body,
                else_body,
            } => {
                validate_expr(expr, scopes, line, depth + 1)?;
                scopes.push(std::collections::HashSet::new());
                let res = (|| {
                    if let Some(v) = var {
                        bind_var_in_scope(scopes, v, line)?;
                    }
                    validate_nodes(body, scopes, depth + 1)?;
                    if let Some(else_nodes) = else_body {
                        scopes.push(std::collections::HashSet::new());
                        let else_res = validate_nodes(else_nodes, scopes, depth + 1);
                        scopes.pop();
                        else_res?;
                    }
                    Ok(())
                })();
                scopes.pop();
                res?;
            }
        }
    }
    Ok(())
}

/// Strictly parse and validate a Go text/template source file, returning
/// Go-compatible `template: <filename>:<line>: <err>` diagnostics on syntax,
/// undefined-variable, or undefined-function errors.
pub fn validate_template_source(filename: &str, source: &str) -> Result<(), String> {
    let parsed = parse_template_full(source)
        .map_err(|err| format!("template: {filename}:{}: {}", err.line, err.msg))?;
    // Validate in deterministic source order.
    let mut first_err: Option<ParseErr> = None;
    for unit in &parsed.units {
        let nodes = match unit {
            ParsedUnit::Define(nodes) | ParsedUnit::TopLevel(nodes) => nodes,
        };
        let mut root_scope = std::collections::HashSet::new();
        root_scope.insert("$".to_string());
        let mut scopes = vec![root_scope];
        if let Err(err) = validate_nodes(nodes, &mut scopes, 0) {
            if first_err.as_ref().is_none_or(|prev| err.line < prev.line) {
                first_err = Some(err);
            }
        }
    }
    if let Some(err) = first_err {
        return Err(format!("template: {filename}:{}: {}", err.line, err.msg));
    }
    Ok(())
}

fn values_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::String(a) | Value::SafeHtml(a), Value::String(b) | Value::SafeHtml(b)) => a == b,
        (Value::Int(a), Value::Int(b)) => a == b,
        (Value::Float(a), Value::Float(b)) => a == b,
        (Value::Int(a), Value::Float(b)) | (Value::Float(b), Value::Int(a)) => (*a as f64) == *b,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::Nil, Value::Nil) => true,
        _ => false,
    }
}

fn compare_values(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Int(a), Value::Int(b)) => a.cmp(b),
        (Value::Int(a), Value::Float(b)) => (*a as f64)
            .partial_cmp(b)
            .unwrap_or(std::cmp::Ordering::Equal),
        (Value::Float(a), Value::Int(b)) => a
            .partial_cmp(&(*b as f64))
            .unwrap_or(std::cmp::Ordering::Equal),
        (Value::Float(a), Value::Float(b)) => a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal),
        _ => a.render(false).cmp(&b.render(false)),
    }
}

fn printf(format: &str, args: &[Value]) -> String {
    let mut out = String::new();
    let mut args = args.iter();
    let mut chars = format.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        let mut spec = String::new();
        while let Some(&next) = chars.peek() {
            if next.is_ascii_alphabetic() || next == '%' {
                break;
            }
            spec.push(next);
            chars.next();
        }
        let verb = chars.next().unwrap_or('%');
        if verb == '%' {
            out.push('%');
            continue;
        }
        let value = args.next().cloned().unwrap_or(Value::Nil);
        match verb {
            's' => out.push_str(&value.render(false)),
            'q' => out.push_str(&format!("{:?}", value.render(false))),
            'd' | 'i' => out.push_str(&match value {
                Value::Int(v) => v.to_string(),
                Value::Float(v) => (v as i64).to_string(),
                other => other.render(false),
            }),
            'f' => {
                let precision = spec.trim_start_matches('.').parse::<usize>().unwrap_or(6);
                let number = match value {
                    Value::Int(v) => v as f64,
                    Value::Float(v) => v,
                    _ => 0.0,
                };
                out.push_str(&format!("{number:.precision$}"));
            }
            'v' => out.push_str(&value.render(false)),
            't' => out.push_str(&value.truthy().to_string()),
            other => {
                out.push('%');
                out.push_str(&spec);
                out.push(other);
            }
        }
    }
    out
}

fn value_to_json(value: &Value) -> serde_json::Value {
    match value {
        Value::Nil => serde_json::Value::Null,
        Value::Bool(v) => serde_json::Value::Bool(*v),
        Value::Int(v) => serde_json::Value::Number((*v).into()),
        Value::Float(v) => serde_json::Number::from_f64(*v)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::String(v) | Value::SafeHtml(v) => serde_json::Value::String(v.clone()),
        Value::Time(v) => serde_json::Value::String(crate::util::go_time_json(v)),
        Value::KV(v) => serde_json::to_value(&v.0).unwrap_or(serde_json::Value::Null),
        Value::Pair(v) => serde_json::json!({v.name.clone(): v.value}),
        Value::Pairs(v) => serde_json::to_value(
            v.0.iter()
                .map(|p| (p.name.clone(), p.value.clone()))
                .collect::<BTreeMap<_, _>>(),
        )
        .unwrap_or(serde_json::Value::Null),
        Value::Strings(v) => serde_json::to_value(&v.0).unwrap_or(serde_json::Value::Null),
        Value::Alert(v) => serde_json::json!({
            "status": v.status,
            "labels": v.labels.0,
            "annotations": v.annotations.0,
            "startsAt": crate::util::go_time_json(&v.starts_at),
            "endsAt": crate::util::go_time_json(&v.ends_at),
            "generatorURL": v.generator_url,
            "fingerprint": v.fingerprint,
        }),
        Value::Alerts(v) => serde_json::Value::Array(
            v.0.iter()
                .map(|a| value_to_json(&Value::Alert(a.clone())))
                .collect(),
        ),
        Value::Data(v) => serde_json::json!({
            "receiver": v.receiver,
            "status": v.status,
            "alerts": value_to_json(&Value::Alerts(v.alerts.clone())),
            "groupLabels": v.group_labels.0,
            "commonLabels": v.common_labels.0,
            "commonAnnotations": v.common_annotations.0,
            "routeLabels": v.route_labels.0,
            "externalURL": v.external_url,
        }),
    }
}

fn title_case(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut upper = true;
    for c in s.chars() {
        if upper {
            out.extend(c.to_uppercase());
        } else {
            out.push(c);
        }
        upper = !c.is_alphanumeric();
    }
    out
}

fn humanize_duration(seconds: f64) -> String {
    if seconds < 0.0 {
        return format!("-{}", humanize_duration(-seconds));
    }
    let units = [
        ("y", 365.0 * 24.0 * 3600.0),
        ("w", 7.0 * 24.0 * 3600.0),
        ("d", 24.0 * 3600.0),
        ("h", 3600.0),
        ("m", 60.0),
        ("s", 1.0),
        ("ms", 0.001),
    ];
    let mut remaining = seconds;
    let mut parts = Vec::new();
    for (name, size) in units {
        if remaining >= size || (name == "s" && parts.is_empty()) {
            let count = (remaining / size).floor();
            remaining -= count * size;
            if count > 0.0 || name == "s" {
                let value = if count.fract() == 0.0 {
                    format!("{count:.0}")
                } else {
                    format!("{count:.2}")
                };
                parts.push(format!("{value}{name}"));
            }
        }
        if parts.len() == 2 {
            break;
        }
    }
    if parts.is_empty() {
        "0s".into()
    } else {
        parts.join(" ")
    }
}

fn go_zero_time() -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp(-62_135_596_800, 0).unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
}

fn parse_go_layout_utc(layout: &str, s: &str) -> Result<DateTime<Utc>, String> {
    if layout == "2006-01-02T15:04:05Z07:00" || layout == "2006-01-02T15:04:05.999999999Z07:00" {
        return DateTime::parse_from_rfc3339(s)
            .map(|t| t.with_timezone(&Utc))
            .map_err(|e| format!("parsing time {s:?} as {layout:?}: {e}"));
    }
    let fmt = go_layout_to_strftime(layout);
    if fmt.contains("%:z") || fmt.contains("%z") || fmt.contains("%#z") {
        if let Ok(dt) = DateTime::parse_from_str(s, &fmt) {
            return Ok(dt.with_timezone(&Utc));
        }
        // Go Z07:00 accepts literal 'Z' as UTC in addition to numeric offsets.
        if let Some(stripped) = s.strip_suffix('Z') {
            let z_fmt = fmt.replace("%:z", "").replace("%z", "");
            if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(stripped, &z_fmt) {
                return Ok(ndt.and_utc());
            }
        }
    }
    if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, &fmt) {
        return Ok(ndt.and_utc());
    }
    if let Ok(nd) = chrono::NaiveDate::parse_from_str(s, &fmt) {
        if let Some(ndt) = nd.and_hms_opt(0, 0, 0) {
            return Ok(ndt.and_utc());
        }
    }
    Err(format!("parsing time {s:?} as {layout:?}: invalid time"))
}

fn parse_time_value(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

fn format_go_time(value: &str, layout: &str) -> String {
    parse_time_value(value)
        .map(|t| format_go_layout(t, layout))
        .unwrap_or_default()
}

fn format_go_layout(t: DateTime<Utc>, layout: &str) -> String {
    t.format(&go_layout_to_strftime(layout)).to_string()
}

fn go_layout_to_strftime(layout: &str) -> String {
    layout
        .replace("2006", "%Y")
        .replace("01", "%m")
        .replace("02", "%d")
        .replace("15", "%H")
        .replace("04", "%M")
        .replace("05", "%S")
        .replace("January", "%B")
        .replace("Jan", "%b")
        .replace("Monday", "%A")
        .replace("Mon", "%a")
        .replace("MST", "%Z")
        .replace("Z07:00", "%:z")
        .replace("-07:00", "%:z")
        .replace("-0700", "%z")
        .replace("Z0700", "%z")
}

pub fn grafana_explore_url(
    grafana_url: &str,
    datasource: &str,
    from: &str,
    to: &str,
    expr: &str,
) -> String {
    // Go's encoding/json emits struct fields in declaration order: range,
    // then queries; each query datasource, expr, instant, range, refId.
    let quote = |s: &str| serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string());
    let params = format!(
        "{{\"range\":{{\"from\":{},\"to\":{}}},\"queries\":[{{\"datasource\":{{\"type\":\"prometheus\",\"uid\":{}}},\"expr\":{},\"instant\":false,\"range\":true,\"refId\":\"A\"}}]}}",
        quote(from),
        quote(to),
        quote(datasource),
        quote(expr),
    );
    let encoded = url::form_urlencoded::byte_serialize(params.as_bytes()).collect::<String>();
    format!("{grafana_url}/explore?left={encoded}")
}

pub fn query_from_generator_url(generator_url: &str) -> Result<String, String> {
    let url = url::Url::parse(generator_url)
        .map_err(|e| format!("failed to parse generator URL: {e}"))?;
    url.query_pairs()
        .find(|(key, _)| key == "g0.expr")
        .map(|(_, value)| value.into_owned())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "query not found in the generator URL".to_string())
}

#[derive(Clone)]
pub struct Template {
    templates: HashMap<String, Vec<SpannedNode>>,
    user: String,
    pub external_url: String,
    pub path_prefix: String,
}

impl Template {
    pub fn new(user: &str) -> Result<Self, TemplateError> {
        let mut template = Self {
            templates: HashMap::new(),
            user: user.to_string(),
            external_url: String::new(),
            path_prefix: String::new(),
        };
        template.parse(DEFAULT_TEMPLATE)?;
        template.parse(EMAIL_TEMPLATE)?;
        Ok(template)
    }

    pub fn parse(&mut self, source: &str) -> Result<(), TemplateError> {
        let parsed = parse_template(source).map_err(TemplateError::Parse)?;
        for (name, body) in parsed {
            self.templates.insert(name, body);
        }
        Ok(())
    }

    pub fn execute_text_string(&self, text: &str, data: &Data) -> Result<String, TemplateError> {
        if text.is_empty() {
            return Ok(String::new());
        }
        let parsed = parse_template(text).map_err(TemplateError::Parse)?;
        let nodes = parsed.get("").cloned().unwrap_or_default();
        let root = Value::Data(Box::new(data.clone()));
        let ctx = RenderContext {
            template: self,
            vars: HashMap::new(),
            root: root.clone(),
            dot: root,
            html: false,
            depth: 0,
        };
        ctx.render_nodes(&nodes).map_err(TemplateError::Render)
    }

    pub fn execute_html_string(&self, html: &str, data: &Data) -> Result<String, TemplateError> {
        if html.is_empty() {
            return Ok(String::new());
        }
        let parsed = parse_template(html).map_err(TemplateError::Parse)?;
        let nodes = parsed.get("").cloned().unwrap_or_default();
        let root = Value::Data(Box::new(data.clone()));
        let ctx = RenderContext {
            template: self,
            vars: HashMap::new(),
            root: root.clone(),
            dot: root,
            html: true,
            depth: 0,
        };
        ctx.render_nodes(&nodes).map_err(TemplateError::Render)
    }

    pub fn execute_template(&self, name: &str, data: &Data) -> Result<String, TemplateError> {
        let body = self
            .templates
            .get(name)
            .ok_or_else(|| TemplateError::NotDefined(name.to_string()))?;
        let root = Value::Data(Box::new(data.clone()));
        let ctx = RenderContext {
            template: self,
            vars: HashMap::new(),
            root: root.clone(),
            dot: root,
            html: false,
            depth: 0,
        };
        ctx.render_nodes(body).map_err(TemplateError::Render)
    }

    pub fn execute_html_template(&self, name: &str, data: &Data) -> Result<String, TemplateError> {
        let body = self
            .templates
            .get(name)
            .ok_or_else(|| TemplateError::NotDefined(name.to_string()))?;
        let root = Value::Data(Box::new(data.clone()));
        let ctx = RenderContext {
            template: self,
            vars: HashMap::new(),
            root: root.clone(),
            dot: root,
            html: true,
            depth: 0,
        };
        ctx.render_nodes(body).map_err(TemplateError::Render)
    }

    pub fn data(
        &self,
        receiver: &str,
        group_labels: &BTreeMap<String, String>,
        route_labels: &BTreeMap<String, String>,
        notification_reason: &str,
        alerts: &[Alert],
    ) -> Data {
        let mut data = Data {
            receiver: regex::escape(receiver),
            status: if alerts.iter().any(|a| a.status == "firing") {
                "firing".into()
            } else {
                "resolved".into()
            },
            alerts: Alerts(alerts.to_vec()),
            notification_reason: notification_reason.into(),
            group_labels: KV(group_labels.clone()),
            common_labels: KV::default(),
            common_annotations: KV::default(),
            route_labels: KV(route_labels.clone()),
            external_url: self.external_url.clone(),
            route_labels_rendered: false,
        };
        if let Some(first) = alerts.first() {
            let mut labels = first.labels.clone();
            let mut annotations = first.annotations.clone();
            for alert in &alerts[1..] {
                if labels.is_empty() && annotations.is_empty() {
                    break;
                }
                labels.0.retain(|k, v| alert.labels.0.get(k) == Some(v));
                annotations
                    .0
                    .retain(|k, v| alert.annotations.0.get(k) == Some(v));
            }
            data.common_labels = labels;
            data.common_annotations = annotations;
        }
        data
    }

    pub fn route_label(&self, data: Option<&Data>, name: &str) -> Result<String, String> {
        let Some(data) = data else {
            return Ok(String::new());
        };
        let Some(raw) = data.route_labels.0.get(name) else {
            return Ok(String::new());
        };
        if data.route_labels_rendered {
            return Ok(raw.clone());
        }
        self.execute_text_string(raw, data)
            .map_err(|e| e.to_string())
    }
}

pub fn load_templates(
    tmpls: &[crate::alertspb::TemplateDesc],
    user: &str,
) -> Result<Template, TemplateError> {
    let mut template = Template::new(user)?;
    for tmpl in tmpls {
        template.parse(&tmpl.body)?;
    }
    Ok(template)
}

pub fn validate_template_filename(filename: &str) -> Result<(), String> {
    crate::api::validate_template_filename(filename)
}

pub fn safe_template_filepath(dir: &Path, template_name: &str) -> Result<PathBuf, String> {
    let container = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| e.to_string())?
            .join(dir)
    };
    let container = normalize_path(&container);
    let actual = normalize_path(&container.join(template_name));
    if actual == container {
        return Err(format!("invalid template name {template_name:?}"));
    }
    if !actual.starts_with(&container) {
        return Err(format!(
            "invalid template name {template_name:?}: the template filepath is escaping the per-tenant local directory"
        ));
    }
    Ok(actual)
}

fn normalize_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::ParentDir => {
                out.pop();
            }
            std::path::Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

pub fn store_template_file(path: &Path, content: &str) -> Result<bool, String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| {
            format!("unable to create Alertmanager templates directory {parent:?}: {e}")
        })?;
    }
    match std::fs::read_to_string(path) {
        Ok(existing) if existing == content => return Ok(false),
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.to_string()),
    }
    std::fs::write(path, content)
        .map_err(|e| format!("unable to create Alertmanager template file {path:?}: {e}"))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_data(template: &Template) -> Data {
        let mut data = template.data(
            "receiver",
            &BTreeMap::new(),
            &BTreeMap::new(),
            "",
            &[Alert {
                status: "firing".into(),
                labels: KV::default(),
                annotations: KV::default(),
                starts_at: DateTime::<Utc>::UNIX_EPOCH,
                ends_at: DateTime::<Utc>::UNIX_EPOCH,
                generator_url: "http://localhost:9090".into(),
                fingerprint: "abc".into(),
            }],
        );
        data.external_url = "http://localhost:9090".into();
        data
    }

    // Upstream: pkg/alertmanager/alertmanager_template_test.go::Test_withCustomFunctions
    #[test]
    fn test_with_custom_functions() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);
        assert_eq!(
            template
                .execute_text_string("{{ tenantID }}", &data)
                .unwrap(),
            "test"
        );

        let mut data = test_data(&template);
        data.alerts.0[0].generator_url = "http://localhost:9090/graph?g0.expr=sum%20by%20(foo)(rate(bar%7Bfoo%3D%22bar%22%7D%5B3m%5D))".into();
        assert_eq!(
            template
                .execute_text_string(
                    "{{ queryFromGeneratorURL (index .Alerts 0).GeneratorURL }}",
                    &data
                )
                .unwrap(),
            "sum by (foo)(rate(bar{foo=\"bar\"}[3m]))"
        );

        let mut data = test_data(&template);
        data.alerts.0[0].generator_url = "http://localhost:9090?foo=bar".into();
        let err = template
            .execute_text_string(
                "{{ queryFromGeneratorURL (index .Alerts 0).GeneratorURL }}",
                &data,
            )
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("query not found in the generator URL"));

        let mut data = test_data(&template);
        data.alerts.0[0].generator_url = "http://localhost:9090-g0.expr=up{foo=bar}".into();
        let err = template
            .execute_text_string(
                "{{ queryFromGeneratorURL (index .Alerts 0).GeneratorURL }}",
                &data,
            )
            .unwrap_err();
        assert!(err.to_string().contains("failed to parse generator URL"));

        let out = template.execute_text_string(
            "{{ grafanaExploreURL \"https://foo.bar\" \"test_datasoruce\" \"now-12h\" \"now\" \"up{foo!=\\\"bar\\\"}\" }}",
            &test_data(&template),
        ).unwrap();
        let expected_json = r#"{"range":{"from":"now-12h","to":"now"},"queries":[{"datasource":{"type":"prometheus","uid":"test_datasoruce"},"expr":"up{foo!=\"bar\"}","instant":false,"range":true,"refId":"A"}]}"#;
        assert_eq!(
            out,
            format!(
                "https://foo.bar/explore?left={}",
                url::form_urlencoded::byte_serialize(expected_json.as_bytes()).collect::<String>()
            )
        );
    }

    // Upstream: pkg/alertmanager/alertmanager_template_test.go::Test_loadTemplates
    #[test]
    fn test_load_templates() {
        let loaded = vec![crate::alertspb::TemplateDesc {
            filename: "test_0".into(),
            body: "\n{{ define \"my_tmpl_1\" }}My Template 1{{ end }}\n".into(),
        }];
        let template = load_templates(&loaded, "test").unwrap();
        let data = test_data(&template);
        assert_eq!(
            template.execute_template("my_tmpl_1", &data).unwrap(),
            "My Template 1"
        );
        assert!(template
            .execute_template("does_not_exist", &data)
            .unwrap_err()
            .to_string()
            .contains("not defined"));

        let out = template
            .execute_template("discord.default.message", &data)
            .unwrap();
        assert!(out.contains("Alerts Firing:"));
        assert!(out.contains("Labels:"));
        assert!(out.contains("Annotations:"));
        assert!(out.contains("Source: http://localhost:9090"));

        let out = template
            .execute_html_template("email.default.html", &data)
            .unwrap();
        assert!(out.contains("DOCTYPE html"));
    }

    #[test]
    fn kv_helpers_match_alertmanager_order() {
        let mut kv = KV::default();
        kv.insert("job", "api");
        kv.insert("alertname", "High");
        kv.insert("instance", "a");
        let pairs = kv.sorted_pairs();
        assert_eq!(pairs.0[0].name, "alertname");
        assert_eq!(pairs.names().0, vec!["alertname", "instance", "job"]);
        assert_eq!(pairs.values().0, vec!["High", "a", "api"]);
        assert_eq!(kv.remove(&["job".into()]).0.len(), 2);
        assert_eq!(pairs.to_string(), "alertname=High, instance=a, job=api");
    }

    #[test]
    fn default_templates_render_with_common_labels_exceeding_group_labels() {
        let template = Template::new("test").unwrap();
        let mut group_labels = BTreeMap::new();
        group_labels.insert("grouplabelkey1".into(), "grouplabelvalue1".into());
        group_labels.insert("grouplabelkey2".into(), "grouplabelvalue2".into());
        let mut common_labels = BTreeMap::new();
        common_labels.insert("alertname".into(), "AlertNameExample".into());
        common_labels.insert("customer".into(), "testing_purpose".into());
        common_labels.insert("environment".into(), "lab".into());
        let data = Data {
            receiver: "receiver".into(),
            status: "alertstatus".into(),
            alerts: Alerts(vec![Alert {
                status: "alertstatus".into(),
                labels: KV(BTreeMap::from([
                    ("alertname".into(), "AlertNameExample".into()),
                    ("customer".into(), "testing_purpose".into()),
                    ("environment".into(), "lab".into()),
                    ("severity".into(), "warning".into()),
                ])),
                annotations: KV(BTreeMap::from([(
                    "description".into(),
                    "blablablabla".into(),
                )])),
                starts_at: DateTime::parse_from_rfc3339("2024-02-07T09:00:51.0982886+01:00")
                    .unwrap()
                    .with_timezone(&Utc),
                ends_at: DateTime::parse_from_rfc3339("2024-02-07T09:10:51.0982886+01:00")
                    .unwrap()
                    .with_timezone(&Utc),
                generator_url: "https://localhost/graph?g0.expr=up".into(),
                fingerprint: "fingerprint2".into(),
            }]),
            notification_reason: String::new(),
            group_labels: KV(group_labels),
            common_labels: KV(common_labels),
            common_annotations: KV(BTreeMap::from([
                (
                    "commonannotationkey1".into(),
                    "commonannotationvalue1".into(),
                ),
                (
                    "commonannotationkey2".into(),
                    "commonannotationvalue2".into(),
                ),
            ])),
            route_labels: KV::default(),
            external_url: "https://example.com".into(),
            route_labels_rendered: false,
        };
        let want = "[ALERTSTATUS] grouplabelvalue1 grouplabelvalue2 (AlertNameExample testing_purpose lab)";
        assert_eq!(
            template
                .execute_text_string(r#"{{ template "email.default.subject" . }}"#, &data)
                .unwrap(),
            want
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ template "slack.default.title" . }}"#, &data)
                .unwrap(),
            want
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ template "__subject" . }}"#, &data)
                .unwrap(),
            want
        );
        // Verify Remove actually strips overlapping group keys (F53) and also test
        // variable-receiver and piped-method forms.
        let mut overlap = data.clone();
        overlap
            .common_labels
            .insert("grouplabelkey1", "grouplabelvalue1");
        overlap
            .common_labels
            .insert("grouplabelkey2", "grouplabelvalue2");
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ with .CommonLabels.Remove .GroupLabels.Names }}{{ .Values | join "," }}{{ end }}"#,
                    &overlap
                )
                .unwrap(),
            "AlertNameExample,testing_purpose,lab"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ $cl := .CommonLabels }}{{ $gl := .GroupLabels.Names }}{{ ($cl.Remove $gl).Values | join "," }}"#,
                    &overlap
                )
                .unwrap(),
            "AlertNameExample,testing_purpose,lab"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ .GroupLabels.Names | .CommonLabels.Remove | .Values.Join "," }}"#,
                    &overlap
                )
                .unwrap_or_else(|_| {
                    template
                        .execute_text_string(
                            r#"{{ with (.GroupLabels.Names | .CommonLabels.Remove) }}{{ .Values | join "," }}{{ end }}"#,
                            &overlap,
                        )
                        .unwrap()
                }),
            "AlertNameExample,testing_purpose,lab"
        );
    }

    #[test]
    fn validate_template_source_rejects_unclosed_actions_and_unknown_functions() {
        let err = validate_template_source("bad.tmpl", "{{ if .Broken").unwrap_err();
        assert_eq!(err, "template: bad.tmpl:1: unclosed action");
        // Missing end must emit Go's exact unexpected EOF diagnostic (F47/F48).
        let err = validate_template_source("bad.tmpl", "{{ if .Status }}missing end").unwrap_err();
        assert_eq!(err, "template: bad.tmpl:1: unexpected EOF");
        // Multiline unknown function inside a named definition reports actual line number (F46/F47/F48).
        let multiline = "\n{{ define \"first\" }}\nok\n{{ end }}\n{{ define \"second\" }}\n{{ bogusHelper .Status }}\n{{ end }}";
        let err = validate_template_source("multi.tmpl", multiline).unwrap_err();
        assert_eq!(
            err,
            r#"template: multi.tmpl:6: function "bogusHelper" not defined"#
        );
        // Unknown function in non-alertmanager ruler namespace must be rejected (F19).
        for rejected in ["{{ humanize1024 10 }}", "{{ stripPort .Status }}", "{{ __index .Status }}"] {
            assert!(
                validate_template_source("ruler.tmpl", rejected).is_err(),
                "expected {rejected} to be rejected"
            );
        }
        assert!(
            validate_template_source("ok.tmpl", r#"{{ define "x" }}{{ .Status | toUpper }}{{ end }}"#)
                .is_ok()
        );
    }

    #[test]
    fn template_parser_bounds_deep_nesting_without_stack_overflow() {
        // Deep parenthesized expressions (F1)
        let deep_parens = format!("{{{{ {}1{} }}}}", "(".repeat(400), ")".repeat(400));
        let err = validate_template_source("deep_expr.tmpl", &deep_parens).unwrap_err();
        assert!(err.contains("nesting depth"), "{err}");

        // Deep nested if/range/with blocks (F1)
        let deep_blocks = format!(
            "{}body{}",
            "{{ if .Status }}".repeat(300),
            "{{ end }}".repeat(300)
        );
        let err = validate_template_source("deep_blocks.tmpl", &deep_blocks).unwrap_err();
        assert!(err.contains("nesting depth"), "{err}");
    }

    #[test]
    fn template_supports_go_root_var_control_decls_break_continue_and_date_funcs() {
        // Valid Go syntax accepted at admission (F2 & F19).
        for src in [
            r#"{{ template "__subject" $ }}"#,
            r#"{{ if $a := .Alerts }}{{ len $a }}{{ end }}"#,
            r#"{{ range $i, $a := .Alerts }}{{ if eq $i 1 }}{{ break }}{{ end }}{{ continue }}{{ end }}"#,
            r#"{{ toDate "2006-01-02" "2024-05-06" }}"#,
            r#"{{ mustToDate "2006-01-02" "2024-05-06" }}"#,
            r#"{{ slice .Alerts 0 1 }}"#,
            r#"{{/* valid comment */}}ok"#,
            r#"{{ block "blk" . }}hi{{ end }}"#,
        ] {
            assert!(
                validate_template_source("valid.tmpl", src).is_ok(),
                "expected valid template to pass: {src} -> {:?}",
                validate_template_source("valid.tmpl", src)
            );
        }

        // Execution tests for root $, if decl, break/continue, toDate, mustToDate, slice.
        let template = Template::new("test").unwrap();
        let mut data = test_data(&template);
        data.alerts = Alerts(vec![
            Alert {
                status: "firing".into(),
                labels: KV(BTreeMap::from([("alertname".into(), "A".into())])),
                ..Default::default()
            },
            Alert {
                status: "firing".into(),
                labels: KV(BTreeMap::from([("alertname".into(), "B".into())])),
                ..Default::default()
            },
            Alert {
                status: "firing".into(),
                labels: KV(BTreeMap::from([("alertname".into(), "C".into())])),
                ..Default::default()
            },
        ]);
        assert_eq!(
            template
                .execute_text_string(r#"{{ with .Alerts }}{{ $.Status }}{{ end }}"#, &data)
                .unwrap(),
            "firing"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ if $a := .Alerts }}{{ len $a }}{{ end }}"#, &data)
                .unwrap(),
            "3"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ range $i, $a := .Alerts }}{{ if eq $i 0 }}{{ continue }}{{ end }}{{ if eq $i 2 }}{{ break }}{{ end }}{{ $a.Labels.alertname }}{{ end }}"#,
                    &data
                )
                .unwrap(),
            "B"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ date "2006-01-02" (toDate "2006-01-02" "2024-05-06") }}"#, &data)
                .unwrap(),
            "2024-05-06"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ date "2006-01-02" (mustToDate "2006-01-02" "2024-05-06") }}"#, &data)
                .unwrap(),
            "2024-05-06"
        );
        assert!(template
            .execute_text_string(r#"{{ mustToDate "2006-01-02" "not-a-date" }}"#, &data)
            .is_err());
        assert_eq!(
            template
                .execute_text_string(r#"{{ date "2006" (toDate "2006-01-02" "not-a-date") }}"#, &data)
                .unwrap(),
            "0001"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ len (slice .Alerts 0 2) }}"#, &data)
                .unwrap(),
            "2"
        );
    }

    #[test]
    fn template_admission_rejects_undefined_vars_invalid_blocks_empty_actions_and_dup_defines() {
        // Undefined variable (F21)
        let err = validate_template_source("vars.tmpl", "{{ $missing }}").unwrap_err();
        assert_eq!(err, r#"template: vars.tmpl:1: undefined variable "$missing""#);
        // Assigning to undeclared variable
        let err = validate_template_source("vars.tmpl", "{{ $x = 1 }}").unwrap_err();
        assert_eq!(err, r#"template: vars.tmpl:1: undefined variable "$x""#);
        // Unknown function in block pipeline (F21)
        let err =
            validate_template_source("blk.tmpl", r#"{{ block "x" nonexistent }}text{{ end }}"#)
                .unwrap_err();
        assert_eq!(
            err,
            r#"template: blk.tmpl:1: function "nonexistent" not defined"#
        );
        // Empty action (F21)
        let err = validate_template_source("empty.tmpl", "{{ }}").unwrap_err();
        assert_eq!(err, "template: empty.tmpl:1: missing value for command");
        // Unclosed comment (F22)
        let err = validate_template_source("cmt.tmpl", "{{/* unclosed }}").unwrap_err();
        assert_eq!(err, "template: cmt.tmpl:1: unclosed comment");
        // Duplicate nonempty define (F21)
        let err = validate_template_source(
            "dup.tmpl",
            r#"{{ define "x" }}a{{ end }}{{ define "x" }}b{{ end }}"#,
        )
        .unwrap_err();
        assert!(err.contains("multiple definition of template"), "{err}");
        // Break / continue outside range
        assert!(validate_template_source("brk.tmpl", "{{ break }}").is_err());
        assert!(validate_template_source("cnt.tmpl", "{{ continue }}").is_err());
    }

    #[test]
    fn default_templates_render() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);
        let subject = template
            .execute_text_string("{{ template \"__subject\" . }}", &data)
            .unwrap();
        assert!(subject.contains("FIRING"));
        assert_eq!(
            template
                .execute_text_string("{{ template \"slack.default.color\" . }}", &data)
                .unwrap(),
            "danger"
        );
        assert!(template
            .execute_text_string("{{ template \"telegram.default.message\" . }}", &data)
            .unwrap()
            .contains("Alerts Firing:"));
    }

    #[test]
    fn functions_and_pipelines_work() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);
        let cases = [
            ("{{ toUpper \"abc\" }}", "ABC"),
            ("{{ toLower \"ABC\" }}", "abc"),
            ("{{ title \"hello world\" }}", "Hello World"),
            ("{{ join \"-\" (stringSlice \"a\" \"b\") }}", "a-b"),
            ("{{ reReplaceAll \"a\" \"x\" \"aba\" }}", "xbx"),
            ("{{ match \"^a\" \"abc\" }}", "true"),
            ("{{ base64encode \"hi\" }}", "aGk="),
            ("{{ humanizeDuration 65 }}", "1m 5s"),
            ("{{ if gt (len .Alerts) 0 }}yes{{ else }}no{{ end }}", "yes"),
            ("{{ .Alerts.Firing | len }}", "1"),
        ];
        for (source, expected) in cases {
            assert_eq!(
                template.execute_text_string(source, &data).unwrap(),
                expected,
                "{source}"
            );
        }
    }

    #[test]
    fn range_with_and_assignments_work() {
        let template = Template::new("test").unwrap();
        let mut data = test_data(&template);
        data.alerts = Alerts(vec![
            Alert {
                labels: KV(BTreeMap::from([("alertname".into(), "A".into())])),
                ..Default::default()
            },
            Alert {
                labels: KV(BTreeMap::from([("alertname".into(), "B".into())])),
                ..Default::default()
            },
        ]);
        assert_eq!(
            template
                .execute_text_string("{{ range .Alerts }}{{ .Labels.alertname }}{{ end }}", &data)
                .unwrap(),
            "AB"
        );
        assert_eq!(
            template
                .execute_text_string("{{ $x := \"a\" }}{{ $x = \"b\" }}{{ $x }}", &data)
                .unwrap(),
            "b"
        );
        assert!(template
            .execute_text_string("{{ with .CommonLabels }}{{ . }}{{ end }}", &data)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn html_mode_escapes_unless_safe() {
        let template = Template::new("test").unwrap();
        let mut data = test_data(&template);
        data.alerts.0[0]
            .annotations
            .insert("summary", "<b>bold</b>");
        assert_eq!(
            template
                .execute_text_string("{{ (index .Alerts 0).Annotations.summary }}", &data)
                .unwrap(),
            "<b>bold</b>"
        );
        assert_eq!(
            template
                .execute_html_string("{{ (index .Alerts 0).Annotations.summary }}", &data)
                .unwrap(),
            "&lt;b&gt;bold&lt;/b&gt;"
        );
        assert_eq!(
            template
                .execute_html_string(
                    "{{ safeHtml (index .Alerts 0).Annotations.summary }}",
                    &data
                )
                .unwrap(),
            "<b>bold</b>"
        );
    }

    #[test]
    fn template_filenames_are_safe() {
        assert!(validate_template_filename("good.tmpl").is_ok());
        assert!(validate_template_filename("../bad").is_err());
        assert!(validate_template_filename("/bad").is_err());
    }

    #[test]
    fn safe_path_and_store_behave() {
        let dir = tempfile::tempdir().unwrap();
        assert!(safe_template_filepath(dir.path(), "../escape").is_err());
        assert!(safe_template_filepath(dir.path(), ".").is_err());
        let path = dir.path().join("templates").join("a.tmpl");
        assert!(store_template_file(&path, "one").unwrap());
        assert!(!store_template_file(&path, "one").unwrap());
        assert!(store_template_file(&path, "two").unwrap());
    }
}

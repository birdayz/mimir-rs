//! Alert label/annotation template expansion.
//!
//! Ported from github.com/prometheus/prometheus/template/template.go
//! (Expander, funcMap, AlertTemplateData) and Go's text/template
//! (lexer, parser and executor), with `missingkey=zero`.

use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

use mimir_common::go_time::go_float_to_i64;
use thiserror::Error;

use super::gofmt::{
    duration_string, format_float, format_float_v, go_quote, query_escape, time_string,
};

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TemplateError {
    #[error("error parsing template {name}: {message}")]
    Parse { name: String, message: String },
    #[error("error executing template {name}: {message}")]
    Execute { name: String, message: String },
    #[error("panic expanding template {name}: {message}")]
    Panic { name: String, message: String },
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct AlertTemplateData {
    pub labels: BTreeMap<String, String>,
    pub external_labels: BTreeMap<String, String>,
    pub external_url: String,
    pub value: f64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct TemplateQuerySample {
    pub labels: BTreeMap<String, String>,
    pub value: f64,
}

/// Per-expansion context: the evaluation timestamp, the external URL, and
/// the results of every `query` call already executed.
#[derive(Clone, Debug, Default)]
pub struct TemplateContext {
    pub timestamp_ms: i64,
    pub external_url: String,
    pub query_results: HashMap<String, Result<Vec<TemplateQuerySample>, String>>,
}

/// The outcome of one expansion attempt. `NeedQuery` asks the caller to run
/// the PromQL query, store its result in the context, and expand again.
#[derive(Clone, Debug, PartialEq)]
pub enum Expansion {
    Done(Result<String, TemplateError>),
    NeedQuery(String),
}

pub const ALERT_TEMPLATE_DEFS: &str = "{{$labels := .Labels}}{{$externalLabels := .ExternalLabels}}{{$externalURL := .ExternalURL}}{{$value := .Value}}";

/// Expands an alert label/annotation template as AlertingRule.Eval does:
/// the convenience variable definitions are prepended and `query` fails.
pub fn expand_template(
    text: &str,
    data: &AlertTemplateData,
    name: &str,
) -> Result<String, TemplateError> {
    let ctx = TemplateContext {
        external_url: data.external_url.clone(),
        ..Default::default()
    };
    match expand_alert_template(text, data, name, &ctx, false) {
        Expansion::Done(result) => result,
        Expansion::NeedQuery(q) => Err(TemplateError::Execute {
            name: name.to_string(),
            message: format!("query {q:?} is not supported in this context"),
        }),
    }
}

pub fn expand_alert_template(
    text: &str,
    data: &AlertTemplateData,
    name: &str,
    ctx: &TemplateContext,
    allow_query: bool,
) -> Expansion {
    let full = format!("{ALERT_TEMPLATE_DEFS}{text}");
    let root = V::Struct(Rc::new(vec![
        ("Labels", V::StrMap(Rc::new(data.labels.clone()))),
        (
            "ExternalLabels",
            V::StrMap(Rc::new(data.external_labels.clone())),
        ),
        ("ExternalURL", V::Str(data.external_url.clone())),
        ("Value", V::Float(data.value)),
    ]));
    expand_text(&full, name, root, ctx, allow_query)
}

pub fn parse_alert_template_test(text: &str, rule_name: &str) -> Result<(), TemplateError> {
    let full = format!("{ALERT_TEMPLATE_DEFS}{text}");
    let name = format!("__alert_{rule_name}");
    match parse(&full) {
        Ok(_) => Ok(()),
        Err(e) => Err(TemplateError::Parse {
            message: format!("template: {name}:{}: {}", line_of(&full, e.pos), e.msg),
            name,
        }),
    }
}

fn expand_text(
    text: &str,
    name: &str,
    root: V,
    ctx: &TemplateContext,
    allow_query: bool,
) -> Expansion {
    let tree = match parse(text) {
        Ok(tree) => tree,
        Err(e) => {
            return Expansion::Done(Err(TemplateError::Parse {
                name: name.to_string(),
                message: format!("template: {name}:{}: {}", line_of(text, e.pos), e.msg),
            }))
        }
    };
    let mut state = State {
        text,
        name,
        vars: vec![("$".to_string(), root.clone())],
        out: String::new(),
        ctx,
        allow_query,
        defs: &tree.defs,
        depth: 0,
    };
    match state.exec_list(&tree.root, &root) {
        Ok(_) => Expansion::Done(Ok(state.out)),
        Err(ExecErr::NeedQuery(q)) => Expansion::NeedQuery(q),
        Err(ExecErr::Panic(msg)) => Expansion::Done(Err(TemplateError::Panic {
            name: name.to_string(),
            message: msg,
        })),
        Err(ExecErr::Msg { pos, at, msg, tmpl }) => {
            let (line, col) = line_col(text, pos);
            let tmpl = tmpl.as_deref().unwrap_or(name);
            Expansion::Done(Err(TemplateError::Execute {
                name: name.to_string(),
                message: format!(
                    "template: {name}:{line}:{col}: executing {tmpl:?} at <{at}>: {msg}"
                ),
            }))
        }
    }
}

fn line_of(text: &str, pos: usize) -> usize {
    1 + text[..pos.min(text.len())].matches('\n').count()
}

fn line_col(text: &str, pos: usize) -> (usize, usize) {
    let pos = pos.min(text.len());
    let line = line_of(text, pos);
    let col = pos - text[..pos].rfind('\n').map(|i| i + 1).unwrap_or(0);
    (line, col)
}

// ---------------------------------------------------------------------------
// Lexer

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Text(String),
    Left,
    Right,
    Space,
    Ident(String),
    Field(String),
    Var(String),
    Dot,
    Str(String),
    Char(i64),
    Number(String),
    Bool(bool),
    Nil,
    Pipe,
    LParen,
    RParen,
    Declare,
    Assign,
    Comma,
}

#[derive(Clone, Debug)]
struct Item {
    tok: Tok,
    pos: usize,
}

struct ParseErr {
    pos: usize,
    msg: String,
}

fn perr<T>(pos: usize, msg: impl Into<String>) -> Result<T, ParseErr> {
    Err(ParseErr {
        pos,
        msg: msg.into(),
    })
}

fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\r' | b'\n')
}

fn is_alnum(c: char) -> bool {
    c == '_' || c.is_alphanumeric()
}

fn lex(s: &str) -> Result<Vec<Item>, ParseErr> {
    let b = s.as_bytes();
    let mut items = Vec::new();
    let mut pos = 0usize;
    let mut trim_next = false;
    loop {
        let rest = &s[pos..];
        let Some(idx) = rest.find("{{") else {
            let mut text = rest;
            if trim_next {
                text = text.trim_start_matches([' ', '\t', '\r', '\n']);
            }
            if !text.is_empty() {
                items.push(Item {
                    tok: Tok::Text(text.to_string()),
                    pos,
                });
            }
            break;
        };
        let start = pos + idx;
        let mut text = &s[pos..start];
        if trim_next {
            text = text.trim_start_matches([' ', '\t', '\r', '\n']);
        }
        let left_trim = b.len() >= start + 4 && b[start + 2] == b'-' && is_space(b[start + 3]);
        if left_trim {
            text = text.trim_end_matches([' ', '\t', '\r', '\n']);
        }
        if !text.is_empty() {
            items.push(Item {
                tok: Tok::Text(text.to_string()),
                pos,
            });
        }
        let mut p = start + 2 + if left_trim { 2 } else { 0 };
        trim_next = false;
        if s[p..].starts_with("/*") {
            let Some(end) = s[p + 2..].find("*/") else {
                return perr(start, "unclosed comment");
            };
            p = p + 2 + end + 2;
            if s[p..].starts_with(" -}}")
                || s[p..].starts_with("\t-}}")
                || s[p..].starts_with("\n-}}")
                || s[p..].starts_with("\r-}}")
            {
                trim_next = true;
                p += 4;
            } else if s[p..].starts_with("}}") {
                p += 2;
            } else {
                return perr(start, "comment ends before closing delimiter");
            }
            pos = p;
            continue;
        }
        items.push(Item {
            tok: Tok::Left,
            pos: start,
        });
        loop {
            if p >= b.len() {
                return perr(start, "unclosed action");
            }
            let c = b[p];
            if s[p..].starts_with("}}") {
                items.push(Item {
                    tok: Tok::Right,
                    pos: p,
                });
                p += 2;
                break;
            }
            if is_space(c) {
                let sp = p;
                while p < b.len() && is_space(b[p]) {
                    p += 1;
                }
                if s[p..].starts_with("-}}") {
                    items.push(Item {
                        tok: Tok::Right,
                        pos: p,
                    });
                    p += 3;
                    trim_next = true;
                    break;
                }
                items.push(Item {
                    tok: Tok::Space,
                    pos: sp,
                });
                continue;
            }
            let tp = p;
            match c {
                b'|' => {
                    items.push(Item {
                        tok: Tok::Pipe,
                        pos: tp,
                    });
                    p += 1;
                }
                b'(' => {
                    items.push(Item {
                        tok: Tok::LParen,
                        pos: tp,
                    });
                    p += 1;
                }
                b')' => {
                    items.push(Item {
                        tok: Tok::RParen,
                        pos: tp,
                    });
                    p += 1;
                }
                b',' => {
                    items.push(Item {
                        tok: Tok::Comma,
                        pos: tp,
                    });
                    p += 1;
                }
                b':' => {
                    if b.get(p + 1) == Some(&b'=') {
                        items.push(Item {
                            tok: Tok::Declare,
                            pos: tp,
                        });
                        p += 2;
                    } else {
                        return perr(tp, "expected :=");
                    }
                }
                b'=' => {
                    items.push(Item {
                        tok: Tok::Assign,
                        pos: tp,
                    });
                    p += 1;
                }
                b'"' => {
                    let (value, np) = lex_quote(s, p)?;
                    items.push(Item {
                        tok: Tok::Str(value),
                        pos: tp,
                    });
                    p = np;
                }
                b'`' => {
                    let Some(end) = s[p + 1..].find('`') else {
                        return perr(tp, "unterminated raw quoted string");
                    };
                    items.push(Item {
                        tok: Tok::Str(s[p + 1..p + 1 + end].to_string()),
                        pos: tp,
                    });
                    p = p + 1 + end + 1;
                }
                b'\'' => {
                    let (value, np) = lex_char(s, p)?;
                    items.push(Item {
                        tok: Tok::Char(value),
                        pos: tp,
                    });
                    p = np;
                }
                b'$' => {
                    let mut q = p + 1;
                    while let Some(ch) = s[q..].chars().next() {
                        if !is_alnum(ch) {
                            break;
                        }
                        q += ch.len_utf8();
                    }
                    items.push(Item {
                        tok: Tok::Var(s[p..q].to_string()),
                        pos: tp,
                    });
                    p = q;
                }
                b'.' => {
                    if b.get(p + 1).is_some_and(|d| d.is_ascii_digit()) {
                        let np = lex_number(s, p);
                        items.push(Item {
                            tok: Tok::Number(s[p..np].to_string()),
                            pos: tp,
                        });
                        p = np;
                    } else {
                        let mut q = p + 1;
                        while let Some(ch) = s[q..].chars().next() {
                            if !is_alnum(ch) {
                                break;
                            }
                            q += ch.len_utf8();
                        }
                        if q == p + 1 {
                            items.push(Item {
                                tok: Tok::Dot,
                                pos: tp,
                            });
                        } else {
                            items.push(Item {
                                tok: Tok::Field(s[p + 1..q].to_string()),
                                pos: tp,
                            });
                        }
                        p = q;
                    }
                }
                b'+' | b'-' | b'0'..=b'9' => {
                    let np = lex_number(s, p);
                    if np == p || (np == p + 1 && !c.is_ascii_digit()) {
                        return perr(tp, format!("unexpected {:?} in command", c as char));
                    }
                    items.push(Item {
                        tok: Tok::Number(s[p..np].to_string()),
                        pos: tp,
                    });
                    p = np;
                }
                _ => {
                    let ch = s[p..].chars().next().unwrap_or(' ');
                    if is_alnum(ch) {
                        let mut q = p;
                        while let Some(ch) = s[q..].chars().next() {
                            if !is_alnum(ch) {
                                break;
                            }
                            q += ch.len_utf8();
                        }
                        let word = &s[p..q];
                        let tok = match word {
                            "true" => Tok::Bool(true),
                            "false" => Tok::Bool(false),
                            "nil" => Tok::Nil,
                            _ => Tok::Ident(word.to_string()),
                        };
                        items.push(Item { tok, pos: tp });
                        p = q;
                    } else {
                        return perr(tp, format!("unrecognized character in action: {ch:?}"));
                    }
                }
            }
        }
        pos = p;
    }
    Ok(items)
}

fn lex_number(s: &str, start: usize) -> usize {
    let b = s.as_bytes();
    let mut p = start;
    if p < b.len() && (b[p] == b'+' || b[p] == b'-') {
        p += 1;
    }
    let hex = s[p..].starts_with("0x") || s[p..].starts_with("0X");
    if hex {
        p += 2;
        while p < b.len() && (b[p].is_ascii_hexdigit() || b[p] == b'_') {
            p += 1;
        }
        return p;
    }
    while p < b.len() && (b[p].is_ascii_digit() || b[p] == b'_') {
        p += 1;
    }
    if p < b.len() && b[p] == b'.' {
        p += 1;
        while p < b.len() && (b[p].is_ascii_digit() || b[p] == b'_') {
            p += 1;
        }
    }
    if p < b.len() && (b[p] == b'e' || b[p] == b'E') {
        let mut q = p + 1;
        if q < b.len() && (b[q] == b'+' || b[q] == b'-') {
            q += 1;
        }
        if q < b.len() && b[q].is_ascii_digit() {
            p = q;
            while p < b.len() && b[p].is_ascii_digit() {
                p += 1;
            }
        }
    }
    p
}

fn lex_escape(
    chars: &mut std::iter::Peekable<std::str::CharIndices<'_>>,
    out: &mut String,
    pos: usize,
) -> Result<(), ParseErr> {
    let Some((_, e)) = chars.next() else {
        return perr(pos, "unterminated quoted string");
    };
    match e {
        'n' => out.push('\n'),
        't' => out.push('\t'),
        'r' => out.push('\r'),
        'a' => out.push('\u{7}'),
        'b' => out.push('\u{8}'),
        'f' => out.push('\u{c}'),
        'v' => out.push('\u{b}'),
        '\\' => out.push('\\'),
        '"' => out.push('"'),
        '\'' => out.push('\''),
        'x' | 'u' | 'U' => {
            let n = match e {
                'x' => 2,
                'u' => 4,
                _ => 8,
            };
            let mut hex = String::new();
            for _ in 0..n {
                match chars.next() {
                    Some((_, h)) if h.is_ascii_hexdigit() => hex.push(h),
                    _ => return perr(pos, "invalid syntax"),
                }
            }
            let code = u32::from_str_radix(&hex, 16).map_err(|_| ParseErr {
                pos,
                msg: "invalid syntax".into(),
            })?;
            out.push(char::from_u32(code).unwrap_or('\u{FFFD}'));
        }
        '0'..='7' => {
            let mut oct = String::from(e);
            for _ in 0..2 {
                match chars.next() {
                    Some((_, h)) if ('0'..='7').contains(&h) => oct.push(h),
                    _ => return perr(pos, "invalid syntax"),
                }
            }
            let code = u32::from_str_radix(&oct, 8).unwrap_or(0xFFFD);
            out.push(char::from_u32(code).unwrap_or('\u{FFFD}'));
        }
        _ => return perr(pos, "invalid syntax"),
    }
    Ok(())
}

fn lex_quote(s: &str, start: usize) -> Result<(String, usize), ParseErr> {
    let mut out = String::new();
    let mut chars = s[start + 1..].char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        match c {
            '"' => return Ok((out, start + 1 + i + 1)),
            '\\' => lex_escape(&mut chars, &mut out, start)?,
            '\n' => return perr(start, "unterminated quoted string"),
            c => out.push(c),
        }
    }
    perr(start, "unterminated quoted string")
}

fn lex_char(s: &str, start: usize) -> Result<(i64, usize), ParseErr> {
    let mut out = String::new();
    let mut chars = s[start + 1..].char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        match c {
            '\'' => {
                let mut it = out.chars();
                return match (it.next(), it.next()) {
                    (Some(ch), None) => Ok((ch as i64, start + 1 + i + 1)),
                    _ => perr(start, "malformed character constant"),
                };
            }
            '\\' => lex_escape(&mut chars, &mut out, start)?,
            '\n' => return perr(start, "unterminated character constant"),
            c => out.push(c),
        }
    }
    perr(start, "unterminated character constant")
}

// ---------------------------------------------------------------------------
// Parser

#[derive(Clone, Debug)]
enum Node {
    Text(String),
    Action(Pipe),
    If(Pipe, Vec<Node>, Option<Vec<Node>>),
    Range(Pipe, Vec<Node>, Option<Vec<Node>>),
    With(Pipe, Vec<Node>, Option<Vec<Node>>),
    Break,
    Continue,
    Template(usize, String, Option<Pipe>),
}

struct Tree {
    root: Vec<Node>,
    defs: HashMap<String, Vec<Node>>,
}

const MAX_PARSE_DEPTH: usize = 100;
const MAX_EXEC_DEPTH: usize = 200;

#[derive(Clone, Debug)]
struct Pipe {
    pos: usize,
    decl: Vec<String>,
    assign: bool,
    cmds: Vec<Cmd>,
}

#[derive(Clone, Debug)]
struct Cmd {
    args: Vec<Arg>,
}

#[derive(Clone, Debug)]
enum Num {
    Int(i64),
    Float(f64),
}

#[derive(Clone, Debug)]
enum ArgKind {
    Dot,
    Nil,
    Bool(bool),
    Num(Num, String),
    Str(String),
    Field(Vec<String>),
    Var(String, Vec<String>),
    Ident(String),
    Pipe(Box<Pipe>, Vec<String>),
}

#[derive(Clone, Debug)]
struct Arg {
    pos: usize,
    kind: ArgKind,
}

impl Arg {
    fn display(&self) -> String {
        match &self.kind {
            ArgKind::Dot => ".".into(),
            ArgKind::Nil => "nil".into(),
            ArgKind::Bool(b) => b.to_string(),
            ArgKind::Num(_, text) => text.clone(),
            ArgKind::Str(s) => go_quote(s),
            ArgKind::Field(chain) => chain.iter().map(|f| format!(".{f}")).collect(),
            ArgKind::Var(name, chain) => {
                let mut s = name.clone();
                for f in chain {
                    s.push('.');
                    s.push_str(f);
                }
                s
            }
            ArgKind::Ident(name) => name.clone(),
            ArgKind::Pipe(_, chain) => {
                let mut s = "(...)".to_string();
                for f in chain {
                    s.push('.');
                    s.push_str(f);
                }
                s
            }
        }
    }
}

enum Term {
    End,
    Else(Option<(String, usize)>),
    Eof,
}

const FUNCS: &[&str] = &[
    "and",
    "or",
    "not",
    "len",
    "index",
    "slice",
    "print",
    "printf",
    "println",
    "html",
    "js",
    "urlquery",
    "eq",
    "ne",
    "lt",
    "le",
    "gt",
    "ge",
    "call",
    "query",
    "first",
    "label",
    "value",
    "strvalue",
    "args",
    "reReplaceAll",
    "safeHtml",
    "match",
    "title",
    "toUpper",
    "toLower",
    "graphLink",
    "tableLink",
    "sortByLabel",
    "stripPort",
    "stripDomain",
    "humanize",
    "humanize1024",
    "humanizeDuration",
    "humanizePercentage",
    "humanizeTimestamp",
    "toTime",
    "toDuration",
    "now",
    "pathPrefix",
    "externalURL",
    "parseDuration",
    "urlQueryEscape",
];

struct Parser {
    items: Vec<Item>,
    i: usize,
    end_pos: usize,
    vars: Vec<String>,
    range_depth: usize,
    depth: usize,
    defs: HashMap<String, Vec<Node>>,
}

fn parse(text: &str) -> Result<Tree, ParseErr> {
    let items = lex(text)?;
    let mut p = Parser {
        items,
        i: 0,
        end_pos: text.len(),
        vars: vec!["$".into()],
        range_depth: 0,
        depth: 0,
        defs: HashMap::new(),
    };
    let (nodes, term) = p.list()?;
    match term {
        Term::Eof => Ok(Tree {
            root: nodes,
            defs: p.defs,
        }),
        Term::End => perr(p.last_pos(), "unexpected {{end}}"),
        Term::Else(_) => perr(p.last_pos(), "unexpected {{else}}"),
    }
}

impl Parser {
    fn last_pos(&self) -> usize {
        self.items
            .get(self.i.saturating_sub(1))
            .map(|i| i.pos)
            .unwrap_or(self.end_pos)
    }

    fn peek(&self) -> Option<&Tok> {
        self.items.get(self.i).map(|i| &i.tok)
    }

    fn peek_pos(&self) -> usize {
        self.items
            .get(self.i)
            .map(|i| i.pos)
            .unwrap_or(self.end_pos)
    }

    fn next(&mut self) -> Option<Item> {
        let item = self.items.get(self.i).cloned();
        self.i += 1;
        item
    }

    fn skip_space(&mut self) {
        while self.peek() == Some(&Tok::Space) {
            self.i += 1;
        }
    }

    fn expect_right(&mut self, ctx: &str) -> Result<(), ParseErr> {
        self.skip_space();
        match self.next() {
            Some(Item {
                tok: Tok::Right, ..
            }) => Ok(()),
            Some(item) => perr(item.pos, format!("unexpected {:?} in {ctx}", item.tok)),
            None => perr(self.end_pos, "unclosed action"),
        }
    }

    fn list(&mut self) -> Result<(Vec<Node>, Term), ParseErr> {
        let mut nodes = Vec::new();
        loop {
            let Some(item) = self.next() else {
                return Ok((nodes, Term::Eof));
            };
            match item.tok {
                Tok::Text(t) => nodes.push(Node::Text(t)),
                Tok::Left => {
                    self.skip_space();
                    let kw_pos = self.peek_pos();
                    let kw = match self.peek() {
                        Some(Tok::Ident(k)) => Some(k.clone()),
                        _ => None,
                    };
                    match kw.as_deref() {
                        Some("end") => {
                            self.i += 1;
                            self.expect_right("end")?;
                            return Ok((nodes, Term::End));
                        }
                        Some("else") => {
                            self.i += 1;
                            self.skip_space();
                            if let Some(Tok::Ident(k)) = self.peek().cloned() {
                                if k == "if" || k == "with" {
                                    let pos = self.peek_pos();
                                    self.i += 1;
                                    return Ok((nodes, Term::Else(Some((k, pos)))));
                                }
                            }
                            self.expect_right("else")?;
                            return Ok((nodes, Term::Else(None)));
                        }
                        Some("if") | Some("with") | Some("range") => {
                            self.i += 1;
                            let kw = kw.unwrap_or_default();
                            nodes.push(self.control(&kw, kw_pos)?);
                        }
                        Some("break") | Some("continue") => {
                            self.i += 1;
                            if self.range_depth == 0 {
                                return perr(
                                    kw_pos,
                                    format!(
                                        "{{{{{}}}}} outside {{{{range}}}}",
                                        kw.clone().unwrap_or_default()
                                    ),
                                );
                            }
                            self.expect_right(kw.as_deref().unwrap_or(""))?;
                            if kw.as_deref() == Some("break") {
                                nodes.push(Node::Break);
                            } else {
                                nodes.push(Node::Continue);
                            }
                        }
                        Some("define") if self.depth == 0 => {
                            self.i += 1;
                            self.definition(kw_pos)?;
                        }
                        Some("template") => {
                            self.i += 1;
                            nodes.push(self.template_call(kw_pos)?);
                        }
                        Some("block") => {
                            self.i += 1;
                            nodes.push(self.block(kw_pos)?);
                        }
                        Some("define") => {
                            return perr(kw_pos, "unexpected <define> in command");
                        }
                        _ => {
                            let pipe = self.pipeline("command", true)?;
                            nodes.push(Node::Action(pipe));
                        }
                    }
                }
                other => return perr(item.pos, format!("unexpected {other:?}")),
            }
        }
    }

    fn enter(&mut self, pos: usize) -> Result<(), ParseErr> {
        if self.depth >= MAX_PARSE_DEPTH {
            return perr(
                pos,
                format!("exceeded maximum template depth ({MAX_PARSE_DEPTH})"),
            );
        }
        self.depth += 1;
        Ok(())
    }

    fn string_arg(&mut self, ctx: &str) -> Result<String, ParseErr> {
        self.skip_space();
        match self.next() {
            Some(Item {
                tok: Tok::Str(s), ..
            }) => Ok(s),
            Some(item) => perr(item.pos, format!("unexpected {:?} in {ctx}", item.tok)),
            None => perr(self.end_pos, "unexpected EOF"),
        }
    }

    fn body(&mut self, ctx: &str, pos: usize) -> Result<Vec<Node>, ParseErr> {
        let saved_vars = std::mem::replace(&mut self.vars, vec!["$".to_string()]);
        let saved_range = std::mem::replace(&mut self.range_depth, 0);
        self.enter(pos)?;
        let result = self.list();
        self.depth -= 1;
        self.vars = saved_vars;
        self.range_depth = saved_range;
        match result? {
            (nodes, Term::End) => Ok(nodes),
            (_, Term::Eof) => perr(pos, "unexpected EOF"),
            (_, Term::Else(_)) => {
                perr(self.last_pos(), format!("unexpected {{{{else}}}} in {ctx}"))
            }
        }
    }

    fn add_def(&mut self, pos: usize, name: String, body: Vec<Node>) -> Result<(), ParseErr> {
        let empty = |nodes: &[Node]| {
            nodes.iter().all(|n| match n {
                Node::Text(t) => t.trim().is_empty(),
                _ => false,
            })
        };
        match self.defs.get(&name) {
            Some(existing) if !empty(existing) => {
                if !empty(&body) {
                    return perr(
                        pos,
                        format!(
                            "template: multiple definition of template {}",
                            go_quote(&name)
                        ),
                    );
                }
            }
            _ => {
                self.defs.insert(name, body);
            }
        }
        Ok(())
    }

    fn definition(&mut self, pos: usize) -> Result<(), ParseErr> {
        let name = self.string_arg("define clause")?;
        self.expect_right("define clause")?;
        let body = self.body("define clause", pos)?;
        self.add_def(pos, name, body)
    }

    fn template_call(&mut self, pos: usize) -> Result<Node, ParseErr> {
        let name = self.string_arg("template clause")?;
        self.skip_space();
        if self.peek() == Some(&Tok::Right) {
            self.i += 1;
            return Ok(Node::Template(pos, name, None));
        }
        let vars_mark = self.vars.len();
        let pipe = self.pipeline("template clause", false)?;
        self.vars.truncate(vars_mark);
        Ok(Node::Template(pos, name, Some(pipe)))
    }

    fn block(&mut self, pos: usize) -> Result<Node, ParseErr> {
        let name = self.string_arg("block clause")?;
        let vars_mark = self.vars.len();
        let pipe = self.pipeline("block clause", false)?;
        self.vars.truncate(vars_mark);
        let body = self.body("block clause", pos)?;
        self.add_def(pos, name.clone(), body)?;
        Ok(Node::Template(pos, name, Some(pipe)))
    }

    fn control(&mut self, kw: &str, pos: usize) -> Result<Node, ParseErr> {
        self.enter(pos)?;
        let node = self.control_inner(kw, pos);
        self.depth -= 1;
        node
    }

    fn control_inner(&mut self, kw: &str, pos: usize) -> Result<Node, ParseErr> {
        let vars_mark = self.vars.len();
        let pipe = self.pipeline(kw, kw == "range")?;
        if kw == "range" {
            self.range_depth += 1;
        }
        let list = self.list();
        if kw == "range" {
            self.range_depth -= 1;
        }
        let (list, term) = list?;
        let else_list = match term {
            Term::End => None,
            Term::Eof => return perr(pos, "unexpected EOF"),
            Term::Else(None) => {
                let (else_list, term) = self.list()?;
                match term {
                    Term::End => Some(else_list),
                    Term::Eof => return perr(pos, "unexpected EOF"),
                    Term::Else(_) => return perr(self.last_pos(), "expected end; found {{else}}"),
                }
            }
            Term::Else(Some((nested, npos))) => {
                if kw == "range" || nested != kw {
                    return perr(npos, format!("unexpected {nested} in else"));
                }
                let node = self.control(&nested, npos)?;
                Some(vec![node])
            }
        };
        self.vars.truncate(vars_mark);
        Ok(match kw {
            "if" => Node::If(pipe, list, else_list),
            "with" => Node::With(pipe, list, else_list),
            _ => Node::Range(pipe, list, else_list),
        })
    }

    fn pipeline(&mut self, ctx: &str, allow_decl: bool) -> Result<Pipe, ParseErr> {
        self.skip_space();
        let pos = self.peek_pos();
        let mut decl = Vec::new();
        let mut assign = false;
        if let Some(Tok::Var(name)) = self.peek().cloned() {
            let save = self.i;
            self.i += 1;
            self.skip_space();
            match self.peek().cloned() {
                Some(Tok::Declare) | Some(Tok::Assign) => {
                    assign = self.peek() == Some(&Tok::Assign);
                    self.i += 1;
                    decl.push(name);
                }
                Some(Tok::Comma) if allow_decl && ctx == "range" => {
                    self.i += 1;
                    self.skip_space();
                    match (self.next(), {
                        self.skip_space();
                        self.next()
                    }) {
                        (
                            Some(Item {
                                tok: Tok::Var(second),
                                ..
                            }),
                            Some(Item { tok, pos: tpos }),
                        ) if tok == Tok::Declare || tok == Tok::Assign => {
                            assign = tok == Tok::Assign;
                            decl.push(name);
                            decl.push(second);
                            let _ = tpos;
                        }
                        _ => return perr(pos, "range can only initialize variables"),
                    }
                }
                _ => self.i = save,
            }
        }
        if assign {
            for name in &decl {
                if !self.vars.contains(name) {
                    return perr(pos, format!("undefined variable {name:?}"));
                }
            }
        }
        let mut cmds = Vec::new();
        loop {
            self.skip_space();
            match self.peek() {
                Some(Tok::Right) => {
                    if ctx != "paren" {
                        self.i += 1;
                        break;
                    }
                    return perr(self.peek_pos(), "unclosed left paren");
                }
                Some(Tok::RParen) => {
                    if ctx == "paren" {
                        self.i += 1;
                        break;
                    }
                    return perr(self.peek_pos(), "unexpected right paren");
                }
                None => return perr(self.end_pos, "unclosed action"),
                _ => {}
            }
            let cmd = self.command()?;
            cmds.push(cmd);
            self.skip_space();
            if self.peek() == Some(&Tok::Pipe) {
                self.i += 1;
                continue;
            }
        }
        if cmds.is_empty() {
            return perr(pos, format!("missing value for {ctx}"));
        }
        for (i, cmd) in cmds.iter().enumerate().skip(1) {
            if matches!(
                cmd.args[0].kind,
                ArgKind::Bool(_) | ArgKind::Dot | ArgKind::Nil | ArgKind::Num(..) | ArgKind::Str(_)
            ) {
                return perr(
                    cmd.args[0].pos,
                    format!("non executable command in pipeline stage {}", i + 1),
                );
            }
        }
        if !assign {
            for name in &decl {
                self.vars.push(name.clone());
            }
        }
        Ok(Pipe {
            pos,
            decl,
            assign,
            cmds,
        })
    }

    fn command(&mut self) -> Result<Cmd, ParseErr> {
        let pos = self.peek_pos();
        let mut args = Vec::new();
        loop {
            self.skip_space();
            match self.peek() {
                Some(Tok::Right) | Some(Tok::RParen) | Some(Tok::Pipe) | None => break,
                _ => {}
            }
            args.push(self.operand()?);
            match self.peek() {
                Some(Tok::Space) | Some(Tok::Right) | Some(Tok::RParen) | Some(Tok::Pipe) => {}
                Some(other) => {
                    return perr(self.peek_pos(), format!("unexpected {other:?} in operand"))
                }
                None => {}
            }
        }
        if args.is_empty() {
            return perr(pos, "empty command");
        }
        Ok(Cmd { args })
    }

    fn operand(&mut self) -> Result<Arg, ParseErr> {
        let Some(item) = self.next() else {
            return perr(self.end_pos, "unexpected EOF");
        };
        let pos = item.pos;
        let mut kind = match item.tok {
            Tok::Dot => ArgKind::Dot,
            Tok::Nil => ArgKind::Nil,
            Tok::Bool(b) => ArgKind::Bool(b),
            Tok::Str(s) => ArgKind::Str(s),
            Tok::Char(c) => ArgKind::Num(Num::Int(c), c.to_string()),
            Tok::Number(text) => ArgKind::Num(
                parse_num(&text).ok_or_else(|| ParseErr {
                    pos,
                    msg: format!("bad number syntax: {text:?}"),
                })?,
                text,
            ),
            Tok::Field(name) => ArgKind::Field(vec![name]),
            Tok::Var(name) => {
                if !self.vars.contains(&name) {
                    return perr(pos, format!("undefined variable {name:?}"));
                }
                ArgKind::Var(name, Vec::new())
            }
            Tok::Ident(name) => {
                if !FUNCS.contains(&name.as_str()) {
                    return perr(pos, format!("function {name:?} not defined"));
                }
                ArgKind::Ident(name)
            }
            Tok::LParen => {
                self.enter(pos)?;
                let pipe = self.pipeline("paren", false);
                self.depth -= 1;
                ArgKind::Pipe(Box::new(pipe?), Vec::new())
            }
            other => return perr(pos, format!("unexpected {other:?} in operand")),
        };
        while let Some(Tok::Field(name)) = self.peek().cloned() {
            self.i += 1;
            match &mut kind {
                ArgKind::Field(chain) | ArgKind::Var(_, chain) | ArgKind::Pipe(_, chain) => {
                    chain.push(name)
                }
                _ => return perr(pos, format!("unexpected . after term {:?}", name)),
            }
        }
        Ok(Arg { pos, kind })
    }
}

fn parse_num(text: &str) -> Option<Num> {
    let clean = text.replace('_', "");
    let (neg, body) = match clean.strip_prefix('-') {
        Some(b) => (true, b.to_string()),
        None => (false, clean.trim_start_matches('+').to_string()),
    };
    if let Some(hex) = body.strip_prefix("0x").or_else(|| body.strip_prefix("0X")) {
        let v = i64::from_str_radix(hex, 16).ok()?;
        return Some(Num::Int(if neg { -v } else { v }));
    }
    if !body.contains(['.', 'e', 'E']) {
        if let Ok(v) = body.parse::<i64>() {
            return Some(Num::Int(if neg { -v } else { v }));
        }
    }
    let v: f64 = body.parse().ok()?;
    Some(Num::Float(if neg { -v } else { v }))
}

// ---------------------------------------------------------------------------
// Values and execution

#[derive(Clone, Debug)]
enum V {
    Nil,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Html(String),
    StrMap(Rc<BTreeMap<String, String>>),
    AnyMap(Rc<BTreeMap<String, V>>),
    Sample(Rc<TemplateQuerySample>),
    Samples(Rc<Vec<Rc<TemplateQuerySample>>>),
    Time(i64),
    Duration(i64),
    Struct(Rc<Vec<(&'static str, V)>>),
}

impl V {
    fn type_name(&self) -> &'static str {
        match self {
            V::Nil => "<nil>",
            V::Bool(_) => "bool",
            V::Int(_) => "int",
            V::Float(_) => "float64",
            V::Str(_) => "string",
            V::Html(_) => "template.HTML",
            V::StrMap(_) => "map[string]string",
            V::AnyMap(_) => "map[string]interface {}",
            V::Sample(_) => "*template.sample",
            V::Samples(_) => "template.queryResult",
            V::Time(_) => "*time.Time",
            V::Duration(_) => "*time.Duration",
            V::Struct(_) => "struct { Labels map[string]string; ExternalLabels map[string]string; ExternalURL string; Value interface {} }",
        }
    }

    fn truth(&self) -> bool {
        match self {
            V::Nil => false,
            V::Bool(b) => *b,
            V::Int(i) => *i != 0,
            V::Float(f) => *f != 0.0,
            V::Str(s) | V::Html(s) => !s.is_empty(),
            V::StrMap(m) => !m.is_empty(),
            V::AnyMap(m) => !m.is_empty(),
            V::Samples(l) => !l.is_empty(),
            V::Sample(_) | V::Time(_) | V::Duration(_) | V::Struct(_) => true,
        }
    }
}

/// fmt.Sprint of a single operand (%v).
fn fmt_v(v: &V) -> String {
    match v {
        V::Nil => "<nil>".into(),
        V::Bool(b) => b.to_string(),
        V::Int(i) => i.to_string(),
        V::Float(f) => format_float_v(*f),
        V::Str(s) | V::Html(s) => s.clone(),
        V::StrMap(m) => {
            let parts: Vec<String> = m.iter().map(|(k, v)| format!("{k}:{v}")).collect();
            format!("map[{}]", parts.join(" "))
        }
        V::AnyMap(m) => {
            let parts: Vec<String> = m.iter().map(|(k, v)| format!("{k}:{}", fmt_v(v))).collect();
            format!("map[{}]", parts.join(" "))
        }
        V::Sample(s) => fmt_sample(s),
        V::Samples(l) => {
            let parts: Vec<String> = l.iter().map(|s| fmt_sample(s)).collect();
            format!("[{}]", parts.join(" "))
        }
        V::Time(t) => time_string(*t),
        V::Duration(d) => duration_string(*d),
        V::Struct(fields) => {
            let parts: Vec<String> = fields.iter().map(|(_, v)| fmt_v(v)).collect();
            format!("{{{}}}", parts.join(" "))
        }
    }
}

fn fmt_sample(s: &TemplateQuerySample) -> String {
    let parts: Vec<String> = s.labels.iter().map(|(k, v)| format!("{k}:{v}")).collect();
    format!("&{{map[{}] {}}}", parts.join(" "), format_float_v(s.value))
}

enum ExecErr {
    Msg {
        pos: usize,
        at: String,
        msg: String,
        tmpl: Option<String>,
    },
    NeedQuery(String),
    Panic(String),
}

enum Flow {
    Normal,
    Break,
    Continue,
}

struct State<'a> {
    #[allow(dead_code)]
    text: &'a str,
    #[allow(dead_code)]
    name: &'a str,
    vars: Vec<(String, V)>,
    out: String,
    ctx: &'a TemplateContext,
    allow_query: bool,
    defs: &'a HashMap<String, Vec<Node>>,
    depth: usize,
}

fn err_at<T>(arg: &Arg, msg: impl Into<String>) -> Result<T, ExecErr> {
    Err(ExecErr::Msg {
        pos: arg.pos,
        at: arg.display(),
        msg: msg.into(),
        tmpl: None,
    })
}

impl State<'_> {
    fn var(&self, name: &str) -> V {
        self.vars
            .iter()
            .rev()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.clone())
            .unwrap_or(V::Nil)
    }

    fn set_var(&mut self, name: &str, value: V) {
        if let Some(slot) = self.vars.iter_mut().rev().find(|(n, _)| n == name) {
            slot.1 = value;
        }
    }

    fn exec_list(&mut self, nodes: &[Node], dot: &V) -> Result<Flow, ExecErr> {
        if self.depth >= MAX_EXEC_DEPTH {
            return Err(ExecErr::Msg {
                pos: 0,
                at: String::new(),
                msg: format!("exceeded maximum template depth ({MAX_EXEC_DEPTH})"),
                tmpl: None,
            });
        }
        self.depth += 1;
        let result = self.exec_nodes(nodes, dot);
        self.depth -= 1;
        result
    }

    fn exec_nodes(&mut self, nodes: &[Node], dot: &V) -> Result<Flow, ExecErr> {
        for node in nodes {
            match node {
                Node::Text(t) => self.out.push_str(t),
                Node::Action(pipe) => {
                    let value = self.eval_pipe(dot, pipe)?;
                    if pipe.decl.is_empty() {
                        match value {
                            V::Nil => self.out.push_str("<no value>"),
                            v => self.out.push_str(&fmt_v(&v)),
                        }
                    }
                }
                Node::If(pipe, list, else_list) | Node::With(pipe, list, else_list) => {
                    let is_with = matches!(node, Node::With(..));
                    let mark = self.vars.len();
                    let value = self.eval_pipe(dot, pipe)?;
                    let flow = if value.truth() {
                        let new_dot = if is_with { value } else { dot.clone() };
                        self.exec_list(list, &new_dot)?
                    } else if let Some(else_list) = else_list {
                        self.exec_list(else_list, dot)?
                    } else {
                        Flow::Normal
                    };
                    self.vars.truncate(mark);
                    match flow {
                        Flow::Normal => {}
                        other => return Ok(other),
                    }
                }
                Node::Range(pipe, list, else_list) => {
                    let mark = self.vars.len();
                    let mut decl_pipe = pipe.clone();
                    let decl = std::mem::take(&mut decl_pipe.decl);
                    let value = self.eval_pipe(dot, &decl_pipe)?;
                    let elems: Vec<(V, V)> = match &value {
                        V::Samples(l) => l
                            .iter()
                            .enumerate()
                            .map(|(i, v)| (V::Int(i as i64), V::Sample(Rc::clone(v))))
                            .collect(),
                        V::StrMap(m) => m
                            .iter()
                            .map(|(k, v)| (V::Str(k.clone()), V::Str(v.clone())))
                            .collect(),
                        V::AnyMap(m) => m
                            .iter()
                            .map(|(k, v)| (V::Str(k.clone()), v.clone()))
                            .collect(),
                        V::Int(n) => (0..*n).map(|i| (V::Int(i), V::Int(i))).collect(),
                        V::Nil => Vec::new(),
                        other => {
                            return Err(ExecErr::Msg {
                                pos: pipe.pos,
                                at: "range".into(),
                                msg: format!("range can't iterate over {}", fmt_v(other)),
                                tmpl: None,
                            })
                        }
                    };
                    if elems.is_empty() {
                        if let Some(else_list) = else_list {
                            match self.exec_list(else_list, dot)? {
                                Flow::Normal => {}
                                other => {
                                    self.vars.truncate(mark);
                                    return Ok(other);
                                }
                            }
                        }
                    }
                    for (k, v) in elems {
                        let inner = self.vars.len();
                        match decl.len() {
                            1 => {
                                if pipe.assign {
                                    self.set_var(&decl[0], v.clone());
                                } else {
                                    self.vars.push((decl[0].clone(), v.clone()));
                                }
                            }
                            2 => {
                                if pipe.assign {
                                    self.set_var(&decl[0], k.clone());
                                    self.set_var(&decl[1], v.clone());
                                } else {
                                    self.vars.push((decl[0].clone(), k.clone()));
                                    self.vars.push((decl[1].clone(), v.clone()));
                                }
                            }
                            _ => {}
                        }
                        let flow = self.exec_list(list, &v)?;
                        self.vars.truncate(inner);
                        if matches!(flow, Flow::Break) {
                            break;
                        }
                    }
                    self.vars.truncate(mark);
                }
                Node::Template(pos, name, pipe) => {
                    let mut at = format!("{{{{template {}", go_quote(name));
                    if let Some(pipe) = pipe {
                        let stages: Vec<String> = pipe
                            .cmds
                            .iter()
                            .map(|c| {
                                c.args
                                    .iter()
                                    .map(Arg::display)
                                    .collect::<Vec<_>>()
                                    .join(" ")
                            })
                            .collect();
                        at.push(' ');
                        at.push_str(&stages.join(" | "));
                    }
                    at.push_str("}}");
                    let Some(body) = self.defs.get(name) else {
                        return Err(ExecErr::Msg {
                            pos: *pos,
                            at,
                            msg: format!("template {} not defined", go_quote(name)),
                            tmpl: None,
                        });
                    };
                    let new_dot = match pipe {
                        Some(pipe) => self.eval_pipe(dot, pipe)?,
                        None => V::Nil,
                    };
                    let saved =
                        std::mem::replace(&mut self.vars, vec![("$".to_string(), new_dot.clone())]);
                    let result = self.exec_list(body, &new_dot);
                    self.vars = saved;
                    match result {
                        Ok(_) => {}
                        Err(ExecErr::Msg { pos, at, msg, tmpl }) => {
                            return Err(ExecErr::Msg {
                                pos,
                                at,
                                msg,
                                tmpl: tmpl.or_else(|| Some(name.clone())),
                            })
                        }
                        Err(other) => return Err(other),
                    }
                }
                Node::Break => return Ok(Flow::Break),
                Node::Continue => return Ok(Flow::Continue),
            }
        }
        Ok(Flow::Normal)
    }

    fn eval_pipe(&mut self, dot: &V, pipe: &Pipe) -> Result<V, ExecErr> {
        let mut value: Option<V> = None;
        for cmd in &pipe.cmds {
            value = Some(self.eval_cmd(dot, cmd, value)?);
        }
        let value = value.unwrap_or(V::Nil);
        for name in &pipe.decl {
            if pipe.assign {
                self.set_var(name, value.clone());
            } else {
                self.vars.push((name.clone(), value.clone()));
            }
        }
        Ok(value)
    }

    fn eval_cmd(&mut self, dot: &V, cmd: &Cmd, final_value: Option<V>) -> Result<V, ExecErr> {
        let first = &cmd.args[0];
        let rest = &cmd.args[1..];
        if let ArgKind::Ident(name) = &first.kind {
            return self.call(dot, first, name, rest, final_value);
        }
        if !rest.is_empty() || final_value.is_some() {
            if let ArgKind::Field(chain) | ArgKind::Var(_, chain) | ArgKind::Pipe(_, chain) =
                &first.kind
            {
                if !chain.is_empty() {
                    return err_at(
                        first,
                        format!(
                            "{} is not a method but has arguments",
                            chain.last().map(|s| s.as_str()).unwrap_or("")
                        ),
                    );
                }
            }
            return err_at(
                first,
                format!("can't give argument to non-function {}", first.display()),
            );
        }
        if matches!(first.kind, ArgKind::Nil) {
            return err_at(first, "nil is not a command");
        }
        self.eval_arg(dot, first)
    }

    fn eval_arg(&mut self, dot: &V, arg: &Arg) -> Result<V, ExecErr> {
        match &arg.kind {
            ArgKind::Dot => Ok(dot.clone()),
            ArgKind::Nil => Ok(V::Nil),
            ArgKind::Bool(b) => Ok(V::Bool(*b)),
            ArgKind::Num(Num::Int(i), _) => Ok(V::Int(*i)),
            ArgKind::Num(Num::Float(f), _) => Ok(V::Float(*f)),
            ArgKind::Str(s) => Ok(V::Str(s.clone())),
            ArgKind::Field(chain) => self.field_chain(arg, dot.clone(), chain),
            ArgKind::Var(name, chain) => {
                let base = self.var(name);
                self.field_chain(arg, base, chain)
            }
            ArgKind::Pipe(pipe, chain) => {
                let base = self.eval_pipe(dot, pipe)?;
                self.field_chain(arg, base, chain)
            }
            ArgKind::Ident(name) => self.call(dot, arg, name, &[], None),
        }
    }

    fn field_chain(&self, arg: &Arg, mut receiver: V, chain: &[String]) -> Result<V, ExecErr> {
        for name in chain {
            receiver = match &receiver {
                V::Struct(fields) => match fields.iter().find(|(n, _)| n == name) {
                    Some((_, v)) => v.clone(),
                    None => {
                        return err_at(
                            arg,
                            format!(
                                "can't evaluate field {name} in type {}",
                                receiver.type_name()
                            ),
                        )
                    }
                },
                V::StrMap(m) => V::Str(m.get(name).cloned().unwrap_or_default()),
                V::AnyMap(m) => m.get(name).cloned().unwrap_or(V::Nil),
                V::Sample(s) => match name.as_str() {
                    "Labels" => V::StrMap(Rc::new(s.labels.clone())),
                    "Value" => V::Float(s.value),
                    _ => {
                        return err_at(
                            arg,
                            format!("can't evaluate field {name} in type *template.sample"),
                        )
                    }
                },
                V::Nil => {
                    return err_at(arg, format!("nil pointer evaluating interface {{}}.{name}"))
                }
                other => {
                    return err_at(
                        arg,
                        format!("can't evaluate field {name} in type {}", other.type_name()),
                    )
                }
            };
        }
        Ok(receiver)
    }

    fn eval_args(
        &mut self,
        dot: &V,
        args: &[Arg],
        final_value: Option<V>,
    ) -> Result<Vec<V>, ExecErr> {
        let mut out = Vec::with_capacity(args.len() + 1);
        for arg in args {
            out.push(self.eval_arg(dot, arg)?);
        }
        if let Some(v) = final_value {
            out.push(v);
        }
        Ok(out)
    }

    fn call(
        &mut self,
        dot: &V,
        node: &Arg,
        name: &str,
        args: &[Arg],
        final_value: Option<V>,
    ) -> Result<V, ExecErr> {
        if name == "and" || name == "or" {
            let total = args.len() + usize::from(final_value.is_some());
            if total == 0 {
                return err_at(
                    node,
                    format!("wrong number of args for {name}: want at least 1 got 0"),
                );
            }
            let mut last = V::Nil;
            for arg in args {
                last = self.eval_arg(dot, arg)?;
                if (name == "and") != last.truth() {
                    return Ok(last);
                }
            }
            if let Some(v) = final_value {
                last = v;
            }
            return Ok(last);
        }
        let values = self.eval_args(dot, args, final_value)?;
        match self.builtin(name, values) {
            Ok(v) => Ok(v),
            Err(CallErr::Arity(want, got)) => err_at(
                node,
                format!("wrong number of args for {name}: want {want} got {got}"),
            ),
            Err(CallErr::Type(msg)) => err_at(node, msg),
            Err(CallErr::Call(msg)) => err_at(node, format!("error calling {name}: {msg}")),
            Err(CallErr::NeedQuery(q)) => Err(ExecErr::NeedQuery(q)),
            Err(CallErr::Panic(msg)) => Err(ExecErr::Panic(msg)),
        }
    }

    fn builtin(&mut self, name: &str, a: Vec<V>) -> Result<V, CallErr> {
        let n = a.len();
        let arity = |want: usize| -> Result<(), CallErr> {
            if n != want {
                Err(CallErr::Arity(want.to_string(), n))
            } else {
                Ok(())
            }
        };
        match name {
            "not" => {
                arity(1)?;
                Ok(V::Bool(!a[0].truth()))
            }
            "len" => {
                arity(1)?;
                match &a[0] {
                    V::Str(s) | V::Html(s) => Ok(V::Int(s.len() as i64)),
                    V::StrMap(m) => Ok(V::Int(m.len() as i64)),
                    V::AnyMap(m) => Ok(V::Int(m.len() as i64)),
                    V::Samples(l) => Ok(V::Int(l.len() as i64)),
                    other => Err(CallErr::Call(format!("len of type {}", other.type_name()))),
                }
            }
            "index" => {
                if n == 0 {
                    return Err(CallErr::Arity("at least 1".into(), 0));
                }
                let mut item = a[0].clone();
                for key in &a[1..] {
                    item = match (&item, key) {
                        (V::StrMap(m), V::Str(k)) => V::Str(m.get(k).cloned().unwrap_or_default()),
                        (V::AnyMap(m), V::Str(k)) => m.get(k).cloned().unwrap_or(V::Nil),
                        (V::Samples(l), V::Int(i)) => l
                            .get(*i as usize)
                            .filter(|_| *i >= 0)
                            .map(|s| V::Sample(Rc::clone(s)))
                            .ok_or_else(|| {
                                CallErr::Call(format!(
                                    "error calling index: index out of range: {i}"
                                ))
                            })?,
                        (V::Nil, _) => return Err(CallErr::Call("index of untyped nil".into())),
                        (other, key) => {
                            return Err(CallErr::Call(format!(
                                "can't index item of type {} with {}",
                                other.type_name(),
                                key.type_name()
                            )))
                        }
                    };
                }
                Ok(item)
            }
            "slice" => {
                if n == 0 {
                    return Err(CallErr::Arity("at least 1".into(), 0));
                }
                let idx: Vec<i64> = a[1..]
                    .iter()
                    .map(|v| match v {
                        V::Int(i) => Ok(*i),
                        o => Err(CallErr::Call(format!(
                            "cannot index slice/array with type {}",
                            o.type_name()
                        ))),
                    })
                    .collect::<Result<_, _>>()?;
                match &a[0] {
                    V::Str(s) => {
                        let len = s.len() as i64;
                        let i = idx.first().copied().unwrap_or(0);
                        let j = idx.get(1).copied().unwrap_or(len);
                        if i < 0
                            || j < i
                            || j > len
                            || !s.is_char_boundary(i as usize)
                            || !s.is_char_boundary(j as usize)
                        {
                            return Err(CallErr::Call(format!("index out of range: {j}")));
                        }
                        Ok(V::Str(s[i as usize..j as usize].to_string()))
                    }
                    other => Err(CallErr::Call(format!(
                        "can't slice item of type {}",
                        other.type_name()
                    ))),
                }
            }
            "print" => Ok(V::Str(sprint(&a))),
            "println" => Ok(V::Str(sprintln(&a))),
            "printf" => {
                if n == 0 {
                    return Err(CallErr::Arity("at least 1".into(), 0));
                }
                let format = want_string(&a[0])?;
                Ok(V::Str(sprintf(&format, &a[1..])))
            }
            "html" => Ok(V::Str(html_escape(&sprint_args(&a)))),
            "js" => Ok(V::Str(js_escape(&sprint_args(&a)))),
            "urlquery" => Ok(V::Str(query_escape(&sprint_args(&a)))),
            "eq" => {
                if n < 2 {
                    return Err(CallErr::Call("missing argument for comparison".into()));
                }
                for other in &a[1..] {
                    if compare_eq(&a[0], other)? {
                        return Ok(V::Bool(true));
                    }
                }
                Ok(V::Bool(false))
            }
            "ne" => {
                arity(2)?;
                Ok(V::Bool(!compare_eq(&a[0], &a[1])?))
            }
            "lt" | "le" | "gt" | "ge" => {
                arity(2)?;
                let ord = compare_ord(&a[0], &a[1])?;
                Ok(V::Bool(match name {
                    "lt" => ord == std::cmp::Ordering::Less,
                    "le" => ord != std::cmp::Ordering::Greater,
                    "gt" => ord == std::cmp::Ordering::Greater,
                    _ => ord != std::cmp::Ordering::Less,
                }))
            }
            "call" => Err(CallErr::Call("non-function of type interface {}".into())),
            "query" => {
                arity(1)?;
                let q = want_string(&a[0])?;
                match self.ctx.query_results.get(&q) {
                    Some(Ok(samples)) => Ok(V::Samples(Rc::new(
                        samples.iter().cloned().map(Rc::new).collect(),
                    ))),
                    Some(Err(e)) => Err(CallErr::Call(e.clone())),
                    None if self.allow_query => Err(CallErr::NeedQuery(q)),
                    None => Err(CallErr::Call("query is not supported".into())),
                }
            }
            "first" => {
                arity(1)?;
                match &a[0] {
                    V::Samples(l) => l.first().map(|s| V::Sample(Rc::clone(s))).ok_or_else(|| {
                        CallErr::Call("first() called on vector with no elements".into())
                    }),
                    other => Err(wrong_type("template.queryResult", other)),
                }
            }
            "label" => {
                arity(2)?;
                let label = want_string(&a[0])?;
                match &a[1] {
                    V::Sample(s) => Ok(V::Str(s.labels.get(&label).cloned().unwrap_or_default())),
                    V::Nil => Err(CallErr::Panic(
                        "runtime error: invalid memory address or nil pointer dereference".into(),
                    )),
                    other => Err(wrong_type("*template.sample", other)),
                }
            }
            "value" => {
                arity(1)?;
                match &a[0] {
                    V::Sample(s) => Ok(V::Float(s.value)),
                    other => Err(wrong_type("*template.sample", other)),
                }
            }
            "strvalue" => {
                arity(1)?;
                match &a[0] {
                    V::Sample(s) => Ok(V::Str(
                        s.labels.get("__value__").cloned().unwrap_or_default(),
                    )),
                    other => Err(wrong_type("*template.sample", other)),
                }
            }
            "args" => {
                let mut m = BTreeMap::new();
                for (i, v) in a.into_iter().enumerate() {
                    m.insert(format!("arg{i}"), v);
                }
                Ok(V::AnyMap(Rc::new(m)))
            }
            "reReplaceAll" => {
                arity(3)?;
                let pattern = want_string(&a[0])?;
                let repl = want_string(&a[1])?;
                let text = want_string(&a[2])?;
                let re = regex::Regex::new(&pattern).map_err(|e| {
                    CallErr::Panic(format!(
                        "regexp: Compile({}): error parsing regexp: {e}",
                        go_backquote(&pattern)
                    ))
                })?;
                Ok(V::Str(re.replace_all(&text, repl.as_str()).into_owned()))
            }
            "safeHtml" => {
                arity(1)?;
                Ok(V::Html(want_string(&a[0])?))
            }
            "match" => {
                arity(2)?;
                let pattern = want_string(&a[0])?;
                let text = want_string(&a[1])?;
                let re = regex::Regex::new(&pattern)
                    .map_err(|e| CallErr::Call(format!("error parsing regexp: {e}")))?;
                Ok(V::Bool(re.is_match(&text)))
            }
            "title" => {
                arity(1)?;
                Ok(V::Str(title(&want_string(&a[0])?)))
            }
            "toUpper" => {
                arity(1)?;
                Ok(V::Str(want_string(&a[0])?.to_uppercase()))
            }
            "toLower" => {
                arity(1)?;
                Ok(V::Str(want_string(&a[0])?.to_lowercase()))
            }
            "graphLink" => {
                arity(1)?;
                Ok(V::Str(format!(
                    "/graph?g0.expr={}&g0.tab=0",
                    query_escape(&want_string(&a[0])?)
                )))
            }
            "tableLink" => {
                arity(1)?;
                Ok(V::Str(format!(
                    "/graph?g0.expr={}&g0.tab=1",
                    query_escape(&want_string(&a[0])?)
                )))
            }
            "sortByLabel" => {
                arity(2)?;
                let label = want_string(&a[0])?;
                match &a[1] {
                    V::Samples(l) => {
                        let mut sorted: Vec<Rc<TemplateQuerySample>> = l.iter().cloned().collect();
                        sorted.sort_by(|x, y| {
                            let ex = String::new();
                            x.labels
                                .get(&label)
                                .unwrap_or(&ex)
                                .cmp(y.labels.get(&label).unwrap_or(&ex))
                        });
                        Ok(V::Samples(Rc::new(sorted)))
                    }
                    other => Err(wrong_type("template.queryResult", other)),
                }
            }
            "stripPort" => {
                arity(1)?;
                let host_port = want_string(&a[0])?;
                Ok(V::Str(match split_host_port(&host_port) {
                    Some((host, _)) => host,
                    None => host_port,
                }))
            }
            "stripDomain" => {
                arity(1)?;
                let host_port = want_string(&a[0])?;
                let (host, port) =
                    split_host_port(&host_port).unwrap_or((host_port.clone(), String::new()));
                if host.parse::<std::net::IpAddr>().is_ok() {
                    return Ok(V::Str(host_port));
                }
                let host = host.split('.').next().unwrap_or("").to_string();
                if !port.is_empty() {
                    return Ok(V::Str(join_host_port(&host, &port)));
                }
                Ok(V::Str(host))
            }
            "humanize" => {
                arity(1)?;
                Ok(V::Str(humanize(convert_to_float(&a[0])?)))
            }
            "humanize1024" => {
                arity(1)?;
                Ok(V::Str(humanize1024(convert_to_float(&a[0])?)))
            }
            "humanizeDuration" => {
                arity(1)?;
                Ok(V::Str(humanize_duration(convert_to_float(&a[0])?)))
            }
            "humanizePercentage" => {
                arity(1)?;
                Ok(V::Str(format!(
                    "{}%",
                    format_float(convert_to_float(&a[0])? * 100.0, 'g', 4)
                )))
            }
            "humanizeTimestamp" => {
                arity(1)?;
                let v = convert_to_float(&a[0])?;
                if v.is_nan() || v.is_infinite() {
                    return Ok(V::Str(format_float(v, 'g', 4)));
                }
                Ok(V::Str(time_string(float_to_time(v)?)))
            }
            "toTime" => {
                arity(1)?;
                let v = convert_to_float(&a[0])?;
                if v.is_nan() || v.is_infinite() {
                    return Err(CallErr::Call("value is NaN or Inf".into()));
                }
                Ok(V::Time(float_to_time(v)?))
            }
            "toDuration" => {
                arity(1)?;
                let v = convert_to_float(&a[0])?;
                Ok(V::Duration(go_float_to_i64(v * 1e9)))
            }
            "now" => {
                arity(0)?;
                Ok(V::Float(self.ctx.timestamp_ms as f64 / 1000.0))
            }
            "pathPrefix" => {
                arity(0)?;
                Ok(V::Str(
                    url::Url::parse(&self.ctx.external_url)
                        .map(|u| u.path().to_string())
                        .map(|p| {
                            if p == "/" && !self.ctx.external_url.ends_with('/') {
                                String::new()
                            } else {
                                p
                            }
                        })
                        .unwrap_or_default(),
                ))
            }
            "externalURL" => {
                arity(0)?;
                Ok(V::Str(self.ctx.external_url.clone()))
            }
            "parseDuration" => {
                arity(1)?;
                let text = want_string(&a[0])?;
                let (neg, body) = match text.strip_prefix('-') {
                    Some(b) => (true, b),
                    None => (false, text.as_str()),
                };
                let nanos = mimir_config::parse_model_duration(body)
                    .map_err(|e| CallErr::Call(e.to_string()))?;
                let secs = nanos as f64 / 1e9;
                Ok(V::Float(if neg { -secs } else { secs }))
            }
            "urlQueryEscape" => {
                arity(1)?;
                Ok(V::Str(query_escape(&want_string(&a[0])?)))
            }
            _ => Err(CallErr::Call(format!("function {name:?} not defined"))),
        }
    }
}

enum CallErr {
    Arity(String, usize),
    Type(String),
    Call(String),
    NeedQuery(String),
    Panic(String),
}

fn wrong_type(expected: &str, got: &V) -> CallErr {
    CallErr::Type(format!(
        "wrong type for value; expected {expected}; got {}",
        got.type_name()
    ))
}

fn want_string(v: &V) -> Result<String, CallErr> {
    match v {
        V::Str(s) | V::Html(s) => Ok(s.clone()),
        other => Err(wrong_type("string", other)),
    }
}

fn convert_to_float(v: &V) -> Result<f64, CallErr> {
    match v {
        V::Float(f) => Ok(*f),
        V::Int(i) => Ok(*i as f64),
        V::Duration(d) => Ok(*d as f64 / 1e9),
        V::Str(s) => s.parse::<f64>().or_else(|_| match s.as_str() {
            "Inf" | "+Inf" | "inf" | "+inf" | "Infinity" | "+Infinity" => Ok(f64::INFINITY),
            "-Inf" | "-inf" | "-Infinity" => Ok(f64::NEG_INFINITY),
            "NaN" | "nan" => Ok(f64::NAN),
            _ => Err(CallErr::Call(format!(
                "strconv.ParseFloat: parsing {}: invalid syntax",
                go_quote(s)
            ))),
        }),
        other => Err(CallErr::Call(format!(
            "can't convert {} to float",
            go_type_for_convert(other)
        ))),
    }
}

fn go_type_for_convert(v: &V) -> &'static str {
    match v {
        V::Nil => "<nil>",
        other => other.type_name(),
    }
}

fn float_to_time(v: f64) -> Result<i64, CallErr> {
    let ts = v * 1e9;
    if ts > i64::MAX as f64 || ts < i64::MIN as f64 {
        return Err(CallErr::Call(format!(
            "{} cannot be represented as a nanoseconds timestamp since it overflows int64",
            format_float_v(v)
        )));
    }
    let nanos = go_float_to_i64(ts);
    Ok((nanos / 1_000_000) * 1_000_000)
}

fn basic_kind(v: &V) -> Option<u8> {
    match v {
        V::Bool(_) => Some(0),
        V::Int(_) => Some(1),
        V::Float(_) => Some(2),
        V::Str(_) | V::Html(_) => Some(3),
        _ => None,
    }
}

fn compare_eq(a: &V, b: &V) -> Result<bool, CallErr> {
    match (basic_kind(a), basic_kind(b)) {
        (Some(ka), Some(kb)) if ka == kb => Ok(match (a, b) {
            (V::Bool(x), V::Bool(y)) => x == y,
            (V::Int(x), V::Int(y)) => x == y,
            (V::Float(x), V::Float(y)) => x == y,
            (V::Str(x) | V::Html(x), V::Str(y) | V::Html(y)) => x == y,
            _ => false,
        }),
        (Some(_), Some(_)) => Err(CallErr::Call("incompatible types for comparison".into())),
        _ => match (a, b) {
            (V::Nil, V::Nil) => Ok(true),
            (V::Nil, _) | (_, V::Nil) => Ok(false),
            _ => Err(CallErr::Call("non-comparable types".into())),
        },
    }
}

fn compare_ord(a: &V, b: &V) -> Result<std::cmp::Ordering, CallErr> {
    match (basic_kind(a), basic_kind(b)) {
        (Some(0), Some(0)) => Err(CallErr::Call("invalid type for comparison".into())),
        (Some(ka), Some(kb)) if ka == kb => Ok(match (a, b) {
            (V::Int(x), V::Int(y)) => x.cmp(y),
            (V::Float(x), V::Float(y)) => x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal),
            (V::Str(x) | V::Html(x), V::Str(y) | V::Html(y)) => x.cmp(y),
            _ => std::cmp::Ordering::Equal,
        }),
        (Some(_), Some(_)) => Err(CallErr::Call("incompatible types for comparison".into())),
        _ => Err(CallErr::Call("invalid type for comparison".into())),
    }
}

fn is_string_kind(v: &V) -> bool {
    matches!(v, V::Str(_) | V::Html(_))
}

fn sprint(a: &[V]) -> String {
    let mut out = String::new();
    for (i, v) in a.iter().enumerate() {
        if i > 0 && !is_string_kind(v) && !is_string_kind(&a[i - 1]) {
            out.push(' ');
        }
        out.push_str(&fmt_v(v));
    }
    out
}

fn sprintln(a: &[V]) -> String {
    let parts: Vec<String> = a.iter().map(fmt_v).collect();
    format!("{}\n", parts.join(" "))
}

fn sprint_args(a: &[V]) -> String {
    if a.len() == 1 {
        if let V::Str(s) | V::Html(s) = &a[0] {
            return s.clone();
        }
    }
    sprint(a)
}

fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\0' => out.push('\u{FFFD}'),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            c => out.push(c),
        }
    }
    out
}

fn js_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '"' => out.push_str("\\\""),
            '<' => out.push_str("\\u003C"),
            '>' => out.push_str("\\u003E"),
            '&' => out.push_str("\\u0026"),
            '=' => out.push_str("\\u003D"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04X}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn go_backquote(s: &str) -> String {
    if s.contains('`') {
        go_quote(s)
    } else {
        format!("`{s}`")
    }
}

fn split_host_port(s: &str) -> Option<(String, String)> {
    if let Some(rest) = s.strip_prefix('[') {
        let end = rest.find(']')?;
        let host = &rest[..end];
        let after = &rest[end + 1..];
        let port = after.strip_prefix(':')?;
        if port.contains(':') {
            return None;
        }
        return Some((host.to_string(), port.to_string()));
    }
    let idx = s.rfind(':')?;
    let host = &s[..idx];
    if host.contains(':') {
        return None;
    }
    Some((host.to_string(), s[idx + 1..].to_string()))
}

fn join_host_port(host: &str, port: &str) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn title(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut prev_word = false;
    for c in s.chars() {
        let word = c.is_alphanumeric() || c == '_' || c == '\'';
        if word && !prev_word {
            out.extend(c.to_uppercase());
        } else {
            out.push(c);
        }
        prev_word = word;
    }
    out
}

fn humanize(mut v: f64) -> String {
    if v == 0.0 || v.is_nan() || v.is_infinite() {
        return format_float(v, 'g', 4);
    }
    if v.abs() >= 1.0 {
        let mut prefix = "";
        for p in ["k", "M", "G", "T", "P", "E", "Z", "Y"] {
            if v.abs() < 1000.0 {
                break;
            }
            prefix = p;
            v /= 1000.0;
        }
        return format!("{}{prefix}", format_float(v, 'g', 4));
    }
    let mut prefix = "";
    for p in ["m", "u", "n", "p", "f", "a", "z", "y"] {
        if v.abs() >= 1.0 {
            break;
        }
        prefix = p;
        v *= 1000.0;
    }
    format!("{}{prefix}", format_float(v, 'g', 4))
}

fn humanize1024(mut v: f64) -> String {
    if v.abs() <= 1.0 || v.is_nan() || v.is_infinite() {
        return format_float(v, 'g', 4);
    }
    let mut prefix = "";
    for p in ["ki", "Mi", "Gi", "Ti", "Pi", "Ei", "Zi", "Yi"] {
        if v.abs() < 1024.0 {
            break;
        }
        prefix = p;
        v /= 1024.0;
    }
    format!("{}{prefix}", format_float(v, 'g', 4))
}

fn humanize_duration(mut v: f64) -> String {
    if v.is_nan() || v.is_infinite() {
        return format_float(v, 'g', 4);
    }
    if v == 0.0 {
        return format!("{}s", format_float(v, 'g', 4));
    }
    if v.abs() >= 1.0 {
        let mut sign = "";
        if v < 0.0 {
            sign = "-";
            v = -v;
        }
        let duration = go_float_to_i64(v);
        let seconds = duration % 60;
        let minutes = (duration / 60) % 60;
        let hours = (duration / 60 / 60) % 24;
        let days = duration / 60 / 60 / 24;
        if days != 0 {
            return format!("{sign}{days}d {hours}h {minutes}m {seconds}s");
        }
        if hours != 0 {
            return format!("{sign}{hours}h {minutes}m {seconds}s");
        }
        if minutes != 0 {
            return format!("{sign}{minutes}m {seconds}s");
        }
        return format!("{sign}{}s", format_float(v, 'g', 4));
    }
    let mut prefix = "";
    for p in ["m", "u", "n", "p", "f", "a", "z", "y"] {
        if v.abs() >= 1.0 {
            break;
        }
        prefix = p;
        v *= 1000.0;
    }
    format!("{}{prefix}s", format_float(v, 'g', 4))
}

// ---------------------------------------------------------------------------
// fmt.Sprintf

struct Spec {
    minus: bool,
    plus: bool,
    space: bool,
    zero: bool,
    sharp: bool,
    width: Option<usize>,
    prec: Option<usize>,
}

fn pad(s: String, spec: &Spec, numeric: bool) -> String {
    let Some(width) = spec.width else {
        return s;
    };
    let len = s.chars().count();
    if len >= width {
        return s;
    }
    let fill = width - len;
    if spec.minus {
        return format!("{s}{}", " ".repeat(fill));
    }
    if spec.zero && numeric {
        let (sign, digits) = match s.strip_prefix(['-', '+', ' ']) {
            Some(rest) => (&s[..1], rest),
            None => ("", s.as_str()),
        };
        return format!("{sign}{}{digits}", "0".repeat(fill));
    }
    format!("{}{s}", " ".repeat(fill))
}

fn bad_verb(verb: char, v: &V) -> String {
    match v {
        V::Nil => format!("%!{verb}(<nil>)"),
        other => format!("%!{verb}({}={})", other.type_name(), fmt_v(other)),
    }
}

fn sign_number(s: String, spec: &Spec) -> String {
    if s.starts_with(['-', '+', ' ']) {
        return s;
    }
    if spec.plus {
        return format!("+{s}");
    }
    if spec.space {
        return format!(" {s}");
    }
    s
}

fn format_one(verb: char, spec: &Spec, v: &V) -> String {
    match verb {
        'v' => match v {
            V::Float(f) => {
                let s = format_float(*f, 'g', spec.prec.map(|p| p as i32).unwrap_or(-1));
                pad(
                    sign_number(strip_inf_sign(s, spec), spec),
                    spec,
                    f.is_finite(),
                )
            }
            V::Int(i) => pad(sign_number(i.to_string(), spec), spec, true),
            other => pad(fmt_v(other), spec, false),
        },
        's' => match v {
            V::Str(s) | V::Html(s) => {
                let s = match spec.prec {
                    Some(p) => s.chars().take(p).collect(),
                    None => s.clone(),
                };
                pad(s, spec, false)
            }
            V::StrMap(_) | V::AnyMap(_) | V::Time(_) | V::Duration(_) => pad(fmt_v(v), spec, false),
            other => bad_verb('s', other),
        },
        'q' => match v {
            V::Str(s) | V::Html(s) => pad(go_quote(s), spec, false),
            V::Int(i) => pad(
                format!("'{}'", char::from_u32(*i as u32).unwrap_or('\u{FFFD}')),
                spec,
                false,
            ),
            other => bad_verb('q', other),
        },
        'd' => match v {
            V::Int(i) => pad(sign_number(i.to_string(), spec), spec, true),
            other => bad_verb('d', other),
        },
        'b' | 'o' | 'O' | 'x' | 'X' => match v {
            V::Int(i) => {
                let abs = i.unsigned_abs();
                let mut s = match verb {
                    'b' => format!("{abs:b}"),
                    'o' => format!("{abs:o}"),
                    'O' => format!("0o{abs:o}"),
                    'x' => format!("{abs:x}"),
                    _ => format!("{abs:X}"),
                };
                if spec.sharp {
                    s = match verb {
                        'x' => format!("0x{s}"),
                        'X' => format!("0X{s}"),
                        'o' => format!("0{s}"),
                        _ => s,
                    };
                }
                if *i < 0 {
                    s = format!("-{s}");
                }
                pad(sign_number(s, spec), spec, true)
            }
            V::Str(s) | V::Html(s) if verb == 'x' || verb == 'X' => {
                let hex: String = s
                    .bytes()
                    .map(|b| {
                        if verb == 'x' {
                            format!("{b:02x}")
                        } else {
                            format!("{b:02X}")
                        }
                    })
                    .collect();
                pad(hex, spec, false)
            }
            other => bad_verb(verb, other),
        },
        'c' => match v {
            V::Int(i) => pad(
                char::from_u32(*i as u32).unwrap_or('\u{FFFD}').to_string(),
                spec,
                false,
            ),
            other => bad_verb('c', other),
        },
        't' => match v {
            V::Bool(b) => pad(b.to_string(), spec, false),
            other => bad_verb('t', other),
        },
        'e' | 'E' | 'f' | 'F' | 'g' | 'G' => match v {
            V::Float(f) => {
                let prec = match (verb, spec.prec) {
                    (_, Some(p)) => p as i32,
                    ('g' | 'G', None) => -1,
                    (_, None) => 6,
                };
                let s = format_float(*f, verb, prec);
                pad(
                    sign_number(strip_inf_sign(s, spec), spec),
                    spec,
                    !f.is_nan() && !f.is_infinite(),
                )
            }
            other => bad_verb(verb, other),
        },
        other => bad_verb(other, v),
    }
}

fn strip_inf_sign(s: String, spec: &Spec) -> String {
    if s == "+Inf" && !spec.plus {
        return if spec.space {
            " Inf".into()
        } else {
            "+Inf".into()
        };
    }
    s
}

fn sprintf(format: &str, args: &[V]) -> String {
    let mut out = String::new();
    let mut chars = format.chars().peekable();
    let mut argi = 0usize;
    while let Some(c) = chars.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        let mut spec = Spec {
            minus: false,
            plus: false,
            space: false,
            zero: false,
            sharp: false,
            width: None,
            prec: None,
        };
        while let Some(&f) = chars.peek() {
            match f {
                '-' => spec.minus = true,
                '+' => spec.plus = true,
                ' ' => spec.space = true,
                '0' => spec.zero = !spec.minus,
                '#' => spec.sharp = true,
                _ => break,
            }
            chars.next();
        }
        let mut width = String::new();
        while let Some(&d) = chars.peek() {
            if d.is_ascii_digit() {
                width.push(d);
                chars.next();
            } else {
                break;
            }
        }
        if !width.is_empty() {
            spec.width = width.parse().ok();
        }
        if chars.peek() == Some(&'.') {
            chars.next();
            let mut prec = String::new();
            while let Some(&d) = chars.peek() {
                if d.is_ascii_digit() {
                    prec.push(d);
                    chars.next();
                } else {
                    break;
                }
            }
            spec.prec = Some(prec.parse().unwrap_or(0));
        }
        let Some(verb) = chars.next() else {
            out.push_str("%!(NOVERB)");
            break;
        };
        if verb == '%' {
            out.push('%');
            continue;
        }
        // In %+v the plus is not a sign.
        spec.plus &= verb != 'v';
        match args.get(argi) {
            Some(v) => {
                out.push_str(&format_one(verb, &spec, v));
                argi += 1;
            }
            None => out.push_str(&format!("%!{verb}(MISSING)")),
        }
    }
    if argi < args.len() {
        out.push_str("%!(EXTRA ");
        let extra: Vec<String> = args[argi..]
            .iter()
            .map(|v| match v {
                V::Nil => "<nil>".to_string(),
                other => format!("{}={}", other.type_name(), fmt_v(other)),
            })
            .collect();
        out.push_str(&extra.join(", "));
        out.push(')');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data() -> AlertTemplateData {
        AlertTemplateData {
            labels: BTreeMap::from([
                ("instance".to_string(), "host-1:9100".to_string()),
                ("job".to_string(), "node".to_string()),
            ]),
            external_labels: BTreeMap::from([("cluster".to_string(), "prod".to_string())]),
            external_url: "http://mimir.example/prometheus".into(),
            value: 2.0,
        }
    }

    fn expand(text: &str) -> String {
        expand_template(text, &data(), "__alert_Test").unwrap_or_else(|e| e.to_string())
    }

    #[test]
    fn variables_fields_and_missing_keys() {
        assert_eq!(expand("{{ $labels.instance }} down"), "host-1:9100 down");
        assert_eq!(
            expand("{{ .Labels.job }}/{{ $externalLabels.cluster }}"),
            "node/prod"
        );
        assert_eq!(expand("[{{ $labels.missing }}]"), "[]");
        assert_eq!(expand("{{ $value }}"), "2");
        assert_eq!(
            expand("{{ $externalURL }}"),
            "http://mimir.example/prometheus"
        );
        assert_eq!(
            expand("{{ $labels }}"),
            "map[instance:host-1:9100 job:node]"
        );
    }

    #[test]
    fn printf_and_pipelines_follow_go_fmt() {
        assert_eq!(expand(r#"load={{ printf "%.1f" $value }}"#), "load=2.0");
        assert_eq!(expand(r#"{{ $value | printf "%.2f" }}"#), "2.00");
        assert_eq!(expand(r#"{{ printf "%s=%v" "a" $value }}"#), "a=2");
        assert_eq!(expand(r#"{{ printf "%d" $value }}"#), "%!d(float64=2)");
        assert_eq!(
            expand(r#"{{ printf "%5.1f|%-4s|" $value "x" }}"#),
            "  2.0|x   |"
        );
        assert_eq!(expand(r#"{{ printf "%q" "a\"b" }}"#), r#""a\"b""#);
        assert_eq!(
            expand(r#"{{ printf "%+v %+.1f" $value $value }}"#),
            "2 +2.0"
        );
    }

    #[test]
    fn infinity_and_overflow_follow_go() {
        let expand = |text: &str, value: f64| {
            let data = AlertTemplateData {
                value,
                ..Default::default()
            };
            expand_template(text, &data, "__alert_Test").unwrap()
        };
        assert_eq!(
            expand(
                r#"{{ printf "%+f|% f|%06v" $value $value $value }}"#,
                f64::INFINITY
            ),
            "+Inf| Inf|  +Inf"
        );
        assert_eq!(
            expand("{{ humanizeDuration $value }}", 1e21),
            "-106751991167300d -15h -30m -8s"
        );
    }

    #[test]
    fn humanize_functions_use_percent_4g() {
        assert_eq!(expand("{{ humanize 1234 }}"), "1.234k");
        assert_eq!(expand("{{ humanize 0.5 }}"), "500m");
        assert_eq!(expand("{{ humanizePercentage 0.1234 }}"), "12.34%");
        assert_eq!(expand("{{ humanize1024 2048 }}"), "2ki");
        assert_eq!(expand("{{ humanizeDuration 3661 }}"), "1h 1m 1s");
        assert_eq!(expand("{{ humanizeDuration 0.25 }}"), "250ms");
        assert_eq!(expand(r#"{{ "1500" | humanize }}"#), "1.5k");
    }

    #[test]
    fn control_structures() {
        assert_eq!(
            expand("{{ if gt $value 1.0 }}high{{ else }}low{{ end }}"),
            "high"
        );
        assert_eq!(
            expand("{{ if eq $labels.job \"node\" }}n{{ else if true }}x{{ end }}"),
            "n"
        );
        assert_eq!(
            expand("{{ range $k, $v := $labels }}{{ $k }}={{ $v }};{{ end }}"),
            "instance=host-1:9100;job=node;"
        );
        assert_eq!(
            expand("{{ with $labels.job }}job:{{ . }}{{ end }}"),
            "job:node"
        );
        assert_eq!(expand("{{- \" a \" -}}  b"), " a b");
        assert_eq!(expand("{{/* comment */}}x"), "x");
        assert_eq!(expand("{{ $x := 1 }}{{ $x = 2 }}{{ $x }}"), "2");
        assert_eq!(
            expand("{{ and 1 0 }} {{ or 0 \"y\" }} {{ not false }}"),
            "0 y true"
        );
    }

    #[test]
    fn prometheus_string_functions() {
        assert_eq!(expand("{{ $labels.instance | stripPort }}"), "host-1");
        assert_eq!(expand("{{ stripDomain \"foo.example.com:80\" }}"), "foo:80");
        assert_eq!(
            expand("{{ reReplaceAll \"(.*):.*\" \"$1\" $labels.instance }}"),
            "host-1"
        );
        assert_eq!(
            expand("{{ toUpper \"abc\" }}{{ title \"hello world\" }}"),
            "ABCHello World"
        );
        assert_eq!(expand("{{ match \"^no\" $labels.job }}"), "true");
        assert_eq!(
            expand("{{ tableLink \"up == 0\" }}"),
            "/graph?g0.expr=up+%3D%3D+0&g0.tab=1"
        );
        assert_eq!(expand("{{ (args 1 \"x\").arg1 }}"), "x");
        assert_eq!(
            expand("{{ toTime 1700000000 }}"),
            "2023-11-14 22:13:20 +0000 UTC"
        );
        assert_eq!(expand("{{ parseDuration \"1m\" }}"), "60");
    }

    #[test]
    fn errors_match_go_wording() {
        assert_eq!(
            expand("{{ .Labels.missing"),
            "error parsing template __alert_Test: template: __alert_Test:1: unclosed action"
        );
        assert_eq!(
            expand("{{ unknown . }}"),
            "error parsing template __alert_Test: template: __alert_Test:1: function \"unknown\" not defined"
        );
        let e = expand("{{ .Foo }}");
        assert!(
            e.starts_with("error executing template __alert_Test: template: __alert_Test:1:"),
            "{e}"
        );
        assert!(e.ends_with("executing \"__alert_Test\" at <.Foo>: can't evaluate field Foo in type struct { Labels map[string]string; ExternalLabels map[string]string; ExternalURL string; Value interface {} }"), "{e}");
        let e = expand("{{ humanize \"x\" }}");
        assert!(
            e.contains("error calling humanize: strconv.ParseFloat: parsing \"x\": invalid syntax"),
            "{e}"
        );
    }

    #[test]
    fn query_function_requests_execution() {
        let mut ctx = TemplateContext::default();
        let text = "{{ with query \"up\" }}{{ . | first | value }}{{ end }}";
        match expand_alert_template(text, &data(), "__alert_T", &ctx, true) {
            Expansion::NeedQuery(q) => assert_eq!(q, "up"),
            other => panic!("unexpected {other:?}"),
        }
        ctx.query_results.insert(
            "up".into(),
            Ok(vec![TemplateQuerySample {
                labels: BTreeMap::new(),
                value: 7.0,
            }]),
        );
        assert_eq!(
            expand_alert_template(text, &data(), "__alert_T", &ctx, true),
            Expansion::Done(Ok("7".into()))
        );
    }
}

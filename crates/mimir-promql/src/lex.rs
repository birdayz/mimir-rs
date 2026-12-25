//! Ported from github.com/prometheus/prometheus/promql/parser/lex.go
//!
//! PromQL lexer: token types, keyword tables, and the stateful scanner.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use crate::ast::{go_quote, go_quote_rune};
use crate::posrange::{Pos, PositionRange};

pub(crate) const EOF_RUNE: char = '\u{0}';

/// The rune that Go's `%q` prints: its `eof` is -1, which is no valid rune.
fn quoted(r: char) -> String {
    go_quote_rune(if r == EOF_RUNE {
        char::REPLACEMENT_CHARACTER
    } else {
        r
    })
}

/// A token or text string returned from the scanner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    pub typ: ItemType,
    pub pos: Pos,
    pub val: String,
}

impl Item {
    pub fn new(typ: ItemType, pos: Pos, val: impl Into<String>) -> Self {
        Self {
            typ,
            pos,
            val: val.into(),
        }
    }

    pub fn position_range(&self) -> PositionRange {
        PositionRange::new(self.pos, self.pos + self.val.len() as Pos)
    }

    pub fn desc(&self) -> String {
        if item_type_str(self.typ).is_some() {
            return self.to_string();
        }
        if self.typ == ItemType::Eof {
            return self.typ.desc();
        }
        format!("{} {}", self.typ.desc(), self)
    }

    pub fn pretty(&self, _level: i64) -> String {
        self.to_string()
    }
}

impl std::fmt::Display for Item {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.typ == ItemType::Eof {
            return f.write_str("EOF");
        }
        if self.typ == ItemType::Error {
            return f.write_str(&self.val);
        }
        if self.typ == ItemType::Identifier || self.typ == ItemType::MetricIdentifier {
            return f.write_str(&go_quote(&self.val));
        }
        if self.typ.is_keyword() {
            return write!(f, "<{}>", self.val);
        }
        if self.typ.is_operator() {
            return write!(f, "<op:{}>", self.val);
        }
        if self.typ.is_aggregator() {
            return write!(f, "<aggr:{}>", self.val);
        }
        if self.val.len() > 10 {
            let truncated: String = self.val.chars().take(10).collect();
            return write!(f, "{}...", go_quote(&truncated));
        }
        f.write_str(&go_quote(&self.val))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[allow(non_camel_case_types)]
#[repr(i64)]
pub enum ItemType {
    Invalid = 0,
    Eql = 57346,
    Blank = 57347,
    Colon = 57348,
    Comma = 57349,
    Comment = 57350,
    Duration = 57351,
    Eof = 57352,
    Error = 57353,
    Identifier = 57354,
    LeftBrace = 57355,
    LeftBracket = 57356,
    LeftParen = 57357,
    OpenHist = 57358,
    CloseHist = 57359,
    MetricIdentifier = 57360,
    Number = 57361,
    RightBrace = 57362,
    RightBracket = 57363,
    RightParen = 57364,
    Semicolon = 57365,
    Space = 57366,
    String = 57367,
    Times = 57368,
    histogramDescStart = 57369,
    SumDesc = 57370,
    CountDesc = 57371,
    SchemaDesc = 57372,
    OffsetDesc = 57373,
    NegativeOffsetDesc = 57374,
    BucketsDesc = 57375,
    NegativeBucketsDesc = 57376,
    ZeroBucketDesc = 57377,
    ZeroBucketWidthDesc = 57378,
    CustomValuesDesc = 57379,
    CounterResetHintDesc = 57380,
    histogramDescEnd = 57381,
    operatorsStart = 57382,
    Add = 57383,
    Div = 57384,
    Eqlc = 57385,
    EqlRegex = 57386,
    Gte = 57387,
    Gtr = 57388,
    TrimUpper = 57389,
    TrimLower = 57390,
    Land = 57391,
    Lor = 57392,
    Lss = 57393,
    Lte = 57394,
    Lunless = 57395,
    Mod = 57396,
    Mul = 57397,
    Neq = 57398,
    NeqRegex = 57399,
    Pow = 57400,
    Sub = 57401,
    At = 57402,
    Atan2 = 57403,
    BitAnd = 57404,
    BitOr = 57405,
    BitXor = 57406,
    operatorsEnd = 57407,
    aggregatorsStart = 57408,
    Avg = 57409,
    BottomK = 57410,
    Count = 57411,
    CountValues = 57412,
    Group = 57413,
    Max = 57414,
    Min = 57415,
    Quantile = 57416,
    Stddev = 57417,
    Stdvar = 57418,
    Sum = 57419,
    TopK = 57420,
    LimitK = 57421,
    LimitRatio = 57422,
    aggregatorsEnd = 57423,
    keywordsStart = 57424,
    Bool = 57425,
    By = 57426,
    GroupLeft = 57427,
    GroupRight = 57428,
    Fill = 57429,
    FillLeft = 57430,
    FillRight = 57431,
    Ignoring = 57432,
    Offset = 57433,
    Smoothed = 57434,
    Anchored = 57435,
    On = 57436,
    Without = 57437,
    keywordsEnd = 57438,
    preprocessorStart = 57439,
    Start = 57440,
    End = 57441,
    Step = 57442,
    Range = 57443,
    MaxOf = 57444,
    MinOf = 57445,
    preprocessorEnd = 57446,
    counterResetHintsStart = 57447,
    UnknownCounterReset = 57448,
    CounterReset = 57449,
    NotCounterReset = 57450,
    GaugeType = 57451,
    counterResetHintsEnd = 57452,
    startSymbolsStart = 57453,
    StartMetric = 57454,
    StartSeriesDescription = 57455,
    StartExpression = 57456,
    StartMetricSelector = 57457,
    startSymbolsEnd = 57458,
}

impl ItemType {
    pub fn is_operator(self) -> bool {
        self > ItemType::operatorsStart && self < ItemType::operatorsEnd
    }

    pub fn is_aggregator(self) -> bool {
        self > ItemType::aggregatorsStart && self < ItemType::aggregatorsEnd
    }

    pub fn is_aggregator_with_param(self) -> bool {
        matches!(
            self,
            ItemType::TopK
                | ItemType::BottomK
                | ItemType::CountValues
                | ItemType::Quantile
                | ItemType::LimitK
                | ItemType::LimitRatio
        )
    }

    pub fn is_experimental_aggregator(self) -> bool {
        matches!(self, ItemType::LimitK | ItemType::LimitRatio)
    }

    pub fn is_keyword(self) -> bool {
        self > ItemType::keywordsStart && self < ItemType::keywordsEnd
    }

    pub fn is_comparison_operator(self) -> bool {
        matches!(
            self,
            ItemType::Eqlc
                | ItemType::Neq
                | ItemType::Lte
                | ItemType::Lss
                | ItemType::Gte
                | ItemType::Gtr
        )
    }

    pub fn is_set_operator(self) -> bool {
        matches!(self, ItemType::Land | ItemType::Lor | ItemType::Lunless)
    }

    pub fn desc(self) -> String {
        match self {
            ItemType::Error => "error".to_string(),
            ItemType::Eof => "end of input".to_string(),
            ItemType::Comment => "comment".to_string(),
            ItemType::Identifier => "identifier".to_string(),
            ItemType::MetricIdentifier => "metric identifier".to_string(),
            ItemType::String => "string".to_string(),
            ItemType::Number => "number".to_string(),
            ItemType::Duration => "duration".to_string(),
            other => format!("{:?}", other.to_string()),
        }
    }
}

pub(crate) fn key_map() -> &'static HashMap<&'static str, ItemType> {
    static KEY: LazyLock<HashMap<&'static str, ItemType>> = LazyLock::new(|| {
        let mut m = HashMap::new();
        let entries: &[(&str, ItemType)] = &[
            ("and", ItemType::Land),
            ("or", ItemType::Lor),
            ("unless", ItemType::Lunless),
            ("atan2", ItemType::Atan2),
            ("bitand", ItemType::BitAnd),
            ("bitor", ItemType::BitOr),
            ("bitxor", ItemType::BitXor),
            ("sum", ItemType::Sum),
            ("avg", ItemType::Avg),
            ("count", ItemType::Count),
            ("min", ItemType::Min),
            ("max", ItemType::Max),
            ("group", ItemType::Group),
            ("stddev", ItemType::Stddev),
            ("stdvar", ItemType::Stdvar),
            ("topk", ItemType::TopK),
            ("bottomk", ItemType::BottomK),
            ("count_values", ItemType::CountValues),
            ("quantile", ItemType::Quantile),
            ("limitk", ItemType::LimitK),
            ("limit_ratio", ItemType::LimitRatio),
            ("offset", ItemType::Offset),
            ("smoothed", ItemType::Smoothed),
            ("anchored", ItemType::Anchored),
            ("by", ItemType::By),
            ("without", ItemType::Without),
            ("on", ItemType::On),
            ("ignoring", ItemType::Ignoring),
            ("group_left", ItemType::GroupLeft),
            ("group_right", ItemType::GroupRight),
            ("fill", ItemType::Fill),
            ("fill_left", ItemType::FillLeft),
            ("fill_right", ItemType::FillRight),
            ("bool", ItemType::Bool),
            ("start", ItemType::Start),
            ("end", ItemType::End),
            ("step", ItemType::Step),
            ("range", ItemType::Range),
            ("max_of", ItemType::MaxOf),
            ("min_of", ItemType::MinOf),
            // Special numbers, added by Go's init().
            ("inf", ItemType::Number),
            ("nan", ItemType::Number),
        ];
        for &(k, v) in entries {
            m.insert(k, v);
        }
        m
    });
    &KEY
}

fn histogram_desc() -> &'static HashMap<&'static str, ItemType> {
    static MAP: LazyLock<HashMap<&'static str, ItemType>> = LazyLock::new(|| {
        let mut m = HashMap::new();
        let entries: &[(&str, ItemType)] = &[
            ("sum", ItemType::SumDesc),
            ("count", ItemType::CountDesc),
            ("schema", ItemType::SchemaDesc),
            ("offset", ItemType::OffsetDesc),
            ("n_offset", ItemType::NegativeOffsetDesc),
            ("buckets", ItemType::BucketsDesc),
            ("n_buckets", ItemType::NegativeBucketsDesc),
            ("z_bucket", ItemType::ZeroBucketDesc),
            ("z_bucket_w", ItemType::ZeroBucketWidthDesc),
            ("custom_values", ItemType::CustomValuesDesc),
            ("counter_reset_hint", ItemType::CounterResetHintDesc),
        ];
        for &(k, v) in entries {
            m.insert(k, v);
        }
        m
    });
    &MAP
}

fn counter_reset_hints() -> &'static HashMap<&'static str, ItemType> {
    static MAP: LazyLock<HashMap<&'static str, ItemType>> = LazyLock::new(|| {
        let mut m = HashMap::new();
        let entries: &[(&str, ItemType)] = &[
            ("unknown", ItemType::UnknownCounterReset),
            ("reset", ItemType::CounterReset),
            ("not_reset", ItemType::NotCounterReset),
            ("gauge", ItemType::GaugeType),
        ];
        for &(k, v) in entries {
            m.insert(k, v);
        }
        m
    });
    &MAP
}

fn item_type_str_map() -> &'static HashMap<ItemType, &'static str> {
    static MAP: LazyLock<HashMap<ItemType, &'static str>> = LazyLock::new(|| {
        let mut m = HashMap::new();
        let entries: &[(ItemType, &str)] = &[
            (ItemType::OpenHist, "{{"),
            (ItemType::CloseHist, "}}"),
            (ItemType::LeftParen, "("),
            (ItemType::RightParen, ")"),
            (ItemType::LeftBrace, "{"),
            (ItemType::RightBrace, "}"),
            (ItemType::LeftBracket, "["),
            (ItemType::RightBracket, "]"),
            (ItemType::Comma, ","),
            (ItemType::Eql, "="),
            (ItemType::Colon, ":"),
            (ItemType::Semicolon, ";"),
            (ItemType::Blank, "_"),
            (ItemType::Times, "x"),
            (ItemType::Space, "<space>"),
            (ItemType::Sub, "-"),
            (ItemType::Add, "+"),
            (ItemType::Mul, "*"),
            (ItemType::Mod, "%"),
            (ItemType::Div, "/"),
            (ItemType::Eqlc, "=="),
            (ItemType::Neq, "!="),
            (ItemType::Lte, "<="),
            (ItemType::Lss, "<"),
            (ItemType::Gte, ">="),
            (ItemType::Gtr, ">"),
            (ItemType::TrimUpper, "</"),
            (ItemType::TrimLower, ">/"),
            (ItemType::EqlRegex, "=~"),
            (ItemType::NeqRegex, "!~"),
            (ItemType::Pow, "^"),
            (ItemType::At, "@"),
            (ItemType::Land, "and"),
            (ItemType::Lor, "or"),
            (ItemType::Lunless, "unless"),
            (ItemType::Atan2, "atan2"),
            (ItemType::BitAnd, "bitand"),
            (ItemType::BitOr, "bitor"),
            (ItemType::BitXor, "bitxor"),
            (ItemType::Sum, "sum"),
            (ItemType::Avg, "avg"),
            (ItemType::Count, "count"),
            (ItemType::Min, "min"),
            (ItemType::Max, "max"),
            (ItemType::Group, "group"),
            (ItemType::Stddev, "stddev"),
            (ItemType::Stdvar, "stdvar"),
            (ItemType::TopK, "topk"),
            (ItemType::BottomK, "bottomk"),
            (ItemType::CountValues, "count_values"),
            (ItemType::Quantile, "quantile"),
            (ItemType::LimitK, "limitk"),
            (ItemType::LimitRatio, "limit_ratio"),
            (ItemType::Offset, "offset"),
            (ItemType::Smoothed, "smoothed"),
            (ItemType::Anchored, "anchored"),
            (ItemType::By, "by"),
            (ItemType::Without, "without"),
            (ItemType::On, "on"),
            (ItemType::Ignoring, "ignoring"),
            (ItemType::GroupLeft, "group_left"),
            (ItemType::GroupRight, "group_right"),
            (ItemType::Fill, "fill"),
            (ItemType::FillLeft, "fill_left"),
            (ItemType::FillRight, "fill_right"),
            (ItemType::Bool, "bool"),
            (ItemType::Start, "start"),
            (ItemType::End, "end"),
            (ItemType::Step, "step"),
            (ItemType::Range, "range"),
            (ItemType::MaxOf, "max_of"),
            (ItemType::MinOf, "min_of"),
        ];
        for &(k, v) in entries {
            m.insert(k, v);
        }
        m
    });
    &MAP
}

pub(crate) fn item_type_str(t: ItemType) -> Option<&'static str> {
    item_type_str_map().get(&t).copied()
}

impl ItemType {
    pub fn as_str(self) -> String {
        if let Some(s) = item_type_str(self) {
            return s.to_string();
        }
        format!("<Item {}>", self as i64)
    }
}

impl std::fmt::Display for ItemType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.as_str())
    }
}

/// Returns all keyword strings recognised by the PromQL lexer.
pub fn keywords() -> Vec<String> {
    let mut seen: HashSet<&str> = HashSet::new();
    for s in key_map().keys() {
        seen.insert(s);
    }
    for s in histogram_desc().keys() {
        seen.insert(s);
    }
    for s in counter_reset_hints().keys() {
        seen.insert(s);
    }
    seen.into_iter().map(str::to_string).collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HistogramState {
    None,
    Open,
    Mul,
    Add,
    Sub,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LexState {
    Statements,
    Histogram,
    HistogramDescriptor,
    Buckets,
    InsideBraces,
    ValueSequence,
    Escape,
    String,
    RawString,
    Space,
    LineComment,
    Number,
    NumberOrDuration,
    Identifier,
    KeywordOrIdentifier,
    DurationExpr,
    Done,
}

/// Holds the state of the scanner.
#[derive(Clone, Debug)]
pub struct Lexer {
    input: Vec<u8>,
    state: LexState,
    pos: Pos,
    start: Pos,
    width: Pos,
    last_pos: Pos,
    item: Item,
    scanned_item: bool,
    unquoted_utf8_names: bool,

    paren_depth: i64,
    brace_open: bool,
    bracket_open: bool,
    got_colon: bool,
    got_duration: bool,
    string_open: char,

    series_desc: bool,
    histogram_state: HistogramState,
}

impl Lexer {
    pub fn new(input: &str) -> Self {
        Self::from_bytes(input.as_bytes())
    }

    /// Creates a lexer over raw input bytes. Byte positions match Go's.
    pub fn from_bytes(input: &[u8]) -> Self {
        Self {
            input: input.to_vec(),
            state: LexState::Statements,
            pos: 0,
            start: 0,
            width: 0,
            last_pos: 0,
            item: Item::new(ItemType::Eof, 0, ""),
            scanned_item: false,
            unquoted_utf8_names: false,
            paren_depth: 0,
            brace_open: false,
            bracket_open: false,
            got_colon: false,
            got_duration: false,
            string_open: '\u{0}',
            series_desc: false,
            histogram_state: HistogramState::None,
        }
    }

    pub fn set_unquoted_utf8_names(&mut self, enabled: bool) {
        self.unquoted_utf8_names = enabled;
    }

    pub fn set_series_desc(&mut self, enabled: bool) {
        self.series_desc = enabled;
    }

    pub fn input_string(&self) -> String {
        String::from_utf8_lossy(&self.input).into_owned()
    }

    pub fn input_len_bytes(&self) -> usize {
        self.input.len()
    }

    pub fn last_pos(&self) -> Pos {
        self.last_pos
    }

    pub fn start_pos(&self) -> Pos {
        self.start
    }

    fn slice_from_start(&self) -> String {
        String::from_utf8_lossy(&self.input[self.start as usize..self.pos as usize]).into_owned()
    }

    pub(crate) fn next(&mut self) -> char {
        if self.pos as usize >= self.input.len() {
            self.width = 0;
            return EOF_RUNE;
        }
        let (r, width) = decode_rune(&self.input[self.pos as usize..]);
        self.width = width;
        self.pos += width;
        r
    }

    fn peek(&mut self) -> char {
        let r = self.next();
        self.backup();
        r
    }

    fn backup(&mut self) {
        self.pos -= self.width;
    }

    fn emit(&mut self, typ: ItemType) {
        self.item = Item::new(typ, self.start, self.slice_from_start());
        self.start = self.pos;
        self.scanned_item = true;
    }

    fn ignore(&mut self) {
        self.start = self.pos;
    }

    fn accept(&mut self, valid: &str) -> bool {
        let r = self.next();
        if valid.contains(r) {
            return true;
        }
        self.backup();
        false
    }

    fn is(&mut self, valid: &str) -> bool {
        valid.contains(self.peek())
    }

    fn accept_run(&mut self, valid: &str) {
        while valid.contains(self.next()) {}
        self.backup();
    }

    fn go_u_escape(c: char) -> String {
        format!("U+{:04X} {}", c as u32, crate::ast::go_quote_rune(c))
    }

    fn errorf_resume(&mut self, args: std::fmt::Arguments<'_>, resume: LexState) -> LexState {
        self.item = Item::new(ItemType::Error, self.start, args.to_string());
        self.scanned_item = true;
        resume
    }

    fn errorf(&mut self, args: std::fmt::Arguments<'_>) -> LexState {
        self.item = Item::new(ItemType::Error, self.start, args.to_string());
        self.scanned_item = true;
        LexState::Done
    }

    /// Writes the next item and returns it.
    pub fn next_item(&mut self) -> Item {
        self.scanned_item = false;
        if self.state != LexState::Done {
            while !self.scanned_item {
                self.state = self.run_state(self.state);
                if self.state == LexState::Done {
                    break;
                }
            }
        } else {
            self.emit(ItemType::Eof);
        }
        self.last_pos = self.item.pos;
        self.item.clone()
    }

    fn run_state(&mut self, state: LexState) -> LexState {
        match state {
            LexState::Statements => self.lex_statements(),
            LexState::Histogram => self.lex_histogram(),
            LexState::HistogramDescriptor => self.lex_histogram_descriptor(),
            LexState::Buckets => self.lex_buckets(),
            LexState::InsideBraces => self.lex_inside_braces(),
            LexState::ValueSequence => self.lex_value_sequence(),
            LexState::Escape => self.lex_escape(),
            LexState::String => self.lex_string(),
            LexState::RawString => self.lex_raw_string(),
            LexState::Space => self.lex_space(),
            LexState::LineComment => self.lex_line_comment(),
            LexState::Number => self.lex_number(),
            LexState::NumberOrDuration => self.lex_number_or_duration(),
            LexState::Identifier => self.lex_identifier(),
            LexState::KeywordOrIdentifier => self.lex_keyword_or_identifier(),
            LexState::DurationExpr => self.lex_duration_expr(),
            LexState::Done => LexState::Done,
        }
    }

    fn lex_statements(&mut self) -> LexState {
        if self.histogram_state != HistogramState::None {
            return LexState::Histogram;
        }
        if self.brace_open {
            return LexState::InsideBraces;
        }
        if self.starts_with("#") {
            return LexState::LineComment;
        }

        match self.next() {
            r if r == EOF_RUNE => match () {
                _ if self.paren_depth != 0 => {
                    self.errorf(format_args!("unclosed left parenthesis"))
                }
                _ if self.bracket_open => self.errorf(format_args!("unclosed left bracket")),
                _ => {
                    self.emit(ItemType::Eof);
                    LexState::Done
                }
            },
            ',' => {
                self.emit(ItemType::Comma);
                LexState::Statements
            }
            r if is_space(r) => LexState::Space,
            '*' => {
                self.emit(ItemType::Mul);
                LexState::Statements
            }
            '/' => {
                self.emit(ItemType::Div);
                LexState::Statements
            }
            '%' => {
                self.emit(ItemType::Mod);
                LexState::Statements
            }
            '+' => {
                self.emit(ItemType::Add);
                LexState::Statements
            }
            '-' => {
                self.emit(ItemType::Sub);
                LexState::Statements
            }
            '^' => {
                self.emit(ItemType::Pow);
                LexState::Statements
            }
            '=' => match self.peek() {
                '=' => {
                    self.next();
                    self.emit(ItemType::Eqlc);
                    LexState::Statements
                }
                '~' => {
                    let t = self.peek();
                    self.errorf(format_args!(
                        "unexpected character after '=': {}",
                        quoted(t)
                    ))
                }
                _ => {
                    self.emit(ItemType::Eql);
                    LexState::Statements
                }
            },
            '!' => {
                let t = self.next();
                if t != '=' {
                    return self.errorf(format_args!(
                        "unexpected character after '!': {}",
                        quoted(t)
                    ));
                }
                self.emit(ItemType::Neq);
                LexState::Statements
            }
            '<' => {
                let t = self.peek();
                if t == '=' {
                    self.next();
                    self.emit(ItemType::Lte);
                } else if t == '/' {
                    self.next();
                    self.emit(ItemType::TrimUpper);
                } else {
                    self.emit(ItemType::Lss);
                }
                LexState::Statements
            }
            '>' => {
                let t = self.peek();
                if t == '=' {
                    self.next();
                    self.emit(ItemType::Gte);
                } else if t == '/' {
                    self.next();
                    self.emit(ItemType::TrimLower);
                } else {
                    self.emit(ItemType::Gtr);
                }
                LexState::Statements
            }
            r if is_digit(r) || (r == '.' && is_digit(self.peek())) => {
                self.backup();
                LexState::NumberOrDuration
            }
            r if r == '"' || r == '\'' => {
                self.string_open = r;
                LexState::String
            }
            '`' => {
                self.string_open = '`';
                LexState::RawString
            }
            r if self.is_name_start(r) || r == ':' => {
                if !self.bracket_open {
                    self.backup();
                    return LexState::KeywordOrIdentifier;
                }
                match r {
                    ':' => {
                        if self.got_colon {
                            return self.errorf(format_args!("unexpected colon {:?}", r));
                        }
                        self.emit(ItemType::Colon);
                        self.got_colon = true;
                        LexState::Statements
                    }
                    _ if is_duration_keyword_start_char(r) => {
                        if self.scan_duration_keyword() {
                            LexState::Statements
                        } else {
                            self.errorf(format_args!(
                                "unexpected character: {}, expected {:?}",
                                quoted(r),
                                ':'
                            ))
                        }
                    }
                    _ => self.errorf(format_args!(
                        "unexpected character: {}, expected {:?}",
                        quoted(r),
                        ':'
                    )),
                }
            }
            '(' => {
                self.emit(ItemType::LeftParen);
                self.paren_depth += 1;
                LexState::Statements
            }
            ')' => {
                self.emit(ItemType::RightParen);
                self.paren_depth -= 1;
                if self.paren_depth < 0 {
                    return self.errorf(format_args!("unexpected right parenthesis {:?}", ')'));
                }
                LexState::Statements
            }
            '{' => {
                self.emit(ItemType::LeftBrace);
                self.brace_open = true;
                LexState::InsideBraces
            }
            '[' => {
                if self.bracket_open {
                    return self.errorf(format_args!("unexpected left bracket {:?}", '['));
                }
                self.got_colon = false;
                self.got_duration = false;
                self.emit(ItemType::LeftBracket);
                if is_space(self.peek()) {
                    self.skip_spaces();
                }
                self.bracket_open = true;
                LexState::DurationExpr
            }
            ']' => {
                if !self.bracket_open {
                    return self.errorf(format_args!("unexpected right bracket {:?}", ']'));
                }
                self.emit(ItemType::RightBracket);
                self.bracket_open = false;
                LexState::Statements
            }
            '@' => {
                self.emit(ItemType::At);
                LexState::Statements
            }
            r => self.errorf(format_args!("unexpected character: {}", quoted(r))),
        }
    }

    fn starts_with(&self, s: &str) -> bool {
        self.input[self.pos as usize..].starts_with(s.as_bytes())
    }

    fn lex_histogram(&mut self) -> LexState {
        match self.histogram_state {
            HistogramState::Mul => {
                self.histogram_state = HistogramState::None;
                self.next();
                self.emit(ItemType::Times);
                return LexState::ValueSequence;
            }
            HistogramState::Add => {
                self.histogram_state = HistogramState::None;
                self.next();
                self.emit(ItemType::Add);
                return LexState::ValueSequence;
            }
            HistogramState::Sub => {
                self.histogram_state = HistogramState::None;
                self.next();
                self.emit(ItemType::Sub);
                return LexState::ValueSequence;
            }
            HistogramState::None | HistogramState::Open => {}
        }

        if self.bracket_open {
            return LexState::Buckets;
        }
        match self.next() {
            r if is_space(r) => {
                self.emit(ItemType::Space);
                LexState::Space
            }
            r if is_alpha(r) => {
                self.backup();
                LexState::HistogramDescriptor
            }
            ':' => {
                self.emit(ItemType::Colon);
                LexState::Histogram
            }
            '-' => {
                self.emit(ItemType::Sub);
                LexState::Histogram
            }
            'x' => {
                self.emit(ItemType::Times);
                LexState::Number
            }
            r if is_digit(r) => {
                self.backup();
                LexState::Number
            }
            '[' => {
                self.bracket_open = true;
                self.got_colon = false;
                self.got_duration = false;
                self.emit(ItemType::LeftBracket);
                LexState::Buckets
            }
            '}' if self.peek() == '}' => {
                self.next();
                self.emit(ItemType::CloseHist);
                match self.peek() {
                    'x' => {
                        self.histogram_state = HistogramState::Mul;
                        LexState::Histogram
                    }
                    '+' => {
                        self.histogram_state = HistogramState::Add;
                        LexState::Histogram
                    }
                    '-' => {
                        self.histogram_state = HistogramState::Sub;
                        LexState::Histogram
                    }
                    _ => {
                        self.histogram_state = HistogramState::None;
                        LexState::ValueSequence
                    }
                }
            }
            r => self.errorf(format_args!(
                "histogram description incomplete unexpected: {}",
                quoted(r)
            )),
        }
    }

    fn lex_histogram_descriptor(&mut self) -> LexState {
        loop {
            match self.next() {
                r if is_alpha(r) => {}
                _ => {
                    self.backup();
                    let word = self.slice_from_start();
                    let lower = word.to_lowercase();
                    if let Some(desc) = histogram_desc().get(lower.as_str()) {
                        if self.peek() == ':' {
                            self.emit(*desc);
                            return LexState::Histogram;
                        }
                        self.errorf(format_args!("missing `:` for histogram descriptor"));
                        return LexState::Statements;
                    }
                    if let Some(desc) = key_map().get(lower.as_str()) {
                        if *desc == ItemType::Number {
                            self.emit(*desc);
                            return LexState::Histogram;
                        }
                    }
                    if let Some(desc) = counter_reset_hints().get(lower.as_str()) {
                        self.emit(*desc);
                        return LexState::Histogram;
                    }
                    self.errorf(format_args!(
                        "bad histogram descriptor found: {}",
                        go_quote(&word)
                    ));
                    return LexState::Statements;
                }
            }
        }
    }

    fn lex_buckets(&mut self) -> LexState {
        match self.next() {
            r if is_space(r) => {
                self.emit(ItemType::Space);
                LexState::Space
            }
            '-' => {
                self.emit(ItemType::Sub);
                LexState::Number
            }
            r if is_digit(r) => {
                self.backup();
                LexState::Number
            }
            ']' => {
                self.bracket_open = false;
                self.emit(ItemType::RightBracket);
                LexState::Histogram
            }
            r if is_alpha(r) => {
                let word = self.slice_from_start();
                if let Some(desc) = key_map().get(word.to_lowercase().as_str()) {
                    if *desc == ItemType::Number {
                        self.emit(*desc);
                        return LexState::Statements;
                    }
                }
                LexState::Buckets
            }
            r => self.errorf(format_args!(
                "invalid character in buckets description: {}",
                quoted(r)
            )),
        }
    }

    fn lex_inside_braces(&mut self) -> LexState {
        if self.starts_with("#") {
            return LexState::LineComment;
        }

        match self.next() {
            r if r == EOF_RUNE => {
                self.errorf(format_args!("unexpected end of input inside braces"))
            }
            r if is_space(r) => LexState::Space,
            r if self.is_name_start(r) => {
                self.backup();
                LexState::Identifier
            }
            ',' => {
                self.emit(ItemType::Comma);
                LexState::InsideBraces
            }
            r if r == '"' || r == '\'' => {
                self.string_open = r;
                LexState::String
            }
            '`' => {
                self.string_open = '`';
                LexState::RawString
            }
            '=' => {
                if self.next() == '~' {
                    self.emit(ItemType::EqlRegex);
                    return LexState::InsideBraces;
                }
                self.backup();
                self.emit(ItemType::Eql);
                LexState::InsideBraces
            }
            '!' => match self.next() {
                '~' => {
                    self.emit(ItemType::NeqRegex);
                    LexState::InsideBraces
                }
                '=' => {
                    self.emit(ItemType::Neq);
                    LexState::InsideBraces
                }
                nr => self.errorf(format_args!(
                    "unexpected character after '!' inside braces: {}",
                    quoted(nr)
                )),
            },
            '{' => self.errorf(format_args!("unexpected left brace {:?}", '{')),
            '}' => {
                self.emit(ItemType::RightBrace);
                self.brace_open = false;
                if self.series_desc {
                    return LexState::ValueSequence;
                }
                LexState::Statements
            }
            r => self.errorf(format_args!(
                "unexpected character inside braces: {}",
                quoted(r)
            )),
        }
    }

    fn lex_value_sequence(&mut self) -> LexState {
        if self.histogram_state != HistogramState::None {
            return LexState::Histogram;
        }
        match self.next() {
            r if r == EOF_RUNE => LexState::Statements,
            '{' if self.peek() == '{' => {
                if self.histogram_state != HistogramState::None {
                    return self.errorf(format_args!("unexpected histogram opening {{{{"));
                }
                self.histogram_state = HistogramState::Open;
                self.next();
                self.emit(ItemType::OpenHist);
                LexState::Histogram
            }
            r if is_space(r) => {
                self.emit(ItemType::Space);
                self.lex_space();
                LexState::ValueSequence
            }
            '+' => {
                self.emit(ItemType::Add);
                LexState::ValueSequence
            }
            '-' => {
                self.emit(ItemType::Sub);
                LexState::ValueSequence
            }
            'x' => {
                self.emit(ItemType::Times);
                LexState::ValueSequence
            }
            '_' => {
                self.emit(ItemType::Blank);
                LexState::ValueSequence
            }
            r if is_digit(r) || (r == '.' && is_digit(self.peek())) => {
                self.backup();
                self.lex_number();
                LexState::ValueSequence
            }
            r if is_alpha(r) => {
                self.backup();
                let next = self.lex_keyword_or_identifier();
                if next == LexState::Done {
                    return LexState::Done;
                }
                LexState::ValueSequence
            }
            r => self.errorf(format_args!(
                "unexpected character in series sequence: {}",
                quoted(r)
            )),
        }
    }

    fn lex_escape(&mut self) -> LexState {
        let mut n: i64;
        let base: u32;
        let max_val: u32;

        let mut ch = self.next();
        match ch {
            'a' | 'b' | 'f' | 'n' | 'r' | 't' | 'v' | '\\' => return LexState::String,
            c if c == self.string_open => return LexState::String,
            '0'..='7' => {
                n = 3;
                base = 8;
                max_val = 255;
            }
            'x' => {
                ch = self.next();
                n = 2;
                base = 16;
                max_val = 255;
            }
            'u' => {
                ch = self.next();
                n = 4;
                base = 16;
                max_val = char::MAX as u32;
            }
            'U' => {
                ch = self.next();
                n = 8;
                base = 16;
                max_val = char::MAX as u32;
            }
            c if c == EOF_RUNE => {
                return self.errorf_resume(
                    format_args!("escape sequence not terminated"),
                    LexState::String,
                );
            }
            _ => {
                return self.errorf_resume(
                    format_args!("unknown escape sequence {}", Self::go_u_escape(ch)),
                    LexState::String,
                );
            }
        }

        let mut x: u32 = 0;
        while n > 0 {
            let d = digit_val(ch);
            if d >= base {
                if ch == EOF_RUNE {
                    return self.errorf_resume(
                        format_args!("escape sequence not terminated"),
                        LexState::String,
                    );
                }
                return self.errorf_resume(
                    format_args!(
                        "illegal character {} in escape sequence",
                        Self::go_u_escape(ch)
                    ),
                    LexState::String,
                );
            }
            x = x * base + d;
            n -= 1;
            if n > 0 {
                ch = self.next();
            }
        }

        if x > max_val || (0xD800..0xE000).contains(&x) {
            return self.errorf_resume(
                format_args!("escape sequence is an invalid Unicode code point"),
                LexState::String,
            );
        }
        LexState::String
    }

    fn skip_spaces(&mut self) {
        while is_space(self.peek()) {
            self.next();
        }
        self.ignore();
    }

    fn lex_string(&mut self) -> LexState {
        loop {
            match self.next() {
                '\\' => return LexState::Escape,
                '\u{fffd}' => {
                    return self
                        .errorf_resume(format_args!("invalid UTF-8 rune"), LexState::String);
                }
                c if c == EOF_RUNE || c == '\n' => {
                    return self.errorf(format_args!("unterminated quoted string"));
                }
                c if c == self.string_open => break,
                _ => {}
            }
        }
        self.emit(ItemType::String);
        LexState::Statements
    }

    fn lex_raw_string(&mut self) -> LexState {
        loop {
            match self.next() {
                '\u{fffd}' => {
                    return self
                        .errorf_resume(format_args!("invalid UTF-8 rune"), LexState::RawString);
                }
                c if c == EOF_RUNE => {
                    return self.errorf(format_args!("unterminated raw string"));
                }
                c if c == self.string_open => break,
                _ => {}
            }
        }
        self.emit(ItemType::String);
        LexState::Statements
    }

    fn lex_space(&mut self) -> LexState {
        while is_space(self.peek()) {
            self.next();
        }
        self.ignore();
        LexState::Statements
    }

    fn lex_line_comment(&mut self) -> LexState {
        self.pos += 1;
        let mut r = self.next();
        while !is_end_of_line(r) && r != EOF_RUNE {
            r = self.next();
        }
        self.backup();
        self.emit(ItemType::Comment);
        LexState::Statements
    }

    fn lex_number(&mut self) -> LexState {
        if !self.scan_number() {
            return self.errorf(format_args!(
                "bad number syntax: {}",
                go_quote(&self.slice_from_start())
            ));
        }
        self.emit(ItemType::Number);
        LexState::Statements
    }

    fn scan_duration_keyword(&mut self) -> bool {
        loop {
            match self.next() {
                r if is_alpha(r) => {}
                _ => {
                    self.backup();
                    let word = self.slice_from_start().to_lowercase();
                    if let Some(tok) = duration_keyword_tokens().get(word.as_str()) {
                        self.emit(*tok);
                        return true;
                    }
                    return false;
                }
            }
        }
    }

    fn lex_number_or_duration(&mut self) -> LexState {
        if self.scan_number() {
            self.emit(ItemType::Number);
            return LexState::Statements;
        }
        if self.accept_remaining_duration() {
            self.backup();
            self.emit(ItemType::Duration);
            return LexState::Statements;
        }
        self.errorf(format_args!(
            "bad number or duration syntax: {}",
            go_quote(&self.slice_from_start())
        ))
    }

    fn accept_remaining_duration(&mut self) -> bool {
        if !self.accept("smhdwy") {
            return false;
        }
        self.accept("s");
        while self.accept("0123456789") {
            while self.accept("0123456789") {}
            if !self.accept("smhdw") {
                return false;
            }
            self.accept("s");
        }
        !is_alpha_numeric(self.next())
    }

    fn scan_number(&mut self) -> bool {
        let initial_pos = self.pos;
        let mut digit_pattern = "0123456789";
        if !self.series_desc && self.accept("0") && self.accept("xX") {
            self.accept("_");
            digit_pattern = "0123456789abcdefABCDEF";
        }
        const DOT_PATTERN: &str = ".";
        const EXPONENT_PATTERN: &str = "eE";
        const UNDERSCORE_PATTERN: &str = "_";
        const DOT_ANTI_PATTERN: &str = "_.";
        const EXPONENT_ANTI_PATTERN: &str = "._eE";
        const UNDERSCORE_ANTI_PATTERN: &str = "._eE";

        self.accept(DOT_PATTERN);
        self.accept(digit_pattern);
        let mut dot_consumed = false;
        let mut exponent_consumed = false;
        let combined = format!(
            "{}{}{}{}",
            digit_pattern, DOT_PATTERN, UNDERSCORE_PATTERN, EXPONENT_PATTERN
        );
        while self.is(&combined) {
            if self.is(DOT_PATTERN) && dot_consumed {
                self.accept(DOT_PATTERN);
                return false;
            }
            if self.is(EXPONENT_PATTERN) && exponent_consumed {
                self.accept(EXPONENT_PATTERN);
                return false;
            }
            if self.accept(DOT_PATTERN) {
                dot_consumed = true;
                if self.accept(DOT_ANTI_PATTERN) {
                    return false;
                }
                if digit_pattern.len() > 10 {
                    return false;
                }
                continue;
            }
            if self.accept(EXPONENT_PATTERN) {
                exponent_consumed = true;
                self.accept("+-");
                if self.accept(EXPONENT_ANTI_PATTERN) || self.peek() == EOF_RUNE {
                    return false;
                }
                continue;
            }
            if self.accept(UNDERSCORE_PATTERN) {
                if self.accept(UNDERSCORE_ANTI_PATTERN) || self.peek() == EOF_RUNE {
                    return false;
                }
                continue;
            }
            self.accept_run(digit_pattern);
        }
        if self.pos == initial_pos {
            return false;
        }
        let r = self.peek();
        (self.series_desc && r == 'x') || !is_alpha_numeric(r)
    }

    fn lex_identifier(&mut self) -> LexState {
        loop {
            let r = self.next();
            if !self.is_name_continue(r) {
                break;
            }
        }
        self.backup();
        self.emit(ItemType::Identifier);
        LexState::Statements
    }

    fn lex_keyword_or_identifier(&mut self) -> LexState {
        loop {
            match self.next() {
                r if self.is_name_continue(r) || r == ':' => {}
                _ => {
                    self.backup();
                    let word = self.slice_from_start();
                    let lower = word.to_lowercase();
                    let mut kw = key_map().get(lower.as_str()).copied();
                    if kw.is_some() {
                        for r in word.chars() {
                            if (r as u32) >= 0x80 {
                                kw = None;
                                break;
                            }
                        }
                    }
                    match kw {
                        Some(k) => {
                            if matches!(
                                k,
                                ItemType::Fill | ItemType::FillLeft | ItemType::FillRight
                            ) && !self.peek_followed_by_left_paren()
                            {
                                self.emit(ItemType::Identifier);
                                break;
                            }
                            self.emit(k);
                        }
                        None => {
                            if !word.contains(':') {
                                self.emit(ItemType::Identifier);
                            } else {
                                self.emit(ItemType::MetricIdentifier);
                            }
                        }
                    }
                    break;
                }
            }
        }
        if self.series_desc && self.peek() != '{' {
            return LexState::ValueSequence;
        }
        LexState::Statements
    }

    fn peek_followed_by_left_paren(&self) -> bool {
        let mut pos = self.pos as usize;
        while pos < self.input.len() {
            let (r, width) = decode_rune(&self.input[pos..]);
            if !is_space(r) {
                return r == '(';
            }
            pos += width as usize;
        }
        false
    }

    fn is_name_start(&self, r: char) -> bool {
        is_alpha(r) || (self.unquoted_utf8_names && (r as u32) >= 0x80 && r.is_alphabetic())
    }

    fn is_name_continue(&self, r: char) -> bool {
        self.is_name_start(r) || is_digit(r) || (self.unquoted_utf8_names && r == '.')
    }

    fn lex_duration_expr(&mut self) -> LexState {
        match self.next() {
            c if c == EOF_RUNE => self.errorf(format_args!(
                "unexpected end of input in duration expression"
            )),
            ']' => {
                self.emit(ItemType::RightBracket);
                self.bracket_open = false;
                self.got_colon = false;
                LexState::Statements
            }
            ':' => {
                self.emit(ItemType::Colon);
                if !self.got_duration {
                    return self.errorf(format_args!(
                        "unexpected colon before duration in duration expression"
                    ));
                }
                if self.got_colon {
                    return self.errorf(format_args!(
                        "unexpected repeated colon in duration expression"
                    ));
                }
                self.got_colon = true;
                LexState::DurationExpr
            }
            '(' => {
                self.emit(ItemType::LeftParen);
                self.paren_depth += 1;
                LexState::DurationExpr
            }
            ')' => {
                self.emit(ItemType::RightParen);
                self.paren_depth -= 1;
                if self.paren_depth < 0 {
                    return self.errorf(format_args!("unexpected right parenthesis {:?}", ')'));
                }
                LexState::DurationExpr
            }
            r if is_space(r) => {
                self.skip_spaces();
                LexState::DurationExpr
            }
            '+' => {
                self.emit(ItemType::Add);
                LexState::DurationExpr
            }
            '-' => {
                self.emit(ItemType::Sub);
                LexState::DurationExpr
            }
            '*' => {
                self.emit(ItemType::Mul);
                LexState::DurationExpr
            }
            '/' => {
                self.emit(ItemType::Div);
                LexState::DurationExpr
            }
            '%' => {
                self.emit(ItemType::Mod);
                LexState::DurationExpr
            }
            '^' => {
                self.emit(ItemType::Pow);
                LexState::DurationExpr
            }
            ',' => {
                self.emit(ItemType::Comma);
                LexState::DurationExpr
            }
            r if is_duration_keyword_start_char(r) => {
                if self.scan_duration_keyword() {
                    self.got_duration = true;
                    LexState::DurationExpr
                } else {
                    self.errorf(format_args!(
                        "unexpected character in duration expression: {}",
                        quoted(r)
                    ))
                }
            }
            r if is_digit(r) || (r == '.' && is_digit(self.peek())) => {
                self.backup();
                self.got_duration = true;
                LexState::NumberOrDuration
            }
            r => self.errorf(format_args!(
                "unexpected character in duration expression: {}",
                quoted(r)
            )),
        }
    }

    /// Only use when outside string literals.
    pub fn find_prev_right_paren(&self, fallback_pos: Pos) -> Pos {
        if fallback_pos <= 0
            || fallback_pos > self.input.len() as Pos
            || self.last_pos <= 0
            || self.last_pos >= self.input.len() as Pos
            || self.input[self.last_pos as usize] != b')'
        {
            return fallback_pos;
        }
        let mut i = self.last_pos - 1;
        while i > 0 {
            match self.input[i as usize] {
                b')' => return i + 1,
                c if is_space(c as char) => {}
                _ => return fallback_pos,
            }
            i -= 1;
        }
        fallback_pos
    }

    /// Resets the lexer to scan a new input with the same options.
    pub fn reset(&mut self, input: &str, unquoted_utf8_names: bool) {
        let mut fresh = Lexer::new(input);
        fresh.unquoted_utf8_names = unquoted_utf8_names;
        *self = fresh;
    }
}

fn duration_keyword_tokens() -> &'static HashMap<&'static str, ItemType> {
    static MAP: LazyLock<HashMap<&'static str, ItemType>> = LazyLock::new(|| {
        let mut m = HashMap::new();
        m.insert("step", ItemType::Step);
        m.insert("range", ItemType::Range);
        m.insert("max_of", ItemType::MaxOf);
        m.insert("min_of", ItemType::MinOf);
        m
    });
    &MAP
}

fn decode_rune(bytes: &[u8]) -> (char, i64) {
    // A rune is at most 4 bytes: validating more of the input changes nothing but the cost.
    let bytes = &bytes[..bytes.len().min(4)];
    match std::str::from_utf8(bytes) {
        Ok(s) => {
            let r = s.chars().next().unwrap_or(EOF_RUNE);
            (r, r.len_utf8() as i64)
        }
        Err(e) => {
            let valid = e.valid_up_to();
            if valid > 0 {
                let r = std::str::from_utf8(&bytes[..valid])
                    .ok()
                    .and_then(|s| s.chars().next())
                    .unwrap_or('�');
                (r, r.len_utf8() as i64)
            } else {
                ('�', 1)
            }
        }
    }
}

fn is_duration_keyword_start_char(r: char) -> bool {
    static CHARS: LazyLock<HashSet<char>> = LazyLock::new(|| {
        let mut s = HashSet::new();
        for kw in duration_keyword_tokens().keys() {
            if let Some(c) = kw.chars().next() {
                s.insert(c.to_ascii_lowercase());
            }
        }
        s
    });
    CHARS.contains(&r.to_ascii_lowercase())
}

fn digit_val(ch: char) -> u32 {
    match ch {
        '0'..='9' => ch as u32 - '0' as u32,
        'a'..='f' => ch as u32 - 'a' as u32 + 10,
        'A'..='F' => ch as u32 - 'A' as u32 + 10,
        _ => 16,
    }
}

pub(crate) fn is_space(r: char) -> bool {
    r == ' ' || r == '\t' || r == '\n' || r == '\r'
}

fn is_end_of_line(r: char) -> bool {
    r == '\r' || r == '\n'
}

pub(crate) fn is_alpha_numeric(r: char) -> bool {
    is_alpha(r) || is_digit(r)
}

pub(crate) fn is_digit(r: char) -> bool {
    r.is_ascii_digit()
}

pub(crate) fn is_alpha(r: char) -> bool {
    r == '_' || r.is_ascii_lowercase() || r.is_ascii_uppercase()
}

/// Creates a lexer for the input.
pub fn lex(input: &str) -> Lexer {
    Lexer::new(input)
}

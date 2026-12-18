//! Rule-group formatting, parsing and validation.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rulespb/compat.go and
//! github.com/prometheus/prometheus/model/rulefmt/rulefmt.go.

use std::collections::BTreeMap;

use crate::engine::parse_alert_template_test;
use mimir_config::{format_model_duration, parse_model_duration};
use mimir_promql::labels::{Labels, LabelsBuilder, ValidationScheme};
use mimir_promql::promqlext::parse_expr;
use mimir_promql::Expr;
use mimir_proto::compat::{from_labels_to_label_adapters, PromLabel};
use mimir_proto::rulespb::{FormattedRule, FormattedRuleGroup, RuleGroupDesc};
use serde_yaml::{Mapping, Value};

pub const METRIC_NAME: &str = "__name__";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleGroupValidationError {
    pub message: String,
}

impl std::fmt::Display for RuleGroupValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RuleGroupValidationError {}

fn err(message: impl Into<String>) -> RuleGroupValidationError {
    RuleGroupValidationError {
        message: message.into(),
    }
}

/// yaml.v3 node positions used by rulefmt's validation errors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NodePos {
    pub line: usize,
    pub column: usize,
}

impl NodePos {
    fn is_set(self) -> bool {
        self.line != 0
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuleNodePositions {
    pub record: NodePos,
    pub alert: NodePos,
    pub expr: NodePos,
    pub metadata: NodePos,
    pub metadata_type: NodePos,
    pub metadata_help: NodePos,
    pub metadata_unit: NodePos,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ParsedRuleGroup {
    pub group: FormattedRuleGroup,
    pub rule_metadata: Vec<Option<RuleMetadata>>,
    pub rule_positions: Vec<RuleNodePositions>,
    pub evaluation_delay: Option<i64>,
    pub query_offset: Option<i64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuleMetadata {
    pub metric_type: String,
}

fn rule_metadata_field(map: &Mapping) -> Result<Option<RuleMetadata>, RuleGroupValidationError> {
    match get(map, "metadata") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Mapping(values)) => {
            let mut metadata = RuleMetadata::default();
            if let Some(v) = get(values, "type") {
                metadata.metric_type = scalar_string(v)?;
            }
            Ok(Some(metadata))
        }
        Some(_) => Err(err("cannot unmarshal metadata into metadata.Metadata")),
    }
}

fn key(s: &str) -> Value {
    Value::String(s.to_string())
}

fn get<'a>(map: &'a Mapping, name: &str) -> Option<&'a Value> {
    map.get(key(name))
}

fn string_field(
    map: &Mapping,
    name: &str,
    default: &mut String,
) -> Result<(), RuleGroupValidationError> {
    if let Some(v) = get(map, name) {
        *default = scalar_string(v)?;
    }
    Ok(())
}

fn duration_field(map: &Mapping, name: &str) -> Result<Option<i64>, RuleGroupValidationError> {
    let Some(v) = get(map, name) else {
        return Ok(None);
    };
    if v.is_null() {
        return Ok(None);
    }
    if let Some(n) = v.as_i64() {
        if n == 0 {
            return Ok(Some(0));
        }
        return Err(err(format!(
            "cannot unmarshal non-zero integer {n} into time.Duration"
        )));
    }
    if let Some(s) = v.as_str() {
        return parse_model_duration(s)
            .map(Some)
            .map_err(|e| err(format!("invalid {name}: {e}")));
    }
    Err(err(format!("invalid {name}")))
}

/// A YAML scalar decoded into a Go string field (yaml.v3 keeps the scalar's
/// text for any non-binary scalar; null decodes to "").
fn scalar_string(v: &Value) -> Result<String, RuleGroupValidationError> {
    match v {
        Value::String(s) => Ok(s.clone()),
        Value::Number(n) => Ok(n.to_string()),
        Value::Bool(b) => Ok(b.to_string()),
        Value::Null => Ok(String::new()),
        Value::Sequence(_) => Err(err("cannot unmarshal !!seq into string")),
        Value::Mapping(_) => Err(err("cannot unmarshal !!map into string")),
        Value::Tagged(t) => scalar_string(&t.value),
    }
}

fn labels_field(map: &Mapping, name: &str) -> Result<Vec<PromLabel>, RuleGroupValidationError> {
    let mut out = Vec::new();
    match get(map, name) {
        None | Some(Value::Null) => {}
        Some(Value::Mapping(values)) => {
            for (k, v) in values {
                out.push(PromLabel {
                    name: scalar_string(k)?,
                    value: scalar_string(v)?,
                });
            }
        }
        Some(_) => {
            return Err(err(format!(
                "cannot unmarshal {name} into map[string]string"
            )))
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

fn parse_rule(
    value: &Value,
    rule_idx: usize,
) -> Result<(FormattedRule, Option<RuleMetadata>), RuleGroupValidationError> {
    let Value::Mapping(map) = value else {
        return Err(err(format!("rule {rule_idx} must be a map")));
    };
    let mut rule = FormattedRule {
        labels: labels_field(map, "labels")?,
        annotations: labels_field(map, "annotations")?,
        ..Default::default()
    };
    string_field(map, "record", &mut rule.record)?;
    string_field(map, "alert", &mut rule.alert)?;
    string_field(map, "expr", &mut rule.expr)?;
    rule.for_nanos = duration_field(map, "for")?.unwrap_or(0);
    rule.keep_firing_for_nanos = duration_field(map, "keep_firing_for")?.unwrap_or(0);
    Ok((rule, rule_metadata_field(map)?))
}

pub fn parse_rule_group(yaml: &str) -> Result<ParsedRuleGroup, RuleGroupValidationError> {
    let rule_positions = rule_group_node_positions(yaml);
    let value: Value = if yaml.trim().is_empty() {
        Value::Mapping(Mapping::new())
    } else {
        serde_yaml::from_str(yaml).map_err(|e| err(e.to_string()))?
    };
    let Value::Mapping(map) = value else {
        return Ok(ParsedRuleGroup::default());
    };
    let mut group = FormattedRuleGroup {
        name: String::new(),
        labels: labels_field(&map, "labels")?,
        ..Default::default()
    };
    string_field(&map, "name", &mut group.name)?;
    group.interval_nanos = duration_field(&map, "interval")?.unwrap_or(0);
    let evaluation_delay = duration_field(&map, "evaluation_delay")?;
    let query_offset = duration_field(&map, "query_offset")?;
    group.evaluation_delay_nanos = evaluation_delay.filter(|v| *v > 0).unwrap_or(0);
    group.query_offset_nanos = query_offset.filter(|v| *v > 0).unwrap_or(0);
    if let Some(Value::Sequence(values)) = get(&map, "source_tenants") {
        group.source_tenants = values
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect();
    }
    if let Some(v) = get(&map, "align_evaluation_time_on_interval") {
        group.align_evaluation_time_on_interval = v.as_bool().unwrap_or(false);
    }
    if let Some(v) = get(&map, "limit") {
        group.limit = v.as_i64().unwrap_or(0) as i32;
    }
    let mut rule_metadata = Vec::new();
    if let Some(Value::Sequence(rules)) = get(&map, "rules") {
        for (i, v) in rules.iter().enumerate() {
            let (rule, metadata) = parse_rule(v, i)?;
            group.rules.push(rule);
            rule_metadata.push(metadata);
        }
    }
    Ok(ParsedRuleGroup {
        group,
        rule_metadata,
        rule_positions,
        evaluation_delay,
        query_offset,
    })
}

/// Reads rulefmt.RuleNode positions (line/column) from the YAML document.
fn rule_group_node_positions(yaml: &str) -> Vec<RuleNodePositions> {
    use mimir_config::yaml_v3::{parse_first_document, Document, Kind};

    fn resolve(doc: &Document, mut index: usize) -> usize {
        let mut hops = 0;
        while let Some(target) = doc.nodes.get(index).and_then(|node| node.alias) {
            index = target;
            hops += 1;
            if hops > 64 {
                break;
            }
        }
        index
    }
    fn pos(doc: &Document, index: usize) -> NodePos {
        doc.nodes
            .get(resolve(doc, index))
            .map(|node| NodePos {
                line: node.line,
                column: node.column,
            })
            .unwrap_or_default()
    }
    fn mapping_get(doc: &Document, index: usize, key: &str) -> Option<usize> {
        let node = doc.nodes.get(resolve(doc, index))?;
        if node.kind != Kind::Mapping {
            return None;
        }
        let mut found = None;
        for pair in node.content.chunks(2) {
            if pair.len() != 2 {
                continue;
            }
            if doc.nodes.get(resolve(doc, pair[0]))?.value == key {
                found = Some(pair[1]);
            }
        }
        found
    }
    fn sequence_items(doc: &Document, index: usize) -> Vec<usize> {
        let node = doc.nodes.get(resolve(doc, index));
        match node {
            Some(node) if node.kind == Kind::Sequence => node.content.clone(),
            _ => Vec::new(),
        }
    }

    let Ok(Some(doc)) = parse_first_document(yaml.as_bytes()) else {
        return Vec::new();
    };
    let root = doc.nodes.get(doc.root).map(|node| {
        if node.kind == Kind::Document {
            node.content.first().copied().unwrap_or(doc.root)
        } else {
            doc.root
        }
    });
    let Some(root) = root else {
        return Vec::new();
    };
    let Some(rules) = mapping_get(&doc, root, "rules") else {
        return Vec::new();
    };
    sequence_items(&doc, rules)
        .into_iter()
        .map(|rule| {
            let node = |field| {
                mapping_get(&doc, rule, field)
                    .map(|n| pos(&doc, n))
                    .unwrap_or_default()
            };
            let metadata = mapping_get(&doc, rule, "metadata");
            RuleNodePositions {
                record: node("record"),
                alert: node("alert"),
                expr: node("expr"),
                metadata: metadata.map(|n| pos(&doc, n)).unwrap_or_default(),
                metadata_type: metadata
                    .and_then(|m| mapping_get(&doc, m, "type"))
                    .map(|n| pos(&doc, n))
                    .unwrap_or_default(),
                metadata_help: metadata
                    .and_then(|m| mapping_get(&doc, m, "help"))
                    .map(|n| pos(&doc, n))
                    .unwrap_or_default(),
                metadata_unit: metadata
                    .and_then(|m| mapping_get(&doc, m, "unit"))
                    .map(|n| pos(&doc, n))
                    .unwrap_or_default(),
            }
        })
        .collect()
}

// ---------------------------------------------------------------------------
// YAML encoding matching gopkg.in/yaml.v3 (indent 4) for rulefmt types.

#[derive(Clone, Debug)]
pub enum YamlNode {
    /// A Go string, quoted as yaml.v3 does.
    Str(String),
    /// A pre-rendered plain scalar (durations, ints, bools).
    Raw(String),
    Map(Vec<(String, YamlNode)>),
    Seq(Vec<YamlNode>),
}

/// yaml.v3 keyList.Less: natural ordering of map keys.
pub fn yaml_key_less(a: &str, b: &str) -> bool {
    let ar: Vec<char> = a.chars().collect();
    let br: Vec<char> = b.chars().collect();
    let mut i = 0;
    while i < ar.len() && i < br.len() {
        if ar[i] == br[i] {
            i += 1;
            continue;
        }
        let al = ar[i].is_alphabetic();
        let bl = br[i].is_alphabetic();
        if al && bl {
            return ar[i] < br[i];
        }
        if al || bl {
            return bl;
        }
        let (mut an, mut bn) = (0i64, 0i64);
        if ar[i] == '0' || br[i] == '0' {
            let mut j = i;
            while j > 0 && ar[j - 1].is_ascii_digit() {
                j -= 1;
                if ar[j] != '0' {
                    an = 1;
                    bn = 1;
                    break;
                }
            }
        }
        let mut ai = i;
        while ai < ar.len() && ar[ai].is_ascii_digit() {
            an = an.wrapping_mul(10).wrapping_add(ar[ai] as i64 - '0' as i64);
            ai += 1;
        }
        let mut bi = i;
        while bi < br.len() && br[bi].is_ascii_digit() {
            bn = bn.wrapping_mul(10).wrapping_add(br[bi] as i64 - '0' as i64);
            bi += 1;
        }
        if an != bn {
            return an < bn;
        }
        if ai != bi {
            return ai < bi;
        }
        return ar[i] < br[i];
    }
    ar.len() < br.len()
}

fn sort_yaml_keys<T>(entries: &mut [(String, T)]) {
    entries.sort_by(|x, y| {
        if yaml_key_less(&x.0, &y.0) {
            std::cmp::Ordering::Less
        } else if yaml_key_less(&y.0, &x.0) {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    });
}

/// Whether yaml.v3 resolves the plain scalar to a non-string tag (so the
/// string must be quoted to round-trip).
fn resolves_to_non_string(s: &str) -> bool {
    match s {
        "" | "~" | "null" | "Null" | "NULL" | "true" | "True" | "TRUE" | "false" | "False"
        | "FALSE" | ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF" | "-.inf" | "-.Inf"
        | "-.INF" | ".nan" | ".NaN" | ".NAN" | "<<" => return true,
        _ => {}
    }
    if matches!(
        s,
        "y" | "Y"
            | "yes"
            | "Yes"
            | "YES"
            | "n"
            | "N"
            | "no"
            | "No"
            | "NO"
            | "on"
            | "On"
            | "ON"
            | "off"
            | "Off"
            | "OFF"
    ) {
        return true;
    }
    let first = s.as_bytes()[0];
    if !(first.is_ascii_digit() || matches!(first, b'-' | b'+' | b'.')) {
        return false;
    }
    let plain = s.replace('_', "");
    let (neg, body) = match plain.strip_prefix(['-', '+']) {
        Some(b) => (true, b),
        None => (false, plain.as_str()),
    };
    let _ = neg;
    if !body.is_empty() {
        if let Some(h) = body.strip_prefix("0x") {
            if !h.is_empty() && h.chars().all(|c| c.is_ascii_hexdigit()) {
                return true;
            }
        }
        if let Some(o) = body.strip_prefix("0o") {
            if !o.is_empty() && o.chars().all(|c| ('0'..='7').contains(&c)) {
                return true;
            }
        }
        if let Some(bin) = body.strip_prefix("0b") {
            if !bin.is_empty() && bin.chars().all(|c| c == '0' || c == '1') {
                return true;
            }
        }
        if body.chars().all(|c| c.is_ascii_digit()) {
            return true;
        }
    }
    let float_re = regex_lite_float(&plain);
    if float_re {
        return true;
    }
    is_base60_float(s) || is_yaml_timestamp(s)
}

fn regex_lite_float(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    if i < b.len() && (b[i] == b'-' || b[i] == b'+') {
        i += 1;
    }
    let digits_start = i;
    while i < b.len() && b[i].is_ascii_digit() {
        i += 1;
    }
    let int_digits = i - digits_start;
    if i < b.len() && b[i] == b'.' {
        i += 1;
        let frac_start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if int_digits == 0 && i == frac_start {
            return false;
        }
    } else if int_digits == 0 {
        return false;
    }
    if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
        i += 1;
        if i < b.len() && (b[i] == b'-' || b[i] == b'+') {
            i += 1;
        }
        let exp_start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == exp_start {
            return false;
        }
    }
    i == b.len()
}

fn is_base60_float(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    if i < b.len() && (b[i] == b'-' || b[i] == b'+') {
        i += 1;
    }
    if i >= b.len() || !(b'1'..=b'9').contains(&b[i]) {
        return false;
    }
    while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'_') {
        i += 1;
    }
    let mut groups = 0;
    while i < b.len() && b[i] == b':' {
        i += 1;
        if i < b.len() && (b'0'..=b'5').contains(&b[i]) {
            i += 1;
        }
        if i >= b.len() || !b[i].is_ascii_digit() {
            return false;
        }
        i += 1;
        groups += 1;
    }
    if groups == 0 {
        return false;
    }
    if i < b.len() && b[i] == b'.' {
        i += 1;
        while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'_') {
            i += 1;
        }
    }
    i == b.len()
}

fn is_yaml_timestamp(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 10 || !b[..4].iter().all(u8::is_ascii_digit) || b[4] != b'-' {
        return false;
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.fZ",
        "%Y-%m-%dT%H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%dt%H:%M:%S%.f%:z",
    ] {
        if chrono::DateTime::parse_from_str(s, fmt).is_ok() {
            return true;
        }
    }
    for fmt in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if chrono::NaiveDateTime::parse_from_str(s, fmt).is_ok() {
            return true;
        }
    }
    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok()
}

/// libyaml yaml_emitter_analyze_scalar (block context).
fn plain_allowed(s: &str) -> (bool, bool) {
    let chars: Vec<char> = s.chars().collect();
    if chars.is_empty() {
        return (false, true);
    }
    if s.starts_with("---") || s.starts_with("...") {
        return (false, true);
    }
    let mut block_indicators = false;
    let mut special = false;
    let mut leading_space = false;
    let mut trailing_space = false;
    let mut line_break = false;
    let is_blank =
        |c: Option<&char>| matches!(c, None | Some(' ') | Some('\t') | Some('\n') | Some('\r'));
    for (i, &c) in chars.iter().enumerate() {
        let next = chars.get(i + 1);
        if i == 0 {
            match c {
                '#' | ',' | '[' | ']' | '{' | '}' | '&' | '*' | '!' | '|' | '>' | '\'' | '"'
                | '%' | '@' | '`' => block_indicators = true,
                '?' | ':' | '-' if is_blank(next) => block_indicators = true,
                _ => {}
            }
        } else {
            match c {
                ':' if is_blank(next) => block_indicators = true,
                '#' if matches!(chars[i - 1], ' ' | '\t') => block_indicators = true,
                _ => {}
            }
        }
        if !yaml_printable(c) {
            special = true;
        }
        if c == '\n' || c == '\r' {
            line_break = true;
        }
        if c == ' ' {
            if i == 0 {
                leading_space = true;
            }
            if i == chars.len() - 1 {
                trailing_space = true;
            }
        }
    }
    let plain = !(block_indicators || special || leading_space || trailing_space || line_break);
    let single = !special && !line_break;
    (plain, single)
}

/// libyaml is_printable.
fn yaml_printable(c: char) -> bool {
    let v = c as u32;
    v == 0x0A
        || (0x20..=0x7E).contains(&v)
        || v == 0x85
        || ((0xA0..=0xD7FF).contains(&v))
        || ((0xE000..=0xFFFD).contains(&v) && v != 0xFEFF)
        || (0x10000..=0x10FFFF).contains(&v)
}

fn yaml_single_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn yaml_double_quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\0' => out.push_str("\\0"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{b}' => out.push_str("\\v"),
            '\u{c}' => out.push_str("\\f"),
            '\u{1b}' => out.push_str("\\e"),
            '\u{85}' => out.push_str("\\N"),
            '\u{a0}' => out.push_str("\\_"),
            '\u{2028}' => out.push_str("\\L"),
            '\u{2029}' => out.push_str("\\P"),
            c if c.is_control() => out.push_str(&format!("\\x{:02X}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// A Go string rendered as yaml.v3 does (plain, single or double quoted).
pub fn yaml_string(s: &str) -> String {
    if resolves_to_non_string(s) {
        return yaml_double_quote(s);
    }
    let (plain, single) = plain_allowed(s);
    if plain {
        s.to_string()
    } else if single {
        yaml_single_quote(s)
    } else {
        yaml_double_quote(s)
    }
}

fn scalar_text(node: &YamlNode) -> Option<String> {
    match node {
        YamlNode::Str(s) => Some(yaml_string(s)),
        YamlNode::Raw(s) => Some(s.clone()),
        YamlNode::Map(m) if m.is_empty() => Some("{}".into()),
        YamlNode::Seq(s) if s.is_empty() => Some("[]".into()),
        _ => None,
    }
}

/// yaml.v3 renders multi-line strings in block context as literal scalars
/// when libyaml allows it; returns the header (e.g. "|-") or None.
fn literal_header(s: &str) -> Option<String> {
    if !s.contains('\n') {
        return None;
    }
    let chars: Vec<char> = s.chars().collect();
    let special = chars.iter().any(|&c| c != '\n' && !yaml_printable(c));
    let space_break = chars.windows(2).any(|w| w[0] == ' ' && w[1] == '\n');
    let trailing_space = chars.last() == Some(&' ');
    if special || space_break || trailing_space {
        return None;
    }
    let mut header = String::from("|");
    if matches!(chars.first(), Some(' ') | Some('\n')) {
        header.push('4');
    }
    let trailing_breaks = chars.iter().rev().take_while(|&&c| c == '\n').count();
    match trailing_breaks {
        0 => header.push('-'),
        1 => {}
        _ => header.push('+'),
    }
    Some(header)
}

fn emit_map(
    out: &mut String,
    entries: &[(String, YamlNode)],
    col: usize,
    recorded: usize,
    first_inline: bool,
) {
    for (idx, (key, value)) in entries.iter().enumerate() {
        if !(first_inline && idx == 0) {
            out.push_str(&" ".repeat(col));
        }
        out.push_str(&yaml_string(key));
        out.push(':');
        if let YamlNode::Str(s) = value {
            if let Some(header) = literal_header(s) {
                out.push(' ');
                out.push_str(&header);
                out.push('\n');
                let body = s.strip_suffix('\n').unwrap_or(s);
                for line in body.split('\n') {
                    if !line.is_empty() {
                        out.push_str(&" ".repeat(recorded + 4));
                        out.push_str(line);
                    }
                    out.push('\n');
                }
                continue;
            }
        }
        match scalar_text(value) {
            Some(text) => {
                out.push(' ');
                out.push_str(&text);
                out.push('\n');
            }
            None => {
                out.push('\n');
                emit_block(out, value, recorded + 4);
            }
        }
    }
}

fn emit_block(out: &mut String, node: &YamlNode, col: usize) {
    match node {
        YamlNode::Map(entries) => emit_map(out, entries, col, col, false),
        YamlNode::Seq(items) => {
            for item in items {
                out.push_str(&" ".repeat(col));
                out.push_str("- ");
                match item {
                    YamlNode::Map(entries) if !entries.is_empty() => {
                        emit_map(out, entries, col + 2, col, true)
                    }
                    other => {
                        out.push_str(&scalar_text(other).unwrap_or_default());
                        out.push('\n');
                    }
                }
            }
        }
        other => {
            out.push_str(&" ".repeat(col));
            out.push_str(&scalar_text(other).unwrap_or_default());
            out.push('\n');
        }
    }
}

/// yaml.Marshal of a document.
pub fn yaml_marshal(node: &YamlNode) -> String {
    let mut out = String::new();
    match scalar_text(node) {
        Some(text) => {
            out.push_str(&text);
            out.push('\n');
        }
        None => emit_block(&mut out, node, 0),
    }
    out
}

fn labels_node(labels: &[PromLabel]) -> YamlNode {
    let mut entries: Vec<(String, YamlNode)> = labels
        .iter()
        .map(|l| (l.name.clone(), YamlNode::Str(l.value.clone())))
        .collect();
    sort_yaml_keys(&mut entries);
    YamlNode::Map(entries)
}

fn rule_node(rule: &FormattedRule) -> YamlNode {
    let mut m = Vec::new();
    if !rule.record.is_empty() {
        m.push(("record".to_string(), YamlNode::Str(rule.record.clone())));
    }
    if !rule.alert.is_empty() {
        m.push(("alert".to_string(), YamlNode::Str(rule.alert.clone())));
    }
    m.push(("expr".to_string(), YamlNode::Str(rule.expr.clone())));
    if rule.for_nanos != 0 {
        m.push((
            "for".to_string(),
            YamlNode::Raw(format_model_duration(rule.for_nanos)),
        ));
    }
    if rule.keep_firing_for_nanos != 0 {
        m.push((
            "keep_firing_for".to_string(),
            YamlNode::Raw(format_model_duration(rule.keep_firing_for_nanos)),
        ));
    }
    if !rule.labels.is_empty() {
        m.push(("labels".to_string(), labels_node(&rule.labels)));
    }
    if !rule.annotations.is_empty() {
        m.push(("annotations".to_string(), labels_node(&rule.annotations)));
    }
    YamlNode::Map(m)
}

/// rulefmt.RuleGroup as a YAML node, in the struct's field order.
pub fn rule_group_node(group: &FormattedRuleGroup) -> YamlNode {
    let mut m = vec![("name".to_string(), YamlNode::Str(group.name.clone()))];
    if group.interval_nanos != 0 {
        m.push((
            "interval".to_string(),
            YamlNode::Raw(format_model_duration(group.interval_nanos)),
        ));
    }
    if group.evaluation_delay_nanos != 0 {
        m.push((
            "evaluation_delay".to_string(),
            YamlNode::Raw(format_model_duration(group.evaluation_delay_nanos)),
        ));
    }
    if group.query_offset_nanos != 0 {
        m.push((
            "query_offset".to_string(),
            YamlNode::Raw(format_model_duration(group.query_offset_nanos)),
        ));
    }
    if group.limit != 0 {
        m.push(("limit".to_string(), YamlNode::Raw(group.limit.to_string())));
    }
    m.push((
        "rules".to_string(),
        YamlNode::Seq(group.rules.iter().map(rule_node).collect()),
    ));
    if !group.labels.is_empty() {
        m.push(("labels".to_string(), labels_node(&group.labels)));
    }
    if !group.source_tenants.is_empty() {
        m.push((
            "source_tenants".to_string(),
            YamlNode::Seq(
                group
                    .source_tenants
                    .iter()
                    .map(|t| YamlNode::Str(t.clone()))
                    .collect(),
            ),
        ));
    }
    if group.align_evaluation_time_on_interval {
        m.push((
            "align_evaluation_time_on_interval".to_string(),
            YamlNode::Raw("true".into()),
        ));
    }
    YamlNode::Map(m)
}

pub fn format_rule_group(group: &FormattedRuleGroup) -> String {
    yaml_marshal(&rule_group_node(group))
}

/// rulefmt.RuleGroups ({groups: [...]}) as written by the mapper.
pub fn format_rule_groups(groups: &[FormattedRuleGroup]) -> String {
    yaml_marshal(&YamlNode::Map(vec![(
        "groups".to_string(),
        YamlNode::Seq(groups.iter().map(rule_group_node).collect()),
    )]))
}

/// map[namespace][]rulefmt.RuleGroup as a YAML node.
pub fn namespaces_node(by_namespace: &BTreeMap<String, Vec<FormattedRuleGroup>>) -> YamlNode {
    let mut entries: Vec<(String, YamlNode)> = by_namespace
        .iter()
        .map(|(ns, groups)| {
            (
                ns.clone(),
                YamlNode::Seq(groups.iter().map(rule_group_node).collect()),
            )
        })
        .collect();
    sort_yaml_keys(&mut entries);
    YamlNode::Map(entries)
}

pub trait RuleGroupListExt {
    fn formatted_by_namespace(&self) -> BTreeMap<String, Vec<FormattedRuleGroup>>;
    fn to_yaml_by_namespace(&self) -> String;
}

impl RuleGroupListExt for Vec<RuleGroupDesc> {
    fn formatted_by_namespace(&self) -> BTreeMap<String, Vec<FormattedRuleGroup>> {
        let mut out: BTreeMap<String, Vec<FormattedRuleGroup>> = BTreeMap::new();
        for group in self {
            out.entry(group.namespace.clone())
                .or_default()
                .push(FormattedRuleGroup::from_proto(group));
        }
        out
    }

    fn to_yaml_by_namespace(&self) -> String {
        yaml_marshal(&namespaces_node(&self.formatted_by_namespace()))
    }
}

pub trait RuleGroupDescExt {
    fn validation_errors(&self, federation_enabled: bool, scheme: ValidationScheme) -> Vec<String>;

    fn validation_errors_with_metadata(
        &self,
        federation_enabled: bool,
        scheme: ValidationScheme,
        metadata: &[Option<RuleMetadata>],
    ) -> Vec<String>;

    fn validation_errors_with_metadata_and_positions(
        &self,
        federation_enabled: bool,
        scheme: ValidationScheme,
        metadata: &[Option<RuleMetadata>],
        positions: &[RuleNodePositions],
    ) -> Vec<String>;
}

fn validation_error(
    group_name: &str,
    rule_idx: usize,
    rule_name: &str,
    message: String,
    node: Option<NodePos>,
    alt: Option<NodePos>,
) -> String {
    // rulefmt always passes pointers to RuleNode.Record/Alert/Expr, even when
    // the field is absent. A missing field is the zero yaml.Node and prints
    // "0:0:". Errors without a node at all (label/template validation) print
    // no position.
    let prefix = match (node, alt) {
        (Some(node), Some(alt)) => format!(
            "{}:{}: {}:{}: ",
            node.line, node.column, alt.line, alt.column
        ),
        (Some(node), None) => format!("{}:{}: ", node.line, node.column),
        (None, _) => String::new(),
    };
    format!("{prefix}group {group_name}, rule {rule_idx}, {rule_name}: {message}")
}

const VALID_METRIC_TYPES: &[&str] = &[
    "counter",
    "gauge",
    "histogram",
    "gaugehistogram",
    "summary",
    "info",
    "stateset",
    "unknown",
];

impl RuleGroupDescExt for RuleGroupDesc {
    fn validation_errors(&self, federation_enabled: bool, scheme: ValidationScheme) -> Vec<String> {
        self.validation_errors_with_metadata(federation_enabled, scheme, &[])
    }

    fn validation_errors_with_metadata(
        &self,
        federation_enabled: bool,
        scheme: ValidationScheme,
        metadata: &[Option<RuleMetadata>],
    ) -> Vec<String> {
        self.validation_errors_with_metadata_and_positions(
            federation_enabled,
            scheme,
            metadata,
            &[],
        )
    }

    fn validation_errors_with_metadata_and_positions(
        &self,
        federation_enabled: bool,
        scheme: ValidationScheme,
        metadata: &[Option<RuleMetadata>],
        positions: &[RuleNodePositions],
    ) -> Vec<String> {
        let mut errors = Vec::new();
        if self.name.is_empty() {
            errors.push("invalid rules configuration: rule group name must not be empty".into());
            return errors;
        }
        if self.rules.is_empty() {
            errors.push(format!(
                "invalid rules configuration: rule group '{}' has no rules",
                self.name
            ));
            return errors;
        }
        if !federation_enabled && !self.source_tenants.is_empty() {
            errors.push(format!(
                "invalid rules configuration: rule group '{}' is a federated rule group, but rules federation is disabled; please contact your service administrator to have it enabled",
                self.name
            ));
        }
        if self.evaluation_delay.0 != 0
            && self.query_offset.0 != 0
            && self.evaluation_delay.0 != self.query_offset.0
        {
            errors.push(format!(
                "invalid rules configuration: rule group '{}' has both query_offset and (deprecated) evaluation_delay set, but to different values; please remove the deprecated evaluation_delay and use query_offset instead",
                self.name
            ));
        }
        let group_name = mimir_promql::ast::go_quote(&self.name);
        let empty_positions = RuleNodePositions::default();
        for (idx, rule) in self.rules.iter().enumerate() {
            let name = if rule.alert.is_empty() {
                &rule.record
            } else {
                &rule.alert
            };
            let pos = positions.get(idx).unwrap_or(&empty_positions);
            let mut rule_errors: Vec<(String, Option<NodePos>, Option<NodePos>)> = Vec::new();
            let rule_metadata = metadata.get(idx).and_then(Option::as_ref);
            if !rule.record.is_empty() && !rule.alert.is_empty() {
                rule_errors.push((
                    "only one of 'record' and 'alert' must be set".into(),
                    Some(pos.record),
                    Some(pos.alert),
                ));
            }
            if rule.record.is_empty() && rule.alert.is_empty() {
                rule_errors.push((
                    "one of 'record' or 'alert' must be set".into(),
                    Some(pos.record),
                    Some(pos.alert),
                ));
            }
            if rule.expr.is_empty() {
                rule_errors.push((
                    "field 'expr' must be set in rule".into(),
                    Some(pos.expr),
                    None,
                ));
            } else if let (_, Err(e)) = parse_expr(&rule.expr) {
                rule_errors.push((
                    format!("could not parse expression: {e}"),
                    Some(pos.expr),
                    None,
                ));
            }
            if !rule.record.is_empty() {
                if !rule.annotations.is_empty() {
                    rule_errors.push((
                        "invalid field 'annotations' in recording rule".into(),
                        Some(pos.record),
                        None,
                    ));
                }
                if rule.r#for.0 != 0 {
                    rule_errors.push((
                        "invalid field 'for' in recording rule".into(),
                        Some(pos.record),
                        None,
                    ));
                }
                if rule.keep_firing_for.0 != 0 {
                    rule_errors.push((
                        "invalid field 'keep_firing_for' in recording rule".into(),
                        Some(pos.record),
                        None,
                    ));
                }
                if !scheme.is_valid_metric_name(&rule.record) {
                    rule_errors.push((
                        format!("invalid recording rule name: {}", rule.record),
                        Some(pos.record),
                        None,
                    ));
                }
                if rule.record.contains('{') || rule.record.contains('}') {
                    rule_errors.push((
                        format!(
                            "braces present in the recording rule name; should it be in expr?: {}",
                            rule.record
                        ),
                        Some(pos.record),
                        None,
                    ));
                }
                if let Some(meta) = rule_metadata {
                    if !meta.metric_type.is_empty()
                        && !VALID_METRIC_TYPES.contains(&meta.metric_type.as_str())
                    {
                        let node = if pos.metadata_type.is_set() {
                            pos.metadata_type
                        } else {
                            pos.record
                        };
                        rule_errors.push((
                            format!(
                                "invalid metric type {} in recording rule",
                                mimir_promql::ast::go_quote(&meta.metric_type)
                            ),
                            Some(node),
                            None,
                        ));
                    }
                }
            }
            if !rule.alert.is_empty() && rule_metadata.is_some() {
                let node = if pos.metadata.is_set() {
                    pos.metadata
                } else {
                    pos.alert
                };
                rule_errors.push((
                    "invalid field 'metadata' in alerting rule".into(),
                    Some(node),
                    None,
                ));
            }
            // rulefmt constructs these WrappedErrors without a node, so Go
            // prints no line/column prefix at all.
            for label in &rule.labels {
                if !scheme.is_valid_label_name(&label.name) || label.name == METRIC_NAME {
                    rule_errors.push((format!("invalid label name: {}", label.name), None, None));
                }
            }
            for annotation in &rule.annotations {
                if !scheme.is_valid_label_name(&annotation.name) {
                    rule_errors.push((
                        format!("invalid annotation name: {}", annotation.name),
                        None,
                        None,
                    ));
                }
            }
            if !rule.alert.is_empty() {
                for label in &rule.labels {
                    if let Err(e) = parse_alert_template_test(&label.value, &rule.alert) {
                        rule_errors.push((
                            format!("label {}: {e}", mimir_promql::ast::go_quote(&label.name)),
                            None,
                            None,
                        ));
                    }
                }
                for annotation in &rule.annotations {
                    if let Err(e) = parse_alert_template_test(&annotation.value, &rule.alert) {
                        rule_errors.push((
                            format!(
                                "annotation {}: {e}",
                                mimir_promql::ast::go_quote(&annotation.name)
                            ),
                            None,
                            None,
                        ));
                    }
                }
            }
            let rule_name = mimir_promql::ast::go_quote(name);
            for (message, node, alt) in rule_errors {
                errors.push(validation_error(
                    &group_name,
                    idx,
                    &rule_name,
                    message,
                    node,
                    alt,
                ));
            }
        }
        errors
    }
}

pub fn labels_to_adapters(labels: &Labels) -> Vec<mimir_proto::compat::LabelAdapter> {
    let mut pairs = Vec::new();
    labels.range(|name, value| {
        pairs.push(mimir_proto::compat::PromLabel {
            name: name.to_string(),
            value: value.to_string(),
        });
    });
    from_labels_to_label_adapters(&mimir_proto::compat::PromLabels { labels: pairs })
}

/// Ruler state keeps Go's zero `time.Time` as 0 ms.
pub fn go_timestamp_from_ms(ms: i64) -> mimir_proto::well_known::GoTimestamp {
    if ms == 0 {
        return mimir_proto::well_known::GoTimestamp::GO_ZERO;
    }
    mimir_proto::well_known::GoTimestamp::from(i128::from(ms) * 1_000_000)
}

pub fn go_timestamp_from_ns(ns: i64) -> mimir_proto::well_known::GoTimestamp {
    if ns == 0 {
        return mimir_proto::well_known::GoTimestamp::GO_ZERO;
    }
    mimir_proto::well_known::GoTimestamp::from(i128::from(ns))
}

/// Unix nanoseconds of a decoded timestamp, with Go's zero `time.Time` as 0.
pub fn go_timestamp_unix_nanos(t: &mimir_proto::well_known::GoTimestamp) -> i64 {
    if t.is_go_zero() {
        return 0;
    }
    t.nanos_since_unix_epoch
        .clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

pub fn labels_from_pairs(pairs: &[(&str, &str)]) -> Labels {
    let mut builder = LabelsBuilder::new(Labels::empty());
    for (name, value) in pairs {
        builder.set(name, value);
    }
    builder.labels()
}

pub fn validate_template_syntax(template: &str) -> Result<(), String> {
    if template.matches("{{").count() != template.matches("}}").count() {
        return Err("unclosed template action".into());
    }
    Ok(())
}

pub fn expr_string(expr: &Expr) -> String {
    expr.to_string()
}

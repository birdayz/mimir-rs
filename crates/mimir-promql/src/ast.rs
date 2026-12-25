//! Ported from github.com/prometheus/prometheus/promql/parser/ast.go
//!
//! PromQL AST node types, position ranges, and traversal APIs.

use std::fmt;

use mimir_tsdb::matcher::LabelMatcher;

use crate::functions::Function;
use crate::lex::ItemType;
use crate::posrange::{Pos, PositionRange};
use crate::value::{documented_type, ValueType};

/// A generic AST node, matching the Go Node interface.
#[derive(Clone, Debug)]
pub enum Node {
    Expr(Expr),
    EvalStmt(EvalStmt),
    Expressions(Expressions),
}

impl Node {
    pub fn position_range(&self) -> PositionRange {
        match self {
            Node::Expr(e) => e.position_range(),
            Node::EvalStmt(e) => e.expr.position_range(),
            Node::Expressions(e) => e.position_range(),
        }
    }
}

/// EvalStmt holds an expression and information on the range it should be evaluated on.
#[derive(Clone, Debug)]
pub struct EvalStmt {
    pub expr: Expr,
    pub start_ms: i64,
    pub end_ms: i64,
    pub interval_ms: i64,
    pub lookback_delta_ms: i64,
}

impl EvalStmt {
    pub fn to_string(&self) -> String {
        format!("EVAL {}", self.expr)
    }

    pub fn pretty(&self, _level: usize) -> String {
        self.to_string()
    }
}

/// A list of expression nodes.
#[derive(Clone, Debug, Default)]
pub struct Expressions(pub Vec<Expr>);

impl Expressions {
    pub fn position_range(&self) -> PositionRange {
        if self.0.is_empty() {
            return PositionRange::new(-1, -1);
        }
        merge_ranges(&self.0[0], &self.0[self.0.len() - 1])
    }

    pub fn to_string(&self) -> String {
        match self.0.len() {
            0 => String::new(),
            1 => self.0[0].to_string(),
            _ => {
                let mut out = self.0[0].to_string();
                for e in &self.0[1..] {
                    out.push_str(", ");
                    out.push_str(&e.to_string());
                }
                out
            }
        }
    }

    pub fn pretty(&self, level: usize) -> String {
        let parts: Vec<String> = self.0.iter().map(|e| e.pretty(level)).collect();
        parts.join(
            ",
",
        )
    }
}

impl fmt::Display for Expressions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_string())
    }
}

/// A PromQL expression.
#[derive(Clone, Debug)]
pub enum Expr {
    Aggregate(Box<AggregateExpr>),
    Binary(Box<BinaryExpr>),
    Call(Box<Call>),
    MatrixSelector(Box<MatrixSelector>),
    Subquery(Box<SubqueryExpr>),
    NumberLiteral(NumberLiteral),
    Paren(Box<ParenExpr>),
    StringLiteral(StringLiteral),
    Unary(Box<UnaryExpr>),
    VectorSelector(Box<VectorSelector>),
    StepInvariant(Box<StepInvariantExpr>),
    Duration(Box<DurationExpr>),
}

impl Expr {
    pub fn value_type(&self) -> ValueType {
        match self {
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
            Expr::Call(c) => c.func.return_type,
            Expr::MatrixSelector(_) => ValueType::Matrix,
            Expr::Subquery(_) => ValueType::Matrix,
            Expr::NumberLiteral(_) => ValueType::Scalar,
            Expr::Paren(p) => p.expr.value_type(),
            Expr::StringLiteral(_) => ValueType::String,
            Expr::Unary(u) => u.expr.value_type(),
            Expr::VectorSelector(_) => ValueType::Vector,
            Expr::StepInvariant(s) => s.expr.value_type(),
            Expr::Duration(_) => ValueType::Scalar,
        }
    }

    pub fn position_range(&self) -> PositionRange {
        match self {
            Expr::Aggregate(e) => e.pos_range,
            Expr::Binary(e) => merge_ranges(&e.lhs, &e.rhs),
            Expr::Call(e) => e.pos_range,
            Expr::MatrixSelector(e) => {
                PositionRange::new(e.vector_selector.position_range().start, e.end_pos)
            }
            Expr::Subquery(e) => PositionRange::new(e.expr.position_range().start, e.end_pos),
            Expr::NumberLiteral(e) => e.pos_range,
            Expr::Paren(e) => e.pos_range,
            Expr::StringLiteral(e) => e.pos_range,
            Expr::Unary(e) => PositionRange::new(e.start_pos, e.expr.position_range().end),
            Expr::VectorSelector(e) => e.pos_range,
            Expr::StepInvariant(e) => e.expr.position_range(),
            Expr::Duration(e) => e.position_range(),
        }
    }

    pub fn to_string(&self) -> String {
        match self {
            Expr::Aggregate(e) => e.to_string(),
            Expr::Binary(e) => e.to_string(),
            Expr::Call(e) => e.to_string(),
            Expr::MatrixSelector(e) => e.to_string(),
            Expr::Subquery(e) => e.to_string(),
            Expr::NumberLiteral(e) => e.to_string(),
            Expr::Paren(e) => e.to_string(),
            Expr::StringLiteral(e) => e.to_string(),
            Expr::Unary(e) => e.to_string(),
            Expr::VectorSelector(e) => e.to_string(),
            Expr::StepInvariant(e) => e.expr.to_string(),
            Expr::Duration(e) => e.to_string(),
        }
    }

    pub fn pretty(&self, level: usize) -> String {
        match self {
            Expr::Aggregate(e) => e.pretty(level),
            Expr::Binary(e) => e.pretty(level),
            Expr::Call(e) => e.pretty(level),
            Expr::MatrixSelector(e) => e.pretty(level),
            Expr::Subquery(e) => e.pretty(level),
            Expr::NumberLiteral(e) => e.pretty(level),
            Expr::Paren(e) => e.pretty(level),
            Expr::StringLiteral(e) => e.pretty(level),
            Expr::Unary(e) => e.pretty(level),
            Expr::VectorSelector(e) => e.pretty(level),
            Expr::StepInvariant(e) => e.expr.pretty(level),
            Expr::Duration(e) => e.pretty(level),
        }
    }

    /// Returns the direct child expressions of this node.
    pub fn children(&self) -> Vec<Expr> {
        match self {
            Expr::Aggregate(e) => {
                let mut out = Vec::new();
                if let Some(expr) = &e.expr {
                    out.push((**expr).clone());
                }
                if let Some(param) = &e.param {
                    out.push((**param).clone());
                }
                out
            }
            Expr::Binary(e) => vec![(*e.lhs).clone(), (*e.rhs).clone()],
            Expr::Call(e) => e.args.0.clone(),
            Expr::MatrixSelector(e) => vec![(*e.vector_selector).clone()],
            Expr::Subquery(e) => vec![(*e.expr).clone()],
            Expr::Paren(e) => vec![(*e.expr).clone()],
            Expr::Unary(e) => vec![(*e.expr).clone()],
            Expr::StepInvariant(e) => vec![(*e.expr).clone()],
            Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::VectorSelector(_) => Vec::new(),
            Expr::Duration(e) => {
                let mut out = Vec::new();
                if let Some(lhs) = &e.lhs {
                    out.push((**lhs).clone());
                }
                if let Some(rhs) = &e.rhs {
                    out.push((**rhs).clone());
                }
                out
            }
        }
    }
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_string())
    }
}

/// AggregateExpr represents an aggregation operation on a vector.
#[derive(Clone, Debug)]
pub struct AggregateExpr {
    pub unquoted_utf8_names: bool,
    pub op: ItemType,
    pub expr: Option<Box<Expr>>,
    pub param: Option<Box<Expr>>,
    pub grouping: Vec<String>,
    pub without: bool,
    pub pos_range: PositionRange,
}

impl AggregateExpr {
    pub fn short_string(&self) -> String {
        let mut out = String::new();
        self.write_agg_op_str(&mut out);
        out
    }

    pub fn to_string(&self) -> String {
        let mut out = String::new();
        self.write_agg_op_str(&mut out);
        out.push('(');
        if self.op.is_aggregator_with_param() {
            if let Some(param) = &self.param {
                out.push_str(&param.to_string());
                if self.expr.is_some() {
                    out.push_str(", ");
                }
            }
        }
        if let Some(expr) = &self.expr {
            out.push_str(&expr.to_string());
        }
        out.push(')');
        out
    }

    fn write_agg_op_str(&self, out: &mut String) {
        out.push_str(&self.op.to_string());
        if self.without {
            out.push_str(" without (");
            write_labels(out, &self.grouping, self.unquoted_utf8_names);
            out.push_str(") ");
        } else if !self.grouping.is_empty() {
            out.push_str(" by (");
            write_labels(out, &self.grouping, self.unquoted_utf8_names);
            out.push_str(") ");
        }
    }

    pub fn pretty(&self, level: usize) -> String {
        let mut s = indent(level);
        if !needs_split_str(&self.to_string()) {
            s.push_str(&self.to_string());
            return s;
        }
        s.push_str(&self.short_string());
        s.push_str(
            "(
",
        );
        if self.op.is_aggregator_with_param() {
            if let Some(param) = &self.param {
                s.push_str(&format!(
                    "{},
",
                    param.pretty(level + 1)
                ));
            }
        }
        if let Some(expr) = &self.expr {
            s.push_str(&format!(
                "{}
{})",
                expr.pretty(level + 1),
                indent(level)
            ));
        }
        s
    }
}

/// VectorMatchCardinality describes the cardinality relationship of two vectors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VectorMatchCardinality {
    OneToOne,
    ManyToOne,
    OneToMany,
    ManyToMany,
}

impl VectorMatchCardinality {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OneToOne => "one-to-one",
            Self::ManyToOne => "many-to-one",
            Self::OneToMany => "one-to-many",
            Self::ManyToMany => "many-to-many",
        }
    }
}

impl fmt::Display for VectorMatchCardinality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Fill-in values for vector matching when one side has no match.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct VectorMatchFillValues {
    pub rhs: Option<f64>,
    pub lhs: Option<f64>,
}

/// VectorMatching describes how elements from two vectors are matched.
#[derive(Clone, Debug, PartialEq)]
pub struct VectorMatching {
    pub card: VectorMatchCardinality,
    pub matching_labels: Vec<String>,
    pub on: bool,
    pub include: Vec<String>,
    pub fill_values: VectorMatchFillValues,
}

/// BinaryExpr represents a binary expression between two child expressions.
#[derive(Clone, Debug)]
pub struct BinaryExpr {
    pub unquoted_utf8_names: bool,
    pub op: ItemType,
    pub lhs: Box<Expr>,
    pub rhs: Box<Expr>,
    pub vector_matching: Option<VectorMatching>,
    pub return_bool: bool,
}

impl BinaryExpr {
    pub fn position_range(&self) -> PositionRange {
        merge_ranges(&self.lhs, &self.rhs)
    }

    fn return_bool_str(&self) -> &'static str {
        if self.return_bool {
            " bool"
        } else {
            ""
        }
    }

    pub fn lhs(&self) -> Expr {
        if self.op == ItemType::Pow && prints_with_sign(&self.lhs) {
            return Expr::Paren(Box::new(ParenExpr {
                expr: self.lhs.clone(),
                pos_range: PositionRange::default(),
            }));
        }
        (*self.lhs).clone()
    }

    pub fn to_string(&self) -> String {
        let matching = self.get_matching_str();
        format!(
            "{} {}{}{} {}",
            self.lhs().to_string(),
            self.op,
            self.return_bool_str(),
            matching,
            self.rhs
        )
    }

    pub fn short_string(&self) -> String {
        format!(
            "{}{}{}",
            self.op,
            self.return_bool_str(),
            self.get_matching_str()
        )
    }

    pub fn get_matching_str(&self) -> String {
        let mut matching = String::new();
        let Some(vm) = &self.vector_matching else {
            return matching;
        };
        if !vm.matching_labels.is_empty()
            || vm.on
            || vm.card == VectorMatchCardinality::ManyToOne
            || vm.card == VectorMatchCardinality::OneToMany
        {
            let tag = if vm.on { "on" } else { "ignoring" };
            let mut b = format!(" {tag} (");
            write_labels(&mut b, &vm.matching_labels, self.unquoted_utf8_names);
            b.push(')');
            matching = b;
        }
        if vm.card == VectorMatchCardinality::ManyToOne
            || vm.card == VectorMatchCardinality::OneToMany
        {
            let card = if vm.card == VectorMatchCardinality::ManyToOne {
                "left"
            } else {
                "right"
            };
            let mut b = format!(" group_{card} (");
            write_labels(&mut b, &vm.include, self.unquoted_utf8_names);
            b.push(')');
            matching.push_str(&b);
        }
        if vm.fill_values.lhs.is_some() || vm.fill_values.rhs.is_some() {
            if let (Some(lhs), Some(rhs)) = (vm.fill_values.lhs, vm.fill_values.rhs) {
                if lhs == rhs {
                    matching.push_str(&format!(" fill ({})", format_go_float(lhs)));
                } else {
                    matching.push_str(&format!(" fill_left ({})", format_go_float(lhs)));
                    matching.push_str(&format!(" fill_right ({})", format_go_float(rhs)));
                }
            } else if let Some(lhs) = vm.fill_values.lhs {
                matching.push_str(&format!(" fill_left ({})", format_go_float(lhs)));
            } else if let Some(rhs) = vm.fill_values.rhs {
                matching.push_str(&format!(" fill_right ({})", format_go_float(rhs)));
            }
        }
        matching
    }

    pub fn pretty(&self, level: usize) -> String {
        let mut s = indent(level);
        if !needs_split_str(&self.to_string()) {
            s.push_str(&self.to_string());
            return s;
        }
        let return_bool = if self.return_bool { " bool" } else { "" };
        let matching = self.get_matching_str();
        format!(
            "{}
{}{}{}{}
{}",
            self.lhs().pretty(level + 1),
            indent(level),
            self.op,
            return_bool,
            matching,
            self.rhs.pretty(level + 1)
        )
    }
}

fn prints_with_sign(e: &Expr) -> bool {
    match e {
        Expr::NumberLiteral(n) => n.val.is_sign_negative() || n.val == f64::INFINITY,
        Expr::Unary(_) => true,
        Expr::StepInvariant(s) => prints_with_sign(&s.expr),
        _ => false,
    }
}

/// DurationExpr represents a binary expression between two duration expressions.
#[derive(Clone, Debug)]
pub struct DurationExpr {
    pub op: ItemType,
    pub lhs: Option<Box<Expr>>,
    pub rhs: Option<Box<Expr>>,
    pub wrapped: bool,
    pub start_pos: Pos,
    pub end_pos: Pos,
}

impl DurationExpr {
    pub fn position_range(&self) -> PositionRange {
        if self.op == ItemType::MinOf
            || self.op == ItemType::MaxOf
            || (self.rhs.is_none() && self.lhs.is_none())
        {
            return PositionRange::new(self.start_pos, self.end_pos);
        }
        match (&self.lhs, &self.rhs) {
            (Some(lhs), Some(rhs)) => merge_ranges(lhs, rhs),
            (None, Some(rhs)) => PositionRange::new(self.start_pos, rhs.position_range().end),
            (Some(lhs), None) => PositionRange::new(self.start_pos, lhs.position_range().end),
            (None, None) => PositionRange::new(self.start_pos, self.end_pos),
        }
    }

    pub fn to_string(&self) -> String {
        let mut out = String::new();
        self.write_to(&mut out);
        out
    }

    pub fn write_to(&self, out: &mut String) {
        if self.wrapped {
            out.push('(');
        }
        match self.op {
            ItemType::Step => out.push_str("step()"),
            ItemType::Range => out.push_str("range()"),
            ItemType::MinOf | ItemType::MaxOf => {
                out.push_str(if self.op == ItemType::MinOf {
                    "min_of("
                } else {
                    "max_of("
                });
                if let Some(lhs) = &self.lhs {
                    out.push_str(&lhs.to_string());
                }
                out.push_str(", ");
                if let Some(rhs) = &self.rhs {
                    out.push_str(&rhs.to_string());
                }
                out.push(')');
            }
            _ => match &self.lhs {
                None => match self.op {
                    ItemType::Sub => {
                        out.push_str(&self.op.to_string());
                        if let Some(rhs) = &self.rhs {
                            out.push_str(&rhs.to_string());
                        }
                    }
                    ItemType::Add => {
                        if let Some(rhs) = &self.rhs {
                            out.push_str(&rhs.to_string());
                        }
                    }
                    _ => {
                        out.push_str(&format!(
                            "unexpected unary duration expression: {}",
                            self.op
                        ));
                    }
                },
                Some(lhs) => {
                    out.push_str(&lhs.to_string());
                    out.push(' ');
                    out.push_str(&self.op.to_string());
                    out.push(' ');
                    if let Some(rhs) = &self.rhs {
                        out.push_str(&rhs.to_string());
                    }
                }
            },
        }
        if self.wrapped {
            out.push(')');
        }
    }

    pub fn short_string(&self) -> String {
        self.op.to_string()
    }

    pub fn pretty(&self, _level: usize) -> String {
        let mut s = match &self.lhs {
            None => {
                if self.op == ItemType::Add {
                    self.rhs.as_ref().map(|r| r.pretty(0)).unwrap_or_default()
                } else {
                    format!(
                        "{}{}",
                        self.op,
                        self.rhs.as_ref().map(|r| r.pretty(0)).unwrap_or_default()
                    )
                }
            }
            Some(lhs) => format!(
                "{} {} {}",
                lhs.pretty(0),
                self.op,
                self.rhs.as_ref().map(|r| r.pretty(0)).unwrap_or_default()
            ),
        };
        if self.wrapped {
            s = format!("({s})");
        }
        s
    }
}

/// Call represents a function call.
#[derive(Clone, Debug)]
pub struct Call {
    pub func: Function,
    pub args: Expressions,
    pub pos_range: PositionRange,
}

impl Call {
    pub fn short_string(&self) -> String {
        self.func.name.clone()
    }

    pub fn to_string(&self) -> String {
        format!("{}({})", self.short_string(), self.args)
    }

    pub fn pretty(&self, level: usize) -> String {
        let mut s = indent(level);
        if !needs_split_str(&self.to_string()) {
            s.push_str(&self.to_string());
            return s;
        }
        s.push_str(&format!(
            "{}(
{}
{})",
            self.func.name,
            self.args.pretty(level + 1),
            indent(level)
        ));
        s
    }
}

/// MatrixSelector represents a matrix selection.
#[derive(Clone, Debug)]
pub struct MatrixSelector {
    pub vector_selector: Box<Expr>,
    pub range_ns: i64,
    pub range_expr: Option<Box<Expr>>,
    pub end_pos: Pos,
}

impl MatrixSelector {
    pub fn at_offset(&self) -> (String, String) {
        let Expr::VectorSelector(vs) = self.vector_selector.as_ref() else {
            return (String::new(), String::new());
        };
        let mut offset = String::new();
        if let Some(expr) = &vs.original_offset_expr {
            offset = format!(" offset {expr}");
        } else if vs.original_offset_ns > 0 {
            offset = format!(" offset {}", format_duration(vs.original_offset_ns));
        } else if vs.original_offset_ns < 0 {
            offset = format!(" offset -{}", format_duration(-vs.original_offset_ns));
        }
        let mut at = String::new();
        if let Some(ts) = vs.timestamp {
            at = format!(" @ {:.3}", ts as f64 / 1000.0);
        } else if vs.start_or_end == ItemType::Start {
            at = " @ start()".to_string();
        } else if vs.start_or_end == ItemType::End {
            at = " @ end()".to_string();
        }
        (at, offset)
    }

    pub fn to_string(&self) -> String {
        let mut range_str = format_duration(self.range_ns);
        if let Some(expr) = &self.range_expr {
            range_str = expr.to_string();
        }
        let Expr::VectorSelector(vs) = self.vector_selector.as_ref() else {
            return format!("{}[{}]", self.vector_selector, range_str);
        };
        let (at, offset) = self.at_offset();
        let mut vec_selector = (**vs).clone();
        let anchored = vec_selector.anchored;
        let smoothed = vec_selector.smoothed;
        vec_selector.original_offset_ns = 0;
        vec_selector.original_offset_expr = None;
        vec_selector.timestamp = None;
        vec_selector.start_or_end = ItemType::Eof;
        vec_selector.anchored = false;
        vec_selector.smoothed = false;
        let extended_attribute = if anchored {
            " anchored"
        } else if smoothed {
            " smoothed"
        } else {
            ""
        };
        format!(
            "{}[{}]{}{}{}",
            vec_selector.to_string(),
            range_str,
            extended_attribute,
            at,
            offset
        )
    }

    pub fn short_string(&self) -> String {
        let (at, offset) = self.at_offset();
        let mut range_str = format_duration(self.range_ns);
        if let Some(expr) = &self.range_expr {
            range_str = expr.to_string();
        }
        format!("[{range_str}]{at}{offset}")
    }

    pub fn pretty(&self, level: usize) -> String {
        format!("{}{}", indent(level), self.to_string())
    }
}

/// SubqueryExpr represents a subquery.
#[derive(Clone, Debug)]
pub struct SubqueryExpr {
    pub expr: Box<Expr>,
    pub range_ns: i64,
    pub range_expr: Option<Box<Expr>>,
    pub original_offset_ns: i64,
    pub original_offset_expr: Option<Box<Expr>>,
    pub offset_ns: i64,
    pub timestamp: Option<i64>,
    pub start_or_end: ItemType,
    pub step_ns: i64,
    pub step_expr: Option<Box<Expr>>,
    pub end_pos: Pos,
}

impl SubqueryExpr {
    pub fn position_range(&self) -> PositionRange {
        PositionRange::new(self.expr.position_range().start, self.end_pos)
    }

    pub fn get_subquery_time_suffix(&self) -> String {
        let mut step = String::new();
        if let Some(expr) = &self.step_expr {
            step = expr.to_string();
        } else if self.step_ns != 0 {
            step = format_duration(self.step_ns);
        }
        let mut offset = String::new();
        if let Some(expr) = &self.original_offset_expr {
            offset = format!(" offset {expr}");
        } else if self.original_offset_ns > 0 {
            offset = format!(" offset {}", format_duration(self.original_offset_ns));
        } else if self.original_offset_ns < 0 {
            offset = format!(" offset -{}", format_duration(-self.original_offset_ns));
        }
        let mut at = String::new();
        if let Some(ts) = self.timestamp {
            at = format!(" @ {:.3}", ts as f64 / 1000.0);
        } else if self.start_or_end == ItemType::Start {
            at = " @ start()".to_string();
        } else if self.start_or_end == ItemType::End {
            at = " @ end()".to_string();
        }
        let mut range_str = format_duration(self.range_ns);
        if let Some(expr) = &self.range_expr {
            range_str = expr.to_string();
        }
        format!("[{range_str}:{step}]{at}{offset}")
    }

    pub fn to_string(&self) -> String {
        format!("{}{}", self.expr, self.get_subquery_time_suffix())
    }

    pub fn short_string(&self) -> String {
        self.get_subquery_time_suffix()
    }

    pub fn pretty(&self, level: usize) -> String {
        if !needs_split_str(&self.to_string()) {
            return self.to_string();
        }
        format!(
            "{}{}",
            self.expr.pretty(level),
            self.get_subquery_time_suffix()
        )
    }
}

/// NumberLiteral represents a number.
#[derive(Clone, Debug, PartialEq)]
pub struct NumberLiteral {
    pub val: f64,
    pub duration: bool,
    pub pos_range: PositionRange,
}

impl NumberLiteral {
    pub fn to_string(&self) -> String {
        if self.duration {
            return format_duration((self.val * 1000.0).round() as i64 * 1_000_000);
        }
        format_go_float(self.val)
    }

    pub fn pretty(&self, level: usize) -> String {
        format!("{}{}", indent(level), self.to_string())
    }
}

impl fmt::Display for NumberLiteral {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_string())
    }
}

/// ParenExpr wraps an expression so it cannot be disassembled.
#[derive(Clone, Debug)]
pub struct ParenExpr {
    pub expr: Box<Expr>,
    pub pos_range: PositionRange,
}

impl ParenExpr {
    pub fn to_string(&self) -> String {
        format!("({})", self.expr)
    }

    pub fn pretty(&self, level: usize) -> String {
        let mut s = indent(level);
        if !needs_split_str(&self.to_string()) {
            s.push_str(&self.to_string());
            return s;
        }
        format!(
            "{}(
{}
{})",
            s,
            self.expr.pretty(level + 1),
            indent(level)
        )
    }
}

/// StringLiteral represents a string.
#[derive(Clone, Debug, PartialEq)]
pub struct StringLiteral {
    pub val: String,
    pub raw: Vec<u8>,
    pub pos_range: PositionRange,
}

impl StringLiteral {
    pub fn to_string(&self) -> String {
        if std::str::from_utf8(&self.raw).is_ok() {
            go_quote(&self.val)
        } else {
            go_quote_bytes(&self.raw)
        }
    }

    pub fn pretty(&self, level: usize) -> String {
        format!("{}{}", indent(level), self.to_string())
    }
}

/// UnaryExpr represents a unary operation on another expression.
#[derive(Clone, Debug)]
pub struct UnaryExpr {
    pub op: ItemType,
    pub expr: Box<Expr>,
    pub start_pos: Pos,
}

impl UnaryExpr {
    pub fn position_range(&self) -> PositionRange {
        PositionRange::new(self.start_pos, self.expr.position_range().end)
    }

    pub fn to_string(&self) -> String {
        format!("{}{}", self.op, self.expr)
    }

    pub fn short_string(&self) -> String {
        self.op.to_string()
    }

    pub fn pretty(&self, level: usize) -> String {
        let child = self.expr.pretty(level);
        let child = child.trim();
        format!("{}{}{}", indent(level), self.op, child)
    }
}

/// StepInvariantExpr represents a query that evaluates to the same result at every step.
#[derive(Clone, Debug)]
pub struct StepInvariantExpr {
    pub expr: Box<Expr>,
}

impl StepInvariantExpr {
    pub fn to_string(&self) -> String {
        self.expr.to_string()
    }

    pub fn pretty(&self, level: usize) -> String {
        self.expr.pretty(level)
    }
}

/// VectorSelector represents a vector selection.
#[derive(Clone, Debug)]
pub struct VectorSelector {
    pub unquoted_utf8_names: bool,
    pub name: String,
    pub original_offset_ns: i64,
    pub original_offset_expr: Option<Box<Expr>>,
    pub offset_ns: i64,
    pub timestamp: Option<i64>,
    pub skip_histogram_buckets: bool,
    pub start_or_end: ItemType,
    pub label_matchers: Vec<LabelMatcher>,
    pub bypass_empty_matcher_check: bool,
    pub anchored: bool,
    pub smoothed: bool,
    pub pos_range: PositionRange,
}

impl VectorSelector {
    pub fn to_string(&self) -> String {
        let mut label_strings: Vec<String> = Vec::new();
        for matcher in &self.label_matchers {
            if matcher.name == crate::labels::METRIC_NAME
                && matcher.match_type == mimir_tsdb::matcher::MatchType::Equal
                && matcher.value == self.name
                && !matcher.value.is_empty()
            {
                continue;
            }
            if !label_name_requires_quoting(&matcher.name, self.unquoted_utf8_names) {
                label_strings.push(format!(
                    "{}{}{}",
                    matcher.name,
                    matcher.match_type,
                    go_quote(&matcher.value)
                ));
            } else {
                label_strings.push(format_matcher(matcher));
            }
        }
        let mut name = self.name.clone();
        if !name.is_empty()
            && !self.unquoted_utf8_names
            && !mimir_tsdb::labels::ValidationScheme::Legacy.is_valid_metric_name(&name)
        {
            label_strings.push(format!(
                "{}={}",
                crate::labels::METRIC_NAME,
                go_quote(&name)
            ));
            name = String::new();
        }
        let mut out = name;
        if !label_strings.is_empty() {
            out.push('{');
            label_strings.sort();
            out.push_str(&label_strings.join(","));
            out.push('}');
        }
        if let Some(ts) = self.timestamp {
            out.push_str(&format!(" @ {:.3}", ts as f64 / 1000.0));
        } else if self.start_or_end == ItemType::Start {
            out.push_str(" @ start()");
        } else if self.start_or_end == ItemType::End {
            out.push_str(" @ end()");
        }
        if self.anchored {
            out.push_str(" anchored");
        } else if self.smoothed {
            out.push_str(" smoothed");
        }
        if let Some(expr) = &self.original_offset_expr {
            out.push_str(" offset ");
            if let Expr::Duration(de) = expr.as_ref() {
                de.write_to(&mut out);
            } else {
                out.push_str(&expr.to_string());
            }
        } else if self.original_offset_ns > 0 {
            out.push_str(" offset ");
            out.push_str(&format_duration(self.original_offset_ns));
        } else if self.original_offset_ns < 0 {
            out.push_str(" offset -");
            out.push_str(&format_duration(-self.original_offset_ns));
        }
        out
    }

    pub fn pretty(&self, level: usize) -> String {
        format!("{}{}", indent(level), self.to_string())
    }
}

pub(crate) fn merge_ranges(first: &Expr, last: &Expr) -> PositionRange {
    PositionRange::new(first.position_range().start, last.position_range().end)
}

pub(crate) fn write_labels(out: &mut String, labels: &[String], unquoted_utf8_names: bool) {
    for (i, label) in labels.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        if label_name_requires_quoting(label, unquoted_utf8_names) {
            out.push_str(&go_quote(label));
        } else {
            out.push_str(label);
        }
    }
}

pub(crate) fn label_name_requires_quoting(s: &str, unquoted_utf8_names: bool) -> bool {
    if !unquoted_utf8_names {
        return !mimir_tsdb::labels::ValidationScheme::Legacy.is_valid_label_name(s);
    }
    if s.is_empty() {
        return true;
    }
    for (i, r) in s.chars().enumerate() {
        let valid = if i == 0 {
            is_name_start_char(r)
        } else {
            is_name_continue_char(r)
        };
        if !valid {
            return true;
        }
    }
    false
}

fn is_name_start_char(r: char) -> bool {
    r == '_' || r.is_ascii_alphabetic() || ((r as u32) >= 0x80 && r.is_alphabetic())
}

fn is_name_continue_char(r: char) -> bool {
    is_name_start_char(r) || r.is_ascii_digit() || r == '.'
}

/// Formats a matcher exactly like Go's labels.Matcher.String().
pub(crate) fn format_matcher(matcher: &LabelMatcher) -> String {
    let name = if matcher.name.is_empty()
        || !matcher
            .name
            .chars()
            .enumerate()
            .all(|(i, c)| c == '_' || c.is_ascii_alphabetic() || (i > 0 && c.is_ascii_digit()))
    {
        go_quote(&matcher.name)
    } else {
        matcher.name.clone()
    };
    format!("{}{}{}", name, matcher.match_type, go_quote(&matcher.value))
}

pub(crate) fn format_go_float(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v == f64::INFINITY {
        return "+Inf".to_string();
    }
    if v == f64::NEG_INFINITY {
        return "-Inf".to_string();
    }
    format_float_f(v)
}

fn format_float_f(v: f64) -> String {
    if v == 0.0 {
        if v.is_sign_negative() {
            return "-0".to_string();
        }
        return "0".to_string();
    }
    // Go strconv.FormatFloat(v, 'f', -1, 64), as used by parser.NumberLiteral.
    mimir_common::go_float::shortest(v)
}

/// Formats a duration in nanoseconds like prometheus/common/model.Duration.String().
pub(crate) fn format_duration(ns: i64) -> String {
    let mut ms = ns / 1_000_000;
    if ms == 0 {
        return "0s".to_string();
    }
    let mut sign = "";
    if ms < 0 {
        sign = "-";
        ms = -ms;
    }
    let mut out = String::new();
    let units: &[(&str, i64, bool)] = &[
        ("y", 1000 * 60 * 60 * 24 * 365, true),
        ("w", 1000 * 60 * 60 * 24 * 7, true),
        ("d", 1000 * 60 * 60 * 24, false),
        ("h", 1000 * 60 * 60, false),
        ("m", 1000 * 60, false),
        ("s", 1000, false),
        ("ms", 1, false),
    ];
    for &(unit, mult, exact) in units {
        if exact && ms % mult != 0 {
            continue;
        }
        let v = ms / mult;
        if v > 0 {
            out.push_str(&format!("{v}{unit}"));
            ms -= v * mult;
        }
    }
    format!("{sign}{out}")
}

pub(crate) fn needs_split_str(s: &str) -> bool {
    s.len() > MAX_CHARACTERS_PER_LINE.with(|limit| limit.get())
}

pub(crate) const DEFAULT_MAX_CHARACTERS_PER_LINE: usize = 100;

thread_local! {
    static MAX_CHARACTERS_PER_LINE: std::cell::Cell<usize> =
        const { std::cell::Cell::new(DEFAULT_MAX_CHARACTERS_PER_LINE) };
}

/// Sets the line-width limit used by the pretty-printer for this thread.
pub fn set_max_characters_per_line(limit: usize) {
    MAX_CHARACTERS_PER_LINE.with(|cell| cell.set(limit));
}

pub(crate) fn indent(n: usize) -> String {
    "  ".repeat(n)
}

/// Returns the prettified form of a node.
pub fn prettify(node: &Expr) -> String {
    node.pretty(0)
}

/// Visitor allows visiting an AST node and its child nodes.
pub trait Visitor {
    /// Return Ok(true) to descend into children, Ok(false) to skip them.
    fn visit(&mut self, node: Option<&Expr>, path: &[Expr]) -> Result<bool, String>;
}

/// Walk traverses an AST in depth-first order.
#[allow(clippy::ptr_arg)]
pub fn walk<V: Visitor>(v: &mut V, node: &Expr, path: &mut Vec<Expr>) -> Result<(), String> {
    if !v.visit(Some(node), path)? {
        return Ok(());
    }
    let mut path_to_here: Option<Vec<Expr>> = None;
    for child in node.children() {
        if path_to_here.is_none() {
            let mut p = path.clone();
            p.push(node.clone());
            path_to_here = Some(p);
        }
        if let Some(p) = &mut path_to_here {
            walk(v, &child, p)?;
        }
    }
    v.visit(None, path)?;
    Ok(())
}

/// Inspect traverses an AST in depth-first order.
pub fn inspect<F>(node: &Expr, mut f: F)
where
    F: FnMut(&Expr, &[Expr]) -> Result<(), String>,
{
    struct Inspector<F>(F);
    impl<F: FnMut(&Expr, &[Expr]) -> Result<(), String>> Visitor for Inspector<F> {
        fn visit(&mut self, node: Option<&Expr>, path: &[Expr]) -> Result<bool, String> {
            match node {
                Some(n) => {
                    (self.0)(n, path)?;
                    Ok(true)
                }
                None => Ok(true),
            }
        }
    }
    let mut path: Vec<Expr> = Vec::with_capacity(4);
    let mut visitor = Inspector(&mut f);
    let _ = walk(&mut visitor, node, &mut path);
}

/// ExtractSelectors returns all vector selector label matchers in the AST.
pub fn extract_selectors(expr: &Expr) -> Vec<Vec<LabelMatcher>> {
    let mut selectors = Vec::new();
    inspect(expr, |node, _path| {
        if let Expr::VectorSelector(vs) = node {
            selectors.push(vs.label_matchers.clone());
        }
        Ok(())
    });
    selectors
}

/// Tree returns a string of the tree structure of the given node.
pub fn tree(node: &Expr) -> String {
    fn inner(node: &Expr, level: &str, out: &mut String) {
        let type_name = match node {
            Expr::Aggregate(_) => "AggregateExpr",
            Expr::Binary(_) => "BinaryExpr",
            Expr::Call(_) => "Call",
            Expr::MatrixSelector(_) => "MatrixSelector",
            Expr::Subquery(_) => "SubqueryExpr",
            Expr::NumberLiteral(_) => "NumberLiteral",
            Expr::Paren(_) => "ParenExpr",
            Expr::StringLiteral(_) => "StringLiteral",
            Expr::Unary(_) => "UnaryExpr",
            Expr::VectorSelector(_) => "VectorSelector",
            Expr::StepInvariant(_) => "StepInvariantExpr",
            Expr::Duration(_) => "DurationExpr",
        };
        out.push_str(&format!(
            "{level} |---- {type_name} :: {node}
"
        ));
        let level = format!("{level} · · ·");
        for child in node.children() {
            inner(&child, &level, out);
        }
    }
    let mut out = String::new();
    inner(node, "", &mut out);
    out
}

/// Documented type helper re-export.
pub fn documented(t: ValueType) -> String {
    documented_type(t)
}

/// Go-compatible double-quoted string literal (strconv.Quote).
pub fn go_quote_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() + 2);
    out.push('"');
    for &b in bytes {
        match b {
            b'"' => out.push_str("\\\""),
            b'\\' => out.push_str("\\\\"),
            0x07 => out.push_str("\\a"),
            0x08 => out.push_str("\\b"),
            0x0c => out.push_str("\\f"),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            0x0b => out.push_str("\\v"),
            0x20..=0x7e => out.push(b as char),
            _ => out.push_str(&format!("\\x{b:02x}")),
        }
    }
    out.push('"');
    out
}

pub fn go_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push(34 as char);
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{07}' => out.push_str("\\a"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0b}' => out.push_str("\\v"),
            c if is_go_printable(c) => out.push(c),
            c if c < ' ' || c == '\u{7f}' => out.push_str(&format!("\\x{:02x}", c as u32)),
            c if (c as u32) < 0x10000 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push_str(&format!("\\U{:08x}", c as u32)),
        }
    }
    out.push(34 as char);
    out
}

/// Go-compatible quoted rune (%q on a rune).
pub fn go_quote_rune(c: char) -> String {
    let mut out = String::from("'");
    match c {
        '\'' => out.push_str("\\'"),
        '\\' => out.push_str("\\\\"),
        '\u{07}' => out.push_str("\\a"),
        '\u{08}' => out.push_str("\\b"),
        '\u{0c}' => out.push_str("\\f"),
        '\n' => out.push_str("\\n"),
        '\r' => out.push_str("\\r"),
        '\t' => out.push_str("\\t"),
        '\u{0b}' => out.push_str("\\v"),
        c if is_go_printable(c) => out.push(c),
        c if c < ' ' || c == '\u{7f}' => out.push_str(&format!("\\x{:02x}", c as u32)),
        c if (c as u32) < 0x10000 => out.push_str(&format!("\\u{:04x}", c as u32)),
        c => out.push_str(&format!("\\U{:08x}", c as u32)),
    }
    out.push('\'');
    out
}

fn is_go_printable(c: char) -> bool {
    if c == ' ' {
        return true;
    }
    if c.is_control() || c.is_whitespace() {
        return false;
    }
    let cp = c as u32;
    if cp == 0x00ad {
        return false;
    }
    if (0x200b..=0x200f).contains(&cp)
        || (0x2028..=0x202f).contains(&cp)
        || (0x2060..=0x206f).contains(&cp)
        || cp == 0xfeff
        || (0xfff0..=0xfffb).contains(&cp)
        || (0xfffe..=0xffff).contains(&cp)
    {
        return false;
    }
    true
}

//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/core.

use std::time::Duration;

use mimir_promql::labels::{LabelMatcher, MatchType as PromMatchType};
use mimir_promql::{PositionRange, ValueType};
use mimir_proto::streamingpromqlpb::core::*;

use crate::planning::{
    plan::position_range_from_proto, Node, NodeType, QueriedTimeRange, QueryPlanVersion,
    RangeParams, SplitNode, QUERY_PLAN_V1, QUERY_PLAN_V10, QUERY_PLAN_V12, QUERY_PLAN_V17,
    QUERY_PLAN_V2, QUERY_PLAN_V20, QUERY_PLAN_V4, QUERY_PLAN_VERSION_ZERO,
};
use crate::types::QueryTimeRange;

pub const METRIC_NAME_LABEL: &str = "__name__";

fn duration_from_proto(d: &mimir_proto::well_known::GoDuration) -> Duration {
    Duration::from_nanos(d.0.max(0) as u64)
}

fn duration_ms_from_proto(d: &mimir_proto::well_known::GoDuration) -> i64 {
    d.0 / 1_000_000
}

fn duration_nanos_from_proto(d: &mimir_proto::well_known::GoDuration) -> i64 {
    d.0
}

/// Go `timestamp.FromTime`: milliseconds since the Unix epoch, wrapping like Go int64 math.
pub fn timestamp_ms(t: &mimir_proto::well_known::GoTimestamp) -> i64 {
    t.seconds()
        .wrapping_mul(1000)
        .wrapping_add(i64::from(t.nanos()) / 1_000_000)
}

pub(crate) fn timestamp_from_proto(
    t: Option<&mimir_proto::well_known::GoTimestamp>,
) -> Option<i64> {
    t.map(timestamp_ms)
}

pub(crate) fn timestamp_to_proto(t: Option<i64>) -> Option<mimir_proto::well_known::GoTimestamp> {
    t.map(|t| mimir_proto::well_known::GoTimestamp::from(i128::from(t) * 1_000_000))
}

fn match_type_from_proto(v: i64) -> PromMatchType {
    match v {
        0 => PromMatchType::Equal,
        1 => PromMatchType::NotEqual,
        2 => PromMatchType::RegexMatch,
        3 => PromMatchType::RegexNotMatch,
        _ => PromMatchType::Equal,
    }
}

fn match_type_to_proto(t: PromMatchType) -> i64 {
    match t {
        PromMatchType::Equal => 0,
        PromMatchType::NotEqual => 1,
        PromMatchType::RegexMatch => 2,
        PromMatchType::RegexNotMatch => 3,
    }
}

pub fn label_matcher_from_prometheus(m: &LabelMatcher) -> LabelMatcherProto {
    LabelMatcherProto {
        r#type: match_type_to_proto(m.match_type),
        name: m.name.clone(),
        value: m.value.clone(),
    }
}

pub type LabelMatcherProto = mimir_proto::streamingpromqlpb::core::LabelMatcher;

pub fn label_matcher_to_prometheus(m: &LabelMatcherProto) -> Result<LabelMatcher, String> {
    LabelMatcher::new(
        match_type_from_proto(m.r#type),
        m.name.clone(),
        m.value.clone(),
    )
    .map_err(|e| e.to_string())
}

pub fn label_matchers_from_prometheus(matchers: &[LabelMatcher]) -> Vec<LabelMatcherProto> {
    matchers.iter().map(label_matcher_from_prometheus).collect()
}

pub fn label_matchers_to_prometheus(
    matchers: &[LabelMatcherProto],
) -> Result<Vec<LabelMatcher>, String> {
    matchers.iter().map(label_matcher_to_prometheus).collect()
}

pub fn compare_matchers(
    first_name: &str,
    second_name: &str,
    first_type: PromMatchType,
    second_type: PromMatchType,
    first_value: &str,
    second_value: &str,
) -> std::cmp::Ordering {
    first_name
        .cmp(second_name)
        .then_with(|| (first_type as u8).cmp(&(second_type as u8)))
        .then_with(|| first_value.cmp(second_value))
}

pub fn format_matchers(matchers: &[LabelMatcherProto]) -> String {
    let mut out = String::from("{");
    for (i, m) in matchers.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        let name =
            if m.name.is_empty()
                || !m.name.chars().enumerate().all(|(i, c)| {
                    c == '_' || c.is_ascii_alphabetic() || (i > 0 && c.is_ascii_digit())
                })
            {
                format!("{:?}", m.name)
            } else {
                m.name.clone()
            };
        out.push_str(&format!(
            "{}{}{:?}",
            name,
            match match_type_from_proto(m.r#type) {
                PromMatchType::Equal => "=",
                PromMatchType::NotEqual => "!=",
                PromMatchType::RegexMatch => "=~",
                PromMatchType::RegexNotMatch => "!~",
            },
            m.value
        ));
    }
    out.push('}');
    out
}

fn format_duration(d: Duration) -> String {
    format_duration_nanos(d.as_nanos() as i128)
}

/// Go `time.Duration.String`.
pub fn go_duration_string(nanos: i64) -> String {
    format_duration_nanos(nanos as i128)
}

fn format_duration_nanos(total_ns: i128) -> String {
    if total_ns == 0 {
        return "0s".to_string();
    }
    let mut out = String::new();
    let mut total_ns = total_ns;
    if total_ns < 0 {
        out.push('-');
        total_ns = -total_ns;
    }
    if total_ns < 1_000_000_000 {
        let (value, fraction, unit) = if total_ns < 1_000 {
            (total_ns, 0, "ns")
        } else if total_ns < 1_000_000 {
            (total_ns / 1_000, total_ns % 1_000, "µs")
        } else {
            (total_ns / 1_000_000, total_ns % 1_000_000, "ms")
        };
        out.push_str(&value.to_string());
        push_fraction(&mut out, fraction, 3);
        out.push_str(unit);
        return out;
    }
    let seconds = total_ns / 1_000_000_000;
    let remaining_ns = total_ns % 1_000_000_000;
    let secs = seconds % 60;
    let minutes = (seconds / 60) % 60;
    let hours = seconds / 3600;
    if hours > 0 {
        out.push_str(&format!("{hours}h"));
    }
    if hours > 0 || minutes > 0 {
        out.push_str(&format!("{minutes}m"));
    }
    out.push_str(&secs.to_string());
    push_fraction(&mut out, remaining_ns, 9);
    out.push('s');
    out
}

fn push_fraction(out: &mut String, fraction: i128, digits: usize) {
    if fraction == 0 {
        return;
    }
    let mut fraction = format!("{fraction:0digits$}");
    while fraction.ends_with('0') {
        fraction.pop();
    }
    out.push('.');
    out.push_str(&fraction);
}

fn format_timestamp(ms: i64) -> String {
    let seconds = ms.div_euclid(1000);
    let subsec_ms = ms.rem_euclid(1000);
    let days = seconds.div_euclid(86_400);
    let secs_of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;
    if subsec_ms == 0 {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
    } else {
        let mut fraction = format!("{subsec_ms:03}");
        while fraction.ends_with('0') {
            fraction.pop();
        }
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{fraction}Z")
    }
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let mut year = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    if month <= 2 {
        year += 1;
    }
    (year, month, day)
}

#[allow(clippy::too_many_arguments)]
fn describe_selector(
    matchers: &[LabelMatcherProto],
    timestamp_ms: Option<i64>,
    offset_nanos: i64,
    range: Option<Duration>,
    skip_histogram_buckets: bool,
    anchored: bool,
    smoothed: bool,
    counter_aware: bool,
    subsets: &[SubsetMatchers],
) -> String {
    let mut builder = format_matchers(matchers);
    if let Some(range) = range {
        builder.push('[');
        builder.push_str(&format_duration(range));
        builder.push(']');
    }
    if let Some(ts) = timestamp_ms {
        builder.push_str(&format!(" @ {ts} ({})", format_timestamp(ts)));
    }
    if offset_nanos != 0 {
        builder.push_str(" offset ");
        builder.push_str(&format_duration_nanos(offset_nanos as i128));
    }
    if anchored {
        builder.push_str(" anchored");
    }
    if smoothed {
        builder.push_str(" smoothed");
        if counter_aware {
            builder.push_str(" counter aware");
        }
    }
    if skip_histogram_buckets {
        builder.push_str(", skip histogram buckets");
    }
    if !subsets.is_empty() {
        builder.push_str(", subsets: ");
        for (i, subset) in subsets.iter().enumerate() {
            if i > 0 {
                builder.push_str(", ");
            }
            builder.push_str(&format_matchers(&subset.filter));
            builder.push_str(" (");
            builder.push_str(&format_matchers(&subset.all_matchers));
            builder.push(')');
        }
    }
    builder
}

fn child_required<'a>(
    child: &'a Option<Box<dyn Node>>,
    idx: usize,
    name: &str,
) -> Result<&'a dyn Node, String> {
    child
        .as_deref()
        .ok_or_else(|| format!("child index {idx} out of range for {name}"))
}

fn set_single_child(
    slot: &mut Option<Box<dyn Node>>,
    children: Vec<Box<dyn Node>>,
    name: &str,
) -> Result<(), String> {
    if children.len() != 1 {
        return Err(format!(
            "node of type {name} expects one child, but got {}",
            children.len()
        ));
    }
    let mut children = children;
    *slot = children.pop();
    Ok(())
}

fn replace_single_child(
    slot: &mut Option<Box<dyn Node>>,
    idx: usize,
    child: Box<dyn Node>,
    name: &str,
) -> Result<(), String> {
    if idx != 0 {
        return Err(format!(
            "node of type {name} supports 1 child, but attempted to replace child at index {idx}"
        ));
    }
    *slot = Some(child);
    Ok(())
}

fn set_no_children(children: Vec<Box<dyn Node>>, name: &str) -> Result<(), String> {
    if !children.is_empty() {
        return Err(format!(
            "node of type {name} expects 0 children, but got {}",
            children.len()
        ));
    }
    Ok(())
}

fn proto_encode<M: prost::Message>(message: &M) -> Result<Vec<u8>, String> {
    let mut buf = Vec::new();
    message.encode(&mut buf).map_err(|e| e.to_string())?;
    Ok(buf)
}

fn proto_decode<M: prost::Message + Default>(bytes: &[u8]) -> Result<M, String> {
    M::decode(bytes).map_err(|e| e.to_string())
}

macro_rules! impl_leaf_node_basics {
    ($ty:ty, $node_type:expr, $name:literal) => {
        fn child(&self, idx: usize) -> Option<&dyn Node> {
            let _ = idx;
            None
        }
        fn child_count(&self) -> usize {
            0
        }
        fn set_children(&mut self, children: Vec<Box<dyn Node>>) -> Result<(), String> {
            set_no_children(children, $name)
        }
        fn replace_child(&mut self, idx: usize, _child: Box<dyn Node>) -> Result<(), String> {
            Err(format!(
                concat!(
                    "node of type ",
                    $name,
                    " has no children, but attempted to replace child at index {}"
                ),
                idx
            ))
        }
        fn children_labels(&self) -> Vec<String> {
            Vec::new()
        }
        fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
            time_range
        }
        fn node_type(&self) -> NodeType {
            $node_type
        }
        fn merge_hints(&mut self, _other: &dyn Node) -> Result<(), String> {
            Ok(())
        }
        fn get_node_id(&self) -> i64 {
            self.node_id
        }
        fn set_node_id(&mut self, id: i64) {
            self.node_id = id;
        }
        fn type_name(&self) -> &'static str {
            $name
        }
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn clone_box(&self) -> Box<dyn Node> {
            Box::new((*self).clone())
        }
    };
}

macro_rules! impl_single_child_basics_without_merge {
    ($ty:ty, $node_type:expr, $name:literal) => {
        fn child(&self, idx: usize) -> Option<&dyn Node> {
            if idx == 0 {
                self.inner.as_deref()
            } else {
                None
            }
        }
        fn child_count(&self) -> usize {
            usize::from(self.inner.is_some())
        }
        fn set_children(&mut self, children: Vec<Box<dyn Node>>) -> Result<(), String> {
            set_single_child(&mut self.inner, children, $name)
        }
        fn replace_child(&mut self, idx: usize, child: Box<dyn Node>) -> Result<(), String> {
            replace_single_child(&mut self.inner, idx, child, $name)
        }
        fn children_labels(&self) -> Vec<String> {
            vec![String::new()]
        }
        fn node_type(&self) -> NodeType {
            $node_type
        }
        fn merge_hints(&mut self, _other: &dyn Node) -> Result<(), String> {
            Ok(())
        }
        fn get_node_id(&self) -> i64 {
            self.node_id
        }
        fn set_node_id(&mut self, id: i64) {
            self.node_id = id;
        }
        fn type_name(&self) -> &'static str {
            $name
        }
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn clone_box(&self) -> Box<dyn Node> {
            Box::new((*self).clone())
        }
    };
}

macro_rules! impl_leaf_node_basics_without_merge {
    ($ty:ty, $node_type:expr, $name:literal) => {
        fn child(&self, idx: usize) -> Option<&dyn Node> {
            let _ = idx;
            None
        }
        fn child_count(&self) -> usize {
            0
        }
        fn set_children(&mut self, children: Vec<Box<dyn Node>>) -> Result<(), String> {
            set_no_children(children, $name)
        }
        fn replace_child(&mut self, idx: usize, _child: Box<dyn Node>) -> Result<(), String> {
            Err(format!(
                concat!(
                    "node of type ",
                    $name,
                    " has no children, but attempted to replace child at index {}"
                ),
                idx
            ))
        }
        fn children_labels(&self) -> Vec<String> {
            Vec::new()
        }
        fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
            time_range
        }
        fn node_type(&self) -> NodeType {
            $node_type
        }
        fn get_node_id(&self) -> i64 {
            self.node_id
        }
        fn set_node_id(&mut self, id: i64) {
            self.node_id = id;
        }
        fn type_name(&self) -> &'static str {
            $name
        }
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn clone_box(&self) -> Box<dyn Node> {
            Box::new((*self).clone())
        }
    };
}

#[derive(Default)]
pub struct AggregateExpression {
    pub node_id: i64,
    pub details: AggregateExpressionDetails,
    pub inner: Option<Box<dyn Node>>,
    pub param: Option<Box<dyn Node>>,
}

#[derive(Default)]
pub struct BinaryExpression {
    pub node_id: i64,
    pub details: BinaryExpressionDetails,
    pub lhs: Option<Box<dyn Node>>,
    pub rhs: Option<Box<dyn Node>>,
}

#[derive(Default)]
pub struct FunctionCall {
    pub node_id: i64,
    pub details: FunctionCallDetails,
    pub args: Vec<Box<dyn Node>>,
}

#[derive(Clone, Debug, Default)]
pub struct NumberLiteral {
    pub node_id: i64,
    pub details: NumberLiteralDetails,
}

#[derive(Clone, Debug, Default)]
pub struct StringLiteral {
    pub node_id: i64,
    pub details: StringLiteralDetails,
}

#[derive(Default)]
pub struct UnaryExpression {
    pub node_id: i64,
    pub details: UnaryExpressionDetails,
    pub inner: Option<Box<dyn Node>>,
}

#[derive(Clone, Debug, Default)]
pub struct VectorSelector {
    pub node_id: i64,
    pub details: VectorSelectorDetails,
}

#[derive(Clone, Debug, Default)]
pub struct MatrixSelector {
    pub node_id: i64,
    pub details: MatrixSelectorDetails,
}

#[derive(Default)]
pub struct Subquery {
    pub node_id: i64,
    pub details: SubqueryDetails,
    pub inner: Option<Box<dyn Node>>,
}

#[derive(Default)]
pub struct DeduplicateAndMerge {
    pub node_id: i64,
    pub details: DeduplicateAndMergeDetails,
    pub inner: Option<Box<dyn Node>>,
}

#[derive(Default)]
pub struct DropName {
    pub node_id: i64,
    pub details: DropNameDetails,
    pub inner: Option<Box<dyn Node>>,
}

#[derive(Default)]
pub struct StepInvariantExpression {
    pub node_id: i64,
    pub details: StepInvariantExpressionDetails,
    pub inner: Option<Box<dyn Node>>,
}

#[derive(Clone, Debug, Default)]
pub struct NoOp {
    pub node_id: i64,
    pub details: NoOpDetails,
}

#[derive(Default)]
pub struct EvaluationRoot {
    pub node_id: i64,
    pub details: EvaluationRootDetails,
    pub inner: Option<Box<dyn Node>>,
}

#[derive(Clone, Debug, Default)]
pub struct DataLabelSelector {
    pub node_id: i64,
    pub details: DataLabelSelectorDetails,
}

impl Node for AggregateExpression {
    fn node_type(&self) -> NodeType {
        NodeType::AggregateExpression
    }

    fn child(&self, idx: usize) -> Option<&dyn Node> {
        match idx {
            0 => self.inner.as_deref(),
            1 => self.param.as_deref(),
            _ => None,
        }
    }

    fn child_count(&self) -> usize {
        1 + usize::from(self.param.is_some())
    }

    fn set_children(&mut self, children: Vec<Box<dyn Node>>) -> Result<(), String> {
        match children.len() {
            1 => {
                let mut children = children;
                self.inner = children.pop();
                self.param = None;
                Ok(())
            }
            2 => {
                let mut children = children;
                self.param = children.pop();
                self.inner = children.pop();
                Ok(())
            }
            _ => Err(format!(
                "node of type AggregateExpression expects 1 or 2 children, but got {}",
                children.len()
            )),
        }
    }

    fn replace_child(&mut self, idx: usize, child: Box<dyn Node>) -> Result<(), String> {
        match idx {
            0 => self.inner = Some(child),
            1 => self.param = Some(child),
            _ => {
                return Err(format!(
                    "node of type AggregateExpression supports 2 children, but attempted to replace child at index {idx}"
                ))
            }
        }
        Ok(())
    }

    fn children_labels(&self) -> Vec<String> {
        if self.param.is_none() {
            vec![String::new()]
        } else {
            vec!["expression".to_string(), "parameter".to_string()]
        }
    }

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return false;
        };
        self.details.grouping == other.details.grouping
            && self.details.op == other.details.op
            && self.details.without == other.details.without
    }

    fn describe(&self) -> String {
        let mut builder = aggregation_operation_describe(self.details.op);
        if self.details.without || !self.details.grouping.is_empty() {
            if self.details.without {
                builder.push_str(" without (");
            } else {
                builder.push_str(" by (");
            }
            builder.push_str(&self.details.grouping.join(", "));
            builder.push(')');
        }
        builder
    }

    fn result_type(&self) -> Result<ValueType, String> {
        Ok(ValueType::Vector)
    }

    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        let inner = child_required(&self.inner, 0, "AggregateExpression")?
            .queried_time_range(query_time_range, lookback_delta)?;
        if self.param.is_none() {
            return Ok(inner);
        }
        let param = child_required(&self.param, 1, "AggregateExpression")?
            .queried_time_range(query_time_range, lookback_delta)?;
        Ok(inner.union(param))
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(position_range_from_proto(&self.details.expression_position))
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(match self.details.op {
            x if x == AggregationOperation::AGGREGATION_LIMITK as i32
                || x == AggregationOperation::AGGREGATION_LIMIT_RATIO as i32 =>
            {
                QUERY_PLAN_V2
            }
            _ => QUERY_PLAN_VERSION_ZERO,
        })
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        proto_encode(&self.details)
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = proto_decode(details)?;
        Ok(())
    }

    fn merge_hints(&mut self, _other: &dyn Node) -> Result<(), String> {
        Ok(())
    }

    fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
        time_range
    }

    fn get_node_id(&self) -> i64 {
        self.node_id
    }

    fn set_node_id(&mut self, id: i64) {
        self.node_id = id;
    }

    fn type_name(&self) -> &'static str {
        "AggregateExpression"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn clone_box(&self) -> Box<dyn Node> {
        Box::new((*self).clone())
    }
}

impl Node for BinaryExpression {
    fn node_type(&self) -> NodeType {
        NodeType::BinaryExpression
    }

    fn child(&self, idx: usize) -> Option<&dyn Node> {
        match idx {
            0 => self.lhs.as_deref(),
            1 => self.rhs.as_deref(),
            _ => None,
        }
    }

    fn child_count(&self) -> usize {
        2
    }

    fn set_children(&mut self, children: Vec<Box<dyn Node>>) -> Result<(), String> {
        if children.len() != 2 {
            return Err(format!(
                "node of type BinaryExpression expects 2 children, but got {}",
                children.len()
            ));
        }
        let mut children = children;
        self.rhs = children.pop();
        self.lhs = children.pop();
        Ok(())
    }

    fn replace_child(&mut self, idx: usize, child: Box<dyn Node>) -> Result<(), String> {
        match idx {
            0 => self.lhs = Some(child),
            1 => self.rhs = Some(child),
            _ => {
                return Err(format!(
                    "node of type BinaryExpression supports 2 children, but attempted to replace child at index {idx}"
                ))
            }
        }
        Ok(())
    }

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return false;
        };
        self.details.op == other.details.op
            && self.details.return_bool == other.details.return_bool
            && vector_matching_eq(
                self.details.vector_matching.as_ref(),
                other.details.vector_matching.as_ref(),
            )
    }

    fn merge_hints(&mut self, other: &dyn Node) -> Result<(), String> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            format!(
                "cannot merge hints from {} into BinaryExpression",
                other.type_name()
            )
        })?;
        let this_exclude = self
            .details
            .hints
            .as_ref()
            .is_some_and(|h| h.include.is_empty());
        let other_exclude = other
            .details
            .hints
            .as_ref()
            .is_some_and(|h| h.include.is_empty());
        if this_exclude != other_exclude {
            return Err(
                "cannot merge hints for binary expressions with different hints".to_string(),
            );
        }
        let this_list = if this_exclude {
            self.details.hints.as_ref().map(|h| &h.exclude)
        } else {
            self.details.hints.as_ref().map(|h| &h.include)
        };
        let other_list = if other_exclude {
            other.details.hints.as_ref().map(|h| &h.exclude)
        } else {
            other.details.hints.as_ref().map(|h| &h.include)
        };
        if this_list == other_list {
            Ok(())
        } else {
            Err("cannot merge hints for binary expressions with different hints".to_string())
        }
    }

    fn describe(&self) -> String {
        let mut builder = format!("LHS {}", binary_operation_describe(self.details.op));
        if self.details.return_bool {
            builder.push_str(" bool");
        }
        if let Some(vm) = &self.details.vector_matching {
            if vm.on || !vm.matching_labels.is_empty() {
                if vm.on {
                    builder.push_str(" on (");
                } else {
                    builder.push_str(" ignoring (");
                }
                builder.push_str(&vm.matching_labels.join(", "));
                builder.push(')');
            }
            if vm.card == 1 || vm.card == 2 {
                if vm.card == 2 {
                    builder.push_str(" group_right (");
                } else {
                    builder.push_str(" group_left (");
                }
                builder.push_str(&vm.include.join(", "));
                builder.push(')');
            }
            let fv = &vm.fill_values;
            if fv.lhs_set
                && fv.rhs_set
                && (fv.lhs == fv.rhs || (fv.lhs.is_nan() && fv.rhs.is_nan()))
            {
                builder.push_str(&format!(" fill ({})", format_float(fv.lhs)));
            } else {
                if fv.lhs_set {
                    builder.push_str(&format!(" fill_left ({})", format_float(fv.lhs)));
                }
                if fv.rhs_set {
                    builder.push_str(&format!(" fill_right ({})", format_float(fv.rhs)));
                }
            }
        }
        builder.push_str(" RHS");
        if let Some(hints) = &self.details.hints {
            if hints.include.is_empty() {
                builder.push_str(", hints exclude (");
                builder.push_str(&hints.exclude.join(", "));
            } else {
                builder.push_str(", hints include (");
                builder.push_str(&hints.include.join(", "));
            }
            builder.push(')');
        }
        builder
    }

    fn children_labels(&self) -> Vec<String> {
        vec!["LHS".to_string(), "RHS".to_string()]
    }

    fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
        time_range
    }

    fn result_type(&self) -> Result<ValueType, String> {
        let lhs = child_required(&self.lhs, 0, "BinaryExpression")?.result_type()?;
        let rhs = child_required(&self.rhs, 1, "BinaryExpression")?.result_type()?;
        if lhs == ValueType::Scalar && rhs == ValueType::Scalar {
            return Ok(ValueType::Scalar);
        }
        if lhs != ValueType::Vector && lhs != ValueType::Scalar {
            return Err(format!(
                "left side of binary expression must be scalar or vector, got {lhs}"
            ));
        }
        if rhs != ValueType::Vector && rhs != ValueType::Scalar {
            return Err(format!(
                "right side of binary expression must be scalar or vector, got {rhs}"
            ));
        }
        Ok(ValueType::Vector)
    }

    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        let lhs = child_required(&self.lhs, 0, "BinaryExpression")?
            .queried_time_range(query_time_range, lookback_delta)?;
        let rhs = child_required(&self.rhs, 1, "BinaryExpression")?
            .queried_time_range(query_time_range, lookback_delta)?;
        Ok(lhs.union(rhs))
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(position_range_from_proto(&self.details.expression_position))
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        if let Some(vm) = &self.details.vector_matching {
            if vm.fill_values.lhs_set || vm.fill_values.rhs_set {
                return Ok(QUERY_PLAN_V20);
            }
        }
        Ok(QUERY_PLAN_VERSION_ZERO)
    }

    fn get_node_id(&self) -> i64 {
        self.node_id
    }

    fn set_node_id(&mut self, id: i64) {
        self.node_id = id;
    }

    fn type_name(&self) -> &'static str {
        "BinaryExpression"
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        proto_encode(&self.details)
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = proto_decode(details)?;
        Ok(())
    }

    fn clone_box(&self) -> Box<dyn Node> {
        Box::new((*self).clone())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Node for FunctionCall {
    fn node_type(&self) -> NodeType {
        NodeType::FunctionCall
    }

    fn child(&self, idx: usize) -> Option<&dyn Node> {
        self.args.get(idx).map(|n| n.as_ref())
    }

    fn child_count(&self) -> usize {
        self.args.len()
    }

    fn set_children(&mut self, children: Vec<Box<dyn Node>>) -> Result<(), String> {
        self.args = children;
        Ok(())
    }

    fn replace_child(&mut self, idx: usize, child: Box<dyn Node>) -> Result<(), String> {
        let len = self.args.len();
        let slot = self.args.get_mut(idx).ok_or_else(|| {
            format!(
                "this FunctionCall node has {len} children, but attempted to replace child at index {idx}",
            )
        })?;
        *slot = child;
        Ok(())
    }

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return false;
        };
        self.details.function == other.details.function
            && self.details.absent_labels == other.details.absent_labels
    }

    fn merge_hints(&mut self, _other: &dyn Node) -> Result<(), String> {
        Ok(())
    }

    fn describe(&self) -> String {
        let function = function_name(self.details.function);
        if self.details.absent_labels.is_empty() {
            format!("{function}(...)")
        } else {
            let labels =
                mimir_proto::compat::from_label_adapters_to_string(&self.details.absent_labels);
            format!("{function}(...) with labels {labels}")
        }
    }

    fn children_labels(&self) -> Vec<String> {
        match self.args.len() {
            0 => Vec::new(),
            1 => vec![String::new()],
            n => (0..n).map(|i| format!("param {i}")).collect(),
        }
    }

    fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
        time_range
    }

    fn result_type(&self) -> Result<ValueType, String> {
        function_result_type(self.details.function)
    }

    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        let mut result = QueriedTimeRange::no_data();
        for (i, arg) in self.args.iter().enumerate() {
            if self.details.function
                == mimir_proto::streamingpromqlpb::functions::Function::FUNCTION_INFO as i32
                && i == 1
            {
                let (ts, offset, uniform) = self
                    .args
                    .first()
                    .map(|first| info_select_timestamp_and_offset(first.as_ref()))
                    .unwrap_or((None, 0, false));
                let (min_t, max_t) = compute_queried_time_range(
                    query_time_range,
                    if uniform { ts } else { None },
                    Duration::ZERO,
                    if uniform { offset / 1_000_000 } else { 0 },
                    lookback_delta,
                    false,
                    false,
                );
                result = result.union(QueriedTimeRange::new(min_t, max_t));
                continue;
            }
            result = result.union(arg.queried_time_range(query_time_range, lookback_delta)?);
        }
        Ok(result)
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(position_range_from_proto(&self.details.expression_position))
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(QUERY_PLAN_VERSION_ZERO)
    }

    fn get_node_id(&self) -> i64 {
        self.node_id
    }

    fn set_node_id(&mut self, id: i64) {
        self.node_id = id;
    }

    fn type_name(&self) -> &'static str {
        "FunctionCall"
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        proto_encode(&self.details)
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = proto_decode(details)?;
        Ok(())
    }

    fn clone_box(&self) -> Box<dyn Node> {
        Box::new((*self).clone())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Node for NumberLiteral {
    impl_leaf_node_basics!(NumberLiteral, NodeType::NumberLiteral, "NumberLiteral");

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| self.details.value == other.details.value)
    }

    fn describe(&self) -> String {
        format_float(self.details.value)
    }

    fn result_type(&self) -> Result<ValueType, String> {
        Ok(ValueType::Scalar)
    }

    fn queried_time_range(
        &self,
        _query_time_range: QueryTimeRange,
        _lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        Ok(QueriedTimeRange::no_data())
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(position_range_from_proto(&self.details.expression_position))
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(QUERY_PLAN_VERSION_ZERO)
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        proto_encode(&self.details)
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = proto_decode(details)?;
        Ok(())
    }
}

impl Node for StringLiteral {
    impl_leaf_node_basics!(StringLiteral, NodeType::StringLiteral, "StringLiteral");

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| self.details.value == other.details.value)
    }

    fn describe(&self) -> String {
        format!("{:?}", self.details.value)
    }

    fn result_type(&self) -> Result<ValueType, String> {
        Ok(ValueType::String)
    }

    fn queried_time_range(
        &self,
        _query_time_range: QueryTimeRange,
        _lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        Ok(QueriedTimeRange::no_data())
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(position_range_from_proto(&self.details.expression_position))
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(QUERY_PLAN_VERSION_ZERO)
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        proto_encode(&self.details)
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = proto_decode(details)?;
        Ok(())
    }
}

impl Node for UnaryExpression {
    impl_single_child_basics_without_merge!(
        UnaryExpression,
        NodeType::UnaryExpression,
        "UnaryExpression"
    );

    fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
        time_range
    }

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| self.details.op == other.details.op)
    }

    fn describe(&self) -> String {
        unary_operation_describe(self.details.op)
    }

    fn result_type(&self) -> Result<ValueType, String> {
        child_required(&self.inner, 0, "UnaryExpression")?.result_type()
    }

    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        child_required(&self.inner, 0, "UnaryExpression")?
            .queried_time_range(query_time_range, lookback_delta)
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(position_range_from_proto(&self.details.expression_position))
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(QUERY_PLAN_VERSION_ZERO)
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        proto_encode(&self.details)
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = proto_decode(details)?;
        Ok(())
    }
}

impl Node for VectorSelector {
    impl_leaf_node_basics_without_merge!(
        VectorSelector,
        NodeType::VectorSelector,
        "VectorSelector"
    );

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return false;
        };
        self.details.matchers == other.details.matchers
            && self.details.offset == other.details.offset
            && self.details.return_sample_timestamps == other.details.return_sample_timestamps
            && self.details.return_sample_timestamps_preserve_histograms
                == other.details.return_sample_timestamps_preserve_histograms
            && self.details.smoothed == other.details.smoothed
            && self.details.subsets == other.details.subsets
            && self.details.timestamp == other.details.timestamp
    }

    fn merge_hints(&mut self, other: &dyn Node) -> Result<(), String> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            format!(
                "cannot merge hints from {} into VectorSelector",
                other.type_name()
            )
        })?;
        self.details.skip_histogram_buckets &= other.details.skip_histogram_buckets;
        Ok(())
    }

    fn describe(&self) -> String {
        let mut out = describe_selector(
            &self.details.matchers,
            timestamp_from_proto(self.details.timestamp.as_ref()),
            duration_nanos_from_proto(&self.details.offset),
            None,
            self.details.skip_histogram_buckets,
            false,
            self.details.smoothed,
            false,
            &self.details.subsets,
        );
        if self.details.return_sample_timestamps {
            out.push_str(", return sample timestamps");
        }
        if self.details.return_sample_timestamps_preserve_histograms {
            out.push_str(", return sample timestamps preserving histograms");
        }
        out
    }

    fn result_type(&self) -> Result<ValueType, String> {
        Ok(ValueType::Vector)
    }

    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        let (min_t, max_t) = compute_queried_time_range(
            query_time_range,
            timestamp_from_proto(self.details.timestamp.as_ref()),
            Duration::ZERO,
            duration_ms_from_proto(&self.details.offset),
            lookback_delta,
            false,
            self.details.smoothed,
        );
        Ok(QueriedTimeRange::new(min_t, max_t))
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(position_range_from_proto(&self.details.expression_position))
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(if self.details.smoothed {
            QUERY_PLAN_V4
        } else {
            QUERY_PLAN_VERSION_ZERO
        })
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        proto_encode(&self.details)
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = proto_decode(details)?;
        Ok(())
    }
}

impl Node for MatrixSelector {
    impl_leaf_node_basics_without_merge!(
        MatrixSelector,
        NodeType::MatrixSelector,
        "MatrixSelector"
    );

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return false;
        };
        self.details.anchored == other.details.anchored
            && self.details.anchored_resets_changes == other.details.anchored_resets_changes
            && self.details.counter_aware == other.details.counter_aware
            && self.details.matchers == other.details.matchers
            && self.details.offset == other.details.offset
            && self.details.range == other.details.range
            && self.details.smoothed == other.details.smoothed
            && self.details.subsets == other.details.subsets
            && self.details.timestamp == other.details.timestamp
    }

    fn merge_hints(&mut self, other: &dyn Node) -> Result<(), String> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            format!(
                "cannot merge hints from {} into MatrixSelector",
                other.type_name()
            )
        })?;
        self.details.skip_histogram_buckets &= other.details.skip_histogram_buckets;
        Ok(())
    }

    fn describe(&self) -> String {
        describe_selector(
            &self.details.matchers,
            timestamp_from_proto(self.details.timestamp.as_ref()),
            duration_nanos_from_proto(&self.details.offset),
            Some(duration_from_proto(&self.details.range)),
            self.details.skip_histogram_buckets,
            self.details.anchored,
            self.details.smoothed,
            self.details.counter_aware,
            &self.details.subsets,
        )
    }

    fn result_type(&self) -> Result<ValueType, String> {
        Ok(ValueType::Matrix)
    }

    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        self.queried_time_range_with_sub_range(
            query_time_range,
            self.get_range_params(),
            lookback_delta,
        )
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(position_range_from_proto(&self.details.expression_position))
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(if self.details.anchored || self.details.smoothed {
            QUERY_PLAN_V4
        } else {
            QUERY_PLAN_VERSION_ZERO
        })
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        proto_encode(&self.details)
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = proto_decode(details)?;
        Ok(())
    }
}

impl SplitNode for MatrixSelector {
    fn is_splittable(&self) -> bool {
        !self.details.smoothed && !self.details.anchored
    }

    fn get_range_params(&self) -> RangeParams {
        RangeParams {
            is_set: true,
            range: duration_from_proto(&self.details.range),
            offset_ms: duration_ms_from_proto(&self.details.offset),
            has_timestamp: timestamp_from_proto(self.details.timestamp.as_ref()).is_some(),
            timestamp_ms: timestamp_from_proto(self.details.timestamp.as_ref()).unwrap_or(0),
        }
    }

    fn queried_time_range_with_sub_range(
        &self,
        query_time_range: QueryTimeRange,
        override_range_params: RangeParams,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        let lookback = if !self.details.anchored && !self.details.smoothed {
            Duration::ZERO
        } else {
            lookback_delta
        };
        let ts = if override_range_params.has_timestamp {
            Some(override_range_params.timestamp_ms)
        } else {
            None
        };
        let (min_t, max_t) = compute_queried_time_range(
            query_time_range,
            ts,
            override_range_params.range,
            override_range_params.offset_ms,
            lookback,
            self.details.anchored,
            self.details.smoothed,
        );
        Ok(QueriedTimeRange::new(min_t, max_t))
    }
}

impl Node for Subquery {
    impl_single_child_basics_without_merge!(Subquery, NodeType::Subquery, "Subquery");

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return false;
        };
        self.details.offset == other.details.offset
            && self.details.range == other.details.range
            && self.details.step == other.details.step
            && self.details.timestamp == other.details.timestamp
    }

    fn describe(&self) -> String {
        let mut builder = format!(
            "[{}:{}]",
            format_duration(duration_from_proto(&self.details.range)),
            format_duration(duration_from_proto(&self.details.step))
        );
        if let Some(ts) = timestamp_from_proto(self.details.timestamp.as_ref()) {
            builder.push_str(&format!(" @ {ts} ({})", format_timestamp(ts)));
        }
        let offset = duration_nanos_from_proto(&self.details.offset);
        if offset != 0 {
            builder.push_str(" offset ");
            builder.push_str(&format_duration_nanos(offset as i128));
        }
        builder
    }

    fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
        subquery_children_time_range_with_offset_ms(
            time_range,
            duration_from_proto(&self.details.range),
            duration_from_proto(&self.details.step),
            duration_ms_from_proto(&self.details.offset),
            timestamp_from_proto(self.details.timestamp.as_ref()),
        )
    }

    fn result_type(&self) -> Result<ValueType, String> {
        Ok(ValueType::Matrix)
    }

    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        self.queried_time_range_with_sub_range(
            query_time_range,
            self.get_range_params(),
            lookback_delta,
        )
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(position_range_from_proto(&self.details.expression_position))
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(QUERY_PLAN_VERSION_ZERO)
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        proto_encode(&self.details)
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = proto_decode(details)?;
        Ok(())
    }
}

impl SplitNode for Subquery {
    fn is_splittable(&self) -> bool {
        true
    }

    fn get_range_params(&self) -> RangeParams {
        let ts = timestamp_from_proto(self.details.timestamp.as_ref());
        RangeParams {
            is_set: true,
            range: duration_from_proto(&self.details.range),
            offset_ms: duration_ms_from_proto(&self.details.offset),
            has_timestamp: ts.is_some(),
            timestamp_ms: ts.unwrap_or(0),
        }
    }

    fn queried_time_range_with_sub_range(
        &self,
        query_time_range: QueryTimeRange,
        override_range_params: RangeParams,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        let ts = if override_range_params.has_timestamp {
            Some(override_range_params.timestamp_ms)
        } else {
            None
        };
        let children_time_range = subquery_children_time_range_with_offset_ms(
            query_time_range,
            override_range_params.range,
            duration_from_proto(&self.details.step),
            override_range_params.offset_ms,
            ts,
        );
        child_required(&self.inner, 0, "Subquery")?
            .queried_time_range(children_time_range, lookback_delta)
    }
}

macro_rules! impl_transparent_node {
    ($ty:ty, $node_type:expr, $name:literal, $version:expr) => {
        impl Node for $ty {
            impl_single_child_basics_without_merge!($ty, $node_type, $name);

            fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
                other.as_any().is::<Self>()
            }

            fn describe(&self) -> String {
                String::new()
            }

            fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
                time_range
            }

            fn result_type(&self) -> Result<ValueType, String> {
                child_required(&self.inner, 0, $name)?.result_type()
            }

            fn queried_time_range(
                &self,
                query_time_range: QueryTimeRange,
                lookback_delta: Duration,
            ) -> Result<QueriedTimeRange, String> {
                child_required(&self.inner, 0, $name)?
                    .queried_time_range(query_time_range, lookback_delta)
            }

            fn expression_position(&self) -> Result<PositionRange, String> {
                child_required(&self.inner, 0, $name)?.expression_position()
            }

            fn minimum_required_plan_version(
                &self,
                _time_range: QueryTimeRange,
            ) -> Result<QueryPlanVersion, String> {
                Ok($version)
            }

            fn to_proto_details(&self) -> Result<Vec<u8>, String> {
                proto_encode(&self.details)
            }

            fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
                self.details = proto_decode(details)?;
                Ok(())
            }
        }
    };
}

impl_transparent_node!(
    DeduplicateAndMerge,
    NodeType::DeduplicateAndMerge,
    "DeduplicateAndMerge",
    QUERY_PLAN_VERSION_ZERO
);
impl_transparent_node!(DropName, NodeType::DropName, "DropName", QUERY_PLAN_V1);
impl_transparent_node!(
    EvaluationRoot,
    NodeType::EvaluationRoot,
    "EvaluationRoot",
    QUERY_PLAN_V17
);

impl Node for StepInvariantExpression {
    impl_single_child_basics_without_merge!(
        StepInvariantExpression,
        NodeType::StepInvariantExpression,
        "StepInvariantExpression"
    );

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other.as_any().is::<Self>()
    }

    fn describe(&self) -> String {
        String::new()
    }

    fn children_time_range(&self, _time_range: QueryTimeRange) -> QueryTimeRange {
        QueryTimeRange::new_instant(0)
    }

    fn result_type(&self) -> Result<ValueType, String> {
        child_required(&self.inner, 0, "StepInvariantExpression")?.result_type()
    }

    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        child_required(&self.inner, 0, "StepInvariantExpression")?
            .queried_time_range(self.children_time_range(query_time_range), lookback_delta)
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        child_required(&self.inner, 0, "StepInvariantExpression")?.expression_position()
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(QUERY_PLAN_V1)
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        proto_encode(&self.details)
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = proto_decode(details)?;
        Ok(())
    }
}

impl Node for NoOp {
    impl_leaf_node_basics!(NoOp, NodeType::NoOp, "NoOp");

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| self.details.matrix_selector == other.details.matrix_selector)
    }

    fn describe(&self) -> String {
        if self.details.matrix_selector {
            "matrix".to_string()
        } else {
            String::new()
        }
    }

    fn result_type(&self) -> Result<ValueType, String> {
        Ok(if self.details.matrix_selector {
            ValueType::Matrix
        } else {
            ValueType::Vector
        })
    }

    fn queried_time_range(
        &self,
        _query_time_range: QueryTimeRange,
        _lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        Ok(QueriedTimeRange::no_data())
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(PositionRange::default())
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(QUERY_PLAN_V10)
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        proto_encode(&self.details)
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = proto_decode(details)?;
        Ok(())
    }
}

impl Node for DataLabelSelector {
    impl_leaf_node_basics!(
        DataLabelSelector,
        NodeType::DataLabelSelector,
        "DataLabelSelector"
    );

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| self.details.matchers == other.details.matchers)
    }

    fn describe(&self) -> String {
        describe_selector(
            &self.details.matchers,
            None,
            0,
            None,
            false,
            false,
            false,
            false,
            &[],
        )
    }

    fn result_type(&self) -> Result<ValueType, String> {
        Ok(ValueType::Vector)
    }

    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        let (min_t, max_t) = compute_queried_time_range(
            query_time_range,
            None,
            Duration::ZERO,
            0,
            lookback_delta,
            false,
            false,
        );
        Ok(QueriedTimeRange::new(min_t, max_t))
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(position_range_from_proto(&self.details.expression_position))
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(QUERY_PLAN_V12)
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        proto_encode(&self.details)
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = proto_decode(details)?;
        Ok(())
    }
}

pub const VECTOR_EVALUATION_ROOT_FUNCTION_NAME: &str = "__vector_evaluation_root__";
pub const SCALAR_EVALUATION_ROOT_FUNCTION_NAME: &str = "__scalar_evaluation_root__";

pub fn is_evaluation_root_function_name(name: &str) -> bool {
    name == VECTOR_EVALUATION_ROOT_FUNCTION_NAME || name == SCALAR_EVALUATION_ROOT_FUNCTION_NAME
}

pub fn vector_matching_eq(a: Option<&VectorMatching>, b: Option<&VectorMatching>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            a.card == b.card
                && fill_values_eq(&a.fill_values, &b.fill_values)
                && a.include == b.include
                && a.matching_labels == b.matching_labels
                && a.on == b.on
        }
        _ => false,
    }
}

fn fill_values_eq(a: &VectorMatchFillValues, b: &VectorMatchFillValues) -> bool {
    a.lhs == b.lhs && a.lhs_set == b.lhs_set && a.rhs == b.rhs && a.rhs_set == b.rhs_set
}

fn format_float(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v == f64::INFINITY {
        "+Inf".to_string()
    } else if v == f64::NEG_INFINITY {
        "-Inf".to_string()
    } else if v == 0.0 {
        if v.is_sign_negative() {
            "-0".to_string()
        } else {
            "0".to_string()
        }
    } else {
        let mut s = format!("{v:.6?}");
        if s.contains('.') {
            while s.ends_with('0') {
                s.pop();
            }
            if s.ends_with('.') {
                s.pop();
            }
        }
        s
    }
}

pub fn aggregation_operation_describe(op: i32) -> String {
    match op {
        x if x == AggregationOperation::AGGREGATION_SUM as i32 => "sum".to_string(),
        x if x == AggregationOperation::AGGREGATION_AVG as i32 => "avg".to_string(),
        x if x == AggregationOperation::AGGREGATION_COUNT as i32 => "count".to_string(),
        x if x == AggregationOperation::AGGREGATION_MIN as i32 => "min".to_string(),
        x if x == AggregationOperation::AGGREGATION_MAX as i32 => "max".to_string(),
        x if x == AggregationOperation::AGGREGATION_GROUP as i32 => "group".to_string(),
        x if x == AggregationOperation::AGGREGATION_STDDEV as i32 => "stddev".to_string(),
        x if x == AggregationOperation::AGGREGATION_STDVAR as i32 => "stdvar".to_string(),
        x if x == AggregationOperation::AGGREGATION_TOPK as i32 => "topk".to_string(),
        x if x == AggregationOperation::AGGREGATION_BOTTOMK as i32 => "bottomk".to_string(),
        x if x == AggregationOperation::AGGREGATION_COUNT_VALUES as i32 => {
            "count_values".to_string()
        }
        x if x == AggregationOperation::AGGREGATION_QUANTILE as i32 => "quantile".to_string(),
        x if x == AggregationOperation::AGGREGATION_LIMITK as i32 => "limitk".to_string(),
        x if x == AggregationOperation::AGGREGATION_LIMIT_RATIO as i32 => "limit_ratio".to_string(),
        _ => "unknown".to_string(),
    }
}

pub fn binary_operation_describe(op: i32) -> String {
    match op {
        x if x == BinaryOperation::BINARY_LAND as i32 => "and".to_string(),
        x if x == BinaryOperation::BINARY_LOR as i32 => "or".to_string(),
        x if x == BinaryOperation::BINARY_LUNLESS as i32 => "unless".to_string(),
        x if x == BinaryOperation::BINARY_ATAN2 as i32 => "atan2".to_string(),
        x if x == BinaryOperation::BINARY_SUB as i32 => "-".to_string(),
        x if x == BinaryOperation::BINARY_ADD as i32 => "+".to_string(),
        x if x == BinaryOperation::BINARY_MUL as i32 => "*".to_string(),
        x if x == BinaryOperation::BINARY_MOD as i32 => "%".to_string(),
        x if x == BinaryOperation::BINARY_DIV as i32 => "/".to_string(),
        x if x == BinaryOperation::BINARY_POW as i32 => "^".to_string(),
        x if x == BinaryOperation::BINARY_EQLC as i32 => "==".to_string(),
        x if x == BinaryOperation::BINARY_NEQ as i32 => "!=".to_string(),
        x if x == BinaryOperation::BINARY_LTE as i32 => "<=".to_string(),
        x if x == BinaryOperation::BINARY_LSS as i32 => "<".to_string(),
        x if x == BinaryOperation::BINARY_GTE as i32 => ">=".to_string(),
        x if x == BinaryOperation::BINARY_GTR as i32 => ">".to_string(),
        x if x == BinaryOperation::BINARY_TRIM_UPPER as i32 => "</".to_string(),
        x if x == BinaryOperation::BINARY_TRIM_LOWER as i32 => ">/".to_string(),
        _ => "unknown".to_string(),
    }
}

pub fn unary_operation_describe(op: i32) -> String {
    if op == UnaryOperation::UNARY_SUB as i32 {
        "-".to_string()
    } else {
        "unknown".to_string()
    }
}

pub fn function_name(function: i32) -> String {
    use mimir_proto::streamingpromqlpb::functions::Function;
    if function == Function::FUNCTION_SHARDING_CONCAT as i32 {
        return "__sharded_concat__".to_string();
    }
    if function == Function::FUNCTION_SHARDING_AVG as i32 {
        return "__sharded_avg__".to_string();
    }
    if let Some(function) = crate::operators::functions::registry::Function::from_i32(function) {
        return function.promql_name();
    }
    "unknown".to_string()
}

/// Go `FunctionCall.ResultType`: the return type registered with the function's operator, which
/// includes the sharding functions the PromQL parser does not know.
fn function_result_type(function: i32) -> Result<ValueType, String> {
    crate::operators::functions::registry::Function::from_i32(function)
        .and_then(|function| crate::operators::functions::registered_functions().get(&function))
        .map(|metadata| metadata.return_type)
        .ok_or_else(|| {
            format!(
                "{}: '{}' function",
                crate::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE,
                function_name(function)
            )
        })
}

pub fn subquery_children_time_range(
    parent_time_range: QueryTimeRange,
    subquery_range: Duration,
    step: Duration,
    offset: Duration,
    timestamp_ms: Option<i64>,
) -> QueryTimeRange {
    subquery_children_time_range_with_offset_ms(
        parent_time_range,
        subquery_range,
        step,
        i64::try_from(offset.as_millis()).unwrap_or(i64::MAX),
        timestamp_ms,
    )
}

pub fn subquery_children_time_range_with_offset_ms(
    parent_time_range: QueryTimeRange,
    subquery_range: Duration,
    step: Duration,
    offset_ms: i64,
    timestamp_ms: Option<i64>,
) -> QueryTimeRange {
    let mut start = parent_time_range.start_t;
    let mut end = parent_time_range.end_t;
    let step_ms = step.as_millis().max(1) as i64;
    if let Some(ts) = timestamp_ms {
        start = ts;
        end = ts;
    } else if !parent_time_range.is_instant {
        end = start
            + ((end - start) / parent_time_range.interval_milliseconds)
                * parent_time_range.interval_milliseconds;
    }
    let range_ms = subquery_range.as_millis() as i64;
    let threshold = start - offset_ms - range_ms + 1;
    let mut aligned_start = step_ms * (threshold / step_ms);
    if aligned_start < threshold {
        aligned_start += step_ms;
    }
    end -= offset_ms;
    QueryTimeRange::new_range(aligned_start, end, step_ms)
}

pub fn compute_queried_time_range(
    time_range: QueryTimeRange,
    timestamp_ms: Option<i64>,
    selector_range: Duration,
    offset_ms: i64,
    lookback_delta: Duration,
    _anchored: bool,
    smoothed: bool,
) -> (i64, i64) {
    let range_ms = selector_range.as_millis() as i64;
    let lookback_ms = lookback_delta.as_millis() as i64;
    let min_t = timestamp_ms.unwrap_or(time_range.start_t) - lookback_ms - range_ms - offset_ms + 1;
    let mut max_t = timestamp_ms.unwrap_or(time_range.end_t) - offset_ms;
    if smoothed {
        max_t += lookback_ms;
    }
    (min_t, max_t)
}

pub(crate) fn info_select_timestamp_and_offset(node: &dyn Node) -> (Option<i64>, i64, bool) {
    fn inspect(
        node: &dyn Node,
        enclosing: &mut Vec<(Option<i64>, i64)>,
        first: &mut Option<(Option<i64>, i64)>,
        uniform: &mut bool,
        found: &mut bool,
        reference_free: &mut bool,
    ) -> bool {
        let Ok(value_type) = node.result_type() else {
            return false;
        };
        if value_type != ValueType::Vector && value_type != ValueType::Matrix {
            return false;
        }
        match node.type_name() {
            "VectorSelector" | "MatrixSelector" => {
                let ts = node
                    .as_any()
                    .downcast_ref::<VectorSelector>()
                    .map(|v| timestamp_from_proto(v.details.timestamp.as_ref()))
                    .or_else(|| {
                        node.as_any()
                            .downcast_ref::<MatrixSelector>()
                            .map(|m| timestamp_from_proto(m.details.timestamp.as_ref()))
                    })
                    .flatten();
                let mut offset = node
                    .as_any()
                    .downcast_ref::<VectorSelector>()
                    .map(|v| duration_nanos_from_proto(&v.details.offset))
                    .or_else(|| {
                        node.as_any()
                            .downcast_ref::<MatrixSelector>()
                            .map(|m| duration_nanos_from_proto(&m.details.offset))
                    })
                    .unwrap_or(0);
                let mut ts = ts;
                for (subquery_ts, subquery_offset) in enclosing.iter().rev() {
                    if ts.is_none() {
                        offset += *subquery_offset;
                        ts = *subquery_ts;
                    }
                }
                let reference = (ts, offset);
                if first.is_none() {
                    *first = Some(reference);
                    *found = true;
                } else if first.is_some_and(|f| {
                    if f.0.is_none() || reference.0.is_none() {
                        f.0.is_none() && reference.0.is_none() && f.1 == reference.1
                    } else {
                        let nanos = |r: (Option<i64>, i64)| {
                            i128::from(r.0.unwrap_or(0)) * 1_000_000 - i128::from(r.1)
                        };
                        nanos(f) == nanos(reference)
                    }
                }) {
                } else {
                    *uniform = false;
                }
                return true;
            }
            "DataLabelSelector" => return false,
            _ => {}
        }
        if node.type_name() == "Subquery" {
            let subquery = node.as_any().downcast_ref::<Subquery>();
            enclosing.push((
                subquery.and_then(|s| timestamp_from_proto(s.details.timestamp.as_ref())),
                subquery
                    .map(|s| duration_nanos_from_proto(&s.details.offset))
                    .unwrap_or(0),
            ));
        }
        let mut has_selector = false;
        for child in crate::planning::children_iter(node) {
            if inspect(child, enclosing, first, uniform, found, reference_free) {
                has_selector = true;
            }
        }
        if node.type_name() == "Subquery" {
            enclosing.pop();
        }
        if !has_selector {
            *reference_free = true;
        }
        has_selector
    }

    let mut first = None;
    let mut uniform = true;
    let mut found = false;
    let mut reference_free = false;
    let mut enclosing = Vec::new();
    inspect(
        node,
        &mut enclosing,
        &mut first,
        &mut uniform,
        &mut found,
        &mut reference_free,
    );
    if !found {
        return (None, 0, false);
    }
    let (ts, offset) = first.unwrap_or((None, 0));
    (ts, offset, uniform && !reference_free)
}

/// The core node factories Go registers from `init()` in planning/core.
pub fn core_node_factories() -> Vec<crate::planning::NodeFactory> {
    vec![
        || Box::new(AggregateExpression::default()),
        || Box::new(BinaryExpression::default()),
        || Box::new(FunctionCall::default()),
        || Box::new(NumberLiteral::default()),
        || Box::new(StringLiteral::default()),
        || Box::new(UnaryExpression::default()),
        || Box::new(VectorSelector::default()),
        || Box::new(MatrixSelector::default()),
        || Box::new(Subquery::default()),
        || Box::new(DeduplicateAndMerge::default()),
        || Box::new(StepInvariantExpression::default()),
        || Box::new(DropName::default()),
        || Box::new(NoOp::default()),
        || Box::new(DataLabelSelector::default()),
        || Box::new(EvaluationRoot::default()),
    ]
}

/// Core nodes are registered when the node factory registry is first used, like Go's `init()`;
/// this only registers factories that are missing.
pub fn register_core_nodes() -> Result<(), String> {
    for factory in core_node_factories() {
        if !crate::planning::is_node_factory_registered(factory().node_type()) {
            crate::planning::register_node_factory(factory)?;
        }
    }
    Ok(())
}

impl Clone for AggregateExpression {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id,
            details: self.details.clone(),
            inner: self.inner.as_ref().map(|n| n.clone_box()),
            param: self.param.as_ref().map(|n| n.clone_box()),
        }
    }
}

impl Clone for BinaryExpression {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id,
            details: self.details.clone(),
            lhs: self.lhs.as_ref().map(|n| n.clone_box()),
            rhs: self.rhs.as_ref().map(|n| n.clone_box()),
        }
    }
}

impl Clone for FunctionCall {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id,
            details: self.details.clone(),
            args: self.args.iter().map(|n| n.clone_box()).collect(),
        }
    }
}

macro_rules! impl_clone_single_child {
    ($ty:ty) => {
        impl Clone for $ty {
            fn clone(&self) -> Self {
                Self {
                    node_id: self.node_id,
                    details: self.details.clone(),
                    inner: self.inner.as_ref().map(|n| n.clone_box()),
                }
            }
        }
    };
}

impl_clone_single_child!(UnaryExpression);
impl_clone_single_child!(Subquery);
impl_clone_single_child!(DeduplicateAndMerge);
impl_clone_single_child!(DropName);
impl_clone_single_child!(StepInvariantExpression);

impl Clone for EvaluationRoot {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id,
            details: self.details.clone(),
            inner: self.inner.as_ref().map(|n| n.clone_box()),
        }
    }
}

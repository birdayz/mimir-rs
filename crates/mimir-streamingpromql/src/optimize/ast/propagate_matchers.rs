//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/propagate_matchers.go

use std::collections::HashSet;

use crate::planning::core::{
    SCALAR_EVALUATION_ROOT_FUNCTION_NAME, VECTOR_EVALUATION_ROOT_FUNCTION_NAME,
};
use crate::types::LabelMatcher;
use mimir_promql::{Expr, ItemType};

#[derive(Clone, Debug, Default)]
struct StringSet {
    values: HashSet<String>,
}

impl StringSet {
    fn from_list(list: &[String]) -> Self {
        Self {
            values: list.iter().cloned().collect(),
        }
    }

    fn contains(&self, value: &str) -> bool {
        self.values.contains(value)
    }

    fn intersection(&self, other: &Self) -> Self {
        Self {
            values: self.values.intersection(&other.values).cloned().collect(),
        }
    }

    fn union(&self, other: &Self) -> Self {
        Self {
            values: self.values.union(&other.values).cloned().collect(),
        }
    }

    fn difference(&self, other: &Self) -> Self {
        Self {
            values: self.values.difference(&other.values).cloned().collect(),
        }
    }
}

#[derive(Clone, Debug)]
struct EnrichedVectorSelector {
    path: Vec<usize>,
    matchers: Vec<LabelMatcher>,
    labels_set: StringSet,
    include: bool,
    contains_agg: bool,
}

pub struct PropagateMatchers {
    changed: bool,
}

impl Default for PropagateMatchers {
    fn default() -> Self {
        Self::new()
    }
}

impl PropagateMatchers {
    pub fn new() -> Self {
        Self { changed: false }
    }

    pub fn name(&self) -> &str {
        "Propagate matchers"
    }

    pub fn has_changed(&self) -> bool {
        self.changed
    }

    pub fn apply_expr(&mut self, expr: &mut Expr) -> Result<(), String> {
        self.map_root(expr);
        Ok(())
    }

    fn map_root(&mut self, expr: &mut Expr) {
        if let Expr::Binary(b) = expr {
            self.propagate_matchers_in_binary_expr(b);
            return;
        }

        for child in node_children_mut(expr) {
            self.map_root(child);
        }
    }

    fn extract_vector_selectors(
        &mut self,
        expr: &mut Expr,
    ) -> (Vec<EnrichedVectorSelector>, Vec<LabelMatcher>) {
        match expr {
            Expr::VectorSelector(vs) => {
                let matchers = vs.label_matchers.clone();
                (
                    vec![EnrichedVectorSelector {
                        path: Vec::new(),
                        matchers: matchers.clone(),
                        labels_set: StringSet::default(),
                        include: false,
                        contains_agg: false,
                    }],
                    matchers,
                )
            }
            Expr::MatrixSelector(ms) => {
                let (mut vss, matchers) = self.extract_vector_selectors(&mut ms.vector_selector);
                prefix_paths(&mut vss, 0);
                (vss, matchers)
            }
            Expr::Paren(p) => {
                let (mut vss, matchers) = self.extract_vector_selectors(&mut p.expr);
                prefix_paths(&mut vss, 0);
                (vss, matchers)
            }
            Expr::Unary(u) => {
                let (mut vss, matchers) = self.extract_vector_selectors(&mut u.expr);
                prefix_paths(&mut vss, 0);
                (vss, matchers)
            }
            Expr::Subquery(s) => {
                let (mut vss, matchers) = self.extract_vector_scalars(&mut s.expr);
                prefix_paths(&mut vss, 0);
                (vss, matchers)
            }
            Expr::StepInvariant(s) => {
                let (mut vss, matchers) = self.extract_vector_selectors(&mut s.expr);
                prefix_paths(&mut vss, 0);
                (vss, matchers)
            }
            Expr::Call(c) => {
                if let Some(index) = vector_selector_argument_index(&c.func.name) {
                    if index < 0 {
                        // Fall through to recursing into all args.
                    } else {
                        let Some(arg) = c.args.0.get_mut(index as usize) else {
                            return (Vec::new(), Vec::new());
                        };
                        let (mut vss, matchers) = self.extract_vector_selectors(arg);
                        prefix_paths(&mut vss, index as usize);
                        return (vss, matchers);
                    }
                }

                for arg in &mut c.args.0 {
                    self.extract_vector_selectors(arg);
                }
                (Vec::new(), Vec::new())
            }
            Expr::Aggregate(a) => self.extract_vector_selectors_from_aggregate(a),
            Expr::Binary(b) => self.propagate_matchers_in_binary_expr(b),
            Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::Duration(_) => {
                (Vec::new(), Vec::new())
            }
        }
    }

    fn extract_vector_scalars(
        &mut self,
        expr: &mut Expr,
    ) -> (Vec<EnrichedVectorSelector>, Vec<LabelMatcher>) {
        self.extract_vector_selectors(expr)
    }

    fn extract_vector_selectors_from_aggregate(
        &mut self,
        agg: &mut mimir_promql::AggregateExpr,
    ) -> (Vec<EnrichedVectorSelector>, Vec<LabelMatcher>) {
        let include = !agg.without;
        if agg.grouping.is_empty() && include {
            if let Some(expr) = &mut agg.expr {
                self.extract_vector_selectors(expr);
            }
            return (Vec::new(), Vec::new());
        }

        let Some(expr) = &mut agg.expr else {
            return (Vec::new(), Vec::new());
        };
        let (mut vss, label_matchers) = self.extract_vector_selectors(expr);
        if vss.is_empty() {
            return (Vec::new(), Vec::new());
        }
        prefix_paths(&mut vss, 0);

        let grouping_set = StringSet::from_list(&agg.grouping);
        for vs in &mut vss {
            update_vector_selector_with_aggregation_info(vs, &grouping_set, include);
        }
        let new_matchers = self.get_matchers_to_propagate(&label_matchers, &grouping_set, include);
        (vss, new_matchers)
    }

    fn get_matchers_to_propagate(
        &self,
        matchers_src: &[LabelMatcher],
        labels_set: &StringSet,
        include: bool,
    ) -> Vec<LabelMatcher> {
        let mut matchers = Vec::new();
        for m in matchers_src {
            if is_internal_matcher(m) {
                continue;
            }
            if include != labels_set.contains(&m.name) {
                continue;
            }
            matchers.push(m.clone());
        }
        matchers
    }

    fn propagate_matchers_in_binary_expr(
        &mut self,
        e: &mut mimir_promql::BinaryExpr,
    ) -> (Vec<EnrichedVectorSelector>, Vec<LabelMatcher>) {
        if e.op == ItemType::Lor {
            self.extract_vector_selectors(&mut e.lhs);
            self.extract_vector_selectors(&mut e.rhs);
            return (Vec::new(), Vec::new());
        }

        let (mut vss_l, matchers_l) = self.extract_vector_selectors(&mut e.lhs);
        let has_l = !vss_l.is_empty();
        let (mut vss_r, matchers_r) = self.extract_vector_selectors(&mut e.rhs);
        let has_r = !vss_r.is_empty();

        if !has_l && !has_r {
            return (Vec::new(), Vec::new());
        }
        if !has_l {
            prefix_paths(&mut vss_r, 1);
            return (vss_r, matchers_r);
        }
        if !has_r {
            prefix_paths(&mut vss_l, 0);
            return (vss_l, matchers_l);
        }

        let default_matching = mimir_promql::VectorMatching {
            card: mimir_promql::VectorMatchCardinality::OneToOne,
            matching_labels: Vec::new(),
            on: false,
            include: Vec::new(),
            fill_values: mimir_promql::VectorMatchFillValues::default(),
        };
        let vector_matching = e.vector_matching.as_ref().unwrap_or(&default_matching);
        let matching_labels_set = StringSet::from_list(&vector_matching.matching_labels);
        let on = vector_matching.on;
        let fill = vector_matching.fill_values.clone();

        let mut new_matchers_l = Vec::new();
        if e.op != ItemType::Lunless && fill.rhs.is_none() {
            new_matchers_l = self.get_matchers_to_propagate(&matchers_r, &matching_labels_set, on);
            for vs in &mut vss_l {
                if combine_matchers(
                    &mut vs.matchers,
                    &new_matchers_l,
                    &vs.labels_set,
                    vs.include,
                ) {
                    self.changed = true;
                }
            }
        }

        let mut new_matchers_r = Vec::new();
        if fill.lhs.is_none() && fill.rhs.is_none() {
            new_matchers_r = self.get_matchers_to_propagate(&matchers_l, &matching_labels_set, on);
            for vs in &mut vss_r {
                if combine_matchers(
                    &mut vs.matchers,
                    &new_matchers_r,
                    &vs.labels_set,
                    vs.include,
                ) {
                    self.changed = true;
                }
            }
        }

        apply_matchers_to_selectors(&mut e.lhs, &vss_l);
        apply_matchers_to_selectors(&mut e.rhs, &vss_r);

        let mut all_matchers = new_matchers_l.clone();
        combine_matchers(
            &mut all_matchers,
            &new_matchers_r,
            &StringSet::default(),
            false,
        );

        prefix_paths(&mut vss_l, 0);
        prefix_paths(&mut vss_r, 1);
        let mut vss = vss_l;
        vss.extend(vss_r);
        (vss, all_matchers)
    }
}

fn prefix_paths(selectors: &mut [EnrichedVectorSelector], index: usize) {
    for selector in selectors {
        selector.path.insert(0, index);
    }
}

fn update_vector_selector_with_aggregation_info(
    vs: &mut EnrichedVectorSelector,
    grouping_set: &StringSet,
    include: bool,
) {
    if vs.contains_agg {
        match (vs.include, include) {
            (true, true) => vs.labels_set = vs.labels_set.intersection(grouping_set),
            (false, false) => vs.labels_set = vs.labels_set.union(grouping_set),
            (true, false) => vs.labels_set = vs.labels_set.difference(grouping_set),
            (false, true) => {
                vs.labels_set = grouping_set.difference(&vs.labels_set);
                vs.include = true;
            }
        }
        return;
    }
    vs.labels_set = grouping_set.clone();
    vs.include = include;
    vs.contains_agg = true;
}

fn combine_matchers(
    matchers: &mut Vec<LabelMatcher>,
    matchers_to_add: &[LabelMatcher],
    labels_set: &StringSet,
    include: bool,
) -> bool {
    let mut matchers_map: HashSet<(String, u8, String)> = matchers
        .iter()
        .map(|m| (m.name.clone(), m.match_type as u8, m.value.clone()))
        .collect();
    let mut changed = false;
    for m in matchers_to_add {
        let key = (m.name.clone(), m.match_type as u8, m.value.clone());
        if matchers_map.contains(&key) {
            continue;
        }
        if include != labels_set.contains(&m.name) {
            continue;
        }
        matchers.push(m.clone());
        matchers_map.insert(key);
        changed = true;
    }
    changed
}

fn is_internal_matcher(m: &LabelMatcher) -> bool {
    m.name.starts_with("__")
}

pub fn vector_selector_argument_index(func_name: &str) -> Option<i32> {
    let index = match func_name {
        "changes" | "resets" => 0,
        "abs" | "sgn" | "sqrt" | "exp" | "deriv" | "ln" | "log2" | "log10" | "ceil" | "floor"
        | "clamp" | "clamp_min" | "clamp_max" => 0,
        "round" => 0,
        "double_exponential_smoothing" | "holt_winters" | "predict_linear" => 0,
        "acos" | "acosh" | "asin" | "asinh" | "atan" | "atanh" | "cos" | "cosh" | "sin"
        | "sinh" | "tan" | "tanh" | "deg" | "rad" => 0,
        "rate" | "delta" | "increase" | "idelta" | "irate" => 0,
        "integral" => 0,
        "histogram_avg"
        | "histogram_count"
        | "histogram_sum"
        | "histogram_stddev"
        | "histogram_stdvar"
        | "histogram_quantiles" => 0,
        "histogram_quantile" => 1,
        "histogram_fraction" => 2,
        "avg_over_time"
        | "min_over_time"
        | "max_over_time"
        | "sum_over_time"
        | "count_over_time"
        | "stddev_over_time"
        | "stdvar_over_time"
        | "first_over_time"
        | "last_over_time"
        | "present_over_time"
        | "mad_over_time"
        | "ts_of_min_over_time"
        | "ts_of_max_over_time"
        | "ts_of_first_over_time"
        | "ts_of_last_over_time" => 0,
        "quantile_over_time" => 1,
        "minute" | "hour" | "day_of_week" | "day_of_month" | "day_of_year" | "days_in_month"
        | "month" | "year" => 0,
        "timestamp" | "start_timestamp" => 0,
        "end" | "max_of" | "min_of" | "pi" | "range" | "start" | "step" | "time" | "vector" => -1,
        "scalar" | "absent" | "absent_over_time" => -1,
        name if name == SCALAR_EVALUATION_ROOT_FUNCTION_NAME => -1,
        "label_join" | "label_replace" | "info" | "sort" | "sort_desc" | "sort_by_label"
        | "sort_by_label_desc" => -1,
        name if name == VECTOR_EVALUATION_ROOT_FUNCTION_NAME => 0,
        _ => return None,
    };
    Some(index)
}

fn node_children_mut(node: &mut Expr) -> Vec<&mut Expr> {
    match node {
        Expr::Aggregate(a) => {
            let mut out = Vec::new();
            if let Some(expr) = &mut a.expr {
                out.push(expr.as_mut());
            }
            if let Some(param) = &mut a.param {
                out.push(param.as_mut());
            }
            out
        }
        Expr::Binary(b) => vec![b.lhs.as_mut(), b.rhs.as_mut()],
        Expr::Call(c) => c.args.0.iter_mut().collect(),
        Expr::MatrixSelector(ms) => vec![ms.vector_selector.as_mut()],
        Expr::Subquery(s) => vec![s.expr.as_mut()],
        Expr::Paren(p) => vec![p.expr.as_mut()],
        Expr::Unary(u) => vec![u.expr.as_mut()],
        Expr::StepInvariant(s) => vec![s.expr.as_mut()],
        Expr::Duration(d) => {
            let mut out = Vec::new();
            if let Some(lhs) = &mut d.lhs {
                out.push(lhs.as_mut());
            }
            if let Some(rhs) = &mut d.rhs {
                out.push(rhs.as_mut());
            }
            out
        }
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::VectorSelector(_) => Vec::new(),
    }
}

fn child_at_mut(expr: &mut Expr, index: usize) -> Option<&mut Expr> {
    match expr {
        Expr::Aggregate(a) => {
            let mut current = 0;
            if let Some(inner) = &mut a.expr {
                if current == index {
                    return Some(inner);
                }
                current += 1;
            }
            if let Some(param) = &mut a.param {
                if current == index {
                    return Some(param);
                }
            }
            None
        }
        Expr::Binary(b) => match index {
            0 => Some(&mut b.lhs),
            1 => Some(&mut b.rhs),
            _ => None,
        },
        Expr::Call(c) => c.args.0.get_mut(index),
        Expr::MatrixSelector(ms) => (index == 0).then_some(&mut ms.vector_selector),
        Expr::Subquery(s) => (index == 0).then_some(&mut s.expr),
        Expr::Paren(p) => (index == 0).then_some(&mut p.expr),
        Expr::Unary(u) => (index == 0).then_some(&mut u.expr),
        Expr::StepInvariant(s) => (index == 0).then_some(&mut s.expr),
        Expr::Duration(d) => {
            let mut current = 0;
            if let Some(lhs) = &mut d.lhs {
                if current == index {
                    return Some(lhs);
                }
                current += 1;
            }
            if let Some(rhs) = &mut d.rhs {
                if current == index {
                    return Some(rhs);
                }
            }
            None
        }
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::VectorSelector(_) => None,
    }
}

fn child_at_path_mut<'a>(mut expr: &'a mut Expr, path: &[usize]) -> Option<&'a mut Expr> {
    for &index in path {
        expr = child_at_mut(expr, index)?;
    }
    Some(expr)
}

fn apply_matchers_to_selectors(expr: &mut Expr, selectors: &[EnrichedVectorSelector]) {
    for selector in selectors {
        if let Some(Expr::VectorSelector(vs)) = child_at_path_mut(expr, &selector.path) {
            vs.label_matchers = selector.matchers.clone();
        }
    }
}

impl crate::optimize::AstOptimizationPass for PropagateMatchers {
    fn name(&self) -> &str {
        "Propagate matchers"
    }

    fn apply(&mut self, expression: String) -> Result<String, String> {
        let mut expr = crate::expression::parse_expression(&expression)?;
        self.apply_expr(&mut expr)?;
        Ok(expr.to_string())
    }
}

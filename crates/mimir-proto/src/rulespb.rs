//! Ported from github.com/grafana/mimir/pkg/ruler/rulespb/rules.proto, compat.go and custom.go

#![allow(
    unused_imports,
    non_camel_case_types,
    non_snake_case,
    clippy::derive_partial_eq_without_eq,
    clippy::large_enum_variant,
    clippy::upper_case_acronyms
)]

use prost::Message as _;

#[derive(Clone, PartialEq, prost::Message)]
pub struct RuleGroupDesc {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub namespace: String,
    #[prost(message, required, tag = "3")]
    pub interval: crate::well_known::GoDuration,
    #[prost(message, repeated, tag = "4")]
    pub rules: Vec<crate::rulespb::RuleDesc>,
    #[prost(string, tag = "6")]
    pub user: String,
    #[prost(message, repeated, tag = "9")]
    pub options: Vec<prost_types::Any>,
    #[prost(string, repeated, tag = "10")]
    pub source_tenants: Vec<String>,
    #[prost(message, required, tag = "11")]
    pub evaluation_delay: crate::well_known::GoDuration,
    #[prost(message, required, tag = "13")]
    pub query_offset: crate::well_known::GoDuration,
    #[prost(bool, tag = "12")]
    pub align_evaluation_time_on_interval: bool,
    #[prost(message, repeated, tag = "14")]
    pub labels: Vec<crate::compat::LabelAdapter>,
    #[prost(int32, tag = "15")]
    pub limit: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct RuleDesc {
    #[prost(string, tag = "1")]
    pub expr: String,
    #[prost(string, tag = "2")]
    pub record: String,
    #[prost(string, tag = "3")]
    pub alert: String,
    #[prost(message, required, tag = "4")]
    pub r#for: crate::well_known::GoDuration,
    #[prost(message, required, tag = "13")]
    pub keep_firing_for: crate::well_known::GoDuration,
    #[prost(message, repeated, tag = "5")]
    pub labels: Vec<crate::compat::LabelAdapter>,
    #[prost(message, repeated, tag = "6")]
    pub annotations: Vec<crate::compat::LabelAdapter>,
}

/// Ported from `RuleGroupList` in `rulespb/custom.go`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RuleGroupList(pub Vec<RuleGroupDesc>);

impl RuleGroupList {
    /// Ported from `RuleGroupList.Formatted`: groups by namespace while
    /// preserving insertion order of first appearance.
    pub fn formatted(&self) -> Vec<(String, Vec<FormattedRuleGroup>)> {
        let mut groups: Vec<(String, Vec<FormattedRuleGroup>)> = Vec::new();
        for group in &self.0 {
            let formatted = FormattedRuleGroup::from_proto(group);
            if let Some((_, existing)) = groups
                .iter_mut()
                .find(|(namespace, _)| namespace == &group.namespace)
            {
                existing.push(formatted);
            } else {
                groups.push((group.namespace.clone(), vec![formatted]));
            }
        }
        groups
    }
}

/// Rust representation of a `rulefmt.RuleGroup` (see `rulespb/compat.go`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FormattedRuleGroup {
    pub name: String,
    pub namespace: String,
    pub user: String,
    pub interval_nanos: i64,
    pub query_offset_nanos: i64,
    pub evaluation_delay_nanos: i64,
    pub align_evaluation_time_on_interval: bool,
    pub source_tenants: Vec<String>,
    pub labels: Vec<crate::compat::PromLabel>,
    pub limit: i32,
    pub rules: Vec<FormattedRule>,
}

/// Rust representation of a `rulefmt.Rule`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FormattedRule {
    pub expr: String,
    pub record: String,
    pub alert: String,
    pub for_nanos: i64,
    pub keep_firing_for_nanos: i64,
    pub labels: Vec<crate::compat::PromLabel>,
    pub annotations: Vec<crate::compat::PromLabel>,
}

impl FormattedRuleGroup {
    /// Ported from `FromProto` in `rulespb/compat.go`.
    pub fn from_proto(group: &RuleGroupDesc) -> Self {
        Self {
            name: group.name.clone(),
            namespace: group.namespace.clone(),
            user: group.user.clone(),
            interval_nanos: group.interval.0,
            query_offset_nanos: if group.query_offset.0 > 0 {
                group.query_offset.0
            } else {
                0
            },
            evaluation_delay_nanos: if group.evaluation_delay.0 > 0 {
                group.evaluation_delay.0
            } else {
                0
            },
            align_evaluation_time_on_interval: group.align_evaluation_time_on_interval,
            source_tenants: group.source_tenants.clone(),
            labels: crate::compat::from_label_adapters_to_labels(&group.labels).labels,
            limit: group.limit,
            rules: group
                .rules
                .iter()
                .map(|rule| FormattedRule {
                    expr: rule.expr.clone(),
                    record: rule.record.clone(),
                    alert: rule.alert.clone(),
                    for_nanos: rule.r#for.0,
                    keep_firing_for_nanos: rule.keep_firing_for.0,
                    labels: crate::compat::from_label_adapters_to_labels(&rule.labels).labels,
                    annotations: crate::compat::from_label_adapters_to_labels(&rule.annotations)
                        .labels,
                })
                .collect(),
        }
    }

    /// Ported from `ToProto` in `rulespb/compat.go`.
    pub fn to_proto(&self) -> RuleGroupDesc {
        RuleGroupDesc {
            name: self.name.clone(),
            namespace: self.namespace.clone(),
            user: self.user.clone(),
            interval: crate::well_known::GoDuration(self.interval_nanos),
            query_offset: crate::well_known::GoDuration(self.query_offset_nanos),
            evaluation_delay: crate::well_known::GoDuration(self.evaluation_delay_nanos),
            align_evaluation_time_on_interval: self.align_evaluation_time_on_interval,
            source_tenants: self.source_tenants.clone(),
            labels: crate::compat::from_labels_to_label_adapters(&crate::compat::PromLabels {
                labels: self.labels.clone(),
            }),
            limit: self.limit,
            rules: self
                .rules
                .iter()
                .map(|rule| RuleDesc {
                    expr: rule.expr.clone(),
                    record: rule.record.clone(),
                    alert: rule.alert.clone(),
                    r#for: crate::well_known::GoDuration(rule.for_nanos),
                    keep_firing_for: crate::well_known::GoDuration(rule.keep_firing_for_nanos),
                    labels: crate::compat::from_labels_to_label_adapters(
                        &crate::compat::PromLabels {
                            labels: rule.labels.clone(),
                        },
                    ),
                    annotations: crate::compat::from_labels_to_label_adapters(
                        &crate::compat::PromLabels {
                            labels: rule.annotations.clone(),
                        },
                    ),
                })
                .collect(),
            options: Vec::new(),
        }
    }
}

/// Ported from `ToProto` in `rulespb/compat.go`.
pub fn to_proto(user: &str, namespace: &str, group: &FormattedRuleGroup) -> RuleGroupDesc {
    let mut group = group.clone();
    group.user = user.to_string();
    group.namespace = namespace.to_string();
    group.to_proto()
}

/// Ported from `FromProto` in `rulespb/compat.go`.
pub fn from_proto(group: &RuleGroupDesc) -> FormattedRuleGroup {
    FormattedRuleGroup::from_proto(group)
}

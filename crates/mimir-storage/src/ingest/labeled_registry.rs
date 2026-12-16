//! Go `prometheus.WrapRegistererWith(labels, reg)` for components that register their metrics
//! into a plain [`Registry`].
//!
//! Ported from github.com/prometheus/client_golang/prometheus/wrap.go (as used by
//! github.com/grafana/mimir/pkg/storage/ingest/multi_cluster_reader.go for the per write
//! compartment `write_compartment="<id>"` registerer).
//!
//! The component registers into a private child registry; [`register_labeled_child`] then
//! exposes everything gathered from the child through the parent with the constant labels added.

use std::collections::HashMap;

use prometheus::core::{Collector, Desc};
use prometheus::proto::{LabelPair, MetricFamily};
use prometheus::Registry;

struct LabeledRegistryCollector {
    child: Registry,
    labels: Vec<(String, String)>,
    descs: Vec<Desc>,
}

impl Collector for LabeledRegistryCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut mfs = self.child.gather();
        for mf in &mut mfs {
            for m in mf.mut_metric().iter_mut() {
                let mut pairs: Vec<LabelPair> = m.take_label().into_vec();
                for (k, v) in &self.labels {
                    let mut lp = LabelPair::default();
                    lp.set_name(k.clone());
                    lp.set_value(v.clone());
                    pairs.push(lp);
                }
                pairs.sort_by(|a, b| a.get_name().cmp(b.get_name()));
                m.set_label(pairs.into());
            }
        }
        mfs
    }
}

/// Registers every metric of `child` into `parent` with the constant `labels` added (Go
/// `prometheus.WrapRegistererWith(labels, parent)`).
///
/// Call it once the component has registered its metrics into `child`: the descriptors used
/// for `parent`'s consistency checks are taken from the metrics present at that time, while
/// metrics registered into `child` later are still exported on every gather.
pub fn register_labeled_child(
    parent: &Registry,
    child: Registry,
    labels: &[(&str, &str)],
) -> prometheus::Result<()> {
    let const_labels: HashMap<String, String> = labels
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    let mut descs = Vec::new();
    for mf in child.gather() {
        let mut variable_labels: Vec<String> = mf
            .get_metric()
            .first()
            .map(|m| m.get_label().iter().map(|l| l.get_name().to_string()).collect())
            .unwrap_or_default();
        variable_labels.sort();
        if let Ok(d) = Desc::new(
            mf.get_name().to_string(),
            mf.get_help().to_string(),
            variable_labels,
            const_labels.clone(),
        ) {
            descs.push(d);
        }
    }
    parent.register(Box::new(LabeledRegistryCollector {
        child,
        labels: labels
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect(),
        descs,
    }))
}

/// Maps a family name of a child registry to the name exposed through the parent.
pub type FamilyRename = fn(&str) -> String;

struct ChildrenCollector {
    children: Vec<Registry>,
    labels: Vec<(String, String)>,
    rename: Option<FamilyRename>,
    descs: Vec<Desc>,
}

impl ChildrenCollector {
    /// Families of every child merged by name (two children may export the same family with
    /// different label values), renamed and carrying the constant labels.
    fn families(&self) -> Vec<MetricFamily> {
        let mut merged: Vec<MetricFamily> = Vec::new();
        for child in &self.children {
            for mut mf in child.gather() {
                if let Some(rename) = self.rename {
                    let renamed = rename(mf.get_name());
                    mf.set_name(renamed);
                }
                match merged.iter_mut().find(|m| m.get_name() == mf.get_name()) {
                    Some(existing) => existing.mut_metric().extend(mf.take_metric()),
                    None => merged.push(mf),
                }
            }
        }
        for mf in &mut merged {
            for m in mf.mut_metric().iter_mut() {
                let mut pairs: Vec<LabelPair> = m.take_label().into_vec();
                for (k, v) in &self.labels {
                    let mut lp = LabelPair::default();
                    lp.set_name(k.clone());
                    lp.set_value(v.clone());
                    pairs.push(lp);
                }
                pairs.sort_by(|a, b| a.get_name().cmp(b.get_name()));
                m.set_label(pairs.into());
            }
        }
        merged
    }
}

impl Collector for ChildrenCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.families()
    }
}

struct SharedChildrenCollector(std::sync::Arc<ChildrenCollector>);

impl Collector for SharedChildrenCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.0.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.0.collect()
    }
}

/// A registration made by [`register_labeled_children`] that can be removed again, which also
/// removes every time series it exported.
pub struct LabeledChildren {
    collector: std::sync::Arc<ChildrenCollector>,
}

impl LabeledChildren {
    /// Removes the registration from `parent`; `false` if it was not registered there.
    pub fn unregister(&self, parent: &Registry) -> bool {
        parent
            .unregister(Box::new(SharedChildrenCollector(std::sync::Arc::clone(
                &self.collector,
            ))))
            .is_ok()
    }
}

/// Go `prometheus.WrapCollectorWith(labels, reg)` over several child registries, registered
/// into `parent` as one removable collector. Families sharing a name across children are merged;
/// `rename` optionally maps every family name. The descriptors take their constant labels from
/// `labels`, so two registrations differing only in a label value never collide.
///
/// As in [`register_labeled_child`], descriptors come from the families present at call time
/// while later-registered metrics are still exported on every gather.
pub fn register_labeled_children(
    parent: &Registry,
    children: Vec<Registry>,
    labels: &[(&str, &str)],
    rename: Option<FamilyRename>,
) -> prometheus::Result<LabeledChildren> {
    let const_labels: HashMap<String, String> = labels
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    let mut collector = ChildrenCollector {
        children,
        labels: labels
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect(),
        rename,
        descs: Vec::new(),
    };
    let mut descs = Vec::new();
    for mf in collector.families() {
        let mut variable_labels: Vec<String> = mf
            .get_metric()
            .first()
            .map(|m| {
                m.get_label()
                    .iter()
                    .map(|l| l.get_name().to_string())
                    .filter(|name| !const_labels.contains_key(name))
                    .collect()
            })
            .unwrap_or_default();
        variable_labels.sort();
        if let Ok(d) = Desc::new(
            mf.get_name().to_string(),
            mf.get_help().to_string(),
            variable_labels,
            const_labels.clone(),
        ) {
            descs.push(d);
        }
    }
    collector.descs = descs;
    let collector = std::sync::Arc::new(collector);
    parent.register(Box::new(SharedChildrenCollector(std::sync::Arc::clone(
        &collector,
    ))))?;
    Ok(LabeledChildren { collector })
}

#[cfg(test)]
mod tests {
    use super::*;
    use prometheus::{Counter, Encoder, TextEncoder};

    fn child_with_counter(v: f64) -> Registry {
        let reg = Registry::new();
        let c = Counter::new("cortex_test_total", "help").unwrap();
        c.inc_by(v);
        reg.register(Box::new(c)).unwrap();
        reg
    }

    #[test]
    fn children_are_exported_with_distinct_labels() {
        let parent = Registry::new();
        register_labeled_child(&parent, child_with_counter(1.0), &[("write_compartment", "0")])
            .unwrap();
        register_labeled_child(&parent, child_with_counter(2.0), &[("write_compartment", "1")])
            .unwrap();
        // Registering the same labels twice is a duplicate, like Go.
        assert!(register_labeled_child(
            &parent,
            child_with_counter(3.0),
            &[("write_compartment", "1")]
        )
        .is_err());

        let mut buf = Vec::new();
        TextEncoder::new().encode(&parent.gather(), &mut buf).unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert!(text.contains("cortex_test_total{write_compartment=\"0\"} 1"), "{text}");
        assert!(text.contains("cortex_test_total{write_compartment=\"1\"} 2"), "{text}");
    }
}

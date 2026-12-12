//! Write-request grouping across read compartments.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/compartments.go.

use mimir_common::compartments::{tenant_id_with_read_compartment, TopicRouter};
use mimir_common::tenant::Metadata;
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::{LabelPair, TimeSeries, WriteRequest};
use mimir_proto::sharding::{shard_by_all_labels, shard_by_metric_name};

/// Partition-ring tokens for all series and metadata items that belong to one
/// read compartment. Indexes and tokens are parallel slices.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompartmentTokens {
    pub compartment_id: usize,
    pub topic: String,
    pub indexes: Vec<usize>,
    pub tokens: Vec<u32>,
}

impl CompartmentTokens {
    /// Maps token-level indexes returned by per-partition grouping back to the
    /// original write-request indexes.
    pub fn write_request_indexes(&self, token_indexes: &[usize]) -> Vec<usize> {
        token_indexes
            .iter()
            .map(|&index| self.indexes[index])
            .collect()
    }
}

pub(crate) fn metric_name_of(labels: &[LabelPair]) -> &str {
    labels
        .iter()
        .find(|label| label.name.as_ref() == b"__name__")
        .and_then(|label| label.value_str().ok())
        .unwrap_or("")
}

#[allow(dead_code)]
pub(crate) fn token_for_labels(user_id: &str, labels: &[LabelAdapter]) -> u32 {
    shard_by_all_labels(
        user_id,
        labels
            .iter()
            .map(|label| (label.name.as_str(), label.value.as_str())),
    )
}

pub(crate) fn token_for_label_pairs(user_id: &str, labels: &[LabelPair]) -> u32 {
    shard_by_all_labels(
        user_id,
        labels
            .iter()
            .filter_map(|label| Some((label.name_str().ok()?, label.value_str().ok()?))),
    )
}

pub(crate) fn token_for_metadata(user_id: &str, metric_family_name: &str) -> u32 {
    shard_by_metric_name(user_id, metric_family_name)
}

/// Groups series and metadata by read compartment and computes partition-ring
/// tokens. Returns (non-empty compartments, metadata start index).
pub fn get_compartment_tokens_for_write_request(
    router: &TopicRouter,
    user_id: &str,
    req: &WriteRequest,
) -> (Vec<CompartmentTokens>, usize) {
    let initial_metadata_index = req.timeseries.len();
    let mut by_compartment: Vec<CompartmentTokens> = (0..router.num_compartments())
        .map(|compartment_id| CompartmentTokens {
            compartment_id,
            topic: router.topic_for_compartment(compartment_id).to_string(),
            indexes: Vec::new(),
            tokens: Vec::new(),
        })
        .collect();

    for (index, series) in req.timeseries.iter().enumerate() {
        let metric_name = metric_name_of(&series.labels);
        let compartment = router.compartment_for_metric(user_id, metric_name);
        by_compartment[compartment].indexes.push(index);
        by_compartment[compartment]
            .tokens
            .push(token_for_label_pairs(user_id, &series.labels));
    }

    for (index, metadata) in req.metadata.iter().enumerate() {
        let compartment = router.compartment_for_metric(user_id, &metadata.metric_family_name);
        by_compartment[compartment]
            .indexes
            .push(initial_metadata_index + index);
        by_compartment[compartment]
            .tokens
            .push(token_for_metadata(user_id, &metadata.metric_family_name));
    }

    by_compartment.retain(|entry| !entry.indexes.is_empty());
    (by_compartment, initial_metadata_index)
}

/// Per-compartment usage-tracker series hashes. The hashes in each group keep
/// request order, and groups are ordered by ascending compartment ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserSeries {
    pub user_id: String,
    pub series: Vec<u64>,
}

pub fn group_series_hashes_by_read_compartment(
    router: &TopicRouter,
    user_id: &str,
    metadata: &Metadata,
    timeseries: &[TimeSeries],
    series_hashes: &[u64],
) -> Vec<UserSeries> {
    let num_compartments = router.num_compartments();
    let mut counts = vec![0usize; num_compartments];
    let mut compartments = Vec::with_capacity(timeseries.len());
    for series in timeseries {
        let metric_name = metric_name_of(&series.labels);
        let compartment = router.compartment_for_metric(user_id, metric_name);
        compartments.push(compartment);
        counts[compartment] += 1;
    }

    let mut groups = Vec::new();
    for (compartment, count) in counts.iter().copied().enumerate() {
        if count > 0 {
            groups.push(UserSeries {
                user_id: metadata
                    .with_tenant(&tenant_id_with_read_compartment(user_id, compartment)),
                series: vec![0; count],
            });
        }
    }

    let mut group_by_compartment = vec![0usize; num_compartments];
    let mut next_group = 0usize;
    for compartment in 0..num_compartments {
        if counts[compartment] == 0 {
            continue;
        }
        group_by_compartment[compartment] = next_group;
        next_group += 1;
    }

    let mut written = vec![0usize; num_compartments];
    for (index, hash) in series_hashes.iter().copied().enumerate() {
        let Some(&compartment) = compartments.get(index) else {
            break;
        };
        let group_index = group_by_compartment[compartment];
        let slot = written[compartment];
        groups[group_index].series[slot] = hash;
        written[compartment] += 1;
    }

    groups
}

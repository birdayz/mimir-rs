//! HA sample deduplication strategies.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/ha_dedupe.go,
//! ha_dedupe_per_request.go and ha_dedupe_per_sample.go.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use mimir_config::Overrides;
use mimir_proto::cortexpb::{TimeSeries, WriteRequest};
use prometheus::Registry;

use crate::costattribution::Manager;
use crate::distributor::DistributorMetrics;
use crate::errors::HaDedupeError;
use crate::ha_tracker::{check_sample, HaTracker, HaTrackerError};

pub const REASON_TOO_MANY_HA_CLUSTERS: &str = "too_many_ha_clusters";
pub const UNKNOWN_REPLICA_STATE: u8 = 0;
pub const REPLICA_IS_PRIMARY: u8 = 1;
pub const REPLICA_NOT_HA: u8 = 2;
pub const REPLICA_DEDUPED: u8 = 4;
pub const REPLICA_REJECTED_TOO_MANY_CLUSTERS: u8 = 8;
pub const REPLICA_ACCEPTED: u8 = REPLICA_IS_PRIMARY | REPLICA_NOT_HA;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct HaReplica {
    pub cluster: Vec<u8>,
    pub replica: Vec<u8>,
}

impl HaReplica {
    pub fn from_strs(cluster: &str, replica: &str) -> Self {
        Self {
            cluster: cluster.as_bytes().to_vec(),
            replica: replica.as_bytes().to_vec(),
        }
    }

    fn cluster_string(&self) -> String {
        String::from_utf8_lossy(&self.cluster).into_owned()
    }

    fn replica_string(&self) -> String {
        String::from_utf8_lossy(&self.replica).into_owned()
    }
}

#[derive(Clone, Debug)]
pub struct ReplicaInfo {
    pub state: u8,
    pub sample_count: usize,
    pub earliest_sample_timestamp: i64,
}

impl ReplicaInfo {
    fn new(default_sample_timestamp: i64) -> Self {
        Self {
            state: UNKNOWN_REPLICA_STATE,
            sample_count: 0,
            earliest_sample_timestamp: default_sample_timestamp,
        }
    }
}

pub fn replica_state_equals(state: u8, other: u8) -> bool {
    if other == UNKNOWN_REPLICA_STATE {
        state == UNKNOWN_REPLICA_STATE
    } else {
        state & other != 0
    }
}

/// HA labels in (cluster, replica) order as raw bytes, matching Go string semantics.
/// Lossy UTF-8 conversion would collapse distinct invalid-UTF-8 replicas.
pub fn find_ha_labels_in_series(
    replica_label: &str,
    cluster_label: &str,
    series: &TimeSeries,
) -> (Vec<u8>, Vec<u8>) {
    let mut cluster = Vec::new();
    let mut replica = Vec::new();
    for label in &series.labels {
        if label.name.as_ref() == replica_label.as_bytes() {
            replica = label.value.to_vec();
        }
        if label.name.as_ref() == cluster_label.as_bytes() {
            cluster = label.value.to_vec();
        }
    }
    (cluster, replica)
}

pub fn get_earliest_sample_timestamp(req: &WriteRequest, default_timestamp: i64) -> i64 {
    let mut earliest = default_timestamp;
    for ts in &req.timeseries {
        if let Some(sample) = ts.samples.first() {
            earliest = earliest.min(sample.timestamp_ms);
        }
        if let Some(histogram) = ts.histograms.first() {
            earliest = earliest.min(histogram.timestamp);
        }
    }
    earliest
}

pub fn update_earliest_sample_timestamp(info: &mut ReplicaInfo, ts: &TimeSeries) {
    for sample in &ts.samples {
        info.earliest_sample_timestamp = info.earliest_sample_timestamp.min(sample.timestamp_ms);
    }
    for histogram in &ts.histograms {
        info.earliest_sample_timestamp = info.earliest_sample_timestamp.min(histogram.timestamp);
    }
}

pub fn get_replicas_and_infos(
    req: &WriteRequest,
    ha_replica_label: &str,
    ha_cluster_label: &str,
    default_sample_timestamp: i64,
    track_earliest_per_replica: bool,
) -> (Vec<HaReplica>, HashMap<HaReplica, ReplicaInfo>) {
    let mut replicas = Vec::with_capacity(req.timeseries.len());
    let mut replica_infos: HashMap<HaReplica, ReplicaInfo> = HashMap::new();

    for ts in &req.timeseries {
        let (cluster, replica) = find_ha_labels_in_series(ha_replica_label, ha_cluster_label, ts);
        let current = HaReplica { cluster, replica };
        replicas.push(current.clone());
        let info = replica_infos
            .entry(current)
            .or_insert_with(|| ReplicaInfo::new(default_sample_timestamp));
        info.sample_count += ts.samples.len() + ts.histograms.len();
        if track_earliest_per_replica {
            update_earliest_sample_timestamp(info, ts);
        }
    }
    (replicas, replica_infos)
}

pub fn find_labels_for_rejected_too_many_clusters(
    replica_infos: &HashMap<HaReplica, ReplicaInfo>,
    replicas: &[HaReplica],
    req: &WriteRequest,
) -> Vec<(String, String)> {
    let Some(rejected) = replica_infos
        .iter()
        .find(|(_, info)| replica_state_equals(info.state, REPLICA_REJECTED_TOO_MANY_CLUSTERS))
        .map(|(replica, _)| replica.clone())
    else {
        return Vec::new();
    };
    for (idx, replica) in replicas.iter().enumerate() {
        if *replica == rejected {
            return req
                .timeseries
                .get(idx)
                .map(|ts| label_pairs(&ts.labels))
                .unwrap_or_default();
        }
    }
    Vec::new()
}

fn label_pairs(labels: &[mimir_proto::cortexpb::LabelPair]) -> Vec<(String, String)> {
    labels
        .iter()
        .filter_map(|l| {
            Some((
                l.name_str().ok()?.to_string(),
                l.value_str().ok()?.to_string(),
            ))
        })
        .collect()
}

/// Partitions the request in-place so accepted timeseries are at the front.
/// Returns the index of the last accepted entry, or -1 if none were accepted.
pub fn sort_by_accepted(
    req: &mut WriteRequest,
    replica_infos: &HashMap<HaReplica, ReplicaInfo>,
    replicas: &mut [HaReplica],
) -> isize {
    sort_by_accepted_with_raw(req, &mut [], replica_infos, replicas)
}

pub fn sort_by_accepted_with_raw(
    req: &mut WriteRequest,
    raw_timeseries: &mut [Option<bytes::Bytes>],
    replica_infos: &HashMap<HaReplica, ReplicaInfo>,
    replicas: &mut [HaReplica],
) -> isize {
    let track_raw = raw_timeseries.len() == req.timeseries.len();
    if replicas.is_empty() {
        return -1;
    }
    let mut left = 0isize;
    let mut right = replicas.len() as isize - 1;
    let accepted = |replica: &HaReplica| {
        replica_infos
            .get(replica)
            .map(|info| replica_state_equals(info.state, REPLICA_ACCEPTED))
            .unwrap_or(false)
    };
    while left < right {
        while left < right && accepted(&replicas[left as usize]) {
            left += 1;
        }
        while right > left && !accepted(&replicas[right as usize]) {
            right -= 1;
        }
        if left == right {
            break;
        }
        req.timeseries.swap(left as usize, right as usize);
        if track_raw {
            raw_timeseries.swap(left as usize, right as usize);
        }
        replicas.swap(left as usize, right as usize);
        left += 1;
        right -= 1;
    }
    if left == right {
        if accepted(&replicas[left as usize]) {
            return left;
        }
        return left - 1;
    }
    right
}

pub fn remove_ha_replica_labels(
    req: &mut WriteRequest,
    last_accepted: isize,
    replicas: &[HaReplica],
    replica_infos: &HashMap<HaReplica, ReplicaInfo>,
    ha_replica_label: &str,
) {
    remove_ha_replica_labels_with_raw(
        req,
        &mut [],
        last_accepted,
        replicas,
        replica_infos,
        ha_replica_label,
    );
}

pub fn remove_ha_replica_labels_with_raw(
    req: &mut WriteRequest,
    raw_timeseries: &mut [Option<bytes::Bytes>],
    last_accepted: isize,
    replicas: &[HaReplica],
    replica_infos: &HashMap<HaReplica, ReplicaInfo>,
    ha_replica_label: &str,
) {
    if last_accepted < 0 {
        return;
    }
    let track_raw = raw_timeseries.len() == req.timeseries.len();
    for i in 0..=last_accepted as usize {
        let Some(replica) = replicas.get(i) else {
            continue;
        };
        let Some(info) = replica_infos.get(replica) else {
            continue;
        };
        if !replica_state_equals(info.state, REPLICA_IS_PRIMARY) {
            continue;
        }
        if let Some(ts) = req.timeseries.get_mut(i) {
            let before = ts.labels.len();
            ts.labels
                .retain(|label| label.name_str().ok() != Some(ha_replica_label));
            if track_raw && ts.labels.len() != before {
                if let Some(slot) = raw_timeseries.get_mut(i) {
                    *slot = None;
                }
            }
        }
    }
}

/// Shared dedupe metrics and config access.
pub struct HaDedupe {
    pub limits: std::sync::Arc<Overrides>,
    pub tracker: std::sync::Arc<dyn HaTracker>,
    pub metrics: std::sync::Arc<DistributorMetrics>,
    pub cost_attribution: Option<std::sync::Arc<Manager>>,
}

impl HaDedupe {
    pub fn new(
        limits: std::sync::Arc<Overrides>,
        tracker: std::sync::Arc<dyn HaTracker>,
        cost_attribution: Option<std::sync::Arc<Manager>>,
        reg: Option<&Registry>,
    ) -> Self {
        Self::with_metrics(
            limits,
            tracker,
            cost_attribution,
            std::sync::Arc::new(DistributorMetrics::new(reg)),
        )
    }

    pub fn with_metrics(
        limits: std::sync::Arc<Overrides>,
        tracker: std::sync::Arc<dyn HaTracker>,
        cost_attribution: Option<std::sync::Arc<Manager>>,
        metrics: std::sync::Arc<DistributorMetrics>,
    ) -> Self {
        Self {
            limits,
            tracker,
            metrics,
            cost_attribution,
        }
    }

    pub fn ha_labels(&self, user: &str) -> (String, String) {
        let limits = self.limits.for_tenant(user);
        (
            limits.ha_cluster_label.clone(),
            limits.ha_replica_label.clone(),
        )
    }

    pub fn use_sample_time_for_failover(&self, user: &str) -> bool {
        self.limits
            .for_tenant(user)
            .ha_tracker_sample_failover_timeout
            .as_std()
            .map(|d| !d.is_zero())
            .unwrap_or(false)
    }

    pub fn per_sample_dedupe(&self, user: &str) -> bool {
        self.limits.for_tenant(user).ha_tracker_per_sample_dedupe
    }

    pub fn accept_ha_samples(&self, user: &str) -> bool {
        self.limits.for_tenant(user).accept_ha_samples
    }

    pub async fn dedupe_per_request(
        &self,
        user: &str,
        req: &mut WriteRequest,
        now_ms: i64,
        group: &str,
        next: &mut (dyn FnMut(&mut WriteRequest) -> Result<(), HaDedupeError> + Send),
    ) -> Result<(), HaDedupeError> {
        self.dedupe_per_request_with_raw(user, req, &mut [], now_ms, group, next)
            .await
    }

    pub async fn dedupe_per_request_with_raw(
        &self,
        user: &str,
        req: &mut WriteRequest,
        raw_timeseries: &mut [Option<bytes::Bytes>],
        now_ms: i64,
        group: &str,
        next: &mut (dyn FnMut(&mut WriteRequest) -> Result<(), HaDedupeError> + Send),
    ) -> Result<(), HaDedupeError> {
        let (cluster_label, replica_label) = self.ha_labels(user);
        let Some(first) = req.timeseries.first() else {
            return next(req);
        };
        let (cluster, replica) = find_ha_labels_in_series(&replica_label, &cluster_label, first);
        let cluster = String::from_utf8_lossy(&cluster);
        let replica = String::from_utf8_lossy(&replica);
        let num_samples: usize = req
            .timeseries
            .iter()
            .map(|ts| ts.samples.len() + ts.histograms.len())
            .sum();
        let sample_timestamp = if self.use_sample_time_for_failover(user) {
            get_earliest_sample_timestamp(req, now_ms)
        } else {
            now_ms
        };

        match check_sample(
            self.tracker.as_ref(),
            user,
            &cluster,
            &replica,
            sample_timestamp,
            now_ms,
        )
        .await
        {
            Ok(remove_replica) => {
                if remove_replica {
                    let track_raw = raw_timeseries.len() == req.timeseries.len();
                    for (idx, ts) in req.timeseries.iter_mut().enumerate() {
                        let before = ts.labels.len();
                        ts.labels
                            .retain(|label| label.name_str().ok() != Some(replica_label.as_str()));
                        if track_raw && ts.labels.len() != before {
                            raw_timeseries[idx] = None;
                        }
                    }
                } else {
                    DistributorMetrics::inc(
                        &self.metrics.non_ha_samples,
                        &[user],
                        num_samples as f64,
                    );
                }
                next(req)
            }
            Err(err) => {
                if let HaTrackerError::ReplicasDidNotMatch(_) = err {
                    DistributorMetrics::inc(
                        &self.metrics.deduped_samples,
                        &[user, &cluster],
                        num_samples as f64,
                    );
                }
                if let HaTrackerError::TooManyClusters(_) = err {
                    DistributorMetrics::inc(
                        &self.metrics.discarded_samples_too_many_ha_clusters,
                        &[user, group],
                        num_samples as f64,
                    );
                    if let Some(manager) = &self.cost_attribution {
                        if let Some(tracker) = manager.sample_tracker(user) {
                            let labels = label_pairs(&first.labels);
                            let pairs: Vec<(&str, &str)> = labels
                                .iter()
                                .map(|(k, v)| (k.as_str(), v.as_str()))
                                .collect();
                            tracker.increment_discarded_samples_pairs(
                                &pairs,
                                num_samples as f64,
                                REASON_TOO_MANY_HA_CLUSTERS,
                                SystemTime::now(),
                            );
                        }
                    }
                }
                Err(HaDedupeError::from(err))
            }
        }
    }

    pub async fn dedupe_per_sample(
        &self,
        user: &str,
        req: &mut WriteRequest,
        now_ms: i64,
        group: &str,
        next: &mut (dyn FnMut(&mut WriteRequest) -> Result<(), HaDedupeError> + Send),
    ) -> Result<(), HaDedupeError> {
        let (has_accepted, err) = self.dedupe_per_sample_split(user, req, now_ms, group).await;
        if has_accepted {
            next(req)?;
        }
        match err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Returns whether any series were accepted, and the first rejection (or dedupe) error.
    /// Accepted series stay in `req` so the caller can keep processing them.
    pub async fn dedupe_per_sample_split(
        &self,
        user: &str,
        req: &mut WriteRequest,
        now_ms: i64,
        group: &str,
    ) -> (bool, Option<HaDedupeError>) {
        self.dedupe_per_sample_split_with_raw(user, req, &mut Vec::new(), now_ms, group)
            .await
    }

    pub async fn dedupe_per_sample_split_with_raw(
        &self,
        user: &str,
        req: &mut WriteRequest,
        raw_timeseries: &mut Vec<Option<bytes::Bytes>>,
        now_ms: i64,
        group: &str,
    ) -> (bool, Option<HaDedupeError>) {
        let (cluster_label, replica_label) = self.ha_labels(user);
        let use_sample_time = self.use_sample_time_for_failover(user);
        let (mut replicas, mut replica_infos) =
            get_replicas_and_infos(req, &replica_label, &cluster_label, now_ms, use_sample_time);

        let mut samples_per_state: HashMap<u8, usize> = HashMap::new();
        let mut dedup_errors: Vec<HaTrackerError> = Vec::new();
        let mut rejection_errors: Vec<HaTrackerError> = Vec::new();
        for (replica, info) in replica_infos.iter_mut() {
            let state = match check_sample(
                self.tracker.as_ref(),
                user,
                &replica.cluster_string(),
                &replica.replica_string(),
                info.earliest_sample_timestamp,
                now_ms,
            )
            .await
            {
                Ok(true) => REPLICA_IS_PRIMARY,
                Ok(false) => REPLICA_NOT_HA,
                Err(err) => match &err {
                    HaTrackerError::ReplicasDidNotMatch(_) => {
                        dedup_errors.push(err);
                        REPLICA_DEDUPED
                    }
                    HaTrackerError::TooManyClusters(_) => {
                        rejection_errors.push(err);
                        REPLICA_REJECTED_TOO_MANY_CLUSTERS
                    }
                    _ => {
                        rejection_errors.push(err);
                        UNKNOWN_REPLICA_STATE
                    }
                },
            };
            info.state = state;
            *samples_per_state.entry(state).or_default() += info.sample_count;
        }

        let too_many_clusters_labels = if samples_per_state
            .get(&REPLICA_REJECTED_TOO_MANY_CLUSTERS)
            .copied()
            .unwrap_or(0)
            > 0
        {
            find_labels_for_rejected_too_many_clusters(&replica_infos, &replicas, req)
        } else {
            Vec::new()
        };

        let track_raw = raw_timeseries.len() == req.timeseries.len();
        let last_accepted =
            sort_by_accepted_with_raw(req, raw_timeseries, &replica_infos, &mut replicas);
        remove_ha_replica_labels_with_raw(
            req,
            raw_timeseries,
            last_accepted,
            &replicas,
            &replica_infos,
            &replica_label,
        );

        let now = SystemTime::now();
        for (replica, info) in &replica_infos {
            if replica_state_equals(info.state, REPLICA_DEDUPED) && info.sample_count > 0 {
                let cluster = replica.cluster_string();
                DistributorMetrics::inc(
                    &self.metrics.deduped_samples,
                    &[user, &cluster],
                    info.sample_count as f64,
                );
            }
        }
        if let Some(count) = samples_per_state.get(&REPLICA_NOT_HA).copied() {
            if count > 0 {
                DistributorMetrics::inc(&self.metrics.non_ha_samples, &[user], count as f64);
            }
        }
        if let Some(count) = samples_per_state
            .get(&REPLICA_REJECTED_TOO_MANY_CLUSTERS)
            .copied()
        {
            if count > 0 {
                if let Some(manager) = &self.cost_attribution {
                    if let Some(tracker) = manager.sample_tracker(user) {
                        let pairs: Vec<(&str, &str)> = too_many_clusters_labels
                            .iter()
                            .map(|(k, v)| (k.as_str(), v.as_str()))
                            .collect();
                        tracker.increment_discarded_samples_pairs(
                            &pairs,
                            count as f64,
                            REASON_TOO_MANY_HA_CLUSTERS,
                            now,
                        );
                    }
                }
                DistributorMetrics::inc(
                    &self.metrics.discarded_samples_too_many_ha_clusters,
                    &[user, group],
                    count as f64,
                );
            }
        }

        if last_accepted >= 0 {
            let kept = last_accepted as usize + 1;
            req.timeseries.truncate(kept);
            if track_raw {
                raw_timeseries.truncate(kept);
            }
        } else {
            req.timeseries.clear();
            if track_raw {
                raw_timeseries.clear();
            }
        }

        let err = rejection_errors
            .into_iter()
            .next()
            .or_else(|| dedup_errors.into_iter().next())
            .map(HaDedupeError::from);
        (last_accepted >= 0, err)
    }
}

/// Extracts the `group` label value used by the customer-facing dedupe metrics.
pub fn request_group(req: &WriteRequest, group_label: &str) -> String {
    let mut value = String::new();
    for ts in &req.timeseries {
        for label in &ts.labels {
            if label.name_str().ok() == Some(group_label) {
                if let Ok(v) = label.value_str() {
                    value = v.to_string();
                }
            }
        }
        if !value.is_empty() {
            break;
        }
    }
    value
}

/// UNIX epoch in milliseconds.
pub fn unix_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

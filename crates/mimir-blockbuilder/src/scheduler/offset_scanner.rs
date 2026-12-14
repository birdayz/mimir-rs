//! Startup offset scanning for the block-builder scheduler.
//!
//! Ported from github.com/grafana/mimir/pkg/blockbuilder/scheduler/offset_scanner.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use mimir_common::services::ServiceContext;
use mimir_storage::ingest::KafkaClient;

use crate::scheduler::metrics::SchedulerMetrics;

/// An <offset, timestamp> pair discovered while probing Kafka.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OffsetTime {
    pub offset: i64,
    pub time: DateTime<Utc>,
}

/// Identifies the Kafka offsets of one partition on one cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionOffsets {
    pub partition: i32,
    pub start: i64,
    pub resume: i64,
    pub end: i64,
}

/// Offset lookup abstraction used by the scanner.
#[async_trait::async_trait]
pub trait OffsetStore: Send + Sync {
    /// Returns (offset, timestamp, is_end_offset).
    async fn offset_after_time(
        &self,
        ctx: &ServiceContext,
        topic: &str,
        partition: i32,
        t: DateTime<Utc>,
    ) -> Result<(i64, DateTime<Utc>, bool), String>;
}

fn utc_from_millis(ms: i64) -> Option<DateTime<Utc>> {
    DateTime::<Utc>::from_timestamp_millis(ms)
}

type TenantOffsets = HashMap<String, HashMap<i32, (i64, i64)>>;

/// Cached ListOffsets-after-time client.
pub struct OffsetFinder {
    pub offsets: parking_lot::Mutex<HashMap<i64, TenantOffsets>>,
    client: Arc<KafkaClient>,
}

impl OffsetFinder {
    pub fn new(client: Arc<KafkaClient>) -> Self {
        Self {
            offsets: parking_lot::Mutex::new(HashMap::new()),
            client,
        }
    }

    pub fn set_offsets_for_test(
        &self,
        t: DateTime<Utc>,
        offsets: HashMap<String, HashMap<i32, (i64, i64)>>,
    ) {
        self.offsets.lock().insert(t.timestamp_millis(), offsets);
    }
}

#[async_trait::async_trait]
impl OffsetStore for OffsetFinder {
    async fn offset_after_time(
        &self,
        _ctx: &ServiceContext,
        topic: &str,
        partition: i32,
        t: DateTime<Utc>,
    ) -> Result<(i64, DateTime<Utc>, bool), String> {
        let key = t.timestamp_millis();
        let cached = self
            .offsets
            .lock()
            .get(&key)
            .and_then(|o| o.get(topic))
            .cloned();
        let part_map = match cached {
            Some(p) => p,
            None => {
                let partitions = self
                    .client
                    .list_topic_partition_ids(topic)
                    .await
                    .map_err(|e| e.to_string())?;
                let mut part_map = HashMap::new();
                for p in partitions {
                    let mut result = self
                        .client
                        .list_offset_with_timestamp(topic, p, key)
                        .await
                        .map_err(|e| e.to_string())?;
                    // kadm's ListOffsetsAfterMilli re-requests the end offset when the
                    // broker returns offset -1 for a timestamp lookup (no record at or
                    // after the requested time), then reports timestamp -1.
                    if key != -1 && result.offset == -1 {
                        let end = self
                            .client
                            .list_offset_with_timestamp(topic, p, -1)
                            .await
                            .map_err(|e| e.to_string())?;
                        result = mimir_storage::ingest::ListedOffset {
                            offset: end.offset,
                            timestamp: -1,
                        };
                    }
                    part_map.insert(p, (result.offset, result.timestamp));
                }
                self.offsets
                    .lock()
                    .entry(key)
                    .or_default()
                    .insert(topic.to_string(), part_map.clone());
                part_map
            }
        };
        let Some((offset, timestamp)) = part_map.get(&partition) else {
            return Err(format!(
                "failed to get offset for partition {partition} at time {t}: not present"
            ));
        };
        let (offset, timestamp) = (*offset, *timestamp);
        if timestamp == -1 {
            return Ok((offset, DateTime::<Utc>::UNIX_EPOCH, true));
        }
        if timestamp < -1 {
            panic!(
                "unexpected timestamp {timestamp} for partition {partition} at time {t}: timestamps below -1 should never be returned"
            );
        }
        let time = utc_from_millis(timestamp)
            .ok_or_else(|| format!("timestamp {timestamp} is outside the representable range"))?;
        Ok((offset, time, false))
    }
}

/// Computes an initial set of <offset, time> pairs for each partition.
pub struct OffsetScanner {
    pub stores: Vec<Arc<dyn OffsetStore>>,
    pub topic: String,
    pub end_time: DateTime<Utc>,
    pub probe_times: Vec<DateTime<Utc>>,
    pub record_time_delta: mimir_common::native_histogram::SingleHistogram,
}

pub fn new_offset_scanner(
    stores: Vec<Arc<dyn OffsetStore>>,
    topic: String,
    end_time: DateTime<Utc>,
    job_size: Duration,
    max_scan_age: Duration,
    record_time_delta: mimir_common::native_histogram::SingleHistogram,
) -> OffsetScanner {
    let min_scan_time = end_time - chrono_duration(max_scan_age);
    let probe_times = scan_probe_times(end_time, job_size, min_scan_time);
    OffsetScanner {
        stores,
        topic,
        end_time,
        probe_times,
        record_time_delta,
    }
}

fn chrono_duration(d: Duration) -> chrono::Duration {
    chrono::Duration::from_std(d).unwrap_or_else(|_| chrono::Duration::zero())
}

impl OffsetScanner {
    /// Probes every cluster of a partition. Nil slots stay empty in the result.
    pub async fn probe_initial_partition_offsets(
        &self,
        ctx: &ServiceContext,
        cluster_offsets: &[Option<PartitionOffsets>],
    ) -> Result<Vec<Vec<OffsetTime>>, String> {
        let mut per_cluster = vec![Vec::new(); cluster_offsets.len()];
        for (cluster_id, po) in cluster_offsets.iter().enumerate() {
            if let Some(po) = po {
                per_cluster[cluster_id] = self
                    .probe_single_cluster_offsets(ctx, cluster_id, po)
                    .await?;
            }
        }
        Ok(per_cluster)
    }

    /// Computes the offsets between the partition's resume and end offsets on one cluster.
    pub async fn probe_single_cluster_offsets(
        &self,
        ctx: &ServiceContext,
        cluster_id: usize,
        po: &PartitionOffsets,
    ) -> Result<Vec<OffsetTime>, String> {
        let store = self
            .stores
            .get(cluster_id)
            .ok_or_else(|| format!("no offset store for cluster {cluster_id}"))?;
        if po.resume >= po.end || po.start >= po.end {
            return Ok(vec![OffsetTime {
                offset: po.end,
                time: self.end_time,
            }]);
        }

        let mut reached_resume = false;
        let mut sentinels: Vec<OffsetTime> = Vec::new();
        for pb in &self.probe_times {
            let (mut offset, mut t, is_end_offset) = store
                .offset_after_time(ctx, &self.topic, po.partition, *pb)
                .await?;
            tracing::debug!(
                ts = %pb,
                topic = %self.topic,
                partition = po.partition,
                offset,
                is_end_offset,
                "found next boundary offset"
            );

            offset = offset.max(po.resume);
            if sentinels.last().map(|s| s.offset) != Some(offset) {
                if is_end_offset {
                    t = self.end_time;
                } else {
                    let delta = (t - *pb).num_milliseconds() as f64 / 1000.0;
                    self.record_time_delta.observe(delta);
                }
                sentinels.push(OffsetTime { offset, time: t });
            }
            if offset == po.resume {
                reached_resume = true;
                break;
            }
        }

        if !reached_resume {
            let last_offset = sentinels.last().map(|s| s.offset).unwrap_or(-1);
            tracing::warn!(
                partition = po.partition,
                last_offset,
                resume_offset = po.resume,
                "probe offsets: probe did not reach commit offset due to limited scan age"
            );
        }

        sentinels.sort_by_key(|s| s.offset);
        Ok(sentinels)
    }
}

/// Returns the times at which the scanner probes for offsets, in decreasing order.
pub fn scan_probe_times(
    end_time: DateTime<Utc>,
    job_size: Duration,
    min_scan_time: DateTime<Utc>,
) -> Vec<DateTime<Utc>> {
    let scan_step = chrono_duration(job_size / 4);
    let mut probe_times = Vec::new();
    let mut pb = end_time;
    while min_scan_time < pb {
        probe_times.push(pb);
        pb -= scan_step;
    }
    probe_times
}

pub fn new_scheduler_metrics_for_test() -> Arc<SchedulerMetrics> {
    Arc::new(crate::scheduler::metrics::new_scheduler_metrics(
        None, false, 1,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn finder() -> OffsetFinder {
        let client = KafkaClient::new(
            vec!["127.0.0.1:9".to_string()],
            "test",
            "",
            Duration::from_millis(50),
            Duration::from_millis(50),
        )
        .unwrap();
        OffsetFinder::new(Arc::new(client))
    }

    #[tokio::test]
    async fn cached_topic_offsets_serve_every_partition() {
        let finder = finder();
        let t = DateTime::<Utc>::from_timestamp_millis(10_000).unwrap();
        let mut partitions = HashMap::new();
        partitions.insert(0, (5, 9_000));
        partitions.insert(1, (7, -1));
        let mut by_topic = HashMap::new();
        by_topic.insert("ingest".to_string(), partitions);
        finder.set_offsets_for_test(t, by_topic);
        let ctx = ServiceContext::background();

        let (offset, time, is_end) = finder
            .offset_after_time(&ctx, "ingest", 0, t)
            .await
            .unwrap();
        assert_eq!((offset, is_end), (5, false));
        assert_eq!(time.timestamp_millis(), 9_000);

        let (offset, time, is_end) = finder
            .offset_after_time(&ctx, "ingest", 1, t)
            .await
            .unwrap();
        assert_eq!((offset, is_end), (7, true));
        assert_eq!(time, DateTime::<Utc>::UNIX_EPOCH);

        let err = finder
            .offset_after_time(&ctx, "ingest", 2, t)
            .await
            .unwrap_err();
        assert!(err.contains("not present"), "{err}");
    }
}

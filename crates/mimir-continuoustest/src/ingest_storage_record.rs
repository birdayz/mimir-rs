//! Ingest-storage record correctness test.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/ingest_storage_record.go

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use mimir_common::logging::{LogLevel, Logger};
use mimir_proto::cortexpb::{
    BucketSpan, Exemplar, Histogram, LabelPair, MetricMetadata, Sample, TimeSeries,
};
use mimir_storage::ingest::{
    self, FetchedRecord, RecordSerializer, RecordVersion, SerializedKafkaRecord,
};
use prometheus::Registry;

use crate::config::IngestStorageRecordTestConfig;
use crate::metrics::IngestStorageRecordTestMetrics;

const FETCH_MAX_BYTES: i32 = 10_000_000;

pub struct IngestStorageRecordTest {
    pub name: String,
    pub cfg: IngestStorageRecordTestConfig,
    pub metrics: IngestStorageRecordTestMetrics,
    pub logger: Arc<dyn Logger>,
    pub reg: Option<Registry>,
    pub client: Option<Arc<ingest::KafkaClient>>,
}

impl IngestStorageRecordTest {
    pub fn new(
        cfg: IngestStorageRecordTestConfig,
        logger: Arc<dyn Logger>,
        reg: Option<&Registry>,
    ) -> Self {
        let name = "ingest-storage-record".to_string();
        Self {
            name,
            cfg,
            metrics: IngestStorageRecordTestMetrics::new(reg),
            logger,
            reg: reg.cloned(),
            client: None,
        }
    }

    pub fn test_batch(&self, records: &[FetchedRecord]) -> Result<(), String> {
        self.test_batch_for_partition(records, &self.cfg.kafka.topic, 0)
    }

    pub fn test_batch_for_partition(
        &self,
        records: &[FetchedRecord],
        topic: &str,
        partition: i32,
    ) -> Result<(), String> {
        let mut report = BatchReport::default();
        for rec in records {
            if report.err.is_some() {
                break;
            }
            let tenant_id = String::from_utf8_lossy(&rec.key).into_owned();
            self.metrics
                .records_processed_total
                .with_label_values(&[tenant_id.as_str()])
                .inc();
            report = self.test_rec(rec, topic, partition, report);
            if let Some(err) = &report.err {
                self.logger.log(
                    LogLevel::Error,
                    &[
                        ("msg", "a record failed the test"),
                        ("user", tenant_id.as_str()),
                        ("err", err.as_str()),
                    ],
                );
            }
        }
        report.observe(&self.metrics);
        report.err.map(Err).unwrap_or(Ok(()))
    }

    pub fn test_rec(
        &self,
        rec: &FetchedRecord,
        topic: &str,
        partition: i32,
        report: BatchReport,
    ) -> BatchReport {
        let tenant_id = String::from_utf8_lossy(&rec.key).into_owned();
        let version =
            ingest::parse_record_version(rec.headers.iter().map(|(k, v)| (k.as_str(), v.as_ref())));
        if version > mimir_proto::symbols::LATEST_RECORD_VERSION as i32 {
            return report.error(format!(
                "received a record with an unsupported version: {version}, max supported version: {}",
                mimir_proto::symbols::LATEST_RECORD_VERSION as i32
            ));
        }
        let mut scratch = mimir_proto::zerocopy::WriteRequestScratch::new();
        let req = match ingest::deserialize_record_content(&rec.value, version, &mut scratch) {
            Ok(r) => r.to_owned_write_request(),
            Err(e) => {
                return report.error(format!("failed to unmarshal record from ingest topic: {e}"))
            }
        };

        let serializer = RecordSerializer::new(RecordVersion::V2);
        let (v2_records, _) = match serializer.to_records(
            topic,
            partition,
            &tenant_id,
            &req,
            self.cfg.kafka.producer_max_record_size_bytes.max(0) as usize,
        ) {
            Ok(v) => v,
            Err(e) => return report.error(format!("failed to serialize to v2: {e}")),
        };
        if v2_records.is_empty() {
            return report.error("no records returned after v2 conversion".to_string());
        }
        if v2_records.len() > 1 {
            return report.error(
                "a V1 record was split when converted to its smaller V2 counterpart. This is highly unusual"
                    .to_string(),
            );
        }
        let v2_rec = &v2_records[0];
        if rec.key.as_ref() != v2_rec.key.as_ref() {
            return report.error(format!(
                "key did not match, got: {}, expected: {}",
                String::from_utf8_lossy(&v2_rec.key),
                String::from_utf8_lossy(&rec.key)
            ));
        }
        let mut v2_scratch = mimir_proto::zerocopy::WriteRequestScratch::new();
        let v2_req = match ingest::deserialize_record_content(&v2_rec.value, 2, &mut v2_scratch) {
            Ok(r) => r.to_owned_write_request(),
            Err(e) => return report.error(format!("failed to unmarshal V2 record: {e}")),
        };

        if v2_req.skip_label_validation != req.skip_label_validation {
            return report.error(format!(
                "skipLabelValidation did not match, original: {}, v2: {}",
                req.skip_label_validation, v2_req.skip_label_validation
            ));
        }
        if v2_req.skip_label_count_validation != req.skip_label_count_validation {
            return report.error(format!(
                "skipLabelCountValidation did not match, original: {}, v2: {}",
                req.skip_label_count_validation, v2_req.skip_label_count_validation
            ));
        }
        if v2_req.source != req.source {
            return report.error(format!(
                "source did not match, original: {}, v2: {}",
                req.source, v2_req.source
            ));
        }
        if !v2_req.symbols_rw2.is_empty() {
            return report.error(
                "v2 record had a SymbolsRW2 unmarshalling field left populated".to_string(),
            );
        }
        if !v2_req.timeseries_rw2.is_empty() {
            return report.error(
                "v2 record had a TimeseriesRW2 unmarshalling field left populated".to_string(),
            );
        }

        if !req.metadata.is_empty() || !v2_req.metadata.is_empty() {
            self.metrics
                .metadata_processed_total
                .with_label_values(&[tenant_id.as_str()])
                .inc_by(req.metadata.len() as f64);
            let mut original = clean_metadata(&req.metadata);
            let mut v2 = clean_metadata(&v2_req.metadata);
            original.sort_by(|a, b| a.metric_family_name.cmp(&b.metric_family_name));
            v2.sort_by(|a, b| a.metric_family_name.cmp(&b.metric_family_name));
            if original != v2 {
                return report.error(format!(
                    "metadata did not match (adjusting for ordering, exact duplicates dropped). numTimeseries: {}, numMetadata: {},
originalMetadata: {:?},
v2Metadata: {:?}
 Diff: {:?}",
                    req.timeseries.len(),
                    req.metadata.len(),
                    req.metadata,
                    v2_req.metadata,
                    diff_metadata(&original, &v2)
                ));
            }
        }

        if !req.timeseries.is_empty() || !v2_req.timeseries.is_empty() {
            self.metrics
                .timeseries_processed_total
                .with_label_values(&[tenant_id.as_str()])
                .inc_by(req.timeseries.len() as f64);
            if req.metadata.is_empty() {
                if req.timeseries.len() != v2_req.timeseries.len() {
                    return report.error(format!(
                        "mismatched count of timeseries on a request with no metadata, orig: {}, v2: {}",
                        req.timeseries.len(),
                        v2_req.timeseries.len()
                    ));
                }
            } else if req.timeseries.len() > v2_req.timeseries.len() {
                return report.error(format!(
                    "too few timeseries returned on a request carrying metadata, orig: {}, v2: {}",
                    req.timeseries.len(),
                    v2_req.timeseries.len()
                ));
            }
            let extra = v2_req.timeseries.len().saturating_sub(req.timeseries.len());
            for (i, ts) in req.timeseries.iter().enumerate() {
                self.metrics
                    .samples_processed_total
                    .with_label_values(&[tenant_id.as_str()])
                    .inc_by(ts.samples.len() as f64);
                self.metrics
                    .exemplars_processed_total
                    .with_label_values(&[tenant_id.as_str()])
                    .inc_by(ts.exemplars.len() as f64);
                self.metrics
                    .histograms_processed_total
                    .with_label_values(&[tenant_id.as_str()])
                    .inc_by(ts.histograms.len() as f64);
                if !timeseries_equal(Some(ts), v2_req.timeseries.get(i)) {
                    return report.error(format!(
                        "timeseries do not match. Index: {i}, orig: {:?}, v2: {:?}",
                        ts,
                        v2_req.timeseries.get(i)
                    ));
                }
            }
            if extra > 0 {
                for extra_ts in &v2_req.timeseries[v2_req.timeseries.len() - extra..] {
                    if !extra_ts.samples.is_empty() {
                        return report.error(format!(
                            "extra timeseries (that did not match to an input timeseries) contained samples: {extra_ts:?}"
                        ));
                    }
                    if !extra_ts.exemplars.is_empty() {
                        return report.error(format!(
                            "extra timeseries (that did not match to an input timeseries) contained exemplars: {extra_ts:?}"
                        ));
                    }
                    if !extra_ts.histograms.is_empty() {
                        return report.error(format!(
                            "extra timeseries (that did not match to an input timeseries) contained histograms: {extra_ts:?}"
                        ));
                    }
                }
            }
        }

        report.track(&rec.value, &v2_rec.value)
    }

    async fn run_once(&self, now_ms: i64) -> Result<(), String> {
        if !self.cfg.enabled {
            return Ok(());
        }
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| "kafka client has not been initialized".to_string())?;
        let topic = self.cfg.kafka.topic.clone();
        let group = self.cfg.consumer_group.clone();

        let partitions = client
            .list_topic_partition_ids(&topic)
            .await
            .map_err(|e| e.to_string())?;
        let mut committed_offsets = HashMap::new();
        for &partition in &partitions {
            match client
                .fetch_committed_offset(&group, &topic, partition)
                .await
            {
                Ok(Some(offset)) => {
                    committed_offsets.insert(partition, offset);
                }
                Ok(None) => {}
                Err(err) => {
                    if !is_group_id_not_found(&err.to_string()) {
                        return Err(format!("fetch offsets error: {err}"));
                    }
                }
            }
        }
        let mut end_offsets = HashMap::new();
        for &partition in &partitions {
            let end = client
                .fetch_partition_last_produced_offset(&topic, partition)
                .await
                .map_err(|e| format!("fetch end offsets error: {e}"))?;
            end_offsets.insert(partition, end);
        }

        let mut start_partitions = Vec::new();
        let mut start_offsets: HashMap<i32, i64> = HashMap::new();
        let mut total_offset_diff = 0i64;
        for (&partition, &end_offset) in &end_offsets {
            let Some(&committed) = committed_offsets.get(&partition) else {
                continue;
            };
            let diff = end_offset - committed;
            if diff > self.cfg.max_jump_limit_per_partition {
                self.logger.log(
                    LogLevel::Debug,
                    &[
                        ("msg", "skipping partition because it jumped by an amount greater than the limit per run"),
                        ("partition", &partition.to_string()),
                        ("limit", &self.cfg.max_jump_limit_per_partition.to_string()),
                        ("actual", &diff.to_string()),
                    ],
                );
                continue;
            }
            total_offset_diff += diff;
            start_offsets.insert(partition, committed);
            start_partitions.push(partition);
        }

        let mut records_remaining = (total_offset_diff / 100) * self.cfg.records_processed_percent;
        if records_remaining > self.cfg.max_records_per_run {
            self.logger.log(
                LogLevel::Info,
                &[
                    (
                        "msg",
                        "the expected number of records is larger than the limit",
                    ),
                    ("expectedRecordsToProcess", &records_remaining.to_string()),
                    ("limit", &self.cfg.max_records_per_run.to_string()),
                ],
            );
            records_remaining = self.cfg.max_records_per_run;
        }

        let mut records_processed = 0i64;
        let mut num_fetches = 0i64;
        let mut fetch_offsets = start_offsets;
        while records_remaining > 0 {
            let mut fetched_any = false;
            for &partition in &start_partitions {
                let offset = *fetch_offsets.get(&partition).unwrap_or(&0);
                let fetch = match client
                    .fetch(
                        &topic,
                        partition,
                        offset,
                        self.cfg.kafka.fetch_max_wait.as_std().unwrap_or_default(),
                        1,
                        FETCH_MAX_BYTES,
                    )
                    .await
                {
                    Ok(f) => f,
                    Err(err) => {
                        self.logger.log(
                            LogLevel::Error,
                            &[("msg", "fetch errors"), ("err", &err.to_string())],
                        );
                        return Err(err.to_string());
                    }
                };
                if !fetch.records.is_empty() {
                    fetched_any = true;
                    num_fetches += 1;
                    records_remaining -= fetch.records.len() as i64;
                    records_processed += fetch.records.len() as i64;
                    if let Err(err) =
                        self.test_batch_for_partition(&fetch.records, &topic, partition)
                    {
                        self.logger.log(
                            LogLevel::Error,
                            &[("msg", "test failed"), ("reason", err.as_str())],
                        );
                    }
                }
                fetch_offsets.insert(partition, fetch.next_fetch_offset);
            }
            if !fetched_any {
                break;
            }
        }
        self.logger.log(
            LogLevel::Info,
            &[
                (
                    "msg",
                    "fetches for run complete, waiting for workers to finish processing",
                ),
                ("count", &num_fetches.to_string()),
            ],
        );
        let time_taken = (crate::time::now_millis() - now_ms) as f64 / 1000.0;
        self.logger.log(
            LogLevel::Info,
            &[
                ("msg", "run complete"),
                ("size", &records_processed.to_string()),
                ("totalOffsetsIncrease", &total_offset_diff.to_string()),
                ("time", &format!("{time_taken:.3}")),
            ],
        );

        for (&partition, &offset) in &end_offsets {
            if let Err(err) = client
                .commit_offset(&group, &topic, partition, offset)
                .await
            {
                self.logger.log(
                    LogLevel::Error,
                    &[
                        ("msg", "failed to commit offsets"),
                        ("err", &err.to_string()),
                    ],
                );
                return Err(err.to_string());
            }
        }
        Ok(())
    }
}

#[async_trait]
impl crate::manager::Test for IngestStorageRecordTest {
    fn name(&self) -> String {
        self.name.clone()
    }

    async fn init(&mut self, _now_ms: i64) -> Result<(), String> {
        if !self.cfg.enabled {
            return Ok(());
        }
        self.logger
            .log(LogLevel::Info, &[("msg", "starting kafka client")]);
        let metrics = ingest::new_kafka_reader_client_metrics(
            ingest::READER_METRICS_PREFIX,
            "record-continuous-test",
            self.reg.as_ref(),
        );
        let client = ingest::KafkaClient::from_config(&self.cfg.kafka)
            .map_err(|e| format!("creating kafka reader: {e}"))?
            .with_extended_metrics(Some(metrics));
        self.client = Some(Arc::new(client));
        Ok(())
    }

    async fn run(&mut self, now_ms: i64) -> Result<(), String> {
        self.run_once(now_ms).await
    }
}

#[derive(Debug, Clone, Default)]
pub struct BatchReport {
    pub err: Option<String>,
    pub avg_compression_ratio: f64,
    pub throughput_bytes: i64,
    pub records_seen: i64,
    pub records_size_mismatched: i64,
}

impl BatchReport {
    pub fn error(mut self, err: String) -> Self {
        self.err = Some(err);
        self
    }

    pub fn track(mut self, v1buf: &[u8], v2buf: &[u8]) -> Self {
        let ratio = v1buf.len() as f64 / v2buf.len() as f64;
        self.avg_compression_ratio = ((self.avg_compression_ratio * self.records_seen as f64)
            + ratio)
            / (self.records_seen + 1) as f64;
        self.records_seen += 1;
        self.throughput_bytes += v2buf.len() as i64;
        if v2buf.len() > v1buf.len() {
            self.records_size_mismatched += 1;
        }
        self
    }

    pub fn observe(&self, metrics: &IngestStorageRecordTestMetrics) {
        metrics.batches_processed_total.inc();
        metrics
            .records_with_growth
            .inc_by(self.records_size_mismatched as f64);
        if self.err.is_some() {
            metrics.batches_failed_total.inc();
        } else {
            metrics
                .avg_compression_ratio
                .set(self.avg_compression_ratio);
            metrics
                .throughput_bytes
                .inc_by(self.throughput_bytes as f64);
        }
    }
}

pub fn drop_exact_duplicates(metadata: &[MetricMetadata]) -> Vec<MetricMetadata> {
    let mut metadata_by_metric: HashMap<String, Vec<MetricMetadata>> = HashMap::new();
    let mut result = Vec::new();
    'outer: for meta in metadata {
        if let Some(seen) = metadata_by_metric.get(&meta.metric_family_name) {
            for seen_meta in seen {
                if seen_meta.metric_family_name == meta.metric_family_name
                    && seen_meta.help == meta.help
                    && seen_meta.r#type == meta.r#type
                    && seen_meta.unit == meta.unit
                {
                    continue 'outer;
                }
            }
        }
        metadata_by_metric
            .entry(meta.metric_family_name.clone())
            .or_default()
            .push(meta.clone());
        result.push(meta.clone());
    }
    result
}

pub fn drop_meaningless_metadata(metadata: &[MetricMetadata]) -> Vec<MetricMetadata> {
    metadata
        .iter()
        .filter(|m| !m.unit.is_empty() || !m.help.is_empty() || m.r#type != 0)
        .cloned()
        .collect()
}

fn clean_metadata(metadata: &[MetricMetadata]) -> Vec<MetricMetadata> {
    drop_exact_duplicates(&drop_meaningless_metadata(metadata))
}

fn diff_metadata(a: &[MetricMetadata], b: &[MetricMetadata]) -> String {
    let mut out = String::new();
    for (i, (x, y)) in a.iter().zip(b.iter()).enumerate() {
        if x != y {
            out.push_str(&format!(
                "index {i}: {x:?} != {y:?}
"
            ));
        }
    }
    if a.len() != b.len() {
        out.push_str(&format!(
            "length {} != {}
",
            a.len(),
            b.len()
        ));
    }
    out
}

fn float_equals_equate_nan(a: f64, b: f64) -> bool {
    (a.is_nan() && b.is_nan()) || a == b
}

pub fn timeseries_equal(this: Option<&TimeSeries>, that: Option<&TimeSeries>) -> bool {
    match (this, that) {
        (None, None) => true,
        (Some(_), None) => false,
        (None, Some(_)) => false,
        (Some(a), Some(b)) => {
            if a.created_timestamp != b.created_timestamp {
                return false;
            }
            if a.labels.len() != b.labels.len() {
                return false;
            }
            for (x, y) in a.labels.iter().zip(b.labels.iter()) {
                if !label_pair_equal(x, y) {
                    return false;
                }
            }
            if a.samples.len() != b.samples.len() {
                return false;
            }
            for (x, y) in a.samples.iter().zip(b.samples.iter()) {
                if !sample_equal(Some(x), Some(y)) {
                    return false;
                }
            }
            if a.exemplars.len() != b.exemplars.len() {
                return false;
            }
            for (x, y) in a.exemplars.iter().zip(b.exemplars.iter()) {
                if !exemplar_equal(Some(x), Some(y)) {
                    return false;
                }
            }
            if a.histograms.len() != b.histograms.len() {
                return false;
            }
            for (x, y) in a.histograms.iter().zip(b.histograms.iter()) {
                if !histogram_equal(Some(x), Some(y)) {
                    return false;
                }
            }
            true
        }
    }
}

fn label_pair_equal(a: &LabelPair, b: &LabelPair) -> bool {
    a.name == b.name && a.value == b.value
}

pub fn sample_equal(this: Option<&Sample>, that: Option<&Sample>) -> bool {
    match (this, that) {
        (None, None) => true,
        (Some(_), None) => false,
        (None, Some(_)) => false,
        (Some(a), Some(b)) => {
            a.timestamp_ms == b.timestamp_ms && float_equals_equate_nan(a.value, b.value)
        }
    }
}

pub fn exemplar_equal(this: Option<&Exemplar>, that: Option<&Exemplar>) -> bool {
    match (this, that) {
        (None, None) => true,
        (Some(_), None) => false,
        (None, Some(_)) => false,
        (Some(a), Some(b)) => {
            if a.labels.len() != b.labels.len() {
                return false;
            }
            for (x, y) in a.labels.iter().zip(b.labels.iter()) {
                if !label_pair_equal(x, y) {
                    return false;
                }
            }
            float_equals_equate_nan(a.value, b.value) && a.timestamp_ms == b.timestamp_ms
        }
    }
}

fn bucket_span_equal(a: &BucketSpan, b: &BucketSpan) -> bool {
    a.offset == b.offset && a.length == b.length
}

pub fn histogram_equal(this: Option<&Histogram>, that: Option<&Histogram>) -> bool {
    match (this, that) {
        (None, None) => true,
        (Some(_), None) => false,
        (None, Some(_)) => false,
        (Some(a), Some(b)) => {
            let count_eq = match (&a.count, &b.count) {
                (None, None) => true,
                (None, Some(_)) | (Some(_), None) => false,
                (Some(x), Some(y)) => x == y,
            };
            let zero_count_eq = match (&a.zero_count, &b.zero_count) {
                (None, None) => true,
                (None, Some(_)) | (Some(_), None) => false,
                (Some(x), Some(y)) => x == y,
            };
            count_eq
                && float_equals_equate_nan(a.sum, b.sum)
                && a.schema == b.schema
                && float_equals_equate_nan(a.zero_threshold, b.zero_threshold)
                && zero_count_eq
                && spans_equal(&a.negative_spans, &b.negative_spans)
                && a.negative_deltas == b.negative_deltas
                && float_slices_equal(&a.negative_counts, &b.negative_counts)
                && spans_equal(&a.positive_spans, &b.positive_spans)
                && a.positive_deltas == b.positive_deltas
                && float_slices_equal(&a.positive_counts, &b.positive_counts)
                && a.reset_hint == b.reset_hint
                && a.timestamp == b.timestamp
                && float_slices_equal(&a.custom_values, &b.custom_values)
        }
    }
}

fn spans_equal(a: &[BucketSpan], b: &[BucketSpan]) -> bool {
    a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| bucket_span_equal(x, y))
}

fn float_slices_equal(a: &[f64], b: &[f64]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b.iter())
            .all(|(x, y)| float_equals_equate_nan(*x, *y))
}

#[allow(dead_code)]
fn _serialize_marker(rec: &SerializedKafkaRecord) -> Bytes {
    rec.value.clone()
}

fn is_group_id_not_found(msg: &str) -> bool {
    msg.contains("Group ID not found")
        || msg.contains("GROUP_ID_NOT_FOUND")
        || msg.contains("group id not found")
        || msg.contains("GroupIdNotFound")
}

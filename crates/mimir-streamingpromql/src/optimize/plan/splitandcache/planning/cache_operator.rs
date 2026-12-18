//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/cache_operator.go.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_proto::querierpb;
use mimir_proto::statspb::SafeStats;
use mimir_proto::streamingpromqlpb::splitandcache as pb;
use mimir_tsdb::labels::Labels;
use prost::Message;

use super::merge_series_metadata::{
    merge_series_metadata_from_multiple_sources, SeriesMetadataSource, SourceSeriesIndices,
};
use super::metrics::ResultsCacheMetrics;
use crate::caching::{
    static_prefix_generator, versioning_and_item_type_prefix_generator, CacheKeyGenerator,
};
use crate::materialize::{materialize_instant, MaterializeContext};
use crate::operators::operator_buffer::InstantVectorOperatorBuffer;
use crate::optimize::plan::rangevectorsplitting::cache::CacheBackend;
use crate::optimize::plan::splitandcache::cache::{decode_series_data, encode_series_data};
use crate::planning::{
    Node, QueryContext, QueryParameters, QueryPlan, QueryPlanEncodingOptions, ResultsCacheStats,
    QUERY_PLAN_VERSION_ZERO,
};
use crate::types::annotations::{Annotation, AnnotationKind};
use crate::types::pool::{
    get_fpoint_slice, get_hpoint_slice, get_series_metadata_slice, put_fpoint_slice,
    put_hpoint_slice, put_series_metadata_slice, LabelsMemoryAccounting, F_POINT_SIZE,
    H_POINT_SIZE, SERIES_METADATA_SIZE,
};
use crate::types::{
    Annotations, Error, FPoint, HPoint, InstantVectorOperator, InstantVectorSeriesData, Matcher,
    Operator, OperatorEvaluationStats, PrepareParams, QueryTimeRange, SeriesMetadata,
    SeriesOperator, EOS,
};

pub const CACHE_VERSION: u64 = 1;
pub const WRITE_CACHE_BEFORE_FINISHED_READING_ERROR: &str =
    "CacheOperator.writeCacheEntry() called (via Finalize()) before FinishedReading(), this should never happen";

/// Seconds between January 1, year 1 and the Unix epoch, Go's `unixToInternal`.
const UNIX_TO_INTERNAL_SECONDS: i128 = 62_135_596_800;

pub type TimeNow = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// Go `caching.PrefixGenerator`.
pub type CachePrefixGenerator =
    Arc<dyn Fn(Option<&QueryContext>) -> Result<String, String> + Send + Sync>;

/// Go `splitandcache.LimitsProvider`.
pub trait LimitsProvider: Send + Sync {
    fn get_min_results_cache_ttl(&self, ctx: Option<&QueryContext>) -> Result<Duration, String>;
    fn get_min_out_of_order_results_cache_ttl(
        &self,
        ctx: Option<&QueryContext>,
    ) -> Result<Duration, String>;
    fn get_max_cache_freshness(&self, ctx: Option<&QueryContext>) -> Result<Duration, String>;
    fn get_max_out_of_order_time_window(
        &self,
        ctx: Option<&QueryContext>,
    ) -> Result<Duration, String>;
    fn allow_caching_unaligned_queries(&self, ctx: Option<&QueryContext>) -> Result<bool, String>;
}

fn unix_nanos(t: SystemTime) -> i128 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i128,
        Err(err) => -(err.duration().as_nanos() as i128),
    }
}

/// Go `timestamp.FromTime`.
fn from_time_ms(unix_ns: i128) -> i64 {
    unix_ns.div_euclid(1_000_000) as i64
}

/// Go `timestamp.FromTime(timestamp.Time(t).Truncate(d))`: Go truncates relative to January 1,
/// year 1, not the Unix epoch.
pub fn go_truncate_ms(t_ms: i64, d: Duration) -> i64 {
    let d_ns = d.as_nanos() as i128;
    if d_ns <= 0 {
        return t_ms;
    }
    let t_ns = t_ms as i128 * 1_000_000;
    let remainder = (t_ns + UNIX_TO_INTERNAL_SECONDS * 1_000_000_000).rem_euclid(d_ns);
    from_time_ms(t_ns - remainder)
}

/// Go `calculateLastStepAlignedPoint`.
pub fn calculate_last_step_aligned_point(start: i64, end: i64, step: i64) -> i64 {
    end - ((end - start) % step)
}

pub(crate) fn append_fpoints(
    dest: &mut Vec<FPoint>,
    items: &[FPoint],
    tracker: &MemoryConsumptionTracker,
) -> Result<(), Error> {
    if dest.capacity() > 0 && dest.len() + items.len() <= dest.capacity() {
        dest.extend_from_slice(items);
        return Ok(());
    }
    let mut grown = get_fpoint_slice(dest.len() + items.len(), tracker)?;
    grown.extend_from_slice(dest);
    grown.extend_from_slice(items);
    put_fpoint_slice(dest, tracker);
    *dest = grown;
    Ok(())
}

/// Moves the points out of `items`, leaving it empty.
pub(crate) fn append_hpoints(
    dest: &mut Vec<HPoint>,
    items: &mut Vec<HPoint>,
    tracker: &MemoryConsumptionTracker,
) -> Result<(), Error> {
    if dest.capacity() > 0 && dest.len() + items.len() <= dest.capacity() {
        dest.append(items);
        return Ok(());
    }
    let mut grown = get_hpoint_slice(dest.len() + items.len(), tracker)?;
    grown.append(dest);
    grown.append(items);
    put_hpoint_slice(dest, tracker);
    *dest = grown;
    Ok(())
}

/// Go `querierpb.EncodeAnnotations`.
pub(crate) fn encode_annotations(
    annotations: &Annotations,
    original_expression: &str,
) -> querierpb::Annotations {
    if annotations.is_empty() {
        return querierpb::Annotations::default();
    }
    let (warnings, infos) = annotations.as_strings(original_expression, 0, 0);
    querierpb::Annotations { warnings, infos }
}

/// Go `querierpb.Annotations.Decode`.
pub(crate) fn decode_annotations(annotations: &querierpb::Annotations) -> Annotations {
    let mut decoded = Annotations::new();
    for info in &annotations.infos {
        decoded.add(Annotation::rendered(AnnotationKind::Info, info.clone()));
    }
    for warning in &annotations.warnings {
        decoded.add(Annotation::rendered(
            AnnotationKind::Warning,
            warning.clone(),
        ));
    }
    decoded
}

pub(crate) fn encode_series_metadata(series: &SeriesMetadata) -> querierpb::SeriesMetadata {
    querierpb::SeriesMetadata {
        labels: series
            .labels
            .iter()
            .map(|(name, value)| mimir_proto::compat::LabelAdapter {
                name: name.to_string(),
                value: value.to_string(),
            })
            .collect(),
        drop_name: series.drop_name,
    }
}

pub(crate) fn decode_series_metadata(series: &querierpb::SeriesMetadata) -> SeriesMetadata {
    SeriesMetadata {
        labels: Labels::from_pairs(
            series
                .labels
                .iter()
                .map(|label| (label.name.as_str(), label.value.as_str())),
        ),
        drop_name: series.drop_name,
    }
}

fn estimate_labels_size(series: &[querierpb::SeriesMetadata]) -> u64 {
    series
        .iter()
        .flat_map(|s| s.labels.iter())
        .map(|label| (label.name.len() + label.value.len()) as u64)
        .sum()
}

fn data_points(data: &[querierpb::InstantVectorSeriesData]) -> (u64, u64) {
    data.iter().fold((0, 0), |(f, h), d| {
        (f + d.floats.len() as u64, h + d.histograms.len() as u64)
    })
}

/// Go `CachedExtent.addToMemoryConsumptionEstimate`.
fn add_to_memory_consumption_estimate(
    extent: &pb::CachedExtent,
    tracker: &MemoryConsumptionTracker,
) -> Result<(), Error> {
    tracker.increase_memory_consumption_by_source(
        extent.series_metadata.len() as u64 * SERIES_METADATA_SIZE,
        MemoryConsumptionSource::SeriesMetadataSlices,
    )?;
    tracker.increase_memory_consumption_by_source(
        estimate_labels_size(&extent.series_metadata),
        MemoryConsumptionSource::Labels,
    )?;
    let (floats, histograms) = data_points(&extent.data);
    tracker.increase_memory_consumption_by_source(
        floats * F_POINT_SIZE,
        MemoryConsumptionSource::FPointSlices,
    )?;
    tracker.increase_memory_consumption_by_source(
        histograms * H_POINT_SIZE,
        MemoryConsumptionSource::HPointSlices,
    )?;
    Ok(())
}

/// Go `CachedExtent.closeSeriesMetadata`.
fn close_series_metadata(extent: &mut pb::CachedExtent, tracker: &MemoryConsumptionTracker) {
    tracker.decrease_memory_consumption_by_source(
        extent.series_metadata.len() as u64 * SERIES_METADATA_SIZE,
        MemoryConsumptionSource::SeriesMetadataSlices,
    );
    tracker.decrease_memory_consumption_by_source(
        estimate_labels_size(&extent.series_metadata),
        MemoryConsumptionSource::Labels,
    );
    extent.series_metadata = Vec::new();
}

/// Go `CachedExtent.closeRemainingData`.
fn close_remaining_data(extent: &mut pb::CachedExtent, tracker: &MemoryConsumptionTracker) {
    let (floats, histograms) = data_points(&extent.data);
    tracker.decrease_memory_consumption_by_source(
        floats * F_POINT_SIZE,
        MemoryConsumptionSource::FPointSlices,
    );
    tracker.decrease_memory_consumption_by_source(
        histograms * H_POINT_SIZE,
        MemoryConsumptionSource::HPointSlices,
    );
    extent.data = Vec::new();
}

fn close_extent(extent: &mut pb::CachedExtent, tracker: &MemoryConsumptionTracker) {
    close_series_metadata(extent, tracker);
    close_remaining_data(extent, tracker);
}

/// Go `extentSizeEstimator`.
#[derive(Default)]
struct ExtentSizeEstimator {
    estimated_size_bytes: u64,
}

impl ExtentSizeEstimator {
    fn accumulate_series_metadata(&mut self, series: &[SeriesMetadata]) {
        self.estimated_size_bytes += series.len() as u64 * SERIES_METADATA_SIZE;
        for s in series {
            self.estimated_size_bytes += s.labels.byte_size();
        }
    }

    fn accumulate_series_data(&mut self, data: &InstantVectorSeriesData) {
        self.estimated_size_bytes += data.floats.len() as u64 * F_POINT_SIZE;
        self.estimated_size_bytes += data.histograms.len() as u64 * H_POINT_SIZE;
    }
}

/// Go `cachedExtentReader`.
struct CachedExtentReader {
    extent: pb::CachedExtent,
    size_estimator: ExtentSizeEstimator,
}

/// Go `evaluatedExtent`.
struct EvaluatedExtent {
    inner: Option<Box<dyn InstantVectorOperator>>,
    buffer: Option<InstantVectorOperatorBuffer>,
    start_t: i64,
    end_t: i64,
    evaluation_time_ms: i64,
    size_estimator: ExtentSizeEstimator,
}

impl EvaluatedExtent {
    fn operator(&mut self) -> Option<&mut dyn InstantVectorOperator> {
        if let Some(buffer) = self.buffer.as_mut() {
            return Some(buffer.source_mut());
        }
        match self.inner.as_mut() {
            Some(inner) => Some(inner.as_mut()),
            None => None,
        }
    }
}

/// Go `extent`.
enum Extent {
    Cached(CachedExtentReader),
    Evaluated(EvaluatedExtent),
}

struct ExtentSource<'a> {
    extent: &'a mut Extent,
}

impl SeriesMetadataSource for ExtentSource<'_> {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.extent.series_metadata(matchers, tracker)
    }
}

impl Extent {
    fn start_t(&self) -> i64 {
        match self {
            Self::Cached(reader) => reader.extent.start_t,
            Self::Evaluated(extent) => extent.start_t,
        }
    }

    fn end_t(&self) -> i64 {
        match self {
            Self::Cached(reader) => reader.extent.end_t,
            Self::Evaluated(extent) => extent.end_t,
        }
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        match self {
            Self::Cached(_) => Ok(()),
            Self::Evaluated(extent) => match extent.operator() {
                Some(operator) => operator.prepare(params, Arc::clone(tracker)),
                None => Ok(()),
            },
        }
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        match self {
            Self::Cached(_) => Ok(()),
            Self::Evaluated(extent) => match extent.operator() {
                Some(operator) => operator.after_prepare(),
                None => Ok(()),
            },
        }
    }

    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        match self {
            Self::Cached(reader) => {
                let mut series =
                    get_series_metadata_slice(reader.extent.series_metadata.len(), tracker)?;
                for entry in &reader.extent.series_metadata {
                    let decoded = decode_series_metadata(entry);
                    tracker.increase_memory_consumption_for_labels_compat(&decoded.labels)?;
                    series.push(decoded);
                }
                close_series_metadata(&mut reader.extent, tracker);
                reader.size_estimator.accumulate_series_metadata(&series);
                Ok(series)
            }
            Self::Evaluated(extent) => {
                let Some(mut inner) = extent.inner.take() else {
                    return Err(Error::Message(
                        "evaluated extent series metadata read twice".into(),
                    ));
                };
                let series = inner.series_metadata(matchers, Arc::clone(tracker))?;
                extent.size_estimator.accumulate_series_metadata(&series);
                extent.buffer = Some(InstantVectorOperatorBuffer::new(
                    inner,
                    None,
                    series.len().saturating_sub(1),
                    Arc::clone(tracker),
                ));
                Ok(series)
            }
        }
    }

    fn get_series(
        &mut self,
        series_idx: usize,
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<InstantVectorSeriesData, Error> {
        match self {
            Self::Cached(reader) => {
                if series_idx >= reader.extent.data.len() {
                    return Err(EOS);
                }
                let cached = std::mem::take(&mut reader.extent.data[series_idx]);
                tracker.decrease_memory_consumption_by_source(
                    cached.floats.len() as u64 * F_POINT_SIZE,
                    MemoryConsumptionSource::FPointSlices,
                );
                tracker.decrease_memory_consumption_by_source(
                    cached.histograms.len() as u64 * H_POINT_SIZE,
                    MemoryConsumptionSource::HPointSlices,
                );
                let decoded = decode_series_data(&cached);
                let mut data = InstantVectorSeriesData::default();
                if !decoded.floats.is_empty() {
                    data.floats = get_fpoint_slice(decoded.floats.len(), tracker)?;
                    data.floats.extend(decoded.floats);
                }
                if !decoded.histograms.is_empty() {
                    data.histograms = get_hpoint_slice(decoded.histograms.len(), tracker)?;
                    data.histograms.extend(decoded.histograms);
                }
                reader.size_estimator.accumulate_series_data(&data);
                Ok(data)
            }
            Self::Evaluated(extent) => {
                let Some(buffer) = extent.buffer.as_mut() else {
                    return Err(Error::Message(
                        "evaluated extent series read before series metadata".into(),
                    ));
                };
                let data = buffer.get_series(&[series_idx])?.remove(0);
                extent.size_estimator.accumulate_series_data(&data);
                Ok(data)
            }
        }
    }

    fn finished_reading(&mut self, tracker: &MemoryConsumptionTracker) -> Result<(), Error> {
        match self {
            Self::Cached(reader) => {
                close_series_metadata(&mut reader.extent, tracker);
                close_remaining_data(&mut reader.extent, tracker);
                Ok(())
            }
            Self::Evaluated(extent) => {
                if let Some(buffer) = extent.buffer.as_mut() {
                    buffer.finished_reading();
                }
                match extent.operator() {
                    Some(operator) => operator.finished_reading(),
                    None => Ok(()),
                }
            }
        }
    }

    fn finalize(
        &mut self,
        tracker: &Arc<MemoryConsumptionTracker>,
        query_stats: &SafeStats,
    ) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        match self {
            Self::Cached(reader) => {
                let stats = OperatorEvaluationStats::decode(
                    &reader.extent.stats,
                    tracker,
                    query_stats.clone(),
                )?;
                Ok((stats, decode_annotations(&reader.extent.annotations)))
            }
            Self::Evaluated(extent) => match extent.operator() {
                Some(operator) => operator.finalize(),
                None => Err(Error::Message("evaluated extent has no operator".into())),
            },
        }
    }

    fn evaluation_timestamp(&self) -> i64 {
        match self {
            Self::Cached(reader) => reader.extent.oldest_evaluation_time,
            Self::Evaluated(extent) => extent.evaluation_time_ms,
        }
    }

    fn estimated_size(&self) -> (u64, bool) {
        match self {
            Self::Cached(reader) => (reader.size_estimator.estimated_size_bytes, true),
            Self::Evaluated(extent) => (extent.size_estimator.estimated_size_bytes, false),
        }
    }

    fn close(&mut self, tracker: &MemoryConsumptionTracker) {
        match self {
            Self::Cached(reader) => close_extent(&mut reader.extent, tracker),
            Self::Evaluated(extent) => {
                if let Some(operator) = extent.operator() {
                    operator.close();
                }
            }
        }
    }
}

/// Go `extents`.
#[derive(Default)]
struct Extents {
    cacheable_extents_before_desired_time_range: Vec<pb::CachedExtent>,
    cacheable_extents_after_desired_time_range: Vec<pb::CachedExtent>,
    should_write_cache_entry: bool,
    in_desired_time_range: Vec<Extent>,
    cacheable_range_start_t: i64,
    cacheable_range_end_t: i64,
}

impl Extents {
    fn append_extent_in_desired_time_range(
        &mut self,
        extent: Extent,
        start_t: i64,
        end_t: i64,
        max_freshness_threshold: i64,
        is_cached_extent: bool,
    ) {
        if self.in_desired_time_range.is_empty() {
            self.cacheable_range_start_t = start_t;
        }
        if is_cached_extent && end_t > self.cacheable_range_end_t {
            self.cacheable_range_end_t = end_t.min(max_freshness_threshold);
        }
        self.in_desired_time_range.push(extent);
    }
}

/// Go `CacheOperator`.
pub struct CacheOperator {
    backend: Arc<dyn CacheBackend>,
    prefix_generator: CachePrefixGenerator,
    materialize_ctx: MaterializeContext,
    inner: Box<dyn Node>,
    desired_time_range: QueryTimeRange,
    tracker: Arc<MemoryConsumptionTracker>,
    expression_position: PositionRange,
    query_parameters: QueryParameters,
    limits: Arc<dyn LimitsProvider>,
    cache_entry_interval: Duration,
    metrics: Arc<ResultsCacheMetrics>,
    cache_unconsumed_results: bool,
    min_cache_extent: Duration,
    query_stats: SafeStats,

    evaluation_time_ns: i128,
    ttl_for_non_ooo_extent: Duration,
    ttl_for_ooo_extent: Duration,
    ooo_window: Duration,

    key: Vec<u8>,
    hashed_key: String,
    extents: Extents,
    prepared: bool,

    output_series: Vec<SourceSeriesIndices>,
    next_output_series_idx: usize,

    series_metadata: Vec<SeriesMetadata>,
    data: Vec<InstantVectorSeriesData>,

    have_read_series_metadata: bool,
    finished_reading: bool,

    time_now: TimeNow,
    newest_evaluation_trace_id: String,
}

impl CacheOperator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        backend: Arc<dyn CacheBackend>,
        prefix_generator: CachePrefixGenerator,
        materialize_ctx: MaterializeContext,
        inner: Box<dyn Node>,
        desired_time_range: QueryTimeRange,
        expression_position: PositionRange,
        limits: Arc<dyn LimitsProvider>,
        cache_entry_interval: Duration,
        min_cache_extent: Duration,
        metrics: Arc<ResultsCacheMetrics>,
        cache_unconsumed_results: bool,
        time_now: TimeNow,
    ) -> Self {
        let tracker = Arc::clone(&materialize_ctx.memory_tracker);
        let query_parameters = materialize_ctx.query_params.clone();
        let query_stats = materialize_ctx
            .query_context
            .as_ref()
            .and_then(|ctx| ctx.query_stats())
            .unwrap_or_default();
        Self {
            backend,
            prefix_generator,
            materialize_ctx,
            inner,
            desired_time_range,
            tracker,
            expression_position,
            query_parameters,
            limits,
            cache_entry_interval,
            metrics,
            cache_unconsumed_results,
            min_cache_extent,
            query_stats,
            evaluation_time_ns: 0,
            ttl_for_non_ooo_extent: Duration::ZERO,
            ttl_for_ooo_extent: Duration::ZERO,
            ooo_window: Duration::ZERO,
            key: Vec::new(),
            hashed_key: String::new(),
            extents: Extents::default(),
            prepared: false,
            output_series: Vec::new(),
            next_output_series_idx: 0,
            series_metadata: Vec::new(),
            data: Vec::new(),
            have_read_series_metadata: false,
            finished_reading: false,
            time_now,
            newest_evaluation_trace_id: String::new(),
        }
    }

    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub fn hashed_key(&self) -> &str {
        &self.hashed_key
    }

    fn ctx(&self) -> Option<&QueryContext> {
        self.materialize_ctx.query_context.as_ref()
    }

    /// Go `CacheOperator.computeCacheKey`.
    fn compute_cache_key(&self) -> Result<(Vec<u8>, String), Error> {
        let interval_ms = self.desired_time_range.interval_milliseconds;
        let cache_entry_start_t =
            go_truncate_ms(self.desired_time_range.start_t, self.cache_entry_interval);
        let offset_from_step_grid =
            (self.desired_time_range.start_t - cache_entry_start_t) % interval_ms;
        let encoded_query_plan = self.encode_node_for_cache_key()?;

        let mut key = Vec::with_capacity(encoded_query_plan.len() + 64);
        key.extend_from_slice(cache_entry_start_t.to_string().as_bytes());
        key.push(b':');
        key.extend_from_slice(interval_ms.to_string().as_bytes());
        key.push(b':');
        key.extend_from_slice(offset_from_step_grid.to_string().as_bytes());
        key.push(b':');
        key.extend_from_slice(&encoded_query_plan);

        let prefix = (self.prefix_generator)(self.ctx())
            .map_err(|err| Error::Message(format!("generating cache key prefix: {err}")))?;
        let generator = CacheKeyGenerator::new(
            Some(versioning_and_item_type_prefix_generator(
                "MQEQR",
                CACHE_VERSION,
            )),
            Some(static_prefix_generator(prefix)),
            false,
        );
        generator
            .compute_cache_key(None, &key)
            .map_err(|err| Error::Message(format!("generating cache key prefix: {err}")))
    }

    /// Go `CacheOperator.encodeNodeForCacheKey`.
    fn encode_node_for_cache_key(&self) -> Result<Vec<u8>, Error> {
        let mut parameters = self.query_parameters.clone();
        parameters.time_range = QueryTimeRange::default();
        let plan = QueryPlan {
            root: Some(self.inner.clone_box()),
            parameters: Some(parameters),
            version: QUERY_PLAN_VERSION_ZERO,
        };
        let (encoded, _) = plan
            .to_encoded_plan(
                QueryPlanEncodingOptions {
                    include_descriptions: false,
                    include_details: true,
                    include_node_id: false,
                },
                &[],
            )
            .map_err(|err| Error::Message(format!("encoding plan for cache key: {err}")))?;
        Ok(encoded.encode_to_vec())
    }

    fn populate_cache_key(&mut self) -> Result<(), Error> {
        let (key, hashed) = self.compute_cache_key()?;
        self.key = key;
        self.hashed_key = hashed;
        Ok(())
    }

    /// Go `CacheOperator.prepareFrom`.
    fn prepare_from(
        &mut self,
        cache_hit: Option<Vec<u8>>,
        params: &PrepareParams,
    ) -> Result<(), Error> {
        self.prepared = true;
        let existing_extents = self.decode_and_filter_cache_entry(cache_hit)?;
        self.extents = self.calculate_extents(existing_extents)?;
        let tracker = Arc::clone(&self.tracker);
        for extent in &mut self.extents.in_desired_time_range {
            extent.prepare(params, &tracker)?;
        }
        Ok(())
    }

    fn decode_and_filter_cache_entry(
        &mut self,
        cache_hit: Option<Vec<u8>>,
    ) -> Result<Vec<pb::CachedExtent>, Error> {
        let Some(cache_hit) = cache_hit else {
            return Ok(Vec::new());
        };
        let entry = pb::CacheEntry::decode(cache_hit.as_slice())
            .map_err(|err| Error::Message(err.to_string()))?;
        if entry.cache_key != self.key {
            return Ok(Vec::new());
        }
        let mut extents = entry.extents;
        extents.retain(|extent| {
            let ttl = self.ttl_for_extent(extent);
            let expiration_ns =
                extent.oldest_evaluation_time as i128 * 1_000_000 + ttl.as_nanos() as i128;
            self.evaluation_time_ns <= expiration_ns
        });
        for extent in &extents {
            add_to_memory_consumption_estimate(extent, &self.tracker)?;
        }
        Ok(extents)
    }

    /// Go `CacheOperator.calculateExtents`.
    fn calculate_extents(
        &mut self,
        existing_extents: Vec<pb::CachedExtent>,
    ) -> Result<Extents, Error> {
        let step = self.desired_time_range.interval_milliseconds;
        let mut next_start_t = self.desired_time_range.start_t;
        let mut next_existing_extent_idx = 0;
        let step_aligned_end_t = calculate_last_step_aligned_point(
            self.desired_time_range.start_t,
            self.desired_time_range.end_t,
            step,
        );
        let mut existing_extents = self.discard_small_extents(existing_extents, step_aligned_end_t);

        let max_freshness = self
            .limits
            .get_max_cache_freshness(self.ctx())
            .map_err(Error::Message)?;
        let max_freshness_threshold =
            from_time_ms(self.evaluation_time_ns - max_freshness.as_nanos() as i128);
        let mut result = Extents {
            cacheable_range_end_t: calculate_last_step_aligned_point(
                self.desired_time_range.start_t,
                max_freshness_threshold.min(step_aligned_end_t),
                step,
            ),
            ..Extents::default()
        };

        while next_start_t <= step_aligned_end_t {
            if next_existing_extent_idx < existing_extents.len()
                && existing_extents[next_existing_extent_idx].start_t <= next_start_t
            {
                let extent_start_t = existing_extents[next_existing_extent_idx].start_t;
                let extent_end_t = existing_extents[next_existing_extent_idx].end_t;
                let in_desired_time_range = extent_end_t >= next_start_t;
                let ends_one_step_before_desired_time_range = extent_end_t >= next_start_t - step;
                let will_write_cache_entry = next_start_t < max_freshness_threshold;
                if in_desired_time_range
                    || (ends_one_step_before_desired_time_range && will_write_cache_entry)
                {
                    let extent = std::mem::take(&mut existing_extents[next_existing_extent_idx]);
                    result.append_extent_in_desired_time_range(
                        Extent::Cached(CachedExtentReader {
                            extent,
                            size_estimator: ExtentSizeEstimator::default(),
                        }),
                        extent_start_t,
                        extent_end_t,
                        max_freshness_threshold,
                        true,
                    );
                    next_start_t = extent_end_t + step;
                } else {
                    result
                        .cacheable_extents_before_desired_time_range
                        .push(std::mem::take(
                            &mut existing_extents[next_existing_extent_idx],
                        ));
                }
                next_existing_extent_idx += 1;
                continue;
            }

            let extent_start_t = next_start_t;
            let mut extent_end_t = step_aligned_end_t;
            if next_existing_extent_idx < existing_extents.len() {
                let next_extent_start_t = existing_extents[next_existing_extent_idx].start_t;
                if next_extent_start_t <= step_aligned_end_t {
                    extent_end_t = next_extent_start_t - step;
                }
            }

            let time_range = QueryTimeRange::new_range(extent_start_t, extent_end_t, step);
            let operator =
                materialize_instant(self.inner.as_ref(), time_range, &self.materialize_ctx)?;
            result.append_extent_in_desired_time_range(
                Extent::Evaluated(EvaluatedExtent {
                    inner: Some(operator),
                    buffer: None,
                    start_t: extent_start_t,
                    end_t: extent_end_t,
                    evaluation_time_ms: from_time_ms(self.evaluation_time_ns),
                    size_estimator: ExtentSizeEstimator::default(),
                }),
                extent_start_t,
                extent_end_t,
                max_freshness_threshold,
                false,
            );
            if extent_start_t < max_freshness_threshold {
                result.should_write_cache_entry = true;
            }
            next_start_t = extent_end_t + step;
        }

        if existing_extents.len() > next_existing_extent_idx && result.should_write_cache_entry {
            let extent_start_t = existing_extents[next_existing_extent_idx].start_t;
            let extent_end_t = existing_extents[next_existing_extent_idx].end_t;
            let starts_one_step_after_desired_time_range =
                extent_start_t <= self.desired_time_range.end_t + step;
            if starts_one_step_after_desired_time_range {
                let extent = std::mem::take(&mut existing_extents[next_existing_extent_idx]);
                result.append_extent_in_desired_time_range(
                    Extent::Cached(CachedExtentReader {
                        extent,
                        size_estimator: ExtentSizeEstimator::default(),
                    }),
                    extent_start_t,
                    extent_end_t,
                    max_freshness_threshold,
                    true,
                );
                next_existing_extent_idx += 1;
            }
        }

        result.cacheable_extents_after_desired_time_range =
            existing_extents.split_off(next_existing_extent_idx);
        Ok(result)
    }

    /// Go `CacheOperator.discardSmallExtents`.
    fn discard_small_extents(
        &self,
        existing_extents: Vec<pb::CachedExtent>,
        step_aligned_end_t: i64,
    ) -> Vec<pb::CachedExtent> {
        let min_cache_extent_ms = self.min_cache_extent.as_millis() as i64;
        let desired_time_range_is_large = self.desired_time_range.start_t
            != self.desired_time_range.end_t
            && self.desired_time_range.end_t - self.desired_time_range.start_t
                > min_cache_extent_ms;
        if self.min_cache_extent.is_zero() || !desired_time_range_is_large {
            return existing_extents;
        }
        let mut kept = Vec::with_capacity(existing_extents.len());
        for mut extent in existing_extents {
            let extent_is_small = extent.end_t - extent.start_t < min_cache_extent_ms;
            let overlaps_desired_time_range = extent.end_t >= self.desired_time_range.start_t
                && extent.start_t <= step_aligned_end_t;
            if extent_is_small && overlaps_desired_time_range {
                close_extent(&mut extent, &self.tracker);
                continue;
            }
            kept.push(extent);
        }
        kept
    }

    fn buffer_series_metadata_for_cache_entry(
        &mut self,
        series: &[SeriesMetadata],
    ) -> Result<(), Error> {
        self.series_metadata = get_series_metadata_slice(series.len(), &self.tracker)?;
        for s in series {
            self.tracker
                .increase_memory_consumption_for_labels_compat(&s.labels)?;
            self.series_metadata.push(s.clone());
        }
        Ok(())
    }

    /// Go `CacheOperator.getDataForNextSeries`.
    fn get_data_for_next_series(
        &mut self,
        need_desired_time_range_data: bool,
    ) -> Result<(InstantVectorSeriesData, InstantVectorSeriesData, usize), Error> {
        let this_series_index = self.next_output_series_idx;
        self.next_output_series_idx += 1;

        let source_series_indices: SourceSeriesIndices =
            if self.extents.in_desired_time_range.len() == 1 {
                vec![this_series_index as i64]
            } else {
                if this_series_index >= self.output_series.len() {
                    return Err(EOS);
                }
                std::mem::take(&mut self.output_series[this_series_index])
            };

        let mut desired = InstantVectorSeriesData::default();
        let mut cacheable = InstantVectorSeriesData::default();
        for (extent_idx, source_series_idx) in source_series_indices.iter().enumerate() {
            if *source_series_idx < 0 {
                continue;
            }
            let tracker = Arc::clone(&self.tracker);
            let data = self.extents.in_desired_time_range[extent_idx]
                .get_series(*source_series_idx as usize, &tracker)?;
            self.accumulate_data_for_series(
                data,
                &mut desired,
                &mut cacheable,
                need_desired_time_range_data,
            )?;
        }
        Ok((desired, cacheable, this_series_index))
    }

    fn accumulate_data_for_series(
        &self,
        mut data: InstantVectorSeriesData,
        desired: &mut InstantVectorSeriesData,
        cacheable: &mut InstantVectorSeriesData,
        need_desired_time_range_data: bool,
    ) -> Result<(), Error> {
        if self.extents.should_write_cache_entry {
            let (start_t, end_t) = (
                self.extents.cacheable_range_start_t,
                self.extents.cacheable_range_end_t,
            );
            self.accumulate_floats(
                &mut data.floats,
                &mut cacheable.floats,
                start_t,
                end_t,
                !need_desired_time_range_data,
            )?;
            self.accumulate_histograms(
                &mut data.histograms,
                &mut cacheable.histograms,
                start_t,
                end_t,
                !need_desired_time_range_data,
            )?;
        }
        if need_desired_time_range_data {
            let (start_t, end_t) = (
                self.desired_time_range.start_t,
                self.desired_time_range.end_t,
            );
            self.accumulate_floats(&mut data.floats, &mut desired.floats, start_t, end_t, true)?;
            self.accumulate_histograms(
                &mut data.histograms,
                &mut desired.histograms,
                start_t,
                end_t,
                true,
            )?;
        }
        Ok(())
    }

    fn accumulate_floats(
        &self,
        source: &mut Vec<FPoint>,
        dest: &mut Vec<FPoint>,
        start_t: i64,
        end_t: i64,
        take_ownership: bool,
    ) -> Result<(), Error> {
        let range = source
            .iter()
            .position(|p| p.t >= start_t)
            .and_then(|first| {
                source
                    .iter()
                    .rposition(|p| p.t <= end_t)
                    .filter(|last| *last >= first)
                    .map(|last| (first, last))
            });
        let Some((first, last)) = range else {
            if take_ownership {
                put_fpoint_slice(source, &self.tracker);
            }
            return Ok(());
        };
        if take_ownership && dest.capacity() == 0 {
            source.truncate(last + 1);
            source.drain(..first);
            *dest = std::mem::take(source);
            return Ok(());
        }
        append_fpoints(dest, &source[first..=last], &self.tracker)?;
        if take_ownership {
            put_fpoint_slice(source, &self.tracker);
        }
        Ok(())
    }

    fn accumulate_histograms(
        &self,
        source: &mut Vec<HPoint>,
        dest: &mut Vec<HPoint>,
        start_t: i64,
        end_t: i64,
        take_ownership: bool,
    ) -> Result<(), Error> {
        let range = source
            .iter()
            .position(|p| p.t >= start_t)
            .and_then(|first| {
                source
                    .iter()
                    .rposition(|p| p.t <= end_t)
                    .filter(|last| *last >= first)
                    .map(|last| (first, last))
            });
        let Some((first, last)) = range else {
            if take_ownership {
                put_hpoint_slice(source, &self.tracker);
            }
            return Ok(());
        };
        if take_ownership {
            if dest.capacity() == 0 {
                source.truncate(last + 1);
                source.drain(..first);
                *dest = std::mem::take(source);
                return Ok(());
            }
            let mut selected: Vec<HPoint> = source.drain(first..=last).collect();
            append_hpoints(dest, &mut selected, &self.tracker)?;
            put_hpoint_slice(source, &self.tracker);
            return Ok(());
        }
        let mut copies: Vec<HPoint> = source[first..=last]
            .iter()
            .map(|p| HPoint {
                t: p.t,
                h: p.h.as_ref().map(|h| Arc::new((**h).copy())),
            })
            .collect();
        append_hpoints(dest, &mut copies, &self.tracker)
    }

    /// Go `CacheOperator.bufferUnconsumedSeries`.
    fn buffer_unconsumed_series(&mut self) -> Result<(), Error> {
        if !self.cache_unconsumed_results || !self.extents.should_write_cache_entry {
            return Ok(());
        }
        let mut unconsumed_series_count =
            self.series_metadata.len() as i64 - self.next_output_series_idx as i64;
        if self.have_read_series_metadata && unconsumed_series_count <= 0 {
            return Ok(());
        }
        if !self.have_read_series_metadata {
            let mut series = self.read_series_metadata(&[])?;
            unconsumed_series_count = series.len() as i64;
            put_series_metadata_slice(&mut series, &self.tracker);
        }
        while self.next_output_series_idx < self.series_metadata.len() {
            let (desired, cacheable, series_idx) = self.get_data_for_next_series(false)?;
            self.data[series_idx] = cacheable;
            crate::operators::operator_util::put_instant_vector_series_data(desired, &self.tracker);
        }
        self.metrics
            .unconsumed_series_read
            .with_label_values(&[])
            .observe(unconsumed_series_count as f64);
        Ok(())
    }

    fn read_series_metadata(&mut self, matchers: &[Matcher]) -> Result<Vec<SeriesMetadata>, Error> {
        let tracker = Arc::clone(&self.tracker);
        let mut sources: Vec<ExtentSource<'_>> = self
            .extents
            .in_desired_time_range
            .iter_mut()
            .map(|extent| ExtentSource { extent })
            .collect();
        let (series, output_series) =
            merge_series_metadata_from_multiple_sources(&mut sources, matchers, &tracker)?;
        drop(sources);
        self.output_series = output_series;
        self.have_read_series_metadata = true;
        if self.extents.should_write_cache_entry {
            self.buffer_series_metadata_for_cache_entry(&series)?;
            self.data = (0..series.len())
                .map(|_| InstantVectorSeriesData::default())
                .collect();
        }
        Ok(series)
    }

    fn finalize_extents(
        &mut self,
    ) -> Result<
        (
            Option<OperatorEvaluationStats>,
            Option<OperatorEvaluationStats>,
            Annotations,
        ),
        Error,
    > {
        let mut desired_stats: Option<OperatorEvaluationStats> = None;
        let mut cacheable_stats: Option<OperatorEvaluationStats> = None;
        let mut annotations = Annotations::new();
        let tracker = Arc::clone(&self.tracker);
        let query_stats = self.query_stats.clone();
        for extent in &mut self.extents.in_desired_time_range {
            let (mut extent_stats, extent_annotations) = extent.finalize(&tracker, &query_stats)?;
            if extent.end_t() >= self.desired_time_range.start_t
                && extent.start_t() <= self.desired_time_range.end_t
            {
                if desired_stats.is_none() {
                    desired_stats = Some(OperatorEvaluationStats::new_with_tracker(
                        self.desired_time_range,
                        Arc::clone(&tracker),
                        query_stats.clone(),
                        extent_stats.get_subset_count(),
                    )?);
                }
                if let Some(stats) = desired_stats.as_mut() {
                    stats.add_sub_range(&extent_stats)?;
                }
            }
            if self.extents.should_write_cache_entry
                && extent.start_t() <= self.extents.cacheable_range_end_t
            {
                if cacheable_stats.is_none() {
                    let cacheable_time_range = QueryTimeRange::new_range(
                        self.extents.cacheable_range_start_t,
                        self.extents.cacheable_range_end_t,
                        self.desired_time_range.interval_milliseconds,
                    );
                    cacheable_stats = Some(OperatorEvaluationStats::new_with_tracker(
                        cacheable_time_range,
                        Arc::clone(&tracker),
                        query_stats.clone(),
                        extent_stats.get_subset_count(),
                    )?);
                }
                if let Some(stats) = cacheable_stats.as_mut() {
                    stats.add_sub_range(&extent_stats)?;
                }
            }
            extent_stats.close();
            annotations.merge(&extent_annotations);
        }
        Ok((desired_stats, cacheable_stats, annotations))
    }

    /// Go `CacheOperator.writeCacheEntry`.
    fn write_cache_entry(
        &mut self,
        stats: &OperatorEvaluationStats,
        annotations: &Annotations,
    ) -> Result<(), Error> {
        if !self.have_read_series_metadata {
            return Ok(());
        }
        if self.next_output_series_idx < self.series_metadata.len() {
            return Ok(());
        }
        if !self.finished_reading {
            return Err(Error::Message(
                WRITE_CACHE_BEFORE_FINISHED_READING_ERROR.into(),
            ));
        }

        let mut extents = Vec::with_capacity(
            self.extents
                .cacheable_extents_before_desired_time_range
                .len()
                + self
                    .extents
                    .cacheable_extents_after_desired_time_range
                    .len()
                + 1,
        );
        extents.extend(
            self.extents
                .cacheable_extents_before_desired_time_range
                .iter()
                .cloned(),
        );
        let (series_metadata, data) = self.encode_series_for_cache_entry();
        extents.push(pb::CachedExtent {
            start_t: self.extents.cacheable_range_start_t,
            end_t: self.extents.cacheable_range_end_t,
            series_metadata,
            data,
            annotations: encode_annotations(
                annotations,
                &self.query_parameters.original_expression,
            ),
            stats: stats.encode(),
            newest_evaluation_trace_id: self.newest_evaluation_trace_id.clone(),
            oldest_evaluation_time: self.determine_new_extent_evaluation_timestamp(),
        });
        extents.extend(
            self.extents
                .cacheable_extents_after_desired_time_range
                .iter()
                .cloned(),
        );

        let ttl = self.ttl_for_extents(&extents);
        let entry = pb::CacheEntry {
            cache_key: self.key.clone(),
            extents,
        };
        let value = entry.encode_to_vec();
        if let Some(ctx) = self.ctx() {
            ctx.add_results_cache_stats(ResultsCacheStats {
                set_count: 1,
                ..Default::default()
            });
        }
        self.backend
            .set_async(self.hashed_key.clone(), value, ttl)
            .map_err(|err| {
                Error::Message(format!(
                    "storing cached results with key {:?}: {err}",
                    self.hashed_key
                ))
            })
    }

    fn ttl_for_extents(&self, extents: &[pb::CachedExtent]) -> Duration {
        extents
            .iter()
            .map(|extent| self.ttl_for_extent(extent))
            .min()
            .unwrap_or(Duration::ZERO)
    }

    fn ttl_for_extent(&self, extent: &pb::CachedExtent) -> Duration {
        let ooo_threshold_ns =
            extent.oldest_evaluation_time as i128 * 1_000_000 - self.ooo_window.as_nanos() as i128;
        if !self.ooo_window.is_zero() && (extent.end_t as i128 * 1_000_000) > ooo_threshold_ns {
            return self.ttl_for_ooo_extent;
        }
        self.ttl_for_non_ooo_extent
    }

    fn determine_new_extent_evaluation_timestamp(&self) -> i64 {
        self.extents
            .in_desired_time_range
            .iter()
            .map(Extent::evaluation_timestamp)
            .min()
            .unwrap_or_default()
    }

    fn encode_series_for_cache_entry(
        &self,
    ) -> (
        Vec<querierpb::SeriesMetadata>,
        Vec<querierpb::InstantVectorSeriesData>,
    ) {
        let mut series_metadata = Vec::with_capacity(self.data.len());
        let mut data = Vec::with_capacity(self.data.len());
        for (idx, d) in self.data.iter().enumerate() {
            if d.floats.is_empty() && d.histograms.is_empty() {
                continue;
            }
            series_metadata.push(encode_series_metadata(&self.series_metadata[idx]));
            data.push(encode_series_data(d));
        }
        (series_metadata, data)
    }
}

/// Go `PrepareCacheOperators`: looks up every operator's entry with one cache request.
pub fn prepare_cache_operators(
    params: &PrepareParams,
    operators: &mut [&mut CacheOperator],
    now: SystemTime,
) -> Result<(), Error> {
    if operators.is_empty() {
        return Ok(());
    }
    let limits = Arc::clone(&operators[0].limits);
    let backend = Arc::clone(&operators[0].backend);
    let metrics = Arc::clone(&operators[0].metrics);
    let mut keys = Vec::with_capacity(operators.len());
    for operator in operators.iter_mut() {
        if operator.prepared {
            return Err(Error::Message(
                "one or more cache operators already prepared".into(),
            ));
        }
        if !std::ptr::addr_eq(Arc::as_ptr(&operator.limits), Arc::as_ptr(&limits))
            || !std::ptr::addr_eq(Arc::as_ptr(&operator.backend), Arc::as_ptr(&backend))
        {
            return Err(Error::Message(
                "cache operators prepared together must use the same limits provider and cache backend".into(),
            ));
        }
        operator.populate_cache_key()?;
        if keys.contains(&operator.hashed_key) {
            return Err(Error::Message(format!(
                "cache operators prepared together must have unique cache keys, but have at least two with key {:?}",
                operator.hashed_key
            )));
        }
        keys.push(operator.hashed_key.clone());
    }

    let ctx = operators[0].materialize_ctx.query_context.clone();
    let ctx = ctx.as_ref();
    let ttl_for_non_ooo_extent = limits
        .get_min_results_cache_ttl(ctx)
        .map_err(Error::Message)?;
    let ttl_for_ooo_extent = limits
        .get_min_out_of_order_results_cache_ttl(ctx)
        .map_err(Error::Message)?;
    let ooo_window = limits
        .get_max_out_of_order_time_window(ctx)
        .map_err(Error::Message)?;
    for operator in operators.iter_mut() {
        operator.ttl_for_non_ooo_extent = ttl_for_non_ooo_extent;
        operator.ttl_for_ooo_extent = ttl_for_ooo_extent;
        operator.ooo_window = ooo_window;
        operator.evaluation_time_ns = unix_nanos(now);
    }

    metrics.cache_requests.inc_by(keys.len() as f64);
    let mut cache_hits = backend
        .get_multi(&keys)
        .map_err(|err| Error::Message(format!("fetching cached results: {err}")))?;
    metrics.cache_hits.inc_by(cache_hits.len() as f64);
    if let Some(ctx) = ctx {
        ctx.add_results_cache_stats(ResultsCacheStats {
            hit_count: cache_hits.len() as i64,
            miss_count: (keys.len() - cache_hits.len()) as i64,
            ..Default::default()
        });
    }

    for operator in operators.iter_mut() {
        let cache_hit = cache_hits.remove(&operator.hashed_key);
        operator.prepare_from(cache_hit, params)?;
    }
    Ok(())
}

impl Operator for CacheOperator {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        for extent in self
            .extents
            .cacheable_extents_before_desired_time_range
            .iter_mut()
            .chain(
                self.extents
                    .cacheable_extents_after_desired_time_range
                    .iter_mut(),
            )
        {
            close_extent(extent, &self.tracker);
        }
        self.extents
            .cacheable_extents_before_desired_time_range
            .clear();
        self.extents
            .cacheable_extents_after_desired_time_range
            .clear();
        for extent in &mut self.extents.in_desired_time_range {
            extent.close(&self.tracker);
        }
        self.extents.in_desired_time_range.clear();
        self.output_series.clear();
        put_series_metadata_slice(&mut self.series_metadata, &self.tracker);
        for d in std::mem::take(&mut self.data) {
            crate::operators::operator_util::put_instant_vector_series_data(d, &self.tracker);
        }
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        if self.prepared {
            return Err(Error::Message("cache operator already prepared".into()));
        }
        let now = (self.time_now)();
        prepare_cache_operators(params, &mut [self], now)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        for extent in &mut self.extents.in_desired_time_range {
            extent.after_prepare()?;
        }
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.finished_reading = true;
        self.buffer_unconsumed_series()?;
        let tracker = Arc::clone(&self.tracker);
        for extent in &mut self.extents.in_desired_time_range {
            extent.finished_reading(&tracker)?;
        }
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let (desired_stats, cacheable_stats, annotations) = self.finalize_extents()?;
        if self.extents.should_write_cache_entry {
            if let Some(mut cacheable_stats) = cacheable_stats {
                let result = self.write_cache_entry(&cacheable_stats, &annotations);
                cacheable_stats.close();
                result?;
            }
        }
        let mut stats = ResultsCacheStats::default();
        for extent in &self.extents.in_desired_time_range {
            let (size, cache_hit) = extent.estimated_size();
            if cache_hit {
                stats.hit_bytes += size as i64;
                self.metrics.used_extents.inc();
            } else {
                stats.miss_bytes += size as i64;
                self.metrics.evaluated_extents.inc();
            }
        }
        if let Some(ctx) = self.ctx() {
            ctx.add_results_cache_stats(stats);
        }
        let desired_stats = match desired_stats {
            Some(stats) => stats,
            None => OperatorEvaluationStats::new_with_tracker(
                self.desired_time_range,
                Arc::clone(&self.tracker),
                self.query_stats.clone(),
                0,
            )?,
        };
        Ok((desired_stats, annotations))
    }
}

impl SeriesOperator for CacheOperator {
    fn series_metadata(
        &mut self,
        _matchers: &[Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.read_series_metadata(&[])
    }
}

impl InstantVectorOperator for CacheOperator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        let (desired, cacheable, series_idx) = self.get_data_for_next_series(true)?;
        if self.extents.should_write_cache_entry {
            self.data[series_idx] = cacheable;
        }
        Ok(desired)
    }
}

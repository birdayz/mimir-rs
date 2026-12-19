//! Ported from github.com/grafana/mimir/pkg/querier/error_translate_queryable.go

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;

use mimir_common::errors::{go_error_to_status, go_find, go_is_context, promql, ContextError};
use mimir_config::limits::LimitError;
use mimir_proto::cortexpb::{self, ErrorCause};
use mimir_proto::grpcutilpb;
use mimir_storage::lazyquery::{Annotations, Context, LabelHints, Querier, Queryable, SelectHints};
use mimir_storage::series::{Labels, Series, SeriesIterator, SeriesSet, StorageError, ValueType};
use mimir_tsdb::matcher::LabelMatcher;

/// Errors understood by the Prometheus query API.
///
/// The API maps these to HTTP status codes as follows:
///
/// * `Storage` -> 500
/// * `QueryCanceled` -> 499
/// * `QueryTimeout` -> 503
/// * anything else (`LimitExceeded`, `TooManySamples`, `Client`) -> 422
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PromqlApiError {
    Storage(String),
    QueryCanceled(String),
    QueryTimeout(String),
    TooManySamples(String),
    LimitExceeded(String),
    Client(String),
}

impl PromqlApiError {
    pub fn status_code(&self) -> u16 {
        match self {
            Self::Storage(_) => 500,
            Self::QueryCanceled(_) => 499,
            Self::QueryTimeout(_) => 503,
            Self::TooManySamples(_) | Self::LimitExceeded(_) | Self::Client(_) => 422,
        }
    }

    pub fn error_type(&self) -> &'static str {
        match self {
            Self::Storage(_) => "internal",
            Self::QueryCanceled(_) => "canceled",
            Self::QueryTimeout(_) => "timeout",
            Self::TooManySamples(_) | Self::LimitExceeded(_) | Self::Client(_) => "execution",
        }
    }

    pub fn to_json(&self) -> String {
        let message = serde_json::to_string(&self.to_string()).unwrap_or_else(|_| "\"\"".into());
        format!(
            "{{\"status\":\"error\",\"errorType\":\"{}\",\"error\":{message}}}",
            self.error_type()
        )
    }

    /// Typed equivalent used by the HTTP API classification slot.
    pub fn from_typed(err: &StorageError) -> Self {
        if go_find::<promql::ErrStorage>(err.inner()).is_some() {
            return Self::Storage(err.to_string());
        }
        if go_find::<promql::ErrQueryTimeout>(err.inner()).is_some()
            || go_find::<mimir_promql::engine::EngineError>(err.inner())
                .is_some_and(|e| matches!(e, mimir_promql::engine::EngineError::QueryTimeout))
        {
            return Self::QueryTimeout(err.to_string());
        }
        if go_is_context(err.inner(), ContextError::Canceled)
            || go_find::<promql::ErrQueryCanceled>(err.inner()).is_some()
            || go_find::<mimir_promql::engine::EngineError>(err.inner())
                .is_some_and(|e| matches!(e, mimir_promql::engine::EngineError::QueryCanceled))
        {
            return Self::QueryCanceled(err.to_string());
        }
        if go_find::<LimitError>(err.inner()).is_some()
            || go_find::<mimir_proto::client::streaming::LimitError>(err.inner()).is_some()
        {
            return Self::LimitExceeded(err.to_string());
        }
        if go_find::<promql::ErrTooManySamples>(err.inner()).is_some()
            || go_find::<mimir_promql::engine::EngineError>(err.inner())
                .is_some_and(|e| matches!(e, mimir_promql::engine::EngineError::TooManySamples))
        {
            return Self::TooManySamples(err.to_string());
        }
        if let Some(status) = go_error_to_status(err.inner()) {
            if (400..500).contains(&status.code) {
                return Self::Client(err.to_string());
            }
        }
        Self::Storage(err.to_string())
    }
}

impl fmt::Display for PromqlApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(msg)
            | Self::QueryCanceled(msg)
            | Self::QueryTimeout(msg)
            | Self::TooManySamples(msg)
            | Self::LimitExceeded(msg)
            | Self::Client(msg) => f.write_str(msg),
        }
    }
}

impl StdError for PromqlApiError {}

/// Deprecated string-chain classifier retained for label paths until W8-E0-D-labels.
pub fn translate_to_promql_api_error(err: &(dyn StdError + 'static)) -> PromqlApiError {
    if go_is_context(err, ContextError::Canceled) {
        return PromqlApiError::QueryCanceled(err.to_string());
    }
    if go_is_context(err, ContextError::DeadlineExceeded) {
        return PromqlApiError::Storage(err.to_string());
    }
    if go_find::<LimitError>(err).is_some()
        || go_find::<mimir_proto::client::streaming::LimitError>(err).is_some()
    {
        return PromqlApiError::LimitExceeded(err.to_string());
    }
    if let Some(engine_error) = go_find::<mimir_promql::engine::EngineError>(err) {
        return match engine_error {
            mimir_promql::engine::EngineError::QueryCanceled => {
                PromqlApiError::QueryCanceled(engine_error.to_string())
            }
            mimir_promql::engine::EngineError::QueryTimeout => {
                PromqlApiError::QueryTimeout(engine_error.to_string())
            }
            mimir_promql::engine::EngineError::TooManySamples => {
                PromqlApiError::TooManySamples(engine_error.to_string())
            }
            mimir_promql::engine::EngineError::Storage(message) => {
                PromqlApiError::Storage(message.clone())
            }
            other => PromqlApiError::Storage(other.to_string()),
        };
    }
    if let Some(status) = go_error_to_status(err) {
        if (100..600).contains(&status.code) {
            if status.code == 503 {
                return PromqlApiError::QueryTimeout(status.message);
            }
            if (400..500).contains(&status.code) {
                return PromqlApiError::Client(err.to_string());
            }
            return PromqlApiError::Storage(err.to_string());
        }
        if status.details.len() == 1
            && grpcutilpb::unpack_any::<cortexpb::ErrorDetails>(
                &status.details[0],
                grpcutilpb::CORTEXPB_ERROR_DETAILS_TYPE_URL,
            )
            .and_then(Result::ok)
            .is_some_and(|details| details.cause == ErrorCause::TooBusy as i32)
        {
            return PromqlApiError::QueryTimeout(status.message);
        }
    }
    PromqlApiError::Storage(err.to_string())
}

/// Go `TranslateToPromqlAPIError` (`error_translate_queryable.go:41-92`), T0-T7.
pub fn translate_to_promql_api_error_typed(err: StorageError) -> StorageError {
    // T0: nil.
    // T1: passthrough for promql API errors (T1), including MQE EngineError equivalents.
    if go_find::<promql::ErrStorage>(err.inner()).is_some()
        || go_find::<promql::ErrTooManySamples>(err.inner()).is_some()
        || go_find::<promql::ErrQueryCanceled>(err.inner()).is_some()
        || go_find::<promql::ErrQueryTimeout>(err.inner()).is_some()
    {
        return err;
    }
    if go_find::<mimir_promql::engine::EngineError>(err.inner()).is_some_and(|e| {
        matches!(
            e,
            mimir_promql::engine::EngineError::QueryTimeout
                | mimir_promql::engine::EngineError::QueryCanceled
                | mimir_promql::engine::EngineError::TooManySamples
                | mimir_promql::engine::EngineError::Storage(_)
        )
    }) {
        return err;
    }
    // T2: validation limit errors.
    if go_find::<LimitError>(err.inner()).is_some()
        || go_find::<mimir_proto::client::streaming::LimitError>(err.inner()).is_some()
    {
        return err;
    }
    // T3: context.Canceled (including cancellation.Error).
    if go_is_context(err.inner(), ContextError::Canceled) {
        return err;
    }
    // T4/T5: a status with an HTTP-ish code is passed through; 503 becomes a query timeout.
    if let Some(status) = go_error_to_status(err.inner()) {
        if (100..600).contains(&status.code) {
            if (400..500).contains(&status.code) {
                return err;
            }
            if status.code == 503 {
                return StorageError::new(promql::ErrQueryTimeout(status.message));
            }
        }
        // T6: exactly one cortexpb.ErrorDetails with cause TOO_BUSY. This also runs
        // for non-503 5xx and non-HTTP gRPC codes, matching the Go fall-through.
        if status.details.len() == 1
            && grpcutilpb::unpack_any::<cortexpb::ErrorDetails>(
                &status.details[0],
                grpcutilpb::CORTEXPB_ERROR_DETAILS_TYPE_URL,
            )
            .and_then(Result::ok)
            .is_some_and(|details| details.cause == ErrorCause::TooBusy as i32)
        {
            return StorageError::new(promql::ErrQueryTimeout(status.message));
        }
    }
    // T7: opaque storage wrapper.
    StorageError::new(promql::ErrStorage::from_arc(err.into_arc()))
}

/// Compatibility helper retained for label paths until W8-E0-D-labels.
pub fn classify_error_string(err: &str) -> PromqlApiError {
    let lower = err.to_ascii_lowercase();
    if lower.contains("context canceled") || lower.contains("query was canceled") {
        return PromqlApiError::QueryCanceled(err.to_string());
    }
    if lower.contains("context deadline exceeded")
        || lower.contains("query timed out")
        || lower.contains("too busy")
        || lower.contains("error_cause_too_busy")
        || lower.contains("status code 503")
        || lower.contains("code = code(503)")
    {
        return PromqlApiError::QueryTimeout(err.to_string());
    }
    if lower.contains("too many samples") {
        return PromqlApiError::TooManySamples(err.to_string());
    }
    if lower.contains("(err-mimir-max-")
        || lower.contains("exceeded the maximum")
        || lower.contains("the query hit the max")
        || lower.contains("the query time range exceeds the limit")
        || lower.contains("limit exceeded")
        || lower.contains("max_fetched_")
        || lower.contains("max_estimated_")
        || lower.contains("max_query_")
    {
        return PromqlApiError::LimitExceeded(err.to_string());
    }
    if lower.contains("status code 422")
        || lower.contains("code = code(422)")
        || lower.contains("status code 400")
        || lower.contains("code = code(400)")
        || lower.contains("unprocessable entity")
    {
        return PromqlApiError::Client(err.to_string());
    }
    PromqlApiError::Storage(err.to_string())
}

/// `ErrTranslateFn` from the upstream implementation.
pub type ErrTranslateFn = dyn Fn(&(dyn StdError + 'static)) -> PromqlApiError + Send + Sync;

/// Reconstructs typed errors for the still-string label/ruler paths. The select and
/// evaluator path does not use this: it carries `StorageError` end-to-end.
fn translate_to_typed_from_string(translate: &ErrTranslateFn, err: &str) -> PromqlApiError {
    let lower = err.to_ascii_lowercase();
    if lower.contains("context canceled") || lower.contains("query was canceled") {
        return translate(&ContextError::Canceled);
    }
    if lower.contains("too many samples") {
        return translate(&mimir_promql::engine::EngineError::TooManySamples);
    }
    if lower.contains("query timed out") {
        return translate(&mimir_promql::engine::EngineError::QueryTimeout);
    }
    if lower.contains("too busy") || lower.contains("error_cause_too_busy") {
        let status = grpcutilpb::status_with_cortex_error_details(
            tonic::Code::Unavailable,
            err,
            &cortexpb::ErrorDetails {
                cause: ErrorCause::TooBusy as i32,
                ..Default::default()
            },
        );
        return translate(&status);
    }
    if lower.contains("(err-mimir-max-")
        || lower.contains("exceeded the maximum")
        || lower.contains("the query hit the max")
        || lower.contains("the query time range exceeds the limit")
        || lower.contains("limit exceeded")
        || lower.contains("max_fetched_")
        || lower.contains("max_estimated_")
        || lower.contains("max_query_")
    {
        return translate(&mimir_config::limits::LimitError(err.to_string()));
    }
    if lower.contains("status code 503") || lower.contains("code = code(503)") {
        let status = grpcutilpb::status_with_http_response(
            &mimir_proto::httpgrpcpb::HttpResponse {
                code: 503,
                ..Default::default()
            },
            err,
        );
        return translate(&status);
    }
    if lower.contains("status code 422")
        || lower.contains("code = code(422)")
        || lower.contains("unprocessable entity")
    {
        let status = grpcutilpb::status_with_http_response(
            &mimir_proto::httpgrpcpb::HttpResponse {
                code: 422,
                ..Default::default()
            },
            err,
        );
        return translate(&status);
    }
    if lower.contains("status code 400") || lower.contains("code = code(400)") {
        let status = grpcutilpb::status_with_http_response(
            &mimir_proto::httpgrpcpb::HttpResponse {
                code: 400,
                ..Default::default()
            },
            err,
        );
        return translate(&status);
    }
    translate(&StringLeaf(err.to_string()))
}

fn classify(err: &PromqlApiError) -> ErrorClassification {
    ErrorClassification {
        status: err.status_code(),
        error_type: err.error_type(),
    }
}

fn translate_string(translate: &ErrTranslateFn, err: &str) -> String {
    let translated = translate_to_typed_from_string(translate, err);
    LAST_CLASSIFICATION_SLOT.with(|slot| slot.set(Some(classify(&translated))));
    translated.to_string()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ErrorClassification {
    pub status: u16,
    pub error_type: &'static str,
}

thread_local! {
    static LAST_CLASSIFICATION_SLOT: std::cell::Cell<Option<ErrorClassification>> =
        const { std::cell::Cell::new(None) };
}

pub fn clear_last_error_classification() {
    LAST_CLASSIFICATION_SLOT.with(|slot| slot.set(None));
}

pub fn take_last_error_classification() -> Option<ErrorClassification> {
    LAST_CLASSIFICATION_SLOT.with(|slot| slot.take())
}

pub fn restore_last_error_classification(classification: Option<ErrorClassification>) {
    if classification.is_some() {
        LAST_CLASSIFICATION_SLOT.with(|slot| slot.set(classification));
    }
}

fn record_classification_from_api(typed: PromqlApiError) {
    LAST_CLASSIFICATION_SLOT.with(|slot| {
        slot.set(Some(ErrorClassification {
            status: typed.status_code(),
            error_type: typed.error_type(),
        }))
    });
}

fn record_classification(err: &StorageError) {
    record_classification_from_api(PromqlApiError::from_typed(err));
}

fn translated_storage_error(err: StorageError) -> StorageError {
    let translated = translate_to_promql_api_error_typed(err);
    record_classification(&translated);
    translated
}

pub type TypedStorageError = Arc<dyn StdError + Send + Sync + 'static>;

pub trait TypedSeriesIterator: Send {
    fn next(&mut self) -> ValueType;
    fn seek(&mut self, timestamp: i64) -> ValueType;
    fn at(&self) -> (i64, f64);
    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram);
    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram);
    fn at_t(&self) -> i64;
    fn at_st(&self) -> i64 {
        0
    }
    fn err(&self) -> Option<TypedStorageError>;
}

pub trait TypedSeries: Send + Sync {
    fn labels(&self) -> Labels;
    fn iterator(&self) -> Box<dyn TypedSeriesIterator>;
}

pub trait TypedSeriesSet: Send {
    fn next(&mut self) -> bool;
    fn at(&mut self) -> Option<Arc<dyn TypedSeries>>;
    fn err(&self) -> Option<TypedStorageError>;
    fn warnings(&self) -> Annotations;
}

pub trait TypedQuerier: Send + Sync {
    fn select(
        &self,
        ctx: &Context,
        sort_series: bool,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn TypedSeriesSet>;
    fn label_values(
        &self,
        ctx: &Context,
        name: &str,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), TypedStorageError>;
    fn label_names(
        &self,
        ctx: &Context,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), TypedStorageError>;
    fn close(&self) -> Result<(), TypedStorageError> {
        Ok(())
    }
}

pub trait TypedQueryable: Send + Sync {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn TypedQuerier>, TypedStorageError>;
}

/// String/typed adapters used by the existing test suite.
#[derive(Clone)]
pub struct ErrorTranslateTypedQueryable {
    inner: Arc<dyn TypedQueryable>,
}

impl ErrorTranslateTypedQueryable {
    pub fn new(inner: Arc<dyn TypedQueryable>) -> Self {
        Self { inner }
    }

    pub fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn TypedQuerier>, PromqlApiError> {
        match self.inner.querier(mint, maxt) {
            Ok(inner) => Ok(inner),
            Err(err) => {
                let storage = StorageError::from_arc(err);
                Err(PromqlApiError::from_typed(&storage))
            }
        }
    }
}

#[derive(Clone)]
pub struct ErrorTranslateQueryable {
    inner: Arc<dyn Queryable>,
    translate: Arc<ErrTranslateFn>,
}

impl ErrorTranslateQueryable {
    pub fn new(inner: Arc<dyn Queryable>) -> Self {
        Self {
            inner,
            translate: Arc::new(translate_to_promql_api_error),
        }
    }

    pub fn with_fn(inner: Arc<dyn Queryable>, translate: Arc<ErrTranslateFn>) -> Self {
        Self { inner, translate }
    }
}

#[derive(Debug)]
struct StringLeaf(String);
impl fmt::Display for StringLeaf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl StdError for StringLeaf {}

impl Queryable for ErrorTranslateQueryable {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, StorageError> {
        match self.inner.querier(mint, maxt) {
            Ok(querier) => Ok(Box::new(ErrorTranslateQuerier {
                inner: querier,
                translate: Arc::clone(&self.translate),
            })),
            Err(err) => {
                let translated = translated_storage_error(err);
                Err(translated)
            }
        }
    }
}

pub struct ErrorTranslateQuerier {
    pub inner: Box<dyn Querier>,
    pub translate: Arc<ErrTranslateFn>,
}

impl Drop for ErrorTranslateQuerier {
    fn drop(&mut self) {
        let _ = self.inner.close();
    }
}

impl Querier for ErrorTranslateQuerier {
    fn select(
        &self,
        ctx: &Context,
        sort_series: bool,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        Box::new(ErrorTranslateSeriesSet {
            inner: self.inner.select(ctx, sort_series, hints, matchers),
            translate: Arc::clone(&self.translate),
        })
    }

    fn label_values(
        &self,
        ctx: &Context,
        name: &str,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        self.inner
            .label_values(ctx, name, hints, matchers)
            .map_err(|err| translate_string(self.translate.as_ref(), &err))
    }

    fn label_names(
        &self,
        ctx: &Context,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        self.inner
            .label_names(ctx, hints, matchers)
            .map_err(|err| translate_string(self.translate.as_ref(), &err))
    }

    fn close(&self) -> Result<(), StorageError> {
        self.inner.close().map_err(translated_storage_error)
    }
}

pub struct ErrorTranslateSeriesSet {
    pub inner: Box<dyn SeriesSet>,
    pub translate: Arc<ErrTranslateFn>,
}

impl SeriesSet for ErrorTranslateSeriesSet {
    fn next(&mut self) -> bool {
        self.inner.next()
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.inner.at().map(|series| {
            Arc::new(ErrorTranslateSeries {
                inner: series,
                translate: Arc::clone(&self.translate),
            }) as Arc<dyn Series>
        })
    }

    fn err(&self) -> Option<StorageError> {
        let err = self.inner.err()?;
        let translated = translated_storage_error(err);
        // Keep the caller's custom translate behavior for compatibility.
        let _ = (self.translate)(translated.inner());
        Some(translated)
    }

    fn warnings(&self) -> Annotations {
        self.inner.warnings()
    }
}

pub struct ErrorTranslateSeries {
    inner: Arc<dyn Series>,
    translate: Arc<ErrTranslateFn>,
}

impl Series for ErrorTranslateSeries {
    fn labels(&self) -> Labels {
        self.inner.labels()
    }

    fn labels_byte_size(&self) -> u64 {
        self.inner.labels_byte_size()
    }

    fn labels_ref(&self) -> Option<&Labels> {
        self.inner.labels_ref()
    }

    fn iterator(&self) -> Box<dyn SeriesIterator> {
        Box::new(ErrorTranslateSeriesIterator {
            inner: self.inner.iterator(),
            translate: Arc::clone(&self.translate),
        })
    }
}

pub struct ErrorTranslateSeriesIterator {
    inner: Box<dyn SeriesIterator>,
    translate: Arc<ErrTranslateFn>,
}

impl SeriesIterator for ErrorTranslateSeriesIterator {
    fn supports_float_prefetch(&self) -> bool {
        self.inner.supports_float_prefetch()
    }

    fn next(&mut self) -> ValueType {
        self.inner.next()
    }

    fn seek(&mut self, timestamp: i64) -> ValueType {
        self.inner.seek(timestamp)
    }

    fn at(&self) -> (i64, f64) {
        self.inner.at()
    }

    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        self.inner.next_float_batch(dst, stop_after_t)
    }

    fn next_float_batch_with_st(
        &mut self,
        dst: &mut [(i64, f64)],
        st_dst: &mut [i64],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        let cap = dst.len().min(st_dst.len());
        if cap == 0 {
            return (0, ValueType::Float);
        }
        self.inner
            .next_float_batch_with_st(&mut dst[..cap], &mut st_dst[..cap], stop_after_t)
    }

    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        self.inner.at_histogram()
    }

    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
        self.inner.at_float_histogram()
    }

    fn at_tsdb_float_histogram(&self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
        self.inner.at_tsdb_float_histogram()
    }

    fn at_tsdb_float_histogram_into(&self, dst: &mut mimir_tsdb::chunkenc::FloatHistogram) -> i64 {
        self.inner.at_tsdb_float_histogram_into(dst)
    }

    fn at_t(&self) -> i64 {
        self.inner.at_t()
    }

    fn at_st(&self) -> i64 {
        self.inner.at_st()
    }

    fn err(&self) -> Option<StorageError> {
        let err = self.inner.err()?;
        let translated = translated_storage_error(err);
        let _ = (self.translate)(translated.inner());
        Some(translated)
    }
}

/// Builds an error-translating queryable with the default PromQL translation.
pub fn new_error_translate_queryable(inner: Arc<dyn Queryable>) -> ErrorTranslateQueryable {
    ErrorTranslateQueryable::new(inner)
}

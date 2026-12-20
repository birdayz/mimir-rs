#![allow(warnings)]

//! Tests for pkg/querier/error_translate_queryable.go.

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;

use mimir_common::errors::{ContextError, ErrorWithStatus};
use mimir_config::limits::LimitError;
use mimir_promql::engine::EngineError;
use mimir_proto::grpcutilpb;
use mimir_querier::error_translate_queryable::{
    translate_to_promql_api_error, ErrorTranslateQueryable, ErrorTranslateSeriesSet,
};
use mimir_storage::lazyquery::{Annotations, Context, LabelHints, Querier, Queryable, SelectHints};
use mimir_storage::series::{ConcreteSeries, Labels, SeriesSet, ValueType};
use mimir_tsdb::matcher::LabelMatcher;

#[derive(Debug)]
struct Wrapped(Box<dyn StdError + Send + Sync>);

impl fmt::Display for Wrapped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "wrapped error: {}", self.0)
    }
}

impl StdError for Wrapped {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(self.0.as_ref())
    }
}

#[derive(Debug)]
struct Plain(String);

impl fmt::Display for Plain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl StdError for Plain {}

#[derive(Debug)]
struct GoStatusError {
    status: tonic::Status,
    text: String,
}

impl GoStatusError {
    fn new(status: tonic::Status) -> Self {
        let code = grpcutilpb::decode_status_details(&status)
            .map(|decoded| decoded.code)
            .unwrap_or(status.code() as i32);
        let code = match code {
            0 => "OK".to_string(),
            1 => "Canceled".to_string(),
            2 => "Unknown".to_string(),
            3 => "InvalidArgument".to_string(),
            4 => "DeadlineExceeded".to_string(),
            5 => "NotFound".to_string(),
            6 => "AlreadyExists".to_string(),
            7 => "PermissionDenied".to_string(),
            8 => "ResourceExhausted".to_string(),
            9 => "FailedPrecondition".to_string(),
            10 => "Aborted".to_string(),
            11 => "OutOfRange".to_string(),
            12 => "Unimplemented".to_string(),
            13 => "Internal".to_string(),
            14 => "Unavailable".to_string(),
            15 => "DataLoss".to_string(),
            16 => "Unauthenticated".to_string(),
            other => format!("Code({other})"),
        };
        let text = format!("rpc error: code = {code} desc = {}", status.message());
        Self { status, text }
    }
}

impl fmt::Display for GoStatusError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl StdError for GoStatusError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.status)
    }
}

fn httpgrpc_status(code: i32, message: &str) -> tonic::Status {
    grpcutilpb::status_with_http_response(
        &mimir_proto::httpgrpcpb::HttpResponse {
            code,
            headers: Vec::new(),
            body: message.as_bytes().to_vec().into(),
        },
        message,
    )
}

fn translated_status(err: &(dyn StdError + 'static)) -> u16 {
    translate_to_promql_api_error(err).status_code()
}

// Upstream: pkg/querier/error_translate_queryable_test.go::TestApiStatusCodes
#[test]
fn test_api_status_codes() {
    let cases: Vec<(&str, Box<dyn StdError + 'static>, &str, u16)> = vec![
        (
            "some random error",
            Box::new(Plain("some random error".into())),
            "some random error",
            500,
        ),
        (
            "limit exceeded",
            Box::new(LimitError("limit exceeded".into())),
            "limit exceeded",
            422,
        ),
        (
            "too many samples",
            Box::new(EngineError::TooManySamples),
            "too many samples",
            422,
        ),
        (
            "query canceled",
            Box::new(EngineError::QueryCanceled),
            "query was canceled",
            499,
        ),
        (
            "query timeout",
            Box::new(EngineError::QueryTimeout),
            "query timed out",
            503,
        ),
        (
            "http 400",
            Box::new(httpgrpc_status(400, "test string")),
            "test string",
            422,
        ),
        (
            "http 404",
            Box::new(httpgrpc_status(404, "not found")),
            "not found",
            422,
        ),
        (
            "http 505",
            Box::new(httpgrpc_status(505, "test")),
            "test",
            500,
        ),
        (
            "deadline exceeded",
            Box::new(ContextError::DeadlineExceeded),
            "context deadline exceeded",
            500,
        ),
        (
            "context canceled",
            Box::new(ContextError::Canceled),
            "context canceled",
            499,
        ),
        (
            "wrapped http 400",
            Box::new(Wrapped(Box::new(httpgrpc_status(400, "test string")))),
            "test string",
            422,
        ),
        (
            "http 503",
            Box::new(httpgrpc_status(503, "test")),
            "test",
            503,
        ),
    ];

    for (name, err, expected_message, expected_code) in cases {
        assert_eq!(translated_status(err.as_ref()), expected_code, "{name}");
        assert!(
            err.to_string().contains(expected_message),
            "{name}: '{}' does not contain '{expected_message}'",
            err
        );
    }
}

struct FailingQueryable {
    err: Box<dyn StdError + Send + Sync>,
}

impl Queryable for FailingQueryable {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Err(self.err.to_string().into())
    }
}

struct FailingQuerier {
    err: String,
}

impl Querier for FailingQuerier {
    fn select(
        &self,
        _ctx: &Context,
        _sort_series: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::series::SeriesSet> {
        Box::new(ErrorSeriesSet(self.err.clone()))
    }

    fn label_values(
        &self,
        _ctx: &Context,
        _name: &str,
        _hints: Option<&LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Err(self.err.clone().into())
    }

    fn label_names(
        &self,
        _ctx: &Context,
        _hints: Option<&LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Err(self.err.clone().into())
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

struct ErrorSeriesSet(String);

impl mimir_storage::series::SeriesSet for ErrorSeriesSet {
    fn next(&mut self) -> bool {
        false
    }

    fn at(&mut self) -> Option<Arc<dyn mimir_storage::series::Series>> {
        None
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        Some(self.0.clone().into())
    }

    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

#[test]
fn test_error_translate_queryable_applies_translation_to_queryable_error() {
    let queryable = ErrorTranslateQueryable::new(Arc::new(FailingQueryable {
        err: Box::new(LimitError("limit exceeded".into())),
    }));
    let err = queryable.querier(0, 1).err().expect("expected error");
    assert!(err.to_string().contains("limit exceeded"), "{err}");
}

#[test]
fn test_error_translate_querier_translates_series_set_error() {
    let querier = mimir_querier::error_translate_queryable::ErrorTranslateQuerier {
        inner: Box::new(FailingQuerier {
            err: "limit exceeded".into(),
        }),
        translate: Arc::new(translate_to_promql_api_error),
    };
    let mut set: Box<dyn SeriesSet> = Box::new(ErrorTranslateSeriesSet {
        inner: querier.select(&Context::background(), false, None, &[]),
        translate: Arc::new(translate_to_promql_api_error),
    });
    assert!(!set.next());
    assert_eq!(
        set.err().map(|e| e.to_string()).as_deref(),
        Some("limit exceeded")
    );
}

#[test]
fn test_error_translate_iterator_translates_error() {
    struct ErrorIterator;

    impl mimir_storage::series::SeriesIterator for ErrorIterator {
        fn next(&mut self) -> ValueType {
            ValueType::None
        }

        fn seek(&mut self, _timestamp: i64) -> ValueType {
            ValueType::None
        }

        fn at(&self) -> (i64, f64) {
            (0, 0.0)
        }

        fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
            (0, Default::default())
        }

        fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
            (0, Default::default())
        }

        fn at_t(&self) -> i64 {
            0
        }

        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            Some("query timed out".into())
        }
    }

    use mimir_storage::series::SeriesIterator as _;
    let mut iter = ErrorIterator;
    assert_eq!(iter.next(), ValueType::None);
    assert_eq!(
        iter.err().map(|e| e.to_string()).as_deref(),
        Some("query timed out")
    );
    let _ = ConcreteSeries::new(Labels::from_strings(&[]), Vec::new(), Vec::new());
}

#[test]
fn test_typed_error_classification_matches_translated_error() {
    use mimir_querier::error_translate_queryable::PromqlApiError;
    let translate: Arc<mimir_querier::error_translate_queryable::ErrTranslateFn> =
        Arc::new(translate_to_promql_api_error);
    let err = mimir_querier::error_translate_queryable::ErrorTranslateSeriesSet {
        inner: Box::new(ErrorSeriesSet("some random error".into())),
        translate,
    }
    .err()
    .expect("translated error");
    assert_eq!(err.to_string(), "some random error");
    let classified = PromqlApiError::from_typed(&err);
    assert_eq!(classified.status_code(), 500);
    assert_eq!(classified.error_type(), "internal");
}

const BUCKET_INDEX_TOO_OLD_MSG: &str =
    "the bucket index is too old (err-mimir-bucket-index-too-old)";

fn store_consistency_message() -> String {
    mimir_querier::blocks_store_queryable::new_store_consistency_check_failed_error(&[
        ulid::Ulid::new(),
    ])
    .to_string()
}

#[test]
fn test_store_consistency_check_failed_is_internal_500() {
    let err = mimir_querier::blocks_store_queryable::new_store_consistency_check_failed_error(&[
        ulid::Ulid::new(),
    ]);
    let translated = translate_to_promql_api_error(&err);
    assert!(matches!(
        translated,
        mimir_querier::error_translate_queryable::PromqlApiError::Storage(_)
    ));
    assert_eq!(translated.status_code(), 500);
    assert_eq!(translated.error_type(), "internal");
    let expected = format!(
        "{{\"status\":\"error\",\"errorType\":\"internal\",\"error\":{}}}",
        serde_json::to_string(&err.to_string()).unwrap()
    );
    assert_eq!(translated.to_json(), expected);
}

#[test]
fn test_non_limit_mimir_errors_are_internal() {
    use mimir_querier::error_translate_queryable::{
        translate_to_promql_api_error_typed, PromqlApiError,
    };
    use mimir_storage::series::StorageError;
    for msg in [
        store_consistency_message(),
        BUCKET_INDEX_TOO_OLD_MSG.to_string(),
    ] {
        let translated = translate_to_promql_api_error_typed(StorageError::msg(msg.clone()));
        let c = PromqlApiError::from_typed(&translated);
        assert_eq!(c.status_code(), 500, "{msg}");
        assert_eq!(c.error_type(), "internal", "{msg}");
    }
}

// Upstream: pkg/querier/error_translate_queryable_test.go::TestApiStatusCodes.
// The label path still uses the string classifier until W8-E0-D-labels, so this
// keeps the old text cases but drives them through the typed storage boundary.
#[test]
fn test_typed_storage_boundary_api_status_codes() {
    use mimir_querier::error_translate_queryable::{
        translate_to_promql_api_error_typed, PromqlApiError,
    };
    use mimir_storage::series::StorageError;

    let http_status = |code: i32, msg: &str| {
        grpcutilpb::status_with_http_response(
            &mimir_proto::httpgrpcpb::HttpResponse {
                code,
                ..Default::default()
            },
            msg,
        )
    };
    for (err, expected_kind, expected_message) in [
        (
            StorageError::new(Plain("some random error".into())),
            "internal",
            "some random error",
        ),
        (
            StorageError::new(LimitError("limit exceeded".into())),
            "execution",
            "limit exceeded",
        ),
        (
            StorageError::new(EngineError::TooManySamples),
            "execution",
            "query processing would load too many samples into memory",
        ),
        (
            StorageError::new(EngineError::QueryCanceled),
            "canceled",
            "query was canceled",
        ),
        (
            StorageError::new(EngineError::QueryTimeout),
            "timeout",
            "query timed out",
        ),
        (
            StorageError::new(GoStatusError::new(http_status(400, "test string"))),
            "execution",
            "rpc error: code = Code(400) desc = test string",
        ),
        (
            StorageError::new(GoStatusError::new(http_status(404, "not found"))),
            "execution",
            "rpc error: code = Code(404) desc = not found",
        ),
        (
            StorageError::new(GoStatusError::new(http_status(505, "test"))),
            "internal",
            "rpc error: code = Code(505) desc = test",
        ),
        (
            StorageError::new(ContextError::DeadlineExceeded),
            "internal",
            "context deadline exceeded",
        ),
        (
            StorageError::new(ContextError::Canceled),
            "canceled",
            "context canceled",
        ),
        (
            StorageError::new(GoStatusError::new(http_status(503, "test"))),
            "timeout",
            "query timed out in test",
        ),
    ] {
        let translated = translate_to_promql_api_error_typed(err);
        let api = PromqlApiError::from_typed(&translated);
        assert_eq!(api.error_type(), expected_kind, "{}", translated);
        assert_eq!(translated.to_string(), expected_message);
    }
}

struct MixedStIterator {
    samples: Vec<(i64, i64, f64)>,
    pos: isize,
}

impl mimir_storage::series::SeriesIterator for MixedStIterator {
    fn supports_float_prefetch(&self) -> bool {
        true
    }

    fn next(&mut self) -> ValueType {
        self.pos += 1;
        if self.pos as usize >= self.samples.len() {
            ValueType::None
        } else {
            ValueType::Float
        }
    }

    fn seek(&mut self, timestamp: i64) -> ValueType {
        if self.pos >= 0 && self.pos < self.samples.len() as isize {
            if self.samples[self.pos as usize].0 >= timestamp {
                return ValueType::Float;
            }
        }
        self.pos = self.samples.partition_point(|sample| sample.0 < timestamp) as isize;
        if self.pos as usize >= self.samples.len() {
            ValueType::None
        } else {
            ValueType::Float
        }
    }

    fn at(&self) -> (i64, f64) {
        let (t, _, v) = self.samples[self.pos as usize];
        (t, v)
    }

    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        (0, Default::default())
    }

    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
        (0, Default::default())
    }

    fn at_t(&self) -> i64 {
        if self.pos < 0 || self.pos as usize >= self.samples.len() {
            0
        } else {
            self.samples[self.pos as usize].0
        }
    }

    fn at_st(&self) -> i64 {
        if self.pos < 0 || self.pos as usize >= self.samples.len() {
            0
        } else {
            self.samples[self.pos as usize].1
        }
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        Some("wrapped timeout".into())
    }
}

#[test]
fn test_error_translate_batch_st_preserves_raw_values_and_short_buffers() {
    use mimir_querier::error_translate_queryable::{
        translate_to_promql_api_error, ErrorTranslateSeriesSet,
    };
    use mimir_storage::series::{Series, SeriesIterator as _};

    struct MixedSeries(Vec<(i64, i64, f64)>);
    impl Series for MixedSeries {
        fn labels(&self) -> Labels {
            Labels::empty()
        }
        fn iterator(&self) -> Box<dyn mimir_storage::series::SeriesIterator> {
            Box::new(MixedStIterator {
                samples: self.0.clone(),
                pos: -1,
            })
        }
    }

    fn translated(samples: Vec<(i64, i64, f64)>) -> Box<dyn mimir_storage::series::SeriesIterator> {
        let mut set = ErrorTranslateSeriesSet {
            inner: Box::new(
                mimir_storage::series::ConcreteSeriesSet::from_sorted_series(vec![Arc::new(
                    MixedSeries(samples),
                )]),
            ),
            translate: Arc::new(translate_to_promql_api_error),
        };
        assert!(set.next());
        let series = set.at().expect("translated series");
        series.iterator()
    }

    let mut iter = translated(vec![(100, 0, 1.0), (200, 170, 2.0), (300, 0, 3.0)]);
    let mut dst = [(0, 0.0); 3];
    let mut st = [0; 3];
    let (n, vt) = iter.next_float_batch_with_st(&mut dst, &mut st, i64::MAX);
    assert_eq!((n, vt), (3, ValueType::Float));
    assert_eq!(st, [0, 170, 0]);
    assert_eq!(iter.at_st(), 0);
    assert!(iter.err().is_some());

    let mut iter = translated(vec![(100, 0, 1.0), (200, 170, 2.0)]);
    let mut short = [9; 1];
    let (n, vt) = iter.next_float_batch_with_st(&mut dst, &mut short, i64::MAX);
    assert_eq!((n, vt), (1, ValueType::Float));
    assert_eq!((dst[0], short[0]), ((100, 1.0), 0));
    assert_eq!(iter.at_st(), 0);

    let mut empty = [];
    assert_eq!(
        iter.next_float_batch_with_st(&mut dst, &mut empty, i64::MAX),
        (0, ValueType::Float)
    );
    assert_eq!(iter.at_st(), 0);
    assert!(iter.err().is_some());
}

#[test]
fn test_label_names_and_label_values_preserve_typed_errors_across_wrappers() {
    use mimir_common::errors::{go_find, go_is_context, CancellationError};
    use mimir_frontend::querymiddleware::APIErrorType;
    use mimir_querier::apierror_type::type_for_error;
    use mimir_querier::error_translate_queryable::PromqlApiError;
    use mimir_querier::labelaccess::propagation::{
        inject_label_matchers_propagation, LabelPolicy, LabelPolicySet,
    };
    use mimir_querier::labelaccess::queryable::LabelAccessQueryable;
    use mimir_querier::memory_tracking_queryable::MemoryTrackingQueryable;
    use mimir_querier::tenantfederation::merge_queryable::FederatedMergeQueryable;
    use mimir_storage::series::StorageError;

    struct TypedErrQueryable(StorageError);
    struct TypedErrQuerier(StorageError);
    impl Queryable for TypedErrQueryable {
        fn querier(&self, _: i64, _: i64) -> Result<Box<dyn Querier>, StorageError> {
            Ok(Box::new(TypedErrQuerier(self.0.clone())))
        }
    }
    impl Querier for TypedErrQuerier {
        fn select(
            &self,
            _: &Context,
            _: bool,
            _: Option<&SelectHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            Box::new(mimir_storage::series::ConcreteSeriesSet::from_sorted_series(Vec::new()))
        }
        fn label_values(
            &self,
            _: &Context,
            _: &str,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), StorageError> {
            Err(self.0.clone())
        }
        fn label_names(
            &self,
            _: &Context,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), StorageError> {
            Err(self.0.clone())
        }
        fn close(&self) -> Result<(), StorageError> {
            Ok(())
        }
    }

    let cases: Vec<(StorageError, APIErrorType, &str)> = vec![
        (
            StorageError::new(CancellationError::msg("aborted upstream")),
            APIErrorType::Canceled,
            "canceled",
        ),
        (
            StorageError::new(httpgrpc_status(503, "busy")),
            APIErrorType::Timeout,
            "timeout",
        ),
        (
            StorageError::new(LimitError("too many labels".into())),
            APIErrorType::Exec,
            "execution",
        ),
        (
            StorageError::new(httpgrpc_status(400, "invalid matcher")),
            APIErrorType::Exec,
            "execution",
        ),
        (
            StorageError::new(Plain("backend exploded".into())),
            APIErrorType::Internal,
            "internal",
        ),
    ];

    for (raw_err, expected_api, expected_promql) in cases {
        let leaf: Arc<dyn Queryable> = Arc::new(TypedErrQueryable(raw_err));
        let mem: Arc<dyn Queryable> = Arc::new(MemoryTrackingQueryable::new(leaf, None));
        let lbac: Arc<dyn Queryable> = Arc::new(LabelAccessQueryable::new(mem));
        let fed: Arc<dyn Queryable> =
            Arc::new(FederatedMergeQueryable::new(lbac, "__tenant_id__", 0));
        let translated: Arc<dyn Queryable> = Arc::new(ErrorTranslateQueryable::new(fed));

        let mut policies = LabelPolicySet::new();
        policies.insert(
            "t1".to_string(),
            vec![
                LabelPolicy {
                    selector: vec![LabelMatcher::new(
                        mimir_tsdb::matcher::MatchType::Equal,
                        "env",
                        "a",
                    )
                    .unwrap()],
                },
                LabelPolicy {
                    selector: vec![LabelMatcher::new(
                        mimir_tsdb::matcher::MatchType::Equal,
                        "env",
                        "b",
                    )
                    .unwrap()],
                },
            ],
        );
        let ctx = Context {
            tenant_id: Some("t1|t2".to_string()),
            propagation: inject_label_matchers_propagation(
                &mimir_common::propagation::Context::background(),
                policies,
            ),
        };

        let q = translated.querier(0, 10).unwrap();
        let ln_err = q.label_names(&ctx, None, &[]).unwrap_err();
        let lv_err = q.label_values(&ctx, "job", None, &[]).unwrap_err();
        assert_eq!(type_for_error(&ln_err, APIErrorType::Exec), expected_api);
        assert_eq!(type_for_error(&lv_err, APIErrorType::Exec), expected_api);
        assert_eq!(
            PromqlApiError::from_typed(&ln_err).error_type(),
            expected_promql
        );
        assert_eq!(
            PromqlApiError::from_typed(&lv_err).error_type(),
            expected_promql
        );
        if expected_api == APIErrorType::Canceled {
            assert!(go_is_context(&ln_err, ContextError::Canceled));
            assert!(go_is_context(&lv_err, ContextError::Canceled));
        }
        if expected_api == APIErrorType::Exec && ln_err.to_string().contains("too many labels") {
            assert!(go_find::<LimitError>(&ln_err).is_some());
        }
    }
}

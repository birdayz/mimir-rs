//! W9-C2: Go-oracle conformance for typed `label_names`, `label_values`,
//! `SearchResultSet`, `mimir_streamingpromql` `source_error`, and `mimir_cmd::api_error`.

use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::sync::Arc;

use mimir_cmd::api_error::{
    type_for_error as cmd_type_for_error, ApiError as CmdApiError, ErrorType as CmdErrorType,
    PromqlErrQueryCanceled, PromqlErrQueryTimeout, PromqlErrStorage,
};
use mimir_common::errors::{
    CancellationError, ContextError, DeadlineCauseError, PlainError, WrappedError,
};
use mimir_config::limits::LimitError;
use mimir_conformance::oracle::{invoke_oracle, QuerierErrorTypeResponse};
use mimir_frontend::querymiddleware::APIErrorType;
use mimir_proto::cortexpb::{ErrorCause, ErrorDetails as CortexErrorDetails, QueryErrorType};
use mimir_proto::grpcutilpb;
use mimir_proto::httpgrpcpb::HttpResponse;
use mimir_querier::apierror_type::{error_type_for_error, type_for_error};
use mimir_querier::error_translate_queryable::{
    translate_to_promql_api_error_typed, ErrorTranslateQueryable, PromqlApiError,
};
use mimir_querier::labelaccess::propagation::{
    inject_label_matchers_propagation, LabelPolicy, LabelPolicySet,
};
use mimir_querier::labelaccess::queryable::LabelAccessQueryable;
use mimir_querier::memory_tracking_queryable::MemoryTrackingQueryable;
use mimir_querier::tenantfederation::merge_queryable::FederatedMergeQueryable;
use mimir_storage::lazyquery::{
    merge_search_result_sets, new_err_search_result_set, new_search_result_set_from_slice,
    Annotations, ConcurrentSearchResultSet, Context as LazyContext, LabelHints, Querier, Queryable,
    SearchHints, SearchParams, SearchQuerier, SearchResult, SearchResultSet, SelectHints,
};
use mimir_storage::series::{SeriesSet, StorageError};
use mimir_streamingpromql::operators::selectors::{Storage, StorageQuerier, StorageSeriesSet};
use mimir_streamingpromql::{Engine, EngineOptions, QueryLimits};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
struct Node {
    kind: String,
    #[serde(default)]
    msg: String,
    #[serde(default)]
    code: i32,
    #[serde(default)]
    causes: Vec<String>,
    #[serde(default)]
    ctx_err: String,
    #[serde(default)]
    api_type: String,
    #[serde(default)]
    inner: Option<Box<Node>>,
}

#[derive(Debug, Clone, Serialize)]
struct OracleCase {
    name: String,
    fallback: String,
    err: Node,
}

#[derive(Debug, Serialize)]
struct OracleRequest {
    cases: Vec<OracleCase>,
}

fn node(kind: &str) -> Node {
    Node {
        kind: kind.to_string(),
        msg: String::new(),
        code: 0,
        causes: Vec::new(),
        ctx_err: String::new(),
        api_type: String::new(),
        inner: None,
    }
}

fn msg(kind: &str, text: &str) -> Node {
    Node {
        msg: text.to_string(),
        ..node(kind)
    }
}

fn inner(kind: &str, child: Node) -> Node {
    Node {
        inner: Some(Box::new(child)),
        ..node(kind)
    }
}

fn translate(child: Node) -> Node {
    inner("translate", child)
}

fn httpgrpc(code: i32, text: &str) -> Node {
    Node {
        code,
        msg: text.to_string(),
        ..node("httpgrpc")
    }
}

fn httpgrpc_status(code: i32, message: &str) -> tonic::Status {
    grpcutilpb::status_with_http_response(
        &HttpResponse {
            code,
            headers: Vec::new(),
            body: message.as_bytes().to_vec().into(),
        },
        message,
    )
}

struct TypedErrQueryable(StorageError);
struct TypedErrQuerier(StorageError);

impl Queryable for TypedErrQueryable {
    fn querier(&self, _: i64, _: i64) -> Result<Box<dyn Querier>, StorageError> {
        Ok(Box::new(TypedErrQuerier(self.0.clone())))
    }
}

impl SearchQuerier for TypedErrQuerier {
    fn search_label_names(
        &self,
        _: &LazyContext,
        _: Option<&SearchParams>,
        _: Option<&SearchHints>,
        _: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        new_err_search_result_set(self.0.clone())
    }

    fn search_label_values(
        &self,
        _: &LazyContext,
        _: &str,
        _: Option<&SearchParams>,
        _: Option<&SearchHints>,
        _: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        new_err_search_result_set(self.0.clone())
    }
}

impl Querier for TypedErrQuerier {
    fn as_search_querier(&self) -> Option<&dyn SearchQuerier> {
        Some(self)
    }

    fn select(
        &self,
        _: &LazyContext,
        _: bool,
        _: Option<&SelectHints>,
        _: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        struct ErrSet(StorageError);
        impl SeriesSet for ErrSet {
            fn next(&mut self) -> bool {
                false
            }
            fn at(&mut self) -> Option<Arc<dyn mimir_storage::series::Series>> {
                None
            }
            fn err(&self) -> Option<StorageError> {
                Some(self.0.clone())
            }
            fn warnings(&self) -> Annotations {
                Annotations::new()
            }
        }
        Box::new(ErrSet(self.0.clone()))
    }

    fn label_values(
        &self,
        _: &LazyContext,
        _: &str,
        _: Option<&LabelHints>,
        _: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), StorageError> {
        Err(self.0.clone())
    }

    fn label_names(
        &self,
        _: &LazyContext,
        _: Option<&LabelHints>,
        _: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), StorageError> {
        Err(self.0.clone())
    }

    fn close(&self) -> Result<(), StorageError> {
        Ok(())
    }
}

struct StreamingBridgeStorage {
    inner: Arc<dyn Queryable>,
    tenant: String,
    propagation: mimir_common::propagation::Context,
}

struct StreamingBridgeQuerier {
    inner: Box<dyn Querier>,
    tenant: String,
    propagation: mimir_common::propagation::Context,
}

struct StreamingBridgeSeriesSet {
    inner: Box<dyn SeriesSet>,
}

impl Storage for StreamingBridgeStorage {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn StorageQuerier>, mimir_streamingpromql::types::Error> {
        let inner = self
            .inner
            .querier(mint, maxt)
            .map_err(|e| mimir_streamingpromql::types::Error::Storage(Arc::new(e)))?;
        Ok(Box::new(StreamingBridgeQuerier {
            inner,
            tenant: self.tenant.clone(),
            propagation: self.propagation.clone(),
        }))
    }
}

impl StorageQuerier for StreamingBridgeQuerier {
    fn select(
        &mut self,
        _hints: &mimir_streamingpromql::operators::selectors::SelectHints,
        matchers: &[LabelMatcher],
    ) -> Result<Box<dyn StorageSeriesSet>, mimir_streamingpromql::types::Error> {
        let ctx = LazyContext {
            tenant_id: Some(self.tenant.clone()),
            propagation: self.propagation.clone(),
        };
        let set = self.inner.select(&ctx, false, None, matchers);
        if let Some(err) = set.err() {
            return Err(mimir_streamingpromql::types::Error::Storage(Arc::new(err)));
        }
        Ok(Box::new(StreamingBridgeSeriesSet { inner: set }))
    }

    fn close(&mut self) -> Result<(), mimir_streamingpromql::types::Error> {
        self.inner
            .close()
            .map_err(|e| mimir_streamingpromql::types::Error::Storage(Arc::new(e)))
    }
}

impl StorageSeriesSet for StreamingBridgeSeriesSet {
    fn next(&mut self) -> bool {
        self.inner.next()
    }
    fn at(&self) -> Option<Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>> {
        None
    }
    fn err(&self) -> Option<mimir_streamingpromql::types::Error> {
        self.inner
            .err()
            .map(|e| mimir_streamingpromql::types::Error::Storage(Arc::new(e)))
    }
}

#[test]
fn label_names_label_values_search_and_streaming_match_go_error_type_oracle() {
    let busy_status = grpcutilpb::status_with_cortex_error_details(
        tonic::Code::Unavailable,
        "busy",
        &CortexErrorDetails {
            cause: ErrorCause::TooBusy as i32,
            ..Default::default()
        },
    );

    let cases: Vec<(&str, StorageError, Node)> = vec![
        (
            "canceled",
            StorageError::new(CancellationError::msg("aborted upstream")),
            translate(inner("cancellation", msg("plain", "aborted upstream"))),
        ),
        (
            "deadline_storage",
            StorageError::new(DeadlineCauseError {
                suffix: "query timed out",
            }),
            translate(msg("deadline_cause", "query timed out")),
        ),
        (
            "http_503",
            StorageError::new(httpgrpc_status(503, "overloaded")),
            translate(httpgrpc(503, "overloaded")),
        ),
        (
            "too_busy",
            StorageError::new(busy_status),
            translate(Node {
                code: tonic::Code::Unavailable as i32,
                causes: vec!["ERROR_CAUSE_TOO_BUSY".to_string()],
                ..msg("grpc_status", "busy")
            }),
        ),
        (
            "limit",
            StorageError::new(LimitError("max labels".into())),
            translate(msg("limit", "max labels")),
        ),
        (
            "http_422",
            StorageError::new(httpgrpc_status(422, "bad selector")),
            translate(httpgrpc(422, "bad selector")),
        ),
        (
            "plain_internal",
            StorageError::new(PlainError::new("store crashed")),
            translate(msg("plain", "store crashed")),
        ),
    ];

    let req = OracleRequest {
        cases: cases
            .iter()
            .map(|(name, _, err)| OracleCase {
                name: (*name).to_string(),
                fallback: "execution".to_string(),
                err: err.clone(),
            })
            .collect(),
    };
    let resp: QuerierErrorTypeResponse =
        invoke_oracle("querier-error-type", &req).expect("querier-error-type oracle");
    let by_name: BTreeMap<String, _> = resp
        .results
        .into_iter()
        .map(|r| (r.name.clone(), r))
        .collect();

    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();

    for (name, raw_err, _) in &cases {
        let oracle = &by_name[*name];

        let leaf: Arc<dyn Queryable> = Arc::new(TypedErrQueryable(raw_err.clone()));
        let mem: Arc<dyn Queryable> = Arc::new(MemoryTrackingQueryable::new(leaf, None));
        let lbac: Arc<dyn Queryable> = Arc::new(LabelAccessQueryable::new(mem));
        let fed: Arc<dyn Queryable> =
            Arc::new(FederatedMergeQueryable::new(lbac, "__tenant_id__", 0));
        let translated: Arc<dyn Queryable> = Arc::new(ErrorTranslateQueryable::new(fed));
        let mut policies = LabelPolicySet::new();
        policies.insert(
            "t1",
            vec![
                LabelPolicy {
                    selector: vec![LabelMatcher::new(MatchType::Equal, "env", "a").unwrap()],
                },
                LabelPolicy {
                    selector: vec![LabelMatcher::new(MatchType::Equal, "env", "b").unwrap()],
                },
            ],
        );
        let ctx = LazyContext {
            tenant_id: Some("t1|t2".to_string()),
            propagation: inject_label_matchers_propagation(
                &mimir_common::propagation::Context::background(),
                policies,
            ),
        };

        let q = translated.querier(0, 10).unwrap();
        let ln_err = q.label_names(&ctx, None, &[]).unwrap_err();
        let lv_err = q.label_values(&ctx, "job", None, &[]).unwrap_err();
        assert_eq!(
            error_type_for_error(&ln_err, APIErrorType::Exec).go_string(),
            oracle.query_error_type,
            "{name} label_names"
        );
        assert_eq!(
            error_type_for_error(&lv_err, APIErrorType::Exec).go_string(),
            oracle.query_error_type,
            "{name} label_values"
        );

        // SearchResultSet through ConcurrentSearchResultSet + merge_search_result_sets + translate_to_promql_api_error_typed
        let leaf_search = TypedErrQuerier(raw_err.clone());
        let rs = leaf_search.search_label_names(&ctx, None, None, &[]);
        let conc = Box::new(ConcurrentSearchResultSet::new(rs, 4));
        let merged = merge_search_result_sets(
            vec![
                new_search_result_set_from_slice(
                    vec![SearchResult {
                        value: "ok".into(),
                        score: 1.0,
                        metadata: None,
                    }],
                    Annotations::new(),
                ),
                conc,
            ],
            None,
        );
        while merged.next() {}
        let search_err = translate_to_promql_api_error_typed(merged.err().unwrap());
        assert_eq!(
            error_type_for_error(&search_err, APIErrorType::Exec).go_string(),
            oracle.query_error_type,
            "{name} SearchResultSet"
        );

        // StreamingStorage + mimir-streamingpromql Query::exec().source_error
        let storage: Arc<dyn Storage> = Arc::new(StreamingBridgeStorage {
            inner: Arc::clone(&translated),
            tenant: "t1".to_string(),
            propagation: ctx.propagation.clone(),
        });
        let mut query = engine.new_instant_query(storage, "up", 100).unwrap();
        let result = query.exec();
        let source_err = result.source_error.expect("source_error");
        assert_eq!(
            error_type_for_error(&source_err, APIErrorType::Exec).go_string(),
            oracle.query_error_type,
            "{name} streaming source_error"
        );
        let _ = PromqlApiError::from_typed(&ln_err);
    }
}

#[test]
fn cmd_api_error_type_for_error_matches_querier_type_for_error_and_oracle() {
    let cases: Vec<(&str, Box<dyn StdError + Send + Sync>, CmdErrorType, Node)> = vec![
        (
            "plain",
            Box::new(PlainError::new("boom")),
            CmdErrorType::NotAcceptable,
            msg("plain", "boom"),
        ),
        (
            "canceled",
            Box::new(ContextError::Canceled),
            CmdErrorType::Canceled,
            node("context_canceled"),
        ),
        (
            "deadline",
            Box::new(ContextError::DeadlineExceeded),
            CmdErrorType::Timeout,
            node("deadline_exceeded"),
        ),
        (
            "promql_storage",
            Box::new(PromqlErrStorage::new(PlainError::new("disk"))),
            CmdErrorType::Internal,
            inner("promql_storage", msg("plain", "disk")),
        ),
        (
            "promql_canceled",
            Box::new(PromqlErrQueryCanceled("stop".into())),
            CmdErrorType::Canceled,
            msg("promql_query_canceled", "stop"),
        ),
        (
            "promql_timeout",
            Box::new(PromqlErrQueryTimeout("slow".into())),
            CmdErrorType::Timeout,
            msg("promql_query_timeout", "slow"),
        ),
        (
            "grpc_invalid_arg",
            Box::new(tonic::Status::invalid_argument("bad")),
            CmdErrorType::BadData,
            Node {
                code: tonic::Code::InvalidArgument as i32,
                ..msg("grpc_status", "bad")
            },
        ),
        (
            "grpc_too_large",
            Box::new(tonic::Status::resource_exhausted(
                "trying to send message larger than max (112 vs. 100)",
            )),
            CmdErrorType::TooLargeEntry,
            Node {
                code: tonic::Code::ResourceExhausted as i32,
                ..msg(
                    "grpc_status",
                    "trying to send message larger than max (112 vs. 100)",
                )
            },
        ),
    ];

    let req = OracleRequest {
        cases: cases
            .iter()
            .map(|(name, _, _, err)| OracleCase {
                name: (*name).to_string(),
                fallback: "not_acceptable".to_string(),
                err: err.clone(),
            })
            .collect(),
    };
    let resp: QuerierErrorTypeResponse =
        invoke_oracle("querier-error-type", &req).expect("querier-error-type oracle");
    let by_name: BTreeMap<String, _> = resp
        .results
        .into_iter()
        .map(|r| (r.name.clone(), r))
        .collect();

    for (name, err, expected, _) in &cases {
        let got = cmd_type_for_error(err.as_ref(), CmdErrorType::NotAcceptable);
        assert_eq!(got, *expected, "{name}");
        let wrapped = WrappedError::new("outer", PlainError::new(err.to_string()));
        let _ = &wrapped;
        assert_eq!(
            type_for_error(err.as_ref(), APIErrorType::NotAcceptable).as_str(),
            got.as_str(),
            "{name} delegates to querier::apierror_type"
        );
        let expected_qet =
            QueryErrorType::from_api_error_type(got.as_str()).unwrap_or(QueryErrorType::Internal);
        assert_eq!(
            expected_qet.go_string(),
            by_name[*name].query_error_type,
            "{name} matches oracle"
        );
    }

    let api_err = CmdApiError::new(CmdErrorType::NotAcceptable, "nope");
    assert_eq!(
        cmd_type_for_error(&api_err, CmdErrorType::Internal),
        CmdErrorType::NotAcceptable
    );
}

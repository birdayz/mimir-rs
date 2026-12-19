//! store-gateway module (pkg/mimir/modules.go initStoreGateway,
//! pkg/api/api.go RegisterStoreGateway).

#![allow(
    clippy::field_reassign_with_default,
    clippy::type_complexity,
    clippy::result_large_err
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use axum::extract::{Path as AxumPath, RawQuery, Request};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use mimir_common::logging::Logger;
use mimir_common::services::{Service, State};
use mimir_config::{MimirConfig, Overrides};
use mimir_proto::storepb::{
    LabelNamesRequest, LabelNamesResponse, LabelValuesRequest, LabelValuesResponse,
    SearchLabelNamesRequest, SearchLabelValuesRequest, SearchResultBatch, SeriesRequest,
};
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::kv::multi::runtime_config_provider;
use mimir_ring::kv::{
    build_kv_client_with_multi_config_provider, registerer_with_kv_name, Registerer,
};
use mimir_ring::ring::http::{RingPageHandler, StatusPageConfig};
use mimir_ring::ring::model::ring_desc_codec;
use mimir_storage::BucketClient;
use mimir_storegateway::bucket_stores::{
    get_user_id_from_grpc_context, map_label_error, SeriesResponseStream,
    GRPC_CONTEXT_METADATA_BUCKET_INDEX_UPDATED_AT, GRPC_CONTEXT_METADATA_TENANT_ID,
};
use mimir_storegateway::gateway::{new_store_gateway, Config, StoreGateway};
use prometheus::Registry;

use crate::modules::ModuleStates;
use crate::targets::{
    extra_bool, extra_duration, extra_i64, extra_str, module_failure_listener, start_service,
    stop_service,
};

pub(crate) struct StoreGatewayModule {
    pub gateway: Arc<StoreGateway>,
    pub service: Arc<dyn Service>,
}

pub(crate) fn config(cfg: &MimirConfig, overrides: &Overrides) -> Result<Config> {
    let mut c = Config::default();
    let ring = &mut c.sharding_ring;
    let kv = kv_store_config_csv(cfg, "store_gateway", &["sharding_ring"])?;
    ring.kvstore = mimir_storegateway::gateway_ring::KVStoreConfig {
        store: kv.store,
        prefix: kv.prefix,
        consul: kv.consul,
        etcd: kv.etcd,
        multi: kv.multi,
    };
    ring.replication_factor = extra_i64(
        cfg,
        &["store_gateway", "sharding_ring", "replication_factor"],
        "store-gateway.sharding-ring.replication-factor",
        3,
    );
    ring.tokens_file_path = extra_str(
        cfg,
        &["store_gateway", "sharding_ring", "tokens_file_path"],
        "store-gateway.sharding-ring.tokens-file-path",
        "",
    );
    ring.num_tokens = extra_i64(
        cfg,
        &["store_gateway", "sharding_ring", "num_tokens"],
        "store-gateway.sharding-ring.num-tokens",
        512,
    );
    ring.instance_id = extra_str(
        cfg,
        &["store_gateway", "sharding_ring", "instance_id"],
        "store-gateway.sharding-ring.instance-id",
        &mimir_config::ingester::default_hostname(),
    );
    ring.instance_interface_names = effective_string_list(
        cfg,
        &["store_gateway", "sharding_ring", "instance_interface_names"],
    )
    .map_err(|e| anyhow!("store-gateway init: {e}"))?;
    ring.instance_enable_ipv6 = extra_bool(
        cfg,
        &["store_gateway", "sharding_ring", "instance_enable_ipv6"],
        "store-gateway.sharding-ring.instance-enable-ipv6",
        false,
    );
    ring.auto_forget_enabled = extra_bool(
        cfg,
        &["store_gateway", "sharding_ring", "auto_forget_enabled"],
        "store-gateway.sharding-ring.auto-forget-enabled",
        true,
    );
    ring.instance_addr = extra_str(
        cfg,
        &["store_gateway", "sharding_ring", "instance_addr"],
        "store-gateway.sharding-ring.instance-addr",
        "",
    );
    ring.instance_port = extra_i64(
        cfg,
        &["store_gateway", "sharding_ring", "instance_port"],
        "store-gateway.sharding-ring.instance-port",
        0,
    );
    ring.instance_availability_zone = extra_str(
        cfg,
        &[
            "store_gateway",
            "sharding_ring",
            "instance_availability_zone",
        ],
        "store-gateway.sharding-ring.instance-availability-zone",
        "",
    );
    ring.heartbeat_period = extra_duration(
        cfg,
        &["store_gateway", "sharding_ring", "heartbeat_period"],
        "store-gateway.sharding-ring.heartbeat-period",
        Duration::from_secs(15),
    );
    ring.heartbeat_timeout = extra_duration(
        cfg,
        &["store_gateway", "sharding_ring", "heartbeat_timeout"],
        "store-gateway.sharding-ring.heartbeat-timeout",
        Duration::from_secs(60),
    );
    ring.auto_forget_unhealthy_periods = extra_i64(
        cfg,
        &[
            "store_gateway",
            "sharding_ring",
            "auto_forget_unhealthy_periods",
        ],
        "store-gateway.sharding-ring.auto-forget-unhealthy-periods",
        10,
    );
    ring.unregister_on_shutdown = extra_bool(
        cfg,
        &["store_gateway", "sharding_ring", "unregister_on_shutdown"],
        "store-gateway.sharding-ring.unregister-on-shutdown",
        true,
    );
    ring.zone_awareness_enabled = extra_bool(
        cfg,
        &["store_gateway", "sharding_ring", "zone_awareness_enabled"],
        "store-gateway.sharding-ring.zone-awareness-enabled",
        false,
    );
    ring.excluded_zones = extra_str(
        cfg,
        &["store_gateway", "sharding_ring", "excluded_zones"],
        "store-gateway.sharding-ring.excluded-zones",
        "",
    )
    .split(',')
    .filter(|s| !s.is_empty())
    .map(str::to_string)
    .collect();
    ring.wait_stability_min_duration = extra_duration(
        cfg,
        &[
            "store_gateway",
            "sharding_ring",
            "wait_stability_min_duration",
        ],
        "store-gateway.sharding-ring.wait-stability-min-duration",
        Duration::ZERO,
    );
    ring.wait_stability_max_duration = extra_duration(
        cfg,
        &[
            "store_gateway",
            "sharding_ring",
            "wait_stability_max_duration",
        ],
        "store-gateway.sharding-ring.wait-stability-max-duration",
        Duration::from_secs(5 * 60),
    );
    ring.listen_port = cfg.server.grpc_listen_port;
    c.enabled_tenants = extra_str(
        cfg,
        &["store_gateway", "enabled_tenants"],
        "store-gateway.enabled-tenants",
        "",
    )
    .split(',')
    .filter(|s| !s.is_empty())
    .map(str::to_string)
    .collect();
    c.disabled_tenants = extra_str(
        cfg,
        &["store_gateway", "disabled_tenants"],
        "store-gateway.disabled-tenants",
        "",
    )
    .split(',')
    .filter(|s| !s.is_empty())
    .map(str::to_string)
    .collect();
    c.read_compartment_id = extra_i64(
        cfg,
        &["store_gateway", "read_compartment_id"],
        "store-gateway.read-compartment-id",
        0,
    );
    c.dynamic_replication.enabled = extra_bool(
        cfg,
        &["store_gateway", "dynamic_replication", "enabled"],
        "store-gateway.dynamic-replication.enabled",
        false,
    );
    c.dynamic_replication.max_time_threshold = extra_duration(
        cfg,
        &["store_gateway", "dynamic_replication", "max_time_threshold"],
        "store-gateway.dynamic-replication.max-time-threshold",
        Duration::from_secs(25 * 3600),
    );
    c.dynamic_replication.multiple = extra_i64(
        cfg,
        &["store_gateway", "dynamic_replication", "multiple"],
        "store-gateway.dynamic-replication.multiple",
        5,
    );
    c.compartments = cfg.compartments.clone();
    c.validate(&overrides.defaults())
        .map_err(|e| anyhow!("store-gateway init: {e}"))?;
    Ok(c)
}

/// Effective `[]string` config value (schema default, YAML list, repeated CLI flag), as Go's
/// `flagext.StringSlice` fields such as `instance_interface_names` load it.
/// flagext.StringSliceCSV: CLI values arrive as one comma-joined element.
pub(crate) fn split_csv_items(items: Vec<String>) -> Vec<String> {
    items
        .into_iter()
        .flat_map(|s| s.split(',').map(str::to_string).collect::<Vec<_>>())
        .filter(|s| !s.is_empty())
        .collect()
}

/// `kv_store_config` with the etcd endpoints split like flagext.StringSliceCSV.
pub(crate) fn kv_store_config_csv(
    cfg: &MimirConfig,
    section: &str,
    path: &[&str],
) -> Result<mimir_config::ingester::KVStoreConfig> {
    let mut kv = crate::targets::kv_store_config(cfg, section, path)?;
    kv.etcd.endpoints = split_csv_items(std::mem::take(&mut kv.etcd.endpoints));
    Ok(kv)
}

pub(crate) fn effective_string_list(cfg: &MimirConfig, path: &[&str]) -> Result<Vec<String>> {
    let (section, rest) = path
        .split_first()
        .ok_or_else(|| anyhow!("empty config path"))?;
    let mut cur = cfg
        .effective_section_value_unmasked(section)
        .map_err(|e| anyhow!("{e}"))?;
    for key in rest {
        cur = match cur.get(*key) {
            Some(v) => v.clone(),
            None => return Ok(Vec::new()),
        };
    }
    match cur {
        serde_yaml::Value::Null => Ok(Vec::new()),
        serde_yaml::Value::Sequence(items) => items
            .into_iter()
            .map(|item| match item {
                serde_yaml::Value::String(s) => Ok(s),
                other => Err(anyhow!(
                    "{}: expected a list of strings, got {other:?}",
                    path.join(".")
                )),
            })
            .collect(),
        other => Err(anyhow!(
            "{}: expected a list of strings, got {other:?}",
            path.join(".")
        )),
    }
}

pub(crate) fn init(
    cfg: &MimirConfig,
    overrides: Overrides,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    _logger: Arc<dyn Logger>,
    registry: &Registry,
) -> Result<StoreGatewayModule> {
    let gateway_cfg = config(cfg, &overrides)?;
    let kv_cfg: mimir_config::ingester::KVStoreConfig = (&gateway_cfg.sharding_ring.kvstore).into();
    let kv = build_kv_client_with_multi_config_provider(
        &kv_cfg,
        ring_desc_codec(),
        memberlist,
        registerer_with_kv_name(
            Some(&Registerer::new(registry).wrap_with_prefix("cortex_")),
            "store-gateway-ring",
        )
        .as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .context("creating store-gateway ring KV client")?;
    let bucket = Arc::new(
        BucketClient::new_client(&cfg.blocks_storage.bucket, "store-gateway", Some(registry))
            .context("creating store-gateway bucket client")?,
    );
    let gateway = new_store_gateway(
        gateway_cfg,
        cfg.blocks_storage.clone(),
        bucket,
        kv,
        Arc::new(overrides),
        None,
        Some(registry),
        None,
    )
    .map_err(|e| anyhow!("store-gateway init: {e}"))?;
    let service = gateway.service();
    Ok(StoreGatewayModule { gateway, service })
}

pub(crate) async fn start(
    module: &StoreGatewayModule,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    modules.add("store-gateway", {
        let svc = Arc::clone(&module.service);
        Arc::new(move || svc.state())
    });
    start_service(logger, "store-gateway", &module.service).await?;
    module_failure_listener(
        &module.service,
        "store-gateway".to_string(),
        module_failed_tx,
    );
    Ok(())
}

pub(crate) async fn stop(module: &StoreGatewayModule, logger: &dyn Logger) {
    stop_service(logger, "store-gateway", &module.service).await;
}

pub(crate) fn index_links(_module: &StoreGatewayModule) -> Vec<crate::http::IndexPageLink> {
    vec![
        crate::http::IndexPageLink {
            desc: "Ring status".to_string(),
            path: "store-gateway/ring".to_string(),
            dangerous: false,
        },
        crate::http::IndexPageLink {
            desc: "Tenants & Blocks".to_string(),
            path: "store-gateway/tenants".to_string(),
            dangerous: false,
        },
    ]
}

fn accept(headers: &HeaderMap) -> &str {
    headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

fn text_response(status: u16, body: String, content_type: &str) -> Response {
    let mut resp = Response::new(axum::body::Body::from(body));
    *resp.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    if let Ok(value) = header::HeaderValue::from_str(content_type) {
        resp.headers_mut().insert(header::CONTENT_TYPE, value);
    }
    resp
}

pub(crate) fn router(module: &StoreGatewayModule) -> Router {
    let ring_get = {
        let gateway = Arc::clone(&module.gateway);
        move |headers: HeaderMap, RawQuery(query): RawQuery| {
            let gateway = Arc::clone(&gateway);
            async move {
                let accept = accept(&headers);
                // Go: RingHandler delegates to the ring's ServeHTTP when running (dskit
                // RingPageHandler), and only renders the store-gateway template while
                // the gateway is not Running.
                if gateway.state() == State::Running {
                    let access: Arc<dyn mimir_ring::ring::http::RingAccess> = gateway.ring.clone();
                    let handler = RingPageHandler::new(
                        access,
                        gateway.gateway_cfg.sharding_ring.heartbeat_timeout,
                        StatusPageConfig::default(),
                    );
                    return handler.handle_get(&headers, query.as_deref()).await;
                }
                let page = gateway.ring_handler(accept);
                text_response(page.status, page.body, "text/html; charset=utf-8")
            }
        }
    };
    let ring_post = {
        let gateway = Arc::clone(&module.gateway);
        move |req: Request| {
            let gateway = Arc::clone(&gateway);
            async move {
                let access: Arc<dyn mimir_ring::ring::http::RingAccess> = gateway.ring.clone();
                let handler = RingPageHandler::new(
                    access,
                    gateway.gateway_cfg.sharding_ring.heartbeat_timeout,
                    StatusPageConfig::default(),
                );
                handler.handle_post(req).await
            }
        }
    };
    let tenants = {
        let gateway = Arc::clone(&module.gateway);
        move |headers: HeaderMap| {
            let gateway = Arc::clone(&gateway);
            async move {
                let (status, content_type, body) = gateway.tenants_handler(accept(&headers));
                text_response(status, body, &content_type)
            }
        }
    };
    let blocks = {
        let gateway = Arc::clone(&module.gateway);
        move |AxumPath(tenant): AxumPath<String>, RawQuery(query): RawQuery, headers: HeaderMap| {
            let gateway = Arc::clone(&gateway);
            async move {
                let (status, content_type, body) = gateway.blocks_handler(
                    &tenant,
                    query.as_deref().unwrap_or(""),
                    accept(&headers),
                );
                text_response(status, body, &content_type)
            }
        }
    };
    let prepare = {
        let gateway = Arc::clone(&module.gateway);
        move |req: Request| {
            let gateway = Arc::clone(&gateway);
            async move {
                let resp = gateway.prepare_shutdown_handler(req.method().as_str());
                text_response(resp.status, resp.body, "text/plain; charset=utf-8")
            }
        }
    };
    Router::new()
        .route("/store-gateway/ring", get(ring_get).post(ring_post))
        .route("/store-gateway/tenants", get(tenants))
        .route("/store-gateway/tenant/:tenant/blocks", get(blocks))
        .route(
            "/store-gateway/prepare-shutdown",
            get(prepare.clone()).post(prepare.clone()).delete(prepare),
        )
}

pub(crate) struct StoreGatewayGrpc {
    gateway: Arc<StoreGateway>,
}

pub(crate) fn store_gateway_server(module: &StoreGatewayModule) -> StoreGatewayGrpc {
    StoreGatewayGrpc {
        gateway: Arc::clone(&module.gateway),
    }
}

fn bucket_index_updated_at_from_metadata<T>(request: &tonic::Request<T>) -> Vec<String> {
    request
        .metadata()
        .get_all(GRPC_CONTEXT_METADATA_BUCKET_INDEX_UPDATED_AT)
        .iter()
        .filter_map(|v| v.to_str().ok().map(str::to_string))
        .collect()
}

fn tenant_from_metadata<T>(request: &tonic::Request<T>) -> Result<String, tonic::Status> {
    let values: Vec<String> = request
        .metadata()
        .get_all(GRPC_CONTEXT_METADATA_TENANT_ID)
        .iter()
        .filter_map(|v| v.to_str().ok().map(str::to_string))
        .collect();
    let tenant = get_user_id_from_grpc_context(&values);
    if tenant.is_empty() {
        return Err(tonic::Status::unknown("no userID"));
    }
    Ok(tenant)
}

struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

async fn blocking_unless_canceled<T, F>(job: F) -> Result<T, tonic::Status>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, tonic::Status> + Send + 'static,
{
    blocking_cancelable(move |_| job()).await
}

async fn blocking_cancelable<T, F>(job: F) -> Result<T, tonic::Status>
where
    T: Send + 'static,
    F: FnOnce(&(dyn Fn() -> bool + Sync)) -> Result<T, tonic::Status> + Send + 'static,
{
    let canceled = Arc::new(AtomicBool::new(false));
    let _guard = CancelOnDrop(Arc::clone(&canceled));
    tokio::task::spawn_blocking(move || {
        if canceled.load(Ordering::Acquire) {
            return Err(tonic::Status::cancelled("request canceled"));
        }
        job(&|| canceled.load(Ordering::Acquire))
    })
    .await
    .map_err(|err| tonic::Status::internal(err.to_string()))?
}

type SearchStream = std::pin::Pin<
    Box<dyn tokio_stream::Stream<Item = Result<SearchResultBatch, tonic::Status>> + Send + 'static>,
>;

#[async_trait::async_trait]
impl mimir_proto::storegatewaypb::store_gateway_server::StoreGateway for StoreGatewayGrpc {
    async fn label_names(
        &self,
        request: tonic::Request<LabelNamesRequest>,
    ) -> Result<tonic::Response<LabelNamesResponse>, tonic::Status> {
        let tenant = tenant_from_metadata(&request)?;
        let bucket_index_updated_at = bucket_index_updated_at_from_metadata(&request);
        let stores = Arc::clone(&self.gateway.stores);
        let req = request.into_inner();
        blocking_unless_canceled(move || {
            stores
                .label_names_with_metadata(&tenant, &req, &bucket_index_updated_at)
                .map_err(|err| map_label_error(&err))
        })
        .await
        .map(tonic::Response::new)
    }

    async fn label_values(
        &self,
        request: tonic::Request<LabelValuesRequest>,
    ) -> Result<tonic::Response<LabelValuesResponse>, tonic::Status> {
        let tenant = tenant_from_metadata(&request)?;
        let bucket_index_updated_at = bucket_index_updated_at_from_metadata(&request);
        let stores = Arc::clone(&self.gateway.stores);
        let req = request.into_inner();
        blocking_unless_canceled(move || {
            stores
                .label_values_with_metadata(&tenant, &req, &bucket_index_updated_at)
                .map_err(|err| map_label_error(&err))
        })
        .await
        .map(tonic::Response::new)
    }

    type SeriesStream = SeriesResponseStream;

    async fn series(
        &self,
        request: tonic::Request<SeriesRequest>,
    ) -> Result<tonic::Response<Self::SeriesStream>, tonic::Status> {
        let tenant = tenant_from_metadata(&request)?;
        let bucket_index_updated_at = bucket_index_updated_at_from_metadata(&request);
        Ok(tonic::Response::new(
            self.gateway.stores.series_stream_with_metadata(
                &tenant,
                request.into_inner(),
                &bucket_index_updated_at,
            ),
        ))
    }

    type SearchLabelNamesStream = SearchStream;

    async fn search_label_names(
        &self,
        request: tonic::Request<SearchLabelNamesRequest>,
    ) -> Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status> {
        let tenant = tenant_from_metadata(&request)?;
        let stores = Arc::clone(&self.gateway.stores);
        let req = request.into_inner();
        let responses = blocking_cancelable(move |is_canceled| {
            stores
                .search_label_names_cancelable(&tenant, &req, is_canceled)
                .map_err(|err| map_label_error(&err))
        })
        .await?;
        Ok(tonic::Response::new(Box::pin(tokio_stream::iter(
            responses.into_iter().map(Ok),
        ))))
    }

    type SearchLabelValuesStream = SearchStream;

    async fn search_label_values(
        &self,
        request: tonic::Request<SearchLabelValuesRequest>,
    ) -> Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status> {
        let tenant = tenant_from_metadata(&request)?;
        let stores = Arc::clone(&self.gateway.stores);
        let req = request.into_inner();
        let responses = blocking_cancelable(move |is_canceled| {
            stores
                .search_label_values_cancelable(&tenant, &req, is_canceled)
                .map_err(|err| map_label_error(&err))
        })
        .await?;
        Ok(tonic::Response::new(Box::pin(tokio_stream::iter(
            responses.into_iter().map(Ok),
        ))))
    }
}

const SERIES_PATH: &str = "/gatewaypb.StoreGateway/Series";

#[derive(Clone, Default)]
struct RawSeriesEncoder;

impl tonic::codec::Encoder for RawSeriesEncoder {
    type Item = bytes::Bytes;
    type Error = tonic::Status;

    fn encode(
        &mut self,
        item: Self::Item,
        dst: &mut tonic::codec::EncodeBuf<'_>,
    ) -> Result<(), Self::Error> {
        bytes::BufMut::put_slice(dst, &item);
        Ok(())
    }
}

/// Decodes the request exactly like the generated `ProstCodec`; encodes already-encoded
/// `SeriesResponse` frames as they are.
#[derive(Default)]
struct RawSeriesCodec(
    tonic::codec::ProstCodec<mimir_proto::storepb::SeriesResponse, SeriesRequest>,
);

impl tonic::codec::Codec for RawSeriesCodec {
    type Encode = bytes::Bytes;
    type Decode = SeriesRequest;
    type Encoder = RawSeriesEncoder;
    type Decoder = <tonic::codec::ProstCodec<mimir_proto::storepb::SeriesResponse, SeriesRequest> as tonic::codec::Codec>::Decoder;

    fn encoder(&mut self) -> Self::Encoder {
        RawSeriesEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        self.0.decoder()
    }
}

/// Tenants whose `Series` request was served by the raw codec route (test observation only).
#[cfg(test)]
static RAW_SERIES_TENANTS: parking_lot::Mutex<Vec<String>> = parking_lot::Mutex::new(Vec::new());

struct RawSeriesSvc(Arc<mimir_storegateway::gateway::BucketStores>);

impl tonic::server::ServerStreamingService<SeriesRequest> for RawSeriesSvc {
    type Response = bytes::Bytes;
    type ResponseStream = mimir_storegateway::bucket_stores::RawSeriesResponseStream;
    type Future = std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<tonic::Response<Self::ResponseStream>, tonic::Status>,
                > + Send,
        >,
    >;

    fn call(&mut self, request: tonic::Request<SeriesRequest>) -> Self::Future {
        let stores = Arc::clone(&self.0);
        Box::pin(async move {
            let tenant = tenant_from_metadata(&request)?;
            let bucket_index_updated_at = bucket_index_updated_at_from_metadata(&request);
            #[cfg(test)]
            RAW_SERIES_TENANTS.lock().push(tenant.clone());
            Ok(tonic::Response::new(
                stores.series_stream_raw_with_metadata(
                    &tenant,
                    request.into_inner(),
                    &bucket_index_updated_at,
                ),
            ))
        })
    }
}

/// Serves `/gatewaypb.StoreGateway/Series` from pre-encoded frames and forwards every other
/// method to the generated server.
#[derive(Clone)]
struct RawSeriesRoute<S> {
    inner: S,
    stores: Arc<mimir_storegateway::gateway::BucketStores>,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for RawSeriesRoute<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> tower::Service<http::Request<tonic::body::BoxBody>> for RawSeriesRoute<S>
where
    S: tower::Service<
            http::Request<tonic::body::BoxBody>,
            Response = http::Response<tonic::body::BoxBody>,
            Error = std::convert::Infallible,
        > + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>,
    >;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        if req.uri().path() != SERIES_PATH {
            return Box::pin(self.inner.call(req));
        }
        let stores = Arc::clone(&self.stores);
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(RawSeriesCodec::default())
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX);
            Ok(grpc.server_streaming(RawSeriesSvc(stores), req).await)
        })
    }
}

pub(crate) fn add_grpc_services(
    module: &StoreGatewayModule,
    routes: tonic::service::Routes,
) -> tonic::service::Routes {
    routes.add_service(crate::grpc::HttpGrpcStatusFixService::new(RawSeriesRoute {
        inner: mimir_proto::storegatewaypb::store_gateway_server::StoreGatewayServer::new(
            store_gateway_server(module),
        )
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX),
        stores: Arc::clone(&module.gateway.stores),
    }))
}

#[cfg(test)]
#[path = "../../mimir-storegateway/tests/support/series_fixture.rs"]
mod series_fixture;

#[cfg(test)]
mod tests {
    use super::*;

    fn overrides() -> Overrides {
        Overrides::new(mimir_config::LimitsConfig::default())
    }

    fn cfg_from_yaml(yaml: &str) -> MimirConfig {
        let mut cfg = MimirConfig::default();
        cfg.load_config_from_bytes(yaml.as_bytes(), false).unwrap();
        cfg
    }

    #[test]
    fn store_gateway_dynamic_replication_is_loaded_and_validated() {
        let c = config(&MimirConfig::default(), &overrides()).unwrap();
        assert!(!c.dynamic_replication.enabled);
        assert_eq!(
            c.dynamic_replication.max_time_threshold,
            Duration::from_secs(25 * 3600)
        );
        assert_eq!(c.dynamic_replication.multiple, 5);

        let cfg = cfg_from_yaml(
            "store_gateway:\n  dynamic_replication:\n    enabled: true\n    max_time_threshold: 2h\n    multiple: 3\n",
        );
        let c = config(&cfg, &overrides()).unwrap();
        assert!(c.dynamic_replication.enabled);
        assert_eq!(
            c.dynamic_replication.max_time_threshold,
            Duration::from_secs(7200)
        );
        assert_eq!(c.dynamic_replication.multiple, 3);

        let cfg = cfg_from_yaml(
            "store_gateway:\n  dynamic_replication:\n    enabled: true\n    multiple: 1\n",
        );
        let err = config(&cfg, &overrides()).unwrap_err().to_string();
        assert!(
            err.contains("invalid dynamic replication factor, the value must be at least 2"),
            "{err}"
        );

        let cfg = cfg_from_yaml(
            "store_gateway:\n  dynamic_replication:\n    enabled: true\n    max_time_threshold: 30m\n",
        );
        assert!(config(&cfg, &overrides()).is_err());
    }

    #[test]
    fn store_gateway_instance_interface_names_yaml_list_and_default() {
        let c = config(&MimirConfig::default(), &overrides()).unwrap();
        assert_eq!(
            c.sharding_ring.instance_interface_names,
            mimir_common::netutil::default_instance_interface_names()
        );
        assert!(!c.sharding_ring.instance_interface_names.is_empty());

        let cfg = cfg_from_yaml(
            "store_gateway:\n  sharding_ring:\n    instance_interface_names: [ethX, ethY]\n    excluded_zones: zone-a,zone-b\n",
        );
        let c = config(&cfg, &overrides()).unwrap();
        assert_eq!(
            c.sharding_ring.instance_interface_names,
            vec!["ethX", "ethY"]
        );
        assert_eq!(c.sharding_ring.excluded_zones, vec!["zone-a", "zone-b"]);
    }

    fn cfg_from_args(args: &[&str]) -> MimirConfig {
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let outcome = crate::cli::parse_cli_for_run("mimir", &args);
        outcome
            .config
            .unwrap_or_else(|| panic!("{}", outcome.stderr))
    }

    #[test]
    fn store_gateway_kv_yaml_etcd_endpoints_sequence_and_tls() {
        let cfg = cfg_from_yaml(
            "store_gateway:\n  sharding_ring:\n    kvstore:\n      store: etcd\n      etcd:\n        endpoints: [e1.example.com:2379, e2.example.com:2379]\n        tls_cert_path: /tls/cert\n        tls_min_version: VersionTLS12\n      consul:\n        watch_rate_limit: 3\n",
        );
        let c = config(&cfg, &overrides()).unwrap();
        let kv = &c.sharding_ring.kvstore;
        assert_eq!(kv.store, "etcd");
        assert_eq!(kv.prefix, "collectors/");
        assert_eq!(
            kv.etcd.endpoints,
            vec!["e1.example.com:2379", "e2.example.com:2379"]
        );
        assert_eq!(kv.etcd.tls_cert_path, "/tls/cert");
        assert_eq!(kv.etcd.tls_min_version, "VersionTLS12");
        assert_eq!(kv.consul.watch_rate_limit, 3.0);
    }

    #[test]
    fn store_gateway_kv_cli_flags_reach_config() {
        let cfg = cfg_from_args(&[
            "-target=store-gateway",
            "-store-gateway.sharding-ring.store=etcd",
            "-store-gateway.sharding-ring.etcd.endpoints=e1.example.com:2379",
            "-store-gateway.sharding-ring.etcd.tls-enabled=true",
            "-store-gateway.sharding-ring.etcd.tls-cert-path=/tls/cert",
            "-store-gateway.sharding-ring.etcd.tls-key-path=/tls/key",
            "-store-gateway.sharding-ring.etcd.tls-ca-path=/tls/ca",
            "-store-gateway.sharding-ring.etcd.tls-server-name=etcd.example.com",
            "-store-gateway.sharding-ring.etcd.tls-insecure-skip-verify=true",
            "-store-gateway.sharding-ring.etcd.tls-cipher-suites=TLS_AES_128_GCM_SHA256",
            "-store-gateway.sharding-ring.etcd.tls-min-version=VersionTLS13",
            "-store-gateway.sharding-ring.consul.watch-rate-limit=7",
            "-store-gateway.sharding-ring.consul.watch-burst-size=9",
            "-store-gateway.sharding-ring.consul.cas-retry-delay=2s",
        ]);
        let c = config(&cfg, &overrides()).unwrap();
        let kv = &c.sharding_ring.kvstore;
        assert_eq!(kv.etcd.endpoints, vec!["e1.example.com:2379"]);
        assert!(kv.etcd.tls_enabled);
        assert_eq!(kv.etcd.tls_cert_path, "/tls/cert");
        assert_eq!(kv.etcd.tls_key_path, "/tls/key");
        assert_eq!(kv.etcd.tls_ca_path, "/tls/ca");
        assert_eq!(kv.etcd.tls_server_name, "etcd.example.com");
        assert!(kv.etcd.tls_insecure_skip_verify);
        assert_eq!(kv.etcd.tls_cipher_suites, "TLS_AES_128_GCM_SHA256");
        assert_eq!(kv.etcd.tls_min_version, "VersionTLS13");
        assert_eq!(kv.consul.watch_rate_limit, 7.0);
        assert_eq!(kv.consul.watch_burst_size, 9);
        assert_eq!(
            kv.consul.cas_retry_delay,
            mimir_config::GoDuration::from_secs(2)
        );
    }

    #[test]
    fn store_gateway_bucket_client_registers_component_metrics() {
        let dir = std::env::temp_dir().join(format!("mimir-sg-bucket-{}", std::process::id()));
        let mut cfg = MimirConfig::default();
        cfg.blocks_storage.bucket.backend_cfg.backend = "filesystem".to_string();
        cfg.blocks_storage.bucket.backend_cfg.filesystem.dir = dir.display().to_string();
        let registry = Registry::new();
        BucketClient::new_client(&cfg.blocks_storage.bucket, "store-gateway", Some(&registry))
            .unwrap();
        let families = registry.gather();
        assert!(
            families
                .iter()
                .any(|f| f.get_name().starts_with("thanos_objstore_bucket_")),
            "{:?}",
            families
                .iter()
                .map(|f| f.get_name().to_string())
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn registered_route_streams_series_frames_identical_to_prost_encoding() {
        use http_body_util::BodyExt;
        use mimir_proto::prost::Message as _;
        use tower::ServiceExt;

        let tmp = tempfile::tempdir().unwrap();
        let mut gateway_cfg = Config::default();
        gateway_cfg.sharding_ring.instance_id = "test".to_string();
        gateway_cfg.sharding_ring.instance_addr = "127.0.0.1".to_string();
        let mut storage_cfg = mimir_config::BlocksStorageConfig::default();
        storage_cfg.bucket_store.sync_dir = tmp.path().to_string_lossy().into_owned();
        let gateway = new_store_gateway(
            gateway_cfg,
            storage_cfg,
            Arc::new(BucketClient::new_in_memory("b")),
            Arc::new(mimir_ring::kv::inmemory::InMemoryKv::new(ring_desc_codec())),
            Arc::new(overrides()),
            None,
            None,
            None,
        )
        .unwrap();
        let store = Arc::new(super::series_fixture::store_with_series(5, 16));
        gateway
            .stores
            .stores
            .write()
            .insert("user-raw-route".to_string(), Arc::clone(&store));
        let service = gateway.service();
        let module = StoreGatewayModule { gateway, service };

        let req = SeriesRequest {
            min_time: 0,
            max_time: 1000,
            matchers: vec![mimir_proto::storepb::LabelMatcher {
                name: "__name__".to_string(),
                value: "metric".to_string(),
                ..Default::default()
            }],
            streaming_chunks_batch_size: 2,
            ..Default::default()
        };
        store.series(&req).unwrap();
        let expected: Vec<Vec<u8>> = store
            .series(&req)
            .unwrap()
            .iter()
            .map(|resp| resp.encode_to_vec())
            .collect();
        assert!(expected.len() > 4);

        let router =
            add_grpc_services(&module, tonic::service::Routes::default()).into_axum_router();
        let payload = req.encode_to_vec();
        let mut frame = vec![0u8];
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(&payload);
        let http_req = axum::http::Request::builder()
            .method("POST")
            .uri("/gatewaypb.StoreGateway/Series")
            .header("content-type", "application/grpc")
            .header(GRPC_CONTEXT_METADATA_TENANT_ID, "user-raw-route")
            .body(axum::body::Body::from(frame))
            .unwrap();
        let resp = router.oneshot(http_req).await.unwrap();
        let collected = resp.into_body().collect().await.unwrap();
        let trailers = collected.trailers().cloned();
        assert_eq!(
            trailers
                .as_ref()
                .and_then(|t| t.get("grpc-status"))
                .unwrap(),
            "0"
        );
        let body = collected.to_bytes();
        let mut got = Vec::new();
        let mut rest = &body[..];
        while !rest.is_empty() {
            assert_eq!(rest[0], 0, "uncompressed gRPC frame");
            let len = u32::from_be_bytes(rest[1..5].try_into().unwrap()) as usize;
            got.push(rest[5..5 + len].to_vec());
            rest = &rest[5 + len..];
        }
        assert_eq!(got, expected);
        assert!(
            RAW_SERIES_TENANTS
                .lock()
                .iter()
                .any(|t| t == "user-raw-route"),
            "Series was not served by the raw codec route"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn registered_route_emits_grpc_status_422_for_series_limit() {
        use http_body_util::BodyExt;
        use mimir_proto::prost::Message as _;
        use tower::ServiceExt;

        let tmp = tempfile::tempdir().unwrap();
        let mut gateway_cfg = Config::default();
        gateway_cfg.sharding_ring.instance_id = "test".to_string();
        gateway_cfg.sharding_ring.instance_addr = "127.0.0.1".to_string();
        let mut storage_cfg = mimir_config::BlocksStorageConfig::default();
        storage_cfg.bucket_store.sync_dir = tmp.path().to_string_lossy().into_owned();
        let gateway = new_store_gateway(
            gateway_cfg,
            storage_cfg,
            Arc::new(BucketClient::new_in_memory("b")),
            Arc::new(mimir_ring::kv::inmemory::InMemoryKv::new(ring_desc_codec())),
            Arc::new(overrides()),
            None,
            None,
            None,
        )
        .unwrap();
        let mut store = super::series_fixture::store_with_series(3, 16);
        store.series_limiter_factory =
            mimir_storegateway::limiter::new_series_limiter_factory(Arc::new(|| 1));
        gateway
            .stores
            .stores
            .write()
            .insert("user-1".to_string(), Arc::new(store));
        let service = gateway.service();
        let module = StoreGatewayModule { gateway, service };

        let router =
            add_grpc_services(&module, tonic::service::Routes::default()).into_axum_router();
        let payload = SeriesRequest {
            min_time: 0,
            max_time: 1000,
            matchers: vec![mimir_proto::storepb::LabelMatcher {
                name: "__name__".to_string(),
                value: "metric".to_string(),
                ..Default::default()
            }],
            skip_chunks: true,
            ..Default::default()
        }
        .encode_to_vec();
        let mut frame = vec![0u8];
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(&payload);
        let req = axum::http::Request::builder()
            .method("POST")
            .uri("/gatewaypb.StoreGateway/Series")
            .header("content-type", "application/grpc")
            .header(GRPC_CONTEXT_METADATA_TENANT_ID, "user-1")
            .body(axum::body::Body::from(frame))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        let mut wire = resp.headers().clone();
        let collected = resp.into_body().collect().await.unwrap();
        if let Some(trailers) = collected.trailers() {
            wire.extend(trailers.clone());
        }
        assert_eq!(wire.get("grpc-status").unwrap(), "422", "{wire:?}");
        assert!(!wire.contains_key("x-mimir-httpgrpc-raw-code"), "{wire:?}");
    }
}

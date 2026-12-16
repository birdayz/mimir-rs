//! usage-tracker module (pkg/mimir/modules.go initUsageTrackerInstanceRing,
//! initUsageTrackerPartitionRing, initUsageTracker; pkg/api/api.go
//! RegisterUsageTracker*).

#![allow(clippy::field_reassign_with_default, clippy::type_complexity)]

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use axum::extract::{Path as AxumPath, RawQuery, Request, State as AxumState};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use mimir_common::logging::Logger;
use mimir_common::services::{ManagedBasicService, Service};
use mimir_ring::kv::memberlist::gofmt::GoJson;
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::kv::multi::runtime_config_provider;
use mimir_ring::kv::{
    build_kv_client_with_multi_config_provider, registerer_with_kv_name, KvClient, Registerer,
};
use mimir_ring::partition_ring::{
    partition_ring_desc_codec, MultiPartitionInstanceRing, PartitionRingEditor,
    PartitionRingOptions, PartitionRingWatcher,
};
use mimir_ring::ring::http::{RingPageHandler, StatusPageConfig};
use mimir_ring::ring::model::ring_desc_codec;
use mimir_storage::bucket::BucketClient;
use mimir_storage::ingest::kprom::KpromMetrics;
use mimir_storage::ingest::{
    KafkaCompression, KafkaReaderClient, KafkaWriterClient, KafkaWriterClientOptions,
};
use mimir_usagetracker::config::Config;
use mimir_usagetracker::partition_handler::{KafkaPartitionBroker, PartitionBroker};
use mimir_usagetracker::kafka_metrics;
use mimir_usagetracker::tracker::{
    new_instance_ring_client_with_registry, new_partition_ring_watcher_with_registry,
    BrokerFactory, UsageTracker,
};
use mimir_usagetracker::tracker_partition_ring::{
    PARTITION_RING_KEY as UT_PARTITION_RING_KEY,
};
use mimir_usagetracker::usagetrackerpb::{
    GetUsersCloseToLimitRequest, TrackSeriesBatchRequest,
};
use prometheus::Registry;

use crate::modules::ModuleStates;
use crate::targets::{add_module, module_failure_listener, start_service};

/// Go `UsageTrackerInstanceRing` + `UsageTrackerPartitionRing` (whenever
/// `-usage-tracker.enabled` is set and a dependent module runs) and, only when the
/// `usage-tracker` target is selected, the `UsageTracker` itself.
pub(crate) struct UsageTrackerModule {
    pub tracker: Option<Arc<UsageTracker>>,
    pub service: Option<Arc<dyn Service>>,
    pub heartbeat_timeout: Duration,
    pub instance_ring: Arc<mimir_ring::ring::Ring>,
    pub partition_ring: Arc<MultiPartitionInstanceRing>,
    pub instance_ring_service: Arc<ManagedBasicService>,
    pub partition_ring_watcher: Arc<PartitionRingWatcher>,
    pub partition_ring_service: Arc<ManagedBasicService>,
}

/// Infallible variant for module-dependency decisions. Callers that start the module must use
/// [`build_config_checked`] so a malformed `usage_tracker` block fails startup.
pub(crate) fn build_config(cfg: &mimir_config::MimirConfig) -> Config {
    build_config_checked(cfg).unwrap_or_else(|_| {
        let mut c = Config::default();
        c.enabled = true;
        c
    })
}

/// Effective `usage_tracker` config: schema defaults < YAML < CLI flags (including
/// `-common.storage.*` inheritance resolved at flag-parse time), as Go's `Config.RegisterFlags`
/// + YAML loading produce it.
pub(crate) fn build_config_checked(cfg: &mimir_config::MimirConfig) -> Result<Config> {
    let value = cfg
        .effective_section_value_unmasked("usage_tracker")
        .map_err(|e| anyhow!("{e}"))?;
    let mut c: Config = serde_yaml::from_value(value)
        .map_err(|e| anyhow!("can't unmarshal usage_tracker config: {e}"))?;
    c.enabled = true;
    c.instance_ring.listen_port = cfg.server.grpc_listen_port;
    Ok(c)
}

pub(crate) fn init_instance_ring(
    _cfg: &mimir_config::MimirConfig,
    ut_cfg: &Config,
    memberlist: Option<Arc<MemberlistKv>>,
    registry: &Registry,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
) -> Result<(Arc<mimir_ring::ring::Ring>, Arc<ManagedBasicService>, Arc<dyn KvClient>)> {
    let kv = build_kv_client_with_multi_config_provider(
        &ut_cfg.instance_ring.kvstore,
        ring_desc_codec(),
        memberlist,
        registerer_with_kv_name(Some(&Registerer::new(registry).wrap_with_prefix("cortex_")), "usage-tracker-instance-ring").as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .context("creating usage-tracker instance ring KV client")?;
    let ring = new_instance_ring_client_with_registry(
        &ut_cfg.instance_ring,
        Arc::clone(&kv),
        Some(registry),
    )
    .map_err(|e| anyhow!("{e}"))?;
    let svc = ring.clone().into_service();
    Ok((ring, svc, kv))
}

pub(crate) fn init_partition_ring(
    _cfg: &mimir_config::MimirConfig,
    ut_cfg: &Config,
    instance_ring: Arc<mimir_ring::ring::Ring>,
    memberlist: Option<Arc<MemberlistKv>>,
    registry: &Registry,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
) -> Result<
    (
        Arc<MultiPartitionInstanceRing>,
        Arc<PartitionRingWatcher>,
        Arc<ManagedBasicService>,
        Arc<dyn KvClient>,
        Arc<PartitionRingEditor>,
    ),
> {
    let watcher_kv = build_kv_client_with_multi_config_provider(
        &ut_cfg.partition_ring.kvstore,
        partition_ring_desc_codec(),
        memberlist.clone(),
        registerer_with_kv_name(Some(&Registerer::new(registry).wrap_with_prefix("cortex_")), "usage-tracker-partitions-watcher").as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .context("creating usage-tracker partition ring KV client")?;
    let watcher = new_partition_ring_watcher_with_registry(
        Arc::clone(&watcher_kv),
        PartitionRingOptions::default(),
        Some(registry),
    );
    let watcher_service = watcher.clone().into_service();
    let multi = MultiPartitionInstanceRing::new(
        watcher.clone(),
        instance_ring,
        ut_cfg.instance_ring.heartbeat_timeout,
    );
    let editor = Arc::new(PartitionRingEditor::new(
        UT_PARTITION_RING_KEY,
        Arc::clone(&watcher_kv),
    ));
    Ok((Arc::new(multi), watcher, watcher_service, watcher_kv, editor))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn init_tracker(
    ut_cfg: &Config,
    instance_ring: Arc<mimir_ring::ring::Ring>,
    partition_ring: Arc<MultiPartitionInstanceRing>,
    partition_kv: Arc<dyn KvClient>,
    instance_kv: Arc<dyn KvClient>,
    partition_watcher: Arc<PartitionRingWatcher>,
    overrides: Arc<mimir_config::Overrides>,
    registry: &Registry,
) -> Result<Arc<UsageTracker>> {
    let snapshots_bucket = Arc::new(
        BucketClient::new_client(
            &ut_cfg.snapshots_storage,
            "usage-tracker-snapshots",
            Some(registry),
        )
        .context("unable to create usage-tracker snapshots storage client")?,
    );
    let events_writer_reg = Registry::new();
    let events_writer = KafkaWriterClient::new_with_prefix(
        &ut_cfg.events_storage_writer,
        20,
        kafka_metrics::WRITER_METRICS_PREFIX,
        Some(&events_writer_reg),
        KafkaWriterClientOptions::default(),
    )
    .context("failed to create Kafka writer client for usage-tracker")?;
    kafka_metrics::register_writer_metrics(
        registry,
        events_writer_reg,
        kafka_metrics::EVENTS_KAFKA_WRITER_COMPONENT,
    )
    .context("failed to register usage-tracker events Kafka writer metrics")?;
    let snapshots_writer_reg = Registry::new();
    let snapshots_writer = KafkaWriterClient::new_with_prefix(
        &ut_cfg.snapshots_metadata_writer,
        20,
        kafka_metrics::WRITER_METRICS_PREFIX,
        Some(&snapshots_writer_reg),
        KafkaWriterClientOptions::default(),
    )
    .context("failed to create Kafka writer client for usage-tracker snapshots metadata")?;
    kafka_metrics::register_writer_metrics(
        registry,
        snapshots_writer_reg,
        kafka_metrics::SNAPSHOTS_KAFKA_WRITER_COMPONENT,
    )
    .context("failed to register usage-tracker snapshots metadata Kafka writer metrics")?;
    let events_topic = ut_cfg.events_storage_writer.topic.clone();
    let snapshots_topic = ut_cfg.snapshots_metadata_writer.topic.clone();
    let compression = mimir_storage::ingest::kafka_producer_compression_from_config(
        &ut_cfg.events_storage_writer.producer_compression,
    )
    .unwrap_or(KafkaCompression::Snappy);
    // Like Go's newPartitionHandler, every partition handler owns its two Kafka reader clients;
    // their metrics carry the partition label and disappear with the handler.
    let broker_factory: BrokerFactory = {
        let events_writer = Arc::clone(&events_writer);
        let snapshots_writer = Arc::clone(&snapshots_writer);
        let events_reader_cfg = ut_cfg.events_storage_reader.clone();
        let snapshots_reader_cfg = ut_cfg.snapshots_metadata_reader.clone();
        Arc::new(move |_partition: i32| {
            let events_reader_reg = Registry::new();
            let events_reader = KafkaReaderClient::new(
                &events_reader_cfg,
                Some(KpromMetrics::new(
                    kafka_metrics::READER_METRICS_PREFIX,
                    kafka_metrics::EVENTS_KAFKA_READER_COMPONENT,
                    Some(&events_reader_reg),
                )),
            )
            .map_err(|e| format!("failed to create Kafka reader client for usage-tracker: {e}"))?;
            let snapshots_reader_reg = Registry::new();
            let snapshots_reader = KafkaReaderClient::new(
                &snapshots_reader_cfg,
                Some(KpromMetrics::new(
                    kafka_metrics::READER_METRICS_PREFIX,
                    kafka_metrics::SNAPSHOTS_KAFKA_READER_COMPONENT,
                    Some(&snapshots_reader_reg),
                )),
            )
            .map_err(|e| {
                format!("failed to create Kafka reader client for usage-tracker snapshots: {e}")
            })?;
            Ok(Arc::new(
                KafkaPartitionBroker::new(
                    Arc::clone(&events_writer),
                    Arc::clone(&snapshots_writer),
                    Arc::new(events_reader),
                    Arc::new(snapshots_reader),
                    events_topic.clone(),
                    snapshots_topic.clone(),
                    compression,
                    Duration::from_secs(1),
                )
                .with_metrics_registries(vec![events_reader_reg, snapshots_reader_reg]),
            ) as Arc<dyn PartitionBroker>)
        })
    };
    UsageTracker::new(
        ut_cfg.clone(),
        instance_ring,
        partition_ring,
        partition_kv,
        instance_kv,
        partition_watcher,
        snapshots_bucket,
        broker_factory,
        overrides,
        Some(Arc::new(registry.clone())),
    )
    .map_err(|e| anyhow!("{e}"))
}

pub(crate) async fn start(
    module: &UsageTrackerModule,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    // UsageTrackerInstanceRing -> MemberlistKV.
    add_module(modules, "usage-tracker-instance-ring", &module.instance_ring_service);
    start_service(
        logger,
        "usage-tracker-instance-ring",
        &(module.instance_ring_service.clone() as Arc<dyn Service>),
    )
    .await?;
    // UsageTrackerPartitionRing -> UsageTrackerInstanceRing.
    add_module(modules, "usage-tracker-partition-ring", &module.partition_ring_service);
    start_service(
        logger,
        "usage-tracker-partition-ring",
        &(module.partition_ring_service.clone() as Arc<dyn Service>),
    )
    .await?;
    // UsageTracker -> both rings.
    if let Some(service) = &module.service {
        modules.add("usage-tracker", {
            let svc = Arc::clone(service);
            Arc::new(move || svc.state())
        });
        start_service(logger, "usage-tracker", service).await?;
        module_failure_listener(service, "usage-tracker".to_string(), module_failed_tx);
    }
    Ok(())
}

pub(crate) fn index_links(module: &UsageTrackerModule) -> Vec<crate::http::IndexPageLink> {
    let mut links = Vec::new();
    if module.tracker.is_some() {
        links.push(crate::http::IndexPageLink {
            desc: "Partitions".to_string(),
            path: "usage-tracker/partitions".to_string(),
            dangerous: false,
        });
    }
    links.extend([
        crate::http::IndexPageLink {
            desc: "Instance ring status".to_string(),
            path: "usage-tracker/instance-ring".to_string(),
            dangerous: false,
        },
        crate::http::IndexPageLink {
            desc: "Partition ring status".to_string(),
            path: "usage-tracker/partition-ring".to_string(),
            dangerous: false,
        },
    ]);
    links
}

pub(crate) fn router(
    module: &UsageTrackerModule,
    editor: Arc<PartitionRingEditor>,
) -> Router {
    let instance_ring = Arc::clone(&module.instance_ring);
    let heartbeat_timeout = module.heartbeat_timeout;
    let partition_reader = Arc::clone(&module.partition_ring_watcher)
        as Arc<dyn mimir_ring::partition_ring::PartitionRingReader>;
    let partition_editor = editor;

    let ring_router = ring_router(instance_ring, heartbeat_timeout, partition_reader, partition_editor);
    let Some(tracker) = module.tracker.clone() else {
        return ring_router;
    };
    let downscale = Arc::clone(&tracker);
    let prepare = |tracker: Arc<mimir_usagetracker::UsageTracker>| {
        move |req: Request| {
            let tracker = Arc::clone(&tracker);
            async move {
                let method = req.method().to_string();
                match tracker.prepare_instance_ring_downscale(&method).await {
                    Ok(v) => axum::Json(v).into_response(),
                    Err(e) => (StatusCode::SERVICE_UNAVAILABLE, format!("{e}\n")).into_response(),
                }
            }
        }
    };

    let partitions = {
        let tracker = Arc::clone(&tracker);
        move |headers: HeaderMap| {
            let tracker = Arc::clone(&tracker);
            async move {
                let accepts_json = headers
                    .get(axum::http::header::ACCEPT)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| v.contains("application/json"));
                if !accepts_json {
                    return tracker.partitions_handler().await;
                }
                if tracker.state() != mimir_common::services::State::Running {
                    return mimir_usagetracker::debug_http::html_response(
                        "Usage-tracker is not running yet.".to_string(),
                    );
                }
                let mut owned: Vec<i32> = tracker.partitions.read().keys().copied().collect();
                owned.sort_unstable();
                let now = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
                    .with_timezone(&chrono::Local)
                    .fixed_offset();
                let body = GoJson::Object(vec![
                    ("now".to_string(), GoJson::time(&now)),
                    (
                        "instance_id".to_string(),
                        GoJson::str(&tracker.cfg.instance_ring.instance_id),
                    ),
                    (
                        "partitions".to_string(),
                        GoJson::Array(
                            owned
                                .iter()
                                .map(|&p| GoJson::int(i128::from(p)))
                                .collect(),
                        ),
                    ),
                ])
                .encode();
                (
                    [(axum::http::header::CONTENT_TYPE, "application/json")],
                    body,
                )
                    .into_response()
            }
        }
    };
    let partition = {
        let tracker = Arc::clone(&tracker);
        move |AxumPath(partition): AxumPath<String>, req: Request| {
            let tracker = Arc::clone(&tracker);
            async move {
                let tenant = mimir_common::tenant::extract_org_id_from_http_headers(req.headers())
                    .unwrap_or_default();
                match partition.parse::<i32>() {
                    Ok(p) => tracker.partition_handler(p, &tenant).await,
                    Err(_) => (
                        StatusCode::BAD_REQUEST,
                        format!("invalid partition ID: {partition}\n"),
                    )
                        .into_response(),
                }
            }
        }
    };
    Router::new()
        .route(
            "/usage-tracker/prepare-instance-ring-downscale",
            get(prepare(Arc::clone(&downscale)))
                .post(prepare(Arc::clone(&downscale)))
                .delete(prepare(downscale)),
        )
        .route("/usage-tracker/partitions", get(partitions))
        .route("/usage-tracker/partitions/:partition", get(partition))
        .merge(ring_router)
}

fn ring_router(
    instance_ring: Arc<mimir_ring::ring::Ring>,
    heartbeat_timeout: Duration,
    partition_reader: Arc<dyn mimir_ring::partition_ring::PartitionRingReader>,
    partition_editor: Arc<PartitionRingEditor>,
) -> Router {
    let instance_ring_get = {
        let ring = Arc::clone(&instance_ring);
        move |req: Request| {
            let ring = Arc::clone(&ring);
            async move {
                let handler = RingPageHandler::new(ring, heartbeat_timeout, StatusPageConfig::default());
                let headers = req.headers().clone();
                let query = req.uri().query().map(str::to_string);
                handler.handle_get(&headers, query.as_deref()).await
            }
        }
    };
    let instance_ring_post = {
        let ring = Arc::clone(&instance_ring);
        move |req: Request| {
            let ring = Arc::clone(&ring);
            async move {
                let handler = RingPageHandler::new(ring, heartbeat_timeout, StatusPageConfig::default());
                handler.handle_post(req).await
            }
        }
    };
    let partition_get = {
        let reader = Arc::clone(&partition_reader);
        let editor = Arc::clone(&partition_editor);
        move |headers: HeaderMap, RawQuery(q): RawQuery| {
            let reader = Arc::clone(&reader);
            let editor = Arc::clone(&editor);
            async move {
                mimir_ring::partition_ring::http::handle_partition_ring_get(
                    AxumState(mimir_ring::partition_ring::http::PartitionRingPageState {
                        reader,
                        editor,
                    }),
                    headers,
                    RawQuery(q),
                )
                .await
            }
        }
    };
    let partition_post = {
        let reader = Arc::clone(&partition_reader);
        let editor = Arc::clone(&partition_editor);
        move |req: Request| {
            let reader = Arc::clone(&reader);
            let editor = Arc::clone(&editor);
            async move {
                mimir_ring::partition_ring::http::handle_partition_ring_post(
                    AxumState(mimir_ring::partition_ring::http::PartitionRingPageState {
                        reader,
                        editor,
                    }),
                    req,
                )
                .await
            }
        }
    };

    Router::new()
        .route(
            "/usage-tracker/instance-ring",
            get(instance_ring_get).post(instance_ring_post),
        )
        .route(
            "/usage-tracker/partition-ring",
            get(partition_get).post(partition_post),
        )
}

pub(crate) struct UsageTrackerGrpc {
    tracker: Arc<UsageTracker>,
}

pub(crate) fn grpc_service(module: &UsageTrackerModule) -> Option<UsageTrackerGrpc> {
    module.tracker.as_ref().map(|tracker| UsageTrackerGrpc {
        tracker: Arc::clone(tracker),
    })
}

#[async_trait::async_trait]
impl mimir_usagetracker::usagetrackerpb::usage_tracker_server::UsageTracker
    for UsageTrackerGrpc
{
    async fn track_series_batch(
        &self,
        request: tonic::Request<TrackSeriesBatchRequest>,
    ) -> Result<tonic::Response<mimir_usagetracker::usagetrackerpb::TrackSeriesBatchResponse>, tonic::Status>
    {
        self.tracker
            .track_series_batch(request.into_inner())
            .await
            .map(tonic::Response::new)
            .map_err(|e| tonic::Status::unknown(e.to_string()))
    }

    async fn get_users_close_to_limit(
        &self,
        request: tonic::Request<GetUsersCloseToLimitRequest>,
    ) -> Result<
        tonic::Response<mimir_usagetracker::usagetrackerpb::GetUsersCloseToLimitResponse>,
        tonic::Status,
    > {
        self.tracker
            .get_users_close_to_limit(request.into_inner())
            .map(tonic::Response::new)
            .map_err(|e| tonic::Status::unknown(e.to_string()))
    }
}

#[allow(dead_code)]
pub(crate) fn check_ready(module: &UsageTrackerModule) -> Result<(), String> {
    module
        .tracker
        .as_ref()
        .map_or(Ok(()), |tracker| tracker.check_ready())
}
#[cfg(test)]
mod tests {
    use super::*;

    // cmdapp P1-7: usage-tracker instance and partition rings default to the collectors/ prefix
    // (RegisterFlagsWithPrefix("usage-tracker.{instance,partition}-ring.", "collectors/")) and
    // decode the full kvstore block.
    #[test]
    fn ring_kvstores_default_to_collectors_prefix() {
        let mut cfg = mimir_config::MimirConfig::default();
        let c = build_config(&cfg);
        assert_eq!(c.instance_ring.kvstore.store, "memberlist");
        assert_eq!(c.instance_ring.kvstore.prefix, "collectors/");
        assert_eq!(c.partition_ring.kvstore.store, "memberlist");
        assert_eq!(c.partition_ring.kvstore.prefix, "collectors/");

        cfg.extra_sections.insert(
            "usage_tracker".to_string(),
            serde_yaml::from_str(
                "instance_ring:\n  kvstore:\n    store: consul\n    consul:\n      host: consul:8500\n",
            )
            .unwrap(),
        );
        let c = build_config(&cfg);
        assert_eq!(c.instance_ring.kvstore.store, "consul");
        assert_eq!(c.instance_ring.kvstore.prefix, "collectors/");
        assert_eq!(c.instance_ring.kvstore.consul.host, "consul:8500");
    }

    fn cfg_from(args: &[&str]) -> mimir_config::MimirConfig {
        let mut a: Vec<String> = vec!["-target=usage-tracker".to_string()];
        for block in [
            "events-storage.writer",
            "events-storage.reader",
            "snapshots-metadata.writer",
            "snapshots-metadata.reader",
        ] {
            a.push(format!("-usage-tracker.{block}.address=default.example.com:9092"));
            a.push(format!("-usage-tracker.{block}.topic=default-topic"));
            a.push(format!("-usage-tracker.{block}.auto-create-topic-enabled=false"));
        }
        a.extend(args.iter().map(|s| s.to_string()));
        let outcome = crate::cli::parse_cli_for_run("mimir", &a);
        match outcome.config {
            Some(c) => c,
            None => panic!("parse config failed: {}", outcome.stderr),
        }
    }

    #[test]
    fn snapshots_storage_cli_flags_select_s3_with_prefix() {
        let cfg = cfg_from(&[
            "-usage-tracker.snapshots-storage.backend=s3",
            "-usage-tracker.snapshots-storage.s3.bucket-name=snapshots-bucket",
            "-usage-tracker.snapshots-storage.s3.endpoint=s3.example.com",
            "-usage-tracker.snapshots-storage.storage-prefix=tenanta",
        ]);
        let c = build_config_checked(&cfg).unwrap();
        assert_eq!(c.snapshots_storage.backend_cfg.backend, "s3");
        assert_eq!(c.snapshots_storage.backend_cfg.s3.bucket_name, "snapshots-bucket");
        assert_eq!(c.snapshots_storage.backend_cfg.s3.endpoint, "s3.example.com");
        assert_eq!(c.snapshots_storage.storage_prefix, "tenanta");
    }

    #[test]
    fn snapshots_storage_inherits_common_storage_and_defaults_to_filesystem() {
        let cfg = cfg_from(&[
            "-common.storage.backend=s3",
            "-common.storage.s3.bucket-name=common-bucket",
            "-common.storage.s3.endpoint=s3.example.com",
            "-blocks-storage.s3.bucket-name=blocks-bucket",
        ]);
        let c = build_config_checked(&cfg).unwrap();
        assert_eq!(c.snapshots_storage.backend_cfg.backend, "s3");
        assert_eq!(c.snapshots_storage.backend_cfg.s3.bucket_name, "common-bucket");

        let c = build_config_checked(&cfg_from(&[])).unwrap();
        assert_eq!(c.snapshots_storage.backend_cfg.backend, "filesystem");
        assert_eq!(c.snapshots_storage.backend_cfg.filesystem.dir, "usagetrackersnapshots");
    }

    #[test]
    fn snapshots_storage_invalid_config_is_an_error() {
        let mut cfg = cfg_from(&[]);
        cfg.extra_sections.insert(
            "usage_tracker".to_string(),
            serde_yaml::from_str("snapshots_storage:\n  backend: [1, 2]\n").unwrap(),
        );
        assert!(build_config_checked(&cfg).is_err());
    }

    #[test]
    fn kv_kafka_and_tuning_flags_are_wired_from_cli() {
        let cfg = cfg_from(&[
            "-usage-tracker.instance-ring.store=consul",
            "-usage-tracker.instance-ring.consul.hostname=consul-a.example.com:8500",
            "-usage-tracker.instance-ring.prefix=ir/",
            "-usage-tracker.partition-ring.store=etcd",
            "-usage-tracker.partition-ring.etcd.endpoints=etcd-a.example.com:2379",
            "-usage-tracker.events-storage.writer.address=ew.example.com:9092",
            "-usage-tracker.events-storage.writer.topic=events",
            "-usage-tracker.events-storage.reader.address=er.example.com:9092",
            "-usage-tracker.snapshots-metadata.writer.address=sw.example.com:9092",
            "-usage-tracker.snapshots-metadata.reader.address=sr.example.com:9092",
            "-usage-tracker.partitions=32",
            "-usage-tracker.partition-reconcile-interval=11s",
            "-usage-tracker.lost-partitions-shutdown-grace-period=12s",
            "-usage-tracker.max-partitions-to-create-per-reconcile=3",
            "-usage-tracker.idle-timeout=21m",
            "-usage-tracker.created-series-events-max-pending=77",
            "-usage-tracker.created-series-events-max-batch-size-bytes=2048",
            "-usage-tracker.created-series-events-batch-ttl=300ms",
            "-usage-tracker.created-series-events-publish-concurrency=4",
            "-usage-tracker.snapshot-interval-jitter=0.2",
            "-usage-tracker.target-snapshot-file-size-bytes=4096",
            "-usage-tracker.skip-snapshot-loading-at-startup=true",
            "-usage-tracker.snapshot-cleanup-interval=2h",
            "-usage-tracker.snapshot-cleanup-interval-jitter=0.5",
            "-usage-tracker.max-events-fetch-size=55",
            "-usage-tracker.user-close-to-limit-percentage-threshold=80",
            "-usage-tracker.enable-verbose-series-creation-deletion-prometheus-metrics=true",
            "-usage-tracker.min-time-between-shards-cleanup=50ms",
            "-usage-tracker.num-shards=8",
            "-usage-tracker.snapshots-load-backoff.backoff-retries=3",
        ]);
        let c = build_config_checked(&cfg).unwrap();
        assert_eq!(c.instance_ring.kvstore.store, "consul");
        assert_eq!(c.instance_ring.kvstore.prefix, "ir/");
        assert_eq!(c.instance_ring.kvstore.consul.host, "consul-a.example.com:8500");
        assert_eq!(c.partition_ring.kvstore.store, "etcd");
        assert_eq!(
            c.partition_ring.kvstore.etcd.endpoints,
            vec!["etcd-a.example.com:2379".to_string()]
        );
        assert_eq!(c.events_storage_writer.address.0, vec!["ew.example.com:9092".to_string()]);
        assert_eq!(c.events_storage_writer.topic, "events");
        assert_eq!(c.events_storage_reader.address.0, vec!["er.example.com:9092".to_string()]);
        assert_eq!(c.snapshots_metadata_writer.address.0, vec!["sw.example.com:9092".to_string()]);
        assert_eq!(c.snapshots_metadata_reader.address.0, vec!["sr.example.com:9092".to_string()]);
        assert_eq!(c.partitions, 32);
        assert_eq!(c.partition_reconcile_interval, Duration::from_secs(11));
        assert_eq!(c.lost_partitions_shutdown_grace_period, Duration::from_secs(12));
        assert_eq!(c.max_partitions_to_create_per_reconcile, 3);
        assert_eq!(c.idle_timeout, Duration::from_secs(21 * 60));
        assert_eq!(c.max_pending_created_series_events, 77);
        assert_eq!(c.created_series_events_max_batch_size_bytes, 2048);
        assert_eq!(c.created_series_events_batch_ttl, Duration::from_millis(300));
        assert_eq!(c.created_series_events_publish_concurrency, 4);
        assert_eq!(c.snapshot_interval_jitter, 0.2);
        assert_eq!(c.target_snapshot_file_size_bytes, 4096);
        assert!(c.skip_snapshot_loading_at_startup);
        assert_eq!(c.snapshot_cleanup_interval, Duration::from_secs(7200));
        assert_eq!(c.snapshot_cleanup_interval_jitter, 0.5);
        assert_eq!(c.max_events_fetch_size, 55);
        assert_eq!(c.user_close_to_limit_percentage_threshold, 80);
        assert!(c.enable_verbose_series_creation_deletion_prometheus_metrics);
        assert_eq!(c.min_time_between_shards_cleanup, Duration::from_millis(50));
        assert_eq!(c.num_shards, 8);
        assert_eq!(c.snapshots_load_backoff.max_retries, 3);
    }

    #[test]
    fn kafka_blocks_do_not_fall_back_to_ingest_storage_kafka() {
        let cfg = cfg_from(&["-ingest-storage.kafka.address=ingest.example.com:9092"]);
        let c = build_config_checked(&cfg).unwrap();
        for k in [
            &c.events_storage_writer,
            &c.events_storage_reader,
            &c.snapshots_metadata_writer,
            &c.snapshots_metadata_reader,
        ] {
            assert_eq!(k.address.0, vec!["default.example.com:9092".to_string()]);
        }
    }
}

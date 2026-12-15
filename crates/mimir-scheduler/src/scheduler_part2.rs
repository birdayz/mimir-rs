//! Frontend/querier loops and error forwarding for the query scheduler.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/scheduler.go

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use futures::Stream;
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::queue::consumer_connections::ConsumerWorkerDequeueRequest;
use mimir_common::queue::{QueueError, ReservationOutcome};
use mimir_common::rootqueryid;

use mimir_common::tenant::inject_org_id_into_grpc_metadata;
use mimir_common::tracing::{self, SpanAttrValue};
use mimir_proto::httpgrpcpb::HttpResponse;
use mimir_proto::schedulerpb::{
    self, FrontendToScheduler, SchedulerToFrontend, SchedulerToQuerier,
};
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tonic::Status;

use crate::scheduler::{
    ConnectedFrontend, ERR_QUEUE_RESERVATION_DISABLED, ERR_SCHEDULER_IS_NOT_RUNNING,
    RESERVATION_REJECTED_DISABLED, RESERVATION_REJECTED_DUPLICATE, RESERVATION_REJECTED_INVALID,
    RESERVATION_REJECTED_SLOTS_ABOVE_LIMIT,
};
use crate::scheduler_helpers::{
    cancel_reason, cancelled_request_error_forward_outcome, debug_log,
    frontend_error_forward_outcome, log_queue_reservation_error, queue_error_response, warn_log,
};
use crate::scheduler_queue::DequeueError;
use crate::scheduler_request::{request_log_fields, string_attr, QueueSpan, RequestContext, RequestMeta, SchedulerRequest};

impl crate::scheduler::Scheduler {
    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    pub async fn frontend_connected(
        &self,
        msg: &FrontendToScheduler,
    ) -> Result<(Arc<str>, RequestContext), Status> {
        if msg.r#type != schedulerpb::FrontendToSchedulerType::INIT as i32
            || msg.frontend_address.is_empty()
        {
            return Err(Status::unknown("no frontend address"));
        }
        let _admission = self.inner.frontend_lifecycle.lock().await;
        let mut connected = self.inner.connected_frontends.lock();
        if let Some(frontend) = connected.get_mut(msg.frontend_address.as_str()) {
            frontend.connections += 1;
            return Ok((Arc::clone(&frontend.addr), frontend.ctx.clone()));
        }
        let addr: Arc<str> = Arc::from(msg.frontend_address.as_str());
        let ctx = RequestContext::new();
        connected.insert(
            Arc::clone(&addr),
            ConnectedFrontend {
                addr: Arc::clone(&addr),
                connections: 1,
                ctx: ctx.clone(),
            },
        );
        Ok((addr, ctx))
    }

    fn cancel_frontend_connection(&self, frontend_address: &str) -> bool {
        let mut connected = self.inner.connected_frontends.lock();
        let Some(frontend) = connected.get_mut(frontend_address) else {
            return false;
        };
        frontend.connections -= 1;
        if frontend.connections > 0 {
            return false;
        }
        let frontend = connected.remove(frontend_address).expect("entry checked above");
        frontend.ctx.cancel_frontend_disconnected();
        true
    }

    pub async fn frontend_disconnected(&self, frontend_address: &str) {
        let admission = self.inner.frontend_lifecycle.clone().lock_owned().await;
        if !self.cancel_frontend_connection(frontend_address) {
            return;
        }
        let mut closed = Vec::new();
        if self.inner.cfg.queue_reservation_enabled {
            match self
                .inner
                .queue
                .close_reservations_of_owner(frontend_address, admission)
                .await
            {
                Ok(reservations) => closed = reservations,
                Err(error) => log_queue_reservation_error(
                    self.inner.log.as_ref(),
                    "failed to close the reservations of a disconnected frontend",
                    &error,
                    &[("addr", frontend_address)],
                ),
            }
        }
        for reservation in closed {
            self.count_closed_reservation(&reservation);
        }
    }

    pub async fn enqueue_request(
        &self,
        frontend_addr: &str,
        msg: &FrontendToScheduler,
        parent_ctx: &RequestContext,
    ) -> Result<(), QueueError> {
        let frontend_addr: Arc<str> = Arc::from(frontend_addr);
        self.enqueue_request_owned(&frontend_addr, msg.clone(), parent_ctx)
            .map_err(|rejected| rejected.error)
    }

    pub(crate) fn enqueue_request_owned(
        &self,
        frontend_addr: &Arc<str>,
        msg: FrontendToScheduler,
        parent_ctx: &RequestContext,
    ) -> Result<(), EnqueueRejected> {
        let runtime = self.trace_runtime();
        let mut enqueue_span = runtime.map(|rt| {
            let parent = parent_span_context_for_message(&msg, &rt.propagators);
            QueueSpan::start(rt, "enqueue", &parent, || {
                if msg.root_query_id.is_empty() { Vec::new() } else { vec![string_attr(rootqueryid::FIELD_NAME, &msg.root_query_id)] }
            })
        });
        let enqueue_context = enqueue_span.as_ref().map(|s| s.context.clone()).unwrap_or_default();
        let result = self.enqueue_with_context(frontend_addr, msg, parent_ctx, enqueue_context);
        if let (Some(rt), Some(mut span)) = (runtime, enqueue_span.take()) {
            if let Err(rejected) = &result { span.record_error(&rejected.error.to_string(), false); }
            span.end(rt);
        }
        result
    }

    fn enqueue_with_context(
        &self,
        frontend_addr: &Arc<str>,
        msg: FrontendToScheduler,
        parent_ctx: &RequestContext,
        enqueue_context: tracing::TraceContext,
    ) -> Result<(), EnqueueRejected> {
        let FrontendToScheduler {
            user_id,
            query_id,
            root_query_id,
            payload,
            stats_enabled,
            additional_queue_dimensions,
            reservation_id,
            ..
        } = msg;
        let payload = match payload {
            Some(payload) => payload,
            None => {
                return Err(EnqueueRejected {
                    error: QueueError::Other(format!(
                        "unsupported payload type: {:?}",
                        None::<schedulerpb::frontend_to_scheduler::Payload>
                    )),
                    user_id,
                    root_query_id,
                    reservation_id,
                })
            }
        };
        let is_http = matches!(
            payload,
            schedulerpb::frontend_to_scheduler::Payload::HttpRequest(_)
        );
        let queue_span = self
            .trace_runtime()
            .map(|rt| QueueSpan::start(rt, "queued", &enqueue_context, Vec::new));
        let meta = Arc::new(RequestMeta {
            frontend_addr: Arc::clone(frontend_addr),
            user_id,
            query_id,
            root_query_id,
            stats_enabled,
            additional_queue_dimensions,
            enqueue_time: SystemTime::now(),
            dispatched: AtomicBool::new(false),
            admitted: AtomicBool::new(false),
            ctx: parent_ctx.child(),
            queue_span: Mutex::new(queue_span),
            parent_span_context: enqueue_context,
            reservation: Mutex::new(None),
            is_http,
        });
        let result = self.inner.queue.enqueue_handoff_meta(
            self.weak_self.clone(),
            &meta,
            payload,
            &reservation_id,
            |reservation| {
                if let Some(reservation) = reservation {
                    meta.set_reservation(reservation);
                }
                self.inner
                    .active_users
                    .read()
                    .update_user_timestamp(&meta.user_id, meta.enqueue_time);
                self.add_meta_to_pending(&meta);
            },
        );
        result.map_err(|error| {
            let (user_id, root_query_id) = match Arc::try_unwrap(meta) {
                Ok(meta) => (meta.user_id, meta.root_query_id),
                Err(meta) => (meta.user_id.clone(), meta.root_query_id.clone()),
            };
            EnqueueRejected {
                error,
                user_id,
                root_query_id,
                reservation_id,
            }
        })
    }

    pub(crate) async fn fail_abandoned_handoff(&self, meta: Arc<RequestMeta>) {
        let span = meta.queue_span.lock().take();
        if let (Some(span), Some(rt)) = (span, self.trace_runtime()) { span.end(rt); }
        self.forward_error_to_frontend(&meta.ctx, &meta.to_pending_scheduler_request(), "querier disconnected during request handoff").await;
        meta.finish_reserved_sub_request();
        self.remove_pending(&meta.frontend_addr, meta.query_id);
        meta.ctx.cancel("request complete");
    }

    pub async fn create_reservation(
        &self,
        frontend_address: &str,
        msg: &FrontendToScheduler,
    ) -> SchedulerToFrontend {
        let valid_user = if !msg.user_id.contains('|') {
            mimir_common::tenant::valid_tenant_id(mimir_common::tenant::trim_metadata(&msg.user_id))
                .is_ok()
        } else {
            mimir_common::tenant::parse_tenant_ids(&msg.user_id).is_ok()
        };
        let user_label = if valid_user {
            msg.user_id.as_str()
        } else {
            ""
        };
        if !self.inner.cfg.queue_reservation_enabled {
            self.count_rejected_reservation(user_label, RESERVATION_REJECTED_DISABLED);
            return SchedulerToFrontend {
                status: schedulerpb::SchedulerToFrontendStatus::ERROR as i32,
                error: ERR_QUEUE_RESERVATION_DISABLED.to_string(),
                queue_reservation_supported: false,
            };
        }
        let invalid = if msg.slots == 0 || msg.slots > i64::MAX as u64 {
            Some("invalid slot count")
        } else if msg.reservation_id.is_empty() {
            Some("invalid reservation ID")
        } else {
            None
        };
        if let Some(invalid) = invalid {
            self.count_rejected_reservation(user_label, RESERVATION_REJECTED_INVALID);
            return SchedulerToFrontend {
                status: schedulerpb::SchedulerToFrontendStatus::ERROR as i32,
                error: invalid.to_string(),
                queue_reservation_supported: false,
            };
        }
        let now = SystemTime::now();
        let key = mimir_common::queue::ReservationKey {
            owner: frontend_address.to_string(),
            id: msg.reservation_id.clone(),
        };
        let result = self
            .inner
            .queue
            .open_reservation(
                key,
                &msg.user_id,
                &msg.root_query_id,
                msg.slots as usize,
                now,
            )
            .await;
        let mut rejected_for_tenant = false;
        match &result {
            Ok(()) | Err(QueueError::Stopped) => {}
            Err(QueueError::ReservationRejected(rejected)) => {
                rejected_for_tenant = true;
                self.count_rejected_reservation(
                    user_label,
                    crate::scheduler::RESERVATION_REJECTED_PER_TENANT_LIMIT,
                );
                warn_log(
                    self.inner.log.as_ref(),
                    &rootqueryid::append_log_fields(
                        vec![
                            "msg".into(),
                            "rejected reservation because the tenant has too many outstanding requests".into(),
                            "tenant".into(),
                            msg.user_id.clone(),
                            "addr".into(),
                            frontend_address.to_string(),
                            "reservation_id".into(),
                            msg.reservation_id.clone(),
                            "requested".into(),
                            rejected.requested.to_string(),
                            "queued".into(),
                            rejected.queued.to_string(),
                            "idle".into(),
                            rejected.idle.to_string(),
                            "max_tenant_queue_size".into(),
                            rejected.max_tenant_queue_size.to_string(),
                        ],
                        &msg.root_query_id,
                    ),
                );
            }
            Err(QueueError::ReservationExists) => {
                self.count_rejected_reservation(user_label, RESERVATION_REJECTED_DUPLICATE);
            }
            Err(QueueError::ReservationExceedsCap) => {
                self.count_rejected_reservation(
                    user_label,
                    RESERVATION_REJECTED_SLOTS_ABOVE_LIMIT,
                );
            }
            Err(error) => {
                warn_log(
                    self.inner.log.as_ref(),
                    &rootqueryid::append_log_fields(
                        vec![
                            "msg".into(),
                            "rejected an invalid reservation".into(),
                            "addr".into(),
                            frontend_address.to_string(),
                            "reservation_id".into(),
                            msg.reservation_id.clone(),
                            "err".into(),
                            error.to_string(),
                        ],
                        &msg.root_query_id,
                    ),
                );
                self.count_rejected_reservation(user_label, RESERVATION_REJECTED_INVALID);
            }
        }
        if result.is_ok() || rejected_for_tenant {
            self.inner
                .active_users
                .read()
                .update_user_timestamp(&msg.user_id, now);
        }
        queue_error_response(result.err().as_ref())
    }

    fn count_rejected_reservation(&self, user_label: &str, reason: &str) {
        self.inner
            .metrics
            .rejected_reservations
            .with_label_values(&[user_label, reason])
            .inc();
        if !user_label.is_empty() {
            self.inner
                .active_users
                .read()
                .update_user_timestamp(user_label, SystemTime::now());
        }
    }

    pub async fn close_reservation(
        &self,
        frontend_address: &str,
        msg: &FrontendToScheduler,
        outcome: ReservationOutcome,
    ) -> SchedulerToFrontend {
        let key = mimir_common::queue::ReservationKey {
            owner: frontend_address.to_string(),
            id: msg.reservation_id.clone(),
        };
        let result = match outcome {
            ReservationOutcome::Completed => self.inner.queue.complete_reservation(key).await,
            _ => self.inner.queue.abort_reservation(key).await,
        };
        match result {
            Ok(Some(closed)) => self.count_closed_reservation(&closed),
            Ok(None) => debug_log(
                self.inner.log.as_ref(),
                &rootqueryid::append_log_fields(
                    vec![
                        "msg".into(),
                        "no open reservation to close".into(),
                        "addr".into(),
                        frontend_address.to_string(),
                        "reservation_id".into(),
                        msg.reservation_id.clone(),
                        "outcome".into(),
                        outcome.as_str().to_string(),
                    ],
                    &msg.root_query_id,
                ),
            ),
            Err(error) => log_queue_reservation_error(
                self.inner.log.as_ref(),
                "failed to close a reservation",
                &error,
                &[
                    ("addr", frontend_address),
                    ("reservation_id", &msg.reservation_id),
                    ("outcome", outcome.as_str()),
                ],
            ),
        }
        SchedulerToFrontend {
            status: schedulerpb::SchedulerToFrontendStatus::OK as i32,
            error: String::new(),
            queue_reservation_supported: false,
        }
    }

    pub(crate) fn count_closed_reservation(&self, closed: &mimir_common::queue::ClosedReservation) {
        self.inner
            .metrics
            .reservations_closed
            .with_label_values(&[&closed.tenant_id, closed.outcome.as_str()])
            .inc();
        self.inner
            .active_users
            .read()
            .update_user_timestamp(&closed.tenant_id, SystemTime::now());
    }

    pub async fn forward_error_to_frontend(
        &self,
        ctx: &RequestContext,
        req: &SchedulerRequest,
        request_err: &str,
    ) {
        let outcome = tokio::select! {
            biased;
            _ = ctx.cancelled() => cancelled_request_error_forward_outcome(ctx),
            outcome = self.forward_error_to_frontend_inner(ctx, req, request_err) => outcome,
        };
        self.inner
            .metrics
            .frontend_error_forwards
            .with_label_values(&[&outcome])
            .inc();
    }

    async fn forward_error_to_frontend_inner(
        &self,
        ctx: &RequestContext,
        req: &SchedulerRequest,
        request_err: &str,
    ) -> String {
        if ctx.is_cancelled() {
            let outcome = cancelled_request_error_forward_outcome(ctx);
            warn_log(
                self.inner.log.as_ref(),
                &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                    .into_iter()
                    .chain([
                        "msg".into(),
                        "not forwarding error to frontend, because the request context is cancelled"
                            .into(),
                        "frontend".into(),
                        req.frontend_addr.clone(),
                        "cause".into(),
                        ctx.cause_string().unwrap_or_default(),
                        "requestErr".into(),
                        request_err.to_string(),
                    ])
                    .collect::<Vec<_>>(),
            );
            return outcome;
        }
        let grpc_cfg = &self.inner.cfg.grpc_client_config;
        let tls = match grpc_cfg.tls_client_config() {
            Ok(tls) => tls,
            Err(error) => {
                warn_log(
                    self.inner.log.as_ref(),
                    &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                        .into_iter()
                        .chain([
                            "msg".into(),
                            "failed to create gRPC options for the connection to frontend to report error"
                                .into(),
                            "frontend".into(),
                            req.frontend_addr.clone(),
                            "err".into(),
                            error,
                            "requestErr".into(),
                            request_err.to_string(),
                        ])
                        .collect::<Vec<_>>(),
                );
                return "other".to_string();
            }
        };
        let connector = match crate::grpc_client::connector_for(
            tls,
            grpc_cfg.tls_enabled,
            grpc_cfg.connect_timeout,
        ) {
            Ok(connector) => connector,
            Err(error) => {
                warn_log(
                    self.inner.log.as_ref(),
                    &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                        .into_iter()
                        .chain([
                            "msg".into(),
                            "failed to create gRPC options for the connection to frontend to report error"
                                .into(),
                            "frontend".into(),
                            req.frontend_addr.clone(),
                            "err".into(),
                            error,
                            "requestErr".into(),
                            request_err.to_string(),
                        ])
                        .collect::<Vec<_>>(),
                );
                return "other".to_string();
            }
        };
        // The frontend callback address is always host:port; the connector's HTTP default
        // ports must not turn a portless address into a dial to port 80.
        if !frontend_addr_has_explicit_port(&req.frontend_addr) {
            return "unavailable".to_string();
        }
        let channel = match tonic::transport::Endpoint::from_shared(format!(
            "http://{}",
            req.frontend_addr
        )) {
            Ok(endpoint) => {
                let endpoint = match grpc_cfg.apply_to_endpoint(endpoint) {
                    Ok(endpoint) => endpoint,
                    Err(error) => {
                        warn_log(
                            self.inner.log.as_ref(),
                            &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                                .into_iter()
                                .chain([
                                    "msg".into(),
                                    "failed to create gRPC options for the connection to frontend to report error"
                                        .into(),
                                    "frontend".into(),
                                    req.frontend_addr.clone(),
                                    "err".into(),
                                    error,
                                    "requestErr".into(),
                                    request_err.to_string(),
                                ])
                                .collect::<Vec<_>>(),
                        );
                        return "other".to_string();
                    }
                };
                match endpoint.connect_with_connector(connector).await {
                    Ok(channel) => channel,
                    Err(_) => return "unavailable".to_string(),
                }
            }
            Err(error) => {
                warn_log(
                    self.inner.log.as_ref(),
                    &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                        .into_iter()
                        .chain([
                            "msg".into(),
                            "failed to create gRPC options for the connection to frontend to report error"
                                .into(),
                            "frontend".into(),
                            req.frontend_addr.clone(),
                            "err".into(),
                            error.to_string(),
                            "requestErr".into(),
                            request_err.to_string(),
                        ])
                        .collect::<Vec<_>>(),
                );
                return "other".to_string();
            }
        };
        let channel = mimir_common::grpc_compression::GrpcCompressionChannel::new(
            channel,
            &grpc_cfg.grpc_compression,
            grpc_cfg.max_recv_msg_size.max(0) as usize,
            grpc_cfg.max_send_msg_size.max(0) as usize,
        );
        let mut client =
            mimir_proto::frontendv2pb::frontend_for_querier_client::FrontendForQuerierClient::new(
                channel,
            )
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX);
        let mut metadata = tonic::metadata::MetadataMap::new();
        let _ = inject_org_id_into_grpc_metadata(&mut metadata, &req.user_id);
        if req.http_request.is_some() {
            let label = &grpc_cfg.cluster_validation_label;
            if !label.is_empty() {
                let Ok(value) = label.parse() else { return "other".to_string() };
                metadata.insert("x-cluster", value);
            }
            let request = mimir_proto::frontendv2pb::QueryResultRequest {
                query_id: req.query_id,
                http_response: Some(HttpResponse {
                    code: 500,
                    headers: Vec::new(),
                    body: request_err.as_bytes().to_vec().into(),
                }),
                stats: None,
            };
            let mut tonic_request = tonic::Request::new(request);
            *tonic_request.metadata_mut() = metadata;
            let result = client.query_result(tonic_request).await.map_err(|status| {
                if label.is_empty() || !is_invalid_cluster_label(&status) {
                    return status;
                }
                let method = "/frontendv2pb.FrontendForQuerier/QueryResult";
                let message = format!("request rejected by the server: {}", status.message());
                self.inner.metrics.invalid_cluster_validation.with_label_values(&[method]).inc();
                self.inner.log.log(LogLevel::Warn, &[("msg", &message), ("method", method), ("cluster_validation_label", label)]);
                Status::internal(message)
            });
            match result {
                Ok(_) => "success".to_string(),
                Err(status) => {
                    let outcome = frontend_error_forward_outcome(ctx, &status);
                    warn_log(
                        self.inner.log.as_ref(),
                        &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                            .into_iter()
                            .chain([
                                "msg".into(),
                                "failed to forward error to frontend".into(),
                                "frontend".into(),
                                req.frontend_addr.clone(),
                                "err".into(),
                                status.to_string(),
                                "requestErr".into(),
                                request_err.to_string(),
                            ])
                            .collect::<Vec<_>>(),
                    );
                    outcome
                }
            }
        } else {
            let (tx, rx) = mpsc::channel(1);
            let _ = tx
                .send(mimir_proto::frontendv2pb::QueryResultStreamRequest {
                    query_id: req.query_id,
                    data: Some(
                        mimir_proto::frontendv2pb::query_result_stream_request::Data::Error(
                            mimir_proto::querierpb::Error {
                                r#type: mimir_proto::cortexpb::QueryErrorType::Internal as i32,
                                message: request_err.to_string(),
                            },
                        ),
                    ),
                })
                .await;
            drop(tx);
            let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
            let mut tonic_request = tonic::Request::new(stream);
            *tonic_request.metadata_mut() = metadata;
            match client.query_result_stream(tonic_request).await {
                Ok(_) => "success".to_string(),
                Err(status) => {
                    let outcome = frontend_error_forward_outcome(ctx, &status);
                    warn_log(
                        self.inner.log.as_ref(),
                        &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                            .into_iter()
                            .chain([
                                "msg".into(),
                                "failed to close stream to frontend after forwarding error".into(),
                                "frontend".into(),
                                req.frontend_addr.clone(),
                                "err".into(),
                                status.to_string(),
                                "requestErr".into(),
                                request_err.to_string(),
                            ])
                            .collect::<Vec<_>>(),
                    );
                    outcome
                }
            }
        }
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    pub async fn frontend_loop_with_io<T: FrontendLoopIo>(&self, io: &mut T) -> Result<(), Status> {
        self.frontend_loop_fast(&mut DynFrontendIo(io)).await
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    pub async fn frontend_loop_channel(&self, io: &mut ChannelFrontendLoopIo) -> Result<(), Status> {
        self.frontend_loop_fast(io).await
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    async fn frontend_loop_fast<T: FastFrontendIo>(&self, io: &mut T) -> Result<(), Status> {
        let init = match io.recv().await? {
            Some(msg) => msg,
            None => return Err(Status::unknown("no frontend address")),
        };
        let (frontend_address, frontend_ctx) = self.frontend_connected(&init).await?;
        let result = self
            .frontend_loop_after_init(io, &frontend_address, &frontend_ctx)
            .await;
        self.frontend_disconnected(&frontend_address).await;
        result
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    async fn frontend_loop_after_init<T: FastFrontendIo>(
        &self,
        io: &mut T,
        frontend_address: &Arc<str>,
        frontend_ctx: &RequestContext,
    ) -> Result<(), Status> {
        if self.is_running() {
            io.send(SchedulerToFrontend {
                status: schedulerpb::SchedulerToFrontendStatus::OK as i32,
                error: String::new(),
                queue_reservation_supported: self.inner.cfg.queue_reservation_enabled,
            })
            .await?;
        }
        while self.is_running() {
            let Some(msg) = io.recv().await? else {
                return Ok(());
            };
            if !self.is_running() {
                break;
            }
            let mut ok_reserve_msg = None;
            let response = match schedulerpb::FrontendToSchedulerType::try_from(msg.r#type) {
                Ok(schedulerpb::FrontendToSchedulerType::ENQUEUE) => {
                    let query_id = msg.query_id;
                    let rejected = self
                        .enqueue_request_owned(frontend_address, msg, frontend_ctx)
                        .err();
                    if let Some(rejected) = &rejected {
                        match &rejected.error {
                            QueueError::TooManyRequests | QueueError::ReservationRejected(_) => {
                                warn_log(
                                    self.inner.log.as_ref(),
                                    &request_log_fields(
                                        &rejected.user_id,
                                        query_id,
                                        &rejected.root_query_id,
                                    )
                                    .into_iter()
                                    .chain([
                                        "msg".into(),
                                        "rejected request because the tenant has too many outstanding requests"
                                            .into(),
                                        "addr".into(),
                                        frontend_address.to_string(),
                                    ])
                                    .collect::<Vec<_>>(),
                                );
                            }
                            QueueError::ReservationNoIdleSlot
                            | QueueError::ReservationOtherTenant => {
                                warn_log(
                                    self.inner.log.as_ref(),
                                    &request_log_fields(
                                        &rejected.user_id,
                                        query_id,
                                        &rejected.root_query_id,
                                    )
                                    .into_iter()
                                    .chain([
                                        "msg".into(),
                                        "rejected a sub-request that breaks the reservation contract"
                                            .into(),
                                        "addr".into(),
                                        frontend_address.to_string(),
                                        "reservation_id".into(),
                                        rejected.reservation_id.clone(),
                                        "err".into(),
                                        rejected.error.to_string(),
                                    ])
                                    .collect::<Vec<_>>(),
                                );
                            }
                            _ => {}
                        }
                    }
                    queue_error_response(rejected.as_ref().map(|rejected| &rejected.error))
                }
                Ok(schedulerpb::FrontendToSchedulerType::RESERVE) => {
                    let response = self.create_reservation(frontend_address, &msg).await;
                    if response.status == schedulerpb::SchedulerToFrontendStatus::OK as i32 {
                        ok_reserve_msg = Some(msg);
                    }
                    response
                }
                Ok(schedulerpb::FrontendToSchedulerType::COMPLETE_RESERVATION) => {
                    self.close_reservation(frontend_address, &msg, ReservationOutcome::Completed)
                        .await
                }
                Ok(schedulerpb::FrontendToSchedulerType::CANCEL) => {
                    if msg.query_id == 0 && !msg.reservation_id.is_empty() {
                        self.close_reservation(frontend_address, &msg, ReservationOutcome::Aborted)
                            .await
                    } else {
                        if let Some(entry) = self.remove_pending(frontend_address, msg.query_id) {
                            entry.ctx().cancel("frontend cancelled query");
                            self.inner
                                .queue
                                .inner
                                .query_component_utilization
                                .mark_request_completed_fast(frontend_address, msg.query_id);
                        }
                        SchedulerToFrontend {
                            status: schedulerpb::SchedulerToFrontendStatus::OK as i32,
                            error: String::new(),
                            queue_reservation_supported: false,
                        }
                    }
                }
                _ => return Err(Status::unknown("unknown request type")),
            };
            if let Err(error) = io.send(response).await {
                if let Some(msg) = ok_reserve_msg {
                    self.close_reservation(frontend_address, &msg, ReservationOutcome::Aborted)
                        .await;
                }
                return Err(error);
            }
        }
        io.send(SchedulerToFrontend {
            status: schedulerpb::SchedulerToFrontendStatus::SHUTTING_DOWN as i32,
            error: String::new(),
            queue_reservation_supported: false,
        })
        .await
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    pub async fn querier_loop_with_io<T: QuerierLoopIo>(
        &self,
        io: &mut T,
        consumer_ctx: mimir_common::queue::consumer_connections::ConsumerContext,
    ) -> Result<(), Status> {
        self.querier_loop_fast(&mut DynQuerierIo(io), consumer_ctx).await
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    pub async fn querier_loop_channel(
        &self,
        io: &mut ChannelQuerierLoopIo,
        consumer_ctx: mimir_common::queue::consumer_connections::ConsumerContext,
    ) -> Result<(), Status> {
        self.querier_loop_fast(io, consumer_ctx).await
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    async fn querier_loop_fast<T: FastQuerierIo>(
        &self,
        io: &mut T,
        consumer_ctx: mimir_common::queue::consumer_connections::ConsumerContext,
    ) -> Result<(), Status> {
        let first = io.recv().await?.unwrap_or_default();
        let querier_id = first.querier_id;
        let conn = mimir_common::queue::ConsumerWorkerConn::new_unregistered(
            consumer_ctx.clone(),
            querier_id.clone(),
        );
        // Ensure a disconnected querier's consumer-worker connection is canceled even if the
        // task is aborted while waiting in the queue.
        let _cancel_on_drop = CancelOnDrop(consumer_ctx);
        let conn = self
            .inner
            .queue
            .await_register_querier_worker_conn(conn)
            .await
            .map_err(|error| transform_request_queue_error(error, self.is_running()))?;
        let result = self.querier_loop_registered(io, &conn, &querier_id).await;
        self.inner.queue.submit_unregister_querier_worker_conn(conn);
        result
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    async fn querier_loop_registered<T: FastQuerierIo>(
        &self,
        io: &mut T,
        conn: &mimir_common::queue::ConsumerWorkerConn,
        querier_id: &str,
    ) -> Result<(), Status> {
        let mut last_tenant_idx = mimir_common::queue::first_tenant();
        let (response_tx, mut response_rx) = mpsc::unbounded_channel();
        let mut probe = ConsumerWorkerDequeueRequest {
            conn: conn.clone(),
            last_tenant_index: last_tenant_idx,
            response_tx,
            response_rx: None,
        };
        let mut queue_duration_cache: QueueDurationCache = QueueDurationCache::new();
        while self.is_running_or_stopping() {
            // Go's ConsumerWorkerConn uses the gRPC stream context, which is canceled as soon
            // as the querier disconnects. tonic has no stream context, so watch the inbound
            // stream alongside the queue wait: EOF/error means the querier is gone and the
            // queue must stop tracking its worker connection.
            let dequeued = tokio::select! {
                dequeued = self.inner.queue.await_request_for_querier_fast(&mut probe, &mut response_rx, last_tenant_idx) => dequeued,
                incoming = io.recv() => {
                    return match incoming {
                        Ok(Some(_)) => Err(Status::internal("unexpected message from querier")),
                        Ok(None) => Ok(()),
                        Err(error) => Err(error),
                    };
                }
            };
            let (item, idx) = match dequeued {
                Ok(dequeued) => dequeued,
                Err(DequeueError::Queue(error)) => {
                    return Err(transform_request_queue_error(error, self.is_running()));
                }
                Err(DequeueError::WrongItemType) => {
                    return Err(Status::internal("queued item has wrong type"));
                }
            };
            last_tenant_idx = idx;
            let (meta, payload) = item.into_parts();
            let queue_time = SystemTime::now()
                .duration_since(meta.enqueue_time)
                .unwrap_or(Duration::ZERO);
            queue_duration_cache.observe(
                &self.inner.metrics.queue_duration,
                &meta.user_id,
                &meta.additional_queue_dimensions,
                queue_time.as_secs_f64(),
            );
            let queued = meta.queue_span.lock().take();
            let queue_context = match (queued, self.trace_runtime()) {
                (Some(span), Some(rt)) => span.end(rt),
                _ => tracing::TraceContext::default(),
            };
            if meta.ctx.is_cancelled() {
                self.inner
                    .metrics
                    .cancelled_requests
                    .with_label_values(&[
                        &meta.user_id,
                        "queued",
                        &cancel_reason(&meta.ctx),
                    ])
                    .inc();
                self.remove_pending(&meta.frontend_addr, meta.query_id);
                self.inner
                    .queue
                    .inner
                    .query_component_utilization
                    .mark_request_completed_fast(&meta.frontend_addr, meta.query_id);
                meta.finish_reserved_sub_request();
                last_tenant_idx = last_tenant_idx.reuse_last_tenant();
                continue;
            }
            let result = self
                .forward_request_to_querier(io, querier_id, &meta, payload, queue_time, &queue_context)
                .await;
            meta.finish_reserved_sub_request();
            result?;
        }
        Err(Status::unknown(ERR_SCHEDULER_IS_NOT_RUNNING))
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    async fn forward_request_to_querier<T: FastQuerierIo>(
        &self,
        io: &mut T,
        querier_id: &str,
        meta: &RequestMeta,
        payload: Option<schedulerpb::frontend_to_scheduler::Payload>,
        queue_time: Duration,
        queue_context: &tracing::TraceContext,
    ) -> Result<(), Status> {
        meta.mark_dispatched();
        self.inner
            .queue
            .inner
            .query_component_utilization
            .mark_request_sent_fast(
                &meta.frontend_addr,
                meta.query_id,
                meta.expected_query_component_str(),
            );
        let _guard = RequestCompletionGuard {
            scheduler: self,
            meta,
        };
        let runtime = self.trace_runtime();
        let forward = runtime.map(|rt| QueueSpan::start(rt, "forwardRequestToQuerier", queue_context, || vec![string_attr("querier_id", querier_id)]));
        let message = SchedulerToQuerier {
            query_id: meta.query_id,
            frontend_address: meta.frontend_addr.to_string(),
            user_id: meta.user_id.clone(),
            stats_enabled: meta.stats_enabled,
            queue_time_nanos: queue_time.as_nanos() as i64,
            root_query_id: meta.root_query_id.clone(),
            payload: payload.map(|payload| match payload {
                schedulerpb::frontend_to_scheduler::Payload::HttpRequest(request) => {
                    schedulerpb::scheduler_to_querier::Payload::HttpRequest(request)
                }
                schedulerpb::frontend_to_scheduler::Payload::ProtobufRequest(request) => {
                    schedulerpb::scheduler_to_querier::Payload::ProtobufRequest(request)
                }
            }),
        };
        let sent = if message.payload.is_none() {
            Err(Status::unknown("queued request contains neither a HTTP nor a Protobuf payload, this should never happen"))
        } else {
            io.send(message).await
        };
        if let (Some(rt), Some(mut span)) = (runtime, forward) {
            if let Err(error) = &sent { span.record_error(error.message(), true); }
            span.end(rt);
        }
        if let Err(error) = sent {
            let message = format!(
                "failed to send query to querier '{}': {}",
                querier_id, error
            );
            self.inner
                .metrics
                .querier_request_failures
                .with_label_values(&[&meta.user_id])
                .inc();
            self.forward_error_to_frontend(&meta.ctx, &meta.to_pending_scheduler_request(), &message)
                .await;
            return Err(Status::unknown(message));
        }
        let receive = tokio::select! {
            biased;
            _ = meta.ctx.cancelled() => {
                self.inner
                    .metrics
                    .cancelled_requests
                    .with_label_values(&[
                        &meta.user_id,
                        "dispatched",
                        &cancel_reason(&meta.ctx),
                    ])
                    .inc();
                return Err(Status::cancelled(
                    meta.ctx
                        .cause_string()
                        .unwrap_or_else(|| "context canceled".to_string()),
                ));
            }
            result = io.recv() => result,
        };
        match receive {
            Ok(Some(_)) => Ok(()),
            Ok(None) => {
                let message = format!(
                    "failed to receive response from querier '{}': EOF",
                    querier_id
                );
                self.inner
                    .metrics
                    .querier_request_failures
                    .with_label_values(&[&meta.user_id])
                    .inc();
                self.forward_error_to_frontend(&meta.ctx, &meta.to_pending_scheduler_request(), &message)
                    .await;
                Err(Status::unknown(message))
            }
            Err(error) => {
                let message = format!(
                    "failed to receive response from querier '{}': {}",
                    querier_id, error
                );
                self.inner
                    .metrics
                    .querier_request_failures
                    .with_label_values(&[&meta.user_id])
                    .inc();
                self.forward_error_to_frontend(&meta.ctx, &meta.to_pending_scheduler_request(), &message)
                    .await;
                Err(Status::unknown(message))
            }
        }
    }

    pub async fn notify_querier_shutdown(
        &self,
        request: &schedulerpb::NotifyQuerierShutdownRequest,
    ) -> schedulerpb::NotifyQuerierShutdownResponse {
        self.inner
            .queue
            .submit_notify_querier_shutdown(request.querier_id.clone());
        schedulerpb::NotifyQuerierShutdownResponse {}
    }
}

fn is_invalid_cluster_label(status: &Status) -> bool {
    use mimir_proto::grpcutilpb::{decode_status_details, unpack_any, ErrorCause, ErrorDetails, GRPCUTIL_ERROR_DETAILS_TYPE_URL};
    let Ok(status) = decode_status_details(status) else { return false };
    let [detail] = status.details.as_slice() else { return false };
    unpack_any::<ErrorDetails>(detail, GRPCUTIL_ERROR_DETAILS_TYPE_URL)
        .and_then(Result::ok)
        .is_some_and(|details| details.cause == ErrorCause::WrongClusterValidationLabel as i32)
}

struct CancelOnDrop(
    mimir_common::queue::consumer_connections::ConsumerContext,
);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct RequestCompletionGuard<'a> {
    scheduler: &'a crate::scheduler::Scheduler,
    meta: &'a RequestMeta,
}

impl Drop for RequestCompletionGuard<'_> {
    fn drop(&mut self) {
        let meta = self.meta;
        self.scheduler
            .inner
            .queue
            .inner
            .query_component_utilization
            .mark_request_completed_fast(&meta.frontend_addr, meta.query_id);
        self.scheduler.remove_pending(&meta.frontend_addr, meta.query_id);
        meta.ctx.cancel_request_complete();
    }
}

pub(crate) struct EnqueueRejected {
    pub(crate) error: QueueError,
    pub(crate) user_id: String,
    pub(crate) root_query_id: String,
    pub(crate) reservation_id: String,
}

struct DurationKey<'a>(&'a str, &'a str);

impl std::hash::Hash for DurationKey<'_> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash(state);
        self.1.hash(state);
    }
}

impl hashbrown::Equivalent<(String, String)> for DurationKey<'_> {
    fn equivalent(&self, key: &(String, String)) -> bool {
        self.0 == key.0 && self.1 == key.1
    }
}

const QUEUE_DURATION_CACHE_LIMIT: usize = 1024;

struct QueueDurationCache(
    hashbrown::HashMap<(String, String), Arc<mimir_common::native_histogram::Histogram>>,
);

impl QueueDurationCache {
    fn new() -> Self {
        Self(hashbrown::HashMap::new())
    }

    fn observe(
        &mut self,
        vec: &mimir_common::native_histogram::HistogramVec,
        user_id: &str,
        additional_queue_dimensions: &[String],
        seconds: f64,
    ) {
        let additional: std::borrow::Cow<'_, str> = match additional_queue_dimensions {
            [] => std::borrow::Cow::Borrowed(""),
            [single] => std::borrow::Cow::Borrowed(single.as_str()),
            many => std::borrow::Cow::Owned(many.join(":")),
        };
        if let Some(histogram) = self.0.get(&DurationKey(user_id, &additional)) {
            histogram.observe(seconds);
            return;
        }
        let histogram = vec.with_label_values(&[user_id, &additional]);
        histogram.observe(seconds);
        if self.0.len() >= QUEUE_DURATION_CACHE_LIMIT {
            self.0.clear();
        }
        self.0
            .insert((user_id.to_string(), additional.into_owned()), histogram);
    }
}

fn transform_request_queue_error(error: QueueError, is_running: bool) -> Status {
    if matches!(error, QueueError::Stopped) && !is_running {
        Status::unknown(ERR_SCHEDULER_IS_NOT_RUNNING)
    } else {
        Status::unknown(error.to_string())
    }
}

pub(crate) fn parent_span_context_for_message(
    msg: &FrontendToScheduler,
    propagators: &tracing::PropagatorSet,
) -> tracing::TraceContext {
    match &msg.payload {
        Some(schedulerpb::frontend_to_scheduler::Payload::HttpRequest(request)) => {
            mimir_common::httpgrpcutil::extract_from_httpgrpc_request(request, propagators)
        }
        Some(schedulerpb::frontend_to_scheduler::Payload::ProtobufRequest(request)) => {
            let metadata = schedulerpb::metadata_slice_to_map(&request.metadata);
            let headers = metadata.iter().filter_map(|(key, values)| {
                values
                    .first()
                    .map(|value| (key.as_str(), value.as_str()))
            });
            tracing::extract_from_exact_headers(headers, propagators)
        }
        None => mimir_common::tracing::TraceContext::default(),
    }
}

#[async_trait]
pub trait FrontendLoopIo: Send {
    async fn recv(&mut self) -> Result<Option<FrontendToScheduler>, Status>;
    async fn send(&mut self, message: SchedulerToFrontend) -> Result<(), Status>;
}

#[async_trait]
pub trait QuerierLoopIo: Send {
    async fn recv(&mut self) -> Result<Option<schedulerpb::QuerierToScheduler>, Status>;
    async fn send(&mut self, message: SchedulerToQuerier) -> Result<(), Status>;
    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    async fn send_error(&mut self, error: Status) -> Result<(), Status>;
}

#[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
pub(crate) trait FastFrontendIo: Send {
    fn recv(&mut self) -> impl Future<Output = Result<Option<FrontendToScheduler>, Status>> + Send;
    fn send(
        &mut self,
        message: SchedulerToFrontend,
    ) -> impl Future<Output = Result<(), Status>> + Send;
}

#[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
pub(crate) trait FastQuerierIo: Send {
    fn recv(
        &mut self,
    ) -> impl Future<Output = Result<Option<schedulerpb::QuerierToScheduler>, Status>> + Send;
    fn send(
        &mut self,
        message: SchedulerToQuerier,
    ) -> impl Future<Output = Result<(), Status>> + Send;
}

struct DynFrontendIo<'a, T>(&'a mut T);

impl<T: FrontendLoopIo> FastFrontendIo for DynFrontendIo<'_, T> {
    fn recv(&mut self) -> impl Future<Output = Result<Option<FrontendToScheduler>, Status>> + Send {
        FrontendLoopIo::recv(&mut *self.0)
    }

    fn send(
        &mut self,
        message: SchedulerToFrontend,
    ) -> impl Future<Output = Result<(), Status>> + Send {
        FrontendLoopIo::send(&mut *self.0, message)
    }
}

struct DynQuerierIo<'a, T>(&'a mut T);

impl<T: QuerierLoopIo> FastQuerierIo for DynQuerierIo<'_, T> {
    fn recv(
        &mut self,
    ) -> impl Future<Output = Result<Option<schedulerpb::QuerierToScheduler>, Status>> + Send {
        QuerierLoopIo::recv(&mut *self.0)
    }

    fn send(
        &mut self,
        message: SchedulerToQuerier,
    ) -> impl Future<Output = Result<(), Status>> + Send {
        QuerierLoopIo::send(&mut *self.0, message)
    }
}

pub struct ChannelFrontendLoopIo {
    incoming: tonic::Streaming<FrontendToScheduler>,
    outgoing: mpsc::UnboundedSender<Result<SchedulerToFrontend, Status>>,
}

impl ChannelFrontendLoopIo {
    pub fn new(
        incoming: tonic::Streaming<FrontendToScheduler>,
        outgoing: mpsc::UnboundedSender<Result<SchedulerToFrontend, Status>>,
    ) -> Self {
        Self { incoming, outgoing }
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    pub async fn send_error(&mut self, error: Status) -> Result<(), Status> {
        self.outgoing
            .send(Err(error))
            .map_err(|_| Status::unavailable("frontend stream closed"))
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    fn send_message(&self, message: SchedulerToFrontend) -> Result<(), Status> {
        self.outgoing
            .send(Ok(message))
            .map_err(|_| Status::unavailable("frontend stream closed"))
    }
}

impl FastFrontendIo for ChannelFrontendLoopIo {
    fn recv(&mut self) -> impl Future<Output = Result<Option<FrontendToScheduler>, Status>> + Send {
        self.incoming.message()
    }

    fn send(
        &mut self,
        message: SchedulerToFrontend,
    ) -> impl Future<Output = Result<(), Status>> + Send {
        std::future::ready(self.send_message(message))
    }
}

#[async_trait]
impl FrontendLoopIo for ChannelFrontendLoopIo {
    async fn recv(&mut self) -> Result<Option<FrontendToScheduler>, Status> {
        self.incoming.message().await
    }

    async fn send(&mut self, message: SchedulerToFrontend) -> Result<(), Status> {
        self.send_message(message)
    }
}

pub struct ChannelQuerierLoopIo {
    incoming: tonic::Streaming<schedulerpb::QuerierToScheduler>,
    outgoing: mpsc::UnboundedSender<Result<SchedulerToQuerier, Status>>,
}

impl ChannelQuerierLoopIo {
    pub fn new(
        incoming: tonic::Streaming<schedulerpb::QuerierToScheduler>,
        outgoing: mpsc::UnboundedSender<Result<SchedulerToQuerier, Status>>,
    ) -> Self {
        Self { incoming, outgoing }
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    pub async fn send_error(&mut self, error: Status) -> Result<(), Status> {
        self.outgoing
            .send(Err(error))
            .map_err(|_| Status::unavailable("querier stream closed"))
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    fn send_message(&self, message: SchedulerToQuerier) -> Result<(), Status> {
        self.outgoing
            .send(Ok(message))
            .map_err(|_| Status::unavailable("querier stream closed"))
    }
}

impl FastQuerierIo for ChannelQuerierLoopIo {
    fn recv(
        &mut self,
    ) -> impl Future<Output = Result<Option<schedulerpb::QuerierToScheduler>, Status>> + Send {
        self.incoming.message()
    }

    fn send(
        &mut self,
        message: SchedulerToQuerier,
    ) -> impl Future<Output = Result<(), Status>> + Send {
        std::future::ready(self.send_message(message))
    }
}

#[async_trait]
impl QuerierLoopIo for ChannelQuerierLoopIo {
    async fn recv(&mut self) -> Result<Option<schedulerpb::QuerierToScheduler>, Status> {
        self.incoming.message().await
    }

    async fn send(&mut self, message: SchedulerToQuerier) -> Result<(), Status> {
        self.send_message(message)
    }

    async fn send_error(&mut self, error: Status) -> Result<(), Status> {
        ChannelQuerierLoopIo::send_error(self, error).await
    }
}

pub fn frontend_response_stream(
    rx: mpsc::UnboundedReceiver<Result<SchedulerToFrontend, Status>>,
) -> impl Stream<Item = Result<SchedulerToFrontend, Status>> + Send + 'static {
    tokio_stream::wrappers::UnboundedReceiverStream::new(rx)
}

pub fn querier_response_stream(
    rx: mpsc::UnboundedReceiver<Result<SchedulerToQuerier, Status>>,
) -> impl Stream<Item = Result<SchedulerToQuerier, Status>> + Send + 'static {
    tokio_stream::wrappers::UnboundedReceiverStream::new(rx)
}

#[allow(dead_code)]
fn _unused(_: HashMap<String, String>, _: LogLevel, _: &dyn Logger, _: SpanAttrValue) {}

fn frontend_addr_has_explicit_port(frontend_addr: &str) -> bool {
    format!("http://{frontend_addr}")
        .parse::<tonic::transport::Uri>()
        .is_ok_and(|uri| uri.port_u16().is_some())
}

#[cfg(test)]
mod frontend_addr_tests {
    use super::frontend_addr_has_explicit_port;

    #[test]
    fn frontend_callback_address_requires_an_explicit_port() {
        for addr in ["127.0.0.1:9095", "frontend.svc:9095", "[::1]:9095", "[fc99::9a]:9095"] {
            assert!(frontend_addr_has_explicit_port(addr), "{addr}");
        }
        for addr in ["127.0.0.1", "frontend.svc", "[::1]"] {
            assert!(!frontend_addr_has_explicit_port(addr), "{addr}");
        }
    }

    #[test]
    fn parent_span_context_uses_exact_keys_and_first_value_for_http_and_protobuf() {
        use mimir_common::tracing::PropagatorSet;
        use mimir_proto::httpgrpcpb::{Header, HttpRequest};
        use mimir_proto::schedulerpb::{
            frontend_to_scheduler, FrontendToScheduler, MetadataItem, ProtobufRequest,
        };

        let caller_tp = "00-11111111111111111111111111111111-9999999999999999-01";
        let frontend_tp = "00-11111111111111111111111111111111-2222222222222222-01";
        let http_msg = FrontendToScheduler {
            payload: Some(frontend_to_scheduler::Payload::HttpRequest(HttpRequest {
                method: "GET".to_string(),
                url: "/prometheus/api/v1/query".to_string(),
                headers: vec![
                    Header {
                        key: "Traceparent".to_string(),
                        values: vec![caller_tp.to_string()],
                    },
                    Header {
                        key: "Baggage".to_string(),
                        values: vec!["caller=upstream".to_string()],
                    },
                    Header {
                        key: "traceparent".to_string(),
                        values: vec![],
                    },
                    Header {
                        key: "traceparent".to_string(),
                        values: vec![frontend_tp.to_string()],
                    },
                    Header {
                        key: "baggage".to_string(),
                        values: vec!["frontend=local".to_string(), "extra=ignored".to_string()],
                    },
                ],
                body: Default::default(),
            })),
            ..Default::default()
        };

        for propagators in [
            PropagatorSet::from_spec("tracecontext,baggage"),
            PropagatorSet::default(),
        ] {
            let extracted = super::parent_span_context_for_message(&http_msg, &propagators);
            assert!(extracted.is_valid());
            assert_eq!(extracted.span_id_hex(), "2222222222222222");
            assert_eq!(extracted.baggage.as_deref(), Some("frontend=local"));
        }

        let w3c_only = PropagatorSet::from_spec("tracecontext");
        let extracted_w3c = super::parent_span_context_for_message(&http_msg, &w3c_only);
        assert_eq!(extracted_w3c.span_id_hex(), "2222222222222222");
        assert_eq!(extracted_w3c.baggage, None);

        let proto_msg = FrontendToScheduler {
            payload: Some(frontend_to_scheduler::Payload::ProtobufRequest(
                ProtobufRequest {
                    payload: None,
                    metadata: vec![
                        MetadataItem {
                            key: "Traceparent".to_string(),
                            value: vec![caller_tp.to_string()],
                        },
                        MetadataItem {
                            key: "Baggage".to_string(),
                            value: vec!["caller=upstream".to_string()],
                        },
                        MetadataItem {
                            key: "traceparent".to_string(),
                            value: vec![frontend_tp.to_string(), caller_tp.to_string()],
                        },
                        MetadataItem {
                            key: "baggage".to_string(),
                            value: vec!["frontend=local".to_string(), "second=ignored".to_string()],
                        },
                    ],
                },
            )),
            ..Default::default()
        };
        let proto_extracted =
            super::parent_span_context_for_message(&proto_msg, &PropagatorSet::default());
        assert_eq!(proto_extracted.span_id_hex(), "2222222222222222");
        assert_eq!(proto_extracted.baggage.as_deref(), Some("frontend=local"));

        // Reversed propagator order on conflicting lowercase W3C and Jaeger headers.
        let conflict_msg = FrontendToScheduler {
            payload: Some(frontend_to_scheduler::Payload::HttpRequest(HttpRequest {
                headers: vec![
                    Header {
                        key: "traceparent".to_string(),
                        values: vec![
                            "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1111111111111111-01".to_string(),
                        ],
                    },
                    Header {
                        key: "tracestate".to_string(),
                        values: vec!["vendor=w3c".to_string()],
                    },
                    Header {
                        key: "uber-trace-id".to_string(),
                        values: vec![
                            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb:2222222222222222:0:1".to_string(),
                        ],
                    },
                ],
                ..Default::default()
            })),
            ..Default::default()
        };
        let w3c_wins = super::parent_span_context_for_message(
            &conflict_msg,
            &PropagatorSet::from_spec("jaeger,tracecontext"),
        );
        assert_eq!(w3c_wins.span_id_hex(), "1111111111111111");
        assert_eq!(w3c_wins.tracestate.as_deref(), Some("vendor=w3c"));

        let jaeger_wins = super::parent_span_context_for_message(
            &conflict_msg,
            &PropagatorSet::from_spec("tracecontext,jaeger"),
        );
        assert_eq!(jaeger_wins.span_id_hex(), "2222222222222222");
        assert_eq!(jaeger_wins.tracestate, None);

        // Go dskit JaegerDebuggingPropagator reads literal "Jaeger-Debug-Id", not lowercase.
        let debug_http_msg = FrontendToScheduler {
            payload: Some(frontend_to_scheduler::Payload::HttpRequest(HttpRequest {
                headers: vec![
                    Header {
                        key: "jaeger-debug-id".to_string(),
                        values: vec!["ignored-lower".to_string()],
                    },
                    Header {
                        key: "Jaeger-Debug-Id".to_string(),
                        values: vec!["dbg-http-1".to_string()],
                    },
                ],
                ..Default::default()
            })),
            ..Default::default()
        };
        let dbg_http =
            super::parent_span_context_for_message(&debug_http_msg, &PropagatorSet::default());
        assert_eq!(dbg_http.jaeger_debug_id.as_deref(), Some("dbg-http-1"));

        let lower_proto_msg = FrontendToScheduler {
            payload: Some(frontend_to_scheduler::Payload::ProtobufRequest(
                ProtobufRequest {
                    payload: None,
                    metadata: vec![
                        MetadataItem {
                            key: "jaeger-debug-id".to_string(),
                            value: vec!["ignored-lower".to_string()],
                        },
                        MetadataItem {
                            key: "Jaeger-Debug-Id".to_string(),
                            value: vec!["dbg-proto-2".to_string()],
                        },
                    ],
                },
            )),
            ..Default::default()
        };
        let dbg_proto =
            super::parent_span_context_for_message(&lower_proto_msg, &PropagatorSet::default());
        assert_eq!(dbg_proto.jaeger_debug_id.as_deref(), Some("dbg-proto-2"));
    }
}

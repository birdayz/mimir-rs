//! Ported from github.com/grafana/mimir/pkg/frontend/v2/.

pub mod frontend;
pub mod frontend_scheduler_adapter;
pub mod frontend_scheduler_worker;
pub mod frontendv2pb;
pub mod queue_reservation;
pub mod remoteexec;

pub use frontend::{
    ApiError, ApiErrorKind, CancelRequest, Config, EnqueueResult, EnqueueStatus, Frontend,
    FrontendConfig, FrontendError, FrontendRequest, FrontendRequestPayload, Limits,
    ProtobufFrontend, QueryResultWithBody, QueueReservation, QueueReservationScope,
    QueueReservationScopeMember, RequestContext, ResponseStream, SharedQueue, SharedReceiver,
    SharedSender, ENQUEUE_OUTCOME_CANCELLED, ENQUEUE_OUTCOME_ENQUEUED,
    ENQUEUE_OUTCOME_INVALID_REQUEST, ENQUEUE_OUTCOME_RESERVATION_LOST,
    ENQUEUE_OUTCOME_RESERVATION_TIMED_OUT, ENQUEUE_OUTCOME_RETRIES_EXHAUSTED,
    ENQUEUE_OUTCOME_SCHEDULER_ERROR, ENQUEUE_OUTCOME_TOO_MANY_REQUESTS,
    STATUS_CLIENT_CLOSED_REQUEST,
};
pub use frontend_scheduler_adapter::{
    propagation_context_from_trace_context, propagation_context_with_propagators,
    propagators_from_propagation, trace_context_from_propagation, FrontendToSchedulerAdapter,
    ToSchedulerAdapter,
};
pub use frontend_scheduler_worker::{
    FrontendSchedulerWorker, FrontendSchedulerWorkers, ReservationStreamCount,
};
pub use queue_reservation::{
    context_with_reservation_member, context_with_reservation_scope,
    reservation_member_from_context, reservation_scope_from_context,
};

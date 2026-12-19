//! Processor abstraction and per-connection processor manager.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/worker/worker.go and processor_manager.go.
use super::context::WorkerContext;
use super::stream_writer::QueryResultWriter;
use async_trait::async_trait;
use mimir_common::grpc_compression::GrpcCompressionChannel;
use mimir_common::propagation::MapCarrier;
use mimir_proto::httpgrpcpb::{HttpRequest, HttpResponse};
pub use mimir_proto::prost_types::Any;
use parking_lot::Mutex;
use std::error::Error as StdError;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::time::Duration;
pub type BoxError = Box<dyn StdError + Send + Sync + 'static>;
pub const NOTIFY_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
#[derive(Clone, Default)]
pub struct Connection {
    pub channel: Option<GrpcCompressionChannel>,
}
impl Connection {
    pub fn new(channel: GrpcCompressionChannel) -> Self {
        Self {
            channel: Some(channel),
        }
    }
}
#[async_trait]
pub trait RequestHandler: Send + Sync {
    async fn handle(
        &self,
        ctx: &WorkerContext,
        request: &HttpRequest,
    ) -> Result<HttpResponse, BoxError>;
}
#[async_trait]
pub trait ProtobufRequestHandler: Send + Sync {
    async fn handle_protobuf(
        &self,
        ctx: &WorkerContext,
        payload: Option<&Any>,
        metadata: MapCarrier,
        stream: Arc<dyn QueryResultWriter>,
    );
}
#[async_trait]
pub trait Processor: Send + Sync {
    async fn process_queries_on_single_stream(
        &self,
        ctx: &WorkerContext,
        conn: &Connection,
        address: &str,
    );
    async fn notify_shutdown(&self, ctx: &WorkerContext, conn: &Connection, address: &str);
}
pub struct ProcessorManager {
    processor: Arc<dyn Processor>,
    conn: Connection,
    address: String,
    ctx: WorkerContext,
    active: Mutex<Vec<WorkerContext>>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    current_processors: Arc<AtomicI32>,
}
impl ProcessorManager {
    pub fn new(
        ctx: WorkerContext,
        processor: Arc<dyn Processor>,
        conn: Connection,
        address: String,
    ) -> Arc<Self> {
        Arc::new(Self {
            processor,
            conn,
            address,
            ctx,
            active: Mutex::new(Vec::new()),
            tasks: Mutex::new(Vec::new()),
            current_processors: Arc::new(AtomicI32::new(0)),
        })
    }
    pub fn address(&self) -> &str {
        &self.address
    }
    pub fn current_processors(&self) -> i32 {
        self.current_processors.load(Ordering::Acquire)
    }
    pub fn concurrency(self: &Arc<Self>, n: usize, cause: &str) {
        let mut active = self.active.lock();
        while active.len() < n {
            let task_ctx = self.ctx.child();
            let processor = self.processor.clone();
            let conn = self.conn.clone();
            let address = self.address.clone();
            let current = self.current_processors.clone();
            let spawn_ctx = task_ctx.clone();
            let handle = tokio::spawn(async move {
                current.fetch_add(1, Ordering::AcqRel);
                processor
                    .process_queries_on_single_stream(&spawn_ctx, &conn, &address)
                    .await;
                current.fetch_sub(1, Ordering::AcqRel);
            });
            self.tasks.lock().push(handle);
            active.push(task_ctx);
        }
        while active.len() > n {
            if let Some(ctx) = active.first() {
                ctx.cancel_with(format!("stopping worker: {cause}"));
            }
            active.remove(0);
        }
    }
    pub async fn stop(self: &Arc<Self>, cause: &str) {
        let notify_ctx = WorkerContext::background();
        let processor = self.processor.clone();
        let conn = self.conn.clone();
        let address = self.address.clone();
        let notify = tokio::spawn(async move {
            tokio::time::timeout(
                NOTIFY_SHUTDOWN_TIMEOUT,
                processor.notify_shutdown(&notify_ctx, &conn, &address),
            )
            .await
            .ok();
        });
        self.concurrency(0, cause);
        let _ = notify.await;
        let tasks = std::mem::take(&mut *self.tasks.lock());
        for task in tasks {
            let _ = task.await;
        }
    }
}

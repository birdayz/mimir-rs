//! Continuous test manager.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/manager.go

use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use mimir_common::logging::Logger;
use mimir_common::services::{
    BoxFuture, Listener, ListenerHandle, ManagedBasicService, Service, ServiceContext,
    ServiceError, State,
};

use crate::config::ManagerConfig;

/// Matches modules.ErrStopProcess.
pub const ERR_STOP_PROCESS: &str = "stop process";

#[async_trait]
pub trait Test: Send + Sync {
    fn name(&self) -> String;
    async fn init(&mut self, now_ms: i64) -> Result<(), String>;
    async fn run(&mut self, now_ms: i64) -> Result<(), String>;
}

pub(crate) fn now_ms() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_millis() as i64,
        Err(e) => -(e.duration().as_millis() as i64),
    }
}

type SharedTest = Arc<tokio::sync::Mutex<Box<dyn Test>>>;

struct ManagerInner {
    cfg: ManagerConfig,
    logger: Arc<dyn Logger>,
    tests: tokio::sync::Mutex<Vec<SharedTest>>,
    service: OnceLock<Arc<ManagedBasicService>>,
}

#[derive(Clone)]
pub struct Manager {
    inner: Arc<ManagerInner>,
}

impl Manager {
    pub fn new(cfg: ManagerConfig, logger: Arc<dyn Logger>) -> Self {
        Self {
            inner: Arc::new(ManagerInner {
                cfg,
                logger,
                tests: tokio::sync::Mutex::new(Vec::new()),
                service: OnceLock::new(),
            }),
        }
    }

    pub async fn add_test(&self, test: Box<dyn Test>) {
        self.inner
            .tests
            .lock()
            .await
            .push(Arc::new(tokio::sync::Mutex::new(test)));
    }

    /// Runs all tests immediately and then every configured interval. Port of Manager.Run.
    pub async fn run(&self, ctx: ServiceContext) -> Result<(), String> {
        let tests = self.inner.tests.lock().await.clone();
        for test in &tests {
            let mut test = test.lock().await;
            test.init(now_ms()).await?;
        }

        let mut handles = Vec::with_capacity(tests.len());
        for test in tests {
            let cfg = self.inner.cfg.clone();
            let logger = self.inner.logger.clone();
            let ctx = ctx.child();
            handles.push(tokio::spawn(async move {
                let mut test = test.lock().await;
                let first = test.run(now_ms()).await;
                if cfg.smoke_test {
                    match &first {
                        Ok(()) => logger.log(
                            mimir_common::logging::LogLevel::Info,
                            &[("msg", "Test passed"), ("test", &test.name())],
                        ),
                        Err(err) => logger.log(
                            mimir_common::logging::LogLevel::Info,
                            &[
                                ("msg", "Test failed"),
                                ("test", &test.name()),
                                ("err", err.as_str()),
                            ],
                        ),
                    }
                    return first;
                }

                let mut ticker = tokio::time::interval(cfg.run_interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                ticker.tick().await;
                loop {
                    tokio::select! {
                        _ = ctx.canceled() => return Ok(()),
                        _ = ticker.tick() => {
                            let _ = test.run(now_ms()).await;
                        }
                    }
                }
            }));
        }

        let mut first_err: Option<String> = None;
        for handle in handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err.to_string());
                    }
                }
            }
        }
        match first_err {
            Some(err) => Err(err),
            None if self.inner.cfg.smoke_test => Err(ERR_STOP_PROCESS.to_string()),
            None => Ok(()),
        }
    }

    fn service(&self) -> Arc<ManagedBasicService> {
        self.inner
            .service
            .get_or_init(|| {
                let manager = self.clone();
                let running = Box::new(move |ctx: ServiceContext| {
                    let manager = manager.clone();
                    Box::pin(async move { manager.run(ctx).await.map_err(ServiceError::failure) })
                        as BoxFuture<'static, Result<(), ServiceError>>
                });
                ManagedBasicService::new(None, Some(running), None)
            })
            .clone()
    }
}

impl Service for Manager {
    fn service_name(&self) -> String {
        self.service().service_name()
    }

    fn start_async(&self, parent_ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        let svc = self.service();
        Box::pin(async move { svc.start_async(parent_ctx).await })
    }

    fn await_running(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        let svc = self.service();
        Box::pin(async move { svc.await_running().await })
    }

    fn await_running_ctx(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        let svc = self.service();
        Box::pin(async move { svc.await_running_ctx(ctx).await })
    }

    fn stop_async(&self) {
        self.service().stop_async();
    }

    fn await_terminated(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        let svc = self.service();
        Box::pin(async move { svc.await_terminated().await })
    }

    fn await_terminated_ctx(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        let svc = self.service();
        Box::pin(async move { svc.await_terminated_ctx(ctx).await })
    }

    fn failure_case(&self) -> Option<ServiceError> {
        self.service().failure_case()
    }

    fn state(&self) -> State {
        self.service().state()
    }

    fn add_listener(&self, listener: Arc<dyn Listener>) -> ListenerHandle {
        self.service().add_listener(listener)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use super::*;

    struct DummyTest {
        runs: Arc<AtomicI64>,
        err: Option<String>,
    }

    #[async_trait]
    impl Test for DummyTest {
        fn name(&self) -> String {
            "dummyTest".to_string()
        }

        async fn init(&mut self, _now_ms: i64) -> Result<(), String> {
            Ok(())
        }

        async fn run(&mut self, _now_ms: i64) -> Result<(), String> {
            self.runs.fetch_add(1, Ordering::SeqCst);
            match &self.err {
                Some(e) => Err(e.clone()),
                None => Ok(()),
            }
        }
    }

    fn logger() -> Arc<dyn Logger> {
        Arc::new(mimir_common::logging::StructuredLogger::new(
            mimir_common::logging::LogFormat::Logfmt,
            mimir_common::logging::LogLevel::Error,
            Box::new(std::io::sink()),
        ))
    }

    // Upstream: pkg/continuoustest/manager_test.go::TestManager_PeriodicRun
    #[tokio::test]
    async fn test_manager_periodic_run() {
        let cfg = ManagerConfig {
            smoke_test: false,
            run_interval: std::time::Duration::from_millis(10),
        };
        let manager = Manager::new(cfg, logger());
        let runs = Arc::new(AtomicI64::new(0));
        manager
            .add_test(Box::new(DummyTest {
                runs: runs.clone(),
                err: None,
            }))
            .await;
        let ctx = ServiceContext::background();
        let timed = ctx.with_timeout(std::time::Duration::from_millis(55));
        let err = manager.run(timed).await;
        assert!(err.is_ok(), "{err:?}");
        assert!(runs.load(Ordering::SeqCst) >= 5);
    }

    // Upstream: pkg/continuoustest/manager_test.go::TestManager_SmokeTest
    #[tokio::test]
    async fn test_manager_smoke_test() {
        let mut cfg = ManagerConfig {
            smoke_test: true,
            run_interval: std::time::Duration::from_millis(10),
        };
        let manager = Manager::new(cfg.clone(), logger());
        let runs = Arc::new(AtomicI64::new(0));
        manager
            .add_test(Box::new(DummyTest {
                runs: runs.clone(),
                err: None,
            }))
            .await;
        let ctx = ServiceContext::background().with_timeout(std::time::Duration::from_millis(50));
        let err = manager.run(ctx).await;
        assert_eq!(err.err().as_deref(), Some(ERR_STOP_PROCESS));
        assert_eq!(runs.load(Ordering::SeqCst), 1);

        cfg.smoke_test = true;
        let manager = Manager::new(cfg, logger());
        let runs = Arc::new(AtomicI64::new(0));
        manager
            .add_test(Box::new(DummyTest {
                runs: runs.clone(),
                err: Some("test error".to_string()),
            }))
            .await;
        let ctx = ServiceContext::background().with_timeout(std::time::Duration::from_millis(50));
        let err = manager.run(ctx).await;
        assert_eq!(err.err().as_deref(), Some("test error"));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }
}

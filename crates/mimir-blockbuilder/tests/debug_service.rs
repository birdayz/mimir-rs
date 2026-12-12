#![allow(clippy::field_reassign_with_default)]

use mimir_blockbuilder::blockbuilder::BlockBuilder;
use mimir_blockbuilder::config::BlockBuilderConfig;
use mimir_common::services::Service;
use mimir_config::{LimitsConfig, Overrides};
use std::sync::Arc;
use std::time::Duration;

#[test]
fn debug_service() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = tempfile::tempdir().unwrap();
    let mut cfg = BlockBuilderConfig::default();
    cfg.instance_id = "bb".into();
    cfg.data_dir = dir.path().to_string_lossy().into_owned();
    cfg.blocks_storage.bucket.backend_cfg.backend = "filesystem".into();
    cfg.blocks_storage.bucket.backend_cfg.filesystem.dir =
        bucket.path().to_string_lossy().into_owned();
    let builder = BlockBuilder::new_with_scheduler_client(
        cfg,
        Arc::new(Overrides::new(LimitsConfig::default())),
        None,
        Arc::new(Mock),
    )
    .unwrap();
    eprintln!("before start");
    mimir_common::block_on_for_tests(async {
        let ctx = mimir_common::services::ServiceContext::background();
        let b = builder.clone();
        let h = tokio::spawn(async move {
            eprintln!("starting");
            let r = mimir_common::services::start_and_await_running(ctx, b.as_ref()).await;
            eprintln!("start result {r:?}");
        });
        tokio::time::sleep(Duration::from_secs(3)).await;
        eprintln!(
            "state={:?} failure={:?}",
            builder.state(),
            builder.failure_case()
        );
        h.abort();
    });
}

struct Mock;
#[async_trait::async_trait]
impl mimir_blockbuilder::blockbuilder::SchedulerClientTrait for Mock {
    async fn run(&self, _ctx: tokio::sync::watch::Receiver<bool>) {
        eprintln!("mock run");
    }
    async fn close(&self) {
        eprintln!("mock close");
    }
    async fn get_job(
        &self,
        _ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<
        (
            mimir_blockbuilder::schedulerpb::JobKey,
            mimir_blockbuilder::schedulerpb::JobSpec,
        ),
        String,
    > {
        tokio::time::sleep(Duration::from_secs(100)).await;
        Err("x".into())
    }
    async fn complete_job(
        &self,
        _key: mimir_blockbuilder::schedulerpb::JobKey,
    ) -> Result<(), String> {
        Ok(())
    }
    async fn fail_job(&self, _key: mimir_blockbuilder::schedulerpb::JobKey) -> Result<(), String> {
        Ok(())
    }
}

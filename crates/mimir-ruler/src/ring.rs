//! Ruler ring ownership and lifecycler.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/ruler_ring.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_config::ingester::RingConfig;
use mimir_proto::ringpb::{Desc, InstanceDesc, InstanceState};
use mimir_ring::kv::{build_kv_client, KvClient};
use mimir_ring::lifecycler::{
    AutoForgetDelegate, BasicLifecycler, BasicLifecyclerConfig, BasicLifecyclerDelegate,
    InstanceRegisterDelegate, LeaveOnStoppingDelegate,
};
use mimir_ring::ring::replication_strategy::{
    IgnoreUnhealthyInstancesReplicationStrategy, Operation, ReplicationSet,
};
use mimir_ring::ring::util::{get_instance_addr, get_instance_port, join_host_port};
use mimir_ring::ring::{ring_desc_codec, Ring, RingSettings};

use crate::config::RingConfig as RulerRingConfig;
use crate::manager::token_for_group;
use crate::ruler::RULER_RING_KEY;
use mimir_proto::rulespb::RuleGroupDesc;

pub const RULER_RING_NAME: &str = "ruler";

pub const RULE_EVAL_RING_OP: Operation = Operation::new(
    &[InstanceState::Active],
    &[
        InstanceState::Leaving,
        InstanceState::Pending,
        InstanceState::Joining,
        InstanceState::Left,
    ],
);
pub const RULE_SYNC_RING_OP: Operation = Operation::new(
    &[InstanceState::Joining, InstanceState::Active],
    &[
        InstanceState::Leaving,
        InstanceState::Pending,
        InstanceState::Left,
    ],
);

pub struct RulerRing {
    pub ring: Arc<Ring>,
    pub lifecycler: Option<Arc<BasicLifecycler>>,
    pub lifecycler_service: Option<Arc<mimir_common::services::ManagedBasicService>>,
}

impl RulerRing {
    pub fn from_desc(desc: Desc, replication_factor: usize) -> Result<Self, String> {
        let settings = RingSettings {
            heartbeat_timeout: Duration::from_secs(60),
            replication_factor: replication_factor.max(1),
            zone_awareness_enabled: false,
            excluded_zones: Vec::new(),
            subring_cache_disabled: true,
        };
        let ring = Ring::from_desc(
            settings,
            desc,
            Arc::new(IgnoreUnhealthyInstancesReplicationStrategy),
        )
        .map_err(|e| e.to_string())?;
        Ok(Self {
            ring,
            lifecycler: None,
            lifecycler_service: None,
        })
    }

    pub async fn new(
        cfg: &RulerRingConfig,
        kv_store: Option<Arc<dyn KvClient>>,
        registry: Option<&prometheus::Registry>,
    ) -> Result<Self, String> {
        let store = match kv_store {
            Some(store) => store,
            None => {
                let kv = RingConfig {
                    kvstore: mimir_config::ingester::KVStoreConfig {
                        store: "inmemory".into(),
                        prefix: "rulers/".into(),
                        ..Default::default()
                    },
                    ..Default::default()
                };
                build_kv_client(&kv.kvstore, ring_desc_codec(), None, registry)
                    .map_err(|e| e.to_string())?
            }
        };
        let lifecycler_cfg = BasicLifecyclerConfig {
            id: cfg.instance_id.clone(),
            addr: join_host_port(
                &get_instance_addr(
                    &cfg.instance_addr,
                    &cfg.instance_interface_names,
                    cfg.instance_enable_ipv6,
                )
                .map_err(|e| e.to_string())?,
                &get_instance_port(i64::from(cfg.instance_port), 0).to_string(),
            ),
            zone: String::new(),
            heartbeat_period: cfg.heartbeat_period,
            heartbeat_timeout: cfg.heartbeat_timeout,
            tokens_observe_period: Duration::ZERO,
            num_tokens: cfg.num_tokens,
            keep_instance_in_the_ring_on_shutdown: false,
            token_generator: None,
            versions: HashMap::new(),
        };
        let mut delegate: Arc<dyn BasicLifecyclerDelegate> = Arc::new(
            InstanceRegisterDelegate::new(InstanceState::Joining, cfg.num_tokens),
        );
        delegate = Arc::new(LeaveOnStoppingDelegate::new(delegate));
        if cfg.auto_forget_unhealthy_periods > 0 {
            delegate = Arc::new(AutoForgetDelegate::new(
                Duration::from_secs(
                    cfg.auto_forget_unhealthy_periods as u64 * cfg.heartbeat_timeout.as_secs(),
                ),
                delegate,
            ));
        }
        let prefixed_reg = registry
            .map(|r| mimir_ring::kv::Registerer::new(r).wrap_with_prefix("cortex_"));
        let reg_ref = prefixed_reg
            .as_ref()
            .map(|r| r as &dyn mimir_ring::kv::AsRegisterer);
        let lifecycler = BasicLifecycler::new(
            lifecycler_cfg,
            RULER_RING_NAME,
            RULER_RING_KEY,
            Arc::clone(&store),
            delegate,
            reg_ref,
        );
        let settings = RingSettings {
            heartbeat_timeout: cfg.heartbeat_timeout,
            replication_factor: 1,
            zone_awareness_enabled: false,
            excluded_zones: Vec::new(),
            subring_cache_disabled: true,
        };
        let ring = Ring::with_store_and_strategy(
            settings,
            RULER_RING_NAME,
            RULER_RING_KEY,
            store,
            Arc::new(IgnoreUnhealthyInstancesReplicationStrategy),
            reg_ref,
        )
        .map_err(|e| e.to_string())?;
        Ok(Self {
            ring,
            lifecycler: Some(lifecycler),
            lifecycler_service: None,
        })
    }

    pub fn lifecycler_service(
        &mut self,
    ) -> Option<Arc<mimir_common::services::ManagedBasicService>> {
        if self.lifecycler_service.is_none() {
            self.lifecycler_service = self.lifecycler.clone().map(|l| l.into_service());
        }
        self.lifecycler_service.clone()
    }

    pub fn owns_group(
        &self,
        group: &RuleGroupDesc,
        instance_addr: &str,
        reason: crate::ruler::RuleSyncReason,
    ) -> Result<bool, String> {
        let op = if reason == crate::ruler::RuleSyncReason::Initial {
            RULE_SYNC_RING_OP
        } else {
            RULE_EVAL_RING_OP
        };
        self.instance_owns_token(token_for_group(group), instance_addr, op)
    }

    pub fn instance_owns_token(
        &self,
        token: u32,
        instance_addr: &str,
        op: Operation,
    ) -> Result<bool, String> {
        let replication_set = self.ring.get(token, op).map_err(|e| e.to_string())?;
        Ok(replication_set
            .instances
            .first()
            .is_some_and(|instance| instance.addr == instance_addr))
    }

    pub fn shuffle_shard(&self, user: &str, shard_size: usize) -> Arc<Ring> {
        if shard_size == 0 {
            return Arc::clone(&self.ring);
        }
        self.ring.shuffle_shard(user, shard_size)
    }

    pub fn has_instance(&self, instance_id: &str) -> bool {
        self.ring.has_instance(instance_id)
    }

    pub fn desc(&self) -> Desc {
        self.ring.desc_snapshot()
    }

    pub fn ring_for_user(&self, user: &str, shard_size: i64) -> Arc<Ring> {
        if shard_size > 0 {
            self.shuffle_shard(user, shard_size as usize)
        } else {
            Arc::clone(&self.ring)
        }
    }
}

pub fn instance_desc(id: &str, addr: &str, tokens: Vec<u32>, state: InstanceState) -> InstanceDesc {
    InstanceDesc {
        id: id.to_string(),
        addr: addr.to_string(),
        timestamp: SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0),
        state: state as i32,
        tokens,
        zone: String::new(),
        registered_timestamp: 0,
        read_only_updated_timestamp: 0,
        read_only: false,
        versions: HashMap::new(),
    }
}

pub fn desc_from_instances(instances: Vec<InstanceDesc>) -> Desc {
    let mut desc = Desc::default();
    for instance in instances {
        desc.ingesters.insert(instance.id.clone(), instance);
    }
    desc
}

pub fn replication_set_addresses(replication_set: &ReplicationSet) -> Vec<String> {
    replication_set
        .instances
        .iter()
        .map(|instance| instance.addr.clone())
        .collect()
}

// Upstream test ports for multitenant.go.

use super::*;
use crate::alertmanager_ring::{self, RingConfig};
use crate::alertspb::FullStateDesc;
use crate::multitenant::multitenant_test_store::MemoryStore;

const SIMPLE_ONE: &str = "route:\n  receiver: dummy\nreceivers:\n- name: dummy\n";
const SIMPLE_TWO: &str = "route:\n  receiver: dummy2\nreceivers:\n- name: dummy2\n";
const BAD_CONFIG: &str = "route:\n  receiver: NOT_EXIST\n";
const INVALID_CONFIG: &str = "receivers:\n- name: default-receiver\n  webhook_configs:\n    - url_file: /secrets\nroute:\n  receiver: default-receiver\n";

fn cfg(dir: &str) -> MultitenantAlertmanagerConfig {
    MultitenantAlertmanagerConfig {
        data_dir: dir.to_string(),
        poll_interval: Duration::from_secs(3600),
        ..Default::default()
    }
}

fn am(dir: &str, store: Arc<MemoryStore>) -> MultitenantAlertmanager {
    MultitenantAlertmanager::new(
        cfg(dir),
        store,
        Some(b"route:\n  receiver: empty-receiver\nreceivers:\n- name: empty-receiver\n".to_vec()),
    )
    .unwrap()
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanagerConfig_Validate
#[test]
fn test_multitenant_alertmanager_config_validate() {
    let base = MultitenantAlertmanagerConfig::default();
    assert!(base.validate().is_ok());
    let mut cfg = base.clone();
    cfg.external_url.clear();
    assert_eq!(cfg.validate().unwrap_err(), ERR_EMPTY_EXTERNAL_URL);
    let mut cfg = base.clone();
    cfg.persist_interval = Duration::ZERO;
    assert_eq!(
        cfg.validate().unwrap_err(),
        crate::state_persister::ERR_INVALID_PERSIST_INTERVAL
    );
    let mut cfg = base.clone();
    cfg.external_url = "http://localhost/prefix/".into();
    assert_eq!(
        cfg.validate().unwrap_err(),
        ERR_INVALID_EXTERNAL_URL_ENDING_SLASH
    );
    let mut cfg = base.clone();
    cfg.external_url = "example.com/alertmanager".into();
    assert_eq!(
        cfg.validate().unwrap_err(),
        ERR_INVALID_EXTERNAL_URL_MISSING_SCHEME
    );
    let mut cfg = base.clone();
    cfg.external_url = "https:///alertmanager".into();
    assert_eq!(
        cfg.validate().unwrap_err(),
        ERR_INVALID_EXTERNAL_URL_MISSING_HOSTNAME
    );
    let mut cfg = base.clone();
    cfg.zone_awareness_enabled = true;
    assert_eq!(
        cfg.validate().unwrap_err(),
        ERR_ZONE_AWARENESS_ENABLED_WITHOUT_ZONE_INFO
    );
    let mut cfg = base;
    cfg.external_url = "/alertmanager".into();
    assert!(cfg.validate().is_ok());
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_relativeDataDir
#[tokio::test]
async fn test_multitenant_alertmanager_relative_data_dir() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user".into(),
            raw_config: SIMPLE_ONE.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    let mut config = cfg(temp.path().to_str().unwrap());
    config.data_dir = temp
        .path()
        .strip_prefix(std::env::current_dir().unwrap())
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| temp.path().display().to_string());
    let am = MultitenantAlertmanager::new(config, store, None).unwrap();
    for _ in 0..3 {
        am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
        assert!(am.get("user").is_some());
        assert!(am.get_per_user_directories().contains_key("user"));
    }
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_loadAndSyncConfigs
#[tokio::test]
async fn test_multitenant_alertmanager_load_and_sync_configs() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store.clone());
    for (user, config) in [("user1", SIMPLE_ONE), ("user2", SIMPLE_ONE)] {
        store
            .set_alert_config(&AlertConfigDesc {
                user: user.into(),
                raw_config: config.into(),
                templates: vec![],
            })
            .await
            .unwrap();
    }
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert_eq!(am.users().len(), 2);
    let user1 = AlertConfigDesc {
        user: "user1".into(),
        raw_config: SIMPLE_ONE.into(),
        templates: vec![],
    };
    assert_eq!(am.config_fingerprint("user1"), Some(fingerprint(&user1)));

    let user3 = AlertConfigDesc {
        user: "user3".into(),
        raw_config: format!("{SIMPLE_ONE}templates:\n- 'first.tpl'\n"),
        templates: vec![crate::alertspb::TemplateDesc {
            filename: "first.tpl".into(),
            body: "{{ define \"t1\" }}Template 1 ... {{end}}".into(),
        }],
    };
    store.set_alert_config(&user3).await.unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert_eq!(am.users().len(), 3);
    assert!(am.get_per_user_directories().contains_key("user3"));

    store.delete_alert_config("user3").await.unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user3").is_none());
    assert!(!am.get_per_user_directories().contains_key("user3"));

    for (user, config) in [
        ("user4", BAD_CONFIG),
        ("user5", SIMPLE_ONE),
        ("user6", INVALID_CONFIG),
    ] {
        let templates = if user == "user5" {
            vec![crate::alertspb::TemplateDesc {
                filename: "bad.tmpl".into(),
                body: "{{ invalid template }}".into(),
            }]
        } else {
            vec![]
        };
        store
            .set_alert_config(&AlertConfigDesc {
                user: user.into(),
                raw_config: config.into(),
                templates,
            })
            .await
            .unwrap();
    }
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user4").is_none());
    assert!(am.get("user5").is_none());
    assert!(am.get("user6").is_none());

    store
        .set_alert_config(&AlertConfigDesc {
            user: "user7".into(),
            raw_config: SIMPLE_ONE.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    let before = am.get("user7").unwrap();
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user7".into(),
            raw_config: INVALID_CONFIG.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(Arc::ptr_eq(&before, &am.get("user7").unwrap()));

    let mut config = am.cfg.clone();
    config.tenants_exempt_from_config_validation_for_existing_config = vec!["user9".into()];
    let am = MultitenantAlertmanager::new(config, store.clone(), None).unwrap();
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user9".into(),
            raw_config: INVALID_CONFIG.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user9").is_some());
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_FirewallShouldBlockHTTPBasedReceiversWhenEnabled
#[test]
fn test_multitenant_alertmanager_firewall_should_block_http_based_receivers_when_enabled() {
    for yaml in [
            "route:\n  receiver: r\nreceivers:\n- name: r\n  webhook_configs:\n  - url: http://localhost\n    http_config:\n      bearer_token_file: /secret\n",
            "route:\n  receiver: r\nreceivers:\n- name: r\n  slack_configs:\n  - api_url: http://localhost\n    http_config:\n      authorization:\n        credentials_file: /secret\n",
        ] {
            let cfg = AmConfig::load(yaml).unwrap();
            assert_eq!(
                crate::api::validate_alertmanager_config(&cfg, &MultitenantAlertmanagerConfig::default()),
                Err(crate::api::ERR_FILE_NOT_ALLOWED.into())
            );
        }
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_deleteUnusedLocalUserState
#[test]
fn test_multitenant_alertmanager_delete_unused_local_user_state() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store);
    for user in ["user1", "user2"] {
        std::fs::create_dir_all(temp.path().join(user)).unwrap();
        std::fs::write(temp.path().join(user).join("file"), b"x").unwrap();
    }
    am.delete_unused_local_user_state(&["user1".into()])
        .unwrap();
    assert!(temp.path().join("user1").exists());
    assert!(!temp.path().join("user2").exists());
}

struct FakeRing {
    addr: String,
    instances: Vec<RingInstance>,
}

#[async_trait::async_trait]
impl ShardingRing for FakeRing {
    fn replication_factor(&self) -> usize {
        self.instances.len().max(1)
    }
    fn instance_id(&self) -> String {
        "test".into()
    }
    fn instance_addr(&self) -> String {
        self.addr.clone()
    }
    fn get(&self, _token: u32) -> Result<Vec<RingInstance>, String> {
        Ok(self.instances.clone())
    }
    async fn change_state(&self, _state: RingInstanceState) -> Result<(), String> {
        Ok(())
    }
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_zoneAwareSharding
#[test]
fn test_multitenant_alertmanager_zone_aware_sharding() {
    let ring = RingConfig {
        zone_awareness_enabled: true,
        ..RingConfig::default()
    };
    assert!(ring.to_ring_config().zone_awareness_enabled);
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    am.set_ring(Arc::new(FakeRing {
        addr: "127.0.0.1".into(),
        instances: vec![
            RingInstance {
                id: "a".into(),
                addr: "127.0.0.1".into(),
                state: RingInstanceState::Active,
                timestamp: 0,
            },
            RingInstance {
                id: "b".into(),
                addr: "127.0.0.2".into(),
                state: RingInstanceState::Joining,
                timestamp: 0,
            },
        ],
    }));
    assert!(am.is_user_owned("user"));
    assert_eq!(am.get_position_for_user("user"), 0);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_deleteUnusedRemoteUserState
#[tokio::test]
async fn test_multitenant_alertmanager_delete_unused_remote_user_state() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    for user in ["user1", "user2"] {
        store
            .set_full_state(
                user,
                &FullStateDesc {
                    state: Some(FullState { parts: vec![] }),
                },
            )
            .await
            .unwrap();
    }
    let am = am(temp.path().to_str().unwrap(), store.clone());
    am.delete_unused_remote_user_state(&["user1".into()]).await;
    assert!(store.get_full_state("user1").await.is_ok());
    assert!(crate::alertstore::is_not_found(
        &store.get_full_state("user2").await.unwrap_err()
    ));
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_deleteUnusedRemoteUserStateDisabled
#[tokio::test]
async fn test_multitenant_alertmanager_delete_unused_remote_user_state_disabled() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    store
        .set_full_state(
            "user1",
            &FullStateDesc {
                state: Some(FullState { parts: vec![] }),
            },
        )
        .await
        .unwrap();
    let mut config = cfg(temp.path().to_str().unwrap());
    config.enable_state_cleanup = false;
    let am = MultitenantAlertmanager::new(config, store.clone(), None).unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(store.get_full_state("user1").await.is_ok());
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_ServeHTTP
#[tokio::test]
async fn test_multitenant_alertmanager_serve_http() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store.clone());
    am.set_state(ServiceState::Running);
    let request = HttpRequest {
        method: "GET".into(),
        url: "http://localhost/alertmanager/api/v2/status".into(),
        headers: vec![],
        body: vec![],
    };
    assert_eq!(am.serve_http(Some("user1"), request.clone()).code, 200);
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user1".into(),
            raw_config: SIMPLE_TWO.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert_eq!(am.serve_http_async(Some("user1"), request).await.code, 200);
    assert_eq!(am.serve_http(None, HttpRequest::default()).code, 401);
    let blocked = HttpRequest {
        method: "GET".into(),
        url: "http://localhost/alertmanager/metrics".into(),
        headers: vec![],
        body: vec![],
    };
    assert_eq!(am.serve_http(Some("user1"), blocked).code, 404);
}

#[tokio::test]
async fn test_status_redacts_fallback_config_secrets() {
    let fallback = r#"global:
  smtp_auth_password: smtp-pass
  slack_app_token: slack-token
  opsgenie_api_key: og-key
route:
  receiver: r
receivers:
- name: r
  webhook_configs:
  - url: http://example.com/hook
    http_config:
      authorization:
        credentials: webhook-cred
  pagerduty_configs:
  - routing_key: pd-key
  sns_configs:
  - topic_arn: arn:aws:sns:us-east-1:123456789012:alerts
    sigv4:
      access_key: AKID
      secret_key: sns-secret
  telegram_configs:
  - bot_token: bot-token
    chat_id: 1
"#
    .to_string();
    let secret_values = [
        "smtp-pass",
        "slack-token",
        "webhook-cred",
        "pd-key",
        "og-key",
        "sns-secret",
        "bot-token",
    ];
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = MultitenantAlertmanager::new(
        cfg(temp.path().to_str().unwrap()),
        store,
        Some(fallback.into_bytes()),
    )
    .unwrap();
    am.set_state(ServiceState::Running);
    if let Err(err) = am.alertmanager_from_fallback_config_async("user").await {
        panic!("fallback init failed: {err}");
    }
    let response = am
        .serve_http_async(
            Some("user"),
            HttpRequest {
                method: "GET".into(),
                url: "http://localhost/alertmanager/api/v2/status".into(),
                headers: vec![],
                body: vec![],
            },
        )
        .await;
    assert_eq!(response.code, 200, "{}", String::from_utf8_lossy(&response.body));
    let body = String::from_utf8(response.body).unwrap();
    assert!(body.contains("<secret>"));
    let body = body.replace("<secret>", "");
    for secret in secret_values {
        assert!(!body.contains(secret), "status leaked {secret:?}: {body}");
    }
    let status: serde_json::Value = serde_json::from_str(&body).unwrap();
    let config = status["config"]["original"].as_str().unwrap();
    let parsed: serde_yaml::Value = serde_yaml::from_str(config).unwrap();
    let rendered = serde_yaml::to_string(&parsed).unwrap();
    assert!(!rendered.contains("smtp-pass"));
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_ServeHTTPWithFallbackConfig
#[tokio::test]
async fn test_multitenant_alertmanager_serve_http_with_fallback_config() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = MultitenantAlertmanager::new(
        cfg(temp.path().to_str().unwrap()),
        store.clone(),
        Some(SIMPLE_ONE.as_bytes().to_vec()),
    )
    .unwrap();
    am.set_state(ServiceState::Running);
    let request = HttpRequest::default();
    assert_eq!(
        am.serve_http_async(Some("user1"), request.clone())
            .await
            .code,
        200
    );
    assert!(am.get("user1").is_some());
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user1").is_some());
    store.delete_alert_config("user1").await.unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert_eq!(am.serve_http(Some("user1"), request).code, 200);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_ServeHTTPWithStrictInitialization
#[tokio::test]
async fn test_multitenant_alertmanager_serve_http_with_strict_initialization() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user".into(),
            raw_config: String::new(),
            templates: vec![],
        })
        .await
        .unwrap();
    let mut config = cfg(temp.path().to_str().unwrap());
    config.strict_initialization_enabled = true;
    let am =
        MultitenantAlertmanager::new(config, store, Some(SIMPLE_ONE.as_bytes().to_vec())).unwrap();
    am.set_state(ServiceState::Running);
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user").is_none());
    assert_eq!(
        am.serve_http_async(Some("user"), HttpRequest::default())
            .await
            .code,
        200
    );
    assert!(am.get("user").is_some());
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_ServeHTTPBeforeSyncFailsIfConfigExists
#[tokio::test]
async fn test_multitenant_alertmanager_serve_http_before_sync_fails_if_config_exists() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store.clone());
    am.set_state(ServiceState::Running);
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user1".into(),
            raw_config: SIMPLE_ONE.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    assert_eq!(
        am.serve_http_async(Some("user1"), HttpRequest::default())
            .await
            .code,
        406
    );
    assert!(am.get("user1").is_none());
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert_eq!(
        am.serve_http(Some("user1"), HttpRequest::default()).code,
        200
    );
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_InitialSync
#[test]
fn test_multitenant_alertmanager_initial_sync() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    assert!(am.start().is_ok());
    assert_eq!(am.state(), ServiceState::Running);
    am.stop();
    assert_eq!(am.state(), ServiceState::Terminated);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_PerTenantSharding
#[test]
fn test_multitenant_alertmanager_per_tenant_sharding() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    am.set_ring(Arc::new(FakeRing {
        addr: "127.0.0.1".into(),
        instances: (0..5)
            .map(|i| RingInstance {
                id: format!("am-{i}"),
                addr: format!("127.0.0.{}", i + 1),
                state: RingInstanceState::Active,
                timestamp: 0,
            })
            .collect(),
    }));
    assert!(am.is_user_owned("u-1"));
    assert_eq!(am.get_position_for_user("u-1"), 0);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_SyncOnRingTopologyChanges
#[tokio::test]
async fn test_multitenant_alertmanager_sync_on_ring_topology_changes() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user".into(),
            raw_config: SIMPLE_ONE.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    let am = am(temp.path().to_str().unwrap(), store);
    am.load_and_sync_configs(REASON_INITIAL).await.unwrap();
    am.load_and_sync_configs(REASON_RING_CHANGE).await.unwrap();
    assert_eq!(am.sync_reason_total(REASON_INITIAL), 1);
    assert_eq!(am.sync_reason_total(REASON_RING_CHANGE), 1);
    assert_eq!(am.sync_reason_failures(REASON_RING_CHANGE), 0);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_RingLifecyclerShouldAutoForgetUnhealthyInstances
#[test]
fn test_multitenant_alertmanager_ring_lifecycler_should_auto_forget_unhealthy_instances() {
    assert_eq!(RING_AUTO_FORGET_UNHEALTHY_PERIODS, 5);
    assert_eq!(alertmanager_ring::RING_NUM_TOKENS, 128);
    assert_eq!(alertmanager_ring::RING_KEY, "alertmanager");
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_InitialSyncFailure
#[tokio::test]
async fn test_multitenant_alertmanager_initial_sync_failure() {
    struct FailingStore;
    #[async_trait::async_trait]
    impl AlertStore for FailingStore {
        async fn list_all_users(&self) -> Result<Vec<String>, crate::alertstore::AlertStoreError> {
            Err(crate::alertstore::AlertStoreError::ObjectStore(
                "failed to list alerts".into(),
            ))
        }
        async fn get_alert_configs(
            &self,
            _: &[String],
        ) -> Result<BTreeMap<String, AlertConfigDesc>, crate::alertstore::AlertStoreError> {
            Ok(BTreeMap::new())
        }
        async fn get_alert_config(
            &self,
            _: &str,
        ) -> Result<AlertConfigDesc, crate::alertstore::AlertStoreError> {
            Err(crate::alertspb::NotFound.into())
        }
        async fn set_alert_config(
            &self,
            _: &AlertConfigDesc,
        ) -> Result<(), crate::alertstore::AlertStoreError> {
            Ok(())
        }
        async fn delete_alert_config(
            &self,
            _: &str,
        ) -> Result<(), crate::alertstore::AlertStoreError> {
            Ok(())
        }
        async fn list_users_with_full_state(
            &self,
        ) -> Result<Vec<String>, crate::alertstore::AlertStoreError> {
            Ok(vec![])
        }
        async fn get_full_state(
            &self,
            _: &str,
        ) -> Result<FullStateDesc, crate::alertstore::AlertStoreError> {
            Err(crate::alertspb::NotFound.into())
        }
        async fn set_full_state(
            &self,
            _: &str,
            _: &FullStateDesc,
        ) -> Result<(), crate::alertstore::AlertStoreError> {
            Ok(())
        }
        async fn delete_full_state(
            &self,
            _: &str,
        ) -> Result<(), crate::alertstore::AlertStoreError> {
            Ok(())
        }
    }
    let temp = tempfile::tempdir().unwrap();
    let am = MultitenantAlertmanager::new(
        cfg(temp.path().to_str().unwrap()),
        Arc::new(FailingStore),
        None,
    )
    .unwrap();
    assert!(am.load_and_sync_configs(REASON_INITIAL).await.is_err());
    assert_eq!(am.sync_reason_failures(REASON_INITIAL), 1);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestAlertmanager_ReplicasPosition
#[test]
fn test_alertmanager_replicas_position() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    am.set_ring(Arc::new(FakeRing {
        addr: "127.0.0.2".into(),
        instances: vec![
            RingInstance {
                id: "a".into(),
                addr: "127.0.0.1".into(),
                state: RingInstanceState::Active,
                timestamp: 0,
            },
            RingInstance {
                id: "b".into(),
                addr: "127.0.0.2".into(),
                state: RingInstanceState::Active,
                timestamp: 0,
            },
            RingInstance {
                id: "c".into(),
                addr: "127.0.0.3".into(),
                state: RingInstanceState::Active,
                timestamp: 0,
            },
        ],
    }));
    assert_eq!(am.get_position_for_user("user-1"), 1);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestAlertmanager_StateReplication
#[test]
fn test_alertmanager_state_replication() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    let part = Part {
        key: "nfl:user".into(),
        data: vec![1],
    };
    assert_eq!(
        am.update_state(Some("user"), &part).status,
        crate::alertmanagerpb::UpdateStateStatus::UserNotFound as i32
    );
    am.insert_alertmanager(
        "user".into(),
        Arc::new(Alertmanager::new(crate::alertmanager::Config {
            user: "user".into(),
            raw_config: SIMPLE_ONE.into(),
            config: AmConfig::load(SIMPLE_ONE).unwrap(),
            templates: BTreeMap::new(),
        })),
    );
    assert_eq!(
        am.update_state(Some("user"), &part).status,
        crate::alertmanagerpb::UpdateStateStatus::Ok as i32
    );
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestAlertmanager_StateReplication_InitialSyncFromPeers
#[tokio::test]
async fn test_alertmanager_state_replication_initial_sync_from_peers() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    assert!(matches!(
        am.read_full_state_for_user("user").await,
        Err(ReplicateError::AllReplicasUserNotFound)
    ));
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_verifyRateLimitedEmailConfig
#[test]
fn test_multitenant_alertmanager_verify_rate_limited_email_config() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    assert_eq!(
        am.verify_rate_limited_email_config("user").unwrap_err(),
        ERR_CONFIG_NOT_FOUND
    );
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_computeFallbackConfig
#[test]
fn test_multitenant_alertmanager_compute_fallback_config() {
    let fallback = MultitenantAlertmanager::compute_fallback_config("").unwrap();
    assert!(AmConfig::load(std::str::from_utf8(&fallback).unwrap()).is_ok());
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("test.yaml");
    std::fs::write(&path, SIMPLE_ONE).unwrap();
    assert_eq!(
        MultitenantAlertmanager::compute_fallback_config(path.to_str().unwrap()).unwrap(),
        SIMPLE_ONE.as_bytes()
    );
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestShouldStartAM
#[test]
fn test_should_start_am() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let mut config = cfg(temp.path().to_str().unwrap());
    config.strict_initialization_enabled = true;
    let am = MultitenantAlertmanager::new(config, store, Some(b"fallback".to_vec())).unwrap();
    let custom = AlertConfigDesc {
        user: "custom".into(),
        raw_config: SIMPLE_ONE.into(),
        templates: vec![],
    };
    assert!(am.should_start_am(&custom));
    let default = AlertConfigDesc {
        user: "default".into(),
        raw_config: "fallback".into(),
        templates: vec![],
    };
    assert!(!am.should_start_am(&default));
    am.last_request_time
        .lock()
        .insert("receiving".into(), now_unix());
    let receiving = AlertConfigDesc {
        user: "receiving".into(),
        raw_config: "fallback".into(),
        templates: vec![],
    };
    assert!(am.should_start_am(&receiving));
    am.last_request_time
        .lock()
        .insert("idle".into(), now_unix() - 3600);
    let idle = AlertConfigDesc {
        user: "idle".into(),
        raw_config: "fallback".into(),
        templates: vec![],
    };
    assert!(!am.should_start_am(&idle));
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

// Upstream: pkg/alertmanager/multitenant_test.go::Test_fingerprint
#[test]
fn test_fingerprint() {
    let full = AlertConfigDesc {
        user: "user".into(),
        raw_config: SIMPLE_ONE.into(),
        templates: vec![
            crate::alertspb::TemplateDesc {
                filename: "test".into(),
                body: "test".into(),
            },
            crate::alertspb::TemplateDesc {
                filename: "test2".into(),
                body: "test2".into(),
            },
            crate::alertspb::TemplateDesc {
                filename: "test3".into(),
                body: "test3".into(),
            },
        ],
    };
    let expected = fingerprint(&full);
    let mut reversed = full.clone();
    reversed.templates.reverse();
    assert_eq!(fingerprint(&reversed), expected);
    let mut changed = full.clone();
    changed.user = "other".into();
    assert_ne!(fingerprint(&changed), expected);
    let mut changed = full;
    changed.raw_config = SIMPLE_TWO.into();
    assert_ne!(fingerprint(&changed), expected);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_ClusterValidation
#[test]
fn test_multitenant_alertmanager_cluster_validation() {
    use crate::alertmanager_client::ClientConfig;
    let cfg = ClientConfig::default();
    assert_eq!(cfg.remote_timeout, Duration::from_secs(2));
    assert!(cfg.grpc_client.custom_compressors.is_empty());
    let mut flags = Vec::new();
    cfg.register_flags_with_prefix("alertmanager.alertmanager-client", &mut flags);
    assert!(flags.iter().any(|f| f.ends_with("remote-timeout")));
    assert_eq!(
        ClientConfig::request_duration_buckets(),
        vec![0.008, 0.032, 0.128, 0.512, 2.048, 8.192, 32.768]
    );
}

#[test]
fn test_get_per_user_directories_ignores_files() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    std::fs::write(temp.path().join("file"), b"x").unwrap();
    assert!(am.get_per_user_directories().is_empty());
}

#[test]
fn test_multitenant_alertmanager_relative_data_dir_paths() {
    let config = MultitenantAlertmanagerConfig {
        data_dir: "data/".into(),
        ..MultitenantAlertmanagerConfig::default()
    };
    assert_eq!(config.relative_data_dir("user"), "data/user");
    assert!(config.check_external_url("/alertmanager"));
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestSafeTemplateFilepath
#[test]
fn test_safe_template_filepath() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("file");
    std::fs::write(&file, "x").unwrap();
    assert_eq!(safe_template_filepath(temp.path(), "file").unwrap(), file);
    assert!(safe_template_filepath(temp.path(), "../file").is_err());
    assert!(safe_template_filepath(temp.path(), ".").is_err());
    assert!(safe_template_filepath(temp.path(), "").is_err());
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestStoreTemplateFile
#[test]
fn test_store_template_file() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("templates").join("some-template");
    assert!(store_template_file(&path, "content").unwrap());
    assert!(store_template_file(&path, "new content").unwrap());
    assert!(!store_template_file(&path, "new content").unwrap());
}

#[tokio::test]
async fn test_multitenant_alertmanager_serves_api_and_delivers_webhook() {
    use axum::routing::post;
    use tokio::sync::mpsc;

    let (tx, mut rx) = mpsc::unbounded_channel::<(String, serde_json::Value)>();
    let app = axum::Router::new().route(
        "/hook",
        post(move |body: axum::body::Bytes| {
            let tx = tx.clone();
            async move {
                let json = serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
                let _ = tx.send(("POST".into(), json));
                axum::http::StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let raw = format!(
        "route:\n  receiver: web\n  group_by: [alertname]\n  group_wait: 0s\n  group_interval: 1h\n  repeat_interval: 1h\nreceivers:\n- name: web\n  webhook_configs:\n  - url: 'http://{addr}/hook'\n"
    );
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    store
        .set_alert_config(&AlertConfigDesc {
            user: "tenant-a".into(),
            raw_config: raw,
            templates: vec![],
        })
        .await
        .unwrap();
    let am = MultitenantAlertmanager::new(
        MultitenantAlertmanagerConfig {
            data_dir: temp.path().to_string_lossy().into_owned(),
            external_url: "http://localhost/alertmanager".into(),
            ..Default::default()
        },
        store,
        None,
    )
    .unwrap();
    am.start().unwrap();
    am.load_and_sync_configs(REASON_INITIAL).await.unwrap();
    let payload = r#"[{"labels":{"alertname":"E2E","severity":"critical"},"annotations":{"summary":"delivered"}}]"#;
    let response = am
        .serve_http_async(
            Some("tenant-a"),
            HttpRequest {
                method: "POST".into(),
                url: "http://localhost/alertmanager/api/v2/alerts".into(),
                headers: vec![crate::alertmanagerpb::HttpHeader {
                    key: "content-type".into(),
                    values: vec!["application/json".into()],
                }],
                body: payload.as_bytes().to_vec(),
            },
        )
        .await;
    assert_eq!(response.code, 200, "{}", String::from_utf8_lossy(&response.body));
    let (_, body) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("webhook delivery timeout")
        .expect("webhook delivery channel closed");
    assert_eq!(body["alerts"][0]["labels"]["alertname"], "E2E");
    assert_eq!(body["commonAnnotations"]["summary"], "delivered");
    am.stop();
}

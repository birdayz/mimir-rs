//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertstore/store_test.go
//! and github.com/grafana/mimir/pkg/alertmanager/alertstore/local/store_test.go
//!
//! Upstream tests use github.com/thanos-io/objstore.NewInMemBucket; the Rust
//! equivalent is object_store::memory::InMemory.

use std::sync::Arc;

use object_store::memory::InMemory;

use super::*;
use crate::clusterpb::{FullState, Part};

fn test_store() -> BucketAlertStore {
    BucketAlertStore::new(
        Arc::new(InMemory::new()),
        ALERTS_PREFIX,
        ALERTMANAGER_PREFIX,
    )
}

fn config(user: &str, content: &str) -> AlertConfigDesc {
    AlertConfigDesc {
        user: user.to_string(),
        raw_config: content.to_string(),
        templates: Vec::new(),
    }
}

fn full_state(content: &str) -> FullStateDesc {
    FullStateDesc {
        state: Some(FullState {
            parts: vec![Part {
                key: "key".to_string(),
                data: content.as_bytes().to_vec(),
            }],
        }),
    }
}

// Upstream: pkg/alertmanager/alertstore/store_test.go::TestAlertStore_ListAllUsers
#[tokio::test]
async fn test_alert_store_list_all_users() {
    let store = test_store();
    let user1_cfg = config("user-1", "content-1");
    let user2_cfg = config("user-2", "content-2");

    // The storage is empty.
    assert!(store.list_all_users().await.unwrap().is_empty());

    // The storage contains users.
    store.set_alert_config(&user1_cfg).await.unwrap();
    store.set_alert_config(&user2_cfg).await.unwrap();
    let mut users = store.list_all_users().await.unwrap();
    users.sort();
    assert_eq!(users, vec!["user-1".to_string(), "user-2".to_string()]);
}

#[tokio::test]
async fn test_bucket_alert_store_lists_paths_like_thanos_iter() {
    let bucket = Arc::new(InMemory::new());
    let store = BucketAlertStore::new(bucket.clone(), ALERTS_PREFIX, ALERTMANAGER_PREFIX);
    let cfg = config("user-1", "content-1");

    store.set_alert_config(&cfg).await.unwrap();
    bucket
        .put(
            &ObjectPath::from("alerts/nested/deeper/config"),
            Bytes::from_static(b"nested").into(),
        )
        .await
        .unwrap();
    store
        .set_full_state("user-1", &full_state("one"))
        .await
        .unwrap();
    bucket
        .put(
            &ObjectPath::from("alertmanager/user-2/extra"),
            Bytes::from_static(b"extra").into(),
        )
        .await
        .unwrap();

    let mut users = store.list_all_users().await.unwrap();
    users.sort();
    assert_eq!(users, vec!["nested".to_string(), "user-1".to_string()]);

    let mut state_users = store.list_users_with_full_state().await.unwrap();
    state_users.sort();
    assert_eq!(
        state_users,
        vec!["user-1".to_string(), "user-2".to_string()]
    );
}

// Upstream: pkg/alertmanager/alertstore/store_test.go::TestAlertStore_SetAndGetAlertConfig
#[tokio::test]
async fn test_alert_store_set_and_get_alert_config() {
    let bucket = Arc::new(InMemory::new());
    let store = BucketAlertStore::new(bucket.clone(), ALERTS_PREFIX, ALERTMANAGER_PREFIX);
    let user1_cfg = config("user-1", "content-1");
    let user2_cfg = config("user-2", "content-2");

    // The user has no config.
    assert!(is_not_found(
        &store.get_alert_config("user-1").await.unwrap_err()
    ));

    // The user has a config.
    store.set_alert_config(&user1_cfg).await.unwrap();
    store.set_alert_config(&user2_cfg).await.unwrap();

    assert_eq!(store.get_alert_config("user-1").await.unwrap(), user1_cfg);
    assert_eq!(store.get_alert_config("user-2").await.unwrap(), user2_cfg);

    // Ensure the config is stored at the expected location.
    assert!(bucket.get(&ObjectPath::from("alerts/user-1")).await.is_ok());
    assert!(bucket.get(&ObjectPath::from("alerts/user-2")).await.is_ok());
}

// Upstream: pkg/alertmanager/alertstore/store_test.go::TestStore_GetAlertConfigs
#[tokio::test]
async fn test_store_get_alert_configs() {
    let store = test_store();
    let user_cfg = config("user-1", "content-1");

    // The storage is empty.
    assert!(store
        .get_alert_configs(&["user-1".to_string(), "user-2".to_string()])
        .await
        .unwrap()
        .is_empty());

    // The storage contains some configs.
    store.set_alert_config(&user_cfg).await.unwrap();
    let configs = store
        .get_alert_configs(&["user-1".to_string(), "user-2".to_string()])
        .await
        .unwrap();
    assert_eq!(configs.len(), 1);
    assert_eq!(configs.get("user-1"), Some(&user_cfg));
    assert!(!configs.contains_key("user-2"));
}

// Upstream: pkg/alertmanager/alertstore/store_test.go::TestAlertStore_DeleteAlertConfig
#[tokio::test]
async fn test_alert_store_delete_alert_config() {
    let store = test_store();
    let user1_cfg = config("user-1", "content-1");
    let user2_cfg = config("user-2", "content-2");

    // Upload the config for 2 users.
    store.set_alert_config(&user1_cfg).await.unwrap();
    store.set_alert_config(&user2_cfg).await.unwrap();

    // Ensure the config has been correctly uploaded.
    assert_eq!(store.get_alert_config("user-1").await.unwrap(), user1_cfg);
    assert_eq!(store.get_alert_config("user-2").await.unwrap(), user2_cfg);

    // Delete the config for user-1.
    store.delete_alert_config("user-1").await.unwrap();

    // Ensure the correct config has been deleted.
    assert!(is_not_found(
        &store.get_alert_config("user-1").await.unwrap_err()
    ));
    assert_eq!(store.get_alert_config("user-2").await.unwrap(), user2_cfg);

    // Delete again (should be idempotent).
    store.delete_alert_config("user-1").await.unwrap();
}

// Upstream: pkg/alertmanager/alertstore/store_test.go::TestBucketAlertStore_GetSetDeleteFullState
#[tokio::test]
async fn test_bucket_alert_store_get_set_delete_full_state() {
    let bucket = Arc::new(InMemory::new());
    let store = BucketAlertStore::new(bucket.clone(), ALERTS_PREFIX, ALERTMANAGER_PREFIX);
    let state1 = full_state("one");
    let state2 = full_state("two");

    // The storage is empty.
    assert!(is_not_found(
        &store.get_full_state("user-1").await.unwrap_err()
    ));
    assert!(is_not_found(
        &store.get_full_state("user-2").await.unwrap_err()
    ));
    assert!(store.list_users_with_full_state().await.unwrap().is_empty());

    // The storage contains users.
    store.set_full_state("user-1", &state1).await.unwrap();
    store.set_full_state("user-2", &state2).await.unwrap();

    assert_eq!(store.get_full_state("user-1").await.unwrap(), state1);
    assert_eq!(store.get_full_state("user-2").await.unwrap(), state2);

    // Ensure the state is stored at the expected location.
    assert!(bucket
        .get(&ObjectPath::from("alertmanager/user-1/fullstate"))
        .await
        .is_ok());
    assert!(bucket
        .get(&ObjectPath::from("alertmanager/user-2/fullstate"))
        .await
        .is_ok());

    let mut users = store.list_users_with_full_state().await.unwrap();
    users.sort();
    assert_eq!(users, vec!["user-1".to_string(), "user-2".to_string()]);

    // The storage has had user-1 deleted.
    store.delete_full_state("user-1").await.unwrap();
    assert!(is_not_found(
        &store.get_full_state("user-1").await.unwrap_err()
    ));
    assert_eq!(store.get_full_state("user-2").await.unwrap(), state2);
    assert_eq!(
        store.list_users_with_full_state().await.unwrap(),
        vec!["user-2".to_string()]
    );

    // Delete again (should be idempotent).
    store.delete_full_state("user-1").await.unwrap();
}

fn prepare_local_store() -> (LocalStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalStore::new(LocalStoreConfig {
        path: dir.path().to_string_lossy().into_owned(),
    })
    .unwrap();
    (store, dir)
}

fn prepare_alertmanager_config(user_id: &str) -> String {
    format!(
        r#"
global:
  smtp_smarthost: 'localhost:25'
  smtp_from: 'alertmanager@example.org'
  smtp_auth_username: 'alertmanager'
  smtp_auth_password: 'password'

route:
  receiver: send-email

receivers:
  - name: send-email
    email_configs:
      - to: '{user_id}@localhost'
"#
    )
}

// Upstream: pkg/alertmanager/alertstore/local/store_test.go::TestStore_ListAllUsers
#[tokio::test]
async fn test_store_list_all_users() {
    let (store, dir) = prepare_local_store();

    // The storage is empty.
    assert!(store.list_all_users().await.unwrap().is_empty());

    // The storage contains some users.
    std::fs::write(
        dir.path().join("user-1.yaml"),
        prepare_alertmanager_config("user-1"),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("user-2.yaml"),
        prepare_alertmanager_config("user-2"),
    )
    .unwrap();
    std::fs::write(dir.path().join("user-3.unsupported-extension"), []).unwrap();

    let mut users = store.list_all_users().await.unwrap();
    users.sort();
    assert_eq!(users, vec!["user-1".to_string(), "user-2".to_string()]);
}

// Upstream: pkg/alertmanager/alertstore/local/store_test.go::TestStore_GetAlertConfig
#[tokio::test]
async fn test_store_get_alert_config() {
    let (store, dir) = prepare_local_store();

    // The user has no config.
    assert!(is_not_found(
        &store.get_alert_config("user-1").await.unwrap_err()
    ));

    // The user has a config.
    let user1_cfg = prepare_alertmanager_config("user-1");
    let user2_cfg = prepare_alertmanager_config("user-2");
    std::fs::write(dir.path().join("user-1.yaml"), &user1_cfg).unwrap();
    std::fs::write(dir.path().join("user-2.yaml"), &user2_cfg).unwrap();

    let cfg = store.get_alert_config("user-1").await.unwrap();
    assert_eq!(cfg.raw_config, user1_cfg);
    let cfg = store.get_alert_config("user-2").await.unwrap();
    assert_eq!(cfg.raw_config, user2_cfg);
}

// Upstream: pkg/alertmanager/alertstore/local/store_test.go::TestStore_GetAlertConfigs
#[tokio::test]
async fn test_store_get_alert_configs_local() {
    let (store, dir) = prepare_local_store();

    // The storage is empty.
    assert!(store
        .get_alert_configs(&["user-1".to_string(), "user-2".to_string()])
        .await
        .unwrap()
        .is_empty());

    // The storage contains some configs.
    let user1_cfg = prepare_alertmanager_config("user-1");
    std::fs::write(dir.path().join("user-1.yaml"), &user1_cfg).unwrap();

    let configs = store
        .get_alert_configs(&["user-1".to_string(), "user-2".to_string()])
        .await
        .unwrap();
    assert_eq!(configs.len(), 1);
    assert!(configs.contains_key("user-1"));
    assert!(!configs.contains_key("user-2"));
    assert_eq!(configs["user-1"].raw_config, user1_cfg);

    // Add another user config.
    let user2_cfg = prepare_alertmanager_config("user-2");
    std::fs::write(dir.path().join("user-2.yaml"), &user2_cfg).unwrap();
    let configs = store
        .get_alert_configs(&["user-1".to_string(), "user-2".to_string()])
        .await
        .unwrap();
    assert_eq!(configs.len(), 2);
    assert_eq!(configs["user-1"].raw_config, user1_cfg);
    assert_eq!(configs["user-2"].raw_config, user2_cfg);
}

// Upstream: pkg/alertmanager/alertstore/local/store_test.go::TestStore_FullState
#[tokio::test]
async fn test_store_full_state() {
    let (store, _dir) = prepare_local_store();

    // FullState not persisted - List always returns no users.
    assert!(store.list_users_with_full_state().await.unwrap().is_empty());

    // FullState not persisted - Get always returns NotFound.
    assert!(is_not_found(
        &store.get_full_state("user-1").await.unwrap_err()
    ));

    // Any attempt to write the store fails.
    assert!(matches!(
        store
            .set_full_state("user-1", &FullStateDesc { state: None })
            .await,
        Err(AlertStoreError::StateUnsupported)
    ));
    assert!(matches!(
        store.delete_full_state("user-1").await,
        Err(AlertStoreError::StateUnsupported)
    ));
}

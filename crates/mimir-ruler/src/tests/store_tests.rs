//! Ported from github.com/grafana/mimir/pkg/ruler/rulestore tests.

use std::collections::HashMap;
use std::sync::Arc;

use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};
use crate::rulestore::bucketclient::{
    get_rule_group_object_key, parse_rule_group_object_key, parse_rule_group_object_key_with_user,
    BucketRuleStore, LocalBucket,
};
use crate::rulestore::local::{new_local_rules_client, LocalStoreConfig};
use crate::rulestore::{Config, Options, RuleStore, RuleStoreError};
use object_store::memory::InMemory;
use prost::Message;

fn desc(user: &str, namespace: &str, name: &str) -> RuleGroupDesc {
    RuleGroupDesc {
        user: user.into(),
        namespace: namespace.into(),
        name: name.into(),
        rules: vec![RuleDesc { record: "r".into(), expr: "up".into(), ..Default::default() }],
        ..Default::default()
    }
}

// Upstream: pkg/ruler/rulestore/bucketclient/bucket_client_test.go::TestListRules
#[test]
fn test_bucket_list_rules() {
    let bucket = Arc::new(InMemory::new());
    let store = BucketRuleStore::new(LocalBucket::new(bucket.clone()));
    let group = desc("user-1", "namespace", "group");
    futures::executor::block_on(store.set_rule_group("user-1", "namespace", &group)).unwrap();
    let listed = futures::executor::block_on(store.list_rule_groups_for_user_and_namespace("user-1", "", Options::default())).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].namespace, "namespace");
    assert_eq!(listed[0].name, "group");
}

// Go `ListAllUsers` iterates the rules prefix non-recursively: the tenant listing is one
// delimiter-based request, not a listing of every rule group of every tenant.
#[test]
fn test_bucket_list_all_users_is_non_recursive() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct CountingStore {
        inner: InMemory,
        recursive_lists: AtomicUsize,
        delimited_lists: AtomicUsize,
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingStore")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOpts,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'_, object_store::Result<object_store::ObjectMeta>> {
            self.recursive_lists.fetch_add(1, Ordering::SeqCst);
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.delimited_lists.fetch_add(1, Ordering::SeqCst);
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    let bucket = Arc::new(CountingStore {
        inner: InMemory::new(),
        recursive_lists: AtomicUsize::new(0),
        delimited_lists: AtomicUsize::new(0),
    });
    let store = BucketRuleStore::new(LocalBucket::new(bucket.clone()));
    for (user, group) in [("user-b", "g1"), ("user-a", "g1"), ("user-a", "g2")] {
        futures::executor::block_on(store.set_rule_group(user, "namespace", &desc(user, "namespace", group)))
            .unwrap();
    }
    let users = futures::executor::block_on(store.list_all_users(Options::default())).unwrap();
    assert_eq!(users, vec!["user-a".to_string(), "user-b".to_string()]);
    assert_eq!(bucket.recursive_lists.load(Ordering::SeqCst), 0);
    assert_eq!(bucket.delimited_lists.load(Ordering::SeqCst), 1);
}

// objstore `Iter` also yields objects directly under the prefix; Go's ListAllUsers lists them too.
#[test]
fn test_bucket_list_all_users_includes_direct_objects() {
    use object_store::ObjectStore as _;
    let bucket = Arc::new(InMemory::new());
    let store = BucketRuleStore::new(LocalBucket::new(bucket.clone()));
    futures::executor::block_on(store.set_rule_group("user-1", "namespace", &desc("user-1", "namespace", "group")))
        .unwrap();
    futures::executor::block_on(bucket.put(&object_store::path::Path::from("rules/foo"), vec![1u8].into()))
        .unwrap();
    assert_eq!(
        futures::executor::block_on(store.list_all_users(Options::default())).unwrap(),
        vec!["foo".to_string(), "user-1".to_string()]
    );
}

// Upstream: pkg/ruler/rulestore/bucketclient/bucket_client_test.go::TestLoadRules
#[test]
fn test_bucket_load_rules() {
    let bucket = Arc::new(InMemory::new());
    let store = BucketRuleStore::new(LocalBucket::new(bucket));
    let group = desc("user-1", "namespace", "group");
    futures::executor::block_on(store.set_rule_group("user-1", "namespace", &group)).unwrap();
    let mut groups = HashMap::from([("user-1".into(), vec![RuleGroupDesc {
        user: "user-1".into(), namespace: "namespace".into(), name: "group".into(), ..Default::default()
    }])]);
    let missing = futures::executor::block_on(store.load_rule_groups(&mut groups, Options::default())).unwrap();
    assert!(missing.is_empty());
    assert_eq!(groups["user-1"][0].rules, group.rules);
}

// Upstream: pkg/ruler/rulestore/bucketclient/bucket_client_test.go::TestDelete
#[test]
fn test_bucket_delete() {
    let bucket = Arc::new(InMemory::new());
    let store = BucketRuleStore::new(LocalBucket::new(bucket));
    let group = desc("user-1", "namespace", "group");
    futures::executor::block_on(store.set_rule_group("user-1", "namespace", &group)).unwrap();
    futures::executor::block_on(store.delete_rule_group("user-1", "namespace", "group")).unwrap();
    assert_eq!(
        futures::executor::block_on(store.get_rule_group("user-1", "namespace", "group", Options::default())).unwrap_err(),
        RuleStoreError::GroupNotFound
    );
    futures::executor::block_on(store.delete_namespace("user-1", "namespace")).unwrap_err();
}

// Upstream: pkg/ruler/rulestore/bucketclient/bucket_client_test.go::TestParseRuleGroupObjectKey
#[test]
fn test_parse_rule_group_object_key() {
    let key = get_rule_group_object_key("my-namespace", "my-group");
    assert_eq!(key, "bXktbmFtZXNwYWNl/bXktZ3JvdXA=");
    let (namespace, group) = parse_rule_group_object_key(&key).unwrap();
    assert_eq!(namespace, "my-namespace");
    assert_eq!(group, "my-group");
    assert_eq!(parse_rule_group_object_key("invalid").unwrap_err(), RuleStoreError::InvalidRuleGroupKey);
    assert_eq!(parse_rule_group_object_key("/").unwrap_err(), RuleStoreError::EmptyNamespace);
    assert_eq!(parse_rule_group_object_key("bmFtZXNwYWNl/").unwrap_err(), RuleStoreError::EmptyGroupName);
}

// Upstream: pkg/ruler/rulestore/bucketclient/bucket_client_test.go::TestParseRuleGroupObjectKeyWithUser
#[test]
fn test_parse_rule_group_object_key_with_user() {
    let key = get_rule_group_object_key("my-namespace", "my-group");
    let (user, namespace, group) = parse_rule_group_object_key_with_user(&format!("user-1/{key}")).unwrap();
    assert_eq!(user, "user-1");
    assert_eq!(namespace, "my-namespace");
    assert_eq!(group, "my-group");
    assert_eq!(parse_rule_group_object_key_with_user("invalid").unwrap_err(), RuleStoreError::InvalidRuleGroupKey);
    assert_eq!(parse_rule_group_object_key_with_user("/abc").unwrap_err(), RuleStoreError::EmptyUser);
}

// Upstream: pkg/ruler/rulestore/bucketclient/bucket_client_test.go::TestListAllRuleGroupsWithNoNamespaceOrGroup
#[test]
fn test_list_all_rule_groups_with_no_namespace_or_group() {
    let bucket = Arc::new(InMemory::new());
    let store = BucketRuleStore::new(LocalBucket::new(bucket));
    let a = desc("user-1", "ns-a", "group-a");
    let b = desc("user-1", "ns-b", "group-b");
    futures::executor::block_on(store.set_rule_group("user-1", "ns-a", &a)).unwrap();
    futures::executor::block_on(store.set_rule_group("user-1", "ns-b", &b)).unwrap();
    let listed = futures::executor::block_on(store.list_rule_groups_for_user_and_namespace("user-1", "", Options::default())).unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(futures::executor::block_on(store.list_all_users(Options::default())).unwrap(), vec!["user-1"]);
}

// Upstream: pkg/ruler/rulestore/bucketclient/bucket_client_test.go::TestCachingAndInvalidation
#[test]
fn test_caching_and_invalidation() {
    let bucket = Arc::new(InMemory::new());
    let store = BucketRuleStore::new(LocalBucket::new(bucket));
    let group = desc("user-1", "namespace", "group");
    futures::executor::block_on(store.set_rule_group("user-1", "namespace", &group)).unwrap();
    let mut initial = HashMap::from([("user-1".into(), vec![group.clone()])]);
    futures::executor::block_on(store.load_rule_groups(&mut initial, Options { disable_cache: false })).unwrap();
    let mut updated = group.clone();
    updated.rules[0].expr = "sum(up)".into();
    futures::executor::block_on(store.set_rule_group("user-1", "namespace", &updated)).unwrap();
    let mut refreshed = HashMap::from([("user-1".into(), vec![group])]);
    futures::executor::block_on(store.load_rule_groups(&mut refreshed, Options { disable_cache: true })).unwrap();
    assert_eq!(refreshed["user-1"][0].rules[0].expr, "sum(up)");
    assert!(updated.encode_to_vec() != initial["user-1"][0].encode_to_vec());
}

// Upstream: pkg/ruler/rulestore/config_test.go::TestIsDefaults
#[test]
fn test_is_defaults() {
    assert!(Config::defaults().is_defaults());
    assert!(!Config::zero().is_defaults());
    let mut custom = Config::defaults();
    custom.local.directory = "custom".into();
    assert!(!custom.is_defaults());
}

// Upstream: pkg/ruler/rulestore/local/local_test.go::TestClient_LoadRuleGroups
#[test]
fn test_client_load_rule_groups() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("user-1")).unwrap();
    std::fs::write(dir.path().join("user-1/namespace"), "groups:
- name: g
  rules:
  - record: r
    expr: up
").unwrap();
    let client = new_local_rules_client(LocalStoreConfig::new(dir.path().to_string_lossy())).unwrap();
    assert_eq!(futures::executor::block_on(client.list_all_users(Options::default())).unwrap(), vec!["user-1"]);
    let groups = futures::executor::block_on(client.list_rule_groups_for_user_and_namespace("user-1", "namespace", Options::default())).unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].name, "g");
    assert_eq!(groups[0].user, "user-1");
    let loaded = futures::executor::block_on(client.get_rule_group("user-1", "namespace", "g", Options::default())).unwrap();
    assert_eq!(loaded.rules[0].record, "r");
}
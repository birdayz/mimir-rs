//! Ports of the upstream usage-tracker client tests.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/usagetracker/usagetrackerclient/client_test.go

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use mimir_proto::ringpb::{
    Desc, InstanceDesc, InstanceState, OwnerDesc, OwnerState, PartitionDesc, PartitionRingDesc,
    PartitionState,
};
use mimir_ring::partition_ring::{
    MultiPartitionInstanceRing, PartitionRing, StaticPartitionRingReader,
};
use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
use mimir_ring::ring::{Ring, RingSettings};
use mimir_usagetracker::usagetrackerclient::client::{
    Config, LimitsProvider, UsageTrackerClient, UsageTrackerRejectionObserver, UserSeries,
};
use mimir_usagetracker::usagetrackerclient::grpc_client_pool::{
    FnClientFactory, UsageTrackerClientFactory, UsageTrackerRpcClient,
};
use mimir_usagetracker::usagetrackerpb::{
    GetUsersCloseToLimitRequest, GetUsersCloseToLimitResponse, TrackSeriesBatchRejection,
    TrackSeriesBatchRejectionUser, TrackSeriesBatchRequest, TrackSeriesBatchResponse,
};

#[derive(Default)]
struct MockLimits {
    limits: Mutex<HashMap<String, i64>>,
}
impl LimitsProvider for MockLimits {
    fn max_active_or_global_series_per_user(&self, user_id: &str) -> i64 {
        self.limits
            .lock()
            .unwrap()
            .get(user_id)
            .copied()
            .unwrap_or(0)
    }
}

#[derive(Default)]
struct RejectionObserver {
    rejections: Mutex<HashMap<String, usize>>,
}
impl RejectionObserver {
    fn count(&self, user: &str) -> usize {
        self.rejections
            .lock()
            .unwrap()
            .get(user)
            .copied()
            .unwrap_or(0)
    }
}
impl UsageTrackerRejectionObserver for RejectionObserver {
    fn observe_async_usage_tracker_rejection(&self, user_id: &str) {
        *self
            .rejections
            .lock()
            .unwrap()
            .entry(user_id.to_string())
            .or_insert(0) += 1;
    }
}

#[derive(Clone)]
struct MockRpc {
    response: Arc<
        dyn Fn(TrackSeriesBatchRequest) -> Result<TrackSeriesBatchResponse, String> + Send + Sync,
    >,
    close_to_limit:
        Arc<dyn Fn(GetUsersCloseToLimitRequest) -> GetUsersCloseToLimitResponse + Send + Sync>,
    calls: Arc<Mutex<Vec<TrackSeriesBatchRequest>>>,
    count: Arc<AtomicUsize>,
}
impl MockRpc {
    fn new(
        response: impl Fn(TrackSeriesBatchRequest) -> Result<TrackSeriesBatchResponse, String>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        Self {
            response: Arc::new(response),
            close_to_limit: Arc::new(|req| GetUsersCloseToLimitResponse {
                sorted_user_ids: vec![],
                partition: req.partition,
            }),
            calls: Arc::new(Mutex::new(Vec::new())),
            count: Arc::new(AtomicUsize::new(0)),
        }
    }
    fn with_close_to_limit(mut self, users: Vec<String>) -> Self {
        self.close_to_limit = Arc::new(move |req| {
            let mut ids = users.clone();
            ids.sort();
            GetUsersCloseToLimitResponse {
                sorted_user_ids: ids,
                partition: req.partition,
            }
        });
        self
    }
    fn calls(&self) -> Vec<TrackSeriesBatchRequest> {
        self.calls.lock().unwrap().clone()
    }
    fn count(&self) -> usize {
        self.count.load(Ordering::SeqCst)
    }
}
#[async_trait]
impl UsageTrackerRpcClient for MockRpc {
    async fn track_series_batch(
        &self,
        request: TrackSeriesBatchRequest,
        _timeout: Duration,
    ) -> Result<TrackSeriesBatchResponse, String> {
        self.count.fetch_add(1, Ordering::SeqCst);
        self.calls.lock().unwrap().push(request.clone());
        (self.response)(request)
    }
    async fn get_users_close_to_limit(
        &self,
        request: GetUsersCloseToLimitRequest,
        _timeout: Duration,
    ) -> Result<GetUsersCloseToLimitResponse, String> {
        Ok((self.close_to_limit)(request))
    }
    fn remote_address(&self) -> String {
        "mock".to_string()
    }
}

fn success(_req: TrackSeriesBatchRequest) -> Result<TrackSeriesBatchResponse, String> {
    Ok(TrackSeriesBatchResponse::default())
}

fn failing(_req: TrackSeriesBatchRequest) -> Result<TrackSeriesBatchResponse, String> {
    Err("failing instance".to_string())
}

fn rejected(
    partition: i32,
    user: &str,
    hashes: Vec<u64>,
) -> impl Fn(TrackSeriesBatchRequest) -> Result<TrackSeriesBatchResponse, String> + Send + Sync + 'static
{
    let user = user.to_string();
    move |_req| {
        Ok(TrackSeriesBatchResponse {
            rejections: vec![TrackSeriesBatchRejection {
                partition,
                users: vec![TrackSeriesBatchRejectionUser {
                    user_id: user.clone(),
                    rejected_series_hashes: hashes.clone(),
                }],
            }],
        })
    }
}

fn test_config() -> Config {
    Config {
        requests_hedging_delay: Duration::from_secs(3600),
        ..Config::default()
    }
}

fn instance_ring() -> Arc<Ring> {
    let mut desc = Desc::default();
    for (id, addr, zone, token) in [
        ("usage-tracker-zone-a-1", "1.1.1.1", "zone-a", 1u32),
        ("usage-tracker-zone-a-2", "2.2.2.2", "zone-a", 2),
        ("usage-tracker-zone-b-1", "3.3.3.3", "zone-b", 3),
        ("usage-tracker-zone-b-2", "4.4.4.4", "zone-b", 4),
    ] {
        desc.ingesters.insert(
            id.to_string(),
            InstanceDesc {
                addr: addr.to_string(),
                timestamp: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64,
                state: InstanceState::Active as i32,
                tokens: vec![token],
                zone: zone.to_string(),
                registered_timestamp: 0,
                id: id.to_string(),
                read_only_updated_timestamp: 0,
                read_only: false,
                versions: HashMap::new(),
            },
        );
    }
    Ring::from_desc(
        RingSettings {
            heartbeat_timeout: Duration::from_secs(60),
            replication_factor: 1,
            zone_awareness_enabled: false,
            excluded_zones: vec![],
            subring_cache_disabled: true,
        },
        desc,
        Arc::new(DefaultReplicationStrategy),
    )
    .unwrap()
}

fn partition_ring() -> (Arc<MultiPartitionInstanceRing>, Vec<PartitionDesc>) {
    let mut desc = PartitionRingDesc::default();
    desc.partitions.insert(
        1,
        PartitionDesc {
            tokens: vec![100, 200, 300],
            state: PartitionState::PartitionActive as i32,
            state_timestamp: 0,
            id: 1,
            state_change_locked: false,
            state_change_locked_timestamp: 0,
            token_scheme: 0,
        },
    );
    desc.partitions.insert(
        2,
        PartitionDesc {
            tokens: vec![400, 500, 600],
            state: PartitionState::PartitionActive as i32,
            state_timestamp: 0,
            id: 2,
            state_change_locked: false,
            state_change_locked_timestamp: 0,
            token_scheme: 0,
        },
    );
    for (id, pid) in [
        ("usage-tracker-zone-a-1", 1),
        ("usage-tracker-zone-a-2", 2),
        ("usage-tracker-zone-b-1", 1),
        ("usage-tracker-zone-b-2", 2),
    ] {
        desc.owners.insert(
            id.to_string(),
            OwnerDesc {
                owned_partition: pid,
                state: OwnerState::OwnerActive as i32,
                updated_timestamp: 0,
            },
        );
    }
    let ring = PartitionRing::new(desc).unwrap();
    let mut partitions = ring.partitions();
    partitions.sort_by_key(|p| p.id);
    let reader = Arc::new(StaticPartitionRingReader::new(ring));
    let inst = instance_ring();
    (
        Arc::new(MultiPartitionInstanceRing::new(
            reader,
            inst,
            Duration::from_secs(60),
        )),
        partitions,
    )
}

fn make_client(
    cfg: Config,
    mocks: HashMap<String, Arc<MockRpc>>,
    limits: Arc<MockLimits>,
    observer: Arc<RejectionObserver>,
) -> Arc<UsageTrackerClient> {
    let (pr, _) = partition_ring();
    let inst = instance_ring();
    let mut cfg = cfg;
    let map = Arc::new(mocks);
    cfg.client_factory = Some(Arc::new(FnClientFactory(move |instance: &InstanceDesc| {
        map.get(&instance.id)
            .map(|m| Arc::clone(m) as Arc<dyn UsageTrackerRpcClient>)
            .ok_or_else(|| format!("usage-tracker with ID {} not found", instance.id))
    })) as Arc<dyn UsageTrackerClientFactory>);
    UsageTrackerClient::new("test", cfg, pr, inst, limits, None, observer)
}

fn request_series(req: &TrackSeriesBatchRequest) -> Vec<u64> {
    assert_eq!(1, req.partitions.len());
    assert_eq!(1, req.partitions[0].users.len());
    req.partitions[0].users[0].series_hashes.clone()
}

fn request_partition(req: &TrackSeriesBatchRequest) -> i32 {
    assert_eq!(1, req.partitions.len());
    req.partitions[0].partition
}

fn all_mocks(
    response: impl Fn(TrackSeriesBatchRequest) -> Result<TrackSeriesBatchResponse, String>
        + Send
        + Sync
        + Clone
        + 'static,
) -> HashMap<String, Arc<MockRpc>> {
    [
        "usage-tracker-zone-a-1",
        "usage-tracker-zone-a-2",
        "usage-tracker-zone-b-1",
        "usage-tracker-zone-b-2",
    ]
    .into_iter()
    .map(|id| (id.to_string(), Arc::new(MockRpc::new(response.clone()))))
    .collect()
}

fn series_for(partitions: &[PartitionDesc], partition_index: usize, slots: &[usize]) -> Vec<u64> {
    let p = &partitions[partition_index];
    slots.iter().map(|&i| u64::from(p.tokens[i] - 1)).collect()
}

// Upstream: pkg/usagetracker/usagetrackerclient/client_test.go::TestUsageTrackerClient_TrackSeries
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_usage_tracker_client_track_series() {
    {
        let mocks = all_mocks(success);
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0, 1, 2]);
        let s2 = series_for(&partitions, 1, &[0, 1]);
        let mut all = s1.clone();
        all.extend(s2.clone());
        let rejected = c.track_series("user-1", &all).await.unwrap();
        assert!(rejected.is_empty());
        assert_eq!(0, mocks["usage-tracker-zone-a-1"].count());
        assert_eq!(0, mocks["usage-tracker-zone-a-2"].count());
        assert_eq!(1, mocks["usage-tracker-zone-b-1"].count());
        assert_eq!(1, mocks["usage-tracker-zone-b-2"].count());
        let req = &mocks["usage-tracker-zone-b-1"].calls()[0];
        assert_eq!(1, request_partition(req));
        assert_eq!(s1, request_series(req));
        let req = &mocks["usage-tracker-zone-b-2"].calls()[0];
        assert_eq!(2, request_partition(req));
        assert_eq!(s2, request_series(req));
        c.stop_and_await_terminated().await;
    }
    for return_rejected in [true, false] {
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0, 1, 2]);
        let s2 = series_for(&partitions, 1, &[0, 1]);
        let mut mocks = all_mocks(success);
        mocks.insert(
            "usage-tracker-zone-b-1".to_string(),
            Arc::new(MockRpc::new(rejected(1, "user-1", vec![s1[1]]))),
        );
        mocks.insert(
            "usage-tracker-zone-b-2".to_string(),
            Arc::new(MockRpc::new(rejected(2, "user-1", s2.clone()))),
        );
        let mut cfg = test_config();
        cfg.ignore_rejected_series = !return_rejected;
        cfg.prefer_availability_zone = "zone-b".to_string();
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        let mut all = s1.clone();
        all.extend(s2.clone());
        let mut got = c.track_series("user-1", &all).await.unwrap();
        got.sort();
        if return_rejected {
            let mut expected = vec![s1[1], s2[0], s2[1]];
            expected.sort();
            assert_eq!(expected, got);
        } else {
            assert!(got.is_empty());
        }
        c.stop_and_await_terminated().await;
    }
    {
        let mocks = all_mocks(success);
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        assert!(c.track_series("user-1", &[]).await.unwrap().is_empty());
        assert_eq!(0, mocks["usage-tracker-zone-b-1"].count());
        c.stop_and_await_terminated().await;
    }
    {
        let mocks = all_mocks(failing);
        let mut cfg = test_config();
        cfg.ignore_errors = true;
        cfg.prefer_availability_zone = "zone-b".to_string();
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0, 1, 2]);
        assert!(c.track_series("user-1", &s1).await.unwrap().is_empty());
        assert_eq!(1, mocks["usage-tracker-zone-b-1"].count());
        c.stop_and_await_terminated().await;
    }
}

// Upstream: pkg/usagetracker/usagetrackerclient/client_test.go::TestUsageTrackerClient_CanTrackAsync
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_usage_tracker_client_can_track_async() {
    let cases = [
        ("user-1", vec!["user-2", "user-3"], 100_000, 0, true),
        (
            "user-2",
            vec!["user-1", "user-2", "user-3"],
            100_000,
            0,
            false,
        ),
        ("user-1", vec![], 50_000, 100_000, false),
        ("user-1", vec![], 100_000, 100_000, true),
        ("user-1", vec![], 150_000, 100_000, true),
        ("user-1", vec![], 0, 100_000, true),
        ("user-1", vec!["user-1", "user-2"], 50_000, 100_000, false),
        ("user-1", vec![], 100_000, 0, true),
    ];
    for (user, close, limit, min_limit, expected) in cases {
        let mut mocks = all_mocks(success);
        for m in mocks.values_mut() {
            *m = Arc::new(
                MockRpc::new(success)
                    .with_close_to_limit(close.iter().map(|s| s.to_string()).collect()),
            );
        }
        let limits = Arc::new(MockLimits::default());
        limits
            .limits
            .lock()
            .unwrap()
            .insert(user.to_string(), limit);
        let mut cfg = test_config();
        cfg.min_series_limit_for_async_tracking = min_limit;
        let c = make_client(cfg, mocks, limits, Arc::new(RejectionObserver::default()));
        c.start_and_await_running().await.unwrap();
        assert_eq!(
            expected,
            c.can_track_async(user),
            "user={user} close={close:?} limit={limit} min={min_limit}"
        );
        c.stop_and_await_terminated().await;
    }
}

// Upstream: pkg/usagetracker/usagetrackerclient/client_test.go::TestUsageTrackerClient_TrackSeriesBatch
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_usage_tracker_client_track_series_batch() {
    {
        let mocks = all_mocks(success);
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        cfg.batch_delay = Duration::from_secs(3600);
        let observer = Arc::new(RejectionObserver::default());
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            observer.clone(),
        );
        c.start_and_await_running().await.unwrap();
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0, 1, 2]);
        let s2 = series_for(&partitions, 0, &[0, 1]);
        c.track_series_async_batch("user-1", &s1).await.unwrap();
        c.track_series_async_batch("user-2", &s2).await.unwrap();
        assert_eq!(0, mocks["usage-tracker-zone-b-1"].count());
        c.test_flush_async().await;
        assert_eq!(1, mocks["usage-tracker-zone-b-1"].count());
        assert_eq!(0, mocks["usage-tracker-zone-b-2"].count());
        assert_eq!(0, observer.count("user-1"));
        let req = &mocks["usage-tracker-zone-b-1"].calls()[0];
        assert_eq!(1, req.partitions.len());
        assert_eq!(1, req.partitions[0].partition);
        assert_eq!(2, req.partitions[0].users.len());
        assert_eq!("user-1", req.partitions[0].users[0].user_id);
        assert_eq!(s1, req.partitions[0].users[0].series_hashes);
        assert_eq!("user-2", req.partitions[0].users[1].user_id);
        assert_eq!(s2, req.partitions[0].users[1].series_hashes);
        c.stop_and_await_terminated().await;
    }
    {
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0, 1, 2]);
        let s2 = series_for(&partitions, 1, &[0, 1]);
        let mut mocks = all_mocks(success);
        mocks.insert(
            "usage-tracker-zone-b-1".to_string(),
            Arc::new(MockRpc::new(failing)),
        );
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        cfg.batch_delay = Duration::from_secs(3600);
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        c.track_series_async_batch("user-1", &s1).await.unwrap();
        c.track_series_async_batch("user-2", &s2).await.unwrap();
        c.test_flush_async().await;
        assert_eq!(1, mocks["usage-tracker-zone-b-1"].count());
        assert_eq!(1, mocks["usage-tracker-zone-b-2"].count());
        assert_eq!(1, mocks["usage-tracker-zone-a-1"].count());
        assert_eq!(0, mocks["usage-tracker-zone-a-2"].count());
        let req = &mocks["usage-tracker-zone-a-1"].calls()[0];
        assert_eq!(1, request_partition(req));
        assert_eq!(s1, request_series(req));
        c.stop_and_await_terminated().await;
    }
    {
        let mocks = all_mocks(success);
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        cfg.max_batch_series = 5;
        cfg.batch_delay = Duration::from_secs(3600);
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0]);
        let s2 = series_for(&partitions, 0, &[1, 2]);
        let s3 = series_for(&partitions, 0, &[0, 1, 2]);
        c.track_series_async_batch("user-0", &s1).await.unwrap();
        c.track_series_async_batch("user-1", &s2).await.unwrap();
        c.track_series_async_batch("user-2", &s3).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(1, mocks["usage-tracker-zone-b-1"].count());
        c.stop_and_await_terminated().await;
    }
    {
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0, 1, 2, 0, 1]);
        let mut mocks = all_mocks(success);
        mocks.insert(
            "usage-tracker-zone-b-1".to_string(),
            Arc::new(MockRpc::new(rejected(1, "user-1", vec![s1[2], s1[3]]))),
        );
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        cfg.batch_delay = Duration::from_secs(3600);
        let observer = Arc::new(RejectionObserver::default());
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            observer.clone(),
        );
        c.start_and_await_running().await.unwrap();
        c.track_series_async_batch("user-1", &s1).await.unwrap();
        c.track_series_async_batch("user-2", &[s1[0]])
            .await
            .unwrap();
        c.test_flush_async().await;
        assert_eq!(1, observer.count("user-1"));
        assert_eq!(0, observer.count("user-2"));
        c.stop_and_await_terminated().await;
    }
}

// Upstream: pkg/usagetracker/usagetrackerclient/client_test.go::TestUsageTrackerClient_TrackSeriesSyncBatched
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_usage_tracker_client_track_series_sync_batched() {
    {
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0, 1, 2]);
        let s2 = series_for(&partitions, 0, &[0, 1]);
        let mut mocks = all_mocks(success);
        mocks.insert(
            "usage-tracker-zone-b-1".to_string(),
            Arc::new(MockRpc::new(rejected(1, "user-1", vec![s1[1]]))),
        );
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        cfg.sync_batch_delay = Duration::from_secs(3600);
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        let c1 = c.clone();
        let s1c = s1.clone();
        let t1 = tokio::spawn(async move { c1.track_series("user-1", &s1c).await });
        let c2 = c.clone();
        let s2c = s2.clone();
        let t2 = tokio::spawn(async move { c2.track_series("user-2", &s2c).await });
        for _ in 0..1000 {
            if c.pending_sync_count(1) == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(2, c.pending_sync_count(1));
        c.test_flush_sync().await;
        let r1 = t1.await.unwrap().unwrap();
        let r2 = t2.await.unwrap().unwrap();
        assert_eq!(vec![s1[1]], r1);
        assert!(r2.is_empty());
        assert_eq!(1, mocks["usage-tracker-zone-b-1"].count());
        let req = &mocks["usage-tracker-zone-b-1"].calls()[0];
        assert_eq!(2, req.partitions[0].users.len());
        c.stop_and_await_terminated().await;
    }
    {
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0, 1, 2]);
        let mut mocks = all_mocks(success);
        mocks.insert(
            "usage-tracker-zone-b-1".to_string(),
            Arc::new(MockRpc::new(rejected(1, "user-1", vec![s1[1]]))),
        );
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        cfg.sync_batch_delay = Duration::from_millis(50);
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        let rejected = c.track_series("user-1", &s1).await.unwrap();
        assert_eq!(vec![s1[1]], rejected);
        assert_eq!(1, mocks["usage-tracker-zone-b-1"].count());
        let v = c.sync_flushes().with_label_values(&["linger"]).get();
        assert_eq!(1.0, v);
        c.stop_and_await_terminated().await;
    }
    {
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0, 1, 2]);
        let mocks = all_mocks(success);
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        cfg.sync_batch_delay = Duration::from_secs(3600);
        cfg.max_batch_series = 3;
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        assert!(c.track_series("user-1", &s1).await.unwrap().is_empty());
        assert_eq!(1, mocks["usage-tracker-zone-b-1"].count());
        assert_eq!(1.0, c.sync_flushes().with_label_values(&["size"]).get());
        c.stop_and_await_terminated().await;
    }
    for ignore in [true, false] {
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0]);
        let mocks = all_mocks(failing);
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        cfg.sync_batch_delay = Duration::from_millis(50);
        cfg.ignore_errors = ignore;
        let c = make_client(
            cfg,
            mocks,
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        let result = c.track_series("user-1", &s1).await;
        if ignore {
            assert!(result.unwrap().is_empty());
        } else {
            assert!(result.is_err());
        }
        c.stop_and_await_terminated().await;
    }
    {
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0, 1]);
        let s2 = series_for(&partitions, 1, &[0, 1]);
        let mocks = all_mocks(success);
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        cfg.sync_batch_delay = Duration::from_millis(50);
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        let mut all = s1.clone();
        all.extend(s2.clone());
        assert!(c.track_series("user-1", &all).await.unwrap().is_empty());
        assert_eq!(1, mocks["usage-tracker-zone-b-1"].count());
        assert_eq!(1, mocks["usage-tracker-zone-b-2"].count());
        c.stop_and_await_terminated().await;
    }
    {
        let (_, partitions) = partition_ring();
        let s1 = series_for(&partitions, 0, &[0, 1]);
        let mocks = all_mocks(success);
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        cfg.sync_batch_independent_partition_timeouts = true;
        cfg.sync_batch_delay = Duration::from_millis(50);
        let c = make_client(
            cfg,
            mocks.clone(),
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        assert!(c.track_series("user-1", &s1).await.unwrap().is_empty());
        assert_eq!(1, mocks["usage-tracker-zone-b-1"].count());
        assert_eq!(1.0, c.sync_flushes().with_label_values(&["linger"]).get());
        c.stop_and_await_terminated().await;
    }
}

// Upstream: pkg/usagetracker/usagetrackerclient/client_test.go::TestUsageTrackerClient_TrackSeriesMulti
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_usage_tracker_client_track_series_multi() {
    let (_, partitions) = partition_ring();
    let s1 = series_for(&partitions, 0, &[0, 1, 2]);
    let s2 = series_for(&partitions, 0, &[0, 1]);
    let mut mocks = all_mocks(success);
    mocks.insert(
        "usage-tracker-zone-b-1".to_string(),
        Arc::new(MockRpc::new(rejected(1, "user-1", vec![s1[1]]))),
    );
    let mut cfg = test_config();
    cfg.prefer_availability_zone = "zone-b".to_string();
    cfg.sync_batch_delay = Duration::from_secs(3600);
    let c = make_client(
        cfg,
        mocks.clone(),
        Arc::new(MockLimits::default()),
        Arc::new(RejectionObserver::default()),
    );
    c.start_and_await_running().await.unwrap();
    let c2 = c.clone();
    let users = vec![
        UserSeries {
            user_id: "user-1".to_string(),
            series: s1.clone(),
        },
        UserSeries {
            user_id: "user-2".to_string(),
            series: s2.clone(),
        },
    ];
    let handle = tokio::spawn(async move { c2.track_series_multi(&users).await });
    for _ in 0..1000 {
        if c.pending_sync_count(1) == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(2, c.pending_sync_count(1));
    c.test_flush_sync().await;
    let rejected = handle.await.unwrap().unwrap();
    assert_eq!(2, rejected.len());
    assert_eq!(vec![s1[1]], rejected[0]);
    assert!(rejected[1].is_empty());
    assert_eq!(1, mocks["usage-tracker-zone-b-1"].count());
    let req = &mocks["usage-tracker-zone-b-1"].calls()[0];
    assert_eq!(2, req.partitions[0].users.len());
    c.stop_and_await_terminated().await;
}

// Upstream: pkg/usagetracker/usagetrackerclient/client_test.go::TestUsageTrackerBatcherPartitionsGrowth
#[test]
fn test_usage_tracker_batcher_partitions_growth() {
    let mocks = all_mocks(success);
    let mut cfg = test_config();
    cfg.prefer_availability_zone = "zone-b".to_string();
    let c = make_client(
        cfg,
        mocks,
        Arc::new(MockLimits::default()),
        Arc::new(RejectionObserver::default()),
    );
    let initial_len = c.batcher_len();
    assert_eq!(64, initial_len);
    let initial_ptr = c.batcher_ptr();
    assert!(!c.batcher_is_set(0));
    c.grow_batchers(0);
    assert_eq!(initial_len, c.batcher_len());
    assert_eq!(initial_ptr, c.batcher_ptr());
    c.grow_batchers(initial_len as i32 - 1);
    assert_eq!(initial_len, c.batcher_len());
    assert_eq!(initial_ptr, c.batcher_ptr());
    c.grow_batchers(initial_len as i32);
    assert_eq!(initial_len * 2, c.batcher_len());
    assert_ne!(initial_ptr, c.batcher_ptr());
    c.grow_batchers(initial_len as i32 * 2 - 1);
    assert_eq!(initial_len * 2, c.batcher_len());
    c.grow_batchers(initial_len as i32 * 2);
    assert_eq!(initial_len * 4, c.batcher_len());
}

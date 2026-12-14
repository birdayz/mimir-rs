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
    InstanceRingReader, MultiPartitionInstanceRing, PartitionRing, StaticPartitionRingReader,
};
use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
use mimir_ring::ring::{Ring, RingError, RingSettings};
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
    partition_ring_over(instance_ring())
}

fn partition_ring_over(
    inst: Arc<dyn InstanceRingReader>,
) -> (Arc<MultiPartitionInstanceRing>, Vec<PartitionDesc>) {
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

fn client_over(
    cfg: Config,
    mocks: HashMap<String, Arc<MockRpc>>,
    partition_ring: Arc<MultiPartitionInstanceRing>,
    instance_ring: Arc<dyn InstanceRingReader>,
) -> Arc<UsageTrackerClient> {
    let mut cfg = cfg;
    let map = Arc::new(mocks);
    cfg.client_factory = Some(Arc::new(FnClientFactory(move |instance: &InstanceDesc| {
        map.get(&instance.id)
            .map(|m| Arc::clone(m) as Arc<dyn UsageTrackerRpcClient>)
            .ok_or_else(|| format!("usage-tracker with ID {} not found", instance.id))
    })) as Arc<dyn UsageTrackerClientFactory>);
    UsageTrackerClient::new(
        "test",
        cfg,
        partition_ring,
        instance_ring,
        Arc::new(MockLimits::default()),
        None,
        Arc::new(RejectionObserver::default()),
    )
}

fn empty_partition_ring() -> Arc<MultiPartitionInstanceRing> {
    let ring = PartitionRing::new(PartitionRingDesc::default()).unwrap();
    Arc::new(MultiPartitionInstanceRing::new(
        Arc::new(StaticPartitionRingReader::new(ring)),
        instance_ring(),
        Duration::from_secs(60),
    ))
}

fn failing_partition_mocks(
    failing_partition_zone_b: &str,
    failing_partition_zone_a: &str,
    other_partition_zone_b: &str,
    rejected_user: &str,
    rejected_hashes: Vec<u64>,
    rejected_partition: i32,
) -> HashMap<String, Arc<MockRpc>> {
    let mut mocks = all_mocks(success);
    mocks.insert(
        failing_partition_zone_b.to_string(),
        Arc::new(MockRpc::new(failing)),
    );
    mocks.insert(
        failing_partition_zone_a.to_string(),
        Arc::new(MockRpc::new(failing)),
    );
    mocks.insert(
        other_partition_zone_b.to_string(),
        Arc::new(MockRpc::new(rejected(
            rejected_partition,
            rejected_user,
            rejected_hashes,
        ))),
    );
    mocks
}

fn multi_users(partitions: &[PartitionDesc]) -> (Vec<UserSeries>, Vec<u64>, Vec<u64>) {
    let s1 = series_for(partitions, 0, &[0, 1]);
    let s2 = series_for(partitions, 1, &[0, 1]);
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
    (users, s1, s2)
}

// ignore_errors applies only to failed operations; a healthy tracker's rejections are kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_ignore_errors_keeps_successful_rejections() {
    let (_, partitions) = partition_ring();
    let s1 = series_for(&partitions, 0, &[0, 1, 2]);
    let mut mocks = all_mocks(success);
    mocks.insert(
        "usage-tracker-zone-b-1".to_string(),
        Arc::new(MockRpc::new(rejected(1, "user-1", vec![s1[1]]))),
    );
    let mut cfg = test_config();
    cfg.prefer_availability_zone = "zone-b".to_string();
    cfg.ignore_errors = true;
    cfg.sync_batch_delay = Duration::from_millis(20);
    let c = make_client(
        cfg,
        mocks,
        Arc::new(MockLimits::default()),
        Arc::new(RejectionObserver::default()),
    );
    c.start_and_await_running().await.unwrap();
    assert_eq!(vec![s1[1]], c.track_series("user-1", &s1).await.unwrap());
    let users = vec![UserSeries {
        user_id: "user-1".to_string(),
        series: s1.clone(),
    }];
    assert_eq!(
        vec![vec![s1[1]]],
        c.track_series_multi(&users).await.unwrap()
    );
    c.stop_and_await_terminated().await;
}

// ignore_rejected_series drops rejections of healthy trackers but never hides failures.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_ignore_rejected_series_does_not_ignore_errors() {
    let (_, partitions) = partition_ring();
    let s1 = series_for(&partitions, 0, &[0, 1, 2]);
    let (users, _, _) = multi_users(&partitions);
    let mut cfg = test_config();
    cfg.prefer_availability_zone = "zone-b".to_string();
    cfg.ignore_rejected_series = true;
    cfg.sync_batch_delay = Duration::from_millis(20);
    let c = make_client(
        cfg,
        all_mocks(failing),
        Arc::new(MockLimits::default()),
        Arc::new(RejectionObserver::default()),
    );
    c.start_and_await_running().await.unwrap();
    assert!(c.track_series("user-1", &s1).await.is_err());
    assert!(c.track_series_multi(&users).await.is_err());
    c.stop_and_await_terminated().await;
}

// Go waitSeriesSyncBatched: a failed entry yields no rejections while the other entries keep
// theirs, and ignore_rejected_series applies to the successful ones only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_track_series_multi_ignore_errors_is_per_entry() {
    let (_, partitions) = partition_ring();
    let (users, _, s2) = multi_users(&partitions);
    for (ignore_errors, ignore_rejected) in [(true, false), (false, false), (true, true)] {
        let mocks = failing_partition_mocks(
            "usage-tracker-zone-b-1",
            "usage-tracker-zone-a-1",
            "usage-tracker-zone-b-2",
            "user-2",
            s2.clone(),
            2,
        );
        let mut cfg = test_config();
        cfg.prefer_availability_zone = "zone-b".to_string();
        cfg.ignore_errors = ignore_errors;
        cfg.ignore_rejected_series = ignore_rejected;
        cfg.sync_batch_delay = Duration::from_millis(20);
        let c = make_client(
            cfg,
            mocks,
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        c.start_and_await_running().await.unwrap();
        let got = c.track_series_multi(&users).await;
        match (ignore_errors, ignore_rejected) {
            (true, false) => {
                let got = got.unwrap();
                assert!(got[0].is_empty());
                let mut r = got[1].clone();
                r.sort();
                let mut want = s2.clone();
                want.sort();
                assert_eq!(want, r);
            }
            (false, _) => assert!(got.is_err()),
            (true, true) => assert_eq!(vec![Vec::<u64>::new(); 2], got.unwrap()),
        }
        c.stop_and_await_terminated().await;
    }
}

// A ring lookup failure is an error like any other: ignore_errors applies to both entry points.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_ignore_errors_covers_ring_lookup_failures() {
    let (_, partitions) = partition_ring();
    let (users, _, _) = multi_users(&partitions);
    let s1 = series_for(&partitions, 0, &[0, 1]);
    for ignore_errors in [true, false] {
        let mut cfg = test_config();
        cfg.ignore_errors = ignore_errors;
        cfg.users_close_to_limit_cache_startup_retries = 1;
        let c = client_over(
            cfg,
            all_mocks(success),
            empty_partition_ring(),
            instance_ring(),
        );
        c.start_and_await_running().await.unwrap();
        let single = c.track_series("user-1", &s1).await;
        let multi = c.track_series_multi(&users).await;
        if ignore_errors {
            assert!(single.unwrap().is_empty());
            assert_eq!(vec![Vec::<u64>::new(); 2], multi.unwrap());
        } else {
            assert!(single.is_err());
            assert!(multi.is_err());
        }
        c.stop_and_await_terminated().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_config_rejects_zero_batch_intervals() {
    type Setter = fn(&mut Config);
    let cases: [(&str, Setter); 3] = [
        ("batch-delay", |c| c.batch_delay = Duration::ZERO),
        ("sync-batch-delay", |c| c.sync_batch_delay = Duration::ZERO),
        ("users-close-to-limit-poll-interval", |c| {
            c.users_close_to_limit_poll_interval = Duration::ZERO
        }),
    ];
    assert!(Config::default().validate().is_ok());
    for (flag, set) in cases {
        let mut cfg = test_config();
        set(&mut cfg);
        assert_eq!(
            Err(format!(
                "-distributor.usage-tracker-client.{flag} must be greater than 0"
            )),
            cfg.validate()
        );
        let c = make_client(
            cfg,
            all_mocks(success),
            Arc::new(MockLimits::default()),
            Arc::new(RejectionObserver::default()),
        );
        let err = c.start_and_await_running().await.unwrap_err();
        assert!(err.contains(flag), "{err}");
    }
}

// Graceful stop sends the async batches that were accepted but not yet flushed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_stop_flushes_pending_async_batches() {
    let mocks = all_mocks(success);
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
    let (_, partitions) = partition_ring();
    let s1 = series_for(&partitions, 0, &[0, 1, 2]);
    let s2 = series_for(&partitions, 1, &[0, 1]);
    c.track_series_async_batch("user-1", &s1).await.unwrap();
    c.track_series_async_batch("user-2", &s2).await.unwrap();
    assert_eq!(0, mocks["usage-tracker-zone-b-1"].count());
    assert_eq!(0, mocks["usage-tracker-zone-b-2"].count());
    c.stop_and_await_terminated().await;
    let req = &mocks["usage-tracker-zone-b-1"].calls();
    assert_eq!(1, req.len());
    assert_eq!(s1, request_series(&req[0]));
    let req = &mocks["usage-tracker-zone-b-2"].calls();
    assert_eq!(1, req.len());
    assert_eq!(s2, request_series(&req[0]));
    c.track_series_async_batch("user-3", &s1).await.unwrap();
    c.test_flush_async().await;
    assert_eq!(1, mocks["usage-tracker-zone-b-1"].count());
}

struct GatedRpc {
    gate: Arc<tokio::sync::Semaphore>,
    started: Arc<AtomicUsize>,
    completed: Arc<AtomicUsize>,
}

#[async_trait]
impl UsageTrackerRpcClient for GatedRpc {
    async fn track_series_batch(
        &self,
        _request: TrackSeriesBatchRequest,
        _timeout: Duration,
    ) -> Result<TrackSeriesBatchResponse, String> {
        self.started.fetch_add(1, Ordering::SeqCst);
        let _permit = self.gate.acquire().await.unwrap();
        self.completed.fetch_add(1, Ordering::SeqCst);
        Ok(TrackSeriesBatchResponse::default())
    }
    async fn get_users_close_to_limit(
        &self,
        request: GetUsersCloseToLimitRequest,
        _timeout: Duration,
    ) -> Result<GetUsersCloseToLimitResponse, String> {
        Ok(GetUsersCloseToLimitResponse {
            sorted_user_ids: vec![],
            partition: request.partition,
        })
    }
    fn remote_address(&self) -> String {
        "gated".to_string()
    }
}

// Stop joins flushes already in flight (size-threshold flushes run detached from the ticker).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_stop_waits_for_in_flight_async_flushes() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let started = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));
    let rpc = Arc::new(GatedRpc {
        gate: Arc::clone(&gate),
        started: Arc::clone(&started),
        completed: Arc::clone(&completed),
    });
    let mut cfg = test_config();
    cfg.batch_delay = Duration::from_secs(3600);
    cfg.max_batch_series = 3;
    cfg.client_factory = Some(Arc::new(FnClientFactory(move |_: &InstanceDesc| {
        Ok(Arc::clone(&rpc) as Arc<dyn UsageTrackerRpcClient>)
    })) as Arc<dyn UsageTrackerClientFactory>);
    let (pr, partitions) = partition_ring();
    let c = UsageTrackerClient::new(
        "test",
        cfg,
        pr,
        instance_ring(),
        Arc::new(MockLimits::default()),
        None,
        Arc::new(RejectionObserver::default()),
    );
    c.start_and_await_running().await.unwrap();
    let s1 = series_for(&partitions, 0, &[0, 1, 2]);
    c.track_series_async_batch("user-1", &s1).await.unwrap();
    for _ in 0..1000 {
        if started.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(1, started.load(Ordering::SeqCst));
    let stopper = Arc::clone(&c);
    let stop = tokio::spawn(async move { stopper.stop_and_await_terminated().await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!stop.is_finished(), "stop returned with a flush in flight");
    assert_eq!(0, completed.load(Ordering::SeqCst));
    gate.add_permits(8);
    stop.await.unwrap();
    assert_eq!(1, completed.load(Ordering::SeqCst));
}

struct MutableInstances(Mutex<HashMap<String, InstanceDesc>>);

impl InstanceRingReader for MutableInstances {
    fn get_instance(&self, id: &str) -> Result<InstanceDesc, RingError> {
        self.0
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or(RingError::InstanceNotFound)
    }
    fn instances_count(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

// dskit ring/client.Pool keys clients by address: an instance that moves keeps its ID but must
// be dialled at the new address, and the old address is reconciled away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_client_pool_follows_instance_address_changes() {
    let ring = instance_ring();
    let instances = Arc::new(MutableInstances(Mutex::new(
        [
            "usage-tracker-zone-a-1",
            "usage-tracker-zone-a-2",
            "usage-tracker-zone-b-1",
            "usage-tracker-zone-b-2",
        ]
        .into_iter()
        .map(|id| (id.to_string(), ring.get_instance(id).unwrap()))
        .collect(),
    )));
    let (pr, partitions) = partition_ring_over(instances.clone());
    let by_addr: HashMap<String, Arc<MockRpc>> = ["1.1.1.1", "2.2.2.2", "3.3.3.3", "4.4.4.4", "9.9.9.9"]
        .into_iter()
        .map(|addr| (addr.to_string(), Arc::new(MockRpc::new(success))))
        .collect();
    let dials = Arc::new(Mutex::new(Vec::<String>::new()));
    let mut cfg = test_config();
    cfg.prefer_availability_zone = "zone-b".to_string();
    cfg.sync_batch_delay = Duration::from_millis(20);
    let factory_map = by_addr.clone();
    let factory_dials = Arc::clone(&dials);
    cfg.client_factory = Some(Arc::new(FnClientFactory(move |instance: &InstanceDesc| {
        factory_dials.lock().unwrap().push(instance.addr.clone());
        Ok(Arc::clone(&factory_map[&instance.addr]) as Arc<dyn UsageTrackerRpcClient>)
    })) as Arc<dyn UsageTrackerClientFactory>);
    let c = UsageTrackerClient::new(
        "test",
        cfg,
        pr,
        instances.clone(),
        Arc::new(MockLimits::default()),
        None,
        Arc::new(RejectionObserver::default()),
    );
    c.start_and_await_running().await.unwrap();
    let s1 = series_for(&partitions, 0, &[0, 1, 2]);
    c.track_series("user-1", &s1).await.unwrap();
    assert_eq!(1, by_addr["3.3.3.3"].count());

    instances
        .0
        .lock()
        .unwrap()
        .get_mut("usage-tracker-zone-b-1")
        .unwrap()
        .addr = "9.9.9.9".to_string();
    c.track_series("user-1", &s1).await.unwrap();
    assert_eq!(1, by_addr["3.3.3.3"].count());
    assert_eq!(1, by_addr["9.9.9.9"].count());
    assert_eq!(
        1,
        dials.lock().unwrap().iter().filter(|a| *a == "9.9.9.9").count()
    );

    let before = c.pool_len();
    c.remove_stale_clients();
    assert_eq!(before - 1, c.pool_len());
    c.track_series("user-1", &s1).await.unwrap();
    assert_eq!(2, by_addr["9.9.9.9"].count());
    assert_eq!(
        1,
        dials.lock().unwrap().iter().filter(|a| *a == "9.9.9.9").count()
    );
    c.stop_and_await_terminated().await;
}

//! Ports of scheduler/offset_scanner_test.go.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use common::*;
use mimir_blockbuilder::scheduler::{
    new_offset_scanner, scan_probe_times, OffsetFinder, OffsetStore, OffsetTime, PartitionOffsets,
};
use mimir_common::services::ServiceContext;

// Upstream: pkg/blockbuilder/scheduler/offset_scanner_test.go::TestProbeSingleClusterOffsets
#[test]
fn test_probe_single_cluster_offsets() {
    struct Case {
        name: &'static str,
        offsets: Vec<OffsetTime>,
        start: i64,
        resume: i64,
        end: i64,
        job_size: Duration,
        end_time: DateTime<Utc>,
        expected: Vec<OffsetTime>,
        min_scan_time: DateTime<Utc>,
    }
    let t = |h, m, s, ms| utc(2025, 3, 1, h, m, s, ms);
    let cases = vec![
        Case {
            name: "no new data",
            offsets: vec![
                offset_time(1000, t(10, 0, 0, 100)),
                offset_time(1001, t(10, 0, 0, 101)),
                offset_time(1999, t(10, 0, 0, 199)),
            ],
            start: 0,
            resume: 2000,
            end: 2000,
            job_size: Duration::from_millis(200),
            end_time: t(10, 0, 0, 600),
            min_scan_time: Utc.with_ymd_and_hms(2025, 2, 20, 10, 0, 0).unwrap()
                + chrono::Duration::milliseconds(600),
            expected: vec![offset_time(2000, t(10, 0, 0, 600))],
        },
        Case {
            name: "record at or after end time is registered instead of the end offset",
            offsets: vec![offset_time(2000, t(10, 0, 0, 700))],
            start: 0,
            resume: 2000,
            end: 2001,
            job_size: Duration::from_millis(200),
            end_time: t(10, 0, 0, 600),
            min_scan_time: Utc.with_ymd_and_hms(2025, 2, 20, 10, 0, 0).unwrap()
                + chrono::Duration::milliseconds(600),
            expected: vec![offset_time(2000, t(10, 0, 0, 700))],
        },
        Case {
            name: "old data with single unconsumed record",
            offsets: vec![
                offset_time(1999, t(10, 0, 0, 100)),
                offset_time(2000, t(10, 0, 0, 200)),
            ],
            start: 0,
            resume: 2000,
            end: 2001,
            job_size: Duration::from_millis(200),
            end_time: t(10, 0, 0, 600),
            min_scan_time: Utc.with_ymd_and_hms(2025, 2, 20, 10, 0, 0).unwrap()
                + chrono::Duration::milliseconds(600),
            expected: vec![
                offset_time(2000, t(10, 0, 0, 200)),
                offset_time(2001, t(10, 0, 0, 600)),
            ],
        },
        Case {
            name: "one record: no new data",
            offsets: vec![offset_time(1999, t(10, 0, 0, 100))],
            start: 0,
            resume: 2000,
            end: 2000,
            job_size: Duration::from_millis(200),
            end_time: t(10, 0, 0, 600),
            min_scan_time: Utc.with_ymd_and_hms(2025, 2, 20, 10, 0, 0).unwrap()
                + chrono::Duration::milliseconds(600),
            expected: vec![offset_time(2000, t(10, 0, 0, 600))],
        },
        Case {
            name: "empty partition: no data",
            offsets: vec![],
            start: 0,
            resume: 0,
            end: 0,
            job_size: Duration::from_millis(200),
            end_time: t(10, 0, 0, 600),
            min_scan_time: Utc.with_ymd_and_hms(2025, 2, 20, 10, 0, 0).unwrap()
                + chrono::Duration::milliseconds(600),
            expected: vec![offset_time(0, t(10, 0, 0, 600))],
        },
        Case {
            name: "data gaps wider than job size",
            offsets: vec![
                offset_time(999, t(10, 0, 0, 99)),
                offset_time(1000, t(10, 0, 0, 100)),
                offset_time(1001, t(10, 0, 0, 101)),
                offset_time(1002, t(10, 0, 0, 102)),
                offset_time(1003, t(10, 0, 0, 103)),
                offset_time(1004, t(10, 0, 0, 104)),
                offset_time(1005, t(10, 0, 0, 105)),
                offset_time(1006, t(10, 0, 0, 106)),
                offset_time(1007, t(10, 0, 0, 107)),
                offset_time(1008, t(10, 0, 0, 108)),
                offset_time(1009, t(10, 0, 0, 109)),
                offset_time(1010, t(10, 0, 0, 110)),
                offset_time(1011, t(10, 0, 0, 111)),
                offset_time(1012, t(10, 0, 0, 112)),
                offset_time(1013, t(10, 0, 0, 500)),
                offset_time(1014, t(10, 0, 0, 501)),
                offset_time(1015, t(10, 0, 0, 502)),
                offset_time(1016, t(10, 0, 0, 503)),
                offset_time(1017, t(10, 0, 0, 600)),
            ],
            start: 0,
            resume: 1000,
            end: 1020,
            job_size: Duration::from_millis(100),
            end_time: t(10, 0, 0, 600),
            min_scan_time: Utc.with_ymd_and_hms(2025, 2, 20, 10, 0, 0).unwrap()
                + chrono::Duration::milliseconds(600),
            expected: vec![
                offset_time(1000, t(10, 0, 0, 99)),
                offset_time(1001, t(10, 0, 0, 101)),
                offset_time(1013, t(10, 0, 0, 500)),
                offset_time(1014, t(10, 0, 0, 501)),
                offset_time(1017, t(10, 0, 0, 600)),
                offset_time(1020, t(10, 0, 0, 600)),
            ],
        },
        Case {
            name: "records with duplicate timestamps",
            offsets: vec![
                offset_time(1000, t(10, 0, 0, 100)),
                offset_time(1001, t(10, 0, 0, 101)),
                offset_time(1002, t(10, 0, 0, 102)),
                offset_time(1003, t(10, 0, 0, 102)),
                offset_time(1004, t(10, 0, 0, 102)),
                offset_time(1005, t(10, 0, 0, 102)),
                offset_time(1006, t(10, 0, 0, 102)),
                offset_time(1007, t(10, 0, 0, 102)),
                offset_time(1008, t(10, 0, 0, 102)),
            ],
            start: 0,
            resume: 1000,
            end: 1009,
            job_size: Duration::from_millis(100),
            end_time: t(10, 0, 0, 600),
            min_scan_time: Utc.with_ymd_and_hms(2025, 2, 20, 10, 0, 0).unwrap()
                + chrono::Duration::milliseconds(600),
            expected: vec![
                offset_time(1000, t(10, 0, 0, 100)),
                offset_time(1001, t(10, 0, 0, 101)),
                offset_time(1009, t(10, 0, 0, 600)),
            ],
        },
        Case {
            name: "resumption offset is before min scan time",
            offsets: vec![
                offset_time(1001, t(10, 0, 0, 100)),
                offset_time(1002, t(10, 0, 0, 200)),
                offset_time(1003, t(10, 0, 0, 300)),
                offset_time(1004, t(10, 0, 0, 400)),
            ],
            start: 0,
            resume: 1001,
            end: 1004,
            job_size: Duration::from_millis(100),
            end_time: t(10, 0, 0, 600),
            min_scan_time: t(10, 0, 0, 150),
            expected: vec![
                offset_time(1002, t(10, 0, 0, 200)),
                offset_time(1003, t(10, 0, 0, 300)),
                offset_time(1004, t(10, 0, 0, 600)),
            ],
        },
        Case {
            name: "min scan time later than any data",
            offsets: vec![
                offset_time(1001, t(10, 0, 0, 100)),
                offset_time(1002, t(10, 0, 0, 200)),
                offset_time(1003, t(10, 0, 0, 300)),
                offset_time(1004, t(10, 0, 0, 400)),
            ],
            start: 0,
            resume: 1001,
            end: 1004,
            job_size: Duration::from_millis(100),
            end_time: t(10, 0, 0, 600),
            min_scan_time: t(10, 0, 0, 900),
            expected: vec![],
        },
        Case {
            name: "resume < start and start == end",
            offsets: vec![],
            start: 1004,
            resume: 1000,
            end: 1004,
            job_size: Duration::from_secs(60),
            end_time: t(10, 3, 40, 0),
            min_scan_time: t(10, 0, 0, 0),
            expected: vec![offset_time(1004, t(10, 3, 40, 0))],
        },
        Case {
            name: "resume < start < end",
            offsets: vec![offset_time(1003, t(10, 3, 0, 0))],
            start: 1003,
            resume: 1000,
            end: 1004,
            job_size: Duration::from_secs(60),
            end_time: t(10, 3, 40, 0),
            min_scan_time: t(10, 0, 0, 0),
            expected: vec![
                offset_time(1003, t(10, 3, 0, 0)),
                offset_time(1004, t(10, 3, 40, 0)),
            ],
        },
        Case {
            name: "resume == start == end",
            offsets: vec![],
            start: 1003,
            resume: 1003,
            end: 1003,
            job_size: Duration::from_secs(60),
            end_time: t(10, 3, 40, 0),
            min_scan_time: t(10, 0, 0, 0),
            expected: vec![offset_time(1003, t(10, 3, 40, 0))],
        },
        Case {
            name: "hour-based ranges when resume < start",
            offsets: vec![
                offset_time(2000, t(11, 0, 0, 0)),
                offset_time(3000, t(12, 0, 0, 0)),
            ],
            start: 2000,
            resume: 100,
            end: 10001,
            job_size: Duration::from_secs(3600),
            end_time: t(15, 0, 0, 0),
            min_scan_time: Utc.with_ymd_and_hms(2025, 1, 20, 10, 0, 0).unwrap(),
            expected: vec![
                offset_time(2000, t(11, 0, 0, 0)),
                offset_time(3000, t(12, 0, 0, 0)),
                offset_time(10001, t(15, 0, 0, 0)),
            ],
        },
    ];

    for case in cases {
        let finder = Arc::new(MockOffsetFinder::new(case.offsets, case.end));
        let max_scan_age = (case.end_time - case.min_scan_time)
            .to_std()
            .unwrap_or(Duration::ZERO);
        let scanner = new_offset_scanner(
            vec![finder],
            "topic".to_string(),
            case.end_time,
            case.job_size,
            max_scan_age,
            mimir_common::native_histogram::SingleHistogram::new(
                mimir_common::native_histogram::HistogramOpts::new("test_probe_delta", "test"),
            )
            .unwrap(),
        );
        let po = PartitionOffsets {
            partition: 0,
            start: case.start,
            resume: case.resume,
            end: case.end,
        };
        let ctx = ServiceContext::background();
        let got =
            mimir_common::block_on_for_tests(scanner.probe_single_cluster_offsets(&ctx, 0, &po))
                .unwrap();
        assert_eq!(got, case.expected, "{}", case.name);
    }
}

// Upstream: pkg/blockbuilder/scheduler/offset_scanner_test.go::TestProbeInitialPartitionOffsets
#[test]
fn test_probe_initial_partition_offsets() {
    let end_time = utc(2025, 3, 1, 13, 0, 0, 0);
    let at = |h, m| utc(2025, 3, 1, h, m, 0, 0);
    let new_scanner = |stores: Vec<Arc<dyn OffsetStore>>| {
        new_offset_scanner(
            stores,
            "topic".to_string(),
            end_time,
            Duration::from_secs(3600),
            Duration::from_secs(13 * 3600),
            mimir_common::native_histogram::SingleHistogram::new(
                mimir_common::native_histogram::HistogramOpts::new("test_probe_delta", "test"),
            )
            .unwrap(),
        )
    };
    let cluster_offsets = vec![
        Some(partition_offsets(0, 0, 100, 250)),
        Some(partition_offsets(0, 0, 1000, 1150)),
        Some(partition_offsets(0, 0, 5000, 5150)),
    ];
    let probed = |record_offset, end_offset| {
        vec![
            offset_time(record_offset, at(10, 7)),
            offset_time(end_offset, end_time),
        ]
    };

    let stores: Vec<Arc<dyn OffsetStore>> = vec![
        Arc::new(MockOffsetFinder::new(
            vec![offset_time(100, at(10, 7))],
            250,
        )),
        Arc::new(MockOffsetFinder::new(
            vec![offset_time(1000, at(10, 7))],
            1150,
        )),
        Arc::new(MockOffsetFinder::new(
            vec![offset_time(5000, at(10, 7))],
            5150,
        )),
    ];
    let ctx = ServiceContext::background();
    let per_cluster = mimir_common::block_on_for_tests(
        new_scanner(stores).probe_initial_partition_offsets(&ctx, &cluster_offsets),
    )
    .unwrap();
    assert_eq!(
        per_cluster,
        vec![probed(100, 250), probed(1000, 1150), probed(5000, 5150)]
    );

    let stores: Vec<Arc<dyn OffsetStore>> = vec![
        Arc::new(MockOffsetFinder::new(
            vec![offset_time(100, at(10, 7))],
            250,
        )),
        Arc::new(MockOffsetFinder::new(vec![], 0)),
        Arc::new(MockOffsetFinder::new(
            vec![offset_time(5000, at(10, 7))],
            5150,
        )),
    ];
    let cluster_offsets = vec![
        Some(partition_offsets(0, 0, 100, 250)),
        None,
        Some(partition_offsets(0, 0, 5000, 5150)),
    ];
    let per_cluster = mimir_common::block_on_for_tests(
        new_scanner(stores).probe_initial_partition_offsets(&ctx, &cluster_offsets),
    )
    .unwrap();
    assert_eq!(
        per_cluster,
        vec![probed(100, 250), vec![], probed(5000, 5150)]
    );

    let stores: Vec<Arc<dyn OffsetStore>> = vec![
        Arc::new(MockOffsetFinder::with_error("boom")),
        Arc::new(MockOffsetFinder::new(vec![], 0)),
        Arc::new(MockOffsetFinder::new(vec![], 0)),
    ];
    let err = mimir_common::block_on_for_tests(
        new_scanner(stores).probe_initial_partition_offsets(&ctx, &cluster_offsets),
    )
    .unwrap_err();
    assert!(err.contains("boom"));
}

// Upstream: pkg/blockbuilder/scheduler/offset_scanner_test.go::TestProbeInitialPartitionOffsets_ClustersEndOnDifferentTimes
#[test]
fn test_probe_initial_partition_offsets_clusters_end_on_different_times() {
    let end_time = utc(2025, 3, 1, 13, 0, 0, 0);
    let old_record = end_time - chrono::Duration::minutes(90);
    let late_record = end_time + chrono::Duration::minutes(20);

    let broker0 = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));
    let broker1 = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));

    let client0 = kafka_client(broker0.broker_addr());
    let client1 = kafka_client(broker1.broker_addr());
    mimir_common::block_on_for_tests(async {
        produce_async(&client0, "ingest", 0, old_record.timestamp_millis(), b"v").await;
        produce_async(&client1, "ingest", 0, old_record.timestamp_millis(), b"v").await;
        produce_async(&client1, "ingest", 0, late_record.timestamp_millis(), b"v").await;
    });
    let finder0 = Arc::new(OffsetFinder::new(client0));
    let finder1 = Arc::new(OffsetFinder::new(client1));
    let scanner = new_offset_scanner(
        vec![finder0, finder1],
        "ingest".to_string(),
        end_time,
        Duration::from_secs(3600),
        Duration::from_secs(2 * 3600),
        mimir_common::native_histogram::SingleHistogram::new(
            mimir_common::native_histogram::HistogramOpts::new("test_probe_delta", "test"),
        )
        .unwrap(),
    );
    let cluster_offsets = vec![
        Some(partition_offsets(0, 0, 0, 1)),
        Some(partition_offsets(0, 0, 0, 2)),
    ];
    let ctx = ServiceContext::background();
    let per_cluster = mimir_common::block_on_for_tests(
        scanner.probe_initial_partition_offsets(&ctx, &cluster_offsets),
    )
    .unwrap();

    let last = |cluster_id: usize| per_cluster[cluster_id].last().unwrap();
    assert_eq!(
        last(0).time.timestamp_millis(),
        end_time.timestamp_millis(),
        "cluster 0 should fall back to the end offset stamped at endTime"
    );
    assert_eq!(
        last(1).time.timestamp_millis(),
        late_record.timestamp_millis(),
        "cluster 1 should end on its record past endTime"
    );
    assert_ne!(last(0).time, last(1).time);
}

// Upstream: pkg/blockbuilder/scheduler/offset_scanner_test.go::TestScanProbeTimes
#[test]
fn test_scan_probe_times() {
    let job_size = Duration::from_secs(60);
    let cases = vec![
        (
            "aligned to minScan time",
            utc(2025, 3, 1, 10, 2, 50, 0),
            utc(2025, 3, 1, 10, 1, 50, 0),
            vec![
                utc(2025, 3, 1, 10, 2, 50, 0),
                utc(2025, 3, 1, 10, 2, 35, 0),
                utc(2025, 3, 1, 10, 2, 20, 0),
                utc(2025, 3, 1, 10, 2, 5, 0),
            ],
        ),
        (
            "unaligned to both",
            utc(2025, 3, 1, 10, 2, 50, 0),
            utc(2025, 3, 1, 10, 1, 45, 0),
            vec![
                utc(2025, 3, 1, 10, 2, 50, 0),
                utc(2025, 3, 1, 10, 2, 35, 0),
                utc(2025, 3, 1, 10, 2, 20, 0),
                utc(2025, 3, 1, 10, 2, 5, 0),
                utc(2025, 3, 1, 10, 1, 50, 0),
            ],
        ),
        (
            "single step",
            utc(2025, 3, 1, 10, 2, 50, 0),
            utc(2025, 3, 1, 10, 2, 40, 0),
            vec![utc(2025, 3, 1, 10, 2, 50, 0)],
        ),
        (
            "empty scan window",
            utc(2025, 3, 1, 10, 2, 50, 0),
            utc(2025, 3, 1, 10, 2, 50, 0),
            vec![],
        ),
    ];
    for (name, end_time, min_scan_time, expected) in cases {
        assert_eq!(
            scan_probe_times(end_time, job_size, min_scan_time),
            expected,
            "{name}"
        );
    }
}

// Upstream: pkg/blockbuilder/scheduler/offset_scanner_test.go::TestOffsetFinder_offsetAfterTime
#[test]
fn test_offset_finder_offset_after_time() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));
    let client = kafka_client(broker.broker_addr());
    mimir_common::block_on_for_tests(produce_async(&client, "ingest", 0, 1_700_000_000_000, b"v"));
    let finder = OffsetFinder::new(client);
    let ctx = ServiceContext::background();

    let before = utc(2000, 1, 1, 0, 0, 0, 0);
    let (offset, _, is_end) =
        mimir_common::block_on_for_tests(finder.offset_after_time(&ctx, "ingest", 0, before))
            .unwrap();
    assert_eq!(offset, 0);
    assert!(
        !is_end,
        "a real record at or after the time is not the end offset"
    );

    let after = utc(2100, 1, 1, 0, 0, 0, 0);
    let (offset, _, is_end) =
        mimir_common::block_on_for_tests(finder.offset_after_time(&ctx, "ingest", 0, after))
            .unwrap();
    assert_eq!(offset, 1, "should fall back to the end offset");
    assert!(
        is_end,
        "no record after the time must be reported as the end offset"
    );
}

// Upstream: pkg/blockbuilder/scheduler/offset_scanner_test.go::TestOffsetFinder_offsetAfterTime_negativeTimestamp
#[test]
fn test_offset_finder_offset_after_time_negative_timestamp() {
    let finder = OffsetFinder::new(Arc::new(
        mimir_storage::ingest::KafkaClient::new(
            vec!["127.0.0.1:1".to_string()],
            "unused",
            "",
            Duration::from_millis(1),
            Duration::from_millis(1),
        )
        .unwrap(),
    ));
    let ctx = ServiceContext::background();
    let probe_time = utc(2025, 3, 1, 10, 0, 0, 0);
    let mut offsets = HashMap::new();
    let mut by_partition = HashMap::new();
    by_partition.insert(0, (42, -1));
    offsets.insert("ingest".to_string(), by_partition);
    finder.set_offsets_for_test(probe_time, offsets);

    let (offset, _, is_end) =
        mimir_common::block_on_for_tests(finder.offset_after_time(&ctx, "ingest", 0, probe_time))
            .unwrap();
    assert_eq!(offset, 42);
    assert!(is_end, "a -1 timestamp must be reported as the end offset");

    let bad_finder = OffsetFinder::new(Arc::new(
        mimir_storage::ingest::KafkaClient::new(
            vec!["127.0.0.1:1".to_string()],
            "unused",
            "",
            Duration::from_millis(1),
            Duration::from_millis(1),
        )
        .unwrap(),
    ));
    let mut offsets = HashMap::new();
    let mut by_partition = HashMap::new();
    by_partition.insert(0, (42, -2));
    offsets.insert("ingest".to_string(), by_partition);
    bad_finder.set_offsets_for_test(probe_time, offsets);

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        mimir_common::block_on_for_tests(
            bad_finder.offset_after_time(&ctx, "ingest", 0, probe_time),
        )
    }));
    assert!(result.is_err(), "a timestamp below -1 must panic");
}

#[test]
fn test_offset_finder_cache_miss_fills_every_partition() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    let client = kafka_client(broker.broker_addr());
    mimir_common::block_on_for_tests(async {
        produce_async(&client, "ingest", 0, 1_700_000_000_000, b"v").await;
        produce_async(&client, "ingest", 1, 1_700_000_005_000, b"v").await;
    });
    let finder = OffsetFinder::new(client);
    assert!(finder.offsets.lock().is_empty());
    let ctx = ServiceContext::background();
    let probe_time = utc(2000, 1, 1, 0, 0, 0, 0);

    let (offset, time, is_end) = mimir_common::block_on_for_tests(finder.offset_after_time(
        &ctx,
        "ingest",
        0,
        probe_time,
    ))
    .unwrap();
    assert_eq!((offset, time.timestamp_millis(), is_end), (0, 1_700_000_000_000, false));
    {
        let cache = finder.offsets.lock();
        let cached = cache
            .get(&probe_time.timestamp_millis())
            .and_then(|by_topic| by_topic.get("ingest"))
            .expect("the miss must populate the cache for the topic");
        let mut partitions: Vec<i32> = cached.keys().copied().collect();
        partitions.sort_unstable();
        assert_eq!(partitions, vec![0, 1]);
    }

    drop(broker);
    let (offset, time, is_end) = mimir_common::block_on_for_tests(finder.offset_after_time(
        &ctx,
        "ingest",
        1,
        probe_time,
    ))
    .unwrap();
    assert_eq!((offset, time.timestamp_millis(), is_end), (0, 1_700_000_005_000, false));
}

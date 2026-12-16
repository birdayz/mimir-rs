//! The raw `SeriesResponse` frame stream must be byte-identical to `prost`-encoding the struct stream.

mod common;

use common::*;
use mimir_proto::storepb::SeriesRequest;
use mimir_tsdb::labels::Labels;
use prost::Message as _;

fn spec(labels: Labels, samples: Vec<mimir_tsdb::compact::DecodedSample>) -> SeriesSpec {
    SeriesSpec { labels, samples }
}

fn fixture(dirs: &[tempfile::TempDir]) -> Vec<StagedBlock> {
    let mut first = Vec::new();
    let mut second = Vec::new();
    for i in 0..40usize {
        let labels = Labels::from_pairs([
            ("__name__", "metric"),
            ("job", "jöb-日本"),
            ("i", format!("{i:03}").as_str()),
            ("empty_neighbour", "x"),
        ]);
        let samples = match i % 3 {
            0 => float_samples(0..400, 10, i as f64),
            1 => histogram_samples(0..400, 20),
            _ => float_histogram_samples(0..400, 20),
        };
        first.push(spec(labels.clone(), samples.clone()));
        if i % 2 == 0 {
            second.push(spec(labels, float_samples(400..800, 10, 1.0)));
        }
    }
    vec![
        stage_block(dirs[0].path(), 0, 400, first, 7, 0),
        stage_block(dirs[1].path(), 400, 800, second, 7, 0),
    ]
}

fn run_both(store: &mimir_storegateway::bucket::BucketStore, req: &SeriesRequest) {
    // Warm index caches so both runs report identical index byte stats.
    store.series(req).unwrap();
    let structs = store.series(req).unwrap();
    let mut raw: Vec<bytes::Bytes> = Vec::new();
    store
        .series_with_raw_sink_cancelable(
            req,
            &mut |frame| {
                raw.push(frame);
                Ok(())
            },
            &|| false,
        )
        .unwrap();
    assert_eq!(structs.len(), raw.len(), "frame count for {req:?}");
    assert!(structs.len() >= 3);
    for (i, (s, r)) in structs.iter().zip(&raw).enumerate() {
        assert_eq!(s.encode_to_vec(), r.to_vec(), "frame {i} for {req:?}");
        assert_eq!(&mimir_proto::storepb::SeriesResponse::decode(&r[..]).unwrap(), s);
    }
}

#[test]
fn raw_series_frames_match_prost_encoding() {
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let staged = fixture(&dirs);
    let refs: Vec<&StagedBlock> = staged.iter().collect();
    let store = store_from_staged(TENANT, &refs);
    for skip_chunks in [true, false] {
        for batch in [0u64, 1, 3, 7, 1000] {
            let mut req = series_request("metric", 0, 800, skip_chunks, batch);
            run_both(&store, &req);
            req.limit = 5;
            run_both(&store, &req);
        }
    }
}

#[test]
fn cancellation_mid_batch_aborts_before_encoding_label_batch() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let staged = fixture(&dirs);
    let refs: Vec<&StagedBlock> = staged.iter().collect();
    let store = store_from_staged(TENANT, &refs);
    let req = series_request("metric", 0, 800, false, 1000);

    for raw in [false, true] {
        let sent = AtomicUsize::new(0);
        let sent_ref = &sent;
        let canceled = || sent_ref.load(Ordering::SeqCst) >= 2;
        let result = if raw {
            store.series_with_raw_sink_cancelable(
                &req,
                &mut |_| {
                    sent_ref.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
                &canceled,
            )
        } else {
            store.series_with_sink_cancelable(
                &req,
                &mut |_| {
                    sent_ref.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
                &canceled,
            )
        };
        let err = result.expect_err("canceled after hints+stats must abort");
        assert!(err.contains("context canceled"), "raw={raw}: {err}");
        assert_eq!(sent.load(Ordering::SeqCst), 2, "raw={raw}: label batch must not be sent");
    }
}

#[test]
fn raw_series_frames_for_empty_result_match_prost_encoding() {
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let staged = fixture(&dirs);
    let refs: Vec<&StagedBlock> = staged.iter().collect();
    let store = store_from_staged(TENANT, &refs);
    let req = series_request("does_not_exist", 0, 800, false, 0);
    let structs = store.series(&req).unwrap();
    let mut raw = Vec::new();
    store
        .series_with_raw_sink_cancelable(
            &req,
            &mut |frame| {
                raw.push(frame);
                Ok(())
            },
            &|| false,
        )
        .unwrap();
    assert_eq!(structs.len(), raw.len());
    for (s, r) in structs.iter().zip(&raw) {
        assert_eq!(s.encode_to_vec(), r.to_vec());
    }
}

use mimir_streamingpromql::types::annotations::HistogramOperation;
use mimir_streamingpromql::types::histogram::interpolate_histograms;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramErrorKind, HistogramSpan};

fn exp_hist(buckets: &[f64], count: f64, sum: f64, hint: CounterResetHint) -> FloatHistogram {
    FloatHistogram {
        schema: 0,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: buckets.len() as u32,
        }],
        positive_buckets: buckets.to_vec(),
        count,
        sum,
        counter_reset_hint: hint,
        ..FloatHistogram::default()
    }
}

fn custom_hist(
    bounds: &[f64],
    buckets: &[f64],
    count: f64,
    sum: f64,
    hint: CounterResetHint,
) -> FloatHistogram {
    FloatHistogram {
        schema: -53,
        custom_values: bounds.to_vec(),
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: buckets.len() as u32,
        }],
        positive_buckets: buckets.to_vec(),
        count,
        sum,
        counter_reset_hint: hint,
        ..FloatHistogram::default()
    }
}

#[allow(clippy::too_many_arguments)]
fn check(
    h1: &FloatHistogram,
    h2: &FloatHistogram,
    t1: i64,
    t2: i64,
    t: i64,
    is_counter: bool,
    expected: Option<(f64, f64, Vec<f64>)>,
    expected_err: Option<HistogramErrorKind>,
) {
    let mut ops = Vec::new();
    let result = interpolate_histograms(h1, t1, h2, t2, t, is_counter, |op| ops.push(op));
    match expected_err {
        Some(kind) => {
            let err = result.unwrap_err();
            assert_eq!(kind, err.kind);
            assert!(ops.is_empty());
        }
        None => {
            let got = result.unwrap();
            let (count, sum, buckets) = expected.unwrap();
            assert_eq!(count, got.count);
            assert_eq!(sum, got.sum);
            assert_eq!(buckets, got.positive_buckets);
            assert!(ops.is_empty());
        }
    }
}

// Upstream: pkg/streamingpromql/types/histogram_interpolation_test.go::TestInterpolateHistograms
#[test]
fn test_interpolate_histograms() {
    let h1 = exp_hist(
        &[4.0, 6.0],
        10.0,
        100.0,
        CounterResetHint::UnknownCounterReset,
    );
    let h2 = exp_hist(
        &[8.0, 12.0],
        20.0,
        200.0,
        CounterResetHint::UnknownCounterReset,
    );
    check(
        &h1,
        &h2,
        0,
        10,
        0,
        false,
        Some((10.0, 100.0, vec![4.0, 6.0])),
        None,
    );
    check(
        &h1,
        &h2,
        0,
        10,
        10,
        false,
        Some((20.0, 200.0, vec![8.0, 12.0])),
        None,
    );
    check(
        &h1,
        &h2,
        0,
        10,
        5,
        false,
        Some((15.0, 150.0, vec![6.0, 9.0])),
        None,
    );

    let gauge1 = exp_hist(&[12.0, 8.0], 20.0, 200.0, CounterResetHint::GaugeType);
    let gauge2 = exp_hist(&[6.0, 4.0], 10.0, 100.0, CounterResetHint::GaugeType);
    check(
        &gauge1,
        &gauge2,
        0,
        10,
        5,
        false,
        Some((15.0, 150.0, vec![9.0, 6.0])),
        None,
    );

    let reset = exp_hist(&[8.0, 12.0], 20.0, 200.0, CounterResetHint::CounterReset);
    check(
        &h1,
        &reset,
        0,
        10,
        5,
        true,
        Some((10.0, 100.0, vec![4.0, 6.0])),
        None,
    );

    let custom = custom_hist(
        &[1.0],
        &[20.0],
        20.0,
        200.0,
        CounterResetHint::UnknownCounterReset,
    );
    check(
        &h1,
        &custom,
        0,
        10,
        5,
        false,
        None,
        Some(HistogramErrorKind::IncompatibleSchema),
    );
}

// Upstream: pkg/streamingpromql/types/histogram_interpolation_test.go::TestInterpolateHistograms_EmitsInfoOnCustomBucketReconciliation
#[test]
fn test_interpolate_histograms_emits_info_on_custom_bucket_reconciliation() {
    let h1 = custom_hist(
        &[1.0, 2.0],
        &[1.0, 1.0],
        2.0,
        3.0,
        CounterResetHint::GaugeType,
    );
    let h2 = custom_hist(
        &[1.0, 2.0, 3.0],
        &[2.0, 2.0, 2.0],
        6.0,
        12.0,
        CounterResetHint::GaugeType,
    );
    let mut ops = Vec::new();
    let _result = interpolate_histograms(&h1, 0, &h2, 10, 5, false, |op| ops.push(op)).unwrap();
    assert!(ops.contains(&HistogramOperation::Subtraction));
}

use mimir_distributor::otel::{
    influx_handler, timeseries_to_influx_request, InfluxHandlerConfig, OtlpPushRequest,
    PB_CONTENT_TYPE,
};
use mimir_proto::cortexpb::{self, metric_metadata};
use mimir_proto::timeseries::PreallocTimeseries;

const DEFAULT_LINE: &str = "measurement,t1=v1 f1=2 1465839830100400200";

fn expected_series() -> Vec<PreallocTimeseries> {
    vec![PreallocTimeseries::from_timeseries({
        let mut ts = mimir_proto::timeseries::PoolTimeSeries::new();
        ts.labels = vec![
            mimir_proto::compat::LabelAdapter::new("__name__", "measurement_f1"),
            mimir_proto::compat::LabelAdapter::new("__proxy_source__", "influx"),
            mimir_proto::compat::LabelAdapter::new("t1", "v1"),
        ];
        ts.samples.push(cortexpb::Sample {
            value: 2.0,
            timestamp_ms: 1_465_839_830_100,
        });
        ts
    })]
}

fn run_case(
    url: &str,
    body: &str,
    max: usize,
    push: impl Fn(&mut OtlpPushRequest) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
        + Send
        + Sync
        + 'static,
) -> u16 {
    let handler = influx_handler(
        InfluxHandlerConfig {
            max_recv_msg_size: max,
            tenant_id: "test".to_string(),
            ..InfluxHandlerConfig::default()
        },
        push,
    );
    let req = http::Request::builder()
        .method("POST")
        .uri(url)
        .header("X-Scope-OrgID", "test")
        .body(body.as_bytes().to_vec())
        .unwrap();
    handler(req).status().as_u16()
}

// Upstream: pkg/distributor/influx_test.go::TestInfluxHandleSeriesPush
#[test]
fn test_influx_handle_series_push() {
    let expected = expected_series();
    let expected_clone = expected.clone();
    assert_eq!(
        run_case("/write", DEFAULT_LINE, 1 << 20, move |req| {
            let write = req.write_request();
            assert_eq!(write.timeseries.len(), 1);
            let actual = &write.timeseries[0];
            let expected = expected_clone[0].timeseries.as_ref().unwrap().to_proto();
            assert_eq!(actual, &expected);
            assert_eq!(req.uncompressed_body_size, DEFAULT_LINE.len());
            Ok(())
        }),
        204
    );
    assert_eq!(
        run_case("/write?precision=ns", DEFAULT_LINE, 1 << 20, move |req| {
            assert_eq!(req.uncompressed_body_size, DEFAULT_LINE.len());
            Ok(())
        }),
        204
    );
    assert_eq!(
        run_case(
            "/write",
            "measurement,t1=v1 f1= 1465839830100400200",
            1 << 20,
            |req| {
                assert!(req.write_request().timeseries.is_empty());
                assert_eq!(req.uncompressed_body_size, 0);
                Ok(())
            },
        ),
        400
    );
    assert_eq!(
        run_case("/write?precision=?", DEFAULT_LINE, 1 << 20, |req| {
            assert!(req.write_request().timeseries.is_empty());
            assert_eq!(req.uncompressed_body_size, 0);
            Ok(())
        },),
        400
    );
    assert_eq!(
        run_case("/write", DEFAULT_LINE, 1 << 20, |_req| {
            Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "deadline exceeded",
            )))
        }),
        503
    );
    assert_eq!(
        run_case("/write", DEFAULT_LINE, 1 << 20, |_req| {
            Err(Box::new(tonic::Status::unavailable("unavailable")))
        }),
        503
    );
    assert_eq!(
        run_case("/write", DEFAULT_LINE, 1 << 20, |_req| {
            Err(Box::new(mimir_distributor::otel::OtlpHttpError::new(
                429,
                8,
                "rate limited",
            )))
        }),
        429
    );
    assert_eq!(
        run_case("/write", "measurement,t1=v1 f1=2 0123456789", 10, |req| {
            assert_eq!(req.uncompressed_body_size, 0);
            Ok(())
        },),
        400
    );

    let line = timeseries_to_influx_request(&[cortexpb::TimeSeries {
        labels: vec![
            cortexpb::LabelPair::from_strs("__name__", "measurement_f1"),
            cortexpb::LabelPair::from_strs("__proxy_source__", "influx"),
            cortexpb::LabelPair::from_strs("t1", "v1"),
        ],
        samples: vec![cortexpb::Sample {
            value: 2.0,
            timestamp_ms: 1_465_839_830_100,
        }],
        exemplars: vec![],
        histograms: vec![],
        created_timestamp: 0,
    }]);
    assert_eq!(
        line,
        "measurement_f1,t1=v1 value=2.000000 1465839830100000000\n"
    );
    let _ = metric_metadata::MetricType::Unknown;
    let _ = PB_CONTENT_TYPE;
}

//! Ported from github.com/grafana/mimir/pkg/distributor/influxpush/parser_test.go.

use std::io::{self, Read};

use mimir_distributor::influxpush::{batch_read_closer, parse_influx_line_request, InfluxError};
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::Sample;
use mimir_proto::timeseries::PreallocTimeseries;

const MAX_SIZE: usize = 100 << 10;

fn series(labels: &[(&str, &str)], value: f64, timestamp_ms: i64) -> PreallocTimeseries {
    let mut ts = mimir_proto::timeseries::PoolTimeSeries::new();
    ts.labels = labels
        .iter()
        .map(|(name, value)| LabelAdapter::new(*name, *value))
        .collect();
    ts.samples = vec![Sample {
        value,
        timestamp_ms,
    }];
    PreallocTimeseries::from_timeseries(ts)
}

fn parse(url: &str, body: &str) -> (Vec<PreallocTimeseries>, usize, Result<(), InfluxError>) {
    let request = http::Request::builder()
        .method("POST")
        .uri(url)
        .body(std::io::Cursor::new(body.as_bytes().to_vec()))
        .expect("valid request");
    parse_influx_line_request(request, MAX_SIZE)
}

// Upstream: pkg/distributor/influxpush/parser_test.go::TestParseInfluxLineReader
#[test]
#[allow(clippy::approx_constant)]
fn test_parse_influx_line_reader() {
    let cases: Vec<(&str, &str, Vec<PreallocTimeseries>)> = vec![
        (
            "parse simple line single value called value",
            "measurement,t1=v1 value=1.5 1465839830100400200",
            vec![series(
                &[
                    ("__name__", "measurement"),
                    ("__proxy_source__", "influx"),
                    ("t1", "v1"),
                ],
                1.5,
                1465839830100,
            )],
        ),
        (
            "parse simple line single value",
            "measurement,t1=v1 f1=2 1465839830100400200",
            vec![series(
                &[
                    ("__name__", "measurement_f1"),
                    ("__proxy_source__", "influx"),
                    ("t1", "v1"),
                ],
                2.0,
                1465839830100,
            )],
        ),
        (
            "parse simple line single float value",
            "measurement,t1=v1 f1=3.14159 1465839830100400200",
            vec![series(
                &[
                    ("__name__", "measurement_f1"),
                    ("__proxy_source__", "influx"),
                    ("t1", "v1"),
                ],
                3.14159,
                1465839830100,
            )],
        ),
        (
            "parse simple line multiple int/float values",
            "measurement,t1=v1 f1=2,f2=3i,f3=3.14159 1465839830100400200",
            vec![
                series(
                    &[
                        ("__name__", "measurement_f1"),
                        ("__proxy_source__", "influx"),
                        ("t1", "v1"),
                    ],
                    2.0,
                    1465839830100,
                ),
                series(
                    &[
                        ("__name__", "measurement_f2"),
                        ("__proxy_source__", "influx"),
                        ("t1", "v1"),
                    ],
                    3.0,
                    1465839830100,
                ),
                series(
                    &[
                        ("__name__", "measurement_f3"),
                        ("__proxy_source__", "influx"),
                        ("t1", "v1"),
                    ],
                    3.14159,
                    1465839830100,
                ),
            ],
        ),
        (
            "parse simple line ignoring string value",
            "measurement,t1=v1 f1=2,f2=\"val2\" 1465839830100400200",
            vec![series(
                &[
                    ("__name__", "measurement_f1"),
                    ("__proxy_source__", "influx"),
                    ("t1", "v1"),
                ],
                2.0,
                1465839830100,
            )],
        ),
        (
            "parse multiple tags",
            "measurement,t1=v1,t2=v2,t3=v3 f1=36 1465839830100400200",
            vec![series(
                &[
                    ("__name__", "measurement_f1"),
                    ("__proxy_source__", "influx"),
                    ("t1", "v1"),
                    ("t2", "v2"),
                    ("t3", "v3"),
                ],
                36.0,
                1465839830100,
            )],
        ),
        (
            "parse multiple fields",
            "measurement,t1=v1 f1=3.0,f2=365,f3=0 1465839830100400200",
            vec![
                series(
                    &[
                        ("__name__", "measurement_f1"),
                        ("__proxy_source__", "influx"),
                        ("t1", "v1"),
                    ],
                    3.0,
                    1465839830100,
                ),
                series(
                    &[
                        ("__name__", "measurement_f2"),
                        ("__proxy_source__", "influx"),
                        ("t1", "v1"),
                    ],
                    365.0,
                    1465839830100,
                ),
                series(
                    &[
                        ("__name__", "measurement_f3"),
                        ("__proxy_source__", "influx"),
                        ("t1", "v1"),
                    ],
                    0.0,
                    1465839830100,
                ),
            ],
        ),
        (
            "parse invalid char conversion",
            "*measurement,#t1?=v1 f#1=0 1465839830100400200",
            vec![series(
                &[
                    ("__name__", "_measurement_f_1"),
                    ("__proxy_source__", "influx"),
                    ("_t1_", "v1"),
                ],
                0.0,
                1465839830100,
            )],
        ),
        (
            "parse invalid char conversion number prefix",
            "0measurement,1t1=v1 f1=0 1465839830100400200",
            vec![series(
                &[
                    ("_1t1", "v1"),
                    ("__name__", "_0measurement_f1"),
                    ("__proxy_source__", "influx"),
                ],
                0.0,
                1465839830100,
            )],
        ),
    ];

    for (name, data, mut expected) in cases {
        let (mut actual, bytes, err) = parse("/", data);
        assert!(err.is_ok(), "{name}: {err:?}");
        assert_eq!(bytes, data.len(), "{name}");
        let sort = |values: &mut Vec<PreallocTimeseries>| {
            values.sort_by(|a, b| {
                let a = a.timeseries.as_ref().map(|t| t.to_proto());
                let b = b.timeseries.as_ref().map(|t| t.to_proto());
                format!("{a:?}").cmp(&format!("{b:?}"))
            });
        };
        sort(&mut actual);
        sort(&mut expected);
        assert_eq!(actual.len(), expected.len(), "{name}");
        for (actual, expected) in actual.iter().zip(expected.iter()) {
            assert_eq!(
                actual.timeseries.as_ref().map(|t| t.to_proto()),
                expected.timeseries.as_ref().map(|t| t.to_proto()),
                "{name}"
            );
        }
    }
}

// Upstream: pkg/distributor/influxpush/parser_test.go::TestParseInfluxInvalidInput
#[test]
fn test_parse_influx_invalid_input() {
    let cases = [
        (
            "parse invalid precision",
            "/write?precision=ss",
            "measurement,t1=v1 f1=2 1465839830100400200",
        ),
        (
            "parse invalid field input",
            "/write",
            "measurement,t1=v1 f1= 1465839830100400200",
        ),
        (
            "parse invalid tags",
            "/write",
            "measurement,t1=v1,t2 f1=2 1465839830100400200",
        ),
        (
            "parse field value invalid quotes",
            "/write",
            "measurement,t1=v1 f1=v1 1465839830100400200",
        ),
        (
            "parse missing field",
            "/write",
            "measurement,t1=v1 1465839830100400200",
        ),
        (
            "parse missing tag name",
            "/write",
            "measurement,=v1 1465839830100400200",
        ),
        (
            "parse missing tag value",
            "/write",
            "measurement,t1= 1465839830100400200",
        ),
    ];

    for (name, url, data) in cases {
        let (_, _, err) = parse(url, data);
        assert!(err.is_err(), "{name}: expected error");
    }
}

// Upstream: pkg/distributor/influxpush/parser_test.go::TestParseInfluxBatchReadCloser
#[test]
fn test_parse_influx_batch_read_closer() {
    let body = b"m,t1=v1 f1=2 1465839830100400200";
    let err = match batch_read_closer(io::Cursor::new(body), "gzip", MAX_SIZE as i64) {
        Ok(_) => panic!("gzip over a non-gzip body must fail"),
        Err(err) => err,
    };
    assert!(matches!(err, InfluxError::Gzip(_)), "{err:?}");

    let mut reader = batch_read_closer(io::Cursor::new(b"hello world"), "", 5).expect("reader");
    let mut data = Vec::new();
    reader.read_to_end(&mut data).expect("read");
    let err = reader.close().expect_err("limit exceeded on close");
    assert!(err.is_read_limit_exceeded(), "{err:?}");
}

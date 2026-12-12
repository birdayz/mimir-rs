//! Ported from github.com/grafana/mimir/pkg/alertmanager/merger/v2_alerts_test.go

use super::test_util::*;
use super::*;

// Upstream: pkg/alertmanager/merger/v2_alerts_test.go::TestV2Alerts
#[test]
fn test_v2_alerts() {
    // This test checks that the parsing round-trip works as expected; the
    // merging logic is tested in TestMergeV2Alerts. Data captured from an
    // actual Alertmanager.
    let input = vec![
        br#"[{"annotations":{},"endsAt":"2021-04-21T10:47:32.161+02:00","fingerprint":"c4b6b79a607b6ba0","receivers":[{"name":"dummy"}],"startsAt":"2021-04-21T09:47:32.161+02:00","status":{"inhibitedBy":[],"mutedBy":null,"silencedBy":[],"state":"unprocessed"},"updatedAt":"2021-04-21T07:47:32.163Z","labels":{"group":"group_1","name":"alert_1"}},{"annotations":{},"endsAt":"2021-04-21T10:47:32.163+02:00","fingerprint":"c4b8b79a607bee77","receivers":[{"name":"dummy"}],"startsAt":"2021-04-21T09:47:32.163+02:00","status":{"inhibitedBy":[],"mutedBy":null,"silencedBy":[],"state":"unprocessed"},"updatedAt":"2021-04-21T07:47:32.165Z","labels":{"group":"group_1","name":"alert_2"}}]"#.to_vec(),
        br#"[{"annotations":{},"endsAt":"2021-04-21T10:47:32.165+02:00","fingerprint":"465de60f606461c3","receivers":[{"name":"dummy"}],"startsAt":"2021-04-21T09:47:32.165+02:00","status":{"inhibitedBy":[],"mutedBy":null,"silencedBy":[],"state":"unprocessed"},"updatedAt":"2021-04-21T07:47:32.167Z","labels":{"group":"group_2","name":"alert_3"}}]"#.to_vec(),
        b"[]".to_vec(),
    ];
    let expected = br#"[{"annotations":{},"endsAt":"2021-04-21T10:47:32.165+02:00","fingerprint":"465de60f606461c3","receivers":[{"name":"dummy"}],"startsAt":"2021-04-21T09:47:32.165+02:00","status":{"inhibitedBy":[],"mutedBy":null,"silencedBy":[],"state":"unprocessed"},"updatedAt":"2021-04-21T07:47:32.167Z","labels":{"group":"group_2","name":"alert_3"}},{"annotations":{},"endsAt":"2021-04-21T10:47:32.161+02:00","fingerprint":"c4b6b79a607b6ba0","receivers":[{"name":"dummy"}],"startsAt":"2021-04-21T09:47:32.161+02:00","status":{"inhibitedBy":[],"mutedBy":null,"silencedBy":[],"state":"unprocessed"},"updatedAt":"2021-04-21T07:47:32.163Z","labels":{"group":"group_1","name":"alert_1"}},{"annotations":{},"endsAt":"2021-04-21T10:47:32.163+02:00","fingerprint":"c4b8b79a607bee77","receivers":[{"name":"dummy"}],"startsAt":"2021-04-21T09:47:32.163+02:00","status":{"inhibitedBy":[],"mutedBy":null,"silencedBy":[],"state":"unprocessed"},"updatedAt":"2021-04-21T07:47:32.165Z","labels":{"group":"group_1","name":"alert_2"}}]"#;

    let out = V2Alerts.merge_responses(&input).unwrap();
    assert_eq!(expected, out.as_slice());
}

// Upstream: pkg/alertmanager/merger/v2_alerts_test.go::TestMergeV2Alerts
#[test]
fn test_merge_v2_alerts() {
    let alert1 = v2alert("1111111111111111", "a1-", "2020-01-01T12:00:00.000Z");
    let newer_alert1 = v2alert("1111111111111111", "a1+x", "2020-01-01T12:00:00.001Z");
    let alert2 = v2alert("2222222222222222", "a2-", "2020-01-01T12:00:00.000Z");
    let alert3 = v2alert("3333333333333333", "a3-", "2020-01-01T12:00:00.000Z");

    let cases: Vec<(&str, GettableAlerts, Option<&str>, GettableAlerts)> = vec![
        (
            "no alerts, should return an empty list",
            v2alerts(vec![]),
            None,
            v2alerts(vec![]),
        ),
        (
            "one alert, should return the alert",
            v2alerts(vec![alert1.clone()]),
            None,
            v2alerts(vec![alert1.clone()]),
        ),
        (
            "two alerts, should return two alerts",
            v2alerts(vec![alert1.clone(), alert2.clone()]),
            None,
            v2alerts(vec![alert1.clone(), alert2.clone()]),
        ),
        (
            "three alerts, should return three alerts",
            v2alerts(vec![alert1.clone(), alert2.clone(), alert3.clone()]),
            None,
            v2alerts(vec![alert1.clone(), alert2.clone(), alert3.clone()]),
        ),
        (
            "three alerts out of order, should return three alerts in fingerprint order",
            v2alerts(vec![alert3.clone(), alert2.clone(), alert1.clone()]),
            None,
            v2alerts(vec![alert1.clone(), alert2.clone(), alert3.clone()]),
        ),
        (
            "two identical alerts, should return one alert",
            v2alerts(vec![alert1.clone(), alert1.clone()]),
            None,
            v2alerts(vec![alert1.clone()]),
        ),
        (
            "two identical alerts plus another, should return two alerts",
            v2alerts(vec![alert1.clone(), alert1.clone(), alert2.clone()]),
            None,
            v2alerts(vec![alert1.clone(), alert2.clone()]),
        ),
        (
            "two duplicates out of sync alerts, should return newer alert",
            v2alerts(vec![alert1.clone(), newer_alert1.clone()]),
            None,
            v2alerts(vec![newer_alert1.clone()]),
        ),
        (
            "two duplicates out of sync alerts (newer first), should return newer alert",
            v2alerts(vec![newer_alert1.clone(), alert1.clone()]),
            None,
            v2alerts(vec![newer_alert1.clone()]),
        ),
        (
            "two duplicates plus others, should return newer alert and others",
            v2alerts(vec![
                newer_alert1.clone(),
                alert3.clone(),
                alert1.clone(),
                alert2.clone(),
            ]),
            None,
            v2alerts(vec![newer_alert1, alert2, alert3]),
        ),
    ];

    for (name, input, expected_err, expected) in cases {
        let out = merge_v2_alerts(&input);
        match expected_err {
            Some(expected_err) => {
                assert_eq!(expected_err, out.expect_err(name).to_string(), "{name}")
            }
            None => assert_eq!(expected, out.expect(name), "{name}"),
        }
    }
}

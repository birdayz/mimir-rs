//! Ported from github.com/grafana/mimir/pkg/alertmanager/merger/v2_alert_groups_test.go

use super::test_util::*;
use super::*;

// Upstream: pkg/alertmanager/merger/v2_alert_groups_test.go::TestV2AlertGroups
#[test]
fn test_v2_alert_groups() {
    // This test checks that the parsing round-trip works as expected; the
    // merging logic is tested in TestMergeV2AlertGroups. Data captured from an
    // actual Alertmanager.
    let input = vec![
        br#"[{"alerts":[{"annotations":{},"endsAt":"2021-04-21T10:47:32.161+02:00","fingerprint":"c4b6b79a607b6ba0","receivers":[{"name":"dummy"}],"startsAt":"2021-04-21T09:47:32.161+02:00","status":{"inhibitedBy":[],"mutedBy":null,"silencedBy":[],"state":"unprocessed"},"updatedAt":"2021-04-21T07:47:32.163Z","labels":{"group":"group_1","name":"alert_1"}}],"labels":{"group":"group_1"},"receiver":{"name":"dummy"}},{"alerts":[{"annotations":{},"endsAt":"2021-04-21T10:47:32.165+02:00","fingerprint":"465de60f606461c3","receivers":[{"name":"dummy"}],"startsAt":"2021-04-21T09:47:32.165+02:00","status":{"inhibitedBy":[],"mutedBy":null,"silencedBy":[],"state":"unprocessed"},"updatedAt":"2021-04-21T07:47:32.167Z","labels":{"group":"group_2","name":"alert_3"}}],"labels":{"group":"group_2"},"receiver":{"name":"dummy"}}]"#.to_vec(),
        br#"[{"alerts":[{"annotations":{},"endsAt":"2021-04-21T10:47:32.163+02:00","fingerprint":"c4b8b79a607bee77","receivers":[{"name":"dummy"}],"startsAt":"2021-04-21T09:47:32.163+02:00","status":{"inhibitedBy":[],"mutedBy":null,"silencedBy":[],"state":"unprocessed"},"updatedAt":"2021-04-21T07:47:32.165Z","labels":{"group":"group_1","name":"alert_2"}}],"labels":{"group":"group_1"},"receiver":{"name":"dummy"}}]"#.to_vec(),
        b"[]".to_vec(),
    ];
    let expected = br#"[{"alerts":[{"annotations":{},"endsAt":"2021-04-21T10:47:32.161+02:00","fingerprint":"c4b6b79a607b6ba0","receivers":[{"name":"dummy"}],"startsAt":"2021-04-21T09:47:32.161+02:00","status":{"inhibitedBy":[],"mutedBy":null,"silencedBy":[],"state":"unprocessed"},"updatedAt":"2021-04-21T07:47:32.163Z","labels":{"group":"group_1","name":"alert_1"}},{"annotations":{},"endsAt":"2021-04-21T10:47:32.163+02:00","fingerprint":"c4b8b79a607bee77","receivers":[{"name":"dummy"}],"startsAt":"2021-04-21T09:47:32.163+02:00","status":{"inhibitedBy":[],"mutedBy":null,"silencedBy":[],"state":"unprocessed"},"updatedAt":"2021-04-21T07:47:32.165Z","labels":{"group":"group_1","name":"alert_2"}}],"labels":{"group":"group_1"},"receiver":{"name":"dummy"},"routeLabels":null},{"alerts":[{"annotations":{},"endsAt":"2021-04-21T10:47:32.165+02:00","fingerprint":"465de60f606461c3","receivers":[{"name":"dummy"}],"startsAt":"2021-04-21T09:47:32.165+02:00","status":{"inhibitedBy":[],"mutedBy":null,"silencedBy":[],"state":"unprocessed"},"updatedAt":"2021-04-21T07:47:32.167Z","labels":{"group":"group_2","name":"alert_3"}}],"labels":{"group":"group_2"},"receiver":{"name":"dummy"},"routeLabels":null}]"#;

    let out = V2AlertGroups.merge_responses(&input).unwrap();
    assert_eq!(expected, out.as_slice());
}

// Upstream: pkg/alertmanager/merger/v2_alert_groups_test.go::TestMergeV2AlertGroups
#[test]
fn test_merge_v2_alert_groups() {
    let alert1 = v2alert("1111111111111111", "a1-", "2020-01-01T12:00:00.000Z");
    let newer_alert1 = v2alert("1111111111111111", "a1+", "2020-01-01T12:00:00.001Z");
    let alert2 = v2alert("2222222222222222", "a2-", "2020-01-01T12:00:00.000Z");
    let alert3 = v2alert("3333333333333333", "a2-", "2020-01-01T12:00:00.000Z");

    let cases: Vec<(&str, AlertGroups, AlertGroups)> = vec![
        (
            "no groups, should return no groups",
            v2groups(vec![]),
            v2groups(vec![]),
        ),
        (
            "one group with one alert, should return one group",
            v2groups(vec![v2group("g1", "r1", vec![alert1.clone()])]),
            v2groups(vec![v2group("g1", "r1", vec![alert1.clone()])]),
        ),
        (
            "two groups with different labels, should return two groups",
            v2groups(vec![
                v2group("g1", "r1", vec![alert1.clone()]),
                v2group("g2", "r1", vec![alert2.clone()]),
            ]),
            v2groups(vec![
                v2group("g1", "r1", vec![alert1.clone()]),
                v2group("g2", "r1", vec![alert2.clone()]),
            ]),
        ),
        (
            "two groups with different receiver, should return two groups",
            v2groups(vec![
                v2group("g1", "r1", vec![alert1.clone()]),
                v2group("g1", "r2", vec![alert2.clone()]),
            ]),
            v2groups(vec![
                v2group("g1", "r1", vec![alert1.clone()]),
                v2group("g1", "r2", vec![alert2.clone()]),
            ]),
        ),
        (
            "two identical groups with different alerts, should return one group with two alerts",
            v2groups(vec![
                v2group("g1", "r1", vec![alert1.clone()]),
                v2group("g1", "r1", vec![alert2.clone()]),
            ]),
            v2groups(vec![v2group(
                "g1",
                "r1",
                vec![alert1.clone(), alert2.clone()],
            )]),
        ),
        (
            "two identical groups with identical alerts, should return one group with one alert",
            v2groups(vec![
                v2group("g1", "r1", vec![alert1.clone()]),
                v2group("g1", "r1", vec![alert1.clone()]),
            ]),
            v2groups(vec![v2group("g1", "r1", vec![alert1.clone()])]),
        ),
        (
            "two identical groups with diverged alerts, should return one group with the newer alert",
            v2groups(vec![
                v2group("g1", "r1", vec![alert1.clone()]),
                v2group("g1", "r1", vec![newer_alert1.clone()]),
            ]),
            v2groups(vec![v2group("g1", "r1", vec![newer_alert1.clone()])]),
        ),
        (
            "two sets of identical groups with single alerts, should merge all into two groups ",
            v2groups(vec![
                v2group("g1", "r1", vec![alert1.clone()]),
                v2group("g1", "r1", vec![alert2.clone()]),
                v2group("g2", "r1", vec![alert1.clone()]),
                v2group("g2", "r1", vec![alert3.clone()]),
            ]),
            v2groups(vec![
                v2group("g1", "r1", vec![alert1.clone(), alert2.clone()]),
                v2group("g2", "r1", vec![alert1.clone(), alert3.clone()]),
            ]),
        ),
        (
            "many unordered groups, should return groups ordered by labels then receiver",
            v2groups(vec![
                v2group("g3", "r2", vec![alert3.clone()]),
                v2group("g2", "r1", vec![alert2.clone()]),
                v2group("g1", "r2", vec![alert1.clone()]),
                v2group("g1", "r1", vec![alert1.clone()]),
                v2group("g2", "r2", vec![alert2.clone()]),
                v2group("g3", "r1", vec![alert3.clone()]),
            ]),
            v2groups(vec![
                v2group("g1", "r1", vec![alert1.clone()]),
                v2group("g1", "r2", vec![alert1.clone()]),
                v2group("g2", "r1", vec![alert2.clone()]),
                v2group("g2", "r2", vec![alert2]),
                v2group("g3", "r1", vec![alert3.clone()]),
                v2group("g3", "r2", vec![alert3]),
            ]),
        ),
    ];

    for (name, input, expected) in cases {
        let out = merge_v2_alert_groups(&input).expect(name);
        assert_eq!(expected, out, "{name}");
    }
}

//! Ported from github.com/grafana/mimir/pkg/alertmanager/merger/v2_silences_test.go

use super::test_util::*;
use super::*;

// Upstream: pkg/alertmanager/merger/v2_silences_test.go::TestV2Silences
#[test]
fn test_v2_silences() {
    // This test checks that the parsing round-trip works as expected; the
    // merging logic is tested in TestMergeV2Silences. Data captured from an
    // actual Alertmanager.
    let input = vec![
        br#"[{"id":"77b580dd-1d9c-4b7e-9bba-13ac173cb4e5","status":{"state":"expired"},"updatedAt":"2021-04-28T17:31:02.215Z","comment":"Silence Comment #1","createdBy":"","endsAt":"2021-04-28T17:31:02.215Z","matchers":[{"isEqual":true,"isRegex":false,"name":"instance","value":"prometheus-one"}],"startsAt":"2021-04-28T17:31:01.725Z"},{"id":"261248d1-4ff7-4cf1-9957-850c65f4e48b","status":{"state":"expired"},"updatedAt":"2021-04-28T17:31:02.082Z","comment":"Silence Comment #3","createdBy":"","endsAt":"2021-04-28T17:31:02.082Z","matchers":[{"isEqual":true,"isRegex":false,"name":"instance","value":"prometheus-one"}],"startsAt":"2021-04-28T17:31:01.735Z"}]"#.to_vec(),
        br#"[{"id":"17526003-c745-4464-a355-4f06de26a236","status":{"state":"expired"},"updatedAt":"2021-04-28T17:31:01.953Z","comment":"Silence Comment #2","createdBy":"","endsAt":"2021-04-28T17:31:01.953Z","matchers":[{"isEqual":true,"isRegex":false,"name":"instance","value":"prometheus-one"}],"startsAt":"2021-04-28T17:31:01.731Z"}]"#.to_vec(),
        b"[]".to_vec(),
    ];
    let expected = br#"[{"id":"77b580dd-1d9c-4b7e-9bba-13ac173cb4e5","status":{"state":"expired"},"updatedAt":"2021-04-28T17:31:02.215Z","comment":"Silence Comment #1","createdBy":"","endsAt":"2021-04-28T17:31:02.215Z","matchers":[{"isEqual":true,"isRegex":false,"name":"instance","value":"prometheus-one"}],"startsAt":"2021-04-28T17:31:01.725Z"},{"id":"261248d1-4ff7-4cf1-9957-850c65f4e48b","status":{"state":"expired"},"updatedAt":"2021-04-28T17:31:02.082Z","comment":"Silence Comment #3","createdBy":"","endsAt":"2021-04-28T17:31:02.082Z","matchers":[{"isEqual":true,"isRegex":false,"name":"instance","value":"prometheus-one"}],"startsAt":"2021-04-28T17:31:01.735Z"},{"id":"17526003-c745-4464-a355-4f06de26a236","status":{"state":"expired"},"updatedAt":"2021-04-28T17:31:01.953Z","comment":"Silence Comment #2","createdBy":"","endsAt":"2021-04-28T17:31:01.953Z","matchers":[{"isEqual":true,"isRegex":false,"name":"instance","value":"prometheus-one"}],"startsAt":"2021-04-28T17:31:01.731Z"}]"#;

    let out = V2Silences.merge_responses(&input).unwrap();
    assert_eq!(expected, out.as_slice());
}

// Upstream: pkg/alertmanager/merger/v2_silences_test.go::TestMergeV2Silences
#[test]
fn test_merge_v2_silences() {
    let silence1 = v2silence(
        "id1",
        "2020-01-01T12:11:11.000Z",
        "2020-01-01T12:00:00.000Z",
    );
    let newer_silence1 = v2silence(
        "id1",
        "2020-01-01T12:11:11.000Z",
        "2020-01-01T12:00:00.001Z",
    );
    let silence2 = v2silence(
        "id2",
        "2020-01-01T12:22:22.000Z",
        "2020-01-01T12:00:00.000Z",
    );
    let silence3 = v2silence(
        "id3",
        "2020-01-01T12:33:33.000Z",
        "2020-01-01T12:00:00.000Z",
    );

    let cases: Vec<(&str, GettableSilences, GettableSilences)> = vec![
        (
            "no silences, should return an empty list",
            v2silences(vec![]),
            v2silences(vec![]),
        ),
        (
            "one silence, should return the silence",
            v2silences(vec![silence1.clone()]),
            v2silences(vec![silence1.clone()]),
        ),
        (
            "two silences, should return two silences",
            v2silences(vec![silence1.clone(), silence2.clone()]),
            v2silences(vec![silence1.clone(), silence2.clone()]),
        ),
        (
            "three silences, should return three silences",
            v2silences(vec![silence1.clone(), silence2.clone(), silence3.clone()]),
            v2silences(vec![silence1.clone(), silence2.clone(), silence3.clone()]),
        ),
        (
            "three active silences out of order, should return three silences in expiry order",
            v2silences(vec![silence3.clone(), silence2.clone(), silence1.clone()]),
            v2silences(vec![silence1.clone(), silence2.clone(), silence3.clone()]),
        ),
        (
            "two identical silences, should return one silence",
            v2silences(vec![silence1.clone(), silence1.clone()]),
            v2silences(vec![silence1.clone()]),
        ),
        (
            "two identical silences plus another, should return two silences",
            v2silences(vec![silence1.clone(), silence1.clone(), silence2.clone()]),
            v2silences(vec![silence1.clone(), silence2.clone()]),
        ),
        (
            "two duplicates out of sync silences, should return newer silence",
            v2silences(vec![silence1.clone(), newer_silence1.clone()]),
            v2silences(vec![newer_silence1.clone()]),
        ),
        (
            "two duplicates out of sync silences (newer first), should return newer silence",
            v2silences(vec![newer_silence1.clone(), silence1.clone()]),
            v2silences(vec![newer_silence1.clone()]),
        ),
        (
            "two duplicates plus others, should return newer silence and others",
            v2silences(vec![
                newer_silence1.clone(),
                silence3.clone(),
                silence1.clone(),
                silence2.clone(),
            ]),
            v2silences(vec![newer_silence1, silence2, silence3]),
        ),
    ];

    for (name, input, expected) in cases {
        let out = merge_v2_silences(&input).expect(name);
        assert_eq!(expected, out, "{name}");
    }
}

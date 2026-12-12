//! Ported from github.com/grafana/mimir/pkg/alertmanager/merger/v2_silence_id_test.go

use super::*;

// Upstream: pkg/alertmanager/merger/v2_silence_id_test.go::TestV2SilenceId_ReturnsNewestSilence
#[test]
fn test_v2_silence_id_returns_newest_silence() {
    let input = vec![
        br#"{"id":"77b580dd-1d9c-4b7e-9bba-13ac173cb4e5","status":{"state":"expired"},"updatedAt":"2021-04-28T17:31:02.215Z","comment":"This is the newest silence","createdBy":"","endsAt":"2021-04-28T17:31:02.215Z","matchers":[{"isEqual":true,"isRegex":false,"name":"instance","value":"prometheus-one"}],"startsAt":"2021-04-28T17:31:01.725Z"}"#.to_vec(),
        br#"{"id":"77b580dd-1d9c-4b7e-9bba-13ac173cb4e5","status":{"state":"expired"},"updatedAt":"2021-04-28T17:31:02.000Z","comment":"Silence Comment #1","createdBy":"","endsAt":"2021-04-28T17:31:02.215Z","matchers":[{"isEqual":true,"isRegex":false,"name":"instance","value":"prometheus-one"}],"startsAt":"2021-04-28T17:31:01.725Z"}"#.to_vec(),
        br#"{"id":"77b580dd-1d9c-4b7e-9bba-13ac173cb4e5","status":{"state":"expired"},"updatedAt":"2021-04-28T17:31:02.000Z","comment":"Silence Comment #1","createdBy":"","endsAt":"2021-04-28T17:31:02.215Z","matchers":[{"isEqual":true,"isRegex":false,"name":"instance","value":"prometheus-one"}],"startsAt":"2021-04-28T17:31:01.725Z"}"#.to_vec(),
    ];
    let expected = br#"{"id":"77b580dd-1d9c-4b7e-9bba-13ac173cb4e5","status":{"state":"expired"},"updatedAt":"2021-04-28T17:31:02.215Z","comment":"This is the newest silence","createdBy":"","endsAt":"2021-04-28T17:31:02.215Z","matchers":[{"isEqual":true,"isRegex":false,"name":"instance","value":"prometheus-one"}],"startsAt":"2021-04-28T17:31:01.725Z"}"#;

    let out = V2SilenceId.merge_responses(&input).unwrap();
    assert_eq!(expected, out.as_slice());
}

// Upstream: pkg/alertmanager/merger/v2_silence_id_test.go::TestV2SilenceID_InvalidDifferentIDs
#[test]
fn test_v2_silence_id_invalid_different_ids() {
    let input = vec![
        br#"{"id":"77b580dd-1d9c-4b7e-9bba-13ac173cb4e5","status":{"state":"expired"},"updatedAt":"2021-04-28T17:31:02.215Z","comment":"Silence Comment #1","createdBy":"","endsAt":"2021-04-28T17:31:02.215Z","matchers":[{"isEqual":true,"isRegex":false,"name":"instance","value":"prometheus-one"}],"startsAt":"2021-04-28T17:31:01.725Z"}"#.to_vec(),
        br#"{"id":"261248d1-4ff7-4cf1-9957-850c65f4e48b","status":{"state":"expired"},"updatedAt":"2021-04-28T17:31:02.082Z","comment":"Silence Comment #3","createdBy":"","endsAt":"2021-04-28T17:31:02.082Z","matchers":[{"isEqual":true,"isRegex":false,"name":"instance","value":"prometheus-one"}],"startsAt":"2021-04-28T17:31:01.735Z"}"#.to_vec(),
    ];

    assert!(V2SilenceId.merge_responses(&input).is_err());
}

//! Helpers mirroring pkg/alertmanager/merger/*_test.go.

use super::*;

pub(crate) fn parse_time(value: &str) -> DateTime {
    DateTime::parse(value).expect("test timestamp must parse")
}

pub(crate) fn receiver(name: &str) -> ReceiverReference {
    ReceiverReference {
        name: Some(name.to_string()),
    }
}

pub(crate) fn v2alert(fingerprint: &str, annotation: &str, updated_at: &str) -> GettableAlert {
    GettableAlert {
        annotations: Some(LabelSet::from([(
            "annotation1".to_string(),
            annotation.to_string(),
        )])),
        ends_at: Some(parse_time("2020-01-01T12:00:00.000Z")),
        fingerprint: Some(fingerprint.to_string()),
        receivers: Some(vec![receiver("dummy")]),
        starts_at: Some(parse_time("2020-01-01T12:00:00.000Z")),
        status: Some(AlertStatus::default()),
        updated_at: Some(parse_time(updated_at)),
        alert: Alert {
            generator_url: "something".to_string(),
            labels: Some(LabelSet::from([("label1".to_string(), "foo".to_string())])),
        },
    }
}

pub(crate) fn v2alerts(alerts: Vec<GettableAlert>) -> GettableAlerts {
    alerts
}

pub(crate) fn v2group(label: &str, receiver_name: &str, alerts: Vec<GettableAlert>) -> AlertGroup {
    AlertGroup {
        alerts: Some(alerts),
        labels: Some(LabelSet::from([(
            "some-label".to_string(),
            label.to_string(),
        )])),
        receiver: Some(receiver(receiver_name)),
        route_labels: None,
    }
}

pub(crate) fn v2groups(groups: Vec<AlertGroup>) -> AlertGroups {
    groups
}

pub(crate) fn v2silence(id: &str, ends_at: &str, updated_at: &str) -> GettableSilence {
    GettableSilence {
        id: Some(id.to_string()),
        status: Some(SilenceStatus {
            state: Some(SilenceState::Active.as_str().to_string()),
        }),
        updated_at: Some(parse_time(updated_at)),
        silence: Silence {
            annotations: None,
            comment: Some("test".to_string()),
            created_by: Some("someone".to_string()),
            ends_at: Some(parse_time(ends_at)),
            matchers: Some(vec![Matcher {
                is_equal: Some(true),
                is_regex: Some(false),
                name: Some("foo".to_string()),
                value: Some("bar".to_string()),
            }]),
            starts_at: Some(parse_time("2020-01-01T12:00:00.000Z")),
        },
    }
}

pub(crate) fn v2silences(silences: Vec<GettableSilence>) -> GettableSilences {
    silences
}

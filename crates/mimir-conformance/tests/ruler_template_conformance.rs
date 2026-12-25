//! Float formatting in alert templates compared with Go.
//!
//! Upstream:
//! - vendor/github.com/prometheus/prometheus/template/template.go
//! - vendor/github.com/prometheus/common/helpers/templates/time.go

use mimir_cmd::targets_ruler::mimir_ruler::engine::{expand_template, AlertTemplateData};
use mimir_conformance::oracle::invoke_oracle;
use serde::Deserialize;
use serde_json::json;

#[derive(Debug, Deserialize)]
struct Expanded {
    output: String,
    error: String,
}

const TEXTS: &[&str] = &[
    "{{ $value }}",
    "{{ .Value }}",
    "{{ print $value }}",
    r#"{{ printf "%v" $value }}"#,
    r#"{{ printf "%+v" $value }}"#,
    r#"{{ printf "% v" $value }}"#,
    r#"{{ printf "%012v" $value }}"#,
    r#"{{ printf "%+g" $value }}"#,
    r#"{{ printf "%+.1f" $value }}"#,
    r#"{{ printf "%+v %+d" 5 5 }}"#,
    r#"{{ printf "%g" $value }}"#,
    r#"{{ printf "%G" $value }}"#,
    r#"{{ printf "%.0g" $value }}"#,
    r#"{{ printf "%.3g" $value }}"#,
    r#"{{ printf "%.17g" $value }}"#,
    r#"{{ printf "%e" $value }}"#,
    r#"{{ printf "%.0e" $value }}"#,
    r#"{{ printf "%.20E" $value }}"#,
    r#"{{ printf "%f" $value }}"#,
    r#"{{ printf "%.0f" $value }}"#,
    r#"{{ printf "%.1f" $value }}"#,
    r#"{{ printf "%.2f%%" $value }}"#,
    r#"{{ printf "%12.3f|" $value }}"#,
    r#"{{ printf "%-12.3g|" $value }}"#,
    r#"{{ printf "%012.3f" $value }}"#,
    r#"{{ printf "% .2f" $value }}"#,
    r#"{{ printf "%d" $value }}"#,
    r#"{{ printf "%s" $value }}"#,
    "{{ humanize $value }}",
    "{{ humanize1024 $value }}",
    "{{ humanizeDuration $value }}",
    "{{ humanizePercentage $value }}",
    "{{ humanizeTimestamp $value }}",
    "{{ $value | toTime }}",
    "{{ $value | toDuration }}",
    "{{ 0.000000029802322387695312 }}",
];

#[test]
fn alert_template_floats_match_go() {
    let mut state = 7u64;
    let mut next = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state ^ (state >> 29)
    };
    let mut values = vec![
        0.0,
        -0.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        1e6,
        1e21,
        5e-324,
        f64::MAX,
        2f64.powi(-25),
        101390447851464.0 + 0.125,
        1.7e9,
    ];
    for i in 0..3000 {
        let v = match i % 5 {
            0 | 1 => (next() >> (40 + next() % 23)) as f64 * 2f64.powi((next() % 130) as i32 - 90),
            2 => (next() % 10_000_000) as f64 / 1000.0,
            3 => (next() >> (next() % 64)) as f64,
            _ => f64::from_bits(next()),
        };
        values.push(if next() % 3 == 0 { -v } else { v });
    }
    let bits: Vec<u64> = values.iter().map(|v| v.to_bits()).collect();
    let go: Vec<Vec<Expanded>> = invoke_oracle(
        "ruler-template",
        &json!({"texts": TEXTS, "value_bits": bits}),
    )
    .unwrap();
    let mut differs = vec![Vec::new(); TEXTS.len()];
    for (value, go) in values.iter().zip(&go) {
        let data = AlertTemplateData {
            value: *value,
            ..Default::default()
        };
        for (i, (text, go)) in TEXTS.iter().zip(go).enumerate() {
            let rust = expand_template(text, &data, "__alert_Test");
            if rust.as_ref().ok() != go.error.is_empty().then_some(&go.output) {
                differs[i].push(format!("{value:e}: rust {rust:?}, go {go:?}"));
            }
        }
    }
    let report: Vec<String> = TEXTS
        .iter()
        .zip(&differs)
        .filter(|(_, d)| !d.is_empty())
        .map(|(text, d)| {
            format!(
                "{text}: {} differ\n  {}",
                d.len(),
                d[..d.len().min(4)].join("\n  ")
            )
        })
        .collect();
    assert_eq!(values.len(), go.len());
    assert!(report.is_empty(), "{}", report.join("\n"));
}

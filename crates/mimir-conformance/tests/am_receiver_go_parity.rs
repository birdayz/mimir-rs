//! Tier-1 Go-oracle differential tests for the Alertmanager receiver building blocks
//! that port Go standard-library behaviour (`net/mail`, `time.ParseDuration`,
//! `fmt`/`text/template`, `html/template`) and the receiver configuration loader.
//! Cases run against the real Go implementation through `target/go-oracle`'s
//! `am-stdlib-parity` subcommand, which also drives the pinned Alertmanager
//! `config.Load`.

use std::collections::BTreeMap;

use mimir_alertmanager::config::{duration, Config};
use mimir_alertmanager::smtp_mime::parse_address_list;
use mimir_alertmanager::template::Template;
use mimir_conformance::oracle::{ensure_go_oracle_built, invoke_oracle};
use serde::Serialize;

#[derive(Serialize)]
struct StdlibParityCase<'a> {
    kind: &'a str,
    input: &'a str,
}

fn go_results(cases: &[(&str, String)]) -> Vec<String> {
    ensure_go_oracle_built().expect("build go-oracle");
    let input: Vec<StdlibParityCase<'_>> = cases
        .iter()
        .map(|(kind, input)| StdlibParityCase {
            kind,
            input: input.as_str(),
        })
        .collect();
    invoke_oracle("am-stdlib-parity", &input).expect("go-oracle am-stdlib-parity")
}

fn rust_template(html: bool, src: &str) -> String {
    let template = Template::new("tenant").expect("template");
    let data = template.data("receiver", &BTreeMap::new(), &BTreeMap::new(), "", &[]);
    let result = if html {
        template.execute_html_string(src, &data)
    } else {
        template.execute_text_string(src, &data)
    };
    result.unwrap_or_else(|_| "ERR".to_string())
}

fn check(cases: Vec<(&'static str, String)>, rust: impl Fn(&str, &str) -> String) {
    let expected = go_results(&cases);
    let mut mismatches = Vec::new();
    for ((kind, input), go) in cases.iter().zip(expected) {
        let ours = rust(kind, input);
        if ours != go {
            mismatches.push(format!("{kind} {input:?}\n  go:   {go:?}\n  rust: {ours:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[test]
fn net_mail_address_lists_match_go() {
    let inputs = [
        "ops@example.com",
        "\"ops\"@example.com",
        "\"a b\"@example.com",
        "\"\"@example.com",
        "Ops <ops@example.com>, \"U, n\" <u@example.com>, plain@example.com,",
        "alertmanager@example.com (Alerts)",
        "Team: one@example.com, \"Two\" <two@example.com>;, last@example.com",
        "Empty:;, x@example.com",
        "Empty:;",
        "Nested: a@example.com, G2: b@example.com;;",
        "u@[192.0.2.1], <v@example.com>",
        "u@[IPv6:::1]",
        "u@[999.1.1.1]",
        "a@b@example.com",
        "no-at-sign",
        "Name <broken@example.com",
        "Name <a@example.com> junk",
        "=?utf-8?q?Ops?= <ops@example.com>",
        "=?koi8-r?q?x?= <ops@example.com>",
        ".dot@example.com",
        "dot.@example.com",
        "do..t@example.com",
        "a@example..com",
        "",
        ",,",
        "a@example.com,,b@example.com",
        "\"unclosed@example.com",
        "(c1) a@example.com (c2), (c3) b@example.com",
        "Ü <ü@exämple.com>",
    ];
    check(
        inputs.iter().map(|i| ("mail", (*i).to_string())).collect(),
        |_, input| match parse_address_list(input) {
            Ok(list) => list.join("\n"),
            Err(_) => "ERR".to_string(),
        },
    );
}

#[test]
fn time_parse_duration_matches_go() {
    let inputs = [
        "0", "+0", "-0", "1ns", "1us", "1µs", "1μs", "1ms", "1s", "1m", "1h", "1.5s", ".5s", "5.s",
        "1h30m", "1h1d", "30", "", "-", "+", "-1s", "+1s", "1sec", "1 s", "1..5s", "0.6ns0.6ns",
        "0.9ns", "1.9ns", "2562047h47m16.854775807s", "2562047h47m16.854775808s",
        "9223372036854775807ns", "9223372036854775808ns", "-9223372036854775808ns",
        "-9223372036854775809ns", "9223372036854775.807us", "0.000000000000000000001s",
        "100000000000000000000ns", "1.0000000000000000000000001s", "1e3s", "1s2", "s",
        "9223372036854775808ns9223372036854775808ns", "4611686018427387904ns4611686018427387904ns",
        "9223372036854775807ns1ns", "-9223372036854775808ns1ns", "-4611686018427387904ns-4611686018427387904ns",
        "9223372036854775808ns1ns",
    ];
    check(
        inputs.iter().map(|i| ("duration", (*i).to_string())).collect(),
        |_, input| match duration::parse_nanos(input) {
            Ok(ns) => ns.to_string(),
            Err(_) => "ERR".to_string(),
        },
    );
}

#[test]
fn printf_and_list_functions_match_go() {
    let sources = [
        r#"{{ printf "%5s|%-5s|%05d|%.3d" "x" "y" 42 7 }}"#,
        r#"{{ printf "%9999999999s|" "x" }}"#,
        r#"{{ printf "ab%.9999999999dcd" 1 }}"#,
        r#"{{ printf "%1000001d" 1 | len }}"#,
        r#"{{ printf "%100000009d" 1 }}"#,
        r#"{{ printf "%100000000d" 1 }}"#,
        r#"{{ printf "%x %X %q %v %t %c %U %%" "hi" "hi" "q\"s" 3 true 65 65 }}"#,
        r#"{{ printf "%+d % d %o %b %#x" 5 5 8 5 255 }}"#,
        r#"{{ printf "%8.3f|%-8.2f|%e|%g|%G" 3.14159 2.5 1234.5678 0.000001234 1000000000000000000000.0 }}"#,
        r#"{{ printf "%s %s" "only" }}"#,
        r#"{{ printf "%d" "str" }}"#,
        r#"{{ printf "%z" 1 }}"#,
        r#"{{ printf "extra" 1 2 }}"#,
        r#"{{ printf "%" }}"#,
        r#"{{ printf "%.2s|%.0s|%10.3s" "abcdef" "abc" "abcdef" }}"#,
        r#"{{ printf "%.65535f" 1.5 | len }}"#,
        r#"{{ printf "%.65536f" 1.5 | len }}"#,
        r#"{{ printf "%.70000f" 1.5 | len }}"#,
        r#"{{ printf "%.70000e" 1.5 | len }}"#,
        r#"{{ printf "%.70000E" 12345.678 | len }}"#,
        r#"{{ printf "%.70000g" 1.5 }}"#,
        r#"{{ printf "%.70000G" 100000000000000000000000000000000000000000.0 }}"#,
        r#"{{ printf "%.1000000f" 0.1 | len }}"#,
        r#"{{ printf "%.1100f" 0.1 }}"#,
        r#"{{ printf "%.1100e" 0.000000000000000000000000000001 }}"#,
        r#"{{ printf "%.1000f" 0.000000000000000000000000000001 }}"#,
        r#"{{ printf "%.20g|%.30g|%.800g" 0.1 0.1 0.000000000000000000000000000001 }}"#,
        r#"{{ printf "%020.70000f" -1.5 | len }}"#,
        "{{ printf }}",
        "{{ printf 5 }}",
        "{{ slice (list 1 2) 1 }}",
        "{{ slice (list 1 2 3) 1 3 }}",
        "{{ index (slice (list 1 2 3) 1 3) 1 }}",
        "{{ len (slice (list 1 2 3) 0 2 3) }}",
        "{{ slice (list 1 2) 3 }}",
        "{{ slice (list 1 2) 0 1 5 }}",
        "{{ slice (list 1 2) 2 1 }}",
        "{{ slice (list 1 2) -1 }}",
        "{{ len (append (list 1 2) 3) }}",
        "{{ len (slice (append (list 1 2) 3) 0 4) }}",
        "{{ len (slice (append (list 1 2) 3) 0 5) }}",
        "{{ len (slice (append (list 1 2 3 4 5) 6) 0 10) }}",
        "{{ len (slice (append (list 1 2 3 4 5) 6) 0 11) }}",
        "{{ len (slice (append (list) 1) 0 1) }}",
        "{{ len (slice (append (list 1 2 3) 4 5 6 7 8) 0 8) }}",
        "{{ len (slice (append (list 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17) 18) 0 35) }}",
        "{{ len (slice (append (list 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17) 18) 0 36) }}",
        "{{ len (slice (append (list 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32) 33) 0 63) }}",
        "{{ len (slice (append (list 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32) 33) 0 64) }}",
        r#"{{ len (slice (list 1 2 3) 0 3) }}{{ range slice (list "a" "b" "c") 1 }}{{ . }}{{ end }}"#,
        r#"{{ slice "abcdef" 1 3 }}"#,
        "{{ $l := list 1 2 3 }}{{ $s := slice $l 0 1 }}{{ $a := append $s 9 }}{{ $l }} {{ $a }} {{ slice $a 0 3 }}",
        "{{ $l := list 1 2 3 }}{{ $s := slice $l 0 1 1 }}{{ $a := append $s 9 }}{{ $l }} {{ $a }} {{ len (slice $a 0 2) }}",
        "{{ $l := list 1 2 3 }}{{ $s := slice $l 0 1 }}{{ $a := append $s 8 }}{{ $b := append $s 9 }}{{ $l }} {{ $a }} {{ $b }}",
        "{{ $l := list 1 2 3 4 }}{{ $s := slice $l 1 2 }}{{ $a := append $s 7 8 }}{{ $l }} {{ $a }} {{ slice $a 0 3 }}",
        "{{ $l := list 1 2 3 }}{{ $a := append $l 4 }}{{ $b := slice $a 0 2 }}{{ $c := append $b 5 }}{{ $l }} {{ $a }} {{ $c }}",
        "{{ $l := list 1 2 }}{{ $a := append $l 3 }}{{ $b := slice $a 0 1 }}{{ $c := append $b 9 }}{{ $a }} {{ $c }} {{ slice $c 0 4 }}",
        r#"{{ $l := list "a" "b" "c" }}{{ $s := slice $l 0 0 }}{{ $a := append $s "z" "y" }}{{ $l }} {{ $a }}"#,
    ];
    check(
        sources.iter().map(|s| ("text", (*s).to_string())).collect(),
        |_, src| rust_template(false, src),
    );
}

#[test]
fn html_template_contexts_match_go() {
    let sources = [
        r#"<p>{{ "a < b & c" }}</p>"#,
        r#"<p>{{ "x+y" }}</p>"#,
        r#"<a href="{{ "javascript:alert(1)" }}">x</a>"#,
        r#"<a href="{{ "JaVaScRiPt:alert(1)" }}">x</a>"#,
        r#"<a href="{{ "https://x/a b?q=1&r=2" }}">x</a>"#,
        r#"<a href="{{ "mailto:a@b.c" }}">x</a>"#,
        r#"<a href="{{ "/relative path" }}">x</a>"#,
        r#"<a href="/p?next={{ "a b&c" }}">x</a>"#,
        r#"<a href="/p#{{ "a b&c" }}">x</a>"#,
        r#"<a href="/p/{{ "a b/c" }}">x</a>"#,
        r#"<a href="{{ "http://x/?a=b" }}&z={{ "q r" }}">x</a>"#,
        r#"<a href='{{ "http://x/\"y\"" }}'>x</a>"#,
        r#"<a href={{ "mailto:a@b" }} class={{ "x y" }}>x</a>"#,
        r#"<a href = "{{ "http://x" }}" >x</a>"#,
        r#"<p title="{{ "\"q\" 'a' <>&+" }}">t</p>"#,
        r#"<p data-x="{{ "<>" }}" CLASS='{{ "a&b" }}'>t</p>"#,
        r#"<img src="{{ "data:image/png;base64,AAAA" }}">"#,
        r#"<form action="{{ "ftp://x" }}"></form>"#,
        r#"<p>a</p>{{ "<i>" }}"#,
        r#"<a href="{{ template "u" }}">x</a>{{ define "u" }}{{ "javascript:x" }}{{ end }}"#,
        r#"<a href="{{ template "u" }}">x</a>{{ define "u" }}{{ "https://ok/?x=1 2" }}{{ end }}"#,
        "<!-- 😀é世 -->{{ \"<\" }}",
        "<!-- a -- b --😀-->{{ \"<\" }}",
        "<script>😀é</script>{{ \"<\" }}",
        "<style>😀</style >{{ \"<\" }}",
        "<SCRIPT>x</Script/>{{ \"<\" }}",
        "<script>x</script\t>{{ \"<\" }}",
        "<script>x</scripty>{{ \"<\" }}",
        "<script>x</scripty>y</script>{{ \"<\" }}",
        "<style>x</styles >{{ \"<\" }}",
        "<script>x</script{{ \"<\" }}",
        r#"<a href=" {{ "javascript:x" }}">x</a>"#,
        "<a href=\"\t\n{{ \"javascript:x\" }}\">x</a>",
        r#"<a href="{{ "" }}{{ "javascript:x" }}">x</a>"#,
        r#"<a href="{{ "https://a" }}{{ "javascript:x" }}">x</a>"#,
        r#"<a href="h{{ "javascript:x" }}">x</a>"#,
        r#"<a href="/{{ "javascript:x" }}">x</a>"#,
        r#"<a href="?{{ "javascript:x y" }}">x</a>"#,
        r#"<a href={{ "javascript:x" }}>x</a>"#,
        r#"<a href=" {{ "x" }}{{ "javascript:y" }}">x</a>"#,
        r#"<a xmlns:foo="{{ "javascript:x" }}">x</a>"#,
        r#"<a xmlns="{{ "javascript:x" }}">x</a>"#,
        r#"<svg xlink:href="{{ "javascript:x" }}"></svg>"#,
        r#"<a data-url="{{ "javascript:x" }}">x</a>"#,
        r#"<a g:tweeturi="{{ "javascript:x" }}">x</a>"#,
        r#"<meta http-equiv="refresh" content="0; url={{ "javascript:x" }}">"#,
        r#"<meta http-equiv="refresh" content="0; URL = {{ "javascript:x" }}">"#,
        r#"<meta http-equiv="refresh" content="0; url={{ "https://ok/a b" }}; x">"#,
        r#"<meta http-equiv="refresh" content="{{ "javascript:x" }}; url=/p">"#,
        r#"<meta content="url={{ "javascript:x" }};{{ "javascript:y" }}">"#,
        r#"<div content="url={{ "javascript:x" }}">x</div>"#,
    ];
    check(
        sources.iter().map(|s| ("html", (*s).to_string())).collect(),
        |_, src| rust_template(true, src),
    );
}

fn receiver_config(receiver_yaml: &str) -> String {
    format!(
        "global:\n  smtp_smarthost: mail:25\n  smtp_from: a@example.com\nroute:\n  receiver: r\nreceivers:\n- name: r\n{receiver_yaml}"
    )
}

/// What the notifiers act on after admission: the verdict, the effective durations and
/// the duration lines of the marshalled configuration (what `/api/v2/status` serves).
fn rust_config_summary(input: &str) -> String {
    let Ok(config) = Config::load(input) else {
        return "ERR".to_string();
    };
    let mut out = String::from("OK");
    for receiver in &config.receivers {
        for webhook in &receiver.webhook_configs {
            out.push_str(&format!("\nwebhook.timeout={}", webhook.timeout.0));
        }
        for pushover in &receiver.pushover_configs {
            out.push_str(&format!(
                "\npushover={},{},{}",
                pushover.retry.0, pushover.expire.0, pushover.ttl.0
            ));
        }
    }
    for line in config.go_yaml().lines() {
        let trimmed = line.trim().trim_start_matches("- ").trim();
        if ["timeout:", "retry:", "expire:", "ttl:"]
            .iter()
            .any(|key| trimmed.starts_with(key))
        {
            out.push_str(&format!("\nyaml {trimmed}"));
        }
    }
    out
}

#[test]
fn receiver_config_admission_matches_pinned_alertmanager_loader() {
    let webhook = |timeout: &str| {
        receiver_config(&format!(
            "  webhook_configs:\n  - url: http://x\n    timeout: {timeout}\n"
        ))
    };
    let pushover = |field: &str, value: &str| {
        receiver_config(&format!(
            "  pushover_configs:\n  - user_key: u\n    token: t\n    {field}: {value}\n"
        ))
    };
    let opsgenie = |ty: &str| {
        receiver_config(&format!(
            "  opsgenie_configs:\n  - api_key: k\n    api_url: http://x\n    responders:\n    - name: n\n      type: '{ty}'\n"
        ))
    };
    let mut inputs = Vec::new();
    for timeout in [
        "30",
        "1.5s",
        "1.9",
        "-1s",
        "-1",
        "0",
        "2m",
        "1h30m",
        "1500us",
        "30ns",
        "1d",
        "'30'",
        "9223372036854775808",
        "9223372036854775807ns",
        "0.6ns0.6ns",
        "4611686018427387904ns4611686018427387904ns",
        "9223372036854775808ns9223372036854775808ns",
        "-9223372036854775808ns",
        "100ms",
        "1.000000001s",
    ] {
        inputs.push(webhook(timeout));
    }
    for field in ["retry", "expire", "ttl"] {
        for value in ["30", "30s", "-1s", "-90s", "1.5ms", "0", "1h1m1s", "1d", "-2562047h47m16.854775808s"] {
            inputs.push(pushover(field, value));
        }
    }
    for ty in [
        "team",
        "TEAM",
        "teams",
        "user",
        "escalation",
        "schedule",
        "teamm",
        "",
        "{{ .CommonLabels.t }}",
        "{{ if eq .Status \"firing\" }}user{{ else }}team{{ end }}",
        "{{ toUpper .Status }}",
        "{{ .Status | toLower }}",
        "{{ .Status | printf \"%s\" | html }}",
        "{{ len .Alerts }}",
        "{{ range .Alerts }}{{ .Labels.a }}{{ end }}",
        "{{ safeHtml .Status }}",
        "{{ .Status ",
        "{{ if }}",
        "{{ nosuchfunc 1 }}",
        "{{ define \"x\" }}a{{ end }}team",
    ] {
        inputs.push(opsgenie(ty));
    }
    ensure_go_oracle_built().expect("build go-oracle");
    let cases: Vec<StdlibParityCase<'_>> = inputs
        .iter()
        .map(|input| StdlibParityCase {
            kind: "config",
            input,
        })
        .collect();
    let expected: Vec<String> =
        invoke_oracle("am-stdlib-parity", &cases).expect("go-oracle am-stdlib-parity");
    let mut mismatches = Vec::new();
    for (input, go) in inputs.iter().zip(expected) {
        let ours = rust_config_summary(input);
        if ours != go {
            mismatches.push(format!("{input}\n  go:   {go:?}\n  rust: {ours:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

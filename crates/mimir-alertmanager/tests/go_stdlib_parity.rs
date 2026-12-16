//! Differential tests: the receiver building blocks that port Go standard-library
//! behaviour (`net/mail`, `time.ParseDuration`, `fmt`/`text/template`, `html/template`)
//! are run against the real Go implementation on identical inputs.
//!
//! Needs a Go toolchain (`go` on PATH, `$GO`, or `/usr/local/go/bin/go`), like the other
//! conformance tests; a missing toolchain fails the test.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};

use mimir_alertmanager::config::duration;
use mimir_alertmanager::smtp_mime::parse_address_list;
use mimir_alertmanager::template::Template;

fn go_bin() -> PathBuf {
    if let Some(go) = std::env::var_os("GO") {
        return go.into();
    }
    if let Some(path) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path) {
            let candidate = dir.join("go");
            if candidate.is_file() {
                return candidate;
            }
        }
    }
    let fallback = PathBuf::from("/usr/local/go/bin/go");
    assert!(
        fallback.is_file(),
        "the Go toolchain is required for the differential receiver tests"
    );
    fallback
}

fn go_results(cases: &[(&str, String)]) -> Vec<String> {
    let input = serde_json::Value::Array(
        cases
            .iter()
            .map(|(kind, input)| serde_json::json!({"kind": kind, "input": input}))
            .collect(),
    );
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/go_oracle");
    let mut child = Command::new(go_bin())
        .args(["run", "."])
        .current_dir(&dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn go");
    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(input.to_string().as_bytes())
        .expect("write cases");
    let output = child.wait_with_output().expect("go run");
    assert!(
        output.status.success(),
        "go oracle failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("oracle output")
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
    ];
    check(
        sources.iter().map(|s| ("html", (*s).to_string())).collect(),
        |_, src| rust_template(true, src),
    );
}

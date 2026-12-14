use mimir_config::MetricRelabelConfig;
use mimir_distributor::distributor_middleware::apply_relabel_configs;
use mimir_proto::cortexpb::LabelPair;

fn lbls(pairs: &[(&str, &str)]) -> Vec<LabelPair> {
    pairs.iter().map(|(n, v)| LabelPair::from_strs(n, v)).collect()
}

fn cfg(action: &str) -> MetricRelabelConfig {
    MetricRelabelConfig {
        action: Some(action.to_string()),
        ..MetricRelabelConfig::default()
    }
}

fn run(pairs: &[(&str, &str)], c: MetricRelabelConfig) -> Option<Vec<(String, String)>> {
    apply_relabel_configs(&lbls(pairs), "t1", &[c], false).map(|v| {
        v.into_iter()
            .map(|l| {
                (
                    String::from_utf8_lossy(&l.name).into_owned(),
                    String::from_utf8_lossy(&l.value).into_owned(),
                )
            })
            .collect()
    })
}

fn kv(pairs: &[(&str, &str)]) -> Option<Vec<(String, String)>> {
    Some(pairs.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect())
}

fn srcs(names: &[&str]) -> Vec<String> {
    names.iter().map(|s| s.to_string()).collect()
}

#[test]
fn replace_expands_target_and_replacement() {
    let c = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("(.)(.*)".into()),
        target_label: Some("t_${1}".into()),
        replacement: Some("$2-${1}-$$".into()),
        ..cfg("replace")
    };
    assert_eq!(run(&[("a", "xyz")], c), kv(&[("a", "xyz"), ("t_x", "yz-x-$")]));
}

#[test]
fn replace_no_match_is_noop() {
    let c = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("foo".into()),
        target_label: Some("b".into()),
        replacement: Some("x".into()),
        ..cfg("replace")
    };
    assert_eq!(run(&[("a", "bar")], c), kv(&[("a", "bar")]));
}

#[test]
fn replace_invalid_target_is_skipped() {
    let c = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("(.*)".into()),
        target_label: Some("$1".into()),
        replacement: Some("x".into()),
        ..cfg("replace")
    };
    assert_eq!(run(&[("a", "bad-name")], c.clone()), kv(&[("a", "bad-name")]));
    let out = apply_relabel_configs(&lbls(&[("a", "bad-name")]), "t1", &[c], true).unwrap();
    let names: Vec<_> = out
        .iter()
        .map(|l| (l.name.to_vec(), l.value.to_vec()))
        .collect();
    assert_eq!(
        names,
        vec![
            (b"a".to_vec(), b"bad-name".to_vec()),
            (b"bad-name".to_vec(), b"x".to_vec())
        ]
    );
}

#[test]
fn replace_empty_replacement_deletes_label() {
    let c = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("(.*)".into()),
        target_label: Some("b".into()),
        replacement: Some("".into()),
        ..cfg("replace")
    };
    assert_eq!(run(&[("a", "1"), ("b", "2")], c), kv(&[("a", "1")]));
}

#[test]
fn replace_unmatched_group_expands_empty_and_dotall() {
    let c = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("(.*)".into()),
        target_label: Some("b".into()),
        replacement: Some("[$1][$2][${nope}]".into()),
        ..cfg("replace")
    };
    assert_eq!(
        run(&[("a", "l1\nl2")], c),
        kv(&[("a", "l1\nl2"), ("b", "[l1\nl2][][]")])
    );
}

#[test]
fn replace_named_group_and_tenant_meta_label() {
    let c = MetricRelabelConfig {
        source_labels: srcs(&["__meta_tenant_id"]),
        regex: Some("(?P<n>.*)".into()),
        target_label: Some("tenant".into()),
        replacement: Some("$n".into()),
        ..cfg("replace")
    };
    assert_eq!(run(&[("a", "1")], c), kv(&[("a", "1"), ("tenant", "t1")]));
}

#[test]
fn keep_and_drop() {
    let k = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("f.*".into()),
        ..cfg("keep")
    };
    assert!(run(&[("a", "foo")], k.clone()).is_some());
    assert!(run(&[("a", "bar")], k).is_none());
    let d = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("f.*".into()),
        ..cfg("drop")
    };
    assert!(run(&[("a", "foo")], d.clone()).is_none());
    assert!(run(&[("a", "bar")], d).is_some());
}

#[test]
fn keepequal_and_dropequal() {
    let k = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        target_label: Some("b".into()),
        ..cfg("keepequal")
    };
    assert!(run(&[("a", "1"), ("b", "1")], k.clone()).is_some());
    assert!(run(&[("a", "1"), ("b", "2")], k.clone()).is_none());
    assert!(run(&[("a", "1")], k).is_none());
    let d = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        target_label: Some("b".into()),
        ..cfg("dropequal")
    };
    assert!(run(&[("a", "1"), ("b", "1")], d.clone()).is_none());
    assert!(run(&[("a", "1"), ("b", "2")], d).is_some());
}

#[test]
fn lowercase_uppercase_ignore_regex() {
    let l = MetricRelabelConfig {
        source_labels: srcs(&["a", "b"]),
        separator: Some("-".into()),
        regex: Some("never-matches".into()),
        target_label: Some("c".into()),
        ..cfg("lowercase")
    };
    assert_eq!(
        run(&[("a", "AB"), ("b", "Cd")], l),
        kv(&[("a", "AB"), ("b", "Cd"), ("c", "ab-cd")])
    );
    let u = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("never".into()),
        target_label: Some("c".into()),
        ..cfg("uppercase")
    };
    assert_eq!(run(&[("a", "ab")], u.clone()), kv(&[("a", "ab"), ("c", "AB")]));
    assert_eq!(run(&[("c", "x")], u), kv(&[]));
}

#[test]
fn hashmod_uses_last_eight_md5_bytes() {
    let c = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        modulus: 1000,
        target_label: Some("h".into()),
        ..cfg("hashmod")
    };
    // md5("foo") = acbd18db4cc2f85cedef654fccc4a4d8 -> 0xedef654fccc4a4d8 % 1000 = 696
    assert_eq!(
        run(&[("a", "foo")], c.clone()),
        kv(&[("a", "foo"), ("h", "696")])
    );
    // md5("") = d41d8cd98f00b204e9800998ecf8427e -> 0xe9800998ecf8427e % 1000 = 958
    assert_eq!(
        run(&[("b", "x")], c),
        kv(&[("b", "x"), ("h", "958")])
    );
}

#[test]
fn labelmap_labeldrop_labelkeep() {
    let m = MetricRelabelConfig {
        regex: Some("meta_(.*)".into()),
        replacement: Some("x_$1".into()),
        ..cfg("labelmap")
    };
    assert_eq!(
        run(&[("meta_a", "1"), ("b", "2")], m),
        kv(&[("b", "2"), ("meta_a", "1"), ("x_a", "1")])
    );
    let d = MetricRelabelConfig {
        regex: Some("a.*".into()),
        ..cfg("labeldrop")
    };
    assert_eq!(run(&[("ab", "1"), ("b", "2")], d), kv(&[("b", "2")]));
    let k = MetricRelabelConfig {
        regex: Some("a.*".into()),
        ..cfg("labelkeep")
    };
    assert_eq!(run(&[("ab", "1"), ("b", "2")], k), kv(&[("ab", "1")]));
}

#[test]
fn non_utf8_labels_survive() {
    let input = vec![
        LabelPair {
            name: bytes::Bytes::from_static(b"bad\xff"),
            value: bytes::Bytes::from_static(b"v\xfe"),
        },
        LabelPair::from_strs("a", "1"),
    ];
    let c = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("(.*)".into()),
        target_label: Some("b".into()),
        replacement: Some("$1".into()),
        ..cfg("replace")
    };
    let out = apply_relabel_configs(&input, "t1", &[c], false).unwrap();
    assert_eq!(out.len(), 3);
    assert!(out
        .iter()
        .any(|l| &l.name[..] == b"bad\xff" && &l.value[..] == b"v\xfe"));
}

fn raw(name: &'static [u8], value: &'static [u8]) -> LabelPair {
    LabelPair {
        name: bytes::Bytes::from_static(name),
        value: bytes::Bytes::from_static(value),
    }
}

fn run_raw(input: Vec<LabelPair>, c: MetricRelabelConfig) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
    apply_relabel_configs(&input, "t1", &[c], false)
        .map(|v| v.into_iter().map(|l| (l.name.to_vec(), l.value.to_vec())).collect())
}

#[test]
fn perl_classes_are_ascii_only_like_go() {
    let drop_digits = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("\\d+".into()),
        ..cfg("drop")
    };
    assert!(run(&[("a", "123")], drop_digits.clone()).is_none());
    assert!(
        run(&[("a", "\u{0663}\u{0664}")], drop_digits).is_some(),
        "Arabic-Indic digits are not \\d in Go"
    );

    let keep_word = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("\\w+".into()),
        ..cfg("keep")
    };
    assert!(run(&[("a", "abc_1")], keep_word.clone()).is_some());
    assert!(run(&[("a", "\u{00e9}")], keep_word).is_none());

    let keep_not_space = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("\\S+".into()),
        ..cfg("keep")
    };
    assert!(run(&[("a", "x")], keep_not_space.clone()).is_some());
    assert!(run(&[("a", "x y")], keep_not_space).is_none());

    let class = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("[\\d\\s]+".into()),
        ..cfg("keep")
    };
    assert!(run(&[("a", "1 2")], class.clone()).is_some());
    assert!(run(&[("a", "\u{0663}")], class).is_none());

    let boundary = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some(".*\\bfoo\\b.*".into()),
        ..cfg("keep")
    };
    assert!(run(&[("a", "x foo y")], boundary.clone()).is_some());
    assert!(run(&[("a", "\u{00e9}foo")], boundary).is_some(), "\\b is ASCII-only in Go");
}

#[test]
fn invalid_utf8_bytes_match_as_replacement_runes_like_go() {
    let keep = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("(.*)".into()),
        ..cfg("keep")
    };
    assert!(run_raw(vec![raw(b"a", b"x\xffy")], keep).is_some());

    let keep_exact = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("x.y".into()),
        ..cfg("keep")
    };
    assert!(run_raw(vec![raw(b"a", b"x\xffy")], keep_exact).is_some());

    let drop_negated = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("[^a]+".into()),
        ..cfg("drop")
    };
    assert!(run_raw(vec![raw(b"a", b"\xff\xfe")], drop_negated).is_none());
}

#[test]
fn captures_expand_original_bytes_across_invalid_input() {
    let c = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("(.)(.)(.)".into()),
        target_label: Some("b".into()),
        replacement: Some("$3|$2|$1".into()),
        ..cfg("replace")
    };
    let out = run_raw(vec![raw(b"a", b"x\xffy")], c).unwrap();
    assert_eq!(
        out,
        vec![
            (b"a".to_vec(), b"x\xffy".to_vec()),
            (b"b".to_vec(), b"y|\xff|x".to_vec())
        ]
    );

    let multi = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("(.*)".into()),
        target_label: Some("b".into()),
        replacement: Some("[$1]".into()),
        ..cfg("replace")
    };
    let out = run_raw(vec![raw(b"a", b"\xe2\x82")], multi).unwrap();
    assert_eq!(out[1], (b"b".to_vec(), b"[\xe2\x82]".to_vec()));
}

#[test]
fn leading_zero_group_reference_is_a_name_not_a_number() {
    let c = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        regex: Some("(.*)".into()),
        target_label: Some("b".into()),
        replacement: Some("x${01}y${1}".into()),
        ..cfg("replace")
    };
    assert_eq!(run(&[("a", "foo")], c), kv(&[("a", "foo"), ("b", "xyfoo")]));
}

#[test]
fn case_actions_use_go_simple_rune_mapping() {
    let up = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        target_label: Some("u".into()),
        ..cfg("uppercase")
    };
    assert_eq!(
        run(&[("a", "stra\u{00df}e")], up.clone()),
        kv(&[("a", "stra\u{00df}e"), ("u", "STRA\u{00df}E")])
    );
    assert_eq!(
        run(&[("a", "\u{1f80}")], up),
        kv(&[("a", "\u{1f80}"), ("u", "\u{1f88}")])
    );
    let low = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        target_label: Some("l".into()),
        ..cfg("lowercase")
    };
    assert_eq!(
        run(&[("a", "\u{130}X")], low),
        kv(&[("a", "\u{130}X"), ("l", "ix")])
    );
    let invalid = MetricRelabelConfig {
        source_labels: srcs(&["a"]),
        target_label: Some("l".into()),
        ..cfg("lowercase")
    };
    let out = run_raw(vec![raw(b"a", b"A\xff")], invalid).unwrap();
    assert_eq!(out[1], (b"l".to_vec(), "a\u{fffd}".as_bytes().to_vec()));
}

#[test]
fn invalid_action_parameters_are_rejected_at_load() {
    let err = serde_yaml::from_str::<MetricRelabelConfig>(
        "action: hashmod\ntarget_label: h\nsource_labels: [a]\n",
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("non-zero modulus"), "{err}");
    serde_yaml::from_str::<MetricRelabelConfig>(
        "action: hashmod\nmodulus: 2\ntarget_label: h\nsource_labels: [a]\n",
    )
    .unwrap();
}

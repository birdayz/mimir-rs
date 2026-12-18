//! Perf Wave 6E tests for `EncodedLabelStrings`: label sets assembled from pre-encoded
//! `stringlabels` runs must be byte-identical to `Labels::from_sorted_slice`.
//!
//! Ported from github.com/prometheus/prometheus/model/labels/labels_stringlabels.go
//! (`encodeSize`, `labelsSize`, `New`) and labels_test.go.

use super::*;

fn strings() -> Vec<String> {
    vec![
        String::new(),
        "__name__".to_string(),
        "job".to_string(),
        "αβγ".to_string(),
        "a".repeat(254),
        "b".repeat(255),
        "c".repeat(256),
        "d".repeat(70_000),
        "up".to_string(),
        "instance".to_string(),
    ]
}

#[test]
fn encoded_runs_carry_the_stringlabels_size_prefix() {
    let strs = strings();
    let mut enc = EncodedLabelStrings::with_capacity(strs.len(), 0);
    assert!(enc.is_empty());
    for s in &strs {
        enc.push(s);
    }
    assert_eq!(enc.len(), strs.len());
    for (idx, s) in strs.iter().enumerate() {
        let mut want = Vec::new();
        encode_stringlabel_size(&mut want, s.len());
        want.extend_from_slice(s.as_bytes());
        assert_eq!(enc.encoded(idx), want.as_slice(), "string {idx}");
    }
    assert_eq!(enc.encoded(4)[0], 254);
    assert_eq!(&enc.encoded(5)[..4], &[255, 255, 0, 0]);
    assert_eq!(&enc.encoded(6)[..4], &[255, 0, 1, 0]);
    assert_eq!(&enc.encoded(7)[..4], &[255, 0x70, 0x11, 0x01]);
}

#[test]
fn labels_from_sorted_indices_matches_from_sorted_slice_bit_for_bit() {
    let strs = strings();
    let mut enc = EncodedLabelStrings::default();
    for s in &strs {
        enc.push(s);
    }
    let cases: Vec<Vec<(usize, usize)>> = vec![
        vec![],
        vec![(0, 0)],
        vec![(1, 8), (9, 3), (2, 0)],
        vec![(1, 4), (4, 5), (5, 6), (6, 7)],
        vec![(3, 3), (7, 1)],
        vec![(2, 2), (2, 2)],
    ];
    for pairs in cases {
        let slice: Vec<(&str, &str)> = pairs
            .iter()
            .map(|&(n, v)| (strs[n].as_str(), strs[v].as_str()))
            .collect();
        let want = Labels::from_sorted_slice(&slice);
        let got = enc.labels_from_sorted_indices(pairs.iter().copied());
        assert_eq!(got.as_bytes(), want.as_bytes(), "pairs {pairs:?}");
        assert_eq!(got, want);
        assert_eq!(got.hash(), want.hash());
        let round: Vec<(String, String)> = got
            .iter()
            .map(|(n, v)| (n.to_string(), v.to_string()))
            .collect();
        let expected: Vec<(String, String)> = slice
            .iter()
            .map(|(n, v)| (n.to_string(), v.to_string()))
            .collect();
        assert_eq!(round, expected);
    }
}

#[test]
fn empty_pairs_build_the_canonical_empty_label_set() {
    let mut enc = EncodedLabelStrings::with_capacity(1, 8);
    enc.push("x");
    let got = enc.labels_from_sorted_indices(std::iter::empty());
    assert!(got.is_empty());
    assert_eq!(got, Labels::empty());
    assert!(EncodedLabelStrings::default().is_empty());
}

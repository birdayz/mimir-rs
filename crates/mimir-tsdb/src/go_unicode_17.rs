//! What Go 1.27's Unicode 17 tables add to the Unicode 16 tables of `regex-syntax`.
//!
//! Generated from Go `unicode.Categories`, `unicode.Scripts` and `unicode.SimpleFold`;
//! `unicode_classes_agree_with_go` fails if either side moves to another Unicode version.

/// `(name, runes only Go has, runes only regex-syntax has)`, `None` if regex-syntax does not know
/// the name at all.
const CLASSES: &[(&str, &str, Option<&str>)] = &[
    (
        "Arabic",
        r"\x{88F}\x{FBC3}-\x{FBD2}\x{FD90}-\x{FD91}\x{FDC8}-\x{FDCE}\x{10EC5}-\x{10EC7}\x{10ED0}-\x{10ED8}\x{10EFA}-\x{10EFB}",
        Some(r""),
    ),
    (
        "Beria_Erfe",
        r"\x{16EA0}-\x{16EB8}\x{16EBB}-\x{16ED3}",
        None,
    ),
    (
        "C",
        r"",
        Some(
            r"\x{88F}\x{C5C}\x{CDC}\x{1ACF}-\x{1ADD}\x{1AE0}-\x{1AEB}\x{20C1}\x{2B96}\x{A7CE}-\x{A7CF}\x{A7D2}\x{A7D4}\x{A7F1}\x{FBC3}-\x{FBD2}\x{FD90}-\x{FD91}\x{FDC8}-\x{FDCE}\x{10940}-\x{10959}\x{10EC5}-\x{10EC7}\x{10ED0}-\x{10ED8}\x{10EFA}-\x{10EFB}\x{11B60}-\x{11B67}\x{11DB0}-\x{11DDB}\x{11DE0}-\x{11DE9}\x{16EA0}-\x{16EB8}\x{16EBB}-\x{16ED3}\x{16FF2}-\x{16FF6}\x{187F8}-\x{187FF}\x{18D09}-\x{18D1E}\x{18D80}-\x{18DF2}\x{1CCFA}-\x{1CCFC}\x{1CEBA}-\x{1CED0}\x{1CEE0}-\x{1CEF0}\x{1E6C0}-\x{1E6DE}\x{1E6E0}-\x{1E6F5}\x{1E6FE}-\x{1E6FF}\x{1F6D8}\x{1F777}-\x{1F77A}\x{1F8D0}-\x{1F8D8}\x{1FA54}-\x{1FA57}\x{1FA8A}\x{1FA8E}\x{1FAC8}\x{1FACD}\x{1FAEA}\x{1FAEF}\x{1FBFA}\x{2B73A}-\x{2B73F}\x{2CEA2}-\x{2CEAD}\x{323B0}-\x{33479}",
        ),
    ),
    (
        "Cn",
        r"",
        Some(
            r"\x{88F}\x{C5C}\x{CDC}\x{1ACF}-\x{1ADD}\x{1AE0}-\x{1AEB}\x{20C1}\x{2B96}\x{A7CE}-\x{A7CF}\x{A7D2}\x{A7D4}\x{A7F1}\x{FBC3}-\x{FBD2}\x{FD90}-\x{FD91}\x{FDC8}-\x{FDCE}\x{10940}-\x{10959}\x{10EC5}-\x{10EC7}\x{10ED0}-\x{10ED8}\x{10EFA}-\x{10EFB}\x{11B60}-\x{11B67}\x{11DB0}-\x{11DDB}\x{11DE0}-\x{11DE9}\x{16EA0}-\x{16EB8}\x{16EBB}-\x{16ED3}\x{16FF2}-\x{16FF6}\x{187F8}-\x{187FF}\x{18D09}-\x{18D1E}\x{18D80}-\x{18DF2}\x{1CCFA}-\x{1CCFC}\x{1CEBA}-\x{1CED0}\x{1CEE0}-\x{1CEF0}\x{1E6C0}-\x{1E6DE}\x{1E6E0}-\x{1E6F5}\x{1E6FE}-\x{1E6FF}\x{1F6D8}\x{1F777}-\x{1F77A}\x{1F8D0}-\x{1F8D8}\x{1FA54}-\x{1FA57}\x{1FA8A}\x{1FA8E}\x{1FAC8}\x{1FACD}\x{1FAEA}\x{1FAEF}\x{1FBFA}\x{2B73A}-\x{2B73F}\x{2CEA2}-\x{2CEAD}\x{323B0}-\x{33479}",
        ),
    ),
    (
        "Common",
        r"\x{20C1}\x{2B96}\x{1CCFA}-\x{1CCFC}\x{1CEBA}-\x{1CED0}\x{1CEE0}-\x{1CEF0}\x{1F6D8}\x{1F777}-\x{1F77A}\x{1F8D0}-\x{1F8D8}\x{1FA54}-\x{1FA57}\x{1FA8A}\x{1FA8E}\x{1FAC8}\x{1FACD}\x{1FAEA}\x{1FAEF}\x{1FBFA}",
        Some(r""),
    ),
    (
        "Han",
        r"\x{16FF2}-\x{16FF6}\x{2B73A}-\x{2B73F}\x{2CEA2}-\x{2CEAD}\x{323B0}-\x{33479}",
        Some(r""),
    ),
    (
        "Inherited",
        r"\x{1ACF}-\x{1ADD}\x{1AE0}-\x{1AEB}",
        Some(r""),
    ),
    ("Kannada", r"\x{CDC}", Some(r"")),
    (
        "L",
        r"\x{88F}\x{C5C}\x{CDC}\x{A7CE}-\x{A7CF}\x{A7D2}\x{A7D4}\x{A7F1}\x{10940}-\x{10959}\x{10EC5}-\x{10EC7}\x{11DB0}-\x{11DDB}\x{16EA0}-\x{16EB8}\x{16EBB}-\x{16ED3}\x{16FF2}-\x{16FF3}\x{187F8}-\x{187FF}\x{18D09}-\x{18D1E}\x{18D80}-\x{18DF2}\x{1E6C0}-\x{1E6DE}\x{1E6E0}-\x{1E6E2}\x{1E6E4}-\x{1E6E5}\x{1E6E7}-\x{1E6ED}\x{1E6F0}-\x{1E6F4}\x{1E6FE}-\x{1E6FF}\x{2B73A}-\x{2B73F}\x{2CEA2}-\x{2CEAD}\x{323B0}-\x{33479}",
        Some(r""),
    ),
    (
        "LC",
        r"\x{A7CE}-\x{A7CF}\x{A7D2}\x{A7D4}\x{16EA0}-\x{16EB8}\x{16EBB}-\x{16ED3}",
        Some(r"\x{295}"),
    ),
    (
        "Latin",
        r"\x{A7CE}-\x{A7CF}\x{A7D2}\x{A7D4}\x{A7F1}",
        Some(r""),
    ),
    ("Ll", r"\x{A7CF}\x{16EBB}-\x{16ED3}", Some(r"\x{295}")),
    (
        "Lm",
        r"\x{A7F1}\x{10EC5}\x{11DD9}\x{16FF2}-\x{16FF3}\x{1E6FF}",
        Some(r""),
    ),
    (
        "Lo",
        r"\x{295}\x{88F}\x{C5C}\x{CDC}\x{10940}-\x{10959}\x{10EC6}-\x{10EC7}\x{11DB0}-\x{11DD8}\x{11DDA}-\x{11DDB}\x{187F8}-\x{187FF}\x{18D09}-\x{18D1E}\x{18D80}-\x{18DF2}\x{1E6C0}-\x{1E6DE}\x{1E6E0}-\x{1E6E2}\x{1E6E4}-\x{1E6E5}\x{1E6E7}-\x{1E6ED}\x{1E6F0}-\x{1E6F4}\x{1E6FE}\x{2B73A}-\x{2B73F}\x{2CEA2}-\x{2CEAD}\x{323B0}-\x{33479}",
        Some(r""),
    ),
    (
        "Lu",
        r"\x{A7CE}\x{A7D2}\x{A7D4}\x{16EA0}-\x{16EB8}",
        Some(r""),
    ),
    (
        "M",
        r"\x{1ACF}-\x{1ADD}\x{1AE0}-\x{1AEB}\x{10EFA}-\x{10EFB}\x{11B60}-\x{11B67}\x{1E6E3}\x{1E6E6}\x{1E6EE}-\x{1E6EF}\x{1E6F5}",
        Some(r""),
    ),
    ("Mc", r"\x{11B61}\x{11B65}\x{11B67}", Some(r"")),
    (
        "Mn",
        r"\x{1ACF}-\x{1ADD}\x{1AE0}-\x{1AEB}\x{10EFA}-\x{10EFB}\x{11B60}\x{11B62}-\x{11B64}\x{11B66}\x{1E6E3}\x{1E6E6}\x{1E6EE}-\x{1E6EF}\x{1E6F5}",
        Some(r""),
    ),
    ("N", r"\x{11DE0}-\x{11DE9}\x{16FF4}-\x{16FF6}", Some(r"")),
    ("Nd", r"\x{11DE0}-\x{11DE9}", Some(r"")),
    ("Nl", r"\x{16FF4}-\x{16FF6}", Some(r"")),
    ("P", r"\x{10ED0}", Some(r"")),
    ("Po", r"\x{10ED0}", Some(r"")),
    (
        "S",
        r"\x{20C1}\x{2B96}\x{FBC3}-\x{FBD2}\x{FD90}-\x{FD91}\x{FDC8}-\x{FDCE}\x{10ED1}-\x{10ED8}\x{1CCFA}-\x{1CCFC}\x{1CEBA}-\x{1CED0}\x{1CEE0}-\x{1CEF0}\x{1F6D8}\x{1F777}-\x{1F77A}\x{1F8D0}-\x{1F8D8}\x{1FA54}-\x{1FA57}\x{1FA8A}\x{1FA8E}\x{1FAC8}\x{1FACD}\x{1FAEA}\x{1FAEF}\x{1FBFA}",
        Some(r""),
    ),
    ("Sc", r"\x{20C1}", Some(r"")),
    ("Sharada", r"\x{11B60}-\x{11B67}", Some(r"")),
    ("Sidetic", r"\x{10940}-\x{10959}", None),
    ("Sm", r"\x{1CEF0}\x{1F8D0}-\x{1F8D8}", Some(r"")),
    (
        "So",
        r"\x{2B96}\x{FBC3}-\x{FBD2}\x{FD90}-\x{FD91}\x{FDC8}-\x{FDCE}\x{10ED1}-\x{10ED8}\x{1CCFA}-\x{1CCFC}\x{1CEBA}-\x{1CED0}\x{1CEE0}-\x{1CEEF}\x{1F6D8}\x{1F777}-\x{1F77A}\x{1FA54}-\x{1FA57}\x{1FA8A}\x{1FA8E}\x{1FAC8}\x{1FACD}\x{1FAEA}\x{1FAEF}\x{1FBFA}",
        Some(r""),
    ),
    (
        "Tai_Yo",
        r"\x{1E6C0}-\x{1E6DE}\x{1E6E0}-\x{1E6F5}\x{1E6FE}-\x{1E6FF}",
        None,
    ),
    (
        "Tangut",
        r"\x{187F8}-\x{187FF}\x{18D09}-\x{18D1E}\x{18D80}-\x{18DF2}",
        Some(r""),
    ),
    ("Telugu", r"\x{C5C}", Some(r"")),
    (
        "Tolong_Siki",
        r"\x{11DB0}-\x{11DDB}\x{11DE0}-\x{11DE9}",
        None,
    ),
];

/// Case pairs missing in regex-syntax: `(first upper, last upper, distance to lower)`.
const FOLDS: [(u32, u32, u32); 4] = [
    (0xA7CE, 0xA7CE, 1),
    (0xA7D2, 0xA7D2, 1),
    (0xA7D4, 0xA7D4, 1),
    (0x16EA0, 0x16EB8, 0x1B),
];

pub(crate) fn class(name: &str) -> Option<(&'static str, Option<&'static str>)> {
    let i = CLASSES.binary_search_by_key(&name, |c| c.0).ok()?;
    Some((CLASSES[i].1, CLASSES[i].2))
}

/// The other case of `c`, if regex-syntax does not know it.
pub(crate) fn fold(c: char) -> Option<char> {
    let c = c as u32;
    fold_ranges(c, c)
        .next()
        .and_then(|(lo, _)| char::from_u32(lo))
}

/// The other cases of the runes in `lo..=hi` that regex-syntax does not know.
pub(crate) fn fold_ranges(lo: u32, hi: u32) -> impl Iterator<Item = (u32, u32)> {
    FOLDS.into_iter().flat_map(move |(first, last, d)| {
        let upper = (lo.max(first), hi.min(last));
        let lower = (lo.max(first + d), hi.min(last + d));
        [
            (upper.0 <= upper.1).then_some((upper.0 + d, upper.1 + d)),
            (lower.0 <= lower.1).then(|| (lower.0 - d, lower.1 - d)),
        ]
        .into_iter()
        .flatten()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classes_are_sorted() {
        assert!(CLASSES.windows(2).all(|w| w[0].0 < w[1].0));
    }

    #[test]
    fn folds_are_symmetric() {
        assert_eq!(fold('\u{16ea1}'), Some('\u{16ebc}'));
        assert_eq!(fold('\u{16ebc}'), Some('\u{16ea1}'));
        assert_eq!(fold('\u{a7cf}'), Some('\u{a7ce}'));
        assert_eq!(fold('a'), None);
        assert_eq!(fold('\u{16eb9}'), None);
        let all: Vec<_> = fold_ranges(0, 0x10FFFF).collect();
        assert_eq!(all.len(), 8);
    }
}

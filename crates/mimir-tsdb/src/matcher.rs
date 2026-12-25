//! Prometheus label matchers and `FastRegexMatcher`.
//!
//! Ported from github.com/prometheus/prometheus/model/labels/matcher.go
//! and github.com/prometheus/prometheus/model/labels/regexp.go.

use std::fmt;
use std::sync::Arc;

use regex::Regex;
use thiserror::Error;

use crate::labels::prom_regexp;

#[derive(Debug, Error)]
pub enum MatcherError {
    /// Go `regexp/syntax` parse error (`error parsing regexp: <code>: `<expr>``).
    #[error("{0}")]
    GoSyntax(#[from] crate::go_regexp_syntax::GoSyntaxError),
    /// A pattern Go accepts but the Rust `regex` crate cannot compile.
    #[error("invalid regex pattern {pattern:?}: {reason}")]
    InvalidRegex { pattern: String, reason: String },
}

/// Label matching operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MatchType {
    /// `=`
    Equal,
    /// `!=`
    NotEqual,
    /// `=~`
    RegexMatch,
    /// `!~`
    RegexNotMatch,
}

impl MatchType {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "!=",
            Self::RegexMatch => "=~",
            Self::RegexNotMatch => "!~",
        }
    }
}

impl fmt::Display for MatchType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A compiled Prometheus label matcher.
///
/// Missing labels in a series are represented by `""` when calling [`LabelMatcher::matches`].
#[derive(Clone, Debug)]
pub struct LabelMatcher {
    pub match_type: MatchType,
    pub name: String,
    pub value: String,
    re: Option<FastRegexMatcher>,
}

impl LabelMatcher {
    /// Creates a new `LabelMatcher`, compiling and optimizing the regex if needed.
    pub fn new(
        match_type: MatchType,
        name: impl Into<String>,
        value: impl Into<String>,
    ) -> Result<Self, MatcherError> {
        let name = name.into();
        let value = value.into();
        let re = match match_type {
            MatchType::RegexMatch | MatchType::RegexNotMatch => {
                Some(FastRegexMatcher::new(&value)?)
            }
            MatchType::Equal | MatchType::NotEqual => None,
        };
        Ok(Self {
            match_type,
            name,
            value,
            re,
        })
    }

    /// Evaluates whether this matcher matches `s` (pass `""` for missing labels).
    #[inline]
    pub fn matches(&self, s: &str) -> bool {
        match self.match_type {
            MatchType::Equal => s == self.value,
            MatchType::NotEqual => s != self.value,
            MatchType::RegexMatch => self
                .re
                .as_ref()
                .expect("regex matcher compiled")
                .is_match(s),
            MatchType::RegexNotMatch => !self
                .re
                .as_ref()
                .expect("regex matcher compiled")
                .is_match(s),
        }
    }

    /// Returns `true` if this matcher matches a missing/empty label value `""`.
    #[inline]
    pub fn matches_empty(&self) -> bool {
        self.matches("")
    }

    /// Returns the inverse matcher (`=` <-> `!=`, `=~` <-> `!~`).
    pub fn inverse(&self) -> Result<Self, MatcherError> {
        let inv = match self.match_type {
            MatchType::Equal => MatchType::NotEqual,
            MatchType::NotEqual => MatchType::Equal,
            MatchType::RegexMatch => MatchType::RegexNotMatch,
            MatchType::RegexNotMatch => MatchType::RegexMatch,
        };
        Self::new(inv, self.name.clone(), self.value.clone())
    }

    /// Returns the regex pattern string if this is a regex matcher, or `""`.
    pub fn regex_string(&self) -> &str {
        self.re.as_ref().map_or("", |r| r.regex_string())
    }

    /// Returns the finite set of exact equality values equivalent to this regex matcher,
    /// if the regex can be replaced by a small set of literals (e.g. `a(b|f)` -> `["ab", "af"]`).
    pub fn set_matches(&self) -> Option<&[String]> {
        self.re.as_ref().and_then(|r| r.set_matches())
    }

    /// Returns the required literal prefix of any matching value, if known (and empty for `=`/`!=`).
    pub fn prefix(&self) -> &str {
        self.re.as_ref().map_or("", |r| r.prefix())
    }

    /// Returns `true` if a fast-path optimization was applied to the regex matcher.
    pub fn is_regex_optimized(&self) -> bool {
        self.re.as_ref().is_some_and(|r| r.is_optimized())
    }
}

impl PartialEq for LabelMatcher {
    fn eq(&self, other: &Self) -> bool {
        self.match_type == other.match_type && self.name == other.name && self.value == other.value
    }
}

impl Eq for LabelMatcher {}

impl fmt::Display for LabelMatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if should_quote_name(&self.name) {
            write!(f, "{:?}{}{:?}", self.name, self.match_type, self.value)
        } else {
            write!(f, "{}{}{:?}", self.name, self.match_type, self.value)
        }
    }
}

fn should_quote_name(name: &str) -> bool {
    if name.is_empty() {
        return true;
    }
    for (i, c) in name.chars().enumerate() {
        let valid = c == '_'
            || c.is_ascii_lowercase()
            || c.is_ascii_uppercase()
            || (i > 0 && c.is_ascii_digit());
        if !valid {
            return true;
        }
    }
    false
}

/// Regex matcher of a [`LabelMatcher`]: a cached [`prom_regexp::FastRegexMatcher`] with its own
/// copy of the compiled regex.
#[derive(Clone, Debug)]
pub struct FastRegexMatcher {
    shared: Arc<prom_regexp::FastRegexMatcher>,
    re: Option<Regex>,
}

impl FastRegexMatcher {
    /// Compiles and optimizes `pattern` with Prometheus anchored `^(?s:<pattern>)$` semantics.
    pub fn new(pattern: &str) -> Result<Self, MatcherError> {
        let shared = prom_regexp::FastRegexMatcher::cached(pattern)?;
        Ok(Self {
            re: shared.clone_regex(),
            shared,
        })
    }

    #[inline]
    pub fn is_match(&self, s: &str) -> bool {
        self.shared.is_match_with(self.re.as_ref(), s)
    }

    #[inline]
    pub fn regex_string(&self) -> &str {
        self.shared.get_regex_string()
    }

    #[inline]
    pub fn set_matches(&self) -> Option<&[String]> {
        self.shared.set_matches.as_deref()
    }

    /// Literal prefix of every matching value, or `""` if there is none or it is case-insensitive.
    #[inline]
    pub fn prefix(&self) -> &str {
        if self.shared.case_insensitive_prefix {
            ""
        } else {
            &self.shared.prefix
        }
    }

    #[inline]
    pub fn is_optimized(&self) -> bool {
        self.shared.is_optimized()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::labels::Labels;

    #[test]
    fn empty_value_prometheus_semantics() {
        let without_foo = Labels::from_pairs([("__name__", "up"), ("job", "api")]);
        let with_foo = Labels::from_pairs([("__name__", "up"), ("foo", "bar")]);

        // foo="" matches series WITHOUT label foo
        let eq_empty = LabelMatcher::new(MatchType::Equal, "foo", "").unwrap();
        assert!(without_foo.matches(std::slice::from_ref(&eq_empty)));
        assert!(!with_foo.matches(&[eq_empty]));

        // foo!="bar" matches series WITHOUT foo
        let neq_bar = LabelMatcher::new(MatchType::NotEqual, "foo", "bar").unwrap();
        assert!(without_foo.matches(std::slice::from_ref(&neq_bar)));
        assert!(!with_foo.matches(&[neq_bar]));

        // foo=~".*" matches series WITHOUT foo
        let re_star = LabelMatcher::new(MatchType::RegexMatch, "foo", ".*").unwrap();
        assert!(without_foo.matches(std::slice::from_ref(&re_star)));
        assert!(with_foo.matches(&[re_star]));

        // foo=~".+" does NOT match series WITHOUT foo
        let re_plus = LabelMatcher::new(MatchType::RegexMatch, "foo", ".+").unwrap();
        assert!(!without_foo.matches(std::slice::from_ref(&re_plus)));
        assert!(with_foo.matches(&[re_plus]));

        // foo!~".+" matches series WITHOUT foo
        let nre_plus = LabelMatcher::new(MatchType::RegexNotMatch, "foo", ".+").unwrap();
        assert!(without_foo.matches(std::slice::from_ref(&nre_plus)));
        assert!(!with_foo.matches(&[nre_plus]));
    }

    #[test]
    fn anchored_and_multiline_and_fast_paths() {
        // Anchored: "bar" should NOT match "foobar"
        let m = LabelMatcher::new(MatchType::RegexMatch, "x", "bar").unwrap();
        assert!(m.matches("bar"));
        assert!(!m.matches("foobar"));
        assert!(!m.matches("barfoo"));
        assert_eq!(m.set_matches(), Some(&["bar".to_string()][..]));

        // DotNL: .* matches newlines
        let m_nl = LabelMatcher::new(MatchType::RegexMatch, "x", "foo.*bar").unwrap();
        assert!(m_nl.matches("foo\nbar"));
        assert!(m_nl.is_regex_optimized());
        assert_eq!(m_nl.prefix(), "foo");

        // Alternation set_matches
        let m_alt = LabelMatcher::new(MatchType::RegexMatch, "x", "a(b|f)").unwrap();
        assert!(m_alt.matches("ab"));
        assert!(m_alt.matches("af"));
        assert!(!m_alt.matches("ac"));
        assert_eq!(
            m_alt.set_matches(),
            Some(&["ab".to_string(), "af".to_string()][..])
        );

        // (?m) inside pattern must not unanchor outer \A...\z
        let m_multi = LabelMatcher::new(MatchType::RegexMatch, "x", "(?m)^bar$").unwrap();
        assert!(m_multi.matches("bar"));
        assert!(!m_multi.matches("foo\nbar"));

        // Invalid syntax must fail even with wrapper
        assert!(LabelMatcher::new(MatchType::RegexMatch, "x", "foo)(bar").is_err());
    }

    #[test]
    fn repetition_applies_to_the_last_item_like_go() {
        for (pattern, yes, no) in [
            (r".+\Q\E?", &["", "ab"][..], &[][..]),
            (r"[ab]{2}\Q\E?", &["", "ab"], &["a"]),
            (r"xa+\Q\E{2}", &["xaa", "xaaa"], &["xa", "xaxa"]),
            (r"\Qa.b\E+\Q\E?", &["a.", "a.bb"], &["", "a"]),
            (r"(?:ab)+\Q\E?c", &["c", "ababc"], &["ab", "bc"]),
            ("ba(?i)*", &["b", "baa"], &["bA", ""]),
            ("ba+(?i)?C", &["bc", "baaC"], &["Bc", "bA"]),
        ] {
            let m = LabelMatcher::new(MatchType::RegexMatch, "x", pattern).unwrap();
            for s in yes {
                assert!(m.matches(s), "{pattern} on {s:?}");
            }
            for s in no {
                assert!(!m.matches(s), "{pattern} on {s:?}");
            }
        }
    }

    #[test]
    fn alternatives_that_are_prefixes_of_each_other_do_not_panic() {
        let pattern = "(?i)42A\u{c9}|abb\u{1f680}|42\u{e9}B|abB|1bK|\u{3c3}\u{e9}\u{e9}|\u{c9}aab|\u{3c2}\u{1f680}b|\
                       kK\u{3c2}|a\\.b\u{e9}1|abB\u{3c3}|a\\.b42A|s\u{e9}\u{1f680}|\u{e9}aA|a\\.b42\u{c9}|\u{17f}abK|\
                       42ba|42K\u{3c3}|\u{3c3}1a|\u{1f680}a\\.ba\\.b|-\u{17f}B";
        let m = LabelMatcher::new(MatchType::RegexMatch, "x", pattern).unwrap();
        for s in ["ABB", "abb\u{1f680}", "abb\u{3a3}", "42BA", "-sb", "a.b42a"] {
            assert!(m.matches(s), "{s:?}");
        }
        assert!(!m.matches("abbx"));
    }

    #[test]
    fn case_insensitive_word_class_folds_inside_alternations() {
        for (pattern, yes) in [
            (r"a|(?i)\w", true),
            (r"{(?i)|\w", true),
            (r"-|(?i)\W", false),
            (r"a|(?i:\w)", true),
            (r"a|\w", false),
        ] {
            let m = LabelMatcher::new(MatchType::RegexMatch, "x", pattern).unwrap();
            for s in ["\u{17f}", "\u{212a}"] {
                assert_eq!(m.matches(s), yes, "{pattern} on {s:?}");
            }
        }
    }

    #[test]
    fn long_case_insensitive_alternations_use_simple_folding() {
        let words = ["\u{3c3}x", "k1", "\u{e9}t", "s-"];
        let values: Vec<String> = (0..20).map(|i| format!("{}{i}", words[i % 4])).collect();
        let pattern = format!("(?i){}", values.join("|"));
        let m = LabelMatcher::new(MatchType::RegexMatch, "x", pattern).unwrap();
        for s in [
            "\u{3c2}x0",
            "\u{3a3}X0",
            "\u{212a}11",
            "\u{c9}T2",
            "\u{17f}-3",
        ] {
            assert!(m.matches(s), "{s:?}");
        }
        assert!(!m.matches("\u{3c2}x1"));
    }

    #[test]
    fn fast_paths_agree_with_the_plain_regex() {
        let patterns = [
            ".*ab.*",
            ".*ab.+",
            ".+ab.*",
            ".+ab.+",
            ".*ab.?",
            ".?ab",
            "ab.*",
            "ab.+",
            ".*ab",
            ".*a.*b.*",
            ".*a.+b.*",
            "a.*b",
            "a.*b.*c",
            ".*(ab|bc).*",
            ".*(ab|bc)",
            "(ab|bc).+",
            "(a|b)(c|d)?",
            "a[bc]+",
            ".+[0-9]",
            "(ab|)",
            "a|b.*|c",
            "(?i)ab",
            "(?i)ab.*",
            "(?i).*ab",
            "(?i).*ab.*",
            "(?i)(ab|cd)",
            "(?i:a)b.*",
            "(?-s).*ab.*",
            "(?-s).+",
            "^ab$",
            ".*\u{e9}.*",
            "(?i)\u{e9}.*",
            "(?i)k.*",
            "aa|ab|ac|ad|ae|af|ag|ah|ai|aj|ak|al|am|an|ao|ap|aq",
            "aa.*|ab.*|ac.*|ad.*|ae.*|af.*|ag.*|ah.*|ai.*|aj.*|ak.*|al.*|am.*|an.*|ao.*|ap.*",
            "(?i)(aa|ab|ac|ad|ae|af|ag|ah|ai|aj|ak|al|am|an|ao|ap|aq)",
        ];
        let atoms = [
            "", "a", "b", "c", "A", "B", "ab", "\n", "1", "\u{e9}", "\u{c9}", "\u{212a}",
        ];
        for p in patterns {
            let translated = crate::go_regexp_syntax::translate_to_rust(p).unwrap();
            let want = Regex::new(&format!(r"\A(?s:{})\z", translated.pattern)).unwrap();
            let got = FastRegexMatcher::new(p).unwrap();
            for x in atoms {
                for y in atoms {
                    for z in atoms {
                        for w in atoms {
                            let s = [x, y, z, w].concat();
                            assert_eq!(got.is_match(&s), want.is_match(&s), "{p:?} on {s:?}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn random_patterns_agree_with_the_plain_regex() {
        struct Rng(u64);
        impl Rng {
            fn below(&mut self, n: usize) -> usize {
                self.0 ^= self.0 << 13;
                self.0 ^= self.0 >> 7;
                self.0 ^= self.0 << 17;
                (self.0 % n as u64) as usize
            }
            fn pick<'a>(&mut self, xs: &[&'a str]) -> &'a str {
                xs[self.below(xs.len())]
            }
        }
        fn pattern(rng: &mut Rng, depth: usize) -> String {
            let mut out = String::new();
            for _ in 0..1 + rng.below(4) {
                let atom = match rng.below(if depth == 0 { 6 } else { 8 }) {
                    0..=2 => rng
                        .pick(&["a", "b", "ab", "B", "k", "\u{e9}", "-"])
                        .to_string(),
                    3 | 4 => rng.pick(&[".*", ".+", ".?", "."]).to_string(),
                    5 => rng
                        .pick(&[
                            "[ab]", "[^a]", r"\d", r"\.", r"\Qa.\E", r"\Q\E", "^", "$", r"\b",
                        ])
                        .to_string(),
                    _ => {
                        let open = rng.pick(&["(", "(?:", "(?i:", "(?-s:"]);
                        let alts: Vec<String> = (0..1 + rng.below(3))
                            .map(|_| pattern(rng, depth - 1))
                            .collect();
                        format!("{open}{})", alts.join("|"))
                    }
                };
                out.push_str(&atom);
                if rng.below(6) == 0 {
                    out.push_str(rng.pick(&["*", "+", "?", "{0}", "{2}", "{1,2}", "+?"]));
                }
            }
            out
        }
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        let mut compiled = 0;
        for _ in 0..6_000 {
            let mut p = rng.pick(&["", "", "", "(?i)", "(?-s)"]).to_string();
            p.push_str(&pattern(&mut rng, 2));
            let Ok(translated) = crate::go_regexp_syntax::translate_to_rust(&p) else {
                assert!(FastRegexMatcher::new(&p).is_err(), "{p:?} must be rejected");
                continue;
            };
            let want = Regex::new(&format!(r"\A(?s:{})\z", translated.pattern)).unwrap();
            let got = FastRegexMatcher::new(&p).unwrap();
            compiled += 1;
            for _ in 0..80 {
                let s: String = (0..rng.below(6))
                    .map(|_| {
                        rng.pick(&[
                            "a", "b", "A", "B", "ab", "a.", "k", "K", "\u{212a}", "\u{e9}",
                            "\u{c9}", "-", "1", "\n",
                        ])
                    })
                    .collect();
                assert_eq!(got.is_match(&s), want.is_match(&s), "{p:?} on {s:?}");
                if let Some(set) = got.set_matches() {
                    assert_eq!(set.contains(&s), want.is_match(&s), "set of {p:?} on {s:?}");
                }
                if want.is_match(&s) {
                    assert!(s.starts_with(got.prefix()), "prefix of {p:?} on {s:?}");
                }
            }
        }
        assert!(compiled > 3_000, "only {compiled} patterns compiled");
    }

    #[test]
    fn case_insensitive_prefix_is_not_reported_as_literal_prefix() {
        let m = LabelMatcher::new(MatchType::RegexMatch, "x", "(?i)foo.+[0-9]").unwrap();
        assert!(m.matches("FOOa1"));
        assert_eq!(m.prefix(), "");
    }

    #[test]
    fn go_re2_parity_word_boundary_fold_anchors_empty_qe_and_unicode() {
        // F-05: ASCII word boundaries (?-u:\b) and (?-u:\B)
        let wb = FastRegexMatcher::new(r"caf\bé").unwrap();
        assert!(wb.is_match("café"));
        let wb_non_ascii = FastRegexMatcher::new(r".+\b").unwrap();
        assert!(!wb_non_ascii.is_match("é"));
        let nwb = FastRegexMatcher::new(r"caf\B.").unwrap();
        assert!(!nwb.is_match("café"));
        assert!(nwb.is_match("cafe"));

        // F-06: (?i)[\W] and (?i)[^\W] must not match/reject ASCII s/S/k/K via ſ/K folding
        let ci_nw = FastRegexMatcher::new(r"(?i)[\W]").unwrap();
        for w in ["s", "S", "k", "K", "\u{017F}", "\u{212A}"] {
            assert!(!ci_nw.is_match(w), "(?i)[\\W] must not match {w:?}");
        }
        assert!(ci_nw.is_match("-"));
        let ci_neg_nw = FastRegexMatcher::new(r"(?i)[^\W]").unwrap();
        for w in ["s", "S", "k", "K", "\u{017F}", "\u{212A}"] {
            assert!(ci_neg_nw.is_match(w), "(?i)[^\\W] must match {w:?}");
        }
        assert!(!ci_neg_nw.is_match("-"));
        let cs_nw = FastRegexMatcher::new(r"[\W]").unwrap();
        assert!(cs_nw.is_match("\u{017F}"));
        assert!(cs_nw.is_match("\u{212A}"));

        // F-07: inner anchors must never be stripped by strip_outer_anchors
        let inner_start = FastRegexMatcher::new("foo(^bar)").unwrap();
        assert!(!inner_start.is_match("foobar"));
        let inner_end = FastRegexMatcher::new("(foo$)bar").unwrap();
        assert!(!inner_end.is_match("foobar"));
        let outer_grouped = FastRegexMatcher::new("^(foo)$").unwrap();
        assert!(outer_grouped.is_match("foo"));
        assert!(!outer_grouped.is_match("foobar"));

        // F-12: empty \Q\E quantifier target, empty/dup flags, digit/dup capture names, Unicode 17 & surrogates
        let qe_plus = FastRegexMatcher::new(r"(ab)\Q\E+").unwrap();
        assert!(qe_plus.is_match("abab"));
        assert!(qe_plus.is_match("ab"));
        assert!(!qe_plus.is_match(""));
        let qe_zero = FastRegexMatcher::new(r"a\Q\E{0}").unwrap();
        assert!(qe_zero.is_match(""));
        assert!(!qe_zero.is_match("a"));

        for pat in [
            "(?)a",
            "(?ii)a",
            "(?i-i)a",
            "(?ss:a)",
            "(?P<0>a)",
            "(?<1a>a)",
            "(?P<x>a)|(?P<x>b)",
        ] {
            let m = FastRegexMatcher::new(pat).unwrap();
            assert!(m.is_match("a"), "{pat:?} should match 'a'");
        }
        assert!(!FastRegexMatcher::new("(?i-i)a").unwrap().is_match("A"));

        for pat in [
            r"\p{Beria_Erfe}",
            r"\p{Sidetic}",
            r"\p{Tai_Yo}",
            r"\p{Tolong_Siki}",
            r"\p{Cs}",
            r"\P{Cs}",
            r"[\p{Cs}]",
            r"[^\p{Cs}]",
            r"\x{D800}",
            r"[\x{D800}]",
            r"[\x{D7FF}-\x{E000}]",
        ] {
            assert!(
                FastRegexMatcher::new(pat).is_ok(),
                "pattern {pat:?} must compile"
            );
        }
        assert!(!FastRegexMatcher::new(r"\p{Cs}").unwrap().is_match("a"));
        assert!(FastRegexMatcher::new(r"\P{Cs}").unwrap().is_match("a"));
        assert!(!FastRegexMatcher::new(r"\x{D800}").unwrap().is_match("a"));

        // Go Perl \s excludes vertical tab 0x0B (\v), so \S and [\S] must match "\x0b"
        // and [^\S] must NOT match "\x0b".
        assert!(FastRegexMatcher::new(r"\S").unwrap().is_match("\x0b"));
        assert!(FastRegexMatcher::new(r"[\S]").unwrap().is_match("\x0b"));
        assert!(!FastRegexMatcher::new(r"[^\S]").unwrap().is_match("\x0b"));
        assert!(!FastRegexMatcher::new(r"\s").unwrap().is_match("\x0b"));
        assert!(!FastRegexMatcher::new(r"[\s]").unwrap().is_match("\x0b"));
        assert!(FastRegexMatcher::new(r"[^\s]").unwrap().is_match("\x0b"));
        assert!(FastRegexMatcher::new(r"[[:space:]]")
            .unwrap()
            .is_match("\x0b"));
        assert!(!FastRegexMatcher::new(r"[[:^space:]]")
            .unwrap()
            .is_match("\x0b"));
    }
}

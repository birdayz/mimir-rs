//! W7E differential test for the clone-free SharedPromLabels validity check.

use mimir_proto::compat::{PromLabels, SharedPromLabels, MAX_STRINGLABEL_LEN};

#[test]
fn has_valid_stringlabels_matches_try_valid_stringlabels() {
    let normal = SharedPromLabels::new(PromLabels::from_strings(&["__name__", "up"]));
    assert_eq!(
        normal.has_valid_stringlabels(),
        normal.try_valid_stringlabels().map(|_| ())
    );

    let oversized_value = "z".repeat(MAX_STRINGLABEL_LEN + 1);
    let oversized = SharedPromLabels::new(PromLabels::from_strings(&["k", &oversized_value]));
    assert_eq!(
        oversized.has_valid_stringlabels(),
        oversized.try_valid_stringlabels().map(|_| ())
    );
    assert_eq!(
        oversized.has_valid_stringlabels().unwrap_err(),
        "string too long to encode as label"
    );
}

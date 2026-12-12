//! Ported from github.com/grafana/mimir/pkg/util/rootqueryid/rootqueryid.go.

use std::cell::RefCell;

/// Field name used as a log field and trace span attribute.
pub const FIELD_NAME: &str = "root_query_id";

thread_local! {
    static ROOT_QUERY_ID: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// Returns a new random UUID v4 root query ID.
pub fn new() -> String {
    let mut bytes = [0u8; 16];
    rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut bytes);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15]
    )
}

/// Runs `f` with `root_query_id` attached to the current context.
pub fn with_id<R>(root_query_id: &str, f: impl FnOnce() -> R) -> R {
    ROOT_QUERY_ID.with(|ids| ids.borrow_mut().push(root_query_id.to_string()));
    struct Restore;
    impl Drop for Restore {
        fn drop(&mut self) {
            ROOT_QUERY_ID.with(|ids| {
                ids.borrow_mut().pop();
            });
        }
    }
    let _restore = Restore;
    f()
}

/// Returns the root query ID held in the current context, or an empty string.
pub fn id_from_context() -> String {
    ROOT_QUERY_ID.with(|ids| ids.borrow().last().cloned().unwrap_or_default())
}

/// Appends the root query ID to log fields when it is non-empty.
pub fn append_log_fields(mut fields: Vec<String>, root_query_id: &str) -> Vec<String> {
    if root_query_id.is_empty() {
        return fields;
    }
    fields.push(FIELD_NAME.to_string());
    fields.push(root_query_id.to_string());
    fields
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROOT_QUERY_ID: &str = "3f2b7c14-9d5a-4e61-8b0f-6a2c9d4e7f10";

    // Upstream: pkg/util/rootqueryid/rootqueryid_test.go::TestNew
    #[test]
    fn test_new() {
        let first = new();
        let second = new();
        assert_ne!(first, second);
        let bytes = first.as_bytes();
        assert_eq!(36, bytes.len());
        assert_eq!(b'-', bytes[8]);
        assert_eq!(b'-', bytes[13]);
        assert_eq!(b'4', bytes[14]);
        assert!(matches!(bytes[19], b'8' | b'9' | b'a' | b'b'));
        assert!(first.chars().all(|c| c.is_ascii_hexdigit() || c == '-'));
    }

    // Upstream: pkg/util/rootqueryid/rootqueryid_test.go::TestIDFromContext
    #[test]
    fn test_id_from_context() {
        with_id(ROOT_QUERY_ID, || {
            assert_eq!(ROOT_QUERY_ID, id_from_context());
            assert_eq!(
                vec!["existing", "1", FIELD_NAME, ROOT_QUERY_ID],
                append_log_fields(vec!["existing".into(), "1".into()], &id_from_context())
            );
        });
        assert_eq!("", id_from_context());
        assert_eq!(
            vec!["existing".to_string(), "1".to_string()],
            append_log_fields(vec!["existing".into(), "1".into()], &id_from_context())
        );
        with_id("", || {
            assert_eq!("", id_from_context());
            assert!(append_log_fields(Vec::new(), &id_from_context()).is_empty());
        });
        with_id("outer", || {
            with_id(ROOT_QUERY_ID, || {
                assert_eq!(ROOT_QUERY_ID, id_from_context());
            });
        });
    }
}

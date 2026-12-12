//! Byte-compatible encoding of TSDB meta.json files.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/block/meta.go (Meta.Write) and
//! github.com/grafana/mimir/pkg/storage/tsdb/block/block.go (DownloadMeta).
//!
//! Go's json.Encoder with SetIndent("", "\t") uses tab indentation, escapes HTML characters
//! (<, >, &) by default, and escapes U+2028/U+2029. serde_json's pretty encoder uses spaces and
//! none of those escapes, so this module normalizes its output to Go's exact bytes.

use mimir_storage::shipper::{BlockMeta, ShipperError};

/// block.MetaFilename from pkg/storage/tsdb/block/block.go.
pub const META_FILENAME: &str = "meta.json";

/// block.CompactorShardIDExternalLabel from pkg/storage/tsdb/block/meta.go.
pub const COMPACTOR_SHARD_ID_EXTERNAL_LABEL: &str = "__compactor_shard_id__";

const BS: u8 = 0x5c;
const TAB: u8 = 9;
const NEWLINE: u8 = 10;
const SPACE: u8 = 32;

const ESCAPED_AMP: &[u8] = &[BS, b'u', b'0', b'0', b'2', b'6'];
const ESCAPED_LT: &[u8] = &[BS, b'u', b'0', b'0', b'3', b'c'];
const ESCAPED_GT: &[u8] = &[BS, b'u', b'0', b'0', b'3', b'e'];
const ESCAPED_LS: &[u8] = &[BS, b'u', b'2', b'0', b'2', b'8'];
const ESCAPED_PS: &[u8] = &[BS, b'u', b'2', b'0', b'2', b'9'];

/// Encodes meta exactly like Go's block.Meta.Write:
/// json.NewEncoder(w); SetIndent("", "\t"); Encode(&meta).
pub fn encode_meta_json(meta: &BlockMeta) -> Result<Vec<u8>, ShipperError> {
    Ok(normalize_pretty_json_for_go(&serde_json::to_vec_pretty(
        meta,
    )?))
}

/// Encodes meta while preserving a non-standard Thanos source string.
///
/// block.SourceType is an open string in Go, but mimir_storage::shipper::SourceType is a closed
/// enum. The conversion path stores the raw source when parsing falls back to a Value and uses
/// this to put it back at the exact position encoding/json would have written it.
pub fn encode_meta_json_with_source(
    meta: &BlockMeta,
    source: &str,
) -> Result<Vec<u8>, ShipperError> {
    let encoded = encode_meta_json(meta)?;
    Ok(replace_json_string_value(&encoded, b"source", source)?.unwrap_or(encoded))
}

/// Applies Go encoding/json indentation and string escaping to pretty JSON.
pub(crate) fn normalize_pretty_json_for_go(pretty: &[u8]) -> Vec<u8> {
    let indented = spaces_to_tabs(pretty);
    go_json_string_escapes(&indented)
}

/// serde_json uses two spaces per indentation level; encoding/json with SetIndent("", "\t")
/// uses one tab per level. Literal newlines only occur outside JSON strings, so line starts are
/// always structural whitespace.
fn spaces_to_tabs(encoded: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(encoded.len());
    for line in encoded.split_inclusive(|&b| b == NEWLINE) {
        let spaces = line.iter().take_while(|&&b| b == SPACE).count();
        out.extend(std::iter::repeat_n(TAB, spaces / 2));
        out.extend_from_slice(&line[spaces..]);
    }
    out
}

/// Reproduces encoding/json's appendString escapes for bytes inside JSON string literals.
/// Existing backslash escapes are copied verbatim; HTML and U+2028/U+2029 escapes are added.
fn go_json_string_escapes(encoded: &[u8]) -> Vec<u8> {
    let mut out = go_json_string_escapes_only(encoded);
    out.push(NEWLINE);
    out
}

fn go_json_string_escapes_only(encoded: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(encoded.len() + 1);
    let mut in_string = false;
    let mut escaped = false;
    let mut i = 0;
    while i < encoded.len() {
        let b = encoded[i];
        if !in_string {
            out.push(b);
            if b == b'"' {
                in_string = true;
            }
            i += 1;
            continue;
        }
        if escaped {
            out.push(b);
            escaped = false;
            i += 1;
            continue;
        }
        match b {
            BS => {
                out.push(b);
                escaped = true;
                i += 1;
            }
            b'"' => {
                out.push(b);
                in_string = false;
                i += 1;
            }
            b'&' => {
                out.extend_from_slice(ESCAPED_AMP);
                i += 1;
            }
            b'<' => {
                out.extend_from_slice(ESCAPED_LT);
                i += 1;
            }
            b'>' => {
                out.extend_from_slice(ESCAPED_GT);
                i += 1;
            }
            0xE2 if encoded.get(i..i + 3) == Some("\u{2028}".as_bytes()) => {
                out.extend_from_slice(ESCAPED_LS);
                i += 3;
            }
            0xE2 if encoded.get(i..i + 3) == Some("\u{2029}".as_bytes()) => {
                out.extend_from_slice(ESCAPED_PS);
                i += 3;
            }
            _ => {
                out.push(b);
                i += 1;
            }
        }
    }
    out
}

fn go_json_string_literal(s: &str) -> Result<Vec<u8>, ShipperError> {
    let compact = serde_json::to_vec(s)?;
    Ok(go_json_string_escapes_only(&compact))
}

fn rfind(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .rposition(|window| window == needle)
}

/// Replaces the value of a known string field in an already Go-formatted meta.json.
fn replace_json_string_value(
    encoded: &[u8],
    key: &[u8],
    value: &str,
) -> Result<Option<Vec<u8>>, ShipperError> {
    let mut key_pattern = Vec::with_capacity(key.len() + 5);
    key_pattern.push(b'"');
    key_pattern.extend_from_slice(key);
    key_pattern.extend_from_slice(b"\": ");
    let Some(key_pos) = rfind(encoded, &key_pattern) else {
        return Ok(None);
    };
    let value_start = key_pos + key_pattern.len();
    if encoded.get(value_start) != Some(&b'"') {
        return Ok(None);
    }
    let mut i = value_start + 1;
    while i < encoded.len() {
        match encoded[i] {
            BS => i += 2,
            b'"' => break,
            _ => i += 1,
        }
    }
    if i >= encoded.len() {
        return Ok(None);
    }
    let value_end = i + 1;
    let literal = go_json_string_literal(value)?;
    let mut out = Vec::with_capacity(encoded.len() - (value_end - value_start) + literal.len());
    out.extend_from_slice(&encoded[..value_start]);
    out.extend_from_slice(&literal);
    out.extend_from_slice(&encoded[value_end..]);
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_html_escape_order() {
        let input = format!("a<&>{}", char::from_u32(0x2028).unwrap());
        let mut expected = b"\"a".to_vec();
        expected.extend_from_slice(ESCAPED_LT);
        expected.extend_from_slice(ESCAPED_AMP);
        expected.extend_from_slice(ESCAPED_GT);
        expected.extend_from_slice(ESCAPED_LS);
        expected.push(b'"');
        assert_eq!(
            escape_json_string_go(&input),
            String::from_utf8(expected).unwrap()
        );
    }

    fn escape_json_string_go(s: &str) -> String {
        let doc = serde_json::to_vec(s).unwrap_or_default();
        let escaped = go_json_string_escapes(&doc);
        String::from_utf8(escaped[..escaped.len() - 1].to_vec()).unwrap_or_default()
    }
}

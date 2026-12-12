//! Query-shard label encoding and matcher extraction.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/sharding/label.go

use std::fmt;

use mimir_tsdb::labels::{Label, Labels};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

/// Reserved label referencing a shard on the read path.
pub const SHARD_LABEL: &str = "__query_shard__";
/// Alias kept for callers that use the Go constant name.
#[allow(non_upper_case_globals)]
pub const ShardLabel: &str = SHARD_LABEL;

/// Holds information about the configured query shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ShardSelector {
    pub shard_index: u64,
    pub shard_count: u64,
}

impl ShardSelector {
    pub const fn new(shard_index: u64, shard_count: u64) -> Self {
        Self {
            shard_index,
            shard_count,
        }
    }

    /// Returns the label value to use to select this shard.
    pub fn label_value(&self) -> String {
        format_shard_id_label_value(self.shard_index, self.shard_count)
    }

    /// Returns the reserved label for this shard.
    pub fn label(&self) -> Label {
        Label::new(SHARD_LABEL, self.label_value())
    }

    /// Converts this shard selector to an equality matcher.
    pub fn matcher(&self) -> Result<LabelMatcher, String> {
        LabelMatcher::new(MatchType::Equal, SHARD_LABEL, self.label_value())
            .map_err(|e| e.to_string())
    }
}

/// Error returned when a shard label value cannot be parsed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseShardError(pub String);

impl fmt::Display for ParseShardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ParseShardError {}

/// Formats a 0-based shard ID using the 1-based Go representation.
pub fn format_shard_id_label_value(shard_id: u64, shard_count: u64) -> String {
    format!("{}_of_{}", shard_id.wrapping_add(1), shard_count)
}

/// Parses a shard label value into its original 0-based shard index and count.
pub fn parse_shard_id_label_value(val: &str) -> Result<(u64, u64), ParseShardError> {
    // If parsing fails, do not consider this block fully included in successors.
    let matches: Vec<&str> = val.split('_').collect();
    if matches.len() != 3 || matches[1] != "of" {
        return Err(ParseShardError(format!("invalid shard ID: {val:?}")));
    }

    let index: u64 = matches[0]
        .parse()
        .map_err(|e| ParseShardError(format!("invalid shard ID: {val:?}: {e}")))?;
    let count: u64 = matches[2]
        .parse()
        .map_err(|e| ParseShardError(format!("invalid shard ID: {val:?}: {e}")))?;

    if index == 0 || count == 0 || index > count {
        return Err(ParseShardError(format!("invalid shard ID: {val:?}")));
    }

    Ok((index - 1, count))
}

/// Extracts a shard selector and its index from a matcher list.
///
/// Returns `Ok(None)` when no query-shard equality matcher is present.
pub fn shard_from_matchers(
    matchers: &[LabelMatcher],
) -> Result<Option<(ShardSelector, usize)>, ParseShardError> {
    for (i, matcher) in matchers.iter().enumerate() {
        if matcher.name == SHARD_LABEL && matcher.match_type == MatchType::Equal {
            let (shard_index, shard_count) = parse_shard_id_label_value(&matcher.value)?;
            return Ok(Some((ShardSelector::new(shard_index, shard_count), i)));
        }
    }
    Ok(None)
}

/// Removes the query-shard matcher, returning the shard and remaining matchers.
///
/// On a parse error the input matchers are returned unchanged together with
/// the error, matching the Go implementation.
pub fn remove_shard_from_matchers(
    matchers: &[LabelMatcher],
) -> Result<(Option<ShardSelector>, Vec<LabelMatcher>), ParseShardError> {
    let Some((shard, idx)) = shard_from_matchers(matchers)? else {
        return Ok((None, matchers.to_vec()));
    };

    let mut filtered = Vec::with_capacity(matchers.len() - 1);
    filtered.extend_from_slice(&matchers[..idx]);
    filtered.extend_from_slice(&matchers[idx + 1..]);
    Ok((Some(shard), filtered))
}

/// Convenience overload accepting and returning owned matchers.
pub fn remove_shard_from_owned_matchers(
    matchers: Vec<LabelMatcher>,
) -> Result<(Option<ShardSelector>, Vec<LabelMatcher>), ParseShardError> {
    remove_shard_from_matchers(&matchers)
}

/// Returns the labels with the query-shard label appended (helper used by callers).
pub fn labels_with_shard(labels: &Labels, shard: &ShardSelector) -> Labels {
    let mut pairs: Vec<(&str, &str)> = labels.iter().collect();
    let shard_value = shard.label_value();
    pairs.push((SHARD_LABEL, shard_value.as_str()));
    Labels::from_pairs(pairs)
}

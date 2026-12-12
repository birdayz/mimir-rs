//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/index/sparse_postings.go.

use std::collections::{BTreeMap, HashMap};

use super::encoding::{Decbuf, DecbufFactory, CRC32_SIZE};
use super::sparse_pb;
use super::IndexError;

/// Sampled offsets within the postings offset table for one label name.
///
/// The first and last values are always retained; intermediate entries are
/// sampled every `sparse_sample_factor` values.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SparseTableOffsetsForLabel {
    pub sparse_table_offsets: Vec<TableOffsetForLabelValue>,
    /// Last value's posting list end offset, relative to the index file.
    pub last_val_offset: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableOffsetForLabelValue {
    pub value: String,
    /// Offset of this entry in the postings offset table in the index-header.
    pub offset: usize,
}

impl SparseTableOffsetsForLabel {
    pub fn num_offsets(&self) -> usize {
        self.sparse_table_offsets.len()
    }

    pub fn value(&self, i: usize) -> &str {
        &self.sparse_table_offsets[i].value
    }

    pub fn table_offset(&self, i: usize) -> usize {
        self.sparse_table_offsets[i].offset
    }

    pub fn append_offset(&mut self, value: String, table_off: i64) -> Result<(), IndexError> {
        let offset = usize::try_from(table_off).map_err(|_| IndexError::InvalidSize)?;
        self.sparse_table_offsets
            .push(TableOffsetForLabelValue { value, offset });
        Ok(())
    }

    pub fn last_val_offset(&self) -> i64 {
        self.last_val_offset
    }

    pub fn set_last_val_offset(&mut self, offset: i64) {
        self.last_val_offset = offset;
    }

    /// Returns the first sampled offset that may contain the prefix and the
    /// first sampled offset after the matching range.
    ///
    /// Mirrors Go's `labelValuePrefixOffsets`.
    pub fn label_value_prefix_offsets(&self, prefix: &str) -> (usize, usize, bool) {
        // Find the first offset that is greater or equal to the value.
        let mut start = lower_bound(self, prefix);
        let num_offsets = self.num_offsets();
        if start == num_offsets {
            return (0, 0, false);
        }

        // We always include the last value in the sampled offsets, and given
        // that prefix is always less or equal than the value, we can conclude
        // that there are no values with this prefix.
        if start == 0 {
            let first = self.value(0);
            if prefix < first && !first.starts_with(prefix) {
                return (0, 0, false);
            }
        }

        // Values in the previous sampled offset may also have the prefix.
        if start > 0 && self.value(start) != prefix {
            start -= 1;
        }

        // Find the first offset after the prefix range.
        let mut end = start;
        while end < num_offsets {
            let value = self.value(end);
            if prefix < value && !value.starts_with(prefix) {
                break;
            }
            end += 1;
        }
        (start, end, true)
    }
}

/// Builds the sampled in-memory postings offset table.
///
/// Reads the table starting at `table_offset` and records every
/// `sparse_sample_factor`-th entry, plus the first and last entry for every
/// label name. `postings_list_end` is only used for the final label's
/// `LastValOffset`, matching the upstream TOC-based estimate.
pub fn sparse_values_from_postings_offsets_table(
    decbuf_factory: &dyn DecbufFactory,
    table_offset: usize,
    postings_list_end: u64,
    sparse_sample_factor: usize,
    do_checksum: bool,
) -> Result<HashMap<String, SparseTableOffsetsForLabel>, IndexError> {
    if sparse_sample_factor == 0 {
        return Err(IndexError::SparseSamplingRateNotSet);
    }
    let mut decbuf = if do_checksum {
        let table = super::encoding::Crc32Table::castagnoli();
        decbuf_factory.new_decbuf_at_checked(table_offset, Some(&table))
    } else {
        decbuf_factory.new_decbuf_at_unchecked(table_offset)
    };

    let result = sparse_values_from_decbuf(&mut decbuf, postings_list_end, sparse_sample_factor);
    let close_result = decbuf.close();
    match (result, close_result) {
        (Err(err), _) => Err(err),
        (Ok(_), Err(err)) => Err(IndexError::from(err)),
        (Ok(map), Ok(())) => Ok(map),
    }
}

fn sparse_values_from_decbuf(
    decbuf: &mut Decbuf,
    postings_list_end: u64,
    sparse_sample_factor: usize,
) -> Result<HashMap<String, SparseTableOffsetsForLabel>, IndexError> {
    if let Some(err) = decbuf.err() {
        return Err(IndexError::other(format!(
            "init postings offsets table decoding buffer: {err}"
        )));
    }

    let mut sparse: HashMap<String, SparseTableOffsetsForLabel> = HashMap::new();
    let mut remaining_count = decbuf.be32();
    let mut current_name = String::new();
    let mut values_for_current_key = 0usize;
    let mut last_entry_offset_in_table: Option<usize> = None;

    while decbuf.err().is_none() && remaining_count > 0 {
        let last_name = current_name.clone();
        let offset_in_table = decbuf.offset();
        let key_count = decbuf.uvarint() as u64;

        // The Postings offset table takes only 2 keys per entry (name and value of label).
        if key_count != 2 {
            return Err(IndexError::UnexpectedKeyCount(key_count));
        }

        // Only valid until the next read from decbuf.
        let unsafe_name = decbuf.unsafe_uvarint_bytes().map(<[u8]>::to_vec);
        let new_label = match unsafe_name.as_deref() {
            Some(name) => sparse.is_empty() || last_name.as_bytes() != name,
            None => false,
        };

        if new_label {
            let name_bytes = unsafe_name.ok_or(IndexError::InvalidSize)?;
            let new_name = String::from_utf8(name_bytes).map_err(|_| IndexError::InvalidUtf8)?;

            if let Some(last_entry) = last_entry_offset_in_table.take() {
                // We haven't recorded the last offset for the last value of
                // the previous name. Go back and read it.
                let new_value_offset_in_table = decbuf.offset();
                decbuf.reset_at(last_entry);
                decbuf.uvarint(); // Skip the key count.
                decbuf.skip_uvarint_bytes(); // Skip the name.
                let value = decbuf.uvarint_str();
                if let Some(entry) = sparse.get_mut(&last_name) {
                    entry.append_offset(value, last_entry as i64)?;
                }
                // Skip ahead to where we were before ResetAt.
                let skip = new_value_offset_in_table.saturating_sub(decbuf.offset());
                decbuf.skip(skip);
            }

            current_name = new_name.clone();
            sparse.insert(new_name, SparseTableOffsetsForLabel::default());
            values_for_current_key = 0;
        }

        // Retain every 1-in-sparseSampleFactor entries, starting with the first.
        if values_for_current_key.is_multiple_of(sparse_sample_factor) {
            let value = decbuf.uvarint_str();
            let off = decbuf.uvarint64();
            if let Some(entry) = sparse.get_mut(&current_name) {
                entry.append_offset(value, offset_in_table as i64)?;
            }

            if last_name != current_name {
                if let Some(last) = sparse.get_mut(&last_name) {
                    last.last_val_offset = (off as i64).wrapping_sub(CRC32_SIZE as i64);
                }
            }

            // If the current value is the last one for this name, we don't
            // need to record it again.
            last_entry_offset_in_table = None;
        } else {
            // Record position and come back if this turns out to be the last
            // value for the name.
            last_entry_offset_in_table = Some(offset_in_table);

            // Skip over the value and offset.
            decbuf.skip_uvarint_bytes();
            decbuf.uvarint64();
        }

        values_for_current_key += 1;
        remaining_count -= 1;
    }

    if let Some(last_entry) = last_entry_offset_in_table {
        // Record the last offset for the last value of the last key.
        decbuf.reset_at(last_entry);
        decbuf.uvarint(); // Skip key count.
        decbuf.skip_uvarint_bytes(); // Skip key.
        let value = decbuf.uvarint_str();
        if let Some(entry) = sparse.get_mut(&current_name) {
            entry.append_offset(value, last_entry as i64)?;
        }
    }

    if let Some(err) = decbuf.err() {
        return Err(IndexError::other(format!(
            "read sparsePostingsOffsets table: {err}"
        )));
    }

    if let Some(last) = sparse.get_mut(&current_name) {
        // In case LastValOffset is unknown as we don't have next posting
        // anymore. Guess from the index table of contents; in worst case we
        // overfetch a few bytes.
        last.last_val_offset = (postings_list_end as i64).wrapping_sub(CRC32_SIZE as i64);
    }

    Ok(sparse)
}

/// Converts the in-memory sampled table to its protobuf representation.
pub fn sparse_postings_offsets_table_to_proto(
    sparse_postings_offsets: &HashMap<String, SparseTableOffsetsForLabel>,
    sparse_sample_factor: usize,
) -> sparse_pb::PostingOffsetTable {
    let mut postings = BTreeMap::new();
    for (label_name, offsets) in sparse_postings_offsets {
        let mut offsets_proto = Vec::with_capacity(offsets.num_offsets());
        for i in 0..offsets.num_offsets() {
            offsets_proto.push(sparse_pb::PostingOffset {
                value: offsets.value(i).to_string(),
                table_off: offsets.table_offset(i) as i64,
            });
        }
        postings.insert(
            label_name.clone(),
            sparse_pb::PostingValueOffsets {
                offsets: offsets_proto,
                last_val_offset: offsets.last_val_offset,
            },
        );
    }

    sparse_pb::PostingOffsetTable {
        postings,
        posting_offset_in_memory_sampling: sparse_sample_factor as i64,
    }
}

/// Converts the protobuf representation to the in-memory sampled table,
/// downsampling to `sparse_sample_factor` when necessary.
pub fn sparse_postings_offsets_table_from_proto(
    proto: &sparse_pb::PostingOffsetTable,
    sparse_sample_factor: usize,
) -> Result<HashMap<String, SparseTableOffsetsForLabel>, IndexError> {
    let proto_sample_factor = usize::try_from(proto.posting_offset_in_memory_sampling)
        .map_err(|_| IndexError::SparseSamplingRateIncompatible)?;
    if proto_sample_factor == 0 {
        return Err(IndexError::SparseSamplingRateNotSet);
    }
    if proto_sample_factor > sparse_sample_factor {
        return Err(IndexError::SparseSamplingRateExceeds);
    }

    // If the sampling rate in the sparse index-header is lower (more
    // frequent) than configured, downsample to the configured rate.
    let step = step_size(proto_sample_factor, sparse_sample_factor)
        .ok_or(IndexError::SparseSamplingRateIncompatible)?;

    let mut sparse_postings_offsets = HashMap::with_capacity(proto.postings.len());
    for (name, s_offsets) in &proto.postings {
        let olen = s_offsets.offsets.len();
        let mut downsampled_len = olen.div_ceil(step);
        if olen > 1 && downsampled_len == 1 {
            downsampled_len += 1;
        }

        let mut offsets = SparseTableOffsetsForLabel {
            sparse_table_offsets: Vec::with_capacity(downsampled_len),
            last_val_offset: s_offsets.last_val_offset,
        };

        // Every step-th entry, except the last, which is always the last entry
        // of the full-resolution table.
        let src_idx = |k: usize| {
            if k == downsampled_len - 1 {
                olen - 1
            } else {
                k * step
            }
        };

        for k in 0..downsampled_len {
            let p = &s_offsets.offsets[src_idx(k)];
            offsets.append_offset(p.value.clone(), p.table_off)?;
        }
        sparse_postings_offsets.insert(name.clone(), offsets);
    }
    Ok(sparse_postings_offsets)
}

pub fn step_size(cur: usize, tgt: usize) -> Option<usize> {
    if cur > tgt || cur == 0 || tgt == 0 || !tgt.is_multiple_of(cur) {
        return None;
    }
    Some(tgt / cur)
}

fn lower_bound(e: &SparseTableOffsetsForLabel, value: &str) -> usize {
    let mut left = 0usize;
    let mut right = e.num_offsets();
    while left < right {
        let mid = left + (right - left) / 2;
        if e.value(mid) < value {
            left = mid + 1;
        } else {
            right = mid;
        }
    }
    left
}

#[cfg(test)]
mod tests {
    use super::*;

    // Upstream: pkg/storage/indexheader/index/sparse_postings_test.go::TestSparsePostingsOffsetsTableFromProto
    #[test]
    fn test_sparse_postings_offsets_table_from_proto() {
        let test_cases = [
            (
                "downsample_noop_proto_has_equal_sampling_rate",
                100,
                32,
                32,
                Some(100),
            ),
            ("downsample_noop_preserve", 1, 32, 16, Some(1)),
            (
                "downsample_noop_retain_first_and_last_posting",
                2,
                32,
                16,
                Some(2),
            ),
            (
                "downsample_noop_retain_first_and_last_posting_larger_sampling_rates_ratio",
                2,
                32,
                8,
                Some(2),
            ),
            ("downsample_short_offsets", 2, 32, 16, Some(2)),
            ("downsample_noop_short_offsets", 1, 32, 16, Some(1)),
            (
                "downsample_proto_has_divisible_sampling_rate",
                100,
                32,
                16,
                Some(50),
            ),
            (
                "cannot_downsample_proto_has_no_sampling_rate",
                100,
                32,
                0,
                None,
            ),
            (
                "cannot_upsample_proto_has_less_frequent_sampling_rate",
                100,
                32,
                64,
                None,
            ),
            (
                "cannot_downsample_proto_has_non_divisible_sampling_rate",
                100,
                32,
                10,
                None,
            ),
            (
                "downsample_sampling_rates_ratio_does_not_divide_offsets",
                33,
                32,
                16,
                Some(17),
            ),
            (
                "downsample_sampling_rates_ratio_exceeds_offset_len",
                10,
                1024,
                8,
                Some(2),
            ),
            (
                "downsample_sampling_rates_ratio_equals_offset_len",
                100,
                100,
                1,
                Some(2),
            ),
        ];

        for (name, existing_offsets_len, in_mem_rate, proto_rate, expected) in test_cases {
            let mut postings = BTreeMap::new();
            postings.insert(
                "__name__".to_string(),
                sparse_pb::PostingValueOffsets {
                    offsets: create_postings_offsets_proto(existing_offsets_len),
                    last_val_offset: 12345,
                },
            );
            let proto = sparse_pb::PostingOffsetTable {
                postings,
                posting_offset_in_memory_sampling: proto_rate,
            };
            let result = sparse_postings_offsets_table_from_proto(&proto, in_mem_rate);
            match expected {
                Some(expected_len) => {
                    let sparse = result.unwrap();
                    let offsets = &sparse["__name__"];
                    assert_eq!(expected_len, offsets.num_offsets(), "{name}");
                    assert_eq!(12345, offsets.last_val_offset(), "{name}");
                    assert_eq!(
                        (existing_offsets_len - 1).to_string(),
                        offsets.value(offsets.num_offsets() - 1),
                        "{name}"
                    );
                }
                None => assert!(result.is_err(), "{name}"),
            }
        }
    }

    fn create_postings_offsets_proto(n: usize) -> Vec<sparse_pb::PostingOffset> {
        (0..n)
            .map(|i| sparse_pb::PostingOffset {
                value: i.to_string(),
                table_off: i as i64,
            })
            .collect()
    }

    // Upstream: pkg/storage/indexheader/index/sparse_postings_test.go::TestSparsePostingsOffsetsForLabelValuePrefix
    #[test]
    fn test_sparse_postings_offsets_for_label_value_prefix() {
        let test_cases = [
            (
                "prefix not found",
                vec!["010", "019", "030", "031"],
                "a",
                false,
                0,
                0,
            ),
            (
                "prefix matches only one sampled offset",
                vec!["010", "019", "030", "031"],
                "02",
                true,
                1,
                2,
            ),
            (
                "prefix matches all SparseTableOffsets",
                vec!["010", "019", "030", "031"],
                "0",
                true,
                0,
                4,
            ),
            (
                "prefix matches only last offset",
                vec!["010", "019", "030", "031"],
                "031",
                true,
                3,
                4,
            ),
            (
                "prefix matches multiple SparseTableOffsets",
                vec!["010", "019", "020", "030", "031"],
                "02",
                true,
                1,
                3,
            ),
            (
                "prefix matches only first offset",
                vec!["010", "019", "020", "030", "031"],
                "015",
                true,
                0,
                1,
            ),
        ];

        for (name, values, prefix, expected_found, expected_start, expected_end) in test_cases {
            let offsets = SparseTableOffsetsForLabel {
                sparse_table_offsets: values
                    .into_iter()
                    .map(|value| TableOffsetForLabelValue {
                        value: value.to_string(),
                        offset: 0,
                    })
                    .collect(),
                last_val_offset: 0,
            };
            let (start, end, found) = offsets.label_value_prefix_offsets(prefix);
            assert_eq!(expected_start, start, "{name}");
            assert_eq!(expected_end, end, "{name}");
            assert_eq!(expected_found, found, "{name}");
        }
    }

    #[test]
    fn step_size_matches_go_rules() {
        assert_eq!(Some(1), step_size(32, 32));
        assert_eq!(Some(2), step_size(16, 32));
        assert_eq!(None, step_size(64, 32));
        assert_eq!(None, step_size(0, 32));
        assert_eq!(None, step_size(10, 32));
    }
}

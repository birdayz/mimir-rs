//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/index/postings.go.

use std::collections::HashMap;
use std::sync::Arc;

use super::encoding::{Decbuf, DecbufFactory, EncodingError, CRC32_SIZE};
use super::sparse_postings::SparseTableOffsetsForLabel;
use super::{IndexError, Range, INDEX_FORMAT_V2};

/// Label value and byte range of its posting list.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct PostingListOffset {
    pub label_value: String,
    pub off: Range,
}

pub const POSTING_LENGTH_FIELD_SIZE: i64 = 4;

/// CheckContextEveryNIterations is used in some tight loops to check if the context is done.
pub const CHECK_CONTEXT_EVERY_N_ITERATIONS: usize = 1024;

/// PostingsOffsetsTable is the read interface over the postings offset table.
pub trait PostingsOffsetsTable: Send + Sync {
    /// IsRemote flags if the Postings Offset table is accessed via a bucket reader
    /// or other remote storage which may introduce extra read latency.
    fn is_remote(&self) -> bool;

    /// PostingsOffset returns the byte range of the postings section for the label with the given name and value.
    /// The Start is inclusive and is the byte offset of the number_of_entries field of a posting list.
    /// The End is exclusive and is typically the byte offset of the CRC32 field.
    /// The End might be bigger than the actual posting ending, but not larger than the whole index file.
    fn postings_offset(&self, name: &str, value: &str) -> Result<(Range, bool), IndexError>;

    /// LabelValuesOffsets returns all postings lists for the label named name that match filter and have the prefix provided.
    /// The ranges of each posting list are the same as returned by PostingsOffset.
    /// The returned label values are sorted lexicographically (which the same as sorted by posting offset).
    fn label_values_offsets(
        &self,
        name: &str,
        prefix: &str,
        filter: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<Vec<PostingListOffset>, IndexError>;

    /// Context-aware variant used by the async index-header readers.
    ///
    /// The cancellation callback is checked every
    /// `CHECK_CONTEXT_EVERY_N_ITERATIONS` entries, matching upstream's
    /// `ctx.Err()` check.
    fn label_values_offsets_with_context(
        &self,
        is_cancelled: &dyn Fn() -> bool,
        name: &str,
        prefix: &str,
        filter: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<Vec<PostingListOffset>, IndexError> {
        let _ = is_cancelled;
        self.label_values_offsets(name, prefix, filter)
    }

    /// LabelNames returns a sorted list of all label names in this table.
    fn label_names(&self) -> Result<Vec<String>, IndexError>;

    /// PostingsOffsetsInMemSampling returns the inverse of the fraction of postings held in memory.
    /// A lower value indicates postings are sampled more frequently.
    fn postings_offsets_in_mem_sampling(&self) -> usize;

    /// Sampled in-memory postings offsets, when available.
    fn sparse_postings_offsets(&self) -> Option<HashMap<String, SparseTableOffsetsForLabel>> {
        None
    }
}

/// NewPostingsOffsetsTableReader creates a reader for the requested index format.
pub fn new_postings_offsets_table_reader(
    index_version: i32,
    decbuf_factory: Arc<dyn DecbufFactory>,
    table_offset: usize,
    sparse_postings_offsets: HashMap<String, SparseTableOffsetsForLabel>,
    sparse_sample_factor: usize,
) -> Result<Arc<dyn PostingsOffsetsTable>, IndexError> {
    match index_version {
        INDEX_FORMAT_V2 => Ok(Arc::new(PostingsOffsetsTableV2 {
            is_remote: decbuf_factory.is_remote(),
            decbuf_factory,
            table_offset,
            sparse_postings_offsets,
            sparse_sample_factor,
        })),
        _ => Err(IndexError::UnknownIndexVersion(index_version)),
    }
}

/// PostingsOffsetsTableV2 reads the postings offset table from an index-header.
pub struct PostingsOffsetsTableV2 {
    /// Map of LabelName to a list of some LabelValues's position in the offset table.
    /// The first and last values for each name are always present,
    /// we keep only 1/SparseSampleFactor of the rest.
    pub sparse_postings_offsets: HashMap<String, SparseTableOffsetsForLabel>,

    pub sparse_sample_factor: usize,

    is_remote: bool,
    decbuf_factory: Arc<dyn DecbufFactory>,
    table_offset: usize,
}

impl PostingsOffsetsTableV2 {
    fn sparse_offsets_for(&self, name: &str) -> Option<&SparseTableOffsetsForLabel> {
        self.sparse_postings_offsets.get(name)
    }
}

impl PostingsOffsetsTable for PostingsOffsetsTableV2 {
    fn is_remote(&self) -> bool {
        self.is_remote
    }

    fn postings_offset(&self, name: &str, value: &str) -> Result<(Range, bool), IndexError> {
        let Some(e) = self.sparse_offsets_for(name) else {
            return Ok((Range::default(), false));
        };

        if e.num_offsets() == 0 {
            return Ok((Range::default(), false));
        }

        if value < e.value(0) {
            // The desired value sorts before the first known value.
            return Ok((Range::default(), false));
        }

        let mut i = lower_bound_value(e, value);

        if i == e.num_offsets() {
            // The desired value sorts after the last known value.
            return Ok((Range::default(), false));
        }

        if i > 0 && e.value(i) != value {
            // Need to look from previous entry.
            i -= 1;
        }

        let mut d = if self.is_remote() {
            let section_end_offset = if i + 2 < e.num_offsets() {
                // In order to correctly set Range.End, we need to read the next entry beyond the one we are looking for.
                // In the worst case where the value is found right before the next (i+1'th) sparse table offset,
                // we need to read the entry that starts at the i+1'th offset. To account for this, we create the reader up to the i+2'th sparse table offset.
                e.table_offset(i + 2)
            } else {
                // Set this to something that will always be greater than the length of the table.
                usize::MAX
            };
            // At this point we know that our value is somewhere between the i-th offset and the next one;
            // we shouldn't need to read/cache bucket ops beyond that.
            self.decbuf_factory.new_decbuf_in_section(
                self.table_offset,
                e.table_offset(i),
                section_end_offset,
            )
        } else {
            let mut d = self
                .decbuf_factory
                .new_decbuf_at_unchecked(self.table_offset);
            d.reset_at(e.table_offset(i));
            d
        };

        let result = (|| -> Result<(Range, bool), IndexError> {
            if let Some(err) = d.err() {
                return Err(IndexError::from(err));
            }

            let mut n_and_name_size = 0usize;

            while d.err().is_none() {
                // Posting format entry is as follows:
                // │ ┌────────────────────────────────────────┐ │
                // │ │  n = 2 <1b>                            │ │
                // │ ├──────────────────────┬─────────────────┤ │
                // │ │ len(name) <uvarint>  │ name <bytes>    │ │
                // │ ├──────────────────────┼─────────────────┤ │
                // │ │ len(value) <uvarint> │ value <bytes>   │ │
                // │ ├──────────────────────┴─────────────────┤ │
                // │ │  offset <uvarint64>                    │ │
                // │ └────────────────────────────────────────┘ │
                skip_n_and_name(&mut d, &mut n_and_name_size);
                let current_value = d.uvarint_str();
                let posting_offset = d.uvarint64() as i64;

                if current_value.as_str() > value {
                    // There is no entry for value.
                    return Ok((Range::default(), false));
                }

                if current_value == value {
                    let mut rng = Range {
                        start: posting_offset.wrapping_add(POSTING_LENGTH_FIELD_SIZE),
                        end: 0,
                    };

                    if i + 1 == e.num_offsets() {
                        // No more sampled offsets for this name.
                        rng.end = e.last_val_offset();
                    } else {
                        // There's at least one more value for this name, use that as the end of the range.
                        skip_n_and_name(&mut d, &mut n_and_name_size);
                        d.skip_uvarint_bytes(); // Label value.
                        let posting_offset = d.uvarint64() as i64;
                        rng.end = posting_offset.wrapping_sub(CRC32_SIZE as i64);
                    }

                    if let Some(err) = d.err() {
                        return Err(wrap_decbuf_err(
                            err,
                            "get sparsePostingsOffsets offset entry",
                        ));
                    }

                    return Ok((rng, true));
                }
            }

            if let Some(err) = d.err() {
                return Err(wrap_decbuf_err(
                    err,
                    "get sparsePostingsOffsets offset entry",
                ));
            }

            // If we get to here, there is no entry for value.
            Ok((Range::default(), false))
        })();

        close_with_err(d, result, "get sparsePostingsOffsets SparseTableOffsets")
    }

    fn label_values_offsets(
        &self,
        name: &str,
        prefix: &str,
        filter: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<Vec<PostingListOffset>, IndexError> {
        self.label_values_offsets_impl(None, name, prefix, filter)
    }

    fn label_values_offsets_with_context(
        &self,
        is_cancelled: &dyn Fn() -> bool,
        name: &str,
        prefix: &str,
        filter: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<Vec<PostingListOffset>, IndexError> {
        self.label_values_offsets_impl(Some(is_cancelled), name, prefix, filter)
    }
    fn label_names(&self) -> Result<Vec<String>, IndexError> {
        let mut label_names = Vec::with_capacity(self.sparse_postings_offsets.len());
        let all_postings_key_name = "";

        for name in self.sparse_postings_offsets.keys() {
            if name == all_postings_key_name {
                continue;
            }

            label_names.push(name.clone());
        }

        label_names.sort();

        Ok(label_names)
    }

    fn postings_offsets_in_mem_sampling(&self) -> usize {
        self.sparse_sample_factor
    }

    fn sparse_postings_offsets(&self) -> Option<HashMap<String, SparseTableOffsetsForLabel>> {
        Some(self.sparse_postings_offsets.clone())
    }
}

impl PostingsOffsetsTableV2 {
    fn label_values_offsets_impl(
        &self,
        is_cancelled: Option<&dyn Fn() -> bool>,
        name: &str,
        prefix: &str,
        filter: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<Vec<PostingListOffset>, IndexError> {
        let Some(e) = self.sparse_offsets_for(name) else {
            return Ok(Vec::new());
        };
        if e.num_offsets() == 0 {
            return Ok(Vec::new());
        }

        let (offsets_start, offsets_end) = if prefix.is_empty() {
            (0, e.num_offsets())
        } else {
            match e.label_value_prefix_offsets(prefix) {
                (start, end, true) => (start, end),
                (_, _, false) => return Ok(Vec::new()),
            }
        };

        let mut offsets = Vec::with_capacity(
            (offsets_end.saturating_sub(offsets_start)).saturating_mul(self.sparse_sample_factor),
        );

        let mut d = if self.is_remote() {
            let section_end_offset = if offsets_end + 1 < e.num_offsets() {
                // We buffer the end with the distance to one more sparse offset in case the last matching entry is right at the end of the section.
                e.table_offset(offsets_end + 1)
            } else {
                usize::MAX
            };
            // For the BucketDecbufFactory, we only read the section we care about to optimize
            // the size of cached GetRange bucket ops.
            self.decbuf_factory.new_decbuf_in_section(
                self.table_offset,
                e.table_offset(offsets_start),
                section_end_offset,
            )
        } else {
            // Don't Crc32 the entire postings offset table, this is very slow
            // so hope any issues were caught at startup.
            let mut d = self
                .decbuf_factory
                .new_decbuf_at_unchecked(self.table_offset);
            d.reset_at(e.table_offset(offsets_start));
            d
        };

        let result = (|| -> Result<Vec<PostingListOffset>, IndexError> {
            // The last value of a label gets its own sampled offset.
            // If that value matches, then later we should use e.LastValOffset
            // as the end offset of the value instead of reading the next value (because there will be no next value).
            let last_val_matches = offsets_end == e.num_offsets();
            // noMoreMatchesMarkerVal is the value after which we know there are no more matching values.
            // noMoreMatchesMarkerVal itself may or may not match.
            let mut no_more_matches_marker_val = e.value(e.num_offsets() - 1).to_owned();
            if !last_val_matches {
                no_more_matches_marker_val = e.value(offsets_end).to_owned();
            }

            struct PEntry {
                posting_list_offset: PostingListOffset,
                is_last: bool,
                matches: bool,
            }

            impl PEntry {
                fn empty() -> Self {
                    Self {
                        posting_list_offset: PostingListOffset {
                            label_value: String::new(),
                            off: Range::default(),
                        },
                        is_last: false,
                        matches: false,
                    }
                }
            }

            let mut skip = 0usize;
            let mut read_next_list = |d: &mut Decbuf| -> PEntry {
                let mut entry = PEntry::empty();

                if skip == 0 {
                    // These are always the same number of bytes, since it's the same label name each time.
                    // It's faster to skip than parse.
                    let before = d.len();
                    d.uvarint(); // Keycount.
                    d.skip_uvarint_bytes(); // Label name.
                    skip = before.saturating_sub(d.len());
                } else {
                    d.skip(skip);
                }

                let value = d.uvarint_str();
                let prefix_matches = prefix.is_empty() || value.starts_with(prefix);
                entry.matches = prefix_matches && filter.is_none_or(|f| f(&value));
                entry.is_last = value == no_more_matches_marker_val
                    || (!prefix_matches && prefix < value.as_str());
                // Clone the yolo string since its bytes will be invalidated as soon as
                // any other reads against the decoding buffer are performed.
                // We'll only need the string if it matches our filter.
                if entry.matches {
                    entry.posting_list_offset.label_value = value;
                }
                // In the postings section of the index the information in each posting list for length and number
                // of entries is redundant, because every entry in the list is a fixed number of bytes (4).
                // So we can omit the first one - length - and return
                // the offset of the number_of_entries field.
                entry.posting_list_offset.off.start =
                    (d.uvarint64() as i64).wrapping_add(POSTING_LENGTH_FIELD_SIZE);
                entry
            };

            let mut curr_entry: Option<PEntry> = None;
            let mut next_entry: Option<PEntry> = None;

            let mut count = 1usize;
            while d.err().is_none() && !curr_entry.as_ref().is_some_and(|entry| entry.is_last) {
                if count.is_multiple_of(CHECK_CONTEXT_EVERY_N_ITERATIONS)
                    && is_cancelled.is_some_and(|is_cancelled| is_cancelled())
                {
                    return Err(IndexError::ContextCanceled);
                }
                count += 1;
                // Populate the current list either reading it from the pre-populated "next" or reading it from the index.
                curr_entry = Some(match next_entry.take() {
                    Some(entry) => entry,
                    None => read_next_list(&mut d),
                });

                let Some(curr) = curr_entry.as_mut() else {
                    continue;
                };

                // If the current value matches, we need to also populate its end offset and then call the visitor.
                if !curr.matches {
                    continue;
                }
                // We peek at the next list, so we can use its offset as the end offset of the current one.
                if curr.posting_list_offset.label_value == no_more_matches_marker_val
                    && last_val_matches
                {
                    // There is no next value though. Since we only need the offset, we can use what we have in the sampled postings.
                    curr.posting_list_offset.off.end = e.last_val_offset();
                } else {
                    let next = read_next_list(&mut d);

                    // The end we want for the current posting list should be the byte offset of the CRC32 field.
                    // The start of the next posting list is the byte offset of the number_of_entries field.
                    // Between these two there is the posting list length field of the next list, and the CRC32 of the current list.
                    curr.posting_list_offset.off.end = next
                        .posting_list_offset
                        .off
                        .start
                        .wrapping_sub(CRC32_SIZE as i64)
                        .wrapping_sub(POSTING_LENGTH_FIELD_SIZE);
                    next_entry = Some(next);
                }
                offsets.push(curr.posting_list_offset.clone());
            }

            if let Some(err) = d.err() {
                return Err(IndexError::from(err));
            }
            Ok(offsets)
        })();

        close_with_err(d, result, "get label values")
    }
}

fn lower_bound_value(e: &SparseTableOffsetsForLabel, value: &str) -> usize {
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

fn skip_n_and_name(d: &mut Decbuf, buf: &mut usize) {
    if *buf == 0 {
        // Keycount+LabelName are always the same number of bytes,
        // and it's faster to skip than parse.
        let before = d.len();
        d.uvarint(); // Keycount.
        d.skip_uvarint_bytes(); // Label name.
        *buf = before.saturating_sub(d.len());
        return;
    }
    d.skip(*buf);
}

fn wrap_decbuf_err(err: &EncodingError, context: &str) -> IndexError {
    IndexError::other(format!("{context}: {err}"))
}

fn close_with_err<T>(
    mut d: Decbuf,
    result: Result<T, IndexError>,
    what: &'static str,
) -> Result<T, IndexError> {
    match d.close() {
        Ok(()) => result,
        Err(close_err) => match result {
            Ok(_) => Err(IndexError::Close {
                what,
                source: Box::new(IndexError::from(close_err)),
            }),
            Err(_) => result,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put_uvarint(buf: &mut Vec<u8>, mut value: u64) {
        while value >= 0x80 {
            buf.push((value as u8) | 0x80);
            value >>= 7;
        }
        buf.push(value as u8);
    }

    fn put_uvarint_str(buf: &mut Vec<u8>, value: &str) {
        put_uvarint(buf, value.len() as u64);
        buf.extend_from_slice(value.as_bytes());
    }

    // Upstream: pkg/storage/indexheader/index/postings_test.go::TestPostingsOffsetsTableV2_PostingsOffset
    #[test]
    fn postings_offsets_table_v2_postings_offset() {
        let (enc_buf, table_start) = setup_postings_offsets_table_encbuf();
        let factory = Arc::new(super::super::encoding::InMemoryDecbufFactory::new(enc_buf));
        let sparse = super::super::sparse_postings::sparse_values_from_postings_offsets_table(
            factory.as_ref(),
            table_start,
            600,
            2,
            true,
        )
        .unwrap();
        let tbl =
            new_postings_offsets_table_reader(INDEX_FORMAT_V2, factory, table_start, sparse, 2)
                .unwrap();

        let tests = [
            ("job", "foo", true, Range::new(504, 596)),
            ("__name__", "bar", true, Range::new(104, 196)),
            ("__name__", "baz", true, Range::new(204, 296)),
            ("__name__", "foo", true, Range::new(304, 396)),
            ("__name__", "zip", true, Range::new(404, 496)),
            ("__name__", "aaa", false, Range::default()),
            ("__name__", "zzz", false, Range::default()),
            ("__name__", "bzz", false, Range::default()),
            ("pod", "foo", false, Range::default()),
        ];

        for (name, value, found, expected) in tests {
            let (rng, actual_found) = tbl.postings_offset(name, value).unwrap();
            assert_eq!(found, actual_found, "{name}={value}");
            if found {
                assert_eq!(expected, rng, "{name}={value}");
            }
        }
    }

    // Upstream: pkg/storage/indexheader/index/postings_test.go::TestPostingsOffsetsTableV2_LabelValuesOffsets
    #[test]
    fn postings_offsets_table_v2_label_values_offsets() {
        let (enc_buf, table_start) = setup_postings_offsets_table_encbuf();
        let factory = Arc::new(super::super::encoding::InMemoryDecbufFactory::new(enc_buf));
        let sparse = super::super::sparse_postings::sparse_values_from_postings_offsets_table(
            factory.as_ref(),
            table_start,
            600,
            2,
            true,
        )
        .unwrap();
        let tbl =
            new_postings_offsets_table_reader(INDEX_FORMAT_V2, factory, table_start, sparse, 2)
                .unwrap();

        let all = tbl.label_values_offsets("__name__", "", None).unwrap();
        let expected = vec![
            PostingListOffset {
                label_value: "bar".into(),
                off: Range::new(104, 196),
            },
            PostingListOffset {
                label_value: "baz".into(),
                off: Range::new(204, 296),
            },
            PostingListOffset {
                label_value: "foo".into(),
                off: Range::new(304, 396),
            },
            PostingListOffset {
                label_value: "zip".into(),
                off: Range::new(404, 496),
            },
        ];
        assert_eq!(expected, all);

        let prefixed = tbl.label_values_offsets("__name__", "b", None).unwrap();
        assert_eq!(expected[..2], prefixed[..]);

        let last = tbl.label_values_offsets("__name__", "z", None).unwrap();
        assert_eq!(expected[3..], last[..]);

        assert!(tbl
            .label_values_offsets("__name__", "q", None)
            .unwrap()
            .is_empty());

        let filtered = tbl
            .label_values_offsets("__name__", "", Some(&|v| v.contains('o')))
            .unwrap();
        assert_eq!(expected[2..3], filtered[..]);

        assert!(tbl
            .label_values_offsets("__name__", "", Some(&|v| v.contains('q')))
            .unwrap()
            .is_empty());

        assert!(tbl
            .label_values_offsets("pod", "", None)
            .unwrap()
            .is_empty());
        assert_eq!(
            vec!["__name__".to_string(), "job".to_string()],
            tbl.label_names().unwrap()
        );
        assert_eq!(2, tbl.postings_offsets_in_mem_sampling());
        assert!(!tbl.is_remote());
    }

    #[test]
    fn new_postings_offsets_table_reader_rejects_unknown_version() {
        let (enc_buf, table_start) = setup_postings_offsets_table_encbuf();
        let factory = Arc::new(super::super::encoding::InMemoryDecbufFactory::new(enc_buf));
        let err = new_postings_offsets_table_reader(
            INDEX_FORMAT_V2 + 1,
            factory,
            table_start,
            HashMap::new(),
            2,
        )
        .err()
        .unwrap();
        assert_eq!(IndexError::UnknownIndexVersion(INDEX_FORMAT_V2 + 1), err);
    }

    fn setup_postings_offsets_table_encbuf() -> (Vec<u8>, usize) {
        let entries = [
            ("", "", 0u64), // index.AllPostingsKey
            ("__name__", "bar", 100),
            ("__name__", "baz", 200),
            ("__name__", "foo", 300),
            ("__name__", "zip", 400),
            ("job", "foo", 500),
        ];

        let mut postings_list = Vec::new();
        postings_list.extend_from_slice(&(entries.len() as u32).to_be_bytes());
        for (name, value, offset) in entries {
            put_uvarint(&mut postings_list, 2);
            put_uvarint_str(&mut postings_list, name);
            put_uvarint_str(&mut postings_list, value);
            put_uvarint(&mut postings_list, offset);
        }

        let mut e = Vec::new();
        put_uvarint_str(&mut e, "filler"); // simulate table being part of a larger file; we don't want to read these bytes
        let table_start = e.len();
        e.extend_from_slice(&(postings_list.len() as u32).to_be_bytes());
        e.extend_from_slice(&postings_list);
        let checksum = crc32c::crc32c(&postings_list);
        e.extend_from_slice(&checksum.to_be_bytes());
        (e, table_start)
    }
}

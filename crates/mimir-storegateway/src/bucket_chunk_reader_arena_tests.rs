//! Arena-vs-AggrChunk parity tests for the W8-SG1 chunk payload path.

use super::*;

fn encoded_chunk_varint(data: &[u8]) -> Vec<u8> {
    let mut body = vec![1u8];
    body.extend_from_slice(data);
    let crc = crc32c::crc32c(&body);
    let mut out = Vec::new();
    let mut v = data.len() as u64;
    while v >= 0x80 {
        out.push((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
    out.extend_from_slice(&body);
    out.extend_from_slice(&crc.to_be_bytes());
    out
}

struct SubrangeReader {
    data: Vec<u8>,
    subrange_size: u64,
}

impl BucketReader for SubrangeReader {
    fn read_range(&self, _: &str, offset: u64, length: u64) -> io::Result<Vec<u8>> {
        let len = self.data.len();
        let start = (offset as usize).min(len);
        let end = (offset.saturating_add(length) as usize).min(len);
        Ok(self.data[start..end].to_vec())
    }

    fn read_range_data(&self, _: &str, offset: u64, length: u64) -> io::Result<BucketRangeData> {
        let ss = self.subrange_size;
        let len = self.data.len() as u64;
        let end = offset.saturating_add(length).min(len);
        let start = offset.min(end);
        let base = (start / ss) * ss;
        let mut slices = Vec::new();
        let mut off = base;
        while off < end {
            let e = (off + ss).min(len);
            slices.push(self.data[off as usize..e as usize].to_vec());
            off += ss;
        }
        Ok(BucketRangeData::Subranges {
            start_offset: start,
            length: end - start,
            base_offset: base,
            subrange_size: ss,
            slices,
        })
    }
}

struct BothPaths {
    aggr: Result<Vec<AggrChunk>, String>,
    arena: Result<Vec<(i32, Vec<u8>)>, String>,
    aggr_stats: QueryStats,
    arena_stats: QueryStats,
    aggr_counter: i64,
    arena_counter: i64,
    aggr_partial: Vec<AggrChunk>,
    arena_partial: Vec<(i32, Vec<u8>)>,
}

fn load_both(make_reader: impl Fn() -> Arc<dyn BucketReader>, loads: &[(u64, u32)]) -> BothPaths {
    let aggr_stats = SafeQueryStats::default();
    let mut aggr_reader =
        BucketChunkReader::new(Ulid::nil(), vec!["000001".to_string()], make_reader());
    let mut result = vec![SeriesChunks {
        labels: Default::default(),
        chunks: vec![AggrChunk::default(); loads.len()],
    }];
    let mut aggr_result = Ok(());
    for (i, &(off, len)) in loads.iter().enumerate() {
        if let Err(err) = aggr_reader.add_load(off, 0, i, len) {
            aggr_result = Err(err);
            break;
        }
    }
    if aggr_result.is_ok() {
        aggr_result = aggr_reader.load(&mut result, &aggr_stats);
    }
    let aggr_partial = result.remove(0).chunks;
    let aggr = aggr_result.map(|()| aggr_partial.clone());

    let arena_stats = SafeQueryStats::default();
    let mut arena_reader =
        BucketChunkReader::new(Ulid::nil(), vec!["000001".to_string()], make_reader());
    let mut arena = ChunkArena::default();
    let mut arena_result = Ok(());
    for &(off, len) in loads {
        let view = arena.views.len();
        arena.views.push(ChunkView::default());
        if let Err(err) = arena_reader.add_load(off, 0, view, len) {
            arena_result = Err(err);
            break;
        }
    }
    if arena_result.is_ok() {
        arena_result = arena_reader.load_arena_with_cancel(&mut arena, &arena_stats, &|| false);
    }
    let arena_result = arena_result.map(|()| {
        arena
            .views
            .iter()
            .map(|view| (view.r#type, arena.payload(view).to_vec()))
            .collect()
    });
    let arena_partial = arena
        .views
        .iter()
        .map(|view| (view.r#type, arena.payload(view).to_vec()))
        .collect();
    BothPaths {
        aggr,
        arena: arena_result,
        aggr_stats: aggr_stats.export(),
        arena_stats: arena_stats.export(),
        aggr_counter: aggr_reader.chunk_counter.load(Ordering::SeqCst),
        arena_counter: arena_reader.chunk_counter.load(Ordering::SeqCst),
        aggr_partial,
        arena_partial,
    }
}

impl BothPaths {
    fn assert_equal(&self) {
        self.assert_same(false);
    }

    fn assert_same_populated(&self) {
        self.assert_same(true);
    }

    fn assert_same(&self, check_populated: bool) {
        match (&self.aggr, &self.arena) {
            (Ok(aggr), Ok(arena)) => {
                assert_eq!(aggr.len(), arena.len(), "chunk count");
                for (i, (chunk, (typ, data))) in aggr.iter().zip(arena).enumerate() {
                    assert_eq!(chunk.raw.r#type, *typ, "chunk {i} type");
                    assert_eq!(&chunk.raw.data[..], &data[..], "chunk {i} data");
                }
            }
            (Err(aggr), Err(arena)) => {
                assert_eq!(aggr, arena, "different errors");
                if check_populated {
                    assert_eq!(self.aggr_partial.len(), self.arena_partial.len());
                    for (i, (aggr, arena)) in self
                        .aggr_partial
                        .iter()
                        .zip(&self.arena_partial)
                        .enumerate()
                    {
                        assert_eq!(aggr.raw.r#type, arena.0, "partial chunk {i} type");
                        assert_eq!(&aggr.raw.data[..], &arena.1[..], "partial chunk {i} data");
                    }
                }
            }
            (aggr, arena) => panic!("aggr={aggr:?} arena={arena:?}"),
        }
        assert_eq!(
            self.aggr_stats, self.arena_stats,
            "stats differ: aggr={:?} arena={:?}",
            self.aggr_stats, self.arena_stats
        );
        assert_eq!(
            self.aggr_counter, self.arena_counter,
            "chunk_counter differs"
        );
    }

    fn assert_ok(self) {
        assert!(self.aggr.is_ok(), "{:?}", self.aggr);
        assert!(self.arena.is_ok(), "{:?}", self.arena);
        self.assert_equal();
    }
}

fn object_reader(object: Vec<u8>) -> impl Fn() -> Arc<dyn BucketReader> {
    move || {
        let mut objects = HashMap::new();
        objects.insert("000001".to_string(), Bytes::from(object.clone()));
        Arc::new(InMemoryBucketReader::new(objects))
    }
}

fn subrange_reader(object: Vec<u8>, subrange_size: u64) -> impl Fn() -> Arc<dyn BucketReader> {
    move || {
        Arc::new(SubrangeReader {
            data: object.clone(),
            subrange_size,
        })
    }
}

#[test]
fn arena_matches_aggr_contiguous_ranges() {
    for payload_len in [1024usize, 40_000] {
        let payload = vec![7u8; payload_len];
        let object = encoded_chunk_varint(&payload);
        let len = u32::try_from(object.len()).unwrap();
        load_both(object_reader(object), &[(0, len)]).assert_ok();
    }
}

#[test]
fn arena_matches_aggr_subranges_cut_at_16000() {
    let inside = encoded_chunk_varint(b"inside-one-subrange");
    let mut object = vec![0u8; 100];
    object.extend_from_slice(&inside);
    load_both(
        subrange_reader(object, 16_000),
        &[(100, inside.len() as u32)],
    )
    .assert_ok();

    let straddling = encoded_chunk_varint(&[3u8; 100]);
    let mut object = vec![0u8; 15_990];
    object.extend_from_slice(&straddling);
    load_both(
        subrange_reader(object, 16_000),
        &[(15_990, straddling.len() as u32)],
    )
    .assert_ok();

    let tail = encoded_chunk_varint(b"ending-past-range-end");
    let both = load_both(subrange_reader(tail.clone(), 16_000), &[(0, 5)]);
    assert_eq!(both.aggr_stats.chunks_refetched, 1);
    both.assert_ok();
}

#[test]
fn arena_matches_aggr_over_129_chunks_and_checksum_path() {
    let mut object = Vec::new();
    let mut loads = Vec::new();
    for i in 0..200u8 {
        let payload = vec![i; 40 + i as usize];
        let encoded = encoded_chunk_varint(&payload);
        // Go's chunk meta length excludes the trailing CRC; the reader refetches it.
        loads.push((object.len() as u64, (encoded.len() - 4) as u32));
        object.extend_from_slice(&encoded);
    }
    let both = load_both(object_reader(object), &loads);
    assert_eq!(both.aggr_counter, 199);
    both.assert_ok();
}

#[test]
fn arena_matches_aggr_errors() {
    let mut corrupt = encoded_chunk_varint(b"crc");
    let last = corrupt.len() - 1;
    corrupt[last] ^= 0xff;
    let both = load_both(object_reader(corrupt), &[(0, 4)]);
    assert_eq!(both.aggr_counter, 0);
    assert_eq!(both.arena_counter, 0);
    assert_eq!(both.aggr_partial[0].raw.data[..], b"crc"[..]);
    assert_eq!(
        both.aggr_partial[0].raw.r#type,
        ProtoEncoding::Chunk_XOR as i32
    );
    both.assert_same_populated();

    let mut corrupt = encoded_chunk_varint(b"checksummed-crc");
    let last = corrupt.len() - 1;
    corrupt[last] ^= 0xff;
    let valid = encoded_chunk_varint(b"valid");
    let mut object = valid.clone();
    object.extend_from_slice(&corrupt);
    let loads = [(0u64, valid.len() as u32), (valid.len() as u64, 4)];
    let both = load_both(object_reader(object), &loads);
    assert_eq!(both.aggr_counter, 1);
    assert_eq!(both.arena_counter, 1);
    assert_eq!(both.aggr_partial[1].raw.data[..], b"checksummed-crc"[..]);
    assert_eq!(
        both.aggr_partial[1].raw.r#type,
        ProtoEncoding::Chunk_XOR as i32
    );
    both.assert_same_populated();

    for invalid in [0u8, 7] {
        let first = encoded_chunk_varint(b"valid");
        let mut object = first.clone();
        let mut second = vec![1u8, invalid];
        second.extend_from_slice(&crc32c::crc32c(&[invalid]).to_be_bytes());
        let loads = [(0u64, first.len() as u32), (object.len() as u64, 6u32)];
        object.extend_from_slice(&second);
        load_both(object_reader(object), &loads).assert_equal();
    }

    let truncated = encoded_chunk_varint(b"abcdefghij");
    let loads = [(0u64, truncated.len() as u32), (2, 5)];
    let both = load_both(object_reader(truncated[..6].to_vec()), &loads);
    let (Err(aggr), Err(arena)) = (&both.aggr, &both.arena) else {
        panic!(
            "expected underread errors: {:?} {:?}",
            both.aggr, both.arena
        );
    };
    assert!(aggr.contains("underread with 1 more remaining chunks"));
    assert_eq!(aggr, arena);

    load_both(object_reader(Vec::new()), &[(1u64 << 32, 5)]).assert_equal();
}

//! Open-addressed swiss-table-like map storing series hashes and minute values.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/usagetracker/tenantshard/v2/map.go
//! - github.com/grafana/mimir/pkg/usagetracker/tenantshard/v2/map_nonsimd.go
//!
//! The Go implementation uses unsafe byte casts and word-at-a-time bit tricks.
//! This port keeps the exact layout and semantics with safe byte operations.

use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

use super::{MapAccess, Stats};
use crate::clock::Minutes;

pub const GROUP_SIZE: usize = 8;
pub const MAX_AVG_GROUP_LOAD: u32 = (GROUP_SIZE / 2) as u32;
pub const LAST: usize = GROUP_SIZE - 1;
pub const GROUPS_PER_BLOCK: usize = 8;
pub const INDEX_ENTRY_BITS: u32 = 7;
pub const PREFIX_OFFSET: u8 = 2;
pub const EMPTY: u8 = 0;
pub const SPILLMARK: u8 = 1;
pub const LO_BITS: u64 = 0x0101_0101_0101_0101;
pub const HI_BITS: u64 = 0x8080_8080_8080_8080;
pub const SPILLMARK_IN_LAST_SLOT: u64 = (SPILLMARK as u64) << (8 * LAST);
const ITERATE_GROUPS_PER_LOCK: usize = 16 << 10;

pub type Index = [u8; GROUP_SIZE];
pub type Keys = [u64; GROUP_SIZE];
pub type Data = [u8; GROUP_SIZE];

#[derive(Debug)]
pub struct MapInner {
    pub index: Vec<Index>,
    pub keys: Vec<Keys>,
    pub data: Vec<Data>,
    pub resident: u32,
    pub limit: u32,
    pub num_shards: u32,
    pub spilled: u32,
    pub rehashes: u32,
}

#[derive(Debug)]
pub struct Map {
    pub inner: Mutex<MapInner>,
}

impl Map {
    pub fn new(sz: u32, num_shards: u32) -> Self {
        let groups = num_groups(sz) as usize;
        Map {
            inner: Mutex::new(MapInner {
                index: vec![[EMPTY; GROUP_SIZE]; groups],
                keys: vec![[0; GROUP_SIZE]; groups],
                data: vec![[EMPTY; GROUP_SIZE]; groups],
                resident: 0,
                limit: groups as u32 * MAX_AVG_GROUP_LOAD,
                num_shards,
                spilled: 0,
                rehashes: 0,
            }),
        }
    }

    pub fn stats(&self) -> Stats {
        let m = self.inner.lock();
        Stats {
            resident: m.resident,
            spilled: m.spilled,
            limit: m.limit,
            length: m.index.len(),
            rehashes: m.rehashes,
        }
    }

    pub fn put(
        &self,
        key: u64,
        value: Minutes,
        series: Option<&AtomicU64>,
        limit: Option<&AtomicU64>,
        track: bool,
    ) -> (bool, bool) {
        let mut inner = self.inner.lock();
        inner.put(key, value, series, limit, track)
    }

    pub fn load(&self, key: u64, value: Minutes) {
        let mut inner = self.inner.lock();
        inner.load(key, value);
    }

    pub fn count(&self) -> usize {
        self.inner.lock().count()
    }

    pub fn cleanup(&self, watermark: Minutes, limit: Option<&AtomicU64>) -> usize {
        let mut inner = self.inner.lock();
        inner.cleanup(watermark, limit)
    }

    pub fn iterate(&self, yield_fn: &mut dyn FnMut(u64, Minutes)) {
        let (rehashes, groups) = {
            let m = self.inner.lock();
            (m.rehashes, m.index.len())
        };
        let mut rehashed = false;
        let mut start = 0;
        while start < groups {
            let end = (start + ITERATE_GROUPS_PER_LOCK).min(groups);
            let (chunk_keys, chunk_data) = {
                let m = self.inner.lock();
                if !rehashed {
                    rehashed = m.rehashes != rehashes;
                }
                (m.keys[start..end].to_vec(), m.data[start..end].to_vec())
            };
            for g in 0..chunk_data.len() {
                let mut occupied = occupied_slots(group_word(&chunk_data[g]));
                while occupied != 0 {
                    let s = next_match(&mut occupied) as usize;
                    yield_fn(chunk_keys[g][s], Minutes(chunk_data[g][s] ^ 0xff));
                }
            }
            start = end;
        }
    }
}

#[inline]
pub fn group_word(g: &[u8; GROUP_SIZE]) -> u64 {
    u64::from_le_bytes(*g)
}

#[inline]
fn set_group_word(g: &mut [u8; GROUP_SIZE], w: u64) {
    *g = w.to_le_bytes();
}

#[inline]
pub fn xor(v: Minutes) -> u8 {
    !v.0
}

#[inline]
pub fn split_hash(h: u64) -> (u8, u64) {
    let prefix = ((h >> (64 - INDEX_ENTRY_BITS)) as u8).wrapping_add(PREFIX_OFFSET);
    let suffix = (h << INDEX_ENTRY_BITS) >> INDEX_ENTRY_BITS;
    (prefix, suffix)
}

#[inline]
pub fn fast_mod_n(x: u32, n: u32) -> u32 {
    ((u64::from(x) * u64::from(n)) >> 32) as u32
}

pub fn num_groups(n: u32) -> u32 {
    if n == 0 {
        return GROUPS_PER_BLOCK as u32;
    }
    let groups = (n - 1) / MAX_AVG_GROUP_LOAD + 1;
    groups.div_ceil(GROUPS_PER_BLOCK as u32) * GROUPS_PER_BLOCK as u32
}

#[inline]
pub fn find_zero_bytes(x: u64) -> u64 {
    (x.wrapping_sub(LO_BITS) & !x) & HI_BITS
}

#[inline]
pub fn match_prefix(index: &Index, p: u8) -> u64 {
    find_zero_bytes(group_word(index) ^ LO_BITS.wrapping_mul(u64::from(p)))
}

#[inline]
pub fn match_empty_or_spillmark(index: &Index) -> u64 {
    find_zero_bytes(group_word(index) & !LO_BITS)
}

#[inline]
pub fn match_occupied(index: &Index) -> u64 {
    match_empty_or_spillmark(index) ^ HI_BITS
}

#[inline]
pub fn next_match(b: &mut u64) -> u32 {
    let s = b.trailing_zeros();
    *b &= !(1u64 << s);
    s >> 3
}

pub fn expired_slots(x: u64, w: u64) -> u64 {
    let v = !x;
    let d = ((w | HI_BITS).wrapping_sub(v & !HI_BITS)) ^ ((w ^ x) & HI_BITS);
    let negative = ((!w & v) | (!(w ^ v) & d)) & HI_BITS;
    let ahead_of = ((d & !HI_BITS).wrapping_add((negative >> 7).wrapping_mul(120))) ^ (d & HI_BITS);
    !(((ahead_of & !HI_BITS).wrapping_add(LO_BITS.wrapping_mul(128 - 60))) | ahead_of) & HI_BITS
}

pub fn free_slots(x: u64) -> u64 {
    find_zero_bytes(x & !LO_BITS)
}

pub fn occupied_slots(x: u64) -> u64 {
    !free_slots(x) & HI_BITS
}

fn clear_slots(idx: &mut Index, d: &mut Data, x: u64, remove: u64) -> usize {
    let mask = (remove >> 7).wrapping_mul(0xff);
    set_group_word(d, x & !mask | SPILLMARK_IN_LAST_SLOT & mask);
    let iw = group_word(idx);
    set_group_word(idx, iw & !mask | SPILLMARK_IN_LAST_SLOT & mask);
    remove.count_ones() as usize
}

impl MapInner {
    fn rehash(&mut self, groups: u32) {
        self.rehashes += 1;
        let old_index =
            std::mem::replace(&mut self.index, vec![[EMPTY; GROUP_SIZE]; groups as usize]);
        let old_keys = std::mem::replace(&mut self.keys, vec![[0; GROUP_SIZE]; groups as usize]);
        let old_data =
            std::mem::replace(&mut self.data, vec![[EMPTY; GROUP_SIZE]; groups as usize]);
        self.limit = groups * MAX_AVG_GROUP_LOAD;
        self.resident = 0;
        self.spilled = 0;
        for g in 0..old_index.len() {
            let mut occupied = match_occupied(&old_index[g]);
            while occupied != 0 {
                let s = next_match(&mut occupied) as usize;
                self.load_inner(old_keys[g][s], old_data[g][s]);
            }
        }
    }

    fn load_inner(&mut self, key: u64, entry: u8) {
        let (pfx, sfx) = split_hash(key);
        let mut i = probe_start(sfx, self.index.len());
        let mut looped = false;
        loop {
            let matches = match_empty_or_spillmark(&self.index[i]);
            if matches != 0 {
                self.insert(key, pfx, entry, i, matches);
                return;
            }
            i += 1;
            if i >= self.index.len() {
                if looped {
                    panic!("infinite loop in Load(), this should not happen");
                }
                looped = true;
                i = 0;
            }
        }
    }

    fn insert(&mut self, key: u64, pfx: u8, entry: u8, i: usize, matches: u64) {
        let mut matches = matches;
        let s = next_match(&mut matches) as usize;
        let was_spillmark = self.index[i][s] == SPILLMARK;
        self.index[i][s] = pfx;
        self.keys[i][s] = key;
        self.data[i][s] = entry;
        self.resident += 1;
        if s == LAST && !was_spillmark {
            self.spilled += 1;
        }
    }

    pub fn next_size(&self, limit: u64) -> u32 {
        let per_shard = limit / u64::from(self.num_shards);
        let alive = u64::from(self.resident);
        let mut target = alive * 5 / 4;
        if per_shard > target && per_shard <= u64::from(u32::MAX) {
            target = per_shard;
        }
        if target < alive {
            target = alive;
        }
        if target > u64::from(u32::MAX) {
            target = u64::from(u32::MAX);
        }
        num_groups(target as u32)
    }

    pub fn max_spilled_groups(&self) -> u32 {
        self.index.len() as u32 * MAX_AVG_GROUP_LOAD / GROUP_SIZE as u32 + 1
    }

    fn cleanup_inner(&mut self, watermark: Minutes, limit: Option<&AtomicU64>) -> usize {
        let mut removed = 0usize;
        let w = LO_BITS.wrapping_mul(u64::from(watermark.0));
        let mut b = 0;
        while b < self.data.len() {
            let mut x = [0u64; GROUPS_PER_BLOCK];
            for (k, slot) in x.iter_mut().enumerate() {
                *slot = group_word(&self.data[b + k]);
            }
            let mut r = [0u64; GROUPS_PER_BLOCK];
            let mut any = 0u64;
            for k in 0..GROUPS_PER_BLOCK {
                r[k] = expired_slots(x[k], w) & !free_slots(x[k]);
                any |= r[k];
            }
            if any == 0 {
                b += GROUPS_PER_BLOCK;
                continue;
            }
            for k in 0..GROUPS_PER_BLOCK {
                removed += clear_slots(&mut self.index[b + k], &mut self.data[b + k], x[k], r[k]);
            }
            b += GROUPS_PER_BLOCK;
        }
        self.resident -= removed as u32;
        let Some(limit) = limit else {
            return removed;
        };
        let target = self.next_size(limit.load(Ordering::Relaxed));
        if (self.index.len() as u32) / 2 > target {
            self.rehash(target);
        }
        removed
    }
}

#[inline]
fn probe_start(s: u64, groups: usize) -> usize {
    fast_mod_n((s >> 8) as u32, groups as u32) as usize
}

impl MapAccess for MapInner {
    fn put(
        &mut self,
        key: u64,
        value: Minutes,
        series: Option<&AtomicU64>,
        limit: Option<&AtomicU64>,
        track: bool,
    ) -> (bool, bool) {
        if value.0 >= 0xfe {
            panic!("value is too large");
        }
        let (pfx, sfx) = split_hash(key);
        let groups = self.index.len();
        let mut ps = probe_start(sfx, groups);
        let mut i = ps;
        loop {
            let mut matches = match_prefix(&self.index[i], pfx);
            while matches != 0 {
                let j = next_match(&mut matches) as usize;
                if self.keys[i][j] == key {
                    if track || value.greater_than(Minutes(self.data[i][j] ^ 0xff)) {
                        self.data[i][j] = xor(value);
                    }
                    return (false, false);
                }
            }
            if self.index[i][LAST] == EMPTY {
                break;
            }
            i += 1;
            if i >= groups {
                i = 0;
            }
            if i == ps {
                break;
            }
        }

        if self.resident >= self.limit {
            let lim = limit.map(|l| l.load(Ordering::Relaxed)).unwrap_or(0);
            self.rehash(self.next_size(lim));
            ps = probe_start(sfx, self.index.len());
        } else if self.spilled > self.max_spilled_groups() {
            let groups = self.index.len() as u32;
            self.rehash(groups);
        }

        i = ps;
        loop {
            let matches = match_empty_or_spillmark(&self.index[i]);
            if matches != 0 {
                if let Some(series) = series {
                    if track {
                        if let Some(limit) = limit {
                            if series.load(Ordering::Relaxed) >= limit.load(Ordering::Relaxed) {
                                return (false, true);
                            }
                        }
                    }
                    series.fetch_add(1, Ordering::Relaxed);
                }
                self.insert(key, pfx, xor(value), i, matches);
                return (true, false);
            }
            i += 1;
            if i >= self.index.len() {
                i = 0;
            }
        }
    }

    fn load(&mut self, key: u64, value: Minutes) {
        if self.resident >= self.limit {
            self.rehash(self.next_size(0));
        } else if self.spilled > self.max_spilled_groups() {
            let groups = self.index.len() as u32;
            self.rehash(groups);
        }
        if value.0 >= 0xfe {
            panic!("value is too large");
        }
        self.load_inner(key, xor(value));
    }

    fn count(&self) -> usize {
        self.resident as usize
    }

    fn cleanup(&mut self, watermark: Minutes, limit: Option<&AtomicU64>) -> usize {
        self.cleanup_inner(watermark, limit)
    }

    fn ensure_capacity(&mut self, n: u32) {
        let groups = num_groups(n);
        if (self.index.len() as u32) < groups {
            self.rehash(groups);
        }
    }
}

pub mod testing {
    use super::*;

    pub fn num_groups_for_test(n: u32) -> u32 {
        num_groups(n)
    }

    pub fn next_size_for_test(m: &Map, limit: u64) -> u32 {
        m.inner.lock().next_size(limit)
    }

    pub fn max_spilled_for_test(m: &Map) -> u32 {
        m.inner.lock().max_spilled_groups()
    }
}

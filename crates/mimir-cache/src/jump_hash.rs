//! Jump consistent hash.
//!
//! Ported from github.com/grafana/dskit/cache/jump_hash.go.

/// Consistently chooses a hash bucket number in the range
/// `[0, num_buckets)` for the given key. `num_buckets` must be >= 1.
///
/// Copied from github.com/dgryski/go-jump/blob/master/jump.go (MIT license).
pub fn jump_hash(key: u64, num_buckets: i32) -> i32 {
    let mut b: i64 = -1;
    let mut j: i64 = 0;
    let mut key = key;

    while j < i64::from(num_buckets) {
        b = j;
        key = key.wrapping_mul(2_862_933_555_777_941_757).wrapping_add(1);
        j = ((b + 1) as f64 * ((1i64 << 31) as f64 / ((key >> 33) + 1) as f64)) as i64;
    }

    b as i32
}

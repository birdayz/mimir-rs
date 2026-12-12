//! BLAKE2b (RFC 7693), including the 256-bit variant used by the index cache.
//!
//! Implemented locally because the storage crate has no BLAKE2 dependency.

const BLOCK_SIZE: usize = 128;
const MAX_OUTPUT_SIZE: usize = 64;

const IV: [u64; 8] = [
    0x6a09e667f3bcc908,
    0xbb67ae8584caa73b,
    0x3c6ef372fe94f82b,
    0xa54ff53a5f1d36f1,
    0x510e527fade682d1,
    0x9b05688c2b3e6c1f,
    0x1f83d9abfb41bd6b,
    0x5be0cd19137e2179,
];

const SIGMA: [[usize; 16]; 12] = [
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
    [14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3],
    [11, 8, 12, 0, 5, 2, 15, 13, 10, 14, 3, 6, 7, 1, 9, 4],
    [7, 9, 3, 1, 13, 12, 11, 14, 2, 6, 5, 10, 4, 0, 15, 8],
    [9, 0, 5, 7, 2, 4, 10, 15, 14, 1, 11, 12, 6, 8, 3, 13],
    [2, 12, 6, 10, 0, 11, 8, 3, 4, 13, 7, 5, 15, 14, 1, 9],
    [12, 5, 1, 15, 14, 13, 4, 10, 0, 7, 6, 3, 9, 2, 8, 11],
    [13, 11, 7, 14, 12, 1, 3, 9, 5, 0, 15, 4, 8, 6, 2, 10],
    [6, 15, 14, 9, 11, 3, 0, 8, 12, 2, 13, 7, 1, 4, 10, 5],
    [10, 2, 8, 4, 7, 6, 1, 5, 15, 11, 9, 14, 3, 12, 13, 0],
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
    [14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3],
];

/// Streaming BLAKE2b. Unkeyed output is the default; `new_keyed` enables
/// the keyed variant from RFC 7693 section 2.9.
pub struct Blake2b {
    h: [u64; 8],
    t0: u64,
    t1: u64,
    buf: [u8; BLOCK_SIZE],
    buf_len: usize,
    out_len: usize,
}

impl Blake2b {
    /// Creates an unkeyed BLAKE2b state with the requested digest size.
    ///
    /// # Panics
    /// Panics when `out_len` is zero or greater than 64.
    pub fn new(out_len: usize) -> Self {
        assert!(
            (1..=MAX_OUTPUT_SIZE).contains(&out_len),
            "invalid BLAKE2b output length"
        );
        let mut h = IV;
        h[0] ^= 0x0101_0000 ^ out_len as u64;
        Self {
            h,
            t0: 0,
            t1: 0,
            buf: [0; BLOCK_SIZE],
            buf_len: 0,
            out_len,
        }
    }

    /// Creates a keyed BLAKE2b state.
    ///
    /// # Panics
    /// Panics when `key` is longer than 64 bytes or the output length is invalid.
    pub fn new_keyed(key: &[u8], out_len: usize) -> Self {
        assert!(
            !key.is_empty() && key.len() <= BLOCK_SIZE / 2,
            "invalid BLAKE2b key length"
        );
        assert!(
            (1..=MAX_OUTPUT_SIZE).contains(&out_len),
            "invalid BLAKE2b output length"
        );
        let mut h = IV;
        h[0] ^= 0x0101_0000 ^ ((key.len() as u64) << 8) ^ out_len as u64;
        let mut state = Self {
            h,
            t0: 0,
            t1: 0,
            buf: [0; BLOCK_SIZE],
            buf_len: 0,
            out_len,
        };
        state.buf[..key.len()].copy_from_slice(key);
        state.buf_len = BLOCK_SIZE;
        state
    }

    /// Feeds input bytes into the hash.
    pub fn update(&mut self, mut input: &[u8]) {
        while !input.is_empty() {
            if self.buf_len == BLOCK_SIZE {
                self.compress_buffered(false);
            }
            let take = (BLOCK_SIZE - self.buf_len).min(input.len());
            self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&input[..take]);
            self.buf_len += take;
            input = &input[take..];
        }
    }

    /// Feeds several slices without requiring the caller to concatenate them.
    pub fn update_parts(&mut self, parts: &[&[u8]]) {
        for part in parts {
            self.update(part);
        }
    }

    /// Finishes the hash and returns `out_len` bytes.
    pub fn finalize(mut self) -> Vec<u8> {
        self.add_count(self.buf_len as u64);
        self.buf[self.buf_len..].fill(0);
        self.compress(true);

        let mut out = Vec::with_capacity(self.out_len);
        for word in self.h {
            out.extend_from_slice(&word.to_le_bytes());
        }
        out.truncate(self.out_len);
        out
    }

    /// Computes a 32-byte BLAKE2b-256 digest.
    pub fn sum256(input: &[u8]) -> [u8; 32] {
        Self::sum256_parts(&[input])
    }

    /// Computes a 32-byte BLAKE2b-256 digest over multiple slices.
    pub fn sum256_parts(parts: &[&[u8]]) -> [u8; 32] {
        let mut state = Self::new(32);
        state.update_parts(parts);
        let digest = state.finalize();
        let mut out = [0u8; 32];
        out.copy_from_slice(&digest);
        out
    }

    fn add_count(&mut self, count: u64) {
        let (next, overflow) = self.t0.overflowing_add(count);
        self.t0 = next;
        if overflow {
            self.t1 = self.t1.wrapping_add(1);
        }
    }

    fn compress_buffered(&mut self, last: bool) {
        self.add_count(BLOCK_SIZE as u64);
        let block = self.buf;
        self.compress_block(&block, last);
        self.buf_len = 0;
    }

    fn compress(&mut self, last: bool) {
        let block = self.buf;
        self.compress_block(&block, last);
    }

    fn compress_block(&mut self, block: &[u8; BLOCK_SIZE], last: bool) {
        let mut m = [0u64; 16];
        for (i, word) in m.iter_mut().enumerate() {
            *word = u64::from_le_bytes(block[i * 8..i * 8 + 8].try_into().expect("8-byte word"));
        }

        let mut v = [0u64; 16];
        v[..8].copy_from_slice(&self.h);
        v[8..].copy_from_slice(&IV);
        v[12] ^= self.t0;
        v[13] ^= self.t1;
        if last {
            v[14] = !v[14];
        }

        for s in &SIGMA {
            g(&mut v, 0, 4, 8, 12, m[s[0]], m[s[1]]);
            g(&mut v, 1, 5, 9, 13, m[s[2]], m[s[3]]);
            g(&mut v, 2, 6, 10, 14, m[s[4]], m[s[5]]);
            g(&mut v, 3, 7, 11, 15, m[s[6]], m[s[7]]);
            g(&mut v, 0, 5, 10, 15, m[s[8]], m[s[9]]);
            g(&mut v, 1, 6, 11, 12, m[s[10]], m[s[11]]);
            g(&mut v, 2, 7, 8, 13, m[s[12]], m[s[13]]);
            g(&mut v, 3, 4, 9, 14, m[s[14]], m[s[15]]);
        }

        for i in 0..8 {
            self.h[i] ^= v[i] ^ v[i + 8];
        }
    }
}

#[inline]
fn g(v: &mut [u64; 16], a: usize, b: usize, c: usize, d: usize, x: u64, y: u64) {
    v[a] = v[a].wrapping_add(v[b]).wrapping_add(x);
    v[d] = (v[d] ^ v[a]).rotate_right(32);
    v[c] = v[c].wrapping_add(v[d]);
    v[b] = (v[b] ^ v[c]).rotate_right(24);
    v[a] = v[a].wrapping_add(v[b]).wrapping_add(y);
    v[d] = (v[d] ^ v[a]).rotate_right(16);
    v[c] = v[c].wrapping_add(v[d]);
    v[b] = (v[b] ^ v[c]).rotate_right(63);
}

/// Hashes one input with BLAKE2b-256.
pub fn sum256(input: &[u8]) -> [u8; 32] {
    Blake2b::sum256(input)
}

/// Hashes multiple input slices with BLAKE2b-256.
pub fn sum256_parts(parts: &[&[u8]]) -> [u8; 32] {
    Blake2b::sum256_parts(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn rfc_7693_vectors() {
        assert_eq!(
            hex(&Blake2b::sum256(b"")),
            "0e5751c026e543b2e8ab2eb06099daa1d1e5df47778f7787faab45cdf12fe3a8"
        );
        assert_eq!(
            hex(&Blake2b::sum256(b"abc")),
            "bddd813c634239723171ef3fee98579b94964e3bb1cb3e427262c8c068d52319"
        );
        assert_eq!(
            hex(&Blake2b::sum256(
                b"The quick brown fox jumps over the lazy dog"
            )),
            "01718cec35cd3d796dd00020e0bfecb473ad23457d063b75eff29c0ffa2e58a9"
        );
    }
}

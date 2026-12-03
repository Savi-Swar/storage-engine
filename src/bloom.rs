//! Bloom filter over user keys, one per SSTable.
//!
//! Double hashing (Kirsch and Mitzenmacher): `k` probe positions are derived
//! from one 64-bit hash as `h1 + i * h2`, which costs one hash per key and
//! has the same asymptotic false-positive rate as `k` independent hashes.

/// Serialized layout: `[bits ...][k: u8]`. The number of bits is
/// `(data.len() - 1) * 8`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bloom {
    data: Vec<u8>,
}

/// 64-bit hash used for filter probes (FNV-1a with a final avalanche).
/// Only ever compared with itself, so it needs no cross-platform stability
/// beyond what is written to disk by this crate.
pub fn hash64(key: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in key {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    // murmur3 finalizer: spreads the low bits so h1/h2 are independent.
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^= h >> 33;
    h
}

impl Bloom {
    /// Build a filter for `keys` with about `bits_per_key` bits per key.
    /// `k` (number of probes) is chosen as `bits_per_key * ln 2`, clamped to
    /// `1..=30`.
    pub fn build<'a>(keys: impl IntoIterator<Item = &'a [u8]>, bits_per_key: usize) -> Bloom {
        let hashes: Vec<u64> = keys.into_iter().map(hash64).collect();
        Bloom::from_hashes(&hashes, bits_per_key)
    }

    /// Build from precomputed [`hash64`] values (what the table builder does
    /// so it never has to keep key bytes around).
    pub fn from_hashes(hashes: &[u64], bits_per_key: usize) -> Bloom {
        let k = ((bits_per_key as f64 * 0.69) as usize).clamp(1, 30);
        // At least 64 bits so tiny tables don't get a degenerate filter.
        let nbits = (hashes.len() * bits_per_key).max(64);
        let nbytes = nbits.div_ceil(8);
        let nbits = nbytes * 8;
        let mut data = vec![0u8; nbytes + 1];
        for &h in hashes {
            let (mut h1, h2) = (h as u32 as u64, (h >> 32) | 1);
            for _ in 0..k {
                let bit = (h1 % nbits as u64) as usize;
                data[bit / 8] |= 1 << (bit % 8);
                h1 = h1.wrapping_add(h2);
            }
        }
        data[nbytes] = k as u8;
        Bloom { data }
    }

    /// Reconstruct from bytes written by [`Bloom::as_bytes`].
    pub fn from_bytes(data: Vec<u8>) -> Bloom {
        Bloom { data }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.data
    }

    /// `false` means the key is definitely absent. `true` means probably
    /// present (about 1% false positives at 10 bits per key).
    pub fn may_contain(&self, key: &[u8]) -> bool {
        let n = self.data.len();
        if n < 2 {
            return true;
        }
        let k = self.data[n - 1] as usize;
        if k == 0 || k > 30 {
            // Reserved for future encodings; treat as "match everything".
            return true;
        }
        let nbits = ((n - 1) * 8) as u64;
        let h = hash64(key);
        let (mut h1, h2) = (h as u32 as u64, (h >> 32) | 1);
        for _ in 0..k {
            let bit = (h1 % nbits) as usize;
            if self.data[bit / 8] & (1 << (bit % 8)) == 0 {
                return false;
            }
            h1 = h1.wrapping_add(h2);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(i: u32) -> Vec<u8> {
        format!("user{i:012}").into_bytes()
    }

    #[test]
    fn empty_filter_matches_nothing_but_is_valid() {
        let b = Bloom::build(std::iter::empty(), 10);
        assert!(!b.may_contain(b"anything"));
        assert_eq!(Bloom::from_bytes(b.as_bytes().to_vec()), b);
    }

    #[test]
    fn no_false_negatives() {
        let keys: Vec<Vec<u8>> = (0..10_000).map(key).collect();
        let b = Bloom::build(keys.iter().map(|k| k.as_slice()), 10);
        for k in &keys {
            assert!(b.may_contain(k));
        }
    }

    #[test]
    fn false_positive_rate_near_one_percent_at_10_bits() {
        let keys: Vec<Vec<u8>> = (0..100_000).map(key).collect();
        let b = Bloom::build(keys.iter().map(|k| k.as_slice()), 10);
        let probes = 100_000u32;
        let fp = (0..probes)
            .filter(|i| b.may_contain(&key(1_000_000 + i)))
            .count();
        let rate = fp as f64 / probes as f64;
        assert!(rate < 0.02, "false positive rate {rate} too high");
        assert!(rate > 0.002, "false positive rate {rate} suspiciously low");
    }

    #[test]
    fn round_trips_through_bytes() {
        let keys: Vec<Vec<u8>> = (0..1000).map(key).collect();
        let b = Bloom::build(keys.iter().map(|k| k.as_slice()), 10);
        let c = Bloom::from_bytes(b.as_bytes().to_vec());
        for k in &keys {
            assert!(c.may_contain(k));
        }
    }
}

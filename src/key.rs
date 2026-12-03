//! Internal key encoding.
//!
//! ```text
//! internal_key = user_key || trailer (8 bytes, big-endian)
//! trailer      = !((seq << 8) | kind)
//! ```
//!
//! The trailer is bit-inverted so that a plain bytewise comparison of two
//! trailers orders *newer* sequence numbers first. Whole internal keys must
//! still be compared with [`internal_cmp`], because user keys of different
//! lengths would otherwise compare trailer bytes against key bytes.

use std::cmp::Ordering;

pub const TRAILER_LEN: usize = 8;
/// Sequence numbers are 56 bits.
pub const MAX_SEQ: u64 = (1 << 56) - 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    Delete = 0,
    Put = 1,
}

impl Kind {
    pub fn from_u8(v: u8) -> Option<Kind> {
        match v {
            0 => Some(Kind::Delete),
            1 => Some(Kind::Put),
            _ => None,
        }
    }
}

pub fn encode_trailer(seq: u64, kind: Kind) -> [u8; 8] {
    debug_assert!(seq <= MAX_SEQ);
    (!((seq << 8) | kind as u64)).to_be_bytes()
}

/// Build an internal key.
pub fn make_internal_key(user_key: &[u8], seq: u64, kind: Kind) -> Vec<u8> {
    let mut k = Vec::with_capacity(user_key.len() + TRAILER_LEN);
    k.extend_from_slice(user_key);
    k.extend_from_slice(&encode_trailer(seq, kind));
    k
}

/// The internal key that sorts before every version of `user_key`: used as
/// a seek target for point lookups and range-scan starts.
pub fn seek_key(user_key: &[u8]) -> Vec<u8> {
    make_internal_key(user_key, MAX_SEQ, Kind::Put)
}

#[inline]
pub fn user_key(internal: &[u8]) -> &[u8] {
    debug_assert!(internal.len() >= TRAILER_LEN);
    &internal[..internal.len() - TRAILER_LEN]
}

/// Decode `(seq, kind)`. `None` if the kind byte is not a known kind.
#[inline]
pub fn decode_trailer(internal: &[u8]) -> Option<(u64, Kind)> {
    let n = internal.len();
    debug_assert!(n >= TRAILER_LEN);
    let t = !u64::from_be_bytes(internal[n - TRAILER_LEN..].try_into().unwrap());
    Kind::from_u8((t & 0xff) as u8).map(|k| (t >> 8, k))
}

/// User key ascending, then sequence descending.
#[inline]
pub fn internal_cmp(a: &[u8], b: &[u8]) -> Ordering {
    match user_key(a).cmp(user_key(b)) {
        Ordering::Equal => a[a.len() - TRAILER_LEN..].cmp(&b[b.len() - TRAILER_LEN..]),
        o => o,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trailer_round_trip() {
        for (seq, kind) in [(0, Kind::Put), (1, Kind::Delete), (MAX_SEQ, Kind::Put)] {
            let k = make_internal_key(b"abc", seq, kind);
            assert_eq!(user_key(&k), b"abc");
            assert_eq!(decode_trailer(&k), Some((seq, kind)));
        }
    }

    #[test]
    fn ordering_is_user_key_asc_then_seq_desc() {
        let a1 = make_internal_key(b"a", 1, Kind::Put);
        let a5 = make_internal_key(b"a", 5, Kind::Put);
        let ab1 = make_internal_key(b"ab", 1, Kind::Put);
        let b0 = make_internal_key(b"b", 0, Kind::Delete);
        assert_eq!(internal_cmp(&a5, &a1), Ordering::Less);
        assert_eq!(internal_cmp(&a1, &ab1), Ordering::Less);
        assert_eq!(internal_cmp(&ab1, &b0), Ordering::Less);
        assert_eq!(internal_cmp(&a1, &a1), Ordering::Equal);
        // The seek key sorts before every real version of the same user key.
        assert_eq!(internal_cmp(&seek_key(b"a"), &a5), Ordering::Less);
        // Different-length user keys: "a" < "a\x00" even though a raw
        // bytewise compare of the full internal keys could disagree.
        let a_nul = make_internal_key(b"a\x00", 1, Kind::Put);
        assert_eq!(internal_cmp(&a1, &a_nul), Ordering::Less);
    }
}

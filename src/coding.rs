//! Fixed and variable-length integer encoding used by blocks, WAL and footer.

pub fn put_varint(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

/// Decode a varint at `buf[*pos..]`, advancing `pos`. `None` on truncation
/// or an over-long encoding.
pub fn get_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut result: u64 = 0;
    let mut shift = 0;
    while *pos < buf.len() && shift < 64 {
        let b = buf[*pos];
        *pos += 1;
        result |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return Some(result);
        }
        shift += 7;
    }
    None
}

/// How much room to reserve for `n` items a decoder was told to expect,
/// with `left` bytes still unread. The count comes off the wire or the
/// disk, so it is not trusted: every item takes at least one byte, and
/// past a modest size the vector can grow as items really arrive. A frame
/// of a few bytes that claims 2^60 items then fails at its first missing
/// item, without asking the allocator for the lot first.
pub fn claimed(n: u64, left: usize) -> usize {
    const MOST: usize = 1024;
    usize::try_from(n).unwrap_or(usize::MAX).min(left).min(MOST)
}

pub fn put_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

pub fn put_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

pub fn get_u32(buf: &[u8]) -> u32 {
    u32::from_le_bytes(buf[..4].try_into().unwrap())
}

pub fn get_u64(buf: &[u8]) -> u64 {
    u64::from_le_bytes(buf[..8].try_into().unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_reserved_for_a_claimed_count_is_bounded() {
        assert_eq!(claimed(0, 100), 0);
        assert_eq!(claimed(3, 100), 3);
        // No more items than bytes left.
        assert_eq!(claimed(50, 7), 7);
        assert_eq!(claimed(u64::MAX, 0), 0);
        // And never more than a fixed amount up front.
        assert_eq!(claimed(1 << 40, 1 << 30), 1024);
        assert_eq!(claimed(u64::MAX, usize::MAX), 1024);
    }

    #[test]
    fn varint_round_trip() {
        let values = [
            0u64,
            1,
            127,
            128,
            300,
            16_383,
            16_384,
            u32::MAX as u64,
            u64::MAX,
        ];
        let mut buf = Vec::new();
        for v in values {
            put_varint(&mut buf, v);
        }
        let mut pos = 0;
        for v in values {
            assert_eq!(get_varint(&buf, &mut pos), Some(v));
        }
        assert_eq!(pos, buf.len());
        assert_eq!(get_varint(&buf, &mut pos), None);
    }

    #[test]
    fn varint_truncated_is_none() {
        let mut buf = Vec::new();
        put_varint(&mut buf, 300);
        let mut pos = 0;
        assert_eq!(get_varint(&buf[..1], &mut pos), None);
    }
}

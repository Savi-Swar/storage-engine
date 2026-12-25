//! Integer encodings for tick columns.

#[inline]
pub fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
pub fn unzigzag(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

#[inline]
pub fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
pub fn get_varint(b: &[u8], pos: &mut usize) -> Option<u64> {
    let mut v = 0u64;
    let mut shift = 0;
    loop {
        let byte = *b.get(*pos)?;
        *pos += 1;
        v |= ((byte & 0x7f) as u64) << shift;
        if byte < 0x80 {
            return Some(v);
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
}

/// The high bit of each byte of a word: set where a varint goes on.
const CONT: u64 = 0x8080_8080_8080_8080;

/// The sum of the eight bytes of `x`, each of which is at most 0x7f.
#[inline]
fn byte_sum(x: u64) -> u64 {
    const EVEN: u64 = 0x00ff_00ff_00ff_00ff;
    // Four 16-bit lanes of at most 254 each, then their sum in the top lane.
    let pairs = (x & EVEN) + ((x >> 8) & EVEN);
    pairs.wrapping_mul(0x0001_0001_0001_0001) >> 48
}

/// One byte of a column of `u32` varints: add its seven bits to `sum` at
/// `shift`, the position inside the varint it belongs to. `None` for a
/// fifth byte that goes on or holds more than the four bits a `u32` has
/// left.
#[inline]
fn varint_byte(byte: u8, shift: &mut u32, count: &mut u64, sum: &mut u64) -> Option<()> {
    if *shift == 28 && byte > 0x0f {
        return None;
    }
    *sum += ((byte & 0x7f) as u64) << *shift;
    if byte < 0x80 {
        *count += 1;
        *shift = 0;
    } else {
        *shift += 7;
    }
    Some(())
}

/// How many varints `b` holds and their sum, when every one is a `u32`
/// (what [`put_varint`] writes for one: at most five bytes). `None` if `b`
/// ends inside a varint or a value does not fit a `u32`.
///
/// This is the scan of a size column that wants only the count and the
/// sum, so it builds no vector: it takes eight bytes at a time and, while
/// no varint in them is longer than two bytes, adds the first bytes and
/// 128 times the second bytes with a few word operations. A word with a
/// longer varint is taken byte by byte.
pub fn sum_varints_u32(b: &[u8]) -> Option<(u64, u64)> {
    const LOW7: u64 = !CONT;
    let (mut count, mut sum) = (0u64, 0u64);
    // Seven times the number of bytes of the current varint already taken.
    let mut shift = 0u32;
    let (words, tail) = b.as_chunks::<8>();
    for word in words {
        let w = u64::from_le_bytes(*word);
        let cont = w & CONT;
        // The high bit of every byte that follows a byte that goes on: the
        // second bytes, if no varint here is longer than two.
        let second = (cont << 8) | (((shift == 7) as u64) << 7);
        if shift <= 7 && cont & second == 0 {
            let second_low7 = (second >> 7) * 0x7f;
            sum += byte_sum(w & LOW7 & !second_low7) + (byte_sum(w & second_low7) << 7);
            count += (!w & CONT).count_ones() as u64;
            shift = (cont >> 63) as u32 * 7;
        } else {
            for &byte in word {
                varint_byte(byte, &mut shift, &mut count, &mut sum)?;
            }
        }
    }
    for &byte in tail {
        varint_byte(byte, &mut shift, &mut count, &mut sum)?;
    }
    (shift == 0).then_some((count, sum))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One varint at a time, as `Chunk::sizes` reads the column.
    fn reference(b: &[u8]) -> Option<(u64, u64)> {
        let (mut pos, mut count, mut sum) = (0, 0u64, 0u64);
        while pos < b.len() {
            let start = pos;
            let v = get_varint(b, &mut pos)?;
            if v > u32::MAX as u64 || pos - start > 5 {
                return None;
            }
            count += 1;
            sum += v;
        }
        Some((count, sum))
    }

    #[test]
    fn sum_varints_reads_the_values_at_every_length_boundary() {
        let edges = [
            0u32,
            1,
            127,
            128,
            16_383,
            16_384,
            2_097_151,
            2_097_152,
            268_435_455,
            268_435_456,
            u32::MAX,
        ];
        // Each value alone, at each offset into a word behind one-byte values.
        for v in edges {
            for lead in 0..17 {
                let mut b = vec![5u8; lead];
                put_varint(&mut b, v as u64);
                assert_eq!(
                    sum_varints_u32(&b),
                    Some((lead as u64 + 1, 5 * lead as u64 + v as u64)),
                    "{v} after {lead} one-byte values"
                );
                b.extend_from_slice(&[9u8; 11]);
                assert_eq!(
                    sum_varints_u32(&b),
                    Some((lead as u64 + 12, 5 * lead as u64 + v as u64 + 99)),
                    "{v} after {lead} one-byte values and before 11"
                );
            }
        }
        // Every pair, so each length follows each other length.
        for a in edges {
            for c in edges {
                let mut b = Vec::new();
                for v in [a, c, a, a, c, c, a] {
                    put_varint(&mut b, v as u64);
                }
                assert_eq!(
                    sum_varints_u32(&b),
                    Some((7, 4 * a as u64 + 3 * c as u64)),
                    "{a} and {c}"
                );
            }
        }
        assert_eq!(sum_varints_u32(&[]), Some((0, 0)));
    }

    #[test]
    fn sum_varints_equals_one_varint_at_a_time_on_random_columns() {
        let mut x = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for round in 0..4_000 {
            let n = (next() % 70) as usize;
            // Mostly one- and two-byte values (the word path), with longer
            // ones mixed in at a rate that changes per round.
            let long_one_in = 1 + next() % 40;
            let mut b = Vec::new();
            let (mut count, mut sum) = (0u64, 0u64);
            for _ in 0..n {
                let r = next();
                let v = if r % long_one_in == 0 {
                    (r >> 8) as u32 >> ((r >> 40) % 32)
                } else if r & 1 == 0 {
                    (r >> 8) as u32 % 128
                } else {
                    (r >> 8) as u32 % 16_384
                };
                put_varint(&mut b, v as u64);
                count += 1;
                sum += v as u64;
            }
            assert_eq!(sum_varints_u32(&b), Some((count, sum)), "round {round}");
            assert_eq!(reference(&b), Some((count, sum)), "round {round}");
            // Any bytes at all: the same answer or the same refusal as the
            // one-at-a-time reader, also for a column cut inside a varint.
            let cut = if b.is_empty() {
                0
            } else {
                next() as usize % b.len()
            };
            assert_eq!(
                sum_varints_u32(&b[..cut]),
                reference(&b[..cut]),
                "round {round} cut {cut}"
            );
            let noise: Vec<u8> = (0..n).map(|_| (next() >> 13) as u8).collect();
            assert_eq!(
                sum_varints_u32(&noise),
                reference(&noise),
                "round {round} noise {noise:?}"
            );
        }
    }

    #[test]
    fn sum_varints_refuses_what_is_not_a_u32_column() {
        // Ends inside a varint, at each place in a word.
        for lead in 0..17 {
            let mut b = vec![1u8; lead];
            b.push(0x80);
            assert_eq!(sum_varints_u32(&b), None, "after {lead}");
            b.push(0x80);
            assert_eq!(sum_varints_u32(&b), None, "after {lead}");
        }
        // One past u32::MAX, and a value of six bytes.
        for lead in 0..17 {
            let mut b = vec![1u8; lead];
            put_varint(&mut b, u32::MAX as u64 + 1);
            b.extend_from_slice(&[1u8; 9]);
            assert_eq!(sum_varints_u32(&b), None, "after {lead}");
            let mut b = vec![1u8; lead];
            b.extend_from_slice(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x00]);
            b.extend_from_slice(&[1u8; 9]);
            assert_eq!(sum_varints_u32(&b), None, "after {lead}");
        }
    }

    #[test]
    fn round_trips() {
        for v in [
            0i64,
            1,
            -1,
            63,
            -64,
            64,
            i64::MAX,
            i64::MIN,
            1 << 40,
            -(1 << 40),
        ] {
            assert_eq!(unzigzag(zigzag(v)), v);
            let mut b = Vec::new();
            put_varint(&mut b, zigzag(v));
            let mut p = 0;
            assert_eq!(get_varint(&b, &mut p), Some(zigzag(v)));
            assert_eq!(p, b.len());
        }
        assert_eq!(zigzag(-1), 1);
        assert_eq!(get_varint(&[0x80], &mut 0), None);
    }
}

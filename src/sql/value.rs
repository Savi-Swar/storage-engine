//! SQL values, their types, comparison, and the two encodings: an
//! order-preserving key encoding (so a range scan on the engine is a range
//! scan on the SQL key) and a compact tuple encoding for row values.

use crate::coding::{get_varint, put_varint};
use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Type {
    Int,
    Float,
    Text,
    Bytes,
    Timestamp,
    Bool,
}

impl Type {
    pub fn parse(name: &str) -> Option<Type> {
        Some(match name.to_ascii_uppercase().as_str() {
            "INT" | "INTEGER" | "BIGINT" | "SMALLINT" => Type::Int,
            "FLOAT" | "DOUBLE" | "REAL" => Type::Float,
            "TEXT" | "STRING" | "VARCHAR" | "CHAR" => Type::Text,
            "BYTES" | "BLOB" => Type::Bytes,
            "TIMESTAMP" => Type::Timestamp,
            "BOOL" | "BOOLEAN" => Type::Bool,
            _ => return None,
        })
    }
}

impl fmt::Display for Type {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Type::Int => "INT",
            Type::Float => "FLOAT",
            Type::Text => "TEXT",
            Type::Bytes => "BYTES",
            Type::Timestamp => "TIMESTAMP",
            Type::Bool => "BOOL",
        };
        f.write_str(s)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub enum Value {
    #[default]
    Null,
    Int(i64),
    Float(f64),
    Text(String),
    Bytes(Vec<u8>),
    Timestamp(i64),
    Bool(bool),
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    pub fn type_of(&self) -> Option<Type> {
        Some(match self {
            Value::Null => return None,
            Value::Int(_) => Type::Int,
            Value::Float(_) => Type::Float,
            Value::Text(_) => Type::Text,
            Value::Bytes(_) => Type::Bytes,
            Value::Timestamp(_) => Type::Timestamp,
            Value::Bool(_) => Type::Bool,
        })
    }

    /// Coerce a literal into a column's type where SQL allows it (integer
    /// literals into FLOAT and TIMESTAMP columns, text into BYTES).
    ///
    /// A FLOAT -0.0 becomes 0.0. Every value written to a column and every
    /// constant a lookup is built from passes through here, and the key
    /// encoding spells the two zeros differently, so letting -0.0 through
    /// would give one value two keys: a second primary-key row, and index
    /// entries a lookup on 0.0 does not find.
    pub fn coerce(self, ty: Type) -> Result<Value> {
        Ok(match (self, ty) {
            (Value::Null, _) => Value::Null,
            (Value::Float(f), Type::Float) => Value::Float(if f == 0.0 { 0.0 } else { f }),
            (Value::Int(i), Type::Float) => Value::Float(i as f64),
            (Value::Int(i), Type::Timestamp) => Value::Timestamp(i),
            (Value::Timestamp(i), Type::Int) => Value::Int(i),
            (Value::Text(s), Type::Bytes) => Value::Bytes(s.into_bytes()),
            (v, t) if v.type_of() == Some(t) => v,
            (v, t) => {
                return Err(Error::InvalidArgument(format!(
                    "cannot store {} in a {t} column",
                    v.type_of().unwrap()
                )))
            }
        })
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Int(i) | Value::Timestamp(i) => Some(*i as f64),
            Value::Float(f) => Some(*f),
            _ => None,
        }
    }

    pub fn truthy(&self) -> bool {
        matches!(self, Value::Bool(true))
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => f.write_str("NULL"),
            Value::Int(i) | Value::Timestamp(i) => write!(f, "{i}"),
            Value::Float(x) => {
                if x.fract() == 0.0 && x.abs() < 1e15 {
                    write!(f, "{x:.1}")
                } else {
                    write!(f, "{x}")
                }
            }
            Value::Text(s) => f.write_str(s),
            Value::Bytes(b) => {
                f.write_str("x'")?;
                for x in b {
                    write!(f, "{x:02x}")?;
                }
                f.write_str("'")
            }
            Value::Bool(b) => f.write_str(if *b { "true" } else { "false" }),
        }
    }
}

/// Three-valued comparison: `None` when either side is NULL or the types
/// are incomparable.
pub fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    use Value::*;
    match (a, b) {
        (Null, _) | (_, Null) => None,
        (Int(x), Int(y))
        | (Timestamp(x), Timestamp(y))
        | (Int(x), Timestamp(y))
        | (Timestamp(x), Int(y)) => Some(x.cmp(y)),
        (Float(x), Float(y)) => x.partial_cmp(y),
        (Int(x), Float(y)) | (Timestamp(x), Float(y)) => (*x as f64).partial_cmp(y),
        (Float(x), Int(y)) | (Float(x), Timestamp(y)) => x.partial_cmp(&(*y as f64)),
        (Text(x), Text(y)) => Some(x.cmp(y)),
        (Bytes(x), Bytes(y)) => Some(x.cmp(y)),
        (Bool(x), Bool(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// Total order for sorting: NULLs first, then by `compare`, incomparable
/// types ordered by type tag so the sort is still well defined.
pub fn total_cmp(a: &Value, b: &Value) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => return Ordering::Equal,
        (true, false) => return Ordering::Less,
        (false, true) => return Ordering::Greater,
        _ => {}
    }
    compare(a, b).unwrap_or_else(|| tag(a).cmp(&tag(b)))
}

fn tag(v: &Value) -> u8 {
    match v {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Int(_) => 2,
        Value::Timestamp(_) => 2,
        Value::Float(_) => 3,
        Value::Text(_) => 4,
        Value::Bytes(_) => 5,
    }
}

// ---- key encoding -------------------------------------------------------

const K_NULL: u8 = 0x00;
const K_VALUE: u8 = 0x01;

/// Append `v` in an encoding whose byte order equals the value order within
/// a type (NULL sorts first). INT/TIMESTAMP: sign-flipped big-endian.
/// FLOAT: IEEE bits, all bits flipped for negatives, sign bit flipped for
/// positives. TEXT/BYTES: `0x00` escaped as `0x00 0xff`, terminated by
/// `0x00 0x00` so a prefix sorts before its extensions. BOOL: one byte.
///
/// The encoding is exact: -0.0 and 0.0 get different bytes although they
/// compare equal. Stored keys rely on that (a row is deleted under the
/// bytes it was written with). The two zeros are kept apart from keys one
/// step earlier: [`Value::coerce`] turns -0.0 into 0.0 on the way into a
/// FLOAT column or a lookup on one. For hashing and grouping, where the
/// value may be computed, use [`encode_eq_key`].
pub fn encode_key(buf: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Null => buf.push(K_NULL),
        Value::Int(i) | Value::Timestamp(i) => {
            buf.push(K_VALUE);
            buf.extend_from_slice(&((*i as u64) ^ (1 << 63)).to_be_bytes());
        }
        Value::Float(f) => {
            buf.push(K_VALUE);
            let bits = f.to_bits();
            let enc = if bits >> 63 == 1 {
                !bits
            } else {
                bits ^ (1 << 63)
            };
            buf.extend_from_slice(&enc.to_be_bytes());
        }
        Value::Text(s) => {
            buf.push(K_VALUE);
            encode_bytes(buf, s.as_bytes());
        }
        Value::Bytes(b) => {
            buf.push(K_VALUE);
            encode_bytes(buf, b);
        }
        Value::Bool(b) => {
            buf.push(K_VALUE);
            buf.push(*b as u8);
        }
    }
}

fn encode_bytes(buf: &mut Vec<u8>, b: &[u8]) {
    for &x in b {
        buf.push(x);
        if x == 0 {
            buf.push(0xff);
        }
    }
    buf.push(0);
    buf.push(0);
}

/// [`encode_key`] for a hash or group key: values that compare equal get
/// equal bytes, so -0.0 is written as 0.0. Not for stored keys.
pub fn encode_eq_key(buf: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Float(f) if *f == 0.0 => encode_key(buf, &Value::Float(0.0)),
        v => encode_key(buf, v),
    }
}

/// Inverse of [`encode_key`] for one value of type `ty`.
pub fn decode_key(buf: &[u8], pos: &mut usize, ty: Type) -> Result<Value> {
    let bad = || Error::Corruption("bad key encoding".into());
    let tag = *buf.get(*pos).ok_or_else(bad)?;
    *pos += 1;
    if tag == K_NULL {
        return Ok(Value::Null);
    }
    if tag != K_VALUE {
        return Err(bad());
    }
    Ok(match ty {
        Type::Int | Type::Timestamp => {
            let b: [u8; 8] = buf.get(*pos..*pos + 8).ok_or_else(bad)?.try_into().unwrap();
            *pos += 8;
            let i = (u64::from_be_bytes(b) ^ (1 << 63)) as i64;
            if ty == Type::Int {
                Value::Int(i)
            } else {
                Value::Timestamp(i)
            }
        }
        Type::Float => {
            let b: [u8; 8] = buf.get(*pos..*pos + 8).ok_or_else(bad)?.try_into().unwrap();
            *pos += 8;
            let enc = u64::from_be_bytes(b);
            let bits = if enc >> 63 == 1 {
                enc ^ (1 << 63)
            } else {
                !enc
            };
            Value::Float(f64::from_bits(bits))
        }
        Type::Text | Type::Bytes => {
            let mut out = Vec::new();
            loop {
                let x = *buf.get(*pos).ok_or_else(bad)?;
                *pos += 1;
                if x != 0 {
                    out.push(x);
                    continue;
                }
                let y = *buf.get(*pos).ok_or_else(bad)?;
                *pos += 1;
                match y {
                    0xff => out.push(0),
                    0x00 => break,
                    _ => return Err(bad()),
                }
            }
            if ty == Type::Text {
                Value::Text(String::from_utf8(out).map_err(|_| bad())?)
            } else {
                Value::Bytes(out)
            }
        }
        Type::Bool => {
            let x = *buf.get(*pos).ok_or_else(bad)?;
            *pos += 1;
            Value::Bool(x != 0)
        }
    })
}

// ---- tuple encoding -----------------------------------------------------

/// Row values: `2 u8 | varint count | null bitmap | per non-null value:
/// varint len | bytes`. Format 1 (written before `ALTER TABLE` existed)
/// has no count; its count is the table's column count at the time.
pub fn encode_tuple(values: &[Value]) -> Vec<u8> {
    let mut out = vec![2u8];
    put_varint(&mut out, values.len() as u64);
    let nbytes = values.len().div_ceil(8);
    let bitmap_at = out.len();
    out.resize(bitmap_at + nbytes, 0);
    for (i, v) in values.iter().enumerate() {
        if v.is_null() {
            out[bitmap_at + i / 8] |= 1 << (i % 8);
            continue;
        }
        let bytes: Vec<u8> = match v {
            Value::Null => unreachable!(),
            Value::Int(i) | Value::Timestamp(i) => i.to_le_bytes().to_vec(),
            Value::Float(f) => f.to_le_bytes().to_vec(),
            Value::Text(s) => s.as_bytes().to_vec(),
            Value::Bytes(b) => b.clone(),
            Value::Bool(b) => vec![*b as u8],
        };
        put_varint(&mut out, bytes.len() as u64);
        out.extend_from_slice(&bytes);
    }
    out
}

/// Decode a tuple written for (a prefix of) `types`. Returns the values
/// it holds; a tuple written before columns were added holds fewer than
/// `types.len()` and the caller fills in the rest. `v1_len` is the value
/// count of format-1 tuples (no count of their own).
pub fn decode_tuple_prefix(buf: &[u8], types: &[Type], v1_len: usize) -> Result<Vec<Value>> {
    let bad = || Error::Corruption("bad tuple encoding".into());
    let (n, mut pos) = match buf.first() {
        Some(1) => (v1_len, 1),
        Some(2) => {
            let mut pos = 1;
            (get_varint(buf, &mut pos).ok_or_else(bad)? as usize, pos)
        }
        _ => return Err(bad()),
    };
    if n > types.len() {
        return Err(bad());
    }
    let types = &types[..n];
    let nbytes = n.div_ceil(8);
    let bitmap = buf.get(pos..pos + nbytes).ok_or_else(bad)?;
    pos += nbytes;
    let mut out = Vec::with_capacity(types.len());
    for (i, ty) in types.iter().enumerate() {
        if bitmap[i / 8] & (1 << (i % 8)) != 0 {
            out.push(Value::Null);
            continue;
        }
        let len = get_varint(buf, &mut pos).ok_or_else(bad)? as usize;
        let b = buf.get(pos..pos + len).ok_or_else(bad)?;
        pos += len;
        out.push(match ty {
            Type::Int => Value::Int(i64::from_le_bytes(b.try_into().map_err(|_| bad())?)),
            Type::Timestamp => {
                Value::Timestamp(i64::from_le_bytes(b.try_into().map_err(|_| bad())?))
            }
            Type::Float => Value::Float(f64::from_le_bytes(b.try_into().map_err(|_| bad())?)),
            Type::Text => Value::Text(String::from_utf8(b.to_vec()).map_err(|_| bad())?),
            Type::Bytes => Value::Bytes(b.to_vec()),
            Type::Bool => Value::Bool(b.first().copied().unwrap_or(0) != 0),
        });
    }
    Ok(out)
}

/// Decode a tuple holding exactly `types` (format 1 or 2).
pub fn decode_tuple(buf: &[u8], types: &[Type]) -> Result<Vec<Value>> {
    let v = decode_tuple_prefix(buf, types, types.len())?;
    if v.len() != types.len() {
        return Err(Error::Corruption(
            "tuple has fewer values than expected".into(),
        ));
    }
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enc(v: &Value) -> Vec<u8> {
        let mut b = Vec::new();
        encode_key(&mut b, v);
        b
    }

    #[test]
    fn key_encoding_preserves_order_and_round_trips() {
        let ints = [i64::MIN, -1_000_000, -1, 0, 1, 42, 1 << 40, i64::MAX];
        for w in ints.windows(2) {
            assert!(enc(&Value::Int(w[0])) < enc(&Value::Int(w[1])), "{w:?}");
        }
        let floats = [
            f64::NEG_INFINITY,
            -1e300,
            -2.5,
            -0.0,
            0.0,
            1e-300,
            1.0,
            2.5,
            1e300,
            f64::INFINITY,
        ];
        for w in floats.windows(2) {
            assert!(
                enc(&Value::Float(w[0])) <= enc(&Value::Float(w[1])),
                "{w:?}"
            );
        }
        // The stored encoding is exact, so a row written with -0.0 in its
        // key can still be addressed; in order, -0.0 sits just below 0.0.
        assert!(enc(&Value::Float(-0.0)) < enc(&Value::Float(0.0)));
        assert!(enc(&Value::Float(-1e-300)) < enc(&Value::Float(-0.0)));
        let mut p = 0;
        match decode_key(&enc(&Value::Float(-0.0)), &mut p, Type::Float).unwrap() {
            Value::Float(f) => assert!(f == 0.0 && f.is_sign_negative()),
            v => panic!("{v:?}"),
        }
        // A hash or group key has one spelling for the two zeros.
        let eq = |v: &Value| {
            let mut b = Vec::new();
            encode_eq_key(&mut b, v);
            b
        };
        assert_eq!(eq(&Value::Float(-0.0)), eq(&Value::Float(0.0)));
        assert_eq!(eq(&Value::Float(0.0)), enc(&Value::Float(0.0)));
        assert_eq!(eq(&Value::Float(-1.5)), enc(&Value::Float(-1.5)));
        assert_eq!(eq(&Value::Int(0)), enc(&Value::Int(0)));
        // A value on its way into a FLOAT column loses the sign of zero,
        // and nothing else changes.
        match Value::Float(-0.0).coerce(Type::Float).unwrap() {
            Value::Float(f) => assert!(f == 0.0 && f.is_sign_positive()),
            v => panic!("{v:?}"),
        }
        match Value::Float(-1.5).coerce(Type::Float).unwrap() {
            Value::Float(f) => assert_eq!(f, -1.5),
            v => panic!("{v:?}"),
        }
        let texts = ["", "a", "a\u{0}", "a\u{0}b", "aa", "ab", "b"];
        for w in texts.windows(2) {
            assert!(
                enc(&Value::Text(w[0].into())) < enc(&Value::Text(w[1].into())),
                "{w:?}"
            );
        }
        assert!(enc(&Value::Null) < enc(&Value::Int(i64::MIN)));
        for v in [
            Value::Int(-7),
            Value::Float(-2.5),
            Value::Text("x\u{0}y".into()),
            Value::Bytes(vec![0, 0, 1, 0xff]),
            Value::Bool(true),
            Value::Timestamp(1_700_000_000_000_000_000),
            Value::Null,
        ] {
            let b = enc(&v);
            let mut p = 0;
            let ty = v.type_of().unwrap_or(Type::Int);
            assert_eq!(decode_key(&b, &mut p, ty).unwrap(), v);
            assert_eq!(p, b.len());
        }
    }

    #[test]
    fn tuple_round_trip() {
        let types = [
            Type::Int,
            Type::Text,
            Type::Float,
            Type::Bool,
            Type::Bytes,
            Type::Timestamp,
            Type::Int,
            Type::Int,
            Type::Text,
        ];
        let vals = vec![
            Value::Int(5),
            Value::Null,
            Value::Float(1.5),
            Value::Bool(false),
            Value::Bytes(vec![9, 8]),
            Value::Timestamp(7),
            Value::Int(-1),
            Value::Null,
            Value::Text("nine".into()),
        ];
        assert_eq!(decode_tuple(&encode_tuple(&vals), &types).unwrap(), vals);
    }

    #[test]
    fn older_tuples_decode_after_columns_are_added() {
        // Format 1, two values (Int 7, NULL): no count byte.
        let mut v1 = vec![1u8, 0b10];
        put_varint(&mut v1, 8);
        v1.extend_from_slice(&7i64.to_le_bytes());
        let three = [Type::Int, Type::Text, Type::Bool];
        assert_eq!(
            decode_tuple_prefix(&v1, &three, 2).unwrap(),
            vec![Value::Int(7), Value::Null]
        );
        // Format 2 written for two columns, read with three.
        let v2 = encode_tuple(&[Value::Int(7), Value::Text("a".into())]);
        assert_eq!(
            decode_tuple_prefix(&v2, &three, 0).unwrap(),
            vec![Value::Int(7), Value::Text("a".into())]
        );
        assert!(decode_tuple(&v2, &three).is_err());
        // More values than the schema has columns is corruption.
        assert!(decode_tuple_prefix(&v2, &three[..1], 0).is_err());
    }
}

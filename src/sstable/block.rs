//! Data/index block format.
//!
//! ```text
//! entry    = varint(key_len) varint(val_len) key val
//! block    = entry* | restart_offset u32 * n | n u32
//! on disk  = block | compression u8 | crc32 u32   (trailer added by the table)
//! ```
//! A restart point is recorded every `RESTART_INTERVAL` entries; seeks binary
//! search the restart array then scan forward at most that many entries.

use crate::coding::{get_u32, get_varint, put_u32, put_varint};
use crate::error::{corrupt, Result};
use crate::key::internal_cmp;
use std::cmp::Ordering;
use std::sync::Arc;

pub const RESTART_INTERVAL: usize = 16;

pub struct BlockBuilder {
    buf: Vec<u8>,
    restarts: Vec<u32>,
    counter: usize,
    last_key: Vec<u8>,
    entries: usize,
}

impl Default for BlockBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl BlockBuilder {
    pub fn new() -> BlockBuilder {
        BlockBuilder {
            buf: Vec::with_capacity(8192),
            restarts: vec![0],
            counter: 0,
            last_key: Vec::new(),
            entries: 0,
        }
    }

    pub fn add(&mut self, key: &[u8], value: &[u8]) {
        debug_assert!(self.entries == 0 || internal_cmp(&self.last_key, key) == Ordering::Less);
        if self.counter >= RESTART_INTERVAL {
            self.restarts.push(self.buf.len() as u32);
            self.counter = 0;
        }
        put_varint(&mut self.buf, key.len() as u64);
        put_varint(&mut self.buf, value.len() as u64);
        self.buf.extend_from_slice(key);
        self.buf.extend_from_slice(value);
        self.counter += 1;
        self.entries += 1;
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
    }

    pub fn is_empty(&self) -> bool {
        self.entries == 0
    }

    /// Bytes the finished block would occupy (before the trailer).
    pub fn size_estimate(&self) -> usize {
        self.buf.len() + self.restarts.len() * 4 + 4
    }

    pub fn last_key(&self) -> &[u8] {
        &self.last_key
    }

    pub fn finish(&mut self) -> Vec<u8> {
        let mut out = std::mem::take(&mut self.buf);
        for r in &self.restarts {
            put_u32(&mut out, *r);
        }
        put_u32(&mut out, self.restarts.len() as u32);
        self.restarts.clear();
        self.restarts.push(0);
        self.counter = 0;
        self.entries = 0;
        self.last_key.clear();
        out
    }
}

/// A decoded, checksum-verified block held in memory.
pub struct Block {
    data: Vec<u8>,
    restarts_off: usize,
    num_restarts: usize,
}

impl Block {
    pub fn new(data: Vec<u8>) -> Result<Block> {
        if data.len() < 4 {
            return corrupt("block shorter than restart count");
        }
        let num_restarts = get_u32(&data[data.len() - 4..]) as usize;
        let restarts_bytes = num_restarts
            .checked_mul(4)
            .ok_or(())
            .or_else(|_| corrupt("restart count"))?;
        if restarts_bytes + 4 > data.len() || num_restarts == 0 {
            return corrupt("bad restart array");
        }
        let restarts_off = data.len() - 4 - restarts_bytes;
        Ok(Block {
            data,
            restarts_off,
            num_restarts,
        })
    }

    pub fn size(&self) -> usize {
        self.data.len()
    }

    fn restart(&self, i: usize) -> usize {
        get_u32(&self.data[self.restarts_off + i * 4..]) as usize
    }

    /// Decode the entry at `off`: `(key, value, next_off)`.
    fn entry(&self, off: usize) -> Result<(&[u8], &[u8], usize)> {
        let mut pos = off;
        let limit = self.restarts_off;
        let klen = get_varint(&self.data[..limit], &mut pos)
            .ok_or(())
            .or_else(|_| corrupt("entry key len"))? as usize;
        let vlen = get_varint(&self.data[..limit], &mut pos)
            .ok_or(())
            .or_else(|_| corrupt("entry val len"))? as usize;
        if pos + klen + vlen > limit {
            return corrupt("entry overruns block");
        }
        let key = &self.data[pos..pos + klen];
        let value = &self.data[pos + klen..pos + klen + vlen];
        Ok((key, value, pos + klen + vlen))
    }

    pub fn iter(self: &Arc<Self>) -> BlockIter {
        BlockIter {
            block: self.clone(),
            off: usize::MAX,
            next_off: 0,
            key: Vec::new(),
            val: (0, 0),
        }
    }
}

pub struct BlockIter {
    block: Arc<Block>,
    /// Offset of the current entry; `usize::MAX` when invalid.
    off: usize,
    next_off: usize,
    key: Vec<u8>,
    val: (usize, usize),
}

#[allow(clippy::should_implement_trait)]
impl BlockIter {
    pub fn valid(&self) -> bool {
        self.off != usize::MAX
    }

    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub fn value(&self) -> &[u8] {
        &self.block.data[self.val.0..self.val.1]
    }

    fn parse_at(&mut self, off: usize) -> Result<()> {
        if off >= self.block.restarts_off {
            self.off = usize::MAX;
            return Ok(());
        }
        let (k, v, next) = self.block.entry(off)?;
        self.key.clear();
        self.key.extend_from_slice(k);
        let vstart = next - v.len();
        self.val = (vstart, next);
        self.off = off;
        self.next_off = next;
        Ok(())
    }

    pub fn seek_to_first(&mut self) -> Result<()> {
        self.parse_at(0)
    }

    pub fn next(&mut self) -> Result<()> {
        debug_assert!(self.valid());
        self.parse_at(self.next_off)
    }

    /// Position at the first entry with key >= `target`.
    pub fn seek(&mut self, target: &[u8]) -> Result<()> {
        // Binary search restarts: find the last restart whose key < target.
        let (mut lo, mut hi) = (0usize, self.block.num_restarts - 1);
        while lo < hi {
            let mid = (lo + hi).div_ceil(2);
            let (k, _, _) = self.block.entry(self.block.restart(mid))?;
            if internal_cmp(k, target) == Ordering::Less {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        self.parse_at(self.block.restart(lo))?;
        while self.valid() && internal_cmp(&self.key, target) == Ordering::Less {
            self.next()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::{make_internal_key, Kind};

    fn build(n: u32) -> (Arc<Block>, Vec<Vec<u8>>) {
        let mut b = BlockBuilder::new();
        let keys: Vec<Vec<u8>> = (0..n)
            .map(|i| make_internal_key(format!("k{:04}", i * 2).as_bytes(), 1, Kind::Put))
            .collect();
        for (i, k) in keys.iter().enumerate() {
            b.add(k, format!("v{i}").as_bytes());
        }
        (Arc::new(Block::new(b.finish()).unwrap()), keys)
    }

    #[test]
    fn iterate_and_seek() {
        for n in [1u32, 15, 16, 17, 100] {
            let (block, keys) = build(n);
            let mut it = block.iter();
            it.seek_to_first().unwrap();
            for (i, k) in keys.iter().enumerate() {
                assert!(it.valid());
                assert_eq!(it.key(), k.as_slice());
                assert_eq!(it.value(), format!("v{i}").as_bytes());
                it.next().unwrap();
            }
            assert!(!it.valid());
            // Exact seeks, between-key seeks, before-first and after-last.
            for (i, k) in keys.iter().enumerate() {
                it.seek(k).unwrap();
                assert!(it.valid());
                assert_eq!(it.key(), k.as_slice());
                let between =
                    make_internal_key(format!("k{:04}", i * 2 + 1).as_bytes(), 1, Kind::Put);
                it.seek(&between).unwrap();
                if i + 1 < keys.len() {
                    assert_eq!(it.key(), keys[i + 1].as_slice());
                } else {
                    assert!(!it.valid());
                }
            }
            it.seek(&make_internal_key(b"", 1, Kind::Put)).unwrap();
            assert_eq!(it.key(), keys[0].as_slice());
        }
    }

    #[test]
    fn rejects_garbage() {
        assert!(Block::new(vec![]).is_err());
        assert!(Block::new(vec![0, 0, 0, 0]).is_err());
        assert!(Block::new(vec![1, 0, 0, 0, 200, 0, 0, 0]).is_err()); // restart count overruns
    }
}

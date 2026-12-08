use super::block::{Block, BlockIter};
use super::{BlockHandle, Compression, BLOCK_TRAILER_LEN, FOOTER_LEN, FORMAT_VERSION, MAGIC};
use crate::bloom::Bloom;
use crate::cache::ShardedLru;
use crate::coding::{get_u32, get_u64};
use crate::error::{corrupt, Result};
use std::cmp::Ordering;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

pub type BlockCache = ShardedLru<(u64, u64), Block>;

/// An open SSTable. Cheap to share (`Arc<Table>`); all reads use `pread`,
/// so there is no seek state and concurrent readers need no lock.
pub struct Table {
    file: File,
    file_number: u64,
    file_size: u64,
    index: Arc<Block>,
    filter: Bloom,
    num_entries: u64,
    cache: Option<Arc<BlockCache>>,
}

impl Table {
    pub fn open(path: &Path, file_number: u64, cache: Option<Arc<BlockCache>>) -> Result<Table> {
        let file = File::open(path)?;
        let file_size = file.metadata()?.len();
        if file_size < FOOTER_LEN as u64 {
            return corrupt(format!("table {file_number} too small"));
        }
        let mut footer = [0u8; FOOTER_LEN];
        file.read_exact_at(&mut footer, file_size - FOOTER_LEN as u64)?;
        if get_u64(&footer[40..]) != MAGIC {
            return corrupt(format!("table {file_number} bad magic"));
        }
        if get_u32(&footer[32..]) != FORMAT_VERSION {
            return corrupt(format!("table {file_number} unknown format version"));
        }
        let filter_h = BlockHandle {
            offset: get_u64(&footer[0..]),
            len: get_u32(&footer[8..]),
        };
        let index_h = BlockHandle {
            offset: get_u64(&footer[12..]),
            len: get_u32(&footer[20..]),
        };
        let num_entries = get_u64(&footer[24..]);
        let index = Arc::new(Block::new(Self::read_raw(&file, file_size, index_h)?)?);
        let filter = Bloom::from_bytes(Self::read_raw(&file, file_size, filter_h)?);
        Ok(Table {
            file,
            file_number,
            file_size,
            index,
            filter,
            num_entries,
            cache,
        })
    }

    pub fn num_entries(&self) -> u64 {
        self.num_entries
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    /// Read, verify and (if needed) decompress a block's bytes.
    fn read_raw(file: &File, file_size: u64, h: BlockHandle) -> Result<Vec<u8>> {
        let total = h.len as usize + BLOCK_TRAILER_LEN;
        // A corrupt handle can name any offset, so the end is a checked sum:
        // wrapped, it would pass for a block at the start of the file.
        if h.offset
            .checked_add(total as u64)
            .is_none_or(|end| end > file_size)
        {
            return corrupt("block handle out of range");
        }
        let mut buf = vec![0u8; total];
        file.read_exact_at(&mut buf, h.offset)?;
        let crc = get_u32(&buf[total - 4..]);
        if crc32fast::hash(&buf[..total - 4]) != crc {
            return corrupt(format!("block checksum mismatch at offset {}", h.offset));
        }
        let compression = buf[total - 5];
        buf.truncate(h.len as usize);
        match compression {
            x if x == Compression::None as u8 => Ok(buf),
            x if x == Compression::Lz4 as u8 => {
                lz4_flex::decompress_size_prepended(&buf).or_else(|e| corrupt(format!("lz4: {e}")))
            }
            other => corrupt(format!("unknown compression {other}")),
        }
    }

    fn block(&self, h: BlockHandle) -> Result<Arc<Block>> {
        let key = (self.file_number, h.offset);
        if let Some(c) = &self.cache {
            if let Some(b) = c.get(&key) {
                return Ok(b);
            }
        }
        let b = Arc::new(Block::new(Self::read_raw(&self.file, self.file_size, h)?)?);
        if let Some(c) = &self.cache {
            c.insert(key, b.clone(), b.size());
        }
        Ok(b)
    }

    fn decode_handle(v: &[u8]) -> Result<BlockHandle> {
        if v.len() != 12 {
            return corrupt("index entry size");
        }
        Ok(BlockHandle {
            offset: get_u64(v),
            len: get_u32(&v[8..]),
        })
    }

    pub fn may_contain(&self, user_key: &[u8]) -> bool {
        self.filter.may_contain(user_key)
    }

    /// First entry with internal key >= `target`, if any, as `(key, value)`.
    /// Checks the Bloom filter on `target`'s user key first.
    pub fn get(&self, target: &[u8]) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        if !self.may_contain(crate::key::user_key(target)) {
            return Ok(None);
        }
        let mut idx = self.index.iter();
        idx.seek(target)?;
        if !idx.valid() {
            return Ok(None);
        }
        let block = self.block(Self::decode_handle(idx.value())?)?;
        let mut it = block.iter();
        it.seek(target)?;
        if !it.valid() {
            // target is past this block's last key but the index said the
            // block's last key >= target: cannot happen for a well-formed
            // table. Treat it as absent.
            return Ok(None);
        }
        Ok(Some((it.key().to_vec(), it.value().to_vec())))
    }

    pub fn iter(self: &Arc<Self>) -> TableIter {
        TableIter {
            table: self.clone(),
            index: self.index.iter(),
            data: None,
        }
    }
}

/// Two-level iterator: index block -> data block.
pub struct TableIter {
    table: Arc<Table>,
    index: BlockIter,
    data: Option<BlockIter>,
}

#[allow(clippy::should_implement_trait)]
impl TableIter {
    fn load_data_block(&mut self) -> Result<()> {
        if self.index.valid() {
            let h = Table::decode_handle(self.index.value())?;
            let block = self.table.block(h)?;
            self.data = Some(block.iter());
        } else {
            self.data = None;
        }
        Ok(())
    }

    /// Advance past empty/exhausted data blocks.
    fn skip_empty_forward(&mut self) -> Result<()> {
        loop {
            match &self.data {
                Some(d) if d.valid() => return Ok(()),
                None => return Ok(()),
                Some(_) => {
                    self.index.next()?;
                    self.load_data_block()?;
                    if let Some(d) = &mut self.data {
                        d.seek_to_first()?;
                    }
                }
            }
        }
    }

    pub fn seek_to_first(&mut self) -> Result<()> {
        self.index.seek_to_first()?;
        self.load_data_block()?;
        if let Some(d) = &mut self.data {
            d.seek_to_first()?;
        }
        self.skip_empty_forward()
    }

    pub fn seek(&mut self, target: &[u8]) -> Result<()> {
        self.index.seek(target)?;
        self.load_data_block()?;
        if let Some(d) = &mut self.data {
            d.seek(target)?;
        }
        self.skip_empty_forward()
    }

    pub fn valid(&self) -> bool {
        matches!(&self.data, Some(d) if d.valid())
    }

    pub fn key(&self) -> &[u8] {
        self.data.as_ref().unwrap().key()
    }

    pub fn value(&self) -> &[u8] {
        self.data.as_ref().unwrap().value()
    }

    pub fn next(&mut self) -> Result<()> {
        if let Some(d) = &mut self.data {
            d.next()?;
        }
        self.skip_empty_forward()
    }
}

/// Helper for tests and tools: compare two internal keys.
pub fn cmp(a: &[u8], b: &[u8]) -> Ordering {
    crate::key::internal_cmp(a, b)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::{make_internal_key, Kind};
    use crate::sstable::TableBuilder;

    fn build(
        dir: &Path,
        n: u32,
        compression: Compression,
        cache: Option<Arc<BlockCache>>,
    ) -> (Arc<Table>, Vec<Vec<u8>>) {
        let p = dir.join("000001.sst");
        let mut b = TableBuilder::create(&p, 4096, 10, compression).unwrap();
        let keys: Vec<Vec<u8>> = (0..n)
            .map(|i| make_internal_key(format!("user{:010}", i * 2).as_bytes(), 7, Kind::Put))
            .collect();
        for (i, k) in keys.iter().enumerate() {
            b.add(k, format!("value-{i}-{}", "x".repeat(i % 50)).as_bytes())
                .unwrap();
        }
        let props = b.finish().unwrap();
        assert_eq!(props.num_entries, n as u64);
        assert_eq!(props.smallest, keys[0]);
        assert_eq!(props.largest, keys[n as usize - 1]);
        assert_eq!(props.file_size, std::fs::metadata(&p).unwrap().len());
        (Arc::new(Table::open(&p, 1, cache).unwrap()), keys)
    }

    #[test]
    fn a_block_handle_whose_end_wraps_is_out_of_range() {
        let dir = tempfile::tempdir().unwrap();
        let (t, _) = build(dir.path(), 100, Compression::None, None);
        // offset + len + trailer wraps to a small number, inside the file.
        for offset in [u64::MAX, u64::MAX - 4, t.file_size() + 1] {
            let h = BlockHandle { offset, len: 8 };
            match Table::read_raw(&t.file, t.file_size, h) {
                Err(crate::error::Error::Corruption(why)) => {
                    assert!(why.contains("out of range"), "{why}")
                }
                other => panic!("offset {offset}: {other:?}"),
            }
        }
    }

    #[test]
    fn write_read_seek_with_and_without_compression() {
        for compression in [Compression::None, Compression::Lz4] {
            let dir = tempfile::tempdir().unwrap();
            let cache = Arc::new(BlockCache::new(1 << 20, 4));
            let (t, keys) = build(dir.path(), 5000, compression, Some(cache.clone()));
            assert_eq!(t.num_entries(), 5000);
            // Point gets: present keys, absent keys (odd numbers), bloom-rejected.
            for (i, k) in keys.iter().enumerate().step_by(37) {
                let (fk, fv) = t.get(k).unwrap().unwrap();
                assert_eq!(fk, *k);
                assert!(fv.starts_with(format!("value-{i}-").as_bytes()));
                let absent =
                    make_internal_key(format!("user{:010}", i * 2 + 1).as_bytes(), 7, Kind::Put);
                match t.get(&absent).unwrap() {
                    None => {}
                    Some((fk, _)) => {
                        assert_ne!(crate::key::user_key(&fk), crate::key::user_key(&absent))
                    }
                }
            }
            assert!(cache.usage() > 0);
            // Full scan in order.
            let mut it = t.iter();
            it.seek_to_first().unwrap();
            for k in &keys {
                assert!(it.valid());
                assert_eq!(it.key(), k.as_slice());
                it.next().unwrap();
            }
            assert!(!it.valid());
            // Seek into the middle and past the end.
            it.seek(&keys[2500]).unwrap();
            assert_eq!(it.key(), keys[2500].as_slice());
            it.seek(&make_internal_key(b"zzz", 1, Kind::Put)).unwrap();
            assert!(!it.valid());
        }
    }

    #[test]
    fn detects_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let (t, keys) = build(dir.path(), 2000, Compression::None, None);
        drop(t);
        let p = dir.path().join("000001.sst");
        let mut data = std::fs::read(&p).unwrap();
        data[100] ^= 0x55; // inside the first data block
        std::fs::write(&p, &data).unwrap();
        let t = Arc::new(Table::open(&p, 1, None).unwrap()); // index + filter are intact
        assert!(matches!(t.get(&keys[0]), Err(crate::Error::Corruption(_))));
        // Smash the footer: open fails.
        let n = data.len();
        data[n - 1] ^= 0xff;
        std::fs::write(&p, &data).unwrap();
        assert!(Table::open(&p, 1, None).is_err());
    }
}

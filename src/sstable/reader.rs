use super::block::{Block, BlockIter};
use super::{BlockHandle, Compression, BLOCK_TRAILER_LEN, FOOTER_LEN, FORMAT_VERSION, MAGIC};
use crate::bloom::Bloom;
use crate::cache::ShardedLru;
use crate::coding::{get_u32, get_u64, get_varint};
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
        if h.offset + total as u64 > file_size {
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

    /// An iterator for a caller that wants keys and no values; see
    /// [`TableKeyIter`].
    pub fn key_iter(self: &Arc<Self>) -> TableKeyIter {
        TableKeyIter {
            table: self.clone(),
            index: self.index.iter(),
            data: None,
            alone: false,
        }
    }

    /// Whether the data block at `h` holds exactly one entry, with a key of
    /// `key_len` bytes, found out without reading the block: from the two
    /// length varints at its start and the compression byte after it
    /// ([`one_entry_fills`]). These few bytes are read without the block's
    /// checksum.
    fn holds_one_entry(&self, h: BlockHandle, key_len: usize) -> Result<bool> {
        if h.offset + h.len as u64 + BLOCK_TRAILER_LEN as u64 > self.file_size {
            return corrupt("block handle out of range");
        }
        let mut compression = [0u8; 1];
        self.file
            .read_exact_at(&mut compression, h.offset + h.len as u64)?;
        // Two varints of at most ten bytes each.
        let mut head = [0u8; 20];
        let n = head.len().min(h.len as usize);
        self.file.read_exact_at(&mut head[..n], h.offset)?;
        Ok(one_entry_fills(&head[..n], compression[0], key_len, h.len))
    }
}

/// Whether a block of `block_len` bytes that starts with `head` and was
/// stored with `compression` is one entry with a key of `key_len` bytes.
///
/// An uncompressed block is its entries, one restart offset for every 16
/// entries and the restart count, so it holds one entry exactly when that
/// entry, one offset and the count fill it. `false` is always a safe
/// answer (the caller then reads the block); `true` is given only when the
/// lengths add up to the byte, and never for a compressed block, whose
/// first bytes are not an entry.
fn one_entry_fills(head: &[u8], compression: u8, key_len: usize, block_len: u32) -> bool {
    if compression != Compression::None as u8 {
        return false;
    }
    let mut pos = 0;
    let (Some(klen), Some(vlen)) = (get_varint(head, &mut pos), get_varint(head, &mut pos)) else {
        return false;
    };
    let one_entry = (pos as u64)
        .checked_add(klen)
        .and_then(|x| x.checked_add(vlen))
        .and_then(|x| x.checked_add(4 + 4));
    klen == key_len as u64 && one_entry == Some(block_len as u64)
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

/// The keys of a table in order, for a caller that reads no values.
///
/// The index block holds the last key of every data block, so a data block
/// with one entry has its key in the index, and this iterator does not read
/// such a block (`Table::holds_one_entry` tells). That is the case of a
/// value larger than the block size, which gets a block to itself: a scan
/// that wants only the keys of large values reads about 21 bytes of each
/// instead of the value. A block with several entries is read as
/// [`TableIter`] reads it. `value` is empty for an entry whose block was
/// not read and the value otherwise; callers must not use it.
pub struct TableKeyIter {
    table: Arc<Table>,
    index: BlockIter,
    /// The current data block, when it was read.
    data: Option<BlockIter>,
    /// The current data block was not read: its one key is the index's.
    alone: bool,
}

#[allow(clippy::should_implement_trait)]
impl TableKeyIter {
    /// Enter the data block the index points at; `data`, if read, is not
    /// positioned yet.
    fn enter_block(&mut self) -> Result<()> {
        self.data = None;
        self.alone = false;
        if !self.index.valid() {
            return Ok(());
        }
        let h = Table::decode_handle(self.index.value())?;
        if self.table.holds_one_entry(h, self.index.key().len())? {
            self.alone = true;
        } else {
            self.data = Some(self.table.block(h)?.iter());
        }
        Ok(())
    }

    /// Advance past exhausted data blocks.
    fn skip_empty_forward(&mut self) -> Result<()> {
        loop {
            match &self.data {
                _ if self.alone => return Ok(()),
                Some(d) if d.valid() => return Ok(()),
                None => return Ok(()),
                Some(_) => {
                    self.index.next()?;
                    self.enter_block()?;
                    if let Some(d) = &mut self.data {
                        d.seek_to_first()?;
                    }
                }
            }
        }
    }

    pub fn seek_to_first(&mut self) -> Result<()> {
        self.index.seek_to_first()?;
        self.enter_block()?;
        if let Some(d) = &mut self.data {
            d.seek_to_first()?;
        }
        self.skip_empty_forward()
    }

    pub fn seek(&mut self, target: &[u8]) -> Result<()> {
        // The first block whose last key is at or after `target`: if it has
        // one entry, that key is the answer.
        self.index.seek(target)?;
        self.enter_block()?;
        if let Some(d) = &mut self.data {
            d.seek(target)?;
        }
        self.skip_empty_forward()
    }

    pub fn valid(&self) -> bool {
        self.alone || matches!(&self.data, Some(d) if d.valid())
    }

    pub fn key(&self) -> &[u8] {
        match &self.data {
            Some(d) => d.key(),
            None => self.index.key(),
        }
    }

    pub fn value(&self) -> &[u8] {
        match &self.data {
            Some(d) => d.value(),
            None => &[],
        }
    }

    pub fn next(&mut self) -> Result<()> {
        if self.alone {
            self.index.next()?;
            self.enter_block()?;
            if let Some(d) = &mut self.data {
                d.seek_to_first()?;
            }
        } else if let Some(d) = &mut self.data {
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

    /// A table of the given value lengths, with 4 KiB blocks.
    fn build_sized(
        dir: &Path,
        lens: &[usize],
        compression: Compression,
        cache: Option<Arc<BlockCache>>,
    ) -> (Arc<Table>, Vec<Vec<u8>>) {
        let p = dir.join("000002.sst");
        let mut b = TableBuilder::create(&p, 4096, 10, compression).unwrap();
        let keys: Vec<Vec<u8>> = (0..lens.len())
            .map(|i| make_internal_key(format!("user{:010}", i * 2).as_bytes(), 7, Kind::Put))
            .collect();
        for (i, (k, len)) in keys.iter().zip(lens).enumerate() {
            // Not compressible to nothing: LZ4 blocks keep some size.
            let v: Vec<u8> = (0..*len).map(|j| (i * 31 + j * j) as u8).collect();
            b.add(k, &v).unwrap();
        }
        b.finish().unwrap();
        (Arc::new(Table::open(&p, 2, cache).unwrap()), keys)
    }

    /// The keys `key_iter` yields from the start, and what it and `iter`
    /// find at a seek to each key, between keys, before the first and past
    /// the last. `iter` runs on a second handle of the file with no block
    /// cache, so that `t`'s cache holds only what `key_iter` read.
    fn check_key_iter(t: &Arc<Table>, dir: &Path, keys: &[Vec<u8>]) {
        let uncached = Arc::new(Table::open(&dir.join("000002.sst"), 2, None).unwrap());
        let mut it = t.key_iter();
        it.seek_to_first().unwrap();
        for k in keys {
            assert!(it.valid());
            assert_eq!(it.key(), k.as_slice());
            it.next().unwrap();
        }
        assert!(!it.valid());
        let mut full = uncached.iter();
        let mut targets: Vec<Vec<u8>> = keys.to_vec();
        for i in 0..keys.len() {
            let between = format!("user{:010}", i * 2 + 1);
            targets.push(make_internal_key(between.as_bytes(), 7, Kind::Put));
        }
        targets.push(make_internal_key(b"", 7, Kind::Put));
        targets.push(make_internal_key(b"zzz", 7, Kind::Put));
        for target in &targets {
            it.seek(target).unwrap();
            full.seek(target).unwrap();
            assert_eq!(it.valid(), full.valid());
            // From a seek on to the end: the same keys.
            while full.valid() {
                assert!(it.valid());
                assert_eq!(it.key(), full.key());
                it.next().unwrap();
                full.next().unwrap();
            }
            assert!(!it.valid());
        }
    }

    #[test]
    fn key_iter_yields_every_key_and_reads_no_block_of_one_entry() {
        // Values over the block size get a block each; small ones share.
        let big = [5000usize, 9000, 4096, 20_000, 4200, 7000];
        let dir = tempfile::tempdir().unwrap();
        let cache = Arc::new(BlockCache::new(8 << 20, 4));
        let (t, keys) = build_sized(dir.path(), &big, Compression::None, Some(cache.clone()));
        check_key_iter(&t, dir.path(), &keys);
        assert_eq!(cache.usage(), 0, "no data block was read for its key");
        // The control: the same walk with values reads every block.
        let mut it = t.iter();
        it.seek_to_first().unwrap();
        while it.valid() {
            it.next().unwrap();
        }
        assert!(cache.usage() >= big.iter().sum::<usize>());

        // Mixed: runs of small values (blocks of several entries, which are
        // read), single large ones between them, a large one first and
        // last, an empty value, and a last block of one small entry.
        let mut rng = 0x9e37_79b9u64;
        for round in 0..20 {
            let mut lens = Vec::new();
            let mut large_alone = 0usize;
            for i in 0..60 {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                let len = match rng % 5 {
                    0 => 4096 + (rng >> 8) as usize % 9000,
                    1 => 0,
                    _ => (rng >> 8) as usize % 700,
                };
                // A large value has its block to itself when the entries
                // before it filled theirs: always after another large one.
                if len >= 4096 && (i == 0 || lens[i - 1] >= 4096) {
                    large_alone += len;
                }
                lens.push(len);
            }
            if round % 2 == 0 {
                lens.push(3);
            }
            for compression in [Compression::None, Compression::Lz4] {
                let dir = tempfile::tempdir().unwrap();
                let cache = Arc::new(BlockCache::new(8 << 20, 4));
                let (t, keys) = build_sized(dir.path(), &lens, compression, Some(cache.clone()));
                check_key_iter(&t, dir.path(), &keys);
                let total: usize = lens.iter().sum();
                if compression == Compression::None {
                    assert!(
                        cache.usage() <= total - large_alone + 64 * lens.len(),
                        "round {round}: {} bytes of blocks read, {total} of values, \
                         {large_alone} of them in blocks of one entry",
                        cache.usage()
                    );
                } else {
                    // A compressed block's first bytes are not an entry: all
                    // of them are read, and the keys are still right.
                    assert!(cache.usage() >= total, "round {round}");
                }
            }
        }
    }

    #[test]
    fn one_entry_fills_only_a_block_of_exactly_one_uncompressed_entry() {
        let none = Compression::None as u8;
        // A key of 35 bytes and a value of 300: lengths 35 and 300 (two
        // bytes), the entry, one restart offset, the restart count.
        let mut head = vec![35u8, 0xac, 0x02];
        head.extend_from_slice(&[7u8; 17]);
        let len = 3 + 35 + 300 + 8;
        assert!(one_entry_fills(&head, none, 35, len));
        // Any other block length means more entries or restarts (or less).
        for other in [len - 1, len + 1, len + 4, len + 38, 0, u32::MAX] {
            assert!(!one_entry_fills(&head, none, 35, other), "{other}");
        }
        // The key is not the one the index has.
        assert!(!one_entry_fills(&head, none, 34, len));
        assert!(!one_entry_fills(&head, none, 36, len));
        // A compressed block is never read as an entry, whatever its first
        // bytes say.
        assert!(!one_entry_fills(&head, Compression::Lz4 as u8, 35, len));
        assert!(!one_entry_fills(&head, 9, 35, len));
        // The lengths are cut off, or too large to add up.
        assert!(!one_entry_fills(&head[..2], none, 35, len));
        assert!(!one_entry_fills(&[], none, 35, len));
        let huge = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
        let mut head = vec![35u8];
        head.extend_from_slice(&huge);
        assert!(!one_entry_fills(&head, none, 35, len));
        // An empty value.
        assert!(one_entry_fills(&[35, 0], none, 35, 2 + 35 + 8));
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

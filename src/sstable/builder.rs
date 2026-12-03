use super::block::BlockBuilder;
use super::{BlockHandle, Compression, FOOTER_LEN, FORMAT_VERSION, MAGIC};
use crate::bloom::{hash64, Bloom};
use crate::coding::{put_u32, put_u64};
use crate::error::Result;
use crate::key::user_key;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

/// What the builder learned about the finished table; stored in the MANIFEST.
#[derive(Clone, Debug)]
pub struct TableProps {
    pub file_size: u64,
    pub num_entries: u64,
    pub smallest: Vec<u8>, // internal keys
    pub largest: Vec<u8>,
}

pub struct TableBuilder {
    out: BufWriter<File>,
    offset: u64,
    data: BlockBuilder,
    index: BlockBuilder,
    key_hashes: Vec<u64>,
    last_user_key: Vec<u8>,
    num_entries: u64,
    smallest: Vec<u8>,
    largest: Vec<u8>,
    block_size: usize,
    bits_per_key: usize,
    compression: Compression,
    scratch: Vec<u8>,
}

impl TableBuilder {
    pub fn create(
        path: &Path,
        block_size: usize,
        bits_per_key: usize,
        compression: Compression,
    ) -> Result<TableBuilder> {
        let f = File::options().create_new(true).write(true).open(path)?;
        Ok(TableBuilder {
            out: BufWriter::with_capacity(1 << 20, f),
            offset: 0,
            data: BlockBuilder::new(),
            index: BlockBuilder::new(),
            key_hashes: Vec::new(),
            last_user_key: Vec::new(),
            num_entries: 0,
            smallest: Vec::new(),
            largest: Vec::new(),
            block_size,
            bits_per_key,
            compression,
            scratch: Vec::new(),
        })
    }

    /// Keys must arrive in strictly increasing internal order.
    pub fn add(&mut self, internal_key: &[u8], value: &[u8]) -> Result<()> {
        if self.num_entries == 0 {
            self.smallest = internal_key.to_vec();
        }
        self.largest.clear();
        self.largest.extend_from_slice(internal_key);
        let uk = user_key(internal_key);
        if self.key_hashes.is_empty() || uk != self.last_user_key.as_slice() {
            self.key_hashes.push(hash64(uk));
            self.last_user_key.clear();
            self.last_user_key.extend_from_slice(uk);
        }
        self.data.add(internal_key, value);
        self.num_entries += 1;
        if self.data.size_estimate() >= self.block_size {
            self.flush_data_block()?;
        }
        Ok(())
    }

    fn flush_data_block(&mut self) -> Result<()> {
        if self.data.is_empty() {
            return Ok(());
        }
        let last_key = self.data.last_key().to_vec();
        let raw = self.data.finish();
        let handle = self.write_block(&raw, self.compression)?;
        let mut hv = Vec::with_capacity(12);
        put_u64(&mut hv, handle.offset);
        put_u32(&mut hv, handle.len);
        self.index.add(&last_key, &hv);
        Ok(())
    }

    fn write_block(&mut self, raw: &[u8], compression: Compression) -> Result<BlockHandle> {
        let payload: &[u8] = match compression {
            Compression::None => raw,
            Compression::Lz4 => {
                self.scratch = lz4_flex::compress_prepend_size(raw);
                &self.scratch
            }
        };
        let mut h = crc32fast::Hasher::new();
        h.update(payload);
        h.update(&[compression as u8]);
        let crc = h.finalize();
        self.out.write_all(payload)?;
        self.out.write_all(&[compression as u8])?;
        self.out.write_all(&crc.to_le_bytes())?;
        let handle = BlockHandle {
            offset: self.offset,
            len: payload.len() as u32,
        };
        self.offset += payload.len() as u64 + 5;
        Ok(handle)
    }

    pub fn num_entries(&self) -> u64 {
        self.num_entries
    }

    /// Bytes written so far plus the pending block: used to cut output files
    /// at the target size during compaction.
    pub fn estimated_size(&self) -> u64 {
        self.offset + self.data.size_estimate() as u64
    }

    pub fn finish(mut self) -> Result<TableProps> {
        self.flush_data_block()?;
        let bloom = Bloom::from_hashes(&self.key_hashes, self.bits_per_key);
        let filter = self.write_block(bloom.as_bytes(), Compression::None)?;
        let index_raw = self.index.finish();
        let index = self.write_block(&index_raw, Compression::None)?;
        let mut footer = Vec::with_capacity(FOOTER_LEN);
        put_u64(&mut footer, filter.offset);
        put_u32(&mut footer, filter.len);
        put_u64(&mut footer, index.offset);
        put_u32(&mut footer, index.len);
        put_u64(&mut footer, self.num_entries);
        put_u32(&mut footer, FORMAT_VERSION);
        put_u32(&mut footer, 0);
        put_u64(&mut footer, MAGIC);
        debug_assert_eq!(footer.len(), FOOTER_LEN);
        self.out.write_all(&footer)?;
        self.offset += FOOTER_LEN as u64;
        self.out.flush()?;
        self.out.get_ref().sync_all()?;
        Ok(TableProps {
            file_size: self.offset,
            num_entries: self.num_entries,
            smallest: self.smallest,
            largest: self.largest,
        })
    }
}

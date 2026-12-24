//! Write-ahead log: one file per memtable, checksummed self-delimiting records.
//!
//! ```text
//! record = crc32 u32 | len u32 | seq u64 | kind u8 | key_len u32 | key | val_len u32 | val
//! ```
//!
//! `crc32` covers everything after it. `len` is the number of bytes after the
//! `len` field. Recovery stops at EOF or at the first record whose length or
//! checksum does not check out; a torn tail is expected after a crash and is
//! reported as `truncated`, not as corruption.

use crate::coding::{get_u32, get_u64, put_u32, put_u64};
use crate::error::Result;
use crate::key::Kind;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncPolicy {
    /// Durable across process crash only (OS page cache). RocksDB's default.
    Never,
    /// `fsync` (on macOS `F_FULLFSYNC`) after every write; durable across
    /// power loss.
    Always,
}

pub struct WalWriter {
    file: std::sync::Arc<File>,
    buf: Vec<u8>,
    bytes_written: u64,
    sync: SyncPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
    pub seq: u64,
    pub kind: Kind,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

const HEADER: usize = 8; // crc + len

impl WalWriter {
    pub fn create(path: &Path, sync: SyncPolicy) -> Result<WalWriter> {
        let file = OpenOptions::new().create_new(true).write(true).open(path)?;
        Ok(WalWriter {
            file: std::sync::Arc::new(file),
            buf: Vec::with_capacity(4096),
            bytes_written: 0,
            sync,
        })
    }

    fn encode_into(buf: &mut Vec<u8>, seq: u64, kind: Kind, key: &[u8], value: &[u8]) {
        let start = buf.len();
        buf.extend_from_slice(&[0u8; HEADER]);
        put_u64(buf, seq);
        buf.push(kind as u8);
        put_u32(buf, key.len() as u32);
        buf.extend_from_slice(key);
        put_u32(buf, value.len() as u32);
        buf.extend_from_slice(value);
        let len = (buf.len() - start - HEADER) as u32;
        buf[start + 4..start + 8].copy_from_slice(&len.to_le_bytes());
        let crc = crc32fast::hash(&buf[start + 4..]);
        buf[start..start + 4].copy_from_slice(&crc.to_le_bytes());
    }

    /// Append one record with a single `write(2)`.
    pub fn append(&mut self, seq: u64, kind: Kind, key: &[u8], value: &[u8]) -> Result<()> {
        self.buf.clear();
        Self::encode_into(&mut self.buf, seq, kind, key, value);
        self.flush_buf()
    }

    /// Append several records with a single `write(2)` (group commit).
    pub fn append_batch<'a>(
        &mut self,
        records: impl IntoIterator<Item = (u64, Kind, &'a [u8], &'a [u8])>,
    ) -> Result<()> {
        self.encode_batch(records);
        self.flush_buf()
    }

    /// The first half of `append_batch`: encode the records into the
    /// buffer. `write_encoded` writes it. Split so the two can be timed
    /// apart (`Db::time_write_path`).
    pub(crate) fn encode_batch<'a>(
        &mut self,
        records: impl IntoIterator<Item = (u64, Kind, &'a [u8], &'a [u8])>,
    ) {
        self.buf.clear();
        for (seq, kind, key, value) in records {
            Self::encode_into(&mut self.buf, seq, kind, key, value);
        }
    }

    /// The second half of `append_batch`: write what `encode_batch` encoded.
    pub(crate) fn write_encoded(&mut self) -> Result<()> {
        self.flush_buf()
    }

    /// Hand out what `encode_batch` encoded, and the file, for another
    /// thread to write (`write_handed`). Until `take_back`, this writer
    /// must not be used.
    pub(crate) fn hand_out(&mut self) -> (std::sync::Arc<File>, Vec<u8>) {
        debug_assert!(self.sync == SyncPolicy::Never);
        (self.file.clone(), std::mem::take(&mut self.buf))
    }

    /// What `flush_buf` does to the file, on a buffer from `hand_out`.
    pub(crate) fn write_handed(file: &File, buf: &[u8]) -> std::io::Result<()> {
        let mut f = file;
        f.write_all(buf)
    }

    /// Take the buffer back after `write_handed`; `written` says whether
    /// the write succeeded.
    pub(crate) fn take_back(&mut self, buf: Vec<u8>, written: bool) {
        if written {
            self.bytes_written += buf.len() as u64;
        }
        self.buf = buf;
    }

    fn flush_buf(&mut self) -> Result<()> {
        (&*self.file).write_all(&self.buf)?;
        self.bytes_written += self.buf.len() as u64;
        if self.sync == SyncPolicy::Always {
            self.file.sync_all()?;
        }
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> {
        self.file.sync_all()?;
        Ok(())
    }

    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }
}

pub struct WalReadResult {
    pub records: Vec<WalRecord>,
    /// True if the file ended in a partial or corrupt record (expected after
    /// a crash mid-write). Everything before it is intact.
    pub truncated: bool,
}

/// Read every intact record from a WAL file.
pub fn read_wal(path: &Path) -> Result<WalReadResult> {
    let mut data = Vec::new();
    File::open(path)?.read_to_end(&mut data)?;
    let mut records = Vec::new();
    let mut pos = 0usize;
    let mut truncated = false;
    while pos < data.len() {
        if data.len() - pos < HEADER {
            truncated = true;
            break;
        }
        let crc = get_u32(&data[pos..]);
        let len = get_u32(&data[pos + 4..]) as usize;
        let body_start = pos + HEADER;
        if len < 8 + 1 + 4 + 4 || data.len() - body_start < len {
            truncated = true;
            break;
        }
        if crc32fast::hash(&data[pos + 4..body_start + len]) != crc {
            truncated = true;
            break;
        }
        let body = &data[body_start..body_start + len];
        let seq = get_u64(body);
        let kind = Kind::from_u8(body[8]);
        let klen = get_u32(&body[9..]) as usize;
        let (kind, ok) = match kind {
            Some(k) => (k, 13 + klen + 4 <= len),
            None => (Kind::Put, false),
        };
        if !ok {
            truncated = true;
            break;
        }
        let key = body[13..13 + klen].to_vec();
        let vlen = get_u32(&body[13 + klen..]) as usize;
        if 17 + klen + vlen != len {
            truncated = true;
            break;
        }
        let value = body[17 + klen..17 + klen + vlen].to_vec();
        records.push(WalRecord {
            seq,
            kind,
            key,
            value,
        });
        pos = body_start + len;
    }
    Ok(WalReadResult { records, truncated })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("000001.log");
        {
            let mut w = WalWriter::create(&p, SyncPolicy::Never).unwrap();
            w.append(1, Kind::Put, b"a", b"1").unwrap();
            w.append_batch([
                (2, Kind::Delete, &b"b"[..], &b""[..]),
                (3, Kind::Put, &b"c"[..], &b"333"[..]),
            ])
            .unwrap();
            assert!(w.bytes_written() > 0);
        }
        let r = read_wal(&p).unwrap();
        assert!(!r.truncated);
        assert_eq!(r.records.len(), 3);
        assert_eq!(r.records[1].kind, Kind::Delete);
        assert_eq!(r.records[2].value, b"333");

        // Chop the last record in half: the first two survive.
        let data = std::fs::read(&p).unwrap();
        std::fs::write(&p, &data[..data.len() - 2]).unwrap();
        let r = read_wal(&p).unwrap();
        assert!(r.truncated);
        assert_eq!(r.records.len(), 2);

        // Flip a byte in the first record: nothing survives, no panic.
        let mut data = std::fs::read(&p).unwrap();
        data[10] ^= 0xff;
        std::fs::write(&p, &data).unwrap();
        let r = read_wal(&p).unwrap();
        assert!(r.truncated);
        assert_eq!(r.records.len(), 0);
    }
}

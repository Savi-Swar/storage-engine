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
//!
//! **Batches.** A `write_batch` of several keys is several records, and it
//! must come back whole or not at all. Every record of a batch except its
//! last has `BATCH_MORE` set in its `kind` byte: "more of this batch
//! follows". Recovery holds such records back until the record that ends
//! their batch, and drops them if the log ends first, at a cut or a bad
//! record. A single put is a batch of one: its `kind` byte is the plain
//! kind, as it always was, so a log written before the flag existed reads
//! as it did (each record its own batch). A binary from before the flag
//! does not know the flagged byte and stops replay at the first batch of
//! two or more records.
//!
//! **A failed write.** If the write or its sync fails, part of the buffer
//! may be in the file. The writer cuts the file back to its length before
//! the write, so what follows a failed batch is never appended behind its
//! remains; if the cut fails too, the writer refuses every later write,
//! and the database gives it no successor (`DbInner::rotate`), so nothing
//! is written until the database is reopened. Whole batches at the front
//! of the failed write may then be in the file: a reopen replays them,
//! though their callers were told the write failed.

use crate::coding::{get_u32, get_u64, put_u32, put_u64};
use crate::error::Result;
use crate::key::Kind;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncPolicy {
    /// Durable across process crash only (OS page cache). RocksDB's default.
    Never,
    /// `fsync` (on macOS `F_FULLFSYNC`) after every write; durable across
    /// power loss.
    Always,
}

pub struct WalWriter {
    /// Shared with the [`WalSlot`]s handed out by `reserve`, which write
    /// their bytes at their own offsets without the writer.
    file: Arc<File>,
    buf: Vec<u8>,
    bytes_written: u64,
    sync: SyncPolicy,
    /// A write failed and the file could not be cut back to its length
    /// before it: nothing more may be appended.
    poisoned: bool,
    #[cfg(test)]
    fault: Option<Fault>,
}

/// Test hook: how the next write goes wrong.
#[cfg(test)]
#[derive(Clone, Copy)]
struct Fault {
    /// This many bytes of the buffer reach the file, then the write fails.
    written: usize,
    /// The cut back to the old length fails as well.
    rollback_fails: bool,
}

/// Set in a record's `kind` byte: more records of the same batch follow.
const BATCH_MORE: u8 = 0x80;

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
            file: Arc::new(file),
            buf: Vec::with_capacity(4096),
            bytes_written: 0,
            sync,
            poisoned: false,
            #[cfg(test)]
            fault: None,
        })
    }

    /// The encoded length of one record: what `encode_into` appends.
    pub(crate) fn record_len(key_len: usize, value_len: usize) -> usize {
        HEADER + 8 + 1 + 4 + key_len + 4 + value_len
    }

    pub(crate) fn encode_into(
        buf: &mut Vec<u8>,
        seq: u64,
        kind: Kind,
        key: &[u8],
        value: &[u8],
        more: bool,
    ) {
        let start = buf.len();
        buf.extend_from_slice(&[0u8; HEADER]);
        put_u64(buf, seq);
        buf.push(kind as u8 | if more { BATCH_MORE } else { 0 });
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
        Self::encode_into(&mut self.buf, seq, kind, key, value, false);
        self.flush_buf()
    }

    /// Append the records as one batch, with a single `write(2)`: recovery
    /// returns all of them or none.
    pub fn append_batch<'a>(
        &mut self,
        records: impl IntoIterator<Item = (u64, Kind, &'a [u8], &'a [u8])>,
    ) -> Result<()> {
        let mut records = records.into_iter().peekable();
        self.buf.clear();
        while let Some((seq, kind, key, value)) = records.next() {
            let more = records.peek().is_some();
            Self::encode_into(&mut self.buf, seq, kind, key, value, more);
        }
        self.flush_buf()
    }

    /// Encode a commit group into the buffer: the records of one or more
    /// batches, written together by `write_encoded`. The last item of a
    /// record says whether more of its batch follows; it is false on the
    /// last record of each batch. Split from the write so the two can be
    /// timed apart (`Db::time_write_path`).
    pub(crate) fn encode_group<'a>(
        &mut self,
        records: impl IntoIterator<Item = (u64, Kind, &'a [u8], &'a [u8], bool)>,
    ) {
        self.buf.clear();
        for (seq, kind, key, value, more) in records {
            Self::encode_into(&mut self.buf, seq, kind, key, value, more);
        }
    }

    /// Write what `encode_group` encoded.
    pub(crate) fn write_encoded(&mut self) -> Result<()> {
        self.flush_buf()
    }

    fn flush_buf(&mut self) -> Result<()> {
        if self.poisoned {
            return Err(std::io::Error::other(
                "an earlier WAL write failed and could not be undone; reopen the database",
            )
            .into());
        }
        if let Err(e) = self.write_and_sync() {
            // Part of the buffer may be in the file. Nothing may be
            // appended behind it: the next batch would sit after a torn
            // record, which recovery stops at, or after the head of this
            // one. Cut the file back to where this write began.
            if self.roll_back().is_err() {
                self.poisoned = true;
            }
            return Err(e.into());
        }
        self.bytes_written += self.buf.len() as u64;
        Ok(())
    }

    fn write_and_sync(&mut self) -> std::io::Result<()> {
        #[cfg(test)]
        if let Some(f) = self.fault {
            (&*self.file).write_all(&self.buf[..f.written.min(self.buf.len())])?;
            return Err(std::io::Error::other("injected short write"));
        }
        (&*self.file).write_all(&self.buf)?;
        if self.sync == SyncPolicy::Always {
            self.file.sync_all()?;
        }
        Ok(())
    }

    fn roll_back(&mut self) -> std::io::Result<()> {
        #[cfg(test)]
        if self.fault.is_some_and(|f| f.rollback_fails) {
            return Err(std::io::Error::other("injected rollback failure"));
        }
        self.file.set_len(self.bytes_written)?;
        (&*self.file).seek(SeekFrom::Start(self.bytes_written))?;
        Ok(())
    }

    /// Hand out the next `len` bytes of the log, to be written by the
    /// returned slot at their offset, away from the writer and beside
    /// other slots (`DbInner::write_out_of_lock`). Until every slot handed
    /// out before it is written, the log has a hole there; recovery stops
    /// at a hole, as at any bad record, so nothing after it replays.
    pub(crate) fn reserve(&mut self, len: usize) -> Result<WalSlot> {
        if self.poisoned {
            return Err(std::io::Error::other(
                "an earlier WAL write failed and could not be undone; reopen the database",
            )
            .into());
        }
        let offset = self.bytes_written;
        self.bytes_written += len as u64;
        Ok(WalSlot {
            file: self.file.clone(),
            offset,
            len,
            #[cfg(test)]
            fault: self.fault,
        })
    }

    /// Cut the log back to `offset`, the start of a slot whose write
    /// failed: that slot and every slot after it are gone, and the next
    /// reservation starts there. If the cut fails the log may end in their
    /// remains, and this writer takes no more writes (as after a failed
    /// `write_encoded` whose cut failed).
    pub(crate) fn roll_back_to(&mut self, offset: u64) {
        debug_assert!(offset <= self.bytes_written);
        self.bytes_written = offset;
        if self.roll_back().is_err() {
            self.poisoned = true;
        }
    }

    pub fn sync(&mut self) -> Result<()> {
        self.file.sync_all()?;
        Ok(())
    }

    /// A failed write could not be cut back off the file. The file may end
    /// in that write's remains, and this writer takes no more writes.
    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Test hook for the engine's own tests: from now on a write puts
    /// `written` bytes of its buffer in the file and fails, and with
    /// `rollback_fails` the cut back fails too. `None` ends it.
    #[cfg(test)]
    pub(crate) fn set_fault(&mut self, fault: Option<(usize, bool)>) {
        self.fault = fault.map(|(written, rollback_fails)| Fault {
            written,
            rollback_fails,
        });
    }

    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }
}

/// A byte range of a log, reserved by [`WalWriter::reserve`] for one
/// commit group, and written by whoever holds it.
pub(crate) struct WalSlot {
    file: Arc<File>,
    offset: u64,
    len: usize,
    /// The writer's fault when the slot was reserved.
    #[cfg(test)]
    fault: Option<Fault>,
}

impl WalSlot {
    pub(crate) fn offset(&self) -> u64 {
        self.offset
    }

    /// Write `buf`, which must be exactly the reserved length, at the
    /// slot's offset with positional writes (`pwrite(2)`). Never syncs: a
    /// synced log is written by `write_encoded` under the writer lock.
    pub(crate) fn write(&self, buf: &[u8]) -> std::io::Result<()> {
        assert_eq!(
            buf.len(),
            self.len,
            "a WAL slot written with the wrong length"
        );
        #[cfg(test)]
        if let Some(f) = self.fault {
            self.file
                .write_all_at(&buf[..f.written.min(buf.len())], self.offset)?;
            return Err(std::io::Error::other("injected short write"));
        }
        self.file.write_all_at(buf, self.offset)
    }
}

pub struct WalReadResult {
    pub records: Vec<WalRecord>,
    /// True if the file ended in a partial or corrupt record, or inside a
    /// batch (expected after a crash mid-write). Everything before it is
    /// intact.
    pub truncated: bool,
    /// Whole records left out because the log ended before the last record
    /// of their batch.
    pub dropped_from_open_batch: usize,
}

/// Read every whole batch from a WAL file: each intact record, except the
/// records of a batch whose last record the log does not hold.
pub fn read_wal(path: &Path) -> Result<WalReadResult> {
    let mut data = Vec::new();
    File::open(path)?.read_to_end(&mut data)?;
    let mut records = Vec::new();
    let mut pos = 0usize;
    let mut truncated = false;
    // Where in `records` the batch still waiting for its last record began.
    let mut open_batch: Option<usize> = None;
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
        let more = body[8] & BATCH_MORE != 0;
        let kind = Kind::from_u8(body[8] & !BATCH_MORE);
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
        open_batch = match (more, open_batch) {
            (true, None) => Some(records.len() - 1),
            (true, open) => open,
            (false, _) => None,
        };
        pos = body_start + len;
    }
    // The log ended inside a batch: none of it happened.
    let mut dropped_from_open_batch = 0;
    if let Some(start) = open_batch {
        dropped_from_open_batch = records.len() - start;
        records.truncate(start);
        truncated = true;
    }
    Ok(WalReadResult {
        records,
        truncated,
        dropped_from_open_batch,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_len_is_what_encoding_appends() {
        for (k, v) in [(1, 0), (1, 1), (7, 300), (1000, 4096)] {
            let mut buf = Vec::new();
            WalWriter::encode_into(
                &mut buf,
                9,
                Kind::Put,
                &vec![b'k'; k],
                &vec![b'v'; v],
                false,
            );
            assert_eq!(buf.len(), WalWriter::record_len(k, v), "{k} {v}");
        }
    }

    /// Two slots, the second written first: until the first is written
    /// the log has a hole, and recovery stops there, so the second slot's
    /// record (written, behind the hole) does not come back. Once the
    /// first is written both do.
    #[test]
    fn recovery_stops_at_an_unwritten_slot() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("000001.log");
        let mut w = WalWriter::create(&p, SyncPolicy::Never).unwrap();
        w.append(1, Kind::Put, b"a", b"1").unwrap();
        let rec = |seq, key: &[u8]| {
            let mut b = Vec::new();
            WalWriter::encode_into(&mut b, seq, Kind::Put, key, b"v", false);
            b
        };
        let (b, c) = (rec(2, b"b"), rec(3, b"c"));
        let sb = w.reserve(b.len()).unwrap();
        let sc = w.reserve(c.len()).unwrap();
        assert_eq!(sc.offset(), sb.offset() + b.len() as u64);
        sc.write(&c).unwrap();
        let r = read_wal(&p).unwrap();
        assert!(r.truncated);
        assert_eq!(keys(&r), vec![b"a".to_vec()]);
        sb.write(&b).unwrap();
        let r = read_wal(&p).unwrap();
        assert!(!r.truncated);
        assert_eq!(keys(&r), vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        assert_eq!(w.bytes_written(), std::fs::metadata(&p).unwrap().len());
    }

    /// Cutting back to a slot drops it and every slot after it, and the
    /// next reservation starts there.
    #[test]
    fn roll_back_to_a_slot_cuts_it_and_what_follows() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("000001.log");
        let mut w = WalWriter::create(&p, SyncPolicy::Never).unwrap();
        w.append(1, Kind::Put, b"a", b"1").unwrap();
        let mut b = Vec::new();
        WalWriter::encode_into(&mut b, 2, Kind::Put, b"b", b"v", false);
        let sb = w.reserve(b.len()).unwrap();
        let sc = w.reserve(b.len()).unwrap();
        sc.write(&b).unwrap();
        w.roll_back_to(sb.offset());
        assert!(!w.is_poisoned());
        assert_eq!(std::fs::metadata(&p).unwrap().len(), sb.offset());
        let again = w.reserve(b.len()).unwrap();
        assert_eq!(again.offset(), sb.offset());
        again.write(&b).unwrap();
        let r = read_wal(&p).unwrap();
        assert_eq!(keys(&r), vec![b"a".to_vec(), b"b".to_vec()]);
    }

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

        // Chop the last record in half: its batch (b and c) goes with it,
        // and the put before the batch survives.
        let data = std::fs::read(&p).unwrap();
        std::fs::write(&p, &data[..data.len() - 2]).unwrap();
        let r = read_wal(&p).unwrap();
        assert!(r.truncated);
        assert_eq!(r.records.len(), 1);
        assert_eq!(r.records[0].key, b"a");
        assert_eq!(r.dropped_from_open_batch, 1);

        // Flip a byte in the first record: nothing survives, no panic.
        let mut data = std::fs::read(&p).unwrap();
        data[10] ^= 0xff;
        std::fs::write(&p, &data).unwrap();
        let r = read_wal(&p).unwrap();
        assert!(r.truncated);
        assert_eq!(r.records.len(), 0);
    }

    /// The record format before the batch flag, written out by hand.
    fn old_record(seq: u64, kind: u8, key: &[u8], value: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&seq.to_le_bytes());
        body.push(kind);
        body.extend_from_slice(&(key.len() as u32).to_le_bytes());
        body.extend_from_slice(key);
        body.extend_from_slice(&(value.len() as u32).to_le_bytes());
        body.extend_from_slice(value);
        let mut rec = Vec::new();
        let mut crc_in = (body.len() as u32).to_le_bytes().to_vec();
        crc_in.extend_from_slice(&body);
        rec.extend_from_slice(&crc32fast::hash(&crc_in).to_le_bytes());
        rec.extend_from_slice(&crc_in);
        rec
    }

    fn keys(r: &WalReadResult) -> Vec<Vec<u8>> {
        r.records.iter().map(|x| x.key.clone()).collect()
    }

    /// A log of one put, a batch of three, a commit group holding a batch
    /// of two and a single put, and a last put. Returns the path, the
    /// batches in order and the file length after each batch.
    #[allow(clippy::type_complexity)]
    fn batched_log(dir: &Path) -> (std::path::PathBuf, Vec<Vec<&'static [u8]>>, Vec<usize>) {
        let p = dir.join("000001.log");
        let mut w = WalWriter::create(&p, SyncPolicy::Never).unwrap();
        let mut ends = Vec::new();
        w.append(1, Kind::Put, b"a", b"1").unwrap();
        ends.push(w.bytes_written() as usize);
        w.append_batch([
            (2, Kind::Put, &b"b"[..], &b"22"[..]),
            (3, Kind::Delete, &b"c"[..], &b""[..]),
            (4, Kind::Put, &b"d"[..], &b"4444"[..]),
        ])
        .unwrap();
        ends.push(w.bytes_written() as usize);
        // One write holding two batches, as a commit group does.
        w.encode_group([
            (5, Kind::Put, &b"e"[..], &b"5"[..], true),
            (6, Kind::Put, &b"f"[..], &b"66"[..], false),
            (7, Kind::Put, &b"g"[..], &b"7"[..], false),
        ]);
        let group_start = w.bytes_written() as usize;
        w.write_encoded().unwrap();
        // The batch e,f ends where g's record begins.
        let g_len = old_record(7, 1, b"g", b"7").len();
        ends.push(w.bytes_written() as usize - g_len);
        assert!(ends[2] > group_start);
        ends.push(w.bytes_written() as usize);
        w.append(8, Kind::Put, b"h", b"8").unwrap();
        ends.push(w.bytes_written() as usize);
        let batches: Vec<Vec<&[u8]>> = vec![
            vec![b"a"],
            vec![b"b", b"c", b"d"],
            vec![b"e", b"f"],
            vec![b"g"],
            vec![b"h"],
        ];
        (p, batches, ends)
    }

    #[test]
    fn a_log_cut_at_any_byte_gives_whole_batches_only() {
        let dir = tempfile::tempdir().unwrap();
        let (p, batches, ends) = batched_log(dir.path());
        let data = std::fs::read(&p).unwrap();
        assert_eq!(*ends.last().unwrap(), data.len());
        let cut_path = dir.path().join("cut.log");
        let mut inside_a_batch = 0;
        for cut in 0..=data.len() {
            std::fs::write(&cut_path, &data[..cut]).unwrap();
            let r = read_wal(&cut_path).unwrap();
            // Exactly the batches that end at or before the cut.
            let whole = ends.iter().filter(|e| **e <= cut).count();
            let want: Vec<Vec<u8>> = batches[..whole]
                .iter()
                .flatten()
                .map(|k| k.to_vec())
                .collect();
            assert_eq!(keys(&r), want, "cut at {cut} of {}", data.len());
            let at_batch_end = cut == 0 || ends.contains(&cut);
            assert_eq!(r.truncated, !at_batch_end, "cut at {cut}");
            if r.dropped_from_open_batch > 0 {
                inside_a_batch += 1;
                assert!(r.truncated);
            }
        }
        // The cuts that used to bring back part of a batch: after b, after
        // c and after e, to the byte before the batch's last record ends.
        assert!(inside_a_batch > 30, "{inside_a_batch}");
        // The whole log, and its sequence numbers and values.
        let r = read_wal(&p).unwrap();
        assert!(!r.truncated);
        assert_eq!(r.dropped_from_open_batch, 0);
        assert_eq!(
            r.records.iter().map(|x| x.seq).collect::<Vec<_>>(),
            (1..=8).collect::<Vec<u64>>()
        );
        assert_eq!(r.records[2].kind, Kind::Delete);
        assert_eq!(r.records[3].value, b"4444");
    }

    #[test]
    fn a_cut_at_a_record_boundary_inside_a_batch_drops_the_batch() {
        // The cut a checksum cannot see: every record in the file is whole.
        let dir = tempfile::tempdir().unwrap();
        let (p, _, ends) = batched_log(dir.path());
        let data = std::fs::read(&p).unwrap();
        let after_b = ends[0] + old_record(2, 1, b"b", b"22").len();
        let after_c = after_b + old_record(3, 0, b"c", b"").len();
        for (cut, dropped) in [(after_b, 1), (after_c, 2)] {
            std::fs::write(&p, &data[..cut]).unwrap();
            let r = read_wal(&p).unwrap();
            assert_eq!(keys(&r), vec![b"a".to_vec()], "cut at {cut}");
            assert!(r.truncated);
            assert_eq!(r.dropped_from_open_batch, dropped);
        }
    }

    #[test]
    fn a_bad_record_inside_a_batch_drops_the_batch_and_what_follows() {
        let dir = tempfile::tempdir().unwrap();
        let (p, _, ends) = batched_log(dir.path());
        let mut data = std::fs::read(&p).unwrap();
        // A byte of d, the batch's last record.
        data[ends[1] - 1] ^= 0xff;
        std::fs::write(&p, &data).unwrap();
        let r = read_wal(&p).unwrap();
        assert_eq!(keys(&r), vec![b"a".to_vec()]);
        assert!(r.truncated);
        assert_eq!(r.dropped_from_open_batch, 2);
    }

    #[test]
    fn a_single_record_is_written_as_it_was_before_the_flag() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("000001.log");
        let mut w = WalWriter::create(&p, SyncPolicy::Never).unwrap();
        w.append(7, Kind::Put, b"key", b"value").unwrap();
        w.append(8, Kind::Delete, b"key", b"").unwrap();
        w.append_batch([(9, Kind::Put, &b"solo"[..], &b"x"[..])])
            .unwrap();
        let mut want = old_record(7, 1, b"key", b"value");
        want.extend(old_record(8, 0, b"key", b""));
        want.extend(old_record(9, 1, b"solo", b"x"));
        assert_eq!(std::fs::read(&p).unwrap(), want);
    }

    #[test]
    fn a_batch_differs_from_the_old_format_only_in_the_flag() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("000001.log");
        let mut w = WalWriter::create(&p, SyncPolicy::Never).unwrap();
        w.append_batch([
            (1, Kind::Put, &b"a"[..], &b"1"[..]),
            (2, Kind::Delete, &b"b"[..], &b""[..]),
            (3, Kind::Put, &b"c"[..], &b"3"[..]),
        ])
        .unwrap();
        // The flag's value is part of the file format: 0x80, written out
        // here, not taken from the constant.
        let mut want = old_record(1, 0x81, b"a", b"1");
        want.extend(old_record(2, 0x80, b"b", b""));
        want.extend(old_record(3, 0x01, b"c", b"3"));
        assert_eq!(std::fs::read(&p).unwrap(), want);
    }

    #[test]
    fn a_log_from_before_the_flag_replays_record_by_record() {
        // An old binary wrote a batch as plain records. They come back as
        // before, each its own batch, also when the log is cut between them.
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("000001.log");
        let recs = [
            old_record(1, 1, b"a", b"1"),
            old_record(2, 1, b"b", b"2"),
            old_record(3, 0, b"a", b""),
        ];
        let data: Vec<u8> = recs.concat();
        std::fs::write(&p, &data).unwrap();
        let r = read_wal(&p).unwrap();
        assert!(!r.truncated);
        assert_eq!(keys(&r), vec![b"a".to_vec(), b"b".to_vec(), b"a".to_vec()]);
        assert_eq!(r.records[2].kind, Kind::Delete);
        std::fs::write(&p, &data[..recs[0].len() + recs[1].len() + 3]).unwrap();
        let r = read_wal(&p).unwrap();
        assert!(r.truncated);
        assert_eq!(keys(&r), vec![b"a".to_vec(), b"b".to_vec()]);
        assert_eq!(r.dropped_from_open_batch, 0);
    }

    #[test]
    fn an_unknown_kind_under_the_flag_ends_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("000001.log");
        let mut data = old_record(1, 1, b"a", b"1");
        data.extend(old_record(2, 0x82, b"b", b"2"));
        data.extend(old_record(3, 1, b"c", b"3"));
        std::fs::write(&p, &data).unwrap();
        let r = read_wal(&p).unwrap();
        assert!(r.truncated);
        assert_eq!(keys(&r), vec![b"a".to_vec()]);
    }

    #[test]
    fn a_failed_write_leaves_nothing_behind_and_the_log_goes_on() {
        // Whatever part of a batch reached the file before the write
        // failed, the file is cut back, and the next write is found whole.
        let batch = [
            (2u64, Kind::Put, &b"b"[..], &b"22"[..]),
            (3, Kind::Put, &b"c"[..], &b"333"[..]),
        ];
        let batch_len = old_record(2, 1, b"b", b"22").len() + old_record(3, 1, b"c", b"333").len();
        for written in 0..=batch_len {
            let dir = tempfile::tempdir().unwrap();
            let p = dir.path().join("000001.log");
            let mut w = WalWriter::create(&p, SyncPolicy::Never).unwrap();
            w.append(1, Kind::Put, b"a", b"1").unwrap();
            let before = w.bytes_written();
            w.fault = Some(Fault {
                written,
                rollback_fails: false,
            });
            assert!(w.append_batch(batch).is_err());
            assert_eq!(w.bytes_written(), before);
            assert_eq!(
                std::fs::metadata(&p).unwrap().len(),
                before,
                "written {written}"
            );
            w.fault = None;
            // The caller reuses the failed batch's sequence numbers.
            w.append(2, Kind::Put, b"z", b"9").unwrap();
            let r = read_wal(&p).unwrap();
            assert!(!r.truncated, "written {written}");
            assert_eq!(keys(&r), vec![b"a".to_vec(), b"z".to_vec()]);
            assert_eq!(
                std::fs::metadata(&p).unwrap().len(),
                w.bytes_written(),
                "written {written}"
            );
        }
    }

    #[test]
    fn a_write_that_cannot_be_undone_stops_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("000001.log");
        let mut w = WalWriter::create(&p, SyncPolicy::Never).unwrap();
        w.append(1, Kind::Put, b"a", b"1").unwrap();
        let before = w.bytes_written();
        w.fault = Some(Fault {
            written: 20,
            rollback_fails: true,
        });
        assert!(w
            .append_batch([
                (2, Kind::Put, &b"b"[..], &b"2"[..]),
                (3, Kind::Put, &b"c"[..], &b"3"[..]),
            ])
            .is_err());
        w.fault = None;
        // The remains are still there, so nothing more is appended.
        assert_eq!(std::fs::metadata(&p).unwrap().len(), before + 20);
        let e = w.append(2, Kind::Put, b"z", b"9").unwrap_err();
        assert!(e.to_string().contains("could not be undone"), "{e}");
        assert!(w
            .append_batch([(2, Kind::Put, &b"z"[..], &b"9"[..])])
            .is_err());
        assert_eq!(std::fs::metadata(&p).unwrap().len(), before + 20);
        assert_eq!(w.bytes_written(), before);
        let r = read_wal(&p).unwrap();
        assert!(r.truncated);
        assert_eq!(keys(&r), vec![b"a".to_vec()]);
    }
}

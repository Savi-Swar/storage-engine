//! A bounded on-disk trace of what a replica did with client requests, for
//! diagnosing an anomaly that cannot be replayed.
//!
//! Dec 4 2026: the 50 h transactional campaign found one snapshot-isolation
//! anomaly in 29 chunks, and the same seed ran clean 24 times: the seed
//! fixes the order of the faults, not their timing (see DESIGN.md). The
//! node logs held only role changes, so they could not say which of two
//! suspected defects fired. With `rkv server --trace-mb N` each replica
//! keeps its most recent N MiB of request handling: what each applied
//! entry did and whom it answered, every served read, snapshot installs
//! and role changes.
//!
//! The ring is a run of segment files `trace.<seq>` in the replica's
//! directory. Writing moves to a new segment when the current one holds a
//! quarter of the budget, and the oldest segments are deleted while the
//! files together exceed the budget. A restarted process starts a new
//! segment instead of truncating one, so the last lines of a killed
//! incarnation survive, and pruning by size (not by count) means frequent
//! restarts do not evict history: a node killed 19 times in a 10-minute
//! chunk keeps all 20 incarnations while they fit. Lines are flushed once
//! per Raft ready batch: a `kill -9` loses at most that batch.

use std::fmt;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use super::command::{Op, ResponseBody};
use super::txn::{KeyStatus, Outcome, Read, TxnOp, TxnReply};

/// The current segment rotates at budget / SEGMENTS bytes.
const SEGMENTS: u64 = 4;

pub struct Trace {
    dir: PathBuf,
    max_bytes: u64,
    seg_bytes: u64,
    seq: u64,
    written: u64,
    out: BufWriter<File>,
}

impl Trace {
    /// Open a ring of at most `max_bytes` (about) in `dir`.
    pub fn open(dir: &Path, max_bytes: u64) -> io::Result<Trace> {
        fs::create_dir_all(dir)?;
        let seq = segments(dir)?.last().map_or(0, |s| s + 1);
        let out = BufWriter::new(File::create(dir.join(format!("trace.{seq}")))?);
        let mut t = Trace {
            dir: dir.to_path_buf(),
            max_bytes: max_bytes.max(4096),
            seg_bytes: (max_bytes / SEGMENTS).max(4096),
            seq,
            written: 0,
            out,
        };
        t.prune()?;
        Ok(t)
    }

    /// Append one line, prefixed with the wall clock in milliseconds.
    pub fn line(&mut self, args: fmt::Arguments) {
        let ms = super::rt::system_time()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        let s = format!("{ms} {args}\n");
        if self.out.write_all(s.as_bytes()).is_err() {
            return;
        }
        self.written += s.len() as u64;
        if self.written >= self.seg_bytes {
            let _ = self.rotate();
        }
    }

    pub fn flush(&mut self) {
        let _ = self.out.flush();
    }

    fn rotate(&mut self) -> io::Result<()> {
        self.out.flush()?;
        self.seq += 1;
        self.out = BufWriter::new(File::create(self.dir.join(format!("trace.{}", self.seq)))?);
        self.written = 0;
        self.prune()
    }

    /// Delete the oldest segments while all of them together exceed the
    /// budget; the current segment is never deleted.
    fn prune(&mut self) -> io::Result<()> {
        let sized: Vec<(u64, u64)> = segments(&self.dir)?
            .into_iter()
            .map(|s| {
                let len = fs::metadata(self.dir.join(format!("trace.{s}"))).map_or(0, |m| m.len());
                (s, len)
            })
            .collect();
        let mut total: u64 = sized.iter().map(|(_, l)| l).sum();
        for (s, len) in sized {
            if total <= self.max_bytes || s == self.seq {
                break;
            }
            let _ = fs::remove_file(self.dir.join(format!("trace.{s}")));
            total -= len;
        }
        Ok(())
    }
}

/// Existing segment numbers, ascending.
fn segments(dir: &Path) -> io::Result<Vec<u64>> {
    let mut v: Vec<u64> = fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .filter_map(|e| e.file_name().to_str()?.strip_prefix("trace.")?.parse().ok())
        .collect();
    v.sort_unstable();
    Ok(v)
}

/// Short printable form of a key or value.
pub fn b(x: &[u8]) -> String {
    let s = String::from_utf8_lossy(x);
    if s.chars().count() > 24 {
        format!("{}..", s.chars().take(24).collect::<String>())
    } else {
        s.into_owned()
    }
}

fn keys(ks: &[Vec<u8>]) -> String {
    ks.iter().map(|k| b(k)).collect::<Vec<_>>().join(",")
}

pub fn txn_op(op: &TxnOp) -> String {
    match op {
        TxnOp::Prewrite {
            start_ts,
            primary,
            muts,
            ..
        } => {
            let m: Vec<String> = muts
                .iter()
                .map(|(k, v)| match v {
                    Some(v) => format!("{}={}", b(k), b(v)),
                    None => format!("{}=del", b(k)),
                })
                .collect();
            format!(
                "prewrite start={start_ts} primary={} {}",
                b(primary),
                m.join(",")
            )
        }
        TxnOp::Commit {
            keys: ks,
            start_ts,
            commit_ts,
        } => format!("commit start={start_ts} commit={commit_ts} {}", keys(ks)),
        TxnOp::Rollback { keys: ks, start_ts } => {
            format!("rollback start={start_ts} {}", keys(ks))
        }
        TxnOp::Tso { now_ms } => format!("tso now_ms={now_ms}"),
        TxnOp::Get { key, ts } => format!("get {} ts={ts}", b(key)),
        TxnOp::Check { key, start_ts } => format!("check {} start={start_ts}", b(key)),
        TxnOp::MultiGet { keys: ks, ts } => format!("multi-get ts={ts} {}", keys(ks)),
        TxnOp::Hold {
            owner, keys: ks, ..
        } => format!("hold owner={owner} {}", keys(ks)),
        TxnOp::Release { owner, keys: ks } => format!("release owner={owner} {}", keys(ks)),
    }
}

pub fn op(op: &Op) -> String {
    match op {
        Op::Put { key, value } => format!("put {}={}", b(key), b(value)),
        Op::Delete { key } => format!("delete {}", b(key)),
        Op::Txn(t) => txn_op(t),
        Op::Split { at, new_shard } => format!("split at={} new={new_shard}", b(at)),
        Op::Freeze { into } => format!("freeze into={into}"),
        Op::MergeBegin { right, .. } => format!("merge-begin right={right}"),
        Op::MergeEnd { right } => format!("merge-end right={right}"),
        Op::SessionMax { id, seq } => format!("session-max {id}/{seq}"),
        Op::MapCas {
            expect_epoch,
            epoch,
            map,
        } => format!(
            "map-cas expect={expect_epoch} epoch={epoch} {} bytes",
            map.len()
        ),
    }
}

pub fn body(r: &ResponseBody) -> String {
    match r {
        ResponseBody::Ok => "ok".into(),
        ResponseBody::Value(v) => v.as_deref().map_or("none".into(), b),
        ResponseBody::Kvs(v) => format!("{} kvs", v.len()),
        ResponseBody::NotLeader(_) => "not-leader".into(),
        ResponseBody::Timeout => "timeout".into(),
        ResponseBody::Overloaded => "overloaded".into(),
        ResponseBody::Error(e) => format!("error {e}"),
        ResponseBody::WrongShard { shard, .. } => format!("wrong-shard {shard}"),
        ResponseBody::Status(_) => "status".into(),
        ResponseBody::Frozen { into } => format!("frozen into={into}"),
        ResponseBody::MapConflict { current } => format!("map-conflict current={current}"),
        ResponseBody::Txn(t) => match t {
            TxnReply::Ts(ts) => format!("ts={ts}"),
            TxnReply::Outcome(Outcome::Ok) => "ok".into(),
            TxnReply::Outcome(Outcome::Conflict { key, commit_ts }) => {
                format!("conflict {} commit={commit_ts}", b(key))
            }
            TxnReply::Outcome(Outcome::Locked { key, lock }) => {
                format!("locked {} by start={}", b(key), lock.start_ts)
            }
            TxnReply::Outcome(o) => format!("{o:?}"),
            TxnReply::Read(Read::Value(v)) => {
                format!("value {}", v.as_deref().map_or("none".into(), b))
            }
            TxnReply::Read(Read::Locked(l)) => format!("locked by start={}", l.start_ts),
            TxnReply::Status(KeyStatus::Committed { commit_ts }) => {
                format!("committed commit={commit_ts}")
            }
            TxnReply::Status(KeyStatus::Locked(l)) => format!("locked by start={}", l.start_ts),
            TxnReply::Status(s) => format!("{s:?}"),
            TxnReply::Reads(v) => {
                let locked = v.iter().filter(|r| matches!(r, Read::Locked(_))).count();
                format!("{} reads, {locked} locked", v.len())
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read_all(dir: &Path) -> String {
        segments(dir)
            .unwrap()
            .iter()
            .map(|s| fs::read_to_string(dir.join(format!("trace.{s}"))).unwrap())
            .collect()
    }

    #[test]
    fn keeps_the_newest_lines_within_the_budget() {
        let d = tempfile::tempdir().unwrap();
        let mut t = Trace::open(d.path(), 4 * 4096).unwrap();
        for i in 0..5000 {
            t.line(format_args!("event {i:05}"));
        }
        t.flush();
        let segs = segments(d.path()).unwrap();
        assert!(segs.len() as u64 <= SEGMENTS + 1, "{segs:?}");
        let all = read_all(d.path());
        assert!(all.contains("event 04999"));
        assert!(!all.contains("event 00000"), "oldest lines kept");
        assert!(all.len() <= 5 * 4096 + 100, "{} bytes", all.len());
    }

    #[test]
    fn a_restart_keeps_the_previous_incarnations_last_lines() {
        let d = tempfile::tempdir().unwrap();
        let mut t = Trace::open(d.path(), 1 << 20).unwrap();
        t.line(format_args!("before the kill"));
        t.flush();
        drop(t);
        let mut t = Trace::open(d.path(), 1 << 20).unwrap();
        t.line(format_args!("after the restart"));
        t.flush();
        let all = read_all(d.path());
        assert!(all.contains("before the kill") && all.contains("after the restart"));
        assert!(all.find("before").unwrap() < all.find("after").unwrap());
    }

    /// The Dec 4 chunk restarted one node 19 times in 600 s. Every
    /// incarnation's lines must survive while the ring is under budget
    /// (counting files instead of bytes kept only the last four).
    #[test]
    fn nineteen_restarts_keep_every_incarnation_within_budget() {
        let d = tempfile::tempdir().unwrap();
        for life in 0..20 {
            let mut t = Trace::open(d.path(), 128 << 20).unwrap();
            for i in 0..50 {
                t.line(format_args!("life {life:02} line {i}"));
            }
            t.flush();
        }
        let all = read_all(d.path());
        for life in 0..20 {
            assert!(
                all.contains(&format!("life {life:02} line 49")),
                "lost life {life}"
            );
        }
        // Over budget, the oldest go first and the total stays bounded.
        let d = tempfile::tempdir().unwrap();
        for life in 0..20 {
            let mut t = Trace::open(d.path(), 8192).unwrap();
            for i in 0..200 {
                t.line(format_args!("life {life:02} line {i:03}"));
            }
            t.flush();
        }
        let all = read_all(d.path());
        assert!(all.contains("life 19 line 199"));
        assert!(!all.contains("life 00 "), "oldest life kept over budget");
        assert!(all.len() <= 8192 + 4096 + 100, "{} bytes", all.len());
    }

    #[test]
    fn summaries_are_short_and_name_the_timestamps() {
        let p = TxnOp::Prewrite {
            start_ts: 7,
            primary: b"z/acct3".to_vec(),
            ttl: 1,
            muts: vec![(b"z/acct3".to_vec(), Some(b"114".to_vec()))],
        };
        assert_eq!(txn_op(&p), "prewrite start=7 primary=z/acct3 z/acct3=114");
        assert_eq!(
            body(&ResponseBody::Txn(TxnReply::Ts(42))),
            "ts=42".to_string()
        );
        assert_eq!(b(&[b'x'; 40]).len(), 26);
    }
}

//! Cross-shard transactions, Percolator style: the row layout and the rules
//! each shard applies for prewrite, commit, rollback and transactional
//! reads. Every function here runs inside one shard's Raft apply (or on a
//! read at an applied index), so each is atomic and deterministic on that
//! shard. The commit point is the primary key's `Commit`. See
//! `docs/txn-2pc.md`.
//!
//! Rows of user key `k` (all sort right after `k`, so they route with it):
//! - `k | 00 00 | 'd' | ~start_ts`: data (`'p' value` or `'t'` tombstone);
//! - `k | 00 00 | 'l'`: lock (`start_ts, ttl, primary`);
//! - `k | 00 00 | 'w' | ~commit_ts`: write record, `'c' start_ts` for a
//!   commit, `'r'` for a rollback marker (stored at `commit_ts = start_ts`).
//!
//! `~ts` is the complemented big-endian timestamp: newest first.

use crate::coding::{get_varint, put_varint};
use crate::db::{Db, WriteOp};
use crate::raft::codec::{get_bytes, put_bytes};
use crate::Result;

/// Separates the user key from the row family. User keys of transactions
/// must not contain it.
pub const SEP: &[u8] = b"\x00\x00";
const DATA: u8 = b'd';
const LOCK: u8 = b'l';
const WRITE: u8 = b'w';
/// The family byte after `WRITE`: end of a key's write records.
const AFTER_WRITE: u8 = b'x';

/// Reserved row of shard 0 holding the last timestamp handed out.
pub const TSO_KEY: &[u8] = b"\x00\x00rkv/tso";

fn row(k: &[u8], family: u8) -> Vec<u8> {
    let mut r = Vec::with_capacity(k.len() + 11);
    r.extend_from_slice(k);
    r.extend_from_slice(SEP);
    r.push(family);
    r
}

fn row_ts(k: &[u8], family: u8, ts: u64) -> Vec<u8> {
    let mut r = row(k, family);
    r.extend_from_slice(&(!ts).to_be_bytes());
    r
}

pub fn data_key(k: &[u8], start_ts: u64) -> Vec<u8> {
    row_ts(k, DATA, start_ts)
}

pub fn lock_key(k: &[u8]) -> Vec<u8> {
    row(k, LOCK)
}

pub fn write_key(k: &[u8], commit_ts: u64) -> Vec<u8> {
    row_ts(k, WRITE, commit_ts)
}

/// A key a transaction may use: non-empty, not reserved, no separator.
pub fn valid_key(k: &[u8]) -> bool {
    !k.is_empty() && !k.starts_with(SEP) && !k.windows(2).any(|w| w == SEP)
}

/// The user key a transactional row belongs to (for routing).
pub fn user_key_of(row: &[u8]) -> Option<&[u8]> {
    let i = row.windows(2).position(|w| w == SEP)?;
    (i > 0).then(|| &row[..i])
}

/// A row a transaction writes: a key a transaction may use, then the
/// separator and a lock row's family byte, or the separator, a data or
/// write row's family byte and a timestamp. Read from the end, since a
/// user key may itself end in a zero byte (`user_key_of` would cut such a
/// key's rows one byte early).
pub fn is_row(row: &[u8]) -> bool {
    let n = row.len();
    let lock = n > 3 && row[n - 3..n - 1] == *SEP && row[n - 1] == LOCK;
    let ts = n > 11 && row[n - 11..n - 9] == *SEP && matches!(row[n - 9], DATA | WRITE);
    (lock && valid_key(&row[..n - 3])) || (ts && valid_key(&row[..n - 11]))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lock {
    pub start_ts: u64,
    /// Lock lifetime in TSO units after `start_ts`; a reader may roll back
    /// an expired lock's transaction.
    pub ttl: u64,
    pub primary: Vec<u8>,
}

impl Lock {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        put_varint(&mut b, self.start_ts);
        put_varint(&mut b, self.ttl);
        put_bytes(&mut b, &self.primary);
        b
    }

    pub fn decode(b: &[u8]) -> Option<Lock> {
        let mut p = 0;
        let start_ts = get_varint(b, &mut p)?;
        let ttl = get_varint(b, &mut p)?;
        let primary = get_bytes(b, &mut p)?.to_vec();
        (p == b.len()).then_some(Lock {
            start_ts,
            ttl,
            primary,
        })
    }

    pub fn expired_at(&self, now_ts: u64) -> bool {
        now_ts >= self.start_ts.saturating_add(self.ttl)
    }
}

/// A buffered mutation: `None` deletes.
pub type Mutation = (Vec<u8>, Option<Vec<u8>>);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    /// A newer committed write (or our own rollback marker) exists.
    Conflict {
        key: Vec<u8>,
        commit_ts: u64,
    },
    /// Another transaction holds a lock on `key`.
    Locked {
        key: Vec<u8>,
        lock: Lock,
    },
    /// Commit refused: the lock is gone and there is no commit record (the
    /// transaction was rolled back, or never prewrote here).
    Aborted,
    /// Rollback refused: the transaction already committed.
    Committed {
        commit_ts: u64,
    },
}

/// The status of a transaction as recorded at one key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyStatus {
    Committed {
        commit_ts: u64,
    },
    RolledBack,
    Locked(Lock),
    /// No lock and no record for `start_ts`.
    Missing,
}

#[cfg(test)]
thread_local! {
    /// Write records `write_records` has read on this thread.
    static RECORDS_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Write records of `k` with `commit_ts <= at`, newest first:
/// `(commit_ts, value)`. Lazy: every caller stops at the first record or
/// the first few, and a hot key has one record per transaction that ever
/// wrote it, so reading them all made each call cost the key's history
/// (docs/tpcc.md, "Where the CPU goes").
fn write_records(
    db: &Db,
    k: &[u8],
    at: u64,
) -> Result<impl Iterator<Item = Result<(u64, Vec<u8>)>>> {
    let start = write_key(k, at);
    let end = row(k, AFTER_WRITE);
    Ok(db.scan(Some(&start), Some(&end))?.filter_map(|kv| {
        #[cfg(test)]
        RECORDS_READ.with(|c| c.set(c.get() + 1));
        match kv {
            Err(e) => Some(Err(e)),
            Ok((rk, v)) => {
                let ts = rk[rk.len() - 8..].try_into().map(u64::from_be_bytes);
                ts.ok().map(|t| Ok((!t, v)))
            }
        }
    }))
}

fn committed_start_ts(v: &[u8]) -> Option<u64> {
    match v.split_first() {
        Some((b'c', rest)) if rest.len() == 8 => Some(u64::from_be_bytes(rest.try_into().ok()?)),
        _ => None,
    }
}

/// Where `start_ts` stands at key `k`.
pub fn status(db: &Db, k: &[u8], start_ts: u64) -> Result<KeyStatus> {
    if let Some(l) = db.get(&lock_key(k))?.and_then(|v| Lock::decode(&v)) {
        if l.start_ts == start_ts {
            return Ok(KeyStatus::Locked(l));
        }
    }
    // A commit record of start_ts has commit_ts > start_ts; a rollback
    // marker sits at commit_ts == start_ts. Both are newer than start_ts - 1.
    for r in write_records(db, k, u64::MAX)? {
        let (commit_ts, v) = r?;
        if commit_ts < start_ts {
            break;
        }
        if v.first() == Some(&b'r') && commit_ts == start_ts {
            return Ok(KeyStatus::RolledBack);
        }
        if committed_start_ts(&v) == Some(start_ts) {
            return Ok(KeyStatus::Committed { commit_ts });
        }
    }
    Ok(KeyStatus::Missing)
}

/// Phase 1 on one shard: lock and stage every mutation, or none.
pub fn prewrite(
    db: &Db,
    start_ts: u64,
    primary: &[u8],
    ttl: u64,
    muts: &[Mutation],
) -> Result<Outcome> {
    for (k, _) in muts {
        // First committer wins: any commit at or after our start, or our
        // own rollback marker. Other transactions' rollback markers are
        // not writes and do not conflict.
        let fcw = !broken("no-first-committer-wins");
        for r in write_records(db, k, u64::MAX)? {
            let (commit_ts, v) = r?;
            if commit_ts < start_ts || !fcw {
                break;
            }
            let own_rollback = v.first() == Some(&b'r') && commit_ts == start_ts;
            if committed_start_ts(&v).is_some() || own_rollback {
                return Ok(Outcome::Conflict {
                    key: k.clone(),
                    commit_ts,
                });
            }
        }
        if let Some(l) = db.get(&lock_key(k))?.and_then(|v| Lock::decode(&v)) {
            if l.start_ts != start_ts {
                return Ok(Outcome::Locked {
                    key: k.clone(),
                    lock: l,
                });
            }
        }
    }
    let lock = Lock {
        start_ts,
        ttl,
        primary: primary.to_vec(),
    }
    .encode();
    let mut ops = Vec::with_capacity(muts.len() * 2);
    for (k, v) in muts {
        ops.push(WriteOp::Put(lock_key(k), lock.clone()));
        let data = match v {
            Some(v) => [&b"p"[..], v].concat(),
            None => vec![b't'],
        };
        ops.push(WriteOp::Put(data_key(k, start_ts), data));
    }
    db.write_batch(ops)?;
    Ok(Outcome::Ok)
}

/// Phase 2 on one shard: make `start_ts`'s writes to `keys` visible at
/// `commit_ts`. Idempotent. Refused (nothing applied) if any key has
/// neither our lock nor our commit record.
pub fn commit(db: &Db, keys: &[Vec<u8>], start_ts: u64, commit_ts: u64) -> Result<Outcome> {
    let ignore_rollback = broken("commit-ignores-rollback");
    let (outcome, fired) = commit_with(db, keys, start_ts, commit_ts, ignore_rollback)?;
    for _ in 0..fired {
        crate::broken_fired("commit-ignores-rollback");
    }
    Ok(outcome)
}

/// `commit`, with the `commit-ignores-rollback` negative control as an
/// argument (always false without the `negative-controls` feature), and
/// the number of times that bug changed what was written: 0 unless the
/// batch it was part of was written.
fn commit_with(
    db: &Db,
    keys: &[Vec<u8>],
    start_ts: u64,
    commit_ts: u64,
    ignore_rollback: bool,
) -> Result<(Outcome, u32)> {
    let mut ops = Vec::new();
    let mut fired = 0;
    for k in keys {
        match status(db, k, start_ts)? {
            KeyStatus::Locked(_) => {
                let mut rec = vec![b'c'];
                rec.extend_from_slice(&start_ts.to_be_bytes());
                ops.push(WriteOp::Put(write_key(k, commit_ts), rec));
                ops.push(WriteOp::Delete(lock_key(k)));
            }
            KeyStatus::Committed { .. } => {}
            KeyStatus::RolledBack if ignore_rollback => {
                fired += 1;
                let mut rec = vec![b'c'];
                rec.extend_from_slice(&start_ts.to_be_bytes());
                ops.push(WriteOp::Put(write_key(k, commit_ts), rec));
            }
            KeyStatus::RolledBack | KeyStatus::Missing => return Ok((Outcome::Aborted, 0)),
        }
    }
    if !ops.is_empty() {
        db.write_batch(ops)?;
    }
    // Counted once the batch is written: a commit that went on to abort
    // at a later key changed nothing.
    Ok((Outcome::Ok, fired))
}

/// Abort `start_ts` at `keys`: drop its locks and staged data and leave a
/// rollback marker, so a late prewrite or commit of it fails. Refused if
/// any key already committed. Idempotent.
pub fn rollback(db: &Db, keys: &[Vec<u8>], start_ts: u64) -> Result<Outcome> {
    let mut ops = Vec::new();
    for k in keys {
        match status(db, k, start_ts)? {
            KeyStatus::Committed { commit_ts } => return Ok(Outcome::Committed { commit_ts }),
            KeyStatus::RolledBack => {}
            KeyStatus::Locked(_) | KeyStatus::Missing => {
                if matches!(db.get(&lock_key(k))?.and_then(|v| Lock::decode(&v)), Some(l) if l.start_ts == start_ts)
                {
                    ops.push(WriteOp::Delete(lock_key(k)));
                }
                ops.push(WriteOp::Delete(data_key(k, start_ts)));
                ops.push(WriteOp::Put(write_key(k, start_ts), vec![b'r']));
            }
        }
    }
    if !ops.is_empty() {
        db.write_batch(ops)?;
    }
    Ok(Outcome::Ok)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Read {
    Value(Option<Vec<u8>>),
    /// A transaction that may commit below the read timestamp holds `k`.
    Locked(Lock),
}

/// Deliberate bugs for negative-control runs of the checker, compiled in
/// only with the `negative-controls` feature and chosen at run time by
/// `RKV_BREAK=ignore-locks`, `no-first-committer-wins`,
/// `commit-ignores-rollback` (a commit that lands on a key a reader
/// already rolled back) or `tso-trusts-clock` (see [`tso_alloc`]).
#[cfg(feature = "negative-controls")]
fn broken(what: &str) -> bool {
    std::env::var("RKV_BREAK").is_ok_and(|v| v == what)
}

#[cfg(not(feature = "negative-controls"))]
#[inline(always)]
fn broken(_: &str) -> bool {
    false
}

/// Snapshot read of `k` at `ts`.
pub fn get(db: &Db, k: &[u8], ts: u64) -> Result<Read> {
    if let Some(l) = db.get(&lock_key(k))?.and_then(|v| Lock::decode(&v)) {
        if l.start_ts <= ts && !broken("ignore-locks") {
            return Ok(Read::Locked(l));
        }
    }
    for r in write_records(db, k, ts)? {
        let (_, v) = r?;
        if let Some(s) = committed_start_ts(&v) {
            let data = db.get(&data_key(k, s))?;
            return Ok(Read::Value(match data.as_deref() {
                Some([b'p', rest @ ..]) => Some(rest.to_vec()),
                _ => None,
            }));
        }
    }
    Ok(Read::Value(None))
}

/// Low bits of a timestamp below the physical milliseconds.
pub const LOGICAL_BITS: u32 = 18;

/// A timestamp span of `ms` milliseconds (for lock TTLs).
pub fn ms(ms: u64) -> u64 {
    ms << LOGICAL_BITS
}

/// Next timestamp: above the last one and at least the proposing
/// leader's clock (`now_ms`, carried in the log entry so every replica
/// computes the same value). Physical time in the high bits lets a lock
/// TTL mean milliseconds; the counter keeps it strictly increasing even
/// if a new leader's clock is behind.
pub fn tso_alloc(db: &Db, now_ms: u64) -> Result<u64> {
    let last = db
        .get(TSO_KEY)?
        .and_then(|v| v.as_slice().try_into().ok().map(u64::from_le_bytes))
        .unwrap_or(0);
    let ts = if broken("tso-trusts-clock") {
        // The bug: the counter orders timestamps only within one
        // millisecond; otherwise the leader's clock wins, even behind.
        if last >> LOGICAL_BITS == now_ms {
            last + 1
        } else {
            if ms(now_ms) <= last {
                crate::broken_fired("tso-trusts-clock");
            }
            ms(now_ms)
        }
    } else {
        (last + 1).max(ms(now_ms))
    };
    db.put(TSO_KEY, &ts.to_le_bytes())?;
    Ok(ts)
}

/// A transactional request, carried whole in the request and (for the
/// writes) in the log entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TxnOp {
    Prewrite {
        start_ts: u64,
        primary: Vec<u8>,
        ttl: u64,
        muts: Vec<Mutation>,
    },
    Commit {
        keys: Vec<Vec<u8>>,
        start_ts: u64,
        commit_ts: u64,
    },
    Rollback {
        keys: Vec<Vec<u8>>,
        start_ts: u64,
    },
    /// Next timestamp (shard 0 only). The leader fills in its clock when
    /// it proposes; whatever the client sent is ignored.
    Tso {
        now_ms: u64,
    },
    /// Snapshot read (served at a read index, not logged).
    Get {
        key: Vec<u8>,
        ts: u64,
    },
    /// Where `start_ts` stands at `key` (served like a read).
    Check {
        key: Vec<u8>,
        start_ts: u64,
    },
    /// Snapshot reads of several keys of one shard at one read index: one
    /// round trip instead of one per key. Answered with
    /// [`TxnReply::Reads`], one [`Read`] per key in the order asked.
    MultiGet {
        keys: Vec<Vec<u8>>,
        ts: u64,
    },
    /// Ask the leader for a hold on `keys` (see [`super::rowhold`]): advice
    /// to other writers of those rows to wait, asked for before a
    /// transaction takes its start timestamp. Never logged and not a read:
    /// the leader answers from its memory, `Outcome::Ok` once `owner` holds
    /// every key, or `Outcome::Aborted` if it waited `wait_ms` without
    /// getting them. A hold ends `ttl_ms` after it was granted.
    Hold {
        owner: u64,
        keys: Vec<Vec<u8>>,
        ttl_ms: u64,
        wait_ms: u64,
    },
    /// Give back `owner`'s holds on `keys`. Answered `Outcome::Ok`.
    Release {
        owner: u64,
        keys: Vec<Vec<u8>>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TxnReply {
    Outcome(Outcome),
    Read(Read),
    Status(KeyStatus),
    Ts(u64),
    Reads(Vec<Read>),
}

impl TxnOp {
    /// Goes through the log (otherwise a read, or a hold request).
    pub fn is_write(&self) -> bool {
        !matches!(
            self,
            TxnOp::Get { .. }
                | TxnOp::Check { .. }
                | TxnOp::MultiGet { .. }
                | TxnOp::Hold { .. }
                | TxnOp::Release { .. }
        )
    }

    /// A row-hold request: answered by the leader from memory, neither
    /// logged nor served at a read index.
    pub fn is_hold(&self) -> bool {
        matches!(self, TxnOp::Hold { .. } | TxnOp::Release { .. })
    }

    /// User keys it touches; all must live in the receiving shard.
    pub fn keys(&self) -> Vec<&[u8]> {
        match self {
            TxnOp::Prewrite { muts, .. } => muts.iter().map(|(k, _)| k.as_slice()).collect(),
            TxnOp::Commit { keys, .. }
            | TxnOp::Rollback { keys, .. }
            | TxnOp::MultiGet { keys, .. }
            | TxnOp::Hold { keys, .. }
            | TxnOp::Release { keys, .. } => keys.iter().map(|k| k.as_slice()).collect(),
            TxnOp::Tso { .. } => Vec::new(),
            TxnOp::Get { key, .. } | TxnOp::Check { key, .. } => vec![key.as_slice()],
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        let put_keys = |b: &mut Vec<u8>, keys: &[Vec<u8>]| {
            put_varint(b, keys.len() as u64);
            for k in keys {
                put_bytes(b, k);
            }
        };
        match self {
            TxnOp::Prewrite {
                start_ts,
                primary,
                ttl,
                muts,
            } => {
                b.push(1);
                put_varint(&mut b, *start_ts);
                put_bytes(&mut b, primary);
                put_varint(&mut b, *ttl);
                put_varint(&mut b, muts.len() as u64);
                for (k, v) in muts {
                    put_bytes(&mut b, k);
                    match v {
                        Some(v) => {
                            b.push(1);
                            put_bytes(&mut b, v);
                        }
                        None => b.push(0),
                    }
                }
            }
            TxnOp::Commit {
                keys,
                start_ts,
                commit_ts,
            } => {
                b.push(2);
                put_keys(&mut b, keys);
                put_varint(&mut b, *start_ts);
                put_varint(&mut b, *commit_ts);
            }
            TxnOp::Rollback { keys, start_ts } => {
                b.push(3);
                put_keys(&mut b, keys);
                put_varint(&mut b, *start_ts);
            }
            TxnOp::Tso { now_ms } => {
                b.push(4);
                put_varint(&mut b, *now_ms);
            }
            TxnOp::Get { key, ts } => {
                b.push(5);
                put_bytes(&mut b, key);
                put_varint(&mut b, *ts);
            }
            TxnOp::Check { key, start_ts } => {
                b.push(6);
                put_bytes(&mut b, key);
                put_varint(&mut b, *start_ts);
            }
            TxnOp::MultiGet { keys, ts } => {
                b.push(7);
                put_keys(&mut b, keys);
                put_varint(&mut b, *ts);
            }
            TxnOp::Hold {
                owner,
                keys,
                ttl_ms,
                wait_ms,
            } => {
                b.push(8);
                put_varint(&mut b, *owner);
                put_keys(&mut b, keys);
                put_varint(&mut b, *ttl_ms);
                put_varint(&mut b, *wait_ms);
            }
            TxnOp::Release { owner, keys } => {
                b.push(9);
                put_varint(&mut b, *owner);
                put_keys(&mut b, keys);
            }
        }
        b
    }

    pub fn decode(b: &[u8]) -> Option<TxnOp> {
        let mut p = 1;
        let get_keys = |b: &[u8], p: &mut usize| -> Option<Vec<Vec<u8>>> {
            let n = get_varint(b, p)?;
            let mut keys = Vec::new();
            for _ in 0..n {
                keys.push(get_bytes(b, p)?.to_vec());
            }
            Some(keys)
        };
        let op = match *b.first()? {
            1 => {
                let start_ts = get_varint(b, &mut p)?;
                let primary = get_bytes(b, &mut p)?.to_vec();
                let ttl = get_varint(b, &mut p)?;
                let n = get_varint(b, &mut p)?;
                let mut muts = Vec::new();
                for _ in 0..n {
                    let k = get_bytes(b, &mut p)?.to_vec();
                    let tag = *b.get(p)?;
                    p += 1;
                    let v = match tag {
                        1 => Some(get_bytes(b, &mut p)?.to_vec()),
                        0 => None,
                        _ => return None,
                    };
                    muts.push((k, v));
                }
                TxnOp::Prewrite {
                    start_ts,
                    primary,
                    ttl,
                    muts,
                }
            }
            2 => {
                let keys = get_keys(b, &mut p)?;
                let start_ts = get_varint(b, &mut p)?;
                let commit_ts = get_varint(b, &mut p)?;
                TxnOp::Commit {
                    keys,
                    start_ts,
                    commit_ts,
                }
            }
            3 => {
                let keys = get_keys(b, &mut p)?;
                let start_ts = get_varint(b, &mut p)?;
                TxnOp::Rollback { keys, start_ts }
            }
            4 => TxnOp::Tso {
                now_ms: get_varint(b, &mut p)?,
            },
            5 => {
                let key = get_bytes(b, &mut p)?.to_vec();
                let ts = get_varint(b, &mut p)?;
                TxnOp::Get { key, ts }
            }
            6 => {
                let key = get_bytes(b, &mut p)?.to_vec();
                let start_ts = get_varint(b, &mut p)?;
                TxnOp::Check { key, start_ts }
            }
            7 => {
                let keys = get_keys(b, &mut p)?;
                let ts = get_varint(b, &mut p)?;
                TxnOp::MultiGet { keys, ts }
            }
            8 => {
                let owner = get_varint(b, &mut p)?;
                let keys = get_keys(b, &mut p)?;
                let ttl_ms = get_varint(b, &mut p)?;
                let wait_ms = get_varint(b, &mut p)?;
                TxnOp::Hold {
                    owner,
                    keys,
                    ttl_ms,
                    wait_ms,
                }
            }
            9 => {
                let owner = get_varint(b, &mut p)?;
                let keys = get_keys(b, &mut p)?;
                TxnOp::Release { owner, keys }
            }
            _ => return None,
        };
        (p == b.len()).then_some(op)
    }

    /// Apply a logged op on one shard (inside Raft apply).
    pub fn apply(&self, db: &Db) -> Result<TxnReply> {
        Ok(match self {
            TxnOp::Prewrite {
                start_ts,
                primary,
                ttl,
                muts,
            } => TxnReply::Outcome(prewrite(db, *start_ts, primary, *ttl, muts)?),
            TxnOp::Commit {
                keys,
                start_ts,
                commit_ts,
            } => TxnReply::Outcome(commit(db, keys, *start_ts, *commit_ts)?),
            TxnOp::Rollback { keys, start_ts } => TxnReply::Outcome(rollback(db, keys, *start_ts)?),
            TxnOp::Tso { now_ms } => TxnReply::Ts(tso_alloc(db, *now_ms)?),
            TxnOp::Get { .. } | TxnOp::Check { .. } | TxnOp::MultiGet { .. } => self.read(db)?,
            // Holds are never logged; one that arrived in a log changes nothing.
            TxnOp::Hold { .. } | TxnOp::Release { .. } => TxnReply::Outcome(Outcome::Aborted),
        })
    }

    /// Serve a read op at an applied index.
    pub fn read(&self, db: &Db) -> Result<TxnReply> {
        Ok(match self {
            TxnOp::Get { key, ts } => TxnReply::Read(get(db, key, *ts)?),
            TxnOp::Check { key, start_ts } => TxnReply::Status(status(db, key, *start_ts)?),
            TxnOp::MultiGet { keys, ts } => TxnReply::Reads(
                keys.iter()
                    .map(|k| get(db, k, *ts))
                    .collect::<Result<_>>()?,
            ),
            _ => TxnReply::Outcome(Outcome::Aborted),
        })
    }
}

impl TxnReply {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        let put_lock = |b: &mut Vec<u8>, l: &Lock| put_bytes(b, &l.encode());
        match self {
            TxnReply::Outcome(o) => {
                b.push(1);
                match o {
                    Outcome::Ok => b.push(0),
                    Outcome::Conflict { key, commit_ts } => {
                        b.push(1);
                        put_bytes(&mut b, key);
                        put_varint(&mut b, *commit_ts);
                    }
                    Outcome::Locked { key, lock } => {
                        b.push(2);
                        put_bytes(&mut b, key);
                        put_lock(&mut b, lock);
                    }
                    Outcome::Aborted => b.push(3),
                    Outcome::Committed { commit_ts } => {
                        b.push(4);
                        put_varint(&mut b, *commit_ts);
                    }
                }
            }
            TxnReply::Read(Read::Value(None)) => b.push(2),
            TxnReply::Read(Read::Value(Some(v))) => {
                b.push(3);
                put_bytes(&mut b, v);
            }
            TxnReply::Read(Read::Locked(l)) => {
                b.push(4);
                put_lock(&mut b, l);
            }
            TxnReply::Status(s) => {
                b.push(5);
                match s {
                    KeyStatus::Committed { commit_ts } => {
                        b.push(0);
                        put_varint(&mut b, *commit_ts);
                    }
                    KeyStatus::RolledBack => b.push(1),
                    KeyStatus::Locked(l) => {
                        b.push(2);
                        put_lock(&mut b, l);
                    }
                    KeyStatus::Missing => b.push(3),
                }
            }
            TxnReply::Ts(ts) => {
                b.push(6);
                put_varint(&mut b, *ts);
            }
            TxnReply::Reads(reads) => {
                b.push(7);
                put_varint(&mut b, reads.len() as u64);
                for r in reads {
                    match r {
                        Read::Value(None) => b.push(0),
                        Read::Value(Some(v)) => {
                            b.push(1);
                            put_bytes(&mut b, v);
                        }
                        Read::Locked(l) => {
                            b.push(2);
                            put_lock(&mut b, l);
                        }
                    }
                }
            }
        }
        b
    }

    pub fn decode(b: &[u8]) -> Option<TxnReply> {
        let mut p = 1;
        let get_lock = |b: &[u8], p: &mut usize| Lock::decode(get_bytes(b, p)?);
        let r = match *b.first()? {
            1 => {
                let tag = *b.get(p)?;
                p += 1;
                TxnReply::Outcome(match tag {
                    0 => Outcome::Ok,
                    1 => Outcome::Conflict {
                        key: get_bytes(b, &mut p)?.to_vec(),
                        commit_ts: get_varint(b, &mut p)?,
                    },
                    2 => Outcome::Locked {
                        key: get_bytes(b, &mut p)?.to_vec(),
                        lock: get_lock(b, &mut p)?,
                    },
                    3 => Outcome::Aborted,
                    4 => Outcome::Committed {
                        commit_ts: get_varint(b, &mut p)?,
                    },
                    _ => return None,
                })
            }
            2 => TxnReply::Read(Read::Value(None)),
            3 => TxnReply::Read(Read::Value(Some(get_bytes(b, &mut p)?.to_vec()))),
            4 => TxnReply::Read(Read::Locked(get_lock(b, &mut p)?)),
            5 => {
                let tag = *b.get(p)?;
                p += 1;
                TxnReply::Status(match tag {
                    0 => KeyStatus::Committed {
                        commit_ts: get_varint(b, &mut p)?,
                    },
                    1 => KeyStatus::RolledBack,
                    2 => KeyStatus::Locked(get_lock(b, &mut p)?),
                    3 => KeyStatus::Missing,
                    _ => return None,
                })
            }
            6 => TxnReply::Ts(get_varint(b, &mut p)?),
            7 => {
                let n = get_varint(b, &mut p)?;
                let mut reads = Vec::new();
                for _ in 0..n {
                    let tag = *b.get(p)?;
                    p += 1;
                    reads.push(match tag {
                        0 => Read::Value(None),
                        1 => Read::Value(Some(get_bytes(b, &mut p)?.to_vec())),
                        2 => Read::Locked(get_lock(b, &mut p)?),
                        _ => return None,
                    });
                }
                TxnReply::Reads(reads)
            }
            _ => return None,
        };
        (p == b.len()).then_some(r)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Options;

    fn db() -> (tempfile::TempDir, Db) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
        (dir, db)
    }

    fn m(k: &str, v: Option<&str>) -> Mutation {
        (k.as_bytes().to_vec(), v.map(|v| v.as_bytes().to_vec()))
    }

    fn val(db: &Db, k: &str, ts: u64) -> Option<String> {
        match get(db, k.as_bytes(), ts).unwrap() {
            Read::Value(v) => v.map(|v| String::from_utf8(v).unwrap()),
            Read::Locked(l) => panic!("{k} locked by {l:?}"),
        }
    }

    #[test]
    fn committed_writes_are_visible_from_commit_ts_only() {
        let (_d, db) = db();
        let keys = vec![b"a".to_vec(), b"b".to_vec()];
        let muts = [m("a", Some("1")), m("b", Some("2"))];
        assert_eq!(prewrite(&db, 10, b"a", 100, &muts).unwrap(), Outcome::Ok);
        // Readers at or after start_ts must resolve the lock first.
        assert!(matches!(get(&db, b"a", 10).unwrap(), Read::Locked(l) if l.start_ts == 10));
        // A reader below start_ts cannot see it and is not blocked.
        assert_eq!(val(&db, "a", 9), None);
        assert_eq!(commit(&db, &keys, 10, 12).unwrap(), Outcome::Ok);
        assert_eq!(val(&db, "a", 11), None);
        assert_eq!(val(&db, "a", 12).as_deref(), Some("1"));
        assert_eq!(val(&db, "b", 50).as_deref(), Some("2"));
        // Idempotent.
        assert_eq!(commit(&db, &keys, 10, 12).unwrap(), Outcome::Ok);
        assert_eq!(
            status(&db, b"a", 10).unwrap(),
            KeyStatus::Committed { commit_ts: 12 }
        );

        // A later transaction deletes "a"; older snapshots still read it.
        assert_eq!(
            prewrite(&db, 20, b"a", 100, &[m("a", None)]).unwrap(),
            Outcome::Ok
        );
        assert_eq!(commit(&db, &[b"a".to_vec()], 20, 21).unwrap(), Outcome::Ok);
        assert_eq!(val(&db, "a", 20).as_deref(), Some("1"));
        assert_eq!(val(&db, "a", 21), None);
    }

    #[test]
    fn reads_and_writes_of_a_hot_key_do_not_read_its_whole_history() {
        let (_d, db) = db();
        let k = vec![b"w".to_vec()];
        // 300 committed versions, as a TPC-C warehouse row gains them.
        for i in 0..300u64 {
            let (s, c) = (10 + 2 * i, 11 + 2 * i);
            let v = format!("v{i}");
            assert_eq!(
                prewrite(&db, s, b"w", 100, &[m("w", Some(&v))]).unwrap(),
                Outcome::Ok
            );
            assert_eq!(commit(&db, &k, s, c).unwrap(), Outcome::Ok);
        }
        let last = 11 + 2 * 299;
        let read = |f: &mut dyn FnMut()| {
            RECORDS_READ.with(|c| c.set(0));
            f();
            RECORDS_READ.with(|c| c.get())
        };
        // The newest version, and one from the middle of the history.
        assert_eq!(
            read(&mut || assert_eq!(val(&db, "w", u64::MAX).as_deref(), Some("v299"))),
            1
        );
        assert!(read(&mut || assert_eq!(val(&db, "w", 311).as_deref(), Some("v150"))) <= 2);
        // First committer wins looks at the records newer than its start.
        assert_eq!(
            read(&mut || assert_eq!(
                prewrite(&db, last + 1, b"w", 100, &[m("w", Some("x"))]).unwrap(),
                Outcome::Ok
            )),
            1
        );
        // Another transaction's status stops below its start too.
        assert!(
            read(&mut || assert_eq!(
                status(&db, b"w", last - 1).unwrap(),
                KeyStatus::Committed { commit_ts: last }
            )) <= 3
        );
    }

    #[test]
    fn first_committer_wins_and_locks_block() {
        let (_d, db) = db();
        // T1 starts at 10, T2 at 11; T2 commits "x" at 12 first.
        assert_eq!(
            prewrite(&db, 11, b"x", 100, &[m("x", Some("t2"))]).unwrap(),
            Outcome::Ok
        );
        // T1 meets T2's lock.
        assert!(matches!(
            prewrite(&db, 10, b"x", 100, &[m("x", Some("t1"))]).unwrap(),
            Outcome::Locked { lock, .. } if lock.start_ts == 11
        ));
        assert_eq!(commit(&db, &[b"x".to_vec()], 11, 12).unwrap(), Outcome::Ok);
        // T1 started before T2 committed: lost-update prevention.
        assert_eq!(
            prewrite(&db, 10, b"x", 100, &[m("x", Some("t1"))]).unwrap(),
            Outcome::Conflict {
                key: b"x".to_vec(),
                commit_ts: 12
            }
        );
        // A transaction that started after the commit may write.
        assert_eq!(
            prewrite(&db, 13, b"x", 100, &[m("x", Some("t3"))]).unwrap(),
            Outcome::Ok
        );
    }

    #[test]
    fn prewrite_is_all_or_nothing() {
        let (_d, db) = db();
        assert_eq!(
            prewrite(&db, 5, b"q", 100, &[m("q", Some("held"))]).unwrap(),
            Outcome::Ok
        );
        let r = prewrite(&db, 6, b"p", 100, &[m("p", Some("1")), m("q", Some("2"))]).unwrap();
        assert!(matches!(r, Outcome::Locked { .. }));
        assert_eq!(db.get(&lock_key(b"p")).unwrap(), None, "partial prewrite");
    }

    /// The planted `commit-ignores-rollback` bug counts a firing only when
    /// its write lands: a commit that aborts at a later key wrote nothing,
    /// so it fired nothing. Without the bug a rolled-back key aborts.
    #[test]
    fn a_planted_commit_over_a_rollback_counts_only_what_it_wrote() {
        let (_d, db) = db();
        let a = b"a".to_vec();
        assert_eq!(
            prewrite(&db, 10, b"a", 100, &[m("a", Some("1"))]).unwrap(),
            Outcome::Ok
        );
        assert_eq!(
            rollback(&db, std::slice::from_ref(&a), 10).unwrap(),
            Outcome::Ok
        );

        // "a" rolled back, then "zz" never prewritten: aborts, counts 0.
        let both = [a.clone(), b"zz".to_vec()];
        assert_eq!(
            commit_with(&db, &both, 10, 12, true).unwrap(),
            (Outcome::Aborted, 0)
        );
        assert_eq!(status(&db, b"a", 10).unwrap(), KeyStatus::RolledBack);

        // The correct build refuses outright.
        assert_eq!(
            commit_with(&db, std::slice::from_ref(&a), 10, 12, false).unwrap(),
            (Outcome::Aborted, 0)
        );
        // The planted bug writes over the rollback, and counts it once.
        assert_eq!(
            commit_with(&db, &[a], 10, 12, true).unwrap(),
            (Outcome::Ok, 1)
        );
        assert_eq!(
            status(&db, b"a", 10).unwrap(),
            KeyStatus::Committed { commit_ts: 12 }
        );
    }

    /// `commit` passes on `commit_with`'s firings to the counter `jepsen`
    /// reads. Needs `RKV_BREAK=commit-ignores-rollback` set for the whole
    /// process, so it is ignored by default; CI runs it alone, by its full
    /// name with `--features negative-controls -- --ignored --exact`.
    #[cfg(feature = "negative-controls")]
    mod negative_controls {
        use super::*;

        #[test]
        #[ignore = "needs RKV_BREAK=commit-ignores-rollback"]
        fn a_planted_commit_counts_its_firing_through_commit() {
            assert_eq!(
                std::env::var("RKV_BREAK").as_deref(),
                Ok("commit-ignores-rollback")
            );
            let what = "commit-ignores-rollback";
            let (_d, db) = db();
            let a = b"a".to_vec();
            assert_eq!(
                prewrite(&db, 10, b"a", 100, &[m("a", Some("1"))]).unwrap(),
                Outcome::Ok
            );
            assert_eq!(
                rollback(&db, std::slice::from_ref(&a), 10).unwrap(),
                Outcome::Ok
            );
            let before = crate::fired_count(what);
            let both = [a.clone(), b"zz".to_vec()];
            assert_eq!(commit(&db, &both, 10, 12).unwrap(), Outcome::Aborted);
            assert_eq!(crate::fired_count(what), before, "an abort fired nothing");
            assert_eq!(commit(&db, &[a], 10, 12).unwrap(), Outcome::Ok);
            assert_eq!(crate::fired_count(what), before + 1);
        }
    }

    #[test]
    fn rollback_wins_over_a_late_commit_and_loses_to_an_earlier_one() {
        let (_d, db) = db();
        assert_eq!(
            prewrite(&db, 30, b"k", 5, &[m("k", Some("v"))]).unwrap(),
            Outcome::Ok
        );
        let lock = Lock::decode(&db.get(&lock_key(b"k")).unwrap().unwrap()).unwrap();
        assert!(!lock.expired_at(34) && lock.expired_at(35));
        assert_eq!(rollback(&db, &[b"k".to_vec()], 30).unwrap(), Outcome::Ok);
        assert_eq!(status(&db, b"k", 30).unwrap(), KeyStatus::RolledBack);
        // The client wakes up and tries to commit: refused.
        assert_eq!(
            commit(&db, &[b"k".to_vec()], 30, 40).unwrap(),
            Outcome::Aborted
        );
        // A replayed prewrite of the same transaction is refused too.
        assert!(matches!(
            prewrite(&db, 30, b"k", 5, &[m("k", Some("v"))]).unwrap(),
            Outcome::Conflict { commit_ts: 30, .. }
        ));
        assert_eq!(val(&db, "k", 100), None);
        // Another transaction's rollback marker is not a conflict.
        assert_eq!(
            prewrite(&db, 29, b"k", 5, &[m("k", Some("w"))]).unwrap(),
            Outcome::Ok
        );

        assert_eq!(
            prewrite(&db, 50, b"c", 5, &[m("c", Some("v"))]).unwrap(),
            Outcome::Ok
        );
        assert_eq!(commit(&db, &[b"c".to_vec()], 50, 51).unwrap(), Outcome::Ok);
        assert_eq!(
            rollback(&db, &[b"c".to_vec()], 50).unwrap(),
            Outcome::Committed { commit_ts: 51 }
        );
        assert_eq!(val(&db, "c", 60).as_deref(), Some("v"));
    }

    #[test]
    fn op_and_reply_codecs_round_trip() {
        let lock = Lock {
            start_ts: 4,
            ttl: 9,
            primary: b"p".to_vec(),
        };
        let ops = [
            TxnOp::Prewrite {
                start_ts: 1,
                primary: b"a".to_vec(),
                ttl: 3,
                muts: vec![m("a", Some("1")), m("b", None)],
            },
            TxnOp::Commit {
                keys: vec![b"a".to_vec()],
                start_ts: 1,
                commit_ts: 2,
            },
            TxnOp::Rollback {
                keys: vec![],
                start_ts: 1,
            },
            TxnOp::Tso { now_ms: 17 },
            TxnOp::Get {
                key: b"k".to_vec(),
                ts: u64::MAX,
            },
            TxnOp::Check {
                key: b"k".to_vec(),
                start_ts: 5,
            },
            TxnOp::MultiGet {
                keys: vec![b"a".to_vec(), b"".to_vec(), b"c".to_vec()],
                ts: 9,
            },
            TxnOp::MultiGet {
                keys: vec![],
                ts: 0,
            },
            TxnOp::Hold {
                owner: u64::MAX,
                keys: vec![b"a".to_vec(), b"c".to_vec()],
                ttl_ms: 3000,
                wait_ms: 700,
            },
            TxnOp::Release {
                owner: 77,
                keys: vec![b"a".to_vec()],
            },
        ];
        for op in ops {
            assert_eq!(TxnOp::decode(&op.encode()), Some(op.clone()));
            // A hold request is neither logged nor a read, and names its rows
            // so the server can check them against its bounds.
            let hold = matches!(op, TxnOp::Hold { .. } | TxnOp::Release { .. });
            assert_eq!(op.is_hold(), hold);
            if hold {
                assert!(!op.is_write());
                assert_eq!(op.keys().first(), Some(&&b"a"[..]));
            }
        }
        let replies = [
            TxnReply::Outcome(Outcome::Ok),
            TxnReply::Outcome(Outcome::Conflict {
                key: b"x".to_vec(),
                commit_ts: 7,
            }),
            TxnReply::Outcome(Outcome::Locked {
                key: b"x".to_vec(),
                lock: lock.clone(),
            }),
            TxnReply::Outcome(Outcome::Aborted),
            TxnReply::Outcome(Outcome::Committed { commit_ts: 8 }),
            TxnReply::Read(Read::Value(None)),
            TxnReply::Read(Read::Value(Some(b"v".to_vec()))),
            TxnReply::Read(Read::Locked(lock.clone())),
            TxnReply::Status(KeyStatus::Committed { commit_ts: 3 }),
            TxnReply::Status(KeyStatus::RolledBack),
            TxnReply::Status(KeyStatus::Locked(lock.clone())),
            TxnReply::Status(KeyStatus::Missing),
            TxnReply::Ts(99),
            TxnReply::Reads(vec![]),
            TxnReply::Reads(vec![
                Read::Value(None),
                Read::Value(Some(b"v".to_vec())),
                Read::Value(Some(vec![])),
                Read::Locked(lock),
            ]),
        ];
        for r in replies {
            assert_eq!(TxnReply::decode(&r.encode()), Some(r));
        }
    }

    #[test]
    fn is_row_takes_only_the_rows_a_transaction_writes() {
        for k in [&b"acct"[..], b"acct\x00", b"a\x00b"] {
            for r in [
                data_key(k, 7),
                lock_key(k),
                write_key(k, 9),
                write_key(k, 0xff_ff93),
            ] {
                assert!(is_row(&r), "{r:?}");
            }
        }
        for r in [
            &b"acct"[..],                                           // a plain key
            b"acct\x00\x00",                                        // no family
            b"acct\x00\x00q",                                       // unknown family
            b"acct\x00\x00q\x00\x00\x00\x00\x00\x00\x00\x00", // unknown family, with a timestamp
            b"acct\x00\x00l\x00",                             // a lock row with a suffix
            b"acct\x00\x00d\x00\x00\x00",                     // a short timestamp
            b"acct\x00\x00w\x00\x00\x00\x00\x00\x00\x00\x00\x00", // a long one
            b"\x00\x00l",                                     // no user key
            b"acct\x00\x00d",                                 // a data row without its timestamp
            b"acct\x00\x00w",                                 // a write row without its timestamp
            b"acct\x00\x00l\x00\x00\x00\x00\x00\x00\x00\x00", // a lock row with a timestamp
            b"\x00\x00d\x00\x00\x00\x00\x00\x00\x00\x00",     // a data row with no user key
            b"a\x00\x00b\x00\x00d\x00\x00\x00\x00\x00\x00\x00\x00", // a data row whose key holds the separator
            b"\x00\x00rkv/tso",                                     // the oracle's row
            b"a\x00\x00b\x00\x00l", // a user key holding the separator
        ] {
            assert!(!is_row(r), "{r:?}");
        }
    }

    #[test]
    fn keys_rows_and_timestamps() {
        assert!(valid_key(b"acct/1") && !valid_key(b"") && !valid_key(b"a\x00\x00b"));
        assert!(!valid_key(b"\x00\x00rkv/x"));
        for r in [
            data_key(b"acct", 7),
            lock_key(b"acct"),
            write_key(b"acct", 9),
        ] {
            assert_eq!(user_key_of(&r), Some(&b"acct"[..]));
            // Every row sorts after its key and before the next key.
            assert!(r.as_slice() > &b"acct"[..] && r.as_slice() < &b"acct\x00\x01"[..]);
        }
        assert!(write_key(b"k", 9) < write_key(b"k", 8), "newest first");
        let (_d, db) = db();
        assert_eq!(tso_alloc(&db, 0).unwrap(), 1);
        assert_eq!(tso_alloc(&db, 0).unwrap(), 2);
        assert_eq!(tso_alloc(&db, 5).unwrap(), ms(5));
        // A leader whose clock is behind still moves forward.
        assert_eq!(tso_alloc(&db, 1).unwrap(), ms(5) + 1);
        let l = Lock {
            start_ts: 3,
            ttl: 4,
            primary: b"p".to_vec(),
        };
        assert_eq!(Lock::decode(&l.encode()), Some(l));
    }
}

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
    let mut ops = Vec::new();
    for k in keys {
        match status(db, k, start_ts)? {
            KeyStatus::Locked(_) => {
                let mut rec = vec![b'c'];
                rec.extend_from_slice(&start_ts.to_be_bytes());
                ops.push(WriteOp::Put(write_key(k, commit_ts), rec));
                ops.push(WriteOp::Delete(lock_key(k)));
            }
            KeyStatus::Committed { .. } => {}
            KeyStatus::RolledBack | KeyStatus::Missing => return Ok(Outcome::Aborted),
        }
    }
    if !ops.is_empty() {
        db.write_batch(ops)?;
    }
    Ok(Outcome::Ok)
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
/// `RKV_BREAK=ignore-locks` or `RKV_BREAK=no-first-committer-wins`.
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

/// Raise the oracle's bound: above the last one and at least `ms(now_ms)`
/// (`now_ms` is carried in the log entry, so every replica computes the
/// same value). Returns the new bound.
///
/// The bound is the highest timestamp any leader may have handed out. A
/// leader reserves a window with one such entry (its clock plus
/// [`TSO_WINDOW_MS`]) and then hands out timestamps below the bound from
/// memory ([`TsoLeader`]), so a timestamp costs no log entry of its own.
pub fn tso_alloc(db: &Db, now_ms: u64) -> Result<u64> {
    let last = db
        .get(TSO_KEY)?
        .and_then(|v| v.as_slice().try_into().ok().map(u64::from_le_bytes))
        .unwrap_or(0);
    let ts = (last + 1).max(ms(now_ms));
    db.put(TSO_KEY, &ts.to_le_bytes())?;
    Ok(ts)
}

/// The oracle's bound in `db` (0: none yet).
pub fn tso_bound(db: &Db) -> Result<u64> {
    Ok(db
        .get(TSO_KEY)?
        .and_then(|v| v.as_slice().try_into().ok().map(u64::from_le_bytes))
        .unwrap_or(0))
}

/// How far past its clock a leader reserves timestamps with one log entry.
///
/// A new leader starts at the last leader's bound, so after a change of
/// the oracle's leader timestamps run ahead of the clock by up to a
/// window (more if the two clocks disagree) until the clock catches up. Lock TTLs are measured in timestamps: a lock younger
/// than that lead can look expired right after the change, and a reader
/// may then roll its transaction back (the owner's commit fails and it
/// retries; nothing is lost). Keeping the window well under
/// `TXN_LOCK_TTL_MS` keeps that rare.
pub const TSO_WINDOW_MS: u64 = 1_000;

/// The `now_ms` of a log entry that raises `bound` by a window past
/// `clock_ms`, or past `bound` itself when the clock is behind it (a new
/// leader with a slow clock must still get a whole window, not one
/// timestamp per entry).
pub fn tso_extension(bound: u64, clock_ms: u64) -> u64 {
    clock_ms.max((bound >> LOGICAL_BITS) + 1) + TSO_WINDOW_MS
}

/// The oracle on the leader: the last timestamp it handed out, in memory.
///
/// Timestamps must be unique and increase in real time across leaders: a
/// timestamp handed out after another request's answer was received is
/// above that answer. Three rules give that:
///
/// 1. The caller hands one out only after a ReadIndex round, begun after
///    the request arrived, confirmed it was still the leader. A leader
///    that was deposed before the request arrived cannot finish such a
///    round, so every timestamp answered before the request arrived came
///    from this leader or an earlier one.
/// 2. A leader never goes past the bound in its applied state. An applied
///    bound is committed, so every later leader has it in its log.
/// 3. A leader hands nothing out until a bound-raising entry it appended
///    in its own term has applied ([`TsoLeader::arm`]), and then starts
///    above the bound that entry found. That bound is the last one any
///    earlier leader could have seen applied, so by rule 2 it is above
///    everything earlier leaders handed out. The bound a node happens to
///    have applied when it wins an election is not enough: it may not
///    have applied the last leader's entries yet.
///
/// Physical time in the high bits lets a lock TTL mean milliseconds; the
/// counter in the low bits keeps timestamps increasing when the clock
/// stands still or is behind.
#[derive(Debug, Default)]
pub struct TsoLeader {
    /// The term `last` belongs to: the one this node was armed in.
    term: u64,
    last: u64,
}

impl TsoLeader {
    /// A bound-raising entry appended in `entry_term` has applied on this
    /// node; `before` is the bound it found, and `leading` the term this
    /// node leads now, if it leads one. Only the leader of a term appends
    /// entries in it, so an entry of the term this node still leads is its
    /// own: the first such entry starts the term's timestamps above
    /// `before`. Any other entry (an earlier leader's, or this node's from
    /// a term it has since lost) arms nothing.
    pub fn arm(&mut self, entry_term: u64, leading: Option<u64>, before: u64) {
        if leading == Some(entry_term) && self.term != entry_term {
            self.term = entry_term;
            self.last = before;
        }
    }

    /// The next timestamp for the leader of `term`, whose applied state
    /// holds `bound`, at clock `clock_ms`. `None`: the bound must be
    /// raised (a log entry, [`tso_extension`]) before another is due,
    /// because the window is used up or this term is not armed yet.
    pub fn next(&mut self, term: u64, bound: u64, clock_ms: u64) -> Option<u64> {
        if self.term != term {
            return None;
        }
        let ts = (self.last + 1).max(ms(clock_ms));
        if ts > bound {
            return None;
        }
        self.last = ts;
        Some(ts)
    }

    /// Room left below `bound` after the last timestamp handed out in
    /// `term` (none before the term is armed).
    pub fn room(&self, term: u64, bound: u64) -> u64 {
        if self.term != term {
            return 0;
        }
        bound.saturating_sub(self.last)
    }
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
    /// From a client: the next timestamp (shard 0 only; `now_ms` is
    /// ignored). The leader answers it like a read, from [`TsoLeader`].
    /// In the log: raise the oracle's bound to at least `ms(now_ms)`
    /// ([`tso_alloc`]); only the leader proposes that.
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
    /// Goes through the log (otherwise a read).
    pub fn is_write(&self) -> bool {
        !matches!(
            self,
            TxnOp::Get { .. } | TxnOp::Check { .. } | TxnOp::MultiGet { .. }
        )
    }

    /// User keys it touches; all must live in the receiving shard.
    pub fn keys(&self) -> Vec<&[u8]> {
        match self {
            TxnOp::Prewrite { muts, .. } => muts.iter().map(|(k, _)| k.as_slice()).collect(),
            TxnOp::Commit { keys, .. }
            | TxnOp::Rollback { keys, .. }
            | TxnOp::MultiGet { keys, .. } => keys.iter().map(|k| k.as_slice()).collect(),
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
        ];
        for op in ops {
            assert_eq!(TxnOp::decode(&op.encode()), Some(op));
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
        assert_eq!(tso_bound(&db).unwrap(), 0);
        assert_eq!(tso_alloc(&db, 0).unwrap(), 1);
        assert_eq!(tso_bound(&db).unwrap(), 1);
        assert_eq!(tso_alloc(&db, 0).unwrap(), 2);
        assert_eq!(tso_alloc(&db, 5).unwrap(), ms(5));
        // A leader whose clock is behind still moves forward.
        assert_eq!(tso_alloc(&db, 1).unwrap(), ms(5) + 1);
        // A window reserved from a clock behind the bound is still a whole window.
        let bound = tso_bound(&db).unwrap();
        let ext = tso_extension(bound, 0);
        assert_eq!(tso_alloc(&db, ext).unwrap(), ms(ext));
        assert_eq!(tso_bound(&db).unwrap(), ms(ext));
        assert!(ms(ext) >= bound + ms(TSO_WINDOW_MS));
        let l = Lock {
            start_ts: 3,
            ttl: 4,
            primary: b"p".to_vec(),
        };
        assert_eq!(Lock::decode(&l.encode()), Some(l));
    }

    #[test]
    fn a_leader_hands_out_timestamps_inside_its_window() {
        let mut o = TsoLeader::default();
        // Not armed: nothing may be handed out, whatever bound is applied.
        assert_eq!(o.next(1, 0, 10), None);
        assert_eq!(o.next(1, ms(5_000), 10), None);
        assert_eq!(o.room(1, ms(5_000)), 0);
        // Its own entry raised the bound from 0.
        let bound = ms(tso_extension(0, 10));
        assert_eq!(bound, ms(10 + TSO_WINDOW_MS));
        o.arm(1, Some(1), 0);
        // The clock in the high bits; the counter while the clock stands still.
        assert_eq!(o.next(1, bound, 10), Some(ms(10)));
        assert_eq!(o.next(1, bound, 10), Some(ms(10) + 1));
        assert_eq!(o.next(1, bound, 12), Some(ms(12)));
        // A clock that steps back does not move timestamps back.
        assert_eq!(o.next(1, bound, 11), Some(ms(12) + 1));
        assert_eq!(o.room(1, bound), bound - ms(12) - 1);
        // A later entry of the same term raises the bound and nothing else.
        o.arm(1, Some(1), bound);
        assert_eq!(o.next(1, bound, 11), Some(ms(12) + 2));
        // Up to the bound, and not past it however far the clock has moved.
        assert_eq!(o.next(1, bound, 10 + TSO_WINDOW_MS), Some(bound));
        assert_eq!(o.next(1, bound, 10 + TSO_WINDOW_MS), None);
        assert_eq!(o.next(1, bound, 20 + TSO_WINDOW_MS), None);
        assert_eq!(o.room(1, bound), 0);
    }

    #[test]
    fn a_new_leader_starts_above_everything_an_earlier_one_could_hand_out() {
        // The leader of term 1 has a fast clock.
        let mut a = TsoLeader::default();
        let bound = ms(tso_extension(0, 1_000));
        a.arm(1, Some(1), 0);
        let first = a.next(1, bound, 1_000).unwrap();
        let second = a.next(1, bound, 1_001).unwrap();
        assert!(first < second && second <= bound);
        // Term 2's leader has a clock 900 ms behind. Its clock would repeat
        // or undercut `second`, and it does not know what term 1 handed
        // out, only the bound: it must wait for its own entry.
        let mut b = TsoLeader::default();
        assert_eq!(b.next(2, bound, 100), None);
        let bound2 = ms(tso_extension(bound, 100));
        assert!(
            bound2 >= bound + ms(TSO_WINDOW_MS),
            "a whole window, not one timestamp per log entry"
        );
        b.arm(2, Some(2), bound);
        assert_eq!(b.next(2, bound2, 100), Some(bound + 1));
        assert_eq!(b.next(2, bound2, 100), Some(bound + 2));
        // The first node leads again in term 3. What it remembers from
        // term 1 is stale: nothing until its own entry of term 3 applies.
        assert_eq!(a.next(3, bound2, 1_002), None);
        assert_eq!(a.room(3, bound2), 0);
        let bound3 = ms(tso_extension(bound2, 1_002));
        a.arm(3, Some(3), bound2);
        assert_eq!(a.next(3, bound3, 1_002), Some(bound2 + 1));
    }

    #[test]
    fn a_leader_that_has_not_applied_its_predecessors_bound_waits() {
        // Term 1's leader raised the bound to `seen` and then, in entries
        // the next leader-to-be has not applied yet, on to `late`, and
        // handed out timestamps up to `late`.
        let seen = ms(tso_extension(0, 1_000));
        let late = ms(tso_extension(seen, 5_000));
        // Term 2's leader still has `seen` applied when the first request
        // comes, and a slow clock. `seen + 1` would repeat a timestamp of
        // term 1.
        let mut b = TsoLeader::default();
        assert_eq!(b.next(2, seen, 100), None);
        // Term 1's last entry applies on it now. That is not its own
        // entry: it still does not know what term 1 handed out.
        b.arm(1, Some(2), seen);
        assert_eq!(b.next(2, late, 100), None);
        // Its own entry applies after term 1's, so it found `late`.
        let bound = ms(tso_extension(late, 100));
        b.arm(2, Some(2), late);
        assert_eq!(b.next(2, bound, 100), Some(late + 1));
        // An entry of term 2 applying on a follower, or on a node that
        // leads a later term by then, arms nothing.
        let mut c = TsoLeader::default();
        c.arm(2, None, late);
        assert_eq!(c.next(2, bound, 100), None);
        c.arm(2, Some(3), late);
        assert_eq!(c.next(2, bound, 100), None);
        assert_eq!(c.next(3, bound, 100), None);
    }
}

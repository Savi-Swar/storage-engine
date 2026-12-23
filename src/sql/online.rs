//! Online `CREATE INDEX`: build a secondary index while other sessions
//! keep reading and writing the table (the F1 schema-change recipe, on one
//! node).
//!
//! 1. Register the index as **write-only** in its own transaction (commit
//!    at sequence `S`). From then on every statement that sees the catalog
//!    maintains the index on insert, update and delete, but the planner
//!    never reads it.
//! 2. **Barrier**: wait until no live snapshot is older than `S`
//!    ([`Db::oldest_snapshot`]). A transaction that began before step 1
//!    does not know the index and could commit rows without entries; once
//!    the barrier passes, every such transaction has finished.
//! 3. **Backfill** in batches, each its own transaction: scan the next
//!    `batch` rows from the batch's snapshot and put their entries. A row
//!    changed concurrently has its old entry deleted (or a new one written)
//!    by the writer; the backfill's put of the same key is a write-write
//!    conflict under snapshot isolation, so one side retries and no stale
//!    entry survives. Rows inserted after the batch's snapshot get their
//!    entries from their writers.
//! 4. **Publish**: flip the index to public. For a unique index this
//!    transaction is serializable and first scans the whole index for
//!    duplicate keys, so a duplicate written by a concurrent session during
//!    the build either shows up in the scan or conflicts the publish.
//!
//! Any failure (a unique violation, the barrier timing out) drops the
//! half-built index.

use super::catalog::{self, IndexState};
use super::exec::{self, QueryResult};
use super::value::decode_key;
use crate::db::Db;
use crate::error::{Error, Result};
use crate::txn::TxnOptions;
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct OnlineOptions {
    /// Rows per backfill transaction.
    pub batch: usize,
    /// Longest wait for transactions older than the index to finish.
    pub barrier_timeout: Duration,
    /// Retries of one transaction on [`Error::Conflict`].
    pub max_retries: usize,
    /// For tests: called when the build starts waiting for transactions
    /// older than the index, at the start of `barrier_wait`. A test can
    /// then hold such a transaction for a known time, not hope the build
    /// got there before its sleep ran out.
    #[doc(hidden)]
    pub on_barrier: Option<fn()>,
}

impl Default for OnlineOptions {
    fn default() -> Self {
        OnlineOptions {
            batch: 1000,
            barrier_timeout: Duration::from_secs(60),
            max_retries: 1000,
            on_barrier: None,
        }
    }
}

/// What an online build did.
#[derive(Clone, Debug, Default)]
pub struct OnlineReport {
    pub backfilled: u64,
    pub batches: u64,
    /// Backfill or publish transactions retried after a write-write
    /// conflict with a concurrent writer.
    pub conflicts: u64,
    pub barrier_wait: Duration,
}

fn retry<T>(
    opts: &OnlineOptions,
    conflicts: &mut u64,
    mut f: impl FnMut() -> Result<T>,
) -> Result<T> {
    let mut n = 0;
    loop {
        match f() {
            Err(Error::Conflict) if n < opts.max_retries => {
                n += 1;
                *conflicts += 1;
                std::thread::yield_now();
            }
            r => return r,
        }
    }
}

/// Build `name` on `table` online. See the module docs.
pub fn create_index(
    db: &Db,
    name: &str,
    table: &str,
    columns: &[String],
    unique: bool,
    opts: &OnlineOptions,
) -> Result<(QueryResult, OnlineReport)> {
    let mut report = OnlineReport::default();
    let mut conflicts = 0;

    // 1. Write-only.
    retry(opts, &mut conflicts, || {
        let mut txn = db.begin();
        exec::register_index(
            &mut txn,
            name,
            table,
            columns,
            unique,
            IndexState::WriteOnly,
        )?;
        txn.commit()
    })?;
    let s = db.visible_sequence();

    let built = build(db, name, s, unique, opts, &mut report, &mut conflicts);
    report.conflicts = conflicts;
    match built {
        Ok(()) => Ok((
            QueryResult {
                affected: report.backfilled,
                ..Default::default()
            },
            report,
        )),
        Err(e) => {
            // Drop the half-built index; best effort, the error is what
            // the caller needs to see.
            let mut c = 0;
            let _ = retry(opts, &mut c, || {
                let mut txn = db.begin();
                exec::drop_index(&mut txn, name)?;
                txn.commit()
            });
            Err(e)
        }
    }
}

fn build(
    db: &Db,
    name: &str,
    s: u64,
    unique: bool,
    opts: &OnlineOptions,
    report: &mut OnlineReport,
    conflicts: &mut u64,
) -> Result<()> {
    // 2. Barrier.
    let t0 = Instant::now();
    if let Some(f) = opts.on_barrier {
        f();
    }
    while db.oldest_snapshot() < s {
        if t0.elapsed() > opts.barrier_timeout {
            return Err(Error::InvalidArgument(format!(
                "CREATE INDEX {name}: transactions older than the index were \
                 still open after {:?}",
                opts.barrier_timeout
            )));
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    report.barrier_wait = t0.elapsed();

    // 3. Backfill, `batch` rows per transaction, resuming after the last
    // row key of the previous batch.
    let mut cursor: Option<Vec<u8>> = None;
    loop {
        let (n, next) = retry(opts, conflicts, || {
            let mut txn = db.begin();
            let ix = catalog::get_index(&mut txn, name)?;
            let t = catalog::get_table(&mut txn, &ix.table)?;
            let prefix = t.key_prefix();
            let end = catalog::prefix_end(&prefix);
            let start = cursor.clone().unwrap_or_else(|| prefix.clone());
            let end = if end.is_empty() { None } else { Some(&end[..]) };
            let mut rows = Vec::with_capacity(opts.batch);
            for kv in txn.scan(Some(&start), end)? {
                let (k, v) = kv?;
                rows.push((k.clone(), exec::decode_row(&t, &k, &v)?));
                if rows.len() == opts.batch {
                    break;
                }
            }
            for (rk, row) in &rows {
                if exec::unique_violation(&mut txn, &t, &ix, row, Some(rk))? {
                    return Err(Error::InvalidArgument(format!(
                        "unique index {name} violated"
                    )));
                }
                txn.put(&ix.key(&t, row), b"");
            }
            let next = (rows.len() == opts.batch).then(|| {
                let mut k = rows.last().unwrap().0.clone();
                k.push(0);
                k
            });
            txn.commit()?;
            Ok((rows.len() as u64, next))
        })?;
        report.backfilled += n;
        report.batches += 1;
        match next {
            Some(k) => cursor = Some(k),
            None => break,
        }
    }

    // 4. Publish.
    retry(opts, conflicts, || {
        let mut txn = db.begin_with(TxnOptions {
            serializable: unique,
        });
        let mut ix = catalog::get_index(&mut txn, name)?;
        if unique {
            let t = catalog::get_table(&mut txn, &ix.table)?;
            let prefix = ix.key_prefix();
            let end = catalog::prefix_end(&prefix);
            let end = if end.is_empty() { None } else { Some(&end[..]) };
            let mut last: Option<Vec<u8>> = None;
            for kv in txn.scan(Some(&prefix), end)? {
                let (k, _) = kv?;
                let mut pos = prefix.len();
                let mut null = false;
                for &c in &ix.columns {
                    null |= decode_key(&k, &mut pos, t.columns[c].ty)?.is_null();
                }
                let cols = k[..pos].to_vec();
                if !null && last.as_deref() == Some(&cols[..]) {
                    return Err(Error::InvalidArgument(format!(
                        "unique index {name} violated"
                    )));
                }
                last = Some(cols);
            }
        }
        ix.state = IndexState::Public;
        catalog::put_index(&mut txn, &ix)?;
        txn.commit()
    })
}

/// Check that index `name` holds exactly one entry per row of its table
/// (none missing, none stale), reading at `txn`'s snapshot. Returns the
/// entry count.
pub fn verify_index(txn: &mut crate::txn::Txn<'_>, name: &str) -> Result<u64> {
    use std::collections::BTreeSet;
    let ix = catalog::get_index(txn, name)?;
    let t = catalog::get_table(txn, &ix.table)?;
    let bound = |p: &[u8]| {
        let e = catalog::prefix_end(p);
        if e.is_empty() {
            None
        } else {
            Some(e)
        }
    };
    let tp = t.key_prefix();
    let te = bound(&tp);
    let mut want = BTreeSet::new();
    for kv in txn.scan(Some(&tp), te.as_deref())? {
        let (k, v) = kv?;
        want.insert(ix.key(&t, &exec::decode_row(&t, &k, &v)?));
    }
    let ip = ix.key_prefix();
    let ie = bound(&ip);
    let mut have = BTreeSet::new();
    for kv in txn.scan(Some(&ip), ie.as_deref())? {
        have.insert(kv?.0);
    }
    let missing = want.difference(&have).count();
    let stale = have.difference(&want).count();
    if missing + stale > 0 {
        return Err(Error::Corruption(format!(
            "index {name}: {missing} rows without an entry, {stale} stale entries \
             ({} rows, {} entries)",
            want.len(),
            have.len()
        )));
    }
    Ok(have.len() as u64)
}

//! Snapshot-isolation checker for a history of transactions whose every
//! written value names its writer (the writer's `start_ts`), so each read
//! can be traced to the transaction it observed.
//!
//! Given every transaction's start timestamp, final outcome (commit
//! timestamp, or not committed) and the reads and writes it made, it
//! checks the two properties that define snapshot isolation:
//!
//! 1. **Snapshot reads.** A read of key `k` by a transaction that started at
//!    `s` returns the write of the committed transaction with the largest
//!    commit timestamp `<= s` (or nothing, if there is none). This rules out
//!    reading uncommitted or aborted data (G1a, G1b), fractured reads across
//!    keys or shards, and reads from the future or from a stale snapshot.
//! 2. **First committer wins.** No two committed transactions that write the
//!    same key overlap in time (`a.start < b.commit && b.start < a.commit`).
//!    This rules out lost updates.
//!
//! Outcomes must be known: the harness settles every transaction whose
//! commit call returned no answer by asking its primary key after the run.

use std::collections::{BTreeMap, HashMap};

#[derive(Clone, Debug, Default)]
pub struct TxnRecord {
    pub start_ts: u64,
    /// Commit timestamp if the transaction committed.
    pub commit_ts: Option<u64>,
    /// `(key, writer start_ts observed)`; `None` when the key was absent.
    pub reads: Vec<(Vec<u8>, Option<u64>)>,
    pub writes: Vec<Vec<u8>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct SiSummary {
    pub committed: usize,
    pub not_committed: usize,
    pub reads_checked: usize,
    pub write_pairs_checked: usize,
}

/// Check a complete history. Returns a summary, or the first anomaly found.
pub fn check_si(txns: &[TxnRecord]) -> Result<SiSummary, String> {
    let mut by_start: HashMap<u64, &TxnRecord> = HashMap::new();
    for t in txns {
        if by_start.insert(t.start_ts, t).is_some() {
            return Err(format!("two transactions share start_ts {}", t.start_ts));
        }
        if let Some(c) = t.commit_ts {
            if c <= t.start_ts {
                return Err(format!(
                    "transaction {} committed at {c}, not after its start",
                    t.start_ts
                ));
            }
        }
    }
    // Committed versions of each key, ordered by commit timestamp.
    let mut versions: BTreeMap<&[u8], Vec<(u64, u64)>> = BTreeMap::new(); // key -> [(commit, start)]
    for t in txns {
        if let Some(c) = t.commit_ts {
            for k in &t.writes {
                versions
                    .entry(k.as_slice())
                    .or_default()
                    .push((c, t.start_ts));
            }
        }
    }
    let mut summary = SiSummary::default();
    for v in versions.values_mut() {
        v.sort_unstable();
        for w in v.windows(2) {
            let ((prev_commit, prev_start), (_, start)) = (w[0], w[1]);
            summary.write_pairs_checked += 1;
            if prev_commit > start {
                return Err(format!(
                    "lost update: transactions {prev_start} and {start} both committed writes \
                     to one key while overlapping ({prev_start} committed at {prev_commit}, \
                     after {start} started)"
                ));
            }
        }
    }
    for t in txns {
        for (k, seen) in &t.reads {
            summary.reads_checked += 1;
            let expected = versions.get(k.as_slice()).and_then(|v| {
                v.iter()
                    .rev()
                    .find(|(c, _)| *c <= t.start_ts)
                    .map(|(_, s)| *s)
            });
            if *seen == expected {
                continue;
            }
            let what = match seen.and_then(|s| by_start.get(&s)) {
                None if seen.is_some() => "a write by an unknown transaction".to_string(),
                None => "nothing".to_string(),
                Some(w) => match w.commit_ts {
                    None => format!("the write of {}, which never committed", w.start_ts),
                    Some(c) if c > t.start_ts => {
                        format!("the write of {}, committed later at {c}", w.start_ts)
                    }
                    Some(c) => format!(
                        "the write of {} (committed at {c}), a stale version",
                        w.start_ts
                    ),
                },
            };
            return Err(format!(
                "transaction {} read {} of key {:?}, but its snapshot holds {}",
                t.start_ts,
                what,
                String::from_utf8_lossy(k),
                match expected {
                    Some(s) => format!("the write of {s}"),
                    None => "nothing".into(),
                }
            ));
        }
    }
    summary.committed = txns.iter().filter(|t| t.commit_ts.is_some()).count();
    summary.not_committed = txns.len() - summary.committed;
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(
        start: u64,
        commit: Option<u64>,
        reads: &[(&str, Option<u64>)],
        writes: &[&str],
    ) -> TxnRecord {
        TxnRecord {
            start_ts: start,
            commit_ts: commit,
            reads: reads
                .iter()
                .map(|(k, v)| (k.as_bytes().to_vec(), *v))
                .collect(),
            writes: writes.iter().map(|k| k.as_bytes().to_vec()).collect(),
        }
    }

    fn init() -> TxnRecord {
        t(1, Some(2), &[], &["a", "b"])
    }

    #[test]
    fn serial_transfers_pass() {
        let h = vec![
            init(),
            t(3, Some(4), &[("a", Some(1)), ("b", Some(1))], &["a", "b"]),
            t(5, Some(6), &[("a", Some(3)), ("b", Some(3))], &["a", "b"]),
            t(7, None, &[("a", Some(5)), ("b", Some(5))], &[]),
        ];
        let s = check_si(&h).unwrap();
        assert_eq!(s.committed, 3);
        assert_eq!(s.reads_checked, 6);
        assert_eq!(s.write_pairs_checked, 4);
    }

    #[test]
    fn concurrent_disjoint_writers_pass() {
        // 3 and 4 overlap but write different keys: allowed under SI
        // (this is write skew, which SI permits).
        let h = vec![
            init(),
            t(3, Some(6), &[("a", Some(1)), ("b", Some(1))], &["a"]),
            t(4, Some(5), &[("a", Some(1)), ("b", Some(1))], &["b"]),
        ];
        check_si(&h).unwrap();
    }

    #[test]
    fn lost_update_is_caught() {
        let h = vec![
            init(),
            t(3, Some(5), &[("a", Some(1))], &["a"]),
            t(4, Some(6), &[("a", Some(1))], &["a"]),
        ];
        let e = check_si(&h).unwrap_err();
        assert!(e.contains("lost update"), "{e}");
    }

    #[test]
    fn read_of_an_aborted_write_is_caught() {
        let h = vec![
            init(),
            t(3, None, &[], &["a"]),
            t(4, None, &[("a", Some(3))], &[]),
        ];
        let e = check_si(&h).unwrap_err();
        assert!(e.contains("never committed"), "{e}");
    }

    #[test]
    fn fractured_read_is_caught() {
        // 5 starts after 3 committed both keys but sees only one of them.
        let h = vec![
            init(),
            t(3, Some(4), &[], &["a", "b"]),
            t(5, None, &[("a", Some(3)), ("b", Some(1))], &[]),
        ];
        let e = check_si(&h).unwrap_err();
        assert!(e.contains("stale version"), "{e}");
    }

    #[test]
    fn read_from_the_future_is_caught() {
        let h = vec![
            init(),
            t(3, Some(6), &[], &["a"]),
            t(4, None, &[("a", Some(3))], &[]),
        ];
        let e = check_si(&h).unwrap_err();
        assert!(e.contains("committed later"), "{e}");
    }

    #[test]
    fn absent_key_reads_nothing() {
        let h = vec![
            t(3, None, &[("x", None)], &[]),
            t(4, None, &[("x", Some(9))], &[]),
        ];
        let e = check_si(&h).unwrap_err();
        assert!(e.contains("unknown transaction"), "{e}");
    }
}

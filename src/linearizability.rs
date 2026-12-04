//! A linearizability checker for single-register histories (Wing and Gong's
//! search with Lowe's pruning), used by the Raft simulation to check the
//! client-visible behaviour of each key independently.
//!
//! A history is a list of operations, each with an invocation time and
//! either a response time (and result) or no response (crashed / timed out,
//! so it may or may not have taken effect). The checker searches for a
//! sequential order consistent with real-time precedence in which every
//! read returns the value of the most recent write.

#![allow(dead_code)]

use std::collections::{HashMap, HashSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Write(u64),
    Read,
}

#[derive(Clone, Debug)]
pub struct Event {
    pub op: Op,
    pub invoke: u64,
    /// `None` if the client never saw a response.
    pub respond: Option<u64>,
    /// For reads that completed: the value observed (0 = never written).
    pub result: Option<u64>,
}

/// Distinct (linearized-set, value) states the search may visit per key
/// before it gives up and reports the history instead of hanging.
const BUDGET: usize = 2_000_000;

/// Check one register's history. Returns `Ok(())` or a description of the
/// stretch of history that cannot be linearized.
///
/// The history is cut at quiescent points (every operation invoked before
/// the cut has responded before it) and each segment is searched on its
/// own, carrying the set of values the register may hold across each cut.
/// Searching the whole history at once needs memory quadratic in its
/// length (a predecessor list per event and a linearized-set per visited
/// state): a 600 s CI chunk with around 100k events per key ran a 16 GB
/// runner out of memory. Segments stay small because a quiescent point
/// comes whenever no operation on the key is in flight.
pub fn check_register(events: &[Event], initial: u64) -> Result<(), String> {
    // A read that never got a response observed nothing and constrains
    // nothing: it can be dropped from the history outright. Keeping it
    // would double the search space per such read.
    //
    // A write that never got a response may or may not have taken effect.
    // If no responded read ever returned its value, linearizing it can only
    // interpose between some other write and that write's readers, so it
    // never helps: drop it too. Write values are unique in our histories,
    // which is what makes this sound (and keeps the search polynomial in
    // practice instead of 2^(unresponded writes)).
    //
    // An unresponded write that some read did observe took effect before
    // that read did, so before the read's response: it is given the
    // earliest such response as its own. That is implied by the history,
    // and without it the write would stay in flight forever and no cut
    // could follow it.
    let mut first_seen: HashMap<u64, u64> = HashMap::new();
    for e in events {
        if let (Op::Read, Some(v), Some(r)) = (&e.op, e.result, e.respond) {
            let t = first_seen.entry(v).or_insert(r);
            *t = (*t).min(r);
        }
    }
    let mut kept: Vec<Event> = events
        .iter()
        .filter_map(|e| match (&e.op, e.respond) {
            (Op::Read, None) => None,
            (Op::Write(v), None) => first_seen.get(v).map(|&r| Event {
                respond: Some(r.max(e.invoke)),
                ..e.clone()
            }),
            _ => Some(e.clone()),
        })
        .collect();
    kept.sort_by_key(|e| e.invoke);

    let mut states: HashSet<u64> = HashSet::from([initial]);
    let mut start = 0;
    let mut max_respond = 0u64;
    for i in 0..=kept.len() {
        let cut = i == kept.len() || (i > start && max_respond < kept[i].invoke);
        if cut && i > start {
            states = check_segment(&kept[start..i], &states)?;
            start = i;
        }
        if i < kept.len() {
            max_respond = max_respond.max(kept[i].respond.unwrap_or(u64::MAX));
        }
    }
    Ok(())
}

/// Every value the register can hold after linearizing all of `events`,
/// starting from any value in `starts`; an error if there is none.
fn check_segment(events: &[Event], starts: &HashSet<u64>) -> Result<HashSet<u64>, String> {
    let n = events.len();
    // Precompute "a must precede b": a.respond < b.invoke.
    let mut must_precede: Vec<Vec<usize>> = vec![Vec::new(); n]; // predecessors of i
    for a in 0..n {
        if let Some(ra) = events[a].respond {
            for b in 0..n {
                if a != b && ra < events[b].invoke {
                    must_precede[b].push(a);
                }
            }
        }
    }
    let mut ends = HashSet::new();
    let mut seen: HashSet<(Vec<bool>, u64)> = HashSet::new();
    let mut sorted: Vec<u64> = starts.iter().copied().collect();
    sorted.sort_unstable();
    for s in sorted {
        let mut linearized = vec![false; n];
        explore(
            events,
            &must_precede,
            &mut linearized,
            s,
            &mut seen,
            &mut ends,
        );
    }
    if !ends.is_empty() {
        return Ok(ends);
    }
    let why = if seen.len() > BUDGET {
        "search budget exhausted (history below is probably not linearizable)"
    } else {
        "not linearizable"
    };
    let mut start_vals: Vec<u64> = starts.iter().copied().collect();
    start_vals.sort_unstable();
    let mut msg = format!(
        "{why}; {} events, starting from any of {start_vals:?}:\n",
        events.len()
    );
    for (i, e) in events.iter().enumerate() {
        msg.push_str(&format!(
            "  [{i}] {:?} invoke={} respond={:?} result={:?}\n",
            e.op, e.invoke, e.respond, e.result
        ));
    }
    Err(msg)
}

/// Depth-first search over linearizations of `events`, recording the
/// register's value at the end of every complete one in `ends`.
fn explore(
    events: &[Event],
    preds: &[Vec<usize>],
    lin: &mut Vec<bool>,
    value: u64,
    seen: &mut HashSet<(Vec<bool>, u64)>,
    ends: &mut HashSet<u64>,
) {
    let n = events.len();
    if lin.iter().all(|l| *l) {
        ends.insert(value);
        return;
    }
    if seen.len() > BUDGET || !seen.insert((lin.clone(), value)) {
        return;
    }
    for i in 0..n {
        if lin[i] || !preds[i].iter().all(|p| lin[*p]) {
            continue;
        }
        let e = &events[i];
        let next_value = match (&e.op, e.result) {
            (Op::Write(v), _) => Some(*v),
            (Op::Read, Some(r)) => {
                if r == value {
                    Some(value)
                } else {
                    None
                }
            }
            (Op::Read, None) => Some(value),
        };
        if let Some(nv) = next_value {
            lin[i] = true;
            explore(events, preds, lin, nv, seen, ends);
            lin[i] = false;
        }
    }
}

/// Group a multi-key history by key and check each register.
pub fn check_kv(events: &[(u64, Event)]) -> Result<(), String> {
    let mut by_key: HashMap<u64, Vec<Event>> = HashMap::new();
    for (k, e) in events {
        by_key.entry(*k).or_default().push(e.clone());
    }
    for (k, evs) in by_key {
        check_register(&evs, 0).map_err(|e| format!("key {k}: {e}"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Many unresponded writes, one of which a much later read observes.
    /// Linearizable, and must be decided without exploring 2^n subsets.
    #[test]
    fn unresponded_writes_do_not_explode() {
        let mut h = Vec::new();
        for i in 0..40u64 {
            h.push(Event {
                op: Op::Write(100 + i),
                invoke: 10 + i * 3,
                respond: None,
                result: None,
            });
        }
        h.push(rd(107, 1000, 1001));
        h.push(w(1, 1010, 1011));
        h.push(rd(1, 1020, 1021));
        let t = std::time::Instant::now();
        check_register(&h, 0).unwrap();
        assert!(t.elapsed() < std::time::Duration::from_secs(2));
        // A read of a value nobody wrote still fails.
        h.push(rd(9999, 1030, 1031));
        assert!(check_register(&h, 0).is_err());
    }

    fn w(v: u64, i: u64, r: u64) -> Event {
        Event {
            op: Op::Write(v),
            invoke: i,
            respond: Some(r),
            result: None,
        }
    }
    fn rd(v: u64, i: u64, r: u64) -> Event {
        Event {
            op: Op::Read,
            invoke: i,
            respond: Some(r),
            result: Some(v),
        }
    }

    #[test]
    fn sequential_history_is_linearizable() {
        let h = vec![w(1, 0, 1), rd(1, 2, 3), w(2, 4, 5), rd(2, 6, 7)];
        assert!(check_register(&h, 0).is_ok());
    }

    #[test]
    fn stale_read_is_not() {
        let h = vec![w(1, 0, 1), w(2, 2, 3), rd(1, 4, 5)];
        assert!(check_register(&h, 0).is_err());
    }

    #[test]
    fn concurrent_ops_may_reorder() {
        // Write 2 and read overlap in time; the read may see 1 or 2.
        let h = vec![w(1, 0, 1), w(2, 2, 10), rd(1, 3, 4), rd(2, 5, 6)];
        assert!(check_register(&h, 0).is_ok());
        // But the read of 1 after the read of 2 (both after write 2 began) is a violation.
        let h = vec![w(1, 0, 1), w(2, 2, 10), rd(2, 3, 4), rd(1, 5, 6)];
        assert!(check_register(&h, 0).is_err());
    }

    #[test]
    fn unresponded_write_may_or_may_not_apply() {
        let lost = Event {
            op: Op::Write(9),
            invoke: 2,
            respond: None,
            result: None,
        };
        let h = vec![w(1, 0, 1), lost.clone(), rd(9, 3, 4), rd(9, 5, 6)];
        assert!(check_register(&h, 0).is_ok());
        let h = vec![w(1, 0, 1), lost.clone(), rd(1, 3, 4), rd(1, 5, 6)];
        assert!(check_register(&h, 0).is_ok());
        // It cannot flip back after being observed.
        let h = vec![w(1, 0, 1), lost, rd(9, 3, 4), rd(1, 5, 6)];
        assert!(check_register(&h, 0).is_err());
    }

    /// 200k sequential operations on one key: the old whole-history search
    /// needed memory quadratic in this (tens of GB); segments keep it small.
    #[test]
    fn a_long_history_checks_in_linear_time() {
        let mut h = Vec::new();
        for i in 0..100_000u64 {
            h.push(w(i + 1, 10 * i, 10 * i + 2));
            h.push(rd(i + 1, 10 * i + 4, 10 * i + 6));
        }
        let t = std::time::Instant::now();
        check_register(&h, 0).unwrap();
        assert!(
            t.elapsed() < std::time::Duration::from_secs(5),
            "{:?}",
            t.elapsed()
        );
        // The last read sees an older value: caught.
        h.push(rd(5, 10_000_000, 10_000_001));
        assert!(check_register(&h, 0).is_err());
    }

    /// Two concurrent writes complete before a quiescent point: either may
    /// be last, so a later read of either passes, and of neither fails.
    #[test]
    fn a_cut_carries_every_possible_value() {
        let base = vec![w(1, 0, 10), w(2, 5, 12)];
        for (seen, ok) in [(1, true), (2, true), (0, false)] {
            let mut h = base.clone();
            h.push(rd(seen, 20, 21));
            assert_eq!(check_register(&h, 0).is_ok(), ok, "read {seen}");
        }
    }

    /// A stale read separated from the write it misses by a quiescent point.
    #[test]
    fn a_stale_read_across_a_cut_is_caught() {
        let h = vec![w(1, 0, 1), rd(1, 2, 3), w(2, 4, 5), rd(1, 6, 7)];
        assert!(check_register(&h, 0).is_err());
    }

    /// An unresponded write that a later read observed must have applied
    /// before that read responded; cuts after it still work, and a read
    /// that goes back to the older value afterwards is caught.
    #[test]
    fn an_observed_unresponded_write_does_not_block_later_cuts() {
        let lost = Event {
            op: Op::Write(7),
            invoke: 0,
            respond: None,
            result: None,
        };
        let mut h = vec![w(1, 1, 2), lost, rd(7, 3, 4)];
        for i in 0..1000u64 {
            h.push(rd(7, 10 + 4 * i, 12 + 4 * i));
        }
        check_register(&h, 0).unwrap();
        h.push(rd(1, 10_000, 10_001));
        assert!(check_register(&h, 0).is_err());
    }
}

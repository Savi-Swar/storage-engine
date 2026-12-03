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

/// Check one register's history. Returns `Ok(())` or the index of an event
/// that cannot be placed.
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
    let observed: HashSet<u64> = events
        .iter()
        .filter_map(|e| match (&e.op, e.result) {
            (Op::Read, Some(v)) if e.respond.is_some() => Some(v),
            _ => None,
        })
        .collect();
    let kept: Vec<Event> = events
        .iter()
        .filter(|e| match (&e.op, e.respond) {
            (Op::Read, None) => false,
            (Op::Write(v), None) => observed.contains(v),
            _ => true,
        })
        .cloned()
        .collect();
    let events = &kept[..];
    // Candidate set: every event not yet linearized whose invocation is
    // before the response of every other pending event, i.e. minimal in the
    // real-time partial order among the remaining events.
    let n = events.len();
    if n == 0 {
        return Ok(());
    }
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
    // DFS with memoization on (set of linearized events, current value).
    let mut linearized = vec![false; n];
    let mut seen: HashSet<(Vec<bool>, u64)> = HashSet::new();
    let mut stack: Vec<usize> = Vec::new();
    if dfs(
        events,
        &must_precede,
        &mut linearized,
        initial,
        &mut seen,
        &mut stack,
    ) {
        Ok(())
    } else {
        let why = if seen.len() > BUDGET {
            "search budget exhausted (history below is probably not linearizable)"
        } else {
            "not linearizable"
        };
        let mut msg = format!("{why}; {} events:\n", events.len());
        for (i, e) in events.iter().enumerate() {
            msg.push_str(&format!(
                "  [{i}] {:?} invoke={} respond={:?} result={:?}\n",
                e.op, e.invoke, e.respond, e.result
            ));
        }
        Err(msg)
    }
}

fn dfs(
    events: &[Event],
    preds: &[Vec<usize>],
    lin: &mut Vec<bool>,
    value: u64,
    seen: &mut HashSet<(Vec<bool>, u64)>,
    stack: &mut Vec<usize>,
) -> bool {
    let n = events.len();
    // Events with no response may be dropped entirely (never took effect);
    // so "all responded events linearized" is success.
    if (0..n).all(|i| lin[i] || events[i].respond.is_none()) {
        return true;
    }
    if !seen.insert((lin.clone(), value)) {
        return false;
    }
    if seen.len() > BUDGET {
        return false;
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
            (Op::Read, None) => Some(value), // a read with no response has no effect
        };
        if let Some(nv) = next_value {
            lin[i] = true;
            stack.push(i);
            if dfs(events, preds, lin, nv, seen, stack) {
                return true;
            }
            stack.pop();
            lin[i] = false;
        }
    }
    false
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
}

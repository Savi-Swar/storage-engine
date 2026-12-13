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

/// Distinct (linearized-set, value) states the search may visit per
/// segment before it gives up with an `Unknown` verdict instead of hanging.
const BUDGET: usize = 2_000_000;

/// Why a history did not check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CheckError {
    /// The search finished and no linearization exists: a real violation.
    NotLinearizable(String),
    /// The search ran out of budget before deciding. Nothing is known; this
    /// must never be reported as a violation (a false anomaly in a long
    /// campaign costs a day of chasing nothing).
    Unknown(String),
}

impl CheckError {
    pub fn is_violation(&self) -> bool {
        matches!(self, CheckError::NotLinearizable(_))
    }
}

impl std::fmt::Display for CheckError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CheckError::NotLinearizable(m) => write!(f, "not linearizable; {m}"),
            CheckError::Unknown(m) => write!(f, "unknown (search budget exhausted); {m}"),
        }
    }
}

/// Check one register's history. Returns `Ok(())` or a description of the
/// stretch of history that cannot be linearized.
///
/// The history is cut at quiescent points (every operation invoked before
/// the cut has responded before it) and each segment is searched on its
/// own, carrying the set of values the register may hold across each cut.
/// Cutting keeps the carried state small, and a segment's search costs
/// what its concurrency is (see `check_segment`). A segment is not always
/// short: one operation that stays in flight for seconds while others
/// read the same key holds a segment open over thousands of events.
pub fn check_register(events: &[Event], initial: u64) -> Result<(), CheckError> {
    check_register_in_segments(events, initial, BUDGET).map(|_| ())
}

/// `check_register` with a search budget, returning how many segments the
/// history was cut into.
fn check_register_in_segments(
    events: &[Event],
    initial: u64,
    budget: usize,
) -> Result<usize, CheckError> {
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
    // UNIQUENESS IS LOAD-BEARING: src/bin/jepsen.rs draws every write value
    // from one `next_value.fetch_add` counter, and the Raft simulation also
    // writes distinct values. A history that reuses a value would make both
    // this filter and the forced linearization below unsound.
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
    let mut segments = 0;
    let mut start = 0;
    let mut max_respond = 0u64;
    for i in 0..=kept.len() {
        let cut = i == kept.len() || (i > start && max_respond < kept[i].invoke);
        if cut && i > start {
            states = check_segment(&kept[start..i], &states, budget)?;
            segments += 1;
            start = i;
        }
        if i < kept.len() {
            max_respond = max_respond.max(kept[i].respond.unwrap_or(u64::MAX));
        }
    }
    Ok(segments)
}

/// Every value the register can hold after linearizing all of `events`,
/// starting from any value in `starts`; an error if there is none.
///
/// `events` are sorted by invocation and every one has a response no
/// earlier than its invocation (the caller dropped or closed the rest).
/// An operation may be linearized next when no operation still waiting
/// responded before it was invoked. With the events in invocation order
/// such a blocker always sits earlier in the slice, so one pass from the
/// first waiting event finds every candidate and stops at the first event
/// invoked after the earliest waiting response.
///
/// A state is what has been linearized and the register's value. The
/// linearized set is kept as `hi` (every event from `hi` on is waiting)
/// and the "holes": the events below `hi` that still wait. Holes are the
/// operations in flight across the frontier, so a state costs what the
/// concurrency is, not what the segment's length is. The search this
/// replaced kept a flag per event in every state and a predecessor list
/// per event: cubic time and quadratic memory in the segment's length,
/// which a segment of a few thousand events (one slow write overlapping a
/// steady stream of reads of the same key) turned into hours.
fn check_segment(
    events: &[Event],
    starts: &HashSet<u64>,
    budget: usize,
) -> Result<HashSet<u64>, CheckError> {
    let n = events.len();
    debug_assert!(events.windows(2).all(|w| w[0].invoke <= w[1].invoke));
    debug_assert!(events
        .iter()
        .all(|e| e.respond.is_none_or(|r| r >= e.invoke)));
    let respond = |i: usize| events[i].respond.unwrap_or(u64::MAX);
    // The register after `e` takes effect on `value`, or None if a read
    // saw something else.
    let step = |e: &Event, value: u64| match (&e.op, e.result) {
        (Op::Write(v), _) => Some(*v),
        (Op::Read, Some(r)) => (r == value).then_some(value),
        (Op::Read, None) => Some(value),
    };
    type State = (Vec<u32>, u32, u64);
    let mut ends = HashSet::new();
    let mut seen: HashSet<State> = HashSet::new();
    let mut sorted: Vec<u64> = starts.iter().copied().collect();
    sorted.sort_unstable();
    let mut stack: Vec<State> = sorted.iter().rev().map(|s| (Vec::new(), 0, *s)).collect();
    // How far any branch got, for the message when none finishes.
    let mut furthest = 0usize;
    while let Some((holes, hi, value)) = stack.pop() {
        let at = hi as usize;
        if holes.is_empty() && at == n {
            ends.insert(value);
            continue;
        }
        if seen.len() > budget {
            break;
        }
        if !seen.insert((holes.clone(), hi, value)) {
            continue;
        }
        furthest = furthest.max(holes.first().map_or(at, |h| *h as usize));
        // The earliest response among the waiting events passed so far.
        let mut earliest = u64::MAX;
        for (pos, h) in holes.iter().enumerate() {
            let e = &events[*h as usize];
            if e.invoke <= earliest {
                if let Some(v) = step(e, value) {
                    let mut rest = holes.clone();
                    rest.remove(pos);
                    stack.push((rest, hi, v));
                }
            }
            earliest = earliest.min(respond(*h as usize));
        }
        let mut i = at;
        while i < n && events[i].invoke <= earliest {
            if let Some(v) = step(&events[i], value) {
                let mut more = holes.clone();
                more.extend(hi..i as u32);
                stack.push((more, i as u32 + 1, v));
            }
            earliest = earliest.min(respond(i));
            i += 1;
        }
    }
    // An exhausted search may have missed some end values (a later segment
    // could then fail for want of one) or some linearization of this one:
    // either way nothing is known, which is `Unknown`, never a violation.
    let exhausted = seen.len() > budget;
    if !ends.is_empty() && !exhausted {
        return Ok(ends);
    }
    let msg = describe(events, &sorted, seen.len(), furthest);
    Err(if exhausted {
        CheckError::Unknown(msg)
    } else {
        CheckError::NotLinearizable(msg)
    })
}

/// A segment with more events than this is described by the stretch
/// around the point the search could not get past, not in full.
const DESCRIBE_ALL: usize = 400;

/// The message for a segment that did not check: all of a short one, or
/// the events around `furthest` (the earliest event still waiting in the
/// branch that linearized the longest prefix) of a long one.
fn describe(events: &[Event], starts: &[u64], states: usize, furthest: usize) -> String {
    let n = events.len();
    let mut msg =
        format!("{n} events, {states} states searched, starting from any of {starts:?}:\n");
    let (from, to) = if n <= DESCRIBE_ALL {
        (0, n)
    } else {
        msg.push_str(&format!(
            "  no order found past event {furthest}; the events around it:\n"
        ));
        (furthest.saturating_sub(40), (furthest + 40).min(n))
    };
    for (i, e) in events.iter().enumerate().take(to).skip(from) {
        msg.push_str(&format!(
            "  [{i}] {:?} invoke={} respond={:?} result={:?}\n",
            e.op, e.invoke, e.respond, e.result
        ));
    }
    msg
}

/// The search `check_segment` replaced, kept as its reference: a flag per
/// event in every state and a predecessor list per event.
#[cfg(test)]
fn check_segment_cubic(
    events: &[Event],
    starts: &HashSet<u64>,
    budget: usize,
) -> Result<HashSet<u64>, CheckError> {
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
        explore_cubic(
            events,
            &must_precede,
            &mut linearized,
            s,
            &mut seen,
            &mut ends,
            budget,
        );
    }
    // An exhausted search may have missed some end values (a later segment
    // could then fail for want of one) or some linearization of this one:
    // either way nothing is known, which is `Unknown`, never a violation.
    let exhausted = seen.len() > budget;
    if !ends.is_empty() && !exhausted {
        return Ok(ends);
    }
    let mut start_vals: Vec<u64> = starts.iter().copied().collect();
    start_vals.sort_unstable();
    let mut msg = format!(
        "{} events, {} states searched, starting from any of {start_vals:?}:\n",
        events.len(),
        seen.len()
    );
    for (i, e) in events.iter().enumerate() {
        msg.push_str(&format!(
            "  [{i}] {:?} invoke={} respond={:?} result={:?}\n",
            e.op, e.invoke, e.respond, e.result
        ));
    }
    Err(if exhausted {
        CheckError::Unknown(msg)
    } else {
        CheckError::NotLinearizable(msg)
    })
}

/// Depth-first search over linearizations of `events`, recording the
/// register's value at the end of every complete one in `ends`.
#[cfg(test)]
fn explore_cubic(
    events: &[Event],
    preds: &[Vec<usize>],
    lin: &mut Vec<bool>,
    value: u64,
    seen: &mut HashSet<(Vec<bool>, u64)>,
    ends: &mut HashSet<u64>,
    budget: usize,
) {
    let n = events.len();
    if lin.iter().all(|l| *l) {
        ends.insert(value);
        return;
    }
    if seen.len() > budget || !seen.insert((lin.clone(), value)) {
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
            explore_cubic(events, preds, lin, nv, seen, ends, budget);
            lin[i] = false;
        }
    }
}

/// Group a multi-key history by key and check each register. A violation
/// on any key wins over an `Unknown` on another: one undecided key must not
/// hide a decided violation, and must not be reported as one either.
pub fn check_kv(events: &[(u64, Event)]) -> Result<(), CheckError> {
    check_kv_with_budget(events, BUDGET)
}

fn check_kv_with_budget(events: &[(u64, Event)], budget: usize) -> Result<(), CheckError> {
    let mut by_key: HashMap<u64, Vec<Event>> = HashMap::new();
    for (k, e) in events {
        by_key.entry(*k).or_default().push(e.clone());
    }
    let mut keys: Vec<u64> = by_key.keys().copied().collect();
    keys.sort_unstable();
    let mut unknown = None;
    for k in keys {
        match check_register_in_segments(&by_key[&k], 0, budget) {
            Ok(_) => {}
            Err(CheckError::NotLinearizable(m)) => {
                return Err(CheckError::NotLinearizable(format!("key {k}: {m}")))
            }
            Err(CheckError::Unknown(m)) => {
                unknown.get_or_insert(CheckError::Unknown(format!("key {k}: {m}")));
            }
        }
    }
    unknown.map_or(Ok(()), Err)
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

    // ---- Negative controls: known non-linearizable histories must fail,
    // and the ones meant to exercise cuts must actually be cut.

    fn lost(v: u64, i: u64) -> Event {
        Event {
            op: Op::Write(v),
            invoke: i,
            respond: None,
            result: None,
        }
    }

    fn segments_of(h: &[Event]) -> usize {
        // Count cuts the same way the checker does, on a history that passes
        // once its last (offending) event is removed.
        check_register_in_segments(&h[..h.len() - 1], 0, BUDGET).unwrap()
    }

    /// A read returns a value that a later, completed write replaced, with
    /// quiescent points between every operation.
    #[test]
    fn negative_stale_read_across_a_cut() {
        let h = vec![
            w(1, 0, 1),
            rd(1, 2, 3),
            w(2, 4, 5),
            rd(2, 6, 7),
            rd(1, 8, 9),
        ];
        assert!(segments_of(&h) >= 4, "{}", segments_of(&h));
        let e = check_register(&h, 0).unwrap_err();
        assert!(e.is_violation(), "{e}");
    }

    /// An acknowledged write is never seen: every later read, many cuts
    /// later, still returns the value it overwrote.
    #[test]
    fn negative_lost_write() {
        let mut h = vec![w(1, 0, 1), rd(1, 2, 3), w(2, 4, 5)];
        for i in 0..50u64 {
            h.push(rd(1, 10 + 3 * i, 11 + 3 * i));
        }
        assert!(check_register(&h, 0).is_err());
        // The same with the lost write concurrent with other writes: once
        // all of them completed, the register must hold one of their values.
        let h = vec![w(1, 0, 10), w(2, 1, 11), w(3, 2, 12), rd(0, 20, 21)];
        assert!(check_register(&h, 0).is_err());
        // And an unacknowledged write that a read saw cannot be undone.
        let h = vec![w(1, 0, 1), lost(2, 2), rd(2, 5, 6), rd(1, 8, 9)];
        assert!(check_register(&h, 0).is_err());
    }

    /// A read returns a value no write produced, or one whose only write
    /// was invoked after the read had already responded.
    #[test]
    fn negative_read_of_a_never_written_value() {
        let h = vec![w(1, 0, 1), rd(1, 2, 3), rd(42, 4, 5)];
        assert!(check_register(&h, 0).is_err());
        let h = vec![w(1, 0, 1), rd(7, 2, 3), w(7, 4, 5)];
        assert!(check_register(&h, 0).is_err());
        // Even if that write never got a response.
        let h = vec![w(1, 0, 1), rd(7, 2, 3), lost(7, 4)];
        assert!(check_register(&h, 0).is_err());
    }

    /// Neither side of the quiescent point is a violation on its own: the
    /// first segment pins the value to 2 (a read of 2 that overlaps the
    /// second write and follows the first), the second reads 1. Only carrying the exact set of
    /// possible values ({2}, not {1, 2}) across the cut catches it.
    #[test]
    fn negative_violation_straddling_a_quiescent_point() {
        let a = vec![w(1, 0, 10), w(2, 5, 12), rd(2, 11, 14)];
        let b = vec![rd(1, 20, 21)];
        assert_eq!(check_register_in_segments(&a, 0, BUDGET), Ok(1));
        let b_alone = check_segment(&b, &HashSet::from([1, 2]), BUDGET).is_ok();
        assert!(b_alone, "the second half passes from {{1, 2}}");
        let h: Vec<Event> = a.into_iter().chain(b).collect();
        assert!(check_register(&h, 0).is_err());
        // Mirror image: the earlier read pins 1, the later reads 2.
        let h = vec![w(1, 5, 12), w(2, 0, 10), rd(1, 11, 14), rd(2, 20, 21)];
        assert!(check_register(&h, 0).is_err());
    }

    // ---- Property test: the segmented checker agrees with the old
    // whole-history search on random small histories.

    /// The checker as it was before segmentation (commit 7adb068), kept as a
    /// reference: one Wing-Gong search over the whole history.
    fn reference_whole_history(events: &[Event], initial: u64, filter: bool) -> bool {
        let observed: HashSet<u64> = events
            .iter()
            .filter_map(|e| match (&e.op, e.result) {
                (Op::Read, Some(v)) if e.respond.is_some() => Some(v),
                _ => None,
            })
            .collect();
        let kept: Vec<Event> = events
            .iter()
            .filter(|e| {
                !filter
                    || match (&e.op, e.respond) {
                        (Op::Read, None) => false,
                        (Op::Write(v), None) => observed.contains(v),
                        _ => true,
                    }
            })
            .cloned()
            .collect();
        let n = kept.len();
        let mut preds: Vec<Vec<usize>> = vec![Vec::new(); n];
        for a in 0..n {
            if let Some(ra) = kept[a].respond {
                for b in 0..n {
                    if a != b && ra < kept[b].invoke {
                        preds[b].push(a);
                    }
                }
            }
        }
        fn dfs(
            ev: &[Event],
            preds: &[Vec<usize>],
            lin: &mut Vec<bool>,
            value: u64,
            seen: &mut HashSet<(Vec<bool>, u64)>,
        ) -> bool {
            // Unresponded events may be left out: they never took effect.
            if (0..ev.len()).all(|i| lin[i] || ev[i].respond.is_none()) {
                return true;
            }
            if !seen.insert((lin.clone(), value)) {
                return false;
            }
            for i in 0..ev.len() {
                if lin[i] || !preds[i].iter().all(|p| lin[*p]) {
                    continue;
                }
                let nv = match (&ev[i].op, ev[i].result) {
                    (Op::Write(v), _) => Some(*v),
                    (Op::Read, Some(r)) => (r == value).then_some(value),
                    (Op::Read, None) => Some(value),
                };
                if let Some(nv) = nv {
                    lin[i] = true;
                    if dfs(ev, preds, lin, nv, seen) {
                        return true;
                    }
                    lin[i] = false;
                }
            }
            false
        }
        dfs(
            &kept,
            &preds,
            &mut vec![false; n],
            initial,
            &mut HashSet::new(),
        )
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            // splitmix64
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// A random history of 1..=12 operations over unique write values.
    /// Half are produced by a real sequential execution (each operation
    /// takes effect at a random point inside its interval, so they are
    /// linearizable), then perturbed with some probability: a read's result
    /// replaced, or an operation's response dropped. Time is coarse so
    /// operations overlap often and quiescent points still occur.
    fn random_history(r: &mut Rng) -> Vec<Event> {
        let n = 1 + r.below(12) as usize;
        let mut ops: Vec<(Event, u64)> = Vec::new(); // (event, effect time)
        let mut next_val = 1;
        for _ in 0..n {
            let invoke = r.below(40);
            let respond = invoke + r.below(10);
            let at = invoke + r.below(respond - invoke + 1);
            let op = if r.below(2) == 0 {
                next_val += 1;
                Op::Write(next_val - 1)
            } else {
                Op::Read
            };
            ops.push((
                Event {
                    op,
                    invoke,
                    respond: Some(respond),
                    result: None,
                },
                at,
            ));
        }
        // Execute in effect order (ties by index) to fill in read results.
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&i| (ops[i].1, i));
        let mut value = 0;
        for i in order {
            match ops[i].0.op {
                Op::Write(v) => value = v,
                Op::Read => ops[i].0.result = Some(value),
            }
        }
        let mut h: Vec<Event> = ops.into_iter().map(|(e, _)| e).collect();
        if r.below(2) == 0 {
            for e in h.iter_mut() {
                match r.below(6) {
                    0 | 1 if e.op == Op::Read => e.result = Some(r.below(next_val + 1)),
                    2 => {
                        e.respond = None;
                        if e.op == Op::Read {
                            e.result = None;
                        }
                    }
                    _ => {}
                }
            }
        }
        h
    }

    #[test]
    fn agrees_with_the_whole_history_search_on_random_histories() {
        let mut r = Rng(0x5EED_0001);
        let (mut pass, mut fail, mut cut) = (0, 0, 0);
        for case in 0..10_000 {
            let h = random_history(&mut r);
            let new = check_register_in_segments(&h, 0, BUDGET);
            let old = reference_whole_history(&h, 0, true);
            let raw = reference_whole_history(&h, 0, false);
            assert_eq!(
                new.is_ok(),
                old,
                "case {case}: segmented {new:?}, whole-history {old}\n{h:#?}"
            );
            assert_eq!(
                old, raw,
                "case {case}: the pre-filter changed the verdict\n{h:#?}"
            );
            match new {
                Ok(s) => {
                    pass += 1;
                    cut += (s > 1) as u32;
                }
                Err(e) => {
                    assert!(e.is_violation(), "case {case}: {e}");
                    fail += 1
                }
            }
        }
        eprintln!("{pass} linearizable ({cut} cut at least once), {fail} not");
        // Not vacuous: both verdicts and multi-segment histories are common.
        assert!(
            pass > 2_000 && fail > 2_000 && cut > 1_000,
            "{pass} {fail} {cut}"
        );
    }

    /// A random segment as `check_segment` gets one: every event has a
    /// response, sorted by invocation. `n` events over `span` ticks.
    fn random_segment(r: &mut Rng, max_n: u64, span: u64) -> Vec<Event> {
        let n = 1 + r.below(max_n);
        let mut next_val = 1;
        let mut h: Vec<Event> = (0..n)
            .map(|_| {
                let invoke = r.below(span);
                // Now and then one long operation, the shape that made
                // the old search slow.
                let len = if r.below(8) == 0 {
                    r.below(span)
                } else {
                    r.below(6)
                };
                let write = r.below(3) == 0;
                if write {
                    next_val += 1;
                }
                Event {
                    op: if write {
                        Op::Write(next_val - 1)
                    } else {
                        Op::Read
                    },
                    invoke,
                    respond: Some(invoke + len),
                    result: None,
                }
            })
            .collect();
        h.sort_by_key(|e| e.invoke);
        // Read results: mostly what a real execution in invocation order
        // would give, sometimes any value (so many segments do not check).
        let mut value = 0;
        for e in h.iter_mut() {
            match e.op {
                Op::Write(v) => value = v,
                Op::Read => {
                    e.result = Some(if r.below(5) == 0 {
                        r.below(next_val + 1)
                    } else {
                        value
                    })
                }
            }
        }
        h
    }

    /// The frontier search and the search it replaced give the same
    /// answer on random segments: the same set of end values, or the same
    /// kind of error. Start sets of one, two and three values.
    #[test]
    fn the_frontier_search_agrees_with_the_search_it_replaced() {
        let mut r = Rng(0x5EED_0002);
        let (mut ok, mut bad, mut many) = (0, 0, 0);
        for case in 0..30_000 {
            let (max_n, span) = if case % 3 == 0 { (24, 60) } else { (10, 25) };
            let h = random_segment(&mut r, max_n, span);
            let starts: HashSet<u64> = (0..1 + r.below(3)).map(|_| r.below(4)).collect();
            let new = check_segment(&h, &starts, BUDGET);
            let old = check_segment_cubic(&h, &starts, BUDGET);
            match (&new, &old) {
                (Ok(a), Ok(b)) => {
                    assert_eq!(a, b, "case {case}: end values differ\n{h:#?}");
                    ok += 1;
                    many += (a.len() > 1) as u32;
                }
                (Err(a), Err(b)) => {
                    assert!(
                        a.is_violation() && b.is_violation(),
                        "case {case}: {a} / {b}"
                    );
                    bad += 1;
                }
                _ => panic!("case {case}: new {new:?}, old {old:?}\n{h:#?}"),
            }
        }
        eprintln!("{ok} segments check ({many} with several end values), {bad} do not");
        assert!(ok > 3_000 && bad > 3_000 && many > 300, "{ok} {bad} {many}");
    }

    /// One write in flight for the whole history while 60,000 other
    /// operations run one after another on the same key: a single segment.
    /// The search this replaced needed time cubic in its length.
    #[test]
    fn one_slow_write_over_a_long_run_of_reads_checks_quickly() {
        let slow = |seen_at: u64| {
            let mut h = vec![w(1_000_000, 5, 10 * 60_000 + 5)];
            let mut value = 0;
            for i in 0..60_000u64 {
                let t = 10 * i + 10;
                if i % 10 == 0 {
                    value = i + 1;
                    h.push(w(value, t, t + 4));
                } else {
                    // The slow write took effect just before read
                    // `seen_at`: that read and the ones after it see its
                    // value, until the next write.
                    let seen = i >= seen_at && i < seen_at / 10 * 10 + 10;
                    let v = if seen { 1_000_000 } else { value };
                    h.push(rd(v, t, t + 4));
                }
            }
            h
        };
        let t = std::time::Instant::now();
        // Never seen: it may take effect anywhere a write follows it.
        assert_eq!(
            check_register_in_segments(&slow(u64::MAX), 0, BUDGET),
            Ok(1)
        );
        // Seen by the reads that follow the point it took effect.
        assert_eq!(check_register_in_segments(&slow(30_005), 0, BUDGET), Ok(1));
        // Seen by one read, not by the next, and seen again by the one
        // after: no order explains that. (Event i is at index i + 1.)
        let mut h = slow(30_005);
        assert_eq!(h[30_007 + 1].result, Some(1_000_000));
        h[30_007 + 1].result = Some(30_001);
        let e = check_register_in_segments(&h, 0, BUDGET).unwrap_err();
        assert!(e.is_violation(), "{e}");
        // A long segment is described by the stretch that failed.
        let msg = e.to_string();
        assert!(msg.contains("no order found past event"), "{msg}");
        assert!(msg.lines().count() < 100, "{} lines", msg.lines().count());
        assert!(
            t.elapsed() < std::time::Duration::from_secs(20),
            "{:?}",
            t.elapsed()
        );
    }

    // ---- An exhausted search is Unknown, never a violation.

    /// `n` writes that all overlap, then a read of the first one: the
    /// search has about 2^n states to visit.
    fn wide(n: u64, seen: u64) -> Vec<Event> {
        let mut h: Vec<Event> = (1..=n).map(|v| w(v, v, 1000)).collect();
        h.push(rd(seen, 500, 1001));
        h
    }

    #[test]
    fn an_exhausted_budget_is_unknown_not_a_violation() {
        // Linearizable (write 1 last, then the read), decided with a budget.
        assert_eq!(check_register_in_segments(&wide(12, 1), 0, BUDGET), Ok(1));
        // The same history with a tiny budget: Unknown, not a violation.
        let e = check_register_in_segments(&wide(12, 1), 0, 50).unwrap_err();
        assert!(matches!(e, CheckError::Unknown(_)), "{e}");
        assert!(!e.is_violation());
        assert!(
            e.to_string()
                .starts_with("unknown (search budget exhausted)"),
            "{e}"
        );
        // Not linearizable (nobody wrote 99), but with a tiny budget the
        // search cannot prove it either: still Unknown.
        let e = check_register_in_segments(&wide(12, 99), 0, 50).unwrap_err();
        assert!(matches!(e, CheckError::Unknown(_)), "{e}");
        // With the full budget it is a decided violation.
        let e = check_register(&wide(12, 99), 0).unwrap_err();
        assert!(e.is_violation(), "{e}");
    }

    /// An undecided key neither hides a violation on another key nor is
    /// reported as one.
    #[test]
    fn check_kv_prefers_a_violation_and_never_upgrades_unknown() {
        let hard: Vec<(u64, Event)> = wide(12, 1).into_iter().map(|e| (1, e)).collect();
        let bad: Vec<(u64, Event)> = vec![(2, w(1, 0, 1)), (2, rd(5, 2, 3))];
        let good: Vec<(u64, Event)> = vec![(3, w(1, 0, 1)), (3, rd(1, 2, 3))];
        let e = check_kv_with_budget(&[hard.clone(), good.clone()].concat(), 50).unwrap_err();
        assert!(
            matches!(e, CheckError::Unknown(ref m) if m.starts_with("key 1:")),
            "{e}"
        );
        let e = check_kv_with_budget(&[hard.clone(), bad.clone()].concat(), 50).unwrap_err();
        assert!(
            matches!(e, CheckError::NotLinearizable(ref m) if m.starts_with("key 2:")),
            "{e}"
        );
        let e = check_kv_with_budget(&[bad, hard].concat(), 50).unwrap_err();
        assert!(e.is_violation(), "{e}");
        assert_eq!(check_kv(&good), Ok(()));
    }
}

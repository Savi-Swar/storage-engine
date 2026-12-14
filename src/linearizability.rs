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

use std::collections::{BTreeMap, HashMap, HashSet};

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
pub const BUDGET: usize = 2_000_000;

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

/// A segment that did not check: why, the values the register could hold
/// when the segment began, and the segment's events in invocation order.
#[derive(Clone, Debug)]
pub struct FailedSegment {
    pub error: CheckError,
    pub starts: Vec<u64>,
    pub events: Vec<Event>,
    /// How many events of the history come after this segment. The walk
    /// stops here, so no search has looked at them.
    pub after: usize,
}

/// `check_register` with a search budget, returning how many segments the
/// history was cut into.
pub(crate) fn check_register_in_segments(
    events: &[Event],
    initial: u64,
    budget: usize,
) -> Result<usize, CheckError> {
    walk(events, initial, budget).map_err(|f| f.error)
}

/// Cut one register's history into segments and search each.
fn walk(events: &[Event], initial: u64, budget: usize) -> Result<usize, FailedSegment> {
    walk_with(events, initial, &mut |seg, states| {
        check_segment(seg, states, budget)
    })
}

/// How the two searches compare on one register's history, segment by
/// segment. The reference needs time cubic in a segment's length, so it
/// runs only on segments of at most `max_events` events; the rest are
/// counted, not compared.
#[derive(Clone, Debug, Default)]
pub struct Comparison {
    /// Segments the checker searched (the last one failed if `failed`).
    pub segments: usize,
    /// Of those, the ones the reference searched too.
    pub compared: usize,
    /// Events in the compared segments.
    pub compared_events: usize,
    /// Segments too long for the reference, the events in them, and the
    /// longest segment.
    pub skipped: usize,
    pub skipped_events: usize,
    pub longest: usize,
    /// Compared segments on which the two differ: in the set of values
    /// the register can end with, or in whether the segment checks.
    pub disagreements: Vec<String>,
    /// The checker's first failing segment, if any.
    pub failed: Option<FailedSegment>,
}

/// Whether two searches of one segment agree: on the values the register
/// can end with, or on refusing it (a violation and an exhausted budget
/// are different answers).
fn same_answer(a: &Result<HashSet<u64>, CheckError>, b: &Result<HashSet<u64>, CheckError>) -> bool {
    match (a, b) {
        (Ok(a), Ok(b)) => a == b,
        (Err(a), Err(b)) => a.is_violation() == b.is_violation(),
        _ => false,
    }
}

#[cfg(test)]
thread_local! {
    /// How often this thread ran the reference search. The two searches
    /// give the same answers, so only a count can show a test which one
    /// `compare_searches` holds the checker against.
    static CUBIC_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// See [`Comparison`].
pub fn compare_searches(events: &[Event], initial: u64, max_events: usize) -> Comparison {
    compare_with(
        events,
        initial,
        max_events,
        &mut |seg, states| check_segment(seg, states, BUDGET),
        &mut |seg, states| check_segment_cubic(seg, states, BUDGET),
    )
}

/// [`compare_searches`] for any two searches: `new` decides the walk, and
/// `old` is held against it on every segment of at most `max_events`.
fn compare_with(
    events: &[Event],
    initial: u64,
    max_events: usize,
    new: &mut SegmentSearch<'_>,
    old: &mut SegmentSearch<'_>,
) -> Comparison {
    let mut c = Comparison::default();
    let r = walk_with(events, initial, &mut |seg, states| {
        let new = new(seg, states);
        c.segments += 1;
        c.longest = c.longest.max(seg.len());
        if seg.len() > max_events {
            c.skipped += 1;
            c.skipped_events += seg.len();
            return new;
        }
        c.compared += 1;
        c.compared_events += seg.len();
        let old = old(seg, states);
        if !same_answer(&new, &old) {
            c.disagreements.push(format!(
                "segment {} ({} events from {}): checker {}, reference {}",
                c.segments,
                seg.len(),
                seg[0].invoke,
                new.as_ref()
                    .map_or_else(|e| e.to_string(), |v| format!("{v:?}")),
                old.as_ref()
                    .map_or_else(|e| e.to_string(), |v| format!("{v:?}")),
            ));
        }
        new
    });
    c.failed = r.err();
    c
}

/// One segment and the values it may start from, to the values it may
/// end with.
pub(crate) type SegmentSearch<'a> =
    dyn FnMut(&[Event], &HashSet<u64>) -> Result<HashSet<u64>, CheckError> + 'a;

/// Cut one register's history into segments and hand each, with the
/// values the register may hold when it begins, to `search`.
pub(crate) fn walk_with(
    events: &[Event],
    initial: u64,
    search: &mut SegmentSearch<'_>,
) -> Result<usize, FailedSegment> {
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
            let seg = &kept[start..i];
            states = search(seg, &states).map_err(|error| {
                let mut starts: Vec<u64> = states.iter().copied().collect();
                starts.sort_unstable();
                FailedSegment {
                    error,
                    starts,
                    events: seg.to_vec(),
                    after: kept.len() - i,
                }
            })?;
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
    check_segment_bounded(
        events,
        starts,
        budget,
        budget.saturating_mul(UNITS_PER_STATE),
    )
}

/// [`check_segment`] with its two bounds given apart: `budget` states
/// visited, and `units` held at once (see `STATE_UNITS`). Passing either
/// is `Unknown`.
fn check_segment_bounded(
    events: &[Event],
    starts: &HashSet<u64>,
    budget: usize,
    units: usize,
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
    // What the search may hold at once, on its stack and in `seen`: a state
    // costs its waiting events plus a fixed part, in units of one index
    // (4 bytes). With few operations in flight the state budget is reached
    // first. With very many, each state is large, and this bound is what
    // keeps a search from taking the machine's memory before it gives up.
    let cost = |holes: usize| holes + STATE_UNITS;
    let limit = units;
    let (mut live, mut over) = (0usize, false);
    let mut ends = HashSet::new();
    let mut seen: HashSet<State> = HashSet::new();
    let mut sorted: Vec<u64> = starts.iter().copied().collect();
    sorted.sort_unstable();
    let mut stack: Vec<State> = sorted.iter().rev().map(|s| (Vec::new(), 0, *s)).collect();
    live += stack.len() * cost(0);
    // How far any branch got, for the message when none finishes.
    let mut furthest = 0usize;
    while let Some((holes, hi, value)) = stack.pop() {
        let at = hi as usize;
        if holes.is_empty() && at == n {
            live -= cost(0);
            ends.insert(value);
            continue;
        }
        if seen.len() > budget || over {
            break;
        }
        if !seen.insert((holes.clone(), hi, value)) {
            live -= cost(holes.len());
            continue;
        }
        furthest = furthest.max(holes.first().map_or(at, |h| *h as usize));
        // The earliest response among the waiting events passed so far.
        let mut earliest = u64::MAX;
        for (pos, h) in holes.iter().enumerate() {
            let e = &events[*h as usize];
            // Waiting events are pairwise concurrent: an event is passed
            // over only while every earlier waiting event is in flight, so
            // any of them may be the next to take effect.
            debug_assert!(e.invoke <= earliest);
            if let Some(v) = step(e, value) {
                let mut rest = holes.clone();
                rest.remove(pos);
                live += cost(rest.len());
                stack.push((rest, hi, v));
                over = live > limit;
                if over {
                    break;
                }
            }
            earliest = earliest.min(respond(*h as usize));
        }
        let mut i = at;
        while i < n && events[i].invoke <= earliest && !over {
            if let Some(v) = step(&events[i], value) {
                let mut more = holes.clone();
                more.extend(hi..i as u32);
                live += cost(more.len());
                stack.push((more, i as u32 + 1, v));
            }
            earliest = earliest.min(respond(i));
            i += 1;
            over = live > limit;
        }
        over |= live > limit;
    }
    // An exhausted search may have missed some end values (a later segment
    // could then fail for want of one) or some linearization of this one:
    // either way nothing is known, which is `Unknown`, never a violation.
    let exhausted = seen.len() > budget || over;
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

/// The fixed part of what a search state costs to keep, and how much the
/// search may hold per state of its budget, both in units of one waiting
/// event's index (4 bytes). At the default budget of 2,000,000 states the
/// search holds at most 64,000,000 units, about 256 MB, before it answers
/// `Unknown`.
const STATE_UNITS: usize = 16;
const UNITS_PER_STATE: usize = 32;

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
pub(crate) fn check_segment_cubic(
    events: &[Event],
    starts: &HashSet<u64>,
    budget: usize,
) -> Result<HashSet<u64>, CheckError> {
    #[cfg(test)]
    CUBIC_CALLS.with(|c| c.set(c.get() + 1));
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

/// Each key's verdict on its own: how many segments its history was cut
/// into, or the first segment that did not check. For validating the
/// checker against saved histories (`jepsen --recheck`). `budget` is the
/// search's state budget per segment ([`BUDGET`] is the checker's own): a
/// history the checker left undecided can be checked again with more.
pub fn check_kv_by_key(
    events: &[(u64, Event)],
    budget: usize,
) -> BTreeMap<u64, Result<usize, FailedSegment>> {
    let mut by_key: BTreeMap<u64, Vec<Event>> = BTreeMap::new();
    for (k, e) in events {
        by_key.entry(*k).or_default().push(e.clone());
    }
    by_key
        .into_iter()
        .map(|(k, h)| (k, walk(&h, 0, budget)))
        .collect()
}

/// Every segment of one register's history that the checker refuses, not
/// only the first. After a refusal the walk starts again without that
/// segment's reads; its writes stay, so the segments after it start from
/// the values the register really could hold. This goes on until the rest
/// checks. `Err` is a segment the search could not decide.
pub fn refused_segments(
    events: &[Event],
    initial: u64,
    budget: usize,
) -> Result<Vec<FailedSegment>, FailedSegment> {
    let mut rest = events.to_vec();
    let mut refused = Vec::new();
    loop {
        match walk(&rest, initial, budget) {
            Ok(_) => return Ok(refused),
            Err(f) if f.error.is_violation() => {
                let mut drop: HashMap<(u64, Option<u64>, Option<u64>), usize> = HashMap::new();
                for e in f.events.iter().filter(|e| e.op == Op::Read) {
                    *drop.entry((e.invoke, e.respond, e.result)).or_default() += 1;
                }
                // Only a read can make a segment fail, so this shrinks.
                assert!(!drop.is_empty(), "a segment of writes was refused");
                rest.retain(|e| {
                    if e.op != Op::Read {
                        return true;
                    }
                    match drop.get_mut(&(e.invoke, e.respond, e.result)) {
                        Some(n) if *n > 0 => {
                            *n -= 1;
                            false
                        }
                        _ => true,
                    }
                });
                refused.push(f);
            }
            Err(f) => return Err(f),
        }
    }
}

/// Violations a register's history shows on its face, found without any
/// search, so a checker can be held against them. Each is certain: write
/// values are unique and nothing deletes a register.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Definite {
    /// Reads that returned 0 ("never written") although a write had been
    /// acknowledged before the read was invoked.
    pub absent_reads: u64,
    /// Reads that returned a value `u` although some other write was
    /// invoked after `u`'s write was acknowledged and was itself
    /// acknowledged before the read was invoked.
    pub stale_reads: u64,
    /// Acknowledged writes that a stale read skipped over (it returned an
    /// older written value after they were acknowledged) and that no read
    /// ever returned: written, acknowledged, and never seen.
    pub lost_writes: Vec<u64>,
    /// The reads counted above, as indices into the events given.
    pub flagged_reads: Vec<usize>,
}

impl Definite {
    pub fn any(&self) -> bool {
        self.absent_reads + self.stale_reads > 0
    }
}

/// See [`Definite`]. For a whole history `starts` is `None`: the register
/// begins at 0, and a read of a value no write produced is unexplained
/// and proves nothing here. For one segment of a history `starts` holds
/// the values the register could have when the segment began: a read of a
/// value written before the segment is wrong at once if that value is not
/// one of them.
pub fn definite_violations(events: &[Event], starts: Option<&HashSet<u64>>) -> Definite {
    // When each value's write was acknowledged (None: never).
    let mut acked: HashMap<u64, Option<u64>> = HashMap::new();
    // Acknowledged writes by response time, with the latest invocation
    // among those acknowledged so far, and which write that was.
    let mut by_respond: Vec<(u64, u64, u64)> = Vec::new();
    for e in events {
        if let Op::Write(v) = e.op {
            acked.insert(v, e.respond);
            if let Some(r) = e.respond {
                by_respond.push((r, e.invoke, v));
            }
        }
    }
    by_respond.sort_unstable();
    let mut latest: Vec<(u64, u64, u64)> = Vec::with_capacity(by_respond.len());
    for (r, i, v) in by_respond {
        match latest.last() {
            Some(&(_, li, lv)) if li >= i => latest.push((r, li, lv)),
            _ => latest.push((r, i, v)),
        }
    }
    let read_values: HashSet<u64> = events
        .iter()
        .filter(|e| e.op == Op::Read && e.respond.is_some())
        .filter_map(|e| e.result)
        .collect();
    let mut d = Definite::default();
    let mut skipped: HashSet<u64> = HashSet::new();
    for (at, e) in events.iter().enumerate() {
        let (Op::Read, Some(_), Some(u)) = (&e.op, e.respond, e.result) else {
            continue;
        };
        let count = |d: &mut Definite| {
            d.flagged_reads.push(at);
            if u == 0 {
                d.absent_reads += 1;
            } else {
                d.stale_reads += 1;
            }
        };
        // A write invoked after this time and acknowledged before the
        // read began makes the read stale: the acknowledgement of `u`'s
        // own write (None: `u` was there before every event here).
        let after = match (acked.get(&u), starts) {
            (Some(Some(r)), _) => Some(*r),
            // Seen but never acknowledged: when it took effect is unknown.
            (Some(None), _) => continue,
            // The register's first value.
            (None, None) if u == 0 => None,
            // A value nothing here wrote: unexplained, not this kind.
            (None, None) => continue,
            // Written before the segment, and still possible at its start.
            (None, Some(s)) if s.contains(&u) => None,
            // Written before the segment and overwritten before it too.
            (None, Some(_)) => {
                count(&mut d);
                continue;
            }
        };
        // Of the writes acknowledged before this read began, the one
        // invoked last.
        let n = latest.partition_point(|(r, _, _)| *r < e.invoke);
        if n == 0 {
            continue;
        }
        let (_, invoked, w) = latest[n - 1];
        if after.is_none_or(|a| invoked > a) {
            count(&mut d);
            // An absent read skips a write without saying it is gone.
            if u != 0 {
                skipped.insert(w);
            }
        }
    }
    d.lost_writes = skipped
        .into_iter()
        .filter(|w| !read_values.contains(w))
        .collect();
    d.lost_writes.sort_unstable();
    d
}

/// One verdict from three checks of the same history: the search's, the
/// oracle's counts with the keys it flags, and the keys the zone test
/// refuses (`zone_check`).
/// Returns the verdict to report and whether the three agreed.
///
/// - A history the search passed or could not decide, and that the oracle
///   flags or the zone test refuses, is a violation and is reported as
///   one: an undecided search must not hide a certain violation.
/// - A history the search refuses stays a violation; if the zone test
///   passes it, the checks disagree and that is recorded.
/// - An undecided search with nothing flagged stays undecided, whatever
///   the zone test says: it is not a pass.
/// - The oracle flagging a history the zone test passes is a disagreement
///   between those two, and is recorded as one (and still a violation).
pub fn combined_verdict(
    search: Result<(), CheckError>,
    on_its_face: &Definite,
    flagged_keys: &[u64],
    zone_refused: &[u64],
) -> (Result<(), CheckError>, bool) {
    // `on_its_face` is the oracle's counts over the keys in `flagged_keys`;
    // the keys decide, the counts go into the message.
    let certain = !flagged_keys.is_empty() || !zone_refused.is_empty();
    // The oracle flagging a key the zone test passes is a disagreement
    // between those two, whatever the search said: the zone test is
    // complete, so one of them is wrong.
    let others_agree = flagged_keys.iter().all(|k| zone_refused.contains(k));
    match search {
        Ok(()) | Err(CheckError::Unknown(_)) if certain => {
            let said = if search.is_ok() {
                "linearizable"
            } else {
                "unknown"
            };
            let msg = format!(
                "the search said {said}, and the history is not linearizable: the zone test \
                 refuses keys {zone_refused:?}; on its face it shows {} absent reads, {} stale \
                 reads, lost writes {:?}",
                on_its_face.absent_reads, on_its_face.stale_reads, on_its_face.lost_writes
            );
            // The search passing it is a disagreement; an undecided search
            // disagrees with nobody.
            (
                Err(CheckError::NotLinearizable(msg)),
                search.is_err() && others_agree,
            )
        }
        Err(CheckError::NotLinearizable(m)) => (
            Err(CheckError::NotLinearizable(m)),
            !zone_refused.is_empty() && others_agree,
        ),
        other => (other, true),
    }
}

/// One event as a line of a saved history: `key op value invoke respond
/// result`, with `-` for a field the event does not have.
pub fn format_event(key: u64, e: &Event) -> String {
    let opt = |v: Option<u64>| v.map_or("-".to_string(), |v| v.to_string());
    match e.op {
        Op::Write(v) => format!("{key} W {v} {} {} -", e.invoke, opt(e.respond)),
        Op::Read => format!(
            "{key} R - {} {} {}",
            e.invoke,
            opt(e.respond),
            opt(e.result)
        ),
    }
}

/// The inverse of [`format_event`]; `None` for a line that is not one.
pub fn parse_event(line: &str) -> Option<(u64, Event)> {
    let f: Vec<&str> = line.split_whitespace().collect();
    if f.len() != 6 {
        return None;
    }
    let opt = |s: &str| -> Option<Option<u64>> {
        if s == "-" {
            Some(None)
        } else {
            s.parse().ok().map(Some)
        }
    };
    let op = match f[1] {
        "W" => Op::Write(f[2].parse().ok()?),
        "R" => Op::Read,
        _ => return None,
    };
    Some((
        f[0].parse().ok()?,
        Event {
            op,
            invoke: f[3].parse().ok()?,
            respond: opt(f[4])?,
            result: opt(f[5])?,
        },
    ))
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

    // ---- Violations found without a search, and the saved-history format.

    #[test]
    fn definite_violations_are_found_without_a_search() {
        // Clean: write 1, read 1, write 2, read 2.
        let clean = vec![w(1, 0, 2), rd(1, 3, 4), w(2, 5, 6), rd(2, 7, 8)];
        assert!(!definite_violations(&clean, None).any());
        // An absent read after an acknowledged write.
        let absent = vec![w(1, 0, 2), rd(0, 3, 4)];
        let d = definite_violations(&absent, None);
        assert_eq!((d.absent_reads, d.stale_reads), (1, 0));
        // The write it skipped is not called lost: the read was wrong.
        assert!(d.lost_writes.is_empty());
        // A lost write: 2 was acknowledged, and every later read sees 1.
        let lost = vec![w(1, 0, 2), w(2, 5, 6), rd(1, 7, 8), rd(1, 9, 10)];
        let d = definite_violations(&lost, None);
        assert_eq!((d.absent_reads, d.stale_reads), (0, 2));
        assert_eq!(d.lost_writes, vec![2]);
        // A stale read of a write that is read later: stale, not lost.
        let stale = vec![w(1, 0, 2), w(2, 5, 6), rd(1, 7, 8), rd(2, 9, 10)];
        let d = definite_violations(&stale, None);
        assert_eq!((d.stale_reads, d.lost_writes.len()), (1, 0));
        // Overlap is not a violation: the read began before 2 was
        // acknowledged, and 2 began before 1 was.
        let overlap = vec![w(1, 0, 4), w(2, 3, 9), rd(1, 8, 10)];
        assert!(!definite_violations(&overlap, None).any());
        let overlap = vec![w(1, 0, 6), w(2, 5, 7), rd(1, 8, 10)];
        assert!(!definite_violations(&overlap, None).any());
        // A value nothing here wrote: nothing is claimed for a whole
        // history; in a segment it was written before the segment.
        let prior = vec![w(2, 5, 6), rd(7, 8, 9)];
        assert!(!definite_violations(&prior, None).any());
        let held = |v: &[u64]| v.iter().copied().collect::<HashSet<u64>>();
        assert_eq!(
            definite_violations(&prior, Some(&held(&[7]))).stale_reads,
            1
        );
        // In a segment, a read of a value the register could not hold
        // when the segment began is wrong on its own.
        let alone = vec![rd(7, 8, 9)];
        assert!(!definite_violations(&alone, Some(&held(&[7, 9]))).any());
        assert_eq!(
            definite_violations(&alone, Some(&held(&[9]))).stale_reads,
            1
        );
        let alone = vec![rd(0, 8, 9)];
        assert_eq!(
            definite_violations(&alone, Some(&held(&[9]))).absent_reads,
            1
        );
        assert!(!definite_violations(&alone, Some(&held(&[0]))).any());
        // Every history the oracle flags, both searches refuse.
        for h in [&absent, &lost, &stale] {
            assert!(walk(h, 0, BUDGET).unwrap_err().error.is_violation());
            let old = walk_with(h, 0, &mut |seg, st| check_segment_cubic(seg, st, BUDGET));
            assert!(old.unwrap_err().error.is_violation());
        }
    }

    /// On random histories the oracle never flags one the searches pass.
    #[test]
    fn the_oracle_flags_only_histories_the_searches_refuse() {
        let mut r = Rng(0x5EED_0003);
        let (mut flagged, mut refused) = (0, 0);
        for case in 0..20_000 {
            let h = random_history(&mut r);
            let verdict = check_register_in_segments(&h, 0, BUDGET);
            refused += verdict.is_err() as u32;
            if definite_violations(&h, None).any() {
                flagged += 1;
                assert!(verdict.is_err(), "case {case}: flagged and passed\n{h:#?}");
            }
        }
        eprintln!("{flagged} flagged of {refused} refused");
        assert!(flagged > 500 && refused > flagged, "{flagged} {refused}");
    }

    /// What counts as the two searches differing on a segment.
    #[test]
    fn two_searches_agree_only_on_the_same_answer() {
        let ends = |v: &[u64]| Ok(v.iter().copied().collect::<HashSet<u64>>());
        let bad = || Err(CheckError::NotLinearizable(String::new()));
        let unknown = || Err(CheckError::Unknown(String::new()));
        assert!(same_answer(&ends(&[1, 2]), &ends(&[2, 1])));
        assert!(same_answer(&bad(), &bad()));
        assert!(same_answer(&unknown(), &unknown()));
        // A different set of end values, even a larger one.
        assert!(!same_answer(&ends(&[1]), &ends(&[1, 2])));
        assert!(!same_answer(&ends(&[1]), &bad()));
        assert!(!same_answer(&bad(), &ends(&[1])));
        assert!(!same_answer(&bad(), &unknown()));
        assert!(!same_answer(&ends(&[1]), &unknown()));
    }

    /// `compare_searches` runs both searches on the short segments only.
    #[test]
    fn compare_searches_counts_what_it_compared() {
        // Two segments of one event, one of four, one of one.
        let mut h = vec![w(1, 0, 2), rd(1, 10, 12)];
        h.extend([
            w(2, 20, 40),
            rd(1, 21, 22),
            rd(2, 23, 24),
            rd(2, 25, 26),
            rd(2, 41, 42),
        ]);
        let cubic = || CUBIC_CALLS.with(|c| c.get());
        let before = cubic();
        let c = compare_searches(&h, 0, 1_000);
        assert_eq!((c.segments, c.compared, c.skipped, c.longest), (4, 4, 0, 4));
        assert_eq!(c.compared_events, 7);
        assert!(c.disagreements.is_empty() && c.failed.is_none());
        // The reference is the replaced search, run once per compared segment.
        assert_eq!(cubic() - before, 4);
        // With a limit of 3 events the long segment is counted, not compared.
        let c = compare_searches(&h, 0, 3);
        assert_eq!((c.segments, c.compared, c.skipped), (4, 3, 1));
        assert_eq!(c.compared_events + c.skipped_events, 7);
        assert_eq!(cubic() - before, 7);
        // A violation stops the walk at its segment, compared like the rest.
        h.push(rd(1, 50, 51));
        let c = compare_searches(&h, 0, 1_000);
        assert_eq!((c.segments, c.compared), (5, 5));
        assert!(c.disagreements.is_empty());
        assert!(c.failed.unwrap().error.is_violation());
    }

    #[test]
    fn a_saved_history_line_round_trips() {
        let mut lost = w(5, 10, 0);
        lost.respond = None;
        let mut unread = rd(0, 1, 2);
        (unread.respond, unread.result) = (None, None);
        for (k, e) in [
            (3, w(7, 10, 20)),
            (0, rd(0, 11, 12)),
            (9, lost),
            (1, unread),
        ] {
            let line = format_event(k, &e);
            let (k2, e2) = parse_event(&line).unwrap_or_else(|| panic!("{line}"));
            assert_eq!((k, format!("{e:?}")), (k2, format!("{e2:?}")), "{line}");
        }
        assert!(parse_event("# a comment").is_none());
        assert!(parse_event("1 X - 1 2 -").is_none());
    }

    /// Segments recorded from real runs that are known to be wrong
    /// (`tests/fixtures/linearizability/`, see its README): the first
    /// segment that did not check, with the values the register could
    /// hold when it began. Most come from servers built from c4133f6,
    /// main before PR 125, under the split nemesis. Both searches must
    /// refuse every one, and the search-free oracle must find in it the
    /// kind of violation the file names. A checker that passes one of
    /// these cannot certify a clean campaign.
    #[test]
    fn recorded_bad_segments_are_refused_by_both_searches() {
        let dir =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/linearizability");
        let (mut absent, mut lost, mut stale) = (0, 0, 0);
        let mut names: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "segment"))
            .collect();
        names.sort();
        for path in &names {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let text = std::fs::read_to_string(path).unwrap();
            let header = |key: &str| {
                text.lines()
                    .find_map(|l| l.strip_prefix(&format!("# {key}: ")))
                    .unwrap_or_else(|| panic!("{name}: no '# {key}:' line"))
                    .to_string()
            };
            let starts: HashSet<u64> = header("starts")
                .split_whitespace()
                .map(|s| s.parse().unwrap())
                .collect();
            let events: Vec<Event> = text
                .lines()
                .filter_map(parse_event)
                .map(|(_, e)| e)
                .collect();
            assert!(!events.is_empty(), "{name}: no events");
            for (which, r) in [
                ("frontier", check_segment(&events, &starts, BUDGET)),
                ("reference", check_segment_cubic(&events, &starts, BUDGET)),
            ] {
                match r {
                    Err(e) if e.is_violation() => {}
                    other => panic!("{name}: the {which} search says {other:?}"),
                }
            }
            let face = definite_violations(&events, Some(&starts));
            match header("class").as_str() {
                "absent read" => {
                    assert!(face.absent_reads > 0, "{name}: {face:?}");
                    absent += 1;
                }
                "lost write" => {
                    assert!(!face.lost_writes.is_empty(), "{name}: {face:?}");
                    assert!(face.stale_reads > 0, "{name}: {face:?}");
                    lost += 1;
                }
                "stale read" => {
                    assert!(face.stale_reads > 0, "{name}: {face:?}");
                    stale += 1;
                }
                other => panic!("{name}: unknown class {other:?}"),
            }
        }
        eprintln!("{absent} absent-read, {lost} lost-write, {stale} stale-read segments");
        assert!(absent >= 1 && lost >= 1, "{absent} {lost} {stale}");
    }

    fn recorded_history(name: &str) -> Vec<Event> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/linearizability")
            .join(name);
        let text = std::fs::read_to_string(path).unwrap();
        text.lines()
            .filter_map(parse_event)
            .map(|(_, e)| e)
            .collect()
    }

    /// One key's whole history from a run against c4133f6, through the
    /// same walk a campaign chunk takes (quiescent cuts, then the search
    /// per segment): refused, for the write the oracle names, and with the
    /// replaced search agreeing on every segment up to the failing one.
    #[test]
    fn a_recorded_history_with_a_lost_write_is_refused() {
        let h = recorded_history("c4133f6-seed13-key3.history");
        assert_eq!(h.len(), 9_879);
        let face = definite_violations(&h, None);
        assert_eq!(
            (face.lost_writes.as_slice(), face.stale_reads),
            (&[5475][..], 2)
        );
        let keyed: Vec<(u64, Event)> = h.iter().cloned().map(|e| (3, e)).collect();
        assert!(check_kv(&keyed).unwrap_err().is_violation());
        let c = compare_searches(&h, 0, 400);
        assert!(c.disagreements.is_empty(), "{:?}", c.disagreements);
        assert!(c.compared > 2_000, "{c:?}");
        let failed = c.failed.expect("the walk stops at the bad segment");
        assert!(failed.error.is_violation());
        assert!(failed.events.iter().any(|e| e.op == Op::Write(5475)));
    }

    /// One key's whole history from a run on the fixed server checks, and
    /// the oracle finds nothing in it; with one read changed to a value
    /// that was overwritten, or to absent, it is refused.
    #[test]
    fn a_recorded_clean_history_checks_until_a_read_is_changed() {
        let h = recorded_history("fix-seed31-key4.history");
        assert_eq!(h.len(), 4_856);
        assert!(!definite_violations(&h, None).any());
        let keyed = |h: &[Event]| h.iter().cloned().map(|e| (4, e)).collect::<Vec<_>>();
        check_kv(&keyed(&h)).unwrap();
        let c = compare_searches(&h, 0, 400);
        assert!(c.disagreements.is_empty() && c.failed.is_none(), "{c:?}");
        // Every 97th read that saw a value: answer absent instead. That
        // is wrong unless the read overlaps the register's first write.
        let reads: Vec<usize> = (0..h.len())
            .filter(|&i| h[i].op == Op::Read && h[i].result.is_some_and(|v| v != 0))
            .collect();
        let mut wrong = 0;
        for &i in reads.iter().step_by(97) {
            let mut bad = h.clone();
            bad[i].result = Some(0);
            if definite_violations(&bad, None).absent_reads == 1 {
                wrong += 1;
                assert!(
                    check_kv(&keyed(&bad)).unwrap_err().is_violation(),
                    "read {i}"
                );
            }
        }
        assert!(wrong >= 25, "{wrong} of {} reads", reads.len());
    }

    /// A segment with very many operations in flight makes every state
    /// large. The search stops at its memory bound and says Unknown; it
    /// neither keeps growing nor calls it a violation.
    #[test]
    fn a_very_wide_segment_stops_at_the_memory_bound_as_unknown() {
        // 2,000 writes, all in flight at once, and a read of none of them.
        let mut h: Vec<Event> = (0..2_000).map(|i| w(i + 1, i, 10_000)).collect();
        h.push(rd(5_000, 9_000, 9_500));
        let started = std::time::Instant::now();
        // 1,000 states of budget allow 32,000 units: sixteen such states.
        let r = check_segment(&h, &HashSet::from([0]), 1_000);
        let Err(CheckError::Unknown(msg)) = &r else {
            panic!("{r:?}");
        };
        // It was the memory bound that stopped it, long before the state
        // budget: the message leads with the states searched.
        let states: usize = msg
            .split_once(" events, ")
            .and_then(|(_, rest)| rest.split_once(" states searched"))
            .and_then(|(n, _)| n.parse().ok())
            .unwrap_or_else(|| panic!("{msg}"));
        assert!(states < 50, "{states} states searched");
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        // The same search with room to finish refuses it: nothing wrote 5000.
        let narrow: Vec<Event> = vec![w(1, 0, 10), w(2, 1, 10), rd(5_000, 5, 9)];
        let r = check_segment(&narrow, &HashSet::from([0]), 1_000);
        assert!(matches!(r, Err(CheckError::NotLinearizable(_))), "{r:?}");
    }

    /// A key the search leaves undecided at one budget gets its verdict at
    /// a larger one: that is how an Unknown chunk is rechecked.
    #[test]
    fn an_undecided_key_is_decided_with_more_budget() {
        // 14 writes in flight together, then a read of the last: many
        // orders to try before the read is reached.
        let mut h: Vec<(u64, Event)> = (0..14).map(|i| (7, w(i + 1, i, 100))).collect();
        h.push((7, rd(14, 200, 201)));
        let small = check_kv_by_key(&h, 50).remove(&7).unwrap();
        assert!(matches!(small.unwrap_err().error, CheckError::Unknown(_)));
        assert_eq!(check_kv_by_key(&h, BUDGET).remove(&7).unwrap().unwrap(), 2);
        // And a wrong history stays wrong at any budget that decides it.
        h.push((7, rd(3, 300, 301)));
        let big = check_kv_by_key(&h, BUDGET).remove(&7).unwrap();
        assert!(big.unwrap_err().error.is_violation());
    }

    /// Out of states before any end was found: unknown, not a violation.
    /// The memory bound is set aside so the state budget is what stops it.
    #[test]
    fn out_of_states_before_any_end_is_unknown() {
        // Three writes in flight over 300 reads of the value before them.
        let mut h = vec![w(1, 0, 1)];
        h.extend((0..3).map(|i| w(i + 2, 10 + i, 100_000)));
        h.extend((0..300).map(|i| rd(1, 20 + 2 * i, 21 + 2 * i)));
        let starts = HashSet::from([0]);
        let r = check_segment_bounded(&h, &starts, 50, usize::MAX);
        assert!(matches!(r, Err(CheckError::Unknown(_))), "{r:?}");
        // With states to spare it checks, and can end on any of the three.
        let ends = check_segment(&h, &starts, BUDGET).unwrap();
        assert_eq!(ends, HashSet::from([2, 3, 4]));
    }

    /// Out of budget after an end was found: still unknown. The ends found
    /// so far are not all of them, and a later segment could fail for want
    /// of one that was missed.
    #[test]
    fn out_of_budget_after_an_end_is_unknown_not_a_partial_pass() {
        // Twelve writes in flight together: any of them can be last.
        let h: Vec<Event> = (0..12).map(|i| w(i + 1, i, 100)).collect();
        let starts = HashSet::from([0]);
        assert_eq!(check_segment(&h, &starts, BUDGET).unwrap().len(), 12);
        // 100 states reach an end (twelve deep) and not the rest.
        let r = check_segment_bounded(&h, &starts, 100, usize::MAX);
        assert!(matches!(r, Err(CheckError::Unknown(_))), "{r:?}");
        // The same through the memory bound.
        let r = check_segment_bounded(&h, &starts, BUDGET, 3_000);
        assert!(matches!(r, Err(CheckError::Unknown(_))), "{r:?}");
        // What a partial pass would cost: a read of a value the cut-short
        // search had not reached yet would be called a violation.
        let mut all = h.clone();
        all.push(rd(1, 200, 201));
        check_register_in_segments(&all, 0, BUDGET).unwrap();
        let cut = check_register_in_segments(&all, 0, 100).unwrap_err();
        assert!(matches!(cut, CheckError::Unknown(_)), "{cut:?}");
    }

    /// `compare_with` reports a reference that answers differently, so "no
    /// differences" means the two searches were really held together.
    #[test]
    fn a_search_that_answers_differently_is_reported() {
        let h = vec![w(1, 0, 2), rd(1, 10, 12), w(2, 20, 22), rd(2, 30, 31)];
        let real = |seg: &[Event], st: &HashSet<u64>| check_segment(seg, st, BUDGET);
        let same = compare_with(&h, 0, 1_000, &mut { real }, &mut { real });
        assert!(same.disagreements.is_empty() && same.compared == 4);
        // One that passes everything and keeps the start values.
        let lax = compare_with(&h, 0, 1_000, &mut { real }, &mut |_, st| Ok(st.clone()));
        assert_eq!(lax.disagreements.len(), 2, "{:?}", lax.disagreements);
        // One that refuses everything.
        let strict = compare_with(&h, 0, 1_000, &mut { real }, &mut |_, _| {
            Err(CheckError::NotLinearizable(String::new()))
        });
        assert_eq!(strict.disagreements.len(), 4);
        // Segments over the limit are not compared, whatever the reference.
        let skipped = compare_with(&h, 0, 0, &mut { real }, &mut |_, st| Ok(st.clone()));
        assert!(skipped.disagreements.is_empty() && skipped.skipped == 4);
    }

    /// `refused_segments` goes on past the first refusal and finds each
    /// bad segment once; the oracle's reads all lie in them.
    #[test]
    fn every_refused_segment_is_found_not_only_the_first() {
        let mut h = vec![w(1, 0, 2), rd(0, 10, 11)]; // absent after write 1
        h.extend([w(2, 20, 22), rd(2, 30, 31)]); // fine
        h.extend([w(3, 40, 42), rd(2, 50, 51), rd(3, 60, 61)]); // stale, then fine
        let first = walk(&h, 0, BUDGET).unwrap_err();
        assert_eq!((first.events.len(), first.after), (1, 5));
        let refused = refused_segments(&h, 0, BUDGET).unwrap();
        let reads: Vec<u64> = refused.iter().map(|f| f.events[0].invoke).collect();
        assert_eq!(reads, vec![10, 50]);
        let face = definite_violations(&h, None);
        assert_eq!(face.flagged_reads, vec![1, 5]);
        // A clean history has none, and an undecided one is an error.
        assert!(refused_segments(&h[2..4], 1, BUDGET).unwrap().is_empty());
        let wide: Vec<Event> = (0..14).map(|i| w(i + 1, i, 100)).collect();
        assert!(refused_segments(&wide, 0, 50).is_err());
    }

    /// How the search, the oracle and the zone test make one verdict.
    #[test]
    fn three_checks_make_one_verdict() {
        let clean = Definite::default();
        let flagged = Definite {
            absent_reads: 1,
            ..Definite::default()
        };
        let bad = || Err(CheckError::NotLinearizable("search".into()));
        let unknown = || Err(CheckError::Unknown("budget".into()));
        // (oracle's counts, keys the oracle flags, keys the zone test refuses)
        type Others<'a> = (&'a Definite, &'a [u64], &'a [u64]);
        let nothing: Others = (&clean, &[], &[]);
        let both: Others = (&flagged, &[3], &[3]);
        let zone_only: Others = (&clean, &[], &[3]);
        let oracle_only: Others = (&flagged, &[3], &[]);
        let other_keys: Others = (&flagged, &[3], &[4]);
        // The oracle flags two keys and the zone test refuses one of them.
        let one_of_two: Others = (&flagged, &[3, 4], &[3]);
        // Counts with no key named: the keys decide, so nothing is certain.
        let counts_only: Others = (&flagged, &[], &[]);
        let run = |s, o: Others| combined_verdict(s, o.0, o.1, o.2);
        // All agree.
        assert_eq!(run(Ok(()), nothing), (Ok(()), true));
        let (v, agree) = run(bad(), both);
        assert!(v.unwrap_err().is_violation() && agree);
        // The search passed what another check refuses: a violation, and a
        // disagreement.
        for others in [oracle_only, zone_only, both, other_keys, one_of_two] {
            let (v, agree) = run(Ok(()), others);
            assert!(v.unwrap_err().is_violation() && !agree);
        }
        // The search could not decide and another check is certain: a
        // violation, not "unknown". No disagreement while the zone test
        // refuses every key the oracle flags (the oracle is a floor).
        for others in [both, zone_only] {
            let (v, agree) = run(unknown(), others);
            assert!(v.unwrap_err().is_violation() && agree);
        }
        // The oracle flags a key the zone test passes: still a violation,
        // and those two disagree.
        // The zone test must refuse every key the oracle flags, not one.
        for others in [oracle_only, other_keys, one_of_two] {
            let (v, agree) = run(unknown(), others);
            assert!(v.unwrap_err().is_violation() && !agree);
        }
        // The search could not decide and nothing is flagged: still
        // unknown. The zone test passing does not make it a pass.
        for others in [nothing, counts_only] {
            let (v, agree) = run(unknown(), others);
            assert!(matches!(v, Err(CheckError::Unknown(_))) && agree);
        }
        assert_eq!(run(Ok(()), counts_only), (Ok(()), true));
        // The search refuses and the zone test passes: reported, and a
        // disagreement.
        // So is the oracle flagging a key the zone test passes.
        for others in [nothing, oracle_only, other_keys, one_of_two] {
            let (v, agree) = run(bad(), others);
            assert!(v.unwrap_err().is_violation() && !agree);
        }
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

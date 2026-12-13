//! A second linearizability checker for one register, sharing no code with
//! the search in `linearizability.rs`: the zone test of Gibbons and Korach
//! ("Testing Shared Memories", 1997).
//!
//! It needs what our histories have: every write puts a distinct value. Then
//! each value has a cluster, its write and the reads that returned it, and a
//! history is linearizable exactly when
//!
//! - every read returned a value some write put (or the initial one), and no
//!   read finished before its value's write began, and
//! - no two clusters must each come before the other. A cluster's zone runs
//!   from its earliest finish to its latest start; two clusters clash when
//!   each one's earliest finish is before the other's latest start.
//!
//! There is no search and no budget, so it always answers, in n log n. A
//! write with no answer counts as never finishing; a read with no answer
//! saw nothing and is left out.
//!
//! It gives a verdict only, not the segment or the reads at fault; the
//! search does that. It was written by the session that reviewed PR 126,
//! to hold the search against something independent where the search it
//! replaced is too slow to go: `jepsen` runs both on every register
//! history and reports a difference as a violation.

use crate::linearizability::{Event, Op};
use std::collections::HashMap;

const INF: i128 = i128::MAX;
const NEG: i128 = i128::MIN;

#[derive(Clone, Copy, Debug)]
struct Zone {
    has_w: bool,
    w_inv: i128,
    /// Earliest finish and latest start over the write and its reads.
    m: i128,
    big: i128,
    /// Earliest finish over its reads.
    rmin: i128,
}

fn zones(events: &[Event], initial: u64) -> Option<Vec<Zone>> {
    let fresh = Zone {
        has_w: false,
        w_inv: 0,
        m: INF,
        big: NEG,
        rmin: INF,
    };
    let mut cl: HashMap<u64, Zone> = HashMap::new();
    cl.insert(
        initial,
        Zone {
            has_w: true,
            w_inv: NEG,
            m: NEG,
            big: NEG,
            rmin: INF,
        },
    );
    for e in events {
        if let Op::Write(v) = e.op {
            let c = cl.entry(v).or_insert(fresh);
            assert!(!c.has_w, "value {v} written twice");
            c.has_w = true;
            c.w_inv = e.invoke as i128;
            c.m = c.m.min(e.respond.map_or(INF, |r| r as i128));
            c.big = c.big.max(e.invoke as i128);
        }
    }
    for e in events {
        if let (Op::Read, Some(r), Some(v)) = (&e.op, e.respond, e.result) {
            let c = cl.entry(v).or_insert(fresh);
            c.m = c.m.min(r as i128);
            c.big = c.big.max(e.invoke as i128);
            c.rmin = c.rmin.min(r as i128);
        }
    }
    let cs: Vec<Zone> = cl.into_values().collect();
    for c in &cs {
        // A read of a value nothing wrote, or a read that finished before
        // its write began.
        if !c.has_w || c.rmin < c.w_inv {
            return None;
        }
    }
    Some(cs)
}

/// Whether one register's history is linearizable, by the zone test. In
/// n log n: by earliest finish, each cluster against the largest
/// latest-start among the others that finish before its latest start.
pub fn zone_check(events: &[Event], initial: u64) -> bool {
    let Some(mut cs) = zones(events, initial) else {
        return false;
    };
    cs.sort_by_key(|c| c.m);
    // top[i]: the two largest `big` among cs[..i], with the index of the first.
    let mut top: Vec<((i128, usize), i128)> = Vec::with_capacity(cs.len() + 1);
    let (mut best, mut second) = ((NEG, usize::MAX), NEG);
    top.push((best, second));
    for (i, c) in cs.iter().enumerate() {
        if c.big > best.0 {
            second = best.0;
            best = (c.big, i);
        } else if c.big > second {
            second = c.big;
        }
        top.push((best, second));
    }
    for (i, a) in cs.iter().enumerate() {
        let k = cs.partition_point(|b| b.m < a.big);
        let ((b, at), s) = top[k];
        let other = if at == i { s } else { b };
        if k > 0 && other > a.m && !(k == 1 && at == i) {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::linearizability::{
        check_register_in_segments, check_segment_cubic, compare_searches, definite_violations,
        format_event, parse_event, walk_with, CheckError, BUDGET,
    };
    use std::collections::HashSet;

    /// Cases for the long-segment test. The review ran 6,000; this many
    /// keep the unit test short.
    const LONG_CASES: u32 = 240;

    struct R(u64);
    impl R {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
        fn below(&mut self, n: u64) -> u64 {
            (self.next() >> 11) % n
        }
    }

    /// Two clusters cannot be ordered either way.
    fn clash(a: &Zone, b: &Zone) -> bool {
        b.m < a.big && a.m < b.big
    }

    /// The zone test straight from its definition: every pair of clusters.
    fn gk_naive(events: &[Event], initial: u64) -> bool {
        let Some(cs) = zones(events, initial) else {
            return false;
        };
        for i in 0..cs.len() {
            for j in i + 1..cs.len() {
                if clash(&cs[i], &cs[j]) {
                    return false;
                }
            }
        }
        true
    }

    /// Exhaustive search over the raw history: an unanswered write may take
    /// effect or not, an unanswered read is ignored.
    fn brute(events: &[Event], initial: u64) -> bool {
        let ev: Vec<&Event> = events
            .iter()
            .filter(|e| !(e.op == Op::Read && e.respond.is_none()))
            .collect();
        let n = ev.len();
        assert!(n <= 20);
        let need: u32 = (0..n)
            .filter(|&i| ev[i].respond.is_some())
            .fold(0, |m, i| m | 1 << i);
        fn go(
            ev: &[&Event],
            need: u32,
            mask: u32,
            value: u64,
            seen: &mut HashSet<(u32, u64)>,
        ) -> bool {
            if mask & need == need {
                return true;
            }
            if !seen.insert((mask, value)) {
                return false;
            }
            for i in 0..ev.len() {
                if mask & 1 << i != 0 {
                    continue;
                }
                let blocked = (0..ev.len()).any(|j| {
                    j != i && mask & 1 << j == 0 && ev[j].respond.is_some_and(|r| r < ev[i].invoke)
                });
                if blocked {
                    continue;
                }
                let nv = match (&ev[i].op, ev[i].result) {
                    (Op::Write(v), _) => Some(*v),
                    (Op::Read, Some(r)) => (r == value).then_some(value),
                    (Op::Read, None) => Some(value),
                };
                if let Some(nv) = nv {
                    if go(ev, need, mask | 1 << i, nv, seen) {
                        return true;
                    }
                }
            }
            false
        }
        go(&ev, need, 0, initial, &mut HashSet::new())
    }

    /// The oracle's counts, straight from its definition, quadratic.
    fn definite_naive(events: &[Event]) -> (u64, u64, Vec<u64>) {
        let mut acked: HashMap<u64, Option<u64>> = HashMap::new();
        for e in events {
            if let Op::Write(v) = e.op {
                acked.insert(v, e.respond);
            }
        }
        let read: HashSet<u64> = events
            .iter()
            .filter(|e| e.op == Op::Read && e.respond.is_some())
            .filter_map(|e| e.result)
            .collect();
        let (mut absent, mut stale) = (0, 0);
        let mut skipped: HashSet<u64> = HashSet::new();
        for e in events {
            let (Op::Read, Some(_), Some(u)) = (&e.op, e.respond, e.result) else {
                continue;
            };
            let after: i128 = match acked.get(&u) {
                Some(Some(r)) => *r as i128,
                Some(None) => continue,
                None if u == 0 => NEG,
                None => continue,
            };
            let mut hit = false;
            for w in events {
                if let (Op::Write(v), Some(r)) = (&w.op, w.respond) {
                    if (w.invoke as i128) > after && r < e.invoke {
                        hit = true;
                        if u != 0 {
                            skipped.insert(*v);
                        }
                    }
                }
            }
            if hit && u == 0 {
                absent += 1;
            } else if hit {
                stale += 1;
            }
        }
        let mut lost: Vec<u64> = skipped.into_iter().filter(|w| !read.contains(w)).collect();
        lost.sort_unstable();
        (absent, stale, lost)
    }

    /// A history from a real execution: `clients` clients each issue one
    /// operation after another, `slow` operations stay in flight for a large
    /// part of the run, every operation takes effect at a random point of its
    /// interval. Some never get an answer.
    fn executed(r: &mut R, n: usize, clients: u64, slow: u64, pend: u64) -> Vec<Event> {
        let mut ops: Vec<(Event, u64, bool)> = Vec::new(); // event, effect time, took effect
        let mut next_val = 1u64;
        let mut clock: Vec<u64> = (0..clients).map(|_| r.below(5)).collect();
        let mut op = |r: &mut R, invoke: u64, len: u64, ops: &mut Vec<(Event, u64, bool)>| {
            let write = r.below(3) == 0;
            let e = Event {
                op: if write {
                    next_val += 1;
                    Op::Write(next_val - 1)
                } else {
                    Op::Read
                },
                invoke,
                respond: Some(invoke + len),
                result: None,
            };
            let at = invoke + r.below(len + 1);
            ops.push((e, at, true));
        };
        while ops.len() < n {
            let c = r.below(clients) as usize;
            let len = if r.below(40) == 0 {
                r.below(60)
            } else {
                r.below(7)
            };
            op(r, clock[c], len, &mut ops);
            clock[c] += len + r.below(4);
        }
        let end = clock.iter().copied().max().unwrap().max(10);
        for _ in 0..slow {
            let invoke = r.below(end / 2);
            let len = end / 3 + r.below(end / 2);
            op(r, invoke, len, &mut ops);
        }
        if pend > 0 {
            for o in ops.iter_mut() {
                if r.below(pend) == 0 {
                    o.0.respond = None;
                    o.2 = r.below(2) == 0;
                }
            }
        }
        let mut order: Vec<usize> = (0..ops.len()).collect();
        order.sort_by_cached_key(|&i| (ops[i].1, r.next()));
        let mut value = 0;
        for i in order {
            match ops[i].0.op {
                Op::Write(v) if ops[i].2 => value = v,
                Op::Write(_) => {}
                Op::Read if ops[i].0.respond.is_some() => ops[i].0.result = Some(value),
                Op::Read => {}
            }
        }
        let mut h: Vec<Event> = ops.into_iter().map(|(e, _, _)| e).collect();
        // Shuffle a little: the checker must not depend on input order.
        if r.below(2) == 0 {
            h.sort_by_key(|e| e.invoke);
        }
        h
    }

    /// Change one answered read to the value of a write invoked near it (or,
    /// now and then, to absent or to any value). True if a read was changed.
    fn perturb(r: &mut R, h: &mut [Event]) -> bool {
        let reads: Vec<usize> = (0..h.len())
            .filter(|&i| h[i].op == Op::Read && h[i].respond.is_some())
            .collect();
        let mut writes: Vec<(u64, u64)> = h
            .iter()
            .filter_map(|e| match e.op {
                Op::Write(v) => Some((e.invoke, v)),
                Op::Read => None,
            })
            .collect();
        writes.sort_unstable();
        if reads.is_empty() || writes.is_empty() {
            return false;
        }
        let i = reads[r.below(reads.len() as u64) as usize];
        let near = writes.partition_point(|(t, _)| *t <= h[i].invoke) as i64;
        let v = match r.below(12) {
            0 => 0,
            1 => writes[r.below(writes.len() as u64) as usize].1,
            _ => {
                let at = (near - 5 + r.below(9) as i64).clamp(0, writes.len() as i64 - 1);
                writes[at as usize].1
            }
        };
        if h[i].result == Some(v) {
            return false;
        }
        h[i].result = Some(v);
        true
    }

    fn show(h: &[Event]) -> String {
        let mut s = String::new();
        for e in h.iter().take(60) {
            s.push_str(&format_event(0, e));
            s.push('\n');
        }
        s
    }

    /// The zone test, both searches and the exhaustive search agree on short

    #[test]
    fn short_histories_agree_four_ways() {
        let mut r = R(0x1234_5678_9ABC_DEF1);
        let (mut ok, mut bad, mut pending, mut flagged) = (0u32, 0u32, 0u32, 0u32);
        for case in 0..60_000 {
            let n = 1 + r.below(11) as usize;
            let (clients, slow, pend) = (
                1 + r.below(4),
                r.below(3),
                if r.below(3) == 0 { 5 } else { 0 },
            );
            let mut h = executed(&mut r, n, clients, slow, pend);
            for _ in 0..r.below(3) {
                perturb(&mut r, &mut h);
            }
            pending += h.iter().any(|e| e.respond.is_none()) as u32;
            let new = check_register_in_segments(&h, 0, BUDGET);
            let old = walk_with(&h, 0, &mut |seg, st| check_segment_cubic(seg, st, BUDGET));
            let (b, g, gn) = (brute(&h, 0), zone_check(&h, 0), gk_naive(&h, 0));
            assert!(
                !matches!(new, Err(CheckError::Unknown(_))),
                "case {case}: unknown"
            );
            assert!(
                new.is_ok() == b && old.is_ok() == b && g == b && gn == b,
                "case {case}: frontier {:?} cubic {:?} brute {b} zones {g} naive zones {gn}\n{}",
                new.is_ok(),
                old.is_ok(),
                show(&h)
            );
            let d = definite_violations(&h, None);
            let (a, s, l) = definite_naive(&h);
            assert_eq!(
                (d.absent_reads, d.stale_reads),
                (a, s),
                "case {case}\n{}",
                show(&h)
            );
            assert!(
                d.lost_writes.iter().all(|w| l.contains(w)),
                "case {case}: {:?} not within {l:?}\n{}",
                d.lost_writes,
                show(&h)
            );
            if d.any() {
                flagged += 1;
                assert!(
                    !b,
                    "case {case}: the oracle flags a linearizable history\n{}",
                    show(&h)
                );
            }
            if b {
                ok += 1
            } else {
                bad += 1
            }
        }
        eprintln!("short: {ok} linearizable, {bad} not, {pending} with an unanswered operation, {flagged} flagged by the oracle");
        assert!(ok > 10_000 && bad > 10_000 && pending > 5_000 && flagged > 2_000);
    }

    #[derive(Default, Debug)]
    struct Tally {
        cases: u32,
        ok: u32,
        bad: u32,
        unknown: u32,
        undecided: Vec<String>,
        ok_long: u32,
        bad_long: u32,
        bad_not_definite: u32,
        bad_long_not_definite: u32,
        longest: usize,
        differ: Vec<String>,
    }

    fn hold(t: &mut Tally, what: &str, h: &[Event]) {
        t.cases += 1;
        let g = zone_check(h, 0);
        let c = compare_searches(h, 0, 0); // frontier search only; counts segments
        t.longest = t.longest.max(c.longest);
        let d = definite_violations(h, None);
        let new_ok = match &c.failed {
            None => true,
            Some(f) if f.error.is_violation() => false,
            Some(f) => {
                // The search ran out of budget. Not a difference, but say
                // which history it was and what the zone test made of it.
                t.unknown += 1;
                t.undecided.push(format!(
                    "{what}: segment of {} events, {}; zone test {}",
                    f.events.len(),
                    f.error.to_string().lines().next().unwrap_or_default(),
                    if g { "passes" } else { "refuses" }
                ));
                return;
            }
        };
        if d.any() && g {
            t.differ.push(format!(
                "{what}: the oracle flags a history the zone test passes"
            ));
        }
        if new_ok != g {
            t.differ.push(format!(
                "{what}: frontier search {}, zone test {} ({} events, longest segment {})",
                if new_ok { "passes" } else { "refuses" },
                if g { "passes" } else { "refuses" },
                h.len(),
                c.longest
            ));
            return;
        }
        if new_ok {
            t.ok += 1;
            t.ok_long += (c.longest > 1_000) as u32;
        } else {
            let len = c.failed.as_ref().unwrap().events.len();
            t.bad += 1;
            t.bad_long += (len > 1_000) as u32;
            t.bad_not_definite += !d.any() as u32;
            t.bad_long_not_definite += (len > 1_000 && !d.any()) as u32;
        }
    }

    /// Long segments: the frontier search against the zone test, where the
    /// replaced search cannot go.
    #[test]
    fn long_segments_agree_with_the_search() {
        let mut r = R(0x0BAD_5EED_0000_0126);
        let mut t = Tally::default();
        for case in 0..LONG_CASES {
            let n = match case % 20 {
                0 => 20_000 + r.below(20_000) as usize,
                1..=5 => 4_000 + r.below(6_000) as usize,
                _ => 1_200 + r.below(2_000) as usize,
            };
            let clients = 1 + r.below(5);
            let slow = 1 + r.below(3);
            let pend = if r.below(3) == 0 {
                200 + r.below(2_000)
            } else {
                0
            };
            let mut h = executed(&mut r, n, clients, slow, pend);
            for _ in 0..r.below(3) {
                perturb(&mut r, &mut h);
            }
            let what =
                format!("case {case} ({n} events, {clients} clients, {slow} slow, pend {pend})");
            hold(&mut t, &what, &h);
        }
        eprintln!("long: {t:?}");
        assert!(t.differ.is_empty(), "{:#?}", t.differ);
        assert!(
            t.ok_long > LONG_CASES / 12
                && t.bad_long > LONG_CASES / 12
                && t.bad_long_not_definite > LONG_CASES / 60,
            "{t:?}"
        );
    }

    fn recorded(name: &str) -> Vec<Event> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/linearizability")
            .join(name);
        let text = std::fs::read_to_string(path).unwrap();
        text.lines()
            .filter_map(parse_event)
            .map(|(_, e)| e)
            .collect()
    }

    /// The rule the module states first: a read of a value nothing wrote is
    /// refused. `executed` and `perturb` only hand out written values, so
    /// this has its own cases, with its own generator state.
    #[test]
    fn a_read_of_a_value_nothing_wrote_is_refused() {
        let w = |v, invoke, respond| Event {
            op: Op::Write(v),
            invoke,
            respond: Some(respond),
            result: None,
        };
        let rd = |v, invoke, respond| Event {
            op: Op::Read,
            invoke,
            respond: Some(respond),
            result: Some(v),
        };
        // One write, then a read of something else.
        assert!(zone_check(&[w(1, 0, 1), rd(1, 2, 3)], 0));
        assert!(!zone_check(&[w(1, 0, 1), rd(99, 2, 3)], 0));
        // The initial value is not "nothing wrote it"; another start is.
        assert!(zone_check(&[rd(7, 0, 1)], 7));
        assert!(!zone_check(&[rd(7, 0, 1)], 0));
        // And in executed histories, all four ways.
        let mut r = R(0x0126_F00D_5EED_0001);
        let mut cases = 0;
        for case in 0..3_000 {
            let n = 1 + r.below(11) as usize;
            let (clients, slow, pend) = (1 + r.below(4), r.below(3), r.below(2) * 5);
            let mut h = executed(&mut r, n, clients, slow, pend);
            assert!(
                brute(&h, 0),
                "case {case}: an executed history\n{}",
                show(&h)
            );
            let reads: Vec<usize> = (0..h.len())
                .filter(|&i| h[i].op == Op::Read && h[i].respond.is_some())
                .collect();
            if reads.is_empty() {
                continue;
            }
            // Write values count up from 1, so this one is nobody's.
            let phantom = 1_000_000 + r.below(1_000);
            h[reads[r.below(reads.len() as u64) as usize]].result = Some(phantom);
            cases += 1;
            let search = check_register_in_segments(&h, 0, BUDGET);
            assert!(
                !zone_check(&h, 0)
                    && !gk_naive(&h, 0)
                    && !brute(&h, 0)
                    && search.is_err_and(|e| e.is_violation()),
                "case {case}: a read of {phantom}, which nothing wrote, passed\n{}",
                show(&h)
            );
        }
        assert!(cases > 2_000, "{cases}");
    }

    /// The recorded whole-key histories: refused where the search refuses,
    /// passed where it passes, and refused again once a read is changed.
    #[test]
    fn recorded_histories_get_the_search_s_verdict() {
        assert!(!zone_check(&recorded("c4133f6-seed13-key3.history"), 0));
        let clean = recorded("fix-seed31-key4.history");
        assert!(zone_check(&clean, 0));
        let mut r = R(0x5EED_0126);
        let (mut refused, mut passed) = (0, 0);
        for _ in 0..200 {
            let mut h = clean.clone();
            if !perturb(&mut r, &mut h) {
                continue;
            }
            let search = check_register_in_segments(&h, 0, BUDGET);
            assert!(!matches!(search, Err(CheckError::Unknown(_))));
            assert_eq!(zone_check(&h, 0), search.is_ok());
            if search.is_ok() {
                passed += 1;
            } else {
                refused += 1;
            }
        }
        assert!(refused > 50, "{refused} refused, {passed} passed");
    }
}

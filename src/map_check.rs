//! Checks of the shard map the meta group serves, for `jepsen --meta`
//! (`docs/jepsen.md`, "Meta mode"). No I/O here: the harness reads the map
//! and the shards' statuses, and these functions say what is wrong with
//! what it read.
//!
//! - [`epoch_regressions`]: a map read is linearizable, so a read that
//!   starts after another has been answered never sees an older epoch;
//! - [`EpochLog`]: one epoch names one map, and the shard-id allocator
//!   never hands an id out twice;
//! - [`layout_problems`]: the shards of one map do not overlap and together
//!   cover the key space;
//! - [`served_mismatch`]: a shard's leader serves the range and the replica
//!   set the map gives it;
//! - [`op_recorded`]: a change an admin reported done is in the map;
//! - [`final_read_problem`]: the value read through the final map is not
//!   older than an acknowledged write.

use crate::linearizability::{Event, Op};
use crate::replicated::{MapOp, ShardDesc, ShardMap, StatusInfo};
use std::collections::{BTreeMap, BTreeSet};

/// One answered read of the meta group's map: when it was sent and
/// answered (any clock shared by every reader, here microseconds from the
/// run's start) and the epoch of the map it returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MapRead {
    pub invoke: u64,
    pub respond: u64,
    pub epoch: u64,
}

/// Reads that returned an epoch below one a read answered before they were
/// sent had returned. Two reads that overlap in time may come back in
/// either order; a read sent after another's answer may not.
pub fn epoch_regressions(reads: &[MapRead]) -> Vec<String> {
    let mut by_invoke: Vec<&MapRead> = reads.iter().collect();
    by_invoke.sort_by_key(|r| r.invoke);
    let mut by_respond: Vec<&MapRead> = reads.iter().collect();
    by_respond.sort_by_key(|r| r.respond);
    let mut out = Vec::new();
    // The newest epoch among reads answered strictly before `r` was sent.
    let (mut done, mut newest): (usize, Option<&MapRead>) = (0, None);
    for r in by_invoke {
        while done < by_respond.len() && by_respond[done].respond < r.invoke {
            if newest.is_none_or(|n| by_respond[done].epoch > n.epoch) {
                newest = Some(by_respond[done]);
            }
            done += 1;
        }
        if let Some(n) = newest.filter(|n| r.epoch < n.epoch) {
            out.push(format!(
                "a map read sent at {} us returned epoch {}, after a read answered at {} us \
                 had returned epoch {}",
                r.invoke, r.epoch, n.respond, n.epoch
            ));
        }
    }
    out
}

/// What is wrong with one map's layout: shards out of order, overlapping,
/// leaving a gap, not reaching both ends of the key space, an id used
/// twice or not below the allocator, a replica set that is empty, repeats
/// a node or names an unknown one. Empty for a sound map.
pub fn layout_problems(m: &ShardMap) -> Vec<String> {
    let show = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
    let mut out = Vec::new();
    let e = m.epoch;
    let (Some(first), Some(last)) = (m.shards.first(), m.shards.last()) else {
        return vec![format!("epoch {e}: the map has no shards")];
    };
    if !first.start.is_empty() {
        out.push(format!(
            "epoch {e}: no shard covers the keys below {:?} (shard {} is first)",
            show(&first.start),
            first.id
        ));
    }
    if !last.end.is_empty() {
        out.push(format!(
            "epoch {e}: no shard covers the keys from {:?} up (shard {} is last)",
            show(&last.end),
            last.id
        ));
    }
    for w in m.shards.windows(2) {
        let (a, b) = (&w[0], &w[1]);
        if a.end.is_empty() || b.start < a.end {
            out.push(format!(
                "epoch {e}: shards {} and {} overlap ([{:?}, {:?}) and [{:?}, {:?}))",
                a.id,
                b.id,
                show(&a.start),
                show(&a.end),
                show(&b.start),
                show(&b.end)
            ));
        } else if b.start > a.end {
            out.push(format!(
                "epoch {e}: no shard covers [{:?}, {:?}) (between shards {} and {})",
                show(&a.end),
                show(&b.start),
                a.id,
                b.id
            ));
        }
    }
    let mut ids = BTreeSet::new();
    for d in &m.shards {
        if !d.end.is_empty() && d.start >= d.end {
            out.push(format!(
                "epoch {e}: shard {} has an empty range [{:?}, {:?})",
                d.id,
                show(&d.start),
                show(&d.end)
            ));
        }
        if !ids.insert(d.id) {
            out.push(format!("epoch {e}: shard id {} is in the map twice", d.id));
        }
        if d.id >= m.next_id {
            out.push(format!(
                "epoch {e}: shard id {} is not below the map's next id {}",
                d.id, m.next_id
            ));
        }
        let set: BTreeSet<u64> = d.replicas.iter().copied().collect();
        if set.is_empty() || set.len() != d.replicas.len() {
            out.push(format!(
                "epoch {e}: shard {} has replicas {:?}",
                d.id, d.replicas
            ));
        }
        if let Some(n) = set.iter().find(|n| !m.nodes.contains_key(n)) {
            out.push(format!(
                "epoch {e}: shard {} has a replica on node {n}, which the map does not know",
                d.id
            ));
        }
    }
    out
}

/// Every epoch a reader has seen, with the map it named.
#[derive(Default)]
pub struct EpochLog {
    /// Epoch -> (the map as JSON, its next shard id).
    seen: BTreeMap<u64, (String, u64)>,
    /// Other maps seen under an epoch, each reported once.
    others: BTreeSet<(u64, String)>,
}

impl EpochLog {
    /// Record one map a reader was given. Returns whether its epoch is new
    /// to the log, and what is wrong: another map was seen under this
    /// epoch (said once per such map, however often it is read), or the
    /// next shard id is below an older epoch's (or above a newer one's),
    /// so an id could be handed out twice.
    pub fn record(&mut self, m: &ShardMap) -> (bool, Vec<String>) {
        let json = serde_json::to_string(m).unwrap_or_default();
        let next = m.next_shard_id();
        if let Some((old, _)) = self.seen.get(&m.epoch) {
            let mut problems = Vec::new();
            if *old != json && self.others.insert((m.epoch, json.clone())) {
                problems.push(format!(
                    "epoch {} named two maps: {old} and {json}",
                    m.epoch
                ));
            }
            return (false, problems);
        }
        let mut problems = Vec::new();
        if let Some((e, (_, n))) = self.seen.range(..m.epoch).next_back() {
            if *n > next {
                problems.push(format!(
                    "the next shard id went back from {n} (epoch {e}) to {next} (epoch {})",
                    m.epoch
                ));
            }
        }
        if let Some((e, (_, n))) = self.seen.range(m.epoch + 1..).next() {
            if *n < next {
                problems.push(format!(
                    "the next shard id went back from {next} (epoch {}) to {n} (epoch {e})",
                    m.epoch
                ));
            }
        }
        self.seen.insert(m.epoch, (json, next));
        (true, problems)
    }

    /// Distinct epochs recorded.
    pub fn len(&self) -> usize {
        self.seen.len()
    }

    pub fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }

    /// The newest epoch recorded.
    pub fn newest(&self) -> Option<u64> {
        self.seen.keys().next_back().copied()
    }
}

/// How the status of shard `d`'s leader differs from what the map says of
/// it: its range, its voters (the map's replicas, in any order), a learner
/// the map does not have, or a merge still in progress. `None`: it serves
/// what the map says.
pub fn served_mismatch(d: &ShardDesc, s: &StatusInfo) -> Option<String> {
    let show = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
    if (&s.start, &s.end) != (&d.start, &d.end) {
        return Some(format!(
            "shard {} serves [{:?}, {:?}), the map says [{:?}, {:?})",
            d.id,
            show(&s.start),
            show(&s.end),
            show(&d.start),
            show(&d.end)
        ));
    }
    let voters: BTreeSet<u64> = s.voters.iter().copied().collect();
    let replicas: BTreeSet<u64> = d.replicas.iter().copied().collect();
    if voters != replicas || !s.learners.is_empty() {
        return Some(format!(
            "shard {} has voters {:?} and learners {:?}, the map says replicas {:?}",
            d.id, s.voters, s.learners, d.replicas
        ));
    }
    if s.frozen || s.merging {
        return Some(format!(
            "shard {} is {} with nothing pending in the map",
            d.id,
            if s.frozen { "frozen" } else { "merging" }
        ));
    }
    None
}

/// One step of a client's view of the map: `last` is the highest epoch
/// its map has had, `now` the epoch after its latest request. A client of
/// the meta group adopts a fetched map only if its epoch is higher, so its
/// epoch never goes down. Returns the problem if it did.
pub fn client_epoch_step(client: usize, last: &mut u64, now: u64) -> Option<String> {
    if now < *last {
        return Some(format!(
            "client {client}'s map went from epoch {last} back to epoch {now}"
        ));
    }
    *last = now;
    None
}

/// Whether map `m` records `op` as done and no longer pending: a split's
/// new shard is there and starts at the split key (whatever parent `op`
/// names: an admin reports the key and the new id only), a merge's right
/// shard is gone (ids are never reused; the left one may itself have been
/// merged away since), a move's replica is on the new node only.
pub fn op_recorded(m: &ShardMap, op: &MapOp) -> bool {
    let pending = match (&m.pending, op) {
        (
            Some(MapOp::Split {
                at: a,
                new_shard: n,
                ..
            }),
            MapOp::Split { at, new_shard, .. },
        ) => a == at && n == new_shard,
        (p, op) => p.as_ref() == Some(op),
    };
    if pending {
        return false;
    }
    match op {
        MapOp::Split { at, new_shard, .. } => m.get(*new_shard).is_some_and(|d| d.start == *at),
        MapOp::Merge { right, .. } => m.get(*right).is_none(),
        MapOp::Move { shard, from, to } => m
            .get(*shard)
            .is_some_and(|d| d.replicas.contains(to) && !d.replicas.contains(from)),
    }
}

/// What is wrong with `read`, the value of one register read after every
/// client had stopped (0: absent), given that register's history: the
/// value was never written, or an acknowledged write is lost (the register
/// is absent, or holds a value whose write was acknowledged before a later
/// acknowledged write was sent). `None`: the read is one a correct store
/// could give. A write with no answer may have taken effect at any time
/// after it was sent, so its value is never called stale.
pub fn final_read_problem(events: &[Event], read: u64) -> Option<String> {
    let writes = || {
        events.iter().filter_map(|e| match e.op {
            Op::Write(v) => Some((v, e)),
            Op::Read => None,
        })
    };
    if read == 0 {
        return writes().find(|(_, e)| e.respond.is_some()).map(|(v, _)| {
            format!("the register is absent, but the write of {v} was acknowledged")
        });
    }
    let Some((_, w)) = writes().find(|(v, _)| *v == read) else {
        return Some(format!("the register holds {read}, which no client wrote"));
    };
    let done = w.respond?;
    writes()
        .find(|(_, e)| e.respond.is_some() && e.invoke > done)
        .map(|(v, e)| {
            format!(
                "the register holds {read}, whose write was acknowledged at {done} us, but the \
                 write of {v} was sent at {} us and acknowledged",
                e.invoke
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_clients_epoch_may_stay_or_rise_but_not_fall() {
        let mut last = 0;
        for now in [1, 1, 3, 3, 7] {
            assert_eq!(client_epoch_step(2, &mut last, now), None);
            assert_eq!(last, now);
        }
        let problem = client_epoch_step(2, &mut last, 6).unwrap();
        assert!(problem.contains("client 2") && problem.contains("from epoch 7 back to epoch 6"));
        // The highest epoch stays the mark: 6 again is still a step back.
        assert_eq!(last, 7);
        assert!(client_epoch_step(2, &mut last, 6).is_some());
        assert_eq!(client_epoch_step(2, &mut last, 7), None);
    }

    fn read(invoke: u64, respond: u64, epoch: u64) -> MapRead {
        MapRead {
            invoke,
            respond,
            epoch,
        }
    }

    fn nodes() -> BTreeMap<u64, String> {
        (1..=3u64)
            .map(|i| (i, format!("127.0.0.1:{}", 12000 + i * 1000)))
            .collect()
    }

    /// Shards `[, b)`, `[b, d)`, `[d, )` with ids 0, 2, 1.
    fn three_shards() -> ShardMap {
        let mut m = ShardMap::single(nodes());
        m.apply_split(0, b"d", 1);
        m.apply_split(0, b"b", 2);
        m
    }

    #[test]
    fn epochs_in_real_time_order_pass() {
        // Overlapping reads may come back in either order.
        let reads = [
            read(0, 10, 1),
            read(5, 30, 3),
            read(6, 20, 2),
            read(31, 40, 3),
            read(41, 50, 4),
        ];
        assert_eq!(epoch_regressions(&reads), Vec::<String>::new());
        assert_eq!(epoch_regressions(&[]), Vec::<String>::new());
    }

    #[test]
    fn a_read_sent_after_a_newer_answer_is_a_regression() {
        // Answered at 20 with epoch 3; a read sent at 21 returns 2.
        let reads = [read(0, 20, 3), read(21, 30, 2), read(31, 40, 3)];
        let got = epoch_regressions(&reads);
        assert_eq!(got.len(), 1, "{got:?}");
        assert!(got[0].contains("returned epoch 2") && got[0].contains("epoch 3"));
        // Given in another order, and by another reader: the same.
        let reads = [read(21, 30, 2), read(31, 40, 3), read(0, 20, 3)];
        assert_eq!(epoch_regressions(&reads).len(), 1);
        // Sent at the instant of the answer: concurrent, not after.
        assert!(epoch_regressions(&[read(0, 20, 3), read(20, 30, 2)]).is_empty());
        // The newest answered epoch counts, not the latest answered read.
        let reads = [read(0, 10, 5), read(0, 12, 4), read(13, 20, 4)];
        assert_eq!(epoch_regressions(&reads).len(), 1);
    }

    #[test]
    fn a_sound_layout_has_no_problems() {
        assert_eq!(
            layout_problems(&ShardMap::single(nodes())),
            Vec::<String>::new()
        );
        assert_eq!(layout_problems(&three_shards()), Vec::<String>::new());
    }

    #[test]
    fn layout_problems_are_each_named() {
        let has = |m: &ShardMap, what: &str| {
            let p = layout_problems(m);
            assert!(p.iter().any(|s| s.contains(what)), "{what}: {p:?}");
        };
        let mut m = three_shards();
        m.shards[1].start = b"a".to_vec(); // [, b) and [a, d)
        has(&m, "overlap");
        let mut m = three_shards();
        m.shards[1].start = b"c".to_vec(); // nothing covers [b, c)
        has(&m, "no shard covers [\"b\", \"c\")");
        let mut m = three_shards();
        m.shards[0].start = b"a".to_vec();
        has(&m, "below \"a\"");
        let mut m = three_shards();
        m.shards[2].end = b"x".to_vec();
        has(&m, "from \"x\" up");
        let mut m = three_shards();
        m.shards[0].end = Vec::new(); // the first shard runs to the end
        has(&m, "overlap");
        let mut m = three_shards();
        m.shards.swap(0, 1); // out of order
        has(&m, "overlap");
        let mut m = three_shards();
        m.shards[2].id = 0;
        has(&m, "twice");
        let mut m = three_shards();
        m.next_id = 2; // shard 2 is in the map
        has(&m, "not below the map's next id");
        let mut m = three_shards();
        m.shards[1].replicas = vec![];
        has(&m, "has replicas []");
        let mut m = three_shards();
        m.shards[1].replicas = vec![1, 1, 2];
        has(&m, "has replicas [1, 1, 2]");
        let mut m = three_shards();
        m.shards[1].replicas = vec![1, 2, 9];
        has(&m, "node 9");
        let mut m = three_shards();
        m.shards.clear();
        has(&m, "no shards");
        let mut m = three_shards();
        m.shards[1].end = b"b".to_vec(); // [b, b), then a gap to d
        has(&m, "empty range");
    }

    #[test]
    fn one_epoch_names_one_map_and_ids_never_go_back() {
        let mut log = EpochLog::default();
        assert!(log.is_empty());
        let a = ShardMap::single(nodes());
        assert_eq!(log.record(&a), (true, vec![]));
        assert_eq!(log.record(&a), (false, vec![]));
        // The same epoch with another map.
        let mut b = a.clone();
        b.pending = Some(MapOp::Merge { left: 0, right: 1 });
        let (new, problems) = log.record(&b);
        assert!(!new);
        assert!(problems[0].contains("named two maps"), "{problems:?}");
        // Said once, however often that map is read again; the first map
        // read again is no problem; a third map is.
        assert_eq!(log.record(&b), (false, vec![]));
        assert_eq!(log.record(&a), (false, vec![]));
        let mut third = a.clone();
        third.pending = Some(MapOp::Merge { left: 0, right: 2 });
        assert_eq!(log.record(&third).1.len(), 1);
        // A newer epoch whose allocator is behind an older one's.
        let mut c = three_shards(); // next id 3
        c.epoch = 5;
        assert_eq!(log.record(&c), (true, vec![]));
        let mut d = ShardMap::single(nodes()); // next id 1
        d.epoch = 7;
        let (_, problems) = log.record(&d);
        assert!(problems[0].contains("went back from 3"), "{problems:?}");
        // And an older epoch, seen late, whose allocator is ahead.
        let mut log = EpochLog::default();
        log.record(&a);
        let mut late = three_shards();
        late.epoch = 0;
        let (_, problems) = log.record(&late);
        assert!(problems[0].contains("went back from 3"), "{problems:?}");
        assert_eq!((log.len(), log.newest()), (2, Some(1)));
    }

    fn status(d: &ShardDesc) -> StatusInfo {
        StatusInfo {
            shard: d.id,
            id: 1,
            term: 2,
            leader: 1,
            is_leader: true,
            applied: 9,
            commit: 9,
            voters: d.replicas.iter().rev().copied().collect(),
            learners: vec![],
            progress: vec![],
            start: d.start.clone(),
            end: d.end.clone(),
            approx_bytes: 0,
            split_key: vec![],
            frozen: false,
            merging: false,
            reads: Default::default(),
            cluster: 0,
        }
    }

    #[test]
    fn a_leader_must_serve_the_maps_range_and_replicas() {
        let m = three_shards();
        let d = &m.shards[1];
        assert_eq!(served_mismatch(d, &status(d)), None);
        let mut s = status(d);
        s.end = b"c".to_vec();
        assert!(served_mismatch(d, &s).unwrap().contains("serves"));
        let mut s = status(d);
        s.start = Vec::new();
        assert!(served_mismatch(d, &s).unwrap().contains("serves"));
        let mut s = status(d);
        s.voters = vec![1, 2];
        assert!(served_mismatch(d, &s).unwrap().contains("voters"));
        let mut s = status(d);
        s.learners = vec![4];
        assert!(served_mismatch(d, &s).unwrap().contains("learners [4]"));
        let mut s = status(d);
        s.frozen = true;
        assert!(served_mismatch(d, &s).unwrap().contains("frozen"));
        let mut s = status(d);
        s.merging = true;
        assert!(served_mismatch(d, &s).unwrap().contains("merging"));
    }

    #[test]
    fn a_recorded_change_is_in_the_map_and_not_pending() {
        let m = three_shards();
        let split = MapOp::Split {
            shard: 0,
            at: b"b".to_vec(),
            new_shard: 2,
        };
        assert!(op_recorded(&m, &split));
        // The id is there but starts elsewhere; the id is not there.
        let other = MapOp::Split {
            shard: 0,
            at: b"c".to_vec(),
            new_shard: 2,
        };
        assert!(!op_recorded(&m, &other));
        let absent = MapOp::Split {
            shard: 0,
            at: b"b".to_vec(),
            new_shard: 7,
        };
        assert!(!op_recorded(&m, &absent));
        // Recorded in the layout but still claimed: not done, whatever
        // parent the claim names.
        let mut pending = m.clone();
        pending.pending = Some(split.clone());
        assert!(!op_recorded(&pending, &split));
        let from_another_parent = MapOp::Split {
            shard: 5,
            at: b"b".to_vec(),
            new_shard: 2,
        };
        assert!(!op_recorded(&pending, &from_another_parent));
        assert!(op_recorded(&m, &from_another_parent));
        // Another step pending does not undo this one.
        pending.pending = Some(MapOp::Merge { left: 2, right: 1 });
        assert!(op_recorded(&pending, &split));
        // A merge: the right shard gone, also once the left one has been
        // merged away in turn; not while it is still claimed.
        let merge = MapOp::Merge { left: 0, right: 2 };
        assert!(!op_recorded(&m, &merge));
        let mut merged = m.clone();
        merged.apply_merge(0, 2);
        assert!(op_recorded(&merged, &merge));
        assert!(op_recorded(&merged, &MapOp::Merge { left: 9, right: 2 }));
        merged.pending = Some(merge.clone());
        assert!(!op_recorded(&merged, &merge));
        let mv = MapOp::Move {
            shard: 1,
            from: 3,
            to: 4,
        };
        assert!(!op_recorded(&m, &mv));
        let mut moved = m.clone();
        moved.move_replica(1, 3, 4);
        assert!(op_recorded(&moved, &mv));
    }

    fn write(v: u64, invoke: u64, respond: Option<u64>) -> Event {
        Event {
            op: Op::Write(v),
            invoke,
            respond,
            result: None,
        }
    }

    #[test]
    fn the_final_read_must_not_lose_an_acknowledged_write() {
        let h = [
            write(1, 0, Some(10)),
            write(2, 20, Some(30)),
            write(3, 25, None),
            Event {
                op: Op::Read,
                invoke: 40,
                respond: Some(50),
                result: Some(2),
            },
        ];
        // The last acknowledged write, or the one with no answer.
        assert_eq!(final_read_problem(&h, 2), None);
        assert_eq!(final_read_problem(&h, 3), None);
        // Write 1 was acknowledged before write 2 was sent.
        assert!(final_read_problem(&h, 1).unwrap().contains("write of 2"));
        assert!(final_read_problem(&h, 0).unwrap().contains("absent"));
        assert!(final_read_problem(&h, 9).unwrap().contains("no client"));
        // A later write that nobody acknowledged may not have happened:
        // it does not make an acknowledged value stale.
        let later = [write(1, 0, Some(10)), write(2, 20, None)];
        assert_eq!(final_read_problem(&later, 1), None);
        assert_eq!(final_read_problem(&later, 2), None);
        // Overlapping acknowledged writes: either may be last.
        let h = [write(1, 0, Some(10)), write(2, 5, Some(8))];
        assert_eq!(final_read_problem(&h, 1), None);
        assert_eq!(final_read_problem(&h, 2), None);
        // Nothing acknowledged: absent is fine, and so is the unanswered
        // write's value.
        let h = [write(1, 0, None)];
        assert_eq!(final_read_problem(&h, 0), None);
        assert_eq!(final_read_problem(&h, 1), None);
        assert_eq!(final_read_problem(&[], 0), None);
    }
}

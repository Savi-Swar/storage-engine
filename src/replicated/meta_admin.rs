//! The placement driver with its shard map in the meta group instead of a
//! file: [`Admin`]'s operations, with every map change a compare-and-set
//! (`MetaClient::cas`) from the epoch just read. See `docs/sharding.md`,
//! "Meta group".
//!
//! A conflict is never overwritten: the map is read again and the step is
//! planned again from it, which may give a different step or refuse it.
//!
//! A structural change (split, merge, replica move) touches the cluster as
//! well as the map, so it is claimed in the map before the cluster is
//! touched, and recorded after:
//!
//! 1. `begin`: wait until no change is pending, plan the step on the latest
//!    map, and CAS that map with the step as `pending`. Of two admins that
//!    read the same epoch, one wins; the other re-reads, sees the pending
//!    step, waits for it to finish, and plans again on the result. A split
//!    takes its new shard id from the map it claimed, so two admins never
//!    use one id.
//! 2. `run`: carry the step out on the cluster with [`Admin`], from the
//!    claimed map. The map's ranges and replica sets are still those from
//!    before the step, as a map file's are while the file-based admin works.
//! 3. `finish`: apply the step to the latest map (another admin may have
//!    added a node meanwhile), clear `pending`, CAS; a conflict re-reads.
//!
//! An admin that stops between 1 and 3 leaves the step pending: other
//! structural changes wait for it and then give up, naming it. `rkv resume
//! --meta` carries it out (re-running the cluster side, as for a re-run with
//! a map file) and records it. A re-run after the step finished is accepted,
//! but two runners of one step at once are not idempotent on the cluster:
//! a merge's second `MergeEnd` is refused once the first has applied. So a
//! runner whose cluster step fails asks the map: if another runner recorded
//! the step, it returns `Ok`; if the step was abandoned or replaced, it
//! says which; if it is still pending after `admin_timeout`, it stays
//! pending. Changes that only touch the map (`add_node`) never wait.

use super::admin::{Admin, Move, TickReport};
use super::client::ClientError;
use super::meta::{CasError, MetaClient};
use super::shard::{MapOp, ShardMap};
use crate::raft::NodeId;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub struct MetaAdmin {
    pub meta: MetaClient,
    /// The data cluster's id (0: unchecked), as [`Admin::cluster`].
    pub cluster: u64,
    /// How long to wait for another admin's pending change, and to keep
    /// retrying while the map keeps changing under a CAS.
    pub timeout: Duration,
    /// [`Admin::timeout`] for the cluster side of each step.
    pub admin_timeout: Duration,
    /// CAS conflicts this admin has met (each one re-read the map).
    pub conflicts: u64,
    /// Other admins' pending changes this admin has waited for.
    pub waits: u64,
    /// For tests: called when this admin has claimed a step (it is pending
    /// in the map, not yet run on the cluster), when it starts waiting for
    /// another admin's pending step, and when a step it ran failed on the
    /// cluster and it starts reading the map for what became of it. A test
    /// can hold one admin's claim until another has met it, or act on the
    /// map once an admin is waiting, so what it asserts does not rest on
    /// timing.
    #[doc(hidden)]
    pub on_step: Option<Arc<StepHook>>,
}

/// What [`MetaAdmin::on_step`] is called with.
#[doc(hidden)]
#[derive(Debug)]
pub enum StepEvent<'a> {
    /// This admin's claim of the step was installed.
    Claimed(&'a MapOp),
    /// This admin found the step pending and waits for it.
    Waiting(&'a MapOp),
    /// This admin's run of the step failed on the cluster; it now waits for
    /// the map to say whether the step was recorded, abandoned or replaced.
    Judging(&'a MapOp),
}

#[doc(hidden)]
pub type StepHook = dyn Fn(StepEvent<'_>) + Send + Sync;

fn err(s: impl Into<String>) -> ClientError {
    ClientError::Rejected(s.into())
}

/// What [`MetaAdmin::resume`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resumed {
    /// No change was pending.
    Nothing,
    /// The pending step is done and recorded (by this admin, or by another
    /// that ran it at the same time).
    Finished(MapOp),
    /// The pending step was dropped from the map.
    Abandoned(MapOp),
    /// The step read as pending was no longer pending when it was to be
    /// dropped (finished or dropped meanwhile; `now` is what is pending
    /// now). Nothing was changed.
    Gone { op: MapOp, now: Option<MapOp> },
}

/// Whether `m` records `op`, claimed in `claimed`, as done. Ids alone are
/// not enough: after a step is abandoned, a later step can reuse its new
/// shard id (a split) or retire its shard another way (a merge).
fn recorded(m: &ShardMap, claimed: &ShardMap, op: &MapOp) -> bool {
    match op {
        MapOp::Split { new_shard, at, .. } => m.get(*new_shard).is_some_and(|d| d.start == *at),
        MapOp::Merge { left, right } => {
            let Some(r) = claimed.get(*right) else {
                return false;
            };
            m.get(*right).is_none() && m.get(*left).is_some_and(|l| l.end == r.end)
        }
        MapOp::Move { shard, from, to } => m
            .get(*shard)
            .is_some_and(|d| d.replicas.contains(to) && !d.replicas.contains(from)),
    }
}

impl MetaAdmin {
    /// An admin whose map lives in the meta group at `addrs`, acting on the
    /// data cluster `cluster` (the meta group's replicas are checked
    /// against the same id).
    pub fn new(addrs: Vec<String>, cluster: u64) -> MetaAdmin {
        let mut meta = MetaClient::new(addrs);
        meta.client.cluster = cluster;
        meta.client.timeout = Duration::from_secs(20);
        MetaAdmin {
            meta,
            cluster,
            timeout: Duration::from_secs(60),
            admin_timeout: Duration::from_secs(20),
            conflicts: 0,
            waits: 0,
            on_step: None,
        }
    }

    /// The meta group's map, read linearizably.
    pub fn map(&mut self) -> Result<ShardMap, ClientError> {
        self.meta.get()?.ok_or_else(|| {
            err("the meta group holds no shard map yet: run `rkv init-map --meta ...`")
        })
    }

    /// Install the first map: one shard over the key space on `nodes`.
    /// Refused if the meta group holds a map already, whatever it is.
    pub fn init(&mut self, nodes: BTreeMap<NodeId, String>) -> Result<ShardMap, ClientError> {
        let m = ShardMap::single(nodes);
        match self.meta.cas(0, &m) {
            Ok(()) => Ok(m),
            Err(CasError::Conflict { current }) => Err(err(format!(
                "the meta group already holds a shard map (epoch {current}); it is not replaced"
            ))),
            Err(CasError::Client(e)) => Err(e),
        }
    }

    fn admin(&self, map: ShardMap) -> Admin {
        let mut a = Admin::new(map);
        a.cluster = self.cluster;
        a.timeout = self.admin_timeout;
        a
    }

    /// Install `edit`'s change to the latest map. `edit` returns `false`
    /// for "nothing to change". On a conflict the map is read again and
    /// `edit` runs again on it: nothing read before the conflict is reused.
    fn update(
        &mut self,
        mut edit: impl FnMut(&mut ShardMap) -> Result<bool, ClientError>,
    ) -> Result<ShardMap, ClientError> {
        let deadline = Instant::now() + self.timeout;
        loop {
            let m = self.map()?;
            let mut n = m.clone();
            if !edit(&mut n)? {
                return Ok(m);
            }
            n.epoch = m.epoch + 1;
            match self.meta.cas(m.epoch, &n) {
                Ok(()) => return Ok(n),
                Err(CasError::Conflict { .. }) => self.conflicts += 1,
                Err(CasError::Client(e)) => return Err(e),
            }
            if Instant::now() > deadline {
                return Err(ClientError::Unavailable(
                    "the shard map kept changing under each update".into(),
                ));
            }
        }
    }

    /// Step 1: claim a structural change. Waits while another is pending,
    /// then plans on the latest map and installs it with the plan pending.
    /// A conflict re-reads and plans again. `None`: `plan` found nothing
    /// to do. Returns the map as claimed, and the step.
    fn begin(
        &mut self,
        mut plan: impl FnMut(&ShardMap) -> Result<Option<MapOp>, ClientError>,
    ) -> Result<Option<(ShardMap, MapOp)>, ClientError> {
        let mut deadline = Instant::now() + self.timeout;
        let mut waiting_on: Option<MapOp> = None;
        loop {
            let m = self.map()?;
            if let Some(p) = &m.pending {
                // Each new pending step gets the full wait.
                if waiting_on.as_ref() != Some(p) {
                    self.waits += 1;
                    waiting_on = Some(p.clone());
                    deadline = Instant::now() + self.timeout;
                    if let Some(f) = &self.on_step {
                        f(StepEvent::Waiting(p));
                    }
                }
                if Instant::now() > deadline {
                    return Err(ClientError::Unavailable(format!(
                        "another change is pending in the shard map ({p:?}) and did not \
                         finish in {:?}; if the admin running it is gone, finish it with \
                         `rkv resume --meta ...`",
                        self.timeout
                    )));
                }
                std::thread::sleep(Duration::from_millis(50));
                continue;
            }
            let Some(op) = plan(&m)? else {
                return Ok(None);
            };
            let mut n = m.clone();
            n.pending = Some(op.clone());
            n.epoch = m.epoch + 1;
            match self.meta.cas(m.epoch, &n) {
                Ok(()) => {
                    if let Some(f) = &self.on_step {
                        f(StepEvent::Claimed(&op));
                    }
                    return Ok(Some((n, op)));
                }
                Err(CasError::Conflict { .. }) => self.conflicts += 1,
                Err(CasError::Client(e)) => return Err(e),
            }
            // Counted from the start of the latest wait, if any.
            if Instant::now() > deadline {
                return Err(ClientError::Unavailable(
                    "the shard map kept changing under each claim".into(),
                ));
            }
        }
    }

    /// Step 2: carry `op` out on the cluster, from the map it was claimed
    /// in (ranges and replicas as before the step).
    fn run(&self, claimed: &ShardMap, op: &MapOp) -> Result<(), ClientError> {
        let mut a = self.admin(claimed.clone());
        match op {
            MapOp::Split {
                shard,
                at,
                new_shard,
            } => a.split_at(*shard, at, *new_shard),
            MapOp::Merge { left, right } => {
                let r = a.merge(*left)?;
                if r != *right {
                    return Err(err(format!(
                        "merged shard {r} into {left}, but the claim was for shard {right}"
                    )));
                }
                Ok(())
            }
            MapOp::Move { shard, from, to } => a.move_replica(*shard, *from, *to),
        }
    }

    /// Step 3: record `op` in the latest map and clear it as pending.
    fn finish(&mut self, claimed: &ShardMap, op: &MapOp) -> Result<ShardMap, ClientError> {
        self.update(|m| match &m.pending {
            Some(p) if p == op => {
                m.apply_op(op);
                m.pending = None;
                Ok(true)
            }
            // Recorded already (a `resume` finished it meanwhile).
            None if recorded(m, claimed, op) => Ok(false),
            other => Err(err(format!(
                "finishing {op:?}: the map's pending change is now {other:?}"
            ))),
        })
    }

    /// Steps 2 and 3. A failure leaves the step pending, for `resume`.
    ///
    /// Two runners of one step (two `resume`s at once) can make each
    /// other's cluster requests fail: a merge's `MergeEnd` is refused once
    /// the other runner's has applied. So a cluster failure is judged by the
    /// map: while the step is still pending, wait (up to `admin_timeout`)
    /// for another runner to record it, and return `Ok` if one does.
    fn carry_out(&mut self, claimed: ShardMap, op: MapOp) -> Result<ShardMap, ClientError> {
        let e = match self.run(&claimed, &op) {
            Ok(()) => return self.finish(&claimed, &op),
            Err(e) => e,
        };
        if let Some(f) = &self.on_step {
            f(StepEvent::Judging(&op));
        }
        let deadline = Instant::now() + self.admin_timeout;
        loop {
            let m = self.map()?;
            match &m.pending {
                None if recorded(&m, &claimed, &op) => return Ok(m),
                None => {
                    return Err(err(format!(
                        "{op:?} failed on the cluster: {e}; it was abandoned meanwhile (the \
                         map's pending change is now None) and is not recorded"
                    )))
                }
                Some(p) if *p != op => {
                    return Err(err(format!(
                        "{op:?} failed on the cluster: {e}; it is not recorded: the map's \
                         pending change is now {:?}",
                        m.pending
                    )))
                }
                Some(_) => {}
            }
            if Instant::now() > deadline {
                return Err(err(format!(
                    "{op:?} failed on the cluster: {e}; it stays pending in the shard map: \
                     run `rkv resume --meta ...` to finish it"
                )));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Record a new node (started with `server --join`). Idempotent; a
    /// node already known at another address is refused.
    pub fn add_node(&mut self, id: NodeId, base: &str) -> Result<ShardMap, ClientError> {
        self.update(|m| match m.nodes.get(&id) {
            Some(b) if b == base => Ok(false),
            Some(b) => Err(err(format!("node {id} is already in the map at {b}"))),
            None => {
                m.nodes.insert(id, base.to_string());
                Ok(true)
            }
        })
    }

    /// Split the shard owning `at` there; returns the new shard's id. A
    /// key that already starts a shard (another admin split there first)
    /// is refused.
    pub fn split(&mut self, at: &[u8]) -> Result<u64, ClientError> {
        let (claimed, op) = self
            .begin(|m| {
                let d = m
                    .locate(at)
                    .ok_or_else(|| err("key not covered by the map"))?;
                if d.start == at {
                    return Err(err(format!(
                        "{} already starts shard {}",
                        String::from_utf8_lossy(at),
                        d.id
                    )));
                }
                Ok(Some(MapOp::Split {
                    shard: d.id,
                    at: at.to_vec(),
                    new_shard: m.next_shard_id(),
                }))
            })?
            .ok_or_else(|| err("nothing to split"))?;
        let MapOp::Split { new_shard, .. } = op else {
            unreachable!()
        };
        self.carry_out(claimed, op)?;
        Ok(new_shard)
    }

    /// Split every shard whose leader reports more than `max_bytes`, at its
    /// middle key. Returns `(old, new)` ids. A shard another admin changed
    /// in the meantime (gone, or the key now starts a shard) is skipped.
    pub fn split_large(&mut self, max_bytes: u64) -> Result<Vec<(u64, u64)>, ClientError> {
        let mut out = Vec::new();
        let ids: Vec<u64> = self.map()?.shards.iter().map(|s| s.id).collect();
        for id in ids {
            let m = self.map()?;
            if m.get(id).is_none() {
                continue; // merged away by another admin
            }
            let (_, s) = self.admin(m).leader(id)?;
            if s.approx_bytes <= max_bytes || s.split_key.is_empty() || s.frozen || s.merging {
                continue;
            }
            let key = s.split_key;
            let claimed = self.begin(|m| {
                Ok(m.get(id)
                    .filter(|d| d.contains(&key) && d.start != key)
                    .map(|_| MapOp::Split {
                        shard: id,
                        at: key.clone(),
                        new_shard: m.next_shard_id(),
                    }))
            })?;
            if let Some((claimed, op)) = claimed {
                let MapOp::Split { new_shard, .. } = op else {
                    unreachable!()
                };
                self.carry_out(claimed, op)?;
                out.push((id, new_shard));
            }
        }
        Ok(out)
    }

    /// Fold the shard to the right of `left` into it; returns its id. The
    /// right neighbour is the one in the map when this is called: if
    /// another admin changes it meanwhile (merges it away, or splits
    /// `left`), this is refused rather than merging a different shard.
    pub fn merge(&mut self, left: u64) -> Result<u64, ClientError> {
        let neighbour = |m: &ShardMap| -> Result<u64, ClientError> {
            let l = m.get(left).ok_or_else(|| err(format!("no shard {left}")))?;
            if l.end.is_empty() {
                return Err(err("shard has no right neighbour"));
            }
            Ok(m.shards
                .iter()
                .find(|s| s.start == l.end)
                .ok_or_else(|| err("right neighbour not in the map"))?
                .id)
        };
        let asked = neighbour(&self.map()?)?;
        let (claimed, op) = self
            .begin(|m| {
                let right = neighbour(m)?;
                if right != asked {
                    return Err(err(format!(
                        "shard {left}'s right neighbour changed from shard {asked} to shard \
                         {right} meanwhile; not merged"
                    )));
                }
                Ok(Some(MapOp::Merge { left, right }))
            })?
            .ok_or_else(|| err("nothing to merge"))?;
        self.carry_out(claimed, op)?;
        Ok(asked)
    }

    /// Move `shard`'s replica on `from` to `to`.
    pub fn move_replica(
        &mut self,
        shard: u64,
        from: NodeId,
        to: NodeId,
    ) -> Result<(), ClientError> {
        let (claimed, op) = self
            .begin(|m| {
                let d = m
                    .get(shard)
                    .ok_or_else(|| err(format!("no shard {shard}")))?;
                if !d.replicas.contains(&from) {
                    return Err(err(format!("shard {shard} has no replica on node {from}")));
                }
                if d.replicas.contains(&to) {
                    return Err(err(format!(
                        "shard {shard} has a replica on node {to} already"
                    )));
                }
                if !m.nodes.contains_key(&to) {
                    return Err(err(format!("unknown node {to}")));
                }
                Ok(Some(MapOp::Move { shard, from, to }))
            })?
            .ok_or_else(|| err("nothing to move"))?;
        self.carry_out(claimed, op)?;
        Ok(())
    }

    /// Move replicas until every node holds within one of every other.
    /// Each move is planned on the latest map ([`Admin::plan_move`]). A
    /// move planned again after it was done, or more moves than the map
    /// has replicas, stops the run with an error instead of looping.
    pub fn rebalance(&mut self) -> Result<Vec<Move>, ClientError> {
        let mut done: Vec<Move> = Vec::new();
        while let Some((claimed, op)) = self.begin(|m| {
            Ok(
                next_rebalance_move(m, &done)?.map(|Move { shard, from, to }| MapOp::Move {
                    shard,
                    from,
                    to,
                }),
            )
        })? {
            let MapOp::Move { shard, from, to } = op else {
                unreachable!()
            };
            self.carry_out(claimed, op)?;
            done.push(Move { shard, from, to });
        }
        Ok(done)
    }

    /// Merge the first adjacent pair whose combined size is under
    /// `min_bytes`, as [`Admin::merge_small`].
    pub fn merge_small(&mut self, min_bytes: u64) -> Result<Option<(u64, u64)>, ClientError> {
        let m = self.map()?;
        let a = self.admin(m);
        let ids: Vec<u64> = a.map.shards.iter().map(|s| s.id).collect();
        let mut sizes = Vec::with_capacity(ids.len());
        for id in &ids {
            let (_, s) = a.leader(*id)?;
            sizes.push((s.approx_bytes, s.frozen || s.merging));
        }
        for i in 1..ids.len() {
            let ((x, busy_x), (y, busy_y)) = (sizes[i - 1], sizes[i]);
            if !busy_x && !busy_y && x + y < min_bytes {
                let right = self.merge(ids[i - 1])?;
                return Ok(Some((ids[i - 1], right)));
            }
        }
        Ok(None)
    }

    /// One round of automatic placement, as [`Admin::tick`].
    pub fn tick(&mut self, max_bytes: u64, min_bytes: u64) -> Result<TickReport, ClientError> {
        if min_bytes.saturating_mul(2) > max_bytes {
            return Err(err("min_bytes must be at most half of max_bytes"));
        }
        let splits = self.split_large(max_bytes)?;
        let merges = self.merge_small(min_bytes)?.into_iter().collect();
        let moves = self.rebalance()?;
        Ok(TickReport {
            splits,
            merges,
            moves,
        })
    }

    /// Finish the pending change an admin left behind (it stopped, or its
    /// cluster side failed), or with `abandon`, drop it from the map
    /// without touching the cluster: only for a step known not to have
    /// started there, or repaired by hand. Returns the step, if any.
    pub fn resume(&mut self, abandon: bool) -> Result<Resumed, ClientError> {
        let m = self.map()?;
        let Some(op) = m.pending.clone() else {
            return Ok(Resumed::Nothing);
        };
        if !abandon {
            self.carry_out(m, op.clone())?;
            return Ok(Resumed::Finished(op));
        }
        let mut dropped = false;
        let now = self.update(|n| {
            dropped = n.pending.as_ref() == Some(&op);
            if dropped {
                n.pending = None;
            }
            Ok(dropped)
        })?;
        Ok(if dropped {
            Resumed::Abandoned(op)
        } else {
            Resumed::Gone {
                op,
                now: now.pending,
            }
        })
    }
}

/// The next move of a rebalance run that has made the moves in `done`,
/// planned on the latest map `m`; `None` once it is balanced. A run that
/// does not settle stops with an error instead of looping: a move planned
/// again after it was done (the map did not take it), or more moves than
/// the map has replicas.
fn next_rebalance_move(m: &ShardMap, done: &[Move]) -> Result<Option<Move>, ClientError> {
    let Some(mv) = Admin::new(m.clone()).plan_move() else {
        return Ok(None);
    };
    if done.contains(&mv) {
        return Err(err(format!(
            "rebalance made no progress: {mv:?} was planned again after it was done"
        )));
    }
    let replicas: usize = m.shards.iter().map(|s| s.replicas.len()).sum();
    if done.len() >= replicas {
        return Err(err(format!(
            "rebalance did not settle after {} moves",
            done.len()
        )));
    }
    Ok(Some(mv))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes() -> BTreeMap<NodeId, String> {
        (1..=3)
            .map(|i| (i, format!("127.0.0.1:{}", 7000 + i)))
            .collect()
    }

    #[test]
    fn a_split_is_recorded_only_with_its_own_start_key() {
        let claimed = ShardMap::single(nodes());
        let op = MapOp::Split {
            shard: 0,
            at: b"m".to_vec(),
            new_shard: 1,
        };
        let mut done = claimed.clone();
        done.apply_op(&op);
        assert!(recorded(&done, &claimed, &op));
        assert!(!recorded(&claimed, &claimed, &op));
        // Abandoned, and a later split took its id at another key.
        let mut reused = claimed.clone();
        reused.apply_split(0, b"t", 1);
        assert!(!recorded(&reused, &claimed, &op));
    }

    #[test]
    fn a_merge_is_recorded_only_when_its_left_shard_took_the_right_range() {
        let mut claimed = ShardMap::single(nodes());
        claimed.apply_split(0, b"m", 1);
        let op = MapOp::Merge { left: 0, right: 1 };
        let mut done = claimed.clone();
        done.apply_op(&op);
        assert!(recorded(&done, &claimed, &op));
        assert!(!recorded(&claimed, &claimed, &op));
        // Abandoned; then shard 0 was split at "f" and shard 1 merged into
        // that new neighbour (2) instead: 1 is gone, 0 did not absorb it.
        let mut elsewhere = claimed.clone();
        elsewhere.apply_split(0, b"f", 2);
        elsewhere.apply_merge(2, 1);
        assert!(elsewhere.get(1).is_none());
        assert!(!recorded(&elsewhere, &claimed, &op));
    }

    #[test]
    fn a_move_is_recorded_when_the_replica_is_on_its_destination() {
        let mut claimed = ShardMap::single(nodes());
        claimed.nodes.insert(4, "127.0.0.1:7004".into());
        let op = MapOp::Move {
            shard: 0,
            from: 3,
            to: 4,
        };
        let mut done = claimed.clone();
        done.apply_op(&op);
        assert!(recorded(&done, &claimed, &op));
        assert!(!recorded(&claimed, &claimed, &op));
    }

    /// Three shards on nodes 1 to 3 and an empty node 4: unbalanced.
    fn unbalanced() -> ShardMap {
        let mut m = ShardMap::single(nodes());
        m.apply_split(0, b"h", 1);
        m.apply_split(1, b"p", 2);
        m.nodes.insert(4, "127.0.0.1:7004".into());
        m
    }

    fn msg(r: Result<Option<Move>, ClientError>) -> String {
        match r {
            Err(ClientError::Rejected(s)) => s,
            other => panic!("expected a Rejected error, got {other:?}"),
        }
    }

    #[test]
    fn a_rebalance_whose_moves_the_map_takes_settles() {
        let mut m = unbalanced();
        let mut done = Vec::new();
        while let Some(mv) = next_rebalance_move(&m, &done).unwrap() {
            m.apply_op(&MapOp::Move {
                shard: mv.shard,
                from: mv.from,
                to: mv.to,
            });
            done.push(mv);
            assert!(done.len() <= 9, "no settle: {done:?}");
        }
        assert_eq!(done.len(), 2);
        let counts = m.replica_counts();
        assert!(counts.values().max().unwrap() - counts.values().min().unwrap() <= 1);
    }

    #[test]
    fn a_rebalance_whose_moves_never_land_stops_at_the_repeated_move() {
        // The map never takes a move (a cluster that does not settle): the
        // same move is planned again, and the run stops on the second plan.
        let m = unbalanced();
        let mut done = Vec::new();
        let mut plans = 0;
        let e = loop {
            match next_rebalance_move(&m, &done) {
                Ok(Some(mv)) => {
                    plans += 1;
                    assert!(plans <= 9, "did not stop: {done:?}");
                    done.push(mv);
                }
                Ok(None) => panic!("an unbalanced map planned nothing"),
                Err(e) => break e,
            }
        };
        assert_eq!(plans, 1);
        let s = msg(Err(e));
        assert!(s.contains("made no progress"), "{s}");
    }

    #[test]
    fn a_rebalance_with_as_many_moves_as_replicas_stops() {
        // Every move distinct and none the one planned now, so only the
        // count bound applies: 9 replicas, 9 moves made, a 10th is refused.
        let m = unbalanced();
        let next = Admin::new(m.clone()).plan_move().unwrap();
        let done: Vec<Move> = (0..9)
            .map(|i| Move {
                shard: 100 + i,
                from: 1,
                to: 2,
            })
            .collect();
        assert!(!done.contains(&next));
        let s = msg(next_rebalance_move(&m, &done));
        assert!(s.contains("did not settle after 9 moves"), "{s}");
        // One fewer, and the move is planned.
        assert_eq!(next_rebalance_move(&m, &done[..8]).unwrap(), Some(next));
    }
}

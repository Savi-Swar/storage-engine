//! Admin operations over a sharded cluster, driven from outside it: the
//! placement driver. Everything here is a sequence of ordinary requests, so
//! a crashed run is resumed by running it again (every step is idempotent
//! or checks state first). See `docs/sharding.md`.
//!
//! - [`Admin::move_replica`]: host an empty replica on the destination, add
//!   it as a learner, wait until it has caught up, promote it, move
//!   leadership off the source if needed, remove the source, retire it.
//! - [`Admin::rebalance`]: move replicas from the most to the least loaded
//!   node until replica counts differ by at most one.
//! - [`Admin::split_large`]: split every shard whose leader reports more
//!   than `max_bytes` at the leader's approximate middle key.
//! - [`Admin::merge`]: fold a shard's right neighbour into it by freezing
//!   the right shard, copying its rows through the left shard's log, and
//!   retiring the right group.
//! - [`Admin::tick`]: one round of the automatic mode (`rkv rebalance
//!   --watch`): split what is too large, merge one adjacent pair that is
//!   too small, then rebalance replica counts.

use super::client::{Client, ClientError};
use super::command::{RequestKind, ResponseBody, StatusInfo};
use super::server::{META_SESSION, META_SESSION_END};
use super::shard::{shard_addr, ShardMap};
use crate::raft::NodeId;
use std::time::{Duration, Instant};

/// What one [`Admin::tick`] round did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TickReport {
    /// `(old, new)` shard ids.
    pub splits: Vec<(u64, u64)>,
    /// `(left, absorbed right)` shard ids.
    pub merges: Vec<(u64, u64)>,
    pub moves: Vec<Move>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Move {
    pub shard: u64,
    pub from: NodeId,
    pub to: NodeId,
}

pub struct Admin {
    pub map: ShardMap,
    /// Bound on each wait (catch-up, leader change, a request's retries).
    pub timeout: Duration,
    /// Rows per `Ingest` request during a merge.
    pub ingest_batch: usize,
    /// The cluster this admin acts on (0: unchecked). Every connection
    /// checks it first, so a stale map or reused port cannot point a
    /// membership change, split or merge at another cluster's node; see
    /// [`Client::cluster`].
    pub cluster: u64,
}

fn err(s: impl Into<String>) -> ClientError {
    ClientError::Rejected(s.into())
}

fn expect_ok(r: ResponseBody, what: &str) -> Result<(), ClientError> {
    match r {
        ResponseBody::Ok => Ok(()),
        other => Err(err(format!("{what}: {other:?}"))),
    }
}

impl Admin {
    pub fn new(map: ShardMap) -> Admin {
        Admin {
            map,
            timeout: Duration::from_secs(20),
            ingest_batch: 2000,
            cluster: 0,
        }
    }

    /// Every client this admin uses comes from here, checked against
    /// [`Admin::cluster`].
    fn client(&self, addrs: Vec<String>, timeout: Duration) -> Client {
        let mut c = Client::new(addrs);
        c.timeout = timeout;
        c.cluster = self.cluster;
        c
    }

    pub fn add_node(&mut self, id: NodeId, base: &str) {
        self.map.nodes.insert(id, base.to_string());
        self.map.epoch += 1;
    }

    fn addr(&self, node: NodeId, shard: u64) -> Result<String, ClientError> {
        self.map
            .shard_addr(node, shard)
            .ok_or_else(|| err(format!("node {node} has no address")))
    }

    /// One replica, no redirects.
    fn replica(&self, node: NodeId, shard: u64) -> Result<Client, ClientError> {
        Ok(self.client(vec![self.addr(node, shard)?], Duration::from_secs(2)))
    }

    pub fn status(&self, node: NodeId, shard: u64) -> Result<StatusInfo, ClientError> {
        match self.replica(node, shard)?.call(RequestKind::Status)? {
            ResponseBody::Status(s) => Ok(*s),
            other => Err(err(format!("status: {other:?}"))),
        }
    }

    /// The group's leader and its view, waiting for an election if needed.
    pub fn leader(&self, shard: u64) -> Result<(NodeId, StatusInfo), ClientError> {
        let d = self
            .map
            .get(shard)
            .ok_or_else(|| err(format!("no shard {shard}")))?
            .clone();
        let deadline = Instant::now() + self.timeout;
        loop {
            for n in &d.replicas {
                if let Ok(s) = self.status(*n, shard) {
                    if s.is_leader {
                        return Ok((*n, s));
                    }
                    if s.leader != 0 {
                        if let Ok(l) = self.status(s.leader, shard) {
                            if l.is_leader {
                                return Ok((s.leader, l));
                            }
                        }
                    }
                }
            }
            if Instant::now() > deadline {
                return Err(ClientError::Unavailable(format!(
                    "shard {shard} has no leader"
                )));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// A client for the whole group (follows leader hints).
    fn group(&self, shard: u64) -> Result<Client, ClientError> {
        let d = self
            .map
            .get(shard)
            .ok_or_else(|| err(format!("no shard {shard}")))?;
        Ok(self.client(self.map.shard_addrs(d), self.timeout))
    }

    /// Propose a membership change and wait for it to apply, retrying while
    /// another change is in flight.
    fn conf_change(
        &self,
        shard: u64,
        kind: u8,
        node: NodeId,
        addr: &str,
    ) -> Result<(), ClientError> {
        let deadline = Instant::now() + self.timeout;
        loop {
            let (l, _) = self.leader(shard)?;
            let mut c = self.replica(l, shard)?;
            c.timeout = self.timeout;
            match c.call(RequestKind::ConfChange {
                kind,
                node,
                addr: addr.to_string(),
            }) {
                Ok(ResponseBody::Ok) => return Ok(()),
                Ok(ResponseBody::Error(e)) | Err(ClientError::Rejected(e))
                    if e.contains("in progress") => {}
                Ok(ResponseBody::NotLeader(_)) | Err(ClientError::Unavailable(_)) => {}
                Ok(other) => return Err(err(format!("conf change: {other:?}"))),
                Err(e) => return Err(e),
            }
            if Instant::now() > deadline {
                return Err(ClientError::Unavailable("conf change did not apply".into()));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn wait<F: FnMut() -> Result<bool, ClientError>>(
        &self,
        what: &str,
        mut f: F,
    ) -> Result<(), ClientError> {
        let deadline = Instant::now() + self.timeout;
        loop {
            if let Ok(true) = f() {
                return Ok(());
            }
            if Instant::now() > deadline {
                return Err(ClientError::Unavailable(format!(
                    "timed out waiting for {what}"
                )));
            }
            std::thread::sleep(Duration::from_millis(30));
        }
    }

    /// Host an empty replica of `shard` on `to` and add it to the group as a
    /// learner. The map is not changed: a learner serves nothing.
    pub fn add_learner(&mut self, shard: u64, to: NodeId) -> Result<(), ClientError> {
        let base = self
            .map
            .nodes
            .get(&to)
            .cloned()
            .ok_or_else(|| err(format!("unknown node {to}")))?;
        // Via the destination's shard-0 port.
        let mut admin0 = self.client(
            vec![shard_addr(&base, 0).ok_or_else(|| err("bad base address"))?],
            self.timeout,
        );
        expect_ok(admin0.call(RequestKind::HostShard { shard })?, "host shard")?;
        self.wait("destination replica to listen", || {
            Ok(self.status(to, shard).is_ok())
        })?;
        self.conf_change(shard, 1, to, &base)
    }

    /// Take a learner added by [`Admin::add_learner`] out of the group and
    /// retire its replica.
    pub fn remove_learner(&mut self, shard: u64, node: NodeId) -> Result<(), ClientError> {
        self.conf_change(shard, 2, node, "")?;
        if let Ok(mut c) = self.replica(node, shard) {
            let _ = c.call(RequestKind::Retire);
        }
        Ok(())
    }

    /// Move `shard`'s replica on `from` to `to`, keeping the group's size.
    pub fn move_replica(
        &mut self,
        shard: u64,
        from: NodeId,
        to: NodeId,
    ) -> Result<(), ClientError> {
        let base = self
            .map
            .nodes
            .get(&to)
            .cloned()
            .ok_or_else(|| err(format!("unknown node {to}")))?;
        // 1. An empty replica on the destination; 2. learner.
        self.add_learner(shard, to)?;
        // 3. Caught up to the leader's commit index.
        self.wait("learner to catch up", || {
            let (_, s) = self.leader(shard)?;
            let matched = s.progress.iter().find(|(n, _)| *n == to).map(|(_, m)| *m);
            Ok(matched.is_some_and(|m| m >= s.commit))
        })?;
        // 4. Voter, and wait until the destination itself has applied its
        //    promotion: a replica that still sees itself as a learner
        //    ignores the TimeoutNow a leadership transfer sends it.
        self.conf_change(shard, 0, to, &base)?;
        self.wait("destination to apply its promotion", || {
            Ok(self.status(to, shard)?.voters.contains(&to))
        })?;
        // 5. Leadership off the source. A transfer the leader gave up on
        //    (it expires after an election timeout) is asked for again.
        let mut asked = Instant::now() - Duration::from_secs(1);
        self.wait("leadership to move", || {
            let (l, _) = self.leader(shard)?;
            if l != from {
                return Ok(true);
            }
            if asked.elapsed() >= Duration::from_millis(500) {
                asked = Instant::now();
                let mut c = self.replica(from, shard)?;
                expect_ok(
                    c.call(RequestKind::TransferLeader { to })?,
                    "transfer leader",
                )?;
            }
            Ok(false)
        })?;
        // 6. Remove and retire the source.
        self.conf_change(shard, 2, from, "")?;
        if let Ok(mut c) = self.replica(from, shard) {
            let _ = c.call(RequestKind::Retire);
        }
        self.map.move_replica(shard, from, to);
        Ok(())
    }

    /// The next move that narrows the spread of replica counts, if any.
    pub fn plan_move(&self) -> Option<Move> {
        let counts = self.map.replica_counts();
        let (&from, &hi) = counts
            .iter()
            .max_by_key(|(n, c)| (**c, std::cmp::Reverse(**n)))?;
        let (&to, &lo) = counts.iter().min_by_key(|(n, c)| (**c, **n))?;
        if hi <= lo + 1 {
            return None;
        }
        let shard = self
            .map
            .shards
            .iter()
            .find(|s| s.replicas.contains(&from) && !s.replicas.contains(&to))?
            .id;
        Some(Move { shard, from, to })
    }

    /// Move replicas until every node holds within one of every other.
    pub fn rebalance(&mut self) -> Result<Vec<Move>, ClientError> {
        let mut done = Vec::new();
        while let Some(m) = self.plan_move() {
            self.move_replica(m.shard, m.from, m.to)?;
            done.push(m);
        }
        Ok(done)
    }

    /// Split the shard owning `at` there; returns the new shard's id.
    pub fn split(&mut self, at: &[u8]) -> Result<u64, ClientError> {
        let id = self
            .map
            .locate(at)
            .ok_or_else(|| err("key not covered by the map"))?
            .id;
        let new_shard = self.map.next_shard_id();
        self.split_at(id, at, new_shard)?;
        Ok(new_shard)
    }

    /// Split `shard` at `at` into `new_shard` (an id the caller reserved),
    /// and record it in this admin's map. A resend of a split that applied
    /// is accepted by the shard.
    pub fn split_at(&mut self, shard: u64, at: &[u8], new_shard: u64) -> Result<(), ClientError> {
        let r = self.group(shard)?.call(RequestKind::Split {
            at: at.to_vec(),
            new_shard,
        })?;
        expect_ok(r, "split")?;
        self.map.apply_split(shard, at, new_shard);
        Ok(())
    }

    /// Split every shard larger than `max_bytes`. Returns `(old, new)` ids.
    pub fn split_large(&mut self, max_bytes: u64) -> Result<Vec<(u64, u64)>, ClientError> {
        let mut out = Vec::new();
        let ids: Vec<u64> = self.map.shards.iter().map(|s| s.id).collect();
        for id in ids {
            let (_, s) = self.leader(id)?;
            if s.approx_bytes <= max_bytes || s.split_key.is_empty() || s.frozen || s.merging {
                continue;
            }
            let new_shard = self.map.next_shard_id();
            self.split_at(id, &s.split_key, new_shard)?;
            out.push((id, new_shard));
        }
        Ok(out)
    }

    /// Merge the shard to the right of `left` into `left`.
    ///
    /// Safe to re-run after an interruption: every step is idempotent, and
    /// a merge that already finished is recognised from the left leader's
    /// state. Nothing is frozen until both leaders confirm the ranges the
    /// map claims, so a stale map fails early instead of wedging a shard.
    pub fn merge(&mut self, left: u64) -> Result<u64, ClientError> {
        let l = self
            .map
            .get(left)
            .ok_or_else(|| err(format!("no shard {left}")))?
            .clone();
        if l.end.is_empty() {
            return Err(err("shard has no right neighbour"));
        }
        let r = self
            .map
            .shards
            .iter()
            .find(|s| s.start == l.end)
            .ok_or_else(|| err("right neighbour not in the map"))?
            .clone();
        let (_, ls) = self.leader(left)?;
        if ls.start != l.start {
            return Err(err("shard map is stale (left start); refresh it"));
        }
        let done = !ls.merging && ls.end == r.end;
        if !done {
            if ls.end != l.end && !ls.merging {
                return Err(err("shard map is stale (left end); refresh it"));
            }
            let (_, rs) = self.leader(r.id)?;
            if rs.start != r.start || rs.end != r.end {
                return Err(err("shard map is stale (right range); refresh it"));
            }
            // 1. Freeze the right shard (writes and reads refused from this
            //    log position on).
            expect_ok(
                self.group(r.id)?.call(RequestKind::Freeze { into: left })?,
                "freeze",
            )?;
            // 2. Extend the left shard over the right range (not served yet;
            //    stale rows from the original split are purged).
            expect_ok(
                self.group(left)?.call(RequestKind::MergeBegin {
                    right: r.id,
                    end: r.end.clone(),
                })?,
                "merge begin",
            )?;
            // 3. Copy the frozen rows, in key order, through the left log.
            let mut rc = self.group(r.id)?;
            let mut lc = self.group(left)?;
            let mut cursor = r.start.clone();
            loop {
                let page = match rc.call(RequestKind::Export {
                    start: cursor.clone(),
                    end: r.end.clone(),
                    limit: self.ingest_batch as u64,
                })? {
                    ResponseBody::Kvs(k) => k,
                    other => return Err(err(format!("merge copy: {other:?}"))),
                };
                let n = page.len();
                if let Some((k, _)) = page.last() {
                    cursor = k.clone();
                    cursor.push(0);
                }
                if n > 0 {
                    expect_ok(lc.call(RequestKind::Ingest { kvs: page })?, "ingest")?;
                }
                if n < self.ingest_batch {
                    break;
                }
            }
            // The right shard's client sessions, so a write it applied
            // whose acknowledgement was lost is not applied again when the
            // client retries it on the merged shard (taken as a maximum).
            // (At most MAX_SESSIONS rows, so one export.)
            let sessions = match rc.call(RequestKind::Export {
                start: META_SESSION.to_vec(),
                end: META_SESSION_END.to_vec(),
                limit: u64::MAX,
            })? {
                ResponseBody::Kvs(k) => k,
                other => return Err(err(format!("merge sessions: {other:?}"))),
            };
            for chunk in sessions.chunks(self.ingest_batch.max(1)) {
                let kvs = chunk.to_vec();
                expect_ok(lc.call(RequestKind::Ingest { kvs })?, "ingest sessions")?;
            }
            // 4. Serve the merged range.
            expect_ok(lc.call(RequestKind::MergeEnd { right: r.id })?, "merge end")?;
        }
        // 5. Retire the right group (frozen, so its replicas accept).
        for n in &r.replicas {
            if let Ok(mut c) = self.replica(*n, r.id) {
                let _ = c.call(RequestKind::Retire);
            }
        }
        self.map.apply_merge(left, r.id);
        Ok(r.id)
    }

    /// Merge the first adjacent pair whose combined size is under
    /// `min_bytes`. One pair per call: the map changes under every merge.
    pub fn merge_small(&mut self, min_bytes: u64) -> Result<Option<(u64, u64)>, ClientError> {
        let ids: Vec<u64> = self.map.shards.iter().map(|s| s.id).collect();
        let mut sizes = Vec::with_capacity(ids.len());
        for id in &ids {
            let (_, s) = self.leader(*id)?;
            sizes.push((s.approx_bytes, s.frozen || s.merging));
        }
        for i in 1..ids.len() {
            let ((a, busy_a), (b, busy_b)) = (sizes[i - 1], sizes[i]);
            if !busy_a && !busy_b && a + b < min_bytes {
                let right = self.merge(ids[i - 1])?;
                return Ok(Some((ids[i - 1], right)));
            }
        }
        Ok(None)
    }

    /// One round of automatic placement: split shards over `max_bytes`,
    /// merge one adjacent pair under `min_bytes` combined, rebalance.
    /// `min_bytes` must be well under `max_bytes` or the two would fight.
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
}

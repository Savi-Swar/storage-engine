//! The Raft state machine: roles, elections (with pre-vote and check
//! quorum), log replication, commit, ReadIndex, leader transfer, snapshots
//! and single-server membership changes.

use super::log::RaftLog;
use super::storage::{Storage, StorageError};
use super::{
    ConfChange, ConfChangeKind, ConfState, Entry, EntryKind, HardState, Message, MsgType, NodeId,
    ReadState, Snapshot,
};
use std::collections::{BTreeMap, HashMap};

#[derive(Clone, Debug)]
pub struct Config {
    pub id: NodeId,
    /// Ticks without hearing from a leader before an election starts; the
    /// actual timeout is randomized in `[election_tick, 2 * election_tick)`.
    pub election_tick: usize,
    pub heartbeat_tick: usize,
    pub pre_vote: bool,
    pub check_quorum: bool,
    /// Max entries per AppendEntries message.
    pub max_entries_per_msg: usize,
    /// Max in-flight append messages per follower in Replicate state.
    pub max_inflight: usize,
    /// Seed for the election-timeout randomization (mixed with `id`).
    pub seed: u64,
}

impl Config {
    pub fn new(id: NodeId) -> Config {
        Config {
            id,
            election_tick: 10,
            heartbeat_tick: 1,
            pre_vote: true,
            check_quorum: true,
            max_entries_per_msg: 256,
            max_inflight: 64,
            seed: 0x5eed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProgressState {
    /// One append in flight at a time until we find where the logs agree.
    Probe,
    /// Logs agree; pipeline appends.
    Replicate,
    /// A snapshot is being sent; wait for the follower to report it applied.
    Snapshot,
}

#[derive(Clone, Debug)]
struct Progress {
    matched: u64,
    next: u64,
    state: ProgressState,
    /// Probe: an append is outstanding. Replicate: count of outstanding appends.
    inflight: usize,
    pending_snapshot: u64,
    /// Snapshot: heartbeat responses received since the snapshot was sent.
    /// The follower answers in order, so enough of them without an
    /// acknowledgement mean the snapshot (or its reply) was lost.
    beats_since_snapshot: usize,
    recent_active: bool,
    is_learner: bool,
}

impl Progress {
    fn new(next: u64, is_learner: bool) -> Progress {
        Progress {
            matched: 0,
            next,
            state: ProgressState::Probe,
            inflight: 0,
            pending_snapshot: 0,
            beats_since_snapshot: 0,
            recent_active: false,
            is_learner,
        }
    }

    fn become_probe(&mut self) {
        if self.state == ProgressState::Snapshot {
            self.next = self.matched.max(self.pending_snapshot) + 1;
        } else {
            self.next = self.matched + 1;
        }
        self.state = ProgressState::Probe;
        self.inflight = 0;
        self.pending_snapshot = 0;
    }

    fn become_replicate(&mut self) {
        self.state = ProgressState::Replicate;
        self.next = self.matched + 1;
        self.inflight = 0;
    }

    fn become_snapshot(&mut self, index: u64) {
        self.state = ProgressState::Snapshot;
        self.pending_snapshot = index;
        self.beats_since_snapshot = 0;
        self.inflight = 0;
    }

    /// Follower acknowledged `n`. Returns true if `matched` advanced.
    fn maybe_update(&mut self, n: u64) -> bool {
        let updated = n > self.matched;
        if updated {
            self.matched = n;
        }
        if n + 1 > self.next {
            self.next = n + 1;
        }
        updated
    }

    /// Follower rejected an append at `rejected` with hint `hint`.
    /// Returns false if the rejection is stale.
    fn maybe_decr(&mut self, rejected: u64, hint: u64) -> bool {
        if self.state == ProgressState::Replicate {
            if rejected <= self.matched {
                return false;
            }
            self.next = self.matched + 1;
            return true;
        }
        // Probe: the rejection must be for the message we last sent.
        if self.next - 1 != rejected {
            return false;
        }
        self.next = (hint + 1).max(1);
        true
    }

    fn paused(&self, max_inflight: usize) -> bool {
        match self.state {
            ProgressState::Probe => self.inflight > 0,
            ProgressState::Replicate => self.inflight >= max_inflight,
            ProgressState::Snapshot => true,
        }
    }
}

struct ReadIndexReq {
    /// Node that asked; a follower's read gets a `ReadIndexResponse`.
    from: NodeId,
    index: u64,
    context: Vec<u8>,
    /// The confirmation round it waits on; 0 until one is started.
    round: u64,
}

/// Reads are confirmed in batches: one heartbeat round confirms every read
/// that arrived before the round was sent, so the quorum traffic grows with
/// rounds, not reads. One round is in flight at a time; reads that arrive
/// meanwhile wait for the next, which starts as soon as this one is acked.
#[derive(Default)]
struct ReadRounds {
    /// The last round started (0: none yet).
    last: u64,
    /// The round in flight and who has acked it (ourselves included).
    inflight: Option<(u64, Vec<NodeId>)>,
}

/// Heartbeat context of a read round: a tag and the round number.
fn round_ctx(round: u64) -> Vec<u8> {
    let mut c = Vec::with_capacity(9);
    c.push(b'R');
    c.extend_from_slice(&round.to_le_bytes());
    c
}

fn parse_round_ctx(ctx: &[u8]) -> Option<u64> {
    match ctx {
        [b'R', rest @ ..] => Some(u64::from_le_bytes(rest.try_into().ok()?)),
        _ => None,
    }
}

/// Volatile state the owner may want to observe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SoftState {
    pub leader: Option<NodeId>,
    pub role: Role,
}

/// What the owner must do next. Persist `entries` and `hard_state` (and
/// apply `snapshot`) before sending `messages`; apply `committed_entries`
/// to the state machine; then call `advance`.
#[derive(Default, Debug)]
pub struct Ready {
    pub soft_state: Option<SoftState>,
    pub hard_state: Option<HardState>,
    pub entries: Vec<Entry>,
    pub snapshot: Option<Snapshot>,
    pub committed_entries: Vec<Entry>,
    pub messages: Vec<Message>,
    pub read_states: Vec<ReadState>,
    /// Index the owner will have applied after processing `committed_entries`.
    pub(crate) committed_through: u64,
}

pub struct RawNode<S: Storage> {
    pub id: NodeId,
    cfg: Config,
    pub term: u64,
    pub vote: Option<NodeId>,
    pub role: Role,
    pub leader: Option<NodeId>,
    pub log: RaftLog<S>,
    prs: BTreeMap<NodeId, Progress>,
    votes: HashMap<NodeId, bool>,
    msgs: Vec<Message>,
    read_states: Vec<ReadState>,
    pending_reads: Vec<ReadIndexReq>,
    read_rounds: ReadRounds,
    election_elapsed: usize,
    heartbeat_elapsed: usize,
    randomized_timeout: usize,
    rng: u64,
    lead_transferee: Option<NodeId>,
    /// A conf change is in the log but not yet applied: refuse another.
    pending_conf_index: u64,
    /// Index of the no-op this node appended when it last became leader.
    term_start: u64,
    prev_hard: HardState,
    prev_soft: SoftState,
}

fn majority(n: usize) -> usize {
    n / 2 + 1
}

impl<S: Storage> RawNode<S> {
    pub fn new(cfg: Config, storage: S) -> RawNode<S> {
        let (hs, cs) = storage.initial_state();
        let log = RaftLog::new(storage);
        let last = log.last_index();
        let mut prs = BTreeMap::new();
        for v in &cs.voters {
            prs.insert(*v, Progress::new(last + 1, false));
        }
        for l in &cs.learners {
            prs.insert(*l, Progress::new(last + 1, true));
        }
        let mut n = RawNode {
            id: cfg.id,
            term: hs.term,
            vote: hs.vote,
            role: Role::Follower,
            leader: None,
            log,
            prs,
            votes: HashMap::new(),
            msgs: Vec::new(),
            read_states: Vec::new(),
            pending_reads: Vec::new(),
            read_rounds: ReadRounds::default(),
            election_elapsed: 0,
            heartbeat_elapsed: 0,
            randomized_timeout: 0,
            rng: cfg.seed ^ cfg.id.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1,
            lead_transferee: None,
            pending_conf_index: 0,
            term_start: 0,
            prev_hard: hs,
            prev_soft: SoftState {
                leader: None,
                role: Role::Follower,
            },
            cfg,
        };
        n.become_follower(n.term, None);
        n.prev_soft = n.soft_state();
        n
    }

    // ---- observation --------------------------------------------------

    pub fn soft_state(&self) -> SoftState {
        SoftState {
            leader: self.leader,
            role: self.role,
        }
    }

    pub fn hard_state(&self) -> HardState {
        HardState {
            term: self.term,
            vote: self.vote,
            commit: self.log.committed,
        }
    }

    pub fn conf_state(&self) -> ConfState {
        ConfState {
            voters: self
                .prs
                .iter()
                .filter(|(_, p)| !p.is_learner)
                .map(|(id, _)| *id)
                .collect(),
            learners: self
                .prs
                .iter()
                .filter(|(_, p)| p.is_learner)
                .map(|(id, _)| *id)
                .collect(),
        }
    }

    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    pub fn committed_index(&self) -> u64 {
        self.log.committed
    }

    /// Tell the core the state machine already holds everything through
    /// `index` (persisted applied index at restart), so committed entries
    /// below it are not re-delivered. Ignored if out of range.
    pub fn set_applied(&mut self, index: u64) {
        if index > self.log.applied && index <= self.log.committed {
            self.log.applied_to(index);
        }
    }

    pub fn applied_index(&self) -> u64 {
        self.log.applied
    }

    /// Leader whose state machine has applied an entry of its own term, so
    /// it holds every entry committed before it was elected. Until then a
    /// new leader's applied state can be older than what an earlier leader
    /// acknowledged to clients; admission checks that read applied state
    /// (shard bounds, merge and freeze status) must wait for this.
    pub fn leader_caught_up(&self) -> bool {
        self.role == Role::Leader && self.term_start > 0 && self.log.applied >= self.term_start
    }

    pub fn progress(&self, id: NodeId) -> Option<(u64, u64)> {
        self.prs.get(&id).map(|p| (p.matched, p.next))
    }

    fn voters(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.prs
            .iter()
            .filter(|(_, p)| !p.is_learner)
            .map(|(id, _)| *id)
    }

    fn is_voter(&self, id: NodeId) -> bool {
        self.prs.get(&id).is_some_and(|p| !p.is_learner)
    }

    fn quorum(&self) -> usize {
        majority(self.voters().count())
    }

    fn next_rand(&mut self) -> u64 {
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        self.rng
    }

    // ---- Ready / advance ----------------------------------------------

    pub fn has_ready(&self) -> bool {
        !self.msgs.is_empty()
            || !self.log.unstable.is_empty()
            || self.log.pending_snapshot.is_some()
            || self.log.committed > self.log.applied
            || !self.read_states.is_empty()
            || self.hard_state() != self.prev_hard
            || self.soft_state() != self.prev_soft
    }

    pub fn ready(&mut self) -> Ready {
        let mut rd = Ready::default();
        let ss = self.soft_state();
        if ss != self.prev_soft {
            rd.soft_state = Some(ss);
        }
        let hs = self.hard_state();
        if hs != self.prev_hard {
            rd.hard_state = Some(hs);
        }
        rd.entries = self.log.unstable.clone();
        rd.snapshot = self.log.pending_snapshot.clone();
        rd.committed_entries = self.log.next_committed_entries();
        rd.committed_through = rd
            .committed_entries
            .last()
            .map(|e| e.index)
            .unwrap_or(self.log.applied);
        rd.messages = std::mem::take(&mut self.msgs);
        rd.read_states = std::mem::take(&mut self.read_states);
        rd
    }

    /// The owner has persisted `rd.entries`/`rd.hard_state`/`rd.snapshot`
    /// and applied `rd.committed_entries`.
    pub fn advance(&mut self, rd: Ready) {
        if let Some(hs) = rd.hard_state {
            self.prev_hard = hs;
        }
        if let Some(ss) = rd.soft_state {
            self.prev_soft = ss;
        }
        if rd.snapshot.is_some() {
            self.log.snapshot_stable();
        }
        if let Some(last) = rd.entries.last() {
            self.log.stable_to(last.index);
        }
        if rd.committed_through > self.log.applied {
            self.log.applied_to(rd.committed_through);
        }
    }

    // ---- owner API ----------------------------------------------------

    pub fn tick(&mut self) {
        match self.role {
            Role::Leader => self.tick_heartbeat(),
            _ => self.tick_election(),
        }
    }

    pub fn campaign(&mut self) {
        let mut m = Message::new(MsgType::Hup, self.id, self.id, 0);
        m.context.clear();
        self.step(m);
    }

    /// Propose client data. Returns false if dropped (no leader known).
    pub fn propose(&mut self, data: Vec<u8>) -> bool {
        let mut m = Message::new(MsgType::Propose, self.id, self.id, 0);
        m.entries.push(Entry {
            kind: EntryKind::Normal,
            data,
            ..Default::default()
        });
        self.step(m)
    }

    pub fn propose_conf_change(&mut self, cc: ConfChange) -> bool {
        self.propose_conf_change_with_context(cc, Vec::new())
    }

    /// Like [`RawNode::propose_conf_change`], with owner bytes appended to
    /// the entry (read back with `ConfChange::decode_with_context`).
    pub fn propose_conf_change_with_context(&mut self, cc: ConfChange, context: Vec<u8>) -> bool {
        let mut data = cc.encode();
        data.extend_from_slice(&context);
        let mut m = Message::new(MsgType::Propose, self.id, self.id, 0);
        m.entries.push(Entry {
            kind: EntryKind::ConfChange,
            data,
            ..Default::default()
        });
        self.step(m)
    }

    /// A membership change is proposed and not yet applied; the leader
    /// turns a second one into a no-op, so owners should wait.
    pub fn has_pending_conf(&self) -> bool {
        self.pending_conf_index > self.log.applied
    }

    /// Current term.
    pub fn term(&self) -> u64 {
        self.term
    }

    /// Owner calls this when it applies a ConfChange entry.
    pub fn apply_conf_change(&mut self, cc: ConfChange) -> ConfState {
        let last = self.log.last_index();
        match cc.kind {
            ConfChangeKind::AddVoter => {
                let p = self
                    .prs
                    .entry(cc.node)
                    .or_insert_with(|| Progress::new(last + 1, false));
                p.is_learner = false;
                p.recent_active = true;
            }
            ConfChangeKind::AddLearner => {
                let p = self
                    .prs
                    .entry(cc.node)
                    .or_insert_with(|| Progress::new(last + 1, true));
                p.recent_active = true;
            }
            ConfChangeKind::RemoveNode => {
                self.prs.remove(&cc.node);
                if cc.node == self.id {
                    // We may still be leader for a moment; become follower.
                    if self.role == Role::Leader {
                        self.become_follower(self.term, None);
                    }
                } else if self.role == Role::Leader {
                    // A quorum may now be reachable with the smaller set.
                    if self.maybe_commit() {
                        self.bcast_append();
                    }
                    if self.lead_transferee == Some(cc.node) {
                        self.lead_transferee = None;
                    }
                }
            }
        }
        self.pending_conf_index = 0;
        self.conf_state()
    }

    /// Ask for a linearizable read; the answer comes back in
    /// `Ready::read_states` with the same `context`.
    pub fn read_index(&mut self, context: Vec<u8>) {
        let mut m = Message::new(MsgType::ReadIndex, self.id, self.id, 0);
        m.context = context;
        self.step(m);
    }

    pub fn transfer_leader(&mut self, to: NodeId) {
        let mut m = Message::new(MsgType::TransferLeader, self.id, self.id, 0);
        m.index = to;
        self.step(m);
    }

    // ---- timers -------------------------------------------------------

    fn reset_randomized_timeout(&mut self) {
        let r = self.next_rand() as usize % self.cfg.election_tick;
        self.randomized_timeout = self.cfg.election_tick + r;
    }

    fn past_election_timeout(&self) -> bool {
        self.election_elapsed >= self.randomized_timeout
    }

    fn tick_election(&mut self) {
        self.election_elapsed += 1;
        if self.is_voter(self.id) && self.past_election_timeout() {
            self.election_elapsed = 0;
            self.campaign();
        }
    }

    fn tick_heartbeat(&mut self) {
        self.heartbeat_elapsed += 1;
        self.election_elapsed += 1;
        if self.election_elapsed >= self.cfg.election_tick {
            self.election_elapsed = 0;
            if self.cfg.check_quorum && !self.check_quorum_active() {
                self.become_follower(self.term, None);
                return;
            }
            if self.lead_transferee.is_some() {
                self.lead_transferee = None; // transfer timed out
            }
        }
        if self.heartbeat_elapsed >= self.cfg.heartbeat_tick {
            self.heartbeat_elapsed = 0;
            let m = Message::new(MsgType::Beat, self.id, self.id, 0);
            self.step(m);
        }
    }

    /// Check quorum: did a majority (counting ourselves) respond recently?
    fn check_quorum_active(&mut self) -> bool {
        let mut act = 0;
        let me = self.id;
        for (id, p) in self.prs.iter_mut() {
            if p.is_learner {
                continue;
            }
            if *id == me || p.recent_active {
                act += 1;
            }
            p.recent_active = false;
        }
        act >= self.quorum()
    }

    // ---- role transitions -------------------------------------------

    fn reset(&mut self, term: u64) {
        if self.term != term {
            self.term = term;
            self.vote = None;
        }
        self.leader = None;
        self.election_elapsed = 0;
        self.heartbeat_elapsed = 0;
        self.reset_randomized_timeout();
        self.lead_transferee = None;
        self.votes.clear();
        self.pending_reads.clear();
        self.read_rounds.inflight = None;
        let last = self.log.last_index();
        let me = self.id;
        for (id, p) in self.prs.iter_mut() {
            let learner = p.is_learner;
            *p = Progress::new(last + 1, learner);
            if *id == me {
                p.matched = last;
            }
        }
        self.pending_conf_index = 0;
    }

    pub fn become_follower(&mut self, term: u64, leader: Option<NodeId>) {
        self.reset(term);
        self.leader = leader;
        self.role = Role::Follower;
    }

    fn become_pre_candidate(&mut self) {
        // Pre-vote does not change term or vote.
        self.role = Role::PreCandidate;
        self.votes.clear();
        self.leader = None;
        self.election_elapsed = 0;
        self.reset_randomized_timeout();
    }

    fn become_candidate(&mut self) {
        self.reset(self.term + 1);
        self.vote = Some(self.id);
        self.role = Role::Candidate;
    }

    fn become_leader(&mut self) {
        self.reset(self.term);
        self.leader = Some(self.id);
        self.role = Role::Leader;
        // The new leader's log may contain uncommitted entries from earlier
        // terms; a no-op in our term lets them commit.
        let idx = self.log.last_index() + 1;
        let e = Entry {
            term: self.term,
            index: idx,
            kind: EntryKind::Noop,
            data: Vec::new(),
        };
        self.term_start = idx;
        self.append_entries(vec![e]);
        self.bcast_append();
    }

    // ---- elections ----------------------------------------------------

    fn do_campaign(&mut self, pre: bool, transfer: bool) {
        let (vote_type, term) = if pre {
            self.become_pre_candidate();
            (MsgType::RequestPreVote, self.term + 1)
        } else {
            self.become_candidate();
            (MsgType::RequestVote, self.term)
        };
        // Vote for ourselves.
        if self.poll(self.id, true) >= self.quorum() {
            if pre {
                self.do_campaign(false, transfer);
            } else {
                self.become_leader();
            }
            return;
        }
        let voters: Vec<NodeId> = self.voters().filter(|id| *id != self.id).collect();
        let (li, lt) = (self.log.last_index(), self.log.last_term());
        for to in voters {
            let mut m = Message::new(vote_type, self.id, to, term);
            m.index = li;
            m.log_term = lt;
            if transfer {
                m.context = b"transfer".to_vec();
            }
            self.send(m);
        }
    }

    /// Record a vote; returns the number of grants so far.
    fn poll(&mut self, from: NodeId, granted: bool) -> usize {
        self.votes.entry(from).or_insert(granted);
        self.votes.values().filter(|g| **g).count()
    }

    fn rejections(&self) -> usize {
        self.votes.values().filter(|g| !**g).count()
    }

    // ---- sending ------------------------------------------------------

    fn send(&mut self, mut m: Message) {
        m.from = self.id;
        if m.term == 0 && !m.is_local() {
            // Responses to pre-votes carry the candidate's proposed term;
            // everything else our current term.
            m.term = self.term;
        }
        self.msgs.push(m);
    }

    fn bcast_append(&mut self) {
        let peers: Vec<NodeId> = self
            .prs
            .keys()
            .copied()
            .filter(|id| *id != self.id)
            .collect();
        for to in peers {
            self.send_append(to, false);
        }
    }

    fn bcast_heartbeat(&mut self, ctx: Vec<u8>) {
        let peers: Vec<NodeId> = self
            .prs
            .keys()
            .copied()
            .filter(|id| *id != self.id)
            .collect();
        for to in peers {
            let commit = self.prs[&to].matched.min(self.log.committed);
            let mut m = Message::new(MsgType::Heartbeat, self.id, to, self.term);
            m.commit = commit;
            m.context = ctx.clone();
            self.send(m);
        }
    }

    /// Send an append (or snapshot) to `to` if its progress allows one.
    /// `send_if_empty` lets an append with no entries go out as a probe
    /// (used after a heartbeat response from a follower that is behind).
    fn send_append(&mut self, to: NodeId, send_if_empty: bool) -> bool {
        let Some(pr) = self.prs.get(&to) else {
            return false;
        };
        if pr.paused(self.cfg.max_inflight) {
            return false;
        }
        let next = pr.next;
        if pr.state == ProgressState::Replicate && next > self.log.last_index() && !send_if_empty {
            return false; // nothing new to send; heartbeats carry the commit index
        }
        let prev_index = next - 1;
        let prev_term = self.log.term(prev_index);
        let ents = self.log.entries(
            next,
            (next + self.cfg.max_entries_per_msg as u64).min(self.log.last_index() + 1),
        );
        match (prev_term, ents) {
            (Some(pt), Ok(ents)) => {
                let mut m = Message::new(MsgType::AppendEntries, self.id, to, self.term);
                m.index = prev_index;
                m.log_term = pt;
                m.entries = ents;
                m.commit = self.log.committed;
                let n = m.entries.len();
                let last = m.entries.last().map(|e| e.index);
                let pr = self.prs.get_mut(&to).unwrap();
                match pr.state {
                    ProgressState::Replicate => {
                        if let Some(l) = last {
                            pr.next = l + 1; // optimistic
                        }
                        if n > 0 {
                            pr.inflight += 1;
                        }
                    }
                    ProgressState::Probe => pr.inflight = 1,
                    ProgressState::Snapshot => unreachable!(),
                }
                self.send(m);
                true
            }
            _ => {
                // The follower is behind our first index: send a snapshot.
                match self.log.storage.snapshot() {
                    Ok(snap) if snap.meta.index > 0 => {
                        let idx = snap.meta.index;
                        let mut m = Message::new(MsgType::InstallSnapshot, self.id, to, self.term);
                        m.snapshot = Some(snap);
                        self.prs.get_mut(&to).unwrap().become_snapshot(idx);
                        self.send(m);
                        true
                    }
                    _ => false, // not available yet; try next tick
                }
            }
        }
    }

    // ---- leader log ---------------------------------------------------

    fn append_entries(&mut self, mut entries: Vec<Entry>) {
        let mut idx = self.log.last_index();
        for e in &mut entries {
            idx += 1;
            e.term = self.term;
            e.index = idx;
        }
        self.log.append(&entries);
        let last = self.log.last_index();
        let me = self.id;
        if let Some(p) = self.prs.get_mut(&me) {
            p.maybe_update(last);
        }
        self.maybe_commit();
    }

    /// Advance commit index to the largest N replicated on a quorum with
    /// `term(N) == current_term`. Returns true if it advanced.
    fn maybe_commit(&mut self) -> bool {
        let mut matched: Vec<u64> = self
            .prs
            .iter()
            .filter(|(_, p)| !p.is_learner)
            .map(|(_, p)| p.matched)
            .collect();
        if matched.is_empty() {
            return false;
        }
        matched.sort_unstable_by(|a, b| b.cmp(a));
        let mci = matched[majority(matched.len()) - 1];
        if mci > self.log.committed && self.log.term(mci) == Some(self.term) {
            self.log.commit_to(mci);
            return true;
        }
        false
    }

    // ---- step ---------------------------------------------------------

    /// Feed one message. Returns false if a proposal was dropped.
    pub fn step(&mut self, m: Message) -> bool {
        if m.term == 0 {
            // local
        } else if m.term > self.term {
            if matches!(m.typ, MsgType::RequestVote | MsgType::RequestPreVote) {
                let force = m.context == b"transfer";
                let in_lease = self.cfg.check_quorum
                    && self.leader.is_some()
                    && self.election_elapsed < self.cfg.election_tick;
                if !force && in_lease {
                    // A healthy leader exists as far as we know; ignore.
                    return true;
                }
            }
            match m.typ {
                MsgType::RequestPreVote => {} // don't bump term for pre-votes
                MsgType::RequestPreVoteResponse if !m.reject => {} // handled in candidate step
                _ => {
                    let leader = if matches!(
                        m.typ,
                        MsgType::AppendEntries | MsgType::Heartbeat | MsgType::InstallSnapshot
                    ) {
                        Some(m.from)
                    } else {
                        None
                    };
                    self.become_follower(m.term, leader);
                }
            }
        } else if m.term < self.term {
            match m.typ {
                MsgType::Heartbeat | MsgType::AppendEntries
                    if self.cfg.check_quorum || self.cfg.pre_vote =>
                {
                    // Tell the stale leader about our term so it steps down.
                    let r = Message::new(MsgType::AppendResponse, self.id, m.from, self.term);
                    self.send(r);
                }
                MsgType::RequestPreVote => {
                    let mut r =
                        Message::new(MsgType::RequestPreVoteResponse, self.id, m.from, self.term);
                    r.reject = true;
                    self.send(r);
                }
                _ => {}
            }
            return true;
        }

        match m.typ {
            MsgType::Hup => {
                if self.role != Role::Leader && self.is_voter(self.id) {
                    let transfer = m.context == b"transfer";
                    self.do_campaign(self.cfg.pre_vote && !transfer, transfer);
                }
                true
            }
            MsgType::RequestVote | MsgType::RequestPreVote => {
                let can_vote = self.vote == Some(m.from)
                    || (self.vote.is_none() && self.leader.is_none())
                    || (m.typ == MsgType::RequestPreVote && m.term > self.term);
                let resp_type = if m.typ == MsgType::RequestVote {
                    MsgType::RequestVoteResponse
                } else {
                    MsgType::RequestPreVoteResponse
                };
                if can_vote && self.log.is_up_to_date(m.index, m.log_term) {
                    let mut r = Message::new(resp_type, self.id, m.from, m.term);
                    r.reject = false;
                    self.send(r);
                    if m.typ == MsgType::RequestVote {
                        self.election_elapsed = 0;
                        self.vote = Some(m.from);
                    }
                } else {
                    let mut r = Message::new(resp_type, self.id, m.from, self.term);
                    r.reject = true;
                    self.send(r);
                }
                true
            }
            _ => match self.role {
                Role::Leader => self.step_leader(m),
                Role::Candidate | Role::PreCandidate => self.step_candidate(m),
                Role::Follower => self.step_follower(m),
            },
        }
    }

    fn step_leader(&mut self, m: Message) -> bool {
        match m.typ {
            MsgType::Beat => {
                // A round still in flight rides on the heartbeat, so a lost
                // ack is retried rather than leaving its reads waiting.
                let ctx = match &self.read_rounds.inflight {
                    Some((r, _)) => round_ctx(*r),
                    None => Vec::new(),
                };
                self.bcast_heartbeat(ctx);
                true
            }
            MsgType::Propose => {
                if m.entries.is_empty() || !self.prs.contains_key(&self.id) {
                    return false;
                }
                if self.lead_transferee.is_some() {
                    return false; // transferring leadership: refuse
                }
                let mut ents = m.entries;
                for e in &mut ents {
                    if e.kind == EntryKind::ConfChange {
                        if self.pending_conf_index > self.log.applied {
                            // Only one in-flight conf change.
                            e.kind = EntryKind::Noop;
                            e.data.clear();
                        } else {
                            self.pending_conf_index = self.log.last_index() + 1;
                        }
                    }
                }
                self.append_entries(ents);
                self.bcast_append();
                true
            }
            MsgType::ReadIndex => {
                if self.quorum() == 1 {
                    self.answer_read(m.from, self.log.committed, m.context);
                    return true;
                }
                // The leader must have committed something in its term
                // before serving reads (otherwise the commit index may be stale).
                if self.log.term(self.log.committed) != Some(self.term) {
                    return false;
                }
                self.pending_reads.push(ReadIndexReq {
                    from: m.from,
                    index: self.log.committed,
                    context: m.context,
                    round: 0,
                });
                if self.read_rounds.inflight.is_none() {
                    self.start_read_round();
                }
                true
            }
            MsgType::TransferLeader => {
                let to = m.index;
                if to == self.id || !self.prs.contains_key(&to) {
                    return false;
                }
                self.lead_transferee = Some(to);
                self.election_elapsed = 0;
                if self.prs[&to].matched == self.log.last_index() {
                    let msg = Message::new(MsgType::TimeoutNow, self.id, to, self.term);
                    self.send(msg);
                } else {
                    self.send_append(to, true);
                }
                true
            }
            MsgType::AppendResponse => {
                let Some(pr) = self.prs.get_mut(&m.from) else {
                    return true;
                };
                pr.recent_active = true;
                if m.reject {
                    // Use the follower's (hint, term) to skip our own entries
                    // whose term is newer than what the follower has there.
                    let hint = if m.log_term > 0 {
                        self.log.find_conflict_by_term(m.reject_hint, m.log_term)
                    } else {
                        m.reject_hint
                    };
                    let pr = self.prs.get_mut(&m.from).unwrap();
                    if pr.maybe_decr(m.index, hint) {
                        if pr.state == ProgressState::Replicate {
                            pr.become_probe();
                        }
                        pr.inflight = 0;
                        self.send_append(m.from, true);
                    }
                } else {
                    let was_paused = pr.paused(self.cfg.max_inflight);
                    if pr.maybe_update(m.index) {
                        match pr.state {
                            ProgressState::Probe => pr.become_replicate(),
                            ProgressState::Snapshot if pr.matched >= pr.pending_snapshot => {
                                pr.become_probe()
                            }
                            ProgressState::Replicate => pr.inflight = pr.inflight.saturating_sub(1),
                            _ => {}
                        }
                        if self.maybe_commit() {
                            self.bcast_append();
                        } else if was_paused {
                            self.send_append(m.from, false);
                        }
                        // Keep the pipeline full.
                        while self.send_append(m.from, false) {}
                        if self.lead_transferee == Some(m.from)
                            && self.prs[&m.from].matched == self.log.last_index()
                        {
                            let msg = Message::new(MsgType::TimeoutNow, self.id, m.from, self.term);
                            self.send(msg);
                        }
                    } else {
                        match pr.state {
                            // Any acknowledgement answers the outstanding probe.
                            ProgressState::Probe => pr.inflight = 0,
                            ProgressState::Replicate => pr.inflight = pr.inflight.saturating_sub(1),
                            ProgressState::Snapshot => {}
                        }
                    }
                }
                true
            }
            MsgType::HeartbeatResponse => {
                let Some(pr) = self.prs.get_mut(&m.from) else {
                    return true;
                };
                pr.recent_active = true;
                // A heartbeat response proves the follower is reachable: clear a
                // probe or pipeline that is waiting on a reply that was lost.
                match pr.state {
                    ProgressState::Probe => pr.inflight = 0,
                    ProgressState::Replicate if pr.inflight >= self.cfg.max_inflight => {
                        pr.inflight = 0
                    }
                    // Nothing else un-pauses a follower whose snapshot was
                    // dropped: there is no transport failure report. After
                    // an election timeout's worth of heartbeat replies with
                    // no acknowledgement, probe again; the probe's rejection
                    // leads back to a fresh snapshot.
                    ProgressState::Snapshot => {
                        pr.beats_since_snapshot += 1;
                        if pr.beats_since_snapshot >= self.cfg.election_tick {
                            pr.become_probe();
                        }
                    }
                    _ => {}
                }
                if pr.matched < self.log.last_index() {
                    self.send_append(m.from, true);
                }
                if !m.context.is_empty() {
                    self.ack_read_index(m.from, &m.context);
                }
                true
            }
            MsgType::InstallSnapshot | MsgType::AppendEntries | MsgType::Heartbeat => {
                // Same term, another leader: impossible by election safety.
                true
            }
            _ => true,
        }
    }

    /// Send one heartbeat round for every read not yet in a round.
    fn start_read_round(&mut self) {
        let round = self.read_rounds.last + 1;
        self.read_rounds.last = round;
        for r in &mut self.pending_reads {
            if r.round == 0 {
                r.round = round;
            }
        }
        self.read_rounds.inflight = Some((round, vec![self.id]));
        self.bcast_heartbeat(round_ctx(round));
    }

    fn ack_read_index(&mut self, from: NodeId, ctx: &[u8]) {
        let Some(acked) = parse_round_ctx(ctx) else {
            return;
        };
        let q = self.quorum();
        let Some((round, acks)) = self.read_rounds.inflight.as_mut() else {
            return;
        };
        // An ack for an older round (a retry's late reply) proves nothing
        // about reads that arrived after it was sent.
        if *round != acked || !self.prs.get(&from).is_some_and(|p| !p.is_learner) {
            return;
        }
        if !acks.contains(&from) {
            acks.push(from);
        }
        if acks.len() < q {
            return;
        }
        // Confirmed: we were leader after every read in this round arrived.
        let round = *round;
        self.read_rounds.inflight = None;
        let (done, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.pending_reads)
            .into_iter()
            .partition(|r| r.round != 0 && r.round <= round);
        self.pending_reads = waiting;
        for r in done {
            self.answer_read(r.from, r.index, r.context);
        }
        if !self.pending_reads.is_empty() {
            self.start_read_round();
        }
    }

    /// Hand a confirmed read index to its requester: ourselves, or the
    /// follower that forwarded it.
    fn answer_read(&mut self, from: NodeId, index: u64, context: Vec<u8>) {
        if from == self.id {
            self.read_states.push(ReadState { index, context });
        } else {
            let mut resp = Message::new(MsgType::ReadIndexResponse, self.id, from, self.term);
            resp.index = index;
            resp.context = context;
            self.send(resp);
        }
    }

    fn step_candidate(&mut self, m: Message) -> bool {
        match m.typ {
            MsgType::Propose => false,
            MsgType::AppendEntries => {
                self.become_follower(m.term, Some(m.from));
                self.handle_append(m);
                true
            }
            MsgType::Heartbeat => {
                self.become_follower(m.term, Some(m.from));
                self.handle_heartbeat(m);
                true
            }
            MsgType::InstallSnapshot => {
                self.become_follower(m.term, Some(m.from));
                self.handle_snapshot(m);
                true
            }
            MsgType::RequestVoteResponse | MsgType::RequestPreVoteResponse => {
                let expect = if self.role == Role::PreCandidate {
                    MsgType::RequestPreVoteResponse
                } else {
                    MsgType::RequestVoteResponse
                };
                if m.typ != expect {
                    return true;
                }
                let granted = self.poll(m.from, !m.reject);
                let q = self.quorum();
                if granted >= q {
                    if self.role == Role::PreCandidate {
                        self.do_campaign(false, false);
                    } else {
                        self.become_leader();
                    }
                } else if self.rejections() >= q {
                    // Lost; return to follower in the current term.
                    self.become_follower(self.term, None);
                }
                true
            }
            _ => true,
        }
    }

    fn step_follower(&mut self, m: Message) -> bool {
        match m.typ {
            MsgType::Propose => {
                // Forward to the leader if we know one.
                match self.leader {
                    Some(l) => {
                        let mut f = m;
                        f.to = l;
                        f.term = self.term;
                        f.typ = MsgType::Propose;
                        self.send(f);
                        true
                    }
                    None => false,
                }
            }
            MsgType::AppendEntries => {
                self.election_elapsed = 0;
                self.leader = Some(m.from);
                self.handle_append(m);
                true
            }
            MsgType::Heartbeat => {
                self.election_elapsed = 0;
                self.leader = Some(m.from);
                self.handle_heartbeat(m);
                true
            }
            MsgType::InstallSnapshot => {
                self.election_elapsed = 0;
                self.leader = Some(m.from);
                self.handle_snapshot(m);
                true
            }
            MsgType::ReadIndex => match self.leader {
                // Forward only our own client's request. A request another
                // node forwarded to us arrived because it thought we were
                // leader; bouncing it on would let two followers with stale
                // leader hints ping-pong it forever.
                Some(l) if m.from == self.id && l != self.id => {
                    let mut f = m;
                    f.to = l;
                    f.term = self.term;
                    self.send(f);
                    true
                }
                _ => false,
            },
            MsgType::ReadIndexResponse => {
                self.read_states.push(ReadState {
                    index: m.index,
                    context: m.context,
                });
                true
            }
            MsgType::TimeoutNow => {
                if self.is_voter(self.id) {
                    // Leadership transfer: skip pre-vote and the lease check.
                    let mut hup = Message::new(MsgType::Hup, self.id, self.id, 0);
                    hup.context = b"transfer".to_vec();
                    self.step(hup);
                }
                true
            }
            _ => true,
        }
    }

    // ---- follower handlers -------------------------------------------

    fn handle_append(&mut self, m: Message) {
        if m.index < self.log.committed {
            // Stale; tell the leader where we are.
            let mut r = Message::new(MsgType::AppendResponse, self.id, m.from, self.term);
            r.index = self.log.committed;
            self.send(r);
            return;
        }
        match self
            .log
            .maybe_append(m.index, m.log_term, m.commit, &m.entries)
        {
            Some(last) => {
                let mut r = Message::new(MsgType::AppendResponse, self.id, m.from, self.term);
                r.index = last;
                self.send(r);
            }
            None => {
                let (hint, hint_term) = self.log.reject_hint(m.index, m.log_term);
                let mut r = Message::new(MsgType::AppendResponse, self.id, m.from, self.term);
                r.index = m.index;
                r.reject = true;
                r.reject_hint = hint;
                r.log_term = hint_term;
                self.send(r);
            }
        }
    }

    fn handle_heartbeat(&mut self, m: Message) {
        self.log.commit_to(m.commit);
        let mut r = Message::new(MsgType::HeartbeatResponse, self.id, m.from, self.term);
        r.context = m.context;
        self.send(r);
    }

    fn handle_snapshot(&mut self, m: Message) {
        let Some(snap) = m.snapshot else { return };
        let (idx, term) = (snap.meta.index, snap.meta.term);
        let mut r = Message::new(MsgType::AppendResponse, self.id, m.from, self.term);
        if idx <= self.log.committed {
            // Already have it.
            r.index = self.log.committed;
            self.send(r);
            return;
        }
        if self.log.matches(idx, term) {
            // Our log already contains the snapshot point: just commit to it.
            self.log.commit_to(idx);
            r.index = self.log.committed;
            self.send(r);
            return;
        }
        // Replace our state with the snapshot.
        let conf = snap.meta.conf.clone();
        self.log.restore(snap);
        self.prs.clear();
        let last = self.log.last_index();
        for v in &conf.voters {
            self.prs.insert(*v, Progress::new(last + 1, false));
        }
        for l in &conf.learners {
            self.prs.insert(*l, Progress::new(last + 1, true));
        }
        r.index = self.log.last_index();
        self.send(r);
    }
}

impl<S: Storage> RawNode<S> {
    /// Test and diagnostics helper: entries in `[lo, hi)` across storage and
    /// unstable.
    pub fn log_entries(&self, lo: u64, hi: u64) -> Result<Vec<Entry>, StorageError> {
        self.log.entries(lo, hi)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::MemStorage;

    fn node(id: NodeId, voters: &[NodeId]) -> RawNode<MemStorage> {
        let st = MemStorage::new_with_conf(ConfState {
            voters: voters.to_vec(),
            learners: vec![],
        });
        let mut cfg = Config::new(id);
        cfg.seed = 42;
        RawNode::new(cfg, st)
    }

    thread_local! {
        static READS: std::cell::RefCell<Vec<ReadState>> = const { std::cell::RefCell::new(Vec::new()) };
    }

    /// Persist and advance like an owner would; returns outgoing messages.
    /// Read states are collected in the thread-local `READS`.
    fn drain(n: &mut RawNode<MemStorage>, applied: &mut Vec<Entry>) -> Vec<Message> {
        if !n.has_ready() {
            return Vec::new();
        }
        let rd = n.ready();
        if let Some(s) = &rd.snapshot {
            n.log.storage.apply_snapshot(s.clone()).unwrap();
        }
        n.log.storage.append(&rd.entries).unwrap();
        if let Some(hs) = rd.hard_state {
            n.log.storage.set_hard_state(hs);
        }
        applied.extend(rd.committed_entries.iter().cloned());
        READS.with(|r| r.borrow_mut().extend(rd.read_states.iter().cloned()));
        let msgs = rd.messages.clone();
        n.advance(rd);
        msgs
    }

    #[test]
    fn single_node_elects_itself_and_commits() {
        let mut n = node(1, &[1]);
        let mut applied = Vec::new();
        for _ in 0..25 {
            n.tick();
        }
        assert_eq!(n.role, Role::Leader);
        assert!(n.propose(b"x".to_vec()));
        drain(&mut n, &mut applied);
        assert_eq!(
            applied
                .iter()
                .filter(|e| e.kind == EntryKind::Normal)
                .count(),
            1
        );
        assert_eq!(n.committed_index(), 2); // noop + x
    }

    /// Deliver all messages until quiet, then let leaders heartbeat (so
    /// followers learn the commit index), repeated a bounded number of rounds.
    fn settle(
        nodes: &mut BTreeMap<NodeId, RawNode<MemStorage>>,
        applied: &mut BTreeMap<NodeId, Vec<Entry>>,
    ) {
        for _ in 0..6 {
            loop {
                let mut any = false;
                let ids: Vec<NodeId> = nodes.keys().copied().collect();
                for id in &ids {
                    let msgs = drain(nodes.get_mut(id).unwrap(), applied.entry(*id).or_default());
                    for m in msgs {
                        any = true;
                        if let Some(t) = nodes.get_mut(&m.to) {
                            t.step(m);
                        }
                    }
                }
                if !any {
                    break;
                }
            }
            for n in nodes.values_mut() {
                if n.is_leader() {
                    let beat = Message::new(MsgType::Beat, n.id, n.id, 0);
                    n.step(beat);
                }
            }
        }
    }

    #[test]
    fn a_new_leader_is_caught_up_only_after_applying_its_noop() {
        let mut n = node(1, &[1]);
        for _ in 0..25 {
            n.tick();
        }
        assert_eq!(n.role, Role::Leader);
        // Elected, no-op appended, nothing applied yet.
        assert!(!n.leader_caught_up());
        let mut applied = Vec::new();
        drain(&mut n, &mut applied);
        assert!(applied.iter().any(|e| e.kind == EntryKind::Noop));
        assert!(n.leader_caught_up());
        n.become_follower(n.term + 1, None);
        assert!(!n.leader_caught_up());
    }

    #[test]
    fn three_nodes_elect_one_leader_and_replicate() {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&1].role, Role::Leader);
        assert_eq!(nodes[&2].leader, Some(1));
        assert_eq!(nodes[&3].leader, Some(1));
        assert!(nodes.get_mut(&1).unwrap().propose(b"a".to_vec()));
        assert!(nodes.get_mut(&1).unwrap().propose(b"b".to_vec()));
        settle(&mut nodes, &mut applied);
        for id in 1..=3 {
            let data: Vec<&[u8]> = applied[&id]
                .iter()
                .filter(|e| e.kind == EntryKind::Normal)
                .map(|e| e.data.as_slice())
                .collect();
            assert_eq!(data, [&b"a"[..], &b"b"[..]], "node {id}");
            assert_eq!(nodes[&id].committed_index(), 3);
        }
        // A follower forwards proposals to the leader.
        assert!(nodes.get_mut(&2).unwrap().propose(b"c".to_vec()));
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&3].committed_index(), 4);
    }

    #[test]
    fn follower_with_divergent_log_is_truncated() {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        // Partition node 3 and give it uncommitted garbage by making it a
        // candidate with a higher term and a local append in its own term.
        let n3 = nodes.remove(&3).unwrap();
        // Commit things on 1,2 while 3 is away.
        for i in 0..5 {
            assert!(nodes.get_mut(&1).unwrap().propose(vec![i]));
        }
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&2].committed_index(), 6);
        // Node 3 times out, pre-votes, gets rejected (log behind), stays follower.
        let mut n3 = n3;
        for _ in 0..40 {
            n3.tick();
        }
        nodes.insert(3, n3);
        settle(&mut nodes, &mut applied);
        assert_eq!(
            nodes[&1].role,
            Role::Leader,
            "pre-vote must not disrupt the leader"
        );
        assert_eq!(nodes[&3].committed_index(), 6);
        let e1 = nodes[&1].log_entries(1, 7).unwrap();
        let e3 = nodes[&3].log_entries(1, 7).unwrap();
        assert_eq!(e1, e3);
    }

    #[test]
    fn leader_without_quorum_steps_down() {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        let mut leader = nodes.remove(&1).unwrap();
        for _ in 0..25 {
            leader.tick();
            let _ = leader.ready(); // messages go nowhere
        }
        assert_eq!(leader.role, Role::Follower, "check quorum");
    }

    #[test]
    fn read_index_round_trip() {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        READS.with(|r| r.borrow_mut().clear());
        nodes.get_mut(&1).unwrap().read_index(b"r1".to_vec());
        settle(&mut nodes, &mut applied);
        let got = READS.with(|r| r.borrow().clone());
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].context, b"r1");
        assert_eq!(got[0].index, nodes[&1].committed_index());
    }

    /// A three-node cluster with node 1 elected and settled.
    fn three_with_leader() -> (
        BTreeMap<NodeId, RawNode<MemStorage>>,
        BTreeMap<NodeId, Vec<Entry>>,
    ) {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        // settle ends on a heartbeat tick: deliver it so the tests start quiet.
        let mut msgs = drain(nodes.get_mut(&1).unwrap(), applied.entry(1).or_default());
        while !msgs.is_empty() {
            msgs = deliver(&mut nodes, &mut applied, msgs);
        }
        READS.with(|r| r.borrow_mut().clear());
        (nodes, applied)
    }

    /// Hand each message to its target and return what the targets send back.
    fn deliver(
        nodes: &mut BTreeMap<NodeId, RawNode<MemStorage>>,
        applied: &mut BTreeMap<NodeId, Vec<Entry>>,
        msgs: Vec<Message>,
    ) -> Vec<Message> {
        let mut out = Vec::new();
        for m in msgs {
            let to = m.to;
            if let Some(t) = nodes.get_mut(&to) {
                t.step(m);
                out.extend(drain(t, applied.entry(to).or_default()));
            }
        }
        out
    }

    fn heartbeats(msgs: &[Message]) -> usize {
        msgs.iter().filter(|m| m.typ == MsgType::Heartbeat).count()
    }

    fn reads() -> Vec<Vec<u8>> {
        READS.with(|r| r.borrow().iter().map(|s| s.context.clone()).collect())
    }

    #[test]
    fn reads_that_arrive_during_a_round_share_the_next_one() {
        let (mut nodes, mut applied) = three_with_leader();
        let l = nodes.get_mut(&1).unwrap();
        l.read_index(b"r1".to_vec());
        let round1 = drain(l, applied.entry(1).or_default());
        assert_eq!(heartbeats(&round1), 2, "a lone read is sent at once");
        // Three more reads while round 1 is in flight: no new heartbeats.
        for c in [b"r2", b"r3", b"r4"] {
            l.read_index(c.to_vec());
        }
        let quiet = drain(l, applied.entry(1).or_default());
        assert_eq!(heartbeats(&quiet), 0, "reads wait for the round in flight");
        // Round 1's acks confirm r1 only, then start one round for r2..r4.
        let acks = deliver(&mut nodes, &mut applied, round1);
        let round2 = deliver(&mut nodes, &mut applied, acks);
        assert_eq!(reads(), vec![b"r1".to_vec()]);
        assert_eq!(
            heartbeats(&round2),
            2,
            "one round for the three waiting reads"
        );
        let acks = deliver(&mut nodes, &mut applied, round2);
        let after = deliver(&mut nodes, &mut applied, acks);
        assert_eq!(heartbeats(&after), 0, "nothing left to confirm");
        assert_eq!(
            reads(),
            vec![
                b"r1".to_vec(),
                b"r2".to_vec(),
                b"r3".to_vec(),
                b"r4".to_vec()
            ]
        );
    }

    #[test]
    fn a_lost_read_round_is_retried_on_the_next_heartbeat_tick() {
        let (mut nodes, mut applied) = three_with_leader();
        let l = nodes.get_mut(&1).unwrap();
        l.read_index(b"r".to_vec());
        let lost = drain(l, applied.entry(1).or_default());
        assert_eq!(heartbeats(&lost), 2);
        drop(lost);
        assert!(reads().is_empty());
        let l = nodes.get_mut(&1).unwrap();
        l.step(Message::new(MsgType::Beat, 1, 1, 0));
        let retry = drain(l, applied.entry(1).or_default());
        assert_eq!(heartbeats(&retry), 2);
        let acks = deliver(&mut nodes, &mut applied, retry);
        deliver(&mut nodes, &mut applied, acks);
        assert_eq!(reads(), vec![b"r".to_vec()]);
    }

    #[test]
    fn a_late_ack_of_an_earlier_round_does_not_confirm_a_later_read() {
        let (mut nodes, mut applied) = three_with_leader();
        let l = nodes.get_mut(&1).unwrap();
        l.read_index(b"r1".to_vec());
        let round1 = drain(l, applied.entry(1).or_default());
        let acks = deliver(&mut nodes, &mut applied, round1);
        let (from2, from3): (Vec<_>, Vec<_>) = acks.into_iter().partition(|m| m.from == 2);
        // Node 2's ack confirms round 1.
        deliver(&mut nodes, &mut applied, from2);
        assert_eq!(reads(), vec![b"r1".to_vec()]);
        // r2 arrives after round 1 was sent: it gets round 2, whose
        // heartbeats are lost.
        let l = nodes.get_mut(&1).unwrap();
        l.read_index(b"r2".to_vec());
        let lost = drain(l, applied.entry(1).or_default());
        assert_eq!(heartbeats(&lost), 2);
        // Node 3's late reply to round 1 says nothing about r2.
        assert!(from3.iter().all(|m| m.typ == MsgType::HeartbeatResponse));
        deliver(&mut nodes, &mut applied, from3);
        assert_eq!(reads(), vec![b"r1".to_vec()]);
    }

    #[test]
    fn a_new_leader_does_not_answer_reads_from_a_round_of_its_old_term() {
        let (mut nodes, mut applied) = three_with_leader();
        let l = nodes.get_mut(&1).unwrap();
        l.read_index(b"old".to_vec());
        let round = drain(l, applied.entry(1).or_default());
        let acks = deliver(&mut nodes, &mut applied, round);
        // Node 1 loses leadership before the acks arrive.
        let l = nodes.get_mut(&1).unwrap();
        let t = l.term + 1;
        l.become_follower(t, None);
        deliver(&mut nodes, &mut applied, acks);
        assert!(reads().is_empty(), "a deposed leader confirmed a read");
    }

    #[test]
    fn conf_change_adds_and_removes_a_node() {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        // Node 4 starts with the current membership known.
        nodes.insert(4, node(4, &[1, 2, 3]));
        let cc = ConfChange {
            kind: ConfChangeKind::AddVoter,
            node: 4,
        };
        assert!(nodes.get_mut(&1).unwrap().propose_conf_change(cc));
        settle(&mut nodes, &mut applied);
        // Owners apply conf changes when they see them committed.
        for id in [1, 2, 3] {
            let n = nodes.get_mut(&id).unwrap();
            let cs = n.apply_conf_change(cc);
            assert_eq!(cs.voters, vec![1, 2, 3, 4]);
        }
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&4].leader, Some(1));
        assert_eq!(nodes[&4].committed_index(), nodes[&1].committed_index());
        let rm = ConfChange {
            kind: ConfChangeKind::RemoveNode,
            node: 2,
        };
        assert!(nodes.get_mut(&1).unwrap().propose_conf_change(rm));
        settle(&mut nodes, &mut applied);
        for id in [1, 3, 4] {
            nodes.get_mut(&id).unwrap().apply_conf_change(rm);
        }
        nodes.remove(&2);
        assert!(nodes.get_mut(&1).unwrap().propose(b"after".to_vec()));
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&4].committed_index(), nodes[&1].committed_index());
    }

    #[test]
    fn leader_transfer() {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        nodes.get_mut(&1).unwrap().transfer_leader(2);
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&2].role, Role::Leader);
        assert_eq!(nodes[&1].role, Role::Follower);
        assert!(nodes[&2].term > nodes[&1].prev_hard.term || nodes[&1].leader == Some(2));
    }

    #[test]
    fn snapshot_catches_up_a_lagging_follower() {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        let n3 = nodes.remove(&3).unwrap();
        for i in 0..20u8 {
            assert!(nodes.get_mut(&1).unwrap().propose(vec![i]));
        }
        settle(&mut nodes, &mut applied);
        // Leader snapshots at its applied index and compacts its log.
        let (idx, conf) = {
            let l = &nodes[&1];
            (l.applied_index(), l.conf_state())
        };
        nodes[&1]
            .log
            .storage
            .create_snapshot(idx, conf, b"state".to_vec())
            .unwrap();
        nodes[&1].log.storage.compact(idx).unwrap();
        nodes.insert(3, n3);
        // Heartbeats make the leader notice 3 is behind and send a snapshot.
        for _ in 0..3 {
            nodes.get_mut(&1).unwrap().tick();
            settle(&mut nodes, &mut applied);
        }
        assert_eq!(nodes[&3].committed_index(), nodes[&1].committed_index());
        assert_eq!(nodes[&3].log.storage.snapshot().unwrap().data, b"state");
        // And it keeps replicating normally afterwards.
        assert!(nodes.get_mut(&1).unwrap().propose(b"z".to_vec()));
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&3].committed_index(), nodes[&1].committed_index());
    }

    /// A lost InstallSnapshot must not stall the follower forever: the
    /// leader gives up waiting after an election timeout of heartbeat
    /// replies and sends a new one. (Seen as a learner stuck at applied 0
    /// while a 5-node TPC-C cluster rebalanced.)
    #[test]
    fn a_lost_snapshot_is_sent_again() {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        let n3 = nodes.remove(&3).unwrap();
        for i in 0..20u8 {
            assert!(nodes.get_mut(&1).unwrap().propose(vec![i]));
        }
        settle(&mut nodes, &mut applied);
        let (idx, conf) = {
            let l = &nodes[&1];
            (l.applied_index(), l.conf_state())
        };
        nodes[&1]
            .log
            .storage
            .create_snapshot(idx, conf, b"state".to_vec())
            .unwrap();
        nodes[&1].log.storage.compact(idx).unwrap();
        nodes.insert(3, n3);
        // Deliver everything except InstallSnapshot to node 3, for a while.
        let mut dropped = 0;
        let mut empty = Vec::new();
        for _ in 0..30 {
            nodes.get_mut(&1).unwrap().tick();
            loop {
                let mut any = false;
                let ids: Vec<NodeId> = nodes.keys().copied().collect();
                for id in &ids {
                    empty.clear();
                    for m in drain(nodes.get_mut(id).unwrap(), &mut empty) {
                        any = true;
                        if m.typ == MsgType::InstallSnapshot && dropped == 0 {
                            dropped += 1;
                            continue;
                        }
                        if let Some(t) = nodes.get_mut(&m.to) {
                            t.step(m);
                        }
                    }
                }
                if !any {
                    break;
                }
            }
        }
        assert_eq!(dropped, 1, "the leader sent a snapshot");
        assert_eq!(nodes[&3].committed_index(), nodes[&1].committed_index());
        assert_eq!(nodes[&3].log.storage.snapshot().unwrap().data, b"state");
    }
}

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
    /// Max bytes of entry data per AppendEntries message. An append
    /// stops before the entry that would take it past this, but always
    /// carries at least one, so an entry larger than the cap still goes
    /// out (alone). The transport rejects a frame over 256 MiB, and 256
    /// entries of a large value each could reach that.
    pub max_bytes_per_msg: u64,
    /// Max in-flight append messages per follower in Replicate state.
    pub max_inflight: usize,
    /// Seed for the election-timeout randomization. `RawNode::new` mixes
    /// it with `id` through `election_rng`, so replicas given the same seed
    /// (say, the same clock reading) still draw different timeouts.
    pub seed: u64,
    /// This replica's incarnation, 0 for untracked. A replica removed and
    /// later re-created on the same node (same `id`, fresh state) must get
    /// a larger one: messages still in flight for the old replica, or from
    /// it, are then recognised and dropped instead of being applied to
    /// state they were never about. The owner keeps it across restarts.
    pub incarnation: u64,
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
            max_bytes_per_msg: 1 << 20,
            max_inflight: 64,
            seed: 0x5eed,
            incarnation: 0,
        }
    }
}

/// SplitMix64's output function: a bijection on `u64` whose output bits
/// each depend on every input bit.
fn splitmix64(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// The election timer's xorshift state for replica `id` given `seed`.
///
/// For one seed, distinct ids give distinct states: `splitmix64` is a
/// bijection, so `splitmix64(splitmix64(seed) ^ id)` differs whenever `id`
/// does. The only state xorshift cannot use, 0, is replaced by a constant,
/// so each seed has exactly one pair of ids that share a state: the id
/// whose mix is 0 and the id whose mix is the constant. Both are
/// pseudo-random 64-bit values (for seed 0, 0x83e8_2e7f_fba8_4e44 and
/// 0x2f16_7239_2d21_9359), never the small ids replicas use. The old state,
/// `seed ^ id * 0x9e37_79b9_7f4a_7c15 | 1`, was linear in the id, and the
/// server's seed XORed in the same product: the id cancelled, and replicas
/// that read the same clock drew the same timeouts forever (docs/flakes.md,
/// 2026-12-17 row). Here the id enters only after the seed has been
/// through `splitmix64`, and the result goes through it again, so a
/// caller that folds the id into the seed by XOR, product or sum does not
/// cancel it (`election_timers_survive_callers_that_fold_in_the_id`).
pub(crate) fn election_rng(seed: u64, id: NodeId) -> u64 {
    match splitmix64(splitmix64(seed) ^ id) {
        0 => 0x9e37_79b9_7f4a_7c15,
        s => s,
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
    /// The leader's heartbeat count when it last sent this follower a
    /// probe, an append (empty ones too) or a snapshot. Only the reply to
    /// a later heartbeat says that one was lost.
    sent_at_beat: u64,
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
            sent_at_beat: 0,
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
    acks: HashMap<NodeId, ()>,
}

/// Negative control for the Jepsen learner nemesis
/// (`scripts/negative-controls.sh`): only with the `negative-controls`
/// feature and `RKV_BREAK=learner-read-quorum`, learners' heartbeat replies
/// count toward a read quorum again, the stale-read bug fixed in 67b627e.
#[cfg(feature = "negative-controls")]
fn learners_confirm_reads() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("RKV_BREAK").is_ok_and(|v| v == "learner-read-quorum"))
}

#[cfg(not(feature = "negative-controls"))]
#[inline(always)]
fn learners_confirm_reads() -> bool {
    false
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
    /// Each peer's latest incarnation seen (see `Config::incarnation`).
    peer_inc: HashMap<NodeId, u64>,
    read_states: Vec<ReadState>,
    pending_reads: Vec<ReadIndexReq>,
    election_elapsed: usize,
    heartbeat_elapsed: usize,
    /// Heartbeat broadcasts this node has sent. Each heartbeat carries the
    /// count in `index` and the follower's reply carries it back.
    beat_seq: u64,
    randomized_timeout: usize,
    rng: u64,
    /// Test only: the state `new` seeded `rng` with, before any draw.
    #[cfg(test)]
    rng_seeded: u64,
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
        let rng = election_rng(cfg.seed, cfg.id);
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
            peer_inc: HashMap::new(),
            read_states: Vec::new(),
            pending_reads: Vec::new(),
            election_elapsed: 0,
            heartbeat_elapsed: 0,
            beat_seq: 0,
            randomized_timeout: 0,
            rng,
            #[cfg(test)]
            rng_seeded: rng,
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
    ///
    /// What the state machine holds was committed, so the commit index is
    /// raised to `index` first if the stored one is behind it and the log
    /// has the entry. The stored one can be behind: a hard state that moves
    /// only the commit index is written without a sync
    /// (`FileStorage::set_hard_state`), and a power loss can take it back.
    pub fn set_applied(&mut self, index: u64) {
        if index > self.log.committed && index <= self.log.last_index() {
            self.log.commit_to(index);
        }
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

    /// Test only: the election timer's state as `new` seeded it.
    #[cfg(test)]
    pub(crate) fn election_rng_seeded(&self) -> u64 {
        self.rng_seeded
    }

    /// Test only: the timer's state now, then the next `k` election
    /// timeouts it draws (advances the generator).
    #[cfg(test)]
    pub(crate) fn election_draws(&mut self, k: usize) -> (u64, Vec<usize>) {
        let state = self.rng;
        let draws = (0..k)
            .map(|_| {
                self.reset_randomized_timeout();
                self.randomized_timeout
            })
            .collect();
        (state, draws)
    }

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
        if !m.is_local() {
            m.from_inc = self.cfg.incarnation;
            m.to_inc = self.peer_inc.get(&m.to).copied().unwrap_or(0);
        }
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
        self.beat_seq += 1;
        for to in peers {
            let commit = self.prs[&to].matched.min(self.log.committed);
            let mut m = Message::new(MsgType::Heartbeat, self.id, to, self.term);
            m.index = self.beat_seq;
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
        let ents = self
            .log
            .entries(
                next,
                (next + self.cfg.max_entries_per_msg as u64).min(self.log.last_index() + 1),
            )
            .map(|ents| limit_bytes(ents, self.cfg.max_bytes_per_msg));
        match (prev_term, ents) {
            (Some(pt), Ok(ents)) => {
                let mut m = Message::new(MsgType::AppendEntries, self.id, to, self.term);
                m.index = prev_index;
                m.log_term = pt;
                m.entries = ents;
                m.commit = self.log.committed;
                let n = m.entries.len();
                let last = m.entries.last().map(|e| e.index);
                let beat = self.beat_seq;
                let pr = self.prs.get_mut(&to).unwrap();
                match pr.state {
                    ProgressState::Replicate => {
                        if let Some(l) = last {
                            pr.next = l + 1; // optimistic
                        }
                        if n > 0 {
                            pr.inflight += 1;
                        }
                        pr.sent_at_beat = beat;
                    }
                    ProgressState::Probe => {
                        pr.inflight = 1;
                        pr.sent_at_beat = beat;
                    }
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
                        let beat = self.beat_seq;
                        let pr = self.prs.get_mut(&to).unwrap();
                        pr.become_snapshot(idx);
                        pr.sent_at_beat = beat;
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
        if !m.is_local() && !self.check_incarnation(&m) {
            return true;
        }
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
                // A replica with no configuration (founded empty, waiting
                // for its leader's snapshot) never votes: if it once
                // acknowledged entries and lost them, its empty log would
                // let a candidate without them win.
                let configured = !self.prs.is_empty();
                let can_vote = configured
                    && (self.vote == Some(m.from)
                        || (self.vote.is_none() && self.leader.is_none())
                        || (m.typ == MsgType::RequestPreVote && m.term > self.term));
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

    /// Whether `m` is for this incarnation and from the sender's latest
    /// one; learns the sender's incarnation on the way. A dropped message
    /// addressed to an earlier incarnation of this replica is answered with
    /// `WrongIncarnation`, so its sender learns ours and starts over.
    fn check_incarnation(&mut self, m: &Message) -> bool {
        if m.from_inc != 0 {
            match self.peer_inc.get(&m.from).copied() {
                // From an earlier incarnation of the sender, still in flight.
                Some(k) if m.from_inc < k => return false,
                Some(k) if m.from_inc == k => {}
                known => {
                    self.peer_inc.insert(m.from, m.from_inc);
                    if known.is_some() {
                        // The peer was re-created: whatever we knew of its
                        // log is gone. Find its log again from scratch.
                        let next = self.log.last_index() + 1;
                        if let Some(pr) = self.prs.get_mut(&m.from) {
                            *pr = Progress::new(next, pr.is_learner);
                            pr.recent_active = true;
                        }
                    }
                }
            }
        }
        let me = self.cfg.incarnation;
        if m.to_inc != 0 && me != 0 && m.to_inc != me {
            // Meant for another incarnation of this replica, whose log and
            // vote this one does not have: acting on it could commit, vote
            // or append on a belief about state that is gone.
            if m.typ != MsgType::WrongIncarnation {
                let r = Message::new(MsgType::WrongIncarnation, self.id, m.from, self.term);
                self.send(r);
            }
            return false;
        }
        // A WrongIncarnation only carried the sender's incarnation.
        m.typ != MsgType::WrongIncarnation
    }

    fn step_leader(&mut self, m: Message) -> bool {
        match m.typ {
            MsgType::Beat => {
                self.bcast_heartbeat(Vec::new());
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
                let ctx = m.context.clone();
                self.pending_reads.push(ReadIndexReq {
                    from: m.from,
                    index: self.log.committed,
                    context: m.context,
                    acks: HashMap::new(),
                });
                self.bcast_heartbeat(ctx);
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
                // The follower answers in the order it was sent to. A reply
                // to a heartbeat that went out after the last probe, append
                // or snapshot, with no acknowledgement before it, means that
                // message or its acknowledgement was lost: clear the probe
                // or pipeline that waits on it. A reply to an earlier
                // heartbeat means nothing of the kind. The follower may only
                // be slow, with the append still in its queue, and sending
                // the same entries again for every such reply fills that
                // queue with copies. (0: a peer that does not echo.)
                let fresh = m.index == 0 || m.index > pr.sent_at_beat;
                match pr.state {
                    ProgressState::Probe if fresh => pr.inflight = 0,
                    ProgressState::Replicate if fresh && pr.inflight >= self.cfg.max_inflight => {
                        pr.inflight = 0
                    }
                    // Nothing else un-pauses a follower whose snapshot was
                    // dropped: there is no transport failure report. After
                    // an election timeout's worth of such replies with no
                    // acknowledgement, probe again; the probe's rejection
                    // leads back to a fresh snapshot.
                    ProgressState::Snapshot if fresh => {
                        pr.beats_since_snapshot += 1;
                        if pr.beats_since_snapshot >= self.cfg.election_tick {
                            pr.become_probe();
                        }
                    }
                    _ => {}
                }
                if pr.matched < self.log.last_index() {
                    // With nothing new to send, an empty append asks the
                    // follower where it is: only worth it after a loss.
                    self.send_append(m.from, fresh);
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

    fn ack_read_index(&mut self, from: NodeId, ctx: &[u8]) {
        // Only voters make a quorum. Learners get heartbeats too, and their
        // replies must not count: leader plus learner is not a majority.
        if !self.is_voter(from) && !learners_confirm_reads() {
            return;
        }
        let q = self.quorum();
        let mut ready = Vec::new();
        for r in &mut self.pending_reads {
            if r.context == ctx {
                r.acks.insert(from, ());
                r.acks.insert(self.id, ());
                if r.acks.len() >= q {
                    ready.push(r.context.clone());
                }
            }
        }
        if ready.is_empty() {
            return;
        }
        // Reads are answered in order; everything up to the acked one is safe.
        let mut i = 0;
        while i < self.pending_reads.len() {
            if ready.contains(&self.pending_reads[i].context) {
                let drained: Vec<ReadIndexReq> = self.pending_reads.drain(..=i).collect();
                for r in drained {
                    self.answer_read(r.from, r.index, r.context);
                }
                i = 0;
            } else {
                i += 1;
            }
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
        // A heartbeat carries min(what the leader believes we matched, its
        // commit). If our log is shorter than that, the belief is stale: this
        // replica lost its log (a removed replica re-created empty at the
        // same address, say, while the leader still has messages in flight
        // for the old one). Leave our commit alone; the next append finds
        // where the logs really diverge.
        if m.commit <= self.log.last_index() {
            self.log.commit_to(m.commit);
        }
        let mut r = Message::new(MsgType::HeartbeatResponse, self.id, m.from, self.term);
        // Say which heartbeat this answers (see `Progress::sent_at_beat`).
        r.index = m.index;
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

/// The longest prefix of `ents` whose data fits in `max_bytes`, and never
/// fewer than one entry.
fn limit_bytes(mut ents: Vec<Entry>, max_bytes: u64) -> Vec<Entry> {
    let mut total = 0u64;
    let keep = ents
        .iter()
        .position(|e| {
            total += e.data.len() as u64;
            total > max_bytes
        })
        .unwrap_or(ents.len())
        .max(1);
    ents.truncate(keep);
    ents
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

    /// Callers that fold the id into the seed themselves, as the server's
    /// seed once did (`clock ^ id * K`), must not cancel it: for ids 1..64
    /// under each seed shape, every replica gets its own timer state and
    /// its own first 12 timeouts, and any two states differ in at least 8
    /// bits (a mix linear in the id leaves states a few low bits apart).
    #[test]
    fn election_timers_survive_callers_that_fold_in_the_id() {
        const K: u64 = 0x9e37_79b9_7f4a_7c15;
        type Shape = fn(u64, NodeId) -> u64;
        let shapes: [(&str, Shape); 6] = [
            ("clock", |c, _| c),
            ("clock ^ id", |c, id| c ^ id),
            ("clock ^ id*K", |c, id| c ^ id.wrapping_mul(K)),
            ("clock + id", |c, id| c.wrapping_add(id)),
            ("clock - id", |c, id| c.wrapping_sub(id)),
            ("clock + id*10us", |c, id| c.wrapping_add(id * 10_000)),
        ];
        let voters: Vec<NodeId> = (1..=64).collect();
        for clock in [0, 1, 42, 1_767_225_600_123_456_789u64] {
            for (name, shape) in shapes {
                let mut states = Vec::new();
                let mut runs = std::collections::BTreeSet::new();
                for &id in &voters {
                    let st = MemStorage::new_with_conf(ConfState {
                        voters: voters.clone(),
                        learners: vec![],
                    });
                    let mut cfg = Config::new(id);
                    cfg.seed = shape(clock, id);
                    let mut n = RawNode::new(cfg, st);
                    let state = n.election_rng_seeded();
                    assert_eq!(state, election_rng(shape(clock, id), id));
                    // The live generator, not only the record: `new` drew a
                    // few timeouts from `state` with the node's own step.
                    let live = n.rng;
                    n.rng = state;
                    let seeded_from_state = (0..=4).any(|_| {
                        let hit = n.rng == live;
                        n.next_rand();
                        hit
                    });
                    assert!(
                        seeded_from_state,
                        "{name} at {clock}: node {id}'s live timer is not seeded from {state:#x}"
                    );
                    n.rng = live;
                    let (_, draws) = n.election_draws(12);
                    assert!(
                        runs.insert(draws),
                        "{name} at {clock}: node {id} repeats a run of timeouts"
                    );
                    for (other, s) in &states {
                        let bits = (state ^ s).count_ones();
                        assert!(
                            bits >= 8,
                            "{name} at {clock}: nodes {other} and {id} differ in {bits} bits"
                        );
                    }
                    states.push((id, state));
                }
            }
        }
    }

    /// The one pair of ids `election_rng`'s doc names for seed 0: the id
    /// whose mix is 0 shares the constant's state with the id whose mix is
    /// the constant.
    #[test]
    fn election_rng_has_its_documented_collision_pair() {
        let (a, b) = (0x83e8_2e7f_fba8_4e44, 0x2f16_7239_2d21_9359);
        assert_ne!(election_rng(0, a), 0);
        assert_eq!(election_rng(0, a), election_rng(0, b));
        assert_eq!(election_rng(0, a), 0x9e37_79b9_7f4a_7c15);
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

    /// Voters 1, 2, 3 and learner 4; the leader's heartbeats reach only the
    /// learner for now. Leader plus learner is two acks, which is not a
    /// majority of the voters, so the read must wait for a voter.
    #[test]
    fn a_learner_does_not_count_toward_a_read_index_quorum() {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        nodes.insert(4, node(4, &[1, 2, 3]));
        let cc = ConfChange {
            kind: ConfChangeKind::AddLearner,
            node: 4,
        };
        assert!(nodes.get_mut(&1).unwrap().propose_conf_change(cc));
        settle(&mut nodes, &mut applied);
        for n in nodes.values_mut() {
            n.apply_conf_change(cc);
        }
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&1].role, Role::Leader);

        READS.with(|r| r.borrow_mut().clear());
        nodes.get_mut(&1).unwrap().read_index(b"r".to_vec());
        // Deliver only between the leader and the learner; hold the rest.
        let mut held = Vec::new();
        for _ in 0..5 {
            for id in [1, 2, 3, 4] {
                let msgs = drain(nodes.get_mut(&id).unwrap(), applied.entry(id).or_default());
                for m in msgs {
                    if [m.from, m.to].iter().all(|x| [1, 4].contains(x)) {
                        nodes.get_mut(&m.to).unwrap().step(m);
                    } else {
                        held.push(m);
                    }
                }
            }
        }
        assert!(
            READS.with(|r| r.borrow().is_empty()),
            "a read was confirmed by the leader and a learner alone"
        );
        // The voters' heartbeats arrive late: now a voter majority acks.
        for m in held {
            nodes.get_mut(&m.to).unwrap().step(m);
        }
        settle(&mut nodes, &mut applied);
        let got = READS.with(|r| r.borrow().clone());
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].context, b"r");
    }

    #[test]
    fn a_heartbeat_commit_beyond_the_log_is_ignored_not_fatal() {
        // An empty replica (a removed learner re-created at the same address)
        // gets a heartbeat sent for its previous incarnation, which had
        // matched 256 entries. It is in no group: it waits to be added.
        let mut n = node(4, &[]);
        // It already holds 3 entries nobody has told it are committed, so
        // ignoring the heartbeat's commit (0) differs from clamping it to
        // the log's end (3): those entries were never checked against the
        // leader's log, and must not be committed on the old belief.
        let mut app = Message::new(MsgType::AppendEntries, 1, 4, 2);
        app.entries = (1..=3)
            .map(|i| Entry {
                term: 2,
                index: i,
                kind: EntryKind::Normal,
                data: vec![],
            })
            .collect();
        n.step(app);
        drain(&mut n, &mut Vec::new());
        assert_eq!((n.log.last_index(), n.committed_index()), (3, 0));
        let mut hb = Message::new(MsgType::Heartbeat, 1, 4, 2);
        hb.commit = 256;
        n.step(hb);
        assert_eq!(n.committed_index(), 0, "the stale commit was applied");
        let out = drain(&mut n, &mut Vec::new());
        assert!(
            out.iter()
                .any(|m| m.typ == MsgType::HeartbeatResponse && m.to == 1),
            "it still answers the heartbeat"
        );
        // The leader's next append, from where it thinks we are, is refused
        // with our real last index, so it backs off to what we have.
        let mut app = Message::new(MsgType::AppendEntries, 1, 4, 2);
        app.index = 256;
        app.log_term = 2;
        app.commit = 256;
        n.step(app);
        let out = drain(&mut n, &mut Vec::new());
        let r = out
            .iter()
            .find(|m| m.typ == MsgType::AppendResponse)
            .expect("an append response");
        assert!(r.reject);
        assert_eq!(n.committed_index(), 0);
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

    /// Three voters with incarnations 10, 20, 30; node 1 elected and settled.
    fn three_with_incarnations() -> (
        BTreeMap<NodeId, RawNode<MemStorage>>,
        BTreeMap<NodeId, Vec<Entry>>,
    ) {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> = (1..=3)
            .map(|i| {
                let mut n = node(i, &[1, 2, 3]);
                n.cfg.incarnation = 10 * i;
                (i, n)
            })
            .collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        for _ in 0..20 {
            assert!(nodes.get_mut(&1).unwrap().propose(b"x".to_vec()));
        }
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&1].peer_inc.get(&2), Some(&20));
        (nodes, applied)
    }

    #[test]
    fn a_message_for_an_earlier_incarnation_is_dropped_and_answered() {
        let (nodes, _) = three_with_incarnations();
        let term = nodes[&1].term;
        let commit = nodes[&1].committed_index();
        // Node 2 is retired and re-created: same id, empty, incarnation 21.
        let mut n2 = node(2, &[1, 2, 3]);
        n2.cfg.incarnation = 21;
        let before = (
            n2.term,
            n2.vote,
            n2.log.last_index(),
            n2.committed_index(),
            n2.role,
        );
        for typ in [
            MsgType::AppendEntries,
            MsgType::Heartbeat,
            MsgType::InstallSnapshot,
            MsgType::RequestVote,
            MsgType::RequestPreVote,
            MsgType::TimeoutNow,
            MsgType::AppendResponse,
            MsgType::HeartbeatResponse,
            MsgType::RequestVoteResponse,
            MsgType::RequestPreVoteResponse,
            MsgType::ReadIndex,
            MsgType::ReadIndexResponse,
        ] {
            // What node 1 had in flight for the old node 2.
            let mut m = Message::new(typ, 1, 2, term + 1);
            m.from_inc = 10;
            m.to_inc = 20;
            m.index = commit;
            m.log_term = term;
            m.commit = commit;
            m.context = b"r".to_vec();
            m.entries = vec![Entry {
                term,
                index: 1,
                kind: EntryKind::Normal,
                data: vec![],
            }];
            if typ == MsgType::InstallSnapshot {
                m.snapshot = Some(Snapshot {
                    meta: crate::raft::SnapshotMeta {
                        index: commit,
                        term,
                        conf: ConfState {
                            voters: vec![1, 2, 3],
                            learners: vec![],
                        },
                    },
                    data: vec![],
                });
            }
            n2.step(m);
            let after = (
                n2.term,
                n2.vote,
                n2.log.last_index(),
                n2.committed_index(),
                n2.role,
            );
            assert_eq!(after, before, "{typ:?} changed the new replica");
            let out = drain(&mut n2, &mut Vec::new());
            assert_eq!(out.len(), 1, "{typ:?}: {out:?}");
            assert_eq!(
                (out[0].typ, out[0].to, out[0].from_inc, out[0].to_inc),
                (MsgType::WrongIncarnation, 1, 21, 10),
                "{typ:?}"
            );
            assert!(n2.read_states.is_empty());
        }
    }

    #[test]
    fn a_leader_starts_over_with_a_new_incarnation_and_ignores_the_old_one() {
        let (mut nodes, mut applied) = three_with_incarnations();
        let commit = nodes[&1].committed_index();
        assert!(nodes[&1].prs[&2].matched >= commit);
        let mut n2 = node(2, &[1, 2, 3]);
        n2.cfg.incarnation = 21;
        nodes.insert(2, n2);
        applied.remove(&2);
        // The leader's heartbeat (to incarnation 20) is refused; the
        // refusal tells the leader about 21, and it forgets what it knew.
        let l = nodes.get_mut(&1).unwrap();
        l.step(Message::new(MsgType::Beat, 1, 1, 0));
        let beats = drain(l, applied.entry(1).or_default());
        let to2: Vec<Message> = beats.into_iter().filter(|m| m.to == 2).collect();
        assert!(to2.iter().all(|m| m.to_inc == 20));
        let refusals = deliver(&mut nodes, &mut applied, to2);
        assert!(refusals.iter().all(|m| m.typ == MsgType::WrongIncarnation));
        deliver(&mut nodes, &mut applied, refusals);
        assert_eq!(nodes[&1].peer_inc.get(&2), Some(&21));
        assert_eq!(nodes[&1].prs[&2].matched, 0);
        // A reply the old node 2 sent before it went, arriving late: it
        // must not restore what the leader believed about the old log.
        let mut late = Message::new(MsgType::AppendResponse, 2, 1, nodes[&1].term);
        late.from_inc = 20;
        late.to_inc = 10;
        late.index = commit;
        nodes.get_mut(&1).unwrap().step(late);
        assert_eq!(nodes[&1].prs[&2].matched, 0);
        // From here the new node 2 is caught up like any empty replica.
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&2].committed_index(), nodes[&1].committed_index());
        assert_eq!(nodes[&1].prs[&2].matched, nodes[&1].log.last_index());
    }

    #[test]
    fn a_wrong_incarnation_reply_only_carries_the_senders_incarnation() {
        let (mut nodes, _) = three_with_incarnations();
        let l = nodes.get_mut(&1).unwrap();
        let term = l.term;
        assert!(l.is_leader());
        // From a re-created node 2 whose term is far ahead: it must not
        // depose the leader or move its term, only teach it incarnation 21.
        let mut r = Message::new(MsgType::WrongIncarnation, 2, 1, term + 5);
        r.from_inc = 21;
        r.to_inc = 10;
        l.step(r);
        assert_eq!(l.term, term);
        assert!(l.is_leader());
        assert_eq!(l.peer_inc.get(&2), Some(&21));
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

    /// At a restart the state machine can hold more than the stored commit
    /// index says is committed (that index is written without a sync).
    /// `set_applied` raises the commit index to what was applied, so those
    /// entries are not delivered again; an index past the log is ignored.
    #[test]
    fn set_applied_raises_a_stored_commit_index_that_is_behind() {
        let st = MemStorage::new_with_conf(ConfState {
            voters: vec![1, 2, 3],
            learners: vec![],
        });
        let ents: Vec<Entry> = (1..=5)
            .map(|index| Entry {
                term: 1,
                index,
                kind: EntryKind::Normal,
                data: vec![index as u8],
            })
            .collect();
        st.append(&ents).unwrap();
        st.set_hard_state(HardState {
            term: 1,
            vote: None,
            commit: 2,
        });
        let mut cfg = Config::new(1);
        cfg.seed = 42;
        let mut n = RawNode::new(cfg, st);
        assert_eq!((n.committed_index(), n.applied_index()), (2, 0));
        n.set_applied(9);
        assert_eq!(
            (n.committed_index(), n.applied_index()),
            (2, 0),
            "an index past the log"
        );
        n.set_applied(4);
        assert_eq!((n.committed_index(), n.applied_index()), (4, 4));
        assert!(
            n.ready().committed_entries.is_empty(),
            "applied entries were delivered again"
        );
        // Not behind: unchanged from before.
        n.set_applied(3);
        assert_eq!((n.committed_index(), n.applied_index()), (4, 4));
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

    /// A replica founded empty (no snapshot, no membership applied) at
    /// `term`, as a node founds one on a leader's `FoundReplica`.
    fn configless(id: NodeId, term: u64) -> RawNode<MemStorage> {
        let n = node(id, &[]);
        n.log.storage.set_hard_state(HardState {
            term,
            vote: None,
            commit: 0,
        });
        let mut cfg = Config::new(id);
        cfg.seed = 42;
        RawNode::new(cfg, n.log.storage.clone())
    }

    fn vote_request(typ: MsgType, from: NodeId, to: NodeId, term: u64) -> Message {
        let mut m = Message::new(typ, from, to, term);
        m.index = 0;
        m.log_term = 0;
        m
    }

    fn snapshot_from(leader: NodeId, to: NodeId, term: u64, voters: &[NodeId]) -> Message {
        let mut m = Message::new(MsgType::InstallSnapshot, leader, to, term);
        m.snapshot = Some(Snapshot {
            meta: crate::raft::SnapshotMeta {
                index: 5,
                term,
                conf: ConfState {
                    voters: voters.to_vec(),
                    learners: vec![],
                },
            },
            data: b"state".to_vec(),
        });
        m
    }

    /// The classic hazard: an empty voter grants any candidate its vote,
    /// and if it once acknowledged entries and lost them, a candidate
    /// without them can win. A replica with no configuration says no to
    /// votes and pre-votes; once a snapshot gives it one, it votes again.
    #[test]
    fn a_replica_with_no_configuration_refuses_votes_and_pre_votes() {
        let mut n = configless(3, 0);
        let mut applied = Vec::new();
        for (typ, resp) in [
            (MsgType::RequestPreVote, MsgType::RequestPreVoteResponse),
            (MsgType::RequestVote, MsgType::RequestVoteResponse),
        ] {
            n.step(vote_request(typ, 1, 3, 2));
            let out = drain(&mut n, &mut applied);
            let r: Vec<&Message> = out.iter().filter(|m| m.typ == resp).collect();
            assert_eq!(r.len(), 1, "{typ:?}: {out:?}");
            assert!(
                r[0].reject,
                "a replica with no configuration granted a {typ:?}"
            );
        }
        assert_eq!(n.hard_state().vote, None);
        // The control: with a configuration from a leader's snapshot, the
        // same replica grants a vote to an up-to-date candidate.
        n.step(snapshot_from(1, 3, 2, &[1, 2, 3]));
        drain(&mut n, &mut applied);
        let mut v = vote_request(MsgType::RequestVote, 2, 3, 3);
        v.index = 5;
        v.log_term = 2;
        // A transfer's vote: past the leader lease the snapshot started.
        v.context = b"transfer".to_vec();
        n.step(v);
        let out = drain(&mut n, &mut applied);
        assert!(
            out.iter()
                .any(|m| m.typ == MsgType::RequestVoteResponse && !m.reject),
            "{out:?}"
        );
    }

    #[test]
    fn a_replica_with_no_configuration_never_campaigns() {
        let mut n = configless(3, 4);
        let mut applied = Vec::new();
        for _ in 0..(n.cfg.election_tick * 10) {
            n.tick();
        }
        n.campaign();
        let out = drain(&mut n, &mut applied);
        assert!(
            !out.iter()
                .any(|m| matches!(m.typ, MsgType::RequestVote | MsgType::RequestPreVote)),
            "{out:?}"
        );
        assert_eq!(n.role, Role::Follower);
        assert_eq!(n.term(), 4);
    }

    /// Founded at the confirming leader's term, it takes nothing from a
    /// leader of an earlier term: not a snapshot, not entries.
    #[test]
    fn a_replica_with_no_configuration_takes_state_only_from_a_leader_at_its_term_or_later() {
        let mut n = configless(3, 5);
        let mut applied = Vec::new();
        n.step(snapshot_from(1, 3, 4, &[1, 2, 3]));
        let mut a = Message::new(MsgType::AppendEntries, 1, 3, 4);
        a.entries = vec![Entry {
            term: 4,
            index: 1,
            kind: EntryKind::Normal,
            data: b"x".to_vec(),
        }];
        a.commit = 1;
        n.step(a);
        drain(&mut n, &mut applied);
        assert_eq!(n.log.last_index(), 0);
        assert_eq!(n.committed_index(), 0);
        assert_eq!(n.conf_state().voters, Vec::<NodeId>::new());
        assert_eq!(n.term(), 5);
        // From the leader at the founding term: taken.
        n.step(snapshot_from(2, 3, 5, &[1, 2, 3]));
        drain(&mut n, &mut applied);
        assert_eq!(n.committed_index(), 5);
        assert_eq!(n.conf_state().voters, vec![1, 2, 3]);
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

    /// Node 3 is slow, not cut off: what is sent to it waits in `queue`
    /// and it handles `per_round` of those, oldest first, for each tick of
    /// the leader. What it is sent, heartbeats aside, is also copied to
    /// `sent`.
    fn run_with_a_slow_third_node(
        nodes: &mut BTreeMap<NodeId, RawNode<MemStorage>>,
        queue: &mut std::collections::VecDeque<Message>,
        sent: &mut Vec<Message>,
        rounds: usize,
        per_round: usize,
    ) {
        let mut sink = Vec::new();
        for _ in 0..rounds {
            nodes.get_mut(&1).unwrap().tick();
            let mut handled = 0;
            loop {
                let mut any = false;
                for id in [1, 2, 3] {
                    sink.clear();
                    for m in drain(nodes.get_mut(&id).unwrap(), &mut sink) {
                        any = true;
                        if m.to == 3 {
                            if m.typ != MsgType::Heartbeat {
                                sent.push(m.clone());
                            }
                            queue.push_back(m);
                        } else {
                            nodes.get_mut(&m.to).unwrap().step(m);
                        }
                    }
                }
                while handled < per_round {
                    let Some(m) = queue.pop_front() else { break };
                    nodes.get_mut(&3).unwrap().step(m);
                    handled += 1;
                    any = true;
                }
                if !any {
                    break;
                }
            }
        }
    }

    #[test]
    fn late_heartbeat_replies_do_not_make_the_leader_send_the_log_again() {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        // Node 3 misses 40 entries.
        let n3 = nodes.remove(&3).unwrap();
        for i in 0..40u8 {
            assert!(nodes.get_mut(&1).unwrap().propose(vec![i]));
            settle(&mut nodes, &mut applied);
        }
        nodes.insert(3, n3);
        // It comes back with 50 heartbeats waiting, then handles one
        // message for each heartbeat the leader sends: it never gets ahead
        // of its queue, so every heartbeat it answers is older than the
        // append the leader has waiting for it further back.
        let mut queue: std::collections::VecDeque<Message> = Default::default();
        let mut sent = Vec::new();
        run_with_a_slow_third_node(&mut nodes, &mut queue, &mut sent, 50, 0);
        run_with_a_slow_third_node(&mut nodes, &mut queue, &mut sent, 400, 1);
        let mut times_sent: BTreeMap<u64, usize> = BTreeMap::new();
        for e in sent.iter().flat_map(|m| &m.entries) {
            *times_sent.entry(e.index).or_default() += 1;
        }
        assert_eq!(times_sent.len(), 40, "all 40 entries were sent to it");
        let worst = times_sent.values().copied().max().unwrap();
        assert_eq!(
            worst,
            1,
            "an entry went to the slow follower {worst} times ({} messages in all)",
            sent.len()
        );
        // Slow is not stuck: it has everything once it gets through its queue.
        for m in queue {
            nodes.get_mut(&3).unwrap().step(m);
        }
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&3].committed_index(), nodes[&1].committed_index());
        assert_eq!(nodes[&3].log.last_index(), nodes[&1].log.last_index());
    }

    #[test]
    fn a_slow_follower_is_sent_one_window_of_appends_and_no_more() {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        // Node 3 is caught up and falls 200 heartbeats behind. All it
        // answers below are those heartbeats, each older than every append.
        let mut queue: std::collections::VecDeque<Message> = Default::default();
        let mut sent = Vec::new();
        run_with_a_slow_third_node(&mut nodes, &mut queue, &mut sent, 200, 0);
        assert!(sent.is_empty(), "{sent:?}");

        // Five appends in flight, far from a full window: a late reply is
        // no reason to ask the follower where it is.
        for i in 0..5u8 {
            assert!(nodes.get_mut(&1).unwrap().propose(vec![i]));
        }
        run_with_a_slow_third_node(&mut nodes, &mut queue, &mut sent, 30, 1);
        assert_eq!(sent.len(), 5, "{sent:?}");
        assert!(sent.iter().all(|m| m.entries.len() == 1), "{sent:?}");

        // 300 more proposals while it answers 60 more of the old
        // heartbeats: the window fills and stays shut.
        for i in 0..60u8 {
            for j in 0..5u8 {
                assert!(nodes.get_mut(&1).unwrap().propose(vec![i, j]));
            }
            run_with_a_slow_third_node(&mut nodes, &mut queue, &mut sent, 1, 1);
        }
        let window = Config::new(1).max_inflight;
        assert!(sent.iter().all(|m| m.typ == MsgType::AppendEntries));
        assert_eq!(sent.len(), window, "appends sent to the slow follower");
        let entries: usize = sent.iter().map(|m| m.entries.len()).sum();
        assert_eq!(entries, window, "one entry each, none twice");

        // It gets the rest once it gets through its queue.
        for m in queue {
            nodes.get_mut(&3).unwrap().step(m);
        }
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&3].committed_index(), nodes[&1].committed_index());
        assert_eq!(nodes[&3].log.last_index(), nodes[&1].log.last_index());
    }

    #[test]
    fn late_heartbeat_replies_do_not_count_against_a_snapshot_in_flight() {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        // Node 3 misses 20 entries, which the leader then compacts away.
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
        // It comes back 100 heartbeats behind and handles one message a
        // round. When the leader finds out that it needs the snapshot, the
        // snapshot joins the queue behind 100 heartbeats sent before it.
        let mut queue: std::collections::VecDeque<Message> = Default::default();
        let mut sent = Vec::new();
        run_with_a_slow_third_node(&mut nodes, &mut queue, &mut sent, 100, 0);
        let mut rounds = 0;
        while !sent.iter().any(|m| m.typ == MsgType::InstallSnapshot) {
            run_with_a_slow_third_node(&mut nodes, &mut queue, &mut sent, 1, 1);
            rounds += 1;
            assert!(rounds < 400, "the leader never sent a snapshot: {sent:?}");
        }
        let before = sent.len();
        // More entries for the leader to send once the snapshot is in.
        for i in 0..5u8 {
            assert!(nodes.get_mut(&1).unwrap().propose(vec![i]));
        }
        // 40 more of the heartbeats queued ahead of the snapshot, twice
        // the replies that used to make the leader give up on it.
        assert!(queue.iter().take(40).all(|m| m.typ == MsgType::Heartbeat));
        run_with_a_slow_third_node(&mut nodes, &mut queue, &mut sent, 40, 1);
        assert_eq!(
            sent.len(),
            before,
            "sent while the snapshot was on its way: {:?}",
            &sent[before..]
        );
        for m in queue {
            nodes.get_mut(&3).unwrap().step(m);
        }
        settle(&mut nodes, &mut applied);
        assert_eq!(nodes[&3].committed_index(), nodes[&1].committed_index());
        assert_eq!(nodes[&3].log.storage.snapshot().unwrap().data, b"state");
    }

    /// Every append to node 3 is lost for four rounds while heartbeats get
    /// through; then it must catch up. With `echo` off, node 3's replies
    /// carry no heartbeat count, as a peer built before the count would.
    fn a_lost_append_is_sent_again(echo: bool) {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> =
            (1..=3).map(|i| (i, node(i, &[1, 2, 3]))).collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        assert!(nodes.get_mut(&1).unwrap().propose(b"lost".to_vec()));
        let mut dropped = 0;
        let mut sink = Vec::new();
        for round in 0..12 {
            nodes.get_mut(&1).unwrap().tick();
            loop {
                let mut any = false;
                for id in [1, 2, 3] {
                    sink.clear();
                    for mut m in drain(nodes.get_mut(&id).unwrap(), &mut sink) {
                        any = true;
                        if m.to == 3 && m.typ == MsgType::AppendEntries && round < 4 {
                            dropped += 1;
                            continue;
                        }
                        if m.typ == MsgType::HeartbeatResponse {
                            assert!(m.index > 0, "a reply names its heartbeat");
                            if !echo {
                                m.index = 0;
                            }
                        }
                        nodes.get_mut(&m.to).unwrap().step(m);
                    }
                }
                if !any {
                    break;
                }
            }
        }
        assert!(dropped >= 1, "an append to node 3 was lost");
        assert_eq!(nodes[&3].committed_index(), nodes[&1].committed_index());
        assert_eq!(nodes[&3].log.last_index(), nodes[&1].log.last_index());
    }

    #[test]
    fn a_lost_append_is_sent_again_after_a_later_heartbeat() {
        a_lost_append_is_sent_again(true);
    }

    #[test]
    fn a_reply_without_a_heartbeat_count_still_gets_a_lost_append_sent_again() {
        a_lost_append_is_sent_again(false);
    }

    #[test]
    fn limit_bytes_keeps_the_longest_prefix_that_fits_and_at_least_one() {
        let ents = |sizes: &[usize]| -> Vec<Entry> {
            sizes
                .iter()
                .enumerate()
                .map(|(i, &n)| Entry {
                    index: i as u64 + 1,
                    data: vec![0; n],
                    ..Default::default()
                })
                .collect()
        };
        let lens = |v: Vec<Entry>| v.iter().map(|e| e.data.len()).collect::<Vec<_>>();
        assert_eq!(lens(limit_bytes(ents(&[400, 400, 400]), 1000)), [400, 400]);
        // Exactly the cap fits.
        assert_eq!(lens(limit_bytes(ents(&[500, 500, 1]), 1000)), [500, 500]);
        // One entry over the cap still goes, alone.
        assert_eq!(lens(limit_bytes(ents(&[3000, 1]), 1000)), [3000]);
        assert_eq!(lens(limit_bytes(ents(&[10, 10, 10]), 1000)), [10, 10, 10]);
        assert!(limit_bytes(Vec::new(), 1000).is_empty());
    }

    /// Node 3 misses `sizes.len()` entries of those sizes, then comes back;
    /// returns the appends the leader sent it while it caught up. Every
    /// node's `max_bytes_per_msg` is `cap`.
    fn catch_up_after_missing(sizes: &[usize], cap: u64) -> Vec<Message> {
        let mut nodes: BTreeMap<NodeId, RawNode<MemStorage>> = (1..=3)
            .map(|i| {
                let mut n = node(i, &[1, 2, 3]);
                n.cfg.max_bytes_per_msg = cap;
                (i, n)
            })
            .collect();
        let mut applied: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
        nodes.get_mut(&1).unwrap().campaign();
        settle(&mut nodes, &mut applied);
        let n3 = nodes.remove(&3).unwrap();
        for (i, &n) in sizes.iter().enumerate() {
            assert!(nodes.get_mut(&1).unwrap().propose(vec![i as u8; n]));
            settle(&mut nodes, &mut applied);
        }
        nodes.insert(3, n3);
        let mut sent = Vec::new();
        let mut sink = Vec::new();
        for _ in 0..50 {
            nodes.get_mut(&1).unwrap().tick();
            loop {
                let mut any = false;
                for id in [1, 2, 3] {
                    sink.clear();
                    for m in drain(nodes.get_mut(&id).unwrap(), &mut sink) {
                        any = true;
                        if m.to == 3 && m.typ == MsgType::AppendEntries {
                            sent.push(m.clone());
                        }
                        nodes.get_mut(&m.to).unwrap().step(m);
                    }
                }
                if !any {
                    break;
                }
            }
        }
        assert_eq!(nodes[&3].log.last_index(), nodes[&1].log.last_index());
        assert_eq!(nodes[&3].committed_index(), nodes[&1].committed_index());
        let leader = nodes[&1].log.entries(1, nodes[&1].log.last_index() + 1);
        let follower = nodes[&3].log.entries(1, nodes[&3].log.last_index() + 1);
        assert_eq!(leader.unwrap(), follower.unwrap(), "same log");
        sent
    }

    #[test]
    fn a_lagging_follower_is_sent_large_entries_a_few_at_a_time() {
        let cap = Config::new(1).max_bytes_per_msg as usize;
        // 12 entries of 300 KiB: 3 fit in 1 MiB.
        let sent = catch_up_after_missing(&[300 << 10; 12], cap as u64);
        let big: Vec<&Message> = sent
            .iter()
            .filter(|m| m.entries.iter().any(|e| e.data.len() == 300 << 10))
            .collect();
        assert!(!big.is_empty());
        for m in &big {
            let bytes: usize = m.entries.iter().map(|e| e.data.len()).sum();
            assert!(bytes <= cap, "an append carried {bytes} bytes");
        }
        assert!(
            big.iter().any(|m| m.entries.len() == 3),
            "appends of {:?} entries",
            big.iter().map(|m| m.entries.len()).collect::<Vec<_>>()
        );
    }

    #[test]
    fn an_entry_larger_than_the_cap_is_sent_alone() {
        let cap = Config::new(1).max_bytes_per_msg as usize;
        let sent = catch_up_after_missing(&[100, cap * 3, 100, 100], cap as u64);
        let m = sent
            .iter()
            .find(|m| m.entries.iter().any(|e| e.data.len() == cap * 3))
            .expect("the large entry was sent");
        assert_eq!(
            m.entries.len(),
            1,
            "{:?}",
            m.entries.iter().map(|e| e.data.len()).collect::<Vec<_>>()
        );
    }

    #[test]
    fn the_cap_is_read_from_the_config() {
        // 64 KiB: 12 entries of 20 KiB go 3 to an append, where the default
        // 1 MiB would send them all at once.
        let cap = 64 << 10;
        let sent = catch_up_after_missing(&[20 << 10; 12], cap);
        let big: Vec<usize> = sent
            .iter()
            .filter(|m| m.entries.iter().any(|e| e.data.len() == 20 << 10))
            .map(|m| m.entries.iter().map(|e| e.data.len()).sum())
            .collect();
        assert!(big.len() >= 4, "appends of {big:?} bytes");
        assert!(
            big.iter().all(|&b| b <= cap as usize),
            "appends of {big:?} bytes"
        );
    }
}

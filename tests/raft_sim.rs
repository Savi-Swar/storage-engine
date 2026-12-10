//! Deterministic simulation of a Raft group under fault injection, in
//! virtual time, from a seed. Checks the Raft safety properties and the
//! linearizability of the client-visible key-value history.
//! See docs/jepsen.md, layer 1.

use lsm::linearizability;

use linearizability::{Event, Op};
use lsm::raft::{ConfState, Config, Entry, EntryKind, MemStorage, Message, NodeId, RawNode, Role};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::{BTreeMap, HashMap};

const KEYS: u64 = 4;

/// Client command carried in a log entry.
fn encode_cmd(client: u64, seq: u64, key: u64, value: u64) -> Vec<u8> {
    let mut v = Vec::with_capacity(32);
    for x in [client, seq, key, value] {
        v.extend_from_slice(&x.to_le_bytes());
    }
    v
}

fn decode_cmd(b: &[u8]) -> (u64, u64, u64, u64) {
    let f = |i: usize| u64::from_le_bytes(b[i * 8..i * 8 + 8].try_into().unwrap());
    (f(0), f(1), f(2), f(3))
}

struct InFlight {
    deliver_at: u64,
    msg: Message,
}

struct SimNode {
    raft: RawNode<MemStorage>,
    storage: MemStorage,
    /// Applied key-value state.
    kv: HashMap<u64, u64>,
    /// Every applied Normal entry, for the state-machine-safety check.
    applied_log: Vec<(u64, u64)>, // (index, term)
    alive: bool,
    paused: bool,
    /// Clock skew: ticks per simulated step (1 normal, 2 fast, 0 slow-every-other).
    tick_rate: u32,
    step_parity: u32,
}

#[derive(Clone, Debug)]
struct PendingClientOp {
    client: u64,
    seq: u64,
    key: u64,
    op: Op,
    invoke: u64,
    /// Node the request was sent to.
    via: NodeId,
    /// For writes: the log index once proposed on a leader (unknown to the client).
    deadline: u64,
}

struct Sim {
    rng: StdRng,
    now: u64,
    nodes: BTreeMap<NodeId, SimNode>,
    net: Vec<InFlight>,
    /// (a, b) pairs that cannot talk right now.
    partition: Vec<Vec<NodeId>>, // groups; nodes in different groups cannot talk
    history: Vec<(u64, Event)>,
    pending: Vec<PendingClientOp>,
    next_seq: u64,
    /// Committed (client, seq) -> value written, discovered from applied entries on any node.
    applied_cmds: HashMap<(u64, u64), ()>,
    leaders_per_term: HashMap<u64, NodeId>,
    /// Per node: (client seq, read index) answered by ReadIndex, not yet served.
    ready_reads: HashMap<NodeId, Vec<(u64, u64)>>,
    stats: Stats,
    /// Faults are on (the main loop, not the final heal).
    faults: bool,
    /// Planted bug for the negative control: every message of a Ready goes
    /// out before its write, acknowledgements included.
    early_acks: bool,
}

/// Chance that a node crashes after sending a Ready's early messages but
/// before its write lands (the write is lost; what was sent stays sent).
const CRASH_MID_WRITE: f64 = 0.01;

#[derive(Default, Debug)]
struct Stats {
    partitions: u32,
    crashes: u32,
    drops: u32,
    dups: u32,
    delays: u32,
    ops_ok: u32,
    ops_timeout: u32,
    elections: u32,
    ops_ok_after_heal: u32,
    crashes_mid_write: u32,
}

impl Stats {
    fn add(&mut self, s: &Stats) {
        self.partitions += s.partitions;
        self.crashes += s.crashes;
        self.drops += s.drops;
        self.dups += s.dups;
        self.delays += s.delays;
        self.ops_ok += s.ops_ok;
        self.ops_timeout += s.ops_timeout;
        self.elections += s.elections;
        self.ops_ok_after_heal += s.ops_ok_after_heal;
        self.crashes_mid_write += s.crashes_mid_write;
    }
}

impl Sim {
    fn new(seed: u64, n: usize) -> Sim {
        let voters: Vec<NodeId> = (1..=n as u64).collect();
        let mut nodes = BTreeMap::new();
        for id in &voters {
            let storage = MemStorage::new_with_conf(ConfState {
                voters: voters.clone(),
                learners: vec![],
            });
            let mut cfg = Config::new(*id);
            cfg.seed = seed;
            nodes.insert(
                *id,
                SimNode {
                    raft: RawNode::new(cfg, storage.clone()),
                    storage,
                    kv: HashMap::new(),
                    applied_log: Vec::new(),
                    alive: true,
                    paused: false,
                    tick_rate: 1,
                    step_parity: 0,
                },
            );
        }
        Sim {
            rng: StdRng::seed_from_u64(seed),
            now: 0,
            nodes,
            net: Vec::new(),
            partition: vec![voters.clone()],
            history: Vec::new(),
            pending: Vec::new(),
            next_seq: 1,
            applied_cmds: HashMap::new(),
            leaders_per_term: HashMap::new(),
            ready_reads: HashMap::new(),
            stats: Stats::default(),
            faults: false,
            early_acks: false,
        }
    }

    fn connected(&self, a: NodeId, b: NodeId) -> bool {
        self.partition
            .iter()
            .any(|g| g.contains(&a) && g.contains(&b))
    }

    fn enqueue(&mut self, m: Message) {
        if !self.connected(m.from, m.to) {
            self.stats.drops += 1;
            return;
        }
        let r: f64 = self.rng.gen();
        if r < 0.02 {
            self.stats.drops += 1;
            return;
        }
        let delay = if r < 0.07 {
            self.stats.delays += 1;
            self.rng.gen_range(5..30) // past an election timeout
        } else {
            self.rng.gen_range(0..3)
        };
        if r > 0.97 {
            self.stats.dups += 1;
            self.net.push(InFlight {
                deliver_at: self.now + delay + 1,
                msg: m.clone(),
            });
        }
        self.net.push(InFlight {
            deliver_at: self.now + delay,
            msg: m,
        });
    }

    fn deliver_due(&mut self) {
        let now = self.now;
        let mut due = Vec::new();
        let mut i = 0;
        while i < self.net.len() {
            if self.net[i].deliver_at <= now {
                due.push(self.net.swap_remove(i).msg);
            } else {
                i += 1;
            }
        }
        for m in due {
            if !self.connected(m.from, m.to) {
                continue;
            }
            let Some(n) = self.nodes.get_mut(&m.to) else {
                continue;
            };
            if n.alive && !n.paused {
                n.raft.step(m);
            }
        }
    }

    fn nemesis(&mut self) {
        let r: f64 = self.rng.gen();
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        if r < 0.004 {
            // Partition into two random groups (or heal).
            if self.partition.len() == 1 {
                let mut a = ids.clone();
                let mut b = Vec::new();
                let k = self.rng.gen_range(1..ids.len());
                for _ in 0..k {
                    let i = self.rng.gen_range(0..a.len());
                    b.push(a.swap_remove(i));
                }
                self.partition = vec![a, b];
                self.stats.partitions += 1;
            } else {
                self.partition = vec![ids.clone()];
            }
        } else if r < 0.006 {
            // Crash a node: lose volatile state, keep storage; restart later.
            let id = ids[self.rng.gen_range(0..ids.len())];
            let n = self.nodes.get_mut(&id).unwrap();
            if n.alive {
                n.alive = false;
                self.stats.crashes += 1;
            }
        } else if r < 0.012 {
            // Restart any crashed node from its storage.
            if let Some(id) = ids.iter().copied().find(|id| !self.nodes[id].alive) {
                self.restart(id);
            }
        } else if r < 0.015 {
            // Pause / unpause (stalled disk, long GC).
            let id = ids[self.rng.gen_range(0..ids.len())];
            let n = self.nodes.get_mut(&id).unwrap();
            n.paused = !n.paused;
        } else if r < 0.017 {
            // Clock skew.
            let id = ids[self.rng.gen_range(0..ids.len())];
            let n = self.nodes.get_mut(&id).unwrap();
            n.tick_rate = [0, 1, 1, 2][self.rng.gen_range(0..4)];
        }
    }

    /// Restart a crashed node from its persistent storage, replaying the
    /// committed log into the (volatile, in this sim) key-value state.
    fn restart(&mut self, id: NodeId) {
        let seed: u64 = self.rng.gen();
        let n = self.nodes.get_mut(&id).unwrap();
        let mut cfg = Config::new(id);
        cfg.seed = seed;
        n.raft = RawNode::new(cfg, n.storage.clone());
        n.kv.clear();
        n.applied_log.clear();
        let hs = n.storage.hard_state();
        let first = lsm::raft::Storage::first_index(&n.storage);
        if hs.commit >= first {
            for e in lsm::raft::Storage::entries(&n.storage, first, hs.commit + 1).unwrap() {
                n.applied_log.push((e.index, e.term));
                if e.kind == EntryKind::Normal && !e.data.is_empty() {
                    let (_, _, k, v) = decode_cmd(&e.data);
                    n.kv.insert(k, v);
                }
            }
        }
        n.alive = true;
    }

    fn client_step(&mut self, issue: bool) {
        // Issue a new op sometimes.
        if issue && self.pending.len() < 4 && self.rng.gen_bool(0.3) {
            let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
            // Prefer a node that thinks it is leader; else random.
            let via = ids
                .iter()
                .copied()
                .find(|id| self.nodes[id].alive && self.nodes[id].raft.is_leader())
                .unwrap_or(ids[self.rng.gen_range(0..ids.len())]);
            let key = self.rng.gen_range(0..KEYS);
            let seq = self.next_seq;
            self.next_seq += 1;
            let op = if self.rng.gen_bool(0.5) {
                Op::Write(seq)
            } else {
                Op::Read
            };
            // Half of the reads go through a random live node that knows a
            // leader, so the follower ReadIndex forwarding path is exercised.
            let via = if op == Op::Read && self.rng.gen_bool(0.5) {
                let n = ids[self.rng.gen_range(0..ids.len())];
                if self.nodes[&n].alive && self.nodes[&n].raft.soft_state().leader.is_some() {
                    n
                } else {
                    via
                }
            } else {
                via
            };
            let p = PendingClientOp {
                client: 1,
                seq,
                key,
                op: op.clone(),
                invoke: self.now,
                via,
                deadline: self.now + 60,
            };
            let node = self.nodes.get_mut(&via).unwrap();
            let accepted = match op {
                Op::Write(v) => {
                    node.alive
                        && node.raft.is_leader()
                        && node.raft.propose(encode_cmd(1, seq, key, v))
                }
                Op::Read => {
                    if node.alive
                        && !node.paused
                        && (node.raft.is_leader() || node.raft.soft_state().leader.is_some())
                    {
                        node.raft.read_index(seq.to_le_bytes().to_vec());
                        true
                    } else {
                        false
                    }
                }
            };
            if accepted {
                self.pending.push(p);
            } else {
                // Immediate failure: the op did not happen; record nothing
                // (a failed write that provably did not execute is not part
                // of the history).
            }
        }
        // Resolve pending ops.
        let now = self.now;
        let mut i = 0;
        while i < self.pending.len() {
            let p = self.pending[i].clone();
            let mut done = false;
            match p.op {
                Op::Write(_) => {
                    if self.applied_cmds.contains_key(&(p.client, p.seq)) {
                        // The leader we proposed to must have applied it to respond.
                        if self.nodes[&p.via].alive
                            && !self.nodes[&p.via].kv.is_empty()
                            && self.node_applied(p.via, p.client, p.seq)
                        {
                            self.history.push((
                                p.key,
                                Event {
                                    op: p.op.clone(),
                                    invoke: p.invoke,
                                    respond: Some(now),
                                    result: None,
                                },
                            ));
                            self.stats.ops_ok += 1;
                            done = true;
                        }
                    }
                }
                Op::Read => {
                    // Read states are collected per node in process_ready;
                    // here we check if ours is ready: see `reads_ready`.
                    if let Some(idx) = self.take_read_state(p.via, p.seq) {
                        let n = &self.nodes[&p.via];
                        if n.alive && n.raft.applied_index() >= idx {
                            let v = n.kv.get(&p.key).copied().unwrap_or(0);
                            self.history.push((
                                p.key,
                                Event {
                                    op: Op::Read,
                                    invoke: p.invoke,
                                    respond: Some(now),
                                    result: Some(v),
                                },
                            ));
                            self.stats.ops_ok += 1;
                            done = true;
                        } else {
                            // Not applied yet: put it back for later.
                            self.ready_reads
                                .entry(p.via)
                                .or_default()
                                .push((p.seq, idx));
                        }
                    }
                }
            }
            if !done && now >= p.deadline {
                // Timed out: for writes, it may or may not have happened.
                self.stats.ops_timeout += 1;
                if let Op::Write(_) = p.op {
                    self.history.push((
                        p.key,
                        Event {
                            op: p.op.clone(),
                            invoke: p.invoke,
                            respond: None,
                            result: None,
                        },
                    ));
                }
                done = true;
            }
            if done {
                self.pending.swap_remove(i);
            } else {
                i += 1;
            }
        }
    }

    fn node_applied(&self, id: NodeId, client: u64, seq: u64) -> bool {
        // The node's applied index covers the entry if the sim has recorded
        // the command as applied somewhere and the node's kv reflects at least
        // that index. We approximate by checking the node's log contains the
        // command at an index <= applied.
        let n = &self.nodes[&id];
        let applied = n.raft.applied_index();
        let first = lsm::raft::Storage::first_index(&n.storage);
        if applied < first {
            return false;
        }
        lsm::raft::Storage::entries(&n.storage, first, applied + 1)
            .map(|es| {
                es.iter().any(|e: &Entry| {
                    e.kind == EntryKind::Normal && !e.data.is_empty() && {
                        let (c, s, _, _) = decode_cmd(&e.data);
                        c == client && s == seq
                    }
                })
            })
            .unwrap_or(false)
    }

    fn take_read_state(&mut self, via: NodeId, seq: u64) -> Option<u64> {
        let list = self.ready_reads.get_mut(&via)?;
        let pos = list.iter().position(|(s, _)| *s == seq)?;
        Some(list.swap_remove(pos).1)
    }

    fn run(&mut self, steps: u64) {
        self.faults = true;
        for _ in 0..steps {
            self.now += 1;
            let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
            for id in &ids {
                let n = self.nodes.get_mut(id).unwrap();
                if !n.alive || n.paused {
                    continue;
                }
                n.step_parity += 1;
                let ticks = match n.tick_rate {
                    0 => n.step_parity % 2,
                    r => r,
                };
                for _ in 0..ticks {
                    n.raft.tick();
                }
            }
            self.deliver_due();
            for id in &ids {
                self.process_ready_with_reads(*id);
            }
            self.nemesis();
            self.client_step(true);
            for id in &ids {
                self.process_ready_with_reads(*id);
            }
            self.check_invariants();
        }
        // Heal everything and let the group converge, so the final checks
        // see a quiescent system.
        self.faults = false;
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        self.partition = vec![ids.clone()];
        for id in &ids {
            if !self.nodes[id].alive {
                self.restart(*id);
            }
            let n = self.nodes.get_mut(id).unwrap();
            n.paused = false;
            n.tick_rate = 1;
        }
        for _ in 0..200 {
            self.now += 1;
            for id in &ids {
                let n = self.nodes.get_mut(id).unwrap();
                if n.alive {
                    n.raft.tick();
                }
            }
            self.deliver_due();
            for id in &ids {
                self.process_ready_with_reads(*id);
            }
            self.client_step(false);
            for id in &ids {
                self.process_ready_with_reads(*id);
            }
        }
        // Quiet phase: no nemesis, client traffic on. Liveness check: the
        // healed cluster must serve requests.
        let before = self.stats.ops_ok;
        for _ in 0..150 {
            self.now += 1;
            for id in &ids {
                let n = self.nodes.get_mut(id).unwrap();
                if n.alive {
                    n.raft.tick();
                }
            }
            self.deliver_due();
            for id in &ids {
                self.process_ready_with_reads(*id);
            }
            self.client_step(true);
            for id in &ids {
                self.process_ready_with_reads(*id);
            }
            self.check_invariants();
        }
        self.stats.ops_ok_after_heal = self.stats.ops_ok - before;
        // Let the last requests finish, then drain in-flight network.
        for _ in 0..200 {
            self.now += 1;
            for id in &ids {
                let n = self.nodes.get_mut(id).unwrap();
                if n.alive {
                    n.raft.tick();
                }
            }
            self.deliver_due();
            for id in &ids {
                self.process_ready_with_reads(*id);
            }
            self.client_step(false);
            for id in &ids {
                self.process_ready_with_reads(*id);
            }
        }
        for _ in 0..50 {
            self.now += 1;
            self.deliver_due();
            for id in &ids {
                self.process_ready_with_reads(*id);
            }
        }
    }

    fn check_invariants(&self) {
        // State machine safety: applied logs agree on (index, term).
        let mut by_index: HashMap<u64, u64> = HashMap::new();
        for (id, n) in &self.nodes {
            for (idx, term) in &n.applied_log {
                if let Some(t) = by_index.insert(*idx, *term) {
                    assert_eq!(t, *term, "STATE MACHINE SAFETY: node {id} applied index {idx} term {term}, another node term {t}");
                }
            }
        }
        // Log matching for committed prefixes across alive nodes.
        let mut committed_entries: HashMap<u64, (u64, Vec<u8>)> = HashMap::new();
        for (id, n) in &self.nodes {
            let c = n.raft.committed_index();
            let first = lsm::raft::Storage::first_index(&n.storage);
            if c < first {
                continue;
            }
            if let Ok(es) = n.raft.log_entries(first, c + 1) {
                for e in es {
                    if let Some((t, d)) =
                        committed_entries.insert(e.index, (e.term, e.data.clone()))
                    {
                        assert!(
                            t == e.term && d == e.data,
                            "LOG MATCHING: node {id} index {} differs",
                            e.index
                        );
                    }
                }
            }
        }
    }
}

// Read states need to be collected from Ready; wrap process_ready.
impl Sim {
    fn process_ready_with_reads(&mut self, id: NodeId) {
        let node = self.nodes.get_mut(&id).unwrap();
        if !node.alive || !node.raft.has_ready() {
            return;
        }
        // Peek read states before process_ready consumes the Ready.
        // We do this by taking the Ready here and replicating process_ready.
        let mut rd = node.raft.ready();
        // A leader's appends go out before its write, as the server sends
        // them; then the node may crash before the write lands.
        let early = if self.early_acks {
            std::mem::take(&mut rd.messages)
        } else {
            rd.take_early_messages()
        };
        for m in early {
            self.enqueue(m);
        }
        if self.faults && !rd.entries.is_empty() && self.rng.gen_bool(CRASH_MID_WRITE) {
            self.nodes.get_mut(&id).unwrap().alive = false;
            self.stats.crashes += 1;
            self.stats.crashes_mid_write += 1;
            return;
        }
        let node = self.nodes.get_mut(&id).unwrap();
        if let Some(ss) = rd.soft_state {
            if ss.role == Role::Leader {
                self.stats.elections += 1;
                let term = node.raft.term;
                if let Some(prev) = self.leaders_per_term.insert(term, id) {
                    assert_eq!(
                        prev, id,
                        "ELECTION SAFETY: two leaders ({prev}, {id}) in term {term}"
                    );
                }
            }
        }
        if let Some(s) = &rd.snapshot {
            node.storage.apply_snapshot(s.clone()).unwrap();
        }
        node.storage.append(&rd.entries).unwrap();
        if let Some(hs) = rd.hard_state {
            node.storage.set_hard_state(hs);
        }
        let mut applied = Vec::new();
        for e in &rd.committed_entries {
            node.applied_log.push((e.index, e.term));
            if e.kind == EntryKind::Normal && !e.data.is_empty() {
                let (client, seq, key, value) = decode_cmd(&e.data);
                node.kv.insert(key, value);
                applied.push((client, seq));
            }
        }
        for rs in &rd.read_states {
            let seq = u64::from_le_bytes(rs.context[..8].try_into().unwrap());
            self.ready_reads
                .entry(id)
                .or_default()
                .push((seq, rs.index));
        }
        let msgs = rd.messages.clone();
        node.raft.advance(rd);
        for a in applied {
            self.applied_cmds.insert(a, ());
        }
        for m in msgs {
            self.enqueue(m);
        }
    }
}

fn run_seed(seed: u64, nodes: usize, steps: u64) -> Stats {
    run_seed_with(seed, nodes, steps, false)
}

fn run_seed_with(seed: u64, nodes: usize, steps: u64, early_acks: bool) -> Stats {
    let mut sim = Sim::new(seed, nodes);
    sim.early_acks = early_acks;
    sim.run(steps);
    // Final: every alive node converged to the same committed state.
    let max_commit = sim
        .nodes
        .values()
        .map(|n| n.raft.committed_index())
        .max()
        .unwrap();
    for (id, n) in &sim.nodes {
        if n.alive && n.raft.committed_index() != max_commit {
            for (id, n) in &sim.nodes {
                eprintln!(
                    "seed {seed} node {id}: alive {} paused {} role {:?} term {} leader {:?} committed {} applied {} last {} first {}",
                    n.alive, n.paused, n.raft.role, n.raft.term, n.raft.leader,
                    n.raft.committed_index(), n.raft.applied_index(), n.raft.log.last_index(),
                    lsm::raft::Storage::first_index(&n.storage)
                );
                if let Some(l) = sim.nodes.values().find(|x| x.raft.is_leader()) {
                    eprintln!("   leader progress for {id}: {:?}", l.raft.progress(*id));
                }
            }
            panic!(
                "seed {seed}: node {id} did not converge after heal; stats {:?}",
                sim.stats
            );
        }
    }
    linearizability::check_kv(&sim.history)
        .unwrap_or_else(|e| panic!("seed {seed}: {e}; stats {:?}", sim.stats));
    assert!(
        sim.stats.ops_ok_after_heal > 0,
        "seed {seed}: no operation succeeded after heal; stats {:?}",
        sim.stats
    );
    sim.stats
}

#[test]
fn three_nodes_many_seeds() {
    let mut total = Stats::default();
    for seed in 1..=40 {
        let s = run_seed(seed, 3, 1500);
        total.add(&s);
    }
    eprintln!("3 nodes x 40 seeds: {total:?}");
    assert!(
        total.partitions > 0 && total.crashes > 0,
        "nemesis never fired: {total:?}"
    );
    assert!(total.ops_ok > 0, "no client operation completed: {total:?}");
}

/// Negative control for the crash between a Ready's early messages and its
/// write: with every message sent early (a follower acknowledging entries
/// it has not written), some seed loses a committed entry and a check
/// fails. The same seeds pass with only a leader's appends sent early
/// (`three_nodes_many_seeds`, `five_nodes_many_seeds`).
#[test]
fn acknowledging_before_the_write_is_caught() {
    let mut caught = 0;
    let mut mid_write = 0;
    for seed in 1..=40 {
        let r = std::panic::catch_unwind(|| run_seed_with(seed, 3, 1500, true));
        match r {
            Ok(s) => mid_write += s.crashes_mid_write,
            Err(_) => caught += 1,
        }
    }
    eprintln!("early acks: {caught} of 40 seeds caught; {mid_write} mid-write crashes in the rest");
    assert!(
        caught > 0,
        "the planted early acknowledgement was never caught"
    );
}

#[test]
fn five_nodes_many_seeds() {
    let mut total = Stats::default();
    for seed in 100..=120 {
        let s = run_seed(seed, 5, 1500);
        total.add(&s);
    }
    eprintln!("5 nodes x 21 seeds: {total:?}");
    assert!(
        total.partitions > 0 && total.crashes > 0,
        "nemesis never fired: {total:?}"
    );
    assert!(total.ops_ok > 0, "no client operation completed: {total:?}");
}

#[test]
#[ignore = "long: cargo test --release --test raft_sim -- --ignored"]
fn thousands_of_seeds() {
    let before = loadavg();
    let t = std::time::Instant::now();
    let mut total = Stats::default();
    for seed in 1000..3000 {
        total.add(&run_seed(seed, 3, 2000));
    }
    for seed in 5000..5500 {
        total.add(&run_seed(seed, 5, 2000));
    }
    let secs = t.elapsed().as_secs_f64();
    eprintln!("2,500 seeds in {secs:.0} s: {total:?}");
    assert!(
        total.partitions > 0 && total.crashes > 0,
        "nemesis never fired: {total:?}"
    );
    assert!(total.ops_ok > 0, "no client operation completed: {total:?}");
    // With LSM_EVIDENCE_DIR set, the run is recorded for the README.
    record_evidence(
        "raft-sweep.jsonl",
        &format!(
            concat!(
                "{{\"seeds_3_nodes\": 2000, \"seeds_5_nodes\": 500, \"steps\": 2000, ",
                "\"secs\": {:.1}, \"violations\": 0, \"partitions\": {}, \"crashes\": {}, ",
                "\"drops\": {}, \"dups\": {}, \"delays\": {}, \"elections\": {}, ",
                "\"ops_ok\": {}, \"ops_timeout\": {}, \"ops_ok_after_heal\": {}, ",
                "\"loadavg_before\": \"{}\", \"loadavg_after\": \"{}\"}}"
            ),
            secs,
            total.partitions,
            total.crashes,
            total.drops,
            total.dups,
            total.delays,
            total.elections,
            total.ops_ok,
            total.ops_timeout,
            total.ops_ok_after_heal,
            before,
            loadavg()
        ),
    );
}

/// Append one line to `$LSM_EVIDENCE_DIR/<file>` (no-op when unset). A
/// seed that violates a property panics before this, so a recorded line
/// means every seed passed.
fn record_evidence(file: &str, line: &str) {
    let Ok(dir) = std::env::var("LSM_EVIDENCE_DIR") else {
        return;
    };
    use std::io::Write;
    std::fs::create_dir_all(&dir).unwrap();
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(std::path::Path::new(&dir).join(file))
        .unwrap();
    writeln!(f, "{line}").unwrap();
}

fn loadavg() -> String {
    let out = if cfg!(target_os = "linux") {
        std::fs::read_to_string("/proc/loadavg").unwrap_or_default()
    } else {
        std::process::Command::new("sysctl")
            .args(["-n", "vm.loadavg"])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
            .unwrap_or_default()
    };
    out.trim()
        .trim_matches(|c| c == '{' || c == '}')
        .split_whitespace()
        .take(3)
        .collect::<Vec<_>>()
        .join(" ")
}

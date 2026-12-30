//! The meta group: a three-replica Raft group (shard id `META_SHARD`, its
//! own explicit addresses) whose state machine holds the shard map. A
//! compare-and-set on the map's epoch, linearizable reads, failover,
//! restart and snapshot install.

mod common;

use lsm::replicated::server::{META_MAP, META_SESSION};
use lsm::replicated::{
    CasError, Client, ClientError, MetaClient, NodeEvent, RequestKind, ResponseBody, Server,
    ServerConfig, ServerHandle, Session, ShardDesc, ShardMap, META_SHARD,
};
use lsm::{Db, Options, WriteOp};
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

struct Meta {
    dir: tempfile::TempDir,
    addrs: BTreeMap<u64, String>,
    handles: BTreeMap<u64, ServerHandle>,
    snapshot_threshold: u64,
    cluster: u64,
}

impl Meta {
    fn start(snapshot_threshold: u64) -> Meta {
        Meta::with(3, snapshot_threshold)
    }

    fn with(n: u64, snapshot_threshold: u64) -> Meta {
        let mut m = Meta {
            dir: common::test_dir(),
            // One port per replica: the meta group uses no ports above it.
            addrs: common::free_bases(n as usize, 1),
            handles: BTreeMap::new(),
            snapshot_threshold,
            cluster: rand::random::<u64>() | 1,
        };
        for id in 1..=n {
            m.start_node(id);
        }
        m
    }

    fn start_node(&mut self, id: u64) {
        let addr = self.addrs[&id].clone();
        // The port may still be in TIME_WAIT right after a stop.
        let deadline = Instant::now() + Duration::from_secs(5);
        let listener = loop {
            match TcpListener::bind(&addr) {
                Ok(l) => break l,
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20))
                }
                Err(e) => panic!("bind {addr}: {e}"),
            }
        };
        let mut cfg = ServerConfig::new(
            id,
            self.dir.path().join(format!("meta{id}")),
            listener,
            self.addrs.clone(),
        );
        cfg.shard = META_SHARD;
        // `bases` defaults to `peers`, and `shard_root` to `None`: no
        // splitting, no node hosting, no `port + shard` anywhere.
        assert!(cfg.shard_root.is_none());
        cfg.tick = Duration::from_millis(5);
        cfg.election_tick = 10;
        cfg.snapshot_threshold = self.snapshot_threshold;
        cfg.sync = false;
        cfg.db_options = Options::small_for_tests();
        cfg.request_timeout_ticks = 400;
        cfg.trace_mb = 1;
        cfg.cluster_id = self.cluster;
        // Fault injection is honoured, for the tests that ask for it.
        cfg.chaos = true;
        self.handles.insert(id, Server::start(cfg).unwrap());
    }

    fn stop(&mut self, id: u64) {
        self.handles.remove(&id).unwrap().stop();
    }

    fn client_of(&self, addrs: Vec<String>) -> MetaClient {
        let mut c = MetaClient::new(addrs);
        c.client.timeout = Duration::from_secs(15);
        c.client.cluster = self.cluster;
        c
    }

    fn client(&self) -> MetaClient {
        self.client_of(self.addrs.values().cloned().collect())
    }

    /// A client that only ever asks replica `id` (a follower serves reads
    /// through its read index).
    fn client_for(&self, id: u64) -> MetaClient {
        self.client_of(vec![self.addrs[&id].clone()])
    }

    /// A plain client of the whole group, for requests `MetaClient` does
    /// not make.
    fn raw(&self) -> Client {
        let mut c = Client::new(self.addrs.values().cloned().collect());
        c.timeout = Duration::from_secs(15);
        c.cluster = self.cluster;
        c
    }

    /// The status replica `id` reports.
    fn status(&self, id: u64) -> lsm::replicated::StatusInfo {
        let mut c = Client::new(vec![self.addrs[&id].clone()]);
        c.cluster = self.cluster;
        match c.call(RequestKind::Status) {
            Ok(ResponseBody::Status(s)) => *s,
            other => panic!("status of {id}: {other:?}"),
        }
    }

    /// With every replica's Raft ticks held (`ServerHandle::hold_ticks`),
    /// the leader all replicas agree on: one leader id and one term across
    /// the group, the same in two reads 100 ms (20 ticks) apart. From then
    /// on nobody campaigns and the leader does not step down, so it stays
    /// the leader until the ticks are released.
    fn pinned_leader(&self) -> u64 {
        for h in self.handles.values() {
            assert!(h.hold_ticks(true), "chaos is off");
        }
        let agreed = || {
            let views: Vec<(u64, u64)> = self
                .handles
                .keys()
                .map(|id| {
                    let s = self.status(*id);
                    (s.leader, s.term)
                })
                .collect();
            let first = views[0];
            (first.0 != 0 && views.iter().all(|v| *v == first)).then_some(first)
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(a) = agreed() {
                std::thread::sleep(Duration::from_millis(100));
                if agreed() == Some(a) {
                    return a.0;
                }
            }
            assert!(
                Instant::now() < deadline,
                "the replicas never agreed on a leader"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn wait_leader(&self, not: Option<u64>) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some((id, _)) = self
                .handles
                .iter()
                .find(|(id, h)| h.status.is_leader() && Some(**id) != not)
            {
                return *id;
            }
            assert!(Instant::now() < deadline, "no leader elected");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Meta {
    fn drop(&mut self) {
        self.handles.clear();
        common::no_apply_errors();
        if std::thread::panicking() && common::keep_root().is_some() {
            self.dir.disable_cleanup(true);
            eprintln!(
                "kept the meta group's directory: {}",
                self.dir.path().display()
            );
        }
    }
}

/// A map at `epoch` that differs from any other test map by `tag`.
fn map(epoch: u64, tag: u64) -> ShardMap {
    let nodes: BTreeMap<u64, String> = (1..=3)
        .map(|i| (i, format!("127.0.0.1:{}", 7000 + i * 100)))
        .collect();
    let mut m = ShardMap::single(nodes);
    m.epoch = epoch;
    m.next_id = tag;
    m
}

fn conflict(r: Result<(), CasError>) -> u64 {
    match r {
        Err(CasError::Conflict { current }) => current,
        other => panic!("want a conflict, got {other:?}"),
    }
}

#[test]
fn cas_from_empty_then_stale_and_non_increasing_epochs_are_refused() {
    let m = Meta::start(10_000);
    let mut c = m.client();
    assert_eq!(c.get().unwrap(), None, "a fresh meta group stores no map");

    // From empty: no stored map counts as epoch 0.
    assert_eq!(conflict(c.cas(3, &map(4, 0))), 0);
    c.cas(0, &map(1, 1)).unwrap();
    assert_eq!(c.get().unwrap(), Some(map(1, 1)));

    // A stale expectation, and one from the future, both conflict and
    // report the stored epoch; neither changes the map.
    assert_eq!(conflict(c.cas(0, &map(2, 2))), 1);
    assert_eq!(conflict(c.cas(7, &map(8, 2))), 1);
    assert_eq!(c.get().unwrap(), Some(map(1, 1)));

    // An epoch that does not rise is refused outright: it could never apply.
    for e in [1, 0] {
        match c.cas(1, &map(e, 3)) {
            Err(CasError::Client(ClientError::Rejected(why))) => {
                assert!(why.contains("must be above"), "{why}")
            }
            other => panic!("epoch {e} over 1: {other:?}"),
        }
    }
    assert_eq!(c.get().unwrap(), Some(map(1, 1)));

    // Epochs may skip; the CAS is on equality with the stored one.
    c.cas(1, &map(5, 4)).unwrap();
    assert_eq!(c.get().unwrap(), Some(map(5, 4)));
    assert_eq!(conflict(c.cas(1, &map(6, 5))), 5);

    // A request whose epoch is not its map's own never reaches the log.
    let mut raw = Client::new(m.addrs.values().cloned().collect());
    raw.cluster = m.cluster;
    let body = serde_json::to_vec(&map(9, 6)).unwrap();
    let r = raw.call(RequestKind::MapCas {
        expect_epoch: 5,
        epoch: 6,
        map: body,
    });
    assert!(
        matches!(&r, Err(ClientError::Rejected(w)) if w.contains("differs")),
        "{r:?}"
    );
    // Nor does a map that does not decode.
    let r = raw.call(RequestKind::MapCas {
        expect_epoch: 5,
        epoch: 6,
        map: b"{\"epoch\": 6, \"nodes\": ".to_vec(),
    });
    assert!(
        matches!(&r, Err(ClientError::Rejected(w)) if w.contains("map undecodable")),
        "{r:?}"
    );
    // Nor a map with a data shard under the meta group's id (a client
    // learning it would overflow `next_id + 1`), or an allocator that
    // would hand that id out next.
    let mut bad = map(6, 7);
    bad.shards.push(ShardDesc {
        id: META_SHARD,
        start: b"m".to_vec(),
        end: vec![],
        replicas: vec![1],
    });
    bad.shards[0].end = b"m".to_vec();
    let mut next = map(6, META_SHARD);
    next.next_id = META_SHARD;
    for (what, bad) in [("a shard", bad), ("next_id", next)] {
        match c.cas(5, &bad) {
            Err(CasError::Client(ClientError::Rejected(w))) => {
                assert!(w.contains("reserved shard id"), "{what}: {w}")
            }
            other => panic!("{what}: {other:?}"),
        }
    }
    // The meta group serves nothing but the map.
    let r = raw.put(b"k", b"v");
    assert!(
        matches!(&r, Err(ClientError::Rejected(w)) if w.contains("only the shard map")),
        "{r:?}"
    );
    assert_eq!(c.get().unwrap(), Some(map(5, 4)));

    // Every replica applied the same thing: each one, read alone, agrees.
    for id in 1..=3 {
        assert_eq!(
            m.client_for(id).get().unwrap(),
            Some(map(5, 4)),
            "replica {id}"
        );
    }
}

#[test]
fn concurrent_cas_from_the_same_epoch_has_exactly_one_winner() {
    let m = Meta::start(10_000);
    m.client().cas(0, &map(1, 0)).unwrap();
    let addrs: Vec<String> = m.addrs.values().cloned().collect();
    for round in 0..20u64 {
        let epoch = round + 1;
        let barrier = Arc::new(Barrier::new(2));
        let threads: Vec<_> = (0..2u64)
            .map(|t| {
                let barrier = barrier.clone();
                // Each thread starts on a different replica.
                let mut addrs = addrs.clone();
                addrs.rotate_left(t as usize);
                let mut c = m.client_of(addrs);
                std::thread::spawn(move || {
                    let mine = map(epoch + 1, 1000 * round + t);
                    barrier.wait();
                    (mine.clone(), c.cas(epoch, &mine))
                })
            })
            .collect();
        let results: Vec<(ShardMap, Result<(), CasError>)> =
            threads.into_iter().map(|t| t.join().unwrap()).collect();
        let winners: Vec<&ShardMap> = results
            .iter()
            .filter(|(_, r)| r.is_ok())
            .map(|(m, _)| m)
            .collect();
        assert_eq!(winners.len(), 1, "round {round}: {results:?}");
        for (_, r) in &results {
            if let Err(e) = r {
                assert!(
                    matches!(e, CasError::Conflict { current } if *current == epoch + 1),
                    "round {round}: the loser saw {e:?}"
                );
            }
        }
        assert_eq!(
            m.client().get().unwrap().as_ref(),
            Some(winners[0]),
            "round {round}: the stored map is the winner's"
        );
    }
}

#[test]
fn a_new_leader_serves_the_last_acknowledged_map_and_takes_further_cas() {
    let mut m = Meta::start(10_000);
    let mut c = m.client();
    for e in 1..=3 {
        c.cas(e - 1, &map(e, e)).unwrap();
    }
    let old = m.wait_leader(None);
    m.stop(old);
    let new = m.wait_leader(Some(old));
    assert_ne!(new, old);
    // The client still lists the stopped replica; it moves past it.
    assert_eq!(c.get().unwrap(), Some(map(3, 3)));
    assert_eq!(conflict(c.cas(2, &map(4, 9))), 3);
    c.cas(3, &map(4, 4)).unwrap();
    assert_eq!(c.get().unwrap(), Some(map(4, 4)));
    // The old leader comes back as a follower and catches up.
    m.start_node(old);
    assert_eq!(m.client_for(old).get().unwrap(), Some(map(4, 4)));
}

#[test]
fn the_map_survives_restarts_and_reaches_a_lagging_replica_by_snapshot() {
    // A low threshold, so the log is compacted while one replica is down
    // and it must catch up from a snapshot (which must carry the map).
    let mut m = Meta::start(10);
    let mut c = m.client();
    c.cas(0, &map(1, 1)).unwrap();
    let leader = m.wait_leader(None);
    let lagger = (1..=3).find(|id| *id != leader).unwrap();
    m.stop(lagger);
    // The others drop every Raft message to or from the lagger before it
    // is queued, so none of the appends below can wait in a queue for it.
    // What was queued before this carries only entries it already has.
    let others: Vec<u64> = (1..=3).filter(|id| *id != lagger).collect();
    let chaos = |m: &Meta, id: u64, partition: Vec<u64>| {
        let mut r = Client::new(vec![m.addrs[&id].clone()]);
        r.cluster = m.cluster;
        r.chaos(partition, 0).unwrap();
    };
    for id in &others {
        chaos(&m, *id, vec![lagger]);
    }
    for e in 2..=40 {
        c.cas(e - 1, &map(e, e)).unwrap();
    }
    // Both others have compacted their logs past what the lagger has, so
    // neither can build an append it could take, whichever leads when it
    // comes back (each replica compacts on its own applied count).
    let deadline = Instant::now() + Duration::from_secs(10);
    for id in &others {
        while m.handles[id].status.snapshots_taken.load(Ordering::Relaxed) == 0 {
            assert!(Instant::now() < deadline, "replica {id} never compacted");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    // Before the partition, a second's sleep here was to let the leader's
    // sender drop appends queued before the compaction (one drop per
    // failed connect, 50 ms apart); on macOS run 50156656922 the lagger
    // restarted 3 ms after the last write and caught up from those
    // appends instead of a snapshot (docs/flakes.md). With the partition
    // no such append is queued.
    m.start_node(lagger);
    for id in &others {
        chaos(&m, *id, vec![]);
    }
    assert_eq!(m.client_for(lagger).get().unwrap(), Some(map(40, 40)));
    // The lagger serves that read through its own read index; still wait
    // (bounded) for its snapshot install and for it to apply as far as the
    // leader, rather than reading the counter at the instant of the read.
    let now = m.wait_leader(Some(lagger));
    let target = m.handles[&now].status.applied.load(Ordering::Relaxed);
    let lag = &m.handles[&lagger].status;
    let deadline = Instant::now() + Duration::from_secs(10);
    while lag.snapshots_installed.load(Ordering::Relaxed) == 0
        || lag.applied.load(Ordering::Relaxed) < target
    {
        assert!(
            Instant::now() < deadline,
            "replica {lagger} installed {} snapshots and applied {} of {target} in 10 s: \
             it did not catch up from a snapshot, so the test did not test it",
            lag.snapshots_installed.load(Ordering::Relaxed),
            lag.applied.load(Ordering::Relaxed),
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // Stop and start every replica on its directory: the map is kept, and
    // the peers find each other at their own addresses again (persisted
    // membership, not `port + shard`).
    for id in 1..=3 {
        m.stop(id);
    }
    for id in 1..=3 {
        m.start_node(id);
    }
    let mut c = m.client();
    assert_eq!(c.get().unwrap(), Some(map(40, 40)));
    assert_eq!(conflict(c.cas(39, &map(41, 0))), 40);
    c.cas(40, &map(41, 41)).unwrap();
    for id in 1..=3 {
        assert_eq!(
            m.client_for(id).get().unwrap(),
            Some(map(41, 41)),
            "replica {id}"
        );
    }
}

/// A data shard refuses the meta group's requests, so a map can only ever
/// live in the meta group.
#[test]
fn a_data_shard_refuses_map_requests() {
    let dir = common::test_dir();
    let addrs = common::free_bases(1, 1);
    let mut cfg = ServerConfig::new(
        1,
        dir.path().join("n1"),
        TcpListener::bind(&addrs[&1]).unwrap(),
        addrs.clone(),
    );
    cfg.tick = Duration::from_millis(5);
    cfg.election_tick = 10;
    cfg.sync = false;
    cfg.db_options = Options::small_for_tests();
    // Splitting on, so a split is judged on its shard id, and a node to
    // tell, so a hosting request is judged on it too.
    cfg.shard_root = Some(dir.path().to_path_buf());
    let (tx, rx) = std::sync::mpsc::channel::<NodeEvent>();
    cfg.on_split = Some(tx);
    let h = Server::start(cfg).unwrap();
    let mut c = Client::new(vec![addrs[&1].clone()]);
    c.timeout = Duration::from_secs(15);
    c.put(b"k", b"v").unwrap();
    for kind in [
        RequestKind::MapGet,
        RequestKind::MapCas {
            expect_epoch: 0,
            epoch: 1,
            map: serde_json::to_vec(&map(1, 0)).unwrap(),
        },
    ] {
        let r = c.call(kind);
        assert!(
            matches!(&r, Err(ClientError::Rejected(w)) if w.contains("not the meta group")),
            "{r:?}"
        );
    }
    // Nor can a split or a hosting request claim the meta group's id.
    let r = c.call(RequestKind::Split {
        at: b"m".to_vec(),
        new_shard: META_SHARD,
    });
    assert!(
        matches!(&r, Err(ClientError::Rejected(w)) if w.contains("reserved")),
        "{r:?}"
    );
    let r = c.call(RequestKind::HostShard { shard: META_SHARD });
    assert!(
        matches!(&r, Err(ClientError::Rejected(w)) if w.contains("reserved")),
        "{r:?}"
    );
    assert!(rx.try_recv().is_err(), "the node was asked to host it");
    // Any other id still reaches the node.
    assert_eq!(
        c.call(RequestKind::HostShard { shard: 7 }).unwrap(),
        ResponseBody::Ok
    );
    assert!(matches!(rx.try_recv(), Ok(NodeEvent::Host { shard: 7 })));
    assert!(matches!(
        c.call(RequestKind::Status),
        Ok(ResponseBody::Status(_))
    ));
    h.stop();
}

/// A CAS carries its client's session. A resend of one that applied (its
/// answer lost) is acknowledged, not judged again: judged again it would
/// conflict with its own write. A resend of one that conflicted is judged
/// again: had the conflict recorded the session, the resend would be
/// answered `Ok` with nothing applied.
#[test]
fn a_resent_cas_is_acknowledged_if_it_applied_and_decided_again_if_it_conflicted() {
    let m = Meta::start(10_000);
    let mut raw = Client::new(m.addrs.values().cloned().collect());
    raw.timeout = Duration::from_secs(15);
    raw.cluster = m.cluster;
    let session = lsm::replicated::Session {
        id: rand::random::<u64>() | 1,
        seq: 1,
    };
    let cas = |expect_epoch: u64, mp: &ShardMap| RequestKind::MapCas {
        expect_epoch,
        epoch: mp.epoch,
        map: serde_json::to_vec(mp).unwrap(),
    };

    // Applied, then resent with the same number: `Ok`, map unchanged.
    let first = cas(0, &map(1, 1));
    assert_eq!(
        raw.call_session(first.clone(), Some(session)).unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(
        raw.call_session(first, Some(session)).unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(m.client().get().unwrap(), Some(map(1, 1)));

    // Number 2 expects epoch 2 while 1 is stored: a conflict.
    let session = lsm::replicated::Session { seq: 2, ..session };
    let early = cas(2, &map(3, 3));
    assert_eq!(
        raw.call_session(early.clone(), Some(session)).unwrap(),
        ResponseBody::MapConflict { current: 1 }
    );
    // Someone else moves the map to epoch 2; the resend now applies.
    m.client().cas(1, &map(2, 2)).unwrap();
    assert_eq!(
        raw.call_session(early, Some(session)).unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(m.client().get().unwrap(), Some(map(3, 3)));
}

/// The meta group refuses data requests but serves the admin requests
/// that manage its own replicas: a leader transfer, a learner added and
/// removed, and a retire (refused for the leader, by the leader rule, not
/// by the meta group's filter; done for a follower).
#[test]
fn the_meta_group_takes_leader_transfers_membership_changes_and_retires() {
    let m = Meta::start(10_000);
    let mut c = m.client();
    c.cas(0, &map(1, 1)).unwrap();
    let mut raw = m.raw();

    let old = m.wait_leader(None);
    let to = (1..=3).find(|id| *id != old).unwrap();
    assert_eq!(
        raw.call(RequestKind::TransferLeader { to }).unwrap(),
        ResponseBody::Ok
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while !m.handles[&to].status.is_leader() {
        assert!(Instant::now() < deadline, "replica {to} never took over");
        std::thread::sleep(Duration::from_millis(10));
    }

    // A learner at an address of its own (nothing listens there).
    let addr = common::free_bases(1, 1)[&1].clone();
    assert_eq!(
        raw.call(RequestKind::ConfChange {
            kind: 1,
            node: 4,
            addr,
        })
        .unwrap(),
        ResponseBody::Ok
    );
    let leader = m.wait_leader(None);
    assert!(m.status(leader).learners.contains(&4));
    assert_eq!(
        raw.call(RequestKind::ConfChange {
            kind: 2,
            node: 4,
            addr: String::new(),
        })
        .unwrap(),
        ResponseBody::Ok
    );
    let leader = m.wait_leader(None);
    let st = m.status(leader);
    assert!(
        !st.learners.contains(&4) && st.voters == vec![1, 2, 3],
        "{st:?}"
    );
    c.cas(1, &map(2, 2)).unwrap();

    let at = |id: u64| {
        let mut one = Client::new(vec![m.addrs[&id].clone()]);
        one.cluster = m.cluster;
        one.call(RequestKind::Retire)
    };
    // Both retires run with the leader pinned. Read unpinned, the leader
    // could change before its Retire arrived, and a Retire that reaches a
    // follower retires it (docs/flakes.md, 2026-12-30).
    let leader = m.pinned_leader();
    let r = at(leader);
    assert!(
        matches!(&r, Err(ClientError::Rejected(w)) if w.contains("refusing to retire the leader")),
        "{r:?}"
    );
    assert_eq!(m.status(leader).leader, leader, "the pin did not hold");
    let follower = (1..=3).find(|id| *id != leader).unwrap();
    assert_eq!(at(follower).unwrap(), ResponseBody::Ok);
    for h in m.handles.values() {
        h.hold_ticks(false);
    }
    // Two voters of three still answer.
    c.cas(2, &map(3, 3)).unwrap();
    assert_eq!(c.get().unwrap(), Some(map(3, 3)));
}

/// `ServerHandle::hold_ticks` pins a leader: with every replica's ticks
/// held, the leader cut off from both followers for 2 s (20 or more election
/// timeouts at 5 ms ticks) is still the leader at the same term on all three
/// replicas. Released, the followers elect one of themselves.
#[test]
fn held_ticks_pin_the_leader_through_a_partition() {
    let m = Meta::start(10_000);
    m.client().cas(0, &map(1, 1)).unwrap();
    let leader = m.pinned_leader();
    let term = m.status(leader).term;
    let mut one = Client::new(vec![m.addrs[&leader].clone()]);
    one.cluster = m.cluster;
    one.chaos((1..=3).filter(|id| *id != leader).collect(), 0)
        .unwrap();
    std::thread::sleep(Duration::from_secs(2));
    for id in 1..=3 {
        let s = m.status(id);
        assert_eq!((s.leader, s.term), (leader, term), "replica {id}: {s:?}");
    }
    for h in m.handles.values() {
        h.hold_ticks(false);
    }
    let new = m.wait_leader(Some(leader));
    assert_ne!(new, leader);
    assert!(m.status(new).term > term);
}

/// A CAS entry replayed after a crash that kept its map row but lost its
/// session row (a torn WAL tail can: the batch is one write of separately
/// checksummed records) and the applied marker. Judged again, it would
/// conflict with its own epoch and leave the session unrecorded on this
/// replica alone, so a resend would be answered `MapConflict` for a CAS
/// that applied. The map row names the entry that installed it, so the
/// replay is recognised: the session is recorded and the resend is `Ok`.
#[test]
fn a_replayed_cas_whose_session_row_was_lost_records_it_and_answers_ok() {
    const APPLIED: &[u8] = b"\x00\x00rkv/applied";
    let mut m = Meta::with(1, 10_000);
    let mut raw = m.raw();
    let session = Session {
        id: rand::random::<u64>() | 1,
        seq: 1,
    };
    let first = RequestKind::MapCas {
        expect_epoch: 0,
        epoch: 1,
        map: serde_json::to_vec(&map(1, 1)).unwrap(),
    };
    assert_eq!(
        raw.call_session(first.clone(), Some(session)).unwrap(),
        ResponseBody::Ok
    );
    m.stop(1);

    let open = |m: &Meta| {
        let mut o = Options::small_for_tests();
        o.bounds_exempt_prefix = Some(b"\x00\x00".to_vec());
        Db::open(m.dir.path().join("meta1").join("db"), o).unwrap()
    };
    let le = |v: &[u8]| u64::from_le_bytes(v[..8].try_into().unwrap());
    let mut skey = META_SESSION.to_vec();
    skey.extend_from_slice(&session.id.to_be_bytes());
    let installed_at = {
        let db = open(&m);
        let row = db.get(META_MAP).unwrap().expect("map row");
        assert_eq!(le(&row), 1);
        let at = le(&row[8..]);
        assert!(le(&db.get(APPLIED).unwrap().unwrap()) >= at);
        // Written in the same batch as the map row.
        assert_eq!(le(&db.get(&skey).unwrap().expect("session row")), 1);
        // The crash: the session row and the marker are gone, the map
        // row stays.
        db.write_batch(vec![
            WriteOp::Delete(skey.clone()),
            WriteOp::Put(APPLIED.to_vec(), (at - 1).to_le_bytes().to_vec()),
        ])
        .unwrap();
        at
    };

    m.start_node(1);
    // A new leader takes writes only once it has applied its own no-op,
    // so the replay is done before this resend is judged.
    assert_eq!(
        raw.call_session(first, Some(session)).unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(m.client().get().unwrap(), Some(map(1, 1)));
    m.stop(1);
    let db = open(&m);
    assert_eq!(
        le(&db.get(&skey).unwrap().expect("session row recorded")),
        1
    );
    let row = db.get(META_MAP).unwrap().unwrap();
    assert_eq!((le(&row), le(&row[8..])), (1, installed_at));
    assert!(le(&db.get(APPLIED).unwrap().unwrap()) > installed_at);
}

/// The log index at which replica `id` applied the entry whose trace line
/// contains `what` (the trace ring is on in these tests).
fn traced_apply_index(m: &Meta, id: u64, what: &str) -> u64 {
    let dir = m.dir.path().join(format!("meta{id}"));
    let mut found = None;
    for e in std::fs::read_dir(&dir).unwrap() {
        let p = e.unwrap().path();
        if !p
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("trace.")
        {
            continue;
        }
        for line in std::fs::read_to_string(&p).unwrap().lines() {
            if !line.contains(what) {
                continue;
            }
            if let Some(rest) = line.split(" apply idx=").nth(1) {
                found = Some(rest.split(' ').next().unwrap().parse::<u64>().unwrap());
            }
        }
    }
    found.unwrap_or_else(|| panic!("replica {id} traced no apply of {what:?}"))
}

/// From the review (the verifier's reproduction): a CAS that conflicted,
/// replayed after a later CAS installed the epoch it had expected. A
/// (expect 3, epoch 4) lost to epoch 1; B (expect 1, epoch 3) then won.
/// A process crash after B's write and before the applied marker replays
/// both on one replica. Judged again, A would see epoch 3 and install 4
/// there alone. It must not be judged again: the stored map names B as
/// its installer, and A comes before B.
#[test]
fn a_replayed_conflict_is_not_judged_against_a_later_map() {
    const APPLIED: &[u8] = b"\x00\x00rkv/applied";
    let mut m = Meta::start(10_000);
    let mut raw = m.raw();
    let cas = |expect: u64, epoch: u64| RequestKind::MapCas {
        expect_epoch: expect,
        epoch,
        map: serde_json::to_vec(&map(epoch, epoch)).unwrap(),
    };
    let sess = || Session {
        id: rand::random::<u64>() | 1,
        seq: 1,
    };
    assert_eq!(
        raw.call_session(cas(0, 1), Some(sess())).unwrap(),
        ResponseBody::Ok
    );
    // A names an epoch nobody has installed yet: refused, current is 1.
    let a_session = sess();
    assert_eq!(
        raw.call_session(cas(3, 4), Some(a_session)).unwrap(),
        ResponseBody::MapConflict { current: 1 }
    );
    // B installs epoch 3.
    assert_eq!(
        raw.call_session(cas(1, 3), Some(sess())).unwrap(),
        ResponseBody::Ok
    );
    for id in 1..=3 {
        assert_eq!(m.client_for(id).get().unwrap(), Some(map(3, 3)));
    }
    let leader = m.wait_leader(None);
    let victim = (1..=3).find(|i| *i != leader).unwrap();
    m.stop(victim);
    let a_index = traced_apply_index(&m, victim, "map-cas expect=3 epoch=4 ");
    let le = |v: &[u8]| u64::from_le_bytes(v[..8].try_into().unwrap());
    {
        let mut o = Options::small_for_tests();
        o.bounds_exempt_prefix = Some(b"\x00\x00".to_vec());
        let db = Db::open(m.dir.path().join(format!("meta{victim}")).join("db"), o).unwrap();
        let row = db.get(META_MAP).unwrap().expect("map row");
        let b_index = le(&row[8..]);
        assert_eq!(le(&row), 3);
        assert!(a_index < b_index, "A at {a_index}, B at {b_index}");
        assert!(le(&db.get(APPLIED).unwrap().unwrap()) >= b_index);
        // The crash: every engine write is kept, the applied marker is
        // from before A.
        db.put(APPLIED, &(a_index - 1).to_le_bytes()).unwrap();
    }
    m.start_node(victim);
    let on_victim = m.client_for(victim).get().unwrap();
    let on_leader = m.client_for(leader).get().unwrap();
    assert_eq!(on_leader, Some(map(3, 3)));
    assert_eq!(
        on_victim, on_leader,
        "replica {victim} left the group's state on replay"
    );
    // The replay recorded no session for A on the victim either: A's
    // client resends it (same number) through the victim as leader, and
    // every replica judges it afresh against epoch 3, so it installs 4
    // everywhere. Had the victim recorded A's session, it alone would
    // skip the resend as a duplicate and keep epoch 3.
    assert_eq!(
        raw.call(RequestKind::TransferLeader { to: victim })
            .unwrap(),
        ResponseBody::Ok
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while !m.handles[&victim].status.is_leader() {
        assert!(
            Instant::now() < deadline,
            "replica {victim} never took over"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        raw.call_session(cas(3, 4), Some(a_session)).unwrap(),
        ResponseBody::Ok
    );
    for id in 1..=3 {
        assert_eq!(
            m.client_for(id).get().unwrap(),
            Some(map(4, 4)),
            "replica {id}"
        );
    }
}

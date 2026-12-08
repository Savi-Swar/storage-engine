//! Three real servers on localhost TCP: writes and linearizable reads
//! through the client, leader failover, restart from disk, snapshot
//! install for a node that fell behind the compacted log.

mod common;

use lsm::replicated::{
    Admin, Client, ClientError, RequestKind, ResponseBody, Server, ServerConfig, ServerHandle,
    Session, ShardMap,
};
use lsm::Options;
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

struct Cluster {
    dir: tempfile::TempDir,
    addrs: BTreeMap<u64, String>,
    handles: BTreeMap<u64, ServerHandle>,
    snapshot_threshold: u64,
    /// Random per cluster: servers refuse peers of another cluster, and
    /// this cluster's clients refuse its servers.
    cluster: u64,
    /// Nodes whose timestamp-oracle clock runs ahead, in milliseconds.
    tso_ahead: BTreeMap<u64, u64>,
}

impl Cluster {
    fn start(n: u64, snapshot_threshold: u64) -> Cluster {
        let mut c = Cluster::unstarted(n, snapshot_threshold);
        for id in 1..=n {
            c.start_node(id, c.bind(id));
        }
        c
    }

    /// Ports for `n` nodes, none started. The ports come from
    /// `common::free_bases` (below the ephemeral range, never shared with
    /// another test in this process), so a stopped node's port is still
    /// free when it restarts.
    fn unstarted(n: u64, snapshot_threshold: u64) -> Cluster {
        Cluster {
            dir: common::test_dir(),
            addrs: common::free_bases(n as usize, 1),
            handles: BTreeMap::new(),
            snapshot_threshold,
            cluster: rand::random::<u64>() | 1,
            tso_ahead: BTreeMap::new(),
        }
    }

    fn bind(&self, id: u64) -> TcpListener {
        TcpListener::bind(&self.addrs[&id]).unwrap()
    }

    fn start_node(&mut self, id: u64, listener: TcpListener) {
        let mut cfg = ServerConfig::new(
            id,
            self.dir.path().join(format!("n{id}")),
            listener,
            self.addrs.clone(),
        );
        cfg.tick = Duration::from_millis(5);
        cfg.election_tick = 10;
        cfg.snapshot_threshold = self.snapshot_threshold;
        cfg.sync = false;
        cfg.db_options = Options::small_for_tests();
        cfg.request_timeout_ticks = 400;
        // Fault injection is honoured only when a test asks for it.
        cfg.chaos = true;
        // Every test runs with the trace ring on (1 MiB per replica).
        cfg.trace_mb = 1;
        cfg.cluster_id = self.cluster;
        cfg.tso_clock_ahead_ms = self.tso_ahead.get(&id).copied().unwrap_or(0);
        let h = Server::start(cfg).unwrap();
        self.handles.insert(id, h);
    }

    fn stop(&mut self, id: u64) {
        self.handles.remove(&id).unwrap().stop();
    }

    fn restart(&mut self, id: u64) {
        let addr = self.addrs[&id].clone();
        let deadline = Instant::now() + Duration::from_secs(5);
        let listener = loop {
            match TcpListener::bind(&addr) {
                Ok(l) => break l,
                Err(e) if Instant::now() < deadline => {
                    let _ = e;
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(e) => panic!("rebind {addr}: {e}"),
            }
        };
        self.start_node(id, listener);
    }

    fn client(&self) -> Client {
        let mut c = Client::new(self.addrs.values().cloned().collect());
        c.timeout = Duration::from_secs(15);
        c.cluster = self.cluster;
        c
    }

    fn client_for(&self, id: u64) -> Client {
        let mut c = Client::new(vec![self.addrs[&id].clone()]);
        c.timeout = Duration::from_secs(15);
        c.cluster = self.cluster;
        c
    }

    fn leader(&self) -> Option<u64> {
        self.handles
            .iter()
            .find(|(_, h)| h.status.is_leader())
            .map(|(id, _)| *id)
    }

    fn wait_leader(&self) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(l) = self.leader() {
                return l;
            }
            assert!(Instant::now() < deadline, "no leader elected");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn applied(&self, id: u64) -> u64 {
        self.handles[&id].status.applied.load(Ordering::Relaxed)
    }

    fn wait_applied_at_least(&self, id: u64, target: u64) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while self.applied(id) < target {
            assert!(
                Instant::now() < deadline,
                "node {id} applied {} < {target}",
                self.applied(id)
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn key(i: u64) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

fn val(i: u64, gen: u64) -> Vec<u8> {
    format!("v{gen}-{i}").into_bytes()
}

#[test]
fn put_get_scan_delete() {
    let c = Cluster::start(3, 10_000);
    c.wait_leader();
    let mut cl = c.client();
    for i in 0..100 {
        cl.put(&key(i), &val(i, 0)).unwrap();
    }
    for i in 0..100 {
        assert_eq!(cl.get(&key(i)).unwrap(), Some(val(i, 0)));
    }
    assert_eq!(cl.get(b"missing").unwrap(), None);
    let kvs = cl.scan(&key(10), Some(&key(20)), 100).unwrap();
    assert_eq!(kvs.len(), 10);
    assert_eq!(kvs[0].0, key(10));
    assert_eq!(kvs[9].0, key(19));
    let kvs = cl.scan(b"", None, 7).unwrap();
    assert_eq!(kvs.len(), 7);
    for i in 0..50 {
        cl.delete(&key(i)).unwrap();
    }
    assert_eq!(cl.get(&key(0)).unwrap(), None);
    assert_eq!(cl.get(&key(50)).unwrap(), Some(val(50, 0)));
    assert_eq!(cl.scan(b"", None, 1000).unwrap().len(), 50);
    // Reads from a follower are linearizable too (ReadIndex forwarded).
    let follower = (1..=3).find(|id| Some(*id) != c.leader()).unwrap();
    let mut fc = c.client_for(follower);
    assert_eq!(fc.get(&key(99)).unwrap(), Some(val(99, 0)));
}

#[test]
fn invalid_keys_rejected() {
    let c = Cluster::start(3, 10_000);
    c.wait_leader();
    let mut cl = c.client();
    assert!(matches!(
        cl.put(b"", b"x"),
        Err(lsm::replicated::ClientError::Rejected(_))
    ));
    assert!(matches!(
        cl.put(b"\x00\x00rkv/applied", b"x"),
        Err(lsm::replicated::ClientError::Rejected(_))
    ));
}

#[test]
fn leader_failover_keeps_every_acknowledged_write() {
    let mut c = Cluster::start(3, 10_000);
    let leader = c.wait_leader();
    let mut cl = c.client();
    for i in 0..50 {
        cl.put(&key(i), &val(i, 0)).unwrap();
    }
    c.stop(leader);
    let t0 = Instant::now();
    cl.put(&key(50), &val(50, 0)).unwrap();
    let first = t0.elapsed();
    for i in 51..100 {
        cl.put(&key(i), &val(i, 0)).unwrap();
    }
    let all = t0.elapsed();
    let new_leader = c.wait_leader();
    assert_ne!(new_leader, leader);
    eprintln!("failover: first write after leader stop {first:?}, 50 writes {all:?}");
    // docs/raft.md target: a new leader serves writes within 2 s.
    assert!(first < Duration::from_secs(2), "failover took {first:?}");
    record_evidence(
        "cluster-failover.jsonl",
        &format!(
            "{{\"first_write_ms\":{:.1},\"fifty_writes_ms\":{:.1},\"tick_ms\":5,\"election_tick\":10,\"nodes\":3,\"loadavg\":\"{}\"}}",
            first.as_secs_f64() * 1e3,
            all.as_secs_f64() * 1e3,
            loadavg()
        ),
    );
    for i in 0..100 {
        assert_eq!(cl.get(&key(i)).unwrap(), Some(val(i, 0)));
    }
    // The old leader comes back from disk and catches up.
    c.restart(leader);
    let target = c.applied(new_leader);
    c.wait_applied_at_least(leader, target);
    let mut old = c.client_for(leader);
    for i in 0..100 {
        assert_eq!(old.get(&key(i)).unwrap(), Some(val(i, 0)));
    }
}

#[test]
fn restart_all_nodes_preserves_data() {
    let mut c = Cluster::start(3, 10_000);
    c.wait_leader();
    let mut cl = c.client();
    for i in 0..200 {
        cl.put(&key(i), &val(i, 1)).unwrap();
    }
    for id in 1..=3 {
        c.stop(id);
    }
    for id in 1..=3 {
        c.restart(id);
    }
    c.wait_leader();
    let mut cl = c.client();
    for i in 0..200 {
        assert_eq!(cl.get(&key(i)).unwrap(), Some(val(i, 1)));
    }
    // Overwrites after restart win.
    cl.put(&key(5), &val(5, 2)).unwrap();
    assert_eq!(cl.get(&key(5)).unwrap(), Some(val(5, 2)));
}

#[test]
fn lagging_node_catches_up_by_snapshot() {
    let mut c = Cluster::start(3, 50);
    c.wait_leader();
    let mut cl = c.client();
    for i in 0..20 {
        cl.put(&key(i), &val(i, 0)).unwrap();
    }
    c.stop(3);
    for i in 20..300 {
        cl.put(&key(i), &val(i, 0)).unwrap();
    }
    let leader = c.wait_leader();
    let taken = c.handles[&leader]
        .status
        .snapshots_taken
        .load(Ordering::Relaxed);
    assert!(taken >= 1, "leader took no snapshot (threshold 50)");
    c.restart(3);
    let target = c.applied(leader);
    c.wait_applied_at_least(3, target);
    let installed = c.handles[&3]
        .status
        .snapshots_installed
        .load(Ordering::Relaxed);
    assert!(
        installed >= 1,
        "node 3 caught up without a snapshot install"
    );
    let mut n3 = c.client_for(3);
    for i in 0..300 {
        assert_eq!(n3.get(&key(i)).unwrap(), Some(val(i, 0)));
    }
    assert_eq!(n3.scan(b"", None, 1000).unwrap().len(), 300);
    // The install traced the payload and the rebuilt engine, and they agree.
    let t = read_trace(&c, 3);
    assert!(
        t.contains("snap-restore index="),
        "no restore line in node 3's trace"
    );
    assert!(
        !t.contains("MISMATCH"),
        "restored engine differs from the snapshot"
    );
}

fn put(k: &[u8], v: &[u8]) -> RequestKind {
    RequestKind::Put {
        key: k.to_vec(),
        value: v.to_vec(),
    }
}

/// Every replica's own view of `k` (followers serve reads locally after a
/// read-index round, so a replica that applied a duplicate shows it).
fn every_replica_reads(c: &Cluster, k: &[u8], want: &[u8]) {
    let leader = c.wait_leader();
    let target = c.applied(leader);
    for id in c.handles.keys().copied().collect::<Vec<_>>() {
        c.wait_applied_at_least(id, target);
        let got = c.client_for(id).get(k).unwrap();
        let shown = got.as_deref().map(String::from_utf8_lossy);
        assert_eq!(got.as_deref(), Some(want), "node {id} reads {shown:?}");
    }
}

#[test]
fn retried_write_applies_once_on_every_replica() {
    // A write whose acknowledgement is lost is retried with the same
    // session number. Without sessions the retry overwrites a later write
    // by someone else: the value appears, disappears and comes back.
    let mut c = Cluster::start(3, 50);
    c.wait_leader();
    let k = b"dup".as_slice();
    let mut a = c.client();
    let s1 = Session { id: 0x5e55, seq: 1 };
    assert_eq!(
        a.call_session(put(k, b"first"), Some(s1)).unwrap(),
        ResponseBody::Ok
    );

    // Node 3 misses the rest and later catches up from a snapshot, so its
    // session table must travel in the snapshot.
    c.stop(3);
    let mut b = c.client();
    b.put(k, b"second").unwrap();
    for i in 0..200 {
        b.put(&key(i), &val(i, 0)).unwrap();
    }
    c.restart(3);
    let leader = c.wait_leader();
    c.wait_applied_at_least(3, c.applied(leader));
    let installed = c.handles[&3]
        .status
        .snapshots_installed
        .load(Ordering::Relaxed);
    assert!(installed >= 1, "node 3 caught up without a snapshot");

    // The retry is acknowledged and applied nowhere.
    assert_eq!(
        a.call_session(put(k, b"first"), Some(s1)).unwrap(),
        ResponseBody::Ok
    );
    every_replica_reads(&c, k, b"second");

    // The session's next write applies normally.
    let s2 = Session { id: 0x5e55, seq: 2 };
    assert_eq!(
        a.call_session(put(k, b"third"), Some(s2)).unwrap(),
        ResponseBody::Ok
    );
    every_replica_reads(&c, k, b"third");

    // The table survives a full restart.
    b.put(k, b"fourth").unwrap();
    for id in 1..=3 {
        c.stop(id);
    }
    for id in 1..=3 {
        c.restart(id);
    }
    c.wait_leader();
    let mut a = c.client();
    assert_eq!(
        a.call_session(put(k, b"third"), Some(s2)).unwrap(),
        ResponseBody::Ok
    );
    every_replica_reads(&c, k, b"fourth");

    // The plain client API numbers its own writes.
    a.put(k, b"fifth").unwrap();
    every_replica_reads(&c, k, b"fifth");
}

/// With `LSM_EVIDENCE_DIR` set (`scripts/evidence.sh`), append one JSON line
/// per run so the README's figure comes from a committed file, not a print.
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

fn tso(cl: &mut Client) -> u64 {
    use lsm::replicated::txn::{TxnOp, TxnReply};
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match cl.call(RequestKind::Txn(TxnOp::Tso { now_ms: 0 })).unwrap() {
            ResponseBody::Txn(TxnReply::Ts(ts)) => return ts,
            // A leader that has not committed in its term yet answers
            // "not now": ask again, as `ShardedClient::timestamp` does.
            ResponseBody::Timeout if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(5))
            }
            other => panic!("timestamp: {other:?}"),
        }
    }
}

/// Timestamps increase in real time whoever leads: each is above every
/// timestamp whose request had been answered before its own was sent,
/// and none is handed out twice, through leadership transfers and a
/// stopped leader. The nodes' clocks differ by 10 and 20 s, and
/// leadership moves from a faster clock to a slower one at least once
/// (node 1 to node 2), where a leader going by its own clock would hand
/// out timestamps below the earlier leader's.
#[test]
fn timestamps_increase_across_leader_changes() {
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;
    let mut c = Cluster::unstarted(3, 10_000);
    c.tso_ahead = [(1, 20_000), (2, 10_000)].into();
    for id in 1..=3 {
        let l = c.bind(id);
        c.start_node(id, l);
    }
    let mut leaders = vec![c.wait_leader()];
    let stop = Arc::new(AtomicBool::new(false));
    let t0 = Instant::now();
    let workers: Vec<_> = (0..4)
        .map(|_| {
            let mut cl = c.client();
            cl.timeout = Duration::from_secs(20);
            let stop = stop.clone();
            std::thread::spawn(move || {
                // (sent, answered, timestamp)
                let mut got: Vec<(Duration, Duration, u64)> = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let sent = t0.elapsed();
                    let ts = tso(&mut cl);
                    got.push((sent, t0.elapsed(), ts));
                }
                got
            })
        })
        .collect();
    // From node 1 the transfer goes to node 2, from the others to node 1:
    // a few rounds always include 1 to 2. A transfer may not take (the
    // target was behind), so go on until one did.
    for round in 0..12 {
        if round >= 3 && leaders.windows(2).any(|w| w == [1, 2]) {
            break;
        }
        std::thread::sleep(Duration::from_millis(300));
        let from = c.wait_leader();
        let to = *c.handles.keys().find(|id| **id != from).unwrap();
        let _ = c.client_for(from).call(RequestKind::TransferLeader { to });
        std::thread::sleep(Duration::from_millis(300));
        leaders.push(c.wait_leader());
    }
    let down = c.wait_leader();
    c.stop(down);
    std::thread::sleep(Duration::from_millis(1500));
    leaders.push(c.wait_leader());
    c.restart(down);
    std::thread::sleep(Duration::from_millis(500));
    stop.store(true, Ordering::Relaxed);
    let mut by_answer: Vec<(Duration, Duration, u64)> = workers
        .into_iter()
        .flat_map(|w| w.join().unwrap())
        .collect();
    assert!(
        leaders.windows(2).any(|w| w == [1, 2]),
        "leadership never moved from node 1 to node 2: {leaders:?}"
    );
    assert!(by_answer.len() > 200, "only {} timestamps", by_answer.len());

    let mut seen: Vec<u64> = by_answer.iter().map(|x| x.2).collect();
    seen.sort_unstable();
    let n = seen.len();
    seen.dedup();
    assert_eq!(seen.len(), n, "a timestamp was handed out twice");

    by_answer.sort_by_key(|x| x.1);
    let mut by_send = by_answer.clone();
    by_send.sort_by_key(|x| x.0);
    let (mut i, mut done_max) = (0, 0u64);
    for (sent, _, ts) in by_send {
        while i < by_answer.len() && by_answer[i].1 < sent {
            done_max = done_max.max(by_answer[i].2);
            i += 1;
        }
        assert!(
            ts > done_max,
            "timestamp {ts}, asked for at {sent:?}, is not above {done_max}, answered before that"
        );
    }
}

/// The oracle's bound is replicated state: a replica restored from a
/// snapshot must hold the same value as the others, or as leader it would
/// start below timestamps already handed out.
#[test]
fn a_snapshot_carries_the_timestamp_oracle() {
    let mut c = Cluster::start(3, 50);
    c.wait_leader();
    let mut cl = c.client();
    tso(&mut cl);
    c.stop(3);
    let mut last = 0;
    for _ in 0..300 {
        let ts = tso(&mut cl);
        assert!(ts > last, "timestamp {ts} after {last}");
        last = ts;
    }
    // Plain writes past the snapshot threshold, so the snapshot node 3
    // installs comes after the last allocation: no oracle entry replays
    // on top of it to paper over a missing value.
    for i in 0..150 {
        cl.put(&key(i), &val(i, 0)).unwrap();
    }
    let leader = c.wait_leader();
    c.restart(3);
    c.wait_applied_at_least(3, c.applied(leader));
    let installed = c.handles[&3]
        .status
        .snapshots_installed
        .load(Ordering::Relaxed);
    assert!(
        installed >= 1,
        "node 3 caught up without a snapshot install"
    );
    // Nothing allocated since: every replica holds the same bound, at or
    // above the last timestamp handed out.
    let ids: Vec<u64> = c.handles.keys().copied().collect();
    for id in ids {
        c.stop(id);
    }
    let bound = |id: u64| {
        let db = lsm::db::Db::open(
            c.dir.path().join(format!("n{id}")).join("db"),
            Options::small_for_tests(),
        )
        .unwrap();
        lsm::replicated::txn::tso_bound(&db).unwrap()
    };
    let on_leader = bound(leader);
    assert!(on_leader >= last, "bound {on_leader} below {last}");
    assert_eq!(bound(3), on_leader, "node 3's oracle state");
}

/// Request ids match a node's own log entries and read-index rounds to
/// waiting clients. Entries from before a crash can apply after the
/// restart, so a restarted node must not reuse its earlier ids, or a
/// leftover entry's reply (an old timestamp) answers a new request.
#[test]
fn a_restarted_node_does_not_reuse_request_ids() {
    let mut c = Cluster::start(3, 10_000);
    c.wait_leader();
    let first = c.handles[&2].status.first_req_id.load(Ordering::Relaxed);
    let mut n2 = c.client_for(2);
    let sent = 50;
    for i in 0..sent {
        n2.put(&key(i), &val(i, 0)).unwrap();
        n2.get(&key(i)).unwrap();
    }
    c.stop(2);
    c.restart(2);
    let again = c.handles[&2].status.first_req_id.load(Ordering::Relaxed);
    assert!(
        again > first + 2 * sent,
        "restarted node 2 starts its request ids at {again}; its first life used {first}..{}",
        first + 2 * sent
    );
}

/// Commit `key = value` as a one-key transaction through `cl`; returns
/// the commit timestamp.
fn txn_put(cl: &mut Client, key: &[u8], value: &[u8]) -> u64 {
    use lsm::replicated::txn::{self, Outcome, TxnOp, TxnReply};
    let start_ts = tso(cl);
    let pre = TxnOp::Prewrite {
        start_ts,
        primary: key.to_vec(),
        ttl: txn::ms(60_000),
        muts: vec![(key.to_vec(), Some(value.to_vec()))],
    };
    let ok = ResponseBody::Txn(TxnReply::Outcome(Outcome::Ok));
    assert_eq!(cl.call(RequestKind::Txn(pre)).unwrap(), ok);
    let commit_ts = tso(cl);
    let commit = TxnOp::Commit {
        keys: vec![key.to_vec()],
        start_ts,
        commit_ts,
    };
    assert_eq!(cl.call(RequestKind::Txn(commit)).unwrap(), ok);
    commit_ts
}

/// Guard for the read path: a snapshot read sent to a replica cut off
/// from the leader must not answer from the replica's own, stale state.
/// It waits for a read index, so it returns the newer version, is
/// redirected, or times out, but never returns the older version.
#[test]
fn a_cut_off_replica_does_not_serve_a_stale_snapshot_read() {
    use lsm::replicated::txn::{Read, TxnOp, TxnReply};
    let c = Cluster::start(3, 10_000);
    let leader = c.wait_leader();
    let f = *c.handles.keys().find(|id| **id != leader).unwrap();
    let others: Vec<u64> = c.handles.keys().copied().filter(|id| *id != f).collect();
    let k = b"guard/key";
    let mut cl = c.client();
    txn_put(&mut cl, k, b"old");
    c.wait_applied_at_least(f, c.applied(leader));

    c.client_for(f).chaos(others.clone(), 0).unwrap();
    let mut rest = Client::new(others.iter().map(|id| c.addrs[id].clone()).collect());
    rest.timeout = Duration::from_secs(15);
    txn_put(&mut rest, k, b"new");
    let read_ts = tso(&mut rest);

    let mut cut = Client::new(vec![c.addrs[&f].clone()]);
    cut.timeout = Duration::from_secs(2);
    let get = || {
        RequestKind::Txn(TxnOp::Get {
            key: k.to_vec(),
            ts: read_ts,
        })
    };
    if let Ok(ResponseBody::Txn(TxnReply::Read(Read::Value(v)))) = cut.call(get()) {
        assert_eq!(
            v.as_deref(),
            Some(&b"new"[..]),
            "cut-off replica {f} served a stale read"
        );
    }

    // Healed, the same replica answers with the newer version.
    c.client_for(f).chaos(vec![], 0).unwrap();
    let mut healed = Client::new(vec![c.addrs[&f].clone()]);
    healed.timeout = Duration::from_secs(15);
    match healed.call(get()).unwrap() {
        ResponseBody::Txn(TxnReply::Read(Read::Value(v))) => {
            assert_eq!(v.as_deref(), Some(&b"new"[..]))
        }
        other => panic!("read after heal: {other:?}"),
    }
}

/// A test that fails with `RKV_TEST_KEEP` set leaves the cluster's
/// directory (every node's data and trace ring) for CI to upload.
impl Drop for Cluster {
    fn drop(&mut self) {
        // Stop the nodes before their directory goes (or is kept).
        let ids: Vec<u64> = self.handles.keys().copied().collect();
        for id in ids {
            self.stop(id);
        }
        if std::thread::panicking() && common::keep_root().is_some() {
            self.dir.disable_cleanup(true);
            eprintln!(
                "kept the cluster's directory: {}",
                self.dir.path().display()
            );
        }
    }
}

/// Every `trace.*` segment of node `id`, oldest first, concatenated.
fn read_trace(c: &Cluster, id: u64) -> String {
    let dir = c.dir.path().join(format!("n{id}"));
    let mut segs: Vec<(u64, String)> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| {
            let name = e.unwrap().file_name().into_string().unwrap();
            let n = name.strip_prefix("trace.")?.parse().ok()?;
            Some((n, std::fs::read_to_string(dir.join(&name)).unwrap()))
        })
        .collect();
    segs.sort();
    segs.into_iter().map(|(_, t)| t).collect()
}

/// Waits until node `id`, possibly a follower, has applied and traced a
/// line containing `want`. Comparing applied counters raced: the leader can
/// answer before it publishes its applied index, and the trace is flushed
/// once per Raft ready batch, so this polls the file itself.
fn wait_traced(c: &Cluster, id: u64, want: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !read_trace(c, id).contains(want) {
        assert!(
            Instant::now() < deadline,
            "node {id} never traced {want}:\n{}",
            read_trace(c, id)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The trace ring holds what the Dec 4 anomaly's node logs lacked: which
/// timestamp the oracle's leader handed out to which client request, the
/// entries that raised the oracle's bound, which reads were served at
/// what index, and a killed incarnation's last lines.
#[test]
fn the_trace_records_timestamps_replies_and_reads_across_a_restart() {
    use lsm::replicated::txn::TxnOp;
    let mut c = Cluster::start(3, 10_000);
    c.wait_leader();
    let mut n2 = c.client_for(2);
    let commit_ts = txn_put(&mut n2, b"acct1", b"100");
    let get = |n2: &mut Client, ts: u64| {
        n2.call(RequestKind::Txn(TxnOp::Get {
            key: b"acct1".to_vec(),
            ts,
        }))
        .unwrap()
    };
    get(&mut n2, commit_ts);
    // Node 2 may be a follower that has not applied the commit yet;
    // stopped before it does, it applies the entry in its second life.
    wait_traced(&c, 2, &format!("commit={commit_ts} acct1"));
    c.stop(2);
    c.restart(2);
    c.wait_leader();
    let mut n2 = c.client_for(2);
    let after = tso(&mut n2);
    assert!(after > commit_ts);
    get(&mut n2, after);
    let second = txn_put(&mut n2, b"acct2", b"7");
    assert!(second > after);
    wait_traced(&c, 2, &format!("commit={second} acct2"));
    let ids: Vec<u64> = c.handles.keys().copied().collect();
    for id in ids {
        c.stop(id);
    }
    let traces: Vec<String> = (1..=3).map(|id| read_trace(&c, id)).collect();
    let all = traces.concat();

    // Each timestamp was handed out once, by one node (the oracle's
    // leader then), on a line that names the client request it answered.
    for ts in [commit_ts, after] {
        let lines: Vec<&str> = all
            .lines()
            .filter(|l| l.ends_with(&format!("-> ts={ts}")) && l.contains(" tso req="))
            .collect();
        assert_eq!(lines.len(), 1, "timestamp {ts}: {lines:?}\n{all}");
        assert!(lines[0].contains(" client="), "{}", lines[0]);
    }
    // The entries that raised the oracle's bound are applied by every
    // replica: a bound at or above the timestamps handed out under it.
    let raised: Vec<u64> = all
        .lines()
        .filter(|l| l.contains(" apply ") && l.contains("tso now_ms="))
        .filter_map(|l| l.rsplit("-> ts=").next()?.trim().parse().ok())
        .collect();
    assert!(raised.iter().any(|b| *b >= after), "{raised:?}\n{all}");
    assert!(
        all.contains("commit start=") && all.contains(" read req="),
        "{all}"
    );
    // The reads, on whichever node led when they were served.
    for ts in [commit_ts, after] {
        assert!(all.contains(&format!("get acct1 ts={ts}")), "{all}");
    }

    // Node 2 kept its first life's lines across the restart, and its
    // second life applied the later commit.
    let t2 = &traces[1];
    let lives: Vec<usize> = t2
        .match_indices(" start node=2 first_req=")
        .map(|(i, _)| i)
        .collect();
    assert_eq!(lives.len(), 2, "one start line per incarnation:\n{t2}");
    assert!(
        t2[..lives[1]].contains(&format!("commit={commit_ts} acct1")),
        "{t2}"
    );
    assert!(
        t2[lives[1]..].contains(&format!("commit={second} acct2")),
        "{t2}"
    );
}

fn status_of(c: &Cluster, id: u64) -> lsm::replicated::StatusInfo {
    match c.client_for(id).call(RequestKind::Status) {
        Ok(ResponseBody::Status(s)) => *s,
        other => panic!("status of node {id}: {other:?}"),
    }
}

/// Cluster A's configuration sends node 3's traffic to cluster B's node 3
/// (the port A's node 3 had was taken over while it was down). B's node
/// must ignore A's leader: A never matches anything on it, and B's node
/// keeps following B.
#[test]
fn a_peer_address_that_reaches_another_cluster_is_refused() {
    let b = Cluster::start(3, 10_000);
    let b_leader = b.wait_leader();
    let mut bl = b.client();
    for i in 0..10 {
        bl.put(&key(i), &val(i, 0)).unwrap();
    }

    let mut a = Cluster::unstarted(3, 10_000);
    a.addrs.insert(3, b.addrs[&3].clone());
    a.start_node(1, a.bind(1));
    a.start_node(2, a.bind(2));
    let a_leader = a.wait_leader();
    // A's client is told about all three addresses; it refuses B's node.
    let mut al = a.client();
    for i in 0..50 {
        al.put(&key(i), &val(i, 1)).unwrap();
    }
    std::thread::sleep(Duration::from_millis(300)); // many heartbeats

    let s = status_of(&a, a_leader);
    let matched3 = s.progress.iter().find(|(n, _)| *n == 3).map(|p| p.1);
    assert_eq!(matched3, Some(0), "A matched entries on B's node: {s:?}");
    let b3 = status_of(&b, 3);
    assert_eq!(b3.cluster, b.cluster);
    assert_eq!(
        b3.leader, b_leader,
        "B's node 3 follows someone else: {b3:?}"
    );
    // B still serves B's data, through node 3 too.
    bl.put(&key(99), &val(99, 0)).unwrap();
    let target = b.handles[&b_leader].status.applied.load(Ordering::Relaxed);
    b.wait_applied_at_least(3, target);
    for i in 0..10 {
        assert_eq!(bl.get(&key(i)).unwrap(), Some(val(i, 0)));
    }
    // A client of A pointed only at B's node gets a refusal, not B's data.
    let mut wrong = a.client_for(3);
    wrong.timeout = Duration::from_millis(500);
    match wrong.get(&key(0)) {
        Err(ClientError::WrongCluster(why)) => assert!(why.contains("is in cluster"), "{why}"),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// An admin tool given the wrong cluster id (a stale map, a reused port)
/// is refused before it can ask a node anything, so a membership change,
/// split or merge cannot land on another cluster.
#[test]
fn an_admin_of_another_cluster_is_refused() {
    let c = Cluster::start(3, 10_000);
    let leader = c.wait_leader();
    let mut wrong = Admin::new(ShardMap::single(c.addrs.clone()));
    wrong.cluster = c.cluster ^ 0xff;
    wrong.timeout = Duration::from_millis(500);
    match wrong.status(leader, 0) {
        Err(ClientError::WrongCluster(why)) => assert!(why.contains("is in cluster"), "{why}"),
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert!(
        wrong.leader(0).is_err(),
        "found a leader in another cluster"
    );
    assert!(
        wrong.split_large(0).is_err(),
        "split another cluster's shard"
    );

    let mut right = Admin::new(ShardMap::single(c.addrs.clone()));
    right.cluster = c.cluster;
    assert_eq!(right.leader(0).unwrap().0, leader);
}

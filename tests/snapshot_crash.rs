//! A replica killed at each step of a snapshot install must come back with
//! the leader's state.
//!
//! Dec 4 2026: a jepsen replay found a replica that restarted with the log
//! saying "applied through 21503" and an engine holding entry 21480's
//! state. A follower records an installed snapshot in its Raft log (and
//! drops the entries before it) before it rebuilds the engine. A crash in
//! between left the engine behind, and the restarted node began applying
//! after the snapshot, so entries 21481 to 21503 were never applied.
//!
//! These tests run real `rkv` processes. `RKV_FAILPOINT=<step>` makes the
//! follower abort (no unwinding or destructors, like `kill -9`) at one step
//! of the install. It is then restarted without the failpoint and must
//! serve the same values as the leader, for keys whose newest write came
//! after it fell behind.
//!
//! Every cluster here has its own random cluster id, and its clients check
//! it. CI run 47555405024 read a value only a fresh cluster could hold from
//! node 3's address; the ports then came from `bind(0)` and were released,
//! so another test's cluster may have answered there. With the ids, such a
//! node is refused (`a_client_pointed_at_another_clusters_node_is_refused`).

mod common;

use lsm::replicated::{Client, ClientError, RequestKind, ResponseBody};
use std::fs;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Node {
    id: u64,
    dir: PathBuf,
    child: Option<Child>,
}

struct Cluster {
    /// Deleted on drop, unless the test failed and RKV_TEST_KEEP
    /// names a directory: then the nodes' data, logs and trace rings stay
    /// there for the failure to be read.
    tmp: Option<tempfile::TempDir>,
    peers: Vec<String>,
    addrs: Vec<String>,
    nodes: Vec<Node>,
    /// This cluster's id, given to every node and checked by its clients.
    cluster: u64,
}

impl Cluster {
    /// Three nodes on fresh ports, all answering. The ports come from
    /// `common::free_bases`: below every OS's ephemeral range, so no
    /// outgoing connection gets one as its source port, and never handed
    /// to another test in this process. Picking them with `bind(0)` and
    /// releasing them let node 3 lose its port while it was down (CI run
    /// 47566865783: AddrInUse on a restart). A node that still fails to
    /// come up starts the cluster over on new ports.
    fn start() -> Cluster {
        for attempt in 1..=5 {
            let mut c = Cluster::on_fresh_ports();
            for i in 0..3 {
                c.spawn(i, None);
            }
            if c.all_up(Duration::from_secs(30)) {
                return c;
            }
            eprintln!(
                "start attempt {attempt}: a node did not come up\n{}",
                c.dump()
            );
        }
        panic!("the cluster did not start in 5 attempts");
    }

    fn on_fresh_ports() -> Cluster {
        let tmp = match std::env::var_os("RKV_TEST_KEEP") {
            Some(d) => {
                fs::create_dir_all(&d).unwrap();
                let name = std::thread::current().name().unwrap_or("test").to_string();
                tempfile::Builder::new()
                    .prefix(&format!("{name}-"))
                    .tempdir_in(d)
                    .unwrap()
            }
            None => tempfile::tempdir().unwrap(),
        };
        let addrs: Vec<String> = common::free_bases(3, 1).into_values().collect();
        let peers = addrs
            .iter()
            .enumerate()
            .map(|(i, a)| format!("{}={a}", i + 1))
            .collect();
        let nodes = (1..=3)
            .map(|id| Node {
                id,
                dir: tmp.path().join(format!("n{id}")),
                child: None,
            })
            .collect();
        Cluster {
            tmp: Some(tmp),
            peers,
            addrs,
            nodes,
            cluster: rand::random::<u64>() | 1,
        }
    }

    /// Every node answers `Status` before `within`, and none has exited.
    fn all_up(&mut self, within: Duration) -> bool {
        let deadline = Instant::now() + within;
        loop {
            for n in &mut self.nodes {
                if let Some(c) = n.child.as_mut() {
                    if c.try_wait().unwrap().is_some() {
                        return false;
                    }
                }
            }
            if (0..self.nodes.len()).all(|i| self.status(i).is_some()) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn spawn(&mut self, i: usize, failpoint: Option<&str>) {
        let n = &mut self.nodes[i];
        fs::create_dir_all(&n.dir).unwrap();
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(n.dir.join("stderr.log"))
            .unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rkv"));
        cmd.arg("server")
            .arg("--id")
            .arg(n.id.to_string())
            .arg("--dir")
            .arg(n.dir.join("data"))
            .arg("--snapshot-threshold")
            .arg("50")
            .arg("--trace-mb")
            .arg("1")
            .arg("--cluster-id")
            .arg(format!("{:x}", self.cluster))
            .stdout(Stdio::null())
            .stderr(log)
            .env_remove("RKV_FAILPOINT");
        if let Some(fp) = failpoint {
            cmd.env("RKV_FAILPOINT", fp);
        }
        for p in &self.peers {
            cmd.arg("--peer").arg(p);
        }
        n.child = Some(cmd.spawn().expect("spawn rkv"));
    }

    fn kill(&mut self, i: usize) {
        if let Some(mut c) = self.nodes[i].child.take() {
            let _ = c.kill(); // SIGKILL
            let _ = c.wait();
        }
    }

    /// Wait for node `i` to exit on its own (the failpoint's abort).
    fn wait_exit(&mut self, i: usize, within: Duration) -> std::process::ExitStatus {
        let deadline = Instant::now() + within;
        let c = self.nodes[i].child.as_mut().unwrap();
        loop {
            if let Some(st) = c.try_wait().unwrap() {
                self.nodes[i].child = None;
                return st;
            }
            assert!(
                Instant::now() < deadline,
                "node {} did not hit the failpoint",
                i + 1
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Node `i`'s process is still running.
    fn assert_running(&mut self, i: usize) {
        let c = self.nodes[i].child.as_mut().unwrap();
        if let Some(st) = c.try_wait().unwrap() {
            panic!(
                "node {} exited ({st}); whatever answers at {} is not it\n--- its stderr:\n{}",
                i + 1,
                self.addrs[i],
                self.stderr(i)
            );
        }
    }

    fn client(&self) -> Client {
        let mut c = Client::new(self.addrs.clone());
        c.timeout = Duration::from_secs(60);
        c.cluster = self.cluster;
        c
    }

    fn client_for(&self, i: usize) -> Client {
        let mut c = Client::new(vec![self.addrs[i].clone()]);
        c.timeout = Duration::from_secs(60);
        c.cluster = self.cluster;
        c
    }

    /// Node `i`'s (applied, commit, is leader), if a node of this cluster
    /// answers at its address.
    fn status(&self, i: usize) -> Option<(u64, u64, bool)> {
        let mut c = Client::new(vec![self.addrs[i].clone()]);
        c.timeout = Duration::from_millis(500);
        c.cluster = self.cluster;
        match c.call(RequestKind::Status) {
            Ok(ResponseBody::Status(s)) => Some((s.applied, s.commit, s.is_leader)),
            _ => None,
        }
    }

    /// Wait until one of `nodes` reports itself leader. Under a loaded
    /// machine the first election can take a while, and a client that
    /// writes before it can give up first.
    fn wait_leader(&self, nodes: &[usize]) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !nodes.iter().any(|&i| self.status(i).is_some_and(|s| s.2)) {
            if Instant::now() >= deadline {
                panic!("no leader among {nodes:?}\n{}", self.dump());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Every node's status, the tail of its trace ring and its stderr, for
    /// a failure message.
    fn dump(&self) -> String {
        let tail = |s: String, n: usize| {
            let lines: Vec<&str> = s.lines().collect();
            lines[lines.len().saturating_sub(n)..].join("\n")
        };
        (0..self.nodes.len())
            .map(|i| {
                format!(
                    "--- node {} status {:?} (applied, commit, leader)\n\
                     trace tail:\n{}\nstderr tail:\n{}\n",
                    i + 1,
                    self.status(i),
                    tail(self.trace(i), 40),
                    tail(self.stderr(i), 20)
                )
            })
            .collect()
    }

    fn stderr(&self, i: usize) -> String {
        fs::read_to_string(self.nodes[i].dir.join("stderr.log")).unwrap_or_default()
    }

    /// Shard 0's trace ring, wherever this layout keeps it.
    fn trace(&self, i: usize) -> String {
        let d = self.nodes[i].dir.join("data");
        read_traces(&d) + &read_traces(&d.join("shard-0"))
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for i in 0..self.nodes.len() {
            self.kill(i);
        }
        if std::thread::panicking() && std::env::var_os("RKV_TEST_KEEP").is_some() {
            if let Some(t) = self.tmp.take() {
                eprintln!("kept the cluster's directory: {}", t.path().display());
                std::mem::forget(t);
            }
        }
    }
}

fn read_traces(dir: &Path) -> String {
    let mut segs: Vec<(u64, PathBuf)> = fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| {
                let e = e.ok()?;
                let n = e
                    .file_name()
                    .to_str()?
                    .strip_prefix("trace.")?
                    .parse()
                    .ok()?;
                Some((n, e.path()))
            })
            .collect()
        })
        .unwrap_or_default();
    segs.sort();
    segs.into_iter()
        .map(|(_, p)| fs::read_to_string(p).unwrap_or_default())
        .collect()
}

fn key(i: u64) -> Vec<u8> {
    format!("k{i:04}").into_bytes()
}

fn val(i: u64, gen: u64) -> Vec<u8> {
    format!("v{i}-g{gen}").into_bytes()
}

const KEYS: u64 = 300;

/// Kill node 3, write past the snapshot threshold, restart node 3 with
/// `failpoint` so its snapshot install aborts there, restart it again
/// without, and compare what it serves with what was written.
fn crash_during_install(failpoint: &str) -> Cluster {
    crash_at(&[failpoint])
}

/// Like `crash_during_install`, aborting at each of `failpoints` on
/// successive starts: the first during the install, later ones during the
/// startup repair that finishes it.
fn crash_at(failpoints: &[&str]) -> Cluster {
    let failpoint = failpoints.join(" then ");
    let mut c = Cluster::start();
    c.wait_leader(&[0, 1, 2]);
    let mut cl = c.client();
    for i in 0..20 {
        cl.put(&key(i), &val(i, 0)).unwrap();
    }
    c.kill(2);
    c.wait_leader(&[0, 1]);
    // Newer generation for every key: an engine left behind serves gen 0
    // or nothing.
    for i in 0..KEYS {
        cl.put(&key(i), &val(i, 1)).unwrap();
    }
    for fp in failpoints {
        c.spawn(2, Some(fp));
        let st = c.wait_exit(2, Duration::from_secs(30));
        assert!(!st.success(), "node 3 exited cleanly: {st:?}");
        // The process aborts either way: at the failpoint itself, or
        // through `rkv server`'s panic hook for `panic:<step>`.
        assert_eq!(st.signal(), Some(6), "node 3 did not abort: {st:?}");
        let said = match fp.strip_prefix("panic:") {
            Some(step) => format!("failpoint {step}: panic"),
            None => format!("failpoint {fp}: abort"),
        };
        assert!(
            c.stderr(2).contains(&said),
            "node 3 died elsewhere:\n{}",
            c.stderr(2)
        );
    }

    c.spawn(2, None);
    // Caught up: node 3 has applied what the leader had committed.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        // Node 3's address answering is not node 3 answering: while it was
        // down, another test's cluster may have been given its port.
        c.assert_running(2);
        let leader_commit = (0..2)
            .filter_map(|i| c.status(i))
            .find(|s| s.2)
            .map(|s| s.1);
        if let (Some(target), Some(me)) = (leader_commit, c.status(2)) {
            if me.0 >= target {
                break;
            }
        }
        assert!(Instant::now() < deadline, "node 3 did not catch up");
        std::thread::sleep(Duration::from_millis(50));
    }
    c.assert_running(2);
    let mut n3 = c.client_for(2);
    for i in 0..KEYS {
        let got = n3.get(&key(i)).unwrap();
        if got.as_deref() != Some(val(i, 1).as_slice()) {
            panic!(
                "after a crash at {failpoint}, node 3 serves {:?} for {:?}\n{}\n--- node 3 stderr:\n{}",
                got.as_deref().map(String::from_utf8_lossy),
                String::from_utf8_lossy(&key(i)),
                c.dump(),
                c.stderr(2)
            );
        }
    }
    assert_eq!(n3.scan(b"", None, 10_000).unwrap().len() as u64, KEYS);
    c
}

/// Steps before the engine's marker: the restart must rebuild the engine
/// from the snapshot the log kept.
fn rebuilt(failpoint: &str) {
    let c = crash_during_install(failpoint);
    assert!(
        c.stderr(2).contains("rebuilding it from the snapshot"),
        "no repair logged after a crash at {failpoint}:\n{}",
        c.stderr(2)
    );
    assert!(c.trace(2).contains(" repair engine marker="));
}

#[test]
fn crash_after_the_log_records_the_snapshot() {
    rebuilt("install-after-log");
}

#[test]
fn crash_after_the_old_engine_is_closed() {
    rebuilt("install-after-close");
}

#[test]
fn crash_after_the_old_engine_is_wiped() {
    rebuilt("install-after-wipe");
}

#[test]
fn crash_halfway_through_the_snapshot_data() {
    rebuilt("install-mid-data");
}

#[test]
fn crash_before_the_engine_marker() {
    rebuilt("install-before-marker");
}

/// After the marker the install is complete: nothing to repair.
#[test]
fn crash_after_the_engine_marker() {
    let c = crash_during_install("install-after-marker");
    assert!(!c.stderr(2).contains("rebuilding it from the snapshot"));
}

/// The repair itself is cut short: killed after wiping the old engine
/// during the install, then halfway through the data while the next start
/// rebuilds it. The start after that must finish the job.
#[test]
fn crash_during_the_repair() {
    let c = crash_at(&["install-after-wipe", "install-mid-data"]);
    assert_eq!(
        c.stderr(2)
            .matches("rebuilding it from the snapshot")
            .count(),
        2,
        "expected a repair on each of the last two starts:\n{}",
        c.stderr(2)
    );
}

/// What CI run 47555405024 may have seen, replayed on purpose: cluster A
/// holds the first generation, and cluster B's view of its node 3 points
/// at A's node 3. Unchecked, that read returns A's `v0-g0` as if B's node
/// served a stale value; with B's cluster id it is refused.
#[test]
fn a_client_pointed_at_another_clusters_node_is_refused() {
    let a = Cluster::start();
    a.wait_leader(&[0, 1, 2]);
    let mut al = a.client();
    for i in 0..20 {
        al.put(&key(i), &val(i, 0)).unwrap();
    }
    let mut b = Cluster::start();
    b.wait_leader(&[0, 1, 2]);
    let mut bl = b.client();
    for i in 0..KEYS {
        bl.put(&key(i), &val(i, 1)).unwrap();
    }
    // B's node 3 "moved" to the address A's node 3 listens on.
    b.addrs[2] = a.addrs[2].clone();

    let mut unchecked = Client::new(vec![b.addrs[2].clone()]);
    unchecked.timeout = Duration::from_secs(10);
    assert_eq!(
        unchecked.get(&key(0)).unwrap(),
        Some(val(0, 0)),
        "without the check, B's node 3 seems to serve the first generation"
    );

    let mut n3 = b.client_for(2);
    n3.timeout = Duration::from_secs(1);
    match n3.get(&key(0)) {
        Err(ClientError::WrongCluster(why)) => {
            assert!(
                why.contains(&format!("is in cluster {:x}", a.cluster)),
                "{why}"
            )
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert_eq!(b.status(2), None, "Status from A's node counted as B's");
    match n3.call(RequestKind::Status) {
        Err(ClientError::WrongCluster(_)) => {}
        other => panic!("expected a refusal, got {other:?}"),
    }
    // A client given all of B's addresses goes around the foreign one.
    assert_eq!(b.client().get(&key(0)).unwrap(), Some(val(0, 1)));
}

/// A panic on a shard thread (here, mid-install) stops the whole `rkv`
/// process instead of leaving its listener and peers running with a dead
/// shard behind them; the restart then repairs as after an abort.
#[test]
fn a_panic_mid_install_stops_the_process() {
    rebuilt("panic:install-after-log");
}

/// The `rkv` admin commands check the cluster id as well: given another
/// cluster's id, `status` reports every node as the wrong cluster, and
/// `split` and `split-large` fail and leave the map file as it was. With the right id the
/// same split goes through, which it could not if the refused one had
/// reached the cluster (the key would already start a shard).
#[test]
fn the_rkv_admin_commands_check_the_cluster_id() {
    let c = Cluster::start();
    c.wait_leader(&[0, 1, 2]);
    let dir = tempfile::tempdir().unwrap();
    let map = dir.path().join("map.json");
    let map_arg = map.display().to_string();
    let rkv = |cluster: u64, args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_rkv"))
            .arg("--cluster-id")
            .arg(format!("{cluster:x}"))
            .args(args)
            .output()
            .unwrap()
    };
    let mut init = vec!["init-map", "--out", &map_arg];
    for p in &c.peers {
        init.extend(["--node", p.as_str()]);
    }
    assert!(rkv(c.cluster, &init).status.success());
    let before = fs::read(&map).unwrap();
    // Still odd and non-zero, and not this cluster's.
    let wrong = c.cluster ^ 0xf0;

    let out = rkv(wrong, &["status", "--map", &map_arg]);
    let text = String::from_utf8_lossy(&out.stdout);
    assert_eq!(
        text.matches("unreachable (wrong cluster").count(),
        3,
        "status with another cluster's id:\n{text}"
    );
    assert!(!text.contains(" term "), "{text}");

    let out = rkv(wrong, &["split", "--map", &map_arg, "m"]);
    assert!(
        !out.status.success(),
        "split with another cluster's id succeeded:\n{}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("WrongCluster"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        fs::read(&map).unwrap(),
        before,
        "a refused split changed the map"
    );

    // split-large finds no leader of another cluster, so it splits nothing.
    let big = (u64::MAX / 2).to_string();
    let out = rkv(
        wrong,
        &["split-large", "--map", &map_arg, "--max-bytes", &big],
    );
    assert!(
        !out.status.success(),
        "split-large with another cluster's id succeeded:\n{}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert_eq!(
        fs::read(&map).unwrap(),
        before,
        "a refused split-large changed the map"
    );
    let out = rkv(
        c.cluster,
        &["split-large", "--map", &map_arg, "--max-bytes", &big],
    );
    assert!(
        out.status.success() && String::from_utf8_lossy(&out.stdout).contains("0 splits"),
        "split-large with the right id:\n{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    let out = rkv(c.cluster, &["status", "--map", &map_arg]);
    let text = String::from_utf8_lossy(&out.stdout);
    assert_eq!(text.matches(" term ").count(), 3, "{text}");
    let out = rkv(c.cluster, &["split", "--map", &map_arg, "m"]);
    assert!(
        out.status.success(),
        "split with the right id failed:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_ne!(fs::read(&map).unwrap(), before);
}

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

use lsm::replicated::{Client, RequestKind, ResponseBody};
use std::fs;
use std::net::TcpListener;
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
}

impl Cluster {
    /// Three nodes on fresh ports, all answering. Ports are reserved by
    /// binding and releasing them, so another socket can take one before
    /// its node binds it (the node then exits with AddrInUse); start over
    /// on new ports when that happens.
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
        // Reserve three ports, then release them for the servers.
        let ls: Vec<TcpListener> = (0..3)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs: Vec<String> = ls
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        drop(ls);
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
        c
    }

    fn client_for(&self, i: usize) -> Client {
        let mut c = Client::new(vec![self.addrs[i].clone()]);
        c.timeout = Duration::from_secs(60);
        c
    }

    fn status(&self, i: usize) -> Option<(u64, u64, bool)> {
        let mut c = Client::new(vec![self.addrs[i].clone()]);
        c.timeout = Duration::from_millis(500);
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
        assert!(
            c.stderr(2).contains(&format!("failpoint {fp}: abort")),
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

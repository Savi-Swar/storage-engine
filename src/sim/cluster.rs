//! One simulated run: a cluster of real nodes (one shard group), register
//! clients through the real client, a nemesis, and the checks.

use super::world::{Rng, Stats, World, WorldConfig};
use crate::db::Options;
use crate::linearizability::{check_kv, CheckError, Event, Op};
use crate::replicated::{Client, Node, NodeConfig};
use crate::rt;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What a run does. Fixed before a table of seeds is run
/// (docs/simulation.md, "Acceptance").
#[derive(Clone, Debug, serde::Serialize)]
pub struct ClusterConfig {
    pub nodes: u64,
    pub keys: u64,
    pub clients: u64,
    /// Simulated seconds of load with the nemesis on.
    pub load_secs: u64,
    /// Simulated seconds of load after everything is healed and restarted.
    pub heal_secs: u64,
    pub nemesis: bool,
    pub snapshot_threshold: u64,
    pub memtable_size: usize,
    pub failpoint_crash_per_million: u64,
    /// Each engine flush fails with this probability (`rt::io_fault`).
    pub io_fault_per_million: u64,
    /// Each engine WAL write fails once with this probability.
    pub wal_fault_per_million: u64,
    /// Each Raft log append, hard-state write and sync fails once with this
    /// probability; the replica stops itself (`Server::process_ready`).
    pub raft_log_fault_per_million: u64,
    pub drop_per_million: u64,
    pub dup_per_million: u64,
}

impl Default for ClusterConfig {
    fn default() -> ClusterConfig {
        ClusterConfig {
            nodes: 3,
            keys: 4,
            clients: 3,
            load_secs: 10,
            heal_secs: 5,
            nemesis: true,
            snapshot_threshold: 64,
            memtable_size: 16 << 10,
            failpoint_crash_per_million: 50_000,
            io_fault_per_million: 20_000,
            wal_fault_per_million: 2_000,
            raft_log_fault_per_million: 500,
            drop_per_million: 5_000,
            dup_per_million: 5_000,
        }
    }
}

#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct Nemesis {
    pub crashes: u64,
    pub restarts: u64,
    /// Nodes up through the final heal that then stopped on damage from
    /// before it, and were restarted.
    pub heal_restarts: u64,
    pub pauses: u64,
    pub partitions: u64,
    pub heals: u64,
    pub skews: u64,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct Outcome {
    pub seed: u64,
    /// No failure and the history checked.
    pub ok: bool,
    pub failure: Option<String>,
    /// `linearizable`, `not linearizable: ...` or `unknown: ...`.
    pub check: String,
    /// A digest of everything the run did, for replay checks.
    pub digest: String,
    pub sim_secs: f64,
    pub ops: u64,
    pub ok_ops: u64,
    /// Operations acknowledged after the heal.
    pub ok_ops_after_heal: u64,
    pub nemesis: Nemesis,
    pub world: Stats,
}

fn addr(node: u64) -> String {
    // Never bound: the simulation routes by name.
    format!("10.0.0.{node}:7000")
}

fn node_config(dir: &Path, id: u64, cfg: &ClusterConfig) -> NodeConfig {
    let nodes: BTreeMap<u64, String> = (1..=cfg.nodes).map(|n| (n, addr(n))).collect();
    let mut nc = NodeConfig::new(id, dir.join(format!("n{id}")), nodes);
    nc.sync = false; // a crash here loses no written byte (docs/simulation.md)
    nc.snapshot_threshold = cfg.snapshot_threshold;
    nc.db_options = Options {
        memtable_size: cfg.memtable_size,
        ..Options::default()
    };
    nc
}

/// Whether the heal loop may restart node `n`, found down after the final
/// heal with `why` as the reason it stopped itself (`None`: it did not).
/// Only a node that was running while faults were still injected, and only
/// once: its stop must name an injected fault, the damage it carried over
/// from before the heal. A node started after the heal has seen no injected
/// fault, so any stop of it is a bug, as is any other reason.
fn heal_restart(n: u64, started_after_heal: bool, why: Option<&str>) -> Result<(), String> {
    match why {
        _ if started_after_heal => Err(format!(
            "node {n} stopped after the heal, with no fault injected since it started: {}",
            why.unwrap_or("it did not stop itself")
        )),
        Some(w) if w.contains("injected") => Ok(()),
        Some(w) => Err(format!(
            "node {n} stopped after the heal, not on an injected fault: {w}"
        )),
        None => Err(format!(
            "node {n} went down after the heal without stopping itself"
        )),
    }
}

/// Boot `id` in a thread of its own (so a crash during start is a crash of
/// that node, not of the driver). The thread keeps the node, and parks.
fn boot(world: &Arc<World>, dir: &Path, id: u64, cfg: &ClusterConfig) -> mpsc::Receiver<String> {
    let k = world.boot(id);
    let nc = node_config(dir, id, cfg);
    let (tx, rx) = mpsc::channel::<String>();
    rt::with_hooks(world.hooks(Some(k)), || {
        rt::spawn(format!("boot-n{id}"), move || match Node::start(nc) {
            Ok(node) => {
                let _ = tx.send(String::new());
                // Keep the node running: park for good.
                let (_never_tx, never) = mpsc::channel::<()>();
                let _ = rt::recv(&never);
                drop(_never_tx);
                drop(node);
            }
            // An injected I/O error stops the start the way it stops a real
            // process: the node stays down until the nemesis restarts it.
            // Any other start error fails the run.
            Err(e) if e.to_string().contains("injected") => {
                drop(tx);
                rt::fail_stop(&format!("node {id} failed to start: {e}"));
            }
            Err(e) => {
                let _ = tx.send(format!("node {id} failed to start: {e}"));
            }
        })
        .expect("spawn boot thread");
    });
    rx
}

/// A history entry: key, event, and the client's id.
type History = Arc<Mutex<Vec<(u64, Event)>>>;

/// Client operation counts, kept live so a failed run still reports them.
#[derive(Default)]
struct ClientStats {
    ops: AtomicU64,
    ok: AtomicU64,
    ok_after_heal: AtomicU64,
}

/// What the driver and its clients share.
#[derive(Clone)]
struct Shared {
    world: Arc<World>,
    cfg: ClusterConfig,
    stop: Arc<AtomicBool>,
    healed: Arc<AtomicBool>,
    history: History,
    out: Arc<ClientStats>,
}

fn client_loop(sh: Shared, me: u64, mut rng: Rng) {
    let Shared {
        world,
        cfg,
        stop,
        healed,
        history,
        out,
    } = sh;
    let addrs: Vec<String> = (1..=cfg.nodes).map(addr).collect();
    let mut c = Client::new(addrs);
    c.timeout = Duration::from_secs(3);
    c.rpc_timeout = Duration::from_millis(500);
    let mut counter = 0u64;
    let st = &*out;
    while !stop.load(Ordering::SeqCst) {
        let key = rng.below(cfg.keys);
        let kb = format!("k{key}").into_bytes();
        let write = rng.below(2) == 0;
        let after_heal = healed.load(Ordering::SeqCst);
        let invoke = world.now_ns();
        st.ops.fetch_add(1, Ordering::SeqCst);
        let ev = if write {
            counter += 1;
            let v = (me << 32) | counter;
            let r = c.put(&kb, &v.to_be_bytes());
            let respond = r.is_ok().then(|| world.now_ns());
            world.note(0xc11e ^ (me << 40) ^ v ^ respond.unwrap_or(0));
            Some(Event {
                op: Op::Write(v),
                invoke,
                respond,
                result: None,
            })
        } else {
            match c.get(&kb) {
                Ok(v) => {
                    let val = v
                        .map(|b| {
                            let mut a = [0u8; 8];
                            a.copy_from_slice(&b[..8]);
                            u64::from_be_bytes(a)
                        })
                        .unwrap_or(0);
                    let respond = world.now_ns();
                    world.note(0xc12e ^ (me << 40) ^ val ^ respond);
                    Some(Event {
                        op: Op::Read,
                        invoke,
                        respond: Some(respond),
                        result: Some(val),
                    })
                }
                // A read that never answered took no effect.
                Err(_) => None,
            }
        };
        if let Some(ev) = ev {
            if ev.respond.is_some() {
                st.ok.fetch_add(1, Ordering::SeqCst);
                if after_heal {
                    st.ok_after_heal.fetch_add(1, Ordering::SeqCst);
                }
            }
            history.lock().unwrap().push((key, ev));
        }
        rt::sleep(Duration::from_micros(rng.between(0, 20_000)));
    }
}

/// Run one seed. `dir` is an empty scratch directory.
pub fn run(seed: u64, cfg: &ClusterConfig, dir: &Path) -> Outcome {
    let mut wc = WorldConfig::new(seed);
    wc.failpoint_crash_per_million = cfg.failpoint_crash_per_million;
    wc.io_fault_per_million = cfg.io_fault_per_million;
    wc.wal_fault_per_million = cfg.wal_fault_per_million;
    wc.raft_log_fault_per_million = cfg.raft_log_fault_per_million;
    wc.net.drop_per_million = cfg.drop_per_million;
    wc.net.dup_per_million = cfg.dup_per_million;
    let apply_errors_before = crate::replicated::apply_errors();
    let world = World::new(wc);
    let w = world.clone();
    let cfg = cfg.clone();
    let dir: PathBuf = dir.to_path_buf();
    let (nemesis, history, clients) = world.run(move || drive(&w, &cfg, &dir));
    let failure = world.failure();
    let check = match &failure {
        Some(_) => "not checked".to_string(),
        None => match check_kv(&history) {
            Ok(()) => "linearizable".to_string(),
            Err(CheckError::NotLinearizable(s)) => format!("not linearizable: {s}"),
            Err(e) => format!("unknown: {e:?}"),
        },
    };
    let ops = clients.ops.load(Ordering::SeqCst);
    let ok_ops = clients.ok.load(Ordering::SeqCst);
    let ok_ops_after_heal = clients.ok_after_heal.load(Ordering::SeqCst);
    let mut failure = failure;
    if failure.is_none() && ok_ops_after_heal == 0 {
        failure = Some("no operation succeeded after the heal".into());
    }
    // A process-wide count: seeds run in one process, so another seed's
    // error can show here too. Either way one happened and a seed fails.
    let apply_errors = crate::replicated::apply_errors() - apply_errors_before;
    if failure.is_none() && apply_errors > 0 {
        failure = Some(format!(
            "{apply_errors} apply errors: a request that passed admission was refused at apply"
        ));
    }
    let ok = failure.is_none() && check == "linearizable";
    Outcome {
        seed,
        ok,
        failure,
        check,
        digest: format!("{:016x}", world.digest()),
        sim_secs: world.now_ns() as f64 / 1e9,
        ops,
        ok_ops,
        ok_ops_after_heal,
        nemesis,
        world: world.stats(),
    }
}

type Driven = (Nemesis, Vec<(u64, Event)>, Arc<ClientStats>);

fn drive(world: &Arc<World>, cfg: &ClusterConfig, dir: &Path) -> Driven {
    let ids: Vec<u64> = (1..=cfg.nodes).collect();
    for &n in &ids {
        world.set_addr_node(&addr(n), n);
    }
    let mut nem = Nemesis::default();
    let history: History = Arc::new(Mutex::new(Vec::new()));
    let stats = Arc::new(ClientStats::default());
    let done = |nem: Nemesis, history: &History, stats: &Arc<ClientStats>| -> Driven {
        let h = std::mem::take(&mut *history.lock().unwrap());
        (nem, h, stats.clone())
    };
    let mut booting: BTreeMap<u64, mpsc::Receiver<String>> = BTreeMap::new();
    for &n in &ids {
        booting.insert(n, boot(world, dir, n, cfg));
    }
    let mut rng = world.fault_rng();
    let stop = Arc::new(AtomicBool::new(false));
    let healed = Arc::new(AtomicBool::new(false));
    let mut clients = Vec::new();
    for c in 0..cfg.clients {
        let sh = Shared {
            world: world.clone(),
            cfg: cfg.clone(),
            stop: stop.clone(),
            healed: healed.clone(),
            history: history.clone(),
            out: stats.clone(),
        };
        let r = rng.fork();
        clients.push(
            rt::spawn(format!("client-{c}"), move || client_loop(sh, c + 1, r))
                .expect("spawn client"),
        );
    }
    // Collect boot results as they come; a boot that crashed never answers.
    let check_boots = |booting: &mut BTreeMap<u64, mpsc::Receiver<String>>| {
        booting.retain(|_, rx| match rx.try_recv() {
            Ok(msg) => {
                if !msg.is_empty() {
                    world.fail(msg);
                }
                false
            }
            Err(mpsc::TryRecvError::Empty) => true,
            Err(mpsc::TryRecvError::Disconnected) => false,
        });
    };
    let load_end = Duration::from_secs(cfg.load_secs).as_nanos() as u64;
    while world.now_ns() < load_end {
        rt::sleep(Duration::from_millis(rng.between(100, 1_500)));
        if world.failure().is_some() {
            return done(nem, &history, &stats);
        }
        check_boots(&mut booting);
        if !cfg.nemesis {
            continue;
        }
        let alive: Vec<u64> = ids.iter().copied().filter(|&n| world.is_alive(n)).collect();
        let dead: Vec<u64> = ids
            .iter()
            .copied()
            .filter(|&n| !world.is_alive(n))
            .collect();
        match rng.below(6) {
            // Crash, keeping a majority up so the run can make progress.
            0 if alive.len() as u64 > cfg.nodes / 2 + 1 => {
                let n = alive[rng.below(alive.len() as u64) as usize];
                world.crash(n);
                booting.remove(&n);
                nem.crashes += 1;
            }
            1 if !dead.is_empty() => {
                let n = dead[rng.below(dead.len() as u64) as usize];
                booting.insert(n, boot(world, dir, n, cfg));
                nem.restarts += 1;
            }
            2 if !alive.is_empty() => {
                let n = alive[rng.below(alive.len() as u64) as usize];
                world.pause(n, Duration::from_millis(rng.between(50, 2_000)));
                nem.pauses += 1;
            }
            3 => {
                let side: BTreeSet<u64> =
                    ids.iter().copied().filter(|_| rng.below(2) == 0).collect();
                world.partition(&side, &ids);
                nem.partitions += 1;
            }
            4 => {
                world.heal();
                nem.heals += 1;
            }
            5 => {
                let n = ids[rng.below(ids.len() as u64) as usize];
                let skew = rng.between(0, 1_000_000_000) as i64 - 500_000_000;
                world.skew(n, skew);
                nem.skews += 1;
            }
            _ => {}
        }
    }
    // Heal everything and bring every node back.
    world.heal();
    world.stop_io_faults();
    world.unpause_all();
    // Nodes started with injection over: none of them may stop again.
    let mut started_after_heal = BTreeSet::new();
    for &n in &ids {
        if !world.is_alive(n) {
            booting.insert(n, boot(world, dir, n, cfg));
            started_after_heal.insert(n);
            nem.restarts += 1;
        }
    }
    healed.store(true, Ordering::SeqCst);
    let heal_end = world.now_ns() + Duration::from_secs(cfg.heal_secs).as_nanos() as u64;
    while world.now_ns() < heal_end {
        rt::sleep(Duration::from_millis(100));
        if world.failure().is_some() {
            return done(nem, &history, &stats);
        }
        check_boots(&mut booting);
        // A node that was up through the heal can still stop itself on
        // damage from before it: an engine keeps an injected flush failure
        // as its background error, and the replica stops at its next write
        // (PR 56). Restart it once, as a supervisor would (`heal_restart`).
        for &n in &ids {
            if world.is_alive(n) || booting.contains_key(&n) {
                continue;
            }
            let why = world.stop_reason(n);
            if let Err(msg) = heal_restart(n, started_after_heal.contains(&n), why.as_deref()) {
                world.fail(msg);
                return done(nem, &history, &stats);
            }
            started_after_heal.insert(n);
            booting.insert(n, boot(world, dir, n, cfg));
            nem.heal_restarts += 1;
        }
    }
    stop.store(true, Ordering::SeqCst);
    for c in clients {
        let _ = rt::join(c);
        if world.failure().is_some() {
            return done(nem, &history, &stats);
        }
    }
    done(nem, &history, &stats)
}

#[cfg(test)]
mod tests {
    use super::heal_restart;

    #[test]
    fn heal_restarts_only_an_injected_stop_of_a_node_up_through_the_heal() {
        let inj = "rkv-2 shard 0: cannot record the applied marker at 9: io error: injected WAL write failure";
        assert!(heal_restart(2, false, Some(inj)).is_ok());
        // Started after the heal: no injected fault could have stopped it.
        let e = heal_restart(2, true, Some(inj)).unwrap_err();
        assert!(e.contains("no fault injected since it started"), "{e}");
        assert!(heal_restart(2, true, None).is_err());
        // Up through the heal, but the stop is not an injected fault's.
        let e = heal_restart(
            2,
            false,
            Some("rkv-2 shard 0: apply put at 9: corruption: bad block"),
        )
        .unwrap_err();
        assert!(e.contains("not on an injected fault"), "{e}");
        // Down without stopping itself (crashes end at the heal).
        assert!(heal_restart(2, false, None).is_err());
    }
}

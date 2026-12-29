//! One engine, several writers that put and call `flush()` on a tiny
//! memtable, so that rotations, the flush thread and `flush()` waiters
//! interleave under the scheduler. It reproduces a lost wakeup on the
//! engine's condition variables that CI found first, as a macOS hang on
//! Dec 6 (`docs/flakes.md`): with the `lost-wakeup` negative control some
//! seeds must end in a deadlock, and without it every seed must finish.
//! The writers' puts meet in group commit, so the same holds for the
//! `group-commit-lost-wakeup` control (a leader waking a follower before
//! it stores the follower's result). Every put's value is
//! distinct, and after the writers finish each key must read back as the
//! last value its writer was told was written.

use super::world::{Stats, World, WorldConfig};
use crate::rt;
use crate::{Db, Options};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc};

#[derive(Clone, Debug)]
pub struct EngineConfig {
    /// The outcome's `scenario`.
    pub name: &'static str,
    pub writers: u64,
    /// Puts per writer.
    pub puts: u64,
    /// Chance, per million, that a put is followed by `flush()`.
    pub flush_per_million: u64,
    pub memtable_size: usize,
    /// After every put, the writers wait for each other at a barrier, so
    /// they enter group commit together, and a writer left parked by a lost
    /// wakeup stops them all: a deadlock, not a stall that a later group's
    /// broadcast happens to end.
    pub lockstep: bool,
    /// Chance, per million, that a failpoint crashes the node (`crash`
    /// scenarios). Nonzero runs the crash scenario: distinct keys per
    /// writer, a crash, a reboot, and a check of what recovered.
    pub crash_per_million: u64,
    /// `SyncPolicy::Always` (WAL written under the writer lock) rather than
    /// `Never` (WAL slots written outside it).
    pub sync: bool,
}

impl EngineConfig {
    /// The `group-commit` scenario: writers in lockstep, no `flush()` calls.
    pub fn group_commit() -> Self {
        EngineConfig {
            name: "group-commit",
            writers: 4,
            puts: 40,
            flush_per_million: 0,
            memtable_size: 1 << 10,
            lockstep: true,
            crash_per_million: 0,
            sync: false,
        }
    }

    /// The `crash` and `crash-sync` scenarios. Writers put distinct keys
    /// in order (each writer's n-th key after its (n-1)-th is
    /// acknowledged) while the node may crash at the WAL failpoints, as at
    /// a slot reserved and not yet written. After a reboot each writer's
    /// recovered keys must be a prefix of its puts, holding every put it
    /// was told succeeded and at most the one it had in flight: a write
    /// acknowledged behind a hole in the log, which recovery stops at,
    /// would be missing.
    pub fn crash(sync: bool) -> Self {
        EngineConfig {
            name: if sync { "crash-sync" } else { "crash" },
            writers: 4,
            puts: 50,
            flush_per_million: 30_000,
            memtable_size: 1 << 10,
            lockstep: false,
            crash_per_million: 15_000,
            sync,
        }
    }
}

impl Default for EngineConfig {
    fn default() -> Self {
        EngineConfig {
            name: "engine",
            writers: 3,
            puts: 60,
            flush_per_million: 250_000,
            memtable_size: 1 << 10,
            lockstep: false,
            crash_per_million: 0,
            sync: false,
        }
    }
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct EngineOutcome {
    pub seed: u64,
    pub scenario: &'static str,
    pub ok: bool,
    pub failure: Option<String>,
    pub digest: String,
    pub sim_secs: f64,
    pub puts: u64,
    pub flushes: u64,
    pub world: Stats,
}

#[derive(Default)]
struct Counts {
    puts: AtomicU64,
    flushes: AtomicU64,
}

/// Run one seed. `dir` is an empty scratch directory.
pub fn run(seed: u64, cfg: &EngineConfig, dir: &Path) -> EngineOutcome {
    let mut wc = WorldConfig::new(seed);
    wc.failpoint_crash_per_million = cfg.crash_per_million;
    let world = World::new(wc);
    let w = world.clone();
    let name = cfg.name;
    let cfg = cfg.clone();
    let dir: PathBuf = dir.to_path_buf();
    let counts = Arc::new(Counts::default());
    let c = counts.clone();
    let finished = if cfg.crash_per_million > 0 {
        world.run(move || drive_crash(&w, &cfg, &dir, c))
    } else {
        world.run(move || drive(&w, &cfg, &dir, c))
    };
    let mut failure = world.failure();
    if failure.is_none() {
        if let Err(e) = finished {
            failure = Some(e);
        }
    }
    EngineOutcome {
        seed,
        scenario: name,
        ok: failure.is_none(),
        failure,
        digest: format!("{:016x}", world.digest()),
        sim_secs: world.now_ns() as f64 / 1e9,
        puts: counts.puts.load(Ordering::SeqCst),
        flushes: counts.flushes.load(Ordering::SeqCst),
        world: world.stats(),
    }
}

/// 64 bytes naming the writer and the put.
fn value(writer: usize, n: u64) -> Vec<u8> {
    let mut v = format!("w{writer:03}-n{n:010}").into_bytes();
    v.resize(64, b'v');
    v
}

fn drive(
    world: &Arc<World>,
    cfg: &EngineConfig,
    dir: &Path,
    counts: Arc<Counts>,
) -> Result<(), String> {
    let k = world.boot(1);
    let mut rng = world.fault_rng();
    let (tx, rx) = mpsc::channel::<Result<(), String>>();
    let opts = Options {
        memtable_size: cfg.memtable_size,
        ..Options::default()
    };
    let path = dir.join("db");
    let cfg = cfg.clone();
    let w = world.clone();
    let rngs: Vec<_> = (0..cfg.writers).map(|_| rng.fork()).collect();
    // (arrived, generation) for the lockstep barrier.
    let barrier = Arc::new((parking_lot::Mutex::new((0u64, 0u64)), rt::Cv::new()));
    rt::with_hooks(world.hooks(Some(k)), move || {
        rt::spawn("engine".into(), move || {
            let r = (|| {
                let db = Arc::new(Db::open(&path, opts).map_err(|e| e.to_string())?);
                let mut writers = Vec::new();
                for (i, mut rng) in rngs.into_iter().enumerate() {
                    let (db, cfg, counts, w) = (db.clone(), cfg.clone(), counts.clone(), w.clone());
                    let barrier = barrier.clone();
                    let h = rt::spawn(format!("writer-{i}"), move || {
                        for n in 0..cfg.puts {
                            let key = format!("w{i}-k{}", n % 16);
                            db.put(key.as_bytes(), &value(i, n)).expect("put");
                            counts.puts.fetch_add(1, Ordering::SeqCst);
                            if cfg.lockstep {
                                let (m, cv) = &*barrier;
                                let mut g = rt::lock(m);
                                let gen = g.1;
                                g.0 += 1;
                                if g.0 == cfg.writers {
                                    *g = (0, gen + 1);
                                    cv.notify_all();
                                } else {
                                    while g.1 == gen {
                                        cv.wait(&mut g);
                                    }
                                }
                            }
                            if rng.chance(cfg.flush_per_million) {
                                db.flush().expect("flush");
                                counts.flushes.fetch_add(1, Ordering::SeqCst);
                                w.note(0xf1 ^ ((i as u64) << 32) ^ n);
                            }
                        }
                    })
                    .map_err(|e| e.to_string())?;
                    writers.push(h);
                }
                for h in writers {
                    rt::join(h).map_err(|_| "a writer panicked or the run stopped".to_string())?;
                }
                db.flush().map_err(|e| e.to_string())?;
                // Every acknowledged put is there: each key holds the last
                // value its writer wrote to it.
                for i in 0..cfg.writers as usize {
                    for k in 0..16u64.min(cfg.puts) {
                        let last = (0..cfg.puts).rev().find(|n| n % 16 == k).unwrap();
                        let key = format!("w{i}-k{k}");
                        let got = db.get(key.as_bytes()).map_err(|e| e.to_string())?;
                        if got.as_deref() != Some(&value(i, last)[..]) {
                            return Err(format!(
                                "lost write: {key} reads {:?}, want put {last}",
                                got.map(|v| String::from_utf8_lossy(&v[..16]).into_owned())
                            ));
                        }
                    }
                }
                Ok(())
            })();
            let _ = tx.send(r);
        })
        .expect("spawn engine thread");
    });
    match rt::recv(&rx) {
        Ok(r) => r,
        Err(_) => Err("the engine thread stopped".into()),
    }
}

fn crash_key(writer: usize, n: u64) -> String {
    format!("w{writer}-{n:06}")
}

/// The crash scenarios (`EngineConfig::crash`).
fn drive_crash(
    world: &Arc<World>,
    cfg: &EngineConfig,
    dir: &Path,
    counts: Arc<Counts>,
) -> Result<(), String> {
    let path = dir.join("db");
    let opts = Options {
        memtable_size: cfg.memtable_size,
        sync: if cfg.sync {
            crate::SyncPolicy::Always
        } else {
            crate::SyncPolicy::Never
        },
        ..Options::default()
    };
    let acked: Arc<Vec<AtomicU64>> =
        Arc::new((0..cfg.writers).map(|_| AtomicU64::new(0)).collect());
    let mut rng = world.fault_rng();
    let rngs: Vec<_> = (0..cfg.writers).map(|_| rng.fork()).collect();

    // The first incarnation writes until it finishes or crashes.
    let k = world.boot(1);
    let (tx, rx) = mpsc::channel::<Result<(), String>>();
    {
        let (path, opts, cfg, acked, counts, w) = (
            path.clone(),
            opts.clone(),
            cfg.clone(),
            acked.clone(),
            counts.clone(),
            world.clone(),
        );
        rt::with_hooks(world.hooks(Some(k)), move || {
            rt::spawn("engine".into(), move || {
                let r = (|| {
                    let db = Arc::new(Db::open(&path, opts).map_err(|e| e.to_string())?);
                    let mut writers = Vec::new();
                    for (i, mut rng) in rngs.into_iter().enumerate() {
                        let (db, cfg, acked, counts, w) = (
                            db.clone(),
                            cfg.clone(),
                            acked.clone(),
                            counts.clone(),
                            w.clone(),
                        );
                        let h = rt::spawn(format!("writer-{i}"), move || {
                            for n in 0..cfg.puts {
                                db.put(crash_key(i, n).as_bytes(), &value(i, n))
                                    .expect("put");
                                acked[i].store(n + 1, Ordering::SeqCst);
                                counts.puts.fetch_add(1, Ordering::SeqCst);
                                if rng.chance(cfg.flush_per_million) {
                                    db.flush().expect("flush");
                                    counts.flushes.fetch_add(1, Ordering::SeqCst);
                                    w.note(0xf1 ^ ((i as u64) << 32) ^ n);
                                }
                            }
                        })
                        .map_err(|e| e.to_string())?;
                        writers.push(h);
                    }
                    for h in writers {
                        rt::join(h).map_err(|_| "a writer panicked".to_string())?;
                    }
                    Ok(())
                })();
                let _ = tx.send(r);
            })
            .expect("spawn engine thread");
        });
    }
    loop {
        match rx.try_recv() {
            Ok(r) => {
                r?;
                break;
            }
            Err(mpsc::TryRecvError::Empty) if world.is_alive(1) => {
                rt::sleep(std::time::Duration::from_millis(1))
            }
            Err(_) => break,
        }
    }
    // Crash it now if it finished (nothing was flushed at the end), and
    // let no failpoint crash the reboot.
    world.crash(1);
    world.stop_io_faults();
    let acked: Vec<u64> = acked.iter().map(|a| a.load(Ordering::SeqCst)).collect();
    world.note(acked.iter().fold(0, |x, a| x.rotate_left(7) ^ a));

    let k = world.boot(1);
    let (tx, rx) = mpsc::channel::<Result<(), String>>();
    let cfg = cfg.clone();
    rt::with_hooks(world.hooks(Some(k)), move || {
        rt::spawn("recover".into(), move || {
            let r = (|| {
                let db = Db::open(&path, opts).map_err(|e| e.to_string())?;
                for (i, &acked) in acked.iter().enumerate() {
                    let mut got = 0u64;
                    for n in 0..cfg.puts {
                        match db
                            .get(crash_key(i, n).as_bytes())
                            .map_err(|e| e.to_string())?
                        {
                            Some(v) if got == n && v == value(i, n) => got += 1,
                            Some(v) if v != value(i, n) => {
                                return Err(format!("{} reads a wrong value", crash_key(i, n)))
                            }
                            Some(_) => {
                                return Err(format!(
                                    "writer {i}: put {n} recovered but put {got} did not"
                                ))
                            }
                            None => {}
                        }
                    }
                    if got < acked || got > acked + 1 {
                        return Err(format!(
                            "writer {i}: {got} puts recovered, {acked} were acknowledged"
                        ));
                    }
                }
                Ok(())
            })();
            let _ = tx.send(r);
        })
        .expect("spawn recover thread");
    });
    match rt::recv(&rx) {
        Ok(r) => r,
        Err(_) => Err("the recover thread stopped".into()),
    }
}

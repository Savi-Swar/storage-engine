//! One engine, several writers that put and call `flush()` on a tiny
//! memtable, so that rotations, the flush thread and `flush()` waiters
//! interleave under the scheduler. It is there to find lost wakeups on the
//! engine's condition variables, like the one that hung a macOS CI run on
//! Dec 6 (`docs/flakes.md`): with the `lost-wakeup` negative control a
//! seed must end in a deadlock, and without it every seed must finish.

use super::world::{Stats, World, WorldConfig};
use crate::rt;
use crate::{Db, Options};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc};

#[derive(Clone, Debug)]
pub struct EngineConfig {
    pub writers: u64,
    /// Puts per writer.
    pub puts: u64,
    /// Chance, per million, that a put is followed by `flush()`.
    pub flush_per_million: u64,
    pub memtable_size: usize,
}

impl Default for EngineConfig {
    fn default() -> Self {
        EngineConfig {
            writers: 3,
            puts: 60,
            flush_per_million: 250_000,
            memtable_size: 1 << 10,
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
    wc.failpoint_crash_per_million = 0;
    let world = World::new(wc);
    let w = world.clone();
    let cfg = cfg.clone();
    let dir: PathBuf = dir.to_path_buf();
    let counts = Arc::new(Counts::default());
    let c = counts.clone();
    let finished = world.run(move || drive(&w, &cfg, &dir, c));
    let mut failure = world.failure();
    if failure.is_none() {
        if let Err(e) = finished {
            failure = Some(e);
        }
    }
    EngineOutcome {
        seed,
        scenario: "engine",
        ok: failure.is_none(),
        failure,
        digest: format!("{:016x}", world.digest()),
        sim_secs: world.now_ns() as f64 / 1e9,
        puts: counts.puts.load(Ordering::SeqCst),
        flushes: counts.flushes.load(Ordering::SeqCst),
        world: world.stats(),
    }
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
    rt::with_hooks(world.hooks(Some(k)), move || {
        rt::spawn("engine".into(), move || {
            let r = (|| {
                let db = Arc::new(Db::open(&path, opts).map_err(|e| e.to_string())?);
                let mut writers = Vec::new();
                for (i, mut rng) in rngs.into_iter().enumerate() {
                    let (db, cfg, counts, w) = (db.clone(), cfg.clone(), counts.clone(), w.clone());
                    let h = rt::spawn(format!("writer-{i}"), move || {
                        for n in 0..cfg.puts {
                            let key = format!("w{i}-k{}", n % 16);
                            db.put(key.as_bytes(), &[b'v'; 64]).expect("put");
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
                    rt::join(h).map_err(|_| "a writer panicked or the run stopped".to_string())?;
                }
                db.flush().map_err(|e| e.to_string())?;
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

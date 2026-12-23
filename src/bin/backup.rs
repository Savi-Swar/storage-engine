//! Online backup and verified restore of one engine directory.
//!
//! ```text
//! backup backup  --db <dir> --out <backup dir> [--threads 8]
//! backup verify  --from <backup dir>
//! backup restore --from <backup dir> --to <dir>
//! backup bench   --db <dir> --work <scratch dir> [--threads 8] [--json results/backup] [--ceiling]
//! backup ceiling --from <dir> --to <scratch dir> [--buf-mib 8]
//! ```
//!
//! `bench` backs up an existing engine directory, verifies, restores,
//! opens the restored copy and checks that its key count matches the
//! source, timing each step; it writes one JSON record with the load
//! average before and after. Each step's report carries its trace (where
//! the time went: `src/backup.rs`, `Trace`). With `--ceiling` it also
//! copies the source's tables with a plain copy (no CRC) once before the
//! backup and once after the restore, and records both next to it.
//!
//! `ceiling` alone copies every `*.sst` and the MANIFEST of `--from` into
//! `--to` that way and leaves the copy there.

use clap::{Parser, Subcommand};
use lsm::backup::{backup, ceiling, restore, verify, TransferReport};
use lsm::{Compression, Db, Options};
use std::path::PathBuf;
use std::process::Command;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

#[derive(Parser)]
#[command(about = "Online backup and verified restore")]
struct Args {
    #[command(subcommand)]
    cmd: Cmd,
    #[arg(long, default_value_t = 8, global = true)]
    threads: usize,
    /// Compression the engine was written with (none or lz4).
    #[arg(long, default_value = "none", global = true)]
    compression: String,
}

#[derive(Subcommand)]
enum Cmd {
    Backup {
        #[arg(long)]
        db: PathBuf,
        #[arg(long)]
        out: PathBuf,
    },
    Verify {
        #[arg(long)]
        from: PathBuf,
    },
    Restore {
        #[arg(long)]
        from: PathBuf,
        #[arg(long)]
        to: PathBuf,
    },
    Bench {
        #[arg(long)]
        db: PathBuf,
        /// Scratch directory for the backup and the restored copy
        /// (removed afterwards).
        #[arg(long)]
        work: PathBuf,
        #[arg(long, default_value = "results/backup")]
        json: PathBuf,
        /// Also time a plain copy of the source's tables before the
        /// backup and after the restore (the device ceiling).
        #[arg(long)]
        ceiling: bool,
        /// Buffer of the ceiling copy, MiB.
        #[arg(long, default_value_t = 8)]
        buf_mib: usize,
    },
    /// Plain copy of the tables and MANIFEST in `from`: no CRC, one
    /// sync per file. The copy is left in `to`.
    Ceiling {
        #[arg(long)]
        from: PathBuf,
        #[arg(long)]
        to: PathBuf,
        #[arg(long, default_value_t = 8)]
        buf_mib: usize,
    },
}

fn loadavg() -> String {
    Command::new("sysctl")
        .args(["-n", "vm.loadavg"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .or_else(|| {
            // Linux has no vm.loadavg sysctl.
            std::fs::read_to_string("/proc/loadavg")
                .ok()
                .map(|s| s.trim().to_string())
        })
        .unwrap_or_else(|| "unknown".into())
}

fn show(what: &str, r: &TransferReport) {
    eprintln!(
        "{what}: {} files, {:.2} GiB in {:.2} s = {:.0} MiB/s on {} threads{}",
        r.files,
        r.bytes as f64 / (1u64 << 30) as f64,
        r.secs,
        r.mib_per_sec(),
        r.threads,
        if r.pause_secs > 0.0 {
            format!(", writers paused {:.3} s", r.pause_secs)
        } else {
            String::new()
        }
    );
    let t = &r.trace;
    let p = &t.phases;
    eprintln!(
        "  wall: setup {:.3} s, copy {:.3} s, finish {:.3} s; thread-seconds: open {:.3}, read {:.3}, crc {:.3}, write {:.3}, sync {:.3}",
        t.setup_secs, t.copy_secs, t.finish_secs,
        p.open_secs, p.read_secs, p.crc_secs, p.write_secs, p.sync_secs
    );
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.total_cmp(b));
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

fn count(db: &Db) -> u64 {
    let mut n = 0;
    for kv in db.scan(None, None).expect("scan") {
        kv.expect("scan step");
        n += 1;
    }
    n
}

fn main() {
    let args = Args::parse();
    let opts = Options {
        compression: if args.compression == "lz4" {
            Compression::Lz4
        } else {
            Compression::None
        },
        ..Options::default()
    };
    let fail = |e: lsm::Error| -> ! {
        eprintln!("error: {e}");
        std::process::exit(1)
    };
    match args.cmd {
        Cmd::Backup { db, out } => {
            let db = Db::open(&db, opts).unwrap_or_else(|e| fail(e));
            let (m, r) = backup(&db, &out, args.threads).unwrap_or_else(|e| fail(e));
            show("backup", &r);
            eprintln!("last sequence {}", m.last_sequence);
        }
        Cmd::Verify { from } => show(
            "verify",
            &verify(&from, args.threads).unwrap_or_else(|e| fail(e)),
        ),
        Cmd::Restore { from, to } => {
            show(
                "restore",
                &restore(&from, &to, args.threads).unwrap_or_else(|e| fail(e)),
            );
            Db::open(&to, opts).unwrap_or_else(|e| fail(e));
            eprintln!("restored copy opens");
        }
        Cmd::Ceiling { from, to, buf_mib } => show(
            "ceiling",
            &ceiling(&from, &to, args.threads, buf_mib << 20).unwrap_or_else(|e| fail(e)),
        ),
        Cmd::Bench {
            db,
            work,
            json,
            ceiling: with_ceiling,
            buf_mib,
        } => {
            assert!(
                !work.exists(),
                "{} exists; give a fresh scratch path",
                work.display()
            );
            let load_before = loadavg();
            // Each ceiling copy is removed before the next step, so the
            // peak footprint stays source + backup + restored copy.
            let plain_copy = |name: &str| -> TransferReport {
                let to = work.join(name);
                let r = ceiling(&db, &to, args.threads, buf_mib << 20).unwrap_or_else(|e| fail(e));
                show(name, &r);
                std::fs::remove_dir_all(&to).unwrap();
                r
            };
            let ceiling_before = with_ceiling.then(|| plain_copy("ceiling-before"));
            let src = Db::open(&db, opts.clone()).unwrap_or_else(|e| fail(e));
            let t = Instant::now();
            let src_keys = count(&src);
            let count_secs = t.elapsed().as_secs_f64();
            let (m, b) =
                backup(&src, &work.join("backup"), args.threads).unwrap_or_else(|e| fail(e));
            show("backup", &b);
            drop(src);
            let v = verify(&work.join("backup"), args.threads).unwrap_or_else(|e| fail(e));
            show("verify", &v);
            let r = restore(&work.join("backup"), &work.join("restored"), args.threads)
                .unwrap_or_else(|e| fail(e));
            show("restore", &r);
            let t = Instant::now();
            let restored = Db::open(work.join("restored"), opts).unwrap_or_else(|e| fail(e));
            let open_secs = t.elapsed().as_secs_f64();
            let restored_keys = count(&restored);
            drop(restored);
            assert_eq!(restored_keys, src_keys, "restored key count differs");
            eprintln!("restored copy: {restored_keys} keys, same as the source");
            let ceiling_after = if with_ceiling {
                std::fs::remove_dir_all(work.join("backup")).unwrap();
                std::fs::remove_dir_all(work.join("restored")).unwrap();
                Some(plain_copy("ceiling-after"))
            } else {
                None
            };
            let load_after = loadavg();
            let _ = std::fs::remove_dir_all(&work);
            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let tib = (1u64 << 40) as f64;
            let mut rec = serde_json::json!({
                "timestamp": ts,
                "source_dir": db.display().to_string(),
                "keys": src_keys,
                "last_sequence": m.last_sequence,
                "backup": b, "verify": v, "restore": r,
                "backup_mib_s": b.mib_per_sec(), "restore_mib_s": r.mib_per_sec(),
                "projected_1tib_minutes": {
                    "backup": tib / (b.bytes as f64 / b.secs) / 60.0,
                    "restore": tib / (r.bytes as f64 / r.secs) / 60.0,
                },
                "count_secs": count_secs,
                "restored_open_secs": open_secs,
                "machine": { "load_before": load_before, "load_after": load_after,
                             "os": std::env::consts::OS, "arch": std::env::consts::ARCH },
            });
            if let (Some(cb), Some(ca)) = (&ceiling_before, &ceiling_after) {
                let c = median(vec![cb.mib_per_sec(), ca.mib_per_sec()]);
                rec["ceiling"] = serde_json::json!({
                    "buf_bytes": buf_mib << 20,
                    "before": cb, "after": ca,
                    "mib_s": [cb.mib_per_sec(), ca.mib_per_sec()],
                    "median_mib_s": c,
                    "backup_over_ceiling": b.mib_per_sec() / c,
                    "restore_over_ceiling": r.mib_per_sec() / c,
                });
            }
            std::fs::create_dir_all(&json).unwrap();
            let path = json.join(format!("{ts}.json"));
            std::fs::write(&path, serde_json::to_string_pretty(&rec).unwrap()).unwrap();
            eprintln!("report: {}", path.display());
        }
    }
}

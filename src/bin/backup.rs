//! Online backup and verified restore of one engine directory.
//!
//! ```text
//! backup backup  --db <dir> --out <backup dir> [--threads 8]
//! backup verify  --from <backup dir>
//! backup restore --from <backup dir> --to <dir>
//! backup bench   --db <dir> --work <scratch dir> [--threads 8] [--json results/backup]
//! ```
//!
//! `bench` backs up an existing engine directory, verifies, restores,
//! opens the restored copy and checks that its key count matches the
//! source, timing each step; it writes one JSON record with the load
//! average before and after.

use clap::{Parser, Subcommand};
use lsm::backup::{backup, restore, verify, TransferReport};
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
    },
}

fn loadavg() -> String {
    Command::new("sysctl")
        .args(["-n", "vm.loadavg"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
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
        Cmd::Bench { db, work, json } => {
            assert!(
                !work.exists(),
                "{} exists; give a fresh scratch path",
                work.display()
            );
            let load_before = loadavg();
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
            let load_after = loadavg();
            let _ = std::fs::remove_dir_all(&work);
            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let tib = (1u64 << 40) as f64;
            let rec = serde_json::json!({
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
            std::fs::create_dir_all(&json).unwrap();
            let path = json.join(format!("{ts}.json"));
            std::fs::write(&path, serde_json::to_string_pretty(&rec).unwrap()).unwrap();
            eprintln!("report: {}", path.display());
        }
    }
}

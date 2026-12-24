//! Online backup and verified restore.

use lsm::backup::{backup, read_manifest, restore, verify};
use lsm::db::{Db, Options};
use std::sync::atomic::{AtomicU32, Ordering};

fn key(i: u32) -> Vec<u8> {
    format!("key{i:08}").into_bytes()
}

fn value(i: u32) -> Vec<u8> {
    format!("value-{i}-{}", "x".repeat(200)).into_bytes()
}

fn opts() -> Options {
    Options::small_for_tests()
}

#[test]
fn backup_under_writes_restores_a_point_in_time_prefix() {
    // One writer writes keys in order. A point-in-time copy must hold a
    // prefix with no gaps, including every key acknowledged before the
    // backup started.
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path().join("db"), opts()).unwrap();
    let written = AtomicU32::new(0);
    let total = 30_000u32;
    let out = dir.path().join("backup");
    let before = std::thread::scope(|s| {
        s.spawn(|| {
            for i in 0..total {
                db.put(&key(i), &value(i)).unwrap();
                written.store(i + 1, Ordering::Release);
            }
        });
        while written.load(Ordering::Acquire) < total / 3 {
            std::thread::yield_now();
        }
        let before = written.load(Ordering::Acquire);
        let (m, report) = backup(&db, &out, 4).unwrap();
        assert!(report.bytes > 0 && m.files.iter().any(|f| f.name == "MANIFEST"));
        before
    });
    verify(&out, 2).unwrap();

    let restored = dir.path().join("restored");
    restore(&out, &restored, 4).unwrap();
    let r = Db::open(&restored, opts()).unwrap();
    let mut n = 0u32;
    while n < total && r.get(&key(n)).unwrap().is_some() {
        assert_eq!(r.get(&key(n)).unwrap(), Some(value(n)), "key {n}");
        n += 1;
    }
    assert!(
        n >= before,
        "restored {n} keys, {before} were acknowledged before the backup"
    );
    for i in n..total {
        assert_eq!(
            r.get(&key(i)).unwrap(),
            None,
            "gap: key {i} present after missing {n}"
        );
    }
    assert!(
        n < total,
        "backup finished after every write: no concurrency was tested"
    );
    // The source kept going and is unaffected.
    for i in (0..total).step_by(997) {
        assert_eq!(db.get(&key(i)).unwrap(), Some(value(i)));
    }
    eprintln!("restored prefix {n} of {total}; {before} acknowledged before the backup");
}

#[test]
fn restore_refuses_a_corrupted_or_incomplete_backup() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path().join("db"), opts()).unwrap();
    for i in 0..5_000 {
        db.put(&key(i), &value(i)).unwrap();
    }
    let out = dir.path().join("backup");
    backup(&db, &out, 2).unwrap();

    // Flip one byte in the largest table.
    let m = read_manifest(&out).unwrap();
    let f = m
        .files
        .iter()
        .filter(|f| f.name.ends_with(".sst"))
        .max_by_key(|f| f.bytes)
        .unwrap();
    let path = out.join("data").join(&f.name);
    let mut bytes = std::fs::read(&path).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0x40;
    std::fs::write(&path, &bytes).unwrap();
    let e = restore(&out, &dir.path().join("r1"), 2).unwrap_err();
    assert!(e.to_string().contains(&f.name), "{e}");
    assert!(verify(&out, 2).is_err());

    // A backup without backup.json (interrupted) is refused.
    std::fs::remove_file(out.join("backup.json")).unwrap();
    let e = restore(&out, &dir.path().join("r2"), 2).unwrap_err();
    assert!(e.to_string().contains("incomplete"), "{e}");
}

#[test]
fn backup_and_restore_refuse_non_empty_targets() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path().join("db"), opts()).unwrap();
    db.put(b"k", b"v").unwrap();
    let busy = dir.path().join("busy");
    std::fs::create_dir_all(&busy).unwrap();
    std::fs::write(busy.join("x"), b"x").unwrap();
    assert!(backup(&db, &busy, 1).is_err());
    let out = dir.path().join("backup");
    backup(&db, &out, 1).unwrap();
    assert!(restore(&out, &busy, 1).is_err());
    // And a restored copy is independent of the source.
    let r = dir.path().join("r");
    restore(&out, &r, 1).unwrap();
    db.put(b"k", b"changed").unwrap();
    let rd = Db::open(&r, opts()).unwrap();
    assert_eq!(rd.get(b"k").unwrap().as_deref(), Some(&b"v"[..]));
}

// --- Trace and ceiling (docs/backup-1tb.md, sections 6 and 7) ---

use lsm::backup::{ceiling, ceiling_files, TransferReport};

fn filled_db(dir: &std::path::Path, n: u32) -> Db {
    let db = Db::open(dir, opts()).unwrap();
    for i in 0..n {
        db.put(&key(i), &value(i)).unwrap();
    }
    db
}

/// The wall split covers the whole transfer, the per-file phases fit in
/// the copy step, and the progress series ends at the bytes copied.
fn check_trace(what: &str, r: &TransferReport, files_metered: usize, bytes_metered: u64) {
    let t = &r.trace;
    let p = &t.phases;
    let wall = t.setup_secs + t.copy_secs + t.finish_secs;
    assert!(
        (wall - r.secs).abs() < 1e-6,
        "{what}: setup + copy + finish = {wall}, secs = {}",
        r.secs
    );
    for (name, v) in [
        ("open", p.open_secs),
        ("read", p.read_secs),
        ("crc", p.crc_secs),
        ("write", p.write_secs),
        ("sync", p.sync_secs),
    ] {
        assert!(v >= 0.0, "{what}: {name} {v}");
    }
    // Thread-seconds cannot exceed threads x the copy step's wall time.
    assert!(
        p.total() <= t.copy_secs * r.threads as f64 + 1e-3,
        "{what}: phases {} s over {} threads x copy {} s",
        p.total(),
        r.threads,
        t.copy_secs
    );
    if r.threads == 1 {
        // One worker: the phases are nearly all of the copy step; what is
        // left is bookkeeping between timed calls and the thread spawn.
        let gap = t.copy_secs - p.total();
        assert!(
            gap <= 0.10 * t.copy_secs + 0.020,
            "{what}: copy {} s, phases add to {} s, {gap} s unaccounted",
            t.copy_secs,
            p.total()
        );
    }
    assert_eq!(t.progress.len(), files_metered, "{what}: progress entries");
    assert!(
        t.progress
            .windows(2)
            .all(|w| w[0].0 <= w[1].0 && w[0].1 < w[1].1),
        "{what}: progress not monotone: {:?}",
        t.progress
    );
    assert_eq!(
        t.progress.last().map(|x| x.1),
        Some(bytes_metered),
        "{what}: progress ends at the bytes copied"
    );
    assert!(t.progress.last().unwrap().0 <= t.copy_secs + 1e-6);
}

#[test]
fn trace_phase_split_adds_up_to_the_total() {
    let dir = tempfile::tempdir().unwrap();
    let db = filled_db(&dir.path().join("db"), 12_000);
    for threads in [1, 4] {
        let out = dir.path().join(format!("backup-{threads}"));
        let (m, b) = backup(&db, &out, threads).unwrap();
        let tables: Vec<_> = m.files.iter().filter(|f| f.name != "MANIFEST").collect();
        assert!(
            tables.len() >= 3,
            "want several tables, got {}",
            tables.len()
        );
        let table_bytes: u64 = tables.iter().map(|f| f.bytes).sum();
        // The MANIFEST is checksummed in the finish step, not metered.
        check_trace("backup", &b, tables.len(), table_bytes);
        let p = b.trace.phases;
        assert!(p.open_secs > 0.0 && p.read_secs > 0.0 && p.crc_secs > 0.0);
        assert!(p.write_secs > 0.0 && p.sync_secs > 0.0);
        assert!(b.trace.setup_secs >= b.pause_secs);
        // Backup's finish step (MANIFEST CRC, backup.json written and
        // synced, renamed, two directory syncs) is outside the copy meter.
        // It took 0.47 to 0.99 ms on an ext4 runner and about 8 ms on a Mac;
        // with `meter.stop` moved after it, finish read 0.08 to 1.7 us
        // (results/backup/2026-12-23-trace-assert.txt). 50 us sits between.
        assert!(
            b.trace.finish_secs >= 50e-6,
            "finish step not traced apart from the copy: {:?}",
            (b.trace.setup_secs, b.trace.copy_secs, b.trace.finish_secs)
        );

        let v = verify(&out, threads).unwrap();
        check_trace("verify", &v, m.files.len(), v.bytes);
        assert_eq!(v.trace.phases.write_secs, 0.0);
        assert_eq!(v.trace.phases.sync_secs, 0.0);
        assert!(v.trace.phases.crc_secs > 0.0);

        let r = restore(
            &out,
            &dir.path().join(format!("restored-{threads}")),
            threads,
        )
        .unwrap();
        check_trace("restore", &r, m.files.len(), r.bytes);
        assert!(r.trace.phases.crc_secs > 0.0 && r.trace.phases.sync_secs > 0.0);

        let c = ceiling(
            &out.join("data"),
            &dir.path().join(format!("ceiling-{threads}")),
            threads,
            1 << 20,
        )
        .unwrap();
        check_trace("ceiling", &c, m.files.len(), c.bytes);
        assert_eq!(c.trace.phases.crc_secs, 0.0, "the ceiling computes no CRC");
        assert!(c.trace.phases.write_secs > 0.0 && c.trace.phases.sync_secs > 0.0);
    }
}

#[test]
fn ceiling_copies_the_same_files_byte_for_byte() {
    let dir = tempfile::tempdir().unwrap();
    let db = filled_db(&dir.path().join("db"), 5_000);
    let out = dir.path().join("backup");
    let (m, _) = backup(&db, &out, 2).unwrap();
    let data = out.join("data");
    let names: Vec<String> = ceiling_files(&data)
        .unwrap()
        .iter()
        .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    let want: Vec<String> = m.files.iter().map(|f| f.name.clone()).collect();
    assert_eq!(names, want, "ceiling copies what restore copies");

    let to = dir.path().join("ceiling");
    // An odd buffer size exercises partial reads.
    let c = ceiling(&data, &to, 3, 4093).unwrap();
    assert_eq!(c.files, m.files.len());
    assert_eq!(c.bytes, m.files.iter().map(|f| f.bytes).sum::<u64>());
    for f in &m.files {
        assert_eq!(
            std::fs::read(to.join(&f.name)).unwrap(),
            std::fs::read(data.join(&f.name)).unwrap(),
            "{}",
            f.name
        );
    }
    // Like backup and restore, it refuses a non-empty target.
    assert!(ceiling(&data, &to, 1, 1 << 20).is_err());
    // A WAL or a stray file in an engine directory is not copied.
    let engine: Vec<_> = ceiling_files(&dir.path().join("db")).unwrap();
    assert!(engine.iter().all(|p| {
        let n = p.file_name().unwrap().to_string_lossy();
        n.ends_with(".sst") || n == "MANIFEST"
    }));
}

#[test]
fn bench_record_keeps_its_fields_and_adds_trace_and_ceiling() {
    // scripts/build_site.py and README numbers read results/backup/*.json:
    // the old fields must stay where they were.
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("db");
    drop(filled_db(&src, 6_000));
    let json = dir.path().join("json");
    let work = dir.path().join("work");
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_backup"))
        .args(["--threads", "2", "bench", "--ceiling", "--buf-mib", "1"])
        .arg("--db")
        .arg(&src)
        .arg("--work")
        .arg(&work)
        .arg("--json")
        .arg(&json)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "bench failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!work.exists(), "bench removes its scratch directory");
    let files: Vec<_> = std::fs::read_dir(&json).unwrap().collect();
    assert_eq!(files.len(), 1);
    let rec: serde_json::Value =
        serde_json::from_slice(&std::fs::read(files[0].as_ref().unwrap().path()).unwrap()).unwrap();
    for step in ["backup", "verify", "restore"] {
        for field in ["bytes", "files", "secs", "pause_secs", "threads"] {
            assert!(rec[step][field].is_number(), "{step}.{field} in {rec}");
        }
        assert!(rec[step]["trace"]["phases"]["read_secs"].is_number());
    }
    for field in ["backup_mib_s", "restore_mib_s", "keys", "last_sequence"] {
        assert!(rec[field].is_number(), "{field}");
    }
    assert!(rec["projected_1tib_minutes"]["backup"].is_number());
    assert!(rec["projected_1tib_minutes"]["restore"].is_number());
    assert!(rec["machine"]["load_before"].is_string());

    let c = &rec["ceiling"];
    assert_eq!(c["buf_bytes"], 1 << 20);
    let table_bytes = rec["backup"]["bytes"].as_u64().unwrap();
    for side in ["before", "after"] {
        assert_eq!(c[side]["trace"]["phases"]["crc_secs"], 0.0);
        // The source's tables and MANIFEST: the same files the backup holds,
        // give or take MANIFEST bytes (the checkpoint writes its own).
        let b = c[side]["bytes"].as_u64().unwrap();
        assert!(
            b > table_bytes / 2 && b < table_bytes * 2,
            "{side}: {b} vs {table_bytes}"
        );
    }
    let med = c["median_mib_s"].as_f64().unwrap();
    assert!(med > 0.0);
    let ratio = c["backup_over_ceiling"].as_f64().unwrap();
    let want = rec["backup_mib_s"].as_f64().unwrap() / med;
    assert!((ratio - want).abs() < 1e-9 * want.max(1.0));
    assert!(rec["drop_caches"].is_null(), "no drops unless asked");
}

fn bench_with_drop_cmd(cmd: &str) -> (std::process::Output, tempfile::TempDir) {
    bench_with_drop_cmd_and(cmd, true)
}

fn bench_with_drop_cmd_and(cmd: &str, cold: bool) -> (std::process::Output, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("db");
    drop(filled_db(&src, 3_000));
    let mut args = vec!["--threads", "2", "bench", "--ceiling", "--buf-mib", "1"];
    if cold {
        args.push("--drop-caches");
    }
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_backup"))
        .args(args)
        .arg("--drop-cmd")
        .arg(cmd)
        .arg("--db")
        .arg(&src)
        .arg("--work")
        .arg(dir.path().join("work"))
        .arg("--json")
        .arg(dir.path().join("json"))
        .output()
        .unwrap();
    (out, dir)
}

#[test]
fn bench_drops_the_cache_before_every_timed_step() {
    let marks = tempfile::tempdir().unwrap();
    let log = marks.path().join("drops");
    let (out, dir) = bench_with_drop_cmd(&format!("echo x >> '{}'", log.display()));
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let files: Vec<_> = std::fs::read_dir(dir.path().join("json"))
        .unwrap()
        .collect();
    let rec: serde_json::Value =
        serde_json::from_slice(&std::fs::read(files[0].as_ref().unwrap().path()).unwrap()).unwrap();
    let steps: Vec<&str> = rec["drop_caches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["before"].as_str().unwrap())
        .collect();
    assert_eq!(
        steps,
        [
            "ceiling-before",
            "backup",
            "verify",
            "restore",
            "ceiling-after"
        ]
    );
    for d in rec["drop_caches"].as_array().unwrap() {
        assert!(d["secs"].as_f64().unwrap() >= 0.0);
    }
    // The command ran once per step, not once per bench.
    assert_eq!(std::fs::read_to_string(&log).unwrap().lines().count(), 5);
}

#[test]
fn without_drop_caches_the_drop_command_never_runs() {
    // The record's null alone can't show this: a closure that ran the
    // command anyway and still wrote null would pass, and a hosted Linux
    // runner has passwordless sudo, so the default command would succeed.
    let marks = tempfile::tempdir().unwrap();
    let log = marks.path().join("drops");
    let (out, dir) = bench_with_drop_cmd_and(&format!("echo x >> '{}'", log.display()), false);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!log.exists(), "the drop command ran without --drop-caches");
    let files: Vec<_> = std::fs::read_dir(dir.path().join("json"))
        .unwrap()
        .collect();
    let rec: serde_json::Value =
        serde_json::from_slice(&std::fs::read(files[0].as_ref().unwrap().path()).unwrap()).unwrap();
    assert!(rec["drop_caches"].is_null());
}

#[test]
fn the_backup_drop_comes_after_the_key_count() {
    // The key count reads every table of the source, so a drop before it
    // leaves the source warm for the backup. Nothing outside the process
    // can tell the two orders apart: the drop command runs five times in
    // the same step order either way, and the count is untimed by the
    // backup. So this reads the source: the backup's drop is the last
    // statement before the backup call, after the count.
    let src = include_str!("../src/bin/backup.rs");
    let code: Vec<&str> = src
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("//"))
        .collect();
    let drops: Vec<usize> = code
        .iter()
        .enumerate()
        .filter(|(_, l)| l.contains("drop_before(\"backup\")"))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(drops.len(), 1, "one backup drop");
    let count = code
        .iter()
        .position(|l| *l == "let src_keys = count(&src);")
        .expect("the key count");
    let call = code
        .iter()
        .position(|l| l.starts_with("backup(&src,"))
        .expect("the backup call");
    assert!(count < drops[0], "the backup drop is before the key count");
    assert_eq!(code[drops[0]], "drop_before(\"backup\");");
    assert_eq!(&code[drops[0] + 1..call], ["let (m, b) ="]);
}

#[test]
fn a_failed_drop_aborts_the_bench_without_a_record() {
    let (out, dir) = bench_with_drop_cmd("exit 3");
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr)
        .contains("dropping the page cache before ceiling-before failed"));
    let json = dir.path().join("json");
    assert!(!json.exists() || std::fs::read_dir(&json).unwrap().next().is_none());
}

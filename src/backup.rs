//! Online backup and verified restore of one engine.
//!
//! `backup` takes a [`Db::checkpoint`] (writers pause only for the
//! memtable flush) and copies the pinned tables into `<dest>/data` with
//! several threads, computing a CRC32 of every file as it is written. The
//! last step writes `<dest>/backup.json` (every file with its size and
//! CRC, and the checkpoint's last sequence number) and syncs it: a backup
//! directory without that file is incomplete and `restore` refuses it.
//!
//! `restore` copies the files into an empty directory, recomputing each
//! CRC on the way and failing on the first mismatch or missing file, then
//! the result opens with `Db::open`. `verify` recomputes the CRCs in
//! place without copying.
//!
//! Every [`TransferReport`] carries a [`Trace`]: the wall time before,
//! during and after the copy step, the seconds each file spent opening,
//! reading, checksumming, writing and syncing, and bytes done over time.
//! `ceiling` copies the same files with no CRC, for the device's plain
//! copy rate in the same window (docs/backup-1tb.md).

use crate::db::{Checkpoint, Db};
use crate::error::{corrupt, Error, Result};
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Instant;

const FORMAT: u32 = 1;
const BUF: usize = 1 << 20;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupFile {
    pub name: String,
    pub bytes: u64,
    pub crc32: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BackupManifest {
    pub format: u32,
    pub last_sequence: u64,
    pub files: Vec<BackupFile>,
}

#[derive(Clone, Debug, Serialize)]
pub struct TransferReport {
    pub files: usize,
    pub bytes: u64,
    pub secs: f64,
    /// Seconds writers were blocked (backup only: the checkpoint's flush).
    pub pause_secs: f64,
    pub threads: usize,
    /// Where the time went (docs/backup-1tb.md, section 6).
    pub trace: Trace,
}

impl TransferReport {
    pub fn mib_per_sec(&self) -> f64 {
        self.bytes as f64 / (1 << 20) as f64 / self.secs.max(1e-9)
    }
}

/// Seconds spent in each step of copying (or checksumming) files, summed
/// over every file. With `threads` workers these are thread-seconds: they
/// add up to at most `threads` times [`Trace::copy_secs`].
#[derive(Clone, Copy, Debug, Default, Serialize, PartialEq)]
pub struct Phases {
    /// Opening the source and creating the target, and closing both.
    pub open_secs: f64,
    /// `read` calls on the source.
    pub read_secs: f64,
    /// CRC32 over the bytes read.
    pub crc_secs: f64,
    /// `write_all` calls on the target.
    pub write_secs: f64,
    /// `sync_all` on the target (`F_FULLFSYNC` on Apple targets).
    pub sync_secs: f64,
}

impl Phases {
    pub fn total(&self) -> f64 {
        self.open_secs + self.read_secs + self.crc_secs + self.write_secs + self.sync_secs
    }

    fn add(&mut self, o: &Phases) {
        self.open_secs += o.open_secs;
        self.read_secs += o.read_secs;
        self.crc_secs += o.crc_secs;
        self.write_secs += o.write_secs;
        self.sync_secs += o.sync_secs;
    }
}

/// Wall-clock split of one transfer plus the per-file phase sums.
/// `setup_secs + copy_secs + finish_secs` is the report's `secs` (they
/// are read off one clock at three boundaries).
#[derive(Clone, Debug, Default, Serialize)]
pub struct Trace {
    /// Before the copy: the checkpoint (backup), or reading backup.json
    /// and creating the target (restore, verify, ceiling).
    pub setup_secs: f64,
    /// The parallel per-file step.
    pub copy_secs: f64,
    /// After it: the MANIFEST's CRC, directory syncs, backup.json.
    pub finish_secs: f64,
    pub phases: Phases,
    /// `(seconds since the copy step started, bytes done)` after each
    /// file, in completion order: a rate that falls during a run shows
    /// here.
    pub progress: Vec<(f64, u64)>,
}

/// Collects per-file phases and progress from the worker threads.
struct Meter {
    start: Instant,
    inner: Mutex<MeterState>,
}

#[derive(Default)]
struct MeterState {
    phases: Phases,
    progress: Vec<(f64, u64)>,
    bytes: u64,
}

impl Meter {
    fn new() -> Meter {
        Meter {
            start: Instant::now(),
            inner: Mutex::new(MeterState::default()),
        }
    }

    fn file_done(&self, p: &Phases, bytes: u64) {
        let mut g = self.inner.lock().unwrap();
        g.phases.add(p);
        g.bytes += bytes;
        let done = g.bytes;
        g.progress.push((self.start.elapsed().as_secs_f64(), done));
    }

    /// End of the copy step. `t0` is the start of the whole transfer;
    /// `finish_secs` is filled in by [`Trace::close`].
    fn stop(self, t0: Instant) -> Trace {
        let copy_secs = self.start.elapsed().as_secs_f64();
        let MeterState {
            phases, progress, ..
        } = self.inner.into_inner().unwrap();
        Trace {
            setup_secs: self.start.saturating_duration_since(t0).as_secs_f64(),
            copy_secs,
            finish_secs: 0.0,
            phases,
            progress,
        }
    }
}

impl Trace {
    /// Close the trace at the transfer's total `secs`: what is left after
    /// setup and copy is the finish step.
    fn close(mut self, secs: f64) -> Trace {
        self.finish_secs = (secs - self.setup_secs - self.copy_secs).max(0.0);
        self
    }
}

fn timed<T>(acc: &mut f64, f: impl FnOnce() -> T) -> T {
    let t = Instant::now();
    let r = f();
    *acc += t.elapsed().as_secs_f64();
    r
}

/// Copy `src` to `dst` (which must not exist) through a `buf`-byte
/// buffer, returning bytes and, if `crc`, the CRC32 (else 0). Plain
/// `read`/`write_all`, so no kernel clone or reflink can stand in for the
/// copy.
fn copy_file(src: &Path, dst: &Path, buf: usize, crc: bool, meter: &Meter) -> Result<(u64, u32)> {
    let mut p = Phases::default();
    let (mut r, mut w) = timed(&mut p.open_secs, || -> Result<(File, File)> {
        let r = File::open(src)?;
        let w = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dst)?;
        Ok((r, w))
    })?;
    let mut h = crc32fast::Hasher::new();
    let mut buf = vec![0u8; buf.max(1)];
    let mut n = 0u64;
    loop {
        let k = timed(&mut p.read_secs, || r.read(&mut buf))?;
        if k == 0 {
            break;
        }
        if crc {
            timed(&mut p.crc_secs, || h.update(&buf[..k]));
        }
        timed(&mut p.write_secs, || w.write_all(&buf[..k]))?;
        n += k as u64;
    }
    timed(&mut p.sync_secs, || w.sync_all())?;
    timed(&mut p.open_secs, || drop((r, w)));
    meter.file_done(&p, n);
    Ok((n, if crc { h.finalize() } else { 0 }))
}

fn copy_crc(src: &Path, dst: &Path, meter: &Meter) -> Result<(u64, u32)> {
    copy_file(src, dst, BUF, true, meter)
}

fn crc_of(path: &Path, meter: Option<&Meter>) -> Result<(u64, u32)> {
    let mut p = Phases::default();
    let mut r = timed(&mut p.open_secs, || File::open(path))?;
    let mut h = crc32fast::Hasher::new();
    let mut buf = vec![0u8; BUF];
    let mut n = 0u64;
    loop {
        let k = timed(&mut p.read_secs, || r.read(&mut buf))?;
        if k == 0 {
            break;
        }
        timed(&mut p.crc_secs, || h.update(&buf[..k]));
        n += k as u64;
    }
    timed(&mut p.open_secs, || drop(r));
    if let Some(m) = meter {
        m.file_done(&p, n);
    }
    Ok((n, h.finalize()))
}

/// Run `f` over `items` on `threads` threads; first error wins.
fn parallel<T: Sync, R: Send>(
    items: &[T],
    threads: usize,
    f: impl Fn(&T) -> Result<R> + Sync,
) -> Result<Vec<R>> {
    let next = AtomicUsize::new(0);
    let out: Mutex<Vec<Option<R>>> = Mutex::new((0..items.len()).map(|_| None).collect());
    let err: Mutex<Option<Error>> = Mutex::new(None);
    std::thread::scope(|s| {
        for _ in 0..threads.max(1) {
            s.spawn(|| loop {
                if err.lock().unwrap().is_some() {
                    return;
                }
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(item) = items.get(i) else { return };
                match f(item) {
                    Ok(r) => out.lock().unwrap()[i] = Some(r),
                    Err(e) => {
                        err.lock().unwrap().get_or_insert(e);
                        return;
                    }
                }
            });
        }
    });
    if let Some(e) = err.into_inner().unwrap() {
        return Err(e);
    }
    Ok(out
        .into_inner()
        .unwrap()
        .into_iter()
        .map(Option::unwrap)
        .collect())
}

fn empty_dir(dest: &Path) -> Result<()> {
    if dest.exists() && fs::read_dir(dest)?.next().is_some() {
        return Err(Error::InvalidArgument(format!(
            "{} is not empty",
            dest.display()
        )));
    }
    fs::create_dir_all(dest)?;
    Ok(())
}

fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Back `db` up into `dest` (created; must be empty). The engine keeps
/// serving reads and writes throughout except for the checkpoint's flush.
pub fn backup(db: &Db, dest: &Path, threads: usize) -> Result<(BackupManifest, TransferReport)> {
    empty_dir(dest)?;
    let data = dest.join("data");
    let t0 = Instant::now();
    let cp: Checkpoint = db.checkpoint(&data)?;
    let pause_secs = t0.elapsed().as_secs_f64();
    let numbers: Vec<u64> = cp.tables.iter().map(|(n, _)| *n).collect();
    let meter = Meter::new();
    let copied = parallel(&numbers, threads, |n| {
        let dst = Checkpoint::target(&data, *n);
        let (bytes, crc32) = copy_crc(&cp.source(*n), &dst, &meter)?;
        let name = dst.file_name().unwrap().to_string_lossy().into_owned();
        Ok(BackupFile { name, bytes, crc32 })
    })?;
    let trace = meter.stop(t0);
    let mut files = copied;
    let (mbytes, mcrc) = crc_of(&data.join("MANIFEST"), None)?;
    files.push(BackupFile {
        name: "MANIFEST".into(),
        bytes: mbytes,
        crc32: mcrc,
    });
    files.sort_by(|a, b| a.name.cmp(&b.name));
    sync_dir(&data)?;
    let manifest = BackupManifest {
        format: FORMAT,
        last_sequence: cp.last_sequence,
        files,
    };
    drop(cp);
    let tmp = dest.join("backup.json.tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(
            &serde_json::to_vec_pretty(&manifest).map_err(|e| Error::Corruption(e.to_string()))?,
        )?;
        f.sync_all()?;
    }
    fs::rename(&tmp, dest.join("backup.json"))?;
    sync_dir(dest)?;
    let secs = t0.elapsed().as_secs_f64();
    let report = TransferReport {
        files: manifest.files.len(),
        bytes: manifest.files.iter().map(|f| f.bytes).sum(),
        secs,
        pause_secs,
        threads,
        trace: trace.close(secs),
    };
    Ok((manifest, report))
}

pub fn read_manifest(backup_dir: &Path) -> Result<BackupManifest> {
    let path = backup_dir.join("backup.json");
    let bytes = fs::read(&path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => Error::Corruption(format!(
            "{} has no backup.json: incomplete or not a backup",
            backup_dir.display()
        )),
        _ => Error::Io(e),
    })?;
    let m: BackupManifest =
        serde_json::from_slice(&bytes).or_else(|e| corrupt(format!("backup.json: {e}")))?;
    if m.format != FORMAT {
        return corrupt(format!("backup format {}", m.format));
    }
    Ok(m)
}

fn check(f: &BackupFile, got: (u64, u32)) -> Result<()> {
    if got != (f.bytes, f.crc32) {
        return corrupt(format!(
            "{}: {} bytes crc {:08x}, backup.json says {} bytes crc {:08x}",
            f.name, got.0, got.1, f.bytes, f.crc32
        ));
    }
    Ok(())
}

/// Recompute every file's CRC in place.
pub fn verify(backup_dir: &Path, threads: usize) -> Result<TransferReport> {
    let t0 = Instant::now();
    let m = read_manifest(backup_dir)?;
    let data = backup_dir.join("data");
    let meter = Meter::new();
    parallel(&m.files, threads, |f| {
        check(f, crc_of(&data.join(&f.name), Some(&meter))?)
    })?;
    let trace = meter.stop(t0);
    let secs = t0.elapsed().as_secs_f64();
    Ok(TransferReport {
        files: m.files.len(),
        bytes: m.files.iter().map(|f| f.bytes).sum(),
        secs,
        pause_secs: 0.0,
        threads,
        trace: trace.close(secs),
    })
}

/// Restore the backup in `backup_dir` into `dest` (created; must be empty),
/// verifying every file. `dest` then opens with `Db::open`.
pub fn restore(backup_dir: &Path, dest: &Path, threads: usize) -> Result<TransferReport> {
    let t0 = Instant::now();
    let m = read_manifest(backup_dir)?;
    empty_dir(dest)?;
    let data = backup_dir.join("data");
    let staged: Vec<(PathBuf, &BackupFile)> =
        m.files.iter().map(|f| (dest.join(&f.name), f)).collect();
    let meter = Meter::new();
    parallel(&staged, threads, |(dst, f)| {
        check(f, copy_crc(&data.join(&f.name), dst, &meter)?)
    })?;
    let trace = meter.stop(t0);
    sync_dir(dest)?;
    let secs = t0.elapsed().as_secs_f64();
    Ok(TransferReport {
        files: m.files.len(),
        bytes: m.files.iter().map(|f| f.bytes).sum(),
        secs,
        pause_secs: 0.0,
        threads,
        trace: trace.close(secs),
    })
}

/// The files `ceiling` copies from `dir`: every `*.sst` and the
/// `MANIFEST`, sorted by name. In an engine directory these are the
/// tables a backup copies (plus any not yet deleted by compaction); in a
/// backup's `data` directory, exactly the files `restore` copies.
pub fn ceiling_files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    for e in fs::read_dir(dir)? {
        let e = e?;
        let name = e.file_name().to_string_lossy().into_owned();
        if e.file_type()?.is_file() && (name.ends_with(".sst") || name == "MANIFEST") {
            out.push(e.path());
        }
    }
    out.sort();
    Ok(out)
}

/// Device ceiling for a backup: copy [`ceiling_files`] of `src_dir` into
/// `dest` (created; must be empty) on `threads` threads with a plain
/// `buf`-byte read/write loop, no CRC and one `sync_all` per file, then
/// sync `dest`. Same file set, same device, same durability per file as a
/// backup, minus the checksum and the engine: what a copy of these files
/// costs on this device in this window (docs/backup-1tb.md, section 7).
pub fn ceiling(src_dir: &Path, dest: &Path, threads: usize, buf: usize) -> Result<TransferReport> {
    let t0 = Instant::now();
    let files = ceiling_files(src_dir)?;
    empty_dir(dest)?;
    let meter = Meter::new();
    let sizes = parallel(&files, threads, |src| {
        let dst = dest.join(src.file_name().unwrap());
        Ok(copy_file(src, &dst, buf, false, &meter)?.0)
    })?;
    let trace = meter.stop(t0);
    sync_dir(dest)?;
    let secs = t0.elapsed().as_secs_f64();
    Ok(TransferReport {
        files: files.len(),
        bytes: sizes.iter().sum(),
        secs,
        pause_secs: 0.0,
        threads,
        trace: trace.close(secs),
    })
}

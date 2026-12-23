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

use crate::db::{Checkpoint, Db, RESTORE_MARKER};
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

/// Copy one checkpointed table, checking its length against the size the
/// checkpoint recorded for it: a table of another length is refused
/// rather than copied and checksummed as it is.
fn copy_table(src: &Path, dst: &Path, want: u64, meter: &Meter) -> Result<BackupFile> {
    let (bytes, crc32) = copy_crc(src, dst, meter)?;
    if bytes != want {
        return Err(Error::Corruption(format!(
            "{}: copied {bytes} bytes, the checkpoint records {want}",
            src.display()
        )));
    }
    let name = dst.file_name().unwrap().to_string_lossy().into_owned();
    Ok(BackupFile { name, bytes, crc32 })
}

/// Back `db` up into `dest` (created; must be empty). The engine keeps
/// serving reads and writes throughout except for the checkpoint's flush.
pub fn backup(db: &Db, dest: &Path, threads: usize) -> Result<(BackupManifest, TransferReport)> {
    empty_dir(dest)?;
    let data = dest.join("data");
    let t0 = Instant::now();
    let cp: Checkpoint = db.checkpoint(&data)?;
    let pause_secs = t0.elapsed().as_secs_f64();
    let meter = Meter::new();
    let copied = parallel(&cp.tables, threads, |(n, want)| {
        copy_table(
            &cp.source(*n),
            &Checkpoint::target(&data, *n),
            *want,
            &meter,
        )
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

/// Stop points for [`restore_until`]: the restore returns at the N-th point
/// as a killed process would, leaving `dest` as it is. `usize::MAX` never
/// stops.
struct Stop(AtomicUsize, std::sync::atomic::AtomicBool);

impl Stop {
    /// True when the restore must stop here.
    fn here(&self) -> bool {
        let left = self.0.load(Ordering::Relaxed);
        if left == usize::MAX {
            return false;
        }
        if left == 0 {
            self.1.store(true, Ordering::Relaxed);
            return true;
        }
        self.0.store(left - 1, Ordering::Relaxed);
        false
    }

    /// True once the restore has stopped: nothing more may touch `dest`.
    fn stopped(&self) -> bool {
        self.1.load(Ordering::Relaxed)
    }

    fn at(n: usize) -> Stop {
        Stop(
            AtomicUsize::new(n),
            std::sync::atomic::AtomicBool::new(false),
        )
    }
}

/// `copy_crc` with a stop point once half of the file is written (before
/// its sync). `Ok(None)`: stopped. Timed into `meter` like [`copy_file`].
fn copy_crc_stoppable(
    src: &Path,
    dst: &Path,
    stop: &Stop,
    meter: &Meter,
) -> Result<Option<(u64, u32)>> {
    let mut p = Phases::default();
    let (len, mut r, mut w) = timed(&mut p.open_secs, || -> Result<(u64, File, File)> {
        let len = fs::metadata(src)?.len();
        let r = File::open(src)?;
        let w = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dst)?;
        Ok((len, r, w))
    })?;
    let mut h = crc32fast::Hasher::new();
    let mut buf = vec![0u8; BUF];
    let mut n = 0u64;
    let mut halfway = false;
    loop {
        // Read at most up to the halfway mark first, so a stop there leaves
        // a file cut at about half its length.
        let cap = if halfway {
            BUF
        } else {
            (len / 2).saturating_sub(n).clamp(1, BUF as u64) as usize
        };
        let k = timed(&mut p.read_secs, || r.read(&mut buf[..cap]))?;
        if k == 0 {
            break;
        }
        timed(&mut p.crc_secs, || h.update(&buf[..k]));
        timed(&mut p.write_secs, || w.write_all(&buf[..k]))?;
        n += k as u64;
        if !halfway && n >= len / 2 {
            halfway = true;
            if stop.here() {
                return Ok(None);
            }
        }
    }
    timed(&mut p.sync_secs, || w.sync_all())?;
    timed(&mut p.open_secs, || drop((r, w)));
    meter.file_done(&p, n);
    Ok(Some((n, h.finalize())))
}

/// An I/O error with the operation and its paths in the message.
fn io_at(e: std::io::Error, what: String) -> Error {
    Error::Io(std::io::Error::new(e.kind(), format!("{what}: {e}")))
}

/// Make `dest` hold the restore marker before anything else of the restore
/// is in it. `Ok(false)`: stopped. `after_check` runs once `dest` has been
/// checked, just before the step that makes it marked (a test stands in
/// for another process there).
///
/// - `dest` exists (a symlink is followed): it must be an empty directory.
///   The marker is created in place, so the directory keeps its mode, owner
///   and mount; until the marker exists it is as the caller left it. If
///   anything else appeared in it meanwhile, the marker is removed again
///   and the restore refused.
/// - `dest` is absent: the marker is written and synced in a sibling
///   directory, `.<name>.restoring`, which is then renamed to `dest`, so
///   `dest` never exists without it. A sibling left by a kill is refused on
///   the next restore, by name; one left by an error is removed.
fn create_marked(
    dest: &Path,
    backup_dir: &Path,
    last_sequence: u64,
    stop: &Stop,
    after_check: &dyn Fn(),
) -> Result<bool> {
    let text = format!(
        "restore of {} (last sequence {last_sequence}) in progress\n",
        backup_dir.display()
    );
    if dest.exists() {
        if !dest.is_dir() {
            return Err(Error::InvalidArgument(format!(
                "{} is not a directory",
                dest.display()
            )));
        }
        if fs::read_dir(dest)?.next().is_some() {
            return Err(Error::InvalidArgument(format!(
                "{} is not empty; restore into an empty directory (empty this one, or delete \
                 it, then restore again)",
                dest.display()
            )));
        }
        after_check();
        let marker = dest.join(RESTORE_MARKER);
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&marker)
            .map_err(|e| io_at(e, format!("create {}", marker.display())))?;
        // The marker exists, even empty: `Db::open` refuses from here on.
        if stop.here() {
            return Ok(false);
        }
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
        sync_dir(dest)?;
        let others = fs::read_dir(dest)?
            .filter(|e| e.as_ref().map_or(true, |e| e.file_name() != RESTORE_MARKER))
            .count();
        if others > 0 {
            fs::remove_file(&marker)?;
            return Err(Error::InvalidArgument(format!(
                "{}: other files appeared in it before the restore marker was written; \
                 nothing was restored",
                dest.display()
            )));
        }
        return Ok(true);
    }
    if fs::symlink_metadata(dest).is_ok() {
        // It is there but does not resolve: a symlink to nothing, or a loop.
        let why = fs::metadata(dest)
            .err()
            .map_or_else(String::new, |e| e.to_string());
        return Err(Error::InvalidArgument(format!(
            "{} is a symlink that does not resolve ({why})",
            dest.display()
        )));
    }
    let name = dest
        .file_name()
        .ok_or_else(|| Error::InvalidArgument(format!("{}: no directory name", dest.display())))?;
    let parent = match dest.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => PathBuf::from("."),
    };
    fs::create_dir_all(&parent)?;
    let tmp = parent.join(format!(".{}.restoring", name.to_string_lossy()));
    if tmp.exists() {
        return Err(Error::InvalidArgument(format!(
            "{} exists, left by an interrupted restore; remove it and restore again",
            tmp.display()
        )));
    }
    fs::create_dir(&tmp).map_err(|e| io_at(e, format!("create {}", tmp.display())))?;
    // A kill here leaves the sibling without a marker; the next restore
    // refuses it by name.
    if stop.here() {
        return Ok(false);
    }
    let marked = (|| -> Result<()> {
        let mut f = File::create(tmp.join(RESTORE_MARKER))?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
        sync_dir(&tmp)?;
        after_check();
        fs::rename(&tmp, dest)
            .map_err(|e| io_at(e, format!("rename {} to {}", tmp.display(), dest.display())))
    })();
    if let Err(e) = marked {
        // The sibling is this restore's own and holds only the marker.
        let _ = fs::remove_dir_all(&tmp);
        return Err(e);
    }
    if stop.here() {
        return Ok(false);
    }
    sync_dir(&parent)?;
    Ok(true)
}

/// Restore the backup in `backup_dir` into `dest` (absent or empty),
/// verifying every file. `dest` opens with `Db::open` only once the restore
/// has finished: until then it holds [`RESTORE_MARKER`] and `Db::open`
/// refuses it.
pub fn restore(backup_dir: &Path, dest: &Path, threads: usize) -> Result<TransferReport> {
    let never = Stop::at(usize::MAX);
    Ok(restore_impl(backup_dir, dest, threads, &never, &|| ())?.expect("never stops"))
}

/// Test hook: restore on one thread, stopping at stop point `stop` (0 is
/// the first) as a killed process would. `Ok(None)` when it stopped,
/// `Ok(Some(_))` when the restore finished first.
#[doc(hidden)]
pub fn restore_until(
    backup_dir: &Path,
    dest: &Path,
    stop: usize,
) -> Result<Option<TransferReport>> {
    restore_impl(backup_dir, dest, 1, &Stop::at(stop), &|| ())
}

/// Test hook: restore with `after_check` run between checking `dest` and
/// marking it, where another process could change `dest`.
#[doc(hidden)]
pub fn restore_racing(
    backup_dir: &Path,
    dest: &Path,
    after_check: &dyn Fn(),
) -> Result<TransferReport> {
    let never = Stop::at(usize::MAX);
    Ok(restore_impl(backup_dir, dest, 1, &never, after_check)?.expect("never stops"))
}

fn restore_impl(
    backup_dir: &Path,
    dest: &Path,
    threads: usize,
    stop: &Stop,
    after_check: &dyn Fn(),
) -> Result<Option<TransferReport>> {
    let t0 = Instant::now();
    let m = read_manifest(backup_dir)?;
    if !create_marked(dest, backup_dir, m.last_sequence, stop, after_check)? {
        return Ok(None);
    }
    if stop.here() {
        return Ok(None);
    }
    let data = backup_dir.join("data");
    let staged: Vec<(PathBuf, &BackupFile)> =
        m.files.iter().map(|f| (dest.join(&f.name), f)).collect();
    let meter = Meter::new();
    let done = parallel(&staged, threads, |(dst, f)| {
        if stop.stopped() {
            return Ok(false);
        }
        let Some(got) = copy_crc_stoppable(&data.join(&f.name), dst, stop, &meter)? else {
            return Ok(false);
        };
        check(f, got)?;
        Ok(!stop.here())
    })?;
    if done.contains(&false) {
        return Ok(None);
    }
    let trace = meter.stop(t0);
    sync_dir(dest)?;
    if stop.here() {
        return Ok(None);
    }
    // Every file is in place and synced: only now may `dest` open.
    fs::remove_file(dest.join(RESTORE_MARKER))?;
    sync_dir(dest)?;
    let secs = t0.elapsed().as_secs_f64();
    Ok(Some(TransferReport {
        files: m.files.len(),
        bytes: m.files.iter().map(|f| f.bytes).sum(),
        secs,
        pause_secs: 0.0,
        threads,
        trace: trace.close(secs),
    }))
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

#[cfg(test)]
mod copy_table_tests {
    use super::*;

    /// A table whose length is not the one the checkpoint recorded is
    /// refused; one of the recorded length is copied with its CRC.
    #[test]
    fn a_table_of_another_length_than_the_checkpoint_records_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("000007.sst");
        fs::write(&src, b"twelve bytes").unwrap();
        let meter = Meter::new();
        let f = copy_table(&src, &dir.path().join("a.sst"), 12, &meter).unwrap();
        assert_eq!((f.name.as_str(), f.bytes), ("a.sst", 12));
        assert_eq!(f.crc32, crc32fast::hash(b"twelve bytes"));
        for want in [11, 13, 0] {
            let dst = dir.path().join(format!("b{want}.sst"));
            match copy_table(&src, &dst, want, &meter) {
                Err(Error::Corruption(m)) => {
                    assert!(m.contains(&format!("the checkpoint records {want}")), "{m}")
                }
                other => panic!("want {want}: {other:?}"),
            }
        }
    }
}

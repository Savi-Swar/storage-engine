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
}

impl TransferReport {
    pub fn mib_per_sec(&self) -> f64 {
        self.bytes as f64 / (1 << 20) as f64 / self.secs.max(1e-9)
    }
}

/// Copy `src` to `dst` (which must not exist), returning bytes and CRC32.
fn copy_crc(src: &Path, dst: &Path) -> Result<(u64, u32)> {
    let mut r = File::open(src)?;
    let mut w = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dst)?;
    let mut h = crc32fast::Hasher::new();
    let mut buf = vec![0u8; BUF];
    let mut n = 0u64;
    loop {
        let k = r.read(&mut buf)?;
        if k == 0 {
            break;
        }
        h.update(&buf[..k]);
        w.write_all(&buf[..k])?;
        n += k as u64;
    }
    w.sync_all()?;
    Ok((n, h.finalize()))
}

fn crc_of(path: &Path) -> Result<(u64, u32)> {
    let mut r = File::open(path)?;
    let mut h = crc32fast::Hasher::new();
    let mut buf = vec![0u8; BUF];
    let mut n = 0u64;
    loop {
        let k = r.read(&mut buf)?;
        if k == 0 {
            break;
        }
        h.update(&buf[..k]);
        n += k as u64;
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
    let copied = parallel(&numbers, threads, |n| {
        let dst = Checkpoint::target(&data, *n);
        let (bytes, crc32) = copy_crc(&cp.source(*n), &dst)?;
        let name = dst.file_name().unwrap().to_string_lossy().into_owned();
        Ok(BackupFile { name, bytes, crc32 })
    })?;
    let mut files = copied;
    let (mbytes, mcrc) = crc_of(&data.join("MANIFEST"))?;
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
    let report = TransferReport {
        files: manifest.files.len(),
        bytes: manifest.files.iter().map(|f| f.bytes).sum(),
        secs: t0.elapsed().as_secs_f64(),
        pause_secs,
        threads,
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
    parallel(&m.files, threads, |f| {
        check(f, crc_of(&data.join(&f.name))?)
    })?;
    Ok(TransferReport {
        files: m.files.len(),
        bytes: m.files.iter().map(|f| f.bytes).sum(),
        secs: t0.elapsed().as_secs_f64(),
        pause_secs: 0.0,
        threads,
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
/// its sync). `Ok(None)`: stopped.
fn copy_crc_stoppable(src: &Path, dst: &Path, stop: &Stop) -> Result<Option<(u64, u32)>> {
    let len = fs::metadata(src)?.len();
    let mut r = File::open(src)?;
    let mut w = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dst)?;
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
        let k = r.read(&mut buf[..cap])?;
        if k == 0 {
            break;
        }
        h.update(&buf[..k]);
        w.write_all(&buf[..k])?;
        n += k as u64;
        if !halfway && n >= len / 2 {
            halfway = true;
            if stop.here() {
                return Ok(None);
            }
        }
    }
    w.sync_all()?;
    Ok(Some((n, h.finalize())))
}

/// Create `dest` (absent or empty) already holding the restore marker, so
/// no kill leaves a `dest` that opens before the restore finishes: the
/// marker is written and synced in a sibling directory, which is then
/// renamed to `dest`. A sibling left by a kill before the rename is refused
/// on the next restore, with its name.
fn create_marked(dest: &Path, backup_dir: &Path, last_sequence: u64) -> Result<()> {
    if dest.exists() && fs::read_dir(dest)?.next().is_some() {
        return Err(Error::InvalidArgument(format!(
            "{} is not empty",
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
    fs::create_dir(&tmp)?;
    {
        let mut f = File::create(tmp.join(RESTORE_MARKER))?;
        writeln!(
            f,
            "restore of {} (last sequence {last_sequence}) in progress",
            backup_dir.display()
        )?;
        f.sync_all()?;
    }
    sync_dir(&tmp)?;
    // Onto an absent or empty `dest`: rename(2) replaces an empty directory.
    fs::rename(&tmp, dest)?;
    sync_dir(&parent)?;
    Ok(())
}

/// Restore the backup in `backup_dir` into `dest` (absent or empty),
/// verifying every file. `dest` opens with `Db::open` only once the restore
/// has finished: until then it holds [`RESTORE_MARKER`] and `Db::open`
/// refuses it.
pub fn restore(backup_dir: &Path, dest: &Path, threads: usize) -> Result<TransferReport> {
    let never = Stop::at(usize::MAX);
    Ok(restore_impl(backup_dir, dest, threads, &never)?.expect("never stops"))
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
    restore_impl(backup_dir, dest, 1, &Stop::at(stop))
}

fn restore_impl(
    backup_dir: &Path,
    dest: &Path,
    threads: usize,
    stop: &Stop,
) -> Result<Option<TransferReport>> {
    let t0 = Instant::now();
    let m = read_manifest(backup_dir)?;
    create_marked(dest, backup_dir, m.last_sequence)?;
    if stop.here() {
        return Ok(None);
    }
    let data = backup_dir.join("data");
    let staged: Vec<(PathBuf, &BackupFile)> =
        m.files.iter().map(|f| (dest.join(&f.name), f)).collect();
    let done = parallel(&staged, threads, |(dst, f)| {
        if stop.stopped() {
            return Ok(false);
        }
        let Some(got) = copy_crc_stoppable(&data.join(&f.name), dst, stop)? else {
            return Ok(false);
        };
        check(f, got)?;
        Ok(!stop.here())
    })?;
    if done.contains(&false) {
        return Ok(None);
    }
    sync_dir(dest)?;
    if stop.here() {
        return Ok(None);
    }
    // Every file is in place and synced: only now may `dest` open.
    fs::remove_file(dest.join(RESTORE_MARKER))?;
    sync_dir(dest)?;
    Ok(Some(TransferReport {
        files: m.files.len(),
        bytes: m.files.iter().map(|f| f.bytes).sum(),
        secs: t0.elapsed().as_secs_f64(),
        pause_secs: 0.0,
        threads,
    }))
}

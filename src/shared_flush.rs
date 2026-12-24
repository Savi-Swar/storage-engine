//! One drive-cache flush shared by many logs, in one process or several.
//!
//! On macOS `fsync` hands a file's data to the drive and returns while the
//! drive may still hold it in its cache. Only `fcntl(F_FULLFSYNC)` asks the
//! drive to empty that cache, and the drive empties all of it, for every
//! file, in about 4 ms on the laptop this was written on. A node with many
//! Raft logs that gives each its own full flush queues those flushes one
//! behind another: 18 logs got 480 to 580 syncs a second between them
//! (`results/tpcc/2026-12-24-laptop-shared-flush/`).
//!
//! [`SharedFlush::sync`] does a plain `fsync` of the log and then waits for
//! one full flush **that started after that `fsync` returned**, whoever
//! makes it. The file at the shared path holds two counters, mapped into
//! every process that opens it:
//!
//! ```text
//! bytes 0..8    started: the number of the last flush begun
//! bytes 8..16   done:    the number of the last flush finished
//! bytes 16..24  the flush number again, written with pwrite (see below)
//! ```
//!
//! A syncer reads `started` (call it `s0`) after its `fsync`, then takes an
//! exclusive `flock` on the file. Flushes only run under that lock, and a
//! flush stores its number in `started` before it begins. So any flush
//! numbered above `s0` began after the syncer's `fsync` returned: if `done`
//! is above `s0` the syncer is covered and returns. Otherwise it runs the
//! next flush itself. Every waiter that queued on the lock meanwhile finds
//! `done` above its own `s0` and returns without a flush.
//!
//! Two details the measurements forced:
//!
//! - `F_FULLFSYNC` on a file with nothing new returns in under a
//!   microsecond without flushing anything. The flusher therefore writes the
//!   flush number at byte 16 first, so the file it flushes is dirty.
//! - A file left by an earlier run, or by a crash in the middle of a flush,
//!   needs no repair: the counters only ever grow, and a syncer is covered
//!   only by a number above the one it read. A file whose `done` is above
//!   its `started` (never written by this code) covers nobody; the next
//!   syncer flushes and sets both.
//!
//! Elsewhere (`fsync` on Linux already reaches stable media for the file it
//! is called on) `sync` is `File::sync_all` and the shared file is unused.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering as AO};

const LEN: u64 = 24;
const MAP: usize = 16;

/// A handle on the shared flush file. Each log opens its own: `flock`
/// excludes other open handles, in this process as in others.
pub struct SharedFlush {
    file: File,
    /// `started` and `done`, in the mapping of the file's first 16 bytes.
    counters: *const [AtomicU64; 2],
    /// Flushes this handle ran, and syncs another handle's flush covered.
    flushed: AtomicU64,
    covered: AtomicU64,
}

// SAFETY: `counters` points into a shared mapping that lives until `drop`,
// and is only read and written through atomics.
unsafe impl Send for SharedFlush {}
unsafe impl Sync for SharedFlush {}

impl Drop for SharedFlush {
    fn drop(&mut self) {
        // SAFETY: the mapping was made by `open` with this address and
        // length, and nothing uses it after this.
        unsafe { libc::munmap(self.counters as *mut libc::c_void, MAP) };
    }
}

/// Holds the exclusive `flock`; gives it back on drop.
struct Locked<'a>(&'a File);

impl<'a> Locked<'a> {
    fn new(f: &'a File) -> io::Result<Locked<'a>> {
        loop {
            // SAFETY: a valid descriptor, owned by `f`.
            if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) } == 0 {
                return Ok(Locked(f));
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }
}

impl Drop for Locked<'_> {
    fn drop(&mut self) {
        // SAFETY: a valid descriptor. A failure leaves the lock to be
        // released when the descriptor closes.
        unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
    }
}

/// `fsync(2)`: on macOS this does not ask the drive to flush its cache.
fn plain_sync(f: &File) -> io::Result<()> {
    loop {
        // SAFETY: a valid descriptor, owned by `f`.
        if unsafe { libc::fsync(f.as_raw_fd()) } == 0 {
            return Ok(());
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

impl SharedFlush {
    /// Open the shared file at `path`, creating it if it is not there.
    /// Every log that should share flushes opens the same path, which must
    /// be on the volume the logs are on.
    pub fn open(path: &Path) -> io::Result<SharedFlush> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        {
            let _l = Locked::new(&file)?;
            if file.metadata()?.len() < LEN {
                file.set_len(LEN)?;
            }
        }
        // SAFETY: a fresh shared mapping of the file's first page, which
        // exists (the file is at least `LEN` bytes); the result is checked.
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                MAP,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if p == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(SharedFlush {
            file,
            counters: p as *const [AtomicU64; 2],
            flushed: AtomicU64::new(0),
            covered: AtomicU64::new(0),
        })
    }

    fn counters(&self) -> &[AtomicU64; 2] {
        // SAFETY: the mapping is page-aligned, 16 bytes long, and lives as
        // long as `self`.
        unsafe { &*self.counters }
    }

    /// Make everything written to `f` so far durable.
    pub fn sync(&self, f: &File) -> io::Result<()> {
        if cfg!(target_vendor = "apple") {
            self.sync_with(|| plain_sync(f), |g| g.sync_all())
                .map(|_| ())
        } else {
            f.sync_all()
        }
    }

    /// The protocol, with the two disk operations passed in: `plain` hands
    /// the caller's data to the drive, `full` flushes the drive's cache
    /// through the shared file. Returns whether this call ran the flush.
    fn sync_with(
        &self,
        plain: impl FnOnce() -> io::Result<()>,
        full: impl FnOnce(&File) -> io::Result<()>,
    ) -> io::Result<bool> {
        plain()?;
        let [started, done] = self.counters();
        let s0 = started.load(AO::SeqCst);
        let _l = Locked::new(&self.file)?;
        let (st, dn) = (started.load(AO::SeqCst), done.load(AO::SeqCst));
        if dn > s0 && dn <= st {
            self.covered.fetch_add(1, AO::Relaxed);
            return Ok(false);
        }
        let n = st.max(dn) + 1;
        // Before the flush begins: a syncer that reads `n` from here on
        // will not take this flush as covering it.
        started.store(n, AO::SeqCst);
        // Make the file dirty, or the flush below does nothing.
        self.file.write_all_at(&n.to_le_bytes(), MAP as u64)?;
        full(&self.file)?;
        done.store(n, AO::SeqCst);
        self.flushed.fetch_add(1, AO::Relaxed);
        Ok(true)
    }

    /// `(flushes this handle ran, syncs another handle's flush covered)`.
    pub fn counts(&self) -> (u64, u64) {
        (
            self.flushed.load(AO::Relaxed),
            self.covered.load(AO::Relaxed),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn numbers(path: &Path) -> (u64, u64, u64) {
        let b = std::fs::read(path).unwrap();
        let n = |i: usize| u64::from_le_bytes(b[i..i + 8].try_into().unwrap());
        (n(0), n(8), n(16))
    }

    /// Alone, every sync runs its own flush, and the file records it: both
    /// counters and the number written to make the file dirty.
    #[test]
    fn a_lone_handle_flushes_on_every_sync() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flush");
        let s = SharedFlush::open(&path).unwrap();
        for i in 1..=5u64 {
            let mut order = Vec::new();
            let ran = s
                .sync_with(
                    || {
                        order.push("plain");
                        Ok(())
                    },
                    |_| Ok(()),
                )
                .unwrap();
            assert!(ran, "nothing else could have covered sync {i}");
            assert_eq!(order, ["plain"]);
            assert_eq!(numbers(&path), (i, i, i));
        }
        assert_eq!(s.counts(), (5, 0));
    }

    /// A flush that another handle started and finished while this
    /// handle's plain sync was still running does not cover it: the flush
    /// may have begun before this handle's data reached the drive. The
    /// handle reads the flush number only after its plain sync returns, so
    /// it runs a flush of its own.
    #[test]
    fn a_flush_that_ran_during_the_plain_sync_covers_nobody() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flush");
        let a = SharedFlush::open(&path).unwrap();
        let b = SharedFlush::open(&path).unwrap();
        let ran = a
            .sync_with(
                || {
                    // A whole sync of the other handle, inside this one's
                    // plain sync.
                    assert!(b.sync_with(|| Ok(()), |_| Ok(())).unwrap());
                    assert_eq!(numbers(&path), (1, 1, 1));
                    Ok(())
                },
                |_| Ok(()),
            )
            .unwrap();
        assert!(
            ran,
            "a flush from before the plain sync returned was taken as cover"
        );
        assert_eq!(numbers(&path), (2, 2, 2));
        assert_eq!((a.counts(), b.counts()), ((1, 0), (1, 0)));

        // Nor does a flush that is in flight when the plain sync returns:
        // it too began before this handle's data was with the drive.
        let c = SharedFlush::open(&path).unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let ran = std::thread::scope(|s| {
            let c = &c;
            let h = s.spawn(move || {
                c.sync_with(
                    || Ok(()),
                    // Flush 3 stays in flight until the other handle's
                    // plain sync has returned.
                    |_| {
                        rx.recv().unwrap();
                        Ok(())
                    },
                )
                .unwrap()
            });
            while numbers(&path).0 < 3 {
                std::thread::yield_now();
            }
            let ran = a
                .sync_with(
                    || {
                        tx.send(()).unwrap();
                        Ok(())
                    },
                    |_| Ok(()),
                )
                .unwrap();
            assert!(h.join().unwrap());
            ran
        });
        assert!(
            ran,
            "a flush in flight when the plain sync returned was taken as cover"
        );
        assert_eq!(numbers(&path), (4, 4, 4));
    }

    /// The flush sees the file dirty: the number is written before `full`
    /// runs, and `started` is ahead of `done` while it runs.
    #[test]
    fn the_flush_number_is_stored_and_written_before_the_flush_runs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flush");
        let s = SharedFlush::open(&path).unwrap();
        s.sync_with(|| Ok(()), |_| Ok(())).unwrap();
        let mut seen = None;
        s.sync_with(
            || Ok(()),
            |_| {
                seen = Some(numbers(&path));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(seen, Some((2, 1, 2)));
    }

    /// A failed plain sync runs no flush; a failed flush leaves `done`
    /// behind, so the next sync flushes again and nobody is covered by the
    /// one that failed.
    #[test]
    fn a_failed_sync_covers_nobody() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flush");
        let (a, b) = (
            SharedFlush::open(&path).unwrap(),
            SharedFlush::open(&path).unwrap(),
        );
        let mut flushed = false;
        let r = a.sync_with(
            || Err(io::Error::other("plain")),
            |_| {
                flushed = true;
                Ok(())
            },
        );
        assert!(r.is_err() && !flushed);
        assert_eq!(numbers(&path), (0, 0, 0));
        assert!(a
            .sync_with(|| Ok(()), |_| Err(io::Error::other("full")))
            .is_err());
        assert_eq!(numbers(&path), (1, 0, 1));
        assert!(b.sync_with(|| Ok(()), |_| Ok(())).unwrap());
        assert_eq!(numbers(&path), (2, 2, 2));
        assert_eq!((a.counts(), b.counts()), ((0, 0), (1, 0)));
    }

    /// Counters left by an earlier run, by a crash in a flush, or never
    /// written by this code (`done` above `started`) cover nobody: the
    /// first sync flushes, and leaves them equal and above both.
    #[test]
    fn counters_found_in_the_file_cover_nobody() {
        for (st, dn) in [(1000u64, 1000u64), (1001, 1000), (5, u64::MAX / 2), (0, 7)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("flush");
            let mut b = Vec::new();
            b.extend_from_slice(&st.to_le_bytes());
            b.extend_from_slice(&dn.to_le_bytes());
            b.extend_from_slice(&[0xff; 8]);
            std::fs::write(&path, &b).unwrap();
            let s = SharedFlush::open(&path).unwrap();
            assert!(
                s.sync_with(|| Ok(()), |_| Ok(())).unwrap(),
                "{st} {dn} covered a sync"
            );
            let n = st.max(dn) + 1;
            assert_eq!(numbers(&path), (n, n, n));
        }
    }

    /// A short file (a crash right after it was created) is extended, not
    /// refused.
    #[test]
    fn a_short_file_is_extended() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flush");
        std::fs::write(&path, [1u8; 3]).unwrap();
        let s = SharedFlush::open(&path).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), LEN);
        assert!(s.sync_with(|| Ok(()), |_| Ok(())).unwrap());
    }

    /// The property the logs rely on, under 12 handles on 12 threads:
    /// whenever a sync returns, a flush that began after that sync's plain
    /// sync finished has completed. Every event takes a tick from one
    /// clock; a flush sleeps so that syncs pile up behind it, and fewer
    /// flushes run than syncs they cover.
    #[test]
    fn every_sync_returns_after_a_flush_that_began_after_its_plain_sync() {
        let dir = tempfile::tempdir().unwrap();
        let path = Arc::new(dir.path().join("flush"));
        let clock = Arc::new(AtomicU64::new(1));
        // Begin tick of the latest flush that has finished.
        let finished = Arc::new(AtomicU64::new(0));
        let (threads, each) = (12u64, if cfg!(miri) { 5 } else { 150 });
        let hs: Vec<_> = (0..threads)
            .map(|_| {
                let (path, clock, finished) = (path.clone(), clock.clone(), finished.clone());
                std::thread::spawn(move || {
                    let s = SharedFlush::open(&path).unwrap();
                    for i in 0..each {
                        // A log does other work between two syncs. Without
                        // a pause the thread that just flushed takes the
                        // lock again before a waiter wakes, and the test
                        // would show one thread flushing alone.
                        std::thread::sleep(std::time::Duration::from_micros(50 + (i % 7) * 40));
                        let mut mine = 0;
                        s.sync_with(
                            || {
                                mine = clock.fetch_add(1, AO::SeqCst);
                                Ok(())
                            },
                            |_| {
                                let began = clock.fetch_add(1, AO::SeqCst);
                                std::thread::sleep(std::time::Duration::from_micros(300));
                                finished.store(began, AO::SeqCst);
                                Ok(())
                            },
                        )
                        .unwrap();
                        let f = finished.load(AO::SeqCst);
                        assert!(
                            f > mine,
                            "returned with the latest finished flush begun at {f}, \
                             before this sync's plain sync at {mine}"
                        );
                    }
                    s.counts()
                })
            })
            .collect();
        let (mut flushed, mut covered) = (0, 0);
        for h in hs {
            let (f, c) = h.join().unwrap();
            flushed += f;
            covered += c;
        }
        assert_eq!(flushed + covered, threads * each);
        assert!(
            covered > flushed,
            "{flushed} flushes for {covered} covered syncs: nothing was shared"
        );
        let (st, dn, at16) = numbers(&path);
        assert_eq!((st, dn, at16), (flushed, flushed, flushed));
    }
}

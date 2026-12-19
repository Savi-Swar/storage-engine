//! The `LOCK` file under process spawns. `rt::lock_file` takes an flock,
//! which belongs to the open file description: a child that another
//! thread forks holds a copy of the descriptor until it execs, so for a
//! moment the lock outlives `close()`. `Db::open` retries a held lock
//! for a short bound before it answers `Locked`.

use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use lsm::{Db, Error, Options};

/// Threads that spawn `/usr/bin/true` until `stop` is set.
fn spawners(n: usize, stop: &Arc<AtomicBool>) -> Vec<std::thread::JoinHandle<()>> {
    (0..n)
        .map(|_| {
            let stop = stop.clone();
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let _ = Command::new("/usr/bin/true")
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .status();
                }
            })
        })
        .collect()
}

/// Before the retry, this Mac saw 1,224 `Locked` in 3,000 opens with four
/// spawning threads, and none with no spawner (main 4d8740a).
#[test]
fn a_reopen_right_after_close_is_not_locked_while_other_threads_spawn_processes() {
    let stop = Arc::new(AtomicBool::new(false));
    let threads = spawners(4, &stop);
    let dir = tempfile::tempdir().unwrap();
    let mut locked = Vec::new();
    for i in 0..300 {
        for step in ["open", "reopen"] {
            match Db::open(dir.path(), Options::small_for_tests()) {
                Ok(db) => {
                    if step == "open" {
                        db.put(format!("k{i}").as_bytes(), b"v").unwrap();
                        db.close().unwrap();
                    }
                }
                Err(e) => locked.push(format!("round {i} {step}: {e:?}")),
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    for t in threads {
        t.join().unwrap();
    }
    assert!(
        locked.is_empty(),
        "{} of 600 opens failed, first {:?}",
        locked.len(),
        locked.first()
    );
}

/// A second handle while the first is open is still refused, after the
/// bound and not long after it.
#[test]
fn a_second_open_while_the_first_is_held_is_locked_once_the_bound_passes() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let t0 = Instant::now();
    let r = Db::open(dir.path(), Options::small_for_tests());
    let took = t0.elapsed();
    assert!(matches!(r, Err(Error::Locked)), "{:?}", r.err());
    assert!(took >= lsm::rt::LOCK_WAIT, "{took:?}");
    assert!(
        took < lsm::rt::LOCK_WAIT + Duration::from_secs(2),
        "{took:?}"
    );
    drop(db);
}

/// A lock released within the bound is taken.
#[test]
fn a_lock_released_within_the_bound_is_taken() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let release = std::thread::spawn(move || {
        std::thread::sleep(lsm::rt::LOCK_WAIT / 4);
        db.close().unwrap();
    });
    let r = Db::open(dir.path(), Options::small_for_tests());
    release.join().unwrap();
    assert!(r.is_ok(), "{:?}", r.err());
}

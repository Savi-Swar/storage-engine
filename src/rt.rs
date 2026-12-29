//! Where the engine and the replicated server meet time, threads, blocking,
//! randomness, file locks and the network: the seams a deterministic
//! simulation drives (`docs/simulation.md`).
//!
//! Each function here is exactly the std call it is named after unless the
//! calling thread has [`Hooks`] installed ([`install`]). Production never
//! installs any, so there the only cost is one thread-local read per call.
//! A simulation installs hooks on the threads it starts; a thread started
//! through [`spawn`] inherits its parent's hooks, so a simulated server's own
//! threads (and its engine's) stay inside the simulation.
//!
//! Callers keep their own units and fallbacks: [`system_time`] returns a
//! `SystemTime`, and each caller converts it exactly as it did before.

use crate::replicated::transport::Inbox;
use crate::replicated::{Request, Response};
use parking_lot::MutexGuard;
use std::cell::RefCell;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvError, RecvTimeoutError, TryRecvError};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};

/// What a simulation supplies in place of the operating system.
pub trait Hooks: Send + Sync {
    /// The simulated monotonic clock.
    fn now(&self) -> Instant;
    /// The simulated wall clock (it may be skewed per node).
    fn system_time(&self) -> SystemTime;
    /// Pass `d` of simulated time on this thread.
    fn sleep(&self, d: Duration);
    /// Block this thread until `ready()` returns true or `timeout` of
    /// simulated time has passed (`None`: no timeout). Returns whether
    /// `ready` returned true. `ready` is called first on this thread; after
    /// that the simulation may call it from whichever of its threads is
    /// running while this one is blocked here, never at the same time as
    /// this thread runs.
    fn wait(&self, timeout: Option<Duration>, ready: &mut dyn FnMut() -> bool) -> bool;
    /// A random number from the simulation's seed.
    fn random_u64(&self) -> u64;
    /// Execution reached the named failpoint. A simulation may crash the
    /// node here, by never returning.
    fn failpoint(&self, name: &str);
    /// Whether the I/O at the named point fails this time. Only a
    /// simulation injects failures.
    fn io_fault(&self, _name: &str) -> bool {
        false
    }
    /// This node stops: its state can no longer be trusted. A simulation
    /// crashes the node here, by never returning; if it returns, the
    /// caller panics.
    fn fail_stop(&self, _why: &str) {}
    /// Start a thread that runs `f` under the simulation's scheduler.
    fn spawn(&self, name: String, f: Box<dyn FnOnce() + Send>) -> io::Result<JoinHandle<()>>;
    /// Wait for a thread started by [`Hooks::spawn`] to finish.
    fn join(&self, h: JoinHandle<()>) -> std::thread::Result<()>;
    /// Take the lock on `path` for this node; false if another live
    /// process (node) holds it. A crashed node's locks are released.
    fn lock_file(&self, path: &Path) -> bool;
    /// The holder of the lock on `path` closed it.
    fn unlock_file(&self, path: &Path);
    /// A replica listens on `addr`: deliver its traffic through `inbox`.
    fn listen(&self, addr: &str, inbox: Inbox);
    /// A Raft frame payload (as [`crate::replicated::transport`] lays it
    /// out) for the replica listening on `to`.
    fn send_raft(&self, to: &str, payload: Vec<u8>);
    /// One client request to the replica at `to` and its response, or an
    /// error after `timeout` (as a socket read timeout would give) or when
    /// nothing listens there (as a refused connection would).
    fn call(&self, to: &str, req: &Request, timeout: Duration) -> io::Result<Response>;
}

thread_local! {
    static HOOKS: RefCell<Option<Arc<dyn Hooks>>> = const { RefCell::new(None) };
}

/// Run this thread under `hooks` from now on.
pub fn install(hooks: Arc<dyn Hooks>) {
    HOOKS.with(|h| *h.borrow_mut() = Some(hooks));
}

/// Run `f` on this thread under `hooks`, then put back the hooks it had.
pub fn with_hooks<R>(hooks: Arc<dyn Hooks>, f: impl FnOnce() -> R) -> R {
    let old = HOOKS.with(|h| h.borrow_mut().replace(hooks));
    struct Restore(Option<Arc<dyn Hooks>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let old = self.0.take();
            HOOKS.with(|h| *h.borrow_mut() = old);
        }
    }
    let _restore = Restore(old);
    f()
}

fn hooks() -> Option<Arc<dyn Hooks>> {
    HOOKS.with(|h| h.borrow().clone())
}

/// Whether this thread runs inside a simulation.
pub fn simulated() -> bool {
    HOOKS.with(|h| h.borrow().is_some())
}

pub fn now() -> Instant {
    HOOKS.with(|h| match &*h.borrow() {
        Some(h) => h.now(),
        None => Instant::now(),
    })
}

/// Lock a mutex that a thread may hold while parked at a seam: one an
/// [`Cv`] waits under, or one held across a wait or a sleep (the engine's
/// writer lock during a write stall). Under a simulation a thread that
/// finds it held blocks in the scheduler, not in the OS, where it would
/// hold the baton and stop the whole run.
pub fn lock<T: ?Sized>(m: &parking_lot::Mutex<T>) -> MutexGuard<'_, T> {
    let Some(h) = hooks() else {
        return m.lock();
    };
    loop {
        if let Some(g) = m.try_lock() {
            return g;
        }
        h.wait(None, &mut || !m.is_locked());
    }
}

/// Spin until `ready()` returns true or `budget` of real time has passed,
/// yielding the core between checks; returns whether `ready()` did. The
/// group-commit handoff waits here before it parks, so a wait that ends
/// soon costs no park and no futex wake.
///
/// Under a simulation this only checks `ready()` once: the simulation
/// schedules every wait itself, and a thread spinning on the real clock
/// would hold the baton and stop the run. There the caller parks as it
/// would without a spin.
pub fn spin_until(budget: Duration, mut ready: impl FnMut() -> bool) -> bool {
    if ready() {
        return true;
    }
    if budget.is_zero() || simulated() {
        return false;
    }
    let t = Instant::now();
    loop {
        yield_core();
        if ready() {
            return true;
        }
        if t.elapsed() >= budget {
            return false;
        }
    }
}

/// Spin-loop hints between checks in [`spin_until_busy`].
const BUSY_PAUSES: u32 = 64;

/// [`spin_until`] without giving up the core: between checks it runs
/// [`BUSY_PAUSES`] spin-loop hints instead of `sched_yield`. For a waiter
/// whose wait is on the critical path. The group-commit leader waits here
/// for the writer lock: a yield hands its core to a follower that is only
/// spinning itself, and the lock can then sit free until the leader runs
/// again (results/fillbench/2026-12-29-leader-spin/).
///
/// Under a simulation this only checks `ready()` once, as [`spin_until`].
pub fn spin_until_busy(budget: Duration, mut ready: impl FnMut() -> bool) -> bool {
    if ready() {
        return true;
    }
    if budget.is_zero() || simulated() {
        return false;
    }
    let t = Instant::now();
    loop {
        for _ in 0..BUSY_PAUSES {
            std::hint::spin_loop();
        }
        if ready() {
            return true;
        }
        if t.elapsed() >= budget {
            return false;
        }
    }
}

/// Give up the core to another runnable thread: the only `sched_yield` in
/// this file, so that tests count every yield a spin makes by the call.
fn yield_core() {
    #[cfg(test)]
    SPIN_YIELDS.with(|c| c.set(c.get() + 1));
    std::thread::yield_now();
}

#[cfg(test)]
thread_local! {
    /// How many times [`yield_core`] has run on this thread, in tests.
    pub(crate) static SPIN_YIELDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// [`lock`], trying the mutex in a [`spin_until_busy`] loop for up to
/// `budget` before it blocks. Returns the guard and whether it was taken
/// without blocking.
pub fn lock_spin<T: ?Sized>(
    m: &parking_lot::Mutex<T>,
    budget: Duration,
) -> (MutexGuard<'_, T>, bool) {
    let mut got = None;
    if spin_until_busy(budget, || {
        got = m.try_lock();
        got.is_some()
    }) {
        if let Some(g) = got {
            return (g, true);
        }
    }
    (lock(m), false)
}

/// Time since `t`, a reading of [`now`]. Under a simulation this is virtual
/// time, where `Instant::elapsed` would read the real clock.
pub fn elapsed(t: Instant) -> Duration {
    now().saturating_duration_since(t)
}

/// Offset added to the operating system's wall clock, in nanoseconds: the
/// harness's clock-skew fault (`rkv --chaos`), so a node can read a host
/// clock stepped forward or back without root. Zero unless set. A
/// simulation's clock does not see it; it skews its own (`sim::world`).
static WALL_SKEW_NS: AtomicI64 = AtomicI64::new(0);

/// Step this process's wall clock (`system_time`) by `ns` from the
/// operating system's, replacing any earlier offset. The monotonic clock
/// (`now`) is not touched.
pub fn set_wall_skew(ns: i64) {
    WALL_SKEW_NS.store(ns, Ordering::SeqCst);
}

/// The offset [`set_wall_skew`] last set.
pub fn wall_skew() -> i64 {
    WALL_SKEW_NS.load(Ordering::SeqCst)
}

pub fn system_time() -> SystemTime {
    HOOKS.with(|h| wall_reading(h.borrow().as_ref().map(|h| h.system_time()), wall_skew()))
}

/// The wall-clock reading `system_time` returns: a hooked clock's own
/// reading untouched (a simulation or test clock never sees the harness's
/// skew), otherwise the operating system's moved by `skew_ns`.
fn wall_reading(hooked: Option<SystemTime>, skew_ns: i64) -> SystemTime {
    match hooked {
        Some(t) => t,
        None => skewed(SystemTime::now(), skew_ns),
    }
}

/// `t` moved by `ns` nanoseconds (negative: earlier). If the platform's
/// `SystemTime` cannot hold the result, `t` unmoved.
fn skewed(t: SystemTime, ns: i64) -> SystemTime {
    let d = Duration::from_nanos(ns.unsigned_abs());
    let moved = if ns >= 0 {
        t.checked_add(d)
    } else {
        t.checked_sub(d)
    };
    moved.unwrap_or(t)
}

pub fn sleep(d: Duration) {
    match hooks() {
        Some(h) => h.sleep(d),
        None => std::thread::sleep(d),
    }
}

fn recv_sim<T>(
    h: &dyn Hooks,
    rx: &Receiver<T>,
    timeout: Option<Duration>,
) -> Option<Result<T, ()>> {
    let mut got = None;
    h.wait(timeout, &mut || match rx.try_recv() {
        Ok(v) => {
            got = Some(Ok(v));
            true
        }
        Err(TryRecvError::Empty) => false,
        Err(TryRecvError::Disconnected) => {
            got = Some(Err(()));
            true
        }
    });
    got
}

/// `rx.recv_timeout(timeout)`.
pub fn recv_timeout<T>(rx: &Receiver<T>, timeout: Duration) -> Result<T, RecvTimeoutError> {
    let Some(h) = hooks() else {
        return rx.recv_timeout(timeout);
    };
    match recv_sim(&*h, rx, Some(timeout)) {
        Some(Ok(v)) => Ok(v),
        Some(Err(())) => Err(RecvTimeoutError::Disconnected),
        None => Err(RecvTimeoutError::Timeout),
    }
}

/// `rx.recv()`.
pub fn recv<T>(rx: &Receiver<T>) -> Result<T, RecvError> {
    let Some(h) = hooks() else {
        return rx.recv();
    };
    match recv_sim(&*h, rx, None) {
        Some(Ok(v)) => Ok(v),
        _ => Err(RecvError),
    }
}

/// `rand::random::<u64>()`.
pub fn random_u64() -> u64 {
    match hooks() {
        Some(h) => h.random_u64(),
        None => rand::random(),
    }
}

/// Report reaching a failpoint to the simulation, if any. (The
/// `RKV_FAILPOINT` abort is the caller's.)
pub fn failpoint(name: &str) {
    if let Some(h) = hooks() {
        h.failpoint(name);
    }
}

/// Whether the I/O at the named point should fail now. Always false
/// outside a simulation.
pub fn io_fault(name: &str) -> bool {
    hooks().is_some_and(|h| h.io_fault(name))
}

/// Stop this node because its state can no longer be trusted. Outside a
/// simulation this panics with `why`, ending the replica's server thread
/// (what the server's stop-on-failure tests check), so it serves nothing
/// more. Under a simulation, the node crashes instead (and restarts from its
/// storage like any crashed node).
pub fn fail_stop(why: &str) -> ! {
    if let Some(h) = hooks() {
        h.fail_stop(why);
    }
    panic!("{why}")
}

/// Start a named thread. Under a simulation the thread inherits this
/// thread's hooks and runs under its scheduler.
pub fn spawn<F>(name: String, f: F) -> io::Result<JoinHandle<()>>
where
    F: FnOnce() + Send + 'static,
{
    match hooks() {
        None => std::thread::Builder::new().name(name).spawn(f),
        Some(h) => {
            let child = h.clone();
            h.spawn(
                name,
                Box::new(move || {
                    install(child);
                    f()
                }),
            )
        }
    }
}

/// `h.join()`.
pub fn join(h: JoinHandle<()>) -> std::thread::Result<()> {
    match hooks() {
        None => h.join(),
        Some(hooks) => hooks.join(h),
    }
}

/// An exclusive lock on a file, held until dropped: `try_lock` on the
/// open file, or under a simulation the simulation's lock, so that a
/// crashed node (whose threads never run again and whose files are never
/// closed) gives it up.
pub struct FileLock {
    _file: File,
    sim: Option<(Arc<dyn Hooks>, PathBuf)>,
}

impl Drop for FileLock {
    fn drop(&mut self) {
        if let Some((h, path)) = &self.sim {
            h.unlock_file(path);
        }
    }
}

/// How long [`lock_file`] keeps trying a lock another descriptor holds
/// before it answers `None`. A child that another thread forks holds a
/// copy of the descriptor (and so the flock) until it execs, so a lock
/// can outlive `close()` by that long; a second live handle is refused
/// after this bound.
pub const LOCK_WAIT: Duration = Duration::from_secs(1);

/// Open (creating if needed) and lock the file at `path`; `None` if
/// another descriptor still holds the lock after [`LOCK_WAIT`]. An error
/// other than "held" is returned as itself.
pub fn lock_file(path: &Path) -> io::Result<Option<FileLock>> {
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(path)?;
    match hooks() {
        None => Ok(
            retry_lock(LOCK_WAIT, || file.try_lock())?.then_some(FileLock {
                _file: file,
                sim: None,
            }),
        ),
        Some(h) => Ok(h.lock_file(path).then(|| FileLock {
            _file: file,
            sim: Some((h, path.to_path_buf())),
        })),
    }
}

/// Call `try_once` until it takes the lock (true), fails with anything
/// but `WouldBlock` (that error), or `bound` has passed (false). Pauses
/// start at 1 ms and double up to 50 ms.
fn retry_lock(
    bound: Duration,
    mut try_once: impl FnMut() -> Result<(), std::fs::TryLockError>,
) -> io::Result<bool> {
    let t0 = Instant::now();
    let mut pause = Duration::from_millis(1);
    loop {
        match try_once() {
            Ok(()) => return Ok(true),
            Err(std::fs::TryLockError::WouldBlock) => {}
            Err(std::fs::TryLockError::Error(e)) => return Err(e),
        }
        let left = bound.saturating_sub(t0.elapsed());
        if left.is_zero() {
            return Ok(false);
        }
        std::thread::sleep(pause.min(left));
        pause = (pause * 2).min(Duration::from_millis(50));
    }
}

/// Under a simulation, register `addr`'s inbox and return true; otherwise
/// return false (the caller listens on its socket).
pub fn listen(addr: &str, inbox: Inbox) -> bool {
    match hooks() {
        Some(h) => {
            h.listen(addr, inbox);
            true
        }
        None => false,
    }
}

/// Under a simulation, hand `payload` to it and return true.
pub fn send_raft(to: &str, payload: Vec<u8>) -> bool {
    match hooks() {
        Some(h) => {
            h.send_raft(to, payload);
            true
        }
        None => false,
    }
}

/// Under a simulation, send `req` to `to` through it and wait for the
/// response; `None` otherwise (the caller uses its socket).
pub fn call(to: &str, req: &Request, timeout: Duration) -> Option<io::Result<Response>> {
    hooks().map(|h| h.call(to, req, timeout))
}

/// A condition variable for `parking_lot` mutexes whose waits the
/// simulation can schedule: `parking_lot::Condvar` plus a count of
/// notifications. Waits may wake spuriously, as with any condition
/// variable, so callers re-check their condition in a loop.
#[derive(Default)]
pub struct Cv {
    cv: parking_lot::Condvar,
    notified: AtomicU64,
}

impl Cv {
    pub const fn new() -> Cv {
        Cv {
            cv: parking_lot::Condvar::new(),
            notified: AtomicU64::new(0),
        }
    }

    pub fn wait<T: ?Sized>(&self, g: &mut MutexGuard<'_, T>) {
        match hooks() {
            None => self.cv.wait(g),
            Some(h) => {
                self.wait_sim(&*h, g, None);
            }
        }
    }

    /// Wait at most `d`. Returns whether the wait timed out.
    pub fn wait_for<T: ?Sized>(&self, g: &mut MutexGuard<'_, T>, d: Duration) -> bool {
        match hooks() {
            None => self.cv.wait_for(g, d).timed_out(),
            Some(h) => !self.wait_sim(&*h, g, Some(d)),
        }
    }

    fn wait_sim<T: ?Sized>(
        &self,
        h: &dyn Hooks,
        g: &mut MutexGuard<'_, T>,
        d: Option<Duration>,
    ) -> bool {
        // The caller checked its condition under the mutex and is about to
        // wait. Real threads can be preempted here, before the wait
        // registers, and a notifier that does not hold the mutex then
        // notifies nobody. The scheduler may run other threads at this
        // point (still holding the mutex, so its other users block in
        // `rt::lock`), which puts that lost wakeup within reach.
        h.wait(None, &mut || true);
        // A notification after this read is seen.
        let seen = self.notified.load(Ordering::SeqCst);
        let m: *const parking_lot::Mutex<T> = MutexGuard::mutex(g);
        MutexGuard::unlocked(g, || {
            let woke = h.wait(d, &mut || self.notified.load(Ordering::SeqCst) != seen);
            // `unlocked` takes the mutex back when this returns, in the OS.
            // Another simulated thread may hold it while parked at a seam,
            // so first wait here until it is free; nothing else runs
            // between this check and that lock.
            // SAFETY: the mutex outlives the guard borrowed for this call.
            let m = unsafe { &*m };
            while m.is_locked() {
                if !h.wait(None, &mut || !m.is_locked()) {
                    break;
                }
            }
            woke
        })
    }

    pub fn notify_all(&self) {
        self.notified.fetch_add(1, Ordering::SeqCst);
        self.cv.notify_all();
    }

    pub fn notify_one(&self) {
        self.notified.fetch_add(1, Ordering::SeqCst);
        self.cv.notify_one();
    }
}

/// A wall clock a test sets, for pinning the units each caller derives from
/// it. Only `system_time` and `now` are meant to be called.
#[cfg(test)]
pub(crate) struct WallClock(pub std::sync::atomic::AtomicI64);

#[cfg(test)]
impl WallClock {
    /// Run `f` on a fresh thread whose wall clock reads `ns` nanoseconds
    /// from the epoch (negative: before it) until `f` moves it with
    /// [`WallClock::set`].
    pub(crate) fn run<R: Send + 'static>(
        ns: i64,
        f: impl FnOnce(&WallClock) -> R + Send + 'static,
    ) -> R {
        std::thread::spawn(move || {
            let c = Arc::new(WallClock(std::sync::atomic::AtomicI64::new(ns)));
            install(c.clone());
            f(&c)
        })
        .join()
        .unwrap()
    }

    pub(crate) fn set(&self, ns: i64) {
        self.0.store(ns, std::sync::atomic::Ordering::SeqCst);
    }
}

#[cfg(test)]
impl Hooks for WallClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
    fn system_time(&self) -> SystemTime {
        let ns = self.0.load(std::sync::atomic::Ordering::SeqCst);
        let d = Duration::from_nanos(ns.unsigned_abs());
        if ns >= 0 {
            SystemTime::UNIX_EPOCH + d
        } else {
            SystemTime::UNIX_EPOCH - d
        }
    }
    fn sleep(&self, _: Duration) {
        unreachable!("the wall-clock fake does not sleep")
    }
    fn wait(&self, _: Option<Duration>, _: &mut dyn FnMut() -> bool) -> bool {
        unreachable!("the wall-clock fake does not wait")
    }
    fn random_u64(&self) -> u64 {
        unreachable!()
    }
    fn failpoint(&self, _: &str) {}
    fn spawn(&self, _: String, _: Box<dyn FnOnce() + Send>) -> io::Result<JoinHandle<()>> {
        unreachable!()
    }
    fn join(&self, _: JoinHandle<()>) -> std::thread::Result<()> {
        unreachable!()
    }
    fn lock_file(&self, _: &Path) -> bool {
        unreachable!()
    }
    fn unlock_file(&self, _: &Path) {
        unreachable!()
    }
    fn listen(&self, _: &str, _: Inbox) {
        unreachable!()
    }
    fn send_raft(&self, _: &str, _: Vec<u8>) {
        unreachable!()
    }
    fn call(&self, _: &str, _: &Request, _: Duration) -> io::Result<Response> {
        unreachable!()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::sync::Mutex;

    /// The group-commit leader's wait for the writer lock never yields its
    /// core (a yield hands it to a follower that is only spinning), and it
    /// says whether the lock came within the budget or by blocking.
    #[test]
    fn lock_spin_waits_busy_and_reports_how_it_got_the_lock() {
        let m = Arc::new(parking_lot::Mutex::new(0u32));
        // Free: taken at once.
        let y0 = SPIN_YIELDS.with(|c| c.get());
        let (g, spun) = lock_spin(&m, Duration::from_millis(50));
        assert!(spun);
        drop(g);
        // Released inside the budget: taken by the spin, with no yield.
        let held = m.lock();
        let (tx, rx) = mpsc::channel();
        let m2 = m.clone();
        let t = std::thread::spawn(move || {
            let y = SPIN_YIELDS.with(|c| c.get());
            let (g, spun) = lock_spin(&m2, Duration::from_secs(30));
            tx.send((spun, SPIN_YIELDS.with(|c| c.get()) - y)).unwrap();
            drop(g);
        });
        std::thread::sleep(Duration::from_millis(20));
        drop(held);
        let (spun, yields) = rx.recv().unwrap();
        t.join().unwrap();
        assert!(spun, "a lock freed inside the budget is taken by the spin");
        assert_eq!(yields, 0, "the leader's lock wait yielded {yields} times");
        // Held past the budget: taken by blocking.
        let held = m.lock();
        let m3 = m.clone();
        let t = std::thread::spawn(move || lock_spin(&m3, Duration::from_millis(5)).1);
        std::thread::sleep(Duration::from_millis(100));
        drop(held);
        assert!(
            !t.join().unwrap(),
            "a lock held past the budget is taken by blocking"
        );
        assert_eq!(SPIN_YIELDS.with(|c| c.get()), y0);
    }

    /// Every yield in this file goes through `yield_core`, which counts it:
    /// a `yield_now` anywhere else would be a yield the tests above miss.
    #[test]
    fn the_only_yield_in_rt_is_the_counting_one() {
        let src = include_str!("rt.rs");
        let call = ["thread", "::", "yield_now()"].concat();
        assert_eq!(
            src.matches(&call).count(),
            1,
            "rt.rs must yield only in yield_core"
        );
        let helper = &src[src.find("fn yield_core()").unwrap()..];
        let body = &helper[..helper.find("\n}\n").unwrap()];
        assert!(body.contains(&call), "the one yield is not in yield_core");
    }

    /// Under a simulation the busy spin checks once and falls through, as
    /// `spin_until` does: the simulation schedules every wait itself.
    #[test]
    fn under_a_simulation_both_spins_check_once() {
        let f = fake();
        std::thread::spawn(move || {
            install(f);
            assert!(simulated());
            for busy in [true, false] {
                let mut calls = 0;
                let ready = || {
                    calls += 1;
                    false
                };
                let got = if busy {
                    spin_until_busy(Duration::from_secs(30), ready)
                } else {
                    spin_until(Duration::from_secs(30), ready)
                };
                assert!(!got);
                assert_eq!(calls, 1, "busy={busy}: ready() was called {calls} times");
            }
        })
        .join()
        .unwrap();
    }

    /// A follower's wait still yields between checks: it is not on the
    /// critical path, and the core it gives up is one a writer can use.
    #[test]
    fn a_follower_spin_yields_between_checks() {
        let y = SPIN_YIELDS.with(|c| c.get());
        let t = Instant::now();
        let ready = spin_until(Duration::from_millis(5), || {
            t.elapsed() >= Duration::from_millis(2)
        });
        assert!(ready);
        assert!(
            SPIN_YIELDS.with(|c| c.get()) > y,
            "the follower spin never yielded"
        );
        let y = SPIN_YIELDS.with(|c| c.get());
        assert!(!spin_until_busy(Duration::from_millis(2), || false));
        assert_eq!(SPIN_YIELDS.with(|c| c.get()), y, "a busy spin yielded");
    }

    /// The harness's skew moves only the operating system's clock: a
    /// hooked clock (a simulation's, a test's) reads exactly what the hook
    /// says, whatever the offset.
    #[test]
    fn a_hooked_wall_clock_never_sees_the_skew() {
        let t = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        for skew in [0, 5_000_000_000, -600_000_000_000, i64::MAX, i64::MIN] {
            assert_eq!(wall_reading(Some(t), skew), t, "skew {skew}");
        }
        // Unhooked, the offset applies (no global state touched here).
        let before = SystemTime::now();
        let back = wall_reading(None, -600_000_000_000);
        let moved = before.duration_since(back).unwrap();
        assert!(moved >= Duration::from_secs(599), "{moved:?}");
    }

    #[test]
    fn a_skewed_wall_clock_moves_by_the_offset_either_way() {
        let t = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        assert_eq!(skewed(t, 0), t);
        assert_eq!(skewed(t, 2_000_000_000), t + Duration::from_secs(2));
        assert_eq!(skewed(t, -600_000_000_000), t - Duration::from_secs(600));
        // Behind the epoch is a reading like any other; callers that need
        // time since the epoch take their own fallback for it.
        assert_eq!(
            skewed(SystemTime::UNIX_EPOCH, -1),
            SystemTime::UNIX_EPOCH - Duration::from_nanos(1)
        );
    }

    /// A clock that only moves when asked to, and a log of the hooks used.
    struct Fake {
        base: Instant,
        t: AtomicU64,
        log: Mutex<Vec<String>>,
    }

    impl Hooks for Fake {
        fn now(&self) -> Instant {
            self.base + Duration::from_nanos(self.t.load(Ordering::SeqCst))
        }
        fn system_time(&self) -> SystemTime {
            SystemTime::UNIX_EPOCH + Duration::from_nanos(self.t.load(Ordering::SeqCst))
        }
        fn sleep(&self, d: Duration) {
            self.t.fetch_add(d.as_nanos() as u64, Ordering::SeqCst);
        }
        fn wait(&self, timeout: Option<Duration>, ready: &mut dyn FnMut() -> bool) -> bool {
            if ready() {
                return true;
            }
            self.sleep(timeout.expect("the fake cannot wait forever"));
            ready()
        }
        fn random_u64(&self) -> u64 {
            42
        }
        fn failpoint(&self, name: &str) {
            self.log.lock().unwrap().push(format!("failpoint {name}"));
        }
        fn spawn(&self, name: String, f: Box<dyn FnOnce() + Send>) -> io::Result<JoinHandle<()>> {
            self.log.lock().unwrap().push(format!("spawn {name}"));
            std::thread::Builder::new().name(name).spawn(f)
        }
        fn join(&self, h: JoinHandle<()>) -> std::thread::Result<()> {
            self.log.lock().unwrap().push("join".into());
            h.join()
        }
        fn lock_file(&self, path: &Path) -> bool {
            assert!(path.ends_with("LOCK"));
            self.log.lock().unwrap().push("lock".into());
            true
        }
        fn unlock_file(&self, path: &Path) {
            assert!(path.ends_with("LOCK"));
            self.log.lock().unwrap().push("unlock".into());
        }
        fn listen(&self, addr: &str, _inbox: Inbox) {
            self.log.lock().unwrap().push(format!("listen {addr}"));
        }
        fn send_raft(&self, to: &str, payload: Vec<u8>) {
            self.log
                .lock()
                .unwrap()
                .push(format!("send {to} {}", payload.len()));
        }
        fn call(&self, to: &str, _req: &Request, _timeout: Duration) -> io::Result<Response> {
            self.log.lock().unwrap().push(format!("call {to}"));
            Err(io::ErrorKind::ConnectionRefused.into())
        }
    }

    fn fake() -> Arc<Fake> {
        Arc::new(Fake {
            base: Instant::now(),
            t: AtomicU64::new(0),
            log: Mutex::new(Vec::new()),
        })
    }

    #[test]
    fn without_hooks_every_call_is_the_std_call() {
        assert!(!simulated());
        let t0 = now();
        sleep(Duration::from_millis(2));
        assert!(now() - t0 >= Duration::from_millis(2));
        let (tx, rx) = mpsc::channel::<u8>();
        assert_eq!(
            recv_timeout(&rx, Duration::from_millis(1)),
            Err(RecvTimeoutError::Timeout)
        );
        tx.send(7).unwrap();
        assert_eq!(recv_timeout(&rx, Duration::from_millis(1)), Ok(7));
        tx.send(8).unwrap();
        assert_eq!(recv(&rx), Ok(8));
        drop(tx);
        assert_eq!(
            recv_timeout(&rx, Duration::from_millis(1)),
            Err(RecvTimeoutError::Disconnected)
        );
        assert_eq!(recv(&rx), Err(RecvError));
        assert!(!send_raft("a", vec![1]));
        let req = Request {
            id: 1,
            kind: crate::replicated::RequestKind::Get { key: vec![] },
            session: None,
        };
        assert!(call("a", &req, Duration::from_millis(1)).is_none());
        let h = spawn("rt-plain".into(), || {
            assert!(!simulated());
        })
        .unwrap();
        join(h).unwrap();
        let cv = Cv::new();
        let m = parking_lot::Mutex::new(());
        assert!(cv.wait_for(&mut m.lock(), Duration::from_millis(1)));
        cv.notify_all();
    }

    #[test]
    fn with_hooks_time_waits_and_threads_go_through_them() {
        let f = fake();
        std::thread::spawn({
            let f = f.clone();
            move || {
                install(f.clone());
                assert!(simulated());
                let t0 = now();
                // Simulated time: no real sleeping, the clock just moves.
                sleep(Duration::from_secs(3600));
                assert_eq!(now() - t0, Duration::from_secs(3600));
                assert_eq!(
                    system_time(),
                    SystemTime::UNIX_EPOCH + Duration::from_secs(3600)
                );
                let (tx, rx) = mpsc::channel::<u8>();
                assert_eq!(
                    recv_timeout(&rx, Duration::from_secs(5)),
                    Err(RecvTimeoutError::Timeout)
                );
                assert_eq!(now() - t0, Duration::from_secs(3605));
                tx.send(9).unwrap();
                assert_eq!(recv_timeout(&rx, Duration::from_secs(5)), Ok(9));
                assert_eq!(random_u64(), 42);
                failpoint("x");
                assert!(send_raft("n2", vec![1, 2, 3]));
                // A child thread inherits the hooks.
                let h = spawn("child".into(), || {
                    assert!(simulated());
                    assert_eq!(random_u64(), 42);
                })
                .unwrap();
                join(h).unwrap();
                // A condition variable wait passes simulated time.
                let cv = Cv::new();
                let m = parking_lot::Mutex::new(());
                assert!(cv.wait_for(&mut m.lock(), Duration::from_secs(1)));
                assert_eq!(now() - t0, Duration::from_secs(3606));
                let dir = tempfile::tempdir().unwrap();
                let lock = lock_file(&dir.path().join("LOCK")).unwrap();
                assert!(lock.is_some());
                drop(lock);
            }
        })
        .join()
        .unwrap();
        assert_eq!(
            *f.log.lock().unwrap(),
            vec![
                "failpoint x",
                "send n2 3",
                "spawn child",
                "join",
                "lock",
                "unlock"
            ]
        );
    }

    #[test]
    fn a_lock_error_other_than_held_is_returned_as_itself_at_once() {
        let mut calls = 0;
        let r = retry_lock(Duration::from_secs(5), || {
            calls += 1;
            Err(std::fs::TryLockError::Error(io::Error::new(
                io::ErrorKind::Unsupported,
                "no locks here",
            )))
        });
        let e = r.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::Unsupported);
        assert_eq!(e.to_string(), "no locks here");
        assert_eq!(calls, 1);
    }

    #[test]
    fn a_held_lock_is_retried_until_it_is_taken_or_the_bound_passes() {
        let mut calls = 0;
        let r = retry_lock(Duration::from_secs(5), || {
            calls += 1;
            if calls < 3 {
                Err(std::fs::TryLockError::WouldBlock)
            } else {
                Ok(())
            }
        });
        assert!(r.unwrap());
        assert_eq!(calls, 3);
        let bound = Duration::from_millis(40);
        let t0 = Instant::now();
        let r = retry_lock(bound, || Err(std::fs::TryLockError::WouldBlock));
        assert!(!r.unwrap());
        assert!(t0.elapsed() >= bound, "{:?}", t0.elapsed());
    }

    #[test]
    fn without_hooks_a_second_file_lock_fails_until_the_first_drops() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("LOCK");
        let a = lock_file(&p).unwrap();
        assert!(a.is_some());
        assert!(lock_file(&p).unwrap().is_none());
        drop(a);
        assert!(lock_file(&p).unwrap().is_some());
    }

    #[test]
    fn with_hooks_restores_the_previous_hooks() {
        let f = fake();
        assert!(!simulated());
        let r = with_hooks(f.clone(), || {
            assert!(simulated());
            random_u64()
        });
        assert_eq!(r, 42);
        assert!(!simulated());
    }
}

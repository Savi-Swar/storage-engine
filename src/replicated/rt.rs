//! Where the replicated server meets time, threads, randomness and the
//! network: the seams a deterministic simulation drives.
//!
//! Each function here is exactly the std call it is named after unless the
//! calling thread has [`Hooks`] installed ([`install`]). Production never
//! installs any, so there the only cost is one thread-local read per call.
//! A simulation installs hooks on the threads it starts; a thread started
//! through [`spawn`] inherits its parent's hooks, so a simulated server's own
//! threads stay inside the simulation.
//!
//! Callers keep their own units and fallbacks: [`system_time`] returns a
//! `SystemTime`, and each caller converts it exactly as it did before.

use super::transport::Inbox;
use std::cell::RefCell;
use std::io;
use std::sync::mpsc::{Receiver, RecvTimeoutError, TryRecvError};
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
    /// simulated time has passed; `ready` is called first and then whenever
    /// something may have changed. Returns whether `ready` returned true.
    fn wait(&self, timeout: Duration, ready: &mut dyn FnMut() -> bool) -> bool;
    /// A random number from the simulation's seed.
    fn random_u64(&self) -> u64;
    /// Execution reached the named failpoint. A simulation may crash the
    /// node here, by never returning.
    fn failpoint(&self, name: &str);
    /// Start a thread that runs `f` under the simulation's scheduler.
    fn spawn(&self, name: String, f: Box<dyn FnOnce() + Send>) -> io::Result<JoinHandle<()>>;
    /// A replica listens on `addr`: deliver its traffic through `inbox`.
    fn listen(&self, addr: &str, inbox: Inbox);
    /// A Raft frame payload (as [`super::transport`] lays it out) for the
    /// replica listening on `to`.
    fn send_raft(&self, to: &str, payload: Vec<u8>);
}

thread_local! {
    static HOOKS: RefCell<Option<Arc<dyn Hooks>>> = const { RefCell::new(None) };
}

/// Run this thread under `hooks` from now on.
pub fn install(hooks: Arc<dyn Hooks>) {
    HOOKS.with(|h| *h.borrow_mut() = Some(hooks));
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

pub fn system_time() -> SystemTime {
    HOOKS.with(|h| match &*h.borrow() {
        Some(h) => h.system_time(),
        None => SystemTime::now(),
    })
}

pub fn sleep(d: Duration) {
    match hooks() {
        Some(h) => h.sleep(d),
        None => std::thread::sleep(d),
    }
}

/// `rx.recv_timeout(timeout)`.
pub fn recv_timeout<T>(rx: &Receiver<T>, timeout: Duration) -> Result<T, RecvTimeoutError> {
    let Some(h) = hooks() else {
        return rx.recv_timeout(timeout);
    };
    let mut got = None;
    h.wait(timeout, &mut || match rx.try_recv() {
        Ok(v) => {
            got = Some(Ok(v));
            true
        }
        Err(TryRecvError::Empty) => false,
        Err(TryRecvError::Disconnected) => {
            got = Some(Err(RecvTimeoutError::Disconnected));
            true
        }
    });
    got.unwrap_or(Err(RecvTimeoutError::Timeout))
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
    fn wait(&self, _: Duration, _: &mut dyn FnMut() -> bool) -> bool {
        unreachable!("the wall-clock fake does not wait")
    }
    fn random_u64(&self) -> u64 {
        unreachable!()
    }
    fn failpoint(&self, _: &str) {}
    fn spawn(&self, _: String, _: Box<dyn FnOnce() + Send>) -> io::Result<JoinHandle<()>> {
        unreachable!()
    }
    fn listen(&self, _: &str, _: Inbox) {
        unreachable!()
    }
    fn send_raft(&self, _: &str, _: Vec<u8>) {
        unreachable!()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc;
    use std::sync::Mutex;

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
        fn wait(&self, timeout: Duration, ready: &mut dyn FnMut() -> bool) -> bool {
            if ready() {
                return true;
            }
            self.sleep(timeout);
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
        fn listen(&self, addr: &str, _inbox: Inbox) {
            self.log.lock().unwrap().push(format!("listen {addr}"));
        }
        fn send_raft(&self, to: &str, payload: Vec<u8>) {
            self.log
                .lock()
                .unwrap()
                .push(format!("send {to} {}", payload.len()));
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
        drop(tx);
        assert_eq!(
            recv_timeout(&rx, Duration::from_millis(1)),
            Err(RecvTimeoutError::Disconnected)
        );
        assert!(!send_raft("a", vec![1]));
        let name = spawn("rt-plain".into(), || {
            assert!(!simulated());
        })
        .unwrap();
        name.join().unwrap();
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
                spawn("child".into(), || {
                    assert!(simulated());
                    assert_eq!(random_u64(), 42);
                })
                .unwrap()
                .join()
                .unwrap();
            }
        })
        .join()
        .unwrap();
        assert_eq!(
            *f.log.lock().unwrap(),
            vec!["failpoint x", "send n2 3", "spawn child"]
        );
    }
}

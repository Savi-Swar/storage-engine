//! The harness's clock-skew fault moves this process's wall clock and
//! nothing else. Its own test binary, so no other test runs in a process
//! with a skewed clock.

use lsm::rt;
use std::time::{Duration, SystemTime};

#[test]
fn a_wall_skew_moves_system_time_and_not_the_monotonic_clock() {
    let ahead = |a: SystemTime, b: SystemTime| a.duration_since(b).unwrap_or_default();
    assert_eq!(rt::wall_skew(), 0);
    let before = rt::system_time();
    rt::set_wall_skew(-600_000_000_000);
    let back = rt::system_time();
    // Ten minutes back, give or take the time between the two readings.
    let moved = ahead(before, back);
    assert!(
        moved >= Duration::from_secs(599) && moved <= Duration::from_secs(601),
        "{moved:?}"
    );
    // The monotonic clock keeps running forward.
    let m = rt::now();
    rt::set_wall_skew(3_000_000_000);
    assert!(rt::now() >= m);
    let fwd = ahead(rt::system_time(), SystemTime::now());
    assert!(fwd >= Duration::from_millis(2_900), "{fwd:?}");
    // A later setting replaces the earlier one.
    rt::set_wall_skew(0);
    let d =
        ahead(rt::system_time(), SystemTime::now()) + ahead(SystemTime::now(), rt::system_time());
    assert!(d < Duration::from_secs(1), "{d:?}");
}

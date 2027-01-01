//! Where a random fill's memory goes, on one timeline. Measurement only: it
//! uses the engine through its public API and changes nothing in it.
//!
//! Usage: memgrowth DIR RECORDS VALUE_BYTES MAX_OPEN_FILES
//!
//! A counting allocator splits live heap bytes by allocation size:
//!   small (< 2 KiB)     memtable nodes
//!   block (2 to 16 KiB) data blocks: the block cache and iterators
//!   large (>= 16 KiB)   every open table's index and filter, write buffers
//! `dead` counts descriptors of files already deleted, and their bytes.
use lsm::{Db, Options, SyncPolicy};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

static LIVE: [AtomicI64; 3] = [const { AtomicI64::new(0) }; 3];
struct Counting;
fn class(n: usize) -> usize {
    (n >= 2048) as usize + (n >= 16384) as usize
}
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LIVE[class(l.size())].fetch_add(l.size() as i64, Relaxed);
        System.alloc(l)
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        LIVE[class(l.size())].fetch_add(l.size() as i64, Relaxed);
        System.alloc_zeroed(l)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE[class(l.size())].fetch_sub(l.size() as i64, Relaxed);
        System.dealloc(p, l)
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        LIVE[class(l.size())].fetch_sub(l.size() as i64, Relaxed);
        LIVE[class(n)].fetch_add(n as i64, Relaxed);
        System.realloc(p, l, n)
    }
}
#[global_allocator]
static A: Counting = Counting;

#[cfg(target_os = "linux")]
fn resident() -> u64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap();
    let l = s.lines().find(|l| l.starts_with("RssAnon:")).unwrap();
    l.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() * 1024
}
#[cfg(target_os = "macos")]
fn resident() -> u64 {
    unsafe {
        let mut r: libc::rusage_info_v4 = std::mem::zeroed();
        let p = &mut r as *mut _ as *mut libc::rusage_info_t;
        assert_eq!(libc::proc_pid_rusage(libc::getpid(), 4, p), 0);
        r.ri_phys_footprint
    }
}
fn dead_files() -> (u64, u64) {
    let (mut n, mut b) = (0, 0);
    for fd in 3..8192 {
        unsafe {
            let mut s: libc::stat = std::mem::zeroed();
            if libc::fstat(fd, &mut s) == 0
                && s.st_mode & libc::S_IFMT == libc::S_IFREG
                && s.st_nlink == 0
            {
                n += 1;
                b += s.st_size as u64;
            }
        }
    }
    (n, b)
}
fn mib(x: u64) -> f64 {
    x as f64 / 1048576.0
}
/// A bijection on u64, so random order with every key once.
fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}
fn key(i: u64) -> String {
    format!("user{:016x}", mix(i))
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (dir, n, v, open) = (
        &a[1],
        a[2].parse::<u64>().unwrap(),
        a[3].parse::<usize>().unwrap(),
        a[4].parse().unwrap(),
    );
    let opts = Options {
        max_open_files: open,
        sync: SyncPolicy::Never,
        ..Options::default()
    };
    let db = Db::open(dir, opts).unwrap();
    let (done, next, stop) = (AtomicU64::new(0), AtomicU64::new(0), AtomicBool::new(false));
    let phase = AtomicU64::new(0);
    let t0 = Instant::now();
    println!("phase\tsecs\trecords\tresident\tlive\tsmall\tblock\tlarge\tcache_used\tunflushed\tL0\tlive_tables\topen_tables\tdead_open\tdead_disk\tcompactions");
    let line = || {
        let s = db.stats();
        let l: Vec<u64> = LIVE.iter().map(|x| x.load(Relaxed).max(0) as u64).collect();
        let open: usize = db.table_cache_stats().entries.iter().sum();
        let cache: usize = db.block_cache_stats().usage.iter().sum();
        let (dn, db_) = dead_files();
        let d = done.load(Relaxed);
        println!(
            "{}\t{:.0}\t{d}\t{:.0}\t{:.0}\t{:.0}\t{:.0}\t{:.0}\t{:.0}\t{:.0}\t{}\t{}\t{open}\t{dn}\t{:.0}\t{}",
            ["load", "settle", "read"][phase.load(Relaxed) as usize],
            t0.elapsed().as_secs_f64(),
            mib(resident()), mib(l.iter().sum()), mib(l[0]), mib(l[1]), mib(l[2]), mib(cache as u64),
            mib((d * (v as u64 + 20)).saturating_sub(s.flush_bytes)),
            s.levels[0].0,
            s.levels.iter().map(|x| x.0).sum::<usize>(),
            mib(db_), s.compactions,
        );
    };
    std::thread::scope(|sc| {
        sc.spawn(|| {
            while !stop.load(Relaxed) {
                line();
                std::thread::sleep(Duration::from_secs(1));
            }
        });
        let w: Vec<_> = (0..8)
            .map(|_| {
                sc.spawn(|| loop {
                    let i = next.fetch_add(256, Relaxed);
                    if i >= n {
                        break;
                    }
                    for j in i..(i + 256).min(n) {
                        let mut val = vec![0u8; v];
                        let mut r = j;
                        for c in val.chunks_mut(8) {
                            r = mix(r);
                            c.copy_from_slice(&r.to_le_bytes()[..c.len()]);
                        }
                        db.put(key(j).as_bytes(), &val).unwrap();
                        done.fetch_add(1, Relaxed);
                    }
                })
            })
            .collect();
        for h in w {
            h.join().unwrap();
        }
        phase.store(1, Relaxed);
        db.compact_all().unwrap();
        phase.store(2, Relaxed);
        let mut rows = 0u64;
        let mut it = db.scan(None, None).unwrap();
        while let Some(x) = it.next() {
            x.unwrap();
            rows += 1;
        }
        assert_eq!(rows, n);
        stop.store(true, Relaxed);
    });
    line();
}

//! Memtable insert micro-benchmark: what one insert costs this engine's
//! memtable with keys in order and with random keys, measured alone.
//!
//! The fill benchmark (src/bin/ycsb.rs) found that random keys add about
//! 2 µs to each write's time in the serial part of this engine's write
//! path, where the group's leader inserts every record of its group into
//! the memtable (results/fillbench/2026-12-14-gap-split/outcome.md). This
//! measures the insert on its own, with the fill's keys, values and
//! memtable size, to see how much of that 2 µs it is and which part of it.
//!
//! Each round fills fresh memtables to the fill's memtable size, one per
//! arm, and times the whole fill:
//! - `seq`: the fillseq keys, ascending.
//! - `rand`: the fillrandom keys (hashed ids), in id order.
//! - `alloc`: the same allocations an insert makes (the internal key, a
//!   copy of the key, a copy of the value, a node-sized block) with no
//!   skiplist, kept alive like the memtable keeps its nodes. A stand-in:
//!   the memtable's node type is private.
//!
//! After `seq` and `rand`, every inserted key is looked up again on the
//! full table in the same order (`MemIter::seek`, the insert's own search
//! with no predecessors kept): the search alone, at full size.
//!
//! Odd rounds run the arms seq, rand, alloc; even rounds alloc, rand, seq.
//! One JSON line per round and arm goes to `--json`.

use clap::Parser;
use lsm::key::{make_internal_key, Kind};
use lsm::memtable::MemTable;
use serde_json::json;
use std::hint::black_box;
use std::io::Write;
use std::sync::atomic::AtomicPtr;
use std::sync::Arc;
use std::time::Instant;

#[derive(Parser, Debug)]
struct Args {
    /// Rounds; each fills one memtable per arm.
    #[arg(long, default_value_t = 10)]
    rounds: u32,
    /// Memtable size in MiB (the fill's default).
    #[arg(long, default_value_t = 64)]
    memtable_mib: usize,
    /// Value size in bytes (the fill's).
    #[arg(long, default_value_t = 100)]
    value_size: usize,
    /// File for the JSON lines.
    #[arg(long)]
    json: std::path::PathBuf,
}

/// FNV-1a over the 8 little-endian bytes of x: ycsb.rs's `fnv64`.
fn fnv64(mut x: u64) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for _ in 0..8 {
        h ^= x & 0xff;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
        x >>= 8;
    }
    h
}

const HEX: &[u8; 16] = b"0123456789abcdef";

/// The fillrandom key for an id: ycsb.rs's `make_key`.
fn make_key(id: u64) -> [u8; 20] {
    let mut k = *b"user0000000000000000";
    let h = fnv64(id);
    for i in 0..16 {
        k[4 + i] = HEX[((h >> (60 - 4 * i)) & 0xf) as usize];
    }
    k
}

/// The fillseq key for an id: ycsb.rs's `make_seq_key`.
fn make_seq_key(id: u64) -> [u8; 20] {
    let mut k = *b"user0000000000000000";
    for i in 0..16 {
        k[4 + i] = HEX[((id >> (60 - 4 * i)) & 0xf) as usize];
    }
    k
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Arm {
    Seq,
    Rand,
    Alloc,
}

impl Arm {
    fn name(self) -> &'static str {
        match self {
            Arm::Seq => "seq",
            Arm::Rand => "rand",
            Arm::Alloc => "alloc",
        }
    }

    fn key(self, id: u64) -> [u8; 20] {
        match self {
            Arm::Seq => make_seq_key(id),
            Arm::Rand | Arm::Alloc => make_key(id),
        }
    }
}

/// The arms of a round, in the order they run.
fn round_order(round: u32) -> [Arm; 3] {
    if round % 2 == 1 {
        [Arm::Seq, Arm::Rand, Arm::Alloc]
    } else {
        [Arm::Alloc, Arm::Rand, Arm::Seq]
    }
}

struct Fill {
    entries: u64,
    insert_ns: f64,
    seek_ns: Option<f64>,
}

/// Insert keys until the memtable reaches `limit` bytes, as the engine
/// fills one before it rotates; then look every key up again.
fn fill_memtable(arm: Arm, limit: usize, value: &[u8]) -> Result<Fill, String> {
    let mem = Arc::new(MemTable::new(1));
    let t0 = Instant::now();
    let mut id = 0u64;
    while mem.approximate_bytes() < limit {
        let seq = id + 1;
        // What the leader does per record (src/db.rs): build the internal
        // key, then insert it.
        let ikey = make_internal_key(&arm.key(id), seq, Kind::Put);
        mem.insert(&ikey, value, seq);
        id += 1;
    }
    let insert = t0.elapsed();
    let entries = id;
    let mut it = mem.iter();
    let t1 = Instant::now();
    let mut found = 0u64;
    for id in 0..entries {
        let ikey = make_internal_key(&arm.key(id), id + 1, Kind::Put);
        it.seek(&ikey);
        if it.valid() && it.key() == ikey.as_slice() {
            found += 1;
        }
    }
    let seek = t1.elapsed();
    if found != entries {
        return Err(format!("{}: found {found} of {entries} keys", arm.name()));
    }
    drop(it);
    drop(black_box(mem));
    Ok(Fill {
        entries,
        insert_ns: insert.as_nanos() as f64 / entries as f64,
        seek_ns: Some(seek.as_nanos() as f64 / entries as f64),
    })
}

/// A block the size of the memtable's node: two boxed slices and twelve
/// next pointers.
type NodeBlock = (Box<[u8]>, Box<[u8]>, [AtomicPtr<u8>; 12]);

/// The insert's allocations with no skiplist: `entries` records, kept until
/// the end.
fn alloc_only(entries: u64, value: &[u8]) -> Fill {
    let mut kept: Vec<Box<NodeBlock>> = Vec::with_capacity(entries as usize);
    let t0 = Instant::now();
    for id in 0..entries {
        let ikey = make_internal_key(&make_key(id), id + 1, Kind::Put);
        kept.push(Box::new((
            ikey.as_slice().into(),
            value.into(),
            std::array::from_fn(|_| AtomicPtr::new(std::ptr::null_mut())),
        )));
    }
    let d = t0.elapsed();
    drop(black_box(kept));
    Fill {
        entries,
        insert_ns: d.as_nanos() as f64 / entries as f64,
        seek_ns: None,
    }
}

fn main() {
    let args = Args::parse();
    let limit = args.memtable_mib << 20;
    let value = vec![0x5au8; args.value_size];
    let mut out = std::fs::File::create(&args.json).expect("--json");
    // The alloc arm makes as many records as the rand arm's memtable holds;
    // a small fill finds that count first, untimed.
    let mut entries_for_alloc = None;
    for round in 1..=args.rounds {
        for (position, arm) in round_order(round).into_iter().enumerate() {
            let fill = match arm {
                Arm::Alloc => {
                    let n = *entries_for_alloc.get_or_insert_with(|| {
                        fill_memtable(Arm::Rand, limit, &value)
                            .expect("rand")
                            .entries
                    });
                    alloc_only(n, &value)
                }
                _ => match fill_memtable(arm, limit, &value) {
                    Ok(f) => {
                        if arm == Arm::Rand {
                            entries_for_alloc = Some(f.entries);
                        }
                        f
                    }
                    Err(e) => {
                        eprintln!("{e}");
                        std::process::exit(1);
                    }
                },
            };
            let row = json!({
                "round": round,
                "position": position + 1,
                "first": round_order(round)[0].name(),
                "arm": arm.name(),
                "entries": fill.entries,
                "insert_ns": fill.insert_ns,
                "seek_ns": fill.seek_ns,
                "memtable_mib": args.memtable_mib,
                "value_size": args.value_size,
                "commit": std::env::var("BENCH_COMMIT").ok(),
            });
            writeln!(out, "{row}").unwrap();
            eprintln!(
                "round {round} {:>5}: {} entries, insert {:.0} ns, seek {}",
                arm.name(),
                fill.entries,
                fill.insert_ns,
                fill.seek_ns.map_or("-".into(), |s| format!("{s:.0} ns"))
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_keys_are_the_fills_keys() {
        // ycsb.rs's tests pin its own functions to the same values.
        assert_eq!(&make_seq_key(0x1f), b"user000000000000001f");
        assert_eq!(&make_key(0), b"usera8c7f832281a39c5");
        assert_eq!(&make_key(12345), b"usere71eb185e2edcc4c");
        assert!(make_seq_key(9) < make_seq_key(10));
    }

    #[test]
    fn rounds_alternate_which_arm_runs_first() {
        assert_eq!(round_order(1), [Arm::Seq, Arm::Rand, Arm::Alloc]);
        assert_eq!(round_order(2), [Arm::Alloc, Arm::Rand, Arm::Seq]);
        assert_eq!(round_order(3), round_order(1));
    }

    #[test]
    fn a_fill_stops_at_the_size_and_finds_every_key() {
        let value = vec![1u8; 100];
        for arm in [Arm::Seq, Arm::Rand] {
            let f = fill_memtable(arm, 64 << 10, &value).unwrap();
            // A record is its 28-byte internal key, the value and a node.
            let per = 28 + 100 + std::mem::size_of::<NodeBlock>();
            assert!(
                f.entries as usize >= (64 << 10) / per - 1,
                "{arm:?} {}",
                f.entries
            );
            assert!(
                f.entries as usize <= (64 << 10) / per + 2,
                "{arm:?} {}",
                f.entries
            );
            assert!(f.insert_ns > 0.0 && f.seek_ns.unwrap() > 0.0);
        }
        let a = alloc_only(10, &value);
        assert_eq!((a.entries, a.seek_ns), (10, None));
    }
}

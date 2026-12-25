//! The pick trace (`Db::trace_picks`) agrees with the engine's own
//! compaction counters: per output level, the merging picks are the
//! counted compactions and their input and parent bytes are the bytes
//! those compactions read; the trivial picks moved the counted files.
//! And what a pick saw is self-consistent: bytes in flight from a level
//! never exceed that level's bytes.

use lsm::db::CompactionPick;
use lsm::{Bounds, Db, Options};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

fn opts(threads: usize, pick: CompactionPick) -> Options {
    Options {
        compaction_threads: threads,
        compaction_pick: pick,
        memtable_size: 32 << 10,
        level_base_size: 128 << 10,
        level_size_multiplier: 4,
        target_file_size: 16 << 10,
        ..Options::small_for_tests()
    }
}

fn check(threads: usize, pick: CompactionPick, trace: bool) {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), opts(threads, pick)).unwrap();
    if trace {
        db.trace_picks(true);
    }
    let mut rng = StdRng::seed_from_u64(7);
    for op in 0..30_000u32 {
        let k = format!("k{:06}", rng.gen_range(0..8_000u32));
        db.put(k.as_bytes(), format!("{op}-{}", "x".repeat(80)).as_bytes())
            .unwrap();
    }
    db.compact_all().unwrap();
    let s = db.stats();
    if !trace {
        assert!(s.picks.is_empty(), "tracing is off by default");
        let j = serde_json::to_value(&s).unwrap();
        assert!(j.get("picks").is_none(), "an empty trace is not serialized");
        return;
    }
    assert!(s.picks.len() > 20, "only {} picks", s.picks.len());
    let mut moved = 0u64;
    for (out, c) in s.compaction_by_level.iter().enumerate() {
        let merging: Vec<_> = s
            .picks
            .iter()
            .filter(|p| p.out_level == out && !p.trivial)
            .collect();
        assert_eq!(merging.len() as u64, c.compactions, "L{out} compactions");
        let input: u64 = merging.iter().map(|p| p.input_bytes).sum();
        let parent: u64 = merging.iter().map(|p| p.parent_bytes).sum();
        assert_eq!(input, c.read_input_bytes, "L{out} input bytes");
        assert_eq!(parent, c.read_parent_bytes, "L{out} parent bytes");
        moved += s
            .picks
            .iter()
            .filter(|p| p.out_level == out && p.trivial)
            .map(|p| p.inputs as u64)
            .sum::<u64>();
    }
    assert_eq!(moved, s.trivial_moves, "trivially moved files");
    for p in &s.picks {
        assert_eq!(p.out_level, p.level + 1, "{p:?}");
        assert!(p.level_in_flight <= p.level_size, "{p:?}");
        // On (the default since the amp-20 retry): the engine scores the
        // level less what is already being compacted out of it.
        let less = (p.level_size - p.level_in_flight) as f64 / p.level_target as f64;
        assert!((p.score - less).abs() < 1e-12, "{p:?}");
        assert!(p.running < threads.max(1), "{p:?}");
        assert!(!p.trivial || p.parent_bytes == 0, "{p:?}");
        if p.level >= 1 && p.inputs == 1 {
            // The chosen file is one of the level's files.
            let chosen = p.parent_bytes as f64 / p.input_bytes.max(1) as f64;
            assert!(p.best_overlap_ratio <= chosen + 1e-9, "{p:?}");
        }
    }
    assert!(s.picks.windows(2).all(|w| w[0].t_ms <= w[1].t_ms));
    // One thread: nothing is ever in flight beside a pick. Several: some
    // pick from L1 or below runs beside another from its own level.
    let busy = s
        .picks
        .iter()
        .filter(|p| p.level >= 1 && p.level_in_flight > 0)
        .count();
    // A min-overlap pick on one thread takes the best file there is.
    if threads == 1 && pick == CompactionPick::MinOverlap {
        for p in s.picks.iter().filter(|p| p.level >= 1) {
            let chosen = p.parent_bytes as f64 / p.input_bytes.max(1) as f64;
            assert!((chosen - p.best_overlap_ratio).abs() < 1e-9, "{p:?}");
        }
    }
    if threads == 1 {
        assert!(s
            .picks
            .iter()
            .all(|p| p.running == 0 && p.level_in_flight == 0));
    } else {
        assert!(busy > 0, "no pick from L1 or below saw bytes in flight");
    }
}

#[test]
fn the_trace_matches_the_counters_on_one_thread() {
    check(1, CompactionPick::RoundRobin, true);
    check(1, CompactionPick::MinOverlap, true);
}

#[test]
fn the_trace_matches_the_counters_on_four_threads() {
    check(4, CompactionPick::RoundRobin, true);
    check(4, CompactionPick::MinOverlap, true);
}

#[test]
fn the_trace_is_off_and_absent_by_default() {
    check(4, CompactionPick::MinOverlap, false);
}

/// Background picks only (the trace before any `compact_all`) of a
/// 4-thread run. Returns (picks from L1 or below, over-picks): picks made
/// when the level, less its bytes already in flight, was under its target.
/// L0 picks are counted the same way in files against the trigger.
fn over_picks(pick: CompactionPick, score_less_in_flight: bool) -> (usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let o = Options {
        score_less_in_flight,
        ..opts(4, pick)
    };
    let db = Db::open(dir.path(), o).unwrap();
    db.trace_picks(true);
    let mut rng = StdRng::seed_from_u64(11);
    for op in 0..12_000u32 {
        let k = format!("k{:06}", rng.gen_range(0..6_000u32));
        db.put(k.as_bytes(), format!("{op}-{}", "x".repeat(80)).as_bytes())
            .unwrap();
    }
    let s = db.stats();
    // The score the engine picked by, against the trace's own figures: a
    // score computed any other way (in-flight bytes taken twice, or from
    // another level) fails here whenever something is in flight.
    let mut with_in_flight = 0;
    for p in &s.picks {
        let less = if score_less_in_flight {
            p.level_in_flight
        } else {
            0
        };
        let want = (p.level_size - less) as f64 / p.level_target as f64;
        assert!(
            (p.score - want).abs() < 1e-12,
            "{pick:?} {score_less_in_flight}: {p:?}"
        );
        assert!(
            p.score >= 1.0,
            "a background pick below a score of 1.0: {p:?}"
        );
        with_in_flight += usize::from(p.level_in_flight > 0);
    }
    assert!(
        with_in_flight > 0,
        "{pick:?}: no pick saw anything in flight"
    );
    let deep = s.picks.iter().filter(|p| p.level >= 1).count();
    let over = s
        .picks
        .iter()
        .filter(|p| p.level_size - p.level_in_flight < p.level_target)
        .count();
    (deep, over)
}

#[test]
fn levels_are_scored_less_in_flight_by_default() {
    // The default since the amp-20 retry (Dec 24).
    assert!(Options::default().score_less_in_flight);
    assert!(Options::small_for_tests().score_less_in_flight);
}

#[test]
fn min_overlap_is_the_default_pick() {
    // The default since the amp-20 retry (Dec 24); RocksDB's too.
    assert_eq!(
        Options::default().compaction_pick,
        CompactionPick::MinOverlap
    );
    assert_eq!(CompactionPick::default(), CompactionPick::MinOverlap);
    assert_eq!(Options::default().compaction_threads, 1);
}

#[test]
fn scoring_less_in_flight_leaves_no_over_pick() {
    for pick in [CompactionPick::RoundRobin, CompactionPick::MinOverlap] {
        let (deep, over) = over_picks(pick, true);
        assert!(deep > 10, "{pick:?}: only {deep} picks from L1 or below");
        assert_eq!(over, 0, "{pick:?}: over-picks with score_less_in_flight");
    }
}

#[test]
fn counting_levels_whole_over_picks_on_four_threads() {
    // With the option off, the same workload makes over-picks, so the test
    // above fails if the option stops doing anything.
    let total: usize = [CompactionPick::RoundRobin, CompactionPick::MinOverlap]
        .into_iter()
        .map(|pick| over_picks(pick, false).1)
        .sum();
    assert!(total > 0, "no over-pick with levels counted whole");
}

/// Round-robin (1 thread) merges a file from L1 or below only when no file
/// of that level could move down free: a pick whose level had a file with
/// nothing under it (`best_overlap_ratio` 0) is a trivial move. Before the
/// amp-20 retry it took the file after the pointer even then, and on YCSB
/// F at 1M operations every one of its merges into L2 was of that kind.
///
/// Background compaction is off and the test flushes and compacts every
/// 1,000 puts, so the picks, and their counts below, are the same on
/// every machine.
#[test]
fn round_robin_takes_a_free_move_before_a_merge() {
    let (mut free_taken, mut merges) = (0, 0);
    for seed in [3u64, 7, 11] {
        let dir = tempfile::tempdir().unwrap();
        let o = Options {
            disable_auto_compaction: true,
            ..opts(1, CompactionPick::RoundRobin)
        };
        let db = Db::open(dir.path(), o).unwrap();
        db.trace_picks(true);
        let mut rng = StdRng::seed_from_u64(seed);
        for op in 0..30_000u32 {
            // Mostly new keys in a moving window, some overwrites behind
            // it: L1 gets files with and without anything under them.
            let base = op / 4;
            let k = if rng.gen_bool(0.8) {
                base + rng.gen_range(0..64u32)
            } else {
                rng.gen_range(0..base + 1)
            };
            db.put(
                format!("k{k:07}").as_bytes(),
                format!("{op}-{}", "x".repeat(80)).as_bytes(),
            )
            .unwrap();
            if op % 1000 == 999 {
                // Every memtable is a file before the first pick.
                db.flush().unwrap();
                db.compact_all().unwrap();
            }
        }
        for p in db.stats().picks.iter().filter(|p| p.level >= 1) {
            if p.trivial {
                free_taken += 1;
            } else {
                merges += 1;
                assert!(
                    p.best_overlap_ratio > 0.0,
                    "seed {seed}: merged while a file could move free: {p:?}"
                );
            }
        }
    }
    eprintln!("free moves {free_taken}, merges {merges}");
    assert!(
        free_taken > 10,
        "only {free_taken} trivial moves from L1 or below"
    );
    assert!(merges > 10, "only {merges} merges from L1 or below");
}

/// With a range bound set, a file that holds keys outside the bound is
/// not a free move even with nothing under it: it has to be rewritten.
/// Round-robin must not order it with the free files when its level is
/// over its size.
///
/// Phase 1 writes keys in order, so every file moves down free and L1 is
/// left just under its target, holding the highest keys with only lower
/// ones under them in L2. Then 1,000 higher keys are flushed to L0 and
/// the bound is set in the middle of them. That puts every L1 file
/// outside the bound, and one L0 file across it, so L0 is merged into L1
/// first, which takes L1 over its target with two kinds of file that
/// have nothing under them: the old ones outside the bound, first in key
/// order, and the new ones inside it. The compact pointer has not moved
/// (a trivial move never moves it), so round-robin starts from the old
/// files, and a pick made because L1 is over its size (score 1.0 or
/// more) must pass them and move a new file. Once L1 is back under its
/// target, the files outside the bound are rewritten one at a time by
/// the pick that follows a split; those picks are made below a score of
/// 1.0 and are not this test's subject.
#[test]
fn round_robin_does_not_take_a_file_outside_the_bounds_as_free() {
    let dir = tempfile::tempdir().unwrap();
    let o = Options {
        disable_auto_compaction: true,
        ..opts(1, CompactionPick::RoundRobin)
    };
    let db = Db::open(dir.path(), o).unwrap();
    db.trace_picks(true);
    let key = |i: u32| format!("k{i:07}").into_bytes();
    let put_range = |from: u32, to: u32| {
        for i in from..to {
            db.put(&key(i), format!("{i}-{}", "x".repeat(80)).as_bytes())
                .unwrap();
        }
        db.flush().unwrap();
    };
    for thousand in 0..5 {
        put_range(thousand * 1000, (thousand + 1) * 1000);
        db.compact_all().unwrap();
    }
    let s = db.stats();
    assert!(
        s.picks.iter().all(|p| p.trivial),
        "phase 1 merged: the compact pointer may have moved"
    );
    let (l1_files, l1_bytes) = s.levels[1];
    assert!(l1_files >= 2, "L1 holds {l1_files} files after phase 1");
    let before = s.picks.len();

    put_range(5000, 6000);
    db.set_bounds(Bounds {
        start: key(5500),
        end: Vec::new(),
    })
    .unwrap();
    db.compact_all().unwrap();

    let s = db.stats();
    let after = &s.picks[before..];
    let by_size: Vec<_> = after
        .iter()
        .filter(|p| p.level == 1 && p.score >= 1.0)
        .collect();
    let rewritten = after
        .iter()
        .filter(|p| p.level == 1 && !p.trivial && p.score < 1.0)
        .count();
    eprintln!(
        "L1 after phase 1: {l1_files} files, {l1_bytes} bytes; with the bound set: {} picks from L1 by size, {rewritten} rewrites of files outside the bound",
        by_size.len()
    );
    assert!(
        !by_size.is_empty(),
        "L1 never went over its size with the bound set: {after:?}"
    );
    for p in &by_size {
        assert!(
            p.trivial,
            "a file outside the bounds was taken as a free move: {p:?}"
        );
    }
    // The old files were still in L1 at those picks: each was rewritten
    // afterwards, by the pick that follows a split.
    assert_eq!(rewritten, l1_files, "files outside the bound left in L1");
    assert_eq!(db.get(&key(5777)).unwrap().unwrap()[..5], *b"5777-");
}

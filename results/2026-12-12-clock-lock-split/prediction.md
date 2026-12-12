# Which lock carries the CLOCK arm's C tail: its rings or the table cache (prediction, Dec 12, before the run)

The CLOCK block cache (`results/2026-12-11-clock-cache/`) takes no lock on
a hit and left main's C read p99 tail in place on the tail runner (140.5
against 130.7 us). Arm m (`results/2026-12-11-std-mutex/`) removed the
tail (13.8 against 154.2 us) by putting `std::sync::Mutex` in the sharded
LRU, which main uses for both the block cache and the table cache. The
CLOCK arm keeps two `parking_lot` mutexes on C's read path:

- the CLOCK cache's 16 rings, taken on every insert, that is on every
  block cache miss (0.195 per read, `results/2026-12-12-cache-hit-rate/`);
- the table cache's 16 shards (the sharded LRU, which the CLOCK arm still
  uses for open table handles), taken on every read that opens a table.

The plan agreed with control was CLOCK against CLOCK with std's Mutex on
its rings. On main, the frame-pointer profile put 85.4% of the readers'
switch-outs under the table cache and 13.7% under the block cache
(`results/2026-12-11-c-offcpu/`), and the CLOCK arm does not change the
table cache. So this run adds the other half: a 2x2 of std's Mutex
against `parking_lot`'s on the rings and on the table cache.

| arm   | branch                       | rings        | table cache  |
| ----- | ---------------------------- | ------------ | ------------ |
| clock | `profile/try-clock` (404af07)| parking_lot  | parking_lot  |
| csm   | `profile/try-clock-stdmx`    | std          | parking_lot  |
| ctc   | `profile/try-clock-tcstd`    | parking_lot  | std          |
| cboth | `profile/try-clock-bothstd`  | std          | std          |
| base  | main (96ba51e), no counters  | sharded LRU, parking_lot, both caches   | |

Each variant is the CLOCK arm's `src/cache.rs` passed through one
transform (`runner/lockvariant.py`) that swaps the named locks for std's
Mutex; a poisoned std lock is used as is, as in arm m. Nothing else
differs.

Setup (`runner/csa.sh`), one runner, every run from a fresh load of
1,000,000 records with `--settle-l0-empty`, 1,000,000 operations:
YCSB C at 8 and 4 client threads and YCSB E at 8, 8 rounds (seeds 1 to
8). Main runs first in every round: it is the tail gate and a reference,
and nothing is scored against it. The four CLOCK variants run in a
Williams square, repeated, so each pair runs in each order in 4 of the 8
rounds.

After the timed rounds, a profile pass (no timed run is profiled): one C
run per arm at 8 threads, 30,000,000 operations, seed 9, with `bpftrace`
uprobes on `parking_lot`'s `RawMutex::lock_slow` and std's futex
`Mutex::lock_contended`, the functions a thread enters only when the lock
is taken. Each entry is timed to its return (the whole wait: spins,
yields, parks and wake-up) and keyed by the function it returns to, which
`runner/waits.py` puts in a class by name: the rings (`ClockCache`), the
table cache (`ShardedLru` or `open_table`), or other. 10 seconds, starting
2 seconds after the 8 client threads appear; the script stops if the run
ends first. Durations are the measure; counts per thousand operations are
context.

Dispatches: one smoke run (`SMOKE=1`, 100,000 records and operations;
nothing else changes), after `runner/check.sh` passes at the exact
commit. Then up to 4 dispatches, one in flight, until one is on a tail
runner (main's C read p99 at 8 threads 80 us or more in its first round);
a dispatch on any other runner stops after that first C run. Scored on
the first tail dispatch.

Predictions, tail dispatch, each variant over clock, ratio of medians
over the 8 rounds, and in each order (the variant first, the variant
second) for the pairs:

| measure                                | predicted       |
| -------------------------------------- | --------------- |
| C read p99, 8 threads, csm over clock  | 0.7x to 1.1x    |
| C read p99, 8 threads, ctc over clock  | 0.3x or less    |
| C read p99, 8 threads, cboth over clock| 0.3x or less    |
| C read p99, 8 threads, cboth over ctc  | 0.7x to 1.3x    |
| C read p99, 4 threads, every variant   | 0.7x to 1.3x of clock |
| E scan p99, 8 threads, ctc over clock  | 0.8x to 1.25x   |
| C throughput, 8 threads, every variant | 0.9x to 1.1x of clock |
| E scan p99, 8 threads, cboth over clock| 0.8x to 1.25x   |

Profile pass, tail dispatch, per-wait duration (upper edge of the log2
bucket that holds the 99th percentile):

| measure                                                       | predicted     |
| ------------------------------------------------------------- | ------------- |
| clock: table cache waits (`parking_lot`), p99 wait            | 64 us or more |
| csm: table cache waits (`parking_lot`), p99 wait              | 64 us or more |
| ctc and cboth: table cache waits (std), p99 wait              | 16 us or less |
| clock and ctc: ring waits (`parking_lot`), waits per thousand | under 10      |

The reading behind it: the pin run found that removing most yields did
not shorten the tail, as if the p99 is set by whether more than about 1
read in 100 yields, not by how many do. On main the table cache's lock
gave 12 switch-outs per 100 operations (362,560 in 3,000,000). With the
table cache off the read path (the pin arm), the block cache's insert gave
under 1 (10,764 in 3,000,000). If that carries over to the CLOCK arm, the
table cache's lock alone keeps the tail, and the rings' lock does not.

What it decides, fixed now. Each verdict needs the ratio in both orders.

- ctc and cboth at 0.3x of clock or less, csm above 0.7x: the table
  cache's `parking_lot` lock carries the CLOCK arm's tail. Whether a
  table-cache-only change can go to a merge run on main then rests on
  ctc's E scan p99: m's E cost (2.5x to 2.8x main's scan p99) is read here
  as coming from the block cache's lock, which is a reading, not a
  measurement, and ctc tests it. If ctc's E scan p99 is at most 1.25x
  clock's in both orders, the next run is main with std's Mutex in the
  table cache only (the block cache keeps `parking_lot`), with its own
  prediction and merge rule. If it is above, the table cache's std Mutex
  costs E too, and no table-cache-only change goes to a merge run.
- csm at 0.3x or less: the rings' lock (the insert path) carries it, as
  in the plan agreed with control. The next run is main with std's Mutex
  on the block cache's insert path only.
- only cboth at 0.3x or less: neither lock alone; both are needed.
- none at 0.3x or less: changing these locks does not remove the CLOCK
  arm's tail, and the outcome says that m's result is not explained by
  them.

The profile pass says why, whichever branch holds: if the arms that keep
the tail have long waits (p99 64 us or more) at the lock they keep, and
the arms that lose it have short waits at the lock they changed, the tail
is the length of `parking_lot`'s waits under more client threads than
vCPUs, not their number.

## Addendum after the first tail dispatch, before any further dispatch (Dec 12)

The smoke run (offload 48994229387, Xeon 6975P-C) and the first dispatch
(48995774669, Xeon Platinum 8573C, main's C read p99 157.3 us in round 1,
so a tail dispatch) both ended COMPLETE. The timed rounds are scored on
that dispatch as written above, and the outcome reports them. Three
things are wrong or new:

1. **The profile pass measured the load, not C's run.** The script waited
   for the thread count to rise by 8 over its value at launch, but the
   load also runs on 8 threads, so the window opened 2 seconds into the
   load. In the dispatch, 162,637 of clock's 162,640 timed waits were on
   the write path's lock. The duration predictions are not scored on that
   dispatch. The same mistake is in `results/2026-12-12-cache-hit-rate/`
   (the syscall part), which gets its own correction. The profile now
   waits for the harness's `] load:` line before it takes the thread
   count, as the E profile's driver did, prints how long after the load
   line the run phase was seen, and `waits.py` stops the script when more
   than 1% of a window's waits are on the write path.
2. **The wait parser read no histograms.** bpftrace prints a space after a
   histogram's colon, and one caller can appear under two keys; both are
   handled now, and `waits.py` stops when a histogram does not hold its
   count. `check.sh` feeds it both cases and a load-phase window.
3. **On the dispatch's runner model the CLOCK arm had little tail.**
   clock's C read p99 at 8 threads was 37.8 us against main's 148.2 (8
   rounds), and on the same model in `results/2026-12-11-clock-cache/`
   (48921846669) it was 34.0 against 141.8. On a Xeon 6975P-C it was 140.5
   against 130.7. A runner where clock has no tail cannot say which lock
   carries clock's tail, and this run's question is about clock's tail.

Added, before any further dispatch: up to 4 more dispatches, one in
flight, of the same script with `GATE=clock`, which sets the class from
clock's round-1 C read p99 at 8 threads instead of main's (80 us or more
is a tail dispatch; any other stops after that first C run). The
predictions above, timed and profile, are scored again on the first such
dispatch and reported next to the first dispatch's, not in place of them.
A smoke run of the changed script (`SMOKE=1`) goes first, after
`check.sh` passes at the exact commit, and must end COMPLETE with a
profile line for every arm.

Before any further smoke or dispatch (Dec 12, later): the profile's
window placement is now in `runner/runphase.sh` and `runner/runphase.py`,
which future runners that profile a YCSB run are to source. It waits for
the `] load:` marker and then for the client threads, as before, but no
longer trusts that cue: after each run it places the traced window from
the harness's own times (the marker, plus the row's `settle_secs`, plus
its run seconds) and from the tracer's own wall-clock start and end lines,
and stops the script if the window starts before the run phase, ends less
than 0.1 s before its end, or shows the load's signature (any `fsync`, or
more than 200 writes, counted in the window by the same `bpftrace`
script). Operations in the window are the run's throughput times the
traced window's length. `check.sh` tests a good window and each way to
fail. The smoke run started at 58cbb8e (offload 49006491353) ran without
these checks; it is reported but is neither a measurement nor the smoke
this addendum requires. Predictions and decision are unchanged.

Smoke runs since (Dec 12): 49006491353 (at 58cbb8e, without the
position checks; reported, not counted) and 49007136686 (at 7a575b8),
which stopped on its first profile run, as it should: the `bpftrace`
script had no space between a probe and its `/pid == .../` filter, so
`bpftrace` refused it and `runphase.py` found no window lines. Fixed, and
`check.sh` now fails on that pattern. Both logs are in `smoke/`. Nothing
else changes.
The 58cbb8e smoke also stopped `waits.py` on a histogram that held one
wait more than its count (2,869,318 against 2,869,317): `bpftrace` prints
the maps one after another while probes still fire. The check now allows
a gap of 0.01% of the count (at least 10) and still fails on a larger one;
`check.sh` tests both.

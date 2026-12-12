# Block cache hit rate on YCSB C and E, and futex and yield counts per operation (prediction, Dec 12, before the run)

The CLOCK block cache (`results/2026-12-11-clock-cache/`) took the lock
off the cache's hit path and left main's C read p99 tail in place (140.5
against 130.7 us on a tail runner), while std's Mutex in the cache shards
(arm m) removed it (13.8 against 154.2 us). CLOCK still takes a
`parking_lot` mutex for every insert, that is for every miss. Two things
are not known and decide how to read that: how often C's reads miss the
block cache, and how often each arm's client threads call `futex` and
`sched_yield` (`parking_lot` spins, then yields, then parks).

This commit adds hit and miss counters to the sharded LRU, counted under
the shard lock that `get` already holds, and reports them in the engine
stats (`block_cache_hits`, `block_cache_misses`). It changes no behaviour.

Setup (`runner/hit.sh`), one runner:

1. main with the counters, YCSB C and E, 1,000,000 records of 1,000 B and
   1,000,000 operations at 8 client threads, `--settle-l0-empty`, two
   rounds (seeds 1 and 2). The run phase's hits and misses are the
   counters at the end minus the counters after the settle.
2. main, m (6dd3704) and clock (404af07), C with 30,000,000 operations at
   8 client threads; `syscount-bpfcc` on the process for 10 seconds,
   starting 2 seconds after the 8 client threads appear. Calls per
   thousand operations, with operations in the window taken from the
   run's throughput. The script stops if a run phase is shorter than its
   window.

Dispatches: one smoke run (the same script with `SMOKE=1`, 100,000
records; nothing else changes), which must end COMPLETE. Then up to 3
dispatches, one in flight, until one is on a tail runner (main's C read
p99 80 us or more in that dispatch's first C run); dispatches on other
runners are kept and reported, and the predictions are scored on the
first tail dispatch.

| measure                                                    | predicted                       |
| ---------------------------------------------------------- | ------------------------------- |
| C: block cache hit rate in the run phase, main             | 50% to 90%                      |
| C: block cache lookups per read, main                      | 1.5 to 3 (index and data block) |
| E: block cache hit rate in the run phase, main             | at least C's                    |
| C: `sched_yield` per thousand operations, main             | 10 or more                      |
| C: `sched_yield` per thousand operations, m                | under 1                         |
| C: `futex` per thousand operations, m over main            | 2x or more                      |
| C: `sched_yield` per thousand operations, clock over main  | 0.2x to 1.0x                    |

What it decides, fixed now. If C's misses per read are 0.1 or more and
clock's yields stay at 0.2x of main's or more, the insert path's lock is
used often enough to carry the tail, and the next run is the clock
against clock-with-std's-Mutex-on-the-ring comparison agreed with
control. If C hardly misses (under 0.02 misses per read), the insert path
cannot carry a tail at the p99, and the reading is wrong; the outcome
then says so before any further arm is built.

## Addendum after the first smoke run, before any measured dispatch (Dec 12)

The first smoke run (offload 48936020555, Xeon 6975P-C, 100,000 records)
stopped in part 2 before any syscall window: the script took the thread
count to wait on one second after launch, after the load's own threads
had started, so the count never rose by 8 more and the run ended first.
Part 2 now takes the count at launch, as the E profile's driver does.
Part 1 ran; at 100,000 records the whole table fits the cache, so its
hit rates are not the measured ones. Nothing else changes; the log is in
`smoke/`.

Second smoke run (offload 48936711539, AMD EPYC 7763): part 1 ran again;
part 2 stopped in its first report. The check that a run outlasts its
window, added before the first smoke run, used double quotes inside the
shell's double-quoted Python string, which split the code into separate
words. It now uses single quotes, and the report was run locally on made
up inputs, once passing and once with a run shorter than its window
(which stops the script as intended). Nothing else changes; the log is in
`smoke/`.

Before the third smoke run: `runner/check.sh` is a gate run before every
smoke dispatch and after every edit of `hit.sh`. It runs `bash -n` and
`shellcheck` (no warnings allowed) and both report snippets on made-up
inputs, including a run shorter than its window, which must stop the
script. Run on the version of `hit.sh` the second smoke run used, it fails
on the quoting bug (shellcheck SC1083). Three shellcheck warnings in
`hit.sh` were cleared (an unused loop variable, an unquoted pattern, and a
note that `sudo` does not cover the redirect, which is intended); none
changes what the script does.

Third smoke run (offload 48944200729, Xeon 6975P-C): the gate passed;
part 1 ran; part 2 stopped as designed on its first run, whose run phase
(17.8 seconds at 100,000 records) ended before the window did.
`syscount-bpfcc` compiles and attaches its program before its 10 seconds
of tracing begin, which took about 5 seconds, and the script counted that
time as part of the window, both for the check and for the operations in
the window. Now the operations in the window are the run's throughput
times the 10 traced seconds (the attach time is printed separately), and
the part 2 runs are 60,000,000 operations long (about 50 seconds at
1,000,000 records, by this run's throughput). `check.sh` now feeds the
report a 3-second attach. Nothing else changes; the log is in `smoke/`.

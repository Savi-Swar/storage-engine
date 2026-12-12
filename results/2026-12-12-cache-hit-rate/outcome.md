# Block cache hit rate on YCSB C and E, and futex and yield counts per operation (outcome)

**3 of 7 predictions held.** C's reads hit the block cache 80.6% of the
time (0.195 misses per read), so the rule fixed before the run sends the
work to the next step: CLOCK against CLOCK with std's Mutex on its ring.
But the syscall counts do not separate the tail from its absence. On the
tail runner arm m and clock made almost the same number of `futex` and
`sched_yield` calls per operation (59.0 and 58.6 futex, 35.6 and 37.2
yields per thousand), yet m's C read p99 was 9.4 us and clock's 141.7 us.
How often a thread parks or yields, counted over the whole process, does
not identify what produces the tail.

Provenance: counters and prediction pushed at c1568fd (Dec 12), before
any run. Three addenda, each before any measured dispatch, fixed the
runner after three smoke runs; the fourth smoke run passed and the
measured script is the one at 44d1daa. From the third smoke run on, a
gate (`runner/check.sh`: `bash -n`, `shellcheck`, and the report code on
made-up inputs) ran on the exact commit before each dispatch. The
counters stay on branch `profile/hit-counters` (44d1daa); this PR carries
only the results. `analyse.py` checks that every log is COMPLETE and was
built at 44d1daa, and writes `summary.json`.

| offload run | runner model       | class (main's C read p99, round 1) | log              |
| ----------- | ------------------ | ---------------------------------- | ---------------- |
| 48947992884 | Intel Xeon 6975P-C | (smoke, 100,000 records)           | `smoke/`         |
| 48960308385 | AMD EPYC 9V45      | no tail (22.0 us)                  | `runner-notail/` |
| 48969064950 | AMD EPYC 7763      | no tail (18.8 us)                  | `runner-notail/` |
| 48970646904 | Intel Xeon 6975P-C | tail (128.9 us)                    | `runner-tail/`   |

Scored on the first tail dispatch, 48970646904, as the prediction says.
The no-tail dispatches are kept and reported below.

## Against the prediction

| measure                                                   | predicted                       | measured | verdict       |
| --------------------------------------------------------- | ------------------------------- | -------- | ------------- |
| C: block cache hit rate in the run phase, main            | 50% to 90%                      | 80.6%    | held          |
| C: block cache lookups per read, main                     | 1.5 to 3 (index and data block) | 1.00     | missed: below |
| E: block cache hit rate in the run phase, main            | at least C's                    | 63.2%    | missed: below |
| C: `sched_yield` per thousand operations, main            | 10 or more                      | 20.2     | held          |
| C: `sched_yield` per thousand operations, m               | under 1                         | 35.6     | missed: above |
| C: `futex` per thousand operations, m over main           | 2x or more                      | 14.4x    | held          |
| C: `sched_yield` per thousand operations, clock over main | 0.2x to 1.0x                    | 1.84x    | missed: above |

Hit rates are the median of two rounds. They were the same on all three
runners to within 0.1 percentage point (C 80.5% to 80.6%, E 63.0% to
63.3%), as a seeded workload should give.

- **One lookup per read.** Only data blocks go through the block cache;
  the prediction assumed the index block did too. C's 0.195 misses per
  read means about one read in five inserts into the cache, and so takes
  the insert path's lock.
- **E misses more than C.** A scan's 14.1 lookups include 5.2 misses: a
  scan walks on into blocks that no recent operation touched.

## Syscalls per thousand operations, C at 8 threads (60,000,000 operations, 10 traced seconds)

| runner (class)       | arm   | futex | sched_yield | C read p99 in that run |
| -------------------- | ----- | ----- | ----------- | ---------------------- |
| Xeon 6975P-C (tail)  | main  | 4.1   | 20.2        | 123.8 us               |
|                      | m     | 59.0  | 35.6        | 9.4 us                 |
|                      | clock | 58.6  | 37.2        | 141.7 us               |
| EPYC 9V45 (no tail)  | main  | 2.5   | 3.3         | 49.1 us                |
|                      | m     | 52.0  | 30.4        | 5.2 us                 |
|                      | clock | 59.2  | 35.4        | 16.5 us                |
| EPYC 7763 (no tail)  | main  | 6.6   | 9.1         | 15.8 us                |
|                      | m     | 58.5  | 31.2        | 7.1 us                 |
|                      | clock | 65.4  | 38.4        | 19.2 us                |

## What it says

- **The decision rule says go ahead.** C misses on 0.195 of reads, above the
  0.1 the rule set, and clock's yields are 1.84x main's, above its 0.2x,
  so the next run is clock against clock with `std::sync::Mutex` on its
  ring, with its own prediction. The rule's other branch, that C hardly
  misses (under 0.02 per read), did not happen.
- **The counts do not carry the explanation.** m and clock have the same
  profile on every runner: 52 to 65 futex calls and 30 to 38 yields per
  thousand operations. On the tail runner their p99s differ 15x. Main's
  yields were higher on the tail runner (20.2) than on the two no-tail
  runners (3.3 and 9.1), but that is one runner each.
- **What the counts cannot see.** They are per process, not per lock or
  per thread, so this run does not say where m's and clock's yields come
  from. It also cannot tell a yield or a park on the read path from one
  on another path. The clock against clock-with-std's-Mutex comparison
  changes one lock and reads its effect on the tail directly, so it does
  not depend on these counts.

## Limits

One tail dispatch, on one runner model, and two no-tail dispatches on two
others. Operations in the window are the run's average throughput times
the 10 traced seconds. The syscall runs are single runs (seed 7) per arm,
in one order (main, m, clock). The counters add one increment under a
lock that `get` already holds; their cost was not measured, and they are
not merged.

## Correction (Dec 12, after merge)

> **The syscall part is not valid. The hit rates stand.** Part 2 opened each `syscount` window 2 seconds after
> the process's thread count rose by 8 over its value at launch. The load
> also runs on 8 client threads, so the window opened 2 seconds into the
> load, not the run phase; the check that a window lay inside the run
> phase compared lengths, not positions. How far into the run phase a
> window reached depended on how long `syscount` took to attach. The
> committed `syscount` tables show it: m's and clock's windows (attach 0.6
> to 1.6 seconds) hold 150,883 to 219,607 `write` calls on every runner,
> which a read-only run phase does not make; main's (attach 7.4 to 10.2
> seconds) hold mostly `pread64` (925,303 to 2,122,706) but still 1,108
> to 1,260 `write` on two runners and 51 `fsync` on one, which a C run
> phase does not make (the third runner's table is cut after four calls,
> so its write and fsync counts are not shown), so they are not clean
> either; the logs hold no
> load-end time, so how much of each window was load or settle cannot be
> bounded.
>
> So every futex and yield figure above, for all three arms, the "same counts, 15x p99" finding
> for m and clock, and the clock-over-main yield ratio are withdrawn: they
> count load work as well as C's reads. The prediction cells that used them
> (rows 4 to 7 of the table) are not scored, so the scored result is 1 of 3
> (the hit-rate cells). The decision rule's second input (clock's yields)
> is withdrawn with them; its first (0.195 misses per read) stands. The
> next run, `results/2026-12-12-clock-lock-split/`, was designed from the
> hit rate and the earlier profiles, not from these counts. Its first
> profile pass had the same fault, and its driver now waits for the
> harness's `] load:` line before it counts threads, as the E profile's
> driver (`results/2026-12-11-e-offcpu/runner/eoff.sh`) did, and checks
> afterwards, from the harness's own times and the tracer's start and end
> lines, that each window lies inside the run phase and holds no `fsync`
> and at most 200 writes, or stops. The addendum
> in `prediction.md` that says part 2 "takes the count at launch, as the E
> profile's driver does" is wrong: that driver took it after the load. The
> text above is left as it was merged.

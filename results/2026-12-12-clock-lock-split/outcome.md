# Which lock carries the CLOCK arm's C tail: its rings or the table cache (outcome)

**Not answered. 6 of 8 timed predictions held, the profile predictions are
not scored, and the dispatch that was scored ran on a runner model where
the CLOCK arm had little tail to remove.** On that runner (Xeon Platinum
8573C) main's C read p99 at 8 threads was 148.2 us and clock's 37.8 us,
so no lock change on top of clock could cut clock's p99 to 0.3x. Four
more dispatches, gated on clock's own p99, all landed on AMD runners where
clock had no tail, and the protocol's cap ended the run. Two results do
stand: on YCSB E, std's Mutex on the table cache cost nothing (ctc's scan
p99 0.99x clock's, 0.99x and 1.00x by order), while std's Mutex on the
CLOCK cache's rings cost 1.17x to 1.20x in both orders; and the passing
smoke run's profile, which is not a measurement, points to why std's
Mutex removes the tail (below).

Provenance: arms, prediction and runner pushed at b1ddc0c (csm; ctc
fa6349c, cboth 110feaa, all from the CLOCK arm 404af07 through
`runner/lockvariant.py`), before any run. Addenda: after the first tail
dispatch (the profile caught the load; the wait parser read no
histograms; clock had little tail on that model, so clock-gated
dispatches were added), then the shared run-phase placement
(`runner/runphase.sh`, `runner/runphase.py`), then two smoke-run fixes (a
`bpftrace` syntax error, and the parser's tolerance for `bpftrace`
printing a histogram a wait ahead of its count). The measured script for
the clock-gated dispatches is at e3769af. `analyse.py` checks every row's
commit, size and settle flag, that main ran first in every round and that
each pair of variants ran in each order in 4 of the 8 rounds, and writes
`summary.json`.

| offload run | runner model              | class                                   | what happened                                   |
| ----------- | ------------------------- | --------------------------------------- | ----------------------------------------------- |
| 48994229387 | Intel Xeon 6975P-C        | (smoke, 100,000 records)                | COMPLETE; profile caught the load: `smoke/`     |
| 48995774669 | Intel Xeon Platinum 8573C | tail by main (157.3 us)                 | **scored**: `runner-tail/`                      |
| 49006491353 | Intel Xeon Platinum 8573C | (smoke at 58cbb8e, no position checks)  | stopped in the parser: `smoke/`                 |
| 49007136686 | Intel Xeon 6975P-C        | (smoke at 7a575b8)                      | stopped: `bpftrace` syntax error: `smoke/`      |
| 49008424592 | Intel Xeon Platinum 8573C | (smoke at e3769af, 100,000 records)     | COMPLETE, every window placed: `smoke/`         |
| 49010535725 | AMD EPYC 7763             | no tail by clock (24.6 us)              | stopped after round 1's C: `stopped/`           |
| 49012109728 | AMD EPYC 9V74             | no tail by clock (22.3 us)              | stopped: `stopped/`                             |
| 49013653537 | AMD EPYC 7763             | no tail by clock (27.7 us)              | stopped: `stopped/`                             |
| 49015210792 | AMD EPYC 9V74             | no tail by clock (19.9 us)              | stopped; the cap of 4: `stopped/`               |

## Against the prediction (scored dispatch 48995774669; ratio of medians over 8 rounds, then the 4 rounds with the variant first and the 4 with it second)

| measure                                 | predicted             | measured                     | verdict |
| --------------------------------------- | --------------------- | ---------------------------- | ------- |
| C read p99, 8 threads, csm over clock   | 0.7x to 1.1x          | 0.94x (0.98x, 0.86x)         | held    |
| C read p99, 8 threads, ctc over clock   | 0.3x or less          | 0.86x (0.87x, 0.82x)         | missed  |
| C read p99, 8 threads, cboth over clock | 0.3x or less          | 0.78x (0.74x, 0.79x)         | missed  |
| C read p99, 8 threads, cboth over ctc   | 0.7x to 1.3x          | 0.90x (0.90x, 0.90x)         | held    |
| C read p99, 4 threads, every variant    | 0.7x to 1.3x of clock | 1.01x to 1.02x               | held    |
| E scan p99, 8 threads, ctc over clock   | 0.8x to 1.25x         | 0.99x (0.99x, 1.00x)         | held    |
| C throughput, 8 threads, every variant  | 0.9x to 1.1x of clock | 0.98x to 0.99x               | held    |
| E scan p99, 8 threads, cboth over clock | 0.8x to 1.25x         | 1.18x (1.17x, 1.18x)         | held    |

Medians, C read p99 at 8 threads: main 148.2, clock 37.8, csm 35.6, ctc
32.6, cboth 29.3 us. At 4 threads: main 11.2, the four variants 20.6 to
21.1 us. E scan p99 at 8 threads: main 613.1, clock 1,233.4, csm 1,471.5,
ctc 1,224.7, cboth 1,451.5 us.

The four profile predictions (p99 waits by site) are not scored: the
scored dispatch's windows caught the load (162,637 of clock's 162,640
timed waits were on the write path), and no clock-gated dispatch reached
a runner where clock has a tail.

## What it says

- **The question was not reached.** By the rule fixed before the run, no
  variant reached 0.3x of clock, which reads "changing these locks does
  not remove the CLOCK arm's tail"; but on this runner model clock had
  already brought main's p99 from 148.2 to 37.8 us, as it did on the same
  model before (34.0 against 141.8 us, `results/2026-12-11-clock-cache/`).
  On a Xeon 6975P-C it did not (140.5 against 130.7). So whether CLOCK
  removes main's tail depends on the runner model, and which lock carries
  clock's tail where it keeps one is still open.
- **std's Mutex on the table cache costs nothing on E; on the rings it
  does.** ctc's E scan p99 was 0.99x clock's (both orders), cboth's 1.18x
  and csm's 1.19x (both orders). That fits the reading, until now
  unmeasured, that m's E cost came with the block cache's lock and not the
  table cache's.
- **A lead from the passing smoke run (49008424592, 100,000 records, not
  a measurement).** At that size clock kept the tail on the same runner
  model (93.7 us), and std's Mutex on the table cache removed it (ctc 7.2,
  cboth 6.8 us; csm 73.7, main 82.6). Every window lay 2.2 to 12.3 s into
  its run phase with no fsync and no write. The waits' p99 did not
  separate the arms (512 us or less in every arm), but how many of them
  were long did:

  | arm   | read p99 | waits per thousand ops | waits of 32 us or more, per thousand ops (share of waits) |
  | ----- | -------- | ---------------------- | ---------------------------------------------------------- |
  | main  | 82.6 us  | 169.2                  | 12.85 (7.6%)                                               |
  | clock | 93.7 us  | 188.7                  | 20.05 (10.6%)                                              |
  | csm   | 73.7 us  | 178.6                  | 17.30 (9.7%)                                               |
  | ctc   | 7.2 us   | 156.5                  | 4.57 (2.9%)                                                |
  | cboth | 6.8 us   | 162.9                  | 4.30 (2.6%)                                                |

  With `parking_lot` on the table cache there were 1.3 to 2.0 waits of
  32 us or more per 100 operations; with std's, 0.43 to 0.46 (one
  operation can wait more than once, so these are waits, not operations).
  That is the reading from the pin run (`results/2026-12-11-c-offcpu/`):
  the p99 is set by whether long waits come more often than about 1 per
  100 operations, not by
  how many waits there are or how long the longest ones last (std's
  Mutex had more waits of 512 us or more than clock: 1.41 against 0.39
  per thousand).

## Limits

The prediction says a poisoned std lock is used as is; that holds for the
table cache, but `runner/lockvariant.py` gives the CLOCK cache's rings
`.unwrap()`, which would panic on a poisoned ring. No run panicked, so it
has no bearing on the timings.

One scored dispatch, on one runner model, where the question could not be
asked; the profile lead is one smoke run at 100,000 records, one run per
arm, with uretprobes on, and is not timed against anything. A wait is
keyed by the function its slow path returns to, which inlining could
hide. In the passing smoke run every wait of the four CLOCK variants
returned to the table cache (`TableSource::open_table`, or for cboth the
sharded LRU's `get` on table handles), so the rings' lock never had a
counted wait. In main, 1,926,434 returned to `open_table` and 335,183
(15%) to the block cache's sharded LRU (`ShardedLru<_, Block>::get`),
which the bucket rule as written put under the table cache, since on the
CLOCK variants the sharded LRU holds only table handles; `waits.py` now
names that site `block`. The long-wait table above counts every wait of
an arm and does not depend on the buckets.

## Next, for control to decide

The merge candidate this points to is main with std's Mutex in the table
cache only (the block cache keeps `parking_lot`), timed against main on
both Intel models, with a prediction and a merge rule fixed first: C read
p99 at 8 threads 0.3x main's or less on a tail runner in both orders, E
scan p99 at most 1.25x main's, and the profile's long-wait rate measured
in the same dispatch, placed by `runphase.py`.

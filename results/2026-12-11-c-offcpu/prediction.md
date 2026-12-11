# Where C's readers yield, with whole stacks (prediction, Dec 11, before the run)

On the Xeon 6975P-C runners, this engine's read p99 on YCSB C is about
135 us against RocksDB's 11 us (`results/2026-12-11-read-path-runner/`).
98.6% of its readers' switch-outs were `sched_yield`, but the stacks above
the yield were unusable: the release binary keeps no frame pointers, and
`perf -g` unwinds by frame pointer. The obvious candidate, the table
cache's shard mutex, was taken off the read path and C's read p99 stayed
at 0.98x (`results/2026-12-11-pin-tables/`). This run names the lock
before the next change.

Reading the code: on C (no writes) a point read takes three `parking_lot`
`RwLock` read locks (`bounds`, `mem`, the current version), which yield
only while a writer holds or waits for them, and two `parking_lot`
`Mutex`es, the table cache's shard and the block cache's shard
(`ShardedLru<(u64, u64), Block>::get`), whose spin-wait yields under
contention. The memtable read is lock-free. So the expected suspect is the
block cache shard.

Setup: one GitHub runner, Intel Xeon 6975P-C only (the script exits before
building on any other model and is dispatched again, at most 6 times in
all), 4 vCPUs. Two release binaries built in the same job, as shipped
(`debug = 1`, no frame pointers): main = this commit (engine as on main,
9f9f08f) and pin = `claude/pin-tables` (the table cache off the read
path, 55d7c5f). Each runs C once: 1,000,000 records of 1,000 B,
3,000,000 operations, 8 client threads, from a fresh load. `perf` is
attached after the harness prints the end of the load and records only
`sched:sched_switch`, with DWARF call stacks (`--call-graph
dwarf,16384`), which do not need frame pointers. Not timed for any
comparison.

Each client-thread (comm `ycsb`) switch-out is put in one bucket by the
first `lsm` frame above the yield (`runner/buckets.py`, committed with this
file): the block cache's own frame (`ShardedLru<(u64, u64)`, whose shard
lock is inlined into it), the table cache's (`open_table`), otherwise a
`parking_lot` `RwLock` or other `Mutex` seen below that frame, otherwise
an `lsm` frame with no lock; a stack with no `lsm` frame is not unwound.

| measure                                                      | predicted    |
| ------------------------------------------------------------ | ------------ |
| switch-outs that are `sched_yield`, each binary              | 90% or more  |
| switch-outs that reach an `lsm` frame (unwound), each binary | 80% or more  |
| main: block cache share of switch-outs                       | 40% or more  |
| main: table cache share                                      | 20% to 60%   |
| pin: block cache share                                       | 70% or more  |
| pin: table cache share                                       | 5% or less   |
| `RwLock` share, each binary                                  | 10% or less  |
| pin's switch-outs per operation over main's                  | 0.5x to 1.0x |

What follows, fixed now: if one bucket holds at least half of pin's
switch-outs, the next change goes after that lock, with its own
prediction and an order-split A/B of C's read p99 on this runner model.
If the stacks do not unwind (under 80% reach an `lsm` frame), the result
is reported as inconclusive and the next step is a frame-pointer build.
If no bucket holds half, the top folded stacks are reported and the next
suspect is named from them, prediction first.

## Addendum before the next dispatches (Dec 11, after six without data)

Six dispatches at 7d39a1c produced no profile: five landed on other runner
models and exited before building (AMD EPYC 7763 twice, 9V45, 9V74; Intel
Xeon Platinum 8370C), and the one Xeon 6975P-C (offload 48800065130)
failed in setup, a 403 fetching the pin-tables commit by its SHA. The
script now fetches `claude/pin-tables` by name, with up to 3 tries, and
stops unless it resolves to 20d8a1e.

From here the gate is the tail itself, not the runner model. Any x86
runner; main's C run is profiled as above, and the try counts only if
main's C read p99 in that profiled run is 80 us or more (the tail this is
meant to explain; on the EPYC 9V74 it was 23 us, on the Xeon 6975P-C 104
to 144). If it is below, the try's row, CPU model and read p99 are kept
and reported, pin is not run, and the next dispatch goes out. At most 6
more dispatches, one in flight. Every try's CPU model and main's C read
p99 go in the outcome, whether or not it passed, as a table of which
runner models show the tail.

The predictions, bucket rule and decision above are unchanged and apply to
the first try that passes the gate.

Second note, before the next dispatch: the first gated try (offload
48802052255, Xeon 6975P-C) passed the gate (main's C read p99 160.9 us)
and recorded 106,488 client-thread switch-outs for main and 87,273 for
pin, but bucketed none: the script had copied the binaries as
`ycsb-main` and `ycsb-pin`, so their threads' comm was not `ycsb`, which
`buckets.py` selects. The profile data stayed on the runner. The script
now keeps each binary named `ycsb` in its own directory; `buckets.py` is
unchanged. That try is reported with its counts and counted as one of
the 6; the next try must pass the gate again.

## Third note: the DWARF profile did not unwind; next, a frame-pointer build (Dec 11, before its run)

Gated try 2 (offload 48803100149, Xeon 6975P-C) passed the gate (main's C
read p99 159.7 us) and bucketed both arms, but 99.6% of main's 180,183
client switch-outs and all of pin's 93,209 reached no `lsm` frame: the
DWARF stacks stop in libc's `__sched_yield`. `perf` also lost 708 chunks
copying the 16 KB stacks, and the profiled run slowed to 724,477
operations a second. By the rule above (under 80% unwound) the profile
is inconclusive, and the next step is a frame-pointer build. All eight
dispatch logs since 7d39a1c are in `runner/`.

Next run, same script, gate, buckets and predictions, with two changes:
both binaries are built with `RUSTFLAGS="-C force-frame-pointers=yes"`
(so they differ from the shipped build; this is a profile, not timed),
and `perf` records `sched:sched_switch` with frame-pointer call stacks
(`-g`) instead of DWARF. Before any gated try, one ungated smoke run on
any runner (200,000 records, 2,000,000 operations) must show at least
80% of each arm's client switch-outs reaching an `lsm` frame, or the
script stops with PIPELINE FAILED. At most 4 more gated dispatches (2 of
the 6 allowed after 7d44f51 are used), one in flight.

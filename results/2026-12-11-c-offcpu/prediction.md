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

# Deterministic simulation of the replicated server

Status: in progress (December 2026). The simulator runs one shard group of
real nodes with register clients, and one engine under concurrent writers
and flushes (`src/sim/`, `src/bin/sim.rs`), and a scheduled seed sweep
runs it on Actions. Several shards, transactions and the full
negative-control table come next. The first numbers are under "First runs" below; they are not yet
the pre-registered table.

## Why

`tests/raft_sim.rs` replays the Raft protocol from a seed, but only the
protocol: `RawNode` over in-memory storage, with a register per key as the
state machine. Every bug found since has been above that layer:

- a snapshot install cut short by a kill left the engine behind its log (PR 19);
- the server could hand out an old timestamp (PR 14);
- a joiner could not reach a leader it had not been told about (PR 20);
- the stale read from CI run 47555405024: one way to produce it (a replica
  ignoring a failed engine write during apply) is now reproduced in the
  simulator, though it is not shown to have happened in that run (below).

The real-process harness (`src/bin/jepsen.rs` and the campaigns) finds this
class of bug in hours of fault injection, but it cannot replay one. Seed
591500001 reproduced its anomaly 1 time in 23 replays.

The goal is to run the real `Server`, engine, transaction code and client
coordinator for several nodes and shards in one process, with one seed
driving everything, so that any failure replays exactly from its seed.

## How

Each thread of the system runs as it does in production, but under a
scheduler that lets exactly one thread run at a time. A thread gives up its
turn only where it would otherwise depend on the outside world: reading a
clock, sleeping, waiting for a message, sending one, or reaching a
failpoint. The seeded scheduler decides who runs next, so a run's
interleaving is a function of its seed.

`Server::run`, `Server::start` and the client's coordinator stay as they
are. The seams are at their leaf calls, in `src/rt.rs`:

| Call                                | Seam                                                       |
| ----------------------------------- | ---------------------------------------------------------- |
| `Instant::now`, `SystemTime::now`   | `rt::now`, `rt::system_time`                               |
| `Instant::elapsed`                  | `rt::elapsed` (time since an `rt::now` reading)            |
| `thread::sleep`, `recv_timeout`     | `rt::sleep`, `rt::recv_timeout`                            |
| thread start                        | `rt::spawn` (a simulated thread's children stay simulated) |
| `rand::random` (client session ids) | `rt::random_u64`                                           |
| `failpoint(name)`                   | `rt::failpoint` (the simulation may crash the node there)  |
| engine flush and WAL write; Raft log append, hard-state write and sync | `rt::io_fault` (the simulation may fail the I/O there) |
| a replica that can no longer be trusted | `rt::fail_stop` (a panic; in the simulation, a crash)  |
| peer send, listener, reply          | `rt::send_raft`, `rt::listen`, `Replier::from_fn`          |
| client request (socket)             | `rt::call`                                                 |
| blocking `recv`, thread `join`      | `rt::recv`, `rt::join`                                     |
| engine condition variables          | `rt::Cv` (`parking_lot::Condvar` and a notify count)       |
| a mutex held while parked at a seam | `rt::lock` (`bg`, `done`, `writer`, `txn_lock` in `db.rs`) |
| engine `LOCK` file                  | `rt::lock_file` (a crashed node's lock is released)        |

A thread with no hooks installed calls std directly. Production never
installs hooks, so there each seam costs one thread-local read.

`scripts/check_rt_seams.py` (run in CI) fails on any direct clock (including
`.elapsed()`), sleep, thread, join, blocking receive, condition variable, file lock, randomness
or `HashMap`/`HashSet` use in the covered files (the engine's `db.rs` and
the replicated server's). Each
exception is marked `rt-ok` with its reason: code that runs only over real
TCP, or a hash map that is only looked up. `Server.writes` is a `BTreeMap`
now, so timeout and step-down replies go out in request order rather than
in an order that differs per process.

## The simulator

`src/sim/world.rs` runs each simulated thread on a real OS thread and lets
one run at a time. The running thread holds the baton until it enters a
seam that would block: a wait, a sleep, a receive, a join, or the end of
the thread. Then:

- the scheduler delivers every message due by now, in (time, sequence)
  order;
- it evaluates every waiting thread's condition itself (the waiter is
  blocked, so nothing runs concurrently with it), and wakes those whose
  condition holds or whose deadline passed;
- it picks one runnable thread at random from the seed and hands it the
  baton;
- if nothing can run, it moves the virtual clock to the next deadline or
  delivery. If there is none, the run fails as a deadlock.

Each hand-off moves the clock on by up to 20 µs, standing for CPU time. A
thread whose wait is already satisfied still yields one time in ten, so a
busy thread does not run unopposed.

`rt::Cv::wait` yields once more before its wait registers, still holding
the mutex. A real thread can be preempted at that point, between its check
and its wait, and a notifier that does not hold the mutex then wakes
nobody. Because a parked thread may now hold the mutex, every lock of it
goes through `rt::lock`, which blocks in the scheduler rather than in the
OS. A thread that blocks in the OS anyway keeps the baton and stops the
run with no deadlock the scheduler can see. A watchdog then names it and
exits with status 3 after two minutes without a slice, so a sweep records
the seed instead of hanging.

The network delays each message by 0.1 to 5 ms and can drop or duplicate
it. A partition cuts links between nodes. A crash marks every thread of a
node dead and removes its listeners and file locks; a restart is a new
incarnation on the same directory. A failpoint can crash its node right
there. A pause stops scheduling a node's threads. A skew offsets one node's
wall clock. A panic on any thread fails the run.

The run's digest folds in every scheduling decision, delivery, fault,
failpoint, random draw and client result. Two runs of a seed agree only if
the digests do.

`src/sim/cluster.rs` is the first scenario:

- three nodes form one shard group;
- three clients use the real `Client` on four register keys;
- 10 simulated seconds of load with a nemesis every 0.1 to 1.5 s (crash
  while a majority stays up, restart, pause, partition, heal, skew);
- a failpoint crash chance of 5% per failpoint reached;
- 0.5% message loss and 0.5% duplication;
- then everything is healed and restarted for 5 more seconds, and at least
  one operation must succeed. Injection stops at the heal: no I/O faults,
  and no failpoint crashes (counted, not taken). A node that was up through
  the heal (or still starting at it) can still stop on damage from before
  it, an engine's sticky background error from an injected flush failure,
  and is restarted once, as a supervisor would (`heal_restarts`), but only
  if the reason it stopped with names an injected fault. Any other stop
  after the heal fails the run: a second one, one with another reason, or
  any stop of a node the heal itself started. Sweep seed 18008659 (Dec 7) had both: one node
  stopped on such an error 23 ms after the heal and another crashed at a
  snapshot-install failpoint 0.2 s after it, which left one of three nodes
  and no operation could succeed. `tests/sim.rs` keeps that seed, and pins
  another for the restart itself: a later change to Raft's resends moved
  18008659's schedule off that path, and 1256 was the one seed of 2,000
  searched (18008600 to 18009099 and 1 to 1500, all passing) that took it.
  Injecting the Raft log's own write failures (Dec 10) moved every
  schedule again; 18008662 was then the one seed of those 2,000 (all
  passing) that took it. The leaders' `FoundReplica` probe (Dec 18,
  `docs/sharding.md`) moved it off: the probe spawns a task and draws
  random numbers only when a caught-up leader finds a voter that has
  acknowledged nothing at two probes in a row (100 ticks apart), so it
  changes the schedule of runs where a voter stays silent that long, as
  in 18008662's. Runs without one keep theirs: 18009247, which restarts
  a node after the heal, has the same digest (cb440caabbb2b2de) on main
  b57ba76, without the probe, as with it. With the probe disabled the seed's digest is the old one again
  (1114816c9c8095fd, restart taken). Of 4,480 seeds searched after
  (18008600 to 18009099, 1 to 1500, 18009100 to 18011579, all passing),
  18009247 and 18010657 take it; the test pinned 18009247. Admission
  control (Dec 21, `docs/raft.md`) moved both off: a pass now stops
  applying committed entries once its next tick is due, which changes
  when entries apply. Of the same 4,480 seeds, all passing, 18008793
  (digest 9821e887381a3e36) and 18009443 take it; the test pinned
  18008793. Mixing each replica's election timer with its node id (Dec 24,
  `docs/flakes.md`, 2026-12-17 row) moved every schedule: under the
  simulator every replica reads the same clock, so all of them had drawn
  the same election timeouts, and ties were broken only by message delays.
  Of the same 4,480 seeds, all passing (hosted Ubuntu 26.04 runner),
  18010657 (digest e6747ac2c39c7e19, the same on macOS) and 18011069 take
  it; the test pins 18010657. 18010657 had also taken it between the
  probe and admission control (above); 18008793 still passes but no
  longer restarts a node (digest 3718d8ef2719a151, `heal_restarts` 0);
- the history is checked with `src/linearizability.rs`.

`src/sim/engine.rs` is the second scenario: one engine with 1 KiB
memtables and three writers, each making 60 puts and calling `flush()`
after a quarter of them, so that rotations, the flush thread and
`flush()` waiters interleave. Every write and flush must return; a lost
wakeup ends the run in a deadlock.

To run them:

```bash
cargo run --release --bin sim -- --seed 18
cargo run --release --bin sim -- --seeds 1..201 --jobs 4
cargo run --release --bin sim -- --scenario engine --seeds 0..200 --jobs 4
```

Each seed runs in a process of its own, because a crashed node's threads
stay blocked in it. `tests/sim.rs` runs 50 cluster seeds, 20 engine seeds,
20 group-commit seeds (writers in lockstep, so their puts meet in one
commit group) and a replay in CI. `scripts/sim-negative-control.sh` builds
in four bugs, three this project has had and one it could have, and
requires the simulator to catch each, in CI too: `install-cut-short` (PR
19's snapshot install cut short by a crash) and `apply-ignores-errors` (a
replica printing a failed engine write during apply and going on) in the
cluster scenario, `lost-wakeup` (the engine notifying flush waiters without
the lock they check under; `docs/flakes.md`) in the engine scenario, and
`group-commit-lost-wakeup` (a group-commit leader waking a follower before
it stores the follower's result) in the group-commit scenario.

## The model, and its limits

- A crash is a thread that is never resumed. No destructors run, as with
  `kill -9`: no `Db::drop`, no `LiveFile::drop` deleting obsolete tables, no
  `BufWriter` flush. Files are real, in a temporary directory, and keep
  every byte written. This is a process crash, not a power loss. Unsynced
  writes are never lost, so the directory syncs after renames are not
  tested.
- No kernel, TCP or file-system bugs: connection resets, partial frames
  and fsync semantics are outside the model.
- A seed replays on the same binary only.
- Simulated messages go straight into a node's `Inbox`, without a TCP
  connection, so the connection hello and its cluster-id check (a node
  refusing a peer from another cluster) are not run. The `Inbox`'s own
  drop rules still apply; `transport.rs` tests the hello over real TCP.
- Interleavings are explored only at seams. Two threads that race between
  seams (on an atomic, or on a mutex that is not an `rt::lock`) run one
  after the other here, so such a race is never seen. Condition variables
  are the one exception made on purpose: the window between a check and
  its wait is a seam. That was added after the fact. CI found the Dec 6
  lost wakeup first, as a 45-minute macOS hang (`docs/flakes.md`); the
  simulator could not see it until this seam existed. With it, the engine
  scenario reproduces that bug from a seed. It still cannot see a race of
  any other kind between seams.

## First runs

At commit `7f3753a`, on this laptop with two seeds at a time
(`results/sim/2026-12-06/`, summarised by `scripts/sim_summary.py --dir`):

| Sweep                        | Seeds | Failed | Notes                                                                    |
| ---------------------------- | ----- | ------ | ------------------------------------------------------------------------ |
| cluster                      | 200   | 0      | all linearizable; 396 crashes, 155 at install failpoints; 4.8× real time |
| cluster, `install-cut-short` | 200   | 15     | all "apply gap"; first at seed 16                                        |
| engine                       | 200   | 0      |                                                                          |
| engine, `lost-wakeup`        | 200   | 10     | all deadlocks; first at seed 8                                           |

Seed 8 of the `lost-wakeup` sweep and cluster seed
11 each ran twice more, in fresh processes, with identical
outcomes and digests. The failing seeds of both control sweeps are the same
as in a sweep of the same changes built an hour earlier, before their rebase
onto main. Other builds shared the laptop (load average 6.6 at the end), which
slows a sweep but cannot change its outcomes.

Against the bar below, this is not the table yet: 200 seeds, not 10,000;
two controls, of which only `install-cut-short` is on the list (the
`lost-wakeup` control was added for the Dec 6 hang); and replays of 2, not 100.

## Engine write failures (Dec 7)

The cluster scenario injects engine I/O failures through `rt::io_fault`: a
flush fails with probability 2% and then fails for 0.1 to 2 simulated
seconds (writes stall and then fail with the engine's background error),
and a WAL write fails on its own with probability 0.2%. An injected WAL
failure writes nothing: a record half written to the file is not modelled.
Injection stops at the final heal, like the network's faults. A node that fails to start on an
injected error stays down until the nemesis restarts it.

Before PR 56, a replica whose engine failed a write during apply printed the
error and went on: its state missed a write its log had, so a later read
could return the value from before it. That is one way to produce the stale
read in CI run 47555405024, not shown to be what happened there: that test
injects no write failures, and the run's logs were lost. PR 56 stops the
replica instead (`rt::fail_stop`) when an apply (splits included: a failed
file operation during a split now stops the replica rather than leave it
half split), a session row, the applied marker, a snapshot record or a
snapshot install fails with an error only that replica can have; a rejection
that every replica makes alike (`InvalidArgument`, `Conflict`) still goes on.
Under the simulator the node crashes and restarts; outside it, `fail_stop`
panics and ends the replica's server thread. Only the simulator injects
these failures, so the stop on a real server is not exercised by a test
beyond the existing failed-install one.

What each part is shown by:

- The op path: the `apply-ignores-errors` control below. Without its stop
  (and the session row's), 50 of 200 seeds serve a stale read.
- The session row and the applied marker: `tests/sim.rs` asserts each stop
  fires at least 10 times in seeds 1 to 50 (51 and 45 on Dec 7). No run
  shows harm when either is missing: a missed session row matters only if a
  retry of the same request later reaches that replica, and the simulated
  clients rarely do that. So the test checks that the stop happens, not
  that skipping it breaks linearizability.
- The snapshot record and install: they fired 5 times in 200 seeds and are
  not asserted.

A failed Raft log append, hard-state write or sync was also only logged
until Dec 10, and the server then reported the write to Raft as done, so a
vote or entries could count as durable that were not. Found in review, not
by a run: no simulation or campaign injected those failures. Now each
stops the replica (`Server::process_ready`), and the cluster scenario fails
each with probability 0.05% (once, without taking the disk down).
`a_failed_raft_log_write_stops_the_replica` raises that to 2% for four
seeds and needs a stop at all three points; with the stops put back to
logging, one of its seeds breaks Raft's own check ("appending 63 below
committed 63").

Not covered, and still logged and ignored: a failed write of the member
list. A WAL write that fails halfway leaves a torn
record; the engine keeps accepting writes, and a restart's log replay stops
at the torn record, so later acknowledged writes in that file would be lost.
The injected failure is all or nothing, so the simulator cannot show this.
A node whose start fails is treated as an injected failure when the error's
text contains "injected", which a wrapped error also matches; injection
stops before the last restart, so a start failure there still fails the
run.

At commit `aa2cccc` (`results/sim/2026-12-07-apply-errors/`):

| Sweep                                   | Seeds | Failed | Notes                                                    |
| --------------------------------------- | ----- | ------ | -------------------------------------------------------- |
| cluster, with the fix                   | 200   | 0      | 578 WAL and 189 flush faults injected; 596 fail-stops     |
| cluster, `apply-ignores-errors`         | 200   | 50     | all 50 not linearizable (a stale read); first at seed 6   |

## Scheduled sweep

`.github/workflows/sim-sweep.yml` runs every six hours, and by hand with a
chosen first seed and time budget. A push to a `check/sim-sweep-*` branch
runs the same jobs for 10 minutes each, to try a change before it merges. Four jobs each run seeds from a range of
their own until their budget (45 minutes by default) runs out: three on the
cluster scenario, one on the engine scenario. Job `k` starts at
`base + k * 1,000,000`, where `base` is the run number times 4,000,000, so
every run covers new seeds and a re-run repeats the same ones.

`scripts/sim_sweep.py` drives each job and prints into the job log:

- the commit, scenario and seed range;
- the run count, failures and seeds per hour;
- each failing seed with its digest, failure and replay command;
- for up to three failing seeds, a fresh replay's digest and whether it
  matches.

A failure can therefore be replayed from the log alone:

```
git checkout <commit> && cargo build --release --bin sim
target/release/sim --scenario <scenario> --seed <seed>
```

The full outcome lines are uploaded only when a job fails. The sweep runs
no negative controls. CI requires all three to be caught on every push,
so a quiet sweep is from a simulator that can still find those bugs.

## Acceptance (fixed before the table is run)

The simulator counts when it finds bugs this project has already had, each
brought back under the `negative-controls` feature:

- an install cut short;
- PR 14's stale timestamps;
- PR 20's joiner;
- a learner confirming a read;
- ignored locks;
- no first-committer-wins.

The bar has five parts:

- the nemesis settings, workload and client counts are committed before the run;
- each bug is found within 10,000 seeds;
- the same 10,000 seeds pass on main, reported with simulated seconds;
- each failing seed replays 100 of 100, once across two processes;
- every number is generated from committed results.

## The seams change no measured behaviour

Measured on the seams commits as first pushed (ed264e0; the rebase onto
later main changed no patch) against main 30fdbee:

- **TPC-C.** Actions run 47628854976 (`tpcc-ab.yml`, 5 nodes over real
  TCP, 3 interleaved repetitions each, reports in
  `results/tpcc-profile/ab-47628854976/`). 32 terminals: 459, 443 and 462
  tx/s before against 467, 466 and 434 after. The medians differ by 1.5%
  and the repetitions overlap. Client time per read: 1.57 to 1.62 ms
  before, 1.55 to 1.64 after. With one terminal, the latency-bound case,
  one run each: 116.2 tx/s before and 108.7 after, 6.4% lower. One pair
  cannot tell that from noise (PR 43's one-terminal pair was 79 and 77,
  docs/tpcc.md), but this is the case where the seams' thread-local reads
  in every loop iteration would show, so it is stated here.
- **Fault campaigns.** Actions runs 47628855496 (linear) and 47628855621
  (transactions), 1 h of load each in 8 chunks. Every node runs with the
  chaos endpoint, which is how the nemesis partitions through `Inbox` and
  `Peers`. The two runs had 2,298 and 2,260 nemesis events (kill, pause,
  partition, disk stall), with no anomalous, failed, undecided or invalid
  chunk. Summaries and chunk lists are in
  `results/evidence/campaigns/seams-1h-linear/` and `seams-1h-txn/`.

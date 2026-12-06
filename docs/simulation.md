# Deterministic simulation of the replicated server

Status: in progress (December 2026). This change adds the seams; the
simulator itself comes next. Nothing below is measured yet.

## Why

`tests/raft_sim.rs` replays the Raft protocol from a seed, but only the
protocol: `RawNode` over in-memory storage, with a register per key as the
state machine. Every bug found since has been above that layer:

- a snapshot install cut short by a kill left the engine behind its log (PR 19);
- the server could hand out an old timestamp (PR 14);
- a joiner could not reach a leader it had not been told about (PR 20);
- the stale read still open from CI run 47555405024.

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
are. The seams are at their leaf calls, in `src/replicated/rt.rs`:

| Call                                | Seam                                                       |
| ----------------------------------- | ---------------------------------------------------------- |
| `Instant::now`, `SystemTime::now`   | `rt::now`, `rt::system_time`                               |
| `thread::sleep`, `recv_timeout`     | `rt::sleep`, `rt::recv_timeout`                            |
| thread start                        | `rt::spawn` (a simulated thread's children stay simulated) |
| `rand::random` (client session ids) | `rt::random_u64`                                           |
| `failpoint(name)`                   | `rt::failpoint` (the simulation may crash the node there)  |
| peer send, listener, reply          | `rt::send_raft`, `rt::listen`, `Replier::from_fn`          |

A thread with no hooks installed calls std directly. Production never
installs hooks, so there each seam costs one thread-local read.

`scripts/check_rt_seams.py` (run in CI) fails on any direct clock, sleep,
thread, randomness or `HashMap`/`HashSet` use in the covered files. Each
exception is marked `rt-ok` with its reason: code that runs only over real
TCP, or a hash map that is only looked up. `Server.writes` is a `BTreeMap`
now, so timeout and step-down replies go out in request order rather than
in an order that differs per process.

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

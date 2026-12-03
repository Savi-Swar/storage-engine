# Fault-injection and correctness harness

Status: design v1, December 2026. Layer 1 is being built now; layer 2 is
Q2.

## Layer 1: deterministic simulation (in process, virtual time)

`tests/raft_sim.rs` builds N `RawNode`s with `MemStorage` (or `FileStorage`
in temp dirs when testing crash recovery of the log itself) and a
`Network` that owns every in-flight message. One seeded RNG drives
everything, so any failure reproduces from its seed.

Each simulation step: pick a node, call `tick()`, drain its `Ready`,
persist, enqueue its messages with a random delay; deliver due messages;
occasionally run the nemesis. Nemesis actions, each with a configurable
rate: partition into two or three groups and heal; drop a message;
duplicate a message; delay a message past the election timeout; crash a
node (lose volatile state, keep storage) and restart it later; pause a node
(no ticks, no deliveries) to simulate a stalled disk or a long GC; skew a
node's clock (tick it twice or half as often).

Clients are simulated too: each proposes puts and issues reads on a small
key space (8 keys) through whichever node it thinks is leader, with
timeouts and retries, and records `(invoke, ok | fail | timeout)` events in
a history. After the run, invariants:

- Raft: election safety, log matching, leader completeness, state machine
  safety (every node's applied sequence is a prefix of the longest).
- Client: the history is linearizable with respect to a register per key.
  The checker is a Wing-Gong-Lamport search (`tests/linearizability.rs`),
  which is fast enough for histories of a few thousand operations per key.

CI runs 200 seeds of 2,000 steps each on every push; the nightly job runs
50,000 seeds. A failing seed is committed as a regression test by number.

## Layer 2: real processes (Q2)

`bin/jepsen`: starts N node processes on localhost ports, drives a workload
from M client threads for a wall-clock duration, and applies nemesis
actions to real processes: `SIGSTOP`/`SIGCONT` (pause), `SIGKILL` and
restart (crash), and network faults through each node's own fault
injection endpoint (`/chaos/drop_from/<peer>`, `/chaos/delay/<ms>`,
`/chaos/disk_stall/<ms>`), because `pf` rules need root. Clock skew is
injected by an offset the node adds to its monotonic clock, again through
the endpoint. Histories are written as JSON lines and checked by the same
linearizability checker; for transactional workloads (Q3) by an Elle-style
list-append cycle detector.

The Q2 target is 10 hours, zero violations; Q3 is 50 hours total including
snapshot-isolation anomaly checking. Every run records the machine, the
load average, the seed or wall-clock window, and the nemesis schedule.

## What this does not prove

Simulation finds protocol bugs, not kernel or disk bugs: the storage traits
are exercised with real files only in the crash tests. There is no
byzantine behaviour model. Linearizability is checked per key, not across
keys (that is the transactional checker's job).

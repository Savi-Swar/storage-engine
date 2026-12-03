# Fault-injection and correctness harness

Status: both layers exist, December 2026. Layer 1 is `tests/raft_sim.rs`
with the checker in `src/linearizability.rs`; layer 2 is `src/bin/jepsen.rs`
driving real `rkv` processes. The long runs (10 hours, then 50) are still
to be scheduled on a quiet machine; so far only smoke runs of 6 to 8
seconds have been done, both clean.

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
key space (4 keys, `KEYS` in `tests/raft_sim.rs`) through whichever node it thinks is leader, with
timeouts and retries, and records `(invoke, ok | fail | timeout)` events in
a history. After the run, invariants:

- Raft: election safety, log matching, leader completeness, state machine
  safety (every node's applied sequence is a prefix of the longest).
- Client: the history is linearizable with respect to a register per key.
  The checker is a Wing-Gong-Lamport search (`src/linearizability.rs`),
  which is fast enough for histories of a few thousand operations per key.

`cargo test` (and so CI, on every push) runs 40 three-node seeds and 21
five-node seeds of 1,500 steps each. The ignored sweep runs 2,000
three-node and 500 five-node seeds of 2,000 steps
(`cargo test --release --test raft_sim -- --ignored`). It runs by hand in
a quiet slot, because there is no scheduled job. A failing seed is
committed as a regression test by number.

## Layer 2: real processes

`cargo run --bin jepsen -- --nodes 3 --duration 600 --clients 4 --keys 5
--nemesis kill,pause,partition,stall --seed 1` starts N `rkv server --chaos`
processes on localhost ports, drives M client threads (each op is a put of a
globally unique value or a get on one of K register keys, through the
normal client with its leader-following and retry, with a 3 s deadline
after which the op is recorded as unresponded), and runs a seeded nemesis:

- `kill`: `SIGKILL` a node, restart it 0.5 to 3 s later from its data
  directory (the Raft log and the engine's WAL must bring it back);
- `pause`: `SIGSTOP` 0.3 to 2.5 s then `SIGCONT` (a stalled process keeps
  its sockets, so this is the "slow node" and lease-expiry case);
- `partition`: symmetric isolation of one node through the chaos endpoint
  on every node (`RequestKind::Chaos { partition_from, .. }` makes the
  transport drop Raft messages to and from those peers in both
  directions); healed 1 to 4 s later. No root, no `pf`;
- `stall`: 200 ms sleep before every log sync on one node for 1 to 3 s.

At the end everything is healed and restarted, the clients drain, each key
is read from every node and the values must agree, and the full history
goes through the linearizability checker. The report
(`results/jepsen/<timestamp>.json`) records machine and load average
before and after, parameters, the nemesis schedule with timestamps, op
counts, and the verdict; the process exits 1 on a violation and 2 on a
final-state disagreement. Clock skew is not injected at this layer yet (the
server's tick is wall-clock; the simulator covers skew); transactional
workloads with an Elle-style checker are Q3.

The Q2 target is 10 hours, zero violations; Q3 is 50 hours total including
snapshot-isolation anomaly checking. Every run records the machine, the
load average, the seed or wall-clock window, and the nemesis schedule.

## What this does not prove

Simulation finds protocol bugs, not kernel or disk bugs: the storage traits
are exercised with real files only in the crash tests. There is no
byzantine behaviour model. Linearizability is checked per key, not across
keys (that is the transactional checker's job).

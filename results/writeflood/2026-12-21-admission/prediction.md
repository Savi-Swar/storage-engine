# Prediction: admission control for client requests (Dec 21)

Written before any run, at main `c9e5494`, and pushed on its own before
the code and the bench that measure it, so the remote shows the order.

## Why this change

README, "Known limits of this layer": a replica has no backpressure. Gets
share read-index rounds since PR 163, but "a large burst of writes or
other requests that each do real work is still queued in full". Every
client frame a connection's reader decodes goes into the server loop's
unbounded event queue, and every write the leader takes is proposed and
kept until it commits or times out. A status request sent behind a
pipelined burst waits for the whole backlog ahead of it.

## The change

Two bounds, each answered with a new response, `Overloaded`, sent at once
with nothing logged, so a retry is always safe:

1. **Queued requests.** Each replica counts the client requests waiting
   in its event queue. Past `MAX_QUEUED_REQUESTS` = 4,096, the
   connection's reader answers a new request `Overloaded` itself, off the
   server loop. `Status` is never refused, so a status request waits
   behind at most 4,096 requests.
2. **Admitted writes.** A leader holds at most `MAX_PENDING_WRITES` =
   4,096 client writes (put, delete, txn) proposed and not yet answered.
   Past that, a new one is answered `Overloaded` before it is proposed.
   Admin writes (split, freeze, merge, map CAS, ingest, conf change) are
   not counted or refused, so rebalancing still runs under load.

The library client retries `Overloaded` with its usual backoff, keeping
the write's session number, and returns `Unavailable("... overloaded")`
only once its timeout runs out. No Raft change.

## The run

`src/bin/writeflood.rs` (new) starts 3 `rkv server` processes with
production settings (10 ms tick, check-quorum on, fsync on), from a given
`rkv` binary, and waits for a leader. A round then does the following:

- It pipelines 200,000 puts of 256-byte values to distinct keys on one
  connection to the leader, with no session, and times the flood from
  the first byte written to the last answer read. It counts the answers
  by kind.
- During the flood, a probe asks the leader and one follower for their
  status every 50 ms (2 s timeout each) and records each answer's latency
  or its timeout. It also samples the leader's resident memory.
- Afterwards it records how long the leader takes to answer status again,
  whether the leader or term changed, and the leader's peak resident
  memory (`VmHWM`).
- It reads back every key answered `Ok` and checks the value.
- It then times 2,000 sequential puts (one in flight).

Each round is a fresh cluster. One 4-vCPU `ubuntu-latest` runner runs
main `c9e5494` (A) and the branch (B) with the same harness, in the order
A,B,B,A twice: 8 rounds, 4 pairs. Each B round is paired with the A round
beside it, so 2 pairs have main first and 2 have the branch first.

## Predictions

1. **Main, leader status during the flood: at least half the leader
   probes taken during the flood time out at 2 s.** Point guess: 90%. The
   follower probes all answer.
2. **Branch, leader status during the flood: no probe times out, and the
   slowest answer is under 1 s in every round.** Point guess: 200 ms.
3. **Branch answers: every flood answer is `Ok` or `Overloaded`**, with
   no `Timeout` or `Error`. At least 1 put in each round is refused
   `Overloaded`, and at least 4,096 are `Ok`. Point guess: 40% `Ok`.
4. **Throughput of accepted writes: in every pair, the branch's `Ok`
   puts per second during the flood is 0.7x to 1.3x main's puts per
   second.** Point guess: 1.0x. Shedding should not slow the writes it
   keeps.
5. **Leader peak resident memory: the branch's is at most 0.6x main's in
   every pair.** Point guess: 0.4x. Main queues all 200,000 requests.
6. **Main flood time: 2 to 40 s; point guess 6 s.** No prediction for
   the branch's flood time: it ends when the last refusal is written.
7. **Single puts, one in flight: the branch's median is within 15% of
   main's in both orders.** Both bounds are counters checked once per
   request.
8. **The leader stays leader through every branch round** (same node and
   term after the flood). No prediction for main.
9. **Correctness, a requirement, not a guess:**
   - Every key answered `Ok` reads back its value, in every round of both
     arms.
   - The full test suite passes.
   - `jepsen` and `jepsen --meta` pass on CI's seeds.

## Tests and mutants (also before any run)

- A unit test of the transport: with nothing draining the queue, 4,096 +
  10 gets get exactly 10 `Overloaded` answers, and a status request past
  the bound is still queued. A mutant that also refuses `Status` fails it.
- A test that a status request sent behind a pipelined burst of puts is
  answered before a bounded number of the burst's answers: fewer than
  2 x 4,096 burst answers arrive between sending the status request and
  its answer. A mutant with no queue bound fails it.
- A test with a partitioned leader, so nothing commits: of 10,000
  pipelined puts, none is `Ok`, at least 10,000 - 4,096 are `Overloaded`,
  and the leader's peak count of pending writes is at most 4,096. A
  mutant with no pending-writes bound fails it.

If 1 fails (main's status is not starved by a write flood), the named
limit was about memory and wasted work rather than status, and the README
will say so. If 4 fails low, the bounds are too tight for this hardware
and the outcome will say by how much.

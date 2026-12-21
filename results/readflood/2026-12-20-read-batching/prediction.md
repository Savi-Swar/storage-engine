# Prediction: one read-index round per server pass (Dec 20)

Written before any run, at main `e02e64c`, and pushed on its own before
the code and the bench that measure it, so the remote shows the order.

## Why this change

README, "Known limits of this layer": a replica has no backpressure, and
each linearizable get is its own read-index round. The leader answers a
get's `ReadIndex` by broadcasting a heartbeat to every follower
(`src/raft/node.rs`, `MsgType::ReadIndex`), so a burst of gets turns into
two heartbeats and two responses per get in a 3-node shard. After 100,000
gets pipelined on one connection, a leader on a 4-vCPU runner answered no
status request within 2 s for more than 18 s (`docs/raft.md`).

The change: the server collects the reads it admits during a pass and asks
Raft for one read index covering all of them, just before that pass's
`process_ready`. A read's index is still taken after the read arrived, so
reads stay linearizable. No Raft or wire change. Admission control (a
bounded queue that sheds load) is a separate, later step; this one only
removes the per-get round.

## The run

`src/bin/readflood.rs` (new) starts 3 `rkv server` processes, as `tpcc`
does, with production settings (10 ms tick, check-quorum on, fsync on),
and writes one key. Each round then does the following:

- It pipelines 100,000 gets of that key on one connection and times the
  flood, from the first byte written to the last response read.
- During the flood, a probe asks the leader and one follower for their
  status every 50 ms (2 s timeout each) and records each answer's latency
  or its timeout.
- It records the Raft messages each replica sent during the flood, read
  from `ReadStats`.
- It then times 2,000 sequential gets (one in flight).

One 4-vCPU `ubuntu-latest` runner runs main `e02e64c` and the branch in
the order A,B,B,A twice, one round each, 8 rounds in all.

## Predictions

1. **Flood time, main: 8 to 60 s per round; point guess 15 s.**
2. **Flood time, branch: at least 5x shorter than main's in every paired
   round (each branch round against the main round beside it in the
   order); point guess 10x.**
3. **Leader messages per get.** Main: at least 1.9 (one heartbeat to each
   follower). Branch: at most 0.1.
4. **Leader status during the flood, branch: no probe times out at 2 s,
   and the slowest answer is under 2 s; point guess 0.5 s.** Main: at least
   half of its leader probes during the flood time out.
5. **Single gets, one in flight: the branch's median latency is within 15%
   of main's in both orders.** A read issued at the end of the pass it
   arrived in waits for no later pass, so a lone get should not slow.
6. **Correctness, a requirement, not a guess:**
   - Every flood get in every round answers the written value.
   - The full test suite passes.
   - `jepsen` and `jepsen --meta` pass on CI's seeds.

If 2 and 4 hold, the named limit narrows to bursts of writes and other
non-read requests, which admission control is for. If 2 fails while 3
holds, the cost was not the rounds; the next look is the server loop's
per-read work (`serve_reads` scans every pending read on each call).

# Raft replication

Status: design v1, December 2026. Implementation lives in `src/raft/`.

## Shape

The consensus core is a pure state machine with no I/O (the etcd `raft`
and TiKV `raft-rs` shape): the owner feeds it messages and clock ticks and
drains a `Ready` struct that says what to persist, what to send, what to
apply. Everything that touches the network or the disk is outside. That is
what makes it testable: the simulation harness in `tests/raft_sim.rs` drives
thousands of nodes through partitions, crashes, delays, duplicates and
reorders in virtual time with a seeded RNG, and the same code runs under
the real TCP transport and the on-disk log.

```
                 +-----------------+
 Message in ---> |                 | ---> Ready { to_persist: entries + hard state,
 tick()      --> |   RawNode       |              to_send: Vec<Message>,
 propose(data) > |  (pure state)   |              to_apply: committed entries,
 read_index()  > |                 |              read_states }
                 +-----------------+
   Owner loop: persist -> send -> apply -> advance()
```

Rule the owner must keep: persist `to_persist` (fsync) **before** sending
`to_send`. A vote or an append acknowledgement that is not on disk when it
leaves the machine breaks safety after a crash.

## State

Per node (`NodeId = u64`), persistent: `current_term`, `voted_for`, the log
`entries[first_index..=last_index]` with `(term, index, data)`. Volatile:
`commit_index`, `applied_index`, role, `leader_id`, election elapsed,
randomized election timeout. Leader only: per peer `next_index`,
`match_index`, in-flight flag (one outstanding append per peer while the
peer is behind, pipelining when caught up).

Timing is in ticks. Defaults: heartbeat every 1 tick, election timeout
randomized in `[10, 20)` ticks per election. The owner decides what a tick
is (10 ms in production, "one simulated step" in tests).

## Messages

`Vote{term, last_log_index, last_log_term, pre_vote}`, `VoteResp{term,
granted, pre_vote}`, `Append{term, prev_log_index, prev_log_term, entries,
leader_commit}`, `AppendResp{term, success, match_index, hint_index,
hint_term}`, `Heartbeat{term, commit}`, `HeartbeatResp{term}`,
`Snapshot{term, last_index, last_term, data}`, `ReadIndex{ctx}` and
`ReadIndexResp{ctx, index}` for linearizable reads, `TimeoutNow` for leader
transfer. All carry `from`, `to`, `term`.

Encoding is the crate's own fixed/varint codec (`src/coding.rs`), not JSON:
entry payloads are binary batches of puts and deletes.

## Election

Pre-vote is on: a node whose election timer fires first asks "would you
vote for me?" without incrementing its term; only if a majority says yes
does it bump the term and run a real election. This stops a partitioned
node from disrupting a healthy leader when it rejoins. Vote is granted only
if the candidate's log is at least as up to date (last term, then last
index), the receiver has not voted this term, and (pre-vote) the receiver
has not heard from a leader within the last election timeout (the check-
quorum / lease condition). Leader steps down if it has not heard from a
majority within an election timeout (check quorum).

## Replication and commit

Leader appends the proposal to its own log, sends `Append` to each peer
from `next_index`. On rejection the follower returns the hint `(term of the
conflicting entry, first index of that term)` so the leader skips a whole
term per round trip instead of one entry. `commit_index` advances to the
largest `N` such that a majority has `match_index >= N` and
`log[N].term == current_term` (the figure-8 rule). A new leader appends an
empty entry in its term at once so earlier terms' entries become
committable.

## Reads

Linearizable reads use ReadIndex: the leader records `commit_index`,
confirms it is still leader with one heartbeat round, and the read is
served once `applied_index >= that commit_index`. Followers forward
`ReadIndex` to the leader and serve locally once their apply catches up
(follower reads). A lease-based variant that skips the heartbeat round is a
knob for later; it depends on bounded clock drift, which the Jepsen harness
has a clock-skew nemesis for.

## Log storage

`RaftStorage` trait: `initial_state() -> (hard_state, conf_state)`,
`entries(lo, hi, max_bytes)`, `term(idx)`, `first_index`, `last_index`,
`snapshot()`, plus the mutators `append(entries)`, `set_hard_state`,
`apply_snapshot`, `compact(up_to)`. Two implementations: `MemStorage` for
tests, and `FileStorage` for production: a segmented append-only log with
the same checksummed record format as the engine's WAL (`src/wal.rs`), a
small `raft_state` JSON file for term/vote/commit replaced atomically, and
truncation on conflict implemented as "rewrite the tail segment".

## Snapshots and log compaction

When the log is longer than `snapshot_threshold` entries past the last
snapshot, the owner asks the state machine for a snapshot: for the KV
state machine that is an engine checkpoint, hard links of every live
SSTable plus a MANIFEST copy, tagged with `applied_index`. The log is then
compacted up to that index. A follower too far behind receives
`Snapshot` messages carrying the checkpoint's files in chunks, replaces its
engine directory and resumes appends from `last_index + 1`.

## Membership

Single-server changes only (add or remove one voter per committed change),
which are safe without joint consensus. A new node joins as a learner
(receives the log, does not vote) until it has caught up, then is promoted.
This is what range rebalancing uses: add learner on the destination, wait
for catch-up, promote, remove from the source, transfer leadership away if
needed.

## Correctness properties the simulation checks

Election safety (at most one leader per term), log matching (same index
and term means same entry and same prefix), leader completeness (committed
entries appear in every later leader's log), state machine safety (no two
nodes apply different entries at the same index), and client-visible
linearizability of put/get histories on a small key space through the
Wing-Gong-Lamport checker in `tests/linearizability.rs`.

## Targets (Mar to May)

Three and five node groups; zero safety violations over 10 hours of
fault injection; failover under 2 seconds (election timeout 150 to 300 ms
at a 10 ms tick, so expected failover is one to two timeouts plus the
heartbeat that reveals the new leader).

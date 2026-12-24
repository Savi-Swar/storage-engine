# Raft replication

Status: implemented, December 2026. Core in `src/raft/` (`node.rs`, `log.rs`,
`storage.rs`, `file_storage.rs`, `codec.rs`), server in `src/replicated/`,
simulator in `tests/raft_sim.rs`, real-process cluster test in
`tests/cluster.rs`. The sections below describe what is built; deviations
from the first design are called out inline.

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

The server loop ticks when a tick is due. A pass that ticks right after a
pass that also ticked (the loop is behind the clock) then reads whatever is
queued too; otherwise a tick pass leaves the queue to the next pass, whose
one log sync covers the batch. Until Dec 20 a pass that ticked never read,
so once every pass took longer than a tick, every pass ticked and the
replica stopped reading client requests, Raft messages and its own
shutdown. The chaos disk stall (`Chaos { disk_stall_ms }`) does that: it
sleeps in every `process_ready`, a leader's heartbeat-only passes
included, and `tests/slow_disk.rs` sets it to 20 ms against a 5 ms tick.
A real slow fsync does not: the log syncs only after a write, so a slow
writing pass is followed by a fast tick pass, which main's loop also
survived. No production path is known. Reading on every tick pass, not
only when behind, cost 4.5% of TPC-C throughput on a runner (more,
smaller syncs); no test tells the two apart.

The other way round, a deep queue must not hold off the ticks. A pass reads
at most 1,024 events and stops once the next tick is due. Before Dec 20
only the count bounded it, and 100,000 gets pipelined at a leader let it
run about 6% of its due ticks, so its followers elected another leader;
the same test file checks that the leader runs at least 60% of them
through such a flood (0.96 to 1.00 measured).

Until Dec 20 those 100,000 gets each
started a read-index round, a heartbeat to every follower, and on a 4-vCPU
runner the leader answered no status request for more than 18 s after them.
The server now asks for one read index per pass, covering every read the
pass admitted (`Server::issue_reads`); each read arrived before its round
started, so the index Raft confirms covers it. Serving the reads that are
ready stops at the next tick too, past a floor of 64 a call, so one large
batch cannot hold off a heartbeat (`Status.late_serves_peak`, the most
reads a call served once its tick was due, stays at 64). On the same runner, over three A/B
runs, the flood took 1.16 to 1.23 s against 10.82 to 14.36 s on main. The
leader answered every status probe through it, the slowest in 42 ms, and
sent 0.26 to 0.39 Raft messages a get against 2.07 to 2.09 on main in
the two runs that read main's counts (`results/readflood/2026-12-20-read-batching/outcome.md`).
That was before admission control. At its head, rerun with one client
across three servers on one runner, the flood took 1.40 to 1.49 s, against
1.32 to 1.49 s for read batching alone and 12.71 to 15.21 s before it. That
runner's queue never reached the bound, so no get was refused. On a Mac,
and in the 16 KiB slow-disk flood on hosted macOS, gets were refused and
resent; every get was still answered
(`results/readflood/2026-12-21-admission-recheck/outcome.md`).

Admission control (Dec 21) bounds what a burst can queue and hold. Each
replica keeps at most `MAX_QUEUED_REQUESTS` (4,096) client requests
waiting in its event queue; past that, the connection's reader answers a
new request `Overloaded` itself, off the server loop. A status request is
always queued, so it waits behind at most 4,096 requests. A leader holds
at most `MAX_PENDING_WRITES` (4,096) client writes proposed and not yet
answered: past that, the loop refuses a new one before proposing it, and
the readers refuse client writes too while the loop's last published
count (`Admission::pending_writes`) is at the bound, so a burst's
refusals do not take the loop's time. Admin writes are never refused.
`Overloaded` means nothing was logged; the library client retries it
after a backoff with the same session number.

Applying is what a burst of writes costs the loop: each committed entry
is its own engine write. With both bounds but applying unbounded, 100,000
pipelined puts left a leader 2% to 8% of its ticks on a Mac. So
`process_ready` applies committed entries until the next tick is due,
past a floor of one, and leaves the rest committed for the next Ready (as
the `hold_apply` failpoint defers all of them); a pass starts no further
Raft round once the tick is due, and runs again without waiting while
entries are left. The server counts, per pass, the entries applied and the
Raft rounds started once the tick was due; both stay at most 1, and
`tests/admission.rs` asserts that under a 100,000-put burst, along with
both admission bounds. It also checks the share of ticks the leader ran, as
a smoke check only: that share follows how much CPU the leader's thread
gets (0.95 to 1.01 on hosted Ubuntu, 0.37 to 0.74 on hosted macOS, 0.14
under 24 busy loops; main's leader 0.05 to 0.06 on Linux). The A/B
against main at production settings, and one against the bounds without
bounded applying, are in
`results/writeflood/2026-12-21-admission/outcome.md`.

A read joins only a round issued after it arrived. `tests/stale_read.rs`
builds the interleaving that breaks this on real nodes: a follower's round
is answered by the leader, a write is acknowledged, a second read is
admitted, and only then does the first round's answer reach the follower,
whose applied index is held before the write (the in-process failpoints
`hold_raft_in` and `hold_apply`). The second read must wait for the write.
A read that joined the round in flight answered the old value there; the
simulator had found the same only at one seed outside the suite's range.

## Messages

`Vote{term, last_log_index, last_log_term, pre_vote}`, `VoteResp{term,
granted, pre_vote}`, `Append{term, prev_log_index, prev_log_term, entries,
leader_commit}`, `AppendResp{term, success, match_index, hint_index,
hint_term}`, `Heartbeat{term, commit, count}`, `HeartbeatResp{term, count}`,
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

The leader sends a follower one append at a time while it looks for where
the two logs agree (a probe), then up to 64 appends ahead of the
acknowledgements, then nothing more until one comes back. An append
carries up to 256 entries and up to 1 MiB of entry data, whichever comes
first, and always at least one entry, so a larger entry goes alone. Each
Raft message is one frame on the wire and the transport refuses a frame
over 256 MiB, so without the byte limit a follower that had fallen behind
256 large writes could be sent an append it would never accept, again and
again. The cap limits what is sent, not what is read: the leader still
reads up to 256 entries from its log and drops those that do not fit, so
with large entries an append reads far more than it sends (a byte limit
on `Storage::entries` would fix that). A snapshot is still sent as one
message, whatever its size. No transport
failure is reported to it, so a lost append or a lost acknowledgement has
to be noticed some other way, and heartbeats do that. Each heartbeat
carries a count, and the follower's reply carries it back. A follower
answers in the order it was sent to, so the reply to a heartbeat that the
leader sent after an append, arriving with no acknowledgement of that
append before it, means the append or its acknowledgement was lost: the
leader sends again. The reply to an earlier heartbeat means nothing of the
kind, and the leader does nothing. The same rule decides when to give up
on a snapshot in flight.

## Reads

Linearizable reads use ReadIndex: the leader records `commit_index`,
confirms it is still leader with one heartbeat round, and the read is
served once `applied_index >= that commit_index`. Followers forward
`ReadIndex` to the leader and serve locally once their apply catches up
(follower reads). A lease-based variant that skips the heartbeat round is a
knob for later; it depends on bounded clock drift, which the Jepsen harness
has a clock-skew nemesis for.

## Client sessions (exactly-once writes)

A write that times out may still commit, and the client retries it. A
blind `put` applied twice is not harmless: if another client's write
lands between the two applies, readers see the first value, then the
other, then the first again, which no single order of the three writes
explains. So each client follows the Raft dissertation (section 6.3):

- A `Client` (or `ShardedClient`, one session across all its shards)
  picks a random 64-bit session id and numbers its writes; every attempt
  of one write carries the same number. A client has one call in flight
  (`&mut self`), so numbers arrive in order.
- The id and number travel in the log entry (an optional trailer, so
  entries written before sessions still decode). At apply time a write
  whose number is not above the session's last applied number is
  acknowledged and skipped. The decision uses only applied state, so
  every replica makes the same one.
- The table is engine rows under `\x00\x00rkv/s/` (last number and the
  log index it was applied at), written after the entry's operations so
  a crash leaves either both or neither. It is in snapshots, a split's
  child inherits it through the hard-linked tables, and a merge copies the
  frozen right shard's rows into the left one, taking the maximum.
- At most `MAX_SESSIONS` sessions per shard; a new one past that evicts
  the session with the oldest last write. A retry from an evicted session
  is applied again, as in the dissertation.

`tests/cluster.rs` and `tests/rebalance.rs` retry a write after another
client overwrote it: on a replica restored from a snapshot, after a full
restart, on a split's child, and on the left shard after a merge. Each of
the three mechanisms (the check, the snapshot rows, the merge copy) was
removed in turn to check that its test fails without it.

## Log storage

`Storage` trait: `initial_state() -> (hard_state, conf_state)`,
`entries(lo, hi)`, `term(idx)`, `first_index`, `last_index`, `snapshot()`.
Mutation goes through the concrete type: `append(entries)` (truncating a
conflicting suffix), `set_hard_state`, `apply_snapshot`, `create_snapshot`,
`compact(up_to)`, `sync`. Two implementations: `MemStorage` for the
simulator and `FileStorage` for the server.

`FileStorage` (deviation from the design: one file, not segments) is a
single append-only file of `crc32 | len | kind | payload` records: kind 1
hard state, kind 2 an entry batch whose first index also says where to
truncate, kind 3 a snapshot (meta plus state-machine bytes). Open replays
the file and cuts a torn tail at the first bad length or checksum; a fresh
log starts with a snapshot record at index 0 that carries the initial
membership. When the file grows past 64 MiB (or on compaction or snapshot
install) it is rewritten as snapshot + hard state + remaining entries into
a temp file, fsynced, renamed over the old one, directory fsynced. `sync`
is one `fsync` per `Ready`, called by the server after persisting and
before sending, which is the rule that keeps votes and acknowledgements
durable across a crash.

Two things about that sync.

**The commit index does not ask for one.** A hard state record that
moves only the commit index is written and left for the next sync that
entries, a term or a vote ask for. Raft's commit index is volatile state:
a restart may begin from an older one and learns the rest from the
leader. The state machine can then hold more than the stored commit index
says is committed, so `RawNode::set_applied` raises the commit index to
what was applied before anything is delivered again. Negative control:
`RKV_BREAK=raft-sync-commit-index` restores the sync.

**A shared flush on macOS** (`rkv server --shared-flush <path>`, off by
default; `src/shared_flush.rs`). There a sync that survives power loss is
`F_FULLFSYNC`, which flushes the drive's whole cache and takes about 4 ms
on the laptop however many files ask, so 18 logs each flushing for
themselves share about 500 flushes a second. With the option, a log
first calls plain `fsync` on its own file, which hands the data to the
drive, then takes a lock on one small file shared by every process on
that drive. Two counters in that file say which flush has started and
which has finished. If a flush that started after this log's `fsync` has
finished, the log is covered and returns; otherwise it runs the next
flush itself. The file is written before each flush, because
`F_FULLFSYNC` on a file with nothing new returns without flushing. It
assumes what Apple documents: that a full flush on one file makes
durable everything already handed to the same drive. That is wider than
it sounds: the plain `fsync` must have handed the drive not only the
log's new bytes but the file's new length and extents, since the flush
that covers the log is asked for on another file. No power-loss test
backs any of that here, and every laptop figure measured with the option
carries that caveat. Nothing checks that the flush file is on the same
volume as the logs; pointing it at another drive would make the logs'
syncs plain `fsync`s. Off Apple targets the option changes nothing.

Measured on Dec 24 (`results/tpcc/2026-12-24-laptop-shared-flush/outcome.md`,
no power-loss test): the TPC-C workload on the laptop commits 3,604,
3,618 and 6,424 New-Orders a minute with the option against main's 533,
554 and 696, on 261, 261 and 441 full flushes a second. The third
seed's higher rate is not explained; the median, 3,618, is the figure to
quote.

## Snapshots and log compaction

When `applied - first_index` passes `snapshot_threshold` (10,000 by default,
50 in the cluster test) the server dumps the engine's live keys, records the
snapshot in the log with the current membership, and compacts the log up to
`applied`. A follower whose `next_index` is below `first_index` receives one
`InstallSnapshot` with the whole payload; it replaces its Raft log, drops
and reopens its engine directory, loads the pairs and stores the applied
index. This is the simple version; the engine-checkpoint snapshot (hard
links of live SSTables plus a MANIFEST copy, shipped in chunks) is the
Mar to May item and will replace the dump without changing the protocol.

The applied index itself lives in the engine under the reserved key
`\x00\x00rkv/applied`, written after each batch of committed entries. A
restart reads it and tells the core (`RawNode::set_applied`) so only
entries the engine never saw are re-delivered; re-applying a put or delete
twice is harmless, which is what makes a crash between the engine write
and the marker write safe.

## Membership

Single-server changes only (add or remove one voter per committed change),
which are safe without joint consensus. A new node joins as a learner
(receives the log, does not vote) until it has caught up, then is promoted.
This is what range rebalancing uses: add learner on the destination, wait
for catch-up, promote, remove from the source, transfer leadership away if
needed.

### Replica incarnations

A replica removed from a group and later re-created on the same node
keeps its node id but starts with a fresh directory, an empty log and no
vote. Messages still in flight for the old replica, or from it, are about
state that no longer exists: a heartbeat's commit index was computed from
the old replica's log (it killed the new one before a fix that ignores it),
and a vote request, append or snapshot could be applied to the wrong log.
So every replica has an incarnation, the wall-clock time in nanoseconds
when its directory was created (`<shard dir>/incarnation`, kept across
restarts), and every Raft message carries the sender's incarnation and
the receiver's as the sender knows it (0 while unknown, and in messages
from older binaries). A replica drops a message addressed to another
incarnation of itself and answers `WrongIncarnation`, which tells the
sender its current one; a node drops messages from an earlier
incarnation of the sender; and a leader that learns of a newer
incarnation of a peer forgets what it knew of that peer's log and probes
it from scratch. A clock rather than a counter, so that a node whose disk
was wiped still comes back later than its old replicas; it assumes the
clock does not step back across a re-creation.

This does not make an amnesiac voter safe: a voter that lost its state
and restarted in place (same directory) keeps its incarnation, and one
re-created as a voter could vote again in a term it already voted in.
Replicas are re-created as learners (`move_replica` adds them as learners
first), which never vote.

The two fields trail each message and are optional on the read side, so a
new node decodes an old node's messages. The reverse does not hold: an
older binary rejects a frame with trailing bytes, so in a cluster that mixes
versions the old nodes drop everything the new ones send. Rolling upgrades
across this change are not supported; upgrade every node of a cluster
together.

## Correctness properties the simulation checks

Election safety (at most one leader per term), log matching (same index
and term means same entry and same prefix), leader completeness (committed
entries appear in every later leader's log), state machine safety (no two
nodes apply different entries at the same index), and client-visible
linearizability of put/get histories on a small key space through the
Wing-Gong-Lamport checker in `src/linearizability.rs`.

## What the tests found

Three bugs surfaced only once reads were routed through followers in the
simulator (half of all reads) and through a real follower in the cluster
test: the leader pushed a forwarded `ReadIndex` into its own `read_states`
instead of answering the follower; a follower re-forwarded a request that
had been forwarded to it, so two followers with stale leader hints bounced
it forever; and the linearizability checker's search went exponential in
the number of unresponded writes, which the follower reads made visible
(fixed by dropping unresponded writes that no read ever observed, sound
because write values are unique).

A soak probe on a runner (Dec 8, three nodes, 180 s of client load, one
node at a time stopped for up to 13.7 s, 11 stops) found the leader sending
a slow follower the same entries once per heartbeat reply. A stopped node
does not read its socket, so heartbeats queue; when it wakes it answers all
of them at once, and the leader treated every reply as a reason to send
from its `next` again: it cleared a probe that was still waiting, reset a
full pipeline, and counted the reply against a snapshot in flight. Each
reply cost up to 256 entries. In the probe the three nodes
received 1,493, 1,846 and 2,919 MB of appends, one node's unread inbox
reached 931 MB, and the largest resident size was 920 MB. The fix is the
heartbeat count above. With its first version (since then an empty append
records the count too), on the same seed and the same 11 stall durations
(which node stalled differed in 4 of them), the nodes received 156, 154 and 161 MB of appends, the largest inbox was
4.4 MB and the largest resident size 157 MB. Both runs passed every check.
The two runs were on different runners, one run each, so the client's
write counts (398,518 before, 342,076 after) are not a throughput
comparison; none was measured. The unit tests in `src/raft/node.rs` hold a
follower's replies back and count what the leader sends: each of 40
entries goes out once, a full window is sent
once, a snapshot in flight is not given up on, and a lost append is still
sent again after the next heartbeat, with or without a count in the reply.
The probe's files are in `results/evidence/repro/2026-12-08-raft-resend/`.

Measured so far (Dec 3, 2026, Apple M4, debug build for the simulator,
release for the sweep):

| Check | Result | Load average |
|---|---|---|
| 40 three-node + 21 five-node seeds x 1,500 steps, in `cargo test` | 0 safety violations, 0 linearizability violations, ~12 s | 2.6 |
| 2,000 three-node + 500 five-node seeds x 2,000 steps (ignored test, release), code of Dec 3 | 0 violations; 10,555 partitions, 8,983 crashes, 10,530 elections, 706,940 ops completed; 100.5 s (`results/evidence/raft-sweep.jsonl`) | 6.1 at start, 4.2 at end (own test runs just before) |
| Cluster: first write after stopping the leader (5 ms tick, 10-tick election) | median 120 ms, 64 to 591 ms over 10 runs (`results/evidence/summary.json`; an earlier single run printed 65 ms) | see summary |
| Cluster: lagging node caught up by snapshot at threshold 50 | 1 install, all 300 keys readable from that node | 2.9 |

An earlier sweep (378 s, output not kept) ran before the follower-read
changes; the row above is the rerun on the code of Dec 3, run that day in
the benchmark slot. It has not been rerun since; later changes moved
every `raft_sim` schedule (most recently, on Dec 24, mixing each
replica's election timer with its id: `RawNode::new`'s seed had been
linear in the id).

## Targets (Mar to May)

Three and five node groups; zero safety violations over 10 hours of
fault injection; failover under 2 seconds (election timeout 150 to 300 ms
at a 10 ms tick, so expected failover is one to two timeouts plus the
heartbeat that reveals the new leader).

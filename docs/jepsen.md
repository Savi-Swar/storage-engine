# Fault-injection and correctness harness

Status: both layers exist, December 2026. Layer 1 is `tests/raft_sim.rs`
with the checker in `src/linearizability.rs`; layer 2 is `src/bin/jepsen.rs`
driving real `rkv` processes. The long runs now run as campaigns on
GitHub's runners (`.github/workflows/campaign.yml`): 10 hours of the
linear mode, 50 hours of the transactional mode and 10 hours of the
learner mode, each summarised under `results/evidence/campaigns/` and in
the README with the numbers checked against those files.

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
  The checker is a Wing-Gong-Lamport search (`src/linearizability.rs`).
  It cuts each key's history where no operation is in flight and searches
  each segment on its own. Since 2026-12-13 a segment's search costs what
  its concurrency is, not what its length is. Before that it kept a flag
  per event in every state, cubic time in the segment's length. That was
  fine while segments were short, and it could not finish a 600 s run of
  the `split` nemesis, where one slow write overlaps thousands of reads of
  the same key: 19 minutes without a verdict on one laptop run, against
  0.31 s for a run of the same kind (899,543 events) with the new search.
  A search gives up as "unknown", never as a violation, after 2,000,000
  states or once the states it holds pass about 256 MB (a state holds its
  waiting operations, so the count alone does not bound memory when very
  many are in flight). The old search is kept as the reference, and
  30,000 random segments get the same answer from both. A second checker
  with no search in it (`src/zone_check.rs`) gives a verdict for any
  history, including one the search leaves undecided. What shows the new
  search can fail is under "Checking the checker" below.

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
- `stall`: 200 ms sleep before every log sync on one node for 1 to 3 s;
- `skew` (not in the default set): step one node's wall clock to a new
  offset from the host's, through its chaos endpoint
  (`RequestKind::ClockSkew`). How, exactly: an offset added inside the
  process to every wall-clock read (`rt::system_time`, via
  `rt::set_wall_skew`), not libfaketime and not the host clock. Steps
  only, no drift: the skewed clock runs at the host's rate. Each step
  draws the node's new offset uniformly from +1 to +600 s (a quarter of
  steps), -1 to -600 s (half) or exactly 0 (a quarter). A paused
  node is not stepped (a resumed process would keep its old clock). The monotonic
  clock that drives Raft's timers is untouched. The offset stays with the node
  through kills, as a stepped host clock would: the restart gets
  `rkv server --clock-skew-ms`. The final heal sets every clock straight.
  The wall clock feeds the timestamp oracle (shard 0's leader puts its
  clock into each timestamp, never below the last one). Its negative
  control, `RKV_BREAK=tso-trusts-clock`, keeps the counter only within
  one millisecond and otherwise takes the leader's clock even when it is
  behind: timestamps then go backwards whenever shard 0's leader has a
  clock behind the last timestamp, which must show as an SI violation or
  a wrong total. Prediction, addendum and short-run results:
  `results/evidence/campaigns/skew/`;
- `split` (register mode, not in the default set; added 2026-12-13):
  splits shard 0 at a random register key, and on its next turn merges
  the right half back. Every register client routes through its own
  `ShardedClient`, starting from the one-shard map and learning splits
  only from `WrongShard` replies, so its map is stale after every split;
  one reader per voter stays on that node's shard 0 (as with
  `--pinned-readers`), so followers serve reads across the split. The
  per-key linearizability check is unchanged: a read admitted before a
  split and served after it, or a client whose map has a hole, must not
  return a wrong value. Each split takes a new shard id and port, so with
  this nemesis nodes sit 64 ports apart and a run splits at most 63
  times. Partitions and stalls reach shard 0's servers only; kills and
  pauses hit every shard of a node. The run merges back to one shard
  before the final-state check, and fails if it cannot. On main before
  PR 125 a 120 s run of this nemesis (seed 1, 4 splits and 4 merges) came
  out not linearizable: a read answered "absent" for a key that had a
  value. The same seed with the fixes is linearizable. Both were single
  local runs;
- apply errors (every nemesis, added 2026-12-13): a replica that refuses,
  at apply, a request that passed admission answers the client with the
  error and logs a line with `APPLY-ERROR`. Admission is meant to refuse
  such a request first, so the report counts those lines over the node
  logs (`apply_errors`) and a run with any is not a pass (it is listed
  under `sanity_failures`). The simulator fails a seed the same way, and
  the cluster tests fail if their process counted one. The report also
  breaks the rejected operations down by reply (`stats.rejected_kinds`);
- two switches for forcing a negative control's path. `--pinned-readers`
  (register mode) adds one reader per voter that never leaves its node, as
  the learner nemesis always does, so followers and deposed leaders serve
  reads, not only the current leader. `--lock-ttl-ms` (txn mode, default
  3000) shortens how long a transaction's locks live, so readers roll back
  live transactions. A negative-controls build logs each firing of its
  planted bug (`RKV_BREAK <what> fired <n> times`), and the report adds
  them up as `rkv_break_fired`: a control that was not caught then shows
  whether its bug ever fired;
- `learner` (not in the default set): a spare node, started empty with
  `--join`, is added to shard 0 as a Raft learner; the shard's leader and
  the learner are cut off from the other voters for 1 to 4 s; then the cut
  heals and the learner is removed and its replica retired, and the cycle
  repeats. With this nemesis, one extra client per voter only reads and
  never leaves its node. A client that follows the leader hangs on its next
  write to the cut-off leader and moves on, so without these pinned
  readers nobody reads from the old leader after the new one takes
  writes. `--no-check-quorum` (test-only, never a production setting) starts
  the nodes with Raft check-quorum off, so the cut-off leader stays leader
  for the whole cut instead of about 150 ms. Reads must stay linearizable either way: check-quorum
  bounds how long a deposed leader leads, and read safety must not rest
  on that timing.

Actions run 47560422215 (one runner, 60 s runs, 4 clients plus the
pinned readers; reports in `results/evidence/jepsen-learner/run-47560422215/`.
Each report's `params` records `check_quorum`, `negative_controls_build`
and `rkv_break`, and `scripts/test_jepsen_learner_evidence.py` checks them
against the file names):

| Build | check-quorum | Seeds | Learner cycles | Verdict |
| --- | --- | --- | --- | --- |
| normal | off | 1, 2, 3 | 16, 16, 13 | linearizable, every run |
| normal | on | 1, 2 | 16, 16 | linearizable, every run |
| `RKV_BREAK=learner-read-quorum` | off | 1 (30 s) | | stale read, exit 1 (`results/evidence/jepsen/negative-learner-read-quorum.json`) |
| `RKV_BREAK=learner-read-quorum` | on | 1, 2, 3 | 16, 16, 13 | linearizable: not caught |

With check-quorum on, the broken server passed all three runs: the
cut-off leader steps down within about 150 ms, before the majority has
elected a new leader and taken writes, so this workload never sees the
stale read. A campaign that is meant to cover this class of bug has to
run the learner nemesis with `--no-check-quorum`.

The campaign workflow has a learner mode for that
(`campaign/learner-<hours>h-<jobs>j`): every chunk runs
`--nemesis learner --no-check-quorum`, and after the matrix one more chunk
of the same length runs on the `RKV_BREAK=learner-read-quorum` build. The
campaign fails unless that chunk comes out not linearizable (exit 1), so
its result shows the nemesis and checker would have caught the bug at the
campaign's own chunk length. The node-liveness check covers the spare
(node 4) as well. The first 10-hour learner campaign (Actions run
47623620255) was clean, and its negative-control chunk was caught
(`results/evidence/campaigns/learner-10h/`; counts in the README).

The split nemesis has a campaign mode too
(`campaign/linear-split-<hours>h-<jobs>j`): every chunk runs
`--nemesis split,kill,pause,partition,stall`, and the control chunk runs
on the `RKV_BREAK=reads-skip-serve-bounds` build, a replica that serves a
read admitted before a split with no second look at its bounds (main's
behaviour before PR 125). The summary counts acknowledged splits and
merges (`faults_by_type.split`, `.merge`) apart from the ones the admin
gave up on under a fault (`split_failed`, `merge_failed`; one of those may
still have gone through). The prediction for the first campaign was
committed before the mode existed
(`results/evidence/campaigns/split/prediction.md`).

### Checking the checker

A register run can be checked again later, and the checker is held
against other evidence:

- `--save-history` writes the history as text before the check
  (`<out>/<ts>.history`, one event per line). Campaign chunks use it and
  upload the history, gzipped, when a chunk does not exit 0.
- Every register run also counts violations that need no search (the
  oracle, `definite_violations`): reads answered "absent" after an
  acknowledged write, reads that returned a value after a later write had
  been acknowledged, and acknowledged writes such a read skipped that no
  read returned. The counts are in the report under `oracle`. They are a
  floor, not a second verdict: anything it flags is wrong, and it finds
  those three shapes only.
- Every register run also runs a second checker, the zone test of
  Gibbons and Korach (`src/zone_check.rs`). It shares no code with the
  search, needs no budget and decides any history in n log n, but gives
  a verdict only, not the place. The report has it under `zone_test`.
- The three make one verdict (`combined_verdict`). A history the search
  passed or could not decide, and that the oracle flags or the zone test
  refuses, is reported as a violation. If the search and the zone test
  give different verdicts the report says `"checkers_agree": false`, and
  a campaign counts that chunk as anomalous whatever its verdict.
- `jepsen --recheck FILE` reads a saved history and prints, per key, the
  checker's verdict, the zone test's and the oracle's counts. On a key
  the checker refuses it goes on past the first refused segment (the
  walk is run again without that segment's reads) and reports how many
  segments it refuses and how many of the oracle's reads lie in them.
  `--reference` also runs the replaced search on every segment of at
  most `--reference-max` events (1,000) and compares the two. `--plant N`
  changes a clean history N times, once at a time (a read to "absent", a
  read to an overwritten value, a write no read sees, a read to the
  value of a write invoked near it), keeps a change only if the zone
  test then refuses the history, and requires the checker to refuse it
  too. `--segments-out DIR` writes each key's first failing segment. It
  exits 1 if the checker passes anything the oracle flags, if the
  searches differ, if the zone test's verdict differs from the
  checker's, or if a planted violation passes, and 3 if a key is
  undecided: the search ran out of budget and neither the oracle nor the
  zone test refuses the key. Each key's `verdict` is the three checks as
  one, as a live run reports it.
- An undecided check ("unknown": the search ran out of budget) is not a
  pass, also when the zone test passes the history. A campaign lists
  such chunks under `unknown_chunks` and fails; `--recheck FILE --budget
  STATES` checks the saved history again with a larger budget (about 128
  bytes of memory per state) until it has a verdict. A claim of no
  anomalies needs every chunk decided.

The recorded validation of 2026-12-13 is in
`results/evidence/checker-validation/`, from eleven recorded runs:

- 809,254 segments were searched by both searches with no difference;
- the checker and the zone test gave the same verdict on all 55 keys;
- six runs against a server built from c4133f6 (main before PR 125) were
  all refused. In them the oracle counts 55 absent reads, 11 stale reads
  and 7 lost writes. The checker's first refused segments hold 31, 5 and
  3 of those; continued past each refusal, it refuses every segment that
  holds one of the oracle's reads;
- 1,200 of 1,200 planted violations were refused, 409 of them in
  segments too long for the old search and 179 of them not of the
  oracle's shapes.

The first failing segments of those runs are test fixtures
(`tests/fixtures/linearizability/`), so `cargo test` fails if the checker
stops refusing them. The limits are in that directory's README: 244 long
segments, with a third of all events, were searched by the new search
only, and for them the evidence is the zone test and the planted
violations.

The learner nemesis is checked against a broken server
(`scripts/negative-controls.sh`, `RKV_BREAK=learner-read-quorum`, built
only with the `negative-controls` feature). That server counts learners'
heartbeat replies toward a read quorum, the stale-read bug fixed in
67b627e, and the checker must flag it. The nemesis also found that a
retired replica re-created at the same address could be killed by a
heartbeat meant for its previous incarnation ("commit 256 beyond last
index 0").

At the end everything is healed and restarted, the clients drain, each key
is read from every node and the values must agree, and the full history
goes through the linearizability checker. The report
(`results/jepsen/<timestamp>.json`) records machine and load average
before and after, parameters, the nemesis schedule with timestamps, op
counts, and the verdict; the process exits 1 on a violation, 2 on a
final-state disagreement, and 3 when the run is inconclusive: too few
operations, a nemesis that never fired, or a register whose check ran out of
search budget (2 million states in one segment). The last is reported as
`"linearizable": null` with the history in `checker_unknown`, never as a
violation. In a campaign such a chunk is listed under `unknown_chunks`, not
`anomalous_chunks`, but like any non-zero exit it stops that job's later
chunks, keeps its node logs, and fails the summary: deliberately, since an
undecided check needs a person to rerun it offline with a larger budget. Clock skew is not injected at this layer yet (the
server's tick is wall-clock; the simulator covers skew).

### Transaction mode (`--txn`)

`jepsen --txn` splits the cluster into two shards at "m" (every node hosts
both; node i listens on `base + 10 (i - 1)` and its shard s on that + s),
writes starting balances to `--accounts` accounts that alternate between
the shards, and runs clients that either transfer a random amount between
two accounts (read both, write both, commit) or audit every balance in one
read-only snapshot. Partitions and stalls hit both shard servers of a node.

Each stored value is `<balance>:<writer start_ts>`, so every read names
the transaction it observed. After the run every transaction whose commit
got no answer is settled at its primary key (`ShardedClient::txn_outcome`:
committed with its timestamp, or rolled back), one last audit runs, and
`lsm::si_check` checks the whole history: every read returns the latest
version committed at or before the reader's start timestamp (no read of
uncommitted, aborted, future or stale data, so no fractured read across
shards), and no two committed writers of a key overlap (no lost update).
Every audit must also see the starting total. Exit 1 on any of these.

The harness was checked against two deliberately broken servers: reads
that ignore locks fail with a stale read, and a prewrite without the
first-committer-wins check fails with a lost update.

### Meta mode (`--meta`)

`jepsen --meta` (register mode, added 2026-12-16) keeps the shard map in
the meta group (`docs/sharding.md`, "Meta group") and changes it the way
an operator would, with `rkv` commands, while both the data nodes and the
meta group take faults:

```
jepsen --meta --nemesis split,admin-kill,admin-race,resume-race,kill,pause,partition,stall \
  --duration 60 --clients 4 --keys 5 --seed 1
```

It starts three `rkv meta-server --chaos` processes beside the data nodes
and installs the first map with `rkv init-map --meta`. Data node i listens
on `12000 + 1000 (i - 1)` and its shard s on that + s (shard ids are never
reused, and a long run hands out hundreds); meta replica j listens on
`11900 + j - 1` (`--base-port`, `--meta-port`). Those are clear of the
other modes' ports (7100 to 7355), so both kinds of run fit on one
machine at once.

The nemeses come in two kinds, each in its own thread, so a fault can
land in the middle of a split or merge (with the `split` nemesis outside
meta mode, the one nemesis thread does one thing at a time):

- The faults, `kill`, `pause`, `partition` and `stall`, as above. Each
  picks one of the data nodes and meta replicas. A partition cuts a data
  node off from the other data nodes on every shard in the newest map a
  reader has seen (a shard split off during the cut starts without it),
  or one meta replica off from the other two; a stall does the same per
  node. Faults do not overlap each other, so the meta group always keeps
  two replicas.
- The admin nemeses. Each turn reads the map and starts `rkv` child
  processes; an admin still running after 8 s is killed.
  - `split`: `rkv split --meta M regK` at a register key that does not
    start a shard yet, or `rkv merge --meta M L` for a shard with a right
    neighbour, left to finish. Shards are not merged back at the end.
  - `admin-kill`: the same, killed with `kill -9` at a moment drawn from
    its first 400 ms (about what a split or merge takes). The step may be
    claimed and not started, half done on the cluster, or done and not
    recorded.
  - `admin-race`: two admins started at once, half the time on the same
    key (or the same left shard) and half on two different ones.
  - `resume-race`: one admin with a `rkv resume --meta M` started up to
    300 ms after it, so one pending step has two runners.
  - Whenever the map read at the start of a turn has a step pending, the
    turn is `rkv resume --meta M` instead: one, two at once (with
    `resume-race`), or one that is killed in turn (with `admin-kill`).
  - The admins that are running when the run ends are killed too.

The clients are clients of the meta group (`ShardedClient::connect`,
`MetaRouted` in `src/bin/jepsen.rs`): each fetches the map when it
starts and again when a shard answers `WrongShard` or `Frozen` or does
not answer, so the client's map refresh runs under the same faults. The
report's `meta.client_map` sums over the clients: `fetches` (requests
for the map), `adopted` (fetches whose map the client took), `refreshed`
(`adopted` without each client's first fetch, which `connect` makes and
counts as adopted: the times a client replaced its map while it ran) and
`unanswered`. The reader
pinned to each node asks that node's replica of whichever shard the
newest map gives the key, so followers of every shard serve reads.

After the final heal, `rkv resume --meta` runs until it reports nothing
pending (it stops after two failures in a row, or two minutes). Then
every register is read through a `ShardedClient` that starts from the
final map, and those reads join the history. The linearizability check is
the one every register run gets, unchanged.

The map checks (`src/map_check.rs`; the report's `meta.map_checks`, each
`pass`, `fail` or `undecided` with what it looked at and what it found):

| Check | What must hold |
| --- | --- |
| `epoch_never_goes_back` | Three readers, one starting at each meta replica, read the map every 15 ms, and every other read the harness makes is recorded too. A read sent after another was answered never returns an older epoch (reads that overlap may come back in either order). A read that finds no map counts as epoch 0. |
| `one_map_per_epoch` | Two reads that return one epoch return the same map, and the next shard id never goes down from one epoch to a later one. |
| `client_epoch_never_goes_back` | After every request of a register client, the epoch of its map is not below the highest it has had, and at the end no client's epoch is above the final map's. Undecided if the map changed (a split, a merge, or a resume that finished one) and no client replaced its map after its first fetch (`client_map.refreshed` is 0). |
| `shards_cover_key_space_without_overlap` | In every map read: the shards are in key order, each ends where the next starts, the first starts at the beginning and the last runs to the end; no id twice; every replica on a known node. |
| `acknowledged_changes_recorded` | When an admin exits 0 it has printed the step it did. Once every admin of that turn has exited, the map is read again: a split's new shard must be there and start at the key, a merge's right shard must be gone, and the step must not be pending. |
| `nothing_pending_after_final_resume` | The final map has no pending step. |
| `final_map_matches_served_ranges` | For every shard in the final map, its leader's status shows the map's range and, as voters, exactly the map's replicas, with no learner and no merge in progress. Polled for up to 30 s in all: a status is not a linearizable read. |
| `acknowledged_writes_readable_through_final_map` | Every register reads through the final map, and the value read is not older than an acknowledged write (`final_read_problem`: not absent after an acknowledged write, not a value nobody wrote, not a value whose write was acknowledged before a later acknowledged write was sent). |

The registers are also compared replica by replica, as in every register
run, on the replicas of the shard the final map gives each key; that
comparison is skipped (`meta.final_state_compared: false`) when a check
of the final map failed or was undecided, since the map then does not
say where a key lives.

A failed check is a violation and the run exits 1 (`MAP VIOLATION` on
stderr). A check that could not be made (the final map could not be
read, a shard had no leader, an acknowledged change could not be looked
up, nothing to check) is `undecided`, is listed under `sanity_failures`
and exits 3, as does a run with admin nemeses in which no split, merge
or resume went through.

The report's `meta.admin` counts what happened: `splits` and `merges`
(admins that exited 0), `resumes` (a resume that finished a step) and
`resumes_nothing_pending`, `admin_kills` (killed while running;
`admin_kills_too_late` when the admin had already exited),
`deadline_kills`, `stop_kills`, the races by kind, `failures` by kind of
error, `slowest_admin_ms`, and `meta_replica_faults` by nemesis. Each
admin's command, run time, exit code and first line of output is in
`nemesis_schedule`. An admin ended by a signal the harness did not send
(the `rkv` command crashed, or something outside the run killed it) is
listed in `died_of_signal` and under `node_problems`, and the run exits 4
like one whose node exited on its own. A violation outranks an invalid
run: with a failed map check (or a history that is not linearizable)
beside such a node problem the run exits 1, not 4. `cas_conflicts` is `null`: the `rkv` commands do not
print how many of their CASes lost, so the harness cannot see them.

Two runners of one pending merge, tolerated and counted: the slower
one's `MergeEnd` is refused with `no merge in progress` once the
faster's has applied. Since PR 148 the admin then waits for the map to
record the step and exits 0; before it, and still when that wait runs
out, it exits with `no merge in progress ... it stays pending`. When an
admin exits with that error the harness reads the map again:
`merge_double_run_tolerated` counts the times it showed the merge
recorded and nothing pending, `merge_double_run_still_pending` the times
it did not (the next turn's resume then finishes it), and
`merge_double_run_unread` the times the map could not be read. None of
these fails the run by itself; a step that is never finished fails
`nothing_pending_after_final_resume`.

The negative control is `RKV_BREAK=map-cas-overwrites` (built only with
the `negative-controls` feature): the meta group installs every CAS,
whatever epoch it expected, so an admin that lost a race overwrites the
winner's claim and both act on the cluster from one map.
`scripts/meta-negative-control.sh` runs it under `admin-race` with five
keys and requires exit 1 with a failed map check and a firing count
above zero, then runs the same seed without the break and requires exit
0 with every check passing. Two admins racing on the same key plan the
same step, so that overwrite changes nothing; it takes a race on two
different keys to show.

What meta mode does not do: replicas are never moved (`rebalance`, `move-replica`,
`add-node` are not exercised, so every shard stays on every node);
`resume --abandon` is never used; the learner and skew nemeses and
`--txn` are not combined with it. No map check asks every replica the
final map lists: `final_map_matches_served_ranges` asks each shard's
leader. A replica that never came up is found only by the comparison of
the registers replica by replica (exit 2, "final state differs"), which
is how a node that missed a split of a shard merged away before it came
back showed in CI (job 154629374707: its replica of the split's child
never started; fixed by PR 155).

Covered by unit tests in `src/map_check.rs` and `src/bin/jepsen.rs`: each
check's rule, the report's verdict lists, `settle`, `wait_admins` and the
recording of a map read. Covered only by real runs (the CI step and the
negative control): the glue of `final_checks` (the resume loop, asking
the leaders, the final reads), of `after` (the read of the map behind
`acknowledged_changes_recorded`) and of `MetaRouted::seen` (a client's
epoch after each request). Covered by no committed check: `main`'s exit
wiring of `ends_invalid` (that a violation beside a node problem exits 1,
not 4); the function itself is unit-tested, and a run with a foreign
signal on the negative-control build exited 1 by hand, but neither CI
nor the negative control has a node problem beside a violation.

The Q2 target is 10 hours, zero violations; Q3 is 50 hours total including
snapshot-isolation anomaly checking. Every run records the machine, the
load average, the seed or wall-clock window, and the nemesis schedule.

## What this does not prove

Simulation finds protocol bugs, not kernel or disk bugs: the storage traits
are exercised with real files only in the crash tests. There is no
byzantine behaviour model. Linearizability is checked per key, not across
keys (that is the transactional checker's job).

# First elections waited for in ticks (2026-12-23)

## Problem

PR 186's sweep found nine `cl.election_tick = 400` sites: a first election
of 400 to 799 ticks (2.0 to 4.0 s at the tests' 5 ms ticks) followed by a
first request under a 20 s client timeout (30 s in `stale_read.rs`). On
hosted macOS, where ticks run about 5x late, that election alone takes 10
to 20 s, and those tests took 12 to 13 s against Ubuntu's 2.6 to 3.2 s:
about 1.6x headroom, under the 2x bar. Two more such elections, found by
the injection below, are the first of a split's child shard
(`leader_status.rs` shard 1, `rebalance.rs` each round's new shard).

## Fix

`Cluster::wait_for_leader(shard)` (tests/common/mod.rs) waits until some
replica of the shard is leader. It fails only after every replica has run
`ELECTION_ROUNDS` (10) election timeouts of ticks (each under
`2 * election_tick`), and a 600 s wall backstop catches a replica that
stopped ticking. The nine sites call it after starting their nodes; the
two child-shard sites call it before first use. In `rebalance.rs` round 1
the routed put is redirected to the new shard while it elects: if it
fails with "has no leader" (the answer to the client's last attempt in
its 20 s), the test waits in ticks and puts again. The second put is a
new write, not a session retry (the client numbers every call), and it
is harmless: it writes the same key and value, so the stored row is the
same whether the first put landed or not.

## Evidence (local, Mac, Apple Silicon)

`slow_ticks.py` (in results/txn-wait-in-ticks/2026-12-23/, now taking the
factor as an argument) with `12 --until-leader` slows a replica's ticks
12x only while it knows no leader: every election runs 12x late (24 to
48 s), 2.4x or more past hosted macOS's 5x, and everything else at speed.

| binary | before (PR 186 head fbd708d), 12x | after, 12x | after, plain |
|---|---|---|---|
| admission | 0 of 3, all "has no leader" at the first put | 3 of 3, 34.52 s | 3 of 3, 6.58 s |
| slow_disk | 0 of 2, same | 2 of 2, 27.88 s | 2 of 2, 4.34 s |
| stale_read | 1 of 2 (the 30 s timeout outlasted one election) | 2 of 2, 33.54 s | 2 of 2, 3.36 s |
| leader_status | 0 of 1, first put | 1 of 1, 64.76 s | 1 of 1, 6.47 s |
| rebalance | 13 of 14, first put | 14 of 14, 170.07 s | 14 of 14, 26.32 s |

Files: `before-12x-*.txt`, `after-12x-*.txt`, `after-plain-*.txt`. The
first cut waited only at node start; with it, leader_status still failed
at shard 1 (`first-cut-12x-leader_status.txt`: a panic at that cut's
`tests/leader_status.rs:119`) and rebalance at its new shard
(`first-cut-12x-rebalance.txt`: that cut's `tests/rebalance.rs:1134`),
then at round 1's redirected put (`second-cut-12x-rebalance.txt`: that
cut's `tests/rebalance.rs:1121`). Those led to the two child-shard waits
and the retry. The line numbers are the source lines the logs' panics
name at each cut, not lines of the logs.

Mutants, re-run with the exit status captured right after each command
(`rc.txt`, which also has each command's wall time):

- `ELECTION_ROUNDS = 0`: rc 101, admission 0 of 3, failing at once with
  "shard 0 has no leader after 2 ticks on every replica (bound 0)"
  (`mutant-bound-zero-admission.txt`).
- `wait_for_leader` returns at once, 12x elections: rc 101, admission 0 of
  3 and leader_status 0 of 1 at their first request, as before the fix
  (`mutant-no-wait-12x-*.txt`).

## Headroom to wall deadlines: every tick 10x late

Slowing only elections leaves the deadlines that wait on work after the
election untested. Hosted macOS runs every tick about 5x late, so the
five binaries ran with every tick 10x late (`slow_ticks.py . 10`): a pass
there leaves at least 2x headroom at 5x to every wall deadline in them.

| binary | after, every tick 10x | smallest wall deadline in the file |
|---|---|---|
| admission | 2 of 3, 34.63 s; with the tick-share floor off, the third passes in 25.63 s | 20 s (client) |
| slow_disk | 1 of 2, 25.81 s; with the floor off, the second passes in 22.39 s | 10 s (client at the stalled leader) |
| stale_read | 2 of 2, 26.66 s | 30 s (client) |
| leader_status | 1 of 1, 46.90 s | 2 s, on calls that are retried or expected to fail; 20 s on the waits |
| rebalance | 14 of 14, 128.87 s | 3 s (other tests); 10 s probe and 30 s split in the slow one |

`wait_for_leader`'s own backstop is 600 s per call, and CI's test job
allows 45 minutes.

The two failures are tick-share floors, not deadlines: "the leader ran 57
ticks of 572 due (0.100)" (admission, floor 0.1) and "9 ticks of 82 due
(0.109)" (slow_disk, floor 0.6). Ticks due are counted at 5 ms of wall
time while the injection schedules one every 50 ms, so the share is about
0.1 by construction. Those floors check that ticks run on time, which a
uniform slowdown fails by definition. With only that floor set to 0 as a
probe (not committed), both tests pass at 10x
(`probe-10x-floor-off-*.txt`). Files: `after-10x-all-*.txt`.

On a slow runner the same share moves, so it is now printed on every run
(a `TICK-SHARE` line written past libtest's capture, so CI logs show it
on a pass). Before this, no log carried it: CI runs without
`--nocapture`. Local Mac, plain (`local-plain-tick-share-*.txt`):
admission 0.643 against its 0.1 floor,
slow_disk 0.995 against 0.6 (a share is at most 1.0, so a 0.6 floor can
never have 2x margin; the hosted macOS value decides). Hosted values are
read from this PR's CI runs and added to its description.

Decision lines, fixed before any hosted value was seen (control):

- admission: every hosted run must read at least 0.2 (2x its 0.1 floor).
- slow_disk: every hosted run must read at least 0.8 (half the gap from
  its 0.6 floor to 1.0, since 2x cannot apply).
- Either below its line on any hosted run: that floor is reworked in
  ticks in this PR.

`rc.txt` records the load at the start of the mutant and every-tick
runs (one-minute average 3.44) and of the floor-off probes (2.90). The
12x and plain runs' load was not kept in a committed file. Hosted macOS
runs are in the PR, not here.

`scripts/test_election_wait_evidence.py` checks against these files: both
tables, the mutant paragraph's rc, counts and quoted message, the two
quoted tick-share failures, the local shares and their floors, the loads,
and the cited panic sites. The prose figures it does not read (election
lengths, client deadlines and the deadline column, slowdown factors, CI
timings, dates and PR numbers) are not checked.

# Clock skew: addendum to the prediction

Written on 2026-12-09, after reading the code and before any campaign. The
first prediction (`prediction.md`) stays as committed. This file records
what reading the code changed in it, so the campaign results can be read
against both.

## What reading the code changed

**Prediction 1 overstated the request-id risk.** Each incarnation hands out
ids one at a time from its seed. After a step back, the new seed is
usually hundreds of seconds of nanoseconds below the old range. The new
incarnation would have to issue that many requests before it reached an
old id, so a collision needs the new seed to land within the old range's
few thousand ids. That window is nanoseconds wide. I now expect no
campaign to hit it, before or after the fix.

- **Kept:** the fix, a request-id floor persisted and synced in the data
  directory. It costs one small write at start-up. A unit test shows the
  old seed starting below the previous range and the new one above it.
- **Dropped:** the linear negative control in prediction 7
  (`RKV_BREAK=wall-clock-req-ids`), because a campaign could not catch it.
  A control that can never be caught shows nothing.

**The oracle and lock TTLs are where skew bites.** The oracle stores its
last timestamp in the log and takes `max(last + 1, leader's clock)`, so
skew never moves timestamps back. A lock expires when a fresh timestamp
passes its start plus its TTL. Two things follow:

1. **A forward step on shard 0's leader** makes every open transaction's
   lock look expired at once. Readers that meet those locks roll the
   primaries back. The owner's commit then has to see the rollback and
   abort. The harness never stressed this path before, because without
   skew a live transaction's lock only expires when a pause outlasts its
   TTL.
2. **After a forward jump**, the oracle's physical part runs ahead of
   every other node's clock. Timestamps then advance by one logical tick
   per allocation, until real time catches up, which takes up to 10
   minutes. In that window no lock expires by time.

## Predictions added

8. **Negative control for transactions:** `RKV_BREAK=commit-ignores-rollback`,
   a commit that lands on a key a reader already rolled back. It replaces
   prediction 7's control. A txn-skew campaign must catch it as an SI
   violation or a wrong total, or the campaign fails. Without `skew` in
   the nemesis set, I expect it to be caught in fewer chunks, possibly
   none. That difference is what the nemesis adds, and it will be measured
   chunk for chunk, not assumed.
9. **Liveness after a forward jump:** a lock left by a commit whose answer
   was lost does not expire by time until real time catches up. If the
   client does not resolve such locks itself, txn-skew chunks show more
   aborts and fewer operations than txn chunks without skew. In the worst
   case a chunk falls under `--min-ops` and counts as failed. This is a
   liveness cost, not a correctness one. If it appears, it is reported as
   found, with the abort counts, before any change is made to the oracle.
10. **Correctness is unchanged:** 0 SI violations and 0 wrong totals in
    txn-skew on the correct build, and 0 anomalous chunks in linear-skew
    (predictions 5 and 6 stand).

## Added the same day, before the first short run

11. **Negative control for linear mode:** `RKV_BREAK=local-reads`, a node
    (follower or deposed leader) that serves a read from its own applied
    state with no ReadIndex round. Skew is not what makes it visible: linear
    reads never read the wall clock. It shows the linear-skew campaign's
    checker still catches a stale read under this nemesis mix. Expected:
    not linearizable within one 90 s local run.
12. **Short runs before any long one.** Six 90 s local runs at one seed: the
    correct build in txn and linear mode with skew (both pass), the
    `commit-ignores-rollback` build with the full mix plus skew, with skew
    alone, and without skew, and the `local-reads` build. Expected: both
    with-skew control runs caught, `local-reads` caught, and the no-skew
    control run caught less surely; one seed settles nothing about rates.
    No long campaign counts until each control has been caught at least
    once in a short run.

## Short-run results, and what they changed (same day)

Six 90 s local runs at seed 1, run side by side on the Mac. Reports are
not committed; these are smoke runs, and the counts come from their logs.

| Run | Build | Nemesis | Clock steps | Result |
|---|---|---|---|---|
| A | correct | full mix + skew, txn | 6 | SI holds, 176 committed |
| B | `commit-ignores-rollback` | full mix + skew, txn | 6 | SI holds: not caught |
| B2 | `commit-ignores-rollback` | skew alone, txn | 22 | SI holds: not caught |
| C | `commit-ignores-rollback` | full mix, txn | 0 | SI holds: not caught |
| D | correct | full mix + skew, linear | 6 | linearizable |
| E | `local-reads` | full mix + skew, linear | 6 | linearizable: not caught |

Predictions 8 and 11 failed, and here is why.

- **Prediction 8.** A forward step only expires the locks that are open at
  that instant, and a transaction holds its locks for milliseconds. A
  reader has to meet one inside that window. Every run also settled with
  0 unknown transactions, so no lock was left behind for later. The
  rollback path stays as rarely reached with skew as without it. The
  `commit-ignores-rollback` control is dropped.
- **Prediction 11.** Clients follow the leader, so a node's local reads are
  only stale on a deposed leader, in the window before check-quorum steps
  it down. 90 s did not hit that window.

13. **New txn-skew control:** `RKV_BREAK=tso-trusts-clock`. The oracle keeps
    its counter only within one millisecond and otherwise takes the
    leader's clock, even when that clock is behind the last timestamp. On
    one host the nodes share a clock that never goes back, so without skew
    the bug should stay invisible. With skew, timestamps go backwards
    whenever shard 0's leader reads a clock behind the last one, which
    should be an SI violation or a wrong total. Expected: caught at
    seeds 1 and 2 with skew in the mix, and not caught at the same seeds
    without skew.
14. **`local-reads` gets a chunk-length run:** 600 s at seeds 1 and 2. If it
    is still not caught, linear-skew gets no planted bug of its own and
    says so, rather than carrying a control that cannot be caught.

## Missed controls: fired or not, before any new control counts (same day)

A swapped control shows only that the checker catches the bugs it can
already see. So for each control that was missed, the next runs record
whether its bug fired. The negative-controls build now logs each firing
(`RKV_BREAK <what> fired <n> times`), and jepsen adds the counts into its
report (`rkv_break_fired`).

15. **`commit-ignores-rollback`, unforced (default 3 s TTL):** predicted to
    fire 0 times in 90 s. That would make the earlier miss "never
    triggered", not a checker gap.
16. **The same, forced** with `--lock-ttl-ms 1`, so every lock a reader
    meets has expired and readers roll back live transactions: predicted to
    fire, and to be caught at seeds 1 and 2. If it fires and is not
    caught, that is a gap in the transaction checker, and the claim says so.
    The correct build under the same forcing must still pass.
17. **`local-reads`, unforced (clients follow the leader):** predicted to
    fire almost only as `(leader)`, with few or no `(follower)` firings.
    That explains the earlier miss.
18. **The same, forced** with `--pinned-readers` (one reader pinned to each
    node, so followers serve reads): predicted to fire as `(follower)` and
    to come out not linearizable at seeds 1 and 2. The correct build with
    pinned readers must pass. **No linear-skew hours count until this is
    caught.** linear-skew campaigns run with pinned readers, so the
    control's workload is the campaign's workload.
19. **`tso-trusts-clock`:** predicted to fire 0 times without skew and more
    than 0 times with it. If it fires without skew and is still not caught,
    that is a transaction-checker gap.

## Results: fired or not (same day)

These were local 90 s runs on the Mac, many side by side under the guard,
at seeds 1 and 2. "Fired" is the sum of the nodes' firing counts, a lower
bound within a factor of two. Runs F and G (the first tso-trusts-clock
runs) and E1/E2 used the build from before the counter, so their firings
are unknown. The reports are not committed; the campaign's negative-control
chunks are the committed evidence.

| Run | Bug | Forcing | Skew | Seed | Fired | Result |
|---|---|---|---|---|---|---|
| H3 | commit-ignores-rollback | none (3 s TTL) | yes | 1 | 3 | caught (SI) |
| H1 | commit-ignores-rollback | 1 ms TTL | yes | 1 | 8 | caught (lost update) |
| H2 | commit-ignores-rollback | 1 ms TTL | yes | 2 | 20 | caught (SI) |
| K2 | none (correct build) | 1 ms TTL | yes | 1 | 0 | SI holds |
| I3 | local-reads | none | yes | 1 | 8 follower, 768 leader | linearizable: not caught |
| E1 | local-reads | none, 600 s | yes | 1 | unknown | caught |
| E2 | local-reads | none, 600 s | yes | 2 | unknown | linearizable: not caught |
| I1 | local-reads | pinned readers | yes | 1 | 1,245,184 follower, 262,144 leader | caught |
| I2 | local-reads | pinned readers | yes | 2 | 1,048,576 follower, 294,912 leader | caught |
| K1 | none (correct build) | pinned readers | yes | 1 | 0 | linearizable |
| J1 | tso-trusts-clock | none | no | 1 | 0 | SI holds |
| J2 | tso-trusts-clock | none | yes | 1 | 10 | caught (commit below start) |
| F1, F2 | tso-trusts-clock | none | yes | 1, 2 | unknown | caught |
| G1, G2 | tso-trusts-clock | none | no | 1, 2 | unknown | SI holds |

Against the predictions:

- **15, wrong.** Unforced, `commit-ignores-rollback` did fire, 3 times in
  H3, and was caught there. So the earlier misses (B, B2, C) were runs in
  which it most likely never fired. The counter came after them, so that
  cannot be shown for those runs. Each time it fired, it was caught.
- **16, holds.** Forced, it fired and was caught at both seeds, and the
  correct build under the same forcing passes. No transaction-checker gap
  was found.
- **17, holds.** Unforced, `local-reads` fires mostly on the current
  leader. A fired local read is not always a stale one: on a leader that
  is still current, local state is up to date. So "fired" here means the
  path ran, not that a wrong answer went out, and I3 shows no checker gap.
  Unforced, the bug was caught in 1 of 4 runs (E1, 600 s).
- **18, holds.** With pinned readers it was caught at both seeds, and the
  correct build with pinned readers passes. linear-skew campaigns run with
  pinned readers, and their negative-control chunk is this bug under the
  same workload.
- **19, holds.** `tso-trusts-clock` never fired without skew, and fired and
  was caught with it.

What the claims will say, exactly:

- The two transaction bugs, `commit-ignores-rollback` and
  `tso-trusts-clock`, were caught in every run where they fired: H1, H2,
  H3 and J2. That is 4 runs at 2 seeds, not a rate.
- `local-reads` fired without being caught in I3. Its counter counts reads
  served without the round, not stale answers, so I3 shows the path ran,
  not that a stale value went out. With readers pinned to every node it
  was caught at both seeds (I1, I2). The linear checker is claimed to
  catch stale reads under that workload, not under leader-following
  clients alone.

## Twelve seeds of the stale-read control, and what it says about older runs (same day)

Control's review asked for more than 2 seeds behind "pinned readers catch
it". It also asked that the unforced misses be read as a finding about
older linear campaigns. Seeds 1 to 12, 90 s each, full mix plus skew, with
readers pinned to every node, both builds, 8 runs at a time on the Mac.
The reports are in `local-runs/S<seed>-lr.json` and `S<seed>-ok.json`, and
this table is generated from them. Every run named in this file has its
report in `local-runs/`.

| Seed | Build | Follower firings | Leader firings | Nemesis events | Result |
|---|---|---|---|---|---|
| 1 | `local-reads` | 327,680 | 114,688 | 48 | not linearizable |
| 1 | correct | 0 | 0 | 48 | linearizable |
| 2 | `local-reads` | 393,216 | 163,840 | 43 | not linearizable |
| 2 | correct | 0 | 0 | 43 | linearizable |
| 3 | `local-reads` | 589,824 | 131,072 | 45 | not linearizable |
| 3 | correct | 0 | 0 | 43 | linearizable |
| 4 | `local-reads` | 327,680 | 114,688 | 47 | not linearizable |
| 4 | correct | 0 | 0 | 47 | linearizable |
| 5 | `local-reads` | 458,752 | 131,072 | 44 | not linearizable |
| 5 | correct | 0 | 0 | 44 | linearizable |
| 6 | `local-reads` | 229,376 | 99,328 | 48 | not linearizable |
| 6 | correct | 0 | 0 | 48 | linearizable |
| 7 | `local-reads` | 327,680 | 163,840 | 48 | not linearizable |
| 7 | correct | 0 | 0 | 50 | linearizable |
| 8 | `local-reads` | 524,288 | 53,248 | 46 | not linearizable |
| 8 | correct | 0 | 0 | 46 | linearizable |
| 9 | `local-reads` | 327,680 | 167,936 | 47 | not linearizable |
| 9 | correct | 0 | 0 | 49 | linearizable |
| 10 | `local-reads` | 262,144 | 131,072 | 50 | not linearizable |
| 10 | correct | 0 | 0 | 50 | linearizable |
| 11 | `local-reads` | 524,288 | 114,688 | 43 | not linearizable |
| 11 | correct | 0 | 0 | 43 | linearizable |
| 12 | `local-reads` | 458,752 | 102,400 | 50 | not linearizable |
| 12 | correct | 0 | 0 | 50 | linearizable |

`local-reads` caught at 12 of 12 seeds; the correct build linearizable, with every node agreeing on the final state, at 12 of 12.

**What it says about older linear campaigns.** The Dec 4 10 h linear
campaign (run 47437751803) ran with clients that follow the leader and no
pinned readers. Without pinned readers, the same planted bug was caught in
1 of 4 runs (E, E1, E2, I3). "Fired" counts reads served without the
ReadIndex round, not stale answers, so those misses do not show the
checker passing a stale answer. They show runs that rarely give a
stale-read bug a chance to surface. That campaign is therefore weaker
evidence against stale reads than its README entry said, and the README
now says so. linear-skew campaigns run with pinned readers.

## Review corrections, unpredicted runs and the full list of clock readers (same day)

**When the predictions reached the remote.** Only `prediction.md`
(c438582) was pushed before any code. The addenda were committed locally
before their runs, but reached the remote together with the code, at the
first code push. The ordering rests on the local commit times and on the
run outputs' modification times, which the reviewer checked:

- the addendum (17:24Z) came before the first runs;
- 8fc9ee5 (17:29) came before runs A to E;
- 355e5cf (17:38) came before F, G, E1 and E2;
- 34e5c7e (17:44) came before H, I, J and K;
- the results (d1eb3db, 17:49) came after all of them.

**Corrections to earlier sections.**

- "The reports are not committed" no longer holds: every named run's
  report is in `local-runs/`.
- "A lower bound within a factor of two" holds for one process only. A
  node killed and restarted mid-run counts only its largest process, so
  across restarts the sum is a looser lower bound.

**Runs that were not predicted: NC1 to NC4.** These were four 30 s runs
with no faults at all, run after the results commit to see whether the
forced controls could join `scripts/negative-controls.sh`. They were not
predicted, so they show only what they show. The reports are in
`local-runs/`.

| Run | Bug | Forcing | Seed | Fired | Result |
|---|---|---|---|---|---|
| NC1 | commit-ignores-rollback | 1 ms TTL | 1 | 6 | caught (SI) |
| NC2 | commit-ignores-rollback | 1 ms TTL | 2 | 6 | caught (SI) |
| NC3 | local-reads | pinned readers | 1 | 212,992 follower, 36,864 leader | caught |
| NC4 | local-reads | pinned readers | 2 | 270,336 follower, 33,792 leader | caught |

**Every reader of the wall clock, not three.** The prediction named the
oracle, lock TTLs (through the oracle) and the first request id. The full
list:

1. **The timestamp oracle** (`tso_now_ms`). It never moves back; the
   `max` is the defence that `tso-trusts-clock` removes.
2. **The first request id** of an incarnation. It now starts above a floor
   persisted in the data directory.
3. **The replica incarnation** (`incarnation()`). It is read once, when a
   replica directory is created, and persisted. Raft drops a message
   whose sender incarnation is lower than the one it already knows for
   that peer (`raft/node.rs`). So a replica retired and re-created on a
   node whose clock was stepped back could start with a lower incarnation
   than its old self, and its peers would ignore it. None of the -skew
   campaign modes re-creates a replica: there is no learner nemesis and no
   rebalance under skew. So these campaigns cannot hit it, and they make no
   claim about it. Giving the incarnation a floor, kept beside the replica
   directories so it survives a replica being re-created, is a follow-up.
4. **The election seed.** It mixes the wall clock with the node id only for
   jitter, so a skewed seed is still a valid seed.
5. **Trace line stamps and retired-directory names.** Each trace line is
   prefixed with the node's wall clock in milliseconds, so under skew
   traces from different nodes do not line up in time; read them by
   sequence, not by stamp. A retired replica's directory is named
   `retired-<shard>-<wall ns>`, and only an identical nanosecond for one
   shard could collide. Nothing compares either across nodes.

**After merge: what the `commit-ignores-rollback` counts mean.** Runs H1,
H2, H3, NC1 and NC2 were made before the counting moved: then, a firing
was counted for each rolled-back key a commit passed over, even if that
commit then aborted at a later key and wrote nothing. Since bddd6ef a
firing is counted only once its batch is written. So those runs' fired
counts (8, 20, 3, 6 and 6) are upper bounds on firings under the current
definition. Their verdicts are unchanged: a violation there needed at
least one real firing.

## The campaigns, scored against the predictions (Dec 9 to 10)

<!-- numbers-checked: scripts/readme_numbers.json other_files -->

All three ran on GitHub's runners at `bddd6ef`, 10 h of load each in 60
chunks of 600 s:

- linear-skew: run 48375940538, in `linear-skew-10h/`;
- txn-skew: run 48428114133, in `txn-skew-10h/`;
- txn without skew, the comparison: run 48428118208, in `txn-10h/`.

| Prediction | Result |
|---|---|
| 5: linear-skew gives 0 anomalous, failed or undecided chunks and 0 dead jobs | **Held.** |
| 10: 0 SI violations and 0 wrong totals in txn-skew | **Held.** The comparison was clean too. |
| 13: `tso-trusts-clock` is caught with skew in the mix | **Held.** It fired at least 16 times in the negative-control chunk, which was caught: a transaction committed below its own start, and audits saw wrong totals. |
| 11 and 18: `local-reads` is caught with pinned readers | **Held.** It fired at least 2,097,152 times on followers, and the chunk was not linearizable. |
| 6: skew raises the abort or lock-resolution count above the unskewed run's | **Not supported.** The median over chunks of conflicts per committed transaction was 0.481 with skew and 0.485 without. The harness does not count lock resolutions, so that half is unmeasured. |
| 9: a forward jump costs liveness, with more aborts, fewer operations, or a chunk under `--min-ops` | **Not seen.** No chunk failed. The skewed run committed more transactions (6,344,104 against 5,386,893), but its fault mix differs: 2,163 of its 10,950 faults are clock steps, which stop no process, so it had 8,787 kills, pauses, partitions and disk stalls against the comparison's 11,345. So the difference cannot be credited to skew, and skew may still have moved it either way. |

Prediction 6 was wrong, or at least not shown, and it stays here as made.
A fair test of it needs the same number of disruptive faults in both runs,
for example the skew steps added on top of the plain mix rather than
taking a share of it. It also needs the client to count the locks it
rolls back.

<!-- /numbers-checked -->

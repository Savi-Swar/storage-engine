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

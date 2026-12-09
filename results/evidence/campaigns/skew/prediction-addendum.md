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

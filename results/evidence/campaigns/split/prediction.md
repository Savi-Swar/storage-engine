# Splits and merges under fault injection: prediction

Written on 2026-12-13, before the campaign mode below exists and before
any runner has run it. It is committed first so the results can be read
against it. Corrections go in a dated addendum, not in this text.

## What changes

Until PR 125 no fault campaign split or merged a shard during a run. The
README's "0 acknowledged writes lost" rested on one merge test. PR 125
found that a split under load could lose an acknowledged write and answer
a read "absent" for a key that had a value, fixed both, and added a
`split` nemesis to `jepsen`.

This campaign runs that nemesis on GitHub's runners:

- **Mode.** `linear-split`: register mode with
  `--nemesis split,kill,pause,partition,stall`. The split nemesis splits
  shard 0 at a random register key and, on its next turn, merges the right
  half back. Every client routes through its own `ShardedClient` from a
  one-shard map, so its map is stale after every split. A reader pinned
  to each node's shard 0 reads through followers.
- **Size.** 6 hours of client load as 6 jobs of six 600 s chunks, branch
  `campaign/linear-split-6h-6j`, on the commit that adds the mode.
- **Checks per chunk.** The per-key linearizability check, the final
  state on every node after merging back to one shard, and `apply_errors`
  (a replica refusing at apply a request that passed admission).
- **Negative control.** One chunk on a build with
  `RKV_BREAK=reads-skip-serve-bounds`: a replica does not check a read's
  keys again when it serves it, which is main's behaviour before PR 125.

What "0 acknowledged writes lost" means here: the check is linearizability
of each register. A lost acknowledged write shows when a later read of
that register returns an older value, or when the final state disagrees.
A lost write that the next write covers before any read is not seen.

## What I measured before writing this

Two local runs on a laptop, 120 s, seed 1, the same schedule (4 splits,
4 merges): main at c4133f6 was not linearizable (a read answered absent);
PR 125 was linearizable with 0 apply errors
(`results/evidence/jepsen-split/`). Nothing longer, and nothing on a runner.

## Predictions

1. **No chunk is anomalous.** Every chunk is linearizable, with the final
   state agreeing on all nodes. Confidence: 70%. The split path now has
   four targeted tests. The merge path has only functional tests, and this
   is the first time merges run under kills, pauses, partitions and
   stalls. If a chunk fails, I expect the cause in the merge path
   (freeze, export, ingest, retire under a fault), not the split path.
2. **No apply errors.** `apply_errors` is 0 in every chunk. Confidence:
   75%. The audit found no remaining way to reach one with a single
   admin, but a merge step logged behind another under a retry is the
   kind of thing that would show here.
3. **The negative control is caught.** Its chunk is not linearizable and
   `rkv_break_fired` shows the planted bug fired. Confidence: 85%. The
   same bug was caught locally in 120 s with 4 splits, once.
4. **Splits per chunk.** Between 10 and 30 splits complete per 600 s
   chunk on average (the local run did 4 in 120 s), so 360 to 1,080
   splits over the 36 chunks, and about as many merges.
5. **Some splits and merges fail and are retried.** Under a kill or a
   partition an admin step times out (5 s). I expect 5% to 30% of split
   or merge turns to log a failure, and every chunk still to merge back
   to one shard at the end. A chunk that cannot merge back is invalid,
   not anomalous; I expect at most 2 invalid chunks of the 36.
6. **No undecided checks.** The checker decides every chunk (the fixed
   local run checked in 1.2 s).

## What would change the claim

- Any anomalous chunk: the resume and README line about losing no
  acknowledged writes comes out until it is explained and fixed.
- A missed negative control: the campaign does not show it can catch
  this class, and its clean chunks count for less.
- Fewer than 100 splits in total: the campaign did not exercise splits
  enough to say much, whatever the verdicts.

## Known gaps this campaign does not cover

- Transactions across a split (`--txn` splits once, before the load).
- Two admins at once. A Split logged behind another Split for a key the
  first one moved is taken for a resend (`docs/sharding.md`).
- More than one split outstanding: the nemesis merges back before it
  splits again, so the cluster has at most two shards at a time.
- Replica moves and membership changes during a split.

# Dec 4, 2026: a snapshot-isolation anomaly in the 50 h transactional campaign

> Dated working record (written 2026-12-04), not a current claim: its figures describe that date and are not kept current.

## What the campaign found

The transactional Jepsen campaign (GitHub Actions run 47379305915, commit
`0fc180d`, which is main `8dfca14` plus the campaign workflow) ran 29 chunks of
10 minutes: 4.83 h of client load and 10,916 fault events (kill -9, SIGSTOP,
partitions, disk stalls) on 3 nodes and 2 shards. 28 chunks were clean. Chunk 1
of job 0 (seed 591500001) failed:

- The SI checker reported: transaction `470916646262276096` read the write of
  `470916642417672192` (committed at `470916642471673856`), a stale version of
  key `z/acct3`, but its snapshot holds the write of `470916645779931136`.
- Bank audits after that point saw a total of 814 instead of 800, 592 times,
  and so did the final audit. The checker reports the stale read; a total 14
  too high is consistent with a lost update, which the next section explains.

The run was stopped after these 29 chunks to keep within the 8-runner cap; the
remaining 14,400 s were not run. The evidence is committed with the slot
results (PR #12): the failing chunk's record is
`results/evidence/jepsen-txn/1796404492.json`, and the campaign's summary,
chunk list and log are in `results/evidence/campaigns/txn/`.

## What the anomaly means

Call the stale reader T, the version it read W1 and the version it missed W2.
T read W1 although W2's commit timestamp is below T's start timestamp, and W2
had no lock on `z/acct3` when T read it. In Percolator that can only happen if
W2's commit timestamp is not fresh: the oracle must hand out a commit timestamp
after W2's locks are in place, so that every later snapshot either sees the lock
or the commit. A stale commit timestamp, issued before T's start, puts W2 inside
T's snapshot after T has already read around it. First-committer-wins then
misses the overlap as well, because W2's commit timestamp is below T's start. T
writes a balance computed from W1, and W2's transfer is lost.

## Two ways the server could hand out an old timestamp

The storage rules (prewrite, commit, rollback, read) checked out, so the search
moved to how a timestamp reaches the client. Two defects can each deliver an old
timestamp, and both are fixed on this branch:

1. **Request ids were reused after a restart.** A server matches its own log
   entries and read-index rounds back to waiting clients by a request id that
   started at 1 in every process. A follower forwards a timestamp request to the
   leader, which allocates the timestamp and commits it. The follower is killed
   before it applies the entry. After the restart it catches up, applies that
   entry (computing the same, now old, timestamp), and replies to whichever new
   request reused the id. Fix: each incarnation starts its ids at the wall
   clock in nanoseconds, above every id an earlier incarnation used. The cost:
   request ids are varints, and an id near 1.8e18 takes 9 bytes instead of 1
   or 2, so every log entry and read-index context grows by about 7 bytes.
   Test:
   `a_restarted_node_does_not_reuse_request_ids` (fails before the fix: both
   lives start at 1).
2. **Snapshots dropped the oracle's state.** The snapshot dump skips every key
   with the internal prefix, and the oracle's last timestamp lives under one.
   A replica restored from a snapshot restarted the oracle at 0, so its answer
   to a timestamp request it proposed in the same millisecond as the previous
   allocation repeated a timestamp already issued. Fix: the dump carries the
   oracle key. Test: `a_snapshot_carries_the_timestamp_oracle` (fails before the
   fix: the restored replica has no oracle state. In that failing run the
   leader's last timestamp carried logical counter 3, the fourth allocation in
   its millisecond, so same-millisecond allocations are routine under load).

## What is not proven

The failing chunk kept no per-node logs, so which of the two delivered W2's
commit timestamp is not known, and a third cause is not ruled out. The evidence
that the fix is sufficient has to come from rerunning the campaign: the 50 h
transactional target stays a miss until a full 50 h run on the fixed code is
clean.

# a_follower_lagging_a_merge_does_not_bring_back_the_merged_away_shard: the held node led shard 0 (Dec 23)

PR 184's PR run 51352764504 (Ubuntu job 158652457962, kept in
`ci-51352764504-ubuntu.txt`) failed this test at `tests/meta_client.rs:1073`:
`admin.merge(0)` was rejected, "unavailable: 127.0.0.1:25842 timed out".
The push run on the same SHA passed.

## Mechanism (from the kept cluster's traces, `kept-clusters-ubuntu-latest`)

The test moves shard 0's lead off node 1, then holds node 1's applies
(`hold_apply`), so node 1 lags the merge. Shard 0 traces, Unix ms:

- 679058: node 2 leads shard 0 at term 4.
- 679297: node 2 proposes `merge-begin`.
- 679353: **node 1 becomes shard 0's leader at term 5.**
- 679361: node 2 applies `merge-begin` and steps down (term 5).

`hold_apply` leaves the held replica electable by design ("through an
election it wins"), and with a 10-tick election timeout (50 to 100 ms) a
loaded runner holds elections. Once node 1 led shard 0 it could apply
nothing, so the merge's next step timed out on it. The rest of the test
(gets and scans while node 1 holds) needs the same thing: a shard 0 leader
other than node 1.

## Fix

While node 1 holds its applies, it exchanges no Raft message with nodes 2
and 3 on shard 0 (a `chaos` partition on node 1's shard 0; it drops
frames both ways, `transport.rs` `Inbox::raft` and `Peers::send`). It can
win no vote and receives no appends; it still answers clients from its
frozen pre-merge state, so it is still the lagging follower the test
needs. With no pre-vote, its term rises while cut off, so lifting the
partition can force one more election before it catches up. The partition is set once a
leader other than node 1 is seen, re-checked after, and lifted before the
release.

## Evidence

`lead_to_held.py` injects what the runner's election did: right after the
hold, it asks shard 0's leader to transfer to node 1 (every 300 ms, up to
3 s, until a replica names node 1 as leader).

| run | result |
| --- | --- |
| `before-injected.txt` (main 951fa53) | node 1 took the lead in 0.33 s; **failed**: the merge was rejected, "shard 0 has no leader" (the held leader never reports itself caught up) |
| `after-injected.txt` (fix) | node 1 never took the lead in 3.2 s; passed, 5.68 s |
| `mutant-no-partition.txt` (fix with the partition dropped, injected) | killed: node 1 took the lead in 0.33 s, the merge failed |
| `plain-8-runs.txt` (fix) | 8 of 8 |
| `meta-client-binary.txt` (fix) | 14 of 14 |

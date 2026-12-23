# Six tests that slept and then acted

Six tests each slept and then acted, on the assumption that another thread, node or
server had reached some point by then. The six were found by classifying every
sleep in `tests/` other than `tests/meta_admin.rs`; that classification is in
`results/meta-admin-no-sleeps/2026-12-23/other-tests-sleeps.md`. Under load the
other side had sometimes not got there yet. Each test now waits for that point.
Three of the waits need a small test-only or in-process hook.

| test                                                                                         | it slept                           | now it waits until                                                                                                                                              |
| -------------------------------------------------------------------------------------------- | ---------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `rebalance` `a_write_logged_behind_a_split_is_redirected_not_dropped`                        | 120 ms after starting the splitter | the split is in the leader's log: the leader's own matched index has grown                                                                                      |
| `sql_schema` `online_build_waits_for_transactions_older_than_the_index`                      | 300 ms after starting the build    | the build is in its barrier (`OnlineOptions::on_barrier`, doc-hidden); the 300 ms that follows is now inside the barrier by construction                        |
| `meta_client` `a_shard_without_a_quorum_for_longer_than_the_probe_is_tried_until_it_answers` | 3 s after starting the writer      | the writer has asked the meta group twice (`ShardedClient::on_fetch`, doc-hidden)                                                                               |
| `merge_held_reads` `a_held_read_served_during_a_merge_waits_for_the_absorbed_rows`           | 300 ms after starting the readers  | every held read is admitted (`Status::reads_admitted`)                                                                                                          |
| `meta` `the_map_survives_restarts_and_reaches_a_lagging_replica_by_snapshot`                 | 1 s before restarting the lagger   | no wait: the others drop every Raft message to and from the lagger before it is queued, from before the writes until it restarts (the server's chaos partition); before the restart, both of them have compacted |
| `txn` `under_one_leader` (retry after a leader move)                                         | `ROW_HOLD_TTL_MS` + 200 ms         | no replica of either shard has a row hold or a hold waiter left (`Status::row_holds`, `Status::row_hold_waiters`, new)                                          |

## Injected delays

Each run makes the event the sleep waited for late, or (J6) leaves state the sleep
assumed was gone, and runs the one test. "Before" is main `6b9a6f1`; "after" is
this branch at `c46bdc9`. The runner is `inject.py`; J6 adds the test in
`txn-injected-test.rs` (the "before" copy calls `under_one_leader` without the
cluster). That test is now committed as `tests/txn.rs`
`a_retry_after_a_leader_move_finds_the_row_free`, so `cargo test` runs the
hold counters and `under_one_leader`'s wait. A verdict is the run's own
`test result:` line.

| run | injected                                                  | before | after |
| --- | --------------------------------------------------------- | ------ | ----- |
| J1  | the splitter sends its split 200 ms late                  | FAILED | ok    |
| J2  | the index build starts 200 ms late                        | FAILED | ok    |
| J3  | the writer starts 3.5 s late                              | FAILED | ok    |
| J4  | each held read is sent 400 ms late                        | FAILED | ok    |
| J5  | a down peer's sender loses nothing and retries every 1 ms | ok     | ok    |
| J6  | a leader move leaves a 6 s hold on the row                | FAILED | ok    |

J5 does not reproduce the race; neither did three other versions of it, kept as
`J5-backoff.txt` (the sender backs off 1.5 s, not 50 ms), `J5-keepqueue.txt` (it
keeps its queue across failed connects) and `J5-lossless50.txt` (it also keeps a
payload whose write failed, retrying every 50 ms). All four passed before and
after. This matches the flake's own record in `docs/flakes.md`: CI run 50156656922
was never reproduced locally before the 1 s sleep went in (0 of 31). The likely
reason: the first payload written after the peer closes its socket is lost
inside TCP. If that payload is the first append, the lagger has a gap and needs a
snapshot whatever the sender does. So for this test the evidence is
construction, not an injection: with the partition on, `Peers::send` returns
before anything is queued for the lagger, so no append built before the
compaction can wait in its queue.

## Mutants

Each mutant breaks the property its test is there to check. K1, K2 and K5 ran
on this branch at `c46bdc9`; K3, K4, K6, K6s and the control at `7ecf31e`, after
the review changes (the committed txn test, the meta_client wait failing as soon
as the write ends, the meta wait for both replicas). The runner is `mutants.py`. Each restores the files from a copy keyed
by path afterwards; `git status` was clean after every run.

| mutant                                                                  | test                | result |
| ----------------------------------------------------------------------- | ------------------- | ------ |
| K1 a write logged behind a split is applied, not redirected | `rebalance` | FAILED |
| K2 the index build skips its barrier | `sql_schema` | FAILED |
| K3 the client gives up after one silent probe | `meta_client` | FAILED |
| K4 a held read in the range a merge is absorbing is served before `MergeEnd` | `merge_held_reads` | FAILED |
| K5 a snapshot leaves out the shard map | `meta` | FAILED |
| K6 the hold counts are published as 0 | `txn` `a_retry_after_a_leader_move_finds_the_row_free` | FAILED |
| K6s the same, against the whole committed `txn` suite | `txn` | FAILED |
| control: a comment | `txn` `a_retry_after_a_leader_move_finds_the_row_free` | ok |

K3 now fails at once, "the write ended, done or given up, after 1 fetches",
not at the wait's 30 s deadline. K4 dies where the held reads are judged: gets
answered "absent" and scans with 5 rows, served mid-merge. K6s fails
in `a_retry_after_a_leader_move_finds_the_row_free` only.

Two earlier K4s are kept. `K4-serve-bounds.txt` (a held read served with no
second look at the bounds, `reads-skip-serve-bounds` on) survived: the bounds
contain the absorbing range again once `MergeBegin` has applied.
`K4-absorbed-put.txt` (`touches_absorbed_range` always false) was killed, but by
the test's put into the absorbed range, before the held reads were judged; the
K4 above breaks only the serve-time check, so admission still refuses that put.

## The unsure one: `lock_retry` `a_lock_released_within_the_bound_is_taken`

This is not sleep-then-act. A thread sleeps `LOCK_WAIT / 4` (250 ms) and then
closes the database, while the main thread opens it with a 1 s retry bound.
Either order passes: a release before the open starts lets the open take the lock
at once. The test fails only if the sleep plus `close()` ends more than 1 s after
the open started, which needs `close()` to take over 750 ms. Under load, at main
`2a14991` on an offload runner, it passed 400 of 400 under 8 burners on 4 CPUs
(load average 9.44 at the end), about 0.3 s per run
(`lock-retry-load.txt`, script `lock-retry-load.sh`). It is left as it is.

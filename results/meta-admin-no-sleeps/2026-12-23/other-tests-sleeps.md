# thread::sleep classification, tests/*.rs except tests/meta_admin.rs

Read-only pass over /Users/savi/Projects/.storage-session-tools/wt-meta, line numbers as in sleeps.txt (96 lines).

Counts: POLL 67, DELAY-TOLERANT 10, NEGATIVE-CHECK 12, SLEEP-THEN-ACT 6, UNSURE 1.

Server facts the classes rely on (checked in src/):
- `Client::chaos` is applied before the reply (server.rs:1269-1283), so a sleep after it does not wait for the stall to start.
- Held reads are admitted (placement checked) when they arrive and checked again when served (`placement`, server.rs:2339-2357; `serve_reads`, server.rs:3241). A read that arrives late meets the bounds in force at arrival.
- Txn lock TTLs are in TSO timestamps (physical ms in the high bits, txn.rs:393, `expired_at` txn.rs:112), so wall-clock sleeps always cover them. Row-hold TTLs are in the leader's server ticks (server.rs:1857, rowhold.rs), and ticks are dropped, not caught up, when the loop falls behind (server.rs:1172).
- The online index barrier time is measured from the barrier's own start (sql/online.rs:146-157).

| file:line | fn | class | why (one sentence) |
|---|---|---|---|
| tests/admission.rs:25 | wait_until | POLL | Poll interval of a deadline loop. |
| tests/admission.rs:365 | a_read_flood_at_a_slowed_leader_is_refused_past_the_queue_bound | DELAY-TOLERANT | The 20 ms stall is already set when `chaos()` returns (server.rs:1275), so the sleep gates nothing; refusals come from the 20,000-get flood. |
| tests/cluster.rs:88 | Cluster::restart | POLL | Retry interval for rebinding a port in TIME_WAIT. |
| tests/cluster.rs:124 | Cluster::wait_leader | POLL | Deadline loop for a leader. |
| tests/cluster.rs:145 | Cluster::agreed_leader | POLL | Deadline loop until all nodes agree. |
| tests/cluster.rs:161 | Cluster::wait_applied_at_least | POLL | Deadline loop on the applied index. |
| tests/cluster.rs:658 | wait_traced | POLL | Deadline loop on the trace file. |
| tests/cluster.rs:765 | a_peer_address_that_reaches_another_cluster_is_refused | NEGATIVE-CHECK | After "many heartbeats" it asserts A matched nothing on B's node (`matched3 == Some(0)`); a slow sleep can only false-pass. |
| tests/crash_recovery.rs:103 | kill_mid_write_reopen_verify | POLL | Waits for the child's progress file with a 60 s deadline. |
| tests/crash_recovery.rs:106 | kill_mid_write_reopen_verify | DELAY-TOLERANT | A pseudo-random kill delay; `acked` is read after it and the check `recovered >= acked` holds for any delay. |
| tests/crash_recovery.rs:282 | kill_mid_group_commit_keeps_every_acknowledged_write | POLL | Waits for each thread's progress with a 60 s deadline. |
| tests/crash_recovery.rs:284 | kill_mid_group_commit_keeps_every_acknowledged_write | DELAY-TOLERANT | Pseudo-random kill delay; acked counts are read after it, so any delay is valid. |
| tests/db_basic.rs:239 | writers_stall_at_the_l0_stop_trigger_and_resume_after_compaction | POLL | Deadline loop until `stalls > 0`. |
| tests/db_basic.rs:246 | writers_stall_at_the_l0_stop_trigger_and_resume_after_compaction | POLL | Compact-and-recheck loop until the writer finishes, with a deadline. |
| tests/found_replica.rs:40 | found_with_leader | POLL | Retries a transient "no leader answers" refusal until a deadline. |
| tests/found_replica.rs:106 | found_requests_for_a_merged_away_shard_a_stale_term_or_a_removed_voter_are_refused | POLL | Transfer-and-recheck loop until node 4 leads, with a deadline. |
| tests/found_replica.rs:124 | found_requests_for_a_merged_away_shard_a_stale_term_or_a_removed_voter_are_refused | NEGATIVE-CHECK | Asserts node 3 did not found shard 1 (`shards_of(3) == [0]`). |
| tests/found_replica.rs:175 | found_requests_for_a_frozen_or_leaderless_shard_are_refused | POLL | Deadline loop until node 1 steps down. |
| tests/found_replica.rs:178 | found_requests_for_a_frozen_or_leaderless_shard_are_refused | NEGATIVE-CHECK | Asserts node 3 did not found shard 2. |
| tests/found_replica.rs:225 | a_founded_replica_serves_what_the_child_took_while_its_node_was_down | POLL | Transfer-and-recheck loop until node 3 leads, with a deadline. |
| tests/found_replica_quorum.rs:97 | leader_among | POLL | Deadline loop for a leader above a term. |
| tests/found_replica_quorum.rs:123 | lead | POLL | Transfer-and-recheck loop with a deadline. |
| tests/found_replica_quorum.rs:143 | conf | POLL | Retries a conf change until Ok or deadline. |
| tests/found_replica_quorum.rs:259 | deposed_leader_schedule | POLL | Deadline loop until node 4 hosts shard 1. |
| tests/found_replica_quorum.rs:270 | deposed_leader_schedule | POLL | Deadline loop until learner 4 catches up. |
| tests/found_replica_quorum.rs:276 | deposed_leader_schedule | POLL | Deadline loop until node 4 sees its promotion. |
| tests/found_replica_quorum.rs:288 | deposed_leader_schedule | POLL | Transfer-and-recheck loop until leadership leaves node 3. |
| tests/found_replica_quorum.rs:313 | deposed_leader_schedule | POLL | Prod-mode loop that watches for node 1 leading or node 3 founding until a deadline. |
| tests/found_replica_quorum.rs:318 | deposed_leader_schedule | NEGATIVE-CHECK | Deterministic mode: after the synchronous `found` answer it reads `founded`, which every caller asserts false. |
| tests/found_replica_quorum.rs:323 | deposed_leader_schedule | DELAY-TOLERANT | Runs only when `founded` is true, which already fails every caller (`!out.founded`, `n == [0; 5]`). |
| tests/found_replica_quorum.rs:385 | a_node_that_reaches_only_the_leader_does_not_found | NEGATIVE-CHECK | Asserts node 3 did not found shard 2. |
| tests/found_replica_quorum.rs:426 | a_voter_that_does_not_follow_the_leader_does_not_confirm_it | POLL | Deadline loop until node 2 loses its leader. |
| tests/found_replica_quorum.rs:431 | a_voter_that_does_not_follow_the_leader_does_not_confirm_it | NEGATIVE-CHECK | Asserts node 3 did not found shard 2. |
| tests/found_replica_quorum.rs:470 | a_replica_at_a_later_term_refuses_the_request_even_if_it_is_not_a_leader | POLL | Deadline loop until node 1 sees no leader. |
| tests/found_replica_quorum.rs:482 | a_replica_at_a_later_term_refuses_the_request_even_if_it_is_not_a_leader | NEGATIVE-CHECK | Asserts node 3 did not found shard 2. |
| tests/found_replica_quorum.rs:529 | a_node_with_a_tombstone_does_not_found_even_when_a_quorum_confirms | POLL | Deadline loop until a quorum lists node 3. |
| tests/found_replica_quorum.rs:533 | a_node_with_a_tombstone_does_not_found_even_when_a_quorum_confirms | NEGATIVE-CHECK | Asserts node 3 still hosts only shard 0. |
| tests/found_replica_quorum.rs:577 | a_replica_moves_back_to_a_node_that_once_hosted_the_shard | POLL | Deadline loop until node 3 catches up. |
| tests/found_replica_quorum.rs:719 | removed_replica_retires | POLL | Deadline loop until node 3 hears the commit. |
| tests/found_replica_quorum.rs:736 | removed_replica_retires | POLL | Deadline loop until node 3 retires the replica. |
| tests/found_replica_quorum.rs:749 | removed_replica_retires | POLL | Deadline loop until node 1 applies the removal. |
| tests/index.rs:247 | a_reader_never_sees_a_moved_entry_twice_or_not_at_all | POLL | Waits for move/snapshot counts with a deadline. The invariant asserts live in the threads. |
| tests/index.rs:431 | a_coordinator_killed_mid_commit_is_recovered_by_readers | DELAY-TOLERANT | Waits out a 50 ms lock TTL measured in TSO physical ms, so a longer sleep only helps. |
| tests/leader_status.rs:74 | a_new_leader_is_not_reported_leader_until_it_has_applied_its_term | POLL | Transfer-and-recheck loop until x leads, with a deadline. |
| tests/leader_status.rs:92 | a_new_leader_is_not_reported_leader_until_it_has_applied_its_term | POLL | Deadline loop until x's commit passes `held_at`. |
| tests/leader_status.rs:135 | a_new_leader_is_not_reported_leader_until_it_has_applied_its_term | POLL | Deadline loop until x reports leader. |
| tests/lock_retry.rs:88 | a_lock_released_within_the_bound_is_taken | UNSURE | Not the sleep-then-act shape (the sleep runs in the releasing thread), but the test races a deadline: it fails if that thread's 250 ms sleep plus `close()` overrun `LOCK_WAIT` (1 s), a 750 ms margin. |
| tests/merge_held_reads.rs:72 | a_held_read_served_during_a_merge_waits_for_the_absorbed_rows | POLL | Deadline loop until the replica has every row. |
| tests/merge_held_reads.rs:161 | a_held_read_served_during_a_merge_waits_for_the_absorbed_rows | SLEEP-THEN-ACT | Assumes all 21 reader threads have connected and had their reads admitted (held) on shard 0 under the pre-split bounds before `admin.split` runs; a read that arrives after its replica applies the split is answered `WrongShard` (outside_bounds), and the final `wrong.is_empty()` assert fails. |
| tests/merge_held_reads.rs:187 | a_held_read_served_during_a_merge_waits_for_the_absorbed_rows | POLL | Deadline loop until the right replica has every row. |
| tests/merge_held_reads.rs:192 | a_held_read_served_during_a_merge_waits_for_the_absorbed_rows | NEGATIVE-CHECK | Asserts the frozen readers are not finished; a late reader still gets `Frozen { into: 0 }` (placement checks frozen first, at admission and at serve time), so it can only false-pass. |
| tests/merge_held_reads.rs:225 | a_held_read_served_during_a_merge_waits_for_the_absorbed_rows | POLL | Deadline loop until MergeBegin applies. |
| tests/merge_held_reads.rs:246 | a_held_read_served_during_a_merge_waits_for_the_absorbed_rows | POLL | Deadline loop until Freeze applies. |
| tests/merge_held_reads.rs:262 | a_held_read_served_during_a_merge_waits_for_the_absorbed_rows | NEGATIVE-CHECK | Collects readers already finished into `early`, later asserted empty. |
| tests/meta.rs:56 | Meta::start_node | POLL | Retry interval for rebinding a port. |
| tests/meta.rs:133 | Meta::wait_leader | POLL | Deadline loop for a leader. |
| tests/meta.rs:356 | the_map_survives_restarts_and_reaches_a_lagging_replica_by_snapshot | SLEEP-THEN-ACT | Assumes that within 1 s the leader has compacted and its sender for the down lagger has failed a connect and dropped every append built before the compaction (transport.rs sender_loop, 50 ms per cycle); if not, the restarted lagger catches up from those appends, and the snapshot assert at 369-375 fails (the macOS flake the comment cites). |
| tests/meta.rs:376 | the_map_survives_restarts_and_reaches_a_lagging_replica_by_snapshot | POLL | Deadline loop for the snapshot install and the applied index. |
| tests/meta.rs:537 | the_meta_group_takes_leader_transfers_membership_changes_and_retires | POLL | Deadline loop until the target leads. |
| tests/meta.rs:767 | a_replayed_conflict_is_not_judged_against_a_later_map | POLL | Deadline loop until the victim leads. |
| tests/meta_client.rs:66 | MetaCluster::start_all | POLL | Retry interval for rebinding a port. |
| tests/meta_client.rs:812 | a_shard_without_a_quorum_for_longer_than_the_probe_is_tried_until_it_answers | SLEEP-THEN-ACT | Asserts the writer is not finished (a negative check), then restarts nodes 2 and 3 assuming the writer thread has gone silent for at least one 500 ms probe and refetched the map during the outage; if it has not, its put can succeed after the restart without a fetch, and `c.map_stats.fetches >= 2` (823) fails. |
| tests/meta_client.rs:1043 | a_follower_lagging_a_merge_does_not_bring_back_the_merged_away_shard | POLL | Transfer-and-recheck loop until node 1 no longer leads, with a deadline. |
| tests/rebalance.rs:115 | join_split_by_size_rebalance_and_restart | POLL | Polls node 4's view with a deadline. |
| tests/rebalance.rs:272 | merge_while_writing_loses_no_acknowledged_write | POLL | Pause between up to 20 follower-check attempts; `checked` is asserted after. |
| tests/rebalance.rs:313 | merge_while_writing_loses_no_acknowledged_write | POLL | Progress wait on `issued` with a deadline. |
| tests/rebalance.rs:368 | merge_while_writing_loses_no_acknowledged_write | POLL | Polls node 1's view with a deadline. |
| tests/rebalance.rs:660 | a_joiner_catches_up_from_a_leader_it_was_not_told_about | POLL | Transfer-and-recheck loop until node 4 leads, with a deadline. |
| tests/rebalance.rs:852 | a_read_admitted_before_a_split_is_redirected_not_answered_empty | POLL | Deadline loop until the follower has every row. |
| tests/rebalance.rs:924 | a_held_read_served_after_a_split_is_redirected | POLL | Deadline loop until the target has every row. |
| tests/rebalance.rs:969 | a_held_read_served_after_a_split_is_redirected | NEGATIVE-CHECK | Asserts the held readers are not finished; a reader that arrives after the split gets `WrongShard { shard: new_shard }` at admission, the expected answer, so a late one only false-passes (the race goes untested). |
| tests/rebalance.rs:1054 | a_write_logged_behind_a_split_is_redirected_not_dropped | POLL | Deadline loop until the slow follower has every row. |
| tests/rebalance.rs:1074 | a_write_logged_behind_a_split_is_redirected_not_dropped | SLEEP-THEN-ACT | After 120 ms the raw write is sent on the assumption that the splitter thread's Split has reached the leader and been logged; if not, the write is logged ahead of it and acknowledged, the round is missing from `behind`, and the assert at 1139-1143 fails. |
| tests/rebalance.rs:1186 | a_held_export_served_after_a_split_is_refused_not_clipped | NEGATIVE-CHECK | Asserts the export is not finished; a late export gets `WrongShard` for the child at admission (outside_bounds via the scan-end rule), the expected answer, so it only false-passes. |
| tests/rebalance.rs:1251 | a_follower_down_through_a_merge_has_every_row_after_it_catches_up | POLL | Deadline loop until the follower has every row. |
| tests/sharded.rs:75 | Cluster::wait_shards | POLL | Deadline loop on the shard set. |
| tests/sharded.rs:239 | replica_down_during_split_bootstraps_child_from_snapshots | POLL | Deadline loop until node 3 serves key 75. |
| tests/slow_disk.rs:53 | a_leader_with_a_disk_slower_than_its_tick_still_serves_and_stops | DELAY-TOLERANT | The stall is already active when `chaos()` returns, and the put must succeed whether the leader has run 1 or 25 stalled passes. |
| tests/snapshot_crash.rs:126 | Cluster::all_up | POLL | Deadline loop on every node's status. |
| tests/snapshot_crash.rs:183 | Cluster::wait_exit | POLL | Deadline loop on the child's exit. |
| tests/snapshot_crash.rs:235 | Cluster::wait_leader | POLL | Deadline loop for a leader. |
| tests/snapshot_crash.rs:377 | crash_at | POLL | Deadline loop until node 3 catches up. |
| tests/split_child_after_parent_merged.rs:50 | a_replica_that_missed_a_split_gets_the_child_after_the_parent_is_merged_away | POLL | Rechecks the shard set until a 15 s deadline, then asserts. |
| tests/split_child_after_parent_merged.rs:130 | a_parent_that_applies_the_split_after_the_child_was_founded_keeps_the_child | POLL | Deadline loop until the child catches up. |
| tests/split_child_after_parent_merged.rs:143 | a_parent_that_applies_the_split_after_the_child_was_founded_keeps_the_child | POLL | Deadline loop until node 3 applies the split. |
| tests/split_child_after_parent_merged.rs:160 | a_parent_that_applies_the_split_after_the_child_was_founded_keeps_the_child | POLL | Transfer-and-recheck loop until node 3 leads, with a deadline. |
| tests/sql_schema.rs:189 | index_built_online_under_concurrent_writers_is_exact | DELAY-TOLERANT | Writers keep writing to the public index for a while; `during` is measured before the sleep and no assertion depends on it. |
| tests/sql_schema.rs:238 | online_build_waits_for_transactions_older_than_the_index | SLEEP-THEN-ACT | Commits the old transaction at 300 ms assuming the CREATE INDEX thread had begun its barrier wait within about 50 ms of spawning (after its register_index commit); `barrier_wait` is timed from the barrier's start, so a later start makes `report.barrier_wait >= 250ms` (245) fail. |
| tests/stale_read.rs:35 | wait_until | POLL | Deadline loop. |
| tests/stale_read.rs:111 | a_read_admitted_after_a_write_is_not_served_by_an_earlier_round | POLL | A bounded wait (no assert at the end) for r2's round to be held; r2 must wait for v2 to apply either way, so either outcome passes. |
| tests/txn.rs:249 | readers_finish_transactions_whose_client_died | DELAY-TOLERANT | Waits out a 50 ms lock TTL in TSO physical ms. |
| tests/txn.rs:347 | batched_reads_answer_like_single_reads | DELAY-TOLERANT | Waits out a 50 ms lock TTL in TSO physical ms. |
| tests/txn.rs:591 | under_one_leader | SLEEP-THEN-ACT | Retry path only (after a leader move): assumes the new leader's leftover holds have expired within ROW_HOLD_TTL_MS + 200 ms of wall time, but holds expire in server ticks, which are dropped under load; a hold still live fails the next attempt's "A did not get a free row", and the `assert_ne!(before, after, ...)` at 581 fails. |
| tests/txn.rs:626 | a_hold_ends_when_its_owner_gives_it_back_or_its_time_runs_out | DELAY-TOLERANT | If B asks before A's release it waits (1.5 s budget) and gets the row after; if it asks late it gets the free row at once; both give got == 1, after_release true, (1, 0) stats. |
| tests/txn.rs:692 | lead_with | POLL | Transfer-and-recheck loop with a deadline. |
| tests/txn.rs:1001 | a_merge_while_transfers_run_keeps_the_total | POLL | Progress wait on `committed`; the count is asserted after. |

## SLEEP-THEN-ACT

1. tests/merge_held_reads.rs:161, `a_held_read_served_during_a_merge_waits_for_the_absorbed_rows`. Actor: the 21 `held(...)` reader threads (7 kinds x 3 replicas). Point: each read is admitted and held at its shard-0 replica before the split applies there. Act: `admin.split(&key(50))` at 168. Late reader: admitted after the split, gets `WrongShard` (server.rs outside_bounds; `Client::call` returns it as `Ok`). Fails at tests/merge_held_reads.rs:351: `assert!(wrong.is_empty() && early.is_empty(), ...)`. (A reader that arrives only after MergeBegin gets `Timeout`, retries, and would pass. The fail window runs from the split applying to MergeBegin applying, at least the 300 ms sleep at 192.)
2. tests/meta.rs:356, `the_map_survives_restarts_and_reaches_a_lagging_replica_by_snapshot`. Actor: the leader's compaction and its transport sender to the stopped lagger. Point: compacted past the lagger, plus at least one failed connect after that, which drops the queued pre-compaction appends. Act: `m.start_node(lagger)`. Fails at tests/meta.rs:369: `"replica {lagger} installed {} snapshots ... it did not catch up from a snapshot"`. Margin: about 20 sender cycles in 1 s. The comment records one real flake (run 50156656922).
3. tests/meta_client.rs:812, `a_shard_without_a_quorum_for_longer_than_the_probe_is_tried_until_it_answers`. Actor: the `writer` thread's `c.put`. Point: silent for one 500 ms probe and refetched the map while nodes 2 and 3 are down. Act: `cl.restart(2); cl.restart(3)`. Fails at tests/meta_client.rs:823: `assert!(c.map_stats.fetches >= 2, ...)`. Margin: about 6x (3 s against 0.5 s).
4. tests/rebalance.rs:1074, `a_write_logged_behind_a_split_is_redirected_not_dropped`. Actor: the `splitter` thread sending `Split` to the leader. Point: the split is proposed into the leader's log. Act: the raw write to the leader. Fails at tests/rebalance.rs:1139: `assert_eq!(behind, vec![0, 2, 3], "a raw write did not land behind its split")`. A late split can also leave the round 1 write acknowledged, which still passes. Margin: 120 ms, the tightest of the six.
5. tests/sql_schema.rs:238, `online_build_waits_for_transactions_older_than_the_index`. Actor: the scoped thread running `CREATE INDEX`. Point: enters the barrier loop (sql/online.rs:146) within about 50 ms of spawn, after its register_index transaction commits. Act: `old.execute("COMMIT")`. Fails at tests/sql_schema.rs:245: `assert!(report.barrier_wait >= Duration::from_millis(250))`.
6. tests/txn.rs:591, `under_one_leader` (used by `a_hold_ends_when_its_owner_gives_it_back_or_its_time_runs_out` and other hold tests). Conditional: reached only after an attempt failed and shard 0's leader moved. Actor: the new leader's tick loop expiring leftover holds (ROW_HOLD_TTL_MS = 3,000, counted in ticks, which are dropped when the loop falls behind, server.rs:1172). Act: the next `attempt()`. Fails at tests/txn.rs:612 via check!, "A did not get a free row", which then fails tests/txn.rs:581: `assert_ne!(before, after, "{e}; shard 0 kept leader {} at term {}", ...)`. Margin: 200 ms over 3 s, which needs server ticks to run at 94% or more of wall rate.

## UNSURE

- tests/lock_retry.rs:88, `a_lock_released_within_the_bound_is_taken`. The sleep runs in the releasing thread, not before a main-thread action, so this is not the sleep-then-act shape. It is still a timing race: `Db::open` retries for `LOCK_WAIT` (1 s, src/rt.rs:365), and the test fails if the release thread's `sleep(LOCK_WAIT / 4)` plus `db.close()` take longer than that. Fails at tests/lock_retry.rs:93: `assert!(r.is_ok(), "{:?}", r.err())`. Margin: 750 ms of scheduling and close time.

## Notes on NEGATIVE-CHECK cases that also hide the race

- rebalance.rs:969 and rebalance.rs:1186: a reader or export that arrives after the split gets the same `WrongShard { shard: new_shard }` the test expects, so under load these tests can pass without testing the admitted-before-split path.
- merge_held_reads.rs:192: a late frozen-reader still gets `Frozen { into: 0 }` at admission. It passes, and the serve-time path goes untested.

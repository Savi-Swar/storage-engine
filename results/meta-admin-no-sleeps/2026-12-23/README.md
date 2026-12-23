# meta_admin tests that slept, then acted (Dec 23)

Nine places in four tests of `tests/meta_admin.rs` started an admin on a
thread, slept 300 or 500 ms, then acted on the map, assuming the admin had
read it by then. On a loaded machine it sometimes had not:
`a_failed_cluster_step_is_judged_by_the_map` failed once in an offload
probe for the meta-admin-meet change, and
`split_large_skips_a_shard_another_admin_split_or_merged_away` failed once
in a full local run on a Mac.

| test                                                                   | sleeps     | what the admin must have done                                        |
| ---------------------------------------------------------------------- | ---------- | -------------------------------------------------------------------- |
| `an_admin_waits_for_a_pending_change_then_redoes_or_refuses_its_own`   | 3 x 300 ms | two splitters, then two merges, found the pending step and wait      |
| `a_failed_cluster_step_is_judged_by_the_map`                           | 3 x 300 ms | the runner's own step failed and it reads the map for its fate       |
| `move_replica_is_refused_when_the_replica_or_destination_does_not_fit` | 1 x 300 ms | the mover found the other move pending and waits                     |
| `split_large_skips_a_shard_another_admin_split_or_merged_away`         | 2 x 500 ms | split_large read the shard's split key and waits on the pending step |

## The change

Each test now blocks until the admin reports it has got there, through
`MetaAdmin::on_step`: `Waiting` (found another admin's step pending), or
a new `Judging` event, sent when a step the admin ran failed on the
cluster and it starts reading the map for what became of it. The
move-replica test also asserts that the mover waited once.

## Injected delays

`inject.py` makes one entry point 600 ms late and runs the one test it
affects, before the change (`3d68ec9`, `inject-before/`) and after it
(`6888c65`, `inject-after/`). Each file is that run's whole output.

| delay                                          | before | after |
| ---------------------------------------------- | ------ | ----- |
| I1 `split()` starts 600 ms late                | FAILED | ok    |
| I2 `merge()` starts 600 ms late                | FAILED | ok    |
| I3 `resume(false)` starts 600 ms late          | FAILED | ok    |
| I4 `move_replica()` starts 600 ms late         | ok     | ok    |
| I5 `split_large` reads each leader 600 ms late | FAILED | ok    |

I4 passes before the change too: a late mover finds the move recorded
and is refused with the same message, without waiting, so the old test
never checked the wait its comment describes. After the change it does
(`waits == 1`). I2's first merge fails before the change, so the second
merge's sleep is not exercised alone: a late second merge returns the same
shard id, so the old test could not have failed there either.

## Mutants

`mutants.py`, at `6888c65`, each run on the one test it targets
(`mutants/`, whole output):

| mutant                                             | test                       | result |
| -------------------------------------------------- | -------------------------- | ------ |
| N1 `begin` ignores a pending step                  | waits_for_a_pending_change | FAILED |
| N2 a failed step is judged without waiting         | failed_cluster_step        | FAILED |
| N3 `begin` plans on the map it read before waiting | move_replica_is_refused    | FAILED |
| N4 split_large drops the key-still-in-shard check  | split_large_skips          | FAILED |
| N5 split_large does not skip a shard merged away   | split_large_skips          | FAILED |
| N6 the `Judging` event is never sent               | failed_cluster_step        | FAILED |
| N7 the `Waiting` event is never sent               | waits_for_a_pending_change | FAILED |
| control: a comment                                 | waits_for_a_pending_change | ok     |

## Other test files

`other-tests-sleeps.md` classifies the 96 `thread::sleep` calls in the
other `tests/*.rs` files: 67 poll loops, 10 delays the outcome does not
depend on, 12 negative checks, 6 of this sleep-then-act kind and 1 unsure.
It is a code reading by a subagent; the rebalance and sql_schema entries
were re-read by hand. None of the six can use this hook (they wait on a
raft log, an SQL index build, a client's map fetch or row-hold expiry), so
they are left for a follow-up, with the unsure one and the 3 negative
checks that can pass without reaching the path they test.

# Three held-read checks that could pass without reaching their path

Each of these tests holds reads on a replica, changes the shard (a split, or a
freeze), releases the reads, and expects each one to be refused. That refusal
has to come from the check at serve time (`placement` in `serve_reads`), since
the reads were admitted before the change. A read that arrives after the change
gets the same refusal at admission. Each test waited a fixed 300 ms for its
readers to be admitted, so under load a test could pass without testing the
serve-time check it is named for.

| test                                                                                                                                       | readers                                                                                                |
| ------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------ |
| `rebalance` `a_held_read_served_after_a_split_is_redirected`                                                                               | a get, a scan across the split point, a transaction get and multi-get, on the leader and on a follower |
| `rebalance` `a_held_export_served_after_a_split_is_refused_not_clipped`                                                                    | one export of `[k0000, end)`                                                                           |
| `merge_held_reads` `a_held_read_served_during_a_merge_waits_for_the_absorbed_rows` (the gets held on the right shard through its `Freeze`) | one get per replica of the right shard                                                                 |

`Status::reads_refused_at_serve` (new) counts reads admitted earlier and refused
when served. Each test now waits until its readers are admitted
(`Status::reads_admitted`) before the split or freeze. Afterwards it asserts that
every one was refused at serve time.

## Old test against new, readers 400 ms late

"Old" is PR 183's head at `e650528`; "new" is `296db59`. Each run sends every held
read 400 ms late. Runs with a mutant also break the serve-time check the test is
for: MB serves a held read with no second look at the bounds (the condition
`reads-skip-serve-bounds` guards, made unconditional); MF lets a frozen shard
serve held reads other than the export. The runner is `inject.py`; a verdict is
the run's own `test result:` line.

| run                   | old | new    |
| --------------------- | --- | ------ |
| W1 split, held reads  | ok  | ok     |
| W1+MB                 | ok  | FAILED |
| W2 split, held export | ok  | ok     |
| W2+MB                 | ok  | FAILED |
| W3 freeze, held gets  | ok  | ok     |
| W3+MF                 | ok  | FAILED |

With the readers late, every old test let its broken check through: the readers
reached the replica after the change and were refused at admission. Each new
test waits for its readers before the change, so they reach the serve-time path
and the broken check fails the test.

The counter itself is checked by a mutant that never increments it (MC): it
fails all three new tests (`new-MC-rebalance.txt` for the two `rebalance` tests,
`new-MC-merge_held_reads.txt`). A first MC run of the `rebalance` pair matched no
test because of an `--exact` filter; it is kept as
`new-MC-rebalance-matched-none.txt` and does not count.

The counter counts a read only when the serve-time refusal answers it, not when
the engine is behind (`serve_reads` answers those `Error(behind)` first). No
cluster test makes an engine behind, so that gate is pinned by a unit test of the
predicate, `refused_at_serve` (`session_tests::a_read_counts_as_refused_at_serve_only_when_the_refusal_answers_it`).
With the gate dropped (`placed.is_some()` alone), the unit test fails
(`new-gate-without-behind.txt`); as committed it passes (`new-gate-unit.txt`).

# Two meta admins that sometimes never met (Dec 23)

Why `a_rebalance_and_a_tick_at_once_stop_at_a_balanced_map_then_merge_small_merges`
(`tests/meta_admin.rs`) failed once, with "the two admins never met",
and what the change does about it.

## What the test checks

Five nodes hold three shards whose 9 replicas sit on nodes 1 to 3, so a
balanced map is three replica moves away. Two admins start together, one
running `rebalance` and one a `tick` (nothing to split or merge). Every
move must be made once between them, and the map must end balanced. The
two must also have met: one of them waited for the other's pending step
or lost a CAS to it. Without a meeting the run is two admins taking
turns, and says nothing about two at once.

## Why they sometimes did not meet

`MetaAdmin::tick` runs `split_large` and `merge_small` before its own
`rebalance`, and both ask every shard's leader for its size
(`Admin::leader`). Those six calls touch nothing in the map. The tick's
first claim, and the first moment it can meet the other admin, is its
`rebalance`'s first `begin`. The rebalance admin claims its first move
within milliseconds and makes three moves in a row. If those three are
done before the tick's six leader calls are, the tick reads a map with
nothing pending and nothing left to move: it returns no moves, neither
admin counted a wait or a conflict, and the assertion fails. Every move
was still made once and the map is balanced.

## The measurements

`probe2-mech/` and `probe1/` ran a copy of `src/replicated/meta_admin.rs`
that prints a timestamp at each claim, wait, conflict and move, and at the
start and end of the tick's leader calls (`probe.sh` makes the copy; the
library in this PR prints nothing). `margins.py` recomputes this table
from `lines.txt`:

| runs | load                            | tick's leader queries, ms: min / median / max | three moves, ms: min / median | smallest margin, ms | runs where they did not meet |
| ---- | ------------------------------- | --------------------------------------------- | ----------------------------- | ------------------- | ---------------------------- |
| 150  | test alone, 4 burners           | 75 / 129 / 179                                | 314 / 422.5                   | 181                 | 0                            |
| 82   | test alone, 16 burners          | 80 / 151 / 394                                | 399 / 520.5                   | 270                 | 0                            |
| 9    | all 13 tests at once, 4 burners | 106 / 168 / 762                               | 399 / 561                     | 107                 | 0                            |

The margin is the last move's time minus the end of the tick's leader
calls. A negative margin is a run where they would not meet. None was
negative, but the slowest leader calls (762 ms) took longer than the
fastest three moves (399 ms) in the same set of runs. The two vary
separately, so a run pairing a slow tick with fast moves misses. Under
heavier load the medians of both grew by about a third. The slowest leader
calls grew from 179 to 762 ms, while the fastest three moves stayed
between 314 and 399 ms.

## The flake rate

495 runs, 0 failures. The one failure was on a Mac, in a full debug
`cargo test` (a verifier's run on PR 178).

| folder          | build   | how                                           | runs | test passed |
| --------------- | ------- | --------------------------------------------- | ---- | ----------- |
| `probe1/`       | release | test alone, 4 burners (`plain-load`)          | 148  | 148         |
| `probe1/`       | release | instrumented, test alone, 4 burners           | 150  | 150         |
| `probe2-rate/`  | release | all 13 tests at once, 4 burners               | 10   | 10          |
| `probe2-mech/`  | release | instrumented, test alone, 16 burners          | 82   | 82          |
| `probe2-mech/`  | release | instrumented, all 13 tests at once, 4 burners | 9    | 9           |
| `probe3-debug/` | debug   | test alone, 16 burners                        | 88   | 88          |
| `probe3-debug/` | debug   | all 13 tests at once, 4 burners               | 8    | 8           |

Burners are busy loops, one per listed count, on a 4-vCPU runner. In
`probe2-mech/`'s 16-burner loop, `lines.txt` says `FAIL` for every run:
that is the probe's own check, which looked for `test ... ok` on one line
while the printed timestamps came between the two. Each of those 82 runs
exited 0 (`rc=0`), which is the test passing. The other loops checked the line.

One other test in the binary, `a_failed_cluster_step_is_judged_by_the_map`
failed once, in the first all-13-tests run of `probe2-mech/` (instrumented
build), so that run exited 101 while this test passed. The probe kept only
its `FAILED` line, not its message. It is a separate flake, left for a
separate change.

## The change

The test now makes the meeting certain in either order. A doc-hidden
hook, `MetaAdmin::on_step`, is called when an admin has claimed a step
(it is pending in the map, not yet run) and when it starts waiting for
another admin's pending step. Both admins carry it. Whichever claims
first holds that claim until the other reports waiting for it (60 s at
most), then goes on; later claims are not held, so what follows races as
before. The test requires that the other admin found the first claim
pending, and that it waited at least once. Before, it required only one
wait or conflict between the two, in either direction.

The first version of this change held only the rebalance admin's first
claim. Verifier 1 pointed out the order it missed: a tick admin that
claims first makes every move alone, and that test fails where main's
passed. In every instrumented run here the rebalance admin claimed first,
but that is timing too. Two more tests start one admin 1 s late, which
makes that admin's order usual on every `cargo test`, not certain: a tick
admin whose sizes take longer than 1 s still loses the first claim to a
late rebalance admin, and the test passes either way. The counts below say
which order each test ran.

The first verification table ran on the first version, at `ccb7905`; the
second, on the symmetric hold, at `3d68ec9`.

## Verification of the change

The changed test, at `ccb7905`, on 4-vCPU offload runners. Each
`verify.sh` is `probe3-debug/probe.sh` with the build profile as a
variable (`PROFILE`, `TAG` in `runner.txt`):

| folder            | build   | how                             | runs | test passed |
| ----------------- | ------- | ------------------------------- | ---- | ----------- |
| `verify-release/` | release | test alone, 16 burners          | 99   | 99          |
| `verify-release/` | release | all 13 tests at once, 4 burners | 9    | 9           |
| `verify-debug/`   | debug   | test alone, 16 burners          | 99   | 99          |
| `verify-debug/`   | debug   | all 13 tests at once, 4 burners | 11   | 11          |

The symmetric hold, at `3d68ec9`. `verify.sh` runs the three tests
together alone (beside 16 burners) and all 15 tests at once (beside 4),
and keeps every run's whole output in `full.txt`. A run fails if any of
the three tests' threads panicked, or, for the three alone, if the binary
exited nonzero:

| folder             | build   | how                             | runs | passed |
| ------------------ | ------- | ------------------------------- | ---- | ------ |
| `verify2-release/` | release | the three tests, 16 burners     | 26   | 26     |
| `verify2-release/` | release | all 15 tests at once, 4 burners | 7    | 7      |
| `verify2-debug/`   | debug   | the three tests, 16 burners     | 20   | 20     |
| `verify2-debug/`   | debug   | all 15 tests at once, 4 burners | 6    | 6      |

Which admin claimed first, in the runs of the three tests alone (each
test prints it): both at once, the rebalance admin in 46 of 46; the
rebalance admin 1 s late, the tick admin in 46 of 46; the tick admin 1 s
late, the rebalance admin in 46 of 46. In the all-15 runs the lines do
not say which test printed them.

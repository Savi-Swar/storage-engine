# The hold wait in under_one_leader, bounded in ticks (Dec 23)

Main went red at 951fa53 (PR 183): push CI 51352331641, hosted macOS,
`a_retry_after_a_leader_move_finds_the_row_free` panicked at
`tests/txn.rs:606` with "holds or waiters never ran out". The wait gave the
held row 30 s of wall time, but a hold runs out in its replica's ticks. On
hosted macOS 6 s of 5 ms ticks took about 30 s (the PR's own macOS run
passed with the test at about 34.8 s of a 34.82 s binary; Ubuntu ran the
binary in 6.89 s).

## Fix

`wait_for_holds_to_run_out` (tests/txn.rs) records each replica's
`Status::ticks` when the wait starts and fails only when a replica that
still has a hold or a waiter has run `HOLD_BOUND_TICKS` since:
`2 * MAX_HOLD_MS / 5 + 400 + MAX_HOLD_MS / 10` = 5,400 ticks (a hold of at
most `MAX_HOLD_MS`, a waiter's wait of at most the 400-tick request
timeout, the hold it may then be granted, half a hold of margin). A
300 s wall backstop catches replicas that stop ticking altogether. The
test's injected hold is now 4 s (it must outlast the old fixed wait of
`ROW_HOLD_TTL_MS + 200` = 3.2 s).

## Evidence

`slow_ticks.py` makes the server loop schedule each tick a multiple of its
interval while `cfg.tick`, which converts a hold's milliseconds into ticks,
stays 5 ms: ticks running late, as on that runner. It takes the factor as an argument
(default 8); the 5x runs passed 5 (as first committed, the script was
hard-coded to 8x and the 5x runs were a hand edit). All runs here were
local, on the Mac (Apple Silicon), not on a CI runner. Each file is the
`--nocapture` output of the one test.

| run | injection | result |
| --- | --- | --- |
| `before-5x.txt` (main 951fa53) | ticks 5x late | passed, 31.17 s: on the edge |
| `after-5x.txt` (fix) | ticks 5x late | passed, 20.75 s |
| `before-8x.txt` (main 951fa53) | ticks 8x late | **failed** at `tests/txn.rs:606`, "holds or waiters never ran out", 31.26 s |
| `after-8x.txt` (fix) | ticks 8x late | passed, 33.02 s |
| `txn-binary-plain.txt` (fix) | none | 17 of 17, 6.91 s |

Mutants of the fix, on the plain test (`mutants/`):

- `bound-zero` (a tick bound of 0): killed, "replica (2, 0) still has 1
  after 3 ticks".
- `no-wait` (the wait removed): killed, "the row was still held; shard 0
  kept leader 1 at term 3".

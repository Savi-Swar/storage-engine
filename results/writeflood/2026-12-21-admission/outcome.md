# Outcome: admission control for client requests (Dec 21)

Predictions: `prediction.md` (b23d7d1, pushed 10:32Z), `prediction-addendum.md`
(2c65365, 10:54Z), `prediction-addendum-2.md` (fa264e6, pushed before the
second A/B's code). Rows: `ab1-*.jsonl` (first A/B, at d5da975, offload runs
50787078149 and 50787101856, created 11:07Z and 11:08Z) and `ab2-*.jsonl`
(second A/B, at 279ea38, runs 50793382649 and 50793405946). `score.py`
prints the per-pair figures and the ranges below from those rows.

Main is `c9e5494` in every round. Each runner is a 4-vCPU `ubuntu-latest`
VM and runs 4 rounds, paired (1,2) and (3,4); one runner per A/B runs
A,B,B,A and the other B,A,A,B, so each A/B has 2 pairs with main first and
2 with the branch first. **Deviation from `prediction.md`:** it planned 8
rounds on one runner; each A/B instead split them over two runners, so the
pairs are on one machine but the 4 pairs are on two. Before the first A/B,
the only runs were the in-process tests the first addendum describes and
one 3,000-put smoke run of the harness on a Mac (branch only, all `Ok`).

## The result

Under 200,000 pipelined puts at production settings (10 ms tick,
check-quorum on, fsync on). The final build is the branch's source from
279ea38 on (279ea38, a1b5319 and 74a715a all build the same `rkv`,
33902bba199d). It ran in my second A/B (2 runners), the verifier's run
(2 runners, offload 50800616785 and 50800637876) and the third A/B (4
runners): 16 rounds on 8 runners, every round of it at these settings.
The first build, d5da975, refused writes at the pending bound only in the
server loop. C is the final build with applying not bounded.

| | main | final build | first build | C |
|---|---|---|---|---|
| Rounds | 16 | 16 | 4 | 12 |
| Leader kept its leadership | 1 | 15 | 4 | 9 |
| Rounds with `Timeout` answers | 0 | 1 (2,225) | 0 | 1 (5,373) |
| Leader status probes timed out (2 s) | 2 of 126 | 0 of 355 | 0 of 58 | 0 of 170 |
| Slowest leader status answer | 293 to 1,445 ms | 60 to 561 ms | 73 to 431 ms | 79 to 411 ms |
| Leader status p50 | 101 to 839 ms | 13 to 50 ms | 26 to 53 ms | 29 to 71 ms |
| Leader peak resident memory | 241 to 556 MiB | 13 to 93 MiB | 15 to 93 MiB | 37 to 127 MiB |
| `Ok` puts a second during the flood | 3,273 to 40,037 | 2,946 to 49,122 | 3,793 to 46,580 | 3,626 to 44,275 |
| Puts lost or wrong; refused puts applied | 0 | 0 | 0 | 0 |

Main's figures are the 16 main rounds beside the final build. `score.py`
prints these, each run's and each A/B's.

What main does under the flood is lose its leader: the leader's loop spends
its time applying (one engine write per entry, 75% of its loop in the first
addendum's profile) and appending, misses its ticks, and in 15 of 16
rounds a follower elects itself; the rest of main's burst is answered
`NotLeader` (up to 183,808 of 200,000). Its status is slow (p50 up to
839 ms) and rarely times out (2 probes of 126).

The final build kept its leader in 15 of 16 rounds. The one it lost was
on the verifier's slowest runner (main reached 3,273 `Ok` puts a second
there), and 2,225 puts were answered `Timeout` in it. It answered every
status probe, 2.0 to 9.9 times as often a second as main, pair by pair.

**The cost is throughput of accepted writes, and it varies by runner.**
Over the 12 pairs of adjacent main and final-build rounds, the branch
accepted 0.16x to 2.69x of main's `Ok` puts a second: under 0.7x in 4,
above 1x in 4. Most of the cost is the apply bound: C accepted more than
the final build in 9 of 10 adjacent pairs (0.90x to 2.13x of it), and more
than main in 5 of 6. The admission bounds alone kept the leader in 9 of
12 rounds.

## The third A/B: the head against the head without the apply bound

Predicted in `prediction-addendum-3.md` (b457d54, pushed alone before the
run). Arms: A main c9e5494, B the head 74a715a, C the head with applying
not bounded. Four runners, six rounds each, at 74a715a:

| Runner | Order | Offload run | CPU model |
|---|---|---|---|
| e1 | A B C C B A | 50803037322 | not recorded |
| e2 | A C B B C A | 50803061896 | not recorded |
| e3 | B C A A C B | 50803084102 | not recorded |
| e4b | C B A A B C | 50803879353 | Intel Xeon 6975P-C, 3.79 GHz |

The CPU model was not recorded on e1 to e3: the line that prints it was
added to the script after they were dispatched, at control's request,
and they had finished by then. The first dispatch of the C B A A B C
order, offload run 50803104918, was cancelled while it ran so that its
replacement would record the model, and 50803879353 replaces it. Its log
was read later, at the verifier's request: three rounds had completed
before the cancel. Not counted, because the rule fixed the run set in
advance. C lost its leader at 5,705 `Ok`/s, B kept it at 8,508, and A lost
it at 26,215. Counting them would not change the rule's result.

All 24 rounds returned. The rows are `ab3-*.jsonl`. Each runner's `rkv`
for A, B and C hashed 1deea44d30e6, 33902bba199d and fe38b387d7e6; C differs
from the verifier's C (ef912943d509) built from the same edit, which was
not looked into.

| | A main | B head | C no apply bound |
|---|---|---|---|
| Leader kept | 0 of 8 | 8 of 8 | 7 of 8 |
| Slowest leader status answer | 307 to 954 ms | 60 to 135 ms | 79 to 320 ms |
| `Ok` puts a second | 15,581 to 40,037 | 12,721 to 49,122 | 19,921 to 44,275 |

C against B, the 8 adjacent pairs (4 with B first): C's `Ok` puts a
second was 1.45x, 1.43x, 1.37x, 1.40x, 1.12x, 2.13x, 1.05x and 0.90x of
B's; B's slowest status answer was at most C's in 7 of 8.

**The decision, as fixed in the addendum:** the apply bound comes out only
if C keeps its leader in at least as many rounds as B and has the higher
rate in at least 6 of 8 pairs. C had the higher rate in 7 of 8, but kept
its leader in 7 rounds against B's 8, so **the apply bound stays**. It is
a margin of one round; over every run at these settings, C kept its
leader in 9 of 12 rounds and the final build in 15 of 16.

## Predictions, scored as written

| # | Prediction | Result |
|---|---|---|
| 1 | Main: at least half the leader probes time out | **Missed.** 0 of 44 (first A/B), 1 of 44 (second). Main's status is slow, not dead; the named cost is its leadership (11). |
| 1b | Main: follower probes all answer | Held, 16 of 16 rounds' follower probes in both arms. |
| 2 | Branch: no leader probe times out, slowest under 1 s | **Held**, every round: slowest 73 to 431 ms (point guess 200). |
| 3 | Branch: only `Ok` or `Overloaded`, at least 1 refused and 4,096 `Ok` | **Held**, every round: `Ok` 4.1% to 24.7% (point guess 40%). |
| 4 | Branch `Ok`/s 0.7x to 1.3x main's, every pair | **Missed** in all 4 pairs of the first A/B: 0.19x, 0.21x, 1.38x, 1.44x. |
| 4' | (second addendum) at least 0.7x, every pair | **Missed** in 3 of 4: 0.56x, 0.54x, 0.63x, 1.22x. |
| 5 | Branch leader peak memory at most 0.6x main's | **Held**, all 8 pairs: 0.04x to 0.30x (point guess 0.4x). |
| 6 | Main flood 2 to 40 s | **Held**: 2.2 to 7.4 s (the first addendum expected a miss; main's flood is short because its leader is deposed and the rest answered `NotLeader`). |
| 7 | Single puts, median within 15%, both orders | **Held**: branch/main 0.983 to 1.095 over all 8 pairs. |
| 8 | Branch keeps its leader every round | **Held**, 8 of 8. |
| 9 | Every `Ok` reads back; suite and jepsen pass | **Held**: 0 missing or wrong in 16 rounds; the full suite and jepsen pass on Linux and the Mac (below). |
| 10 | No `Overloaded` put applied | **Held**, 0 in 8 rounds. |
| 11 | Main and branch both keep their leader | **Missed for main**: it lost it in 7 of 8. |
| 11' | (second addendum) main loses it in at least 3 of 4, branch keeps it | **Held**: main 3 of 4, branch 4 of 4. |
| 12 | (third addendum) B keeps its leader in at least 7 of 8, C in at most 6 | **Missed** on C: B 8, C 7. |
| 13 | C's `Ok`/s at least 1.2x B's in at least 6 of 8 pairs | **Missed**: 5 of 8 (point guess 1.35x; median 1.39x). |
| 14 | B's slowest status at most C's in at least 5 of 8 pairs | **Held**: 7 of 8. |
| 15 | No `Ok` put lost or wrong, no refused put applied | **Held**, 24 of 24 rounds. |

Predictions 2, 3, 8 and 11' held in my A/Bs, the runs they were written
for. The verifier's run of the final build, which none of them predicted,
broke three of them once: its round B r5 lost the leader and answered
2,225 `Timeout`.

## Changes made between the runs

- After the first addendum, before any A/B: the apply bound (a pass stops
  applying at the next tick, past a floor of one entry).
- After the first A/B, recorded in the second addendum before the second:
  a connection's reader refuses a client write itself while the loop's
  published pending count is at the bound, so refusals stop costing the
  loop's passes.
- With the reader refusals (279ea38), the pending-bound test was rewritten:
  it reads exactly the 5,904 refusals first, then heals the partition and
  checks the 4,096 held puts commit `Ok`; the request timeout went from
  5 s to 20 s. At d5da975 it failed 10 of 20 on Linux (below).
- After the second A/B, test only (the A/B's code is unchanged): the burst
  test's request timeout went from 2 s to 20 s (144 of 4,096 held writes
  timed out inside the full suite on a Mac), and the pending-bound test
  sends each batch only once the leader has taken or refused every put
  before it (it waited for an empty queue, which holds before the reader
  has read the batch).

## Tests and mutants

**At d5da975 (offload run 50787125046).** fmt, clippy, the Python unit
tests, the README check, the seams check, the vectors and jepsen (seeds 1
to 5, txn, meta 2 to 4) passed. The full suite failed 1 of 505: the
simulator's pinned seed, re-pinned since (below). `tests/admission.rs`
failed 10 of 20, every failure in the pending-bound test, the burst test
passing in all 20 (tick share 0.976 to 1.005). 3 failed at the assert that
the queue bound refused nothing, and 7 at the assert that the loop refused
exactly 10,000 - 4,096; no run got an `Ok` (that assert is the next line,
227, and was never the one to fail). The run did not keep the asserts'
values, so the cause is inferred, not shown. The test waited for an empty
queue before each batch, which holds before the server's reader has read
the batch; on a slow runner batches can pile past 4,096 and the queue
bound refuses some. Held puts timing out at the test's 5 s request
timeout would free slots and lower the loop's count. Mutants M1 to M5 were
caught there (M1 by the burst test too, 3 of 3).

**At 279ea38 (offload run 50793429569)**, the same runner type:
fmt, clippy, the Python unit tests, the README number check, the rt seams
check and the protocol vectors pass; the full suite passes (506 tests);
`jepsen` seeds 1 to 5, `jepsen --txn` and `jepsen --meta` seeds 2 to 4
pass. `tests/admission.rs` passed 20 of 20, the leader running 0.946 to
0.998 of its ticks through the 100,000-put burst. In the pending-bound
test the readers made 3,886 to 5,904 of the 5,904 refusals.

Each mutant is a hand edit of the source, restored from a copy after it:

| Mutant | Test | Failed |
|---|---|---|
| M1 no queue bound | transport unit test | 1 of 1 |
| M1 no queue bound | burst test (queue peak at most 4,097) | **0 of 3** (3 of 3 at d5da975) |
| M1 no queue bound | read refusal test (`a_read_flood_at_a_slowed_leader_…`, added later) | 1 of 1 |
| M2 status refused past the queue bound | transport unit test | 1 of 1 |
| M3 no pending bound (loop and readers) | partition test | 3 of 3 |
| M6 readers do not refuse at the pending bound | reader unit test | 1 of 1 |
| M4 applying not bounded | burst test (tick share) | 3 of 3 |
| M5 no floor on applying | apply unit test | 1 of 1 |

M1 survives the burst test since the readers refuse writes at the pending
bound: once 4,096 writes are pending, a write burst is refused before it
is queued, so the queue no longer grows past the bound with or without
it. Only the unit test, which drains nothing, catches it. The queue bound
still caps everything else a burst can queue (reads, writes while fewer
than 4,096 are pending), but no end-to-end test showed it until the read
test below.

On a Mac at a686774 the full suite passes (504 tests) and the admission
tests pass in every run (tick share 0.62 to 0.80).

**The verifier's mutants at a1b5319** (offload runs 50800659428 and
50801112746). Caught: L1 (the loop's own pending check removed, the
readers' kept: the partition test, 3 of 3, and the burst's pending peak
reached 5,666 and 6,103), A3 (applying truncated without lowering
`committed_through`: the engine-marker panic, 2 of 2) and A4
(`apply_left` never set: tick share 0.258 to 0.433, 3 of 3). Survived:
P1 (the end-of-pass publish of the pending count removed: a leader that
reaches the bound then refuses client writes for ever), L2 (the loop
refuses admin writes too), C1 (the library client does not retry
`Overloaded`) and A5 (Raft rounds not stopped at the tick: tick share
0.641 to 0.817, over the floor).

**Tests added at 53b24bf for them.** The burst test now ends with a put,
and asserts two counters the leader keeps: the most entries one pass
applied, and the most Raft rounds it started, once its next tick was due.
With the bounds both are at most 1 whatever the machine's load, so they
pin the mechanism where the tick share cannot. The partition test now
sends a split while the leader is at the pending bound, which must be
proposed and commit after the heal, and a library-client put during the
partition, which must be refused, retried and taken after the heal. On a
Mac, one run each:

| Mutant | Fails at | Value |
|---|---|---|
| M4 applying not bounded | late applies | 2,686 and 4,080 (at most 1) |
| A5 rounds not stopped at the tick | late rounds | 4 (at most 1) |
| P1 no end-of-pass publish | the put after the burst; the client's put | `Unavailable(".. overloaded")` |
| L2 the loop refuses admin writes | the split | never proposed in 30 s |
| C1 the client does not retry `Overloaded` | the client's put | `Rejected("Overloaded")` |

**The tick share floor.** The burst test asserted that the leader ran at
least half its due ticks. Hosted macOS gave 0.454 (PR CI at a1b5319) and
0.441 (stress iteration 3); the verifier measured the unmutated head at
0.395 to 0.510 with 8 busy loops, 0.173 to 0.311 with 24 (and 0.142 to
0.315 with 24 on an EPYC 9V74 at 4f329ff), and 0.381 and
0.437 inside the full suite on Linux, against M4 (applying not bounded)
at 0.168 to 0.206 on a quiet runner. The share follows the CPU the
leader's thread gets, so no floor on it separates the bound from its
absence. The two counters above do that now, and the floor dropped to
0.1, a smoke check against starvation only. Measured on the same burst:

| | Tick share |
|---|---|
| main, 4-vCPU Linux runner (verifier, offload 50800701638) | 0.049, 0.060 |
| main, Mac | 0.002 to 0.005 |
| head 53b24bf, hosted Ubuntu, both tests, 20 runs (stress 50809366921) | 0.954 to 1.006 |
| head 53b24bf, hosted macOS, both tests, 20 runs (same run) | 0.374 to 0.741 |
| head, 24 busy loops on 4 vCPUs (verifier, a1b5319) | 0.173 to 0.311 |
| head, 24 busy loops on an EPYC 9V74 (verifier, 4f329ff, offload 50884543789) | 0.142 to 0.315 |
| M4, hosted Ubuntu, 20 runs (stress 50802279646) | 0.064 to 0.339 |
| M4, hosted macOS, 20 runs (same run) | 0.033 to 0.120 |

The floor is 1.4x under the head's lowest (0.142) and 1.7x over main's
highest Linux figure (0.060).
Both counters were 1 in all 40 hosted runs of the head.

**Two earlier tests that pipeline past the queue bound.**

- **The failure.** PR CI at b209ea3 (run 50813340380) failed on macOS in
  PR 163's `tests/read_index_batching.rs`. Of 10,000 pipelined gets,
  1,290 were answered `Overloaded`: the hosted macOS loop drained slower
  than the gets arrived, and the queue passed 4,096. The bound did what it
  is for, but the test expected every get to read the value.
- **Resending, first try (438ae59).** That test and `tests/slow_disk.rs`'s
  read flood (100,000 gets of a 16 KiB value) resent each refused get
  after 1 ms. PR CI at 438ae59 (run 50824207644) then failed on macOS in
  the read flood: tick share 0.391 over 9.5 s, with 599,242 gets resent.
- **The library client's backoff.** 10 ms, doubling to 200 ms (try branch
  profile/try-rf-pace, stress 50832674434, floor only printed). Hosted
  macOS: 20 of 20 above 0.6, but only just: 0.609 to 0.990, with 50,994 to
  187,184 resent. Answering and resending refusals costs CPU on the same
  machine. The same comparison with 1 ms (stress 50832679397) got no macOS
  runner.
- **What the tests do now.** `common::pipeline_resending` keeps at most
  3,584 requests unanswered, 512 under the queue bound. Admission control
  then has no reason to refuse one, and the flood measures the loop.
  Refusal under a read flood is now tested only in `tests/admission.rs`,
  `a_read_flood_at_a_slowed_leader_is_refused_past_the_queue_bound`. A 20 ms chaos stall slows the leader, so a
  20,000-get burst fills its queue on any machine. It asserts every get is
  answered with the value or `Overloaded`, at least one is refused, the
  replica's refusal count matches, the queue peak is at most 4,097, and a
  status request mid-flood is answered. On a Mac it passed 3 of 3 (13,012
  to 13,859 refused, queue peak 4,096). With the queue bound removed (M1)
  it fails: no get refused, queue peak 18,979. On a Mac the read flood ran
  0.991 to 1.002 of its ticks with 0 resent, quiet or under 10 busy loops.
- **What the window cost the read flood.** A pass now finds at most about
  3,500 gets, so the tick share no longer separates its bound from its
  absence. Serving with no clock bound gave 0.589 to 0.612 (caught 2 of
  3), and 0.641 to 0.898 in a later 3 runs.
- **The counter that replaces it.** The server now counts the reads one
  `serve_reads` call serves after its tick was due (`late_serves_peak`).
  The test asserts it is at most 64, the floor. At the head it was exactly
  64 in all 6 Mac runs, quiet or loaded. With no clock bound it was 1,697
  to 2,044.
- **The read-index test** still requires every get to read the write and
  under 1 Raft message a get; 0 gets were resent.
- **Hosted, 20 runs each** (try branch profile/try-rf-window, which differs
  from the head only in comments and in printing the floor instead of
  asserting it).
  - Read flood, Ubuntu, three runs of 20 (stress 50840275176, 50843481966,
    50880058096): tick share 0.988 to 1.002, `late_serves_peak` 64 in all
    60, 0 resent.
  - Read flood, macOS, 20 (stress 50880058096; two earlier runs got no
    macOS runner): 0.834 to 0.999, against the 0.6 floor; late serves 64
    in all 20, 0 resent.
  - `read_index_batching`, both systems: 20 of 20, 0 resent (stress
    50840279821).
- **Under load the floor's margin is thin, on main too.** The verifier
  paired main's read flood with the head's on one runner (offload
  50886042278). Under 8 busy loops main gave 0.691 to 0.803 and the head
  0.774 to 0.926, none failing. Under 24, both failed the 0.6 floor in all
  5 rounds: main 0.225 to 0.455, the head 0.270 to 0.369. So the margin
  predates this PR, and the window does not worsen it.

The simulator's pinned seed: the apply bound changed when entries apply,
which moved the seed `tests/sim.rs` pinned (18009247) off the path where a
node that stops after the heal is restarted. Offload runs 50787148311 and
50787171159 ran all 4,480 seeds of the earlier search at d5da975: every one
passed, and 18008793 and 18009443 take the path. The test now pins
18008793 (`docs/simulation.md`).

## A failure under load in `tests/leader_status.rs`

`a_new_leader_is_not_reported_leader_until_it_has_applied_its_term`
failed at :105 in push CI 50846945993 at 2cf8b84 (Ubuntu): `merge(0)`
returned `Ok(1)` where "shard 0 has no leader" was expected. The PR run on
the same head passed.

**The decision rule,** written 2026-12-21 17:31 UTC in the session notes,
before offload runs 50858459006 and 50858496195 were read. It was not in
a pushed file until this one; quoted as written:

1. **Pool.** Take all 550 loaded pairs: 150 from 50854396581, plus 200
   each from 50858459006 and 50858496195. Count failures per arm.
2. **Test.** One-sided Fisher exact test, H1: the head fails more often
   than main.
3. **If p < 0.05:** it is this branch's bug. Find it with the traces and
   fix it in PR 166 before merge.
4. **If p ≥ 0.05:** it is a pre-existing race, but only if the role traces
   show the same mechanism in both arms' failures. If main never fails, the
   traces must explain the head's failures before it may be called
   pre-existing. If they cannot explain them, it stays unexplained and
   nothing merges.
5. **Either way,** the test fix goes in with its own 20 of 20 check under
   the same load.

**Scored:** head 2 of 550, main 0 of 550, p = 0.25.

**The traces** (offload 50863340773, 8 busy loops: head 3 of 150, main
1 of 150) show one mechanism in all four failures, main's included. Node x
takes leadership by transfer; under load a follower times out on it within
the default 50 to 100 ms election timeout; a node that has already applied
the split wins and reports leader. The traces print the Raft role, not the
Status answer. That x never reported leader before applying its term
rests on the Status gate in the code and on the verifier's gate mutant
(status from the Raft role), which this test kills.

**But the branch appears to raise the rate on the EPYC 9V74.** Every
failure, in both arms, was on that CPU model. Three loaded runs landed on
it:

| Run | Load | Head | Head failed | main c9e5494 failed |
|---|---|---|---|---|
| 50854396581 | 4 busy loops | 2cf8b84 | 2 of 150 | 0 of 150 |
| 50863340773 | 8 busy loops | 2cf8b84 | 3 of 150 | 1 of 150 |
| 50880073136 | 8 busy loops | 4f329ff (fixed) | 0 of 150 | 0 of 150 |

One-sided Fisher exact, not the scored test:

- unfixed head 5 of 300 against main on the runs where the two ran side
  by side, 1 of 300: p = 0.108;
- against all of main's 9V74 rounds, 1 of 450: p = 0.040;
- the 8-busy-loop runs only, 3 of 150 against 1 of 300: p = 0.11.

So "pre-existing" is not a safe description. One candidate cause,
unchecked: this branch keeps ticks on time under load, which is its point.
On main, late ticks also delay the election timer, which stretches the
timeout.

**The fix (350b9c8):** `election_tick = 400` (2 to 4 s), as
`tests/slow_disk.rs` uses. The test moves leadership only by transfer.
Under 8 busy loops on four runners that were not 9V74s (offload
50867909461, 50867935096, 50867960574, 50867985741) it passed 600 of 600,
and main's unfixed test passed 600 of 600 too. On the 9V74 the fixed head
has 0 of 150; at the unfixed rate (5 of 300) that happens 8% of the time
even if the fix did nothing. **The fix is unproven on the 9V74.**

### Addendum, 2026-12-21 21:30 UTC: the fixed test on the 9V74, to 450 pairs

Written after PR 166 merged. The text above stays as it was at the merge.

After the merge, the fixed test (main 63c81a5, which carries 350b9c8's
`election_tick = 400`) ran against main c9e5494, 150 interleaved pairs a
run, under 8 busy loops on 4 vCPUs. Each dispatch checked its CPU first and
exited at once unless it was a 9V74. Nine dispatches, two of which landed:

| Offload run | CPU | Fixed failed | main failed |
|---|---|---|---|
| 50894107051 | AMD EPYC 9V45 | exited at the CPU check | |
| 50894133729 | Intel Xeon 6975P-C | exited at the CPU check | |
| 50894158237 | AMD EPYC 9V74 | 0 of 150 | 0 of 150 |
| 50899170655 | AMD EPYC 7763 | exited at the CPU check | |
| 50899198192 | AMD EPYC 9V45 | exited at the CPU check | |
| 50899226752 | Intel Xeon 8370C | exited at the CPU check | |
| 50899657361 | AMD EPYC 9V74 | 0 of 150 | 0 of 150 |
| 50899684236 | AMD EPYC 9V45 | exited at the CPU check | |
| 50899709818 | Intel Xeon 6975P-C | exited at the CPU check | |

Every loaded run on the 9V74, before and after the merge:

| Run | Load | Test | Test failed | main c9e5494 failed |
|---|---|---|---|---|
| 50854396581 | 4 busy loops | unfixed (2cf8b84) | 2 of 150 | 0 of 150 |
| 50863340773 | 8 busy loops | unfixed (2cf8b84) | 3 of 150 | 1 of 150 |
| 50880073136 | 8 busy loops | fixed (4f329ff) | 0 of 150 | 0 of 150 |
| 50894158237 | 8 busy loops | fixed (63c81a5) | 0 of 150 | 0 of 150 |
| 50899657361 | 8 busy loops | fixed (63c81a5) | 0 of 150 | 0 of 150 |
| **Total** | | unfixed 5 of 300, fixed 0 of 450 | | 1 of 750 |

One-sided Fisher exact tests, neither the scored test: no rule was fixed
before these runs, and the unfixed 5 of 300 is the 9V74 subset, picked
out after its failures were seen there, so its rate reads high.

- unfixed 5 of 300 against fixed 0 of 450: **p = 0.010**. At the unfixed
  rate, 0 of 450 happens with probability 0.0005.
- unfixed 5 of 300 against main 1 of 750: **p = 0.0085**.

So the fixed test no longer fails on the 9V74, where the unfixed one did.
It cannot be told apart from main there: at main's 1 of 750, 0 of 450
happens with probability 0.55. **The fix holds on the 9V74.** What stays
true: under its old 50 to 100 ms election timeout, the test failed more
often on this branch than on main (p = 0.040 and 0.108 above). The
unchecked candidate cause is unchanged.

## Limits

- Both bounds are fixed at 4,096 and were not tuned; the throughput cost
  above is with these values on 4-vCPU runners.
- Runner-to-runner spread is large: main's `Ok`/s ranged 13k to 32k and
  the first build's branch 3.8k to 46.6k. Pairs share a runner; the A/Bs
  do not.
- The harness sends with no session, so it never retries an `Overloaded`
  put; a retrying client's goodput was not measured.

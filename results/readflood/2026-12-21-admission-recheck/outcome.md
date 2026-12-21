# Outcome: PR 163's read flood at the admission-control head (Dec 21)

Scored against `prediction.md`, pushed first at 438ae59.

## The run

Offload run 50824206190, one 4-vCPU `ubuntu-latest` runner (AMD EPYC
7763). Raw rows: `abc-50824206190.jsonl`. Script: `rf-abc.sh`.

- **P:** e02e64c, before read batching.
- **M:** main c9e5494: read batching, no admission control.
- **H:** 438ae59: both.

The client was one `readflood` binary built at 438ae59. The log shows the
same sha256 (737799f6c3f5) in all three arms' directories. Order:
P M H H M P P M H H M P.

| Arm | Floods (s) | Leader msgs a get | Status probes failed | Slowest probe answer (ms) | Gets not answered with the value | Gets resent |
| --- | --- | --- | --- | --- | --- | --- |
| P | 12.713 to 15.213 | 2.126 to 2.144 | 6 to 7 a round | 385 to 717 | 90,910 to 92,281 (`Timeout`) | 0 |
| M | 1.320 to 1.487 | 0.258 to 0.310 | 0 | 17 to 36 | 0 | 0 |
| H | 1.397 to 1.489 | 0.262 to 0.303 | 0 | 20 to 36 | 0 | 0 |

H over M, adjacent rounds: 1.093, 1.068, 0.940, 1.089.

## Predictions

1. **Every H round answers all 100,000 gets with the value. Held.**
2. **H resends some gets in at least 2 of its 4 rounds, under 50,000 in
   each. Missed:** H resent none. The queue at this runner's leader never
   reached 4,096, so admission control never refused a get. On a Mac the
   same client resent 34,849 in a one-round smoke run. In the slow-disk
   read flood (16 KiB values), hosted macOS resent many more; see below.
3. **Each adjacent H–M pair is 0.8x to 2.0x. Held:** 0.940 to 1.093.
4. **Every H flood is under 3 s and every P flood over 9 s. Held:** H
   1.397 to 1.489 s, P 12.713 to 15.213 s. P over H, taking the k-th
   round of each, gives 8.9x to 10.4x.
5. **H's leader answers every probe, the slowest in under 100 ms. Held:**
   all answered, slowest 36 ms.
6. **H sends under 1.0 Raft message a get. Held:** 0.262 to 0.303.

## A correction on timing

The prediction says it was "written and pushed before any run of it". One
run came first: the one-round smoke run on this Mac (34,849 resent) ended
at 14:36:11 UTC, and the prediction was pushed at 14:37:41 UTC. Its result
was in hand when prediction 2 was written. The scored run, offload
50824206190, was created at 14:37:47 UTC. The prediction text stays as
pushed.

## What the docs say

By the rule fixed in the prediction, 1, 3 and 4 held. So `docs/raft.md`
keeps the PR 163 figure and adds this run's figures.

## Where refusals do happen

On this Linux runner, a 1-byte flood never filled the queue. Two places
it did:

- **This Mac** (smoke run, not scored): 34,849 resent, every get served.
- **Hosted macOS, PR CI at 438ae59** (`tests/slow_disk.rs` read flood, 16
  KiB values): 599,242 resent for 100,000 gets. The flood took 9.5 s and
  the leader ran 0.391 of its ticks, under the test's 0.6 floor. The
  test's client resent every refusal after 1 ms, so most refused gets came
  back several times. Its client now keeps fewer requests unanswered than
  the queue bound, and the serving bound is checked by a counter. The
  steps are in `results/writeflood/2026-12-21-admission/outcome.md`.

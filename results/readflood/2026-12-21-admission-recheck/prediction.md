# Prediction: PR 163's read flood at the admission-control head (Dec 21)

Written and pushed before any run of it.

## Why

`docs/raft.md` states PR 163's read-batching result: on a 4-vCPU runner,
100,000 pipelined gets on one connection took 1.16 to 1.23 s against
10.82 to 14.36 s before batching. That was measured with no queue bound.
Admission control (PR 166) answers `Overloaded` once 4,096 requests are
queued at a replica. In the slow-disk read flood (16 KiB values, a Mac),
41,037 to 56,335 of 100,000 gets were refused and resent. If the same
happens in this bench, the stated figure may not describe main after
PR 166 merges.

## The run

One offload run on a 4-vCPU `ubuntu-latest` runner. Three arms:

- **P:** e02e64c, main before read batching (the figure's "before").
- **M:** main c9e5494: read batching, no admission control.
- **H:** this branch's head: both.

**Only the server differs between arms.** The client is one `readflood`
binary, built once on the runner from the commit that adds this file. It
is copied unchanged into each arm's directory next to that arm's `rkv`,
and the run log prints each copy's sha256. P's and M's `rkv` are built
from their own commits.

Each round floods 100,000 1-byte gets on one connection. The client
resends an `Overloaded` get after a 1 ms pause (one pause per batch of
refusals the reader has passed back, not one per get), until the get
has another answer. The library client resends too, with its own
backoff, which this pause does not copy. The flood time
includes the resends, and the row counts them (`resent`). P and M never
answer `Overloaded`.

Order: P M H H M P P M H H M P (12 rounds, 4 per arm). The script is
`rf-abc.sh`, and the bench is `src/bin/readflood.rs` at the pushed head.

## Predictions

1. Every H round answers all 100,000 gets with the value.
2. H resends some gets in at least 2 of its 4 rounds. The Linux loop kept
   up better than the Mac's in PR 163, so the count stays under 50,000 in
   every round.
3. In each adjacent H–M pair, H's flood time is 0.8x to 2.0x of M's.
4. Every H flood takes under 3 s. Every P flood takes over 9 s. So H is at
   least 3x faster than P in every P–H pair taken by order.
5. H's leader answers every status probe during the flood, the slowest in
   under 100 ms.
6. H's leader sends under 1.0 Raft message a get in every round.

## What the README and docs will say

- If 1, 3 and 4 hold, `docs/raft.md` keeps the PR 163 figure and adds this
  run's H range and resend counts.
- If any of them misses, `docs/raft.md` gives this run's H figure in place
  of the PR 163 one, says what changed, and keeps the earlier figure as
  pre-admission.

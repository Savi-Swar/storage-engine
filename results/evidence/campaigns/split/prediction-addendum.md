# Splits and merges under fault injection: addendum to the prediction

Written on 2026-12-13, after `prediction.md` was pushed (3ff00ff) and
before any runner has run the campaign. The prediction stays as
committed. This file records one correction to it and what changed
between it and the campaign.

## Correction: prediction 6 quoted the wrong check time

Prediction 6 says "the fixed local run checked in 1.2 s". That figure was
from an earlier run. The committed run of the fix
(`results/evidence/jepsen-split/fix-seed1.json`, 120 s, 146,345 events)
took 349 s to check. The first local run at chunk length (600 s) was
killed by the chunk's time limit after 19 minutes in the checker, with no
verdict. So as written, prediction 6 would have failed in every chunk:
the campaign could not have decided anything.

## What changed because of it

**The checker's search was replaced** (`src/linearizability.rs`). The old
search kept a flag per event in every state, cubic time in a segment's
length, and the split nemesis makes long segments: one write retried for
seconds across a split overlaps thousands of reads of its key. The new
search's cost follows the number of operations in flight, not the
segment's length. Verdicts are defined the same way; only the search
changed.

**A checker that changed just before a campaign has to be shown able to
fail.** The validation is in `results/evidence/checker-validation/`:
both searches on every segment of recorded histories that the old one can
reach, recorded histories from c4133f6 (main before PR 125) that must be
refused, and violations planted in recorded clean histories. Segments
recorded from the broken servers are test fixtures
(`tests/fixtures/linearizability/`).

**Every chunk now runs a second check that shares no code with the
search** (`definite_violations`): it counts reads answered "absent" after
an acknowledged write, reads that returned a value after a later write
had been acknowledged, and acknowledged writes such a read skipped that
no read ever returned. It finds only violations of those shapes, so it
cannot replace the search, but any history it flags is wrong. A chunk the
search passes and this check flags is reported as a violation. The counts
are in each report under `oracle`.

**A failed chunk keeps its history.** Chunks run with `--save-history`;
the history is uploaded, gzipped, when the chunk does not exit 0, so a
failure can be checked again without rerunning it.

**Where it runs.** On main, after the pull request that adds the mode and
the checker change has merged; same mode, size and branch name as
predicted.

## Local measurements since the prediction

Laptop runs on the campaign branch, one seed each. They are smoke runs,
not evidence for the claim.

| Run | Length | Splits | Merges | Failed turns | Events | Check | Result |
|---|---|---|---|---|---|---|---|
| fix, seed 2 | 600 s | 19 | 19 | 0 | 899,543 | 0.31 s | linearizable, final state agrees, 0 apply errors |
| planted bug, seed 3 | 600 s | 21 | 20 | 0 | 790,562 | 0.22 s | not linearizable; fired at least 10 times |
| planted bug, seed 1 | 120 s | 4 | 4 | 0 | 156,912 | 0.05 s | not linearizable; fired at least 8 times |

## Predictions, as they stand now

- **1 to 4:** unchanged. The two 600 s runs did 19 and 21 splits, inside
  prediction 4's 10 to 30.
- **5 (5% to 30% of split or merge turns fail):** kept as made, but the
  local runs logged no failed turn at all. I now expect the runners to
  come in under 5% too, and the prediction to be wrong on the low side.
- **6 (no undecided checks):** stands, now for the new search.
  Confidence: 90%.
- **7, new.** The second check counts 0 absent reads, 0 stale reads and 0
  lost writes in every chunk of the correct build. In the negative
  control it counts at least one absent read and no lost write, because
  the planted bug is in reads only. Confidence: the same as predictions 1
  and 3, since it can only differ from the search by a checker bug.

## An undecided check is not a pass (added 2026-12-13, before the campaign)

Added at control's review, after the sections above were pushed (7c33f21)
and before any runner has run the campaign. Nothing above is changed.

The checker answers "unknown" for a segment when its search runs out of
budget: 2,000,000 states, or about 256 MB of states held (the second bound
is new; a search state holds its waiting operations, so the state count
alone did not bound memory). Unknown is never reported as a violation. It
is not a pass either:

- **The campaign's result carries the Unknown count**: the number of
  chunks whose check came back undecided (`unknown_chunks` in the
  summary; such a chunk exits 3 and fails the campaign run).
- **The claim "0 acknowledged writes lost, 0 wrong reads" holds only if
  that count is 0**, or if every undecided chunk's saved history has been
  checked again to a verdict on a runner with a larger budget
  (`jepsen --recheck <history> --budget <states>`; an undecided chunk
  uploads its history like any chunk that does not exit 0). A chunk left
  undecided is reported as undecided, and the claim is then made for the
  decided chunks only, with their hours.
- A recheck that decides a chunk is reported as a recheck, with its run
  and budget, not folded into the campaign's own count.

Prediction 6 (no undecided checks, 90%) is unchanged. In the eleven
recorded local runs no segment was undecided.

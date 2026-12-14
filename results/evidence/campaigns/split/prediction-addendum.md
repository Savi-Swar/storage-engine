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

## A second checker, and what an undecided check now means (added 2026-12-13, after review, before the campaign)

Added after the review of the pull request (the sections above were
pushed at addd80e), and before any runner has run the campaign. Nothing
above is changed.

**A third check runs in every chunk.** The reviewing session wrote a
second linearizability checker, the zone test of Gibbons and Korach
(`src/zone_check.rs`). It shares no code with the search, has no budget
and decides a history of any length. It now runs on every register
history beside the search and the oracle, and the report carries
`search`, `zone_test` and `checkers_agree`.

- A chunk whose search and zone test give different verdicts is counted
  as anomalous, whatever verdict it reports.
- **An undecided search no longer hides a certain violation.** Before
  this, a history the search could not decide exited 3 even if the
  oracle flagged it, so a negative control in that state would have
  counted as "not caught". Now a history the search passed or could not
  decide, and that the oracle flags or the zone test refuses, is
  reported as a violation.
- **An undecided search with nothing flagged is still undecided.** The
  zone test passing such a history does not make the chunk a pass. The
  rule of the section above stands as written: the chunk is listed under
  `unknown_chunks`, the campaign run fails, and the claim needs the
  chunk checked again to a verdict by the search with a larger budget
  (`jepsen --recheck <history> --budget <states>` on a runner). If a
  chunk is still undecided at 50,000,000 states, it is reported as
  undecided by the search, with the zone test's verdict beside it, and
  the claim is made for the chunks the search decided, with their hours.

**Prediction 6 (no undecided checks): I now give it 70%, not 90%.** The
prediction's text stands; this is the evidence since, and it goes
against it:

- The review ran the search on 6,000 synthetic histories and one was
  undecided at the full budget, with at most 8 operations in flight.
- That history is case 0 of the unit test
  `long_segments_agree_with_the_search`: 36,727 events, 36,724 of them
  from 5 clients and 3 that stay in flight for a third or more of the
  run, with one operation in 663 never answered. Its longest segment
  has 34,625 events; the search stops there after 2,000,000 states. The
  zone test passes the history, and so does the search when given
  8,000,000 states (`--recheck --budget 8000000`: 0.8 s and 400 MB on
  the laptop). So at the default budget the search can fail to decide a
  linearizable history when a few writes stay in flight across a very
  long segment, and a larger budget can decide it.
- The recorded local runs have segments that long (the longest 31,779
  events) and none was undecided, but they are half an hour of running
  in all (55 keys), and the campaign is 36 hours. Zero undecided keys
  out of 55 cannot support 90% for about 1,080.

What keeps it at 70% and not lower: in a real run a write stays in
flight for 3 s at most unless it was never answered, and a write that
was never answered counts as in flight only until the first read that
returns its value.

**Prediction 7, widened.** In every chunk of the correct build the zone
test refuses no key and `checkers_agree` is true. In the negative
control the zone test refuses at least one key. Confidence: as for
prediction 7.

## Run 1 failed on its node check; what run 2 is (added 2026-12-14, after run 1, before run 2)

Run 1 (49190855190, on 4a5964b) is scored in `outcome.md`. Its 36 chunks
were all linearizable by the three checks and none was undecided, but
the campaign failed: the node check left 12 chunks out, so 4.0 of the
planned 6 hours count.

**What changes for run 2, and only this.** The report now records the
wall-clock time the load started (`started_epoch_ms`), and the node
check places the monitor's samples by it, with no search for a start
that fits. Run 1's reports did not hold a start, and the estimate the
check used was early by what jepsen does before the load and after
stamping the report, which after PR 126 came to more than the 3 s the
check searched (`outcome.md` has the numbers). The summary counts the
reports that do not say when they started and fails the campaign if
there is one, and it writes each chunk's `start_estimate_early_s` (the
reported start minus the old estimate) to `chunks.jsonl`. Nothing in the
cluster, the nemesis, the load or the three checks changes. Run 2 is the
same campaign on the commit with that fix: 6 jobs of six 600 s chunks
and one negative-control chunk.

**Run 1's 12 chunks stay left out.** I argue their flags are false; I
did not measure it, because run 1 does not hold the start times. Run 2
measures it: for every chunk it gives the reported start beside the old
estimate.

**Predictions for run 2.**

8. *The old estimate was early by several seconds in every chunk*:
   reported start minus (report timestamp minus wall time) is between 2
   and 9 s in all 36 chunks, and larger in the chunks with more events.
   Confidence: 75%. If it is under 3 s in the chunks of the size run 1
   flagged, my explanation of run 1 is wrong and its flags may be real.
9. *No chunk is invalid.* With the start reported, no sample has a node
   missing outside a kill window. Confidence: 65%. The check is now
   stricter (a reported start cannot slide), a restarted node takes a
   moment to show in the process list, and I have not run the strict
   rule on a runner. A flag in run 2 gets read sample by sample against
   the node's own log before anything is said about it.
10. Predictions 1 to 4, 6 and 7 as before, at the same confidence.
    Prediction 5 as the first section of this addendum left it, and
    after run 1 I expect no failed split or merge turn.

**What run 2 can add to the claim.** If it is clean and complete, the
claim is made over run 2's 6 hours, with run 1's 4.0 counted hours
beside it as a second run. If run 2 flags chunks again, the claim stays
at the hours that count, and the flags are explained or the claim says
they are not.

## Two more things before run 2 (added 2026-12-14, after the section above was pushed, before run 2)

**Run 1's flags are now measured, not only argued.** The section above
says I did not measure where run 1's chunks started. The samples
themselves do: at any assumed start a sample contradicts the nemesis
schedule if a node is absent outside every kill window or present
inside one. All 27 chunks that have a sample with a node absent fit
with no contradiction at a start 3 to 9 s after the estimate; a chunk's
samples against another chunk's schedule fit in 16 of 135 pairings
(`outcome.md`, `run-49190855190/start-fit.json`). The 12 chunks still
stay left out.

**Two more changes for run 2**, neither to the cluster, the nemesis, the
load or the checks:

- A sample taken before the reported start is not checked: the load had
  not begun.
- A chunk that passes but that the node check flags keeps its nodes'
  logs. Run 1 deleted them, so the one file that says whether a node
  died could not be read.

Predictions 8 to 10 stand as written.

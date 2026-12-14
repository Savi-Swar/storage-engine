# Splits and merges under fault injection: outcome

Read against `prediction.md` (frozen at 3ff00ff) and
`prediction-addendum.md`. One section per run, appended as runs finish.

**Where it stands after two runs.** Run 2 is clean and complete: 6.0
hours, 36 chunks, 785 splits and 764 merges, 0 acknowledged writes lost,
0 wrong reads, 0 undecided checks, no chunk left out. Run 1 counts 4.0
hours with the same result. Together that is 10.0 counted hours over 60
chunks, with 1,298 splits and 1,263 merges. Run 1's red summary was its
node check's error, which run 2 measures (the last part of run 2's
section).

## Run 1: 49190855190, 2026-12-14, on main at 4a5964b

`campaign/linear-split-6h-6j`: 6 jobs of six 600 s chunks under
`--nemesis split,kill,pause,partition,stall`, then one negative-control
chunk. 01:18Z to 02:32Z. Files: `run-49190855190/` (the campaign's own
`summary.json` and `chunks.jsonl`, the control's report, `nemesis.json`,
and `analyze.py` with the three files it makes from the run's artifacts).

**The campaign run failed, and not on a verdict.** It planned 6 hours and
counts 4.0: its node check left 12 of the 36 chunks out as invalid, and a
campaign that ends short of its planned load fails. No chunk was
anomalous and none was undecided.

| | Counted (24 chunks) | Left out by the node check (12) | All 36 |
|---|---|---|---|
| Load | 4.0 h | 2.0 h | 6.0 h |
| Linearizable by search, zone test and oracle; final state agrees | 24 | 12 | 36 |
| Undecided checks | 0 | 0 | 0 |
| Absent reads, stale reads, lost writes (oracle) | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 |
| Apply errors | 0 | 0 | 0 |
| Splits | 513 | 247 | 760 |
| Merges by the nemesis | 499 | 243 | 742 |
| Split or merge turns that failed | 0 | 0 | 0 |
| Acknowledged writes | 30,568,940 | 15,770,546 | 46,339,486 |
| Answered reads | 74,983,697 | 39,325,861 | 114,309,558 |
| Events checked | 105,552,664 | 55,096,411 | 160,649,075 |

Other faults over the 36 chunks: 1,526 kills, 1,572 pauses, 1,600
partitions, 1,526 disk stalls. The longest check took 4.41 s (7.2 million
events).

**Negative control: caught.** The chunk on the
`RKV_BREAK=reads-skip-serve-bounds` build was not linearizable; the
planted bug fired at least 10 times. The oracle counts 42 absent reads on
keys 1 to 4 and no stale read or lost write, and the zone test refuses
the same four keys.

### What the claim is after run 1

**Over 4.0 hours of counted load (24 chunks, 513 splits and 499 merges
under kills, pauses, partitions and disk stalls): 0 acknowledged writes
lost and 0 wrong reads, with 0 undecided checks.** The meaning and limits
of "lost" are the prediction's: a lost write that the next write covers
before any read is not seen.

The 12 chunks left out do not count toward that, by the rule the campaign
ran under. Their own checks were as clean as the others'.

### Why 12 chunks were left out, and whether a node died

The node check (`scripts/campaign_node_check.py`) reads the resource
monitor's once-a-minute samples and flags a chunk when a node is missing
from a sample outside its kill-to-restart windows. Each of the 12 was
flagged for one or two samples. A node dying on its own under splits
would be a bug in the engine and the headline of this run, so this is
the first question. **No node died on its own. The check had the start
of each chunk's load several seconds early, and that is a change of mine
in PR 126.** Three things say so.

**1. jepsen is the parent of every node and saw none exit.** It starts
each `rkv server` as its own child, and before every nemesis action and
again at the end it asks each child whether it has exited. A node that panicked, aborted or was killed by the kernel
would be listed under `node_problems` and the chunk would exit 4. All 36
chunks exited 0 with `node_problems` empty. Only the nemesis kills and
restarts nodes; a split does not restart a process.

**2. The node logs cannot be read.** A chunk keeps its nodes' logs only
when it fails, and these 12 passed, so their logs were deleted with the
node data. Run 2 keeps them for any chunk the node check flags.

**3. The samples themselves place the start, and they place it late.**
At any assumed start a sample can contradict the nemesis schedule in two
ways: a node absent outside every kill window, or a node present inside
one. A node seen alive in the middle of its own kill window cannot be a
crash; it can only be a wrong start.

- At the start the check estimated, the 36 chunks have 34 absences
  outside a window and 12 presences inside one.
- 27 chunks have at least one sample with a node absent (39 such
  samples). For all 27 there is a start 3 to 9 s later than the estimate
  with no contradiction of either kind. Within the 3 s the check
  searched, 10 of the 27 have one.
- Control: a chunk's samples against the schedule of another chunk of
  the same job fit that way in 16 of 135 pairings. A schedule does not
  fit by sliding it.
- The fit lets 0.6 s at either end of a kill window decide nothing, and
  places a sample half a second into the second it is stamped with. Both
  are my choices (the review of PR 127 asked for them to be stated).
  With no allowance at all, 24 of the 27 fit and the control fits 12 of
  135; the three that do not are job0-chunk5 (one of the 12), job1-chunk3
  and job4-chunk0. At 0.3 s and at 1.0 s all 27 fit (control 14 and 18).
  With the sample placed at the start or the end of its second, all 27
  fit (control 17 and 16). `start-fit.json` has the table under
  `sensitivity`.
- One offset per job leaves 0 or 1 contradiction in each job: 4.2 to
  4.3 s, 3.95 to 4.65 s and 3.35 to 4.35 s in the three jobs with 2.7 to
  3.3 million events per chunk, 4.4 s at 4.2 million, and 7.95 to 8.75 s
  and 6.0 to 8.65 s in the two jobs with about 7 million.

`run-49190855190/start-fit.json` has every chunk; `analyze.py` makes it
from the run's artifacts.

Where the seconds come from:

- The check places the samples (wall-clock seconds) on the nemesis
  schedule (milliseconds from the start of the load). The reports did not
  say when the load started, so it estimated the start as the report's
  timestamp minus the chunk's wall time, and searched 3 s either side.
- That estimate is early by two things: what jepsen does before the load
  starts (it starts the nodes and waits for them to answer) and what it
  does after it stamps the report (it writes the history, checks it and
  writes the report). On the 50-hour campaign (run 47528535976) the
  search never had to move the start more than 2.45 s. PR 126 added to
  the second part: every register chunk now writes its history to disk
  (here 2.7 to 7.2 million events) and runs two more checks.
- A 30 s run on the laptop with the fixed binary: the load started 2.5 s
  after jepsen was launched, and the old estimate was 4.5 s early on a
  history of 61,511 events
  (`run-49190855190/local-run-with-start.json`). That is the laptop, not
  a runner.

The 12 chunks still stay left out, and run 1 counts 4.0 hours. The rule
the campaign ran under flagged them, and which chunks count is not
something to change after seeing the result. What the evidence above
changes is the reading of the flags: they are the check's error, not the
engine's.

**Fix, before run 2:** the report now records when the load started
(`started_epoch_ms`), and the node check uses it as it is, with no
search. A reported start cannot slide to explain an outage away, so the
check is stricter than before as well as right about the start. The
summary fails a campaign whose reports do not say when they started. A
chunk that passes but that the node check flags now keeps its nodes'
logs. Run 2 is the same campaign on the commit with those changes.

### The predictions, scored on run 1

| # | Prediction | Result |
|---|---|---|
| 1 | No chunk is anomalous (70%) | Held. 36 of 36 linearizable, final state agreeing. |
| 2 | No apply errors (75%) | Held. 0 in every chunk. |
| 3 | The negative control is caught (85%) | Held. Not linearizable; fired at least 10 times. |
| 4 | 10 to 30 splits per chunk; 360 to 1,080 in all | Held. 21.1 per chunk (14 to 26), 760 in all, 742 merges. |
| 5 | 5% to 30% of split or merge turns fail; at most 2 invalid chunks | Wrong twice. No turn failed, of 1,502 (the addendum already expected the low side). 12 chunks were invalid, none for the reason predicted: every chunk merged back. |
| 6 | No undecided checks (90%, lowered to 70% before the run) | Held. 0 undecided. |
| 7 | Oracle counts 0, 0, 0 in every correct chunk; in the control at least one absent read and no lost write; zone test refuses no key and the checks agree; in the control it refuses a key | Held. Control: 42 absent reads, 0 lost writes, 4 keys refused. |

What would have changed the claim, from the prediction: an anomalous
chunk (none), a missed control (caught), fewer than 100 splits (760).

### What run 1 does not show

- Anything about the gaps the prediction lists: transactions across a
  split, two admins, more than one split outstanding, replica moves
  during a split.
- That a failed split or merge is handled: none failed. The retry paths
  PR 125 fixed were exercised by their unit tests, not by this run.
- The clients' rejected operations are not errors: the 0.6 to 4.3
  million rejections per chunk are `WrongShard` replies, a stale map
  being corrected.

## Run 2: 49233649272, 2026-12-14, on main at 4cd407b

The same campaign with PR 127's changes: each report says when its load
started, the node check uses that with no search, and a passing chunk
the node check flags keeps its nodes' logs. The cluster, the nemesis,
the load and the three checks are run 1's. 07:15Z to 08:29Z. Every job
succeeded, the summary included. Files: `summary.json`, `chunks.jsonl`,
`nemesis.json` and the control's report in this directory, and
`run-49233649272/` (`analyze.py` and the three files it makes from the
run's artifacts).

| | All 36 chunks |
|---|---|
| Load | 6.0 h, none left out |
| Linearizable by search, zone test and oracle; final state agrees | 36 |
| Undecided checks | 0 |
| Absent reads, stale reads, lost writes (oracle) | 0, 0, 0 |
| Apply errors | 0 |
| Chunks the node check flags | 0 |
| Splits | 785 |
| Merges by the nemesis | 764 |
| Split or merge turns that failed | 0 |
| Acknowledged writes | 44,209,623 |
| Answered reads | 109,320,572 |
| Events checked | 153,530,209 |

Other faults: 1,554 kills, 1,555 pauses, 1,525 partitions, 1,569 disk
stalls. The longest check took 4.93 s. `node_problems` is empty and the
exit code 0 in all 36.

**Negative control: caught.** Not linearizable; the planted bug fired at
least 10 times. The oracle counts 34 absent reads on keys 1 to 4 and no
stale read or lost write, and the zone test refuses the same four keys.

### What the claim is after run 2

**Over run 2's 6.0 hours (36 chunks, 785 splits and 764 merges under
kills, pauses, partitions and disk stalls): 0 acknowledged writes lost
and 0 wrong reads, with 0 undecided checks and no chunk left out.** Run
1's 4.0 counted hours stand beside it as a second run with the same
result. "Lost" is the prediction's: a lost write that the next write
covers before any read is not seen.

### What run 2 measured about run 1's failure

Run 1 was left as an argument plus a fit to its samples. Run 2 has the
start in every report, so it measures the thing directly
(`run-49233649272/start-check.json`).

- **The old estimate of the start was 3.30 to 9.17 s early** in run 2's
  36 chunks, 5.53 s on average, and past the 3 s the old check searched
  in every one of them. It grows with the history (correlation with the
  number of events 0.84): 4.2 to 4.9 s on average in the four jobs with
  2.9 to 4.2 million events per chunk, 8.35 s in the job with 7.0
  million. One job at 4.2 million averaged 6.5 s, so the runner matters
  too.
- **With the reported start the samples agree with the schedule.** 55
  samples have a node absent. Allowing 0.6 s at a window's ends, none
  is outside a kill window and no node is present inside one. With no
  allowance there are 7 of each, which is what a sample stamped to the
  whole second gives. At the old estimate the same samples give 50
  absences outside a window and 11 presences inside one.
- **The check as it was for run 1 flags 17 of run 2's 36 chunks.** Run
  on the same artifacts with the start taken out of the reports, it
  finds a node "down" in 17 chunks. With the reported start it flags
  none, and jepsen saw no node exit. Run 1's 12 flags were this.
- **Chunk position does not matter.** The estimate's error averages 5.43
  to 5.60 s at each of the six positions in a job, and the old check's
  17 flags fall 2, 2, 3, 3, 4 and 3 across them. Run 1's flags on the
  last chunk of five jobs out of six were not a larger error there.

### The predictions, scored on run 2

| # | Prediction | Result |
|---|---|---|
| 1 | No chunk is anomalous (70%) | Held. 36 of 36. |
| 2 | No apply errors (75%) | Held. |
| 3 | The negative control is caught (85%) | Held. |
| 4 | 10 to 30 splits per chunk; 360 to 1,080 in all | Held. 21.8 per chunk (13 to 27), 785 in all, 764 merges. |
| 5 | Some turns fail (as revised: none expected after run 1); at most 2 invalid chunks | Held as revised: no turn failed of 1,549, no invalid chunk. The original 5% to 30% was wrong in both runs. |
| 6 | No undecided checks (70%) | Held. |
| 7 | Oracle 0, 0, 0 in every correct chunk; the control has an absent read and no lost write; the zone test agrees | Held. Control: 34 absent reads, 0 lost writes, 4 keys refused. |
| 8 | The old estimate was 2 to 9 s early in all 36 chunks, more with more events (75%) | Missed by one chunk. 35 of 36 are in the range; one, with 7.1 million events, is 9.17 s. More with more events: yes. |
| 9 | No chunk is invalid (65%) | Held. |

### What neither run shows

- Anything about the gaps the prediction lists: transactions across a
  split, two admins, more than one split outstanding, replica moves
  during a split.
- That a failed split or merge is handled: none failed in 3,051 turns
  over the two runs. The retry paths PR 125 fixed were exercised by
  their unit tests, not by these runs.
- A node dying on its own under splits and being caught by the strict
  node check: no node died, so the check's "yes" has only its unit tests
  behind it.

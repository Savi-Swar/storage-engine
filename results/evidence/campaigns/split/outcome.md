# Splits and merges under fault injection: outcome

Read against `prediction.md` (frozen at 3ff00ff) and
`prediction-addendum.md`. One section per run, appended as runs finish.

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

### Why 12 chunks were left out

The node check (`scripts/campaign_node_check.py`) reads the resource
monitor's once-a-minute samples and flags a chunk when a node is missing
from a sample outside its kill-to-restart windows. Each of the 12 was
flagged for one or two samples. I think every flag is false, and that the
cause is a change of mine in PR 126:

- The check has to place the samples (wall-clock seconds) on the nemesis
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
- A 30 s run on the laptop with the fixed binary shows the size of it:
  the load started 2.5 s after jepsen was launched, and the old estimate
  was 4.5 s early, on a history of 61,511 events
  (`run-49190855190/local-run-with-start.json`). That is the laptop, not
  a runner.
- For each of the 12 flagged chunks there are start offsets at which
  every missing sample falls inside a kill window, and the smallest such
  offset is between 3.05 and 7.05 s: just past the search, and larger for
  the chunks with more events (3.05 to 3.75 s at 2.8 to 4.3 million
  events, 5.1 to 7.05 s at 6.7 to 7.0 million). `start-offsets.jsonl` has
  the range for every chunk. Each of the 24 chunks that passed also has
  offsets past 3 s that explain it (the tightest range ends at 3.6 s).
  No one offset fits all 36: one chunk needs 7.05 s or more. That is
  what an offset that grows with the history would give.
- jepsen starts every node as its own child and looks for exited
  children at every nemesis turn and at the end (`node_problems`). It saw
  none in any of the 36 chunks.

That is an argument, not a measurement of run 1's start times, which its
reports do not hold. So the 12 chunks stay left out, and run 1 counts
4.0 hours.

**Fix, before run 2:** the report now records when the load started
(`started_epoch_ms`), and the node check uses it as it is, with no
search. A reported start cannot slide to explain an outage away, so the
check is stricter than before as well as right about the start. Run 2 is
the same campaign on the commit with that fix.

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

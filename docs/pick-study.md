# Pick study: how compaction picks behave at 4 threads

> Dated working record (written 2026-12-24), not a current claim: its figures describe that date and are not kept current.

## The question

The engine picks a compaction from the level with the highest score
(its size over its target; L0: file count over the trigger). With several
compaction threads, a level can be picked again while an earlier
compaction is still moving bytes out of it. The score counts those bytes
as still there, so a second merge from L1 into L2 can be picked when L1,
less its bytes in flight, is already under its target: an over-pick. Its
merge reads and rewrites L2 parent bytes that a single-thread engine
would not touch.

## The tools

- **Pick trace** (`Db::trace_picks(true)`, `ycsb --trace-picks`): every
  pick is recorded into `stats().picks` as a `PickRecord`, with its
  level, output level, whether it was a trivial move, input and parent
  bytes, the level's size and target, the level's bytes in flight
  (`level_in_flight`), the number of compactions running, and the score
  the engine picked by (`score`). Off by default; diagnostic only.
- **`Options::score_less_in_flight`** (`ycsb --score-less-in-flight`):
  scores a level by its size less its bytes in flight. Off by default.
  A row records the value of the Options the engine ran with.
- **`ycsb --existing`**: runs a workload on a database already loaded
  and settled (made by `--workload load --keep`, copied in), so counters
  and the trace cover the run phase and its settle only.

## The studies

- `results/pick-study/2026-12-23-explore/`: unscored traces of 1M runs
  (where the over-picks are).
- `results/pick-study/2026-12-23-scored/`: the first prediction,
  withdrawn unscored (its addendum says why).
- `results/pick-study/2026-12-23-pilot/`: unscored base-only pilot of the
  second design (noise and power).
- `results/pick-study/2026-12-23-v2/`: the frozen prediction, job,
  scorer and power simulation; the outcome is added beside it.

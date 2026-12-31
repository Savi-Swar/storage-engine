# Prediction: the fault campaigns, rerun at one commit of main

Written 2026-12-30 (UTC), before any scored job was dispatched.

Four README claims rest on fault campaigns that ran at commits older than
main (each old `summary.json` names its commit), and on a Raft simulator
sweep whose record (`results/evidence/raft-sweep.jsonl`) has no commit and
no time. This rerun repeats them at one commit, on free GitHub-hosted
runners, one chunk per job. This file says what is run, what must come out,
and how it is scored. Its numbers are in `bands.json` beside it, which
`score.py` reads; `scripts/test_campaign_rerun.py` fails if a table below
and `bands.json` differ, or if `bands.json` is not what
`python3 -I -B scripts/campaign_rerun.py derive-bands` computes from the
committed files of the old campaigns.

## What is fixed

| Constant | Value |
|---|---|
| `repo` | Savi-Swar/storage-engine |
| `commit` | 306ff0617a03b187de0c60291451f6931022d04a |
| `runner_label` | ubuntu-latest |
| `chunk_secs` | 600 |
| `seed_step` | 1000 |
| `replacement_first_job` | 900 |
| `control_jobs` | 999, 998, 997 |
| `invalid_stop_at` | 3 |
| `max_attempts` | 3 |


`runner_label` is the label the old campaigns ran on (`runs-on:
ubuntu-latest` in `.github/workflows/campaign.yml`); `offload -L` asks for
it. Each job records the image, kernel, CPU model, core count and `rustc
-V` it actually got (`runner` in its record).

`chunk_secs` is the load of every chunk. `control_jobs` are the job numbers
of a campaign's negative control (the second and third are used only if the
one before is void). `invalid_stop_at`, `max_attempts`, the tolerances and
the job numbers are choices made here, not measurements.

## The campaigns

| Campaign | Mode | Chunks | Seed base | Seeds of jobs 0 to N-1 | Replacement jobs | Voids tolerated | Nemesis | Control |
|---|---|---|---|---|---|---|---|---|
| txn | `txn` | 300 | 6100000000 | 6100000000 to 6100299000 | 900 to 907 (8) | 6 | kill,pause,partition,stall | `scripts/negative-controls.sh 30`: ignore-locks, no-first-committer-wins |
| linear-split | `linear-split` | 36 | 6200000000 | 6200000000 to 6200035000 | 900 to 903 (4) | 2 | split,kill,pause,partition,stall | `RKV_BREAK=reads-skip-serve-bounds` |
| linear-skew | `linear-skew` | 60 | 6300000000 | 6300000000 to 6300059000 | 900 to 903 (4) | 2 | kill,pause,partition,stall,skew | `RKV_BREAK=local-reads` |
| txn-skew | `txn-skew` | 60 | 6400000000 | 6400000000 to 6400059000 | 900 to 903 (4) | 2 | kill,pause,partition,stall,skew | `RKV_BREAK=tso-trusts-clock` |


A fifth item, `raft-sweep`, runs the ignored test `thousands_of_seeds` of
`tests/raft_sim.rs` twice (jobs 0 and 1): 2,000 three-node and
500 five-node seeds of 2,000 steps, the configuration of the one old record
(`results/evidence/raft-sweep.jsonl`).

That is 462 jobs when nothing is void: 456 chunks (76 hours of load,
`chunks x chunk_secs`), 4 controls and 2 sweeps. Order: `raft-sweep, linear-split, linear-skew, txn-skew, txn`;
inside a campaign the control runs first and no chunk is dispatched until
it is caught.

**Seeds.** The seed of job `J` of a campaign is `seed base + 1000 x J`.
Jobs `0` to `N-1` are the campaign. Jobs `900` and up are replacement seeds,
used in order, one for each chunk whose load does not count. The control
of a campaign uses the seed of job `999`. No seed of the plan appears in an
old campaign's `chunks.jsonl` (the test checks this). The plain `txn`
control uses seed 1, which `scripts/negative-controls.sh` sets. The sweep
takes no seed: the test's seeds are in `tests/raft_sim.rs`.

**The no-skew comparison.** The old `txn-skew-10h` was compared with a
separate `txn-10h` run at the same commit. Here the first 60 chunks of the
`txn` campaign (jobs 0 to 59) are that comparison: same commit, same
runner label, same chunk length, no skew. They are not run twice.

## The exact command of a job

A job is one `offload` run. Its command is one of three scripts beside this
file with its fields filled in, gzipped and base64-encoded:

```
offload -L -t MINUTES -n Savi-Swar/storage-engine 306ff0617a03b187de0c60291451f6931022d04a \
  'echo BASE64 | base64 -d | gunzip > "$OUT/job.sh" && echo "SHA256  $OUT/job.sh" | sha256sum -c - && bash "$OUT/job.sh"'
```

`python3 -I -B scripts/campaign_rerun.py payload CAMPAIGN JOB` prints the
script of any job and `plan --full` the whole command; the driver decodes
each command and compares it with the script before it dispatches.

| Job | Script | Fields | `-t` |
|---|---|---|---|
| chunk | `job-chunk.sh` | `MODE` = the campaign's mode, `JOB`, `SECS` = 600, `SEED` = the job's seed, `FEATURES` empty, `DIR` = `campaign-<mode>-job<J>-chunk0` | 40 |
| control of linear-split, linear-skew, txn-skew | `job-chunk.sh` | as a chunk, with `FEATURES` = `--features negative-controls`, `export RKV_BREAK=<bug>` after the build, `DIR` = `negative-control-job<J>`, and `python3 -I scripts/campaign_summary.py --negative-control` after the chunk | 40 |
| control of txn | `job-txn-controls.sh` | `SECS` = 30; runs `scripts/negative-controls.sh 30` unchanged | 30 |
| sweep | `job-sweep.sh` | `timeout 1800 cargo test --release --test raft_sim -- --ignored --exact thousands_of_seeds --nocapture` with `LSM_EVIDENCE_DIR` set to the job's own output directory | 45 |

`job-chunk.sh` builds with `cargo build --release [FEATURES] --bin rkv
--bin jepsen` (the repo's release profile), sets up `out/state` and the work
disk as the set-up step of `.github/workflows/campaign.yml` does, starts
`scripts/campaign_monitor.sh`, and runs `scripts/campaign_chunk.sh`
unchanged with `CHUNK=0`, `SEED_BASE` = the job's seed, `CHUNK_SECS` = 600.
That script runs, under `timeout 1500`:

| Campaign | Command line of `scripts/campaign_chunk.sh` |
|---|---|
| txn | `target/release/jepsen --txn --duration 600 --seed SEED --trace-mb 128 --save-history --dir WORK/0 --out out/0` |
| linear-split | `target/release/jepsen --nemesis split,kill,pause,partition,stall --duration 600 --seed SEED --trace-mb 128 --save-history --dir WORK/0 --out out/0` |
| linear-skew | `target/release/jepsen --nemesis kill,pause,partition,stall,skew --pinned-readers --duration 600 --seed SEED --trace-mb 128 --save-history --dir WORK/0 --out out/0` |
| txn-skew | `target/release/jepsen --txn --nemesis kill,pause,partition,stall,skew --duration 600 --seed SEED --trace-mb 128 --save-history --dir WORK/0 --out out/0` |

The job then copies `out/0/` to offload's `$OUT`, prints `chunk.json`, the
report and `resources.log` into the job log between `=====BEGIN` and
`=====END` lines, and exits with jepsen's exit code (a control: with that
of `campaign_summary.py --negative-control`; 90 if the build failed, 97 if
the chunk script wrote no `chunk.json`).

## What must be 0

For each of the four campaigns, over its chunks (controls apart):

- `violations`: chunks where a checker found something: jepsen exit 1 or 2,
  `linearizable` false, a recorded violation, search, oracle and zone test
  in disagreement, a final-state mismatch, any absent read, stale read or
  lost write in the oracle's counts, apply errors, an audit problem, a
  snapshot-isolation violation, or a final total that is not the expected
  total (txn modes).
- `undecided_chunks`: register chunks whose search ran out of budget
  (`linearizable` null).
- `failed_chunks`: any other chunk that did not pass: another non-zero exit
  (too few operations, a timeout), no report or more than one, a report
  without its start time, no `resources.log`, a job command that timed out.
- `invalid_chunks`: jepsen exit 4 or a node problem in the report, or a
  resource sample with a node missing outside the nemesis's kill windows
  (the rule of `scripts/campaign_node_check.py`).
- `nonzero_exits`: chunks whose `chunk.json` has an exit code other than 0.
- `lost_acknowledged_writes`, `apply_errors`, `node_problems`: the sums of
  the reports' `oracle.lost_writes`, `apply_errors` and `node_problems`.
- `evidence_errors`: files that contradict their record (a hash, a job
  number, a duplicate seed, a job outside the plan).

For the sweep: `violations` (the record's own count, in both runs),
`failed_chunks` (a run that exited non-zero or wrote no single record
line), and `fields_that_differ_between_runs`: the simulator is
deterministic, so every field of the record except `secs` and the two load
averages must be identical in the two runs.

A campaign **passes** only if every planned chunk (or its replacement) is
there and passed, every item above is 0, its control was caught, and its
voids are within the tolerance. A missing chunk makes it `incomplete`,
never passed. The bands below are scored separately: a band miss is
reported as a missed prediction and does not turn a pass into a fail, and
no band turns a fail into a pass.

## The negative controls

Each campaign must show that its checker catches a planted bug on this
commit, with the server built with `--features negative-controls`:

| Campaign | Bug | Read as caught when |
|---|---|---|
| linear-split | `RKV_BREAK=reads-skip-serve-bounds` | all of the chunk rule below |
| linear-skew | `RKV_BREAK=local-reads` | all of the chunk rule below |
| txn-skew | `RKV_BREAK=tso-trusts-clock` | all of the chunk rule below |
| txn | `ignore-locks` and `no-first-committer-wins` | all of the script rule below, for both bugs |

Chunk rule (the rule of `scripts/campaign_summary.py --negative-control`,
plus the planned shape): the control chunk has the planned seed, 600 s and
nemesis; its one report says `negative_controls_build` true and
`rkv_break` = the bug; jepsen exited 1; the report records a violation
(`is_bad`); `rkv_break_fired` counts at least one firing; and the summary
script exited 0. A control that ran as planned and fails any of these is
**missed**, and its campaign stops before any chunk runs.

Script rule: `scripts/negative-controls.sh 30` exited 0, and for each of the
two bugs its report is of a txn run on the broken build with that
`rkv_break`, lasted 30 s, is newer than the job's start (the job deletes
the committed copies first), has a non-zero jepsen exit code, and records
an audit problem or a snapshot-isolation violation. These two runs are 30 s
with no nemesis and seed 1, as the script has always run them; they are not
600 s chunks under faults. The script's third run (`learner-read-quorum`)
belongs to a campaign that is not rerun here; its file is kept and not
scored.

## Bands

A band is the range a figure of the rerun is predicted to fall in. `Old
figure` is `min / median / max` over the old chunks, or the old total.
`sources/old-per-chunk-nemesis.json` holds the per-chunk fault counts of
four old campaigns, taken from the `nemesis-counts` lines of their job
logs; its column sums equal the committed `summary.json` and
`nemesis.json` of each (the test checks this).

- R1: per-chunk count: floor(0.85 x old min) to ceil(1.15 x old max) over the old chunks.
- R1r: median over chunks of a per-chunk ratio: 0.85 x old per-chunk min to 1.15 x old per-chunk max, rounded outward to 0.01.
- R2: campaign total of all faults: floor(0.97 x lowest) to ceil(1.03 x highest) old total, each scaled to the planned load.
- R3: campaign total of one kind: floor(0.90 x lowest) to ceil(1.10 x highest) old total, each scaled to the planned load.
- R4: throughput, per chunk or in all: floor(0.5 x old min) to ceil(2 x old max); totals scaled to the planned load.
- R5: wall seconds of a chunk: its load to its load + 60 s.
- R6: largest node peak RSS of a chunk: 0 to 2 x the old largest.
- R7: sweep counts from the one old record: the simulator's own draws within 5%, what Raft's behaviour decides within 25%.
- R8: failed split or merge turns: 0 to 2% of the turns.
- R9: difference of the two medians of conflicts per committed transaction: at most 0.03.


| Campaign | Scope | Figure | Low | High | Old figure | Rule | Computed from |
|---|---|---|---|---|---|---|---|
| txn | per_chunk | `faults` | 153 | 230 | 180 / 190 / 200 (n 60) | R1 | `sources/old-per-chunk-nemesis.json txn-10h` |
| txn | per_chunk | `committed` | 39,172 | 215,494 | 78,345 / 84,837.5 / 107,747 (n 60) | R4 | `results/evidence/campaigns/txn-10h/txn-stats.json` |
| txn | per_chunk | `wall_s` | 600 | 660 | 603 / 604 / 615 (n 288) | R5 | `results/evidence/campaigns/txn-50h/chunks.jsonl` |
| txn | per_chunk | `node_peak_rss_mb` | 0 | 1,416 | largest 708 | R6 | `results/evidence/campaigns/txn-50h/chunks.jsonl` |
| txn | total | `faults` | 54,715 | 58,427 | 56,408 in 50 h (txn-50h); 11,345 in 10 h (txn-10h) | R2 | `results/evidence/campaigns/txn-50h/nemesis.json, results/evidence/campaigns/txn-10h/nemesis.json` |
| txn | total | `kill` | 12,698 | 15,890 | 14,109 in 50 h (txn-50h); 2,889 in 10 h (txn-10h) | R3 | `results/evidence/campaigns/txn-50h/nemesis.json by_action, results/evidence/campaigns/txn-10h/summary.json` |
| txn | total | `pause` | 12,694 | 15,613 | 14,193 in 50 h (txn-50h); 2,821 in 10 h (txn-10h) | R3 | `results/evidence/campaigns/txn-50h/nemesis.json by_action, results/evidence/campaigns/txn-10h/summary.json` |
| txn | total | `partition` | 12,680 | 15,648 | 14,089 in 50 h (txn-50h); 2,845 in 10 h (txn-10h) | R3 | `results/evidence/campaigns/txn-50h/nemesis.json by_action, results/evidence/campaigns/txn-10h/summary.json` |
| txn | total | `stall` | 12,555 | 15,419 | 14,017 in 50 h (txn-50h); 2,790 in 10 h (txn-10h) | R3 | `results/evidence/campaigns/txn-50h/nemesis.json by_action, results/evidence/campaigns/txn-10h/summary.json` |
| txn | total | `committed` | 13,467,232 | 53,868,930 | 5,386,893 in 10 h (txn-10h) | R4 | `results/evidence/campaigns/txn-10h/txn-stats.json` |
| txn | campaign | `conflicts_per_commit_median` | 0.38 | 0.59 | 0.451 / 0.4855 / 0.506 (n 60) | R1r | `results/evidence/campaigns/txn-10h/txn-stats.json` |


| Campaign | Scope | Figure | Low | High | Old figure | Rule | Computed from |
|---|---|---|---|---|---|---|---|
| linear-split | per_chunk | `faults` | 141 | 206 | 166 / 173 / 179 (n 36) | R1 | `sources/old-per-chunk-nemesis.json split` |
| linear-split | per_chunk | `split` | 11 | 32 | 13 / 22 / 27 (n 72) | R1 | `results/evidence/campaigns/split/run-49190855190/, results/evidence/campaigns/split/run-49233649272/chunk-table.jsonl` |
| linear-split | per_chunk | `merge` | 11 | 32 | 13 / 21.5 / 27 (n 72) | R1 | `results/evidence/campaigns/split/run-49190855190/, results/evidence/campaigns/split/run-49233649272/chunk-table.jsonl` |
| linear-split | per_chunk | `history_events` | 1,355,231 | 14,489,820 | 2,710,463 / 4,044,937 / 7,244,910 (n 72) | R4 | `results/evidence/campaigns/split/run-49190855190/, results/evidence/campaigns/split/run-49233649272/chunk-table.jsonl` |
| linear-split | per_chunk | `wall_s` | 600 | 660 | 605 / 607 / 612 (n 72) | R5 | `results/evidence/campaigns/split/run-49190855190/chunks.jsonl, results/evidence/campaigns/split/chunks.jsonl` |
| linear-split | per_chunk | `node_peak_rss_mb` | 0 | 406 | largest 203 | R6 | `results/evidence/campaigns/split/run-49190855190/chunks.jsonl, results/evidence/campaigns/split/chunks.jsonl` |
| linear-split | total | `faults` | 6,016 | 6,411 | 6,224 in 6 h (run 49190855190); 6,203 in 6 h (run 49233649272) | R2 | `results/evidence/campaigns/split/run-49190855190/nemesis.json, results/evidence/campaigns/split/nemesis.json` |
| linear-split | total | `kill` | 1,373 | 1,710 | 1,526 in 6 h (run 49190855190); 1,554 in 6 h (run 49233649272) | R3 | `results/evidence/campaigns/split/run-49190855190/summary.json, results/evidence/campaigns/split/summary.json` |
| linear-split | total | `pause` | 1,399 | 1,730 | 1,572 in 6 h (run 49190855190); 1,555 in 6 h (run 49233649272) | R3 | `results/evidence/campaigns/split/run-49190855190/summary.json, results/evidence/campaigns/split/summary.json` |
| linear-split | total | `partition` | 1,372 | 1,760 | 1,600 in 6 h (run 49190855190); 1,525 in 6 h (run 49233649272) | R3 | `results/evidence/campaigns/split/run-49190855190/summary.json, results/evidence/campaigns/split/summary.json` |
| linear-split | total | `stall` | 1,373 | 1,726 | 1,526 in 6 h (run 49190855190); 1,569 in 6 h (run 49233649272) | R3 | `results/evidence/campaigns/split/run-49190855190/summary.json, results/evidence/campaigns/split/summary.json` |
| linear-split | total | `split` | 684 | 864 | 760 in 6 h (run 49190855190); 785 in 6 h (run 49233649272) | R3 | `results/evidence/campaigns/split/run-49190855190/summary.json, results/evidence/campaigns/split/summary.json` |
| linear-split | total | `merge` | 667 | 841 | 742 in 6 h (run 49190855190); 764 in 6 h (run 49233649272) | R3 | `results/evidence/campaigns/split/run-49190855190/summary.json, results/evidence/campaigns/split/summary.json` |
| linear-split | total | `history_events` | 76,765,104 | 321,298,150 | 160,649,075 in 6 h (run 49190855190); 153,530,209 in 6 h (run 49233649272) | R4 | `results/evidence/campaigns/split/run-49190855190/, results/evidence/campaigns/split/run-49233649272/totals.json` |
| linear-split | total | `failed_turn_fraction` | 0 | 0.02 | 0 of 3,051 turns | R8 | `results/evidence/campaigns/split/run-49190855190/, results/evidence/campaigns/split/run-49233649272/totals.json` |


| Campaign | Scope | Figure | Low | High | Old figure | Rule | Computed from |
|---|---|---|---|---|---|---|---|
| linear-skew | per_chunk | `faults` | 148 | 222 | 175 / 183 / 193 (n 60) | R1 | `sources/old-per-chunk-nemesis.json linear-skew-10h` |
| linear-skew | per_chunk | `skew` | 22 | 59 | 27 / 36 / 51 (n 60) | R1 | `sources/old-per-chunk-nemesis.json linear-skew-10h` |
| linear-skew | per_chunk | `wall_s` | 600 | 660 | 606 / 607 / 609 (n 6) on the search main uses; 691 / 749 / 829 (n 60) on the old search | R5 | `results/evidence/campaigns/pipelined-1h-linear-skew/chunks.jsonl, results/evidence/campaigns/linear-skew-10h/chunks.jsonl` |
| linear-skew | per_chunk | `node_peak_rss_mb` | 0 | 218 | largest 109 | R6 | `results/evidence/campaigns/linear-skew-10h/chunks.jsonl` |
| linear-skew | total | `faults` | 10,648 | 11,308 | 10,978 in 10 h (linear-skew-10h) | R2 | `results/evidence/campaigns/linear-skew-10h/nemesis.json` |
| linear-skew | total | `kill` | 2,024 | 2,474 | 2,249 in 10 h (linear-skew-10h) | R3 | `results/evidence/campaigns/linear-skew-10h/summary.json` |
| linear-skew | total | `pause` | 1,926 | 2,354 | 2,140 in 10 h (linear-skew-10h) | R3 | `results/evidence/campaigns/linear-skew-10h/summary.json` |
| linear-skew | total | `partition` | 1,976 | 2,416 | 2,196 in 10 h (linear-skew-10h) | R3 | `results/evidence/campaigns/linear-skew-10h/summary.json` |
| linear-skew | total | `stall` | 1,953 | 2,387 | 2,170 in 10 h (linear-skew-10h) | R3 | `results/evidence/campaigns/linear-skew-10h/summary.json` |
| linear-skew | total | `skew` | 2,000 | 2,446 | 2,223 in 10 h (linear-skew-10h) | R3 | `results/evidence/campaigns/linear-skew-10h/summary.json` |


| Campaign | Scope | Figure | Low | High | Old figure | Rule | Computed from |
|---|---|---|---|---|---|---|---|
| txn-skew | per_chunk | `faults` | 144 | 220 | 170 / 182 / 191 (n 60) | R1 | `sources/old-per-chunk-nemesis.json txn-skew-10h` |
| txn-skew | per_chunk | `skew` | 14 | 61 | 17 / 36 / 53 (n 60) | R1 | `sources/old-per-chunk-nemesis.json txn-skew-10h` |
| txn-skew | per_chunk | `committed` | 39,199 | 291,602 | 78,399 / 89,912.5 / 145,801 (n 60) | R4 | `results/evidence/campaigns/txn-skew-10h/txn-stats.json` |
| txn-skew | per_chunk | `wall_s` | 600 | 660 | 605 / 607 / 614 (n 60) | R5 | `results/evidence/campaigns/txn-skew-10h/chunks.jsonl` |
| txn-skew | per_chunk | `node_peak_rss_mb` | 0 | 1,804 | largest 902 | R6 | `results/evidence/campaigns/txn-skew-10h/chunks.jsonl` |
| txn-skew | total | `faults` | 10,621 | 11,279 | 10,950 in 10 h (txn-skew-10h) | R2 | `results/evidence/campaigns/txn-skew-10h/nemesis.json` |
| txn-skew | total | `kill` | 1,972 | 2,412 | 2,192 in 10 h (txn-skew-10h) | R3 | `results/evidence/campaigns/txn-skew-10h/summary.json` |
| txn-skew | total | `pause` | 1,974 | 2,414 | 2,194 in 10 h (txn-skew-10h) | R3 | `results/evidence/campaigns/txn-skew-10h/summary.json` |
| txn-skew | total | `partition` | 1,998 | 2,444 | 2,221 in 10 h (txn-skew-10h) | R3 | `results/evidence/campaigns/txn-skew-10h/summary.json` |
| txn-skew | total | `stall` | 1,962 | 2,398 | 2,180 in 10 h (txn-skew-10h) | R3 | `results/evidence/campaigns/txn-skew-10h/summary.json` |
| txn-skew | total | `skew` | 1,946 | 2,380 | 2,163 in 10 h (txn-skew-10h) | R3 | `results/evidence/campaigns/txn-skew-10h/summary.json` |
| txn-skew | total | `committed` | 3,172,052 | 12,688,208 | 6,344,104 in 10 h (txn-skew-10h) | R4 | `results/evidence/campaigns/txn-skew-10h/txn-stats.json` |
| txn-skew | campaign | `conflicts_per_commit_median` | 0.35 | 0.59 | 0.420 / 0.4814 / 0.506 (n 60) | R1r | `results/evidence/campaigns/txn-skew-10h/txn-stats.json` |
| txn-skew | comparison | `conflicts_per_commit_median_abs_diff` | 0 | 0.03 | 0.481 against 0.485 | R9 | `results/evidence/campaigns/txn-skew-10h/txn-stats.json, results/evidence/campaigns/txn-10h/txn-stats.json` |


| Campaign | Scope | Figure | Low | High | Old figure | Rule | Computed from |
|---|---|---|---|---|---|---|---|
| raft-sweep | record | `partitions` | 10,027 | 11,083 | 10,555 | R7 | `results/evidence/raft-sweep.jsonl` |
| raft-sweep | record | `crashes` | 8,533 | 9,433 | 8,983 | R7 | `results/evidence/raft-sweep.jsonl` |
| raft-sweep | record | `elections` | 7,897 | 13,163 | 10,530 | R7 | `results/evidence/raft-sweep.jsonl` |
| raft-sweep | record | `ops_ok` | 530,205 | 883,675 | 706,940 | R7 | `results/evidence/raft-sweep.jsonl` |
| raft-sweep | record | `ops_timeout` | 59,247 | 98,747 | 78,997 | R7 | `results/evidence/raft-sweep.jsonl` |


Per-chunk bands are read on every counted chunk; one chunk outside misses
the band. Totals, the median and the comparison are scored once the
campaign is complete, over its counted chunks. There is no operations band
for linear-skew: no per-chunk operation count of an old linear-skew
campaign is committed. Faults are counted by the rule of
`scripts/nemesis_counts.py`, kinds by `fault_type` of
`scripts/campaign_summary.py`; `score.py` restates both and the test fails
if the two disagree.

## Void, invalid, and replacement seeds

- **Void**: the job is not a scored chunk. Either the runner gave no
  verdict after the load began (the runner went away; nothing downloaded
  and no verdict in the job log, or a verdict of exit 0 seen only in the
  job log), or the files are not the planned shape: seed, 600 s, nemesis,
  mode, build, commit 306ff0617a03, runner label, or the run id inside the
  files. A void chunk is never rerun on its seed: the next replacement seed
  runs instead. Tolerated per campaign: the `Voids tolerated` column (2% of
  the chunks, at least 2). One more stops the campaign.
- **No verdict before the load began** (the build failed, the runner never
  started the chunk): the same job is dispatched again on the same seed, at
  most 3 attempts, then it is void. Every attempt's run id is kept in the
  job's record. A sweep or the plain txn control is retried the same way
  whenever it gave no verdict, since neither depends on the runner's timing
  for what it must show. A job that returned a verdict is never run again.
- **Invalid** chunks (above) do not count as load and are replaced like a
  void, but each one also fails `invalid_chunks`. The old workflow reran an
  invalid chunk inside its job and stopped the job at the third; here the
  third invalid chunk of a campaign stops the campaign.
- A result shaped like the plumbing run (30 s, seeds from 7000000000) is
  void wherever it is found.

## Stop rule

Applied by the driver after every job, from `score.py`'s own reading. A
campaign stops (nothing more is dispatched for it; jobs already in flight
are collected; everything is kept) at the first of:

- a chunk that is a violation, undecided, or failed;
- a missed control, or every control seed void;
- the third invalid chunk;
- one void more than tolerated, or more replacements needed than seeds set
  aside;
- an evidence error.

A stopped campaign is failed. It is not restarted with other seeds under
this prediction. The other campaigns go on. For the sweep, a failed run or
a difference between the two runs fails it; a band miss does not.

## The plumbing run

Before the scored jobs, one unscored run per mode proves the command, the
log markers, the download and the parser: `python3 -I -B
scripts/campaign_rerun.py run --plumbing --max-in-flight 2`, seven jobs of
30 s (a chunk of each of the four modes and the three chunk controls) on
seeds from 7000000000, written outside the repository. It is read for
plumbing only: that each job built, printed its markers, uploaded its
files, and that the record and the parser agree with the job log. Its
fault counts, throughput, wall times and verdicts are not used for any
band or rule here; every band above was computed from the old campaigns'
committed files before it ran.

## Where the evidence goes

`results/evidence/campaigns/2026-12-30-main/<campaign>/chunks/<job>.json`
is one job's record: the offload run id and URL of each attempt, the
command's own rc (from the `--- rc=` line of `offload.log`; a green run is
not a passed command), the runner's facts, and the sha256 of each raw file.
The raw files are beside it as the runner wrote them (`chunk.json`, the
jepsen report, `resources.log`; the sweep's `raft-sweep.jsonl`; the txn
control's reports). Each is written when its job finishes.
`<campaign>/runs.json` lists every run id. `python3 -I -B
results/evidence/campaigns/2026-12-30-main/score.py` reads only these
files and `bands.json` and writes `scored.json`. Node logs, traces and
jepsen's own log stay in the run's artifact (7 days) and are not committed.
The old campaigns' evidence is not touched, and nothing is appended to
`results/evidence/raft-sweep.jsonl`: the sweep's commit, time and runner
are in its job record, written by the job wrapper, so `tests/raft_sim.rs`
is unchanged.

## What this rerun cannot show

- Each cluster is three processes on one host, talking over loopback. No
  real network, no separate disks, no clock that drifts on its own: the
  partitions, stalls and skew are the nemesis's.
- The hosts are shared 4-vCPU GitHub runners. Throughput and wall time say
  nothing about other hardware, and the bands for them are wide for that
  reason.
- 76 hours of load here is 456 separate 600 s chunks, each a fresh cluster on
  its own runner, most of them at the same time as another. It is not one
  cluster running for hours: nothing that needs long uptime (growth, slow
  leaks, compaction debt over hours) is exercised.
- A seed fixes the order of the nemesis's draws, not their timing. A chunk
  cannot be replayed, and a rerun on the same seed is a different run.
- The toolchain is whatever stable Rust the runner image carries (recorded
  per job), not a pinned one.
- A pass says the checkers found nothing in these histories. It is not a
  proof, and the negative controls show only that four planted bugs are
  caught.

## Where the old campaigns' rules are not reproduced

- Old seeds came from the workflow's run id; these are fixed in advance.
- One offload run per chunk, so a campaign has no single run id; old jobs
  ran several chunks in a row on one runner with one build.
- The old workflow used a toolchain action and a build cache; a job here
  builds from scratch with the image's toolchain.
- The old control ran after the chunks; here it runs first and gates them.
- A job the runner dropped failed an old campaign outright; here it is a
  void with a tolerance and a replacement seed.
- The old 50-hour txn campaign had 288 chunks of 600 s and 16 of 450 s
  (`results/evidence/campaigns/txn-50h/chunks.jsonl`); this one has
  300 of 600 s.
- main's jepsen checks more than the commits the old campaigns ran at (the
  oracle's counts, the zone test, apply errors, exit 4 for a node problem),
  so a chunk can fail here for a reason the old run could not report.

## Freeze

Everything above the `## Outcome` line is the prediction. Once pushed, this
file only grows at its end: a correction is a dated addendum below that
line saying what it changes, and results go below it too. `bands.json`,
`score.py`, the three job scripts and `sources/` are frozen with it.

## Outcome

Not run when this was written.

## Addendum, 2026-12-31 (before any scored run)

From the verifier's scorer read of fb0837a. Nothing above changes; this
says how the frozen rules are applied where the text was silent or the
driver disagreed with it.

1. **No report after the load is a failed chunk, not a void.** A chunk or
   control job whose artifact came back without `chunk.json` after its
   load began (job-chunk.sh exit 97) was recorded as a no-verdict void and
   replaced. The text above calls that a failed chunk ("no report",
   "another non-zero exit"); void is for a runner that went away. The
   driver (`scripts/campaign_rerun.py`, not a frozen file) now records the
   command's rc as the exit code with no verdict, which `score.py`
   already scores failed, so the campaign stops. `score.py`'s reason for
   it reads "exit code N is in the job log and the run left no artifact";
   that is its frozen wording, and the record's own reason says the
   artifact came back. A job with no verdict before its load began is
   still dispatched again, and a command that timed out still fails.
2. **The sweep and the txn script control ran once before the pin.** The
   seven-job plumbing run covered the four chunk modes and three chunk
   controls. `run --plumbing-scripts` runs the other two job scripts once
   at their planned size, unscored, under the driver's plumbing
   directory. Those records are never copied into this directory, and the
   scored run dispatches its own jobs for both.
3. **`nonzero_exits` counts every chunk's exit code**, a void chunk's too:
   a chunk of the wrong shape that exited non-zero fails the campaign
   although it is not a scored chunk. That is stricter than the void rule
   and is kept.
4. **A void among txn jobs 0 to 59** leaves the txn-skew comparison not
   clean (its replacement seed is not one of the first 60 plain chunks),
   so R9 is unscored and txn-skew's `predictions_held` is false. Kept.
5. **A record with both `no_verdict` and files** is scored by
   `no_verdict`. The driver writes one or the other; the outcome lists any
   record that has both.
6. **A band needs every value.** A per-chunk band is missed if any counted
   chunk lacks the value. For R6 that means a counted chunk with no
   resource sample misses the band; the monitor samples every 60 s, so a
   600 s chunk has about ten.
7. **R9 is rounded against us in the outcome.** `score.py` rounds both
   medians to 3 places before taking the difference, so its printed
   difference can be up to 0.001 smaller than the true one. The outcome
   prints both unrounded medians and their difference beside the scorer's
   verdict, and calls R9 missed if the unrounded difference is above 0.03,
   whatever the scorer prints.

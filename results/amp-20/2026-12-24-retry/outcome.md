# Write and space amplification within 20% of RocksDB's: retry outcome (Dec 24)

**The row is not met.** Three verdicts, one per claim of `prediction.md`,
all from `score.py` over the same 12 jobs:

1. **Claim 1, the row: not met.** 3 of the 32 cell verdicts fail, all
   on write at 10,000,000 operations with round-robin; 4 of the 48 write
   ratios at that size are above 1.20x. The other 29 verdicts pass. The
   failing cells:
   - A 10,000,000 lsm-1-rr, largest ratio 1.208;
   - F 10,000,000 lsm-1-rr, largest ratio 1.253;
   - A 10,000,000 lsm-4-rr, largest ratio 1.256.
2. **Claim 2: met for the default configuration.** 1 compaction thread with
   min-overlap (`lsm-1-min`) passes its 4 cells on write and on space:
   write 0.963x to 1.062x, space 0.904x to 1.048x, 24 ratios each.
3. **Claim 3: met for write at 1,000,000 operations.** All 8 cells pass on
   write: 0 of 48 ratios above 1.20x, the largest 1.180x (A 1,000,000 lsm-4-rr).

Space passes in all 16 cells (0.872x to 1.048x over 96 ratios).

A secondary claim that is met does not make the row met; only claim 1
does, and it is not met. These are the three verdicts the prediction
expected.

Against Dec 23 (`../2026-12-23-scored/outcome.md`), which stays as scored:

- **Regressed:** the 3 failing cells all passed on Dec 23, with a
  largest ratio of 1.187x. Write at 10,000,000 had 0 of 48 ratios
  above 1.20x then and has 4 now.
- **Improved:** write at 1,000,000 failed in 5 of 8 cells on Dec 23
  (8 of 48 ratios above 1.20x, up to 1.355x) and fails in 0 of 8
  now.

A cell is one configuration of this engine, one workload and one size: 16
cells, each scored on write and on space.

## Provenance

- **Prediction:** `prediction.md`, `job.sh` and `score.py` were committed
  together in `57f70ed`, and no later commit touches them. GitHub's
  activity log for the branch has that commit pushed at 18:56:41Z on Dec
  24 (read from its API at scoring; the time is not in a committed file).
  The scorer's tests are `scripts/test_amp20_retry_score.py`.
- **Scored commit:** `2b20a574b734bc9bc12f7ae3abb9485b315f6008`,
  the head of PR 193's branch, pushed at 20:51:08Z by the same log. Its
  engine source (`src/`, `Cargo.toml`, `Cargo.lock`) is `1e093d7`'s, and
  every job's `job.sh` checked that before running.
- **Jobs:** dispatched by that SHA from 21:15:40Z, up to 4 in flight, in
  the prediction's order, on offload's `ubuntu-24.04` image, 4 vCPU, with
  offload's timeout at 45 minutes. The last one was collected at 22:32:10Z.
  `scored/dispatch.sh` is the driver and `scored/dispatch.log` its log.
  Each job's folder holds what the runner wrote (rows, `runs.tsv`,
  `machine.txt`, `commit.txt`, `job.txt`, logs), offload's `offload.json`
  and `offload.log`, and two files written at collection: `job_rc.txt`
  (offload's exit code) and `offload_run.txt` (the GitHub job label and
  runner, from the Actions API).
- **12 attempts for 12 jobs,** all on `ubuntu-24.04` at `2b20a57`;
  `score.py --commit` lists no attempt at another commit. Every job
  finished its 10 runs, so there was no second attempt. The harness's own
  tests passed in every job (29 of 29).

| attempt | offload run | runner image   | CPU                             | job exit |
| ------- | ----------- | -------------- | ------------------------------- | -------- |
| a-1     | 51668338144 | `ubuntu-24.04` | Intel(R) Xeon(R) 6975P-C        | 0        |
| a-2     | 51668455775 | `ubuntu-24.04` | AMD EPYC 9V74 80-Core Processor | 0        |
| a-3     | 51671435380 | `ubuntu-24.04` | AMD EPYC 7763 64-Core Processor | 0        |
| a-4     | 51670749632 | `ubuntu-24.04` | INTEL(R) XEON(R) PLATINUM 8573C | 0        |
| a-5     | 51673589258 | `ubuntu-24.04` | AMD EPYC 7763 64-Core Processor | 0        |
| a-6     | 51674220258 | `ubuntu-24.04` | AMD EPYC 9V45 96-Core Processor | 0        |
| f-1     | 51668397660 | `ubuntu-24.04` | AMD EPYC 7763 64-Core Processor | 0        |
| f-2     | 51668514504 | `ubuntu-24.04` | INTEL(R) XEON(R) PLATINUM 8573C | 0        |
| f-3     | 51672269935 | `ubuntu-24.04` | AMD EPYC 7763 64-Core Processor | 0        |
| f-4     | 51672991398 | `ubuntu-24.04` | Intel(R) Xeon(R) 6975P-C        | 0        |
| f-5     | 51674675197 | `ubuntu-24.04` | AMD EPYC 9V45 96-Core Processor | 0        |
| f-6     | 51676709745 | `ubuntu-24.04` | AMD EPYC 7763 64-Core Processor | 0        |

- **Every run counts.** No run and no job was dropped: 120 runs, 96 of
  this engine and 24 of RocksDB, each run of this engine paired with the
  RocksDB run of its own job.
- **Scoring.** `python3 -I score.py scored --commit 2b20a574b734bc9bc12f7ae3abb9485b315f6008 --json summary.json`
  wrote `summary.json`. `python3 -I analyse.py --json analysis.json` runs
  the same scorer, calls the Dec 23 analysis for the figures both outcomes
  report, and adds the ones below; every table here is rendered by its
  `tables()`.

## Cells

A cell passes on a figure when it has a ratio from each of the 6 job
indexes, and every ratio is at most 1.20. Every cell here has all 6 (n is
the number of ratios). The median is reported and does not decide.

| workload | operations | configuration | write: verdict, median (min to max), n    | space: verdict, median (min to max), n |
| -------- | ---------- | ------------- | ----------------------------------------- | -------------------------------------- |
| A        | 10,000,000 | lsm-1-rr      | fail (1 above), 1.016 (0.937 to 1.208), 6 | pass, 0.937 (0.910 to 0.984), 6        |
| A        | 10,000,000 | lsm-1-min     | pass, 1.007 (0.963 to 1.062), 6           | pass, 0.962 (0.907 to 1.011), 6        |
| A        | 10,000,000 | lsm-4-rr      | fail (1 above), 1.047 (0.989 to 1.256), 6 | pass, 0.915 (0.872 to 0.996), 6        |
| A        | 10,000,000 | lsm-4-min     | pass, 1.024 (0.951 to 1.100), 6           | pass, 0.954 (0.910 to 0.966), 6        |
| A        | 1,000,000  | lsm-1-rr      | pass, 1.039 (0.991 to 1.066), 6           | pass, 1.005 (0.979 to 1.010), 6        |
| A        | 1,000,000  | lsm-1-min     | pass, 1.026 (1.023 to 1.031), 6           | pass, 1.024 (0.964 to 1.027), 6        |
| A        | 1,000,000  | lsm-4-rr      | pass, 1.085 (1.004 to 1.180), 6           | pass, 0.988 (0.957 to 1.023), 6        |
| A        | 1,000,000  | lsm-4-min     | pass, 1.032 (1.003 to 1.089), 6           | pass, 1.018 (0.944 to 1.039), 6        |
| F        | 10,000,000 | lsm-1-rr      | fail (2 above), 1.113 (0.960 to 1.253), 6 | pass, 0.941 (0.880 to 1.029), 6        |
| F        | 10,000,000 | lsm-1-min     | pass, 1.042 (0.996 to 1.062), 6           | pass, 0.956 (0.904 to 1.011), 6        |
| F        | 10,000,000 | lsm-4-rr      | pass, 1.116 (0.981 to 1.196), 6           | pass, 0.963 (0.876 to 1.005), 6        |
| F        | 10,000,000 | lsm-4-min     | pass, 1.057 (0.976 to 1.100), 6           | pass, 0.945 (0.891 to 0.982), 6        |
| F        | 1,000,000  | lsm-1-rr      | pass, 1.052 (1.016 to 1.066), 6           | pass, 1.012 (1.008 to 1.018), 6        |
| F        | 1,000,000  | lsm-1-min     | pass, 1.025 (0.995 to 1.031), 6           | pass, 1.027 (1.024 to 1.048), 6        |
| F        | 1,000,000  | lsm-4-rr      | pass, 1.093 (1.013 to 1.138), 6           | pass, 1.011 (0.992 to 1.024), 6        |
| F        | 1,000,000  | lsm-4-min     | pass, 1.072 (1.058 to 1.097), 6           | pass, 1.015 (0.993 to 1.022), 6        |

By figure and size (`passes_by_figure_and_size`): write at 10,000,000
fails; write at 1,000,000 passes; space passes at both sizes.

## Against the expected figures

| figure and cells                | expected cell medians | measured cell medians                      | expected single ratios | measured single ratios                     | medians, single ratios |
| ------------------------------- | --------------------- | ------------------------------------------ | ---------------------- | ------------------------------------------ | ---------------------- |
| write at 1M, all 8 cells        | 1.01x to 1.15x        | 1.025x to 1.093x (0 below, 0 above, of 8)  | 0.90x to 1.20x         | 0.991x to 1.180x (0 below, 0 above, of 48) | held, held             |
| write at 10M, min-overlap cells | 0.98x to 1.10x        | 1.007x to 1.057x (0 below, 0 above, of 4)  | 0.94x to 1.15x         | 0.951x to 1.100x (0 below, 0 above, of 24) | held, held             |
| write at 10M, round-robin cells | 1.00x to 1.22x        | 1.016x to 1.116x (0 below, 0 above, of 4)  | 0.93x to 1.36x         | 0.937x to 1.256x (0 below, 0 above, of 24) | held, held             |
| space, all 16 cells             | 0.86x to 1.06x        | 0.915x to 1.027x (0 below, 0 above, of 16) | 0.80x to 1.10x         | 0.872x to 1.048x (0 below, 0 above, of 96) | held, held             |

All four expected ranges of cell medians held, and all four expected
ranges of single ratios held: no median and no single ratio is outside its
range.

The expected verdicts:

- **Claim 1, expected not met, "on write at 10M with round-robin": held.**
  The prediction expected at least one 1-thread round-robin ratio above
  1.20 at 10M, "most likely several", and said a 4-thread one "may
  follow". There are 3 with 1 thread and 1 with 4 (a-5 lsm-1-rr 1.208, f-1 lsm-1-rr 1.253, f-3 lsm-1-rr 1.207, a-5 lsm-4-rr 1.256).
- **Claim 2, expected met: held.**
- **Claim 3, expected met: held.** The prediction named 4 threads with
  round-robin as the cell most likely to fail it. The largest 1M ratio is
  in such a cell: 1.180x, A 1,000,000 lsm-4-rr.
- **Space, expected to pass in every cell: held.**

## Runner, stalls and round-robin at 10,000,000

The prediction's reason for expecting claim 1 to miss: in the unscored
runs, round-robin's 10M ratio was within 1.07x where this engine stalled
writers 400 times or more in the run, and where it stalled under 100 times
it was above 1.20x with 1 thread (4 of 4 runs) and 1.177x to 1.195x with 4.
Each job's CPU and each 10M run's stall count beside its write ratio:

| job | CPU                             | lsm-1-rr: stalls, write ratio | lsm-1-min: stalls, write ratio | lsm-4-rr: stalls, write ratio | lsm-4-min: stalls, write ratio |
| --- | ------------------------------- | ----------------------------- | ------------------------------ | ----------------------------- | ------------------------------ |
| a-1 | Intel(R) Xeon(R) 6975P-C        | 499, 1.021                    | 480, 1.009                     | 499, 1.063                    | 471, 1.038                     |
| a-2 | AMD EPYC 9V74 80-Core Processor | 1,012, 0.937                  | 1,120, 0.963                   | 1,283, 0.989                  | 1,269, 0.951                   |
| a-3 | AMD EPYC 7763 64-Core Processor | 20, 1.188                     | 9, 1.062                       | 0, 1.185                      | 22, 1.100                      |
| a-4 | INTEL(R) XEON(R) PLATINUM 8573C | 659, 1.012                    | 762, 0.995                     | 785, 0.995                    | 641, 1.010                     |
| a-5 | AMD EPYC 7763 64-Core Processor | 0, 1.208 **above**            | 19, 1.062                      | 26, 1.256 **above**           | 11, 1.097                      |
| a-6 | AMD EPYC 9V45 96-Core Processor | 1,320, 0.982                  | 1,483, 1.006                   | 1,761, 1.030                  | 1,570, 0.989                   |
| f-1 | AMD EPYC 7763 64-Core Processor | 0, 1.253 **above**            | 36, 1.062                      | 10, 1.184                     | 13, 1.100                      |
| f-2 | INTEL(R) XEON(R) PLATINUM 8573C | 739, 1.057                    | 909, 1.037                     | 1,184, 1.049                  | 864, 1.038                     |
| f-3 | AMD EPYC 7763 64-Core Processor | 0, 1.207 **above**            | 22, 1.062                      | 0, 1.196                      | 25, 1.077                      |
| f-4 | Intel(R) Xeon(R) 6975P-C        | 447, 0.960                    | 433, 0.996                     | 507, 0.981                    | 513, 0.976                     |
| f-5 | AMD EPYC 9V45 96-Core Processor | 1,176, 1.004                  | 1,192, 1.000                   | 1,706, 1.033                  | 1,454, 1.034                   |
| f-6 | AMD EPYC 7763 64-Core Processor | 0, 1.169                      | 23, 1.048                      | 17, 1.189                     | 18, 1.090                      |

| configuration at 10,000,000 | under 100 stalls: runs, write ratios, above 1.20 | 100 to 399 stalls: runs | 400 or more stalls: runs, write ratios, above 1.20 |
| --------------------------- | ------------------------------------------------ | ----------------------- | -------------------------------------------------- |
| lsm-1-rr                    | 0                                                | 5, 1.169 to 1.253, 3    | 7, 0.937 to 1.057, 0                               |
| lsm-1-min                   | 0                                                | 5, 1.048 to 1.062, 0    | 7, 0.963 to 1.037, 0                               |
| lsm-4-rr                    | 0                                                | 5, 1.184 to 1.256, 1    | 7, 0.981 to 1.063, 0                               |
| lsm-4-min                   | 0                                                | 5, 1.077 to 1.100, 0    | 7, 0.951 to 1.038, 0                               |

The stall count is this engine's own, read after the settle
(`run.after_settle.engine_stats.stalls`, the field the unscored runs'
table read). It counts from the start of the process, so it includes the
load phase.

In these 12 jobs the mechanism held in one direction and only partly in
the other: every run with 400 or more stalls is inside the bar, and every
ratio above the bar is in a run with under 100 stalls, but a run with
under 100 stalls is not always above the bar.

- **Two kinds of job, nothing between.** In 5 jobs (a-3, a-5, f-1, f-3, f-6)
  every 10M run stalled 0 to 36 times; in the other 7 every 10M run
  stalled 433 to 1,761 times. No run is between 100 and 399.
- **400 or more stalls, within 1.07x: held.** All 14 round-robin runs in
  those 7 jobs are at 0.937x to 1.063x, and all 28 runs of the four
  configurations are at most 1.063x.
- **Under 100 stalls, above 1.20x with 1 thread: held in 3 of 5 runs, not
  in all.** 1 thread with round-robin is at 1.169 to 1.253 (median 1.207)
  there; f-6 at 1.169x and a-3 at 1.188x are inside the bar. With 4
  threads it is at 1.184 to 1.256 (median 1.189), 1 of 5
  above; the unscored runs had none above.
- **Every ratio above 1.20x is in a low-stall run.** The 4 ratios above
  the bar are all in runs that stalled 0 to 26 times, in 3 of the 5
  low-stall jobs.
- **Min-overlap on the same 5 jobs** is at 1.048x to 1.062x with 1 thread
  and 1.077x to 1.100x with 4.
- **CPU model.** The 5 low-stall jobs are the 5 that drew an AMD EPYC
  7763, and no other job drew one. The model alone is not the kind: on
  Dec 23, 5 jobs were low-stall too, 3 on an EPYC 7763 and 2 on an EPYC
  9V74 (f-1, f-6), while the other 3 EPYC 9V74 jobs' 10M runs stalled 771 to
  2,782 times.
- **The count marks the runner; it is not shown to be the cause.** In the
  low-stall runs every stall came during the load. In the other 7 jobs
  the load alone stalled 404 to 609 times and the run phase and settle
  added 3 to 1,198. f-4's 1-thread round-robin run added 3 after a
  load with 444, and its ratio is 0.960x. **Not determined:** what
  about these runners both stalls the load and keeps round-robin's 10M
  ratio low.

## What would count against the engine change

The prediction named three things:

- **A 1M write ratio above 1.20 in any configuration:** none. The largest
  is 1.180x.
- **Any `lsm-1-min` ratio above 1.20:** none. Its largest write ratio is
  1.062x and its largest space ratio 1.048x.
- **A cell that passed on Dec 23 and fails now:** 3 cells, each a
  regression in that cell, reported below beside what improved.

Each cell's verdict and largest ratio on Dec 23 (13 attempts at
`df1259a`, scored by the same rules) and now:

| workload | operations | configuration | write, Dec 23: verdict, largest | write, retry: verdict, largest | write        | space, Dec 23: verdict, largest | space, retry: verdict, largest | space        |
| -------- | ---------- | ------------- | ------------------------------- | ------------------------------ | ------------ | ------------------------------- | ------------------------------ | ------------ |
| A        | 10,000,000 | lsm-1-rr      | pass, 1.172                     | fail, 1.208                    | regressed    | pass, 1.011                     | pass, 0.984                    | same verdict |
| A        | 10,000,000 | lsm-1-min     | pass, 1.063                     | pass, 1.062                    | same verdict | pass, 1.035                     | pass, 1.011                    | same verdict |
| A        | 10,000,000 | lsm-4-rr      | pass, 1.151                     | fail, 1.256                    | regressed    | pass, 0.969                     | pass, 0.996                    | same verdict |
| A        | 10,000,000 | lsm-4-min     | pass, 1.100                     | pass, 1.100                    | same verdict | pass, 0.980                     | pass, 0.966                    | same verdict |
| A        | 1,000,000  | lsm-1-rr      | fail, 1.355                     | pass, 1.066                    | improved     | pass, 0.995                     | pass, 1.010                    | same verdict |
| A        | 1,000,000  | lsm-1-min     | pass, 1.055                     | pass, 1.031                    | same verdict | pass, 1.039                     | pass, 1.027                    | same verdict |
| A        | 1,000,000  | lsm-4-rr      | fail, 1.256                     | pass, 1.180                    | improved     | pass, 1.057                     | pass, 1.023                    | same verdict |
| A        | 1,000,000  | lsm-4-min     | pass, 1.093                     | pass, 1.089                    | same verdict | pass, 1.061                     | pass, 1.039                    | same verdict |
| F        | 10,000,000 | lsm-1-rr      | pass, 1.187                     | fail, 1.253                    | regressed    | pass, 0.979                     | pass, 1.029                    | same verdict |
| F        | 10,000,000 | lsm-1-min     | pass, 1.079                     | pass, 1.062                    | same verdict | pass, 1.016                     | pass, 1.011                    | same verdict |
| F        | 10,000,000 | lsm-4-rr      | pass, 1.157                     | pass, 1.196                    | same verdict | pass, 0.964                     | pass, 1.005                    | same verdict |
| F        | 10,000,000 | lsm-4-min     | pass, 1.096                     | pass, 1.100                    | same verdict | pass, 1.004                     | pass, 0.982                    | same verdict |
| F        | 1,000,000  | lsm-1-rr      | fail, 1.232                     | pass, 1.066                    | improved     | pass, 0.995                     | pass, 1.018                    | same verdict |
| F        | 1,000,000  | lsm-1-min     | pass, 1.058                     | pass, 1.031                    | same verdict | pass, 1.044                     | pass, 1.048                    | same verdict |
| F        | 1,000,000  | lsm-4-rr      | fail, 1.283                     | pass, 1.138                    | improved     | pass, 1.046                     | pass, 1.024                    | same verdict |
| F        | 1,000,000  | lsm-4-min     | fail, 1.244                     | pass, 1.097                    | improved     | pass, 1.019                     | pass, 1.022                    | same verdict |

- **Regressed, write at 10,000,000 with round-robin:** A 10,000,000 lsm-1-rr 1.172 to 1.208; F 10,000,000 lsm-1-rr 1.187 to 1.253; A 10,000,000 lsm-4-rr 1.151 to 1.256.
  Each of these 3 cells passed on Dec 23 and fails now. The fourth
  round-robin cell at that size, F 10,000,000 lsm-4-rr, still passes, at
  1.196x against 1.157x.
- **Improved, write at 1,000,000:** the 5 cells that failed on Dec 23 pass
  now (A 1,000,000 lsm-1-rr 1.355 to 1.066; F 1,000,000 lsm-1-rr 1.232 to 1.066; A 1,000,000 lsm-4-rr 1.256 to 1.180; F 1,000,000 lsm-4-rr 1.283 to 1.138; F 1,000,000 lsm-4-min 1.244 to 1.097).
- **The default configuration** passed its 4 cells on both figures both
  times; its largest write ratio was 1.079x then and is 1.062x now.
- **Space** has the same verdict in every cell; its largest ratio was
  1.061x then and is 1.048x now.

Is the regression the runners the jobs drew? The Dec 23 jobs' 10M runs,
read the same way:

| job   | CPU                             | lsm-1-rr: stalls, write ratio | lsm-1-min: stalls, write ratio | lsm-4-rr: stalls, write ratio | lsm-4-min: stalls, write ratio |
| ----- | ------------------------------- | ----------------------------- | ------------------------------ | ----------------------------- | ------------------------------ |
| a-1   | Intel(R) Xeon(R) 6975P-C        | 535, 1.059                    | 513, 1.032                     | 507, 1.071                    | 455, 1.001                     |
| a-2   | Intel(R) Xeon(R) 6975P-C        | 525, 1.059                    | 517, 1.049                     | 518, 0.979                    | 481, 0.981                     |
| a-3   | AMD EPYC 9V74 80-Core Processor | 2,150, 1.005                  | 1,178, 1.005                   | 2,782, 1.037                  | 2,404, 1.026                   |
| a-4-2 | AMD EPYC 9V74 80-Core Processor | 1,088, 0.946                  | 1,075, 0.951                   | 1,011, 1.013                  | 1,211, 1.032                   |
| a-5   | AMD EPYC 7763 64-Core Processor | 0, 1.132                      | 15, 1.063                      | 47, 1.142                     | 43, 1.100                      |
| a-6   | AMD EPYC 7763 64-Core Processor | 6, 1.172                      | 8, 1.053                       | 73, 1.151                     | 18, 1.093                      |
| f-1   | AMD EPYC 9V74 80-Core Processor | 4, 1.187                      | 21, 1.062                      | 34, 1.156                     | 25, 1.071                      |
| f-2   | AMD EPYC 9V74 80-Core Processor | 776, 0.980                    | 893, 0.976                     | 771, 0.989                    | 855, 1.001                     |
| f-3   | Intel(R) Xeon(R) 6975P-C        | 442, 1.028                    | 433, 0.998                     | 519, 1.059                    | 512, 1.046                     |
| f-4   | AMD EPYC 7763 64-Core Processor | 25, 1.182                     | 23, 1.079                      | 27, 1.157                     | 9, 1.096                       |
| f-5   | Intel(R) Xeon(R) 6975P-C        | 447, 1.002                    | 413, 0.995                     | 509, 1.047                    | 440, 1.018                     |
| f-6   | AMD EPYC 9V74 80-Core Processor | 0, 1.182                      | 14, 1.059                      | 3, 1.081                      | 0, 1.093                       |

| configuration at 10,000,000 | under 100 stalls: runs, write ratios, above 1.20 | 100 to 399 stalls: runs | 400 or more stalls: runs, write ratios, above 1.20 |
| --------------------------- | ------------------------------------------------ | ----------------------- | -------------------------------------------------- |
| lsm-1-rr                    | 0                                                | 5, 1.132 to 1.187, 0    | 7, 0.946 to 1.059, 0                               |
| lsm-1-min                   | 0                                                | 5, 1.053 to 1.079, 0    | 7, 0.951 to 1.049, 0                               |
| lsm-4-rr                    | 0                                                | 5, 1.081 to 1.157, 0    | 7, 0.979 to 1.071, 0                               |
| lsm-4-min                   | 0                                                | 5, 1.071 to 1.100, 0    | 7, 0.981 to 1.046, 0                               |

- Dec 23 also had 5 low-stall jobs of 12, so the count of such jobs
  does not explain the difference.
- In the low-stall runs, 1 thread with round-robin was at
  1.132 to 1.187 (median 1.182) on Dec 23 and is at
  1.169 to 1.253 (median 1.207) now: the two ranges overlap.
- With 4 threads it was at 1.081 to 1.157 (median 1.151) and is at
  1.184 to 1.256 (median 1.189): every ratio now is above every
  Dec 23 one.
- In the runs with 400 or more stalls, round-robin was at 0.946x to
  1.071x and is at 0.937x to 1.063x.
- Min-overlap in the low-stall runs was at 1.053x to 1.079x (1 thread) and
  1.071x to 1.100x (4 threads), and is at 1.048x to 1.062x and 1.077x to
  1.100x.

So in the low-stall jobs round-robin's 10M write ratio is higher on the
changed engine than it was on Dec 23's: with 4 threads the two sets of 5
ratios do not overlap, and with 1 thread they overlap with a median of
1.207 against 1.182. This compares two days' jobs: the two engines never
ran on the same runner, each ratio is one run pair, and the unscored runs
had one run of main at 1.205x on such a runner
(`../2026-12-24-explore/README.md`, item 3). **Not determined:** which of
the changes (free moves first, the cursor left in place by a free move,
levels scored less their in-flight input) raised it. A paired run of the
two engines on one low-stall runner would say; none was run.

## The 4 ratios above 1.20: bytes by output level (reported, not scored)

Both engines' compactions and bytes by output level after the settle, load
and run together, in decimal GB. This engine's are from
`engine_stats.compaction_by_level`; RocksDB's are from its own compaction
table, which prints binary GiB to 0.1, converted as in the Dec 23 outcome
and resolved to about 0.11 GB.

| attempt      | ratio | RocksDB position | extra bytes vs RocksDB, GB | into L1: compactions, GB written (this engine / RocksDB) | into L2, this engine: compactions, trivial moves, GB written, moved, read from L1, read from L2 | into L2, RocksDB: compactions, GB written, moved, read from L1, read from L2 |
| ------------ | ----- | ---------------- | -------------------------- | -------------------------------------------------------- | ----------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------- |
| a-5 lsm-1-rr | 1.208 | 0                | 3.69                       | 23, 6.99 / 23, 6.55                                      | 13, 10, 4.91, 0.64, 0.88, 4.50                                                                  | 9, 1.83, 0.64, 0.64, 1.40                                                    |
| f-1 lsm-1-rr | 1.253 | 4                | 4.48                       | 24, 7.17 / 23, 6.55                                      | 12, 11, 5.52, 0.71, 0.81, 5.24                                                                  | 9, 1.83, 0.64, 0.64, 1.40                                                    |
| f-3 lsm-1-rr | 1.207 | 2                | 3.67                       | 24, 7.33 / 23, 6.55                                      | 10, 13, 4.54, 0.84, 0.68, 4.40                                                                  | 9, 1.83, 0.64, 0.64, 1.40                                                    |
| a-5 lsm-4-rr | 1.256 | 0                | 4.53                       | 24, 7.18 / 23, 6.55                                      | 14, 9, 5.56, 0.58, 0.95, 5.13                                                                   | 9, 1.83, 0.64, 0.64, 1.40                                                    |

- **Into L2** this engine wrote 4.54 to 5.56 GB and RocksDB 1.83 GB.
  Its compactions into L2 read 4.40 to 5.24 GB of data already in L2 for
  0.68 to 0.95 GB of input from L1, 5.1 to 6.5 times their input;
  RocksDB's read 1.40 GB for 0.64 GB, 2.2 times.
- **Into L1** this engine wrote 6.99 to 7.33 GB against RocksDB's
  6.55 GB.
- **Of each run's extra bytes** (3.67 to 4.53 GB), 2.72 to 3.74 GB are
  into L2 and below and 0.44 to 0.78 GB into L1. The remaining 0.16 to 0.17 GB
  is in neither difference and is not broken down here.
- As on Dec 23 at 1,000,000 operations, the extra bytes are mostly
  rewrites of data already in L2. The scored rows hold no per-pick trace,
  so which L1 files round-robin took is not shown by these jobs.

## By RocksDB's position in the job

Medians of the ratios, with counts; indexes 1 and 6 both put RocksDB at
position 4, so that column has 16 ratios.

| operations | figure | RocksDB position 0 | 1                  | 2                  | 3                  | 4                   |
| ---------- | ------ | ------------------ | ------------------ | ------------------ | ------------------ | ------------------- |
| 10,000,000 | write  | 1.048 (8, 2 above) | 0.995 (8, 0 above) | 1.142 (8, 1 above) | 1.013 (8, 0 above) | 1.055 (16, 1 above) |
| 10,000,000 | space  | 0.931 (8, 0 above) | 0.955 (8, 0 above) | 0.964 (8, 0 above) | 0.947 (8, 0 above) | 0.945 (16, 0 above) |
| 1,000,000  | write  | 1.062 (8, 0 above) | 1.026 (8, 0 above) | 1.053 (8, 0 above) | 1.054 (8, 0 above) | 1.051 (16, 0 above) |
| 1,000,000  | space  | 1.016 (8, 0 above) | 1.023 (8, 0 above) | 1.017 (8, 0 above) | 0.994 (8, 0 above) | 1.012 (16, 0 above) |

The 4 write ratios above the bar at 10,000,000 fall in 3 of the 5
positions (0, 2, 4). A job has one position, so these jobs do not
separate the position from the runner.

## Checks (reported, not scored)

Over all 96 runs of this engine after the settle:

- the operating system's count over the engine's own was 1.000090 to
  1.000126, inside [0.995, 1.005];
- the bytes outside the tree's levels were 5,004 to 6,954 B, under 60 MB.

No run was flagged.

## End of the run phase, before the settle (reported, not scored)

| operations | figure | median | min to max     | above 1.20 |
| ---------- | ------ | ------ | -------------- | ---------- |
| 10,000,000 | write  | 0.979  | 0.882 to 1.254 | 2 of 48    |
| 10,000,000 | space  | 1.048  | 0.844 to 1.491 | 10 of 48   |
| 1,000,000  | write  | 1.041  | 0.923 to 1.144 | 0 of 48    |
| 1,000,000  | space  | 1.088  | 0.864 to 1.372 | 5 of 48    |

Before the settle, space is above 1.20 in 15 of 96 runs; after it the
largest space ratio is 1.048x (F 1,000,000 lsm-1-min). Write at the end
of the run is above 1.20 in 2 runs, both at 10,000,000.

## Compactions, trivial moves and stalls (reported, not scored)

Per configuration and size, median (min to max) over the 12 jobs, after
the settle and counted from the start of the process:

| configuration, operations | compactions     | trivial moves | write stalls       | stall time, s     | stalls by the end of the load |
| ------------------------- | --------------- | ------------- | ------------------ | ----------------- | ----------------------------- |
| lsm-1-rr, 10,000,000      | 18.5 (17 to 36) | 12 (10 to 15) | 473 (0 to 1,320)   | 4.7 (0.0 to 13.3) | 443 (0 to 550)                |
| lsm-1-min, 10,000,000     | 19.5 (17 to 35) | 12 (11 to 13) | 456.5 (9 to 1,483) | 4.6 (0.1 to 14.9) | 427.5 (9 to 590)              |
| lsm-4-rr, 10,000,000      | 25.5 (16 to 39) | 10 (9 to 15)  | 503 (0 to 1,761)   | 5.0 (0.0 to 17.7) | 435.5 (0 to 609)              |
| lsm-4-min, 10,000,000     | 23 (20 to 38)   | 10 (9 to 15)  | 492 (11 to 1,570)  | 4.9 (0.1 to 15.8) | 434 (11 to 576)               |
| lsm-1-rr, 1,000,000       | 6 (5 to 9)      | 13 (11 to 13) | 458.5 (0 to 631)   | 4.6 (0.0 to 6.3)  | 456.5 (0 to 531)              |
| lsm-1-min, 1,000,000      | 6 (5 to 9)      | 13 (11 to 13) | 453.5 (3 to 593)   | 4.6 (0.0 to 6.0)  | 448 (3 to 550)                |
| lsm-4-rr, 1,000,000       | 9 (5 to 11)     | 10 (9 to 13)  | 394 (0 to 653)     | 4.0 (0.0 to 6.6)  | 391 (0 to 568)                |
| lsm-4-min, 1,000,000      | 9 (5 to 11)     | 10 (9 to 13)  | 392 (0 to 615)     | 3.9 (0.0 to 6.2)  | 385 (0 to 601)                |

- Each run's own figures, with this engine's bytes by output level and
  RocksDB's own tables, are in `summary.json` under `score.reported`.
- **Load-phase write amplification** (this engine's own count) was 2.69 in
  89 of 96 runs and 2.22 in 7, the two values Dec 23 saw; the cause is
  still not determined.
- **Write stalls** are counted differently by each engine and not
  compared: this engine's count was 0 to 1,761 per run; RocksDB's delays
  plus stops (its `cfstats`) were 0 to 6 per run.

## Limits

- **One round per job.** Each ratio is one run pair; within-runner repeats
  were not measured.
- **The runner is not controlled, and the miss depends on it.** The 4
  ratios above 1.20x are in 3 of the 5 low-stall jobs. In the other 7 jobs
  the largest write ratio of any configuration at either size is 1.180x.
- **The stall count includes the load phase,** and "under 100" and "400 or
  more" are the prediction's own cut points; these jobs had no run
  between them.
- **The Dec 23 comparison is across days and runners,** not a paired A/B.
- **Claim 2's scope is one configuration,** the default at the scored
  commit. It passed its 4 cells on Dec 23 too; the retry adds a second set
  of 12 jobs for it.
- **One runner image and one harness:** GitHub's `ubuntu-24.04` runners
  with 4 vCPU, 64 MiB memtables, no compression, RocksDB 8.10 with
  statistics off; 1,000,000 records of 1,000 B; YCSB A and F only.
- **RocksDB's per-level bytes** are printed to 0.1 GiB, so a per-level
  difference smaller than about 0.11 GB is not resolved.
- **One scoring path.** These figures come from `score.py` and
  `analyse.py`; an independent rescoring of the raw rows is the
  verifier's and is not recorded in this file.

# Dispatching the larger-than-memory, fsync-on jobs (14 jobs and a dry run)

`prediction.md` is the frozen text; this file is the procedure. Every command
is run from the repository root. `dispatch.sh` prints the exact offload
command and does nothing else unless `--go` is given. Its constants are held
to `prediction.md` and `protocol.json` by
`scripts/test_ltm_fsync_h2h_1536m_scorer.py`.

## Before the first job

1. This directory is pushed. The jobs run at the pinned main commit, which
   does not have it: `job.sh` and `dry.sh` travel in the offload command,
   gzipped and base64-encoded, and print the frozen text's sha256.
2. `python3 -I -B -m unittest discover -s scripts -p 'test_ltm_fsync_h2h_1536m_scorer.py'`
   passes. After any edit to `prediction.md` above its `## Outcome` line, both
   scripts must carry its new hash.

## The dry run (unscored, `-t 200`)

```bash
D=results/2027-01-01-ltm-fsync-h2h-1536m
bash $D/dispatch.sh dry --go
bash $D/dispatch.sh collect <run id> --go
python3 -I -B $D/score.py --dry $D/dry-run/<run id>
```

It passes when `score.py --dry` prints no `FAIL`. An `own_memory` FAIL is the
memory stop: the comparison is closed and there is no third version. Its rates are not read.
`prediction.md`, "The dry run", says what it may change, and how. The pin tag
is set after it.

## The 14 scored jobs (one at a time)

Job 1 of each type in the order W, L100, L1000, YR100, YR1000, YW100, YW1000,
then job 2 of each:

```bash
bash $D/dispatch.sh job W 1 --go     # appends "W 1 <run id>" to dispatched.txt
bash $D/dispatch.sh job L100 1 --go
bash $D/dispatch.sh collect <run id> --go   # when one finishes; then the next
```

`job --go` refuses a job out of turn and a second job in flight.
`dispatch.sh plan` prints all 14 commands. Poll a run no more often than every
5 minutes.

A failed job is replaced once, after all 14 are collected, 4 in all:
`bash $D/dispatch.sh job <type> <index> --replace --go`. It asks
`score.py --replace` and is refused unless the stop rule calls for it. No job
is rerun for its CPU model or its figures.

## A run with no artifact, and the stop bound

`collect` on a run that ended with no download writes `no-artifact.json`, and
the job is void. A scored run still queued or running 300 minutes after
GitHub created it (a dry run: 270) is cancelled, then collected:

```bash
bash $D/dispatch.sh cancel <run id> --go   # refused before the bound
bash $D/dispatch.sh collect <run id> --go
```

A run cancelled before its bound is void and is not replaced.

## Where the files land

| what | where |
|---|---|
| a scored job | `runner/<run id>/`, the download copied whole |
| the dry run | `dry-run/<run id>/`, one folder per part |
| the list of jobs | `dispatched.txt`, `<type> <index> <run id>` in dispatch order |
| the score | `scored.json` and `scored.md`, written by `score.py` |

An offload run is green whatever its command returned. The result is the
`--- rc=` line of `offload.log` and the `rc` in `offload.json`; `collect`
prints both. No such line means the command did not finish.

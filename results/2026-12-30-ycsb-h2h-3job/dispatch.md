# Dispatching YCSB A to F, three jobs per workload (18 jobs and a dry run)

Nothing here has been run. `prediction.md` is the frozen text; this file is
the procedure. Every command below is run from the repository root.

`dispatch.sh` prints the exact offload command and does nothing else unless
`--go` is given. The pinned commit, the timeouts and the limits are the
constants at the top of `dispatch.sh`, pinned to `prediction.md` by
`scripts/test_ycsb_h2h_3job_scorer.py`.

## Before the first job

1. This directory, with `prediction.md`, is pushed. The jobs do not run at
   that push: they run at main `306ff0617a03b187de0c60291451f6931022d04a`.
   `job.sh` and `dry.sh` are not at that commit, so each travels in the
   offload command, gzipped and base64-encoded, and prints the frozen
   text's sha256 into the log.
2. `python3 -I -B -m unittest discover -s scripts -p 'test_ycsb_h2h_3job_scorer.py'`
   passes. It checks that the hash in `job.sh` and `dry.sh` is
   `prediction.md`'s. After any edit to `prediction.md` above its last
   `## Outcome` line the hash changes and both scripts must carry the new one before a job.

## The dry run (unscored, `-t 40`)

```bash
D=results/2026-12-30-ycsb-h2h-3job
bash $D/dispatch.sh dry            # prints the command below
bash $D/dispatch.sh dry --go       # dispatches it and prints the run id
bash $D/dispatch.sh collect <run id> --go
python3 -I -B $D/score.py --dry $D/dry-run/<run id>
```

The command, as printed today (the payload is
`gzip -9 -n -c dry.sh | base64`; another gzip may print other characters
for the same script, and the scorer compares the decoded bytes):

```bash
~/Projects/bin/offload -n -t 40 Savi-Swar/storage-engine 306ff0617a03b187de0c60291451f6931022d04a 'echo H4sIAAAAAAACA42UwW7bOBCG73qKWcfYTQDLJqVYtttVitQJ0ABFE6QOcmgXBSWOKtYyqZJSUqPtu++QERwU28MebIjU8Jt/Zn7q6I9ZofSsEK6OjmBTI/TalcaiBGn3YHsNBVa0ho7e8SUML7+YwsFxS4+q7JTR050EpSlIOeJIZbHsjN1PYOSZA2p0MoW1sFbhEIxgqqoxQkJpdjuhJTRqix4+dfWEQH7LaxBdiG6V1vgUrDpSKtGGfSd2CBar3onGhUPPu73ryml0RLCrzrMcXGAJKfvLBVmutKrtQLiB2hH/ORudOrbo+qZzs4QlWcyTOGXxvnRFXCd1vBPUPMKQ3JMJCSproT+jfAEoypqKC5yutohE8nk5IRa+wCGxA6NLhOP7/HwC9/nrIH5NrMqaHQgS1e4JQIqkqiq0DoKo7tFQqzTSDBKwhjrhJuEonzDG/A9Mi1b40Tig+cF5eJ0cXvu910OHfT6lOwPj67uNLycmMYfnJ02H5XrqG9kK5yj7Y400nKbxknyVgyiLQtIWwO3l+7u3Gyrs7/szsGXOSOyjy5dhEJ8qoRqUtOl6mr7d52YbxuRA97vCFyssBhgUe9CmMHI/jRx2EPfRzdW7PGVZVbGMLwRLC75cSGRlxpIVP53zKlulnCWJZKciurm9vLhab66u3+WFEKeLeSKL5ZL+hChWKyZWRbqUabJgnJ9WnIs0XSWFzJaLBc+4ZPN5kS3nWZpVqyKiRuTj7/T/4pWfbmWaYEMDW8QWBrdQP39GWNYGRt4nwTCpH7v3HBkLxqQfnu8PrQ8SR1FNJefj489kcosPcSusQ3hzeX5xAj9+wHd4AgfDe7NpQwYGH13WWG5N341eAn6j9WrxEn5GH2A09sgR5PREiUfwz29BPgUoByF6Ergh/Beaz+PNCHH8tVc0jHAqjn9L7Kwot3SlKpq0Gzz85O3/gv1V7VvqpGnoHlGPlHYdmQv4lDM25ZSjtcaTYKe02okGzmAm8WGme4pKzv7k8DGCX3T42384L5UMNQ3cQ/alz47fWmM7uL17v7m7+bS5vn67fnNOHhsOR6gfyHZwD/5bCf/zoxD9CzyvBuRgBQAA | base64 -d | gunzip > /tmp/h2h-ext.sh && bash /tmp/h2h-ext.sh'
```

It passes when `offload.log` has the three lines
`RESULT W=<A|B|C> rc=0 rows=8 runs_failed=0 summary=ok` and `--- rc=0`, and
`score.py --dry` prints no `FAIL`. Nobody reads the dry run's numbers.

## The eighteen scored jobs (`-t 90`, at most 2 in flight)

Three rounds of A to F, so a workload's three jobs are spread over the run:

```bash
bash $D/dispatch.sh job A --go     # appends "A <run id>" to dispatched.txt
bash $D/dispatch.sh job B --go
bash $D/dispatch.sh collect <run id> --go   # when one finishes; then the next workload
...                                # C D E F, then A to F twice more
```

`dispatch.sh plan` prints all eighteen commands in order. The six
workloads' commands differ only in the letter after `W=`; this is A's:

```bash
~/Projects/bin/offload -n -t 90 Savi-Swar/storage-engine 306ff0617a03b187de0c60291451f6931022d04a 'echo H4sIAAAAAAACA41VbW/iRhD+zq+YcqiFFoNtwEAQV/GS00WqLlEuEaraKlrba7wFvL7dNSR33H/vzGJIcsmd+oXXeZ6ZeWae8Zuf2qHI2iHTaeUNXGYcdCQVj+FfGYJM4M/ZxylMwEh4B2zJRKYNXMtopedTYAZMqjiLNYxhO7u61U37A0cmhGvIuYKdVKu1ZHETZAYbJICOGySJG0A9xzwiMkJmrU0M+I9JhYZYKB4ZqR4aLeRZjCdNmDZh1oR5E85BKiwkF1gARvMTO4Zi8A3hE7HmgO+ZNIcKOcZnGbYUyc1GmCZoiUl0zkyUtnQKEVNKcA3CHGqg8mWSEK2FsCyG+vKzyOE3QJ140G0A/UbMqkBmRW8Wnyi5gbbZ5JSZIU+U8mglC0NSvqikBRcYFce21lRkS5KZojac6ULxDc/MGZIAOESueFJorBODMJ/NkD0AIrGAY2soD8ocpSxbYhqjWLTCd5JEjx6ZaIpsvdbIo00EXstz3ZbXtLmRKcdwRRXPOf4ZNMHr24Y77hMO2zIBDkEOxtDK6EiJ3LYrjD6NB5guSzRYzmEqlgpIkSbshEktUcf9RR9FPzsMv5w5hZQQxXWxNrrtuz7m9TG1w3jiMONso7zQbawD59pE+JSw8x9iAyeMX0Ix/fcB0bfxUN+lIkrBsBWnYcKiAQlmntEGn9+jWpGMuT6DYb+cItphOKBII+Uax0UieK4PRbbK5C576hqa705o0ovkfhQZlaLQOv2aFZvwMLOE4fRiO54RUroQFmIdE7tXqh7yLEoRbLg2mv7oQq5kyOlj72Ru0owWN2Uq3jHFYXY96/gzCgqst7pIVZrec/vkqBU6VnMDTlG5uvgwLn3u9ZnbCb1BP+ZuFLj+0Ov2vCQYdrBfP3a7ZBOdMr8XUPnPbwIL5ZbbTVozPDzVN3iiCoP7wauwFhmWnCuR0U7hq/zGu2u5JKuTPPZjKne4kXZQ6NPPHL3O781JVMUylD/mCinqB4V1mzS6e4h0eJf66V0H4+7sfVSt/IFW17q+dC25DBW4uj6fX8xuLi4/jEPGuv2eH4eDAb4wFg6HLhuGnUHc8fuu53UTz2OdztAP42DQ73uBF7u9XhgMekEnSIZhZTGufVmc/f7yBH6t8CiVUMWqHCrPodKoIKih9E9UxO+netAQtUW1kuLFHtfqS3tStk7OlObw/nwyb8B+D1/gwFzu6dnhjgJFH49ZdQSclnrYH8HXyl9QrRFlFR8CVcpehX9eJaIUdJhtdNPy2vBnbJQnFkkCjvOpELhMFuU4rzI+u28Whh6wN/glcYSXG2oLOvGT/XQ/28/35/t3DRiN4NdGSbyADR5ENAi8VPzIRi5FDNcsqtD5LPJHDx8P6/GiYt3oLPtA2ohMbNga3kI75tt2VmCU//ZnD/6uwLPenl5kbCm2OpW8p44G1BG/z6XCp/Htx5vbq7uby8s/Zu8n6LsS/KRjTDE5dEsbQA+x9H8eUWwVwdP9/IfQ127oATlDabMtXgT4PjZ6DWr1/Q+HQsi7nQgAAA== | base64 -d | gunzip > /tmp/h2h-ext.sh && W=A bash /tmp/h2h-ext.sh'
```

`job` refuses with `--go` while 2 dispatched jobs are not collected,
when the workload already has its 3 first jobs, and when a first job is
out of turn: the eighteen go out as three rounds of A to F, in that order
(addendum A5). Poll a run no more often
than every 5 minutes; `collect` waits for the run itself.

A void job is replaced once: `bash $D/dispatch.sh job <workload> --replace --go`,
only after all eighteen first jobs are collected, 4 replacements in all, to
the first void jobs in dispatch order. Which jobs are void is what
`python3 -I -B $D/score.py` reports (`void_jobs`), not a reading of the
numbers. No job is rerun for its CPU model or its figures. `--replace`
also asks `score.py --replace <workload>` and is refused unless the
stopping rule calls for a replacement of that workload (addendum A4).

## A run that leaves no artifact, and the stop bound (addendum A1)

`collect` on a run that ended with no download writes `no-artifact.json`
in the job's folder (GitHub's status, conclusion, creation and end times,
and the exit code of `offload wait`), and the job is void. `collect`
refuses a run that has not ended. A scored run still queued or running
180 minutes after GitHub created it (a dry run: 80 minutes) is cancelled,
then collected:

```bash
bash $D/dispatch.sh cancel <run id>        # prints the gh command
bash $D/dispatch.sh cancel <run id> --go   # refused before the stop bound
bash $D/dispatch.sh collect <run id> --go
```

A run cancelled before its bound is void and is not replaced, so nothing
is cancelled early.

## Where the files land

| what | where |
|---|---|
| offload's download | `~/Projects/.offload/<run id>/offload-<run id>-<tag>/` |
| a scored job (its id is in `dispatched.txt`) | `runner/<run id>/`, the download copied whole: `offload.json`, `offload.log`, `build.txt`, `cells.txt`, `ops.txt`, `machine.txt`, `runs.tsv`, `summary.json`, `rows/`, `rocksdb/`, `logs/` |
| the dry run | `dry-run/<run id>/` with `offload.json`, `offload.log` and `dry-A/`, `dry-B/`, `dry-C/` |
| the list of jobs | `dispatched.txt`, one `<workload> <run id>` line per job, in dispatch order |
| the score | `scored.json`, written by `python3 -I -B $D/score.py` |

Commit `runner/`, `dry-run/`, `dispatched.txt` and `scored.json` as they
are. The outcome goes below the last `## Outcome` line in `prediction.md`;
nothing above that line changes.

## A green offload run is not a passed command

offload's run is green whatever the command returned. The command's result
is the line `--- rc=<n> seconds=<s>` at the end of `offload.log` and the
`rc` in `offload.json`. `dispatch.sh collect` prints both. Read them for
every job, the dry run included, before saying anything passed. No
`--- rc=` line means the command did not finish (offload's timeout or a
lost runner): that job is void.

## Cost

Eighteen jobs of about 23 to 37 minutes (Dec 30's six took 1,398 to 2,209 s):
about 9 runner-hours, 11 with all four replacements. The dry run builds
once and runs three short jobs; expect about 15 minutes.

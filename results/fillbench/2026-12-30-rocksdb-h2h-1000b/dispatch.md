# Dispatching the 1000 B fills (6 jobs and a dry run)

Nothing here has been run. `prediction.md` is the frozen text; this file is
the procedure. Every command below is run from the repository root.

`dispatch.sh` prints the exact offload command and does nothing else unless
`--go` is given. The pinned commit, the timeouts and the limits are the
constants at the top of `dispatch.sh`, pinned to `prediction.md` by
`scripts/test_rocksdb_h2h_1000b_scorer.py`.

## Before the first job

1. This directory, with `prediction.md`, is pushed. The jobs do not run at
   that push: they run at main `306ff0617a03b187de0c60291451f6931022d04a`.
   `job.sh` and `dry.sh` are not at that commit, so each travels in the
   offload command, gzipped and base64-encoded, and prints the frozen
   text's sha256 into the log.
2. `python3 -I -B -m unittest discover -s scripts -p 'test_rocksdb_h2h_1000b_scorer.py'`
   passes. It checks that the hash in `job.sh` and `dry.sh` is
   `prediction.md`'s. After any edit to `prediction.md` above `## Outcome`
   the hash changes and both scripts must carry the new one before a job.

## The dry run (unscored, `-t 25`)

```bash
D=results/fillbench/2026-12-30-rocksdb-h2h-1000b
bash $D/dispatch.sh dry            # prints the command below
bash $D/dispatch.sh dry --go       # dispatches it and prints the run id
bash $D/dispatch.sh collect <run id> --go
python3 -I -B $D/score.py --dry $D/dry-run/<run id>/dry
```

The command, as printed today (the payload is
`gzip -9 -n -c dry.sh | base64`; another gzip may print other characters
for the same script, and the scorer compares the decoded bytes):

```bash
~/Projects/bin/offload -n -t 25 Savi-Swar/storage-engine 306ff0617a03b187de0c60291451f6931022d04a 'echo H4sIAAAAAAACA4VWbVPbOBD+7l+xdTMN3MSO7aQpgUk7V+CmzDDQCXBfWq4j2zJW40iuJJPmSv/77coOaVo6x4cQrVbP7j77lufPhqmQw5SZ0nsO1yWHRppMaZ5DrtegGwkpL/AMFu+6m88qNaAKJ4qjKIK3UIiqMoiwV6OCyKxQMlzmICQqCQO50DyzSq8H4JORDtvfD+GYaS14p8oRtqgUyxEqU8slkzlUYsHJZGjKAZCAnGLWaddCSnxLqsKi6znXraNsyUHzojHMuUXPtvLG2Cz0nqP8zBKagROeQTzpGyiZltwYKLRaAkPgeo0P0VouioJrQ24WqtHoFeqBkhWGhMiIhREqTb400j7S43QzjuQgwr3I0dl0TaTB3kE0IO7aZ+4Bid8OECpur1oRyvYHsBK2hPnlzcXJ1SwZoBtWQe/y5nqIVIaYOHSx1uoefSKzaSOqnJDcgcusxNgsN9Y4bynMfMUwq8fz41FyDFnJs0V7pdWKssmdR6lCq8gQIqGTFP+GSaatKFhmoWJr1VjihUHBV2AwHtnGgw+lkHch0mxANssUASgZmnLDHBNSpSpft8m4bh1z/HOCwHvTYBFoYRAGBKKgd6blwmRa1NYMy6T8ZFla8bDGVKxKkZUuGZh7Tu6uXURdDnM0aGGlhd0p6J3UhXCl3CUlH6GwfPnXGssXFZF0/hUrLW598Fv31lAwZCz3HTtSdUeK/xBZwQw5j0xTWciYJBdS/hgaKjJ0dOOLkjyEH3oEamYoklXJJVFAqZDc1Z9jkQQA89Orm/Nr0NksdhzN4omr7E+tK7OoM7eetczk26aQLiQDUegZbiFovPdnF7NRNCmKaBK/YtEojQ9e5TzKJlEyjccv42IyHcVRkuTRmHnv56cnZ8fXZ5cXszFPxsnLNB+nacGzOE0YG8U5y6N4yiOWRaNJXEwPpjHPkhQlL8dFfjDl8UGRTqLp+NXYw3qe9b7h5+Gbtnkq19AKFpzXHYPUgt89npUKfMx9QB2SOrJwGEAPfYftDMLzo3u+VyJds97eHSZQ8/ugZtpweHf658k+PDzAN2hBO4IOXakwIG3XHljl/lGb/umrI/jufQC/R5A+zPAbGvbh9kkgMkFl5LQHDtep76CRHRoyEARfGoGJcK+C4ElEq1m2wGJpG7WdTe3M+hWYxl1TI4uqykqGHAlpLKsqiEPkLozRBk4OQoKlkGLJKngNw5zfD2WDWsnrFzF89GDHD5qgj+83bdXhPlo/IOvYOkpbmN9cXd+8/3R9eXl+/O5PrK/usWewZLvEDmmJuGE1TKJkEsRJEE8CrbKFydOAcl2uMp0N213g2WWNyVwuLF/WEOT7HnVSwKFvhkGwmaoHkfvDGO9Z1fDAiH/dzvJ/1nlCo+/Chl8w499g7oDGv1PZoPo9DN1Hqv0eRtIF5WNbnn7FsVqtt+sDi9maw23X17xdKZudFHoSiXC104HuQMID3GlsnyCD/j+v+/uubiUV7Xi3XqmH3MLD0U04OIyxZiVWP5N3PG9XXlu+402S42hEWc5n/mYZ+a6L/R62xWZdwfHp+fnVrH+VwDyBqxjmcR/oJ8dPsWMp9N54egmBLtorlNEw6+0VAocVgg7p7EMgaZH3/wg/GyX7WKPben2AVQYB/bcaywL6gCGnrvHZagHBX/2PFmUXc6Q+hhcvoDeBZzOI+i08zszQmnv//zFF0fH6Bfp/U5ZPtVaaBn4Yup2jmXS/i1rkSt2ZYTeEQzzsWDhqB7F5nM68Qvh6bUslRxCcueSJpWslCnlg1ubIfQvp19KeqrncQ1nI9N39h/h2f781urFHmk8bVAu0hWPQzJbC0Jo9Qp+78bpdKj2shjYTbgH/uFl6yO3jcukZ35UXFeEM6b0lgp3ApQ1Fk60sbUdntJU4lY4CuPX+A+tzW/2dCgAA | base64 -d | gunzip > /tmp/h2h-ext.sh && bash /tmp/h2h-ext.sh'
```

It passes when `offload.log` has `RESULT rc=1 rows=16 runs_failed=0
summary=refused` and `--- rc=0`, and `score.py --dry` prints no `FAIL`. The
harness's own exit code is 1 in a dry run on purpose: its summary step
refuses the dry record counts. Nobody reads the dry run's numbers.

## The six scored jobs (`-t 60`, at most 2 in flight)

```bash
bash $D/dispatch.sh job 1 --go     # slot 1; appends "1 <run id>" to dispatched.txt
bash $D/dispatch.sh job 2 --go
bash $D/dispatch.sh collect <run id> --go   # when one finishes; then the next slot
...
bash $D/dispatch.sh job 6 --go
```

`dispatch.sh plan` prints all six commands. They are the same command; a
slot is only the job's line in `dispatched.txt`:

```bash
~/Projects/bin/offload -n -t 60 Savi-Swar/storage-engine 306ff0617a03b187de0c60291451f6931022d04a 'echo H4sIAAAAAAACA51V31PjNhB+z1+xDUwJU5xYTjAJDDdzF5g5ZpiDCdxT22FkSY5VYsmVZALX6//eXTk5SMtTX2JH2v2+/fHteu+nUaHNqOC+6u3BjVHghXVKwh+2AFtCqBSwNE3hE5R6tfLAl1wbH2BhxaO/+ATWQI0nME7zskxzBBk06K9F0NYMawl4FyrtQWqnRLDu5XDY20OzezpETAX4NDYAD5Gt0cYgv7B1rcMReIuevuFBVENfgeDOaeVBhw5YIZIty5XlnQs3EgbLb7qBXwCTUvnkEOiMkF2LyI4e0b90toZRqBti5ogjKiUebRu2ee9EMoQrtJIyxlpps4Rgo1WtuG+dqpUJpwgCkBC4U2XrMU40Qr7IYF4APTGAbWrWUfVExc0SaYLj4hGfVBJ/9opE1eZUedf6IIANsR1DdhS5EalBc0cRXyi8zGOy9DpO32DElDuDAw8Vd0Z5bKXfhBKQ9rX60Q1g4JRvV8GPqO+FMqIaZWmWJyxLWJ44ar8skiqrkmotnBihYLBBh11gXQQbpG1f1jpUML+8vr47P7jLYJHBHYMFO6BONisuFKWxvY83qBS4fMYEhJXKn8LsZFNYeQSzKXYC62tXWEFtjrrirrVXMYJNkpiuXRsYdEoxbV101So51k3GwpyRwKFo9QpRWcqie0wYnYPywdPxBBpnC0Wvx4i0lT/lRJJBOrnmTsF8MR9nc9S4VwGStnd79eV8MxvshKfjgk1PpEpFnmYzNjlmZT4bszTLZDohDfqKZ8c5Rbg7RbywTzgpwUN/D+e0DVhU1YeVNhhS47ShHuKv/ddMrOySRohSiq+VXXtYV1pUpP9vCmdIPXetp4l33EBrpHI0x1443aAAqAYPm4Y/YMMfaCEUD3FRuGHzQqKJE7WZCFIwFuB2cXlxNb+/uvlyPlHZJDsu5KQoSiVYkXE+ZpLLlM1UykU6zlk5m86YElmBJ8eTUk5nik3LIk9nk5NJT4nKQp/EFrmJEfaxtG+qhP9/EPZ7leLyfH+wjKP4lDTcoS4+X368OITv3+Ev6AA3Yjrt9g+Q9XYJ9M9AkfJmJ2fwd+9X6O8TZB/O8Q2J+/D7u0BEQQstWh9F3Gi+g0Y8UpclJMmfrUadRK8keRdxZy9EN1Rw3F3/BaYV0TavQ7FdHtutgRyo4rh0a210zVfwAUZSPY1Mi1bZh58Z/NaDnTjebh2klzGnDe4P9imxq+fGOvwyfL27/3r7cH9zcz3//BHlv3HuvTf69OGB/7Vpev8AKNR6AbsGAAA= | base64 -d | gunzip > /tmp/h2h-ext.sh && bash /tmp/h2h-ext.sh'
```

`job` refuses with `--go` while 2 dispatched jobs are not collected, and
when the slot already has its job. Poll a run no more often than every 5
minutes; `collect` waits for the run itself.

A void job is replaced once: `bash $D/dispatch.sh job <slot> --replace --go`,
only after all six first jobs are collected, 2 replacements in all, to the
first void jobs in dispatch order. Which jobs are void is what
`python3 -I -B $D/score.py` reports (`void_jobs`), not a reading of the
numbers. No job is rerun for its CPU model or its figures.

## Where the files land

| what | where |
|---|---|
| offload's download | `~/Projects/.offload/<run id>/offload-<run id>-<tag>/` |
| a scored job (its id is in `dispatched.txt`) | `runner/<run id>/`, the download copied whole: `offload.json`, `offload.log`, `build.txt`, `cells.txt`, `machine.txt`, `runs.tsv`, `summary.json`, `rows/`, `rocksdb/`, `logs/` |
| the dry run | `dry-run/<run id>/` with `offload.json`, `offload.log` and `dry/` (the harness's files) |
| the list of jobs | `dispatched.txt`, one `<slot> <run id>` line per job, in dispatch order |
| the score | `scored.json`, written by `python3 -I -B $D/score.py` |

Commit `runner/`, `dry-run/`, `dispatched.txt` and `scored.json` as they
are. The outcome goes below `## Outcome` in `prediction.md`; nothing above
that line changes.

## A green offload run is not a passed command

offload's run is green whatever the command returned. The command's result
is the line `--- rc=<n> seconds=<s>` at the end of `offload.log` and the
`rc` in `offload.json`. `dispatch.sh collect` prints both. Read them for
every job, the dry run included, before saying anything passed. No
`--- rc=` line means the command did not finish (offload's timeout or a
lost runner): that job is void.

## Cost

Six jobs of about 14 to 25 minutes (Dec 30's fill jobs plus the 1000 B
cells' run time on Dec 16): about 2 runner-hours, 3 with both replacements.
The dry run took 514 s on Dec 30 with two cells; expect about 10 minutes.

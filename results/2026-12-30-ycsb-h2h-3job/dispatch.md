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
   `prediction.md`'s. After any edit to `prediction.md` above `## Outcome`
   the hash changes and both scripts must carry the new one before a job.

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
~/Projects/bin/offload -n -t 40 Savi-Swar/storage-engine 306ff0617a03b187de0c60291451f6931022d04a 'echo H4sIAAAAAAACA41UbW/bNhD+rl9xc4wtASxbL35tpwypE6ABiiZIHeTDNhQUeao4S6RKUkmNtv99R0ZwUKwf9sEGebx77rm753Tyy6yUalYyW0cnsKsRemW5NihAmAOYXkGJFd3B0Vu6huHxH11aOO3oKLmTWk1bAVKRk7SEI6RB7rQ5TGDkMQeo0dkUtswYiYMzgq6qRjMBXLctUwIauUcPPrX1hIC8yXNgLnh3Uil8dpaOmAo0wW5Zi2Cw6i1rbAh6sfbW8Wl0QmDXzmNZuEQOefKbDbQsN7JzwOyA6gj/JRtFnRq0fePsLEuyZZxmcZ7EB27LuM7quGXUPIIhumcTIsRrpj6heAXIeE3FBRxXG0RC8nlTglj5AofEFrTiCKcPxcUEHoo3gfyWsCqjW2BEqjsQADESsqrQWAik3JOmVimkGWRgNHXCTkJoOkmSxP9Ad2iYH40Fmh9chOfs+Oxtb4YO+3xSOQ3jm/udLycmMsfzM6fjdTv1jeyYtZT9qUYaTtN4Sr7KgZRBJsgEcHf14f7djgr7/eEcDC8SIvtki3UYxMeKyQYFGW1P0zeHQu/DmCyovi19scxgAIPyAEqXWhymkUUHcR/dXr8v8mRZVckyXbEkL9P1SmDCl0m2SeeLtFpu8jTJMpHMWXR7d3V5vd1d37wvNlguyjIrOcsXWb6ab5Kcz9myTNJyjWK9yBZlznDOBYWu2Brz+QYzxthqhSlWDCNqRDH+Sv+v/vDTrXQTZKhhj9jBoBbq5/cIea1h5HUSBJP7sXvNkbBgTPzhZX/ofqQ4imoquRiffiKRG3yMO2Yswturi8sz+PYNvsIzcBC8F5vSJGDw3rxGvte9G70G/EL3zeo1fI/+hNHYQ46goBMlHsHfPwXyKUBaCN6TgBvcf0DzebwYIY4/95KGEaLi+KeIzjC+p5WqaNJ20PCztv8L7Fe176iTuqE9oh5JZR2JC9JpmiTTlHJ0RnskaKWSLWvgHGYCH2eqJ6/s/NcU/orgBx5++4/xQopQ04B7zL722fFLp42Du/sPu/vbj7ubm3fbtxeksSE4QvVIsoMH8N9K+J8fhehfw8z6a2AFAAA= | base64 -d | gunzip > /tmp/h2h-ext.sh && bash /tmp/h2h-ext.sh'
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
~/Projects/bin/offload -n -t 90 Savi-Swar/storage-engine 306ff0617a03b187de0c60291451f6931022d04a 'echo H4sIAAAAAAACA41V227bRhB911dMFaGVWlEiqbsFpdDFQQwUseHYEIq2MJbLpbiVxGV2l5KdKP/emdXFduwEfbFkcs6ZmTNzRm9+akYya0bMpKU3cJkJMFxpEcO/KgKVwJ/TjxMYg1XwDtiCycxYuFZ8aWYTYBZsqgWLDYxgM726NXX3QCATwg3kQsNW6eVKsbgOKoM1EkDL7yaJ34Vqjnkkt1JljXUM+Mam0kAsteBW6YdaA3nmo3EdJnWY1mFWh3NQGgvJJRaA0eLEjqEYfEP4RK4E4Gem7L5CgfFZhi1xtV5LWwejMInJmeVpw6TAmdZSGJB2XwOVr5KEaB2EZTFUF59lDr8B6iS67RrQM2LWBTJr+nD4RKs1NO06p8wMeXgq+FIVlqR8UUkDLjAqjl2tqcwWJDNFrQUzhRZrkdkzJAHwiFyLpDBYJwZhPpchewBEYgHH1lAelJmnLFtgGqsZX+InSWKGj0w0RbZaGeQxlkPQCHy/EdRdbmTKMVxTxTOBL7t1CHqu4Zb/hMO1TIB9kIcxtDKGa5m7dqU1p/EAM4cSLZazn4qjAlKkDltpU0fU8n8xR9HP9sM/zJxCDhAtTLGyphn6IeYNMbXHROIx6214Xpgm1oFzrSN8QtjZD7FdL4pfQjH99wH823ioblPJU7BsKWiYMK9BgpmntMHn96gWV7EwZzDoHaaIdhj0KdIqtcJxkQiBH0KRLTO1zZ66hua7lYb0IrkfRUalKLRKT7NiHe1nljCcXuzGM0RKH6JCrmJiDw6qRyLjKYKtMNbQizbkWkWCvnZO5ibNaHFTpuMt0wKm19NWOKWgrvNWG6kOpg/8HjlqiY41woJXlK4uPowOPg96zG9FQb8XC593/XAQtDtB0h20sN8w9ttkE5OysNOl8p/fBBapjXCbVH6D16mwuBqiDCuZYbW5lhmtE/5V39h2pRbkclLGfU3VFpfRzQgt+lmgzcW9PempWYbKx0IjRXUvrmmSPHcP3ER3aZjetTDuzp1G3cgfaGud4Q+GJYNh81fX57OL6c3F5YfRQESdKAojzlqdsNVrD/wWb7Nu5AdRX8T9TtiJWky0eYwa9FhftNoDETLGej0RiISJ0nxU+TI/+/3l9ftaEjxVUMaqPCrPo9KoIKig6k8ExP9P9aAXKvNyKcVjPapUF+6abLycaSPg/fl4VoPdDr7Anvmwomf7EwoUfbxj5SEI2udBbwhfS39BuUKUZbz/Zcpehn9eJaIUdJNddN3xuvBnbJQnlkkCnvepkLhHDuV5rzI+O20Ohuvvzu9LYo5HGypzuu7j3WQ33c1257t3NRgO4dfagXgOa7yF6A14qfiRjQyKGGEYL9HlLPJH+x5v6vGYYt1oKvdbtJaZXLMVvIVmLDbNrMCo8O3PAfxdgme9PT3G2FLsdDrwnjrqU0fiPlcaf4hvP97cXt3dXF7+MX0/RssdwE86xhTjfbe0AfT7lf7P+4mtIniym/0Q+tr53COnKG22wWMA38fy16BO3/8AY3j0S5gIAAA= | base64 -d | gunzip > /tmp/h2h-ext.sh && W=A bash /tmp/h2h-ext.sh'
```

`job` refuses with `--go` while 2 dispatched jobs are not collected, and
when the workload already has its 3 first jobs. Poll a run no more often
than every 5 minutes; `collect` waits for the run itself.

A void job is replaced once: `bash $D/dispatch.sh job <workload> --replace --go`,
only after all eighteen first jobs are collected, 4 replacements in all, to
the first void jobs in dispatch order. Which jobs are void is what
`python3 -I -B $D/score.py` reports (`void_jobs`), not a reading of the
numbers. No job is rerun for its CPU model or its figures.

## Where the files land

| what | where |
|---|---|
| offload's download | `~/Projects/.offload/<run id>/offload-<run id>-<tag>/` |
| a scored job (its id is in `dispatched.txt`) | `runner/<run id>/`, the download copied whole: `offload.json`, `offload.log`, `build.txt`, `cells.txt`, `ops.txt`, `machine.txt`, `runs.tsv`, `summary.json`, `rows/`, `rocksdb/`, `logs/` |
| the dry run | `dry-run/<run id>/` with `offload.json`, `offload.log` and `dry-A/`, `dry-B/`, `dry-C/` |
| the list of jobs | `dispatched.txt`, one `<workload> <run id>` line per job, in dispatch order |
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

Eighteen jobs of about 23 to 37 minutes (Dec 30's six took 1,398 to 2,209 s):
about 9 runner-hours, 11 with all four replacements. The dry run builds
once and runs three short jobs; expect about 15 minutes.

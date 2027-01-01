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
   `prediction.md`'s. After any edit to `prediction.md` above its last
   `## Outcome` line the hash changes and both scripts must carry the new one before a job.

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
~/Projects/bin/offload -n -t 25 Savi-Swar/storage-engine 306ff0617a03b187de0c60291451f6931022d04a 'echo H4sIAAAAAAACA4VWbVPbOBD+7l+xdTMN3MSOnYS8wKSdK3BTZhjoBLgvLdeRbRmrOJIryaS50v9+u7JDmpbO8SHE8urZ3Wef3c3LF/1EyH7CTOG9hOuCQy1NqjTPINNr0LWEhOf4DBbftW8+q8SAyt1RHEURvIVclKVBhL0KDURqhZLhMgMh0UgYyITmqVV63QOfnLTY/n4Ix0xrwVtTjrB5qViGUKlaLpnMoBT3nFyGpugBHVBQzDrrSkiJd8lUWAw947oJlC05aJ7Xhrmw6Nr2vDY2Db2XeH5mCc3ACU8hHncNFExLbgzkWi2BIXC1xovoLRN5zrWhMHNVa4wK7UDJElNCZMTCDJWmWGppn+hxtilHchDhQWQYbLIm0mBvGvWIu+aau0DHb3sIFTevmiM82+/BStgCFpc3FydX80EPw7AKOpc3132kMsTCYYiVVg8YE7lNalFmhOQeuEwLzM1yY42LltLMVgyrerw4Hg6OIS14et+80mpF1eQuokShV2QIkTBIyn/DJNNW5Cy1ULK1qi3xwiDnKzCYj2zywYtSyLsQaTYg62WCAFQMTbVhjgmpEpWtm2JcN4E5/jlB4HtTowi0MAgDAlEwOtNwYVItKmv6xaD4ZFlS8rDCUqwKkRauGFh7TuGuXUZtDTN0aGGlhd0R9E7pQrhS7iUVH6FQvvxrhfJFQySdf0WlxU0MfhPeGnKGjGW+Y0eq9pHyP0RWsEIuIlOXFlImKYSEP6WGhgwD3cSiJA/hhx6BihnKZFVwSRRQKSR3+nMs0gHA4vTq5vwadDqPHUfzeOyU/akJZR617tbzhpls2xTSpWQgCj3DLQS19/7sYj6MxnkejeMJi4ZJPJ1kPErH0WAWjw7ifDwbxtFgkEUj5r1fnJ6cHV+fXV7M83EySiaDcT6bjJJkNon4NMrHUTwYTWdpynmeDZPJwXA4m44mB5P8YDYdD+N0kqUHwzieZdxDPc873/Dz8E3TPKVraAX3nFctg9SC3z2eFgp8rH1AHZI4snAYQAdjh+0Mwuen8HyvQLrmnb07LKDmD0HFtOHw7vTPk314fIRv0IC2BB06qTAga9ceqHL/qCn/bHIE370P4HcI0oc5fkPHPtw+C0QuSEbOuudwnfkOGvmhIQNB8KUWWAh3KwieRbSapfcolqZRm9nUzKxfgWnc1RWyqMq0YMiRkMaysoQ4RO7CGH3g5CAkWAoplqyE19DP+ENf1mg1eP0qho8e7MRBE/Tp/qatWtwn71Pyjq2jtIXFzdX1zftP15eX58fv/kR9tZc9g5JtC9unJeKGVX8QDcZBPAjicaBVem+yJKBaF6tUp/1mF3h2WWExl/eWLysIsn2POing0DX9INhM1Wnk/jDHB1bWPDDiX7ez/J9tnrHourThF8z4N5g7oPHvTDaofgdT95Fqv4OZtEn52JanX3Gsluvt+kAxW3O47fqKNytls5NCTyIRTjst6A4kPMKdxvYJUuj+87q773QrSbSjXb1SD7mFh6ObcHAYo2Ylqp/JO541K6+R72hT5DgaUpWzub9ZRr7rYr+DbbFZV3B8en5+Ne9eDWAxgKsYFnEX6CfHT7mjFDpvPL2EQOfNKzyjYdbZywUOKwTt07MPgaRF3v0j/GyU7KJGt3p9hFUKAf23GmUBXcCUE9f4bHUPwV/djxbPLhZIfQyvXkFnDC/mEHUbeJyZoTUP/v9jirzl9Qt0/6Yqn2qtNA38MHQ7RzPpfhc1yKW6M/12CIf4sOPhqBnE5mk68xLhq7UtlBxCcOaKJ5aulSjlnlmbI/ctpF9Le6ricg/PQqbvHj7Et/v7jdONP7J83qG6R184Bs18KQyt2SOMuR2v26XSQTU0lXAL+MfN0kFun5ZLx/hOXiTCOdJ7SwS7A1c2PBpvz5JmdEbbE2fSUgC33n9/zETynQoAAA== | base64 -d | gunzip > /tmp/h2h-ext.sh && bash /tmp/h2h-ext.sh'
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
~/Projects/bin/offload -n -t 60 Savi-Swar/storage-engine 306ff0617a03b187de0c60291451f6931022d04a 'echo H4sIAAAAAAACA51V30/jRhB+z18xDagEFSe2k9gxiJPuAtIhoQMF7qmt0Hq9jrfYu+7umsD1+r93Zp0cpOWpL7GzO/N98+Ob8cFPk1yqSc5sNTiAGyXAcm1EAX/oHHQJrhIQhWEIn6CUdW2BrZlU1sFK80d78Qm0ggZPYBomZRkmCDJq0V9yJ7UaNwXgnaukhUIawZ02L8fjwQGa3dMhYgrAp9IOmPNsrVQK+bluGulOwGr0tC1zvBrbCjgzRgoL0vXAApF0Wdaa9S5MFTBaf5Mt/AKYlEhmx0BnhGw6RDb08P6l0Q1MXNMSM0McXgn+qDu3y3svkjFcoVVR+FgrqdbgtLdqBLOdEY1Q7hRBAAICN6LsLMaJRsjnGdQLoCcGsEtNG6oer5haI40zjD/ik0piz16RqNqMKm866zhEY2zHODrx3IjUormhiC8EXiY+WXqdhm8wfMq9wZGFihklLLbSbkNxSPtafe8GMDLCdrWzE+p7LhSvJnEYJ0EUB1ESGGp/kQdVXAXVhhs+QcFgg477wPoItki7vmykq2B5eX19d350F8MqhrsIVtERdbKtGReUxu7e36BS4PIZE+C6EPYUsnRb2OIEsgV2Auura6ygVCd9cTfSCh/BNklMV28UjHqlqK7J+2qVDOtW+MKckcAh72SNqFEYeXefMDo7YZ2l4xm0RueCXueItJM/5USSQbpiw4yA5Wo5jZeocSscBN3g9urL+XY2opSF0zxapIUIeRLGWTSbR2WSTaMwjotwRhq0FYvnCUW4P0Us1084Kc5CzXD6hgc4rJ3Dyooh1FJhXK2RihqJv/pfg1HrNc0R5eVfK72xsKkkr2gIvgkcJPHc95/G3jAFnSqEoWG23MgWVUCFeNh2/QG7/kBbIX/w28KM2xdSjh+r7ViQjLEKt6vLi6vl/dXNl/MyyWd5Gidlls7yPEtDsQjLJIzi2SLjXIiymObpfDrNFrN0npbzbJFMI54WfD6NoqwQA8ErDUNSnOcmRjjE+r4pFf7/QTgcVIIV54ejtZ/Hp6BlBsXx+fLjxTF8/w5/QQ+4VdRpv4SArHebYHgGguSXpWfw9+BXGB4S5BDO8Q2Jh/D7u0BEQVvNW594XG++h0Y8hSxLCII/O4li8V5B8C7i3nLwbihjv8D+C0x7omtfJ2O3QXarAzlQyn7zNlLJhtXwASaFeJqoDq3iDz9H8NsA9uJ4u3qQvvA5bXF/sC+IXTy32uDn4evd/dfbh/ubm+vl5484A1vnwXvzT18f+F/rZvAPENEUccAGAAA= | base64 -d | gunzip > /tmp/h2h-ext.sh && bash /tmp/h2h-ext.sh'
```

`job` refuses with `--go` while 2 dispatched jobs are not collected, and
when the slot already has its job. Poll a run no more often than every 5
minutes; `collect` waits for the run itself.

A void job is replaced once: `bash $D/dispatch.sh job <slot> --replace --go`,
only after all six first jobs are collected, 2 replacements in all, to the
first void jobs in dispatch order. Which jobs are void is what
`python3 -I -B $D/score.py` reports (`void_jobs`), not a reading of the
numbers. No job is rerun for its CPU model or its figures. `--replace`
also asks `score.py --replace <slot>` and is refused unless the stopping
rule calls for a replacement in that slot (addendum A4).

## A run that leaves no artifact, and the stop bound (addendum A1)

`collect` on a run that ended with no download writes `no-artifact.json`
in the job's folder (GitHub's status, conclusion, creation and end times,
and the exit code of `offload wait`), and the job is void. `collect`
refuses a run that has not ended. A scored run still queued or running
120 minutes after GitHub created it (a dry run: 50 minutes) is cancelled,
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
| a scored job (its id is in `dispatched.txt`) | `runner/<run id>/`, the download copied whole: `offload.json`, `offload.log`, `build.txt`, `cells.txt`, `machine.txt`, `runs.tsv`, `summary.json`, `rows/`, `rocksdb/`, `logs/` |
| the dry run | `dry-run/<run id>/` with `offload.json`, `offload.log` and `dry/` (the harness's files) |
| the list of jobs | `dispatched.txt`, one `<slot> <run id>` line per job, in dispatch order |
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

Six jobs of about 14 to 25 minutes (Dec 30's fill jobs plus the 1000 B
cells' run time on Dec 16): about 2 runner-hours, 3 with both replacements.
The dry run took 514 s on Dec 30 with two cells; expect about 10 minutes.

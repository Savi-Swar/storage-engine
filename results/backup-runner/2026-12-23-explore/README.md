# Backup runner exploration (2026-12-23): not scored

Exploratory runs of `explore.sh` on hosted runners through offload
(`-L -t 55`), to size the scored study in `../2026-12-23-scored/`. None
of these figures is a result. They fixed the centres of that study's
prediction and its power simulation, nothing more.

Every attempt, including the ones that measured nothing, and Verifier 1's
dry run of the scored job:

| offload run | commit | rc | what happened |
|---|---|---|---|
| 51426277704 | dc7d8b1 | none | cancelled by me: dispatched while two pick-study jobs were in flight, over the limit of two. It had started an earlier inline version of the script (its `cmd:` line carries it base64-encoded) and recorded sudo ok, drop_caches rc 0 and the machine; no build, no bench |
| 51439502010 | 4f2a43e | 101 | `tickload` has no `--json` flag; fixed at 71227c6 (`--out`, plus a calibration guard). Folder kept: machine record and cleanup time only |
| 51441132457 | 71227c6 | 0 | Intel Xeon Platinum 8573C; warm, cold and `/mnt` benches |
| 51441172551 | 71227c6 | 0 | AMD EPYC 9V45; warm, cold and `/mnt` benches |
| 51447743910 | d25be6e | 0 | **verifier dry run** of the scored `job.sh` by Verifier 1 (`D_GIB=1 ROUNDS=1 IDX=0`, `-L -t 25`), not exploratory and not scored: AMD EPYC 7763, 251 s, tests 8 passed, 1 GiB source, round 1 rc 0 |

Each folder is offload's artifact with `.log` files renamed `.txt`.
`caps.txt` holds the job's own notes (sudo, drop_caches, cleanup time,
whether `/mnt` is a second device, source size and generation time).

What the two finished runs showed (8 GiB source, 125 tables):

| | 8573C | 9V45 |
|---|---|---|
| cold backup, MiB/s | 175.4 | 176.6 |
| cold restore, MiB/s | 173.8 | 172.1 |
| cold verify, MiB/s | 399.3 | 399.3 |
| cold ceiling copies, MiB/s | 174.9, 177.2 | 172.4, 180.4 |
| warm backup, MiB/s | 182.5 | 243.2 |
| backup with work on `/mnt`, MiB/s | 265.3 | 271.4 |
| source generation, s | 290 | 286 |
| cleanup, s | 87 | 88 |

- "Cold" drops the page cache before each timed copy (`--drop-caches`);
  "warm" does not, and its verify (8,676 and 39,755 MiB/s, 8.5 and 38.8 GiB/s) reads the
  page cache.
- `/mnt` is the same device as the work directory on these runners. The
  `/mnt` bench ran without dropping the cache, so it is a warm figure,
  not a second disk.
- 124 GB free after cleanup; 16 GB RAM; 4 vCPUs; one 150 GB NVMe, ext4.
- The cold backup runs at the plain-copy rate (0.996 and 1.001 of the
  ceiling). That 1 TiB at that rate would take about 99 minutes is a
  projection, not a measurement.

# Backup runner measurement: outcome (2026-12-23)

Scored against `prediction.md` and its addendum as frozen at 7fc8040
(cleared by Verifier 1 before the first dispatch), with `score.py` at
7fc8040 unchanged: `python3 -I score.py ../2026-12-23-scored-runs
7fc8040d33fb6e42f71d5e1fb2a9bc6c325573be`. Its JSON is `score.json`.
Every table below is printed by `outcome.py` from the committed runs;
`scripts/test_backup_runner_outcome.py` checks the block equals that
output. This file is not part of the frozen prediction.

## What ran

- 4 jobs, IDX 1 to 4, at most 2 in flight, `offload -L -t 50` at
  7fc8040d33fb6e42f71d5e1fb2a9bc6c325573be, command `D_GIB=8 ROUNDS=3
  IDX=<i> bash results/backup-runner/2026-12-23-scored/job.sh` with no
  OUT, 22:47:59Z to 23:29:28Z.
- Every job ran once and returned 0, so none was re-dispatched.
  `../2026-12-23-scored-runs/attempts.txt` and `dispatch.txt` are the
  dispatch record and `dispatch.zsh.txt` the dispatcher; each folder is
  offload's artifact for one attempt, named by its run id, with `.log`
  files renamed `.txt`.
- On every runner `tests/backup.rs` passed (8 tests) before any bench,
  and every round dropped the page cache before all five timed copies.

## Result

All seven claims are met, and so is `all`. The 1 TB row stays "not
measured".

<!-- BEGIN GENERATED (outcome.py) -->
| claim | verdict | figure |
|---|---|---|
| C1 backup throughput | met | median 198.0 MiB/s |
| C2 restore throughput | met | median 197.2 MiB/s |
| C3 at the plain-copy rate | met | lowest backup 0.928, restore 0.962 of the round's ceiling |
| C4 where backup time goes | met | crc share at most 0.0020, read + sync at least 0.9198, pause at most 0.0012 s |
| C5 sizes | met | each round's five copies equal its runner's source, 8,589,932,082 to 8,589,932,402 bytes by runner |
| C6 no slowdown inside a copy | met | lowest last-quarter ratio 1.052 |
| C7 no slowdown across rounds | met | lowest slowest/fastest 0.836 |
| all | met | 12 rounds on 4 runners, 0 excluded |

| IDX | offload run | CPU | disks; root mount | source bytes | job seconds | C7 backup | C7 restore |
|---|---|---|---|---|---|---|---|
| 1 | 51456816775 | Intel(R) Xeon(R) 6975P-C | nvme0n1 150G ROTA 0; nvme1n1 220.7G ROTA 0 DM_snapshot_cow; / on /dev/mapper/cow-root | 8,589,932,402 | 1155 | 0.836 | 0.882 |
| 2 | 51456875840 | AMD EPYC 7763 64-Core Processor | sda 150G ROTA 1; / on /dev/sda1 | 8,589,932,343 | 1134 | 0.998 | 0.999 |
| 3 | 51460359647 | AMD EPYC 9V74 80-Core Processor | sda 150G ROTA 1; / on /dev/sda1 | 8,589,932,082 | 1130 | 0.999 | 0.999 |
| 4 | 51460416181 | AMD EPYC 7763 64-Core Processor | sda 150G ROTA 1; / on /dev/sda1 | 8,589,932,395 | 1081 | 0.998 | 0.999 |

| IDX | round | backup MiB/s | restore MiB/s | verify MiB/s | ceiling MiB/s (spread) | backup / ceiling | restore / ceiling | backup last quarter / rate, raw (adjusted) | restore last quarter / rate, raw (adjusted) | read + sync share | pause s |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 1 | 149.1 | 160.6 | 305.2 | 160.6 (0.182) | 0.928 | 1.000 | 1.122 (0.998) | 1.064 (0.949) | 0.9947 | 0.0005 |
| 1 | 2 | 169.0 | 171.0 | 348.8 | 177.7 (0.240) | 0.952 | 0.962 | 1.247 (1.109) | 1.228 (1.095) | 0.9939 | 0.0006 |
| 1 | 3 | 178.3 | 182.1 | 362.1 | 157.3 (0.015) | 1.134 | 1.158 | 1.147 (1.019) | 1.146 (1.022) | 0.9935 | 0.0006 |
| 2 | 1 | 197.8 | 197.1 | 398.9 | 197.7 (0.001) | 1.000 | 0.997 | 1.063 (0.945) | 1.061 (0.945) | 0.9440 | 0.0007 |
| 2 | 2 | 198.1 | 197.3 | 398.8 | 197.9 (0.003) | 1.001 | 0.997 | 1.056 (0.939) | 1.071 (0.954) | 0.9442 | 0.0008 |
| 2 | 3 | 198.1 | 197.4 | 398.8 | 198.1 (0.000) | 1.000 | 0.996 | 1.078 (0.959) | 1.081 (0.963) | 0.9417 | 0.0007 |
| 3 | 1 | 198.0 | 197.1 | 399.5 | 197.7 (0.000) | 1.001 | 0.997 | 1.097 (0.974) | 1.083 (0.965) | 0.9429 | 0.0007 |
| 3 | 2 | 198.0 | 197.3 | 398.7 | 197.9 (0.001) | 1.000 | 0.997 | 1.064 (0.945) | 1.055 (0.939) | 0.9370 | 0.0006 |
| 3 | 3 | 198.1 | 197.3 | 399.3 | 198.2 (0.000) | 1.000 | 0.996 | 1.114 (0.989) | 1.075 (0.958) | 0.9291 | 0.0008 |
| 4 | 1 | 198.0 | 197.0 | 399.3 | 197.6 (0.000) | 1.002 | 0.997 | 1.052 (0.938) | 1.062 (0.944) | 0.9420 | 0.0007 |
| 4 | 2 | 197.9 | 197.3 | 398.8 | 198.0 (0.001) | 1.000 | 0.997 | 1.084 (0.967) | 1.077 (0.957) | 0.9436 | 0.0012 |
| 4 | 3 | 198.3 | 197.2 | 399.6 | 198.0 (0.001) | 1.001 | 0.996 | 1.077 (0.961) | 1.106 (0.983) | 0.9198 | 0.0008 |

Section 7's rule, as a description: backup over ceiling differs from 1 by more than the round's ceiling spread in 4 of 12 rounds.
Section 7's rule, as a description: restore over ceiling differs from 1 by more than the round's ceiling spread in 10 of 12 rounds.

Projection (`row_1tb`, status "not measured"): 88.3 minutes for backup and 88.6 for restore per TiB, primary; 93.4 and 93.3 at the adjusted tail, not primary.
<!-- END GENERATED -->

## Reading it

- **No scored runner had the exploration's disk layout.** The
  prediction's Limits said "one kind of device: the hosted runner's 150
  GB NVMe", from both exploratory runners, which mounted `/` directly on
  `nvme0n1p1`. In the scored run:
  - IDX 1 (Xeon 6975P) mounted `/` on `/dev/mapper/cow-root`, a
    device-mapper snapshot of `nvme0n1p1` whose copy-on-write store is a
    second disk, `nvme1n1` (220.7G, `DM_snapshot_cow`);
  - IDX 2 to 4 (EPYC 7763 twice, EPYC 9V74) had a 150 GB disk the kernel
    lists as `sda` and marks rotational, with `/` on `sda1`, as had
    Verifier 1's dry run.

  So three layouts were seen today.
  - On the `sda` runners every copy ran at a flat 197.0 to 198.3 MiB/s,
    the two plain copies of a round within 0.3% of each other, and
    verify, which only reads, at 398.7 to 399.6 MiB/s. A copy reads and
    writes each byte, and 2 x 198 is 396. That fits a device limit near
    400 MiB/s of combined throughput; this run did not test it.
  - On the NVMe runner rates moved from round to round (backup 149.1,
    169.0, 178.3 MiB/s) and its plain copies differed by up to 24% within
    a round.
  - C1 and C2's medians (198.0 and 197.2 MiB/s) are the `sda` runners'
    rate, above the 176 the exploratory NVMe runners gave, inside the
    [130, 230] band.
- **Backup and restore run at the plain-copy rate on the `sda`
  runners.** There backup over ceiling was 1.000 to 1.002 and restore
  0.996 to 0.997. Applied as a description, section 7's rule says
  restore differs from 1 in 10 of 12 rounds: 9 of them are `sda` rounds
  at 0.30% to 0.43% under the ceiling, a real gap, measurable only
  because those ceilings barely move.
- **On the NVMe runner the plain copy did not bound the copy.** In IDX 1
  round 3 the two plain copies differed by 1.5%, yet backup ran 13.4%
  and restore 15.8% faster than their median (12.5% and 14.9% faster
  than the faster copy): the tenth restore round and one of
  the 4 backup rounds the rule counts. In rounds 1 and 2 the plain copies
  differed by 18% and 24%, more than the gaps. So C3 says little about
  that runner, and C3's lowest ratio (0.928, IDX 1 round 1) comes from
  there. C3 is a 0.85 bar (addendum item 3), so met means at least 0.85
  of the round's plain-copy rate, not equal to it.
- **Where backup thread time goes (C4).** Read and sync took 0.92 to 0.94
  of backup thread-seconds on the `sda` runners and 0.99 on the NVMe one;
  CRC took at most 0.2%; writers were paused at most 1.2 ms. The lowest
  read + sync share, 0.9198 (IDX 4 round 3), is 0.02 above C4's 0.90 bar:
  the risk addendum item 5 named came close and did not happen.
- **C6 reads high, as addendum item 1 says.** The lowest raw last-quarter
  ratio was 1.052. On a disk with a flat rate the true ratio is about 1,
  and the adjusted figures on the `sda` runners (0.938 to 0.989) show the
  half-file estimate is rough by up to about 6%. A met C6 bounds the tail
  at about 0.70 x the step's rate; the adjusted tail did not fall under
  0.938 in any round.
- **No slowdown across rounds (C7).** On the `sda` runners slowest over
  fastest was 0.998 to 0.999. On the NVMe runner it was 0.836 (backup)
  and 0.882 (restore), and the slowest round was the first: that runner
  got faster, not slower, over about 96 GiB written.
- **Projection, not a measurement.** At the primary rule the median
  round projects 88.3 minutes per TiB for backup and 88.6 for restore,
  about 2.9 times the 30-minute target; 582.5 MiB/s is needed and the
  `sda` disk copies at about 198. At the adjusted tail it is 93.4 and
  93.3 minutes. The row says "not measured" with this projection and its
  assumptions (`row_1tb` in `score.json`).
- **fsync on these runners.** Every runner mounted `/` as ext4 with
  `nobarrier`, `data=writeback`, `journal_async_commit` and `commit=30`
  (`machine.txt`). With `nobarrier`, `fsync` sends no cache-flush command
  to the device, so the sync share above is not what a laptop's `fsync`
  costs, and runner and laptop figures are not one series
  (docs/backup-1tb.md section 7).

## Limits

- 8 GiB per copy and about 96 GiB written per job; the page cache was
  dropped before each step instead of making the source larger than RAM.
- Two disk kinds, chosen by the runner pool, not by the study: three
  `sda` runners and one NVMe runner. The median is the `sda` disk's rate.
- No 1 TB copy, no device that holds 3 TiB, no laptop figure. What the
  run cannot conclude is listed in `row_1tb.cannot_conclude`.

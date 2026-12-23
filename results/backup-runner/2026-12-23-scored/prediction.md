# Backup runner measurement: prediction (2026-12-23)

Frozen when pushed. Corrections go in a dated addendum below the last
line; nothing above it changes after the push. Plan: docs/backup-1tb.md
section 7. Scorer: `score.py` beside this file (`python3 -I score.py
RUNS_DIR`). Power: `power.py`, whose output is `power.json`. Exploratory
runs, none of them scored: `../2026-12-23-explore/`.

## What the roadmap row is, and what this can say about it

README.md line 80: "Backup and restore of 1TB under 30 minutes", target
30 min, currently "not met; 1 TB not run". 1 TiB in 30 minutes needs
582.5 MiB/s sustained. A hosted runner holds about 124 GB free after
cleanup, and `bench` keeps three copies, so no run here comes near 1 TB.

This study scores **runner-scale measurements only**: throughput, step
times and sizes of `backup bench --ceiling --drop-caches` on 8 GiB of
generated data. The 1 TiB figure it prints is a **projection**, labelled
with its assumptions (`row_1tb` in the scorer's output). The scorer's
`row_1tb.status` is "not measured" whatever the figures, and no claim
below is about 1 TB. Neither the README nor the roadmap row may say
"1 TB under 30 min met" from this run. If the projection lands under
30 minutes, the row still says "not measured: projected ...".

What it can conclude (`row_1tb.can_conclude`): the runner-scale figures
in the claims; whether backup and restore run at the runner disk's
plain-copy rate; where backup thread time goes on this device; the
projection's arithmetic under its assumptions. What it cannot
(`row_1tb.cannot_conclude`): that 1 TB backs up or restores in under 30
minutes; the rate on any other device; whether the rate holds past the
bytes one job writes.

## What runs

- `job.sh` on 4 hosted runners, IDX 1 to 4, through offload:
  `offload -L -t 50 Savi-Swar/storage-engine <commit> "D_GIB=8 ROUNDS=3
  IDX=<i> bash results/backup-runner/2026-12-23-scored/job.sh"`, at most
  2 in flight, with no OUT in the command.
- Each job: disk cleanup; machine record (`machine.txt`, `lscpu`,
  `/proc/meminfo`, `df`, `lsblk`, `findmnt`); checks that `src/` is the
  tree pinned in `job.sh` (`SRC_TREE`) and that free space is at least 3
  x 8 GiB + 5 GB; release build; `cargo test --release --test backup`;
  an 8 GiB `tickload` source (about 161.7M rows, 125 tables); then 3
  rounds of `backup bench --ceiling --drop-caches`. A round runs
  ceiling-before, key count, backup, verify, restore, restored key count,
  ceiling-after, and drops the page cache before each of the five timed
  copies (`--drop-cmd`'s default: `sync`, then 3 into
  `/proc/sys/vm/drop_caches` through `sudo -n tee`; a failed drop aborts
  the round). Each round writes its JSON record
  before the next starts.
- A restored key count that differs from the source aborts the round
  with no record (`assert_eq!` in src/bin/backup.rs), so every scored
  record passed that check.
- Exploratory timing: cleanup 87 to 206 s, build about 30 s, source
  generation 286 to 290 s, a cold round about 4 minutes. A job should
  take 20 to 25 minutes; `-t 50` is twice that.

**Re-dispatch:** a job is re-dispatched once if it did not finish (no
`--- rc=` line, or rc 124 or 137 from the `-t 50` kill), or if it
returned 103 (wrong source tree or too little space: nothing measured).
Any other exit is scored as it stands, with every round record it wrote.
Every attempt is reported.

**Called:** the claims are scored only with at least 9 round records from
at least 3 runners; otherwise every claim is "not called". C7 also needs
at least 3 runners with all 3 rounds.

## Claims

Per round: `backup_mib_s` and `restore_mib_s` from the record;
`backup_over_ceiling` and `restore_over_ceiling` against the round's
median plain copy; phase shares from `backup.trace.phases`
(thread-seconds); the last-quarter rate (bytes from the last `progress`
point below 75% of the total to the end, over that time).

| claim | met when | expected |
|---|---|---|
| C1 backup throughput | median over all rounds of `backup_mib_s` in [130, 230] MiB/s | about 176 |
| C2 restore throughput | median over all rounds of `restore_mib_s` in [130, 230] MiB/s | about 173 |
| C3 at the plain-copy rate | every round: `backup_over_ceiling` >= 0.85 and `restore_over_ceiling` >= 0.85 | 0.97 to 1.00 |
| C4 where backup time goes | every round: crc share of backup thread-seconds <= 0.02, read + sync share >= 0.90, writers paused <= 0.05 s | crc 0.001, read + sync 0.98, pause 0.001 s |
| C5 sizes | every round: backup, verify, restore and both ceiling copies have equal bytes, backup and restore equal files, and backup bytes equal the source's `du -sb` bytes in `job.txt` | equal |
| C6 no slowdown inside a copy | every round: backup and restore last-quarter rate >= 0.80 x the step's rate | 1.04 to 1.18 |
| C7 no slowdown across rounds | each runner with 3 rounds: slowest round / fastest round >= 0.80, for backup and for restore | above 0.90 |

`all` is met when C1 to C7 are all met.

Expected values come from the two exploratory cold benches (offload runs
51441132457 on an Intel Xeon Platinum 8573C and 51441172551 on an AMD
EPYC 9V45): backup 175.4 and 176.6 MiB/s, restore 173.8 and 172.1,
ceiling medians 176.0 and 176.4, backup over ceiling 0.996 and 1.001,
restore over ceiling 0.987 and 0.976. Cold verify ran 399.3 MiB/s on
both. Warm (no drop) the same benches gave backup 182 and 243 MiB/s and a
verify of 8.7 to 38 GiB/s from the page cache, which is why every timed
step drops it.

Reading the expected values: on these runners the backup is bound by the
disk, running at the rate of a plain copy with one `fsync` per file and
no CRC. The CRC is about 0.1% of thread time. Read and sync are about
98%.

## Projection (not a claim)

`row_1tb.projected_minutes`: for each round, 2^40 bytes at the slower of
the step's rate and its last-quarter rate, in minutes; the median over
rounds. Expected about 99 minutes for backup and 101 for restore: about
3.3 times the 30-minute target, at about 30% of the 582.5 MiB/s it needs.
Assumptions, as the scorer lists them: the rate on 8 GiB holds for 1 TiB
on the same kind of device; a 3 TiB device has the runner disk's copy
rate; the slower rate holds to the end; `fsync` on the runner can be
acknowledged by a cache in the provider's storage, so a local disk may
differ; the page cache is dropped before each step.

The README's current figure (52 and 59 minutes, projected from 29.3 GiB
on the laptop) and these runner figures are not one series: different
device, different `fsync` (docs/backup-1tb.md section 7, "Durability is
not like for like").

## Power

`power.py` simulates 4,000 studies of 4 runners x 3 rounds per row of a
grid, seed 20261223. The exploratory run fixes the centres. It is too
small to fix the spreads (2 runners, 1 cold round each: runner-to-runner
0.7% for backup, 1.0% for restore; ceiling spread 1.3% and 4.6%; drift
s.d. 0.057), so the grid sets each spread well above that:

| grid row | runner s.d. | round s.d. | ratio s.d. | drift s.d. | rate shift | P(C1) | P(C3) | P(C6) | P(C7) | P(C1, C2, C3, C6, C7) | projected backup minutes, 5th / 50th / 95th percentile |
|---|---|---|---|---|---|---|---|---|---|---|---|
| assumed | 0.10 | 0.05 | 0.04 | 0.10 | none | 1.00 | 0.99 | 0.97 | 0.97 | 0.93 | 91.4 / 100.6 / 110.8 |
| noisy | 0.20 | 0.08 | 0.06 | 0.15 | none | 0.98 | 0.77 | 0.64 | 0.36 | 0.17 | 85.0 / 102.5 / 122.9 |
| slower disks | 0.10 | 0.05 | 0.04 | 0.10 | x 0.80 | 0.93 | 0.99 | 0.97 | 0.96 | 0.75 | 114.3 / 125.6 / 137.9 |
| faster disks | 0.10 | 0.05 | 0.04 | 0.10 | x 1.25 | 0.80 | 0.99 | 0.97 | 0.97 | 0.64 | 73.4 / 80.5 / 88.4 |

C4 and C5 are not simulated: on both exploratory runners C4's figures
were far inside their bars (crc share 0.001 against 0.02, read + sync
0.98 against 0.90, pause 0.0013 s against 0.05 s), and C5 is an
equality. At the assumed spreads the
study meets every claim with probability about 0.93; under the noisy
row, C7 and C6 are the likely misses, and a miss there says the runner's
rate moves between rounds or inside a copy more than the exploratory run
showed. In no grid row does the projection come under 30 minutes.

## What a miss would mean

- C1 or C2: the runner disks are not the 176 MiB/s class the exploratory
  runners showed. The projection moves with them.
- C3: backup or restore is slower than a plain copy of the same files on
  the same disk: the engine's own work (CRC, checkpoint, manifest) costs
  rate, against the exploratory reading.
- C4: CRC or something other than read and sync takes a real share, or
  the checkpoint pauses writers for more than 50 ms.
- C5: a copy lost or added bytes, or the backup is not the size of the
  source.
- C6 or C7: the disk slows down inside a copy or across rounds (sustained
  write throttling), and the projection's "rate holds" assumption is the
  weak one.

## Limits

- 8 GiB per copy, under half the runner's 16 GB RAM; the page cache is
  dropped before each step instead of making the source larger than RAM
  (docs/backup-1tb.md section 7 allows either). The write side still
  goes through the cache until each file's `fsync`.
- One kind of device: the hosted runner's 150 GB NVMe, ext4. Work and
  source share it (`/mnt` is the same device on these runners).
- About 32 GiB written per round and 96 GiB per job; anything that
  happens past that (a provider's burst budget running out) is not seen.
- 4 runners, CPU model not chosen; the machine record names each.
- No claim about the laptop, about any other filesystem, or about 1 TB.

## Addendum, 2026-12-23 (before any scored job)

Verifier 1's review of d25be6e. Everything above is unchanged; no band
moves. Changes are this addendum, tests, and stricter-only gates and
non-scoring figures in `score.py`. The scored jobs run at the commit that
carries this addendum, and that commit is `score.py`'s second argument.

1. **C6 reads high by construction.** A `progress` point is written when
   a file completes (after its `sync_all`), on 8 threads. At the last
   point below 75% of the bytes, 7 other files are in flight, and the
   bytes they had already written count toward the last quarter.
   - On the two exploratory cold benches the raw last-quarter rate over
     the step's rate is 1.124 and 1.178 (8573C backup, restore) and 1.044
     and 1.146 (9V45). The "1.04 to 1.18" expected in the claims table is
     this artifact, not a speed-up.
   - Size: Verifier 1 estimates 248 to 336 MiB of in-flight bytes in the
     2,052 to 2,102 MiB credited to the last quarter (12% to 16%), with a
     bound of 7 files, about 457 MiB (+22%). With its estimate removed the
     four ratios are 0.955, 0.989, 0.918 and 0.988. The first quarter
     shows the mirror: 0.82 to 0.92 of the mean.
   - So a met C6 says the tail was not slower than about 0.70 x the
     step's rate (0.80 / 1.14), not 0.80 x. The 0.80 band stays as pushed.
   - `score.py` now reports, not scoring, `backup_tail_adjusted_mib_s`
     and `restore_tail_adjusted_mib_s`: the last-quarter rate less half a
     mean file per other thread (7 x 0.5 x 8 GiB / 126 = 228 MiB here).
     On the exploratory benches that gives 0.999, 1.050, 0.928 and 1.022
     of the step's rate. It removes less than Verifier 1's estimate, so it
     still reads high, by less.
   - The projection's "slower of the step's rate and its last-quarter
     rate" therefore picks the step's rate unless the true tail falls
     under about 0.88 x it. The primary projection stays as pushed: in
     effect it is at the mean rate. `row_1tb` also reports, not scoring
     and not primary, `projected_minutes_adjusted_tail` (the slower of
     the step's rate and the adjusted tail rate): 103.1 minutes for
     backup and 101.1 for restore on the exploratory benches, against
     99.3 and 101.1.
2. **What is scored.** RUNS_DIR is every offload run on storage-engine
   whose `cmd:` line is the frozen command (`D_GIB=8 ROUNDS=3 IDX=<i>
   bash results/backup-runner/2026-12-23-scored/job.sh`, IDX 1 to 4) at
   the scored commit. `score.py RUNS_DIR COMMIT` now excludes, and lists
   under `excluded` with the reason:
   - a folder not named by an offload run id;
   - an attempt whose `commit.txt` line 1 is not COMMIT, or whose
     `IDX=` line is not 1 to 4;
   - an attempt whose `job.txt` `source_rows` is not 161,682,476, the
     count `job.sh` computes at `D_GIB=8`;
   - a record whose `drop_caches` list is not the five steps in order
     (none, or a partial list).

   A re-dispatched IDX: only its last attempt (the highest run id) is
   scored. Every record of the earlier attempt, including rounds it wrote
   before it was killed, is excluded and listed. Verifier 1's dry run,
   offload 51447743910 (`D_GIB=1 ROUNDS=1 IDX=0`, `-t 25`), is a
   verifier dry run, not a scored job; the IDX gate excludes it.
3. **C3 is a fixed bar, not section 7's noise-floor rule.** Section 7
   says a backup-to-ceiling ratio differs from 1 only if the gap exceeds
   the ceiling's own spread in every round. C3 instead asks for 0.85 or
   more in every round, so "at the plain-copy rate" in the claims table
   means "at 0.85 or more of it". A met C3 does not say the backup equals
   the plain copy. The outcome reports the lowest ratio for each step
   (`lowest_over_ceiling`) and each round's ceiling spread
   (`ceiling_spreads`), and applies section 7's rule to them as a
   description, not a claim.
4. **Corrections.** The warm verify was 8,676 and 39,755 MiB/s, that is
   8.5 and 38.8 GiB/s, not "8.7 to 38 GiB/s" (section "Claims"). The
   exploration README now says offload run 51426277704 started (it
   recorded sudo, drop_caches and the machine) and was cancelled before
   any build or bench; its folder is now committed.
5. **Known risk for C4, from Verifier 1's dry run.** Offload 51447743910
   (`D_GIB=1 ROUNDS=1 IDX=0`, at d25be6e, AMD EPYC 7763) is a verifier
   dry run of `job.sh`, not a scored job; its folder is in
   `../2026-12-23-explore/`. It ran end to end in 251 s, and `score.py`
   read its folder as "not called". On its one 1 GiB round (18 tables)
   the read + sync share of backup thread-seconds was 0.9055 against
   C4's 0.90 bar, with write 3.1 of 34.0 thread-seconds; both 8 GiB
   exploratory rounds gave 0.98. One small round cannot say whether that
   is a fixed start-up cost that 8 GiB dilutes or a runner difference, so
   C4 is less safely inside its bar than the power section's "far inside"
   says. The bar is unchanged. The same round's last-quarter rates read
   1.68 and 2.00 times the step's rate, the item 1 artifact made larger by
   having only 18 tables.
6. **Which attempt of an IDX is scored** (Verifier 1, against c601b3d).
   This replaces item 2's "only its last attempt (the highest run id) is
   scored", which broke the frozen rule.
   - Attempts of one IDX are taken in run-id order. The first is
     replaced only if it may be re-dispatched under "Re-dispatch" above:
     no `offload.json` (host failure) or rc 103, 124 or 137. Then the
     second attempt is scored, whatever it returned; otherwise the first
     is. Any later attempt is excluded as "beyond the re-dispatch rule".
     A replaced attempt is excluded with its rc, including any rounds it
     wrote.
   - An attempt that returned anything else (0, 1 to 3 failed rounds,
     101, 102) is scored as it stands, with every round record it wrote,
     even if another attempt of that IDX ran.
   - An IDX whose only attempt was killed (rc 124 or 137) or failed on
     the host, and was not re-dispatched, is scored with the round
     records it wrote, if any. An IDX with no scored record adds no
     runner.
   - `source_rows` is checked on the scored attempt only, after the
     choice, so a first attempt killed before it wrote `job.txt` still
     counts as that IDX's first attempt.
   - offload returns rc 128 when its checkout fails. That rc is not in
     the frozen list, so such a job is not re-dispatched. Its folder has
     no `commit.txt`, so `score.py` excludes it ("commit.txt is not ...")
     and cannot tie it to an IDX; at scoring, Verifier 1's list of
     offload runs ties it to its IDX from its `cmd:` line, and that IDX
     then has no scored attempt.
   - Round folders other than `round1` to `round3`, and a round folder
     holding more than one record, are excluded. `job.sh` under the
     frozen command writes neither.

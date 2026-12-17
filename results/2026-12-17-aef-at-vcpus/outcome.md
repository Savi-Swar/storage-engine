# YCSB A, E and F at threads = vCPUs against RocksDB (outcome, measurement only)

**At 4 client threads, the runners' vCPU count, RocksDB's ops/s was within
1.5 times this engine's on A, E and F in all 7 jobs: T1, T2 and T3 held.
With B, C and D from Dec 16, the roadmap's number holds at threads = vCPUs
on every YCSB workload, on the CPU models these runs landed on. The lowest
ratio across A to F, this engine / RocksDB, is still B's 0.885x on the Xeon
6975P-C (Dec 16): RocksDB at 1.13 times this engine's rate.**

One prediction missed: T5, A4's read p99 ratio under 1.5x in both orders,
on the AMD EPYC 7763 (1.379x and 1.955x), where the verdict is no
difference beyond the noise of a 485.0% floor. The other 13 held.

Seven runner jobs, 168 runs, all passed, at commit `e1b2f9a` (the
prediction's). Scored by `score.py` into `scored.json`.

## Coverage

The first dispatch was one job each of A, E and F; all three landed on the
Xeon 6975P-C. The second dispatch was one each again: E landed on a Xeon
Platinum 8370C, F on an AMD EPYC 9V74, and A on the Xeon 6975P-C again, so
a third A job was dispatched. One dispatch attempt for that third A job
printed nothing and exited 1 without creating any run; the retry dispatched
`49975478753`, which landed on an AMD EPYC 7763. That is 7 of the allowed
12 jobs, and each workload has one Xeon 6975P-C job and one job on another
model. No other storage offload job ran for this between the prediction's
push (02:57:25Z) and the scoring. The calibration job `49955781799` ran
before the prediction; it is not part of the result.

## Results

Each pair is the median paired ratio, this engine / RocksDB, in each run
order (RocksDB first, then this engine first). A verdict needs both orders
beyond the cell's floor. Within 1.5x means RocksDB's ops/s is at most 1.5
times this engine's in both orders (a ratio of at least 0.667 in each).

### `49963570993`: A on the Xeon 6975P-C

| cell | figure | RocksDB first | this engine first | floor | verdict |
| ---- | ------ | ------------- | ----------------- | ----- | ------- |
| A4 | ops/s | 0.956x | 0.972x | 10.1% | no difference beyond the noise |
| A4 | read p99 | 1.209x | 1.200x | 10.5% | this engine's read p99 higher |
| A4 | update p99 | 0.774x | 0.787x | 32.0% | no difference beyond the noise |
| A8 | ops/s | 1.130x | 1.094x | 8.2% | this engine faster |
| A8 | read p99 | 1.429x | 1.466x | 11.8% | this engine's read p99 higher |
| A8 | update p99 | 1.137x | 1.318x | 38.8% | no difference beyond the noise |

Within 1.5x: A4 yes (RocksDB's ops/s 1.05x and 1.03x this engine's); A8 yes (RocksDB's ops/s 0.89x and 0.91x this engine's).

### `49968659886`: A on the Xeon 6975P-C

| cell | figure | RocksDB first | this engine first | floor | verdict |
| ---- | ------ | ------------- | ----------------- | ----- | ------- |
| A4 | ops/s | 0.998x | 0.962x | 5.0% | no difference beyond the noise |
| A4 | read p99 | 1.184x | 1.202x | 7.8% | this engine's read p99 higher |
| A4 | update p99 | 0.803x | 0.807x | 27.6% | no difference beyond the noise |
| A8 | ops/s | 1.132x | 1.108x | 9.9% | this engine faster |
| A8 | read p99 | 1.476x | 1.506x | 25.0% | this engine's read p99 higher |
| A8 | update p99 | 1.174x | 1.242x | 64.5% | no difference beyond the noise |

Within 1.5x: A4 yes (RocksDB's ops/s 1.00x and 1.04x this engine's); A8 yes (RocksDB's ops/s 0.88x and 0.90x this engine's).

### `49975478753`: A on the AMD EPYC 7763

| cell | figure | RocksDB first | this engine first | floor | verdict |
| ---- | ------ | ------------- | ----------------- | ----- | ------- |
| A4 | ops/s | 1.237x | 1.233x | 5.2% | this engine faster |
| A4 | read p99 | 1.379x | 1.955x | 485.0% | no difference beyond the noise |
| A4 | update p99 | 0.484x | 0.485x | 8.0% | this engine's update p99 lower |
| A8 | ops/s | 2.584x | 2.537x | 5.4% | this engine faster |
| A8 | read p99 | 0.735x | 0.987x | 373.7% | no difference beyond the noise |
| A8 | update p99 | 0.413x | 0.403x | 5.9% | this engine's update p99 lower |

Within 1.5x: A4 yes (RocksDB's ops/s 0.81x and 0.81x this engine's); A8 yes (RocksDB's ops/s 0.39x and 0.39x this engine's).

### `49963597547`: E on the Xeon 6975P-C

| cell | figure | RocksDB first | this engine first | floor | verdict |
| ---- | ------ | ------------- | ----------------- | ----- | ------- |
| E4 | ops/s | 1.104x | 1.127x | 14.0% | no difference beyond the noise |
| E4 | scan p99 | 0.970x | 0.956x | 11.9% | no difference beyond the noise |
| E4 | insert p99 | 0.689x | 0.645x | 13.9% | this engine's insert p99 lower |
| E8 | ops/s | 1.145x | 1.102x | 9.1% | this engine faster |
| E8 | scan p99 | 0.306x | 0.307x | 9.6% | this engine's scan p99 lower |
| E8 | insert p99 | 0.058x | 0.056x | 27.1% | this engine's insert p99 lower |

Within 1.5x: E4 yes (RocksDB's ops/s 0.91x and 0.89x this engine's); E8 yes (RocksDB's ops/s 0.87x and 0.91x this engine's).

### `49968688245`: E on the Xeon Platinum 8370C

| cell | figure | RocksDB first | this engine first | floor | verdict |
| ---- | ------ | ------------- | ----------------- | ----- | ------- |
| E4 | ops/s | 1.274x | 1.256x | 4.1% | this engine faster |
| E4 | scan p99 | 0.867x | 0.870x | 4.8% | this engine's scan p99 lower |
| E4 | insert p99 | 0.678x | 0.687x | 9.6% | this engine's insert p99 lower |
| E8 | ops/s | 1.258x | 1.291x | 7.2% | this engine faster |
| E8 | scan p99 | 0.285x | 0.280x | 5.7% | this engine's scan p99 lower |
| E8 | insert p99 | 0.069x | 0.065x | 10.7% | this engine's insert p99 lower |

Within 1.5x: E4 yes (RocksDB's ops/s 0.78x and 0.80x this engine's); E8 yes (RocksDB's ops/s 0.79x and 0.77x this engine's).

### `49963623252`: F on the Xeon 6975P-C

| cell | figure | RocksDB first | this engine first | floor | verdict |
| ---- | ------ | ------------- | ----------------- | ----- | ------- |
| F4 | ops/s | 0.949x | 0.950x | 10.3% | no difference beyond the noise |
| F4 | read p99 | 1.318x | 1.326x | 6.7% | this engine's read p99 higher |
| F4 | read-modify-write p99 | 0.857x | 0.864x | 42.4% | no difference beyond the noise |
| F8 | ops/s | 1.171x | 1.192x | 3.6% | this engine faster |
| F8 | read p99 | 2.049x | 1.985x | 10.4% | this engine's read p99 higher |
| F8 | read-modify-write p99 | 1.323x | 1.280x | 38.2% | no difference beyond the noise |

Within 1.5x: F4 yes (RocksDB's ops/s 1.05x and 1.05x this engine's); F8 yes (RocksDB's ops/s 0.85x and 0.84x this engine's).

### `49968717483`: F on the AMD EPYC 9V74

| cell | figure | RocksDB first | this engine first | floor | verdict |
| ---- | ------ | ------------- | ----------------- | ----- | ------- |
| F4 | ops/s | 1.041x | 1.076x | 6.1% | no difference beyond the noise |
| F4 | read p99 | 1.106x | 1.112x | 14.3% | no difference beyond the noise |
| F4 | read-modify-write p99 | 0.570x | 0.552x | 10.3% | this engine's read-modify-write p99 lower |
| F8 | ops/s | 1.899x | 1.742x | 8.4% | this engine faster |
| F8 | read p99 | 0.792x | 0.806x | 10.5% | this engine's read p99 lower |
| F8 | read-modify-write p99 | 0.316x | 0.347x | 12.7% | this engine's read-modify-write p99 lower |

Within 1.5x: F4 yes (RocksDB's ops/s 0.96x and 0.93x this engine's); F8 yes (RocksDB's ops/s 0.53x and 0.57x this engine's).

## Predictions

| # | prediction | scored on | result | per job |
| --- | --- | --- | --- | --- |
| T1 | A4 is within 1.5x of RocksDB | every A job | held | `49963570993` (Xeon 6975P-C) held: 0.956x and 0.972x; `49968659886` (Xeon 6975P-C) held: 0.998x and 0.962x; `49975478753` (AMD EPYC 7763) held: 1.237x and 1.233x |
| T2 | E4 is within 1.5x of RocksDB | every E job | held | `49963597547` (Xeon 6975P-C) held: 1.104x and 1.127x; `49968688245` (Xeon Platinum 8370C) held: 1.274x and 1.256x |
| T3 | F4 is within 1.5x of RocksDB | every F job | held | `49963623252` (Xeon 6975P-C) held: 0.949x and 0.950x; `49968717483` (AMD EPYC 9V74) held: 1.041x and 1.076x |
| T4 | A4's ops/s verdict is not "RocksDB faster" | each A job on an AMD EPYC model | held | `49975478753` (AMD EPYC 7763) held: this engine faster, 1.237x and 1.233x |
| T5 | A4's read p99 ratio is under 1.5x in both orders | every A job | **missed** | `49963570993` (Xeon 6975P-C) held: 1.209x and 1.200x; `49968659886` (Xeon 6975P-C) held: 1.184x and 1.202x; `49975478753` (AMD EPYC 7763) **missed**: 1.379x and 1.955x |
| T6 | A4's update p99 verdict is not "this engine's update p99 higher" | every A job | held | `49963570993` (Xeon 6975P-C) held: no difference beyond the noise, 0.774x and 0.787x; `49968659886` (Xeon 6975P-C) held: no difference beyond the noise, 0.803x and 0.807x; `49975478753` (AMD EPYC 7763) held: this engine's update p99 lower, 0.484x and 0.485x |
| T7 | E4's ops/s verdict is not "RocksDB faster" | each E job off the Xeon 6975P-C | held | `49968688245` (Xeon Platinum 8370C) held: this engine faster, 1.274x and 1.256x |
| T8 | E4's scan p99 verdict is not "this engine's scan p99 higher" | each E job off the Xeon 6975P-C | held | `49968688245` (Xeon Platinum 8370C) held: this engine's scan p99 lower, 0.867x and 0.870x |
| T9 | E4's insert p99 verdict is not "this engine's insert p99 higher" | each E job off the Xeon 6975P-C | held | `49968688245` (Xeon Platinum 8370C) held: this engine's insert p99 lower, 0.678x and 0.687x |
| T10 | F4's ops/s verdict is not "this engine faster" | each F job on a Xeon 6975P-C or an EPYC 9V74 | held | `49963623252` (Xeon 6975P-C) held: no difference beyond the noise, 0.949x and 0.950x; `49968717483` (AMD EPYC 9V74) held: no difference beyond the noise, 1.041x and 1.076x |
| T11 | F4's read p99 ratio is under 1.5x in both orders | every F job | held | `49963623252` (Xeon 6975P-C) held: 1.318x and 1.326x; `49968717483` (AMD EPYC 9V74) held: 1.106x and 1.112x |
| T12 | F4's read-modify-write p99 verdict is not "this engine's read-modify-write p99 higher" | each F job off the Xeon 6975P-C | held | `49968717483` (AMD EPYC 9V74) held: this engine's read-modify-write p99 lower, 0.570x and 0.552x |
| T13 | Every run passes | every job | held | `49963570993` (Xeon 6975P-C) held: 24 of 24 runs passed; `49968659886` (Xeon 6975P-C) held: 24 of 24 runs passed; `49975478753` (AMD EPYC 7763) held: 24 of 24 runs passed; `49963597547` (Xeon 6975P-C) held: 24 of 24 runs passed; `49968688245` (Xeon Platinum 8370C) held: 24 of 24 runs passed; `49963623252` (Xeon 6975P-C) held: 24 of 24 runs passed; `49968717483` (AMD EPYC 9V74) held: 24 of 24 runs passed |
| T14 | No run phase of a 4-thread cell is under 30 s | every job | held | `49963570993` (Xeon 6975P-C) held: shortest 4-thread run phase 41.32 s; `49968659886` (Xeon 6975P-C) held: shortest 4-thread run phase 42.66 s; `49975478753` (AMD EPYC 7763) held: shortest 4-thread run phase 49.77 s; `49963597547` (Xeon 6975P-C) held: shortest 4-thread run phase 43.07 s; `49968688245` (Xeon Platinum 8370C) held: shortest 4-thread run phase 62.76 s; `49963623252` (Xeon 6975P-C) held: shortest 4-thread run phase 44.39 s; `49968717483` (AMD EPYC 9V74) held: shortest 4-thread run phase 59.31 s |

Not scored, because the prediction gave no basis, as they came:

- **A4's ops/s verdict on a Xeon:** no difference beyond the noise in both
  Xeon 6975P-C jobs (0.956x and 0.972x, 0.998x and 0.962x).
- **E4's verdicts on the Xeon 6975P-C:** ops/s no difference beyond the
  noise (1.104x and 1.127x), scan p99 no difference beyond the noise, and
  this engine's insert p99 lower.
- **F4's ops/s verdict on other models:** no F job landed on another model.
- **F4's read-modify-write p99 on the Xeon 6975P-C:** no difference beyond
  the noise (0.857x and 0.864x, floor 42.4%).
- **Every 8-thread cell:** in the tables above. This engine was faster at 8
  threads in all 7 jobs.

## What I expected and what came out

- **T5 missed on the AMD EPYC 7763.** The rule is the ratio alone, under
  1.5x in both orders, and it was 1.379x and 1.955x. The verdict there is
  no difference beyond the noise because the floor is 485.0%: in two of
  the six A4 rounds (1 and 4) this engine's read p99 was 143.0 and 128.0
  us, in the other four 22.0 to 34.6 us, while RocksDB's was 17.6 to 18.6
  us in all six. This engine's medians (24.6 and 34.6 us) are above
  RocksDB's (17.8 and 17.9 us) in both orders. Nothing here says what made
  those two rounds slow. On the Xeon 6975P-C T5 held, at 1.184x to 1.209x,
  but this engine's read p99 was higher beyond the noise in both A jobs.
- **F on the Xeon 6975P-C is the closest of A, E and F:** 0.949x and
  0.950x, RocksDB ahead in both orders, no difference beyond a 10.3% floor;
  its read p99 was higher beyond the noise (1.318x and 1.326x). T3 held
  there with RocksDB at 1.05 times this engine's rate, far from 1.5.
- **The calibration was too pessimistic on F.** Its one unpaired F4 pair on
  the EPYC 9V74 gave 0.92x; this run's F4 job on that model gave 1.041x and
  1.076x, no difference beyond the noise.
- **On the EPYCs the 8-thread leads come from RocksDB slowing down when
  client threads outnumber vCPUs.** On the EPYC 7763, RocksDB's A medians
  were 267.4k and 268.6k ops/s at 4 threads and 125.9k and 125.6k at 8,
  while this engine's were 334.4k and 326.9k at 4 and 325.2k and 319.4k at
  8. On the EPYC 9V74, RocksDB's F medians were 269.0k and 265.4k at 4
  threads and 141.7k and 139.3k at 8. Hence A8's 2.584x and 2.537x and
  F8's 1.899x and 1.742x there.

## What this means for the roadmap number

The roadmap's number is "within 1.5x of RocksDB on every YCSB workload".
At 4 client threads on 4 vCPUs, from this run's 7 jobs and the Dec 16 B, C
and D jobs (`../2026-12-16-bd-at-vcpus/scored.json`,
`../2026-12-16-c-at-vcpus/scored.json`), each ratio the median paired ops/s
ratio, this engine / RocksDB, in one run order:

| workload | jobs | CPU models | lowest ratio | highest ratio | within 1.5x in every job |
| -------- | ---- | ---------- | ------------ | ------------ | ------------------------ |
| A | 3 | AMD EPYC 7763, Xeon 6975P-C | 0.956x | 1.237x | yes |
| B | 2 | AMD EPYC 9V45, Xeon 6975P-C | 0.885x | 1.100x | yes |
| C | 2 | Xeon Platinum 8573C, Xeon 6975P-C | 0.892x | 0.939x | yes |
| D | 2 | AMD EPYC 9V74, Xeon 6975P-C | 0.901x | 1.130x | yes |
| E | 2 | Xeon 6975P-C, Xeon Platinum 8370C | 1.104x | 1.274x | yes |
| F | 2 | AMD EPYC 9V74, Xeon 6975P-C | 0.949x | 1.076x | yes |

So at threads = vCPUs RocksDB is within 1.5 times this engine's ops/s on
every YCSB workload, A to F, on the CPU models these runs landed on. The
lowest ratio is 0.885x, B on the Xeon 6975P-C (`49898032217`, Dec 16):
RocksDB at 1.13 times this engine's rate. Of A, E and F the lowest is
0.949x, F on the Xeon 6975P-C. The bound holds with room, but on the Xeon
6975P-C at 4 threads every workload's ratios are below 1 except E's (1.104x
and 1.127x), which are no difference beyond the noise.

## Run phases

No run phase was under 30 s, and none under 20 s, so every cell is scored.
The shortest of the 168 was 41.32 s (RocksDB, A4, `49963570993`), the
longest 136.63 s (RocksDB, A8, `49975478753`). On the other models the
4-thread run phases ran past the 60 s the counts aimed at, as the
prediction's limits expected: up to 64.59 s for A4 on the EPYC 7763, 81.79
s for E4 on the Xeon Platinum 8370C and 67.94 s for F4 on the EPYC 9V74.

## Limits

- **The models are GitHub's choice.** A ran on the Xeon 6975P-C twice and
  on an AMD EPYC 7763, E on the Xeon 6975P-C and a Xeon Platinum 8370C, F
  on the Xeon 6975P-C and an AMD EPYC 9V74. Other models are not measured.
- **The calibration was not part of the result.** It was one unpaired run
  per cell on one CPU, used only to size the operation counts.
- **The bound is on ops/s only.** The latency figures have verdicts and no
  bound. Some floors are wide: 485.0% and 373.7% for read p99 on the EPYC
  7763, and 27.6% to 64.5% for update and read-modify-write p99 on the Xeon
  6975P-C. Those verdicts of no difference cannot exclude a smaller real
  difference.
- **RocksDB's options are the harness's**, as in every earlier comparison:
  64 MiB write buffer, 256 MiB block cache, no compression, 2 background
  jobs; this engine runs 1 compaction thread.

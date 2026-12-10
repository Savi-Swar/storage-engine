# TPC-C-style workload

Roadmap row (Jun to Aug): "TPC-C-style workload at 10k tpmC-equivalent on
5 nodes". Code: `src/bin/tpcc.rs`.

## What runs

`tpcc --nodes 5 --warehouses W --terminals T --warmup S --duration S`
starts real `rkv` processes on localhost. Three founders form shard 0;
the driver splits the key space so each shard holds `--per-shard`
warehouses (items stay in shard 0). The remaining nodes then join and the
placement driver moves replicas until every node holds a fair share. Each
shard is a Raft group of three replicas spread over the five nodes, and
the Raft log is fsynced unless `--no-sync`.

The database is loaded through the same cross-shard transactions the
workload uses (1,000 rows per transaction). Then `T` terminal threads,
each bound to a home warehouse, run the TPC-C mix with no think or keying
time:

| Transaction  | Share | Reads and writes                                                                                                                                                                                                                                                         |
| ------------ | ----- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| New-Order    | 45%   | warehouse, district (next order id +1), customer, 5 to 15 items and their stock rows (1% of lines from a remote warehouse); writes the order, its lines, a new-order row and the customer's last-order pointer. 1% name an unknown item and roll back, as the spec asks. |
| Payment      | 43%   | warehouse and district year-to-date, customer balance (15% a customer of another warehouse), a history row                                                                                                                                                               |
| Order-Status | 4%    | customer, last order, its lines (read-only)                                                                                                                                                                                                                              |
| Delivery     | 4%    | one district's oldest undelivered order: delete its new-order row, set the carrier, flag the lines, credit the customer                                                                                                                                                  |
| Stock-Level  | 4%    | the district's last 20 orders, their lines, and those items' stock (read-only)                                                                                                                                                                                           |

Every transaction is a snapshot-isolation transaction over the
replicated store (`docs/txn-2pc.md`). A write-write conflict or a live
lock aborts it, and the terminal retries the same inputs with a short
random backoff. The reported figure is **New-Order commits per minute in
the measurement window**, the "tpmC-equivalent".

Item ids and customer ids use TPC-C's NURand skew. The run records the
p50, p90 and p99 latency per transaction type (including retries), the
conflict retries per type, unknown outcomes, the load average before,
during and after, and whether fsync was on.

## Consistency check

After the terminals stop, one snapshot transaction reads the database and
checks:

1. For every warehouse, its year-to-date equals the sum of its districts'
   increments (TPC-C condition 1; Payment updates both).
2. For every district, order `next_o_id - 1` exists and `next_o_id` does
   not (condition 2).
3. New-order rows are exactly the undelivered orders: present for every
   order from the delivery cursor to `next_o_id - 1`, absent for the
   last orders before the cursor (condition 3, by range rather than by
   count).
4. The last five orders of every district have exactly `ol_cnt` lines,
   flagged delivered if and only if the order was (conditions 4 and 7, on
   a sample).
5. The number of orders stored in each district equals the number of
   New-Orders the terminals saw acknowledged, plus at most the number of
   commits whose answer was lost.

Any violation makes the run exit with status 2.

## Deviations from TPC-C

Reported numbers are not comparable with audited TPC-C results:

- Scaled data: 300 customers per district (spec: 3,000) and 10,000 items
  (spec: 100,000), with NURand's A scaled accordingly; no initial orders,
  order lines or history rows (spec: 3,000 orders per district). The
  database starts empty of orders and grows during the run.
- No think or keying times, so the spec's cap of 12.86 tpmC per warehouse
  does not apply, and a few warehouses can produce a high tpmC.
- Payment and Order-Status look the customer up by id only (spec: 60% by
  last name through a secondary index).
- Delivery runs one district per transaction (the spec allows this) and
  finds the oldest undelivered order through a per-district cursor row
  instead of scanning the new-order table.
- Stock-Level reads at snapshot isolation (the spec allows relaxed
  isolation for it).
- Fixed-width integer rows instead of the spec's string columns, so rows
  are smaller than the spec's.
- Everything runs on one machine: five processes share its cores, disk
  and page cache, and a network round trip is a loopback call.

## Results

Dec 4, second HARD slot, commit eade949: 5 nodes, 10 warehouses (6 shards
of 3 replicas), 32 terminals, 10 s warmup, 60 s measured, fsync on. Each
seed started at or under the 2.5 one-minute-load quiet gate with no other
session's work running (`results/slot/tpcc-seed*-2026-12-04T21*`).

| Seed | tpmC-equivalent | New-Order p50 / p99 | New-Order retries | Payment p50 / p99 | Payment retries |
| ---- | --------------- | ------------------- | ----------------- | ----------------- | --------------- |
| 1    | 356             | 2.97 s / 15.8 s     | 205               | 0.69 s / 3.58 s   | 140             |
| 2    | 377             | 2.95 s / 15.7 s     | 185               | 0.68 s / 4.16 s   | 148             |
| 3    | 418             | 2.77 s / 13.3 s     | 208               | 0.63 s / 3.00 s   | 123             |

Median 377 tpmC-equivalent, about 27x below the 10k target. Every run
passed the consistency check (no violations, no unknown outcomes) and
cluster setup finished each time. That fits the lost-snapshot resend
(`912491c`) as the fix for the Dec 4 setup failure but does not prove
it: one failed setup before the fix and three clean ones after is
consistent with it, not a demonstration (node logs of that failure in
`results/tpcc/failed-2026-12-04/`).

Contention on rows every terminal of a warehouse writes (a district's
next order id, a warehouse's year-to-date) shows in the retries; the
read path is profiled below. The latencies also include each commit's
Raft round trips and fsyncs on one laptop's disk.

## Where a read's time goes

Actions run 47535889348, branch `claude/read-split` (73dedcd): one
4-vCPU Linux runner, 10 warehouses, `--no-sync`, two repetitions per
configuration, reports in `results/tpcc-profile/run-47535889348/`, table
from `scripts/tpcc_profile_table.py`. Client time is the transactions'
read time (lock waits excluded) over their reads. The servers split each
read into queue (event loop until the ReadIndex is issued), index (the
ReadIndex quorum round), apply (waiting for the applied index) and serve. These runs rounded each part of
each read down to a whole microsecond, which undercounts each column by
under 0.001 ms per read; the servers now sum nanoseconds.

| Config (2 reps) | tx/s | client ms/read | queue | index | apply | serve | Raft msgs per read | runnable p50 | CPU pressure |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 5 nodes, 1 terminal | 71, 73 | 0.24 | 0.02 | 0.14 | 0.00 | 0.02 | 5.9 | 4, 6 | 27%, 28% |
| 5 nodes, 32 terminals | 283, 284 | 2.51, 2.50 | 0.45, 0.47 | 1.71, 1.75 | 0.08 | 0.03 | 6.3 | 16, 18 | 66% |
| same, terminals at nice 10 | 281, 278 | 2.59, 2.58 | 0.48, 0.51 | 1.50, 1.56 | 0.06 | 0.03 | 6.2 | 21 | 68%, 70% |
| 3 nodes, 32 terminals | 276, 272 | 2.63, 2.66 | 0.48, 0.50 | 1.85, 1.86 | 0.07, 0.08 | 0.03 | 6.4 | 16, 17 | 67% |

- The ReadIndex round is most of a read: 1.71 of 2.51 ms at 32
  terminals. It is 0.14 ms with one terminal, so the round itself is
  cheap and the 12x comes from waiting for CPU: a median of 16 to 18
  runnable threads on 4 vCPUs, and some task stalled for CPU two thirds
  of the time.
- Each read costs about 6 Raft messages, because every read sends its own
  heartbeat round to its group's replicas. The count is all Raft messages
  the servers received divided by reads served, so it includes write
  traffic; with one terminal it is still 5.9. Both cluster sizes run 6
  shards of 3 replicas (replication is min(3, nodes)), which is why 3 and
  5 nodes give the same count.
- Waiting for apply and serving the read are under 0.1 ms each.
- Lowering the terminals' priority shortens the round by about 12% but
  does not raise throughput: the terminals, which also take CPU, get
  slower by about as much (client time minus server time goes from
  0.2 to 0.4-0.5 ms). Three nodes instead of five do not help either:
  every node runs on the same 4 vCPUs, so fewer processes do the same
  work.

The fix this pointed to was fewer messages per read rather than more
CPU: confirm reads in batched heartbeat rounds, one round in flight at a
time, instead of one round per read.

### Batching the ReadIndex round: fewer messages, not faster

Branch `claude/batched-readindex` (49e9e15) does that: one heartbeat
round in flight confirms every read that arrived before it, and reads
that arrive meanwhile share the next round. Actions run 47540830619
compared it with the code above on one runner
(`.github/workflows/tpcc-ab.yml`: both builds in one job, three
interleaved repetitions at 32 terminals alternating which goes first,
one at 1 terminal; reports in `results/tpcc-profile/ab-47540830619/`).

| 32 terminals (3 reps each) | tx/s | client ms/read | queue | index | Raft msgs per read | CPU pressure |
| --- | --- | --- | --- | --- | --- | --- |
| before (149165e) | 263, 275, 286 | 2.69, 2.58, 2.49 | 0.52, 0.54, 0.49 | 1.84, 1.85, 1.78 | 6.3-6.4 | 68%, 64%, 65% |
| after (batched) | 276, 274, 279 | 2.75, 2.64, 2.52 | 0.47, 0.48, 0.47 | 1.97, 1.92, 1.89 | 4.0 | 67%, 61%, 60% |

Raft messages per read fall by about a third (6.4 to 4.0), and CPU
pressure by about 3 points. Throughput and client read time do not
change: the repetitions overlap. The round itself gets about 0.1 ms
longer (the ranges do not overlap), because a read that arrives just
after a round was sent waits for that round and then its own. With one
terminal there is nothing to batch and both sides match (5.9 messages
per read, 0.12 to 0.13 ms rounds). So on this machine the round's time
is waiting for CPU, and fewer heartbeat messages do not shorten that
wait enough to show. The batched change is not merged; what would
help has to cut CPU per transaction or the number of runnable threads,
not messages.

### Where the CPU goes

`.github/workflows/tpcc-perf.yml` (run 47549805061, on b2dd9dd plus that
workflow) builds with frame pointers and records every CPU of one 4-vCPU
runner with `perf record -a -g` for 40 s of the measured window of the same
32-terminal run (260 tx/s here). The folded stacks and the tpcc report are
in `results/tpcc-profile/perf-47549805061/`, with `perf-summary.json`, which
`scripts/perf_folded_summary.py` computes from the stacks: the shares below
(percent of all samples, idle included).

| Threads | Share of all CPU | Inside it |
| --- | --- | --- |
| idle | 18.5% | |
| shard threads (`rkv-<shard>`) | 28.1% | applying committed commands 11.7%, serving reads 6.1%; `txn::write_records` 10.6% across both |
| compaction (`lsm-compact`) | 15.2% | rewriting the manifest 10.6%, of which serde_json writing into an unbuffered file 6.9% |
| peer senders (`rkv-peer`) | 14.2% | sockets |
| connection readers (`rkv-conn`) | 12.9% | sockets |
| tpcc client | 5.8% | |

Two of these are waste, not work:

- Every compaction rewrites the whole manifest as JSON, and
  `write_manifest_doc` hands serde_json the `File` itself, so the
  serializer's small writes each become a `write` system call. Most of
  the compaction thread's time is those calls, not merging tables.
- `txn::write_records` collects every commit record of a key into a
  vector, newest first, although each caller (`get`, `prewrite`,
  `status`) stops at the first record or the first few. A hot TPC-C row
  (a warehouse or district) gains a record with every transaction that
  writes it, so this cost grows with the run's length.

Each is fixed in its own change and measured with `tpcc-ab.yml` against
this code.

### Reading a key's commit records lazily

`txn::write_records` now returns the scan as an iterator, so `get`,
`prewrite` and `status` read only the records they look at (a unit test
counts them: 1 for the newest version of a key with 300, where the old
code read all 300). Actions run 47556885183 compared it with the profiled
commit (0eab346) on one runner (`tpcc-ab.yml`, reports in
`results/tpcc-profile/ab-47556885183/`):

| 32 terminals (3 reps each) | tx/s | client ms/read | queue | index | serve | CPU pressure |
| --- | --- | --- | --- | --- | --- | --- |
| before (0eab346) | 221, 223, 221 | 3.50, 3.47, 3.45 | 0.59, 0.61, 0.57 | 2.33, 2.36, 2.28 | 0.03 | 85.5%, 85.5%, 85.8% |
| after | 248, 251, 248 | 2.99, 3.13, 3.07 | 0.49, 0.50, 0.50 | 2.04, 2.05, 2.04 | 0.01 | 86.5%, 86.1%, 86.5% |

Throughput rises 12.5% (median of three repetitions each) and the
repetitions do not overlap. The serve step
itself shrinks (0.03 to 0.01 ms), and the shorter queue and ReadIndex
round follow from the CPU the servers no longer spend. This runner was
slower than the one in the profile above (221 against 260 tx/s before the
change, 86% CPU pressure against 65%), which is why each change is
measured against its base on the same runner. With one terminal the two
did not separate (51 and 54 tx/s, 0.43 and 0.42 ms per read, one run
each): a short run does not build up enough history per key to matter.

### Writing the manifest in one call

`write_manifest_doc` now serializes the manifest into a buffer and hands it
to the file in one `write_all`, instead of letting serde_json write each
number and comma into the `File` as its own system call. The bytes on disk
are unchanged (a unit test compares them), and applying a version edit,
the path compaction takes, makes one `write` call (a unit test counts
them; serializing into the file directly made over 3,000). The manifest is
still written to `MANIFEST.tmp`, synced, renamed over `MANIFEST` and the
directory synced; a test opens a database with a torn `MANIFEST.tmp` left
behind (that test passes before this change too: it pins existing
behaviour). Actions run 47623697354 compared it with main
(30fdbee) on one runner (`tpcc-ab.yml`, reports in
`results/tpcc-profile/ab-47623697354/`):

| 32 terminals (3 reps each) | tx/s | CPU pressure |
| --- | --- | --- |
| before (30fdbee) | 293, 295, 287 | 61.6%, 60.6%, 59.2% |
| after | 288, 275, 287 | 58.6%, 55.3%, 55.2% |

No measurable throughput change in three repetitions (median 293 to 287
tx/s, -1.8%; mean -2.7%; within noise: the repetitions overlap, though one
after run, 275, is below every before run). CPU
pressure falls by 3.0, 5.3 and 4.0 points in the three pairs, and the
repetitions do not overlap, though narrowly (the lowest before run is
59.2%, the highest after run 58.6%). With one terminal: 79 and 77 tx/s, 25.1% and
19.1% CPU pressure (one run each). Why removing that much CPU did not move throughput: each of the 32
terminals runs its next transaction as soon as the last one finishes, so
throughput is 32 divided by a transaction's latency, and that latency is
made of read and commit rounds through Raft. The per-read split did not
move: 2.32 to 2.44 ms per read before and 2.34 to 2.44 after, of which the
ReadIndex round is 1.64 to 1.70 ms before and 1.60 to 1.77 after, queueing
0.45 to 0.47 and 0.43 to 0.49, and applying and serving under 0.1 ms on
both sides. Compaction runs on its own thread. The manifest write holds only
the lock that orders version edits (readers take the current version
without it), and a write waits for background work only when level 0 or
the immutable memtables back up past their triggers (the tpcc reports do
not record whether that happened). This runner
was not short of CPU (about 60% pressure, against 86% on the runner of the
lazy-reads comparison), so the compaction CPU was not taking cores from
the shard and transport threads that carry those rounds; removing it left
more idle time, not shorter rounds. Compaction is off the critical path
here. On a runner short of CPU it might not be; that is not measured.

Two `tpcc-perf.yml` profiles show where the CPU went, one of main (run
47626470554) and one of this change (run 47623697446), in
`results/tpcc-profile/perf-<run>/` with `perf-summary.json` computed as
above (percent of all samples). They ran on two different runners (221
tx/s at 86% CPU pressure with an `sda` disk, and 265 tx/s at 58% with an
NVMe disk), so throughput and idle time are not comparable, and neither,
fully, are the shares of code that waits on the disk:

| | main (30fdbee) | this change |
| --- | --- | --- |
| compaction threads (`lsm-compact`) | 21.8% | 9.4% |
| rewriting the manifest | 14.5% | 4.2% |
| serde_json writing into the file | 8.7% | 0.0% |

The part that does not depend on the runner is serde_json writing into
the file: 8.7% to 0. The manifest is still rewritten whole after every
compaction. Of the 4.2% left (`manifest-breakdown.json` beside the change's
profile, computed with `--within`), serializing it is 0.1% and writing it
0.3%; the rest is the file system calls around it: rename 1.6%, sync 1.0%
(the file and the directory), create and open 1.0%. Those depend on the
runner's disk (the journal thread `jbd2` took 3.8% of samples on the main
run's runner and 2.3% on the change's), so part of the drop from 14.5% is
the runner. Appending each change to a manifest
log instead (as LevelDB does) would remove most of the rest. That is not
done.

## Where each transaction type's time goes

The same run's `after` reports (Actions run 47623697354, the commit that
is now main's manifest write; 5 nodes, 10 warehouses, `--no-sync`, one
4-vCPU runner), split by transaction type with
`scripts/tpcc_phase_table.py`. Each row is the client's mean time per
committed transaction, retried attempts included. Repetition 1 of 3 at 32
terminals (288.5 tx/s; the other two, 275.5 and 287.4 tx/s, are in the same
directory, and the shares below are given for all three):

| type | commits | attempts per commit | conflict retries | p50 ms | p99 ms | total ms | timestamps | reads | lock waits | prewrite | commit | rollback | reads per commit | timestamp calls |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| New-Order | 10201 | 1.35 | 3438 | 89.9 | 879.1 | 146.60 | 12.73 | 114.65 | 1.61 | 6.89 | 8.76 | 1.78 | 31.7 | 2.3 |
| Payment | 9821 | 1.21 | 2047 | 22.7 | 269.3 | 39.27 | 12.05 | 10.93 | 1.12 | 6.29 | 7.89 | 0.91 | 3.6 | 2.2 |
| Order-Status | 887 | 1.00 | 0 | 9.6 | 174.6 | 18.93 | 5.44 | 13.48 | 0.00 | 0.00 | 0.00 | 0.00 | 6.2 | 1.0 |
| Delivery | 909 | 1.00 | 4 | 34.9 | 244.4 | 48.62 | 12.66 | 23.42 | 0.12 | 4.04 | 8.32 | 0.02 | 13.7 | 2.0 |
| Stock-Level | 934 | 1.00 | 0 | 410.9 | 1197.1 | 411.89 | 5.18 | 405.59 | 0.86 | 0.00 | 0.00 | 0.00 | 368.6 | 1.0 |

With one terminal (77.5 tx/s, one run), where nothing conflicts and nothing
waits for CPU:

| type | commits | total ms | timestamps | reads | prewrite | commit | reads per commit | timestamp calls |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| New-Order | 2642 | 13.44 | 3.04 | 4.72 | 3.04 | 2.60 | 23.4 | 2.0 |
| Payment | 2529 | 7.69 | 2.94 | 0.83 | 2.04 | 1.86 | 3.0 | 2.0 |
| Order-Status | 261 | 3.41 | 1.28 | 2.11 | 0.00 | 0.00 | 8.7 | 1.0 |
| Delivery | 235 | 10.31 | 3.11 | 2.64 | 2.60 | 1.93 | 14.3 | 2.0 |
| Stock-Level | 223 | 55.35 | 1.35 | 53.77 | 0.00 | 0.00 | 384.1 | 1.0 |

What the tables say, for this configuration (no fsync, a runner short of
CPU at 32 terminals):

- **Reads are 73% of all client time** at 32 terminals (72.6%, 72.9% and
  73.9% in the three repetitions). A transaction sends its reads one
  after another, each a full request with its own ReadIndex round: 31.7
  for a New-Order, 368.6 for a Stock-Level. New-Order alone is 64% of
  client time, and 78% of a New-Order is reads.
- **Timestamps are 11%** (11.6%, 11.2%, 10.5%). Each one is a Raft log
  entry on shard 0: about 1.5 ms with one terminal and 5 ms at 32 (4.8 to
  5.4), against 0.2 ms and 3.7 ms for a read. A read-write transaction takes two (start and commit), so a
  Payment spends more on its two timestamps (12.05 ms) than on its reads
  (10.93 ms).
- **Conflicts cost less than their count suggests.** A New-Order is
  attempted 1.35 times per commit and a Payment 1.21 times: 3,438 and
  2,047 retries of the run's 5,489. They are the district and
  warehouse rows: every New-Order of a district writes its next order id,
  and every Payment writes its warehouse's and district's year-to-date.
  But waiting on another transaction's lock is 1.0% to 1.2% of client
  time, rolling back 1.1% to 1.2% and backing off 0.1%. The larger cost of a conflict is
  the reads its retry repeats: a New-Order reads 31.7 rows per commit at
  32 terminals against 23.4 with one. That cost shrinks with the cost of
  a read.
- Prewrite and commit together are 13%: one or two log rounds each.

So the order of work for this configuration is reads first, then
timestamps, then the conflicts themselves. Fsync is off in every run
above. The laptop's fsync-on result (377 tpmC-equivalent, a New-Order
median of 3 s) has no such split yet, and its order may differ, since
there every timestamp, prewrite and commit also waits for a disk sync
that a read does not.

## Reading in batches

`TxnOp::MultiGet` reads several keys of one shard at one read index and
answers with one result per key. `ShardedClient::txn_get_many` groups keys
by shard and sends one request per shard; a locked key, or a batch its
shard would not answer whole, goes through the single-key path. The TPC-C
driver names the rows a transaction will read and fetches them ahead
(`--single-reads` keeps one request per row, for comparison). TPC-C
semantics and the consistency check are unchanged.

The prediction was written before any run with the change
(`results/tpcc-profile/ab-48075418558/prediction.md`). The measurement is
Actions run 48075418558: before is main at 07c1e45, after is 28a427b; 5
nodes, 10 warehouses, `--no-sync`, one 4-vCPU runner for the five nodes and
the client, 10 s warmup, 60 s measured, three repetitions at 32 terminals
and one with 1 terminal. All eight runs passed the consistency check with
no violations, no unknown outcomes and no transaction given up.

| 32 terminals, three repetitions | before | after | predicted | |
| --- | --- | --- | --- | --- |
| transactions/s | 246.3, 260.2, 260.0 | 447.7, 483.2, 489.2 | 1.8x to 3.0x | 1.86x by medians: inside, at the low end |
| tpmC-equivalent | 6,676, 7,007, 7,044 | 12,033, 12,960, 13,333 | | |
| New-Order read requests per commit | 31.2 | 2.7 | under 4 | met |
| New-Order read ms per commit | 122 to 131 | 21 to 22 | under 15 | missed |
| New-Order attempts per commit | 1.32 to 1.33 | 1.17 | conflict retries per commit under 0.25 | met (0.16; before 0.31 to 0.32) |
| New-Order total ms per commit | 155 to 166 | 60 to 63 | | |
| Stock-Level total ms per commit | 686 to 742 | 40 to 43 | under 40 | missed, just |
| Payment attempts per commit | 1.19 to 1.22 | 1.72 to 1.75 | not predicted | worse |
| Payment conflict retries | 1,512 to 1,815 | 11,686 to 11,870 | not predicted | worse |
| Payment total ms per commit | 40 to 43 | 74 to 81 | not predicted | worse |
| Payment p99 | 164 to 171 ms | 424 to 498 ms | not predicted | worse |

With 1 terminal (one run each): 62.0 to 105.8 transactions/s, 1.71x
against a predicted 1.4x. New-Order fell from 14.8 to 10.0 ms and
Stock-Level from 141.6 to 6.3 ms.

What the runs say:

- **Throughput is 1.86x, and reads are no longer most of the time.** Reads
  were 76% of client time in each before run and are 34% to 36% after.
  Timestamps are now 20%, prewrite 17% to 18% and commit 19%.
- **A read request costs more than before, which is why New-Order's read
  time missed.** A New-Order sends 2.7 read requests where it sent 31.2,
  but each takes about 8 ms against about 4 ms. On the server the ReadIndex
  round is 4.2 to 4.6 ms per request against 2.0 ms, and the wait in the
  queue 1.5 ms against 0.5 ms. The runner is out of CPU in both arms (some
  task was waiting for a CPU 84% to 87% of the time), and the CPU that reads
  gave up went to the writes of 1.86x the transactions.
- **Payment got worse, and this change caused it.** A Payment is attempted
  1.72 to 1.75 times per commit where it was attempted 1.19 to 1.22 times,
  it takes 74 to 81 ms where it took 40 to 43 ms, and its p99 is 2.5 to 3
  times higher. Payment is now half of all client time (50% to 52%; it was
  14% to 15%). The likely mechanism, from the numbers and not from a
  measurement per row: every Payment of a warehouse writes that warehouse's
  year-to-date, and there are 32 terminals on 10 warehouses. Before, a
  terminal spent most of its time reading inside New-Order and Stock-Level
  and about a seventh of it in Payment, so two Payments of one warehouse
  seldom overlapped. After, a terminal spends half its time in Payment. The
  reports do not record which row a conflict was on, so this is not
  confirmed.
- **With one terminal the write phases' mean times rose** (a Payment's
  timestamps, prewrite and commit: 4.85 ms to 7.23 ms in total) while the median
  Payment did not (6.0 to 5.8 ms); p99 rose from 10.7 to 51.6 ms. That is
  one run per arm, and it is not explained.

So the next cost on this configuration is the conflict on the warehouse
and district rows, then timestamps.

## Which rows the conflicts are on

The reports now count each conflict retry under the table of the row that
refused the attempt and under what refused it: a commit newer than the
transaction's snapshot, or another transaction's lock. Actions run
48084101976 ran one commit (c0e2c3f) both ways on one runner, with single
reads and with batched reads; the configuration is the one above.

| 32 terminals, three repetitions | single reads | batched reads |
| --- | --- | --- |
| transactions/s | 468.0, 424.3, 428.0 | 718.5, 697.5, 684.4 |
| Payment conflict retries | 2,855 to 3,013 | 15,254 to 17,095 |
| on the warehouse row | 80.0% to 80.8% | 77.7% to 78.3% |
| on the district row | 19.1% to 19.8% | 21.5% to 22.0% |
| on a customer row | 0.1% to 0.3% | 0.2% to 0.3% |
| refused by a newer commit (the rest by a lock) | 75.6% to 77.9% | 82.4% to 83.1% |
| New-Order conflict retries | 4,207 to 4,578 | 3,532 to 3,738 |
| on the district row | 72.4% to 73.5% | 73.8% to 74.8% |
| on a stock row | 26.5% to 27.6% | 25.2% to 26.2% |
| refused by a newer commit | 96.3% to 96.9% | 85.2% to 86.3% |

- **Payment's conflicts are on the two rows every Payment of a district
  writes**: the warehouse's and the district's year-to-date. Together they
  are 99.7% or more. This confirms the mechanism the section above could
  only argue for. I had predicted at least 80% on the warehouse row alone;
  it is 78% with batched reads.
- **A quarter of New-Order's conflicts are on stock rows**, not the district
  row. I had predicted at least 80% on the district row; it is 74% to 75%.
- **Most refusals are a newer commit, not a lock.** The loser had already
  read a snapshot older than the winner's commit, so waiting at the lock
  could not have saved it; only starting later could.
- This runner was faster than the one in the section above (698 against 483
  transactions/s by medians with batched reads, on the same code path), so
  figures are compared inside a run and not between runs.

## Taking turns on the warehouse and district rows

A Payment that loses to a newer commit has done all its work for nothing,
and the table above says the row is nearly always the warehouse's or the
district's. Row holds (docs/txn-2pc.md, "Row holds") make those
transactions queue instead: before it takes its snapshot, a Payment asks
the shard leader for its warehouse and district rows, and a New-Order for
its district row, and each gives them back after its commit. A hold is
advice kept in the leader's memory. Prewrite still decides, so a lost or
expired hold costs a retry and nothing else. `tpcc --no-row-holds` runs
without them.

Prediction, written before any run with holds (and before the table
above existed):

1. Payment attempts per commit fall from about 1.7 to under 1.10, and
   New-Order's from 1.17 to under 1.08.
2. Transactions/s at 32 terminals: 0.95x to 1.20x. The retries wasted about
   a fifth of client time, but every Payment of a warehouse still follows
   the previous one, so the wait moves into the hold. The hold wait becomes
   the largest phase of a Payment, over 30 ms per commit.
3. Payment p99 falls to under 300 ms. (Less sure.)
4. Under 1% of hold requests wait out their second and go ahead without.
5. With 1 terminal, 3% to 10% fewer transactions/s: two more round trips
   per Payment and New-Order.

Actions run 48091143043 ran one commit both ways on one runner (5 nodes,
10 warehouses, fsync off, batched reads): three repetitions at 32
terminals and one at 1 terminal for each arm. The order at 32 terminals
was none, holds, holds, none, none, holds (three pairs, the arm without
holds first in two of them), then none before holds at 1 terminal.
Results in `results/tpcc-profile/ab-48091143043/`. Its `ab-commits.txt`
names 6e9660a, a commit of the profile branch only: this branch at 5bfd40b
plus changes to two workflow files. The source measured differs from this
branch's by three later changes, none of them measured: `known()` pulled
out as a function in `tpcc.rs`, a holder's repeated request being granted
while others wait (`rowhold.rs`), and the hold's time arithmetic moved into
its own function in `server.rs`, which changes no behaviour. No run reported a
consistency violation, a transaction that gave up, or an unknown outcome.

| 32 terminals, three repetitions | no holds | holds |
| --- | --- | --- |
| transactions/s | 319.2, 361.5, 316.5 | 347.7, 341.8, 338.3 |
| Payment attempts per commit | 1.651 to 1.683 | 1.005 to 1.007 |
| Payment conflict retries | 8,470 to 9,896 | 77 to 101 |
| Payment ms per commit, all phases | 79.1 to 89.7 | 81.9 to 85.7 |
| of which waiting for the hold | 0 | 40.1 to 42.7 |
| of which timestamps, reads, prewrite, commit, rollback | 75.2 to 86.5 | 41.2 to 43.1 |
| Payment p50 / p99, ms | 24 to 25 / 891 to 1,036 | 29 to 31 / 1,021 to 1,141 |
| Payment holds that timed out, per commit | | 0.39% to 0.49% |
| New-Order attempts per commit | 1.159 to 1.172 | 1.051 to 1.055 |
| New-Order conflict retries | 2,081 to 2,275 | 634 to 700 |
| of which on a stock row | 24.3% to 26.7% | 93.4% to 94.3% |
| New-Order ms per commit, all phases | 66.3 to 75.3 | 63.8 to 65.2 |
| of which waiting for the hold | 0 | 9.9 to 11.2 |
| New-Order p99, ms | 738 to 873 | 738 to 881 |

- **The retries are gone and the throughput did not move.** Payment's
  conflict retries fall by 99%, and New-Order's by 70% (what is left is on
  stock rows, which nobody holds). Transactions/s is 1.07x by medians
  (341.8 against 319.2) and the ranges overlap, so it is not a gain.
  Predictions 1, 2 and 4 held.
- **A Payment takes as long as before.** The half of its time that went to
  attempts that lost now goes to waiting for the hold. The work a Payment
  does while it has its rows (timestamps, reads, prewrite, commit) is 41
  to 43 ms on this runner, and the Payments of one warehouse do it one after
  another. That serial section is the limit, with or without holds. What
  holds bought is the CPU the losing attempts used; on this runner that did
  not become throughput.
- **The p99 did not improve** (prediction 3 missed): 1,021 to 1,141 ms
  against 891 to 1,036 ms. A Payment at the back of a warehouse's queue
  waits for every one ahead of it.
- **One terminal** (one run each, so no range): 97.9 transactions/s with
  holds against 91.8 without. A hold costs 0.3 to 0.4 ms per commit. The
  predicted 3% to 10% loss did not show; one run each cannot tell a 7%
  difference from noise.
- This runner was slower than the one in the section above (319 against
  698 transactions/s by medians without holds, same code path).

What would move the limit is a shorter serial section: less time between
a Payment taking its warehouse row and committing. Timestamps are 12 to 13
ms of it here, and the reads 12 to 14 ms.

## The split shards' endless compaction (Dec 8)

With fsync off the laptop ran this workload at 868 tpmC-equivalent in a
40 s run at 16:55Z and 1,084 to 1,111 in 60 s runs at 17:24Z and 17:29Z, and one 4-vCPU
runner ran it at 12,033 to 13,333 in Actions run 48075418558 (at 28a427b,
`results/tpcc-profile/ab-48075418558/`; the before arm of the runner A/B
below, at 7d67f59, ran at 18,776 to 19,962). No sync was asked for, so
the disk should not have mattered, and the laptop has more and faster
cores. One terminal on the laptop managed 156 to 176 with a timestamp call
at 28 ms and a New-Order at 173 ms.

**What the node was doing.** A sample of one node (`sample`, 3 s) showed
four of its five compaction threads working in every sample and the fifth
idle, 20 s after the load and again 140 s after it, with 180 MB of data and
one terminal. Only the 140 s sample is committed
(`samples/warmup150-node1-at140s.sample.txt`). The directory held 23 tables the whole time while the highest
table number passed 600 in a minute: the tables were being rewritten in
place, without rest.

**Why.** After a split, a shard rewrites the files that still hold the
other side's keys, and `straddles()` decided that from a file's smallest
and largest key. The replicated layer keeps its own records in the same
engine under a reserved prefix that sorts below every shard's start but the
first's, and compaction keeps them. So in every shard but the leftmost, a
file with one such record straddled, was rewritten, and straddled again.
Four of a node's five engines here are not the leftmost shard.

**Why it cost 50x on the laptop and was not noticed on Linux.** Each turn
ends by writing the manifest: a temporary file, a sync, a rename and a sync
of the directory. On macOS that sync is `F_FULLFSYNC`, and a full sync of
one file holds up appends to other files on the volume. A probe that
appends 200-byte records to a file while other threads write, sync and
rename a 4 KiB file (`fsync-probe.py`, in the same directory as the
reports; the first row was run at the start and again at the end):

| Other threads | Append mean | Append p50 | Append p99 |
| --- | --- | --- | --- |
| none | 27.3 us, 16.6 us | 8.7 us, 10.5 us | 130 us, 89 us |
| 5, rename only | 18.7 us | 13.4 us | 108 us |
| 5, `fsync` | 20.6 us | 15.5 us | 99 us |
| 1, `F_FULLFSYNC` | 824 us | 28.5 us | 3.9 ms |
| 5, `F_FULLFSYNC` | 3,216 us | 3.5 ms | 8.2 ms |

So with `--no-sync` every Raft log append on the machine still waited
behind 20 compaction threads' full syncs. A Linux `fsync` does not ask the
drive to empty its whole cache, which is the likely reason the runners did
not show the stall (not measured there); they still pay for the wasted CPU
and writes, and the runner A/B below measures what the fix is worth there.

**The fix.** A file's manifest entry records the first and last key outside
the reserved prefix, and `straddles()` reads those (`docs/sharding.md`). A
file with only reserved records never straddles. Files recorded before the
field existed straddle by their whole range, as before, until one rewrite.
`tests/split_reserved_keys.rs` checks that such a shard comes to rest, that
the other side's keys are still dropped, that it stays at rest after a
restart and that a second split still cleans the files the first one
settled.

**Laptop, before and after.** Before is main at 7d67f59, after is 834deca;
5 nodes, 10 warehouses, seed 1, 10 s warmup; 60 s measured with 32
terminals and 30 s with 1 (`results/tpcc/2026-12-08-laptop-compaction/`).
These are diagnostic runs, not a benchmark slot: one or two runs per cell,
the one-minute load between 2.9 and 16.4 (other sessions' work, and this
workload itself once it runs unhindered), and the laptop was on battery for
all but the last two. They are here because the effect is far larger than
anything those conditions do. All 12 runs passed the consistency check with
no violation, no unknown outcome, no workload error and no transaction
given up.

| fsync | terminals | tpmC-equivalent, before | after | New-Order p50 ms, before | after | ms per timestamp call, before | after | ReadIndex round ms, before | after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| off | 1 | 176 | 24,972 | 172.9 | 0.9 | 27.5 | 0.1 | 2.30 | 0.05 |
| off | 32 | 1,111, 1,084 | 54,103, 56,849 | 795.6, 802.8 | 5.4, 5.1 | 149.0, 146.4 | 0.9, 0.9 | 43.27, 45.58 | 0.75, 0.81 |
| on | 1 | 104 | 448 | 220.0 | 62.3 | 43.1 | 11.4 | 3.51 | 1.13 |
| on | 32 | 580, 368 | 669, 626 | 1,168.4, 1,910.8 | 1,008.1, 1,130.5 | 214.5, 376.7 | 193.3, 210.2 | 94.96, 140.55 | 76.61, 87.11 |

- **fsync off: 176 to 24,972 with one terminal and 1,084 to 1,111 against
  54,103 to 56,849 with 32**, about 140x and 50x. A New-Order's median fell
  from 173 ms to 0.9 ms and from about 800 ms to about 5 ms. In the sample
  taken 25 s into each 32-terminal run the compaction threads were working
  in 80.0% of samples before and in none after (`compact-busy.py`).
- **fsync on: 104 to 448 with one terminal (4.3x), and 368 to 580 against
  626 to 669 with 32.** The two arms' runs at 32 terminals do not overlap,
  with two runs each on a loaded machine: the direction is likely and the
  size is not established.
- **With fsync on the next cost is the logs' own full syncs, and 32
  terminals get little more done than one.** After the fix one terminal
  commits 448 a minute and 32 terminals 626 to 669. A timestamp call takes
  11 ms with one terminal and 193 to 210 ms with 32, and a ReadIndex round,
  which writes nothing, 1.1 ms and 77 to 87 ms. The probe above says this
  disk completes 228 to 274 full syncs a second in total, whether one
  thread asks or five. Five nodes' shard logs share them, and each call waits its
  turn.

The Dec 4 laptop results above (356 to 418) were measured with this
compaction running. With fsync on it was one cost among several. The
read-path and batching conclusions were drawn on runners, where the
comparison is in the next paragraph.

**On a runner.** Actions run 48116440260 compared the same two commits on
one 4-vCPU runner (`tpcc-ab.yml`'s steps, fsync off, 60 s measured after a
10 s warmup, the two builds alternating; reports and the run's own lines in
`results/tpcc-profile/ab-48116440260/`). The prediction
(`results/tpcc/2026-12-08-laptop-compaction/prediction.md`) was a gain of
15% to 100% at 32 terminals with the ranges apart, and 10% or more with one.
Its header says it was written at 17:17Z, when the run was dispatched, but
it was committed with the results, after every run (e2095c0), so the
repository cannot show that it came first.

| terminals (reps) | tpmC-equivalent, before | after | New-Order p50 ms, before | after | ReadIndex round ms, before | after | CPU pressure, before | after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 32 (3 each) | 19,962, 19,561, 18,776 | 38,156, 38,197, 37,118 | 19.3, 19.3, 19.8 | 11.6, 11.8, 11.7 | 2.43, 2.38, 2.37 | 1.23, 1.32, 1.27 | 54.6%, 51.5%, 50.6% | 82.0%, 85.3%, 82.4% |
| 1 (1 each) | 5,297 | 17,740 | 2.7 | 1.6 | 0.23 | 0.08 | 13.5% | 8.2% |

At 32 terminals the median rises from 19,561 to 38,156, 95%, and the
slowest run after is 1.86 times the fastest before. That is inside the
predicted range, near its top. One terminal gains 3.3x in one run each. All
eight runs passed the consistency check with no violation, no unknown
outcome, no workload error and no transaction given up. Before, a run wrote
up to table 4,380 to 4,622 at 32 terminals (6,973 at one) and left 31 to 37
files at 32 terminals (26 at one); after, it reached table 35 and left 36
to 40 files at 32 terminals (table 27 and 41 files at one). The work
directory after is larger (1,442 to 1,486 MB against 949 to 965), likely
because twice as many transactions wrote into it (not measured
separately). CPU pressure rises from about
52% to about 83% and the ReadIndex round halves: before, the servers were
waiting rather than computing. Which resource the compaction took from them
here, the disk's syncs or the CPU, these runs do not separate. Each run
waited for the one-minute load to fall under 2, for at most 120 s: three
of the eight hit that cap and the others waited 35 to 115 s. The runs
started at a one-minute load of 1.9 to 3.2, the previous run's cluster
winding down; the arms alternate, so both saw it.

So the fix is not only a laptop fix: where a sync is cheap the endless
compaction cost half of TPC-C's throughput on four vCPUs. The check has
been in the code since sharding arrived (Dec 3), so the earlier runner
comparisons in this document ran with it on both sides. Their absolute
numbers are lower than today's; whether each relative gain would be the
same without it is not measured.

## A leader's appends before its own fsync (Dec 10)

Before, a leader synced its log and then sent the new entries, so every
commit round, timestamps included, waited for the leader's fsync and
then a follower's. Now (`raft::Ready::take_early_messages`, Raft thesis
section 10.2.1) a leader sends its appends and heartbeats first and
counts its own copy toward commit only after its write, in `advance`.
The core simulator crashes nodes between a Ready's early messages and
its write; a planted bug that sends acknowledgements early too is caught
there (`tests/raft_sim.rs`).

Measured with fsync on, against predictions pushed before each run
(`results/tpcc/2026-12-09-runner-fsync/outcome-parallel-append.md`):

- **On a runner** (Actions run 48471892388): no gain beyond noise.
  32 terminals 21,848 against 20,759 on the medians, ranges overlapping;
  1 terminal 4,858 against 4,309. That disk's fsync takes about 0.26 ms,
  so there is little to overlap. Three of four predictions were wrong.
- **On the laptop** (loaded, on battery; not a benchmark slot): no gain
  at 1 terminal (270 and 300 against 272 and 278), and about 30% at 32
  terminals (740 and 769 against 577 and 583). Both predictions were
  wrong, in opposite directions, and neither result is explained.

The change stays because it costs nothing measured and removes no
safety check; its throughput claim is limited to the above.


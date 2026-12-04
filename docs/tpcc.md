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

The bottleneck is not profiled yet. The retries show that contention
exists on rows every terminal of a warehouse writes (a district's next
order id, a warehouse's year-to-date); how much of the latency it
explains is not measured. The latencies also include each commit's Raft
round trips and fsyncs on one laptop's disk.

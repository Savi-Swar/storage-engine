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

Not measured yet. The Dec 4 run failed during cluster setup when a learner
added by the rebalance never caught up (node logs in
`results/tpcc/failed-2026-12-04/`). The suspected cause is a Raft liveness
gap: a leader that sends a snapshot waits for its acknowledgement and
nothing retries a lost snapshot. A fix with a test is on its own branch.

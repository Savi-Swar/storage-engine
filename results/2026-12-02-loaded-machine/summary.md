Machine: Apple M4, 10 cores, 16 GiB RAM, macOS 27.2.1, rustc 1.100.1 (20ddd0171 2026-11-25).
1,000,000 records x 1000 B values, 1,000,000 operations per workload, 8 client threads, `sync=false`, compression off, 64 MiB memtable, 256 MiB block cache, both engines. Median of 3 runs from a fresh load each; noise floor (largest RocksDB run-to-run throughput spread) **436.7%**.

| Workload | Engine | Throughput (ops/s) | p50 (us) | p99 (us) | p99.9 (us) | Space amp | Write amp | vs RocksDB |
|---|---|---|---|---|---|---|---|---|
| A 50/50 read/update | lsm | 111k (±62%) | 13 | 1504 | 2378 | 1.25 | 4.11 | within noise (1.07x) |
|  | rocksdb | 119k (±47%) | 24 | 998 | 2140 | 1.20 | 3.37 | reference |
| B 95/5 read/update | lsm | 314k (±47%) | 3 | 243 | 1722 | 1.08 | 4.02 | within noise (1.18x) |
|  | rocksdb | 369k (±45%) | 3 | 206 | 1544 | 1.07 | 3.80 | reference |
| C read-only | lsm | 471k (±150%) | 5 | 206 | 1695 | 1.03 | 4.17 | within noise (0.79x) |
|  | rocksdb | 373k (±437%) | 3 | 233 | 1588 | 1.02 | 3.94 | reference |
| D 95/5 read/insert (latest) | lsm | 669k (±117%) | 2 | 170 | 1248 | 1.03 | 3.95 | within noise (0.49x) |
|  | rocksdb | 328k (±281%) | 3 | 222 | 1587 | 1.02 | 3.80 | reference |
| E 95/5 scan/insert | lsm | 44k (±81%) | 70 | 3056 | 9249 | 1.03 | 4.02 | within noise (0.51x) |
|  | rocksdb | 22k (±235%) | 114 | 3942 | 10371 | 1.02 | 3.80 | reference |
| F 50/50 read/RMW | lsm | 125k (±60%) | 11 | 1399 | 2014 | 1.25 | 4.16 | within noise (0.68x) |
|  | rocksdb | 85k (±94%) | 22 | 1718 | 2310 | 1.20 | 3.38 | reference |

Roadmap target checks (same machine, same build):

| Check | Engine | Result | | |
|---|---|---|---|---|
| Load 1,000,000 x 1000 B, 8 threads | lsm | 52k writes/s | p99 649 us | write amp 2.75 |
| Load 1,000,000 x 100 B, 8 threads | lsm | 136k writes/s | p99 231 us | write amp 2.08 |
| Full scan of 1,000,000 rows | lsm | 664 ms best of 3 | 692 ms median | |
| Load 1,000,000 x 1000 B, 8 threads | rocksdb | 114k writes/s | p99 158 us | write amp 3.26 |
| Load 1,000,000 x 100 B, 8 threads | rocksdb | 189k writes/s | p99 124 us | write amp 2.00 |
| Full scan of 1,000,000 rows | rocksdb | 919 ms best of 3 | 1020 ms median | |

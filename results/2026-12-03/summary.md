Machine: Apple M4, 10 cores, 16 GiB RAM, macOS 27.2.1, rustc 1.100.1 (20ddd0171 2026-11-25).
1,000,000 records x 1000 B values, 1,000,000 operations per workload, 8 client threads, `sync=false`, compression off, 64 MiB memtable, 256 MiB block cache, both engines. Median of 3 runs from a fresh load each; noise floor (largest RocksDB run-to-run throughput spread) **54.6%**.

| Workload | Engine | Throughput (ops/s) | p50 (us) | p99 (us) | p99.9 (us) | Space amp | Write amp | vs RocksDB |
|---|---|---|---|---|---|---|---|---|
| A 50/50 read/update | lsm | 253k (±62%) | 9 | 93 | 440 | 1.25 | 4.11 | within noise (1.23x) |
|  | rocksdb | 311k (±15%) | 14 | 105 | 196 | 1.20 | 3.37 | reference |
| B 95/5 read/update | lsm | 1752k (±19%) | 2 | 51 | 103 | 1.08 | 4.02 | within noise (1.00x) |
|  | rocksdb | 1743k (±19%) | 2 | 29 | 111 | 1.07 | 3.80 | reference |
| C read-only | lsm | 1700k (±23%) | 4 | 15 | 53 | 1.03 | 4.17 | within noise (1.28x) |
|  | rocksdb | 2175k (±1%) | 3 | 11 | 29 | 1.02 | 3.94 | reference |
| D 95/5 read/insert (latest) | lsm | 2029k (±5%) | 1 | 51 | 98 | 1.03 | 4.02 | within noise (0.89x) |
|  | rocksdb | 1810k (±26%) | 2 | 47 | 108 | 1.02 | 3.80 | reference |
| E 95/5 scan/insert | lsm | 154k (±20%) | 39 | 195 | 545 | 1.03 | 4.02 | within noise (1.01x) |
|  | rocksdb | 155k (±10%) | 39 | 194 | 238 | 1.02 | 3.80 | reference |
| F 50/50 read/RMW | lsm | 342k (±18%) | 9 | 108 | 407 | 1.25 | 4.16 | within noise (1.00x) |
|  | rocksdb | 344k (±55%) | 14 | 108 | 184 | 1.20 | 3.37 | reference |

Roadmap target checks (same machine, same build):

| Check | Engine | Result | | |
|---|---|---|---|---|
| Load 1,000,000 x 1000 B, 8 threads | lsm | 228k writes/s | p99 88 us | write amp 3.40 |
| Load 1,000,000 x 100 B, 8 threads | lsm | 326k writes/s | p99 84 us | write amp 2.08 |
| Full scan of 1,000,000 rows | lsm | 438 ms best of 3 | 442 ms median | |
| Load 1,000,000 x 1000 B, 8 threads | rocksdb | 285k writes/s | p99 91 us | write amp 3.27 |
| Load 1,000,000 x 100 B, 8 threads | rocksdb | 476k writes/s | p99 33 us | write amp 2.00 |
| Full scan of 1,000,000 rows | rocksdb | 470 ms best of 3 | 479 ms median | |

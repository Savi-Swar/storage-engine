Machine: Apple M4, 10 cores, 16 GiB RAM, macOS 27.2.1, rustc 1.100.1 (20ddd0171 2026-11-25).
1,000,000 records x 1000 B values, 1,000,000 operations per workload, 8 client threads, `sync=false`, compression off, 64 MiB memtable, 256 MiB block cache, both engines. Median of 3 runs from a fresh load each; noise floor (largest RocksDB run-to-run throughput spread) **308.8%**.

| Workload | Engine | Throughput (ops/s) | p50 (us) | p99 (us) | p99.9 (us) | Space amp | Write amp | vs RocksDB |
|---|---|---|---|---|---|---|---|---|
| A 50/50 read/update | lsm | 131k (±45%) | 10 | 1386 | 2001 | 1.25 | 4.11 | within noise (1.25x) |
|  | rocksdb | 165k (±30%) | 10 | 833 | 1790 | 1.20 | 3.37 | reference |
| B 95/5 read/update | lsm | 641k (±41%) | 2 | 168 | 576 | 1.08 | 4.02 | within noise (1.06x) |
|  | rocksdb | 681k (±81%) | 3 | 150 | 380 | 1.07 | 3.80 | reference |
| C read-only | lsm | 768k (±106%) | 4 | 148 | 261 | 1.03 | 4.23 | within noise (0.52x) |
|  | rocksdb | 399k (±309%) | 4 | 169 | 1839 | 1.02 | 3.94 | reference |
| D 95/5 read/insert (latest) | lsm | 1078k (±63%) | 2 | 92 | 350 | 1.03 | 4.02 | within noise (0.87x) |
|  | rocksdb | 938k (±105%) | 3 | 90 | 216 | 1.02 | 3.80 | reference |
| E 95/5 scan/insert | lsm | 87k (±52%) | 59 | 511 | 1697 | 1.03 | 4.02 | within noise (1.19x) |
|  | rocksdb | 103k (±57%) | 59 | 284 | 667 | 1.02 | 3.80 | reference |
| F 50/50 read/RMW | lsm | 91k (±74%) | 10 | 1613 | 2277 | 1.23 | 4.29 | within noise (1.80x) |
|  | rocksdb | 164k (±26%) | 14 | 432 | 1711 | 1.20 | 3.37 | reference |

Roadmap target checks (same machine, same build):

| Check | Engine | Result | | |
|---|---|---|---|---|
| Load 1,000,000 x 1000 B, 8 threads | lsm | 112k writes/s | p99 147 us | write amp 3.40 |
| Load 1,000,000 x 100 B, 8 threads | lsm | 238k writes/s | p99 109 us | write amp 2.08 |
| Full scan of 1,000,000 rows | lsm | 742 ms best of 3 | 880 ms median | |
| Load 1,000,000 x 1000 B, 8 threads | rocksdb | 128k writes/s | p99 187 us | write amp 3.26 |
| Load 1,000,000 x 100 B, 8 threads | rocksdb | 195k writes/s | p99 144 us | write amp 2.00 |
| Full scan of 1,000,000 rows | rocksdb | 682 ms best of 3 | 765 ms median | |

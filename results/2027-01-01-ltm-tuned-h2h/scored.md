Ours is `l1n`, tuned RocksDB is `t3`. Ratios are ours over RocksDB's, rounded down; floors are rounded up.

| job | CPU | load, ours first / tuned first | floor | settled | floor | over matched | own memory |
|---|---|---|---|---|---|---|---|
| F100 1 | Intel(R) Xeon(R) 6975P-C | 2.01x / 2.04x | 3.1% | 1.06x / 1.07x | 2.7% | 3.75x | 907 MiB |
| F100 2 | INTEL(R) XEON(R) PLATINUM 8573C | 2.32x / 2.34x | 3.6% | 1.10x / 1.22x | 20.2% | 7.24x | 984 MiB |
| F100 3 | AMD EPYC 7763 64-Core Processor | 3.47x / 3.43x | 3.8% | 2.33x / 2.32x | 2.4% | 4.13x | 863 MiB |
| F100 4 | AMD EPYC 9V45 96-Core Processor | 2.03x / 1.98x | 11.3% | 1.03x / 1.04x | 32.2% | 6.20x | 924 MiB |
| F100 5 | AMD EPYC 9V74 80-Core Processor | 2.90x / 2.78x | 6.5% | 1.66x / 1.51x | 16.8% | 6.87x | 929 MiB |
| F1000 1 | INTEL(R) XEON(R) PLATINUM 8573C | 2.00x / 1.99x | 14.3% | 1.09x / 1.22x | 14.1% |  | 770 MiB |

| claim | probability | result |
|---|---|---|
| P | 35% | held |
| S1 | 30% | held |
| S2 | 10% | held |
| S3 | 35% | missed |
| S4 | 60% | held |
| S5 | 50% | held |
| M | 75% | held |

F100 CPU models: AMD EPYC 7763 64-Core Processor, AMD EPYC 9V45 96-Core Processor, AMD EPYC 9V74 80-Core Processor, INTEL(R) XEON(R) PLATINUM 8573C, Intel(R) Xeon(R) 6975P-C.
S4 compares with one matched run a job, which has no noise floor.

Time writers were held up, by each engine's own counters over the whole run. This engine counts full stops only, not its 1 ms slowdowns.

| job | run | held up |
|---|---|---|
| F100 1 | r1-l1n | 0.7 s, stops 64 |
| F100 1 | r1-t3 | 0.0 s |
| F100 1 | r2-t3 | 0.0 s |
| F100 1 | r2-l1n | 0.4 s, stops 40 |
| F100 1 | r3-m | 175.8 s, l0-file-count-limit-delays 27 |
| F100 1 | r4-t3 | 0.0 s |
| F100 1 | r4-l1n | 0.1 s, stops 6 |
| F100 1 | r5-l1n | 0.5 s, stops 42 |
| F100 1 | r5-t3 | 0.0 s |
| F100 2 | r1-l1n | 2.8 s, stops 276 |
| F100 2 | r1-t3 | 0.0 s |
| F100 2 | r2-t3 | 0.0 s |
| F100 2 | r2-l1n | 1.2 s, stops 114 |
| F100 2 | r3-m | 672.9 s, l0-file-count-limit-delays 78 |
| F100 2 | r4-t3 | 0.0 s |
| F100 2 | r4-l1n | 1.5 s, stops 142 |
| F100 2 | r5-l1n | 0.8 s, stops 75 |
| F100 2 | r5-t3 | 0.0 s |
| F100 3 | r1-l1n | 0.0 s |
| F100 3 | r1-t3 | 0.0 s |
| F100 3 | r2-t3 | 0.0 s |
| F100 3 | r2-l1n | 0.0 s |
| F100 3 | r3-m | 0.0 s |
| F100 3 | r4-t3 | 0.0 s |
| F100 3 | r4-l1n | 0.0 s |
| F100 3 | r5-l1n | 0.0 s |
| F100 3 | r5-t3 | 0.0 s |
| F100 4 | r1-l1n | 20.1 s, stops 1996 |
| F100 4 | r1-t3 | 3.4 s, l0-file-count-limit-delays 11 |
| F100 4 | r2-t3 | 0.1 s, l0-file-count-limit-delays 1 |
| F100 4 | r2-l1n | 5.0 s, stops 494 |
| F100 4 | r3-m | 383.7 s, l0-file-count-limit-delays 67 |
| F100 4 | r4-t3 | 3.3 s, l0-file-count-limit-delays 7 |
| F100 4 | r4-l1n | 5.5 s, stops 547 |
| F100 4 | r5-l1n | 5.9 s, stops 586 |
| F100 4 | r5-t3 | 0.0 s |
| F100 5 | r1-l1n | 22.4 s, stops 2222 |
| F100 5 | r1-t3 | 1.6 s, l0-file-count-limit-delays 8 |
| F100 5 | r2-t3 | 0.2 s, l0-file-count-limit-delays 5 |
| F100 5 | r2-l1n | 21.2 s, stops 2103 |
| F100 5 | r3-m | 434.1 s, l0-file-count-limit-delays 40 |
| F100 5 | r4-t3 | 0.5 s, l0-file-count-limit-delays 2 |
| F100 5 | r4-l1n | 14.9 s, stops 1473 |
| F100 5 | r5-l1n | 15.8 s, stops 1566 |
| F100 5 | r5-t3 | 0.0 s |
| F1000 1 | r1-l1n | 64.3 s, stops 6386 |
| F1000 1 | r1-t3 | 70.2 s, l0-file-count-limit-delays 48, memtable-limit-delays 17 |
| F1000 1 | r2-t3 | 75.9 s, l0-file-count-limit-delays 52, memtable-limit-delays 17 |
| F1000 1 | r2-l1n | 61.5 s, stops 6111 |
| F1000 1 | r3-t3 | 47.1 s, l0-file-count-limit-delays 45, memtable-limit-delays 8 |
| F1000 1 | r3-l1n | 53.0 s, stops 5261 |
| F1000 1 | r4-l1n | 52.7 s, stops 5236 |
| F1000 1 | r4-t3 | 56.9 s, l0-file-count-limit-delays 46, memtable-limit-delays 13 |

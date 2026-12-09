# TPC-C on the laptop: the split shards' endless compaction (Dec 8)

Evidence for `docs/tpcc.md`, "The split shards' endless compaction".
Diagnostic runs, not a benchmark slot: the machine was loaded by other
sessions' work and on battery for most runs (each `*.steps.txt` records the
load and power source per run).

| Files | What |
| --- | --- |
| `before-oracle-t32.json`, `before-oracle-t1-warmup5.json`, `t32.sh`, `t32.steps.txt` | First look: main's build at 32 and 1 terminals, fsync off. |
| `before-oracle-t1-warmup150.json`, `warmup150.sh`, `warmup150.steps.txt` | 1 terminal after a 150 s warmup: no better, and the directory size and table count over time. |
| `samples/warmup150-node1-at140s.sample.txt` | One node 140 s in: four of five compaction threads working. |
| `fsync-probe.py`, `fsync-probe.txt` | Appends to one file while other threads sync and rename another. |
| `nosync/`, `nosync.sh`, `nosync.steps.txt`, `samples/nosync-*.sample.txt` | Before (7d67f59) and after (834deca), fsync off, with a sample of one node 25 s into each 32-terminal run. |
| `fsync/`, `fsync.sh`, `fsync.steps.txt` | The same with fsync on. |
| `compact-busy.py` | Share of samples in which a node's compaction threads were working. |

The table in the doc is printed from `nosync/` and `fsync/`.

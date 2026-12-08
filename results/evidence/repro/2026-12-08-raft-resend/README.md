# The leader sent a slow follower its log once per heartbeat reply

Evidence for the paragraph in `docs/raft.md` ("What the tests found").

Both runs are the soak harness with only the stall fault, 3 minutes, seed 11
(`probe-stall.sh`), on a GitHub Linux runner, one run each, on different
runners. They come from try-only builds that add counters to the node's
status line (`inbox_kb`, `append_mb_in`), so the status lines here have
fields that no build on main prints.

| | before | after |
| --- | --- | --- |
| Run | try 48111245683 | try 48115332500 |
| Commit | d719981 (main without the fix, plus the probe) | 3abc4ef (the same tree plus the first version of the fix) |
| Stalls, longest | 11, 13.7 s | 11, 13.7 s |
| Appends received per node, MB | 1,493 / 1,846 / 2,919 | 156 / 154 / 161 |
| Largest unread inbox, kB | 931,582 | 4,361 |
| Largest resident size around a stall, kB | 920,332 | 155,256 |
| Largest resident size at a minute mark, kB | 891,876 | 156,912 |
| Client writes in 180 s | 398,518 | 342,076 |
| Soak verdict | pass | pass |

`python3 -I summary.py before after` prints these from the files. The write
counts are one run each on different runners: not a throughput comparison.

Files per run: `faults.jsonl` (each stall, with the node's resident size
before and after), `soak.out` (the harness's minute lines and verdict),
`n<N>.status.txt` (each node's status line, once a second).

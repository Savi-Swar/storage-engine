# Clock skew under fault injection: prediction

Written on 2026-12-09, before any of the code or runs below exist. It is
committed first so the results can be read against it.

## What changes

The real-process harness (`jepsen`) injects kills, pauses, partitions and
disk stalls. The roadmap's fault list also has clock skew. Until now only
the deterministic simulator skewed clocks, by at most ±0.5 s.

- **The fault.** A new `skew` nemesis steps one node's wall clock forward
  or back by up to ±10 minutes, through the chaos endpoint. The offset
  lives in `rt::system_time()`. A node killed while skewed restarts with
  the same offset (`rkv --clock-skew-ms`), because a real host's clock
  survives a process restart.
- **What it leaves alone.** The monotonic clock (`rt::now()`) is not
  skewed. Raft's election and heartbeat timers run on it, and reads go
  through ReadIndex, not leases. A pause already shows a node a large jump
  in monotonic time.

The wall clock reaches three places:

1. the timestamp oracle, `tso_alloc`: `max(last + 1, leader's ms)`;
2. lock TTLs, which are wall milliseconds in the timestamp's high bits;
3. the first request id of each process incarnation, `initial_req_id()`:
   wall-clock nanoseconds.

## Predictions

1. **The current code can break.** A step back larger than the
   previous incarnation's lifetime, followed by a kill and restart of that
   node, can start the new incarnation's request ids inside the old one's
   range. `initial_req_id` says as much in its own comment. A leftover
   ReadIndex answer or forwarded proposal addressed to the old process can
   then answer a new request. In linear mode that is a stale read, so not
   linearizable. In transaction mode it is a stale timestamp, the SI break
   the 50 h campaign found on Dec 4.
2. **A targeted test fails before the fix and passes after it.** The test
   steps the clock back and restarts, either in the simulator, where skew
   can now exceed an incarnation's lifetime, or as a unit test of the id
   seed. Before the fix, ids overlap on every trial.
3. **Under the random nemesis, overlap is rare.** It needs three things
   together: a backward step bigger than the incarnation's age, a kill of
   that node, and a leftover message arriving in the window. In a 10 h
   linear campaign with `skew` added to the mix, I expect between 0 and a
   few anomalous chunks before the fix. This is the weakest prediction,
   because it may well be 0. The targeted test in 2 is the real evidence.
4. **The fix:** each incarnation takes its id range from a counter
   persisted in the node's data directory and fsynced before the node
   serves, instead of from the wall clock. After it, ids never overlap
   whatever the clock does.
5. **After the fix, in linear mode:** 10 h on current main with
   `kill,pause,partition,stall,skew` gives 0 anomalous chunks, 0 failed or
   undecided chunks, 0 dead jobs. The previous 10 h campaign was clean, but
   it ran on code 55 Raft and replication commits older (eade949,
   Dec 4).
6. **After the fix, in transaction mode:** forward steps make lock TTLs
   look expired early, so readers roll back live transactions' locks more
   often. That costs aborts and retries, not correctness, because commit
   checks the primary lock. Expect 0 SI violations, and a higher abort or
   lock-resolution count than an unskewed control run at the same commit.
   The difference will be reported, not assumed.
7. **Negative control:** a linear campaign adds one chunk on a build that
   seeds request ids from the skewed wall clock again
   (`RKV_BREAK=wall-clock-req-ids`). With large backward steps and
   restarts forced, it must come out not linearizable, or the campaign
   fails. This shows the campaign catches the class of bug the fix closes.

## How it will be measured

- **Campaigns** use `campaign.yml` on GitHub's runners, since no long
  local load is run during the day. The summary and chunk list are
  committed under `results/evidence/campaigns/`, as before.
- **Code** goes through review on its exact head and green CI, macOS
  included, before any campaign runs on main.

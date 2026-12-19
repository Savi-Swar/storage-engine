# Prediction: a follower that lags a merge regresses a fetched client's map (P1)

Written 2026-12-19 before the test exists, on main a4fd882. Frozen once pushed: corrections go in the outcome.

## Why ask
Epochs on data requests (docs/sharding.md, "Not built") are not a safety fix: a shard checks every key against its replicated bounds, and since PR 125 it checks a read's key again when serving it. This asks whether a stale descriptor in a reply can still cost a client its routing.

## Setup (tests/meta_client.rs, one new test)
1. Three data nodes and a meta group. Split at `k050`: shard 0 holds `[.., k050)`, shard 1 holds `[k050, ..)`. Load keys `k000` to `k099`.
2. Shard 0's leadership moves off node 1.
3. Node 1's replica of shard 0 holds its apply (`hold_apply`).
4. The admin merges shard 1 into shard 0. Two replicas of shard 0 apply it, and the meta map becomes one shard `[.., ..)`, epoch 5.
5. A new client connects. It fetches the epoch-5 map and starts at node 1, the first address. A read on a follower is admitted against that follower's applied bounds, here `[.., k050)`.

## What happens in the code as read
- `Get(k075)` at node 1 is outside node 1's applied bounds, so the reply is `WrongShard { shard 0, [.., k050) }`.
- The client applies that descriptor because its map lists shard 0 with another range (`learn`, client.rs). That opens a hole at `[k050, ..)`.
- The fetch this triggers returns epoch 5 again, which is not above the client's epoch, so it is not adopted.

## Predictions
1. **The map regresses.** After that `Get`, `client.map()` lists shard 0 as `[.., k050)` while node 1 holds. Confidence high.
2. **The `Get` fails while node 1 holds.** With `timeout` 10 s, `Get(k075)` returns an error, not the value. Confidence moderate: the hole routing (`route` asks the nearest shard to the left) may reach another replica of shard 0 by rotation. If it does, the read succeeds and only round trips are lost.
3. **A scan across the hole fails.** `Scan(k000, "")` from the same client returns an error while node 1 holds ("key not covered by the shard map", the known hole bug). Confidence moderate, for the same reason.
4. **It recovers.** After node 1's apply is released, `Get(k075)` returns `v75` within 10 s. Confidence high.

If prediction 1 does not hold, P1 shows no stale-descriptor problem, and PR 4 is not built.

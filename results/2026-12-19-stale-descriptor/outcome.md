# Outcome: a follower that lags a merge regresses a fetched client's map (P1)

The prediction is [prediction.md](prediction.md), pushed at 3d82812 before the test existed.

## Run
- Test: `p1_a_follower_lagging_a_merge_and_a_fetched_clients_map` (tests/meta_client.rs at 813b804, an observation test).
- Where: 3 runs on Linux (ubuntu-24.04), offload run [50533290139](https://github.com/Savi-Swar/offload/actions/runs/50533290139), rc 0.
- Client `timeout` 10 s; `probe` equal to the timeout (the file's `connect` helper).
- All 3 runs gave the same result.

## Against the predictions
1. **The map regresses: held, and worse than predicted.** After the `Get`, the client's map was `[(0, .., k050), (1, k050, ..)]`. It did not just narrow shard 0. It brought back shard 1, the shard the merge had retired.
   - Prediction.md expected the reply to describe shard 0's own narrow range.
   - Instead, node 1, still holding the pre-merge state, had been the split's parent. `wrong_shard` names its old child for a key past its own end, so the reply was `WrongShard { shard 1, [k050, ..) }`, and the client learned a shard that no longer exists.
   - The fetch this triggered returned epoch 5, not above the client's epoch 5, so it was not adopted.
2. **The `Get` fails while node 1 holds: held.** `Get(k075)` returned `Unavailable(".. Connection refused")` after 10.12 s in each run. Shard 1's address answers nothing.
3. **A scan across the hole fails: held, with a different error.** `Scan(k000, "")` returned `unavailable: .. timed out` after 10.31 s, not "key not covered by the shard map". The client had no hole: it routed to the resurrected shard 1.
4. **It recovers: held, but not within 10 s.** After node 1's apply was released, `Get(k075)` returned `v75` in 10.13 s, 10.13 s and 10.13 s. Prediction.md said within 10 s, so strictly this is a miss by about 0.13 s. The client first spent its timeout on the dead shard.

## What it means
A client that has already fetched the newer map can be talked back into a retired shard by one replica that lags a merge. While that replica lags, every request for the absorbed range fails after the full timeout. That is liveness only: no wrong value was returned. But it is user-visible, and it lasts until the replica catches up or the map's epoch rises. The client has no reason to fetch again otherwise.

## Fix
The cheapest fix, client only, no wire change, is on this branch: a `WrongShard` naming a shard the client knows was retired is refused, and the answering shard is asked at its next replica.
- "Knows was retired" means an id below the `next_id` of the last map the client fetched from the meta group, not listed there, and not a pending split's new shard. Shard ids are never reused.
- A first version judged by the client's edited map. It refused a live shard the client had not heard of yet: the rebalance test `a_client_two_splits_behind_reads_every_row` failed on offload run 50534662499. The rule was corrected to read the last whole map instead.
- In review that was still too wide. A client built from a map file counted the file as whole, but `rkv --map` saves the client's hint-edited map back to the file. A client built from such a file refused live shard 1 for good: the verifier's reproduction, now `tests/rebalance.rs` `a_saved_hint_edited_map_file_still_reads_every_row`. Only a map fetched from the meta group counts now.
- After the fix, the regression test `a_follower_lagging_a_merge_does_not_bring_back_the_merged_away_shard` (the P1 test with assertions) passed 5 of 5 on offload run [50539837387](https://github.com/Savi-Swar/offload/actions/runs/50539837387). `Get(k075)` took 2 to 10 ms while node 1 held, the scan returned 100 rows, and the map stayed `[(0, .., ..)]`.
- A client connected before the merge fetched the merged map after its 1 s probe and refused shard 1 once: about 1.12 s, in every run.
- Full suite on that run: 489 passed, 0 failed.
- Hand mutants, all killed:
  - no refusal;
  - refusal without asking the next replica;
  - the first rule;
  - the pending split's shard not excluded;
  - `<=` for `<`;
  - the record not updated on a fetch.
## P1b: a hole from a lagging replica that was not the parent (no prediction frozen; asked after P1)
- **Question:** can a scan over a hole in the client's map silently return fewer keys? That would be a correctness bug, not liveness.
- **Setup:** split 0 at `k050` (gives shard 1), then 0 at `k025` (gives shard 2). Node 1's replica of shard 2 holds its apply while shard 1 is folded into shard 2, which was not shard 1's parent. A client connects, reads `k075`, then scans everything.
- **Run:** test `a_hole_from_a_lagging_non_parent_never_shortens_a_scan`, try branch commit 7c0d805, not on this PR. 5 runs × 3 clients on offload run [50542352908](https://github.com/Savi-Swar/offload/actions/runs/50542352908).
- **What happened:**
  - Node 1 described shard 2 as `[k025, k050)`, and the client's map took it, leaving a hole at `[k050, ..)`.
  - In all 15 rounds the `Get` failed loudly ("key not covered by the shard map", about 10.3 s) and the scan failed loudly ("timed out", about 10.3 s).
  - No round returned a short scan.
- **Limit of that run:** a mutant that ends a scan at a hole was not killed. The scan timed out on node 1, whose reads wait on its held apply, before it reached the hole.
- **So a client-level test was added,** `tests/fake_shards.rs`. Against fake shards, a scan's cursor lands in a hole directly. In one test a reply fills the hole and the scan returns every row. In the other nothing fills it and the scan fails. The hole-ends-scan mutant fails both tests. Why the client never answers short:
  - The client advances its cursor only after a shard answers `Kvs` for exactly `[cursor, shard_end)`.
  - The server has no row cap below the requested limit.
  - The server checks the scan's range against its bounds at admission and again when serving (PR 125). It answers `WrongShard` rather than clipping.
- **The two transactional call sites** of the retired rule (a held row's call, a transaction's batched read) are tested in the same file against a fake meta group and fake shards. Mutants passing the wrong answering shard there (the verifier's K13, K14) each fail their test.
- **Verdict:** a liveness gap, failing loudly, not fixed here. Per-descriptor epochs (meta PR 4) would close it; a cheaper client rule may exist but is not built.

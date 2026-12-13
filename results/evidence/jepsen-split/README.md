# `jepsen --nemesis split`: the first two runs (2026-12-13)

Two local runs of the split nemesis added in PR 125, on one laptop, same
command and seed:

```bash
jepsen --duration 120 --nemesis split,kill,pause,partition,stall --seed 1
```

| file | server | verdict |
|---|---|---|
| `main-c4133f6-seed1.json` | main at c4133f6 (before PR 125) | not linearizable |
| `fix-seed1.json` | PR 125 | linearizable, final state agrees, no apply errors |

Both schedules have the same splits and merges of shard 0 (the JSON lists
them under `nemesis_schedule`).

The violation on main is on `reg2`, starting about 0.15 s before the split at
`reg2` is logged as done: a read returns 0 (the harness's value for an
absent key) for a register that held 7520. That is a read admitted
before the split and served after it.

In the fixed run every rejected operation is a read answered `WrongShard`
(`stats.rejected_kinds`): the readers pinned to one node's shard 0 use a
plain client, which does not follow a redirect, so a key that has moved to
the new shard is refused there until the merge. No write was rejected.
The main run was made before `rejected_kinds` and `apply_errors` were
added to the report, so its JSON has neither.

Limits: one seed, 120 s, one machine, 4 splits. This shows the nemesis
catches the bug class and that the fixes survive the same schedule. It is
not a campaign; the long run on runners follows PR 125.

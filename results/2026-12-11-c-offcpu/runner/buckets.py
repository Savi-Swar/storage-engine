"""Bucket the client threads' switch-outs from `perf script` output.

Usage: perf script -F comm,tid,event,ip,sym --no-inline | python3 -I buckets.py <arm>

Each `sched:sched_switch` sample of comm `ycsb` goes in one bucket, by the
first `lsm` frame above the yield (see bucket()); the buckets are the ones
fixed in ../prediction.md. Prints a JSON line with the counts and the
top folded user stacks (lsm and parking_lot frames only).
"""

import json
import sys
from collections import Counter

CACHES = [
    ("block_cache", "ShardedLru<(u64, u64)"),
    ("table_cache", "open_table"),
]


def bucket(frames):
    """The first `lsm` frame above the yield decides: a cache's own frame
    (its shard lock is inlined into it) names that cache; any other `lsm`
    frame is put under the `parking_lot` lock seen below it, if any."""
    lock = None
    for f in frames:
        if "lsm::" in f:
            for name, pat in CACHES:
                if pat in f:
                    return name
            if lock == "RawRwLock":
                return "rwlock"
            if lock == "RawMutex":
                return "mutex_other"
            return "lsm_no_lock"
        for kind in ("RawRwLock", "RawMutex"):
            if kind in f and lock is None:
                lock = kind
    return "not_unwound"


def short(f):
    return f if len(f) <= 90 else f[:87] + "..."


def main():
    arm = sys.argv[1]
    counts, folded = Counter(), Counter()
    total = yields = 0
    frames, keep = [], False

    def flush():
        nonlocal total, yields
        if not keep:
            return
        total += 1
        if any("sched_yield" in f for f in frames):
            yields += 1
        counts[bucket(frames)] += 1
        user = [short(f) for f in frames if "lsm::" in f or "parking_lot" in f]
        folded[";".join(user[:6]) or "(none)"] += 1

    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line.strip():
            flush()
            frames, keep = [], False
            continue
        if not line.startswith((" ", "\t")):
            flush()
            frames = []
            keep = line.split()[0] == "ycsb" and "sched:sched_switch" in line
            continue
        parts = line.split(None, 1)
        if len(parts) == 2:
            frames.append(parts[1])
    flush()
    out = {
        "arm": arm,
        "switch_outs": total,
        "sched_yield": yields,
        "buckets": dict(counts),
        "shares": {k: v / total for k, v in counts.items()} if total else {},
        "top_stacks": folded.most_common(15),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()

"""Bucket client threads' off-CPU time from `offcputime-bpfcc -U -f` output.

Usage: offcputime-bpfcc -U -f -p PID 15 | python3 -I offbuckets.py <arm> <ops>

Each folded line is `comm;outermost;...;innermost microseconds`. Lines of
comm `ycsb` are weighted by their microseconds and put in one bucket by the
first `lsm` frame from the innermost end, with the rule of
results/2026-12-11-c-offcpu/runner/buckets.py, and under the harness
operation the stack belongs to. Prints one JSON line.
"""

import json
import sys
from collections import Counter

CACHES = [
    ("block_cache", "ShardedLru<(u64, u64)"),
    ("table_cache", "open_table"),
]
OPS = [("scan", "Store>::scan"), ("put", "Store>::put"), ("get", "Store>::get")]
LOCKS = [
    ("RawRwLock", "rwlock"),
    ("RawMutex", "mutex_other"),
    ("futex::Mutex", "mutex_other"),
]


def bucket(inner_first):
    """The first `lsm` frame from the innermost end decides: a cache's own
    frame names that cache; any other `lsm` frame goes under the lock seen
    inside it, if any."""
    lock = None
    for f in inner_first:
        if "lsm::" in f:
            for name, pat in CACHES:
                if pat in f:
                    return name
            return lock or "lsm_no_lock"
        for pat, name in LOCKS:
            if pat in f and lock is None:
                lock = name
    return "not_unwound"


def operation(frames):
    for name, pat in OPS:
        if any(pat in f for f in frames):
            return name
    return "none"


def main():
    arm, ops = sys.argv[1], int(sys.argv[2])
    by_bucket, by_op, by_cell, folded = Counter(), Counter(), Counter(), Counter()
    total = 0
    other_comm = Counter()
    for line in sys.stdin:
        line = line.strip()
        if not line or " " not in line:
            continue
        stack, _, us = line.rpartition(" ")
        if not us.isdigit():
            continue
        frames = stack.split(";")
        comm, frames = frames[0], frames[1:]
        us = int(us)
        if comm != "ycsb":
            other_comm[comm] += us
            continue
        total += us
        b = bucket(list(reversed(frames)))
        o = operation(frames)
        by_bucket[b] += us
        by_op[o] += us
        by_cell[f"{o}/{b}"] += us
        user = [f[:90] for f in reversed(frames) if "lsm::" in f or "Store>::" in f]
        folded[";".join(user[:5]) or "(none)"] += us
    out = {
        "arm": arm,
        "ops": ops,
        "client_offcpu_us": total,
        "client_offcpu_us_per_op_window": total / ops if ops else None,
        "buckets_us": dict(by_bucket),
        "bucket_shares": {k: v / total for k, v in by_bucket.items()} if total else {},
        "op_us": dict(by_op),
        "op_shares": {k: v / total for k, v in by_op.items()} if total else {},
        "cells_us": dict(by_cell.most_common()),
        "other_comm_us": dict(other_comm.most_common(5)),
        "top_stacks": folded.most_common(12),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()

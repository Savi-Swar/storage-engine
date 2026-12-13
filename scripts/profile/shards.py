"""Long lock waits per shard of each cache, from a bpftrace run that keyed
every contended acquisition by its lock's address as well as its caller.

Input: bpftrace's text output with maps @c[kind, caller, lock] (every
contended acquisition), @g32[...] and @g512[...] (those that waited 32 or
512 us or more), where kind is pl or std, caller is the mangled symbol the
slow path returns to (waits.site() names its cache) and lock is the lock's
address. Each shard of a sharded cache has its own lock, so an address is a
shard.

usage: shards.py <arm> <bpftrace output> <operations in the window>
                 <block-cache shards> <table-cache shards>
Prints one SHARDS line per cache: the waits of 32 and 512 us or more, the
hottest shard's count and share of them, and the median shard's count over
all of the cache's shards (shards that never waited count as 0). Stops the
script ("PIPELINE FAILED") if a cache shows more locks than it has shards:
the arm is not built the way the runner says.
"""

import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import waits

LINE = re.compile(r"@(c|g32|g512)\[(pl|std), ([^\],]*), (\d+)\]: (\d+)\s*$")


def parse(text):
    """{map: {(site, lock): count}}, adding up a lock's callers."""
    out = {"c": {}, "g32": {}, "g512": {}}
    for line in text.splitlines():
        m = LINE.match(line)
        if m:
            key = (waits.site(m[3]), int(m[4]))
            out[m[1]][key] = out[m[1]].get(key, 0) + int(m[5])
    return out


def summary(maps, site, shards, ops):
    locks = {lk for (st, lk) in maps["c"] if st == site}
    assert len(locks) <= shards, (
        f"PIPELINE FAILED: {len(locks)} contended {site}-cache locks, but {shards} shards"
    )
    d = {"shards": shards, "locks_contended": len(locks)}
    for g in ("g32", "g512"):
        per = [c for (st, _), c in maps[g].items() if st == site]
        total = sum(per)
        full = per + [0] * (shards - len(per))
        hot = max(full) if full else 0
        d[g] = total
        d[f"{g}_per_kop"] = round(1000 * total / ops, 3)
        d[f"{g}_hot"] = hot
        d[f"{g}_hot_share"] = round(hot / total, 4) if total else 0.0
        d[f"{g}_median"] = statistics.median(full) if full else 0
    return d


def main():
    arm, path, ops = sys.argv[1], sys.argv[2], float(sys.argv[3])
    shards = {"block": int(sys.argv[4]), "table": int(sys.argv[5])}
    maps = parse(Path(path).read_text())
    assert maps["c"], f"PIPELINE FAILED: no per-lock waits parsed for {arm}"
    for site in ("block", "table"):
        d = summary(maps, site, shards[site], ops)
        print(
            f"SHARDS arm={arm} site={site} "
            + " ".join(f"{k}={v}" for k, v in d.items())
        )


if __name__ == "__main__":
    main()

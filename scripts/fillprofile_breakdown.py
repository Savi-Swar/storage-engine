"""Writer-thread time breakdown from parse_sample.py output (fillseq profiles).

Usage: fillprofile_breakdown.py OFFSET_A TAG.stacks.json[.gz] ... > breakdown.json

TAG is p<rep>-<build>-<engine>, build a or b; OFFSET_A is how many lines
`DbInner::write_ops` sits lower in db.rs in build a than in build b (the
line numbers below are build b's).
A client thread is one where most samples sit under ycsb's load loop. Each of
its samples goes to one category; shares are of all client-thread samples.
`writer_lock_held` (lsm): samples with the writer lock held (taking the
queue at db.rs:904 without `rt::lock`, then write_group at 905) per sampling tick,
summed over threads; at most one thread holds it, so 1.0 = always held.
"""

import collections
import gzip
import json
import re
import sys


def lsm_cat(fr, off):
    txt = " | ".join(fr)
    if "DbInner9write_ops" not in txt:
        return "client: outside the engine (value gen, histogram, loop)"
    if "maybe_stall" in txt:
        return "engine: stall (maybe_stall)"
    if "WalWriter" in txt or "append_batch" in txt or "wal.rs" in txt:
        return (
            "engine: WAL write(2)"
            if fr[-1].endswith("`write")
            else "engine: WAL encode + CRC"
        )
    if "8MemTable" in txt or "memtable.rs" in txt:
        return "engine: memtable insert"
    if "6rotate" in txt:
        return "engine: memtable rotate"
    wo = [f for f in fr if "DbInner9write_ops" in f]
    m = re.search(r"db\.rs:(\d+)", wo[-1])
    ln = int(m.group(1)) - off if m else 0
    if ln in (895, 896, 897, 898):
        return "wait: follower, for its leader to commit"
    if ln in (889, 890):
        return "contention: queue mutex, joining"
    if ln in (903, 904):
        # The line table merges 903 and 904: `rt::lock` (rt.rs) is the writer
        # mutex at 903; a plain parking_lot lock there is the queue at 904.
        if "rt.rs" in txt:
            return "wait: next leader, for the writer lock"
        return "contention: queue mutex, leader taking the batch"
    if ln == 905:
        return "engine: write_group other"
    if 906 <= ln <= 912:
        return "engine: leader waking followers"
    return "engine: other (alloc, Arc, return)"


def lsm_line(fr, off):
    wo = [f for f in fr if "DbInner9write_ops" in f]
    m = re.search(r"db\.rs:(\d+)", wo[-1]) if wo else None
    return int(m.group(1)) - off if m else 0


def rocks_cat(fr):
    txt = " | ".join(fr)
    if "rocksdb::" not in txt:
        return "client: outside the engine (value gen, histogram, loop)"
    if "DelayWrite" in txt or "WriteController" in txt:
        return "engine: stall (DelayWrite)"
    if "AwaitState" in txt:
        if "CompleteParallelMemTableWriter" in txt:
            return "wait: for the group's parallel memtable writers"
        return "wait: follower, for its leader / group"
    if "WriteToWAL" in txt or "log::Writer" in txt or "WritableFileWriter" in txt:
        return (
            "engine: WAL write(2)"
            if fr[-1].endswith("`write")
            else "engine: WAL encode + CRC"
        )
    if "MemTable" in txt or "InsertInto" in txt or "SkipList" in txt:
        return "engine: memtable insert"
    if (
        "EnterAsBatchGroupLeader" in txt
        or "ExitAsBatchGroup" in txt
        or "LaunchParallel" in txt
    ):
        return "engine: group bookkeeping"
    return "engine: other"


def main():
    off_a = int(sys.argv[1])
    out = {}
    for path in sys.argv[2:]:
        tag = path.split("/")[-1].replace(".gz", "").replace(".stacks.json", "")
        op = gzip.open if path.endswith(".gz") else open
        with op(path, "rt") as f:
            d = json.load(f)
        eng = "rocksdb" if "rocksdb" in tag else "lsm"
        off = off_a if tag.split("-")[1] == "a" else 0
        cats = collections.Counter()
        held = wake = 0
        nthreads = 0
        for t in d["threads"].values():
            tot = sum(n for _, n in t["stacks"])
            load = sum(n for fr, n in t["stacks"] if any("4ycsb4load" in f for f in fr))
            if t["name"] == "main" or tot == 0 or load / tot < 0.5:
                continue
            nthreads += 1
            for fr, n in t["stacks"]:
                c = lsm_cat(fr, off) if eng == "lsm" else rocks_cat(fr)
                cats[c] += n
                if eng == "lsm":
                    ln = lsm_line(fr, off)
                    txt = " | ".join(fr)
                    held += (
                        n
                        if ln == 905 or (ln in (903, 904) and "rt.rs" not in txt)
                        else 0
                    )
                    wake += n if 906 <= ln <= 912 else 0
        tot = sum(cats.values())
        out[tag] = {
            "engine": eng,
            "client_threads": nthreads,
            "ticks": d["ticks"],
            "shares_pct": {k: round(100 * v / tot, 1) for k, v in cats.most_common()},
        }
        if eng == "lsm":
            # The writer lock is held from line 903's return to `drop(w)` (906):
            # at most one thread at a time, so this is its busy fraction.
            out[tag]["writer_lock_held"] = round(held / d["ticks"], 3)
            out[tag]["waking_followers_threads"] = round(wake / d["ticks"], 3)
    json.dump(out, sys.stdout, indent=1)


if __name__ == "__main__":
    main()

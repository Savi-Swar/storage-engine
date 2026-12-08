"""Fold macOS `sample` output into per-thread stacks, keeping blocked threads.

Usage: sample_stacks.py SAMPLE.txt[.gz] BINARY [--no-inline] > out.stacks.json

inferno's collapse-sample drops the stacks of blocked threads (a condvar
wait), which are most of a group-commit follower's time, so this folds
`sample`'s call graph itself: a node's self count is its count minus its
children's, and each thread's stacks sum to the number of ticks.
Every node's self count (count minus its children's) becomes one stack. ycsb
frames are expanded to their inlined call chain with `atos -i` (needs a
dSYM next to BINARY). Prints JSON: ticks, and per thread the list of
[frames (outermost first), count].
"""

import gzip
import json
import re
import subprocess
import sys

LINE = re.compile(r"^(?P<pre>[ +!:|]*)(?P<n>\d+) (?P<rest>.*)$")


def read_text(path):
    op = gzip.open if path.endswith(".gz") else open
    with op(path, "rt") as f:
        return f.read()


def parse_text(text):
    load = int(re.search(r"Load Address:\s+(0x[0-9a-f]+)", text).group(1), 16)
    body = text.split("Call graph:", 1)[1].split("Total number in stack", 1)[0]
    threads, stack, ticks = {}, [], 0
    for raw in body.splitlines():
        m = LINE.match(raw)
        if not m:
            continue
        depth, n, rest = len(m["pre"]), int(m["n"]), m["rest"].strip()
        if rest.startswith("Thread_"):
            name = rest.split("  ")[0] if "DispatchQueue" not in rest else "main"
            name = re.sub(r"^Thread_\d+:?\s*", "", name) or "worker"
            tid = rest.split()[0].rstrip(":")
            threads[tid] = {"name": name, "nodes": []}
            stack = [(depth, {"frame": None, "n": n, "kids": 0, "path": []})]
            cur = threads[tid]["nodes"]
            ticks = max(ticks, n)
            root = stack[0][1]
            cur.append(root)
            continue
        while stack and stack[-1][0] >= depth:
            stack.pop()
        parent = stack[-1][1]
        parent["kids"] += n
        fm = re.match(
            r"(?P<fn>.*?)\s+\(in (?P<mod>[^)]+)\)(?:\s+\+\s+[\d,]+)?\s*(?:\[(?P<addr>[0-9a-fx,]+)\])?",
            rest,
        )
        fn = fm["fn"] if fm else rest
        mod = fm["mod"] if fm else "?"
        addr = int(fm["addr"].split(",")[0], 16) if fm and fm["addr"] else None
        node = {
            "frame": (fn, mod, addr),
            "n": n,
            "kids": 0,
            "path": parent["path"] + [(fn, mod, addr)],
        }
        cur.append(node)
        stack.append((depth, node))
    return load, ticks, threads


def parse(path):
    return parse_text(read_text(path))


def expand(binary, load, addrs):
    out = {}
    addrs = sorted(addrs)
    for i in range(0, len(addrs), 400):
        chunk = addrs[i : i + 400]
        r = subprocess.run(
            ["atos", "-i", "-o", binary, "-l", hex(load)] + [hex(a) for a in chunk],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        groups = [g for g in r.strip("\n").split("\n\n")]
        if len(groups) != len(chunk):
            raise SystemExit(
                f"atos returned {len(groups)} groups for {len(chunk)} addresses"
            )
        for a, g in zip(chunk, groups):
            # innermost first in atos output; strip "(in ycsb) (file:line)" to "fn file:line"
            fr = []
            for l in g.splitlines():
                m = re.match(r"(?P<fn>.*?) \(in [^)]+\)(?: \((?P<loc>[^)]*)\))?", l)
                fr.append((m["fn"] + (" " + m["loc"] if m["loc"] else "")) if m else l)
            out[a] = list(reversed(fr))
    return out


def main():
    path, binary = sys.argv[1], sys.argv[2]
    inline = "--no-inline" not in sys.argv
    load, ticks, threads = parse(path)
    exp = {}
    if inline:
        addrs = {
            f[2]
            for t in threads.values()
            for nd in t["nodes"]
            for f in nd["path"]
            if f[1] == "ycsb" and f[2]
        }
        exp = expand(binary, load, addrs)
    res = {"ticks": ticks, "threads": {}}
    for tid, t in threads.items():
        stacks = []
        for nd in t["nodes"]:
            self_n = nd["n"] - nd["kids"]
            if self_n <= 0 or not nd["path"]:
                continue
            frames = []
            for fn, mod, addr in nd["path"]:
                frames += exp.get(addr, [fn]) if mod == "ycsb" else [f"{mod}`{fn}"]
            stacks.append([frames, self_n])
        res["threads"][tid] = {"name": t["name"], "stacks": stacks}
    json.dump(res, sys.stdout)


if __name__ == "__main__":
    main()

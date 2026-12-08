"""Where the CPU went, from a perf profile collapsed to folded stacks.

Usage: perf_folded_summary.py [--within FRAME] STACKS_FOLDED[.gz] [FRAME ...]

Each line of the input is `thread;frame;...;leaf count` (inferno's
collapse-perf over `perf record -a -g`: every CPU, idle included). Prints
JSON: each thread group's share of all samples (a trailing -<n> is folded
into -N, so rkv-1..rkv-6 are one group), and for each FRAME, the share of
all samples with a frame containing that text anywhere in the stack
(inclusive: a sample counts once however often the frame repeats).

With --within W, FRAMEs are looked for only below the first frame
containing W, so they break W's own share down (still as shares of all
samples); `within_pct` is W's share.
"""

import collections
import gzip
import json
import re
import sys


def read(path: str):
    op = gzip.open if path.endswith(".gz") else open
    with op(path, "rt") as f:
        for line in f:
            stack, n = line.rstrip("\n").rsplit(" ", 1)
            yield stack.split(";"), int(n)


def summarize(lines, frames: list[str], within: str | None = None) -> dict:
    total = 0
    inside = 0
    groups: collections.Counter = collections.Counter()
    incl: collections.Counter = collections.Counter()
    for stack, n in lines:
        total += n
        groups[re.sub(r"-\d+$", "-N", stack[0])] += n
        below = stack[1:]
        if within is not None:
            at = next((i for i, x in enumerate(below) if within in x), None)
            if at is None:
                continue
            inside += n
            below = below[at + 1 :]
        for f in frames:
            if any(f in x for x in below):
                incl[f] += n

    def pct(n: int) -> float:
        return round(100 * n / total, 2) if total else 0.0

    out = {
        "samples_weight": total,
        "threads_pct": {g: pct(n) for g, n in groups.most_common()},
        "frames_pct": {f: pct(incl[f]) for f in frames},
    }
    if within is not None:
        out["within"] = within
        out["within_pct"] = pct(inside)
    return out


def main() -> None:
    args = sys.argv[1:]
    within = None
    if args[:1] == ["--within"]:
        within, args = args[1], args[2:]
    s = summarize(read(args[0]), args[1:], within)
    print(json.dumps(s, indent=2))


if __name__ == "__main__":
    main()

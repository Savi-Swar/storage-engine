"""Summarise a bpftrace run that timed every contended lock acquisition.

Input: bpftrace's text output with maps @n[kind, caller] (count), @s[...]
(sum of microseconds) and @w[...] (log2 histogram of microseconds), where
kind is pl (parking_lot's RawMutex::lock_slow) or std (std's futex
Mutex::lock_contended) and caller is the mangled symbol of the function
the slow path returns to. Prints WAITS lines per call site class and the
callers behind them.

usage: waits.py <arm> <bpftrace output> <operations in the window>
"""

import re
import sys

UNIT = {"": 1, "K": 1024, "M": 1024**2, "G": 1024**3}


def site(caller):
    # v0-mangled names keep identifiers as <len><name>.
    if "10ClockCache" in caller:
        return "ring"
    if "10ShardedLru" in caller or "10open_table" in caller:
        return "table"
    return "other"


def num(s):
    m = re.fullmatch(r"(\d+)([KMG]?)", s.strip())
    assert m, s
    return int(m[1]) * UNIT[m[2]]


def parse(text):
    n, s, w = {}, {}, {}
    cur = None
    for line in text.splitlines():
        m = re.match(r"@(n|s)\[(pl|std), ([^\]]*)\]: (\d+)$", line)
        if m:
            (n if m[1] == "n" else s)[(m[2], m[3])] = int(m[4])
            cur = None
            continue
        m = re.match(r"@w\[(pl|std), ([^\]]*)\]:$", line)
        if m:
            cur = (m[1], m[2])
            w[cur] = []
            continue
        m = re.match(r"\[(\d+[KMG]?)(?:, (\d+[KMG]?))?[)\]]\s+(\d+) \|", line)
        if m and cur is not None:
            lo = num(m[1])
            hi = num(m[2]) if m[2] else lo + 1
            w[cur].append((lo, hi, int(m[3])))
            continue
        if line.strip() == "":
            cur = None
    return n, s, w


def pct(buckets, q):
    total = sum(c for *_, c in buckets)
    acc = 0
    for lo, hi, c in sorted(buckets):
        acc += c
        if acc >= q * total:
            return hi
    return None


def main():
    arm, path, ops = sys.argv[1], sys.argv[2], float(sys.argv[3])
    n, s, w = parse(open(path).read())
    assert n, f"PIPELINE FAILED: no waits parsed for {arm}"
    groups = {}
    for key in n:
        g = (site(key[1]), key[0])
        groups.setdefault(g, []).append(key)
    for (st, kind), keys in sorted(groups.items()):
        cnt = sum(n[k] for k in keys)
        tot = sum(s.get(k, 0) for k in keys)
        hist = [b for k in keys for b in w.get(k, [])]
        print(
            f"WAITS arm={arm} site={st} kind={kind} waits={cnt} waits_per_kop={1000 * cnt / ops:.3f}"
            f" mean_us={tot / cnt:.1f} p50_le_us={pct(hist, 0.5)} p99_le_us={pct(hist, 0.99)}"
            f" wait_us_per_kop={1000 * tot / ops:.1f}"
        )
    for key in sorted(n, key=lambda k: -n[k])[:12]:
        print(f"WAITSYM arm={arm} site={site(key[1])} kind={key[0]} waits={n[key]} caller={key[1]}")


if __name__ == "__main__":
    main()

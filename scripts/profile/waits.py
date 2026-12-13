"""Summarise a bpftrace run that timed every contended lock acquisition.

Input: bpftrace's text output with maps @n[kind, caller] (count), @s[...]
(sum of microseconds) and @w[...] (log2 histogram of microseconds), where
kind is pl (parking_lot's RawMutex::lock_slow) or std (std's futex
Mutex::lock_contended) and caller is the mangled symbol of the function
the slow path returns to. Prints WAITS lines per call site class and the
callers behind them.

usage: waits.py <arm> <bpftrace output> <operations in the window> [--writes-ok]
Without --writes-ok, waits under the write path's lock stop the script: C's
run phase writes nothing, so they mean the window caught the load. With it
(a workload that writes, such as E) they are reported as site "write".
"""

import re
import sys

UNIT = {"": 1, "K": 1024, "M": 1024**2, "G": 1024**3}


def site(caller):
    # v0-mangled names keep identifiers as <len><name>.
    if "10ClockCache" in caller:
        return "ring"
    if "2db6Writer" in caller or "7DbInner5write" in caller:
        return "write"
    # On main the sharded LRU backs the block cache too (values of type Block).
    if "10ShardedLru" in caller and "5block5Block" in caller:
        return "block"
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
        m = re.match(r"@(n|s)\[(pl|std), ([^\]]*)\]: (\d+)\s*$", line)
        if m:
            # One caller can appear under two keys (two return addresses in
            # the same function): add them up.
            d = n if m[1] == "n" else s
            d[(m[2], m[3])] = d.get((m[2], m[3]), 0) + int(m[4])
            cur = None
            continue
        m = re.match(r"@w\[(pl|std), ([^\]]*)\]:\s*$", line)
        if m:
            cur = (m[1], m[2])
            w.setdefault(cur, [])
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
    writes_ok = sys.argv[4:] == ["--writes-ok"]
    assert sys.argv[4:] in ([], ["--writes-ok"]), sys.argv[4:]
    n, s, w = parse(open(path).read())
    assert n, f"PIPELINE FAILED: no waits parsed for {arm}"
    for k in n:
        hc = sum(c for *_, c in w.get(k, []))
        # bpftrace prints the maps one after another while probes still
        # fire, so a histogram can be a few waits ahead of its count.
        assert abs(hc - n[k]) <= max(10, n[k] // 10000), f"PIPELINE FAILED: {arm} {k}: histogram holds {hc} waits, count {n[k]}"
    # C's run phase writes nothing: waits under the write path's lock mean
    # the window caught the load.
    writer = sum(c for k, c in n.items() if site(k[1]) == "write")
    assert writes_ok or writer <= 0.01 * sum(n.values()), (
        f"PIPELINE FAILED: {arm}: {writer} of {sum(n.values())} waits are on the write path; the window is not in C's run phase"
    )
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
    # How often an operation meets a long wait, whatever the site: the
    # measure that separated the arms in the lock split's smoke run.
    allb = [b for k in n for b in w.get(k, [])]
    total = sum(n.values())
    for lo in (32, 128, 512):
        ge = sum(c for low, _, c in allb if low >= lo)
        print(f"LONGWAITS arm={arm} ge_us={lo} waits={ge} per_kop={1000 * ge / ops:.2f} share={ge / total:.4f}")
    for key in sorted(n, key=lambda k: -n[k])[:12]:
        print(f"WAITSYM arm={arm} site={site(key[1])} kind={key[0]} waits={n[key]} caller={key[1]}")


if __name__ == "__main__":
    main()

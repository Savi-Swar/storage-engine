"""Wake-to-run delays of the harness's threads in the traced window: how
long a thread that slept (parked on a lock or a condition variable) waited
for a CPU after it was woken, split by whether it slept inside the write
path (the harness's put, which wraps `DbInner::write`: group commit's
followers and the writer lock) or anywhere else (the cache locks, the
memtable's lock, idle threads).

Input: bpftrace output with counts @wo (calls into the write path),
@wwn, @ww32, @ww512 (wake-ups inside the write path, those that waited 32
or 512 us or more for a CPU), @wwt (their total wait in us), and @wxn,
@wx32, @wx512, @wxt (the same for every other wake-up).

usage: wake.py <arm> <bpftrace output> <operations in the window> [--writes]
Prints a WAKE line. Stops the script ("PIPELINE FAILED") if no wake-up was
counted (the probes or their filters are wrong: client threads park on
contended locks in every workload), or, with --writes (a workload that
writes, such as E), if no call into the write path was counted (the
write-path probe did not attach).
"""

import re
import sys
from pathlib import Path

KEYS = ("wo", "wwn", "ww32", "ww512", "wwt", "wxn", "wx32", "wx512", "wxt")


def count(text, name):
    m = re.search(rf"^@{name}: (\d+)\s*$", text, re.MULTILINE)
    return int(m[1]) if m else 0


def main():
    arm, path, ops = sys.argv[1], sys.argv[2], float(sys.argv[3])
    assert sys.argv[4:] in ([], ["--writes"]), sys.argv[4:]
    text = Path(path).read_text()
    c = {k: count(text, k) for k in KEYS}
    assert c["wwn"] + c["wxn"] > 0, f"PIPELINE FAILED: {arm}: no wake-up counted"
    if sys.argv[4:] == ["--writes"]:
        assert c["wo"] > 0, (
            f"PIPELINE FAILED: {arm}: no call into the write path counted"
        )
    parts = [f"write_calls={c['wo']}"]
    for side, p in (("write", "ww"), ("other", "wx")):
        n = c[f"{p}n"]
        parts.append(f"{side}={n} {side}_per_kop={1000 * n / ops:.2f}")
        parts.append(f"{side}_mean_us={c[f'{p}t'] / n if n else 0:.1f}")
        for g in (32, 512):
            k = c[f"{p}{g}"]
            parts.append(f"{side}_ge{g}={k} {side}_ge{g}_per_kop={1000 * k / ops:.3f}")
    wo = c["wo"]
    parts.append(f"write_ge32_per_kwrite={1000 * c['ww32'] / wo if wo else 0:.2f}")
    print(f"WAKE arm={arm} " + " ".join(parts))


if __name__ == "__main__":
    main()

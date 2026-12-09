"""Share of samples a process's compaction threads spent working.

Reads a macOS `sample` report. A thread named lsm-compact-N is idle in a
sample when the frame under `compaction_loop` is a condition-variable wait,
and working otherwise.

usage: python3 compact-busy.py <sample report> [...]
"""
import re
import sys


def busy(path):
    total = idle = threads = 0
    lines = open(path, errors="replace").read().splitlines()
    i = 0
    while i < len(lines):
        m = re.match(r"\s+(\d+) Thread_\w+: lsm-compact-\d+", lines[i])
        if not m:
            i += 1
            continue
        threads += 1
        total += int(m.group(1))
        i += 1
        # The thread's block runs until the next thread header.
        while i < len(lines) and not re.match(r"\s+\d+ Thread_", lines[i]):
            w = re.match(r"[\s+!:|]+(\d+) .*(Condvar|cond_wait|psynch_cvwait|park)", lines[i])
            p = re.match(r"[\s+!:|]+(\d+) .*compaction_loop", lines[i - 1]) if i else None
            if w and p:
                idle += int(w.group(1))
            i += 1
    return threads, total, idle


if __name__ == "__main__":
    for path in sys.argv[1:]:
        threads, total, idle = busy(path)
        work = total - idle
        share = 100.0 * work / total if total else 0.0
        print(f"{path}: {threads} compaction threads, {work} of {total} samples working ({share:.1f}%)")

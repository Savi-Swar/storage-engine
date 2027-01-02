"""Once a second: each thread's CPU, run-queue wait, block-I/O wait and bytes,
the disk's counters, the cgroup's memory, and the table files by size."""

import glob
import json
import os
import sys
import time

out, cg, data = sys.argv[1:]
HZ = os.sysconf("SC_CLK_TCK")
MIB = 1048576
st = os.stat(data).st_dev
dev = f"{os.major(st)}:{os.minor(st)}"


def rd(p):
    with open(p) as f:
        return f.read()


def threads():
    th = {}
    try:
        pids = rd(cg + "/cgroup.procs").split()
    except OSError:
        return th
    for pid in pids:
        for d in glob.glob(f"/proc/{pid}/task/*"):
            try:
                s = rd(d + "/stat")
                name = s[s.index("(") + 1 : s.rindex(")")]
                x = s[s.rindex(")") + 2 :].split()
                ss = rd(d + "/schedstat").split()
                io = dict(line.split(": ") for line in rd(d + "/io").splitlines())
                # user s, system s, on-CPU s, run-queue wait s, block-I/O wait s,
                # bytes read from and written to the disk
                v = (
                    int(x[11]) / HZ,
                    int(x[12]) / HZ,
                    int(ss[0]) / 1e9,
                    int(ss[1]) / 1e9,
                    int(x[39]) / HZ,
                    int(io["read_bytes"]),
                    int(io["write_bytes"]),
                )
            except (OSError, ValueError, IndexError, KeyError):
                continue
            c = th.setdefault(f"{pid}/{name}", [0] * 8)
            for i, a in enumerate(v):
                c[i] += a
            c[7] += 1
    return th


with open(out, "w") as f:
    while True:
        try:
            ms = dict(line.split() for line in rd(cg + "/memory.stat").splitlines())
            cur = int(rd(cg + "/memory.current"))
        except OSError:
            ms, cur = {}, None
        ds = next(
            (
                x
                for x in (line.split() for line in rd("/proc/diskstats").splitlines())
                if ":".join(x[:2]) == dev
            ),
            None,
        )
        sizes = []
        for p in glob.glob(data + "/**/*.sst", recursive=True):
            try:
                sizes.append(os.path.getsize(p))
            except OSError:
                pass
        row = {
            "t": time.time(),
            "th": threads(),
            "cur": cur,
            "anon": int(ms.get("anon", 0)),
            "file": int(ms.get("file", 0)),
            "pgscan": int(ms.get("pgscan", 0)),
            "refault": int(ms.get("workingset_refault_file", 0)),
            # bytes read, bytes written, ms the device was busy
            "disk": [int(ds[5]) * 512, int(ds[9]) * 512, int(ds[12])] if ds else None,
            "files": len(sizes),
            "bytes": sum(sizes),
            "small": sum(1 for s in sizes if s < 48 * MIB),
        }
        f.write(json.dumps(row) + "\n")
        f.flush()
        time.sleep(1)

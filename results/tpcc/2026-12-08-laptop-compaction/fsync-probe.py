"""Does F_FULLFSYNC on one file delay plain appends to another file on this volume?"""
import fcntl, os, sys, threading, time, statistics as st
d = sys.argv[1]
def appender(path, secs, out):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    rec = b"x" * 200; end = time.perf_counter() + secs
    while time.perf_counter() < end:
        t = time.perf_counter(); os.write(fd, rec); out.append(time.perf_counter() - t)
        time.sleep(0.0002)
    os.close(fd)
def syncer(stop, mode, n):
    i = 0
    while not stop.is_set():
        tmp = os.path.join(d, f"m{n}.tmp"); fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        os.write(fd, b"y" * 4096)
        if mode == "full": fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
        elif mode == "fsync": os.fsync(fd)
        os.close(fd); os.rename(tmp, os.path.join(d, f"m{n}")); i += 1
    counts.append(i)
def pct(xs, p): return sorted(xs)[min(len(xs) - 1, int(len(xs) * p))]
for mode, k in (("none", 0), ("rename-only", 5), ("fsync", 5), ("full", 1), ("full", 5), ("none", 0)):
    counts = []; stop = threading.Event(); out = []
    ts = [threading.Thread(target=syncer, args=(stop, mode, n)) for n in range(k)]
    for t in ts: t.start()
    appender(os.path.join(d, "log"), 4, out); stop.set()
    for t in ts: t.join()
    print(f"{mode:12s} x{k}: appends {len(out):6d} p50 {st.median(out)*1e6:8.1f} us p99 {pct(out,.99)*1e6:9.1f} us max {max(out)*1e3:7.2f} ms mean {st.mean(out)*1e6:8.1f} us; manifest writes/s {sum(counts)/4:.0f}")

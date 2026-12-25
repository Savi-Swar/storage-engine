"""Unscored probe: how many log syncs a second does this disk give when
(a) every log does its own F_FULLFSYNC (today), and (b) every log does a
plain fsync and then waits for one shared F_FULLFSYNC that started after
its fsync returned. Also: what F_FULLFSYNC costs on a file with nothing new.
Usage: python3 -I shared-flush-probe.py DIR [SECS]"""
import fcntl, os, sys, threading, time, statistics as st
d = sys.argv[1]; SECS = float(sys.argv[2]) if len(sys.argv) > 2 else 4.0
def pct(xs, p): return sorted(xs)[min(len(xs) - 1, int(len(xs) * p))]

fd = os.open(os.path.join(d, "clean"), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
os.write(fd, b"x" * 4096); fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
clean = []
for _ in range(100):
    t = time.perf_counter(); fcntl.fcntl(fd, fcntl.F_FULLFSYNC); clean.append(time.perf_counter() - t)
dirty = []
for _ in range(100):
    os.write(fd, b"x" * 300); t = time.perf_counter(); fcntl.fcntl(fd, fcntl.F_FULLFSYNC); dirty.append(time.perf_counter() - t)
plain = []
for _ in range(100):
    os.write(fd, b"x" * 300); t = time.perf_counter(); os.fsync(fd); plain.append(time.perf_counter() - t)
os.close(fd)
for name, xs in (("F_FULLFSYNC, nothing new", clean), ("F_FULLFSYNC after a 300 B append", dirty), ("fsync after a 300 B append", plain)):
    print(f"{name:34s} p50 {st.median(xs)*1e6:8.1f} us  p99 {pct(xs,.99)*1e6:9.1f} us")

class Shared:
    def __init__(self, path):
        self.lock = threading.Lock(); self.started = 0; self.done = 0; self.flushes = 0
        self.fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    def sync(self, fd):
        os.fsync(fd)
        s0 = self.started
        with self.lock:
            if self.done > s0:
                return
            self.started += 1
            os.write(self.fd, b"g")
            fcntl.fcntl(self.fd, fcntl.F_FULLFSYNC)
            self.done = self.started; self.flushes += 1

def run(mode, k):
    sh = Shared(os.path.join(d, "flush.gen")); counts = []; lats = []
    def log(n):
        fd = os.open(os.path.join(d, f"log{n}"), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        end = time.perf_counter() + SECS; i = 0; mine = []
        while time.perf_counter() < end:
            os.write(fd, b"r" * 300); t = time.perf_counter()
            if mode == "own": fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
            else: sh.sync(fd)
            mine.append(time.perf_counter() - t); i += 1
        os.close(fd); counts.append(i); lats.extend(mine)
    ts = [threading.Thread(target=log, args=(n,)) for n in range(k)]
    for t in ts: t.start()
    for t in ts: t.join()
    fl = sum(counts) / SECS if mode == "own" else sh.flushes / SECS
    print(f"{mode:6s} x{k:2d} logs: syncs/s {sum(counts)/SECS:7.0f} (per log {sum(counts)/SECS/k:6.1f})  full flushes/s {fl:5.0f}  sync p50 {st.median(lats)*1e3:6.2f} ms p99 {pct(lats,.99)*1e3:7.2f} ms")
for k in (1, 4, 18):
    for mode in ("own", "shared", "shared", "own"):
        run(mode, k)

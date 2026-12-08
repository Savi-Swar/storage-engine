"""Soak an rkv cluster for hours under seeded faults, and know what every key must hold.

A linearizability check of a 48 h history is out of reach, so the soak keeps
a ledger instead. Each worker owns a slice of the keys and is their only
writer. It writes version 1, 2, 3, ... of a key (about one version in ten is
a delete), and a value names its key and version. So for every key the soak
knows the last version the cluster acknowledged, and the highest it tried:

  the owner's read    must return exactly the acknowledged version
  anyone else's read  must return a version no older than what was
                      acknowledged (or already seen by a reader) before the
                      read began, and no newer than the highest tried
  a scan              the same for every key in its range, in order, with no
                      acknowledged key missing

A write whose outcome is unknown (the driver said "unavailable") leaves its
key pending: the owner does not read it, and writes the next version until
one is acknowledged. The client's session then guarantees the unknown write
cannot land after the acknowledged one.

Workers talk to the cluster through client drivers (the JSON-lines contract
in src/bin/rkv-client-driver.rs), so clients in other languages soak beside
the reference client: give --driver more than once.

A nemesis injects one fault at a time on a seeded schedule: kill and restart
a node, pause it, cut it off from the others, stall its log syncs. After each
heal the cluster must agree on a leader and catch every node up within
--heal-bound seconds.

The state directory holds the cluster's data and the ledger. A later segment
started on the same directory restarts the cluster on its data and first
reads every key back against the ledger, so segments chain across jobs
(.github/workflows/soak.yml). At the end of a segment every pending key is
settled and every key is read back again.

usage: python3 scripts/rkv_soak.py --state DIR --out DIR --minutes 330 --seed 1 --segment 0
           [--driver "target/release/rkv-client-driver"]... [--rkv target/release/rkv]
       python3 scripts/rkv_soak.py --summarize DIR     (DIR/*/soak.json, one per segment)
Exit 0: no failure. 1: a data failure (a read the ledger rules out).
2: only harness failures (a driver died, a fault did not heal in time, a key
could not be settled or read).
"""

import argparse
import contextlib
import json
import os
import random
import re
import socket
import subprocess
import sys
import threading
import time
import zlib
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import protocol_vectors as wire
import rkv_conformance as kit

DELETE_ONE_IN = 10
FAULTS = ("kill", "pause", "partition", "stall")
STALL_MS = 200
MAX_FAILURES_KEPT = 200
SETTLE_S = 60


# ---- what a key holds -------------------------------------------------


def key(w, i):
    return f"soak/{w:02d}/{i:06d}".encode()


def index_of(w, k):
    """The index of key `k` in worker `w`'s slice, or None if it is not one."""
    m = re.fullmatch(rb"soak/(\d\d)/(\d{6})", k)
    return int(m.group(2)) if m and int(m.group(1)) == w else None


def is_delete(seed, w, i, v):
    """Version 0 is the key before its first write: absent."""
    return v == 0 or zlib.crc32(f"{seed}/{w}/{i}/{v}".encode()) % DELETE_ONE_IN == 0


def value(seed, w, i, v, size):
    head = f"{v:012d}/{w:02d}/{i:06d}/".encode()
    pad = f"{zlib.crc32(head + str(seed).encode()):08x}".encode()
    return (head + pad * (size // len(pad) + 1))[: max(size, len(head) + len(pad))]


def version_of(val):
    try:
        return int(val[:12])
    except ValueError:
        return None


def check_read(seed, w, i, got, floor, ceiling, size):
    """Is `got` (bytes, or None for absent) a legal read of worker `w`'s key
    `i` when any version from `floor` to `ceiling` may be the current one?
    Returns (problem or None, the version read or None)."""
    if got is None:
        if any(is_delete(seed, w, i, v) for v in range(floor, ceiling + 1)):
            return None, None
        if floor == ceiling:
            return f"absent, but version {floor} (a put) was acknowledged", None
        return f"absent, but no version from {floor} to {ceiling} is a delete", None
    v = version_of(got)
    if v is None or is_delete(seed, w, i, v) or got != value(seed, w, i, v, size):
        return f"holds {got[:40]!r}, which the soak never wrote to this key", None
    if v < floor:
        return (
            f"stale: version {v}, but {floor} was acknowledged before the read began",
            v,
        )
    if v > ceiling:
        return f"version {v}, but the highest ever tried is {ceiling}", v
    return None, v


def check_scan(seed, w, lo, hi, limit, kvs, floors, ceilings, size, skip=()):
    """Problems with a scan of worker `w`'s keys lo..hi (hi excluded) that
    returned `kvs` ((key, value) pairs of bytes). floors and ceilings are per
    key, from lo. Returns (problems, {index: version read})."""
    out, got, prev = [], {}, None
    if len(kvs) > limit:
        out.append(f"{len(kvs)} rows, over the limit of {limit}")
    for k, v in kvs:
        if prev is not None and k <= prev:
            out.append(f"key {k!r} after {prev!r}: out of order or repeated")
        prev = k
        i = index_of(w, k)
        if i is None or not lo <= i < hi:
            out.append(f"key {k!r} is outside the range")
        else:
            got[i] = v
    # With the limit reached, the rows after the last one were not looked at.
    end = hi if len(kvs) < limit else max(got, default=lo - 1) + 1
    seen = {}
    for i in range(lo, end):
        if i in skip:
            continue
        problem, ver = check_read(
            seed, w, i, got.get(i), floors[i - lo], ceilings[i - lo], size
        )
        if problem:
            out.append(f"key {i}: {problem}")
        elif ver is not None:
            seen[i] = ver
    return out, seen


# ---- the ledger -------------------------------------------------------


class Slice:
    """One worker's keys. Only the owner writes `acked`, `tried`, `pending`
    and `dropped`; any reader raises `seen`. A list store is atomic under
    the interpreter lock, and a lost update to `seen` only loosens a check."""

    def __init__(self, keys, acked=None, dropped=()):
        self.acked = list(acked) if acked else [0] * keys
        self.tried = list(self.acked)
        self.seen = [0] * keys
        self.pending = set()
        self.dropped = set(dropped)


class Ledger:
    def __init__(self, seed, workers, keys, size, slices=None, segments=0):
        self.seed, self.workers, self.keys, self.size = seed, workers, keys, size
        self.slices = slices or [Slice(keys) for _ in range(workers)]
        self.segments = segments

    def shape(self):
        return {
            "seed": self.seed,
            "workers": self.workers,
            "keys": self.keys,
            "value_size": self.size,
        }

    def save(self, path):
        doc = dict(
            self.shape(),
            segments=self.segments,
            acked=[s.acked for s in self.slices],
            dropped=[sorted(s.dropped) for s in self.slices],
        )
        tmp = Path(str(path) + ".tmp")
        tmp.write_text(json.dumps(doc))
        os.replace(tmp, path)

    @classmethod
    def load(cls, path):
        d = json.loads(Path(path).read_text())
        slices = [
            Slice(d["keys"], a, x)
            for a, x in zip(d["acked"], d["dropped"], strict=True)
        ]
        return cls(
            d["seed"], d["workers"], d["keys"], d["value_size"], slices, d["segments"]
        )


class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.counts = {}
        self.failures = []
        self.failed = {"data": 0, "harness": 0, "heal": 0}

    def add(self, what, n=1):
        with self.lock:
            self.counts[what] = self.counts.get(what, 0) + n

    def fail(self, kind, detail):
        with self.lock:
            self.failed[kind] += 1
            if len(self.failures) < MAX_FAILURES_KEPT:
                self.failures.append(
                    {"kind": kind, "detail": detail, "at": round(time.time(), 1)}
                )
        print(f"FAILURE ({kind}): {detail}", flush=True)

    def snapshot(self):
        with self.lock:
            return dict(self.counts), dict(self.failed)


# ---- a worker ---------------------------------------------------------


class Worker(threading.Thread):
    """One client. `phase` events move it through: read everything back (a
    later segment only), load until `stop`, wait for the cluster to be whole
    again, settle its pending keys, read everything back."""

    def __init__(
        self, n, ledger, cmd, addrs, stats, stop, whole, verify_first, timeout_ms
    ):
        super().__init__(name=f"worker-{n}", daemon=True)
        self.n, self.ledger, self.cmd, self.addrs = n, ledger, cmd, addrs
        self.stats, self.stop_load, self.whole = stats, stop, whole
        self.verify_first, self.timeout_ms = verify_first, timeout_ms
        self.mine = ledger.slices[n]
        self.d = None
        self.ready = threading.Event()
        self.longest_gap = 0.0
        self.last_ack = None

    # -- driver --

    def call(self, op, **f):
        """The driver's reply, or None when the driver died (it is replaced,
        and the keys its unknown writes touched are dropped from the checks:
        a new driver is a new session, which cannot outrank the old one's
        writes still in flight)."""
        try:
            if self.d is None:
                self.d = kit.Driver(self.cmd, self.addrs, timeout_ms=self.timeout_ms)
            return self.d.call(op, **f)
        except (kit.Fail, RuntimeError, OSError, ValueError) as e:
            self.stats.fail("harness", f"{self.name}: driver failed on {op}: {e}")
            if self.d is not None:
                with contextlib.suppress(Exception):
                    self.d.close()
                self.d = None
            self.mine.dropped |= self.mine.pending
            self.mine.pending.clear()
            return None

    # -- operations --

    def write(self, i):
        m, lg = self.mine, self.ledger
        if i in m.dropped:
            return False
        v = m.tried[i] + 1
        m.tried[i] = v
        m.pending.add(i)
        k = key(self.n, i).hex()
        if is_delete(lg.seed, self.n, i, v):
            r = self.call("delete", key=k)
        else:
            r = self.call(
                "put", key=k, value=value(lg.seed, self.n, i, v, lg.size).hex()
            )
        if r is None:
            return False
        if r.get("ok"):
            m.acked[i] = v
            m.pending.discard(i)
            self.stats.add("write")
            now = time.monotonic()
            if self.last_ack is not None:
                self.longest_gap = max(self.longest_gap, now - self.last_ack)
            self.last_ack = now
            return True
        if r.get("error") == "unavailable":
            self.stats.add("write unavailable")
        else:
            self.stats.fail("data", f"{self.name}: write of key {i} v{v} refused: {r}")
        return False

    def get(self, w, i):
        """(True, bytes or None) for an answered read, else (False, None)."""
        r = self.call("get", key=key(w, i).hex())
        if r is None:
            return False, None
        if r.get("ok"):
            v = r.get("value")
            return True, None if v is None else bytes.fromhex(v)
        if r.get("error") == "unavailable":
            self.stats.add("read unavailable")
        else:
            self.stats.fail("data", f"{self.name}: read of {key(w, i)!r} refused: {r}")
        return False, None

    def read_own(self, i, what="own read"):
        m, lg = self.mine, self.ledger
        if i in m.pending or i in m.dropped:
            return True
        ok, got = self.get(self.n, i)
        if not ok:
            return False
        problem, _ = check_read(
            lg.seed, self.n, i, got, m.acked[i], m.acked[i], lg.size
        )
        if problem:
            self.stats.fail(
                "data", f"{self.name} {what}, key {key(self.n, i)!r}: {problem}"
            )
        self.stats.add(what)
        return True

    def read_other(self, w, i):
        o, lg = self.ledger.slices[w], self.ledger
        if i in o.dropped:
            return
        floor = max(o.acked[i], o.seen[i])
        ok, got = self.get(w, i)
        if not ok:
            return
        problem, ver = check_read(lg.seed, w, i, got, floor, o.tried[i], lg.size)
        if problem:
            self.stats.fail("data", f"{self.name} read of {key(w, i)!r}: {problem}")
        elif ver is not None and ver > o.seen[i]:
            o.seen[i] = ver
        self.stats.add("other read")

    def scan(self, w, lo, span, limit):
        o, lg = self.ledger.slices[w], self.ledger
        hi = min(lo + span, lg.keys)
        floors = [max(o.acked[i], o.seen[i]) for i in range(lo, hi)]
        r = self.call("scan", start=key(w, lo).hex(), end=key(w, hi).hex(), limit=limit)
        if r is None:
            return
        if not r.get("ok"):
            if r.get("error") == "unavailable":
                self.stats.add("scan unavailable")
            else:
                self.stats.fail("data", f"{self.name}: scan refused: {r}")
            return
        ceilings = [o.tried[i] for i in range(lo, hi)]
        kvs = [(bytes.fromhex(k), bytes.fromhex(v)) for k, v in r["kvs"]]
        problems, seen = check_scan(
            lg.seed, w, lo, hi, limit, kvs, floors, ceilings, lg.size, o.dropped
        )
        for p in problems:
            self.stats.fail(
                "data", f"{self.name} scan of worker {w} keys {lo}..{hi}: {p}"
            )
        for i, ver in seen.items():
            if ver > o.seen[i]:
                o.seen[i] = ver
        self.stats.add("scan")

    def step(self, rng):
        lg = self.ledger
        r = rng.random()
        i = rng.randrange(lg.keys)
        if self.mine.pending and r < 0.5:
            # Settle an unknown write first: its key is unread until then.
            self.write(next(iter(self.mine.pending)))
        elif r < 0.45:
            self.write(i)
        elif r < 0.70:
            self.read_own(i)
        elif r < 0.90:
            self.read_other(rng.randrange(lg.workers), i)
        else:
            span = rng.randrange(1, 50)
            limit = rng.choice((0, 1, span // 2, span, 1000))
            self.scan(rng.randrange(lg.workers), i, span, limit)

    # -- phases --

    def settle(self):
        """Write each pending key until a version is acknowledged."""
        end = time.monotonic() + SETTLE_S
        for i in sorted(self.mine.pending):
            while not self.write(i) and i in self.mine.pending:
                if time.monotonic() > end:
                    self.stats.fail(
                        "harness", f"{self.name}: key {i} not settled in {SETTLE_S} s"
                    )
                    self.mine.pending.discard(i)
                    self.mine.dropped.add(i)
                    break
                time.sleep(0.2)

    def read_back(self, what):
        end = time.monotonic() + SETTLE_S + self.ledger.keys / 50
        for i in range(self.ledger.keys):
            while not self.read_own(i, what):
                if time.monotonic() > end:
                    self.stats.fail(
                        "harness", f"{self.name}: {what} gave up at key {i}"
                    )
                    return
                time.sleep(0.2)

    def run(self):
        try:
            if self.verify_first:
                self.read_back("read back after the restart")
            self.ready.set()
            rng = random.Random(f"{self.ledger.seed}/{self.ledger.segments}/{self.n}")
            while not self.stop_load.is_set():
                self.step(rng)
            self.whole.wait()
            self.settle()
            self.read_back("read back at the end")
        except Exception as e:  # a bug here must not pass as a quiet worker
            self.stats.fail("harness", f"{self.name} crashed: {e!r}")
        finally:
            self.ready.set()
            if self.d is not None:
                with contextlib.suppress(Exception):
                    self.d.close()


# ---- the cluster and its faults ---------------------------------------

STATUS = re.compile(r"node (\d+): term \d+ leader (\d+) applied (\d+) commit (\d+)")


def recv_exact(s, n):
    buf = b""
    while len(buf) < n:
        part = s.recv(n - len(buf))
        if not part:
            raise OSError("connection closed")
        buf += part
    return buf


def chaos(addr, cut, stall_ms, timeout=2.0):
    """Ask the node at `addr` to drop Raft traffic with nodes `cut` and to
    sleep `stall_ms` in every log sync (both empty: back to normal). True
    when the node said Ok. The request is kind 5 of the wire protocol:
    `count varint, node varint x count, stall_ms varint`."""
    host, port = addr.rsplit(":", 1)
    body = wire.varint(1) + b"\x05" + wire.varint(len(cut))
    body += b"".join(wire.varint(n) for n in cut) + wire.varint(stall_ms)
    with socket.create_connection((host, int(port)), timeout=timeout) as s:
        s.settimeout(timeout)
        s.sendall(wire.frame(wire.TAG_REQUEST, body))
        head = recv_exact(s, 5)
        payload = recv_exact(s, int.from_bytes(head[:4], "little") - 1)
    return head[4] == wire.TAG_RESPONSE and payload[:2] == b"\x01\x00"


class Cluster:
    def __init__(self, rkv, port, directory, nodes=3, ready_s=180):
        self.rkv, self.dir, self.nodes = rkv, Path(directory), nodes
        self.addrs = [f"127.0.0.1:{port + i * 100}" for i in range(nodes)]
        self.env = dict(
            os.environ,
            RKV=rkv,
            RKV_CLUSTER_DIR=str(self.dir),
            RKV_CLUSTER_PORT=str(port),
            RKV_CLUSTER_SYNC="1",
            RKV_CLUSTER_CHAOS="1",
            RKV_CLUSTER_READY_S=str(ready_s),
        )

    def sh(self, *args, check=True):
        return subprocess.run(
            ["bash", str(kit.CLUSTER), *map(str, args)],
            env=self.env,
            check=check,
            capture_output=True,
            text=True,
        ).stdout

    def view(self):
        """{node: (leader, applied, commit)} for the nodes that answered."""
        out = self.sh("status", check=False)
        return {
            int(n): (int(ld), int(a), int(c)) for n, ld, a, c in STATUS.findall(out)
        }

    def leader(self):
        leaders = [ld for ld, _, _ in self.view().values() if ld]
        return max(set(leaders), key=leaders.count) if leaders else None

    def wait_whole(self, bound_s):
        """Seconds until every node answers, all name one leader, and each
        has applied what was committed when they first agreed. None if that
        takes longer than `bound_s`."""
        t0, target = time.monotonic(), None
        while time.monotonic() - t0 < bound_s:
            v = self.view()
            if len(v) == self.nodes and len({ld for ld, _, _ in v.values()} - {0}) == 1:
                if all(ld for ld, _, _ in v.values()):
                    if target is None:
                        target = max(c for _, _, c in v.values())
                    if min(a for _, a, _ in v.values()) >= target:
                        return time.monotonic() - t0
            time.sleep(0.2)
        return None

    def rss_kb(self):
        out = {}
        for n in range(1, self.nodes + 1):
            with contextlib.suppress(OSError, ValueError, subprocess.SubprocessError):
                pid = int((self.dir / f"n{n}.pid").read_text())
                ps = subprocess.run(
                    ["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True
                )
                out[n] = int(ps.stdout.strip())
        return out

    def size_kb(self):
        du = subprocess.run(
            ["du", "-sk", str(self.dir)], capture_output=True, text=True
        )
        with contextlib.suppress(ValueError, IndexError):
            return int(du.stdout.split()[0])
        return None


def plan_fault(rng, nodes, leader, faults):
    """The next fault: (kind, node, seconds it lasts). Half of them hit the
    leader when there is one."""
    kind = rng.choice(faults)
    node = leader if leader and rng.random() < 0.5 else rng.randrange(1, nodes + 1)
    return kind, node, round(rng.uniform(2, 15), 1)


class Nemesis(threading.Thread):
    def __init__(self, cluster, rng, faults, quiet, bound_s, stats, log):
        super().__init__(name="nemesis", daemon=True)
        self.cluster, self.rng, self.faults, self.quiet = cluster, rng, faults, quiet
        self.bound_s, self.stats, self.log = bound_s, stats, log
        self.stop = threading.Event()
        self.events = []
        self.t0 = time.monotonic()

    def all_chaos(self, cut_for, stall_for, attempts=1):
        """Send every node its chaos setting; the nodes that did not take it."""
        left = list(range(1, self.cluster.nodes + 1))
        for _ in range(attempts):
            for n in list(left):
                with contextlib.suppress(OSError):
                    if chaos(self.cluster.addrs[n - 1], cut_for(n), stall_for(n)):
                        left.remove(n)
            if not left:
                break
            time.sleep(0.2)
        return left

    def inject(self, kind, node):
        c = self.cluster
        others = [n for n in range(1, c.nodes + 1) if n != node]
        if kind == "kill":
            c.sh("kill", node)
        elif kind == "pause":
            c.sh("pause", node)
        elif kind == "partition":
            return self.all_chaos(
                lambda n: others if n == node else [node], lambda n: 0
            )
        elif kind == "stall":
            return self.all_chaos(lambda n: [], lambda n: STALL_MS if n == node else 0)
        return []

    def heal(self, kind, node):
        if kind == "kill":
            self.cluster.sh("restart", node)
        elif kind == "pause":
            self.cluster.sh("cont", node)
        else:
            return self.all_chaos(lambda n: [], lambda n: 0, attempts=25)
        return []

    def run(self):
        try:
            while not self.stop.wait(self.rng.uniform(*self.quiet)):
                leader = self.cluster.leader()
                kind, node, secs = plan_fault(
                    self.rng, self.cluster.nodes, leader, self.faults
                )
                ev = {
                    "at_s": round(time.monotonic() - self.t0, 1),
                    "fault": kind,
                    "node": node,
                    "secs": secs,
                    # Whether the fault hit the leader, and the node's memory
                    # around it: a leader that falls behind must not grow.
                    "on_leader": leader == node,
                    "rss_kb_before": self.cluster.rss_kb().get(node),
                }
                try:
                    ev["not_injected_on"] = self.inject(kind, node)
                    self.stop.wait(secs)
                finally:
                    stuck = self.heal(kind, node)
                if stuck:
                    self.stats.fail(
                        "heal", f"{kind} on node {node}: nodes {stuck} kept it"
                    )
                took = self.cluster.wait_whole(self.bound_s)
                ev["whole_after_s"] = None if took is None else round(took, 2)
                ev["rss_kb_after"] = self.cluster.rss_kb().get(node)
                if took is None:
                    self.stats.fail(
                        "heal",
                        f"{kind} on node {node}: not whole {self.bound_s} s after the heal",
                    )
                self.events.append(ev)
                self.log.write(json.dumps(ev) + "\n")
                self.log.flush()
                self.stats.add(f"fault {kind}")
        except Exception as e:
            self.stats.fail("harness", f"nemesis crashed: {e!r}")


# ---- one segment ------------------------------------------------------


def run_segment(a):
    state, out = Path(a.state), Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    state.mkdir(parents=True, exist_ok=True)
    ledger_path = state / "ledger.json"
    cluster = Cluster(a.rkv, a.port, state / "cluster")
    drivers = a.driver or ["target/release/rkv-client-driver"]
    stats = Stats()
    first = not ledger_path.exists()
    if first:
        if cluster.dir.exists():
            sys.exit(
                f"{cluster.dir} exists but {ledger_path} does not: not a soak state"
            )
        ledger = Ledger(a.seed, a.workers, a.keys, a.value_size)
        cluster.sh("up", cluster.nodes)
    else:
        ledger = Ledger.load(ledger_path)
        want = Ledger(a.seed, a.workers, a.keys, a.value_size).shape()
        if ledger.shape() != want:
            sys.exit(
                f"the ledger was made with {ledger.shape()}, this run asks for {want}"
            )
        cluster.sh("resume")
    ledger.segments = a.segment
    t_start = time.time()
    stop, whole = threading.Event(), threading.Event()
    workers = [
        Worker(
            n,
            ledger,
            drivers[n % len(drivers)],
            cluster.addrs,
            stats,
            stop,
            whole,
            not first,
            a.timeout_ms,
        )
        for n in range(a.workers)
    ]
    nemesis = None
    rss_peak = {}
    try:
        for w in workers:
            w.start()
        for w in workers:
            w.ready.wait()
        read_back_s = time.time() - t_start
        faults = [f for f in a.faults.split(",") if f and f != "none"]
        bad = sorted(set(faults) - set(FAULTS))
        if bad:
            sys.exit(f"unknown faults {bad}; known: {FAULTS}")
        log = open(out / "faults.jsonl", "w")  # noqa: SIM115 (lives as long as the nemesis)
        if faults:
            rng = random.Random(f"{a.seed}/{a.segment}/nemesis")
            nemesis = Nemesis(
                cluster, rng, faults, (a.quiet_lo, a.quiet_hi), a.heal_bound, stats, log
            )
            nemesis.start()
        t_load = time.monotonic()
        end = t_load + a.minutes * 60
        last = {}
        while time.monotonic() < end:
            time.sleep(min(60, max(0.0, end - time.monotonic())))
            counts, failed = stats.snapshot()
            for n, kb in cluster.rss_kb().items():
                rss_peak[n] = max(rss_peak.get(n, 0), kb)
            delta = {
                k: v - last.get(k, 0)
                for k, v in counts.items()
                if not k.startswith("fault")
            }
            last = counts
            print(
                f"{(time.monotonic() - t_load) / 60:6.1f} min  last minute {delta}  "
                f"failures {failed}  rss kB {cluster.rss_kb()}  dir kB {cluster.size_kb()}",
                flush=True,
            )
        load_s = time.monotonic() - t_load
        stop.set()
        if nemesis:
            nemesis.stop.set()
            nemesis.join(timeout=a.heal_bound + 120)
        if cluster.wait_whole(a.heal_bound) is None:
            stats.fail(
                "heal",
                f"the cluster was not whole {a.heal_bound} s after the last fault",
            )
        whole.set()
        for w in workers:
            w.join(timeout=SETTLE_S * 4 + a.keys / 25)
            if w.is_alive():
                stats.fail("harness", f"{w.name} did not finish")
        ledger.segments = a.segment + 1
        ledger.save(ledger_path)
    finally:
        size_kb = cluster.size_kb()
        cluster.sh("halt", check=False)
    counts, failed = stats.snapshot()
    report = {
        "segment": a.segment,
        "params": dict(
            ledger.shape(),
            minutes=a.minutes,
            faults=a.faults,
            drivers=drivers,
            heal_bound_s=a.heal_bound,
            quiet_s=[a.quiet_lo, a.quiet_hi],
        ),
        "started": round(t_start),
        "load_s": round(load_s, 1),
        "read_back_after_restart": not first,
        "read_back_after_restart_s": round(read_back_s, 1) if not first else None,
        "counts": counts,
        "failed": failed,
        "failures": stats.failures,
        "faults": nemesis.events if nemesis else [],
        "slowest_whole_after_s": max(
            (e["whole_after_s"] or 0 for e in (nemesis.events if nemesis else [])),
            default=None,
        ),
        "longest_write_gap_s": round(max(w.longest_gap for w in workers), 2),
        "dropped_keys": sum(len(s.dropped) for s in ledger.slices),
        "versions_acknowledged": sum(sum(s.acked) for s in ledger.slices),
        "node_rss_peak_kb": rss_peak,
        "cluster_dir_kb": size_kb,
        "verdict": "pass" if not any(failed.values()) else "FAIL",
    }
    (out / "soak.json").write_text(json.dumps(report, indent=1) + "\n")
    print(
        f"SOAK segment {a.segment}: {report['verdict']}  load {load_s:.0f} s  {counts}  "
        f"failures {failed}"
    )
    return 1 if failed["data"] else 2 if any(failed.values()) else 0


# ---- the summary ------------------------------------------------------


def summarize(directory, planned=None):
    """Add up the segments' reports. A segment that is planned but has no
    report (its job died, or the chain stopped before it) fails the soak."""
    reports = sorted(
        (json.loads(p.read_text()) for p in Path(directory).glob("*/soak.json")),
        key=lambda r: r["segment"],
    )
    counts, failed = {}, {}
    for r in reports:
        for k, v in r["counts"].items():
            counts[k] = counts.get(k, 0) + v
        for k, v in r["failed"].items():
            failed[k] = failed.get(k, 0) + v
    have = [r["segment"] for r in reports]
    missing = [s for s in range(planned or 0) if s not in have]
    ok = bool(reports) and not missing and all(r["verdict"] == "pass" for r in reports)
    return {
        "segments": have,
        "segments_planned": planned,
        "segments_missing": missing,
        "load_hours": round(sum(r["load_s"] for r in reports) / 3600, 2),
        "counts": counts,
        "failed": failed,
        "failures": [f for r in reports for f in r["failures"]][:MAX_FAILURES_KEPT],
        "faults": sum(len(r["faults"]) for r in reports),
        "restarts_read_back": sum(1 for r in reports if r["read_back_after_restart"]),
        "slowest_whole_after_s": max(
            (r["slowest_whole_after_s"] or 0 for r in reports), default=None
        ),
        "longest_write_gap_s": max(
            (r["longest_write_gap_s"] for r in reports), default=None
        ),
        "versions_acknowledged": reports[-1]["versions_acknowledged"] if reports else 0,
        "dropped_keys": reports[-1]["dropped_keys"] if reports else 0,
        "node_rss_peak_kb": max(
            (kb for r in reports for kb in r["node_rss_peak_kb"].values()), default=None
        ),
        "cluster_dir_kb": [r["cluster_dir_kb"] for r in reports],
        "verdict": "pass" if ok else "FAIL",
    }


def main():
    kit.exit_on_signals()
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--summarize", metavar="DIR")
    ap.add_argument(
        "--planned", type=int, help="with --summarize: segments there should be"
    )
    ap.add_argument("--state")
    ap.add_argument("--out", default="soak-out")
    ap.add_argument("--minutes", type=float, default=5)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--segment", type=int, default=0)
    ap.add_argument("--driver", action="append")
    ap.add_argument("--rkv", default="target/release/rkv")
    ap.add_argument("--port", type=int, default=27100)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--keys", type=int, default=20_000, help="per worker")
    ap.add_argument("--value-size", type=int, default=256)
    ap.add_argument("--faults", default=",".join(FAULTS))
    ap.add_argument(
        "--quiet-lo", type=float, default=20, help="seconds between faults, least"
    )
    ap.add_argument("--quiet-hi", type=float, default=60)
    ap.add_argument("--heal-bound", type=float, default=30)
    ap.add_argument(
        "--timeout-ms", type=int, default=10_000, help="a driver's own deadline"
    )
    a = ap.parse_args()
    if a.summarize:
        s = summarize(a.summarize, a.planned)
        print(json.dumps(s, indent=1))
        return 0 if s["verdict"] == "pass" else 1
    if not a.state:
        ap.error("--state is required")
    return run_segment(a)


if __name__ == "__main__":
    sys.exit(main())

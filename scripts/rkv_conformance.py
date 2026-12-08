"""Conformance kit for rkv clients (docs/protocol.md, "Conformance kit").

Starts a local 3-node cluster (scripts/rkv-cluster.sh), runs a client's
driver (the JSON-lines contract in src/bin/rkv-client-driver.rs), and checks
its answers through normal operation and faults:

  basic       put, get, overwrite, delete, empty and binary values, 1 MiB
  scan        bounded, unbounded, limit, empty range, key order
  redirect    the driver is given followers first and must find the leader
  crash       the leader is killed mid-run; every write still succeeds
  rejected    a key containing 00 00 is refused at once, not retried
  unavailable nothing listens: the driver gives up within its timeout
  retry       a proxy drops the reply to a committed put; while the driver
              retries, another client overwrites the key. A client that
              retries with the same session number leaves the newer value;
              one without sessions writes its old value again.

usage: python3 scripts/rkv_conformance.py --driver "<command>" [--rkv target/release/rkv]
       [--port 26100] [--only basic,scan,...] [--json out.json]
The driver command gets `--addrs a,b,c --timeout-ms N` appended. Exit 0 iff
every case passes. With --json, each failed case carries a `code` that does
not change with the wording: "retry-applied-twice" (the retry case caught a
client without a session), "inconclusive" (rerun), "driver-error" (the
driver crashed or said something unreadable), or "failed". The golden frames (docs/protocol-vectors.json) are the
other half of the kit: a client's own unit tests encode and decode each one.
"""

import argparse
import contextlib
import json
import os
import queue
import re
import shlex
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
CLUSTER = HERE / "rkv-cluster.sh"


class Driver:
    """One driver process: send a request line, read its reply line.

    A reply is waited for `GRACE_S` past the timeout the driver was given;
    a driver that says nothing by then fails its case and is killed, so a
    hung driver cannot hold the kit until the job's own limit.

    The command may be a wrapper (`uv run ...`, `cargo run -- ...`, a shell
    script) whose child is the real driver and holds the pipe. So the
    driver gets its own process group, and killing it kills the group."""

    GRACE_S = 15

    def __init__(self, cmd, addrs, timeout_ms=10_000):
        argv = shlex.split(cmd) + [
            "--addrs",
            ",".join(addrs),
            "--timeout-ms",
            str(timeout_ms),
        ]
        self.wait_s = timeout_ms / 1000 + self.GRACE_S
        self.p = subprocess.Popen(
            argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            bufsize=1,
            start_new_session=True,
        )
        # A thread owns the pipe, so a read can time out.
        self.lines = queue.Queue()
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()
        self.closed = False

    def _read(self):
        for line in self.p.stdout:
            self.lines.put(line)
        self.lines.put("")  # end of output

    def kill(self):
        """Kill the driver and whatever it started."""
        if self.closed:
            return  # reaped: its group id may belong to someone else by now
        # ProcessLookupError: the whole group has gone. PermissionError:
        # macOS's answer when the group holds only a dead, unreaped leader.
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(self.p.pid, signal.SIGKILL)

    def send(self, req):
        self.p.stdin.write(json.dumps(req) + "\n")
        self.p.stdin.flush()

    def recv(self):
        try:
            line = self.lines.get(timeout=self.wait_s)
        except queue.Empty:
            self.kill()
            raise Fail(f"the driver gave no reply in {self.wait_s:.0f} s") from None
        if not line:
            raise RuntimeError("driver exited")
        return json.loads(line)

    def call(self, op, **f):
        self.send({"op": op, **f})
        return self.recv()

    def put(self, k, v):
        return self.call("put", key=k.hex(), value=v.hex())

    def get(self, k):
        return self.call("get", key=k.hex())

    def close(self):
        if self.closed:
            return
        # Closing its input asks the driver to exit. A driver that died
        # mid-case leaves the failed request in the buffer, and the close
        # fails on it again.
        with contextlib.suppress(OSError):
            self.p.stdin.close()
        try:
            with contextlib.suppress(subprocess.TimeoutExpired):
                self.p.wait(timeout=5)
        finally:
            # Even after a clean exit: a wrapper can exit and leave its
            # child. And when a second Ctrl-C or signal ends the wait
            # early: the driver has its own process group, so nothing else
            # would stop it.
            self.kill()
        self.p.wait()
        self.closed = True
        # Closing the pipe would wait for the reader's read, and that read
        # ends only when every holder of the pipe has gone. If one outlived
        # the group, leave the pipe to the daemon thread.
        self.reader.join(timeout=2)
        if not self.reader.is_alive():
            self.p.stdout.close()


class Cluster:
    def __init__(self, rkv, port, tmp):
        self.env = dict(
            os.environ,
            RKV=rkv,
            RKV_CLUSTER_DIR=str(Path(tmp) / "c"),
            RKV_CLUSTER_PORT=str(port),
        )
        self.rkv = rkv
        self.port = port
        self.map = Path(tmp) / "c" / "shards.json"

    def sh(self, *args):
        return subprocess.run(
            ["bash", str(CLUSTER), *args],
            env=self.env,
            check=True,
            capture_output=True,
            text=True,
        ).stdout

    def up(self):
        self.addrs = self.sh("up", "3").strip().split(",")

    def addr(self, node):
        return self.addrs[node - 1]

    def leader(self, deadline_s=10):
        end = time.time() + deadline_s
        while time.time() < end:
            try:
                out = self.sh("status")
            except subprocess.CalledProcessError:
                out = ""
            m = re.search(r"leader (\d+)", out)
            if m and m.group(1) != "0":
                return int(m.group(1))
            time.sleep(0.1)
        raise RuntimeError("no leader")

    def rkv_put(self, k, v):
        subprocess.run(
            [self.rkv, "put", "--map", str(self.map), k, v],
            check=True,
            capture_output=True,
        )

    def rkv_get(self, k):
        return subprocess.run(
            [self.rkv, "get", "--map", str(self.map), k],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    def down(self):
        try:
            self.sh("down")
        except subprocess.CalledProcessError:
            pass


class Fail(Exception):
    """A failed case. `code` is a stable name for the reason, for a caller
    that checks why a case failed (a negative control); the message is for
    people and may be reworded."""

    def __init__(self, what, code="failed"):
        super().__init__(what)
        self.code = code


def expect(cond, what, code="failed"):
    if not cond:
        raise Fail(what, code)


def ok(r, what):
    expect(r.get("ok") is True, f"{what}: {r}")
    return r


def case_basic(cl, cmd):
    d = Driver(cmd, cl.addrs)
    try:
        ok(d.put(b"b/k1", b"v1"), "put")
        expect(ok(d.get(b"b/k1"), "get")["value"] == b"v1".hex(), "get after put")
        expect(
            ok(d.get(b"b/missing"), "get missing")["value"] is None,
            "a missing key reads as null",
        )
        ok(d.put(b"b/k1", b"v2"), "overwrite")
        expect(d.get(b"b/k1")["value"] == b"v2".hex(), "get after overwrite")
        ok(d.put(b"b/empty", b""), "empty value")
        expect(
            d.get(b"b/empty")["value"] == "", "an empty value reads as empty, not null"
        )
        binary = bytes(range(1, 256)) + b"\x00\x01\x00"  # single zero bytes are fine
        ok(d.put(b"b/bin\x00x", binary), "binary key and value")
        expect(d.get(b"b/bin\x00x")["value"] == binary.hex(), "binary round trip")
        big = os.urandom(1 << 20).replace(b"\x00\x00", b"\x00\x01")
        ok(d.put(b"b/big", big), "1 MiB value")
        expect(d.get(b"b/big")["value"] == big.hex(), "1 MiB round trip")
        ok(d.call("delete", key=b"b/k1".hex()), "delete")
        expect(d.get(b"b/k1")["value"] is None, "get after delete")
    finally:
        d.close()


def case_scan(cl, cmd):
    d = Driver(cmd, cl.addrs)
    try:
        keys = [f"s/{i:02d}".encode() for i in range(10)]
        for i, k in enumerate(reversed(keys)):
            ok(d.put(k, str(i).encode()), "put")

        def scan(start, end, limit):
            r = ok(
                d.call(
                    "scan",
                    start=start.hex(),
                    end=None if end is None else end.hex(),
                    limit=limit,
                ),
                "scan",
            )
            return [bytes.fromhex(k) for k, _ in r["kvs"]]

        expect(scan(b"s/03", b"s/07", 100) == keys[3:7], "bounded scan [s/03, s/07)")
        expect(scan(b"s/", b"s0", 100) == keys, "every key, in key order")
        expect(scan(b"s/05", None, 100)[:5] == keys[5:], "unbounded end")
        expect(scan(b"s/", b"s0", 3) == keys[:3], "limit 3")
        expect(scan(b"s/", b"s0", 0) == [], "limit 0 returns no rows")
        expect(scan(b"s/x", b"s/y", 10) == [], "empty range")
        r = ok(d.call("scan", start=b"s/09".hex(), end=b"s0".hex(), limit=1), "scan")
        expect(r["kvs"] == [[b"s/09".hex(), b"0".hex()]], "values come with keys")
    finally:
        d.close()


def case_redirect(cl, cmd):
    lead = cl.leader()
    order = [a for i, a in enumerate(cl.addrs, 1) if i != lead] + [cl.addr(lead)]
    d = Driver(cmd, order)
    try:
        ok(d.put(b"r/k", b"v"), "put through a follower first")
        expect(d.get(b"r/k")["value"] == b"v".hex(), "get")
    finally:
        d.close()


def case_crash(cl, cmd):
    d = Driver(cmd, cl.addrs, timeout_ms=20_000)
    try:
        for i in range(10):
            ok(d.put(f"c/{i}".encode(), b"before"), "put before the crash")
        lead = cl.leader()
        cl.sh("kill", str(lead))
        for i in range(10, 30):
            ok(d.put(f"c/{i}".encode(), b"after"), f"put {i} with the leader down")
        cl.sh("restart", str(lead))
        for i in range(30):
            want = b"before" if i < 10 else b"after"
            expect(
                d.get(f"c/{i}".encode())["value"] == want.hex(),
                f"c/{i} after the crash",
            )
    finally:
        d.close()


def case_rejected(cl, cmd):
    d = Driver(cmd, cl.addrs, timeout_ms=10_000)
    try:
        t = time.time()
        r = d.put(b"bad\x00\x00key", b"v")
        took = time.time() - t
        expect(
            r.get("ok") is False and r.get("error") == "rejected",
            f"a 00 00 key is rejected: {r}",
        )
        expect(
            took < 2, f"rejected at once, not retried until the deadline ({took:.1f} s)"
        )
        ok(d.put(b"after/rejected", b"v"), "the client still works")
    finally:
        d.close()


def case_unavailable(cl, cmd):
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    dead = f"127.0.0.1:{s.getsockname()[1]}"
    s.close()  # nothing listens there now
    d = Driver(cmd, [dead], timeout_ms=2_000)
    try:
        t = time.time()
        r = d.get(b"k")
        took = time.time() - t
        expect(
            r.get("ok") is False and r.get("error") == "unavailable",
            f"unavailable: {r}",
        )
        expect(took < 6, f"gave up near its 2 s timeout ({took:.1f} s)")
    finally:
        d.close()


class DropFirstPutReply:
    """A TCP proxy to one server. It forwards frames both ways, but the first
    `Ok` reply to a Put is dropped and the client's connection closed; then
    new connections wait until `release` is set. Only an `Ok` is dropped: a
    Put answered `Timeout` or `NotLeader` may not have been applied, and
    the case needs a put that was."""

    def __init__(self, target):
        self.target = target
        self.ls = socket.socket()
        self.ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.ls.bind(("127.0.0.1", 0))
        self.ls.listen(16)
        self.addr = f"127.0.0.1:{self.ls.getsockname()[1]}"
        self.applied = threading.Event()
        self.release = threading.Event()
        self.dropped = False
        self.passed_not_leader = False
        threading.Thread(target=self.accept, daemon=True).start()

    @staticmethod
    def read_frame(s):
        hdr = b""
        while len(hdr) < 4:
            c = s.recv(4 - len(hdr))
            if not c:
                return None
            hdr += c
        n = int.from_bytes(hdr, "little")
        body = b""
        while len(body) < n:
            c = s.recv(n - len(body))
            if not c:
                return None
            body += c
        return hdr + body

    def accept(self):
        while True:
            try:
                c, _ = self.ls.accept()
            except OSError:
                return
            threading.Thread(target=self.serve, args=(c,), daemon=True).start()

    def serve(self, c):
        if self.dropped:
            self.release.wait(30)
        host, port = self.target.rsplit(":", 1)
        u = socket.create_connection((host, int(port)))
        try:
            while True:
                f = self.read_frame(c)
                if f is None:
                    return
                u.sendall(f)
                is_put = f[4] == 2 and self._kind(f[5:]) == 1
                r = self.read_frame(u)
                if r is None:
                    return
                if r[4] == 3 and self._body(r[5:]) == 4:
                    self.passed_not_leader = True
                put_ok = is_put and r[4] == 3 and self._body(r[5:]) == 0
                if put_ok and not self.dropped:
                    self.dropped = True
                    self.applied.set()
                    return  # drop the reply, close the client's connection
                c.sendall(r)
        except OSError:
            return
        finally:
            c.close()
            u.close()

    @staticmethod
    def _skip_varint(b):
        i = 0
        while b[i] & 0x80:
            i += 1
        return i + 1

    def _kind(self, payload):
        return payload[self._skip_varint(payload)]

    def _body(self, payload):
        return payload[self._skip_varint(payload)]


def case_retry(cl, cmd):
    lead = cl.leader()
    px = DropFirstPutReply(cl.addr(lead))
    d = Driver(cmd, [px.addr], timeout_ms=20_000)
    try:
        d.send({"op": "put", "key": b"x/k".hex(), "value": b"old".hex()})
        # Set once the server answered Ok: the put is applied, its reply dropped.
        expect(px.applied.wait(10), "the put was applied")
        cl.rkv_put("x/k", "new")  # another client overwrites it
        expect(cl.rkv_get("x/k") == "new", "the overwrite is in")
        px.release.set()  # now the driver's retry goes through
        r = d.recv()
        if px.passed_not_leader:
            raise Fail("inconclusive: leadership moved during the case (rerun)", "inconclusive")
        ok(r, "the retried put succeeds")
        got = cl.rkv_get("x/k")
        expect(
            got == "new",
            f"x/k is {got!r}: the retry was applied again, so the client does not keep its session number across retries",
            "retry-applied-twice",
        )
    finally:
        d.close()


CASES = {
    "basic": case_basic,
    "scan": case_scan,
    "redirect": case_redirect,
    "crash": case_crash,
    "rejected": case_rejected,
    "unavailable": case_unavailable,
    "retry": case_retry,
}


def exit_on_signals():
    """A closed terminal or a cancelled job unwinds like Ctrl-C does, so each
    case's `finally` closes its driver and the cluster comes down. A driver
    has its own process group and would not get the signal itself."""

    def leave(signum, _frame):
        sys.exit(128 + signum)

    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, leave)


def main():
    exit_on_signals()
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--driver", required=True)
    ap.add_argument("--rkv", default="target/release/rkv")
    ap.add_argument("--port", type=int, default=26100)
    ap.add_argument("--only", default="")
    ap.add_argument("--json")
    a = ap.parse_args()
    names = [n for n in (a.only.split(",") if a.only else CASES) if n]
    results = []
    with tempfile.TemporaryDirectory() as tmp:
        cl = Cluster(a.rkv, a.port, tmp)
        cl.up()
        try:
            for n in names:
                t = time.time()
                try:
                    CASES[n](cl, a.driver)
                    res = {"case": n, "ok": True}
                except Fail as e:
                    res = {"case": n, "ok": False, "code": e.code, "why": str(e)}
                except Exception as e:  # a driver that crashed fails its case
                    res = {
                        "case": n,
                        "ok": False,
                        "code": "driver-error",
                        "why": f"{type(e).__name__}: {e}",
                    }
                res["secs"] = round(time.time() - t, 2)
                results.append(res)
                print(
                    ("PASS " if res["ok"] else "FAIL ")
                    + n
                    + ("" if res["ok"] else ": " + res["why"]),
                    flush=True,
                )
        finally:
            cl.down()
    if a.json:
        Path(a.json).write_text(
            json.dumps({"driver": a.driver, "results": results}, indent=1) + "\n"
        )
    bad = [r for r in results if not r["ok"]]
    print(f"{len(results) - len(bad)}/{len(results)} cases pass")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()

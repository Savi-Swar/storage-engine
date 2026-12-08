"""Tests for the parts of the conformance kit that need no cluster."""

import os
import socket
import sys
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import protocol_vectors as pv
import rkv_conformance as kit

ECHO = f'{sys.executable} -I -c "import sys\nfor _ in sys.stdin: print(\'{{\\"ok\\": true}}\', flush=True)" --'
SILENT = f'{sys.executable} -I -c "import time; time.sleep(60)" --'


class DriverTest(unittest.TestCase):
    def test_a_reply_is_read(self):
        d = kit.Driver(ECHO, ["127.0.0.1:1"])
        self.addCleanup(d.close)
        self.assertEqual(d.call("get", key="6b"), {"ok": True})

    def test_a_driver_that_says_nothing_fails_its_case_and_is_killed(self):
        d = kit.Driver(SILENT, ["127.0.0.1:1"], timeout_ms=100)
        self.addCleanup(d.close)
        d.wait_s = 0.3
        t = time.monotonic()
        with self.assertRaises(kit.Fail) as e:
            d.call("get", key="6b")
        self.assertLess(time.monotonic() - t, 5)
        self.assertIn("no reply", str(e.exception))
        self.assertIsNotNone(d.p.wait(timeout=5))

    def test_a_wrapped_driver_is_killed_with_its_child(self):
        # The shape of `uv run ...` or a shell script: the process started
        # is a wrapper, and its child holds the pipe.
        d = kit.Driver("sh -c 'sleep 60; true'", ["127.0.0.1:1"], timeout_ms=100)
        d.wait_s = 0.3
        with self.assertRaises(kit.Fail):
            d.call("get", key="6b")
        t = time.monotonic()
        d.close()
        self.assertLess(time.monotonic() - t, 3)
        # The child has gone too: the reader saw the pipe's end.
        self.assertFalse(d.reader.is_alive())
        self.assertTrue(d.p.stdout.closed)

    def test_a_wrapper_that_exits_does_not_leave_its_child(self):
        # The wrapper exits at once; its child holds the pipe for a minute.
        d = kit.Driver("sh -c 'sleep 60 & exit 0'", ["127.0.0.1:1"])
        self.assertEqual(d.p.wait(timeout=5), 0)
        t = time.monotonic()
        d.close()
        self.assertLess(time.monotonic() - t, 3)
        self.assertFalse(d.reader.is_alive())

    def test_the_wait_is_the_drivers_timeout_plus_the_grace(self):
        d = kit.Driver(ECHO, ["127.0.0.1:1"], timeout_ms=4_000)
        self.addCleanup(d.close)
        self.assertEqual(d.wait_s, 4 + kit.Driver.GRACE_S)
        self.assertGreater(kit.Driver.GRACE_S, 0)

    def test_a_driver_that_exits_is_an_error_not_a_hang(self):
        d = kit.Driver(f'{sys.executable} -I -c "pass" --', ["127.0.0.1:1"])
        self.addCleanup(d.close)
        with self.assertRaises(RuntimeError):
            d.recv()


class Upstream:
    """A server that answers the requests it gets with `replies`, in order."""

    def __init__(self, replies):
        self.replies = list(replies)
        self.ls = socket.socket()
        self.ls.bind(("127.0.0.1", 0))
        self.ls.listen(4)
        self.addr = f"127.0.0.1:{self.ls.getsockname()[1]}"
        threading.Thread(target=self.run, daemon=True).start()

    def run(self):
        while True:
            try:
                c, _ = self.ls.accept()
            except OSError:
                return
            threading.Thread(target=self.serve, args=(c,), daemon=True).start()

    def serve(self, c):
        with c:
            while kit.DropFirstPutReply.read_frame(c) is not None:
                c.sendall(self.replies.pop(0))


def connect(addr):
    host, port = addr.rsplit(":", 1)
    s = socket.create_connection((host, int(port)), timeout=5)
    return s


PUT = pv.request(7, "put", {"key": b"k", "value": b"v"}, (1, 1))
GET = pv.request(8, "get", {"key": b"k"})


class ProxyTest(unittest.TestCase):
    def test_only_an_ok_reply_to_a_put_is_dropped(self):
        timeout = pv.response(7, "timeout", {})
        ok = pv.response(7, "ok", {})
        value = pv.response(8, "value", {"value": b"v"})
        up = Upstream([value, timeout, ok, ok])
        px = kit.DropFirstPutReply(up.addr)
        c = connect(px.addr)
        # A read passes.
        c.sendall(GET)
        self.assertEqual(kit.DropFirstPutReply.read_frame(c), value)
        # A put answered Timeout may not have been applied: its reply passes.
        c.sendall(PUT)
        self.assertEqual(kit.DropFirstPutReply.read_frame(c), timeout)
        self.assertFalse(px.applied.is_set())
        # The put answered Ok was applied: its reply is dropped, the
        # connection closed.
        c.sendall(PUT)
        self.assertIsNone(kit.DropFirstPutReply.read_frame(c))
        self.assertTrue(px.applied.is_set())
        c.close()
        # A new connection waits for `release`, then everything passes.
        c = connect(px.addr)
        c.sendall(PUT)
        c.settimeout(0.3)
        with self.assertRaises(socket.timeout):
            c.recv(1)
        px.release.set()
        c.settimeout(5)
        self.assertEqual(kit.DropFirstPutReply.read_frame(c), ok)
        c.close()
        up.ls.close()
        px.ls.close()

    def test_a_not_leader_reply_is_noted(self):
        nl = pv.response(7, "not_leader", {"hint": None})
        up = Upstream([nl])
        px = kit.DropFirstPutReply(up.addr)
        c = connect(px.addr)
        c.sendall(PUT)
        self.assertEqual(kit.DropFirstPutReply.read_frame(c), nl)
        self.assertTrue(px.passed_not_leader)
        self.assertFalse(px.applied.is_set())
        c.close()
        up.ls.close()
        px.ls.close()


if __name__ == "__main__":
    unittest.main()

"""Tests for the parts of the conformance kit that need no cluster."""

import os
import signal
import socket
import subprocess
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

    def test_a_child_that_left_the_group_does_not_hold_close(self):
        # The driver's child starts its own session, so the group kill
        # misses it, and it keeps the pipe open for a few seconds more.
        # close() must not wait for it: it leaves the pipe to the reader.
        # The child answers one request once it has left the group, so the
        # kill below cannot come before the setsid.
        escapee = (
            f"{sys.executable} -I -c "
            '"import os, time\nif os.fork() == 0:\n    os.setsid()\n'
            "    print('{}', flush=True)\n    time.sleep(6)\n"
            'else:\n    time.sleep(60)" --'
        )
        d = kit.Driver(escapee, ["127.0.0.1:1"], timeout_ms=100)
        self.assertEqual(d.call("get", key="6b"), {})
        d.wait_s = 0.3
        with self.assertRaises(kit.Fail):
            d.call("get", key="6b")
        t = time.monotonic()
        d.close()
        self.assertLess(time.monotonic() - t, 4)
        self.assertTrue(d.reader.is_alive())
        self.assertFalse(d.p.stdout.closed)
        d.reader.join(timeout=10)  # the child exits and the pipe ends
        self.assertFalse(d.reader.is_alive())

    def test_a_second_interrupt_during_close_still_kills_the_driver(self):
        # The driver ignores the end of its input, so close() is inside its
        # 5-second wait when the second Ctrl-C lands. The wait raises, and
        # the driver (its own process group: the terminal's signal never
        # reaches it) must be killed on the way out.
        d = kit.Driver("sh -c 'sleep 60; true'", ["127.0.0.1:1"], timeout_ms=100)
        wait = d.p.wait

        def interrupted(timeout=None):
            if timeout is not None:
                raise KeyboardInterrupt
            return wait()

        d.p.wait = interrupted
        with self.assertRaises(KeyboardInterrupt):
            d.close()
        d.p.wait = wait
        self.assertEqual(d.p.wait(timeout=5), -signal.SIGKILL)
        # Its child went with it: the reader saw the pipe's end.
        d.reader.join(timeout=5)
        self.assertFalse(d.reader.is_alive())

    def test_closing_a_driver_that_died_mid_case_does_not_raise(self):
        # The driver answers once and exits; the kit sends again. The failed
        # send stays in the pipe's buffer, so close() meets it again, and
        # the driver is dead but not yet reaped. On macOS, killing a group
        # that holds only such a process is refused (EPERM, not ESRCH), so
        # this test bites there; on Linux it passes either way.
        once = f"{sys.executable} -I -c \"import sys; sys.stdin.readline(); print('{{}}', flush=True)\" --"
        d = kit.Driver(once, ["127.0.0.1:1"])
        self.assertEqual(d.call("get", key="6b"), {})
        d.reader.join(timeout=5)  # the driver has exited; nobody reaped it
        self.assertFalse(d.reader.is_alive())
        with self.assertRaises(OSError):
            for _ in range(3):  # the first write may still fit the pipe
                d.send({"op": "get", "key": "6b"})
                time.sleep(0.1)
        # Killing it now, and again, is not an error either.
        d.kill()
        d.kill()
        d.close()
        self.assertIsNotNone(d.p.returncode)
        # Once closed, both do nothing: the group id is no longer ours.
        d.kill()
        d.close()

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


class SignalTest(unittest.TestCase):
    def test_sigterm_and_sighup_unwind_through_finally(self):
        prog = (
            "import os, signal, sys, time\n"
            f"sys.path.insert(0, {HERE!r})\n"
            "import rkv_conformance as kit\n"
            "kit.exit_on_signals()\n"
            "try:\n"
            "    os.kill(os.getpid(), getattr(signal, sys.argv[1]))\n"
            "    time.sleep(10)\n"
            "finally:\n"
            "    print('unwound', flush=True)\n"
        )
        for name, code in (("SIGTERM", 143), ("SIGHUP", 129)):
            p = subprocess.run(
                [sys.executable, "-I", "-c", prog, name],
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            self.assertEqual((p.returncode, p.stdout), (code, "unwound\n"), p.stderr)

    def test_main_installs_the_handlers(self):
        # main() with the cluster's start replaced by a SIGTERM to itself:
        # with the handlers in, it unwinds and exits 143; without them the
        # signal kills it and nothing is printed.
        prog = (
            "import os, signal, sys, time\n"
            f"sys.path.insert(0, {HERE!r})\n"
            "import rkv_conformance as kit\n"
            "def up(self):\n"
            "    os.kill(os.getpid(), signal.SIGTERM)\n"
            "    time.sleep(10)\n"
            "kit.Cluster.up = up\n"
            "sys.argv = ['kit', '--driver', 'x']\n"
            "try:\n"
            "    kit.main()\n"
            "finally:\n"
            "    print('unwound', flush=True)\n"
        )
        p = subprocess.run(
            [sys.executable, "-I", "-c", prog],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        self.assertEqual((p.returncode, p.stdout), (143, "unwound\n"), p.stderr)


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



class ReasonCodes(unittest.TestCase):
    def test_a_failure_has_a_code_that_does_not_depend_on_its_wording(self):
        self.assertEqual(kit.Fail("anything").code, "failed")
        with self.assertRaises(kit.Fail) as e:
            kit.expect(False, "the retry was applied again", "retry-applied-twice")
        self.assertEqual(e.exception.code, "retry-applied-twice")
        self.assertEqual(str(e.exception), "the retry was applied again")
        kit.expect(True, "not raised", "retry-applied-twice")

if __name__ == "__main__":
    unittest.main()

"""The `checks` step of .github/workflows/try.yml, run against stub tools.

The step is the workflow's whole logic: which checks run, and the one line
each must print. A check that was asked for and silently did not run would
read as a pass, so these tests count the verdict lines.
"""

import os
import pathlib
import stat
import subprocess
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent


def step_script():
    """The `run: |` block of the step named `checks`."""
    lines = (ROOT / ".github/workflows/try.yml").read_text().splitlines()
    start = next(i for i, line in enumerate(lines) if line.strip() == "- name: checks")
    assert lines[start + 1].strip() == "run: |", lines[start + 1]
    body = []
    for line in lines[start + 2 :]:
        if line.strip() and not line.startswith(" " * 10):
            break
        body.append(line[10:])
    return "\n".join(body) + "\n"


STUB = """#!/bin/bash
# Stands in for cargo and python3: fails when an argument says FAILME.
echo "$(basename "$0") $*" >> "$STUB_CALLS"
case "$*" in *FAILME*) echo "test result: FAILED. 0 passed; 1 failed"; exit 101 ;; esac
echo "test result: ok. 1 passed; 0 failed"
"""


def run_step(try_file):
    """Run the step in an empty directory; return (exit code, output, stub calls, summary)."""
    with tempfile.TemporaryDirectory() as d:
        d = pathlib.Path(d)
        (d / "bin").mkdir()
        for tool in ("cargo", "python3"):
            f = d / "bin" / tool
            f.write_text(STUB)
            f.chmod(f.stat().st_mode | stat.S_IXUSR)
        (d / "work").mkdir()
        if try_file is not None:
            (d / "work" / ".try").write_bytes(try_file)
        env = dict(
            os.environ,
            PATH=f"{d / 'bin'}:{os.environ['PATH']}",
            GITHUB_STEP_SUMMARY=str(d / "summary"),
            STUB_CALLS=str(d / "calls"),
        )
        p = subprocess.run(
            # -e: the runner runs a `run:` block with `bash -e`.
            ["bash", "-e", "-c", step_script()],
            cwd=d / "work",
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        calls = (d / "calls").read_text().splitlines() if (d / "calls").exists() else []
        return p.returncode, p.stdout + p.stderr, calls, (d / "summary").read_text()


def verdicts(out):
    return [line for line in out.splitlines() if line.startswith("TRY ")]


FIXED = ["TRY ok fmt", "TRY ok clippy", "TRY ok script tests"]


class TryStep(unittest.TestCase):
    def test_without_a_try_file_the_whole_suite_runs(self):
        rc, out, calls, summary = run_step(None)
        self.assertEqual(rc, 0)
        self.assertEqual(verdicts(out), FIXED + ["TRY ok cargo test --release"])
        self.assertEqual(calls[-1], "cargo test --release")
        self.assertEqual(verdicts(summary), verdicts(out))

    def test_each_line_of_the_file_is_one_check(self):
        rc, out, calls, _ = run_step(
            b"# a comment\n--lib\n\n--test cluster split\n!true\n"
        )
        self.assertEqual(rc, 0)
        self.assertEqual(
            verdicts(out),
            FIXED
            + [
                "TRY ok cargo test --release --lib",
                "TRY ok cargo test --release --test cluster split",
                "TRY ok true",
            ],
        )
        self.assertIn("cargo test --release --test cluster split", calls)

    def test_a_last_line_without_a_newline_still_runs(self):
        _, out, _, _ = run_step(b"--lib\n--test a\n--test b")
        self.assertEqual(
            verdicts(out)[3:],
            [
                f"TRY ok cargo test --release {x}"
                for x in ("--lib", "--test a", "--test b")
            ],
        )

    def test_a_check_that_reads_stdin_does_not_eat_the_rest(self):
        _, out, _, _ = run_step(b"!cat > /dev/null\n--lib\n--test a\n")
        self.assertEqual(
            verdicts(out)[3:],
            [
                "TRY ok cat > /dev/null",
                "TRY ok cargo test --release --lib",
                "TRY ok cargo test --release --test a",
            ],
        )

    def test_a_failed_check_is_reported_and_the_step_still_succeeds(self):
        rc, out, _, summary = run_step(b"--test FAILME\n--lib\n")
        self.assertEqual(rc, 0)
        self.assertEqual(
            verdicts(out)[3:],
            [
                "TRY FAILED cargo test --release --test FAILME",
                "TRY ok cargo test --release --lib",
            ],
        )
        self.assertIn("TRY FAILED cargo test --release --test FAILME", summary)
        self.assertIn("test result: FAILED. 0 passed; 1 failed", out)

    def test_a_failed_command_with_no_known_failure_line_shows_the_end_of_its_log(self):
        # The command prints a word its own text does not hold.
        rc, out, _, _ = run_step(b"!printf 'the-%s-it-failed\\n' reason; exit 3\n")
        self.assertEqual(rc, 0)
        self.assertEqual(len(verdicts(out)[3:]), 1)
        self.assertTrue(verdicts(out)[3].startswith("TRY FAILED printf"))
        self.assertIn("the-reason-it-failed", out)

    def test_a_failed_unittest_run_shows_its_failure(self):
        # The failure is far above the end of the log, as in a real run.
        cmd = b"!printf 'FAIL: test_x (m.T)\\nAssertionError: 1 != 2\\n'; seq 1 60; exit 1\n"
        _, out, _, _ = run_step(cmd)
        after = out.split("TRY FAILED", 1)[1]
        self.assertIn("FAIL: test_x (m.T)", after)
        self.assertIn("AssertionError: 1 != 2", after)
        self.assertNotIn("\n60\n", after)


if __name__ == "__main__":
    unittest.main()

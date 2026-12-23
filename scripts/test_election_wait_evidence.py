"""results/election-wait-in-ticks/2026-12-23: the README's figures are the logs'.

Both tables, the mutant paragraph (rc, counts, quoted message), the two
quoted tick-share failures, the local shares, the loads and the cited
panic sites are read back from the committed files they name, so an
edit to either side that breaks the match fails here. The README's other
prose figures (election lengths, deadlines, factors) are not read.
"""

import os
import re
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
D = os.path.join(ROOT, "results/election-wait-in-ticks/2026-12-23")
BINARIES = ("admission", "slow_disk", "stale_read", "leader_status", "rebalance")
RESULT = re.compile(
    r"test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed; \d+ ignored; "
    r"\d+ measured; (\d+) filtered out; finished in ([\d.]+)s"
)


def text(name):
    with open(os.path.join(D, name)) as f:
        return f.read()


def result(name):
    """(passed, run, seconds) of the one test binary in a log."""
    rs = RESULT.findall(text(name))
    assert len(rs) == 1, (name, rs)
    p, f, _, s = rs[0]
    return int(p), int(p) + int(f), s


def prose():
    """The README with runs of whitespace (line wraps) as one space."""
    return re.sub(r"\s+", " ", text("README.md"))


def rcs():
    return dict(re.findall(r"^(\S+\.txt) rc=(\d+)", text("rc.txt"), re.M))


def readme_rows(header):
    """{binary: [cells]} of the README table whose header starts with header."""
    lines = text("README.md").splitlines()
    i = next(n for n, l in enumerate(lines) if l.startswith(header))
    rows = {}
    for l in lines[i + 2 :]:
        if not l.startswith("|"):
            break
        cells = [c.strip() for c in l.strip("|").split("|")]
        rows[cells[0]] = cells[1:]
    return rows


class ElectionWaitEvidence(unittest.TestCase):
    def test_slow_election_table_matches_the_logs(self):
        rows = readme_rows("| binary | before")
        self.assertEqual(set(rows), set(BINARIES))
        for b in BINARIES:
            before, after12, plain = rows[b]
            p, n, _ = result(f"before-12x-{b}.txt")
            self.assertTrue(before.startswith(f"{p} of {n}"), (b, before))
            self.assertLess(p, n, b)
            for cell, log in ((after12, f"after-12x-{b}.txt"), (plain, f"after-plain-{b}.txt")):
                p, n, s = result(log)
                self.assertEqual(p, n, log)
                self.assertEqual(cell, f"{p} of {n}, {s} s", log)

    def test_every_tick_table_matches_the_logs(self):
        rows = readme_rows("| binary | after, every tick 10x")
        self.assertEqual(set(rows), set(BINARIES))
        probes = {"admission": "25.63", "slow_disk": "22.39"}
        for b in BINARIES:
            p, n, s = result(f"after-10x-all-{b}.txt")
            cell = rows[b][0]
            self.assertTrue(cell.startswith(f"{p} of {n}, {s} s"), (b, cell))
            if p < n:
                pp, pn, ps = result(f"probe-10x-floor-off-{b}.txt")
                self.assertEqual((pp, pn), (1, 1), b)
                self.assertEqual(ps, probes[b])
                self.assertIn(f"the {'third' if n == 3 else 'second'} passes in {ps} s", cell)
                self.assertIn("ticks of", text(f"after-10x-all-{b}.txt"), b)

    def test_rc_file_has_each_mutant_and_10x_exit_status(self):
        rc = dict(re.findall(r"^(\S+\.txt) rc=(\d+)", text("rc.txt"), re.M))
        for name in (
            "mutant-bound-zero-admission.txt",
            "mutant-no-wait-12x-admission.txt",
            "mutant-no-wait-12x-leader_status.txt",
        ):
            self.assertEqual(rc[name], "101", name)
            p, n, _ = result(name)
            self.assertEqual(p, 0, name)
            self.assertGreater(n, 0, name)
        for b in BINARIES:
            name = f"after-10x-all-{b}.txt"
            p, n, _ = result(name)
            self.assertEqual(rc[name], "0" if p == n else "101", name)
        self.assertIn(
            "shard 0 has no leader after 2 ticks on every replica (bound 0)",
            text("mutant-bound-zero-admission.txt"),
        )
        self.assertIn("load averages: 3.44", text("rc.txt"))
        self.assertIn("load averages: 2.90", text("rc.txt"))

    def test_mutant_paragraph_matches_rc_and_logs(self):
        rc, readme = rcs(), prose()
        p, n, _ = result("mutant-bound-zero-admission.txt")
        msg = "shard 0 has no leader after 2 ticks on every replica (bound 0)"
        self.assertIn(msg, text("mutant-bound-zero-admission.txt"))
        self.assertIn(
            f"`ELECTION_ROUNDS = 0`: rc {rc['mutant-bound-zero-admission.txt']}, "
            f'admission {p} of {n}, failing at once with "{msg}"',
            readme,
        )
        pa, na, _ = result("mutant-no-wait-12x-admission.txt")
        pl, nl, _ = result("mutant-no-wait-12x-leader_status.txt")
        r1, r2 = rc["mutant-no-wait-12x-admission.txt"], rc["mutant-no-wait-12x-leader_status.txt"]
        self.assertEqual(r1, r2)
        self.assertIn(
            f"12x elections: rc {r1}, admission {pa} of {na} and leader_status {pl} of {nl} at their first request",
            readme,
        )

    def test_quoted_tick_share_failures_and_local_shares(self):
        readme = prose()
        for log, quote in (
            ("after-10x-all-admission.txt", "57 ticks of 572 due (0.100)"),
            ("after-10x-all-slow_disk.txt", "9 ticks of 82 due (0.109)"),
        ):
            self.assertIn(f"ran {quote} during", text(log), log)
            self.assertIn(quote, readme)
        for b, label in (("admission", "admission burst"), ("slow_disk", "slow_disk flood")):
            m = re.search(rf"TICK-SHARE {label}: ([\d.]+) \(.*floor ([\d.]+)\)", text(f"local-plain-tick-share-{b}.txt"))
            self.assertTrue(m, b)
            share, floor = re.escape(m.group(1)), re.escape(m.group(2))
            self.assertRegex(readme, rf"{b} {share} against (its )?{floor}\b")
            p, n, _ = result(f"local-plain-tick-share-{b}.txt")
            self.assertEqual(p, n, b)
            # The floor wherever the README quotes it.
            self.assertIn(f"({b}, floor {m.group(2)})", readme)
            self.assertRegex(readme, rf"{b}: every hosted run must read at least [\d.]+ \(.*?its {floor} floor")

    def test_loads_and_probe_rc_lines(self):
        loads = re.findall(r"^uptime: .*load averages: ([\d.]+) ", text("rc.txt"), re.M)
        self.assertEqual(len(loads), 2)
        readme = prose()
        self.assertIn(f"runs (one-minute average {loads[0]}) and of the floor-off probes ({loads[1]})", readme)
        rc = rcs()
        for b in ("admission", "slow_disk"):
            self.assertEqual(rc[f"probe-10x-floor-off-{b}.txt"], "0", b)

    def test_cited_panic_sites_are_in_the_cited_logs(self):
        readme = text("README.md")
        for log, site in (
            ("first-cut-12x-leader_status.txt", "tests/leader_status.rs:119"),
            ("first-cut-12x-rebalance.txt", "tests/rebalance.rs:1134"),
            ("second-cut-12x-rebalance.txt", "tests/rebalance.rs:1121"),
        ):
            self.assertIn(f"panicked at {site}:", text(log), log)
            self.assertIn(f"`{log}`: ", readme)
            self.assertIn(f"`{site}`", readme)

    def test_decision_lines_are_stated(self):
        readme = text("README.md")
        self.assertIn("admission: every hosted run must read at least 0.2", readme)
        self.assertIn("slow_disk: every hosted run must read at least 0.8", readme)


if __name__ == "__main__":
    unittest.main()

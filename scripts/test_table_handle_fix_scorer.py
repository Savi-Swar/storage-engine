"""score.py of results/memory/2027-01-01-table-handle-fix: the bounds of
plan.md, what makes a job void, and the memory check's conditions."""

import contextlib
import importlib.util
import io
import json
import pathlib
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
HERE = ROOT / "results" / "memory" / "2027-01-01-table-handle-fix"
spec = importlib.util.spec_from_file_location("table_handle_score", HERE / "score.py")
S = importlib.util.module_from_spec(spec)
spec.loader.exec_module(S)

COLUMNS = (
    "phase secs records resident live small block large cache_used unflushed L0 "
    "live_tables open_tables dead_open dead_disk compactions"
).split()


def row(w, x):
    """A row of the bench whose figures are all `x` times 1000."""
    if w == "read":
        return {"run": {"ops_per_sec": 1000 * x, "per_op": {"read": {"p99_us": 1000 * x}}}}
    return {"records": 1000 * x, "load": {"writes_per_sec": 1000 * x, "secs": 0.75}, "settle_secs": 0.25}


class Base(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.dir = pathlib.Path(t.name)

    def score(self, *argv):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = S.main([str(a) for a in argv])
        return rc, out.getvalue()


class Speed(Base):
    def job(self, name, head=lambda r, w: 1.0, skip=None, rc=lambda r, b, w: 0):
        d = self.dir / name
        (d / "rows").mkdir(parents=True)
        lines = []
        for r in range(1, 7):
            first = "base" if r % 2 else "head"
            for w in S.WORKLOADS:
                for b in ("base", "head"):
                    if (r, b, w) == skip:
                        continue
                    x = head(r, w) if b == "head" else 1.0
                    (d / "rows" / f"r{r}-{b}-{w}.json").write_text(json.dumps(row(w, x)))
                    lines.append(f"{r}\t{first}\t{b}\t{w}\t{rc(r, b, w)}\t{7 if b == 'base' else 0}")
        (d / "runs.tsv").write_text("\n".join(lines) + "\n")
        return d

    def test_equal_builds_pass_and_every_cell_is_judged(self):
        rc, out = self.score("ab", self.job("a"), self.job("b"))
        self.assertEqual(rc, 0, out)
        self.assertEqual(out.count("| ok |"), 12)
        self.assertIn("base 7, head 0", out)

    def test_a_loss_past_the_bound_in_one_order_alone_fails(self):
        for w, cells in (("f100", 1), ("f1000", 1), ("heavy", 2), ("read", 1)):
            slow = lambda r, x, w=w: 0.94 if x == w and r % 2 == 0 else 1.0  # noqa: E731
            rc, out = self.score("ab", self.job(f"a{w}", slow), self.job(f"b{w}", slow))
            self.assertEqual((rc, out.count("OVER THE BOUND")), (1, cells), out)

    def test_a_loss_at_the_bound_passes(self):
        even = lambda r, w: 0.95  # noqa: E731
        self.assertEqual(self.score("ab", self.job("a", even), self.job("b", even))[0], 0)

    def test_a_slower_read_tail_fails_and_a_faster_one_does_not(self):
        for x, want in ((1.11, 1), (1.10, 0)):
            tail = lambda r, w, x=x: x if w == "read" else 1.0  # noqa: E731
            rc, out = self.score("ab", self.job(f"a{x}", tail), self.job(f"b{x}", tail))
            self.assertEqual(rc, want, out)

    def test_the_two_jobs_are_pooled(self):
        slow = lambda r, w: 0.90  # noqa: E731
        rc, out = self.score("ab", self.job("a", slow), self.job("b", lambda r, w: 1.0))
        # Three ratios of 0.90 and three of 1.00: their median is 0.95.
        self.assertIn("0.9500 | 0.9000, 1.0000", out)
        self.assertEqual(rc, 0, out)

    def test_a_missing_or_failed_run_or_job_is_void(self):
        a = self.job("a")
        self.assertEqual(self.score("ab", a)[0], 2)
        self.assertEqual(self.score("ab", a, self.job("b", skip=(3, "head", "read")))[0], 2)
        bad = self.job("c", rc=lambda r, b, w: int((r, b, w) == (6, "base", "heavy")))
        self.assertEqual(self.score("ab", a, bad)[0], 2)


class Memory(Base):
    def job(self, rc=0, limit=S.LIMIT, swap=0, **top):
        d = self.dir / f"m{len(list(self.dir.iterdir()))}"
        (d / "rows").mkdir(parents=True)
        rows = ["\t".join(COLUMNS)]
        for i in range(12):
            x = dict.fromkeys(COLUMNS, 0)
            x.update(phase=("load", "settle", "read")[i // 4], records=S.RECORDS, live_tables=100, large=200, resident=700)
            if i == 5:
                x.update(top)
            if i == 11:
                x.update({k[5:]: v for k, v in top.items() if k.startswith("last_")})
            rows.append("\t".join(str(x[c]) for c in COLUMNS))
        (d / "rows" / "head.tsv").write_text("\n".join(rows) + "\n")
        for n, r in (("head", rc), ("base", 137)):
            (d / "rows" / f"{n}.cgroup").write_text(f"rc {r}\nmemory_max {limit}\nswap_max {swap}\n")
        return d

    def test_the_four_conditions(self):
        for top, rc in (
            ({}, 0),
            ({"dead_open": 2}, 0),
            ({"dead_open": 3}, 1),
            ({"large": 200.0}, 0),
            ({"large": 201.0}, 1),
            ({"resident": 1000}, 0),
            ({"resident": 1001}, 1),
            ({"last_records": S.RECORDS - 1}, 1),
            ({"last_phase": "settle"}, 1),
            ({"rc": 137}, 1),
        ):
            got, out = self.score("mem", self.job(**top))
            self.assertEqual((got, out.count("FAIL")), (rc, rc), (top, out))

    def test_no_limit_or_swap_is_void(self):
        self.assertEqual(self.score("mem", self.job(limit="max"))[0], 2)
        self.assertEqual(self.score("mem", self.job(swap="max"))[0], 2)


class Text(unittest.TestCase):
    def test_the_plan_and_the_scripts_say_what_the_scorer_does(self):
        plan = " ".join((HERE / "plan.md").read_text().split())
        for s in ("at or above **0.95**", "at or below **1.10**", "All 12 cells", "at most 2** in every", "1.6 MiB for each live table plus 40 MiB", "**1,000 MiB**", "1,610,612,736"):
            self.assertIn(s, plan)
        self.assertEqual((S.RATE_MIN, S.P99_MAX, S.DEAD_MAX, S.PER_TABLE_MIB, S.EXTRA_MIB, S.PEAK_MIB), (0.95, 1.10, 2, 1.6, 40, 1000))
        mem = (HERE / "mem.sh").read_text()
        self.assertIn(f"LIMIT={S.LIMIT}\n", mem)
        self.assertIn(f'"$DB/db" {S.RECORDS} 100 1000', mem)
        self.assertIn(f"for w in {' '.join(S.WORKLOADS)}; do", (HERE / "ab.sh").read_text())


if __name__ == "__main__":
    unittest.main()

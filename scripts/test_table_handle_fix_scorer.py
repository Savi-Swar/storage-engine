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


HEAD = "ab" * 20


def machine(d, sha=HEAD, base=S.BASE, size="full"):
    (d / "machine.txt").write_text(f"Model name: a CPU\nbase {base} head {sha} {size}\n")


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
            argv = [str(a) for a in argv]
            if argv[0] != "--dry" and len(argv[1]) != 40:
                argv.insert(1, HEAD)
            rc = S.main(argv)
        return rc, out.getvalue()


class Speed(Base):
    def job(self, name, head=lambda r, w: 1.0, skip=None, rc=lambda r, b, w: 0, settle=0.25, **built):
        d = self.dir / name
        (d / "rows").mkdir(parents=True)
        machine(d, **built)
        lines = []
        for r in range(1, 7):
            first = "base" if r % 2 else "head"
            for w in S.WORKLOADS:
                for b in ("base", "head"):
                    if (r, b, w) == skip:
                        continue
                    x = head(r, w) if b == "head" else 1.0
                    f = row(w, x)
                    if b == "head" and w != "read":
                        f["settle_secs"] = settle
                    (d / "rows" / f"r{r}-{b}-{w}.json").write_text(json.dumps(f))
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

    def test_a_longer_settle_alone_fails_the_settled_rate(self):
        # Base: 1000 records over 0.75 + 0.25 s. Head settles for longer.
        for settle, want, cells in ((0.35, 1, 2), (0.30, 0, 0)):
            a, b = (self.job(f"{n}{settle}", settle=settle) for n in "ab")
            rc, out = self.score("ab", a, b)
            self.assertEqual((rc, out.count("OVER THE BOUND")), (want, cells), out)
            for line in out.splitlines():
                self.assertFalse("OVER" in line and "settled" not in line, out)

    def test_another_commit_or_size_is_void(self):
        a = self.job("a")
        self.assertEqual(self.score("ab", a, self.job("b", sha="cd" * 20))[0], 2)
        self.assertEqual(self.score("ab", a, self.job("c", base="cd" * 20))[0], 2)
        self.assertEqual(self.score("ab", a, self.job("d", size="dry"))[0], 2)
        self.assertEqual(self.score("ab", a, a)[0], 2)
        same = [self.job(n, sha=S.BASE) for n in "ef"]
        self.assertEqual(self.score("ab", S.BASE, *same)[0], 2)
        (a / "machine.txt").unlink()
        self.assertEqual(self.score("ab", a, self.job("g"))[0], 2)

    def test_a_dry_job_scores_only_as_dry(self):
        a = self.job("a", size="dry")
        rc, out = self.score("--dry", "ab", HEAD, a, a)
        self.assertEqual(rc, 0, out)
        self.assertIn("not a result", out)
        self.assertEqual(self.score("ab", a, self.job("b", size="dry"))[0], 2)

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
    def job(self, rc=0, limit=S.LIMIT, swap=0, samples=12, peak=S.LIMIT, base_peak=S.LIMIT, size="full", **top):
        d = self.dir / f"m{len(list(self.dir.iterdir()))}"
        (d / "rows").mkdir(parents=True)
        machine(d, size=size)
        rows = ["\t".join(COLUMNS)]
        for i in range(12 - samples, 12):
            x = dict.fromkeys(COLUMNS, 0)
            x.update(phase=("load", "settle", "read")[i // 4], records=S.RECORDS[size], live_tables=100, large=200, resident=700)
            if i == 5:
                x.update(top)
            if i == 11:
                x.update({k[5:]: v for k, v in top.items() if k.startswith("last_")})
            rows.append("\t".join(str(x[c]) for c in COLUMNS))
        for n in ("head", "base"):
            (d / "rows" / f"{n}.tsv").write_text("\n".join(rows) + "\n")
        for n, r, p in (("head", rc, peak), ("base", 137, base_peak)):
            (d / "rows" / f"{n}.cgroup").write_text(f"rc {r}\nmemory_max {limit}\nswap_max {swap}\nmemory_peak {p}\n")
        return d

    def test_the_four_conditions(self):
        for top, rc in (
            ({}, 0),
            ({"dead_open": 2}, 0),
            ({"dead_open": 3}, 1),
            ({"large": 200.0}, 0),
            ({"large": 201.0}, 1),
            ({"large": 200.0, "live_tables": 99}, 1),
            ({"large": 360.0, "live_tables": 200}, 0),
            ({"large": 361.0, "live_tables": 200}, 1),
            ({"resident": 1000}, 0),
            ({"resident": 1001}, 1),
            ({"last_records": S.RECORDS["full"] - 1}, 1),
            ({"last_phase": "settle"}, 1),
            ({"rc": 137}, 1),
        ):
            got, out = self.score("mem", self.job(**top))
            self.assertEqual((got, out.count("FAIL")), (rc, rc), (top, out))

    def test_a_short_timeline_is_void(self):
        self.assertEqual(self.score("mem", self.job(samples=10))[0], 0)
        self.assertEqual(self.score("mem", self.job(samples=9))[0], 2)

    def test_memory_charged_elsewhere_is_void(self):
        for peak, want in ((699 * 2**20, 0), (699 * 2**20 - 1, 2), (4096, 2), (S.LIMIT + 1, 2)):
            self.assertEqual(self.score("mem", self.job(peak=peak))[0], want, peak)
            self.assertEqual(self.score("mem", self.job(base_peak=peak))[0], want, peak)

    def test_a_dry_job_scores_only_as_dry(self):
        d = self.job(size="dry")
        rc, out = self.score("--dry", "mem", HEAD, d)
        self.assertEqual(rc, 0, out)
        self.assertIn("not a result", out)
        self.assertEqual(self.score("mem", d)[0], 2)

    def test_another_commit_is_void(self):
        self.assertEqual(self.score("mem", "cd" * 20, self.job())[0], 2)

    def test_no_limit_or_swap_is_void(self):
        self.assertEqual(self.score("mem", self.job(limit="max"))[0], 2)
        self.assertEqual(self.score("mem", self.job(swap="max"))[0], 2)


class Committed(Base):
    def test_the_committed_runs_still_give_the_committed_verdicts(self):
        sha = "17e8bc9e0852e46d7ecc71077b3418ddb77ddc73"
        for part, jobs in (("ab", ("ab-1", "ab-2")), ("mem", ("mem",))):
            rc, out = self.score(part, sha, *(HERE / "runner" / j for j in jobs))
            self.assertEqual(rc, 0, out)
            self.assertEqual(out, (HERE / f"scored-{part}.txt").read_text())

    def test_the_outcome_holds_the_scored_table(self):
        plan = (HERE / "plan.md").read_text()
        for line in (HERE / "scored-ab.txt").read_text().splitlines():
            if line.startswith("|"):
                self.assertIn(line + "\n", plan)


class Text(unittest.TestCase):
    def test_the_plan_and_the_scripts_say_what_the_scorer_does(self):
        plan = " ".join((HERE / "plan.md").read_text().split())
        for s in ("at or above **0.95**", "at or below **1.10**", "All 12 cells", "at most 2** in every", "1.6 MiB for each live table plus 40 MiB", "**1,000 MiB**", "1,610,612,736"):
            self.assertIn(s, plan)
        self.assertEqual((S.RATE_MIN, S.P99_MAX, S.DEAD_MAX, S.PER_TABLE_MIB, S.EXTRA_MIB, S.PEAK_MIB), (0.95, 1.10, 2, 1.6, 40, 1000))
        mem = (HERE / "mem.sh").read_text()
        self.assertIn(f"LIMIT={S.LIMIT}\n", mem)
        self.assertIn('"$DB/db" "$RECORDS" 100 1000', mem)
        self.assertIn(f"\nRECORDS={S.RECORDS['full']}\n", mem)
        self.assertIn(f"|| RECORDS={S.RECORDS['dry']}\n", mem)
        self.assertIn(f"\nBASE={S.BASE}\n", (HERE / "common.sh").read_text())
        self.assertIn(f"for w in {' '.join(S.WORKLOADS)}; do", (HERE / "ab.sh").read_text())


if __name__ == "__main__":
    unittest.main()

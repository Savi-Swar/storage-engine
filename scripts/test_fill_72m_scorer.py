"""score.py of results/memory/2027-01-01-fill-72m: plan.md's three verdicts,
and what makes the job void."""

import contextlib
import importlib.util
import io
import pathlib
import re
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
HERE = ROOT / "results" / "memory" / "2027-01-01-fill-72m"
spec = importlib.util.spec_from_file_location("fill_72m_score", HERE / "score.py")
S = importlib.util.module_from_spec(spec)
spec.loader.exec_module(S)
SHA = "ab" * 20


class Verdicts(unittest.TestCase):
    def check(self, want, base, head):
        self.assertEqual(S.verdict(base, head)[0], want, (base, head))

    def test_within_needs_the_pool_and_each_order(self):
        self.check("within the bound", [400, 400, 400], [400, 400, 400])
        self.check("within the bound", [380, 380, 380], [400, 400, 400])  # 0.95
        # Head first is one pair: under the bound alone, it unsettles the job.
        self.check("not settled", [400, 379, 400], [400, 400, 400])
        # Base first is two pairs, 0.92 and 0.96: their median is 0.94.
        self.check("not settled", [368, 400, 384], [400, 400, 400])

    def test_within_needs_both_builds_steady(self):
        self.check("within the bound", [400, 420, 440], [400, 400, 400])
        self.check("not settled", [400, 420, 443], [400, 400, 400])
        self.check("not settled", [420, 420, 420], [400, 420, 443])

    def test_slower_needs_every_head_run_past_every_base_run(self):
        self.check("slower", [366, 366, 366], [407, 402, 405])
        self.check("slower", [300, 360, 330], [500, 361, 420])
        self.check("not settled", [366, 366, 403], [407, 402, 405])
        self.check("not settled", [366, 366, 402], [407, 402, 405])

    def test_a_loss_inside_the_bound_is_not_slower(self):
        self.check("within the bound", [390, 390, 390], [400, 400, 400])


class Job(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.dir = pathlib.Path(t.name)

    def job(self, load=lambda n: 400, settle=lambda n: 50, small=3, sha=SHA, **change):
        """`change` maps a run (`r2_head`) to fields of its files."""
        rows = self.dir / "rows"
        rows.mkdir(exist_ok=True)
        (self.dir / "machine.txt").write_text(f"Model name: a CPU\nbase {S.BASE} head {sha} full\n")
        runs = [(r, r[2:], S.BIG) for p in S.PAIRS for r in p[1:]]
        for name, build, limit in runs + [(r, r[8:], S.SMALL) for p in S.SMALL_PAIRS[:small] for r in p[1:]]:
            c = {"rc": 0, "build": build, "limit": limit, "swap": 0, "peak": 900 * 2**20, "records": S.RECORDS, "last": "read", "stopped": 0, "oom": 0}
            if name.startswith("small"):
                c.update(rc=137, last="settle", stopped=1)
            c.update(change.get("r" + name.replace("-", "_"), {}))
            (rows / f"{name}.cgroup").write_text(
                f"rc {c['rc']}\nbuild {c['build']}\nmemory_max {c['limit']}\nswap_max {c['swap']}\nmemory_peak {c['peak']}\n"
                f"stopped_after_load {c['stopped']}\noom_kill {c['oom']}\n"
            )
            a, b = load(name), load(name) + settle(name)
            t = [("load", 0, 5, 9), ("load", a - 1, 5, 800), ("settle", a, S.RECORDS, 800), ("settle", b - 1, S.RECORDS, 800)]
            t += [(c["last"], b, c["records"], 805), (c["last"], b + 9, c["records"], 805)]
            (rows / f"{name}.tsv").write_text(
                "phase\tsecs\trecords\tresident\n" + "".join("\t".join(map(str, x)) + "\n" for x in t)
            )
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = S.main([sha, str(self.dir)])
        return rc, out.getvalue()

    def test_equal_builds(self):
        rc, out = self.job()
        self.assertEqual(rc, 0, out)
        self.assertIn("load: within the bound: median 1.0000", out)
        self.assertIn("1.5 GiB, head first: load s base 400.0 head 400.0, ratio 1.0000", out)
        self.assertIn("1.5 GiB, no verdict: median 1.0000, a loss in every pair past the bound: False", out)

    def test_the_rate_is_base_seconds_over_head_seconds(self):
        rc, out = self.job(load=lambda n: 440 if "head" in n else 400)
        self.assertEqual(rc, 1, out)
        self.assertIn("load: slower: median 0.9091", out)

    def test_a_slower_settle_alone_decides(self):
        rc, out = self.job(settle=lambda n: 90 if "head" in n else 50)
        self.assertIn("load: within the bound", out)
        self.assertIn("settled: slower: median 0.9184", out)
        self.assertEqual(rc, 1, out)

    def test_each_run_sits_in_its_own_pair(self):
        # Only the head-first pair is slow.
        rc, out = self.job(load=lambda n: 440 if n == "3-head" else 400)
        self.assertIn("base first 1.0000, head first 0.9091", out)
        self.assertEqual(rc, 3, out)

    def test_a_bad_paired_run_is_void(self):
        for c in ({"rc": 137}, {"build": "base"}, {"limit": S.SMALL}, {"swap": "max"}, {"records": 1}, {"last": "settle"}, {"peak": 4096}, {"peak": S.BIG + 1}):
            self.assertEqual(self.job(r2_head=c)[0], 2, c)
            self.assertEqual(self.job(r3_head=c)[0], 2, c)
        self.assertEqual(self.job(r5_base={"rc": 137})[0], 2)

    def test_the_pairs_at_the_small_limit_decide_nothing(self):
        slow = lambda n: 440 if n.startswith("small") and "head" in n else 400  # noqa: E731
        for kw, want in (
            ({"small": 0}, "not used"),
            ({"load": slow}, "median 0.9091, a loss in every pair past the bound: True"),
            ({"load": slow, "small": 1}, "median 0.9091, a loss in every pair past the bound: True"),
            ({"load": lambda n: 440 if n in ("small-2-head", "small-3-head") else 400}, "every pair past the bound: False"),
            ({"load": lambda n: 404 if n.startswith("small") and "head" in n else 400}, "every pair past the bound: False"),
        ):
            rc, out = self.job(**kw)
            self.assertEqual(rc, 0, out)
            self.assertIn(want, out)
            for f in (self.dir / "rows").iterdir():
                f.unlink()

    def test_a_small_fill_counts_only_if_the_script_stopped_it(self):
        for c in ({"stopped": 0}, {"oom": 1}, {"records": 1}, {"limit": S.BIG}, {"build": "head"}):
            rc, out = self.job(rsmall_4_base=c)
            self.assertEqual(rc, 0, out)
            self.assertIn("small-4-base and small-3-head: not used", out)
            self.assertEqual(out.count(", ratio "), 2, out)

    def test_another_commit_is_void(self):
        self.job()
        for sha in ("cd" * 20, S.BASE, SHA[:7]):
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(S.main([sha, str(self.dir)]), 2)


class Text(unittest.TestCase):
    def test_the_plan_and_the_script_say_what_the_scorer_does(self):
        plan = " ".join((HERE / "plan.md").read_text().split())
        for s in ("is at least 0.95", "more than 10% of their median", "every head run took longer than every base run", "base then head, head then base, base then head", "less than 97 minutes old"):
            self.assertIn(s, plan)
        self.assertEqual((S.BOUND, S.SPREAD_MAX), (0.95, 0.10))
        sh = (HERE / "fill.sh").read_text()
        order = sh.split("for b in base head head base base head; do")
        self.assertEqual(len(order), 2)
        runs = [r for p in S.PAIRS for r in (p[1:] if p[0] == "base" else p[:0:-1])]
        self.assertEqual(runs, [f"{i + 1}-{b}" for i, b in enumerate("base head head base base head".split())])
        self.assertIn(f"\nBIG={S.BIG}\nSMALL={S.SMALL}\n", sh)
        self.assertEqual(sh.count(str(S.RECORDS)), 2)
        self.assertIn('for p in "base head" "head base" "base head"; do', sh)
        self.assertIn('run "small-$k-$b" "$b" "$SMALL" 72000000 load', sh)
        self.assertIn("-lt 5820 ]", sh)


class Committed(unittest.TestCase):
    """The run's committed files, and what plan.md's outcome says of them."""

    def test_the_score_regenerates_and_the_outcome_quotes_it(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = S.main(["4edad56b9cfd200aad01ed1bdb065d93a14a3217", str(HERE / "runner")])
        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue(), (HERE / "scored.txt").read_text())
        said = (HERE / "plan.md").read_text().split("\n## Outcome\n")[1]
        figures = re.findall(r"\b[01]\.\d{4}\b", out.getvalue())
        self.assertGreaterEqual(len(figures), 15)
        for f in figures:
            self.assertIn(f, said)

    def test_no_run_was_killed_for_memory(self):
        runs = sorted((HERE / "runner" / "rows").glob("*.cgroup"))
        self.assertEqual(len(runs), 15)
        for f in runs:
            self.assertRegex(f.read_text(), r"(?m)^oom_kill 0$", f.name)

    def test_deleted_tables_held_open(self):
        peak = {}
        for f in (HERE / "runner" / "rows").glob("*.tsv"):
            if f.name.startswith("try"):
                continue
            head, *rows = [x.split("\t") for x in f.read_text().splitlines()]
            i = head.index("dead_open")
            size = "small" if f.name.startswith("small") else "big"
            key = (size, f.stem.rpartition("-")[2])
            peak.setdefault(key, []).append(max(int(r[i]) for r in rows if len(r) == len(head)))
        self.assertEqual(peak["big", "head"] + peak["small", "head"], [0] * 6)
        said = (HERE / "plan.md").read_text().split("\n## Outcome\n")[1]
        for size in ("big", "small"):
            p = peak[size, "base"]
            self.assertIn(f"{min(p)} to {max(p)}", " ".join(said.split()))


if __name__ == "__main__":
    unittest.main()

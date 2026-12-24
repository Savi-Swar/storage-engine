"""Tests for results/amp-20/2026-12-24-retry/score.py: the retry's three
claims and its one added row check, on made-up rows. The cell rules are the
Dec 23 scorer's and are tested in test_amp20_score.py."""

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUN = ROOT / "results/amp-20/2026-12-24-retry"
spec = importlib.util.spec_from_file_location("amp20_retry_score", RUN / "score.py")
retry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(retry)
base = retry.base

RR = ("lsm-1-rr", "lsm-4-rr")


def row(cfg, wl, size, write, space, seed, slf=True):
    """A minimal ycsb row with the fields the scorers read."""
    r = {
        "engine": "rocksdb" if cfg == "rocksdb" else "lsm",
        "workload": wl,
        "ops": size,
        "records": 1_000_000,
        "value_size": 1000,
        "threads": 8,
        "seed": seed,
        "rocksdb_stats": "off" if cfg == "rocksdb" else None,
        "load": {"write_amplification": 2.5},
        "run": {
            "process_write_amplification": write,
            "space_amplification": space,
            "after_settle": {
                "process_write_amplification": write,
                "space_amplification": space,
                "bytes_written_total": 1_000_000_000,
                "process_bytes_written_total": 1_000_000_000,
                "disk_bytes": 900_000_000,
                "engine_stats": (
                    {"cfstats": "", "dbstats": ""}
                    if cfg == "rocksdb"
                    else {"levels": [[2, 400_000_000], [3, 500_000_000]]}
                ),
            },
        },
    }
    if cfg in base.LSM:
        r["compaction_threads"], r["compaction_pick"] = base.LSM[cfg]
        r["score_less_in_flight"] = slf
    return r


def attempt(wl, idx, write=None, space=None, slf=True):
    """One attempt; `write` and `space` map (size, cfg) to a ratio (default 1.10)."""
    rows = {}
    for size in base.SIZES:
        for cfg in base.CONFIGS:
            if cfg == "rocksdb":
                rows[(size, cfg)] = row(cfg, wl, size, 3.0, 1.0, idx)
            else:
                w = (write or {}).get((size, cfg), 1.10)
                s = (space or {}).get((size, cfg), 1.10)
                rows[(size, cfg)] = row(cfg, wl, size, 3.0 * w, 1.0 * s, idx, slf)
    return {"name": f"{wl}-{idx}", "workload": wl, "index": idx, "rows": rows, "positions": {}}


def full(**kw):
    return [attempt(wl, i, **kw) for wl in base.WORKLOADS for i in range(1, 7)]


class Claims(unittest.TestCase):
    def test_all_inside_meets_all_three(self):
        out = retry.score(full())
        self.assertTrue(out["score"]["row_met"])
        self.assertEqual(
            {k: (v["met"], v["cells_scored"]) for k, v in out["claims"].items()},
            {
                "primary": (True, 16),
                "default_configuration": (True, 4),
                "write_at_1m": (True, 8),
            },
        )

    def test_round_robin_above_at_10m_fails_only_the_primary(self):
        # The expected outcome: one round-robin run above the bar at 10M.
        att = full()
        att[2] = attempt("a", 3, write={(10_000_000, "lsm-1-rr"): 1.25})
        out = retry.score(att)
        c = out["claims"]
        self.assertFalse(out["score"]["row_met"])
        self.assertFalse(c["primary"]["met"])
        self.assertTrue(c["default_configuration"]["met"])
        self.assertTrue(c["write_at_1m"]["met"])
        self.assertEqual(
            [(x["config"], x["workload"], x["size"], x["figure"], x["status"]) for x in c["primary"]["cells"]],
            [("lsm-1-rr", "a", 10_000_000, "write", "fail")],
        )
        self.assertAlmostEqual(c["primary"]["cells"][0]["max"], 1.25)

    def test_the_default_configuration_is_one_thread_min_overlap(self):
        for cfg in base.LSM:
            att = full()
            att[7] = attempt("f", 2, write={(10_000_000, cfg): 1.21})
            c = retry.score(att)["claims"]
            self.assertEqual(c["default_configuration"]["met"], cfg != "lsm-1-min", cfg)
            self.assertFalse(c["primary"]["met"])

    def test_the_default_configuration_claim_reads_space_and_both_sizes(self):
        for size in base.SIZES:
            att = full()
            att[0] = attempt("a", 1, space={(size, "lsm-1-min"): 1.21})
            c = retry.score(att)["claims"]
            self.assertFalse(c["default_configuration"]["met"], size)
            self.assertEqual(c["default_configuration"]["cells"][0]["figure"], "space")

    def test_write_at_1m_reads_every_configuration_at_1m_on_write_only(self):
        for cfg in base.LSM:
            att = full()
            att[0] = attempt("a", 1, write={(1_000_000, cfg): 1.21})
            self.assertFalse(retry.score(att)["claims"]["write_at_1m"]["met"], cfg)
        att = full()
        att[0] = attempt("a", 1, write={(10_000_000, "lsm-4-rr"): 1.5}, space={(1_000_000, "lsm-4-rr"): 1.5})
        c = retry.score(att)["claims"]
        self.assertTrue(c["write_at_1m"]["met"])
        self.assertFalse(c["primary"]["met"])

    def test_an_incomplete_cell_does_not_meet_a_claim(self):
        att = [a for a in full() if (a["workload"], a["index"]) != ("f", 6)]
        c = retry.score(att)["claims"]
        for name in retry.CLAIMS:
            self.assertFalse(c[name]["met"], name)
        self.assertEqual({x["status"] for x in c["default_configuration"]["cells"]}, {"incomplete"})

    def test_no_attempts_meets_nothing(self):
        c = retry.score([])["claims"]
        self.assertFalse(any(v["met"] for v in c.values()))

    def test_a_met_secondary_never_makes_the_row_met(self):
        att = full(write={(10_000_000, cfg): 1.3 for cfg in RR})
        out = retry.score(att)
        self.assertTrue(out["claims"]["default_configuration"]["met"])
        self.assertTrue(out["claims"]["write_at_1m"]["met"])
        self.assertFalse(out["claims"]["primary"]["met"])
        self.assertFalse(out["score"]["row_met"])
        self.assertEqual(out["claims"]["primary"]["met"], out["score"]["row_met"])


class Rows(unittest.TestCase):
    def test_a_row_scored_whole_is_refused(self):
        for slf in (False, None):
            att = full()
            att[3] = attempt("a", 4, slf=slf)
            with self.assertRaises(retry.RowError):
                retry.score(att)

    def test_one_bad_row_in_any_position_is_refused(self):
        """One row of one attempt, in each of the 8 places an lsm row can
        be (2 sizes x 4 configurations), with the field false, null, a
        string, or missing: the whole score is refused each time."""
        places = [(size, cfg) for size in base.SIZES for cfg in base.LSM]
        self.assertEqual(len(places), 8)
        self.assertEqual({t for t, _ in base.LSM.values()}, {1, 4})
        for place in places:
            for bad in (False, None, "true", 1, "absent"):
                att = full()
                r = att[7]["rows"][place]
                if bad == "absent":
                    del r["score_less_in_flight"]
                else:
                    r["score_less_in_flight"] = bad
                with self.assertRaises(retry.RowError, msg=f"{place} {bad!r}") as e:
                    retry.score(att)
                self.assertIn(f"{place[0]}-{place[1]}", str(e.exception))
                self.assertIn(att[7]["name"], str(e.exception))

    def test_rows_without_the_field_are_refused(self):
        """Dec 23's rows have no such field: none of them may be scored
        here as if the levels had been scored less in flight."""
        att = full()
        for a in att:
            for (_, cfg), r in a["rows"].items():
                if cfg in base.LSM:
                    del r["score_less_in_flight"]
        with self.assertRaises(retry.RowError):
            retry.score(att)

    def test_rocksdb_rows_carry_no_such_field(self):
        att = full()
        self.assertNotIn("score_less_in_flight", att[0]["rows"][(1_000_000, "rocksdb")])
        retry.score(att)

    def test_scores_folders_as_the_job_leaves_them(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            for a in full():
                d = root / a["name"]
                (d / "rows").mkdir(parents=True)
                (d / "job.txt").write_text(f"{a['workload']} {a['index']}\n")
                (d / "commit.txt").write_text("abc\n")
                for (size, cfg), r in a["rows"].items():
                    (d / "rows" / f"{size}-{cfg}.json").write_text(json.dumps(r) + "\n")
            out_file = root / "out.json"
            self.assertEqual(retry.main([str(root), "--json", str(out_file), "--commit", "abc"]), 0)
            out = json.loads(out_file.read_text())
            self.assertTrue(out["claims"]["primary"]["met"])
            self.assertEqual(out["score"]["commit_mismatch"], [])
            self.assertEqual(len(out["score"]["attempts"]), 12)

    def test_the_table_names_each_claim(self):
        att = full(write={(10_000_000, "lsm-1-rr"): 1.3})
        text = retry.table(retry.score(att))
        self.assertIn("row met: False", text)
        self.assertIn("primary (16 cells, write and space): not met, 2 cell verdicts not pass", text)
        self.assertIn("default_configuration (4 cells, write and space): met", text)
        self.assertIn("write_at_1m (8 cells, write): met", text)


if __name__ == "__main__":
    unittest.main()

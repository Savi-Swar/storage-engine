"""Tests for results/backup-runner/2026-12-23-scored/outcome.md: its
generated block, score.json, the dispatch record, the frozen files, the
figures in its prose and the README's 1 TB row."""

import hashlib
import importlib.util
import json
import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from check_readme_numbers import up

RUN = ROOT / "results/backup-runner/2026-12-23-scored"
RUNS = ROOT / "results/backup-runner/2026-12-23-scored-runs"
spec = importlib.util.spec_from_file_location("backup_runner_outcome", RUN / "outcome.py")
outcome = importlib.util.module_from_spec(spec)
spec.loader.exec_module(outcome)
score = outcome.score

TEXT = (RUN / "outcome.md").read_text()
FLAT = " ".join(TEXT.split())
OUT = outcome.result()
# git blob ids at 7fc8040, the commit Verifier 1 cleared and the jobs ran at.
FROZEN_BLOBS = {
    "prediction.md": "452527616aea080e2d49e2b60d62185e3abbe6bf",
    "score.py": "755b138586124252f22f188bd3985d9745950c09",
    "job.sh": "0099bb7a0d7fddc20dd634d28d3e399ffdef12ef",
    "power.py": "c4a6a2e659059abad9d6756c271a6e0ac34cc393",
    "power.json": "b27483db0b913f01c440512575e4296d6aaca6c9",
}
CMD = "D_GIB=8 ROUNDS=3 IDX={} bash results/backup-runner/2026-12-23-scored/job.sh"


def sda(r):
    return "sda" in outcome.machine(r["attempt"])[1]


class Generated(unittest.TestCase):
    def test_block_is_outcome_py_output(self):
        got = re.search(r"<!-- BEGIN GENERATED \(outcome.py\) -->\n(.*)<!-- END GENERATED -->", TEXT, re.S).group(1)
        self.assertEqual(got, outcome.block(OUT))

    def test_score_json_is_the_frozen_scorer_output(self):
        self.assertEqual(json.loads((RUN / "score.json").read_text()), json.loads(json.dumps(OUT)))

    def test_frozen_files_unchanged(self):
        for name, blob in FROZEN_BLOBS.items():
            data = (RUN / name).read_bytes()
            self.assertEqual(hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest(), blob, name)


class Record(unittest.TestCase):
    def test_every_attempt_ran_once_at_the_commit_and_returned_0(self):
        rec = [line.split() for line in (RUNS / "attempts.txt").read_text().splitlines()]
        dirs = sorted(d.name for d in RUNS.iterdir() if d.is_dir())
        self.assertEqual(sorted(r[2] for r in rec), dirs)
        self.assertEqual(sorted(int(r[0]) for r in rec), [1, 2, 3, 4])
        for idx, tries, run, rc, _ in rec:
            self.assertEqual((tries, rc), ("1", "0"), run)
            off = json.loads((RUNS / run / "offload.json").read_text())
            self.assertEqual((off["rc"], off["commit"]), (0, outcome.COMMIT), run)
            self.assertRegex((RUNS / run / "offload.txt").read_text(), rf"(?m)^cmd: {re.escape(CMD.format(idx))}$")
            self.assertEqual((RUNS / run / "commit.txt").read_text().splitlines(), [outcome.COMMIT, f"IDX={idx}"])
            self.assertIn("test result: ok. 8 passed; 0 failed", (RUNS / run / "tests.txt").read_text())
        self.assertEqual((OUT["n_rounds"], OUT["n_runners"], OUT["excluded"]), (12, 4, []))


class Prose(unittest.TestCase):
    def test_verdicts(self):
        self.assertEqual(set(OUT["verdicts"].values()), {"met"})
        self.assertIn("All seven claims are met, and so is `all`.", FLAT)
        self.assertEqual(OUT["row_1tb"]["status"], "not measured")

    def test_device_figures(self):
        s = [r for r in OUT["rounds"] if sda(r)]
        n = [r for r in OUT["rounds"] if not sda(r)]
        self.assertEqual((len({r["attempt"] for r in s}), len({r["attempt"] for r in n})), (3, 1))
        rates = [r[k] for r in s for k in ("backup_mib_s", "restore_mib_s", "ceiling_mib_s")]
        self.assertIn(f"flat {min(rates):.1f} to {max(rates):.1f} MiB/s", FLAT)
        self.assertLessEqual(max(r["ceiling_spread"] for r in s), 0.003)
        v = [r["verify_mib_s"] for r in s]
        self.assertIn(f"at {min(v):.1f} to {max(v):.1f} MiB/s", FLAT)
        b = [f"{r['backup_mib_s']:.1f}" for r in sorted(n, key=lambda r: r["round"])]
        self.assertIn(f"(backup {b[0]}, {b[1]}, {b[2]} MiB/s)", FLAT)
        self.assertIn(f"up to {round(100 * max(r['ceiling_spread'] for r in n))}% within", FLAT)
        self.assertIn(f"({OUT['median_backup_mib_s']:.1f} and {OUT['median_restore_mib_s']:.1f} MiB/s)", FLAT)

    def test_ratio_share_and_tail_figures(self):
        s = [r for r in OUT["rounds"] if sda(r)]
        n = [r for r in OUT["rounds"] if not sda(r)]
        rb = [r["backup_over_ceiling"] for r in s]
        rs = [r["restore_over_ceiling"] for r in s]
        self.assertIn(f"backup over ceiling was {min(rb):.3f} to {max(rb):.3f} and restore {min(rs):.3f} to {max(rs):.3f}", FLAT)
        apart = sum(abs(1 - r["restore_over_ceiling"]) > r["ceiling_spread"] for r in OUT["rounds"])
        self.assertIn(f"restore differs from 1 in {apart} of 12 rounds", FLAT)
        self.assertIn(f"({OUT['lowest_over_ceiling']['backup']:.3f}, IDX 1 round 1)", FLAT)
        io = [r["io_share"] for r in s]
        self.assertIn(f"Read and sync took {min(io):.2f} to {max(io):.2f}", FLAT)
        self.assertIn(f"and {min(r['io_share'] for r in n):.2f} on the NVMe one", FLAT)
        self.assertIn(f"read + sync share, {min(io):.4f} (IDX 4 round 3)", FLAT)
        self.assertIn(f"paused at most {1000 * max(r['pause_secs'] for r in OUT['rounds']):.1f} ms", FLAT)
        raw = min(r[f"{k}_last_quarter_mib_s"] / r[f"{k}_mib_s"] for r in OUT["rounds"] for k in ("backup", "restore"))
        self.assertIn(f"lowest raw last-quarter ratio was {raw:.3f}", FLAT)
        adj = [r[f"{k}_tail_adjusted_mib_s"] / r[f"{k}_mib_s"] for r in s for k in ("backup", "restore")]
        self.assertIn(f"`sda` runners ({min(adj):.3f} to {max(adj):.3f})", FLAT)
        alladj = min(r[f"{k}_tail_adjusted_mib_s"] / r[f"{k}_mib_s"] for r in OUT["rounds"] for k in ("backup", "restore"))
        self.assertIn(f"did not fall under {alladj:.3f} in any round", FLAT)
        c7 = OUT["c7_ratios"]
        nv = next(a for a in c7 if a in {r["attempt"] for r in n})
        self.assertIn(f"it was {c7[nv]['backup']:.3f} (backup) and {c7[nv]['restore']:.3f} (restore)", FLAT)

    def test_projection_figures(self):
        p, pa = OUT["row_1tb"]["projected_minutes"], OUT["row_1tb"]["projected_minutes_adjusted_tail"]
        self.assertIn(f"projects {p['backup']:.1f} minutes per TiB for backup and {p['restore']:.1f} for restore", FLAT)
        self.assertIn(f"about {p['backup'] / score.TARGET_MINUTES:.1f} times the 30-minute target", FLAT)
        self.assertIn(f"At the adjusted tail it is {pa['backup']:.1f} and {pa['restore']:.1f} minutes", FLAT)


class Corrections(unittest.TestCase):
    """Verifier 1's review of 4c4534a."""

    def test_c5_figure_gives_each_runner_its_own_size(self):
        sizes = {r["attempt"]: r["bytes"] for r in OUT["rounds"]}
        self.assertEqual(len(set(sizes.values())), 4)
        for r in OUT["rounds"]:
            self.assertEqual(r["bytes"], sizes[r["attempt"]])
            self.assertEqual(r["bytes"], r["source_bytes"])
        self.assertIn(
            f"each round's five copies equal its runner's source, {min(sizes.values()):,} to {max(sizes.values()):,} bytes by runner",
            FLAT,
        )
        self.assertNotIn("bytes in every copy of every round", FLAT)
        for a, b in sizes.items():
            self.assertRegex(TEXT, rf"(?m)^\| \d \| {a} \|.*\| {b:,} \|")

    def test_nvme_round_where_the_plain_copy_did_not_bound_the_copy(self):
        r3 = next(r for r in OUT["rounds"] if not sda(r) and r["round"] == 3)
        self.assertLess(r3["ceiling_spread"], 0.02)
        self.assertGreater(r3["backup_over_ceiling"] - 1, r3["ceiling_spread"])
        self.assertIn(f"plain copies differed by {100 * r3['ceiling_spread']:.1f}%", FLAT)
        self.assertIn(
            f"backup ran {100 * (r3['backup_over_ceiling'] - 1):.1f}% and restore {100 * (r3['restore_over_ceiling'] - 1):.1f}% faster than their median",
            FLAT,
        )
        rec = json.loads(next((RUNS / r3["attempt"] / "bench/round3").glob("*.json")).read_text())
        fast = max(rec["ceiling"]["mib_s"])
        self.assertIn(
            f"({100 * (rec['backup_mib_s'] / fast - 1):.1f}% and {100 * (rec['restore_mib_s'] / fast - 1):.1f}% faster than the faster copy)",
            FLAT,
        )
        under = [1 - r["restore_over_ceiling"] for r in OUT["rounds"] if sda(r) and abs(1 - r["restore_over_ceiling"]) > r["ceiling_spread"]]
        self.assertIn(f"{len(under)} of them are `sda` rounds at {100 * min(under):.2f}% to {100 * max(under):.2f}% under", FLAT)
        n12 = sorted(r["ceiling_spread"] for r in OUT["rounds"] if not sda(r) and r["round"] < 3)
        self.assertIn(f"differed by {round(100 * n12[0])}% and {round(100 * n12[1])}%", FLAT)
        self.assertNotIn("is larger than every gap", FLAT)

    def test_disk_layouts(self):
        nv = next(a for a in {r["attempt"] for r in OUT["rounds"]} if "nvme" in outcome.machine(a)[1])
        dev = outcome.machine(nv)[1]
        self.assertIn("nvme1n1 220.7G ROTA 0 DM_snapshot_cow", dev)
        self.assertIn("/ on /dev/mapper/cow-root", dev)
        self.assertIn("No scored runner had the exploration's disk layout.", FLAT)
        self.assertIn("second disk, `nvme1n1` (220.7G, `DM_snapshot_cow`)", FLAT)
        self.assertNotIn("held for IDX 1 only", FLAT)
        for run in ("51441132457", "51441172551"):
            ex = (ROOT / "results/backup-runner/2026-12-23-explore" / run / "machine-with-source.txt").read_text()
            self.assertRegex(ex, r"(?m)^├─nvme0n1p1\s+148.9G part /\s")


class Readme(unittest.TestCase):
    def test_row_says_not_measured_with_a_labelled_projection(self):
        row = next(line for line in (ROOT / "README.md").read_text().splitlines() if line.startswith("| Backup and restore of 1TB"))
        cells = [c.strip() for c in row.split("|")[1:-1]]
        self.assertTrue(cells[2].startswith("not measured: no machine here holds 1 TiB"))
        self.assertIn("Projected from", cells[2])
        self.assertTrue(cells[3].startswith("not measured"))
        self.assertNotIn("met", cells[3].replace("not measured", ""))
        p = OUT["row_1tb"]["projected_minutes"]
        # Projected times round up (against this engine).
        self.assertIn(f"backup {up(p['backup'], '.0f')} min, restore {up(p['restore'], '.0f')} min per TiB", cells[2])
        lo = OUT["lowest_over_ceiling"]["backup"]
        floor2 = int(lo * 100) / 100
        self.assertLessEqual(floor2, min(lo, OUT["lowest_over_ceiling"]["restore"]))
        self.assertIn(f"at {floor2:.2f} or more of each round's plain-copy rate", cells[2])


if __name__ == "__main__":
    unittest.main()

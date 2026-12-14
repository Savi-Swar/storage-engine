"""Tests for the campaign workflow, its chunk script and its summary."""

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)

import campaign_summary
import gen_campaign

# A stand-in for target/release/jepsen: writes a result and node logs into
# the directories it is given, and exits with $STUB_RC.
STUB = """#!/usr/bin/env bash
echo "$@" > args.txt
while [ $# -gt 0 ]; do
  case "$1" in
    --duration) d=$2; shift 2 ;; --seed) seed=$2; shift 2 ;;
    --dir) dir=$2; shift 2 ;; --out) out=$2; shift 2 ;; *) shift ;;
  esac
done
mkdir -p "$dir/n1/data/shard-0" "$out"
echo "node 1 log" > "$dir/n1/node1.log"
echo "1796400000000 shard=0 apply idx=5 tso -> ts=7" > "$dir/n1/data/shard-0/trace.3"
echo "{\\"params\\": {\\"duration_s\\": $d, \\"seed\\": $seed}, \\"nemesis_schedule\\": [1, 2]${STUB_REPORT:-}}" > "$out/1796400000.json"
echo "0 W 1 10 20 -" > "$out/1796400000.history"
printf 'rss 1 n1 2048 1024\\nrss 2 n1 4096 1024\\nrss 2 n2 1024 512\\n' >> out/resources.log
printf '%b' "${STUB_MONITOR:-}" >> out/resources.log
echo "stub ran seed $seed"
sleep "${STUB_SLEEP:-0}"
exit "${STUB_RC:-0}"
"""


class Workflow(unittest.TestCase):
    def test_committed_workflow_matches_the_generator(self):
        with open(os.path.join(ROOT, ".github/workflows/campaign.yml")) as f:
            self.assertEqual(
                f.read(),
                gen_campaign.render(),
                "regenerate: python3 scripts/gen_campaign.py > .github/workflows/campaign.yml",
            )

    def test_every_chunk_is_uploaded_right_after_it_runs(self):
        text = gen_campaign.render()
        for n in range(gen_campaign.MAX_CHUNKS):
            step = text.index(f"      - id: c{n}\n")
            upload = text.index(f"steps.c{n}.outputs.ran == 'true'", step)
            nxt = text.find(f"      - id: c{n + 1}\n", step)
            self.assertTrue(
                nxt == -1 or upload < nxt,
                f"chunk {n} is not uploaded before chunk {n + 1}",
            )
        self.assertIn(f"timeout-minutes: {gen_campaign.BUDGET_MIN}", text)
        self.assertIn(f"max-parallel: {gen_campaign.MAX_PARALLEL}", text)

    def test_only_learner_and_skew_campaigns_run_the_negative_control(self):
        text = gen_campaign.render()
        self.assertIn(
            "^(linear|txn|learner|linear-skew|txn-skew|linear-split)"
            "-([0-9]+)h-([0-9]+)j$",
            text,
        )
        job = text[text.index("  negative-control:\n") : text.index("  summary:\n")]
        self.assertIn("needs: [plan, run]\n", job)
        self.assertIn(
            "if: always() && contains(fromJSON("
            "'[\"learner\", \"linear-skew\", \"txn-skew\", \"linear-split\"]'),"
            " needs.plan.outputs.mode)",
            job,
        )
        self.assertIn("--features negative-controls", job)
        # Each mode's own bug: learner-read-quorum for learner, the
        # clock-trusting oracle for txn-skew, reads served with no second
        # bounds check for linear-split, local reads for linear-skew.
        self.assertIn(
            "RKV_BREAK: ${{ needs.plan.outputs.mode == 'learner'"
            " && 'learner-read-quorum'"
            " || needs.plan.outputs.mode == 'txn-skew'"
            " && 'tso-trusts-clock'"
            " || needs.plan.outputs.mode == 'linear-split'"
            " && 'reads-skip-serve-bounds' || 'local-reads' }}",
            job,
        )
        self.assertIn("MODE: ${{ needs.plan.outputs.mode }}", job)
        self.assertIn(
            "name: campaign-${{ needs.plan.outputs.mode }}-negative-control", job
        )
        self.assertIn("campaign_summary.py --negative-control out/0", job)
        # The matrix itself builds without the broken code.
        run = text[text.index("  run:\n") : text.index("  negative-control:\n")]
        self.assertNotIn("negative-controls", run)
        self.assertNotIn("RKV_BREAK", run)
        self.assertIn("needs: [plan, run, negative-control]", text)


class Chunk(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = self.tmp.name
        os.makedirs(os.path.join(self.d, "out/state"))
        os.makedirs(os.path.join(self.d, "work"))
        stub = os.path.join(self.d, "jepsen")
        with open(stub, "w") as f:
            f.write(STUB)
        os.chmod(stub, 0o755)
        self.state("left", "1500")
        self.state("start", str(int(time.time())))
        self.state("work", os.path.join(self.d, "work"))
        # A sample from before the chunk, which must not count toward it.
        with open(os.path.join(self.d, "out/resources.log"), "w") as f:
            f.write("rss 0 n3 999999 1\n")

    def tearDown(self):
        self.tmp.cleanup()

    def state(self, name, value):
        with open(os.path.join(self.d, "out/state", name), "w") as f:
            f.write(value + "\n")

    def run_chunk(self, n, rc=0, start=None, **extra):
        if start is not None:
            self.state("start", str(start))
        gho = os.path.join(self.d, f"gho{n}")
        extra.setdefault("MODE", "txn")
        env = dict(
            os.environ,
            CHUNK=str(n),
            JOB="2",
            CHUNK_SECS="600",
            BUDGET_MIN="300",
            GITHUB_RUN_ID="47379305915",
            JEPSEN=os.path.join(self.d, "jepsen"),
            GITHUB_OUTPUT=gho,
            STUB_RC=str(rc),
            **extra,
        )
        p = subprocess.run(
            ["bash", os.path.join(HERE, "campaign_chunk.sh")],
            cwd=self.d,
            env=env,
            capture_output=True,
            check=False,
            text=True,
        )
        self.assertEqual(p.returncode, 0, p.stderr)
        self.stdout = p.stdout
        out = Path(gho).read_text() if os.path.exists(gho) else ""
        return dict(line.split("=", 1) for line in out.split())

    def test_a_clean_chunk_records_itself_prunes_its_data_and_continues(self):
        o = self.run_chunk(0)
        self.assertEqual(o, {"ran": "true", "go": "true"})
        c = json.loads(Path(self.d, "out/0/chunk.json").read_text())
        self.assertEqual(c["exit_code"], 0)
        self.assertEqual(c["duration_s"], 600)
        self.assertEqual(c["seed"], 5915 * 100000 + 2 * 1000)
        self.assertEqual(c["peak_rss_mb"], {"n1": 4, "n2": 1})
        self.assertFalse(
            os.path.exists(os.path.join(self.d, "work/0")), "node data not pruned"
        )
        self.assertFalse(os.path.exists(os.path.join(self.d, "out/0/nodes")))
        self.assertTrue(os.path.exists(os.path.join(self.d, "out/0/log.txt.gz")))
        # A chunk that passed does not keep its client history.
        left = [f for f in os.listdir(os.path.join(self.d, "out/0")) if "history" in f]
        self.assertEqual(left, [])
        self.assertIn("--save-history", Path(self.d, "args.txt").read_text())
        self.assertEqual(Path(self.d, "out/state/left").read_text().strip(), "900")

    def test_each_mode_passes_its_flags(self):
        for mode, want in [
            ("linear", ""),
            ("txn", "--txn"),
            ("learner", "--nemesis learner --no-check-quorum"),
            ("linear-skew", "--nemesis kill,pause,partition,stall,skew --pinned-readers"),
            ("txn-skew", "--txn --nemesis kill,pause,partition,stall,skew"),
            ("linear-split", "--nemesis split,kill,pause,partition,stall"),
        ]:
            self.state("left", "1500")
            self.run_chunk(0, MODE=mode)
            args = Path(self.d, "args.txt").read_text().split("--duration")[0]
            self.assertEqual(args.strip(), want, mode)

    def test_the_last_partial_chunk_runs_the_remainder_then_stops(self):
        self.state("left", "900")
        self.run_chunk(0)
        self.assertEqual(self.run_chunk(1), {"ran": "true", "go": "false"})
        c = json.loads(Path(self.d, "out/1/chunk.json").read_text())
        self.assertEqual(c["duration_s"], 900 - 600)
        self.assertEqual(self.run_chunk(2), {"go": "false"})

    def test_a_failed_chunk_keeps_node_logs_and_stops_the_job(self):
        o = self.run_chunk(0, rc=1)
        self.assertEqual(o, {"ran": "true", "go": "false"})
        nodes = sorted(os.listdir(os.path.join(self.d, "out/0/nodes")))
        self.assertEqual(nodes, ["n1_data_shard-0_trace.3.gz", "n1_node1.log.gz"])
        self.assertTrue(os.path.exists(os.path.join(self.d, "out/state/bad")))
        # Its client history is kept too, for `jepsen --recheck`.
        self.assertTrue(
            os.path.exists(os.path.join(self.d, "out/0/1796400000.history.gz"))
        )
        self.assertEqual(self.run_chunk(1), {"go": "false"})

    def test_a_passing_chunk_the_node_check_flags_keeps_node_logs(self):
        # The load started at 1796399400; a sample 300 s in has no n3, and
        # the nemesis never killed it.
        report = ', "started_epoch_ms": 1796399400000'
        sample = "== 1796399700 x\\nrss 1796399700 n1 1 1\\nrss 1796399700 n2 1 1\\n"
        o = self.run_chunk(0, STUB_REPORT=report, STUB_MONITOR=sample)
        # Its load counts in the job (the summary lists it as invalid).
        self.assertEqual(o, {"ran": "true", "go": "true"})
        self.assertFalse(Path(self.d, "out/state/bad").exists())
        self.assertEqual(Path(self.d, "out/state/left").read_text().strip(), "900")
        # The logs, not the trace rings.
        nodes = sorted(os.listdir(os.path.join(self.d, "out/0/nodes")))
        self.assertEqual(nodes, ["n1_node1.log.gz"])
        row = json.loads(Path(self.d, "out/0/chunk.json").read_text())
        self.assertEqual((row["chunk"], row["exit_code"]), (0, 0))
        # The job log gets the flag and, as its last line, the chunk's row.
        self.assertIn('node-check {"chunk": "0"', self.stdout)
        self.assertEqual(json.loads(self.stdout.splitlines()[-1]), row)
        stub = json.loads(Path(self.d, "out/0/1796400000.json").read_text())
        self.assertEqual(stub["started_epoch_ms"], 1796399400000)
        # With all three nodes in the sample nothing is kept.
        full = sample + "rss 1796399700 n3 1 1\\n"
        self.run_chunk(1, STUB_REPORT=report, STUB_MONITOR=full)
        self.assertFalse(Path(self.d, "out/1/nodes").exists())
        self.assertTrue(Path(self.d, "out/1/chunk.json").exists())

    def test_an_invalid_chunk_keeps_logs_and_reruns_its_load(self):
        o = self.run_chunk(0, rc=4)
        self.assertEqual(o, {"ran": "true", "go": "true"})
        self.assertTrue(Path(self.d, "out/0/nodes/n1_node1.log.gz").exists())
        self.assertFalse(Path(self.d, "out/state/bad").exists())
        # Its load is still to run.
        self.assertEqual(Path(self.d, "out/state/left").read_text().strip(), "1500")
        self.assertEqual(self.run_chunk(1), {"ran": "true", "go": "true"})
        self.assertEqual(Path(self.d, "out/state/left").read_text().strip(), "900")

    def test_repeated_invalid_chunks_stop_the_job(self):
        self.run_chunk(0, rc=4)
        self.run_chunk(1, rc=4)
        self.assertEqual(self.run_chunk(2, rc=4), {"ran": "true", "go": "false"})
        self.assertTrue(Path(self.d, "out/state/bad").exists())

    @unittest.skipUnless(os.path.exists("/proc/meminfo"), "the guard reads /proc")
    def test_the_memory_guard_kills_jepsen_and_keeps_the_evidence(self):
        # A guard threshold above any machine's free memory fires at once.
        t = time.time()
        o = self.run_chunk(0, STUB_SLEEP="60", GUARD_MB=str(10**9))
        self.assertLess(time.time() - t, 30, "the guard did not stop jepsen")
        self.assertEqual(o, {"ran": "true", "go": "false"})
        c = json.loads(Path(self.d, "out/0/chunk.json").read_text())
        self.assertNotEqual(c["exit_code"], 0)
        self.assertTrue(Path(self.d, "out/0/oom_guard").exists())
        self.assertTrue(Path(self.d, "out/0/nodes/n1_node1.log.gz").exists())

    def test_no_chunk_starts_past_the_wall_clock_budget(self):
        o = self.run_chunk(0, start=int(time.time()) - 300 * 60)
        self.assertEqual(o, {"go": "false"})
        self.assertFalse(os.path.exists(os.path.join(self.d, "out/0")))


class Summary(unittest.TestCase):
    def write(self, root, name, files):
        os.makedirs(os.path.join(root, name), exist_ok=True)
        for fname, obj in files.items():
            with open(os.path.join(root, name, fname), "w") as f:
                json.dump(obj, f) if not isinstance(obj, str) else f.write(obj)

    def test_faults_and_anomalous_chunks_are_counted_by_fault_type(self):
        def sched(*actions):
            return [{"at_ms": i, "action": a} for i, a in enumerate(actions)]

        clean = {
            "params": {"duration_s": 600},
            "nemesis_schedule": sched(
                "kill -9 node 2",
                "restart node 2",
                "clock of node 1 at -594.843 s",
                "clock of node 3 at +0.000 s (from its restart)",
                "clock of node 2 not stepped: paused",
                "isolate node 1",
                "heal partition",
            ),
        }
        bad = {
            "params": {"duration_s": 600},
            "txn": {"problems": ["total 790 != 800"]},
            "nemesis_schedule": sched(
                "clock of node 2 at +147.941 s",
                "disk stall 200 ms on node 3",
                "stall off on node 3",
                "SIGSTOP node 1",
                "SIGCONT node 1",
            ),
        }
        row = {"chunk": 0, "seed": 1, "duration_s": 600, "exit_code": 0}
        with tempfile.TemporaryDirectory() as arts:
            self.write(
                arts,
                "campaign-txn-skew-job0-chunk0",
                {"1.json": clean, "chunk.json": row},
            )
            self.write(
                arts,
                "campaign-txn-skew-job0-chunk1",
                {"2.json": bad, "chunk.json": {**row, "chunk": 1, "exit_code": 1}},
            )
            self.write(arts, "campaign-txn-skew-job0-state", {"left_s": "0"})
            s = campaign_summary.summarize(arts, "txn-skew", 1200, 1, {})
        self.assertEqual(
            s["faults_by_type"],
            {"kill": 1, "partition": 1, "pause": 1, "skew": 3, "stall": 1},
        )
        self.assertEqual(
            s["anomalous_chunks_by_fault"], {"pause": 1, "skew": 1, "stall": 1}
        )
        self.assertEqual(s["nemesis_events"], 12)

    def test_splits_and_merges_are_counted_apart_from_failed_ones(self):
        def sched(*actions):
            return [{"at_ms": i, "action": a} for i, a in enumerate(actions)]

        doc = {
            "params": {"duration_s": 600},
            "nemesis_schedule": sched(
                "split shard 0 at reg2: shard 4 takes [reg2, end)",
                "merge into shard 0 failed: timed out",
                "merge shard 4 into shard 0",
                "split at reg3 failed: no leader",
                "split shard 0 at reg3: shard 5 takes [reg3, end)",
                "split skipped: the run's shard ports are used up",
                "kill -9 node 2",
            ),
        }
        row = {"chunk": 0, "seed": 1, "duration_s": 600, "exit_code": 0}
        with tempfile.TemporaryDirectory() as arts:
            self.write(
                arts,
                "campaign-linear-split-job0-chunk0",
                {"1.json": doc, "chunk.json": row},
            )
            self.write(arts, "campaign-linear-split-job0-state", {"left_s": "0"})
            s = campaign_summary.summarize(arts, "linear-split", 600, 1, {})
        self.assertEqual(
            s["faults_by_type"],
            {"kill": 1, "merge": 1, "merge_failed": 1, "split": 2, "split_failed": 1},
        )
        # No caught negative control in this fixture: the campaign fails.
        self.assertNotIn("negative_control", s)

    def test_counts_load_flags_anomalies_and_jobs_that_died(self):
        with tempfile.TemporaryDirectory() as arts:
            ok = {
                "params": {"duration_s": 600},
                "nemesis_schedule": [1, 2, 3],
                "checker": {"seconds": 0.5, "peak_rss_mb_after": 12},
            }
            bad = {
                "params": {"duration_s": 600},
                "txn": {"problems": ["total 814 != 800"]},
            }
            row = {
                "chunk": 0,
                "seed": 1,
                "duration_s": 600,
                "exit_code": 0,
                "peak_rss_mb": {"n1": 40},
            }
            self.write(
                arts, "campaign-txn-job0-chunk0", {"1.json": ok, "chunk.json": row}
            )
            self.write(
                arts,
                "campaign-txn-job0-chunk1",
                {
                    "2.json": bad,
                    "chunk.json": {
                        **row,
                        "chunk": 1,
                        "exit_code": 1,
                        "peak_rss_mb": {"n1": 90},
                    },
                },
            )
            self.write(arts, "campaign-txn-job0-state", {"left_s": "0"})
            # job 1 uploaded one chunk, then its runner was killed: no state artifact.
            self.write(
                arts, "campaign-txn-job1-chunk0", {"3.json": ok, "chunk.json": row}
            )
            s = campaign_summary.summarize(arts, "txn", 3600, 2, {"GITHUB_RUN_ID": "9"})
        self.assertEqual(s["chunks"], 3)
        self.assertEqual(s["load_seconds"], 1800)
        self.assertEqual(s["unrun_seconds"], 1800)
        self.assertEqual(s["nemesis_events"], 6)
        self.assertEqual(
            s["anomalous_chunks"], ["arts/campaign-txn-job0-chunk1/1/2.json"]
        )
        self.assertEqual([f["chunk"] for f in s["failed_chunks"]], [1])
        self.assertEqual(s["killed_jobs"], [1])
        # build_site.nbad() counts the chunk that is both anomalous and failed once.
        bad = {tuple(a.split("/")[1:3]) for a in s["anomalous_chunks"]} | {
            (f["artifact"], str(f["chunk"])) for f in s["failed_chunks"]
        }
        self.assertEqual(bad, {("campaign-txn-job0-chunk1", "1")})
        self.assertEqual(s["peak_node_rss_mb"], {"n1": 90})
        self.assertEqual((s["checker_max_seconds"], s["jepsen_peak_rss_mb"]), (0.5, 12))
        self.assertEqual(
            [(r["job"], r["chunk"]) for r in s["chunk_rows"]], [(0, 0), (0, 1), (1, 0)]
        )

    def test_an_invalid_chunk_is_listed_and_its_load_not_counted(self):
        with tempfile.TemporaryDirectory() as arts:
            ok = {"params": {"duration_s": 600}, "nemesis_schedule": []}
            row = {"chunk": 0, "seed": 1, "duration_s": 600, "exit_code": 0}
            self.write(
                arts, "campaign-txn-job0-chunk0", {"1.json": ok, "chunk.json": row}
            )
            # jepsen said a node was down on its own.
            self.write(
                arts,
                "campaign-txn-job0-chunk1",
                {
                    "2.json": {**ok, "node_problems": ["node 1 exited"]},
                    "chunk.json": {**row, "chunk": 1, "exit_code": 4},
                },
            )
            # An older jepsen exited 0, but node 1 is missing from samples
            # the nemesis cannot explain (it never killed node 1).
            log = "".join(
                f"== {1000 + 60 * i} x\nrss {1000 + 60 * i} n2 1 1\n"
                f"rss {1000 + 60 * i} n3 1 1\n"
                for i in range(3)
            )
            self.write(
                arts,
                "campaign-txn-job0-chunk2",
                {
                    "1604.json": ok,
                    "chunk.json": {**row, "chunk": 2, "wall_s": 604},
                    "resources.log": log,
                },
            )
            self.write(arts, "campaign-txn-job0-state", {"left_s": "0"})
            s = campaign_summary.summarize(arts, "txn", 1800, 1, {})
        self.assertEqual(s["load_seconds"], 600)
        self.assertEqual(
            [i["artifact"] for i in s["invalid_chunks"]],
            ["campaign-txn-job0-chunk1", "campaign-txn-job0-chunk2"],
        )
        self.assertEqual(s["failed_chunks"], [])
        self.assertEqual(s["anomalous_chunks"], [])
        # 1200 of the planned 1800 s were not made up: that fails. So does
        # the node check having had to estimate chunk2's start.
        self.assertEqual(s["node_check_start"], {"reported": 0, "estimated": 1})
        start = "node_check_start (a report without started_epoch_ms)"
        self.assertEqual(
            campaign_summary.problems(s), ["invalid_chunks (load not made up)", start]
        )
        # Rerun until the planned load was met, the invalid chunks only inform.
        self.assertEqual(campaign_summary.problems({**s, "unrun_seconds": 0}), [start])

    def test_a_monitored_chunk_must_report_when_its_load_started(self):
        log = "".join(
            f"== {1010 + 60 * i} x\n" + "".join(f"rss 0 n{n} 1 1\n" for n in (1, 2, 3))
            for i in range(3)
        )
        row = {"chunk": 0, "seed": 1, "duration_s": 600, "exit_code": 0, "wall_s": 604}
        ok = {"params": {"duration_s": 600}, "nemesis_schedule": []}

        def run(report):
            with tempfile.TemporaryDirectory() as arts:
                files = {"1604.json": report, "chunk.json": row, "resources.log": log}
                self.write(arts, "campaign-txn-job0-chunk0", files)
                self.write(arts, "campaign-txn-job0-state", {"left_s": "0"})
                return campaign_summary.summarize(arts, "txn", 600, 1, {})

        # The report was stamped at 1604 and the chunk took 604 s, so the
        # estimate of the start is 1000. The load started at 1004.25.
        s = run({**ok, "started_epoch_ms": 1_004_250})
        self.assertEqual(s["node_check_start"], {"reported": 1, "estimated": 0})
        self.assertEqual(s["chunk_rows"][0]["start_estimate_early_s"], 4.25)
        self.assertEqual(campaign_summary.problems(s), [])
        # Without it the node check estimated, and the campaign fails.
        s = run(ok)
        self.assertEqual(s["node_check_start"], {"reported": 0, "estimated": 1})
        self.assertNotIn("start_estimate_early_s", s["chunk_rows"][0])
        self.assertEqual(
            campaign_summary.problems(s),
            ["node_check_start (a report without started_epoch_ms)"],
        )
        # A chunk with no monitor log has no node check to count.
        with tempfile.TemporaryDirectory() as arts:
            files = {"1604.json": ok, "chunk.json": row}
            self.write(arts, "campaign-txn-job0-chunk0", files)
            self.write(arts, "campaign-txn-job0-state", {"left_s": "0"})
            s = campaign_summary.summarize(arts, "txn", 600, 1, {})
        self.assertEqual(s["node_check_start"], {"reported": 0, "estimated": 0})
        self.assertEqual(campaign_summary.problems(s), [])

    def test_checkers_that_disagree_make_a_chunk_anomalous(self):
        ok = {"params": {"duration_s": 600}, "linearizable": True}
        self.assertFalse(campaign_summary.is_bad({**ok, "checkers_agree": True}))
        self.assertFalse(campaign_summary.is_bad(ok))  # older reports
        # Whatever verdict the report carries.
        self.assertTrue(campaign_summary.is_bad({**ok, "checkers_agree": False}))

    def test_an_undecided_check_is_unknown_not_an_anomaly(self):
        with tempfile.TemporaryDirectory() as arts:
            row = {"chunk": 0, "seed": 1, "duration_s": 600, "exit_code": 0}
            undecided = {
                "params": {"duration_s": 600},
                "linearizable": None,
                "violation": None,
                "checker_unknown": "key 3: 40 events, 2000001 states searched",
            }
            violated = {
                "params": {"duration_s": 600},
                "linearizable": False,
                "violation": "key 4: ...",
            }
            self.write(
                arts,
                "campaign-linear-job0-chunk0",
                {"1.json": undecided, "chunk.json": {**row, "exit_code": 3}},
            )
            self.write(
                arts,
                "campaign-linear-job0-chunk1",
                {"2.json": violated, "chunk.json": {**row, "chunk": 1, "exit_code": 1}},
            )
            self.write(arts, "campaign-linear-job0-state", {"left_s": "0"})
            s = campaign_summary.summarize(arts, "linear", 1200, 1, {})
        self.assertEqual(
            s["unknown_chunks"], ["arts/campaign-linear-job0-chunk0/0/1.json"]
        )
        self.assertEqual(
            s["anomalous_chunks"], ["arts/campaign-linear-job0-chunk1/1/2.json"]
        )
        self.assertEqual([f["chunk"] for f in s["failed_chunks"]], [1])

    def learner_arts(self, arts, neg_rc=None, neg_lin=False):
        ok = {"params": {"duration_s": 600}, "linearizable": True}
        row = {"chunk": 0, "seed": 1, "duration_s": 600, "exit_code": 0}
        self.write(
            arts, "campaign-learner-job0-chunk0", {"1.json": ok, "chunk.json": row}
        )
        self.write(arts, "campaign-learner-job0-state", {"left_s": "0"})
        if neg_rc is not None:
            self.write(
                arts,
                "campaign-learner-negative-control",
                {
                    "2.json": {
                        **ok,
                        "linearizable": neg_lin,
                        "violation": "key 1",
                        "oracle": {"absent_reads": 8, "stale_reads": 0, "lost_writes": 0},
                    },
                    "chunk.json": {**row, "seed": 99000, "exit_code": neg_rc},
                },
            )

    def test_a_learner_campaign_needs_its_negative_control_caught(self):
        with tempfile.TemporaryDirectory() as arts:
            self.learner_arts(arts, neg_rc=1)
            s = campaign_summary.summarize(arts, "learner", 600, 1, {})
        # The broken chunk is neither load nor an anomaly of the campaign.
        self.assertEqual((s["chunks"], s["load_seconds"]), (1, 600))
        self.assertEqual((s["anomalous_chunks"], s["failed_chunks"]), ([], []))
        self.assertEqual(
            s["negative_control"],
            {
                "artifact": "campaign-learner-negative-control",
                "seed": 99000,
                "duration_s": 600,
                "exit_code": 1,
                "linearizable": [False],
                "fired": None,
                # What the search-free oracle counted, carried as reported.
                "oracle": {"absent_reads": 8, "stale_reads": 0, "lost_writes": 0},
                "caught": True,
            },
        )
        self.assertEqual(campaign_summary.problems(s), [])

    def test_a_learner_campaign_fails_without_a_caught_negative_control(self):
        cases = [
            ("missing", {}),
            ("passed", {"neg_rc": 0, "neg_lin": True}),
            # Exit 4 (a node problem) or 3 (undecided) is not a detection.
            ("invalid", {"neg_rc": 4, "neg_lin": False}),
            ("undecided", {"neg_rc": 3, "neg_lin": None}),
        ]
        for why, kw in cases:
            with tempfile.TemporaryDirectory() as arts:
                self.learner_arts(arts, **kw)
                s = campaign_summary.summarize(arts, "learner", 600, 1, {})
            self.assertEqual(
                campaign_summary.problems(s),
                ["negative_control (missing or not caught)"],
                why,
            )
        # Other modes have none and need none.
        with tempfile.TemporaryDirectory() as arts:
            self.write(arts, "campaign-txn-job0-state", {"left_s": "0"})
            s = campaign_summary.summarize(arts, "txn", 0, 1, {})
        self.assertNotIn("negative_control", s)
        self.assertEqual(campaign_summary.problems(s), [])

    def test_the_negative_control_step_exits_by_whether_it_was_caught(self):
        for rc, lin, want in [(1, False, 0), (0, True, 1)]:
            with tempfile.TemporaryDirectory() as arts:
                self.learner_arts(arts, neg_rc=rc, neg_lin=lin)
                p = subprocess.run(
                    [
                        sys.executable,
                        "-I",
                        os.path.join(HERE, "campaign_summary.py"),
                        "--negative-control",
                        os.path.join(arts, "campaign-learner-negative-control"),
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                )
            self.assertEqual(p.returncode, want, p.stdout + p.stderr)

    def txn_skew_arts(self, arts, neg_rc, neg_txn):
        ok = {"params": {"duration_s": 600}, "txn": {"problems": []}}
        row = {"chunk": 0, "seed": 1, "duration_s": 600, "exit_code": 0}
        self.write(
            arts, "campaign-txn-skew-job0-chunk0", {"1.json": ok, "chunk.json": row}
        )
        self.write(arts, "campaign-txn-skew-job0-state", {"left_s": "0"})
        self.write(
            arts,
            "campaign-txn-skew-negative-control",
            {
                "2.json": {**ok, "txn": neg_txn},
                "chunk.json": {**row, "seed": 99000, "exit_code": neg_rc},
            },
        )

    def test_a_txn_skew_campaign_needs_an_si_violation_from_its_control(self):
        caught = [
            ("audit problem", 1, {"problems": ["total 790 != 800"]}),
            ("SI violation", 1, {"problems": [], "si_violation": "cycle"}),
        ]
        for why, rc, txn in caught:
            with tempfile.TemporaryDirectory() as arts:
                self.txn_skew_arts(arts, rc, txn)
                s = campaign_summary.summarize(arts, "txn-skew", 600, 1, {})
            self.assertTrue(s["negative_control"]["caught"], why)
            self.assertEqual(s["negative_control"]["linearizable"], [None], why)
            self.assertEqual(campaign_summary.problems(s), [], why)
        missed = [
            ("passed", 0, {"problems": []}),
            # Exit 1 with a clean report is not a detection either.
            ("exit 1, clean report", 1, {"problems": []}),
            ("invalid", 4, {"problems": ["total 790 != 800"]}),
        ]
        for why, rc, txn in missed:
            with tempfile.TemporaryDirectory() as arts:
                self.txn_skew_arts(arts, rc, txn)
                s = campaign_summary.summarize(arts, "txn-skew", 600, 1, {})
            self.assertEqual(
                campaign_summary.problems(s),
                ["negative_control (missing or not caught)"],
                why,
            )


if __name__ == "__main__":
    unittest.main()

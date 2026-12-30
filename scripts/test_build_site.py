"""The results page is built from committed files and states misses.

Run: python3 -I -m unittest discover -s scripts -p 'test_*.py'
"""

import json
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
from pathlib import Path

import build_site

ROOT = Path(__file__).resolve().parent.parent


class BuildSite(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        out = build_site.build(Path(cls.tmp.name) / "site", "0123456789abcdef")
        cls.page = out.read_text()

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_page_names_the_commit(self):
        self.assertIn("0123456789", self.page)

    def test_every_missed_or_unmeasured_roadmap_row_is_listed_under_misses(self):
        misses = self.page.split("<h2>What it misses</h2>", 1)[1].split("</ul>", 1)[0]
        _, rows = build_site.readme_status()
        listed = [r for r in rows if build_site.status_class(r[3]) == "miss" or r[3].lower().startswith("not measured")]
        self.assertGreaterEqual(len(listed), 4)
        for item, _t, _m, st in listed:
            self.assertIn(build_site.md_inline(f"{item}: {st}"), misses)

    def test_the_roadmap_table_is_the_readmes(self):
        heading, rows = build_site.readme_status()
        self.assertTrue(heading.startswith("Roadmap status ("))
        self.assertEqual(len(rows), 17)
        table = self.page.split("<h2>Roadmap status</h2>", 1)[1].split("</table>", 1)[0]
        self.assertEqual(table.count("<tr>"), len(rows) + 1)
        for item, target, measured, st in rows:
            self.assertIn(build_site.md_inline(measured), table)
            self.assertIn(build_site.md_inline(st), table)
        # A README link to a file points at it at this commit.
        self.assertIn(f"{build_site.REPO}/blob/0123456789abcdef/docs/cluster-throughput.md", table)

    def test_every_section_shows_the_newest_result_of_its_kind(self):
        build_site.build(Path(self.tmp.name) / "again", "0123456789abcdef")
        self.assertEqual(build_site.stale_sections(), [])
        self.assertEqual(set(build_site.SHOWN), set(build_site.KINDS))

    def test_columnar_q4_ratio_comes_from_the_newest_steps(self):
        fs = build_site.newest("columnar")
        med = {Path(f).parent.name: {json.loads(x)["query"]: json.loads(x)["median_ms"] for x in (ROOT / f).read_text().splitlines()} for f in fs}
        eng = max(med[k]["q4"] for k in ("L1", "L2"))
        duck = min(med[k]["q4"] for k in ("D1", "D2"))
        self.assertIn(f"{build_site.up(eng / duck, '.2f')}x (target 1.5x", self.page)
        self.assertIn("0.50x (target 1.5x", self.page)
        self.assertEqual(self.page.count("<span class=miss>no</span></td></tr>"), 0)

    def test_ycsb_verdicts_follow_the_laptop_reruns_rule(self):
        sec = self.page.split("<h2>YCSB A to F against RocksDB, laptop (2026-12-10)</h2>", 1)[1].split("<h2>", 1)[0]
        self.assertIn("<td class=l>C</td><td>0.64x (0.63 / 0.66)</td><td>RocksDB faster</td>", sec)
        self.assertEqual(sec.count("<td>RocksDB faster</td>"), 4)
        self.assertEqual(sec.count("<td>within the noise</td>"), 1)
        self.assertEqual(sec.count("<td>the two orders disagree: no difference claimed</td>"), 1)

    def test_backup_shows_the_runner_projection_rounded_up(self):
        sec = self.page.split("<h2>Backup and restore (2026-12-23)</h2>", 1)[1].split("<h2>", 1)[0]
        self.assertIn("<td>89 / 89</td><td>30</td><td><span class=pending>not measured</span></td>", sec)
        self.assertIn("Projected from 8.0 GiB per round on hosted runners, not a measurement", sec)

    def test_jepsen_faults_are_faults_not_schedule_entries(self):
        r = json.loads((ROOT / "results/evidence/jepsen-txn/1796349784.json").read_text())
        self.assertEqual(len(r["nemesis_schedule"]), 188)
        sec = self.page.split("<h3>Transactional Jepsen runs", 1)[1].split("</table>", 1)[0]
        self.assertIn(f"<td>{r['params']['seed']}</td><td>94</td>", sec)

    def test_failover_reads_the_raw_runs_rounded_up(self):
        # summary.json holds 120 and 591 (nearest); the runs' median and max are 119.65 and 591.3.
        self.assertIn("first write after a leader stop: median 120 ms, max 592 ms over 10 runs", self.page)


if __name__ == "__main__":
    unittest.main()


class Details(unittest.TestCase):
    def test_a_newer_result_of_a_kind_makes_its_section_stale(self):
        build_site.build(Path(tempfile.mkdtemp()) / "site", "0" * 16)
        self.assertEqual(build_site.stale_sections(), [])
        real = build_site.kind_files

        def with_newer(kind):
            extra = ["results/backup-runner/2099-01-01-scored/score.json"] if kind == "backup" else []
            return real(kind) + extra

        with mock.patch.object(build_site, "kind_files", with_newer):
            got = build_site.stale_sections()
        self.assertEqual(len(got), 1, got)
        self.assertIn("backup: shows results/backup-runner/2026-12-23-scored/score.json, recorded 2026-12-23; the newest of its kind is 2099-01-01", got[0])

    def test_an_older_file_shown_or_a_kind_shown_nowhere_is_flagged(self):
        build_site.build(Path(tempfile.mkdtemp()) / "site", "0" * 16)
        shown = {k: set(v) for k, v in build_site.SHOWN.items()}
        shown["backup"].add("results/backup/1796403149.json")
        del shown["columnar"]
        got = build_site.stale_sections(shown)
        self.assertIn("backup: shows results/backup/1796403149.json, recorded 2026-12-04; the newest of its kind is 2026-12-23", got)
        self.assertTrue(any(g.startswith("columnar: the page shows none of its results") for g in got), got)

    def test_builds_from_another_directory(self):
        out = Path(tempfile.mkdtemp())
        r = subprocess.run(
            [sys.executable, "-I", str(ROOT / "scripts/build_site.py"), "--out", str(out / "site"), "--commit", "0" * 16],
            cwd=out,
            capture_output=True,
            text=True,
            timeout=600,
            check=False,
        )
        self.assertEqual(r.returncode, 0, r.stderr[-2000:])
        page = (out / "site" / "index.html").read_text()
        self.assertIn("fsync on and off on one GitHub runner (2026-12-10)", page)

    def test_main_fails_when_a_section_is_stale(self):
        with (
            mock.patch.object(build_site, "build", return_value=Path(tempfile.mkdtemp())),
            mock.patch.object(build_site, "stale_sections", return_value=["ycsb: shows an old file"]),
            mock.patch.object(sys, "argv", ["build_site.py", "--commit", "0" * 16]),
            self.assertRaises(SystemExit) as e,
        ):
            build_site.main()
        self.assertIn("ycsb: shows an old file", str(e.exception.code))

    def test_recorded_dates(self):
        d = build_site.recorded_date
        self.assertEqual(d("results/columnar/2026-12-08/query-duckdb-1796746839.jsonl"), "2026-12-08")
        self.assertEqual(d("results/backup/1796403149.json"), "2026-12-04")
        self.assertEqual(d("results/compaction/ycsb.jsonl"), "2026-12-04")
        self.assertNotIn("results/columnar/2026-12-24-size-scan/agent-mode-ab", " ".join(build_site.kind_files("columnar")))
        self.assertFalse([p for k in build_site.KINDS for p in build_site.kind_files(k) if "explore" in p])

    def test_a_chunk_both_anomalous_and_failed_counts_once(self):
        c = {
            "anomalous_chunks": ["arts/campaign-txn-job0/1/1796404492.json"],
            "failed_chunks": [{"artifact": "campaign-txn-job0", "chunk": 1}],
        }
        self.assertEqual(build_site.nbad(c), 1)
        c["failed_chunks"].append({"artifact": "campaign-txn-job3", "chunk": 0})
        self.assertEqual(build_site.nbad(c), 2)

    # The tests below pin literal values from committed, immutable evidence
    # files, so a formula that reads the wrong field or adds the wrong
    # things fails here, not only a change of layout.

    def page(self) -> str:
        return build_site.build(Path(tempfile.mkdtemp()) / "site", "0" * 16).read_text()

    def row(self, page: str, target: str) -> str:
        i = page.index(f"<td class=l>{target}</td>")
        return page[i : page.index("</tr>", i)]

    def test_the_50_hour_campaign_row(self):
        r = self.row(self.page(), "Transactional Jepsen, 50 h, 0 anomalies at SI")
        self.assertIn(
            "50 h in 304 chunks at <code>c468b48</code> (run 47528535976), "
            "56,408 faults (112,816 nemesis events: 56,408 recoveries), 0 bad chunks",
            r,
        )
        self.assertTrue(r.endswith("<td><span class=met>met</span></td>"), r[-80:])

    def test_the_first_campaigns_anomaly_is_told_without_overstating_it(self):
        r = self.row(self.page(), "Transactional Jepsen, 50 h, 0 anomalies at SI")
        self.assertIn(
            "the first campaign (run 47379305915) found a stale read at seed 591500001 in chunk 2 of its job, "
            "between 10 and 20 minutes into its job, and was stopped "
            "(4.83 load-hours summed over 29 chunks from 11 parallel jobs)",
            r,
        )
        self.assertIn("Its suspected source is a snapshot install cut short by a kill", r)
        self.assertIn("one stale read in the same area has one possible cause fixed, not shown to be its cause", r)
        self.assertIn(
            "0 of 24 replays failed on the code it failed on, 1 of 23 after PR 14's fixes, "
            "0 of 24 after PR 19 and PR 20",
            r,
        )
        self.assertNotIn("since fixed", r)

    def test_the_first_campaign_keeps_its_own_section(self):
        page = self.page()
        self.assertIn(
            "<h3>First transactional campaign, stopped at its anomaly</h3><p>4.83 h of client load under faults "
            "in 29 chunks with distinct seeds (run 47379305915), 10,916 nemesis events, 1 bad chunk",
            page,
        )
        self.assertIn("these hours do not count toward the target", page)

    def test_the_linearizability_row_says_it_ran_before_the_fixes(self):
        r = self.row(self.page(), "Linearizable, 0 violations over 10 h of fault injection")
        self.assertIn(
            "10.0 h of load in 60 chunks at <code>eade949</code>, 11,369 faults "
            "(22,738 nemesis events: 11,369 recoveries), 0 bad chunks; it ran before the snapshot-install fixes",
            r,
        )

    def test_the_learner_campaign_names_its_other_actions_and_its_control(self):
        page = self.page()
        self.assertIn(
            "<h3>10 h learner campaign (a leader isolated together with a learner)</h3><p>10.0 h of client load "
            "under faults in 64 chunks with distinct seeds (run 47623620255), 9,188 faults "
            "(36,752 nemesis events: 9,188 recoveries and 18,376 other actions), 0 bad chunks",
            page,
        )
        self.assertIn("(seed 2025599000) was caught: not linearizable, as required.", page)

    def test_each_campaigns_control_is_described_as_its_own_build(self):
        page = self.page()
        section = lambda h: page.split(f"<h3>{h}</h3>", 1)[1].split("<h3>", 1)[0]
        self.assertIn(
            "Negative control: the same chunk on a server built to confirm reads through a learner "
            "(seed 2025599000) was caught: not linearizable, as required.",
            section("10 h learner campaign (a leader isolated together with a learner)"),
        )
        self.assertIn(
            "Negative control: the same chunk on a server whose nodes serve reads with no ReadIndex round "
            "(seed 4053899000) was caught: not linearizable, as required.",
            section("10 h linearizability campaign with clock skew, a reader pinned to every node"),
        )
        # The transactional control's register history is empty, so it is
        # not called "not linearizable": its own check is what failed.
        self.assertIn(
            "Negative control: the same chunk on a timestamp oracle that takes the leader&#x27;s clock even when "
            "it is behind the last timestamp (seed 1413399000) was caught: its check failed, as required.",
            section("10 h transactional campaign with clock skew"),
        )
        # The learner's wording is the learner campaign's alone.
        self.assertEqual(page.count("confirm reads through a learner"), 1)

    def test_every_committed_campaign_with_a_control_has_its_build_described(self):
        seen = set()
        for p in build_site.files("results/evidence/campaigns/*/summary.json"):
            c = build_site.load(build_site.rel(p))
            if c.get("negative_control"):
                seen.add(c["mode"])
                self.assertIn(c["mode"], build_site.CONTROL_BUILDS, p)
        self.assertEqual(seen, set(build_site.CONTROL_BUILDS))

    def test_a_control_of_an_unknown_mode_or_one_not_caught_is_not_dressed_up(self):
        nc = {"seed": 7, "caught": True, "linearizable": [False]}
        self.assertEqual(
            build_site.control_sentence("some-new-mode", nc),
            " Negative control: the same chunk on a deliberately broken build (seed 7) was caught: not linearizable, as required.",
        )
        missed = build_site.control_sentence("learner", {**nc, "caught": False, "linearizable": [True]})
        self.assertIn("<span class=miss>was not caught</span>.", missed)
        self.assertNotIn("as required", missed)

    def test_only_a_record_that_is_all_not_linearizable_is_called_that(self):
        # The same mistake as the transactional control's, one record shape
        # away: no register verdict, an empty one, or a mixed one is not
        # "not linearizable".
        for record in ({}, {"linearizable": []}, {"linearizable": [True, False]}, {"linearizable": [True]}, {"linearizable": None}):
            s = build_site.control_sentence("txn-skew", {"seed": 7, "caught": True, **record})
            self.assertIn("was caught: its check failed, as required.", s, record)
            self.assertNotIn("not linearizable", s, record)
        s = build_site.control_sentence("learner", {"seed": 7, "caught": True, "linearizable": [False]})
        self.assertIn("was caught: not linearizable, as required.", s)

    def test_an_earlier_run_is_told_only_if_it_left_chunks_out_and_with_its_own_bad_chunks(self):
        run = lambda run_id, invalid, failed, anomalous: {
            "run_id": run_id,
            "load_hours": 5.0,
            "planned_seconds": 21600,
            "chunks": 36,
            "invalid_chunks": invalid,
            "failed_chunks": failed,
            "anomalous_chunks": anomalous,
        }
        left_out = [{"artifact": "campaign-linear-split-job0", "chunk": 5}] * 6
        failed = [{"artifact": "campaign-linear-split-job1", "chunk": 2}]
        s = build_site.earlier_runs_sentence(
            [
                run("111", left_out, failed, []),
                # Nothing left out: not an earlier, partly counted run.
                run("222", [], failed, []),
                run("333", left_out[:1], [], []),
            ]
        )
        self.assertIn(
            "An earlier run (111) counts 5.0 h of its 6 h: 6 of its 36 chunks were left out as invalid, and the rest had 1 bad chunk (",
            s,
        )
        self.assertNotIn("222", s)
        self.assertIn("An earlier run (333) counts 5.0 h of its 6 h: 1 of its 36 chunks were left out as invalid, and the rest had 0 bad chunks (", s)
        self.assertEqual(build_site.earlier_runs_sentence([]), "")

    def test_the_split_campaign_has_its_section(self):
        page = self.page()
        s = page.split("<h3>6 h linearizability campaign with online splits and merges</h3>", 1)[1].split("<h3>", 1)[0]
        self.assertTrue(
            s.startswith(
                "<p>6.0 h of client load under faults in 36 chunks with distinct seeds (run 49233649272), 6,203 faults "
                "(13,955 nemesis events: 6,203 recoveries and 1,549 other actions), 0 bad chunks (an anomaly or a non-zero exit), "
                "0 s not run. Commit <code>4cd407b30a</code>. The other actions are 785 splits and 764 merges. "
                "Negative control: the same chunk on a replica that serves a read without checking its keys against "
                "the shard&#x27;s bounds again (seed 4927299000) was caught: not linearizable, as required. "
                "An earlier run (49190855190) counts 4.0 h of its 6 h: 12 of its 36 chunks were left out as invalid, "
                "and the rest had 0 bad chunks "
            ),
            s,
        )
        self.assertIn("results/evidence/campaigns/split/summary.json", s)
        # Only a campaign whose nemesis splits says so.
        self.assertEqual(page.count("The other actions are"), 1)
        self.assertEqual(page.count("An earlier run ("), 1)

    def test_an_unconfirmed_failure_stays_under_misses(self):
        misses = self.page().split("<h2>What it misses</h2>", 1)[1].split("</ul>", 1)[0]
        self.assertIn(
            "Not confirmed: one stale read in a crash test (crash_after_the_log_records_the_snapshot, "
            "CI run 47555405024). 1,200 reruns passed and none reproduced it. "
            "A cause of this kind of stale read, a replica that ignored a failed engine write during apply, "
            "is reproduced in the simulator (50 of 200 seeds not linearizable) and fixed in PR 56 (200 of 200 pass); "
            "the run&#x27;s logs were lost, so it is not confirmed that this was its cause.",
            misses,
        )

    def test_the_dst_section_reports_engine_write_failures(self):
        page = self.page()
        self.assertIn(
            "as before PR 56, 50 of 200 cluster seeds fail, 50 of them with a read the linearizability check rejects; "
            "with the fix, which stops that replica instead, 200 of 200 pass through 767 injected faults and 596 stops "
            "(at <code>aa2cccc</code>, in <code>results/sim/2026-12-07-apply-errors/</code>).",
            page,
        )

    def test_the_dst_table(self):
        page = self.page()
        for target, cells in (
            ("cluster", "<td>200</td><td>0</td><td>200 linearizable; 396 crashes, 155 at snapshot-install failpoints</td>"),
            ("cluster, install cut short (negative control)", "<td>200</td><td>15</td><td>first at seed 16</td>"),
            ("engine", "<td>200</td><td>0</td><td>every write and flush returned</td>"),
            ("engine, lost wakeup (negative control)", "<td>200</td><td>10</td><td>all deadlocks; first at seed 8</td>"),
        ):
            self.assertIn(cells, self.row(page, target), target)
        self.assertIn("deadlocks on 10 of 200 seeds, first at seed 8", page)
        self.assertIn("seed 11: identical, seed 8: identical", page)
        self.assertIn("a process crash, not a power loss, and a seed replays on the same binary only", page)

    def test_the_first_sweep_is_shown_per_job_and_per_scenario(self):
        page = self.page()
        self.assertIn(
            "<td class=l>47671665674</td><td class=l><code>19d6998</code></td><td class=l>sweep 0 (cluster)</td>"
            "<td>4,000,000..4,002,464</td><td>2,464</td><td>0</td><td>14,678</td><td>time budget</td>",
            page,
        )
        sweeps = [json.loads(p.read_text()) for p in ROOT.glob("results/sim/sweeps/*.json")]
        if len(sweeps) == 1:
            self.assertIn("1 run. cluster: 8,768 seeds, 0 failed; engine: 20,640 seeds, 0 failed.", page)

    def test_the_page_does_not_claim_its_sentences_are_computed(self):
        self.assertNotIn("nothing on this page is typed by hand", self.page())

    def test_the_50_hour_row_is_missed_with_a_bad_chunk_or_short_hours(self):
        real = build_site.campaign
        for change in (
            {"failed_chunks": [{"artifact": "campaign-txn-job0", "chunk": 3, "seed": 1, "exit_code": 1}]},
            {"load_hours": 49.9},
        ):

            def doctored(mode, change=change):
                c = real(mode)
                return dict(c, **change) if mode == "txn-50h" else c

            with mock.patch.object(build_site, "campaign", doctored):
                r = self.row(self.page(), "Transactional Jepsen, 50 h, 0 anomalies at SI")
            self.assertTrue(r.endswith("<td><span class=miss>missed</span></td>"), (change, r[-80:]))

    def test_faults_recoveries_and_other_actions_are_not_mixed_up(self):
        # In every committed campaign faults equal recoveries, so only a
        # doctored nemesis.json tells the two fields apart.
        real = build_site.load

        def doctored(path):
            d = real(path)
            if path.endswith("txn-50h/nemesis.json"):
                d = dict(d, faults=7, recoveries=5, other=3, events=15)
            return d

        with mock.patch.object(build_site, "load", doctored):
            r = self.row(self.page(), "Transactional Jepsen, 50 h, 0 anomalies at SI")
        self.assertIn("7 faults (15 nemesis events: 5 recoveries and 3 other actions)", r)

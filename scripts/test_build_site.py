"""The results page is built from committed files and states misses.

Run: python3 -I -m unittest discover -s scripts -p 'test_*.py'
"""

import json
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

    def test_every_missed_target_is_listed_under_misses(self):
        missed = self.page.count("<span class=miss>missed</span>")
        section = self.page.split("<h2>What it misses</h2>", 1)[1].split("</ul>", 1)[0]
        self.assertGreater(missed, 0)
        self.assertGreaterEqual(section.count("<li>"), missed - 1)  # 10-node and 10B share one item

    def test_columnar_ratio_comes_from_the_results(self):
        lsm = [json.loads(x) for p in ROOT.glob("results/columnar/query-lsm-stats-*.jsonl") for x in p.read_text().splitlines()]
        duck = {r["query"]: r for p in ROOT.glob("results/columnar/query-duckdb-*.jsonl") for r in map(json.loads, p.read_text().splitlines())}
        worst = max(r["median_ms"] / duck[r["query"]]["median_ms"] for r in lsm)
        self.assertIn(f"{worst:.2f}x DuckDB's time", self.page)

    def test_a_step_that_broke_the_swap_rule_has_no_time(self):
        for p in ROOT.glob("results/slot/columnar-duckdb-load-*.json"):
            if not json.loads(p.read_text())["swap_growth_ok"]:
                self.assertIn("not reported (swap grew", self.page)

    def test_ycsb_verdicts_match_report_rule(self):
        self.assertIn("RocksDB 1.28x faster", self.page)
        self.assertEqual(self.page.count("within noise</td>"), 5)


if __name__ == "__main__":
    unittest.main()


class Details(unittest.TestCase):
    def test_backup_trend_is_computed_from_the_runs(self):
        trend = lambda b, r: build_site.backup_trend([], [{"backup_mib_s": x, "restore_mib_s": y} for x, y in zip(b, r)])  # noqa: E731
        self.assertEqual(
            trend([594, 334, 297], [503, 323, 338]),
            "Backup throughput fell from run to run; restore's did not (it rose between the last two runs).",
        )
        self.assertEqual(
            trend([594, 334, 297], [503, 323, 300]), "Backup throughput fell from run to run; restore's fell from run to run too."
        )
        self.assertEqual(
            trend([594, 334, 400], [503, 338, 323]), "Backup throughput did not fall from run to run; restore's fell from run to run."
        )
        self.assertEqual(trend([594, 600, 400], [503, 520, 510]), "Backup throughput did not fall from run to run; restore's did not.")
        # Equal throughput is not a fall, and equal last two runs are not a rise.
        self.assertEqual(trend([594, 334, 334], [503, 323, 323]), "Backup throughput did not fall from run to run; restore's did not.")

    def test_backup_trend_counts_the_excluded_runs_first(self):
        fake = {"x.json": {"backup_mib_s": 100, "restore_mib_s": 50}}
        bk = [{"backup_mib_s": 90, "restore_mib_s": 60}, {"backup_mib_s": 80, "restore_mib_s": 40}]
        with mock.patch.object(build_site, "load", lambda p: fake[Path(p).name]):
            got = build_site.backup_trend(["x.json"], bk)
        # Restore went 50, 60, 40 with the excluded run; 60, 40 without it.
        self.assertEqual(got, "Backup throughput fell from run to run; restore's did not.")

    def test_the_backup_section_says_the_computed_trend(self):
        bk = build_site.backups()
        self.assertTrue(bk)
        trend = build_site.backup_trend(build_site.files("results/backup/excluded/*.json"), bk)
        self.assertIn(trend, build_site.section_backup())
        # From backup_trend itself, not a sentence that happens to match it.
        with mock.patch.object(build_site, "backup_trend", lambda excluded, bk: "TREND-SENTINEL"):
            self.assertIn("TREND-SENTINEL", build_site.section_backup())

    def test_a_chunk_both_anomalous_and_failed_counts_once(self):
        c = {
            "anomalous_chunks": ["arts/campaign-txn-job0/1/1796404492.json"],
            "failed_chunks": [{"artifact": "campaign-txn-job0", "chunk": 1}],
        }
        self.assertEqual(build_site.nbad(c), 1)
        c["failed_chunks"].append({"artifact": "campaign-txn-job3", "chunk": 0})
        self.assertEqual(build_site.nbad(c), 2)

    def test_a_process_category_is_shown_whole(self):
        self.assertEqual(build_site.process_label("claude/session"), "claude/session")
        self.assertEqual(build_site.process_label("system"), "system")
        self.assertEqual(build_site.process_label("/usr/libexec/x"), "x")
        import host_categories

        self.assertEqual(build_site.HOST_CATEGORIES, host_categories.CATEGORIES)
        for c in host_categories.CATEGORIES:
            self.assertEqual(build_site.process_label(c), c)
        # The committed slot records list claude/session twice; the site keeps it whole.
        _recs, _noisy, foreign = build_site.slot_conditions()
        self.assertIn(("columnar-load", "before", "claude/session", "5.2%", "1404MB"), foreign)
        self.assertIn(("tpcc-seed1", "after", "claude/session", "3.7%", "1367MB"), foreign)

    def test_foreign_processes_come_from_either_record_format(self):
        old = {"foreign": "10850 3.7% 1367MB /Applications/Example.app/Contents/MacOS/Example; "}
        self.assertEqual(
            build_site.foreign_procs(old),
            [("/Applications/Example.app/Contents/MacOS/Example", "3.7%", "1367MB")],
        )
        top10 = {
            "top10": " %CPU    RSS COMM\n"
            " 96.0  20000 /usr/bin/python3\n"
            "  4.2 2097152 /Applications/Big.app/Big\n"
            "  1.0 400000 /usr/libexec/small\n"
        }
        self.assertEqual(
            build_site.foreign_procs(top10),
            [("/usr/bin/python3", "96.0%", "19MB"), ("/Applications/Big.app/Big", "4.2%", "2048MB")],
        )
        self.assertEqual(build_site.foreign_procs({"top10": " %CPU    RSS COMM\n"}), [])

    def test_slot_record_matches_the_step_exactly(self):
        # "columnar-duckdb" must not pick up "columnar-duckdb-load".
        rec = build_site.slot_record("columnar-duckdb")
        if rec is not None:
            self.assertEqual(rec["step"], "columnar-duckdb")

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

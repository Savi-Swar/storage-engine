"""Self-test for check_readme_numbers.py: it must catch drift, not just pass.

Run: python3 -I -m unittest discover -s scripts -p 'test_*.py'
"""

import json
import unittest
from pathlib import Path

import check_readme_numbers as c

ROOT = Path(__file__).resolve().parent.parent
README = (ROOT / "README.md").read_text()
MANIFEST = json.loads((ROOT / "scripts/readme_numbers.json").read_text())


def errors(text, manifest=MANIFEST):
    return c.check(text, manifest)[0]


OTHER = MANIFEST["other_files"][0]
OTHER_TEXT = (ROOT / OTHER["path"]).read_text()


def other_errors(text, entry=OTHER):
    errs = []
    c.check_other(entry["path"], text, entry, errs)
    return errs


class CheckReadmeNumbers(unittest.TestCase):
    def test_committed_readme_passes(self):
        self.assertEqual(errors(README), [])

    def test_committed_other_files_pass(self):
        self.assertEqual(other_errors(OTHER_TEXT), [])

    def test_a_number_changed_in_the_checked_region_fails(self):
        text = OTHER_TEXT.replace("was 0.481 with skew", "was 0.401 with skew")
        errs = other_errors(text)
        self.assertTrue(any("manifest passage not in" in e for e in errs), errs)
        self.assertTrue(any("unmapped number '0.401'" in e for e in errs), errs)

    def test_a_new_number_in_the_checked_region_fails_and_outside_it_does_not(self):
        start, end = OTHER["region"]
        inside = OTHER_TEXT.replace(end, "It took 42 tries.\n\n" + end)
        self.assertTrue(any("unmapped number '42'" in e for e in other_errors(inside)))
        outside = OTHER_TEXT.replace(start, "It took 42 tries.\n\n" + start)
        self.assertEqual(other_errors(outside), [])

    def test_a_missing_region_marker_fails(self):
        start, _ = OTHER["region"]
        errs = other_errors(OTHER_TEXT.replace(start, ""))
        self.assertTrue(any("needs exactly one" in e for e in errs), errs)

    def test_new_unmapped_number_fails(self):
        text = README.replace("## Limits", "Reads are 7x faster now.\n\n## Limits")
        self.assertTrue(any("unmapped number '7'" in e for e in errors(text)))

    def test_number_changed_in_prose_fails(self):
        text = README.replace(
            "median 120 ms, 65 to 592 ms", "median 66 ms, 65 to 592 ms"
        )
        errs = errors(text)
        # The edited passage no longer matches, so its numbers are unmapped.
        self.assertTrue(any("manifest passage not in README" in e for e in errs))
        self.assertTrue(any("unmapped number '66'" in e for e in errs))

    def test_value_disagreeing_with_data_fails(self):
        text = README.replace("703 writes and 704 reads", "803 writes and 704 reads")
        m = json.loads(json.dumps(MANIFEST))
        for claim in m["claims"]:
            if claim["text"].startswith("703 writes"):
                claim["text"] = claim["text"].replace("703", "803")
                claim["checks"][0]["value"] = "803"
        self.assertTrue(any("data says '703'" in e for e in errors(text, m)))

    def test_number_without_a_check_fails(self):
        m = json.loads(json.dumps(MANIFEST))
        for claim in m["claims"]:
            if claim["text"].startswith("703 writes"):
                claim["checks"] = claim["checks"][1:]
        self.assertTrue(
            any("'703'" in e and "has no check" in e for e in errors(README, m))
        )

    def test_edited_generated_block_fails(self):
        start = README.index(c.START)
        i = README.index("| lsm |", start)
        text = README[:i] + "| lsm | 999k" + README[i + len("| lsm |") :]
        self.assertTrue(any("generated YCSB block differs" in e for e in errors(text)))

    def test_code_and_names_are_exempt(self):
        text = README.replace(
            "## Limits", "Run `--rows 12345`; L0 and LZ4 are names.\n\n## Limits"
        )
        self.assertEqual(errors(text), [])


def with_claim(text, expr, value):
    """README plus one sentence, and a manifest with a claim for it."""
    m = json.loads(json.dumps(MANIFEST))
    m["claims"].append({"text": text, "checks": [{"value": value, "expr": expr}]})
    return README.replace("## Limits", text + "\n\n## Limits"), m


class RoundingRule(unittest.TestCase):
    """Round against this engine, never to its favour (Dec 30)."""

    def test_no_check_reads_evidence_figures_already_rounded_to_the_nearest(self):
        # evidence_summary.py writes these with round(); a check must read the raw run instead.
        rounded = [f"['{k}']" for k in ("first_write_ms_median", "first_write_ms_min", "first_write_ms_max", "bytes_per_row", "compression_ratio", "write_amplification")]
        manifest = json.loads((ROOT / "scripts/readme_numbers.json").read_text())
        for claim in manifest["claims"]:
            for ch in [claim, *claim.get("checks", [])]:
                e = ch.get("expr", "")
                if "results/evidence/summary.json" in e:
                    self.assertFalse([r for r in rounded if r in e], ch.get("value", claim["text"][:60]))

    def test_short_phase_ycsb_figures_stay_out(self):
        """The Dec 16 fillbench run's YCSB A and B phases lasted 0.91 to 4.12 s; the
        40M-operation and 4-thread runs replace them (results/2026-12-16-rocksdb-reads-hwcrc/outcome.md)."""
        text = " ".join(README.split())
        self.assertNotIn("3.98x to 5.66x", text)
        self.assertNotIn("YCSB A ran at 1.21x to 1.42x", text)
        self.assertIn("that run's YCSB A and B run phases lasted a few seconds at most, too short to trust", text)

    def test_lossy_figures_are_seen_through_commas_and_percent(self):
        self.assertTrue(c._lost(1234.6, "1,235"))
        self.assertFalse(c._lost(1235, "1,235"))
        self.assertFalse(c._lost(0.125, "12.5%", "100"))
        self.assertTrue(c._lost(0.1256, "12.6%", "100"))
        n = len(c._LOSSY)
        c.f(0.125, ".1%")
        c.f(1235, ",.0f")
        self.assertEqual(len(c._LOSSY), n)
        c.f(1234.6, ",.0f")
        self.assertEqual(c._LOSSY[-1], (1234.6, ",.0f", "1,235"))
        del c._LOSSY[n:]

    def test_k_helpers_switch_to_thousands_at_10000(self):
        self.assertEqual(c.kdown(10_000), "10k")
        self.assertEqual(c.kup(10_000), "10k")
        self.assertEqual(c.kdown(9_999.5), "9999")
        self.assertEqual(c.kup(50_400), "51k")
        self.assertEqual(c.kdown(50_900), "50k")

    def test_main_reports_stale_allowlist_entries_and_undated_citations(self):
        import contextlib
        import io
        import sys
        from unittest import mock

        import result_kinds

        out = io.StringIO()
        with (
            mock.patch.object(c, "check", return_value=([], 0, 0)),
            mock.patch.object(c, "read", return_value='{"claims": []}'),
            mock.patch.object(c, "stale_audited", return_value=["stale hash 0123456789abcdef"]),
            mock.patch.object(result_kinds, "stale_citations", return_value=["an undated Dec 3 passage"]),
            mock.patch.object(sys, "argv", ["check_readme_numbers.py"]),
            contextlib.redirect_stdout(out),
            self.assertRaises(SystemExit),
        ):
            c.main()
        self.assertIn("stale hash 0123456789abcdef", out.getvalue())
        self.assertIn("older result cited undated: an undated Dec 3 passage", out.getvalue())

    def test_down_and_up_round_one_way(self):
        self.assertEqual(c.down(1.2971, ".2f"), "1.29")
        self.assertEqual(c.up(1.2911, ".2f"), "1.30")
        self.assertEqual(c.down(0.9981, ".2f"), "0.99")
        self.assertEqual(c.up(88.27, ".0f"), "89")
        self.assertEqual(c.down(1234567.8, ",.0f"), "1,234,567")
        self.assertEqual(c.up(0.12301, ".1%"), "12.4%")
        self.assertEqual(c.kdown(617800), "617k")
        self.assertEqual(c.kup(868771), "869k")
        self.assertEqual(c.kdown(9999.5), "9999")

    def test_exact_values_do_not_move(self):
        # 0.29 is 0.28999... in binary; its shortest repr is what is rounded.
        for x in (0.29, 1.25, 2.0, 0.1):
            self.assertEqual(c.down(x, ".2f"), f"{x:.2f}")
            self.assertEqual(c.up(x, ".2f"), f"{x:.2f}")

    def test_only_fixed_point_specs(self):
        with self.assertRaises(ValueError):
            c.down(1.5, ".3g")

    def test_span_collapses_equal_ends(self):
        self.assertEqual(c.span(1.291, 1.2971, c.down), "1.29x")
        self.assertEqual(c.span(1.2160, 1.4294, c.down), "1.21x to 1.42x")
        self.assertEqual(c.span(8.0101, 8.1231, c.up), "8.02x to 8.13x")

    def test_a_new_check_rounding_to_the_nearest_fails(self):
        text, m = with_claim("A ratio of 1.23x here.", "f(1.2345, '.2f') + 'x'", "1.23x")
        errs = errors(text, m)
        self.assertTrue(any("rounds 1.2345 to the nearest" in e for e in errs), errs)

    def test_k_and_round_are_watched_too(self):
        for expr, value in (("k(12345.0)", "12k"), ("str(round(2.345, 1))", "2.3")):
            with self.subTest(expr=expr):
                text, m = with_claim(f"It ran at {value} here.", expr, value)
                self.assertTrue(any("to the nearest" in e for e in errors(text, m)))

    def test_a_directed_or_exact_rounding_passes(self):
        for expr, value in (("down(1.2345, '.2f') + 'x'", "1.23x"), ("f(1.25, '.2f') + 'x'", "1.25x"), ("k(12000)", "12k")):
            with self.subTest(expr=expr):
                text, m = with_claim(f"A ratio of {value} here.", expr, value)
                self.assertEqual(errors(text, m), [])

    def test_an_audited_expression_passes_and_an_edited_one_fails(self):
        _claim, check = next(
            (cl, ch) for cl in MANIFEST["claims"] for ch in cl["checks"]
            if "expr" in ch and c.expr_key(ch["expr"]) in c.AUDITED
        )
        self.assertEqual(errors(README), [])
        m = json.loads(json.dumps(MANIFEST))
        for cl in m["claims"]:
            for ch in cl["checks"]:
                if ch.get("expr") == check["expr"]:
                    ch["expr"] = "(" + ch["expr"] + ")"
        self.assertTrue(any("to the nearest" in e for e in errors(README, m)))

    def test_the_audited_list_has_no_stale_entry_and_a_stale_one_fails(self):
        used = set()
        for cl in MANIFEST["claims"] + [x for o in MANIFEST["other_files"] for x in o["claims"]]:
            for ch in cl["checks"]:
                if "expr" in ch:
                    c._LOSSY.clear()
                    c.evaluate(ch["expr"])
                    if c._LOSSY:
                        used.add(c.expr_key(ch["expr"]))
        self.assertEqual(c.stale_audited(c.AUDITED, used), [])
        self.assertEqual(len(c.stale_audited(c.AUDITED | {"0123456789abcdef"}, used)), 1)
        # Every listed expression is still one that rounds to the nearest.
        self.assertLessEqual(c.AUDITED, used)


class AmpHelpers(unittest.TestCase):
    P3 = "results/compaction/2026-12-08-linux/paired-3"

    def test_ratios_are_ours_over_rocksdb_per_workload_smallest_first(self):
        r = c.amp_ratios(self.P3, "write_amp")
        self.assertEqual(len(r), 8)
        self.assertEqual(r, sorted(r))
        # A, 1 thread, round-robin: 2.72 against RocksDB's 2.84 on A.
        self.assertAlmostEqual(r[0], 0.957, places=3)
        # The base build's are the larger ones.
        self.assertGreater(c.amp_ratios(self.P3, "write_amp", "base")[0], r[-1])

    def test_figures_are_split_by_engine(self):
        ours = c.amp_figures(self.P3, "flush")
        rocks = c.amp_figures(self.P3, "flush", "head", "rocksdb")
        self.assertEqual((len(ours), len(rocks)), (8, 2))
        self.assertTrue(all(0.51 < x["median"] < 0.53 for x in ours))
        self.assertTrue(all(0.50 < x["median"] < 0.52 for x in rocks))

    def test_apart_counts_configurations_whose_ranges_do_not_overlap(self):
        self.assertEqual(c.amp_apart(self.P3, "write_amp"), 8)
        self.assertEqual(c.amp_apart(self.P3, "space_amp"), 5)
        self.assertEqual(c.amp_apart(self.P3, "compaction"), 0)

    S10 = "results/compaction/2026-12-10-linux-statsoff/runner/ycsb-10m.jsonl"

    def test_study_ratios_are_ours_over_rocksdb_off_on_the_os_count(self):
        r = c.amp_study_ratios(self.S10, "write")
        self.assertEqual(len(r), 8)
        self.assertEqual(r, sorted(r))
        # A, 1 thread, min-overlap: 3.1334 against RocksDB's 2.8866 (off), OS counts.
        self.assertAlmostEqual(r[0], 3.1334 / 2.8866, places=3)
        on = c.amp_study_ratios(self.S10, "write", "rocksdb, statistics on")
        self.assertNotEqual(on, r)

    def test_study_medians_are_one_per_workload(self):
        off = c.amp_study_medians(self.S10, "write", "rocksdb, statistics off")
        self.assertEqual(len(off), 2)
        self.assertTrue(all(2.88 < x < 2.89 for x in off))
        space = c.amp_study_medians(self.S10, "space", "lsm, 4 thread(s), round-robin")
        self.assertTrue(all(1.2 < x < 1.4 for x in space))


if __name__ == "__main__":
    unittest.main()

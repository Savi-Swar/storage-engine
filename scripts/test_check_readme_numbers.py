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
            mock.patch.object(c, "check_docs", return_value=(0, 0, {1: 0, 2: 0}, {1: 0, 2: 0})),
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
                # These read no file, which is its own error (NumberSources).
                errs = [e for e in errors(text, m) if "reads no committed file" not in e]
                self.assertEqual(errs, [])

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


def claims_of(manifest=MANIFEST):
    return manifest["claims"] + [x for o in manifest["other_files"] for x in o["claims"]]


def small(checks, text="It took 42 tries."):
    """Errors and the unsourced count for one sentence with these checks."""
    errs = []
    n = c.check_claims(text, [{"text": text, "checks": checks}], "note.md", None, errs)[2]
    return errs, n


def doc_errors(doc, text, entry):
    errs = []
    c.check_doc(doc, text, entry, errs)
    return errs


class NumberSources(unittest.TestCase):
    """The unsourced-number count of every file is exact, both ways, and a
    number counts as sourced only through a check that can fail."""

    DOC = "docs/mvcc.md"
    DOC_TEXT = (ROOT / DOC).read_text()
    DOC_ENTRY = json.loads((ROOT / c.doc_manifest_path(DOC)).read_text())

    def test_the_committed_counts_are_the_counts(self):
        _, _, _ = c.check(README, MANIFEST)
        readme = c.check_claims(README, MANIFEST["claims"], "README.md", None, [])[2]
        self.assertEqual(readme, MANIFEST["unsourced"])
        errs = []
        _, _, in_docs, files = c.check_docs(errs)
        self.assertEqual(errs, [])
        entries = [json.loads((ROOT / c.doc_manifest_path(d)).read_text()) for d in c.doc_paths()]
        for tier in (1, 2):
            self.assertEqual(in_docs[tier], sum(e["unsourced"] for e in entries if e["tier"] == tier))
            self.assertEqual(files[tier], sum(e["tier"] == tier for e in entries))
        self.assertEqual(files[1] + files[2], len(list((ROOT / "docs").glob("*.md"))))

    def test_the_readme_count_fails_one_too_high_and_one_too_low(self):
        for delta, word in ((1, "lower `unsourced` to"), (-1, "source the new numbers")):
            with self.subTest(delta=delta):
                m = dict(MANIFEST, unsourced=MANIFEST["unsourced"] + delta)
                errs = errors(README, m)
                self.assertEqual(len(errs), 1, errs)
                self.assertIn(word, errs[0])
                self.assertIn(f"README.md: {MANIFEST['unsourced']} unsourced numbers", errs[0])

    def test_a_count_must_be_a_whole_number(self):
        for bad in (None, True, "47", 47.0):
            with self.subTest(bad=bad):
                errs = []
                c.count_matches("README.md", 47, bad, "the manifest", errs)
                self.assertEqual(len(errs), 1)
                self.assertIn("needs `unsourced`", errs[0])
        errs = []
        c.count_matches("README.md", 47, 47, "the manifest", errs)
        self.assertEqual(errs, [])
        m = {k: v for k, v in MANIFEST.items() if k != "unsourced"}
        self.assertTrue(any("needs `unsourced`" in e for e in errors(README, m)))

    def test_the_other_files_count_is_exact_too(self):
        self.assertEqual(other_errors(OTHER_TEXT), [])
        for delta in (1, -1):
            entry = dict(OTHER, unsourced=OTHER["unsourced"] + delta)
            errs = other_errors(OTHER_TEXT, entry)
            self.assertEqual(len(errs), 1, errs)
            self.assertIn("unsourced numbers", errs[0])

    def test_every_why_has_a_kind_from_the_closed_list(self):
        self.assertEqual(c.LITERAL_KINDS, ("date", "target", "pr", "name", "definition", "unsourced"))
        whys = [ch for cl in claims_of() for ch in cl["checks"] if "why" in ch]
        self.assertGreater(len(whys), 100)
        for ch in whys:
            self.assertIn(ch["kind"], c.LITERAL_KINDS, ch)
        self.assertEqual(small([{"value": "42", "why": "a goal", "kind": "target"}]), ([], 0))
        self.assertEqual(small([{"value": "42", "why": "by hand", "kind": "unsourced"}]), ([], 1))
        for bad in (None, "config", "setting", "label", "measured", "Date", ""):
            with self.subTest(bad=bad):
                check = {"value": "42", "why": "a goal", "kind": bad}
                if bad is None:
                    del check["kind"]
                errs, _ = small([check])
                self.assertTrue(any("a `why` needs a `kind`" in e for e in errs), errs)
                # The number it vouched for is then vouched for by nothing.
                self.assertTrue(any("has no check" in e for e in errs), errs)
        errs, _ = small([{"value": "42", "why": "", "kind": "target"}])
        self.assertTrue(any("an empty `why`" in e for e in errs), errs)

    def test_the_longest_check_around_a_number_decides(self):
        open_ = {"value": "42", "why": "by hand", "kind": "unsourced"}
        goal = {"value": "42 tries", "why": "a goal", "kind": "target"}
        self.assertEqual(small([open_, goal]), ([], 0))
        self.assertEqual(small([goal, open_]), ([], 0))
        # A bare value does not vouch for a number a longer check names.
        bare = {"value": "42", "why": "a goal", "kind": "target"}
        named = {"value": "42 tries", "why": "by hand", "kind": "unsourced"}
        self.assertEqual(small([bare, named]), ([], 1))
        self.assertEqual(small([named, bare]), ([], 1))
        text = "A 4 KiB write at 4 threads."
        four = {"value": "4", "why": "a goal", "kind": "target"}
        kib = {"value": "4 KiB", "why": "by hand", "kind": "unsourced"}
        threads = {"value": "4 threads", "why": "a goal", "kind": "target"}
        for checks in ([threads, kib], [kib, threads]):
            self.assertEqual(small(checks, text), ([], 1))
        self.assertEqual(small([dict(four, kind="unsourced")], text), ([], 2))
        # Two checks with one value and two kinds: which place each means
        # is not said, so it fails, whichever comes first.
        pinned = {"value": "42", "test": "scripts/test_check_readme_numbers.py::NumberSources.test_every_why_has_a_kind_from_the_closed_list"}
        read = {"value": "42", "expr": "str(len(exist(['CLAUDE.md'])) + 41)"}
        for other in (open_, pinned, read):
            for checks in ([bare, other], [other, bare]):
                with self.subTest(checks=checks):
                    errs, _ = small(checks)
                    self.assertEqual(len(errs), 1, errs)
                    self.assertIn("has checks of two kinds", errs[0])
        self.assertEqual(small([bare, dict(bare, kind="name")]), ([], 0))
        self.assertEqual(small([pinned, read]), ([], 0))
        self.assertEqual(small([open_, dict(open_)]), ([], 1))
        # A value that only starts a number does not vouch for it.
        errs, _ = small([{"value": "4", "why": "a goal", "kind": "target"}])
        self.assertEqual(len(errs), 1, errs)
        self.assertIn("number '42' in passage", errs[0])
        errs, _ = small([{"value": "took 4", "why": "a goal", "kind": "target"}])
        self.assertEqual(len(errs), 1, errs)
        # Two values as long around one number: the lower level counts.
        left = {"value": "took 42", "why": "a goal", "kind": "target"}
        right = {"value": "42 trie", "why": "by hand", "kind": "unsourced"}
        for checks in ([left, right], [right, left]):
            self.assertEqual(small(checks), ([], 1))
        # Two passages over one number: the better-vouched one counts,
        # whichever comes first in the manifest.
        wide = {"text": "It took 42 tries.", "checks": [open_]}
        narrow = {"text": "42 tries", "checks": [goal]}
        for claims in ([wide, narrow], [narrow, wide]):
            errs = []
            n = c.check_claims("It took 42 tries.", claims, "note.md", None, errs)[2]
            self.assertEqual((errs, n), ([], 0))
        # A passage that occurs twice counts its numbers twice.
        twice = "It took 42 tries. Again: It took 42 tries."
        errs = []
        n = c.check_claims(twice, [{"text": "It took 42 tries.", "checks": [open_]}], "note.md", None, errs)[2]
        self.assertEqual((errs, n), ([], 2))

    def test_retagging_a_number_moves_the_count(self):
        m = json.loads(json.dumps(MANIFEST))
        ch = next(
            ch for cl in m["claims"] for ch in cl["checks"]
            if ch.get("kind") == "unsourced" and len(c.NUMBER.findall(ch["value"])) == 1
        )
        ch["kind"] = "target"
        errs = errors(README, m)
        self.assertTrue(errs and all("unsourced numbers" in e and "lower" in e for e in errs), errs)
        m = json.loads(json.dumps(MANIFEST))
        ch = next(ch for cl in m["claims"] for ch in cl["checks"] if ch.get("kind") == "date")
        ch["kind"] = "unsourced"
        errs = errors(README, m)
        self.assertTrue(errs and all("source the new numbers" in e for e in errs), errs)

    def test_a_new_unsourced_claim_in_the_readme_fails_on_the_count(self):
        text = README.replace("## Limits", "It took 42 tries.\n\n## Limits")
        m = json.loads(json.dumps(MANIFEST))
        m["claims"].append({"text": "It took 42 tries.", "checks": [{"value": "42", "why": "counted by hand", "kind": "unsourced"}]})
        errs = errors(text, m)
        self.assertEqual(len(errs), 1, errs)
        self.assertIn(f"README.md: {MANIFEST['unsourced'] + 1} unsourced numbers", errs[0])
        m["unsourced"] += 1
        self.assertEqual(errors(text, m), [])

    def test_an_expression_that_reads_no_file_fails(self):
        for expr in ("'42'", "str(6 * 7)", "str(len(['results/2026-12-03/ycsb.jsonl']) + 41)"):
            with self.subTest(expr=expr):
                errs, n = small([{"value": "42", "expr": expr}])
                self.assertEqual(len(errs), 1, errs)
                self.assertIn("reads no committed file", errs[0])
        ok = "str(len(exist(['results/2026-12-03/ycsb.jsonl'])) + 41)"
        self.assertEqual(small([{"value": "42", "expr": ok}]), ([], 0))
        # A read by an earlier expression does not vouch for the next one.
        errs, _ = small([{"value": "42", "expr": ok}, {"value": "42", "expr": "'42'"}])
        self.assertEqual(len(errs), 1, errs)

    def test_every_committed_expression_reads_a_file(self):
        n = 0
        for cl in claims_of():
            for ch in cl["checks"]:
                if "expr" in ch:
                    c._READS.clear()
                    c.evaluate(ch["expr"])
                    self.assertTrue(c._READS, ch["expr"])
                    n += 1
        self.assertGreater(n, 900)

    def test_a_check_is_exactly_one_of_expr_test_and_why(self):
        expr = "str(len(exist(['CLAUDE.md'])) + 41)"
        for check in (
            {"value": "42", "expr": expr, "why": "also this", "kind": "date"},
            {"value": "42", "expr": expr, "test": "scripts/test_check_readme_numbers.py::NumberSources.test_exist_and_quote"},
            {"value": "42", "kind": "date"},
            {"value": "42"},
        ):
            with self.subTest(check=check):
                errs, _ = small([check])
                self.assertTrue(any("exactly one of" in e for e in errs), errs)
                self.assertTrue(any("has no check" in e for e in errs), errs)

    def test_exist_and_quote(self):
        self.assertEqual(c.exist(["README.md"]), ["README.md"])
        with self.assertRaises(ValueError):
            c.exist(["README.md", "results/no-such-file.json"])
        with self.assertRaises(ValueError):
            c.exist(["results"])  # a directory is not a committed file
        self.assertEqual(c.quote("CLAUDE.md", "LSM-tree key-value and\n   time-series"), "LSM-tree key-value and\n   time-series")
        with self.assertRaises(ValueError):
            c.quote("CLAUDE.md", "LSM-tree key-value and space-series")
        c._READS.clear()
        c.quote("CLAUDE.md", "storage engine")
        self.assertEqual(c._READS, ["CLAUDE.md"])

    # ---- docs/*.md ---------------------------------------------------------

    def test_a_doc_with_no_claims_counts_every_number(self):
        self.assertEqual(self.DOC_ENTRY["claims"], [])
        spans = c.exempt_spans(self.DOC_TEXT)
        forms = c.literal_form_spans(self.DOC_TEXT)
        claims = [
            m for m in c.NUMBER.finditer(self.DOC_TEXT)
            if not any(a <= m.start() < b for a, b in spans)
        ]
        in_a_form = [m for m in claims if any(a <= m.start() and m.end() <= b for a, b, _ in forms)]
        self.assertEqual(self.DOC_ENTRY["unsourced"], len(claims) - len(in_a_form))
        self.assertGreater(len(in_a_form), 0)
        self.assertGreater(len(claims), len(in_a_form))
        self.assertEqual(doc_errors(self.DOC, self.DOC_TEXT, self.DOC_ENTRY), [])

    def test_dates_and_identifiers_are_told_by_their_form_in_a_doc(self):
        def loose(text):
            errs = []
            n = c.check_claims(text, [], "docs/x.md", None, errs, loose=True)[2]
            self.assertEqual(errs, [])
            return n

        for text in (
            "Run on 2026-12-30.",
            "Recorded 2026-12-04T01:25Z and 2026-12-04T01:25:07Z.",
            "Merged (Dec 16), rerun Dec 3, 2026, and on December 7.",
            "Between 06:42Z and 07:56Z, then 15:33:10Z.",
            "See PR 57, PRs 158 and PR #3.",
            "Run 52685438931, job 159762537778.",
            "At af94e37, 350b9c8, 53b24bf and 9821e887381a3e36.",
            "On Sept 3, June 5, Jul 4, March 9 and Sep. 30.",
            "At 248398e and 149165e.",
        ):
            with self.subTest(text=text):
                self.assertEqual(loose(text), 0)
        # A figure next to one, or shaped almost like one, still counts.
        for text, n in (
            ("Dec 10, 6 rounds.", 1),
            ("Dec 7.5 is not a date.", 1),
            ("Dec 10,000 is not a date.", 1),
            ("Dec 7 and 8.", 1),
            ("In 2026 it ran 12 times.", 2),
            ("2026-12 is a month.", 2),
            ("It took 12:30 on the clock.", 2),
            ("57 PRs.", 1),
            ("PR 57 took 3 tries.", 1),
            ("PR 57.5 is not a PR.", 1),
            ("10000000000 rows and 100000000000 bytes.", 2),
            ("1234567890 is ten digits, 1234567890123 thirteen.", 2),
            ("29,300,000,000 bytes.", 1),
            ("12345678901.5 ms.", 1),
            ("1000000 rows.", 1),
            ("deadbeef has no digit, abc1234 is a hash, 1234567 is a count.", 1),
            ("Decode 12 blocks.", 1),
            ("Mark 3 failed.", 1),
            ("Maybe 3 runs.", 1),
            ("Margin 10.", 1),
            ("Octets 16.", 1),
            ("Dec 99.", 1),
            ("Dec 0.", 1),
            ("Dec 31 and Dec 32.", 1),
            ("Dec 100.", 1),
            ("Dec 3, 1999.", 1),
            ("On Dec 3, 2048 keys were read.", 1),
            ("On Dec 3, 2026,000 keys were read.", 1),
            ("On Dec 3, 2026,5 keys were read.", 1),
            ("On Dec 3, 2026..5 keys were read.", 1),
            ("Dec 3, 2026, 6 rounds.", 1),
            ("1999-12-30 is before the project.", 3),
            ("In amp-2026-12-30 the run failed.", 3),
            ("PR 57th.", 1),
            ("The UPR 57 form.", 1),
            ("12345678901.x5 is a key.", 1),
            ("An offset of -12345678901 ns.", 1),
            ("At 123abc, six characters.", 1),
            ("1048576b and 16777216e are sizes.", 2),
        ):
            with self.subTest(text=text):
                self.assertEqual(loose(text), n)
        self.assertEqual([k for k, _, _ in c.LITERAL_FORMS], ["date"] * 3 + ["name"] * 3)
        # The README names every number in a claim: no form exempts one.
        errs = []
        c.check_claims("Run on 2026-12-30.", [], "README.md", None, errs)
        self.assertEqual(len(errs), 3, errs)

    def test_a_number_added_to_or_taken_from_a_doc_fails(self):
        n = self.DOC_ENTRY["unsourced"]
        errs = doc_errors(self.DOC, self.DOC_TEXT + "\nIt took 42 tries.\n", self.DOC_ENTRY)
        self.assertEqual(len(errs), 1, errs)
        self.assertIn(f"{self.DOC}: {n + 1} unsourced numbers", errs[0])
        self.assertIn("source the new numbers", errs[0])
        first = next(
            m for m in c.NUMBER.finditer(self.DOC_TEXT)
            if not any(a <= m.start() < b for a, b in c.exempt_spans(self.DOC_TEXT))
        )
        fewer = self.DOC_TEXT[: first.start()] + "some" + self.DOC_TEXT[first.end() :]
        errs = doc_errors(self.DOC, fewer, self.DOC_ENTRY)
        self.assertEqual(len(errs), 1, errs)
        self.assertIn(f"lower `unsourced` to {n - 1}", errs[0])
        # In code, a number is not a claim.
        self.assertEqual(doc_errors(self.DOC, self.DOC_TEXT + "\nRun `--rows 42`.\n", self.DOC_ENTRY), [])

    def test_a_doc_claim_lowers_the_count_only_when_it_is_sourced(self):
        n = self.DOC_ENTRY["unsourced"]
        text = self.DOC_TEXT + "\nIt read 1 file.\n"
        sourced = {"value": "1", "expr": "str(len(exist(['CLAUDE.md'])))"}
        tested = {"value": "1", "test": "scripts/test_check_readme_numbers.py::NumberSources.test_exist_and_quote"}
        dated = {"value": "1", "why": "the first prediction", "kind": "name"}
        open_ = {"value": "1", "why": "counted by hand", "kind": "unsourced"}
        for check, count in ((sourced, n), (tested, n), (dated, n), (open_, n + 1)):
            with self.subTest(check=check):
                entry = dict(self.DOC_ENTRY, claims=[{"text": "It read 1 file.", "checks": [check]}], unsourced=count)
                self.assertEqual(doc_errors(self.DOC, text, entry), [])
                wrong = dict(entry, unsourced=count + 1)
                self.assertEqual(len(doc_errors(self.DOC, text, wrong)), 1)
        # A doc claim is held to the README's rules.
        entry = dict(self.DOC_ENTRY, claims=[{"text": "It read 1 file.", "checks": [{"value": "1", "expr": "'2'"}]}])
        errs = doc_errors(self.DOC, text, entry)
        self.assertTrue(any("data says '2'" in e for e in errs), errs)
        self.assertTrue(any("reads no committed file" in e for e in errs), errs)
        entry = dict(self.DOC_ENTRY, claims=[{"text": "It read 9 files.", "checks": [sourced]}])
        self.assertTrue(any("manifest passage not in docs/mvcc.md" in e for e in doc_errors(self.DOC, text, entry)))

    def test_a_test_check_must_name_a_test_that_exists(self):
        here = "scripts/test_check_readme_numbers.py"
        self.assertTrue(c.test_exists(f"{here}::NumberSources.test_exist_and_quote"))
        for bad in (
            f"{here}::NumberSources.test_no_such_test",
            f"{here}::NumberSources.test_exist_and",  # the start of a name is not the name
            f"{here}::AmpHelpers.test_exist_and_quote",  # the method is in another class
            f"{here}::test_exist_and_quote",
            "scripts/test_no_such_file.py::NumberSources.test_exist_and_quote",
            "scripts/check_readme_numbers.py::NumberSources.test_exist_and_quote",
            "",
            None,
        ):
            with self.subTest(bad=bad):
                self.assertFalse(c.test_exists(bad))
        # Only a test module counts, whatever a script's classes are called.
        import tempfile
        from unittest import mock

        with tempfile.TemporaryDirectory(prefix="number-sources-") as d:
            (Path(d) / "scripts").mkdir()
            body = "class Pins:\n    def test_it(self):\n        pass\n"
            (Path(d) / "scripts/test_pins.py").write_text(body)
            (Path(d) / "scripts/pins.py").write_text(body)
            with mock.patch.object(c, "ROOT", Path(d)):
                self.assertTrue(c.test_exists("scripts/test_pins.py::Pins.test_it"))
                self.assertFalse(c.test_exists("scripts/pins.py::Pins.test_it"))
        text = self.DOC_TEXT + "\nIt read 1 file.\n"
        entry = dict(self.DOC_ENTRY, claims=[{"text": "It read 1 file.", "checks": [{"value": "1", "test": f"{here}::NumberSources.test_gone"}]}])
        errs = doc_errors(self.DOC, text, entry)
        self.assertTrue(any("no test" in e for e in errs), errs)
        self.assertTrue(any("has no check" in e for e in errs), errs)

    def test_a_doc_manifest_names_its_own_doc(self):
        entry = dict(self.DOC_ENTRY, path="docs/raft.md")
        self.assertTrue(any("`path` must be 'docs/mvcc.md'" in e for e in doc_errors(self.DOC, self.DOC_TEXT, entry)))

    def docs_tree(self, d, docs, readme="No docs cited.\n"):
        """A repo root with these docs: {name: (tier or None, text)}."""
        root = Path(d)
        (root / "docs").mkdir()
        (root / c.DOC_MANIFESTS).mkdir(parents=True)
        (root / "README.md").write_text(readme)
        for name, (tier, text) in docs.items():
            (root / f"docs/{name}.md").write_text(text)
            if tier is not None:
                errs = []
                n = c.check_claims(text, [], name, None, errs, loose=True)[2]
                entry = {"path": f"docs/{name}.md", "tier": tier, "unsourced": n, "claims": []}
                (root / c.DOC_MANIFESTS / f"{name}.json").write_text(json.dumps(entry))
        return root

    RECORD = "# A study\n\n> Dated working record (written 2026-12-22), not a current claim: it is not kept current.\n\nIt took 42 tries.\n"

    def test_a_doc_without_a_manifest_and_a_manifest_without_a_doc_fail(self):
        import tempfile
        from unittest import mock

        with tempfile.TemporaryDirectory(prefix="number-sources-") as d:
            root = self.docs_tree(d, {"a": (1, "It took 42 tries and 7 more.\n"), "b": (None, "No figures here.\n")})
            (root / c.DOC_MANIFESTS / "gone.json").write_text(json.dumps({"path": "docs/gone.md", "tier": 1, "unsourced": 0, "claims": []}))
            with mock.patch.object(c, "ROOT", root):
                errs = []
                totals = c.check_docs(errs)
                self.assertEqual(totals, (0, 0, {1: 2, 2: 0}, {1: 1, 2: 0}))
                self.assertEqual(len(errs), 2, errs)
                self.assertTrue(any(e.startswith("docs/b.md: no scripts/doc_numbers/b.json") for e in errs), errs)
                self.assertTrue(any(e.startswith("scripts/doc_numbers/gone.json: no such doc") for e in errs), errs)
                (root / c.DOC_MANIFESTS / "gone.json").unlink()
                (root / c.DOC_MANIFESTS / "b.json").write_text(json.dumps({"path": "docs/b.md", "tier": 1, "unsourced": 0, "claims": []}))
                errs = []
                self.assertEqual(c.check_docs(errs), (0, 0, {1: 2, 2: 0}, {1: 2, 2: 0}))
                self.assertEqual(errs, [])

    def test_every_doc_is_in_exactly_one_tier(self):
        tiers = c.doc_tiers()
        self.assertEqual(sorted(tiers), c.doc_paths())
        self.assertTrue(all(t in (1, 2) for t in tiers.values()), tiers)
        self.assertEqual(
            sorted(d for d, t in tiers.items() if t == 2),
            ["docs/amp-20.md", "docs/backup-1tb.md", "docs/incident-2026-12-04-stale-timestamp.md", "docs/pick-study.md"],
        )
        # Linked from the README means tier 1.
        for doc in c.tier2_docs():
            self.assertFalse(c.cites(README, doc), doc)
        for bad in (None, 0, 3, "1", True, 1.5):
            with self.subTest(bad=bad):
                entry = dict(self.DOC_ENTRY, tier=bad)
                if bad is None:
                    del entry["tier"]
                errs = doc_errors(self.DOC, self.DOC_TEXT, entry)
                self.assertEqual(len(errs), 1, errs)
                self.assertIn("`tier` must be 1", errs[0])

    def test_a_working_record_says_so_under_its_title_and_a_current_doc_does_not(self):
        name = "docs/study.md"
        record = {"path": name, "tier": 2, "unsourced": 1, "claims": []}
        self.assertEqual(doc_errors(name, self.RECORD, record), [])
        for text in (
            self.RECORD.replace("> Dated working record (written 2026-12-22), not a current claim: it is not kept current.\n\n", ""),
            self.RECORD.replace("(written 2026-12-22)", "(written in December)"),
            self.RECORD.replace("> Dated", "Dated"),
            self.RECORD.replace("> Dated", "Note: > Dated"),  # it starts its line
            self.RECORD.replace(", not a current claim: it is not kept current.", "."),
            self.RECORD.replace("(written 2026-12-22)", "(written 2026-12)"),  # a whole date
            self.RECORD.replace("(written 2026-12-22)", "(written 1999-12-22)"),
            # The line is under the title, not somewhere below.
            "# A study\n\n" + "Text.\n\n" * 3 + self.RECORD.split("\n", 2)[2],
            "# A study\n" + "\n" * 5 + self.RECORD.split("\n", 2)[2],  # on line 7
        ):
            with self.subTest(text=text[:60]):
                n = c.check_claims(text, [], name, None, [], loose=True)[2]
                errs = doc_errors(name, text, dict(record, unsourced=n))
                self.assertEqual(len(errs), 1, errs)
                self.assertIn("a tier 2 doc says so under its title", errs[0])
        on_line_6 = "# A study\n" + "\n" * 4 + self.RECORD.split("\n", 2)[2]
        self.assertEqual(on_line_6.split("\n")[5][:7], "> Dated")
        self.assertEqual(doc_errors(name, on_line_6, record), [])
        errs = doc_errors(name, self.RECORD, dict(record, tier=1))
        self.assertEqual(len(errs), 1, errs)
        self.assertIn("says tier 1", errs[0])
        for doc in c.tier2_docs():
            self.assertRegex("\n".join(c.read(doc).split("\n")[:6]), c.TIER2_HEADER)

    def test_the_readme_and_current_docs_do_not_cite_a_working_record(self):
        import tempfile
        from unittest import mock

        with tempfile.TemporaryDirectory(prefix="number-sources-") as d:
            root = self.docs_tree(d, {"study": (2, self.RECORD), "guide": (1, "A guide.\n"), "old-study": (2, self.RECORD + "See study.md.\n")})
            with mock.patch.object(c, "ROOT", root):
                errs = []
                c.check_docs(errs)
                self.assertEqual(errs, [])  # a working record may cite another
                for where, text in (("guide", "A guide; see [the study](study.md).\n"), ("guide", "A guide; see `docs/study.md`.\n")):
                    with self.subTest(text=text):
                        (root / f"docs/{where}.md").write_text(text)
                        errs = []
                        c.check_docs(errs)
                        self.assertEqual(len(errs), 1, errs)
                        self.assertIn("docs/guide.md cites docs/study.md, a dated working record", errs[0])
                (root / "docs/guide.md").write_text("A guide to case-study.md and study.mdx, which are other files.\n")
                errs = []
                c.check_docs(errs)
                self.assertEqual(errs, [])
                errs = []
                c.check_docs(errs, "The README cites docs/study.md.\n")
                self.assertEqual(len(errs), 1, errs)
                self.assertIn("README.md cites docs/study.md", errs[0])
                # Nor may an expression read one.
                errs = []
                text = "It took 42 tries."
                expr = "grep('docs/study.md', r'took (\\d+) tries')"
                c.check_claims(text, [{"text": text, "checks": [{"value": "42", "expr": expr}]}], "docs/guide.md", None, errs, loose=True)
                self.assertEqual(len(errs), 1, errs)
                self.assertIn("reads docs/study.md, a dated working record", errs[0])
                errs = []
                # However the path is spelled, and through a link or a folder.
                (root / "alias.md").symlink_to(root / "docs/study.md")
                for path in ("./docs/study.md", "docs/../docs/study.md", str(root / "docs/study.md"), "docs//study.md", "alias.md"):
                    with self.subTest(path=path):
                        errs = []
                        expr = f"grep({path!r}, r'took (\\d+) tries')"
                        c.check_claims(text, [{"text": text, "checks": [{"value": "42", "expr": expr}]}], "note.md", None, errs)
                        self.assertEqual(len(errs), 2, errs)
                        self.assertIn("write the path from the repository root", errs[0])
                        self.assertIn("has no check", errs[1])
                self.assertIn("reads docs, a dated working record", c.not_a_source("docs", "note.md", c.tier2_docs()))
                # Nor a current doc, which holds claims, not their evidence.
                errs = []
                expr = "grep('docs/guide.md', r'(A) guide') and '42'"
                c.check_claims(text, [{"text": text, "checks": [{"value": "42", "expr": expr}]}], "docs/guide.md", None, errs, loose=True)
                self.assertEqual(len(errs), 1, errs)
                self.assertIn("reads docs/guide.md, a file whose numbers this check counts", errs[0])

    def test_a_checked_file_and_the_manifests_are_not_sources(self):
        text = "It took 42 tries."
        for path in ("README.md", "scripts/readme_numbers.json", "scripts/doc_numbers/mvcc.json", "docs/mvcc.md", "CLAUDE.md"):
            with self.subTest(path=path):
                errs = []
                expr = f"str(len(exist([{path!r}])) + 41)"
                c.check_claims(text, [{"text": text, "checks": [{"value": "42", "expr": expr}]}], "CLAUDE.md", None, errs)
                self.assertEqual(len(errs), 1, errs)
                self.assertIn(f"reads {path}, a file whose numbers this check counts or its manifest", errs[0])
        # The same file is a source for another file's claim; a folder that
        # holds a checked file is not.
        self.assertEqual(small([{"value": "42", "expr": "str(len(exist(['CLAUDE.md'])) + 41)"}]), ([], 0))
        self.assertIsNone(c.not_a_source("results/tickload", "note.md", set()))
        for folder in ("docs", "scripts", "scripts/doc_numbers"):
            self.assertIsNotNone(c.not_a_source(folder, "note.md", set()), folder)
        self.assertIsNotNone(c.not_a_source("results", "results/x/prediction.md", set()))
        self.assertIsNone(c.not_a_source("docs-old/mvcc.md", "note.md", set()))
        self.assertIsNone(c.not_a_source("scripts/doc_numbers_old/x.json", "note.md", set()))
        for path in ("./CLAUDE.md", "docs/../CLAUDE.md", str(c.ROOT / "CLAUDE.md"), "scripts//report.py", "scripts/", ".", "readme.md", "claude.md", "Docs/mvcc.md", "docs/MVCC.md", "docs/no-such.md"):
            with self.subTest(path=path):
                for helper in (c.read, lambda p: c.exist([p])):
                    c._READS.clear()
                    with self.assertRaises(ValueError):
                        helper(path)
                    self.assertEqual(c._READS, [])

    def test_a_date_or_pr_why_holds_the_whole_of_it_and_nothing_else(self):
        for kind, value, text in (
            ("date", "Dec 8", "Run on Dec 8."),
            ("date", "December 8", "Run on December 8."),
            ("date", "Dec 3, 2026", "Run on Dec 3, 2026."),
            ("date", "Dec 16 and 17", "The Dec 16 and 17 runs."),
            ("date", "Dec 7 to 9", "From Dec 7 to 9."),
            ("date", "2026-12-08", "Run on 2026-12-08."),
            ("date", "results/2026-12-08-laptop/", "In results/2026-12-08-laptop/."),
            ("date", "2026-12-07T0027Z", "At 2026-12-07T0027Z."),
            ("date", "06:42Z", "At 06:42Z."),
            ("date", "dec-8", "See #the-dec-8-build."),
            ("pr", "PR 125", "Fixed in PR 125."),
            ("pr", "PRs 125", "See PRs 125."),
            ("pr", "pull/125", "See pull/125."),
        ):
            with self.subTest(value=value):
                self.assertEqual(small([{"value": value, "why": "when", "kind": kind}], text), ([], 0))
        for kind, value, text in (
            ("date", "8", "Run on Dec 8."),
            ("date", "2026", "Run in 2026."),
            ("date", "12", "Run in 2026-12."),
            ("date", "Dec 8 with 8", "Run on Dec 8 with 8 threads."),
            ("date", "Dec 99", "Run on Dec 99."),
            ("date", "Dec 0", "Run on Dec 0."),
            ("date", "Decode 12", "Decode 12 blocks."),
            ("date", "Mark 3", "Mark 3 failed."),
            ("date", "Dec 8 and 5 of", "Dec 8 and 5 of them."),
            ("date", "Dec 3, 2048 keys", "On Dec 3, 2048 keys were read."),
            ("date", "Dec 3, 2026,000", "On Dec 3, 2026,000 keys were read."),
            ("date", "Dec 3, 2026.5", "On Dec 3, 2026.5 keys were read."),
            ("date", "Dec 3, 2026,5", "On Dec 3, 2026,5 keys were read."),
            ("pr", "125", "Fixed in PR 125."),
            ("pr", "PR 125, 3", "Fixed in PR 125, 3 tries."),
            ("pr", "pull/12.5", "At pull/12.5."),
        ):
            with self.subTest(value=value):
                errs, _ = small([{"value": value, "why": "when", "kind": kind}], text)
                self.assertTrue(any(f"a `why` of kind {kind} holds only numbers that are part of one" in e for e in errs), errs)
                self.assertTrue(any("has no check" in e for e in errs), errs)
        # The hole this closes: a date's bare "8" vouching for a count of 8.
        text = "On Dec 8, all 8 configurations."
        errs, _ = small([{"value": "8", "why": "Dec 8", "kind": "date"}], text)
        self.assertEqual(len(errs), 3, errs)
        day = {"value": "Dec 8", "why": "the run's date", "kind": "date"}
        self.assertEqual(small([day, {"value": "8 configurations", "why": "by hand", "kind": "unsourced"}], text), ([], 1))
        n = 0
        for cl in claims_of():
            for ch in cl["checks"]:
                if ch.get("kind") in c.WHY_FORMS:
                    self.assertEqual(c.outside_forms(ch["value"], ch["kind"]), [], ch)
                    n += 1
        self.assertGreater(n, 150)

    def test_a_why_for_a_bare_number_names_one_place(self):
        text = "The target is 50 hours; it ran 50 hours."
        for kind in ("target", "name", "definition"):
            with self.subTest(kind=kind):
                errs, _ = small([{"value": "50", "why": "the goal", "kind": kind}], text)
                self.assertEqual(len(errs), 3, errs)
                self.assertIn("the number '50' is in passage", errs[0])
                self.assertIn("2 times", errs[0])
        goal = {"value": "target is 50", "why": "the goal", "kind": "target"}
        ran = {"value": "ran 50", "why": "by hand", "kind": "unsourced"}
        self.assertEqual(small([goal, ran], text), ([], 1))
        # Once is one place; a longer number that holds the digits is another number.
        self.assertEqual(small([{"value": "50", "why": "the goal", "kind": "target"}, {"value": "1,500", "why": "by hand", "kind": "unsourced"}], "Under 50 ms; 1,500 rows."), ([], 1))
        # An unsourced bare number is counted at every place.
        self.assertEqual(small([{"value": "50", "why": "by hand", "kind": "unsourced"}], text), ([], 2))

    def test_a_source_for_a_bare_number_names_one_place(self):
        # The hole this closes: the sum behind "0 violations" vouching for
        # "0 unknown", a different quantity with the same digits.
        text = "It found 0 violations and 0 unknown outcomes."
        read = "str(len(exist(['CLAUDE.md'])) - 1)"
        pinned = "scripts/test_check_readme_numbers.py::NumberSources.test_exist_and_quote"
        for source in ({"expr": read}, {"test": pinned}):
            with self.subTest(source=source):
                errs, _ = small([dict(source, value="0")], text)
                # The check that fails vouches for neither place.
                self.assertEqual(len(errs), 3, errs)
                self.assertIn("the number '0' is in passage", errs[0])
                self.assertIn("2 times", errs[0])
                self.assertIn("names one place", errs[0])
                self.assertEqual(sum("has no check" in e for e in errs), 2, errs)
                # A longer value names its place, and the other needs its own.
                named = {"value": "0 violations", **({"expr": read + " + ' violations'"} if "expr" in source else source)}
                errs, _ = small([named], text)
                self.assertEqual(len(errs), 1, errs)
                self.assertIn("number '0' in passage", errs[0])
                unknown = {"value": "0 unknown", "why": "by hand", "kind": "unsourced"}
                self.assertEqual(small([named, unknown], text), ([], 1))
                # A longer check around the other place does not free the bare one:
                # the rule reads the passage, not which check decides.
                errs, _ = small([dict(source, value="0"), unknown], text)
                self.assertTrue(any("names one place" in e for e in errs), errs)
                # Once is one place; other digits inside a longer number are not a place.
                once = "It found 0 violations in 1,000 runs at 0.5 ms, 10 of 10."
                rest = [{"value": v, "why": "by hand", "kind": "unsourced"} for v in ("1,000", "0.5", "10 of 10")]
                self.assertEqual(small([dict(source, value="0")] + rest, once), ([], 4))
        # A value with a comma or a point is a bare number too.
        for value, text in (("1,500", "It wrote 1,500 rows and read 1,500 rows."), ("0.5", "At 0.5 ms and 0.5 MiB.")):
            with self.subTest(value=value):
                errs, _ = small([{"value": value, "expr": "str(len(exist(['CLAUDE.md'])))"}], text)
                self.assertTrue(any("names one place" in e and "2 times" in e for e in errs), errs)
                self.assertEqual(sum("has no check" in e for e in errs), 2, errs)
        # Three places are more than one as well, and the count is the tokens'.
        errs, _ = small([{"value": "0", "expr": read}], "0 lost, 0 stale, 0 torn.")
        self.assertIn("3 times", errs[0])
        self.assertEqual(sum("has no check" in e for e in errs), 3, errs)
        # No committed check of any kind but unsourced breaks the rule.
        n = 0
        entries = [json.loads(p.read_text()) for p in sorted((ROOT / c.DOC_MANIFESTS).glob("*.json"))]
        for cl in claims_of() + [cl for e in entries for cl in e.get("claims", [])]:
            passage = " ".join(cl["text"].split())
            tokens = [m.group() for m in c.NUMBER.finditer(passage)]
            for ch in cl["checks"]:
                if ch.get("kind") != "unsourced" and c.NUMBER.fullmatch(ch["value"]):
                    # None where the digits are glued to a name: the 99 of "p99".
                    self.assertLessEqual(tokens.count(ch["value"]), 1, (passage[:60], ch["value"]))
                    n += 1
        self.assertGreater(n, 100)

    def test_main_prints_the_counts_and_fails_on_a_doc_error(self):
        import contextlib
        import io
        import sys
        from unittest import mock

        out = io.StringIO()
        with mock.patch.object(sys, "argv", ["check_readme_numbers.py"]), contextlib.redirect_stdout(out):
            c.main()
        # The checks counted are the README's and the other files', not the docs'.
        self.assertGreater(sum(len(cl["checks"]) for o in MANIFEST["other_files"] for cl in o["claims"]), 0)
        self.assertIn(f"README numbers OK: {sum(len(cl['checks']) for cl in claims_of())} checks,", out.getvalue())
        entries = [json.loads(p.read_text()) for p in (ROOT / c.DOC_MANIFESTS).glob("*.json")]
        t1, t2 = (sum(e["unsourced"] for e in entries if e["tier"] == t) for t in (1, 2))
        n1, n2 = (sum(e["tier"] == t for e in entries) for t in (1, 2))
        self.assertIn(
            f"Unsourced numbers: README.md {MANIFEST['unsourced']}; current docs (tier 1) {t1} in {n1} files; "
            f"dated working records (tier 2, not sourced) {t2} in {n2} files",
            out.getvalue(),
        )
        out = io.StringIO()
        with (
            mock.patch.object(c, "check_docs", side_effect=lambda errs, text: errs.append("docs/x.md: 3 unsourced numbers") or (0, 0, {1: 3, 2: 0}, {1: 1, 2: 0})),
            mock.patch.object(sys, "argv", ["check_readme_numbers.py"]),
            contextlib.redirect_stdout(out),
            self.assertRaises(SystemExit) as stop,
        ):
            c.main()
        self.assertEqual(stop.exception.code, 1)
        self.assertIn("docs/x.md: 3 unsourced numbers", out.getvalue())
        # An error in another checked file fails the run too.
        out = io.StringIO()
        with (
            mock.patch.object(c, "check_other", side_effect=lambda path, text, entry, errs: errs.append(f"{path}: broken") or (0, 0)),
            mock.patch.object(sys, "argv", ["check_readme_numbers.py"]),
            contextlib.redirect_stdout(out),
            self.assertRaises(SystemExit) as stop,
        ):
            c.main()
        self.assertEqual(stop.exception.code, 1)
        self.assertIn(f"{OTHER['path']}: broken", out.getvalue())

    def test_a_doc_with_a_bad_tier_is_in_neither_total(self):
        import tempfile
        from unittest import mock

        with tempfile.TemporaryDirectory(prefix="number-sources-") as d:
            root = self.docs_tree(d, {"a": (1, "It took 42 tries.\n"), "b": (2, self.RECORD), "c": (3, "It took 7 tries and 8 more.\n")})
            with mock.patch.object(c, "ROOT", root):
                errs = []
                _, _, unsourced, files = c.check_docs(errs)
        self.assertEqual((unsourced, files), ({1: 1, 2: 1}, {1: 1, 2: 1}))
        self.assertEqual(len(errs), 1, errs)
        self.assertIn("`tier` must be 1", errs[0])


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

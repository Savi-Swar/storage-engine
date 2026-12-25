#!/usr/bin/env python3
"""Score the amplification row's retry (prediction.md in this directory).

usage: python3 -I score.py <scored dir> [--json <out file>] [--commit <sha>]

The rules for a ratio, a cell, a cell's verdict, the checks and the row are
the Dec 23 scorer's, unchanged: this script loads
../2026-12-23-scored/score.py and calls it. It adds what the retry's
prediction adds:

- a row of this engine must say `score_less_in_flight: true`, the engine's
  default at the scored commit (no scored run passes a flag for it); a row
  that does not is refused (RowError), as a row with the wrong setup is;
- the three claims, each with its verdict:
  - `primary`: the row, all 16 cells on write and on space (the Dec 23
    bar, `row_met`);
  - `default_configuration`: the 4 cells of `lsm-1-min` (1 compaction
    thread, min-overlap: the engine's default at the scored commit), on
    write and on space;
  - `write_at_1m`: the 8 cells at 1,000,000 operations, on write (the
    figure and size that missed on Dec 23).
  A claim is "met" when every one of its cell verdicts is "pass", else
  "not met"; `cells` lists the ones that are not "pass".

A secondary claim that is met is reported as met for its scope. It never
makes the row met: only `primary` does.
"""

import importlib.util
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location(
    "amp20_score_dec23", HERE.parent / "2026-12-23-scored" / "score.py"
)
base = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(base)

RowError = base.RowError
DEFAULT_CONFIG = "lsm-1-min"
CLAIMS = {
    "primary": lambda c: True,
    "default_configuration": lambda c: c["config"] == DEFAULT_CONFIG,
    "write_at_1m": lambda c: c["size"] == 1_000_000,
}
CLAIM_FIGURES = {
    "primary": ("write", "space"),
    "default_configuration": ("write", "space"),
    "write_at_1m": ("write",),
}


def check_rows(attempts):
    for a in attempts:
        for (size, cfg), r in a["rows"].items():
            if cfg in base.LSM and r.get("score_less_in_flight") is not True:
                raise RowError(
                    f"{a['name']} {size}-{cfg}: score_less_in_flight "
                    f"{r.get('score_less_in_flight')!r}, want true"
                )


def claims(s):
    out = {}
    for name, keep in CLAIMS.items():
        cells = [c for c in s["cells"] if keep(c)]
        bad = [
            {
                "config": c["config"],
                "workload": c["workload"],
                "size": c["size"],
                "figure": fig,
                "status": c[fig]["status"],
                "max": c[fig]["max"],
            }
            for c in cells
            for fig in CLAIM_FIGURES[name]
            if c[fig]["status"] != "pass"
        ]
        out[name] = {
            "met": not bad,
            "cells_scored": len(cells),
            "figures": list(CLAIM_FIGURES[name]),
            "cells": bad,
        }
    return out


def score(attempts, commit=None):
    check_rows(attempts)
    s = base.score(attempts, commit)
    return {"score": s, "claims": claims(s)}


def table(out):
    lines = [base.table(out["score"]), ""]
    for name, c in out["claims"].items():
        verdict = "met" if c["met"] else "not met"
        lines.append(
            f"{name} ({c['cells_scored']} cells, {' and '.join(c['figures'])}): {verdict}"
            + ("" if c["met"] else f", {len(c['cells'])} cell verdicts not pass")
        )
    return "\n".join(lines)


def main(argv):
    if not argv or argv[0].startswith("-"):
        print(__doc__.splitlines()[2], file=sys.stderr)
        return 2
    root = Path(argv[0])
    attempts = [
        base.read_attempt(d)
        for d in sorted(root.iterdir())
        if d.is_dir() and (d / "job.txt").exists()
    ]
    out = score(attempts, argv[argv.index("--commit") + 1] if "--commit" in argv else None)
    if "--json" in argv:
        Path(argv[argv.index("--json") + 1]).write_text(json.dumps(out, indent=1) + "\n")
    print(table(out))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

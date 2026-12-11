"""Collect every try's runner model, gate line and main's C row, and the
decision run's buckets, into summary.json.

Usage, from this directory: python3 -I summarize.py
"""

import json
import re
from pathlib import Path

DECISION = "48804874817"
here = Path(__file__).parent
tries = []
for log in sorted(here.glob("run-*.txt")):
    text = log.read_text()
    run = log.stem.removeprefix("run-")
    m = re.search(r"^Model name:\s+(.+)$", text, re.MULTILINE)
    gate = re.search(r"^GATE (pass|fail): .*$", text, re.MULTILINE)
    rows = [
        json.loads(line) for line in text.splitlines() if line.startswith('{"commit"')
    ]
    main = [r for r in rows if not r["commit"].startswith("20d8a1e")]
    tries.append(
        {
            "run": run,
            "cpu": m.group(1).strip() if m else None,
            "smoke": "SMOKE run" in text,
            "gate": gate.group(1) if gate else None,
            "main_read_p99_us": main[0]["run"]["per_op"]["read"]["p99_us"]
            if main
            else None,
            "main_ops": main[0]["ops"] if main else None,
        }
    )
buckets = {
    a: json.loads((here / f"buckets-{a}.json").read_text()) for a in ("main", "pin")
}
gated = [t for t in tries if t["gate"] == "pass"]
out = {
    "decision_run": DECISION,
    "tries": tries,
    "gated_main_read_p99_us": [t["main_read_p99_us"] for t in gated],
    "decision": {
        a: {
            "switch_outs": b["switch_outs"],
            "per_op": b["switch_outs"] / 3_000_000,
            "shares": b["shares"],
        }
        for a, b in buckets.items()
    },
}
(here / "summary.json").write_text(json.dumps(out, indent=1) + "\n")
for t in tries:
    print(t)
print(
    {a: (d["switch_outs"], round(d["per_op"], 4)) for a, d in out["decision"].items()}
)

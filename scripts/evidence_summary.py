"""Summarise results/evidence/ into summary.json, the file the README cites.

Usage: python3 -I scripts/evidence_summary.py results/evidence
"""

import json
import statistics
import sys
from pathlib import Path


def one_json(d: Path) -> dict:
    files = sorted(d.glob("*.json"))
    if len(files) != 1:
        sys.exit(f"expected exactly one report in {d}, found {len(files)}")
    return json.loads(files[0].read_text())


def main() -> None:
    d = Path(sys.argv[1])
    fo = [
        json.loads(line)
        for line in (d / "cluster-failover.jsonl").read_text().splitlines()
    ]
    first = sorted(r["first_write_ms"] for r in fo)
    jep = one_json(d / "jepsen")
    tick = one_json(d / "tickload")
    summary = {
        "failover": {
            "runs": len(fo),
            "first_write_ms_median": round(statistics.median(first)),
            "first_write_ms_min": round(first[0]),
            "first_write_ms_max": round(first[-1]),
            "nodes": fo[0]["nodes"],
            "tick_ms": fo[0]["tick_ms"],
            "election_tick": fo[0]["election_tick"],
        },
        "jepsen": {
            "duration_s": jep["params"]["duration_s"],
            "writes_ok": jep["stats"]["writes_ok"],
            "reads_ok": jep["stats"]["reads_ok"],
            "unresponded": jep["stats"]["writes_unresponded"]
            + jep["stats"]["reads_unresponded"],
            "nemesis_events": len(jep["nemesis_schedule"]),
            "linearizable": jep["linearizable"],
            "final_state_agrees": not jep["final_state_mismatch"],
        },
        "tickload": {
            "rows": tick["rows"],
            "source": tick["source"],
            "compression": tick["compression"],
            "bytes_per_row": round(tick["on_disk_bytes_per_row"], 1),
            "compression_ratio": round(tick["compression_ratio"], 2),
            "write_amplification": round(tick["write_amplification"], 1),
            "logical_bytes_per_row": tick["logical_bytes_per_row"],
        },
        "uptime_before": (d / "uptime-before.txt").read_text().strip(),
        "uptime_after": (d / "uptime-after.txt").read_text().strip(),
    }
    (d / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()

"""CPU use in the scored R runs, for the outcome's reading. Not scored.

Written after the six scored jobs returned (prediction.md names no such
quantity). For each job and build, over the 6 untimed fillrandom runs:

- util: load.cpu.process_secs / (4 * load.secs), the share of the
  runner's 4 vCPUs the process used during the load phase;
- client_us: load.cpu.client_secs per record, in microseconds (the
  client threads, which run the write path: lock, WAL, inserts, waits);
- background_us: load.cpu.background_secs per record (flush, compaction).

Medians per job and build. Usage: python3 -I cpu_use.py > cpu_use.json
"""

import csv
import json
import statistics
from pathlib import Path

HERE = Path(__file__).resolve().parent
RECORDS = 8_000_000
VCPUS = 4


def main() -> dict:
    out = {}
    for job in sorted((HERE / "scored").iterdir()):
        per = {}
        with open(job / "runs.tsv") as f:
            for r in csv.DictReader(f, delimiter="\t"):
                if r["timed"] != "0" or r["cell"] != "R":
                    continue
                load = json.loads((job / "rows" / f"{r['run']}.json").read_text())[
                    "load"
                ]
                c = load["cpu"]
                per.setdefault(r["build"], []).append(
                    (
                        c["process_secs"] / (VCPUS * load["secs"]),
                        c["client_secs"] * 1e6 / RECORDS,
                        c["background_secs"] * 1e6 / RECORDS,
                    )
                )
        out[job.name] = {
            b: {
                "runs": len(v),
                "util": round(statistics.median(x[0] for x in v), 3),
                "client_us": round(statistics.median(x[1] for x in v), 2),
                "background_us": round(statistics.median(x[2] for x in v), 2),
            }
            for b, v in sorted(per.items())
        }
    return out


if __name__ == "__main__":
    print(json.dumps(main(), indent=1))

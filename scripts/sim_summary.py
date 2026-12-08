"""Summarise `sim --seeds` output (one JSON outcome per line) into the
numbers docs/simulation.md quotes.

Usage: sim_summary.py OUTCOMES.jsonl [...]   (prints one JSON object)
       sim_summary.py --dir SWEEP_DIR          (prints the sweep's summary)

A sweep directory holds `commit`, `started`, `finished`, one JSONL per
sweep (`cluster`, `cluster-nc`, `engine`, `engine-nc`) and replays
(`*-replay.jsonl`, the same seed run twice).
"""

import json
import os
import sys


def kind(failure: str) -> str:
    """A failure message without its node, index and thread details."""
    if failure.startswith("thread ") and " panicked: " in failure:
        msg = failure.split(" panicked: ", 1)[1]
        if "were never applied" in msg:
            return "apply gap"
        return "panic"
    if failure.startswith("deadlock"):
        return "deadlock"
    if failure.startswith("node ") and "failed to start" in failure:
        return "start refused"
    return failure


def summarise(rows: list[dict]) -> dict:
    failed = [r for r in rows if not r["ok"]]
    kinds: dict[str, int] = {}
    for r in failed:
        k = kind(r.get("failure") or r.get("check", ""))
        kinds[k] = kinds.get(k, 0) + 1
    fp_crashes: dict[str, int] = {}
    for r in rows:
        for name, n in r.get("world", {}).get("failpoint_crashes", {}).items():
            fp_crashes[name] = fp_crashes.get(name, 0) + n
    sim = sum(r.get("sim_secs", 0) for r in rows)
    wall = sum(r.get("wall_secs", 0) for r in rows)
    return {
        "seeds": len(rows),
        "failed": len(failed),
        "failed_seeds": sorted(r["seed"] for r in failed),
        "first_failing_seed": min((r["seed"] for r in failed), default=None),
        "failure_kinds": dict(sorted(kinds.items())),
        "linearizable": sum(1 for r in rows if r.get("check") == "linearizable"),
        "ops": sum(r.get("ops", 0) for r in rows),
        "ok_ops": sum(r.get("ok_ops", 0) for r in rows),
        "nemesis_crashes": sum(r.get("nemesis", {}).get("crashes", 0) for r in rows),
        "crashes": sum(r.get("world", {}).get("crashes", 0) for r in rows),
        "failpoint_crashes": dict(sorted(fp_crashes.items())),
        "restarts": sum(r.get("world", {}).get("restarts", 0) for r in rows),
        "sim_secs": round(sim, 1),
        "wall_secs": round(wall, 1),
        "sim_per_wall": round(sim / wall, 1) if wall else None,
    }


def read_jsonl(path: str) -> list[dict]:
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def replay(rows: list[dict]) -> dict:
    """Two runs of one seed: whether they agree on everything but time."""
    a, b = rows
    same = {k: v for k, v in a.items() if k != "wall_secs"} == {
        k: v for k, v in b.items() if k != "wall_secs"
    }
    return {"seed": a["seed"], "digests": [a["digest"], b["digest"]], "identical": same}


def summarise_dir(d: str) -> dict:
    def text(name: str) -> str:
        with open(os.path.join(d, name)) as f:
            return f.read().strip()

    out: dict = {
        "commit": text("commit"),
        "started": text("started"),
        "finished": text("finished"),
    }
    for name in sorted(os.listdir(d)):
        if not name.endswith(".jsonl"):
            continue
        key = name[: -len(".jsonl")].replace("-", "_")
        rows = read_jsonl(os.path.join(d, name))
        out[key] = replay(rows) if key.endswith("_replay") else summarise(rows)
    return out


def main() -> int:
    if len(sys.argv) == 3 and sys.argv[1] == "--dir":
        print(json.dumps(summarise_dir(sys.argv[2]), indent=1))
        return 0
    rows = []
    for path in sys.argv[1:]:
        with open(path) as f:
            rows += [json.loads(line) for line in f if line.strip()]
    print(json.dumps(summarise(rows), indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())

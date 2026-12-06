"""Run simulation seeds from a start seed until a time budget runs out.

One job of the scheduled sweep (.github/workflows/sim-sweep.yml). It calls
`sim --seeds A..B --jobs N` one chunk at a time, keeps every outcome line in
a JSONL file, and prints straight into the job log:

- the commit, scenario and seed range actually run;
- the run count, failures and seeds per hour;
- each failing seed with its digest, failure and replay command, and whether
  a fresh replay of it gave the same digest (a seed replays on the same
  binary only, so the replay command names the commit).

Exits 1 if any seed failed, 0 otherwise.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time

REPLAYS = 3  # failing seeds replayed per job, to show the digest repeats
NO_DIGEST = "no digest (failed before completion)"


def passed(row: dict) -> bool:
    """Only a JSON true passes; a missing or malformed `ok` is a failure."""
    return row.get("ok") is True


def parse_line(line: str, seed_hint: int | None = None) -> dict | None:
    line = line.strip()
    if not line.startswith("{"):
        return None
    try:
        row = json.loads(line)
    except json.JSONDecodeError:
        return {
            "seed": seed_hint,
            "ok": False,
            "failure": f"unparsable outcome: {line[:200]}",
        }
    return row if isinstance(row, dict) and "seed" in row else None


def run_chunk(sim: list[str], scenario: str, lo: int, hi: int, jobs: int) -> list[dict]:
    out = subprocess.run(
        [*sim, "--scenario", scenario, "--seeds", f"{lo}..{hi}", "--jobs", str(jobs)],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        check=False,
    ).stdout
    # A line cut short has no seed to belong to; its seed then has no
    # outcome line and is counted below.
    rows = [
        r
        for r in (parse_line(x) for x in out.splitlines())
        if r is not None and isinstance(r.get("seed"), int)
    ]
    seen = {r["seed"] for r in rows}
    # A sim that died mid-chunk leaves seeds with no line; count them as failed.
    for s in range(lo, hi):
        if s not in seen:
            rows.append({"seed": s, "ok": False, "failure": "no outcome line from sim"})
    return rows


def replay(sim: list[str], scenario: str, seed: int) -> str | None:
    out = subprocess.run(
        [*sim, "--scenario", scenario, "--seed", str(seed)],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        check=False,
    ).stdout
    for line in out.splitlines():
        row = parse_line(line, seed)
        if row is not None:
            return row.get("digest")
    return None


def sweep(
    sim, scenario, start, budget_secs, jobs, chunk, max_seeds, clock=time.monotonic
):
    t0 = clock()
    rows: list[dict] = []
    nxt = start
    stopped = "max seeds"
    while nxt - start < max_seeds:
        if clock() - t0 >= budget_secs:
            stopped = "time budget"
            break
        hi = min(nxt + chunk, start + max_seeds)
        rows.extend(run_chunk(sim, scenario, nxt, hi, jobs))
        nxt = hi
    wall = clock() - t0
    return rows, nxt, wall, stopped


def report(
    scenario,
    start,
    end,
    wall,
    stopped,
    rows,
    commit,
    replays,
    sim_name="target/release/sim",
):
    failed = sorted((r for r in rows if not passed(r)), key=lambda r: r["seed"])
    runs = len(rows)
    per_hour = round(runs / wall * 3600) if wall > 0 else 0
    lines = [
        f"sweep {scenario} at commit {commit}",
        f"seeds {start}..{end} ({stopped})",
        f"runs {runs}, failed {len(failed)}, wall {wall:.0f} s, seeds/hour {per_hour}",
    ]
    for r in failed:
        s = r["seed"]
        digest = f"digest {r['digest']}" if r.get("digest") else NO_DIGEST
        lines.append(f"FAIL seed {s} {digest} failure: {r.get('failure')}")
        lines.append(
            f"  replay at {commit}: {sim_name} --scenario {scenario} --seed {s}"
        )
        if s in replays:
            again = replays[s]
            if again is None and r.get("digest") is None:
                lines.append(f"  replayed here: {NO_DIGEST}")
            else:
                same = "same digest" if again == r.get("digest") else "DIFFERENT digest"
                lines.append(f"  replayed here: digest {again or 'none'} ({same})")
    summary = {
        "scenario": scenario,
        "commit": commit,
        "start": start,
        "end": end,
        "stopped": stopped,
        "runs": runs,
        "failed": len(failed),
        "failed_seeds": [r["seed"] for r in failed],
        "wall_secs": round(wall, 1),
        "seeds_per_hour": per_hour,
    }
    return lines, summary


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--sim", required=True, help="path to the sim binary")
    p.add_argument("--scenario", default="cluster")
    p.add_argument("--start", type=int, required=True)
    p.add_argument("--budget-secs", type=float, required=True)
    p.add_argument("--jobs", type=int, default=os.cpu_count() or 1)
    p.add_argument(
        "--chunk", type=int, default=0, help="seeds per sim call (default 8 x jobs)"
    )
    p.add_argument("--max-seeds", type=int, default=1_000_000)
    p.add_argument("--out", help="write every outcome line here (JSONL)")
    p.add_argument("--commit", default=os.environ.get("GITHUB_SHA", "unknown"))
    a = p.parse_args(argv)
    sim = [a.sim]
    chunk = a.chunk or 8 * a.jobs
    rows, end, wall, stopped = sweep(
        sim, a.scenario, a.start, a.budget_secs, a.jobs, chunk, a.max_seeds
    )
    failed = sorted(r["seed"] for r in rows if not passed(r))
    replays = {s: replay(sim, a.scenario, s) for s in failed[:REPLAYS]}
    lines, summary = report(
        a.scenario, a.start, end, wall, stopped, rows, a.commit, replays
    )
    if a.out:
        with open(a.out, "w") as f:
            f.writelines(
                json.dumps(r, sort_keys=True) + "\n"
                for r in sorted(rows, key=lambda r: r["seed"])
            )
    for line in lines:
        print(line)
    print("SWEEP " + json.dumps(summary, sort_keys=True))
    step = os.environ.get("GITHUB_STEP_SUMMARY")
    if step:
        with open(step, "a") as f:
            f.write("```\n" + "\n".join(lines) + "\n```\n")
    if not rows:
        print(
            f"FAIL: the sweep ran no seeds in {a.start}..{end}"
            f" (max seeds {a.max_seeds}, budget {a.budget_secs:g} s)"
        )
        return 1
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

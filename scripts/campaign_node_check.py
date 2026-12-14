"""Check that no node of a campaign chunk was down unless the nemesis killed it.

Usage: campaign_node_check.py [--ignore-kills] ARTS_DIR [NODES]
       campaign_node_check.py --chunk CHUNK_DIR

NODES defaults to each report's own: its params.nodes, plus the spare the
learner nemesis starts (node NODES + 1, never killed) when it ran.

Each chunk artifact's resources.log samples, once a minute, every running
`rkv server` (`rss <epoch> n<id> ...`). A node missing from a sample is
explained only if the sample falls inside one of its nemesis kill-to-restart
windows (from the jepsen report's `nemesis_schedule`, within 1 s). One that
is not explained was down for another reason (it never started, or died on
its own), which weakens the chunk without failing it, so such a chunk must
not count toward the campaign's hours.

The report's times are relative to the chunk's start, the samples are
epochs. A report that says when it started (`started_epoch_ms`, jepsen
since 2026-12-14) is taken at its word, with no search: a sample stamped
second T was taken during that second, so it is placed at T + 0.5 s.

An older report does not say, and its start is estimated: the offset,
within 3 s of the report's timestamp minus the chunk's wall time, that
explains the most samples. That estimate is early by what jepsen does
before the load starts (starting the nodes) and after it stamps the
report (writing the history, checking it). Once register chunks wrote
their history and ran three checks, the two came to more than the search:
the first split campaign (run 49190855190) had 12 of 36 chunks flagged
for nodes that jepsen itself never saw exit, each explained by a start 3
to 7 s later (results/evidence/campaigns/split/outcome.md).
The window is narrow on purpose: sliding the start further explains real
outages away (a sample dropped at random was caught in 44 of 80 trials
with +-30 s, 57 of 80 with +-3 s), and on the 50 h campaign (run
47528535976) the offsets chosen were at most 2.45 s, p99 0.25 s.
Offsets are tried in 0.05 s steps: samples are whole seconds, and two
misses in one chunk can leave a window of a tenth of a second that
explains both. A sample after the chunk's duration (`duration_s` in
chunk.json) is not checked: the load has ended and jepsen is stopping
the nodes.

Prints one line per flagged chunk and exits 1 if there is any.

--ignore-kills is the control: it treats every missing sample as
unexplained, so its count shows how many chunks the kill windows clear.
"""

import glob
import json
import os
import sys
from pathlib import Path

SLACK_S = 1.0
STEP_S = 0.05
SEARCH_S = 3


def samples(log: str) -> list[tuple[int, set[str]]]:
    out: list[tuple[int, set[str]]] = []
    for line in log.splitlines():
        if line.startswith("== "):
            out.append((int(line.split()[1]), set()))
        elif line.startswith("rss ") and out:
            out[-1][1].add(line.split()[2])
    return out


def kill_windows(
    schedule: list[dict], nodes: int
) -> dict[str, list[tuple[float, float]]]:
    """Seconds from the chunk's start during which the nemesis had each node
    killed (a kill with no restart before the end runs to infinity)."""
    out: dict[str, list[tuple[float, float]]] = {}
    for i in range(1, nodes + 1):
        windows, killed = [], None
        for e in schedule:
            if not isinstance(e, dict):
                continue
            t = e["at_ms"] / 1000
            if e["action"] == f"kill -9 node {i}":
                killed = t
            elif e["action"] == f"restart node {i}" and killed is not None:
                windows.append((killed, t))
                killed = None
        if killed is not None:
            windows.append((killed, float("inf")))
        out[f"n{i}"] = windows
    return out


def unexplained(
    s: list[tuple[int, set[str]]],
    windows: dict,
    start: float,
    duration: float = float("inf"),
    from_start: bool = False,
) -> list[tuple[float, str]]:
    """Samples with a node missing outside its kill windows. With
    from_start, a sample from before the start is not checked: the load
    had not begun (jepsen was starting the nodes, and says so itself if
    one never answers)."""
    misses = []
    for t, present in s:
        rel = t - start
        if from_start and rel < 0:
            continue
        if rel > duration + SLACK_S:
            continue
        for n, w in windows.items():
            if n in present:
                continue
            if not any(a - SLACK_S <= rel <= b + SLACK_S for a, b in w):
                misses.append((rel, n))
    return misses


def report_nodes(report: dict) -> int:
    p = report.get("params") or {}
    return p.get("nodes", 3) + (1 if "learner" in (p.get("nemesis") or []) else 0)


def check_chunk(
    d: str, nodes: int | None = None, ignore_kills: bool = False
) -> dict | None:
    name = os.path.basename(d)
    log, cj = Path(d, "resources.log"), Path(d, "chunk.json")
    reports = sorted(glob.glob(os.path.join(d, "[0-9]*.json")))
    if not log.exists() or not cj.exists() or len(reports) != 1:
        return {"chunk": name, "why": "missing resources.log, chunk.json or report"}
    s = samples(log.read_text())
    report = json.loads(Path(reports[0]).read_text())
    n = nodes if nodes is not None else report_nodes(report)
    windows = kill_windows(report.get("nemesis_schedule", []), n)
    if ignore_kills:
        windows = {n: [] for n in windows}
    end = int(Path(reports[0]).stem)
    meta = json.loads(cj.read_text())
    duration = float(meta.get("duration_s", float("inf")))
    started = report.get("started_epoch_ms")
    if started is not None:
        # The middle of the sample's second, against the start as reported.
        best = unexplained(s, windows, started / 1000 - 0.5, duration, True)
    else:
        guess = end - meta["wall_s"]
        steps = round(SEARCH_S / STEP_S)
        best = min(
            # Nearest the expected start first, so ties keep the plain guess.
            (
                unexplained(s, windows, guess + k * STEP_S, duration)
                for k in sorted(range(-steps, steps + 1), key=abs)
            ),
            key=len,
        )
    if not best:
        return None
    return {
        "chunk": name,
        "samples": len(s),
        "start": "reported" if started is not None else "estimated",
        "unexplained_missing": [f"{n} at {rel:.0f} s" for rel, n in best],
    }


def check(
    arts: str, nodes: int | None = None, ignore_kills: bool = False
) -> list[dict]:
    chunks = sorted(glob.glob(os.path.join(arts, "campaign-*-chunk*")))
    return [f for f in (check_chunk(d, nodes, ignore_kills) for d in chunks) if f]


def main() -> None:
    args = sys.argv[1:]
    if args[:1] == ["--chunk"]:
        # One chunk's directory, right after it ran (campaign_chunk.sh):
        # prints the flag, if any, and exits 1 for a flagged chunk.
        flag = check_chunk(args[1])
        if flag:
            print("node-check " + json.dumps(flag))
        sys.exit(1 if flag else 0)
    ignore_kills = "--ignore-kills" in args
    args = [a for a in args if a != "--ignore-kills"]
    arts = args[0]
    nodes = int(args[1]) if len(args) > 1 else None
    n = len(glob.glob(os.path.join(arts, "campaign-*-chunk*")))
    flagged = check(arts, nodes, ignore_kills)
    for f in flagged:
        print(json.dumps(f))
    what = (
        "with a node missing from a sample"
        if ignore_kills
        else ("with a node down that the nemesis did not kill")
    )
    print(f"{n} chunks, {len(flagged)} {what}")
    sys.exit(1 if flagged else 0)


if __name__ == "__main__":
    main()

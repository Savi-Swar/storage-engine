"""Dispatch and collect the runs of this study, one at a time.

    python3 -I -B dispatch.py show      print the commands, do nothing
    python3 -I -B dispatch.py dry       dispatch and collect the dry run, then
                                        score.py --choose
    python3 -I -B dispatch.py scored    the scored jobs, until score.py --next
                                        says there is none

`dry` and `scored` wait for each run. `scored` can be started again: a run that
is listed and not collected is collected first. An offload run is green whatever
its command returned, so only the downloaded files are read. Nothing is
cancelled: offload ends a run at its own time limit.
"""

import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import score

HERE = Path(__file__).resolve().parent
REPO = "Savi-Swar/storage-engine"
OFFLOAD = os.environ.get("OFFLOAD", str(Path.home() / "Projects/bin/offload"))
DOWNLOADS = Path(os.environ.get("OFFLOAD_DIR", str(Path.home() / "Projects/.offload")))
GH = os.environ.get("GH", "gh")
PAUSE = float(os.environ.get("LTM_PAUSE", "300"))
ENV = {**os.environ, "OFFLOAD_MAX": "6", "OFFLOAD_BURST": "6", "OFFLOAD_POLL": "300"}


def say(*x):
    print(datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), *x, flush=True)


def send(minutes, cmd):
    """Dispatch one run and return its id."""
    r = subprocess.run(
        [OFFLOAD, "-n", "-t", str(minutes), REPO, score.P["pin"], cmd],
        env=ENV, capture_output=True, text=True,
    )
    run = r.stdout.strip().rsplit("/", 1)[-1]
    if r.returncode or not run.isdigit():
        raise SystemExit(f"offload did not dispatch (rc {r.returncode}): {r.stdout}{r.stderr}")
    return run


def state(run):
    """GitHub's view of a run, or None when it cannot be read."""
    r = subprocess.run(
        [GH, "run", "view", run, "--repo", "Savi-Swar/offload", "--json",
         "status,conclusion,createdAt,updatedAt"],
        capture_output=True, text=True, timeout=120,
    )
    if r.returncode:
        say(f"gh rc {r.returncode}: {r.stderr.strip()}")
        return None
    return json.loads(r.stdout)


def collect(run, dest):
    """Wait for a run and copy its download to dest, or note that it has none."""
    for _ in range(40):
        rc = subprocess.run([OFFLOAD, "wait", run], env=ENV, capture_output=True).returncode
        for src in sorted((DOWNLOADS / run).glob(f"offload-{run}-*")):
            if (src / "offload.json").exists() and (src / "offload.log").exists():
                shutil.copytree(src, dest)
                say(f"run {run} collected, rc {json.loads((dest / 'offload.json').read_text())['rc']}")
                return
        s = state(run)
        if s and s["status"] == "completed":
            t = [datetime.strptime(s[k], "%Y-%m-%dT%H:%M:%SZ") for k in ("createdAt", "updatedAt")]
            dest.mkdir(parents=True)
            note = {**s, "run": run, "seconds": (t[1] - t[0]).total_seconds(), "wait_rc": rc}
            (dest / "no-artifact.json").write_text(json.dumps(note) + "\n")
            say(f"run {run} ended {s['conclusion']} with no download")
            return
        time.sleep(PAUSE)
    raise SystemExit(f"run {run} could not be collected")


def dry():
    done = sorted(HERE.glob("dry-run/*"))
    if done:
        raise SystemExit(f"a dry run is here already: {done[0].name}")
    # A void one is moved to dry-run-void/ with the addendum that explains it.
    if len(list(HERE.glob("dry-run-void/*"))) > 1:
        raise SystemExit("the one repeat of the dry run is used up")
    run = send(score.P["dry_minutes"], score.command("dry"))
    say(f"dry run dispatched as {run}")
    collect(run, HERE / "dry-run" / run)
    return score.main(["--choose", f"dry-run/{run}"])


def committed():
    """Refuse unless HEAD holds the choice and the whole dry run as they are
    here (--ignored, because *.log is ignored in this repository)."""
    git = ["git", "-C", str(HERE)]
    paths = ["--", "choice.json", "dry-run"]
    held = subprocess.run([*git, "ls-files", *paths], capture_output=True, text=True)
    left = subprocess.run(
        [*git, "status", "--porcelain", "--ignored", *paths], capture_output=True, text=True
    )
    if held.returncode or left.returncode or "choice.json" not in held.stdout.split() or left.stdout:
        raise SystemExit(f"commit choice.json and dry-run/ first: {left.stdout or held.stderr}")


def scored():
    committed()
    while True:
        for _, _, run in score.dispatched():
            if score.minutes(HERE / "runner" / run) is None:
                collect(run, HERE / "runner" / run)
        n = score.next_job()
        if isinstance(n, str):
            say(f"stopped: {n}")
            return 0 if n in ("every job is done", "the ceiling leaves no room") else 1
        job, idx, minutes = n
        c = score.chosen()
        run = send(minutes, score.command(job, idx, c["ours"], c["tuned"]))
        with open(HERE / "dispatched.txt", "a") as f:
            f.write(f"{job} {idx} {run}\n")
        say(f"{job} {idx} dispatched as {run}")


def show():
    c = score.chosen() or {"ours": "OURS", "tuned": "TUNED"}
    print("dry", score.P["dry_minutes"], score.command("dry"))
    for job, idx in score.P["order"]:
        print(job, idx, score.P["jobs"][job]["minutes"], score.command(job, idx, c["ours"], c["tuned"]))
    return 0


if __name__ == "__main__":
    verbs = {"show": show, "dry": dry, "scored": scored}
    if len(sys.argv) != 2 or sys.argv[1] not in verbs:
        raise SystemExit(__doc__)
    sys.exit(verbs[sys.argv[1]]())

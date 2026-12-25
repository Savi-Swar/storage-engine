"""Unscored check, after the scored run: does the agent environment this
session runs in change DuckDB's q4 time?

The scored D steps ran `duckdb -no-agent -csv` from a shell that had
CLAUDECODE set (run.sh unset AI_AGENT only). Arms, one duckdb process
each, q4 six times with `.timer on`, the first dropped, as in
scripts/duckdb_ticks.py:

  set    the scored steps' environment (this session's, AI_AGENT unset),
         `duckdb -no-agent -csv`
  unset  the same call with CLAUDECODE, AI_AGENT, DUCKDB_AGENT_MODE and
         every CLAUDE* variable removed
  plain  the unset environment and `duckdb -csv`, no agent flag at all

Block 1: PAIRS groups of unset, set, set, unset. Block 2: PLAIN groups of
unset, plain, plain, unset. One JSON line per process, written as it ends.

Usage: python3 -I ab.py TICKS.DUCKDB OUT.jsonl [PAIRS] [PLAIN]"""
import json, os, re, statistics as st, subprocess, sys, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "..", "scripts"))
import duckdb_ticks

DB, OUT = sys.argv[1], sys.argv[2]
PAIRS = int(sys.argv[3]) if len(sys.argv) > 3 else 6
PLAIN = int(sys.argv[4]) if len(sys.argv) > 4 else 4
SQL = dict(duckdb_ticks.QUERIES)["q4"]
RUNS = 5
AGENT_VARS = ("AI_AGENT", "DUCKDB_AGENT_MODE")


def env_for(arm):
    e = dict(os.environ)
    e.pop("AI_AGENT", None)  # run.sh: env -u AI_AGENT
    if arm != "set":
        e = {k: v for k, v in e.items() if not k.startswith("CLAUDE") and k not in AGENT_VARS}
    return e


def one(arm, group, pos, f):
    cmd = ["duckdb", "-csv", DB] if arm == "plain" else ["duckdb", "-no-agent", "-csv", DB]
    e = env_for(arm)
    t0 = time.time()
    r = subprocess.run(cmd, input=".timer on\n" + (SQL + ";\n") * (RUNS + 1), capture_output=True, text=True, env=e)
    if r.returncode != 0:
        raise SystemExit(f"duckdb failed ({arm}): {r.stderr}")
    times = [float(x) * 1e3 for x in re.findall(r"Run Time \(s\): real ([0-9.]+)", r.stdout)]
    if len(times) != RUNS + 1:
        raise SystemExit(f"{arm}: expected {RUNS + 1} timings, got {r.stdout!r}")
    rows = [ln for ln in r.stdout.splitlines() if re.fullmatch(r"\d+,\d+", ln)]
    rec = {"arm": arm, "group": group, "pos": pos, "start": round(t0, 3), "cmd": cmd[:-1],
           "claudecode_in_env": "CLAUDECODE" in e, "claude_vars_in_env": sum(k.startswith("CLAUDE") for k in e),
           "ai_agent_in_env": "AI_AGENT" in e, "times_ms": times[1:], "median_ms": st.median(times[1:]),
           "result": [int(x) for x in rows[-1].split(",")], "stdout_bytes": len(r.stdout),
           "load": subprocess.run(["sysctl", "-n", "vm.loadavg"], capture_output=True, text=True).stdout.strip()}
    f.write(json.dumps(rec) + "\n"); f.flush()
    print(f"{group:8s} {pos} {arm:6s} median {rec['median_ms']:.0f} ms  {times[1:]}", flush=True)
    return rec


with open(OUT, "w") as f:
    for g in range(PAIRS):
        for pos, arm in enumerate(("unset", "set", "set", "unset")):
            one(arm, f"pair-{g + 1}", pos, f)
    for g in range(PLAIN):
        for pos, arm in enumerate(("unset", "plain", "plain", "unset")):
            one(arm, f"plain-{g + 1}", pos, f)

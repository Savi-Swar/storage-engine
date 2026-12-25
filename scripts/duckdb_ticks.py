#!/usr/bin/env python3
"""DuckDB side of the columnar comparison (docs/columnar.md).

    python3 -I scripts/duckdb_ticks.py load  --csv <dir from tsbench export> --db <file.duckdb>
    python3 -I scripts/duckdb_ticks.py query --db <file.duckdb> --runs 5

`load` creates `ticks` from the CSV parts in file order (insertion order is
preserved, so rows are sorted by symbol then time, as in the LSM store) and
records the load time and database size. `query` runs Q1-Q5, which mirror
`tsbench query` exactly (same constants, same tie-breaking: open and close
are the first and last tick in insertion order), with one warm-up run, and
writes one JSON line per query with the median time and the result.
Standard library only; needs the `duckdb` CLI on PATH.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from baseline_env import clean_env  # noqa: E402

DAY_NS = 86_400_000_000_000
HOUR = 3_600_000_000_000
MINUTE = 60_000_000_000
Q_SYMBOL = 7
Q_DAY = 3
W0 = Q_DAY * DAY_NS + 10 * HOUR
W1 = Q_DAY * DAY_NS + 11 * HOUR - 1
D0 = Q_DAY * DAY_NS
D1 = (Q_DAY + 1) * DAY_NS - 1

QUERIES = [
    ("q1", f"SELECT count(*), sum(size), min(price), max(price) FROM ticks WHERE symbol = {Q_SYMBOL}"),
    ("q2", f"SELECT count(*), sum(size), sum(price::HUGEINT * size) FROM ticks "
           f"WHERE symbol = {Q_SYMBOL} AND ts BETWEEN {W0} AND {W1}"),
    ("q3", f"WITH b AS (SELECT ts // {MINUTE} AS m, first(price ORDER BY ts, rowid) AS o, "
           f"max(price) AS h, min(price) AS l, last(price ORDER BY ts, rowid) AS c, sum(size) AS v "
           f"FROM ticks WHERE symbol = {Q_SYMBOL} AND ts BETWEEN {D0} AND {D1} GROUP BY m) "
           f"SELECT count(*), sum(o), sum(h), sum(l), sum(c), sum(v) FROM b"),
    ("q4", "SELECT sum(c), sum(s) FROM (SELECT symbol, count(*) AS c, sum(size) AS s "
           "FROM ticks GROUP BY symbol)"),
    ("q5", f"SELECT sum(r), sum(n) FROM (SELECT symbol, max(price) - min(price) AS r, count(*) AS n "
           f"FROM ticks WHERE ts BETWEEN {W0} AND {W1} GROUP BY symbol)"),
]


def sh(*cmd):
    try:
        return subprocess.run(cmd, capture_output=True, text=True, check=True,
                              env=clean_env()).stdout.strip()
    except Exception:
        return "unknown"


def machine():
    return {
        "load": sh("sysctl", "-n", "vm.loadavg"),
        "cpu": sh("sysctl", "-n", "machdep.cpu.brand_string"),
        "cores": os.cpu_count(),
        "duckdb": sh("duckdb", "-no-agent", "--version"),
    }


def duck(db, script):
    # No agent variable reaches DuckDB (scripts/baseline_env.py): its shell
    # picks an output mode from them, and a baseline is timed as a person runs it.
    r = subprocess.run(["duckdb", "-no-agent", "-csv", db], input=script,
                       capture_output=True, text=True, env=clean_env())
    if r.returncode != 0:
        raise SystemExit(f"duckdb failed: {r.stderr}")
    return r.stdout


def load(args):
    if os.path.exists(args.db):
        raise SystemExit(f"{args.db} exists")
    cols = ("{'symbol': 'INTEGER', 'ts': 'BIGINT', 'typ': 'UTINYINT', 'order_id': 'UBIGINT', "
            "'size': 'UINTEGER', 'price': 'BIGINT', 'direction': 'TINYINT'}")
    before = machine()
    t = time.time()
    duck(args.db, f"CREATE TABLE ticks AS SELECT * FROM read_csv('{args.csv}/part-*.csv', "
                  f"header = false, columns = {cols});\nCHECKPOINT;\n")
    secs = time.time() - t
    rows = int(duck(args.db, "SELECT count(*) FROM ticks;").splitlines()[-1])
    size = os.path.getsize(args.db)
    rec = {"kind": "load", "system": "duckdb", "rows": rows, "load_secs": secs,
           "rows_per_sec": rows / secs, "db_bytes": size, "bytes_per_row": size / rows,
           "machine_before": before, "machine_after": machine(), "timestamp": int(time.time())}
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, f"load-duckdb-{rec['timestamp']}.json"), "w") as f:
        json.dump(rec, f, indent=2)
    print(json.dumps(rec))


def query(args):
    os.makedirs(args.out, exist_ok=True)
    stamp = int(time.time())
    path = os.path.join(args.out, f"query-duckdb-{stamp}.jsonl")
    with open(path, "w") as f:
        for name, sql in QUERIES:
            script = ".timer on\n" + (sql + ";\n") * (args.runs + 1)
            out = duck(args.db, script)
            times = [float(x) * 1e3 for x in re.findall(r"Run Time \(s\): real ([0-9.]+)", out)]
            if len(times) != args.runs + 1:
                raise SystemExit(f"{name}: expected {args.runs + 1} timings, got {out!r}")
            times = times[1:]  # drop the warm-up
            result_line = [ln for ln in out.splitlines()
                           if ln and not ln.startswith("Run Time") and not ln.startswith("count")
                           and not ln.startswith("sum")][-1]
            result = [int(float(x)) if x not in ("", "NULL") else None
                      for x in result_line.split(",")]
            rec = {"system": "duckdb", "query": name, "sql": sql,
                   "median_ms": sorted(times)[len(times) // 2], "times_ms": times,
                   "result": result, "timestamp": stamp, "machine": machine()}
            f.write(json.dumps(rec) + "\n")
            print(f"{name}: {rec['median_ms']:.1f} ms  {result}")
    print("results:", path)


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    pl = sub.add_parser("load")
    pl.add_argument("--csv", required=True)
    pl.add_argument("--db", required=True)
    pl.add_argument("--out", default="results/columnar")
    pq = sub.add_parser("query")
    pq.add_argument("--db", required=True)
    pq.add_argument("--runs", type=int, default=5)
    pq.add_argument("--out", default="results/columnar")
    a = p.parse_args()
    (load if a.cmd == "load" else query)(a)


if __name__ == "__main__":
    main()

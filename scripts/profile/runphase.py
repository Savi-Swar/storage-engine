"""Place a traced window inside the YCSB run phase, or stop the script.

usage: runphase.py <arm> <row.jsonl> <RP_TLOAD> <tracer output> [--writes-ok]
Prints the operations in the window (the run's throughput times the
window's length) on stdout and a RUNPHASE line on stderr. Exits non-zero
with "PIPELINE FAILED" if the window starts before the run phase, ends
less than 0.1 s before its end, has no start or end line, or shows the
load's signature: any fsync, or more than 200 writes. With --writes-ok (a
workload that writes, such as E: its WAL appends are writes) the write
count is printed but not capped; an fsync still stops the script.
"""

import json
import re
import sys

MAX_WRITES = 200


def main():
    arm, row, tload, out = sys.argv[1], sys.argv[2], float(sys.argv[3]), open(sys.argv[4]).read()
    assert sys.argv[5:] in ([], ["--writes-ok"]), sys.argv[5:]
    writes_ok = sys.argv[5:] == ["--writes-ok"]
    r = json.loads(open(row).read().splitlines()[-1])
    start = re.search(r"^TRACE_START (\d+\.\d+)\s*$", out, re.M)
    end = re.search(r"^TRACE_END (\d+\.\d+)\s*$", out, re.M)
    assert start and end, f"PIPELINE FAILED: {arm}: no TRACE_START/TRACE_END line"
    w0, w1 = float(start[1]), float(end[1])
    # The marker was seen at most 50 ms after the harness printed it, so
    # this run start is no earlier than the real one.
    run0 = tload + r["load"]["settle_secs"]
    run1 = run0 + r["run"]["secs"]
    fs = re.search(r"^@rp_fsync: (\d+)\s*$", out, re.M)
    wr = re.search(r"^@rp_write: (\d+)\s*$", out, re.M)
    fsync = int(fs[1]) if fs else 0
    writes = int(wr[1]) if wr else 0
    line = (
        f"RUNPHASE arm={arm} window=[{w0 - run0:+.2f}, {w1 - run0:+.2f}] s from run start, run_secs={run1 - run0:.1f}"
        f" fsync={fsync} write={writes}"
    )
    print(line, file=sys.stderr)
    assert w1 > w0, f"PIPELINE FAILED: {arm}: window ends before it starts"
    assert w0 >= run0, f"PIPELINE FAILED: {arm}: window starts {run0 - w0:.2f} s before the run phase"
    assert w1 <= run1 - 0.1, f"PIPELINE FAILED: {arm}: window ends {w1 - run1 + 0.1:.2f} s too late"
    assert fsync == 0, f"PIPELINE FAILED: {arm}: {fsync} fsyncs in the window (load signature)"
    assert writes_ok or writes <= MAX_WRITES, f"PIPELINE FAILED: {arm}: {writes} writes in the window (load signature)"
    print("%.0f" % (r["run"]["ops_per_sec"] * (w1 - w0)))


if __name__ == "__main__":
    main()

"""Score the write-flood A/B rows against the predictions.

Usage: python3 -I score.py  (from this directory). Reads ab1-*.jsonl and
ab2-*.jsonl; each file is one runner, 4 rounds, paired (r1,r2) and (r3,r4).
"""

import glob
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))


def rounds(prefix):
    out = []
    for f in sorted(glob.glob(os.path.join(HERE, prefix + "-*.jsonl"))):
        with open(f) as fh:
            rows = [json.loads(line) for line in fh]
        assert len(rows) == 4, f
        for i in (0, 2):
            a, b = rows[i], rows[i + 1]
            if a["label"].startswith("B"):
                a, b = b, a
            first = rows[i]["label"][0]
            out.append((os.path.basename(f), first, a, b))
    return out


def leader_probe_timeouts(r):
    s = r["leader_status"]
    return s["failed"], s["answered"] + s["failed"]


def score(prefix):
    print(f"== {prefix}")
    for f, first, a, b in rounds(prefix):
        fa, na = leader_probe_timeouts(a)
        fb, nb = leader_probe_timeouts(b)
        ok = b["answers"].get("Ok", 0)
        print(
            f"{f} {a['label']}/{b['label']} first={first}"
            f" | main probes timed out {fa}/{na}, slowest {a['leader_status']['max_ms']:.0f} ms"
            f" | branch {fb}/{nb}, slowest {b['leader_status']['max_ms']:.0f} ms"
            f" | follower fails {a['follower_status']['failed']},{b['follower_status']['failed']}"
            f" | branch kinds {sorted(b['answers'])} ok {ok} ({ok / 2000:.1f}%)"
            f" | ok/s ratio {b['ok_per_s'] / a['ok_per_s']:.2f} ({b['ok_per_s']:.0f}/{a['ok_per_s']:.0f})"
            f" | hwm ratio {b['leader_rss_kib']['hwm'] / a['leader_rss_kib']['hwm']:.2f}"
            f" ({b['leader_rss_kib']['hwm'] // 1024}/{a['leader_rss_kib']['hwm'] // 1024} MiB)"
            f" | main flood {a['flood_s']:.1f} s"
            f" | single p50 ratio {b['single_put_us']['p50'] / a['single_put_us']['p50']:.3f}"
            f" | kept main {a['leader_kept']} branch {b['leader_kept']}"
            f" | readback main {a['ok_missing']}/{a['ok_wrong']} branch {b['ok_missing']}/{b['ok_wrong']}"
            f" refused applied {b['refused_present']}"
        )


score("ab1")
score("ab2")

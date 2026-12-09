import json, re, sys
from pathlib import Path
for d in sys.argv[1:]:
    p = Path(d)
    print("##", d)
    faults = [json.loads(l) for l in (p/"faults.jsonl").read_text().splitlines() if l.strip()]
    stalls = [f for f in faults if f["fault"] == "stall"]
    print(" stalls", len(stalls), "max secs", max(f["secs"] for f in stalls),
          "max rss_after kB", max(f.get("rss_kb_after") or 0 for f in stalls),
          "max rss growth kB", max((f.get("rss_kb_after") or 0) - (f.get("rss_kb_before") or 0) for f in stalls))
    for n in (1, 2, 3):
        mx_in = mx_step = mx_inbox = 0; prev = None; last = 0
        for line in (p/f"n{n}.status.txt").read_text().splitlines():
            m = re.search(r"inbox_kb (\d+).*append_mb_in (\d+)", line)
            if not m: continue
            inbox, a = int(m.group(1)), int(m.group(2))
            if prev is not None: mx_step = max(mx_step, a - prev)
            prev = a; last = a; mx_inbox = max(mx_inbox, inbox)
        print(f"  node {n}: append_mb_in final {last}, largest step between samples {mx_step} MB, largest inbox {mx_inbox} kB")
    so = (p/"soak.out").read_text()
    rss = [int(x) for x in re.findall(r"\d: (\d+)", " ".join(re.findall(r"rss kB \{[^}]*\}", so)))]
    print("  max rss in minute lines kB", max(rss) if rss else None)
    print("  last line:", so.strip().splitlines()[-1][:300])

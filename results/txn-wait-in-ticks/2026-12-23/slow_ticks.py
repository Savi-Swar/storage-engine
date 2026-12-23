"""Inject slow ticks: the server loop schedules each tick FACTOR times its
interval while cfg.tick (which converts milliseconds into ticks) stays
5 ms, as on a runner whose ticks run late.

Usage: python3 -I slow_ticks.py <repo> [FACTOR] [--until-leader]
       python3 -I slow_ticks.py <repo> restore

FACTOR defaults to 8 (the committed 8x runs). The 5x runs here used 5.
--until-leader slows ticks only while the replica knows no leader (its
Status::leader is 0): an election runs late, everything after runs at
speed (results/election-wait-in-ticks/2026-12-23/)."""
import sys, shutil
from pathlib import Path
p = Path(sys.argv[1]) / "src/replicated/server.rs"
keep = p.with_suffix(".rs.slowtick-keep")
if len(sys.argv) > 2 and sys.argv[2] == "restore":
    shutil.copy(keep, p); keep.unlink(); p.touch(); print("restored"); sys.exit()
factor = int(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2].isdigit() else 8
until_leader = "--until-leader" in sys.argv
step = (f"if self.status.leader.load(Ordering::Relaxed) == 0 {{ tick * {factor} }} else {{ tick }}"
        if until_leader else f"tick * {factor}")
t = p.read_text()
a = "                next_tick += tick;\n                if next_tick < now {\n                    next_tick = now + tick; // fell behind; do not burst\n"
b = (f"                next_tick += {step};\n                if next_tick < now {{\n"
     f"                    next_tick = now + {step}; // fell behind; do not burst\n")
assert t.count(a) == 1, "anchor"
shutil.copy(p, keep)
p.write_text(t.replace(a, b)); print(f"injected {factor}x" + (" until a leader is known" if until_leader else ""))

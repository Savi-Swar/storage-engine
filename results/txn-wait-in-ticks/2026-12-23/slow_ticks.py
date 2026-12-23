"""Inject slow ticks: the server loop schedules each tick 8x its interval
while cfg.tick (which converts a hold's ms into ticks) stays 5 ms, as on
a runner whose ticks run late. Usage: python3 -I slow_ticks.py <repo> [restore]"""
import sys, shutil
from pathlib import Path
p = Path(sys.argv[1]) / "src/replicated/server.rs"
keep = p.with_suffix(".rs.slowtick-keep")
if len(sys.argv) > 2:
    shutil.copy(keep, p); keep.unlink(); p.touch(); print("restored"); sys.exit()
t = p.read_text()
a = "                next_tick += tick;\n                if next_tick < now {\n                    next_tick = now + tick; // fell behind; do not burst\n"
b = "                next_tick += tick * 8;\n                if next_tick < now {\n                    next_tick = now + tick * 8; // fell behind; do not burst\n"
assert t.count(a) == 1, "anchor"
shutil.copy(p, keep)
p.write_text(t.replace(a, b)); print("injected")

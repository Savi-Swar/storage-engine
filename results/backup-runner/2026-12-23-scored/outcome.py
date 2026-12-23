"""Tables for outcome.md, from the committed scored runs and the frozen
score.py: python3 -I outcome.py prints the block between the GENERATED
markers. Not part of the frozen prediction."""

import importlib.util
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE.parent / "2026-12-23-scored-runs"
COMMIT = "7fc8040d33fb6e42f71d5e1fb2a9bc6c325573be"
spec = importlib.util.spec_from_file_location("backup_runner_score", HERE / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)


def machine(att):
    """CPU model, and every disk lsblk lists (name, size, rotational flag,
    any FSTYPE) other than zram swap, with the source / is mounted from."""
    text = (RUNS / att / "machine.txt").read_text()
    cpu = re.search(r"Model name:\s*(.+)", text).group(1).strip()
    disks = [
        f"{m.group(1)} {m.group(2)} ROTA {m.group(3)}" + (f" {m.group(4)}" if m.group(4) else "")
        for m in re.finditer(r"(?m)^(\w+)\s+(\S+) disk\s+(?:\S+\s+)?(\d)[ \t]*(\S*)$", text)
        if not m.group(1).startswith("zram")
    ]
    src = re.search(r"(?m)^/\s+(\S+)\s+ext4\s", text).group(1)
    return cpu, "; ".join(disks) + f"; / on {src}"


def idx_of(att):
    return int((RUNS / att / "commit.txt").read_text().splitlines()[1].split("=")[1])


def result():
    return score.score(*score.rounds_of(RUNS, COMMIT))


def block(out=None):
    out = out or result()
    rounds = out["rounds"]
    atts = sorted({r["attempt"] for r in rounds}, key=idx_of)
    v = out["verdicts"]
    L = ["| claim | verdict | figure |", "|---|---|---|"]
    L.append(f"| C1 backup throughput | {v['C1']} | median {out['median_backup_mib_s']:.1f} MiB/s |")
    L.append(f"| C2 restore throughput | {v['C2']} | median {out['median_restore_mib_s']:.1f} MiB/s |")
    lo = out["lowest_over_ceiling"]
    L.append(f"| C3 at the plain-copy rate | {v['C3']} | lowest backup {lo['backup']:.3f}, restore {lo['restore']:.3f} of the round's ceiling |")
    L.append(
        f"| C4 where backup time goes | {v['C4']} | crc share at most {max(r['crc_share'] for r in rounds):.4f}, "
        f"read + sync at least {min(r['io_share'] for r in rounds):.4f}, pause at most {max(r['pause_secs'] for r in rounds):.4f} s |"
    )
    sizes = {r["attempt"]: r["bytes"] for r in rounds}
    L.append(
        f"| C5 sizes | {v['C5']} | each round's five copies equal its runner's source, "
        f"{min(sizes.values()):,} to {max(sizes.values()):,} bytes by runner |"
    )
    lq = min(min(r[f"{s}_last_quarter_mib_s"] / r[f"{s}_mib_s"] for s in ("backup", "restore")) for r in rounds)
    L.append(f"| C6 no slowdown inside a copy | {v['C6']} | lowest last-quarter ratio {lq:.3f} |")
    c7 = min(x for d in out["c7_ratios"].values() for x in d.values())
    L.append(f"| C7 no slowdown across rounds | {v['C7']} | lowest slowest/fastest {c7:.3f} |")
    L.append(f"| all | {v['all']} | {out['n_rounds']} rounds on {out['n_runners']} runners, {len(out['excluded'])} excluded |")
    L.append("")
    L.append("| IDX | offload run | CPU | disks; root mount | source bytes | job seconds | C7 backup | C7 restore |")
    L.append("|---|---|---|---|---|---|---|---|")
    for a in atts:
        cpu, dev = machine(a)
        secs = json.loads((RUNS / a / "offload.json").read_text())["seconds"]
        c = out["c7_ratios"][a]
        L.append(f"| {idx_of(a)} | {a} | {cpu} | {dev} | {sizes[a]:,} | {secs} | {c['backup']:.3f} | {c['restore']:.3f} |")
    L.append("")
    L.append(
        "| IDX | round | backup MiB/s | restore MiB/s | verify MiB/s | ceiling MiB/s (spread) | backup / ceiling | restore / ceiling "
        "| backup last quarter / rate, raw (adjusted) | restore last quarter / rate, raw (adjusted) | read + sync share | pause s |"
    )
    L.append("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for r in sorted(rounds, key=lambda r: (idx_of(r["attempt"]), r["round"])):
        L.append(
            f"| {idx_of(r['attempt'])} | {r['round']} | {r['backup_mib_s']:.1f} | {r['restore_mib_s']:.1f} | {r['verify_mib_s']:.1f} "
            f"| {r['ceiling_mib_s']:.1f} ({r['ceiling_spread']:.3f}) | {r['backup_over_ceiling']:.3f} | {r['restore_over_ceiling']:.3f} "
            f"| {r['backup_last_quarter_mib_s'] / r['backup_mib_s']:.3f} ({r['backup_tail_adjusted_mib_s'] / r['backup_mib_s']:.3f}) "
            f"| {r['restore_last_quarter_mib_s'] / r['restore_mib_s']:.3f} ({r['restore_tail_adjusted_mib_s'] / r['restore_mib_s']:.3f}) "
            f"| {r['io_share']:.4f} | {r['pause_secs']:.4f} |"
        )
    L.append("")
    for s in ("backup", "restore"):
        apart = sum(abs(1 - r[f"{s}_over_ceiling"]) > r["ceiling_spread"] for r in rounds)
        L.append(f"Section 7's rule, as a description: {s} over ceiling differs from 1 by more than the round's ceiling spread in {apart} of {len(rounds)} rounds.")
    L.append("")
    p, pa = out["row_1tb"]["projected_minutes"], out["row_1tb"]["projected_minutes_adjusted_tail"]
    L.append(f"Projection (`row_1tb`, status \"{out['row_1tb']['status']}\"): {p['backup']:.1f} minutes for backup and {p['restore']:.1f} for restore per TiB, primary; {pa['backup']:.1f} and {pa['restore']:.1f} at the adjusted tail, not primary.")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    print(block(), end="")

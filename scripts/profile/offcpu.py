"""Switch-outs of the harness's threads in the traced window while still
runnable, in two kinds, with how long the thread stayed off the CPU before
it ran again:

- yield: switched out inside a sched_yield call (parking_lot's SpinWait
  yields up to 7 times before it parks; results/2026-12-11-c-offcpu/ found
  93% to 99% of C's readers' switch-outs were these);
- preempt: switched out by the scheduler without asking.

Input: bpftrace output with counts @yn, @y32, @y512 (yields whose thread
ran again in the window; those off the CPU 32 or 512 us or more) and @pn,
@p32, @p512 (the same for preemptions). An operation caught by one takes at
least the time its thread is off the CPU.

usage: offcpu.py <arm> <bpftrace output> <operations in the window>
                 <client threads> <CPUs>
Prints an OFFCPU line. Stops the script ("PIPELINE FAILED") if no
switch-out was counted while the client threads outnumber the CPUs: they
cannot all run at once, so zero means the probes or their filters are
wrong.
"""

import re
import sys
from pathlib import Path

KEYS = ("yn", "y32", "y512", "pn", "p32", "p512")


def count(text, name):
    m = re.search(rf"^@{name}: (\d+)\s*$", text, re.MULTILINE)
    return int(m[1]) if m else 0


def main():
    arm, path, ops = sys.argv[1], sys.argv[2], float(sys.argv[3])
    threads, cpus = int(sys.argv[4]), int(sys.argv[5])
    text = Path(path).read_text()
    c = {k: count(text, k) for k in KEYS}
    assert c["yn"] + c["pn"] > 0 or threads <= cpus, (
        f"PIPELINE FAILED: {arm}: no switch-out counted with {threads} client threads on {cpus} CPUs"
    )
    names = {"yn": "yield", "y32": "yield_ge32", "y512": "yield_ge512"}
    names |= {"pn": "preempt", "p32": "preempt_ge32", "p512": "preempt_ge512"}
    print(
        f"OFFCPU arm={arm} "
        + " ".join(
            f"{names[k]}={c[k]} {names[k]}_per_kop={1000 * c[k] / ops:.2f}"
            for k in KEYS
        )
    )


if __name__ == "__main__":
    main()

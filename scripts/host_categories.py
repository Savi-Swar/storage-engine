"""Rewrite a harness host record so that it names process categories only.

A laptop harness writes, before and after each timed step, `uptime`, the
power source and the top processes by CPU (`ps -Ao pcpu,rss,comm -r`).
Those records name every program running on the machine, so they stay
local. This script writes the copy that is committed: every line is kept
as it is except that a process line's command is replaced by one of six
categories (~/Projects/BENCH-PROTOCOL.md, Dec 24). CPU% and RSS are
unchanged.

Usage: python3 -I scripts/host_categories.py RAW.host.txt OUT.host-categories.txt
"""

import re
import sys

CATEGORIES = (
    "claude/session",
    "build/compile",
    "browser",
    "docker/vm",
    "system",
    "other",
)

PROCESS_LINE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s+(\d+)\s+(\S.*)$")

BUILD = re.compile(
    r"(^|/)(cargo|rustc|rustdoc|cc|c\+\+|clang|clang\+\+|gcc|g\+\+|ld|lld|make|cmake|ninja|sccache|build-script-build)$"
)
BROWSER = re.compile(
    r"Chrome|Chromium|Safari|Firefox|WebKit|Arc\.app|Brave|Microsoft Edge",
    re.IGNORECASE,
)
DOCKER = re.compile(
    r"docker|com\.apple\.Virtualization|qemu|vz|OrbStack|colima|lima", re.IGNORECASE
)
SYSTEM = re.compile(
    r"^(/System/|/usr/libexec/|/usr/sbin/|/sbin/|/usr/bin/|/bin/|/Library/Apple/)"
)
SYSTEM_BARE = {
    "top",
    "ps",
    "bash",
    "zsh",
    "sh",
    "sleep",
    "kernel_task",
    "launchd",
    "WindowServer",
    "timeout",
    "caffeinate",
}


def category(command):
    if re.search(r"claude", command, re.IGNORECASE):
        return "claude/session"
    if BUILD.search(command):
        return "build/compile"
    if BROWSER.search(command):
        return "browser"
    if DOCKER.search(command):
        return "docker/vm"
    if SYSTEM.match(command) or command in SYSTEM_BARE:
        return "system"
    return "other"


def rewrite(text):
    out = []
    in_table = False
    for line in text.splitlines():
        if line.lstrip().startswith("%CPU"):
            in_table = True
            out.append(line)
            continue
        if line.startswith("=="):
            in_table = False
        m = PROCESS_LINE.match(line) if in_table else None
        if m:
            out.append(
                f"{float(m.group(1)):5.1f} {int(m.group(2)):7d} {category(m.group(3).strip())}"
            )
        else:
            out.append(line)
    return "\n".join(out) + "\n"


def process_values(text):
    """The command column of every process line in a rewritten record."""
    values, in_table = [], False
    for line in text.splitlines():
        if line.lstrip().startswith("%CPU"):
            in_table = True
            continue
        if line.startswith("=="):
            in_table = False
        m = PROCESS_LINE.match(line) if in_table else None
        if m:
            values.append(m.group(3).strip())
    return values


def main(argv):
    if len(argv) != 3:
        print(__doc__, file=sys.stderr)
        return 2
    with open(argv[1]) as f:
        text = f.read()
    with open(argv[2], "w") as f:
        f.write(rewrite(text))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

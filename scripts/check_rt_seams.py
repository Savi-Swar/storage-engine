"""Fail if the replicated server reaches time, threads, sleep, randomness or
hash-ordered maps without going through `src/rt.rs`.

A deterministic simulation replays a run from its seed only if every such
call goes through the seams in `rt.rs` (docs/simulation.md). This check
covers the files the simulation runs. Test modules (from the first
`#[cfg(test)]` followed by `mod` on) are skipped. A line may opt out
with an `rt-ok` comment saying why (on the line, or alone on the line
above), for code that only runs over real TCP (never under a simulation)
or a hash map that is only looked up, never iterated.

Usage: check_rt_seams.py [FILE ...]   (default: the covered files)
"""

import re
import sys

COVERED = [
    "src/db.rs",
    "src/replicated/server.rs",
    "src/replicated/node.rs",
    "src/replicated/trace.rs",
    "src/replicated/transport.rs",
    "src/replicated/client.rs",
    "src/replicated/index.rs",
]

FORBIDDEN = [
    (re.compile(r"\bInstant::now\("), "Instant::now: use rt::now"),
    (re.compile(r"\bSystemTime::now\("), "SystemTime::now: use rt::system_time"),
    (re.compile(r"\bthread::sleep\("), "thread::sleep: use rt::sleep"),
    (re.compile(r"\bthread::spawn\("), "thread::spawn: use rt::spawn"),
    (re.compile(r"\bthread::Builder\b"), "thread::Builder: use rt::spawn"),
    (re.compile(r"\brand::random\b|\bthread_rng\b"), "randomness: use rt::random_u64"),
    (re.compile(r"\.recv_timeout\("), "recv_timeout: use rt::recv_timeout"),
    (re.compile(r"\.recv\(\)"), "recv: use rt::recv"),
    (re.compile(r"\.join\(\)"), "thread join: use rt::join"),
    (re.compile(r"\bCondvar\b"), "Condvar: use rt::Cv"),
    (re.compile(r"\.try_lock\(\)"), "file lock: use rt::lock_file"),
    (re.compile(r"\b(bg|done|writer|txn_lock)\.lock\(\)"),
        "a mutex held across a seam or waited under: use rt::lock",),
    (re.compile(r"\.elapsed\(\)"), "Instant::elapsed reads the real clock: use rt::elapsed"),
    (
        re.compile(r"\bHash(Map|Set)\b"),
        "HashMap/HashSet: iteration order differs per process",
    ),
]


TEST_MOD = re.compile(r"#\[cfg\(test\)\]\s*\n\s*mod\s")


def check_text(path: str, text: str) -> list[str]:
    # Only a test module ends the checked part: a `#[cfg(test)]` on a single
    # field or function must not hide the production code after it.
    m = TEST_MOD.search(text)
    if m:
        text = text[: m.start()]
    errors = []
    lines = text.splitlines()
    for n, line in enumerate(lines, 1):
        code = line.split("//", 1)[0]
        # The marker may sit on the line or (where rustfmt moves a trailing
        # comment) alone on the line above.
        above = lines[n - 2].strip() if n > 1 else ""
        if "rt-ok" in line or (above.startswith("//") and "rt-ok" in above):
            continue
        for pat, why in FORBIDDEN:
            if pat.search(code):
                errors.append(f"{path}:{n}: {why}: {line.strip()}")
    return errors


def main() -> int:
    files = sys.argv[1:] or COVERED
    errors = []
    for f in files:
        with open(f) as fh:
            errors += check_text(f, fh.read())
    for e in errors:
        print(e)
    if errors:
        print(f"{len(errors)} call(s) bypass src/rt.rs")
        return 1
    print(f"rt seams: {len(files)} files clean")
    return 0


if __name__ == "__main__":
    sys.exit(main())

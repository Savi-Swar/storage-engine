# Can the linearizability checker fail? A recorded validation

Made on 2026-12-13, on one laptop, before the split campaign ran. The
checker's search was replaced that day (`src/linearizability.rs`: the old
one could not finish a 600 s chunk of the `split` nemesis). A campaign's
"0 anomalies" is only worth what its checker can catch, so this records
three things about the new search:

1. it gives the same answer as the search it replaced on every segment
   the old one can reach;
2. it refuses histories recorded from servers known to be wrong, and
   finds in them the lost write and the wrong reads;
3. it refuses violations planted in recorded clean histories, including
   in segments too long for the old search.

## What was recorded

Eleven register-mode runs with
`jepsen --nemesis split,kill,pause,partition,stall --save-history`
(`validate.sh record`), each against three real `rkv` processes:

- **`c4133f6-seed11` to `-seed16`:** six 120 s runs against a server
  built from c4133f6, main before PR 125, which loses an acknowledged
  write logged behind a split and answers "absent" to a read served after
  one. The harness is this tree's; only the server is old.
- **`planted-seed21`, `-seed22`:** two 120 s runs against this tree's
  server with `RKV_BREAK=reads-skip-serve-bounds`, the campaign's
  negative control. It breaks reads only.
- **`fix-seed31`, `-seed32`, `fix600-seed33`:** two 120 s runs and one
  600 s run (25 splits) against this tree's server.

## What was checked

`validate.sh recheck` runs `jepsen --recheck <history> --reference` on
each, and `--plant 300 --seed 7` on the three clean ones. Per key it runs:

- **the checker** (the new search);
- **the replaced search**, on every segment of at most 1,000 events, and
  compares the two answers segment by segment: the set of values the
  register can end with, or the refusal;
- **an oracle that shares no code with either search**
  (`definite_violations`). It counts reads answered "absent" after a
  write had been acknowledged, reads that returned a value although a
  later write had been acknowledged before the read began ("stale"), and
  acknowledged writes that a stale read skipped and no read in the run
  ever returned ("lost"). Anything it flags is wrong; it does not find
  every violation.

`--recheck` exits 1 if the checker passes a key the oracle flags, if the
two searches differ on any compared segment, or if a planted violation
is passed. All eleven exited 0, with the search as committed here (its
memory bound included). The reports are in `rechecks/`, the
totals in `summary.json`, and `summarize.py` makes both the totals and
this table from the reports:

| History | Events | Keys refused | Keys the oracle flags | Absent reads | Stale reads | Lost writes | Segments compared | Longest segment | Searches differ | Planted refused |
|---|---|---|---|---|---|---|---|---|---|---|
| `c4133f6-seed11` | 82,793 | 2 of 5 | 2 | 5 | 0 | 0 | 16,041 of 16,046 | 8,982 | 0 | - |
| `c4133f6-seed12` | 484,387 | 4 of 5 | 4 | 12 | 1 | 1 | 62,248 of 62,266 | 24,823 | 0 | - |
| `c4133f6-seed13` | 290,995 | 4 of 5 | 4 | 9 | 3 | 2 | 65,034 of 65,057 | 8,436 | 0 | - |
| `c4133f6-seed14` | 289,201 | 3 of 5 | 3 | 6 | 1 | 1 | 72,944 of 72,963 | 8,496 | 0 | - |
| `c4133f6-seed15` | 169,224 | 3 of 5 | 3 | 6 | 2 | 1 | 35,991 of 36,005 | 7,122 | 0 | - |
| `c4133f6-seed16` | 405,150 | 4 of 5 | 4 | 17 | 4 | 2 | 56,306 of 56,320 | 19,345 | 0 | - |
| `fix-seed31` | 488,648 | 0 of 5 | 0 | 0 | 0 | 0 | 106,505 of 106,532 | 20,708 | 0 | 300 of 300 |
| `fix-seed32` | 252,833 | 0 of 5 | 0 | 0 | 0 | 0 | 79,026 of 79,049 | 10,768 | 0 | 300 of 300 |
| `fix600-seed33` | 883,846 | 0 of 5 | 0 | 0 | 0 | 0 | 239,016 of 239,089 | 31,779 | 0 | 300 of 300 |
| `planted-seed21` | 158,895 | 3 of 5 | 3 | 4 | 0 | 0 | 28,981 of 28,988 | 19,629 | 0 | - |
| `planted-seed22` | 183,853 | 2 of 5 | 2 | 2 | 0 | 0 | 47,162 of 47,183 | 7,731 | 0 | - |

"Segments compared" counts up to a key's first failing segment, where the
walk stops.

## Results

**1. Old and new search agree.** 809,254 segments (1,975,468 events)
were searched by both, with 0 differences. Separately, a unit test runs
both on 30,000 random segments, 19,151 of which do not check.

**2. Known-bad histories are refused.** All six c4133f6 runs and both
planted-bug runs came out not linearizable. The oracle flags 25 of the
55 keys and the checker refuses exactly those 25; it passes the other 30,
which include all 15 keys of the three clean runs.

- *Wrong reads:* 55 reads answered "absent" in the c4133f6 runs and 6 in
  the planted-bug runs.
- *Lost writes:* 7 in the c4133f6 runs, in 5 of the 6, with 11 stale
  reads. The three whose segment is the first to fail on its key are
  fixtures; each was invoked before a split of its key's range and
  acknowledged after it (the fixture's `# note:` gives the times).
- The planted-bug runs have absent reads and no stale read or lost write,
  as a bug in reads only should.

**3. Planted violations are refused.** 900 of 900: 300 per clean history,
about a third each of a read changed to "absent", a read changed to a
value a few acknowledged writes old, and a write none of whose reads see
it. 283 of the refusals were in segments longer than 1,000 events (the
longest 31,779), which the old search cannot check.

## What this does not show

- **244 of the 809,498 segments were only searched by the new search.**
  They are the long ones, and they are few but large: the segments both
  searches checked hold 1,975,468 of the 3,689,825 events, and most of
  the rest is in those 244. For them the evidence is the oracle (which
  found nothing in the clean runs' long segments and is not complete),
  the 283 planted violations refused there, and the unit tests.
- **The oracle is not a second checker.** It finds three shapes of
  violation. A violation that needs the search to see (for example two
  reads that order two concurrent writes differently) is found only by
  the search; the old and new search agreeing on short segments and the
  random-segment test are the evidence there.
- **A lost write is named from the history, not from the server.** "Lost"
  means acknowledged, skipped by a later read and never returned. A write
  that was lost and then covered by the next write before any read began
  is invisible to every check here, as the campaign's prediction says.
- **One machine, one day, eleven runs.** These are not rates.

## Reproducing it

`c4133f6-seed15.history.gz` is one full recorded history (169,224
events, sha256 of the unpacked file `a5091ab4…942796`), with a lost write
(2132, key 2) and absent reads:

```
cargo build --release --bin jepsen
gunzip -c results/evidence/checker-validation/c4133f6-seed15.history.gz > /tmp/seed15.history
target/release/jepsen --recheck /tmp/seed15.history --reference
target/release/jepsen --recheck tests/fixtures/linearizability/fix-seed31-key4.history --plant 300
```

The other ten histories (78 MB of text) are not committed. `validate.sh
record` makes new ones; they will differ in detail, because the nemesis
schedule is seeded and the interleaving is not.

`cargo test --lib linearizability` runs the fixtures: the 25 recorded
segments that must be refused by both searches, one key's whole c4133f6
history, and one key's whole clean history with reads changed
(`tests/fixtures/linearizability/README.md`).

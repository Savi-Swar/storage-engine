# Can the linearizability checker fail? A recorded validation

Made on 2026-12-13, on one laptop, before the split campaign ran. The
checker's search was replaced that day (`src/linearizability.rs`: the old
one could not finish a 600 s chunk of the `split` nemesis). A campaign's
"0 anomalies" is only worth what its checker can catch, so this records
four things about the new search:

1. it gives the same answer as the search it replaced on every segment
   the old one can reach;
2. it gives the same verdict as a second checker that shares no code with
   it and has no length limit (the zone test, `src/zone_check.rs`);
3. it refuses histories recorded from servers known to be wrong, and the
   lost writes and wrong reads in them lie in segments it refuses;
4. it refuses violations planted in recorded clean histories, including
   in segments too long for the old search and including ones that are
   not of the oracle's shapes.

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

## What was checked, and by what

`validate.sh recheck` runs `jepsen --recheck <history> --reference` on
each, and `--plant 400 --seed 7` on the three clean ones. Four things
look at each key's history:

- **The checker** (the new search). On a key it refuses, the walk stops
  at the first refused segment. It is then run again without that
  segment's reads, and so on, so every segment it refuses is found
  ("Segments refused").
- **The replaced search**, on every segment of at most 1,000 events,
  compared with the checker segment by segment: the set of values the
  register can end with, or the refusal.
- **The zone test** (Gibbons and Korach). It decides a whole key's
  history in n log n with no search and no budget, so length does not
  limit it. It gives a verdict only, not the place. A unit test holds it
  against an exhaustive search on 60,000 short histories.
- **The oracle** (`definite_violations`), which shares no code with the
  others. It counts reads answered "absent" after a write had been
  acknowledged, reads that returned a value although a later write had
  been acknowledged before the read began ("stale"), and acknowledged
  writes that a stale read skipped and no read in the run ever returned
  ("lost"). Anything it flags is wrong; it does not find every violation.

**The counts of absent reads, stale reads and lost writes below are the
oracle's.** The search gives a verdict and a segment, not a count.

`--recheck` exits 1 if the checker passes a key the oracle flags, if the
two searches differ on a compared segment, if the zone test's verdict
differs from the checker's, or if a planted violation is passed; 3 if
the checker leaves a key undecided. All eleven exited 0, with the search
as committed here (its memory bound included). The reports are in
`rechecks/`, the totals in `summary.json`, and `summarize.py` makes both
the totals and this table from the reports:

| History | Events | Keys the search refuses | Keys the zone test refuses | Keys the oracle flags | Absent reads | Stale reads | Lost writes | Segments refused | Segments compared | Longest segment | Searches differ | Planted refused |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `c4133f6-seed11` | 82,793 | 2 of 5 | 2 | 2 | 5 | 0 | 0 | 2 | 16,041 of 16,046 | 8,982 | 0 | - |
| `c4133f6-seed12` | 484,387 | 4 of 5 | 4 | 4 | 12 | 1 | 1 | 9 | 62,248 of 62,266 | 24,823 | 0 | - |
| `c4133f6-seed13` | 290,995 | 4 of 5 | 4 | 4 | 9 | 3 | 2 | 6 | 65,034 of 65,057 | 8,436 | 0 | - |
| `c4133f6-seed14` | 289,201 | 3 of 5 | 3 | 3 | 6 | 1 | 1 | 5 | 72,944 of 72,963 | 8,496 | 0 | - |
| `c4133f6-seed15` | 169,224 | 3 of 5 | 3 | 3 | 6 | 2 | 1 | 5 | 35,991 of 36,005 | 7,122 | 0 | - |
| `c4133f6-seed16` | 405,150 | 4 of 5 | 4 | 4 | 17 | 4 | 2 | 13 | 56,306 of 56,320 | 19,345 | 0 | - |
| `fix-seed31` | 488,648 | 0 of 5 | 0 | 0 | 0 | 0 | 0 | - | 106,505 of 106,532 | 20,708 | 0 | 400 of 400 |
| `fix-seed32` | 252,833 | 0 of 5 | 0 | 0 | 0 | 0 | 0 | - | 79,026 of 79,049 | 10,768 | 0 | 400 of 400 |
| `fix600-seed33` | 883,846 | 0 of 5 | 0 | 0 | 0 | 0 | 0 | - | 239,016 of 239,089 | 31,779 | 0 | 400 of 400 |
| `planted-seed21` | 158,895 | 3 of 5 | 3 | 3 | 4 | 0 | 0 | 4 | 28,981 of 28,988 | 19,629 | 0 | - |
| `planted-seed22` | 183,853 | 2 of 5 | 2 | 2 | 2 | 0 | 0 | 2 | 47,162 of 47,183 | 7,731 | 0 | - |

"Segments compared" counts up to a key's first refused segment.

## Results

**1. Old and new search agree.** 809,254 segments (1,975,468 events)
were searched by both, with 0 differences. Separately, a unit test runs
both on 30,000 random segments, 19,151 of which do not check.

**2. The search and the zone test agree.** On all 55 keys: both refuse
the same 25 and pass the same 30, which include all 15 keys of the three
clean runs. No key was undecided.

**3. Known-bad histories are refused, where the damage is.** All six
c4133f6 runs and both planted-bug runs came out not linearizable.

- The oracle counts 55 reads answered "absent", 11 stale reads and 7
  lost writes in the c4133f6 runs (lost writes in 5 of the 6), and 6
  absent reads in the planted-bug runs: 72 flagged reads in all.
- The search's *first* refused segments hold less of it. In the c4133f6
  runs they hold 31 of the 55 absent reads, 5 of the 11 stale reads and
  3 of the 7 lost writes; in the planted-bug runs, 5 of the 6 absent
  reads. The rest come later on their keys, where a walk that stops at
  the first refusal does not look. The other counts are the oracle's
  alone (`by_server` in `summary.json`).
- Continued past each refusal, the search refuses 46 segments over the
  25 keys, and all 72 flagged reads lie in them.
- The three lost writes that are test fixtures were each invoked before
  a split of their key's range and acknowledged after it (the fixture's
  `# note:` gives the times).
- The planted-bug runs have absent reads and no stale read or lost
  write, as a bug in reads only should.

**4. Planted violations are refused.** 1,200 of 1,200: 400 per clean
history, about a quarter each of a read changed to "absent", a read
changed to a value a few acknowledged writes old, a write none of whose
reads see it, and a read changed to the value of a write invoked near
it. A change is planted only if the zone test says the history is then
not linearizable. 409 of the refusals were in segments longer than 1,000
events (the longest 31,779). 179 of the planted violations are not of
the oracle's shapes, 77 of those in long segments.

## What this does not show

- **244 of the 809,498 segments were not searched by the old search.**
  They are the long ones, and they are few but large. Of the 3,689,825
  events, 1,975,468 are in segments both searches checked. Of the other
  1,714,357, 1,232,346 (72%) are in those 244 segments, 482,007 come
  after a key's first refused segment, where the comparison stops, and
  4 are operations that never got an answer, which the checker leaves
  out. For the long segments the evidence is the zone test agreeing on
  every key, the 409 planted violations refused there, and the unit
  tests.
- **The comparison of the two searches stops at a key's first refused
  segment**, so those 482,007 events were not compared. The checker
  alone searched them when it was continued, and the zone test covers
  them in its verdict for the whole key.
- **The zone test gives one verdict for a key.** Agreeing with it shows
  the search is right about whether a key's history is linearizable,
  not that every segment it refuses is the right one. The planted
  violations and the oracle's reads are the evidence about place.
- **The oracle is not a second checker.** It finds three shapes.
- **A lost write is named from the history, not from the server.** "Lost"
  means acknowledged, skipped by a later read and never returned. A write
  that was lost and then covered by the next write before any read began
  is invisible to every check here, as the campaign's prediction says.
- **One machine, one day, eleven runs.** These are not rates.

The reviewing session ran more than is committed here: the zone test
against the search on 54,410 recorded clean histories with one read
changed, and on 6,000 synthetic histories with segments up to 38,923
events, with no difference (one synthetic history undecided by the
search). The unit test `long_segments_agree_with_the_search` is the
first 240 of those synthetic cases.

## Reproducing it

`c4133f6-seed15.history.gz` is one full recorded history (169,224
events, sha256 of the unpacked file `a5091ab4…942796`), with a lost write
(2132, key 2) and absent reads:

```
cargo build --release --bin jepsen
gunzip -c results/evidence/checker-validation/c4133f6-seed15.history.gz > /tmp/seed15.history
target/release/jepsen --recheck /tmp/seed15.history --reference
target/release/jepsen --recheck tests/fixtures/linearizability/fix-seed31-key4.history --plant 400
```

The other ten histories (78 MB of text) are not committed. `validate.sh
record` makes new ones; they will differ in detail, because the nemesis
schedule is seeded and the interleaving is not.

`cargo test --lib linearizability` runs the fixtures: the 25 recorded
segments that must be refused by both searches, one key's whole c4133f6
history, and one key's whole clean history with reads changed
(`tests/fixtures/linearizability/README.md`). `cargo test --lib
zone_check` holds the zone test against an exhaustive search, both
searches and the recorded histories.

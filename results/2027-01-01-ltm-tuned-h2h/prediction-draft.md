# Draft prediction (not frozen, not pinned)

Draft of Jan 1, 2027. It becomes `prediction.md` after the dry run, with the
chosen candidates filled in. Changing a band or a probability then needs a
stated reason.

## Primary claim

**W1. In every 100 B job, with either engine first, this engine's load rate is at
least 1.50 times the tuned RocksDB's, by more than that job's noise floor.**

**My probability: 25%.** The likeliest result is a win on the EPYCs and a smaller
one, or none, on the Xeons. That is a miss, and is published as one.

| | claim | probability |
|---|---|---|
| W1 | at least 1.50x tuned in every 100 B job, load | 25% |
| W2 | faster than tuned beyond the noise in every 100 B job, load | 55% |
| W3 | at least 1.50x tuned in every 100 B job on an EPYC, load | 65% |
| W4 | at least 1.50x tuned in every 100 B job, settled | 20% |
| W5 | at least 1.50x **matched** in every 100 B job, load | 70% |
| W6 | at least 1.50x tuned in every 1000 B job, load | 20% |
| W7 | this engine's own memory stays under 1,200 MiB in every run | 85% |

The README may say "1.5x or more on a random fill larger than memory" only if W1
holds. If W4 misses, the same sentence gives the settled ratio. If W1 misses, the
README gives the lowest job's ratio and its CPU, whichever engine it favours.

## Rates already seen

This is not a blind prediction. All ratios are this engine's over RocksDB's.

- **Closed study, matched RocksDB, one unscored pair each:** 1000 B fill 3.27x
  (5,600,000 records, 1 GiB, EPYC 9V74) and 1.80x (8,400,000 records, 1.5 GiB,
  Xeon 6975P-C). The matched RocksDB wrote the 100 B fill at 158k writes/s on
  that Xeon. This engine was killed in it.
- **This engine with the fix, 72,000,000 records of 100 B, 1 compaction thread,
  another program:** 239 to 245 s on a Xeon 6975P-C (293k to 301k writes/s), 402
  and 407 s on an EPYC 9V74.
- **In memory, 100 B, matched, Dec 30:** 1.74x to 1.97x on two Xeon models, 2.36x
  to 4.94x on three EPYC models. RocksDB reported no stalls there.
- **No tuned RocksDB has been run in this repository.**

## Why 25%

On the Xeon 6975P-C the matched RocksDB would have reached about 258k writes/s
without its 175 s of stalls. Against the 293k to 301k above that is about 1.15x.
Tuning is meant to remove those stalls, so on that CPU I need a gain from this
engine's 4 compaction threads too, and I have not measured one. In 6 jobs at
least one Xeon is very likely.

On the EPYCs RocksDB's write path itself was slow with no stalls at all (93k to
188k writes/s in memory), so tuning its compaction should help less.

What could make this wrong: universal compaction writes each record fewer times
and may beat both level setups by a wide margin; 6 jobs and 4 subcompactions may
instead take CPU from the 8 clients on 4 vCPUs; or the runner's disk may limit
both engines and pull every ratio toward 1.

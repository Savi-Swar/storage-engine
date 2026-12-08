# The rkv soak

A long run of one rkv cluster under load and injected faults, to find what
short tests do not: a slow leak, a state that only many restarts reach, a
write that goes missing a day in. The target is 48 hours with no data
failure. `scripts/rkv_soak.py` is the harness and
`.github/workflows/soak.yml` runs it as a chain of jobs.

## What is checked

Checking a 48-hour history for linearizability is out of reach, so the soak
keeps a ledger instead. Eight workers each own a slice of the keys and are
the only writers of their slice. A worker writes version 1, 2, 3, ... of a
key (about one version in ten is a delete), and a value names its key and
its version. So for every key the soak knows the last version the cluster
acknowledged and the highest version it tried.

| Operation | Rule |
| --- | --- |
| a read by the key's owner | returns exactly the acknowledged version |
| a read by another worker | returns a version no older than the one acknowledged, or already seen by any reader, before the read began, and no newer than the highest tried |
| a scan | the same for every key in its range, in key order, with no acknowledged key missing |
| every key, after a restart and at the end of a segment | read back by its owner against the ledger |

A write whose outcome is unknown (the client reported "unavailable") leaves
its key pending. The owner does not read a pending key; it writes the next
version until one is acknowledged. The client's session then guarantees the
unknown write cannot be applied after the acknowledged one, so the key's
value is known again.

A read the rules do not allow is a **data failure**. A driver that dies, a
fault that does not heal in time, or a key that cannot be settled or read is
a **harness failure**. They are counted apart, and a run passes only with
none of either.

Workers reach the cluster through client drivers (the JSON-lines contract of
`src/bin/rkv-client-driver.rs`, the one the conformance kit uses), so a
client in another language soaks beside the reference client:
`--driver` may be given more than once and the workers are dealt across
them.

## Faults

A nemesis injects one fault at a time, on a schedule drawn from the seed.
Half of the faults go to the leader when there is one. A fault lasts 2 to 15
seconds and the cluster is then left alone for 20 to 60 seconds.

| Fault | How |
| --- | --- |
| kill | SIGKILL the node, then start it again on its data |
| pause | SIGSTOP, then SIGCONT |
| partition | the node and the others drop each other's messages (the server's chaos request) |
| stall | every log sync on the node takes 200 ms longer (chaos request) |

After each heal every node must answer, all must name one leader, and each
must have applied what was committed when they first agreed, within 30
seconds. The time that took is recorded per fault, with whether the fault
hit the leader and the node's memory before and after.

Not injected: a lost disk (a node that comes back empty and has to be
removed and added again), clock jumps, and a membership change during the
load.

## Forty-eight hours on runners that stop a job at six

The state directory holds the cluster's data and the ledger. A segment
started on a state directory that already has data restarts the cluster on
it and first reads every key back against the ledger, so one soak can be cut
into segments that run in separate jobs.

`soak.yml` does that. Push a branch named `soak/<hours>h-s<seed>` at the
commit to soak:

```sh
git push origin HEAD:refs/heads/soak/48h-s1
```

The hours are split over 10 segments, one job each, run one after another
(48 h is 288 minutes of load per job). A segment builds rkv, restores the
previous segment's checkpoint artifact, soaks, settles every pending key,
reads every key back, and uploads the new checkpoint and its report. A
segment that fails keeps its state as an artifact and stops the chain. The
last job adds the reports up and fails unless all 10 segments ran and
passed.

Each restart between segments is also a full-cluster stop and start, so a
48-hour soak includes nine of those on top of the nemesis's faults.

To run one segment by hand:

```sh
cargo build --release --bin rkv --bin rkv-client-driver
python3 -I scripts/rkv_soak.py --state /tmp/soak-state --out soak-out --minutes 5 --seed 1 --segment 0
```

Exit status 0 is a pass, 1 a data failure, 2 harness failures only.
`soak-out/soak.json` is the segment's report and `faults.jsonl` the faults
as they happened.

## Shakedown, Dec 8

Two 4-minute segments on one state directory on a GitHub Actions Linux
runner, seed 7, 2,000 keys per worker, quiet periods cut to 5 to 15 seconds
(`results/soak/2026-12-08-shakedown/`, try run 48101263745):

| | |
| --- | --- |
| versions acknowledged | 860,697 |
| faults | 26: 8 stall, 9 pause, 6 kill, 3 partition |
| data failures | 0 |
| harness failures | 0 |
| keys read back after the restart between the segments | 16,000, in 2.1 s |
| slowest return to a whole cluster after a heal | 1.36 s |
| longest gap between acknowledged writes | 10.5 s |

This shows the harness runs and the chain's hand-over of state works. It is
eight minutes, not a soak.

One thing it turned up: in the first segment node 3 was the leader when its
log syncs were stalled for 14 seconds, and its resident memory went to 888 MB
while the other two nodes stayed between 220 and 300 MB. It was back at 143 MB
after the nemesis killed and restarted it about three minutes later. The cause is
not known. From this run on the fault records carry the node's memory before
and after each fault, to see whether a stalled leader does this every time.

## Limits

- The ledger catches a lost or reordered write on a key and a stale read,
  not every anomaly a linearizability checker would: two readers that are
  not the owner are held to "no older than acknowledged before the read
  began", and their order against each other is not checked beyond the
  versions already seen.
- One shard and three nodes. Splits, merges and rebalancing are not part of
  the soak's load.
- The load is whatever eight synchronous workers do (about 1,800 writes a
  second on a runner), not a throughput test.
- Runners differ, and a segment's numbers are not comparable with another's
  as timings.

# Range sharding

Status: implemented through online split, membership change, rebalancing
and merge, December 2026. Engine primitive (`Bounds` in the MANIFEST,
`Db::split`, bounds-aware reads, writes and compaction;
`tests/sharding.rs`), and the replicated layer: `ShardMap`/`ShardDesc`
(`src/replicated/shard.rs`), a multi-shard `Node` that hosts one server
per shard (`src/replicated/node.rs`), `Split` through the shard's Raft
log, `WrongShard` redirects, a `ShardedClient` that routes by key and fans
scans across shards (`tests/sharded.rs`), and an `Admin` placement driver
(`src/replicated/admin.rs`) that adds nodes, moves replicas, splits by
size and merges neighbours (`tests/rebalance.rs`).

## What is built, and where it deviates from the design below

- **The map lives in a file or in the meta group.** Every admin command
  takes `--map FILE` (a JSON file the admin owns, as before) or `--meta
  host:port,...` (the meta group, below). Either way the admin's map is
  the shard-id authority (`ShardMap::next_shard_id`). `ShardedClient`
  routes by a map it is handed (`new`), or fetches the meta group's and
  keeps it fresh (`connect`, PR 3 below).
- **Meta group, PR 1: the group and its two operations.** What is built:
  - The meta group is an ordinary `Server` started with shard id
    `META_SHARD` (`u64::MAX`, never handed out to a data shard) and
    explicit peer addresses of its own. It does not follow the
    `base_port + shard` convention: `shard_addr` returns the meta group's
    address unchanged, so no code computes `port + META_SHARD`. It runs
    with `shard_root: None`, so it never splits.
  - Its state machine holds one row, `\x00\x00rkv/map`: the map's epoch
    and the log index of the `MapCas` that installed it (8 bytes each),
    then the map's JSON. The row is in snapshots.
  - `MapCas{expect_epoch, epoch, map}` is a replicated op. Every replica
    applies it only if the stored epoch equals `expect_epoch` (no stored
    map counts as 0) and `epoch` is above the stored one. Otherwise no
    replica applies anything, and the client is answered
    `MapConflict{current}`. The decision reads two integers from
    replicated state; the epoch travels beside the map so that apply
    never parses JSON. The leader refuses a request whose map does not
    decode, whose epoch is not its map's own, whose epoch is not above
    `expect_epoch`, or whose map uses `META_SHARD` (as a shard's id, or as
    `next_id`), so such a request never reaches the log.
  - `MapGet` is served through a read index, like `Get`.
  - `MetaClient` (`src/replicated/meta.rs`) wraps `Client`: `get()` and
    `cas(expect_epoch, &map)`. A CAS carries the client's session, so a
    resend of one that applied is acknowledged rather than reported as a
    conflict with itself. A conflict does not record the session, so a
    resend of a CAS that conflicted is judged again.
  - A CAS writes the map row and its session row in one engine batch,
    map row first. An entry can still replay: the applied marker is
    written after the whole batch of entries, and the batch is one write
    of separately checksummed WAL records, so a torn tail can keep the
    map row and lose the session row. Judged again, the replayed CAS
    would conflict with its own epoch and leave the session unrecorded
    on that replica alone. A later resend there would then be answered
    `MapConflict` for a CAS that applied (a review found this). So a
    replay of the entry the map row names is taken as applied: it
    records the session if it is missing and answers `Ok`.
  - A replayed CAS from before the entry the map row names writes
    nothing: no map row, no session row. A second review reproduced the
    alternative. CAS A (expect 3, epoch 4) conflicted against epoch 1,
    then B (expect 1, epoch 3) won. A crash after B's write and before
    the applied marker replayed both on one replica, and A, judged again
    against B's map, installed epoch 4 there alone. After a process crash
    the engine keeps every completed write in order, so the earlier
    entry's own outcome is already on disk: a win wrote its session row
    in its map row's batch, and a loss wrote nothing.
  - **Durable across a process crash, not a power loss.** The engine runs
    with sync off (`SyncPolicy::Never`, the default the server keeps).
    Its WAL is one file per memtable, and `rotate()` starts the next file
    without syncing the old one. After an OS-level data loss (power
    loss), a lost tail of one WAL file with the next file intact replays
    as a hole. An earlier CAS's session row could then be missing on one
    replica while a later map survives. That replica cannot tell whether
    the earlier CAS won, so its session stays unrecorded there, and a
    resend of that CAS through it is judged afresh. The hole across WAL
    files is older than this PR and affects data shards too.
  - The meta group refuses data requests, and serves the admin requests
    that manage its replicas (`ConfChange`, `TransferLeader`, `Retire`).
    Data shards refuse map requests, and refuse a split or a hosting
    request that names `META_SHARD`.
  - `tests/meta.rs` runs three replicas in process. It covers a CAS from
    empty, stale and non-increasing epochs, two concurrent CASes from the
    same epoch (20 rounds, exactly one winner each), leader failover, a
    lagging replica caught up by snapshot, a full restart, resent CASes,
    a CAS replayed after its session row was lost (one replica), a
    conflicted CAS replayed after a later map (the second review's
    reproduction), the refused maps and ids, and the admin requests
    above.
  - Not yet: data requests carry no epoch. (`ShardedClient` reads the
    map from the meta group since PR 3, below.)
- **Meta group, PR 2: the admin and the CLI use it** (`MetaAdmin`,
  `src/replicated/meta_admin.rs`; `rkv ... --meta`). Every map change is
  `MetaClient::cas` from the epoch just read, and a conflict is never
  overwritten: the map is read again and the change planned again from
  it.
  - A change that touches only the map (`add-node`) is one CAS, rerun on
    the fresh map after a conflict. Two admins adding different nodes at
    once both land; a node id already known at another address is
    refused.
  - A structural change (split, merge, replica move) also touches the
    cluster, so it is claimed first: the admin waits until the map has no
    `pending` change, plans the step on the latest map, and installs that
    map with the step as `pending` (epoch + 1). Only then does it act on
    the cluster, with the file-based `Admin` on the claimed map. Then it
    applies the step to the latest map, clears `pending`, and CASes again
    (epoch + 1; a conflict re-reads). So two admins never act on the
    cluster from one map, and a split's new shard id comes from the map
    it claimed: two admins never pick one id.
  - What each command does when it loses a CAS or finds another change
    pending: it waits for that change and re-plans. `split K` is redone on
    the new map (K may now be in another shard) and refused if K already
    starts a shard. `merge L` is refused if L or its right neighbour as of
    the call is gone or changed. `move-replica` is refused if the replica
    is gone or the destination already has one. `rebalance` plans each
    move on the latest map, so two at once stop at a balanced map.
    `split-large` skips a shard another admin merged away or already split
    at that key.
  - An admin that stops with a change claimed leaves it `pending`; other
    structural changes wait for it (`MetaAdmin::timeout`) and then fail,
    naming `rkv resume --meta`. That command carries the step out (it
    re-runs the cluster side, as for a re-run with a map file) and records
    it. `resume --abandon` drops it without touching the cluster, for a
    step known not to have started there; it reports whether it dropped
    the step or found it no longer pending.
  - Re-running a step that finished is accepted, but two runners of one
    step at once (two `resume`s) are not idempotent on the cluster: a
    merge's second `MergeEnd` is refused ("no merge in progress") once the
    first has applied (a review saw this in 2 of 9 runs; split and move
    were fine in 9 of 9). So a cluster failure is judged by the map: the
    runner waits up to `admin_timeout` while the step is still pending,
    and returns `Ok` if another runner records it, an error naming what
    happened if the step is abandoned or another change is claimed, and
    "stays pending" otherwise. Whether the map records a step compares the
    split's start key and the merged left shard's new end, not only ids:
    an abandoned split's id can be reused by a later split.
  - `rebalance` stops with an error, instead of looping, if it plans a
    move it already made in that run or more moves than the map has
    replicas.
  - `rkv init-map --meta` installs the first map (expect 0, epoch 1) and
    never replaces one; `rkv meta-server` runs a meta replica. A map file
    never has `pending`, and a file written before the field reads as
    none pending.
  - The meta group's epochs are not the file's: each structural change
    takes two (claim, record).
  - `tests/meta_admin.rs`: the CLI's init-map, put, split, add-node,
    rebalance and merge with `--meta` end with the map the same commands
    give with `--map` (layout and next id; not the epoch); 20 rounds of
    concurrent add-node lose nothing; admins waiting on a pending split
    or merge redo or refuse their own; an unfinished change makes others
    give up and is dropped by `resume --abandon`; and two admins split
    from one epoch for eight rounds (same key: one wins, one refused;
    different keys: both done, distinct ids), the map matching the
    ranges the leaders serve after each round. After the second review:
    two resumes at once of a pending merge (8 rounds) and of a split, a
    merge and a move (the reviewer's test) all return `Ok`; a failed
    cluster step is reported as finished, abandoned, replaced or still
    pending by what the map says; a merge abandoned while it runs is not
    reported done or recorded over another claim (the reviewer's tests);
    `move_replica`'s refusals; `split_large` skipping a shard split or
    merged away meanwhile; a `rebalance` and a `tick` at once making each
    move once; `merge_small`; and the CLI's `scan`, `del`, `split-large`,
    `move-replica`, `show-map` (with a pending change) and `resume
    --abandon` with `--meta`. `rebalance --watch --meta` is not run by a
    test. Servers do
  not carry the map: each knows its own bounds (from its MANIFEST) and the
  shards that split off from it (`\x00\x00rkv/children`, an engine key
  exempt from bounds). A request for a key outside the bounds gets
  `WrongShard{shard, start, end, addrs}`: the child that owns it if one
  does, else this shard's own descriptor so the client can trim its map.
  A client with a map several splits stale follows the chain; the test
  does this with a two-shard map against a three-shard cluster.
  **Correction, 2026-12-13 (PR 125):** following the chain did not always
  work. Trimming can leave a hole in the client's map (a range no shard
  covers yet). Until PR 125, a key in a hole was refused, and a scan took
  the hole for the end of the key space and returned a short result as if
  it were complete. Now a key in a hole is sent to the shards on its left,
  nearest first, each asked once, until one names the owner
  (`ShardedClient::route`). A replica also checks a read's keys against
  its bounds again when it serves it, after its read index has applied:
  a split that applied in between moves the key, and the read is
  redirected instead of answered "absent", which is what it did before
  PR 125. The check covers gets, scans, transaction reads and a merge's
  `Export` (a frozen shard serves exports, and one clipped by a split the
  merge did not know about would be ingested as the whole range). Writes
  had the same gap and it lost data: a put admitted while a
  split was in the log but not applied was applied after the split, where
  the engine refuses the key, and the client was still answered `Ok`. Now
  a write whose key the split moved is refused at apply, on every replica
  alike, and the client is redirected to the new shard (the same place
  the frozen-shard refusal sits). The loop that applies a command also
  answered `Ok` after any error that every replica makes alike (a refused
  key, a merge already in progress), having only logged it. Since PR 125
  such an error is the reply, the write's session row is not recorded (a
  retry is tried again, not acknowledged as done), and the error is
  counted so the fault-injection suites fail on one (`docs/jepsen.md`).
  Known gap, not reachable with one admin: a second Split logged behind a
  first one, for a key the first moved, is taken for a resend: it is
  answered `Ok` without splitting anything, and the parent records a
  child that does not exist.
  Two more, both older than PR 125 and neither reached by a test: a
  replica that applies `MergeBegin` and crashes before its applied marker
  is written replays the entries before it under the widened bounds, so a
  put refused as moved the first time would apply on that replica alone;
  and a client's scan through a hole in its map, after a merge, is refused
  ("key not covered by the shard map") when the shard it is routed to
  holds the start of the range but not its end.
- **Meta group, PR 3: the client fetches its map**
  (`ShardedClient::connect`, `src/replicated/client.rs`; `rkv
  get|put|del|scan --meta`). A client built from a map file
  (`ShardedClient::new`) is as before and never asks the meta group. A
  client built with `connect(meta_addrs, cluster)` follows this rule:
  - **Start.** It fetches the map (`MapGet`, a linearizable read) and
    fails if the meta group holds none, or does not answer in 20 s.
  - **When it fetches again.** On a reply that says its map is stale: a
    `WrongShard` (which is also how it meets a shard id it does not
    know), a `Frozen`, or a shard that no address in its map answers
    within `probe` (2 s unless set; a map file's client waits its whole
    timeout, having nobody to ask). Nothing else causes a fetch. A client
    whose map still routes every key to its owner makes no request to the
    meta group and is not told of a newer epoch.
  - **Adoption.** A fetched map replaces the client's only if its epoch
    is higher, so the epoch of `ShardedClient::map()` never goes down. It
    is the epoch of the last map adopted: what the client learns from a
    reply changes ranges and addresses, never the epoch. Adopting a map
    drops the per-shard connections, since any address may have changed.
  - **A retired shard is never learned back.** A `WrongShard` naming a
    shard the client knows was merged away is refused, and the answering
    shard is asked at its next replica. "Knows" means an id below the
    `next_id` of the last map the client fetched from the meta group, not
    listed there, and not a pending split's new shard: ids are never
    reused. A client built from a map file knows of no retired shard: the
    file may be an earlier client's hint-edited map (`rkv --map` writes it
    back), which can lack a live shard below its `next_id`. Only a replica that has not applied
    the merge still names it (a split's parent, describing its old child).
    Before Dec 19 the client learned it, and every request for the
    absorbed range failed after the full timeout while that replica lagged
    (`results/2026-12-19-stale-descriptor/`). Counted in
    `MapStats::retired_hints`. Tested on point reads and scans against a
    real cluster, and on a held row's call and a transaction's batched
    read against fake shards (`tests/fake_shards.rs`).
  - **The reply still counts.** After a `WrongShard`, and after the fetch
    it causes, the reply's descriptor is applied on top of the map, as a
    map file's client applies it, unless the map now lists that shard
    with that range. A map with a `pending` split lists the ranges from
    before the split (PR 2), so the reply is the newer of the two and the
    request goes on from it. When the map does list the shard, the map's
    replica list is used and the reply's addresses are not: those are the
    answering shard's own members, which is wrong for a shard whose
    replicas have all moved since. During a pending merge the fetched map
    still lists the merged-away shard, and the client asks the left
    neighbour to describe itself (`Describe`), as a map file's client
    does.
  - **No fetch per retry.** A fetch that brought no newer map is not
    repeated for `meta_pause` (1 s), and one the meta group did not
    answer within `meta_timeout` (2 s) not for `meta_down_pause` (10 s).
    Until then a stale-map reply is handled from the reply alone. Every
    re-routing loop keeps the bound it had: the request's timeout,
    pushed out a bounded number of times by a change to the map
    (adopting one counts as a change, as learning from a reply does).
  - **The meta group is not on the data path.** With it down, a client
    whose map is right makes no fetch and is served. One whose map is
    stale tries one fetch, gives it `meta_timeout`, and then follows
    `WrongShard` replies and the `Describe` fallback as a map file's
    client does.
  - **A shard that is unreachable but has not moved.** If the map is no
    newer after a probe, the same shard is tried again, probe after
    probe, until the request's timeout, and then the request fails.
  - A client of the meta group refuses `split()`: its map is not the id
    authority, and the split would not be recorded. `rkv split --meta`
    goes through `MetaAdmin`.
  - `tests/meta_client.rs`, in process, with a three-replica meta group
    and three data nodes (six for the replica moves):
    - a client whose map predates a split makes one fetch on its first
      request to the moved half and holds the meta group's map after it;
      it makes none in the 112 reads and 12 writes that follow on both
      sides, and made none in the 100 writes before the split;
    - after a merge, and after all three replicas of a shard moved to
      other nodes, a client with a 60 s timeout and a 1 s probe is
      answered in under 30 s and holds the meta group's map; a client
      whose `WrongShard` reply names the moved shard at its parent's
      nodes goes by the fetched map's replicas; a client whose probe is
      its whole timeout (5 s) is still answered after the merge;
    - with the meta group stopped, a client whose map is right reads 100
      keys, writes and scans without a fetch; a client whose map is one
      split behind follows `WrongShard` after one unanswered fetch (with
      `meta_timeout` at 1 s the request is answered in under 10 s),
      follows a second split, made meanwhile, without another, and
      finds a shard merged away meanwhile through `Describe`;
    - with a split pending (claimed, done on the cluster, not recorded),
      a client from before the claim and one connected during it read,
      write and scan on both sides, each after one fetch, and the CLI's
      `get`, `put`, `del` and `scan --meta` work; with a merge pending
      (the map still lists the shard that is gone), a client from before
      it reads, writes and scans on both sides once the left neighbour
      has described itself;
    - a meta group replaced by one holding another map at a lower epoch,
      and then at the client's own epoch, is asked and not believed; a
      higher epoch is adopted; `connect` is refused by a meta group
      with no map and by one of another cluster (`WrongCluster`), and
      gives up on one that does not answer;
    - a request to a shard that answers `Frozen` throughout its 4 s
      timeout makes at most 8 fetches, not one per retry, and then
      fails;
    - a frozen shard whose left neighbour already serves its range (a
      merge one step from its end, the meta group's map not yet
      changed) is found through `Describe` after one fetch;
    - a shard without a quorum for 3 s (six probes) is tried until it
      answers, and with every node down the request fails at its
      timeout;
    - a scan over a split the client had not heard of returns every row
      in order; a transaction reads and commits across one, and another
      commits after a split parted the keys it had read; a batch read
      whose second shard left the map under it is read key by key.
  - Found by the transaction test and fixed for both kinds of client: a
    multi-key transactional request whose keys a split had parted was
    sent again and again, without a pause, until the client's timeout
    ran out, and only then key by key. One commit with a 20 s timeout
    took 40 s. `routed()` now gives the batch up on the first reply that
    leaves its routing key where it was. `tests/txn.rs` requires the same
    commit to take under 10 s; the whole test, cluster start included,
    took 0.7 to 2.8 s in ten runs.
  - Not yet: data requests carry no epoch, so a server still judges a
    request by its own bounds alone and cannot tell a client its map is
    old before the map misroutes a key. No Jepsen run uses a client of
    the meta group.
- **Addresses are a convention, not a lookup.** Node `n` has a base
  `host:port`; its replica of shard `s` listens on `port + s`. That is how
  every replica can name the new shard's addresses when it applies a split
  without asking anyone. Leave a port gap above each base, and put bases
  below the OS's ephemeral port range (macOS 49152 and up, Linux 32768
  and up). Otherwise an outgoing peer connection can take a port reserved
  for a future shard, and that shard's server fails to bind. The tests
  first hit this when two clusters ran in one process.
- **Split protocol as designed, steps 1 and 2.** On apply, each replica
  flushes, hard-links into `shard-<id>.tmp/db`, writes both MANIFESTs,
  resets the child's applied marker to 1, gives the child's Raft log a
  snapshot at index 1 and renames the directory; the hosting node then
  starts a server for it. Idempotent and crash-safe: the parent's bounds
  say whether the engine split ran, a half-built `.tmp` is discarded, and
  a child directory that exists is only announced again.
- **The child's index-1 snapshot is a placeholder.** The initial state of
  the new group is identical on every replica by construction (the same
  hard-linked files), so there is nothing to ship. A replica that joins
  the child group empty (it was down for the split and later took the
  parent's snapshot, which carries the children list and creates the child
  directory empty) asks for index 1, the leader finds it compacted, and the
  server replaces the placeholder with a real dump of its engine at that
  moment before sending. Snapshots carry the shard's bounds, so the
  rebuilt engine is bounded correctly.
- **Raft frames carry the shard id** and a server drops frames for another
  shard, so a misconfigured address cannot feed one group's log into
  another's (found the hard way when two test nodes got adjacent base
  ports).
- **Membership changes go over the wire.** `ConfChange{kind, node, addr}`
  is a client request answered by the shard's leader, which refuses a
  second change while one is uncommitted, and refuses any change until it
  has applied its own term's no-op (Raft's rule that a new leader commits
  an entry of its term first; here a change takes effect when applied).
  Both refusals say "in progress", which the admin retries. The log entry
  carries the new
  member's base address, so every replica learns how to reach it at the
  same log position. Member addresses are persisted per shard
  (`\x00\x00rkv/nodes`) and win over `--peer` on restart, and the
  transport's peer table is dynamic (`Peers::set`/`remove`).
- **Bootstrap membership is in the log.** A founding replica of shard 0
  writes the `--peer` set into its fresh log as committed `AddVoter`
  entries at indices 1..n, term 1. Every founder writes the same entries,
  as etcd does. Without them, the membership lived only in each founder's
  initial state. A node that joined and caught up by replaying the log
  from index 1 saw only the later changes, and believed itself the only
  voter.
  - The rebalance test caught this first. A forced snapshot on adding a
    node fixed that case, but not a node that was already caught up.
  - The real-process CLI smoke caught that second case: node 4 listed in
    the founders' `--peer` and started with `--join` reported
    `voters [4]` while its peers reported `[2, 3, 4]`.
  - The smoke now checks that every replica of a shard agrees on its
    voters.
- **Join mode.** `rkv server --join` on a fresh directory starts shard 0
  with an empty configuration: it never campaigns and waits to be added.
  The founders' `--peer` lists must match the `rkv init-map` node list.
  A later node lists everyone, joins, and is added with `rkv add-node`.
  The same rule applies to any shard other than 0 that has no Raft log
  yet, such as an empty child replica waiting for its first snapshot.
- **Children record their founding members.** A split records the parent
  group's members at that log position, and only those nodes host the
  child. A node that joins the parent later sees the child in a snapshot's
  children list but does not create a replica of it. Before this rule, a
  moved-in replica of shard 1 also grew a phantom replica of shard 2,
  which configured itself with every node in the cluster. The restart
  check in the rebalance test caught it.
- **Placement driver outside the cluster.** `Admin` (and `rkv add-node`,
  `status`, `move-replica`, `rebalance`, `split-large`, `merge`) runs each
  operation as a sequence of ordinary requests. Every step is idempotent
  or checks state first, so a crashed run is resumed by running it again.
  A replica move:
  1. hosts an empty replica on the destination (`HostShard`, via that
     node's shard-0 port);
  2. adds it as a learner;
  3. waits until the leader's progress for it reaches the commit index;
  4. promotes it;
  5. transfers leadership off the source if the source leads;
  6. removes the source;
  7. sends it `Retire`.

  A retired replica stops answering, and its node renames the directory
  aside and deletes it. `rebalance` repeats moves from the most to the
  least loaded node until replica counts are within one.
  `rkv rebalance --watch N` is the automatic mode. Every N seconds it
  splits shards over `--max-bytes`, merges one adjacent pair under
  `--min-bytes` combined, and rebalances. It refuses a minimum above half
  the maximum, so a merge cannot immediately re-split.
- **The admin reads ranges only from a caught-up leader.** A replica's
  `Status` reports `is_leader` only once that leader has applied the first
  entry of its own term, the same condition it needs before it admits a
  write. A leader elected a moment ago can have committed entries it has
  not applied, such as a split an earlier leader acknowledged; its status
  would show the range from before them. `Admin::leader` waits until some
  replica reports `is_leader`, so for a moment after an election it finds
  none and waits (or, past its timeout, fails with "no leader"). The
  `leader` field (the Raft leader's id) is unchanged, and `rkv status`
  prints only that field, so its output does not change.
  - The failure this prevents was inferred, not traced. Before the rule,
    one run in about 68 of the meta-group admin's merge-rounds test (a
    test of the meta-group admin's PR, two admins resuming one pending
    merge; counts from that PR's development runs, not committed), under
    a load average of 12 from other work, ended with the map recording a
    merge while shard 0 served only its pre-merge range. Both runners had
    returned `Ok`. The likely order of events: a leader elected just after
    the split reported the pre-split range, `Admin::merge` read the left
    shard's end as the right shard's and took the merge as done, and
    retired the right shard's followers. After the rule, 0 of 61 runs
    failed, which shows nothing either way: at 1 in 68, 0 of 61 happens
    about 41% of the time with no fix at all.
  - `tests/leader_status.rs` shows the rule holds, deterministically. A
    failpoint (`ServerHandle::hold_apply`, chaos only, in-process) stops
    one follower applying while a split commits and while it wins a
    leadership transfer. While held, that node is the Raft leader with the
    pre-split range, its `Status` says not leader, no replica says leader,
    and a file-based `Admin::merge` of the split's halves fails with "no
    leader" and changes nothing. Released, it reports `is_leader` with the
    post-split range, and the merge runs. The test does not show that this
    window caused the failure above.
- **Split by size.** A replica's status reports the engine's approximate
  size (tables plus memtables) and an approximate middle key: the median
  of the live SSTables' smallest keys, or the median of a bounded scan
  when there are too few files. Reserved keys are excluded, so the split
  key is always a user key.
- **Merge copies rows; it does not hard-link.** The design below links the
  right engine's files into the left directory. That needs both groups on
  the same replica set and an engine-level "adopt these files" operation.
  After a rebalance the replica sets differ, so the built protocol copies
  through the left shard's log instead:
  0. The admin checks both leaders' actual ranges against its map before
     touching anything. A stale map fails here instead of wedging a
     shard.
  1. `Freeze{into}` on the right shard. From that log position the right
     shard answers every read and write with `Frozen{into}`, and refuses
     writes at apply time too, so a write that raced the freeze into the
     log is refused rather than silently lost.
  2. `MergeBegin{right, end}` on the left shard. It widens its bounds and
     **purges the absorbed range**, then answers requests for that range
     with `Timeout` until the copy is done: at admission, and again when
     serving a read admitted earlier. Until Dec 20 only admission did. A
     read admitted before a split, and served after the split and a
     `MergeBegin`, passed the serve-time bounds check (the widened bounds
     hold the key again) and read the purged range: "absent", or a scan
     cut short. `jepsen --meta` found it on main's CI, and
     `a_held_read_served_during_a_merge_waits_for_the_absorbed_rows`
     reproduces it every time. The purge is needed because
     the left's tables still hold the right half as it was at split time:
     hard links, and compaction may not have rewritten them yet. Widening
     the bounds makes those rows visible again, so anything the right
     shard deleted since the split would come back. A review caught this,
     and `merge_does_not_resurrect_rows_deleted_after_the_split`
     reproduces it with background compaction off. The merge marker is
     written before the purge and marked ready after it, so a crash in
     between resumes the purge on replay.
  3. The frozen rows are copied in key-ordered pages with `Export` (a
     linearizable scan that only a frozen shard answers) and fed to the
     left shard's log as `Ingest` commands. `Ingest` takes only keys of
     the absorbed range. Until Dec 17 it also refused every key holding
     the transaction separator, which includes a transaction's own data,
     lock and write rows. So a merge whose right shard held transactional
     rows failed ("ingest key outside the merged range") and left that
     shard frozen. It now takes a well-formed transactional row
     (`txn::is_row`, read from the end, since a user key may end in a zero
     byte) and range-checks its raw key like any other. Locks and
     half-committed transactions move with their rows, and readers finish
     them on the merged shard. Tests:
     `a_merge_keeps_the_right_shards_transactional_rows`,
     `a_merge_while_transfers_run_keeps_the_total`,
     `ingest_takes_a_transactions_rows_of_the_merged_range_only` and
     `a_merge_at_a_boundary_ending_in_a_zero_byte` in `tests/txn.rs`.
  4. `MergeEnd` on the left shard starts serving the merged range.
  5. The right group is retired.

  Every step is idempotent. A re-run resumes an interrupted merge, and an
  admin with the pre-merge map recognises a finished one from the left
  leader's state. Merge cost is proportional to the right shard's size,
  which is fine for the small shards that merging targets. The test merges
  while a writer hammers both halves. Every acknowledged write must be read
  back afterwards, either as itself or as a later write whose
  acknowledgement was lost.
- **Shard ids are never reused.** The map records the highest id it has
  handed out (`next_id`). A retired shard's id therefore cannot come back,
  so a stale admin or client cannot confuse the two shards.
- **`Retire` refuses the leader of a live group.** A move transfers
  leadership off the source before retiring it, and a merged shard is
  frozen, so a refusal can only mean a stale map is pointing at the wrong
  replica.
- **Clients survive a merged-away shard.** A client whose map still names
  the retired right shard finds no replica that answers. It asks the left
  neighbour to describe itself (`Describe`), learns the wider range, and
  drops the absorbed shard from its map. Learning something counts as
  progress: the routing deadline is extended, up to a bound. Otherwise the
  dead shard's full per-request timeout would use up the whole deadline
  before the refresh could help.
- Not built: epochs on data requests. The admin, the CLI and
  `ShardedClient::connect` use the meta group (above). They would not be
  a safety fix: every replica checks a request's keys against its
  replicated bounds, and the range a merge is still absorbing, at
  admission and again when serving a read (PR 125; the absorbing range at
  serve time since Dec 20).
  A measurement of what a stale descriptor still costs a client
  (`results/2026-12-19-stale-descriptor/`) found one case, a lagging
  split parent naming a merged-away child, fixed in the client without a
  wire change (above). Not fixed: a lagging replica that is not the
  split's parent describes only its own narrower range, which opens a
  hole in the client's map. While it lags, requests for the hole fail
  loudly after the timeout ("key not covered by the shard map", or a
  timed-out scan; 15 of 15 rounds in the same results folder). None
  returned a short scan. A scan whose cursor lands in a hole asks the
  shards to its left, follows a reply that fills the hole, and fails if
  none does: `tests/fake_shards.rs` drives both against fake shards. (Cross-shard
  transactions, listed here before, are built: `docs/txn-2pc.md`.)
- **A replica that missed a split is founded on request.** A node down
  for a split of shard P got the child only by applying the split from
  P's log or taking P's snapshot. Once P was merged away nobody could send
  either, and the child ran on two of its three voters for good (Jepsen
  `--meta`, CI job 154629374707). Built Dec 18; tests in
  `tests/found_replica.rs`, `tests/found_replica_quorum.rs`,
  `tests/split_child_after_parent_merged.rs`, and Raft and node unit
  tests.
  - Trigger: Raft frames cannot be it. Replica `s` listens on `base + s`,
    so a frame for a shard the node does not host is refused by TCP. A
    caught-up leader instead sends `FoundReplica{shard, term}` to the
    admin port (shard 0's) of any voter that has acknowledged nothing in
    two probes 100 ticks apart.
  - Guard: the shard's own term and voter set, not a map epoch. A data
    node holds no map, and a map's replica list is written after the
    group's membership change. The node asks the shard's replicas on the
    other nodes it knows, and every member their descriptors name (a
    move's destination is not in its start-up list, and the move makes it
    leader), for `Status`. It refuses if any replica, leader or not,
    reports a term above the request's. Otherwise it needs a caught-up,
    unfrozen leader at exactly the request's term that lists it as a
    voter, confirmed by a majority of that leader's voters (the leader
    included, the asking node excluded: it has no replica to count), each
    reporting that leader, that term, the asker as a voter, and no
    freeze. In a group of three the asker needs both other voters. Each
    refusal (tombstone, merged away, frozen, leaderless, later term, no
    quorum, not a voter) answers its reason.
  - Tombstones: a replica's retire writes `<node dir>/tombstone-<shard>`
    with the highest term the replica saw, synced (file and directory)
    before the retire is acknowledged or announced to the node. A node
    with a tombstone never founds that shard. Only `FoundReplica` is
    gated: an admin join or move through a committed conf change
    (`HostShard`, learner, voter) still brings a replica back, including
    to a node that once hosted the shard (`a_replica_moves_back_...`).
    Restarts and `clear_retired` leave tombstones alone.
  - Re-adding a shard to a node with its tombstone. The admin creates
    the replica before any membership change: `HostShard` on the
    destination (`src/replicated/admin.rs:217`), a wait until it answers
    `Status` (218-220), then the learner (221); it promotes only a
    caught-up learner (250-261). A destination that is down fails the
    first step with nothing committed, and running the move again (what
    `resume` does, `src/replicated/meta_admin.rs:239`) finishes it once
    the node is back (`a_re_add_to_a_tombstoned_node_that_is_down_...`).
    So the admin path never leaves a member without a replica, and the
    tombstone is never cleared: a shard-id key cannot tell a later join
    from the retired replica, and clearing it would reopen `FoundReplica`
    for a node that once voted, for no case that needs it.
  - A replica moved back replays the group's log from its start, its own
    old removal included, often from 256-entry batches whose commit is
    clamped below the entry that adds it again. Applying its own removal
    only marks it; after each apply batch it retires if it has applied up
    to the highest commit any leader reported and no later entry adds the
    node (`a_replica_moves_back_across_a_long_log`, 600 entries between
    the moves; at d4cf68f, which checked only its own committed entries,
    it retired itself and every rerun of the move did the same). A
    removed replica that hears its removal committed still retires, also
    when it was down before applying it (`a_removed_replica_retires_...`,
    `a_replica_down_before_applying_its_removal_...`). Usually it never
    hears it, because a leader drops a removed voter as soon as it
    applies the removal; the admin's `Retire` retires it, as before, and
    one down at that moment keeps its directory (Missed `Retire`, below).
  - The amnesia case (verifier, PR 155). The first version founded on
    the word of one caught-up leader at the request's term. Schedule:
    nodes 1-3 host shard 1; node 3 stops; node 1 leads at term 3 and is
    then cut off from 2, 3 and 4; node 3 returns and votes node 2 in at
    term 4; node 3's replica is moved to node 4 and retired; node 1 can
    reach node 3 again. Node 1, not yet stepped down, still answered
    `Status` as leader at term 3 with voters [1, 2, 3]; node 3 founded an
    empty replica on that word, node 1 sent it a snapshot, and {1, 3} was
    a quorum of node 1's stale configuration: two leaders, diverging
    values, a stale read. With check-quorum off on node 1 this is
    deterministic (`a_deposed_leader_cannot_found_...`); at production
    settings a log-sync stall of node 1 spanning the move opens it (the
    ignored `stress_a_stalled_deposed_leader_...`, run by hand: 30 runs,
    stall 4.3-5.3 s, the request node 1's probe would send sent by hand
    the moment node 1 answers as leader again). At 682dd2f: founded 30,
    two leaders acknowledging the same key 28, diverged 28, stale read
    28. With the fix: 0 of each, every request refused for the
    tombstone; with the tombstone check switched off, still 0, every
    request refused for the later term node 2 reports. Without the hand
    request node 1's own probe never landed in the window (0 of 30
    founded at 682dd2f); the verifier's 30 production-stall runs founded
    twice, one orphan after node 1 stepped down and one with two leaders. The root is amnesia:
    node 3's replica had voted at term 4, then came back empty and had
    forgotten that promise, with a term floor the stale leader set low.
    The tombstone closes the retire case outright. The group check
    closes the rest: the voters that elected any later leader are a
    majority of a configuration, and a majority of the stale leader's
    voters other than the asker meets that majority in at least one node
    even if the asker's own forgotten vote was in it, so some answer
    shows the later term (or the quorum is short) and the node refuses.
  - Term floor: the highest term any answering replica reported. Since a
    later term refuses, that is the request's term; it is computed from
    the answers so that the floor never rests on the requester alone.
  - Bootstrap: an empty `shard-<id>` in join mode, no log and no voters,
    whose log starts at the confirming leader's term, so no earlier
    leader can feed it. The leader finds index 1 compacted and sends a
    real snapshot. A parent that applies the split later finds the child
    directory and only trims its own bounds; one lock covers the check
    and creation on both paths.
  - Voting: a replica with no configuration refuses votes and pre-votes
    and never campaigns. Refusing is always safe, while an empty voter
    that once acknowledged entries and lost them could elect a leader
    without them. The cost: it cannot help elect until its snapshot
    arrives.
  - Gaps. `Status` is not a linearizable read, and the majority of
    answers is a point-in-time check: each answer is the replica's
    durable term at the moment it answered, not at one instant for all.
    Why that suffices for a replica the node never hosted: it never
    voted, so it forgot nothing; it refuses votes until a leader at or
    above its floor configures it; and a later leader's majority then
    excludes it or holds its durable vote, so a stale leader cannot reach
    a quorum through it. What remains is a lost tombstone: a node whose
    disk was wiped after voting forgets both the vote and the tombstone.
    The group check still refuses whenever a later term has reached any
    voter it hears from, but in an asynchronous network an election
    whose vote requests are delayed past the wiped node's restart and
    its whole confirmation round could still complete after the voters
    answered; nothing short of a read-index round per voter (or a
    replica id in the vote, as CockroachDB keeps) closes that. A refused
    request costs liveness: the child runs on its other voters until the
    asker can hear a majority. No check against the meta group's map
    epoch. The tombstone is keyed on the shard id alone, not on a
    replica id or generation: a node never founds a shard it once
    retired, even after a later conf change re-adds it (it then takes
    the replica only through admin `HostShard`). Untested: a `Status`
    answer or a descriptor for another shard is ignored (`s.shard ==
    shard`); each shard has its own port, so only a misassigned port
    could produce one. Also untested: the probe's call site wiring.
    `may_probe` and `silent_voters` are unit-tested, but passing the
    caught-up, retired or shard argument wrongly, the voter list as the
    previous probe's silent list, or every match index as 0 survives
    every test. Each only changes which voters are asked and when; the
    asked node's own checks (tombstone, later term, majority) decide.
- Known gaps:
  - **Zombie replica after a move.** A founding member of a child that was
    later moved off it, and then rebuilds the parent from a snapshot,
    recreates an empty, non-voting replica of the child. It waits in join
    mode and never campaigns, but it holds a port and a directory until
    removed by hand.
  - **Missed `Retire`.** A replica that was down when a merge retired its
    group keeps its directory until someone retires it: frozen if it saw
    the freeze, a stale member that never wins an election if not. It
    answers only `Frozen` or `NotLeader`, so clients route around it, and
    it does not stand in the way of the children split off before the
    merge (founding, above).

What exists: `Db::split(at, new_dir)` blocks writers, flushes, hard-links
every live SSTable into `new_dir`, writes a MANIFEST there with bounds
`[at, end)` and updates its own to `[start, at)`. Reads and scans clip to
the bounds, writes outside them are refused with `InvalidArgument`, and the
compactor drops the other side's keys. Files that still straddle the bounds
are scheduled for rewrite even when no level is over size (lowest level
first; a bottom-level file is rewritten in place), so the shared blocks are
released without waiting for organic compaction: in the test, 47 KB of
linked tables became 23 KB + 24 KB after one `compact_all` per side.

A file straddles by the keys the bounds apply to. The replicated layer
keeps its own records in each shard's engine under a reserved prefix
(`Options::bounds_exempt_prefix`), which sorts below every shard's start
but the first's and which compaction keeps. A file's entry in the manifest
therefore records the first and last key outside that prefix (`plain`), and
`straddles()` reads those. Until Dec 8 it read the file's smallest and
largest key, so in every shard but the leftmost a file holding one reserved
record straddled forever: the shard rewrote its tables without rest, one
table and one manifest per turn (`docs/tpcc.md`, "The split shards'
endless compaction"). A manifest written before the field exists reads as
"not known" and such a file straddles by its whole range, as before, until
a compaction rewrites it.

A **shard** is a half-open user-key range `[start, end)` served by one Raft
group of three (or five) replicas. Every replica of a shard runs one engine
instance in its own directory. The whole key space is covered by a sorted,
non-overlapping list of shards: the **shard map**.

## Shard map

```
ShardMap { epoch: u64, shards: Vec<ShardDesc> }
ShardDesc { id: u64, start: Vec<u8>, end: Vec<u8>, replicas: Vec<(NodeId, Addr)>, leader_hint: Option<NodeId>, epoch: u64 }
```

Stored in a dedicated Raft group (the **meta group**) whose state machine
is a tiny engine with keys `shard/<id>` and `nodes/<id>`. Clients cache the
map; a request to a node that no longer owns the key gets `WrongShard{epoch,
new_desc}` and refreshes. Every data request carries the shard id and the
client's epoch; a stale epoch is rejected before it touches the engine.

## Split

Trigger: a shard exceeds `split_size` (default 256 MiB on disk) or
`split_ops` per second; the split key is the engine's approximate median
(the smallest key of the middle file of the largest level, no scan needed).

Protocol, all through the shard's own Raft log so every replica does the
same thing at the same log position:

1. Leader proposes `Split{at: K, new_id}`.
2. On apply, each replica (a) flushes the memtable, (b) hard-links every
   live SSTable into the new shard's directory, (c) writes two MANIFESTs,
   each with the same files but `bounds = [start, K)` and `bounds = [K,
   end)`, (d) opens the new engine, (e) starts a new Raft group for the new
   shard with the same replica set, initial log empty, term 1.
3. Leader writes both descriptors to the meta group with `epoch + 1`.

No data moves. Reads and compactions in each engine respect `bounds`:
`Version::overlapping` and point lookups clip to the bounds, and the
compactor drops keys outside them, so the shared files are rewritten apart
over time. The engine needs one addition for this: a `bounds` field in the
MANIFEST and a bounds check in compaction output. Hard links mean each
directory unlinks its own name; the shared blocks go away when the last
directory stops referencing them.

## Merge

(Original design; the built protocol copies rows instead, see above.)
Adjacent shards with the same replica set and combined size under
`merge_size` (default 64 MiB). Leader of the left shard proposes
`PrepareMerge` on the right shard (which stops accepting writes and reports
its final applied index), then `CommitMerge{right_id, right_files}` on the
left shard. On apply: hard-link the right engine's files into the left
directory, write a MANIFEST with the union of files and `bounds = [left.start,
right.end)`, tear down the right Raft group, update the meta group. A
crash between prepare and commit leaves the right shard frozen; the left
leader retries on recovery.

## Rebalancing

(Built as an external `Admin` rather than a task on a meta leader, see
above; one move at a time.) A placement driver (one goroutine-like task on the meta leader) scores
nodes by shard count and bytes, and moves one shard at a time: add the
destination as a learner, wait for catch-up, promote to voter, remove the
source, transfer leadership if the source led. Rate-limited to one move per
node at a time so that the 10-node aggregate write target is not eaten by
rebalancing traffic.

## Client sessions across splits and merges

Writes carry a session number (see `docs/raft.md`). A `ShardedClient`
uses one session for all shards, so a write retried on a different shard
keeps its number. A split's child inherits the parent's session rows with
the hard-linked tables. A merge exports the frozen right shard's rows
(`Export` of the session range, served without the bounds clip by
`Db::scan_exempt`) and ingests them into the left shard as `SessionMax`,
which only raises a number.

## Client library

`Cluster::connect(meta_addrs)` fetches the map and exposes `put`, `get`,
`delete`, `scan(start, end)`. A scan fans out to every shard in the range in
order and stitches results. Batched writes that span shards are not atomic
until MVCC's two-phase commit (Q3); until then a multi-shard batch is
rejected with `CrossShardWrite`.

## Targets (Mar to May)

Ten nodes, 5M writes/s aggregate (about 500k per node, which is the single-
node Q1 target), split and merge under load with no failed requests beyond
the `WrongShard` retry.

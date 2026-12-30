# storage-engine

LSM-tree key-value and time-series storage engine in Rust. Design in
DESIGN.md; results methodology in DESIGN.md section 9.

## Commands

```bash
cargo build --release                      # engine + ycsb driver (no RocksDB)
cargo test                                 # unit + integration + crash-recovery + raft sim + 3-node cluster
cargo test --release -- --ignored          # slow: 2,500-seed raft sweep (~2 min on an M4), long randomized test
cargo test --test cluster                  # the TCP cluster tests alone (parallel is safe: port 0 / tests/common registry)
python3 -I scripts/check_readme_numbers.py # every README number generated, code, or mapped to committed data (scripts/readme_numbers.json); CI runs it
scripts/evidence.sh                        # ~2 min: failover x10, jepsen 12 s, tickload 200k -> results/evidence/summary.json (README cites it)
cargo test --test sharded                  # 3 nodes, online split, stale clients, restart, snapshot bootstrap
cargo test --test sql                      # SQL subset incl. randomized differential test
cargo run --release --bin sql -- --dir /tmp/sqldb -e "SHOW TABLES"   # SQL CLI (-e, stdin, or interactive)
cargo run --release --bin rkv -- init-map --node 1=127.0.0.1:7100 --node 2=127.0.0.1:7200 --node 3=127.0.0.1:7300 --out shards.json
cargo run --release --bin rkv -- split --map shards.json m    # split the shard owning "m" at "m"
cargo test --test txn                      # cross-shard 2PC: transfer invariant, dead-client recovery (docs/txn-2pc.md)
cargo test --test rebalance                # node join, replica moves, rebalance, split by size, merge under writes
cargo test --test meta_client              # ShardedClient::connect: map fetched from the meta group, refetched when stale
scripts/rkv-smoke.sh target/release/rkv    # real processes: 3 founders + 1 joiner through the admin CLI (also in CI)
cargo run --release --bin rkv -- add-node|status|move-replica|rebalance [--watch N]|split-large|merge --map shards.json ...   # placement driver
cargo run --release --bin rkv -- meta-server --id 1 --dir m1 --peer 1=127.0.0.1:7900 --peer 2=... --peer 3=...   # one meta-group replica (holds the map)
cargo run --release --bin rkv -- init-map|split|add-node|status|rebalance|merge|show-map|get --meta HOST:PORT,... ...   # same commands, map in the meta group (CAS); `resume --meta` finishes a pending change
cargo run --release --bin rkv -- --help    # replicated KV node / client CLI
cargo run --release --bin jepsen -- --duration 30   # real-process fault injection + linearizability check -> results/jepsen/
cargo run --release --bin jepsen -- --txn --duration 60   # cross-shard transfers + snapshot-isolation check (src/si_check.rs)
cargo run --release --bin jepsen -- --meta --nemesis split,admin-kill,admin-race,resume-race,kill,pause,partition,stall --duration 60   # map in the meta group, rkv --meta admins killed/raced/resumed, map checks (src/map_check.rs); ports 11900+ and 12000+
scripts/meta-negative-control.sh 30 /tmp/meta-nc           # RKV_BREAK=map-cas-overwrites must fail a map check; the same seed unbroken must pass
cargo run --release --bin tickload -- --rows 100000000 --symbols 64 --compression lz4 --source ~/Projects/exchange-engine/data/lobster/AMZN_2012-06-21_34200000_57600000_message_10.csv   # tick ingest (slot only)
cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings
cargo build --release --features rocksdb-bench   # also compiles RocksDB (~5-10 min first time)
cargo run --release --features rocksdb-bench --bin ycsb -- --help
scripts/bench.sh                           # full YCSB A-F x {lsm, rocksdb} x 3 runs -> results/<date>/ + README table
```

No deploy step; this is a library plus binaries (`ycsb`, `rkv`, `jepsen`, `tickload`, `sql`).

## Architecture (five lines)

- `src/db.rs` owns the write path (group-commit queue -> leader takes the writer mutex -> one WAL write for the group -> memtable inserts -> rotate) and the read path (memtables -> L0 files -> binary search per deeper level).
- `src/memtable.rs` is an arena skiplist: single writer, lock-free readers (acquire/release on next pointers).
- `src/wal.rs` is checksummed append-only records; `src/sstable/` is writer/reader with 4 KiB blocks, restart points, a table-level Bloom filter, and an in-memory index block.
- `src/version.rs` is the MANIFEST (JSON, replaced atomically) plus the live file set per level; `src/compaction.rs` picks by score and merges with a k-way heap.
- `src/bin/ycsb.rs` implements YCSB A-F behind a `KvStore` trait for both this engine and RocksDB (feature `rocksdb-bench`).
- `src/raft/` is the consensus core (pure state machine, `Ready`/`advance`), `FileStorage` the durable log, `codec.rs` the wire format; `src/replicated/` is the TCP server (one thread owns core + log + engine), client and request codec. `tests/raft_sim.rs` + `src/linearizability.rs` are the fault-injection simulator (`src/zone_check.rs` is a second, search-free register checker that `jepsen` runs beside the search); `tests/cluster.rs` runs three real nodes.
- SQL: `src/sql/` = `value.rs` (order-preserving key + tuple encodings), `catalog.rs` (`c/t/`, `c/i/`, `c/next`; rows `t/<id>/pk`, index `i/<id>/cols/pk`), `lexer.rs` + `parser.rs` (recursive descent), `exec.rs` (planner + Volcano operators), `mod.rs` (`Session`, one txn per statement unless `BEGIN`). Design and deviations in `docs/sql.md`.
- Sharding: `replicated/node.rs` hosts one `Server` per shard (`<dir>/shard-<id>`, port `base + id`); `replicated/shard.rs` is the admin-owned `ShardMap`; `Op::Split` is applied by every replica (hard-link split, child log seeded with a placeholder snapshot at index 1); `ShardedClient` routes by key and follows `WrongShard`, and asks the left neighbour (`Describe`) when a shard was merged away. `replicated/admin.rs` is the placement driver (conf changes over the wire, `move_replica`, `rebalance`, `split_large`, copy-based `merge`, `tick`). `tests/sharded.rs`, `tests/rebalance.rs`.

## Gotchas

- Internal key = user_key || 7-byte big-endian seq || 1-byte kind; sorted user-key asc then seq desc. Everything that compares keys must use `internal_cmp`, never raw bytes.
- `fsync` on macOS does not flush the disk cache; `SyncPolicy::Always` uses `F_FULLFSYNC`. Benchmarks run `SyncPolicy::Never` for both engines (RocksDB's default `sync=false`).
- Tests use `tempfile::tempdir()`; never point a test at `bench-data/`.
- CI (`.github/workflows/ci.yml`): a branch push runs lint, the Linux tests and rkv-sidecar; macOS tests run only on pull_request events and on pushes to main or tags. A PR merges when its pull_request run at the exact head is fully green (macOS included) and its push run is green. Superseded runs of a branch or PR are cancelled; main's never are.
- The RocksDB feature is off in CI on purpose. Run benchmarks locally only, and commit `results/*.json`, never the data directories.
- The README results table is generated by `scripts/bench.sh`; do not edit the numbers by hand. Any other number added to README.md needs an entry in `scripts/readme_numbers.json` (an `expr` that reads committed files, a `test` naming the unittest that asserts it, or a `why` with a `kind`: date, target, pr, name, definition, or unsourced; a run's setting is sourced or unsourced, not a name; a date or pr `why` holds the whole of it, "Dec 8" not "8"; a bare-number value that is not unsourced names one place, so a number that occurs twice in its passage needs a longer value at each ("0 violations", not "0"); an `expr` reads results, code or scripts, never the README, a doc or a manifest) or CI fails. Unsourced numbers are counted per file and the count must match exactly: `unsourced` in that manifest for the README, and in `scripts/doc_numbers/<name>.json` for each `docs/*.md` (a doc number outside its claims counts as unsourced, unless it is part of a date, PR number, run id or commit hash: `LITERAL_FORMS`). Adding a number to a doc means sourcing it there or raising that count in the same change; sourcing one lowers it. Each doc's manifest also names its `tier`: 1 is a current doc; 2 is a dated working record, which says so under its title (`> Dated working record (written YYYY-MM-DD), not a current claim: ...`) and which the README, tier 1 docs and expressions may not cite. `python3 -I scripts/report.py results/<date>/ycsb.jsonl --readme README.md` regenerates it from saved data without a rerun.
- Server owner-loop rule: persist entries + hard state, `storage.sync()`, then send messages, then apply. Never reorder.
- Reserved engine keys start with `\x00\x00`; the server rejects client keys with that prefix. They are exempt from shard bounds (`Options::bounds_exempt_prefix`) so the applied marker and children list live in every shard.
- Shard ports: node base `host:port` serves shard `s` on `port + s`; a cluster needs a port gap above each base, placed below the ephemeral range (macOS 49152+, Linux 32768+) or an outgoing connection can steal a future shard's port. `tests/common/mod.rs::free_bases` allocates in 20000-32000 with a process-wide registry. Raft frames carry the shard id and mismatches are dropped.
- Splits, moves and merges are admin-initiated (`rkv split|rebalance|merge --map`, or `rebalance --watch`); the map file is the shard-id authority. With `--meta` the map lives in the meta Raft group instead (`META_SHARD`, `replicated/meta.rs`, `replicated/meta_admin.rs`, `tests/meta.rs`, `tests/meta_admin.rs`): every change is a CAS, and a structural change is claimed as `pending` in the map before it touches the cluster. `ShardedClient::connect` fetches the map from it, and again on a `WrongShard`, a `Frozen` or a shard silent for `probe`; it adopts only a higher epoch and still applies the reply's descriptor on top (a pending split's map has the old ranges). `ShardedClient::new` (a map file) never fetches. Data requests carry no epoch yet. `tests/meta_client.rs`.
- Bootstrap membership is in the Raft log: founders of a fresh shard-0 log write identical committed `AddVoter` entries 1..n at term 1 (`bootstrap_log`), so any replica replaying from index 1 rebuilds the right conf. A joiner starts with an empty conf; so does a shard other than 0 with no `raft/raft.log`, which waits for its leader's snapshot. Children record their founding members; only those nodes host them.
- Client sessions (exactly-once writes): rows `\x00\x00rkv/s/<id>` in every shard, in snapshots, copied left by merge. `Db::scan` clips to the shard bounds, so it never sees reserved keys on a shard that does not start at ""; use `Db::scan_exempt` for reserved ranges.
- Cross-shard transactions (`replicated/txn.rs`): rows `k | 00 00 | d/l/w | ~ts` sort right after `k`, so they route, split and merge with it; any key containing `00 00` is refused (plain or transactional). The TSO is the reserved row `\x00\x00rkv/tso` in shard 0; the leader stamps `now_ms` into the `Tso` entry so apply stays deterministic. The commit point is the primary's `Commit` entry.
- A new leader answers writes with `Timeout` (client retries) until it has applied its own no-op (`RawNode::leader_caught_up`): admission reads applied state (bounds, freeze, merge), which can lag what an earlier leader committed. It refuses membership changes until then too ("... in progress", which the admin retries).
- A frozen shard (merge in progress) refuses writes at apply time, not only at admission; keep it that way or acknowledged writes can be lost in a merge.
- The machine is shared with other benchmarking sessions: run long tests (`--ignored`, sweeps) only in an agreed slot, always under `timeout`, and record `uptime` with every measurement.

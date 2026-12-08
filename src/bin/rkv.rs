//! `rkv`: run a replicated key-value node, or talk to a group.
//!
//! ```text
//! rkv server --id 1 --dir ./n1 --peer 1=127.0.0.1:7100 --peer 2=127.0.0.1:7200 --peer 3=127.0.0.1:7300
//! rkv put  --addr 127.0.0.1:7100,127.0.0.1:7200 key value
//! rkv get  --addr 127.0.0.1:7100 key
//! rkv del  --addr 127.0.0.1:7100 key
//! rkv scan --addr 127.0.0.1:7100 --start a --end z --limit 100
//!
//! # sharded: a node hosts one server per shard on base_port + shard id
//! rkv init-map --node 1=127.0.0.1:7100 --node 2=127.0.0.1:7200 --node 3=127.0.0.1:7300 --out shards.json
//! rkv split --map shards.json m          # [,m) stays shard 0, [m,) becomes shard 1
//! rkv get   --map shards.json key        # routed by key, map refreshed on WrongShard
//!
//! # membership and placement (the map file is the admin's state)
//! rkv server --id 4 --dir ./n4 --join --peer 1=... --peer 4=127.0.0.1:7400
//! rkv add-node  --map shards.json 4=127.0.0.1:7400
//! rkv status    --map shards.json        # every replica's view of its group
//! rkv rebalance --map shards.json        # move replicas until counts are even
//! rkv split-large --map shards.json --max-bytes 67108864
//! rkv merge     --map shards.json 0      # fold shard 0's right neighbour into it
//! rkv rebalance --map shards.json --watch 10 --max-bytes 67108864 --min-bytes 8388608
//! ```
//!
//! `--peer` addresses are node bases: shard 0 listens exactly there, so an
//! unsharded deployment is unchanged. Leave a gap of ports above each base
//! for the shards a node may come to host.

use clap::{Parser, Subcommand};
use lsm::replicated::{Admin, Client, Node, NodeConfig, ShardMap, ShardedClient};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

/// Where a client command sends its request: fixed addresses of one group,
/// or a shard map file that routes by key.
enum Target {
    Addrs(Client),
    Map(PathBuf, ShardedClient),
}

impl Target {
    fn open(addr: Vec<String>, map: Option<PathBuf>, cluster: u64) -> Target {
        match map {
            Some(p) => {
                let m = ShardMap::load(&p).unwrap_or_else(|e| panic!("load {}: {e}", p.display()));
                let mut c = ShardedClient::new(m);
                c.cluster = cluster;
                Target::Map(p, c)
            }
            None => {
                assert!(!addr.is_empty(), "give --addr or --map");
                let mut c = Client::new(addr);
                c.cluster = cluster;
                Target::Addrs(c)
            }
        }
    }

    fn put(&mut self, k: &[u8], v: &[u8]) {
        match self {
            Target::Addrs(c) => c.put(k, v).expect("put"),
            Target::Map(_, c) => c.put(k, v).expect("put"),
        }
    }

    fn get(&mut self, k: &[u8]) -> Option<Vec<u8>> {
        match self {
            Target::Addrs(c) => c.get(k).expect("get"),
            Target::Map(_, c) => c.get(k).expect("get"),
        }
    }

    fn delete(&mut self, k: &[u8]) {
        match self {
            Target::Addrs(c) => c.delete(k).expect("delete"),
            Target::Map(_, c) => c.delete(k).expect("delete"),
        }
    }

    fn scan(&mut self, start: &[u8], end: Option<&[u8]>, limit: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
        match self {
            Target::Addrs(c) => c.scan(start, end, limit).expect("scan"),
            Target::Map(_, c) => c.scan(start, end, limit).expect("scan"),
        }
    }

    /// Write back whatever the sharded client learned.
    fn close(self) {
        if let Target::Map(p, c) = self {
            c.map().save(&p).expect("save map");
        }
    }
}

fn parse_nodes(specs: Vec<String>) -> BTreeMap<u64, String> {
    let mut map = BTreeMap::new();
    for p in specs {
        let (i, a) = p.split_once('=').expect("id=host:port");
        map.insert(i.parse::<u64>().expect("node id"), a.to_string());
    }
    map
}

#[derive(Parser)]
#[command(about = "Replicated key-value store on Raft + LSM")]
struct Cli {
    /// Cluster id in hex, the same for every member. A server records it
    /// and refuses peers and checked clients of another cluster; a client
    /// refuses nodes of another cluster. Omitted: unchecked.
    #[arg(long, global = true, value_parser = parse_cluster_id, default_value = "0")]
    cluster_id: u64,
    #[command(subcommand)]
    cmd: Cmd,
}

fn parse_cluster_id(s: &str) -> Result<u64, String> {
    u64::from_str_radix(s.trim_start_matches("0x"), 16).map_err(|e| format!("{s}: {e}"))
}

#[derive(Subcommand)]
enum Cmd {
    /// Run one node.
    Server {
        #[arg(long)]
        id: u64,
        #[arg(long)]
        dir: PathBuf,
        /// `id=host:port`, repeated once per member (this node included).
        #[arg(long = "peer")]
        peers: Vec<String>,
        #[arg(long, default_value_t = 10)]
        tick_ms: u64,
        #[arg(long, default_value_t = 15)]
        election_tick: usize,
        #[arg(long, default_value_t = 10_000)]
        snapshot_threshold: u64,
        /// Skip fsync on the Raft log (tests only; unsafe for durability).
        #[arg(long)]
        no_sync: bool,
        /// Honour fault-injection requests from the jepsen harness.
        #[arg(long)]
        chaos: bool,
        /// Start empty, as a member of no group, and wait to be added
        /// (`rkv add-node` then `rkv rebalance`). Only on a fresh --dir.
        #[arg(long)]
        join: bool,
        /// Keep the most recent this-many MiB of request handling per
        /// shard in `trace.*` files (0: none).
        #[arg(long, default_value_t = 0)]
        trace_mb: u64,
        /// Turn off Raft check-quorum. Test-only, never in production: a
        /// leader cut off from its quorum then keeps leading, and taking
        /// requests it cannot serve, until the partition heals. Reads must
        /// stay linearizable without it (it only bounds how long a cut-off
        /// leader leads), which is what the jepsen learner nemesis checks.
        #[arg(long)]
        no_check_quorum: bool,
    },
    Put {
        #[arg(long, value_delimiter = ',')]
        addr: Vec<String>,
        /// Shard map file (routes by key instead of --addr).
        #[arg(long)]
        map: Option<PathBuf>,
        key: String,
        value: String,
    },
    Get {
        #[arg(long, value_delimiter = ',')]
        addr: Vec<String>,
        #[arg(long)]
        map: Option<PathBuf>,
        key: String,
    },
    Del {
        #[arg(long, value_delimiter = ',')]
        addr: Vec<String>,
        #[arg(long)]
        map: Option<PathBuf>,
        key: String,
    },
    Scan {
        #[arg(long, value_delimiter = ',')]
        addr: Vec<String>,
        #[arg(long)]
        map: Option<PathBuf>,
        #[arg(long, default_value = "")]
        start: String,
        #[arg(long)]
        end: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: u64,
    },
    /// Write a shard map with one shard over the whole key space.
    InitMap {
        /// `id=host:base_port`, repeated once per node.
        #[arg(long = "node")]
        nodes: Vec<String>,
        #[arg(long)]
        out: PathBuf,
    },
    /// Split the shard owning `at` there; the map file is updated.
    Split {
        #[arg(long)]
        map: PathBuf,
        at: String,
    },
    /// Print the shard map.
    ShowMap {
        #[arg(long)]
        map: PathBuf,
    },
    /// Record a new node (started with `server --join`) in the map.
    AddNode {
        #[arg(long)]
        map: PathBuf,
        /// `id=host:base_port`.
        node: String,
    },
    /// Ask every replica of every shard for its view of the group.
    Status {
        #[arg(long)]
        map: PathBuf,
    },
    /// Move one replica of `shard` from node `from` to node `to`.
    MoveReplica {
        #[arg(long)]
        map: PathBuf,
        shard: u64,
        from: u64,
        to: u64,
    },
    /// Move replicas until every node holds within one of every other. With
    /// --watch, run the automatic mode: every N seconds split shards over
    /// --max-bytes, merge one adjacent pair under --min-bytes, rebalance.
    Rebalance {
        #[arg(long)]
        map: PathBuf,
        #[arg(long)]
        watch: Option<u64>,
        #[arg(long, default_value_t = 64 << 20)]
        max_bytes: u64,
        #[arg(long, default_value_t = 8 << 20)]
        min_bytes: u64,
    },
    /// Split every shard whose leader reports more than --max-bytes.
    SplitLarge {
        #[arg(long)]
        map: PathBuf,
        #[arg(long, default_value_t = 64 << 20)]
        max_bytes: u64,
    },
    /// Fold the right neighbour of shard `left` into it.
    Merge {
        #[arg(long)]
        map: PathBuf,
        left: u64,
    },
}

fn admin(map: &std::path::Path, cluster: u64) -> Admin {
    let mut a =
        Admin::new(ShardMap::load(map).unwrap_or_else(|e| panic!("load {}: {e}", map.display())));
    a.cluster = cluster;
    a
}

fn save(a: &Admin, map: &std::path::Path) {
    a.map.save(map).expect("save map");
}

fn show(b: &[u8]) -> String {
    if b.is_empty() {
        "∞".into()
    } else {
        String::from_utf8_lossy(b).into_owned()
    }
}

fn main() {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Server {
            id,
            dir,
            peers,
            tick_ms,
            election_tick,
            snapshot_threshold,
            no_sync,
            chaos,
            join,
            trace_mb,
            no_check_quorum,
        } => {
            // A replica that breaks an invariant on any thread stops whole:
            // a panicked shard thread would otherwise leave the process up
            // with its listeners and peers still running.
            let report = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| {
                report(info);
                std::process::abort();
            }));
            let nodes = parse_nodes(peers);
            assert!(nodes.contains_key(&id), "this node's id must be in --peer");
            let mut cfg = NodeConfig::new(id, dir, nodes);
            cfg.tick = Duration::from_millis(tick_ms);
            cfg.election_tick = election_tick;
            cfg.snapshot_threshold = snapshot_threshold;
            cfg.sync = !no_sync;
            cfg.chaos = chaos;
            cfg.join = join;
            cfg.trace_mb = trace_mb;
            cfg.check_quorum = !no_check_quorum;
            cfg.cluster_id = cli.cluster_id;
            let node = Node::start(cfg).expect("start node");
            eprintln!("rkv node {id} hosting shards {:?}", node.shards());
            loop {
                std::thread::sleep(Duration::from_secs(1));
                for shard in node.shards() {
                    let Some(s) = node.status(shard) else {
                        continue;
                    };
                    eprintln!(
                        "node {id} shard {shard}: term {} leader {:?} applied {} leader={} snapshots taken {} installed {} inbox_kb {} inbox_msgs {} inbox_snaps {} client_queued {} snaps_in {} snap_mb_in {} append_mb_in {}",
                        s.term.load(std::sync::atomic::Ordering::Relaxed),
                        s.leader(),
                        s.applied.load(std::sync::atomic::Ordering::Relaxed),
                        s.is_leader(),
                        s.snapshots_taken.load(std::sync::atomic::Ordering::Relaxed),
                        s.snapshots_installed.load(std::sync::atomic::Ordering::Relaxed),
                        lsm::replicated::transport::INBOX_BYTES.load(std::sync::atomic::Ordering::Relaxed) / 1024,
                        lsm::replicated::transport::INBOX_MSGS.load(std::sync::atomic::Ordering::Relaxed),
                        lsm::replicated::transport::INBOX_SNAPS.load(std::sync::atomic::Ordering::Relaxed),
                        lsm::replicated::transport::CLIENT_QUEUED.load(std::sync::atomic::Ordering::Relaxed),
                        lsm::replicated::transport::SNAPS_IN.load(std::sync::atomic::Ordering::Relaxed),
                        lsm::replicated::transport::SNAP_BYTES_IN.load(std::sync::atomic::Ordering::Relaxed) >> 20,
                        lsm::replicated::transport::APPEND_BYTES_IN.load(std::sync::atomic::Ordering::Relaxed) >> 20
                    );
                }
            }
        }
        Cmd::Put {
            addr,
            map,
            key,
            value,
        } => {
            let mut t = Target::open(addr, map, cli.cluster_id);
            t.put(key.as_bytes(), value.as_bytes());
            t.close();
            println!("OK");
        }
        Cmd::Get { addr, map, key } => {
            let mut t = Target::open(addr, map, cli.cluster_id);
            match t.get(key.as_bytes()) {
                Some(v) => println!("{}", String::from_utf8_lossy(&v)),
                None => println!("(nil)"),
            }
            t.close();
        }
        Cmd::Del { addr, map, key } => {
            let mut t = Target::open(addr, map, cli.cluster_id);
            t.delete(key.as_bytes());
            t.close();
            println!("OK");
        }
        Cmd::Scan {
            addr,
            map,
            start,
            end,
            limit,
        } => {
            let mut t = Target::open(addr, map, cli.cluster_id);
            let kvs = t.scan(
                start.as_bytes(),
                end.as_deref().map(|e| e.as_bytes()),
                limit,
            );
            t.close();
            for (k, v) in kvs {
                println!(
                    "{}\t{}",
                    String::from_utf8_lossy(&k),
                    String::from_utf8_lossy(&v)
                );
            }
        }
        Cmd::InitMap { nodes, out } => {
            let m = ShardMap::single(parse_nodes(nodes));
            m.save(&out).expect("save map");
            println!("wrote {} ({} nodes, 1 shard)", out.display(), m.nodes.len());
        }
        Cmd::Split { map, at } => {
            let m = ShardMap::load(&map).expect("load map");
            let mut c = ShardedClient::new(m);
            c.cluster = cli.cluster_id;
            let id = c.split(at.as_bytes()).expect("split");
            c.map().save(&map).expect("save map");
            println!(
                "shard {id} now serves [{at}, ...); map epoch {}",
                c.map().epoch
            );
        }
        Cmd::ShowMap { map } => {
            let m = ShardMap::load(&map).expect("load map");
            println!("epoch {}", m.epoch);
            for s in &m.shards {
                println!(
                    "shard {}: [{}, {}) replicas {:?} at {:?}",
                    s.id,
                    String::from_utf8_lossy(&s.start),
                    if s.end.is_empty() {
                        "∞".to_string()
                    } else {
                        String::from_utf8_lossy(&s.end).into_owned()
                    },
                    s.replicas,
                    m.shard_addrs(s)
                );
            }
        }
        Cmd::AddNode { map, node } => {
            let mut a = admin(&map, cli.cluster_id);
            let (id, base) = node.split_once('=').expect("id=host:port");
            a.add_node(id.parse().expect("node id"), base);
            save(&a, &map);
            println!("node {id} at {base} added; run `rkv rebalance` to give it replicas");
        }
        Cmd::Status { map } => {
            let a = admin(&map, cli.cluster_id);
            for d in &a.map.shards {
                println!("shard {} [{}, {}):", d.id, show(&d.start), show(&d.end));
                for n in &d.replicas {
                    match a.status(*n, d.id) {
                        Ok(s) => println!(
                            "  node {n}: term {} leader {} applied {} commit {} voters {:?} learners {:?} ~{} B{}{}",
                            s.term,
                            s.leader,
                            s.applied,
                            s.commit,
                            s.voters,
                            s.learners,
                            s.approx_bytes,
                            if s.frozen { " FROZEN" } else { "" },
                            if s.merging { " MERGING" } else { "" },
                        ),
                        Err(e) => println!("  node {n}: unreachable ({e})"),
                    }
                }
            }
        }
        Cmd::MoveReplica {
            map,
            shard,
            from,
            to,
        } => {
            let mut a = admin(&map, cli.cluster_id);
            a.move_replica(shard, from, to).expect("move");
            save(&a, &map);
            println!("shard {shard}: replica moved from node {from} to node {to}");
        }
        Cmd::Rebalance {
            map,
            watch,
            max_bytes,
            min_bytes,
        } => {
            let mut a = admin(&map, cli.cluster_id);
            match watch {
                None => {
                    let moves = a.rebalance().expect("rebalance");
                    save(&a, &map);
                    for m in &moves {
                        println!("shard {}: node {} -> node {}", m.shard, m.from, m.to);
                    }
                    println!(
                        "{} moves; replica counts {:?}",
                        moves.len(),
                        a.map.replica_counts()
                    );
                }
                Some(secs) => loop {
                    match a.tick(max_bytes, min_bytes) {
                        Ok(r) => {
                            save(&a, &map);
                            if r.splits.len() + r.merges.len() + r.moves.len() > 0 {
                                println!(
                                    "epoch {}: splits {:?} merges {:?} moves {:?}",
                                    a.map.epoch, r.splits, r.merges, r.moves
                                );
                            }
                        }
                        Err(e) => eprintln!("tick: {e}"),
                    }
                    std::thread::sleep(Duration::from_secs(secs));
                },
            }
        }
        Cmd::SplitLarge { map, max_bytes } => {
            let mut a = admin(&map, cli.cluster_id);
            let splits = a.split_large(max_bytes).expect("split");
            save(&a, &map);
            for (old, new) in &splits {
                let d = a.map.get(*new).unwrap();
                println!("shard {old} split at {}: new shard {new}", show(&d.start));
            }
            println!("{} splits", splits.len());
        }
        Cmd::Merge { map, left } => {
            let mut a = admin(&map, cli.cluster_id);
            let right = a.merge(left).expect("merge");
            save(&a, &map);
            println!("shard {right} merged into shard {left}");
        }
    }
}

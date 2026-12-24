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
//!
//! ```text
//! # the shard map in the meta group instead of a file: its own three-node
//! # Raft group (the server's peers are the meta group's replicas only)
//! rkv meta-server --id 1 --dir ./m1 --peer 1=127.0.0.1:7900 --peer 2=127.0.0.1:7910 --peer 3=127.0.0.1:7920
//! rkv meta-server --id 2 --dir ./m2 --peer 1=127.0.0.1:7900 --peer 2=127.0.0.1:7910 --peer 3=127.0.0.1:7920
//! rkv meta-server --id 3 --dir ./m3 --peer 1=127.0.0.1:7900 --peer 2=127.0.0.1:7910 --peer 3=127.0.0.1:7920
//! M=127.0.0.1:7900,127.0.0.1:7910,127.0.0.1:7920
//! rkv init-map  --meta $M --node 1=127.0.0.1:7100 --node 2=... --node 3=...
//! rkv split     --meta $M m              # every admin command takes --meta
//! rkv add-node  --meta $M 4=127.0.0.1:7400
//! rkv rebalance --meta $M
//! rkv show-map  --meta $M
//! rkv get       --meta $M key            # fetches the meta group's map, routes by it
//! rkv resume    --meta $M                # finish a change an admin left pending
//! ```
//!
//! With `--meta`, every map change is a compare-and-set from the epoch just
//! read, and a structural change (split, merge, replica move) is claimed in
//! the map before it touches the cluster, so two admins never act on one
//! map at once: the one whose CAS loses reads the map again and plans its
//! step again from it, and refuses (with an error naming why) a step that
//! no longer applies. A key that already starts a shard is not split
//! again; a merge or move whose shard or replica is gone is refused;
//! `rebalance` plans each move on the latest map. See `docs/sharding.md`.

use clap::{Parser, Subcommand};
use lsm::replicated::{
    Admin, Client, MetaAdmin, Node, NodeConfig, Resumed, Server, ServerConfig, ShardMap,
    ShardedClient, META_SHARD,
};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

/// Where a client command sends its request: fixed addresses of one group,
/// or a shard map file that routes by key.
enum Target {
    Addrs(Client),
    // Boxed: the sharded client is several times the size of `Client`.
    Map(PathBuf, Box<ShardedClient>),
    /// Routed by the meta group's map, which the client fetches.
    Meta(Box<ShardedClient>),
}

impl Target {
    fn open(addr: Vec<String>, map: Option<PathBuf>, meta: Vec<String>, cluster: u64) -> Target {
        if !meta.is_empty() {
            assert!(
                map.is_none() && addr.is_empty(),
                "give one of --addr, --map, --meta"
            );
            // The client fetches the map, and again if a shard's reply
            // says it is stale. What it learns is not written back (the
            // meta group's map is changed by admins only).
            let c = ShardedClient::connect(meta, cluster)
                .unwrap_or_else(|e| fail("read the shard map", e));
            return Target::Meta(Box::new(c));
        }
        match map {
            Some(p) => {
                let m = ShardMap::load(&p).unwrap_or_else(|e| panic!("load {}: {e}", p.display()));
                let mut c = ShardedClient::new(m);
                c.cluster = cluster;
                Target::Map(p, Box::new(c))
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
            Target::Map(_, c) | Target::Meta(c) => c.put(k, v).expect("put"),
        }
    }

    fn get(&mut self, k: &[u8]) -> Option<Vec<u8>> {
        match self {
            Target::Addrs(c) => c.get(k).expect("get"),
            Target::Map(_, c) | Target::Meta(c) => c.get(k).expect("get"),
        }
    }

    fn delete(&mut self, k: &[u8]) {
        match self {
            Target::Addrs(c) => c.delete(k).expect("delete"),
            Target::Map(_, c) | Target::Meta(c) => c.delete(k).expect("delete"),
        }
    }

    fn scan(&mut self, start: &[u8], end: Option<&[u8]>, limit: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
        match self {
            Target::Addrs(c) => c.scan(start, end, limit).expect("scan"),
            Target::Map(_, c) | Target::Meta(c) => c.scan(start, end, limit).expect("scan"),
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
        /// Share the drive-cache flush behind each Raft log sync with every
        /// rkv process given the same file, which must be on the volume the
        /// logs are on. Matters on macOS, where a sync flushes the whole
        /// drive cache; elsewhere the logs sync as without it.
        #[arg(long)]
        shared_flush: Option<PathBuf>,
        /// Honour fault-injection requests from the jepsen harness.
        #[arg(long)]
        chaos: bool,
        /// Start with this node's wall clock stepped by this many
        /// milliseconds from the host's (negative: back), as a host whose
        /// clock was stepped would. Needs --chaos.
        #[arg(long, default_value_t = 0, allow_negative_numbers = true)]
        clock_skew_ms: i64,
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
        /// Meta group replicas: route by the map it holds (fetched at
        /// start, and again if a shard's reply says it is stale).
        #[arg(long, value_delimiter = ',')]
        meta: Vec<String>,
        key: String,
        value: String,
    },
    Get {
        #[arg(long, value_delimiter = ',')]
        addr: Vec<String>,
        #[arg(long)]
        map: Option<PathBuf>,
        #[arg(long, value_delimiter = ',')]
        meta: Vec<String>,
        key: String,
    },
    Del {
        #[arg(long, value_delimiter = ',')]
        addr: Vec<String>,
        #[arg(long)]
        map: Option<PathBuf>,
        #[arg(long, value_delimiter = ',')]
        meta: Vec<String>,
        key: String,
    },
    Scan {
        #[arg(long, value_delimiter = ',')]
        addr: Vec<String>,
        #[arg(long)]
        map: Option<PathBuf>,
        #[arg(long, value_delimiter = ',')]
        meta: Vec<String>,
        #[arg(long, default_value = "")]
        start: String,
        #[arg(long)]
        end: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: u64,
    },
    /// Write a shard map with one shard over the whole key space to --out,
    /// or install it in the meta group (refused if it holds one already).
    InitMap {
        /// `id=host:base_port`, repeated once per node.
        #[arg(long = "node")]
        nodes: Vec<String>,
        #[arg(long, required_unless_present = "meta", conflicts_with = "meta")]
        out: Option<PathBuf>,
        #[arg(long, value_delimiter = ',')]
        meta: Vec<String>,
    },
    /// Run one replica of the meta group (the Raft group holding the shard
    /// map). `--peer` lists the meta group's replicas, this one included;
    /// each listens exactly at its address.
    MetaServer {
        #[arg(long)]
        id: u64,
        #[arg(long)]
        dir: PathBuf,
        #[arg(long = "peer")]
        peers: Vec<String>,
        #[arg(long, default_value_t = 10)]
        tick_ms: u64,
        #[arg(long, default_value_t = 15)]
        election_tick: usize,
        #[arg(long, default_value_t = 10_000)]
        snapshot_threshold: u64,
        /// Honour fault-injection requests from the jepsen harness.
        #[arg(long)]
        chaos: bool,
    },
    /// Finish the structural change an admin left pending in the meta
    /// group's map (it stopped, or the cluster refused a step), or with
    /// --abandon drop it from the map without touching the cluster.
    Resume {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long)]
        abandon: bool,
    },
    /// Split the shard owning `at` there; the map file is updated.
    Split {
        #[command(flatten)]
        src: MapArgs,
        at: String,
    },
    /// Print the shard map.
    ShowMap {
        #[command(flatten)]
        src: MapArgs,
    },
    /// Record a new node (started with `server --join`) in the map.
    AddNode {
        #[command(flatten)]
        src: MapArgs,
        /// `id=host:base_port`.
        node: String,
    },
    /// Ask every replica of every shard for its view of the group.
    Status {
        #[command(flatten)]
        src: MapArgs,
    },
    /// Move one replica of `shard` from node `from` to node `to`.
    MoveReplica {
        #[command(flatten)]
        src: MapArgs,
        shard: u64,
        from: u64,
        to: u64,
    },
    /// Move replicas until every node holds within one of every other. With
    /// --watch, run the automatic mode: every N seconds split shards over
    /// --max-bytes, merge one adjacent pair under --min-bytes, rebalance.
    Rebalance {
        #[command(flatten)]
        src: MapArgs,
        #[arg(long)]
        watch: Option<u64>,
        #[arg(long, default_value_t = 64 << 20)]
        max_bytes: u64,
        #[arg(long, default_value_t = 8 << 20)]
        min_bytes: u64,
    },
    /// Split every shard whose leader reports more than --max-bytes.
    SplitLarge {
        #[command(flatten)]
        src: MapArgs,
        #[arg(long, default_value_t = 64 << 20)]
        max_bytes: u64,
    },
    /// Fold the right neighbour of shard `left` into it.
    Merge {
        #[command(flatten)]
        src: MapArgs,
        left: u64,
    },
}

/// Where an admin command keeps the shard map: `--map FILE` or `--meta
/// host:port,...` (the meta group's replicas), exactly one.
#[derive(clap::Args)]
#[group(required = true, multiple = false)]
struct MapArgs {
    /// Shard map file (read, and written back after a change).
    #[arg(long)]
    map: Option<PathBuf>,
    /// Meta group replicas; every map change is a compare-and-set.
    #[arg(long, value_delimiter = ',')]
    meta: Vec<String>,
}

/// An admin over a map file, or over the meta group's map.
enum Driver {
    File(PathBuf, Admin),
    Meta(MetaAdmin),
}

impl Driver {
    fn open(src: MapArgs, cluster: u64) -> Driver {
        match src.map {
            Some(p) => {
                let mut a = Admin::new(
                    ShardMap::load(&p).unwrap_or_else(|e| panic!("load {}: {e}", p.display())),
                );
                a.cluster = cluster;
                Driver::File(p, a)
            }
            None => Driver::Meta(MetaAdmin::new(src.meta, cluster)),
        }
    }

    /// The map as it is now (the meta group's, read linearizably).
    fn map(&mut self) -> ShardMap {
        match self {
            Driver::File(_, a) => a.map.clone(),
            Driver::Meta(m) => m.map().unwrap_or_else(|e| fail("read the shard map", e)),
        }
    }

    /// An admin for read-only requests (status) on the current map.
    fn reader(&mut self) -> Admin {
        match self {
            Driver::File(_, a) => {
                let mut r = Admin::new(a.map.clone());
                r.cluster = a.cluster;
                r
            }
            Driver::Meta(m) => {
                let mut r = Admin::new(m.map().unwrap_or_else(|e| fail("read the shard map", e)));
                r.cluster = m.cluster;
                r
            }
        }
    }

    /// Write a file admin's map back (the meta group's was CAS'd already).
    fn save(&self) {
        if let Driver::File(p, a) = self {
            a.map.save(p).expect("save map");
        }
    }
}

fn fail(what: &str, e: impl std::fmt::Display) -> ! {
    eprintln!("{what}: {e}");
    std::process::exit(1);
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
            shared_flush,
            chaos,
            clock_skew_ms,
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
            assert!(
                clock_skew_ms == 0 || chaos,
                "--clock-skew-ms is fault injection and needs --chaos"
            );
            // Before the node starts: its first request id reads the clock.
            lsm::rt::set_wall_skew(clock_skew_ms.saturating_mul(1_000_000));
            let nodes = parse_nodes(peers);
            assert!(nodes.contains_key(&id), "this node's id must be in --peer");
            let mut cfg = NodeConfig::new(id, dir, nodes);
            cfg.tick = Duration::from_millis(tick_ms);
            cfg.election_tick = election_tick;
            cfg.snapshot_threshold = snapshot_threshold;
            cfg.sync = !no_sync;
            cfg.shared_flush = shared_flush;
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
                        "node {id} shard {shard}: term {} leader {:?} applied {} leader={}",
                        s.term.load(std::sync::atomic::Ordering::Relaxed),
                        s.leader(),
                        s.applied.load(std::sync::atomic::Ordering::Relaxed),
                        s.is_leader()
                    );
                }
            }
        }
        Cmd::MetaServer {
            id,
            dir,
            peers,
            tick_ms,
            election_tick,
            snapshot_threshold,
            chaos,
        } => {
            let report = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| {
                report(info);
                std::process::abort();
            }));
            let peers = parse_nodes(peers);
            let addr = peers
                .get(&id)
                .expect("this replica's id must be in --peer")
                .clone();
            let listener =
                std::net::TcpListener::bind(&addr).unwrap_or_else(|e| panic!("bind {addr}: {e}"));
            let mut cfg = ServerConfig::new(id, dir, listener, peers);
            // Its own explicit addresses: no `port + shard`, no sharding.
            cfg.shard = META_SHARD;
            cfg.tick = Duration::from_millis(tick_ms);
            cfg.election_tick = election_tick;
            cfg.snapshot_threshold = snapshot_threshold;
            cfg.chaos = chaos;
            cfg.cluster_id = cli.cluster_id;
            let h = Server::start(cfg).expect("start meta replica");
            eprintln!("rkv meta replica {id} at {addr}");
            loop {
                std::thread::sleep(Duration::from_secs(1));
                eprintln!(
                    "meta {id}: term {} leader {:?} applied {} leader={}",
                    h.status.term.load(std::sync::atomic::Ordering::Relaxed),
                    h.status.leader(),
                    h.status.applied.load(std::sync::atomic::Ordering::Relaxed),
                    h.status.is_leader()
                );
            }
        }
        Cmd::Put {
            addr,
            map,
            meta,
            key,
            value,
        } => {
            let mut t = Target::open(addr, map, meta, cli.cluster_id);
            t.put(key.as_bytes(), value.as_bytes());
            t.close();
            println!("OK");
        }
        Cmd::Get {
            addr,
            map,
            meta,
            key,
        } => {
            let mut t = Target::open(addr, map, meta, cli.cluster_id);
            match t.get(key.as_bytes()) {
                Some(v) => println!("{}", String::from_utf8_lossy(&v)),
                None => println!("(nil)"),
            }
            t.close();
        }
        Cmd::Del {
            addr,
            map,
            meta,
            key,
        } => {
            let mut t = Target::open(addr, map, meta, cli.cluster_id);
            t.delete(key.as_bytes());
            t.close();
            println!("OK");
        }
        Cmd::Scan {
            addr,
            map,
            meta,
            start,
            end,
            limit,
        } => {
            let mut t = Target::open(addr, map, meta, cli.cluster_id);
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
        Cmd::InitMap { nodes, out, meta } => match out {
            Some(out) => {
                let m = ShardMap::single(parse_nodes(nodes));
                m.save(&out).expect("save map");
                println!("wrote {} ({} nodes, 1 shard)", out.display(), m.nodes.len());
            }
            None => {
                let m = MetaAdmin::new(meta, cli.cluster_id)
                    .init(parse_nodes(nodes))
                    .unwrap_or_else(|e| fail("init-map", e));
                println!(
                    "installed the shard map in the meta group (epoch {}, {} nodes, 1 shard)",
                    m.epoch,
                    m.nodes.len()
                );
            }
        },
        Cmd::Split { src, at } => {
            let (id, epoch) = match src.map {
                Some(map) => {
                    let m = ShardMap::load(&map).expect("load map");
                    let mut c = ShardedClient::new(m);
                    c.cluster = cli.cluster_id;
                    let id = c.split(at.as_bytes()).expect("split");
                    c.map().save(&map).expect("save map");
                    (id, c.map().epoch)
                }
                None => {
                    let mut a = MetaAdmin::new(src.meta, cli.cluster_id);
                    let id = a.split(at.as_bytes()).unwrap_or_else(|e| fail("split", e));
                    (id, a.map().unwrap_or_else(|e| fail("read map", e)).epoch)
                }
            };
            println!("shard {id} now serves [{at}, ...); map epoch {epoch}");
        }
        Cmd::ShowMap { src } => {
            let m = Driver::open(src, cli.cluster_id).map();
            println!("epoch {}", m.epoch);
            if let Some(p) = &m.pending {
                println!("pending {p:?}");
            }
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
        Cmd::AddNode { src, node } => {
            let mut d = Driver::open(src, cli.cluster_id);
            let (id, base) = node.split_once('=').expect("id=host:port");
            let id: u64 = id.parse().expect("node id");
            match &mut d {
                Driver::File(_, a) => a.add_node(id, base),
                Driver::Meta(m) => {
                    m.add_node(id, base).unwrap_or_else(|e| fail("add-node", e));
                }
            }
            d.save();
            println!("node {id} at {base} added; run `rkv rebalance` to give it replicas");
        }
        Cmd::Status { src } => {
            let a = Driver::open(src, cli.cluster_id).reader();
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
            src,
            shard,
            from,
            to,
        } => {
            let mut d = Driver::open(src, cli.cluster_id);
            match &mut d {
                Driver::File(_, a) => a.move_replica(shard, from, to).expect("move"),
                Driver::Meta(m) => m
                    .move_replica(shard, from, to)
                    .unwrap_or_else(|e| fail("move", e)),
            }
            d.save();
            println!("shard {shard}: replica moved from node {from} to node {to}");
        }
        Cmd::Rebalance {
            src,
            watch,
            max_bytes,
            min_bytes,
        } => {
            let mut d = Driver::open(src, cli.cluster_id);
            match watch {
                None => {
                    let moves = match &mut d {
                        Driver::File(_, a) => a.rebalance().expect("rebalance"),
                        Driver::Meta(m) => m.rebalance().unwrap_or_else(|e| fail("rebalance", e)),
                    };
                    d.save();
                    for m in &moves {
                        println!("shard {}: node {} -> node {}", m.shard, m.from, m.to);
                    }
                    println!(
                        "{} moves; replica counts {:?}",
                        moves.len(),
                        d.map().replica_counts()
                    );
                }
                Some(secs) => loop {
                    let r = match &mut d {
                        Driver::File(_, a) => a.tick(max_bytes, min_bytes),
                        Driver::Meta(m) => m.tick(max_bytes, min_bytes),
                    };
                    match r {
                        Ok(r) => {
                            d.save();
                            if r.splits.len() + r.merges.len() + r.moves.len() > 0 {
                                println!(
                                    "epoch {}: splits {:?} merges {:?} moves {:?}",
                                    d.map().epoch,
                                    r.splits,
                                    r.merges,
                                    r.moves
                                );
                            }
                        }
                        Err(e) => eprintln!("tick: {e}"),
                    }
                    std::thread::sleep(Duration::from_secs(secs));
                },
            }
        }
        Cmd::SplitLarge { src, max_bytes } => {
            let mut d = Driver::open(src, cli.cluster_id);
            let splits = match &mut d {
                Driver::File(_, a) => a.split_large(max_bytes).expect("split"),
                Driver::Meta(m) => m
                    .split_large(max_bytes)
                    .unwrap_or_else(|e| fail("split", e)),
            };
            d.save();
            let map = d.map();
            for (old, new) in &splits {
                let start = map.get(*new).map(|d| show(&d.start)).unwrap_or_default();
                println!("shard {old} split at {start}: new shard {new}");
            }
            println!("{} splits", splits.len());
        }
        Cmd::Merge { src, left } => {
            let mut d = Driver::open(src, cli.cluster_id);
            let right = match &mut d {
                Driver::File(_, a) => a.merge(left).expect("merge"),
                Driver::Meta(m) => m.merge(left).unwrap_or_else(|e| fail("merge", e)),
            };
            d.save();
            println!("shard {right} merged into shard {left}");
        }
        Cmd::Resume { meta, abandon } => {
            let mut a = MetaAdmin::new(meta, cli.cluster_id);
            match a.resume(abandon).unwrap_or_else(|e| fail("resume", e)) {
                Resumed::Nothing => println!("nothing pending"),
                Resumed::Finished(op) => println!("finished {op:?}"),
                Resumed::Abandoned(op) => println!("dropped {op:?} from the map"),
                Resumed::Gone { op, now } => {
                    println!("{op:?} was no longer pending (now {now:?}); nothing dropped")
                }
            }
        }
    }
}

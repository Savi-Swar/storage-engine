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
//! ```
//!
//! `--peer` addresses are node bases: shard 0 listens exactly there, so an
//! unsharded deployment is unchanged. Leave a gap of ports above each base
//! for the shards a node may come to host.

use clap::{Parser, Subcommand};
use lsm::replicated::{Client, Node, NodeConfig, ShardMap, ShardedClient};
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
    fn open(addr: Vec<String>, map: Option<PathBuf>) -> Target {
        match map {
            Some(p) => {
                let m = ShardMap::load(&p).unwrap_or_else(|e| panic!("load {}: {e}", p.display()));
                Target::Map(p, ShardedClient::new(m))
            }
            None => {
                assert!(!addr.is_empty(), "give --addr or --map");
                Target::Addrs(Client::new(addr))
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
    #[command(subcommand)]
    cmd: Cmd,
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
        } => {
            let nodes = parse_nodes(peers);
            assert!(nodes.contains_key(&id), "this node's id must be in --peer");
            let mut cfg = NodeConfig::new(id, dir, nodes);
            cfg.tick = Duration::from_millis(tick_ms);
            cfg.election_tick = election_tick;
            cfg.snapshot_threshold = snapshot_threshold;
            cfg.sync = !no_sync;
            cfg.chaos = chaos;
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
        Cmd::Put {
            addr,
            map,
            key,
            value,
        } => {
            let mut t = Target::open(addr, map);
            t.put(key.as_bytes(), value.as_bytes());
            t.close();
            println!("OK");
        }
        Cmd::Get { addr, map, key } => {
            let mut t = Target::open(addr, map);
            match t.get(key.as_bytes()) {
                Some(v) => println!("{}", String::from_utf8_lossy(&v)),
                None => println!("(nil)"),
            }
            t.close();
        }
        Cmd::Del { addr, map, key } => {
            let mut t = Target::open(addr, map);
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
            let mut t = Target::open(addr, map);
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
    }
}

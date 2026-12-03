//! `rkv`: run a replicated key-value node, or talk to a group.
//!
//! ```text
//! rkv server --id 1 --dir ./n1 --peer 1=127.0.0.1:7001 --peer 2=127.0.0.1:7002 --peer 3=127.0.0.1:7003
//! rkv put  --addr 127.0.0.1:7001,127.0.0.1:7002 key value
//! rkv get  --addr 127.0.0.1:7001 key
//! rkv del  --addr 127.0.0.1:7001 key
//! rkv scan --addr 127.0.0.1:7001 --start a --end z --limit 100
//! ```

use clap::{Parser, Subcommand};
use lsm::replicated::{Client, Server, ServerConfig};
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::PathBuf;
use std::time::Duration;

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
        key: String,
        value: String,
    },
    Get {
        #[arg(long, value_delimiter = ',')]
        addr: Vec<String>,
        key: String,
    },
    Del {
        #[arg(long, value_delimiter = ',')]
        addr: Vec<String>,
        key: String,
    },
    Scan {
        #[arg(long, value_delimiter = ',')]
        addr: Vec<String>,
        #[arg(long, default_value = "")]
        start: String,
        #[arg(long)]
        end: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: u64,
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
            let mut map = BTreeMap::new();
            for p in peers {
                let (i, a) = p.split_once('=').expect("--peer id=host:port");
                map.insert(i.parse::<u64>().expect("peer id"), a.to_string());
            }
            let addr = map
                .get(&id)
                .expect("this node's id must be in --peer")
                .clone();
            let listener = TcpListener::bind(&addr).unwrap_or_else(|e| panic!("bind {addr}: {e}"));
            let mut cfg = ServerConfig::new(id, dir, listener, map);
            cfg.tick = Duration::from_millis(tick_ms);
            cfg.election_tick = election_tick;
            cfg.snapshot_threshold = snapshot_threshold;
            cfg.sync = !no_sync;
            cfg.chaos = chaos;
            let handle = Server::start(cfg).expect("start server");
            eprintln!("rkv node {id} listening on {}", handle.addr);
            loop {
                std::thread::sleep(Duration::from_secs(1));
                let s = &handle.status;
                eprintln!(
                    "node {id}: term {} leader {:?} applied {} leader={}",
                    s.term.load(std::sync::atomic::Ordering::Relaxed),
                    s.leader(),
                    s.applied.load(std::sync::atomic::Ordering::Relaxed),
                    s.is_leader()
                );
            }
        }
        Cmd::Put { addr, key, value } => {
            let mut c = Client::new(addr);
            c.put(key.as_bytes(), value.as_bytes()).expect("put");
            println!("OK");
        }
        Cmd::Get { addr, key } => {
            let mut c = Client::new(addr);
            match c.get(key.as_bytes()).expect("get") {
                Some(v) => println!("{}", String::from_utf8_lossy(&v)),
                None => println!("(nil)"),
            }
        }
        Cmd::Del { addr, key } => {
            let mut c = Client::new(addr);
            c.delete(key.as_bytes()).expect("delete");
            println!("OK");
        }
        Cmd::Scan {
            addr,
            start,
            end,
            limit,
        } => {
            let mut c = Client::new(addr);
            let kvs = c
                .scan(
                    start.as_bytes(),
                    end.as_deref().map(|e| e.as_bytes()),
                    limit,
                )
                .expect("scan");
            for (k, v) in kvs {
                println!(
                    "{}\t{}",
                    String::from_utf8_lossy(&k),
                    String::from_utf8_lossy(&v)
                );
            }
        }
    }
}

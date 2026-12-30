//! TPC-C-style workload on the replicated, sharded store with cross-shard
//! transactions.
//!
//! ```text
//! tpcc --nodes 5 --warehouses 20 --terminals 64 --warmup 30 --duration 300
//! ```
//!
//! Starts `--nodes` real `rkv` processes on localhost: three founders hold
//! shard 0, the key space is split into one shard per `--per-shard`
//! warehouses, the remaining nodes join and the placement driver rebalances
//! replicas (replication factor 3 spread over all nodes). It loads a scaled
//! TPC-C database, runs the five-transaction mix (New-Order 45%, Payment
//! 43%, Order-Status 4%, Delivery 4%, Stock-Level 4%) from `--terminals`
//! client threads with no think time, then checks consistency conditions
//! over one snapshot. The deviations from the TPC-C specification are listed
//! in `docs/tpcc.md`; the number reported is New-Order commits per minute,
//! a "tpmC-equivalent", not an audited tpmC.
//!
//! Writes `results/tpcc/<timestamp>.json`.

use clap::Parser;
use hdrhistogram::Histogram;
use lsm::replicated::txn::Outcome;
use lsm::replicated::{
    Admin, Client, ClientError, ReadStats, RequestKind, ResponseBody, ShardMap, ShardedClient,
    Transaction, TxnError, TxnStats,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Parser, Clone)]
#[command(about = "TPC-C-style workload on the replicated store")]
struct Args {
    #[arg(long, default_value_t = 5)]
    nodes: u64,
    #[arg(long, default_value_t = 10)]
    warehouses: u32,
    /// Warehouses per shard.
    #[arg(long, default_value_t = 2)]
    per_shard: u32,
    #[arg(long, default_value_t = 32)]
    terminals: usize,
    /// Customers per district (TPC-C: 3,000).
    #[arg(long, default_value_t = 300)]
    customers: u32,
    /// Items (TPC-C: 100,000); every warehouse stocks all of them.
    #[arg(long, default_value_t = 10_000)]
    items: u32,
    #[arg(long, default_value_t = 10)]
    warmup: u64,
    #[arg(long, default_value_t = 60)]
    duration: u64,
    #[arg(long, default_value_t = 24100)]
    base_port: u16,
    /// Pass --no-sync to the servers (no fsync of the Raft log).
    #[arg(long)]
    no_sync: bool,
    /// Give every server the same --shared-flush file (`<dir>/flush`), so
    /// that one drive-cache flush serves every Raft log that is waiting.
    #[arg(long, conflicts_with = "no_sync")]
    shared_flush: bool,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Run the terminal threads at this nice value (Linux, where nice is
    /// per thread), so the servers get the CPU first.
    #[arg(long, default_value_t = 0)]
    terminal_nice: u32,
    /// Read every row with its own request, as before batched reads (for
    /// comparing the two in one build).
    #[arg(long)]
    single_reads: bool,
    /// Do not queue for the warehouse and district rows before a Payment
    /// or a New-Order (for comparing with and without row holds in one
    /// build): every transaction starts at once and conflicts are retried.
    #[arg(long)]
    no_row_holds: bool,
    #[arg(long)]
    dir: Option<PathBuf>,
    #[arg(long, default_value = "results/tpcc")]
    out: PathBuf,
}

const DISTRICTS: u32 = 10;

// ---- keys and rows -------------------------------------------------------------

fn k_ware(w: u32) -> Vec<u8> {
    format!("w{w:04}/w").into_bytes()
}
fn k_dist(w: u32, d: u32) -> Vec<u8> {
    format!("w{w:04}/d/{d:02}").into_bytes()
}
/// Next order to deliver in a district (its own row, so Delivery does not
/// conflict with New-Order on the district row).
fn k_deliv(w: u32, d: u32) -> Vec<u8> {
    format!("w{w:04}/q/{d:02}").into_bytes()
}
fn k_cust(w: u32, d: u32, c: u32) -> Vec<u8> {
    format!("w{w:04}/c/{d:02}/{c:05}").into_bytes()
}
fn k_last(w: u32, d: u32, c: u32) -> Vec<u8> {
    format!("w{w:04}/x/{d:02}/{c:05}").into_bytes()
}
fn k_stock(w: u32, i: u32) -> Vec<u8> {
    format!("w{w:04}/s/{i:06}").into_bytes()
}
fn k_order(w: u32, d: u32, o: i64) -> Vec<u8> {
    format!("w{w:04}/o/{d:02}/{o:09}").into_bytes()
}
fn k_new(w: u32, d: u32, o: i64) -> Vec<u8> {
    format!("w{w:04}/n/{d:02}/{o:09}").into_bytes()
}
fn k_line(w: u32, d: u32, o: i64, n: i64) -> Vec<u8> {
    format!("w{w:04}/l/{d:02}/{o:09}/{n:02}").into_bytes()
}
fn k_hist(w: u32, term: usize, seq: u64) -> Vec<u8> {
    format!("w{w:04}/h/{term:04}/{seq:010}").into_bytes()
}
/// The table a key belongs to, for the report's conflict counts.
fn table_of(key: &[u8]) -> &'static str {
    if key.starts_with(b"item/") {
        return "item";
    }
    match key.get(6) {
        Some(b'w') => "warehouse",
        Some(b'd') => "district",
        Some(b'q') => "delivery cursor",
        Some(b'c') => "customer",
        Some(b'x') => "customer by name",
        Some(b's') => "stock",
        Some(b'o') => "order",
        Some(b'n') => "new-order",
        Some(b'l') => "order line",
        Some(b'h') => "history",
        _ => "other",
    }
}

/// What made an attempt fail with a conflict: the table of the key a
/// prewrite was refused at, and whether a newer commit or another
/// transaction's lock refused it. "other": the conflict was not a refused
/// prewrite (a read that waited out its deadline on a lock, or a commit
/// whose primary lock had been rolled back).
fn conflict_cause(o: Option<Outcome>) -> String {
    match o {
        Some(Outcome::Conflict { key, .. }) => format!("{}: newer commit", table_of(&key)),
        Some(Outcome::Locked { key, .. }) => format!("{}: locked", table_of(&key)),
        _ => "other".to_string(),
    }
}

fn k_item(i: u32) -> Vec<u8> {
    format!("item/{i:06}").into_bytes()
}

fn enc(v: &[i64]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

fn dec(b: &[u8]) -> Vec<i64> {
    b.as_chunks::<8>()
        .0
        .iter()
        .map(|c| i64::from_le_bytes(*c))
        .collect()
}

// warehouse: [ytd, tax_bp]           district: [next_o_id, ytd, tax_bp]
// customer:  [balance, ytd_payment, payment_cnt, delivery_cnt, discount_bp]
// stock:     [quantity, ytd, order_cnt, remote_cnt]
// order:     [c_id, ol_cnt, carrier, all_local]
// line:      [i_id, supply_w, qty, amount, delivered]
// item:      [price]                 deliv: [next order to deliver]

const W_YTD0: i64 = 30_000_000; // cents
const D_YTD0: i64 = 3_000_000;

// ---- cluster -------------------------------------------------------------------

struct Proc {
    child: Child,
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn addr(base: u16, i: u64) -> String {
    format!("127.0.0.1:{}", base + 100 * (i as u16 - 1))
}

fn spawn(
    rkv: &PathBuf,
    dir: &std::path::Path,
    id: u64,
    peers: &[String],
    join: bool,
    no_sync: bool,
    shared_flush: bool,
) -> Proc {
    let ndir = dir.join(format!("n{id}"));
    fs::create_dir_all(&ndir).unwrap();
    let log = fs::File::create(dir.join(format!("n{id}.log"))).unwrap();
    let mut cmd = Command::new(rkv);
    cmd.arg("server")
        .arg("--id")
        .arg(id.to_string())
        .arg("--dir")
        .arg(&ndir)
        .stdout(Stdio::null())
        .stderr(log);
    if join {
        cmd.arg("--join");
    }
    if no_sync {
        cmd.arg("--no-sync");
    }
    if shared_flush {
        cmd.arg("--shared-flush").arg(flush_file(dir));
    }
    for p in peers {
        cmd.arg("--peer").arg(p);
    }
    Proc {
        child: cmd.spawn().expect("spawn rkv"),
    }
}

/// The file every server shares its drive-cache flushes through.
fn flush_file(dir: &std::path::Path) -> PathBuf {
    dir.join("flush")
}

/// Drive-cache flushes begun through the shared file so far, by any
/// server (`lsm::shared_flush`: the file's first 8 bytes); 0 without it.
fn shared_flushes(dir: &std::path::Path) -> u64 {
    fs::read(flush_file(dir))
        .ok()
        .and_then(|b| {
            b.get(..8)
                .map(|n| u64::from_le_bytes(n.try_into().unwrap()))
        })
        .unwrap_or(0)
}

fn loadavg() -> String {
    if let Ok(s) = fs::read_to_string("/proc/loadavg") {
        return s.split_whitespace().take(3).collect::<Vec<_>>().join(" ");
    }
    Command::new("sysctl")
        .args(["-n", "vm.loadavg"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|| "unknown".into())
}

/// Lower the calling thread's CPU priority. Linux only: nice is per thread
/// there, and `/proc/thread-self` names the thread.
fn renice_self(n: u32) {
    let tid = fs::read_link("/proc/thread-self")
        .ok()
        .and_then(|p| p.file_name()?.to_str()?.parse::<u64>().ok())
        .expect("--terminal-nice needs Linux");
    let ok = Command::new("renice")
        .args(["-n", &n.to_string(), "-p", &tid.to_string()])
        .stdout(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    assert!(ok, "renice of terminal thread {tid} failed");
}

/// Every replica's read stats (`ReadStats`), summed over all shards.
fn server_reads(map: &ShardMap) -> ReadStats {
    let mut sum = ReadStats::default();
    for s in &map.shards {
        for a in map.shard_addrs(s) {
            let mut c = Client::new(vec![a]);
            c.timeout = Duration::from_secs(2);
            if let Ok(ResponseBody::Status(st)) = c.call(RequestKind::Status) {
                sum.add(&st.reads);
            }
        }
    }
    sum
}

fn server_reads_json(r: &ReadStats, secs: f64) -> serde_json::Value {
    let ms = |us: u64| (r.reads > 0).then_some(us as f64 / 1000.0 / r.reads as f64);
    serde_json::json!({
        "reads": r.reads,
        "reads_per_sec": r.reads as f64 / secs,
        "ms_per_read": {
            "queue": ms(r.queue_us),
            "index": ms(r.index_us),
            "apply": ms(r.apply_us),
            "serve": ms(r.serve_us),
        },
        "raft_msgs_in_per_sec": r.msgs_in as f64 / secs,
        "raft_msgs_out_per_sec": r.msgs_out as f64 / secs,
    })
}

/// Linux run queue: runnable tasks (`/proc/loadavg` field 4, which counts
/// the reader itself) and the CPU pressure stall total (`/proc/pressure/cpu`
/// "some", microseconds). None elsewhere.
fn run_queue_sample() -> Option<(u64, Option<u64>)> {
    let la = fs::read_to_string("/proc/loadavg").ok()?;
    let running = la
        .split_whitespace()
        .nth(3)?
        .split('/')
        .next()?
        .parse()
        .ok()?;
    let stall = fs::read_to_string("/proc/pressure/cpu").ok().and_then(|p| {
        p.lines()
            .find(|l| l.starts_with("some"))?
            .split_whitespace()
            .find_map(|f| f.strip_prefix("total="))?
            .parse()
            .ok()
    });
    Some((running, stall))
}

/// Sample the run queue every 250 ms until `stop`.
fn run_queue(stop: Arc<AtomicBool>) -> serde_json::Value {
    let t0 = Instant::now();
    let mut running = Vec::new();
    let mut stall = (None, None);
    while !stop.load(Ordering::Relaxed) {
        if let Some((r, s)) = run_queue_sample() {
            running.push(r);
            stall = (stall.0.or(s), s);
        }
        thread::sleep(Duration::from_millis(250));
    }
    let cpus = thread::available_parallelism().map_or(0, |n| n.get());
    running.sort_unstable();
    let q = |f: f64| running.get(((running.len() as f64 - 1.0) * f).round() as usize);
    let stall_pct = match stall {
        (Some(a), Some(b)) => Some((b - a) as f64 / 1e4 / t0.elapsed().as_secs_f64()),
        _ => None,
    };
    serde_json::json!({
        "cpus": cpus,
        "samples": running.len(),
        "runnable_p50": q(0.5),
        "runnable_p90": q(0.9),
        "runnable_max": running.last(),
        "cpu_pressure_some_pct": stall_pct,
    })
}

// ---- transactions --------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    NewOrder,
    Payment,
    OrderStatus,
    Delivery,
    StockLevel,
}

const KINDS: [Kind; 5] = [
    Kind::NewOrder,
    Kind::Payment,
    Kind::OrderStatus,
    Kind::Delivery,
    Kind::StockLevel,
];

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::NewOrder => "new_order",
            Kind::Payment => "payment",
            Kind::OrderStatus => "order_status",
            Kind::Delivery => "delivery",
            Kind::StockLevel => "stock_level",
        }
    }
}

/// Why one attempt did not commit.
enum Fail {
    /// Write-write conflict or a live lock: retry.
    Conflict,
    /// The intended 1% New-Order rollback (unknown item).
    UserAbort,
    /// The store did not answer; the commit's outcome may be unknown.
    Client(ClientError),
    /// A row the workload itself wrote is missing or malformed.
    Corrupt(String),
}

impl From<TxnError> for Fail {
    fn from(e: TxnError) -> Fail {
        match e {
            TxnError::Conflict(_) => Fail::Conflict,
            TxnError::Client(c) => Fail::Client(c),
        }
    }
}

impl From<ClientError> for Fail {
    fn from(e: ClientError) -> Fail {
        Fail::Client(e)
    }
}

struct Ctx<'a> {
    c: &'a mut ShardedClient,
    t: Transaction,
    /// Rows `fetch` read ahead, at the transaction's snapshot.
    seen: HashMap<Vec<u8>, Option<Vec<u8>>>,
    /// False under `--single-reads`: `fetch` does nothing and every `get`
    /// is its own request.
    batch: bool,
}

impl Ctx<'_> {
    /// Read `keys` ahead in one request per shard. The reads that follow
    /// find them here; a snapshot read gives the same answer whenever it
    /// is made, so this changes the number of round trips and nothing else.
    fn fetch(&mut self, keys: Vec<Vec<u8>>) -> Result<(), Fail> {
        if !self.batch {
            return Ok(());
        }
        let vals = self.c.txn_get_many(&self.t, &keys)?;
        self.seen.extend(keys.into_iter().zip(vals));
        Ok(())
    }

    fn get(&mut self, k: &[u8]) -> Result<Option<Vec<i64>>, Fail> {
        let v = match known(self.t.written(k), self.seen.get(k)) {
            Some(v) => v.clone(),
            None => self.c.txn_get(&self.t, k)?,
        };
        Ok(v.map(|v| dec(&v)))
    }

    fn need(&mut self, k: &[u8]) -> Result<Vec<i64>, Fail> {
        self.get(k)?
            .ok_or_else(|| Fail::Corrupt(format!("missing {}", String::from_utf8_lossy(k))))
    }

    fn put(&mut self, k: &[u8], v: &[i64]) {
        self.t.put(k, &enc(v));
    }
}

/// What a transaction already knows about a row without asking the store:
/// its own write (a delete included) wins over what was read ahead. A
/// New-Order can name one item twice, and its second stock update must
/// start from the first, not from the snapshot.
fn known<'a>(
    own: Option<&'a Option<Vec<u8>>>,
    ahead: Option<&'a Option<Vec<u8>>>,
) -> Option<&'a Option<Vec<u8>>> {
    own.or(ahead)
}

struct Workload {
    w: u32,
    customers: u32,
    items: u32,
}

/// TPC-C's non-uniform random (clause 2.1.6), with C fixed per run.
fn nurand(rng: &mut StdRng, a: u32, x: u32, y: u32, c: u32) -> u32 {
    (((rng.gen_range(0..=a) | rng.gen_range(x..=y)) + c) % (y - x + 1)) + x
}

#[derive(Clone, Debug)]
enum Input {
    NewOrder {
        w: u32,
        d: u32,
        c: u32,
        /// (item, supply warehouse, quantity); item 0 is the unknown item.
        lines: Vec<(u32, u32, i64)>,
    },
    Payment {
        w: u32,
        d: u32,
        cw: u32,
        cd: u32,
        c: u32,
        amount: i64,
    },
    OrderStatus {
        w: u32,
        d: u32,
        c: u32,
    },
    Delivery {
        w: u32,
        d: u32,
        carrier: i64,
    },
    StockLevel {
        w: u32,
        d: u32,
        threshold: i64,
    },
}

impl Workload {
    fn a_cust(&self) -> u32 {
        if self.customers >= 3000 {
            1023
        } else {
            255
        }
    }

    fn a_item(&self) -> u32 {
        if self.items >= 100_000 {
            8191
        } else {
            1023
        }
    }

    fn input(&self, rng: &mut StdRng, home: u32, delivery_d: &mut u32) -> (Kind, Input) {
        let d = rng.gen_range(1..=DISTRICTS);
        let c = nurand(rng, self.a_cust(), 1, self.customers, 7);
        let other_w = |rng: &mut StdRng| -> u32 {
            if self.w == 1 {
                home
            } else {
                let mut o = rng.gen_range(1..self.w);
                if o >= home {
                    o += 1;
                }
                o
            }
        };
        let x = rng.gen_range(0..100);
        if x < 45 {
            let n = rng.gen_range(5..=15);
            let rollback = rng.gen_range(0..100) == 0;
            let lines = (0..n)
                .map(|j| {
                    let i = if rollback && j == n - 1 {
                        0
                    } else {
                        nurand(rng, self.a_item(), 1, self.items, 11)
                    };
                    let sw = if rng.gen_range(0..100) == 0 {
                        other_w(rng)
                    } else {
                        home
                    };
                    (i, sw, rng.gen_range(1..=10))
                })
                .collect();
            (
                Kind::NewOrder,
                Input::NewOrder {
                    w: home,
                    d,
                    c,
                    lines,
                },
            )
        } else if x < 88 {
            let (cw, cd) = if rng.gen_range(0..100) < 15 {
                (other_w(rng), rng.gen_range(1..=DISTRICTS))
            } else {
                (home, d)
            };
            (
                Kind::Payment,
                Input::Payment {
                    w: home,
                    d,
                    cw,
                    cd,
                    c,
                    amount: rng.gen_range(100..=500_000),
                },
            )
        } else if x < 92 {
            (Kind::OrderStatus, Input::OrderStatus { w: home, d, c })
        } else if x < 96 {
            // Each terminal walks its warehouse's districts in turn.
            *delivery_d = *delivery_d % DISTRICTS + 1;
            (
                Kind::Delivery,
                Input::Delivery {
                    w: home,
                    d: *delivery_d,
                    carrier: rng.gen_range(1..=10),
                },
            )
        } else {
            (
                Kind::StockLevel,
                Input::StockLevel {
                    w: home,
                    d,
                    threshold: rng.gen_range(10..=20),
                },
            )
        }
    }
}

/// Run one attempt. `Ok(true)` if it wrote (a commit was attempted).
/// The contended rows a transaction of this input overwrites: every
/// Payment of a warehouse adds to its year-to-date and to its district's,
/// and every New-Order of a district takes its next order number. A
/// transaction queues for these before it starts (`hold_rows`), so two of
/// them do not start together and throw one away.
fn hot_rows(input: &Input) -> Vec<Vec<u8>> {
    match input {
        Input::Payment { w, d, .. } => vec![k_ware(*w), k_dist(*w, *d)],
        Input::NewOrder { w, d, .. } => vec![k_dist(*w, *d)],
        _ => Vec::new(),
    }
}

/// One attempt at a transaction, holding its hot rows around it if `hold`.
fn attempt(
    cl: &mut ShardedClient,
    input: &Input,
    term: usize,
    seq: u64,
    batch: bool,
    hold: bool,
) -> Result<Option<(Vec<u8>, u64)>, Fail> {
    let rows = if hold { hot_rows(input) } else { Vec::new() };
    if rows.is_empty() {
        return run_txn(cl, input, term, seq, batch);
    }
    let held = cl.hold_rows(&rows);
    let result = run_txn(cl, input, term, seq, batch);
    cl.release_rows(held);
    result
}

fn run_txn(
    cl: &mut ShardedClient,
    input: &Input,
    term: usize,
    seq: u64,
    batch: bool,
) -> Result<Option<(Vec<u8>, u64)>, Fail> {
    let t = cl.begin()?;
    let mut x = Ctx {
        c: cl,
        t,
        seen: HashMap::new(),
        batch,
    };
    match input {
        Input::NewOrder { w, d, c, lines } => {
            let (w, d, c) = (*w, *d, *c);
            // Every row a New-Order reads is named by its input.
            let mut keys = vec![k_ware(w), k_dist(w, d), k_cust(w, d, c)];
            for &(i, sw, _) in lines {
                keys.push(k_item(i));
                keys.push(k_stock(sw, i));
            }
            keys.sort();
            keys.dedup();
            x.fetch(keys)?;
            let _wh = x.need(&k_ware(w))?;
            let mut dist = x.need(&k_dist(w, d))?;
            let o = dist[0];
            dist[0] += 1;
            x.put(&k_dist(w, d), &dist);
            let _cust = x.need(&k_cust(w, d, c))?;
            let mut all_local = 1;
            for (n, &(i, sw, qty)) in lines.iter().enumerate() {
                let Some(item) = x.get(&k_item(i))? else {
                    return Err(Fail::UserAbort);
                };
                let mut s = x.need(&k_stock(sw, i))?;
                s[0] = if s[0] >= qty + 10 {
                    s[0] - qty
                } else {
                    s[0] - qty + 91
                };
                s[1] += qty;
                s[2] += 1;
                if sw != w {
                    s[3] += 1;
                    all_local = 0;
                }
                x.put(&k_stock(sw, i), &s);
                x.put(
                    &k_line(w, d, o, n as i64 + 1),
                    &[i as i64, sw as i64, qty, qty * item[0], 0],
                );
            }
            x.put(
                &k_order(w, d, o),
                &[c as i64, lines.len() as i64, 0, all_local],
            );
            x.put(&k_new(w, d, o), &[1]);
            x.put(&k_last(w, d, c), &[o]);
        }
        Input::Payment {
            w,
            d,
            cw,
            cd,
            c,
            amount,
        } => {
            x.fetch(vec![k_ware(*w), k_dist(*w, *d), k_cust(*cw, *cd, *c)])?;
            let mut wh = x.need(&k_ware(*w))?;
            wh[0] += amount;
            x.put(&k_ware(*w), &wh);
            let mut dist = x.need(&k_dist(*w, *d))?;
            dist[1] += amount;
            x.put(&k_dist(*w, *d), &dist);
            let mut cust = x.need(&k_cust(*cw, *cd, *c))?;
            cust[0] -= amount;
            cust[1] += amount;
            cust[2] += 1;
            x.put(&k_cust(*cw, *cd, *c), &cust);
            x.put(
                &k_hist(*w, term, seq),
                &[*cw as i64, *cd as i64, *c as i64, *d as i64, *amount],
            );
        }
        Input::OrderStatus { w, d, c } => {
            x.fetch(vec![k_cust(*w, *d, *c), k_last(*w, *d, *c)])?;
            let _cust = x.need(&k_cust(*w, *d, *c))?;
            if let Some(last) = x.get(&k_last(*w, *d, *c))? {
                let ord = x.need(&k_order(*w, *d, last[0]))?;
                x.fetch((1..=ord[1]).map(|n| k_line(*w, *d, last[0], n)).collect())?;
                for n in 1..=ord[1] {
                    x.need(&k_line(*w, *d, last[0], n))?;
                }
            }
        }
        Input::Delivery { w, d, carrier } => {
            let (w, d) = (*w, *d);
            let mut q = x.need(&k_deliv(w, d))?;
            let o = q[0];
            x.fetch(vec![k_new(w, d, o), k_order(w, d, o)])?;
            // Is there an undelivered order?
            if x.get(&k_new(w, d, o))?.is_some() {
                x.t.delete(&k_new(w, d, o));
                let mut ord = x.need(&k_order(w, d, o))?;
                ord[2] = *carrier;
                x.put(&k_order(w, d, o), &ord);
                let mut keys: Vec<Vec<u8>> = (1..=ord[1]).map(|n| k_line(w, d, o, n)).collect();
                keys.push(k_cust(w, d, ord[0] as u32));
                x.fetch(keys)?;
                let mut total = 0;
                for n in 1..=ord[1] {
                    let mut l = x.need(&k_line(w, d, o, n))?;
                    total += l[3];
                    l[4] = 1;
                    x.put(&k_line(w, d, o, n), &l);
                }
                let c = ord[0] as u32;
                let mut cust = x.need(&k_cust(w, d, c))?;
                cust[0] += total;
                cust[3] += 1;
                x.put(&k_cust(w, d, c), &cust);
                q[0] += 1;
                x.put(&k_deliv(w, d), &q);
            }
        }
        Input::StockLevel { w, d, threshold } => {
            let dist = x.need(&k_dist(*w, *d))?;
            let next = dist[0];
            let mut items = BTreeSet::new();
            let orders = (next - 20).max(1)..next;
            x.fetch(orders.clone().map(|o| k_order(*w, *d, o)).collect())?;
            let mut lines = Vec::new();
            for o in orders.clone() {
                // An order whose New-Order is still committing may not be
                // visible yet at this snapshot.
                if let Some(ord) = x.get(&k_order(*w, *d, o))? {
                    lines.extend((1..=ord[1]).map(|n| k_line(*w, *d, o, n)));
                }
            }
            x.fetch(lines)?;
            for o in orders {
                if let Some(ord) = x.get(&k_order(*w, *d, o))? {
                    for n in 1..=ord[1] {
                        items.insert(x.need(&k_line(*w, *d, o, n))?[0] as u32);
                    }
                }
            }
            x.fetch(items.iter().map(|&i| k_stock(*w, i)).collect())?;
            let mut low = 0;
            for i in items {
                if x.need(&k_stock(*w, i))?[0] < *threshold {
                    low += 1;
                }
            }
            let _ = low;
        }
    }
    let Ctx { c, t, .. } = x;
    let start_ts = t.start_ts;
    let Some(primary) = t.primary().map(|p| p.to_vec()) else {
        return Ok(None);
    };
    c.commit(t)?;
    Ok(Some((primary, start_ts)))
}

// ---- load ----------------------------------------------------------------------

fn commit_rows(cl: &mut ShardedClient, rows: Vec<(Vec<u8>, Vec<u8>)>) {
    for attempt in 0.. {
        let mut t = cl.begin().expect("timestamp");
        for (k, v) in &rows {
            t.put(k, v);
        }
        let primary = t.primary().unwrap().to_vec();
        let start = t.start_ts;
        match cl.commit(t) {
            Ok(_) => return,
            Err(e) => {
                if let Ok(Some(_)) = cl.txn_outcome(&primary, start) {
                    return;
                }
                assert!(attempt < 20, "load failed: {e}");
                thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

fn load(map: &ShardMap, wl: &Workload) {
    let mut jobs: Vec<Vec<(Vec<u8>, Vec<u8>)>> = Vec::new();
    let mut batch = Vec::new();
    let mut flush = |batch: &mut Vec<(Vec<u8>, Vec<u8>)>, force: bool| {
        if batch.len() >= 1000 || (force && !batch.is_empty()) {
            jobs.push(std::mem::take(batch));
        }
    };
    let mut rng = StdRng::seed_from_u64(42);
    for i in 1..=wl.items {
        batch.push((k_item(i), enc(&[rng.gen_range(100..=10_000)])));
        flush(&mut batch, false);
    }
    flush(&mut batch, true);
    for w in 1..=wl.w {
        batch.push((k_ware(w), enc(&[W_YTD0, rng.gen_range(0..=2000)])));
        for d in 1..=DISTRICTS {
            batch.push((k_dist(w, d), enc(&[1, D_YTD0, rng.gen_range(0..=2000)])));
            batch.push((k_deliv(w, d), enc(&[1])));
            for c in 1..=wl.customers {
                batch.push((
                    k_cust(w, d, c),
                    enc(&[-1000, 1000, 1, 0, rng.gen_range(0..=5000)]),
                ));
                flush(&mut batch, false);
            }
        }
        for i in 1..=wl.items {
            batch.push((k_stock(w, i), enc(&[rng.gen_range(10..=100), 0, 0, 0])));
            flush(&mut batch, false);
        }
        flush(&mut batch, true);
    }
    let jobs = Mutex::new(jobs);
    thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                let mut cl = ShardedClient::new(map.clone());
                cl.timeout = Duration::from_secs(30);
                loop {
                    let Some(rows) = jobs.lock().unwrap().pop() else {
                        return;
                    };
                    commit_rows(&mut cl, rows);
                }
            });
        }
    });
}

// ---- run -----------------------------------------------------------------------

#[derive(Default)]
struct TermStats {
    committed: BTreeMap<Kind, u64>,
    committed_in_window: BTreeMap<Kind, u64>,
    conflicts: BTreeMap<Kind, u64>,
    /// Conflicts by what refused the attempt ([`conflict_cause`]).
    conflict_causes: BTreeMap<(Kind, String), u64>,
    user_aborts: u64,
    unknown: u64,
    gave_up: u64,
    corrupt: Vec<String>,
    lat: BTreeMap<Kind, Histogram<u64>>,
    /// New-Order commits per (w, d), for the consistency check.
    new_orders: BTreeMap<(u32, u32), u64>,
    /// Where each kind's time went, over every attempt of the run.
    phases: BTreeMap<Kind, Phases>,
}

/// Client-side time of one kind, summed over all its attempts (committed
/// or not) and the backoff between them.
#[derive(Default)]
struct Phases {
    attempts: u64,
    commits: u64,
    /// Wall time of all attempts, and the backoff sleeps between them.
    wall: Duration,
    backoff: Duration,
    txn: TxnStats,
}

impl Phases {
    fn add(&mut self, o: &Phases) {
        self.attempts += o.attempts;
        self.commits += o.commits;
        self.wall += o.wall;
        self.backoff += o.backoff;
        self.txn.add(&o.txn);
    }

    /// Mean milliseconds per committed transaction, by phase. `other` is
    /// what the phases do not cover: the driver's own work and routing.
    fn json(&self) -> serde_json::Value {
        let n = self.commits.max(1) as f64;
        let ms = |d: Duration| (d.as_secs_f64() * 1000.0 / n * 1000.0).round() / 1000.0;
        let t = &self.txn;
        let covered = t.tso + t.read + t.prewrite + t.commit + t.rollback + t.hold;
        let other = self.wall.saturating_sub(covered);
        serde_json::json!({
            "commits": self.commits,
            "attempts": self.attempts,
            "ms_per_commit": {
                "total": ms(self.wall + self.backoff),
                "tso": ms(t.tso),
                "read_excluding_lock_wait": ms(t.read.saturating_sub(t.lock_wait)),
                "lock_wait": ms(t.lock_wait),
                "prewrite": ms(t.prewrite),
                "commit": ms(t.commit),
                "rollback": ms(t.rollback),
                "hold": ms(t.hold),
                "backoff": ms(self.backoff),
                "other": ms(other),
            },
            "per_commit": {
                "tso_calls": t.tso_calls as f64 / n,
                "reads": t.reads as f64 / n,
                "read_rounds": t.read_rounds as f64 / n,
                "lock_waits": t.lock_waits as f64 / n,
                "prewrite_groups": t.prewrite_groups as f64 / n,
                "commit_requests": t.commit_requests as f64 / n,
                "holds": t.holds as f64 / n,
                "holds_missed": t.holds_missed as f64 / n,
            },
        })
    }
}

fn hist() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 600_000_000, 3).unwrap()
}

#[allow(clippy::too_many_arguments)]
fn terminal(
    term: usize,
    map: ShardMap,
    wl: Arc<Workload>,
    seed: u64,
    stop: Arc<AtomicBool>,
    window: Arc<Mutex<Option<(Instant, Instant)>>>,
    nice: u32,
    batch: bool,
    hold: bool,
) -> TermStats {
    if nice > 0 {
        renice_self(nice);
    }
    let mut rng = StdRng::seed_from_u64(seed ^ (term as u64).wrapping_mul(0x9e37_79b9));
    let mut cl = ShardedClient::new(map);
    cl.timeout = Duration::from_secs(10);
    let home = (term as u32 % wl.w) + 1;
    let mut st = TermStats::default();
    let mut deliv_d = rng.gen_range(0..DISTRICTS);
    let mut seq = 0u64;
    while !stop.load(Ordering::Relaxed) {
        let (kind, input) = wl.input(&mut rng, home, &mut deliv_d);
        let t0 = Instant::now();
        let mut tries = 0;
        loop {
            seq += 1;
            tries += 1;
            let (before, a0) = (cl.stats, Instant::now());
            cl.last_conflict = None;
            let result = attempt(&mut cl, &input, term, seq, batch, hold);
            let ph = st.phases.entry(kind).or_default();
            ph.attempts += 1;
            ph.wall += a0.elapsed();
            ph.txn.add(&cl.stats.since(&before));
            if result.is_ok() {
                ph.commits += 1;
            }
            match result {
                Ok(_) => {
                    let us = t0.elapsed().as_micros() as u64;
                    st.lat
                        .entry(kind)
                        .or_insert_with(hist)
                        .record(us.max(1))
                        .ok();
                    *st.committed.entry(kind).or_default() += 1;
                    if window
                        .lock()
                        .unwrap()
                        .is_some_and(|(a, b)| t0 >= a && Instant::now() <= b)
                    {
                        *st.committed_in_window.entry(kind).or_default() += 1;
                    }
                    if let Input::NewOrder { w, d, .. } = &input {
                        *st.new_orders.entry((*w, *d)).or_default() += 1;
                    }
                    break;
                }
                Err(Fail::Conflict) => {
                    *st.conflicts.entry(kind).or_default() += 1;
                    let cause = conflict_cause(cl.last_conflict.take());
                    *st.conflict_causes.entry((kind, cause)).or_default() += 1;
                    if tries > 200 {
                        st.gave_up += 1;
                        break;
                    }
                    let b0 = Instant::now();
                    thread::sleep(Duration::from_micros(
                        rng.gen_range(0..(200 * tries.min(20))),
                    ));
                    st.phases.entry(kind).or_default().backoff += b0.elapsed();
                }
                Err(Fail::UserAbort) => {
                    st.user_aborts += 1;
                    break;
                }
                Err(Fail::Client(e)) => {
                    // The commit may or may not have happened. The
                    // consistency check allows that many extra orders.
                    st.unknown += 1;
                    eprintln!("terminal {term}: {kind:?}: {e}");
                    break;
                }
                Err(Fail::Corrupt(s)) => {
                    st.corrupt.push(format!("{kind:?}: {s}"));
                    break;
                }
            }
        }
    }
    st
}

fn pct(h: &Histogram<u64>, p: f64) -> f64 {
    h.value_at_quantile(p) as f64 / 1000.0
}

/// TPC-C consistency conditions (the subset that holds for this schema),
/// read at one snapshot. Returns the violations.
fn check(
    map: &ShardMap,
    wl: &Workload,
    new_orders: &BTreeMap<(u32, u32), u64>,
    unknown: u64,
) -> (Vec<String>, serde_json::Value) {
    let mut cl = ShardedClient::new(map.clone());
    cl.timeout = Duration::from_secs(30);
    let t = cl.begin().expect("timestamp");
    let mut bad = Vec::new();
    let get = |cl: &mut ShardedClient, k: &[u8]| -> Option<Vec<i64>> {
        cl.txn_get(&t, k).expect("read").map(|v| dec(&v))
    };
    let mut orders_total = 0i64;
    let mut delivered_total = 0i64;
    for w in 1..=wl.w {
        let wh = get(&mut cl, &k_ware(w)).expect("warehouse");
        let mut dsum = 0;
        for d in 1..=DISTRICTS {
            let dist = get(&mut cl, &k_dist(w, d)).expect("district");
            dsum += dist[1] - D_YTD0;
            let next = dist[0];
            let q = get(&mut cl, &k_deliv(w, d)).expect("deliv")[0];
            orders_total += next - 1;
            delivered_total += q - 1;
            // Condition 2: the newest order is next - 1.
            if next > 1 && get(&mut cl, &k_order(w, d, next - 1)).is_none() {
                bad.push(format!("w{w} d{d}: order {} missing", next - 1));
            }
            if get(&mut cl, &k_order(w, d, next)).is_some() {
                bad.push(format!("w{w} d{d}: order {next} exists past next_o_id"));
            }
            // Condition 3: New-Order rows are exactly the undelivered
            // orders [q, next).
            for o in (q - 3).max(1)..q {
                if get(&mut cl, &k_new(w, d, o)).is_some() {
                    bad.push(format!("w{w} d{d}: delivered order {o} still in new-order"));
                }
            }
            for o in q..next {
                if get(&mut cl, &k_new(w, d, o)).is_none() {
                    bad.push(format!("w{w} d{d}: undelivered order {o} not in new-order"));
                }
            }
            // Condition 4-ish: the last few orders have exactly ol_cnt lines.
            for o in (next - 5).max(1)..next {
                let ord = get(&mut cl, &k_order(w, d, o)).unwrap_or_default();
                if ord.is_empty() {
                    continue;
                }
                for n in 1..=ord[1] {
                    match get(&mut cl, &k_line(w, d, o, n)) {
                        None => bad.push(format!("w{w} d{d} o{o}: line {n} missing")),
                        Some(l) if (o < q) != (l[4] == 1) => {
                            bad.push(format!("w{w} d{d} o{o}: line {n} delivery flag {}", l[4]))
                        }
                        _ => {}
                    }
                }
                if get(&mut cl, &k_line(w, d, o, ord[1] + 1)).is_some() {
                    bad.push(format!("w{w} d{d} o{o}: extra line"));
                }
            }
            // Acknowledged New-Orders all present (unknown outcomes may add).
            let acked = *new_orders.get(&(w, d)).unwrap_or(&0) as i64;
            if next - 1 < acked || next - 1 > acked + unknown as i64 {
                bad.push(format!(
                    "w{w} d{d}: {} orders stored, {acked} acknowledged, {unknown} unknown",
                    next - 1
                ));
            }
        }
        // Condition 1: W_YTD = sum(D_YTD).
        if wh[0] - W_YTD0 != dsum {
            bad.push(format!(
                "w{w}: warehouse ytd {} != district sum {dsum}",
                wh[0] - W_YTD0
            ));
        }
    }
    (
        bad,
        serde_json::json!({ "orders": orders_total, "delivered": delivered_total }),
    )
}

fn main() {
    let args = Args::parse();
    let rkv = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .join("rkv");
    assert!(rkv.exists(), "build rkv first: {}", rkv.display());
    let tmp;
    let dir = match &args.dir {
        Some(d) => d.clone(),
        None => {
            tmp = tempfile::tempdir().unwrap();
            tmp.path().to_path_buf()
        }
    };
    let load_before = loadavg();
    let founders: Vec<String> = (1..=3.min(args.nodes))
        .map(|i| format!("{i}={}", addr(args.base_port, i)))
        .collect();
    let mut procs: Vec<Proc> = Vec::new();
    for i in 1..=3.min(args.nodes) {
        procs.push(spawn(
            &rkv,
            &dir,
            i,
            &founders,
            false,
            args.no_sync,
            args.shared_flush,
        ));
    }
    let nodes: BTreeMap<u64, String> = (1..=3.min(args.nodes))
        .map(|i| (i, addr(args.base_port, i)))
        .collect();
    let mut admin = Admin::new(ShardMap::single(nodes));
    // Wait for shard 0's leader.
    let deadline = Instant::now() + Duration::from_secs(30);
    while admin.leader(0).is_err() {
        assert!(Instant::now() < deadline, "no leader for shard 0");
        thread::sleep(Duration::from_millis(100));
    }
    // One shard per `per_shard` warehouses (items stay in shard 0).
    let mut w = 1;
    while w <= args.warehouses {
        admin.split(format!("w{w:04}/").as_bytes()).expect("split");
        w += args.per_shard;
    }
    for i in 4..=args.nodes {
        let mut peers = founders.clone();
        peers.push(format!("{i}={}", addr(args.base_port, i)));
        procs.push(spawn(
            &rkv,
            &dir,
            i,
            &peers,
            true,
            args.no_sync,
            args.shared_flush,
        ));
        admin.add_node(i, &addr(args.base_port, i));
    }
    thread::sleep(Duration::from_millis(500));
    let moves = admin.rebalance().expect("rebalance");
    let map = admin.map.clone();
    eprintln!(
        "{} nodes, {} shards, {} replica moves",
        args.nodes,
        map.shards.len(),
        moves.len()
    );

    let wl = Arc::new(Workload {
        w: args.warehouses,
        customers: args.customers,
        items: args.items,
    });
    let t = Instant::now();
    load(&map, &wl);
    let load_secs = t.elapsed().as_secs_f64();
    eprintln!("loaded in {load_secs:.1} s");

    let stop = Arc::new(AtomicBool::new(false));
    let window = Arc::new(Mutex::new(None));
    let handles: Vec<_> = (0..args.terminals)
        .map(|term| {
            let (map, wl, stop, window) = (map.clone(), wl.clone(), stop.clone(), window.clone());
            let (seed, nice, batch) = (args.seed, args.terminal_nice, !args.single_reads);
            let hold = !args.no_row_holds;
            thread::spawn(move || terminal(term, map, wl, seed, stop, window, nice, batch, hold))
        })
        .collect();
    thread::sleep(Duration::from_secs(args.warmup));
    let reads0 = server_reads(&map);
    let rq_stop = Arc::new(AtomicBool::new(false));
    let rq = {
        let s = rq_stop.clone();
        thread::spawn(move || run_queue(s))
    };
    let flushes_start = shared_flushes(&dir);
    let w0 = Instant::now();
    *window.lock().unwrap() = Some((w0, w0 + Duration::from_secs(args.duration)));
    let load_during = {
        thread::sleep(Duration::from_secs(args.duration / 2));
        let l = loadavg();
        thread::sleep(Duration::from_secs(args.duration - args.duration / 2));
        l
    };
    let window_secs = w0.elapsed().as_secs_f64();
    let flushes_end = shared_flushes(&dir);
    let reads = server_reads(&map).since(&reads0);
    rq_stop.store(true, Ordering::Relaxed);
    stop.store(true, Ordering::Relaxed);
    let run_queue = rq.join().unwrap();
    let mut all = TermStats::default();
    for h in handles {
        let s = h.join().unwrap();
        for (k, v) in s.committed {
            *all.committed.entry(k).or_default() += v;
        }
        for (k, v) in s.committed_in_window {
            *all.committed_in_window.entry(k).or_default() += v;
        }
        for (k, v) in s.conflicts {
            *all.conflicts.entry(k).or_default() += v;
        }
        for (k, v) in s.conflict_causes {
            *all.conflict_causes.entry(k).or_default() += v;
        }
        for (k, v) in s.new_orders {
            *all.new_orders.entry(k).or_default() += v;
        }
        for (k, h) in s.lat {
            all.lat.entry(k).or_insert_with(hist).add(&h).unwrap();
        }
        for (k, p) in &s.phases {
            all.phases.entry(*k).or_default().add(p);
        }
        all.user_aborts += s.user_aborts;
        all.unknown += s.unknown;
        all.gave_up += s.gave_up;
        all.corrupt.extend(s.corrupt);
    }
    let (violations, totals) = check(&map, &wl, &all.new_orders, all.unknown);
    let minutes = args.duration as f64 / 60.0;
    let no = *all.committed_in_window.get(&Kind::NewOrder).unwrap_or(&0);
    let tpmc = no as f64 / minutes;
    let per_kind: serde_json::Value = KINDS
        .iter()
        .map(|k| {
            let h = all.lat.get(k);
            (
                k.name().to_string(),
                serde_json::json!({
                    "committed_in_window": all.committed_in_window.get(k).unwrap_or(&0),
                    "committed": all.committed.get(k).unwrap_or(&0),
                    "conflict_retries": all.conflicts.get(k).unwrap_or(&0),
                    "conflict_causes": all
                        .conflict_causes
                        .iter()
                        .filter(|((kind, _), _)| kind == k)
                        .map(|((_, cause), n)| (cause.clone(), serde_json::json!(n)))
                        .collect::<serde_json::Map<_, _>>(),
                    "p50_ms": h.map(|h| pct(h, 0.5)),
                    "p90_ms": h.map(|h| pct(h, 0.9)),
                    "p99_ms": h.map(|h| pct(h, 0.99)),
                }),
            )
        })
        .collect::<serde_json::Map<_, _>>()
        .into();
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let rec = serde_json::json!({
        "timestamp": ts,
        "nodes": args.nodes,
        "shards": map.shards.len(),
        "replication": 3.min(args.nodes),
        "warehouses": args.warehouses,
        "terminals": args.terminals,
        "terminal_nice": args.terminal_nice,
        "batched_reads": !args.single_reads,
        "row_holds": !args.no_row_holds,
        "customers_per_district": args.customers,
        "items": args.items,
        "fsync": !args.no_sync,
        "shared_flush": args.shared_flush,
        "shared_flushes_in_window": flushes_end - flushes_start,
        "warmup_secs": args.warmup,
        "duration_secs": args.duration,
        "load_secs": load_secs,
        "tpmc_equivalent": tpmc,
        "transactions_per_sec": all.committed_in_window.values().sum::<u64>() as f64 / args.duration as f64,
        "per_kind": per_kind,
        // Client-side breakdown over the whole run (warmup included).
        "phases": KINDS
            .iter()
            .filter_map(|k| all.phases.get(k).map(|p| (k.name().to_string(), p.json())))
            .collect::<serde_json::Map<_, _>>(),
        // Server-side, over the measured window: where every replica's
        // reads spent their time (`ReadStats`), and the run queue.
        "server_reads": server_reads_json(&reads, window_secs),
        "run_queue": run_queue,
        "new_order_user_rollbacks": all.user_aborts,
        "unknown_outcomes": all.unknown,
        "gave_up_after_retries": all.gave_up,
        "workload_errors": all.corrupt,
        "consistency_violations": violations,
        "totals": totals,
        "machine": {
            "load_before": load_before,
            "load_mid_run": load_during,
            "load_after": loadavg(),
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
        },
    });
    fs::create_dir_all(&args.out).unwrap();
    let path = args.out.join(format!("{ts}.json"));
    fs::write(&path, serde_json::to_string_pretty(&rec).unwrap()).unwrap();
    eprintln!("{}", serde_json::to_string_pretty(&rec).unwrap());
    eprintln!("report: {}", path.display());
    drop(procs);
    let ok = violations.is_empty() && rec["workload_errors"].as_array().unwrap().is_empty();
    if !ok {
        eprintln!("CONSISTENCY VIOLATIONS");
        std::process::exit(2);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lsm::replicated::txn::Lock;

    /// TPC-C's latencies (microseconds) report a bucket's upper edge too,
    /// 1 us wide below 2,048 us and at most 1/1024 of its lower edge above.
    #[test]
    fn percentiles_are_the_upper_edge_of_a_bucket_at_most_a_1024th_wide() {
        let mut h = hist();
        // 14,000,123 us falls in 13,991,936..=14,000,127 (8,192 us wide).
        h.record(14_000_123).unwrap();
        assert_eq!(h.value_at_quantile(0.99), 14_000_127);
        assert_eq!(h.lowest_equivalent(14_000_123), 13_991_936);
        assert_eq!(pct(&h, 0.99), 14_000.127);
        for v in (0..29)
            .map(|k| 1u64 << k)
            .flat_map(|p| [p, p + 1, p * 3 / 2, 2 * p - 1])
        {
            let (lo, hi) = (h.lowest_equivalent(v), h.highest_equivalent(v));
            assert!(lo <= v && v <= hi, "{v}");
            if v < 2_048 {
                assert_eq!(hi - lo + 1, 1, "{v}");
            } else {
                assert!((hi - lo + 1) * 1024 <= lo, "{v}: {lo}..={hi}");
            }
        }
    }

    #[test]
    fn a_transactions_own_write_wins_over_a_row_read_ahead() {
        let snapshot = Some(b"10".to_vec());
        let written = Some(b"9".to_vec());
        let deleted: Option<Vec<u8>> = None;
        // Read ahead, then written: the write is what a later read sees.
        assert_eq!(known(Some(&written), Some(&snapshot)), Some(&written));
        // A delete is a write too: the row reads as absent, not as the
        // snapshot's value.
        assert_eq!(known(Some(&deleted), Some(&snapshot)), Some(&deleted));
        // Not written: the row read ahead, present or absent.
        assert_eq!(known(None, Some(&snapshot)), Some(&snapshot));
        assert_eq!(known(None, Some(&deleted)), Some(&deleted));
        // Written but never read ahead, and neither: ask the store.
        assert_eq!(known(Some(&written), None), Some(&written));
        assert_eq!(known(None, None), None);
    }

    #[test]
    fn a_conflict_is_counted_under_its_table_and_cause() {
        let keys: [(Vec<u8>, &str); 11] = [
            (k_ware(3), "warehouse"),
            (k_dist(3, 7), "district"),
            (k_deliv(3, 7), "delivery cursor"),
            (k_cust(3, 7, 42), "customer"),
            (k_last(3, 7, 42), "customer by name"),
            (k_stock(3, 99), "stock"),
            (k_order(3, 7, 5), "order"),
            (k_new(3, 7, 5), "new-order"),
            (k_line(3, 7, 5, 1), "order line"),
            (k_hist(3, 2, 9), "history"),
            (k_item(99), "item"),
        ];
        for (key, table) in keys {
            assert_eq!(table_of(&key), table);
            let newer = Outcome::Conflict {
                key: key.clone(),
                commit_ts: 9,
            };
            assert_eq!(
                conflict_cause(Some(newer)),
                format!("{table}: newer commit")
            );
            let lock = Lock {
                start_ts: 1,
                ttl: 1,
                primary: key.clone(),
            };
            let locked = Outcome::Locked { key, lock };
            assert_eq!(conflict_cause(Some(locked)), format!("{table}: locked"));
        }
        assert_eq!(table_of(b"zz"), "other");
        let payment = Input::Payment {
            w: 3,
            d: 7,
            cw: 4,
            cd: 1,
            c: 42,
            amount: 5,
        };
        assert_eq!(hot_rows(&payment), vec![k_ware(3), k_dist(3, 7)]);
        let new_order = Input::NewOrder {
            w: 3,
            d: 7,
            c: 42,
            lines: vec![(1, 4, 1)],
        };
        assert_eq!(hot_rows(&new_order), vec![k_dist(3, 7)]);
        let status = Input::OrderStatus { w: 3, d: 7, c: 42 };
        assert!(hot_rows(&status).is_empty());
        assert_eq!(conflict_cause(None), "other");
        assert_eq!(conflict_cause(Some(Outcome::Aborted)), "other");
    }
}

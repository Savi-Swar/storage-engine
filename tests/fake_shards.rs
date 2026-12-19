//! A scan whose cursor lands in a hole of the client's map, against fake
//! shards that answer from a script. The scan must fill the hole from the
//! shards' replies or fail; it must never return the rows it has as if
//! they were all.
//!
//! Also the transactional paths of the retired-shard rule: a stale reply
//! naming a retired shard, refused, must move the client to the answering
//! shard's next replica (a held row's call and the batched snapshot read). (A lagging replica that was not a merge's parent can
//! open such a hole, results/2026-12-19-stale-descriptor, P1b; there the
//! scan timed out on the lagging replica before it reached the hole.)

use lsm::replicated::shard::shard_addr;
use lsm::replicated::transport::{read_frame, write_frame, TAG_REQUEST, TAG_RESPONSE};
use lsm::replicated::txn::{Outcome, Read, TxnOp, TxnReply};
use lsm::replicated::{
    Request, RequestKind, Response, ResponseBody, ShardDesc, ShardMap, ShardedClient,
};
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

mod common;
use common::free_bases;

type Script = fn(&RequestKind, &str) -> ResponseBody;

/// A fake replica of `shard` on the node at `base`, answering `script`.
fn fake(base: &str, shard: u64, script: Script) {
    let b = base.to_string();
    serve(&shard_addr(base, shard).unwrap(), move |kind| {
        script(kind, &b)
    });
}

/// Answers every request at `addr` with `reply`.
fn serve(addr: &str, reply: impl Fn(&RequestKind) -> ResponseBody + Send + Sync + 'static) {
    let listener = TcpListener::bind(addr).unwrap();
    let reply = Arc::new(reply);
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let Ok(mut s) = s else { return };
            let reply = reply.clone();
            std::thread::spawn(move || {
                while let Ok((tag, payload)) = read_frame(&mut s) {
                    assert_eq!(tag, TAG_REQUEST);
                    let req = Request::decode(&payload).unwrap();
                    let body = reply(&req.kind);
                    let r = Response { id: req.id, body };
                    if write_frame(&mut s, TAG_RESPONSE, &r.encode()).is_err() {
                        return;
                    }
                }
            });
        }
    });
}

fn kvs(keys: &[&str]) -> ResponseBody {
    ResponseBody::Kvs(
        keys.iter()
            .map(|k| (k.as_bytes().to_vec(), b"v".to_vec()))
            .collect(),
    )
}

/// A client map with shard 0 `[.., m)` and shard 5 `[t, ..)`: a hole at
/// `[m, t)`. Built from a map, so no shard counts as retired.
fn holed_client(base: &str) -> ShardedClient {
    let nodes: BTreeMap<u64, String> = [(1, base.to_string())].into();
    let mut map = ShardMap::single(nodes);
    map.shards = vec![
        ShardDesc {
            id: 0,
            start: vec![],
            end: b"m".to_vec(),
            replicas: vec![1],
        },
        ShardDesc {
            id: 5,
            start: b"t".to_vec(),
            end: vec![],
            replicas: vec![1],
        },
    ];
    map.next_id = 6;
    let mut c = ShardedClient::new(map);
    c.timeout = Duration::from_secs(3);
    c
}

fn shard5(kind: &RequestKind, _: &str) -> ResponseBody {
    match kind {
        RequestKind::Scan { start, .. } if start.as_slice() >= b"t".as_slice() => kvs(&["u", "w"]),
        other => ResponseBody::Error(format!("shard 5 asked {other:?}")),
    }
}

#[test]
fn a_scan_into_a_hole_follows_the_reply_that_fills_it() {
    let base = free_bases(1, 6)[&1].clone();
    // Shard 0 serves its own range, and for the hole names shard 3, which
    // a split gave `[m, t)`.
    fake(&base, 0, |kind, base| match kind {
        RequestKind::Scan { start, end, .. }
            if start.as_slice() < b"m".as_slice() && end.as_slice() == b"m" =>
        {
            kvs(&["a", "b"])
        }
        RequestKind::Scan { .. } => ResponseBody::WrongShard {
            shard: 3,
            start: b"m".to_vec(),
            end: b"t".to_vec(),
            addrs: vec![shard_addr(base, 3).unwrap()],
        },
        other => ResponseBody::Error(format!("shard 0 asked {other:?}")),
    });
    fake(&base, 3, |kind, _| match kind {
        RequestKind::Scan { start, end, .. }
            if start.as_slice() == b"m" && end.as_slice() == b"t" =>
        {
            kvs(&["n", "o"])
        }
        other => ResponseBody::Error(format!("shard 3 asked {other:?}")),
    });
    fake(&base, 5, shard5);
    let mut c = holed_client(&base);
    let rows = c.scan(b"", None, 1000).unwrap();
    let keys: Vec<String> = rows
        .iter()
        .map(|(k, _)| String::from_utf8_lossy(k).into_owned())
        .collect();
    assert_eq!(keys, ["a", "b", "n", "o", "u", "w"]);
}

#[test]
fn a_scan_into_a_hole_nobody_fills_fails_rather_than_answering_short() {
    let base = free_bases(1, 6)[&1].clone();
    // Shard 0 only ever describes its own range: the hole stays a hole.
    fake(&base, 0, |kind, base| match kind {
        RequestKind::Scan { start, end, .. }
            if start.as_slice() < b"m".as_slice() && end.as_slice() == b"m" =>
        {
            kvs(&["a", "b"])
        }
        RequestKind::Scan { .. } => ResponseBody::WrongShard {
            shard: 0,
            start: vec![],
            end: b"m".to_vec(),
            addrs: vec![shard_addr(base, 0).unwrap()],
        },
        other => ResponseBody::Error(format!("shard 0 asked {other:?}")),
    });
    fake(&base, 5, shard5);
    let mut c = holed_client(&base);
    let r = c.scan(b"", None, 1000);
    assert!(
        r.is_err(),
        "a scan with a hole in its map answered {:?}",
        r.map(|rows| rows.len())
    );
    // Bounded on both sides of the hole too.
    let r = c.scan(b"a", Some(b"v"), 1000);
    assert!(r.is_err(), "{:?}", r.map(|rows| rows.len()));
}

/// A client connected through a fake meta group whose map has one shard,
/// 0, on nodes 1 and 2, and `next_id` 2: shard 1 was merged away. Node 1
/// lags the merge and answers shard 0's requests naming shard 1; node 2
/// is current. A fresh client asks node 1 first.
fn lagging_merge_client() -> ShardedClient {
    let b = free_bases(3, 6);
    let nodes: BTreeMap<u64, String> = [(1, b[&1].clone()), (2, b[&2].clone())].into();
    let mut map = ShardMap::single(nodes);
    map.shards = vec![ShardDesc {
        id: 0,
        start: vec![],
        end: vec![],
        replicas: vec![1, 2],
    }];
    map.next_id = 2;
    let json = serde_json::to_vec(&map).unwrap();
    let meta = shard_addr(&b[&3], 0).unwrap();
    serve(&meta, move |kind| match kind {
        RequestKind::MapGet => ResponseBody::Value(Some(json.clone())),
        other => ResponseBody::Error(format!("meta asked {other:?}")),
    });
    let stale1 = shard_addr(&b[&1], 1).unwrap();
    serve(&shard_addr(&b[&1], 0).unwrap(), move |kind| match kind {
        RequestKind::Txn(TxnOp::Tso { .. }) => ResponseBody::Txn(TxnReply::Ts(7)),
        _ => ResponseBody::WrongShard {
            shard: 1,
            start: b"m".to_vec(),
            end: vec![],
            addrs: vec![stale1.clone()],
        },
    });
    serve(&shard_addr(&b[&2], 0).unwrap(), |kind| match kind {
        RequestKind::Txn(TxnOp::Tso { .. }) => ResponseBody::Txn(TxnReply::Ts(7)),
        RequestKind::Txn(TxnOp::Hold { .. }) => ResponseBody::Txn(TxnReply::Outcome(Outcome::Ok)),
        RequestKind::Txn(TxnOp::MultiGet { keys, .. }) => ResponseBody::Txn(TxnReply::Reads(
            keys.iter().map(|k| Read::Value(Some(k.clone()))).collect(),
        )),
        RequestKind::Txn(TxnOp::Get { key, .. }) => {
            ResponseBody::Txn(TxnReply::Read(Read::Value(Some(key.clone()))))
        }
        other => ResponseBody::Error(format!("node 2 asked {other:?}")),
    });
    let mut c = ShardedClient::connect(vec![meta], 0).unwrap();
    c.timeout = Duration::from_secs(3);
    c
}

#[test]
fn a_held_rows_call_refused_for_a_retired_shard_asks_the_next_replica() {
    let mut c = lagging_merge_client();
    let hold = c.hold_rows(&[b"a".to_vec()]);
    assert_eq!(
        (
            c.stats.holds,
            c.stats.holds_missed,
            c.map_stats.retired_hints
        ),
        (1, 0, 1),
        "{:?}",
        c.map_stats
    );
    c.release_rows(hold);
}

#[test]
fn a_batched_snapshot_read_refused_for_a_retired_shard_asks_the_next_replica() {
    let mut c = lagging_merge_client();
    let t = c.begin().unwrap();
    let got = c.txn_get_many(&t, &[b"a".to_vec(), b"b".to_vec()]).unwrap();
    assert_eq!(got, [Some(b"a".to_vec()), Some(b"b".to_vec())]);
    // One stale reply, to the batch: the refusal moved shard 0's client on,
    // so the keys' single reads went to node 2.
    assert_eq!(c.map_stats.retired_hints, 1, "{:?}", c.map_stats);
}

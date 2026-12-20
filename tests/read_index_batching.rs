//! A burst of gets costs one read-index round per server pass, not one per
//! get. The leader answers a `ReadIndex` by broadcasting a heartbeat to
//! every follower, so before Dec 20 a 3-node shard sent two Raft messages
//! per get from its leader (2.01 per get, 10,000 pipelined gets on a Mac);
//! the server now asks once per pass for all the reads it admitted.

mod common;

use common::{free_bases, Cluster};
use lsm::replicated::transport::{read_frame, write_frame, TAG_REQUEST, TAG_RESPONSE};
use lsm::replicated::{
    Admin, Request, RequestKind, Response, ResponseBody, ShardMap, ShardedClient,
};
use std::io::{BufWriter, Write};
use std::time::Duration;

#[test]
fn pipelined_gets_share_read_index_rounds_and_all_see_the_write() {
    let nodes = free_bases(3, 2);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = ShardedClient::new(admin.map.clone());
    c.timeout = Duration::from_secs(20);
    c.put(b"k0", b"v").unwrap();
    let (leader, _) = admin.leader(0).unwrap();
    let addr = admin.map.shard_addr(leader, 0).unwrap();
    let before = admin.status(leader, 0).unwrap().reads;

    const N: u64 = 10_000;
    let s = std::net::TcpStream::connect(&addr).unwrap();
    let mut r = s.try_clone().unwrap();
    let reader = std::thread::spawn(move || {
        let mut wrong = Vec::new();
        for _ in 0..N {
            let (tag, payload) = read_frame(&mut r).unwrap();
            let resp = (tag == TAG_RESPONSE)
                .then(|| Response::decode(&payload))
                .flatten();
            match resp {
                Some(Response {
                    body: ResponseBody::Value(Some(v)),
                    ..
                }) if v == b"v" => {}
                other => wrong.push(format!("{other:?}")),
            }
        }
        wrong
    });
    let mut w = BufWriter::new(s);
    for id in 1..=N {
        let req = Request {
            id,
            kind: RequestKind::Get {
                key: b"k0".to_vec(),
            },
            session: None,
        };
        write_frame(&mut w, TAG_REQUEST, &req.encode()).unwrap();
    }
    w.flush().unwrap();
    let wrong = reader.join().unwrap();
    assert!(
        wrong.is_empty(),
        "{} gets answered wrong: {:?}",
        wrong.len(),
        &wrong[..wrong.len().min(3)]
    );

    let sent = admin
        .status(leader, 0)
        .unwrap()
        .reads
        .since(&before)
        .msgs_out;
    let per_get = sent as f64 / N as f64;
    // One round per get is 2.0 (a heartbeat to each follower). Batches are
    // as large as what a pass finds queued: 0.005 a get on a Mac, 0.22 on a
    // 4-vCPU Linux runner, where the loop keeps up with the socket reader
    // and each pass finds only a few gets.
    assert!(
        per_get < 1.0,
        "the leader sent {sent} Raft messages for {N} gets ({per_get:.3} a get)"
    );
}

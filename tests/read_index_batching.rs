//! A burst of gets costs one read-index round per server pass, not one per
//! get. The leader answers a `ReadIndex` by broadcasting a heartbeat to
//! every follower, so before Dec 20 a 3-node shard sent two Raft messages
//! per get from its leader (2.01 per get, 10,000 pipelined gets on a Mac);
//! the server now asks once per pass for all the reads it admitted.

mod common;

use common::{free_bases, pipeline_resending, Cluster};
use lsm::replicated::{Admin, RequestKind, ResponseBody, ShardMap, ShardedClient};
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
    // The client keeps fewer gets unanswered than the queue bound
    // (admission control, Dec 21), so none is refused here; refusal under a
    // read flood is checked in tests/admission.rs,
    // `a_read_flood_at_a_slowed_leader_is_refused_past_the_queue_bound`.
    let (answers, resent) = pipeline_resending(&addr, N, |_| RequestKind::Get {
        key: b"k0".to_vec(),
    });
    let wrong: Vec<String> = (1..=N as usize)
        .filter(|&id| answers[id] != Some(ResponseBody::Value(Some(b"v".to_vec()))))
        .map(|id| format!("{id}: {:?}", answers[id]))
        .collect();
    eprintln!("{resent} gets resent after Overloaded");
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

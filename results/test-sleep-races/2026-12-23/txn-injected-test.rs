
#[test]
fn injected_a_retry_after_a_leader_move_finds_the_row_free() {
    let (cl, admin) = two_shards();
    let _ = &cl;
    let key = b"a/row".to_vec();
    let mut first = true;
    under_one_leader(&cl, &admin, || {
        if std::mem::take(&mut first) {
            // Injected: move shard 0's leader, then take a hold from the new
            // one that outlasts ROW_HOLD_TTL_MS + 200 ms, and fail.
            let (id, _) = admin.leader(0).unwrap();
            let to = (1..=3).find(|n| *n != id).unwrap();
            let deadline = Instant::now() + Duration::from_secs(20);
            while admin.leader(0).unwrap().0 != to {
                let _ = group(&admin.map, 0).call(RequestKind::TransferLeader { to });
                assert!(Instant::now() < deadline, "no transfer");
                std::thread::sleep(Duration::from_millis(50));
            }
            let mut a = client(&admin.map);
            a.hold_ttl_ms = 6_000;
            let h = a.hold_rows(std::slice::from_ref(&key));
            assert_eq!(h.len(), 1);
            return Err("injected: a hold left behind by a leader move".to_string());
        }
        let mut b = client(&admin.map);
        b.hold_wait_ms = 0;
        let h = b.hold_rows(std::slice::from_ref(&key));
        check!(h.len() == 1, "the row was still held");
        Ok(())
    });
}

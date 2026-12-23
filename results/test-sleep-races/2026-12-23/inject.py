import subprocess, shutil, os, sys, time
# Usage: races_inject.py WORKTREE LABEL [PREFIX] -> one run per injected delay.
wt, label = sys.argv[1], sys.argv[2]
only = sys.argv[3] if len(sys.argv) > 3 else ""
os.chdir(os.path.expanduser(wt))
after = os.path.exists("src/sql/online.rs") and "on_barrier" in open("src/sql/online.rs").read()
COPY=f"/private/tmp/claude-501/s/623662082720/scratchpad/rinj-{label}"; os.makedirs(COPY, exist_ok=True)
def txn_test():
    call = "under_one_leader(&cl, &admin, ||" if after else "under_one_leader(&admin, ||"
    return '''
#[test]
fn injected_a_retry_after_a_leader_move_finds_the_row_free() {
    let (cl, admin) = two_shards();
    let _ = &cl;
    let key = b"a/row".to_vec();
    let mut first = true;
    %s {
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
''' % call
I=[
 ("J1 the splitter sends 200 ms late", "tests/rebalance.rs", "rebalance", "a_write_logged_behind_a_split_is_redirected_not_dropped",
  "                s.call(RequestKind::Split { at, new_shard })\n",
  "                std::thread::sleep(Duration::from_millis(200)); // injected\n                s.call(RequestKind::Split { at, new_shard })\n"),
 ("J2 the index build starts 200 ms late", "tests/sql_schema.rs", "sql_schema", "online_build_waits_for_transactions_older_than_the_index",
  '            s.execute("CREATE INDEX t_v ON t (v)").unwrap();\n            done.store(true, Ordering::Release);',
  '            std::thread::sleep(Duration::from_millis(200)); // injected\n            s.execute("CREATE INDEX t_v ON t (v)").unwrap();\n            done.store(true, Ordering::Release);'),
 ("J3 the writer starts 3.5 s late", "tests/meta_client.rs", "meta_client", "a_shard_without_a_quorum_for_longer_than_the_probe_is_tried_until_it_answers",
  '        let r = c.put(&key(5), b"late");\n',
  '        std::thread::sleep(Duration::from_millis(3_500)); // injected\n        let r = c.put(&key(5), b"late");\n'),
 ("J4 each held read is sent 400 ms late", "tests/merge_held_reads.rs", "merge_held_reads", "a_held_read_served_during_a_merge_waits_for_the_absorbed_rows",
  "            r.rpc_timeout = Duration::from_secs(30);\n            r.call(kind)\n",
  "            r.rpc_timeout = Duration::from_secs(30);\n            std::thread::sleep(Duration::from_millis(400)); // injected\n            r.call(kind)\n"),
 ("J5 a down peer's sender loses nothing and retries every 1 ms", "src/replicated/transport.rs", "meta", "the_map_survives_restarts_and_reaches_a_lagging_replica_by_snapshot",
  "            if conn.is_none() {\n                // Peer down: drop what is queued and back off, so a dead\n                // peer does not burn a core on reconnects.\n                while rx.try_recv().is_ok() {}\n                thread::sleep(Duration::from_millis(50)); // rt-ok: TCP only\n                continue;\n            }\n        }\n        if let Some(c) = conn.as_mut() {\n            if write_frame(c, TAG_RAFT, &payload).is_err() {\n                conn = None;\n            }\n        }\n",
  "        }\n        // injected: lose nothing while the peer is down; retry this payload\n        // (and so keep the queue behind it) until it is written\n        while !stop.load(Ordering::Relaxed) {\n            if let Some(c) = conn.as_mut() {\n                if write_frame(c, TAG_RAFT, &payload).is_ok() {\n                    break;\n                }\n            }\n            thread::sleep(Duration::from_millis(1)); // rt-ok: TCP only\n            conn = connect(addr, Duration::from_millis(200));\n            if cluster != 0 {\n                if let Some(c) = conn.as_mut() {\n                    if hello(c, cluster).ok() != Some(cluster) {\n                        conn = None;\n                    }\n                }\n            }\n        }\n"),
 ("J6 a leader move leaves a 6 s hold", "tests/txn.rs", "txn", "injected_a_retry_after_a_leader_move_finds_the_row_free",
  None, None),
]
I=[i for i in I if i[0].startswith(only)]
for name, f, tbin, test, a, b in I:
    orig=open(f).read()
    if a is None:
        new=orig+txn_test()
    else:
        if orig.count(a)!=1: print("NOT FOUND", name, flush=True); continue
        new=orig.replace(a,b)
    open(f,"w").write(new)
    t0=time.time()
    r=subprocess.run(["timeout","600",os.path.expanduser("~/Projects/bin/guarded"),"cargo","test","--release","--test",tbin,"--",test,"--exact","--nocapture"],capture_output=True,text=True,env={**os.environ,"GUARDED_OWNER":"storage-engine"})
    out=r.stdout+r.stderr
    open(f"{COPY}/{name.split()[0]}.txt","w").write(out)
    built="error[" not in out
    why=[l.strip()[:160] for l in out.splitlines() if "panicked at" in l or l.strip().startswith(("left:","right:")) or "assertion" in l][:3]
    print(f"{label} {'PASSED' if r.returncode==0 else 'FAILED'} rc={r.returncode} {time.time()-t0:.0f}s built={built} {name} :: {why}", flush=True)
    open(f,"w").write(orig); os.utime(f, None)
print("restored:", subprocess.run(["git","status","--porcelain"],capture_output=True,text=True).stdout or "clean")

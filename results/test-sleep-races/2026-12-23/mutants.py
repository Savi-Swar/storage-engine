import subprocess, shutil, os, sys, time, importlib.util
os.chdir(os.path.expanduser("~/Projects/.storage-session-tools/wt-races"))
spec=importlib.util.spec_from_file_location("inj","/private/tmp/claude-501/s/623662082720/scratchpad/races_inject.py")
COPY="/private/tmp/claude-501/s/623662082720/scratchpad/rmut"; os.makedirs(COPY, exist_ok=True)
SRV="src/replicated/server.rs"; CLI="src/replicated/client.rs"; SQL="src/sql/online.rs"
FILES=[SRV,CLI,SQL,"tests/txn.rs"]
key=lambda f: os.path.join(COPY, f.replace("/","__"))
for f in FILES: shutil.copy(f, key(f))
TXN_TEST=open("/private/tmp/claude-501/s/623662082720/scratchpad/txn_injected_after.rs").read()
M=[
 ("K1 a write logged behind a split is applied, not redirected", SRV,
  "                            let outside =\n                                |k: &[u8]| !bounds.contains(k)",
  "                            let outside =\n                                |k: &[u8]| false && !bounds.contains(k)",
  "rebalance", "a_write_logged_behind_a_split_is_redirected_not_dropped", False),
 ("K2 the index build skips its barrier", SQL,
  "    while db.oldest_snapshot() < s {", "    while false && db.oldest_snapshot() < s {",
  "sql_schema", "online_build_waits_for_transactions_older_than_the_index", False),
 ("K3 the client gives up after one silent probe", CLI,
  "                    if self.meta.is_none() || super::rt::now() >= deadline {",
  "                    if true || self.meta.is_none() || super::rt::now() >= deadline {",
  "meta_client", "a_shard_without_a_quorum_for_longer_than_the_probe_is_tried_until_it_answers", False),
 ("K4 a held read in the range a merge is absorbing is served before MergeEnd", SRV,
  "            let mut placed = self.placement(&r.request.kind, &bounds);\n",
  "            let mut placed = self.placement(&r.request.kind, &bounds);\n            // mutant: serve a held read whose range is still being absorbed\n            if matches!(placed, Some(ResponseBody::Timeout)) {\n                placed = None;\n            }\n",
  "merge_held_reads", "a_held_read_served_during_a_merge_waits_for_the_absorbed_rows", False),
 ("K5 a snapshot leaves out the shard map", SRV,
  "        if let Some(v) = self.db().get(META_MAP)? {\n            out.push((META_MAP.to_vec(), v));\n        }\n        Ok(out)",
  "        Ok(out)",
  "meta", "the_map_survives_restarts_and_reaches_a_lagging_replica_by_snapshot", False),
 ("K6 the hold counts are published as 0", SRV,
  "            .store(self.holds.holds() as u64, Ordering::Relaxed);\n        s.row_hold_waiters\n            .store(self.holds.waiters() as u64, Ordering::Relaxed);",
  "            .store(0, Ordering::Relaxed);\n        s.row_hold_waiters\n            .store(0, Ordering::Relaxed);",
  "txn", "a_retry_after_a_leader_move_finds_the_row_free", False),
 ("K6s the hold counts are published as 0, whole txn suite", SRV,
  "            .store(self.holds.holds() as u64, Ordering::Relaxed);\n        s.row_hold_waiters\n            .store(self.holds.waiters() as u64, Ordering::Relaxed);",
  "            .store(0, Ordering::Relaxed);\n        s.row_hold_waiters\n            .store(0, Ordering::Relaxed);",
  "txn", None, False),
 ("control: a comment", SRV, "    fn publish_holds(&self) {", "    fn publish_holds(&self) { // control",
  "txn", "a_retry_after_a_leader_move_finds_the_row_free", False),
]
only = sys.argv[1] if len(sys.argv) > 1 else ""
for name, f, a, b, tbin, test, txn in M:
    if not name.startswith(only): continue
    t=open(f).read()
    if t.count(a)!=1: print("NOT FOUND", name, flush=True); continue
    open(f,"w").write(t.replace(a,b))
    if txn: open("tests/txn.rs","a").write(TXN_TEST)
    t0=time.time()
    r=subprocess.run(["timeout","600",os.path.expanduser("~/Projects/bin/guarded"),"cargo","test","--release","--test",tbin,"--"]+([test,"--exact"] if test else [])+["--nocapture"],capture_output=True,text=True,env={**os.environ,"GUARDED_OWNER":"storage-engine"})
    out=r.stdout+r.stderr
    open(os.path.join(COPY, name.split()[0].rstrip(":")+".txt"),"w").write(out)
    built="error[" not in out
    why=[l.strip()[:160] for l in out.splitlines() if "panicked at" in l or l.strip().startswith(("left:","right:")) or "assertion" in l][:3]
    print(f"{'SURVIVED' if r.returncode==0 else 'KILLED  '} rc={r.returncode} {time.time()-t0:.0f}s built={built} {name} :: {why}", flush=True)
    for g in FILES: shutil.copy(key(g), g); os.utime(g, None)
print("restored:", subprocess.run(["git","status","--porcelain"],capture_output=True,text=True).stdout or "clean")

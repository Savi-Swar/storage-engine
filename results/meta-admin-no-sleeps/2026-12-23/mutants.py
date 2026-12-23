import subprocess, shutil, os, time
os.chdir(os.path.expanduser("~/Projects/.storage-session-tools/wt-sleeps"))
SRC="src/replicated/meta_admin.rs"; TST="tests/meta_admin.rs"
COPY="/private/tmp/claude-501/s/623662082720/scratchpad/ns-copies"; os.makedirs(COPY, exist_ok=True)
key=lambda f: os.path.join(COPY, f.replace("/","__"))
for f in (SRC,TST): shutil.copy(f, key(f))
W="an_admin_waits_for_a_pending_change_then_redoes_or_refuses_its_own"
F="a_failed_cluster_step_is_judged_by_the_map"
MV="move_replica_is_refused_when_the_replica_or_destination_does_not_fit"
SL="split_large_skips_a_shard_another_admin_split_or_merged_away"
M=[
 ("N1 begin ignores a pending step", W, SRC,
  "            if let Some(p) = &m.pending {\n                // Each new pending step gets the full wait.",
  "            if let Some(p) = m.pending.as_ref().filter(|_| false) {\n                // Each new pending step gets the full wait."),
 ("N2 a failed step is judged without waiting (stays pending at once)", F, SRC,
  "                Some(_) => {}\n            }\n            if Instant::now() > deadline {",
  "                Some(_) => {}\n            }\n            if true || Instant::now() > deadline {"),
 ("N3 begin plans on the map it read before waiting", MV, SRC,
  "        let mut waiting_on: Option<MapOp> = None;\n        loop {\n            let m = self.map()?;",
  "        let mut waiting_on: Option<MapOp> = None;\n        let mut before: Option<ShardMap> = None;\n        loop {\n            let fresh = self.map()?;\n            let first = before.get_or_insert_with(|| fresh.clone()).clone();\n            let m = if fresh.pending.is_some() { fresh } else { let mut s = first; s.epoch = fresh.epoch; s.pending = None; s };"),
 ("N4 split_large drops the key-still-in-shard check", SL, SRC,
  "                    .filter(|d| d.contains(&key) && d.start != key)",
  "                    .filter(|d| d.start != key)"),
 ("N5 split_large does not skip a shard merged away", SL, SRC,
  "            if m.get(id).is_none() {\n                continue; // merged away by another admin\n            }\n",
  ""),
 ("N6 the Judging event is never sent", F, SRC,
  "            f(StepEvent::Judging(&op));\n", "            let _ = (f, &op);\n"),
 ("N7 the Waiting event is never sent", W, SRC,
  "                        f(StepEvent::Waiting(p));\n", "                        let _ = (f, p);\n"),
 ("control: comment", W, SRC, "    /// For tests: called when this admin", "    /// For tests (only): called when this admin"),
]
for name, test, f, a, b in M:
    t=open(f).read()
    if t.count(a)!=1: print("NOT FOUND", name, flush=True); continue
    open(f,"w").write(t.replace(a,b))
    t0=time.time()
    r=subprocess.run(["timeout","400",os.path.expanduser("~/Projects/bin/guarded"),"cargo","test","--release","--test","meta_admin","--",test,"--exact"],capture_output=True,text=True,env={**os.environ,"GUARDED_OWNER":"storage-engine"})
    out=r.stdout+r.stderr
    open(os.path.join(COPY, name.split()[0]+".log"),"w").write(out)
    built="error[" not in out
    why=[l.strip()[:150] for l in out.splitlines() if "panicked at" in l or l.strip().startswith(("left:","right:")) or "assertion" in l or "Some(Reached" in l or "None" in l and "Reached" in l][:3]
    print(f"{'SURVIVED' if r.returncode==0 else 'KILLED  '} rc={r.returncode} {time.time()-t0:.0f}s built={built} {name} [{test[:40]}] :: {why}", flush=True)
    for g in (SRC,TST): shutil.copy(key(g), g); os.utime(g, None)
print("restored:", subprocess.run(["git","status","--porcelain"],capture_output=True,text=True).stdout or "clean")

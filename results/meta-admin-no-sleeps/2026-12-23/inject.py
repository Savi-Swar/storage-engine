import subprocess, shutil, os, sys, time
# Usage: ns_inject.py WORKTREE LABEL  -> one run per injected delay, of the test it targets.
wt, label = sys.argv[1], sys.argv[2]
os.chdir(os.path.expanduser(wt))
SRC="src/replicated/meta_admin.rs"
COPY=f"/private/tmp/claude-501/s/623662082720/scratchpad/inj-{label}"; os.makedirs(COPY, exist_ok=True)
key=os.path.join(COPY, SRC.replace("/","__")); shutil.copy(SRC, key)
D="        std::thread::sleep(Duration::from_millis(600)); // injected\n"
I=[
 ("I1 split() starts 600 ms late", "an_admin_waits_for_a_pending_change_then_redoes_or_refuses_its_own",
  "    pub fn split(&mut self, at: &[u8]) -> Result<u64, ClientError> {\n", "+"),
 ("I2 merge() starts 600 ms late", "an_admin_waits_for_a_pending_change_then_redoes_or_refuses_its_own",
  "    pub fn merge(&mut self, left: u64) -> Result<u64, ClientError> {\n", "+"),
 ("I3 resume(false) starts 600 ms late", "a_failed_cluster_step_is_judged_by_the_map",
  "    pub fn resume(&mut self, abandon: bool) -> Result<Resumed, ClientError> {\n", "resume"),
 ("I4 move_replica() starts 600 ms late", "move_replica_is_refused_when_the_replica_or_destination_does_not_fit",
  "        let (claimed, op) = self\n            .begin(|m| {\n                let d = m\n                    .get(shard)", "before"),
 ("I5 split_large reads each leader 600 ms late", "split_large_skips_a_shard_another_admin_split_or_merged_away",
  "            let (_, s) = self.admin(m).leader(id)?;\n", "before"),
]
I=[i for i in I if i[0].startswith(sys.argv[3])] if len(sys.argv)>3 else I
for name, test, anchor, how in I:
    t=open(SRC).read()
    if t.count(anchor)!=1: print("NOT FOUND", name, flush=True); continue
    if how=="+": new=anchor+D
    elif how=="resume": new=anchor+"        if !abandon {\n"+D+"        }\n"
    else: new=(D if anchor.startswith("        let (claimed") else "    "+D)+anchor
    open(SRC,"w").write(t.replace(anchor,new))
    t0=time.time()
    r=subprocess.run(["timeout","600",os.path.expanduser("~/Projects/bin/guarded"),"cargo","test","--release","--test","meta_admin","--",test,"--exact","--nocapture"],capture_output=True,text=True,env={**os.environ,"GUARDED_OWNER":"storage-engine"})
    out=r.stdout+r.stderr
    open(f"{COPY}/{name.split()[0]}.log","w").write(out)
    built="error[" not in out
    why=[l.strip()[:160] for l in out.splitlines() if "panicked at" in l or l.strip().startswith(("left:","right:")) or "assertion" in l][:4]
    print(f"{label} {'PASSED' if r.returncode==0 else 'FAILED'} rc={r.returncode} {time.time()-t0:.0f}s built={built} {name} :: {why}", flush=True)
    shutil.copy(key, SRC); os.utime(SRC, None)
print("restored:", subprocess.run(["git","status","--porcelain"],capture_output=True,text=True).stdout or "clean")

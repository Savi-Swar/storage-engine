import subprocess, shutil, os, sys, time
# Each held-read check under a 400 ms reader delay, old test (PR 183 head) vs new,
# with no mutant and with a mutant that breaks the serve-time check it is named for.
OUT="/private/tmp/claude-501/s/623662082720/scratchpad/weak"; os.makedirs(OUT, exist_ok=True)
SRV="src/replicated/server.rs"
D=lambda ind: f"{ind}std::thread::sleep(Duration::from_millis(400)); // injected\n"
W=[("W1","tests/rebalance.rs","rebalance","a_held_read_served_after_a_split_is_redirected",
    "                r.rpc_timeout = Duration::from_secs(30);\n                r.call(kind)\n",
    "                r.rpc_timeout = Duration::from_secs(30);\n"+D(" "*16)+"                r.call(kind)\n","MB"),
   ("W2","tests/rebalance.rs","rebalance","a_held_export_served_after_a_split_is_refused_not_clipped",
    "            r.call(RequestKind::Export {\n", D(" "*12)+"            r.call(RequestKind::Export {\n","MB"),
   ("W3","tests/merge_held_reads.rs","merge_held_reads","a_held_read_served_during_a_merge_waits_for_the_absorbed_rows",
    "            r.rpc_timeout = Duration::from_secs(30);\n            r.call(kind)\n",
    "            r.rpc_timeout = Duration::from_secs(30);\n"+D(" "*12)+"            r.call(kind)\n","MF")]
M={"MB":('                && crate::broken("reads-skip-serve-bounds")', "                && true"),
   "MF":("            let mut placed = self.placement(&r.request.kind, &bounds);\n",
         "            let mut placed = self.placement(&r.request.kind, &bounds);\n            // mutant: a frozen shard serves held reads\n            if matches!(placed, Some(ResponseBody::Frozen { .. }))\n                && !matches!(r.request.kind, RequestKind::Export { .. })\n            {\n                placed = None;\n            }\n"),
   "MC":("                    .reads_refused_at_serve\n                    .fetch_add(1, Ordering::Relaxed);",
         "                    .reads_refused_at_serve\n                    .fetch_add(0, Ordering::Relaxed);")}
def run(wt, label, name, edits, tbin, test):
    os.chdir(os.path.expanduser(wt))
    saved={}
    for f,a,b in edits:
        if f not in saved: saved[f]=open(f).read()
        t=open(f).read()
        if t.count(a)!=1: print("NOT FOUND", label, name, f, a[:50], flush=True); [open(g,"w").write(s) for g,s in saved.items()]; return
        open(f,"w").write(t.replace(a,b))
    t0=time.time()
    exact = test and not test.endswith("_")
    args=["timeout","600",os.path.expanduser("~/Projects/bin/guarded"),"cargo","test","--release","--test",tbin,"--"]+([test] if test else [])+(["--exact"] if exact else [])+["--nocapture"]
    r=subprocess.run(args,capture_output=True,text=True,env={**os.environ,"GUARDED_OWNER":"storage-engine"})
    out=r.stdout+r.stderr
    open(f"{OUT}/{label}-{name}.txt","w").write(out)
    why=[l.strip()[:150] for l in out.splitlines() if "panicked at" in l or l.strip().startswith(("left:","right:"))][:3]
    print(f"{label:4} {name:8} {'ok    ' if r.returncode==0 else 'FAILED'} rc={r.returncode} {time.time()-t0:.0f}s :: {why}", flush=True)
    for g,s in saved.items(): open(g,"w").write(s); os.utime(g,None)
    st=subprocess.run(["git","status","--porcelain"],capture_output=True,text=True).stdout
    assert st=="", st
only=sys.argv[1] if len(sys.argv)>1 else ""
if only == "MC-rebalance":
    run("~/Projects/.storage-session-tools/wt-weak","new","MC-rebalance",[(SRV,)+M["MC"]],"rebalance","a_held_")
    sys.exit()
for label, wt in [("old","~/Projects/.storage-session-tools/wt-races"),("new","~/Projects/.storage-session-tools/wt-weak")]:
    for w,f,tbin,test,a,b,m in W:
        if not w.startswith(only): continue
        run(wt,label,f"{w}",[(f,a,b)],tbin,test)
        run(wt,label,f"{w}+{m}",[(f,a,b),(SRV,)+M[m]],tbin,test)
if not only:
    for tbin,test in [("rebalance","a_held_"),("merge_held_reads",None)]:
        run("~/Projects/.storage-session-tools/wt-weak","new",f"MC-{tbin}",[(SRV,)+M["MC"]],tbin,test)

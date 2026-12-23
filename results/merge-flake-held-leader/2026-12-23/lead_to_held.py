"""Inject: right after node 1's applies are held, move shard 0's lead to
node 1 (what a runner's election did in CI run 51352764504). Asks the
leader every 300 ms for up to 3 s, until some replica names node 1 as
shard 0's leader. Usage: python3 -I lead_to_held.py <repo> [restore]"""
import sys, shutil
from pathlib import Path
p = Path(sys.argv[1]) / "tests/meta_client.rs"
keep = p.with_suffix(".rs.inject-keep")
if len(sys.argv) > 2:
    shutil.copy(keep, p); keep.unlink(); p.touch(); print("restored"); sys.exit()
t = p.read_text()
a = "    assert!(cl.running[&1].hold_apply(0, true));\n"
b = a + """    {
        let t0 = Instant::now();
        let mut moved = false;
        while t0.elapsed() < Duration::from_secs(3) {
            let all: Vec<_> = (1..=3).filter_map(status).collect();
            if all.iter().any(|s| s.leader == 1) {
                moved = true;
                break;
            }
            if let Some(l) = all.iter().find(|s| s.leader != 0).map(|s| s.leader) {
                let mut c = Client::new(vec![shard_addr(&nodes[&l], 0).unwrap()]);
                c.timeout = Duration::from_secs(2);
                let _ = c.call(RequestKind::TransferLeader { to: 1 });
            }
            std::thread::sleep(Duration::from_millis(300));
        }
        println!("INJECTED lead to held node 1: moved={moved} after {:?}", t0.elapsed());
    }
"""
assert t.count(a) == 1, "anchor"
shutil.copy(p, keep)
p.write_text(t.replace(a, b)); print("injected")

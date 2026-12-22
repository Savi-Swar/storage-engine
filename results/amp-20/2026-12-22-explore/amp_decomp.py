"""Decompose settled amplification by phase and by level, per configuration.
usage: python3 -I amp_decomp.py <ycsb.jsonl>... [--json out.json]"""
import json, sys, re, statistics as st
from collections import defaultdict
args = sys.argv[1:]
out_json = None
if '--json' in args:
    i = args.index('--json'); out_json = args[i+1]; del args[i:i+2]
rows = [json.loads(l) for p in args for l in open(p)]

def cfstats_levels(txt):
    # per level: Write(GB), Rn(GB), Rnp1(GB), Moved(GB), Comp(cnt)
    d = {}
    for line in txt.splitlines():
        m = re.match(r'\s+L(\d)\s+\S+\s+[\d.]+\s+\S+\s+[\d.]+\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+[\d.]+\s+[\d.]+\s+[\d.]+\s+[\d.]+\s+(\d+)\s', line)
        if m:
            L = int(m.group(1))
            d[L] = dict(read=float(m.group(2)), rn=float(m.group(3)), rnp1=float(m.group(4)), write=float(m.group(5)), wnew=float(m.group(6)), moved=float(m.group(7)), cnt=int(m.group(9)))
    return d

def label(r):
    if r['engine'] == 'rocksdb':
        return f"{r['workload']} rocksdb"
    al = ' aligned' if r.get('align_outputs') else ''
    return f"{r['workload']} {r['compaction_threads']}t {r['compaction_pick']}{al}"

def engine_bytes(r, es):
    if r['engine'] == 'lsm':
        return dict(wal=es['wal_bytes'], flush=es['flush_bytes'], comp=es['compaction_write_bytes'])
    return dict(wal=es.get('rocksdb.wal.bytes'), flush=es.get('rocksdb.flush.write.bytes'), comp=es.get('rocksdb.compact.write.bytes'))

def per_run(r):
    rec = r['records'] * (r['key_size'] + r['value_size'])
    R = r['run']; S = R.get('after_settle')
    tot_user = R['logical_bytes_written_total']; run_user = tot_user - rec
    L = r['load']; les = L.get('engine_stats_after_settle') or {}
    d = {'label': label(r), 'seed': r['seed']}
    lb = engine_bytes(r, les); eb = engine_bytes(r, R.get('engine_stats') or r.get('engine_stats') or {})
    d['load_wa'] = L['write_amplification']
    d['end_wa'] = R['write_amplification']; d['end_sa'] = R['space_amplification']
    if S:
        sb = engine_bytes(r, S['engine_stats'])
        d['wa'] = S['write_amplification']; d['sa'] = S['space_amplification']
        for k in ('wal', 'flush', 'comp'):
            if sb[k] is not None:
                d['tot_' + k] = sb[k] / tot_user
                d['run_' + k] = (sb[k] - lb[k]) / run_user
                d['load_' + k] = lb[k] / rec
        d['run_wa'] = (S['bytes_written_total'] - L['bytes_written']) / run_user
        d['settle_comp_over_run_user'] = (sb['comp'] - eb['comp']) / run_user
        es = S['engine_stats']
        if r['engine'] == 'lsm':
            for i, c in enumerate(es['compaction_by_level']):
                if c['compactions'] or c['moved_bytes']:
                    d[f'L{i}_write_GB'] = c['write_bytes'] / 1e9
                    d[f'L{i}_parent_GB'] = c['read_parent_bytes'] / 1e9
                    d[f'L{i}_input_GB'] = c['read_input_bytes'] / 1e9
                    d[f'L{i}_moved_GB'] = c['moved_bytes'] / 1e9
                    d[f'L{i}_cnt'] = c['compactions']
            d['levels_MB'] = [round(b / 1e6) for n, b in es['levels'][:3]]
            d['files'] = [n for n, b in es['levels'][:3]]
        else:
            cf = cfstats_levels(es.get('cfstats', ''))
            for L_, v in cf.items():
                if L_ >= 1:
                    # cfstats prints GiB to one decimal; convert to GB (1e9).
                    g = 2**30 / 1e9
                    d[f'L{L_}_write_GB'] = v['write'] * g; d[f'L{L_}_parent_GB'] = v['rnp1'] * g; d[f'L{L_}_input_GB'] = v['rn'] * g; d[f'L{L_}_moved_GB'] = v['moved'] * g; d[f'L{L_}_cnt'] = v['cnt']
            ls = es.get('levelstats', '')
            lv = [l.split() for l in ls.splitlines()[2:]]
            d['levels_MB'] = [int(x[2]) for x in lv[:3]]; d['files'] = [int(x[1]) for x in lv[:3]]
    return d

runs = [per_run(r) for r in rows]
G = defaultdict(list)
for d in runs: G[d['label']].append(d)
summary = {}
for k in sorted(G):
    ds = G[k]; s = {'n': len(ds)}
    for key in ds[0]:
        if key in ('label', 'seed'): continue
        vals = [d.get(key) for d in ds]
        if all(isinstance(v, (int, float)) for v in vals):
            s[key] = [round(st.median(vals), 3), round(min(vals), 3), round(max(vals), 3)]
        else:
            s[key] = vals
    summary[k] = s
# ratios vs rocksdb per workload
for k, s in summary.items():
    wl = k.split()[0]; rk = summary.get(f'{wl} rocksdb')
    if rk and 'wa' in s and 'rocksdb' not in k:
        s['wa_ratio'] = round(s['wa'][0] / rk['wa'][0], 3)
        s['sa_ratio'] = round(s['sa'][0] / rk['sa'][0], 3)
        s['end_wa_ratio'] = round(s['end_wa'][0] / rk['end_wa'][0], 3)
for k, s in summary.items():
    print(k, json.dumps(s))
if out_json:
    json.dump({'summary': summary, 'runs': runs}, open(out_json, 'w'), indent=1)

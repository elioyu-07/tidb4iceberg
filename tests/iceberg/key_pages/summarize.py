"""Recompute paired trial summaries; align exported slow-log rows if available."""
import csv
from datetime import datetime
import json
from pathlib import Path
import statistics as st
import sys

out=Path(sys.argv[1]);r=json.loads((out/'results.json').read_text());samples=r['samples'];summary={}
canonical=lambda rows:tuple(tuple(None if v is None else int(v) for v in row) for row in rows)
for sample in samples:
    assert canonical(sample['result'])==canonical(r['expected'][sample['case']])
for case in r['sql']:
    groups={m:[s for s in samples if s['case']==case and s['mode']==m] for m in ('old','new')}
    if not all(groups.values()):continue
    paired={m:{s['pair']:s for s in v} for m,v in groups.items()}
    assert paired['old'].keys()==paired['new'].keys()
    assert all(len(paired[m])==len(groups[m]) for m in groups)
    delta=[100*(paired['new'][k]['ms']/paired['old'][k]['ms']-1) for k in paired['old']]
    summary[case]={'n':len(delta),'paired_delta_pct':delta,'median_paired_delta_pct':st.median(delta)}
    for mode,entries in groups.items():
        summary[case][mode]={k:st.median(s[k] for s in entries) for k in ('ms','cpu_s','alloc_bytes')}
        summary[case][mode]['max_sampled_rss']=max(s['peak_rss'] for s in entries)
    print(case,round(summary[case]['old']['ms'],2),'->',round(summary[case]['new']['ms'],2),'paired',round(st.median(delta),2),'%')
(out/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
if (out/'scans.csv').exists():
    rows=list(csv.DictReader((out/'scans.csv').open()));used=set();aligned=[];max_error=0
    for s in samples:
        candidates=[(abs(datetime.fromisoformat(v['time']).timestamp()-s['end']),i,v) for i,v in enumerate(rows) if i not in used and abs(float(v['sql_s'])-s['ms']/1000)<.01]
        err,i,row=min(candidates);assert err<.02,(s,err,row)
        used.add(i);max_error=max(max_error,err)
        aligned.append({**{k:s[k] for k in ('pair','mode','case','ms','cpu_s','alloc_bytes','peak_rss')},'alignment_ms':err*1000,**row})
    with (out/'formal-scans.csv').open('w') as f:
        w=csv.DictWriter(f,fieldnames=aligned[0]);w.writeheader();w.writerows(aligned)
    (out/'alignment.json').write_text(json.dumps({'formal_sql':len(samples),'matched':len(aligned),'max_error_ms':max_error*1000},indent=2)+'\n')
    print('Aligned',len(aligned),'max',max_error*1000,'ms')

"""Summarize run.py JSON without third-party dependencies."""
import argparse
from collections import defaultdict
import csv
import json
import math
from pathlib import Path
import statistics as s

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('directory',type=Path)
a=p.parse_args()
d=json.loads((a.directory/'results.json').read_text())
by=defaultdict(list)
for x in d['samples']:
    if x['index']>=0: by[x['mode'],x['case']].append(x)
print('snapshot',d['snapshot'],'rows',d['rows'],'files',d['files'])
print('mode case n batch p50 / empirical p95 ms, CPU p50 s, RSS max MiB; p95 is small-sample')
for (mode,case),xs in by.items():
    ms=sorted(x['batch_ms'] for x in xs)
    print(mode,case,len(ms),round(s.median(ms),2),round(ms[math.ceil(.95*len(ms))-1],2),
          round(s.median(x['cpu_s'] for x in xs),2),round(max(x['peak_rss_bytes'] for x in xs)/2**20,1))
for case in dict.fromkeys(case for _,case in by):
    old,new=by.get(('old',case)),by.get(('new',case))
    if old and new:
        ratio=s.median(x['batch_ms'] for x in new)/s.median(x['batch_ms'] for x in old)-1
        print(case,'batch median change %',round(ratio*100,2))
        for kind in sorted({q['query'] for x in old for q in x['queries']}):
            durations={mode:sorted(q['ms'] for x in xs for q in x['queries'] if q['query']==kind)
                       for mode,xs in [('old',old),('new',new)]}
            tail={mode:xs[math.ceil(.95*len(xs))-1] for mode,xs in durations.items()}
            print(' ',kind,'individual p50',*[round(s.median(durations[m]),2) for m in ('old','new')],
                  'empirical p95',*[round(tail[m],2) for m in ('old','new')],
                  'p95 change %',round(100*(tail['new']/tail['old']-1),2))
for proc in d['processes']:
    print('process',proc['process'],proc['mode'],'checks',proc['checks'])
    csvpath=a.directory/f"{proc['process']}-{proc['mode']}"/'readers.csv'
    if csvpath.exists():
        with csvpath.open() as f: samples=list(csv.DictReader(f))
        print(' actual initial -> peak readers (not all simultaneous):',
              sorted({(x['initial_readers'],x['readers']) for x in samples}))
        grew=[x for x in samples if x['initial_readers'] and int(x['readers'])>int(x['initial_readers'])]
        print(' scans growing beyond initial allocation:',len(grew))

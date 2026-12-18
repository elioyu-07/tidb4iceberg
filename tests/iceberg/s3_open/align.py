"""Export numeric slow-log scans and match each completed formal client SQL."""
import argparse,csv,json,subprocess
from datetime import datetime
from pathlib import Path
p=argparse.ArgumentParser();p.add_argument('root',type=Path);p.add_argument('--metrics',required=True,type=Path);a=p.parse_args();r=json.loads((a.root/'results.json').read_text());nested='cases' in r;groups={k:v['samples'] for k,v in r['cases'].items()} if nested else {'single':r['samples']};aligned=[];maxerror=0
for name,samples in groups.items():
 snapshot=(r['cases'][name] if nested else r)['snapshot']
 dataset={1251475918626760668:'original20m',4893014571452149322:'small64'}.get(int(snapshot),'snapshot-'+str(snapshot))
 folder=a.root/name if nested else a.root
 with (folder/'scans.csv').open('w') as f:subprocess.run([str(a.metrics),str(folder/'tidb-slow.log')],stdout=f,check=True)
 rows=list(csv.DictReader((folder/'scans.csv').open()));used=set()
 for s in samples:
  end=s.get('end',s['start']+s['ms']/1000)
  matches=[(abs(datetime.fromisoformat(v['time']).timestamp()-end),i,v) for i,v in enumerate(rows) if i not in used and abs(float(v['sql_s'])-s['ms']/1000)<.01]
  error,i,row=min(matches);assert error<.02,(name,s,error);used.add(i);maxerror=max(maxerror,error)
  aligned.append({'dataset':dataset,'snapshot':snapshot,**{k:s.get(k,'') for k in ['mode','pair','case','name','delay_ms','ms','GET','bytes','cpu_s','peak_rss']},'alignment_ms':error*1000,**row})
with (a.root/'formal-scans.csv').open('w') as f:w=csv.DictWriter(f,fieldnames=aligned[0]);w.writeheader();w.writerows(aligned)
result={'formal_sql':len(aligned),'matched':len(aligned),'max_error_ms':maxerror*1000};(a.root/'alignment.json').write_text(json.dumps(result,indent=2)+'\n');print(result)

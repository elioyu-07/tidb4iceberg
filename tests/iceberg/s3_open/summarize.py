"""Pair by dataset/transport/condition, not independent medians of mixed samples."""
import argparse,csv,json,re,statistics
from pathlib import Path
p=argparse.ArgumentParser();p.add_argument('--root',type=Path,required=True);a=p.parse_args();out={}
for d in sorted(a.root.glob('*-final-v2')):
 p=d/'results.json'
 if not p.exists() or d.name.startswith(('baseline','registered')):continue
 r=json.loads(p.read_text());groups={}
 for s in r.get('samples',[]):groups.setdefault((s['name'],s['delay_ms']),{}).setdefault(s['pair'],{})[s['mode']]=s
 summary={}
 for (name,delay),pairs in groups.items():
  if any(set(v)!= {'old','new'} for v in pairs.values()):continue
  old=[v['old'] for _,v in sorted(pairs.items())];new=[v['new'] for _,v in sorted(pairs.items())]
  entry={'n_pairs':len(old),'median_ms':{m:statistics.median(v['ms'] for v in ss) for m,ss in [('old',old),('new',new)]},'paired_median_pct':statistics.median((n['ms']/o['ms']-1)*100 for o,n in zip(old,new)),'paired_median_ms':statistics.median(n['ms']-o['ms'] for o,n in zip(old,new)),'faster_pairs':sum(n['ms']<o['ms'] for o,n in zip(old,new))}
  for field in ('sent','open_sent','GET','open_GET','peak_rss','cpu_s'):
   entry[field]={m:statistics.median(v[field] for v in ss) for m,ss in [('old',old),('new',new)]}
  entry['http_observed']=not d.name.startswith('direct')
  if not d.name.startswith('direct'):
   sig=lambda s:sorted((v['object'],v['range'],v['declared']) for v in s['requests'] if v['object'].endswith('.parquet') and v['range'] and v['range']!='bytes=0-0')
   entry['nonprobe_data_ranges_equal']=all(sig(o)==sig(n) for o,n in zip(old,new));assert entry['nonprobe_data_ranges_equal']
   for v in new:
    opens=[q for q in v['requests'] if q['object'].endswith('.parquet') and q['range']=='bytes=0-0'];assert all(q['declared']==1 and q['tcp_body_sent']==1 for q in opens)
  if not d.name.startswith('direct'):
   for field in ('first_byte_ms','body_send_accepted'):
    entry['open_'+field]={m:statistics.median(q[field] for v in ss for q in v['requests'] if q['object'].endswith('.parquet') and (not q['range'] or q['range']=='bytes=0-0')) for m,ss in [('old',old),('new',new)]}
   meta=lambda s:sorted((q['method'],q['object'],q['range'],q['declared'],q['status']) for q in s['requests'] if not q['object'].endswith('.parquet'))
   entry['metadata_requests_equal']=all(meta(o)==meta(n) for o,n in zip(old,new));assert entry['metadata_requests_equal']
  summary[f'{name}@{delay}']=entry
 out[d.name]=summary
(a.root/'summary.json').write_text(json.dumps(out,indent=2)+'\n')
for k,ss in out.items():
 for n,e in ss.items():print(k,n,e['n_pairs'],e['median_ms'],round(e['paired_median_pct'],2),e['sent'],e['GET'])

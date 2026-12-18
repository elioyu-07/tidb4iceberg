"""Serial old/new AB/BA SQL, server-sent body bytes measured by Linux TCP_INFO."""
import argparse,hashlib,json,os,re,shlex,shutil,subprocess,sys,threading,time
from contextlib import ExitStack
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'mixed_join'))
from run_bench import execute,launch_cluster
from readonly_smoke import stop,wait_for
from trace import SendTrace
p=argparse.ArgumentParser(description=__doc__)
for k in ('fixtures','out','old','new','pd','tikv','rustfs'):p.add_argument('--'+k,required=True,type=lambda x:Path(x).resolve())
p.add_argument('--direct',action='store_true');p.add_argument('--pairs',type=int,default=7);p.add_argument('--old-only',action='store_true');p.add_argument('--delay',nargs='+',type=int,default=[0]);a=p.parse_args();a.out.mkdir(parents=True);base=a.out;a.procs=8;a.readers=2;a.tidb_gomemlimit='4GiB';os.sched_setaffinity(0,set(range(48,52)))
f=json.loads((a.fixtures/'fixture.json').read_text());orig={k:getattr(a,k) for k in ['old','new','pd','tikv','rustfs']};table=f'lake_bench.bench.orders FOR VERSION AS OF {f["snapshot"]}'
sql={'short':'SELECT COUNT(*),SUM(id),SUM(OCTET_LENGTH(payload)) FROM '+table+' WHERE id<20000','limit':'SELECT id,payload FROM '+table+' WHERE id<20000 LIMIT 1','keys':'SELECT SUM(id) FROM '+table,'all':'SELECT COUNT(*),SUM(id),SUM(OCTET_LENGTH(payload)) FROM '+table}
r={'snapshot':f['snapshot'],'reader_limit':2,'base':'81c1db599c','protocol_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),'trace_sha256':hashlib.sha256(Path(__file__).with_name('trace.py').read_bytes()).hexdigest(),'transport':'direct RustFS' if a.direct else 'no-cache TCP-counting proxy','binary':{m:hashlib.sha256(orig[m].read_bytes()).hexdigest() for m in ['old','new']},'samples':[],'crc':{},'plans':{}};save=lambda:(base/'results.json').write_text(json.dumps(r,default=str,indent=2)+'\n')
w=base/'bin';w.mkdir()
for k,aff in {'tidb':'32-39','pd':'44-45','tikv':'46-47','rustfs':'40-43'}.items():
 prefix=''
 if k=='tidb':prefix=f"sed -i '/\\[iceberg\\]/a adaptive-prefetch = false' tidb.toml\nprintf %s {shlex.quote('temp-dir = '+json.dumps(str(base/'ddl-tmp'))+chr(10)+'tmp-storage-path = '+json.dumps(str(base/'spill'))+chr(10))} > config.tmp\ncat tidb.toml >> config.tmp\nmv config.tmp tidb.toml\n"
 b=orig['old'] if k=='tidb' else orig[k];path=w/k;path.write_text(f'#!/bin/sh\nset -eu\n{prefix}exec taskset -c {aff} {b} "$@"\n');path.chmod(0o755);setattr(a,k,path)
with ExitStack() as stack:
 trace=None
 def endpoint(port):
  global trace
  trace=SendTrace(stack,port);return trace.endpoint
 connect,pid=launch_cluster(stack,a,f,customers=1024,trace_endpoint=None if a.direct else endpoint)
 if a.direct:
  class NoTrace:
   def mark(self):return 0
   def since(self,n):return []
  trace=NoTrace()
 argv=[v.decode() for v in Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0') if v];env=dict(v.decode().split('=',1) for v in Path(f'/proc/{pid}/environ').read_bytes().split(b'\0') if b'=' in v);os.kill(pid,15)
 for _ in range(200):
  q=Path(f'/proc/{pid}/stat')
  if not q.exists() or q.read_text().rsplit(')',1)[1].split()[0]=='Z':break
  time.sleep(.1)
 oracle={}
 for delay in a.delay:
  trace.delay_ms=delay
  for pair in range(a.pairs):
   for mode in (['old'] if a.old_only else (['old','new'] if pair%2==0 else ['new','old'])):
    tag=f'{delay}-{pair+1:02d}-{mode}';log=stack.enter_context((base/(tag+'.log')).open('ab'));proc=subprocess.Popen(['taskset','-c','32-39',str(orig[mode])]+argv[1:],cwd=base,env=env,stdout=log,stderr=subprocess.STDOUT);stack.callback(stop,proc)
    def ready():
     try:
      with connect() as c:return execute(c,'SELECT 1')==((1,),)
     except Exception:return False
    wait_for(ready,[proc])
    with connect() as c:
     execute(c,'SET GLOBAL tidb_slow_log_threshold=0');execute(c,'SET SESSION tidb_max_chunk_size=1024');mark=trace.mark();assert execute(c,'SELECT COUNT(*) FROM app.customers')==((1024,),);assert trace.since(mark)==[]
     for name,q in sql.items():
      rows=execute(c,q)
      if name!='limit':
       e=f.get('oracle');full=(e['rows'],e['all_sum'],e['all_len']) if e else tuple(f['expected']['two_full']);expected=(20000,199990000,1280000) if name=='short' else (full if name=='all' else (full[1],))
       assert tuple(int(v) for v in rows[0])==expected,(name,rows,expected)
      if name not in oracle:oracle[name]=rows
      assert rows==oracle[name],(name,rows,oracle[name]);r['plans'][tag+'-'+name]=execute(c,'EXPLAIN ANALYZE '+q);trace.since(0)
     for name,q in sql.items():
      mark=trace.mark();done=threading.Event();rss=[]
      def monitor():
       while not done.wait(.002):
        try:rss.append(int(re.search(r'^VmRSS:\s+(\d+)',Path(f'/proc/{proc.pid}/status').read_text(),re.M)[1])*1024)
        except (OSError,TypeError):pass
      th=threading.Thread(target=monitor);th.start();t=time.perf_counter();start=time.time()
      def cpu():
       st=Path(f'/proc/{proc.pid}/stat').read_text().rsplit(')',1)[1].split();return (int(st[11])+int(st[12]))/os.sysconf('SC_CLK_TCK')
      c0=cpu()
      try:rows=execute(c,q)
      finally:ms=(time.perf_counter()-t)*1000;done.set();th.join()
      assert rows==oracle[name];req=trace.since(mark);data=[v for v in req if v['object'].endswith('.parquet') and v['method']=='GET'];opens=[v for v in data if not v['range'] or v['range']=='bytes=0-0']
      for v in data:
       if 'terminated' not in v:assert v['tcp_notsent']==0 and v['tcp_body_sent']==v['declared'],v
      sample=dict(cpu_s=cpu()-c0,mode=mode,pair=pair,delay_ms=delay,name=name,sql=q,start=start,ms=ms,result=rows,peak_rss=max(rss,default=0),GET=len(data),sent=sum(v['tcp_body_sent'] for v in data),open_GET=len(opens),open_sent=sum(v['tcp_body_sent'] for v in opens),requests=req);r['samples'].append(sample);save();print(tag,name,round(ms,2),'GET',len(data),'sent',sample['sent'],'open_sent',sample['open_sent'],flush=True)
      if pair==0 and name in ('short','all'):
       cr=execute(c,q.replace('SUM(OCTET_LENGTH(payload))','SUM(CRC32(payload))'));key=f'{delay}-{name}';cr=tuple(tuple(str(v) for v in rr) for rr in cr)
       if f.get('oracle'):
        assert int(cr[0][2])==f['oracle']['crc' if name=='short' else 'all_crc']
       if key in r['crc']:assert cr==tuple(tuple(v) for v in r['crc'][key])
       r['crc'][key]=cr;save()
    stop(proc);trace.since(0)
for k in ['rustfs','pd','tikv','spill','ddl-tmp']:
 d=base/k
 if d.is_dir():shutil.rmtree(d)
print('PASS',flush=True)

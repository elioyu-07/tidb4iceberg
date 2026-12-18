"""Actual S3 SQL cancellation/quota/dispatch contracts, not performance samples."""
import argparse,json,os,shlex,shutil,sys,time
from pathlib import Path
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'mixed_join'))
from run_bench import execute,launch_cluster
from trace import SendTrace
p=argparse.ArgumentParser(description=__doc__)
for k in ('fixtures','out','old','new','pd','tikv','rustfs'):p.add_argument('--'+k,required=True,type=lambda x:Path(x).resolve())
p.add_argument('--adaptive-only',action='store_true');a=p.parse_args();a.out.mkdir(parents=True);base=a.out;orig={k:getattr(a,k) for k in ['old','new','pd','tikv','rustfs']};a.procs=8;a.readers=2;a.tidb_gomemlimit='4GiB';f=json.loads((a.fixtures/'fixture.json').read_text());table=f'lake_bench.bench.orders FOR VERSION AS OF {f["snapshot"]}';full='SELECT COUNT(*),SUM(id),SUM(OCTET_LENGTH(payload)) FROM '+table;short=full+' WHERE id<20000';report=[]
tests=[(m,'true') for _ in range(3) for m in ('old','new')] if a.adaptive_only else [('old','false'),('old','true'),('new','false'),('new','true')]
for trial,(mode,adaptive) in enumerate(tests):
 a.out=base/(str(trial)+'-'+mode+'-'+adaptive);a.out.mkdir();w=a.out/'bin';w.mkdir()
 for k,aff in {'tidb':'32-39','pd':'44-45','tikv':'46-47','rustfs':'40-43'}.items():
  b=orig[mode] if k=='tidb' else orig[k];pre=''
  if k=='tidb':pre=f"sed -i '/\\[iceberg\\]/a adaptive-prefetch = {adaptive}' tidb.toml\nprintf %s {shlex.quote('temp-dir = '+json.dumps(str(a.out/'ddl-tmp'))+chr(10)+'tmp-storage-path = '+json.dumps(str(a.out/'spill'))+chr(10))} > config.tmp\ncat tidb.toml >> config.tmp\nmv config.tmp tidb.toml\n"
  t=w/k;t.write_text(f'#!/bin/sh\nset -eu\n{pre}exec taskset -c {aff} {b} "$@"\n');t.chmod(0o755);setattr(a,k,t)
 with ExitStack() as stack:
  trace=None
  def endpoint(port):
   global trace
   trace=SendTrace(stack,port);return trace.endpoint
  connect,pid=launch_cluster(stack,a,f,customers=1024,trace_endpoint=endpoint)
  with connect() as c:
   row={'trial':trial,'mode':mode,'adaptive':adaptive,'snapshot':f['snapshot']};report.append(row)
   mark=trace.mark();assert execute(c,'SELECT COUNT(*) FROM app.customers')==((1024,),);row['native_requests']=trace.since(mark);assert row['native_requests']==[]
   expected=execute(c,short);assert tuple(int(v) for v in expected[0])==(20000,199990000,1280000)
   row['plan']=execute(c,'EXPLAIN ANALYZE '+short);info=' '.join(str(v) for r in row['plan'] for v in r);assert 'late_string_pages: 4,' in info and 'late_string_skipped: 84,' in info,info
   with ThreadPoolExecutor(1) as pool, connect() as active:
    ((cid,),)=execute(active,'SELECT CONNECTION_ID()');mark=trace.mark();future=pool.submit(execute,active,full);time.sleep(.2);execute(c,f'KILL TIDB QUERY {cid}')
    try:future.result(timeout=30)
    except Exception as e:row['cancel_error']=e.args;assert e.args[0]==1317 or e.args==(1105,'context canceled'),e
    else:raise AssertionError('full scan finished before cancellation')
    row['cancel_requests']=trace.since(mark);assert execute(active,'SELECT 1')==((1,),);assert execute(active,short)==expected
   execute(c,'SET SESSION tidb_mem_quota_query=1048576');mark=trace.mark()
   try:execute(c,full)
   except Exception as e:row['quota_error']=e.args;assert e.args[0]==8175,e
   else:raise AssertionError('1MiB query quota did not cancel')
   row['quota_requests']=trace.since(mark);execute(c,'SET SESSION tidb_mem_quota_query=1073741824');assert execute(c,'SELECT 1')==((1,),);assert execute(c,short)==expected
   row['recovery_result']=expected;(base/'results.json').write_text(json.dumps(report,default=str,indent=2)+'\n');print(mode,adaptive,'PASS',row['cancel_error'],row['quota_error'],flush=True)
 for name in ['rustfs','pd','tikv','spill','ddl-tmp']:
  t=a.out/name
  if t.is_dir():shutil.rmtree(t)
print('PASS',flush=True)

"""Serial AB/BA integer-key-page SQL trial, isolated services, static binaries.

Timing excludes HTTP tracing. --io selects the separate traced diagnostic.
"""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading
import time
from urllib.request import urlopen
import pymysql

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'mixed_join'))
from run_bench import execute, launch_cluster
from readonly_smoke import ReadTrace, stop, wait_for


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ('fixture','out','old','new','pd','tikv','rustfs'):
        p.add_argument('--'+name, required=True, type=lambda v:Path(v).resolve())
    p.add_argument('--pairs', type=int, default=7)
    p.add_argument('--io', action='store_true')
    p.add_argument('--old-only', action='store_true')
    p.add_argument('--adaptive', choices=('true','false'), default='false')
    p.add_argument('--cases', nargs='+')
    a=p.parse_args();a.out.mkdir(parents=True)
    a.procs,a.readers,a.tidb_gomemlimit=8,0,'4GiB'
    os.sched_setaffinity(0,set(range(48,52)))
    f=json.loads((a.fixture/'fixture.json').read_text());n=f['rows']
    table=f'lake_bench.bench.orders FOR VERSION AS OF {f["snapshot"]}'
    # Half-open source-row intervals are mathematical result oracles, not page assumptions.
    cases={'prefix':('id < 20000',0,20000), 'le':('id <= 19999',0,20000),
           'suffix':(f'id >= {n-20000}',n-20000,n), 'gt':(f'id > {n-20001}',n-20000,n),
           'single':('id < 1',0,1), 'multipage':('id < 65537',0,65537),
           'fallback':('id < 400000',0,400000),'dense':('id < 1100000',0,1100000),
           'all':('',0,n), 'empty':('id < 0',0,0)}
    if a.cases:cases={k:cases[k] for k in a.cases}
    sql={k:'SELECT COUNT(*),SUM(id),SUM(OCTET_LENGTH(payload)) FROM '+table+(' WHERE '+v[0] if v[0] else '') for k,v in cases.items()}
    expected={k:((hi-lo,(lo+hi-1)*(hi-lo)//2 if hi>lo else None,(hi-lo)*64 if hi>lo else None),) for k,(_,lo,hi) in cases.items()}
    canon=lambda rs:tuple(tuple(None if v is None else int(v) for v in r) for r in rs)
    modes={k:getattr(a,k) for k in ('old','new')}
    report={'snapshot':f['snapshot'],'base':'8d57737bd6','readers':0,'adaptive':a.adaptive,'io':a.io,
            'sql':sql,'expected':expected,'binaries':{k:hashlib.sha256(b.read_bytes()).hexdigest() for k,b in modes.items()},'processes':[],'samples':[]}
    save=lambda:(a.out/'results.json').write_text(json.dumps(report,default=str,indent=2)+'\n')
    wrappers=a.out/'bin';wrappers.mkdir()
    for k,aff in {'tidb':'32-39','rustfs':'40-43','pd':'44-45','tikv':'46-47'}.items():
        binary=modes['old'] if k=='tidb' else getattr(a,k);prefix=''
        if k=='tidb':
            pre=f'temp-dir = {json.dumps(str(a.out/"ddl-tmp"))}\ntmp-storage-path = {json.dumps(str(a.out/"spill"))}\n'
            prefix=f"sed -i '/\\[iceberg\\]/a adaptive-prefetch = {a.adaptive}' tidb.toml\nprintf '%s' '{pre}' > config.tmp\ncat tidb.toml >> config.tmp\nmv config.tmp tidb.toml\n"
        w=wrappers/k;w.write_text(f'#!/bin/sh\nset -eu\n{prefix}exec taskset -c {aff} {binary} "$@"\n');w.chmod(0o755);setattr(a,k,w)
    with ExitStack() as stack:
        trace=None
        def endpoint(port):
            nonlocal trace
            trace=ReadTrace(stack,port);return trace.endpoint
        connect,pid=launch_cluster(stack,a,f,customers=1024,trace_endpoint=endpoint if a.io else None)
        argv=[v.decode() for v in Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0') if v]
        env=dict(v.decode().split('=',1) for v in Path(f'/proc/{pid}/environ').read_bytes().split(b'\0') if b'=' in v)
        status=int(next(v.split('=',1)[1] for v in argv if v.startswith('-status=')))
        def metrics():
            with urlopen(f'http://127.0.0.1:{status}/metrics',timeout=5) as r:raw=r.read().decode()
            return {key:int(float(re.search(r'^'+name+r' ([0-9.eE+\-]+)$',raw,re.M)[1])) for key,name in {'alloc':'go_memstats_alloc_bytes_total','mallocs':'go_memstats_mallocs_total'}.items()}
        def cpu(pid):
            fields=Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split()
            return (int(fields[11])+int(fields[12]))/os.sysconf('SC_CLK_TCK')
        os.kill(pid,15)
        for _ in range(200):
            path=Path(f'/proc/{pid}/stat')
            if not path.exists() or path.read_text().rsplit(')',1)[1].split()[0]=='Z':break
            time.sleep(.1)
        for pair in range(a.pairs):
            for mode in (('old',) if a.old_only else (('old','new') if pair%2==0 else ('new','old'))):
                tag=f'{pair+1:02d}-{mode}'
                log=stack.enter_context((a.out/(tag+'.log')).open('ab'))
                proc=subprocess.Popen(['taskset','-c','32-39',str(modes[mode])]+argv[1:],cwd=a.out,env=env,stdout=log,stderr=subprocess.STDOUT);stack.callback(stop,proc)
                def ready():
                    try:
                        with connect() as c:return execute(c,'SELECT 1')==((1,),)
                    except pymysql.MySQLError:return False
                wait_for(ready,[proc]);detail={'pair':pair,'mode':mode,'plans':{},'crc':{}};report['processes'].append(detail)
                with connect() as c:
                    execute(c,'SET GLOBAL tidb_slow_log_threshold=0')
                    execute(c,'SET SESSION tidb_max_chunk_size=1024')
                    mark=trace.mark() if trace else 0
                    assert execute(c,'SELECT COUNT(*) FROM app.customers')==((1024,),)
                    if trace:assert trace.since(mark)==[]
                    for case,query in sql.items():
                        # Symmetric warmup and separate plans; no EXPLAIN counted as formal SQL.
                        assert canon(execute(c,query))==expected[case]
                        detail['plans'][case]=execute(c,'EXPLAIN ANALYZE '+query)
                    for case,query in sql.items():
                        mark=trace.mark() if trace else 0
                        done=threading.Event();rss=[]
                        def monitor():
                            while not done.wait(.002):
                                raw=Path(f'/proc/{proc.pid}/status').read_text();rss.append(int(re.search(r'^VmRSS:\s+(\d+)',raw,re.M)[1])*1024)
                        thread=threading.Thread(target=monitor);thread.start();before=metrics();c0=cpu(proc.pid)
                        start=time.time();t=time.perf_counter()
                        try:row=execute(c,query)
                        finally:elapsed=(time.perf_counter()-t)*1000;end=time.time();done.set();thread.join()
                        c1=cpu(proc.pid);after=metrics();assert canon(row)==expected[case]
                        sample={'pair':pair,'mode':mode,'case':case,'start':start,'end':end,'ms':elapsed,'cpu_s':c1-c0,'alloc_bytes':after['alloc']-before['alloc'],'peak_rss':max(rss,default=0),'result':row}
                        if trace:
                            raw=[r for r in trace.since(mark) if r['object'].endswith('.parquet') and r['method']=='GET']
                            sample.update(gets=len(raw),bytes=sum(r['size'] for r in raw),requests=raw)
                        report['samples'].append(sample);save();print(tag,case,round(elapsed,2),sample.get('gets'),sample.get('bytes'),flush=True)
                        if pair==0:
                            crc=execute(c,query.replace('SUM(OCTET_LENGTH(payload))','SUM(CRC32(payload))'));detail['crc'][case]=crc
                            previous=[d['crc'][case] for d in report['processes'][:-1] if case in d['crc']]
                            assert all(crc==v for v in previous)
                    save()
                stop(proc)
    for name in ('rustfs','pd','tikv','spill','ddl-tmp'):
        path=a.out/name
        if path.is_dir():shutil.rmtree(path)
    print('PASS',flush=True)

if __name__=='__main__':main()

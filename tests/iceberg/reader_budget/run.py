"""Serial, isolated reader-budget A/B; no production service is reused.

Use --order old,new,new,old for two independent processes of each binary.
JSON is checkpointed after every batch. CPU affinity and GOMEMLIMIT are fixed.
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'mixed_join'))
from run_bench import execute, launch_cluster
from readonly_smoke import ReadTrace


def cpu(pid):
    f = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
    return (int(f[11])+int(f[12])) / os.sysconf('SC_CLK_TCK')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for k in ('fixture', 'out', 'pd', 'tikv', 'rustfs', 'old', 'new'):
        p.add_argument('--'+k, required=True, type=lambda x: Path(x).resolve())
    p.add_argument('--order', default='old,new,new,old')
    p.add_argument('--samples', type=int, default=4)
    p.add_argument('--quick', action='store_true')
    p.add_argument('--io-only', action='store_true')
    p.add_argument('--cleanup-data', action='store_true')
    p.add_argument('--missing-object', action='store_true')
    p.add_argument('--adaptive', choices=('true','false'), default='true')
    args = p.parse_args()
    args.procs, args.readers, args.tidb_gomemlimit = 8, 0, '4GiB'
    base = args.out
    base.mkdir(parents=True)
    fixtures = json.loads((args.fixture/'fixture.json').read_text())
    snapshot, rows = fixtures['snapshot'], fixtures['rows']
    if args.missing_object:
        assert args.io_only
        index=next(i for i,(_,dest) in enumerate(fixtures['mapping']) if dest.endswith('.parquet'))
        fixtures['mapping'].pop(index)
    table = f'lake_bench.bench.orders FOR VERSION AS OF {snapshot}'
    queries = {
        'wide': ('SELECT COUNT(*), SUM(id), SUM(customer_id), SUM(OCTET_LENGTH(payload)) FROM '+table,
                 ((rows, rows*(rows-1)//2, (rows//100000)*4999950000, rows*64),)),
        'narrow': ('SELECT COUNT(*), SUM(id), SUM(customer_id) FROM '+table,
                   ((rows, rows*(rows-1)//2, (rows//100000)*4999950000),)),
        'short': ('SELECT COUNT(*), SUM(id), SUM(OCTET_LENGTH(payload)) FROM '+table+
                  " WHERE order_date >= DATE '2026-01-04' AND order_date < DATE '2026-01-05' AND store_id=0",
                  ((rows//64, sum(range(3*(rows//16),4*(rows//16),4)), rows),)),
        'limit': ('SELECT id, customer_id, payload FROM '+table+' LIMIT 10', None),
    }
    order = args.order.split(',')
    assert set(order) <= {'old','new'} and args.samples > 0
    os.sched_setaffinity(0, set(range(48,52)))
    report = {'snapshot':snapshot, 'rows':rows, 'files':fixtures['files'], 'adaptive':args.adaptive,
              'queries':queries, 'binaries':{m:{'path':str(getattr(args,m)), 'sha256':hashlib.sha256(getattr(args,m).read_bytes()).hexdigest()} for m in set(order)},
              'processes':[], 'samples':[]}
    save = lambda: (base/'results.json').write_text(json.dumps(report,default=str,indent=2)+'\n')
    def canonical(result):
        return tuple(tuple(int(x) for x in r) for r in result)
    for process, mode in enumerate(order):
        args.out = base/f'{process+1}-{mode}'
        args.out.mkdir()
        wrappers=args.out/'bin'
        wrappers.mkdir()
        binaries={k:getattr(args,k) for k in ('pd','tikv','rustfs')}
        binaries['tidb']=getattr(args,mode)
        aff={'tidb':'32-39','rustfs':'40-43','pd':'44-45','tikv':'46-47'}
        for k, binary in binaries.items():
            path=wrappers/k
            prefix=''
            if k=='tidb':
                # The reusable launcher owns this private config. Leave its
                # default behavior unchanged for other benchmark callers.
                pre=f'temp-dir = {json.dumps(str(args.out/"ddl-tmp"))}\ntmp-storage-path = {json.dumps(str(args.out/"spill"))}\n'
                prefix=f"sed -i '/\\[iceberg\\]/a adaptive-prefetch = {args.adaptive}' tidb.toml\nprintf %s {shlex.quote(pre)} > config.tmp\ncat tidb.toml >> config.tmp\nmv config.tmp tidb.toml\n"
            path.write_text(f'#!/bin/sh\nset -eu\n{prefix}exec taskset -c {aff[k]} {shlex.quote(str(binary))} "$@"\n')
            path.chmod(0o755)
            setattr(args,k,path)
        proc={'process':process+1,'mode':mode,'plans':{},'checks':{}}
        report['processes'].append(proc)
        with ExitStack() as stack:
            trace=None
            def trace_endpoint(port):
                nonlocal trace
                trace=ReadTrace(stack,port)
                return trace.endpoint
            connect,pid=launch_cluster(stack,args,fixtures,customers=1024,
                                       trace_endpoint=trace_endpoint if args.io_only else None)
            assert os.sched_getaffinity(pid)==set(range(32,40))
            conns=[stack.enter_context(connect()) for _ in range(4)]
            for conn in conns:
                execute(conn, 'SET SESSION tidb_max_chunk_size = 1024')
            pool=stack.enter_context(ThreadPoolExecutor(4))
            if args.io_only:
                if args.missing_object:
                    try:
                        execute(conns[0],queries['wide'][0])
                    except Exception as error:
                        proc['checks']['read_error']=error.args
                        assert error.args[0] == 1105,error
                        previous=[x['checks']['read_error'] for x in report['processes'][:-1] if 'read_error' in x['checks']]
                        if previous: assert error.args==previous[0]
                    else:
                        raise AssertionError('missing file silently succeeded')
                    assert execute(conns[0],'SELECT 1')==((1,),)
                else:
                    mark=trace.mark()
                    assert execute(conns[0],'SELECT COUNT(*) FROM app.customers')==((1024,),)
                    assert trace.since(mark)==[], 'native query opened external objects'
                    for name in ('wide','narrow','short'):
                        mark=trace.mark()
                        assert canonical(execute(conns[0],queries[name][0]))==queries[name][1]
                        requests=trace.since(mark)
                        raw=[r for r in requests if r['object'].endswith('.parquet')]
                        ranged=[r for r in raw if r['method']=='GET' and r['byte_range']]
                        assert all(r['status']==206 for r in ranged)
                        entries=Counter((r['object'],r['byte_range'],r['size']) for r in ranged)
                        signature=sorted((key,n) for key,n in entries.items())
                        proc['checks'][name]={'range_requests':len(ranged), 'range_bytes':sum(r['size'] for r in ranged),
                                             'range_signature':signature, 'files':len({r['object'] for r in ranged})}
                        previous=[x['checks'][name] for x in report['processes'][:-1] if name in x['checks']]
                        if previous: assert proc['checks'][name]==previous[0]
                    crc_sql='SELECT BIT_XOR(CRC32(CONCAT_WS("#",id,customer_id,payload))) FROM '+table
                    proc['checks']['data_crc32']=canonical(execute(conns[0],crc_sql))
                    previous=[x['checks']['data_crc32'] for x in report['processes'][:-1] if 'data_crc32' in x['checks']]
                    if previous: assert proc['checks']['data_crc32']==previous[0]
                save()
                for k,binary in binaries.items():
                    if k!='tidb': setattr(args,k,binary)
                print(mode,'IO PASS',flush=True)
                continue
            # Diagnose separately, without timing these as formal samples.
            for name in ('wide','narrow','short'):
                proc['plans'][name]=execute(conns[0],'EXPLAIN ANALYZE '+queries[name][0])
            scenarios=[('single',['wide'],[0]),('simultaneous',['wide']*4,[0]*4)]
            if not args.quick:
                scenarios += [('stagger',['wide']*4,[0,.35,.70,1.05]),
                              ('mixed',['wide','wide','short','short'],[0,.15,.30,.45]),
                              ('narrow',['narrow'],[0]),('limit',['limit'],[0])]
            for case,names,delays in scenarios:
                for index in range(-1,args.samples):
                    gate=threading.Barrier(len(names))
                    rss=[]
                    done=threading.Event()
                    def monitor():
                        while not done.is_set():
                            status=Path(f'/proc/{pid}/status').read_text()
                            rss.append(int(re.search(r'^VmRSS:\s+(\d+)',status,re.M)[1])*1024)
                            done.wait(.02)
                    thread=threading.Thread(target=monitor)
                    thread.start()
                    def run(item):
                        slot,name,delay=item
                        gate.wait(timeout=30)
                        time.sleep(delay)
                        start=time.perf_counter()
                        got=execute(conns[slot],queries[name][0])
                        end=time.perf_counter()
                        if name=='limit':
                            assert len(got)==10
                            assert all(int(cid)==int(i)%100000 and len(v)==64 for i,cid,v in got)
                        else:
                            assert canonical(got)==queries[name][1],(name,got)
                        return {'query':name,'start':start,'end':end,'ms':(end-start)*1000,
                                'result_crc32':__import__('zlib').crc32(json.dumps(got,default=str).encode())}
                    before=cpu(pid)
                    try:
                        result=list(pool.map(run,zip(range(len(names)),names,delays)))
                    finally:
                        done.set()
                        thread.join()
                    sample={'process':process+1,'mode':mode,'case':case,'index':index,
                            'cpu_s':cpu(pid)-before,'batch_ms':1000*(max(r['end'] for r in result)-min(r['start'] for r in result)),
                            'peak_rss_bytes':max(rss),'queries':result}
                    report['samples'].append(sample)
                    save()
                    print(mode,process+1,case,index,round(sample['batch_ms'],2),round(sample['cpu_s'],2),flush=True)
            # KILL after the SQL is running, then prove the same connection and
            # a fresh full scan can finish. Not counted as performance samples.
            with connect() as active:
                ((connection_id,),)=execute(active,'SELECT CONNECTION_ID()')
                future=pool.submit(execute,active,queries['wide'][0])
                time.sleep(.2)
                execute(conns[0],f'KILL TIDB QUERY {connection_id}')
                try:
                    future.result(timeout=20)
                except Exception as error:
                    assert error.args[0] in (1317,1105),error
                    proc['checks']['cancel_error']=error.args
                else:
                    raise AssertionError('query completed before cancel')
                assert execute(active,'SELECT 1')==((1,),)
            assert canonical(execute(conns[0],queries['wide'][0]))==queries['wide'][1]
            proc['checks']['after_cancel_wide']=True
            save()
        for k,binary in binaries.items():
            if k!='tidb': setattr(args,k,binary)
        if args.cleanup_data:
            for name in ('rustfs','pd','tikv','ddl-tmp','spill'):
                target=args.out/name
                if target.is_dir(): shutil.rmtree(target)
        print(mode,'PASS',flush=True)


if __name__=='__main__':
    main()

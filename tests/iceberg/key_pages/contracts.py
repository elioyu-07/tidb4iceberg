"""Serial actual SQL/I/O regression for integer-key pages + late text pages.

Uses private services; run only after other benchmark runners have stopped.
"""
import argparse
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
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'mixed_join'))
from run_bench import execute, launch_cluster
from readonly_smoke import ReadTrace


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for key in ('fixture','out','old','new','pd','tikv','rustfs'):
        parser.add_argument('--'+key,required=True,type=lambda p:Path(p).resolve())
    args=parser.parse_args()
    args.procs,args.readers,args.tidb_gomemlimit=8,0,'4GiB'
    os.sched_setaffinity(0,set(range(48,52)))
    base=args.out;base.mkdir(parents=True)
    fixture=json.loads((args.fixture/'fixture.json').read_text())
    table=f'lake_bench.bench.orders FOR VERSION AS OF {fixture["snapshot"]}'
    cases={'range':'id < 20000','end':'id >= 19980000','dense':'id < 1100000',
           'fallback':'id < 400000','all':'','mod':'mod(id,1000)=0'}
    results={'snapshot':fixture['snapshot'],'processes':[]}
    save=lambda:(base/'results.json').write_text(json.dumps(results,default=str,indent=2)+'\n')
    originals={key:getattr(args,key) for key in ('pd','tikv','rustfs')}
    for index,(mode,adaptive) in enumerate((('old','false'),('new','false'),('new','true'))):
        args.out=base/f'{index+1}-{mode}-{adaptive}';args.out.mkdir()
        wrappers=args.out/'bin';wrappers.mkdir()
        binaries={**originals,'tidb':getattr(args,mode)}
        aff={'tidb':'32-39','rustfs':'40-43','pd':'44-45','tikv':'46-47'}
        for key,binary in binaries.items():
            prefix=''
            if key=='tidb':
                pre=f'temp-dir = {json.dumps(str(args.out/"ddl-tmp"))}\ntmp-storage-path = {json.dumps(str(args.out/"spill"))}\n'
                prefix=f"sed -i '/\\[iceberg\\]/a adaptive-prefetch = {adaptive}' tidb.toml\nprintf %s {shlex.quote(pre)} > config.tmp\ncat tidb.toml >> config.tmp\nmv config.tmp tidb.toml\n"
            path=wrappers/key
            path.write_text(f'#!/bin/sh\nset -eu\n{prefix}exec taskset -c {aff[key]} {shlex.quote(str(binary))} "$@"\n');path.chmod(0o755);setattr(args,key,path)
        proc={'mode':mode,'adaptive':adaptive,'sha256':hashlib.sha256(getattr(args,mode).read_bytes()).hexdigest(),'cases':{}}
        results['processes'].append(proc)
        with ExitStack() as stack:
            trace=None
            def endpoint(port):
                nonlocal trace
                trace=ReadTrace(stack,port);return trace.endpoint
            connect,pid=launch_cluster(stack,args,fixture,customers=1024,trace_endpoint=endpoint)
            conn=stack.enter_context(connect())
            execute(conn,'SET SESSION tidb_max_chunk_size=1024')
            mark=trace.mark()
            assert execute(conn,'SELECT COUNT(*) FROM app.customers')==((1024,),)
            assert trace.since(mark)==[]
            for name,where in cases.items():
                sql='SELECT COUNT(*), SUM(id), SUM(OCTET_LENGTH(payload)) FROM '+table+(' WHERE '+where if where else '')
                mark=trace.mark();row=execute(conn,sql);requests=trace.since(mark)
                crc=execute(conn,sql.replace('SUM(OCTET_LENGTH(payload))','SUM(CRC32(payload))'))
                plan=execute(conn,'EXPLAIN ANALYZE '+sql)
                info=' '.join(str(cell) for r in plan for cell in r)
                raw=[r for r in requests if r['object'].endswith('.parquet') and r['method']=='GET']
                entry={'sql':sql,'result':row,'crc':crc,'plan':plan,'data_gets':len(raw),'data_bytes':sum(r['size'] for r in raw),'requests':raw}
                proc['cases'][name]=entry
                if index:
                    ref=results['processes'][0]['cases'][name]
                    assert row==ref['result'] and crc==ref['crc'],(mode,adaptive,name,row,crc)
                    if name in ('all','mod','dense','fallback'):
                        signature=lambda rs:sorted((r['object'],r['byte_range'],r['size']) for r in rs)
                        assert signature(raw)==signature(ref['requests']),(mode,adaptive,name)
                    elif index==2:
                        signature=lambda rs:sorted((r['object'],r['byte_range'],r['size']) for r in rs)
                        assert signature(raw)==signature(results['processes'][1]['cases'][name]['requests'])
                if mode=='new' and name in ('range','end'):
                    assert 'late_string_pages: 4,' in info,info
                    assert 'late_string_skipped: 84,' in info,info
                    assert entry['data_bytes']<2400000,entry
                    assert 'late_key_total: 64,' in info,info
                    assert 'late_key_candidates: 4,' in info,info
                    assert 'late_key_pages: 4,' in info,info
                if name in ('all','mod','dense','fallback'):
                    assert 'late_string_pages:' not in info,info
                save();print(mode,adaptive,name,row,'GET',len(raw),'bytes',entry['data_bytes'],flush=True)
            # Full-scan cancellation, same connection reusable, page path reusable.
            with ThreadPoolExecutor(1) as pool, connect() as active:
                ((connection_id,),)=execute(active,'SELECT CONNECTION_ID()')
                future=pool.submit(execute,active,proc['cases']['all']['sql'])
                time.sleep(.2);execute(conn,f'KILL TIDB QUERY {connection_id}')
                try:future.result(timeout=30)
                except Exception as error:
                    proc['cancel_error']=error.args
                    # Existing executor/aggregate cancellation race also occurs
                    # in the untouched baseline. Do not mask other 1105 errors.
                    assert error.args[0]==1317 or error.args==(1105,'context canceled'),error
                else:raise AssertionError('finished before cancel')
                assert execute(active,'SELECT 1')==((1,),)
                assert execute(active,proc['cases']['range']['sql'])==proc['cases']['range']['result']
            with ThreadPoolExecutor(1) as pool, connect() as active:
                ((connection_id,),)=execute(active,'SELECT CONNECTION_ID()')
                slow=proc['cases']['range']['sql'].replace('SELECT COUNT(*)','SELECT SUM(SLEEP(0.001)),COUNT(*)')
                future=pool.submit(execute,active,slow)
                time.sleep(.2);execute(conn,f'KILL TIDB QUERY {connection_id}')
                try:future.result(timeout=30)
                except Exception as error:
                    proc['page_consumer_cancel_error']=error.args
                    assert error.args[0]==1317 or error.args==(1105,'context canceled'),error
                else:raise AssertionError('slow page consumer not canceled')
                assert execute(active,'SELECT 1')==((1,),)
                assert execute(active,proc['cases']['range']['sql'])==proc['cases']['range']['result']
            execute(conn,'SET SESSION tidb_mem_quota_query=1048576')
            try:execute(conn,proc['cases']['range']['sql'])
            except Exception as error:
                proc['page_quota_error']=error.args;assert error.args[0]==8175,error
            else:raise AssertionError('page path quota did not cancel')
            execute(conn,'SET SESSION tidb_mem_quota_query=1073741824')
            assert execute(conn,proc['cases']['range']['sql'])==proc['cases']['range']['result']
            # A very low statement quota must still cancel at handoff and recover.
            execute(conn,'SET SESSION tidb_mem_quota_query=1048576')
            try:execute(conn,proc['cases']['all']['sql'])
            except Exception as error:
                proc['quota_error']=error.args;save()
                assert error.args[0]==8175,error
            else:raise AssertionError('1MiB quota did not cancel')
            execute(conn,'SET SESSION tidb_mem_quota_query=1073741824')
            assert execute(conn,'SELECT 1')==((1,),)
            assert execute(conn,proc['cases']['range']['sql'])==proc['cases']['range']['result']
            save()
        for name in ('rustfs','pd','tikv','ddl-tmp','spill'):
            target=args.out/name
            if target.is_dir():shutil.rmtree(target)
        print(mode,adaptive,'PASS',flush=True)


if __name__=='__main__':main()

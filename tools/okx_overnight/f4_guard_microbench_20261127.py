"""Bounded generated-SQLite comparison, NOT native/matching/FIT evidence.

Run as Bobby through primus-build. No original ledger, payload, network,
container, authority registration or runtime checkpoint is opened/changed.
The baseline compiler is loaded from the exact retained Git commit. SQL
fixtures deliberately contain NO market payloads or authorization receipts.
"""
from contextlib import closing
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import resource
import sqlite3
import subprocess
import tempfile
import time
from tools.okx_overnight import f4_witness_snapshot as current
from tools.okx_overnight import a1_meter as meter

BASELINE='b9c31140b781dc7bf5966297cbfeb52d6b1ef975'
ITERATIONS=3000


def measured(call):
    cpu=time.process_time();wall=time.monotonic();read=meter.process_io()['rchar']
    value=call()
    return dict(cpu_seconds=time.process_time()-cpu,wall_seconds=time.monotonic()-wall,
        rchar_bytes=meter.process_io()['rchar']-read,value=value)


def run():
    resource.setrlimit(resource.RLIMIT_CPU,(45,45))
    resource.setrlimit(resource.RLIMIT_AS,(512*1024**2,512*1024**2))
    root=Path(__file__).resolve().parents[2]
    source=subprocess.run(['git','show',BASELINE+':tools/okx_overnight/f4_witness_snapshot.py'],
        cwd=root,check=True,capture_output=True,timeout=5).stdout
    assert hashlib.sha256(source).hexdigest()=='943d091624f9a76b5e4597220d0ada653b8af7a9c867358a6b0dd36f4609b29f'
    baseline={};exec(compile(source,'retained-generated-benchmark-baseline','exec'),baseline)
    with tempfile.TemporaryDirectory(prefix='hmd-generated-guard-bench-') as folder:
        path=Path(folder)/'GENERATED-NO-AUTHORITY.sqlite'
        tables=tuple('generated_'+str(i) for i in range(19))
        with closing(sqlite3.connect(path)) as build:
            for i,table in enumerate(tables):
                build.execute('CREATE TABLE '+table+'(body,sha256)')
                body=json.dumps(dict(generated_only=True,table=i,padding='x'*2048))
                build.execute('INSERT INTO '+table+' VALUES(?,?)',(body,hashlib.sha256(body.encode()).hexdigest()))
            build.commit()
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,isolation_level=None)) as db:
            db.execute('PRAGMA query_only=ON')
            groups=(tables[:16],tables[16:18],tables[18:])
            statements={name:tuple(compiler(group,current.snapshot(db,group)) for group in groups)
                for name,compiler in [('retained',baseline['exact_query']),('optimized',current.exact_query)]}
            functions={'retained':baseline['exact_matches'],'optimized':current.exact_matches}
            records=[]
            for name in ('retained','optimized','optimized','retained'):
                def sample():
                    for _ in range(ITERATIONS):
                        for group,statement in zip(groups,statements[name]):
                            assert functions[name](db,statement,len(group))
                    return dict(calls=ITERATIONS,statements=ITERATIONS*3)
                records.append(dict(variant=name,**measured(sample)))
            plan={name:dict(temp_sort_nodes=sum('TEMP B-TREE' in row[-1]
                for statement in statements[name] for row in db.execute('EXPLAIN QUERY PLAN '+statement)))
                for name in statements}
        # Same generated full locator, complete event/part/series comparison,
        # unchanged guard/progress callbacks; only bounded fetch size differs.
        from tests.test_okx_finish_f4_liquidity_union import LiquidityUnionTests
        from tools.okx_overnight import f_finish_f4_liquidity_union as union
        case=LiquidityUnionTests();case.setUp()
        try:
            count=8193
            events=[(i,5,i*60000,1+(i-1)//4096,64,bytes([i%256])*32) for i in range(1,count+1)]
            parts=[(i,'crypto/okx/liquidity/GENERATED/'+str(i)+'.parquet','b'*64,100,
                min(4096,count-(i-1)*4096)) for i in range(1,4)]
            original=case.locator('generated-full',events=events,parts=parts,
                series=[(5,'nitro_candle','ETH-USDT_ETH-USDT-SWAP','1m',count,60000,count*60000)])
            incoming=case.locator('generated-new',row_id=count+1,event=(count+1)*60000)
            limits=replace(case.limits,index_bytes=8*union.MIB,events=10000,
                batch_rows=union.Limits().batch_rows)
            base=union.authenticated_id_base(original,guard=case.guard,charge=case.charge,limits=limits)
            batches=[];outputs=[]
            for ordinal,size in enumerate((128,256,256,128)):
                union._METADATA_PROOFS.clear()  # Isolate batch size, no warm-proof advantage.
                calls=[0]
                def guard():calls[0]+=1
                target=case.root/('measured-'+str(ordinal)+'.sqlite')
                result=measured(lambda:case.union(original=original,incoming=incoming,destination=target,
                    base=base,limits=replace(limits,batch_rows=size),guard=guard))
                assert result.pop('value')['rows']==count+1
                with closing(sqlite3.connect(target)) as output:
                    logical=hashlib.sha256()
                    for table in union.PUBLIC_COLUMNS:
                        for row in output.execute('SELECT * FROM '+table+' ORDER BY 1'):
                            logical.update(repr(row).encode())
                    outputs.append(logical.hexdigest())
                batches.append(dict(batch_rows=size,guard_calls=calls[0],output_bytes=target.stat().st_size,**result))
            assert len(set(outputs))==1
            assert hashlib.sha256(original.path.read_bytes()).hexdigest()==original.sha256
            assert hashlib.sha256(incoming.path.read_bytes()).hexdigest()==incoming.sha256
            proof_runs=[]
            for reuse in (False,True,True,False):
                union._METADATA_PROOFS.clear()
                union.authenticated_id_base(original,guard=case.guard,charge=case.charge,limits=limits)
                if not reuse:union._METADATA_PROOFS.clear()
                calls=[0]
                def guard():calls[0]+=1
                result=measured(lambda:union.authenticated_id_base(original,
                    guard=guard,charge=case.charge,limits=limits))
                assert result.pop('value')==base
                proof_runs.append(dict(reuse_after_full_rehash=reuse,guard_calls=calls[0],**result))
        finally:case.doCleanups()
    return dict(status='GENERATED_MICROBENCH_ONLY_NOT_QUALIFICATION_OR_FIT',
        baseline_commit=BASELINE,baseline_module_sha256=hashlib.sha256(source).hexdigest(),
        sql=records,sql_query_plans=plan,metadata_batches=batches,identical_logical_output_sha256=outputs[0],
        metadata_proof_runs=proof_runs,
        original_ledgers_opened=0,provider_requests=0,container_starts=0,runtime_writes=0,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


if __name__=='__main__':print(json.dumps(run(),sort_keys=True,indent=2))

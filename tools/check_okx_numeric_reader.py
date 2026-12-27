"""Offline candidate tests and bounded queries; no release or raw deletion."""
import base64
import datetime as dt
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import zipfile

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
NAME='primus-hmd-okx-numeric-reader-check'
FILES=['collectors/__init__.py','collectors/okx/__init__.py','collectors/okx/numeric_archive.py',
       'loaders/__init__.py','loaders/okx_archive.py','tests/__init__.py',
       'tests/test_okx_numeric_archive.py','tests/test_okx_archive_reader.py']


def main():
    if os.getuid()!=1000 or os.environ.get('PRIMUS_HMD_OKX_NUMERIC30_APPROVED')!='approved' or Path.cwd().resolve()!=REPO:
        raise SystemExit('exact approved checkout required')
    os.umask(0o027)
    root=RUNTIME/'state/okx_historical/phase_h04_numeric30'
    root.mkdir(exist_ok=True)
    job=root/('run-'+dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ'));job.mkdir()
    content=io.BytesIO();hashes={}
    with zipfile.ZipFile(content,'w',zipfile.ZIP_DEFLATED) as bundle:
        for name in FILES:
            data=(REPO/name).read_bytes();hashes[name]=hashlib.sha256(data).hexdigest();bundle.writestr(name,data)
    bootstrap='''
import base64, json, pathlib, sys, time, unittest, resource, os
os.umask(0o027)
os.environ['OPENBLAS_NUM_THREADS']='1'
pathlib.Path('/tmp/candidate-source.zip').write_bytes(base64.b64decode(BUNDLE))
sys.path.insert(0,'/tmp/candidate-source.zip')
suite=unittest.defaultTestLoader.loadTestsFromNames(['tests.test_okx_numeric_archive','tests.test_okx_archive_reader'])
result=unittest.TextTestRunner(verbosity=1).run(suite)
if not result.wasSuccessful() or result.skipped:raise SystemExit('candidate tests not fully passed')
from loaders.okx_archive import CandidateArchiveReader
import duckdb
import pyarrow as pa
pa.set_cpu_count(1);pa.set_io_thread_count(1)
results=[]
for source in sorted(pathlib.Path('/input').glob('run-*/*/result.json')):
 doc=json.loads(source.read_text()); meta=doc['variants']['i64-zstd3']; first=doc['members'][0]
 probes=[]
 for iteration in range(4):
  started=time.perf_counter();count=0
  with CandidateArchiveReader(source) as reader:
   for batch in reader.iter_messages(instrument=first['instrument'],start_ms=first['first_ts_ms'],
       end_ms=first['first_ts_ms']+60000,
       columns=['member_ordinal','row_offset','event_ts_ms'] if iteration<2 else None,target_bytes=1024*1024):
    count+=batch.num_rows
    if 'first_batch_s' not in locals():first_batch_s=time.perf_counter()-started
   probes.append({'iteration':iteration,'projection':'metadata' if iteration<2 else 'all_native_fields',
                 'rows':count,'first_batch_seconds':locals().get('first_batch_s'),
                 'seconds':time.perf_counter()-started,'stats':reader.stats})
  if 'first_batch_s' in locals():del first_batch_s
 con=duckdb.connect(':memory:');con.execute("SET memory_limit='256MB'");con.execute('SET threads=1')
 tick=time.perf_counter()
 row=con.execute('SELECT count(*),min(event_ts_ms),max(event_ts_ms) FROM read_parquet(?) WHERE instrument=? AND event_ts_ms>=? AND event_ts_ms<?',
       [str(source.parent/meta['path']),first['instrument'],first['first_ts_ms'],first['first_ts_ms']+60000]).fetchone()
 con.close()
 assert row[0]==probes[0]['rows']
 results.append({'product':doc['raw']['product'],'day':doc['raw']['day'],'snapshot_sha256':__import__('hashlib').sha256(source.read_bytes()).hexdigest(),
                 'probes':probes,'duckdb_count':row[0],'duckdb_seconds':time.perf_counter()-tick,
                 'cache_conditions':'first and repeat query; OS cache not flushed; not certified cold',
                 'replay_released':False})
layouts=[]
for report in sorted(pathlib.Path('/tuning').glob('run-*/result.json')):
 for case in json.loads(report.read_text())['results']:
  if case['encoding']!='group8m-tsdelta-zstd6':continue
  parquet=report.parent/(case['product']+'-'+case['encoding']+'.parquet')
  digest=__import__('hashlib').sha256()
  with parquet.open('rb') as stream:
   for chunk in iter(lambda:stream.read(1024**2),b''):digest.update(chunk)
  assert parquet.stat().st_size==case['bytes'] and digest.hexdigest()==case['sha256']
  source=next(p for p in pathlib.Path('/input').glob('run-*/*/result.json')
              if __import__('hashlib').sha256(p.read_bytes()).hexdigest()==case['source_manifest_sha256'])
  first=json.loads(source.read_text())['members'][0]
  con=duckdb.connect(':memory:');con.execute("SET memory_limit='256MB'");con.execute('SET threads=1')
  tick=time.perf_counter()
  count=con.execute('SELECT count(*) FROM read_parquet(?) WHERE instrument=? AND event_ts_ms>=? AND event_ts_ms<?',
       [str(parquet),first['instrument'],first['first_ts_ms'],first['first_ts_ms']+60000]).fetchone()[0]
  assert count==next(p['duckdb_count'] for p in results if p['product']==case['product'])
  layouts.append({'product':case['product'],'encoding':case['encoding'],'rows':count,
                  'seconds':time.perf_counter()-tick,'sha256':case['sha256'],
                  'scope':'filtered analytical read; not a stateful release test'})
  con.close()
pathlib.Path('/output/result.json').write_text(json.dumps({'status':'CANDIDATE_TRANSPORT_READER_TESTS_AND_QUERIES_PASS_NOT_RELEASED',
 'tests':result.testsRun,'skipped':len(result.skipped),'queries':results,'layout_queries':layouts,
 'peak_rss_kib':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss},indent=2))
print(json.dumps({'tests':result.testsRun,'real_sources':len(results),'released':False}))
'''
    source='BUNDLE='+repr(base64.b64encode(content.getvalue()).decode())+'\n'+bootstrap
    argv=['sudo','-n','docker','run','--rm','--pull','never','--name',NAME,'--network','none','--read-only','--cap-drop','ALL',
          '--pids-limit','64','--cpus','0.5','--memory','768m','--memory-swap','768m','--user','1000:1000',
          '--tmpfs','/tmp:rw,noexec,nosuid,size=64m',
          '--mount',f'type=bind,src={RUNTIME}/state/okx_historical/phase_h03_numeric30,dst=/input,readonly',
          '--mount',f'type=bind,src={RUNTIME}/state/okx_historical/phase_h03_numeric30_tuning,dst=/tuning,readonly',
          '--mount',f'type=bind,src={job},dst=/output','--entrypoint','python','-i',IMAGE,'-B','-']
    packet=dict(source_sha256=hashes,stdin_sha256=hashlib.sha256(source.encode()).hexdigest(),argv=argv,
                image=IMAGE,network=False,canonical_writes=False,raw_prune=False,wall_seconds=120)
    (job/'packet.json').write_text(json.dumps(packet,indent=2))
    print('READER_CHECK='+str(job),flush=True)
    with (job/'worker.log').open('wb') as log:
        try:
            proc=subprocess.run(argv,input=source.encode(),stdout=log,stderr=subprocess.STDOUT,timeout=120)
        except subprocess.TimeoutExpired:
            subprocess.run(['sudo','-n','docker','stop','--timeout','5',NAME],stdout=log,stderr=subprocess.STDOUT,check=False)
            (job/'failure.json').write_text(json.dumps(dict(status='TIME_LIMIT_PRESERVE_INPUTS',released=False,raw_pruned=False)))
            raise SystemExit('reader check timed out; named container stopped, inputs preserved')
    print('READER_CHECK_EXIT='+str(proc.returncode),flush=True)
    raise SystemExit(proc.returncode)


if __name__=='__main__':main()

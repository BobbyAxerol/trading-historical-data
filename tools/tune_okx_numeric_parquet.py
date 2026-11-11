"""Finite re-encoding of completed numeric pilot parts; no raw extraction/deletion."""
import datetime as dt
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'


WORKER=r'''
import hashlib,json,os,pathlib,time,resource,shutil
os.umask(0o027)
import pyarrow as pa
import pyarrow.parquet as pq
pa.set_cpu_count(1);pa.set_io_thread_count(1)
def sha(p):
 h=hashlib.sha256()
 with p.open('rb') as f:
  for b in iter(lambda:f.read(1024**2),b''):h.update(b)
 return h.hexdigest()
def digest(table,schema):
 table=table.cast(schema).combine_chunks();out=pa.BufferOutputStream()
 with pa.ipc.new_stream(out,schema) as w:w.write_table(table,max_chunksize=table.num_rows)
 return hashlib.sha256(out.getvalue()).hexdigest()
results=[]
paths=sorted(pathlib.Path('/input').glob('run-*/*/result.json'))
if LAYOUT:
 paths=[p for p in paths if json.loads(p.read_text())['raw']['product'] in ('ETH-USDT','ETH-USD-SWAP')]
 assert len(paths)==2
for result_path in paths:
 doc=json.loads(result_path.read_text());meta=doc['variants']['i64-zstd3'];source=result_path.parent/meta['path']
 assert sha(source)==meta['sha256']
 r=pq.ParquetFile(source);schema=r.schema_arrow
 enc={r.metadata.schema.column(i).path:'DELTA_BINARY_PACKED' for i in range(r.metadata.num_columns)
      if r.metadata.schema.column(i).path not in ('instrument','action')}
 variants=[
   ('delta-zstd3',dict(use_dictionary=['instrument','action'],column_encoding=enc,compression_level=3)),
   ('delta-zstd6',dict(use_dictionary=['instrument','action'],column_encoding=enc,compression_level=6)),
   ('split-zstd3',dict(use_dictionary=['instrument','action'],use_byte_stream_split=True,compression_level=3))]
 if LAYOUT:
  variants=[
   ('group8m-dict-zstd6',dict(use_dictionary=True,compression_level=6)),
   ('group8m-plain-zstd6',dict(use_dictionary=['instrument','action'],compression_level=6)),
   ('group8m-tsdelta-zstd6',dict(use_dictionary=['instrument','action'],compression_level=6,
       column_encoding={k:'DELTA_BINARY_PACKED' for k in ('member_ordinal','row_offset','event_ts_ms')}))]
 for name,options in variants:
  target=pathlib.Path('/output')/(doc['raw']['product']+'-'+name+'.parquet')
  pending=target.with_suffix('.pending.parquet');tick=time.perf_counter();expected=[]
  with pq.ParquetWriter(pending,schema,compression='zstd',write_statistics=True,**options) as w:
   buffered=[];buffered_bytes=0
   def emit(table):
    assert table.nbytes<=32*1024**2
    expected.append(digest(table,schema));w.write_table(table,row_group_size=table.num_rows)
   for group in range(r.num_row_groups):
    if shutil.disk_usage('/output').free<105*1024**3:raise RuntimeError('disk floor')
    used=sum(p.stat().st_size for p in pathlib.Path('/output').glob('*') if p.is_file())
    if used>2*1024**3:raise RuntimeError('reencoding output cap')
    table=r.read_row_group(group,use_threads=False)
    assert table.nbytes<=32*1024**2
    if not LAYOUT:emit(table)
    else:
     if buffered and buffered_bytes+table.nbytes>8*1024**2:
      emit(pa.concat_tables(buffered));buffered=[];buffered_bytes=0
     buffered.append(table);buffered_bytes+=table.nbytes
   if buffered:emit(pa.concat_tables(buffered))
  with pending.open('rb') as f:os.fsync(f.fileno())
  check=pq.ParquetFile(pending)
  assert check.num_row_groups==len(expected)
  for group,h in enumerate(expected):assert digest(check.read_row_group(group,use_threads=False),schema)==h
  check.close();os.replace(pending,target)
  results.append(dict(product=doc['raw']['product'],raw_bytes=doc['raw']['raw_bytes'],baseline_bytes=meta['bytes'],
        encoding=name,bytes=target.stat().st_size,sha256=sha(target),rows=meta['rows'],
        seconds=time.perf_counter()-tick,exact_readback='PASS',source_manifest_sha256=sha(result_path),
        row_groups=len(expected),layout_target_bytes=8*1024**2 if LAYOUT else None))
  pathlib.Path('/output/progress.json').write_text(json.dumps(results,indent=2))
  print(json.dumps(results[-1]),flush=True)
 r.close()
pathlib.Path('/output/result.json').write_text(json.dumps(dict(status='EXACT_NUMERIC_REENCODING_COMPLETE_NOT_REPLAY_RELEASED',
 results=results,peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss),indent=2))
'''


def main(layout=False):
    if os.getuid()!=1000 or Path.cwd().resolve()!=REPO or os.environ.get('PRIMUS_HMD_OKX_NUMERIC30_APPROVED')!='approved':
        raise SystemExit('approved exact checkout only')
    os.umask(0o027)
    base=RUNTIME/'state/okx_historical/phase_h03_numeric30_tuning';base.mkdir(exist_ok=True)
    previous_bytes=sum(p.stat().st_size for p in base.rglob('*') if p.is_file())
    if previous_bytes>=2*1024**3:raise SystemExit('aggregate tuning output cap, no reset')
    out=base/('run-'+dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ'));out.mkdir()
    argv=['sudo','-n','docker','run','--rm','--pull','never','--name','primus-hmd-okx-numeric-tuning',
          '--network','none','--read-only','--cap-drop','ALL','--pids-limit','64','--cpus','0.5',
          '--memory','768m','--memory-swap','768m','--user','1000:1000','--tmpfs','/tmp:rw,noexec,nosuid,size=64m',
          '--mount',f'type=bind,src={RUNTIME}/state/okx_historical/phase_h03_numeric30,dst=/input,readonly',
          '--mount',f'type=bind,src={out},dst=/output','--entrypoint','python','-i',IMAGE,'-B','-']
    source='LAYOUT='+repr(layout)+'\n'+WORKER.replace("if used>2*1024**3",'if used>'+str(2*1024**3-previous_bytes))
    (out/'packet.json').write_text(json.dumps(dict(argv=argv,stdin_sha256=hashlib.sha256(source.encode()).hexdigest(),
       source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),image=IMAGE,wall_seconds=300,
       output_bytes_cap=2*1024**3-previous_bytes,prior_output_bytes=previous_bytes,
       layout_comparison=layout,raw_reads=False,raw_deletion=False,release=False),indent=2))
    print('TUNING='+str(out),flush=True)
    with (out/'worker.log').open('wb') as log:
        try:
            proc=subprocess.run(argv,input=source.encode(),stdout=log,stderr=subprocess.STDOUT,timeout=300)
        except subprocess.TimeoutExpired:
            subprocess.run(['sudo','-n','docker','stop','--timeout','5','primus-hmd-okx-numeric-tuning'],stdout=log,stderr=subprocess.STDOUT,check=False)
            (out/'failure.json').write_text(json.dumps(dict(status='TIME_LIMIT_PRESERVE_INPUTS',released=False,raw_pruned=False)))
            raise SystemExit('tuning timed out; named container stopped, inputs preserved')
    print('TUNING_EXIT='+str(proc.returncode),flush=True)
    raise SystemExit(proc.returncode)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--layout-approved',action='store_true')
    main(parser.parse_args().layout_approved)

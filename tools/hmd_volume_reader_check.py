"""Ephemeral rc7 wheel smoke, canonical Parquet footers and bounded replay.

No checkout import, consumer install, network, data writes or release changes.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

RUNTIME=Path('/srv/primus/historical-market-data')
ART=RUNTIME/'state/volume_migration/20261110/checkpoint-first'
RELEASE=RUNTIME/'releases/okx-core30/20261109T055910Z'
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'

BOOTSTRAP=r'''
import hashlib,json,os,pathlib,subprocess,sys,time,venv,zipfile
os.environ['HISTORICAL_MARKET_DATA_ROOT']='/storage'
packet=json.loads(pathlib.Path('/artifact/reader-packet.json').read_text())
wheel=next(pathlib.Path('/release').glob('*.whl'))
assert hashlib.sha256(wheel.read_bytes()).hexdigest()==packet['wheel_sha256']
with zipfile.ZipFile('/source.zip') as z:
 pathlib.Path('/tmp/requirements-reader.lock').write_bytes(z.read('requirements-reader.lock'))
venv.EnvBuilder(with_pip=True).create('/tmp/reader-env')
python='/tmp/reader-env/bin/python'
subprocess.run([python,'-m','pip','install','--no-compile','--no-cache-dir','--no-index',
 '--disable-pip-version-check','--find-links','/release/wheelhouse','--require-hashes',
 '-r','/tmp/requirements-reader.lock'],check=True,timeout=180)
subprocess.run([python,'-m','pip','install','--no-compile','--no-cache-dir','--no-index',
 '--no-deps',str(wheel)],check=True,timeout=30)
program=r"""
import datetime as dt,gc,hashlib,json,os,pathlib,resource,time
import pyarrow as pa,pyarrow.parquet as pq
pa.set_cpu_count(1);pa.set_io_thread_count(1)
import data_loader as d
assert 'site-packages' in d.__file__
started=time.monotonic();results=[]
def probe(name,call):
 tick=time.monotonic();frame=call();assert not frame.empty,name+' returned no rows'
 results.append(dict(endpoint=name,rows=len(frame),columns=list(frame.columns),seconds=time.monotonic()-tick,
  first_time=str(frame['time'].min()) if 'time' in frame else None,
  last_time=str(frame['time'].max()) if 'time' in frame else None))
 gc.collect();pa.default_memory_pool().release_unused();return frame
window=dict(start_date='2026-08-20',end_date='2026-08-21',limit=3,check_val=True)
def available_window(loader,symbol):
 # Select an actual stored day from footer statistics, never invent coverage.
 for p in sorted(loader._get_new_path().glob('symbol='+symbol+'/**/*.parquet')):
  with pq.ParquetFile(p) as f:
   if not f.metadata.num_rows:continue
   column=f.schema_arrow.names.index('time');stats=f.metadata.row_group(0).column(column).statistics
   if stats and stats.has_min_max:
    at=stats.min
    if isinstance(at,dt.date):
     return dict(window,start_date=at.isoformat(),end_date=(at+dt.timedelta(days=1)).isoformat())
 raise AssertionError('no stored timestamp for '+loader.DATASET_NAME)
vn_window=available_window(d.VnFutures1m(),'VN30F1M')
for name,symbol in [('CryptoBinance1m','ETHUSDT'),('CryptoBinanceSpot1m','BTCUSDT'),
 ('CryptoBinanceQuarterly1m','BTCUSDT_260925'),('VnStockDaily','FPT'),
 ('VnFutures1m','VN30F1M'),('VnDerivativesContinuous1m','VN30F1M'),
 ('VnDerivativesContinuousDaily','VN30F1M'),('BinanceOrderBookSnapshot1h','BTCUSDT')]:
 probe(name,lambda n=name,s=symbol:getattr(d,n)().load(symbols=s,**(vn_window if n=='VnFutures1m' else window)))
for symbol in ('BTCUSDT','ETHUSDT'):
 probe('BinanceFuturesMetrics5m:'+symbol,lambda s=symbol:d.BinanceFuturesMetrics5m().load(symbols=s,**window))
probe('CryptoBinance1m:15min',lambda:d.CryptoBinance1m().load_resampled('DOGEUSDT',timeframe='15min',**window))
probe('VnFutures1m:5min',lambda:d.VnFutures1m().load_resampled('VN30F1M',timeframe='5min',**vn_window))
for name,symbol in [('CryptoDailyMatrix','ETHUSDT'),('VNDailyMatrix','FPT')]:
 for feature in ('open','high','low','close','volume'):
  probe(name+':'+feature,lambda n=name,s=symbol,f=feature:getattr(d,n)().load(feature=f,symbols=s,**window))
raw=probe('DeribitOptionTrades',lambda:d.DeribitOptionTrades().load(**window))
surface=probe('DeribitOptionSnapshots5m',lambda:d.DeribitOptionSnapshots5m().load(**window))
held=int(surface['instrument_id'].iloc[0])
probe('DeribitOptionOverlay',lambda:d.DeribitOptionOverlay().load(held,start_date='2026-08-20',end_date='2026-08-21',check_val=True))
probe('DeribitOptionExecutionProxy',lambda:d.DeribitOptionExecutionProxy().load(**window))
from loaders.okx_books import CoreBookReader
from loaders.okx_replay import HistoricalOrderBook
replays=[]
for symbol in ('BETH-ETH','ETH-USDT','ETH-USD-SWAP','ETH-USDT-SWAP'):
 with CoreBookReader.from_released('/storage',symbol) as r:
  at=r.segments[0][2]['snapshots'][0]['ts_ms']
 def iso(n):return dt.datetime.fromtimestamp(n/1000,dt.timezone.utc).isoformat()
 request=dict(venue='OKX',instruments=[symbol],start_date=iso(at),end_date=iso(at+60000),
  end_exclusive=True,depth=100,check_val=True)
 with HistoricalOrderBook().open_replay(target_bytes=65536,**request) as s:
  batch=next(s.iter_batches(max_rows=16),None);assert batch is not None
  cursor=s.continuation;last=batch.select(['member_ordinal','row_offset']).to_pylist()[-1]
  emitted=batch.num_rows;assert batch.nbytes<=65536
 with HistoricalOrderBook().open_replay(target_bytes=65536,after=cursor,**request) as s:
  following=next(s.iter_batches(max_rows=16),None)
  if following is not None:assert following.select(['member_ordinal','row_offset']).to_pylist()[0]!=last
 replays.append(dict(instrument=symbol,first_batch_rows=emitted,cursor_resume=True,target_bytes=65536))
footers=0;rows=0;schemas={}
for top in ('crypto','vn','options'):
 for base,dirs,files in os.walk(pathlib.Path('/storage')/top):
  for name in files:
   if not name.endswith('.parquet') or '.pending' in name:continue
   p=pathlib.Path(base)/name
   try:
    with pq.ParquetFile(p) as reader:
     footers+=1;rows+=reader.metadata.num_rows
     schema=hashlib.sha256(str(reader.schema_arrow).encode()).hexdigest()
     schemas[schema]=schemas.get(schema,0)+1
   except FileNotFoundError:
    if json.loads(pathlib.Path('/artifact/reader-packet.json').read_text())['stage'].startswith('after'):raise
    continue # Initial source smoke may overlap an atomic live replacement.
manifest=pathlib.Path('/storage/_primus_metadata/release_manifest.json').read_bytes()
report=dict(status='REAL_READER_AND_CANONICAL_FOOTERS_PASS',wheel_import=d.__file__,
 manifest_sha256=hashlib.sha256(manifest).hexdigest(),loader_queries=results,replays=replays,
 parquet_files=footers,footer_rows=rows,schemas=schemas,seconds=time.monotonic()-started,
 peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,data_written=False,network_requests=0)
pathlib.Path('/artifact/reader-result.json').write_text(json.dumps(report,sort_keys=True))
print(json.dumps(dict(status=report['status'],queries=len(results),replays=len(replays),parquet_files=footers)))
"""
subprocess.run([python,'-I','-B','-c',program],check=True,timeout=360)
'''


def run(stage):
    output=ART/('reader-'+stage);output.mkdir()
    os.chown(output,1000,1000);os.chmod(output,0o750)
    wheel=RELEASE/'primus_historical_market_data-0.1.0rc7-py3-none-any.whl'
    packet=dict(wheel_sha256=hashlib.sha256(wheel.read_bytes()).hexdigest(),
        runner_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        bootstrap_sha256=hashlib.sha256(BOOTSTRAP.encode()).hexdigest(),stage=stage)
    for name,body in [('reader-packet.json',json.dumps(packet)),('reader-bootstrap.py',BOOTSTRAP)]:
        p=output/name;p.write_text(body);os.chown(p,1000,1000);os.chmod(p,0o640)
    name='primus-hmd-volume-reader-'+stage+'-20261110'
    argv=['/usr/bin/docker','run','-d','--name',name,'--pull','never','--restart','no',
        '--network','none','--read-only','--user','1000:1000','--cap-drop','ALL',
        '--security-opt','no-new-privileges','--cpus','1','--memory','1g','--memory-swap','1g',
        '--pids-limit','128','--tmpfs','/tmp:rw,exec,nosuid,size=768m',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
        '-e','HISTORICAL_MARKET_DATA_ROOT=/storage',
        '--mount',f'type=bind,src={RUNTIME}/storage,dst=/storage,readonly',
        '--mount',f'type=bind,src={output},dst=/artifact',
        '--mount',f'type=bind,src={RELEASE},dst=/release,readonly',
        '--mount',f'type=bind,src={RUNTIME}/state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1/manifest-read-pin-20261110/source.zip,dst=/source.zip,readonly',
        '--entrypoint','python',IMAGE,'-I','-B','/artifact/reader-bootstrap.py']
    subprocess.run(argv,check=True,timeout=30);until=time.monotonic()+600
    while time.monotonic()<until:
        info=json.loads(subprocess.check_output(['/usr/bin/docker','inspect',name],text=True))[0]
        if not info['State']['Running']:break
        pid=info['State']['Pid']
        rel=next(line.split(':',2)[2] for line in Path(f'/proc/{pid}/cgroup').read_text().splitlines() if line.startswith('0::'))
        used=int(dict(line.split() for line in (Path('/sys/fs/cgroup')/rel.lstrip('/')/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        if used>300:
            subprocess.run(['/usr/bin/docker','stop','--timeout','0',name],check=True)
            raise RuntimeError('isolated reader CPU bound exceeded')
        time.sleep(1)
    logs=subprocess.check_output(['/usr/bin/docker','logs',name],stderr=subprocess.STDOUT)
    (output/'reader.log').write_bytes(logs)
    if info['State']['Running']:
        subprocess.run(['/usr/bin/docker','stop','--timeout','0',name],check=True)
        raise RuntimeError('isolated reader wall bound')
    if info['State']['ExitCode'] or not (output/'reader-result.json').exists():
        raise RuntimeError('real reader smoke failed; evidence retained')
    print((output/'reader-result.json').read_text()[:1800],flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('stage',choices=('before','before-retry1','before-retry2','after','after-retry1'))
    args=p.parse_args()
    if os.getuid()!=0 or os.environ.get('PRIMUS_HMD_CHECKPOINT_VOLUME_20261110_APPROVED')!='approved':
        raise SystemExit('exact approved readonly reader packet required')
    os.umask(0o027);run(args.stage)


if __name__=='__main__':main()

"""Plan (read-only), or execute ONE separately reviewed offline H07 B packet.

--plan is not approval. --run requires the exact deterministic plan digest
reviewed by the owner, not an earlier generic OKX approval variable. The worker
holds cross-project-runtime heavy locks even if the launching shell disconnects.
No new provider requests, canonical publication, installs in consumer homes,
Docker build/pull, raw deletion, or automatic budget/deadline extension.
"""
from __future__ import annotations
import argparse
import datetime as dt
import fcntl
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import zipfile

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
OKX = RUNTIME/'state/okx_historical'
CONFIG = REPO/'configs/okx_derivatives30.packet.json'
sys.path.insert(0, str(REPO))
from collectors.okx.derivative_batch import digest_json, select_inputs
from collectors.okx.numeric_archive import ArchiveError, atomic_json, sha

LOCKS = [OKX/'phase_h03_numeric30/pilot.lock', OKX/'phase_h03_estimate/pilot.lock',
         OKX/'phase_h09_raw30/batch.lock', OKX/'phase_h02/metadata.lock',
         RUNTIME/'state/locks/maintenance__single_heavy.lock']


def source_package():
    """Deterministic reviewed ZIP, not a mutable source bind or Docker image."""
    names = ['requirements-reader.lock', 'requirements-build.lock', 'storage_manifest.py',
             'tools/run_okx_derivatives30.py', 'configs/okx_derivatives30.packet.json']
    for folder in ('collectors', 'loaders'):
        names.extend(str(p.relative_to(REPO)) for p in (REPO/folder).rglob('*.py'))
    out = io.BytesIO()
    with zipfile.ZipFile(out, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
        for name in sorted(set(names)):
            info = zipfile.ZipInfo(name, date_time=(1980,1,1,0,0,0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o100440 << 16
            archive.writestr(info, (REPO/name).read_bytes())
    return out.getvalue()


def plan():
    import hashlib
    config = json.loads(CONFIG.read_text())
    if config['input_root'] != str(OKX): raise ArchiveError('unexpected input root')
    inventory = OKX/config['inventory_relative']
    if sha(inventory) != config['inventory_sha256']: raise ArchiveError('inventory pin changed')
    inputs = select_inputs(json.loads(inventory.read_text()))
    qualified = OKX/config['qualified_run']
    if sha(qualified/'derivative-result.json') != config['qualified_result_sha256']:
        raise ArchiveError('prior whole-source qualification pin changed')
    from loaders.okx_derivative_books import resolve_bundle
    qualified_root = qualified/'derivatives-shadow'
    bundle, bundle_sha = resolve_bundle(qualified_root)
    if bundle_sha != json.loads((qualified/'derivative-result.json').read_text())['bundle_sha256']:
        raise ArchiveError('prior qualified bundle pin changed')
    qualified_refs = {r['path']: r['sha256'] for entry in bundle['instruments'].values()
                      for r in entry['segments']}
    source = source_package(); adoptions = {}
    for kind, family in [('futures','ETH-USD-futureschain'), ('option','ETH-USD-optionchain')]:
        key = family+'-2026-11-01'
        receipt = OKX/'phase_h03_numeric30/run-20261107T110514Z'/key/'result.json'
        day = qualified/'derivatives-shadow/crypto/okx/eth_coin_derivatives/version=v1'/(kind+'-2026-11-01.json')
        report = json.loads(day.read_text())
        if (report['source_receipt_sha256'] != sha(receipt)
                or qualified_refs.get(str(day.relative_to(qualified_root))) != sha(day)):
            raise ArchiveError('prior qualified source/index mismatch')
        adoptions[key] = dict(key=key, receipt_relative=str(receipt.relative_to(OKX)),
            receipt_sha256=sha(receipt), qualification_relative=str(day.relative_to(OKX)),
            qualification_sha256=sha(day), source_part_relative=str((receipt.parent/'i64-zstd6.parquet').relative_to(OKX)),
            source_part_sha256=json.loads(receipt.read_text())['variants']['i64-zstd6']['sha256'])
    config.update(config_sha256=sha(CONFIG), source_zip_sha256=hashlib.sha256(source).hexdigest(),
        commit=subprocess.check_output(['git','rev-parse','HEAD'],cwd=REPO,text=True).strip(),
        branch=subprocess.check_output(['git','branch','--show-current'],cwd=REPO,text=True).strip(),
        inputs=inputs, input_count=60, new_normalizations=58, reused_normalizations=2,
        raw_bytes=sum(i['raw_bytes'] for i in inputs), adoptions=adoptions,
        deadline_epoch=dt.datetime.fromisoformat(config['deadline_utc']).timestamp(),
        locks=[str(p) for p in LOCKS], network='none')
    return config, source


BOOTSTRAP = r'''
import fcntl,hashlib,json,os,pathlib,subprocess,sys,time,venv,zipfile
output=pathlib.Path('/output'); packet=json.loads((output/'packet.json').read_text())
locks=[]
for path in sorted(pathlib.Path('/locks').iterdir()):
    handle=path.open('a');fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB);locks.append(handle)
if hashlib.sha256((output/'source.zip').read_bytes()).hexdigest()!=packet['source_zip_sha256']:
    raise RuntimeError('reviewed source ZIP changed')
source=pathlib.Path('/tmp/reviewed');source.mkdir()
with zipfile.ZipFile(output/'source.zip') as archive:
    for name in archive.namelist():
        relative=pathlib.Path(name)
        if relative.is_absolute() or '..' in relative.parts:raise RuntimeError('unsafe source ZIP')
        target=source/relative;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(archive.read(name))
sys.path.insert(0,str(source))
from collectors.okx.derivative_batch import AttemptLedger,cgroup_cpu_seconds
from collectors.okx.numeric_archive import atomic_json
ledger=AttemptLedger(output/'ledger.json',packet);remaining=ledger.begin();attempt=ledger.state['attempts']
started=time.monotonic();child_started=False
try:
    venv.EnvBuilder(with_pip=True).create('/tmp/batch-env');python='/tmp/batch-env/bin/python'
    subprocess.run([python,'-m','pip','install','--no-index','--no-cache-dir','--disable-pip-version-check',
        '--find-links','/wheelhouse','--require-hashes','-r',str(source/'requirements-reader.lock'),
        '-r',str(source/'requirements-build.lock')],check=True,timeout=180)
    if time.monotonic()-started>packet['limits']['setup_wall_seconds']:
        raise RuntimeError('finite setup budget')
    program="import sys;sys.path.insert(0,'/tmp/reviewed');from collectors.okx.derivative_batch import run_batch;run_batch('/output',attempt="+str(attempt)+")"
    child_started=True
    subprocess.run([python,'-I','-B','-c',program],check=True,
        timeout=min(remaining['wall_seconds']-(time.monotonic()-started),packet['deadline_epoch']-time.time()))
finally:
    result=output/'attempt-result.json'
    doc=json.loads(result.read_text()) if result.exists() else {}
    current=AttemptLedger(output/'ledger.json',packet,active_attempt=attempt)
    if doc.get('attempt')==attempt:
        current.finish(cpu_seconds=cgroup_cpu_seconds(),wall_seconds=time.monotonic()-started,
                       expanded_bytes=doc['expanded_bytes'],success=doc['success'])
    elif not child_started:
        current.finish(cpu_seconds=cgroup_cpu_seconds(),wall_seconds=time.monotonic()-started,
                       expanded_bytes=current.state['expanded_bytes'],success=False)
    else:
        print('UNCLEAN_WORKER_STOP: retain RUNNING ledger; investigate before resume',flush=True)
'''


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    modes=parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--plan',action='store_true'); modes.add_argument('--run',action='store_true')
    parser.add_argument('--expected-plan-sha256')
    args=parser.parse_args(); packet,source=plan(); binding=digest_json(packet)
    if args.plan:
        print(json.dumps(dict(plan_sha256=binding,packet=packet),indent=2,sort_keys=True));return
    if (os.getuid()!=1000 or Path.cwd().resolve()!=REPO or packet['branch']!='feat/option-ingestion'
            or args.expected_plan_sha256!=binding
            or os.environ.get('PRIMUS_HMD_OKX_DERIVATIVES30_APPROVED')!=binding):
        raise SystemExit('exact owner-reviewed plan digest, Bobby checkout and new scoped approval required')
    if dt.datetime.now(dt.timezone.utc).timestamp()>=packet['deadline_epoch']:
        raise SystemExit('absolute deadline expired; no reset without a new review')
    from collectors.okx.core30 import monitor_health
    health=monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',dt.datetime.now(dt.timezone.utc).timestamp())
    if not health['healthy']:raise SystemExit('fresh passing monitor required: '+','.join(health['reasons']))
    if sha(RUNTIME/'storage/_primus_metadata/release_manifest.json')!=packet['manifest_sha256']:
        raise SystemExit('shared release changed; never overwrite it')
    if shutil.disk_usage(RUNTIME).free<packet['limits']['free_floor_bytes']+packet['limits']['output_bytes']:
        raise SystemExit('reserve plus full new output cap must fit before starting')
    subprocess.run(['sudo','-n','docker','image','inspect',packet['image']],check=True,stdout=subprocess.DEVNULL)
    os.umask(0o027); output=OKX/packet['output_relative'];output.mkdir(parents=True,exist_ok=True)
    if (output/'packet.json').exists():
        if json.loads((output/'packet.json').read_text())!=packet:raise SystemExit('immutable packet mismatch')
    else:
        atomic_json(output/'packet.json',packet)
        with (output/'source.zip').open('xb') as stream:stream.write(source);stream.flush();os.fsync(stream.fileno())
    ledger=output/'ledger.json'
    state=json.loads(ledger.read_text()) if ledger.exists() else dict(status='NEW',attempts=0)
    if state['status']=='COMPLETE':print('Already complete; inspect candidate-result.json, no new work started.');return
    if state['status']=='RUNNING':raise SystemExit('existing active/unclean attempt: inspect, never automatically reset')
    adopted=output/'adopted';adopted.mkdir(exist_ok=True)
    for key,spec in packet['adoptions'].items():
        src=OKX/spec['source_part_relative'];target=adopted/(key+'.parquet')
        if sha(src)!=spec['source_part_sha256']:raise SystemExit('pinned pilot part changed')
        if not target.exists():os.link(src,target,follow_symlinks=False)
        if sha(target)!=spec['source_part_sha256']:raise SystemExit('reused hardlink changed')
    for lock in LOCKS:
        lock.parent.mkdir(parents=True,exist_ok=True)
        with lock.open('a') as handle:fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
    attempt=state['attempts']+1;name=f'primus-hmd-okx-derivatives30-{binding[:10]}-a{attempt}'
    command=['sudo','-n','docker','run','--name',name,'--pull','never','--restart','no','--network','none',
        '--read-only','--user','1000:1000','--cap-drop','ALL','--security-opt','no-new-privileges',
        '--cpus','2','--memory','4g','--memory-swap','4g','--pids-limit','128',
        '--tmpfs','/tmp:rw,exec,nosuid,size=768m','--log-driver','local',
        '--log-opt','max-size=16m','--log-opt','max-file=3',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1']
    for src,dest,readonly in [(OKX,'/input',True),(output,'/output',False),
            (RUNTIME/'storage','/storage',True),(RUNTIME/'state/monitoring','/monitor',True),
            (RUNTIME/'releases/okx-core30/20261109T055910Z/wheelhouse','/wheelhouse',True)]:
        command+=['--mount',f'type=bind,src={src},dst={dest}'+(',readonly' if readonly else '')]
    for i,lock in enumerate(LOCKS):command+=['--mount',f'type=bind,src={lock},dst=/locks/{i}.lock']
    command+=['--entrypoint','python',packet['image'],'-I','-B','-c',BOOTSTRAP]
    atomic_json(output/f'launch-attempt-{attempt}.json',dict(plan_sha256=binding,container=name,argv=command))
    print(f'PLAN_SHA256={binding}\nOUTPUT={output}\nCONTAINER={name}',flush=True)
    with (output/f'attempt-{attempt}.log').open('xb') as log:
        result=subprocess.run(command,stdout=log,stderr=subprocess.STDOUT)
    print('EXIT='+str(result.returncode),flush=True);raise SystemExit(result.returncode)


if __name__=='__main__':main()

"""Exact approved existing CORE30 offline job; no fetch/release/raw prune."""
from __future__ import annotations
import argparse
import base64
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import zipfile

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
OKX=RUNTIME/'state/okx_historical'
ROOT=OKX/'phase_h03_core30/20261005-20261103'
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
MANIFEST_SHA='7bc7cde13b8d08973770166b7a58bf003f2db490d069659d1d7954a69836ed8e'
INVENTORY_SHA='e11882e63158274407964966ea5e4702e57070887578793897501aba73498120'
NAME='primus-hmd-okx-core30'
EXTENSION=REPO/'configs/okx_core30_resume_20261108.packet.json'
PRODUCTS={'BETH-ETH','ETH-USDT','ETH-USD-SWAP','ETH-USDT-SWAP'}
FILES=['collectors/__init__.py','collectors/okx/__init__.py','collectors/okx/numeric_archive.py',
       'collectors/okx/core30.py','loaders/__init__.py','loaders/okx_archive.py',
       'loaders/okx_books.py','tests/__init__.py','tests/test_okx_core30.py',
       'tests/test_okx_numeric_archive.py','tests/test_okx_archive_reader.py']

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def bundle():
    buffer=io.BytesIO(); hashes={}
    with zipfile.ZipFile(buffer,'w',zipfile.ZIP_DEFLATED) as archive:
        for name in FILES:
            data=(REPO/name).read_bytes(); hashes[name]=hashlib.sha256(data).hexdigest(); archive.writestr(name,data)
    bootstrap="import base64,pathlib,sys,os; os.umask(0o027); p=pathlib.Path('/tmp/source.zip'); p.write_bytes(base64.b64decode("+repr(base64.b64encode(buffer.getvalue()).decode())+")); sys.path.insert(0,str(p)); "
    return bootstrap,hashes

def main(check=False,resume=False,extension=False):
    if os.getuid()!=1000 or Path.cwd().resolve()!=REPO or os.environ.get('PRIMUS_HMD_OKX_CORE30_APPROVED')!='approved':
        raise SystemExit('exact Bobby checkout/CORE30 approval required')
    if extension and (not resume or os.environ.get('PRIMUS_HMD_OKX_CORE30_RESUME_20261108_APPROVED')!='approved'):
        raise SystemExit('exact reviewed Nov8 resume-extension approval required')
    if subprocess.check_output(['git','branch','--show-current'],text=True).strip()!='feat/option-ingestion':
        raise SystemExit('wrong branch')
    inventory=OKX/'phase_h09_raw30/20261005-20261103/inventory.json'
    if digest(inventory)!=INVENTORY_SHA or digest(RUNTIME/'storage/_primus_metadata/release_manifest.json')!=MANIFEST_SHA:
        raise SystemExit('inventory/authority changed; no restore/bypass')
    inputs=[x for x in json.loads(inventory.read_text())['files'] if x['product'] in PRODUCTS]
    dates={(dt.date(2026,10,5)+dt.timedelta(days=i)).isoformat() for i in range(30)}
    if (len(inputs)!=120 or {(x['product'],x['day']) for x in inputs}!={(p,d) for p in PRODUCTS for d in dates}
            or any(x['status']!='CAPTURED' for x in inputs)):
        raise SystemExit('exact4x30 input identity required')
    # Verify/reuse all four already complete pilot files first, then the small
    # remaining inputs. Manifest chronology is explicit day order, not work order.
    inputs.sort(key=lambda x:(x['day']!='2026-11-01',x['raw_bytes']))
    monitor=json.loads((RUNTIME/'state/monitoring/discord_monitor.json').read_text())
    if (time.time()-dt.datetime.fromisoformat(monitor['updated_at']).timestamp()>180
            or monitor['status']!='pass' or monitor.get('blocked_checks')):
        raise SystemExit('monitor not healthy/fresh')
    if shutil.disk_usage(RUNTIME).free < (105+40)*1024**3:
        raise SystemExit('needs40GiB output plus105GiB free reserve')
    os.umask(0o027)
    bootstrap,hashes=bundle()
    job=OKX/'phase_h04_core30_tests'/dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ') if check else ROOT
    job.mkdir(parents=True,exist_ok=not check)
    if not check and not resume and (job/'packet.json').exists():
        raise SystemExit('packet consumed: no implicit reset/resume; inspect persisted evidence first')
    if resume and (not (job/'packet.json').is_file() or not (job/'failure.json').is_file()):
        raise SystemExit('reviewed graceful failure receipt required; never guess a killed process budget')
    argv=['sudo','-n','docker','run','--rm','--pull','never','--name',NAME+('-tests' if check else ''),
          '--network','none','--read-only','--cap-drop','ALL','--pids-limit','128',
          '--cpus','1' if check else '2','--memory','1g' if check else '4g',
          '--memory-swap','1g' if check else '4g','--user','1000:1000',
          '--tmpfs','/tmp:rw,noexec,nosuid,size=128m',
          '--mount',f'type=bind,src={OKX},dst={OKX},readonly',
          '--mount',f'type=bind,src={job},dst={job}',
          '--mount',f'type=bind,src={RUNTIME}/state/monitoring,dst=/monitor,readonly',
          '--mount',f'type=bind,src={RUNTIME}/storage/_primus_metadata,dst=/canonical,readonly',
          '-e','OPENBLAS_NUM_THREADS=1','-e','PYTHONDONTWRITEBYTECODE=1',
          '-e','PRIMUS_HMD_OKX_CORE30_APPROVED=approved',
          '-e','PRIMUS_HMD_OKX_CORE30_OUTPUT='+str(job),'--entrypoint','python',IMAGE,'-B','-c']
    if check:
        source=bootstrap+"import unittest; r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(['tests.test_okx_numeric_archive','tests.test_okx_archive_reader','tests.test_okx_core30'])); sys.exit(0 if r.wasSuccessful() and not r.skipped else 1)"
        (job/'packet.json').write_text(json.dumps(dict(source_sha256=hashes,argv=argv,image=IMAGE,wall_seconds=120),indent=2))
        timeout=120
    else:
        checks=sorted((OKX/'phase_h04_core30_tests').glob('*/result.json'))
        if not checks or json.loads(checks[-1].read_text())!={'passed':True,'source_sha256':hashes}:
            raise SystemExit('matching-source tests must pass before worker')
        adopted={}
        for path in (OKX/'phase_h03_numeric30').glob('run-*/*/result.json'):
            doc=json.loads(path.read_text()); item=doc.get('raw',{})
            if item in inputs:
                key=item['logical_file_key']
                if key in adopted: raise SystemExit('ambiguous pilot adoption')
                adopted[key]=dict(path=str(path),sha256=digest(path))
        if len(adopted)!=4: raise SystemExit('expected4existing core pilot results')
        packet=dict(mode='CORE30_EXISTING_ONLY',inputs=inputs,adopted=adopted,image=IMAGE,
                    source_sha256=hashes,runner_sha256=digest(__file__),inventory_sha256=INVENTORY_SHA,
                    manifest_sha256=MANIFEST_SHA,argv=argv,started_at=dt.datetime.now(dt.timezone.utc).isoformat(),
                    deadline_epoch=time.time()+12*3600,git_head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
                    limits=dict(cpu_seconds=24000,expanded_bytes=240*1024**3,output_bytes=40*1024**3),
                    raw_bytes=sum(x['raw_bytes'] for x in inputs),network_requests=0,canonical_write=False,raw_prune=False)
        source=bootstrap+"from collectors.okx.core30 import main; main()"
        timeout=12*3600+60
    with ExitStack() as stack:
        if not check:
            for path in (OKX/'phase_h03_numeric30/pilot.lock',OKX/'phase_h03_estimate/pilot.lock',
                         OKX/'phase_h09_raw30/batch.lock',OKX/'phase_h02/metadata.lock',
                         RUNTIME/'state/locks/maintenance__single_heavy.lock'):
                handle=stack.enter_context(path.open('a'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            packet_path=job/'packet.json'
            if resume:
                original=json.loads(packet_path.read_text())
                failure=json.loads((job/'failure.json').read_text())
                if (original['inputs']!=inputs or original['manifest_sha256']!=MANIFEST_SHA
                        or original['inventory_sha256']!=INVENTORY_SHA or original['image']!=IMAGE
                        or 'cpu_seconds' not in failure):
                    raise SystemExit('scope/authority/failure-budget mismatch')
                progress=json.loads((job/'progress.json').read_text())
                committed=progress.get('results',[])
                if len(committed)!=failure['completed'] or progress['completed']!=len(committed):
                    raise SystemExit('failure/progress committed-count mismatch')
                pins={x['product']+'_'+x['day']:x['result_sha256'] for x in committed}
                if len(pins)!=len(committed):
                    raise SystemExit('duplicate committed resume identity')
                for row in committed:
                    expected=job/(row['product']+'_'+row['day'])/'result.json'
                    if str(expected)!=row['result'] or digest(expected)!=row['result_sha256']:
                        raise SystemExit('committed result receipt changed before resume')
                attempts=job/'attempts';attempts.mkdir(exist_ok=True)
                old_failures=[json.loads(p.read_text()) for p in attempts.glob('failure-*.json')]
                sys.path.insert(0,str(REPO))
                from collectors.okx.core30 import resume_limits, extend_resume_authority
                authority=original
                grant=None
                if extension:
                    if (job/'budget-extension-20261108.json').exists():
                        raise SystemExit('Nov8 budget extension already consumed; no implicit restart')
                    grant=json.loads(EXTENSION.read_text())
                    authority=extend_resume_authority(original,grant,digest(packet_path),digest(job/'failure.json'),time.time())
                remaining_limits,prior_expanded,charged=resume_limits(authority,failure,old_failures,time.time())
                # Retain every incomplete generated directory. Never overwrite a
                # partial footer, discard evidence, or debit output only once.
                stamp=dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
                for item in inputs:
                    part=job/(item['product']+'_'+item['day'])
                    if part.exists() and not (part/'result.json').exists():
                        if part.is_symlink() or part.resolve().parent!=job.resolve():
                            raise SystemExit('unsafe partial path')
                        quarantine=job/'quarantine';quarantine.mkdir(exist_ok=True)
                        os.rename(part,quarantine/(part.name+'-'+stamp))
                packet.update(deadline_epoch=authority['deadline_epoch'],prior_expanded_bytes=prior_expanded,
                              original_packet_sha256=digest(packet_path),prior_cpu_seconds=charged,
                              prior_failure_sha256=digest(job/'failure.json'),resume_results=pins)
                packet['limits']=remaining_limits
                if grant is not None:
                    packet.update(approved_extension_sha256=digest(EXTENSION),
                                  cumulative_cpu_limit=authority['limits']['cpu_seconds'])
                    with (job/'budget-extension-20261108.json').open('x') as handle:
                        json.dump(dict(approval=grant,sha256=digest(EXTENSION)),handle,indent=2,sort_keys=True)
                        handle.flush();os.fsync(handle.fileno())
                packet_path=attempts/('packet-'+stamp+'.json')
                # Docker options must precede IMAGE/entrypoint arguments.
                position=argv.index('--entrypoint')
                argv[position:position]=['-e','PRIMUS_HMD_OKX_CORE30_PACKET='+str(packet_path)]
                packet['argv']=argv
                os.rename(job/'failure.json',attempts/('failure-'+stamp+'.json'))
                if (job/'worker.log').exists():
                    packet['prior_worker_log_sha256']=digest(job/'worker.log')
                    os.rename(job/'worker.log',attempts/('worker-'+stamp+'.log'))
                timeout=max(1,authority['deadline_epoch']-time.time()+60)
            with packet_path.open('x') as handle:
                json.dump(packet,handle,indent=2,sort_keys=True);handle.flush();os.fsync(handle.fileno())
        print('CORE30_JOB='+str(job),flush=True)
        with (job/'worker.log').open('wb') as log:
            try:
                proc=subprocess.run(argv+[source],stdout=log,stderr=subprocess.STDOUT,timeout=timeout)
            except subprocess.TimeoutExpired:
                subprocess.run(['sudo','-n','docker','stop','--timeout','10',NAME+('-tests' if check else '')],check=False)
                raise SystemExit('deadline; named worker stopped, outputs/raw preserved')
        if check:
            (job/'result.json').write_text(json.dumps(dict(passed=proc.returncode==0,source_sha256=hashes),sort_keys=True))
        print('CORE30_EXIT='+str(proc.returncode),flush=True)
        raise SystemExit(proc.returncode)

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    actions=parser.add_mutually_exclusive_group(required=True)
    actions.add_argument('--check',action='store_true');actions.add_argument('--run-approved',action='store_true')
    actions.add_argument('--resume-approved',action='store_true')
    parser.add_argument('--budget-extension-approved',action='store_true',
                        help='consume only the exact owner-approved Nov8 evidence-bound extension')
    args=parser.parse_args()
    if args.budget_extension_approved and not args.resume_approved:
        parser.error('--budget-extension-approved requires --resume-approved')
    main(args.check,args.resume_approved,args.budget_extension_approved)

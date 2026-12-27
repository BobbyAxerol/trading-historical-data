"""One explicitly approved Q recovery. --check has no writes or provider I/O."""
import argparse
import datetime as dt
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import zipfile

REPO = Path('/srv/primus/src/historical-market-data')
sys.path.insert(0, str(REPO))
from tools import run_reference_packet_q_20261112 as original
from collectors.okx.core30 import monitor_health
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.reference_q_recovery import DEBIT
import time

OUTPUT = original.OUTPUT/'resume-r1'
NAME = original.NAME+'-r1'
PRIOR_PINS = {
    'registration.json': '120f431c2c7eb0d84426ef2989954c98b3110e11ef6087e7f6988afc69ba0abf',
    'source.zip': 'b9def205e0891308ea41ff35ed33fe7bdce52d06eb55195e850d6093e07d340d',
    'result.json': '6e02b22b3a05dd8f99e3834c48dacd7345fbd4eec26e828be267a74b15279871',
    'network-ledger.json': '5127f1244fd9cd53b62509a9c7560b91e29fb7b4ea0c61c814b560d87fd33aa6',
    'series/index-release30/source/checkpoint.json': '1431919648301c19b5325d08317a0ef254a047c714aea24a928be57b49c023d1',
}


def main():
    p = argparse.ArgumentParser(); g = p.add_mutually_exclusive_group(required=True)
    g.add_argument('--check', action='store_true'); g.add_argument('--run-approved', action='store_true')
    args = p.parse_args()
    if os.getuid()!=1000 or Path.cwd().resolve()!=REPO:
        raise SystemExit('exact Bobby checkout only')
    if subprocess.check_output(['git','branch','--show-current'],text=True).strip()!='feat/option-ingestion':
        raise SystemExit('wrong branch')
    if OUTPUT.exists():
        raise SystemExit('one recovery already registered; never reset/repeat')
    for name, expected in PRIOR_PINS.items():
        if sha(original.OUTPUT/name)!=expected:
            raise SystemExit('original Q evidence drift: '+name)
    old = json.loads((original.OUTPUT/'registration.json').read_text())
    if (sha(original.RUNTIME/'storage/_primus_metadata/release_manifest.json')!=original.MANIFEST
            or sha('/etc/primus-hmd-volume/policy.json')!=original.POLICY):
        raise SystemExit('authority drift; no automatic repin')
    if not monitor_health(original.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy']:
        raise SystemExit('fresh passing monitor required')
    guard = json.loads(subprocess.check_output(['sudo','-n','python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
    if guard['status']!='ACTIVE_BINDINGS_VERIFIED':
        raise SystemExit('volume inactive')
    inspected = json.loads(subprocess.check_output(['sudo','-n','docker','inspect',original.NAME],timeout=20))[0]
    state, host = inspected['State'], inspected['HostConfig']
    if (inspected['Id']!='207100475d4239d1aaf41f38a2d5cd3e4fc6102a5f5b01507d8a2000e678cbce'
            or inspected['Image']!=original.IMAGE or state['Status']!='exited'
            or state['ExitCode']!=1 or state['OOMKilled'] or state['Running'] or state['Restarting']
            or host['NanoCpus']!=10**9 or host['Memory']!=1024**3 or host['MemorySwap']!=1024**3
            or host['PidsLimit']!=128 or not host['ReadonlyRootfs']):
        raise SystemExit('exact clean stopped Q identity/resources required')
    cp_path = original.OUTPUT/'series/index-release30/source/checkpoint.json'
    cp = json.loads(cp_path.read_text())
    if (len(cp['pages'])!=305 or sum(p['rows'] for p in cp['pages'])!=30500
            or cp['after']!=1791920400000 or cp['status']!='PAGE_BUDGET_REACHED'):
        raise SystemExit('exact305page checkpoint required')
    for i, ref in enumerate(cp['pages']):
        if ref['path']!=f'page-{i:06d}.json' or sha(cp_path.parent/ref['path'])!=ref['sha256']:
            raise SystemExit('original source page changed')
    if list(original.OUTPUT.rglob('*.parquet')):
        raise SystemExit('unexpected old numeric output; no overwrite')
    facts = dict(status='APPROVED_RECOVERY_CHECK_PASS_NOT_STARTED', prior_debit=DEBIT,
        resume_wall_limit=590, resume_cpu_hard_limit=222, remaining_attempts=294,
        prior_pins=PRIOR_PINS, manifest_sha256=original.MANIFEST,
        volume_policy_sha256=original.POLICY, end_ms=old['end_ms'], image=original.IMAGE,
        volume_identity_sha256=sha(original.IDENTITY), output_device=os.stat(original.OUTPUT).st_dev,
        prior_output_bytes=sum(p.stat().st_size for p in original.OUTPUT.rglob('*') if p.is_file()))
    if args.check:
        print(json.dumps(facts,sort_keys=True)); return
    if os.environ.get('PRIMUS_HMD_Q_RESUME_R1_20261112_APPROVED')!='approved':
        raise SystemExit('exact owner-approved one-use Q recovery required')
    os.umask(0o027); OUTPUT.mkdir(exist_ok=False)
    # Same physical host bind path for hardlinks; no cross-Docker-mount link.
    source_dir = OUTPUT/'series/index-release30/source'; source_dir.mkdir(parents=True)
    for ref in cp['pages']:
        os.link(cp_path.parent/ref['path'],source_dir/ref['path'],follow_symlinks=False)
    shutil.copyfile(cp_path,source_dir/'checkpoint.json')
    names = original.SOURCES + ['collectors/okx/reference_q_recovery.py',
        'tools/reference_packet_q_resume_worker.py','tools/resume_reference_packet_q_20261112.py']
    memory, hashes = io.BytesIO(), {}
    with zipfile.ZipFile(memory,'w',zipfile.ZIP_DEFLATED) as z:
        for name in names:
            body = (REPO/name).read_bytes(); hashes[name]=hashlib.sha256(body).hexdigest(); z.writestr(name,body)
    source = memory.getvalue()
    with (OUTPUT/'source.zip').open('xb') as f:
        f.write(source); f.flush(); os.fsync(f.fileno())
    registration = dict(facts,status='OWNER_APPROVED_Q_RECOVERY_ONE_USE',
        source_sha256=hashes,source_zip_sha256=hashlib.sha256(source).hexdigest(),
        head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),dirty_source=True,
        registered_at=dt.datetime.now(dt.timezone.utc).isoformat(),prior_budgets_reset=False)
    atomic_json(OUTPUT/'registration.json',registration)
    bootstrap = ("import hashlib,sys,zipfile,runpy,time,os;from pathlib import Path;"
        "os.environ['HMD_Q_RESUME_STARTED']=str(time.time());p=Path('/output/source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={registration['source_zip_sha256']!r};"
        "z=zipfile.ZipFile(p);assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist());"
        "z.extractall('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "runpy.run_path('/tmp/source/tools/reference_packet_q_resume_worker.py',run_name='__main__')")
    argv = ['sudo','-n','docker','run','-d','--pull','never','--name',NAME,
        '--restart','no','--read-only','--cap-drop','ALL','--security-opt','no-new-privileges',
        '--cpus','1','--memory','1g','--memory-swap','1g','--pids-limit','128',
        '--user','1000:1000','--tmpfs','/tmp:rw,nosuid,size=64m',
        '--log-opt','max-size=1m','--log-opt','max-file=2',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
        '--mount',f'type=bind,src={OUTPUT},dst=/output',
        '--mount',f'type=bind,src={original.OUTPUT},dst=/prior,readonly',
        '--mount',f'type=bind,src={original.RUNTIME}/storage/_primus_metadata,dst=/canonical,readonly',
        '--mount',f'type=bind,src={original.RUNTIME}/state/monitoring,dst=/monitor,readonly',
        '--mount',f'type=bind,src={original.RUNTIME}/logs,dst=/local-check,readonly',
        '--mount',f'type=bind,src={original.IDENTITY},dst=/volume-identity.json,readonly',
        '--mount','type=bind,src=/etc/primus-hmd-volume/policy.json,dst=/volume-policy.json,readonly',
        '--entrypoint','python',original.IMAGE,'-I','-B','-c',bootstrap]
    atomic_json(OUTPUT/'argv.json',argv)
    cid = subprocess.check_output(argv,text=True,timeout=45).strip()
    atomic_json(OUTPUT/'launch.json',dict(container_id=cid,name=NAME,restart=False))
    print(json.dumps(dict(status='STARTED_Q_CHECKPOINT_RECOVERY',container_id=cid,output=str(OUTPUT))))


if __name__=='__main__':
    main()

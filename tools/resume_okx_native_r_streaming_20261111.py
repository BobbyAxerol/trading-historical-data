"""ONE owner-approved harness recovery; reuse shadow, no budget/deadline reset."""
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import signal
import shutil
import subprocess
import sys
import time

REPO=Path('/srv/primus/src/historical-market-data')
sys.path.insert(0,str(REPO))
from tools import release_okx_derivatives30 as original
from collectors.okx.derivative_release import _require,document_pins
from collectors.okx.derivative_publish import reader_artifact,plan_digest,publish
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.core30 import monitor_health

OLD=original.ROOT/'20261111T123357Z'
PACKET_SHA='e6da48aa1ec95f92a76ea299e20c778f3a6a3238ae1ef7d524cf9fd40fa919f8'
PLAN_SHA='51d81a178e53d34d3c5ab41eb101b6569215cd87f37b85a6e736c2152ab2a0e8'
DEADLINE=dt.datetime(2026,11,11,13,3,57,tzinfo=dt.timezone.utc).timestamp()
# Old host lifetime <100s at1CPU; exited worker lifetime <30s at1CPU.
# Debit both FULL ceilings plus5s margin, not guessed lost CPU samples.
PRIOR_CPU_DEBIT=135
CHANGED={'tests/test_data_loader_parquet.py','tests/test_okx_derivative_publish.py'}


def validate_source_amendment(pins, old_pins):
    _require(set(pins)==set(old_pins) and {p for p,d in old_pins.items() if pins[p]!=d}==CHANGED,
             'only the TWO reviewed harness files may change')


def remaining_wall(now):
    remaining=int(DEADLINE-now)
    _require(remaining>240,'insufficient original wall budget for installed acceptance')
    return remaining


def main():
    _require(os.getuid()==1000 and Path.cwd().resolve()==REPO and not sys.argv[1:] and
        os.environ.get('PRIMUS_HMD_R_HARNESS_RECOVERY_20261111_APPROVED')=='approved','exact one-use recovery authority')
    _require(sha(OLD/'packet.json')==PACKET_SHA and sha(OLD/'plan.json')==PLAN_SHA,'retained R pins changed')
    old=json.loads((OLD/'packet.json').read_text());plan=json.loads((OLD/'plan.json').read_text())
    _require(plan_digest(plan)==old['plan_sha256'],'retained plan digest changed')
    info=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',
        'primus-hmd-okx-derivative-R-20261111t123357z'],text=True,timeout=10))[0]
    s=info['State']
    _require(info['Image']==original.IMAGE and not s['Running'] and s['ExitCode']==1 and not s['OOMKilled']
        and s['StartedAt']=='2026-11-11T12:35:06.701043794Z'
        and s['FinishedAt']=='2026-11-11T12:35:36.061326072Z','exact clean harness failure required')
    log=(OLD/'worker.log').read_text()
    _require('FAILED (errors=9)' in log and 'matching reader/R regression failed' in log,
             'different R failure; no recovery authority')
    reader_artifact(original.READER,original.READER_SHA,source_root=REPO)
    body,pins=original.sources()
    validate_source_amendment(pins,old['source_files'])
    _require(sha('/etc/primus-hmd-volume/policy.json')==original.POLICY_SHA,'volume policy drift')
    authority=original.RUNTIME/'storage/_primus_metadata/release_manifest.json'
    def host_cpu():
        me=resource.getrusage(resource.RUSAGE_SELF);children=resource.getrusage(resource.RUSAGE_CHILDREN)
        return me.ru_utime+me.ru_stime+children.ru_utime+children.ru_stime
    cpu_start=host_cpu();published=False;job=None;last_volume=0
    def guard():
        nonlocal last_volume
        _require(time.time()<DEADLINE,'ORIGINAL R deadline; no reset')
        _require(host_cpu()-cpu_start<1500-PRIOR_CPU_DEBIT-10,'remaining host CPU stop margin')
        _require(sha(authority)==(plan['proposed_manifest_sha256'] if published else original.PRIOR_SHA),'canonical pin drift')
        _require(monitor_health(original.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],'fresh monitor required')
        original.host_headroom()
        if time.monotonic()-last_volume>10:
            subprocess.run(['sudo','-n','python3','-I','-B','/etc/primus-hmd-volume/guard.py','--require-active'],
                check=True,timeout=15,stdout=subprocess.DEVNULL);last_volume=time.monotonic()
            accepted_parts={str(OLD/'shadow'/p['target_relative']):p for p in plan['part_links']}
            total=0
            for folder in (OLD,job) if job is not None else (OLD,):
                for path in folder.rglob('*'):
                    _require(not path.is_symlink(),'unexpected output symlink')
                    if not path.is_file():continue
                    item=accepted_parts.get(str(path))
                    if item and path.samefile(original.CANDIDATE/item['source_relative']):continue
                    total+=path.stat().st_size
            _require(total<=512*1024**2,'ORIGINAL amended aggregate metadata output cap')
    guard()
    with ExitStack() as stack:
        for name in json.loads((original.CANDIDATE/'packet.json').read_text())['locks']:
            f=stack.enter_context(Path(name).open('r+'));fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        original.completed_worker()
        for relative,pin in document_pins(plan).items():
            guard();path=OLD/'shadow'/relative
            _require(path.stat().st_size==pin['bytes'] and sha(path)==pin['sha256'],'retained staged metadata changed')
        for relative,digest in plan['source_pins'].items():
            _require(sha(original.CANDIDATE/relative)==digest,'candidate evidence changed')
        for item in plan['part_links']:
            _require((OLD/'shadow'/item['target_relative']).samefile(original.CANDIDATE/item['source_relative']),
                     'retained60 shadow hardlinks changed')
        guard()
        remaining=remaining_wall(time.time())
        job=original.ROOT/'20261111-harness-recovery-v5';job.mkdir(mode=0o750)
        packet=dict(old,source_files=pins,source_zip_sha256=hashlib.sha256(body).hexdigest(),
            limits=dict(old['limits'],cpu_seconds=1500-PRIOR_CPU_DEBIT,wall_seconds=remaining),
            recovery=dict(owner_approved=True,prior_packet_sha256=PACKET_SHA,prior_plan_sha256=PLAN_SHA,
                prior_cpu_upper_debit=PRIOR_CPU_DEBIT,original_deadline_utc='2026-11-11T13:03:57Z',
                changed_files=sorted(CHANGED),shadow_reused=True,helper_sha256=sha(__file__)))
        atomic_json(job/'packet.json',packet);shutil.copyfile(OLD/'plan.json',job/'plan.json')
        (job/'source.zip').write_bytes(body)
        shutil.copyfile(REPO/'tools/okx_derivative_release_worker.py',job/'worker.py')
        (job/'shadow').mkdir()
        name='primus-hmd-okx-derivative-R-harness-20261111-v5'
        command=['sudo','-n','docker','run','-d','--name',name,'--pull','never','--restart','no',
            '--network','none','--read-only','--user','1000:1000','--cap-drop','ALL','--security-opt','no-new-privileges',
            '--cpus','1','--memory','2g','--memory-swap','2g','--pids-limit','128',
            '--tmpfs','/tmp:rw,exec,nosuid,size=1536m','-e','PYTHONDONTWRITEBYTECODE=1',
            '-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1','-e','MKL_NUM_THREADS=1',
            '-e','HISTORICAL_MARKET_DATA_ROOT=/storage',
            '--mount',f'type=bind,src={job},dst=/output',
            '--mount',f'type=bind,src={OLD}/shadow,dst=/output/shadow,readonly',
            '--mount',f'type=bind,src={original.RUNTIME}/storage,dst=/storage,readonly',
            '--mount',f'type=bind,src={original.RUNTIME}/state/monitoring,dst=/monitor,readonly',
            '--mount',f'type=bind,src={original.READER.parent},dst=/reader-artifact,readonly',
            '--mount',f'type=bind,src={original.WHEELHOUSE},dst=/wheelhouse,readonly',
            '--entrypoint','/usr/bin/timeout',original.IMAGE,'--signal=TERM','--kill-after=5s',
            str(remaining),'python','-I','-B','/output/worker.py']
        atomic_json(job/'command.json',dict(argv=command));subprocess.run(command,check=True,timeout=30)
        try:
            while True:
                guard()
                info=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',name],text=True,timeout=10))[0]
                if not info['State']['Running']:break
                pid=info['State']['Pid']
                rel=next(l.split(':',2)[2] for l in Path(f'/proc/{pid}/cgroup').read_text().splitlines() if l.startswith('0::'))
                cpu=int(dict(l.split() for l in (Path('/sys/fs/cgroup')/rel.lstrip('/')/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
                _require(cpu+host_cpu()-cpu_start+PRIOR_CPU_DEBIT<1490,'original aggregate CPU stop margin')
                time.sleep(2)
            _require(info['State']['ExitCode']==0 and not info['State']['OOMKilled'],'recovery failed;retain,no retry')
        except BaseException:
            subprocess.run(['sudo','-n','docker','stop','--timeout','5',name],check=False,stdout=subprocess.DEVNULL)
            raise
        finally:
            logs=subprocess.run(['sudo','-n','docker','logs','--tail','600',name],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=15)
            (job/'worker.log').write_bytes(logs.stdout)
        acceptance=json.loads((job/'acceptance.json').read_text())
        spent=json.loads((job/'worker-accounting.json').read_text())['cpu_seconds']
        _require(spent+host_cpu()-cpu_start+PRIOR_CPU_DEBIT<=1500,'original total CPU exceeded')
        for relative,digest in pins.items():_require(sha(REPO/relative)==digest,'reviewed source changed')
        def acl(staged,parent):
            paths=[staged,*sorted(staged.rglob('*'))]
            for at in range(0,len(paths),100):
                subprocess.run(['setfacl','-m','g:996:r-X',*[str(p) for p in paths[at:at+100]]],check=True)
            for p in [parent,*parent.parents]:
                if p==original.RUNTIME/'storage/crypto/okx':break
                subprocess.run(['setfacl','-m','g:996:r-X',str(p)],check=True)
        names=[s['instrument'] for s in acceptance['public_reader_smokes']]
        def users(destination):
            results={}
            for user in ('bobby','thanhvuong'):
                guard();results[user]=original.reader_probe(user,destination,plan,endpoint=False,instruments=names)
            atomic_json(job/'actual-user-acl.json',results)
        with (original.RUNTIME/'state/locks/manifest__storage_release.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            receipt=publish(OLD/'shadow',original.CANDIDATE,original.RUNTIME/'storage',plan,acceptance,
                expected_manifest_sha256=original.PRIOR_SHA,guard=guard,grant_readers=acl,prerelease_reader_check=users)
        published=True;atomic_json(job/'publication.json',receipt)
        destination=original.RUNTIME/'storage'/plan['entry']['canonical_components'][0]
        actual={}
        for user in ('bobby','thanhvuong'):
            guard();actual[user]=original.reader_probe(user,destination,plan,endpoint=True,instruments=names)
        _require(spent+host_cpu()-cpu_start+PRIOR_CPU_DEBIT<=1500,'original total CPU exceeded after users')
        guard();atomic_json(job/'actual-user-endpoints.json',actual)
        receipt.update(status='PUBLISHED_NATIVE_ETH_DERIVATIVES',actual_users=['bobby','thanhvuong'],
            prior_cpu_upper_debit=PRIOR_CPU_DEBIT,worker_cpu_seconds=spent,
            completed_at=dt.datetime.now(dt.timezone.utc).isoformat(),shadow_reused=True)
        atomic_json(job/'publication.json',receipt);print(json.dumps(receipt,sort_keys=True))


if __name__=='__main__':
    def interrupted(*_):raise RuntimeError('owner recovery interrupted; retain,no automatic retry')
    signal.signal(signal.SIGTERM,interrupted)
    main()

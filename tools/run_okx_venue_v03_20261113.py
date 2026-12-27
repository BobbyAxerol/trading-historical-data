"""One-use independent V03 preparation, finite clean R2 wait and frozen launch."""
import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import tempfile
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import exclusive_file
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.venue_bars import require
from collectors.okx.venue_v03_packet import APPROVAL,BOOT,CAPS,GIB,IDENTITY_SHA,MANIFEST,PREP_DEBIT
from tools.okx_overnight.n02_bundle import closure,pack
from tools.run_okx_nonbook_t1_20261112 import REPO,RUNTIME,IMAGE,IDENTITY,LEASES,POLICY

ROOT=RUNTIME/'state/okx_historical/phase_venue_compat/20261113-v03-v1'
NAME='primus-hmd-okx-venue-v03-20261113-v1'
R2_ROOT=ROOT.parent/'20261113-v02-v1/recovery-r2'
R2_NAME='primus-hmd-okx-venue-v02r2-20261113-v1'
QUEUE_DEADLINE=1794573940.7070596  # R2 original absolute deadline plus120s for actual exit.
TESTS=['tests.test_okx_venue_bars','tests.test_okx_venue_inventory','tests.test_okx_venue_views',
       'tests.test_okx_venue_reader','tests.test_okx_venue_minute_plan',
       'tests.test_okx_venue_minute_capture','tests.test_okx_venue_minute_transport',
       'tests.test_okx_venue_v03_packet','tests.test_okx_venue_daily_v2',
       'tests.test_storage_manifest','tests.test_binance_usdm_quarterly']
ROOTS=['tools/okx_venue_v03_worker.py','tools/run_okx_venue_v03_20261113.py','tests/__init__.py',
       'data_loader.py','primus/__init__.py','primus/historical_market_data/__init__.py',
       *[name.replace('.','/')+'.py' for name in TESTS]]


def lease_admission():
    with ExitStack() as stack:
        for path in [RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES]:
            handle=stack.enter_context(open(path,'r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)


def r2_binding():
    doc=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',R2_NAME],text=True,timeout=20))[0]
    require(doc['Image']==IMAGE and doc['RestartCount']==0 and not doc['State']['OOMKilled'],
            'V03_R2_IDENTITY_OR_OOM')
    reg=json.loads((R2_ROOT/'registration.json').read_bytes())
    require(sha(R2_ROOT/'source.zip')==reg['source_zip_sha256'],'V03_R2_FROZEN_SOURCE_DRIFT')
    return dict(container_id=doc['Id'],registration_sha256=sha(R2_ROOT/'registration.json'),
        source_zip_sha256=reg['source_zip_sha256'])


def r2_settled(binding=None):
    doc=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',R2_NAME],text=True,timeout=20))[0]
    require(doc['Image']==IMAGE and doc['RestartCount']==0 and not doc['State']['OOMKilled'],
            'V03_R2_IDENTITY_OR_OOM')
    if binding:
        require(doc['Id']==binding['container_id']
            and sha(R2_ROOT/'registration.json')==binding['registration_sha256'],
            'V03_PINNED_PREDECESSOR_CHANGED')
    if doc['State']['Running']:return None
    require(doc['State']['Status']=='exited' and (R2_ROOT/'result.json').is_file(),
            'V03_R2_TERMINAL_RECEIPT_REQUIRED')
    result=json.loads((R2_ROOT/'result.json').read_bytes())
    require(result['status'] in {'V02R2_STOPPED_RETAIN_ALL','V02R2_PRIVATE_FINISHED_WITH_EXPLICIT_QUARANTINE'}
        and isinstance(result.get('cpu_seconds_charged'),(int,float)),'V03_R2_UNRECOGNIZED_TERMINAL')
    require(not binding or sha(R2_ROOT/'source.zip')==binding['source_zip_sha256'],
            'V03_PINNED_PREDECESSOR_SOURCE_CHANGED')
    quarantine=[item['request']['instrument']['inst_id'] for item in result.get('quarantined',[])
        if item.get('status')=='QUARANTINED_WHOLE_SERIES_SOURCE_LISTING_CONFLICT']
    return dict(container_id=doc['Id'],exit_code=doc['State']['ExitCode'],quarantined_symbols=sorted(quarantine),
        finished_at=doc['State']['FinishedAt'],result_sha256=sha(R2_ROOT/'result.json'),
        source_zip_sha256=sha(R2_ROOT/'source.zip'),status=result['status'])


def preflight():
    require(os.getuid()==1000 and Path.cwd().resolve()==REPO,'V03_EXACT_BOBBY_CHECKOUT')
    require(subprocess.check_output(['git','branch','--show-current'],text=True).strip()=='feat/option-ingestion',
            'V03_EXACT_BRANCH')
    mount=json.loads(subprocess.check_output(['sudo','-n','python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
    require(mount['status']=='ACTIVE_BINDINGS_VERIFIED','V03_MOUNT_GUARD')
    require(sha(RUNTIME/'storage/_primus_metadata/release_manifest.json')==MANIFEST
        and sha('/etc/primus-hmd-volume/policy.json')==POLICY and sha(IDENTITY)==IDENTITY_SHA
        and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==BOOT,'V03_PIN_DRIFT')
    require(monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
            'V03_MONITOR_GATE')
    require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=8*GIB,
            'V03_HOST_MEMORY_ADMISSION')
    disk={}
    for name,path,floor in (('volume',ROOT.parent,306),('local',RUNTIME/'logs',105)):
        st=os.statvfs(path);free=st.f_bavail*st.f_frsize
        require(free>=floor*GIB and st.f_favail>=100000,'V03_DISK_INODE_ADMISSION')
        disk[name]=dict(available_bytes=free,free_inodes=st.f_favail)
    return dict(manifest_sha256=MANIFEST,policy_sha256=POLICY,identity_sha256=IDENTITY_SHA,boot_id=BOOT,host=disk)


def image_regression(raw):
    with tempfile.TemporaryDirectory(prefix='hmd-v03-fixture-') as tmp:
        source=Path(tmp)/'source.zip';exclusive_file(source,raw)
        script=("import sys,signal,unittest;signal.alarm(110);sys.path.insert(0,'/source.zip');"
            "r=unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromNames("+
            repr(TESTS)+"));sys.exit(0 if r.wasSuccessful() and not r.skipped else 1)")
        argv=['/usr/local/bin/primus-build','--wait','--','sudo','-n','docker','run','--rm','--pull','never',
            '--network','none','--read-only','--cap-drop','ALL','--security-opt','no-new-privileges',
            '--cgroup-parent','primus-build.slice','--cpus','2','--memory','2g','--memory-swap','2g',
            '--pids-limit','128','--user','1000:1000','--ulimit','cpu=40:45',
            '--tmpfs','/tmp:rw,nosuid,size=64m','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
            '--mount',f'type=bind,src={source},dst=/source.zip,readonly',
            '--entrypoint','python',IMAGE,'-I','-B','-c',script]
        tested=subprocess.run(argv,text=True,capture_output=True,timeout=150)
        print(tested.stdout,end='');print(tested.stderr,end='',file=sys.stderr);tested.check_returncode()
        return dict(returncode=0,stdout=tested.stdout,stderr=tested.stderr,cpu_debit=45,network='none')


def docker_argv(source_sha):
    script=("import hashlib,sys,runpy;from pathlib import Path;p=Path('/output/source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={source_sha!r};"
        "sys.path.insert(0,str(p));runpy.run_module('tools.okx_venue_v03_worker',run_name='__main__')")
    argv=['sudo','-n','docker','run','-d','--pull','never','--name',NAME,'--restart','no','--read-only',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','2','--memory','2g',
        '--memory-swap','2g','--pids-limit','128','--user','1000:1000',
        '--tmpfs','/tmp:rw,nosuid,size=128m','--log-opt','max-size=1m','--log-opt','max-file=2',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
        '--mount',f'type=bind,src={ROOT},dst=/output',
        '--mount',f'type=bind,src={RUNTIME}/storage/_primus_metadata,dst=/canonical,readonly',
        '--mount',f'type=bind,src={RUNTIME}/state/monitoring,dst=/monitor,readonly',
        '--mount',f'type=bind,src={RUNTIME}/logs,dst=/local-check,readonly',
        '--mount',f'type=bind,src={IDENTITY},dst=/identity.json,readonly',
        '--mount','type=bind,src=/etc/primus-hmd-volume/policy.json,dst=/policy.json,readonly']
    for index,path in enumerate([RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES]):
        argv+=['--mount',f'type=bind,src={path},dst=/lease{index}']
    return argv+['--entrypoint','python',IMAGE,'-B','-c',script]


def main():
    parser=argparse.ArgumentParser(description=__doc__);mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--check',action='store_true');mode.add_argument('--run-approved',action='store_true')
    parser.add_argument('--wait-for-r2',action='store_true');args=parser.parse_args()
    facts=preflight()
    if args.check:
        print(json.dumps(dict(status='NOT_ACTIVATED',registered=ROOT.exists(),caps=CAPS,facts=facts,
            r2_settled=r2_settled(),runtime_writes=0)));return
    require(os.environ.get(APPROVAL)=='approved' and not ROOT.exists(),'V03_ONE_OWNER_APPROVED_REGISTRATION')
    require(time.time()<QUEUE_DEADLINE-180,'V03_FINITE_ADMISSION_WINDOW')
    sources=closure(REPO,ROOTS);raw,pins=pack(sources);binding=r2_binding()
    command=['/usr/local/bin/primus-build','--wait','--','/home/bobby/pool_alpha/.venv/bin/python','-B',
        '-m','unittest',*TESTS]
    tested=subprocess.run(command,text=True,capture_output=True,timeout=150)
    print(tested.stdout,end='');print(tested.stderr,end='',file=sys.stderr);tested.check_returncode()
    image_test=image_regression(raw)
    require(sources==closure(REPO,ROOTS),'V03_TESTED_SOURCE_DRIFT')
    usage=resource.getrusage(resource.RUSAGE_SELF);child=resource.getrusage(resource.RUSAGE_CHILDREN)
    prep=usage.ru_utime+usage.ru_stime+child.ru_utime+child.ru_stime+45+90
    require(prep<PREP_DEBIT-40,'V03_PREPARATION_DEBIT')
    os.umask(0o027);ROOT.mkdir(parents=True,exist_ok=False);exclusive_file(ROOT/'source.zip',raw)
    source_sha=hashlib.sha256(raw).hexdigest()
    atomic_json(ROOT/'queue.json',dict(status='ONE_APPROVED_FROZEN_QUEUE_NO_WORKER_NO_GET',
        caps=CAPS,source_zip_sha256=source_sha,source_sha256=pins,at_epoch=time.time(),
        admission_deadline_epoch=QUEUE_DEADLINE,prep_conservative_cpu_seconds=prep,
        command=command,tests=dict(returncode=0,stdout=tested.stdout,stderr=tested.stderr),
        image_tests=image_test,head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
        guide_sha256=sha(REPO/'OKX_V03_EXECUTION_20261113.md'),r2_binding=binding,facts=facts))
    try:
        while True:
            require(time.time()<QUEUE_DEADLINE,'V03_ADMISSION_DEADLINE_NO_RESET')
            settled=r2_settled(binding)
            if settled is not None:
                try:lease_admission();break
                except BlockingIOError:pass
            require(args.wait_for_r2,'V03_R2_OR_HISTORICAL_LOCK_STILL_ACTIVE')
            print('V03_FROZEN_QUEUE_WAIT_NO_GET_NO_WRITER_LOCK',flush=True);time.sleep(30)
        facts=preflight();require(sha(ROOT/'source.zip')==source_sha,'V03_QUEUED_SOURCE_DRIFT')
        now=time.time()
        registration=dict(status='OWNER_APPROVED_ONE_V03_PRIVATE_CAPTURE',**facts,caps=CAPS,
            activation_ms=int(now*1000),deadline_epoch=now+CAPS['wall_seconds'],prep_cpu_debit=PREP_DEBIT,
            output_device=ROOT.stat().st_dev,image=IMAGE,source_zip_sha256=source_sha,
            r2_settled=settled,queue_sha256=sha(ROOT/'queue.json'),consumer_released=False,raw_deleted=0)
        exclusive_file(ROOT/'registration.json',json.dumps(registration,sort_keys=True).encode())
        launched=subprocess.run(docker_argv(source_sha),text=True,capture_output=True,timeout=30)
        atomic_json(ROOT/'launch.json',dict(returncode=launched.returncode,stdout=launched.stdout,stderr=launched.stderr))
        launched.check_returncode();cid=launched.stdout.strip()
        doc=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],text=True,timeout=20))[0]
        host=doc['HostConfig']
        require(doc['Image']==IMAGE and host['NanoCpus']==2*10**9
            and host['Memory']==host['MemorySwap']==2*GIB and host['PidsLimit']==128
            and host['ReadonlyRootfs'] and host['RestartPolicy']['Name']=='no'
            and doc['Config']['User']=='1000:1000','V03_ACTUAL_CONTAINER_CAPS')
        atomic_json(ROOT/'container.json',dict(container_id=cid,name=NAME,image=IMAGE,
            cpus=2,memory_bytes=2*GIB,memory_swap_bytes=2*GIB,pids_limit=128,restart='no'))
        print(json.dumps(dict(status='V03_LAUNCHED_NOT_ACCEPTED',container_id=cid,
            deadline_epoch=registration['deadline_epoch'],consumer_released=False)),flush=True)
    except BaseException as exc:
        atomic_json(ROOT/'controller-failure.json',dict(type=type(exc).__name__,message=str(exc)[:240],
            at_epoch=time.time(),no_automatic_retry=True));raise


if __name__=='__main__':main()

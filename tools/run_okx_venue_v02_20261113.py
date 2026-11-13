"""Owner-approved ONE finite V02. Check mode never activates or writes runtime."""
import argparse
from contextlib import ExitStack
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
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_venue_v02_worker import CAPS
from tools.run_okx_nonbook_t1_20261112 import REPO,RUNTIME,IMAGE,IDENTITY,LEASES,POLICY

ROOT=RUNTIME/'state/okx_historical/phase_venue_compat/20261113-v02-v1'
NAME='primus-hmd-okx-venue-v02-20261113-v1'
GUIDE='OKX_OHLCV_METRICS_UNIVERSE_V1_20261113.md'
APPROVAL='PRIMUS_HMD_OKX_V02_20261113_APPROVED'
TESTS=['tests.test_okx_venue_journal','tests.test_okx_venue_bars','tests.test_okx_venue_inventory',
       'tests.test_okx_history_ingest','tests.test_okx_core_history']
ROOTS=['tools/okx_venue_v02_worker.py','tests/__init__.py',__file__.split(str(REPO)+'/')[-1],
       *[n.replace('.','/')+'.py' for n in TESTS]]


def preflight():
    require(os.getuid()==1000 and Path.cwd().resolve()==REPO,'V02_EXACT_BOBBY_CHECKOUT')
    require(subprocess.check_output(['git','branch','--show-current'],text=True).strip()==
        'feat/option-ingestion','V02_BRANCH')
    require(not ROOT.exists(),'V02_ONE_USE_ALREADY_REGISTERED_NO_RESET')
    mount=json.loads(subprocess.check_output(['sudo','-n','python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
    require(mount['status']=='ACTIVE_BINDINGS_VERIFIED','V02_ACTIVE_VOLUME')
    require(sha('/etc/primus-hmd-volume/policy.json')==POLICY,'V02_PINNED_VOLUME_POLICY')
    require(monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],'V02_FRESH_MONITOR')
    available=int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024
    require(available>=8*1024**3,'V02_HOST_MEMORY_ADMISSION')
    facts={}
    for label,path,floor in [('volume',RUNTIME/'state/okx_historical',306),('vda1',RUNTIME/'logs',105)]:
        st=os.statvfs(path);free=st.f_bavail*st.f_frsize
        require(free>=floor*1024**3 and st.f_favail>=100000,'V02_DISK_INODE_ADMISSION')
        facts[label]=dict(available_bytes=free,free_inodes=st.f_favail)
    with ExitStack() as stack:
        import fcntl
        for path in [RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES]:
            handle=stack.enter_context(open(path,'r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
    subprocess.run(['sudo','-n','docker','image','inspect',IMAGE],check=True,stdout=subprocess.DEVNULL,timeout=20)
    return dict(manifest_sha256=sha(RUNTIME/'storage/_primus_metadata/release_manifest.json'),
        policy_sha256=POLICY,identity_sha256=sha(IDENTITY),host=facts,
        boot_id=Path('/proc/sys/kernel/random/boot_id').read_text().strip())


def docker_argv():
    argv=['sudo','-n','docker','run','-d','--pull','never','--name',NAME,'--restart','no','--read-only',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','1','--memory','1g','--memory-swap','1g',
        '--pids-limit','128','--user','1000:1000','--tmpfs','/tmp:rw,nosuid,size=32m',
        '--log-opt','max-size=1m','--log-opt','max-file=2',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
        '--mount',f'type=bind,src={ROOT},dst=/output',
        '--mount',f'type=bind,src={RUNTIME}/storage/_primus_metadata,dst=/canonical,readonly',
        '--mount',f'type=bind,src={RUNTIME}/state/monitoring,dst=/monitor,readonly',
        '--mount',f'type=bind,src={RUNTIME}/logs,dst=/local-check,readonly',
        '--mount',f'type=bind,src={IDENTITY},dst=/identity.json,readonly',
        '--mount','type=bind,src=/etc/primus-hmd-volume/policy.json,dst=/policy.json,readonly']
    for index,path in enumerate([RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES]):
        argv+=['--mount',f'type=bind,src={path},dst=/lease{index}']
    bootstrap="import sys,runpy;sys.path.insert(0,'/output/source.zip');runpy.run_module('tools.okx_venue_v02_worker',run_name='__main__')"
    return argv+['--entrypoint','python',IMAGE,'-B','-c',bootstrap]


def image_regression(raw):
    """Same frozen closure in the existing image, ordinary shared build slot.

    No image build/pull, live storage mounts or network; fixture temp files
    are bounded tmpfs. All preparatory CPU remains in the60s debit.
    """
    with tempfile.TemporaryDirectory(prefix='hmd-v02-fixture-') as tmp:
        source=Path(tmp)/'source.zip';exclusive_file(source,raw)
        script=("import sys,signal,unittest;signal.alarm(110);sys.path.insert(0,'/source.zip');"
            "suite=unittest.defaultTestLoader.loadTestsFromNames("+repr(TESTS)+
            ");result=unittest.TextTestRunner(verbosity=1).run(suite);"
            "sys.exit(0 if result.wasSuccessful() and not result.skipped else 1)")
        argv=['/usr/local/bin/primus-build','--','sudo','-n','docker','run','--rm','--pull','never',
            '--network','none','--read-only','--cap-drop','ALL','--security-opt','no-new-privileges',
            '--cgroup-parent','primus-build.slice','--cpus','1','--memory','1g','--memory-swap','1g',
            '--pids-limit','128','--user','1000:1000','--ulimit','cpu=20:25',
            '--tmpfs','/tmp:rw,nosuid,size=32m','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
            '--mount',f'type=bind,src={source},dst=/source.zip,readonly',
            '--entrypoint','python',IMAGE,'-I','-B','-c',script]
        checked=subprocess.run(argv,text=True,capture_output=True,timeout=120)
        print(checked.stdout,end='');print(checked.stderr,end='',file=sys.stderr);checked.check_returncode()
        return dict(command=argv,returncode=checked.returncode,stdout=checked.stdout,stderr=checked.stderr,
            memory_bytes=1024**3,cpus=1,network='none',max_cpu_seconds=25)


def main():
    parser=argparse.ArgumentParser(description=__doc__);modes=parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--check',action='store_true');modes.add_argument('--run-approved',action='store_true')
    args=parser.parse_args();facts=preflight()
    if args.check:
        print(json.dumps(dict(status='V02_PREFLIGHT_PASS_NOT_ACTIVATED',caps=CAPS,facts=facts,
            runtime_writes=0,image=IMAGE)));return
    require(os.environ.get(APPROVAL)=='approved','V02_EXPLICIT_OWNER_APPROVAL')
    sources=closure(REPO,ROOTS);raw,pins=pack(sources)
    command=['/usr/local/bin/primus-build','--','/home/bobby/pool_alpha/.venv/bin/python','-B','-m','unittest',*TESTS]
    tested=subprocess.run(command,text=True,capture_output=True,timeout=120)
    print(tested.stdout,end='');print(tested.stderr,end='',file=sys.stderr);tested.check_returncode()
    image_tests=image_regression(raw)
    require(sources==closure(REPO,ROOTS),'V02_TESTED_SOURCE_DRIFT')
    child=resource.getrusage(resource.RUSAGE_CHILDREN);own=resource.getrusage(resource.RUSAGE_SELF)
    require(child.ru_utime+child.ru_stime+own.ru_utime+own.ru_stime<50,'V02_PREP_CPU_RESERVE')
    fresh=preflight()
    require(all(facts[k]==fresh[k] for k in ('manifest_sha256','policy_sha256','identity_sha256','boot_id')),
        'V02_PREFLIGHT_PIN_DRIFT_DURING_TESTS')
    facts=fresh
    os.umask(0o027);ROOT.mkdir(parents=True,exist_ok=False)
    now=time.time()
    registration=dict(status='OWNER_APPROVED_ONE_V02_PRIVATE_CAPTURE',caps=CAPS,**facts,
        activation_ms=int(now*1000),deadline_epoch=now+CAPS['wall_seconds'],image=IMAGE,
        output_device=ROOT.stat().st_dev,source_zip_sha256=hashlib.sha256(raw).hexdigest(),source_sha256=pins,
        guide_sha256=sha(REPO/GUIDE),head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
        tests=dict(command=command,returncode=tested.returncode,stdout=tested.stdout,stderr=tested.stderr),
        image_tests=image_tests,
        owner_approval='Tiếp tục làm và báo cáo tôi nhé; continuation of proposed V02 numerical packet',
        old_quotas_reused=False,consumer_released=False,raw_deleted=0,permanent_updater=False)
    exclusive_file(ROOT/'source.zip',raw);atomic_json(ROOT/'registration.json',registration)
    completed=subprocess.run(docker_argv(),text=True,capture_output=True,timeout=30)
    atomic_json(ROOT/'launch.json',dict(returncode=completed.returncode,stdout=completed.stdout,stderr=completed.stderr))
    completed.check_returncode();cid=completed.stdout.strip()
    doc=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],text=True,timeout=20))[0]
    config=doc['HostConfig']
    require(doc['Image']==IMAGE and config['NanoCpus']==1000000000 and config['Memory']==1024**3
        and config['MemorySwap']==1024**3 and config['PidsLimit']==128 and config['ReadonlyRootfs']
        and config['RestartPolicy']['Name']=='no' and doc['Config']['User']=='1000:1000','V02_ACTUAL_CONTAINER_CAPS')
    atomic_json(ROOT/'container.json',dict(container_id=cid,name=NAME,image=IMAGE,
        running=doc['State']['Running'],oom_killed=doc['State']['OOMKilled'],restart_count=doc['RestartCount'],
        cpus=1,memory_bytes=config['Memory'],memory_swap_bytes=config['MemorySwap'],pids_limit=128,
        readonly_rootfs=True,checked_at_epoch=time.time()))
    print(json.dumps(dict(status='V02_LAUNCHED_NOT_YET_ACCEPTED',container_id=cid,output=str(ROOT),caps=CAPS,
        deadline_epoch=registration['deadline_epoch'],tests_pass=True,consumer_released=False)))


if __name__=='__main__':main()

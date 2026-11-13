"""Approved ONE R2; check is read-only, execution freezes matching tested code."""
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
from collectors.okx.venue_r2_state import DEADLINE,PINS,PREP_CPU,PRIOR_CPU,READ_CAP,verify_inputs
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_venue_v02_worker import CAPS,GIB
from tools.run_okx_venue_v02r_20261113 import ROOT as PRIOR,NAME as PRIOR_NAME,TESTS as PRIOR_TESTS
from tools.run_okx_venue_v02_20261113 import ROOT as OLD,docker_argv as old_docker_argv
from tools.run_okx_nonbook_t1_20261112 import REPO,RUNTIME,IMAGE,IDENTITY,LEASES,POLICY

ROOT=OLD/'recovery-r2';NAME='primus-hmd-okx-venue-v02r2-20261113-v1'
APPROVAL='PRIMUS_HMD_OKX_V02R2_20261113_APPROVED'
TESTS=[*PRIOR_TESTS,'tests.test_okx_venue_daily_v2']
ROOTS=['tools/okx_venue_v02r2_worker.py','tools/run_okx_venue_v02r2_20261113.py','tests/__init__.py',
       *[n.replace('.','/')+'.py' for n in TESTS]]
EXTERNAL_PREP_DEBIT=25  # Covers manual101 fixtures + failed5.1s preactivation (no registration/GET).


def lease_admission():
    with ExitStack() as stack:
        for path in [RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES]:
            handle=stack.enter_context(open(path,'r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)


def wait_for_leases(*,probe=lease_admission,clock=time.time,sleep=time.sleep):
    """Finite admission only, never interrupt the holder or reset worker clocks."""
    while True:
        require(clock()<DEADLINE-180 and not ROOT.exists(),'V02R2_ADMISSION_DEADLINE_OR_REGISTERED')
        try:probe();return
        except BlockingIOError:
            print('V02R2_WAIT_SINGLE_HEAVY_NO_WORKER_NO_GET',flush=True);sleep(30)


def preflight():
    require(os.getuid()==1000 and Path.cwd().resolve()==REPO,'V02R2_EXACT_BOBBY_CHECKOUT')
    require(subprocess.check_output(['git','branch','--show-current'],text=True).strip()=='feat/option-ingestion',
        'V02R2_BRANCH')
    require(not ROOT.exists() and time.time()<DEADLINE-120,'V02R2_ONE_USE_ORIGINAL_DEADLINE')
    mount=json.loads(subprocess.check_output(['sudo','-n','python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
    require(mount['status']=='ACTIVE_BINDINGS_VERIFIED','V02R2_ACTIVE_BINDINGS');verify_inputs(OLD)
    prior=json.loads((PRIOR/'registration.json').read_bytes())
    require(sha('/etc/primus-hmd-volume/policy.json')==POLICY==prior['policy_sha256']
        and sha(IDENTITY)==prior['identity_sha256']
        and sha(RUNTIME/'storage/_primus_metadata/release_manifest.json')==prior['manifest_sha256']
        and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==prior['boot_id'],'V02R2_AUTHORITY_DRIFT')
    require(monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],'V02R2_MONITOR_GATE')
    require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=8*GIB,
        'V02R2_HOST_MEMORY_ADMISSION');disk={}
    for label,path,floor in [('volume',OLD,306),('vda1',RUNTIME/'logs',105)]:
        st=os.statvfs(path);free=st.f_bavail*st.f_frsize
        require(free>=floor*GIB and st.f_favail>=100000,'V02R2_DISK_INODE_ADMISSION')
        disk[label]=dict(available_bytes=free,free_inodes=st.f_favail)
    lease_admission()
    doc=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',PRIOR_NAME],text=True,timeout=20))[0]
    host=doc['HostConfig']
    require(not doc['State']['Running'] and doc['State']['ExitCode']==1 and not doc['State']['OOMKilled']
        and doc['RestartCount']==0 and doc['Image']==IMAGE and host['NanoCpus']==10**9
        and host['Memory']==host['MemorySwap']==GIB and host['PidsLimit']==128
        and host['RestartPolicy']['Name']=='no' and host['ReadonlyRootfs']
        and doc['Config']['User']=='1000:1000','V02R2_SETTLED_PREDECESSOR_CONTAINER')
    return dict(manifest_sha256=prior['manifest_sha256'],policy_sha256=POLICY,
        identity_sha256=prior['identity_sha256'],boot_id=prior['boot_id'],old_container_id=doc['Id'],
        old_container_finished_at=doc['State']['FinishedAt'],host=disk)


def docker_argv():
    argv=old_docker_argv();argv[argv.index('--name')+1]=NAME
    argv[-1]="import sys,runpy;sys.path.insert(0,'/output/recovery-r2/source.zip');runpy.run_module('tools.okx_venue_v02r2_worker',run_name='__main__')"
    return argv


def image_regression(raw):
    with tempfile.TemporaryDirectory(prefix='hmd-v02r2-fixture-') as tmp:
        source=Path(tmp)/'source.zip';exclusive_file(source,raw)
        script=("import sys,signal,unittest;signal.alarm(110);sys.path.insert(0,'/source.zip');"
            "result=unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromNames("+
            repr(TESTS)+"));sys.exit(0 if result.wasSuccessful() and not result.skipped else 1)")
        argv=['/usr/local/bin/primus-build','--wait','--','sudo','-n','docker','run','--rm','--pull','never',
            '--network','none','--read-only','--cap-drop','ALL','--security-opt','no-new-privileges',
            '--cgroup-parent','primus-build.slice','--cpus','1','--memory','1g','--memory-swap','1g',
            '--pids-limit','128','--user','1000:1000','--ulimit','cpu=20:25',
            '--tmpfs','/tmp:rw,nosuid,size=32m','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
            '--mount',f'type=bind,src={source},dst=/source.zip,readonly',
            '--entrypoint','python',IMAGE,'-I','-B','-c',script]
        checked=subprocess.run(argv,text=True,capture_output=True,timeout=120)
        print(checked.stdout,end='');print(checked.stderr,end='',file=sys.stderr);checked.check_returncode()
        return dict(returncode=checked.returncode,stdout=checked.stdout,stderr=checked.stderr,
            max_cpu_seconds_charged=25,network='none',cpus=1,memory_bytes=GIB)


def main():
    parser=argparse.ArgumentParser(description=__doc__);mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--check',action='store_true');mode.add_argument('--run-approved',action='store_true')
    parser.add_argument('--wait-for-leases',action='store_true');args=parser.parse_args()
    if args.check:
        print(json.dumps(dict(status='V02R2_PREFLIGHT_NOT_ACTIVATED',facts=preflight(),deadline_epoch=DEADLINE,
            prior_cpu_debit=PRIOR_CPU,new_prep_cpu_debit=PREP_CPU,new_get=0,runtime_writes=0)));return
    require(os.environ.get(APPROVAL)=='approved','V02R2_EXPLICIT_APPROVAL')
    require(not ROOT.exists() and time.time()<DEADLINE-120,'V02R2_ONE_USE_AND_DEADLINE')
    sources=closure(REPO,ROOTS);raw,pins=pack(sources)
    if args.wait_for_leases:wait_for_leases()
    else:lease_admission()
    require(sources==closure(REPO,ROOTS),'V02R2_QUEUED_SOURCE_DRIFT')
    command=['/usr/local/bin/primus-build','--wait','--','/home/bobby/pool_alpha/.venv/bin/python','-B','-m','unittest',*TESTS]
    tested=subprocess.run(command,text=True,capture_output=True,timeout=120)
    print(tested.stdout,end='');print(tested.stderr,end='',file=sys.stderr);tested.check_returncode()
    image_tests=image_regression(raw);require(sources==closure(REPO,ROOTS),'V02R2_TESTED_SOURCE_DRIFT')
    own=resource.getrusage(resource.RUSAGE_SELF);children=resource.getrusage(resource.RUSAGE_CHILDREN)
    prep=own.ru_utime+own.ru_stime+children.ru_utime+children.ru_stime+25+EXTERNAL_PREP_DEBIT
    require(prep<PREP_CPU-5,'V02R2_PREP_CPU_RESERVE');facts=preflight()
    os.umask(0o027);ROOT.mkdir(exist_ok=False)
    registration=dict(status='OWNER_APPROVED_ONE_V02R2',caps=CAPS,**facts,deadline_epoch=DEADLINE,
        prior_cpu_debit=PRIOR_CPU,new_prep_cpu_debit=PREP_CPU,prep_conservative_cpu_seconds=prep,
        external_new_prep_cpu_debit=EXTERNAL_PREP_DEBIT,cumulative_audit_read_cap=READ_CAP,
        activation_ms=int(time.time()*1000),output_device=OLD.stat().st_dev,image=IMAGE,
        source_zip_sha256=hashlib.sha256(raw).hexdigest(),source_sha256=pins,old_input_sha256=PINS,
        guide_sha256=sha(REPO/'OKX_V02_EXECUTION_20261113.md'),
        proposal_commit='fd408be',head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
        tests=dict(command=command,returncode=tested.returncode,stdout=tested.stdout,stderr=tested.stderr),
        image_tests=image_tests,owner_approval='Duyệt nhé — exact V02-R2 card; only cumulative audit-read raised',
        consumer_released=False,permanent_updater=False,raw_deleted=0)
    exclusive_file(ROOT/'source.zip',raw);atomic_json(ROOT/'registration.json',registration)
    launched=subprocess.run(docker_argv(),text=True,capture_output=True,timeout=30)
    atomic_json(ROOT/'launch.json',dict(returncode=launched.returncode,stdout=launched.stdout,stderr=launched.stderr))
    launched.check_returncode();cid=launched.stdout.strip()
    doc=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],text=True,timeout=20))[0];host=doc['HostConfig']
    require(doc['Image']==IMAGE and host['NanoCpus']==10**9 and host['Memory']==host['MemorySwap']==GIB
        and host['PidsLimit']==128 and host['ReadonlyRootfs'] and host['RestartPolicy']['Name']=='no'
        and doc['Config']['User']=='1000:1000','V02R2_ACTUAL_CONTAINER_CAPS')
    atomic_json(ROOT/'container.json',dict(container_id=cid,name=NAME,image=IMAGE,running=doc['State']['Running'],
        oom_killed=doc['State']['OOMKilled'],restart_count=doc['RestartCount'],cpus=1,memory_bytes=GIB,
        memory_swap_bytes=GIB,pids_limit=128,readonly_rootfs=True))
    print(json.dumps(dict(status='V02R2_LAUNCHED_NOT_ACCEPTED',container_id=cid,deadline_epoch=DEADLINE,
        old_costs_preserved=True,consumer_released=False,tests_pass=True)))


if __name__=='__main__':main()

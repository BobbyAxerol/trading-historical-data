"""Freeze/test ONE B2, preserve every old receipt and spent quota."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import subprocess
import sys
import time

from collectors.okx.history_ingest import encoded,exclusive_file
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import authority as a,b1_control as old,b2_authority as b
from tools.okx_overnight.a1_meter import process_io
from tools.okx_overnight.n02_bundle import closure,pack
from tools.run_okx_nonbook_t1_20261112 import OUTPUT,IMAGE,POLICY

NAME='primus-hmd-okx-n-20261113-n01-b2'
UNIT='primus-hmd-okx-n01-b2-queue-20261113'
TESTS=[*old.TESTS,'tests.test_okx_nonbook_archive_transaction','tests.test_okx_overnight_b2']
ROOTS=[*old.ROOTS,'tools/okx_overnight/b2_control.py','tools/okx_overnight/b2_worker.py',
    *[n.replace('.','/')+'.py' for n in TESTS]]


def fixture_main():old.fixture_main(TESTS,label='B2')


def docker_argv(digest):
    argv=old.docker_argv(digest)
    argv[argv.index('--name')+1]=NAME
    argv[-1]='SOURCE_SHA='+repr(digest)+';'+old.bootstrap('tools.okx_overnight.b2_worker','/n/n01-b2-source.zip')
    return argv


def prepare():
    require(os.environ.get(b.APPROVAL)=='approved' and not (a.RUN/'n01-b2-queue.json').exists()
        and not (a.RUN/'n01-b2-registration.json').exists(),'B2_ONE_OWNER_APPROVED_QUEUE')
    require(sha(a.REPO/'OKX_B1_IO_RECOVERY_20261113.md')==b.PROPOSAL,'B2_IMMUTABLE_APPROVED_PROPOSAL')
    old.preflight();require(time.time()<b.LATEST-900,'B2_ADMISSION_WINDOW')
    terminal=old.inspect(b.OLD_CID);review=b.review_terminal(OUTPUT,a.RUN,terminal,image=IMAGE)
    files=closure(a.REPO,ROOTS);raw,pins=pack(files);digest=hashlib.sha256(raw).hexdigest()
    previous=sorted(a.RUN.glob('n01-b2-preparation*'));require(len(previous)<3,'B2_FINITE_PREPARATION')
    # Missing measurement consumes the complete per-fixture allowance, not zero.
    prior_cpu=16;prior_read=128*1024**2
    for directory in previous:
        for path in directory.glob('*.json'):
            result=json.loads(path.read_bytes());m=measurement(result)
            prior_cpu+=m['cpu_seconds']+5;prior_read+=m['rchar']
    require(prior_cpu+500<1000 and prior_read+512*1024**2<b.GIB,'B2_PREPARATION_NO_RESET')
    prep=a.RUN/('n01-b2-preparation' if not previous else 'n01-b2-preparation-r'+str(len(previous)+1))
    prep.mkdir(exist_ok=False);exclusive_file(prep/'source.zip',raw)
    code='SOURCE_SHA='+repr(digest)+';'+old.bootstrap('tools.okx_overnight.b2_control',str(prep/'source.zip'),str(prep/'host-source'))
    code=code.replace("runpy.run_module('tools.okx_overnight.b2_control',run_name='__main__')",
        'from tools.okx_overnight.b2_control import fixture_main;fixture_main()')
    host=['/usr/local/bin/primus-build','--wait','--','/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code]
    image_code=code.replace(str(prep/'source.zip'),'/source.zip').replace(str(prep/'host-source'),'/tmp/source')
    image=['/usr/local/bin/primus-build','--wait','--','sudo','-n','docker','run','--rm','--pull','never',
        '--network','none','--read-only','--cap-drop','ALL','--security-opt','no-new-privileges',
        '--cgroup-parent','primus-build.slice','--cpus','2','--memory','2g','--memory-swap','2g',
        '--pids-limit','128','--user','1000:1000','--tmpfs','/tmp:rw,nosuid,size=128m',
        '-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1','--mount',
        f'type=bind,src={prep}/source.zip,dst=/source.zip,readonly','--entrypoint','python',IMAGE,'-I','-B','-c',image_code]
    results={}
    for name,argv in (('host',host),('existing_image',image)):
        tested=subprocess.run(argv,text=True,capture_output=True,timeout=300)
        result=dict(returncode=tested.returncode,stdout=tested.stdout,stderr=tested.stderr)
        exclusive_file(prep/(name+'.json'),encoded(result))
        print(tested.stdout,end='',flush=True);print(tested.stderr,end='',file=sys.stderr,flush=True)
        tested.check_returncode();results[name]=result
    require(closure(a.REPO,ROOTS)==files,'B2_TESTED_FROZEN_SOURCE_DRIFT')
    meters=[measurement(r) for r in results.values()]
    child=resource.getrusage(resource.RUSAGE_CHILDREN);own=resource.getrusage(resource.RUSAGE_SELF)
    cpu=prior_cpu+own.ru_utime+own.ru_stime+child.ru_utime+child.ru_stime+meters[1]['cpu_seconds']+120
    reads=prior_read+sum(m['rchar'] for m in meters)+process_io()['rchar']+64*1024**2
    require(cpu<1000 and reads<b.GIB,'B2_PREPARATION_CAP')
    exclusive_file(a.RUN/'n01-b2-source.zip',raw)
    exclusive_file(a.RUN/'n01-b2-old-terminal.json',encoded(terminal))
    queue=dict(status='ONE_OWNER_APPROVED_B2_FROZEN_QUEUE',owner_reply='Duyệt nhé',proposal_sha256=b.PROPOSAL,
        source_zip_sha256=digest,source_sha256=pins,terminal_review=review,
        old_terminal_sha256=sha(a.RUN/'n01-b2-old-terminal.json'),tests=results,
        measured_preparation_cpu_upper=cpu,measured_preparation_read_upper=reads,queued_epoch=time.time(),
        head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
        no_head_dependency_after_freeze=True,raw_deleted=0,consumer_released=False)
    exclusive_file(a.RUN/'n01-b2-queue.json',encoded(queue))
    # Controller bootstraps only immutable, SHA-bound source, never checkout.
    frozen='SOURCE_SHA='+repr(digest)+';'+old.bootstrap('tools.okx_overnight.b2_control',str(a.RUN/'n01-b2-source.zip'),str(prep/'controller-source'))
    frozen=frozen.replace("runpy.run_module('tools.okx_overnight.b2_control',run_name='__main__')",
        'from tools.okx_overnight.b2_control import queue_main;queue_main()')
    argv=['sudo','-n','systemd-run','--unit',UNIT,'--uid','bobby','--gid','bobby',
        '--working-directory',str(a.REPO),'--property','Slice=primus-build.slice','--property','CPUQuota=25%',
        '--property','MemoryMax=512M','--property','MemorySwapMax=0','--property','TasksMax=128',
        '--property','Restart=no','--property','RuntimeMaxSec=50000','--setenv','PYTHONDONTWRITEBYTECODE=1',
        '/usr/bin/python3','-I','-B','-c',frozen]
    result=subprocess.run(argv,text=True,capture_output=True,timeout=30)
    exclusive_file(a.RUN/'n01-b2-queue-launch.json',encoded(dict(returncode=result.returncode,stdout=result.stdout,stderr=result.stderr)))
    result.check_returncode();print('B2_FROZEN_QUEUE_INSTALLED_NO_IMPLICIT_RETRY',flush=True)


def measurement(result):
    lines=[v.split('B2_FIXTURE_MEASUREMENT ',1)[1] for v in result['stdout'].splitlines()
        if v.startswith('B2_FIXTURE_MEASUREMENT ')]
    if not lines:return dict(cpu_seconds=210,rchar=b.GIB)
    require(len(lines)==1,'B2_ONE_FIXTURE_MEASUREMENT');return json.loads(lines[0])


def queue_main():
    try:
        queue=json.loads((a.RUN/'n01-b2-queue.json').read_bytes());digest=queue['source_zip_sha256']
        require(sha(a.RUN/'n01-b2-source.zip')==digest,'B2_FROZEN_SOURCE')
        while True:
            require(time.time()<=b.LATEST-900,'B2_QUEUE_ADMISSION_EXPIRED')
            previous=old.settled()
            if previous is not None:
                try:old.locks_free();break
                except BlockingIOError:pass
            atomic_json(a.RUN/'n01-b2-queue-progress.json',dict(status='WAIT_FIVE_LEASES',at_epoch=time.time()))
            time.sleep(30)
        os.chdir(a.REPO);facts=old.preflight()
        review=b.review_terminal(OUTPUT,a.RUN,old.inspect(b.OLD_CID),image=IMAGE)
        require(review==queue['terminal_review'],'B2_SETTLED_TERMINAL_DRIFT')
        cpu=queue['measured_preparation_cpu_upper']+time.process_time()
        reads=queue['measured_preparation_read_upper']+process_io()['rchar']
        amended=b.amendment(time.time(),cpu_debit=32400+max(1000,math.ceil(cpu)),
            read_debit=64*b.GIB+max(b.GIB,reads))
        exclusive_file(a.RUN/'n01-b2-amendment.json',encoded(amended))
        reg=dict(status='OWNER_APPROVED_ONE_B2_CAPTURE',amendment=amended,
            amendment_sha256=sha(a.RUN/'n01-b2-amendment.json'),source_zip_sha256=digest,
            source_sha256=queue['source_sha256'],terminal_review=review,old_terminal_sha256=queue['old_terminal_sha256'],
            image=IMAGE,manifest_sha256=b.MANIFEST,policy_sha256=POLICY,output_device=OUTPUT.stat().st_dev,
            queue_sha256=sha(a.RUN/'n01-b2-queue.json'),predecessors=previous,host=facts,
            raw_deleted=0,consumer_released=False)
        exclusive_file(a.RUN/'n01-b2-registration.json',encoded(reg))
        launched=subprocess.run(docker_argv(digest),text=True,capture_output=True,timeout=30)
        exclusive_file(a.RUN/'n01-b2-launch.json',encoded(dict(returncode=launched.returncode,stdout=launched.stdout,stderr=launched.stderr)))
        launched.check_returncode();doc=old.inspect(launched.stdout.strip());h=doc['HostConfig']
        require(doc['Image']==IMAGE and doc['RestartCount']==0 and h['NanoCpus']==2*10**9
            and h['Memory']==h['MemorySwap']==2*b.GIB and h['PidsLimit']==128 and h['ReadonlyRootfs']
            and h['RestartPolicy']['Name']=='no' and h['CapDrop']==['ALL']
            and 'no-new-privileges' in h['SecurityOpt'] and doc['Config']['User']=='1000:1000','B2_ACTUAL_CAPS')
        exclusive_file(a.RUN/'n01-b2-container.json',encoded(dict(container_id=doc['Id'],name=NAME,
            source_zip_sha256=digest,resources_verified=True,deadline_epoch=amended['deadline_epoch'])))
        print(json.dumps(dict(status='B2_LAUNCHED_NOT_ACCEPTED',container_id=doc['Id'],deadline_epoch=amended['deadline_epoch'])),flush=True)
    except BaseException as exc:
        exclusive_file(a.RUN/'n01-b2-controller-failure.json',encoded(dict(status='B2_CONTROLLER_STOPPED_NO_RETRY',
            error_type=type(exc).__name__,reason=str(exc)[:240],at_epoch=time.time())))
        raise


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--run-approved',action='store_true',required=True)
    parser.parse_args();prepare()


if __name__=='__main__':main()

"""Explicit one-use C: matching offline fixtures -> F0 -> A1 -> V04.

Run as Bobby through the ordinary primus-build launcher; hold its slot until
every actual container exits. No automatic retry, GET, CAS, install or prune.
"""
import argparse
from contextlib import ExitStack
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import packet_c as c,packet_c_contract as contract
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_overnight.n02_control import settled_report
from tools.okx_overnight.n02_tests import TESTS as A1_TESTS,ROOTS,inspect,normal_slot
from tools.run_okx_nonbook_t1_20261112 import IDENTITY,POLICY
from tools.resume_okx_nonbook_t1_r4_20261112 import locked

TESTS=list(dict.fromkeys([*A1_TESTS,'tests.test_okx_overnight_completion',
    'tests.test_okx_packet_c',*['tests.'+p.stem for p in sorted((c.old.REPO/'tests').glob('test_okx_venue*.py'))]]))


def source():
    roots=[*ROOTS,'tools/okx_overnight/packet_c_control.py','tools/okx_overnight/packet_c_worker.py',
        'tools/okx_overnight/packet_c_v04.py','primus/__init__.py','primus/historical_market_data/__init__.py',
        *[n.replace('.','/')+'.py' for n in TESTS]]
    return pack(closure(c.old.REPO,roots))


def preflight(*,reserve=False):
    require(os.getuid()==1000 and Path.cwd().resolve()==c.old.REPO,'C_BOBBY_PROJECT_ONLY')
    require(sha(c.old.REPO/c.PROPOSAL)==c.PROPOSAL_SHA
        and sha(c.old.RUNTIME/'storage/_primus_metadata/release_manifest.json')==c.MANIFEST
        and sha('/etc/primus-hmd-volume/policy.json')==POLICY,'C_APPROVED_PROPOSAL_CANONICAL_POLICY')
    health=monitor_health(c.old.RUNTIME/'state/monitoring/discord_monitor.json',time.time())
    require(health['healthy'],'C_HEALTHY_MONITOR_ADMISSION')
    mount=json.loads(subprocess.check_output(['sudo','-n','/usr/bin/python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
    require(mount['status']=='ACTIVE_BINDINGS_VERIFIED','C_ACTIVE_MOUNT_BINDINGS')
    host=c.old.host_admission(bulk=c.old.RUNTIME/'state/okx_historical',local=c.old.RUNTIME/'logs',headroom=reserve)
    b2=inspect(c.b2.CID);venue=inspect(c.V_CID)
    require(not b2['State']['Running'] and b2['State']['ExitCode']==1 and not b2['State']['OOMKilled']
        and b2['RestartCount']==0,'C_RETAIN_ORIGINAL_B2_EXIT1')
    require(venue['Id']==c.V_CID and not venue['State']['Running'] and venue['State']['Status']=='exited'
        and venue['State']['ExitCode']==0 and not venue['State']['OOMKilled'] and venue['RestartCount']==0,
        'C_ACTUAL_V03R1_CLEAN_EXIT')
    for name,pin in c.V_PINS.items():require(sha(c.VENUE/name)==pin,'C_EXACT_SETTLED_V03R1:'+name)
    require(sha(c.CAPTURE/'n01-b2-failure.json')==c.FAILURE
        and sha(c.old.RUNTIME/'state/okx_historical/phase_h06_nonbook/20261112-T1-v1/n01-b2-checkpoint.json')==c.CHECKPOINT,
        'C_EXACT_RETAINED_B2_FAILURE_CHECKPOINT')
    return dict(host=host,mount=mount,health=health,actual_b2=b2,actual_venue=venue,
        clock_domain=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
        identity_sha256=sha(IDENTITY),policy_sha256=POLICY,
        output_device=(c.old.RUNTIME/'state/okx_historical').stat().st_dev)


def base_registration(stage,activation,pins,pin,facts,*,debit_cpu=0,debit_read=0):
    now=time.time();caps=c.CAPS['A1' if stage=='tests' else stage.upper()]
    wall=300 if stage=='tests' else caps['wall']
    require(now+wall<=c.DEADLINE,'C_FULL_STAGE_WINDOW_MUST_FIT')
    return dict(packet='C',stage=stage,phase_started_epoch=now,deadline_epoch=now+wall,
        caps=caps,activation_sha256=c.digest(activation),source_zip_sha256=pin,source_sha256=pins,
        host_netns=os.readlink('/proc/self/ns/net'),cpu_debit=debit_cpu,read_debit=debit_read,
        identity_sha256=facts['identity_sha256'],policy_sha256=facts['policy_sha256'],
        clock_domain=facts['clock_domain'],output_device=facts['output_device'],
        manifest_sha256=c.MANIFEST,network_requests=0,raw_deleted=0,consumer_released=False)


def execute(stage,reg):
    normal_slot();preflight()
    memory=c.CAPS['A1' if stage=='tests' else stage.upper()]['memory']
    require(int(Path('/sys/fs/cgroup/primus.slice/primus-build.slice/memory.current').read_text())
        +memory<=8*c.GIB,'C_SHARED_MEMORY_ADMISSION_NO_MULTIPLIED_ENVELOPE')
    command=contract.argv(reg['source_zip_sha256'],stage)
    c.old.exclusive_json(c.RUN/(stage+'-command.json'),dict(argv=command))
    cid=subprocess.check_output(command,text=True,timeout=45).strip()
    launch=dict(container_id=cid,launched_epoch=time.time(),normal_slot_held=True)
    c.old.exclusive_json(c.RUN/(stage+'-launch.json'),launch)
    print(json.dumps(dict(status='C_ONE_STAGE_STARTED',stage=stage,container_id=cid,
        deadline_epoch=reg['deadline_epoch'])),flush=True)
    last=0
    while True:
        try:actual=inspect(cid)
        except subprocess.TimeoutExpired:
            require(time.time()<reg['deadline_epoch']+20,'C_TERMINAL_UNKNOWN_RETAIN_HANDLE');continue
        if not actual['State']['Running']:break
        contract.terminal(actual,reg,launch);normal_slot()
        if time.monotonic()-last>60:
            print(json.dumps(dict(status='C_WAIT_SAME_WORKER',stage=stage,container_id=cid)),flush=True)
            last=time.monotonic()
        if time.time()>=reg['deadline_epoch']:
            # Only this exact packet-C handle; never another project's job.
            subprocess.run(['sudo','-n','docker','stop','--time','5',cid],check=True,timeout=15)
        time.sleep(5)
    c.old.exclusive_json(c.RUN/(stage+'-actual-terminal.json'),actual)
    logs=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=20)
    require(len(logs)<=8*c.MIB,'C_BOUNDED_CONTAINER_LOGS')
    c.old.exclusive_bytes(c.RUN/(stage+'-container.log'),logs)
    observed=contract.terminal(actual,reg,launch)
    return launch,actual,observed,logs


def run():
    require(os.environ.get(c.APPROVAL)=='approved','C_EXPLICIT_OWNER_APPROVAL')
    normal_slot();facts=preflight(reserve=True)
    require(time.time()<c.LATEST_A1-900,'C_FINITE_QUEUE_ADMISSION_CUTOFF')
    require(all(p.resolve()==p and p.is_dir() and p.stat().st_dev==facts['output_device']
        for p in (c.RUN,c.BULK,c.V04)),'C_PREPARED_PHYSICAL_NAMESPACES')
    require(not (c.RUN/'controller-started.json').exists(),'C_ONE_CONTROLLER_NO_RETRY')
    activation=c.bounded(c.RUN/'activation.json');c.validate_activation(activation,now=time.time())
    raw=(c.RUN/'source.zip').read_bytes();pin=hashlib.sha256(raw).hexdigest()
    pins=c.bounded(c.RUN/'source-members.json')
    require(source()==(raw,pins),'C_QUEUED_SOURCE_EQUALS_EXACT_EXECUTED_LOCAL_SOURCE')
    c.old.exclusive_json(c.RUN/'controller-started.json',dict(at_epoch=time.time(),normal_slot=normal_slot()))
    stage='tests'
    try:
        test_reg=base_registration(stage,activation,pins,pin,facts)
        test_reg['tests']=TESTS;c.old.exclusive_json(c.RUN/'tests-registration.json',test_reg)
        _,actual,_,logs=execute(stage,test_reg)
        lines=[json.loads(line.removeprefix('C_TEST_RESULT ')) for line in logs.decode().splitlines()
            if line.startswith('C_TEST_RESULT ')]
        require(len(lines)==1 and lines[0]['passed'] is True and lines[0]['skipped']==0
            and lines[0]['tests_run']>=500,'C_MATCHING_FULL_OFFLINE_REGRESSION_PASS')
        regression=lines[0];c.old.exclusive_json(c.RUN/'tests-result.json',regression)
        require(source()[1]==pins,'C_LOCAL_TESTED_SOURCE_STILL_FROZEN')
        # All new preparation and matching fixture costs belong to A1, not F0/V04.
        cpu_debit=310+max(120,math.ceil(regression['cpu_seconds'])+60)
        read_debit=512*c.MIB+55106497+max(512*c.MIB,regression['read_bytes']+32*c.MIB)
        stage='f0';facts=preflight(reserve=True)
        f0=base_registration(stage,activation,pins,pin,facts,debit_cpu=10,debit_read=2*c.MIB)
        f0['actual_b2']=facts['actual_b2'];c.old.exclusive_json(c.RUN/'f0-registration.json',f0)
        _,_,observed,_=execute(stage,f0)
        c.old.exclusive_json(c.RUN/'f0-observed.json',observed)
        attestation=c.bounded(c.RUN/'f0-result.json');ready=c.readiness(attestation,observed)
        c.old.exclusive_json(c.RUN/'f0-readiness.json',ready)
        print(json.dumps(dict(status='C_F0_PASS_OLD_EXIT1_RETAINED',rows=ready['rows'],parts=ready['parts'])),flush=True)
        stage='a1';facts=preflight(reserve=True);now=time.time()
        require(now<=c.LATEST_A1,'C_A1_LATEST_ADMISSION')
        phase=dict(packet='C',phase_started_epoch=now,budget_started_epoch=test_reg['phase_started_epoch'],
            deadline_epoch=min(test_reg['phase_started_epoch']+10800,c.DEADLINE),
            predecessor_readiness_sha256=c.digest(ready))
        c.old.exclusive_json(c.RUN/'n02-activation.json',phase)
        reg=base_registration(stage,activation,pins,pin,facts)
        reg.update(phase='N02',attempt='a1',prior_attempts=[],caps=c.old.CAPS['N02'],
            phase_started_epoch=now,budget_started_epoch=phase['budget_started_epoch'],
            deadline_epoch=phase['deadline_epoch'],readiness=ready,
            phase_activation_sha256=c.digest(phase),cpu_seconds_debit=cpu_debit,
            read_bytes_debit=read_debit,metadata_output_bytes_debit=128*c.MIB,
            regression=dict(passed=True,skipped=0,codec_versions=regression['codec_versions'],
                result_sha256=sha(c.RUN/'tests-result.json')))
        c.validate_registration(reg,phase,activation,ready,now=time.time())
        c.old.exclusive_json(c.RUN/'n02-a1-registration.json',reg)
        c.old.exclusive_bytes(c.RUN/'n02-a1-source.zip',raw)
        launch,actual,_,_=execute(stage,reg)
        result=c.bounded(c.RUN/'n02-a1-result.json')
        require(result['registration_sha256']==sha(c.RUN/'n02-a1-registration.json'),'C_A1_RESULT_REGISTRATION_PIN')
        accepted=settled_report(reg,launch,actual,result,terminal_checker=contract.terminal)
        candidate=c.BULK/result['candidate_relative']
        require(candidate.resolve()==candidate and candidate.is_relative_to(c.BULK)
            and sha(candidate)==result['candidate_sha256'],'C_PRIVATE_FINAL_CANDIDATE_PIN')
        c.old.exclusive_json(c.RUN/'a1-completion.json',dict(accepted,result_sha256=sha(c.RUN/'n02-a1-result.json'),
            candidate_sha256=sha(candidate)))
        print(json.dumps(dict(status=accepted['status'],consumer_released=False)),flush=True)
        stage='v04';facts=preflight(reserve=True)
        v04=base_registration(stage,activation,pins,pin,facts,debit_cpu=10,debit_read=2*c.MIB)
        c.old.exclusive_json(c.RUN/'v04-registration.json',v04)
        _,_,observed,_=execute(stage,v04)
        final=c.bounded(c.V04/'v04-result.json')
        require(final['status']=='C_V04_CORE5_NATIVE_ACCEPTANCE_AND_PRIVATE_BENCHMARK_PASS'
            and final['rows']==273600,'C_V04_FULL_REAL_ACCEPTANCE')
        c.old.exclusive_json(c.RUN/'completion.json',dict(status='C_F0_A1_V04_PASS_NO_PUBLICATION',
            v04_result_sha256=sha(c.V04/'v04-result.json'),v04_observed=observed,
            manifest_sha256=c.MANIFEST,raw_deleted=0,network_requests=0,consumer_released=False))
        print(json.dumps(dict(status='C_F0_A1_V04_PASS_NO_PUBLICATION')),flush=True)
    except BaseException as exc:
        atomic_json(c.RUN/'controller-stop.json',dict(status='C_STOPPED_RETAIN_ALL_NO_IMPLICIT_RETRY',
            stage=stage,error_type=type(exc).__name__,reason=str(exc)[:240],at_epoch=time.time(),
            raw_deleted=0,network_requests=0,consumer_released=False))
        raise


def wait_for_slot():
    """Wait only on our wrapper; never signal the holder or steal its lease."""
    raw=(c.RUN/'source.zip').read_bytes();pin=hashlib.sha256(raw).hexdigest()
    code=("import hashlib,sys;from pathlib import Path;"
        f"p=Path({str(c.RUN/'source.zip')!r});"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};"
        "sys.path.insert(0,str(p));from tools.okx_overnight.packet_c_control import run;run()")
    child=subprocess.Popen(['/usr/local/bin/primus-build','--wait','--',
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code])
    try:
        while child.poll() is None:
            if not (c.RUN/'controller-started.json').exists() and time.time()>=c.LATEST_A1-900:
                child.terminate();child.wait(timeout=10)
                atomic_json(c.RUN/'queue-expired.json',dict(status='C_QUEUE_EXPIRED_NO_TEST_OR_WORKER',
                    at_epoch=time.time(),network_requests=0,consumer_released=False));return
            require(time.time()<c.DEADLINE,'C_FIXED_QUEUE_HARD_DEADLINE')
            time.sleep(5)
        require(child.returncode==0,'C_CONTROLLER_TERMINAL_REQUIRES_RETAINED_REPORT')
    finally:
        if child.poll() is None and not (c.RUN/'controller-started.json').exists():child.terminate()


def install(*,complete_unstarted_bootstrap=False):
    """Finite metadata queue ONLY; no test, payload audit or worker here."""
    require(os.environ.get(c.APPROVAL)=='approved','C_EXPLICIT_OWNER_APPROVAL')
    facts=preflight(reserve=True)
    require(time.time()+900<c.LATEST_A1,'C_QUEUE_MUST_LEAVE_ADMISSION_PREPARATION_TIME')
    if complete_unstarted_bootstrap:
        # This is ONLY completion of the exact empty mkdir interruption;
        # never restart an installed queue, a fixture unit or a data worker.
        require(c.RUN.resolve()==c.RUN and c.RUN.is_dir() and not list(c.RUN.iterdir())
            and not c.BULK.exists() and not c.V04.exists(),'C_EXACT_EMPTY_UNSTARTED_BOOTSTRAP_ONLY')
        require(subprocess.check_output(['sudo','-n','docker','ps','-aq',
            '--filter','name=^/'+contract.NAME],text=True,timeout=20).strip()=='',
            'C_ZERO_EXISTING_FIXTURE_OR_WORKER_HANDLES')
        load=subprocess.check_output(['sudo','-n','systemctl','show','primus-hmd-okx-c-20261113.service',
            '-p','LoadState','--value'],text=True,timeout=20).strip()
        require(load=='not-found','C_NO_PREVIOUS_QUEUE_UNIT')
        c.old.exclusive_json(c.RUN/'bootstrap-interruption.json',dict(
            status='PRE_ACTIVATION_MKDIR_INTERRUPTION_NOT_A_STARTED_STAGE',
            observed_error='FileNotFoundError: phase_h06_acceptance parent did not exist',
            source_commit='fefaccf',test_starts=0,worker_starts=0,source_zip_previously_written=False,
            costs_included_in_new_a1_preparation=True,prior_costs_refunded=False,at_epoch=time.time()))
    else:require(not any(p.exists() for p in (c.RUN,c.BULK,c.V04)),'C_ONE_NEW_NAMESPACE_NO_RETRY')
    raw,pins=source();pin=hashlib.sha256(raw).hexdigest()
    activation=c.activation(time.time(),boot=facts['clock_domain'],identity=facts['identity_sha256'],device=facts['output_device'])
    for path in (c.RUN,c.BULK,c.V04):
        path.mkdir(mode=0o750,parents=True,exist_ok=complete_unstarted_bootstrap and path==c.RUN)
        require(path.resolve()==path and path.stat().st_dev==facts['output_device'],'C_NEW_VOLUME_NAMESPACE')
    (c.BULK/'fixtures').mkdir(mode=0o750)
    c.old.exclusive_json(c.RUN/'activation.json',activation)
    c.old.exclusive_bytes(c.RUN/'source.zip',raw)
    c.old.exclusive_json(c.RUN/'source-members.json',pins)
    c.old.exclusive_json(c.RUN/'admission.json',facts)
    c.old.exclusive_json(c.RUN/'approval.json',dict(owner_reply='DUyệt nhé',proposal_sha256=c.PROPOSAL_SHA,
        activation_sha256=c.digest(activation),no_automatic_retry=True))
    # Freeze controller as well as workers. No mutable checkout code executes
    # after installation; its exact member hashes must still match admission.
    code=("import hashlib,os,sys;from pathlib import Path;"
        f"p=Path({str(c.RUN/'source.zip')!r});"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};"
        "sys.path.insert(0,str(p));from tools.okx_overnight.packet_c_control import wait_for_slot;wait_for_slot()")
    # A finite wait is not a slot exception, deadline extension or test start.
    command=['sudo','-n','systemd-run','--unit=primus-hmd-okx-c-20261113','--uid=1000','--gid=1000',
        '--property=Restart=no','--property=CPUQuota=25%','--property=MemoryMax=512M',
        '--property=MemorySwapMax=0','--property=TasksMax=64',
        '--property=RuntimeMaxSec='+str(math.floor(c.DEADLINE-time.time())),
        '--property=WorkingDirectory='+str(c.old.REPO),
        '--setenv='+c.APPROVAL+'=approved','--setenv=PYTHONDONTWRITEBYTECODE=1',
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code]
    c.old.exclusive_json(c.RUN/'queue-command.json',dict(argv=command,source_zip_sha256=pin,
        admission_cutoff_epoch=c.LATEST_A1-900,status='C_WAIT_NORMAL_SLOT_NO_STARTED_TEST_OR_WORKER'))
    subprocess.run(command,check=True,timeout=30)
    print(json.dumps(dict(status='C_FINITE_NORMAL_SLOT_QUEUE_INSTALLED',source_zip_sha256=pin,
        members=len(pins),namespace=str(c.RUN),cutoff_epoch=c.LATEST_A1-900)),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);modes=parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--run-approved',action='store_true');modes.add_argument('--install-approved',action='store_true')
    parser.add_argument('--complete-unstarted-bootstrap',action='store_true')
    args=parser.parse_args()
    require(not args.complete_unstarted_bootstrap or args.install_approved,'C_BOOTSTRAP_COMPLETION_INSTALL_ONLY')
    install(complete_unstarted_bootstrap=args.complete_unstarted_bootstrap) if args.install_approved else run()

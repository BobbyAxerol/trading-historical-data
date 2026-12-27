"""Conditional finite N03 controller; ordinary slot held through actual exit.

--check is read-only and may run during capture. Mutating modes require real
settled A1 plus owner approval; --activate-approved binds ONE clock BEFORE
queueing. No image build, fetch, user install, automatic retry or rollback.
Native user units and the Docker worker share ONE 1CPU/2GiB child slice.
"""
import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import pwd
import subprocess
import time
import tomllib
import zipfile

from collectors.okx.catalog import strict_json
from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import authority as a,n02_control,n02_tests,n03_authority as authority
from tools.okx_overnight import n03_bundle as bundle,n03_contract as c,n03_package,n03_probe,n03_worker
from tools.resume_okx_nonbook_t1_r4_20261112 import locked

MIB=1024**2
MANIFEST=a.RUNTIME/'storage/_primus_metadata/release_manifest.json'
CG=Path('/sys/fs/cgroup'+c.CGROUP)


def bounded(path,maximum=4*MIB):
    path=Path(path)
    require(path.resolve()==path and not path.is_symlink() and path.is_file()
        and 0<path.stat().st_size<=maximum,'N03_BOUNDED_PHYSICAL_METADATA')
    return path.read_bytes()


def inputs():
    """Metadata plus ACTUAL predecessor inspect; never scan market payloads."""
    path=a.RUN/'n02-completion.json'
    if not path.exists():return None
    completion_raw=bounded(path);completion=strict_json(completion_raw)
    relative=Path(completion['candidate_relative'])
    require(not relative.is_absolute() and '..' not in relative.parts
        and relative.parts[0] in {'a1','a2'},'N03_EXACT_PRIVATE_PREDECESSOR_CANDIDATE')
    attempt=relative.parts[0];result_raw=bounded(a.RUN/f'n02-{attempt}-result.json')
    reg_raw=bounded(a.RUN/f'n02-{attempt}-registration.json');reg=strict_json(reg_raw)
    candidate_raw=bounded(n02_control.c.BULK/relative,MIB)
    launch=strict_json(bounded(a.RUN/f'n02-{attempt}-launch.json'))
    actual=n02_tests.inspect(launch['container_id'])
    settled=n02_control.settled_report(reg,launch,actual,strict_json(result_raw))
    require(completion['terminal']==settled['terminal']
        and completion['result_sha256']==hashlib.sha256(result_raw).hexdigest()
        and completion['candidate_sha256']==hashlib.sha256(candidate_raw).hexdigest()
        and completion['manifest_sha256']==reg['manifest_sha256'],'N03_ACTUAL_SETTLED_N02_CHAIN')
    # Pure full-chain projection, not a publication or a partial-green gate.
    from tools.okx_overnight.n03_projection import a1_projection
    a1_projection(completion=completion,result_bytes=result_raw,candidate_bytes=candidate_raw,
        registration_bytes=reg_raw,qualification_path=n03_package.PREFIX+'/qualification.json')
    return dict(completion_bytes=completion_raw,result_bytes=result_raw,candidate_bytes=candidate_raw,
        registration_bytes=reg_raw)


def activate(owner,evidence):
    path=a.RUN/'n03-activation.json'
    if path.exists():
        phase=strict_json(bounded(path));authority.validate_phase(phase,owner,**evidence,now=time.time())
    else:
        require(not c.BULK.exists(),'N03_NEW_PRIVATE_BULK_ROOT')
        c.BULK.mkdir(parents=True,mode=0o750)
        require(c.BULK.resolve()==c.BULK and c.BULK.stat().st_dev==owner['inputs']['output_device'],
            'N03_BULK_ON_APPROVED_VOLUME')
        phase=authority.phase_activation(owner,**evidence,now=time.time(),cpu_debit=180,
            read_debit=64*MIB,metadata_debit=128*MIB)
        a.exclusive_json(path,phase)
    ledger=strict_json(bounded(a.RUN/'n03-ledger.json'))
    if ledger['phase_started_epoch'] is not None:
        require(ledger['phase_started_epoch']==phase['phase_started_epoch']
            and ledger['phase_activation_sha256']==sha(path)
            and ledger['cpu_seconds_charged']>=phase['initial_cpu_seconds_debit'],
            'N03_EXISTING_PHASE_CLOCK_AND_COSTS_NOT_RENEWABLE')
        return phase
    require(ledger['worker_starts']==0 and ledger['cpu_seconds_charged']==0
        and not list(a.RUN.glob('n03-a?-registration.json')),'N03_NO_RENEWAL_OR_HIDDEN_START')
    ledger.update(status='N03_ONE_CLOCK_ACTIVE_AWAITING_NORMAL_SLOT',phase_started_epoch=phase['phase_started_epoch'],
        deadline_epoch=phase['deadline_epoch'],phase_activation_sha256=sha(path),cpu_seconds_charged=180,
        read_bytes_charged=64*MIB,metadata_output_bytes_debit=128*MIB)
    atomic_json(a.RUN/'n03-ledger.json',ledger);return phase


def users():
    result={}
    for name,uid in (('bobby',1000),('thanhvuong',1001)):
        value=pwd.getpwnam(name);groups=sorted(set(os.getgrouplist(name,value.pw_gid)))
        require(value.pw_uid==uid and value.pw_gid==uid and value.pw_dir=='/home/'+name
            and value.pw_gid in groups and (name!='thanhvuong' or 996 in groups),'N03_EXISTING_NATIVE_HOST_USERS_ONLY')
        result[name]=dict(uid=uid,gid=value.pw_gid,groups=groups)
    return result


def phase_observation():
    keys=('cpu.max','memory.max','memory.swap.max','pids.max')
    own={key:(CG/key).read_text().strip() for key in keys}
    parent={key:(CG.parent/key).read_text().strip() for key in ('cpu.max','memory.max')}
    c.validate_slice(c.CGROUP,own,parent)
    return dict(identity=[CG.stat().st_dev,CG.stat().st_ino],limits=own,shared_parent_limits=parent,
        cpu_seconds=int(dict(line.split() for line in (CG/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6,
        memory_events={key:int(value) for key,value in (line.split() for line in (CG/'memory.events').read_text().splitlines())})


def guard(reg):
    n02_tests.normal_slot()
    require(time.time()<reg['deadline_epoch']-60,'N03_ORIGINAL_PHASE_DEADLINE')
    observed=phase_observation()
    require(observed['identity']==reg['phase_cgroup_identity']
        and observed['cpu_seconds']>=reg['phase_cpu_start_seconds']
        and reg['cpu_seconds_debit']+observed['cpu_seconds']-reg['phase_cpu_start_seconds']<1740
        and observed['memory_events']['oom_kill']==0,'N03_ACTUAL_AGGREGATE_CPU_IDENTITY_AND_NO_OOM')
    require(users()==reg['users'] and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['clock_domain']
        and sha('/etc/primus-hmd-volume/policy.json')==reg['policy_sha256']
        and sha(c.IDENTITY)==reg['identity_sha256'],'N03_REAL_HOST_USER_BOOT_POLICY_IDENTITY_PINS')
    require(monitor_health(a.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
        'N03_FRESH_MONITOR_REQUIRED')
    a.host_admission(bulk=c.BULK,local=a.RUNTIME/'logs',headroom=False)
    return observed


def validate_request(request,reg,prepared,*,registration_sha256):
    """No worker-selected username, executable, source, unit or arbitrary path."""
    require(set(request)=={'status','registration_sha256','unit','user','params','source_sha256'}
        and request['status']=='APPROVED_FINITE_NATIVE_PROBE_REQUEST'
        and request['registration_sha256']==registration_sha256
        and request['source_sha256']==reg['source_sha256']['tools/okx_overnight/n03_probe.py'],
        'N03_EXACT_FROZEN_NATIVE_REQUEST_AUTHORITY')
    params=request['params'];artifact=n03_probe.config(params,now=time.time());name=params['username'];mode=params['mode']
    require(request['user']==reg['users'][name] and params['uid']==reg['users'][name]['uid']
        and request['unit']==c.NAME+reg['attempt']+'-'+mode+'-'+name
        and params['deadline_epoch']==reg['deadline_epoch'],'N03_NATIVE_REQUEST_FROZEN_USER_UNIT_AND_CLOCK')
    require(prepared['status']=='PRIVATE_N03_WHEEL_FIXTURES_LINKS_AND_QUERY_PASS_NOT_PUBLICATION'
        and prepared['n02_completion_sha256']==reg['n02']['completion_sha256']
        and prepared['n02_result_sha256']==reg['n02']['result_sha256']
        and prepared['wheel']['version']==reg['version'],'N03_PRIVATE_PREPARED_SOURCE_CHAIN')
    public=a.RUNTIME/'storage'/n03_package.PREFIX
    expected_files=[str(public/value) for value in (Path(prepared['wheel']['path']).name,'release.json',
        'index.sqlite','part-00000001.parquet','qualification.json','snapshots.jsonl')]+[str(MANIFEST)]
    require(artifact==a.RUNTIME/'storage'/prepared['wheel']['path']
        and artifact.parent==public and params['artifact_sha256']==prepared['wheel']['sha256']
        and params['snapshot_sha256']==prepared['snapshot_reference']['sha256']
        and params['public_files']==expected_files
        and params['public_directories']==[str(a.RUNTIME/'storage'),str(MANIFEST.parent),str(public)]
        and params['cases']==(prepared['cases'] if mode=='endpoint' else []),
        'N03_NATIVE_REQUEST_EXACT_PUBLIC_FILES_AND_QUERIES')
    expected_manifest=reg['manifest_sha256'] if mode=='acl' else prepared['proposed_manifest_sha256']
    require(sha(MANIFEST)==expected_manifest,'N03_NATIVE_PROBE_ON_CORRECT_CAS_SIDE')
    return mode,name


def native(request,reg,prepared,probe_source,*,registration_sha256):
    mode,name=validate_request(request,reg,prepared,registration_sha256=registration_sha256);guard(reg)
    observation=phase_observation()
    require(reg['cpu_seconds_debit']+observation['cpu_seconds']-reg['phase_cpu_start_seconds']<1610
        and time.time()+180<reg['deadline_epoch'],'N03_NATIVE_CPU_WALL_HEADROOM')
    require(users()[name]==request['user'],'N03_ACTUAL_USER_GROUPS_STILL_FROZEN')
    command=c.native_probe_argv(request['params'],probe_source,source_sha256=request['source_sha256'],
        attempt=reg['attempt'],gid=request['user']['gid'],groups=request['user']['groups'],wall_seconds=120)
    stdout=a.RUN/f'n03-{reg["attempt"]}-{mode}-{name}-stdout.log'
    stderr=a.RUN/f'n03-{reg["attempt"]}-{mode}-{name}-stderr.log'
    started=time.monotonic();result=None
    with stdout.open('xb') as out,stderr.open('xb') as err:
        process=subprocess.Popen(command,stdin=subprocess.DEVNULL,stdout=out,stderr=err)
        try:
            while process.poll() is None:
                guard(reg)
                require(stdout.stat().st_size<=MIB and stderr.stat().st_size<=MIB,'N03_NATIVE_LOG_CAPS')
                require(time.monotonic()-started<135,'N03_OWN_NATIVE_CLIENT_WALL_LIMIT')
                time.sleep(.25)
            require(process.returncode==0,'N03_ACTUAL_NATIVE_UNIT_NONZERO_RETAIN_LOGS')
            require(0<stdout.stat().st_size<=MIB and stderr.stat().st_size<=MIB,'N03_NATIVE_BOUNDED_TERMINAL_LOGS')
            probe=strict_json(stdout.read_bytes().splitlines()[-1])
            result=dict(registration_sha256=registration_sha256,request_sha256=hashlib.sha256(encoded(request)).hexdigest(),
                unit=request['unit'],returncode=process.returncode,probe=probe,
                stdout_sha256=sha(stdout),stderr_sha256=sha(stderr),controller_elapsed_seconds=time.monotonic()-started)
            n03_worker.probe_report(result,request,registration_sha256=registration_sha256)
            guard(reg)
        finally:
            # ONLY this controller-owned systemd-run client. The exact native
            # unit has its independent RuntimeMaxSec120; never touch another
            # job, the Git holder or any shared HMD worker here.
            if process.poll() is None:
                process.terminate()
                try:process.wait(timeout=3)
                except subprocess.TimeoutExpired:process.kill();process.wait(timeout=2)
    return result


def settled_report(reg,launch,actual,result,*,phase_final,registration_sha256,retained_metadata):
    terminal=c.terminal(actual,reg,launch)
    require(terminal['status']=='N03_CLEAN_EXIT_REQUIRES_PUBLICATION_AND_BOTH_USER_RECEIPTS',
        'N03_ACTUAL_CLEAN_WORKER_EXIT_REQUIRED')
    require(result['status']=='N03_PUBLISHED_NATIVE_USERS_PASS_REQUIRES_ACTUAL_CLEAN_EXIT'
        and result['registration_sha256']==registration_sha256
        and result['phase_activation_sha256']==reg['phase_activation_sha256']
        and result['previous_manifest_sha256']==reg['manifest_sha256']
        and result['consumer_released'] is True and result['source_proof_verified'] is True
        and result['network_requests']==result['raw_deleted']==result['new_payload_bytes']==0
        and result['user_environments_changed'] is result['prior_budgets_reset'] is False,
        'N03_FULL_RELEASE_REPORT_AND_NO_SCOPE_EXPANSION')
    require(set(result['probes'])=={'acl-bobby','acl-thanhvuong','endpoint-bobby','endpoint-thanhvuong'},
        'N03_FOUR_ACTUAL_NATIVE_PROBE_RESULTS')
    charged=result['charged_resources'];cpu=reg['cpu_seconds_debit']+phase_final-reg['phase_cpu_start_seconds']
    require(all(type(value) in (int,float) and math.isfinite(value) and value>=0 for value in
        (phase_final,cpu,charged['cpu_seconds_charged'],charged['read_bytes_charged'],retained_metadata))
        and charged['cpu_seconds_charged']<=cpu<1798
        and reg['read_bytes_debit']<=charged['read_bytes_charged']<=128*a.GIB-4*MIB
        and reg['metadata_output_bytes_debit']+retained_metadata<511*MIB,'N03_FINAL_ACTUAL_COSTS_WITH_TERMINAL_RESERVE')
    return dict(status='N03_ADDITIVE_PUBLICATION_BOTH_NATIVE_USERS_AND_ACTUAL_EXIT_PASS',terminal=terminal,
        cpu_seconds_charged=math.ceil(cpu)+2,read_bytes_charged=math.ceil(charged['read_bytes_charged'])+4*MIB,
        metadata_bytes_charged=reg['metadata_output_bytes_debit']+retained_metadata+MIB,
        manifest_sha256=result['manifest_sha256'],snapshot_reference=result['snapshot_reference'],wheel=result['wheel'],
        source_proof_verified=True,consumer_released=True,user_environments_changed=False,
        network_requests=0,raw_deleted=0,prior_budgets_reset=False,cleanup_bytes_reclaimed=0)


def launch(phase,owner,evidence,manifest,audit,facts):
    n02_tests.normal_slot();authority.validate_phase(phase,owner,**evidence,now=time.time())
    require(not list(a.RUN.glob('n03-a?-registration.json')),'N03_ONE_INITIAL_START_NO_AUTOMATIC_RETRY')
    project=(a.REPO/'pyproject.toml').read_bytes()
    version=bundle.validate_project(project,version=tomllib.loads(project.decode())['project']['version'])['project']['version']
    n03_package.new_reader_version(strict_json(manifest),version)
    frozen,reviewed=bundle.source(a.REPO,version=version,extra_roots=('tools/okx_overnight/n03_control.py',))
    ledger=strict_json(bounded(a.RUN/'n03-ledger.json'))
    with ExitStack() as stack:
        locked(stack)
        require(inputs()==evidence,'N03_SETTLED_A1_INPUTS_UNCHANGED')
        require(sha(MANIFEST)==hashlib.sha256(manifest).hexdigest(),'N03_REVIEWED_PRIOR_MANIFEST_UNCHANGED')
        for command in c.slice_commands():subprocess.run(command,check=True,timeout=20,stdin=subprocess.DEVNULL,capture_output=True)
        observed=phase_observation()
        require(dict(line.split() for line in (CG/'cgroup.events').read_text().splitlines())['populated']=='0'
            and observed['memory_events']['oom_kill']==0,'N03_OWN_PHASE_SLICE_EMPTY_AND_NO_HISTORICAL_OOM')
        require(int((CG.parent/'memory.current').read_text())+2*a.GIB<=8*a.GIB,'N03_PARENT_AGGREGATE_MEMORY_HEADROOM')
        reg=dict(status='OWNER_APPROVED_N03_FROZEN',phase='N03',attempt='a1',caps=a.CAPS['N03'],
            phase_activation_sha256=sha(a.RUN/'n03-activation.json'),phase_started_epoch=phase['phase_started_epoch'],
            deadline_epoch=phase['deadline_epoch'],n02=phase['n02'],cpu_seconds_debit=ledger['cpu_seconds_charged'],
            read_bytes_debit=ledger['read_bytes_charged'],metadata_output_bytes_debit=ledger['metadata_output_bytes_debit'],
            source_zip_sha256=hashlib.sha256(frozen).hexdigest(),**reviewed,users=users(),
            phase_cgroup_identity=observed['identity'],phase_cpu_start_seconds=observed['cpu_seconds'],
            shared_parent_limits=observed['shared_parent_limits'],normal_build_slot=n02_tests.normal_slot(),
            manifest_sha256=hashlib.sha256(manifest).hexdigest(),policy_sha256=owner['inputs']['policy_sha256'],
            identity_sha256=owner['inputs']['identity_sha256'],output_device=owner['inputs']['output_device'],
            clock_domain=owner['inputs']['clock_domain'],host_netns=os.readlink('/proc/self/ns/net'),
            prior_attempts=[],consumer_released=False,raw_deleted=0,network_requests=0,prior_budgets_reset=False)
        authority.validate_registration(reg,phase,phase_sha256=sha(a.RUN/'n03-activation.json'),now=time.time())
        guard(reg);a.exclusive_bytes(a.RUN/'n03-a1-source.zip',frozen)
        a.exclusive_bytes(a.RUN/'n03-a1-read-manifest.json',manifest);a.exclusive_bytes(a.RUN/'n03-a1-binance-audit.json',audit)
        a.exclusive_json(a.RUN/'n03-a1-admission.json',facts);reg['argv']=c.argv(reg['source_zip_sha256'],'a1')
        a.exclusive_json(a.RUN/'n03-a1-registration.json',reg)
    registration_sha256=sha(a.RUN/'n03-a1-registration.json')
    ledger.update(status='N03_REGISTERED_NOT_PUBLISHED',worker_starts=1,registration_sha256=registration_sha256)
    atomic_json(a.RUN/'n03-ledger.json',ledger)
    cid=subprocess.check_output(reg['argv'],text=True,timeout=45).strip()
    launch=dict(container_id=cid,name=c.NAME+'a1',launched_epoch=time.time(),controller_slot_held=True)
    a.exclusive_json(a.RUN/'n03-a1-launch.json',launch)
    print(json.dumps(dict(status='N03_PRIVATE_WORKER_STARTED_NOT_PUBLICATION',container_id=cid)),flush=True)
    import io
    probe_source=zipfile.ZipFile(io.BytesIO(frozen)).read('tools/okx_overnight/n03_probe.py')
    handled=set();last=-math.inf;reg_pin=registration_sha256;controller_error=None
    while True:
        try:actual=n02_tests.inspect(cid)
        except subprocess.TimeoutExpired:
            # Observation timeout never means death or permission to restart.
            require(time.time()<reg['deadline_epoch']+30,'N03_ACTUAL_TERMINAL_UNAVAILABLE_AFTER_DEADLINE')
            time.sleep(1);continue
        if not actual['State']['Running']:break
        if controller_error is None:
            try:
                c.terminal(actual,reg,launch);guard(reg)
                for mode,user in (('acl','bobby'),('acl','thanhvuong'),('endpoint','bobby'),('endpoint','thanhvuong')):
                    key=(mode,user);request_path=a.RUN/f'n03-a1-{mode}-{user}-request.json'
                    if key in handled or not request_path.exists():continue
                    request=strict_json(bounded(request_path,MIB));prepared=strict_json(bounded(c.BULK/'a1/prepared.json'))
                    # Source bytes are always frozen, never reread from checkout.
                    receipt=native(request,reg,prepared,probe_source,registration_sha256=reg_pin)
                    a.exclusive_json(a.RUN/f'n03-a1-{mode}-{user}-receipt.json',receipt);handled.add(key)
            except Exception as exc:
                controller_error=type(exc).__name__+': '+str(exc)[:240]
                # A failed probe must not release the normal slot while the
                # worker waits forever for a success receipt. Its OWN guard
                # observes this exact registration-bound stop request; keep
                # watching the SAME container until actual terminal state.
                a.exclusive_json(a.RUN/'n03-a1-controller-stop.json',dict(status='N03_OWN_CONTROLLER_REQUESTED_CLEAN_STOP',
                    registration_sha256=reg_pin,error=controller_error,requested_epoch=time.time(),
                    raw_deleted=0,rollback_requested=False,automatic_retry=False))
        if time.monotonic()-last>=60:
            print(json.dumps(dict(status='N03_WAIT_SAME_WORKER_NATIVE_REQUESTS',container_id=cid,native_probes=len(handled))),flush=True)
            last=time.monotonic()
        time.sleep(1)
        require(time.time()<reg['deadline_epoch']+30,'N03_SAME_WORKER_ACTUAL_TERMINAL_REQUIRED_BY_HARD_DEADLINE')
    if actual['State']['ExitCode']!=0 or actual['State']['OOMKilled']:
        # Never represent unavailable terminal accounting as measured zero.
        stopped=dict(status='N03_STOPPED_RETAINED_NO_AUTOMATIC_RETRY_OR_ROLLBACK',container_id=cid,
            exit_code=actual['State']['ExitCode'],oom_killed=actual['State']['OOMKilled'],accounting_complete=False,
            accounting_basis='UNKNOWN_TERMINAL_FULL_PHASE_CEILINGS_CONSERVATIVELY_CHARGED',
            cpu_seconds_charged=1800,read_bytes_charged=128*a.GIB,metadata_bytes_charged=512*MIB,
            manifest_sha256=sha(MANIFEST),raw_deleted=0,prior_budgets_reset=False)
        a.exclusive_json(a.RUN/'n03-a1-terminal-stop.json',stopped);ledger.update(stopped)
        atomic_json(a.RUN/'n03-ledger.json',ledger);require(False,'N03_ACTUAL_TERMINAL_FAILURE_RETAIN_EVIDENCE')
    result_path=a.RUN/'n03-a1-result.json';result=strict_json(bounded(result_path));observation=phase_observation()
    require(observation['identity']==reg['phase_cgroup_identity'] and observation['memory_events']['oom_kill']==0,
        'N03_TERMINAL_PHASE_IDENTITY_NO_OOM')
    require(handled=={('acl','bobby'),('acl','thanhvuong'),('endpoint','bobby'),('endpoint','thanhvuong')},
        'N03_ALL_NATIVE_REQUESTS_ACTUALLY_HANDLED')
    for mode,user in sorted(handled):
        request=strict_json(bounded(a.RUN/f'n03-a1-{mode}-{user}-request.json',MIB))
        receipt=strict_json(bounded(a.RUN/f'n03-a1-{mode}-{user}-receipt.json',MIB))
        require(n03_worker.probe_report(receipt,request,registration_sha256=reg_pin)==result['probes'][mode+'-'+user],
            'N03_FINAL_NATIVE_RECEIPT_FULL_RECONCILIATION')
    accepted=n03_worker.PREFIX;source=n02_control.c.BULK/f'{reg["n02"]["attempt"]}/shadow'/accepted
    retained=n03_worker.metadata_bytes(c.BULK,a.RUNTIME/'storage'/accepted,source,run=a.RUN)
    completion=settled_report(reg,launch,actual,result,phase_final=observation['cpu_seconds'],
        registration_sha256=reg_pin,retained_metadata=retained)
    require(sha(MANIFEST)==completion['manifest_sha256'],'N03_FINAL_PUBLISHED_MANIFEST_PIN')
    completion.update(result_sha256=sha(result_path),registration_sha256=reg_pin,
        phase_activation_sha256=reg['phase_activation_sha256'],rows=result['rows'],parts=result['parts'])
    a.exclusive_json(a.RUN/'n03-completion.json',completion);ledger.update(completion)
    atomic_json(a.RUN/'n03-ledger.json',ledger);print(json.dumps(completion,sort_keys=True),flush=True)


def main():
    os.umask(0o027);parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group(required=True)
    for name in ('check','activate-approved','run-approved'):mode.add_argument('--'+name,action='store_true')
    args=parser.parse_args();evidence=inputs()
    if args.check:
        print(json.dumps(dict(status='WAIT_REAL_A1_AND_CLEAN_EXIT' if evidence is None else 'N03_METADATA_READY_NOT_PUBLICATION',
            payload_read_bytes=0,runtime_writes=0,consumer_released=False)));return
    require(os.environ.get('PRIMUS_HMD_N_20261113_APPROVED')=='approved' and os.getuid()==1000
        and Path.cwd().resolve()==a.REPO and evidence is not None,'N03_OWNER_BOBBY_CHECKOUT_AND_REAL_A1_REQUIRED')
    require(subprocess.check_output(['git','branch','--show-current'],text=True).strip()=='feat/option-ingestion','N03_BRANCH')
    if args.run_approved:n02_tests.normal_slot()
    with (a.RUN/'n03-controller.lock').open('a+') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        owner,facts,manifest,audit=n02_control.preflight();phase=activate(owner,evidence)
        if args.activate_approved:
            print(json.dumps(dict(status='N03_ONE_CLOCK_BOUND_BEFORE_QUEUE_NO_WORKER',
                deadline_epoch=phase['deadline_epoch'],payload_read_bytes=0,worker_started=False)));return
        launch(phase,owner,evidence,manifest,audit,facts)


if __name__=='__main__':main()

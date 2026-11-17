"""Finite F3: exact native worker -> actual users -> reader-only CAS.

Run only through Bobby's ordinary build launcher after actual F2 PASS. No
automatic worker retry. Code-only environment finalization stays under the
SAME pending finite reservation/phase clock; a release receipt never claims
that publishing a wheel silently upgraded an existing notebook environment.
"""
from contextlib import ExitStack
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import signal
import sqlite3
import subprocess
import time
import zipfile

from collectors.okx.venue_bars import require
from collectors.okx.numeric_archive import atomic_json,sha,sync_dir
from storage_manifest import write_release_manifest
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_f2_control as c2,f_finish_f3u_admission as admission
from tools.okx_overnight import f_finish_f3u_host as host,f_finish_f3u_protocol as p
from tools.okx_overnight import f_finish_f3u_runtime as runtime,f_finish_f3u_release as release
from tools.okx_overnight import f_finish_f3_projection as projection,f_finish_f3u_probe as probe
from tools.okx_overnight import f_finish_f3n_artifact as artifact,a1_meter as meter,n03_acl as acl
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.run_okx_nonbook_t1_20261112 import LEASES
from tools.okx_overnight.f_finish_f3n_receipt import parse
from tools.okx_overnight import f_finish_f3u_budget as recovery
from tools.okx_overnight.f3_bootstrap_clock import registration_window

MIB,GIB=1024**2,1024**3
INVENTORY_SHA='080d526a2f30f4665e3fc98ba1614e2b4022b53799d3bf1bd3cd698a400f5ef5'


def metadata_bytes():
    total=meter.allocation_many([runtime.RUN/'source',runtime.RUN/'control',runtime.RUN/'publication'])
    count=total['output_bytes']+total['temp_bytes']
    for path in runtime.RUN.iterdir():
        if path.is_file():
            stat=path.lstat();require(path.resolve()==path and not path.is_symlink(),'F3_CONTROL_PHYSICAL_OWN_METADATA')
            count+=max(stat.st_size,stat.st_blocks*512)
    return count


def report_parameters(reg,prepared,*,user,mode,canonical_sha,identities,public_files):
    value=dict(mode=mode,username=user,**identities[user],deadline_epoch=reg['deadline_epoch'],
        artifact_reference=prepared['artifact_reference'],manifest_sha256=prepared['proposed_manifest_sha256'],
        canonical_manifest_sha256=canonical_sha,public_files=public_files,**prepared['cases'])
    probe.config(value,now=time.time());return value


def public_samples(previous,native):
    """Only small original day metadata here; payload hash stays in user reader."""
    day_ref=native['native']['held'][0]['source_reference'];relative=Path(day_ref['path'])
    require(not relative.is_absolute() and '..' not in relative.parts,'F3_CONTROL_ORIGINAL_DAY_PATH')
    day_path=a.PHYSICAL/'storage'/relative;raw=a.read(day_path,16*MIB)
    require(hashlib.sha256(raw).hexdigest()==day_ref['sha256'],'F3_CONTROL_ORIGINAL_DAY_METADATA_HASH')
    day=json.loads(raw);part=Path(day['part']['path'])
    require(not part.is_absolute() and '..' not in part.parts and part.suffix=='.parquet',
        'F3_CONTROL_ORIGINAL_PAYLOAD_SAMPLE_PATH')
    refs=[entry['release_index_reference']['path'] for entry in previous['datasets']
        if entry['dataset_id'] in projection.TARGETS]
    return [str(probe.STORAGE/path) for path in [*refs,day_ref['path'],part.as_posix()]]


def run():
    started=1794888433.319444
    require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==a.REPO
        and os.environ.get('PRIMUS_HMD_FINISH_F_APPROVED')=='approved',
        'F3_CONTROL_APPROVED_BOBBY_PHYSICAL_PROJECT_ONLY')
    host.cap_controller();predecessor=admission.inspect_predecessor()
    config=host.checked_config()
    prep=a.document(a.RUN.parent/'20261117-F3U-v1/prep-r1/completion.json')
    require(prep.get('status')=='F3N_PREP_PASS_NOT_WORKER_ADMISSION'
        and prep.get('source_zip_sha256')==config['source_zip_sha256']
        and prep.get('failure') is None and prep.get('exact_native_exit')==0,
        'F3N_FRESH_MATCHING_NATIVE_PREP_BEFORE_WORKER')
    source,pins=host.source();files,reader_raw,reader=host.reader_files()
    require(not runtime.RUN.exists() and reader==config['reader_inputs'],
        'F3_CONTROL_NEW_GENERATION_EXACT_FROZEN_READER_INPUTS')
    require(not subprocess.check_output(['sudo','-n','docker','ps','-aq','--no-trunc',
        '--filter','name=^/'+runtime.NAME+'$'],timeout=20).strip(),'F3_CONTROL_UNUSED_EXACT_NAME')
    health=a.host()
    require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=8*GIB,
        'F3_CONTROL_EIGHT_GIB_ADMISSION_MEMORY')
    reg=host.registration(config,predecessor,started=started,host=health)
    identities=c2.users();binding=a.document(a.RUN/'activation.json')['config_sha256']
    db=sqlite3.connect(recovery.ROOT/'budget.sqlite',isolation_level=None)
    cid=None;reserved=False;intent=False;failure=None;published=False;environment_pending=False;native_complete=False
    qualified=False;sample=None;worker_cpu_bound=None;phase=None;phase_started=False
    phase_cpu_start=0;phase_oom=0;last=-float('inf');last_mount=-float('inf')
    expected_manifest=reg['manifest_sha256'];logical=0;reg_pin=None;worker_started=started
    def cpu():return sum(value.ru_utime+value.ru_stime for value in
        (resource.getrusage(resource.RUSAGE_SELF),resource.getrusage(resource.RUSAGE_CHILDREN)))
    def stop(*_):raise TimeoutError('F3_CONTROL_OWN_FINITE_STOP_RETAIN_CHECKPOINT_EVIDENCE')
    for sig in (signal.SIGTERM,signal.SIGALRM,signal.SIGXCPU):signal.signal(sig,stop)
    signal.alarm(max(1,int(reg['deadline_epoch']-time.time()-60)))
    def guard(force=False):
        nonlocal last,last_mount
        require(time.time()<reg['deadline_epoch']-60,'F3_CONTROL_SAME_FIXED_PHASE_CLOCK')
        if not force and time.monotonic()-last<15:return
        last=time.monotonic()
        host.controller_costs(cpu=cpu(),read_bytes=meter.process_io()['rchar']+logical,
            output_bytes=metadata_bytes(),now=time.time(),deadline=reg['deadline_epoch'])
        host.host_health(reg,expected_manifest=expected_manifest)
        if time.monotonic()-last_mount>=60:a.host();c2.clean_prior();last_mount=time.monotonic()
        if reg_pin is not None and not published:host.ack(reg,reg_pin,qualified=qualified)
        roots=[runtime.RUN];public=a.PHYSICAL/'storage'/projection.PREFIX
        if public.is_dir():roots.append(public)
        allocation=meter.allocation_many(roots)
        require(allocation['temp_bytes']<=p.CAPS['worker_temp_bytes']
            and allocation['output_bytes']<=host.RESERVATION['output_bytes'],
            'F3_CONTROL_ALL_RETAINED_GENERATIONS_TEMP_AND_OUTPUT_CAPS')
    try:
        recovery.reserve(db,binding=binding,token=host.TOKEN,stage='F3',kind='WORKER',source_sha=config['source_zip_sha256'],
            budget=host.RESERVATION,now_ms=int(time.time()*1000),temp_peak_bytes=p.CAPS['worker_temp_bytes'])
        reserved=True;os.umask(0o077);runtime.RUN.mkdir(mode=0o700)
        for folder in ('out','control','source','publication'):(runtime.RUN/folder).mkdir(mode=0o700)
        (runtime.RUN/'out/_tmp/fixtures').mkdir(parents=True,mode=0o700)
        previous_raw=a.read(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
        require(hashlib.sha256(previous_raw).hexdigest()==reg['manifest_sha256'],
            'F3_CONTROL_AUTHENTICATED_PREDECESSOR_NOT_MUTABLE_LATEST')
        previous=json.loads(previous_raw)
        _,_,actual_reader=artifact.inputs(files,previous=previous,version=host.VERSION)
        require(actual_reader['source_zip_sha256']==reg['reader_build_zip_sha256'],
            'F3_CONTROL_NEW_VERSION_FREE_IN_ACTUAL_APPROVED_PREDECESSOR')
        require(sha(a.RUN/'prep9-retained-inventory.json')==INVENTORY_SHA,'F3_CONTROL_ORIGINAL_DAILY_DISPOSITION_PIN')
        inventory=a.document(a.RUN/'prep9-retained-inventory.json')
        exclusive_bytes(runtime.RUN/'source.zip',source);exclusive_bytes(runtime.RUN/'reader-input.zip',reader_raw)
        with zipfile.ZipFile(io.BytesIO(source)) as archive:archive.extractall(runtime.RUN/'source')
        exclusive_json(runtime.RUN/'config.json',config);exclusive_json(runtime.RUN/'predecessor.json',predecessor)
        exclusive_json(runtime.RUN/'control/registration.json',reg);reg_pin=sha(runtime.RUN/'control/registration.json')
        host.ack(reg,reg_pin,qualified=False);guard(True)
        require(registration_window(reg,now=time.time())-time.time()>45,
            'F3S_ADMISSION_WINDOW_BEFORE_CREATE_NOT_RENEWED')
        command=runtime.create_argv(reg['source_zip_sha256'],reg_pin)
        exclusive_json(runtime.RUN/'create-intent.json',dict(argv=command,epoch=time.time(),finite_token=host.TOKEN));intent=True
        cid=subprocess.check_output(command,text=True,timeout=30).strip();f.digest(cid)
        exclusive_json(runtime.RUN/'container-created.json',dict(container_id=cid,epoch=time.time()))
        worker_started=time.time()
        subprocess.run(['sudo','-n','docker','start',cid],check=True,capture_output=True,timeout=30)
        exclusive_json(runtime.RUN/'launch.json',dict(container_id=cid,epoch=time.time()))
        while True:
            guard();actual=c2.inspect(cid)
            if actual['State']['Running']:
                require(time.time()<p.worker_stop(reg)-60,'F3U_CONTROL_ACTIVE_AND_ABSOLUTE_WORKER_CLOCK')
                sample=host.worker_cgroup(actual,container_id=cid)
                atomic_json(runtime.RUN/'control/resource-observation.json',sample)
                kernel_path=runtime.RUN/'out/kernel.json'
                if kernel_path.is_file():
                    kernel=a.document(kernel_path)
                    runtime.check_execution(actual,kernel,reg,container_id=cid,registration_pin=reg_pin)
                    if not qualified:
                        require(kernel.get('registration_sha256')==reg_pin,'F3_CONTROL_KERNEL_ORIGINAL_REGISTRATION')
                        exclusive_json(runtime.RUN/'control/profile.json',dict(passed=True,container_id=cid,
                            registration_sha256=reg_pin,source_zip_sha256=reg['source_zip_sha256']))
                        exclusive_json(runtime.RUN/'control/actual-start.json',actual);qualified=True;guard(True)
                else:registration_window(reg,now=time.time())
                time.sleep(3 if not qualified else 15);continue
            exclusive_json(runtime.RUN/'control/actual-terminal.json',actual)
            worker_cpu_bound=host.cpu_upper_bound(sample,now=time.time(),started=worker_started)
            require(qualified,'F3_CONTROL_NATIVE_NOT_ACTUALLY_PROFILE_QUALIFIED')
            result=a.document(runtime.RUN/'out/result.json');native_raw=a.read(runtime.RUN/'out/native-result.json')
            native=json.loads(native_raw);kernel=a.document(runtime.RUN/'out/kernel.json')
            settlement=release.settled_native(reg,registration_pin=reg_pin,result=result,native=native,
                native_raw=native_raw,kernel=kernel,actual=actual,container_id=cid,now=time.time())
            exclusive_json(runtime.RUN/'control/native-settlement.json',settlement);native_complete=True;break
        with ExitStack() as stack:
            for path in (a.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES):
                stream=stack.enter_context(path.open('r+'));fcntl.flock(stream,fcntl.LOCK_EX|fcntl.LOCK_NB)
            stream=stack.enter_context((a.RUNTIME/'state/locks/manifest__storage_release.lock').open('a+'))
            fcntl.flock(stream,fcntl.LOCK_EX|fcntl.LOCK_NB);guard(True)
            def charge(size):
                nonlocal logical
                require(type(size) is int and size>=0,'F3_CONTROL_OWN_METADATA_READ_CHARGE');logical+=size;guard()
            # Use the actual supervisor-built path, not an invented location.
            built=a.document(runtime.RUN/'out/private-wheel.json');inside=Path(built['wheel'])
            require(inside.is_relative_to('/output') and '..' not in inside.parts,'F3_CONTROL_PRIVATE_WHEEL_PATH')
            wheel=runtime.RUN/'out'/inside.relative_to('/output')
            prepared=release.prepare_public(a.PHYSICAL/'storage',previous_raw=previous_raw,reg=reg,
                settlement=settlement,native=native,inventory=inventory,wheel=wheel,guard=guard,charge=charge)
            proposed_path=runtime.RUN/'publication/proposed-manifest.json'
            exclusive_bytes(proposed_path,prepared.pop('proposed_manifest_bytes'))
            acl.grant_read(proposed_path,guard=guard)  # parent remains private; unit binds this manifest inode ONLY.
            exclusive_json(runtime.RUN/'publication/prepared.json',prepared)
            public_files=[str(probe.STORAGE/prepared['artifact_reference']['path']),
                str(probe.STORAGE/prepared['qualification_reference']['path']),
                str(probe.STORAGE/'_primus_metadata/release_manifest.json'),*public_samples(previous,native)]
            public_files=list(dict.fromkeys(public_files));program=a.read(runtime.RUN/'source/tools/okx_overnight/f_finish_f3u_probe.py',65536)
            subprocess.run(['sudo','-n','systemctl','start',probe.SLICE],check=True,capture_output=True,timeout=20)
            phase=Path('/sys/fs/cgroup'+probe.CGROUP)
            require('populated 0' in (phase/'cgroup.events').read_text(),'F3_CONTROL_NEW_EMPTY_USER_PHASE')
            subprocess.run(['sudo','-n','systemctl','set-property','--runtime',probe.SLICE,'CPUQuota=100%',
                'MemoryHigh=1536M','MemoryMax=2G','MemorySwapMax=0','TasksMax=128'],check=True,capture_output=True,timeout=20)
            phase_cpu_start=int(dict(line.split() for line in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
            phase_oom=int(dict(line.split() for line in (phase/'memory.events').read_text().splitlines())['oom_kill'])
            phase_started=True
            receipts={};reads_reserved=0
            def publication_guard():
                guard()
                used=int(dict(line.split() for line in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-phase_cpu_start
                require(used<p.CAPS['finalization_cpu_seconds']-120
                    and reads_reserved<=p.CAPS['finalization_read_bytes'], 'F3_CONTROL_SHARED_WHOLE_USER_PHASE_CPU_READS')
                require(int(dict(line.split() for line in (phase/'memory.events').read_text().splitlines())['oom_kill'])==phase_oom,
                    'F3_CONTROL_PUBLICATION_PHASE_OOM')
            for mode in ('shadow','post'):
                if mode=='post':
                    guard(True)
                    release.compare_shadows(receipts)
                    require(c2.users()==identities,'F3_CONTROL_EXISTING_IDENTITIES_UNCHANGED')
                    expected=projection.project(previous_raw,expected_previous_sha256=reg['manifest_sha256'],
                        wheel=prepared['artifact_reference'],qualification=prepared['qualification_reference'],
                        stamp=prepared['proposed_manifest']['updated_at'])
                    require(expected['manifest']==prepared['proposed_manifest']
                        and expected['manifest_bytes']==a.read(proposed_path)
                        and expected['manifest_sha256']==prepared['proposed_manifest_sha256'],
                        'F3_CONTROL_EXACT_TWO_READER_ONLY_SINGLE_WRITER_CAS')
                    write_release_manifest(a.PHYSICAL/'storage',expected['manifest'])
                    sync_dir(a.PHYSICAL/'storage/_primus_metadata')
                    expected_manifest=sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json');published=True
                    exclusive_json(runtime.RUN/'publication/cas.json',dict(previous_sha256=reg['manifest_sha256'],
                        manifest_sha256=expected_manifest))
                    require(expected_manifest==expected['manifest_sha256'],'F3_CONTROL_ATOMIC_WRITER_MANIFEST_HASH_DRIFT')
                for user in ('bobby','thanhvuong'):
                    reads_reserved+=probe.READ_CAP;publication_guard()
                    params=report_parameters(reg,prepared,user=user,mode=mode,canonical_sha=expected_manifest,
                        identities=identities,public_files=public_files)
                    argv=probe.native_argv(params,program,source_sha256=reg['source_sha256']['tools/okx_overnight/f_finish_f3u_probe.py'],
                        proposed_path=proposed_path,now=time.time());name=probe.NAME+mode+'-'+user
                    log=runtime.RUN/'publication'/(name+'.log')
                    exclusive_json(runtime.RUN/'publication'/(name+'-start.json'),dict(argv=argv,epoch=time.time()))
                    with log.open('xb') as output:
                        child=subprocess.Popen(argv,stdout=output,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
                        try:
                            while child.poll() is None:
                                publication_guard();require(log.stat().st_size<512*1024,'F3_CONTROL_BOUNDED_USER_LOG');time.sleep(2)
                            require(child.returncode==0,'F3_CONTROL_ACTUAL_REAL_USER_UNIT_EXIT_ZERO')
                        finally:
                            if child.poll() is None:
                                subprocess.run(['sudo','-n','systemctl','stop',name+'.service'],timeout=20,capture_output=True,check=False)
                                child.wait(timeout=15)
                    publication_guard()
                    require('populated 0' in (phase/'cgroup.events').read_text(),'F3_CONTROL_ACTUAL_REAL_USER_PHASE_EMPTY_TERMINAL')
                    value=release.probe_receipt(parse(a.read(log,MIB),unit=name+'.service'),params)
                    exclusive_json(runtime.RUN/'publication'/(mode+'-'+user+'-receipt.json'),value);receipts[mode+'-'+user]=value
            release.compare_users(receipts);guard(True)
            exclusive_json(runtime.RUN/'publication/released.json',dict(status='F3_READER_POINTERS_ACTUAL_BOTH_USERS_PASS_ENV_UPDATE_PENDING',
                manifest_sha256=expected_manifest,artifact_reference=prepared['artifact_reference'],probes=receipts,
                native_result_sha256=settlement['native_result_sha256'],canonical_payload_changed=False,
                daily_quarantine_unmasked=0,consumer_wheel_released=True,existing_environments_upgraded=False,
                finalization_read_debit=reads_reserved,finished_epoch=time.time()))
            environment_pending=True
    except BaseException as exc:
        failure=dict(error_type=type(exc).__name__,reason=str(exc)[:300])
        if cid:
            try:
                actual=c2.inspect(cid)
                if actual['State']['Running']:
                    subprocess.run(['sudo','-n','docker','stop','--time','30',cid],timeout=45,capture_output=True,check=False)
                exclusive_json(runtime.RUN/'control/failure-actual-terminal.json',c2.inspect(cid))
            except (subprocess.TimeoutExpired,subprocess.CalledProcessError):failure['actual_terminal_unknown']=True
    finally:
        signal.alarm(0)
        if reserved:
            terminal_known=not intent;actual=None
            if cid:
                try:actual=c2.inspect(cid);terminal_known=not actual['State']['Running'] and actual['State']['Pid']==0
                except (subprocess.TimeoutExpired,subprocess.CalledProcessError):terminal_known=False
            if phase_started:terminal_known=terminal_known and 'populated 0' in (phase/'cgroup.events').read_text()
            # Freeze at the actual native terminal, not after hours of user
            # publication work when the worker was already stopped.
            if intent and terminal_known and worker_cpu_bound is None:
                worker_cpu_bound=host.cpu_upper_bound(sample,now=time.time(),started=worker_started)
            phase_cpu=0 if not phase_started else max(0,int(dict(line.split() for line in
                (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-phase_cpu_start)
            # Successful publication deliberately keeps the ORIGINAL lease
            # pending until qualified code-only env+uv-pin finalization. No
            # new worker/start/clock or quota is created for that last step.
            debit=None
            if terminal_known and failure is not None:
                upper=worker_cpu_bound if intent else 0
                debit=f.costs(cpu_millis=int((upper+phase_cpu+cpu()+1)*1000),
                    read_bytes=host.RESERVATION['read_bytes'] if intent else host.CONTROLLER['read_bytes'],
                    output_bytes=host.RESERVATION['output_bytes'] if intent else host.CONTROLLER['output_bytes'])
                original=None
                if not native_complete:
                    for name in ('native-failure.json','supervisor-failure.json'):
                        if (runtime.RUN/'out'/name).is_file():original=a.document(runtime.RUN/'out'/name);break
                fault=host.failure_fault(failure,actual,original,reg,registration_pin=reg_pin,now=time.time())
                if original is not None:exclusive_json(runtime.RUN/'control/original-worker-failure.json',original)
                recovery.settle(db,binding=binding,token=host.TOKEN,actual=debit,outcome='FAILED',
                    fault=fault,now_ms=int(time.time()*1000),
                    temp_peak_bytes=p.CAPS['worker_temp_bytes'] if intent else 0)
            exclusive_json(runtime.RUN/'completion.json',dict(
                status='F3_PENDING_QUALIFIED_CODE_ONLY_ENV_FINALIZATION' if environment_pending and failure is None
                    else 'F3_STOP_RETAINED_NO_FULL_RELEASE',failure=failure,finished_epoch=time.time(),
                manifest_sha256=expected_manifest,published_manifest=published,actual_terminal_known=terminal_known,
                reservation_settled=debit is not None,original_reservation_pending=debit is None,
                reservation_debit=debit,worker_cpu_upper_bound=worker_cpu_bound,
                native_cpu_basis='LAST_ACTUAL_ONE_CPU_SAMPLE_PLUS_ELAPSED_TO_ACTUAL_TERMINAL_UPPER_BOUND_NOT_MEASURED_FINAL',
                controller_cpu_seconds=cpu(),publication_cpu_seconds=phase_cpu,
                publication_phase_cpu_start=phase_cpu_start,
                publication_read_reserved_bytes=64*GIB if environment_pending else None,
                phase_deadline_epoch=reg['deadline_epoch'],
                consumer_released=False,existing_environments_upgraded=False,old_budgets_reset=False,
                provider_requests=0,raw_deleted=0))
        db.close()
    return 0 if environment_pending and failure is None else 1


if __name__=='__main__':
    result=run()
    if result==0:
        from tools.okx_overnight.f3u_env_host import prepare
        prepare()
    raise SystemExit(result)

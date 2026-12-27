"""ONE publication-only closeout of authenticated F3V native PASS.

No Docker create/start/build and no data acceptance entrypoint are called.
The old native input clock/source remain immutable. New user/publication work
uses the separately approved four-hour context and its own one-shot ledger.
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
from tools.okx_overnight import f_finish_f2_control as c2,f_finish_f3v_admission as admission
from tools.okx_overnight import f_finish_f3x_host as host,f_finish_f3v_protocol as p
from tools.okx_overnight import f_finish_f3x_runtime as runtime,f_finish_f3x_release as release
from tools.okx_overnight import f_finish_f3x_projection as projection,f_finish_f3x_probe as probe
from tools.okx_overnight import f_finish_f3n_artifact as artifact,a1_meter as meter,n03_acl as acl
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.run_okx_nonbook_t1_20261112 import LEASES
from tools.okx_overnight.f_finish_f3n_receipt import parse
from tools.okx_overnight import f_finish_f3x_budget as recovery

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
    require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==a.REPO
        and os.environ.get('PRIMUS_HMD_FINISH_F_APPROVED')=='approved','F3X_APPROVED_BOBBY_PROJECT')
    host.cap_controller();config=host.checked_config()
    prep=a.document(recovery.ROOT/'prep-1/completion.json')
    require(prep['status']=='F3X_MATCHING_OFFLINE_PREP_PASS' and prep['source_zip_sha256']==config['source_zip_sha256'],
        'F3X_FRESH_SOURCE_WHEEL_PROFILE_FIXTURES_REQUIRED')
    native_reg,native,settlement,wheel,actual=host.retained_native()
    reg=host.registration(config,native_reg);identities=c2.users();source,pins=host.source()
    binding=a.document(a.RUN/'activation.json')['config_sha256']
    db=sqlite3.connect(recovery.ROOT/'budget.sqlite',isolation_level=None)
    expected_manifest=reg['manifest_sha256'];logical=0;reserved=False;failure=None;published=False
    environment_pending=False;phase_started=False;phase=None;phase_cpu_start=0;phase_oom=0
    last=-float('inf');last_mount=-float('inf')
    def cpu():return sum(v.ru_utime+v.ru_stime for v in
        (resource.getrusage(resource.RUSAGE_SELF),resource.getrusage(resource.RUSAGE_CHILDREN)))
    def stop(*_):raise TimeoutError('F3X_FINITE_STOP_NO_RETRY')
    for sig in (signal.SIGTERM,signal.SIGALRM,signal.SIGXCPU):signal.signal(sig,stop)
    signal.alarm(max(1,int(reg['deadline_epoch']-time.time()-60)))
    def guard(force=False):
        nonlocal last,last_mount
        require(time.time()<reg['deadline_epoch']-60,'F3X_NO_CLOCK_RENEWAL')
        if not force and time.monotonic()-last<15:return
        last=time.monotonic()
        host.controller_costs(cpu=cpu(),read_bytes=meter.process_io()['rchar']+logical,
            output_bytes=metadata_bytes(),now=time.time(),deadline=reg['deadline_epoch'])
        host.host_health(reg,expected_manifest=expected_manifest)
        if time.monotonic()-last_mount>=60:a.host();c2.clean_prior();last_mount=time.monotonic()
        roots=[runtime.RUN];public=a.PHYSICAL/'storage'/projection.PREFIX
        if public.is_dir():roots.append(public)
        allocation=meter.allocation_many(roots)
        require(allocation['temp_bytes']<=2*GIB and allocation['output_bytes']<=host.RESERVATION['output_bytes'],
            'F3X_ALL_CLOSEOUT_ALLOCATION_CAPS')
    try:
        recovery.reserve(db,source_sha=config['source_zip_sha256'],now_ms=int(time.time()*1000))
        reserved=True;os.umask(0o077);runtime.RUN.mkdir(mode=0o700)
        for folder in ('out','source','control','publication'):(runtime.RUN/folder).mkdir(mode=0o700)
        exclusive_bytes(runtime.RUN/'source.zip',source)
        with zipfile.ZipFile(io.BytesIO(source)) as archive:archive.extractall(runtime.RUN/'source')
        exclusive_json(runtime.RUN/'config.json',config);exclusive_json(runtime.RUN/'control/registration.json',reg)
        exclusive_json(runtime.RUN/'control/actual-retained-native-terminal.json',actual)
        previous_raw=a.read(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
        require(hashlib.sha256(previous_raw).hexdigest()==host.MANIFEST,'F3X_NO_LATEST_PIN_ADOPTION')
        previous=json.loads(previous_raw)
        require(sha(a.RUN/'prep9-retained-inventory.json')==INVENTORY_SHA,'F3X_RETAIN_QUARANTINE_PIN')
        inventory=a.document(a.RUN/'prep9-retained-inventory.json');guard(True)
        with ExitStack() as stack:
            for path in (a.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES):
                stream=stack.enter_context(path.open('r+'));fcntl.flock(stream,fcntl.LOCK_EX|fcntl.LOCK_NB)
            stream=stack.enter_context((a.RUNTIME/'state/locks/manifest__storage_release.lock').open('a+'))
            fcntl.flock(stream,fcntl.LOCK_EX|fcntl.LOCK_NB);guard(True)
            def charge(size):
                nonlocal logical
                require(type(size) is int and size>=0,'F3_CONTROL_OWN_METADATA_READ_CHARGE');logical+=size;guard()
            # Use the actual supervisor-built path, not an invented location.
            built=a.document(recovery.NATIVE/'out/private-wheel.json');inside=Path(built['wheel'])
            require(inside.is_relative_to('/output') and '..' not in inside.parts,'F3_CONTROL_PRIVATE_WHEEL_PATH')
            wheel=recovery.NATIVE/'out'/inside.relative_to('/output')
            prepared=release.verify_saved_candidate(a.PHYSICAL/'storage',previous_raw=previous_raw,reg=native_reg,
                settlement=settlement,native=native,inventory=inventory,wheel=wheel,guard=guard,charge=charge)
            proposed_path=runtime.RUN/'publication/proposed-manifest.json'
            exclusive_bytes(proposed_path,prepared.pop('proposed_manifest_bytes'))
            acl.grant_read(proposed_path,guard=guard)  # parent remains private; unit binds this manifest inode ONLY.
            exclusive_json(runtime.RUN/'publication/prepared.json',prepared)
            public_files=[str(probe.STORAGE/prepared['artifact_reference']['path']),
                str(probe.STORAGE/prepared['qualification_reference']['path']),
                str(probe.STORAGE/'_primus_metadata/release_manifest.json'),*public_samples(previous,native)]
            public_files=list(dict.fromkeys(public_files));program=a.read(runtime.RUN/'source/tools/okx_overnight/f_finish_f3x_probe.py',65536)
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
                    argv=probe.native_argv(params,program,source_sha256=reg['source_sha256']['tools/okx_overnight/f_finish_f3x_probe.py'],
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
    except BaseException as exc:failure=dict(error_type=type(exc).__name__,reason=str(exc)[:500])
    finally:
        signal.alarm(0)
        if reserved:
            terminal_known=not phase_started or 'populated 0' in (phase/'cgroup.events').read_text()
            phase_cpu=0 if not phase_started else max(0,int(dict(line.split() for line in
                (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-phase_cpu_start)
            debit=None
            if failure is not None:
                # A failed/unknown closeout consumes its full own reservation;
                # neither old failed debit nor native cost is borrowed/refunded.
                debit=host.RESERVATION
                recovery.settle(db,binding=binding,token=host.TOKEN,actual=debit,outcome='FAILED',
                    fault='CLOSEOUT_STOP_RETAINED',now_ms=int(time.time()*1000),temp_peak_bytes=2*GIB)
            exclusive_json(runtime.RUN/'completion.json',dict(
                status='F3_PENDING_QUALIFIED_CODE_ONLY_ENV_FINALIZATION' if environment_pending and failure is None
                    else 'F3X_STOP_RETAINED_NO_FULL_RELEASE',failure=failure,finished_epoch=time.time(),
                manifest_sha256=expected_manifest,published_manifest=published,actual_terminal_known=terminal_known,
                reservation_settled=debit is not None,original_reservation_pending=debit is None,reservation_debit=debit,
                worker_cpu_upper_bound=0,native_predecessor_cost_already_accounted=True,max_data_worker_starts=0,
                controller_cpu_seconds=cpu(),publication_cpu_seconds=phase_cpu,publication_phase_cpu_start=phase_cpu_start,
                publication_read_reserved_bytes=64*GIB if environment_pending else None,
                phase_deadline_epoch=reg['deadline_epoch'],consumer_released=False,existing_environments_upgraded=False,
                old_budgets_reset=False,provider_requests=0,raw_deleted=0))
        db.close()
    return 0 if environment_pending and failure is None else 1

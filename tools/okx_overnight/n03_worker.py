"""Prepared finite N03 worker; private wheel → scoped ACL → CAS → native users.

NOT deployed. Requires future exact registration, actual settled A1, frozen
source, normal-slot host controller and the approved common phase cgroup.
It never starts a native unit itself; pinned requests go to that controller.
No GET, image build, user-environment install, rollback, prune or hidden retry.
"""
from contextlib import ExitStack,closing
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import sqlite3
import stat
import threading
import time

from collectors.okx.catalog import strict_json
from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha,sync_dir
from storage_manifest import write_release_manifest
from tools.okx_overnight import authority as a,n03_acl as acl,n03_contract as contract,n03_package as package
from tools.okx_overnight.n03_authority import validate_phase,validate_registration
from tools.okx_overnight.n03_shadow import content,physical,identity

MIB=1024**2
A1=a.RUNTIME/'state/okx_historical/phase_n_a1/20261113-N-v1'
PREFIX=package.PREFIX


def resources(reg,*,now,phase_cpu,self_rchar,logical_reads,metadata_bytes):
    """Pure monotonic accounting: native user CPU shares the SAME phase slice."""
    values=(now,phase_cpu,self_rchar,logical_reads,metadata_bytes,reg['phase_cpu_start_seconds'])
    require(all(type(value) in (int,float) and math.isfinite(value) and value>=0 for value in values),
        'N03_FINITE_ACTUAL_ACCOUNTING')
    require(phase_cpu>=reg['phase_cpu_start_seconds'],'N03_PHASE_CPU_COUNTER_CANNOT_RESET')
    cpu=reg['cpu_seconds_debit']+phase_cpu-reg['phase_cpu_start_seconds']
    # Reservations cover subprocesses/native units that are NOT included in
    # this process's rchar. max() would undercount two disjoint readers. The
    # sum intentionally also retains conservative double charges for own IO.
    reads=reg['read_bytes_debit']+self_rchar+logical_reads
    output=reg['metadata_output_bytes_debit']+metadata_bytes
    require(now<min(reg['deadline_epoch'],a.DEADLINE)-60 and cpu<1740,'N03_CPU_WALL_FINALIZATION_RESERVE')
    require(reads<=128*a.GIB and output<504*MIB,'N03_ALL_READ_METADATA_CAPS_WITH_RESERVE')
    return dict(cpu_seconds_charged=cpu,read_bytes_charged=reads,metadata_bytes_charged=output,
        read_basis='SELF_RCHAR_PLUS_NONREFUNDABLE_LOGICAL_CHILD_PROBE_RESERVATIONS_PLUS_PRIOR_DEBITS')


def metadata_bytes(bulk,public,source_prefix,*,run):
    """Count all retained attempts, excluding ONLY proven same-inode payloads.

    Never follow links or read market bytes. A .parquet suffix alone cannot
    hide new output; every excluded shard must be the exact accepted A1 inode.
    Fixture scratch may disappear or contain temporary symlinks; other nodes
    are immutable and must not vanish. No deletion is performed here.
    """
    seen=set();total=0
    roots=[Path(bulk)]+([Path(public)] if Path(public).exists() else [])
    def entries():
        for root in roots:
            if not root.exists():continue
            for directory,folders,files in os.walk(root,followlinks=False):
                for name in folders[:]:
                    path=Path(directory)/name
                    if path.is_symlink():
                        require('_tmp' in path.parts,'N03_METADATA_DIRECTORY_SYMLINK');folders.remove(name)
                for name in files:yield Path(directory)/name
        for path in Path(run).glob('n03-*'):
            if path.is_file():yield path
    for path in entries():
        try:value=path.lstat()
        except FileNotFoundError:
            require('_tmp' in path.parts or path.name.endswith('.json.tmp'),'N03_RETAINED_METADATA_DISAPPEARED');continue
        if stat.S_ISLNK(value.st_mode):
            require('_tmp' in path.parts,'N03_METADATA_FILE_SYMLINK')
        else:require(stat.S_ISREG(value.st_mode),'N03_METADATA_REGULAR_NODE_REQUIRED')
        key=(value.st_dev,value.st_ino)
        if key in seen:continue
        seen.add(key)
        if (re.fullmatch(r'part-[0-9]{8}\.parquet',path.name) is not None
            and path.parent.as_posix().endswith('/'+PREFIX)):
            source=Path(source_prefix)/path.name
            require(source.is_file() and not source.is_symlink() and source.samefile(path),
                'N03_EXCLUDE_ONLY_ACCEPTED_A1_PAYLOAD_INODE')
            continue
        total+=max(value.st_size,value.st_blocks*512)
    return total


def verify_and_acl(prefix,candidate,*,guard,charge):
    """ACL exact new nodes, then rehash ALL shards AFTER intentional ctime change."""
    prefix=Path(prefix);index=prefix/'index.sqlite';guard();count=rows=payload=0;inventory=hashlib.sha256()
    acl.grant_read(prefix,guard=guard)
    with closing(sqlite3.connect(index.as_uri()+'?mode=ro&immutable=1',uri=True,timeout=1)) as db:
        db.execute('PRAGMA query_only=ON');db.execute('PRAGMA trusted_schema=OFF');db.execute('PRAGMA cache_size=-4096')
        db.set_progress_handler(lambda:(guard(),0)[1],10000);charge(candidate['index']['bytes'])
        for name,pin,length,number in db.execute('SELECT path,sha,bytes,rows FROM parts ORDER BY rowid'):
            guard();count+=1
            require(name==f'{PREFIX}/part-{count:08d}.parquet' and count<=candidate['parts'],
                'N03_ACL_EXACT_ACCEPTED_PAYLOAD_INVENTORY')
            path=prefix/Path(name).name;acl.grant_read(path,guard=guard)
            path,before=physical(prefix,Path(name).name,length=length,maximum=16*MIB)
            content(path,pin,before=before,guard=guard,charge=charge)
            rows+=number;payload+=length
            inventory.update((name+'\0'+pin+'\0'+str(length)+'\0'+str(number)+'\n').encode())
    require((count,rows,payload)==(candidate['parts'],candidate['rows'],candidate['canonical_payload_bytes']),
        'N03_POST_ACL_FULL_PART_ROW_BYTE_COUNTS')
    # Only the declared new snapshot's non-payload metadata; no recursive
    # access grant to work/state, old datasets, homes or canonical parents.
    metadata=('index.sqlite','release.json','qualification.json','snapshots.jsonl')
    for name in metadata:acl.grant_read(prefix/name,guard=guard)
    wheels=list(prefix.glob('primus_historical_market_data-*-py3-none-any.whl'))
    require(len(wheels)==1,'N03_EXACT_ONE_PUBLIC_READER_ARTIFACT');acl.grant_read(wheels[0],guard=guard)
    index,before=physical(prefix,'index.sqlite',length=candidate['index']['bytes'],maximum=256*MIB)
    content(index,candidate['index']['sha256'],before=before,guard=guard,charge=charge)
    sync_dir(prefix)
    return dict(status='ALL_NEW_SHARDS_POST_ACL_HASH_COUNTS_PASS',parts=count,rows=rows,payload_bytes=payload,
        shard_inventory_sha256=inventory.hexdigest(),reader_gid=996,all_other_effective_permissions_preserved=True,
        new_payload_bytes=0,payload_copied=False)


def probe_report(receipt,request,*,registration_sha256,execution_profile='N03'):
    """Require the frozen controller's successful ACTUAL native-user result."""
    require(receipt['registration_sha256']==registration_sha256
        and receipt['request_sha256']==hashlib.sha256(encoded(request)).hexdigest()
        and receipt['returncode']==0 and receipt['unit']==request['unit'], 'N03_PINNED_ACTUAL_NATIVE_UNIT_EXIT')
    report=receipt['probe'];params=request['params'];user=request['user']
    selected=contract.execution_settings(execution_profile)
    expected_security=dict(status='ACTUAL_NATIVE_UNIT_AND_AGGREGATE_SECURITY_VERIFIED',
        unit=request['unit']+'.service',phase_cgroup=selected['cgroup'],aggregate_cpus=1,
        aggregate_memory_bytes=2*a.GIB,swap_bytes=0,network_interfaces=['lo'],
        no_new_privileges=True,all_capabilities_dropped=True)
    require(report['status']==selected['status']
        and report['mode']==params['mode'] and report['username']==params['username']
        and report['uid']==params['uid'] and report['gid']==user['gid'] and report['groups']==user['groups']
        and report['reader_snapshot_sha256']==params['snapshot_sha256']
        and report['artifact_sha256']==params['artifact_sha256']
        and report['security']==expected_security
        and report['codec_versions']=={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'}
        and report['own_pool']=='/home/'+params['username']+'/pool_alpha'
        and report['own_venv']==report['own_pool']+'/.venv'
        and report['environment_changed'] is False
        and report['network_requests']==report['manifest_changed']==report['raw_deleted']==0,
        'N03_REAL_USER_IDENTITY_ENVIRONMENT_ARTIFACT_AND_SECURITY')
    require(report['native_write_and_private_denials_tested'] is (params['username']=='thanhvuong'),
        'N03_NATIVE_READER_DENIALS_REQUIRED')
    for key,limit in (('cpu_seconds',100),('wall_seconds',110),('read_rchar_bytes',4*a.GIB)):
        require(type(report[key]) in (int,float) and math.isfinite(report[key]) and 0<=report[key]<=limit,
            'N03_ACTUAL_PROBE_FINITE_COSTS')
    require(type(report['queries']) is list and len(report['queries'])==(8 if params['mode']=='endpoint' else 0),
        'N03_ALL_EIGHT_PUBLIC_NATIVE_QUERIES')
    for observed,expected in zip(report['queries'],params['cases']):
        require(all(observed[key]==expected[key] for key in ('kind','instrument','bar','coverage_rows'))
            and type(observed['page_rows']) is int and 1<=observed['page_rows']<=16
            and type(observed['page_bytes']) is int and 1<=observed['page_bytes']<=256*1024
            and type(observed['cursor_resumed']) is bool,'N03_EXACT_NATIVE_QUERY_RESULTS_AND_PAGE_BOUNDS')
    return report


def main():
    os.umask(0o027);attempt=os.environ.get('PRIMUS_N03_ATTEMPT');require(attempt in {'a1','a2'},'N03_EXPLICIT_ATTEMPT')
    run=a.RUN;registration_path=run/f'n03-{attempt}-registration.json'
    require(0<registration_path.stat().st_size<=4*MIB,'N03_BOUNDED_REGISTRATION')
    reg_raw=registration_path.read_bytes();reg=strict_json(reg_raw);reg_pin=hashlib.sha256(reg_raw).hexdigest()
    phase_raw=(run/'n03-activation.json').read_bytes();phase=strict_json(phase_raw)
    owner=strict_json((run/'activation.json').read_bytes());source=Path('/tmp/source')
    completion_raw=(run/'n02-completion.json').read_bytes();result_raw=(run/f'n02-{reg["n02"]["attempt"]}-result.json').read_bytes()
    n02_reg_raw=(run/f'n02-{reg["n02"]["attempt"]}-registration.json').read_bytes()
    candidate_raw=(A1/reg['n02']['candidate_relative']).read_bytes();candidate=strict_json(candidate_raw)
    validate_phase(phase,owner,completion_bytes=completion_raw,result_bytes=result_raw,candidate_bytes=candidate_raw,
        registration_bytes=n02_reg_raw,now=time.time())
    validate_registration(reg,phase,phase_sha256=hashlib.sha256(phase_raw).hexdigest(),now=time.time())
    work=contract.BULK/attempt;public=a.RUNTIME/'storage'/PREFIX
    source_prefix=A1/f'{reg["n02"]["attempt"]}/shadow'/PREFIX
    cg=Path('/phase-cgroup');own_cg=Path('/sys/fs/cgroup')/Path('/proc/self/cgroup').read_text().strip().split('::',1)[1].lstrip('/')
    published=False;expected_manifest=reg['manifest_sha256'];logical=0;allocation=0;latest={};stage='BOOTSTRAP'
    stopped=threading.Event();mutex=threading.RLock();last_check=-1.;last_allocation=-1.;fault=[]
    def phase_cpu():return int(dict(line.split() for line in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    def rchar():return int(Path('/proc/self/io').read_text().split('rchar:',1)[1].split()[0])
    def measurement():
        peak=cg/'memory.peak'
        return dict(phase_cgroup_cpu_seconds=phase_cpu(),phase_cgroup_memory_current_bytes=int((cg/'memory.current').read_text()),
            phase_cgroup_memory_peak_bytes=int(peak.read_text()) if peak.exists() else None,
            phase_cgroup_memory_peak_status='MEASURED' if peak.exists() else 'UNAVAILABLE_NOT_ZERO',
            process_rchar_bytes=rchar(),logical_reads_reserved_bytes=logical)
    def guard(force=False):
        nonlocal last_check,last_allocation,allocation,latest
        with mutex:
            require(not fault,'N03_STICKY_WATCHDOG_STOP')
            require(not (run/f'n03-{attempt}-controller-stop.json').exists(),
                'N03_OWN_CONTROLLER_REQUESTED_CLEAN_STOP_RETAIN_EVIDENCE')
            now=time.monotonic()
            if not force and now-last_check<.25:return
            last_check=now
            if now-last_allocation>=30:
                allocation=metadata_bytes(contract.BULK,public,source_prefix,run=run);last_allocation=now
            latest=resources(reg,now=time.time(),phase_cpu=phase_cpu(),self_rchar=rchar(),logical_reads=logical,metadata_bytes=allocation)
            require([cg.stat().st_dev,cg.stat().st_ino]==reg['phase_cgroup_identity'],'N03_PHASE_CGROUP_IDENTITY_NO_RECREATE')
            contract.validate_slice(contract.CGROUP,{key:(cg/key).read_text().strip() for key in
                ('cpu.max','memory.max','memory.swap.max','pids.max')},reg['shared_parent_limits'])
            require(all((own_cg/key).read_text().strip()==value for key,value in
                {'cpu.max':'100000 100000','memory.max':str(2*a.GIB),'memory.swap.max':'0','pids.max':'128'}.items()),
                'N03_EXACT_OWN_CONTAINER_CGROUP_LIMITS')
            require(int(dict(line.split() for line in (cg/'memory.events').read_text().splitlines())['oom_kill'])==0,'N03_NO_PHASE_OOM')
            require(Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['clock_domain']
                and sha('/policy.json')==reg['policy_sha256'] and sha('/identity.json')==reg['identity_sha256']
                and sha(a.RUNTIME/'storage/_primus_metadata/release_manifest.json')==expected_manifest,'N03_BOOT_POLICY_IDENTITY_MANIFEST_PINS')
            require(monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy'],'N03_MONITOR_UNHEALTHY_STOP')
            a.host_admission(bulk=contract.BULK,local=Path('/local-check'),headroom=False)
    def charge(amount):
        nonlocal logical
        require(type(amount) is int and amount>=0,'N03_READ_RESERVATION_INTEGER')
        with mutex:logical+=amount
        guard()
    def watch():
        while not stopped.wait(2):
            try:guard(True)
            except Exception as exc:
                fault.append(type(exc).__name__+': '+str(exc)[:160]);os.kill(os.getpid(),signal.SIGUSR1);return
    def interrupted(*_):raise RuntimeError('N03_FINITE_OR_WATCHDOG_STOP_RETAIN_EVIDENCE')
    signal.signal(signal.SIGUSR1,interrupted);signal.signal(signal.SIGTERM,interrupted);signal.signal(signal.SIGALRM,interrupted)
    signal.alarm(max(1,math.floor(reg['deadline_epoch']-time.time()-60)))
    def native(mode,user,prepared):
        guard(True);require(latest['cpu_seconds_charged']<1610 and time.time()+180<reg['deadline_epoch'],'N03_PROBE_FINALIZATION_RESERVE')
        charge(5*a.GIB)  #4GiB self-IO fence plus startup/import/conservative overhead.
        snapshot=prepared['snapshot_reference'];wheel=prepared['wheel'];name=contract.NAME+attempt+'-'+mode+'-'+user
        params=dict(mode=mode,username=user,uid=reg['users'][user]['uid'],deadline_epoch=reg['deadline_epoch'],
            artifact=str(a.RUNTIME/'storage'/wheel['path']),artifact_sha256=wheel['sha256'],snapshot_sha256=snapshot['sha256'],
            public_files=[str(public/name) for name in (Path(wheel['path']).name,'release.json','index.sqlite',
                'part-00000001.parquet','qualification.json','snapshots.jsonl')]+[str(a.RUNTIME/'storage/_primus_metadata/release_manifest.json')],
            public_directories=[str(a.RUNTIME/'storage'),str(a.RUNTIME/'storage/_primus_metadata'),str(public)],
            cases=prepared['cases'] if mode=='endpoint' else [])
        request=dict(status='APPROVED_FINITE_NATIVE_PROBE_REQUEST',registration_sha256=reg_pin,
            unit=name,user=reg['users'][user],params=params,source_sha256=reg['source_sha256']['tools/okx_overnight/n03_probe.py'])
        request_path=run/f'n03-{attempt}-{mode}-{user}-request.json';receipt_path=run/f'n03-{attempt}-{mode}-{user}-receipt.json'
        a.exclusive_json(request_path,request)
        while not receipt_path.exists():guard();time.sleep(.5)
        require(receipt_path.stat().st_size<=MIB,'N03_BOUNDED_NATIVE_UNIT_RECEIPT')
        raw=receipt_path.read_bytes();charge(len(raw));return probe_report(strict_json(raw),request,registration_sha256=reg_pin)
    try:
        require(not work.exists() and not public.exists(),'N03_NEW_PRIVATE_ATTEMPT_AND_UNPUBLISHED_DESTINATION')
        require(sha(run/f'n03-{attempt}-source.zip')==reg['source_zip_sha256'],'N03_FROZEN_SOURCE_ZIP')
        require(os.readlink('/proc/self/ns/net')!=reg['host_netns']
            and {line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:] if ':' in line}=={'lo'},
            'N03_ACTUAL_OFFLINE_NAMESPACE')
        guard(True);threading.Thread(target=watch,daemon=True).start()
        with ExitStack() as stack:
            for name in ('/locks/maintenance__single_heavy.lock',*[f'/lease-{i}.lock' for i in range(4)]):
                handle=stack.enter_context(os.fdopen(os.open(name,os.O_RDWR|os.O_NOFOLLOW),'r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            stage='PRIVATE_PACKAGE_AND_QUERY';prepared=package.prepare(reg,run=run,a1=A1,storage=a.RUNTIME/'storage',source=source,
                work=work,wheelhouse=Path('/wheelhouse'),guard=guard,charge=charge)
            atomic_json(work/'prepared.json',prepared);stage='POST_ACL_FULL_HASH'
            verified=verify_and_acl(work/'shadow'/PREFIX,candidate,guard=guard,charge=charge)
            atomic_json(work/'post-acl-verification.json',verified)
            manifest_lock=stack.enter_context((Path('/locks')/'manifest__storage_release.lock').open('a+'))
            fcntl.flock(manifest_lock,fcntl.LOCK_EX|fcntl.LOCK_NB);guard(True)
            # Only the new dataset namespace may gain reader access. Already
            # shared storage/crypto/okx parents are never re-ACL'd here.
            parent=a.RUNTIME/'storage/crypto/okx'
            require(parent.is_dir(),'N03_EXISTING_OKX_PUBLIC_PARENT')
            for name in ('nonbook_history','version=v1'):
                parent=parent/name
                if not parent.exists():parent.mkdir(mode=0o750)
                acl.grant_read(parent,guard=guard)
            require(public.parent==parent and not public.exists() and public.parent.stat().st_dev==reg['output_device'],
                'N03_EXACT_NEW_PUBLIC_SAME_VOLUME_DESTINATION')
            guard(True);os.rename(work/'shadow'/PREFIX,public);sync_dir(public.parent);stage='NATIVE_PRE_CAS_ACL'
            probes={}
            for user in ('bobby','thanhvuong'):probes['acl-'+user]=native('acl',user,prepared)
            stage='ADDITIVE_CAS';guard(True)
            proposed=strict_json((work/'proposed-manifest.json').read_bytes())
            old=strict_json((a.RUNTIME/'storage/_primus_metadata/release_manifest.json').read_bytes())
            require(proposed['datasets'][:-1]==old['datasets'] and len(proposed['datasets'])==len(old['datasets'])+1
                and proposed['datasets'][-1]['dataset_id']=='okx_nonbook_history_v1','N03_ONLY_ONE_ADDITIVE_DATASET_CAS')
            # The independent watchdog must never sample the deliberate CAS
            # between its write and the corresponding expected-pin update.
            with mutex:
                guard(True)
                write_release_manifest(a.RUNTIME/'storage',proposed);published=True
                sync_dir(a.RUNTIME/'storage/_primus_metadata')
                expected_manifest=sha(a.RUNTIME/'storage/_primus_metadata/release_manifest.json')
                require(expected_manifest==prepared['proposed_manifest_sha256'],'N03_EXACT_PROPOSED_MANIFEST_READBACK')
            atomic_json(run/f'n03-{attempt}-publication.json',dict(status='PUBLISHED_PENDING_NATIVE_ENDPOINT_SMOKE',
                previous_manifest_sha256=reg['manifest_sha256'],manifest_sha256=expected_manifest,
                snapshot_reference=prepared['snapshot_reference'],reader_artifact=prepared['wheel']))
            stage='NATIVE_PUBLIC_ENDPOINT_SMOKE'
            for user in ('bobby','thanhvuong'):probes['endpoint-'+user]=native('endpoint',user,prepared)
            guard(True);allocation=metadata_bytes(contract.BULK,public,source_prefix,run=run);guard(True)
            result=dict(status='N03_PUBLISHED_NATIVE_USERS_PASS_REQUIRES_ACTUAL_CLEAN_EXIT',phase='N03',attempt=attempt,
                registration_sha256=reg_pin,phase_activation_sha256=reg['phase_activation_sha256'],
                prepared_sha256=sha(work/'prepared.json'),verified_sha256=sha(work/'post-acl-verification.json'),
                previous_manifest_sha256=reg['manifest_sha256'],manifest_sha256=expected_manifest,
                snapshot_reference=prepared['snapshot_reference'],wheel=prepared['wheel'],rows=candidate['rows'],parts=candidate['parts'],
                probes=probes,charged_resources=latest,observed_resources=measurement(),consumer_released=True,
                source_proof_verified=True,new_payload_bytes=0,user_environments_changed=False,raw_deleted=0,
                network_requests=0,prior_budgets_reset=False,cleanup_bytes_reclaimed=0)
            a.exclusive_json(run/f'n03-{attempt}-result.json',result);print(json.dumps(dict(status=result['status'],manifest_sha256=expected_manifest)),flush=True)
    except BaseException as exc:
        failure=dict(status='N03_STOPPED_RETAINED_NO_ROLLBACK_OR_AUTOMATIC_RETRY',phase='N03',attempt=attempt,stage=stage,
            registration_sha256=reg_pin,phase_activation_sha256=reg['phase_activation_sha256'],source_zip_sha256=reg['source_zip_sha256'],
            error_type=type(exc).__name__,reason=str(exc)[:240],manifest_changed=published,
            manifest_sha256=sha(a.RUNTIME/'storage/_primus_metadata/release_manifest.json'),
            charged_resources=latest,observed_resources=measurement(),network_requests=0,raw_deleted=0,prior_budgets_reset=False)
        a.exclusive_json(run/f'n03-{attempt}-failure.json',failure);raise
    finally:stopped.set();signal.alarm(0)


if __name__=='__main__':main()

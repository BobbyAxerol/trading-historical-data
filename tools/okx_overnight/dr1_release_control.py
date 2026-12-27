"""Finite P1 controller: actual DR1 -> private package -> ACL/users -> CAS.

Run through the ordinary Bobby primus-build slot. --check is read-only;
--run-approved is ONE finite, separately registered H10 stage under the
ordered auto-approved goal, never a retry of DR1/N03/V06 or an updater grant.
No GET, image/build/install, payload copy/re-encode, deletion or rollback.
"""
import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import io
import json
import math
import os
from pathlib import Path
import pwd
import resource
import subprocess
import time
import zipfile

from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha,sync_dir
from storage_manifest import write_release_manifest
from tools.okx_overnight import a1_meter as meter
from tools.okx_overnight import authority as exclusive
from tools.okx_overnight import dr1_release_contract as c,dr1_release_package as package
from tools.okx_overnight import dr1_release_worker as worker
from tools.okx_overnight import n03_acl as acl,n03_contract,n03_probe,n03_worker
from tools.okx_overnight.n02_tests import normal_slot
from tools.run_okx_nonbook_t1_20261112 import LEASES

APPROVAL='PRIMUS_HMD_DR1_P1_APPROVED'
MANIFEST=c.old.RUNTIME/'storage/_primus_metadata/release_manifest.json'


def bounded(path,maximum=c.MIB):
    path=Path(path)
    require(path.resolve()==path and path.is_file() and not path.is_symlink()
        and 0<path.stat().st_size<=maximum,'P1_BOUNDED_PHYSICAL_METADATA')
    before=path.stat();raw=path.read_bytes()
    require(package.shadow.identity(before)==package.shadow.identity(path.stat()),'P1_METADATA_CHANGED')
    return raw


def process_cpu():
    # systemd children run in the phase slice; these are only the host's
    # waited sudo/systemctl/inspect clients. Their CPU is NOT silently zero.
    return sum(value.ru_utime+value.ru_stime for value in
        (resource.getrusage(resource.RUSAGE_SELF),resource.getrusage(resource.RUSAGE_CHILDREN)))


def actual_holders(*,context=None):
    policy=c.settings(context)
    handoff=policy.handoff
    identifiers=handoff.PIN_HOLDERS if hasattr(handoff,'PIN_HOLDERS') else (
        handoff.CONTAINER_ID,handoff.V06_CONTAINER_ID)
    raw=subprocess.check_output(['sudo','-n','docker','inspect',
        *identifiers],timeout=20)
    require(0<len(raw)<=c.MIB,'P1_EXACT_TWO_INSPECT_BOUND')
    values=json.loads(raw);holders=handoff.manifest_pin_holders(values)
    if context=='DR3':
        from tools.okx_overnight import dr3_manifest_interlock as additional
        holders=additional.combine(holders,additional.observe())
    return values,holders


def holders_quiescent(holders):
    return not holders['running_container_ids'] and not holders.get('pending_manifest_stages',[])


def predecessor(actuals,*,context=None):
    policy=c.settings(context)
    handoff=policy.handoff
    require(not handoff.manifest_pin_holders(actuals)['running_container_ids'],
        'P1_WAIT_BOTH_FROZEN_PIN_HOLDERS')
    root=policy.PREDECESSOR_RUN.resolve();documents={};total=0
    for name in handoff.REQUIRED:
        path=handoff.receipt_path(root,name) if hasattr(handoff,'receipt_path') else root/name
        raw=bounded(path);total+=len(raw);require(total<=4*c.MIB,'P1_PREDECESSOR_METADATA_TOTAL')
        documents[name]=raw
    actual=next(v for v in actuals if v['Id']==handoff.CONTAINER_ID)
    return documents,handoff.validate(documents,actual)


def users():
    values={}
    for name,uid in (('bobby',1000),('thanhvuong',1001)):
        entry=pwd.getpwnam(name);groups=sorted(set(os.getgrouplist(name,entry.pw_gid)))
        require(entry.pw_uid==entry.pw_gid==uid and entry.pw_dir=='/home/'+name
            and (name!='thanhvuong' or 996 in groups),'P1_EXISTING_EXACT_LINUX_IDENTITIES')
        values[name]=dict(uid=uid,gid=uid,groups=groups)
    return values


def admission(*,context=None):
    c=globals()['c'].settings(context)
    require(monitor_health(c.old.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
        'P1_FRESH_OPERATIONAL_MONITOR')
    mount=json.loads(subprocess.check_output(['sudo','-n','/usr/bin/python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],timeout=20))
    require(mount['status']=='ACTIVE_BINDINGS_VERIFIED','P1_ACTIVE_EXACT_VOLUME_BINDINGS')
    return dict(mount=mount,floors=c.old.host_admission(bulk=c.RUN.parents[1],local=c.old.RUNTIME/'logs',headroom=False))


def qualify_preparation(preparation,*,own,observed,measured,context):
    """Pure checks of separately collected facts, not actual-kernel attestation."""
    c=globals()['c'].settings(context)
    expected={'cpu.max':'200000 100000','memory.max':str(c.GIB),
        'memory.swap.max':'0','pids.max':'128'}
    require(context=='DR3' and preparation['cgroup']==str(own)
        and preparation['enforced']==observed==expected
        and preparation['applied_before_heavy_imports'] is True
        and type(measured['process_tree_cpu_seconds']) in (int,float)
        and math.isfinite(measured['process_tree_cpu_seconds'])
        and 0<=measured['process_tree_cpu_seconds']<c.PREP_CPU
        and type(measured['process_io']['rchar']) is int
        and 0<=measured['process_io']['rchar']<=c.PREP_READ,
        'P1_ACTUAL_DR3_PREPARATION_COST_PROFILE')
    return dict(preparation,measured_before_controller=measured)


def run(*,context=None,started_epoch=None,preparation=None):
    c=globals()['c'].settings(context)
    package=globals()['package']
    if context=='DR3':
        from tools.okx_overnight import dr3_release_package as package
    require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==c.old.REPO
        and os.environ.get(c.APPROVAL_ENV)=='approved','P1_EXACT_OWNER_PROJECT_AND_ORDERED_APPROVAL')
    if context=='DR3':
        require(type(started_epoch) in (int,float) and math.isfinite(started_epoch)
            and 0<started_epoch<=time.time() and preparation is not None,
            'P1_DR3_BOUNDED_PREPARATION_ENTRY_REQUIRED')
    normal_slot();actuals,holders=actual_holders(context=context)
    require(holders_quiescent(holders),'P1_WAIT_WITHOUT_START_OR_CLOCK')
    documents,ready=predecessor(actuals,context=context)
    require(not c.RUN.exists() and not c.physical(c.RUN).exists(),'P1_ONE_ACTIVATION_NO_AUTOMATIC_RETRY')
    previous_raw=bounded(MANIFEST.resolve(),4*c.MIB);admitted=admission(context=context);identities=users()
    source_zip,source_pins=package.source_bundle(c.old.REPO,extra_roots=c.SOURCE_ROOTS)
    if context=='DR3':
        source_pins['committed_source']=package.committed_source(c.old.REPO,source_zip,
            source_pins['source_sha256'])
    packet_raw=bounded(c.SOURCE_PACKET,64*1024)
    c.source_packet(json.loads(packet_raw),bundle_sha256=source_pins['source_zip_sha256'],
        members=len(source_pins['source_sha256']),readers=len(source_pins['reader_sha256']),
        manifest_sha256=hashlib.sha256(previous_raw).hexdigest())
    versioned=next(d['reader_artifact_reference'] for d in json.loads(previous_raw)['datasets']
        if d['dataset_id']=='okx_ohlcv_1m_v1')
    package.published_reader(json.loads(previous_raw),versioned)
    phase=c.activate(ready,actuals,now=started_epoch if context=='DR3' else time.time(),
        manifest_sha256=hashlib.sha256(previous_raw).hexdigest())
    c.validate_activation(phase,now=time.time())
    own=meter.own_cgroup();require(own.name.startswith('primus-build-') and own.name.endswith('.scope'),
        'P1_ORDINARY_OWN_BUILD_SCOPE')
    if context=='DR3':
        expected={'cpu.max':'200000 100000','memory.max':str(c.GIB),
            'memory.swap.max':'0','pids.max':'128'}
        observed={key:(own/key).read_text().strip() for key in expected}
        measured=meter.process_measurement()
        phase['preparation_profile']=qualify_preparation(preparation,own=own,observed=observed,
            measured=measured,context=context)
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',own.name,
        'CPUQuota=25%','MemoryHigh=192M','MemoryMax=256M','MemorySwapMax=0','TasksMax=64'],
        check=True,timeout=20,capture_output=True)
    for argv in n03_contract.slice_commands(execution_profile=c.PROFILE):
        subprocess.run(argv,check=True,timeout=20,capture_output=True)
    if context=='DR3':
        expected={'cpu.max':'25000 100000','memory.max':str(256*c.MIB),
            'memory.swap.max':'0','pids.max':'64'}
        require({key:(own/key).read_text().strip() for key in expected}==expected,
            'P1_ACTUAL_DR3_LIGHTWEIGHT_CONTROLLER')
        phase['controller_profile']=dict(cgroup=str(own),enforced=expected,applied_before_worker=True)
        resource.setrlimit(resource.RLIMIT_CPU,(c.PREP_CPU+c.CONTROLLER_CPU,c.PREP_CPU+c.CONTROLLER_CPU+60))
    cg=Path('/sys/fs/cgroup'+c.PHASE_CGROUP)
    require(dict(line.split() for line in (cg/'cgroup.events').read_text().splitlines())['populated']=='0',
        'P1_NEW_PHASE_SLICE_MUST_BE_EMPTY')
    require(int((cg.parent/'memory.current').read_text())+2*c.GIB<=8*c.GIB,'P1_SHARED_PARENT_HEADROOM')
    reg=dict(phase=c.PHASE,activation=phase,activation_sha256=hashlib.sha256(encoded(phase)).hexdigest(),
        physical_run=str(c.physical(c.RUN)),registered_epoch=time.time(),**source_pins,
        manifest_sha256=phase['manifest_sha256'],predecessor_receipt_sha256=ready['receipt_sha256'],
        actuals_sha256=hashlib.sha256(encoded(actuals)).hexdigest(),reader_artifact_reference=versioned,
        source_packet_sha256=hashlib.sha256(packet_raw).hexdigest(),
        codec_versions=package.CONSUMER_CODECS,users=identities,clock_domain=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
        policy_sha256=sha('/etc/primus-hmd-volume/policy.json'),identity_sha256=sha(c.IDENTITY),
        host_netns=os.readlink('/proc/self/ns/net'),phase_cgroup_identity=[cg.stat().st_dev,cg.stat().st_ino],
        phase_cpu_start_seconds=int(dict(line.split() for line in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6,
        normal_build_slot=normal_slot(),admission=admitted,consumer_released=False,network_requests=0,raw_deleted=0)
    worker.phase_facts(reg,context=context)
    source_prefix=c.physical(c.PREDECESSOR_RUN)/'out/shadow'/package.PREFIX
    public=c.PHYSICAL/'storage'/package.PREFIX
    require(not public.exists() and source_prefix.stat().st_dev==public.parents[2].stat().st_dev,
        'P1_UNPUBLISHED_SAME_VOLUME_SNAPSHOT')
    cpu_started=process_cpu();logical=0;last=-1.;latest={};published=False
    expected=reg['manifest_sha256'];run_path=c.physical(c.RUN);failure=None
    with ExitStack() as stack:
        for path in (c.old.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES):
            handle=stack.enter_context(path.open('r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        require(sha(MANIFEST)==expected and holders_quiescent(actual_holders(context=context)[1]),
            'P1_FRESH_PINS_AND_BOTH_QUIESCENT_AFTER_LEASES')
        run_path.mkdir(parents=True,mode=0o750)
        require(run_path.samefile(c.RUN),'P1_PHYSICAL_AND_LOGICAL_RUN_ALIAS_IDENTITY')
        (run_path/'out').mkdir();(run_path/'out/_tmp').mkdir()
        source=run_path/'source';source.mkdir();(run_path/'predecessor').mkdir()
        exclusive.exclusive_json(run_path/'activation.json',phase)
        exclusive.exclusive_json(run_path/'actual-predecessors.json',actuals)
        exclusive.exclusive_bytes(run_path/'source.zip',source_zip)
        exclusive.exclusive_bytes(run_path/'source-packet.json',packet_raw)
        with zipfile.ZipFile(io.BytesIO(source_zip)) as archive:
            for name in archive.namelist():
                target=source/name;target.parent.mkdir(parents=True,exist_ok=True,mode=0o750)
                exclusive.exclusive_bytes(target,archive.read(name))
        for name,raw in documents.items():
            target=run_path/'predecessor'/name;target.parent.mkdir(parents=True,exist_ok=True,mode=0o750)
            exclusive.exclusive_bytes(target,raw)
        exclusive.exclusive_json(run_path/'registration.json',reg)
        def guard(force=False):
            nonlocal last,latest
            if not force and time.monotonic()-last<10:return
            normal_slot()
            last=time.monotonic();facts=worker.phase_facts(reg,context=context)
            cpu=process_cpu()-cpu_started
            allocated=worker.allocation(run_path,public=public,source_prefix=source_prefix)
            latest=c.controller_resources(reg,now=time.time(),phase_cpu=facts['cpu_seconds'],controller_cpu=cpu,
                rchar=meter.process_io()['rchar'],logical=logical,output=allocated['output_bytes'],temp=allocated['temp_bytes'])
            require(sha(MANIFEST)==expected and users()==reg['users']
                and sha(run_path/'source-packet.json')==reg['source_packet_sha256']
                and sha(c.IDENTITY)==reg['identity_sha256']
                and sha('/etc/primus-hmd-volume/policy.json')==reg['policy_sha256']
                and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['clock_domain'],
                'P1_CONTROLLER_CANONICAL_USER_MOUNT_POLICY_BOOT_PINS')
            require(monitor_health(c.old.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
                'P1_FRESH_MONITOR_DURING_RELEASE')
            c.old.host_admission(bulk=run_path,local=c.old.RUNTIME/'logs',headroom=False)
            atomic_json(run_path/'progress.json',dict(status='P1_ACTIVE_NOT_RELEASE_COMPLETE',charged=latest,updated_epoch=time.time()))
        def charge(amount):
            nonlocal logical
            require(type(amount) is int and amount>=0,'P1_FINITE_HOST_LOGICAL_READ');logical+=amount;guard()
        def owned(argv,name):
            require(name.startswith(c.NAME) and name in {c.NAME+'package',
                *[c.NAME+mode+'-'+user for mode in ('acl','endpoint') for user in ('bobby','thanhvuong')]},
                'P1_ONLY_OWN_EXACT_FINITE_UNITS')
            out=run_path/(name+'-stdout.log');err=run_path/(name+'-stderr.log')
            exclusive.exclusive_json(run_path/(name+'-start.json'),dict(argv=argv,started_epoch=time.time(),automatic_retry=False))
            with out.open('xb') as stdout,err.open('xb') as stderr:
                process=subprocess.Popen(argv,stdout=stdout,stderr=stderr,stdin=subprocess.DEVNULL)
                try:
                    while process.poll() is None:
                        guard();require(out.stat().st_size<=2*c.MIB and err.stat().st_size<=2*c.MIB,'P1_OWNED_LOG_CAP')
                        time.sleep(.5)
                    require(process.returncode==0,'P1_ACTUAL_WAITED_UNIT_NONZERO_RETAIN')
                finally:
                    if process.poll() is None:
                        atomic_json(run_path/'controller-stop.json',dict(stop=True,unit=name,automatic_retry=False))
                        subprocess.run(['sudo','-n','systemctl','stop',name+'.service'],timeout=20,capture_output=True)
                        try:process.wait(timeout=5)
                        except subprocess.TimeoutExpired:process.terminate();process.wait(timeout=5)
            guard(True)
            return bounded(out,2*c.MIB) if out.stat().st_size else b''
        try:
            guard(True);owned(c.package_argv(reg,source),c.NAME+'package')
            prepared_raw=bounded(run_path/'out/prepared.json');prepared=json.loads(prepared_raw)
            require(prepared['status']==c.PRIVATE_STATUS
                and prepared['predecessor_receipt_sha256']==ready['receipt_sha256']
                and prepared['actual_security']['status']=='ACTUAL_PRIVATE_PACKAGE_SECURITY_PASS_NOT_PUBLICATION'
                and prepared['fixtures']['consumer_dependency_contract_matched'] is True,
                'P1_ACTUAL_PRIVATE_PACKAGE_NOT_SOURCE_TESTS')
            verified=n03_worker.verify_and_acl(run_path/'out/work/shadow'/package.PREFIX,
                ready['candidate'],guard=guard,charge=charge)
            exclusive.exclusive_json(run_path/'post-acl-verification.json',verified)
            lock=stack.enter_context((c.old.RUNTIME/'state/locks/manifest__storage_release.lock').open('a+'))
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);guard(True)
            parent=c.PHYSICAL/'storage/crypto/okx'
            for name in ('nonbook_history','version=v1'):
                parent=parent/name
                if not parent.exists():parent.mkdir(mode=0o750)
                acl.grant_read(parent,guard=guard)
            require(parent==public.parent and not public.exists(),'P1_EXACT_NEW_PUBLIC_PREFIX')
            os.rename(run_path/'out/work/shadow'/package.PREFIX,public);sync_dir(parent)
            probes={};probe_source=(source/'tools/okx_overnight/n03_probe.py').read_bytes()
            def native(mode,user):
                guard(True)
                require(time.time()+180<phase['deadline_epoch'],'P1_NATIVE_FINALIZATION_TIME')
                logical_public=c.old.RUNTIME/'storage'/package.PREFIX
                params=dict(mode=mode,username=user,uid=reg['users'][user]['uid'],deadline_epoch=phase['deadline_epoch'],
                    artifact=str(c.old.RUNTIME/'storage'/prepared['wheel']['path']),artifact_sha256=prepared['wheel']['sha256'],
                    snapshot_sha256=prepared['snapshot_reference']['sha256'],
                    public_files=[str(logical_public/name) for name in (Path(prepared['wheel']['path']).name,
                        'release.json','index.sqlite','part-00000001.parquet','qualification.json','snapshots.jsonl')]+[str(MANIFEST)],
                    public_directories=[str(c.old.RUNTIME/'storage'),str(MANIFEST.parent),str(logical_public)],
                    cases=prepared['cases'] if mode=='endpoint' else [])
                name=c.NAME+mode+'-'+user
                argv=n03_contract.native_probe_argv(params,probe_source,source_sha256=reg['source_sha256']['tools/okx_overnight/n03_probe.py'],
                    attempt='p1',gid=reg['users'][user]['gid'],groups=reg['users'][user]['groups'],wall_seconds=120,
                    execution_profile=c.PROFILE)
                raw=owned(argv,name);report=json.loads(raw.splitlines()[-1])
                request=dict(params=params,user=reg['users'][user],unit=name)
                receipt=dict(registration_sha256=sha(run_path/'registration.json'),request_sha256=hashlib.sha256(encoded(request)).hexdigest(),
                    unit=name,returncode=0,probe=report)
                n03_worker.probe_report(receipt,request,registration_sha256=sha(run_path/'registration.json'),execution_profile=c.PROFILE)
                exclusive.exclusive_json(run_path/(name+'-receipt.json'),receipt);return report
            for user in ('bobby','thanhvuong'):probes['acl-'+user]=native('acl',user)
            require(holders_quiescent(actual_holders(context=context)[1]),'P1_BOTH_PIN_HOLDERS_STILL_TERMINAL_BEFORE_CAS')
            proposed=json.loads(bounded(run_path/'out/work/proposed-manifest.json',4*c.MIB))
            before=json.loads(bounded(MANIFEST.resolve(),4*c.MIB))
            target=package.projection.additive_manifest(before,snapshot_reference=prepared['snapshot_reference'],
                catalogue_reference=prepared['catalogue_reference'],wheel=prepared['wheel'],stamp=proposed['updated_at'])
            require(proposed==target and sha(MANIFEST)==reg['manifest_sha256'],'P1_EXACT_ONE_DATASET_CAS_NO_OLD_ENTRY_CHANGE')
            guard(True);write_release_manifest(c.old.RUNTIME/'storage',proposed);published=True
            expected=sha(MANIFEST)
            require(expected==prepared['proposed_manifest_sha256'],'P1_EXACT_NEW_MANIFEST_READBACK')
            exclusive.exclusive_json(run_path/'publication.json',dict(status='PUBLISHED_PENDING_ENDPOINT_SMOKE',
                previous_manifest_sha256=reg['manifest_sha256'],manifest_sha256=expected,consumer_released=False))
            for user in ('bobby','thanhvuong'):probes['endpoint-'+user]=native('endpoint',user)
            guard(True)
            exclusive.exclusive_json(run_path/'completion.json',dict(status=c.COMPLETE_STATUS,
                manifest_sha256=expected,previous_manifest_sha256=reg['manifest_sha256'],probes=probes,
                snapshot_reference=prepared['snapshot_reference'],reader_artifact=prepared['wheel'],
                charged=latest,consumer_released=True,source_proof_verified=True,
                network_requests=0,raw_deleted=0,prior_budgets_reset=False,user_environments_changed=False))
        except BaseException as exc:
            actual_manifest=sha(MANIFEST)
            failure=dict(status='P1_STOPPED_RETAINED_NO_RETRY_OR_ROLLBACK',reason=str(exc)[:300],
                error_type=type(exc).__name__,manifest_changed=actual_manifest!=reg['manifest_sha256'],
                publication_returned=published,manifest_sha256=actual_manifest,
                charged=latest,raw_deleted=0,prior_budgets_reset=False)
            exclusive.exclusive_json(run_path/'failure.json',failure);raise


def main(*,context=None,started_epoch=None,preparation=None):
    parser=argparse.ArgumentParser(description=__doc__);group=parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--check',action='store_true');group.add_argument('--run-approved',action='store_true')
    args=parser.parse_args()
    if args.check:
        actuals,holders=actual_holders(context=context)
        if not holders_quiescent(holders):
            print(json.dumps(dict(holders,publication_status='WAIT_BOTH_FROZEN_PIN_HOLDERS',
                worker_started=False,manifest_changed=False)));return
        _,ready=predecessor(actuals,context=context)
        print(json.dumps(dict(status=ready['status'],worker_started=False,manifest_changed=False,
            payload_reads=0,metadata_only=True)));return
    run(context=context,started_epoch=started_epoch,preparation=preparation)


if __name__=='__main__':main()

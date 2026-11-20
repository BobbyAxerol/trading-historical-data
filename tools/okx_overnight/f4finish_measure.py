"""ONE offline read-only FINISH measurement using the winning frozen ZIP.

No container, GET, public placement/CAS, environment mutation or timer. The
outer process holds primus-build throughout a separately bounded host unit.
All generated control changes are PRIVATE MODELS, not source acceptance.
"""
import hashlib
from contextlib import closing
import json
import os
from pathlib import Path
import resource
import signal
import sqlite3
import subprocess
import sys
import time

from tools.okx_overnight import f4r_context as context,f4finish_authority as authority
from tools.okx_overnight import f4_production18 as packet
from tools.okx_overnight.authority import exclusive_json,exclusive_bytes

MIB,GIB=1024**2,1024**3
ROOT=context.CONTROL/'f4finish-20261119-v1'
FOLDER=ROOT/'whole-mode-measurement'
UNIT='primus-hmd-okx-f4finish-measure-20261119'
SELECTED=context.context()
if SELECTED and SELECTED['name'] in context.COMPLETE_CONTEXTS:
    authority=context.authority_module(SELECTED['name'])
    ROOT=packet.ROOT;FOLDER=ROOT/'whole-mode-measurement'
    UNIT='primus-hmd-okx-f4complete-measure-20261119'
CORRECTED=bool(SELECTED and SELECTED['name'] in
    (context.COMPLETE_M_NAME,context.COMPLETE_M2_NAME,context.COMPLETE_M3_NAME))
if CORRECTED:
    FOLDER=ROOT/'whole-mode-measurement-m1'
    UNIT='primus-hmd-okx-f4complete-measure-m1-20261119'
MANAGER_CORRECTED=bool(SELECTED and SELECTED['name'] in (context.COMPLETE_M3_NAME,*context.SPLIT_CONTEXTS))
if MANAGER_CORRECTED:
    m4=SELECTED['name'] in context.M4_CONTEXTS
    FOLDER=ROOT/('whole-mode-measurement-m4' if m4 else 'whole-mode-measurement-m2')
    UNIT='primus-hmd-okx-f4complete-measure-'+('m4' if m4 else 'm2')+'-20261119'
    if SELECTED['name'] in context.M5_CONTEXTS:
        FOLDER=ROOT/'whole-mode-measurement-m5'
        UNIT='primus-hmd-okx-f4complete-measure-m5-20261119'
    if SELECTED['name'] in context.NOW_CONTEXTS:
        suffix='now-corrected' if SELECTED['name']==context.NOW_CORRECTED_NAME else 'now'
        if SELECTED['name'] in context.JOURNAL_CONTEXTS:
            suffix='journal-corrected' if SELECTED['name']==context.JOURNAL_CORRECTED_NAME else 'journal'
        FOLDER=ROOT/('whole-mode-measurement-'+suffix)
        UNIT='primus-hmd-okx-f4complete-measure-'+suffix+'-20261119'


def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(path,cap=4*MIB):return packet.read(path,cap)
def doc(path):return json.loads(read(path))
def call(argv):return subprocess.check_output(argv,timeout=25)


def measurement_limits(name):
    if name in (context.COMPLETE_M2_NAME,context.COMPLETE_M3_NAME,*context.SPLIT_CONTEXTS):return (150,8*GIB,192*MIB)
    if name==context.COMPLETE_M_NAME:return (400,12*GIB,192*MIB)
    return (400,15*GIB,64*MIB)


def run():
    if SELECTED and SELECTED['name'] in context.UNIVERSE_CONTEXTS:
        from tools.okx_overnight import f4full_measure
        f4full_measure.run('finite')
        f4full_measure.run('ongoing')
        return 0
    from tools.okx_overnight.n02_tests import normal_slot
    from tools.okx_overnight import f4_production18_control as control
    normal_slot();resource.setrlimit(resource.RLIMIT_CPU,(55,60));packet.authority()
    from tools.okx_overnight.f4finish_preflight import require_possible
    require_possible(policy=authority)
    selected=context.context()
    assert selected['name'] in context.FULL_CONTEXTS
    if selected['name'] in context.COMPLETE_CONTEXTS:
        assert time.time()<authority.PREP_END-930,'F4COMPLETE_FULL_MEASUREMENT_INSIDE_ORIGINAL_PREP'
    config=control.qualified_source();source=ROOT/selected['native_pair'][0]/'source.zip'
    preflight=None
    if CORRECTED:
        from tools.okx_overnight.f4complete_measurement_budget import preflight,preflight_m2,preflight_m3
        screen=(preflight_m3 if MANAGER_CORRECTED else
            preflight_m2 if selected['name']==context.COMPLETE_M2_NAME else preflight)
        preflight=screen(ROOT,packet.activation.PHYSICAL/'storage')
    assert not FOLDER.exists() and sha(read(source))==config['source_zip_sha256']
    assert call(['sudo','-n','systemctl','show',UNIT+'.service','-pLoadState']).strip()==b'LoadState=not-found'
    assert sha(read(packet.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==authority.MANIFEST
    FOLDER.mkdir(mode=0o700)
    cpu_cap,read_cap,output_cap=measurement_limits(selected['name'])
    params=dict(source=str(source),source_zip_sha256=config['source_zip_sha256'],
        context=selected['name'],native_pair=list(selected['native_pair']),
        test_ids_sha256=config['params']['expected_test_ids_sha256'],
        cpu_cap_seconds=cpu_cap,read_decode_cap_bytes=read_cap,output_cap_bytes=output_cap,preflight=preflight)
    exclusive_json(FOLDER/'intent.json',params)
    bootstrap=('import hashlib,os,sys;from pathlib import Path;'
        f'os.environ[{context.KEY!r}]={selected["name"]!r};'
        f'p=Path({str(source)!r});assert hashlib.sha256(p.read_bytes()).hexdigest()=={params["source_zip_sha256"]!r};'
        'sys.path.insert(0,str(p));'
        'from tools.okx_overnight.f4finish_measure import inside;'
        f'sys.exit(inside({params!r}))')
    argv=['sudo','-n','systemd-run','--unit='+UNIT,'--wait','--pipe','--service-type=exec',
        '--uid=bobby','--gid=bobby','--property=Slice=primus-build.slice','--property=CPUQuota=100%',
        '--property=MemoryMax='+str(2*GIB),'--property=MemorySwapMax=0','--property=TasksMax=128',
        '--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=',
        '--property=Restart=no','--property=RuntimeMaxSec=900','--property=UMask=0077',
        '--property=BindReadOnlyPaths='+str(source)+' '+str(packet.activation.PHYSICAL/'storage'),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1',
        '--setenv=OPENBLAS_NUM_THREADS=1','--setenv=TMPDIR='+str(FOLDER),
        '/home/bobby/pool_alpha/.venv-hmd-reader/bin/python','-I','-B','-c',bootstrap]
    if MANAGER_CORRECTED:
        argv.remove('--wait');argv.remove('--pipe')
        argv[4:4]=['--remain-after-exit','--property=CPUAccounting=yes']
    exclusive_json(FOLDER/'launch-intent.json',dict(command=argv,provider_requests=0,extra_containers=0))
    result=subprocess.run(argv,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=930)
    assert len(result.stdout)<=4*MIB
    exclusive_bytes(FOLDER/'unit-output.log',result.stdout)
    if MANAGER_CORRECTED:
        from tools.okx_overnight import f4_measure_manager as manager
        assert result.returncode==0
        facts=manager.wait_collect(UNIT,FOLDER,memory=2*GIB,wall=900)
        report=doc(FOLDER/'result.json')
        assert report['status']=='PASS_QUALIFICATION_COST_NOT_COMMISSIONING'
        assert report['source_zip_sha256']==params['source_zip_sha256']
        exclusive_json(FOLDER/'terminal.json',dict(status='PASS',actual_unit=facts,
            result_sha256=sha(read(FOLDER/'result.json')),source_zip_sha256=params['source_zip_sha256'],
            manager_collected_sha256=sha(read(FOLDER/'manager-collected.json')),
            provider_requests=0,updater_commissioned=False))
        manager.release(UNIT,FOLDER,facts)
        normal_slot();print(json.dumps(report,sort_keys=True));return 0
    raw=call(['sudo','-n','systemctl','show',UNIT+'.service','-pMainPID','-pResult','-pExecMainStatus',
        '-pNRestarts','-pCPUUsageNSec','-pMemoryPeak','-pMemoryMax','-pMemorySwapMax',
        '-pCPUQuotaPerSecUSec','-pPrivateNetwork','-pNoNewPrivileges','-pCapabilityBoundingSet'])
    exclusive_bytes(FOLDER/'actual-unit.txt',raw)
    facts=dict(line.split('=',1) for line in raw.decode().splitlines())
    assert result.returncode==0 and facts['MainPID']=='0' and facts['Result']=='success'
    assert facts['ExecMainStatus']==facts['NRestarts']=='0'
    assert facts['MemoryMax']==str(2*GIB) and facts['MemorySwapMax']=='0'
    assert facts['CPUQuotaPerSecUSec']=='1s' and facts['PrivateNetwork']=='yes'
    assert facts['NoNewPrivileges']=='yes' and facts['CapabilityBoundingSet']==''
    report=doc(FOLDER/'result.json')
    assert report['status']=='PASS_QUALIFICATION_COST_NOT_COMMISSIONING'
    assert report['source_zip_sha256']==params['source_zip_sha256']
    exclusive_json(FOLDER/'terminal.json',dict(status='PASS',actual_unit=facts,
        result_sha256=sha(read(FOLDER/'result.json')),source_zip_sha256=params['source_zip_sha256'],
        provider_requests=0,updater_commissioned=False))
    normal_slot();print(json.dumps(report,sort_keys=True));return 0


def inside(params):
    """Actual unit/old-data IO plus explicitly modeled ranking frontier."""
    from types import SimpleNamespace
    from collectors.okx.venue_bars import DAY,Instrument
    from tools.okx_overnight.a1_meter import own_cgroup,process_io,allocation
    from tools.okx_overnight import f_finish_f4_cycle as cycle,f4rm_rotation as rotation
    from tools.okx_overnight import f_finish_f4_public as public,f4_daily_rotation as ranking
    from tools.okx_overnight import n03_shadow as original,f4_production18_costs as costing
    from tools.okx_overnight import f_finish_f4_index as index
    from tools.okx_overnight import f_finish_f4_consumer as consumer
    from loaders.okx_venue import DAILY_ID
    cpu_cap,expected_read,expected_output=measurement_limits(params['context'])
    assert params['cpu_cap_seconds']==cpu_cap
    resource.setrlimit(resource.RLIMIT_CORE,(0,0));resource.setrlimit(resource.RLIMIT_CPU,(cpu_cap-1,cpu_cap))
    signal.alarm(880)
    source=Path(params['source']);assert __file__.startswith(str(source)+'/')
    assert sha(read(source))==params['source_zip_sha256']
    end=min(authority.DEADLINE,getattr(authority,'PREP_END',authority.DEADLINE))
    assert os.getuid()==os.geteuid()==1000 and time.time()<end-900
    cg=own_cgroup()
    assert (cg/'cpu.max').read_text().strip()=='100000 100000'
    assert (cg/'memory.max').read_text().strip()==str(2*GIB)
    assert (cg/'memory.swap.max').read_text().strip()=='0'
    assert [v.split(':')[0].strip() for v in Path('/proc/self/net/dev').read_text().splitlines()[2:]]==['lo']
    assert bool(os.statvfs(packet.activation.PHYSICAL/'storage').f_flag&os.ST_RDONLY)
    if MANAGER_CORRECTED:
        from tools.okx_overnight.f4_measure_manager import kernel
        exclusive_json(FOLDER/'kernel-start.json',kernel())
    started=time.monotonic();initial_read=process_io()['rchar'];logical=decode=0;last=0
    phases={};active_phase='bootstrap';storage=packet.activation.PHYSICAL/'storage'
    read_cap=params['read_decode_cap_bytes'];output_cap=params['output_cap_bytes']
    assert (read_cap,output_cap)==(expected_read,expected_output)
    def usage():
        cpu=resource.getrusage(resource.RUSAGE_SELF)
        return dict(cpu_seconds=cpu.ru_utime+cpu.ru_stime,
            read_decode_bytes=max(logical,process_io()['rchar']-initial_read)+decode+128*MIB,
            wall_seconds=time.monotonic()-started)
    def guard(force=False):
        nonlocal last
        if not force and time.monotonic()-last<.05:return
        measured=usage()
        assert measured['cpu_seconds']<cpu_cap-5 and measured['read_decode_bytes']<read_cap
        assert measured['wall_seconds']<860 and time.time()<end-60
        assert dict(line.split() for line in (cg/'memory.events').read_text().splitlines())['oom_kill']=='0'
        assert allocation(FOLDER)['output_bytes']<output_cap-MIB
        if CORRECTED:
            assert allocation(ROOT)['output_bytes']+32*MIB<authority.PREP['output_bytes']
            for journal in FOLDER.rglob('*-journal'):
                assert journal.stat().st_size<=32*MIB,'F4COMPLETE_M_PRIVATE_JOURNAL_CAP'
        last=time.monotonic()
    def charge(kind,size):
        nonlocal logical,decode
        assert type(size) is int and size>=0
        if kind=='read_bytes':logical+=size
        elif kind=='decode_bytes':decode+=size
        else:assert kind=='output_bytes' # retained allocation is independently bounded
        guard()
    def timed(name,function):
        nonlocal active_phase
        active_phase=name
        before=usage();result=function();after=usage()
        phases[name]={k:after[k]-before[k] for k in before}
        exclusive_json(FOLDER/(name+'.json'),result)
        print('F4FINISH_MEASURE_PROGRESS '+name,flush=True);return result
    failure=None
    try:
        guard(True)
        # Authenticate the old complete inventory, then rehash EVERY physical
        # file. Retained exact-inode shadow is reused, not a cached hash or a
        # second lake. Original publisher/index bounds are NOT lowered here.
        from tools.okx_overnight.f4r_authority import OLD_MANIFEST
        proofs=costing.Proofs();costing._old(proofs,OLD_MANIFEST)
        old=packet.activation.RUN/'f4-whole-old-shadow-final-20261118-v1'
        def all_hashes():
            inv=old/'whole-old-shadow/inventory.sqlite';old_report=doc(old/'shadow-result.json')['payload']
            count=size=0;digest=hashlib.sha256()
            with sqlite3.connect(inv.as_uri()+'?mode=ro&immutable=1',uri=True) as db:
                db.execute('PRAGMA query_only=ON');db.execute('PRAGMA cache_size=-2048')
                db.set_progress_handler(lambda:(guard(),0)[1],10000)
                for name,origin,relative,pin,length,role in db.execute('SELECT * FROM files ORDER BY public'):
                    assert origin=='canonical' and name==relative and count<200000
                    path,before=original.physical(storage,relative,length=length,maximum=256*MIB)
                    retained=(old/'whole-old-shadow/shadow'/relative).stat()
                    assert (retained.st_dev,retained.st_ino,retained.st_size,retained.st_mtime_ns)==(
                        before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns)
                    original.content(path,pin,before=before,guard=guard,charge=lambda n:charge('read_bytes',n))
                    count+=1;size+=length
                    digest.update(json.dumps([name,pin,length,role],separators=(',',':')).encode()+b'\n')
            assert count==old_report['inventory_files'] and size==old_report['staged']['referenced_bytes']
            assert digest.hexdigest()==old_report['staged']['inventory_sha256']
            return dict(files=count,referenced_bytes=size,full_physical_sha_checked=True,
                prior_exact_inode_shadow_reused=True,new_links=0,new_copies=0)
        timed('full_old_publication_hash',all_hashes)
        for mode in ('venue','eth-rest'):
            def plan_for(mode=mode):
                plan,proof,_,_=cycle.freeze(storage,now_ms=int(time.time()*1000),guard=guard,charge=charge,
                    emit=lambda value:None,manifest_sha256=authority.MANIFEST,ongoing_mode=mode,
                    rotation_state=rotation.empty())
                return dict(plan=plan,proof=proof,provider_requests=0)
            timed(mode+'-bounded-plan',plan_for)
        def daily():
            entries,_=cycle.readiness.release_manifest(storage,guard=guard,charge=charge,
                manifest_sha256=authority.MANIFEST)
            ref=entries[DAILY_ID]['release_index_reference'];descriptor=doc(storage/ref['path'])
            prefix='crypto/okx/ohlcv/dataset='+DAILY_ID+'/snapshot=FINISH-OFFLINE-MODEL'
            with closing(index.TailIndex(storage,FOLDER,dataset_id=DAILY_ID,snapshot_sha256=ref['sha256'],
                    index=descriptor['index'],prefix=prefix,guard=guard,charge=charge,rotating_daily=True)) as candidate:
                with public.CycleReaders(storage,manifest_sha256=authority.MANIFEST,guard=guard,charge=charge) as readers:
                    _,actual=candidate._rotation.complete(candidate,readers,now_ms=int(time.time()*1000))
                    # Explicit old, accepted, complete day used ONLY to exercise
                    # the same finalizer's full OLD SDK path. Canonical index,
                    # source rows and its real frontier are never changed.
                    day=candidate._rotation.day-DAY
                    assert candidate.db.execute('SELECT COUNT(*) FROM universe WHERE effective_from_ms=?',(day,)).fetchone()[0]>0
                    candidate.db.execute('DELETE FROM universe WHERE effective_from_ms>?',(day,))
                    modeled=ranking.DailyRotation(candidate.db,guard=guard,charge=charge)
                    membership,report=modeled.complete(candidate,readers,now_ms=int(time.time()*1000))
                    assert membership is not None and report['status']=='F4_PRIVATE_COMPLETE_ROTATED_DAY_NOT_RELEASE'
                    return dict(actual_current_frontier=actual,modeled_prior_frontier=report,
                        modeled_frontier_is_not_provider_acceptance=True,original_native_sdk_used=True,
                        canonical_index_changed=False,provider_requests=0)
        timed('daily-complete-finalizer',daily)
        # The archive protocol remains explicitly no-work. There is no
        # certificate before canary; root/installed guards are priced, not
        # invented as an actual commissioned idle worker in this measurement.
        timed('archive-idle-source',lambda:dict(mode='eth-archive',provider_requests=0,
            source_plan=dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=[],core_windows=[],
                native_windows=[],catalogue=[],spreads=[]),actual_root_certificate_not_yet_issued=True,
            archive_capture_performed=False,updater_commissioned=False))
    except Exception as exc:
        from tools.okx_overnight.f4complete_measurement_budget import safe_failure
        failure=safe_failure(exc,active_phase)
    try:
        assert sha(read(storage/'_primus_metadata/release_manifest.json'))==authority.MANIFEST
        guard(True)
    except Exception as exc:
        from tools.okx_overnight.f4complete_measurement_budget import safe_failure
        if failure is None:failure=safe_failure(exc,'final-integrity-and-cap')
    report=dict(schema='HMD_F4FINISH_OFFLINE_WHOLE_MODE_MEASUREMENT_V1',
        status='PASS_QUALIFICATION_COST_NOT_COMMISSIONING' if failure is None else 'STOP_RETAINED',
        failure=failure,last_phase=active_phase,source_zip_sha256=params['source_zip_sha256'],
        expected_test_ids_sha256=params['test_ids_sha256'],manifest_sha256=authority.MANIFEST,
        phases=phases,measured=usage(),peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        actual_unit_cgroup=str(cg),retained_output=allocation(FOLDER),
        provider_requests=0,public_placement=False,manifest_changed=False,updater_commissioned=False)
    if MANAGER_CORRECTED:exclusive_json(FOLDER/'kernel-end.json',kernel())
    exclusive_json(FOLDER/'result.json',report);return int(failure is not None)


if __name__=='__main__':sys.exit(run())

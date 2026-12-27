"""Matching frozen-source Docker density qualification, never commissioning.

Finite is FULL, ongoing is explicitly bounded. Neither can stand in for the
other. Same fixed OLD phase caps; no GET, canonical write or accepted payload.
"""
from contextlib import closing
from decimal import Decimal
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import re
import signal
import sqlite3
import subprocess
import sys
import time
from tools.okx_overnight import f4full_authority as a, f4r_context as c
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json

if c.context() and c.context()['name'] in (*c.GAP_CONTEXTS,*c.QUALIFICATION_CONTEXTS):
    a=c.authority_module(c.context()['name'])

MIB,GIB=1024**2,1024**3
PROFILES={'finite':2*GIB,'ongoing':GIB}


def measurement_limits(profile,*,context_name=None):
    assert profile in PROFILES
    if context_name is not None:
        assert c.selected(context_name)
        if context_name in c.SINGLE_CONTEXTS:
            from tools.okx_overnight.f4union_authority import MATCHING
            value=dict(MATCHING[profile]);value['wall']=870 if profile=='finite' else 1170
            return value
        if context_name in c.QUALIFIED_OLD_CONTEXTS:
            from tools.okx_overnight.f4union_authority import MATCHING
            return dict(MATCHING[profile])
    return dict(cpu=300,read=12*GIB,wall=1800)


def sha(raw): return hashlib.sha256(raw).hexdigest()


def container_name(profile,*,packet_root=None):
    """One immutable packet identity, not the repeated measurement subfolder."""
    assert profile in PROFILES
    root=c.context()['root'] if packet_root is None else Path(packet_root)
    assert root.is_absolute() and re.fullmatch('[a-z0-9][a-z0-9_.-]{0,127}',root.name)
    selected=c.context()
    suffix=('-producer-contract' if selected and selected['name']==c.PRODUCER_NAME else
        '-cached-witness' if selected and selected['name']==c.CACHED_NAME else
        '-corrected' if selected and selected['name'] in c.CLOCK_CORRECTED_CONTEXTS else
        '-requal' if selected and selected['name']==c.COMMISSION_REQUAL_NAME else '')
    identity=(root.parent.name+'-'+root.name if selected and selected['name'] in c.METADATA_CONTEXTS else root.name)
    return 'primus-hmd-f4-full-'+identity+suffix+'-'+profile


def available_names(names,existing):
    """Pure fail-closed metadata screen; never rename/remove old containers."""
    assert type(names) is list and len(names)==len(set(names)) and len(names) in (1,2)
    assert all(type(v) is str for v in names) and type(existing) is list
    assert all(type(v) is str for v in existing)
    assert set(names).isdisjoint(existing),'F4_MATCHING_EXACT_NAME_ALREADY_EXISTS'
    return dict(names=names,absent=True,old_containers_changed=False)


def preflight_names(profile=None):
    assert profile is None or profile in PROFILES
    names=[container_name(v) for v in (PROFILES if profile is None else (profile,))]
    root=c.context()['root']
    prefix='primus-hmd-f4-full-'+(root.parent.name+'-'+root.name if c.context()['name'] in c.METADATA_CONTEXTS else root.name)+'-'
    raw=subprocess.check_output(['sudo','-n','docker','ps','-a',
        '--filter','name='+prefix,'--format','{{.Names}}'],timeout=20)
    assert len(raw)<=65536
    return available_names(names,raw.decode().splitlines())


def scratch_plan(profile,index_bytes):
    """Working SQLite clones are scratch, not durable consumer output."""
    assert profile in PROFILES and set(index_bytes)=={'liquidity','daily','minute','metrics'}
    assert all(type(v) is int and 0<v<=256*MIB for v in index_bytes.values())
    clones=(sum(index_bytes.values()) if profile=='finite' else
        2*index_bytes['liquidity']+index_bytes['daily'])
    total=clones+128*MIB  # Allocators/journals/reports, no market payload copy.
    assert total<=GIB,'F4FULL_MATCHING_SCRATCH_PLAN_CAP'
    return dict(working_metadata_clone_bytes=clones,metadata_journal_reserve_bytes=128*MIB,
        scratch_planned_bytes=total,scratch_cap_bytes=GIB,
        canonical_or_payload_copied=False,temporary_directory='_scratch')


def folder():
    selected=c.context()
    assert selected and selected['name'] in (*c.UNIVERSE_CONTEXTS,*c.QUALIFICATION_CONTEXTS)
    return selected['root']/('full-density-producer-contract' if selected['name']==c.PRODUCER_NAME else
        'full-density-cached-witness' if selected['name']==c.CACHED_NAME else
        'full-density-clock-corrected' if selected['name'] in c.CLOCK_CORRECTED_CONTEXTS else
        'full-density-clock-initial' if selected['name'] in c.CLOCK_INITIAL_CONTEXTS else
        'full-density-commissioning-requal' if selected['name']==c.COMMISSION_REQUAL_NAME else
        'full-density-commissioning' if selected['name'] in c.COMMISSION_CONTEXTS else
        'full-density-guard' if selected['name'] in c.QUALIFICATION_CONTEXTS else
        'full-density-fit-final' if selected['name']==c.FIT_NAME else
        'full-density-gap-argv' if selected['name']==c.GAP_ARGV_NAME else
        'full-density-gap-pin-guarded' if selected['name']==c.GAP_PIN_NAME else
        'full-density-gap-corrected' if selected['name']==c.GAP_CORRECTED_NAME else
        'full-density-gap' if selected['name']==c.GAP_NAME else
        'full-density-pin-corrected' if selected['name']==c.PIN_CORRECTED_NAME else
        'full-density-pin' if selected['name']==c.PIN_NAME else 'full-density-receipt' if selected['name']==c.RECEIPT_NAME else 'full-density-corrected' if
        selected['name']==c.FULL_UNIVERSE_CORRECTED_NAME else 'full-density-initial')


def exact_number(value):
    """JSON decimal semantics, never binary-float expansion or coercion.

    The stdlib in-container reader returns float; the strict host reader
    returns Decimal. Both must represent precisely the original JSON literal.
    Strings/bools/nonfinite values are not numeric receipt authority.
    """
    assert type(value) in (int,float,Decimal), 'F4FULL_RECEIPT_NUMERIC_TYPE'
    number=Decimal(str(value))
    assert number.is_finite(), 'F4FULL_RECEIPT_FINITE_NUMBER'
    return number


def checked_old_phase(phase,*,context_name=None):
    from tools.okx_overnight.f4_production18_phase import bounds
    cpu,read=bounds('worker_old',context_name=context_name)
    assert exact_number(phase['cpu_limit_seconds'])==exact_number(cpu)
    assert type(phase['read_limit_bytes']) is int and phase['read_limit_bytes']==read
    assert Decimal(0)<exact_number(phase['cpu_seconds'])<exact_number(cpu)
    assert type(phase['read_bytes']) is int and 0<=phase['read_bytes']<=read


def checked_payload(profile,body,*,context_name=None):
    """Pure scope join; PASS/count-only is insufficient without cumulative proof."""
    from tools.okx_overnight.f4_production18_phase import CAPS
    assert profile in PROFILES and type(body) is dict
    if profile=='finite':
        assert body['physical_venue_tails']==541 and body['native_plans']==556
        assert body['core_profiles']==8 and body['liquidity_union']['old_events_preserved']==1361637
        assert body['synthetic_events']==1 and body['synthetic_payload_files']==0
        assert body['whole_provider_dispatch_tested'] is False and body['provider_requests']==0
        phase=body['worker_old_cumulative_bound']
        assert phase['includes_freeze_allocator_and_one_union'] is True
        assert phase['bridge_source_phases_excluded'] is True
        assert phase['initialized_codec_reserve_bytes']==512*MIB
        checked_old_phase(phase,context_name=context_name)
        assert 512*MIB<=phase['read_bytes']<=phase['read_limit_bytes']
    else:
        assert set(body)=={'venue','eth-rest','daily-complete-finalizer','archive-idle-source'}
        for mode in ('venue','eth-rest'):
            assert body[mode]['rotation']['mode']==mode
            assert body[mode]['provider_requests']==0
            phase=body[mode]['worker_old_cumulative_bound']
            checked_old_phase(phase,context_name=context_name)
            assert phase['includes_freeze_allocator_and_one_union'] is True
            assert body[mode]['liquidity_union']['old_events_preserved']==1361637
        daily=body['daily-complete-finalizer']
        assert daily['modeled_frontier_is_not_provider_acceptance'] is True
        assert daily['original_native_sdk_used'] is True
        assert Decimal(0)<exact_number(daily['phase_bound']['cpu_seconds'])<exact_number(CAPS['daily_finalizer'][0])
        assert type(daily['phase_bound']['read_bytes']) is int and 0<=daily['phase_bound']['read_bytes']<=CAPS['daily_finalizer'][1]
        assert body['archive-idle-source']['archive_capture_performed'] is False
    return body


def command(profile,*,source,output,inventory,params):
    from tools.okx_overnight.f4_production18_protocol import IMAGE
    memory=PROFILES[profile]
    bootstrap=(c.prefix()+'import hashlib,io,os,sys,zipfile;from pathlib import Path;'
        'raw=Path("/source.zip").read_bytes();'
        f'assert hashlib.sha256(raw).hexdigest()=={params["source_zip_sha256"]!r};'
        'z=zipfile.ZipFile(io.BytesIO(raw));n=z.namelist();'
        'assert len(n)==len(set(n)) and sum(i.file_size for i in z.infolist())<=6291456;'
        'assert all(not Path(v).is_absolute() and ".." not in Path(v).parts and "\\\\" not in v for v in n);'
        'z.extractall("/tmp/source");os.chdir("/tmp/source");sys.path.insert(0,"/tmp/source");'
        'from tools.okx_overnight.f4full_measure import inside;'
        f'sys.exit(inside({params!r}))')
    argv=['sudo','-n','docker','create','--pull','never','--name',
        container_name(profile),'--restart','no','--read-only',
        '--network','none','--ipc','private','--cgroup-parent','primus-build.slice',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','1',
        '--memory',str(memory),'--memory-swap',str(memory),'--pids-limit','128','--user','1000:1000',
        '--tmpfs','/tmp:rw,nosuid,noexec,size=128m','--log-opt','max-size=4m','--log-opt','max-file=1',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1',
        '-e','MALLOC_ARENA_MAX=2','--mount','type=bind,src='+str(source)+',dst=/source.zip,readonly',
        '--mount','type=bind,src='+str(c.CONTROL.parents[3]/'storage')+',dst=/canonical,readonly',
        '--mount','type=bind,src='+str(output)+',dst=/output',
        '--mount','type=bind,src='+str(inventory)+',dst=/inventory.sqlite,readonly',
        '--entrypoint','python',IMAGE,'-I','-B','-c',bootstrap]
    if c.context()['name'] in c.QUALIFICATION_CONTEXTS:
        offset=argv.index('--entrypoint')
        argv[offset:offset]=['--mount','type=bind,src='+str(c.CONTROL)+',dst=/retained,readonly']
    return argv


def run(profile):
    """Failure is terminal evidence, never an implicit measurement retry."""
    out=None
    def timeout(signum,frame):raise TimeoutError('F4FULL_MATCHING_MEASUREMENT_PARENT_LIMIT')
    signal.signal(signal.SIGALRM,timeout);signal.signal(signal.SIGXCPU,timeout)
    try:
        assert profile in PROFILES
        out=folder()/profile
        return _execute(profile)
    except BaseException as error:
        if out is not None and (out/'intent.json').is_file() and not (out/'terminal.json').exists():
            cid=None;actual=None
            try:
                if (out/'created.json').is_file():
                    cid=json.loads((out/'created.json').read_bytes())['container_id']
                    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=15))[0]
                    assert actual['Id']==cid and actual['Name']=='/'+container_name(profile)
                    if actual['State']['Running']:
                        subprocess.run(['sudo','-n','docker','stop','--time','5',cid],check=True,timeout=15)
                        actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=15))[0]
                    if not (out/'inspect.json').exists():exclusive_json(out/'inspect.json',actual)
            finally:
                from tools.okx_overnight.f4complete_measurement_budget import safe_failure
                exclusive_json(out/'terminal.json',dict(status='STOP_RETAINED_NO_RETRY',
                    failure=safe_failure(error,profile),container_id=cid,
                    actual_terminal_observed=actual is not None and not actual['State']['Running'],
                    full_inclusive_measurement_debit=dict(cpu_millis=(measurement_limits(profile,context_name=c.context()['name'])['cpu']+30)*1000,
                        read_bytes=measurement_limits(profile,context_name=c.context()['name'])['read'],
                        output_bytes=384*MIB+8*MIB),provider_requests=0))
        raise
    finally:signal.alarm(0)


def _execute(profile):
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4_production18 as packet, f4_production18_control as control
    from tools.okx_overnight import f4_production18_native as native, f4_production18_costs as costs
    limits=measurement_limits(profile,context_name=c.context()['name'])
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(29,30));signal.alarm(limits['wall']+30)
    assert profile in PROFILES and time.time()<c.context()['prep_end']-limits['wall']-30
    if c.context()['name'] in c.QUALIFIED_OLD_CONTEXTS:
        assert time.time()+a.remaining(time.time(),native=0,finite_profile=profile=='finite',prep=False)<c.context()['prep_end']
        preflight_names(profile);a.health()
    if c.context()['name'] in (c.ACK_NAME,c.NAME_NAME,c.VERIFIED_V2_NAME,c.COST_NAME):
        assert time.time()+(2 if profile=='finite' else 1)*1830+300<a.DEADLINE, 'F4ACK_ALL_REMAINING_STAGES_FIT_CLOCK'
    if c.context()['name'] in (c.NAME_NAME,c.VERIFIED_V2_NAME,c.COST_NAME):preflight_names(profile)
    if c.context()['name']==c.COST_NAME:a.health()
    packet.authority();packet.activation.host();config=control.qualified_source()
    from loaders.okx_liquidity import _path
    storage=c.CONTROL.parents[3]/'storage'
    manifest_raw=packet.read(storage/'_primus_metadata/release_manifest.json')
    assert sha(manifest_raw)==a.MANIFEST
    entries={v['dataset_id']:v for v in json.loads(manifest_raw)['datasets']}
    sizes={}
    for label,dataset in (('liquidity','okx_rfq_public_executions_v1'),
            ('daily','okx_daily_universe_v1'),('minute','okx_ohlcv_1m_v1'),
            ('metrics','okx_futures_metrics_5m_v1')):
        ref=entries[dataset]['release_index_reference'];descriptor=packet.read(_path(storage,ref['path']))
        assert sha(descriptor)==ref['sha256'];sizes[label]=json.loads(descriptor)['index']['bytes']
    scratch=scratch_plan(profile,sizes)
    root=folder();out=root/profile
    assert not out.exists() and not c.context()['stage'].exists()
    if c.context()['name'] in c.QUALIFICATION_CONTEXTS:
        maximum=(5 if c.context()['name']==c.PRODUCER_NAME else
            3 if c.context()['name']==c.CACHED_NAME else
            2 if c.context()['name']==c.CLOSEOUT_NAME else
            4 if c.context()['name'] in c.CLOCK_CORRECTED_CONTEXTS else 3 if c.context()['name']==c.COMMISSION_REQUAL_NAME else 2)
        assert len(list(c.context()['root'].glob('full-density-*/*/intent.json')))<maximum
    if c.context()['name'] in (c.GAP_PIN_NAME,c.GAP_ARGV_NAME):
        assert len(list(c.context()['root'].glob('full-density-*/*/intent.json')))<4, 'F4GAP_FINAL_MATCHING_MAX_FOUR'
    if c.context()['name']==c.FIT_NAME:
        previous=packet.activation.RUN/'f4-source-gap-recovery-20261120-v1'
        assert len(list(previous.glob('full-density-*/*/intent.json')))==4
        assert len(list(c.context()['root'].glob('full-density-*/*/intent.json')))<2, 'F4FIT_MAX_SIX_MATCHING'
    if profile=='ongoing':
        terminal=json.loads(packet.read(root/'finite/terminal.json'))
        assert terminal['status']=='PASS' and terminal['source_zip_sha256']==config['source_zip_sha256']
    from tools.okx_overnight.f4r_authority import OLD_MANIFEST
    proof=costs.Proofs();costs._old(proof,OLD_MANIFEST)
    old=packet.activation.RUN/'f4-whole-old-shadow-final-20261118-v1'
    inventory=old/'whole-old-shadow/inventory.sqlite'
    raw=packet.read(inventory,8*MIB);report=json.loads(packet.read(old/'shadow-result.json'))['payload']
    source=c.context()['root']/c.context()['native_pair'][0]/'source.zip'
    assert sha(packet.read(source))==config['source_zip_sha256']
    root.mkdir(mode=0o700,exist_ok=True);out.mkdir(mode=0o700)
    params=dict(profile=profile,context=c.context()['name'],source_zip_sha256=config['source_zip_sha256'],
        test_ids_sha256=config['params']['expected_test_ids_sha256'],manifest_sha256=a.MANIFEST,
        now_ms=int(time.time()*1000),inventory_sha256=sha(raw),inventory_bytes=len(raw),
        inventory_files=report['inventory_files'],inventory_row_digest=report['staged']['inventory_sha256'],
        referenced_bytes=report['staged']['referenced_bytes'])
    argv=command(profile,source=source,output=out,inventory=inventory,params=params)
    exclusive_json(out/'intent.json',dict(params=params,command=argv,scratch_preflight=scratch,provider_requests=0))
    cid=subprocess.check_output(argv,timeout=20).decode().strip();assert len(cid)==64
    exclusive_json(out/'created.json',dict(container_id=cid))
    subprocess.run(['sudo','-n','docker','start',cid],check=True,stdout=subprocess.PIPE,timeout=15)
    started=time.monotonic();actual=None
    while True:
        assert time.time()<c.context()['prep_end']-30 and time.monotonic()-started<limits['wall']
        actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=15))[0]
        assert actual['Id']==cid and actual['Name']=='/'+container_name(profile)
        assert actual['RestartCount']==0 and not actual['State']['OOMKilled']
        if not actual['State']['Running']:break
        if c.context()['name'] in c.QUALIFICATION_CONTEXTS and (out/'guard-registration.json').is_file():
            from collectors.okx.numeric_archive import atomic_json
            atomic_json(out/'guard.json',dict(registration_sha256=sha(packet.read(out/'guard-registration.json')),
                manifest_sha256=a.MANIFEST,container_id=cid,epoch=time.time(),profile_qualified=True,
                offline_ack_not_market_authority=True))
        time.sleep(10)
    exclusive_json(out/'inspect.json',actual)
    exclusive_bytes(out/'output.log',native.logs(cid))
    h,s=actual['HostConfig'],actual['State']
    assert s['ExitCode']==s['Pid']==0 and s['Status']=='exited' and not s['Error'], 'F4FULL_ACTUAL_MATCHING_EXIT_NOT_CLEAN'
    body=json.loads(packet.read(out/'result.json',8*MIB))
    assert actual['Image']==native.IMAGE and h['Memory']==h['MemorySwap']==PROFILES[profile]
    assert h['NanoCpus']==10**9 and h['NetworkMode']=='none' and h['ReadonlyRootfs']
    assert h['PidsLimit']==128 and h['CapDrop']==['ALL'] and h['SecurityOpt']==['no-new-privileges']
    assert h['RestartPolicy']['Name']=='no' and h['CgroupParent']=='primus-build.slice'
    assert actual['Config']['User']=='1000:1000' and actual['Config']['Cmd']==argv[argv.index(native.IMAGE)+1:]
    assert body['status']=='PASS_MATCHING_DENSITY_NOT_COMMISSIONING' and body['failure'] is None
    checked_payload(profile,body['payload'],context_name=c.context()['name'])
    exclusive_json(out/'terminal.json',dict(status='PASS',source_zip_sha256=params['source_zip_sha256'],
        result_sha256=sha(packet.read(out/'result.json',8*MIB)),inspect_sha256=sha(packet.read(out/'inspect.json',2*MIB)),
        container_id=cid,provider_requests=0))
    print(json.dumps(dict(status='PASS_MATCHING_DENSITY_NOT_COMMISSIONING',profile=profile,container_id=cid)))
    return body


def inside(params):
    from collectors.okx.commissioning_kernel import kernel_facts
    from tools.okx_overnight.a1_meter import own_cgroup,process_io,allocation
    from tools.okx_overnight import f_finish_f4_density as density, f_finish_f4_cycle as cycle
    from tools.okx_overnight import f4_production18_phase as phases, f4rm_rotation as rotation
    from tools.okx_overnight import f_finish_f4_public as public, f_finish_f4_index as index, f4_daily_rotation as ranking
    from tools.okx_overnight.f4_production18_costs import _kernel
    profile=params['profile'];assert profile in PROFILES and c.context()['name']==params['context']
    assert __file__.startswith('/tmp/source/') and params['manifest_sha256']==a.MANIFEST
    limits=measurement_limits(profile,context_name=c.context()['name'])
    resource.setrlimit(resource.RLIMIT_CORE,(0,0));resource.setrlimit(resource.RLIMIT_CPU,(limits['cpu']-5,limits['cpu']));signal.alarm(limits['wall'])
    kernel=kernel_facts(params['source_zip_sha256']);_kernel(kernel,PROFILES[profile]);cg=own_cgroup()
    storage=Path('/canonical');out=Path('/output')
    assert os.statvfs(storage).f_flag&os.ST_RDONLY and not os.statvfs(out).f_flag&os.ST_RDONLY
    assert sha((storage/'_primus_metadata/release_manifest.json').read_bytes())==a.MANIFEST
    started=time.monotonic();last=0;logical=0;decode=512*MIB;phase=None
    guarded=None;offline=c.context()['name'] in c.QUALIFICATION_CONTEXTS
    temp_high=output_high=0
    def usage():
        cpu=int(dict(v.split() for v in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        reads=(logical+process_io()['rchar'] if offline else max(logical,process_io()['rchar']))+decode
        return dict(cpu_seconds=cpu,read_decode_bytes=reads,
            wall_seconds=time.monotonic()-started)
    def guard(force=False):
        nonlocal last,temp_high,output_high
        if phase is not None:phase.check()
        if guarded is not None:
            guarded(force);return
        if not force and time.monotonic()-last<.5:return
        used=usage();size=allocation(out)
        assert used['cpu_seconds']<limits['cpu']-10 and used['read_decode_bytes']<limits['read']
        assert used['wall_seconds']<limits['wall']-30 and time.time()<c.context()['prep_end']-30
        temp_high=max(temp_high,size['temp_bytes']);output_high=max(output_high,size['output_bytes'])
        assert output_high<376*MIB and temp_high<=GIB
        assert dict(line.split() for line in (cg/'memory.events').read_text().splitlines())['oom_kill']=='0'
        last=time.monotonic()
    def charge(kind,size):
        nonlocal logical,decode
        assert type(size) is int and size>=0
        if kind=='read_bytes':logical+=size
        elif kind=='decode_bytes':
            if offline:logical+=size
            else:decode+=size
        else:assert kind=='output_bytes' and size<=384*MIB
        guard(kind=='output_bytes')
    if offline:
        from tools.okx_overnight.f4guard_measure import Guard
        guarded=Guard(out=out,storage=storage,kernel=kernel,params=params,cgroup=cg,logical=lambda:logical)
        wait=time.monotonic()
        while not (out/'guard.json').is_file():
            assert time.monotonic()-wait<45;time.sleep(.2)
    emit=(guarded.emit if guarded is not None else
        lambda value:print('F4FULL_DENSITY_PROGRESS '+json.dumps(value),flush=True))
    payload=None;failure=None;full_hash=None
    try:
        guard(True)
        # Full SHA scan remains separate from cumulative OLD planner/union.
        inv=Path('/inventory.sqlite');assert inv.stat().st_size==params['inventory_bytes']<=8*MIB
        raw=inv.read_bytes();assert sha(raw)==params['inventory_sha256'];charge('read_bytes',len(raw));del raw
        count=total=0;digest=hashlib.sha256()
        from tools.okx_overnight import n03_shadow as original
        before=usage()
        with closing(sqlite3.connect(inv.as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
            db.execute('PRAGMA query_only=ON');db.execute('PRAGMA cache_size=-2048')
            for name,origin,relative,pin,length,role in db.execute('SELECT * FROM files ORDER BY public'):
                assert origin=='canonical' and name==relative and count<params['inventory_files']
                path,node=original.physical(storage,relative,length=length,maximum=256*MIB)
                original.content(path,pin,before=node,guard=guard,charge=lambda size:charge('read_bytes',size))
                count+=1;total+=length
                digest.update(json.dumps([name,pin,length,role],separators=(',',':')).encode()+b'\n')
        assert count==params['inventory_files'] and total==params['referenced_bytes']
        assert digest.hexdigest()==params['inventory_row_digest']
        after=usage();full_hash=dict(files=count,referenced_bytes=total,full_physical_sha_checked=True,
            measured={k:after[k]-before[k] for k in before})
        exclusive_json(out/'full-sha.json',full_hash)
        if profile=='finite':
            scratch=out/'_scratch';scratch.mkdir(mode=0o700)
            phase=phases.SourcePhase('worker_old',context_name=c.context()['name']);phase.decode=512*MIB
            payload=density.probe(storage,scratch/'density',manifest_sha256=a.MANIFEST,
                now_ms=params['now_ms'],guard=guard,charge=charge,
                emit=emit,source_phase=phase)
            phase=None
        else:
            payload={};scratch=out/'_scratch';scratch.mkdir(mode=0o700)
            for mode in ('venue','eth-rest'):
                phase=phases.SourcePhase('worker_old',context_name=c.context()['name']);phase.decode=512*MIB
                payload[mode]=density.probe(storage,scratch/('density-'+mode),manifest_sha256=a.MANIFEST,
                    now_ms=params['now_ms'],guard=guard,charge=charge,emit=emit,
                    source_phase=phase,ongoing_mode=mode,rotation_state=rotation.empty())
                phase=None
            phase=phases.SourcePhase('daily_finalizer')
            def charged(kind,size):
                if kind=='read_bytes':phase.logical+=size
                elif kind=='decode_bytes':phase.decode+=size
                charge(kind,size)
            with phase.scope():
                entries,descriptors=cycle.readiness.release_manifest(storage,guard=guard,charge=charged,manifest_sha256=a.MANIFEST)
                from loaders.okx_venue import DAILY_ID
                ref=entries[DAILY_ID]['release_index_reference'];descriptor=descriptors[DAILY_ID]
                prefix='crypto/okx/ohlcv/dataset='+DAILY_ID+'/snapshot=FULL-OFFLINE-MODEL'
                with closing(index.TailIndex(storage,scratch,dataset_id=DAILY_ID,snapshot_sha256=ref['sha256'],
                        index=descriptor['index'],prefix=prefix,guard=guard,charge=charged,rotating_daily=True)) as candidate:
                    with public.CycleReaders(storage,manifest_sha256=a.MANIFEST,guard=guard,charge=charged) as readers:
                        _,actual=candidate._rotation.complete(candidate,readers,now_ms=params['now_ms'])
                        day=candidate._rotation.day-cycle.DAY
                        assert candidate.db.execute('SELECT count(*) FROM universe WHERE effective_from_ms=?',(day,)).fetchone()[0]>0
                        candidate.db.execute('DELETE FROM universe WHERE effective_from_ms>?',(day,))
                        modeled=ranking.DailyRotation(candidate.db,guard=guard,charge=charged)
                        membership,report=modeled.complete(candidate,readers,now_ms=params['now_ms'])
                        assert membership is not None and report['status']=='F4_PRIVATE_COMPLETE_ROTATED_DAY_NOT_RELEASE'
            payload['daily-complete-finalizer']=dict(actual_current_frontier=actual,modeled_prior_frontier=report,
                modeled_frontier_is_not_provider_acceptance=True,original_native_sdk_used=True,
                phase_bound=phase.check(force=True));phase=None
            payload['archive-idle-source']=dict(archive_capture_performed=False,provider_requests=0,
                actual_root_certificate_not_yet_issued=True)
        checked_payload(profile,payload,context_name=c.context()['name']);guard(True)
        assert sha((storage/'_primus_metadata/release_manifest.json').read_bytes())==a.MANIFEST
    except BaseException as error:
        from tools.okx_overnight.f4complete_measurement_budget import safe_failure
        failure=safe_failure(error,profile)
    diagnostic=None if phase is None else dict(name=phase.name,failed=phase.failed,
        active=phase.active,cpu_seconds=max(phase.total[:2]),
        read_bytes=max(phase.total[2],phase.logical)+phase.decode,
        cpu_limit_seconds=phase.cpu_limit,read_limit_bytes=phase.read_limit,
        cleanup_failure=phase.cleanup_failure)
    result=dict(schema='HMD_F4FULL_MATCHING_DENSITY_V1',profile=profile,
        status='PASS_MATCHING_DENSITY_NOT_COMMISSIONING' if failure is None else 'STOP_RETAINED',
        failure=failure,phase_diagnostic=diagnostic,payload=payload,full_sha_scan=full_hash,source_zip_sha256=params['source_zip_sha256'],
        manifest_sha256=a.MANIFEST,test_ids_sha256=params['test_ids_sha256'],kernel=kernel,
        measured=usage(),peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        retained_output=allocation(out),temp_peak_bytes=temp_high,output_peak_bytes=output_high,
        provider_requests=0,public_placement=False,updater_commissioned=False)
    if guarded is not None:
        result['production_guard']=dict(scheduler='tools.okx_overnight.f4_guard_path.run',
            retained_stages=list(c.allocation_stages()),retained_readonly=True,
            costs=guarded._guard_costs,read_basis='RCHAR_PLUS_EVERY_LOGICAL_READ_AND_DECODE_PLUS_512M',
            actual_original_work_lease=False,offline_prep_only=True)
        guarded.close()
    exclusive_json(out/'result.json',result)
    return int(failure is not None)


def require_pair(config):
    """Admission uses both real-profile receipts, not an unused PASS fixture."""
    from tools.okx_overnight import f4_production18_costs as costs
    proof=costs.Proofs();pins=[]
    for profile,memory in PROFILES.items():
        base=folder()/profile
        terminal,terminal_pin=proof.doc(base/'terminal.json')
        intent,intent_pin=proof.doc(base/'intent.json')
        result,result_pin=proof.doc(base/'result.json',8*MIB,expected=terminal['result_sha256'])
        actual,inspect_pin=proof.doc(base/'inspect.json',2*MIB,expected=terminal['inspect_sha256'])
        params=intent['params'];s,h=actual['State'],actual['HostConfig']
        assert terminal['status']=='PASS' and terminal['container_id']==actual['Id']
        assert actual['Name']=='/'+container_name(profile)
        assert terminal['source_zip_sha256']==params['source_zip_sha256']==result['source_zip_sha256']==config['source_zip_sha256']
        assert result['status']=='PASS_MATCHING_DENSITY_NOT_COMMISSIONING' and result['failure'] is None
        assert result['manifest_sha256']==params['manifest_sha256']==a.MANIFEST
        assert result['test_ids_sha256']==params['test_ids_sha256']
        native,_=proof.doc(Path(config['native_profiles'][profile])/'config.json')
        assert result['test_ids_sha256']==native['params']['expected_test_ids_sha256']
        assert result['profile']==params['profile']==profile
        assert params['context']==c.context()['name'] and s['ExitCode']==s['Pid']==0 and s['Status']=='exited'
        assert not s['OOMKilled'] and not s['Error'] and actual['RestartCount']==0
        from tools.okx_overnight.f4_production18_protocol import IMAGE
        assert actual['Image']==IMAGE and h['Memory']==h['MemorySwap']==memory and h['NanoCpus']==10**9
        assert h['NetworkMode']=='none' and h['ReadonlyRootfs'] and h['PidsLimit']==128
        assert h['CapDrop']==['ALL'] and h['SecurityOpt']==['no-new-privileges']
        assert h['CgroupParent']=='primus-build.slice' and h['RestartPolicy']['Name']=='no'
        assert actual['Config']['User']=='1000:1000'
        assert actual['Config']['Cmd']==intent['command'][intent['command'].index(IMAGE)+1:]
        expected={'/source.zip':(config['native_profiles']['finite']+'/source.zip',False),
            '/canonical':(str(c.CONTROL.parents[3]/'storage'),False),'/output':(str(base),True),
            '/inventory.sqlite':(str(c.CONTROL/'f4-whole-old-shadow-final-20261118-v1/whole-old-shadow/inventory.sqlite'),False)}
        if c.context()['name'] in c.QUALIFICATION_CONTEXTS:
            expected['/retained']=(str(c.CONTROL),False)
            assert result['production_guard']['retained_readonly'] is True
            assert result['production_guard']['retained_stages']==list(c.allocation_stages())
        assert {m['Destination']:(m['Source'],m['RW']) for m in actual['Mounts']}==expected
        costs._kernel(result['kernel'],memory)
        measured=result['measured']
        limits=measurement_limits(profile,context_name=c.context()['name'])
        assert 0<measured['cpu_seconds']<limits['cpu'] and 0<measured['read_decode_bytes']<limits['read']
        assert 0<measured['wall_seconds']<limits['wall'] and result['provider_requests']==0
        assert 0<=result['temp_peak_bytes']<=GIB and 0<=result['output_peak_bytes']<384*MIB
        assert result['retained_output']['temp_bytes']<=GIB
        assert result['retained_output']['output_bytes']<384*MIB
        assert intent['scratch_preflight']==scratch_plan(profile,{
            'liquidity':164716544,'daily':135770112,'minute':921600,'metrics':32768})
        assert result['full_sha_scan']['files']==params['inventory_files']==9752
        assert result['full_sha_scan']['full_physical_sha_checked'] is True
        assert result['full_sha_scan']['referenced_bytes']==params['referenced_bytes']
        checked_payload(profile,result['payload'],context_name=c.context()['name'])
        pins.append([terminal_pin,intent_pin,result_pin,inspect_pin])
    return sha(json.dumps(pins,separators=(',',':')).encode())


def qualified_old_bound(config):
    """Current enforced CPU/read and measured wall; never old-receipt relabel."""
    assert c.context()['name'] in c.QUALIFIED_OLD_CONTEXTS
    require_pair(config)
    from tools.okx_overnight.f4_production18_costs import Proofs,millis
    from tools.okx_overnight.f4_production18_phase import active_old_bound
    proof=Proofs();phases=[]
    for profile in PROFILES:
        base=folder()/profile;terminal,_=proof.doc(base/'terminal.json')
        body,_=proof.doc(base/'result.json',8*MIB,expected=terminal['result_sha256'])
        values=([body['payload']] if profile=='finite' else [body['payload'][v] for v in ('venue','eth-rest')])
        for value in values:
            phase=value['worker_old_cumulative_bound'];checked_old_phase(phase,context_name=c.context()['name'])
            wall=exact_number(phase['measured_wall_seconds'])
            assert 0<wall<measurement_limits(profile,context_name=c.context()['name'])['wall']
            phases.append(wall)
    cpu,read=active_old_bound()
    return dict(cpu_millis=millis(cpu),read_bytes=read,wall_millis=max(millis(cpu),millis(max(phases))))


if __name__=='__main__': run(sys.argv[1])

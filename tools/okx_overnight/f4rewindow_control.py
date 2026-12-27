"""Metered successor bootstrap/actions; no background or market side effects at import."""
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import runpy
import signal
import sqlite3
import subprocess
import sys
import time
import zipfile
from tools.okx_overnight import f4rewindow as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
if os.environ.get(c.KEY)==c.BOOTSTRAP_NIGHT_NAME:
    from tools.okx_overnight import f4bootstrap_night as a
if os.environ.get(c.KEY) in c.WINDOW_CONTEXTS:
    from tools.okx_overnight import f4calendar_window as a
if os.environ.get(c.KEY) in c.SINGLE_CONTEXTS:
    a=c.authority_module(os.environ[c.KEY])

MIB,GIB=1024**2,1024**3
MODULE='tools/okx_overnight/f4rewindow_control.py'
COMMANDS={'freeze_a':('f4_production18_native','freeze'),
    'native_a':('f4_production18_native','run'),
    'freeze_b':('f4_production18_native','freeze'),
    'native_b':('f4_production18_native','run'),
    'finite':('f4full_measure','finite'),'ongoing':('f4full_measure','ongoing'),
    'create':('f4_m5_precreate',),'renewal_config':('f4fit_renewal','print-config'),
    'renewal':('f4fit_renewal','run'),'whole_fit_prepare':('f4_production18_control','prepare')}
ORDER=tuple(COMMANDS)
if os.environ.get(c.KEY) in c.WINDOW_CONTEXTS:
    COMMANDS=dict(COMMANDS,calendar=('f4window_control','calendar'))
    COMMANDS['whole_fit_prepare']=('f4window_prepare',)
    ORDER=(*ORDER[:7],'calendar',*ORDER[7:])
if os.environ.get(c.KEY) in c.SINGLE_CONTEXTS:
    COMMANDS=dict(COMMANDS,calendar=('f4single_control','calendar'))
    COMMANDS['whole_fit_prepare']=('f4single_prepare',)
    ORDER=(*ORDER[:7],'calendar',*ORDER[7:])


def read(path,cap=8*MIB):
    with Path(path).open('rb') as stream:raw=stream.read(cap+1)
    f.require(len(raw)<=cap,'F4REWINDOW_BOUNDED_METADATA');return raw
def sha(raw):return hashlib.sha256(raw).hexdigest()
def doc(path):return json.loads(read(path))
def call(args):return subprocess.check_output(args,timeout=30)
def command(name):
    f.require(name in COMMANDS and a.selected(),'F4REWINDOW_EXACT_ARGV')
    args=COMMANDS[name]
    if name in ('freeze_a','native_a','freeze_b','native_b'):
        first=(140 if os.environ[c.KEY]==c.METADATA_NAME else 142 if os.environ[c.KEY]==c.METADATA_CORRECTED_NAME else 138 if os.environ[c.KEY]==c.DISK_NAME else 136 if os.environ[c.KEY]==c.EXACT_NAME else 134 if os.environ[c.KEY] in c.CPU_REPAIR_CONTEXTS else 132 if os.environ[c.KEY] in c.CPU_CONTEXTS else 130 if os.environ[c.KEY]==c.MIRROR_NAME else 128 if os.environ[c.KEY]==c.FASTPATH_NAME else 126 if os.environ[c.KEY]==c.DATED_RECOVERY_NAME else 124 if os.environ[c.KEY]==c.DATED_NAME else 122 if os.environ[c.KEY] in c.CACHE_CONTEXTS else 120 if os.environ[c.KEY]==c.UTC_NAME else 118 if os.environ[c.KEY]==c.REPLACEMENT_NAME else 116 if os.environ[c.KEY]==c.BINDING_NAME else 112 if os.environ[c.KEY]==c.SINGLE_NAME else 114 if os.environ[c.KEY]==c.SINGLE_CORRECTED_NAME
            else 108 if os.environ[c.KEY]==c.WINDOW_NAME else 110 if os.environ[c.KEY]==c.WINDOW_CORRECTED_NAME
            else 104 if os.environ[c.KEY]==c.REWINDOW_NAME else 106)
        second=name.endswith('_b')
        if os.environ[c.KEY]==c.CLOSEOUT_28_NAME:first=144
        if os.environ[c.KEY]==c.REENTRY_NAME:first=146
        args+= (str(first+int(second)), '1' if second else '2')
    return args


def retained():
    from tools.okx_overnight import f4host_readmission as h
    root=c.CONTROL/a.OLD_ROOT_NAME;facts={}
    h.retained(root,before_native=True)
    for name,pin in dict(h.FAILURES,**{'producer-host-readmission/STOP.json':
            '5ae76af3ccbf52e6bdd4be80d8cfb5e979fcfae40c220596252095bbaafcd194'}).items():
        f.require(sha(read(root/name))==pin,'F4REWINDOW_EXACT_FAILED_PREDECESSOR');facts[name]=pin
    config=doc(root/'native-102-2g/config.json');raw=read(root/'native-102-2g/source.zip')
    f.require(sha(raw)==h.ZIP and sha(read(root/'native-102-2g/config.json'))==h.CONFIG
        and config['params']['expected_tests']==1326 and len(config['source_sha256'])==483,
        'F4REWINDOW_ORIGINAL_FROZEN_PROOF')
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        f.require(set(z.namelist())==set(config['source_sha256']),'F4REWINDOW_OLD_CLOSURE_COMPLETE')
        for name,pin in config['source_sha256'].items():
            f.require(sha(z.read(name))==pin,'F4REWINDOW_OLD_ARCHIVE_UNCHANGED')
    facts.update(old_zip=h.ZIP,old_config=h.CONFIG,old_ids=h.IDS)
    for rel in ('native-100-2g','native-101-1g','full-density-cached-witness/finite','full-density-cached-witness/ongoing'):
        old=doc(root/rel/'inspect.json');value=json.loads(call(['sudo','-n','docker','inspect',old['Id']]))[0]
        f.require(value['Id']==old['Id'] and value['State']['Status']=='exited'
            and value['State']['Pid']==value['State']['ExitCode']==0 and not value['State']['OOMKilled']
            and value['RestartCount']==0,'F4REWINDOW_ACTUAL_PREDECESSOR_TERMINALS')
        facts[rel+'/inspect.json']=sha(read(root/rel/'inspect.json'))
    cid='2f35e9cdd9e821ef3c241ffbcd1707af7a3692df8eeacaa44499ce15884df18b'
    value=json.loads(call(['sudo','-n','docker','inspect',cid]))[0]
    f.require(value['State']['Status']=='created' and value['State']['Pid']==0
        and value['State']['StartedAt']=='0001-01-01T00:00:00Z' and value['RestartCount']==0,
        'F4REWINDOW_OLD_CREATED_RETAINED_UNSTARTED')
    return facts


def begin():
    from tools.okx_overnight import f4commission_control as ctl,f4r_stop,n04_budget as daily,f4now_day,f4full_measure
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(os.getuid()==os.geteuid()==1000 and os.environ.get(c.KEY)==c.REWINDOW_NAME
        and os.environ.get('PRIMUS_HMD_F4_REWINDOW_APPROVED')=='approved','F4REWINDOW_EXACT_OWNER')
    a.clock(time.time(),initial=True)
    f.require(time.time()<a.PREPARATION_FIRST+1800,'F4REWINDOW_ORIGINAL_SOURCE_PREP_WINDOW')
    root=c.context()['root'];repo=ctl.activation.REPO
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4REWINDOW_ONE_FRESH_ROOT_NO_MARKET')
    card=read(repo/a.DOC);source=read(repo/MODULE);commit=call(['git','rev-parse','HEAD']).decode().strip()
    f.require(sha(card)==a.PROPOSAL and call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card
        and call(['git','show',commit+':'+MODULE])==source,'F4REWINDOW_EXACT_COMMITTED_CARD_SOURCE')
    facts=retained()
    f.require(sha(read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4REWINDOW_MANIFEST_UNCHANGED')
    health=a.health();host=ctl.activation.host();names=f4full_measure.preflight_names()
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        before=shared.report(now_ms=ctl.now())
        f.require(before['pending_reservations']==0 and before['stop_reason'] is None
            and before['historical_stop_acknowledged'],'F4REWINDOW_SHARED_QUIESCENT_ACK')
        f4now_day.authenticated(shared.db)
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md',card);exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'host-names-preflight.json',names)
        exclusive_json(root/'activation-intent.json',dict(first_preparation_epoch=a.PREPARATION_FIRST,
            health=health,host=host,shared=before,retained=facts,provider_requests=0))
        receipt=a.install(db,proposal_raw=card,source_commit=commit,source_sha256=sha(source),
            retained_sha256=sha(f.encoded(facts)),now_ms=ctl.now())
        exclusive_json(root/'authority.json',receipt)
        f.reserve(db,binding=a.BINDING,token=a.EXTRA_TOKEN,stage='F4',kind='PREP',source_sha=sha(source),
            budget=a.EXTRA,now_ms=ctl.now(),temp_peak_bytes=4*GIB)
        a.pending(db,now_ms=ctl.now())
        after=shared.report(now_ms=ctl.now())
        f.require(before['charged']==after['charged'] and after['pending_reservations']==0,
            'F4REWINDOW_NO_NEW_SHARED_GRANT')
        exclusive_json(root/'activation-result.json',dict(status='THREE_EXACT_PREP_HOLDS_NO_MARKET',
            finite=f.status(db,binding=a.BINDING,now_ms=ctl.now()),shared=after,full_plan=a.plan()['full_upper_total']))
    signal.alarm(0);print(json.dumps(dict(status='THREE_EXACT_PREP_HOLDS_NO_MARKET',root=str(root))))


def post(root,name,*,now_ms):
    a.clock(now_ms/1000)
    f.require(doc(root/'action-plan.json')==a.plan(),'F4REWINDOW_IMMUTABLE_POSTED_PLAN')
    f.require(name in ORDER,'F4REWINDOW_EXACT_ACTION')
    for prior in ORDER[:ORDER.index(name)]:
        path=root/('action-'+prior+'-result.json')
        f.require(path.is_file() and doc(path)['status']=='PASS','F4REWINDOW_ORDERED_ACTUAL_PASS')
    f.require(not (root/'STOP.json').exists() and not (root/('action-'+name+'-intent.json')).exists(),
        'F4REWINDOW_NO_RETRY_STOP_OR_REUSED_INTENT')
    candidate=1 if os.environ[c.KEY]==c.REWINDOW_NAME else 2
    key=a.action_key(name) if os.environ.get(c.KEY) in (c.BOOTSTRAP_NIGHT_NAME,*c.WINDOW_CONTEXTS,*c.SINGLE_CONTEXTS) else 'rewindow%d_%s'%(candidate,name)
    upper=a.plan()['actions'][key]
    f.require(now_ms+upper['wall_seconds']*1000<a.PREP_END*1000,'F4REWINDOW_ACTION_FIXED_CLOCK')
    if name.startswith('native_'):
        memory=next(int(x.split()[1])*1024 for x in Path('/proc/meminfo').read_text().splitlines() if x.startswith('MemAvailable:'))
        receipt=doc(root/('memory-'+name+'.json'))
        if os.environ.get(c.KEY) in (c.MIRROR_NAME,*c.CPU_CONTEXTS):
            attempt=doc((c.CONTROL/a.ROOT_NAME if os.environ.get(c.KEY) in c.METADATA_CONTEXTS else root)/'resource-admission-attempt.json')
            a.ram_clock(attempt['epoch'],attempt['end_epoch'],now_ms/1000)
            f.require(receipt['end_epoch']==attempt['end_epoch']
                and receipt['first_wait_epoch']==doc(root/'memory-wait-first.json')['epoch']
                and receipt['samples'][0]['epoch']>=attempt['epoch'],
                'F4MIRROR_SAME_ONE_RAM_ATTEMPT_AND_RETAINED_FIRST_EPOCH')
        f.require(memory>=8*GIB and receipt['native']==name and len(receipt['samples'])==3
            and all(x['bytes']>=8*GIB for x in receipt['samples'])
            and all(receipt['samples'][i+1]['epoch']-receipt['samples'][i]['epoch']>=15 for i in range(2))
            and 0<=time.time()-receipt['samples'][-1]['epoch']<=60,'F4REWINDOW_FRESH_MEMORY_BEFORE_INTENT')
    value=dict(name=name,upper=upper,command=list(command(name)),started_ms=now_ms,
        accounting_basis='FULL_POSTED_UPPER_NO_REFUND')
    exclusive_json(root/('action-'+name+'-intent.json'),value);return value


def corrective_begin():
    """Retain a handoff-design failure; never manufacture a failed container."""
    from tools.okx_overnight import f4commission_control as ctl
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(os.environ.get(c.KEY)==c.REWINDOW_CORRECTED_NAME
        and os.environ.get('PRIMUS_HMD_F4_REWINDOW_APPROVED')=='approved',
        'F4REWINDOW_CORRECTIVE_OWNER')
    a.clock(time.time());old=c.CONTROL/a.BASE_ROOT;root=c.context()['root']
    f.require(not root.exists() and not c.context()['stage'].exists()
        and not (old/'STOP.json').exists() and not (old/'action-native_b-intent.json').exists()
        and not list(old.glob('full-density-*/*/intent.json')),
        'F4REWINDOW_HANDOFF_NO_ACTION_NETWORK_OR_MARKET')
    f.require(doc(old/'action-native_a-result.json')['status']=='PASS'
        and doc(old/'action-freeze_b-result.json')['status']=='PASS',
        'F4REWINDOW_RETAIN_INITIAL_QUALIFICATION')
    memory=doc(old/'memory-native_b.json')
    f.require(time.time()-memory['samples'][-1]['epoch']>60,
        'F4REWINDOW_ACTUAL_STALE_HANDOFF')
    # This is not recovery from a memory refusal: available RAM must still fit.
    available=next(int(x.split()[1])*1024 for x in Path('/proc/meminfo').read_text().splitlines()
        if x.startswith('MemAvailable:'))
    f.require(available>=8*GIB,'F4REWINDOW_NO_RESOURCE_CORRECTION')
    inspect=doc(old/'native-104-2g/inspect.json')
    actual=json.loads(call(['sudo','-n','docker','inspect',inspect['Id']]))[0]
    f.require(actual['State']['Status']=='exited' and actual['State']['Pid']==actual['State']['ExitCode']==0
        and not actual['State']['OOMKilled'] and actual['RestartCount']==0,
        'F4REWINDOW_INITIAL_WORKER_ACTUALLY_TERMINAL')
    source=read(ctl.activation.REPO/MODULE);commit=call(['git','rev-parse','HEAD']).decode().strip()
    f.require(call(['git','show',commit+':'+MODULE])==source,'F4REWINDOW_COMMITTED_CORRECTIVE_SOURCE')
    f.require(sha(read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4REWINDOW_MANIFEST_UNCHANGED')
    retained()
    failed=dict(status='STOP_RETAINED',message='TECHNICAL_MEMORY_HANDOFF_STALE_NO_ACTION',
        native105_started=False,provider_requests=0,market_starts=0,
        memory_receipt_sha256=sha(read(old/'memory-native_b.json')),
        native104_result_sha256=sha(read(old/'native-104-2g/result.json')),
        native105_config_sha256=sha(read(old/'native-105-1g/config.json')),
        original_wait_sha256=sha(read(old/'memory-wait-first.json')),epoch=time.time())
    with ctl.original_db() as db:
        a.hold_rows(db)
        exclusive_json(old/'STOP.json',failed)
        receipt=a.install_correction(db,source_commit=commit,source_sha256=sha(source),
            failed_sha256=sha(read(old/'STOP.json')),now_ms=ctl.now())
        root.mkdir(mode=0o700)
        exclusive_json(root/'authority.json',receipt)
        exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'activation-result.json',dict(status='ONE_TECHNICAL_CORRECTIVE_SAME_THREE_HOLDS',
            retained_failure=failed,no_new_reservation=True,provider_requests=0))
        a.pending(db,now_ms=ctl.now())
    signal.alarm(0);print(json.dumps(dict(status='ONE_TECHNICAL_CORRECTIVE_SAME_THREE_HOLDS',root=str(root))))


def memory_handoff(name):
    """No conversational gap between fresh samples and the ordinary launcher."""
    memory_screen(name,handoff=True)
    signal.alarm(0)
    resource.setrlimit(resource.RLIMIT_CPU,(600,630))
    os.execv('/usr/local/bin/primus-build',['/usr/local/bin/primus-build','--',
        '/usr/bin/python3','-B','-m','tools.okx_overnight.f4rewindow_control',name])


def memory_screen(name,*,handoff=False):
    """A bounded IDLE unit; never acquires or holds the normal build slot."""
    from tools.okx_overnight.a1_meter import own_cgroup
    f.require(name in ('native_a','native_b') and a.selected()
        and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_REWINDOW_APPROVED')=='approved','F4REWINDOW_MEMORY_OWNER')
    cg=own_cgroup()
    f.require('primus-build-' not in str(cg) and (cg/'cpu.max').read_text().strip()=='25000 100000'
        and (cg/'memory.max').read_text().strip()==str(512*MIB)
        and (cg/'memory.swap.max').read_text().strip()=='0','F4REWINDOW_REAL_IDLE_PROFILE')
    # Keep a 29s soft CPU stop while idle; exec needs its pre-authorized hard
    # ceiling because an unprivileged child cannot raise a hard limit later.
    resource.setrlimit(resource.RLIMIT_CPU,(29,630 if handoff else 30));signal.alarm(1800)
    root=c.context()['root'];first=(a.memory_first(root) if os.environ.get(c.KEY) in (c.BOOTSTRAP_NIGHT_NAME,*c.WINDOW_CONTEXTS,*c.SINGLE_CONTEXTS)
        else c.CONTROL/a.BASE_ROOT/'memory-wait-first.json')
    if first.exists():started=doc(first)['epoch']
    else:started=time.time();exclusive_json(first,dict(epoch=started,total_wait_wall_cap=1800))
    end=min(started+1800,a.PREP_END-a.remaining(0)-1);samples=[]
    f.require(not (root/'STOP.json').exists() and not (root/('memory-'+name+'.json')).exists(),
        'F4REWINDOW_NO_REPLAY_MEMORY_RECEIPT')
    while time.time()<end:
        a.clock(time.time());memory=next(int(x.split()[1])*1024
            for x in Path('/proc/meminfo').read_text().splitlines() if x.startswith('MemAvailable:'))
        samples=(samples+[dict(epoch=time.time(),bytes=memory)])[-3:] if memory>=8*GIB else []
        if len(samples)==3:
            exclusive_json(root/('memory-'+name+'.json'),dict(native=name,samples=samples,
                first_wait_epoch=started,end_epoch=end,no_idle_slot=True))
            print(json.dumps(dict(status='THREE_MEMORY_SAMPLES_PASS',native=name)));return
        time.sleep(min(15,max(.01,end-time.time())))
    exclusive_json(root/'STOP.json',dict(status='STOP_RETAINED',action='memory-'+name,
        message='HOST_MEMORY_WAIT_EXPIRED_NO_ACTION_POSTED',epoch=time.time()))
    raise ValueError('HOST_MEMORY_WAIT_EXPIRED_NO_ACTION_POSTED')


def run(name):
    from tools.okx_overnight import f4commission_control as ctl
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.f4prep_closeout_action import own_cpu
    from tools.okx_overnight.a1_meter import allocation,process_io
    enforce();root=c.context()['root']
    f.require(os.environ.get('PRIMUS_HMD_F4_REWINDOW_APPROVED')=='approved','F4REWINDOW_APPROVAL_REQUIRED')
    with ctl.original_db() as db:a.pending(db,now_ms=ctl.now())
    posted=post(root,name,now_ms=ctl.now());cpu=own_cpu();io=process_io();started=time.monotonic()
    status='PASS';error_type=None;message=None
    try:
        args=command(name);sys.argv=list(args)
        try:runpy.run_module('tools.okx_overnight.'+args[0],run_name='__main__')
        except SystemExit as error:
            if error.code not in (None,0):raise
    except BaseException as error:
        status='STOP_RETAINED';error_type=type(error).__name__;message=str(error)[:2048]
        raise
    finally:
        host_cpu=own_cpu()-cpu;facts=allocation(root)
        result=dict(status=status,error_type=error_type,message=message,charged_upper=posted['upper'],
            host_cgroup_cpu_microseconds=host_cpu,host_syscall_rchar_delta=process_io()['rchar']-io['rchar'],
            elapsed_seconds=time.monotonic()-started,allocated=facts,read_accounting='FULL_POSTED_USER_READ_DECODE_UPPER')
        roots=(a.prep_roots() if os.environ.get(c.KEY) in (c.BOOTSTRAP_NIGHT_NAME,*c.WINDOW_CONTEXTS,*c.SINGLE_CONTEXTS) else
            (c.CONTROL/a.OLD_ROOT_NAME,c.CONTROL/a.BASE_ROOT,c.CONTROL/(a.BASE_ROOT+'-corrective')))
        physical=sum(allocation(path)['allocated_bytes'] for path in roots if path.exists())
        result['all_retained_prep_allocated_bytes']=physical
        if os.environ.get(c.KEY) in c.EXACT_CONTEXTS and facts['allocated_bytes']>a.PREP['output_bytes']:
            result['status']='STOP_RETAINED';result['accounting_fault']='EXACT_LOCAL_ALL_OUTPUT_CAP'
        if os.environ.get(c.KEY) in c.METADATA_CONTEXTS:
            local=allocation(c.CONTROL/a.ROOT_NAME)['allocated_bytes']
            if local>a.PREP['output_bytes']:
                result['status']='STOP_RETAINED';result['accounting_fault']='METADATA_BOTH_GROUPS_ALL_OUTPUT_CAP'
        if os.environ.get(c.KEY) in c.CLOSEOUT_LINEAGE:
            from tools.okx_overnight import f4closeout28
            local=facts['allocated_bytes']+allocation(c.CONTROL/f4closeout28.parent.ROOT_NAME)['allocated_bytes']
            if os.environ.get(c.KEY)==c.REENTRY_NAME:
                local+=allocation(c.CONTROL/f4closeout28.ROOT_NAME)['allocated_bytes']
            if local>a.PREP['output_bytes']:
                result['status']='STOP_RETAINED';result['accounting_fault']='CLOSEOUT_COMBINED_PREP_OUTPUT_CAP'
        if host_cpu<0 or host_cpu>posted['upper']['cpu_millis']*1000 or physical>a.PRICING_PREP['output_bytes']:
            result['status']='STOP_RETAINED';result['accounting_fault']='POSTED_RESOURCE_UPPER_EXCEEDED'
        exclusive_json(root/('action-'+name+'-result.json'),result)
        if result['status']!='PASS':exclusive_json(root/'STOP.json',dict(action=name,**result))
        f.require(result['status']=='PASS','F4REWINDOW_ACTION_STOP_RETAINED')


def bootstrap_contract(root):
    """Use the actual freezer's bounded physical-file reader, not a mock flag."""
    from tools.okx_overnight.f4_production18_native import read as freezer_read
    from tools.okx_overnight.f4full_measure import available_names,container_name
    root=Path(root)
    names=json.loads(freezer_read(root/'host-names-preflight.json'))
    expected=available_names([container_name(v,packet_root=root) for v in ('finite','ongoing')],[])
    f.require(names==expected and doc(root/'action-plan.json')==a.plan(),
        'F4NIGHT_ACTUAL_FREEZER_BOOTSTRAP_CONTRACT')
    return names


def night_begin():
    from tools.okx_overnight import f4commission_control as ctl,f4full_measure,f4r_stop,n04_budget as daily
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(os.environ.get(c.KEY)==c.BOOTSTRAP_NIGHT_NAME
        and os.environ.get('PRIMUS_HMD_F4_REWINDOW_APPROVED')=='approved','F4NIGHT_OWNER')
    a.clock(time.time(),initial=True)
    root=c.context()['root'];repo=ctl.activation.REPO
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4NIGHT_NEW_ROOT_STAGE_ABSENT')
    facts=retained();old=c.CONTROL/a.BASE_ROOT;failed=c.CONTROL/(a.BASE_ROOT+'-corrective')
    pins={old/'STOP.json':'4d9d7547bae4aa5dddeecba78c2cb19961957c6e76f6accfa73d0f574023b2bb',
        failed/'STOP.json':'7d64d69b7d12ae91b8a2c1dc274830ef10be476fa787477a1078c5a796722192',
        failed/'action-freeze_a-result.json':'9a6ef225a1f55b74d69068d577d7965c87c00b716312957f9eecd724eb1d2fe5'}
    for path,pin in pins.items():
        f.require(sha(read(path))==pin,'F4NIGHT_EXACT_FAILED_PREDECESSOR');facts[str(path)]=pin
    f.require(not (old/'action-native_b-intent.json').exists() and not (failed/'native-106-2g').exists()
        and not list(failed.glob('native-*-*g/native-start-intent.json'))
        and not list(failed.glob('full-density-*/*/intent.json')),'F4NIGHT_ONLY_UNSTARTED_WORK')
    initial=doc(old/'native-104-2g/inspect.json')
    actual=json.loads(call(['sudo','-n','docker','inspect',initial['Id']]))[0]
    f.require(actual['State']['Status']=='exited' and actual['State']['Pid']==actual['State']['ExitCode']==0
        and not actual['State']['OOMKilled'] and actual['RestartCount']==0,'F4NIGHT_NATIVE104_TERMINAL')
    source=read(repo/MODULE);card=read(repo/a.DOC);commit=call(['git','rev-parse','HEAD']).decode().strip()
    f.require(call(['git','show',commit+':'+MODULE])==source and call(['git','show',commit+':'+a.DOC])==card,
        'F4NIGHT_COMMITTED_SOURCE_CARD')
    f.require(sha(read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4NIGHT_NO_MANIFEST_REPIN')
    host=ctl.activation.host();health=a.health();names=f4full_measure.preflight_names()
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        before=shared.report(now_ms=ctl.now());a.hold_rows(db)
        f.require(before['pending_reservations']==0 and before['stop_reason'] is None
            and before['historical_stop_acknowledged'],'F4NIGHT_SHARED_QUIESCENT_ACK')
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md',card);exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'host-names-preflight.json',names)
        bootstrap_contract(root)
        exclusive_json(root/'activation-intent.json',dict(first_preparation_epoch=a.PREPARATION_FIRST,
            retained=facts,host=host,health=health,shared=before,provider_requests=0))
        receipt=a.install(db,card_sha256=sha(card),source_commit=commit,source_sha256=sha(source),
            retained_sha256=sha(f.encoded(facts)),now_ms=ctl.now())
        exclusive_json(root/'authority.json',receipt);a.pending(db,now_ms=ctl.now())
        after=shared.report(now_ms=ctl.now())
        f.require(after['charged']==before['charged'] and after['pending_reservations']==0,
            'F4NIGHT_NO_NEW_SHARED_GRANT')
        exclusive_json(root/'activation-result.json',dict(status='BOOTSTRAP_FREEZER_CONTRACT_PASS_SAME_THREE_HOLDS',
            new_reservations=0,full_plan=a.plan()['full_upper_total'],provider_requests=0))
    signal.alarm(0);print(json.dumps(dict(status='BOOTSTRAP_FREEZER_CONTRACT_PASS_SAME_THREE_HOLDS',root=str(root))))


if __name__=='__main__':
    f.require(len(sys.argv)==2,'F4REWINDOW_ONE_EXPLICIT_COMMAND')
    if sys.argv[1]=='begin':begin()
    elif sys.argv[1]=='night_begin':night_begin()
    elif sys.argv[1]=='corrective_begin':corrective_begin()
    elif sys.argv[1].startswith('memory-run-'):memory_handoff(sys.argv[1][11:])
    elif sys.argv[1].startswith('memory-'):memory_screen(sys.argv[1][7:])
    else:run(sys.argv[1])

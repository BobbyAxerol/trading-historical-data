"""Fixed PREP10 offline regression then bounded CURRENT public input proof.

Existing original-F PREP reservation only, no GET/CAS/install/timer. Both
containers use the same committed frozen ZIP and ordinary primus-build slot.
Actual input probe is NOT commissioning, whole-history or source acceptance.
"""
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import sys
import time

from collectors.okx.venue_bars import require
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json,host_admission
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight.f_finish_f4_rfq_preflight import CLASSES as OLD_CLASSES,IMAGE,optional_peak
from tools.okx_overnight.f_finish_f4_readiness import MANIFEST
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_overnight.n02_tests import normal_slot

REPO=Path('/srv/primus/src/historical-market-data')
BULK=Path('/mnt/primus_market_data_01/primus/historical-market-data')
ROOT=BULK/'state/okx_historical/phase_f_finish/20261115-F-v1'
PREP=ROOT/'f4-prep10-public-history-20261117'
TOKEN='bbfc3a0232d5fb4304d33afd749eb268696d32003586db10c02ba977709fbc04'
DEADLINE=1794941136.7331305
GIB=1024**3;MIB=1024**2
CLASSES=(*OLD_CLASSES,'tests.test_okx_finish_f4_history_public_native.NativeHistoryPublicTests')


def input_probe(guard,charge):
    from tools.okx_overnight.f_finish_f4_history_public import PublicHistory
    result=dict(core=[],liquidity=[],source_and_complete_through_qualified=False,updater_commissioned=False)
    root=Path('/canonical');require(os.statvfs(root).f_flag & os.ST_RDONLY,'F4_PREP10_ACTUALLY_READONLY_DATA')
    with PublicHistory(root,manifest_sha256=MANIFEST,guard=guard,charge=charge) as current:
        for value in current.core_tails():
            p=value['profile'];record=dict(kind=p['kind'],identity=p['identity'],start_ms=p['start_ms'],end_ms=p['end_ms'],
                last_event_ms=p['last_event_ms'],tail_rows=len(value['rows']),
                acquisition_status=p['acquisition_status'],coverage_basis=p['coverage_basis'],
                extend_latest_interval=value['may_extend_latest_interval'],
                snapshot_sha256=value['snapshot_sha256'],original_sdk_exercised=True,
                physical_parts=len(value['physical']))
            result['core'].append(record);print('F4_PREP10_PROGRESS '+json.dumps(record,sort_keys=True),flush=True)
        value=current.liquidity_tail('rfq_package','ETH_PACKAGE')
        result['liquidity'].append(dict(dataset='rfq_package',instrument='ETH_PACKAGE',bar=None,
            tail_rows=len(value['rows']),coverage=value['coverage'],original_sdk_exercised=True,
            maximum_observation_is_not_accepted_complete_through=True))
        reader=current.liquidity_reader('nitro_candle')
        with reader._db() as db:
            series=db.execute("SELECT instrument,bar FROM series WHERE dataset='nitro_candle' ORDER BY instrument,bar LIMIT 9").fetchall()
        require(0<len(series)<=8,'F4_PREP10_EXISTING_RELEASED_NITRO_ONLY')
        for inst,bar in series:
            value=current.liquidity_tail('nitro_candle',inst,bar=bar)
            result['liquidity'].append(dict(dataset='nitro_candle',instrument=inst,bar=bar,
                tail_rows=len(value['rows']),coverage=value['coverage'],original_sdk_exercised=True,
                maximum_observation_is_not_accepted_complete_through=True))
    return result


def inside(mode,pin):
    import signal,unittest
    from collectors.okx.commissioning_kernel import kernel_facts
    from tools.okx_overnight.a1_meter import own_cgroup,process_io
    signal.alarm(120);resource.setrlimit(resource.RLIMIT_CPU,(45,50))
    started=time.monotonic();kernel=kernel_facts(pin);cg=own_cgroup();logical=dict(read_bytes=0,decode_bytes=0)
    require(mode in {'fixtures','inputs'} and time.time()<DEADLINE-150 and kernel['uid']==kernel['euid']==1000
        and kernel['root_readonly'] and kernel['no_new_privileges']=='1' and kernel['interfaces']==['lo']
        and all(kernel[k]=='0000000000000000' for k in (
            'capabilities_effective','capabilities_permitted','capabilities_bounding'))
        and kernel['cgroup']==dict(**{'cpu.max':'100000 100000','memory.max':str(2*GIB),
            'memory.swap.max':'0','pids.max':'128'},oom_kill=0),'F4_PREP10_ACTUAL_OFFLINE_KERNEL')
    def usage():
        cpu=int(dict(v.split() for v in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        peak,status=optional_peak(cg)
        return dict(cpu_seconds=cpu,read_charged_bytes=max(process_io()['rchar'],logical['read_bytes'])+logical['decode_bytes'],
            logical=dict(logical),peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            cgroup_memory_peak_bytes=peak,cgroup_memory_peak_status=status)
    def guard():
        facts=usage();require(time.time()<DEADLINE-60 and facts['cpu_seconds']<43
            and facts['read_charged_bytes']<GIB,'F4_PREP10_FIXED_INCLUSIVE_READ_CPU_CLOCK')
    def charge(key,size):
        require(key in logical and type(size) is int and size>=0,'F4_PREP10_LOGICAL_IO_KEYS')
        logical[key]+=size;guard()
    payload=None;failure=None
    try:
        guard()
        if mode=='fixtures':
            r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(CLASSES))
            payload=dict(tests_run=r.testsRun,failures=len(r.failures),errors=len(r.errors),skips=len(r.skipped))
            require(r.wasSuccessful() and not r.skipped,'F4_PREP10_MATCHING_NATIVE_FIXTURES')
        else:payload=input_probe(guard,charge)
        guard()
    except Exception as exc:failure=dict(type=type(exc).__name__,reason=str(exc)[:500])
    report=dict(status='PASS' if failure is None else 'STOP_RETAINED',mode=mode,payload=payload,failure=failure,
        kernel=kernel,usage=usage(),source_zip_sha256=pin,wall_seconds=time.monotonic()-started,
        provider_requests=0,manifest_writes=0,market_worker_started=False,updater_commissioned=False)
    print('F4_PREP10_RESULT '+json.dumps(report,sort_keys=True),flush=True);return int(failure is not None)


def run(mode,revision='initial'):
    resource.setrlimit(resource.RLIMIT_CPU,(25,30))
    require(os.getuid()==1000 and mode in {'fixtures','inputs'} and revision in {'initial','r1','r2'}
        and time.time()<DEADLINE-180,
        'F4_PREP10_OWNER_EXACT_MODE_AND_FIXED_CLOCK')
    a=json.loads((PREP/'authority.json').read_bytes())
    require(a['token']==TOKEN and a['deadline_epoch']==DEADLINE and a['budget']==dict(
        cpu_millis=180000,read_bytes=2*GIB,output_bytes=16*MIB,requests=0,response_bytes=0),'F4_PREP10_NO_NEW_QUOTA')
    with sqlite3.connect((ROOT/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
        binding=db.execute('SELECT binding FROM meta WHERE id=1').fetchone()[0]
        ledger=finite.status(db,binding=binding,now_ms=int(time.time()*1000))
    require(row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==a['budget'] and ledger['pending']==1
        and ledger['stop_reason'] is None and ledger['per_stage']['F4']['cpu_millis']<=15000000,
        'F4_PREP10_ORIGINAL_EXACT_PENDING_PREP')
    caps=dict(cpu_millis=316000000,read_bytes=5891621388288,output_bytes=304942678016,requests=4000,response_bytes=16*GIB)
    whole={k:a['whole_f_before'][k]+ledger['charged'][k]-a['original_ledger_before'][k] for k in caps}
    require(all(whole[k]<=v for k,v in caps.items()),'F4_PREP10_ALL_OLD_COSTS_RETAINED')
    slot=normal_slot();host=host_admission(bulk=ROOT,local=Path('/srv/primus/historical-market-data/logs'))
    pure=json.loads((PREP/'stdlib-result.json').read_bytes());require(pure['status']=='PASS'
        and pure['errors']==pure['failures']==pure['skips']==0,'F4_PREP10_PURE_TESTS_FIRST')
    generation=PREP
    if revision!='initial':
        old_root=PREP if revision=='r1' else PREP/'r1'
        failed=json.loads((old_root/'fixtures/result.json').read_bytes())
        expected=dict(tests_run=51,errors=1,failures=0,skips=0) if revision=='r1' else dict(
            tests_run=55,errors=0,failures=1,skips=0)
        witness=b"ModuleNotFoundError: No module named 'reader_candidate'" if revision=='r1' else b"(target='part') ... FAIL"
        require(failed['status']=='STOP_RETAINED' and failed['report']['payload']==expected
            and witness in (old_root/'fixtures/output.log').read_bytes(),
            'F4_PREP10_ONLY_TWO_RETAINED_TEST_HARNESS_CORRECTIONS')
        old=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',failed['container_id']],timeout=10))[0]
        require(old['Id']==failed['container_id'] and old['State']['Status']=='exited' and old['State']['Pid']==0
            and not old['State']['OOMKilled'] and old['RestartCount']==0,'F4_PREP10_PRIOR_ACTUALLY_TERMINAL')
        generation=PREP/revision;generation.mkdir(mode=0o700,exist_ok=True)
    if mode=='inputs':
        prior=json.loads((generation/'fixtures/result.json').read_bytes())
        require(prior['status']=='PASS' and prior['report']['payload']['tests_run']>=55,
            'F4_PREP10_MATCHING_NATIVE_BEFORE_ACTUAL_PUBLIC_INPUTS')
    out=generation/mode;require(not out.exists(),'F4_PREP10_NO_RETRY_OR_OVERWRITE')
    roots=[n.rsplit('.',1)[0] if not n.endswith('_native') else n for n in CLASSES]
    # Existing public-snapshot fixtures intentionally use a legacy standalone
    # sys.path import. Dynamic assets are explicit closure roots, never guessed
    # by changing the original bundler or silently importing the host checkout.
    files=closure(REPO,['tools/okx_overnight/f_finish_f4_history_preflight.py',
        'collectors/okx/liquidity_pilot/reader_candidate.py',*(n.replace('.','/')+'.py' for n in roots)])
    head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=REPO,text=True).strip()
    for name,raw in files.items():require(subprocess.check_output(['git','show',head+':'+name],cwd=REPO,timeout=10)==raw,
        'F4_PREP10_EXACT_COMMITTED_CLOSURE')
    raw,pins=pack(files);pin=hashlib.sha256(raw).hexdigest()
    if mode=='inputs':require(pin==prior['source_zip_sha256'],'F4_PREP10_SAME_NATIVE_TESTED_SOURCE')
    out.mkdir(mode=0o700);exclusive_bytes(out/'source.zip',raw)
    code=("import hashlib,io,os,sys,zipfile;from pathlib import Path;"
        f"raw=Path('/source.zip').read_bytes();assert hashlib.sha256(raw).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(io.BytesIO(raw));names=z.namelist();assert len(names)==len(set(names));"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and '\\\\' not in n for n in names);"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.f_finish_f4_history_preflight import inside;"
        f"sys.exit(inside({mode!r},{pin!r}))")
    argv=['sudo','-n','docker','run','-d','--pull','never','--name','primus-hmd-f4-prep10-'+revision+'-'+mode+'-20261117',
        '--restart','no','--read-only','--network','none','--ipc','private','--cgroup-parent','primus-build.slice',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','1','--memory','2g','--memory-swap','2g',
        '--pids-limit','128','--user','1000:1000','--tmpfs','/tmp:rw,nosuid,noexec,size=128m',
        '--log-opt','max-size=4m','--log-opt','max-file=1','-e','PYTHONDONTWRITEBYTECODE=1',
        '-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1',
        '--mount','type=bind,src='+str(out/'source.zip')+',dst=/source.zip,readonly']
    if mode=='inputs':argv+=['--mount','type=bind,src='+str(BULK/'storage')+',dst=/canonical,readonly']
    argv+=['--entrypoint','python',IMAGE,'-I','-B','-c',code]
    exclusive_json(out/'config.json',dict(command=argv,source_commit=head,source_sha256=pins,source_zip_sha256=pin,revision=revision,
        parent_token=TOKEN,deadline_epoch=DEADLINE,normal_slot=slot,host=host,whole_f=whole))
    cid=None;actual=None;failure=None;report=None;log=b'';started=time.monotonic()
    try:
        cid=subprocess.check_output(argv,text=True,timeout=20).strip();exclusive_json(out/'launch.json',dict(container_id=cid,started_epoch=time.time()))
        while True:
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=10))[0]
            if not actual['State']['Running']:break
            require(time.monotonic()-started<140 and time.time()<DEADLINE-60,'F4_PREP10_FINITE_HOST_WATCHDOG');time.sleep(2)
        log=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=10)
        reports=[json.loads(v.split(b' ',1)[1]) for v in log.splitlines() if v.startswith(b'F4_PREP10_RESULT ')]
        require(len(reports)==1 and len(log)<4*MIB,'F4_PREP10_EXACT_BOUNDED_NATIVE_RESULT');report=reports[0]
        s=actual['State'];h=actual['HostConfig'];expected={'/source.zip':str(out/'source.zip')}
        if mode=='inputs':expected['/canonical']=str(BULK/'storage')
        require(actual['Id']==cid and actual['Image']==IMAGE and actual['RestartCount']==0 and s['Status']=='exited'
            and s['Pid']==0 and s['ExitCode']==0 and not s['OOMKilled'] and not s['Error'],'F4_PREP10_ACTUAL_EXIT0_NOOOM')
        require(h['Memory']==h['MemorySwap']==2*GIB and h['NanoCpus']==1000000000 and h['PidsLimit']==128
            and h['NetworkMode']=='none' and h['ReadonlyRootfs'] and h['CgroupParent']=='primus-build.slice'
            and h['CapDrop']==['ALL'] and h['SecurityOpt']==['no-new-privileges'] and h['RestartPolicy']['Name']=='no'
            and actual['Config']['User']=='1000:1000' and len(actual['Mounts'])==len(expected)
            and all(v['Destination'] in expected and v['Source']==expected[v['Destination']] and not v['RW']
                for v in actual['Mounts']),'F4_PREP10_HOST_EXACT_READONLY_PROFILE')
        require(report['status']=='PASS' and report['source_zip_sha256']==pin,'F4_PREP10_ACTUAL_SUCCESS_REPORT')
        require(all(hashlib.sha256((REPO/n).read_bytes()).hexdigest()==v for n,v in pins.items()),'F4_PREP10_SOURCE_UNCHANGED')
    except BaseException as exc:
        failure=dict(type=type(exc).__name__,reason=str(exc)[:500])
        if cid:
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=10))[0]
            if actual['State']['Running']:subprocess.run(['sudo','-n','docker','stop','--time','5',cid],timeout=15,check=False)
            log=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=10)
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=10))[0]
    exclusive_bytes(out/'output.log',log);exclusive_json(out/'inspect.json',actual)
    result=dict(status='PASS' if failure is None else 'STOP_RETAINED',failure=failure,report=report,container_id=cid,
        source_zip_sha256=pin,source_members=len(pins),elapsed_seconds=time.monotonic()-started,
        provider_requests=0,market_worker_started=False,updater_commissioned=False)
    exclusive_json(out/'result.json',result);print(json.dumps(result,sort_keys=True),flush=True);return int(failure is not None)


if __name__=='__main__':
    require(len(sys.argv) in {2,3},'F4_PREP10_EXPLICIT_MODE');sys.exit(run(*sys.argv[1:]))

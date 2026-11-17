"""PREP13 exact source/generated-only proof within the original F4 debit.

No canonical bind, market-worker authority, provider network or publication.
Technical corrections retain every output/start and consume the SAME cap.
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
from tools.okx_overnight.f_finish_f4_core_preflight import CLASSES as OLD
from tools.okx_overnight.f_finish_f4_delta_preflight import IMAGE,ROOT,REPO
from tools.okx_overnight.f_finish_f4_rfq_preflight import optional_peak
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_overnight.n02_tests import normal_slot

PREP=ROOT/'f4-prep13-cycle-engine-20261117'
TOKEN='093f4472c9c528f792a479ed64cdcb33fa1c8cf3046ae39009397d5e0ce18891'
DEADLINE=1794947002.0971677
CLASSES=(*OLD,'tests.test_okx_finish_f4_cycle_liquidity_native.NativeCycleLiquidityTests',
    'tests.test_okx_finish_f4_cycle.CyclePlanTests')
MIB=1024**2;GIB=1024**3


def inside(pin):
    import signal,unittest
    from collectors.okx.commissioning_kernel import kernel_facts
    from tools.okx_overnight.a1_meter import own_cgroup,process_io
    resource.setrlimit(resource.RLIMIT_CPU,(55,60));signal.alarm(120);start=time.monotonic()
    k=kernel_facts(pin);cg=own_cgroup()
    require(time.time()<DEADLINE-150 and k['uid']==k['euid']==1000 and k['root_readonly']
        and k['no_new_privileges']=='1' and k['interfaces']==['lo']
        and all(k[n]=='0000000000000000' for n in ('capabilities_effective','capabilities_permitted','capabilities_bounding'))
        and k['cgroup']==dict(**{'cpu.max':'100000 100000','memory.max':str(2*GIB),
            'memory.swap.max':'0','pids.max':'128'},oom_kill=0),'PREP13_ACTUAL_SOURCE_ONLY_OFFLINE_KERNEL')
    r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(CLASSES))
    cpu=int(dict(v.split() for v in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    peak,status=optional_peak(cg);passed=r.wasSuccessful() and not r.skipped and r.testsRun==85 and time.time()<DEADLINE-60
    result=dict(status='PASS' if passed else 'STOP_RETAINED',tests_run=r.testsRun,failures=len(r.failures),errors=len(r.errors),
        skips=len(r.skipped),kernel=k,cpu_seconds=cpu,read_charged_bytes=process_io()['rchar'],
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,cgroup_memory_peak_bytes=peak,
        cgroup_memory_peak_status=status,wall_seconds=time.monotonic()-start,source_zip_sha256=pin,
        provider_requests=0,manifest_writes=0,updater_commissioned=False)
    print('F4_PREP13_RESULT '+json.dumps(result,sort_keys=True),flush=True);return int(not passed)


def run(revision='initial'):
    resource.setrlimit(resource.RLIMIT_CPU,(25,30))
    require(revision in {'initial','r1','r2'},'PREP13_ONLY_RETAINED_BOUNDED_TECHNICAL_CORRECTIONS')
    a=json.loads((PREP/'authority.json').read_bytes());require(a['token']==TOKEN and a['deadline_epoch']==DEADLINE
        and a['budget']==finite.costs(cpu_millis=360000,read_bytes=4*GIB,output_bytes=128*MIB)
        and time.time()<DEADLINE-300 and os.getuid()==1000,'PREP13_EXACT_ORIGINAL_PREPARATION_LEASE')
    pure=json.loads((PREP/'stdlib-result.json').read_bytes());require(pure['status']=='PASS'
        and pure['tests_run']==337 and pure['skips']==pure['errors']==pure['failures']==0,'PREP13_FRESH_COMPLETE_PURE_FIRST')
    prior=list(PREP.glob('native-*/result.json'))
    require(len(prior)<3 and sum(json.loads(p.read_bytes())['report']['cpu_seconds'] for p in prior)+pure['cpu_seconds']+100<360
        and sum(json.loads(p.read_bytes())['report']['read_charged_bytes'] for p in prior)+pure['read_bytes']+GIB<4*GIB,
        'PREP13_INCLUSIVE_ALL_OLD_FAILURES_AND_NEXT_FIXTURE_RESERVE')
    with sqlite3.connect((ROOT/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
        binding=db.execute('SELECT binding FROM meta WHERE id=1').fetchone()[0]
        ledger=finite.status(db,binding=binding,now_ms=int(time.time()*1000))
    require(row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==a['budget']
        and ledger['pending']==1 and ledger['stop_reason'] is None,'PREP13_PENDING_NOT_SETTLED_OR_MARKET_AUTHORITY')
    whole={k:a['whole_f_before'][k]+ledger['charged'][k]-a['original_ledger_before'][k] for k in a['whole_f_before']}
    caps=dict(cpu_millis=316000000,read_bytes=5891621388288,output_bytes=304942678016,requests=4000,response_bytes=16*GIB)
    require(all(whole[k]<=v for k,v in caps.items()),'PREP13_ALL_OLD_DEBITS_RETAINED')
    slot=normal_slot();host=host_admission(bulk=ROOT,local=Path('/srv/primus/historical-market-data/logs'))
    roots=[n if n.endswith('_native') else n.rsplit('.',1)[0] for n in CLASSES]
    files=closure(REPO,['tools/okx_overnight/f_finish_f4_cycle_preflight.py',*(n.replace('.','/')+'.py' for n in roots),
        'collectors/okx/liquidity_pilot/reader_candidate.py','collectors/okx/liquidity_pilot/liquidity_parquet.py'])
    head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip()
    for name,raw in files.items():require(subprocess.check_output(['git','show',head+':'+name],timeout=10)==raw,
        'PREP13_ALL_NATIVE_SOURCE_COMMITTED')
    raw,pins=pack(files);pin=hashlib.sha256(raw).hexdigest();out=PREP/('native-'+revision)
    require(not out.exists(),'PREP13_NEW_IMMUTABLE_PROOF_OUTPUT');out.mkdir(mode=0o700);exclusive_bytes(out/'source.zip',raw)
    code=("import hashlib,io,os,sys,zipfile;from pathlib import Path;"
        f"raw=Path('/source.zip').read_bytes();assert hashlib.sha256(raw).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(io.BytesIO(raw));names=z.namelist();assert len(names)==len(set(names));"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and '\\\\' not in n for n in names);"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.f_finish_f4_cycle_preflight import inside;"
        f"sys.exit(inside({pin!r}))")
    argv=['sudo','-n','docker','run','-d','--pull','never','--name','primus-hmd-f4-prep13-'+revision+'-20261117',
        '--restart','no','--read-only','--network','none','--ipc','private','--cgroup-parent','primus-build.slice','--cap-drop','ALL',
        '--security-opt','no-new-privileges','--cpus','1','--memory','2g','--memory-swap','2g','--pids-limit','128','--user','1000:1000',
        '--tmpfs','/tmp:rw,nosuid,noexec,size=128m','--log-opt','max-size=4m','--log-opt','max-file=1',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1',
        '--mount','type=bind,src='+str(out/'source.zip')+',dst=/source.zip,readonly','--entrypoint','python',IMAGE,'-I','-B','-c',code]
    exclusive_json(out/'config.json',dict(command=argv,source_commit=head,source_sha256=pins,source_zip_sha256=pin,
        token=TOKEN,deadline_epoch=DEADLINE,slot=slot,host=host,whole_f=whole))
    cid=subprocess.check_output(argv,text=True,timeout=20).strip();exclusive_json(out/'launch.json',dict(container_id=cid,epoch=time.time()))
    start=time.monotonic()
    while True:
        actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=10))[0]
        if not actual['State']['Running']:break
        require(time.monotonic()-start<150 and time.time()<DEADLINE-60,'PREP13_FINITE_NATIVE_WATCHDOG');time.sleep(2)
    log=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=10)
    exclusive_bytes(out/'output.log',log);exclusive_json(out/'inspect.json',actual)
    reports=[json.loads(v.split(b' ',1)[1]) for v in log.splitlines() if v.startswith(b'F4_PREP13_RESULT ')]
    require(len(reports)==1 and len(log)<4*MIB,'PREP13_EXACT_RETAINED_NATIVE_REPORT')
    report=reports[0];s=actual['State'];h=actual['HostConfig'];mount=actual['Mounts']
    profile=actual['Image']==IMAGE and actual['RestartCount']==0 and s['Status']=='exited' and s['Pid']==0 and not s['OOMKilled'] and not s['Error']
    profile=profile and h['Memory']==h['MemorySwap']==2*GIB and h['NanoCpus']==10**9 and h['PidsLimit']==128 and h['NetworkMode']=='none'
    profile=profile and h['ReadonlyRootfs'] and h['CgroupParent']=='primus-build.slice' and h['CapDrop']==['ALL'] and h['SecurityOpt']==['no-new-privileges']
    profile=profile and actual['Config']['User']=='1000:1000' and len(mount)==1 and mount[0]['Source']==str(out/'source.zip') and not mount[0]['RW']
    unchanged=all(hashlib.sha256((REPO/n).read_bytes()).hexdigest()==v for n,v in pins.items())
    passed=profile and unchanged and report['status']=='PASS' and s['ExitCode']==0 and report['source_zip_sha256']==pin
    result=dict(status='PASS' if passed else 'STOP_RETAINED',report=report,actual_profile_valid=profile,source_unchanged=unchanged,
        source_commit=head,source_members=len(pins),source_zip_sha256=pin,container_id=cid,provider_requests=0,market_worker_started=False)
    exclusive_json(out/'result.json',result);print(json.dumps(result,sort_keys=True));return int(not passed)


if __name__=='__main__':sys.exit(run(sys.argv[1] if len(sys.argv)>1 else 'initial'))

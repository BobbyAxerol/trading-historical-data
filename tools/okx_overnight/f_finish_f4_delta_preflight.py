"""Exact PREP11 generated offline native proof; no new execution grant."""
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
from tools.okx_overnight.f_finish_f4_history_preflight import CLASSES as OLD,IMAGE,ROOT,REPO
from tools.okx_overnight.f_finish_f4_rfq_preflight import optional_peak
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_overnight.n02_tests import normal_slot

PREP=ROOT/'f4-prep11-liquidity-delta-20261117'
TOKEN='a4713029c3d21f98705c6110487926529adfd1fb42cd608ef67c784ba2251a5a'
DEADLINE=1794944482.5239272
CLASSES=(*OLD,'tests.test_okx_finish_f4_liquidity_delta_native.NativeLiquidityDeltaTests')
GIB=1024**3;MIB=1024**2


def inside(pin):
    import signal,unittest
    from collectors.okx.commissioning_kernel import kernel_facts
    from tools.okx_overnight.a1_meter import own_cgroup,process_io
    resource.setrlimit(resource.RLIMIT_CPU,(60,65));signal.alarm(120);started=time.monotonic()
    k=kernel_facts(pin);cg=own_cgroup()
    require(time.time()<DEADLINE-150 and k['uid']==k['euid']==1000 and k['root_readonly']
        and k['no_new_privileges']=='1' and k['interfaces']==['lo']
        and all(k[v]=='0000000000000000' for v in ('capabilities_effective','capabilities_permitted','capabilities_bounding'))
        and k['cgroup']==dict(**{'cpu.max':'100000 100000','memory.max':str(2*GIB),
            'memory.swap.max':'0','pids.max':'128'},oom_kill=0),'PREP11_ACTUAL_OFFLINE_KERNEL')
    r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(CLASSES))
    cpu=int(dict(v.split() for v in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    peak,status=optional_peak(cg);passed=r.wasSuccessful() and not r.skipped and r.testsRun==62 and time.time()<DEADLINE-60
    report=dict(status='PASS' if passed else 'STOP_RETAINED',tests_run=r.testsRun,failures=len(r.failures),errors=len(r.errors),
        skips=len(r.skipped),kernel=k,cpu_seconds=cpu,read_charged_bytes=process_io()['rchar'],
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,cgroup_memory_peak_bytes=peak,
        cgroup_memory_peak_status=status,wall_seconds=time.monotonic()-started,source_zip_sha256=pin,
        provider_requests=0,manifest_writes=0,updater_commissioned=False)
    print('F4_PREP11_RESULT '+json.dumps(report,sort_keys=True),flush=True);return int(not passed)


def run():
    resource.setrlimit(resource.RLIMIT_CPU,(25,30))
    a=json.loads((PREP/'authority.json').read_bytes());require(time.time()<DEADLINE-300 and os.getuid()==1000
        and a['token']==TOKEN and a['deadline_epoch']==DEADLINE and a['budget']==finite.costs(
            cpu_millis=360000,read_bytes=4*GIB,output_bytes=128*MIB),'PREP11_EXACT_OLD_RESERVATION_CLOCK')
    pure=json.loads((PREP/'stdlib-result.json').read_bytes());require(pure['status']=='PASS' and pure['tests_run']==327
        and pure['skips']==pure['failures']==pure['errors']==0,'PREP11_MATCHING_PURE_FIRST')
    with sqlite3.connect((ROOT/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
        binding=db.execute('SELECT binding FROM meta WHERE id=1').fetchone()[0]
        ledger=finite.status(db,binding=binding,now_ms=int(time.time()*1000))
    require(row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==a['budget'] and ledger['pending']==1
        and ledger['stop_reason'] is None,'PREP11_EXACT_PENDING_NOT_RESTART')
    whole={k:a['whole_f_before'][k]+ledger['charged'][k]-a['original_ledger_before'][k] for k in a['whole_f_before']}
    caps=dict(cpu_millis=316000000,read_bytes=5891621388288,output_bytes=304942678016,requests=4000,response_bytes=16*GIB)
    require(all(whole[k]<=v for k,v in caps.items()),'PREP11_ALL_OLD_COSTS_RETAINED')
    slot=normal_slot();host=host_admission(bulk=ROOT,local=Path('/srv/primus/historical-market-data/logs'))
    # CLASSES includes an entire `_native` module, not only class names.
    roots=[n if n.endswith('_native') else n.rsplit('.',1)[0] for n in CLASSES]
    files=closure(REPO,['tools/okx_overnight/f_finish_f4_delta_preflight.py',*(n.replace('.','/')+'.py' for n in roots),
        'collectors/okx/liquidity_pilot/reader_candidate.py','collectors/okx/liquidity_pilot/liquidity_parquet.py'])
    head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip()
    for name,raw in files.items():require(subprocess.check_output(['git','show',head+':'+name],timeout=10)==raw,
        'PREP11_ALL_FROZEN_SOURCE_COMMITTED')
    raw,pins=pack(files);pin=hashlib.sha256(raw).hexdigest();out=PREP/'native'
    require(not out.exists(),'PREP11_ONE_INITIAL_NATIVE_NO_OVERWRITE');out.mkdir(mode=0o700)
    exclusive_bytes(out/'source.zip',raw)
    code=("import hashlib,io,os,sys,zipfile;from pathlib import Path;"
        f"raw=Path('/source.zip').read_bytes();assert hashlib.sha256(raw).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(io.BytesIO(raw));names=z.namelist();assert len(names)==len(set(names));"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and '\\\\' not in n for n in names);"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.f_finish_f4_delta_preflight import inside;"
        f"sys.exit(inside({pin!r}))")
    argv=['sudo','-n','docker','run','-d','--pull','never','--name','primus-hmd-f4-prep11-native-20261117',
        '--restart','no','--read-only','--network','none','--ipc','private','--cgroup-parent','primus-build.slice','--cap-drop','ALL',
        '--security-opt','no-new-privileges','--cpus','1','--memory','2g','--memory-swap','2g','--pids-limit','128','--user','1000:1000',
        '--tmpfs','/tmp:rw,nosuid,noexec,size=128m','--log-opt','max-size=4m','--log-opt','max-file=1',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1',
        '--mount','type=bind,src='+str(out/'source.zip')+',dst=/source.zip,readonly','--entrypoint','python',IMAGE,'-I','-B','-c',code]
    exclusive_json(out/'config.json',dict(command=argv,source_commit=head,source_sha256=pins,source_zip_sha256=pin,
        parent_token=TOKEN,deadline_epoch=DEADLINE,normal_slot=slot,host=host,whole_f=whole))
    cid=None;actual=None;failure=None;report=None;log=b'';start=time.monotonic()
    try:
        cid=subprocess.check_output(argv,text=True,timeout=20).strip()
        exclusive_json(out/'launch.json',dict(container_id=cid,started_epoch=time.time()))
        while True:
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=10))[0]
            if not actual['State']['Running']:break
            require(time.monotonic()-start<145 and time.time()<DEADLINE-60,'PREP11_FINITE_WATCHDOG');time.sleep(2)
        log=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=10)
        reports=[json.loads(v.split(b' ',1)[1]) for v in log.splitlines() if v.startswith(b'F4_PREP11_RESULT ')]
        require(len(reports)==1 and len(log)<4*MIB,'PREP11_EXACT_RESULT');report=reports[0]
        s=actual['State'];h=actual['HostConfig']
        require(actual['Id']==cid and actual['Image']==IMAGE and actual['RestartCount']==0 and s['Status']=='exited' and s['Pid']==0
            and s['ExitCode']==0 and not s['OOMKilled'] and not s['Error'],'PREP11_ACTUAL_EXIT0_NOOOM_RESTART0')
        require(h['Memory']==h['MemorySwap']==2*GIB and h['NanoCpus']==1000000000 and h['PidsLimit']==128
            and h['NetworkMode']=='none' and h['ReadonlyRootfs'] and h['CgroupParent']=='primus-build.slice' and h['CapDrop']==['ALL']
            and h['SecurityOpt']==['no-new-privileges'] and h['RestartPolicy']['Name']=='no' and actual['Config']['User']=='1000:1000'
            and len(actual['Mounts'])==1 and actual['Mounts'][0]['Destination']=='/source.zip'
            and actual['Mounts'][0]['Source']==str(out/'source.zip') and not actual['Mounts'][0]['RW'],
            'PREP11_EXACT_SOURCE_ONLY_MOUNT_PROFILE')
        require(report['status']=='PASS' and report['source_zip_sha256']==pin,'PREP11_MATCHING_NATIVE_PASS')
        require(all(hashlib.sha256((REPO/n).read_bytes()).hexdigest()==v for n,v in pins.items()),'PREP11_FROZEN_SOURCE_UNCHANGED')
    except BaseException as exc:
        failure=dict(type=type(exc).__name__,reason=str(exc)[:500])
        if cid:
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=10))[0]
            if actual['State']['Running']:subprocess.run(['sudo','-n','docker','stop','--time','5',cid],timeout=15,check=False)
            log=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=10)
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=10))[0]
    exclusive_bytes(out/'output.log',log);exclusive_json(out/'inspect.json',actual)
    result=dict(status='PASS' if failure is None else 'STOP_RETAINED',failure=failure,report=report,container_id=cid,
        source_members=len(pins),source_zip_sha256=pin,wall_seconds=time.monotonic()-start,
        provider_requests=0,market_worker_started=False,updater_commissioned=False)
    exclusive_json(out/'result.json',result);print(json.dumps(result,sort_keys=True));return int(failure is not None)


if __name__=='__main__':sys.exit(run())

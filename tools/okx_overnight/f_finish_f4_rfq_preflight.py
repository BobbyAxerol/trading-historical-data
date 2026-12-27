"""Exact existing PREP9 one-shot offline RFQ regression; NOT market worker.

No new reservation, GET, canonical mount, install, publication or updater.
Owner's normal build slot must cover the complete container lifecycle.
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
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json, host_admission
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight.f_finish_f4_preflight import CLASSES as OLD_CLASSES, IMAGE, optional_peak
from tools.okx_overnight.n02_bundle import closure, pack
from tools.okx_overnight.n02_tests import normal_slot

REPO=Path('/srv/primus/src/historical-market-data')
ROOT=Path('/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1')
PREP=ROOT/'f4-prep9-rfq-bridge-20261117'
TOKEN='3797b658f4c7b7d629d928fac4ae385b0b6433034577f1cf3bc0c79e975d0669'
DEADLINE=1794940033.3859117
GIB=1024**3;MIB=1024**2
CLASSES=(*OLD_CLASSES,'tests.test_okx_finish_f4_rfq_native.NativeRfqBridgeTests')


def inside(source_pin):
    import signal,unittest
    from collectors.okx.commissioning_kernel import kernel_facts
    from tools.okx_overnight.a1_meter import own_cgroup,process_io
    signal.alarm(120);resource.setrlimit(resource.RLIMIT_CPU,(60,65))
    started=time.monotonic();kernel=kernel_facts(source_pin);cg=own_cgroup()
    require(time.time()<DEADLINE-150 and kernel['uid']==kernel['euid']==1000
        and kernel['root_readonly'] and kernel['no_new_privileges']=='1' and kernel['interfaces']==['lo']
        and all(kernel[k]=='0000000000000000' for k in (
            'capabilities_effective','capabilities_permitted','capabilities_bounding'))
        and kernel['cgroup']==dict(**{'cpu.max':'100000 100000','memory.max':str(2*GIB),
            'memory.swap.max':'0','pids.max':'128'},oom_kill=0),'F4_PREP9_ACTUAL_OFFLINE_KERNEL')
    result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(CLASSES))
    cpu=int(dict(v.split() for v in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    peak,peak_status=optional_peak(cg);read=process_io()['rchar']
    passed=(result.wasSuccessful() and not result.skipped and cpu<60 and read<512*MIB
        and (cg/'memory.events').read_text().split('oom_kill ')[1].splitlines()[0]=='0')
    report=dict(status='F4_PREP9_GENERATED_NATIVE_PASS_NOT_COMMISSIONING' if passed else 'F4_PREP9_NATIVE_STOP_RETAINED',
        tests_run=result.testsRun,failures=len(result.failures),errors=len(result.errors),skips=len(result.skipped),
        kernel=kernel,source_zip_sha256=source_pin,wall_seconds=time.monotonic()-started,
        cgroup_cpu_seconds=cpu,read_bytes=read,peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        cgroup_memory_peak_bytes=peak,cgroup_memory_peak_status=peak_status,
        provider_requests=0,canonical_data_mounted=False,updater_commissioned=False)
    print('F4_PREP9_RESULT '+json.dumps(report,sort_keys=True),flush=True)
    return int(not passed)


def run():
    resource.setrlimit(resource.RLIMIT_CPU,(30,35))
    require(os.getuid()==1000 and time.time()<DEADLINE-180,'F4_PREP9_OWNER_AND_ORIGINAL_FIXED_CLOCK')
    authority=json.loads((PREP/'authority.json').read_bytes())
    require(authority['token']==TOKEN and authority['deadline_epoch']==DEADLINE
        and authority['budget']==dict(cpu_millis=300000,read_bytes=2*GIB,output_bytes=16*MIB,requests=0,response_bytes=0),
        'F4_PREP9_SAME_EXISTING_SOURCE_PREP_AUTHORITY')
    with sqlite3.connect((ROOT/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
        binding=db.execute('SELECT binding FROM meta WHERE id=1').fetchone()[0]
        ledger=finite.status(db,binding=binding,now_ms=int(time.time()*1000))
    require(row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==authority['budget']
        and ledger['pending']==1 and ledger['stop_reason'] is None
        and ledger['per_stage']['F4']['cpu_millis']<=15000000,'F4_PREP9_EXACT_ORIGINAL_PENDING_PREP')
    caps=dict(cpu_millis=316000000,read_bytes=5891621388288,output_bytes=304942678016,
        requests=4000,response_bytes=16*GIB)
    whole={k:authority['whole_f_before'][k]+ledger['charged'][k]-authority['original_ledger_before'][k] for k in caps}
    require(all(whole[k]<=v for k,v in caps.items()),'F4_PREP9_NO_OLD_COST_RESET')
    admission=normal_slot();host=host_admission(bulk=ROOT,local=Path('/srv/primus/historical-market-data/logs'))
    out=PREP/'native';require(not out.exists(),'F4_PREP9_ONE_NATIVE_START_NO_OVERWRITE')
    pure=json.loads((PREP/'stdlib-result.json').read_bytes())
    require(pure['status']=='PASS' and pure['skips']==pure['errors']==pure['failures']==0,
        'F4_PREP9_MATCHING_PURE_FIRST')
    roots=[n.rsplit('.',1)[0] if not n.endswith('_native') else n for n in CLASSES]
    files=closure(REPO,['tools/okx_overnight/f_finish_f4_rfq_preflight.py',
        *(n.replace('.','/')+'.py' for n in roots)])
    head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=REPO,text=True).strip()
    for name,raw in files.items():
        require(subprocess.check_output(['git','show',head+':'+name],cwd=REPO,timeout=10)==raw,
            'F4_PREP9_ALL_SOURCE_MEMBERS_EXACT_COMMITTED')
    raw,pins=pack(files);pin=hashlib.sha256(raw).hexdigest()
    out.mkdir(mode=0o700);exclusive_bytes(out/'source.zip',raw)
    code=("import hashlib,io,os,sys,zipfile;from pathlib import Path;"
        f"raw=Path('/source.zip').read_bytes();assert hashlib.sha256(raw).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(io.BytesIO(raw));names=z.namelist();assert len(names)==len(set(names));"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and '\\\\' not in n for n in names);"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.f_finish_f4_rfq_preflight import inside;"
        f"sys.exit(inside({pin!r}))")
    argv=['sudo','-n','docker','run','-d','--pull','never','--name','primus-hmd-f4-prep9-native-20261117',
        '--restart','no','--read-only','--network','none','--ipc','private','--cgroup-parent','primus-build.slice',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','1','--memory','2g','--memory-swap','2g',
        '--pids-limit','128','--user','1000:1000','--tmpfs','/tmp:rw,nosuid,noexec,size=128m',
        '--log-opt','max-size=4m','--log-opt','max-file=1','-e','PYTHONDONTWRITEBYTECODE=1',
        '-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1',
        '--mount','type=bind,src='+str(out/'source.zip')+',dst=/source.zip,readonly',
        '--entrypoint','python',IMAGE,'-I','-B','-c',code]
    exclusive_json(out/'config.json',dict(command=argv,source_commit=head,source_sha256=pins,
        source_zip_sha256=pin,parent_token=TOKEN,deadline_epoch=DEADLINE,normal_slot=admission,host=host,whole_f=whole))
    cid=None;actual=None;failure=None;report=None;log=b'';started=time.monotonic()
    try:
        cid=subprocess.check_output(argv,text=True,timeout=20).strip()
        exclusive_json(out/'launch.json',dict(container_id=cid,started_epoch=time.time()))
        while True:
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=10))[0]
            if not actual['State']['Running']:break
            require(time.monotonic()-started<140 and time.time()<DEADLINE-60,'F4_PREP9_FINITE_HOST_WATCHDOG')
            time.sleep(2)
        log=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=10)
        reports=[json.loads(v.split(b' ',1)[1]) for v in log.splitlines() if v.startswith(b'F4_PREP9_RESULT ')]
        require(len(reports)==1 and len(log)<4*MIB,'F4_PREP9_EXACT_BOUNDED_NATIVE_RESULT');report=reports[0]
        s=actual['State'];h=actual['HostConfig']
        require(actual['Id']==cid and actual['Image']==IMAGE and actual['RestartCount']==0
            and s['Status']=='exited' and s['Pid']==0 and s['ExitCode']==0 and not s['OOMKilled'] and not s['Error'],
            'F4_PREP9_ACTUAL_TERMINAL_EXIT0_NOOOM_RESTART0')
        require(h['Memory']==h['MemorySwap']==2*GIB and h['NanoCpus']==1000000000 and h['PidsLimit']==128
            and h['NetworkMode']=='none' and h['ReadonlyRootfs'] and h['CgroupParent']=='primus-build.slice'
            and h['CapDrop']==['ALL'] and h['SecurityOpt']==['no-new-privileges']
            and h['RestartPolicy']['Name']=='no' and actual['Config']['User']=='1000:1000'
            and len(actual['Mounts'])==1 and actual['Mounts'][0]['Destination']=='/source.zip'
            and actual['Mounts'][0]['Source']==str(out/'source.zip') and not actual['Mounts'][0]['RW'],
            'F4_PREP9_HOST_EXACT_SOURCE_ONLY_READONLY_PROFILE')
        require(report['status']=='F4_PREP9_GENERATED_NATIVE_PASS_NOT_COMMISSIONING'
            and report['source_zip_sha256']==pin,'F4_PREP9_MATCHING_SUCCESS_REPORT')
        require(all(hashlib.sha256((REPO/n).read_bytes()).hexdigest()==v for n,v in pins.items()),
            'F4_PREP9_SOURCE_UNCHANGED_AFTER_FIXTURES')
    except BaseException as exc:
        failure=dict(type=type(exc).__name__,reason=str(exc)[:500])
        if cid:
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=10))[0]
            if actual['State']['Running']:subprocess.run(['sudo','-n','docker','stop','--time','5',cid],timeout=15,check=False)
            log=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=10)
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=10))[0]
    exclusive_bytes(out/'output.log',log);exclusive_json(out/'inspect.json',actual)
    result=dict(status='PASS' if failure is None else 'STOP_RETAINED',failure=failure,report=report,
        container_id=cid,source_zip_sha256=pin,source_members=len(pins),elapsed_seconds=time.monotonic()-started,
        provider_requests=0,market_worker_started=False,updater_commissioned=False)
    exclusive_json(out/'result.json',result);print(json.dumps(result,sort_keys=True),flush=True)
    return int(failure is not None)


if __name__=='__main__':sys.exit(run())

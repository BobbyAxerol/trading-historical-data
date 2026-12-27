"""Keep ONE completed measurement unit loaded until actual facts are retained."""
import hashlib
import json
import os
from pathlib import Path
import resource
import subprocess
import time

from tools.okx_overnight.authority import exclusive_json,exclusive_bytes

FIELDS=('Id','Slice','LoadState','ActiveState','SubState','MainPID','Result','ExecMainCode','ExecMainStatus',
    'NRestarts','CPUUsageNSec','MemoryMax','MemorySwapMax','CPUQuotaPerSecUSec','PrivateNetwork',
    'NoNewPrivileges','CapabilityBoundingSet','InvocationID','ControlGroup','RemainAfterExit',
    'ExecMainExitTimestampMonotonic')


def show(unit):
    raw=subprocess.check_output(['sudo','-n','systemctl','show',unit+'.service']+
        ['-p'+name for name in FIELDS],timeout=10)
    assert len(raw)<=16384
    return raw,dict(line.split('=',1) for line in raw.decode().splitlines())


def checked(facts,*,memory):
    assert facts['LoadState']=='loaded' and facts['ActiveState']=='active' and facts['SubState']=='exited'
    assert facts['RemainAfterExit']=='yes' and facts['MainPID']=='0' and facts['Result']=='success'
    assert facts['ExecMainCode']=='1' and facts['ExecMainStatus']==facts['NRestarts']=='0'
    assert facts['MemoryMax']==str(memory) and facts['MemorySwapMax']=='0'
    assert facts['CPUQuotaPerSecUSec']=='1s' and facts['PrivateNetwork']=='yes'
    assert facts['NoNewPrivileges']=='yes' and facts['CapabilityBoundingSet']==''
    assert len(facts['InvocationID'])==32 and all(c in '0123456789abcdef' for c in facts['InvocationID'])
    assert facts['Slice']=='primus-build.slice' and facts['Id'].endswith('.service')
    assert '/' not in facts['Id'] and facts['ControlGroup'] in ('','/primus.slice/primus-build.slice/'+facts['Id'])
    assert int(facts['CPUUsageNSec'])>0 and int(facts['ExecMainExitTimestampMonotonic'])>0
    return facts


def kernel():
    from tools.okx_overnight.a1_meter import own_cgroup
    cg=own_cgroup();proc=dict(line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())
    return dict(pid=os.getpid(),uid=os.getuid(),euid=os.geteuid(),invocation=os.environ.get('INVOCATION_ID'),
        boot=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),cgroup=str(cg),
        cpu_max=(cg/'cpu.max').read_text().strip(),memory_max=(cg/'memory.max').read_text().strip(),
        swap_max=(cg/'memory.swap.max').read_text().strip(),
        memory_events=dict(line.split() for line in (cg/'memory.events').read_text().splitlines()),
        no_new_privileges=proc['NoNewPrivs'].strip(),cap_bnd=proc['CapBnd'].strip(),
        interfaces=[v.split(':')[0].strip() for v in Path('/proc/self/net/dev').read_text().splitlines()[2:]])


def checked_kernel(start,end,facts,*,memory):
    for value in (start,end):
        assert value['uid']==value['euid']==1000 and type(value['pid']) is int and value['pid']>1
        # systemd249 legitimately clears ControlGroup after the process exits.
        # Preserve that actual empty field; join the observed start/end kernel
        # identity to the exact loaded manager Id/Slice/Invocation instead.
        assert value['invocation']==facts['InvocationID']
        assert value['cgroup']=='/sys/fs/cgroup/primus.slice/primus-build.slice/'+facts['Id']
        assert value['cpu_max']=='100000 100000' and value['memory_max']==str(memory) and value['swap_max']=='0'
        assert value['memory_events']['oom_kill']=='0' and value['memory_events']['oom']=='0'
        assert value['no_new_privileges']=='1' and value['cap_bnd']=='0'*16 and value['interfaces']==['lo']
    assert start['pid']==end['pid'] and start['boot']==end['boot']


def wait_collect(unit,folder,*,memory,wall):
    started=time.monotonic()
    while True:
        raw,facts=show(unit)
        assert facts['LoadState']=='loaded','F4_M3_UNIT_CANNOT_BE_COLLECTED_BEFORE_EVIDENCE'
        if facts['MainPID']=='0' and facts['SubState'] in ('exited','failed','dead'):break
        assert facts['ActiveState'] in ('activating','active') and time.monotonic()-started<wall+10
        time.sleep(1)
    name='actual-unit-final.txt' if (folder/'actual-unit.txt').exists() else 'actual-unit.txt'
    exclusive_bytes(folder/name,raw)
    checked(facts,memory=memory)
    start=json.loads((folder/'kernel-start.json').read_bytes());end=json.loads((folder/'kernel-end.json').read_bytes())
    checked_kernel(start,end,facts,memory=memory)
    journal=subprocess.check_output(['sudo','-n','journalctl','-u',unit+'.service','-o','json','--no-pager',
        'INVOCATION_ID='+facts['InvocationID']],timeout=10)
    assert 0<len(journal)<=65536
    rows=[json.loads(line) for line in journal.splitlines()]
    assert any(v.get('_PID')=='1' and v.get('_UID')=='0' and v.get('UNIT')==unit+'.service'
        and v.get('INVOCATION_ID')==facts['InvocationID']
        and v.get('MESSAGE_ID')=='39f53479d3a045ac8e11786248231fbf' for v in rows)
    exclusive_json(folder/'actual-manager-journal.json',rows)
    exclusive_json(folder/'manager-collected.json',dict(status='REAL_LOADED_EXITED_MANAGER_AND_KERNEL',
        invocation=facts['InvocationID'],actual_unit_path=name,actual_unit_sha256=hashlib.sha256(raw).hexdigest(),
        cpu_usage_nsec=int(facts['CPUUsageNSec']),no_oom=True,restarts=0))
    return facts


def release(unit,folder,facts):
    # ONLY our already-completed process-free unit; never kill a live worker.
    _,current=show(unit)
    assert current==facts and current['MainPID']=='0' and current['SubState']=='exited'
    assert (folder/'terminal.json').is_file()
    subprocess.check_call(['sudo','-n','systemctl','stop',unit+'.service'],timeout=10)
    observed=json.loads((folder/'manager-collected.json').read_bytes())
    exclusive_json(folder/'manager-release.json',dict(status='COMPLETED_OWN_UNIT_RELEASED_AFTER_PROOF',
        invocation=facts['InvocationID'],actual_unit_sha256=observed['actual_unit_sha256']))


def fixture():
    from tools.okx_overnight.n02_tests import normal_slot
    from tools.okx_overnight import f4_production18 as p,f4r_context as c
    from tools.okx_overnight.f_finish_budget import require
    normal_slot();resource.setrlimit(resource.RLIMIT_CPU,(15,20));p.authority()
    require(c.context()['name']==c.COMPLETE_M3_NAME,'F4_M3_FIXTURE_EXACT_AUTHORITY')
    root=p.ROOT;folder=root/'m3-manager-fixture';unit='primus-hmd-okx-f4complete-m3-manager-fixture-20261119'
    memory=128*1024**2
    assert not folder.exists() and show(unit)[1]['LoadState']=='not-found'
    source=root/'manager-fixture-source.zip'
    # Tiny committed manager/a1-meter source closure, no external deps/data.
    from tools.okx_overnight.n02_bundle import closure,pack
    files=closure(p.REPO,['tools/okx_overnight/f4_measure_manager.py'])
    head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=p.REPO).decode().strip()
    for name,raw in files.items():assert raw==subprocess.check_output(['git','show',head+':'+name],cwd=p.REPO)
    raw,_=pack(files);exclusive_bytes(source,raw);pin=hashlib.sha256(raw).hexdigest()
    folder.mkdir(mode=0o700)
    code=('import hashlib,resource,sys;from pathlib import Path;'
        f'p=Path({str(source)!r});assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};'
        'resource.setrlimit(resource.RLIMIT_CPU,(1,2));sys.path.insert(0,str(p));'
        'from tools.okx_overnight.f4_measure_manager import kernel,exclusive_json;'
        f'f=Path({str(folder)!r});exclusive_json(f/"kernel-start.json",kernel());'
        'exclusive_json(f/"kernel-end.json",kernel())')
    argv=['sudo','-n','systemd-run','--unit='+unit,'--service-type=exec','--remain-after-exit',
        '--uid=bobby','--gid=bobby','--property=Slice=primus-build.slice','--property=CPUQuota=100%',
        '--property=CPUAccounting=yes','--property=MemoryMax='+str(memory),'--property=MemorySwapMax=0',
        '--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=',
        '--property=RuntimeMaxSec=30','--property=Restart=no','--property=UMask=0077',
        '/usr/bin/python3','-I','-B','-c',code]
    exclusive_json(folder/'intent.json',dict(source_zip_sha256=pin,command=argv,provider_requests=0))
    result=subprocess.run(argv,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=15)
    assert len(result.stdout)<=65536;exclusive_bytes(folder/'launch.log',result.stdout);assert result.returncode==0
    facts=wait_collect(unit,folder,memory=memory,wall=30)
    assert int(facts['CPUUsageNSec'])<=2_000_000_000
    exclusive_json(folder/'terminal.json',dict(status='PASS_OFFLINE_MANAGER_LIFECYCLE_NOT_COMMISSIONING',
        source_zip_sha256=pin,actual_unit=facts,provider_requests=0))
    release(unit,folder,facts);print(json.dumps(dict(status='M3_ACTUAL_MANAGER_FIXTURE_PASS',actual_unit=facts)))


def collect_existing_fixture():
    """Only finish metadata collection for the SAME completed one-use unit.

    Never executes the fixture again. Original first observation/ZIP stay
    unchanged; the source-side assertion stop is recorded separately.
    """
    from tools.okx_overnight.n02_tests import normal_slot
    from tools.okx_overnight import f4_production18 as p,f4r_context as c
    normal_slot();p.authority();assert c.context()['name']==c.COMPLETE_M3_NAME
    folder=p.ROOT/'m3-manager-fixture';unit='primus-hmd-okx-f4complete-m3-manager-fixture-20261119'
    intent=json.loads((folder/'intent.json').read_bytes())
    assert hashlib.sha256((p.ROOT/'manager-fixture-source.zip').read_bytes()).hexdigest()==intent['source_zip_sha256']
    first=(folder/'actual-unit.txt').read_bytes();old=dict(line.split('=',1) for line in first.decode().splitlines())
    assert old['MainPID']=='0' and old['Result']=='success' and old['LoadState']=='loaded'
    assert old['ControlGroup']=='' and not (folder/'terminal.json').exists()
    exclusive_json(folder/'parent-first-stop.json',dict(status='COLLECTOR_ASSERTION_STOP_RETAINED',
        actual_observation_sha256=hashlib.sha256(first).hexdigest(),source_zip_sha256=intent['source_zip_sha256'],
        reason='MANAGER_CLEARED_POST_EXIT_CGROUP_CHILD_KERNEL_WITNESSES_RETAINED',extra_unit_starts=0))
    facts=wait_collect(unit,folder,memory=128*1024**2,wall=30)
    assert int(facts['CPUUsageNSec'])<=2_000_000_000 and facts['InvocationID']==old['InvocationID']
    exclusive_json(folder/'terminal.json',dict(status='PASS_OFFLINE_MANAGER_LIFECYCLE_NOT_COMMISSIONING',
        source_zip_sha256=intent['source_zip_sha256'],actual_unit=facts,provider_requests=0,
        original_collector_stop_retained=True,metadata_only_completion=True,extra_unit_starts=0))
    release(unit,folder,facts);print(json.dumps(dict(status='M3_SAME_ACTUAL_MANAGER_FIXTURE_COLLECTED',actual_unit=facts)))


if __name__=='__main__':
    import sys
    assert sys.argv[1:] in ([],['collect-existing'])
    (collect_existing_fixture if sys.argv[1:] else fixture)()

"""Finite whole-OLD cost measurement within the ORIGINAL F4 PREP debit.

One offline native measurement, one offline same-mount host shadow. Neither
source-only tests nor OLD shadow timings constitute candidate acceptance.
No GET, market work lease, shared-ledger creation, ACL, CAS or updater.
"""
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import signal
import sqlite3
import subprocess
import sys
import time
import zipfile

from tools.okx_overnight import f_finish_activation as a, f_finish_budget as f
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json,host_admission,manifest_projection
from tools.okx_overnight.a1_meter import own_cgroup,process_io,allocation
from tools.okx_overnight.n02_tests import normal_slot

ROOT=a.RUN/'f4-whole-old-measure-20261118-v1'
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
OLD='de00e259266aad585976da006b6cb4220c33f9378b75ed7fc02394d289739c86'
PIN='1e1f71b932231335e4942bddb6c95373d3771d9ec2d0f2ce3b4132d57350bec9'
DOC='OKX_F4_WHOLE_OLD_MEASUREMENT_20261118.md'
MODULE='tools/okx_overnight/f4_whole_old_measure18.py'
GIB,MIB=1024**3,1024**2


def sha(raw):return hashlib.sha256(raw).hexdigest()
def doc(name):return json.loads((ROOT/name).read_bytes())
def call(argv,timeout=20):return subprocess.check_output(argv,timeout=timeout)


def host_kernel(pin,root):
    """Actual host-unit facts, NOT container facts or a /source.zip alias.

    Reuse original bounded proc/source parsers without changing their globals
    or the original Docker collector. Both canonical and output keep the same
    physical mount. The host root is truthfully reported writable.
    """
    from collectors.okx.commissioning_kernel import _source,_read,_fields,_events,_interfaces
    source=_source(root/'source.zip',pin);status=_fields(_read('/proc/self/status',65536));cg=own_cgroup()
    limits={key:_read(cg/key,1024).strip() for key in ('cpu.max','memory.max','memory.swap.max','pids.max')}
    limits['oom_kill']=_events(_read(cg/'memory.events',8192))['oom_kill']
    return dict(uid=os.getuid(),euid=os.geteuid(),interfaces=_interfaces(_read('/proc/self/net/dev',65536)),
        root_readonly=bool(os.statvfs('/').f_flag&os.ST_RDONLY),no_new_privileges=status['NoNewPrivs'],
        capabilities_effective=status['CapEff'],capabilities_permitted=status['CapPrm'],
        capabilities_bounding=status['CapBnd'],cgroup=limits,source_zip_sha256=pin,source_signature=source,
        collected_epoch_ns=time.time_ns(),cgroup_path=str(cg),commissioned=False)


def authority():
    r=doc('reservation.json');raw=(ROOT/'read-pin-authority.json').read_bytes();value=json.loads(raw)
    # Reservation binds the existing finite ledger's canonical JSON encoding;
    # exclusive_json uses its older escaped-Unicode encoding. Pin BOTH exact
    # representations, never rewrite the immutable owner receipt/reservation.
    assert sha(raw)=='4851e60e0ef40ca9ae6b4ab42c463e7b4effb27b46ec4ce8df8d215f4da35dd9'
    assert sha(f.encoded(value))==r['read_pin_authority_sha256'] and value['manifest_sha256']==r['manifest_sha256']==PIN
    assert value['old_manifest_sha256']==OLD and value['owner_approval']=='Duyệt hết bạn làm tiếp nhé'
    old=(a.RUN.parent/'20261117-F3X-v1/closeout-1/publication/proposed-manifest.json').read_bytes()
    current=(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json').read_bytes()
    assert sha(old)==OLD and sha(current)==PIN
    assert manifest_projection(json.loads(old),json.loads(current))==value['projection']
    assert time.time()<r['deadline_epoch']-60<=f.DEADLINE-60
    return r


def bootstrap(pin,mode,p):
    return ('import hashlib,io,os,sys,zipfile;from pathlib import Path;'
        f'raw=Path({str(ROOT/"source.zip")!r} if {mode!r}=="shadow" else "/source.zip").read_bytes();'
        f'assert hashlib.sha256(raw).hexdigest()=={pin!r};z=zipfile.ZipFile(io.BytesIO(raw));'
        'assert len(z.namelist())==len(set(z.namelist()));'
        'assert sum(i.file_size for i in z.infolist())<=4194304;'
        'assert all(not Path(n).is_absolute() and ".." not in Path(n).parts and "\\\\" not in n for n in z.namelist());'
        f'folder={str(ROOT/"_tmp/source")!r} if {mode!r}=="shadow" else "/tmp/source";'
        'z.extractall(folder);os.chdir(folder);sys.path.insert(0,folder);'
        'from tools.okx_overnight.f4_whole_old_measure18 import inside;'
        f'sys.exit(inside({mode!r},{p!r},{pin!r}))')


def freeze():
    r=authority();old=json.loads((a.RUN/'f4-extra-verification-20261118-v1/config.json').read_bytes())
    commit=call(['git','rev-parse','HEAD']).decode().strip();members={}
    for name in sorted(set(old['source_sha256'])|{MODULE}):
        members[name]=call(['git','show',commit+':'+name])
    assert sum(map(len,members.values()))<=4*MIB
    buffer=io.BytesIO()
    with zipfile.ZipFile(buffer,'w',zipfile.ZIP_DEFLATED) as z:
        for name,raw in members.items():z.writestr(name,raw)
    raw=buffer.getvalue();pin=sha(raw)
    selectors=json.loads((a.RUN/'f4-prep23-integrated-host-density-20261117/native-r2/config.json').read_bytes())['classes']
    p=dict(deadline_epoch=r['deadline_epoch'],manifest_sha256=PIN,classes=selectors,expected_tests=200,
        fixed_now_ms=int(time.time()*1000))
    argv=list(old['command']);argv[argv.index('--name')+1]='primus-hmd-f4-whole-old-measure-20261118-v1'
    argv[argv.index('--tmpfs')+1]='/tmp:rw,nosuid,noexec,size=128m'
    argv[argv.index('--mount')+1]='type=bind,src='+str(ROOT/'source.zip')+',dst=/source.zip,readonly'
    index=argv.index('--entrypoint');argv[index:index]=['--mount',
        'type=bind,src='+str(a.PHYSICAL/'storage')+',dst=/canonical,readonly','--mount',
        'type=bind,src='+str(ROOT/'native')+',dst=/output']
    argv[-1]=bootstrap(pin,'native',p)
    unit='primus-hmd-f4-whole-old-shadow-20261118-v1'
    host=['sudo','-n','systemd-run','--unit='+unit,'--wait','--pipe','--service-type=exec',
        '--uid=bobby','--gid=bobby','--property=Slice=primus-build.slice','--property=CPUQuota=100%',
        '--property=MemoryMax='+str(2*GIB),'--property=MemorySwapMax=0','--property=TasksMax=128',
        '--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=',
        '--property=Restart=no','--property=RuntimeMaxSec=180','--property=CPUAccounting=yes',
        '--property=MemoryAccounting=yes','--property=UMask=0077',
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1',
        '--setenv=TMPDIR='+str(ROOT/'_tmp'),'/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',
        bootstrap(pin,'shadow',p)]
    config=dict(source_commit=commit,source_sha256={n:sha(v) for n,v in members.items()},
        source_zip_sha256=pin,params=p,command=argv,host_command=host,host_unit=unit,
        reservation=r,original_199_pass_sha256='2212e696b9dbff982e1f109f362977d17eb98a911e3759b627a05674f1ee2517',
        native_cpu_hard=140,host_cpu_hard=30,controller_cpu_hard=10,
        native_read_bytes=7*GIB,host_read_bytes=5*GIB,whole_read_bytes=12*GIB,
        sole_original_f4_reservation=True,market_starts=0,provider_requests=0)
    (ROOT/'native').mkdir(mode=0o700);(ROOT/'_tmp').mkdir(mode=0o700)
    exclusive_bytes(ROOT/'source.zip',raw);exclusive_json(ROOT/'config.json',config)
    print(json.dumps(dict(source_commit=commit,members=len(members),source_zip_sha256=pin,
        config_sha256=sha((ROOT/'config.json').read_bytes()),deadline_epoch=r['deadline_epoch'])))


def inside(mode,p,pin):
    from collectors.okx.commissioning_kernel import kernel_facts
    from tools.okx_overnight.f_finish_f4_rfq_preflight import optional_peak
    assert mode in {'native','shadow'};native=mode=='native';start=time.monotonic()
    root=Path('/output') if native else Path(p.get('host_output',str(ROOT)))
    final_host=root==a.RUN/'f4-whole-old-shadow-final-20261118-v1'
    assert native or root in {ROOT,a.RUN/'f4-whole-old-shadow-correction-20261118-v1',
        a.RUN/'f4-whole-old-shadow-final-20261118-v1'}
    cpu_limit=135 if native else (175 if final_host else 28)
    wall_limit=570 if native else (340 if final_host else 140)
    resource.setrlimit(resource.RLIMIT_CORE,(0,0))
    resource.setrlimit(resource.RLIMIT_CPU,(135,140) if native else ((185,190) if final_host else (28,30)))
    signal.alarm(600 if native else (350 if final_host else 150))
    kernel=kernel_facts(pin) if native else host_kernel(pin,root);cg=own_cgroup()
    assert kernel['uid']==kernel['euid']==1000 and kernel['interfaces']==['lo']
    assert kernel['no_new_privileges']=='1' and all(kernel[n]=='0000000000000000' for n in (
        'capabilities_effective','capabilities_permitted','capabilities_bounding'))
    assert kernel['root_readonly'] is native
    assert kernel['cgroup']==dict(**{'cpu.max':'100000 100000','memory.max':str(2*GIB),
        'memory.swap.max':'0','pids.max':'128'},oom_kill=0)
    logical=dict(read_bytes=0,decode_bytes=512*MIB,output_bytes=0);last=-1;latest={}
    def guard(force=False):
        nonlocal last,latest
        if not force and time.monotonic()-last<.5:return
        cpu=int(dict(v.split() for v in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        reads=max(logical['read_bytes'],process_io()['rchar'])+logical['decode_bytes'];size=allocation(root)
        # Metering the growing hash/link tree itself costs CPU. Sample after
        # that work too, and throttle from its END: a scan taking >0.5s must
        # not make every subsequent file callback immediately rescan the tree.
        cpu=int(dict(v.split() for v in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        assert time.time()<p['deadline_epoch']-60 and time.monotonic()-start<wall_limit
        assert cpu<cpu_limit and reads<(7 if native else 5)*GIB
        assert size['temp_bytes']<2*GIB and max(size['output_bytes'],logical['output_bytes'])<(1 if native else 2)*GIB
        assert int(dict(v.split() for v in (cg/'memory.events').read_text().splitlines())['oom_kill'])==0
        available=int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024
        assert available>=4*GIB
        for path,floor in ((root,305*GIB),(Path('/'),105*GIB)):
            v=os.statvfs(path)
            if path==Path('/') and native:continue # host independently checks its actual root FS
            assert v.f_bavail*v.f_frsize>=floor and v.f_favail>=100000
        latest=dict(cpu_seconds=cpu,read_decode_bytes=reads,allocation=size)
        last=time.monotonic()
    def charge(kind,size):
        assert kind in logical and type(size) is int and size>=0
        logical[kind]+=size;guard()
    def emit(value):print('F4_OLD_PROGRESS '+json.dumps(value,sort_keys=True),flush=True)
    failure=None;payload=None;tests=None
    try:
        guard(True)
        if native:
            import unittest
            loader=unittest.TestLoader();suite=loader.loadTestsFromNames(p['classes'])
            assert not loader.errors and suite.countTestCases()==p['expected_tests']
            result=unittest.TextTestRunner(verbosity=1).run(suite)
            tests=dict(run=result.testsRun,errors=len(result.errors),failures=len(result.failures),skips=len(result.skipped))
            assert result.wasSuccessful() and not result.skipped
            from tools.okx_overnight.f_finish_f4_density import probe
            payload=probe(Path('/canonical'),root/'density',manifest_sha256=p['manifest_sha256'],
                now_ms=p['fixed_now_ms'],guard=guard,charge=charge,emit=emit)
        else:
            from tools.okx_overnight.f_finish_f4_shadow_measure import measure
            payload=measure(a.PHYSICAL/'storage',root/'whole-old-shadow',manifest_sha256=p['manifest_sha256'],
                guard=guard,charge=charge,emit=emit)
        guard(True)
    except BaseException as error:failure=repr(error)
    cpu=int(dict(v.split() for v in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    peak,status=optional_peak(cg)
    report=dict(status='PASS_OLD_COST_ONLY' if failure is None else 'STOP_RETAINED',mode=mode,failure=failure,
        source_zip_sha256=pin,manifest_sha256=p['manifest_sha256'],kernel=kernel,tests=tests,
        cpu_seconds=cpu,read_decode_bytes=max(logical['read_bytes'],process_io()['rchar'])+logical['decode_bytes'],
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,cgroup_memory_peak_bytes=peak,
        cgroup_memory_peak_status=status,wall_seconds=time.monotonic()-start,usage=latest,payload=payload,
        provider_requests=0,consumer_released=False,updater_commissioned=False)
    exclusive_json(root/(mode+'-result.json'),report)
    print('F4_WHOLE_OLD_RESULT '+json.dumps(report,sort_keys=True),flush=True)
    return int(failure is not None)


def run():
    normal_slot();resource.setrlimit(resource.RLIMIT_CPU,(8,10));r=authority();config=doc('config.json')
    committed=call(['git','show','HEAD:'+DOC]).decode()
    assert sha((ROOT/'config.json').read_bytes()) in committed and config['source_zip_sha256'] in committed
    assert sha((ROOT/'source.zip').read_bytes())==config['source_zip_sha256']
    db=sqlite3.connect(a.RUN/'budget.sqlite',isolation_level=None)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(r['token'],)).fetchone()
    assert row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==r['budget']
    failure=None;reports={};cid=None
    try:
        a.host();host_admission(bulk=ROOT,local=a.RUNTIME/'logs');authority()
        exclusive_json(ROOT/'native-start-intent.json',dict(config_sha256=sha((ROOT/'config.json').read_bytes()),epoch=time.time()))
        cid=call(config['command']).decode().strip();assert len(cid)==64
        exclusive_json(ROOT/'native-launch.json',dict(container_id=cid,epoch=time.time()))
        started=time.monotonic()
        while True:
            authority();host_admission(bulk=ROOT,local=a.RUNTIME/'logs',headroom=False)
            actual=json.loads(call(['sudo','-n','docker','inspect',cid]))[0]
            assert actual['Id']==cid and actual['Image']==IMAGE
            if not actual['State']['Running']:break
            assert time.monotonic()-started<660;time.sleep(10)
        log=subprocess.run(['sudo','-n','docker','logs',cid],capture_output=True,timeout=20)
        exclusive_bytes(ROOT/'native-stdout.log',log.stdout);exclusive_bytes(ROOT/'native-stderr.log',log.stderr)
        exclusive_json(ROOT/'native-inspect.json',actual)
        state=actual['State'];hc=actual['HostConfig']
        assert log.returncode==0 and state['Status']=='exited' and state['ExitCode']==state['Pid']==0
        assert all(state[k] is False for k in ('OOMKilled','Dead','Restarting','Paused','Running'))
        assert not state['Error'] and actual['RestartCount']==0 and hc['NanoCpus']==10**9
        assert hc['Memory']==hc['MemorySwap']==2*GIB and hc['PidsLimit']==128
        assert hc['ReadonlyRootfs'] and hc['NetworkMode']=='none' and hc['CapDrop']==['ALL']
        expected={'/source.zip':(str(ROOT/'source.zip'),False),'/canonical':(str(a.PHYSICAL/'storage'),False),'/output':(str(ROOT/'native'),True)}
        assert {m['Destination']:(m['Source'],m['RW']) for m in actual['Mounts']}==expected
        reports['native']=json.loads((ROOT/'native/native-result.json').read_bytes())
        assert reports['native']['status']=='PASS_OLD_COST_ONLY'
        a.host();host_admission(bulk=ROOT,local=a.RUNTIME/'logs');authority()
        unit=config['host_unit']+'.service';before=call(['sudo','-n','systemctl','show',unit,'-p','LoadState']).decode().strip()
        assert before=='LoadState=not-found'
        exclusive_json(ROOT/'host-start-intent.json',dict(epoch=time.time(),unit=unit))
        result=subprocess.run(config['host_command'],capture_output=True,timeout=220)
        exclusive_bytes(ROOT/'host-stdout.log',result.stdout);exclusive_bytes(ROOT/'host-stderr.log',result.stderr)
        raw=call(['sudo','-n','systemctl','show',unit,'-p','MainPID','-p','Result','-p','ExecMainStatus',
            '-p','ActiveState','-p','SubState','-p','CPUUsageNSec','-p','MemoryPeak','-p','MemoryMax',
            '-p','MemorySwapMax','-p','CPUQuotaPerSecUSec','-p','TasksMax','-p','PrivateNetwork',
            '-p','NoNewPrivileges','-p','CapabilityBoundingSet','-p','Restart','-p','Slice'])
        exclusive_bytes(ROOT/'host-actual-unit.txt',raw);facts=dict(line.split('=',1) for line in raw.decode().splitlines())
        assert result.returncode==0 and facts['MainPID']=='0' and facts['Result']=='success' and facts['ExecMainStatus']=='0'
        assert facts['MemoryMax']==str(2*GIB) and facts['MemorySwapMax']=='0' and facts['TasksMax']=='128'
        assert facts['NoNewPrivileges']==facts['PrivateNetwork']=='yes' and facts['CapabilityBoundingSet']==''
        assert facts['Restart']=='no' and facts['Slice']=='primus-build.slice' and facts['CPUQuotaPerSecUSec']=='1s'
        reports['shadow']=doc('shadow-result.json');assert reports['shadow']['status']=='PASS_OLD_COST_ONLY'
        authority()
    except BaseException as error:failure=repr(error)
    finally:
        f.settle(db,binding=r['binding'],token=r['token'],actual=r['budget'],outcome='PASS' if failure is None else 'FAILED',
            fault=None if failure is None else 'HARNESS',now_ms=int(time.time()*1000),temp_peak_bytes=2*GIB)
        status=f.status(db,binding=r['binding'],now_ms=int(time.time()*1000))
        exclusive_json(ROOT/'terminal.json',dict(status='PASS_OLD_COST_NOT_COMMISSIONING' if failure is None else 'STOP_RETAINED',
            failure=failure,reports=reports,container_id=cid,full_nonrefundable_debit=r['budget'],
            original_budget=status,finished_epoch=time.time(),provider_requests=0,market_starts=0,consumer_released=False))
        print(json.dumps(dict(status='PASS' if failure is None else 'STOP_RETAINED',failure=failure,root=str(ROOT))))
    if failure is not None:raise RuntimeError(failure)


if __name__=='__main__':
    assert len(sys.argv)==2 and sys.argv[1] in {'freeze','run'}
    (freeze if sys.argv[1]=='freeze' else run)()
